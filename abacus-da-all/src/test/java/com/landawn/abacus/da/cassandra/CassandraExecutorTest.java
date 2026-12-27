/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.ADDR;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.SINGLE_POSITIONAL;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.addr;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.definitions;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.mappedCodec;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.sessionFor;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.variableDefinitions;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.PSC;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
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
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;

import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import com.datastax.oss.driver.api.core.ConsistencyLevel;
import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.context.DriverContext;
import com.datastax.oss.driver.api.core.cql.AsyncResultSet;
import com.datastax.oss.driver.api.core.cql.BatchType;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.session.Session;
import com.datastax.oss.driver.api.core.type.DataType;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.UserDefinedType;
import com.datastax.oss.driver.api.core.type.codec.TypeCodecs;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.api.core.type.codec.registry.MutableCodecRegistry;
import com.datastax.oss.driver.api.core.type.reflect.GenericType;
import com.datastax.oss.driver.internal.core.cql.DefaultPrepareRequest;
import com.datastax.oss.driver.internal.core.cql.DefaultPreparedStatement;
import com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.da.TestLogging;
import com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.Fixture;
import com.landawn.abacus.da.cassandra.CassandraExecutor.StatementSettings;
import com.landawn.abacus.exception.DuplicateResultException;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.pool.KeyedObjectPool;
import com.landawn.abacus.pool.PoolFactory;
import com.landawn.abacus.pool.PoolableAdapter;
import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.SqlDialect;
import com.landawn.abacus.query.condition.SqlExpression;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.query.condition.Criteria;
import com.landawn.abacus.util.Beans;
import com.landawn.abacus.util.ImmutableMap;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.Throwables;
import com.landawn.abacus.util.stream.Stream;
import com.landawn.abacus.util.u.Nullable;

/**
 * Unit tests for driver 4 {@link CassandraExecutor} covering construction, session/pool lifecycle,
 * validation, query/CRUD/streaming execution, map-entity support, prepared-statement caching,
 * positional-SP scoping, and CQL builder/mapper contracts.
 */
public class CassandraExecutorTest extends TestBase {

    private static volatile CassandraExecutor nestedScopeExecutor;
    private static final List<Object[]> NESTED_SCOPE_BINDS = new CopyOnWriteArrayList<>();

    // ---- Static initialization & Constructors, session(), async(), registerTypeCodec() ----

    @Test
    public void registerRowConverterReturnsWhenDriverRowClassIsAbsent() throws Exception {
        final Method register = CassandraExecutor.class.getDeclaredMethod("registerRowConverter", String.class, BiFunction.class);
        register.setAccessible(true);
        final BiFunction<Row, Class<?>, Object> converter = (row, type) -> row;

        assertNull(register.invoke(null, "com.landawn.abacus.da.cassandra.NoSuchDriverRow", converter));
    }

    @Test
    public void constructorsAndSessionAndAsyncAccessors() {
        final CqlSession session = mockSession(CodecRegistry.DEFAULT);
        final StatementSettings settings = StatementSettings.builder().fetchSize(100).build();
        final CqlMapper mapper = new CqlMapper();

        try (CassandraExecutor e1 = new CassandraExecutor(session);
             CassandraExecutor e2 = new CassandraExecutor(session, settings);
             CassandraExecutor e3 = new CassandraExecutor(session, settings, mapper);
             CassandraExecutor e4 = new CassandraExecutor(session, settings, mapper, NamingPolicy.SNAKE_CASE)) {
            assertSame(session, e1.session());
            assertNotNull(e1.async());
            assertSame(e1, e1.async().sync());
            assertNotNull(e2);
            assertNotNull(e3);
            assertNotNull(e4);
        }

        assertThrows(IllegalArgumentException.class, () -> new CassandraExecutor(null));
        assertThrows(IllegalArgumentException.class, () -> new CassandraExecutor(null, null, null, null));
    }

    @Test
    public void constructorSettingsSessionKeyspaceAndProtocolVersionCoverAllFlags() {
        final List<StatementSettings> settingVariants = List.of(new StatementSettings(), new StatementSettings().consistency(ConsistencyLevel.ONE),
                new StatementSettings().serialConsistency(ConsistencyLevel.LOCAL_SERIAL), new StatementSettings().fetchSize(100),
                new StatementSettings().timeout(Duration.ofSeconds(5)), new StatementSettings().traceQuery(true));

        for (final StatementSettings settings : settingVariants) {
            final CqlSession session = mockSession(CodecRegistry.DEFAULT);
            try (CassandraExecutor exec = new CassandraExecutor(session, settings)) {
                assertSame(session, exec.session());
            }
        }

        // Session keyspace null vs empty vs present, and ProtocolVersion V5/V6/V4 (L4806, L4823)
        for (final ProtocolVersion pv : List.of(ProtocolVersion.V4, ProtocolVersion.V5, ProtocolVersion.V6)) {
            final CqlSession session = mock(CqlSession.class);
            final DriverContext ctx = mock(DriverContext.class);
            when(session.getContext()).thenReturn(ctx);
            when(ctx.getCodecRegistry()).thenReturn(CodecRegistry.DEFAULT);
            when(ctx.getProtocolVersion()).thenReturn(pv);
            when(session.getKeyspace())
                    .thenReturn(pv == ProtocolVersion.V4 ? null : pv == ProtocolVersion.V5 ? Optional.empty() : Optional.of(CqlIdentifier.fromInternal("ks")));
            final PreparedStatement ps = mock(PreparedStatement.class);
            final BoundStatement bs = mock(BoundStatement.class);
            final ColumnDefinitions intVar = variableDefinitions(new String[] { "a" }, DataTypes.INT);
            when(ps.getVariableDefinitions()).thenReturn(intVar);
            when(ps.bind(any(Object[].class))).thenReturn(bs);
            when(session.prepare(anyString())).thenReturn(ps);
            when(session.prepare(any(SimpleStatement.class))).thenReturn(ps);
            try (CassandraExecutor exec = new CassandraExecutor(session)) {
                assertSame(bs, exec.prepareStatement("SELECT * FROM t WHERE a = ?", 1));
            }
        }
    }

    @Test
    public void bindStatementEmptyBatchParamsOutOfRangeDateAndContainerCodecNotFoundEdges() {
        // prepareBatchUpdateStatement with empty Object[] for a parameterized query rejects parameter count mismatch
        final PreparedStatement paramStmt = mock(PreparedStatement.class);
        final ColumnDefinitions paramVars = variableDefinitions(new String[] { "a" }, DataTypes.INT);
        when(paramStmt.getVariableDefinitions()).thenReturn(paramVars);
        final CqlSession session = sessionFor(CodecRegistry.DEFAULT, paramStmt);
        try (CassandraExecutor exec = new CassandraExecutor(session)) {
            assertThrows(IllegalArgumentException.class, () -> exec.prepareBatchUpdateStatement("UPDATE t SET a = ?", List.of(new Object[0]), null));
        }

        // Parameterless query with empty Map, empty Collection, empty Object[], non-empty Map, and positional SP with empty Map (L3751-3752)
        final PreparedStatement noParamStmt = mock(PreparedStatement.class);
        final BoundStatement bound = mock(BoundStatement.class);
        final ColumnDefinitions emptyVars = variableDefinitions(new String[0]);
        when(noParamStmt.getVariableDefinitions()).thenReturn(emptyVars);
        when(noParamStmt.bind()).thenReturn(bound);
        final CqlSession noParamSession = sessionFor(CodecRegistry.DEFAULT, noParamStmt);
        try (CassandraExecutor exec = new CassandraExecutor(noParamSession)) {
            assertSame(bound, exec.prepareStatement("SELECT * FROM t", Map.of()));
            assertSame(bound, exec.prepareStatement("SELECT * FROM t", List.of()));
            assertSame(bound, exec.prepareStatement("SELECT * FROM t", (Object) new Object[0]));
            assertThrows(IllegalArgumentException.class, () -> exec.prepareStatement("SELECT * FROM t", Map.of("k", 1)));
            assertThrows(IllegalArgumentException.class, () -> exec.prepareStatement("SELECT * FROM t", List.of(1)));
            assertThrows(IllegalArgumentException.class, () -> exec.prepareStatement("SELECT * FROM t", (Object) new Object[] { 1 }));
        }

        // bind() with LocalDate when getVariableDefinitions() is null or shorter than parameters.length (L4858-4859)
        final PreparedStatement nullVarsStmt = mock(PreparedStatement.class);
        when(nullVarsStmt.getVariableDefinitions()).thenReturn(null);
        when(nullVarsStmt.bind(any(Object[].class))).thenReturn(bound);
        final PreparedStatement shortVarsStmt = mock(PreparedStatement.class);
        final ColumnDefinitions shortVars = variableDefinitions(new String[] { "a" }, DataTypes.TEXT);
        when(shortVarsStmt.getVariableDefinitions()).thenReturn(shortVars);
        when(shortVarsStmt.bind(any(Object[].class))).thenReturn(bound);
        try (CassandraExecutor exec = new CassandraExecutor(sessionFor(CodecRegistry.DEFAULT, nullVarsStmt))) {
            assertSame(bound, exec.bind(nullVarsStmt, java.time.LocalDate.of(2025, 1, 1)));
            assertSame(bound, exec.bind(shortVarsStmt, "x", java.time.LocalDate.of(2025, 1, 1)));
        }

        // containerCodecNotFound branches: null codecRegistry, null context, null variable, null variable type, non-container ClassCastException (L4946-4970)
        final ClassCastException cce = new ClassCastException("bad-cast");
        final PreparedStatement failingBind = mock(PreparedStatement.class);
        when(failingBind.bind(any(Object[].class))).thenThrow(cce);

        final CqlSession nullRegistrySession = mockSession(null);
        try (CassandraExecutor exec = new CassandraExecutor(nullRegistrySession)) {
            assertSame(cce, assertThrows(ClassCastException.class, () -> exec.bind(failingBind, List.of(1))));
        }

        final ColumnDefinitions nullDefVars = mock(ColumnDefinitions.class);
        when(nullDefVars.size()).thenReturn(1);
        when(nullDefVars.get(0)).thenReturn(null);
        when(failingBind.getVariableDefinitions()).thenReturn(nullDefVars);
        final CqlSession nullCtxSession = mock(CqlSession.class);
        final DriverContext ctx = mock(DriverContext.class);
        when(ctx.getCodecRegistry()).thenReturn(CodecRegistry.DEFAULT);
        when(ctx.getProtocolVersion()).thenReturn(null);
        when(nullCtxSession.getContext()).thenReturn(ctx);
        try (CassandraExecutor exec = new CassandraExecutor(nullCtxSession)) {
            assertSame(cce, assertThrows(ClassCastException.class, () -> exec.bind(failingBind, "scalar")));
            final ColumnDefinition nullTypeCol = mock(ColumnDefinition.class);
            when(nullTypeCol.getType()).thenReturn(null);
            when(nullDefVars.get(0)).thenReturn(nullTypeCol);
            assertSame(cce, assertThrows(ClassCastException.class, () -> exec.bind(failingBind, "scalar")));
            when(nullTypeCol.getType()).thenReturn(DataTypes.INT);
            assertSame(cce, assertThrows(ClassCastException.class, () -> exec.bind(failingBind, "scalar")));
            // context == null branch in containerCodecNotFound (L4950) and container ClassCastException during codecFor (L4970)
            when(nullCtxSession.getContext()).thenReturn(null);
            assertThrows(com.datastax.oss.driver.api.core.type.codec.CodecNotFoundException.class, () -> exec.bind(failingBind, List.of(1)));
        }
    }

    @Test
    public void failedModernConstructorDoesNotRetainPool() throws Exception {
        final CqlSession failedSession = (CqlSession) Proxy.newProxyInstance(CqlSession.class.getClassLoader(), new Class<?>[] { CqlSession.class },
                (proxy, method, args) -> {
                    throw new IllegalStateException("session context unavailable");
                });

        assertNoRetainedPools(CassandraExecutor.class, () -> new CassandraExecutor(null), () -> new CassandraExecutor(failedSession));
    }

    @Test
    @SuppressWarnings("deprecation")
    public void failedLegacyConstructorDoesNotRetainPool() throws Exception {
        final com.datastax.driver.core.Session failedSession = (com.datastax.driver.core.Session) Proxy.newProxyInstance(
                com.datastax.driver.core.Session.class.getClassLoader(), new Class<?>[] { com.datastax.driver.core.Session.class }, (proxy, method, args) -> {
                    throw new IllegalStateException("session cluster unavailable");
                });

        assertNoRetainedPools(com.landawn.abacus.da.cassandra.v3.CassandraExecutor.class, () -> new com.landawn.abacus.da.cassandra.v3.CassandraExecutor(null),
                () -> new com.landawn.abacus.da.cassandra.v3.CassandraExecutor(failedSession));
    }

    @Test
    public void readOnlyCodecRegistryIsAcceptedUntilRegistrationIsRequested() {
        final CqlSession session = mockSession(mock(CodecRegistry.class));

        try (CassandraExecutor readOnlyExecutor = new CassandraExecutor(session)) {
            assertThrows(IllegalStateException.class, () -> readOnlyExecutor.registerTypeCodec(TestEntity.class));
        }
    }

    @Test
    public void codecsAndRegistrationRejectPrimitiveAndMissingTypesEagerly() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("primitive-check");
        final CqlSession session = sessionFor(registry, mock(PreparedStatement.class));

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.registerTypeCodec(registry, int.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.registerTypeCodec((MutableCodecRegistry) null, TestEntity.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.registerTypeCodec(registry, null)),
                () -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.UDTCodec.create(ADDR, int.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.UDTCodec.create(session, "ks", "addr", int.class)));
        verify(session, never()).getMetadata();
    }

    // ---- Validation & Argument Order ----

    @Test
    public void nullRequiredArgumentsThrowIllegalArgumentException() {
        final CqlSession session = mockSession(mock(MutableCodecRegistry.class));
        final Row row = mock(Row.class);
        final ResultSet resultSet = mock(ResultSet.class);

        try (CassandraExecutor executor = new CassandraExecutor(session)) {
            assertThrows(IllegalArgumentException.class, () -> executor.registerTypeCodec(null));
            assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.extractData((ResultSet) null));
            assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.extractData((ResultSet) null, TestEntity.class));
            assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList((ResultSet) null, TestEntity.class));
            assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(resultSet, (Class<Object>) null));
            assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity((Row) null, TestEntity.class));
            assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(row, (Class<Object>) null));
            assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toMap((Row) null));
            assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toMap((Row) null, null));
            assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toMap(row, null));
            assertThrows(IllegalArgumentException.class, () -> executor.findFirst((Class<Object>) null, "SELECT name FROM test"));
            assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleValue((Class<Object>) null, "SELECT name FROM test"));
            assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleNonNull((Class<Object>) null, "SELECT name FROM test"));
            assertThrows(IllegalArgumentException.class, () -> executor.list((Class<Object>) null, "SELECT name FROM test"));
            assertThrows(IllegalArgumentException.class, () -> executor.stream((Class<Object>) null, "SELECT name FROM test"));
            assertThrows(IllegalArgumentException.class, () -> executor.stream("SELECT * FROM test", (BiFunction<ColumnDefinitions, Row, Object>) null));
            assertThrows(IllegalArgumentException.class, () -> executor.stream((Statement<?>) null, (BiFunction<ColumnDefinitions, Row, Object>) null));
            assertThrows(IllegalArgumentException.class, () -> executor.execute((Statement<?>) null));
            assertThrows(IllegalArgumentException.class, () -> executor.gett(null, "id-1"));
            assertThrows(IllegalArgumentException.class, () -> executor.exists((Class<?>) null, Filters.eq("id", 1)));
            assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.UDTCodec.create((UserDefinedType) null, (Class<Object>) null));
            assertEquals("'cqlType' cannot be null",
                    assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.UDTCodec.create((UserDefinedType) null, Map.class)).getMessage());
            assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.UDTCodec.create((Session) null, "ks", "udt", Map.class));
            assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.UDTCodec.create(session, null, "udt", Map.class));
            assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.UDTCodec.create(session, "ks", null, Map.class));
            assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.UDTCodec.create(session, "ks", "udt", null));
        }
    }

    @Test
    public void requiredHelperArgumentsFailBeforeDriverOrRowAccess() {
        final CqlSession session = mockSession(mock(CodecRegistry.class));
        final Row row = mock(Row.class);

        try (CassandraExecutor executor = new CassandraExecutor(session)) {
            assertThrows(IllegalArgumentException.class, () -> executor.prepare(null));
            assertThrows(IllegalArgumentException.class, () -> executor.bind(null));
            assertThrows(IllegalArgumentException.class, () -> executor.fetchOnlyOne(null, null));
            assertThrows(IllegalArgumentException.class, () -> executor.readFirstColumn(null, String.class));
            assertThrows(IllegalArgumentException.class, () -> executor.readFirstColumn(row, null));
            assertTrue(assertThrows(IllegalArgumentException.class, () -> executor.toList(null, (ResultSet) null)).getMessage().contains("targetClass"));
        }

        verify(session, never()).prepare((String) null);
        verify(row, never()).getObject(0);
    }

    @Test
    public void createRowMapperRejectsNullRowAndNullBiFunctionConsistently() {
        final CqlSession session = sessionFor(CodecRegistry.DEFAULT, mock(PreparedStatement.class));
        try (CassandraExecutor executor = new CassandraExecutor(session)) {
            assertAll(() -> assertThrows(IllegalArgumentException.class, () -> executor.createRowMapper((BiFunction<ColumnDefinitions, Row, Object>) null)),
                    () -> assertThrows(IllegalArgumentException.class, () -> executor.createRowMapper(Row.class).apply(null)),
                    () -> assertThrows(IllegalArgumentException.class, () -> executor.createRowMapper(Object[].class).apply(null)),
                    () -> assertThrows(IllegalArgumentException.class, () -> executor.createRowMapper(List.class).apply(null)),
                    () -> assertThrows(IllegalArgumentException.class, () -> executor.createRowMapper(Map.class).apply(null)),
                    () -> assertThrows(IllegalArgumentException.class, () -> executor.createRowMapper(String.class).apply(null)));
        }
    }

    @Test
    public void scalarColumnCountIsValidatedBeforeFetchingRows() {
        final ResultSet resultSet = mock(ResultSet.class);
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);
        when(resultSet.getColumnDefinitions()).thenReturn(columns);

        for (final int count : new int[] { 0, 2 }) {
            when(columns.size()).thenReturn(count);
            assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(resultSet, String.class));
        }

        verify(resultSet, never()).all();
        verify(resultSet, never()).iterator();
    }

    @Test
    public void legacyScalarColumnCountIsValidatedBeforeFetchingRows() {
        final com.datastax.driver.core.ResultSet resultSet = mock(com.datastax.driver.core.ResultSet.class);
        final com.datastax.driver.core.ColumnDefinitions columns = mock(com.datastax.driver.core.ColumnDefinitions.class);
        when(resultSet.getColumnDefinitions()).thenReturn(columns);

        for (final int count : new int[] { 0, 2 }) {
            when(columns.size()).thenReturn(count);
            assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(resultSet, String.class));
        }

        verify(resultSet, never()).all();
        verify(resultSet, never()).iterator();
    }

    @Test
    public void emptyResultStillAcceptsUnspecifiedMappingClassAndNullRowReturnsDefault() {
        final CqlSession session = mockSession(CodecRegistry.DEFAULT);
        final ResultSet resultSet = mock(ResultSet.class);
        when(resultSet.iterator()).thenReturn(Collections.emptyIterator());

        try (CassandraExecutor executor = new CassandraExecutor(session)) {
            assertNull(executor.fetchOnlyOne(null, resultSet));
            assertNull(executor.readRow(String.class, null));
            assertEquals(0, executor.readRow(int.class, null));
        }
    }

    @Test
    public void allEntitiesAreValidatedBeforeInvokingAnyKeyGetter() {
        final CountingKeyEntity entity = new CountingKeyEntity();

        assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.entityToCondition(CountingKeyEntity.class, Arrays.asList(entity, null)));

        assertEquals(0, entity.getterCalls);
    }

    @Test
    public void entityToConditionRequiresKeyNamesAndValues() {
        final TestEntity noId = new TestEntity();
        final CompositeKeyEntity missingPart = new CompositeKeyEntity();
        missingPart.setSessionId("s2");

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.entityToCondition(new KeylessEntity())),
                () -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.entityToCondition(noId)),
                () -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.entityToCondition(new StringKeyEntity(""))),
                () -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.entityToCondition(missingPart)), () -> {
                    final CompositeKeyEntity both = new CompositeKeyEntity();
                    both.setUserId("u1");
                    both.setSessionId("s1");
                    assertNotNull(CassandraExecutorBase.entityToCondition(both));
                });
    }

    @Test
    public void entityToConditionCollectionRequiresKeyNamesAndValues() {
        final TestEntity noId = new TestEntity();
        final TestEntity valid = new TestEntity();
        valid.setId(1L);

        assertAll(
                () -> assertThrows(IllegalArgumentException.class,
                        () -> CassandraExecutorBase.entityToCondition(KeylessEntity.class, List.of(new KeylessEntity()))),
                () -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.entityToCondition(TestEntity.class, List.of(noId))),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> CassandraExecutorBase.entityToCondition(StringKeyEntity.class, List.of(new StringKeyEntity("")))),
                () -> assertNotNull(CassandraExecutorBase.entityToCondition(TestEntity.class, List.of(valid))));
    }

    @Test
    public void registerKeysKeepsAcronymGetterNameBesideFieldOnlySibling() {
        try {
            CassandraExecutorBase.registerKeys(CollidingAcronymKeyEntity.class, List.of("URL"));

            assertEquals(List.of("URL"), CassandraExecutorBase.getKeyNames(CollidingAcronymKeyEntity.class));

            final CollidingAcronymKeyEntity entity = new CollidingAcronymKeyEntity();
            entity.setURL("getterVal");
            entity.url = "fieldVal";
            entity.setLabel("l");
            assertEquals(Filters.eq("URL", "getterVal"), CassandraExecutorBase.entityToCondition(entity));

            assertEquals("userId", Beans.getPropNameByMethod(CollidingMismatchedKeyEntity.class.getMethod("getUserId")));
            CassandraExecutorBase.registerKeys(CollidingMismatchedKeyEntity.class, List.of("userID"));
            assertEquals(List.of("userID"), CassandraExecutorBase.getKeyNames(CollidingMismatchedKeyEntity.class));

            final CollidingMismatchedKeyEntity mismatched = new CollidingMismatchedKeyEntity();
            mismatched.setUserId(7);
            mismatched.userId = "fieldVal";
            assertEquals(Filters.eq("userID", 7), CassandraExecutorBase.entityToCondition(mismatched));
        } catch (final NoSuchMethodException e) {
            throw new AssertionError(e);
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(CollidingAcronymKeyEntity.class);
            CassandraExecutorBase.entityKeyNamesMap.remove(CollidingMismatchedKeyEntity.class);
        }
    }

    // ---- Query, Single-Value, FindFirst, Stream, Execute, Delete ----

    @Test
    public void gettReturnsSingleEntityAndRejectsConditionWithLimit() throws DuplicateResultException {
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "id" }, DataTypes.BIGINT)) {
            final Row row = row(definitions("id"), 1L);
            final ResultSet rs = mock(ResultSet.class);
            when(rs.iterator()).thenReturn(List.of(row).iterator());
            when(fixture.executor.session().execute(any(Statement.class))).thenReturn(rs);

            final TestEntity result = fixture.executor.gett(TestEntity.class, List.of("id", "name"), Filters.eq("id", 1L));
            assertNotNull(result);
            assertEquals(1L, result.getId());
        }

        final Condition limited = Criteria.builder().where(Filters.eq("id", 7L)).limit(5).build();
        final CqlSession session = mockSession(CodecRegistry.DEFAULT);
        try (CassandraExecutor executor = new CassandraExecutor(session)) {
            assertThrows(IllegalStateException.class, () -> executor.gett(TestEntity.class, null, limited));
            verify(session, never()).prepare(anyString());
        }
    }

    @Test
    public void queryForSingleValueAndSingleNonNullReturnValuesAndRejectNullOnNonNull() {
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "id" }, DataTypes.BIGINT)) {
            final Row valueRow = row(definitions("name"), "test");
            final Row nullRow = row(definitions("name"), (Object) null);
            final ResultSet valueRs = mock(ResultSet.class);
            final ResultSet nullRs = mock(ResultSet.class);
            when(valueRs.one()).thenReturn(valueRow);
            when(nullRs.one()).thenReturn(nullRow);

            when(fixture.executor.session().execute(any(Statement.class))).thenReturn(valueRs);
            final Nullable<String> singleValue = fixture.executor.queryForSingleValue(String.class, "SELECT name FROM test WHERE id = ?", 1L);
            assertTrue(singleValue.isPresent());
            assertEquals("test", singleValue.get());

            final com.landawn.abacus.util.u.Optional<String> nonNull = fixture.executor.queryForSingleNonNull(String.class,
                    "SELECT name FROM test WHERE id = ?", 1L);
            assertTrue(nonNull.isPresent());
            assertEquals("test", nonNull.get());

            when(fixture.executor.session().execute(any(Statement.class))).thenReturn(nullRs);
            assertThrows(NullPointerException.class, () -> fixture.executor.queryForSingleNonNull(String.class, "SELECT name FROM test WHERE id = ?", 1L));
        }
    }

    @Test
    public void findFirstHandlesPresentEmptyAndNullSingleColumn() {
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "id" }, DataTypes.BIGINT)) {
            final Row entityRow = row(definitions("id"), 1L);
            final ResultSet presentRs = mock(ResultSet.class);
            when(presentRs.one()).thenReturn(entityRow);
            when(fixture.executor.session().execute(any(Statement.class))).thenReturn(presentRs);

            final com.landawn.abacus.util.u.Optional<TestEntity> found = fixture.executor.findFirst(TestEntity.class, "SELECT * FROM test WHERE id = ?", 1L);
            assertTrue(found.isPresent());
            assertEquals(1L, found.get().getId());

            final ResultSet emptyRs = mock(ResultSet.class);
            when(fixture.executor.session().execute(any(Statement.class))).thenReturn(emptyRs);
            assertEquals(com.landawn.abacus.util.u.Optional.empty(), fixture.executor.findFirst(String.class, "SELECT name FROM test WHERE id = ?", 1L));

            final Row nullScalarRow = row(definitions("name"), (Object) null);
            final ResultSet nullScalarRs = mock(ResultSet.class);
            when(nullScalarRs.one()).thenReturn(nullScalarRow);
            when(fixture.executor.session().execute(any(Statement.class))).thenReturn(nullScalarRs);
            assertThrows(NullPointerException.class, () -> fixture.executor.findFirst(String.class, "SELECT name FROM test WHERE id = ?", 1L));
        }
    }

    @Test
    public void streamWithRowMapperAndStatementCachesColumnDefinitions() {
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[0])) {
            final ColumnDefinitions cols = definitions("v");
            final Row r1 = row(cols, "Ada");
            final Row r2 = row(cols, "Grace");
            final ResultSet rs = mock(ResultSet.class);
            when(rs.iterator()).thenAnswer(inv -> List.of(r1, r2).iterator());
            when(fixture.executor.session().execute(any(Statement.class))).thenReturn(rs);

            final AtomicInteger applied = new AtomicInteger();
            try (Stream<String> stream = fixture.executor.stream("SELECT v FROM t", (cds, row) -> {
                applied.incrementAndGet();
                return cds.size() + "/" + row.getObject(0);
            })) {
                assertEquals(List.of("1/Ada", "1/Grace"), stream.toList());
            }
            assertEquals(2, applied.get());

            final BoundStatement stmt = mock(BoundStatement.class);
            try (Stream<TestEntity> stmtStream = fixture.executor.stream(stmt, (cds, row) -> new TestEntity())) {
                assertEquals(2, stmtStream.count());
            }
        }
    }

    @Test
    public void executeOverloadsAndParameterValidation() {
        try (Fixture zeroVar = new Fixture(CodecRegistry.DEFAULT, false, new String[0])) {
            assertNotNull(zeroVar.executor.execute("SELECT * FROM test"));
            assertNotNull(zeroVar.executor.execute(mock(BoundStatement.class)));

            final IllegalArgumentException tooMany = assertThrows(IllegalArgumentException.class,
                    () -> zeroVar.executor.execute("SELECT * FROM parameterless_query", 1L));
            assertTrue(tooMany.getMessage().contains("expected 0 but got 1"), tooMany.getMessage());

            zeroVar.executor.execute("SELECT * FROM test", (Map<String, Object>) null);
        }

        try (Fixture oneVar = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "id" }, DataTypes.BIGINT)) {
            assertNotNull(oneVar.executor.execute("SELECT * FROM test WHERE id = ?", 1L));
            assertNotNull(oneVar.executor.execute("SELECT * FROM test WHERE id = :id", Map.of("id", 1L)));

            final IllegalArgumentException tooMany = assertThrows(IllegalArgumentException.class,
                    () -> oneVar.executor.execute("SELECT * FROM one_parameter_query WHERE id = ?", 1L, 2L));
            assertTrue(tooMany.getMessage().contains("Too many parameters"), tooMany.getMessage());
            assertTrue(tooMany.getMessage().contains("expected 1 but got 2"), tooMany.getMessage());

            final IllegalArgumentException missing = assertThrows(IllegalArgumentException.class,
                    () -> oneVar.executor.prepareStatement("SELECT * FROM users WHERE id = ?"));
            assertTrue(missing.getMessage().contains("expected 1"), missing.getMessage());
        }

        try (Fixture twoVars = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "firstName", "lastName" }, DataTypes.TEXT, DataTypes.TEXT)) {
            final IllegalArgumentException missing = assertThrows(IllegalArgumentException.class,
                    () -> twoVars.executor.execute("SELECT * FROM test WHERE first_name = :firstName AND last_name = :lastName", Map.of("firstName", "John")));
            assertTrue(missing.getMessage().contains("Missing required parameter"), missing.getMessage());
        }
    }

    @Test
    public void executeWithNullMapDoesNotBindNullToSingleMarkerQuery() {
        try (Fixture fixture = Fixture.single(DataTypes.TEXT)) {
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.execute("DELETE FROM t WHERE id = :id", (Map<String, Object>) null));
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.async().execute("DELETE FROM t WHERE id = :id", (Map<String, Object>) null));
            assertTrue(fixture.binds.isEmpty());
        }
    }

    @Test
    public void syncDeleteRejectsEmptyPropNames() {
        final TestEntity entity = new TestEntity();
        entity.setId(1L);
        entity.setName("Ada");
        final Condition where = Filters.eq("id", 1L);
        final List<String> empty = new ArrayList<>();

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "id" }, DataTypes.INT)) {
            assertAll(() -> assertNotNull(fixture.executor.delete(entity, (Collection<String>) null)),
                    () -> assertThrows(IllegalArgumentException.class, () -> fixture.executor.delete(entity, empty)),
                    () -> assertNotNull(fixture.executor.delete(TestEntity.class, (Collection<String>) null, 1L)),
                    () -> assertThrows(IllegalArgumentException.class, () -> fixture.executor.delete(TestEntity.class, empty, 1L)),
                    () -> assertNotNull(fixture.executor.delete(TestEntity.class, (Collection<String>) null, where)),
                    () -> assertThrows(IllegalArgumentException.class, () -> fixture.executor.delete(TestEntity.class, empty, where)),
                    () -> assertNotNull(fixture.executor.batchDelete(List.of(entity), null)),
                    () -> assertThrows(IllegalArgumentException.class, () -> fixture.executor.batchDelete(List.of(entity), empty)));
        }
    }

    // ---- close() ----

    @Test
    public void closeClosesOpenSessionSkipsClosedSessionAndPropagatesSuppressedPoolError() throws Exception {
        final CqlSession openSession = mockSession(CodecRegistry.DEFAULT);
        when(openSession.isClosed()).thenReturn(false);
        final CassandraExecutor exec = new CassandraExecutor(openSession);
        exec.close();
        verify(openSession, times(1)).close();

        final CqlSession alreadyClosed = mockSession(CodecRegistry.DEFAULT);
        when(alreadyClosed.isClosed()).thenReturn(true);
        new CassandraExecutor(alreadyClosed).close();
        verify(alreadyClosed, never()).close();

        final CqlSession failingTrySession = mockSession(CodecRegistry.DEFAULT);
        final IllegalStateException expected = new IllegalStateException("mapper failed");
        final IllegalStateException thrown = assertThrows(IllegalStateException.class, () -> {
            try (CassandraExecutor owned = new CassandraExecutor(failingTrySession)) {
                assertSame(failingTrySession, owned.session());
                throw expected;
            }
        });
        assertSame(expected, thrown);
        verify(failingTrySession).close();

        final CqlSession bothFailSession = mockSession(CodecRegistry.DEFAULT);
        final CassandraExecutor bothFailExec = new CassandraExecutor(bothFailSession);
        final RuntimeException sessionFailure = new IllegalStateException("session close failed");
        final RuntimeException poolFailure = new IllegalArgumentException("pool close failed");
        doThrow(sessionFailure).when(bothFailSession).close();

        final Field poolField = CassandraExecutor.class.getDeclaredField("preparedStatementPool");
        poolField.setAccessible(true);
        ((KeyedObjectPool<?, ?>) poolField.get(bothFailExec)).close();

        @SuppressWarnings("unchecked")
        final KeyedObjectPool<Object, ?> mockPool = mock(KeyedObjectPool.class);
        doThrow(poolFailure).when(mockPool).close();
        poolField.set(bothFailExec, mockPool);

        final RuntimeException closeFailure = assertThrows(RuntimeException.class, bothFailExec::close);
        assertSame(sessionFailure, closeFailure);
        assertEquals(1, closeFailure.getSuppressed().length);
        assertSame(poolFailure, closeFailure.getSuppressed()[0]);
    }

    // ---- Map-entity class CRUD ----

    @Test
    public void mapEntityClassQueriesUpdatesAndDeletesWorkWithoutGetterDerivedColumns() {
        final List<String> preparedQueries = new ArrayList<>();
        final CqlSession session = mockMapEntitySession(preparedQueries);

        try (CassandraExecutor executor = new CassandraExecutor(session)) {
            preparedQueries.clear();

            executor.get(KeyedMapRow.class, 7L);
            assertPrepared(preparedQueries, "SELECT * FROM map_rows WHERE id = ? LIMIT 2");

            executor.list(KeyedMapRow.class, Filters.eq("name", "x"));
            assertPrepared(preparedQueries, "SELECT * FROM map_rows WHERE name = ?");

            executor.findFirst(KeyedMapRow.class, Filters.eq("name", "x"));
            assertPrepared(preparedQueries, "SELECT * FROM map_rows WHERE name = ? LIMIT 1");

            executor.get(KeyedMapRow.class, List.of("name"), 7L);
            assertPrepared(preparedQueries, "SELECT name FROM map_rows WHERE id = ? LIMIT 2");
            executor.exists(KeyedMapRow.class, 7L);
            assertPrepared(preparedQueries, "SELECT id FROM map_rows WHERE id = ? LIMIT 1");
            executor.count(KeyedMapRow.class, Filters.eq("name", "x"));
            assertPrepared(preparedQueries, "SELECT count(*) FROM map_rows WHERE name = ?");

            final KeyedMapRow row = new KeyedMapRow();
            row.setId(7L);
            row.put("name", "x");
            executor.update(row);
            assertPrepared(preparedQueries, "UPDATE map_rows SET name = ? WHERE id = ?");

            executor.update(KeyedMapRow.class, Map.of("name", "y"), Filters.eq("id", 7L));
            assertPrepared(preparedQueries, "UPDATE map_rows SET name = ? WHERE id = ?");

            assertAll(() -> {
                executor.delete(row);
                assertPrepared(preparedQueries, "DELETE FROM map_rows WHERE id = ?");
            }, () -> {
                executor.delete(KeyedMapRow.class, Filters.eq("name", "x"));
                assertPrepared(preparedQueries, "DELETE FROM map_rows WHERE name = ?");
            }, () -> {
                executor.delete(KeyedMapRow.class, List.of("name"), 7L);
                assertPrepared(preparedQueries, "DELETE name FROM map_rows WHERE id = ?");
            });
            assertEquals(3, preparedQueries.stream().filter(q -> q.startsWith("DELETE")).count(), preparedQueries::toString);

            final KeyedMapRow insertRow = new KeyedMapRow();
            insertRow.put("id", 1);
            insertRow.put("name", "Ada");
            assertNotNull(executor.prepareInsert(insertRow));

            final KeyedMapRow badKeyRow = new KeyedMapRow();
            badKeyRow.put("id", 1);
            @SuppressWarnings({ "rawtypes", "unchecked" })
            final Map rawEntity = badKeyRow;
            rawEntity.put(42, "not a property name");
            final IllegalArgumentException nonStringKey = assertThrows(IllegalArgumentException.class, () -> executor.update(badKeyRow));
            assertTrue(nonStringKey.getMessage().contains("Map entity keys must be property names"), nonStringKey.getMessage());
        }
    }

    @Test
    public void updateOfMapEntityExcludesItsCanonicalAcronymKeyEntry() {
        final List<String> preparedQueries = new ArrayList<>();
        final CqlSession session = mockMapEntitySession(preparedQueries);
        CassandraExecutorBase.registerKeys(UrlKeyedMapRow.class, List.of("URL"));

        try (CassandraExecutor executor = new CassandraExecutor(session)) {
            preparedQueries.clear();
            assertEquals(List.of("url"), CassandraExecutorBase.getKeyNames(UrlKeyedMapRow.class));

            final UrlKeyedMapRow row = new UrlKeyedMapRow();
            row.setURL("u1");
            row.put("label", "x");

            assertEquals(List.of("label"), List.copyOf(CassandraExecutorBase.defaultUpdatePropNamesOf(row, NamingPolicy.SNAKE_CASE)));

            executor.update(row);
            assertTrue(preparedQueries.stream().anyMatch(q -> q.startsWith("UPDATE url_rows SET label = ? WHERE ")), preparedQueries::toString);
            assertFalse(preparedQueries.stream().anyMatch(q -> q.contains("SET URL") || q.contains("SET url") || q.contains(", URL =")),
                    preparedQueries::toString);
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(UrlKeyedMapRow.class);
        }
    }

    // ---- Prepared-statement caching, keyspace scoping, pool lifecycle, debug logging ----

    @Test
    public void prepareStatementCachesResolvedCqlAndReturnsFreshBoundStatements() {
        final CqlSession session = mockSession(CodecRegistry.DEFAULT);
        final String firstCql = "SELECT * FROM mapper_cache_first";
        final String secondCql = "SELECT * FROM mapper_cache_second";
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

        try (CassandraExecutor mappedExecutor = new CassandraExecutor(session, null, mapper)) {
            assertSame(firstBound, mappedExecutor.prepareStatement("lookup"));
            assertSame(nextFirstBound, mappedExecutor.prepareStatement("lookup"));
            assertNotSame(firstBound, nextFirstBound);
            verify(session, times(1)).prepare(firstCql);

            mapper.remove("lookup");
            mapper.add("lookup", secondCql);

            assertSame(secondBound, mappedExecutor.prepareStatement("lookup"));
            verify(session, times(1)).prepare(secondCql);
        }
    }

    @Test
    public void preparedStatementPoolScopesEntriesByCurrentSessionKeyspace() {
        checkKeyspaceSwitch(ProtocolVersion.V5);
        checkKeyspaceSwitch(ProtocolVersion.V4);
    }

    @Test
    public void longQueriesAndExecutesAfterCloseBypassStatementPool() {
        final String longQuery = "SELECT v FROM t WHERE id = ? AND note = '" + "x".repeat(1100) + "'";
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "v" }, DataTypes.TEXT)) {
            fixture.executor.execute(longQuery, "a");
            assertTrue(longQuery.length() > 1024);
            verify(fixture.executor.session()).prepare(longQuery);
        }

        final String shortQuery = "SELECT v FROM t WHERE id = ?";
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "v" }, DataTypes.TEXT)) {
            fixture.executor.execute(shortQuery, "a");
            fixture.executor.close();
            fixture.executor.execute(shortQuery, "b");
            verify(fixture.executor.session(), times(2)).prepare(shortQuery);
        }
    }

    @Test
    public void closedStatementCacheIsTreatedAsMiss() throws Exception {
        final CqlSession session = mockSession(CodecRegistry.DEFAULT);
        final PreparedStatement prepared = mock(PreparedStatement.class);
        final ColumnDefinitions noVariables = variableDefinitions(new String[0]);
        when(prepared.getVariableDefinitions()).thenReturn(noVariables);
        when(prepared.bind(any(Object[].class))).thenReturn(mock(BoundStatement.class));
        when(session.prepare(anyString())).thenReturn(prepared);

        try (CassandraExecutor executor = new CassandraExecutor(session)) {
            executor.execute("SELECT * FROM cache_miss_test");
            verify(session, times(1)).prepare(anyString());
            executor.execute("SELECT * FROM cache_miss_test");
            verify(session, times(1)).prepare(anyString());

            final Field poolField = CassandraExecutor.class.getDeclaredField("preparedStatementPool");
            poolField.setAccessible(true);
            ((KeyedObjectPool<?, ?>) poolField.get(executor)).close();

            assertAll(() -> executor.execute("SELECT * FROM cache_miss_test"), () -> executor.execute("SELECT k FROM cache_miss_test", new Object[0]),
                    () -> verify(session, times(3)).prepare(anyString()));
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void onlyClosedStatementCacheIsMiss() throws Exception {
        final CqlSession session = mockSession(CodecRegistry.DEFAULT);
        final PreparedStatement prepared = mock(PreparedStatement.class);
        final ColumnDefinitions noVariables = variableDefinitions(new String[0]);
        when(prepared.getVariableDefinitions()).thenReturn(noVariables);
        when(prepared.bind(any(Object[].class))).thenReturn(mock(BoundStatement.class));
        when(session.prepare(anyString())).thenReturn(prepared);

        final CassandraExecutor executor = new CassandraExecutor(session);
        final Field poolField = CassandraExecutor.class.getDeclaredField("preparedStatementPool");
        poolField.setAccessible(true);
        final KeyedObjectPool<Object, PoolableAdapter<PreparedStatement>> realPool = (KeyedObjectPool<Object, PoolableAdapter<PreparedStatement>>) poolField
                .get(executor);
        final KeyedObjectPool<Object, PoolableAdapter<PreparedStatement>> failingPool = mock(KeyedObjectPool.class);
        final IllegalStateException getFailure = new IllegalStateException("cache get failed while open");
        final IllegalStateException putFailure = new IllegalStateException("cache put failed while open");

        try {
            poolField.set(executor, failingPool);

            when(failingPool.isClosed()).thenReturn(false);
            when(failingPool.get(any())).thenThrow(getFailure);
            assertSame(getFailure, assertThrows(IllegalStateException.class, () -> executor.execute("SELECT * FROM open_pool_cache")));
            verify(session, never()).prepare(anyString());

            reset(failingPool);
            when(failingPool.isClosed()).thenReturn(false);
            when(failingPool.get(any())).thenReturn(null);
            when(failingPool.put(any(), any())).thenThrow(putFailure);
            assertSame(putFailure, assertThrows(IllegalStateException.class, () -> executor.execute("SELECT * FROM open_pool_cache")));
            verify(session, times(1)).prepare(anyString());

            reset(failingPool);
            when(failingPool.isClosed()).thenReturn(false, true, true, true, true, true);
            when(failingPool.get(any())).thenThrow(new IllegalStateException("GenericKeyedObjectPool has been closed"));
            when(failingPool.put(any(), any())).thenThrow(new IllegalStateException("GenericKeyedObjectPool has been closed"));
            executor.execute("SELECT * FROM open_pool_cache");
            verify(session, times(2)).prepare(anyString());

            reset(failingPool);
            when(failingPool.isClosed()).thenReturn(true);
            executor.execute("SELECT k FROM open_pool_cache", new Object[0]);
            verify(session, times(3)).prepare(anyString());
            verify(failingPool, never()).get(any());
            verify(failingPool, never()).put(any(), any());
        } finally {
            poolField.set(executor, realPool);
            executor.close();
        }
    }

    @Test
    @SuppressWarnings({ "unchecked", "deprecation" })
    public void legacyOnlyClosedStatementCacheIsMiss() throws Exception {
        final com.datastax.driver.core.Session session = mock(com.datastax.driver.core.Session.class);
        final com.datastax.driver.core.Cluster cluster = mock(com.datastax.driver.core.Cluster.class);
        final com.datastax.driver.core.Configuration configuration = mock(com.datastax.driver.core.Configuration.class);
        final com.datastax.driver.core.ProtocolOptions protocolOptions = mock(com.datastax.driver.core.ProtocolOptions.class);
        when(session.init()).thenReturn(session);
        when(session.getCluster()).thenReturn(cluster);
        when(cluster.getConfiguration()).thenReturn(configuration);
        when(configuration.getCodecRegistry()).thenReturn(new com.datastax.driver.core.CodecRegistry());
        when(configuration.getProtocolOptions()).thenReturn(protocolOptions);
        when(protocolOptions.getProtocolVersion()).thenReturn(com.datastax.driver.core.ProtocolVersion.V4);
        final com.datastax.driver.core.PreparedStatement prepared = mock(com.datastax.driver.core.PreparedStatement.class);
        final com.datastax.driver.core.ColumnDefinitions noVariables = mock(com.datastax.driver.core.ColumnDefinitions.class);
        when(noVariables.size()).thenReturn(0);
        when(prepared.getVariables()).thenReturn(noVariables);
        when(prepared.bind(any(Object[].class))).thenAnswer(inv -> mock(com.datastax.driver.core.BoundStatement.class, Mockito.RETURNS_SELF));
        when(session.prepare(anyString())).thenReturn(prepared);

        final com.landawn.abacus.da.cassandra.v3.CassandraExecutor executor = new com.landawn.abacus.da.cassandra.v3.CassandraExecutor(session);
        final Field poolField = com.landawn.abacus.da.cassandra.v3.CassandraExecutor.class.getDeclaredField("preparedStatementPool");
        poolField.setAccessible(true);
        final KeyedObjectPool<Object, PoolableAdapter<com.datastax.driver.core.PreparedStatement>> realPool = (KeyedObjectPool<Object, PoolableAdapter<com.datastax.driver.core.PreparedStatement>>) poolField
                .get(executor);
        final KeyedObjectPool<Object, PoolableAdapter<com.datastax.driver.core.PreparedStatement>> failingPool = mock(KeyedObjectPool.class);
        final IllegalStateException getFailure = new IllegalStateException("cache get failed while open");
        final IllegalStateException putFailure = new IllegalStateException("cache put failed while open");

        try {
            poolField.set(executor, failingPool);

            when(failingPool.isClosed()).thenReturn(false);
            when(failingPool.get(any())).thenThrow(getFailure);
            assertSame(getFailure, assertThrows(IllegalStateException.class, () -> executor.execute("SELECT * FROM legacy_cache")));
            verify(session, never()).prepare(anyString());

            reset(failingPool);
            when(failingPool.isClosed()).thenReturn(false);
            when(failingPool.get(any())).thenReturn(null);
            when(failingPool.put(any(), any())).thenThrow(putFailure);
            assertSame(putFailure, assertThrows(IllegalStateException.class, () -> executor.execute("SELECT * FROM legacy_cache")));
            verify(session, times(1)).prepare(anyString());

            reset(failingPool);
            when(failingPool.isClosed()).thenReturn(false, true, true, true, true, true);
            when(failingPool.get(any())).thenThrow(new IllegalStateException("GenericKeyedObjectPool has been closed"));
            when(failingPool.put(any(), any())).thenThrow(new IllegalStateException("GenericKeyedObjectPool has been closed"));
            executor.execute("SELECT * FROM legacy_cache");
            verify(session, times(2)).prepare(anyString());

            reset(failingPool);
            when(failingPool.isClosed()).thenReturn(true);
            executor.execute("SELECT k FROM legacy_cache", new Object[0]);
            verify(session, times(3)).prepare(anyString());
            verify(failingPool, never()).get(any());
            verify(failingPool, never()).put(any(), any());
        } finally {
            poolField.set(executor, realPool);
            executor.close();
        }
    }

    @Test
    public void prepareLogsCqlWhenDebugIsEnabled() throws Exception {
        try (var ignored = TestLogging.enableDebug(CassandraExecutor.class);
             Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[0])) {
            fixture.executor.execute("SELECT 1");
            verify(fixture.executor.session()).prepare(eq("SELECT 1"));
        }
    }

    // ---- prepareStatement(), bind(), configStatement() ----

    @Test
    public void parameterlessStatementsAcceptSingleEmptyContainerOnly() {
        final PreparedStatement prepared = mock(PreparedStatement.class);
        final ColumnDefinitions noVars = variableDefinitions(new String[0]);
        final BoundStatement bound = mock(BoundStatement.class);
        final AtomicInteger noArgBinds = new AtomicInteger();
        final List<Object[]> argBinds = new ArrayList<>();
        when(prepared.getVariableDefinitions()).thenReturn(noVars);
        when(prepared.bind()).thenAnswer(inv -> {
            noArgBinds.incrementAndGet();
            return bound;
        });
        when(prepared.bind(any(Object[].class))).thenAnswer(inv -> {
            argBinds.add(((Object[]) inv.getRawArguments()[0]).clone());
            return bound;
        });
        final CqlSession session = sessionFor(CodecRegistry.DEFAULT, prepared);
        when(session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));

        try (CassandraExecutor executor = new CassandraExecutor(session)) {
            final String query = "SELECT * FROM parameterless_query";
            for (final Object emptyContainer : new Object[] { new HashMap<String, Object>(), List.of(), new Object[0] }) {
                assertSame(bound, executor.prepareStatement(query, emptyContainer));
            }
            assertEquals(3, noArgBinds.get() + argBinds.size());
            assertTrue(argBinds.stream().allMatch(a -> a.length == 0));

            final IllegalArgumentException nonEmpty = assertThrows(IllegalArgumentException.class, () -> executor.prepareStatement(query, List.of(1L)));
            assertTrue(nonEmpty.getMessage().contains("Too many parameters"), nonEmpty.getMessage());
            assertThrows(IllegalArgumentException.class, () -> executor.prepareStatement(query, 1L));
            assertThrows(IllegalArgumentException.class, () -> executor.execute("INSERT INTO t (v) VALUES (1)", "x"));
        }
    }

    @Test
    public void prepareStatementRejectsNullPreparedVariableNameFromMapAndBean() {
        final CqlIdentifier missing = mock(CqlIdentifier.class);
        when(missing.asInternal()).thenReturn(null);
        final PreparedStatement prepared = mock(PreparedStatement.class);
        final ColumnDefinitions vars = mock(ColumnDefinitions.class);
        final ColumnDefinition c0 = mock(ColumnDefinition.class);
        final ColumnDefinition c1 = mock(ColumnDefinition.class);
        when(vars.size()).thenReturn(2);
        when(vars.get(0)).thenReturn(c0);
        when(vars.get(1)).thenReturn(c1);
        when(c0.getName()).thenReturn(missing);
        when(c0.getType()).thenReturn(DataTypes.TEXT);
        when(c1.getName()).thenReturn(CqlIdentifier.fromInternal("right"));
        when(c1.getType()).thenReturn(DataTypes.TEXT);
        when(prepared.getVariableDefinitions()).thenReturn(vars);

        try (CassandraExecutor executor = new CassandraExecutor(sessionFor(CodecRegistry.DEFAULT, prepared))) {
            final String query = "UPDATE line_rows SET left = ?, right = ?";
            final IllegalArgumentException fromMap = assertThrows(IllegalArgumentException.class,
                    () -> executor.execute(query, Map.of("left", "a", "right", "b")));
            final IllegalArgumentException fromBean = assertThrows(IllegalArgumentException.class, () -> executor.execute(query, new NamedBindBean()));

            assertEquals("Parameter name at index 0 is null", fromMap.getMessage());
            assertEquals("Parameter name at index 0 is null", fromBean.getMessage());
        }
    }

    @Test
    public void bindHandlesNullVarargsAndBindExplicitRejectsExcessParametersWithIllegalArgumentException() {
        final PreparedStatement mockPrepared = mock(PreparedStatement.class);
        final BoundStatement mockBound = mock(BoundStatement.class);
        when(mockPrepared.bind()).thenReturn(mockBound);
        try (CassandraExecutor executor = new CassandraExecutor(sessionFor(CodecRegistry.DEFAULT, mockPrepared))) {
            assertSame(mockBound, executor.bind(mockPrepared, (Object[]) null));
            verify(mockPrepared, times(1)).bind();
        }

        final DefaultCodecRegistry registry = new DefaultCodecRegistry("bind-explicit-excess");
        final var streetList = mappedCodec(TypeCodecs.listOf(TypeCodecs.udtOf(ADDR)), GenericType.listOf(DummyJsonPayload.class),
                rows -> List.of(addr("Oak", 1)), stored -> List.of());
        registry.register(streetList);
        final ColumnDefinitions variables = variableDefinitions(new String[] { "c" }, DataTypes.listOf(ADDR));
        final PreparedStatement realPrepared = new DefaultPreparedStatement(ByteBuffer.wrap(new byte[] { 1 }), SINGLE_POSITIONAL, variables, List.of(), null,
                definitions(), null, Map.of(), null, null, null, null, null, Map.of(), null, null, null, 0, null, null, false, registry,
                ProtocolVersion.DEFAULT);
        try (CassandraExecutor executor = new CassandraExecutor(sessionFor(registry, realPrepared))) {
            assertThrows(IllegalArgumentException.class, () -> executor.bind(realPrepared, List.of(addr("Elm", 2)), "extra"));
        }
    }

    @Test
    public void generatedInsertDistinguishesLiteralValuesFromExplicitNullsAndRejectsMetadataMismatch() {
        try (Fixture zeroFixture = new Fixture(CodecRegistry.DEFAULT, false, new String[0])) {
            zeroFixture.executor.prepareBatchInsertStatement(InsertMetaBean.class, List.of(Map.of("labels", SqlExpression.of("now()"))), null);
            assertEquals(1, zeroFixture.binds.size());
            assertEquals(0, zeroFixture.binds.getFirst().length);

            zeroFixture.binds.clear();
            final var error = assertThrows(IllegalArgumentException.class,
                    () -> zeroFixture.executor.prepareBatchInsertStatement(InsertMetaBean.class, List.of(Map.of("labels", "a")), null));
            assertTrue(error.getMessage().startsWith("Too many parameters for parameterless query: expected 0 but got 1"), error::getMessage);
            assertTrue(zeroFixture.binds.isEmpty());
        }

        try (Fixture oneFixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "labels" }, DataTypes.TEXT)) {
            oneFixture.executor.prepareBatchInsertStatement(InsertMetaBean.class, List.of(Collections.singletonMap("labels", null)), null);
            assertEquals(1, oneFixture.binds.size());
            assertEquals(1, oneFixture.binds.getFirst().length);
            assertNull(oneFixture.binds.getFirst()[0]);

            oneFixture.binds.clear();
            final var error = assertThrows(IllegalArgumentException.class,
                    () -> oneFixture.executor.prepareBatchInsertStatement(InsertMetaBean.class, List.of(Map.of("labels", "a", "notes", "b")), null));
            assertTrue(error.getMessage().startsWith("Too many parameters for parameterized query: expected 1 but got 2"), error::getMessage);
            assertTrue(oneFixture.binds.isEmpty());
        }

        try (Fixture twoFixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "labels", "notes" }, DataTypes.TEXT, DataTypes.TEXT)) {
            final var error = assertThrows(IllegalArgumentException.class,
                    () -> twoFixture.executor.prepareBatchInsertStatement(InsertMetaBean.class, List.of(Map.of("labels", "a")), null));
            assertTrue(error.getMessage().startsWith("Not enough parameters for parameterized query: expected 2 but got 1"), error::getMessage);
            assertTrue(twoFixture.binds.isEmpty());
        }
    }

    @Test
    public void configStatementHandlesNullStatementAndAppliesSettings() {
        final CqlSession session = mockSession(CodecRegistry.DEFAULT);
        try (CassandraExecutor noSettings = new CassandraExecutor(session, null);
             CassandraExecutor emptySettings = new CassandraExecutor(session, new StatementSettings());
             CassandraExecutor traceSettings = new CassandraExecutor(session, new StatementSettings().traceQuery(true))) {
            assertNull(noSettings.configStatement(null));
            assertNull(emptySettings.configStatement(null));
            assertTrue(assertThrows(IllegalArgumentException.class, () -> traceSettings.configStatement(null)).getMessage().contains("stmt"));
        }

        final StatementSettings traceOnly = StatementSettings.builder().traceQuery(Boolean.TRUE).build();
        final StatementSettings all = StatementSettings.builder()
                .consistency(ConsistencyLevel.LOCAL_ONE)
                .serialConsistency(ConsistencyLevel.LOCAL_SERIAL)
                .fetchSize(50)
                .timeout(Duration.ofSeconds(2))
                .traceQuery(Boolean.TRUE)
                .build();

        for (final StatementSettings settings : List.of(traceOnly, all)) {
            final ColumnDefinitions vars = variableDefinitions(new String[] { "v" }, DataTypes.TEXT);
            final PreparedStatement prepared = mock(PreparedStatement.class);
            when(prepared.getVariableDefinitions()).thenReturn(vars);
            when(prepared.bind(any(Object[].class))).thenReturn(mock(BoundStatement.class, Mockito.RETURNS_SELF));
            final CqlSession s = sessionFor(CodecRegistry.DEFAULT, prepared);
            when(s.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));
            try (CassandraExecutor configured = new CassandraExecutor(s, settings)) {
                assertNotNull(configured.execute("SELECT v FROM t WHERE id = ?", "a"));
            }
        }
    }

    // ---- Positional-SP scoping ----

    @Test
    public void positionalSpSingleMapAndCollectionArgumentsBindPositionallySyncAndAsync() throws Exception {
        final DataType mapType = DataTypes.mapOf(DataTypes.TEXT, DataTypes.INT);
        final Map<String, Integer> mapValue = Map.of("otherKey", 9);

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "tags" }, mapType)) {
            final SP sp = PSC.insert(Map.of("tags", mapValue)).into("items").build();
            fixture.executor.execute(sp);
            assertEquals(1, fixture.binds.size());
            assertEquals(mapValue, fixture.binds.get(0)[0]);

            fixture.binds.clear();
            when(fixture.executor.session().executeAsync(any(Statement.class))).thenReturn(CompletableFuture.completedFuture(mock(AsyncResultSet.class)));
            fixture.executor.async().execute(sp).get();
            assertEquals(1, fixture.binds.size());
            assertEquals(mapValue, fixture.binds.get(0)[0]);
        }

        final DataType listType = DataTypes.listOf(DataTypes.TEXT);
        final List<String> listValue = List.of("a", "b");

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "items" }, listType)) {
            when(fixture.executor.session().execute(any(Statement.class))).thenAnswer(inv -> singleRowResultSet("items", listValue));
            final List<ContainerConditionBean> syncRows = fixture.executor.list(ContainerConditionBean.class, Filters.eq("items", listValue));
            assertEquals(1, syncRows.size());
            assertEquals(listValue, fixture.binds.get(0)[0]);

            fixture.binds.clear();
            final List<ContainerConditionBean> arraySyncRows = fixture.executor.list(ContainerConditionBean.class,
                    Filters.eq("items", new String[] { "a", "b" }));
            assertEquals(1, arraySyncRows.size());
            assertEquals(1, fixture.binds.size());
            assertEquals(listValue, fixture.binds.get(0)[0]);

            fixture.binds.clear();
            final AsyncResultSet asyncRs = asyncPage(singleRowResultSet("items", listValue));
            when(fixture.executor.session().executeAsync(any(Statement.class))).thenReturn(CompletableFuture.completedFuture(asyncRs));
            final List<ContainerConditionBean> arrayAsyncRows = fixture.executor.async()
                    .list(ContainerConditionBean.class, Filters.eq("items", new String[] { "a", "b" }))
                    .get();
            assertEquals(1, arrayAsyncRows.size());
            assertEquals(listValue, arrayAsyncRows.get(0).getItems());
            assertEquals(1, fixture.binds.size());
            assertEquals(listValue, fixture.binds.get(0)[0]);

            fixture.binds.clear();
            fixture.executor.batchInsert(ContainerConditionBean.class, List.of(Map.of("items", new String[] { "a", "b" })), BatchType.LOGGED);
            assertEquals(1, fixture.binds.size());
            assertEquals(listValue, fixture.binds.get(0)[0]);
        }
    }

    @Test
    public void everyConditionEntryPointBindsSpPositionallyAndClearsScope() throws Exception {
        final DataType listType = DataTypes.listOf(DataTypes.TEXT);
        final List<String> listValue = List.of("a", "b");
        final ColumnDefinitions itemVars = variableDefinitions(new String[] { "items" }, listType);
        final PreparedStatement prepared = mock(PreparedStatement.class);
        when(prepared.getVariableDefinitions()).thenReturn(itemVars);
        final List<Object[]> binds = new ArrayList<>();
        final List<Boolean> scopeAtBind = new ArrayList<>();
        final AtomicReference<String> lastQuery = new AtomicReference<>("");
        when(prepared.bind(any(Object[].class))).thenAnswer(inv -> {
            binds.add(((Object[]) inv.getRawArguments()[0]).clone());
            scopeAtBind.add(CassandraExecutorBase.isPositionalSpParameters());
            return mock(BoundStatement.class);
        });
        final CqlSession session = sessionFor(CodecRegistry.DEFAULT, prepared);
        when(session.execute(any(Statement.class)))
                .thenAnswer(inv -> lastQuery.get().contains("count(") ? singleRowResultSet("count", 1L) : singleRowResultSet("items", listValue));
        final AsyncResultSet asyncCountRs = asyncPage(singleRowResultSet("count", 1L));
        final AsyncResultSet asyncListRs = asyncPage(singleRowResultSet("items", listValue));
        when(session.executeAsync(any(Statement.class)))
                .thenAnswer(inv -> CompletableFuture.completedFuture(lastQuery.get().contains("count(") ? asyncCountRs : asyncListRs));

        try (CassandraExecutor executor = new CassandraExecutor(session)) {
            final AsyncCassandraExecutor async = executor.async();
            final Class<ContainerConditionBean> cls = ContainerConditionBean.class;
            final List<String> select = List.of("items");
            final SP sp = PSC.update("container_condition_bean").set("items").where(Filters.eq("items", listValue)).build();

            final Map<String, Throwables.Callable<Object, Exception>> entryPoints = new LinkedHashMap<>();
            entryPoints.put("exists", () -> executor.exists(cls, Filters.eq("items", listValue)));
            entryPoints.put("count", () -> executor.count(cls, Filters.eq("items", listValue)));
            entryPoints.put("findFirst", () -> executor.findFirst(cls, select, Filters.eq("items", listValue)).orElseThrow());
            entryPoints.put("list", () -> executor.list(cls, select, Filters.eq("items", listValue)));
            entryPoints.put("query", () -> executor.query(cls, select, Filters.eq("items", listValue)));
            entryPoints.put("queryForSingleValue", () -> executor.queryForSingleValue(cls, List.class, "items", Filters.eq("items", listValue)));
            entryPoints.put("queryForSingleNonNull", () -> executor.queryForSingleNonNull(cls, List.class, "items", Filters.eq("items", listValue)));
            entryPoints.put("stream", () -> executor.stream(cls, select, Filters.eq("items", listValue)).toList());
            entryPoints.put("execute(SP)", () -> executor.execute(sp));
            entryPoints.put("async exists", () -> async.exists(cls, Filters.eq("items", listValue)).get());
            entryPoints.put("async count", () -> async.count(cls, Filters.eq("items", listValue)).get());
            entryPoints.put("async findFirst", () -> async.findFirst(cls, select, Filters.eq("items", listValue)).get().orElseThrow());
            entryPoints.put("async list", () -> async.list(cls, select, Filters.eq("items", listValue)).get());
            entryPoints.put("async query", () -> async.query(cls, select, Filters.eq("items", listValue)).get());
            entryPoints.put("async queryForSingleValue", () -> async.queryForSingleValue(cls, List.class, "items", Filters.eq("items", listValue)).get());
            entryPoints.put("async queryForSingleNonNull", () -> async.queryForSingleNonNull(cls, List.class, "items", Filters.eq("items", listValue)).get());
            entryPoints.put("async stream", () -> async.stream(cls, select, Filters.eq("items", listValue)).get().toList());
            entryPoints.put("async execute(SP)", () -> async.execute(sp).get());

            for (final Map.Entry<String, Throwables.Callable<Object, Exception>> entryPoint : entryPoints.entrySet()) {
                final String name = entryPoint.getKey();
                binds.clear();
                scopeAtBind.clear();
                lastQuery.set(name.endsWith("count") ? "count(" : name);

                assertNotNull(entryPoint.getValue().call(), name);
                assertEquals(1, binds.size(), name);
                assertEquals(1, binds.get(0).length, name);
                assertEquals(listValue, binds.get(0)[0], name);
                assertEquals(List.of(Boolean.FALSE), scopeAtBind, name);
                assertFalse(CassandraExecutorBase.isPositionalSpParameters(), name);
                assertNull(positionalSpThreadLocal().get(), name);
            }

            final IllegalStateException boom = new IllegalStateException("boom");
            doThrow(boom).when(session).execute(any(Statement.class));
            doThrow(boom).when(session).executeAsync(any(Statement.class));
            assertThrows(RuntimeException.class, () -> executor.list(cls, select, Filters.eq("items", listValue)));
            assertNull(positionalSpThreadLocal().get());
            assertThrows(RuntimeException.class, () -> async.list(cls, select, Filters.eq("items", listValue)));
            assertNull(positionalSpThreadLocal().get());
        }
    }

    @Test
    public void positionalSpScopeIsClearedAfterThrowAndRestoredAfterNesting() throws Exception {
        assertFalse(CassandraExecutorBase.isPositionalSpParameters());

        final RuntimeException boom = new RuntimeException("boom");
        assertSame(boom, assertThrows(RuntimeException.class, () -> CassandraExecutorBase.withPositionalSpParameters(() -> {
            assertTrue(CassandraExecutorBase.isPositionalSpParameters());
            throw boom;
        })));
        assertFalse(CassandraExecutorBase.isPositionalSpParameters());
        assertNull(positionalSpThreadLocal().get());

        final String result = CassandraExecutorBase.withPositionalSpParameters(() -> {
            assertSame(boom, assertThrows(RuntimeException.class, () -> CassandraExecutorBase.withPositionalSpParameters(() -> {
                throw boom;
            })));
            assertTrue(CassandraExecutorBase.isPositionalSpParameters());

            final String inner = CassandraExecutorBase.withPositionalSpParameters(() -> "inner");
            assertTrue(CassandraExecutorBase.isPositionalSpParameters());

            return inner;
        });

        assertEquals("inner", result);
        assertFalse(CassandraExecutorBase.isPositionalSpParameters());
        assertNull(positionalSpThreadLocal().get());

        positionalSpThreadLocal().set(Boolean.FALSE);
        try {
            assertFalse(CassandraExecutorBase.isPositionalSpParameters());
            assertEquals(1, (int) CassandraExecutorBase.withPositionalSpParameters(() -> 1));
            assertNull(positionalSpThreadLocal().get());
        } finally {
            positionalSpThreadLocal().remove();
        }
    }

    @Test
    public void reentrantQueryInsideBindCallbackAndRowMappingRunsOutsidePositionalSpScope() {
        final AtomicReference<Boolean> flagInsideBind = new AtomicReference<>();
        final ColumnDefinitions tagVars = variableDefinitions(new String[] { "tags" }, DataTypes.listOf(DataTypes.TEXT));
        final PreparedStatement prepared = mock(PreparedStatement.class);
        when(prepared.getVariableDefinitions()).thenReturn(tagVars);
        when(prepared.bind(any(Object[].class))).thenAnswer(inv -> {
            flagInsideBind.set(CassandraExecutorBase.isPositionalSpParameters());
            return mock(BoundStatement.class);
        });
        final CqlSession bindSession = sessionFor(CodecRegistry.DEFAULT, prepared);
        final ResultSet emptyRs = mock(ResultSet.class);
        when(emptyRs.iterator()).thenReturn(Collections.emptyIterator());
        when(bindSession.execute(any(Statement.class))).thenReturn(emptyRs);

        try (CassandraExecutor executor = new CassandraExecutor(bindSession)) {
            executor.exists(SpEntity.class, Filters.eq("tags", List.of("a", "b")));
            assertEquals(Boolean.FALSE, flagInsideBind.get());
            assertFalse(CassandraExecutorBase.isPositionalSpParameters());
        }

        final CqlSession mappingSession = mockSession(CodecRegistry.DEFAULT);
        when(mappingSession.prepare(anyString())).thenAnswer(inv -> {
            final String cql = inv.getArgument(0);
            final int markers = (int) cql.chars().filter(c -> c == '?').count();
            final PreparedStatement ps = mock(PreparedStatement.class);
            final String[] names = new String[markers];
            final DataType[] types = new DataType[markers];
            for (int i = 0; i < markers; i++) {
                names[i] = "v" + i;
                types[i] = DataTypes.INT;
            }
            final ColumnDefinitions psVars = variableDefinitions(names, types);
            when(ps.getVariableDefinitions()).thenReturn(psVars);
            when(ps.bind(any(Object[].class))).thenAnswer(bindInv -> {
                if (cql.contains("other")) {
                    NESTED_SCOPE_BINDS.add(((Object[]) bindInv.getRawArguments()[0]).clone());
                }
                return mock(BoundStatement.class);
            });
            return ps;
        });

        final ResultSet rows = mock(ResultSet.class);
        when(rows.one()).thenAnswer(inv -> row(definitions("id", "name"), 1, "x"));
        final ResultSet values = mock(ResultSet.class);
        when(values.one()).thenAnswer(inv -> row(definitions("name"), "{\"id\": 2, \"name\": \"y\"}"));
        final AtomicReference<ResultSet> result = new AtomicReference<>(rows);
        when(mappingSession.execute(any(Statement.class))).thenAnswer(inv -> result.get());

        final CassandraExecutor executor = new CassandraExecutor(mappingSession);
        try {
            nestedScopeExecutor = executor;
            NESTED_SCOPE_BINDS.clear();

            assertEquals("x", executor.findFirst(ScopeProbe.class, Filters.eq("id", 1)).get().getName());
            assertEquals(1, NESTED_SCOPE_BINDS.size());
            assertArrayEquals(new Object[] { 1, 2 }, NESTED_SCOPE_BINDS.get(0));

            NESTED_SCOPE_BINDS.clear();
            assertEquals("x", executor.findFirst(ScopeProbe.class, List.of("id", "name"), Filters.eq("id", 1)).get().getName());
            assertArrayEquals(new Object[] { 1, 2 }, NESTED_SCOPE_BINDS.get(0));

            result.set(values);
            NESTED_SCOPE_BINDS.clear();
            assertEquals("y", executor.queryForSingleValue(ScopeProbe.class, ScopeProbe.class, "name", Filters.eq("id", 1)).get().getName());
            assertArrayEquals(new Object[] { 1, 2 }, NESTED_SCOPE_BINDS.get(0));

            NESTED_SCOPE_BINDS.clear();
            assertEquals("y", executor.queryForSingleNonNull(ScopeProbe.class, ScopeProbe.class, "name", Filters.eq("id", 1)).get().getName());
            assertArrayEquals(new Object[] { 1, 2 }, NESTED_SCOPE_BINDS.get(0));
        } finally {
            nestedScopeExecutor = null;
            executor.close();
        }
    }

    // ---- CqlBuilder, ParsedCql & CqlMapper regressions ----

    @Test
    public void cqlBuilderValidationOrderRejectionsAndDefensiveCopies() {
        assertThrows(IllegalArgumentException.class, () -> new CqlBuilder.Dsl(null));
        assertThrows(IllegalArgumentException.class, () -> CqlMapper.requireCqlMapperRoot(null, null));

        final CqlBuilder closed = PSC.insert("id").into("users");
        closed.build();
        assertThrows(IllegalStateException.class, () -> closed.usingTTL(-1));
        assertThrows(IllegalStateException.class, () -> closed.usingTimestamp((Date) null));
        assertThrows(IllegalStateException.class, () -> closed.usingTimestamp(Long.MAX_VALUE));
        assertThrows(IllegalStateException.class, () -> closed.from((String) null));
        assertThrows(IllegalStateException.class, () -> closed.from((String[]) null));
        assertThrows(IllegalStateException.class, () -> closed.from((Collection<String>) null));
        assertThrows(IllegalStateException.class, () -> closed.from((Class<?>) null));

        final CqlBuilder select = PSC.select("id").from("users");
        assertThrows(IllegalStateException.class, () -> select.usingTTL(-1));
        assertThrows(IllegalStateException.class, () -> select.usingTimestamp((Date) null));
        assertEquals("SELECT id FROM users", select.build().query());

        assertThrows(IllegalArgumentException.class, () -> PSC.delete(DeleteItem.class, Set.of("value")).from("items").where(Filters.eq("id", 1)).build());
        assertEquals("DELETE value FROM items WHERE id = ?", PSC.delete(DeleteItem.class).from("items").where(Filters.eq("id", 1)).build().query());
        assertEquals("DELETE FROM items WHERE id = ?", PSC.deleteFrom("items").where(Filters.eq("id", 1)).build().query());
        assertThrows(IllegalArgumentException.class, () -> PSC.delete(KeyOnlyBase.class).from("items").where(Filters.eq("id", 1)).build());

        final SqlDialect backtickDialect = SqlDialect.builder().identifierQuote(SqlDialect.IdentifierQuote.BACKTICK).build();
        final SqlDialect mysqlDialect = SqlDialect.builder().productInfo(SqlDialect.ProductInfo.of("MySQL", "8.0")).build();
        final SqlDialect cassandraDialect = SqlDialect.builder()
                .productInfo(SqlDialect.ProductInfo.of("Apache Cassandra", "5.0"))
                .identifierQuote(SqlDialect.IdentifierQuote.DOUBLE_QUOTE)
                .build();
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> CqlBuilder.Dsl.forDialect(backtickDialect)),
                () -> assertThrows(IllegalArgumentException.class, () -> new CqlBuilder.Dsl(backtickDialect)),
                () -> assertThrows(IllegalArgumentException.class, () -> CqlBuilder.Dsl.forDialect(mysqlDialect)),
                () -> assertThrows(IllegalArgumentException.class, () -> new CqlBuilder.Dsl(mysqlDialect)),
                () -> assertNotNull(CqlBuilder.Dsl.forDialect(cassandraDialect)),
                () -> assertThrows(UnsupportedOperationException.class, () -> PSC.select("id").from("users").toSubQuery()));

        final String selectWithLineComment = PSC.select("id")
                .from("users")
                .where(Filters.eq("id", 1))
                .append(" // allow filtering in comment")
                .allowFiltering()
                .build()
                .query();
        assertEquals("SELECT id FROM users WHERE id = ? // allow filtering in comment\n ALLOW FILTERING", selectWithLineComment);

        final String updateWithIfLineComment = PSC.update("users")
                .set("name", "Ada")
                .where(Filters.eq("id", 1))
                .append(" // conditional")
                .onlyIf(Filters.eq("name", "Old"))
                .build()
                .query();
        assertEquals("UPDATE users SET name = ? WHERE id = ? // conditional\n IF name = ?", updateWithIfLineComment);

        final List<String> callerCols = new ArrayList<>(List.of("firstName", "lastName"));
        final CqlBuilder selectBuilder = PSC.select(callerCols);
        callerCols.add("mutatedAfterStage");
        assertEquals("SELECT first_name AS \"firstName\", last_name AS \"lastName\" FROM account", selectBuilder.from("account").build().query());

        final Map<String, Object> callerProps = new LinkedHashMap<>();
        callerProps.put("firstName", "Ada");
        final CqlBuilder insertBuilder = PSC.insert(callerProps);
        callerProps.put("lastName", "Lovelace");
        final SP insertSp = insertBuilder.into("account").build();
        assertEquals("INSERT INTO account (first_name) VALUES (?)", insertSp.query());
        assertEquals(List.of("Ada"), insertSp.parameters());

        final SP insertIntoSp = PSC.insertInto(AcronymKeyEntity.class, Collections.emptySet()).build();
        assertTrue(insertIntoSp.query().startsWith("INSERT INTO acronym_key_entity ("), insertIntoSp.query());

        try {
            CassandraExecutorBase.registerKeys(RegisteredAcronymEntity.class, List.of("URLId"));
            final String updateCql = PSC.update(RegisteredAcronymEntity.class).where(Filters.eq("urlId", "u1")).build().query();
            assertEquals("UPDATE registered_acronym_entity SET label = ? WHERE url_id = ?", updateCql);
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(RegisteredAcronymEntity.class);
        }
    }

    @Test
    public void parsedCqlAndCqlMapperValidationStreamOwnershipAndXmlRoundTrip() throws Exception {
        final ParsedCql withBackticks = ParsedCql.parse("UPDATE t SET l = [:a, :b], note = '`quoted`' WHERE id = :id");
        assertEquals("UPDATE t SET l = [?, ?], note = '`quoted`' WHERE id = ?", withBackticks.parameterizedCql());
        assertEquals(Map.of(0, "a", 1, "b", 2, "id"), withBackticks.namedParameters());

        final ParsedCql keepCommentsIbatis = ParsedCql
                .parse("-- Keep comments\nUPDATE t SET m = m + { #{k /* inline meta */, jdbcType=TEXT}:#{v} } WHERE id = #{id}");
        assertEquals(3, keepCommentsIbatis.parameterCount());
        assertEquals(Map.of(0, "k", 1, "v", 2, "id"), keepCommentsIbatis.namedParameters());
        assertFalse(keepCommentsIbatis.parameterizedCql().contains("#{"));

        final ParsedCql escapedNamed = ParsedCql.parse("SELECT * FROM t WHERE a = :\"x\\y\" AND b = :'m\\n'");
        assertEquals("SELECT * FROM t WHERE a = ? AND b = ?", escapedNamed.parameterizedCql());
        assertEquals(Map.of(0, "\"x\\y\"", 1, "'m\\n'"), escapedNamed.namedParameters());

        final ParsedCql escapedIbatis = ParsedCql.parse("SELECT * FROM t WHERE a = #{\"x\\y\"} AND b = #{map['m\\n']}");
        assertEquals("SELECT * FROM t WHERE a = ? AND b = ?", escapedIbatis.parameterizedCql());
        assertEquals(Map.of(0, "\"x\\y\"", 1, "map['m\\n']"), escapedIbatis.namedParameters());

        assertThrows(IllegalArgumentException.class, () -> CqlMapper.loadFrom(new File("target/cassandra-missing-mapper.xml"), null));
        final IllegalArgumentException emptyId = assertThrows(IllegalArgumentException.class, () -> new CqlMapper().add("", (ParsedCql) null));
        assertTrue(emptyId.getMessage().contains("id"));

        final TrackingInputStream validStream = new TrackingInputStream("<cqlMapper><cql id='find'>SELECT * FROM items</cql></cqlMapper>");
        assertEquals(1, CqlMapper.loadFrom(validStream).size());
        assertFalse(validStream.closed);

        final TrackingInputStream invalidStream = new TrackingInputStream("<cqlMapper><cql>");
        assertThrows(ParsingException.class, () -> CqlMapper.loadFrom(invalidStream));
        assertFalse(invalidStream.closed);

        final CqlMapper mapper = new CqlMapper();
        mapper.add("qNullAttrs", "SELECT * FROM users WHERE id = ?", null);
        mapper.add("qEmptyAttrs", "SELECT * FROM users WHERE name = ?", Collections.emptyMap());
        mapper.add("qWithAttrs", "SELECT * FROM users WHERE age = ?", Map.of("timeout", "1500"));

        final Field attrsMapField = CqlMapper.class.getDeclaredField("attrsMap");
        attrsMapField.setAccessible(true);
        @SuppressWarnings("unchecked")
        final Map<String, Map<String, String>> internalAttrs = (Map<String, Map<String, String>>) attrsMapField.get(mapper);
        assertEquals(1, internalAttrs.size());
        assertTrue(internalAttrs.containsKey("qWithAttrs"));
        assertSame(ImmutableMap.empty(), mapper.getAttributes("qNullAttrs"));
        assertSame(ImmutableMap.empty(), mapper.getAttributes("qEmptyAttrs"));
        assertNull(mapper.getAttributes("unknownId"));

        final ByteArrayOutputStream baos = new ByteArrayOutputStream();
        mapper.saveTo(baos);
        final CqlMapper reloaded = CqlMapper.loadFrom(new ByteArrayInputStream(baos.toByteArray()));
        assertEquals(mapper, reloaded);
        assertEquals("1500", reloaded.getAttributes("qWithAttrs").get("timeout"));
        assertTrue(reloaded.getAttributes("qEmptyAttrs").isEmpty());
    }

    // ---- helpers and fixtures ----

    private static CqlSession mockSession(final CodecRegistry registry) {
        final CqlSession session = mock(CqlSession.class);
        final DriverContext context = mock(DriverContext.class);
        when(session.getContext()).thenReturn(context);
        when(context.getCodecRegistry()).thenReturn(registry);
        return session;
    }

    private static CqlSession mockMapEntitySession(final List<String> preparedQueries) {
        final CqlSession session = mockSession(CodecRegistry.DEFAULT);
        when(session.prepare(anyString())).thenAnswer(inv -> {
            final String query = inv.getArgument(0);
            preparedQueries.add(query);
            final ParsedCql parsedCql = ParsedCql.parse(query);
            final Map<Integer, String> names = parsedCql.namedParameters();
            final String[] varNames = new String[parsedCql.parameterCount()];
            final DataType[] varTypes = new DataType[parsedCql.parameterCount()];
            for (int i = 0; i < parsedCql.parameterCount(); i++) {
                varNames[i] = names.getOrDefault(i, "p" + i);
                varTypes[i] = DataTypes.TEXT;
            }
            final ColumnDefinitions stmtVars = variableDefinitions(varNames, varTypes);
            final PreparedStatement statement = mock(PreparedStatement.class);
            when(statement.getVariableDefinitions()).thenReturn(stmtVars);
            when(statement.bind(any(Object[].class))).thenReturn(mock(BoundStatement.class));
            when(statement.bind()).thenReturn(mock(BoundStatement.class));
            return statement;
        });

        final ResultSet resultSet = mock(ResultSet.class);
        when(resultSet.iterator()).thenAnswer(inv -> Collections.emptyIterator());
        when(resultSet.one()).thenReturn(null);
        when(resultSet.all()).thenReturn(List.of());
        when(resultSet.getColumnDefinitions()).thenReturn(mock(ColumnDefinitions.class));
        when(session.execute(any(Statement.class))).thenReturn(resultSet);
        return session;
    }

    private static void assertPrepared(final List<String> preparedQueries, final String expected) {
        assertTrue(preparedQueries.contains(expected), () -> "expected " + expected + " in " + preparedQueries);
        assertFalse(preparedQueries.stream().anyMatch(q -> q.contains("empty")), () -> "a getter-derived 'empty' column in " + preparedQueries);
    }

    private static void checkKeyspaceSwitch(final ProtocolVersion version) {
        final PreparedStatement ks1Stmt = mock(PreparedStatement.class);
        final PreparedStatement ks2Stmt = mock(PreparedStatement.class);
        final BoundStatement bound1 = mock(BoundStatement.class);
        final BoundStatement bound2 = mock(BoundStatement.class);
        final ColumnDefinitions emptyVars1 = variableDefinitions(new String[0]);
        final ColumnDefinitions emptyVars2 = variableDefinitions(new String[0]);
        when(ks1Stmt.getVariableDefinitions()).thenReturn(emptyVars1);
        when(ks2Stmt.getVariableDefinitions()).thenReturn(emptyVars2);
        when(ks1Stmt.bind()).thenReturn(bound1);
        when(ks2Stmt.bind()).thenReturn(bound2);
        when(ks1Stmt.bind(any(Object[].class))).thenReturn(bound1);
        when(ks2Stmt.bind(any(Object[].class))).thenReturn(bound2);

        final AtomicReference<Optional<CqlIdentifier>> currentKeyspace = new AtomicReference<>(Optional.of(CqlIdentifier.fromInternal("ks1")));
        final CqlSession session = sessionFor(CodecRegistry.DEFAULT, ks1Stmt);
        when(session.getKeyspace()).thenAnswer(inv -> currentKeyspace.get());
        when(session.getContext().getProtocolVersion()).thenReturn(version);
        final Map<DefaultPrepareRequest, PreparedStatement> cache = new LinkedHashMap<>();
        when(session.prepare(any(SimpleStatement.class))).thenAnswer(inv -> {
            final SimpleStatement statement = inv.getArgument(0);
            final CqlIdentifier active = currentKeyspace.get().orElseThrow();
            if (version == ProtocolVersion.V4) {
                assertNull(statement.getKeyspace());
                assertEquals(active, statement.getRoutingKeyspace());
            } else {
                assertEquals(active, statement.getKeyspace());
            }
            return cache.computeIfAbsent(new DefaultPrepareRequest(statement), key -> "ks1".equals(active.asInternal()) ? ks1Stmt : ks2Stmt);
        });

        try (CassandraExecutor executor = new CassandraExecutor(session)) {
            final String query = "SELECT * FROM items";
            assertSame(bound1, executor.prepareStatement(query));
            assertSame(bound1, executor.prepareStatement(query));
            currentKeyspace.set(Optional.of(CqlIdentifier.fromInternal("ks2")));
            assertSame(bound2, executor.prepareStatement(query));
            assertSame(bound2, executor.prepareStatement(query));
            currentKeyspace.set(Optional.of(CqlIdentifier.fromInternal("ks1")));
            assertSame(bound1, executor.prepareStatement(query));
            verify(session, times(2)).prepare(any(SimpleStatement.class));
            assertEquals(2, cache.size());

            assertSame(ks1Stmt, executor.prepare(query));
            assertEquals(2, cache.size());

            final String longQuery = query + " WHERE name = '" + "x".repeat(CassandraExecutorBase.POOLABLE_LENGTH) + "'";
            assertSame(bound1, executor.prepareStatement(longQuery));
            currentKeyspace.set(Optional.of(CqlIdentifier.fromInternal("ks2")));
            assertSame(bound2, executor.prepareStatement(longQuery));
            assertEquals(4, cache.size());
        }
    }

    private static void assertNoRetainedPools(final Class<?> executorClass, final Runnable... constructorAttempts) throws Exception {
        Class.forName(executorClass.getName(), true, executorClass.getClassLoader());
        PoolFactory.createKeyedObjectPool(1, 0).close();
        final List<KeyedObjectPool<?, ?>> created = new ArrayList<>();

        try (MockedStatic<PoolFactory> factory = mockStatic(PoolFactory.class, invocation -> {
            final Object result = Mockito.CALLS_REAL_METHODS.answer(invocation);
            if (invocation.getMethod().getName().equals("createKeyedObjectPool") && invocation.getArguments().length == 2) {
                created.add((KeyedObjectPool<?, ?>) result);
            }
            return result;
        })) {
            for (final Runnable attempt : constructorAttempts) {
                assertThrows(RuntimeException.class, attempt::run);
            }
            assertEquals(0L, created.stream().filter(pool -> !pool.isClosed()).count(),
                    "Failed constructors must not leave pools retained by eviction tasks and shutdown hooks");
        } finally {
            for (final KeyedObjectPool<?, ?> pool : created) {
                pool.close();
            }
        }
    }

    private static Row row(final ColumnDefinitions columns, final Object... values) {
        final Row row = mock(Row.class);
        when(row.getColumnDefinitions()).thenReturn(columns);
        for (int i = 0; i < values.length; i++) {
            when(row.getObject(i)).thenReturn(values[i]);
        }
        return row;
    }

    private static ResultSet singleRowResultSet(final String colName, final Object value) {
        final ColumnDefinitions cols = definitions(colName);
        final Row r = row(cols, value);
        final ResultSet rs = mock(ResultSet.class);
        when(rs.getColumnDefinitions()).thenReturn(cols);
        when(rs.one()).thenReturn(r);
        when(rs.iterator()).thenAnswer(inv -> List.of(r).iterator());
        return rs;
    }

    private static AsyncResultSet asyncPage(final ResultSet rs) {
        final Row r = rs.one();
        final ColumnDefinitions defs = r.getColumnDefinitions();
        final AsyncResultSet asyncRs = mock(AsyncResultSet.class);
        when(asyncRs.currentPage()).thenReturn(List.of(r));
        when(asyncRs.getColumnDefinitions()).thenReturn(defs);
        return asyncRs;
    }

    @SuppressWarnings("unchecked")
    private static ThreadLocal<Boolean> positionalSpThreadLocal() throws ReflectiveOperationException {
        final Field field = CassandraExecutorBase.class.getDeclaredField("POSITIONAL_SP_PARAMETERS");
        field.setAccessible(true);
        return (ThreadLocal<Boolean>) field.get(null);
    }

    private static final class TrackingInputStream extends ByteArrayInputStream {
        private boolean closed;

        TrackingInputStream(final String xml) {
            super(xml.getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public void close() {
            closed = true;
        }
    }

    public static class TestEntity {
        @Id
        private Long id;
        private String name;
        @Column("order_count")
        private Integer orderCount;

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public Integer getOrderCount() {
            return orderCount;
        }

        public void setOrderCount(final Integer orderCount) {
            this.orderCount = orderCount;
        }
    }

    public static class KeylessEntity {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class StringKeyEntity {
        @Id
        private String code;

        public StringKeyEntity() {
        }

        public StringKeyEntity(final String code) {
            this.code = code;
        }

        public String getCode() {
            return code;
        }

        public void setCode(final String code) {
            this.code = code;
        }
    }

    public static class CompositeKeyEntity {
        @Id
        private String userId;
        @Id
        private String sessionId;

        public String getUserId() {
            return userId;
        }

        public void setUserId(final String userId) {
            this.userId = userId;
        }

        public String getSessionId() {
            return sessionId;
        }

        public void setSessionId(final String sessionId) {
            this.sessionId = sessionId;
        }
    }

    public static class CountingKeyEntity {
        @Id
        private long id = 1;
        private int getterCalls;

        public long getId() {
            getterCalls++;
            return id;
        }

        public void setId(final long id) {
            this.id = id;
        }
    }

    public static class CollidingAcronymKeyEntity {
        private String URL; //NOSONAR
        public String url; //NOSONAR
        private String label;

        public String getURL() {
            return URL;
        }

        public void setURL(final String url) {
            URL = url;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    public static class CollidingMismatchedKeyEntity {
        private Integer userID; //NOSONAR
        public String userId; //NOSONAR

        public Integer getUserId() {
            return userID;
        }

        public void setUserId(final Integer userId) {
            userID = userId;
        }
    }

    public static class AcronymKeyEntity {
        @Id
        private String urlId;
        private String label;

        public String getURLId() {
            return urlId;
        }

        public void setURLId(final String urlId) {
            this.urlId = urlId;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    public static class RegisteredAcronymEntity {
        private String urlId;
        private String label;

        public String getURLId() {
            return urlId;
        }

        public void setURLId(final String urlId) {
            this.urlId = urlId;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    @Entity
    @Table("map_rows")
    public static class KeyedMapRow extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;

        public Long getId() {
            return (Long) get("id");
        }

        public void setId(final Long id) {
            put("id", id);
        }
    }

    @Entity
    @Table("url_rows")
    public static class UrlKeyedMapRow extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;

        public String getURL() {
            return (String) get("URL");
        }

        public void setURL(final String url) {
            put("URL", url);
        }
    }

    public static class NamedBindBean {
        private String left = "a";
        private String right = "b";

        public String getLeft() {
            return left;
        }

        public void setLeft(final String left) {
            this.left = left;
        }

        public String getRight() {
            return right;
        }

        public void setRight(final String right) {
            this.right = right;
        }
    }

    public static class InsertMetaBean {
        private String labels;
        private String notes;

        public String getLabels() {
            return labels;
        }

        public void setLabels(final String labels) {
            this.labels = labels;
        }

        public String getNotes() {
            return notes;
        }

        public void setNotes(final String notes) {
            this.notes = notes;
        }
    }

    public static final class DummyJsonPayload {
    }

    public static class ContainerConditionBean {
        private List<String> items;

        public List<String> getItems() {
            return items;
        }

        public void setItems(final List<String> items) {
            this.items = items;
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
            nestedScopeExecutor.execute("SELECT * FROM other WHERE a = ? AND b = ?", List.of(1, 2));
            this.text = name;
        }
    }

    public static class KeyOnlyBase {
        @Id
        private long id;

        public long getId() {
            return id;
        }

        public void setId(final long id) {
            this.id = id;
        }
    }

    public static class DeleteItem extends KeyOnlyBase {
        private String value;

        public String getValue() {
            return value;
        }

        public void setValue(final String value) {
            this.value = value;
        }
    }
}
