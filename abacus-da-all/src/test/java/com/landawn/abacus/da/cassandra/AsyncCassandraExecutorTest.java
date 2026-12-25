/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.sql.Time;
import java.sql.Timestamp;
import java.text.SimpleDateFormat;
import java.time.Instant;
import java.time.LocalTime;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Supplier;
import java.util.stream.StreamSupport;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.context.DriverContext;
import com.datastax.oss.driver.api.core.cql.AsyncResultSet;
import com.datastax.oss.driver.api.core.cql.BatchType;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.ExecutionInfo;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.api.core.type.codec.registry.MutableCodecRegistry;
import com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry;
import com.datastax.oss.driver.internal.core.util.concurrent.BlockingOperation;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.exception.DuplicateResultException;
import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.query.condition.Criteria;
import com.landawn.abacus.util.ContinuableFuture;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.Throwables;
import com.landawn.abacus.util.function.Function;
import com.landawn.abacus.util.stream.Stream;
import com.landawn.abacus.util.u.Nullable;
import com.landawn.abacus.util.u.Optional;
import com.landawn.abacus.util.u.OptionalInt;

/**
 * Unit tests for the driver 4 {@link AsyncCassandraExecutor}, including delegation,
 * paged result-set wrapping, memoization, validation, and error propagation.
 */
public class AsyncCassandraExecutorTest extends TestBase {

    private CassandraExecutor mockExecutor;
    private CqlSession mockSession;
    private AsyncResultSet mockAsyncRS;
    private BoundStatement mockStatement;
    private AsyncCassandraExecutor async;

    @BeforeEach
    public void setUp() {
        mockExecutor = mock(CassandraExecutor.class);
        mockSession = mock(CqlSession.class);
        mockAsyncRS = mock(AsyncResultSet.class);
        mockStatement = mock(BoundStatement.class);

        when(mockExecutor.session()).thenReturn(mockSession);
        when(mockAsyncRS.currentPage()).thenReturn(Collections.emptyList());
        when(mockAsyncRS.hasMorePages()).thenReturn(false);

        async = new AsyncCassandraExecutor(mockExecutor);
    }

    // ---- Construction and sync() ----

    @Test
    public void constructorRejectsNullExecutor() {
        assertThrows(IllegalArgumentException.class, () -> new AsyncCassandraExecutor(null));
    }

    @Test
    public void constructorStoresExecutorAndSyncReturnsIt() {
        final AsyncCassandraExecutor a = new AsyncCassandraExecutor(mockExecutor);
        assertNotNull(a);
        assertSame(mockExecutor, a.sync());
        assertSame(mockExecutor, async.sync());
    }

    @Test
    public void executeWithNullParameterMapPreparesParameterlessStatement() throws Exception {
        when(mockExecutor.prepareStatement("SELECT * FROM t")).thenReturn(mockStatement);
        when(mockSession.executeAsync(mockStatement)).thenReturn(completed(mockAsyncRS));

        final ResultSet rs = async.execute("SELECT * FROM t", (Map<String, Object>) null).get();
        assertNotNull(rs);
        verify(mockExecutor).prepareStatement("SELECT * FROM t");
    }

    // ---- Validation ----

    @Test
    public void nullRequiredArgumentsThrowIllegalArgumentException() {
        assertThrows(IllegalArgumentException.class, () -> async.execute((Statement<?>) null));
        assertThrows(IllegalArgumentException.class, () -> async.execute((SP) null));
        assertThrows(IllegalArgumentException.class, () -> async.stream(Object.class, (Statement<?>) null));
        assertThrows(IllegalArgumentException.class, () -> async.get((Class<Object>) null, 1L));
        assertThrows(IllegalArgumentException.class, () -> async.get((Class<Object>) null, Arrays.asList("id"), 1L));
        assertThrows(IllegalArgumentException.class, () -> async.gett((Class<Object>) null, 1L));
        assertThrows(IllegalArgumentException.class, () -> async.gett((Class<Object>) null, Arrays.asList("id"), 1L));
        assertThrows(IllegalArgumentException.class, () -> async.exists((Class<?>) null, 1L));
        assertThrows(IllegalArgumentException.class, () -> async.exists((Class<?>) null, (Condition) null));
        assertThrows(IllegalArgumentException.class, () -> async.delete((Class<?>) null, 1L));
        assertThrows(IllegalArgumentException.class, () -> async.delete((Class<?>) null, Arrays.asList("name"), 1L));
    }

    @Test
    public void limitInConditionThrowsAtCallSiteWithoutTouchingSession() {
        final CqlSession session = newMockSession();
        final AsyncCassandraExecutor facade = new CassandraExecutor(session).async();
        clearInvocations(session);

        final Condition limited = Criteria.builder().where(Filters.eq("orderId", 7L)).limit(5).build();
        final Class<OrderEntity> c = OrderEntity.class;
        final List<String> labels = List.of("label");

        final List<Supplier<Object>> calls = List.of(() -> facade.get(c, limited), () -> facade.get(c, labels, limited), () -> facade.gett(c, limited),
                () -> facade.gett(c, labels, limited), () -> facade.exists(c, limited), () -> facade.findFirst(c, limited),
                () -> facade.findFirst(c, labels, limited), () -> facade.queryForBoolean(c, "label", limited), () -> facade.queryForChar(c, "label", limited),
                () -> facade.queryForByte(c, "label", limited), () -> facade.queryForShort(c, "label", limited), () -> facade.queryForInt(c, "label", limited),
                () -> facade.queryForLong(c, "label", limited), () -> facade.queryForFloat(c, "label", limited),
                () -> facade.queryForDouble(c, "label", limited), () -> facade.queryForString(c, "label", limited),
                () -> facade.queryForDate(c, "label", limited), () -> facade.queryForDate(c, Timestamp.class, "label", limited),
                () -> facade.queryForSingleValue(c, String.class, "label", limited), () -> facade.queryForSingleNonNull(c, String.class, "label", limited));

        final List<Executable> checks = new ArrayList<>();
        for (final Supplier<Object> call : calls) {
            checks.add(() -> assertThrows(IllegalStateException.class, call::get));
        }
        checks.add(() -> assertEquals(20, calls.size()));
        checks.add(() -> verifyNoInteractions(session));

        assertAll(checks);
    }

    @Test
    public void queryForSingleValueAndNonNullConditionRejectsNullOrEmptyPropName() {
        final Condition cond = Filters.eq("id", 1);

        assertThrows(IllegalArgumentException.class, () -> async.queryForSingleValue(Map.class, String.class, null, cond));
        assertThrows(IllegalArgumentException.class, () -> async.queryForSingleValue(Map.class, String.class, "", cond));
        assertThrows(IllegalArgumentException.class, () -> async.queryForSingleNonNull(Map.class, String.class, null, cond));
        assertThrows(IllegalArgumentException.class, () -> async.queryForSingleNonNull(Map.class, String.class, "", cond));

        verify(mockExecutor, never()).prepareQuery(any(), any(), any(), anyInt());
    }

    @Test
    public void lossyBindValueIsRejectedAtCallSite() {
        final CqlSession session = newMockSession(CodecRegistry.DEFAULT);
        final ColumnDefinitions variables = mock(ColumnDefinitions.class);
        final ColumnDefinition variable = mock(ColumnDefinition.class);
        when(variables.size()).thenReturn(1);
        when(variables.get(0)).thenReturn(variable);
        when(variable.getType()).thenReturn(DataTypes.INT);
        when(variable.getName()).thenReturn(CqlIdentifier.fromInternal("k"));
        final PreparedStatement prepared = mock(PreparedStatement.class);
        when(prepared.getVariableDefinitions()).thenReturn(variables);
        when(session.prepare(anyString())).thenReturn(prepared);
        final AsyncCassandraExecutor facade = new CassandraExecutor(session).async();
        final String query = "SELECT v FROM t WHERE k = ?";

        assertAll(() -> assertLossyBind(() -> facade.queryForSingleValue(Long.class, query, 1.5)),
                () -> assertLossyBind(() -> facade.queryForSingleNonNull(Long.class, query, 1.5)),
                () -> assertLossyBind(() -> facade.findFirst(Long.class, query, 1.5)), () -> assertLossyBind(() -> facade.stream(query, 1.5)),
                () -> assertLossyBind(() -> facade.stream(query, (defs, row) -> row, 1.5)), () -> assertLossyBind(() -> facade.execute(query, 1.5)),
                () -> assertLossyBind(() -> facade.execute(query, Collections.singletonMap("k", 1.5))),
                () -> verify(session, never()).executeAsync(any(Statement.class)));
    }

    // ---- Queries, single-value reads, list, findFirst, exists, count ----

    @Test
    public void getAndGettWithSelectedPropNamesDelegateToSession() {
        final CqlSession session = newMockSession(CodecRegistry.DEFAULT);
        final PreparedStatement prepared = mock(PreparedStatement.class);
        final ColumnDefinitions variables = mock(ColumnDefinitions.class);
        final ColumnDefinition variable = mock(ColumnDefinition.class);
        when(variables.size()).thenReturn(1);
        when(variables.get(0)).thenReturn(variable);
        when(variable.getName()).thenReturn(CqlIdentifier.fromInternal("order_id"));
        when(variable.getType()).thenReturn(DataTypes.BIGINT);
        when(prepared.getVariableDefinitions()).thenReturn(variables);
        when(prepared.bind(any(Object[].class))).thenReturn(mockStatement);
        when(session.prepare(anyString())).thenReturn(prepared);
        when(session.executeAsync(any(Statement.class))).thenReturn(completed(mockAsyncRS));

        final AsyncCassandraExecutor facade = new CassandraExecutor(session).async();
        assertNotNull(facade.get(OrderEntity.class, List.of("orderId"), Filters.eq("orderId", 1L)));
        assertNotNull(facade.gett(OrderEntity.class, List.of("orderId"), Filters.eq("orderId", 1L)));
    }

    @Test
    public void countStringDelegatesToQueryForLong() throws Exception {
        when(mockExecutor.prepareStatement(anyString(), any(Object[].class))).thenReturn(mockStatement);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(completed(mockAsyncRS));
        final Function<Row, Long> mapper = row -> 0L;
        when(mockExecutor.createRowMapper(eq(Long.class))).thenReturn(mapper);

        @SuppressWarnings("deprecation")
        final Long count = async.count("SELECT count(*) FROM t", 1).get();
        assertEquals(Long.valueOf(0L), count);
    }

    @Test
    public void existsStringDelegatesToExecute() throws Exception {
        when(mockExecutor.prepareStatement(anyString(), any(Object[].class))).thenReturn(mockStatement);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(completed(mockAsyncRS));

        final Boolean result = async.exists("SELECT * FROM t WHERE id = ?", 1).get();
        assertEquals(Boolean.FALSE, result);
    }

    @Test
    public void listStringDelegatesToExecute() throws Exception {
        when(mockExecutor.prepareStatement(anyString(), any(Object[].class))).thenReturn(mockStatement);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(completed(mockAsyncRS));
        when(mockExecutor.toList(eq(String.class), any(ResultSet.class))).thenReturn(Collections.emptyList());

        final List<String> result = async.list(String.class, "SELECT * FROM t WHERE id = ?", 1).get();
        assertNotNull(result);
        assertEquals(0, result.size());
    }

    @Test
    public void findFirstNoTargetDelegatesToMapClass() throws Exception {
        when(mockExecutor.prepareStatement(anyString(), any(Object[].class))).thenReturn(mockStatement);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(completed(mockAsyncRS));
        @SuppressWarnings("unchecked")
        final Function<Row, Map<String, Object>> mapper = r -> new HashMap<>();
        when(mockExecutor.createRowMapper(any(Class.class))).thenReturn(mapper);

        final Optional<Map<String, Object>> result = async.findFirst("SELECT * FROM t WHERE id = ?", 1).get();
        assertTrue(result.isEmpty());
    }

    @Test
    public void findFirstWithEmptyResultSetReturnsEmpty() throws Exception {
        when(mockExecutor.prepareStatement(anyString(), any(Object[].class))).thenReturn(mockStatement);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(completed(mockAsyncRS));
        final Function<Row, String> mapper = row -> "v";
        when(mockExecutor.createRowMapper(eq(String.class))).thenReturn(mapper);

        final Optional<String> result = async.findFirst(String.class, "SELECT * FROM t WHERE id = ?", 1).get();
        assertTrue(result.isEmpty());
    }

    @Test
    public void findFirstWithRowReturnsValue() throws Exception {
        final Row row = mock(Row.class);
        when(mockAsyncRS.currentPage()).thenReturn(List.of(row));
        when(mockExecutor.prepareStatement(anyString(), any(Object[].class))).thenReturn(mockStatement);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(completed(mockAsyncRS));
        when(mockExecutor.readRow(eq(String.class), eq(row))).thenReturn("hello");

        final Optional<String> result = async.findFirst(String.class, "SELECT name FROM t WHERE id = ?", 1).get();
        assertTrue(result.isPresent());
        assertEquals("hello", result.get());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("scalarQueryDelegations")
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void typedQueryForScalarDelegatesToQueryForSingleValue(final String name, final Class<?> targetType, final Object sampleValue,
            final java.util.function.Function<AsyncCassandraExecutor, ContinuableFuture<?>> call) throws Exception {
        when(mockExecutor.prepareStatement(anyString(), any(Object[].class))).thenReturn(mockStatement);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(completed(mockAsyncRS));
        final Function mapper = r -> sampleValue;
        when(mockExecutor.createRowMapper(eq((Class) targetType))).thenReturn(mapper);

        assertNotNull(call.apply(async).get());
    }

    private static java.util.stream.Stream<Arguments> scalarQueryDelegations() {
        return java.util.stream.Stream.of(
                Arguments.of("queryForBoolean", Boolean.class, Boolean.TRUE,
                        (java.util.function.Function<AsyncCassandraExecutor, ContinuableFuture<?>>) a -> a.queryForBoolean("SELECT b FROM t WHERE id = ?", 1)),
                Arguments.of("queryForByte", Byte.class, (byte) 1,
                        (java.util.function.Function<AsyncCassandraExecutor, ContinuableFuture<?>>) a -> a.queryForByte("SELECT v FROM t WHERE id = ?", 1)),
                Arguments.of("queryForChar", Character.class, 'a',
                        (java.util.function.Function<AsyncCassandraExecutor, ContinuableFuture<?>>) a -> a.queryForChar("SELECT v FROM t WHERE id = ?", 1)),
                Arguments.of("queryForDouble", Double.class, 1.0d,
                        (java.util.function.Function<AsyncCassandraExecutor, ContinuableFuture<?>>) a -> a.queryForDouble("SELECT v FROM t WHERE id = ?", 1)),
                Arguments.of("queryForFloat", Float.class, 1.0f,
                        (java.util.function.Function<AsyncCassandraExecutor, ContinuableFuture<?>>) a -> a.queryForFloat("SELECT v FROM t WHERE id = ?", 1)),
                Arguments.of("queryForInt", Integer.class, 1,
                        (java.util.function.Function<AsyncCassandraExecutor, ContinuableFuture<?>>) a -> a.queryForInt("SELECT v FROM t WHERE id = ?", 1)),
                Arguments.of("queryForLong", Long.class, 1L,
                        (java.util.function.Function<AsyncCassandraExecutor, ContinuableFuture<?>>) a -> a.queryForLong("SELECT v FROM t WHERE id = ?", 1)),
                Arguments.of("queryForShort", Short.class, (short) 1,
                        (java.util.function.Function<AsyncCassandraExecutor, ContinuableFuture<?>>) a -> a.queryForShort("SELECT v FROM t WHERE id = ?", 1)),
                Arguments.of("queryForString", String.class, "x",
                        (java.util.function.Function<AsyncCassandraExecutor, ContinuableFuture<?>>) a -> a.queryForString("SELECT v FROM t WHERE id = ?", 1)));
    }

    @Test
    public void queryForSingleNonNullEmptyAndPresent() throws Exception {
        when(mockExecutor.prepareStatement(anyString(), any(Object[].class))).thenReturn(mockStatement);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(completed(mockAsyncRS));
        final Function<Row, Integer> mapper = row -> 42;
        when(mockExecutor.createRowMapper(eq(Integer.class))).thenReturn(mapper);

        final Optional<Integer> emptyResult = async.queryForSingleNonNull(Integer.class, "SELECT v FROM t WHERE id = ?", 1).get();
        assertTrue(emptyResult.isEmpty());

        final Row row = mock(Row.class);
        when(mockAsyncRS.currentPage()).thenReturn(List.of(row));
        when(mockExecutor.readFirstColumn(row, Integer.class)).thenReturn(99);

        final Optional<Integer> presentResult = async.queryForSingleNonNull(Integer.class, "SELECT v FROM t WHERE id = ?", 1).get();
        assertTrue(presentResult.isPresent());
        assertEquals(99, presentResult.get().intValue());
    }

    @Test
    public void queryForSingleValueEmptyAndPresent() throws Exception {
        when(mockExecutor.prepareStatement(anyString(), any(Object[].class))).thenReturn(mockStatement);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(completed(mockAsyncRS));
        final Function<Row, Integer> mapper = row -> 42;
        when(mockExecutor.createRowMapper(eq(Integer.class))).thenReturn(mapper);

        final Nullable<Integer> emptyResult = async.queryForSingleValue(Integer.class, "SELECT v FROM t WHERE id = ?", 1).get();
        assertTrue(emptyResult.isEmpty());

        final Row row = mock(Row.class);
        when(mockAsyncRS.currentPage()).thenReturn(List.of(row));
        when(mockExecutor.readFirstColumn(row, Integer.class)).thenReturn(42);

        final Nullable<Integer> presentResult = async.queryForSingleValue(Integer.class, "SELECT v FROM t WHERE id = ?", 1).get();
        assertTrue(presentResult.isPresent());
        assertEquals(42, presentResult.get().intValue());
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void nullColumnMapsToTargetDefaultAcrossSingleValueFamily() throws Exception {
        final AsyncCassandraExecutor facade = asyncReturningSingleColumnValue(null);
        final String query = "SELECT v FROM t";

        final Nullable<Optional> optionalValue = facade.queryForSingleValue(Optional.class, query).get();
        final Optional<OptionalInt> optionalInt = facade.queryForSingleNonNull(OptionalInt.class, query).get();
        final Nullable<Integer> wrapper = facade.queryForSingleValue(Integer.class, query).get();

        assertAll(() -> assertTrue(optionalValue.isPresent()), () -> assertEquals(Optional.empty(), optionalValue.get()),
                () -> assertEquals(Nullable.of(Optional.empty()), optionalValue), () -> assertTrue(optionalInt.isPresent()),
                () -> assertEquals(OptionalInt.empty(), optionalInt.get()), () -> assertEquals(Optional.of(OptionalInt.empty()), optionalInt),
                () -> assertEquals(Nullable.of(Nullable.empty()), facade.queryForSingleValue(Nullable.class, query).get()),
                () -> assertEquals(Nullable.of(0), facade.queryForSingleValue(int.class, query).get()),
                () -> assertEquals(Optional.of(0L), facade.queryForSingleNonNull(long.class, query).get()), () -> assertTrue(wrapper.isPresent()),
                () -> assertNull(wrapper.get()), () -> assertFutureFailsWith(NullPointerException.class, facade.queryForSingleNonNull(Integer.class, query)),
                () -> assertFutureFailsWith(NullPointerException.class, facade.queryForSingleNonNull(String.class, query)));
    }

    @Test
    public void strictBooleanReadAppliesToAsyncQueryForBooleanAndSingleValue() {
        final String query = "SELECT v FROM t";

        assertAll(() -> assertEquals(false, asyncReturningSingleColumnValue(-1).queryForBoolean(query).get().get()),
                () -> assertEquals(true, asyncReturningSingleColumnValue(" Y ").queryForBoolean(query).get().get()),
                () -> assertEquals(false, asyncReturningSingleColumnValue("").queryForBoolean(query).get().get()),
                () -> assertEquals(Boolean.FALSE, asyncReturningSingleColumnValue(-1).queryForSingleValue(Boolean.class, query).get().get()),
                () -> assertEquals(Boolean.TRUE, asyncReturningSingleColumnValue(" Y ").queryForSingleValue(Boolean.class, query).get().get()),
                () -> assertEquals(Boolean.FALSE, asyncReturningSingleColumnValue("").queryForSingleValue(Boolean.class, query).get().get()),
                () -> assertFutureFailsWith(IllegalArgumentException.class, asyncReturningSingleColumnValue(1L).queryForBoolean(query)),
                () -> assertFutureFailsWith(IllegalArgumentException.class, asyncReturningSingleColumnValue("yes").queryForBoolean(query)),
                () -> assertFutureFailsWith(IllegalArgumentException.class, asyncReturningSingleColumnValue(1L).queryForSingleValue(Boolean.class, query)),
                () -> assertFutureFailsWith(IllegalArgumentException.class, asyncReturningSingleColumnValue("yes").queryForSingleValue(Boolean.class, query)));
    }

    @Test
    public void singleValueTargetOverTwoColumnsFailsTheFuture() {
        final ColumnDefinitions columns = bigintColumns("id", "v");

        assertAll(() -> assertFailsWithSingleColumnIae(asyncReturningPage(mockPage(columns, null)).list(String.class, "SELECT id, v FROM t")),
                () -> assertFailsWithSingleColumnIae(
                        asyncReturningPage(mockPage(columns, null, mockRow(columns, 1L, 7L))).list(String.class, "SELECT id, v FROM t")),
                () -> assertFailsWithSingleColumnIae(
                        asyncReturningPage(mockPage(columns, null, mockRow(columns, 1L, 7L))).findFirst(String.class, "SELECT id, v FROM t")),
                () -> assertTrue(asyncReturningPage(mockPage(columns, null)).findFirst(String.class, "SELECT id, v FROM t").get().isEmpty()));
    }

    @Test
    public void asyncFacadeReadsTimeIntoSqlTimeOnEveryPathAndBindsSingleCalendarAsValue() throws Exception {
        final CqlSession session = newMockSession(new DefaultCodecRegistry("async-time-sql"));
        final CassandraExecutor executor = new CassandraExecutor(session);
        final String select = "SELECT v FROM t";
        final PreparedStatement selectStatement = mock(PreparedStatement.class);
        final ColumnDefinitions noVariables = mock(ColumnDefinitions.class);
        when(noVariables.size()).thenReturn(0);
        when(selectStatement.getVariableDefinitions()).thenReturn(noVariables);
        when(selectStatement.bind()).thenReturn(mockStatement);
        when(selectStatement.bind(any(Object[].class))).thenReturn(mockStatement);
        when(session.prepare(select)).thenReturn(selectStatement);

        final ColumnDefinitions columns = singleColumnDefinitions();
        final LocalTime fractional = LocalTime.of(1, 2, 3, 456_789_000);
        final LocalTime wholeMinute = LocalTime.of(12, 30);
        when(session.executeAsync(any(Statement.class))).thenAnswer(inv -> completed(new MultiPageStandIn(columns,
                new MultiPageStandIn(columns, new MultiPageStandIn(columns, null, null, valueRow(columns, LocalTime.MIDNIGHT)), null), null,
                valueRow(columns, fractional), valueRow(columns, wholeMinute))));
        final SimpleDateFormat timeFormat = new SimpleDateFormat("HH:mm:ss.SSS");
        final List<String> expected = List.of("01:02:03.456", "12:30:00.000", "00:00:00.000");
        final AsyncCassandraExecutor facade = executor.async();

        assertEquals(expected, facade.list(Time.class, select).get().stream().map(timeFormat::format).toList());
        assertEquals(expected, facade.list(Time[].class, select).get().stream().map(a -> timeFormat.format(a[0])).toList());
        assertEquals(expected, facade.stream(Time.class, select).get().map(timeFormat::format).toList());
        assertEquals(expected, facade.list(TimeBean.class, select).get().stream().map(b -> timeFormat.format(b.getV())).toList());
        assertEquals(expected, facade.query(TimeBean.class, select).get().<Time> getColumn("v").stream().map(timeFormat::format).toList());
        assertEquals("01:02:03.456", timeFormat.format(facade.findFirst(Time.class, select).get().get()));
        assertEquals("01:02:03.456", timeFormat.format(facade.queryForSingleValue(Time.class, select).get().get()));
        assertEquals("01:02:03.456", timeFormat.format(facade.queryForSingleNonNull(Time.class, select).get().get()));

        final String update = "UPDATE t SET ts = ? WHERE id = 1";
        final PreparedStatement updateStatement = mock(PreparedStatement.class);
        final ColumnDefinitions variables = mock(ColumnDefinitions.class);
        final ColumnDefinition tsVariable = mock(ColumnDefinition.class);
        when(variables.size()).thenReturn(1);
        when(variables.get(0)).thenReturn(tsVariable);
        when(tsVariable.getName()).thenReturn(CqlIdentifier.fromInternal("ts"));
        when(tsVariable.getType()).thenReturn(DataTypes.TIMESTAMP);
        when(updateStatement.getVariableDefinitions()).thenReturn(variables);
        final Object[][] bound = new Object[1][];
        when(updateStatement.bind(any(Object[].class))).thenAnswer(inv -> {
            bound[0] = (Object[]) inv.getRawArguments()[0];
            return mockStatement;
        });
        when(session.prepare(update)).thenReturn(updateStatement);
        final Calendar calendar = Calendar.getInstance();
        calendar.setTimeInMillis(1_600_000_000_000L);

        facade.execute(update, calendar).get();

        assertEquals(List.of(Instant.ofEpochMilli(1_600_000_000_000L)), Arrays.asList(bound[0]));
    }

    // ---- stream() ----

    @Test
    public void rawRowStreamRemainsOverridable() throws NoSuchMethodException {
        final var stream = AsyncCassandraExecutorBase.class.getMethod("stream", String.class, Object[].class);
        assertFalse(Modifier.isFinal(stream.getModifiers()));
    }

    @Test
    public void streamNullRowMapperThrowsIllegalArgumentException() {
        assertThrows(IllegalArgumentException.class, () -> async.stream("SELECT * FROM t", (BiFunction<ColumnDefinitions, Row, Object>) null));
        assertThrows(IllegalArgumentException.class, () -> async.stream((Statement<?>) null, (BiFunction<ColumnDefinitions, Row, Object>) null));
    }

    @Test
    public void streamStringNoParamsAndWithParamsReturnStreamFuture() throws Exception {
        when(mockExecutor.prepareStatement(anyString(), any(Object[].class))).thenReturn(mockStatement);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(completed(mockAsyncRS));
        final Function<Row, Object[]> mapper = row -> new Object[] {};
        when(mockExecutor.createRowMapper(eq(Object[].class))).thenReturn(mapper);

        final ContinuableFuture<Stream<Object[]>> futureNoParams = async.stream("SELECT * FROM t");
        assertNotNull(futureNoParams);
        assertEquals(0, futureNoParams.get().count());

        final ContinuableFuture<Stream<Object[]>> futureWithParams = async.stream("SELECT * FROM t WHERE id = ?", 1);
        assertNotNull(futureWithParams);
        assertEquals(0, futureWithParams.get().count());
    }

    @Test
    public void streamWithRowMapperExercisesLambdaAndHandlesStatement() throws Exception {
        final Row row = mock(Row.class);
        when(mockAsyncRS.currentPage()).thenReturn(List.of(row));
        when(mockExecutor.prepareStatement(anyString(), any(Object[].class))).thenReturn(mockStatement);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(completed(mockAsyncRS));

        final BiFunction<ColumnDefinitions, Row, String> rowMapper = (cd, r) -> "X";
        when(mockExecutor.createRowMapper(eq(rowMapper))).thenReturn(r -> "X");

        final ContinuableFuture<Stream<String>> stringFuture = async.stream("SELECT * FROM t WHERE id = ?", rowMapper, 1);
        assertEquals(Collections.singletonList("X"), stringFuture.get().toList());

        when(mockAsyncRS.currentPage()).thenReturn(Collections.emptyList());
        final Statement<?> stmt = mock(Statement.class);
        final ContinuableFuture<Stream<String>> stmtFuture = async.stream(stmt, rowMapper);
        assertNotNull(stmtFuture);
        assertEquals(0, stmtFuture.get().count());
    }

    // ---- execute() ----

    @Test
    public void executeStringOnlyDelegatesToSessionAndReturnsResultSet() throws Exception {
        when(mockExecutor.prepareStatement("SELECT * FROM t")).thenReturn(mockStatement);
        when(mockSession.executeAsync(mockStatement)).thenReturn(completed(mockAsyncRS));

        final ContinuableFuture<ResultSet> future = async.execute("SELECT * FROM t");

        assertNotNull(future);
        verify(mockSession).executeAsync(mockStatement);
        assertNotNull(future.get());
    }

    @Test
    public void executeStringAndParamsDelegatesToSession() {
        when(mockExecutor.prepareStatement(anyString(), any(Object[].class))).thenReturn(mockStatement);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(completed(mockAsyncRS));

        final ContinuableFuture<ResultSet> future = async.execute("SELECT * FROM t WHERE id = ?", 1);

        assertNotNull(future);
        verify(mockSession).executeAsync(mockStatement);
    }

    @Test
    public void executeStringAndMapParamsDelegatesToSession() {
        final Map<String, Object> params = new HashMap<>();
        params.put("id", 1);
        when(mockExecutor.prepareStatement(anyString(), eq(params))).thenReturn(mockStatement);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(completed(mockAsyncRS));

        final ContinuableFuture<ResultSet> future = async.execute("SELECT * FROM t WHERE id = :id", params);

        assertNotNull(future);
        verify(mockSession).executeAsync(mockStatement);
    }

    @Test
    public void executeWithSingleEntryMapStillUsesNamedBinding() {
        final CqlSession session = newMockSession(CodecRegistry.DEFAULT);
        final PreparedStatement prepared = mock(PreparedStatement.class);
        final ColumnDefinitions vars = mock(ColumnDefinitions.class);
        when(vars.size()).thenReturn(2);
        when(prepared.getVariableDefinitions()).thenReturn(vars);
        when(session.prepare(anyString())).thenReturn(prepared);

        final Map<String, Object> params = new HashMap<>();
        params.put("firstName", "John");

        final AsyncCassandraExecutor facade = new CassandraExecutor(session).async();
        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                () -> facade.execute("SELECT * FROM test WHERE first_name = :firstName AND last_name = :lastName", params));

        assertTrue(ex.getMessage().contains("Missing required parameter"));
    }

    @Test
    public void executeStatementDelegatesToSession() {
        final Statement<?> stmt = mock(Statement.class);
        when(mockSession.executeAsync(eq(stmt))).thenReturn(completed(mockAsyncRS));

        final ContinuableFuture<ResultSet> future = async.execute(stmt);

        assertNotNull(future);
        verify(mockSession).executeAsync(stmt);
    }

    // ---- update() and delete() validation ----

    @Test
    public void updateWithOnlyQueryBindsToEntityOverload() {
        final CqlSession session = newMockSession(CodecRegistry.DEFAULT);
        final IllegalStateException prepareFailure = new IllegalStateException("prepare failed");
        when(session.prepare(anyString())).thenThrow(prepareFailure);
        final AsyncCassandraExecutor facade = new CassandraExecutor(session).async();

        final IllegalArgumentException queryOnly = assertThrows(IllegalArgumentException.class,
                () -> facade.update("UPDATE users SET name = 'x' WHERE id = 1"));
        final IllegalArgumentException queryAndStrings = assertThrows(IllegalArgumentException.class,
                () -> facade.update("UPDATE users SET name = ? WHERE id = ?", Arrays.asList("x", "1")));

        assertAll(() -> assertTrue(queryOnly.getMessage().contains("Not a bean class"), queryOnly.getMessage()),
                () -> assertTrue(queryAndStrings.getMessage().contains("Not a bean class"), queryAndStrings.getMessage()),
                () -> verify(session, never()).prepare(anyString()),
                () -> assertSame(prepareFailure, assertThrows(IllegalStateException.class, () -> facade.update("UPDATE SET", 1L))),
                () -> verify(session).prepare("UPDATE SET"));
    }

    @Test
    public void updateWithoutUpdatablePropertyReportsEntityClass() {
        final KeyOnlyEntity entity = new KeyOnlyEntity();
        entity.setId(1L);

        final IllegalArgumentException single = assertThrows(IllegalArgumentException.class, () -> async.update(entity));
        final IllegalArgumentException batch = assertThrows(IllegalArgumentException.class, () -> async.batchUpdate(List.of(entity), BatchType.LOGGED));
        final String className = KeyOnlyEntity.class.getSimpleName();

        assertAll(() -> assertFalse(single.getMessage().contains("propNamesToUpdate"), single.getMessage()),
                () -> assertTrue(single.getMessage().contains("No updatable non-key property"), single.getMessage()),
                () -> assertTrue(single.getMessage().contains(className), single.getMessage()),
                () -> assertFalse(batch.getMessage().contains("propNamesToUpdate"), batch.getMessage()),
                () -> assertTrue(batch.getMessage().contains("No updatable non-key property"), batch.getMessage()),
                () -> assertTrue(batch.getMessage().contains(className), batch.getMessage()));
    }

    @Test
    public void asyncDeleteRejectsEmptyPropNamesSynchronously() throws Exception {
        final CqlSession session = newMockSession(CodecRegistry.DEFAULT);
        final PreparedStatement prepared = mock(PreparedStatement.class);
        final ColumnDefinitions vars = mock(ColumnDefinitions.class);
        final ColumnDefinition idVar = mock(ColumnDefinition.class);
        when(vars.size()).thenReturn(1);
        when(vars.get(0)).thenReturn(idVar);
        when(idVar.getName()).thenReturn(CqlIdentifier.fromInternal("order_id"));
        when(idVar.getType()).thenReturn(DataTypes.BIGINT);
        when(prepared.getVariableDefinitions()).thenReturn(vars);
        when(prepared.bind(any(Object[].class))).thenReturn(mockStatement);
        when(session.prepare(anyString())).thenReturn(prepared);
        when(session.executeAsync(any(Statement.class))).thenReturn(completed(mockAsyncRS));

        final OrderEntity entity = new OrderEntity();
        entity.setOrderId(1L);
        entity.setLabel("Ada");
        final Condition where = Filters.eq("orderId", 1L);
        final List<String> empty = new ArrayList<>();
        final AsyncCassandraExecutor facade = new CassandraExecutor(session).async();

        assertAll(() -> assertNotNull(facade.delete(entity, (Collection<String>) null).get()),
                () -> assertThrows(IllegalArgumentException.class, () -> facade.delete(entity, empty)),
                () -> assertNotNull(facade.delete(OrderEntity.class, (Collection<String>) null, 1L).get()),
                () -> assertThrows(IllegalArgumentException.class, () -> facade.delete(OrderEntity.class, empty, 1L)),
                () -> assertNotNull(facade.delete(OrderEntity.class, (Collection<String>) null, where).get()),
                () -> assertThrows(IllegalArgumentException.class, () -> facade.delete(OrderEntity.class, empty, where)),
                () -> assertNotNull(facade.batchDelete(List.of(entity), null).get()),
                () -> assertThrows(IllegalArgumentException.class, () -> facade.batchDelete(List.of(entity), empty)));
    }

    // ---- Paged ResultSet wrapper and memoization contracts ----

    @Test
    public void wrappedResultSetMapAllAndAvailableWithoutFetching() {
        final Row first = mock(Row.class);
        final Row second = mock(Row.class);
        final AsyncResultSet asyncResultSet = mock(AsyncResultSet.class);
        when(asyncResultSet.currentPage()).thenReturn(Arrays.asList(first, second));
        when(asyncResultSet.hasMorePages()).thenReturn(false);
        when(asyncResultSet.remaining()).thenReturn(2);

        final ResultSet resultSet = ResultSets.wrap(asyncResultSet);

        assertEquals(2, resultSet.getAvailableWithoutFetching());
        assertEquals(Arrays.asList(first, second), resultSet.map(java.util.function.Function.identity()).all());
    }

    @Test
    public void wrappedResultSetMultiPageContract() {
        final ColumnDefinitions columns = singleColumnDefinitions();
        final ResultSet resultSet = ResultSets.wrap(threePageSequence(columns, null));

        assertEquals(2, resultSet.getAvailableWithoutFetching());
        assertFalse(resultSet.isFullyFetched());
        assertEquals(1L, resultSet.one().getObject(0));
        assertEquals(1, resultSet.getAvailableWithoutFetching());

        final List<Object> rest = new ArrayList<>();
        resultSet.forEach(row -> rest.add(row.getObject(0)));

        assertEquals(Arrays.asList(2L, 3L), rest);
        assertTrue(resultSet.isFullyFetched());
        assertEquals(3, resultSet.getExecutionInfos().size());
        assertSame(resultSet.getExecutionInfos().get(2), resultSet.getExecutionInfo());
        assertNull(resultSet.one());

        assertEquals(Arrays.asList(1L, 2L, 3L), ResultSets.wrap(threePageSequence(columns, null)).map(row -> row.getObject(0)).all());
        assertEquals(3, StreamSupport.stream(ResultSets.wrap(threePageSequence(columns, null)).spliterator(), false).count());
    }

    @Test
    public void pagedResultSetClearsCurrentRowsIteratorOnExhaustion() throws Exception {
        final AsyncResultSet firstPage = mock(AsyncResultSet.class);
        final AsyncResultSet secondPage = mock(AsyncResultSet.class);
        final ColumnDefinitions defs = mock(ColumnDefinitions.class);
        final Row r1 = mock(Row.class);
        final Row r2 = mock(Row.class);

        when(firstPage.currentPage()).thenReturn(List.of(r1));
        when(firstPage.hasMorePages()).thenReturn(true);
        when(firstPage.fetchNextPage()).thenReturn(CompletableFuture.completedFuture(secondPage));
        when(secondPage.currentPage()).thenReturn(List.of(r2));
        when(secondPage.hasMorePages()).thenReturn(false);
        when(secondPage.getColumnDefinitions()).thenReturn(defs);
        when(secondPage.wasApplied()).thenReturn(true);

        final ResultSet wrapped = ResultSets.wrap(firstPage);
        assertSame(r1, wrapped.one());
        assertSame(r2, wrapped.one());
        assertNull(wrapped.one());
        assertFalse(wrapped.iterator().hasNext());

        final Field currentRowsField = wrapped.getClass().getDeclaredField("currentRows");
        currentRowsField.setAccessible(true);
        assertNull(currentRowsField.get(wrapped));
        assertSame(defs, wrapped.getColumnDefinitions());
        assertTrue(wrapped.wasApplied());
    }

    @Test
    public void wrappedResultSetReusesItsConsumptionCursor() {
        final Row first = mock(Row.class);
        final Row second = mock(Row.class);
        final AsyncResultSet asyncResultSet = mock(AsyncResultSet.class);
        when(asyncResultSet.currentPage()).thenReturn(Arrays.asList(first, second));
        when(asyncResultSet.hasMorePages()).thenReturn(false);

        final ResultSet resultSet = ResultSets.wrap(asyncResultSet);
        final Iterator<Row> iterator = resultSet.iterator();

        assertSame(first, iterator.next());
        assertSame(iterator, resultSet.iterator());
        assertEquals(List.of(second), resultSet.all());
    }

    @Test
    public void wrappedResultSetRestoresInterruptWhenFetchingNextPage() {
        final AsyncResultSet asyncResultSet = mock(AsyncResultSet.class);
        when(asyncResultSet.currentPage()).thenReturn(Collections.emptyList());
        when(asyncResultSet.hasMorePages()).thenReturn(true);
        when(asyncResultSet.fetchNextPage()).thenReturn(new CompletableFuture<>());

        final ResultSet resultSet = ResultSets.wrap(asyncResultSet);

        Thread.currentThread().interrupt();

        try {
            assertThrows(RuntimeException.class, () -> resultSet.iterator().hasNext());
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    public void resultSetConsumedPastFirstPageOnDriverThreadThrowsIllegalStateException() throws Exception {
        final CqlSession session = newMockSession();
        final AsyncCassandraExecutor facade = new CassandraExecutor(session).async();
        final AsyncResultSet first = mock(AsyncResultSet.class);
        final AsyncResultSet second = mock(AsyncResultSet.class);
        when(first.currentPage()).thenReturn(List.of());
        when(first.hasMorePages()).thenReturn(true);
        when(first.fetchNextPage()).thenReturn(CompletableFuture.completedFuture(second));
        when(second.currentPage()).thenReturn(List.of());
        when(session.executeAsync(any(Statement.class))).thenReturn(CompletableFuture.completedFuture(first));

        final ResultSet rs = facade.execute(SimpleStatement.newInstance("SELECT id FROM t")).get();
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final Thread driverThread = new BlockingOperation.SafeThreadFactory().newThread(() -> {
            try {
                rs.iterator().hasNext();
            } catch (final Throwable e) {
                failure.set(e);
            }
        });

        driverThread.start();
        driverThread.join(10_000);

        assertFalse(driverThread.isAlive());
        assertInstanceOf(IllegalStateException.class, failure.get());
        verify(first, never()).fetchNextPage();
    }

    @Test
    public void asyncFacadeReadsAllPagesAndReportsPageFetchFailure() throws Exception {
        final CqlSession session = newMockSession();
        final CassandraExecutor executor = new CassandraExecutor(session);
        final PreparedStatement preparedStatement = mock(PreparedStatement.class);
        final ColumnDefinitions noVariables = mock(ColumnDefinitions.class);
        when(noVariables.size()).thenReturn(0);
        when(preparedStatement.getVariableDefinitions()).thenReturn(noVariables);
        when(preparedStatement.bind()).thenReturn(mockStatement);
        when(session.prepare(anyString())).thenReturn(preparedStatement);

        final ColumnDefinitions columns = singleColumnDefinitions();
        final IllegalStateException pageFailure = new IllegalStateException("page fetch failed");
        final boolean[] failLastPage = { false };
        when(session.executeAsync(any(Statement.class))).thenAnswer(inv -> completed(threePageSequence(columns, failLastPage[0] ? pageFailure : null)));

        final AsyncCassandraExecutor facade = executor.async();
        final ContinuableFuture<List<Long>> list = facade.list(Long.class, "SELECT v FROM t");

        assertEquals(Arrays.asList(1L, 2L, 3L), list.get());
        assertEquals(Arrays.asList(1L, 2L, 3L), list.get());
        assertEquals(1L, facade.findFirst(Long.class, "SELECT v FROM t").get().orElseNull());
        assertEquals(Arrays.asList(1L, 2L, 3L), facade.stream(Long.class, "SELECT v FROM t").get().toList());

        failLastPage[0] = true;

        final ExecutionException listFailure = assertThrows(ExecutionException.class, () -> facade.list(Long.class, "SELECT v FROM t").get());
        assertSame(pageFailure, listFailure.getCause());

        final Stream<Long> stream = facade.stream(Long.class, "SELECT v FROM t").get();
        assertSame(pageFailure, assertThrows(IllegalStateException.class, stream::toList));
    }

    @Test
    public void laterPageErrorReachesCallerUnwrapped() {
        final AssertionError error = new AssertionError("page failed");
        final String query = "SELECT v FROM t";

        assertAll(() -> {
            final ContinuableFuture<List<Long>> list = asyncFailingWith(error, false).list(Long.class, query);
            assertSame(error, assertThrows(ExecutionException.class, list::get).getCause());
            assertSame(error, assertThrows(ExecutionException.class, list::get).getCause());
        }, () -> assertSame(error, assertThrows(ExecutionException.class, () -> asyncFailingWith(error, false).query(query).get()).getCause()), () -> {
            final Stream<Long> stream = asyncFailingWith(error, false).stream(Long.class, query).get();
            assertSame(error, assertThrows(AssertionError.class, stream::toList));
        }, () -> {
            final ResultSet rs = asyncFailingWith(error, false).execute(query).get();
            assertEquals(1L, rs.iterator().next().getObject(0));
            assertSame(error, assertThrows(AssertionError.class, rs::all));
        }, () -> assertSame(error, assertThrows(ExecutionException.class, () -> asyncFailingWith(error, true).list(Long.class, query).get()).getCause()));
    }

    @Test
    public void getWithTimeoutDoesNotBoundMappingOfLaterPages() throws Exception {
        final ColumnDefinitions columns = bigintColumns("v");
        final AsyncResultSet second = mockPage(columns, null, mockRow(columns, 2L));
        final CompletableFuture<AsyncResultSet> secondFuture = new CompletableFuture<>();
        final CountDownLatch fetching = new CountDownLatch(1);
        final AsyncResultSet first = mockPage(columns, null, mockRow(columns, 1L));
        when(first.hasMorePages()).thenReturn(true);
        when(first.fetchNextPage()).thenAnswer(inv -> {
            fetching.countDown();
            return secondFuture;
        });
        final Thread completer = new Thread(() -> {
            try {
                fetching.await();
                secondFuture.complete(second);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        completer.setDaemon(true);
        completer.start();

        try {
            final ContinuableFuture<List<Long>> future = asyncReturningPage(first).list(Long.class, "SELECT v FROM t");
            assertEquals(Arrays.asList(1L, 2L), future.get(1, TimeUnit.NANOSECONDS));
        } finally {
            completer.interrupt();
        }
    }

    @Test
    public void repeatedGetExecuteReturnsSameResultSet() throws Exception {
        stubOneRowPerExecution();

        final ContinuableFuture<ResultSet> future = async.execute("SELECT id FROM t WHERE id = ?", 1);
        final ResultSet first = future.get();

        assertSame(first, future.get());
        assertTrue(first.iterator().hasNext());
    }

    @Test
    public void repeatedGetForGetAndListReturnsSameResult() throws Exception {
        stubOneRowPerExecution();
        when(mockExecutor.prepareQuery(any(), any(), any(), anyInt())).thenReturn(new SP("SELECT id FROM t WHERE id = ?", ImmutableList.of(1)));
        when(mockExecutor.fetchOnlyOne(eq(String.class), any(ResultSet.class))).thenAnswer(inv -> {
            final Iterator<Row> it = ((ResultSet) inv.getArgument(1)).iterator();
            if (!it.hasNext()) {
                return null;
            }
            it.next();
            return "row";
        });
        when(mockExecutor.toList(eq(String.class), any(ResultSet.class))).thenAnswer(inv -> ((ResultSet) inv.getArgument(1)).all());

        final ContinuableFuture<Optional<String>> get = async.get(String.class, Filters.eq("id", 1));
        assertEquals("row", get.get().orElseNull());
        assertEquals("row", get.get().orElseNull());

        final ContinuableFuture<List<String>> list = async.list(String.class, "SELECT id FROM t WHERE id = ?", 1);
        assertEquals(1, list.get().size());
        assertSame(list.get(), list.get());
    }

    @Test
    public void repeatedGetQueryForSingleValueAndFindFirstReturnsSameResult() throws Exception {
        stubOneRowPerExecution();
        when(mockExecutor.readFirstColumn(any(Row.class), eq(String.class))).thenReturn("v");
        when(mockExecutor.readRow(eq(String.class), any(Row.class))).thenReturn("v");

        final ContinuableFuture<Nullable<String>> value = async.queryForSingleValue(String.class, "SELECT v FROM t WHERE id = ?", 1);
        assertEquals("v", value.get().orElseNull());
        assertEquals("v", value.get().orElseNull());

        final ContinuableFuture<Optional<String>> first = async.findFirst(String.class, "SELECT v FROM t WHERE id = ?", 1);
        assertEquals("v", first.get().orElseNull());
        assertEquals("v", first.get().orElseNull());

        final ContinuableFuture<Boolean> exists = async.exists("SELECT v FROM t WHERE id = ?", 1);
        assertTrue(exists.get());
        assertTrue(exists.get());
    }

    @Test
    public void repeatedGetGettReplaysDuplicateResultFailure() {
        final Row row1 = mock(Row.class);
        final Row row2 = mock(Row.class);
        when(mockExecutor.prepareStatement(anyString(), any(Object[].class))).thenReturn(mockStatement);
        when(mockSession.executeAsync(any(Statement.class))).thenAnswer(inv -> completed(oneShotPage(row1, row2)));
        when(mockExecutor.prepareQuery(any(), any(), any(), anyInt())).thenReturn(new SP("SELECT id FROM t", ImmutableList.empty()));
        when(mockExecutor.fetchOnlyOne(eq(String.class), any(ResultSet.class))).thenAnswer(inv -> {
            final Iterator<Row> it = ((ResultSet) inv.getArgument(1)).iterator();
            if (!it.hasNext()) {
                return null;
            }
            it.next();
            if (it.hasNext()) {
                throw new DuplicateResultException();
            }
            return "row";
        });

        final ContinuableFuture<String> future = async.gett(String.class, Filters.eq("status", "x"));

        for (int i = 0; i < 2; i++) {
            final ExecutionException ex = assertThrows(ExecutionException.class, future::get);
            assertInstanceOf(DuplicateResultException.class, ex.getCause());
        }
    }

    @Test
    public void repeatedGetGettReplaysMappingError() {
        final Row row = mock(Row.class);
        when(mockExecutor.prepareStatement(anyString(), any(Object[].class))).thenReturn(mockStatement);
        when(mockSession.executeAsync(any(Statement.class))).thenAnswer(inv -> completed(oneShotPage(row)));
        when(mockExecutor.prepareQuery(any(), any(), any(), anyInt())).thenReturn(new SP("SELECT id FROM t", ImmutableList.empty()));
        final ExceptionInInitializerError mappingError = new ExceptionInInitializerError("static init failed");
        when(mockExecutor.fetchOnlyOne(eq(String.class), any(ResultSet.class))).thenAnswer(inv -> {
            final Iterator<Row> it = ((ResultSet) inv.getArgument(1)).iterator();
            if (!it.hasNext()) {
                return null;
            }
            it.next();
            throw mappingError;
        });

        final ContinuableFuture<String> future = async.gett(String.class, Filters.eq("id", 1));

        for (int i = 0; i < 2; i++) {
            final ExecutionException ex = assertThrows(ExecutionException.class, future::get);
            assertSame(mappingError, ex.getCause());
        }
    }

    @Test
    public void memoizedFunctionReplaysOutcomeAndReleasesCapturedFunction() throws Exception {
        final AtomicReference<Object> heavyCapture = new AtomicReference<>(new byte[64]);
        final AtomicInteger okCalls = new AtomicInteger();
        final Throwables.Function<String, String, Exception> fn = AsyncCassandraExecutorBase.memoize(input -> {
            okCalls.incrementAndGet();
            assertNotNull(heavyCapture.get());
            return "ok:" + input;
        });

        final Field funcField = fn.getClass().getDeclaredField("func");
        funcField.setAccessible(true);
        assertNotNull(funcField.get(fn));

        assertEquals("ok:1", fn.apply("1"));
        assertNull(funcField.get(fn));
        assertEquals("ok:1", fn.apply("2"));
        assertEquals(1, okCalls.get());

        final AtomicInteger errCalls = new AtomicInteger();
        final AssertionError err = new AssertionError("boom");
        final Throwables.Function<String, String, Exception> failingFn = AsyncCassandraExecutorBase.memoize(input -> {
            errCalls.incrementAndGet();
            throw err;
        });
        assertSame(err, assertThrows(AssertionError.class, () -> failingFn.apply("a")));
        assertNull(funcField.get(failingFn));
        assertSame(err, assertThrows(AssertionError.class, () -> failingFn.apply("b")));
        assertEquals(1, errCalls.get());
    }

    @Test
    public void memoizedFunctionReplaysSneakyThrownCheckedThrowable() {
        final OddThrowable odd = new OddThrowable();
        final int[] calls = { 0 };
        final Throwables.Function<String, String, Exception> fn = AsyncCassandraExecutorBase.memoize(input -> {
            calls[0]++;
            throw AsyncCassandraExecutorTest.<RuntimeException> sneakyThrow(odd);
        });

        assertSame(odd, assertThrows(OddThrowable.class, () -> fn.apply("a")));
        assertSame(odd, assertThrows(OddThrowable.class, () -> fn.apply("b")));
        assertEquals(1, calls[0]);
    }

    @Test
    public void recursiveRetrievalDoesNotAdvanceTheSameCursorTwice() {
        final AtomicReference<Throwables.Function<String, String, Exception>> mapping = new AtomicReference<>();
        final AtomicInteger calls = new AtomicInteger();
        mapping.set(AsyncCassandraExecutorBase.memoize(input -> calls.incrementAndGet() == 1 ? mapping.get().apply(input) : "next row"));

        final IllegalStateException failure = assertThrows(IllegalStateException.class, () -> mapping.get().apply("first row"));
        assertSame(failure, assertThrows(IllegalStateException.class, () -> mapping.get().apply("again")));
        assertEquals(1, calls.get());
    }

    @Test
    public void concurrentRetrievalReplaysOneResultWithoutHoldingMapperMonitor() throws Exception {
        final AtomicReference<Throwables.Function<String, String, Exception>> mapping = new AtomicReference<>();
        final CountDownLatch started = new CountDownLatch(1);
        final AtomicReference<Thread> waiter = new AtomicReference<>();
        final AtomicInteger calls = new AtomicInteger();
        mapping.set(AsyncCassandraExecutorBase.memoize(input -> {
            calls.incrementAndGet();
            started.countDown();
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (waiter.get() == null || waiter.get().getState() != Thread.State.WAITING) {
                assertTrue(System.nanoTime() - deadline < 0, "The concurrent retrieval did not wait for the first result");
                Thread.sleep(1);
            }
            assertFalse(Thread.holdsLock(mapping.get()), "A page fetch or bean setter must be able to block without holding the monitor");
            return input;
        }));

        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            final Future<String> first = pool.submit(() -> mapping.get().apply("first"));
            assertTrue(started.await(10, TimeUnit.SECONDS));
            final Future<String> second = pool.submit(() -> {
                waiter.set(Thread.currentThread());
                return mapping.get().apply("second");
            });

            assertEquals("first", first.get(10, TimeUnit.SECONDS));
            assertEquals("first", second.get(10, TimeUnit.SECONDS));
            assertEquals(1, calls.get());
        }
    }

    @Test
    public void interruptedWaitForConcurrentMappingKeepsInterruptStatus() throws Exception {
        final CountDownLatch mapping = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final ContinuableFuture<String> future = ContinuableFuture.wrap(CompletableFuture.completedFuture("row"))
                .map(AsyncCassandraExecutorBase.memoize(row -> {
                    mapping.countDown();
                    assertTrue(release.await(30, TimeUnit.SECONDS));
                    return "mapped " + row;
                }));
        final Future<String> first = CompletableFuture.supplyAsync(() -> {
            try {
                return future.get();
            } catch (final Exception e) {
                throw new IllegalStateException(e);
            }
        });
        assertTrue(mapping.await(30, TimeUnit.SECONDS));

        Thread.currentThread().interrupt();
        final ExecutionException e;
        final boolean interrupted;

        try {
            e = assertThrows(ExecutionException.class, future::get);
        } finally {
            interrupted = Thread.interrupted();
            release.countDown();
        }

        assertInstanceOf(InterruptedException.class, e.getCause());
        assertTrue(interrupted);
        assertEquals("mapped row", first.get(30, TimeUnit.SECONDS));
        assertEquals("mapped row", future.get());
    }

    // ---- helpers and fixtures ----

    private static CqlSession newMockSession() {
        return newMockSession(mock(MutableCodecRegistry.class));
    }

    private static CqlSession newMockSession(final CodecRegistry registry) {
        final CqlSession session = mock(CqlSession.class);
        final DriverContext context = mock(DriverContext.class);
        when(session.getContext()).thenReturn(context);
        when(context.getCodecRegistry()).thenReturn(registry);
        return session;
    }

    private CompletionStage<AsyncResultSet> completed(final AsyncResultSet rs) {
        return CompletableFuture.completedFuture(rs);
    }

    private static AsyncResultSet oneShotPage(final Row... rows) {
        final AsyncResultSet rs = mock(AsyncResultSet.class);
        final Iterator<Row> iter = Arrays.asList(rows).iterator();
        when(rs.currentPage()).thenReturn(() -> iter);
        when(rs.hasMorePages()).thenReturn(false);
        return rs;
    }

    private void stubOneRowPerExecution() {
        final Row row = mock(Row.class);
        when(mockExecutor.prepareStatement(anyString(), any(Object[].class))).thenReturn(mockStatement);
        when(mockSession.executeAsync(any(Statement.class))).thenAnswer(inv -> completed(oneShotPage(row)));
    }

    private static ColumnDefinitions singleColumnDefinitions() {
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);
        final ColumnDefinition column = mock(ColumnDefinition.class);
        when(columns.size()).thenReturn(1);
        when(columns.get(0)).thenReturn(column);
        when(column.getName()).thenReturn(CqlIdentifier.fromInternal("v"));
        return columns;
    }

    private static Row valueRow(final ColumnDefinitions columns, final Object value) {
        final Row row = mock(Row.class);
        when(row.getColumnDefinitions()).thenReturn(columns);
        when(row.getObject(0)).thenReturn(value);
        return row;
    }

    private static AsyncResultSet threePageSequence(final ColumnDefinitions columns, final RuntimeException lastPageFailure) {
        final AsyncResultSet third = lastPageFailure == null ? new MultiPageStandIn(columns, null, null, valueRow(columns, 3L)) : null;
        final AsyncResultSet second = new MultiPageStandIn(columns, third, lastPageFailure);
        return new MultiPageStandIn(columns, second, null, valueRow(columns, 1L), valueRow(columns, 2L));
    }

    private static AsyncCassandraExecutor asyncReturningSingleColumnValue(final Object value) {
        final CqlSession session = newMockSession(CodecRegistry.DEFAULT);
        final PreparedStatement prepared = mock(PreparedStatement.class);
        final ColumnDefinitions noVariables = mock(ColumnDefinitions.class);
        when(noVariables.size()).thenReturn(0);
        when(prepared.getVariableDefinitions()).thenReturn(noVariables);
        when(prepared.bind(any(Object[].class))).thenReturn(mock(BoundStatement.class));
        when(session.prepare(anyString())).thenReturn(prepared);
        final ColumnDefinitions columns = singleColumnDefinitions();
        when(session.executeAsync(any(Statement.class))).thenAnswer(inv -> {
            final Row row = valueRow(columns, value);
            return CompletableFuture.completedFuture(new MultiPageStandIn(columns, null, null, row));
        });
        return new CassandraExecutor(session).async();
    }

    private static AsyncCassandraExecutor asyncFailingWith(final Throwable failure, final boolean failFirstPage) {
        final CqlSession session = newMockSession(CodecRegistry.DEFAULT);
        final PreparedStatement prepared = mock(PreparedStatement.class);
        final ColumnDefinitions noVariables = mock(ColumnDefinitions.class);
        when(noVariables.size()).thenReturn(0);
        when(prepared.getVariableDefinitions()).thenReturn(noVariables);
        when(prepared.bind()).thenReturn(mock(BoundStatement.class));
        when(session.prepare(anyString())).thenReturn(prepared);
        final ColumnDefinitions columns = singleColumnDefinitions();
        when(session.executeAsync(any(Statement.class))).thenAnswer(inv -> {
            final CompletableFuture<AsyncResultSet> failed = new CompletableFuture<>();
            failed.completeExceptionally(failure);
            if (failFirstPage) {
                return failed;
            }
            final Iterator<Row> rows = List.of(valueRow(columns, 1L)).iterator();
            final AsyncResultSet first = mock(AsyncResultSet.class);
            when(first.getColumnDefinitions()).thenReturn(columns);
            when(first.currentPage()).thenReturn(() -> rows);
            when(first.hasMorePages()).thenReturn(true);
            when(first.fetchNextPage()).thenReturn(failed);
            return CompletableFuture.completedFuture(first);
        });
        return new CassandraExecutor(session).async();
    }

    private static AsyncCassandraExecutor asyncReturningPage(final AsyncResultSet firstPage) {
        final CqlSession session = newMockSession(CodecRegistry.DEFAULT);
        final ColumnDefinitions noVariables = mock(ColumnDefinitions.class);
        when(noVariables.size()).thenReturn(0);
        final PreparedStatement prepared = mock(PreparedStatement.class);
        when(prepared.getVariableDefinitions()).thenReturn(noVariables);
        when(prepared.bind()).thenReturn(mock(BoundStatement.class));
        when(session.prepare(anyString())).thenReturn(prepared);
        when(session.executeAsync(any(Statement.class))).thenReturn(CompletableFuture.completedFuture(firstPage));
        return new CassandraExecutor(session).async();
    }

    private static ColumnDefinitions bigintColumns(final String... names) {
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);
        when(columns.size()).thenReturn(names.length);
        for (int i = 0; i < names.length; i++) {
            final ColumnDefinition column = mock(ColumnDefinition.class);
            when(column.getName()).thenReturn(CqlIdentifier.fromInternal(names[i]));
            when(column.getType()).thenReturn(DataTypes.BIGINT);
            when(columns.get(i)).thenReturn(column);
        }
        return columns;
    }

    private static Row mockRow(final ColumnDefinitions columns, final Object... values) {
        final Row row = mock(Row.class);
        when(row.getColumnDefinitions()).thenReturn(columns);
        for (int i = 0; i < values.length; i++) {
            when(row.getObject(i)).thenReturn(values[i]);
        }
        return row;
    }

    private static AsyncResultSet mockPage(final ColumnDefinitions columns, final AsyncResultSet next, final Row... rows) {
        final AsyncResultSet page = mock(AsyncResultSet.class);
        when(page.getColumnDefinitions()).thenReturn(columns);
        when(page.currentPage()).thenReturn(Arrays.asList(rows));
        when(page.remaining()).thenReturn(rows.length);
        when(page.hasMorePages()).thenReturn(next != null);
        if (next != null) {
            when(page.fetchNextPage()).thenReturn(CompletableFuture.completedFuture(next));
        }
        return page;
    }

    private static void assertFutureFailsWith(final Class<? extends Throwable> cause, final ContinuableFuture<?> future) {
        final ExecutionException failure = assertThrows(ExecutionException.class, future::get);
        assertInstanceOf(cause, failure.getCause());
    }

    private static void assertFailsWithSingleColumnIae(final ContinuableFuture<?> future) {
        final ExecutionException e = assertThrows(ExecutionException.class, future::get);
        assertInstanceOf(IllegalArgumentException.class, e.getCause());
        assertTrue(e.getCause().getMessage().contains("Column count must be 1"), e.getCause().getMessage());
    }

    private static void assertLossyBind(final Executable call) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, call);
        assertTrue(e.getMessage().contains("CQL type int"), e.getMessage());
    }

    @SuppressWarnings("unchecked")
    private static <E extends Throwable> E sneakyThrow(final Throwable e) throws E {
        throw (E) e;
    }

    private static final class OddThrowable extends Throwable {
        private static final long serialVersionUID = 1L;

        OddThrowable() {
            super("odd");
        }
    }

    private static final class MultiPageStandIn implements AsyncResultSet {
        private final ColumnDefinitions definitions;
        private final ExecutionInfo executionInfo = mock(ExecutionInfo.class);
        private final Deque<Row> rows;
        private final AsyncResultSet nextPage;
        private final RuntimeException nextPageFailure;
        private final Iterator<Row> iterator;

        MultiPageStandIn(final ColumnDefinitions definitions, final AsyncResultSet nextPage, final RuntimeException nextPageFailure, final Row... rows) {
            this.definitions = definitions;
            this.rows = new ArrayDeque<>(Arrays.asList(rows));
            this.nextPage = nextPage;
            this.nextPageFailure = nextPageFailure;
            this.iterator = new Iterator<>() {
                @Override
                public boolean hasNext() {
                    return !MultiPageStandIn.this.rows.isEmpty();
                }

                @Override
                public Row next() {
                    if (MultiPageStandIn.this.rows.isEmpty()) {
                        throw new NoSuchElementException();
                    }
                    return MultiPageStandIn.this.rows.poll();
                }
            };
        }

        @Override
        public ColumnDefinitions getColumnDefinitions() {
            return definitions;
        }

        @Override
        public ExecutionInfo getExecutionInfo() {
            return executionInfo;
        }

        @Override
        public Iterable<Row> currentPage() {
            return () -> iterator;
        }

        @Override
        public int remaining() {
            return rows.size();
        }

        @Override
        public boolean hasMorePages() {
            return nextPage != null || nextPageFailure != null;
        }

        @Override
        public CompletionStage<AsyncResultSet> fetchNextPage() {
            if (nextPageFailure != null) {
                final CompletableFuture<AsyncResultSet> failed = new CompletableFuture<>();
                failed.completeExceptionally(nextPageFailure);
                return failed;
            }
            return CompletableFuture.completedFuture(nextPage);
        }

        @Override
        public boolean wasApplied() {
            return true;
        }
    }

    public static class TimeBean {
        private Time v;

        public Time getV() {
            return v;
        }

        public void setV(final Time v) {
            this.v = v;
        }
    }

    @Table("orders_async_v4")
    public static class OrderEntity {
        @Id
        private Long orderId;
        private String label;

        public Long getOrderId() {
            return orderId;
        }

        public void setOrderId(final Long orderId) {
            this.orderId = orderId;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    public static class KeyOnlyEntity {
        @Id
        private Long id;

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }
    }
}
