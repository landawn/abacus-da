/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra.v3;

import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.immediateFuture;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.function.BiFunction;
import java.util.function.Supplier;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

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
import com.datastax.driver.core.ResultSetFuture;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.Statement;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.query.condition.Criteria;
import com.landawn.abacus.util.ContinuableFuture;
import com.landawn.abacus.util.function.Function;
import com.landawn.abacus.util.stream.Stream;
import com.landawn.abacus.util.u.Nullable;
import com.landawn.abacus.util.u.Optional;
import com.landawn.abacus.util.u.OptionalInt;

/**
 * Unit tests for driver 3 {@link AsyncCassandraExecutor}.
 */
@SuppressWarnings("deprecation")
public class AsyncCassandraExecutorTest extends TestBase {

    private CassandraExecutor mockExecutor;
    private Session mockSession;
    private ResultSet mockResultSet;
    private ResultSetFuture mockFuture;
    private Statement mockStatement;
    private AsyncCassandraExecutor async;

    @BeforeEach
    public void setUp() {
        mockExecutor = mock(CassandraExecutor.class);
        mockSession = mock(Session.class);
        mockResultSet = mock(ResultSet.class);
        mockFuture = mock(ResultSetFuture.class);
        mockStatement = mock(Statement.class);

        when(mockExecutor.session()).thenReturn(mockSession);
        when(mockResultSet.iterator()).thenAnswer(inv -> Collections.<Row> emptyIterator());

        async = new AsyncCassandraExecutor(mockExecutor);
    }

    // ---- Construction & sync() ----

    @Test
    public void constructorRejectsNullExecutor() {
        assertThrows(IllegalArgumentException.class, () -> new AsyncCassandraExecutor(null));
    }

    @Test
    public void constructorStoresExecutor() {
        final AsyncCassandraExecutor facade = new AsyncCassandraExecutor(mockExecutor);
        assertNotNull(facade);
        assertSame(mockExecutor, facade.sync());
    }

    @Test
    public void syncReturnsUnderlyingExecutor() {
        assertSame(mockExecutor, async.sync());
    }

    // ---- Argument validation ----

    @Test
    public void nullStatementAndTargetClassThrowIllegalArgumentException() {
        assertThrows(IllegalArgumentException.class, () -> async.execute((Statement) null));
        assertThrows(IllegalArgumentException.class, () -> async.stream(Object.class, (Statement) null));
        assertThrows(IllegalArgumentException.class, () -> async.get((Class<Object>) null, 1L));
        assertThrows(IllegalArgumentException.class, () -> async.gett((Class<Object>) null, 1L));
        assertThrows(IllegalArgumentException.class, () -> async.exists((Class<?>) null, 1L));
        assertThrows(IllegalArgumentException.class, () -> async.delete((Class<?>) null, 1L));
        assertThrows(IllegalArgumentException.class, () -> async.delete((Class<?>) null, (Collection<String>) null, 1L));
    }

    @Test
    public void nullFunctionalInterfaceArgumentsThrowIllegalArgumentException() {
        assertThrows(IllegalArgumentException.class, () -> async.stream("SELECT * FROM t", (BiFunction<ColumnDefinitions, Row, Object>) null));
        assertThrows(IllegalArgumentException.class, () -> async.stream((Statement) null, (BiFunction<ColumnDefinitions, Row, Object>) null));
        assertThrows(IllegalArgumentException.class, () -> async.stream(mockStatement, (BiFunction<ColumnDefinitions, Row, Object>) null));
    }

    // ---- stream(...) ----

    @Test
    public void streamQueryRowMapperRepeatedGetDoesNotReReadResultSet() throws Exception {
        final Row row = mock(Row.class);
        final ResultSet resultSet = mock(ResultSet.class);
        when(resultSet.iterator()).thenReturn(Arrays.asList(row).iterator()); // one-shot cursor, like the driver's
        when(mockExecutor.prepareStatement(anyString(), any(Object[].class))).thenReturn(mockStatement);
        final ResultSetFuture f = immediateFuture(resultSet);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(f);

        final BiFunction<ColumnDefinitions, Row, String> rowMapper = (cd, r) -> "X";
        when(mockExecutor.createRowMapper(eq(rowMapper))).thenReturn(r -> "X");

        final ContinuableFuture<Stream<String>> future = async.stream("SELECT * FROM t WHERE id = ?", rowMapper, 1);
        final Stream<String> first = future.get();
        final Stream<String> second = future.get();

        assertSame(first, second);
        assertEquals(Arrays.asList("X"), first.toList());
        verify(resultSet, times(1)).iterator();
    }

    @Test
    public void streamRowMapperErrorRepeatedGetReplaysErrorWithoutReReadingResultSet() throws Exception {
        final Row row = mock(Row.class);
        final ResultSet resultSet = mock(ResultSet.class);
        when(resultSet.iterator()).thenReturn(Arrays.asList(row).iterator());
        when(mockExecutor.prepareStatement(anyString(), any(Object[].class))).thenReturn(mockStatement);
        final ResultSetFuture f = immediateFuture(resultSet);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(f);

        final BiFunction<ColumnDefinitions, Row, String> rowMapper = (cd, r) -> "X";
        final AssertionError error = new AssertionError("mapper setup failed");
        when(mockExecutor.createRowMapper(eq(rowMapper))).thenThrow(error).thenReturn(r -> "X");

        final ContinuableFuture<Stream<String>> future = async.stream("SELECT * FROM t WHERE id = ?", rowMapper, 1);

        assertSame(error, assertThrows(ExecutionException.class, future::get).getCause());
        assertSame(error, assertThrows(ExecutionException.class, future::get).getCause());
        verify(resultSet, times(1)).iterator();
    }

    @Test
    public void streamStatementRowMapperRepeatedGetDoesNotReReadResultSet() throws Exception {
        final Row row = mock(Row.class);
        final ResultSet resultSet = mock(ResultSet.class);
        when(resultSet.iterator()).thenReturn(Arrays.asList(row).iterator());
        final ResultSetFuture f = immediateFuture(resultSet);
        when(mockSession.executeAsync(mockStatement)).thenReturn(f);

        final BiFunction<ColumnDefinitions, Row, String> rowMapper = (cd, r) -> "Y";
        when(mockExecutor.createRowMapper(eq(rowMapper))).thenReturn(r -> "Y");

        final ContinuableFuture<Stream<String>> future = async.stream(mockStatement, rowMapper);
        final Stream<String> first = future.get();
        final Stream<String> second = future.get();

        assertSame(first, second);
        assertEquals(Arrays.asList("Y"), first.toList());
        verify(resultSet, times(1)).iterator();
    }

    @Test
    public void streamRowMapperLambdaIsExercised() throws Exception {
        final Row row = mock(Row.class);
        when(mockResultSet.iterator()).thenReturn(Arrays.asList(row).iterator());
        when(mockExecutor.prepareStatement(anyString(), any(Object[].class))).thenReturn(mockStatement);
        final ResultSetFuture futureResult = immediateFuture(mockResultSet);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(futureResult);

        final BiFunction<ColumnDefinitions, Row, String> rowMapper = (cd, r) -> "X";
        when(mockExecutor.createRowMapper(eq(rowMapper))).thenReturn(r -> "X");

        final ContinuableFuture<Stream<String>> future = async.stream("SELECT * FROM t WHERE id = ?", rowMapper, 1);
        assertEquals(Collections.singletonList("X"), future.get().toList());
    }

    @Test
    public void streamStringAndParamsReturnsStreamFuture() throws Exception {
        when(mockExecutor.prepareStatement(anyString(), any(Object[].class))).thenReturn(mockStatement);
        final ResultSetFuture futureResult = immediateFuture(mockResultSet);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(futureResult);
        @SuppressWarnings("unchecked")
        final Function<Row, Object[]> mapper = row -> new Object[] {};
        when(mockExecutor.createRowMapper(eq(Object[].class))).thenReturn(mapper);

        final ContinuableFuture<Stream<Object[]>> future = async.stream("SELECT * FROM t WHERE id = ?", 1);

        assertNotNull(future);
        final Stream<Object[]> stream = future.get();
        assertNotNull(stream);
        assertEquals(0, stream.count());
    }

    @Test
    public void streamStringNoParamsReturnsStreamFuture() throws Exception {
        when(mockExecutor.prepareStatement(anyString(), any(Object[].class))).thenReturn(mockStatement);
        final ResultSetFuture futureResult = immediateFuture(mockResultSet);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(futureResult);
        @SuppressWarnings("unchecked")
        final Function<Row, Object[]> mapper = row -> new Object[] {};
        when(mockExecutor.createRowMapper(eq(Object[].class))).thenReturn(mapper);

        final ContinuableFuture<Stream<Object[]>> future = async.stream("SELECT * FROM t");

        assertNotNull(future);
        assertEquals(0, future.get().count());
    }

    @Test
    public void streamWithRowMapperStatement() throws Exception {
        final ResultSetFuture futureResult = immediateFuture(mockResultSet);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(futureResult);

        final BiFunction<ColumnDefinitions, Row, String> rowMapper = (cd, r) -> "x";
        when(mockExecutor.createRowMapper(eq(rowMapper))).thenReturn(r -> "x");

        final Statement stmt = new SimpleStatement("SELECT * FROM t");
        final ContinuableFuture<Stream<String>> future = async.stream(stmt, rowMapper);

        assertNotNull(future);
        assertEquals(0, future.get().count());
    }

    @Test
    public void streamWithRowMapperString() throws Exception {
        when(mockExecutor.prepareStatement(anyString(), any(Object[].class))).thenReturn(mockStatement);
        final ResultSetFuture futureResult = immediateFuture(mockResultSet);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(futureResult);

        final BiFunction<ColumnDefinitions, Row, String> rowMapper = (cd, r) -> "x";
        when(mockExecutor.createRowMapper(eq(rowMapper))).thenReturn(r -> "x");

        final ContinuableFuture<Stream<String>> future = async.stream("SELECT * FROM t", rowMapper, 1);

        assertNotNull(future);
        assertEquals(0, future.get().count());
    }

    static List<Throwable> cursorFailures() {
        return List.of(new IllegalStateException("cursor failed"), new AssertionError("cursor error"), new Throwable("cursor failure"));
    }

    @ParameterizedTest
    @MethodSource("cursorFailures")
    void streamReplaysTheCachedIteratorFailure(final Throwable cursorFailed) throws Exception {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            final ResultSet rows = mock(ResultSet.class);
            when(rows.iterator()).thenAnswer(invocation -> {
                throw cursorFailed;
            });
            final ResultSetFuture future = immediateFuture(rows);
            when(fixture.session.executeAsync(any(Statement.class))).thenReturn(future);

            final ContinuableFuture<?> streamed = fixture.executor.async().stream(new SimpleStatement("SELECT id FROM items"), (definitions, row) -> "x");
            final ExecutionException first = assertThrows(ExecutionException.class, streamed::get);
            final ExecutionException second = assertThrows(ExecutionException.class, streamed::get);

            assertSame(cursorFailed, first.getCause());
            assertSame(cursorFailed, second.getCause());
            verify(rows, times(1)).iterator();
        }
    }

    // ---- execute(...) ----

    @Test
    public void executeStringFutureGetReturnsResultSet() throws Exception {
        final ResultSetFuture futureResult = immediateFuture(mockResultSet);
        when(mockExecutor.prepareStatement("SELECT * FROM t")).thenReturn(mockStatement);
        when(mockSession.executeAsync(mockStatement)).thenReturn(futureResult);

        final ResultSet result = async.execute("SELECT * FROM t").get();

        assertSame(mockResultSet, result);
    }

    @Test
    public void executeStringOnlyDelegatesToSession() {
        when(mockExecutor.prepareStatement("SELECT * FROM t")).thenReturn(mockStatement);
        when(mockSession.executeAsync(mockStatement)).thenReturn(mockFuture);

        final ContinuableFuture<ResultSet> future = async.execute("SELECT * FROM t");

        assertNotNull(future);
        verify(mockSession).executeAsync(mockStatement);
    }

    @Test
    public void executeStringAndParamsDelegatesToSession() {
        when(mockExecutor.prepareStatement(anyString(), any(Object[].class))).thenReturn(mockStatement);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(mockFuture);

        final ContinuableFuture<ResultSet> future = async.execute("SELECT * FROM t WHERE id = ?", 1);

        assertNotNull(future);
        verify(mockSession).executeAsync(mockStatement);
    }

    @Test
    public void executeStringAndMapParamsDelegatesToSession() {
        final Map<String, Object> params = new HashMap<>();
        params.put("id", 1);
        when(mockExecutor.prepareStatement(anyString(), eq(params))).thenReturn(mockStatement);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(mockFuture);

        final ContinuableFuture<ResultSet> future = async.execute("SELECT * FROM t WHERE id = :id", params);

        assertNotNull(future);
        verify(mockSession).executeAsync(mockStatement);
    }

    @Test
    public void executeStringAndNullMapParamsDelegatesToParameterlessPrepareStatement() {
        when(mockExecutor.prepareStatement("SELECT * FROM t")).thenReturn(mockStatement);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(mockFuture);

        final ContinuableFuture<ResultSet> future = async.execute("SELECT * FROM t", (Map<String, Object>) null);

        assertNotNull(future);
        verify(mockExecutor).prepareStatement("SELECT * FROM t");
        verify(mockSession).executeAsync(mockStatement);
    }

    @Test
    public void executeStatementDelegatesToSession() {
        final Statement stmt = new SimpleStatement("SELECT * FROM t");
        when(mockSession.executeAsync(eq(stmt))).thenReturn(mockFuture);

        final ContinuableFuture<ResultSet> future = async.execute(stmt);

        assertNotNull(future);
        verify(mockSession).executeAsync(stmt);
    }

    @Test
    public void singleValueTypeParameterThroughAsyncAndRecordStillSuppliesNamedValues() throws Exception {
        final Session session = newSession();
        final CassandraExecutor executor = new CassandraExecutor(session);
        final String select = "SELECT * FROM events WHERE ts = ?";
        final Object[][] bound = stubPrepare(session, select, "ts", DataType.timestamp());
        final ResultSetFuture future = immediateFuture(mock(ResultSet.class));
        when(session.executeAsync(any(Statement.class))).thenReturn(future);
        final Calendar calendar = Calendar.getInstance();
        calendar.setTimeInMillis(1_600_000_000_000L);

        executor.async().execute(select, calendar).get();

        assertEquals(Arrays.asList(new Date(1_600_000_000_000L)), Arrays.asList(bound[0]));

        // A record still supplies named values.
        final String byKey = "SELECT * FROM events WHERE id = ? AND name = ?";
        final Object[][] keyBound = stubPrepare(session, byKey, "id", DataType.cint(), "name", DataType.text());
        executor.prepareStatement(byKey, new KeyRecord(8, "r"));
        assertEquals(Arrays.asList(8, "r"), Arrays.asList(keyBound[0]));
    }

    // ---- Inherited async query & LIMIT-condition contracts ----

    @Test
    public void findFirstWithEmptyResultSetReturnsEmpty() throws Exception {
        when(mockExecutor.prepareStatement(anyString(), any(Object[].class))).thenReturn(mockStatement);
        final ResultSetFuture futureResult = immediateFuture(mockResultSet);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(futureResult);
        @SuppressWarnings("unchecked")
        final Function<Row, String> mapper = row -> "v";
        when(mockExecutor.createRowMapper(eq(String.class))).thenReturn(mapper);

        final ContinuableFuture<Optional<String>> future = async.findFirst(String.class, "SELECT * FROM t WHERE id = ?", 1);

        assertNotNull(future);
        assertTrue(future.get().isEmpty());
    }

    @Test
    public void findFirstWithRowReturnsValue() throws Exception {
        final Row row = mock(Row.class);
        when(mockResultSet.iterator()).thenReturn(Arrays.asList(row).iterator());
        when(mockExecutor.prepareStatement(anyString(), any(Object[].class))).thenReturn(mockStatement);
        final ResultSetFuture futureResult = immediateFuture(mockResultSet);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(futureResult);
        when(mockExecutor.readRow(eq(String.class), eq(row))).thenReturn("hello");

        final Optional<String> result = async.findFirst(String.class, "SELECT name FROM t WHERE id = ?", 1).get();

        assertTrue(result.isPresent());
        assertEquals("hello", result.get());
    }

    @Test
    public void findFirstSingleValueTargetOverTwoColumnsFailsGetWithIllegalArgumentException() throws Exception {
        final Session session = newSession();
        final CassandraExecutor executor = new CassandraExecutor(session);
        final PreparedStatement prepared = mock(PreparedStatement.class);
        when(prepared.getVariables()).thenReturn(mock(ColumnDefinitions.class));
        when(prepared.bind(any(Object[].class))).thenReturn(mock(BoundStatement.class));
        when(session.prepare(anyString())).thenReturn(prepared);
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);
        when(columns.size()).thenReturn(2);
        when(columns.getName(0)).thenReturn("id");
        when(columns.getName(1)).thenReturn("name");
        when(session.executeAsync(any(Statement.class))).thenAnswer(inv -> {
            final Row row = mock(Row.class);
            when(row.getColumnDefinitions()).thenReturn(columns);
            when(row.getObject(0)).thenReturn(7L);
            when(row.getObject(1)).thenReturn("Ada");
            final ResultSet resultSet = mock(ResultSet.class);
            when(resultSet.getColumnDefinitions()).thenReturn(columns);
            when(resultSet.iterator()).thenReturn(List.of(row).iterator());
            return immediateFuture(resultSet);
        });

        final ExecutionException failure = assertThrows(ExecutionException.class,
                () -> executor.async().findFirst(String.class, "SELECT id, name FROM t").get());

        assertAll(() -> assertInstanceOf(IllegalArgumentException.class, failure.getCause()),
                () -> assertTrue(failure.getCause().getMessage().contains("Column count must be 1"), failure.getCause().getMessage()),
                () -> assertArrayEquals(new Object[] { 7L, "Ada" }, executor.async().findFirst(Object[].class, "SELECT id, name FROM t").get().get()));
    }

    @Test
    public void queryForSingleValueEmptyReturnsNullable() throws Exception {
        when(mockExecutor.prepareStatement(anyString(), any(Object[].class))).thenReturn(mockStatement);
        final ResultSetFuture futureResult = immediateFuture(mockResultSet);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(futureResult);
        @SuppressWarnings("unchecked")
        final Function<Row, Integer> mapper = row -> 42;
        when(mockExecutor.createRowMapper(eq(Integer.class))).thenReturn(mapper);

        final Nullable<Integer> result = async.queryForSingleValue(Integer.class, "SELECT v FROM t WHERE id = ?", 1).get();

        assertTrue(result.isEmpty());
    }

    @Test
    public void queryForSingleValuePresent() throws Exception {
        final Row row = mock(Row.class);
        when(mockResultSet.iterator()).thenReturn(Arrays.asList(row).iterator());
        when(mockExecutor.prepareStatement(anyString(), any(Object[].class))).thenReturn(mockStatement);
        final ResultSetFuture futureResult = immediateFuture(mockResultSet);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(futureResult);
        when(mockExecutor.readFirstColumn(row, Integer.class)).thenReturn(42);

        final Nullable<Integer> result = async.queryForSingleValue(Integer.class, "SELECT v FROM t WHERE id = ?", 1).get();

        assertTrue(result.isPresent());
        assertEquals(42, result.get().intValue());
    }

    @Test
    public void queryForSingleNonNullEmpty() throws Exception {
        when(mockExecutor.prepareStatement(anyString(), any(Object[].class))).thenReturn(mockStatement);
        final ResultSetFuture futureResult = immediateFuture(mockResultSet);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(futureResult);
        @SuppressWarnings("unchecked")
        final Function<Row, Integer> mapper = row -> 42;
        when(mockExecutor.createRowMapper(eq(Integer.class))).thenReturn(mapper);

        final Optional<Integer> result = async.queryForSingleNonNull(Integer.class, "SELECT v FROM t WHERE id = ?", 1).get();

        assertTrue(result.isEmpty());
    }

    @Test
    public void queryForSingleNonNullPresent() throws Exception {
        final Row row = mock(Row.class);
        when(mockResultSet.iterator()).thenReturn(Arrays.asList(row).iterator());
        when(mockExecutor.prepareStatement(anyString(), any(Object[].class))).thenReturn(mockStatement);
        final ResultSetFuture futureResult = immediateFuture(mockResultSet);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(futureResult);
        when(mockExecutor.readFirstColumn(row, Integer.class)).thenReturn(99);

        final Optional<Integer> result = async.queryForSingleNonNull(Integer.class, "SELECT v FROM t WHERE id = ?", 1).get();

        assertTrue(result.isPresent());
        assertEquals(99, result.get().intValue());
    }

    @Test
    public void queryForSingleNonNullNullValueGetThrowsExecutionExceptionCausedByNPE() throws Exception {
        final Row row = mock(Row.class);
        when(mockResultSet.iterator()).thenReturn(Arrays.asList(row).iterator());
        when(mockExecutor.prepareStatement(anyString(), any(Object[].class))).thenReturn(mockStatement);
        final ResultSetFuture futureResult = immediateFuture(mockResultSet);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(futureResult);
        when(mockExecutor.readFirstColumn(row, Integer.class)).thenReturn(null);

        final ContinuableFuture<Optional<Integer>> future = async.queryForSingleNonNull(Integer.class, "SELECT v FROM t WHERE id = ?", 1);

        final ExecutionException ex = assertThrows(ExecutionException.class, future::get);
        assertInstanceOf(NullPointerException.class, ex.getCause());
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void nullColumnMapsToTargetDefaultAcrossAsyncSingleValueFamily() throws Exception {
        final AsyncCassandraExecutor facade = asyncReturning(null);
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
    public void strictBooleanReadAcrossAsyncQueryForBooleanAndSingleValue() throws Exception {
        final String query = "SELECT v FROM t";

        assertAll(() -> assertEquals(false, asyncReturning(-1).queryForBoolean(query).get().get()),
                () -> assertEquals(true, asyncReturning(" Y ").queryForBoolean(query).get().get()),
                () -> assertEquals(false, asyncReturning("").queryForBoolean(query).get().get()),
                () -> assertEquals(Boolean.FALSE, asyncReturning(-1).queryForSingleValue(Boolean.class, query).get().get()),
                () -> assertEquals(Boolean.TRUE, asyncReturning(" Y ").queryForSingleValue(Boolean.class, query).get().get()),
                () -> assertEquals(Boolean.FALSE, asyncReturning("").queryForSingleValue(Boolean.class, query).get().get()),
                () -> assertFutureFailsWith(IllegalArgumentException.class, asyncReturning(1L).queryForBoolean(query)),
                () -> assertFutureFailsWith(IllegalArgumentException.class, asyncReturning("yes").queryForBoolean(query)),
                () -> assertFutureFailsWith(IllegalArgumentException.class, asyncReturning(1L).queryForSingleValue(Boolean.class, query)),
                () -> assertFutureFailsWith(IllegalArgumentException.class, asyncReturning("yes").queryForSingleValue(Boolean.class, query)));
    }

    @Test
    public void limitInConditionThrowsAtCallSiteWithoutTouchingTheSession() {
        final Session session = newSession();
        final AsyncCassandraExecutor facade = new CassandraExecutor(session).async();
        clearInvocations(session);

        final Condition limited = Criteria.builder().where(Filters.eq("orderId", 7L)).limit(5).build();
        final Class<LimitOrder> c = LimitOrder.class;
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

    // ---- Helpers & fixtures ----

    private static Session newSession() {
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
        return session;
    }

    private static Object[][] stubPrepare(final Session session, final String query, final Object... namesAndTypes) {
        final PreparedStatement preparedStatement = mock(PreparedStatement.class);
        final ColumnDefinitions variables = mock(ColumnDefinitions.class);
        final Object[][] bound = new Object[1][];
        when(session.prepare(query)).thenReturn(preparedStatement);
        when(preparedStatement.getVariables()).thenReturn(variables);
        when(variables.size()).thenReturn(namesAndTypes.length / 2);

        for (int i = 0; i < namesAndTypes.length; i += 2) {
            when(variables.getName(i / 2)).thenReturn((String) namesAndTypes[i]);
            when(variables.getType(i / 2)).thenReturn((DataType) namesAndTypes[i + 1]);
        }

        when(preparedStatement.bind(any(Object[].class))).thenAnswer(invocation -> {
            bound[0] = (Object[]) invocation.getRawArguments()[0];
            return mock(BoundStatement.class);
        });

        return bound;
    }

    private AsyncCassandraExecutor asyncReturning(final Object value) {
        final Session session = newSession();
        final CassandraExecutor executor = new CassandraExecutor(session);
        final PreparedStatement prepared = mock(PreparedStatement.class);
        when(prepared.getVariables()).thenReturn(mock(ColumnDefinitions.class));
        when(prepared.bind(any(Object[].class))).thenReturn(mock(BoundStatement.class));
        when(session.prepare(anyString())).thenReturn(prepared);
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);
        when(columns.size()).thenReturn(1);
        when(columns.getName(0)).thenReturn("v");
        when(session.executeAsync(any(Statement.class))).thenAnswer(inv -> {
            final Row row = mock(Row.class);
            when(row.getColumnDefinitions()).thenReturn(columns);
            when(row.getObject(0)).thenReturn(value);
            final Iterator<Row> rows = List.of(row).iterator();
            final ResultSet resultSet = mock(ResultSet.class);
            when(resultSet.getColumnDefinitions()).thenReturn(columns);
            when(resultSet.one()).thenAnswer(i -> rows.hasNext() ? rows.next() : null);
            when(resultSet.isExhausted()).thenAnswer(i -> !rows.hasNext());
            when(resultSet.getAvailableWithoutFetching()).thenAnswer(i -> rows.hasNext() ? 1 : 0);
            when(resultSet.iterator()).thenReturn(rows);
            return immediateFuture(resultSet);
        });

        return executor.async();
    }

    private static void assertFutureFailsWith(final Class<? extends Throwable> cause, final ContinuableFuture<?> future) {
        final ExecutionException failure = assertThrows(ExecutionException.class, future::get);
        assertInstanceOf(cause, failure.getCause());
    }

    public record KeyRecord(Integer id, String name) {
    }

    @Table("orders_limit_v3")
    public static class LimitOrder {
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
}
