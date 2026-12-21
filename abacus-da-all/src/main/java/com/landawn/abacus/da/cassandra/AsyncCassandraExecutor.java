/*
 * Copyright (C) 2024 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License is
 * distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and limitations under the License.
 */

package com.landawn.abacus.da.cassandra;

import java.util.Map;
import java.util.function.BiFunction;

import com.datastax.oss.driver.api.core.cql.BatchType;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.landawn.abacus.da.cs;
import com.landawn.abacus.util.ContinuableFuture;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.stream.Stream;

/**
 * Asynchronous facade for {@link CassandraExecutor} backed by the DataStax OSS Java driver.
 *
 * <p>This executor exposes the same set of operations as {@link CassandraExecutor} but returns
 * each result wrapped in a {@link ContinuableFuture}, executing statements through the driver's
 * {@code executeAsync} API. Instances are obtained from {@link CassandraExecutor#async()}, and
 * the backing synchronous executor can be retrieved via {@link #sync()}. Finish using the returned futures
 * and streams before closing that executor.</p>
 *
 * <p><b>Naming convention:</b> method names are identical to the synchronous {@link CassandraExecutor}
 * (the abacus "house" CRUD vocabulary: {@code get}/{@code gett}, {@code findFirst}, {@code list},
 * {@code query}, {@code stream}, {@code exists}, {@code count}, {@code insert}/{@code update}/{@code delete});
 * each result is wrapped in a {@code ContinuableFuture}.</p>
 *
 * <p><b>Work on the calling thread:</b> every method that runs CQL text (the {@code String}-query methods and the
 * entity, {@code Condition} and batch methods, which build CQL text) binds a prepared statement on the calling thread,
 * as described in {@link AsyncCassandraExecutorBase}. When the {@link CassandraExecutor}'s prepared-statement cache has
 * no entry for that CQL text (always the first time it is used), the statement is prepared through the session's
 * blocking {@code prepare}: the calling thread waits for that round trip to Cassandra, and on a driver I/O thread (for
 * example inside a callback of a {@code CompletionStage} returned by the session) the call throws
 * {@link IllegalStateException}. The {@link Statement} overloads submit the given statement without preparing it. A
 * {@link ResultSet} consumed past its first page on such a thread throws {@link IllegalStateException} as well (see
 * {@link #execute(String)}), because the next page is fetched with a blocking wait; consume paged results on an
 * application thread.</p>
 *
 * @see CassandraExecutor
 * @see AsyncCassandraExecutorBase
 */
public final class AsyncCassandraExecutor extends AsyncCassandraExecutorBase<Row, ResultSet, Statement<?>, PreparedStatement, BatchType> {

    /**
     * Package-private constructor invoked by {@link CassandraExecutor#async()}; not intended for
     * direct use.
     *
     * @param cassandraExecutor the synchronous executor to delegate to; must not be {@code null}
     * @throws IllegalArgumentException if {@code cassandraExecutor} is {@code null}
     */
    AsyncCassandraExecutor(final CassandraExecutor cassandraExecutor) throws IllegalArgumentException {
        super(cassandraExecutor);
    }

    /**
     * Returns the underlying synchronous {@link CassandraExecutor} that backs this asynchronous facade.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     * CassandraExecutor sync = async.sync();              // returns the backing synchronous executor
     * boolean roundTrips = sync == executor;              // returns true (same instance that created the facade)
     * boolean stable = async.sync() == async.sync();      // returns true (always the same instance)
     *
     * // Edge: blocking-style call when an async result is not desired.
     * List<User> users = async.sync().list(User.class, "SELECT * FROM users LIMIT ?", 10); // synchronous
     *
     * // Edge: the facade and the executor it wraps are different objects.
     * boolean distinct = (Object) async != (Object) sync; // returns true
     * }</pre>
     *
     * @return the wrapped synchronous {@link CassandraExecutor}
     */
    @Override
    public CassandraExecutor sync() {
        return (CassandraExecutor) cassandraExecutor;
    }

    /**
     * Asynchronously executes the given CQL query and returns a future that completes with a
     * {@link Stream} of rows mapped by the supplied row mapper.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: map each row to a domain value using the column definitions and row.
     * BiFunction<ColumnDefinitions, Row, String> nameMapper = (defs, row) -> row.getString("name");
     * ContinuableFuture<Stream<String>> future =
     *     async.stream("SELECT name FROM users WHERE status = ?", nameMapper, "active");
     * List<String> names = future.get().toList();         // blocks, then collects mapped names
     *
     * // Typical: build a record from several columns.
     * ContinuableFuture<Stream<User>> users = async.stream("SELECT id, name FROM users",
     *     (defs, row) -> new User(row.getInt("id"), row.getString("name"))); // future of a Stream<User>
     *
     * // Edge: no matching rows -> the future completes with an empty Stream (mapper never runs).
     * long n = async.stream("SELECT name FROM users WHERE id = ?", nameMapper, -1)
     *               .map(Stream::count).get();             // n == 0
     *
     * // Edge: a mapper that throws makes terminal consumption fail when the Stream is iterated.
     * BiFunction<ColumnDefinitions, Row, String> boom = (defs, row) -> { throw new IllegalStateException(); };
     * async.stream("SELECT name FROM users", boom).get().forEach(x -> {}); // throws IllegalStateException on iteration
     * }</pre>
     *
     * @param <T> the type of objects in the returned stream
     * @param query the CQL query to execute
     * @param rowMapper a function that maps the column definitions and each row to a result object
     * @param parameters the parameter values to bind (positional values, or a single {@code Object[]}, {@code Collection},
     *                   {@code Map}, or JavaBean parameter bundle)
     * @return a future that completes with a Stream of mapped objects; further result pages are fetched (blocking)
     *         while the stream is consumed, so a page-fetch or row-mapping failure is thrown by the stream's terminal operation
     *         rather than reported by the future
     * @throws IllegalArgumentException if {@code query} or {@code rowMapper} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value is
     *         rejected when converted to its column's type (see <i>Number and Blob Conversion</i> in {@link CassandraExecutor})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public <T> ContinuableFuture<Stream<T>> stream(final String query, final BiFunction<ColumnDefinitions, Row, T> rowMapper, final Object... parameters)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(query, cs.query);
        N.checkArgNotNull(rowMapper, cs.rowMapper);

        return execute(query, parameters).map(memoize(resultSet -> Stream.of(resultSet.iterator()).map(sync().createRowMapper(rowMapper))));
    }

    /**
     * Asynchronously executes the given statement and returns a future that completes with a
     * {@link Stream} of rows mapped by the supplied row mapper.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: run a fully-built SimpleStatement and map each row.
     * Statement<?> stmt = SimpleStatement.newInstance("SELECT id, name FROM users WHERE status = ?", "active");
     * BiFunction<ColumnDefinitions, Row, User> mapper = (defs, row) -> new User(row.getInt("id"), row.getString("name"));
     * ContinuableFuture<Stream<User>> future = async.stream(stmt, mapper); // future of a Stream<User>
     * List<User> users = future.get().toList();                            // blocks, then collects mapped users
     *
     * // Typical: apply a per-statement page size, then count rows asynchronously.
     * Statement<?> paged = SimpleStatement.newInstance("SELECT id FROM users").setPageSize(500);
     * ContinuableFuture<Long> total = async.stream(paged, (defs, row) -> row.getInt("id")).map(Stream::count);
     *
     * // Edge: a statement matching no rows -> the future completes with an empty Stream.
     * Statement<?> none = SimpleStatement.newInstance("SELECT id FROM users WHERE id = ?", -1);
     * long n = async.stream(none, (defs, row) -> row.getInt("id")).map(Stream::count).get(); // n == 0
     *
     * // Edge: a null statement is rejected synchronously (before the row mapper is checked);
     * // no future is created.
     * async.stream((Statement<?>) null, mapper);        // throws IllegalArgumentException
     * }</pre>
     *
     * @param <T> the type of objects in the returned stream
     * @param statement the CQL statement to execute
     * @param rowMapper a function that maps the column definitions and each row to a result object
     * @return a future that completes with a Stream of mapped objects; further result pages are fetched (blocking)
     *         while the stream is consumed, so a page-fetch or row-mapping failure is thrown by the stream's terminal operation
     *         rather than reported by the future
     * @throws IllegalArgumentException if {@code statement} or {@code rowMapper} is {@code null}
     * @throws RuntimeException if the driver rejects request submission (for example, the statement names an
     *         unknown execution profile); failures after submission, including execution on a closed session, are
     *         reported by the returned future
     */
    public <T> ContinuableFuture<Stream<T>> stream(final Statement<?> statement, final BiFunction<ColumnDefinitions, Row, T> rowMapper)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(statement, cs.statement);
        N.checkArgNotNull(rowMapper, cs.rowMapper);

        return execute(statement).map(memoize(resultSet -> Stream.of(resultSet.iterator()).map(sync().createRowMapper(rowMapper))));
    }

    /**
     * Asynchronously executes a parameterless CQL query. The driver's
     * {@link com.datastax.oss.driver.api.core.cql.AsyncResultSet AsyncResultSet} is wrapped via
     * {@link ResultSets#wrap(com.datastax.oss.driver.api.core.cql.AsyncResultSet)} so that callers
     * receive a familiar synchronous {@link ResultSet} interface.
     *
     * <p>Consuming the returned {@code ResultSet} can block when another page is needed. If consumption
     * requires another page on a driver thread, it throws {@link IllegalStateException}; consume paged
     * results on an application thread. This failure occurs during result consumption, after the future completes.
     * Likewise, a failure to fetch a later page (for example a read timeout) is thrown as is by the consuming call
     * ({@code iterator().hasNext()}, {@code all()}, ...) instead of being reported by the future.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: fire a parameterless statement and iterate the wrapped ResultSet.
     * ContinuableFuture<ResultSet> future = async.execute("SELECT id, name FROM users");
     * ResultSet rs = future.get();                        // blocks until the statement completes
     * for (Row row : rs) {
     *     System.out.println(row.getInt("id")); // prints the id column of each returned row
     * }
     *
     * // Typical: a DDL/DML statement that returns no rows still completes with a (non-row) ResultSet.
     * async.execute("TRUNCATE users").get();              // blocks until applied
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // malformed query throws directly from async.execute(...) (not from a later get()).
     * async.execute("SELECT FROM");                       // throws the driver parse failure synchronously
     *
     * // Edge: a null query throws IllegalArgumentException synchronously from async.execute(...).
     * async.execute((String) null);                       // throws IllegalArgumentException
     * }</pre>
     *
     * @param query the CQL query to execute
     * @return a future that completes with a synchronous-style {@link ResultSet}
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, or the resolved query contains bind markers
     * @throws RuntimeException if synchronous CQL preparation fails, the session is closed, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    @Override
    public ContinuableFuture<ResultSet> execute(final String query) throws IllegalArgumentException, RuntimeException {
        return execute(sync().prepareStatement(query));
    }

    /**
     * Asynchronously executes a parameterized CQL query (see <i>Parameter Binding</i> in {@link CassandraExecutorBase}). The driver's
     * {@link com.datastax.oss.driver.api.core.cql.AsyncResultSet AsyncResultSet} is wrapped via
     * {@link ResultSets#wrap(com.datastax.oss.driver.api.core.cql.AsyncResultSet)}.
     *
     * <p>Consuming the returned {@code ResultSet} can block when another page is needed. If consumption
     * requires another page on a driver thread, it throws {@link IllegalStateException}; consume paged
     * results on an application thread. This failure occurs during result consumption, after the future completes.
     * Likewise, a failure to fetch a later page (for example a read timeout) is thrown as is by the consuming call
     * ({@code iterator().hasNext()}, {@code all()}, ...) instead of being reported by the future.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: bind one positional parameter and consume the result rows.
     * ContinuableFuture<ResultSet> future =
     *     async.execute("SELECT id, name FROM users WHERE status = ?", "active");
     * ResultSet rs = future.get();                                  // blocks until the query completes
     * rs.forEach(row -> System.out.println(row.getString("name"))); // prints the name column of each row
     *
     * // Typical: bind several positional parameters for an INSERT.
     * async.execute("INSERT INTO users (id, name) VALUES (?, ?)", 1, "Alice").get(); // applied when get() returns
     *
     * // Note: the statement is prepared and bound synchronously; only the read round-trip is
     * // asynchronous. A failure on that round-trip (timeout, no replica available) makes the
     * // future complete exceptionally and get() rethrows it wrapped in an ExecutionException.
     *
     * // Edge: because preparing/binding is synchronous, a null query throws
     * // IllegalArgumentException directly from async.execute(...) (not from a later get()).
     * async.execute((String) null, "active");             // throws IllegalArgumentException
     * }</pre>
     *
     * @param query the CQL query to execute
     * @param parameters the parameter values to bind (positional values, or a single {@code Object[]}, {@code Collection},
     *                   {@code Map}, or JavaBean parameter bundle)
     * @return a future that completes with a synchronous-style {@link ResultSet}
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value is
     *         rejected when converted to its column's type (see <i>Number and Blob Conversion</i> in {@link CassandraExecutor})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    @Override
    public ContinuableFuture<ResultSet> execute(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        return execute(sync().prepareStatement(query, parameters));
    }

    /**
     * Asynchronously executes a CQL query with named parameters. The driver's
     * {@link com.datastax.oss.driver.api.core.cql.AsyncResultSet AsyncResultSet} is wrapped via
     * {@link ResultSets#wrap(com.datastax.oss.driver.api.core.cql.AsyncResultSet)}.
     *
     * <p>Consuming the returned {@code ResultSet} can block when another page is needed. If consumption
     * requires another page on a driver thread, it throws {@link IllegalStateException}; consume paged
     * results on an application thread. This failure occurs during result consumption, after the future completes.
     * Likewise, a failure to fetch a later page (for example a read timeout) is thrown as is by the consuming call
     * ({@code iterator().hasNext()}, {@code all()}, ...) instead of being reported by the future.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: bind named parameters from a Map (CQL uses :name placeholders).
     * Map<String, Object> params = N.asMap("email", "alice@example.com");
     * ContinuableFuture<ResultSet> future =
     *     async.execute("SELECT * FROM users WHERE email = :email", params);
     * ResultSet rs = future.get();                        // blocks until the query completes
     *
     * // Typical: multiple named parameters for an INSERT.
     * Map<String, Object> row = N.asMap("id", 1, "name", "Alice");
     * async.execute("INSERT INTO users (id, name) VALUES (:id, :name)", row).get(); // applied when get() returns
     *
     * // Edge: named parameters are resolved synchronously while binding, so an empty map that
     * // omits a required :name throws IllegalArgumentException directly from async.execute(...)
     * // (not from a later get()).
     * async.execute("SELECT * FROM users WHERE email = :email", new HashMap<String, Object>()); // throws IllegalArgumentException
     * }</pre>
     *
     * @param query the CQL query to execute
     * @param parameters a map of named parameter values keyed by parameter name
     * @return a future that completes with a synchronous-style {@link ResultSet}
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value is
     *         rejected when converted to its column's type (see <i>Number and Blob Conversion</i> in {@link CassandraExecutor})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    @Override
    public ContinuableFuture<ResultSet> execute(final String query, final Map<String, Object> parameters) throws IllegalArgumentException, RuntimeException {
        // Do not pass a null Map into varargs prepareStatement(String, Object...) as new Object[] { null },
        // which would bind CQL NULL to a 1-marker query instead of rejecting missing parameters.
        return execute(parameters == null ? sync().prepareStatement(query) : sync().prepareStatement(query, (Object) parameters));
    }

    /**
     * Asynchronously executes a pre-built {@link Statement}. The driver's
     * {@link com.datastax.oss.driver.api.core.cql.AsyncResultSet AsyncResultSet} is wrapped via
     * {@link ResultSets#wrap(com.datastax.oss.driver.api.core.cql.AsyncResultSet)}.
     *
     * <p>Consuming the returned {@code ResultSet} can block when another page is needed. If consumption
     * requires another page on a driver thread, it throws {@link IllegalStateException}; consume paged
     * results on an application thread. This failure occurs during result consumption, after the future completes.
     * Likewise, a failure to fetch a later page (for example a read timeout) is thrown as is by the consuming call
     * ({@code iterator().hasNext()}, {@code all()}, ...) instead of being reported by the future.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: run a fully-built SimpleStatement and read the wrapped ResultSet.
     * Statement<?> stmt = SimpleStatement.newInstance("SELECT id, name FROM users WHERE status = ?", "active");
     * ContinuableFuture<ResultSet> future = async.execute(stmt);
     * ResultSet rs = future.get();                        // blocks until the statement completes
     *
     * // Typical: apply per-statement options such as page size before executing.
     * Statement<?> paged = SimpleStatement.newInstance("SELECT id FROM users").setPageSize(500);
     * async.execute(paged).get().forEach(row -> System.out.println(row.getInt("id"))); // prints each id, blocking on get()
     *
     * // Edge: a statement matching no rows completes with an empty (but non-null) ResultSet.
     * Statement<?> none = SimpleStatement.newInstance("SELECT id FROM users WHERE id = ?", -1);
     * boolean hasRows = async.execute(none).get().iterator().hasNext(); // returns false
     *
     * // Edge: a null statement is rejected synchronously; no future is created.
     * async.execute((Statement<?>) null);               // throws IllegalArgumentException
     * }</pre>
     *
     * @param statement the CQL statement to execute
     * @return a future that completes with a synchronous-style {@link ResultSet}
     * @throws IllegalArgumentException if {@code statement} is {@code null}
     * @throws RuntimeException if the driver rejects request submission (for example, the statement names an
     *         unknown execution profile); failures after submission, including execution on a closed session, are
     *         reported by the returned future
     */
    @Override
    public ContinuableFuture<ResultSet> execute(final Statement<?> statement) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(statement, cs.statement);

        return ContinuableFuture.wrap(sync().session().executeAsync(statement).toCompletableFuture()).map(memoize(ResultSets::wrap));
    }
}
