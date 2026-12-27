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

import static com.landawn.abacus.da.cassandra.CassandraExecutorBase.getKeyNames;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Date;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import com.landawn.abacus.annotation.Beta;
import com.landawn.abacus.da.cs;
import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.util.ContinuableFuture;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.Throwables;
import com.landawn.abacus.util.u.Nullable;
import com.landawn.abacus.util.u.Optional;
import com.landawn.abacus.util.u.OptionalBoolean;
import com.landawn.abacus.util.u.OptionalByte;
import com.landawn.abacus.util.u.OptionalChar;
import com.landawn.abacus.util.u.OptionalDouble;
import com.landawn.abacus.util.u.OptionalFloat;
import com.landawn.abacus.util.u.OptionalInt;
import com.landawn.abacus.util.u.OptionalLong;
import com.landawn.abacus.util.u.OptionalShort;
import com.landawn.abacus.util.stream.Stream;

/**
 * Abstract base class providing the asynchronous facade for Cassandra executors.
 *
 * <p>Each operation delegates to the backing {@link CassandraExecutorBase} for CQL construction and result
 * mapping. Concrete subclasses submit statements through the driver asynchronously and expose the result as
 * a {@link ContinuableFuture}.</p>
 *
 * <p>CQL building, statement preparation, and parameter binding run synchronously on the calling
 * thread, so their failures are thrown directly from the method call. Result mapping (row to entity,
 * first-row reads, duplicate-row detection) is deferred until the returned future's result is first
 * retrieved and runs on the thread calling {@code get()}; a mapping failure is reported by {@code get()}
 * as an {@code ExecutionException} whose cause is the original exception. The {@code stream} methods are the
 * exception: their rows are mapped (and further pages fetched) while the returned {@link Stream} is consumed, so
 * those failures are thrown by the stream's terminal operation instead. Repeated {@code get()} calls on the same
 * future return the outcome of that first retrieval instead of reading the result again (a failure is reported
 * with the same cause). For a {@code stream} method that is the same {@code Stream}, which can be consumed only
 * once: another terminal operation on it throws {@link IllegalStateException}.</p>
 *
 * <p>{@code get(timeout, unit)} bounds only the wait for the statement's first result page. The result mapping that
 * follows runs inside that call and is not limited by the timeout (for example, a {@code list} or {@code query} result
 * blocks while any further result pages are fetched), and a concurrent {@code get} on the same future waits until that
 * first mapping has finished. A thread interrupted during that wait gets an {@code ExecutionException} caused by an
 * {@link InterruptedException}, with its interrupt status still set; a later {@code get} returns the mapping's outcome.</p>
 *
 * <p>Reads into {@code Boolean}/{@code boolean} targets follow the strict rule described under <i>Boolean Conversion</i>
 * in {@link CassandraExecutorBase}: only an {@code int}/{@code smallint}/{@code tinyint} {@code 1} (true), {@code 0} or
 * {@code -1} (false), and the text {@code 1}/{@code 0}/{@code -1}/{@code y}/{@code Y}/{@code n}/{@code N}/{@code true}/{@code false}
 * (any case, read without leading/trailing padding; empty or whitespace-only text is {@code false}, for a {@code Boolean}
 * target too) convert; any other value, including every {@code bigint}, {@code double} or {@code decimal} value, is a
 * mapping failure with an {@link IllegalArgumentException}, reported as described above (the cause of the
 * {@code ExecutionException} thrown by {@code get()}, or thrown by a {@code stream}'s terminal operation).</p>
 *
 * <p>The {@link Condition}-based {@code get}/{@code gett}, {@code findFirst}, {@code exists}, {@code queryForSingleValue},
 * {@code queryForSingleNonNull} and {@code queryForXxx} methods append their own {@code LIMIT}, as described under
 * <i>Row Limits</i> in {@link CassandraExecutorBase}: a condition that already carries one (a {@code Limit}, or a
 * {@code Criteria} with a limit) fails with {@link IllegalStateException}, thrown at the call site before any future is
 * created. {@code list}, {@code query}, {@code stream} and {@code count} apply the condition's {@code LIMIT} as given (for
 * {@code count} it limits the one result row, not the rows counted).</p>
 *
 * <p>An instance of this class is obtained from the synchronous executor (for example via
 * {@code CassandraExecutor.async()}) and can be converted back to its synchronous counterpart
 * through {@link #sync()}. Finish consuming any streams and futures before closing that executor,
 * which owns the shared driver session.</p>
 *
 * @param <RW> the row type for the Cassandra driver version
 * @param <RS> the result set type for the Cassandra driver version
 * @param <ST> the statement type for the Cassandra driver version
 * @param <PS> the prepared statement type for the Cassandra driver version
 * @param <BT> the batch type for the Cassandra driver version (the 4.x driver's {@code BatchType} interface or the 3.x
 *        driver's {@code BatchStatement.Type} enum)
 *
 * @see CassandraExecutorBase
 * @see AsyncCassandraExecutor
 */
public abstract class AsyncCassandraExecutorBase<RW, RS extends Iterable<RW>, ST, PS, BT> {

    /**
     * The wrapped synchronous executor that performs CQL building, row mapping, and (via the
     * concrete subclass) the actual driver-level statement execution.
     */
    protected final CassandraExecutorBase<RW, RS, ST, PS, BT> cassandraExecutor;

    /**
     * Creates a new asynchronous facade wrapping the given synchronous executor.
     *
     * @param cassandraExecutor the synchronous executor to delegate query building and result
     *                          mapping to; must not be {@code null}
     * @throws IllegalArgumentException if {@code cassandraExecutor} is {@code null}
     */
    protected AsyncCassandraExecutorBase(final CassandraExecutorBase<RW, RS, ST, PS, BT> cassandraExecutor) throws IllegalArgumentException {
        N.checkArgNotNull(cassandraExecutor, cs.cassandraExecutor);

        this.cassandraExecutor = cassandraExecutor;
    }

    /**
     * Returns the underlying synchronous executor that backs this asynchronous facade.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutorBase<?, ?, ?, ?, ?> async = executor.async();
     *
     * // Typical: switch back to blocking calls when an async result is not needed.
     * CassandraExecutorBase<?, ?, ?, ?, ?> sync = async.sync(); // the backing synchronous executor
     *
     * // Typical: sync() is the same instance that created this facade.
     * boolean roundTrips = async.sync() == executor;            // returns true
     *
     * // Edge: sync() always returns the same instance.
     * boolean stable = async.sync() == async.sync();            // returns true
     *
     * // Edge: the facade and the executor it wraps are distinct objects.
     * boolean distinct = (Object) async != (Object) async.sync(); // returns true
     * }</pre>
     *
     * @return the wrapped synchronous {@link CassandraExecutorBase}
     */
    public CassandraExecutorBase<RW, RS, ST, PS, BT> sync() {
        return cassandraExecutor;
    }

    /**
     * Asynchronously retrieves a single entity by its primary key(s), selecting all mapped properties.
     *
     * <p>The {@code ids} are converted to a {@code WHERE} clause based on the primary key
     * definition of {@code targetClass}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: fetch by a single primary key, then block for the result.
     * Optional<User> user = async.get(User.class, 1L).get(); // present if a row with id=1 exists, else empty
     *
     * // Typical: react to completion without blocking the caller.
     * async.get(User.class, 1L).thenRunAsync(opt -> opt.ifPresent(System.out::println)); // prints the entity if present
     *
     * // Edge: no matching row -> the future completes with an empty Optional.
     * boolean none = async.get(User.class, -1L).get().isEmpty(); // returns true
     *
     * // Edge: more than one row matches -> get() throws ExecutionException caused by DuplicateResultException.
     * try {
     *     async.get(User.class, ambiguousKey).get(); // throws ExecutionException (cause: DuplicateResultException)
     * } catch (ExecutionException ex) {
     *     // ex.getCause() is a DuplicateResultException: more than one row matched
     * }
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetClass the entity class to fetch
     * @param ids positional values or one key map as described in {@link CassandraExecutorBase#get(Class, Object...)}
     * @return a future whose payload is an {@link Optional} containing the entity, or empty if no
     *         row matches; if more than one row matches, {@code get()} throws an
     *         {@code ExecutionException} whose cause is a
     *         {@link com.landawn.abacus.exception.DuplicateResultException}
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, if {@code ids} is {@code null} or
     *         empty, if {@code targetClass} is not a bean class, if an id value is {@code null} or an empty character
     *         sequence, if the positional values or map entries do not match the primary key of
     *         {@code targetClass}, or if an id value is rejected when converted to its column's type (see
     *         <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public final <T> ContinuableFuture<Optional<T>> get(final Class<T> targetClass, final Object... ids) throws IllegalArgumentException, RuntimeException {
        return get(targetClass, null, ids);
    }

    /**
     * Asynchronously retrieves a single entity by its primary key(s), selecting only the
     * specified properties.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: project only a couple of columns when fetching by id.
     * Optional<User> user = async.get(User.class, Arrays.asList("id", "name"), 1L).get(); // only id & name populated
     *
     * // Typical: null selectPropNames selects all mapped properties (same as get(class, ids)).
     * Optional<User> full = async.get(User.class, (Collection<String>) null, 1L).get();
     *
     * // Edge: no matching row -> the future completes with an empty Optional.
     * boolean none = async.get(User.class, Arrays.asList("id"), -1L).get().isEmpty(); // returns true
     *
     * // Edge: more than one row matches -> get() throws ExecutionException caused by DuplicateResultException.
     * try {
     *     async.get(User.class, Arrays.asList("id"), ambiguousKey).get(); // throws ExecutionException (cause: DuplicateResultException)
     * } catch (ExecutionException ex) {
     *     // ex.getCause() is a DuplicateResultException: more than one row matched
     * }
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetClass the entity class to fetch
     * @param selectPropNames the property names to include in the SELECT clause, or {@code null} or empty
     *                       to select all mapped properties
     * @param ids positional values or one key map as described in {@link CassandraExecutorBase#get(Class, Object...)}
     * @return a future whose payload is an {@link Optional} containing the entity, or empty if no
     *         row matches; if more than one row matches, {@code get()} throws an {@code ExecutionException} whose cause
     *         is a {@link com.landawn.abacus.exception.DuplicateResultException}
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, if {@code ids} is {@code null} or
     *         empty, if {@code targetClass} is not a bean class, if an id value is {@code null} or an empty character
     *         sequence, if the positional values or map entries do not match the primary key of
     *         {@code targetClass}, or if an id value is rejected when converted to its column's type (see
     *         <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public final <T> ContinuableFuture<Optional<T>> get(final Class<T> targetClass, final Collection<String> selectPropNames, final Object... ids)
            throws IllegalArgumentException, RuntimeException {
        return get(targetClass, selectPropNames, CassandraExecutorBase.idsToCondition(targetClass, ids));
    }

    /**
     * Asynchronously retrieves a single entity matching the supplied condition, selecting all
     * mapped properties.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: fetch the single row matching a condition.
     * Optional<User> user = async.get(User.class, Filters.eq("email", "a@b.com")).get();
     *
     * // Typical: combine the future with a default fallback.
     * User u = async.get(User.class, Filters.eq("id", 1L)).get().orElse(User.GUEST);
     *
     * // Edge: no matching row -> the future completes with an empty Optional.
     * boolean none = async.get(User.class, Filters.eq("id", -1L)).get().isEmpty(); // returns true
     *
     * // Edge: more than one row matches -> get() throws ExecutionException caused by DuplicateResultException.
     * try {
     *     async.get(User.class, Filters.eq("status", "active")).get(); // throws ExecutionException (cause: DuplicateResultException)
     * } catch (ExecutionException ex) {
     *     // ex.getCause() is a DuplicateResultException: more than one row matched
     * }
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetClass the entity class to fetch
     * @param whereClause the WHERE condition identifying at most one row
     * @return a future whose payload is an {@link Optional} containing the entity, or empty if no
     *         row matches; if more than one row matches, {@code get()} throws an {@code ExecutionException} whose cause
     *         is a {@link com.landawn.abacus.exception.DuplicateResultException}
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, the selected properties cannot be mapped,
     *         the supplied condition contains a relation unsupported by CQL, or a condition value is rejected when converted
     *         to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in
     *         {@link CassandraExecutorBase}); thrown at the call site, before any future is created
     */
    public <T> ContinuableFuture<Optional<T>> get(final Class<T> targetClass, final Condition whereClause) throws IllegalArgumentException, RuntimeException {
        return get(targetClass, null, whereClause);
    }

    /**
     * Asynchronously retrieves a single entity matching the supplied condition, selecting only the
     * specified properties.
     *
     * <p>The underlying SELECT is limited to {@code 2} rows so that a duplicate-result error can
     * be raised when more than one row matches.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: project a subset of columns for the single matching row.
     * Optional<User> user = async.get(User.class, Arrays.asList("id", "name"), Filters.eq("email", "a@b.com")).get();
     *
     * // Typical: null selectPropNames selects all mapped properties.
     * Optional<User> full = async.get(User.class, null, Filters.eq("id", 1L)).get();
     *
     * // Edge: no matching row -> the future completes with an empty Optional.
     * boolean none = async.get(User.class, Arrays.asList("id"), Filters.eq("id", -1L)).get().isEmpty(); // returns true
     *
     * // Edge: more than one row matches -> get() throws ExecutionException caused by DuplicateResultException.
     * try {
     *     async.get(User.class, Arrays.asList("id"), Filters.eq("status", "active")).get(); // throws ExecutionException (cause: DuplicateResultException)
     * } catch (ExecutionException ex) {
     *     // ex.getCause() is a DuplicateResultException: more than one row matched
     * }
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetClass the entity class to fetch
     * @param selectPropNames the property names to include in the SELECT clause, or {@code null} or empty
     *                       to select all mapped properties
     * @param whereClause the WHERE condition identifying at most one row
     * @return a future whose payload is an {@link Optional} containing the entity, or empty if no
     *         row matches; if more than one row matches, {@code get()} throws an {@code ExecutionException} whose cause
     *         is a {@link com.landawn.abacus.exception.DuplicateResultException}
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, the selected properties cannot be mapped,
     *         the supplied condition contains a relation unsupported by CQL, or a condition value is rejected when converted
     *         to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in
     *         {@link CassandraExecutorBase}); thrown at the call site, before any future is created
     */
    public <T> ContinuableFuture<Optional<T>> get(final Class<T> targetClass, final Collection<String> selectPropNames, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        final SP cp = cassandraExecutor.prepareQuery(targetClass, selectPropNames, whereClause, 2);

        return execute(cp).map(memoize(resultSet -> Optional.ofNullable(cassandraExecutor.fetchOnlyOne(targetClass, resultSet))));
    }

    /**
     * Asynchronously retrieves a single entity by its primary key(s), returning the entity
     * directly (or {@code null} when no row matches).
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: fetch by primary key; payload is the entity itself (not an Optional).
     * User user = async.gett(User.class, 1L).get(); // the matching entity, or null
     *
     * // Typical: null-check the resolved payload.
     * User maybe = async.gett(User.class, 1L).get();
     * boolean exists = maybe != null; // true when a row with id=1 exists
     *
     * // Edge: no matching row -> the future completes with null.
     * User missing = async.gett(User.class, -1L).get(); // missing == null
     *
     * // Edge: more than one row matches -> get() throws ExecutionException caused by DuplicateResultException.
     * try {
     *     async.gett(User.class, ambiguousKey).get(); // throws ExecutionException (cause: DuplicateResultException)
     * } catch (ExecutionException ex) {
     *     // ex.getCause() is a DuplicateResultException: more than one row matched
     * }
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetClass the entity class to fetch
     * @param ids positional values or one key map as described in {@link CassandraExecutorBase#get(Class, Object...)}
     * @return a future whose payload is the entity instance, or {@code null} if no row matches; if more than one row
     *         matches, {@code get()} throws an {@code ExecutionException} whose cause is a
     *         {@link com.landawn.abacus.exception.DuplicateResultException}
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, if {@code ids} is {@code null} or
     *         empty, if {@code targetClass} is not a bean class, if an id value is {@code null} or an empty character
     *         sequence, if the positional values or map entries do not match the primary key of
     *         {@code targetClass}, or if an id value is rejected when converted to its column's type (see
     *         <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public final <T> ContinuableFuture<T> gett(final Class<T> targetClass, final Object... ids) throws IllegalArgumentException, RuntimeException {
        return gett(targetClass, null, ids);
    }

    /**
     * Asynchronously retrieves a single entity by its primary key(s), selecting only the
     * specified properties; returns the entity directly (or {@code null} when no row matches).
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: fetch only a couple of columns by id.
     * User user = async.gett(User.class, Arrays.asList("id", "name"), 1L).get(); // entity with only id & name, or null
     *
     * // Typical: null selectPropNames selects all mapped properties.
     * User full = async.gett(User.class, (Collection<String>) null, 1L).get();
     *
     * // Edge: no matching row -> the future completes with null.
     * User missing = async.gett(User.class, Arrays.asList("id"), -1L).get(); // missing == null
     *
     * // Edge: more than one row matches -> get() throws ExecutionException caused by DuplicateResultException.
     * try {
     *     async.gett(User.class, Arrays.asList("id"), ambiguousKey).get(); // throws ExecutionException (cause: DuplicateResultException)
     * } catch (ExecutionException ex) {
     *     // ex.getCause() is a DuplicateResultException: more than one row matched
     * }
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetClass the entity class to fetch
     * @param selectPropNames the property names to include in the SELECT clause, or {@code null} or empty
     *                       to select all mapped properties
     * @param ids positional values or one key map as described in {@link CassandraExecutorBase#get(Class, Object...)}
     * @return a future whose payload is the entity instance, or {@code null} if no row matches; if more than one row
     *         matches, {@code get()} throws an {@code ExecutionException} whose cause is a
     *         {@link com.landawn.abacus.exception.DuplicateResultException}
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, if {@code ids} is {@code null} or
     *         empty, if {@code targetClass} is not a bean class, if an id value is {@code null} or an empty character
     *         sequence, if the positional values or map entries do not match the primary key of
     *         {@code targetClass}, or if an id value is rejected when converted to its column's type (see
     *         <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public final <T> ContinuableFuture<T> gett(final Class<T> targetClass, final Collection<String> selectPropNames, final Object... ids)
            throws IllegalArgumentException, RuntimeException {
        return gett(targetClass, selectPropNames, CassandraExecutorBase.idsToCondition(targetClass, ids));
    }

    /**
     * Asynchronously retrieves a single entity matching the supplied condition; returns the
     * entity directly (or {@code null} when no row matches).
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: fetch the single row matching a condition; payload is the entity itself.
     * User user = async.gett(User.class, Filters.eq("email", "a@b.com")).get(); // the entity, or null
     *
     * // Typical: handle the resolved value in a continuation.
     * async.gett(User.class, Filters.eq("id", 1L)).thenRunAsync(u -> { if (u != null) System.out.println(u); });
     *
     * // Edge: no matching row -> the future completes with null.
     * User missing = async.gett(User.class, Filters.eq("id", -1L)).get(); // missing == null
     *
     * // Edge: more than one row matches -> get() throws ExecutionException caused by DuplicateResultException.
     * try {
     *     async.gett(User.class, Filters.eq("status", "active")).get(); // throws ExecutionException (cause: DuplicateResultException)
     * } catch (ExecutionException ex) {
     *     // ex.getCause() is a DuplicateResultException: more than one row matched
     * }
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetClass the entity class to fetch
     * @param whereClause the WHERE condition identifying at most one row
     * @return a future whose payload is the entity instance, or {@code null} if no row matches; if more than one row
     *         matches, {@code get()} throws an {@code ExecutionException} whose cause is a
     *         {@link com.landawn.abacus.exception.DuplicateResultException}
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, the selected properties cannot be mapped,
     *         the supplied condition contains a relation unsupported by CQL, or a condition value is rejected when converted
     *         to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in
     *         {@link CassandraExecutorBase}); thrown at the call site, before any future is created
     */
    public <T> ContinuableFuture<T> gett(final Class<T> targetClass, final Condition whereClause) throws IllegalArgumentException, RuntimeException {
        return gett(targetClass, null, whereClause);
    }

    /**
     * Asynchronously retrieves a single entity matching the supplied condition, selecting only
     * the specified properties; returns the entity directly (or {@code null} when no row matches).
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: fetch a projected entity matching a condition.
     * User user = async.gett(User.class, Arrays.asList("id", "name"), Filters.eq("email", "a@b.com")).get();
     *
     * // Typical: null selectPropNames selects all mapped properties.
     * User full = async.gett(User.class, null, Filters.eq("id", 1L)).get();
     *
     * // Edge: no matching row -> the future completes with null.
     * User missing = async.gett(User.class, Arrays.asList("id"), Filters.eq("id", -1L)).get(); // missing == null
     *
     * // Edge: more than one row matches -> get() throws ExecutionException caused by DuplicateResultException.
     * try {
     *     async.gett(User.class, Arrays.asList("id"), Filters.eq("status", "active")).get(); // throws ExecutionException (cause: DuplicateResultException)
     * } catch (ExecutionException ex) {
     *     // ex.getCause() is a DuplicateResultException: more than one row matched
     * }
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetClass the entity class to fetch
     * @param selectPropNames the property names to include in the SELECT clause, or {@code null} or empty
     *                       to select all mapped properties
     * @param whereClause the WHERE condition identifying at most one row
     * @return a future whose payload is the entity instance, or {@code null} if no row matches; if more than one row
     *         matches, {@code get()} throws an {@code ExecutionException} whose cause is a
     *         {@link com.landawn.abacus.exception.DuplicateResultException}
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, the selected properties cannot be mapped,
     *         the supplied condition contains a relation unsupported by CQL, or a condition value is rejected when converted
     *         to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in
     *         {@link CassandraExecutorBase}); thrown at the call site, before any future is created
     */
    public <T> ContinuableFuture<T> gett(final Class<T> targetClass, final Collection<String> selectPropNames, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        final SP cp = cassandraExecutor.prepareQuery(targetClass, selectPropNames, whereClause, 2);

        return execute(cp).map(memoize(resultSet -> cassandraExecutor.fetchOnlyOne(targetClass, resultSet)));
    }

    /**
     * Asynchronously inserts the given entity using all of its non-{@code null} insertable properties as
     * column values, primary-key properties too, also when a key value is {@code 0}.
     * A bean-typed property that is not annotated with {@code @Column} is a sub-entity and is not written (see
     * <i>Entity-to-CQL mapping</i> in {@link CassandraExecutorBase}).
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Submit the insert, then wait for completion.
     * User u = new User(1L, "Alice");
     * async.insert(u).get(); // returns the driver result set once applied
     *
     * // Typical: chain a follow-up action after the insert completes.
     * async.insert(new User(2L, "Bob")).thenRunAsync(() -> log.info("inserted")); // runs after the INSERT completes
     *
     * // Edge: a null entity is rejected eagerly (synchronously), before any future is returned.
     * assertThrows(IllegalArgumentException.class, () -> async.insert(null)); // throws IllegalArgumentException
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.insert(entityForMissingTable); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param entity the entity instance to insert
     * @return a future whose payload is the driver result set produced by the INSERT
     * @throws IllegalArgumentException if {@code entity} is {@code null}, is not a supported bean, or exposes no
     *         insertable properties, or if a property value is rejected when converted to its column's type (see
     *         <i>Bind Value Conversion</i> in {@link CassandraExecutorBase}) (thrown synchronously at the call site)
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public ContinuableFuture<RS> insert(final Object entity) throws IllegalArgumentException, RuntimeException {
        return execute(cassandraExecutor.prepareInsert(entity));
    }

    /**
     * Asynchronously inserts a new row into the table mapped by {@code targetClass} using the
     * supplied property name / value map.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: insert from a property map without constructing an entity.
     * Map<String, Object> props = new HashMap<>();
     * props.put("id", 1L);
     * props.put("name", "Alice");
     * async.insert(User.class, props).get(); // returns the driver result set once applied
     *
     * // Typical: build the map fluently for a partial-column insert.
     * async.insert(User.class, N.asMap("id", 2L, "name", "Bob")).get(); // returns the driver result set
     *
     * // Edge: an empty map is rejected eagerly (synchronously), before any future is returned.
     * assertThrows(IllegalArgumentException.class, () -> async.insert(User.class, new HashMap<>())); // throws IllegalArgumentException
     *
     * // Edge: a null props map is likewise rejected eagerly.
     * assertThrows(IllegalArgumentException.class, () -> async.insert(User.class, (Map<String, Object>) null)); // throws IllegalArgumentException
     * }</pre>
     *
     * @param targetClass the entity class identifying the target table and column mappings
     * @param props the column-name to column-value map to insert
     * @return a future whose payload is the driver result set produced by the INSERT
     * @throws IllegalArgumentException if {@code targetClass} is {@code null} or is not a bean class, {@code props} is
     *         {@code null} or empty, or a value in {@code props} is rejected when converted to its column's type (see
     *         <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public ContinuableFuture<RS> insert(final Class<?> targetClass, final Map<String, Object> props) throws IllegalArgumentException, RuntimeException {
        return execute(cassandraExecutor.prepareInsert(targetClass, props));
    }

    /**
     * Asynchronously inserts a collection of entities as a single CQL batch.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: batch-insert several entities atomically (LOGGED batch).
     * List<User> users = Arrays.asList(new User(1L, "Alice"), new User(2L, "Bob"));
     * async.batchInsert(users, BatchType.LOGGED).get(); // returns the driver result set
     *
     * // Use an UNLOGGED batch when the writes share a partition.
     * async.batchInsert(users, BatchType.UNLOGGED).get(); // returns the driver result set
     *
     * // Edge: the shipped executors validate the input; an empty list is rejected immediately
     * // (before any future is created) with an IllegalArgumentException.
     * async.batchInsert(Collections.emptyList(), BatchType.LOGGED); // throws IllegalArgumentException
     * }</pre>
     *
     * @param entities the entities to insert
     * @param type the batch type (e.g. {@code LOGGED}, {@code UNLOGGED}, {@code COUNTER}) defined
     *             by the underlying driver; {@code null} is treated as {@code LOGGED} by the shipped executors
     * @return a future whose payload is the driver result set produced by the batch INSERT
     * @throws IllegalArgumentException if {@code entities} is {@code null} or empty or contains a {@code null}
     *         element, or if an entity is not a supported bean or exposes no insertable properties (enforced by
     *         the shipped executors' batch-statement builders), or if a property value is rejected when converted to its
     *         column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     * @throws IllegalStateException if {@code entities} has more than 65,535 elements, the driver's per-batch statement
     *         limit (thrown synchronously by the shipped executors' batch-statement builders, before any future is
     *         created)
     */
    public ContinuableFuture<RS> batchInsert(final Collection<?> entities, final BT type)
            throws IllegalArgumentException, RuntimeException, IllegalStateException {
        return execute(cassandraExecutor.prepareBatchInsertStatement(entities, type));
    }

    /**
     * Asynchronously inserts a collection of property maps as a single CQL batch against the
     * table mapped by {@code targetClass}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: batch-insert several rows from property maps.
     * List<Map<String, Object>> rows = Arrays.asList(
     *     N.asMap("id", 1L, "name", "Alice"),
     *     N.asMap("id", 2L, "name", "Bob"));
     * async.batchInsert(User.class, rows, BatchType.LOGGED).get(); // returns the driver result set
     *
     * // Typical: an UNLOGGED batch for same-partition writes.
     * async.batchInsert(User.class, rows, BatchType.UNLOGGED).get(); // returns the driver result set
     *
     * // Edge: the shipped executors validate the input; an empty list is rejected immediately
     * // (before any future is created) with an IllegalArgumentException.
     * async.batchInsert(User.class, Collections.emptyList(), BatchType.LOGGED); // throws IllegalArgumentException
     * }</pre>
     *
     * @param targetClass the entity class identifying the target table and column mappings
     * @param propsList the list of column-name to column-value maps to insert
     * @param type the batch type (e.g. {@code LOGGED}, {@code UNLOGGED}, {@code COUNTER}); {@code null} is
     *             treated as {@code LOGGED} by the shipped executors
     * @return a future whose payload is the driver result set produced by the batch INSERT
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, or if {@code propsList} is
     *         {@code null} or empty or contains a {@code null} or empty map (enforced by the shipped executors'
     *         batch-statement builders), or if a map value is rejected when converted to its column's type (see
     *         <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     * @throws IllegalStateException if {@code propsList} has more than 65,535 elements, the driver's per-batch
     *         statement limit (thrown synchronously by the shipped executors' batch-statement builders, before any
     *         future is created)
     */
    public ContinuableFuture<RS> batchInsert(final Class<?> targetClass, final Collection<? extends Map<String, Object>> propsList, final BT type)
            throws IllegalArgumentException, RuntimeException, IllegalStateException {
        return execute(cassandraExecutor.prepareBatchInsertStatement(targetClass, propsList, type));
    }

    /**
     * Asynchronously updates the row identified by the entity's primary key, setting every
     * updatable non-key property of the entity. A property marked {@code @ReadOnly} or {@code @NonUpdatable} is left out, and
     * so is a sub-entity (a bean-typed property that is not annotated with {@code @Column}; see <i>Entity-to-CQL mapping</i> in
     * {@link CassandraExecutorBase}). A {@code null} property value is bound as {@code null}, which clears that
     * column (unlike {@link #insert(Object)}, which leaves {@code null} properties out). A {@link Map} entity (an
     * {@code @Entity}-annotated {@code Map} subclass whose class declares the key properties) sets every entry that is
     * not a key.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: persist all non-key fields of a modified entity.
     * User u = async.gett(User.class, 1L).get();
     * u.setName("Alice Updated");
     * async.update(u).get(); // returns the driver result set
     *
     * // Typical: chain a continuation after the update completes.
     * async.update(u).thenRunAsync(() -> log.info("updated")); // runs after the UPDATE completes
     *
     * // Edge: a null entity is rejected eagerly (synchronously), before any future is returned.
     * assertThrows(IllegalArgumentException.class, () -> async.update((Object) null)); // throws IllegalArgumentException
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.update(entityForMissingTable); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param entity the entity whose primary-key fields are used in the WHERE clause and whose
     *               non-key fields supply the new values
     * @return a future whose payload is the driver result set produced by the UPDATE
     * @throws IllegalArgumentException if {@code entity} is {@code null}, if the entity's class is not a bean class,
     *         declares no updatable non-key property (for a {@code Map} entity: it has no non-key entry) or declares no
     *         key, if a key value is missing, or if a property or key value is rejected when converted to its column's type
     *         (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase}) (thrown synchronously at the call site)
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public ContinuableFuture<RS> update(final Object entity) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(entity, cs.entity);

        // An @Entity-annotated Map subclass is also a bean class: its columns are its non-key entries, not its getters (isEmpty()).
        return update(entity, CassandraExecutorBase.defaultUpdatePropNamesOf(entity, cassandraExecutor.namingPolicy));
    }

    /**
     * Asynchronously updates the row identified by the entity's primary key, setting only the
     * named properties. A listed property whose value is {@code null} is bound as {@code null}, which clears that
     * column. For a {@link Map} entity (an {@code @Entity}-annotated {@code Map} subclass) the values are its entries.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: update only selected columns of an entity.
     * User u = async.gett(User.class, 1L).get();
     * u.setName("Alice Updated");
     * async.update(u, Arrays.asList("name")).get(); // returns the driver result set
     *
     * // Typical: update two named fields.
     * async.update(u, Arrays.asList("name", "email")).get(); // returns the driver result set
     *
     * // Edge: an empty propNamesToUpdate is rejected eagerly (synchronously), before any future is returned.
     * User e = new User(1L, "x");
     * assertThrows(IllegalArgumentException.class, () -> async.update(e, Collections.emptyList())); // throws IllegalArgumentException
     *
     * // Edge: a null propNamesToUpdate is likewise rejected eagerly.
     * assertThrows(IllegalArgumentException.class, () -> async.update(e, (Collection<String>) null)); // throws IllegalArgumentException
     * }</pre>
     *
     * @param entity the entity whose primary-key fields are used in the WHERE clause and whose
     *               selected fields supply the new values
     * @param propNamesToUpdate the names of the properties to update; must be non-empty
     * @return a future whose payload is the driver result set produced by the UPDATE
     * @throws IllegalArgumentException if {@code entity} is {@code null}, if {@code propNamesToUpdate}
     *         is {@code null} or empty, if the entity's class is not a bean class, if a primary-key property is
     *         requested for update, if the entity's class declares no key, if a key value is missing, if a name
     *         in {@code propNamesToUpdate} is not a property of the entity's class (for a {@code Map} entity: has no
     *         entry), or if a property or key value is rejected when converted to its column's type (see
     *         <i>Bind Value Conversion</i> in {@link CassandraExecutorBase}) (thrown synchronously at the call site)
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public ContinuableFuture<RS> update(final Object entity, final Collection<String> propNamesToUpdate) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(entity, cs.entity);
        N.checkArgument(N.notEmpty(propNamesToUpdate), "'propNamesToUpdate' can't be null or empty");

        return execute(cassandraExecutor.prepareUpdate(entity, propNamesToUpdate));
    }

    /**
     * Asynchronously updates rows matching {@code whereClause} on the table mapped by
     * {@code targetClass}, setting the supplied column values.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: set column values on the row(s) matching a condition.
     * Map<String, Object> props = N.asMap("name", "Alice Updated");
     * async.update(User.class, props, Filters.eq("id", 1L)).get(); // returns the driver result set
     *
     * // Typical: update multiple columns at once.
     * async.update(User.class, N.asMap("name", "x", "status", "active"), Filters.eq("id", 2L)).get(); // returns the driver result set
     *
     * // Edge: an UPDATE without IF EXISTS creates the row when its primary key is absent.
     * async.update(User.class, props, Filters.eq("id", -1L)).get(); // creates id=-1 with the supplied properties if absent
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.update(User.class, props, Filters.eq("missingCol", 1)); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param targetClass the entity class identifying the target table
     * @param props the column-name to new-value map to apply
     * @param whereClause the WHERE condition selecting rows to update
     * @return a future whose payload is the driver result set produced by the UPDATE
     * @throws IllegalArgumentException if {@code targetClass} is {@code null} or is not a bean class, if {@code props} is
     *         {@code null} or empty or contains a primary-key property, if {@code whereClause} is {@code null} or contains a
     *         relation unsupported by CQL, or if a value in {@code props} or the condition is rejected when converted to its
     *         column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase}) (thrown synchronously at the
     *         call site)
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public ContinuableFuture<RS> update(final Class<?> targetClass, final Map<String, Object> props, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgument(N.notEmpty(props), "'props' can't be null or empty.");

        return execute(cassandraExecutor.prepareUpdate(targetClass, props, whereClause));
    }

    /**
     * Asynchronously executes the supplied parameterized CQL update statement.
     *
     * <p><b>Overload resolution:</b> a call that passes only the query, or the query and a single
     * {@code Collection<String>} of values, compiles to {@link #update(Object)} or {@link #update(Object, Collection)}
     * instead, which treat the query string as an entity and throw {@link IllegalArgumentException} ("Not a bean
     * class") at the call site. Pass the values as separate arguments or as an {@code Object[]}, or use
     * {@link #execute(String)} for a statement without parameters.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: run a parameterized UPDATE and block for completion.
     * async.update("UPDATE users SET name = ? WHERE id = ?", "Alice", 1L).get(); // returns the driver result set
     *
     * // Typical: this overload also runs INSERT/DELETE-style statements.
     * async.update("DELETE FROM users WHERE id = ?", 2L).get();
     *
     * // Edge: an UPDATE without IF EXISTS creates the row when its primary key is absent.
     * async.update("UPDATE users SET name = ? WHERE id = ?", "x", -1L).get(); // creates id=-1 with name="x" if absent
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.update("UPDATE SET", 1L); // throws the driver failure synchronously (no future is created)
     *
     * // Edge: these calls bind to update(Object) / update(Object, Collection) and never reach the driver.
     * async.update("UPDATE users SET name = 'x' WHERE id = 1");                     // throws IllegalArgumentException ("Not a bean class")
     * async.update("UPDATE users SET name = ? WHERE id = ?", Arrays.asList("x", "1")); // throws IllegalArgumentException ("Not a bean class")
     * }</pre>
     *
     * @param query the parameterized CQL UPDATE / INSERT / DELETE statement
     * @param parameters the parameter values to bind
     * @return a future whose payload is the driver result set produced by the statement
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter
     *         value is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public ContinuableFuture<RS> update(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        return execute(query, parameters);
    }

    /**
     * Asynchronously updates a collection of entities as a single CQL batch, using each entity's
     * primary-key fields in the WHERE clause and the properties that {@link #update(Object)} sets as the SET targets; a
     * {@code null} property value is
     * bound as {@code null}, which clears that column. For {@link Map} entities ({@code @Entity}-annotated {@code Map}
     * subclasses) the updated properties are the first entity's non-key entries, and every entity supplies their values
     * from its own entries.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: batch-update all non-key fields of several entities.
     * List<User> users = Arrays.asList(new User(1L, "A2"), new User(2L, "B2"));
     * async.batchUpdate(users, BatchType.LOGGED).get(); // returns the driver result set
     *
     * // Typical: an UNLOGGED batch for same-partition updates.
     * async.batchUpdate(users, BatchType.UNLOGGED).get(); // returns the driver result set
     *
     * // Edge: an empty collection is rejected eagerly (synchronously), before any future is returned.
     * assertThrows(IllegalArgumentException.class, () -> async.batchUpdate(Collections.emptyList(), BatchType.LOGGED)); // throws IllegalArgumentException
     *
     * // Edge: a null first element is also rejected eagerly.
     * assertThrows(IllegalArgumentException.class, () -> async.batchUpdate(Arrays.asList((User) null), BatchType.LOGGED)); // throws IllegalArgumentException
     * }</pre>
     *
     * @param entities the entities to update; must be non-empty and homogeneous
     * @param type the batch type (e.g. {@code LOGGED}, {@code UNLOGGED}, {@code COUNTER}); {@code null} is
     *             treated as {@code LOGGED} by the shipped executors
     * @return a future whose payload is the driver result set produced by the batch UPDATE
     * @throws IllegalArgumentException if {@code entities} is {@code null} or empty or contains a {@code null}
     *         element, if the first entity's class is not a bean class or has no updatable non-key property (for a
     *         {@code Map} entity: no non-key entry), if an entity's class declares no key, if a key value is missing, if a
     *         {@code Map} entity lacks an entry for one of the updated properties, or if a property or key value is rejected
     *         when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase}) (thrown
     *         synchronously at the call site)
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     * @throws IllegalStateException if {@code entities} has more than 65,535 elements, the driver's per-batch statement
     *         limit (thrown synchronously by the shipped executors' batch-statement builders, before any future is
     *         created)
     */
    public ContinuableFuture<RS> batchUpdate(final Collection<?> entities, final BT type)
            throws IllegalArgumentException, RuntimeException, IllegalStateException {
        N.checkArgument(N.notEmpty(entities), "'entities' can't be null or empty.");

        CassandraExecutorBase.checkBatchSize(entities.size());

        final Object firstEntity = N.firstOrNullIfEmpty(entities);
        N.checkArgNotNull(firstEntity, "The first entity in the collection can't be null.");

        // As in update(entity): for a Map entity, the non-key entries of the first one.
        return batchUpdate(entities, CassandraExecutorBase.defaultUpdatePropNamesOf(firstEntity, cassandraExecutor.namingPolicy), type);
    }

    /**
     * Asynchronously updates a collection of entities as a single CQL batch, setting only the
     * named properties. A listed property whose value is {@code null} is bound as {@code null}, which clears that
     * column. A {@link Map} entity ({@code @Entity}-annotated {@code Map} subclass) supplies the values from its entries.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: batch-update only the named column(s) across entities.
     * List<User> users = Arrays.asList(new User(1L, "A2"), new User(2L, "B2"));
     * async.batchUpdate(users, Arrays.asList("name"), BatchType.LOGGED).get(); // returns the driver result set
     *
     * // Typical: update two named columns in one batch.
     * async.batchUpdate(users, Arrays.asList("name", "status"), BatchType.UNLOGGED).get(); // returns the driver result set
     *
     * // Edge: an empty propNamesToUpdate is rejected eagerly (synchronously), before any future is returned.
     * assertThrows(IllegalArgumentException.class, () -> async.batchUpdate(users, Collections.emptyList(), BatchType.LOGGED)); // throws IllegalArgumentException
     *
     * // Edge: a null propNamesToUpdate is likewise rejected eagerly.
     * assertThrows(IllegalArgumentException.class, () -> async.batchUpdate(users, (Collection<String>) null, BatchType.LOGGED)); // throws IllegalArgumentException
     * }</pre>
     *
     * @param entities the entities to update; must be non-empty
     * @param propNamesToUpdate the names of the properties to update; must be non-empty
     * @param type the batch type (e.g. {@code LOGGED}, {@code UNLOGGED}, {@code COUNTER}); {@code null} is
     *             treated as {@code LOGGED} by the shipped executors
     * @return a future whose payload is the driver result set produced by the batch UPDATE
     * @throws IllegalArgumentException if {@code entities} is {@code null} or empty, if
     *         {@code propNamesToUpdate} is {@code null} or empty, or, as enforced by the shipped executors'
     *         batch-statement builders, if {@code entities} contains a {@code null} element, an entity's class is
     *         not a bean class, {@code propNamesToUpdate} contains a primary-key property, an entity's class
     *         declares no key, a key value is missing, a name in {@code propNamesToUpdate} is not a property of
     *         an entity's class (for a {@code Map} entity: has no entry), or a property or key value is rejected when
     *         converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     * @throws IllegalStateException if {@code entities} has more than 65,535 elements, the driver's per-batch statement
     *         limit (thrown synchronously by the shipped executors' batch-statement builders, before any future is
     *         created)
     */
    public ContinuableFuture<RS> batchUpdate(final Collection<?> entities, final Collection<String> propNamesToUpdate, final BT type)
            throws IllegalArgumentException, RuntimeException, IllegalStateException {
        N.checkArgument(N.notEmpty(entities), "'entities' can't be null or empty.");
        N.checkArgument(N.notEmpty(propNamesToUpdate), "'propNamesToUpdate' can't be null or empty");

        return execute(cassandraExecutor.prepareBatchUpdateStatement(entities, propNamesToUpdate, type));
    }

    /**
     * Asynchronously applies a list of property-map updates as a single CQL batch against the
     * table mapped by {@code targetClass}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: batch-apply per-row property maps (each map must carry its key column(s)).
     * List<Map<String, Object>> rows = Arrays.asList(
     *     N.asMap("id", 1L, "name", "A2"),
     *     N.asMap("id", 2L, "name", "B2"));
     * async.batchUpdate(User.class, rows, BatchType.LOGGED).get(); // returns the driver result set
     *
     * // Typical: an UNLOGGED batch for same-partition updates.
     * async.batchUpdate(User.class, rows, BatchType.UNLOGGED).get(); // returns the driver result set
     *
     * // Edge: the shipped executors validate the input; an empty list is rejected immediately
     * // (before any future is created) with an IllegalArgumentException.
     * async.batchUpdate(User.class, Collections.emptyList(), BatchType.LOGGED); // throws IllegalArgumentException
     * }</pre>
     *
     * @param targetClass the entity class identifying the target table
     * @param propsList the list of column-name to new-value maps to apply
     * @param type the batch type (e.g. {@code LOGGED}, {@code UNLOGGED}, {@code COUNTER}); {@code null} is
     *             treated as {@code LOGGED} by the shipped executors
     * @return a future whose payload is the driver result set produced by the batch UPDATE
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, if {@code propsList} is
     *         {@code null} or empty or contains a {@code null} map, if {@code targetClass} declares no key, or if
     *         a map lacks a non-{@code null}, non-empty value for a key property or has no non-key property
     *         (enforced by the shipped executors' batch-statement builders), or if a map value is rejected when converted to
     *         its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     * @throws IllegalStateException if {@code propsList} has more than 65,535 elements, the driver's per-batch
     *         statement limit (thrown synchronously by the shipped executors' batch-statement builders, before any
     *         future is created)
     */
    public ContinuableFuture<RS> batchUpdate(final Class<?> targetClass, final Collection<? extends Map<String, Object>> propsList, final BT type)
            throws IllegalArgumentException, RuntimeException, IllegalStateException {
        return execute(cassandraExecutor.prepareBatchUpdateStatement(targetClass, propsList, type));
    }

    /**
     * Asynchronously executes the same parameterized CQL statement once per row of parameters
     * as a single CQL batch.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: run one CQL statement many times in a batch, one parameter row per invocation.
     * List<Object[]> rows = Arrays.asList(new Object[] { "A2", 1L }, new Object[] { "B2", 2L });
     * async.batchUpdate("UPDATE users SET name = ? WHERE id = ?", rows, BatchType.LOGGED).get(); // returns the driver result set
     *
     * // Typical: an UNLOGGED batch of same-partition statements.
     * async.batchUpdate("UPDATE users SET status = ? WHERE id = ?", rows, BatchType.UNLOGGED).get();
     *
     * // Edge: the shipped executors validate the input; an empty parametersList is rejected
     * // immediately (before any future is created) with an IllegalArgumentException.
     * async.batchUpdate("UPDATE users SET name = ? WHERE id = ?", Collections.emptyList(), BatchType.LOGGED); // throws IllegalArgumentException
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.batchUpdate("UPDATE SET", rows, BatchType.LOGGED); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param query the parameterized CQL statement to batch-execute
     * @param parametersList the parameter rows; each element supplies the bind values for one
     *                       invocation of {@code query}
     * @param type the batch type (e.g. {@code LOGGED}, {@code UNLOGGED}, {@code COUNTER}); {@code null} is
     *             treated as {@code LOGGED} by the shipped executors
     * @return a future whose payload is the driver result set produced by the batch execution
     * @throws IllegalArgumentException if {@code query} is {@code null} or {@code parametersList} is {@code null},
     *         empty, or contains a {@code null} element (enforced by the shipped executors' batch-statement
     *         builders), if the CQL contains malformed or mixed parameter markers, if an element's parameter count
     *         or names do not match the prepared statement, or if a parameter value is rejected when converted to its
     *         column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     * @throws IllegalStateException if {@code parametersList} has more than 65,535 elements, the driver's per-batch
     *         statement limit (thrown synchronously by the shipped executors' batch-statement builders, before any
     *         future is created)
     */
    public ContinuableFuture<RS> batchUpdate(final String query, final Collection<?> parametersList, final BT type)
            throws IllegalArgumentException, RuntimeException, IllegalStateException {
        return execute(cassandraExecutor.prepareBatchUpdateStatement(query, parametersList, type));
    }

    /**
     * Asynchronously deletes the row identified by the entity's primary key.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: delete the row that this entity represents (by its primary key).
     * User u = new User(1L, "Alice");
     * async.delete(u).get(); // returns the driver result set
     *
     * // Typical: delete then chain a continuation.
     * async.delete(new User(2L, "Bob")).thenRunAsync(() -> log.info("deleted")); // runs after the DELETE completes
     *
     * // Edge: a null entity is rejected eagerly (synchronously), before any future is returned.
     * assertThrows(IllegalArgumentException.class, () -> async.delete((Object) null)); // throws IllegalArgumentException
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.delete(entityForMissingTable); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param entity the entity whose primary-key fields identify the row to delete
     * @return a future whose payload is the driver result set produced by the DELETE
     * @throws IllegalArgumentException if {@code entity} is {@code null}, if the entity's class is not a bean
     *         class or declares no key, if a key value is missing, or if a key value is rejected when converted to its
     *         column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase}) (thrown synchronously at the
     *         call site)
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public ContinuableFuture<RS> delete(final Object entity) throws IllegalArgumentException, RuntimeException {
        return delete(entity, null);
    }

    /**
     * Asynchronously deletes the row (or specific columns within it) identified by the entity's
     * primary key.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     * User u = new User(1L, "Alice");
     *
     * // Typical: delete only specific columns of the row (set them to null).
     * async.delete(u, Arrays.asList("name")).get(); // returns the driver result set
     *
     * // Typical: null propNamesToDelete deletes the entire row.
     * async.delete(u, (Collection<String>) null).get(); // returns the driver result set
     *
     * // Edge: a non-null but empty propNamesToDelete is rejected eagerly (synchronously).
     * assertThrows(IllegalArgumentException.class, () -> async.delete(u, Collections.emptyList())); // throws IllegalArgumentException
     *
     * // Edge: a null entity is rejected eagerly (synchronously), before any future is returned.
     * assertThrows(IllegalArgumentException.class, () -> async.delete((Object) null, Arrays.asList("name"))); // throws IllegalArgumentException
     * }</pre>
     *
     * @param entity the entity whose primary-key fields identify the target row
     * @param propNamesToDelete the columns to delete; {@code null} deletes the entire row, a
     *                          non-{@code null} value must be non-empty
     * @return a future whose payload is the driver result set produced by the DELETE
     * @throws IllegalArgumentException if {@code entity} is {@code null}, if {@code propNamesToDelete}
     *         is non-{@code null} but empty, if the entity's class is not a bean class or declares no key, if a
     *         key value is missing, if {@code propNamesToDelete} contains a primary-key property, or if a key value is
     *         rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     *         (thrown synchronously at the call site)
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public ContinuableFuture<RS> delete(final Object entity, final Collection<String> propNamesToDelete) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(entity, cs.entity);
        N.checkArgument(propNamesToDelete == null || N.notEmpty(propNamesToDelete), "'propNamesToDelete' can't be empty (pass null to delete the entire row)");

        return delete(entity.getClass(), propNamesToDelete, CassandraExecutorBase.entityToCondition(entity));
    }

    /**
     * Asynchronously deletes the row(s) identified by the supplied primary key value(s) from the
     * table mapped by {@code targetClass}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: delete by primary key.
     * async.delete(User.class, 1L).get(); // returns the driver result set
     *
     * // Typical: delete then react to completion.
     * async.delete(User.class, 2L).thenRunAsync(() -> log.info("deleted")); // runs after the DELETE completes
     *
     * // Edge: deleting a non-existent key still completes normally.
     * async.delete(User.class, -1L).get(); // returns a result set; nothing removed
     *
     * // Edge: an id count that does not match the entity's key columns is rejected eagerly (synchronously).
     * assertThrows(IllegalArgumentException.class, () -> async.delete(User.class, 1L, 2L)); // throws IllegalArgumentException
     * }</pre>
     *
     * @param targetClass the entity class identifying the target table
     * @param ids positional values or one key map as described in {@link CassandraExecutorBase#get(Class, Object...)}
     * @return a future whose payload is the driver result set produced by the DELETE
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, if {@code ids} is {@code null} or
     *         empty, if {@code targetClass} is not a bean class, if an id value is {@code null} or an empty character
     *         sequence, if the positional values or map entries do not match the primary key of
     *         {@code targetClass}, or if an id value is rejected when converted to its column's type (see
     *         <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public final ContinuableFuture<RS> delete(final Class<?> targetClass, final Object... ids) throws IllegalArgumentException, RuntimeException {
        return delete(targetClass, null, ids);
    }

    /**
     * Asynchronously deletes specific columns from the row(s) identified by the supplied primary
     * key value(s).
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: clear specific column(s) of the row identified by its key.
     * async.delete(User.class, Arrays.asList("name"), 1L).get(); // returns the driver result set
     *
     * // Typical: null propNamesToDelete removes the entire row.
     * async.delete(User.class, (Collection<String>) null, 2L).get(); // returns the driver result set
     *
     * // Edge: a non-null but empty propNamesToDelete is rejected eagerly (synchronously).
     * assertThrows(IllegalArgumentException.class, () -> async.delete(User.class, Collections.emptyList(), 1L)); // throws IllegalArgumentException
     *
     * // Edge: an id count not matching the entity's key columns is also rejected eagerly.
     * assertThrows(IllegalArgumentException.class, () -> async.delete(User.class, Arrays.asList("name"), 1L, 2L)); // throws IllegalArgumentException
     * }</pre>
     *
     * @param targetClass the entity class identifying the target table
     * @param propNamesToDelete the columns to delete; {@code null} deletes the entire row, a
     *                          non-{@code null} value must be non-empty
     * @param ids positional values or one key map as described in {@link CassandraExecutorBase#get(Class, Object...)}
     * @return a future whose payload is the driver result set produced by the DELETE
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, if {@code propNamesToDelete} is
     *         non-{@code null} and empty, if {@code ids} is {@code null} or empty, if {@code targetClass} is not a
     *         bean class, if a key is null or an empty character sequence, if the positional values or map entries
     *         do not match the primary key of {@code targetClass}, if
     *         {@code propNamesToDelete} contains a primary-key property, or if an id value is rejected when converted to its
     *         column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public final ContinuableFuture<RS> delete(final Class<?> targetClass, final Collection<String> propNamesToDelete, final Object... ids)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgument(propNamesToDelete == null || N.notEmpty(propNamesToDelete), "'propNamesToDelete' can't be empty (pass null to delete the entire row)");

        return delete(targetClass, propNamesToDelete, CassandraExecutorBase.idsToCondition(targetClass, ids));
    }

    /**
     * Asynchronously deletes the row(s) matching {@code whereClause} from the table mapped by
     * {@code targetClass}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: delete the row(s) selected by a condition.
     * async.delete(User.class, Filters.eq("id", 1L)).get(); // returns the driver result set
     *
     * // Typical: delete then chain a continuation (a CQL DELETE must restrict the primary key, e.g. IN on the partition key).
     * async.delete(User.class, Filters.in("id", Arrays.asList(1L, 2L))).thenRunAsync(() -> log.info("purged")); // runs after the DELETE completes
     *
     * // Edge: a condition matching no rows still completes normally.
     * async.delete(User.class, Filters.eq("id", -1L)).get(); // returns a result set; nothing removed
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.delete(User.class, Filters.eq("missingCol", 1)); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param targetClass the entity class identifying the target table
     * @param whereClause the WHERE condition selecting rows to delete
     * @return a future whose payload is the driver result set produced by the DELETE
     * @throws IllegalArgumentException if {@code targetClass} is {@code null} or is not a bean class, {@code whereClause} is
     *         {@code null} or contains a relation unsupported by CQL, or a condition value is rejected when converted to its
     *         column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public ContinuableFuture<RS> delete(final Class<?> targetClass, final Condition whereClause) throws IllegalArgumentException, RuntimeException {
        return delete(targetClass, null, whereClause);
    }

    /**
     * Asynchronously deletes specific columns from the row(s) matching {@code whereClause} on the
     * table mapped by {@code targetClass}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: clear specific column(s) of the row(s) matching a condition.
     * async.delete(User.class, Arrays.asList("name"), Filters.eq("id", 1L)).get(); // returns the driver result set
     *
     * // Typical: null propNamesToDelete removes the whole matching row(s); the WHERE clause must restrict the primary key.
     * async.delete(User.class, null, Filters.in("id", Arrays.asList(1L, 2L))).get(); // returns the driver result set
     *
     * // Edge: a non-null but empty propNamesToDelete is rejected eagerly (synchronously).
     * assertThrows(IllegalArgumentException.class,
     *     () -> async.delete(User.class, Collections.emptyList(), Filters.eq("id", 1L))); // throws IllegalArgumentException
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.delete(User.class, Arrays.asList("name"), Filters.eq("missingCol", 1)); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param targetClass the entity class identifying the target table
     * @param propNamesToDelete the columns to delete; {@code null} deletes the entire row, a
     *                          non-{@code null} value must be non-empty
     * @param whereClause the WHERE condition selecting rows to delete
     * @return a future whose payload is the driver result set produced by the DELETE
     * @throws IllegalArgumentException if {@code targetClass} is {@code null} or is not a bean class, if
     *         {@code propNamesToDelete} is non-{@code null} but empty or contains a primary-key property, if
     *         {@code whereClause} is {@code null} or contains a relation unsupported by CQL, or if a condition value is
     *         rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public ContinuableFuture<RS> delete(final Class<?> targetClass, final Collection<String> propNamesToDelete, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgument(propNamesToDelete == null || N.notEmpty(propNamesToDelete), "'propNamesToDelete' can't be empty (pass null to delete the entire row)");

        return execute(cassandraExecutor.prepareDelete(targetClass, propNamesToDelete, whereClause));
    }

    /**
     * Asynchronously deletes all of the supplied entities in a single DELETE whose WHERE clause
     * matches every entity's primary key.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: delete several entities (by their keys) in one DELETE.
     * List<User> users = Arrays.asList(new User(1L, "A"), new User(2L, "B"));
     * async.batchDelete(users).get(); // returns the driver result set
     *
     * // Typical: delete then react to completion.
     * async.batchDelete(users).thenRunAsync(() -> log.info("batch deleted")); // runs after the DELETE completes
     *
     * // Edge: an empty collection is rejected eagerly (synchronously), before any future is returned.
     * assertThrows(IllegalArgumentException.class, () -> async.batchDelete(Collections.emptyList())); // throws IllegalArgumentException
     *
     * // Edge: a null first element is also rejected eagerly.
     * assertThrows(IllegalArgumentException.class, () -> async.batchDelete(Arrays.asList((User) null))); // throws IllegalArgumentException
     * }</pre>
     *
     * @param entities the entities to delete; must be non-empty and homogeneous
     * @return a future whose payload is the driver result set produced by the DELETE
     * @throws IllegalArgumentException if {@code entities} is {@code null} or empty, if any element is
     *         {@code null} or is not an instance of the first entity's class, if the entity's class is not a
     *         bean class or has no single-column key, if a key value is missing, or if a key value is rejected when
     *         converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase}) (thrown
     *         synchronously at the call site)
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public ContinuableFuture<RS> batchDelete(final Collection<?> entities) throws IllegalArgumentException, RuntimeException {
        return batchDelete(entities, null);
    }

    /**
     * Asynchronously deletes specific columns from all of the supplied entities in a single
     * DELETE whose WHERE clause matches every entity's primary key.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     * List<User> users = Arrays.asList(new User(1L, "A"), new User(2L, "B"));
     *
     * // Typical: clear specific column(s) of several rows in one DELETE.
     * async.batchDelete(users, Arrays.asList("name")).get(); // returns the driver result set
     *
     * // Typical: null propNamesToDelete removes the whole rows.
     * async.batchDelete(users, (Collection<String>) null).get(); // returns the driver result set
     *
     * // Edge: an empty entities collection is rejected eagerly (synchronously).
     * assertThrows(IllegalArgumentException.class, () -> async.batchDelete(Collections.emptyList(), Arrays.asList("name"))); // throws IllegalArgumentException
     *
     * // Edge: a non-null but empty propNamesToDelete is also rejected eagerly.
     * assertThrows(IllegalArgumentException.class, () -> async.batchDelete(users, Collections.emptyList())); // throws IllegalArgumentException
     * }</pre>
     *
     * @param entities the entities to delete from; must be non-empty and homogeneous
     * @param propNamesToDelete the columns to delete; {@code null} deletes the entire row, a
     *                          non-{@code null} value must be non-empty
     * @return a future whose payload is the driver result set produced by the DELETE
     * @throws IllegalArgumentException if {@code entities} is {@code null} or empty, if
     *         {@code propNamesToDelete} is non-{@code null} but empty, if any element of {@code entities} is
     *         {@code null} or is not an instance of the first entity's class, if the entity's class is not a bean
     *         class or has no single-column key, if a key value is missing, if {@code propNamesToDelete}
     *         contains a primary-key property, or if a key value is rejected when converted to its column's type (see
     *         <i>Bind Value Conversion</i> in {@link CassandraExecutorBase}) (thrown synchronously at the call site)
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public ContinuableFuture<RS> batchDelete(final Collection<?> entities, final Collection<String> propNamesToDelete)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgument(N.notEmpty(entities), "'entities' can't be null or empty.");
        final Object firstEntity = N.firstOrNullIfEmpty(entities);
        N.checkArgNotNull(firstEntity, "The first entity in the collection can't be null.");
        N.checkArgument(propNamesToDelete == null || N.notEmpty(propNamesToDelete), "'propNamesToDelete' can't be empty (pass null to delete the entire row)");

        final Class<?> entityClass = firstEntity.getClass();
        final Condition cond = CassandraExecutorBase.entityToCondition(entityClass, entities);

        return delete(entityClass, propNamesToDelete, cond);
    }

    /**
     * Asynchronously checks whether any row matches the supplied primary key value(s).
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: existence check by primary key.
     * boolean present = async.exists(User.class, 1L).get(); // true if a row with id=1 exists
     *
     * // Typical: branch on the resolved boolean in a continuation.
     * async.exists(User.class, 1L).thenRunAsync(found -> { if (found) log.info("present"); });
     *
     * // Edge: a non-existent key resolves to false.
     * boolean none = async.exists(User.class, -1L).get(); // returns false
     *
     * // Edge: an id count not matching the entity's key columns is rejected eagerly (synchronously).
     * assertThrows(IllegalArgumentException.class, () -> async.exists(User.class, 1L, 2L)); // throws IllegalArgumentException
     * }</pre>
     *
     * @param targetClass the entity class identifying the target table
     * @param ids positional values or one key map as described in {@link CassandraExecutorBase#get(Class, Object...)}
     * @return a future whose payload is {@code true} if at least one matching row exists,
     *         {@code false} otherwise
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, if {@code ids} is {@code null} or
     *         empty, if {@code targetClass} is not a bean class, if an id value is {@code null} or an empty character
     *         sequence, if the positional values or map entries do not match the primary key of
     *         {@code targetClass}, or if an id value is rejected when converted to its column's type (see
     *         <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public final ContinuableFuture<Boolean> exists(final Class<?> targetClass, final Object... ids) throws IllegalArgumentException, RuntimeException {
        return exists(targetClass, CassandraExecutorBase.idsToCondition(targetClass, ids));
    }

    /**
     * Asynchronously checks whether any row matches {@code whereClause} on the table mapped by
     * {@code targetClass}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: existence check by an arbitrary condition.
     * boolean present = async.exists(User.class, Filters.eq("email", "a@b.com")).get(); // true if any such row exists
     *
     * // Typical: use the result to decide whether to insert.
     * if (!async.exists(User.class, Filters.eq("id", 1L)).get()) { async.insert(new User(1L, "Alice")).get(); }
     *
     * // Edge: a condition matching no rows resolves to false.
     * boolean none = async.exists(User.class, Filters.eq("id", -1L)).get(); // returns false
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.exists(User.class, Filters.eq("missingCol", 1)); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param targetClass the entity class identifying the target table
     * @param whereClause the WHERE condition to evaluate; pass {@code null} to check whether the table has at least one row
     * @return a future whose payload is {@code true} if at least one matching row exists,
     *         {@code false} otherwise
     * @throws IllegalArgumentException if {@code targetClass} is {@code null} or not a bean class, the supplied
     *         condition contains a relation unsupported by CQL, or a condition value is rejected when converted to its
     *         column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in
     *         {@link CassandraExecutorBase}); thrown at the call site, before any future is created
     */
    public ContinuableFuture<Boolean> exists(final Class<?> targetClass, final Condition whereClause) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        final SP cp = cassandraExecutor.prepareQuery(targetClass, getKeyNames(targetClass), whereClause, 1);

        return CassandraExecutorBase.withPositionalSpParameters(() -> exists(cp.query(), cp.parameters().toArray()));
    }

    /**
     * Asynchronously executes the supplied CQL query and returns whether it produced any row.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: run an explicit existence query (a SELECT limited to 1 is most efficient).
     * boolean present = async.exists("SELECT id FROM users WHERE id = ? LIMIT 1", 1L).get(); // true if a row exists
     *
     * // Typical: existence by a non-key column.
     * boolean anyActive = async.exists("SELECT id FROM users WHERE status = ? LIMIT 1", "active").get();
     *
     * // Edge: a query returning no rows resolves to false.
     * boolean none = async.exists("SELECT id FROM users WHERE id = ? LIMIT 1", -1L).get(); // returns false
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.exists("SELECT FROM"); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param query the CQL query (typically a SELECT limited to 1)
     * @param parameters the parameter values to bind
     * @return a future whose payload is {@code true} if the query returned at least one row,
     *         {@code false} otherwise
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter
     *         value is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public final ContinuableFuture<Boolean> exists(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        return execute(query, parameters).map(memoize(CassandraExecutorBase.exists_mapper));
    }

    /**
     * Asynchronously counts the rows matching {@code whereClause} on the table mapped by
     * {@code targetClass}, by issuing a {@code SELECT COUNT(*)} against the table.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: count rows matching a condition.
     * long active = async.count(User.class, Filters.eq("status", "active")).get(); // number of active users
     *
     * // Typical: count then branch in a continuation.
     * async.count(User.class, Filters.eq("status", "active")).thenRunAsync(n -> log.info("active=" + n));
     *
     * // Edge: a condition matching no rows yields 0.
     * long none = async.count(User.class, Filters.eq("id", -1L)).get(); // returns 0
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.count(User.class, Filters.eq("missingCol", 1)); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param targetClass the entity class identifying the target table
     * @param whereClause the WHERE condition to evaluate; pass {@code null} to count all rows in the table
     * @return a future whose payload is the number of matching rows
     * @throws IllegalArgumentException if {@code targetClass} is {@code null} or is not a bean class, the supplied condition
     *         contains a relation unsupported by CQL, or a condition value is rejected when converted to its column's type (see
     *         <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public ContinuableFuture<Long> count(final Class<?> targetClass, final Condition whereClause) throws IllegalArgumentException, RuntimeException {
        final SP cp = cassandraExecutor.prepareQuery(targetClass, CassandraExecutorBase.COUNT_SELECT_PROP_NAMES, whereClause, 0);

        return CassandraExecutorBase.withPositionalSpParameters(() -> queryForSingleValue(Long.class, cp.query(), cp.parameters().toArray()))
                .map(CassandraExecutorBase.long_secondMapper);
    }

    /**
     * Asynchronously executes a CQL query and takes the first column of its first row, converted to
     * {@code Long}, as a count.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: run an explicit COUNT(*) query (deprecated; prefer queryForLong).
     * long active = async.count("SELECT COUNT(*) FROM users WHERE status = ?", "active").get(); // count of active users
     *
     * // Typical: preferred replacement.
     * long activePreferred = async.queryForLong("SELECT COUNT(*) FROM users WHERE status = ?", "active").get().orElse(0L);
     *
     * // Edge: a query producing no row (or a null value) yields 0.
     * long none = async.count("SELECT COUNT(*) FROM users WHERE id = ?", -1L).get(); // returns the count, 0 if none
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.count("SELECT COUNT FROM"); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param query the CQL query to execute (typically a {@code SELECT COUNT(*) ...})
     * @param parameters the parameter values to bind
     * @return a future whose payload is the count of matching rows, or {@code 0} if the query
     *         returned no row or a {@code null} value
     * @deprecated prefer {@link #queryForLong(String, Object...)} with a {@code COUNT(*)} query, applying
     *             {@code orElse(0L)} to its {@code OptionalLong} payload for the same behavior. Slated for
     *             removal in a future release.
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter
     *         value is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    @Deprecated
    public final ContinuableFuture<Long> count(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(Long.class, query, parameters).map(CassandraExecutorBase.long_secondMapper);
    }

    /**
     * Asynchronously retrieves all entities matching {@code whereClause}, selecting all mapped
     * properties.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: list all matching entities, then block for the result.
     * List<User> users = async.list(User.class, Filters.eq("status", "active")).get();
     *
     * // Typical: derive a value off the future without blocking the caller.
     * ContinuableFuture<Integer> total = async.list(User.class, Filters.eq("status", "active")).map(List::size);
     *
     * // Edge: no matching rows -> the future completes with an empty list.
     * boolean empty = async.list(User.class, Filters.eq("id", -1L)).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.list(User.class, Filters.eq("missingCol", 1)); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetClass the entity class to map result rows to
     * @param whereClause the WHERE condition selecting rows (may be {@code null} to select every row)
     * @return a future whose payload is a {@link List} of mapped entities (empty if no row matches)
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, the selected properties cannot be mapped,
     *         the supplied condition contains a relation unsupported by CQL, or a condition value is rejected when converted
     *         to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public <T> ContinuableFuture<List<T>> list(final Class<T> targetClass, final Condition whereClause) throws IllegalArgumentException, RuntimeException {
        return list(targetClass, null, whereClause);
    }

    /**
     * Asynchronously retrieves all entities matching {@code whereClause}, selecting only the
     * specified properties.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: list with a column projection.
     * List<User> users = async.list(User.class, Arrays.asList("id", "name"), Filters.eq("status", "active")).get();
     *
     * // Typical: null selectPropNames selects all mapped properties.
     * List<User> full = async.list(User.class, null, Filters.eq("status", "active")).get();
     *
     * // Edge: no matching rows -> the future completes with an empty list.
     * boolean empty = async.list(User.class, Arrays.asList("id"), Filters.eq("id", -1L)).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.list(User.class, Arrays.asList("id"), Filters.eq("missingCol", 1)); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetClass the entity class to map result rows to
     * @param selectPropNames the property names to include in the SELECT clause, or {@code null} or empty
     *                       to select all mapped properties
     * @param whereClause the WHERE condition selecting rows (may be {@code null} to select every row)
     * @return a future whose payload is a {@link List} of mapped entities (empty if no row matches)
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, the selected properties cannot be mapped,
     *         the supplied condition contains a relation unsupported by CQL, or a condition value is rejected when converted
     *         to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public <T> ContinuableFuture<List<T>> list(final Class<T> targetClass, final Collection<String> selectPropNames, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        final SP cp = cassandraExecutor.prepareQuery(targetClass, selectPropNames, whereClause);

        return CassandraExecutorBase.withPositionalSpParameters(() -> list(targetClass, cp.query(), cp.parameters().toArray()));
    }

    /**
     * Asynchronously executes the supplied CQL query and returns each row as a {@code Map<String, Object>}
     * keyed by column name in projection order.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: run a raw SELECT and read each row as a Map.
     * List<Map<String, Object>> rows = async.list("SELECT id, name FROM users WHERE status = ?", "active").get();
     * rows.forEach(row -> System.out.println(row.get("name"))); // prints each row's name
     *
     * // Typical: count the rows via the future.
     * ContinuableFuture<Integer> n = async.list("SELECT id FROM users").map(List::size);
     *
     * // Edge: no matching rows -> the future completes with an empty list.
     * boolean empty = async.list("SELECT id FROM users WHERE id = ?", -1L).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.list("SELECT FROM"); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param query the parameterized CQL SELECT statement
     * @param parameters the parameter values to bind
     * @return a future whose payload is a {@link List} of result rows, each row as a
     *         {@code Map<String, Object>}
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter
     *         value is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public final ContinuableFuture<List<Map<String, Object>>> list(final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException {
        return list(CassandraExecutorBase.propertyMapType(), query, parameters);
    }

    /**
     * Asynchronously executes the supplied CQL query and maps each row to an instance of
     * {@code targetClass}.
     *
     * <p>For a single-value target, a {@code NULL} column maps to the default value of {@code targetClass}: the
     * primitive default for a primitive class token (for example, {@code 0} for {@code int.class}), an empty value for
     * {@code Optional}, {@code Nullable}, {@code OptionalInt} and similar types, and {@code null} for wrappers and other
     * reference types; use {@code Integer.class} to distinguish NULL from a stored zero.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: run a raw SELECT and map rows to entities.
     * List<User> users = async.list(User.class, "SELECT * FROM users WHERE status = ?", "active").get();
     *
     * // Typical: map rows to a simple value type (single-column query).
     * List<String> names = async.list(String.class, "SELECT name FROM users").get();
     *
     * // Edge: no matching rows -> the future completes with an empty list.
     * boolean empty = async.list(User.class, "SELECT * FROM users WHERE id = ?", -1L).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.list(User.class, "SELECT FROM"); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param <T> the row type
     * @param targetClass an entity class with getter/setter methods matching column names, {@code Map.class},
     *        a collection, an object array class, the raw driver {@code Row} type, or a single-value type
     *        (must not be {@code null})
     * @param query the parameterized CQL SELECT statement
     * @param parameters the parameter values to bind
     * @return a future whose payload is a mutable {@link List} of mapped rows (empty if no row matches); if {@code targetClass}
     *         is a single-value type but the result does not have exactly one column (checked even when no row matches),
     *         {@code get()} throws an {@code ExecutionException} whose cause is an {@link IllegalArgumentException}
     * @throws IllegalArgumentException if {@code targetClass} or {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter
     *         value is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public final <T> ContinuableFuture<List<T>> list(final Class<T> targetClass, final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return execute(query, parameters).map(memoize(resultSet -> {
            final List<T> result = cassandraExecutor.toList(targetClass, resultSet);

            // For Row.class the result is the driver's ResultSet.all(), which driver 3 returns as an immutable list when there is no row.
            return result.isEmpty() ? new ArrayList<>() : result;
        }));
    }

    /**
     * Asynchronously executes a query and returns the result as a {@link Dataset}, selecting all
     * mapped properties of {@code targetClass}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: load matching rows into a Dataset for column-oriented access.
     * Dataset ds = async.query(User.class, Filters.eq("status", "active")).get();
     * int rows = ds.size();
     *
     * // Typical: derive the row count off the future without blocking.
     * ContinuableFuture<Integer> count = async.query(User.class, Filters.eq("status", "active")).map(Dataset::size);
     *
     * // Edge: no matching rows -> the future completes with an empty Dataset.
     * boolean empty = async.query(User.class, Filters.eq("id", -1L)).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.query(User.class, Filters.eq("missingCol", 1)); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param targetClass the entity class identifying the target table and column mappings
     * @param whereClause the WHERE condition selecting rows (may be {@code null} to select every row)
     * @return a future whose payload is a {@link Dataset} containing the result rows
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, the selected properties cannot be mapped,
     *         the supplied condition contains a relation unsupported by CQL, or a condition value is rejected when converted
     *         to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public ContinuableFuture<Dataset> query(final Class<?> targetClass, final Condition whereClause) throws IllegalArgumentException, RuntimeException {
        return query(targetClass, null, whereClause);
    }

    /**
     * Asynchronously executes a query and returns the result as a {@link Dataset}, selecting only
     * the specified properties.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: project specific columns into a Dataset.
     * Dataset ds = async.query(User.class, Arrays.asList("id", "name"), Filters.eq("status", "active")).get();
     *
     * // Typical: null selectPropNames selects all mapped properties.
     * Dataset full = async.query(User.class, null, Filters.eq("status", "active")).get();
     *
     * // Edge: no matching rows -> the future completes with an empty Dataset.
     * boolean empty = async.query(User.class, Arrays.asList("id"), Filters.eq("id", -1L)).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.query(User.class, Arrays.asList("id"), Filters.eq("missingCol", 1)); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param targetClass the entity class identifying the target table and column mappings
     * @param selectPropNames the property names to include in the SELECT clause, or {@code null} or empty
     *                       to select all mapped properties
     * @param whereClause the WHERE condition selecting rows (may be {@code null} to select every row)
     * @return a future whose payload is a {@link Dataset} containing the result rows
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, the selected properties cannot be mapped,
     *         the supplied condition contains a relation unsupported by CQL, or a condition value is rejected when converted
     *         to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public ContinuableFuture<Dataset> query(final Class<?> targetClass, final Collection<String> selectPropNames, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        final SP cp = cassandraExecutor.prepareQuery(targetClass, selectPropNames, whereClause);

        return CassandraExecutorBase.withPositionalSpParameters(() -> query(targetClass, cp.query(), cp.parameters().toArray()));
    }

    /**
     * Asynchronously executes the supplied CQL query and returns the result as a {@link Dataset}.
     *
     * <p>Columns retain the raw driver values rather than applying bean property conversions.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: run a raw SELECT and load the result into a Dataset.
     * Dataset ds = async.query("SELECT id, name FROM users WHERE status = ?", "active").get();
     *
     * // Typical: derive the row count off the future.
     * ContinuableFuture<Integer> rows = async.query("SELECT id FROM users").map(Dataset::size);
     *
     * // Edge: no matching rows -> the future completes with an empty Dataset.
     * boolean empty = async.query("SELECT id FROM users WHERE id = ?", -1L).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.query("SELECT FROM"); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param query the parameterized CQL SELECT statement
     * @param parameters the parameter values to bind
     * @return a future whose payload is a {@link Dataset} containing the result rows
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter
     *         value is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public final ContinuableFuture<Dataset> query(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        return query(Map.class, query, parameters);
    }

    /**
     * Asynchronously executes the supplied CQL query and returns the result as a {@link Dataset}
     * whose columns are resolved via the property mapping of {@code targetClass}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: run a raw SELECT, interpreting columns via the entity's property mapping.
     * Dataset ds = async.query(User.class, "SELECT id, name FROM users WHERE status = ?", "active").get();
     *
     * // Typical: chain a transformation on the future.
     * ContinuableFuture<Integer> rows = async.query(User.class, "SELECT id FROM users").map(Dataset::size);
     *
     * // Edge: no matching rows -> the future completes with an empty Dataset.
     * boolean empty = async.query(User.class, "SELECT * FROM users WHERE id = ?", -1L).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.query(User.class, "SELECT FROM"); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param targetClass the class whose property mapping is used to interpret result columns; {@code null} (or a
     *                    {@code Map}/non-bean type) keeps the raw driver column values
     * @param query the parameterized CQL SELECT statement
     * @param parameters the parameter values to bind
     * @return a future whose payload is a {@link Dataset} containing the result rows
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter
     *         value is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public final ContinuableFuture<Dataset> query(final Class<?> targetClass, final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException {
        return execute(query, parameters).map(memoize(resultSet -> cassandraExecutor.extractData(targetClass, resultSet)));
    }

    /**
     * Asynchronously executes a query and returns a lazy {@link Stream} of mapped entities,
     * selecting all mapped properties of {@code targetClass}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: stream matching entities, then collect to a list.
     * List<User> users = async.stream(User.class, Filters.eq("status", "active")).get().toList();
     *
     * // Typical: take only the first matching entity from the lazy stream.
     * Optional<User> first = async.stream(User.class, Filters.eq("status", "active")).get().first();
     *
     * // Edge: no matching rows -> the streamed result is empty.
     * boolean empty = async.stream(User.class, Filters.eq("id", -1L)).get().toList().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.stream(User.class, Filters.eq("missingCol", 1)); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetClass the entity class to map result rows to
     * @param whereClause the WHERE condition selecting rows (may be {@code null} to stream every row)
     * @return a future whose payload is a {@link Stream} of mapped entities, backed by the
     *         underlying result-set iterator; further result pages are fetched (blocking) while the stream is
     *         consumed, so a page-fetch or row-mapping failure is thrown by the stream's terminal operation rather than reported
     *         by the future
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, the selected properties cannot be mapped,
     *         the supplied condition contains a relation unsupported by CQL, or a condition value is rejected when converted
     *         to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public <T> ContinuableFuture<Stream<T>> stream(final Class<T> targetClass, final Condition whereClause) throws IllegalArgumentException, RuntimeException {
        return stream(targetClass, null, whereClause);
    }

    /**
     * Asynchronously executes a query and returns a lazy {@link Stream} of mapped entities,
     * selecting only the specified properties.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: stream with a column projection, then collect.
     * List<User> users = async.stream(User.class, Arrays.asList("id", "name"), Filters.eq("status", "active")).get().toList();
     *
     * // Typical: null selectPropNames selects all mapped properties.
     * Optional<User> first = async.stream(User.class, null, Filters.eq("status", "active")).get().first();
     *
     * // Edge: no matching rows -> the streamed result is empty.
     * boolean empty = async.stream(User.class, Arrays.asList("id"), Filters.eq("id", -1L)).get().toList().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.stream(User.class, Arrays.asList("id"), Filters.eq("missingCol", 1)); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetClass the entity class to map result rows to
     * @param selectPropNames the property names to include in the SELECT clause, or {@code null} or empty
     *                       to select all mapped properties
     * @param whereClause the WHERE condition selecting rows (may be {@code null} to stream every row)
     * @return a future whose payload is a {@link Stream} of mapped entities; further result pages are fetched
     *         (blocking) while the stream is consumed, so a page-fetch or row-mapping failure is thrown by the stream's terminal
     *         operation rather than reported by the future
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, the selected properties cannot be mapped,
     *         the supplied condition contains a relation unsupported by CQL, or a condition value is rejected when converted
     *         to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public <T> ContinuableFuture<Stream<T>> stream(final Class<T> targetClass, final Collection<String> selectPropNames, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        final SP cp = cassandraExecutor.prepareQuery(targetClass, selectPropNames, whereClause);

        return CassandraExecutorBase.withPositionalSpParameters(() -> stream(targetClass, cp.query(), cp.parameters().toArray()));
    }

    /**
     * Asynchronously executes the supplied CQL query and returns each row as an {@code Object[]}
     * of column values.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: stream raw column arrays and print the first two columns.
     * async.stream("SELECT id, name FROM users WHERE status = ?", "active")
     *      .get().forEach(row -> System.out.println(row[0] + "=" + row[1]));
     *
     * // Count the rows without collecting them into a list.
     * long n = async.stream("SELECT id FROM users").get().count();
     *
     * // Edge: no matching rows -> the streamed result is empty.
     * boolean empty = async.stream("SELECT id FROM users WHERE id = ?", -1L).get().toList().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.stream("SELECT FROM"); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param query the parameterized CQL SELECT statement
     * @param parameters the parameter values to bind
     * @return a future whose payload is a {@link Stream} of {@code Object[]} rows; further result pages are
     *         fetched (blocking) while the stream is consumed, so a page-fetch or row-mapping failure is thrown by the stream's
     *         terminal operation rather than reported by the future
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter
     *         value is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public ContinuableFuture<Stream<Object[]>> stream(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        return stream(Object[].class, query, parameters);
    }

    /**
     * Asynchronously executes the supplied CQL query and maps each row to an instance of
     * {@code targetClass}, returning a lazy {@link Stream}.
     *
     * <p>For a single-value target, a {@code NULL} column maps to the default value of {@code targetClass}: the
     * primitive default for a primitive class token (for example, {@code 0} for {@code int.class}), an empty value for
     * {@code Optional}, {@code Nullable}, {@code OptionalInt} and similar types, and {@code null} for wrappers and other
     * reference types; use {@code Integer.class} to distinguish NULL from a stored zero.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: stream mapped entities from a raw query, then collect.
     * List<User> users = async.stream(User.class, "SELECT * FROM users WHERE status = ?", "active").get().toList();
     *
     * // Typical: stream a single-column query into value objects.
     * List<String> names = async.stream(String.class, "SELECT name FROM users").get().toList();
     *
     * // Edge: no matching rows -> the streamed result is empty.
     * boolean empty = async.stream(User.class, "SELECT * FROM users WHERE id = ?", -1L).get().toList().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.stream(User.class, "SELECT FROM"); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param <T> the row type
     * @param targetClass an entity class with getter/setter methods matching column names, {@code Map.class},
     *        a collection, an object array class, the raw driver {@code Row} type, or a single-value type
     *        (must not be {@code null})
     * @param query the parameterized CQL SELECT statement
     * @param parameters the parameter values to bind
     * @return a future whose payload is a {@link Stream} of mapped rows; further result pages are fetched (blocking)
     *         while the stream is consumed, so a page-fetch or row-mapping failure is thrown by the stream's terminal operation
     *         rather than reported by the future
     * @throws IllegalArgumentException if {@code targetClass} or {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter
     *         value is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public final <T> ContinuableFuture<Stream<T>> stream(final Class<T> targetClass, final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return execute(query, parameters).map(memoize(resultSet -> Stream.of(resultSet.iterator()).map(cassandraExecutor.createRowMapper(targetClass))));
    }

    /**
     * Asynchronously executes a pre-built CQL {@code statement} and maps each row to an instance
     * of {@code targetClass}, returning a lazy {@link Stream}.
     *
     * <p>For a single-value target, a {@code NULL} column maps to the default value of {@code targetClass}: the
     * primitive default for a primitive class token (for example, {@code 0} for {@code int.class}), an empty value for
     * {@code Optional}, {@code Nullable}, {@code OptionalInt} and similar types, and {@code null} for wrappers and other
     * reference types; use {@code Integer.class} to distinguish NULL from a stored zero.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: run a fully-built driver statement and map rows to entities.
     * Statement<?> stmt = SimpleStatement.newInstance("SELECT * FROM users WHERE status = ?", "active");
     * List<User> users = async.stream(User.class, stmt).get().toList();
     *
     * // Typical: apply a per-statement page size, then take the first row.
     * Statement<?> paged = SimpleStatement.newInstance("SELECT * FROM users").setPageSize(500);
     * Optional<User> first = async.stream(User.class, paged).get().first();
     *
     * // Edge: a statement matching no rows -> the streamed result is empty.
     * Statement<?> none = SimpleStatement.newInstance("SELECT * FROM users WHERE id = ?", -1L);
     * boolean empty = async.stream(User.class, none).get().toList().isEmpty(); // returns true
     *
     * // Edge: a null statement is rejected synchronously at the call site (no future is created).
     * async.stream(User.class, (Statement<?>) null); // throws IllegalArgumentException immediately
     * }</pre>
     *
     * @param <T> the row type
     * @param targetClass an entity class with getter/setter methods matching column names, {@code Map.class},
     *        a collection, an object array class, the raw driver {@code Row} type, or a single-value type
     *        (must not be {@code null})
     * @param statement the driver statement to execute (must not be {@code null})
     * @return a future whose payload is a {@link Stream} of mapped rows; further result pages are fetched (blocking)
     *         while the stream is consumed, so a page-fetch or row-mapping failure is thrown by the stream's terminal operation
     *         rather than reported by the future
     * @throws IllegalArgumentException if {@code targetClass} or {@code statement} is {@code null}; rejected eagerly
     *         on the calling thread, because the row mapping itself is deferred until the future's result is retrieved
     * @throws RuntimeException if the driver rejects request submission; failures after submission, including
     *         execution on a closed session, are reported by the returned future
     */
    public <T> ContinuableFuture<Stream<T>> stream(final Class<T> targetClass, final ST statement) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotNull(statement, cs.statement);

        return execute(statement).map(memoize(resultSet -> Stream.of(resultSet.iterator()).map(cassandraExecutor.createRowMapper(targetClass))));
    }

    /**
     * Asynchronously retrieves the first entity matching {@code whereClause}, selecting all
     * mapped properties of {@code targetClass}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: get the first row matching a (possibly multi-row) condition.
     * Optional<User> user = async.findFirst(User.class, Filters.eq("status", "active")).get();
     *
     * // Typical: provide a fallback when no row matches.
     * User u = async.findFirst(User.class, Filters.eq("status", "active")).get().orElse(User.GUEST);
     *
     * // Edge: no matching row -> the future completes with an empty Optional.
     * boolean none = async.findFirst(User.class, Filters.eq("id", -1L)).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.findFirst(User.class, Filters.eq("missingCol", 1)); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetClass the entity class to map the first row to
     * @param whereClause the WHERE condition selecting rows (may be {@code null})
     * @return a future whose payload is an {@link Optional} containing the first mapped entity,
     *         or empty if no row matches
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, the selected properties cannot be mapped,
     *         the supplied condition contains a relation unsupported by CQL, or a condition value is rejected when converted
     *         to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in
     *         {@link CassandraExecutorBase}); thrown at the call site, before any future is created
     */
    public <T> ContinuableFuture<Optional<T>> findFirst(final Class<T> targetClass, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        return findFirst(targetClass, null, whereClause);
    }

    /**
     * Asynchronously retrieves the first entity matching {@code whereClause}, selecting only the
     * specified properties; the underlying SELECT is limited to {@code 1} row.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: get the first matching row with a column projection.
     * Optional<User> user = async.findFirst(User.class, Arrays.asList("id", "name"), Filters.eq("status", "active")).get();
     *
     * // Typical: null selectPropNames selects all mapped properties.
     * Optional<User> full = async.findFirst(User.class, null, Filters.eq("status", "active")).get();
     *
     * // Edge: no matching row -> the future completes with an empty Optional.
     * boolean none = async.findFirst(User.class, Arrays.asList("id"), Filters.eq("id", -1L)).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.findFirst(User.class, Arrays.asList("id"), Filters.eq("missingCol", 1)); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetClass the entity class to map the first row to
     * @param selectPropNames the property names to include in the SELECT clause, or {@code null} or empty
     *                       to select all mapped properties
     * @param whereClause the WHERE condition selecting rows (may be {@code null})
     * @return a future whose payload is an {@link Optional} containing the first mapped entity,
     *         or empty if no row matches
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, the selected properties cannot be mapped,
     *         the supplied condition contains a relation unsupported by CQL, or a condition value is rejected when converted
     *         to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in
     *         {@link CassandraExecutorBase}); thrown at the call site, before any future is created
     */
    public <T> ContinuableFuture<Optional<T>> findFirst(final Class<T> targetClass, final Collection<String> selectPropNames, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        final SP cp = cassandraExecutor.prepareQuery(targetClass, selectPropNames, whereClause, 1);

        return CassandraExecutorBase.withPositionalSpParameters(() -> findFirst(targetClass, cp.query(), cp.parameters().toArray()));
    }

    /**
     * Asynchronously executes the supplied CQL query and returns its first row as a {@code Map<String, Object>}
     * keyed by column name in projection order.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: read the first matching row as a Map.
     * Optional<Map<String, Object>> row = async.findFirst("SELECT id, name FROM users WHERE id = ?", 1L).get();
     * row.ifPresent(r -> System.out.println(r.get("name"))); // prints the name if a row was found
     *
     * // Typical: extract a single column from the first row.
     * Object name = async.findFirst("SELECT name FROM users WHERE id = ?", 1L).get().map(r -> r.get("name")).orElse(null);
     *
     * // Edge: no matching row -> the future completes with an empty Optional.
     * boolean none = async.findFirst("SELECT id FROM users WHERE id = ?", -1L).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.findFirst("SELECT FROM"); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param query the parameterized CQL SELECT statement
     * @param parameters the parameter values to bind
     * @return a future whose payload is an {@link Optional} containing the first row as a
     *         {@code Map<String, Object>}, or empty if the query returned no row
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter
     *         value is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public final ContinuableFuture<Optional<Map<String, Object>>> findFirst(final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException {
        return findFirst(CassandraExecutorBase.propertyMapType(), query, parameters);
    }

    /**
     * Asynchronously executes the supplied CQL query and maps its first row to an instance of
     * {@code targetClass}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: map the first matching row to an entity.
     * Optional<User> user = async.findFirst(User.class, "SELECT * FROM users WHERE id = ?", 1L).get();
     *
     * // Typical: map the first row to a value type (single-column query).
     * Optional<String> name = async.findFirst(String.class, "SELECT name FROM users WHERE id = ?", 1L).get();
     *
     * // Edge: no matching row -> the future completes with an empty Optional.
     * boolean none = async.findFirst(User.class, "SELECT * FROM users WHERE id = ?", -1L).get().isEmpty(); // returns true
     *
     * // Edge: a row whose mapped value is null cannot be held by Optional; the mapping runs inside
     * // get(), which reports the failure as an ExecutionException caused by NullPointerException.
     * try {
     *     async.findFirst(String.class, "SELECT null_col FROM users WHERE id = ?", 1L).get(); // throws ExecutionException
     * } catch (ExecutionException ex) {
     *     // ex.getCause() is a NullPointerException: the mapped first-row value was null
     * }
     * }</pre>
     *
     * @param <T> the row type
     * @param targetClass the type the first row should be mapped to (must not be {@code null})
     * @param query the parameterized CQL SELECT statement
     * @param parameters the parameter values to bind
     * @return a future whose payload is an {@link Optional} containing the mapped first row, or
     *         empty if the query returned no row; if the first row maps to {@code null} (for example, a
     *         {@code NULL} column read into a single-value reference type), {@code get()} throws an
     *         {@code ExecutionException} whose cause is a {@link NullPointerException}, and if {@code targetClass} is a
     *         single-value type but the first row does not have exactly one column, the cause is an
     *         {@link IllegalArgumentException}
     * @throws IllegalArgumentException if {@code targetClass} or {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter
     *         value is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public <T> ContinuableFuture<Optional<T>> findFirst(final Class<T> targetClass, final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return execute(query, parameters).map(memoize(resultSet -> {
            final Iterator<RW> iter = resultSet.iterator();

            return iter.hasNext() ? Optional.of(cassandraExecutor.readRow(targetClass, iter.next())) : Optional.empty();
        }));
    }

    /**
     * Asynchronously selects a single {@code boolean} value of the named property from the first
     * row matching {@code whereClause}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: read a boolean column from the first matching row.
     * boolean active = async.queryForBoolean(User.class, "active", Filters.eq("id", 1L)).get().orElse(false);
     *
     * // Typical: branch on presence of the value.
     * OptionalBoolean ob = async.queryForBoolean(User.class, "active", Filters.eq("id", 1L)).get();
     * if (ob.isPresent()) { useFlag(ob.getAsBoolean()); }
     *
     * // Edge: only "no matching row" yields an empty OptionalBoolean; if a row matches but the
     * // column is NULL, the OptionalBoolean is PRESENT and holds the primitive default false.
     * boolean empty = async.queryForBoolean(User.class, "active", Filters.eq("id", -1L)).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.queryForBoolean(User.class, "missingCol", Filters.eq("id", 1L)); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param targetClass the entity class identifying the target table
     * @param propName the property whose value is selected
     * @param whereClause the WHERE condition selecting at most one row
     * @return a future whose payload is a <i>present</i> {@link OptionalBoolean} holding the value
     *         ({@code false} when the column is {@code null}); empty only when no row matches; if the value cannot be
     *         converted to {@code boolean} (see the class documentation), {@code get()} throws an {@code ExecutionException}
     *         whose cause is an {@link IllegalArgumentException}
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code propName} is
     *         {@code null} or empty, the supplied condition contains a relation unsupported by CQL, or a condition value is
     *         rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in
     *         {@link CassandraExecutorBase}); thrown at the call site, before any future is created
     */
    @Beta
    public ContinuableFuture<OptionalBoolean> queryForBoolean(final Class<?> targetClass, final String propName, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(targetClass, Boolean.class, propName, whereClause).map(CassandraExecutorBase.boolean_mapper);
    }

    /**
     * Asynchronously selects a single {@code char} value of the named property from the first
     * row matching {@code whereClause}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: read a char column from the first matching row.
     * char grade = async.queryForChar(User.class, "grade", Filters.eq("id", 1L)).get().orElse('-');
     *
     * // Typical: check presence first.
     * OptionalChar oc = async.queryForChar(User.class, "grade", Filters.eq("id", 1L)).get();
     * if (oc.isPresent()) { useGrade(oc.getAsChar()); }
     *
     * // Edge: only "no matching row" yields an empty OptionalChar; if a row matches but the
     * // column is NULL, the OptionalChar is PRESENT and holds the primitive default (char) 0.
     * boolean empty = async.queryForChar(User.class, "grade", Filters.eq("id", -1L)).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.queryForChar(User.class, "missingCol", Filters.eq("id", 1L)); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param targetClass the entity class identifying the target table
     * @param propName the property whose value is selected
     * @param whereClause the WHERE condition selecting at most one row
     * @return a future whose payload is a <i>present</i> {@link OptionalChar} holding the value
     *         ({@code (char) 0} when the column is {@code null}); empty only when no row matches
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code propName} is
     *         {@code null} or empty, the supplied condition contains a relation unsupported by CQL, or a condition value is
     *         rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in
     *         {@link CassandraExecutorBase}); thrown at the call site, before any future is created
     */
    @Beta
    public ContinuableFuture<OptionalChar> queryForChar(final Class<?> targetClass, final String propName, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(targetClass, Character.class, propName, whereClause).map(CassandraExecutorBase.char_mapper);
    }

    /**
     * Asynchronously selects a single {@code byte} value of the named property from the first
     * row matching {@code whereClause}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: read a byte column from the first matching row.
     * byte level = async.queryForByte(User.class, "level", Filters.eq("id", 1L)).get().orElse((byte) 0);
     *
     * // Typical: check presence first.
     * OptionalByte ob = async.queryForByte(User.class, "level", Filters.eq("id", 1L)).get();
     * if (ob.isPresent()) { useLevel(ob.getAsByte()); }
     *
     * // Edge: only "no matching row" yields an empty OptionalByte; if a row matches but the
     * // column is NULL, the OptionalByte is PRESENT and holds the primitive default (byte) 0.
     * boolean empty = async.queryForByte(User.class, "level", Filters.eq("id", -1L)).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.queryForByte(User.class, "missingCol", Filters.eq("id", 1L)); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param targetClass the entity class identifying the target table
     * @param propName the property whose value is selected
     * @param whereClause the WHERE condition selecting at most one row
     * @return a future whose payload is a <i>present</i> {@link OptionalByte} holding the value
     *         ({@code (byte) 0} when the column is {@code null}); empty only when no row matches
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code propName} is
     *         {@code null} or empty, the supplied condition contains a relation unsupported by CQL, or a condition value is
     *         rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in
     *         {@link CassandraExecutorBase}); thrown at the call site, before any future is created
     */
    @Beta
    public ContinuableFuture<OptionalByte> queryForByte(final Class<?> targetClass, final String propName, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(targetClass, Byte.class, propName, whereClause).map(CassandraExecutorBase.byte_mapper);
    }

    /**
     * Asynchronously selects a single {@code short} value of the named property from the first
     * row matching {@code whereClause}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: read a short column from the first matching row.
     * short cnt = async.queryForShort(User.class, "count", Filters.eq("id", 1L)).get().orElse((short) 0);
     *
     * // Typical: check presence first.
     * OptionalShort os = async.queryForShort(User.class, "count", Filters.eq("id", 1L)).get();
     * if (os.isPresent()) { useCount(os.getAsShort()); }
     *
     * // Edge: only "no matching row" yields an empty OptionalShort; if a row matches but the
     * // column is NULL, the OptionalShort is PRESENT and holds the primitive default (short) 0.
     * boolean empty = async.queryForShort(User.class, "count", Filters.eq("id", -1L)).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.queryForShort(User.class, "missingCol", Filters.eq("id", 1L)); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param targetClass the entity class identifying the target table
     * @param propName the property whose value is selected
     * @param whereClause the WHERE condition selecting at most one row
     * @return a future whose payload is a <i>present</i> {@link OptionalShort} holding the value
     *         ({@code (short) 0} when the column is {@code null}); empty only when no row matches
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code propName} is
     *         {@code null} or empty, the supplied condition contains a relation unsupported by CQL, or a condition value is
     *         rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in
     *         {@link CassandraExecutorBase}); thrown at the call site, before any future is created
     */
    @Beta
    public ContinuableFuture<OptionalShort> queryForShort(final Class<?> targetClass, final String propName, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(targetClass, Short.class, propName, whereClause).map(CassandraExecutorBase.short_mapper);
    }

    /**
     * Asynchronously selects a single {@code int} value of the named property from the first
     * row matching {@code whereClause}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: read an int column from the first matching row.
     * int age = async.queryForInt(User.class, "age", Filters.eq("id", 1L)).get().orElse(0);
     *
     * // Typical: check presence first.
     * OptionalInt oi = async.queryForInt(User.class, "age", Filters.eq("id", 1L)).get();
     * if (oi.isPresent()) { useAge(oi.getAsInt()); }
     *
     * // Edge: only "no matching row" yields an empty OptionalInt; if a row matches but the
     * // column is NULL, the OptionalInt is PRESENT and holds the primitive default 0.
     * boolean empty = async.queryForInt(User.class, "age", Filters.eq("id", -1L)).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.queryForInt(User.class, "missingCol", Filters.eq("id", 1L)); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param targetClass the entity class identifying the target table
     * @param propName the property whose value is selected
     * @param whereClause the WHERE condition selecting at most one row
     * @return a future whose payload is a <i>present</i> {@link OptionalInt} holding the value
     *         ({@code 0} when the column is {@code null}); empty only when no row matches
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code propName} is
     *         {@code null} or empty, the supplied condition contains a relation unsupported by CQL, or a condition value is
     *         rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in
     *         {@link CassandraExecutorBase}); thrown at the call site, before any future is created
     */
    @Beta
    public ContinuableFuture<OptionalInt> queryForInt(final Class<?> targetClass, final String propName, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(targetClass, Integer.class, propName, whereClause).map(CassandraExecutorBase.int_mapper);
    }

    /**
     * Asynchronously selects a single {@code long} value of the named property from the first
     * row matching {@code whereClause}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: read a long column from the first matching row.
     * long id = async.queryForLong(User.class, "id", Filters.eq("email", "a@b.com")).get().orElse(0L);
     *
     * // Typical: check presence first.
     * OptionalLong ol = async.queryForLong(User.class, "id", Filters.eq("email", "a@b.com")).get();
     * if (ol.isPresent()) { useId(ol.getAsLong()); }
     *
     * // Edge: only "no matching row" yields an empty OptionalLong; if a row matches but the
     * // column is NULL, the OptionalLong is PRESENT and holds the primitive default 0L.
     * boolean empty = async.queryForLong(User.class, "id", Filters.eq("id", -1L)).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.queryForLong(User.class, "missingCol", Filters.eq("id", 1L)); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param targetClass the entity class identifying the target table
     * @param propName the property whose value is selected
     * @param whereClause the WHERE condition selecting at most one row
     * @return a future whose payload is a <i>present</i> {@link OptionalLong} holding the value
     *         ({@code 0L} when the column is {@code null}); empty only when no row matches
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code propName} is
     *         {@code null} or empty, the supplied condition contains a relation unsupported by CQL, or a condition value is
     *         rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in
     *         {@link CassandraExecutorBase}); thrown at the call site, before any future is created
     */
    @Beta
    public ContinuableFuture<OptionalLong> queryForLong(final Class<?> targetClass, final String propName, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(targetClass, Long.class, propName, whereClause).map(CassandraExecutorBase.long_mapper);
    }

    /**
     * Asynchronously selects a single {@code float} value of the named property from the first
     * row matching {@code whereClause}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: read a float column from the first matching row.
     * float score = async.queryForFloat(User.class, "score", Filters.eq("id", 1L)).get().orElse(0f);
     *
     * // Typical: check presence first.
     * OptionalFloat of = async.queryForFloat(User.class, "score", Filters.eq("id", 1L)).get();
     * if (of.isPresent()) { useScore(of.getAsFloat()); }
     *
     * // Edge: only "no matching row" yields an empty OptionalFloat; if a row matches but the
     * // column is NULL, the OptionalFloat is PRESENT and holds the primitive default 0f.
     * boolean empty = async.queryForFloat(User.class, "score", Filters.eq("id", -1L)).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.queryForFloat(User.class, "missingCol", Filters.eq("id", 1L)); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param targetClass the entity class identifying the target table
     * @param propName the property whose value is selected
     * @param whereClause the WHERE condition selecting at most one row
     * @return a future whose payload is a <i>present</i> {@link OptionalFloat} holding the value
     *         ({@code 0f} when the column is {@code null}); empty only when no row matches
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code propName} is
     *         {@code null} or empty, the supplied condition contains a relation unsupported by CQL, or a condition value is
     *         rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in
     *         {@link CassandraExecutorBase}); thrown at the call site, before any future is created
     */
    @Beta
    public ContinuableFuture<OptionalFloat> queryForFloat(final Class<?> targetClass, final String propName, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(targetClass, Float.class, propName, whereClause).map(CassandraExecutorBase.float_mapper);
    }

    /**
     * Asynchronously selects a single {@code double} value of the named property from the first
     * row matching {@code whereClause}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: read a double column from the first matching row.
     * double price = async.queryForDouble(User.class, "price", Filters.eq("id", 1L)).get().orElse(0d);
     *
     * // Typical: check presence first.
     * OptionalDouble od = async.queryForDouble(User.class, "price", Filters.eq("id", 1L)).get();
     * if (od.isPresent()) { usePrice(od.getAsDouble()); }
     *
     * // Edge: only "no matching row" yields an empty OptionalDouble; if a row matches but the
     * // column is NULL, the OptionalDouble is PRESENT and holds the primitive default 0d.
     * boolean empty = async.queryForDouble(User.class, "price", Filters.eq("id", -1L)).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.queryForDouble(User.class, "missingCol", Filters.eq("id", 1L)); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param targetClass the entity class identifying the target table
     * @param propName the property whose value is selected
     * @param whereClause the WHERE condition selecting at most one row
     * @return a future whose payload is a <i>present</i> {@link OptionalDouble} holding the value
     *         ({@code 0d} when the column is {@code null}); empty only when no row matches
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code propName} is
     *         {@code null} or empty, the supplied condition contains a relation unsupported by CQL, or a condition value is
     *         rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in
     *         {@link CassandraExecutorBase}); thrown at the call site, before any future is created
     */
    @Beta
    public ContinuableFuture<OptionalDouble> queryForDouble(final Class<?> targetClass, final String propName, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(targetClass, Double.class, propName, whereClause).map(CassandraExecutorBase.double_mapper);
    }

    /**
     * Asynchronously selects a single {@link String} value of the named property from the first
     * row matching {@code whereClause}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: read a string column from the first matching row.
     * String name = async.queryForString(User.class, "name", Filters.eq("id", 1L)).get().orElse("");
     *
     * // Typical: distinguish "no row" from "row with CQL NULL".
     * Nullable<String> nv = async.queryForString(User.class, "name", Filters.eq("id", 1L)).get();
     * boolean rowFound = nv.isPresent();                 // true if a row matched
     * boolean isSqlNull = nv.isPresent() && nv.isNull(); // true if the column value was CQL NULL
     *
     * // Edge: no matching row -> the future completes with an empty Nullable.
     * boolean empty = async.queryForString(User.class, "name", Filters.eq("id", -1L)).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.queryForString(User.class, "missingCol", Filters.eq("id", 1L)); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param targetClass the entity class identifying the target table
     * @param propName the property whose value is selected
     * @param whereClause the WHERE condition selecting at most one row
     * @return a future whose payload is a {@link Nullable} holding the {@code String} value, or
     *         empty if no row matches; the value is {@code null} when the column is CQL NULL
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code propName} is
     *         {@code null} or empty, the supplied condition contains a relation unsupported by CQL, or a condition value is
     *         rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in
     *         {@link CassandraExecutorBase}); thrown at the call site, before any future is created
     */
    @Beta
    public ContinuableFuture<Nullable<String>> queryForString(final Class<?> targetClass, final String propName, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(targetClass, String.class, propName, whereClause);
    }

    /**
     * Asynchronously selects a single {@link Date} value of the named property from the first
     * row matching {@code whereClause}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: read a date column from the first matching row.
     * Date created = async.queryForDate(User.class, "createdDate", Filters.eq("id", 1L)).get().orElse(null);
     *
     * // Typical: distinguish "no row" from "CQL NULL value".
     * Nullable<Date> nv = async.queryForDate(User.class, "createdDate", Filters.eq("id", 1L)).get();
     * boolean rowFound = nv.isPresent();
     *
     * // Edge: no matching row -> the future completes with an empty Nullable.
     * boolean empty = async.queryForDate(User.class, "createdDate", Filters.eq("id", -1L)).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.queryForDate(User.class, "missingCol", Filters.eq("id", 1L)); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param targetClass the entity class identifying the target table
     * @param propName the property whose value is selected
     * @param whereClause the WHERE condition selecting at most one row
     * @return a future whose payload is a {@link Nullable} holding the {@code Date} value, or
     *         empty if no row matches
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code propName} is
     *         {@code null} or empty, the supplied condition contains a relation unsupported by CQL, or a condition value is
     *         rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in
     *         {@link CassandraExecutorBase}); thrown at the call site, before any future is created
     */
    @Beta
    public ContinuableFuture<Nullable<Date>> queryForDate(final Class<?> targetClass, final String propName, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(targetClass, Date.class, propName, whereClause);
    }

    /**
     * Asynchronously selects a single date value of the named property, coerced to the requested
     * {@code Date} subtype, from the first row matching {@code whereClause}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: read a date column coerced to java.sql.Timestamp.
     * java.sql.Timestamp ts = async.queryForDate(User.class, java.sql.Timestamp.class, "createdDate", Filters.eq("id", 1L)).get().orElse(null);
     *
     * // Typical: coerce to java.sql.Date instead.
     * Nullable<java.sql.Date> d = async.queryForDate(User.class, java.sql.Date.class, "createdDate", Filters.eq("id", 1L)).get();
     *
     * // Edge: no matching row -> the future completes with an empty Nullable.
     * boolean empty = async.queryForDate(User.class, java.sql.Timestamp.class, "createdDate", Filters.eq("id", -1L)).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.queryForDate(User.class, java.sql.Timestamp.class, "missingCol", Filters.eq("id", 1L)); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param <E> the concrete {@link Date} subtype to return (e.g. {@code java.sql.Timestamp})
     * @param targetClass the entity class identifying the target table
     * @param valueClass the {@code Date} subtype to convert the column value to
     * @param propName the property whose value is selected
     * @param whereClause the WHERE condition selecting at most one row
     * @return a future whose payload is a {@link Nullable} holding the typed date value, or empty
     *         if no row matches
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code valueClass} is
     *         {@code null}, {@code propName} is {@code null} or empty, the supplied condition contains a
     *         relation unsupported by CQL, or a condition value is rejected when converted to its column's type (see
     *         <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in
     *         {@link CassandraExecutorBase}); thrown at the call site, before any future is created
     */
    @Beta
    public <E extends Date> ContinuableFuture<Nullable<E>> queryForDate(final Class<?> targetClass, final Class<E> valueClass, final String propName,
            final Condition whereClause) throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(targetClass, valueClass, propName, whereClause);
    }

    /**
     * Asynchronously selects a single column value of the named property, coerced to
     * {@code valueClass}, from the first row matching {@code whereClause}; the underlying SELECT
     * is limited to {@code 1} row.
     *
     * <p>A {@code NULL} column maps to the default value of {@code valueClass}: the primitive default for a primitive
     * class token (for example, {@code 0} for {@code int.class}), an empty value for {@code Optional}, {@code Nullable},
     * {@code OptionalInt} and similar types, and {@code null} for wrappers and other reference types.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: read a single column coerced to a chosen type.
     * Nullable<String> name = async.queryForSingleValue(User.class, String.class, "name", Filters.eq("id", 1L)).get();
     * String n = name.orElse("");
     *
     * // Typical: numeric coercion.
     * Long id = async.queryForSingleValue(User.class, Long.class, "id", Filters.eq("email", "a@b.com")).get().orElse(0L);
     *
     * // Edge: no matching row -> the future completes with an empty Nullable; a present-but-null value is allowed.
     * boolean empty = async.queryForSingleValue(User.class, String.class, "name", Filters.eq("id", -1L)).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.queryForSingleValue(User.class, String.class, "missingCol", Filters.eq("id", 1L)); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param <V> the column-value type
     * @param targetClass the entity class identifying the target table
     * @param valueClass the type to convert the column value to
     * @param propName the property whose value is selected
     * @param whereClause the WHERE condition selecting at most one row
     * @return a future whose payload is a {@link Nullable} holding the value, or empty if no row
     *         matches; a {@code NULL} column yields the default value of {@code valueClass} (the primitive default, an
     *         empty value for Optional/Nullable/OptionalInt-like types, or {@code null} for a wrapper or other reference type)
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code valueClass} is
     *         {@code null}, {@code propName} is {@code null} or empty, the supplied condition contains a
     *         relation unsupported by CQL, or a condition value is rejected when converted to its column's type (see
     *         <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in
     *         {@link CassandraExecutorBase}); thrown at the call site, before any future is created
     */
    public <V> ContinuableFuture<Nullable<V>> queryForSingleValue(final Class<?> targetClass, final Class<V> valueClass, final String propName,
            final Condition whereClause) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotNull(valueClass, cs.valueClass);
        N.checkArgNotEmpty(propName, cs.propName);

        final SP cp = cassandraExecutor.prepareQuery(targetClass, List.of(propName), whereClause, 1);

        return CassandraExecutorBase.withPositionalSpParameters(() -> queryForSingleValue(valueClass, cp.query(), cp.parameters().toArray()));
    }

    /**
     * Asynchronously selects a single non-null column value of the named property, coerced to
     * {@code valueClass}, from the first row matching {@code whereClause}.
     *
     * <p>A {@code NULL} column maps to the default value of {@code valueClass}: the primitive default for a primitive
     * class token (for example, {@code int.class} yields {@code Optional.of(0)}), an empty value for a type whose
     * default is not {@code null} such as {@code Optional}, {@code Nullable} or {@code OptionalInt} (for example,
     * {@code Optional.class} yields {@code Optional.of(Optional.empty())}), and {@code null} for a wrapper or other
     * reference type, which causes the future to fail with a {@link NullPointerException}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: read a column known to be non-null when present.
     * Optional<String> name = async.queryForSingleNonNull(User.class, String.class, "name", Filters.eq("id", 1L)).get();
     * String n = name.orElse("");
     *
     * // Typical: numeric coercion of a required column.
     * Optional<Long> id = async.queryForSingleNonNull(User.class, Long.class, "id", Filters.eq("email", "a@b.com")).get();
     *
     * // Edge: no matching row -> the future completes with an empty Optional (no exception).
     * boolean empty = async.queryForSingleNonNull(User.class, String.class, "name", Filters.eq("id", -1L)).get().isEmpty(); // returns true
     *
     * // Edge: a row whose column value is CQL NULL cannot be held by Optional; the mapping runs
     * // inside get(), which reports the failure as an ExecutionException caused by NullPointerException.
     * try {
     *     async.queryForSingleNonNull(User.class, String.class, "nullableCol", Filters.eq("id", 1L)).get(); // throws ExecutionException
     * } catch (ExecutionException ex) {
     *     // ex.getCause() is a NullPointerException: the selected column value was null
     * }
     * }</pre>
     *
     * @param <V> the column-value type
     * @param targetClass the entity class identifying the target table
     * @param valueClass the type to convert the column value to
     * @param propName the property whose value is selected
     * @param whereClause the WHERE condition selecting at most one row
     * @return a future whose payload is an {@link Optional} holding the value, or empty if no row
     *         matches; if a row was returned but the converted column value is {@code null}, {@code get()}
     *         throws an {@code ExecutionException} whose cause is a {@link NullPointerException},
     *         since {@link Optional} cannot hold {@code null}
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code valueClass} is
     *         {@code null}, {@code propName} is {@code null} or empty, the supplied condition contains a
     *         relation unsupported by CQL, or a condition value is rejected when converted to its column's type (see
     *         <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in
     *         {@link CassandraExecutorBase}); thrown at the call site, before any future is created
     */
    public <V> ContinuableFuture<Optional<V>> queryForSingleNonNull(final Class<?> targetClass, final Class<V> valueClass, final String propName,
            final Condition whereClause) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotNull(valueClass, cs.valueClass);
        N.checkArgNotEmpty(propName, cs.propName);

        final SP cp = cassandraExecutor.prepareQuery(targetClass, List.of(propName), whereClause, 1);

        return CassandraExecutorBase.withPositionalSpParameters(() -> queryForSingleNonNull(valueClass, cp.query(), cp.parameters().toArray()));
    }

    /**
     * Asynchronously executes the supplied CQL query and returns the first column of the first
     * row as a {@code boolean} value.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: read a boolean from a raw single-column query.
     * boolean active = async.queryForBoolean("SELECT active FROM users WHERE id = ?", 1L).get().orElse(false);
     *
     * // Typical: check presence first.
     * OptionalBoolean ob = async.queryForBoolean("SELECT active FROM users WHERE id = ?", 1L).get();
     * if (ob.isPresent()) { useFlag(ob.getAsBoolean()); }
     *
     * // Edge: only "no matching row" yields an empty OptionalBoolean; if a row matches but the
     * // column is NULL, the OptionalBoolean is PRESENT and holds the primitive default false.
     * boolean empty = async.queryForBoolean("SELECT active FROM users WHERE id = ?", -1L).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.queryForBoolean("SELECT FROM"); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param query the parameterized CQL SELECT statement
     * @param parameters the parameter values to bind
     * @return a future whose payload is a <i>present</i> {@link OptionalBoolean} holding the value
     *         ({@code false} when the column is {@code null}); empty only when the query returned no row; if the value
     *         cannot be converted to {@code boolean} (see the class documentation), {@code get()} throws an
     *         {@code ExecutionException} whose cause is an {@link IllegalArgumentException}
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter
     *         value is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    @Beta
    public final ContinuableFuture<OptionalBoolean> queryForBoolean(final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(Boolean.class, query, parameters).map(CassandraExecutorBase.boolean_mapper);
    }

    /**
     * Asynchronously executes the supplied CQL query and returns the first column of the first
     * row as a {@code char} value.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: read a char from a raw single-column query.
     * char grade = async.queryForChar("SELECT grade FROM users WHERE id = ?", 1L).get().orElse('-');
     *
     * // Typical: check presence first.
     * OptionalChar oc = async.queryForChar("SELECT grade FROM users WHERE id = ?", 1L).get();
     * if (oc.isPresent()) { useGrade(oc.getAsChar()); }
     *
     * // Edge: only "no matching row" yields an empty OptionalChar; if a row matches but the
     * // column is NULL, the OptionalChar is PRESENT and holds the primitive default (char) 0.
     * boolean empty = async.queryForChar("SELECT grade FROM users WHERE id = ?", -1L).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.queryForChar("SELECT FROM"); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param query the parameterized CQL SELECT statement
     * @param parameters the parameter values to bind
     * @return a future whose payload is a <i>present</i> {@link OptionalChar} holding the value
     *         ({@code (char) 0} when the column is {@code null}); empty only when the query returned no row
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter
     *         value is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    @Beta
    public final ContinuableFuture<OptionalChar> queryForChar(final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(Character.class, query, parameters).map(CassandraExecutorBase.char_mapper);
    }

    /**
     * Asynchronously executes the supplied CQL query and returns the first column of the first
     * row as a {@code byte} value.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: read a byte from a raw single-column query.
     * byte level = async.queryForByte("SELECT level FROM users WHERE id = ?", 1L).get().orElse((byte) 0);
     *
     * // Typical: check presence first.
     * OptionalByte ob = async.queryForByte("SELECT level FROM users WHERE id = ?", 1L).get();
     * if (ob.isPresent()) { useLevel(ob.getAsByte()); }
     *
     * // Edge: only "no matching row" yields an empty OptionalByte; if a row matches but the
     * // column is NULL, the OptionalByte is PRESENT and holds the primitive default (byte) 0.
     * boolean empty = async.queryForByte("SELECT level FROM users WHERE id = ?", -1L).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.queryForByte("SELECT FROM"); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param query the parameterized CQL SELECT statement
     * @param parameters the parameter values to bind
     * @return a future whose payload is a <i>present</i> {@link OptionalByte} holding the value
     *         ({@code (byte) 0} when the column is {@code null}); empty only when the query returned no row
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter
     *         value is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    @Beta
    public final ContinuableFuture<OptionalByte> queryForByte(final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(Byte.class, query, parameters).map(CassandraExecutorBase.byte_mapper);
    }

    /**
     * Asynchronously executes the supplied CQL query and returns the first column of the first
     * row as a {@code short} value.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: read a short from a raw single-column query.
     * short cnt = async.queryForShort("SELECT count FROM users WHERE id = ?", 1L).get().orElse((short) 0);
     *
     * // Typical: check presence first.
     * OptionalShort os = async.queryForShort("SELECT count FROM users WHERE id = ?", 1L).get();
     * if (os.isPresent()) { useCount(os.getAsShort()); }
     *
     * // Edge: only "no matching row" yields an empty OptionalShort; if a row matches but the
     * // column is NULL, the OptionalShort is PRESENT and holds the primitive default (short) 0.
     * boolean empty = async.queryForShort("SELECT count FROM users WHERE id = ?", -1L).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.queryForShort("SELECT FROM"); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param query the parameterized CQL SELECT statement
     * @param parameters the parameter values to bind
     * @return a future whose payload is a <i>present</i> {@link OptionalShort} holding the value
     *         ({@code (short) 0} when the column is {@code null}); empty only when the query returned no row
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter
     *         value is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    @Beta
    public final ContinuableFuture<OptionalShort> queryForShort(final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(Short.class, query, parameters).map(CassandraExecutorBase.short_mapper);
    }

    /**
     * Asynchronously executes the supplied CQL query and returns the first column of the first
     * row as an {@code int} value.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: read an int from a raw single-column query.
     * int age = async.queryForInt("SELECT age FROM users WHERE id = ?", 1L).get().orElse(0);
     *
     * // COUNT(*) returns a 64-bit value.
     * long total = async.queryForLong("SELECT COUNT(*) FROM users").get().orElse(0L);
     *
     * // Edge: only "no matching row" yields an empty OptionalInt; if a row matches but the
     * // column is NULL, the OptionalInt is PRESENT and holds the primitive default 0.
     * boolean empty = async.queryForInt("SELECT age FROM users WHERE id = ?", -1L).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.queryForInt("SELECT FROM"); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param query the parameterized CQL SELECT statement
     * @param parameters the parameter values to bind
     * @return a future whose payload is a <i>present</i> {@link OptionalInt} holding the value
     *         ({@code 0} when the column is {@code null}); empty only when the query returned no row
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter
     *         value is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    @Beta
    public final ContinuableFuture<OptionalInt> queryForInt(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(Integer.class, query, parameters).map(CassandraExecutorBase.int_mapper);
    }

    /**
     * Asynchronously executes the supplied CQL query and returns the first column of the first
     * row as a {@code long} value.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: a row-count query read as a long (preferred over the deprecated count method).
     * long total = async.queryForLong("SELECT COUNT(*) FROM users WHERE status = ?", "active").get().orElse(0L);
     *
     * // Typical: read a long id column.
     * long id = async.queryForLong("SELECT id FROM users WHERE email = ?", "a@b.com").get().orElse(0L);
     *
     * // Edge: only "no matching row" yields an empty OptionalLong; if a row matches but the
     * // column is NULL, the OptionalLong is PRESENT and holds the primitive default 0L.
     * boolean empty = async.queryForLong("SELECT id FROM users WHERE id = ?", -1L).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.queryForLong("SELECT FROM"); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param query the parameterized CQL SELECT statement
     * @param parameters the parameter values to bind
     * @return a future whose payload is a <i>present</i> {@link OptionalLong} holding the value
     *         ({@code 0L} when the column is {@code null}); empty only when the query returned no row
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter
     *         value is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    @Beta
    public final ContinuableFuture<OptionalLong> queryForLong(final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(Long.class, query, parameters).map(CassandraExecutorBase.long_mapper);
    }

    /**
     * Asynchronously executes the supplied CQL query and returns the first column of the first
     * row as a {@code float} value.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: read a float from a raw single-column query.
     * float score = async.queryForFloat("SELECT score FROM users WHERE id = ?", 1L).get().orElse(0f);
     *
     * // Typical: check presence first.
     * OptionalFloat of = async.queryForFloat("SELECT score FROM users WHERE id = ?", 1L).get();
     * if (of.isPresent()) { useScore(of.getAsFloat()); }
     *
     * // Edge: only "no matching row" yields an empty OptionalFloat; if a row matches but the
     * // column is NULL, the OptionalFloat is PRESENT and holds the primitive default 0f.
     * boolean empty = async.queryForFloat("SELECT score FROM users WHERE id = ?", -1L).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.queryForFloat("SELECT FROM"); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param query the parameterized CQL SELECT statement
     * @param parameters the parameter values to bind
     * @return a future whose payload is a <i>present</i> {@link OptionalFloat} holding the value
     *         ({@code 0f} when the column is {@code null}); empty only when the query returned no row
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter
     *         value is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    @Beta
    public final ContinuableFuture<OptionalFloat> queryForFloat(final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(Float.class, query, parameters).map(CassandraExecutorBase.float_mapper);
    }

    /**
     * Asynchronously executes the supplied CQL query and returns the first column of the first
     * row as a {@code double} value.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: read a double from a raw single-column query.
     * double price = async.queryForDouble("SELECT price FROM users WHERE id = ?", 1L).get().orElse(0d);
     *
     * // Typical: check presence first.
     * OptionalDouble od = async.queryForDouble("SELECT price FROM users WHERE id = ?", 1L).get();
     * if (od.isPresent()) { usePrice(od.getAsDouble()); }
     *
     * // Edge: only "no matching row" yields an empty OptionalDouble; if a row matches but the
     * // column is NULL, the OptionalDouble is PRESENT and holds the primitive default 0d.
     * boolean empty = async.queryForDouble("SELECT price FROM users WHERE id = ?", -1L).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.queryForDouble("SELECT FROM"); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param query the parameterized CQL SELECT statement
     * @param parameters the parameter values to bind
     * @return a future whose payload is a <i>present</i> {@link OptionalDouble} holding the value
     *         ({@code 0d} when the column is {@code null}); empty only when the query returned no row
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter
     *         value is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    @Beta
    public final ContinuableFuture<OptionalDouble> queryForDouble(final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(Double.class, query, parameters).map(CassandraExecutorBase.double_mapper);
    }

    /**
     * Asynchronously executes the supplied CQL query and returns the first column of the first
     * row as a {@link String} value.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: read a string from a raw single-column query.
     * String name = async.queryForString("SELECT name FROM users WHERE id = ?", 1L).get().orElse("");
     *
     * // Typical: distinguish "no row" from "CQL NULL value".
     * Nullable<String> nv = async.queryForString("SELECT name FROM users WHERE id = ?", 1L).get();
     * boolean rowFound = nv.isPresent();
     * boolean isSqlNull = nv.isPresent() && nv.isNull();
     *
     * // Edge: no matching row -> the future completes with an empty Nullable.
     * boolean empty = async.queryForString("SELECT name FROM users WHERE id = ?", -1L).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.queryForString("SELECT FROM"); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param query the parameterized CQL SELECT statement
     * @param parameters the parameter values to bind
     * @return a future whose payload is a {@link Nullable} holding the {@code String} value, or
     *         empty if the query returned no row; the value is {@code null} when the column is
     *         CQL NULL
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter
     *         value is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    @Beta
    public final ContinuableFuture<Nullable<String>> queryForString(final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(String.class, query, parameters);
    }

    /**
     * Asynchronously executes the supplied CQL query and returns the first column of the first
     * row as a {@link Date} value.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: read a date from a raw single-column query.
     * Nullable<Date> createdAt = async.queryForDate("SELECT created_at FROM users WHERE id = ?", 1L).get();
     *
     * // Edge: no matching row -> the future completes with an empty Nullable.
     * boolean empty = async.queryForDate("SELECT created_at FROM users WHERE id = ?", -1L).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.queryForDate("SELECT FROM"); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param query the parameterized CQL SELECT statement
     * @param parameters the parameter values to bind
     * @return a future whose payload is a {@link Nullable} holding the {@code Date} value, or
     *         empty if the query returned no row; the value is {@code null} when the column is
     *         CQL NULL
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter
     *         value is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     * @see #queryForDate(Class, String, Object...)
     * @see #queryForDate(Class, String, Condition)
     */
    @Beta
    public final ContinuableFuture<Nullable<Date>> queryForDate(final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(Date.class, query, parameters);
    }

    /**
     * Asynchronously executes the supplied CQL query and returns the first column of the first
     * row converted to the specified {@link Date} subclass (e.g. {@code java.sql.Timestamp}).
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: read a timestamp from a raw single-column query.
     * Nullable<Timestamp> lastLogin = async.queryForDate(Timestamp.class, "SELECT last_login FROM users WHERE id = ?", 1L).get();
     *
     * // Edge: no matching row -> the future completes with an empty Nullable.
     * boolean empty = async.queryForDate(Timestamp.class, "SELECT last_login FROM users WHERE id = ?", -1L).get().isEmpty(); // returns true
     * }</pre>
     *
     * @param <E> the concrete {@code Date} subtype to be returned
     * @param valueClass the {@code Date} subclass the column value is converted to
     * @param query the parameterized CQL SELECT statement
     * @param parameters the parameter values to bind
     * @return a future whose payload is a {@link Nullable} holding the converted value, or empty
     *         if the query returned no row; the value is {@code null} when the column is CQL NULL
     * @throws IllegalArgumentException if {@code valueClass} or {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter
     *         value is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     * @see #queryForDate(String, Object...)
     * @see #queryForDate(Class, Class, String, Condition)
     */
    @Beta
    public final <E extends Date> ContinuableFuture<Nullable<E>> queryForDate(final Class<E> valueClass, final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(valueClass, query, parameters);
    }

    /**
     * Asynchronously executes the supplied CQL query and returns the first column of the first
     * row coerced to {@code valueClass}.
     *
     * <p>An array type applies to that one column. For example, {@code String[].class} reads a
     * {@code list<blob>} column as one base64 string per blob. Conversion follows the same rules
     * as {@link CassandraExecutorBase#queryForSingleValue(Class, String, Object...)}.</p>
     *
     * <p>A {@code NULL} column maps to the default value of {@code valueClass}: the primitive default for a primitive
     * class token (for example, {@code 0} for {@code int.class}), an empty value for {@code Optional}, {@code Nullable},
     * {@code OptionalInt} and similar types, and {@code null} for wrappers and other reference types.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: read a single column coerced to a chosen type.
     * Nullable<String> name = async.queryForSingleValue(String.class, "SELECT name FROM users WHERE id = ?", 1L).get();
     * String n = name.orElse("");
     *
     * // Typical: numeric coercion.
     * Long id = async.queryForSingleValue(Long.class, "SELECT id FROM users WHERE email = ?", "a@b.com").get().orElse(0L);
     *
     * // Edge: no matching row -> the future completes with an empty Nullable; a present-but-null value is allowed.
     * boolean empty = async.queryForSingleValue(String.class, "SELECT name FROM users WHERE id = ?", -1L).get().isEmpty(); // returns true
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // CQL failure (malformed query, unknown table/column) throws directly from the call site.
     * async.queryForSingleValue(String.class, "SELECT FROM"); // throws the driver failure synchronously (no future is created)
     * }</pre>
     *
     * @param <V> the column-value type
     * @param valueClass the type to convert the column value to (must not be {@code null})
     * @param query the parameterized CQL SELECT statement
     * @param parameters the parameter values to bind
     * @return a future whose payload is a {@link Nullable} holding the value, or empty if the
     *         query returned no row; a {@code NULL} column yields the default value of {@code valueClass} (the primitive
     *         default, an empty value for Optional/Nullable/OptionalInt-like types, or {@code null} for a wrapper or other
     *         reference type)
     * @throws IllegalArgumentException if {@code valueClass} or {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter
     *         value is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public <V> ContinuableFuture<Nullable<V>> queryForSingleValue(final Class<V> valueClass, final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(valueClass, cs.valueClass);

        return execute(query, parameters).map(memoize(resultSet -> {
            final Iterator<RW> iter = resultSet.iterator();

            return iter.hasNext() ? Nullable.of(cassandraExecutor.readFirstColumn(iter.next(), valueClass)) : Nullable.empty();
        }));
    }

    /**
     * Asynchronously executes the supplied CQL query and returns the first column of the first
     * row coerced to {@code valueClass}, requiring a non-null value when a row is present.
     *
     * <p>A {@code NULL} column maps to the default value of {@code valueClass}: the primitive default for a primitive
     * class token (for example, {@code int.class} yields {@code Optional.of(0)}), an empty value for a type whose
     * default is not {@code null} such as {@code Optional}, {@code Nullable} or {@code OptionalInt} (for example,
     * {@code Optional.class} yields {@code Optional.of(Optional.empty())}), and {@code null} for a wrapper or other
     * reference type, which causes the future to fail with a {@link NullPointerException}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: read a column that is non-null when a row is present.
     * Optional<String> name = async.queryForSingleNonNull(String.class, "SELECT name FROM users WHERE id = ?", 1L).get();
     * String n = name.orElse("");
     *
     * // Typical: numeric coercion of a required column.
     * Optional<Long> id = async.queryForSingleNonNull(Long.class, "SELECT id FROM users WHERE email = ?", "a@b.com").get();
     *
     * // Edge: no matching row -> the future completes with an empty Optional (no exception).
     * boolean empty = async.queryForSingleNonNull(String.class, "SELECT name FROM users WHERE id = ?", -1L).get().isEmpty(); // returns true
     *
     * // Edge: a row whose value is CQL NULL cannot be held by Optional; the mapping runs inside
     * // get(), which reports the failure as an ExecutionException caused by NullPointerException.
     * try {
     *     async.queryForSingleNonNull(String.class, "SELECT null_col FROM users WHERE id = ?", 1L).get(); // throws ExecutionException
     * } catch (ExecutionException ex) {
     *     // ex.getCause() is a NullPointerException: the selected column value was null
     * }
     * }</pre>
     *
     * @param <V> the column-value type
     * @param valueClass the type to convert the column value to (must not be {@code null})
     * @param query the parameterized CQL SELECT statement
     * @param parameters the parameter values to bind
     * @return a future whose payload is an {@link Optional} holding the value, or empty if the
     *         query returned no row; if a row was returned but the converted column value is {@code null},
     *         {@code get()} throws an {@code ExecutionException} whose cause is a
     *         {@link NullPointerException}, since {@link Optional} cannot hold {@code null}
     * @throws IllegalArgumentException if {@code valueClass} or {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter
     *         value is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public <V> ContinuableFuture<Optional<V>> queryForSingleNonNull(final Class<V> valueClass, final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(valueClass, cs.valueClass);

        return execute(query, parameters).map(memoize(resultSet -> {
            final Iterator<RW> iter = resultSet.iterator();

            return iter.hasNext() ? Optional.of(cassandraExecutor.readFirstColumn(iter.next(), valueClass)) : Optional.empty();
        }));
    }

    /**
     * Asynchronously executes a CQL statement without parameters.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: run a parameterless statement and block for the result set.
     * ResultSet rs = async.execute("SELECT * FROM users").get();
     *
     * // Typical: run a DDL/maintenance statement asynchronously.
     * async.execute("TRUNCATE users").thenRunAsync(() -> log.info("truncated")); // runs after the statement completes
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // malformed statement throws directly from the call site (no future is created).
     * async.execute("SELECT FROM"); // throws the driver parse failure synchronously
     *
     * // Edge: a statement against a missing table likewise fails during the synchronous preparation.
     * async.execute("SELECT * FROM no_such_table"); // throws the driver failure synchronously
     * }</pre>
     *
     * @param query the CQL statement to execute
     * @return a future that completes with the result set from the query execution
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, or the supplied parameter count or names do not match the prepared statement
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public abstract ContinuableFuture<RS> execute(final String query) throws IllegalArgumentException, RuntimeException;

    /**
     * Asynchronously executes a parameterized CQL statement.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: bind positional parameters and block for the result set.
     * ResultSet rs = async.execute("SELECT * FROM users WHERE id = ?", 1L).get();
     *
     * // Typical: run a parameterized write.
     * async.execute("UPDATE users SET name = ? WHERE id = ?", "Alice", 1L).get();
     *
     * // Edge: an UPDATE without IF EXISTS creates the row when its primary key is absent.
     * async.execute("UPDATE users SET name = ? WHERE id = ?", "x", -1L).get(); // creates id=-1 with name="x" if absent
     *
     * // Edge: the statement is prepared synchronously before the async call is issued, so a
     * // malformed statement throws directly from the call site (no future is created).
     * async.execute("SELECT FROM", 1L); // throws the driver parse failure synchronously
     * }</pre>
     *
     * @param query the parameterized CQL statement
     * @param parameters the parameter values (can be individual values, arrays, collections, maps, or entities)
     * @return a future that completes with the result set from the query execution
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter
     *         value is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public abstract ContinuableFuture<RS> execute(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException;

    /**
     * Asynchronously executes a CQL statement with named parameters provided as a Map.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: bind named parameters from a Map.
     * Map<String, Object> params = new HashMap<>();
     * params.put("id", 1L);
     * ResultSet rs = async.execute("SELECT * FROM users WHERE id = :id", params).get();
     *
     * // Edge: an empty parameter map supplies no values, so a parameterless statement runs normally.
     * ResultSet all = async.execute("SELECT * FROM users", new HashMap<String, Object>()).get(); // same as execute("SELECT * FROM users")
     *
     * // Edge: the statement is prepared and bound synchronously before the async call is issued,
     * // so a missing named parameter throws directly from the call site (no future is created).
     * async.execute("SELECT * FROM users WHERE id = :id", new HashMap<String, Object>()); // throws IllegalArgumentException synchronously
     *
     * // Edge: a malformed statement likewise fails during the synchronous preparation.
     * async.execute("SELECT FROM", params); // throws the driver parse failure synchronously
     * }</pre>
     *
     * @param query the parameterized CQL statement with named parameters
     * @param parameters a Map containing parameter names as keys and parameter values as values
     * @return a future that completes with the result set from the query execution
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter
     *         value is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    public abstract ContinuableFuture<RS> execute(String query, Map<String, Object> parameters) throws IllegalArgumentException, RuntimeException;

    /**
     * Asynchronously executes a pre-configured CQL statement.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async();
     *
     * // Typical: run a fully-built driver statement.
     * Statement<?> stmt = SimpleStatement.newInstance("SELECT * FROM users WHERE id = ?", 1L);
     * ResultSet rs = async.execute(stmt).get();
     *
     * // Typical: apply per-statement options (e.g. page size) before executing.
     * Statement<?> paged = SimpleStatement.newInstance("SELECT * FROM users").setPageSize(500);
     * async.execute(paged).thenRunAsync(pagedRs -> System.out.println(pagedRs)); // prints the result set when ready
     *
     * // Edge: a null statement is rejected synchronously at the call site (no future is created).
     * async.execute((Statement<?>) null); // throws IllegalArgumentException immediately
     *
     * // Edge: a statement against a missing table completes the future exceptionally.
     * try {
     *     async.execute(SimpleStatement.newInstance("SELECT * FROM no_such_table")).get(); // throws ExecutionException
     * } catch (ExecutionException ex) {
     *     // ex.getCause() is the driver failure
     * }
     * }</pre>
     *
     * @param statement the configured CQL statement to execute (must not be {@code null})
     * @return a future that completes with the result set from the statement execution
     * @throws IllegalArgumentException if {@code statement} is {@code null} (enforced by the shipped executors)
     * @throws RuntimeException if the driver rejects request submission; failures after submission, including
     *         execution on a closed session, are reported by the returned future
     */
    public abstract ContinuableFuture<RS> execute(final ST statement) throws IllegalArgumentException, RuntimeException;

    /**
     * Asynchronously executes a prepared query with its parameters.
     *
     * @param cp the prepared query with parameters
     * @return a future that completes with the result set from the query execution
     * @throws IllegalArgumentException if {@code cp} is {@code null}, the CQL contains malformed or mixed parameter
     *         markers, the carried parameter count does not match the prepared statement, or a carried value is rejected when
     *         converted to its column's type (see <i>Bind Value Conversion</i> in {@link CassandraExecutorBase})
     * @throws RuntimeException if synchronous CQL preparation or parameter binding fails, or the driver rejects request
     *         submission; failures after submission are reported by the returned future
     */
    protected ContinuableFuture<RS> execute(final SP cp) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(cp, cs.cp);

        return CassandraExecutorBase.withPositionalSpParameters(() -> execute(cp.query(), cp.parameters().toArray()));
    }

    /**
     * Wraps {@code func} so that it is applied at most once: every later call returns the outcome of
     * the first call (the same result, or the same {@link Throwable} rethrown unchanged: an exception, an error, or a checked
     * throwable that is neither, thrown sneakily by {@code func}). Recursive retrieval from within the mapping
     * throws {@link IllegalStateException} before it can read a second row from the same cursor.
     *
     * <p>{@link ContinuableFuture#map} re-applies its function inside <i>every</i> {@code get()} call on the
     * returned future. The functions passed to it by this class and its subclasses (the driver 4
     * {@link AsyncCassandraExecutor} and the driver 3 {@code com.landawn.abacus.da.cassandra.v3.AsyncCassandraExecutor}) consume a
     * one-shot driver result-set cursor, so without this memoization a second {@code get()} on the same future would re-read an
     * already drained cursor and report a different result (for example an empty {@code Optional} instead of the
     * row that the first {@code get()} returned).</p>
     *
     * @param <T> the input type
     * @param <R> the result type
     * @param func the function to apply at most once
     * @return a thread-safe function that applies {@code func} on its first call and replays that outcome
     * @throws IllegalArgumentException if {@code func} is {@code null}
     */
    protected static <T, R> Throwables.Function<T, R, Exception> memoize(final Throwables.Function<? super T, ? extends R, ? extends Exception> func)
            throws IllegalArgumentException {
        return new MemoizedFunction<>(func);
    }

    private static final class MemoizedFunction<T, R> implements Throwables.Function<T, R, Exception> {
        // Setting this volatile field to null both releases captured objects and publishes the result or failure.
        private volatile Throwables.Function<? super T, ? extends R, ? extends Exception> func;
        private Thread owner;
        private CompletableFuture<Void> completion;
        private R result;
        private Throwable failure;

        MemoizedFunction(final Throwables.Function<? super T, ? extends R, ? extends Exception> func) {
            this.func = N.checkArgNotNull(func, cs.func);
        }

        @Override
        public R apply(final T t) throws Exception {
            if (func != null) {
                computeOnce(t);
            }

            if (failure instanceof final Error error) {
                throw error;
            } else if (failure instanceof final Exception exception) {
                throw exception;
            } else if (failure != null) {
                throw MemoizedFunction.<RuntimeException> sneakyThrow(failure);
            }

            return result;
        }

        private void computeOnce(final T input) throws InterruptedException {
            final CompletableFuture<Void> waitFor;

            synchronized (this) {
                if (func == null) {
                    return;
                }

                if (owner == Thread.currentThread()) {
                    throw new IllegalStateException("Recursive retrieval of a Cassandra result during mapping");
                }

                if (owner == null) {
                    owner = Thread.currentThread();
                    waitFor = null;
                } else {
                    if (completion == null) {
                        completion = new CompletableFuture<>();
                    }

                    waitFor = completion;
                }
            }

            // Mapping may block on more pages. Keep the monitor free while waiting or invoking user code,
            // and allocate a signal only when concurrent retrievals actually overlap.
            if (waitFor != null) {
                try {
                    waitFor.get();
                } catch (final InterruptedException e) {
                    // ContinuableFuture.map wraps every failure of its function in an ExecutionException. Keep the status set,
                    // or a caller that handles only InterruptedException would never learn that it was interrupted.
                    Thread.currentThread().interrupt();
                    throw e;
                } catch (final ExecutionException e) {
                    // completion is only ever completed normally with null in the finally block below.
                    throw new AssertionError(e);
                }
                return;
            }

            try {
                result = func.apply(input);
            } catch (final Throwable e) { //NOSONAR
                // A failure of any kind may have partially consumed the cursor. Replay the original cause.
                failure = e;
            } finally {
                synchronized (this) {
                    owner = null;
                    func = null;

                    if (completion != null) {
                        completion.complete(null);
                        completion = null;
                    }
                }
            }
        }

        // Rethrows a cached Throwable that is neither an Exception nor an Error unchanged, the same way func first threw it.
        @SuppressWarnings("unchecked")
        private static <E extends Throwable> E sneakyThrow(final Throwable e) throws E {
            throw (E) e;
        }
    }
}
