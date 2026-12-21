/*
 * Copyright (C) 2015 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 */

package com.landawn.abacus.da.hbase;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.RejectedExecutionException;

import org.apache.hadoop.hbase.client.Append;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Increment;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.RowMutations;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.coprocessor.Batch;
import org.apache.hadoop.hbase.ipc.CoprocessorRpcChannel;

import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;
import com.google.protobuf.Service;
import com.landawn.abacus.da.cs;
import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.ContinuableFuture;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.stream.Stream;

/**
 * Offloads blocking {@link HBaseExecutor} calls to an {@link AsyncExecutor}. The default
 * executor runs up to {@code max(64, CPU_CORES * 8)} operations at a time and queues the
 * rest. Use {@link #sync()} to access the underlying executor, including its typed mappers.
 *
 * <p>Each call submits one task. Operations can finish in any order. Reuse the returned
 * {@link ContinuableFuture} for follow-up work. Submitting an append or increment again can
 * apply the change twice. A failure in the task is reported by {@code get()} as an
 * {@link java.util.concurrent.ExecutionException}. Required-argument null checks, empty
 * family checks and task rejection happen on the submitting thread. The worker validates
 * encoded lengths, including the 127-byte family limit, before accessing the table.</p>
 *
 * <p>{@link ContinuableFuture#thenRunAsync} and {@link ContinuableFuture#thenCallAsync}
 * dispatch continuations to the same executor.
 * {@link ContinuableFuture#map(com.landawn.abacus.util.Throwables.Function)} applies its
 * function on the calling thread each time {@code get()} is invoked. A scan stream can
 * be consumed only once.</p>
 *
 * <p><b>Scan lifetime</b></p>
 * <p>The task creates a lazy stream. Opening the table and scanner, fetching rows, and
 * converting results can block the thread that consumes it. Always close the stream, even
 * if processing fails or stops early.</p>
 *
 * <p><b>Argument and connection lifetime</b></p>
 * <p>Operations capture their arguments by reference. Keep collections, byte arrays,
 * builders and native operations unchanged until the task finishes. For scans, keep them
 * unchanged until the stream is closed. The HBase client removes successful deletions from
 * a native {@code List<Delete>} on the worker thread.</p>
 *
 * <p>Wait for all tasks to finish and close all scan streams before calling
 * {@link HBaseExecutor#close()}. Closing the synchronous executor closes the shared HBase
 * connection without waiting for tasks or shutting down the async executor.</p>
 *
 * <pre>{@code
 * AsyncHBaseExecutor async = hbaseExecutor.async();
 * ContinuableFuture<User> lookup = async.get("users", AnyGet.of("user123"), User.class);
 * ContinuableFuture<Void> printed = lookup.thenRunAsync(user -> {
 *     if (user != null) {
 *         System.out.println(user);
 *     }
 * });
 *
 * AnyScan scan = AnyScan.create().withStartRow("user1").withStopRow("user2");
 * try (Stream<Result> rows = async.scan("users", scan).get()) {
 *     rows.limit(100).forEach(System.out::println);
 * }
 * printed.get();
 * }</pre>
 *
 * <p><b>Naming convention</b></p>
 * <p>Methods retain the synchronous {@link HBaseExecutor} names, including {@code get}, {@code scan},
 * {@code put}, {@code delete}, {@code append}, {@code increment}, {@code mutateRow} and {@code exists}.
 * Asynchronous results use {@link ContinuableFuture}.</p>
 *
 * @see HBaseExecutor
 * @see HBaseExecutor#async()
 * @see ContinuableFuture
 * @see AsyncExecutor
 * @see <a href="https://hbase.apache.org/devapidocs/index.html">Apache HBase Java API Documentation</a>
 * @see org.apache.hadoop.hbase.client.Table
 */
public final class AsyncHBaseExecutor {

    private final HBaseExecutor hbaseExecutor;

    private final AsyncExecutor asyncExecutor;

    /**
     * Package-private constructor. Instances are created by {@link HBaseExecutor} and obtained via
     * {@link HBaseExecutor#async()} rather than constructed directly.
     *
     * @param hbaseExecutor the synchronous executor this wrapper delegates to; must not be null
     * @param asyncExecutor the thread pool on which every operation in this wrapper is submitted;
     *                      must not be null
     * @throws IllegalArgumentException if either argument is {@code null}
     */
    AsyncHBaseExecutor(final HBaseExecutor hbaseExecutor, final AsyncExecutor asyncExecutor) throws IllegalArgumentException {
        N.checkArgNotNull(hbaseExecutor, cs.hbaseExecutor);
        N.checkArgNotNull(asyncExecutor, cs.asyncExecutor);

        this.hbaseExecutor = hbaseExecutor;
        this.asyncExecutor = asyncExecutor;
    }

    /**
     * Returns the underlying synchronous HBase executor that this async wrapper delegates to.
     *
     * <p>Every async method in this class submits a task that invokes the corresponding method on
     * the returned instance. Use this when you need to perform blocking operations directly or when
     * integrating with synchronous code paths.</p>
     *
     * <pre>{@code
     * HBaseExecutor sync = async.sync();
     * boolean present = sync.exists("users", AnyGet.of("user123"));
     * }</pre>
     *
     * @return the wrapped {@link HBaseExecutor} instance; never null
     * @see HBaseExecutor
     */
    public HBaseExecutor sync() {
        return hbaseExecutor;
    }

    /**
     * Asynchronously checks if a row exists in the specified HBase table.
     *
     * <p>This is a server-side operation that checks for row existence without transferring
     * any actual cell value to the client, making it efficient for existence checks.</p>
     *
     * <pre>{@code
     * Get get = new Get(Bytes.toBytes("user123"));
     * ContinuableFuture<Boolean> present = async.exists("users", get);
     * present.thenRunAsync(found -> System.out.println(found)).get();
     * }</pre>
     *
     * @param tableName the name of the HBase table to check
     * @param get the Get operation specifying the row (and optionally column filters) to check for existence
     * @return a {@link ContinuableFuture} that completes with {@code true} if the Get matches one or
     *         more cells, {@code false} otherwise. Wraps {@link HBaseExecutor#exists(String, Get)}.
     * @throws IllegalArgumentException if {@code tableName} or {@code get} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#exists(String, Get)
     * @see Get
     */
    public ContinuableFuture<Boolean> exists(final String tableName, final Get get)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(get, cs.get);

        return asyncExecutor.execute(() -> hbaseExecutor.exists(tableName, get));
    }

    /**
     * Asynchronously checks the existence of multiple rows in the specified HBase table.
     *
     * <p>Performs batch existence checks for multiple rows. This is a server-side operation
     * that efficiently checks for row existence without transferring data to the client.
     * The returned list will have the same order as the input list.</p>
     *
     * <pre>{@code
     * List<Get> gets = List.of(new Get(Bytes.toBytes("a")), new Get(Bytes.toBytes("b")));
     * List<Boolean> flags = async.exists("users", gets).get();
     * boolean hasB = flags.get(1);
     * }</pre>
     *
     * @param tableName the name of the HBase table to check
     * @param gets the list of Get operations specifying the rows to check
     * @return a ContinuableFuture whose value is a {@code List<Boolean>} in the same order as
     *         {@code gets}; the i-th entry is {@code true} if the i-th Get would match one or
     *         more cells, {@code false} otherwise. Wraps {@link HBaseExecutor#exists(String, List)}.
     * @throws IllegalArgumentException if {@code tableName} or {@code gets} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#exists(String, List)
     * @see Get
     */
    public ContinuableFuture<List<Boolean>> exists(final String tableName, final List<Get> gets)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(gets, cs.gets);

        return asyncExecutor.execute(() -> hbaseExecutor.exists(tableName, gets));
    }

    /**
     * Asynchronously checks if a row exists using an {@link AnyGet} operation builder.
     *
     * <p>Equivalent to {@link #exists(String, Get)} but using the fluent {@link AnyGet} wrapper,
     * which allows row keys, column families, and qualifiers to be specified without manual
     * byte-array conversion.</p>
     *
     * <pre>{@code
     * AnyGet get = AnyGet.of("user123").addColumn("info", "email");
     * boolean hasEmail = async.exists("users", get).get();
     * }</pre>
     *
     * @param tableName the name of the HBase table to check
     * @param anyGet the AnyGet operation builder specifying the row to check
     * @return a {@link ContinuableFuture} that completes with {@code true} if the row exists,
     *         {@code false} otherwise. Wraps {@link HBaseExecutor#exists(String, AnyGet)}.
     * @throws IllegalArgumentException if {@code tableName} or {@code anyGet} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#exists(String, AnyGet)
     * @see AnyGet
     */
    public ContinuableFuture<Boolean> exists(final String tableName, final AnyGet anyGet)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(anyGet, cs.anyGet);

        return asyncExecutor.execute(() -> hbaseExecutor.exists(tableName, anyGet));
    }

    /**
     * Asynchronously checks the existence of multiple rows using {@link AnyGet} operation builders.
     *
     * <p>Performs batch existence checks using a collection of AnyGet builders. The returned list
     * preserves the iteration order of {@code anyGets} so that the i-th entry corresponds to the
     * i-th AnyGet.</p>
     *
     * <pre>{@code
     * List<AnyGet> gets = List.of(AnyGet.of("a"), AnyGet.of("b"));
     * List<Boolean> flags = async.exists("users", gets).get();
     * }</pre>
     *
     * @param tableName the name of the HBase table to check
     * @param anyGets the collection of AnyGet builders specifying the rows to check
     * @return a {@link ContinuableFuture} whose value is a {@code List<Boolean>} in the iteration
     *         order of {@code anyGets}; each entry is {@code true} if the corresponding AnyGet
     *         matches one or more cells, {@code false} otherwise. Wraps
     *         {@link HBaseExecutor#exists(String, Collection)}.
     * @throws IllegalArgumentException if {@code tableName} or {@code anyGets} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#exists(String, Collection)
     * @see AnyGet
     */
    public ContinuableFuture<List<Boolean>> exists(final String tableName, final Collection<AnyGet> anyGets)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(anyGets, cs.anyGets);

        return asyncExecutor.execute(() -> hbaseExecutor.exists(tableName, anyGets));
    }

    /**
     * Asynchronously retrieves a single row from the specified HBase table.
     *
     * <p>Performs a get operation to retrieve data from a specific row. The returned {@link Result}
     * contains all cells that match the Get operation's criteria (column family and qualifier
     * specifications, time ranges, and version limits). If the row does not exist, the Result will
     * be {@linkplain Result#isEmpty() empty}.</p>
     *
     * <pre>{@code
     * Get get = new Get(Bytes.toBytes("user123"));
     * Result row = async.get("users", get).get();
     * byte[] name = row.getValue(Bytes.toBytes("info"), Bytes.toBytes("name"));
     * }</pre>
     *
     * @param tableName the name of the HBase table to retrieve from
     * @param get the Get operation specifying the row and columns to retrieve
     * @return a {@link ContinuableFuture} containing the Result object with the retrieved data
     *         (possibly empty). Wraps {@link HBaseExecutor#get(String, Get)}.
     * @throws IllegalArgumentException if {@code tableName} or {@code get} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#get(String, Get)
     * @see Get
     * @see Result
     */
    public ContinuableFuture<Result> get(final String tableName, final Get get)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(get, cs.get);

        return asyncExecutor.execute(() -> hbaseExecutor.get(tableName, get));
    }

    /**
     * Asynchronously retrieves multiple rows from the specified HBase table.
     *
     * <p>Performs batch get operations to retrieve data from multiple rows efficiently.
     * This method executes multiple Get operations in a single batch call, which is more
     * efficient than executing them individually. The returned list maintains the same
     * order as the input list.</p>
     *
     * <pre>{@code
     * List<Get> gets = List.of(new Get(Bytes.toBytes("a")), new Get(Bytes.toBytes("b")));
     * List<Result> rows = async.get("users", gets).get();
     * boolean secondMissing = rows.get(1).isEmpty();
     * }</pre>
     *
     * @param tableName the name of the HBase table to retrieve from
     * @param gets the list of Get operations specifying the rows and columns to retrieve
     * @return a ContinuableFuture whose value is a {@code List<Result>} in the same order as
     *         {@code gets}; rows that do not exist are represented by {@linkplain Result#isEmpty() empty}
     *         Result entries. Wraps {@link HBaseExecutor#get(String, List)}.
     * @throws IllegalArgumentException if {@code tableName} or {@code gets} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#get(String, List)
     * @see Get
     * @see Result
     */
    public ContinuableFuture<List<Result>> get(final String tableName, final List<Get> gets)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(gets, cs.gets);

        return asyncExecutor.execute(() -> hbaseExecutor.get(tableName, gets));
    }

    /**
     * Asynchronously retrieves a single row using an {@link AnyGet} operation builder.
     *
     * <p>Equivalent to {@link #get(String, Get)} but using the fluent {@link AnyGet} wrapper. If
     * the row does not exist, the Result will be {@linkplain Result#isEmpty() empty}.</p>
     *
     * <pre>{@code
     * AnyGet get = AnyGet.of("user123").addColumn("info", "email");
     * Result email = async.get("users", get).get();
     * }</pre>
     *
     * @param tableName the name of the HBase table to retrieve from
     * @param anyGet the AnyGet operation builder specifying the row and columns
     * @return a {@link ContinuableFuture} containing the Result object with the retrieved data
     *         (possibly empty). Wraps {@link HBaseExecutor#get(String, AnyGet)}.
     * @throws IllegalArgumentException if {@code tableName} or {@code anyGet} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#get(String, AnyGet)
     * @see AnyGet
     */
    public ContinuableFuture<Result> get(final String tableName, final AnyGet anyGet)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(anyGet, cs.anyGet);

        return asyncExecutor.execute(() -> hbaseExecutor.get(tableName, anyGet));
    }

    /**
     * Asynchronously retrieves multiple rows using {@link AnyGet} operation builders.
     *
     * <p>The returned list has the same size and order as {@code anyGets}; rows that do not exist
     * are represented by {@linkplain Result#isEmpty() empty} Result entries.</p>
     *
     * <pre>{@code
     * List<AnyGet> gets = List.of(AnyGet.of("a"), AnyGet.of("b"));
     * List<Result> rows = async.get("users", gets).get();
     * boolean firstMissing = rows.get(0).isEmpty();
     * }</pre>
     *
     * @param tableName the name of the HBase table to retrieve from
     * @param anyGets the collection of AnyGet builders specifying the rows to retrieve
     * @return a {@link ContinuableFuture} containing a list of Result objects in the iteration
     *         order of {@code anyGets}. Wraps {@link HBaseExecutor#get(String, Collection)}.
     * @throws IllegalArgumentException if {@code tableName} or {@code anyGets} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#get(String, Collection)
     * @see AnyGet
     */
    public ContinuableFuture<List<Result>> get(final String tableName, final Collection<AnyGet> anyGets)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(anyGets, cs.anyGets);

        return asyncExecutor.execute(() -> hbaseExecutor.get(tableName, anyGets));
    }

    /**
     * Asynchronously retrieves a row and converts it to the specified target type.
     *
     * <p>The {@link Result} returned by HBase is converted to {@code T} using the entity-mapping
     * facilities of {@link HBaseExecutor}. If the row does not exist, the conversion returns the
     * target type's default value (for example, {@code null} for a bean type).</p>
     *
     * <pre>{@code
     * Get get = new Get(Bytes.toBytes("user123"));
     * User user = async.get("users", get, User.class).get(); // null if the row is missing
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param tableName the name of the HBase table to retrieve from
     * @param get the Get operation specifying the row to retrieve
     * @param targetType the class to convert the result to
     * @return a {@link ContinuableFuture} containing the converted object. Wraps
     *         {@link HBaseExecutor#get(String, Get, Class)}.
     * @throws IllegalArgumentException if {@code tableName}, {@code get} or {@code targetType} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#get(String, Get, Class)
     * @see Get
     */
    public <T> ContinuableFuture<T> get(final String tableName, final Get get, final Class<T> targetType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(get, cs.get);
        N.checkArgNotNull(targetType, cs.targetType);

        return asyncExecutor.execute(() -> hbaseExecutor.get(tableName, get, targetType));
    }

    /**
     * Asynchronously retrieves multiple rows and converts them to the specified type.
     *
     * <p>Unlike {@link #get(String, List)}, rows that do not exist (empty Results) are
     * <i>skipped</i>, so the resulting list may contain fewer elements than {@code gets}
     * and does not necessarily correspond positionally to it.</p>
     *
     * <pre>{@code
     * List<Get> gets = List.of(new Get(Bytes.toBytes("a")), new Get(Bytes.toBytes("b")));
     * List<User> users = async.get("users", gets, User.class).get(); // up to two users
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param tableName the name of the HBase table to retrieve from
     * @param gets the list of Get operations specifying the rows to retrieve
     * @param targetType the class to convert each non-empty result to
     * @return a ContinuableFuture whose value is a {@code List<T>} of converted objects,
     *         with empty/missing rows skipped. Wraps {@link HBaseExecutor#get(String, List, Class)}.
     * @throws IllegalArgumentException if {@code tableName}, {@code gets} or {@code targetType} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#get(String, List, Class)
     * @see Get
     */
    public <T> ContinuableFuture<List<T>> get(final String tableName, final List<Get> gets, final Class<T> targetType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(gets, cs.gets);
        N.checkArgNotNull(targetType, cs.targetType);

        return asyncExecutor.execute(() -> hbaseExecutor.get(tableName, gets, targetType));
    }

    /**
     * Asynchronously retrieves a row using {@link AnyGet} and converts it to the specified target type.
     *
     * <p>Equivalent to {@link #get(String, Get, Class)} but using the fluent {@link AnyGet} wrapper.</p>
     *
     * <pre>{@code
     * ContinuableFuture<User> lookup = async.get("users", AnyGet.of("user123"), User.class);
     * lookup.thenRunAsync(user -> {
     *     if (user != null) {
     *         System.out.println(user);
     *     }
     * }).get();
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param tableName the name of the HBase table to retrieve from
     * @param anyGet the AnyGet operation builder specifying the row
     * @param targetType the class to convert the result to
     * @return a {@link ContinuableFuture} containing the converted object. Wraps
     *         {@link HBaseExecutor#get(String, AnyGet, Class)}.
     * @throws IllegalArgumentException if {@code tableName}, {@code anyGet} or {@code targetType} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#get(String, AnyGet, Class)
     * @see AnyGet
     */
    public <T> ContinuableFuture<T> get(final String tableName, final AnyGet anyGet, final Class<T> targetType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(anyGet, cs.anyGet);
        N.checkArgNotNull(targetType, cs.targetType);

        return asyncExecutor.execute(() -> hbaseExecutor.get(tableName, anyGet, targetType));
    }

    /**
     * Asynchronously retrieves multiple rows using AnyGet builders and converts them to the specified type.
     *
     * <p>Unlike {@link #get(String, Collection)}, rows that do not exist (empty Results) are
     * <i>skipped</i>, so the resulting list may contain fewer elements than {@code anyGets}
     * and does not necessarily correspond positionally to it.</p>
     *
     * <pre>{@code
     * List<AnyGet> gets = List.of(AnyGet.of("a"), AnyGet.of("b"));
     * List<User> users = async.get("users", gets, User.class).get(); // missing rows are omitted
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param tableName the name of the HBase table to retrieve from
     * @param anyGets the collection of AnyGet builders specifying the rows
     * @param targetType the class to convert each non-empty result to
     * @return a ContinuableFuture whose value is a {@code List<T>} of converted objects,
     *         with empty/missing rows skipped. Wraps {@link HBaseExecutor#get(String, Collection, Class)}.
     * @throws IllegalArgumentException if {@code tableName}, {@code anyGets} or {@code targetType} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#get(String, Collection, Class)
     * @see AnyGet
     */
    public <T> ContinuableFuture<List<T>> get(final String tableName, final Collection<AnyGet> anyGets, final Class<T> targetType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(anyGets, cs.anyGets);
        N.checkArgNotNull(targetType, cs.targetType);

        return asyncExecutor.execute(() -> hbaseExecutor.get(tableName, anyGets, targetType));
    }

    /**
     * Asynchronously scans the specified HBase table for all rows in a column family.
     *
     * <p>Performs a full table scan retrieving all cells from the specified column family.
     * The returned {@link ContinuableFuture} completes with a lazy {@link Stream} of {@link Result}
     * objects; the stream opens its HBase {@code ResultScanner} only when consumed.</p>
     *
     * <p><b>Important:</b> the returned Stream opens and owns an HBase scanner when consumed and must be closed
     * (e.g., via try-with-resources or by exhausting it with a terminal operation that closes it)
     * to release server-side resources. Because opening the table and scanner is deferred until the stream
     * is consumed, a malformed {@code tableName} throws {@link IllegalArgumentException} on first stream
     * consumption, {@code getTable}/{@code getScanner} {@link java.io.IOException}s throw
     * {@link com.landawn.abacus.exception.UncheckedIOException}, and row-fetch {@link java.io.IOException}s
     * inside {@code ResultScanner.iterator()} throw {@link java.io.UncheckedIOException}.</p>
     *
     * <pre>{@code
     * ContinuableFuture<Stream<Result>> future = async.scan("users", "info");
     * try (Stream<Result> rows = future.get()) {
     *     long count = rows.count(); // the scan runs on this thread
     * }
     * }</pre>
     *
     * @param tableName the name of the HBase table to scan
     * @param family the column family name to retrieve (as String). The encoded name must contain 1 to 127 bytes
     * @return a {@link ContinuableFuture} containing a {@code Stream<Result>} of all rows in the
     *         specified family. Wraps {@link HBaseExecutor#scan(String, String)}.
     * @throws IllegalArgumentException if {@code tableName} is null, or {@code family} is null or empty
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#scan(String, String)
     * @see Scan
     * @see Result
     */
    public ContinuableFuture<Stream<Result>> scan(final String tableName, final String family)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotEmpty(family, cs.family);

        return asyncExecutor.execute(() -> hbaseExecutor.scan(tableName, family));
    }

    /**
     * Asynchronously scans the specified HBase table for all rows with a specific column.
     *
     * <p>Performs a full table scan retrieving only the specified column (family:qualifier). This
     * is more efficient than scanning the entire family when only specific columns are needed.</p>
     *
     * <p><b>Important:</b> the returned Stream opens and owns an HBase scanner when consumed and must be closed
     * after use to release server-side resources. Because opening the table and scanner is deferred until the
     * stream is consumed, a malformed {@code tableName} throws {@link IllegalArgumentException} on first stream
     * consumption, {@code getTable}/{@code getScanner} {@link java.io.IOException}s throw
     * {@link com.landawn.abacus.exception.UncheckedIOException}, and row-fetch {@link java.io.IOException}s
     * inside {@code ResultScanner.iterator()} throw {@link java.io.UncheckedIOException}.</p>
     *
     * <pre>{@code
     * ContinuableFuture<Long> count = async.scan("users", "info", "name").thenCallAsync(rows -> {
     *     try (rows) {
     *         return rows.count(); // the scan runs on the async executor
     *     }
     * });
     * long usersWithNames = count.get();
     * }</pre>
     *
     * @param tableName the name of the HBase table to scan
     * @param family the column family name (as String). The encoded name must contain 1 to 127 bytes
     * @param qualifier the column qualifier name (as String)
     * @return a {@link ContinuableFuture} containing a {@code Stream<Result>} for the specified
     *         column. Wraps {@link HBaseExecutor#scan(String, String, String)}.
     * @throws IllegalArgumentException if {@code tableName} is null, or {@code family} is null or empty
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#scan(String, String, String)
     * @see Scan
     * @see Result
     */
    public ContinuableFuture<Stream<Result>> scan(final String tableName, final String family, final String qualifier)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotEmpty(family, cs.family);

        return asyncExecutor.execute(() -> hbaseExecutor.scan(tableName, family, qualifier));
    }

    /**
     * Asynchronously scans the specified HBase table for all rows in a column family, using a
     * byte-array family identifier.
     *
     * <p>Performs a full table scan retrieving all cells from the specified column family. The
     * byte-array variant avoids string-to-bytes conversion when the bytes are already available.</p>
     *
     * <p><b>Important:</b> the returned Stream opens and owns an HBase scanner when consumed and must be closed
     * after use.</p>
     *
     * <pre>{@code
     * byte[] family = Bytes.toBytes("info");
     * try (Stream<Result> rows = async.scan("users", family).get()) {
     *     rows.limit(10).forEach(System.out::println);
     * }
     * }</pre>
     *
     * @param tableName the name of the HBase table to scan
     * @param family the column family name as a byte array. The encoded name must contain 1 to 127 bytes
     * @return a {@link ContinuableFuture} containing a {@code Stream<Result>} from the scan. Wraps
     *         {@link HBaseExecutor#scan(String, byte[])}.
     * @throws IllegalArgumentException if {@code tableName} is null, or {@code family} is null or empty
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#scan(String, byte[])
     * @see Scan
     * @see Result
     */
    public ContinuableFuture<Stream<Result>> scan(final String tableName, final byte[] family)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotEmpty(family, cs.family);

        return asyncExecutor.execute(() -> hbaseExecutor.scan(tableName, family));
    }

    /**
     * Asynchronously scans the specified HBase table for all rows with a specific column, using
     * byte-array identifiers.
     *
     * <p>Performs a full table scan retrieving only the specified column (family:qualifier). The
     * byte-array variant avoids string-to-bytes conversion when the bytes are already available.</p>
     *
     * <p><b>Important:</b> the returned Stream opens and owns an HBase scanner when consumed and must be closed
     * after use.</p>
     *
     * <pre>{@code
     * byte[] family = Bytes.toBytes("info");
     * byte[] qualifier = Bytes.toBytes("name");
     * try (Stream<Result> rows = async.scan("users", family, qualifier).get()) {
     *     long count = rows.count();
     * }
     * }</pre>
     *
     * @param tableName the name of the HBase table to scan
     * @param family the column family name as a byte array. The encoded name must contain 1 to 127 bytes
     * @param qualifier the column qualifier name as a byte array
     * @return a {@link ContinuableFuture} containing a {@code Stream<Result>} for the specified
     *         column. Wraps {@link HBaseExecutor#scan(String, byte[], byte[])}.
     * @throws IllegalArgumentException if {@code tableName} is null, or {@code family} is null or empty
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#scan(String, byte[], byte[])
     * @see Scan
     * @see Result
     */
    public ContinuableFuture<Stream<Result>> scan(final String tableName, final byte[] family, final byte[] qualifier)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotEmpty(family, cs.family);

        return asyncExecutor.execute(() -> hbaseExecutor.scan(tableName, family, qualifier));
    }

    /**
     * Asynchronously scans the specified HBase table using a fluent {@link AnyScan} builder.
     *
     * <p>Performs a table scan with the criteria specified in the AnyScan builder, which exposes
     * a fluent API for configuring start/stop rows, filters, column families, time ranges, and
     * result limits.</p>
     *
     * <p><b>Important:</b> the returned Stream opens and owns an HBase scanner when consumed and must be closed
     * after use.</p>
     *
     * <pre>{@code
     * AnyScan scan = AnyScan.create().withStartRow("user1").withStopRow("user9").setLimit(100);
     * try (Stream<Result> rows = async.scan("users", scan).get()) {
     *     List<Result> page = rows.toList();
     * }
     * }</pre>
     *
     * @param tableName the name of the HBase table to scan
     * @param anyScan the AnyScan builder specifying scan criteria
     * @return a {@link ContinuableFuture} containing a {@code Stream<Result>} matching the scan
     *         criteria. Wraps {@link HBaseExecutor#scan(String, AnyScan)}.
     * @throws IllegalArgumentException if {@code tableName} or {@code anyScan} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#scan(String, AnyScan)
     * @see AnyScan
     * @see Result
     */
    public ContinuableFuture<Stream<Result>> scan(final String tableName, final AnyScan anyScan)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(anyScan, cs.anyScan);

        return asyncExecutor.execute(() -> hbaseExecutor.scan(tableName, anyScan));
    }

    /**
     * Asynchronously scans the specified HBase table using a native HBase {@link Scan} object.
     *
     * <p>Performs a table scan with the criteria specified in the HBase {@link Scan} object,
     * providing direct access to all HBase scan capabilities including filters, column selection,
     * time ranges, caching, and batching.</p>
     *
     * <p><b>Important:</b> the returned Stream opens and owns an HBase scanner when consumed and must be closed
     * after use.</p>
     *
     * <pre>{@code
     * Scan scan = new Scan().withStartRow(Bytes.toBytes("user1")).setCaching(500);
     * try (Stream<Result> rows = async.scan("users", scan).get()) {
     *     rows.forEach(System.out::println);
     * }
     * }</pre>
     *
     * @param tableName the name of the HBase table to scan
     * @param scan the HBase Scan object specifying scan criteria
     * @return a {@link ContinuableFuture} containing a {@code Stream<Result>} matching the scan
     *         criteria. Wraps {@link HBaseExecutor#scan(String, Scan)}.
     * @throws IllegalArgumentException if {@code tableName} or {@code scan} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#scan(String, Scan)
     * @see Scan
     * @see Result
     */
    public ContinuableFuture<Stream<Result>> scan(final String tableName, final Scan scan)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(scan, cs.scan);

        return asyncExecutor.execute(() -> hbaseExecutor.scan(tableName, scan));
    }

    /**
     * Asynchronously scans the table and converts each Result to the specified target type.
     *
     * <p>Performs a full table scan of the specified column family and automatically converts each
     * {@link Result} to {@code T} using {@link HBaseExecutor}'s entity-mapping facilities.</p>
     *
     * <p><b>Important:</b> the returned Stream opens and owns an HBase scanner when consumed and must be closed
     * after use. Because opening the table and scanner is deferred until the stream is consumed, a malformed
     * {@code tableName} throws {@link IllegalArgumentException} on first stream consumption,
     * {@code getTable}/{@code getScanner} {@link java.io.IOException}s throw
     * {@link com.landawn.abacus.exception.UncheckedIOException}, and row-fetch {@link java.io.IOException}s
     * inside {@code ResultScanner.iterator()} throw {@link java.io.UncheckedIOException}.</p>
     *
     * <pre>{@code
     * async.scan("users", "info", User.class).thenRunAsync(users -> {
     *     try (users) {
     *         users.forEach(System.out::println);
     *     }
     * }).get();
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param tableName the name of the HBase table to scan
     * @param family the column family name (as String). The encoded name must contain 1 to 127 bytes
     * @param targetType the class to convert each result to
     * @return a {@link ContinuableFuture} containing a {@code Stream<T>} of converted objects.
     *         Wraps {@link HBaseExecutor#scan(String, String, Class)}.
     * @throws IllegalArgumentException if {@code tableName} or {@code targetType} is null, or {@code family} is null or empty
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#scan(String, String, Class)
     * @see Scan
     */
    public <T> ContinuableFuture<Stream<T>> scan(final String tableName, final String family, final Class<T> targetType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotEmpty(family, cs.family);
        N.checkArgNotNull(targetType, cs.targetType);

        return asyncExecutor.execute(() -> hbaseExecutor.scan(tableName, family, targetType));
    }

    /**
     * Asynchronously scans the table for a specific column and converts each Result to the
     * specified target type.
     *
     * <p>Performs a full table scan retrieving only the specified column (family:qualifier) and
     * automatically converts each Result to {@code T}. This is efficient when each row maps to a
     * single value.</p>
     *
     * <p><b>Important:</b> the returned Stream opens and owns an HBase scanner when consumed and must be closed
     * after use.</p>
     *
     * <pre>{@code
     * try (Stream<String> names = async.scan("users", "info", "name", String.class).get()) {
     *     List<String> firstTen = names.limit(10).toList();
     * }
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param tableName the name of the HBase table to scan
     * @param family the column family name (as String). The encoded name must contain 1 to 127 bytes
     * @param qualifier the column qualifier name (as String)
     * @param targetType the class to convert each result to
     * @return a {@link ContinuableFuture} containing a {@code Stream<T>} of converted objects.
     *         Wraps {@link HBaseExecutor#scan(String, String, String, Class)}.
     * @throws IllegalArgumentException if {@code tableName} or {@code targetType} is null, or {@code family} is null or empty
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#scan(String, String, String, Class)
     * @see Scan
     */
    public <T> ContinuableFuture<Stream<T>> scan(final String tableName, final String family, final String qualifier, final Class<T> targetType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotEmpty(family, cs.family);
        N.checkArgNotNull(targetType, cs.targetType);

        return asyncExecutor.execute(() -> hbaseExecutor.scan(tableName, family, qualifier, targetType));
    }

    /**
     * Asynchronously scans the table and converts each Result to the specified target type, using
     * a byte-array family identifier.
     *
     * <p>The byte-array variant avoids string-to-bytes conversion when the bytes are already
     * available.</p>
     *
     * <p><b>Important:</b> the returned Stream opens and owns an HBase scanner when consumed and must be closed
     * after use.</p>
     *
     * <pre>{@code
     * byte[] family = Bytes.toBytes("info");
     * try (Stream<User> users = async.scan("users", family, User.class).get()) {
     *     List<User> firstTen = users.limit(10).toList();
     * }
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param tableName the name of the HBase table to scan
     * @param family the column family name as a byte array. The encoded name must contain 1 to 127 bytes
     * @param targetType the class to convert each result to
     * @return a {@link ContinuableFuture} containing a {@code Stream<T>} of converted objects.
     *         Wraps {@link HBaseExecutor#scan(String, byte[], Class)}.
     * @throws IllegalArgumentException if {@code tableName} or {@code targetType} is null, or {@code family} is null or empty
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#scan(String, byte[], Class)
     * @see Scan
     */
    public <T> ContinuableFuture<Stream<T>> scan(final String tableName, final byte[] family, final Class<T> targetType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotEmpty(family, cs.family);
        N.checkArgNotNull(targetType, cs.targetType);

        return asyncExecutor.execute(() -> hbaseExecutor.scan(tableName, family, targetType));
    }

    /**
     * Asynchronously scans the table for a specific column and converts each Result to the
     * specified target type, using byte-array identifiers.
     *
     * <p>The byte-array variant avoids string-to-bytes conversion when the bytes are already
     * available.</p>
     *
     * <p><b>Important:</b> the returned Stream opens and owns an HBase scanner when consumed and must be closed
     * after use.</p>
     *
     * <pre>{@code
     * byte[] family = Bytes.toBytes("info");
     * byte[] qualifier = Bytes.toBytes("name");
     * try (Stream<String> names = async.scan("users", family, qualifier, String.class).get()) {
     *     names.forEach(System.out::println);
     * }
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param tableName the name of the HBase table to scan
     * @param family the column family name as a byte array. The encoded name must contain 1 to 127 bytes
     * @param qualifier the column qualifier name as a byte array
     * @param targetType the class to convert each result to
     * @return a {@link ContinuableFuture} containing a {@code Stream<T>} of converted objects.
     *         Wraps {@link HBaseExecutor#scan(String, byte[], byte[], Class)}.
     * @throws IllegalArgumentException if {@code tableName} or {@code targetType} is null, or {@code family} is null or empty
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#scan(String, byte[], byte[], Class)
     * @see Scan
     */
    public <T> ContinuableFuture<Stream<T>> scan(final String tableName, final byte[] family, final byte[] qualifier, final Class<T> targetType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotEmpty(family, cs.family);
        N.checkArgNotNull(targetType, cs.targetType);

        return asyncExecutor.execute(() -> hbaseExecutor.scan(tableName, family, qualifier, targetType));
    }

    /**
     * Asynchronously scans the table using a fluent {@link AnyScan} builder and converts each
     * Result to the specified target type.
     *
     * <p>Combines the flexibility of {@link AnyScan} configuration (start/stop rows, filters,
     * column families, time ranges, limits) with automatic object mapping. As in
     * {@link HBaseExecutor#scan(String, AnyScan, Class)}, empty results, including cursor-only progress
     * notifications, are omitted, and when partial results or batching are enabled on the scan, each
     * partial {@link Result} is converted independently (one object per fragment, not per row).</p>
     *
     * <p><b>Important:</b> the returned Stream opens and owns an HBase scanner when consumed and must be closed
     * after use.</p>
     *
     * <pre>{@code
     * AnyScan scan = AnyScan.create().withStartRow("user1").setLimit(50);
     * try (Stream<User> users = async.scan("users", scan, User.class).get()) {
     *     List<User> page = users.toList();
     * }
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param tableName the name of the HBase table to scan
     * @param anyScan the AnyScan builder specifying scan criteria
     * @param targetType the class to convert each result to
     * @return a {@link ContinuableFuture} containing a {@code Stream<T>} of converted objects.
     *         Wraps {@link HBaseExecutor#scan(String, AnyScan, Class)}.
     * @throws IllegalArgumentException if {@code tableName}, {@code anyScan} or {@code targetType} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#scan(String, AnyScan, Class)
     * @see AnyScan
     */
    public <T> ContinuableFuture<Stream<T>> scan(final String tableName, final AnyScan anyScan, final Class<T> targetType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(anyScan, cs.anyScan);
        N.checkArgNotNull(targetType, cs.targetType);

        return asyncExecutor.execute(() -> hbaseExecutor.scan(tableName, anyScan, targetType));
    }

    /**
     * Asynchronously scans the table using a native HBase {@link Scan} object and converts each
     * Result to the specified target type.
     *
     * <p>Provides full access to HBase scan capabilities (filters, column selection, time ranges,
     * caching, batching) combined with automatic object mapping. As in
     * {@link HBaseExecutor#scan(String, Scan, Class)}, empty results, including cursor-only progress
     * notifications, are omitted, and when partial results or batching are enabled on the scan, each
     * partial {@link Result} is converted independently (one object per fragment, not per row).</p>
     *
     * <p><b>Important:</b> the returned Stream opens and owns an HBase scanner when consumed and must be closed
     * after use.</p>
     *
     * <pre>{@code
     * Scan scan = new Scan().withStartRow(Bytes.toBytes("user1")).setCaching(500);
     * try (Stream<User> users = async.scan("users", scan, User.class).get()) {
     *     users.forEach(System.out::println);
     * }
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param tableName the name of the HBase table to scan
     * @param scan the HBase Scan object specifying scan criteria
     * @param targetType the class to convert each result to
     * @return a {@link ContinuableFuture} containing a {@code Stream<T>} of converted objects.
     *         Wraps {@link HBaseExecutor#scan(String, Scan, Class)}.
     * @throws IllegalArgumentException if {@code tableName}, {@code scan} or {@code targetType} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#scan(String, Scan, Class)
     * @see Scan
     */
    public <T> ContinuableFuture<Stream<T>> scan(final String tableName, final Scan scan, final Class<T> targetType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(scan, cs.scan);
        N.checkArgNotNull(targetType, cs.targetType);

        return asyncExecutor.execute(() -> hbaseExecutor.scan(tableName, scan, targetType));
    }

    /**
     * Asynchronously inserts or updates a single row in the specified HBase table.
     *
     * <p>Performs a put operation that stores cells from the {@link Put} object into HBase. Cells
     * are written per (row, family, qualifier, timestamp) tuple: an explicit-timestamp cell with
     * the same key as an existing cell overwrites it, while cells with different timestamps
     * produce additional versions (subject to the column family's {@code VERSIONS} setting). The
     * returned {@link ContinuableFuture} completes with {@code null} when the operation finishes
     * successfully.</p>
     *
     * <pre>{@code
     * Put put = new Put(Bytes.toBytes("user123"));
     * put.addColumn(Bytes.toBytes("info"), Bytes.toBytes("name"), Bytes.toBytes("John"));
     * ContinuableFuture<Void> saved = async.put("users", put);
     * saved.thenRunAsync(() -> System.out.println("Put complete")).get();
     * }</pre>
     *
     * @param tableName the name of the HBase table to put data into
     * @param put the Put operation containing the row key and cells to store
     * @return a {@link ContinuableFuture} that completes with {@code null} when the put operation
     *         finishes. Wraps {@link HBaseExecutor#put(String, Put)}.
     * @throws IllegalArgumentException if {@code tableName} or {@code put} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#put(String, Put)
     * @see Put
     */
    public ContinuableFuture<Void> put(final String tableName, final Put put)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(put, cs.put);

        return asyncExecutor.execute(() -> {
            hbaseExecutor.put(tableName, put);

            return null;
        });
    }

    /**
     * Asynchronously inserts or updates multiple rows in the specified HBase table.
     *
     * <p>Performs batch put operations to efficiently store multiple rows. The same per-cell
     * overwrite-vs-version semantics described for {@link #put(String, Put)} apply to each
     * individual Put in the list. The returned {@link ContinuableFuture} completes with
     * {@code null} when all put operations finish successfully.</p>
     *
     * <pre>{@code
     * byte[] family = Bytes.toBytes("info");
     * byte[] name = Bytes.toBytes("name");
     * List<Put> puts = List.of(
     *         new Put(Bytes.toBytes("user1")).addColumn(family, name, Bytes.toBytes("Alice")),
     *         new Put(Bytes.toBytes("user2")).addColumn(family, name, Bytes.toBytes("Bob")));
     * async.put("users", puts).get();
     * }</pre>
     *
     * @param tableName the name of the HBase table to put data into
     * @param puts the list of Put operations to execute
     * @return a {@link ContinuableFuture} that completes with {@code null} when all put operations
     *         finish. Wraps {@link HBaseExecutor#put(String, List)}.
     * @throws IllegalArgumentException if {@code tableName} or {@code puts} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#put(String, List)
     * @see Put
     */
    public ContinuableFuture<Void> put(final String tableName, final List<Put> puts)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(puts, cs.puts);

        return asyncExecutor.execute(() -> {
            hbaseExecutor.put(tableName, puts);

            return null;
        });
    }

    /**
     * Asynchronously inserts or updates a single row using a fluent {@link AnyPut} builder.
     *
     * <p>Equivalent to {@link #put(String, Put)} but using the fluent {@link AnyPut} wrapper. See
     * that method for the per-cell overwrite-vs-version semantics. The returned
     * {@link ContinuableFuture} completes with {@code null} when the operation finishes.</p>
     *
     * <pre>{@code
     * AnyPut put = AnyPut.of("user123").addColumn("info", "name", "John");
     * async.put("users", put).get();
     * }</pre>
     *
     * @param tableName the name of the HBase table to put data into
     * @param anyPut the AnyPut builder specifying the row and cells to store
     * @return a {@link ContinuableFuture} that completes with {@code null} when the put operation
     *         finishes. Wraps {@link HBaseExecutor#put(String, AnyPut)}.
     * @throws IllegalArgumentException if {@code tableName} or {@code anyPut} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#put(String, AnyPut)
     * @see AnyPut
     */
    public ContinuableFuture<Void> put(final String tableName, final AnyPut anyPut)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(anyPut, cs.anyPut);

        return asyncExecutor.execute(() -> {
            hbaseExecutor.put(tableName, anyPut);

            return null;
        });
    }

    /**
     * Asynchronously inserts or updates multiple rows using {@link AnyPut} builders.
     *
     * <p>Performs batch put operations using a collection of AnyPut builders. The same per-cell
     * overwrite-vs-version semantics described for {@link #put(String, Put)} apply to each
     * individual AnyPut. The returned {@link ContinuableFuture} completes with {@code null} when
     * all put operations finish successfully.</p>
     *
     * <pre>{@code
     * List<AnyPut> puts = List.of(
     *         AnyPut.of("user1").addColumn("info", "name", "Alice"),
     *         AnyPut.of("user2").addColumn("info", "name", "Bob"));
     * async.put("users", puts).get();
     * }</pre>
     *
     * @param tableName the name of the HBase table to put data into
     * @param anyPuts the collection of AnyPut builders specifying the rows to store
     * @return a {@link ContinuableFuture} that completes with {@code null} when all put operations
     *         finish. Wraps {@link HBaseExecutor#put(String, Collection)}.
     * @throws IllegalArgumentException if {@code tableName} or {@code anyPuts} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#put(String, Collection)
     * @see AnyPut
     */
    public ContinuableFuture<Void> put(final String tableName, final Collection<AnyPut> anyPuts)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(anyPuts, cs.anyPuts);

        return asyncExecutor.execute(() -> {
            hbaseExecutor.put(tableName, anyPuts);

            return null;
        });
    }

    /**
     * Asynchronously deletes a row, column family, column, or specific cell version from the
     * specified HBase table.
     *
     * <p>The granularity of the delete is determined by the {@link Delete} object: it may target
     * an entire row, specific column families, specific qualifiers, or individual versions. The
     * returned {@link ContinuableFuture} completes with {@code null} when the operation finishes.</p>
     *
     * <pre>{@code
     * Delete delete = new Delete(Bytes.toBytes("user123"));
     * delete.addColumns(Bytes.toBytes("info"), Bytes.toBytes("oldEmail"));
     * async.delete("users", delete).get(); // remove all versions of info:oldEmail
     * }</pre>
     *
     * @param tableName the name of the HBase table to delete from
     * @param delete the Delete operation specifying the row and cells to delete
     * @return a {@link ContinuableFuture} that completes with {@code null} when the delete
     *         operation finishes. Wraps {@link HBaseExecutor#delete(String, Delete)}.
     * @throws IllegalArgumentException if {@code tableName} or {@code delete} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#delete(String, Delete)
     * @see Delete
     */
    public ContinuableFuture<Void> delete(final String tableName, final Delete delete)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(delete, cs.delete);

        return asyncExecutor.execute(() -> {
            hbaseExecutor.delete(tableName, delete);

            return null;
        });
    }

    /**
     * Asynchronously deletes multiple rows or cells from the specified HBase table.
     *
     * <p>Performs batch delete operations to efficiently remove multiple rows or cells. The
     * returned {@link ContinuableFuture} completes with {@code null} when all delete operations
     * finish successfully.</p>
     *
     * <p>{@code deletes} is handed to {@link HBaseExecutor#delete(String, List)} as-is, and the HBase
     * client <em>modifies</em> it on the worker thread: every successfully applied delete is removed,
     * so once the future completes (also when it fails) the list holds only the deletes that were not
     * applied. Pass a modifiable list such as a {@link java.util.ArrayList}, and do not read or modify
     * it until the future completes; with an unmodifiable list ({@code Arrays.asList(...)},
     * {@code List.of(...)}, {@code N.asList(...)}) the deletes are applied and the future then fails
     * with an {@link UnsupportedOperationException} wrapped in an {@code ExecutionException}.</p>
     *
     * <pre>{@code
     * List<Delete> pending = new ArrayList<>();
     * pending.add(new Delete(Bytes.toBytes("user1")));
     * pending.add(new Delete(Bytes.toBytes("user2")));
     * async.delete("users", pending).get(); // HBase removes successful entries from pending
     * }</pre>
     *
     * @param tableName the name of the HBase table to delete from
     * @param deletes the modifiable list of Delete operations to execute; successfully applied deletes
     *        are removed from it by the HBase client
     * @return a {@link ContinuableFuture} that completes with {@code null} when all delete
     *         operations finish. Wraps {@link HBaseExecutor#delete(String, List)}.
     * @throws IllegalArgumentException if {@code tableName} or {@code deletes} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#delete(String, List)
     * @see Delete
     */
    public ContinuableFuture<Void> delete(final String tableName, final List<Delete> deletes)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(deletes, cs.deletes);

        return asyncExecutor.execute(() -> {
            hbaseExecutor.delete(tableName, deletes);

            return null;
        });
    }

    /**
     * Asynchronously deletes a row, column family, column, or specific cell version using a
     * fluent {@link AnyDelete} builder.
     *
     * <p>Equivalent to {@link #delete(String, Delete)} but using the fluent {@link AnyDelete}
     * wrapper. The returned {@link ContinuableFuture} completes with {@code null} when the
     * operation finishes.</p>
     *
     * <pre>{@code
     * AnyDelete delete = AnyDelete.of("user123").addColumn("info", "email");
     * async.delete("users", delete).get(); // remove only the latest version
     * }</pre>
     *
     * @param tableName the name of the HBase table to delete from
     * @param anyDelete the AnyDelete builder specifying the row and cells to delete
     * @return a {@link ContinuableFuture} that completes with {@code null} when the delete
     *         operation finishes. Wraps {@link HBaseExecutor#delete(String, AnyDelete)}.
     * @throws IllegalArgumentException if {@code tableName} or {@code anyDelete} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#delete(String, AnyDelete)
     * @see AnyDelete
     */
    public ContinuableFuture<Void> delete(final String tableName, final AnyDelete anyDelete)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(anyDelete, cs.anyDelete);

        return asyncExecutor.execute(() -> {
            hbaseExecutor.delete(tableName, anyDelete);

            return null;
        });
    }

    /**
     * Asynchronously deletes multiple rows or cells using {@link AnyDelete} builders.
     *
     * <p>Performs batch delete operations using a collection of {@link AnyDelete} builders. The
     * returned {@link ContinuableFuture} completes with {@code null} when all delete operations
     * finish successfully.</p>
     *
     * <pre>{@code
     * List<AnyDelete> deletes = List.of(AnyDelete.of("user1"), AnyDelete.of("user2").addColumns("info", "email"));
     * async.delete("users", deletes).get(); // the original list stays intact
     * }</pre>
     *
     * @param tableName the name of the HBase table to delete from
     * @param anyDeletes the collection of AnyDelete builders specifying the rows to delete
     * @return a {@link ContinuableFuture} that completes with {@code null} when all delete
     *         operations finish. Wraps {@link HBaseExecutor#delete(String, Collection)}.
     * @throws IllegalArgumentException if {@code tableName} or {@code anyDeletes} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#delete(String, Collection)
     * @see AnyDelete
     */
    public ContinuableFuture<Void> delete(final String tableName, final Collection<AnyDelete> anyDeletes)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(anyDeletes, cs.anyDeletes);

        return asyncExecutor.execute(() -> {
            hbaseExecutor.delete(tableName, anyDeletes);

            return null;
        });
    }

    /**
     * Asynchronously performs atomic mutations on a single row using a fluent {@link AnyRowMutations}
     * builder.
     *
     * <p>Executes multiple mutations (puts and/or deletes) on a single row atomically. All
     * mutations target the same row key and either all succeed or all fail, ensuring per-row
     * consistency. The returned {@link ContinuableFuture} completes with {@code null} when the
     * operation finishes.</p>
     *
     * <pre>{@code
     * AnyRowMutations changes = AnyRowMutations.of("user123")
     *         .add(AnyPut.of("user123").addColumn("info", "name", "John").val())
     *         .add(AnyDelete.of("user123").addColumns("info", "oldEmail").val());
     * async.mutateRow("users", changes).get();
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param rm the AnyRowMutations builder containing the atomic mutations
     * @return a {@link ContinuableFuture} that completes with {@code null} when the mutations
     *         finish. Wraps {@link HBaseExecutor#mutateRow(String, AnyRowMutations)}.
     * @throws IllegalArgumentException if {@code tableName} or {@code rm} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#mutateRow(String, AnyRowMutations)
     * @see AnyRowMutations
     */
    public ContinuableFuture<Void> mutateRow(final String tableName, final AnyRowMutations rm)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(rm, cs.rm);

        return asyncExecutor.execute(() -> {
            hbaseExecutor.mutateRow(tableName, rm);

            return null;
        });
    }

    /**
     * Asynchronously performs atomic mutations on a single row using a native {@link RowMutations}
     * object.
     *
     * <p>Executes multiple mutations (puts and/or deletes) on a single row atomically using the
     * HBase native {@link RowMutations} API. All mutations target the same row key and either all
     * succeed or all fail. The returned {@link ContinuableFuture} completes with {@code null} when
     * the operation finishes.</p>
     *
     * <pre>{@code
     * byte[] row = Bytes.toBytes("user123");
     * byte[] family = Bytes.toBytes("info");
     * RowMutations changes = new RowMutations(row);
     * changes.add(new Put(row).addColumn(family, Bytes.toBytes("name"), Bytes.toBytes("John")));
     * changes.add(new Delete(row).addColumns(family, Bytes.toBytes("oldEmail")));
     * async.mutateRow("users", changes).get();
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param rm the RowMutations object containing the atomic mutations
     * @return a {@link ContinuableFuture} that completes with {@code null} when the mutations
     *         finish. Wraps {@link HBaseExecutor#mutateRow(String, RowMutations)}.
     * @throws IllegalArgumentException if {@code tableName} or {@code rm} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#mutateRow(String, RowMutations)
     * @see RowMutations
     */
    public ContinuableFuture<Void> mutateRow(final String tableName, final RowMutations rm)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(rm, cs.rm);

        return asyncExecutor.execute(() -> {
            hbaseExecutor.mutateRow(tableName, rm);

            return null;
        });
    }

    /**
     * Asynchronously appends data to one or more columns in a row using a fluent {@link AnyAppend}
     * builder.
     *
     * <p>Atomically concatenates the supplied bytes to the end of each targeted cell's existing
     * value. If a target cell does not yet exist, it is created with the supplied value. This is
     * useful for maintaining log-like columns. With the default return-results setting, the
     * {@link ContinuableFuture} completes with a {@link Result} containing the new (post-append)
     * cell values. If return-results is disabled, HBase may return {@code null}.</p>
     *
     * <pre>{@code
     * AnyAppend append = AnyAppend.of("user123").addColumn("info", "log", "Entry1");
     * Result updated = async.append("users", append).get();
     * byte[] log = updated.getValue(Bytes.toBytes("info"), Bytes.toBytes("log"));
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param append the AnyAppend builder specifying the row and values to append
     * @return a {@link ContinuableFuture} containing post-append values when return-results is
     *         enabled; it may contain {@code null} when disabled. Wraps
     *         {@link HBaseExecutor#append(String, AnyAppend)}.
     * @throws IllegalArgumentException if {@code tableName} or {@code append} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#append(String, AnyAppend)
     * @see AnyAppend
     * @see Result
     */
    public ContinuableFuture<Result> append(final String tableName, final AnyAppend append)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(append, cs.append);

        return asyncExecutor.execute(() -> hbaseExecutor.append(tableName, append));
    }

    /**
     * Asynchronously appends data to one or more columns in a row using a native {@link Append}
     * object.
     *
     * <p>Atomically concatenates the supplied bytes to the end of each targeted cell's existing
     * value via the HBase native {@link Append} API. If a target cell does not yet exist, it is
     * created with the supplied value. With return-results enabled (the default), the returned
     * {@link ContinuableFuture} completes with the new values; HBase may return {@code null} when
     * {@link Append#setReturnResults(boolean)} is set to {@code false}.</p>
     *
     * <pre>{@code
     * Append append = new Append(Bytes.toBytes("user123"));
     * append.addColumn(Bytes.toBytes("info"), Bytes.toBytes("log"), Bytes.toBytes("Entry1"));
     * ContinuableFuture<Result> updated = async.append("users", append);
     * updated.thenRunAsync(result -> System.out.println(result)).get();
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param append the Append object specifying the row and values to append
     * @return a {@link ContinuableFuture} containing post-append values when return-results is
     *         enabled; it may contain {@code null} when disabled. Wraps
     *         {@link HBaseExecutor#append(String, Append)}.
     * @throws IllegalArgumentException if {@code tableName} or {@code append} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#append(String, Append)
     * @see Append
     * @see Result
     */
    public ContinuableFuture<Result> append(final String tableName, final Append append)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(append, cs.append);

        return asyncExecutor.execute(() -> hbaseExecutor.append(tableName, append));
    }

    /**
     * Asynchronously increments column values in a row using a fluent {@link AnyIncrement}
     * builder.
     *
     * <p>Atomically increments one or more long-valued cells by the specified amounts. This is
     * ideal for maintaining counters without race conditions. If a target cell does not yet exist,
     * it is initialised to the increment amount. With return-results enabled (the default), the
     * returned {@link ContinuableFuture} contains the post-increment cell values; callers that
     * disable return-results must not rely on its value. The cells must hold 8-byte long counters, not the decimal text
     * {@code put} and entity mapping write for a number (see {@link HBaseExecutor#increment(String, Increment)}).</p>
     *
     * <pre>{@code
     * AnyIncrement increment = AnyIncrement.of("user123").addColumn("stats", "loginCount", 1);
     * Result updated = async.increment("users", increment).get();
     * long count = Bytes.toLong(updated.getValue(Bytes.toBytes("stats"), Bytes.toBytes("loginCount")));
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param increment the AnyIncrement builder specifying the row and increment amounts
     * @return a {@link ContinuableFuture} containing post-increment values when return-results is
     *         enabled; callers that disable return-results must not rely on its value. Wraps
     *         {@link HBaseExecutor#increment(String, AnyIncrement)}.
     * @throws IllegalArgumentException if {@code tableName} or {@code increment} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#increment(String, AnyIncrement)
     * @see AnyIncrement
     * @see Result
     */
    public ContinuableFuture<Result> increment(final String tableName, final AnyIncrement increment)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(increment, cs.increment);

        return asyncExecutor.execute(() -> hbaseExecutor.increment(tableName, increment));
    }

    /**
     * Asynchronously increments column values in a row using a native {@link Increment} object.
     *
     * <p>Atomically increments one or more long-valued cells by the specified amounts using the
     * HBase native {@link Increment} API. If a target cell does not yet exist, it is initialised
     * to the increment amount. With return-results enabled (the default), the returned
     * {@link ContinuableFuture} contains the post-increment cell values; callers that set
     * {@link Increment#setReturnResults(boolean)} to {@code false} must not rely on its value. The cells must hold 8-byte long
     * counters, not the decimal text {@code put} and entity mapping write for a number (see
     * {@link HBaseExecutor#increment(String, Increment)}).</p>
     *
     * <pre>{@code
     * byte[] family = Bytes.toBytes("stats");
     * byte[] qualifier = Bytes.toBytes("loginCount");
     * Increment increment = new Increment(Bytes.toBytes("user123")).addColumn(family, qualifier, 1L);
     * Result updated = async.increment("users", increment).get();
     * long count = Bytes.toLong(updated.getValue(family, qualifier));
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param increment the Increment object specifying the row and increment amounts
     * @return a {@link ContinuableFuture} containing post-increment values when return-results is
     *         enabled; callers that disable return-results must not rely on its value. Wraps
     *         {@link HBaseExecutor#increment(String, Increment)}.
     * @throws IllegalArgumentException if {@code tableName} or {@code increment} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#increment(String, Increment)
     * @see Increment
     * @see Result
     */
    public ContinuableFuture<Result> increment(final String tableName, final Increment increment)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(increment, cs.increment);

        return asyncExecutor.execute(() -> hbaseExecutor.increment(tableName, increment));
    }

    /**
     * Asynchronously increments a single column value by a specified amount.
     *
     * <p>Atomically increments a specific column's long-encoded value by the given amount. This is
     * a convenience method for incrementing a single counter without constructing an
     * {@link Increment}. If the cell does not yet exist, it is initialised to {@code amount}. The
     * returned {@link ContinuableFuture} completes with the new value after the increment. The cell must hold an 8-byte long
     * counter, not the decimal text {@code put} and entity mapping write for a number (see
     * {@link HBaseExecutor#increment(String, Increment)}).</p>
     *
     * <pre>{@code
     * ContinuableFuture<Long> increment = async.incrementColumnValue("users", "user123", "stats", "loginCount", 1);
     * increment.thenRunAsync(count -> System.out.println(count)).get();
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param rowKey the row key (will be converted to bytes)
     * @param family the column family name (as String). The encoded name must contain 1 to 127 bytes
     * @param qualifier the column qualifier name (as String)
     * @param amount the amount to increment by (can be negative for decrement)
     * @return a {@link ContinuableFuture} containing the new value after the increment. Wraps
     *         {@link HBaseExecutor#incrementColumnValue(String, Object, String, String, long)}.
     * @throws IllegalArgumentException if {@code tableName} or {@code rowKey} is null, or {@code family} is null or empty
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#incrementColumnValue(String, Object, String, String, long)
     */
    public ContinuableFuture<Long> incrementColumnValue(final String tableName, final Object rowKey, final String family, final String qualifier,
            final long amount) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(rowKey, cs.rowKey);
        N.checkArgNotEmpty(family, cs.family);

        return asyncExecutor.execute(() -> hbaseExecutor.incrementColumnValue(tableName, rowKey, family, qualifier, amount));
    }

    /**
     * Asynchronously increments a single column value with the specified write durability.
     *
     * <p>Atomically increments a specific column's long-encoded value by the given amount with
     * control over write durability. The durability setting determines how the WAL is flushed
     * (e.g., {@link Durability#SYNC_WAL}, {@link Durability#ASYNC_WAL}, {@link Durability#SKIP_WAL}).
     * The returned {@link ContinuableFuture} completes with the new value. The cell must hold an 8-byte long counter, not the
     * decimal text {@code put} and entity mapping write for a number (see {@link HBaseExecutor#increment(String, Increment)}).</p>
     *
     * <pre>{@code
     * long count = async.incrementColumnValue("users", "user123", "stats", "loginCount", 1, Durability.SYNC_WAL).get();
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param rowKey the row key (will be converted to bytes)
     * @param family the column family name (as String). The encoded name must contain 1 to 127 bytes
     * @param qualifier the column qualifier name (as String)
     * @param amount the amount to increment by (can be negative for decrement)
     * @param durability the durability level for this operation; must not be {@code null}
     * @return a {@link ContinuableFuture} containing the new value after the increment. Wraps
     *         {@link HBaseExecutor#incrementColumnValue(String, Object, String, String, long, Durability)}.
     * @throws IllegalArgumentException if {@code tableName}, {@code rowKey} or {@code durability} is null, or {@code family} is null or empty
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#incrementColumnValue(String, Object, String, String, long, Durability)
     * @see Durability
     */
    public ContinuableFuture<Long> incrementColumnValue(final String tableName, final Object rowKey, final String family, final String qualifier,
            final long amount, final Durability durability) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(rowKey, cs.rowKey);
        N.checkArgNotEmpty(family, cs.family);
        N.checkArgNotNull(durability, cs.durability);

        return asyncExecutor.execute(() -> hbaseExecutor.incrementColumnValue(tableName, rowKey, family, qualifier, amount, durability));
    }

    /**
     * Asynchronously increments a single column value by a specified amount, using byte-array
     * family and qualifier identifiers.
     *
     * <p>Atomically increments a specific column's long-encoded value by the given amount. If the
     * cell does not yet exist, it is initialised to {@code amount}. The returned
     * {@link ContinuableFuture} completes with the new value. The cell must hold an 8-byte long counter, not the decimal text
     * {@code put} and entity mapping write for a number (see {@link HBaseExecutor#increment(String, Increment)}).</p>
     *
     * <pre>{@code
     * byte[] family = Bytes.toBytes("stats");
     * byte[] qualifier = Bytes.toBytes("credits");
     * long remaining = async.incrementColumnValue("users", "user123", family, qualifier, -1).get();
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param rowKey the row key (will be converted to bytes)
     * @param family the column family name as a byte array. The encoded name must contain 1 to 127 bytes
     * @param qualifier the column qualifier name as a byte array
     * @param amount the amount to increment by (can be negative for decrement)
     * @return a {@link ContinuableFuture} containing the new value after the increment. Wraps
     *         {@link HBaseExecutor#incrementColumnValue(String, Object, byte[], byte[], long)}.
     * @throws IllegalArgumentException if {@code tableName} or {@code rowKey} is null, or {@code family} is null or empty
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#incrementColumnValue(String, Object, byte[], byte[], long)
     */
    public ContinuableFuture<Long> incrementColumnValue(final String tableName, final Object rowKey, final byte[] family, final byte[] qualifier,
            final long amount) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(rowKey, cs.rowKey);
        N.checkArgNotEmpty(family, cs.family);

        return asyncExecutor.execute(() -> hbaseExecutor.incrementColumnValue(tableName, rowKey, family, qualifier, amount));
    }

    /**
     * Asynchronously increments a single column value with the specified write durability, using
     * byte-array family and qualifier identifiers.
     *
     * <p>Atomically increments a specific column's long-encoded value by the given amount with
     * control over WAL durability. The returned {@link ContinuableFuture} completes with the new
     * value. The cell must hold an 8-byte long counter, not the decimal text {@code put} and entity mapping write for a number
     * (see {@link HBaseExecutor#increment(String, Increment)}).</p>
     *
     * <pre>{@code
     * byte[] family = Bytes.toBytes("stats");
     * byte[] qualifier = Bytes.toBytes("loginCount");
     * long count = async.incrementColumnValue("users", "user123", family, qualifier, 1, Durability.SYNC_WAL).get();
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param rowKey the row key (will be converted to bytes)
     * @param family the column family name as a byte array. The encoded name must contain 1 to 127 bytes
     * @param qualifier the column qualifier name as a byte array
     * @param amount the amount to increment by (can be negative for decrement)
     * @param durability the durability level for this operation; must not be {@code null}
     * @return a {@link ContinuableFuture} containing the new value after the increment. Wraps
     *         {@link HBaseExecutor#incrementColumnValue(String, Object, byte[], byte[], long, Durability)}.
     * @throws IllegalArgumentException if {@code tableName}, {@code rowKey} or {@code durability} is null, or {@code family} is null or empty
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#incrementColumnValue(String, Object, byte[], byte[], long, Durability)
     * @see Durability
     */
    public ContinuableFuture<Long> incrementColumnValue(final String tableName, final Object rowKey, final byte[] family, final byte[] qualifier,
            final long amount, final Durability durability) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(rowKey, cs.rowKey);
        N.checkArgNotEmpty(family, cs.family);
        N.checkArgNotNull(durability, cs.durability);

        return asyncExecutor.execute(() -> hbaseExecutor.incrementColumnValue(tableName, rowKey, family, qualifier, amount, durability));
    }

    /**
     * Asynchronously obtains an RPC channel for invoking coprocessor endpoints on the region that
     * contains the specified row.
     *
     * <p>The returned {@link CoprocessorRpcChannel} can be used to execute custom server-side
     * logic registered on the region server hosting {@code rowKey}, enabling computation close to
     * the data. The returned {@link ContinuableFuture} completes with the channel that can then be
     * used for coprocessor method invocation.</p>
     *
     * <pre>{@code
     * // The region is contacted when a service method uses this channel.
     * CoprocessorRpcChannel channel = async.coprocessorService("users", "user123").get();
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param rowKey the row key used to locate the region server / region whose channel is returned
     * @return a {@link ContinuableFuture} containing the {@code CoprocessorRpcChannel} for the
     *         row's region. Wraps {@link HBaseExecutor#coprocessorService(String, Object)}.
     * @throws IllegalArgumentException if {@code tableName} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#coprocessorService(String, Object)
     * @see CoprocessorRpcChannel
     */
    public ContinuableFuture<CoprocessorRpcChannel> coprocessorService(final String tableName, final Object rowKey)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);

        return asyncExecutor.execute(() -> hbaseExecutor.coprocessorService(tableName, rowKey));
    }

    /**
     * Asynchronously executes a coprocessor call across all regions in a row range.
     *
     * <p>Invokes a coprocessor service method on every region from the region containing
     * {@code startRowKey} through the region containing {@code endRowKey}, inclusive. The
     * {@code callable} is executed on each selected region,
     * and results are collected into a map keyed by region name bytes. This enables
     * distributed server-side processing across multiple regions. The returned
     * {@link ContinuableFuture} completes with the aggregated map once every region has
     * responded.</p>
     *
     * <pre>{@code
     * // Given a Batch.Call<MyService, Long> named countRows for your endpoint.
     * ContinuableFuture<Map<byte[], Long>> counts = async.coprocessorService("users", MyService.class, "user1", "user9", countRows);
     * long total = counts.thenCallAsync(map -> map.values().stream().mapToLong(Long::longValue).sum()).get();
     * }</pre>
     *
     * @param <T> the coprocessor service type
     * @param <R> the return type from the coprocessor call
     * @param tableName the name of the HBase table
     * @param service the coprocessor service class; must not be {@code null}
     * @param startRowKey the start row key (inclusive; {@code null} for unbounded start)
     * @param endRowKey the end row key (inclusive; {@code null} for unbounded end)
     * @param callable the callable to execute on each region; must not be {@code null}
     * @return a {@link ContinuableFuture} containing a map from region name bytes to the result
     *         returned by {@code callable} for that region. Wraps
     *         {@link HBaseExecutor#coprocessorService(String, Class, Object, Object, Batch.Call)}.
     * @throws IllegalArgumentException if {@code tableName}, {@code service} or {@code callable} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#coprocessorService(String, Class, Object, Object, Batch.Call)
     * @see Batch.Call
     */
    public <T extends Service, R> ContinuableFuture<Map<byte[], R>> coprocessorService(final String tableName, final Class<T> service, final Object startRowKey,
            final Object endRowKey, final Batch.Call<T, R> callable) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(service, cs.service);
        N.checkArgNotNull(callable, cs.callable);

        return asyncExecutor.execute(() -> hbaseExecutor.coprocessorService(tableName, service, startRowKey, endRowKey, callable));
    }

    /**
     * Asynchronously executes a coprocessor call across all regions in a row range, delivering
     * each region's result to a callback as it becomes available.
     *
     * <p>Invokes a coprocessor service method on every region from the region containing
     * {@code startRowKey} through the region containing {@code endRowKey}, inclusive, with each
     * region's result delivered to {@code callback} as
     * soon as it returns. This enables streaming processing of results rather than collecting them
     * all in memory. The returned {@link ContinuableFuture} completes with {@code null} once every
     * coprocessor invocation has finished.</p>
     *
     * <pre>{@code
     * // Given a Batch.Call<MyService, Long> named countRows for your endpoint.
     * AtomicLong total = new AtomicLong();
     * Batch.Callback<Long> collect = (region, row, count) -> total.addAndGet(count);
     * async.coprocessorService("users", MyService.class, "user1", "user9", countRows, collect).get();
     * System.out.println(total.get());
     * }</pre>
     *
     * @param <T> the coprocessor service type
     * @param <R> the return type from the coprocessor call
     * @param tableName the name of the HBase table
     * @param service the coprocessor service class; must not be {@code null}
     * @param startRowKey the start row key (inclusive; {@code null} for unbounded start)
     * @param endRowKey the end row key (inclusive; {@code null} for unbounded end)
     * @param callable the callable to execute on each region; must not be {@code null}
     * @param callback the callback that receives each region's result; must not be {@code null}
     * @return a {@link ContinuableFuture} that completes with {@code null} when all calls finish.
     *         Wraps {@link HBaseExecutor#coprocessorService(String, Class, Object, Object, Batch.Call, Batch.Callback)}.
     * @throws IllegalArgumentException if {@code tableName}, {@code service}, {@code callable} or {@code callback} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#coprocessorService(String, Class, Object, Object, Batch.Call, Batch.Callback)
     * @see Batch.Call
     * @see Batch.Callback
     */
    public <T extends Service, R> ContinuableFuture<Void> coprocessorService(final String tableName, final Class<T> service, final Object startRowKey,
            final Object endRowKey, final Batch.Call<T, R> callable, final Batch.Callback<R> callback)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(service, cs.service);
        N.checkArgNotNull(callable, cs.callable);
        N.checkArgNotNull(callback, cs.callback);

        return asyncExecutor.execute(() -> {
            hbaseExecutor.coprocessorService(tableName, service, startRowKey, endRowKey, callable, callback);

            return null;
        });
    }

    /**
     * Asynchronously executes a batch coprocessor call across all regions in a row range using
     * Protocol Buffer messages.
     *
     * <p>Invokes the coprocessor method identified by {@code methodDescriptor} on every region
     * from the region containing {@code startRowKey} through the region containing
     * {@code endRowKey}, inclusive, passing the supplied
     * {@code request} message and parsing each response against {@code responsePrototype}. The
     * returned {@link ContinuableFuture} completes with a map of region names (byte arrays) to their
     * corresponding response messages once every region has responded.</p>
     *
     * <pre>{@code
     * // Use the descriptor and message types generated for your service.
     * Descriptors.MethodDescriptor method = MyService.getDescriptor().findMethodByName("count");
     * CountRequest request = CountRequest.getDefaultInstance();
     * CountResponse prototype = CountResponse.getDefaultInstance();
     * Map<byte[], CountResponse> counts = async.batchCoprocessorService("users", method, request, "user1", "user9", prototype).get();
     * }</pre>
     *
     * @param <R> the response message type
     * @param tableName the name of the HBase table
     * @param methodDescriptor the Protocol Buffer method descriptor for the coprocessor method; must not be {@code null}
     * @param request the request message to send to each region; must not be {@code null}
     * @param startRowKey the start row key (inclusive; {@code null} for unbounded start)
     * @param endRowKey the end row key (inclusive; {@code null} for unbounded end)
     * @param responsePrototype the prototype instance used to parse responses; must not be {@code null}
     * @return a {@link ContinuableFuture} containing a map of region names (byte arrays) to their
     *         corresponding response messages. Wraps {@link HBaseExecutor#batchCoprocessorService(String, Descriptors.MethodDescriptor, Message, Object, Object, Message)}.
     * @throws IllegalArgumentException if {@code tableName}, {@code methodDescriptor}, {@code request} or {@code responsePrototype} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#batchCoprocessorService(String, Descriptors.MethodDescriptor, Message, Object, Object, Message)
     * @see Descriptors.MethodDescriptor
     */
    public <R extends Message> ContinuableFuture<Map<byte[], R>> batchCoprocessorService(final String tableName,
            final Descriptors.MethodDescriptor methodDescriptor, final Message request, final Object startRowKey, final Object endRowKey,
            final R responsePrototype) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(methodDescriptor, cs.methodDescriptor);
        N.checkArgNotNull(request, cs.request);
        N.checkArgNotNull(responsePrototype, cs.responsePrototype);

        return asyncExecutor
                .execute(() -> hbaseExecutor.batchCoprocessorService(tableName, methodDescriptor, request, startRowKey, endRowKey, responsePrototype));
    }

    /**
     * Asynchronously executes a batch coprocessor call across all regions in a row range with a
     * callback, using Protocol Buffer messages.
     *
     * <p>Invokes the coprocessor method identified by {@code methodDescriptor} on every region
     * from the region containing {@code startRowKey} through the region containing
     * {@code endRowKey}, inclusive, with each region's response
     * delivered to {@code callback} as soon as it is received. This enables streaming processing
     * of results. The returned {@link ContinuableFuture} completes with {@code null} once every
     * coprocessor invocation has finished.</p>
     *
     * <pre>{@code
     * Descriptors.MethodDescriptor method = MyService.getDescriptor().findMethodByName("count");
     * CountRequest request = CountRequest.getDefaultInstance();
     * CountResponse prototype = CountResponse.getDefaultInstance();
     * Batch.Callback<CountResponse> print = (region, row, response) -> System.out.println(response);
     * async.batchCoprocessorService("users", method, request, "user1", "user9", prototype, print).get();
     * }</pre>
     *
     * @param <R> the response message type
     * @param tableName the name of the HBase table
     * @param methodDescriptor the Protocol Buffer method descriptor for the coprocessor method; must not be {@code null}
     * @param request the request message to send to each region; must not be {@code null}
     * @param startRowKey the start row key (inclusive; {@code null} for unbounded start)
     * @param endRowKey the end row key (inclusive; {@code null} for unbounded end)
     * @param responsePrototype the prototype instance used to parse responses; must not be {@code null}
     * @param callback the callback that receives each region's response; must not be {@code null}
     * @return a {@link ContinuableFuture} that completes with {@code null} when all calls finish.
     *         Wraps {@link HBaseExecutor#batchCoprocessorService(String, Descriptors.MethodDescriptor, Message, Object, Object, Message, Batch.Callback)}.
     * @throws IllegalArgumentException if {@code tableName}, {@code methodDescriptor}, {@code request}, {@code responsePrototype} or {@code callback} is {@code null}
     * @throws IllegalStateException if the configured asynchronous executor has already been shut down
     * @throws RejectedExecutionException if the executor refuses the task, for example because its queue is full or shutdown races with submission
     * @see HBaseExecutor#batchCoprocessorService(String, Descriptors.MethodDescriptor, Message, Object, Object, Message, Batch.Callback)
     * @see Descriptors.MethodDescriptor
     * @see Batch.Callback
     */
    public <R extends Message> ContinuableFuture<Void> batchCoprocessorService(final String tableName, final Descriptors.MethodDescriptor methodDescriptor,
            final Message request, final Object startRowKey, final Object endRowKey, final R responsePrototype, final Batch.Callback<R> callback)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(methodDescriptor, cs.methodDescriptor);
        N.checkArgNotNull(request, cs.request);
        N.checkArgNotNull(responsePrototype, cs.responsePrototype);
        N.checkArgNotNull(callback, cs.callback);

        return asyncExecutor.execute(() -> {
            hbaseExecutor.batchCoprocessorService(tableName, methodDescriptor, request, startRowKey, endRowKey, responsePrototype, callback);

            return null;
        });
    }
}
