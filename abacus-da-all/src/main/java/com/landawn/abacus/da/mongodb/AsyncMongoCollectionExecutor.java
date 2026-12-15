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

package com.landawn.abacus.da.mongodb;

import java.util.Collection;
import java.util.Date;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.ObjectId;

import com.landawn.abacus.annotation.Beta;
import com.landawn.abacus.da.cs;
import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.ContinuableFuture;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.N;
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
import com.mongodb.MongoException;
import com.mongodb.bulk.BulkWriteResult;
import com.mongodb.client.ChangeStreamIterable;
import com.mongodb.client.model.BulkWriteOptions;
import com.mongodb.client.model.CountOptions;
import com.mongodb.client.model.DeleteOptions;
import com.mongodb.client.model.EstimatedDocumentCountOptions;
import com.mongodb.client.model.FindOneAndDeleteOptions;
import com.mongodb.client.model.FindOneAndReplaceOptions;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.InsertManyOptions;
import com.mongodb.client.model.InsertOneOptions;
import com.mongodb.client.model.ReplaceOptions;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.model.WriteModel;
import com.mongodb.client.result.DeleteResult;
import com.mongodb.client.result.InsertManyResult;
import com.mongodb.client.result.InsertOneResult;
import com.mongodb.client.result.UpdateResult;

/**
 * Asynchronous facade over {@link MongoCollectionExecutor}, providing non-blocking versions of the
 * sync-driver MongoDB operations via the Abacus {@link ContinuableFuture} API. Every public operation of
 * the sync executor (all but its accessors {@code coll()} and {@code async()}) has a counterpart here of the
 * same name and parameters, the whole-collection {@code stream()}/{@code stream(Class)} overloads and the
 * typed {@code groupBy}/{@code groupByAndCount} variants included.
 *
 * <p>This class is a thin wrapper: every method submits the equivalent blocking
 * {@link MongoCollectionExecutor} call to a backing {@link AsyncExecutor} and returns a
 * {@link ContinuableFuture} that completes with the result (or completes exceptionally with whatever
 * the underlying sync call would have thrown). Null/empty argument validation is performed
 * <i>eagerly</i>, on the calling thread, before the task is submitted, so an
 * {@link IllegalArgumentException} for a missing argument is thrown from the call site rather than
 * delivered through the future; only failures that depend on the actual database call (or on
 * payload/format/range checks the sync executor performs later, such as a malformed ObjectId string
 * or a negative {@code offset}/{@code count}) surface as the future's completion
 * exception. It is the sync-driver flavour of the async API and
 * should not be confused with the {@code com.landawn.abacus.da.mongodb.reactivestreams} subpackage,
 * whose methods return {@code org.reactivestreams.Publisher} on top of the MongoDB reactive driver.</p>
 *
 * <p><b>Arguments are not copied:</b> each task captures the caller's arguments by reference and reads
 * them on a worker thread when it runs; entities, maps and update payloads are converted to BSON only then.
 * Do not modify a passed filter, document, entity, map or collection until the returned future completes
 * (a {@code watch} pipeline list until the change-stream cursor is opened, since the returned iterable keeps it):
 * the task may or may not see the change. A stream-returning method has read its {@code selectPropNames} once
 * the stream is delivered. For example, a list cleared after it was passed to
 * {@link #insertMany(Collection)} makes the future fail with {@link IllegalArgumentException} although the
 * eager check accepted it, and an element added to it may be inserted too.</p>
 *
 * <h2>Key Features</h2>
 * <h3>Core Capabilities:</h3>
 * <ul>
 *   <li><strong>Non-blocking call sites:</strong> Every operation returns a future immediately;
 *       the database work runs on the supplied {@link AsyncExecutor}'s thread pool.</li>
 *   <li><strong>Thread pool control:</strong> The {@link AsyncExecutor} provided at construction
 *       determines parallelism and queueing policy.</li>
 *   <li><strong>Future composition:</strong> {@link ContinuableFuture} supports {@code thenRunAsync}
 *       (Runnable/Consumer/BiConsumer), {@code thenCallAsync}, and {@code map} style chaining, plus
 *       conversion to {@link java.util.concurrent.CompletableFuture} via {@code toCompletableFuture()}.
 *       A {@code map} function runs lazily on the thread that calls {@code get()}, and again on every
 *       {@code get()} (its result is not cached); its failure surfaces as an
 *       {@link java.util.concurrent.ExecutionException}. Do not {@code map} a stream-returning future through
 *       a function that consumes the stream: a second {@code get()} re-applies it to the already consumed
 *       stream and fails with an {@code IllegalStateException} cause.</li>
 *   <li><strong>Exception propagation:</strong> Exceptions thrown by the underlying sync call
 *       surface as the future's completion exception ({@code get()} throws an
 *       {@link java.util.concurrent.ExecutionException} whose cause is the original exception);
 *       eager null/empty argument checks are thrown directly from the call site.</li>
 * </ul>
 *
 * <h3>Thread Safety:</h3>
 * <p>This class is thread-safe: instances hold immutable references and all mutating state lives
 * inside MongoDB's {@code MongoCollection}, which is itself thread-safe.</p>
 *
 * <h3>Performance Considerations:</h3>
 * <ul>
 *   <li>Each call consumes one thread on the backing {@link AsyncExecutor} for the duration of the
 *       MongoDB call &mdash; size the executor for your expected concurrency.</li>
 *   <li>Use future composition to avoid blocking on individual operations.</li>
 *   <li>Prefer batch operations such as {@link #insertMany(Collection)} or {@link #bulkWrite(List)}
 *       over many parallel single-document calls.</li>
 *   <li>Streams and cursors materialised on the executor thread must still be drained by the caller;
 *       remember to close the returned {@link Stream}, and the {@code MongoCursor} obtained from a
 *       {@link ChangeStreamIterable}.</li>
 * </ul>
 *
 * <p><b>Usage Examples:</b></p>
 * <pre>{@code
 * AsyncMongoCollectionExecutor async = executor.async();
 *
 * // Non-blocking existence check:
 * ContinuableFuture<Boolean> existsFuture = async.exists("507f1f77bcf86cd799439011");
 * existsFuture.thenRunAsync(exists -> {
 *     if (exists) {
 *         System.out.println("Document found");
 *     }
 * });
 *
 * // Wait synchronously for a result when needed:
 * Optional<Document> doc = async.findFirst(Filters.eq("status", "pending")).get();
 *
 * // Fire several independent operations in parallel and join the futures:
 * ContinuableFuture<Long> countFuture = async.count(Filters.eq("active", true));
 * ContinuableFuture<Optional<Document>> findFuture = async.findFirst(Filters.eq("priority", "high"));
 * long activeCount = countFuture.get();
 * Optional<Document> highPriority = findFuture.get();
 * }</pre>
 *
 * <p><b>Naming convention:</b> method names are identical to the synchronous
 * {@link MongoCollectionExecutor} — a hybrid vocabulary of abacus "house" reads
 * ({@code get}/{@code gett}, {@code findFirst}, {@code list}, {@code query}, {@code stream},
 * {@code exists}, {@code count}) and MongoDB-driver writes ({@code insertOne}/{@code insertMany},
 * {@code updateOne}/{@code updateMany}, {@code replaceOne}, {@code deleteOne}/{@code deleteMany}).
 * Each result is wrapped in a {@code ContinuableFuture}.</p>
 *
 * <h3 id="single-value-rows">Single-Value Dataset Row Types:</h3>
 * <p>Besides a bean, a {@code Map} or a {@link Document} class, the Dataset {@code query} overloads accept as {@code rowType} a
 * single-value class: a class that passes the row-type check because {@code Beans.isBeanClass} accepts it for its getters (a
 * setter is not needed: {@link org.bson.types.Binary}, {@link org.bson.BsonString}, {@link org.bson.types.Code} and
 * {@link java.nio.ByteBuffer} have none) but that is read as one value, not as a bean, such as a BSON value class
 * ({@code Binary}, {@code BsonString}, ...), {@code Holder}, {@code MutableBoolean}, {@code Triple},
 * {@link java.util.GregorianCalendar}, {@code ByteBuffer} or {@link java.util.TimeZone} ({@code String}, {@code MutableInt} and
 * {@code Pair} are not accepted as row types). When documents are returned the Dataset has one column, each cell a document's
 * value of the column's field converted to {@code rowType}, or {@code null} when the document lacks that field or holds
 * {@code null} in it; when none is returned it is empty, and its columns are the selected names (none without selected
 * names):</p>
 * <ul>
 *   <li>With one selected field name, the column is that field (a dotted name reads the nested value), and only that field is
 *       read. Two or more selected names cannot be read into one value: any returned document is rejected.</li>
 *   <li>Otherwise (a {@code Bson} projection, or none) the column is named after the field of the first returned document that
 *       holds a field, and every returned document must hold that one field or none: a document that holds any other field
 *       (a second field, or an {@code _id} besides the column's field) is rejected, and so are the documents
 *       when none of them holds a field. A stored document always holds its {@code _id}, so without a projection (the
 *       filter-only overloads) the query succeeds only when every document holds nothing but {@code _id} (the column {@code _id}): select
 *       one field, or use a projection that leaves exactly one field, so that it excludes {@code _id} unless {@code _id} is
 *       that field, such as {@code Projections.fields(Projections.include("v"), Projections.excludeId())} (the column
 *       {@code v}).</li>
 * </ul>
 * <p>A rejected document, and a value that cannot be converted to {@code rowType}, make the returned future complete
 * exceptionally with an {@link IllegalArgumentException} once the documents are fetched, as the synchronous
 * {@link MongoCollectionExecutor} throws it, except that a number outside the range of a numeric BSON value class (such as
 * {@code 1L << 40} or {@code 1e20} read as a {@code BsonInt32}, or {@code 1e30} as a {@code BsonInt64}) completes it with an
 * {@link ArithmeticException}.</p>
 *
 * @see MongoCollectionExecutor
 * @see ContinuableFuture
 * @see AsyncExecutor
 * @see com.mongodb.client.model.Filters
 * @see com.mongodb.client.model.Projections
 * @see com.mongodb.client.model.Sorts
 * @see com.mongodb.client.model.Updates
 * @see com.mongodb.client.model.Aggregates
 * @see com.mongodb.client.model.Indexes
 * @see <a href="https://www.mongodb.com/docs/drivers/java/sync/current/fundamentals/builders/">Simplify your Code with Builders</a>
 * @see <a href="https://www.mongodb.com/docs/drivers/java/sync/current/">MongoDB Java Driver</a>
 */
public final class AsyncMongoCollectionExecutor {

    private final MongoCollectionExecutor collectionExecutor;

    private final AsyncExecutor asyncExecutor;

    /**
     * Package-private constructor used by {@link MongoCollectionExecutor}; instances are not intended
     * to be created directly by user code. Obtain one via {@link MongoCollectionExecutor#async()}.
     *
     * @param collectionExecutor the synchronous executor to delegate each MongoDB call to; must not be null
     * @param asyncExecutor the {@link AsyncExecutor} on which the underlying blocking operations are run; must not be null
     * @throws IllegalArgumentException if {@code collectionExecutor} or {@code asyncExecutor} is null
     */
    AsyncMongoCollectionExecutor(final MongoCollectionExecutor collectionExecutor, final AsyncExecutor asyncExecutor) throws IllegalArgumentException {
        this.collectionExecutor = N.checkArgNotNull(collectionExecutor, cs.collectionExecutor);
        this.asyncExecutor = N.checkArgNotNull(asyncExecutor, cs.asyncExecutor);
    }

    /**
     * Returns the underlying synchronous {@link MongoCollectionExecutor} for blocking operations.
     *
     * <p>This method provides access to the synchronous executor when blocking operations are
     * needed or when integrating with synchronous code paths. The returned executor shares
     * the same MongoDB collection and configuration as this async executor.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncMongoCollectionExecutor async = executor.async();
     * MongoCollectionExecutor sync = async.sync();
     * Optional<Document> doc = sync.findFirst(Filters.eq("urgent", true));
     * }</pre>
     *
     * @return the synchronous MongoCollectionExecutor instance
     * @see MongoCollectionExecutor
     */
    public MongoCollectionExecutor sync() {
        return collectionExecutor;
    }

    /**
     * Asynchronously checks if a document exists by its ObjectId string representation.
     *
     * <p>This method returns immediately with a ContinuableFuture that will complete with
     * the existence check result. The ObjectId string must be a valid 24-character hexadecimal.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.exists("507f1f77bcf86cd799439011")
     *      .thenRunAsync(exists -> System.out.println("User exists: " + exists));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code exists} operation fails while converting documents or executing the
     * MongoDB command. This includes an {@link IllegalArgumentException} when {@code objectId} is not a 24-character hexadecimal ObjectId.</p>
     *
     * @param objectId the string representation of the ObjectId to check
     * @return a ContinuableFuture that completes with {@code true} if the document exists, {@code false} otherwise
     * @throws IllegalArgumentException if {@code objectId} is null or empty
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see ContinuableFuture
     * @see #exists(ObjectId)
     */
    public ContinuableFuture<Boolean> exists(final String objectId) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(objectId, cs.objectId);

        return asyncExecutor.execute(() -> collectionExecutor.exists(objectId));
    }

    /**
     * Asynchronously checks if a document exists by its ObjectId.
     *
     * <p>This method performs non-blocking existence verification using the native ObjectId type.
     * The operation is executed on the configured thread pool and the result is delivered
     * through the returned ContinuableFuture.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ObjectId id = new ObjectId();
     * async.exists(id).thenRunAsync(exists -> processExistence(exists));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code exists} operation fails while converting documents or executing the
     * MongoDB command.</p>
     *
     * @param objectId the ObjectId to check for existence
     * @return a ContinuableFuture that completes with {@code true} if the document exists, {@code false} otherwise
     * @throws IllegalArgumentException if {@code objectId} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see ObjectId
     * @see ContinuableFuture
     */
    public ContinuableFuture<Boolean> exists(final ObjectId objectId) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(objectId, cs.objectId);

        return asyncExecutor.execute(() -> collectionExecutor.exists(objectId));
    }

    /**
     * Asynchronously checks if any documents exist matching the specified filter.
     *
     * <p>This method performs a non-blocking existence check using the provided filter criteria.
     * It's more efficient than retrieving documents when you only need to verify existence.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.exists(Filters.eq("status", "active"))
     *      .thenRunAsync(hasActive -> System.out.println("Has active users: " + hasActive));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code exists} operation fails while converting documents or executing the
     * MongoDB command.</p>
     *
     * @param filter the query filter to match documents against (must not be null)
     * @return a ContinuableFuture that completes with {@code true} if matching documents exist, {@code false} otherwise
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see com.mongodb.client.model.Filters
     * @see ContinuableFuture
     */
    public ContinuableFuture<Boolean> exists(final Bson filter) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);

        return asyncExecutor.execute(() -> collectionExecutor.exists(filter));
    }

    /**
     * Asynchronously returns the total number of documents in the collection.
     *
     * <p>This method performs a non-blocking count of all documents in the collection.
     * The operation is executed on the thread pool and the count result is delivered
     * through the returned ContinuableFuture.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.count().thenRunAsync(total -> System.out.println("Total documents: " + total));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code count} operation fails while converting documents or executing the
     * MongoDB command.</p>
     *
     * @return a ContinuableFuture that completes with the total document count
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see ContinuableFuture
     * @see #count(Bson)
     */
    public ContinuableFuture<Long> count() throws IllegalStateException, RejectedExecutionException {
        return asyncExecutor.execute((Callable<Long>) collectionExecutor::count);
    }

    /**
     * Asynchronously returns the number of documents matching the specified filter.
     *
     * <p>This method performs a non-blocking count operation on documents that match
     * the given filter criteria. The count respects any read preference settings
     * configured on the collection.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.count(Filters.eq("status", "active"))
     *      .thenRunAsync(activeCount -> System.out.println("Active users: " + activeCount));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code count} operation fails while converting documents or executing the
     * MongoDB command.</p>
     *
     * @param filter the query filter to count matching documents (must not be null)
     * @return a ContinuableFuture that completes with the count of matching documents
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see com.mongodb.client.model.Filters
     * @see ContinuableFuture
     */
    public ContinuableFuture<Long> count(final Bson filter) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);

        return asyncExecutor.execute(() -> collectionExecutor.count(filter));
    }

    /**
     * Asynchronously returns the count of documents matching the filter with additional options.
     *
     * <p>This method provides non-blocking count operations with fine-grained control through
     * CountOptions, including limits, skips, and hints for query optimization.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * CountOptions options = new CountOptions().limit(1000).maxTime(5, TimeUnit.SECONDS);
     * async.count(Filters.exists("email"), options)
     *      .thenRunAsync(count -> System.out.println("Users with email: " + count));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code count} operation fails while converting documents or executing the
     * MongoDB command.</p>
     *
     * @param filter the query filter to count matching documents (must not be null)
     * @param options additional options for the count operation (null uses defaults)
     * @return a ContinuableFuture that completes with the count within the specified constraints
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see CountOptions
     * @see ContinuableFuture
     */
    public ContinuableFuture<Long> count(final Bson filter, final CountOptions options)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);

        return asyncExecutor.execute(() -> collectionExecutor.count(filter, options));
    }

    /**
     * Asynchronously returns an estimate of the number of documents in the collection based on
     * collection metadata.
     *
     * <p>This is faster than {@link #count()} for large collections because it does not scan
     * documents, but the result may be inaccurate after unclean shutdowns or while chunks are
     * being migrated in a sharded cluster.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.estimatedDocumentCount()
     *      .thenRunAsync(approx -> System.out.println("~" + approx + " documents"));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code estimatedDocumentCount} operation fails while converting documents
     * or executing the MongoDB command.</p>
     *
     * @return a ContinuableFuture that completes with the estimated document count
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #count()
     * @see ContinuableFuture
     */
    public ContinuableFuture<Long> estimatedDocumentCount() throws IllegalStateException, RejectedExecutionException {
        return asyncExecutor.execute((Callable<Long>) collectionExecutor::estimatedDocumentCount);
    }

    /**
     * Asynchronously returns an estimate of the number of documents in the collection based on
     * collection metadata, with additional options.
     *
     * <p>This is faster than {@link #count()} for large collections because it does not scan
     * documents, but the result may be inaccurate after unclean shutdowns or while chunks are
     * being migrated in a sharded cluster.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * EstimatedDocumentCountOptions options = new EstimatedDocumentCountOptions().maxTime(5, TimeUnit.SECONDS);
     * async.estimatedDocumentCount(options)
     *      .thenRunAsync(approx -> System.out.println("~" + approx + " documents"));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code estimatedDocumentCount} operation fails while converting documents
     * or executing the MongoDB command.</p>
     *
     * @param options additional options for the estimated count operation (null uses defaults)
     * @return a ContinuableFuture that completes with the estimated document count
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #estimatedDocumentCount()
     * @see EstimatedDocumentCountOptions
     * @see ContinuableFuture
     */
    public ContinuableFuture<Long> estimatedDocumentCount(final EstimatedDocumentCountOptions options)
            throws IllegalStateException, RejectedExecutionException {
        return asyncExecutor.execute(() -> collectionExecutor.estimatedDocumentCount(options));
    }

    /**
     * Asynchronously retrieves a document by its ObjectId string representation.
     *
     * <p>This method performs a non-blocking find operation using the provided ObjectId string
     * to locate a single document. The ObjectId string must be a valid 24-character hexadecimal
     * representation. The operation is executed on the configured thread pool.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.get("507f1f77bcf86cd799439011")
     *      .thenRunAsync(docOpt -> docOpt.ifPresent(doc -> processDocument(doc)));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code get} operation fails while converting documents or executing the
     * MongoDB command. This includes an {@link IllegalArgumentException} when {@code objectId} is not a 24-character hexadecimal ObjectId.</p>
     *
     * @param objectId the string representation of the ObjectId to search for
     * @return a ContinuableFuture that completes with an Optional containing the document if found, or empty if not found
     * @throws IllegalArgumentException if {@code objectId} is null or empty
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see Optional
     * @see Document
     * @see #get(ObjectId)
     */
    public ContinuableFuture<Optional<Document>> get(final String objectId) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(objectId, cs.objectId);

        return asyncExecutor.execute(() -> collectionExecutor.get(objectId));
    }

    /**
     * Asynchronously retrieves a document by its ObjectId.
     *
     * <p>This method performs a non-blocking find operation using the native ObjectId type
     * to locate a single document in the collection efficiently. The operation is executed
     * on the configured thread pool.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ObjectId id = new ObjectId();
     * async.get(id).thenRunAsync(docOpt -> docOpt.ifPresent(doc -> processDocument(doc)));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code get} operation fails while converting documents or executing the
     * MongoDB command.</p>
     *
     * @param objectId the ObjectId to search for
     * @return a ContinuableFuture that completes with an Optional containing the document if found, or empty if not found
     * @throws IllegalArgumentException if {@code objectId} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see ObjectId
     * @see Optional
     * @see Document
     */
    public ContinuableFuture<Optional<Document>> get(final ObjectId objectId)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(objectId, cs.objectId);

        return asyncExecutor.execute(() -> collectionExecutor.get(objectId));
    }

    /**
     * Asynchronously retrieves and converts a document by its ObjectId string with automatic type conversion.
     *
     * <p>This method combines non-blocking document retrieval with automatic conversion to the specified
     * target type. It supports entity classes, Map types, and primitive types based on document structure.
     * The operation is executed on the configured thread pool.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.get("507f1f77bcf86cd799439011", User.class)
     *      .thenRunAsync(userOpt -> userOpt.ifPresent(user -> System.out.println(user.getName())));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code get} operation fails while converting documents or executing the
     * MongoDB command. This includes an {@link IllegalArgumentException} when {@code objectId} is not a 24-character hexadecimal ObjectId.</p>
     *
     * @param <T> the target type for the retrieved document
     * @param objectId the string representation of the ObjectId to search for
     * @param rowType the Class representing the target type for conversion
     * @return a ContinuableFuture that completes with an Optional containing the converted object if found, or empty if not found
     * @throws IllegalArgumentException if {@code objectId} is null or empty, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #get(ObjectId, Class)
     */
    public <T> ContinuableFuture<Optional<T>> get(final String objectId, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(objectId, cs.objectId);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.get(objectId, rowType));
    }

    /**
     * Asynchronously retrieves and converts a document by its ObjectId with automatic type conversion.
     *
     * <p>This method performs non-blocking document retrieval using the native ObjectId and converts
     * the result to the specified target type. It supports entity classes, Map types, and primitive types.
     * The operation is executed on the configured thread pool.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ObjectId id = new ObjectId();
     * async.get(id, User.class)
     *      .thenRunAsync(userOpt -> userOpt.ifPresent(user -> processUser(user)));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code get} operation fails while converting documents or executing the
     * MongoDB command.</p>
     *
     * @param <T> the target type for the retrieved document
     * @param objectId the ObjectId to search for
     * @param rowType the Class representing the target type for conversion
     * @return a ContinuableFuture that completes with an Optional containing the converted object if found, or empty if not found
     * @throws IllegalArgumentException if {@code objectId} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #get(String, Class)
     */
    public <T> ContinuableFuture<Optional<T>> get(final ObjectId objectId, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(objectId, cs.objectId);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.get(objectId, rowType));
    }

    /**
     * Asynchronously retrieves a document with field projection by ObjectId string and converts to the specified type.
     *
     * <p>This method combines non-blocking document retrieval with field projection and type conversion. Only the
     * specified fields are retrieved from the database, reducing network bandwidth and improving performance for
     * documents with many fields. See {@link #findFirst(Collection, Bson, Bson, Class)} for single-field scalar
     * projection behavior. The operation is executed on the configured thread pool.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<String> fields = Arrays.asList("name", "email");
     * async.get("507f1f77bcf86cd799439011", fields, User.class)
     *      .thenRunAsync(user -> user.ifPresent(u -> System.out.println(u.getName())));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code get} operation fails while converting documents or executing the
     * MongoDB command. This includes an {@link IllegalArgumentException} when {@code objectId} is not a 24-character hexadecimal ObjectId.</p>
     *
     * @param <T> the target type for the retrieved document
     * @param objectId the string representation of the ObjectId to search for
     * @param selectPropNames collection of field names to include in the projection (null for all fields); a null name in it fails the
     *        returned future with an {@link IllegalArgumentException} (the driver rejects it while encoding the query, whatever
     *        {@code rowType} is)
     * @param rowType the Class representing the target type for conversion
     * @return a ContinuableFuture that completes with an Optional containing the converted object with projected fields, or empty if not found
     * @throws IllegalArgumentException if {@code objectId} is null or empty, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #get(ObjectId, Collection, Class)
     */
    public <T> ContinuableFuture<Optional<T>> get(final String objectId, final Collection<String> selectPropNames, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(objectId, cs.objectId);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.get(objectId, selectPropNames, rowType));
    }

    /**
     * Asynchronously retrieves a document with field projection by ObjectId and converts to the specified type.
     *
     * <p>This method provides non-blocking document retrieval with projection using the native ObjectId.
     * Field projection reduces the amount of data transferred and can significantly improve performance
     * when working with documents containing many fields or large embedded objects. See
     * {@link #findFirst(Collection, Bson, Bson, Class)} for single-field scalar projection behavior. The operation is
     * executed on the configured thread pool.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ObjectId id = new ObjectId();
     * Collection<String> fields = Set.of("name", "email");
     * async.get(id, fields, User.class)
     *      .thenRunAsync(user -> user.ifPresent(u -> processPartialUser(u)));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code get} operation fails while converting documents or executing the
     * MongoDB command.</p>
     *
     * @param <T> the target type for the retrieved document
     * @param objectId the ObjectId to search for
     * @param selectPropNames collection of field names to include (null includes all fields); a null name in it fails the returned
     *        future with an {@link IllegalArgumentException} (the driver rejects it while encoding the query, whatever {@code rowType} is)
     * @param rowType the Class representing the target type for conversion
     * @return a ContinuableFuture that completes with an Optional containing the converted object with only the specified fields, or empty if not found
     * @throws IllegalArgumentException if {@code objectId} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see com.mongodb.client.model.Projections
     */
    public <T> ContinuableFuture<Optional<T>> get(final ObjectId objectId, final Collection<String> selectPropNames, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(objectId, cs.objectId);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.get(objectId, selectPropNames, rowType));
    }

    /**
     * Asynchronously retrieves a document by its ObjectId string, returning null if not found.
     *
     * <p>This method performs a non-blocking document retrieval that returns a ContinuableFuture completing
     * with the Document or {@code null} if no document matches the ObjectId. It is the historical
     * nullable counterpart to {@link #get(String)}. The {@code gett} name is preserved for API
     * compatibility; prefer {@link #get(String)} when Optional-based handling is clearer.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.gett("507f1f77bcf86cd799439011")
     *      .thenRunAsync(doc -> {
     *          if (doc != null) {
     *              String name = doc.getString("name");
     *          }
     *      });
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code gett} operation fails while converting documents or executing the
     * MongoDB command. This includes an {@link IllegalArgumentException} when {@code objectId} is not a 24-character hexadecimal ObjectId.</p>
     *
     * @param objectId the string representation of the ObjectId (24 hex characters)
     * @return a ContinuableFuture that completes with the matching document, or {@code null} if not found
     * @throws IllegalArgumentException if {@code objectId} is null or empty
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #get(String)
     * @see #gett(ObjectId)
     */
    public ContinuableFuture<Document> gett(final String objectId) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(objectId, cs.objectId);

        return asyncExecutor.execute(() -> collectionExecutor.gett(objectId));
    }

    /**
     * Asynchronously retrieves a document by its ObjectId, returning null if not found.
     *
     * <p>This method performs a non-blocking document retrieval using the native ObjectId type,
     * returning a ContinuableFuture that completes with the Document or {@code null} if no document
     * matches. Use this method when null handling is preferred over Optional patterns.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ObjectId id = new ObjectId();
     * async.gett(id)
     *      .thenRunAsync(doc -> {
     *          if (doc != null) {
     *              processDocument(doc);
     *          }
     *      });
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code gett} operation fails while converting documents or executing the
     * MongoDB command.</p>
     *
     * @param objectId the ObjectId to search for
     * @return a ContinuableFuture that completes with the matching document, or {@code null} if not found
     * @throws IllegalArgumentException if {@code objectId} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #get(ObjectId)
     * @see #gett(String)
     */
    public ContinuableFuture<Document> gett(final ObjectId objectId) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(objectId, cs.objectId);

        return asyncExecutor.execute(() -> collectionExecutor.gett(objectId));
    }

    /**
     * Asynchronously retrieves and converts a document by its ObjectId string, returning null if not found.
     *
     * <p>This method performs a non-blocking document retrieval with automatic type conversion, returning
     * a ContinuableFuture that completes with the converted entity or {@code null} if no document matches.
     * It supports entity classes, Map types, and primitive types based on the document structure.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.gett("507f1f77bcf86cd799439011", User.class)
     *      .thenRunAsync(user -> {
     *          if (user != null) {
     *              sendWelcomeEmail(user.getEmail());
     *          }
     *      });
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code gett} operation fails while converting documents or executing the
     * MongoDB command. This includes an {@link IllegalArgumentException} when {@code objectId} is not a 24-character hexadecimal ObjectId.</p>
     *
     * @param <T> the target type for the retrieved document
     * @param objectId the string representation of the ObjectId (24 hex characters)
     * @param rowType the Class representing the target type for conversion
     * @return a ContinuableFuture that completes with the converted entity, or {@code null} if not found
     * @throws IllegalArgumentException if {@code objectId} is null or empty, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #get(String, Class)
     * @see #gett(ObjectId, Class)
     */
    public <T> ContinuableFuture<T> gett(final String objectId, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(objectId, cs.objectId);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.gett(objectId, rowType));
    }

    /**
     * Asynchronously retrieves and converts a document by its ObjectId, returning null if not found.
     *
     * <p>This method performs a non-blocking document retrieval using the native ObjectId with automatic
     * type conversion. The ContinuableFuture completes with the converted entity or {@code null} if no
     * document matches. Use this method when null handling is preferred over Optional patterns.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ObjectId id = new ObjectId();
     * async.gett(id, User.class)
     *      .thenRunAsync(user -> {
     *          if (user != null) {
     *              System.out.println("Found: " + user.getName());
     *          }
     *      });
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code gett} operation fails while converting documents or executing the
     * MongoDB command.</p>
     *
     * @param <T> the target type for the retrieved document
     * @param objectId the ObjectId to search for
     * @param rowType the Class representing the target type for conversion
     * @return a ContinuableFuture that completes with the converted entity, or {@code null} if not found
     * @throws IllegalArgumentException if {@code objectId} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #get(ObjectId, Class)
     * @see #gett(String, Class)
     */
    public <T> ContinuableFuture<T> gett(final ObjectId objectId, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(objectId, cs.objectId);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.gett(objectId, rowType));
    }

    /**
     * Asynchronously retrieves a document with field projection by ObjectId string, returning null if not found.
     *
     * <p>This method performs a non-blocking document retrieval with field projection and type conversion.
     * Only the specified fields are retrieved from the database, reducing network bandwidth and improving
     * performance. The ContinuableFuture completes with the converted entity or {@code null} if not found (including
     * when a single projected scalar field is absent; see {@link #findFirst(Collection, Bson, Bson, Class)}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<String> fields = Arrays.asList("name", "email", "department");
     * async.gett("507f1f77bcf86cd799439011", fields, User.class)
     *      .thenRunAsync(user -> {
     *          if (user != null) {
     *              System.out.println("User department: " + user.getDepartment());
     *          }
     *      });
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code gett} operation fails while converting documents or executing the
     * MongoDB command. This includes an {@link IllegalArgumentException} when {@code objectId} is not a 24-character hexadecimal ObjectId.</p>
     *
     * @param <T> the target type for the retrieved document
     * @param objectId the string representation of the ObjectId (24 hex characters)
     * @param selectPropNames collection of field names to include in the projection (null for all fields); a null name in it fails the
     *        returned future with an {@link IllegalArgumentException} (the driver rejects it while encoding the query, whatever
     *        {@code rowType} is)
     * @param rowType the Class representing the target type for conversion
     * @return a ContinuableFuture that completes with the converted entity with projected fields, or {@code null} if not found
     * @throws IllegalArgumentException if {@code objectId} is null or empty, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #get(String, Collection, Class)
     * @see #gett(ObjectId, Collection, Class)
     */
    public <T> ContinuableFuture<T> gett(final String objectId, final Collection<String> selectPropNames, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(objectId, cs.objectId);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.gett(objectId, selectPropNames, rowType));
    }

    /**
     * Asynchronously retrieves a document with field projection by ObjectId, returning null if not found.
     *
     * <p>This method performs a non-blocking document retrieval with projection using the native ObjectId.
     * Field projection reduces the amount of data transferred and can significantly improve performance
     * when working with documents containing many fields or large embedded objects. The ContinuableFuture
     * completes with the converted entity or {@code null} if no document matches (or if a single projected
     * scalar field is absent; see {@link #findFirst(Collection, Bson, Bson, Class)}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ObjectId id = new ObjectId();
     * Collection<String> fields = Set.of("name", "email");
     * async.gett(id, fields, User.class)
     *      .thenRunAsync(user -> {
     *          if (user != null) {
     *              sendEmail(user.getEmail());
     *          }
     *      });
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code gett} operation fails while converting documents or executing the
     * MongoDB command.</p>
     *
     * @param <T> the target type for the retrieved document
     * @param objectId the ObjectId to search for
     * @param selectPropNames collection of field names to include in the projection (null for all fields); a null name in it fails the
     *        returned future with an {@link IllegalArgumentException} (the driver rejects it while encoding the query, whatever
     *        {@code rowType} is)
     * @param rowType the Class representing the target type for conversion
     * @return a ContinuableFuture that completes with the converted entity with projected fields, or {@code null} if not found
     * @throws IllegalArgumentException if {@code objectId} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #get(ObjectId, Collection, Class)
     * @see com.mongodb.client.model.Projections
     */
    public <T> ContinuableFuture<T> gett(final ObjectId objectId, final Collection<String> selectPropNames, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(objectId, cs.objectId);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.gett(objectId, selectPropNames, rowType));
    }

    /**
     * Asynchronously finds the first document matching the specified filter criteria.
     *
     * <p>This method performs a non-blocking find operation that returns at most one document matching
     * the given filter. It's equivalent to a find operation with a limit of 1. The result is wrapped
     * in an Optional to handle the case where no matching documents exist. The operation is executed
     * on the configured thread pool.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.findFirst(Filters.eq("status", "active"))
     *      .thenRunAsync(userOpt -> userOpt.ifPresent(user -> System.out.println(user.getString("name"))));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code findFirst} operation fails while converting documents or executing
     * the MongoDB command.</p>
     *
     * @param filter the query filter to match documents against (must not be null)
     * @return a ContinuableFuture that completes with an Optional containing the first matching document, or empty if none found
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see Optional
     * @see Document
     * @see com.mongodb.client.model.Filters
     */
    public ContinuableFuture<Optional<Document>> findFirst(final Bson filter)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);

        return asyncExecutor.execute(() -> collectionExecutor.findFirst(filter));
    }

    /**
     * Asynchronously finds the first document matching the filter and converts it to the specified type.
     *
     * <p>This method performs a non-blocking find operation for the first document matching the filter
     * criteria, with automatic conversion to the target type. The operation returns a ContinuableFuture
     * that completes with an Optional containing the converted entity, or empty if no match is found.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.findFirst(Filters.eq("status", "active"), User.class)
     *      .thenRunAsync(user -> user.ifPresent(u -> processUser(u)));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code findFirst} operation fails while converting documents or executing
     * the MongoDB command.</p>
     *
     * @param <T> the target type for the document conversion
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param rowType the target type for conversion of the document
     * @return a ContinuableFuture that completes with an Optional containing the converted entity, or empty if none found
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #findFirst(Bson)
     * @see #findFirst(Collection, Bson, Class)
     */
    public <T> ContinuableFuture<Optional<T>> findFirst(final Bson filter, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.findFirst(filter, rowType));
    }

    /**
     * Asynchronously finds the first document with field projection and converts it to the specified type.
     *
     * <p>This method performs a non-blocking find operation with field projection for the first document
     * matching the filter criteria. Only the specified fields are retrieved from the database, reducing
     * network bandwidth and improving performance while providing automatic type conversion. See
     * {@link #findFirst(Collection, Bson, Bson, Class)} for single-field scalar projection behavior.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<String> fields = Arrays.asList("name", "email");
     * async.findFirst(fields, Filters.eq("status", "active"), User.class)
     *      .thenRunAsync(user -> user.ifPresent(u -> System.out.println(u.getName())));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code findFirst} operation fails while converting documents or executing
     * the MongoDB command.</p>
     *
     * @param <T> the target type for the document conversion
     * @param selectPropNames collection of field names to include in projection (null for all fields); a null name in it fails the
     *        returned future with an {@link IllegalArgumentException} (the driver rejects it while encoding the query, whatever
     *        {@code rowType} is)
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param rowType the target type for conversion of the document
     * @return a ContinuableFuture that completes with an Optional containing the converted entity with projected fields, or empty if none found
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #findFirst(Bson, Class)
     * @see #findFirst(Collection, Bson, Bson, Class)
     */
    public <T> ContinuableFuture<Optional<T>> findFirst(final Collection<String> selectPropNames, final Bson filter, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.findFirst(selectPropNames, filter, rowType));
    }

    /**
     * Asynchronously finds the first document with field projection and sorting, then converts it to the specified type.
     *
     * <p>This method performs a non-blocking find operation with field projection and sorting for the first document
     * matching the filter criteria. The sort parameter determines which document is considered "first" when multiple
     * documents match the filter. Only the specified fields are retrieved, improving performance.
     * When exactly one field is selected (a repeated name, as in {@code ["a", "a"]}, counts as one field) for a scalar
     * {@code rowType} (a BSON value type such as {@link org.bson.types.Binary Binary},
     * {@link org.bson.types.Code Code} or {@link org.bson.types.Symbol Symbol} is scalar here too), that named field is converted directly;
     * a matched document that lacks the field completes the future with {@link Optional#empty()} rather than with
     * MongoDB's implicitly projected {@code _id} converted to {@code rowType}. Result types that can directly hold a
     * {@link Document} (such as {@code Object} or {@link Bson}) receive the raw projected document.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<String> fields = Arrays.asList("name", "score");
     * async.findFirst(fields, Filters.eq("status", "active"), Sorts.descending("score"), User.class)
     *      .thenRunAsync(topUser -> topUser.ifPresent(u -> System.out.println("Top user: " + u.getName())));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code findFirst} operation fails while converting documents or executing
     * the MongoDB command.</p>
     *
     * @param <T> the target type for the document conversion
     * @param selectPropNames collection of field names to include in projection (null for all fields); a null name in it fails the
     *        returned future with an {@link IllegalArgumentException} (the driver rejects it while encoding the query, whatever
     *        {@code rowType} is)
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param sort BSON sort criteria to determine document order (null for natural order)
     * @param rowType the target type for conversion of the document
     * @return a ContinuableFuture that completes with an Optional containing the converted entity with projected fields, or empty if none found
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see com.mongodb.client.model.Sorts
     * @see #findFirst(Collection, Bson, Class)
     */
    public <T> ContinuableFuture<Optional<T>> findFirst(final Collection<String> selectPropNames, final Bson filter, final Bson sort, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.findFirst(selectPropNames, filter, sort, rowType));
    }

    /**
     * Asynchronously finds the first document with projection and sorting, then converts it to the specified type.
     *
     * <p>This method provides maximum control over the find operation with custom projection (using BSON),
     * filtering, and sorting. The projection parameter allows for complex field inclusion/exclusion patterns
     * beyond simple field name lists.</p>
     *
     * <p>Result types that can directly hold a {@link Document} (such as {@code Object} or {@link Bson}) receive the
     * raw projected document. For a single-value {@code rowType}, the document's sole non-{@code _id} field is
     * converted; a matched document that has only its {@code _id} (for example because it lacks the projected field)
     * has its {@code _id} converted instead. Use {@link #findFirst(Collection, Bson, Bson, Class)} to get
     * {@link Optional#empty()} in that case.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson projection = Projections.fields(Projections.include("name", "email"), Projections.excludeId());
     * async.findFirst(projection, Filters.eq("active", true), Sorts.ascending("createdAt"), User.class)
     *      .thenRunAsync(user -> user.ifPresent(u -> processUser(u)));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code findFirst} operation fails while converting documents or executing
     * the MongoDB command.</p>
     *
     * @param <T> the target type for the document conversion
     * @param projection BSON projection document for field inclusion/exclusion (null for all fields)
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param sort BSON sort criteria to determine document order (null for natural order)
     * @param rowType the target type for conversion of the document
     * @return a ContinuableFuture that completes with an Optional containing the converted entity with projected fields, or empty if none found
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see com.mongodb.client.model.Projections
     * @see com.mongodb.client.model.Sorts
     */
    public <T> ContinuableFuture<Optional<T>> findFirst(final Bson projection, final Bson filter, final Bson sort, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.findFirst(projection, filter, sort, rowType));
    }

    /**
     * Asynchronously retrieves all documents matching the specified filter as a list.
     *
     * <p>This method performs a non-blocking find operation and returns all matching documents as a
     * List of Document objects. The operation is executed on the configured thread pool and the
     * complete result set is delivered through the returned ContinuableFuture. Use this method when
     * you need to retrieve all matching documents at once.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.list(Filters.eq("status", "active"))
     *      .thenRunAsync(activeUsers -> activeUsers.forEach(user -> processUser(user)));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code list} operation fails while converting documents or executing the
     * MongoDB command.</p>
     *
     * @param filter the query filter to match documents against (must not be null)
     * @return a ContinuableFuture that completes with a List containing all matching documents (empty list if none found)
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see Document
     * @see #stream(Bson)
     * @see com.mongodb.client.model.Filters
     */
    public ContinuableFuture<List<Document>> list(final Bson filter) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);

        return asyncExecutor.execute(() -> collectionExecutor.list(filter));
    }

    /**
     * Asynchronously retrieves all documents matching the filter and converts them to the specified type.
     *
     * <p>This method performs a non-blocking find operation that returns all documents matching the
     * filter criteria, with each document automatically converted to the target type. The operation
     * is executed on the thread pool and results are delivered through the returned ContinuableFuture.
     * An object-array or {@link Collection} {@code rowType} is read from each document's sole non-{@code _id} field (a
     * document with several fails the returned future), as described by {@link #list(Collection, Bson, Bson, int, int, Class)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.list(Filters.eq("status", "active"), User.class)
     *      .thenRunAsync(users -> users.forEach(user -> processUser(user)));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code list} operation fails while converting documents or executing the
     * MongoDB command.</p>
     *
     * @param <T> the target type for document conversion
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param rowType the target type for conversion of each document
     * @return a ContinuableFuture that completes with a List of converted entities
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #list(Bson, int, int, Class)
     * @see #list(Collection, Bson, Class)
     */
    public <T> ContinuableFuture<List<T>> list(final Bson filter, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.list(filter, rowType));
    }

    /**
     * Asynchronously retrieves a paginated list of documents matching the filter with offset and limit.
     *
     * <p>This method performs a non-blocking paginated find operation, retrieving a subset of matching
     * documents starting from the specified offset and limited to the specified count. Each document
     * is converted to the target type. This is useful for implementing pagination in applications.
     * An object-array or {@link Collection} {@code rowType} is read from each document's sole non-{@code _id} field (a
     * document with several fails the returned future), as described by {@link #list(Collection, Bson, Bson, int, int, Class)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.list(Filters.eq("active", true), 20, 10, User.class)
     *      .thenRunAsync(users -> displayPage(users));   // Shows users 21-30
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code list} operation fails while converting documents or executing the
     * MongoDB command. This includes an {@link IllegalArgumentException} when {@code offset} or {@code count} is negative.</p>
     *
     * @param <T> the target type for document conversion
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param offset the number of documents to skip before starting to return results
     * @param count the maximum number of documents to return
     * @param rowType the target type for conversion of each document
     * @return a ContinuableFuture that completes with a List of converted entities within the specified range
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #list(Bson, Class)
     */
    public <T> ContinuableFuture<List<T>> list(final Bson filter, final int offset, final int count, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.list(filter, offset, count, rowType));
    }

    /**
     * Asynchronously retrieves documents with field projection matching the filter and converts them to the specified type.
     *
     * <p>This method performs a non-blocking find operation with field projection, retrieving only the
     * specified fields for all matching documents. Each document is converted to the target type.
     * This reduces network traffic and improves performance for documents with many fields. A single field selected
     * into a scalar type and an object-array or {@link Collection} {@code rowType} are read as described by
     * {@link #list(Collection, Bson, Bson, int, int, Class)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<String> fields = Arrays.asList("name", "email");
     * async.list(fields, Filters.eq("department", "Engineering"), User.class)
     *      .thenRunAsync(engineers -> engineers.forEach(u -> System.out.println(u.getName())));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code list} operation fails while converting documents or executing the
     * MongoDB command.</p>
     *
     * @param <T> the target type for document conversion
     * @param selectPropNames collection of field names to include in projection (null for all fields); a null name in it fails the
     *        returned future with an {@link IllegalArgumentException} (the driver rejects it while encoding the query, whatever
     *        {@code rowType} is)
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param rowType the target type for conversion of each document
     * @return a ContinuableFuture that completes with a List of converted entities with only the projected fields
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #list(Bson, Class)
     */
    public <T> ContinuableFuture<List<T>> list(final Collection<String> selectPropNames, final Bson filter, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.list(selectPropNames, filter, rowType));
    }

    /**
     * Asynchronously retrieves a paginated list with field projection matching the filter.
     *
     * <p>This method combines pagination and field projection in a non-blocking operation.
     * Only the specified fields are retrieved for documents within the offset/count range,
     * and each document is converted to the target type. A single field selected into a scalar type and an
     * object-array or {@link Collection} {@code rowType} are read as described by
     * {@link #list(Collection, Bson, Bson, int, int, Class)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<String> fields = Arrays.asList("name", "email", "score");
     * async.list(fields, Filters.gte("score", 80), 10, 5, User.class)
     *      .thenRunAsync(topScorers -> displayTopScorers(topScorers));   // Shows users 11-15
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code list} operation fails while converting documents or executing the
     * MongoDB command. This includes an {@link IllegalArgumentException} when {@code offset} or {@code count} is negative.</p>
     *
     * @param <T> the target type for document conversion
     * @param selectPropNames collection of field names to include in projection (null for all fields); when {@code count} is positive,
     *        a null name in it fails the returned future with an {@link IllegalArgumentException} (the driver rejects it while encoding
     *        the query; a {@code count} of 0 sends no projection)
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param offset the number of documents to skip before starting to return results
     * @param count the maximum number of documents to return
     * @param rowType the target type for conversion of each document
     * @return a ContinuableFuture that completes with a List of converted entities with projected fields within the range
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #list(Collection, Bson, Class)
     */
    public <T> ContinuableFuture<List<T>> list(final Collection<String> selectPropNames, final Bson filter, final int offset, final int count,
            final Class<T> rowType) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.list(selectPropNames, filter, offset, count, rowType));
    }

    /**
     * Asynchronously retrieves sorted documents with field projection matching the filter.
     *
     * <p>This method performs a non-blocking find operation with field projection and sorting.
     * Documents are sorted according to the specified criteria before being returned, with only
     * the specified fields included in each document. A single field selected into a scalar type and an
     * object-array or {@link Collection} {@code rowType} are read as described by
     * {@link #list(Collection, Bson, Bson, int, int, Class)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<String> fields = Arrays.asList("name", "salary");
     * async.list(fields, Filters.eq("department", "Sales"), Sorts.descending("salary"), Employee.class)
     *      .thenRunAsync(employees -> employees.forEach(e -> System.out.println(e.getName() + ": " + e.getSalary())));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code list} operation fails while converting documents or executing the
     * MongoDB command.</p>
     *
     * @param <T> the target type for document conversion
     * @param selectPropNames collection of field names to include in projection (null for all fields); a null name in it fails the
     *        returned future with an {@link IllegalArgumentException} (the driver rejects it while encoding the query, whatever
     *        {@code rowType} is)
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param sort BSON sort criteria to determine document order (null for natural order)
     * @param rowType the target type for conversion of each document
     * @return a ContinuableFuture that completes with a sorted List of converted entities with projected fields
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see com.mongodb.client.model.Sorts
     */
    public <T> ContinuableFuture<List<T>> list(final Collection<String> selectPropNames, final Bson filter, final Bson sort, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.list(selectPropNames, filter, sort, rowType));
    }

    /**
     * Asynchronously retrieves a sorted, paginated list with field projection matching the filter.
     *
     * <p>This method combines all find operation features: filtering, projection, sorting, and pagination
     * in a single non-blocking operation. This is the most comprehensive list retrieval method.
     * When exactly one field is selected (a repeated name, as in {@code ["a", "a"]}, counts as one field) into a scalar
     * {@code rowType} (a BSON value type such as {@link org.bson.types.Binary Binary},
     * {@link org.bson.types.Code Code} or {@link org.bson.types.Symbol Symbol} included), that field's value is extracted directly;
     * a dotted path such as {@code address.city} resolves the nested value, and a document that lacks the field
     * yields a {@code null} element instead of its converted {@code _id}. Result types that can directly hold a
     * {@link Document} (such as {@code Object} or {@link Bson}) receive the raw projected documents.</p>
     *
     * <p>An object-array or {@link Collection} {@code rowType} (such as {@code Object[]} or {@code List}) is read from
     * each document's sole non-{@code _id} field (a projected array field reads into a {@code List}), and a document with
     * several non-{@code _id} fields fails the returned future. Unlike for a single field selected into a scalar type, a
     * document that has only its {@code _id} yields {@code null} when another returned document has a non-{@code _id} field, but its converted
     * {@code _id} when none does. {@code findFirst} and {@code stream} instead return each document's field values
     * positionally for such a type ({@code {_id: 7, a: 1}} as {@code [7, 1]}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<String> fields = Arrays.asList("name", "score", "rank");
     * async.list(fields, Filters.gte("score", 90), Sorts.descending("score"), 0, 10, Player.class)
     *      .thenRunAsync(topPlayers -> displayLeaderboard(topPlayers));   // Top 10 high scorers
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code list} operation fails while converting documents or executing the
     * MongoDB command. This includes an {@link IllegalArgumentException} when {@code offset} or {@code count} is negative.</p>
     *
     * @param <T> the target type for document conversion
     * @param selectPropNames collection of field names to include in projection (null for all fields); when {@code count} is positive,
     *        a null name in it fails the returned future with an {@link IllegalArgumentException} (the driver rejects it while encoding
     *        the query; a {@code count} of 0 sends no projection)
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param sort BSON sort criteria to determine document order (null for natural order)
     * @param offset the number of documents to skip before starting to return results
     * @param count the maximum number of documents to return
     * @param rowType the target type for conversion of each document
     * @return a ContinuableFuture that completes with a sorted List of converted entities with projected fields within the range
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see com.mongodb.client.model.Sorts
     */
    public <T> ContinuableFuture<List<T>> list(final Collection<String> selectPropNames, final Bson filter, final Bson sort, final int offset, final int count,
            final Class<T> rowType) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.list(selectPropNames, filter, sort, offset, count, rowType));
    }

    /**
     * Asynchronously retrieves sorted documents with BSON projection matching the filter.
     *
     * <p>This method uses a BSON projection document for complex field inclusion/exclusion patterns,
     * combined with filtering and sorting. The projection parameter provides more control than
     * simple field name lists.</p>
     *
     * <p>For a single-value {@code rowType}, each document's sole non-{@code _id} field is converted. A document
     * that has only its {@code _id} (for example because it lacks the projected field) yields {@code null} (the
     * primitive default, such as {@code 0}, for a primitive class token such as {@code int.class}) when another
     * returned document has the projected field, but its converted {@code _id} when none does. Use
     * {@link #list(Collection, Bson, Bson, Class)} to always get {@code null} for a missing field of a single-value
     * {@code rowType}. An object-array or {@link Collection} {@code rowType} is read the same way, from the sole
     * non-{@code _id} field (unlike {@code findFirst} and {@code stream}, which return each document's field values
     * positionally for such a type), but that advice does not apply to it: every {@code list} overload, the
     * {@link Collection}-selection ones included, yields an {@code _id}-only document's converted {@code _id} for such a
     * type when no returned document has a non-{@code _id} field.
     * Result types that can directly hold a {@link Document} (such as {@code Object} or {@link Bson}) receive the raw
     * projected documents.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson projection = Projections.fields(Projections.include("name", "dept"), Projections.excludeId());
     * async.list(projection, Filters.eq("active", true), Sorts.ascending("name"), Employee.class)
     *      .thenRunAsync(employees -> processEmployees(employees));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code list} operation fails while converting documents or executing the
     * MongoDB command.</p>
     *
     * @param <T> the target type for document conversion
     * @param projection BSON projection document for field inclusion/exclusion (null for all fields)
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param sort BSON sort criteria to determine document order (null for natural order)
     * @param rowType the target type for conversion of each document
     * @return a ContinuableFuture that completes with a sorted List of converted entities with projected fields
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see com.mongodb.client.model.Projections
     * @see com.mongodb.client.model.Sorts
     */
    public <T> ContinuableFuture<List<T>> list(final Bson projection, final Bson filter, final Bson sort, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.list(projection, filter, sort, rowType));
    }

    /**
     * Asynchronously retrieves a sorted, paginated list with BSON projection matching the filter.
     *
     * <p>This method provides maximum control over the find operation with BSON projection,
     * filtering, sorting, and pagination. This is the most flexible list retrieval method.</p>
     *
     * <p>For a single-value {@code rowType}, each document's sole non-{@code _id} field is converted. A document
     * that has only its {@code _id} (for example because it lacks the projected field) yields {@code null} (the
     * primitive default, such as {@code 0}, for a primitive class token such as {@code int.class}) when another
     * returned document has the projected field, but its converted {@code _id} when none does. Use
     * {@link #list(Collection, Bson, Bson, int, int, Class)} to always get {@code null} for a missing field of a
     * single-value {@code rowType}. An object-array or {@link Collection} {@code rowType} is read the same way, from the
     * sole non-{@code _id} field (unlike {@code findFirst} and {@code stream}, which return each document's field values
     * positionally for such a type), but that advice does not apply to it: every {@code list} overload, the
     * {@link Collection}-selection ones included, yields an {@code _id}-only document's converted {@code _id} for such a
     * type when no returned document has a non-{@code _id} field. Result types that can directly hold a {@link Document}
     * (such as {@code Object} or {@link Bson}) receive the raw projected documents.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson projection = Projections.fields(Projections.include("name", "score"), Projections.excludeId());
     * async.list(projection, Filters.gte("level", 10), Sorts.descending("score"), 0, 20, Player.class)
     *      .thenRunAsync(topPlayers -> updateLeaderboard(topPlayers));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code list} operation fails while converting documents or executing the
     * MongoDB command. This includes an {@link IllegalArgumentException} when {@code offset} or {@code count} is negative.</p>
     *
     * @param <T> the target type for document conversion
     * @param projection BSON projection document for field inclusion/exclusion (null for all fields)
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param sort BSON sort criteria to determine document order (null for natural order)
     * @param offset the number of documents to skip before starting to return results
     * @param count the maximum number of documents to return
     * @param rowType the target type for conversion of each document
     * @return a ContinuableFuture that completes with a sorted List of converted entities with projected fields within the range
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see com.mongodb.client.model.Projections
     * @see com.mongodb.client.model.Sorts
     */
    public <T> ContinuableFuture<List<T>> list(final Bson projection, final Bson filter, final Bson sort, final int offset, final int count,
            final Class<T> rowType) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.list(projection, filter, sort, offset, count, rowType));
    }

    /**
     * Asynchronously queries for the given property of the first matching document as a boolean value.
     *
     * <p>Only the named property of the first matched document is read; any remaining documents or
     * fields are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> the future completes with {@code OptionalBoolean.empty()}
     * <i>only</i> when no nonempty document matches the filter. If a nonempty document is found but the named field is
     * absent or BSON null, the future completes with a <i>present</i> {@code OptionalBoolean} holding
     * the primitive default {@code false}. Use
     * {@link #queryForSingleValue(String, Bson, Class) queryForSingleValue(propName, filter, Boolean.class)}
     * if you need to distinguish missing/null fields from a real {@code false}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // thenRunAsync(Consumer) delivers the completed value; ContinuableFuture has no thenAccept.
     * async.queryForBoolean("isActive", Filters.eq("userId", "123"))
     *      .thenRunAsync((OptionalBoolean active) ->                  // a matching doc -> present
     *          System.out.println("Active: " + active.orElse(false)));
     *
     * // Block for the value when needed (get() throws InterruptedException, ExecutionException):
     * OptionalBoolean active = async.queryForBoolean("isActive", Filters.eq("userId", "123")).get();
     * // returns OptionalBoolean.of(true) when the matched doc's "isActive" is true
     *
     * // No document matches the filter:
     * OptionalBoolean none = async.queryForBoolean("isActive", Filters.eq("userId", "absent")).get();
     * // returns OptionalBoolean.empty(); none.isPresent() == false
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code queryForBoolean} operation fails while converting documents or
     * executing the MongoDB command, for example with an {@link IllegalArgumentException} when the stored value cannot be converted to
     * {@code Boolean} (such as an int64, double or {@code Decimal128} value, an int32 other than {@code 1}/{@code 0}/{@code -1}, or
     * text such as {@code "yes"} once its surrounding whitespace is ignored; empty or whitespace-only text is {@code false}, not a
     * failure; see {@link MongoDBBase}).</p>
     *
     * @param propName the name of the boolean property to retrieve
     * @param filter the query filter to match documents (must not be null)
     * @return a {@code ContinuableFuture} that completes with a <i>present</i> {@code OptionalBoolean}
     *         holding the field value (or {@code false} for missing/null, or for blank text) when a nonempty document
     *         matches; {@code OptionalBoolean.empty()} when no nonempty document matches
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see OptionalBoolean
     * @see MongoCollectionExecutor#queryForBoolean(String, Bson)
     * @see #queryForSingleValue(String, Bson, Class)
     */
    @Beta
    public ContinuableFuture<OptionalBoolean> queryForBoolean(final String propName, final Bson filter)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(propName, cs.propName);
        N.checkArgNotNull(filter, cs.filter);

        return asyncExecutor.execute(() -> collectionExecutor.queryForBoolean(propName, filter));
    }

    /**
     * Asynchronously queries for the given property of the first matching document as a char value.
     *
     * <p>Only the named property of the first matched document is read; any remaining documents or
     * fields are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> the future completes with {@code OptionalChar.empty()}
     * <i>only</i> when no nonempty document matches the filter. If a nonempty document is found but the named field is
     * absent or BSON null, the future completes with a <i>present</i> {@code OptionalChar} holding the
     * primitive default {@code (char) 0} (the NUL character). Use
     * {@link #queryForSingleValue(String, Bson, Class) queryForSingleValue(propName, filter, Character.class)}
     * if you need to distinguish missing/null fields from a real {@code (char) 0}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // thenRunAsync(Consumer) delivers the value; ifPresent runs only when a document matched.
     * async.queryForChar("grade", Filters.eq("studentId", "456"))
     *      .thenRunAsync((OptionalChar grade) -> grade.ifPresent(g -> System.out.println("Grade: " + g)));
     * // OptionalChar.empty() when no doc matches; present (default NUL char) if matched but field absent/null
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code queryForChar} operation fails while converting documents or
     * executing the MongoDB command.</p>
     *
     * @param propName the name of the character property to retrieve
     * @param filter the query filter to match documents (must not be null)
     * @return a {@code ContinuableFuture} that completes with a <i>present</i> {@code OptionalChar}
     *         holding the field value (or the default {@code char} for missing/null) when a nonempty
     *         document matches; {@code OptionalChar.empty()} when no nonempty document matches
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see OptionalChar
     * @see MongoCollectionExecutor#queryForChar(String, Bson)
     * @see #queryForSingleValue(String, Bson, Class)
     */
    @Beta
    public ContinuableFuture<OptionalChar> queryForChar(final String propName, final Bson filter)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(propName, cs.propName);
        N.checkArgNotNull(filter, cs.filter);

        return asyncExecutor.execute(() -> collectionExecutor.queryForChar(propName, filter));
    }

    /**
     * Asynchronously queries for the given property of the first matching document as a byte value.
     *
     * <p>Only the named property of the first matched document is read; any remaining documents or
     * fields are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> the future completes with {@code OptionalByte.empty()}
     * <i>only</i> when no nonempty document matches the filter. If a nonempty document is found but the named field is
     * absent or BSON null, the future completes with a <i>present</i> {@code OptionalByte} holding the
     * primitive default {@code (byte) 0}. Use
     * {@link #queryForSingleValue(String, Bson, Class) queryForSingleValue(propName, filter, Byte.class)}
     * if you need to distinguish missing/null fields from a real {@code 0}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // thenRunAsync(Consumer) delivers the value; ContinuableFuture has no thenAccept.
     * async.queryForByte("priority", Filters.eq("taskId", "789"))
     *      .thenRunAsync((OptionalByte priority) -> priority.ifPresent(p -> System.out.println("Priority: " + p)));
     * // OptionalByte.empty() when no doc matches; present (default 0) if matched but field absent/null
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code queryForByte} operation fails while converting documents or
     * executing the MongoDB command.</p>
     *
     * <p>Numeric conversion that exceeds the requested target range fails with {@link ArithmeticException};
     * this failure is reported by exceptional completion of the returned future.</p>
     *
     * @param propName the name of the byte property to retrieve
     * @param filter the query filter to match documents (must not be null)
     * @return a {@code ContinuableFuture} that completes with a <i>present</i> {@code OptionalByte}
     *         holding the field value (or {@code 0} for missing/null) when a nonempty document
     *         matches; {@code OptionalByte.empty()} when no nonempty document matches
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see OptionalByte
     * @see MongoCollectionExecutor#queryForByte(String, Bson)
     * @see #queryForSingleValue(String, Bson, Class)
     */
    @Beta
    public ContinuableFuture<OptionalByte> queryForByte(final String propName, final Bson filter)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(propName, cs.propName);
        N.checkArgNotNull(filter, cs.filter);

        return asyncExecutor.execute(() -> collectionExecutor.queryForByte(propName, filter));
    }

    /**
     * Asynchronously queries for the given property of the first matching document as a short value.
     *
     * <p>Only the named property of the first matched document is read; any remaining documents or
     * fields are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> the future completes with {@code OptionalShort.empty()}
     * <i>only</i> when no nonempty document matches the filter. If a nonempty document is found but the named field is
     * absent or BSON null, the future completes with a <i>present</i> {@code OptionalShort} holding the
     * primitive default {@code (short) 0}. Use
     * {@link #queryForSingleValue(String, Bson, Class) queryForSingleValue(propName, filter, Short.class)}
     * if you need to distinguish missing/null fields from a real {@code 0}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // thenRunAsync(Consumer) delivers the value; ContinuableFuture has no thenAccept.
     * async.queryForShort("year", Filters.eq("eventId", "2024"))
     *      .thenRunAsync((OptionalShort year) -> year.ifPresent(y -> System.out.println("Year: " + y)));
     * // OptionalShort.empty() when no doc matches; present (default 0) if matched but field absent/null
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code queryForShort} operation fails while converting documents or
     * executing the MongoDB command.</p>
     *
     * <p>Numeric conversion that exceeds the requested target range fails with {@link ArithmeticException};
     * this failure is reported by exceptional completion of the returned future.</p>
     *
     * @param propName the name of the short property to retrieve
     * @param filter the query filter to match documents (must not be null)
     * @return a {@code ContinuableFuture} that completes with a <i>present</i> {@code OptionalShort}
     *         holding the field value (or {@code 0} for missing/null) when a nonempty document
     *         matches; {@code OptionalShort.empty()} when no nonempty document matches
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see OptionalShort
     * @see MongoCollectionExecutor#queryForShort(String, Bson)
     * @see #queryForSingleValue(String, Bson, Class)
     */
    @Beta
    public ContinuableFuture<OptionalShort> queryForShort(final String propName, final Bson filter)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(propName, cs.propName);
        N.checkArgNotNull(filter, cs.filter);

        return asyncExecutor.execute(() -> collectionExecutor.queryForShort(propName, filter));
    }

    /**
     * Asynchronously queries for the given property of the first matching document as an int value.
     *
     * <p>Only the named property of the first matched document is read; any remaining documents or
     * fields are ignored. Commonly used for counter-style fields.</p>
     *
     * <p><b>Empty vs. present semantics:</b> the future completes with {@code OptionalInt.empty()}
     * <i>only</i> when no nonempty document matches the filter. If a nonempty document is found but the named field is
     * absent or BSON null, the future completes with a <i>present</i> {@code OptionalInt} holding the
     * primitive default {@code 0}. Use
     * {@link #queryForSingleValue(String, Bson, Class) queryForSingleValue(propName, filter, Integer.class)}
     * if you need to distinguish missing/null fields from a real {@code 0}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // thenRunAsync(Consumer) delivers the value; ContinuableFuture has no thenAccept.
     * async.queryForInt("age", Filters.eq("userId", "user123"))
     *      .thenRunAsync((OptionalInt age) -> System.out.println("Age: " + age.orElse(0)));
     *
     * // Block for the value:
     * OptionalInt age = async.queryForInt("age", Filters.eq("userId", "user123")).get();
     * // returns OptionalInt.of(30) for a matched doc; OptionalInt.empty() if none match
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code queryForInt} operation fails while converting documents or
     * executing the MongoDB command.</p>
     *
     * <p>Numeric conversion that exceeds the requested target range fails with {@link ArithmeticException};
     * this failure is reported by exceptional completion of the returned future.</p>
     *
     * @param propName the name of the integer property to retrieve
     * @param filter the query filter to match documents (must not be null)
     * @return a {@code ContinuableFuture} that completes with a <i>present</i> {@code OptionalInt}
     *         holding the field value (or {@code 0} for missing/null) when a nonempty document
     *         matches; {@code OptionalInt.empty()} when no nonempty document matches
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see OptionalInt
     * @see MongoCollectionExecutor#queryForInt(String, Bson)
     * @see #queryForSingleValue(String, Bson, Class)
     */
    @Beta
    public ContinuableFuture<OptionalInt> queryForInt(final String propName, final Bson filter)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(propName, cs.propName);
        N.checkArgNotNull(filter, cs.filter);

        return asyncExecutor.execute(() -> collectionExecutor.queryForInt(propName, filter));
    }

    /**
     * Asynchronously queries for the given property of the first matching document as a long value.
     *
     * <p>Only the named property of the first matched document is read; any remaining documents or
     * fields are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> the future completes with {@code OptionalLong.empty()}
     * <i>only</i> when no nonempty document matches the filter. If a nonempty document is found but the named field is
     * absent or BSON null, the future completes with a <i>present</i> {@code OptionalLong} holding the
     * primitive default {@code 0L}. Use
     * {@link #queryForSingleValue(String, Bson, Class) queryForSingleValue(propName, filter, Long.class)}
     * if you need to distinguish missing/null fields from a real {@code 0L}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // thenRunAsync(Consumer) delivers the value; ContinuableFuture has no thenAccept.
     * async.queryForLong("timestamp", Filters.eq("eventId", "evt123"))
     *      .thenRunAsync((OptionalLong ts) -> ts.ifPresent(t -> System.out.println("Timestamp: " + t)));
     * // OptionalLong.empty() when no doc matches; present (default 0L) if matched but field absent/null
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code queryForLong} operation fails while converting documents or
     * executing the MongoDB command.</p>
     *
     * <p>Numeric conversion that exceeds the requested target range fails with {@link ArithmeticException};
     * this failure is reported by exceptional completion of the returned future.</p>
     *
     * @param propName the name of the long property to retrieve
     * @param filter the query filter to match documents (must not be null)
     * @return a {@code ContinuableFuture} that completes with a <i>present</i> {@code OptionalLong}
     *         holding the field value (or {@code 0L} for missing/null) when a nonempty document
     *         matches; {@code OptionalLong.empty()} when no nonempty document matches
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see OptionalLong
     * @see MongoCollectionExecutor#queryForLong(String, Bson)
     * @see #queryForSingleValue(String, Bson, Class)
     */
    @Beta
    public ContinuableFuture<OptionalLong> queryForLong(final String propName, final Bson filter)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(propName, cs.propName);
        N.checkArgNotNull(filter, cs.filter);

        return asyncExecutor.execute(() -> collectionExecutor.queryForLong(propName, filter));
    }

    /**
     * Asynchronously queries for the given property of the first matching document as a float value.
     *
     * <p>Only the named property of the first matched document is read; any remaining documents or
     * fields are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> the future completes with {@code OptionalFloat.empty()}
     * <i>only</i> when no nonempty document matches the filter. If a nonempty document is found but the named field is
     * absent or BSON null, the future completes with a <i>present</i> {@code OptionalFloat} holding the
     * primitive default {@code 0.0f}. Use
     * {@link #queryForSingleValue(String, Bson, Class) queryForSingleValue(propName, filter, Float.class)}
     * if you need to distinguish missing/null fields from a real {@code 0.0f}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // thenRunAsync(Consumer) delivers the value; ContinuableFuture has no thenAccept.
     * async.queryForFloat("price", Filters.eq("productId", "prod456"))
     *      .thenRunAsync((OptionalFloat price) -> price.ifPresent(p -> System.out.println("Price: $" + p)));
     * // OptionalFloat.empty() when no doc matches; present (default 0.0f) if matched but field absent/null
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code queryForFloat} operation fails while converting documents or
     * executing the MongoDB command.</p>
     *
     * @param propName the name of the float property to retrieve
     * @param filter the query filter to match documents (must not be null)
     * @return a {@code ContinuableFuture} that completes with a <i>present</i> {@code OptionalFloat}
     *         holding the field value (or {@code 0.0f} for missing/null) when a nonempty document
     *         matches; {@code OptionalFloat.empty()} when no nonempty document matches
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see OptionalFloat
     * @see #queryForDouble(String, Bson)
     * @see MongoCollectionExecutor#queryForFloat(String, Bson)
     * @see #queryForSingleValue(String, Bson, Class)
     */
    @Beta
    public ContinuableFuture<OptionalFloat> queryForFloat(final String propName, final Bson filter)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(propName, cs.propName);
        N.checkArgNotNull(filter, cs.filter);

        return asyncExecutor.execute(() -> collectionExecutor.queryForFloat(propName, filter));
    }

    /**
     * Asynchronously queries for the given property of the first matching document as a double value.
     *
     * <p>Only the named property of the first matched document is read; any remaining documents or
     * fields are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> the future completes with {@code OptionalDouble.empty()}
     * <i>only</i> when no nonempty document matches the filter. If a nonempty document is found but the named field is
     * absent or BSON null, the future completes with a <i>present</i> {@code OptionalDouble} holding
     * the primitive default {@code 0.0d}. Use
     * {@link #queryForSingleValue(String, Bson, Class) queryForSingleValue(propName, filter, Double.class)}
     * if you need to distinguish missing/null fields from a real {@code 0.0d}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // thenRunAsync(Consumer) delivers the value; ContinuableFuture has no thenAccept.
     * async.queryForDouble("averageRating", Filters.eq("movieId", "movie789"))
     *      .thenRunAsync((OptionalDouble rating) -> rating.ifPresent(r -> System.out.println("Rating: " + r)));
     * // OptionalDouble.empty() when no doc matches; present (default 0.0d) if matched but field absent/null
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code queryForDouble} operation fails while converting documents or
     * executing the MongoDB command.</p>
     *
     * @param propName the name of the double property to retrieve
     * @param filter the query filter to match documents (must not be null)
     * @return a {@code ContinuableFuture} that completes with a <i>present</i> {@code OptionalDouble}
     *         holding the field value (or {@code 0.0d} for missing/null) when a nonempty document
     *         matches; {@code OptionalDouble.empty()} when no nonempty document matches
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see OptionalDouble
     * @see #queryForFloat(String, Bson)
     * @see MongoCollectionExecutor#queryForDouble(String, Bson)
     * @see #queryForSingleValue(String, Bson, Class)
     */
    @Beta
    public ContinuableFuture<OptionalDouble> queryForDouble(final String propName, final Bson filter)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(propName, cs.propName);
        N.checkArgNotNull(filter, cs.filter);

        return asyncExecutor.execute(() -> collectionExecutor.queryForDouble(propName, filter));
    }

    /**
     * Asynchronously queries for the given property of the first matching document as a String value.
     *
     * <p>Only the named property of the first matched document is read; any remaining documents or
     * fields are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> the future completes with {@code Nullable.empty()}
     * <i>only</i> when no nonempty document matches the filter. If a nonempty document is found but the named field is
     * absent or BSON null, the future completes with a <i>present-but-null</i> {@code Nullable}
     * ({@code Nullable.of(null)}). {@link Nullable} preserves the distinction between "no document
     * matched" and "document matched but value is null"; use {@link Nullable#isPresent()} and
     * {@link Nullable#isNotNull()} accordingly.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // thenRunAsync(Consumer) delivers the value; ContinuableFuture has no thenAccept.
     * async.queryForString("username", Filters.eq("userId", "user123"))
     *      .thenRunAsync((Nullable<String> name) -> System.out.println("Username: " + name.orElseIfNull("Unknown")));
     * // Nullable.empty() when no doc matches; present-but-null (Nullable.of(null)) if matched but field absent/null.
     * // orElseIfNull covers both cases; orElse("Unknown") would return the present null for a matched doc.
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code queryForString} operation fails while converting documents or
     * executing the MongoDB command.</p>
     *
     * @param propName the name of the string property to retrieve
     * @param filter the query filter to match documents (must not be null)
     * @return a {@code ContinuableFuture} that completes with a <i>present</i> {@code Nullable<String>}
     *         holding the field value (possibly {@code null} for missing/null fields) when a nonempty
     *         document matches; {@code Nullable.empty()} when no nonempty document matches
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see Nullable
     * @see MongoCollectionExecutor#queryForString(String, Bson)
     * @see #queryForSingleValue(String, Bson, Class)
     */
    @Beta
    public ContinuableFuture<Nullable<String>> queryForString(final String propName, final Bson filter)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(propName, cs.propName);
        N.checkArgNotNull(filter, cs.filter);

        return asyncExecutor.execute(() -> collectionExecutor.queryForString(propName, filter));
    }

    /**
     * Asynchronously queries for the given property of the first matching document as a Date value.
     *
     * <p>Only the named property of the first matched document is read; any remaining documents or
     * fields are ignored. Commonly used for timestamp fields such as {@code createdAt},
     * {@code updatedAt}, or {@code lastLogin}.</p>
     *
     * <p><b>Empty vs. present semantics:</b> the future completes with {@code Nullable.empty()}
     * <i>only</i> when no nonempty document matches the filter. If a nonempty document is found but the named field is
     * absent or BSON null, the future completes with a <i>present-but-null</i> {@code Nullable}
     * ({@code Nullable.of(null)}), preserving the distinction between "no nonempty document matched" and
     * "document matched but value is null".</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // thenRunAsync(Consumer) delivers the value; ContinuableFuture has no thenAccept.
     * async.queryForDate("lastLogin", Filters.eq("username", "john.doe"))
     *      .thenRunAsync((Nullable<Date> date) -> date.ifNotNull(d -> System.out.println("Last login: " + d)));
     * // Nullable.empty() when no doc matches; present-but-null (Nullable.of(null)) if matched but field absent/null
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code queryForDate} operation fails while converting documents or
     * executing the MongoDB command.</p>
     *
     * @param propName the name of the Date property to retrieve
     * @param filter the query filter to match documents (must not be null)
     * @return a {@code ContinuableFuture} that completes with a <i>present</i> {@code Nullable<Date>}
     *         holding the field value (possibly {@code null} for missing/null fields) when a nonempty
     *         document matches; {@code Nullable.empty()} when no nonempty document matches
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see Nullable
     * @see Date
     * @see #queryForDate(String, Bson, Class)
     * @see MongoCollectionExecutor#queryForDate(String, Bson)
     * @see #queryForSingleValue(String, Bson, Class)
     */
    @Beta
    public ContinuableFuture<Nullable<Date>> queryForDate(final String propName, final Bson filter)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(propName, cs.propName);
        N.checkArgNotNull(filter, cs.filter);

        return asyncExecutor.execute(() -> collectionExecutor.queryForDate(propName, filter));
    }

    /**
     * Asynchronously queries for the given property of the first matching document as a specific
     * Date subclass value (e.g. {@link java.sql.Timestamp}).
     *
     * <p>Only the named property of the first matched document is read; any remaining documents or
     * fields are ignored. The value is converted to the requested {@code Date} subclass.</p>
     *
     * <p><b>Empty vs. present semantics:</b> the future completes with {@code Nullable.empty()}
     * <i>only</i> when no nonempty document matches the filter. If a nonempty document is found but the named field is
     * absent or BSON null, the future completes with a <i>present-but-null</i> {@code Nullable}
     * ({@code Nullable.of(null)}), preserving the distinction between "no nonempty document matched" and
     * "document matched but value is null".</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // thenRunAsync(Consumer) delivers the value; ContinuableFuture has no thenAccept.
     * async.queryForDate("timestamp", Filters.eq("eventId", "evt123"), java.sql.Timestamp.class)
     *      .thenRunAsync((Nullable<java.sql.Timestamp> ts) ->
     *          ts.ifNotNull(t -> System.out.println("SQL Timestamp: " + t)));
     * // Nullable.empty() when no doc matches; present-but-null if matched but field absent/null
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code queryForDate} operation fails while converting documents or
     * executing the MongoDB command.</p>
     *
     * @param <T> the specific Date subclass type
     * @param propName the name of the Date property to retrieve
     * @param filter the query filter to match documents (must not be null)
     * @param valueType the Class object representing the Date subclass type
     * @return a {@code ContinuableFuture} that completes with a <i>present</i> {@code Nullable<T>}
     *         holding the typed Date value (possibly {@code null} for missing/null fields) when a
     *         nonempty document matches; {@code Nullable.empty()} when no nonempty document matches
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null, or if {@code valueType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #queryForDate(String, Bson)
     * @see MongoCollectionExecutor#queryForDate(String, Bson, Class)
     * @see #queryForSingleValue(String, Bson, Class)
     */
    public <T extends Date> ContinuableFuture<Nullable<T>> queryForDate(final String propName, final Bson filter, final Class<T> valueType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(propName, cs.propName);
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(valueType, cs.valueType);

        return asyncExecutor.execute(() -> collectionExecutor.queryForDate(propName, filter, valueType));
    }

    /**
     * Asynchronously queries for the given property of the first matching document, converted to the
     * specified type.
     *
     * <p>Only the named property of the first matched document is read; any remaining documents or
     * fields are ignored. Dotted property paths (e.g. {@code "address.city"}) are supported and resolve to the nested
     * value. An embedded document requested as a bean class is read as the embedded document of a bean property is read
     * (the elements of a {@code List<Long>} property become {@code Long}s, a {@code LocalDate} property is read in UTC, a
     * {@code String} or {@code ObjectId} id property takes the document's own {@code id} field, if any, over its {@code _id}),
     * and an array of embedded documents requested as a bean array likewise element by element. Any other value is converted to {@code valueType} via
     * binary-aware scalar conversion: binary payloads can be read as byte arrays or readable {@link java.nio.ByteBuffer} values;
     * a BSON date requested as {@link java.time.LocalDate}, {@link java.time.LocalDateTime}, {@link java.time.LocalTime},
     * {@link java.time.ZonedDateTime}, {@link java.time.OffsetDateTime}, {@link java.time.OffsetTime}, {@link java.util.Calendar}
     * or {@link javax.xml.datatype.XMLGregorianCalendar} is read in UTC, and so is a number requested as one of them other than
     * {@code OffsetTime} (the instant of its epoch milliseconds), while text is read by the library's text conversion (see
     * {@linkplain MongoDBBase##date-time Date-Time Conversion});
     * text enclosed in {@code [...]} requested as an array type whose elements accept text (such as {@code String[]} or
     * {@code Object[]}) is parsed as the JSON array text earlier versions stored for an array ({@code "[a, b]"} becomes
     * {@code {"a", "b"}}; text that does not parse becomes the single element); other values use
     * {@link com.landawn.abacus.util.N#convert(Object, Class)}.</p>
     *
     * <p><b>Empty vs. present semantics:</b> the future completes with {@code Nullable.empty()} when no nonempty document is found.
     * For a matched document, the {@code Nullable} holds the converted field value. A missing or BSON {@code null} field
     * produces a present-but-null {@code Nullable} for a wrapper or reference {@code valueType}. A primitive class token,
     * such as {@code int.class}, instead produces the primitive default value, such as {@code 0}, and a holder {@code valueType} whose
     * default value is not {@code null} (such as {@code Optional.class}, {@code OptionalInt.class}, {@code Nullable.class} or
     * {@code Holder.class}) produces its empty holder, such as {@code Optional.empty()}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // thenRunAsync(Consumer) delivers the value; ContinuableFuture has no thenAccept.
     * async.queryForSingleValue("metadata", Filters.eq("docId", "doc123"), MetadataClass.class)
     *      .thenRunAsync((Nullable<MetadataClass> meta) -> meta.ifNotNull(m -> processMetadata(m)));
     * // Nullable.empty() when no doc matches; present-but-null (Nullable.of(null)) if matched but field absent/null
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code queryForSingleValue} operation fails while converting documents or
     * executing the MongoDB command. This includes an {@link IllegalArgumentException} when the selected value cannot be converted to
     * {@code valueType}, a {@link ClassCastException} when a dotted property path traverses a non-null value that is not a Document, and
     * the failure of constructing or populating a result bean.</p>
     *
     * <p>Numeric conversion that exceeds the requested target range fails with {@link ArithmeticException};
     * this failure is reported by exceptional completion of the returned future.</p>
     *
     * @param <V> the type of the value to retrieve
     * @param propName the name of the property to retrieve
     * @param filter the query filter to match documents (must not be null)
     * @param valueType the Class object representing the value type
     * @return a {@code ContinuableFuture} that completes with a <i>present</i> {@code Nullable<V>}
     *         holding the converted value (possibly {@code null} for missing/null fields) when a
     *         nonempty document matches; {@code Nullable.empty()} when no nonempty document is found
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null, or if {@code valueType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see Nullable
     * @see #queryForSingleNonNull(String, Bson, Class)
     * @see MongoCollectionExecutor#queryForSingleValue(String, Bson, Class)
     */
    public <V> ContinuableFuture<Nullable<V>> queryForSingleValue(final String propName, final Bson filter, final Class<V> valueType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(propName, cs.propName);
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(valueType, cs.valueType);

        return asyncExecutor.execute(() -> collectionExecutor.queryForSingleValue(propName, filter, valueType));
    }

    /**
     * Asynchronously queries for the given property of the first matching document, converted to the
     * specified type and wrapped in an {@link Optional} that is guaranteed non-null when present.
     *
     * <p>Only the named property of the first matched document is read; any remaining documents or
     * fields are ignored. Dotted property paths (e.g. {@code "address.city"}) are supported and resolve to the nested
     * value, and the value is converted as by {@link #queryForSingleValue(String, Bson, Class)} (an embedded document
     * requested as a bean class is read as the embedded document of a bean property is read).</p>
     *
     * <p><b>Empty vs. present semantics:</b> the future completes with {@code Optional.empty()} when no nonempty document is found.
     * For a matched document, its selected field is converted before {@link Optional#of(Object)} wraps the result.
     * If conversion yields {@code null}, the future completes exceptionally with {@link NullPointerException}.
     * Missing or BSON {@code null} fields yield {@code null} for wrapper and reference type tokens, but a primitive token,
     * such as {@code int.class}, yields its non-null boxed default, and a holder token whose default value is not {@code null}
     * (such as {@code Optional.class}, {@code OptionalInt.class}, {@code Nullable.class} or {@code Holder.class}) yields its
     * empty holder, such as {@code Optional.empty()}, wrapped as a present {@code Optional} (no {@link NullPointerException}).
     * Use {@link #queryForSingleValue(String, Bson, Class)} with a wrapper or reference type when a matched-but-null value
     * must be represented.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // thenRunAsync(Consumer) delivers the value; ContinuableFuture has no thenAccept.
     * async.queryForSingleNonNull("config", Filters.eq("appId", "app123"), ConfigClass.class)
     *      .thenRunAsync((Optional<ConfigClass> config) -> config.ifPresent(c -> applyConfiguration(c)));
     * // Optional.empty() when no doc matches; completes exceptionally (NullPointerException) if matched but value is null
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code queryForSingleNonNull} operation fails while converting documents
     * or executing the MongoDB command. This includes a {@link NullPointerException} when conversion of the selected field of a matched, nonempty document
     * yields {@code null}, and the failures listed for {@link #queryForSingleValue(String, Bson, Class)}.</p>
     *
     * <p>Numeric conversion that exceeds the requested target range fails with {@link ArithmeticException};
     * this failure is reported by exceptional completion of the returned future.</p>
     *
     * @param <V> the type of the value to retrieve
     * @param propName the name of the property to retrieve
     * @param filter the query filter to match documents (must not be null)
     * @param valueType the Class object representing the value type
     * @return a {@code ContinuableFuture} that completes with a <i>present</i> {@code Optional<V>}
     *         holding the non-null converted value when a document is matched; {@code Optional.empty()} when no nonempty document is found
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null, or if {@code valueType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see Optional
     * @see #queryForSingleValue(String, Bson, Class)
     * @see MongoCollectionExecutor#queryForSingleNonNull(String, Bson, Class)
     */
    public <V> ContinuableFuture<Optional<V>> queryForSingleNonNull(final String propName, final Bson filter, final Class<V> valueType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(propName, cs.propName);
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(valueType, cs.valueType);

        return asyncExecutor.execute(() -> collectionExecutor.queryForSingleNonNull(propName, filter, valueType));
    }

    /**
     * Asynchronously queries for documents and returns results as a Dataset.
     *
     * <p>Retrieves all documents matching the filter and returns them as a Dataset,
     * which provides tabular data manipulation capabilities similar to a database result set.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.query(Filters.eq("status", "active"))
     *      .thenRunAsync(dataset -> dataset.forEach(row -> System.out.println(row)));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code query} operation fails while converting documents or executing the
     * MongoDB command.</p>
     *
     * @param filter the query filter to match documents (must not be null)
     * @return a ContinuableFuture that completes with a Dataset containing the query results; its columns are the fields of the
     *         returned documents, so when no document matches it is empty and has no columns
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see Dataset
     * @see #query(Bson, Class)
     */
    public ContinuableFuture<Dataset> query(final Bson filter) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);

        return asyncExecutor.execute(() -> collectionExecutor.query(filter));
    }

    /**
     * Asynchronously queries for documents with results mapped to a specific row type.
     *
     * <p>Retrieves documents matching the filter and maps each document to the specified
     * row type for type-safe data access within the Dataset.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.query(Filters.eq("category", "electronics"), Product.class)
     *      .thenRunAsync(dataset -> dataset.toList(Product.class).forEach(product -> processProduct(product)));
     * // Dataset.forEach(...) would hand each row to the consumer as a DisposableObjArray, not a Product
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code query} operation fails while converting documents or executing the
     * MongoDB command. This includes an {@link IllegalArgumentException} when {@code rowType} is not a supported row type (such as
     * {@code String}, {@code MutableInt} or {@code Pair}), and one when {@code rowType} is a single-value class and a returned document
     * holds a field besides {@code _id}, or a value cannot be converted to it (see {@code rowType}).</p>
     *
     * @param filter the query filter to match documents (must not be null)
     * @param rowType the Dataset row type: a bean class, a Map or {@link Document} class, or a single-value class (see
     *        {@linkplain AsyncMongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types}). Without a projection a stored
     *        document holds its {@code _id} besides its other fields, so here a single-value class reads only documents that hold nothing
     *        but {@code _id} (column {@code _id}); select one field ({@link #query(Collection, Bson, Class)}) or use a projection that
     *        leaves one field ({@link #query(Bson, Bson, Bson, Class)})
     * @return a ContinuableFuture that completes with a typed Dataset containing the query results; when no document matches it
     *         is empty and has no columns (use {@link #query(Collection, Bson, Class)} to keep named columns)
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see Dataset
     * @see #query(Bson)
     */
    public ContinuableFuture<Dataset> query(final Bson filter, final Class<?> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.query(filter, rowType));
    }

    /**
     * Asynchronously queries for documents with pagination support.
     *
     * <p>Retrieves a subset of documents matching the filter, starting at the specified offset
     * and limited to the specified count. Useful for implementing pagination in applications.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.query(Filters.eq("type", "article"), 20, 10, Article.class)
     *      .thenRunAsync(dataset -> displayPage(dataset));   // Shows articles 21-30
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code query} operation fails while converting documents or executing the
     * MongoDB command. This includes an {@link IllegalArgumentException} when {@code offset} or {@code count} is negative, and an {@link
     * IllegalArgumentException} when {@code rowType} is not a supported row type (such as {@code String}, {@code MutableInt} or
     * {@code Pair}), and one when {@code rowType} is a single-value class and a returned document holds a field besides {@code _id}, or
     * a value cannot be converted to it (see {@code rowType}).</p>
     *
     * @param filter the query filter to match documents (must not be null)
     * @param offset the number of documents to skip
     * @param count the maximum number of documents to return
     * @param rowType the Dataset row type: a bean class, a Map or {@link Document} class, or a single-value class (see
     *        {@linkplain AsyncMongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types}). Without a projection a stored
     *        document holds its {@code _id} besides its other fields, so here a single-value class reads only documents that hold nothing
     *        but {@code _id} (column {@code _id}); select one field ({@link #query(Collection, Bson, int, int, Class)}) or use a projection
     *        that leaves one field ({@link #query(Bson, Bson, Bson, int, int, Class)})
     * @return a ContinuableFuture that completes with a typed Dataset containing the paginated results; when no document matches
     *         it is empty and has no columns (use {@link #query(Collection, Bson, int, int, Class)} to keep named columns)
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see Dataset
     * @see #query(Bson, Class)
     */
    public ContinuableFuture<Dataset> query(final Bson filter, final int offset, final int count, final Class<?> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.query(filter, offset, count, rowType));
    }

    /**
     * Asynchronously queries for specific fields from matching documents.
     *
     * <p>Retrieves only the specified fields from documents matching the filter,
     * reducing network overhead and improving query performance. A dotted field name such as
     * {@code "address.city"} becomes a column holding the nested value.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.query(Arrays.asList("name", "email"), Filters.eq("role", "admin"), User.class)
     *      .thenRunAsync(dataset -> exportToCSV(dataset));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code query} operation fails while converting documents or executing the
     * MongoDB command. This includes an {@link IllegalArgumentException} when {@code rowType} is not a supported row type (such as
     * {@code String}, {@code MutableInt} or {@code Pair}) or a single-value class cannot read the selected fields (see {@code rowType}),
     * and a {@link ClassCastException} when a dotted field name traverses a non-null value that is not a Document.</p>
     *
     * @param selectPropNames the collection of BSON field names to include in the projection (null or empty for all fields); each name
     *        is a Dataset column, so a null or duplicated name fails the returned future with an {@link IllegalArgumentException}, even
     *        when no document matches
     * @param filter the query filter to match documents (must not be null)
     * @param rowType the Dataset row type: a bean class, a Map or {@link Document} class, or a single-value class (see
     *        {@linkplain AsyncMongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types}), which needs exactly one selected
     *        field: the Dataset then has that one column, each cell the field's value converted to {@code rowType} ({@code null} when it
     *        is missing); with null or empty {@code selectPropNames} it is read as by {@link #query(Bson, Class)}. Two or more selected
     *        fields fail the returned future with an {@link IllegalArgumentException} once a document is returned
     * @return a ContinuableFuture that completes with a typed Dataset containing projected results
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see Dataset
     * @see com.mongodb.client.model.Projections
     */
    public ContinuableFuture<Dataset> query(final Collection<String> selectPropNames, final Bson filter, final Class<?> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.query(selectPropNames, filter, rowType));
    }

    /**
     * Asynchronously queries for specific fields with pagination support.
     *
     * <p>Combines field projection with pagination, retrieving only specified fields
     * from a subset of matching documents. A dotted field name such as {@code "address.city"}
     * becomes a column holding the nested value.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.query(Arrays.asList("title", "author"), Filters.eq("genre", "fiction"), 0, 20, Book.class)
     *      .thenRunAsync(dataset -> displayBookList(dataset));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code query} operation fails while converting documents or executing the
     * MongoDB command. This includes an {@link IllegalArgumentException} when {@code offset} or {@code count} is negative, an {@link
     * IllegalArgumentException} when {@code rowType} is not a supported row type (such as {@code String}, {@code MutableInt} or
     * {@code Pair}) or a single-value class cannot read the selected fields (see {@code rowType}), and a {@link ClassCastException} when
     * a dotted field name traverses a non-null value that is not a Document.</p>
     *
     * @param selectPropNames the collection of BSON field names to include in the projection (null or empty for all fields); each name
     *        is a Dataset column, so a null or duplicated name fails the returned future with an {@link IllegalArgumentException}, even
     *        when no document matches or {@code count} is 0
     * @param filter the query filter to match documents (must not be null)
     * @param offset the number of documents to skip
     * @param count the maximum number of documents to return
     * @param rowType the Dataset row type: a bean class, a Map or {@link Document} class, or a single-value class (see
     *        {@linkplain AsyncMongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types}), which needs exactly one selected
     *        field: the Dataset then has that one column, each cell the field's value converted to {@code rowType} ({@code null} when it
     *        is missing); with null or empty {@code selectPropNames} it is read as by {@link #query(Bson, Class)}. Two or more selected
     *        fields fail the returned future with an {@link IllegalArgumentException} once a document is returned
     * @return a ContinuableFuture that completes with a typed Dataset containing paginated projected results
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see Dataset
     */
    public ContinuableFuture<Dataset> query(final Collection<String> selectPropNames, final Bson filter, final int offset, final int count,
            final Class<?> rowType) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.query(selectPropNames, filter, offset, count, rowType));
    }

    /**
     * Asynchronously queries for specific fields with sorting.
     *
     * <p>Retrieves specified fields from documents matching the filter, sorted according
     * to the provided sort specification. A dotted field name such as {@code "address.city"}
     * becomes a column holding the nested value.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.query(Arrays.asList("name", "score"), Filters.gte("score", 80),
     *            Sorts.descending("score"), Student.class)
     *      .thenRunAsync(dataset -> displayTopStudents(dataset));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code query} operation fails while converting documents or executing the
     * MongoDB command. This includes an {@link IllegalArgumentException} when {@code rowType} is not a supported row type (such as
     * {@code String}, {@code MutableInt} or {@code Pair}) or a single-value class cannot read the selected fields (see {@code rowType}),
     * and a {@link ClassCastException} when a dotted field name traverses a non-null value that is not a Document.</p>
     *
     * @param selectPropNames the collection of BSON field names to include in the projection (null or empty for all fields); each name
     *        is a Dataset column, so a null or duplicated name fails the returned future with an {@link IllegalArgumentException}, even
     *        when no document matches
     * @param filter the query filter to match documents (must not be null)
     * @param sort the sort specification (null for natural order)
     * @param rowType the Dataset row type: a bean class, a Map or {@link Document} class, or a single-value class (see
     *        {@linkplain AsyncMongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types}), which needs exactly one selected
     *        field: the Dataset then has that one column, each cell the field's value converted to {@code rowType} ({@code null} when it
     *        is missing); with null or empty {@code selectPropNames} it is read as by {@link #query(Bson, Class)}. Two or more selected
     *        fields fail the returned future with an {@link IllegalArgumentException} once a document is returned
     * @return a ContinuableFuture that completes with a typed Dataset containing sorted projected results
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see Dataset
     * @see com.mongodb.client.model.Sorts
     */
    public ContinuableFuture<Dataset> query(final Collection<String> selectPropNames, final Bson filter, final Bson sort, final Class<?> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.query(selectPropNames, filter, sort, rowType));
    }

    /**
     * Asynchronously queries with projection, filtering, sorting, and pagination.
     *
     * <p>Comprehensive query method combining all query features: field projection,
     * filtering, sorting, and pagination for maximum control over query results. A dotted field
     * name such as {@code "address.city"} becomes a column holding the nested value, read from the
     * returned document rather than converted through {@code rowType}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.query(Arrays.asList("productName", "price"), Filters.eq("inStock", true),
     *            Sorts.ascending("price"), 0, 50, Product.class)
     *      .thenRunAsync(dataset -> displayProductCatalog(dataset));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code query} operation fails while converting documents or executing the
     * MongoDB command. This includes an {@link IllegalArgumentException} when {@code offset} or {@code count} is negative, an {@link
     * IllegalArgumentException} when {@code rowType} is not a supported row type (such as {@code String}, {@code MutableInt} or
     * {@code Pair}) or a single-value class cannot read the selected fields (see {@code rowType}), and a {@link ClassCastException} when
     * a dotted field name traverses a non-null value that is not a Document.</p>
     *
     * @param selectPropNames the collection of BSON field names to include in the projection (null or empty for all fields); each name
     *        is a Dataset column, so a null or duplicated name fails the returned future with an {@link IllegalArgumentException}, even
     *        when no document matches or {@code count} is 0
     * @param filter the query filter to match documents (must not be null)
     * @param sort the sort specification (null for natural order)
     * @param offset the number of documents to skip
     * @param count the maximum number of documents to return
     * @param rowType the Dataset row type: a bean class, a Map or {@link Document} class, or a single-value class (see
     *        {@linkplain AsyncMongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types}), which needs exactly one selected
     *        field: the Dataset then has that one column, each cell the field's value converted to {@code rowType} ({@code null} when it
     *        is missing); with null or empty {@code selectPropNames} it is read as by {@link #query(Bson, Class)}. Two or more selected
     *        fields fail the returned future with an {@link IllegalArgumentException} once a document is returned
     * @return a ContinuableFuture that completes with a typed Dataset containing the complete query results
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see Dataset
     */
    public ContinuableFuture<Dataset> query(final Collection<String> selectPropNames, final Bson filter, final Bson sort, final int offset, final int count,
            final Class<?> rowType) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.query(selectPropNames, filter, sort, offset, count, rowType));
    }

    /**
     * Asynchronously queries with BSON projection, filtering, and sorting.
     *
     * <p>Uses a BSON projection document for complex field projections including
     * computed fields, array slicing, and nested field selection.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson projection = Projections.fields(
     *     Projections.include("name", "tags"),
     *     Projections.slice("comments", 5)
     * );
     * async.query(projection, Filters.eq("published", true), Sorts.descending("date"), Post.class)
     *      .thenRunAsync(dataset -> renderBlogPosts(dataset));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code query} operation fails while converting documents or executing the
     * MongoDB command. This includes an {@link IllegalArgumentException} when {@code rowType} is not a supported row type (such as
     * {@code String}, {@code MutableInt} or {@code Pair}), and one when {@code rowType} is a single-value class and a returned document
     * holds two or more fields besides {@code _id} or a field other than the one column's, or documents are returned and none of them
     * holds a field, or a value cannot be converted to it (see {@code rowType}).</p>
     *
     * @param projection the BSON projection specification (null for all fields)
     * @param filter the query filter to match documents (must not be null)
     * @param sort the sort specification (null for natural order)
     * @param rowType the Dataset row type: a bean class, a Map or {@link Document} class, or a single-value class (see
     *        {@linkplain AsyncMongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types}), which needs a projection that
     *        leaves one field, so it must exclude {@code _id} unless {@code _id} is that field (for example
     *        {@code Projections.fields(Projections.include("v"), Projections.excludeId())} gives the column {@code v})
     * @return a ContinuableFuture that completes with a typed Dataset containing projected and sorted results; when no document
     *         matches it is empty and has no columns, since the field names inside a {@code Bson} projection are not known (use
     *         {@link #query(Collection, Bson, Bson, Class)} to keep the selected columns)
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see Dataset
     * @see com.mongodb.client.model.Projections
     */
    public ContinuableFuture<Dataset> query(final Bson projection, final Bson filter, final Bson sort, final Class<?> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.query(projection, filter, sort, rowType));
    }

    /**
     * Asynchronously queries with BSON projection, filtering, sorting, and pagination.
     *
     * <p>Complete query method using BSON projection for advanced field selection
     * combined with filtering, sorting, and pagination.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson projection = Projections.exclude("_id", "internalData");
     * async.query(projection, Filters.eq("status", "active"), Sorts.ascending("priority"),
     *            10, 20, Task.class)
     *      .thenRunAsync(dataset -> updateTaskBoard(dataset));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code query} operation fails while converting documents or executing the
     * MongoDB command. This includes an {@link IllegalArgumentException} when {@code offset} or {@code count} is negative, and an {@link
     * IllegalArgumentException} when {@code rowType} is not a supported row type (such as {@code String}, {@code MutableInt} or
     * {@code Pair}), and one when {@code rowType} is a single-value class and a returned document holds two or more fields besides
     * {@code _id} or a field other than the one column's, or documents are returned and none of them holds a field, or a value cannot
     * be converted to it (see {@code rowType}).</p>
     *
     * @param projection the BSON projection specification (null for all fields)
     * @param filter the query filter to match documents (must not be null)
     * @param sort the sort specification (null for natural order)
     * @param offset the number of documents to skip
     * @param count the maximum number of documents to return
     * @param rowType the Dataset row type: a bean class, a Map or {@link Document} class, or a single-value class (see
     *        {@linkplain AsyncMongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types}), which needs a projection that
     *        leaves one field, so it must exclude {@code _id} unless {@code _id} is that field (for example
     *        {@code Projections.fields(Projections.include("v"), Projections.excludeId())} gives the column {@code v})
     * @return a ContinuableFuture that completes with a typed Dataset containing the complete query results; when no document
     *         matches it is empty and has no columns, since the field names inside a {@code Bson} projection are not known (use
     *         {@link #query(Collection, Bson, Bson, int, int, Class)} to keep the selected columns)
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see Dataset
     * @see com.mongodb.client.model.Projections
     */
    public ContinuableFuture<Dataset> query(final Bson projection, final Bson filter, final Bson sort, final int offset, final int count,
            final Class<?> rowType) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.query(projection, filter, sort, offset, count, rowType));
    }

    /**
     * Asynchronously creates a stream of all documents in the collection.
     *
     * <p>Returns a Stream for lazy evaluation and processing of every document in the collection.
     * The stream should be properly closed after use to release resources.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.stream()
     *      .thenRunAsync(stream -> stream.filter(doc -> doc.getInteger("age", 0) > 18)
     *                               .forEach(doc -> processAdultDocument(doc)));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code stream} operation fails while converting documents or executing the
     * MongoDB command. Failures while consuming the returned stream are raised during consumption.</p>
     *
     * <p>If cancellation of the returned future succeeds, any stream created by this operation is closed,
     * including a stream created after cancellation. Cancellation after successful completion returns
     * {@code false} and does not close the delivered stream; the caller must close it after use.</p>
     *
     * @return a ContinuableFuture that completes with a Stream of Document objects representing all documents in the collection
     * @throws IllegalStateException if the backing AsyncExecutor (or {@code abacus-common}'s shared default {@code N.ASYNC_EXECUTOR})
     *         has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #stream(Class)
     * @see #stream(Bson)
     * @see Stream
     * @see Document
     */
    public ContinuableFuture<Stream<Document>> stream() throws IllegalStateException, RejectedExecutionException {
        return executeStream(() -> collectionExecutor.stream());
    }

    /**
     * Asynchronously creates a typed stream of all documents in the collection.
     *
     * <p>Returns a Stream of every document in the collection, each mapped to the specified type for type-safe
     * stream processing operations.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.stream(User.class)
     *      .thenRunAsync(stream -> stream.filter(User::isActive)
     *                               .forEach(user -> sendNotification(user.getEmail())));
     *
     * async.stream((Class<User>) null); // throws IllegalArgumentException (rowType must not be null; no task submitted)
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code stream} operation fails while converting documents or executing the
     * MongoDB command. Failures while consuming the returned stream are raised during consumption.</p>
     *
     * <p>If cancellation of the returned future succeeds, any stream created by this operation is closed,
     * including a stream created after cancellation. Cancellation after successful completion returns
     * {@code false} and does not close the delivered stream; the caller must close it after use.</p>
     *
     * @param <T> the type to map each document to
     * @param rowType the Class object representing the row type
     * @return a ContinuableFuture that completes with a typed Stream of all documents in the collection
     * @throws IllegalArgumentException if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor (or {@code abacus-common}'s shared default {@code N.ASYNC_EXECUTOR})
     *         has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #stream()
     * @see #stream(Bson, Class)
     * @see Stream
     */
    public <T> ContinuableFuture<Stream<T>> stream(final Class<T> rowType) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(rowType, cs.rowType);

        return executeStream(() -> collectionExecutor.stream(rowType));
    }

    /**
     * Asynchronously creates a stream of documents matching the filter.
     *
     * <p>Returns a Stream for lazy evaluation and processing of query results.
     * The stream should be properly closed after use to release resources.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.stream(Filters.eq("type", "log"))
     *      .thenRunAsync(stream -> stream.filter(doc -> doc.getDate("timestamp").after(yesterday))
     *                               .forEach(doc -> processLog(doc)));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code stream} operation fails while converting documents or executing the
     * MongoDB command. Failures while consuming the returned stream are raised during consumption.</p>
     *
     * <p>If cancellation of the returned future succeeds, any stream created by this operation is closed,
     * including a stream created after cancellation. Cancellation after successful completion returns
     * {@code false} and does not close the delivered stream; the caller must close it after use.</p>
     *
     * @param filter the query filter to match documents (must not be null)
     * @return a ContinuableFuture that completes with a Stream of Document objects
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws IllegalStateException if the backing AsyncExecutor (or {@code abacus-common}'s shared default {@code N.ASYNC_EXECUTOR})
     *         has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see Stream
     * @see Document
     */
    public ContinuableFuture<Stream<Document>> stream(final Bson filter) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);

        return executeStream(() -> collectionExecutor.stream(filter));
    }

    /**
     * Asynchronously creates a typed stream of documents matching the filter.
     *
     * <p>Returns a Stream of objects mapped to the specified type for type-safe
     * stream processing operations.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.stream(Filters.eq("department", "sales"), Employee.class)
     *      .thenRunAsync(stream -> stream.map(Employee::getSalary)
     *                               .filter(salary -> salary > 50000)
     *                               .forEach(System.out::println));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code stream} operation fails while converting documents or executing the
     * MongoDB command. Failures while consuming the returned stream are raised during consumption.</p>
     *
     * <p>If cancellation of the returned future succeeds, any stream created by this operation is closed,
     * including a stream created after cancellation. Cancellation after successful completion returns
     * {@code false} and does not close the delivered stream; the caller must close it after use.</p>
     *
     * @param <T> the type to map each document to
     * @param filter the query filter to match documents (must not be null)
     * @param rowType the Class object representing the row type
     * @return a ContinuableFuture that completes with a typed Stream
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor (or {@code abacus-common}'s shared default {@code N.ASYNC_EXECUTOR})
     *         has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see Stream
     */
    public <T> ContinuableFuture<Stream<T>> stream(final Bson filter, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return executeStream(() -> collectionExecutor.stream(filter, rowType));
    }

    /**
     * Asynchronously creates a typed stream with pagination support.
     *
     * <p>Returns a Stream of objects with offset and limit applied for
     * controlled stream processing of large result sets.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.stream(Filters.exists("email"), 100, 50, Customer.class)
     *      .thenRunAsync(stream -> stream.forEach(customer -> sendNewsletter(customer)));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code stream} operation fails while converting documents or executing the
     * MongoDB command. This includes an {@link IllegalArgumentException} when {@code offset} or {@code count} is negative. Failures while
     * consuming the returned stream are raised during consumption.</p>
     *
     * <p>If cancellation of the returned future succeeds, any stream created by this operation is closed,
     * including a stream created after cancellation. Cancellation after successful completion returns
     * {@code false} and does not close the delivered stream; the caller must close it after use.</p>
     *
     * @param <T> the type to map each document to
     * @param filter the query filter to match documents (must not be null)
     * @param offset the number of documents to skip
     * @param count the maximum number of documents to stream
     * @param rowType the Class object representing the row type
     * @return a ContinuableFuture that completes with a paginated typed Stream
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor (or {@code abacus-common}'s shared default {@code N.ASYNC_EXECUTOR})
     *         has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see Stream
     */
    public <T> ContinuableFuture<Stream<T>> stream(final Bson filter, final int offset, final int count, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return executeStream(() -> collectionExecutor.stream(filter, offset, count, rowType));
    }

    /**
     * Asynchronously creates a stream with field projection.
     *
     * <p>Returns a Stream containing only the specified fields from matching documents,
     * reducing memory usage and network overhead. See {@link #stream(Collection, Bson, Bson, Class)}
     * for single-field scalar projection behavior.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.stream(Arrays.asList("orderId", "total"), Filters.eq("status", "completed"), Order.class)
     *      .thenRunAsync(stream -> calculateDailyRevenue(stream));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code stream} operation fails while converting documents or executing the
     * MongoDB command. Failures while consuming the returned stream are raised during consumption.</p>
     *
     * <p>If cancellation of the returned future succeeds, any stream created by this operation is closed,
     * including a stream created after cancellation. Cancellation after successful completion returns
     * {@code false} and does not close the delivered stream; the caller must close it after use.</p>
     *
     * @param <T> the type to map each document to
     * @param selectPropNames the collection of BSON field names to include in the projection (null or empty for all fields); a null
     *        name in it fails the returned future with an {@link IllegalArgumentException} (the driver rejects it while encoding the
     *        query)
     * @param filter the query filter to match documents (must not be null)
     * @param rowType the Class object representing the row type
     * @return a ContinuableFuture that completes with a projected typed Stream
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor (or {@code abacus-common}'s shared default {@code N.ASYNC_EXECUTOR})
     *         has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see Stream
     * @see #stream(Collection, Bson, Bson, Class)
     */
    public <T> ContinuableFuture<Stream<T>> stream(final Collection<String> selectPropNames, final Bson filter, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return executeStream(() -> collectionExecutor.stream(selectPropNames, filter, rowType));
    }

    /**
     * Asynchronously creates a stream with field projection and pagination.
     *
     * <p>Combines field projection with pagination for efficient streaming
     * of large result sets with reduced data transfer. See {@link #stream(Collection, Bson, Bson, int, int, Class)}
     * for single-field scalar projection behavior.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.stream(Arrays.asList("userId", "action"), Filters.eq("type", "audit"),
     *             0, 1000, AuditLog.class)
     *      .thenRunAsync(stream -> archiveAuditLogs(stream));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code stream} operation fails while converting documents or executing the
     * MongoDB command. This includes an {@link IllegalArgumentException} when {@code offset} or {@code count} is negative. Failures while
     * consuming the returned stream are raised during consumption.</p>
     *
     * <p>If cancellation of the returned future succeeds, any stream created by this operation is closed,
     * including a stream created after cancellation. Cancellation after successful completion returns
     * {@code false} and does not close the delivered stream; the caller must close it after use.</p>
     *
     * @param <T> the type to map each document to
     * @param selectPropNames the collection of BSON field names to include in the projection (null or empty for all fields); when
     *        {@code count} is positive, a null name in it fails the returned future with an {@link IllegalArgumentException} (the driver
     *        rejects it while encoding the query; a {@code count} of 0 sends no projection)
     * @param filter the query filter to match documents (must not be null)
     * @param offset the number of documents to skip
     * @param count the maximum number of documents to stream
     * @param rowType the Class object representing the row type
     * @return a ContinuableFuture that completes with a paginated projected typed Stream
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor (or {@code abacus-common}'s shared default {@code N.ASYNC_EXECUTOR})
     *         has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see Stream
     * @see #stream(Collection, Bson, Bson, int, int, Class)
     */
    public <T> ContinuableFuture<Stream<T>> stream(final Collection<String> selectPropNames, final Bson filter, final int offset, final int count,
            final Class<T> rowType) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return executeStream(() -> collectionExecutor.stream(selectPropNames, filter, offset, count, rowType));
    }

    /**
     * Asynchronously creates a stream with field projection and sorting.
     *
     * <p>Returns a sorted Stream containing only the specified fields from matching documents,
     * ideal for ordered data processing.</p>
     *
     * <p>When exactly one field is selected (a repeated name, as in {@code ["a", "a"]}, counts as one field) into a
     * single-value {@code rowType}, that field's value is extracted
     * directly (a dotted path such as {@code address.city} resolves the nested value), and a document that lacks
     * the field yields a {@code null} element instead of its converted {@code _id}. Result types that can directly
     * hold a {@link Document} (such as {@code Object} or {@link Bson}) receive the raw projected documents.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.stream(Arrays.asList("name", "highScore"), Filters.exists("highScore"),
     *             Sorts.descending("highScore"), Player.class)
     *      .thenRunAsync(stream -> displayLeaderboard(stream));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code stream} operation fails while converting documents or executing the
     * MongoDB command. Failures while consuming the returned stream are raised during consumption.</p>
     *
     * <p>If cancellation of the returned future succeeds, any stream created by this operation is closed,
     * including a stream created after cancellation. Cancellation after successful completion returns
     * {@code false} and does not close the delivered stream; the caller must close it after use.</p>
     *
     * @param <T> the type to map each document to
     * @param selectPropNames the collection of BSON field names to include in the projection (null or empty for all fields); a null
     *        name in it fails the returned future with an {@link IllegalArgumentException} (the driver rejects it while encoding the
     *        query)
     * @param filter the query filter to match documents (must not be null)
     * @param sort the sort specification (null for natural order)
     * @param rowType the Class object representing the row type
     * @return a ContinuableFuture that completes with a sorted projected typed Stream
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor (or {@code abacus-common}'s shared default {@code N.ASYNC_EXECUTOR})
     *         has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see Stream
     * @see com.mongodb.client.model.Sorts
     */
    public <T> ContinuableFuture<Stream<T>> stream(final Collection<String> selectPropNames, final Bson filter, final Bson sort, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return executeStream(() -> collectionExecutor.stream(selectPropNames, filter, sort, rowType));
    }

    /**
     * Asynchronously creates a stream with projection, sorting, and pagination.
     *
     * <p>Complete stream method combining field projection, sorting, and pagination
     * for comprehensive control over streamed data.</p>
     *
     * <p>When exactly one field is selected (a repeated name, as in {@code ["a", "a"]}, counts as one field) into a
     * single-value {@code rowType}, that field's value is extracted
     * directly (a dotted path such as {@code address.city} resolves the nested value), and a document that lacks
     * the field yields a {@code null} element instead of its converted {@code _id}. Result types that can directly
     * hold a {@link Document} (such as {@code Object} or {@link Bson}) receive the raw projected documents.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.stream(Arrays.asList("title", "views"), Filters.eq("published", true),
     *             Sorts.descending("views"), 0, 10, Article.class)
     *      .thenRunAsync(stream -> displayTopArticles(stream));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code stream} operation fails while converting documents or executing the
     * MongoDB command. This includes an {@link IllegalArgumentException} when {@code offset} or {@code count} is negative. Failures while
     * consuming the returned stream are raised during consumption.</p>
     *
     * <p>If cancellation of the returned future succeeds, any stream created by this operation is closed,
     * including a stream created after cancellation. Cancellation after successful completion returns
     * {@code false} and does not close the delivered stream; the caller must close it after use.</p>
     *
     * @param <T> the type to map each document to
     * @param selectPropNames the collection of BSON field names to include in the projection (null or empty for all fields); when
     *        {@code count} is positive, a null name in it fails the returned future with an {@link IllegalArgumentException} (the driver
     *        rejects it while encoding the query; a {@code count} of 0 sends no projection)
     * @param filter the query filter to match documents (must not be null)
     * @param sort the sort specification (null for natural order)
     * @param offset the number of documents to skip
     * @param count the maximum number of documents to stream
     * @param rowType the Class object representing the row type
     * @return a ContinuableFuture that completes with a fully configured typed Stream
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor (or {@code abacus-common}'s shared default {@code N.ASYNC_EXECUTOR})
     *         has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see Stream
     */
    public <T> ContinuableFuture<Stream<T>> stream(final Collection<String> selectPropNames, final Bson filter, final Bson sort, final int offset,
            final int count, final Class<T> rowType) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return executeStream(() -> collectionExecutor.stream(selectPropNames, filter, sort, offset, count, rowType));
    }

    /**
     * Asynchronously creates a stream with BSON projection and sorting.
     *
     * <p>Uses BSON projection for advanced field selection including computed fields,
     * combined with sorting for ordered stream processing.</p>
     *
     * <p>For a single-value {@code rowType}, each document's sole non-{@code _id} field is converted; a document
     * that has only its {@code _id} (for example because it lacks the projected field) has its {@code _id}
     * converted instead. Use {@link #stream(Collection, Bson, Bson, Class)} to get {@code null} for a missing field.
     * Result types that can directly hold a {@link Document} (such as {@code Object} or {@link Bson}) receive the raw
     * projected documents.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson projection = Projections.computed("fullName", 
     *                                      new Document("$concat", Arrays.asList("$firstName", " ", "$lastName")));
     * async.stream(projection, Filters.eq("active", true), Sorts.ascending("lastName"), User.class)
     *      .thenRunAsync(stream -> exportUserList(stream));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code stream} operation fails while converting documents or executing the
     * MongoDB command. Failures while consuming the returned stream are raised during consumption.</p>
     *
     * <p>If cancellation of the returned future succeeds, any stream created by this operation is closed,
     * including a stream created after cancellation. Cancellation after successful completion returns
     * {@code false} and does not close the delivered stream; the caller must close it after use.</p>
     *
     * @param <T> the type to map each document to
     * @param projection the BSON projection specification (null for all fields)
     * @param filter the query filter to match documents (must not be null)
     * @param sort the sort specification (null for natural order)
     * @param rowType the Class object representing the row type
     * @return a ContinuableFuture that completes with a projected and sorted typed Stream
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor (or {@code abacus-common}'s shared default {@code N.ASYNC_EXECUTOR})
     *         has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see Stream
     * @see com.mongodb.client.model.Projections
     */
    public <T> ContinuableFuture<Stream<T>> stream(final Bson projection, final Bson filter, final Bson sort, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return executeStream(() -> collectionExecutor.stream(projection, filter, sort, rowType));
    }

    /**
     * Asynchronously creates a stream with BSON projection, sorting, and pagination.
     *
     * <p>Complete stream method using BSON projection for advanced field selection
     * combined with sorting and pagination for full control.</p>
     *
     * <p>For a single-value {@code rowType}, each document's sole non-{@code _id} field is converted; a document
     * that has only its {@code _id} (for example because it lacks the projected field) has its {@code _id}
     * converted instead. Use {@link #stream(Collection, Bson, Bson, int, int, Class)} to get {@code null} for a
     * missing field. Result types that can directly hold a {@link Document} (such as {@code Object} or {@link Bson})
     * receive the raw projected documents.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson projection = Projections.fields(
     *     Projections.include("title", "author"),
     *     Projections.elemMatch("reviews", Filters.gte("rating", 4))
     * );
     * async.stream(projection, Filters.exists("reviews"), Sorts.descending("publicationDate"),
     *             0, 25, Book.class)
     *      .thenRunAsync(stream -> displayBookRecommendations(stream));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code stream} operation fails while converting documents or executing the
     * MongoDB command. This includes an {@link IllegalArgumentException} when {@code offset} or {@code count} is negative. Failures while
     * consuming the returned stream are raised during consumption.</p>
     *
     * <p>If cancellation of the returned future succeeds, any stream created by this operation is closed,
     * including a stream created after cancellation. Cancellation after successful completion returns
     * {@code false} and does not close the delivered stream; the caller must close it after use.</p>
     *
     * @param <T> the type to map each document to
     * @param projection the BSON projection specification (null for all fields)
     * @param filter the query filter to match documents (must not be null)
     * @param sort the sort specification (null for natural order)
     * @param offset the number of documents to skip
     * @param count the maximum number of documents to stream
     * @param rowType the Class object representing the row type
     * @return a ContinuableFuture that completes with a fully configured typed Stream
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor (or {@code abacus-common}'s shared default {@code N.ASYNC_EXECUTOR})
     *         has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see Stream
     * @see com.mongodb.client.model.Projections
     */
    public <T> ContinuableFuture<Stream<T>> stream(final Bson projection, final Bson filter, final Bson sort, final int offset, final int count,
            final Class<T> rowType) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return executeStream(() -> collectionExecutor.stream(projection, filter, sort, offset, count, rowType));
    }

    /**
     * Asynchronously creates a change stream to watch for changes in the collection.
     *
     * <p>Returns a ChangeStreamIterable that can be used to monitor real-time changes
     * to the collection including inserts, updates, deletes, and replaces.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.watch()
     *      .thenRunAsync(changeStream -> changeStream.forEach(change -> 
     *          System.out.println("Change detected: " + change.getOperationType())));
     * }</pre>
     *
     * <p>The delegated {@code watch} call only creates the change-stream iterable and does not contact the server. A {@link MongoException}
     * from opening or iterating the change-stream cursor is thrown by that cursor operation, not delivered through the returned future.</p>
     *
     * @return a ContinuableFuture that completes with a ChangeStreamIterable for Document changes
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see ChangeStreamIterable
     * @see #watch(Class)
     */
    public ContinuableFuture<ChangeStreamIterable<Document>> watch() throws IllegalStateException, RejectedExecutionException {
        return asyncExecutor.execute((Callable<ChangeStreamIterable<Document>>) collectionExecutor::watch);
    }

    /**
     * Asynchronously creates a typed change stream to watch for changes.
     *
     * <p>Returns a ChangeStreamIterable whose change events decode {@code ChangeStreamDocument.fullDocument}
     * as the specified type. The iterated elements are still {@code ChangeStreamDocument<T>} change events,
     * not {@code T} instances.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.watch(Product.class)
     *      .thenRunAsync(changeStream -> changeStream.forEach(change -> 
     *          updateInventoryCache(change.getFullDocument())));
     * }</pre>
     *
     * <p>The delegated {@code watch} call only creates the change-stream iterable and does not contact the server. A {@link MongoException}
     * from opening or iterating the change-stream cursor is thrown by that cursor operation, not delivered through the returned future.
     * Creating the iterable looks up the codec for {@code rowType}: the returned future completes exceptionally with a
     * {@link org.bson.codecs.configuration.CodecConfigurationException} if the collection's codec registry has none (possible for a
     * collection passed to {@link MongoDB#collectionExecutor(com.mongodb.client.MongoCollection)} with its own registry).</p>
     *
     * @param <T> the type to decode each change event's full document into
     * @param rowType the class to decode each change event's full document into
     * @return a ContinuableFuture that completes with a typed ChangeStreamIterable
     * @throws IllegalArgumentException if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see ChangeStreamIterable
     * @see #watch()
     */
    public <T> ContinuableFuture<ChangeStreamIterable<T>> watch(final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.watch(rowType));
    }

    /**
     * Asynchronously creates a change stream with an aggregation pipeline.
     *
     * <p>Returns a ChangeStreamIterable that applies the specified aggregation pipeline
     * to filter and transform change events before they are returned.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Bson> pipeline = Arrays.asList(
     *     Aggregates.match(Filters.in("operationType", "insert", "update"))
     * );
     * async.watch(pipeline)
     *      .thenRunAsync(changeStream -> processFilteredChanges(changeStream));
     * }</pre>
     *
     * <p>The delegated {@code watch} call only creates the change-stream iterable and does not contact the server. A {@link MongoException}
     * from opening or iterating the change-stream cursor is thrown by that cursor operation, not delivered through the returned future.
     * Likewise a {@code null} stage in {@code pipeline} does not fail the future: the driver throws an {@link IllegalArgumentException}
     * when the cursor is opened.</p>
     *
     * @param pipeline the aggregation pipeline to apply to change events
     * @return a ContinuableFuture that completes with a filtered ChangeStreamIterable for Document changes
     * @throws IllegalArgumentException if {@code pipeline} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see ChangeStreamIterable
     * @see com.mongodb.client.model.Aggregates
     */
    public ContinuableFuture<ChangeStreamIterable<Document>> watch(final List<? extends Bson> pipeline)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(pipeline, cs.pipeline);

        return asyncExecutor.execute(() -> collectionExecutor.watch(pipeline));
    }

    /**
     * Asynchronously creates a typed change stream with an aggregation pipeline.
     *
     * <p>Combines pipeline filtering with typed decoding of each change event's
     * {@code ChangeStreamDocument.fullDocument}. The iterated elements are still
     * {@code ChangeStreamDocument<T>} change events, not {@code T} instances.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Bson> pipeline = Arrays.asList(
     *     Aggregates.match(Filters.eq("fullDocument.priority", "high"))
     * );
     * async.watch(pipeline, Task.class)
     *      .thenRunAsync(changeStream -> notifyHighPriorityChanges(changeStream));
     * }</pre>
     *
     * <p>The delegated {@code watch} call only creates the change-stream iterable and does not contact the server. A {@link MongoException}
     * from opening or iterating the change-stream cursor is thrown by that cursor operation, not delivered through the returned future.
     * Creating the iterable looks up the codec for {@code rowType}: the returned future completes exceptionally with a
     * {@link org.bson.codecs.configuration.CodecConfigurationException} if the collection's codec registry has none (possible for a
     * collection passed to {@link MongoDB#collectionExecutor(com.mongodb.client.MongoCollection)} with its own registry). A {@code null}
     * stage in {@code pipeline} does not fail the future: the driver throws an {@link IllegalArgumentException} when the cursor is opened.</p>
     *
     * @param <T> the type to decode each change event's full document into
     * @param pipeline the aggregation pipeline to apply to change events
     * @param rowType the class to decode each change event's full document into
     * @return a ContinuableFuture that completes with a filtered typed ChangeStreamIterable
     * @throws IllegalArgumentException if {@code pipeline} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see ChangeStreamIterable
     * @see com.mongodb.client.model.Aggregates
     */
    public <T> ContinuableFuture<ChangeStreamIterable<T>> watch(final List<? extends Bson> pipeline, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(pipeline, cs.pipeline);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.watch(pipeline, rowType));
    }

    /**
     * Asynchronously inserts a single document into the collection.
     *
     * <p>This method performs a non-blocking insert operation for a single document. The object can be
     * a Document, Map, or any entity class with getter/setter methods. Entity objects are converted
     * via {@link MongoDBBase#toDocument(Object)} (null bean properties dropped; Map null values
     * preserved). The operation is executed on the configured thread pool. A caller-supplied {@link Document}
     * is inserted as-is, so the driver populates a generated {@code _id} on it in place; Maps and entities are
     * converted to new documents, so a generated {@code _id} is not written back to them (read it from
     * {@link InsertOneResult#getInsertedId()}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Insert a Document asynchronously:
     * Document userDoc = new Document("name", "John")
     *                      .append("email", "john@example.com")
     *                      .append("age", 30);
     *
     * async.insertOne(userDoc)
     *      .thenRunAsync(result -> {
     *          System.out.println("User inserted successfully");
     *          // The generated _id (created by the driver when absent) is exposed via the result
     *          BsonValue userId = result.getInsertedId();
     *      });
     *
     * // Insert an entity and wait for completion:
     * User user = new User("Jane", "jane@example.com", 25);
     * InsertOneResult result = async.insertOne(user).get();
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code insertOne} operation fails while converting documents or executing
     * the MongoDB command.</p>
     *
     * @param obj the object to insert - can be Document, {@code Map<String, Object>}, or entity class with getter/setter methods
     * @return a ContinuableFuture that completes with the {@link InsertOneResult} reported by the server
     * @throws IllegalArgumentException if {@code obj} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #insertOne(Object, InsertOneOptions)
     * @see #insertMany(Collection)
     */
    public ContinuableFuture<InsertOneResult> insertOne(final Object obj) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(obj, cs.obj);

        return asyncExecutor.execute(() -> collectionExecutor.insertOne(obj));
    }

    /**
     * Asynchronously inserts a single document with custom options.
     *
     * <p>This method performs a non-blocking insertion of a single document into the collection
     * with custom insertion options. The document is converted via {@link MongoDBBase#toDocument(Object)}
     * (or passed through when already a {@link Document}), and the insertion is executed on the thread pool.
     * Only a passed-through {@link Document} receives a generated {@code _id} in place; for a converted Map or
     * entity, read it from {@link InsertOneResult#getInsertedId()}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * User newUser = new User("john", "john@example.com");
     * InsertOneOptions options = new InsertOneOptions().bypassDocumentValidation(true);
     *
     * async.insertOne(newUser, options)
     *      .thenRunAsync(result -> System.out.println("User inserted with validation bypass: " + result.getInsertedId()));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code insertOne} operation fails while converting documents or executing
     * the MongoDB command.</p>
     *
     * @param obj the object to insert, which will be converted to a Document
     * @param options the options to apply to the insert operation (null uses defaults)
     * @return a ContinuableFuture that completes with the {@link InsertOneResult} reported by the server
     * @throws IllegalArgumentException if {@code obj} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see InsertOneOptions
     * @see #insertOne(Object)
     */
    public ContinuableFuture<InsertOneResult> insertOne(final Object obj, final InsertOneOptions options)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(obj, cs.obj);

        return asyncExecutor.execute(() -> collectionExecutor.insertOne(obj, options));
    }

    /**
     * Asynchronously inserts multiple documents into the collection.
     *
     * <p>This method performs a non-blocking insertion of multiple documents in a single operation.
     * The documents are converted to BSON format and inserted efficiently using MongoDB's bulk
     * write capabilities. This is more efficient than individual insertOne operations. Caller-supplied
     * {@link Document} instances are inserted as-is, so the driver populates a generated {@code _id} on them in
     * place; Maps and entities are converted to new documents, so a generated {@code _id} is not written back to
     * them (read it from {@link InsertManyResult#getInsertedIds()}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<User> users = Arrays.asList(
     *     new User("alice", "alice@example.com"),
     *     new User("bob", "bob@example.com"),
     *     new User("charlie", "charlie@example.com")
     * );
     *
     * async.insertMany(users)
     *      .thenRunAsync(result -> System.out.println("All users inserted successfully: " + result.getInsertedIds()));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code insertMany} operation fails while converting documents or executing
     * the MongoDB command. This includes an {@link IllegalArgumentException} when {@code objList} contains a null document.</p>
     *
     * @param objList the collection of objects to insert, each will be converted to a Document
     * @return a ContinuableFuture that completes with the {@link InsertManyResult} reported by the server
     * @throws IllegalArgumentException if {@code objList} is null or empty
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #insertMany(Collection, InsertManyOptions)
     * @see #insertOne(Object)
     */
    public ContinuableFuture<InsertManyResult> insertMany(final Collection<?> objList)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(objList, cs.objList);

        return asyncExecutor.execute(() -> collectionExecutor.insertMany(objList));
    }

    /**
     * Asynchronously inserts multiple documents with custom options.
     *
     * <p>This method performs a non-blocking insertion of multiple documents using custom
     * insertion options. Options can control ordering behavior, document validation bypass,
     * and error handling strategies for bulk operations. Generated-{@code _id} handling is the same as
     * {@link #insertMany(Collection)}: only caller-supplied {@link Document} instances receive it in place.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Product> products = loadProductsFromCsv();
     * InsertManyOptions options = new InsertManyOptions()
     *     .ordered(false)  // attempt every document even after one fails
     *     .bypassDocumentValidation(true);
     *
     * async.insertMany(products, options)
     *      .thenRunAsync(result -> System.out.println("Bulk product import completed: " + result.getInsertedIds()));
     * // the callback runs only if every insert succeeded; otherwise the future fails with MongoBulkWriteException
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code insertMany} operation fails while converting documents or executing
     * the MongoDB command. This includes an {@link IllegalArgumentException} when {@code objList} contains a null document. With
     * {@code ordered(false)} the remaining documents are still attempted after a failure, but any failed insert still completes the future
     * exceptionally with a {@link com.mongodb.MongoBulkWriteException} (its {@code getWriteErrors()} lists the failures and its
     * {@code getWriteResult()} counts the documents inserted); no {@link InsertManyResult} is delivered.</p>
     *
     * @param objList the collection of objects to insert, each will be converted to a Document
     * @param options the options to apply to the insert operation (null uses defaults)
     * @return a ContinuableFuture that completes with the {@link InsertManyResult} reported by the server
     * @throws IllegalArgumentException if {@code objList} is null or empty
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see InsertManyOptions
     * @see #insertMany(Collection)
     */
    public ContinuableFuture<InsertManyResult> insertMany(final Collection<?> objList, final InsertManyOptions options)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(objList, cs.objList);

        return asyncExecutor.execute(() -> collectionExecutor.insertMany(objList, options));
    }

    /**
     * Asynchronously updates a single document identified by ObjectId string.
     *
     * <p>This method performs a non-blocking update operation on the document with the specified
     * ObjectId. A plain document is wrapped in {@code $set}; an explicit update document can contain
     * operators such as {@code $set}, {@code $push}, or {@code $inc}. Only the first matching document
     * is updated. Use {@code replaceOne} to replace the entire document.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * String userId = "507f1f77bcf86cd799439011";
     * Document update = new Document("$set", new Document("lastLogin", new Date()));
     * 
     * async.updateOne(userId, update)
     *      .thenRunAsync(result -> {
     *          System.out.println("Modified count: " + result.getModifiedCount());
     *          if (result.getMatchedCount() == 0) {
     *              System.out.println("User not found");
     *          }
     *      });
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code updateOne} operation fails while converting documents or executing
     * the MongoDB command. This includes an {@link IllegalArgumentException} when {@code objectId} is not a 24-character hexadecimal
     * ObjectId.</p>
     *
     * @param objectId the string representation of the ObjectId to identify the document
     * @param update the update specification; can be Bson/Document/{@code Map<String, Object>}/entity class
     *               with getter/setter methods. A non-operator payload is wrapped in {@code $set} (use
     *               {@code replaceOne} to replace the whole document)
     * @return a ContinuableFuture that completes with UpdateResult containing operation details
     * @throws IllegalArgumentException if {@code objectId} is null or empty, or if {@code update} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see UpdateResult
     * @see #updateOne(ObjectId, Object)
     * @see com.mongodb.client.model.Updates
     */
    public ContinuableFuture<UpdateResult> updateOne(final String objectId, final Object update)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(objectId, cs.objectId);
        N.checkArgNotNull(update, cs.update);

        return asyncExecutor.execute(() -> collectionExecutor.updateOne(objectId, update));
    }

    /**
     * Asynchronously updates a single document identified by ObjectId.
     *
     * <p>This method performs a non-blocking update operation on the document with the specified
     * ObjectId. A plain document is wrapped in {@code $set}; an explicit update document can contain
     * operators such as {@code $set}, {@code $push}, or {@code $inc}. Use {@code replaceOne} to replace
     * the entire document. This variant uses the native ObjectId type for better performance compared
     * to string conversion.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ObjectId productId = new ObjectId();
     * Bson update = Updates.combine(
     *     Updates.set("lastUpdated", new Date()),
     *     Updates.inc("version", 1)
     * );
     * 
     * async.updateOne(productId, update)
     *      .thenRunAsync(result -> {
     *          if (result.getMatchedCount() > 0) {
     *              System.out.println("Product updated successfully");
     *          }
     *      });
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code updateOne} operation fails while converting documents or executing
     * the MongoDB command.</p>
     *
     * @param objectId the ObjectId to identify the document to update
     * @param update the update specification; can be Bson/Document/{@code Map<String, Object>}/entity class
     *               with getter/setter methods. A non-operator payload is wrapped in {@code $set} (use
     *               {@code replaceOne} to replace the whole document)
     * @return a ContinuableFuture that completes with UpdateResult containing operation details
     * @throws IllegalArgumentException if {@code objectId} is null, or if {@code update} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see UpdateResult
     * @see #updateOne(String, Object)
     * @see ObjectId
     */
    public ContinuableFuture<UpdateResult> updateOne(final ObjectId objectId, final Object update)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(objectId, cs.objectId);
        N.checkArgNotNull(update, cs.update);

        return asyncExecutor.execute(() -> collectionExecutor.updateOne(objectId, update));
    }

    /**
     * Asynchronously updates a single document matching the specified filter.
     *
     * <p>This method performs a non-blocking update operation on the first document that matches
     * the provided filter criteria. This is the most flexible update method, allowing complex
     * query conditions beyond simple ID-based lookups.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson filter = Filters.and(
     *     Filters.eq("status", "pending"),
     *     Filters.lt("createdAt", Date.from(Instant.now().minus(1, ChronoUnit.HOURS)))
     * );
     * Bson update = Updates.set("status", "expired");
     * 
     * async.updateOne(filter, update)
     *      .thenRunAsync(result -> {
     *          System.out.println("Expired " + result.getModifiedCount() + " pending items");
     *      });
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code updateOne} operation fails while converting documents or executing
     * the MongoDB command.</p>
     *
     * @param filter the query filter to select the document to update
     * @param update the update specification; can be Bson/Document/{@code Map<String, Object>}/entity class
     *               with getter/setter methods. A non-operator payload is wrapped in {@code $set} (use
     *               {@code replaceOne} to replace the whole document)
     * @return a ContinuableFuture that completes with UpdateResult containing operation details
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code update} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see UpdateResult
     * @see #updateOne(Bson, Object, UpdateOptions)
     * @see com.mongodb.client.model.Filters
     * @see com.mongodb.client.model.Updates
     */
    public ContinuableFuture<UpdateResult> updateOne(final Bson filter, final Object update)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(update, cs.update);

        return asyncExecutor.execute(() -> collectionExecutor.updateOne(filter, update));
    }

    /**
     * Asynchronously updates a single document with custom update options.
     *
     * <p>Performs a non-blocking update with additional options such as upsert,
     * bypass validation, or custom collation settings.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * UpdateOptions options = new UpdateOptions().upsert(true);
     * async.updateOne(Filters.eq("userId", "user123"), Updates.inc("loginCount", 1), options)
     *      .thenRunAsync(result -> System.out.println("Upserted: " + result.getUpsertedId()));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code updateOne} operation fails while converting documents or executing
     * the MongoDB command.</p>
     *
     * @param filter the query filter to select the document to update
     * @param update the update specification
     * @param options the options to apply to the update operation (null uses defaults)
     * @return a ContinuableFuture that completes with UpdateResult containing operation details
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code update} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see UpdateOptions
     * @see UpdateResult
     */
    public ContinuableFuture<UpdateResult> updateOne(final Bson filter, final Object update, final UpdateOptions options)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(update, cs.update);

        return asyncExecutor.execute(() -> collectionExecutor.updateOne(filter, update, options));
    }

    /**
     * Asynchronously updates a single document using a collection of update operations.
     *
     * <p>Applies multiple update operations from a collection to the first matching document.
     * Useful for building dynamic updates from multiple sources.</p>
     *
     * <p><b>Pipeline restrictions:</b> {@code objList} is sent as an aggregation-update pipeline.
     * Only {@code $set}/{@code $addFields}, {@code $project}/{@code $unset}, and
     * {@code $replaceRoot}/{@code $replaceWith} stages are permitted. A plain entity, map, or
     * non-operator document is converted to a {@code $set} stage. Classic update operators such as
     * {@code $inc}, {@code $push}, and {@code $currentDate} are not valid pipeline stages.</p>
     *
     * <p>The field values of an entity, of a non-operator {@code Map} that is not a {@link Bson}, and of a name/value array are
     * written literally (each wrapped in {@code $literal}), as the single-update overloads store them, so text such as
     * {@code "$other"} is stored as is. The values of a non-operator {@link Document} (or another {@link Bson} document)
     * are passed unchanged and evaluated as aggregation expressions, for example
     * {@code new Document("total", new Document("$add", Arrays.asList("$price", "$tax")))}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Bson> updates = Arrays.asList(
     *     Updates.set("status", "processed"),
     *     Updates.set("processedAt", new Date())
     * );
     * async.updateOne(Filters.eq("_id", docId), updates)
     *      .thenRunAsync(result -> System.out.println("Document processed"));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code updateOne} operation fails while converting documents or executing
     * the MongoDB command. This includes an {@link IllegalArgumentException} when {@code objList} contains a null element.</p>
     *
     * @param filter the query filter to select the document to update
     * @param objList the collection of update operations to apply
     * @return a ContinuableFuture that completes with UpdateResult containing operation details
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code objList} is null or empty
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see UpdateResult
     */
    public ContinuableFuture<UpdateResult> updateOne(final Bson filter, final Collection<?> objList)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotEmpty(objList, cs.objList);

        return asyncExecutor.execute(() -> collectionExecutor.updateOne(filter, objList));
    }

    /**
     * Asynchronously updates a single document using a collection of update operations with options.
     *
     * <p>Applies multiple update operations from a collection to the first matching document,
     * allowing for additional options like upsert or collation.</p>
     *
     * <p>This overload uses the same aggregation-update pipeline and permitted-stage restrictions
     * documented by {@link #updateOne(Bson, Collection)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Bson> updates = Arrays.asList(
     *     Updates.set("status", "processed"),
     *     Updates.set("processedAt", new Date())
     * );
     * UpdateOptions options = new UpdateOptions().upsert(true);
     * 
     * async.updateOne(Filters.eq("_id", docId), updates, options)
     *      .thenRunAsync(result -> System.out.println("Document processed with upsert"));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code updateOne} operation fails while converting documents or executing
     * the MongoDB command. This includes an {@link IllegalArgumentException} when {@code objList} contains a null element.</p>
     *
     * @param filter the query filter to select the document to update
     * @param objList the collection of update operations to apply
     * @param options the options to apply to the update operation (null uses defaults)
     * @return a ContinuableFuture that completes with UpdateResult containing operation details
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code objList} is null or empty
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see UpdateResult
     */
    public ContinuableFuture<UpdateResult> updateOne(final Bson filter, final Collection<?> objList, final UpdateOptions options)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotEmpty(objList, cs.objList);

        return asyncExecutor.execute(() -> collectionExecutor.updateOne(filter, objList, options));
    }

    /**
     * Asynchronously updates multiple documents matching the specified filter.
     *
     * <p>This method performs a non-blocking update operation on all documents that match the
     * provided filter criteria. Unlike updateOne, this method updates all matching documents
     * in a single operation, making it efficient for bulk updates.</p>
     * 
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Update all inactive users:
     * Bson filter = Filters.eq("status", "inactive");
     * Bson update = Updates.combine(
     *     Updates.set("status", "archived"),
     *     Updates.set("archivedAt", new Date())
     * );
     *
     * async.updateMany(filter, update)
     *      .thenRunAsync(result -> {
     *          System.out.println("Archived " + result.getModifiedCount() + " users");
     *      });
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code updateMany} operation fails while converting documents or executing
     * the MongoDB command.</p>
     *
     * @param filter the query filter to select documents to update
     * @param update the update specification; can be Bson/Document/{@code Map<String, Object>}/entity class
     *               with getter/setter methods. A non-operator payload is wrapped in {@code $set} (use
     *               {@code replaceOne} to replace the whole document)
     * @return a ContinuableFuture that completes with UpdateResult containing operation details
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code update} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see UpdateResult
     * @see #updateMany(Bson, Object, UpdateOptions)
     * @see #updateOne(Bson, Object)
     */
    public ContinuableFuture<UpdateResult> updateMany(final Bson filter, final Object update)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(update, cs.update);

        return asyncExecutor.execute(() -> collectionExecutor.updateMany(filter, update));
    }

    /**
     * Asynchronously updates multiple documents with custom options.
     *
     * <p>This method performs a non-blocking update operation on all documents that match the
     * provided filter criteria, allowing for additional options such as upsert, collation,
     * validation bypass, and array filters. Write concern is configured on the underlying
     * collection, not on UpdateOptions.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * UpdateOptions options = new UpdateOptions().upsert(true);
     * async.updateMany(Filters.eq("status", "pending"), Updates.set("status", "processed"), options)
     *      .thenRunAsync(result -> System.out.println("Processed " + result.getModifiedCount() + " items"));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code updateMany} operation fails while converting documents or executing
     * the MongoDB command.</p>
     *
     * @param filter the query filter to select documents to update
     * @param update the update specification; can be Bson/Document/{@code Map<String, Object>}/entity class
     *               with getter/setter methods. A non-operator payload is wrapped in {@code $set} (use
     *               {@code replaceOne} to replace the whole document)
     * @param options the options to apply to the update operation (null uses defaults)
     * @return a ContinuableFuture that completes with UpdateResult containing operation details
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code update} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     */
    public ContinuableFuture<UpdateResult> updateMany(final Bson filter, final Object update, final UpdateOptions options)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(update, cs.update);

        return asyncExecutor.execute(() -> collectionExecutor.updateMany(filter, update, options));
    }

    /**
     * Asynchronously updates multiple documents using a collection of update operations.
     *
     * <p>Applies multiple update operations from a collection to all matching documents.
     * This is useful for bulk updates where the same set of operations needs to be applied
     * to multiple documents.</p>
     *
     * <p><b>Pipeline restrictions:</b> {@code objList} is sent as an aggregation-update pipeline.
     * Only {@code $set}/{@code $addFields}, {@code $project}/{@code $unset}, and
     * {@code $replaceRoot}/{@code $replaceWith} stages are permitted. A plain entity, map, or
     * non-operator document is converted to a {@code $set} stage. Classic update operators such as
     * {@code $inc}, {@code $push}, and {@code $currentDate} are not valid pipeline stages.</p>
     *
     * <p>The field values of an entity, of a non-operator {@code Map} that is not a {@link Bson}, and of a name/value array are
     * written literally (each wrapped in {@code $literal}), as the single-update overloads store them, so text such as
     * {@code "$other"} is stored as is. The values of a non-operator {@link Document} (or another {@link Bson} document)
     * are passed unchanged and evaluated as aggregation expressions, for example
     * {@code new Document("total", new Document("$add", Arrays.asList("$price", "$tax")))}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Bson> updates = Arrays.asList(
     *     Updates.set("status", "processed"),
     *     Updates.set("processedAt", new Date())
     * );
     * async.updateMany(Filters.eq("status", "pending"), updates)
     *      .thenRunAsync(result -> System.out.println("Processed " + result.getModifiedCount() + " pending items"));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code updateMany} operation fails while converting documents or executing
     * the MongoDB command. This includes an {@link IllegalArgumentException} when {@code objList} contains a null element.</p>
     *
     * @param filter the query filter to select documents to update
     * @param objList the collection of update operations to apply
     * @return a ContinuableFuture that completes with UpdateResult containing operation details
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code objList} is null or empty
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     */
    public ContinuableFuture<UpdateResult> updateMany(final Bson filter, final Collection<?> objList)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotEmpty(objList, cs.objList);

        return asyncExecutor.execute(() -> collectionExecutor.updateMany(filter, objList));
    }

    /**
     * Asynchronously updates multiple documents using a collection of update operations with options.
     *
     * <p>Applies multiple update operations from a collection to all matching documents, allowing
     * for additional options like upsert or collation settings.</p>
     *
     * <p>This overload uses the same aggregation-update pipeline and permitted-stage restrictions
     * documented by {@link #updateMany(Bson, Collection)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Bson> updates = Arrays.asList(
     *     Updates.set("status", "processed"),
     *     Updates.set("processedAt", new Date())
     * );
     * UpdateOptions options = new UpdateOptions().upsert(true);
     * 
     * async.updateMany(Filters.eq("status", "pending"), updates, options)
     *      .thenRunAsync(result -> System.out.println("Processed " + result.getModifiedCount() + " pending items with upsert"));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code updateMany} operation fails while converting documents or executing
     * the MongoDB command. This includes an {@link IllegalArgumentException} when {@code objList} contains a null element.</p>
     *
     * @param filter the query filter to select documents to update
     * @param objList the collection of update operations to apply
     * @param options the options to apply to the update operation (null uses defaults)
     * @return a ContinuableFuture that completes with UpdateResult containing operation details
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code objList} is null or empty
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     */
    public ContinuableFuture<UpdateResult> updateMany(final Bson filter, final Collection<?> objList, final UpdateOptions options)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotEmpty(objList, cs.objList);

        return asyncExecutor.execute(() -> collectionExecutor.updateMany(filter, objList, options));
    }

    /**
     * Asynchronously replaces a single document by its ObjectId string representation.
     *
     * <p>This method performs a non-blocking replace operation on the document with the specified
     * ObjectId. The entire document is replaced. When the replacement omits {@code _id}, MongoDB
     * retains the matched document's value; a supplied {@code _id} must equal that value. If no
     * document exists with the given ObjectId, no operation is performed.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * User updatedUser = new User("John Doe", "john@example.com");
     * async.replaceOne("507f1f77bcf86cd799439011", updatedUser)
     *      .thenRunAsync(result -> System.out.println("Replaced: " + result.getModifiedCount()));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code replaceOne} operation fails while converting documents or executing
     * the MongoDB command. This includes an {@link IllegalArgumentException} when {@code objectId} is not a 24-character hexadecimal
     * ObjectId, or when the converted replacement has a top-level field name starting with {@code $}.</p>
     *
     * @param objectId the string representation of the ObjectId to identify the document
     * @param replacement the replacement document; an omitted {@code _id} is retained, while a supplied
     *                    value must equal the matched document's {@code _id}
     * @return a ContinuableFuture that completes with UpdateResult containing operation details
     * @throws IllegalArgumentException if {@code objectId} is null or empty, or if {@code replacement} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see UpdateResult
     * @see #replaceOne(ObjectId, Object)
     * @see #replaceOne(Bson, Object)
     */
    public ContinuableFuture<UpdateResult> replaceOne(final String objectId, final Object replacement)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(objectId, cs.objectId);
        N.checkArgNotNull(replacement, cs.replacement);

        return asyncExecutor.execute(() -> collectionExecutor.replaceOne(objectId, replacement));
    }

    /**
     * Asynchronously replaces a single document by its ObjectId.
     *
     * <p>This method performs a non-blocking replace operation on the document with the specified
     * ObjectId. The entire document is replaced. When the replacement omits {@code _id}, MongoDB
     * retains the matched document's value; a supplied {@code _id} must equal that value. If no
     * document exists with the given ObjectId, no operation is performed.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ObjectId id = new ObjectId("507f1f77bcf86cd799439011");
     * Document newDoc = new Document("name", "Jane").append("age", 30);
     * async.replaceOne(id, newDoc).thenRunAsync(result -> System.out.println("Updated: " + result));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code replaceOne} operation fails while converting documents or executing
     * the MongoDB command. This includes an {@link IllegalArgumentException} when the converted replacement has a top-level field name
     * starting with {@code $}.</p>
     *
     * @param objectId the ObjectId to identify the document for replacement
     * @param replacement the replacement document; an omitted {@code _id} is retained, while a supplied
     *                    value must equal the matched document's {@code _id}
     * @return a ContinuableFuture that completes with UpdateResult containing operation details
     * @throws IllegalArgumentException if {@code objectId} is null, or if {@code replacement} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see UpdateResult
     * @see #replaceOne(String, Object)
     * @see #replaceOne(Bson, Object)
     */
    public ContinuableFuture<UpdateResult> replaceOne(final ObjectId objectId, final Object replacement)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(objectId, cs.objectId);
        N.checkArgNotNull(replacement, cs.replacement);

        return asyncExecutor.execute(() -> collectionExecutor.replaceOne(objectId, replacement));
    }

    /**
     * Asynchronously replaces a single document matching the specified filter.
     *
     * <p>This method performs a non-blocking replace operation on the first document that matches
     * the provided filter criteria. Unlike update operations that modify specific fields, replace
     * operations substitute the entire document. An omitted {@code _id} is retained; a supplied value
     * must equal the matched document's {@code _id}.</p>
     * 
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Replace user document with updated profile:
     * User updatedProfile = new User();
     * updatedProfile.setName("John Doe Updated");
     * updatedProfile.setEmail("john.updated@example.com");
     * updatedProfile.setRole("senior_developer");
     * 
     * Bson filter = Filters.eq("userId", "user123");
     * 
     * async.replaceOne(filter, updatedProfile)
     *      .thenRunAsync(result -> {
     *          if (result.getMatchedCount() > 0) {
     *              System.out.println("User profile replaced successfully");
     *          } else {
     *              System.out.println("No user found with the specified ID");
     *          }
     *      });
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code replaceOne} operation fails while converting documents or executing
     * the MongoDB command. This includes an {@link IllegalArgumentException} when the converted replacement has a top-level field name
     * starting with {@code $}.</p>
     *
     * @param filter the query filter to select the document to replace
     * @param replacement the replacement document; an omitted {@code _id} is retained, while a supplied
     *                    value must equal the matched document's {@code _id}
     * @return a ContinuableFuture that completes with UpdateResult containing operation details
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code replacement} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see UpdateResult
     * @see #replaceOne(Bson, Object, ReplaceOptions)
     * @see #updateOne(Bson, Object)
     */
    public ContinuableFuture<UpdateResult> replaceOne(final Bson filter, final Object replacement)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(replacement, cs.replacement);

        return asyncExecutor.execute(() -> collectionExecutor.replaceOne(filter, replacement));
    }

    /**
     * Asynchronously replaces a single document matching the specified filter with custom options.
     *
     * <p>This method performs a non-blocking replace operation with additional control through
     * ReplaceOptions. You can specify whether to upsert (insert if no match found) and set
     * other replacement behaviors. The operation replaces the entire document. For a matched document,
     * an omitted {@code _id} is retained and a supplied value must equal the existing {@code _id}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ReplaceOptions options = new ReplaceOptions().upsert(true);
     * Document replacement = new Document("status", "active").append("updated", new Date());
     * async.replaceOne(Filters.eq("userId", "123"), replacement, options)
     *      .thenRunAsync(result -> System.out.println("Upserted: " + result.getUpsertedId()));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code replaceOne} operation fails while converting documents or executing
     * the MongoDB command. This includes an {@link IllegalArgumentException} when the converted replacement has a top-level field name
     * starting with {@code $}.</p>
     *
     * @param filter the query filter to select the document to replace
     * @param replacement the replacement document; for a match, an omitted {@code _id} is retained while
     *                    a supplied value must equal the matched document's {@code _id}
     * @param options the options to apply to the replace operation (null uses defaults)
     * @return a ContinuableFuture that completes with UpdateResult containing operation details
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code replacement} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see UpdateResult
     * @see ReplaceOptions
     * @see #replaceOne(Bson, Object)
     */
    public ContinuableFuture<UpdateResult> replaceOne(final Bson filter, final Object replacement, final ReplaceOptions options)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(replacement, cs.replacement);

        return asyncExecutor.execute(() -> collectionExecutor.replaceOne(filter, replacement, options));
    }

    /**
     * Asynchronously deletes a single document by its ObjectId string representation.
     *
     * <p>This method performs a non-blocking delete operation on the document with the specified
     * ObjectId. The ObjectId string must be a valid 24-character hexadecimal representation.
     * Only one document is deleted, even if multiple documents somehow have the same _id.</p>
     * 
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * String userId = "507f1f77bcf86cd799439011";
     *
     * async.deleteOne(userId)
     *      .thenRunAsync(result -> {
     *          if (result.getDeletedCount() > 0) {
     *              System.out.println("User deleted successfully");
     *          } else {
     *              System.out.println("No user found with ID: " + userId);
     *          }
     *      });
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code deleteOne} operation fails while converting documents or executing
     * the MongoDB command. This includes an {@link IllegalArgumentException} when {@code objectId} is not a 24-character hexadecimal
     * ObjectId.</p>
     *
     * @param objectId the string representation of the ObjectId to identify the document for deletion
     * @return a ContinuableFuture that completes with DeleteResult containing operation details
     * @throws IllegalArgumentException if {@code objectId} is null or empty
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see DeleteResult
     * @see #deleteOne(ObjectId)
     * @see #deleteOne(Bson)
     */
    public ContinuableFuture<DeleteResult> deleteOne(final String objectId) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(objectId, cs.objectId);

        return asyncExecutor.execute(() -> collectionExecutor.deleteOne(objectId));
    }

    /**
     * Asynchronously deletes a single document by its ObjectId.
     *
     * <p>This method performs a non-blocking delete operation on the document with the specified
     * ObjectId. Only one document is deleted. If no document exists with the given ObjectId,
     * the operation completes successfully with a deleted count of zero.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ObjectId id = new ObjectId("507f1f77bcf86cd799439011");
     * async.deleteOne(id)
     *      .thenRunAsync(result -> System.out.println("Deleted: " + result.getDeletedCount()));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code deleteOne} operation fails while converting documents or executing
     * the MongoDB command.</p>
     *
     * @param objectId the ObjectId to identify the document for deletion
     * @return a ContinuableFuture that completes with DeleteResult containing operation details
     * @throws IllegalArgumentException if {@code objectId} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see DeleteResult
     * @see #deleteOne(String)
     * @see #deleteOne(Bson)
     */
    public ContinuableFuture<DeleteResult> deleteOne(final ObjectId objectId)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(objectId, cs.objectId);

        return asyncExecutor.execute(() -> collectionExecutor.deleteOne(objectId));
    }

    /**
     * Asynchronously deletes a single document matching the specified filter.
     *
     * <p>This method performs a non-blocking delete operation on the first document that matches
     * the provided filter criteria. Only one document is deleted, even if multiple documents
     * match the filter. If no documents match, the operation completes with a deleted count of zero.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson filter = Filters.and(Filters.eq("status", "inactive"), Filters.lt("lastLogin", oldDate));
     * async.deleteOne(filter)
     *      .thenRunAsync(result -> System.out.println("Deleted inactive users: " + result.getDeletedCount())); // 0 or 1
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code deleteOne} operation fails while converting documents or executing
     * the MongoDB command.</p>
     *
     * @param filter the query filter to select the document for deletion
     * @return a ContinuableFuture that completes with DeleteResult containing operation details
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see DeleteResult
     * @see #deleteOne(Bson, DeleteOptions)
     * @see #deleteMany(Bson)
     */
    public ContinuableFuture<DeleteResult> deleteOne(final Bson filter) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);

        return asyncExecutor.execute(() -> collectionExecutor.deleteOne(filter));
    }

    /**
     * Asynchronously deletes a single document matching the specified filter with custom options.
     *
     * <p>This method performs a non-blocking delete operation with additional control through
     * DeleteOptions. You can specify collation rules and other delete behaviors. Only one
     * document is deleted, even if multiple documents match the filter.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Strength SECONDARY ignores case; the default (TERTIARY) strength would still compare case.
     * DeleteOptions options = new DeleteOptions()
     *     .collation(Collation.builder().locale("en").collationStrength(CollationStrength.SECONDARY).build());
     * async.deleteOne(Filters.eq("username", "JohnDoe"), options)
     *      .thenRunAsync(result -> System.out.println("Case-insensitive delete: " + result.getDeletedCount()));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code deleteOne} operation fails while converting documents or executing
     * the MongoDB command.</p>
     *
     * @param filter the query filter to select the document for deletion
     * @param options the options to apply to the delete operation (null uses defaults)
     * @return a ContinuableFuture that completes with DeleteResult containing operation details
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see DeleteResult
     * @see DeleteOptions
     * @see #deleteOne(Bson)
     */
    public ContinuableFuture<DeleteResult> deleteOne(final Bson filter, final DeleteOptions options)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);

        return asyncExecutor.execute(() -> collectionExecutor.deleteOne(filter, options));
    }

    /**
     * Asynchronously deletes multiple documents matching the specified filter.
     *
     * <p>This method performs a non-blocking delete operation on all documents that match the
     * provided filter criteria. This is efficient for removing multiple documents in a single
     * operation. Be cautious with this operation as it can delete many documents at once.</p>
     * 
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Delete all expired sessions:
     * Date thirtyDaysAgo = Date.from(Instant.now().minus(30, ChronoUnit.DAYS));
     * Bson filter = Filters.lt("lastAccessed", thirtyDaysAgo);
     *
     * async.deleteMany(filter)
     *      .thenRunAsync(result -> {
     *          System.out.println("Deleted " + result.getDeletedCount() + " expired sessions");
     *      });
     *
     * // Delete all documents with specific status:
     * async.deleteMany(Filters.eq("status", "temporary"))
     *      .thenRunAsync(result -> {
     *          if (result.getDeletedCount() == 0) {
     *              System.out.println("No temporary documents found");
     *          }
     *      });
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code deleteMany} operation fails while converting documents or executing
     * the MongoDB command.</p>
     *
     * @param filter the query filter to select documents for deletion
     * @return a ContinuableFuture that completes with DeleteResult containing operation details
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see DeleteResult
     * @see #deleteMany(Bson, DeleteOptions)
     * @see #deleteOne(Bson)
     */
    public ContinuableFuture<DeleteResult> deleteMany(final Bson filter) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);

        return asyncExecutor.execute(() -> collectionExecutor.deleteMany(filter));
    }

    /**
     * Asynchronously deletes multiple documents matching the specified filter with custom options.
     *
     * <p>This method performs a non-blocking delete operation on all matching documents with
     * additional control through DeleteOptions. You can specify collation rules and other
     * delete behaviors. All documents matching the filter are deleted in a single operation.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * DeleteOptions options = new DeleteOptions().hint(Indexes.ascending("status"));
     * async.deleteMany(Filters.eq("status", "archived"), options)
     *      .thenRunAsync(result -> System.out.println("Archived records deleted: " + result.getDeletedCount()));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code deleteMany} operation fails while converting documents or executing
     * the MongoDB command.</p>
     *
     * @param filter the query filter to select documents for deletion
     * @param options the options to apply to the delete operation (null uses defaults)
     * @return a ContinuableFuture that completes with DeleteResult containing operation details
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see DeleteResult
     * @see DeleteOptions
     * @see #deleteMany(Bson)
     */
    public ContinuableFuture<DeleteResult> deleteMany(final Bson filter, final DeleteOptions options)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);

        return asyncExecutor.execute(() -> collectionExecutor.deleteMany(filter, options));
    }

    /**
     * Asynchronously performs a bulk insert of multiple documents.
     *
     * <p>This method performs a non-blocking bulk insert operation, efficiently inserting
     * multiple documents in a single database round trip. The operation is ordered by default,
     * meaning it stops on the first error encountered.</p>
     *
     * <p><b>Generated {@code _id}:</b> the driver populates a generated {@code _id} in place on caller-supplied
     * {@link Document} entries that lack one. Converted entries (beans and Maps) are copies, so a generated
     * {@code _id} is <i>not</i> written back to the original object; read it from
     * {@link BulkWriteResult#getInserts()} instead.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<User> users = Arrays.asList(new User("Alice"), new User("Bob"), new User("Charlie"));
     * async.bulkInsert(users)
     *      .thenRunAsync(result -> System.out.println("Inserted " + result.getInsertedCount() + " users"));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code bulkInsert} operation fails while converting documents or executing
     * the MongoDB command. This includes an {@link IllegalArgumentException} when {@code entities} contains a null document.</p>
     *
     * @param entities the collection of documents to insert
     * @return a ContinuableFuture that completes with the {@link BulkWriteResult} reported by the server (use {@link BulkWriteResult#getInsertedCount()} for the inserted count)
     * @throws IllegalArgumentException if {@code entities} is null or empty
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #bulkInsert(Collection, BulkWriteOptions)
     * @see #bulkWrite(List)
     */
    public ContinuableFuture<BulkWriteResult> bulkInsert(final Collection<?> entities)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(entities, cs.entities);

        return asyncExecutor.execute(() -> collectionExecutor.bulkInsert(entities));
    }

    /**
     * Asynchronously performs a bulk insert of multiple documents with custom options.
     *
     * <p>This method performs a non-blocking bulk insert operation with additional control
     * through BulkWriteOptions. You can specify whether the operations should be ordered
     * (stop on first error) or unordered (continue despite errors), and control validation.
     * Entry conversion and generated-{@code _id} handling are the same as {@link #bulkInsert(Collection)}:
     * only caller-supplied {@link Document} entries receive the generated {@code _id} in place.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * BulkWriteOptions options = new BulkWriteOptions().ordered(false).bypassDocumentValidation(true);
     * async.bulkInsert(documents, options)
     *      .thenRunAsync(result -> System.out.println("Inserted " + result.getInsertedCount() + " documents (unordered)"));
     * // the callback runs only if every insert succeeded; otherwise the future fails with MongoBulkWriteException
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code bulkInsert} operation fails while converting documents or executing
     * the MongoDB command. This includes an {@link IllegalArgumentException} when {@code entities} contains a null document. Unordered
     * execution only keeps attempting the remaining entries after a failure: any failed insert still completes the future exceptionally
     * with a {@link com.mongodb.MongoBulkWriteException} (its {@code getWriteErrors()} lists the failures and its {@code getWriteResult()}
     * counts the inserted documents); no {@link BulkWriteResult} is delivered.</p>
     *
     * @param entities the collection of documents to insert
     * @param options the options to apply to the bulk insert operation (null uses defaults)
     * @return a ContinuableFuture that completes with the {@link BulkWriteResult} reported by the server (use {@link BulkWriteResult#getInsertedCount()} for the inserted count)
     * @throws IllegalArgumentException if {@code entities} is null or empty
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see BulkWriteOptions
     * @see #bulkInsert(Collection)
     */
    public ContinuableFuture<BulkWriteResult> bulkInsert(final Collection<?> entities, final BulkWriteOptions options)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(entities, cs.entities);

        return asyncExecutor.execute(() -> collectionExecutor.bulkInsert(entities, options));
    }

    /**
     * Asynchronously performs a bulk write operation with multiple write models.
     *
     * <p>This method performs a non-blocking bulk write operation that can combine different
     * types of operations (insert, update, replace, delete) in a single database round trip.
     * Each WriteModel represents a single write operation to be executed.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<WriteModel<Document>> operations = Arrays.asList(
     *     new InsertOneModel<>(new Document("type", "A")),
     *     new UpdateOneModel<>(Filters.eq("type", "B"), Updates.set("status", "updated")),
     *     new DeleteOneModel<>(Filters.eq("type", "C"))
     * );
     * async.bulkWrite(operations).thenRunAsync(result -> 
     *     System.out.println("Modified: " + result.getModifiedCount()));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code bulkWrite} operation fails while converting documents or executing
     * the MongoDB command. This includes an {@link IllegalArgumentException} when {@code requests} contains a null write model.</p>
     *
     * @param requests the list of write operations to perform
     * @return a ContinuableFuture that completes with BulkWriteResult containing operation details
     * @throws IllegalArgumentException if {@code requests} is null or empty
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see BulkWriteResult
     * @see WriteModel
     * @see #bulkWrite(List, BulkWriteOptions)
     */
    public ContinuableFuture<BulkWriteResult> bulkWrite(final List<? extends WriteModel<? extends Document>> requests)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(requests, cs.requests);

        return asyncExecutor.execute(() -> collectionExecutor.bulkWrite(requests));
    }

    /**
     * Asynchronously performs a bulk write operation with multiple write models and custom options.
     *
     * <p>This method performs a non-blocking bulk write operation with additional control
     * through BulkWriteOptions. You can specify whether operations should be ordered,
     * bypass document validation, and control other bulk write behaviors.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * BulkWriteOptions options = new BulkWriteOptions().ordered(false);
     * async.bulkWrite(operations, options).thenRunAsync(result -> {
     *     System.out.println("Inserted: " + result.getInsertedCount());
     *     System.out.println("Deleted: " + result.getDeletedCount());
     * });
     * // the callback runs only if every write succeeded; otherwise the future fails with MongoBulkWriteException
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code bulkWrite} operation fails while converting documents or executing
     * the MongoDB command. This includes an {@link IllegalArgumentException} when {@code requests} contains a null write model. With
     * {@code ordered(false)} the remaining operations are still attempted after a failure, but any failed write still completes the future
     * exceptionally with a {@link com.mongodb.MongoBulkWriteException} (its {@code getWriteErrors()} lists the failures and its
     * {@code getWriteResult()} counts the applied writes); no {@link BulkWriteResult} is delivered.</p>
     *
     * @param requests the list of write operations to perform
     * @param options the options to apply to the bulk write operation (null uses defaults)
     * @return a ContinuableFuture that completes with BulkWriteResult containing operation details
     * @throws IllegalArgumentException if {@code requests} is null or empty
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see BulkWriteResult
     * @see BulkWriteOptions
     * @see #bulkWrite(List)
     */
    public ContinuableFuture<BulkWriteResult> bulkWrite(final List<? extends WriteModel<? extends Document>> requests, final BulkWriteOptions options)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(requests, cs.requests);

        return asyncExecutor.execute(() -> collectionExecutor.bulkWrite(requests, options));
    }

    /**
     * Asynchronously finds and updates a single document atomically.
     *
     * <p>This method performs a non-blocking atomic find-and-update operation. It finds the
     * first document matching the filter, applies the update, and returns the document.
     * By default, returns the document before the update was applied.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson update = Updates.combine(Updates.set("status", "processing"), Updates.inc("attempts", 1));
     * async.findOneAndUpdate(Filters.eq("status", "pending"), update)
     *      .thenRunAsync(doc -> System.out.println("Processing: " + doc));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code findOneAndUpdate} operation fails while converting documents or
     * executing the MongoDB command.</p>
     *
     * @param filter the query filter to find the document
     * @param update the update operations to apply
     * @return a ContinuableFuture that completes with the found document (before update by default), or {@code null} if no document matches
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code update} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #findOneAndUpdate(Bson, Object, FindOneAndUpdateOptions)
     * @see #findOneAndUpdate(Bson, Object, Class)
     */
    public ContinuableFuture<Document> findOneAndUpdate(final Bson filter, final Object update)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(update, cs.update);

        return asyncExecutor.execute(() -> collectionExecutor.findOneAndUpdate(filter, update));
    }

    /**
     * Asynchronously finds and updates a single document atomically with type conversion.
     *
     * <p>This method performs a non-blocking atomic find-and-update operation with automatic
     * deserialization to the specified type. The document is converted to the target class
     * after retrieval.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.findOneAndUpdate(Filters.eq("userId", "123"), Updates.set("lastSeen", new Date()), User.class)
     *      .thenRunAsync(user -> {
     *          if (user != null) {
     *              System.out.println("Previous user: " + user.getName());
     *          }
     *      });
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code findOneAndUpdate} operation fails while converting documents or
     * executing the MongoDB command. The returned document is converted to {@code rowType} after the server has applied the update, so
     * when that conversion fails the update has already been made: retrying the call updates again.</p>
     *
     * @param <T> the type of the result document
     * @param filter the query filter to find the document
     * @param update the update operations to apply
     * @param rowType the class to deserialize the result document into
     * @return a ContinuableFuture that completes with the found document as the specified type, or {@code null} if no document matches
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code update} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #findOneAndUpdate(Bson, Object)
     * @see #findOneAndUpdate(Bson, Object, FindOneAndUpdateOptions, Class)
     */
    public <T> ContinuableFuture<T> findOneAndUpdate(final Bson filter, final Object update, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(update, cs.update);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.findOneAndUpdate(filter, update, rowType));
    }

    /**
     * Asynchronously finds and updates a single document atomically with custom options.
     *
     * <p>This method performs a non-blocking atomic find-and-update operation with additional
     * control through FindOneAndUpdateOptions. You can specify whether to return the document
     * before or after the update, set projections, sorts, and enable upsert behavior.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FindOneAndUpdateOptions options = new FindOneAndUpdateOptions()
     *     .returnDocument(ReturnDocument.AFTER)
     *     .upsert(true);
     * async.findOneAndUpdate(Filters.eq("_id", id), Updates.inc("counter", 1), options)
     *      .thenRunAsync(doc -> System.out.println("Counter value: " + doc.getInteger("counter")));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code findOneAndUpdate} operation fails while converting documents or
     * executing the MongoDB command.</p>
     *
     * @param filter the query filter to find the document
     * @param update the update operations to apply
     * @param options the options to apply to the operation (null uses defaults)
     * @return a ContinuableFuture that completes with the found document, or {@code null} if no document matches
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code update} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see FindOneAndUpdateOptions
     * @see #findOneAndUpdate(Bson, Object)
     */
    public ContinuableFuture<Document> findOneAndUpdate(final Bson filter, final Object update, final FindOneAndUpdateOptions options)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(update, cs.update);

        return asyncExecutor.execute(() -> collectionExecutor.findOneAndUpdate(filter, update, options));
    }

    /**
     * Asynchronously finds and updates a single document atomically with custom options and type conversion.
     *
     * <p>This method combines atomic find-and-update with custom options and automatic
     * deserialization to the specified type. Provides full control over the operation
     * behavior and result type.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FindOneAndUpdateOptions options = new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER);
     * async.findOneAndUpdate(filter, update, options, User.class)
     *      .thenRunAsync(user -> System.out.println("Updated: " + user));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code findOneAndUpdate} operation fails while converting documents or
     * executing the MongoDB command. The returned document is converted to {@code rowType} after the server has applied the update, so
     * when that conversion fails the update has already been made: retrying the call updates again.</p>
     *
     * @param <T> the type of the result document
     * @param filter the query filter to find the document
     * @param update the update operations to apply
     * @param options the options to apply to the operation (null uses defaults)
     * @param rowType the class to deserialize the result document into
     * @return a ContinuableFuture that completes with the found document as the specified type, or {@code null} if no document matches
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code update} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see FindOneAndUpdateOptions
     * @see #findOneAndUpdate(Bson, Object, Class)
     */
    public <T> ContinuableFuture<T> findOneAndUpdate(final Bson filter, final Object update, final FindOneAndUpdateOptions options, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(update, cs.update);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.findOneAndUpdate(filter, update, options, rowType));
    }

    /**
     * Asynchronously finds and updates a single document using a collection of update operations.
     *
     * <p>This method performs a non-blocking atomic find-and-update operation where multiple
     * update operations are combined from a collection. Useful when building dynamic updates
     * from multiple sources or conditions.</p>
     *
     * <p><b>Pipeline restrictions:</b> {@code objList} is sent as an aggregation-update pipeline.
     * Only {@code $set}/{@code $addFields}, {@code $project}/{@code $unset}, and
     * {@code $replaceRoot}/{@code $replaceWith} stages are permitted. A plain entity, map, or
     * non-operator document is converted to a {@code $set} stage. Classic update operators such as
     * {@code $inc}, {@code $push}, and {@code $currentDate} are not valid pipeline stages.</p>
     *
     * <p>The field values of an entity, of a non-operator {@code Map} that is not a {@link Bson}, and of a name/value array are
     * written literally (each wrapped in {@code $literal}), as the single-update overloads store them, so text such as
     * {@code "$other"} is stored as is. The values of a non-operator {@link Document} (or another {@link Bson} document)
     * are passed unchanged and evaluated as aggregation expressions, for example
     * {@code new Document("total", new Document("$add", Arrays.asList("$price", "$tax")))}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Bson> updates = Arrays.asList(Updates.set("status", "active"), Updates.set("modified", new Date()));
     * async.findOneAndUpdate(Filters.eq("_id", id), updates)
     *      .thenRunAsync(doc -> System.out.println("Previous document: " + doc));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code findOneAndUpdate} operation fails while converting documents or
     * executing the MongoDB command. This includes an {@link IllegalArgumentException} when {@code objList} contains a null element.</p>
     *
     * @param filter the query filter to find the document
     * @param objList the collection of update operations to apply
     * @return a ContinuableFuture that completes with the found document (before update by default), or {@code null} if no document matches
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code objList} is null or empty
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #findOneAndUpdate(Bson, Object)
     * @see #findOneAndUpdate(Bson, Collection, FindOneAndUpdateOptions)
     */
    public ContinuableFuture<Document> findOneAndUpdate(final Bson filter, final Collection<?> objList)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotEmpty(objList, cs.objList);

        return asyncExecutor.execute(() -> collectionExecutor.findOneAndUpdate(filter, objList));
    }

    /**
     * Asynchronously finds and updates a single document using a collection of update operations with type conversion.
     *
     * <p>This method performs a non-blocking atomic find-and-update operation with multiple
     * update operations and automatic deserialization to the specified type.</p>
     *
     * <p>This overload uses the same aggregation-update pipeline and permitted-stage restrictions
     * documented by {@link #findOneAndUpdate(Bson, Collection)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Bson> updates = Arrays.asList(Updates.set("verified", true), Updates.set("verifiedAt", new Date()));
     * async.findOneAndUpdate(filter, updates, User.class)
     *      .thenRunAsync(user -> {
     *          if (user != null) {
     *              System.out.println("Previous user: " + user.getName());
     *          }
     *      });
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code findOneAndUpdate} operation fails while converting documents or
     * executing the MongoDB command. This includes an {@link IllegalArgumentException} when {@code objList} contains a null element.
     * The returned document is converted to {@code rowType} after the server has applied the update, so when that conversion fails the
     * update has already been made: retrying the call updates again.</p>
     *
     * @param <T> the type of the result document
     * @param filter the query filter to find the document
     * @param objList the collection of update operations to apply
     * @param rowType the class to deserialize the result document into
     * @return a ContinuableFuture that completes with the found document as the specified type, or {@code null} if no document matches
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code objList} is null or empty, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #findOneAndUpdate(Bson, Collection)
     */
    public <T> ContinuableFuture<T> findOneAndUpdate(final Bson filter, final Collection<?> objList, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotEmpty(objList, cs.objList);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.findOneAndUpdate(filter, objList, rowType));
    }

    /**
     * Asynchronously finds and updates a single document using a collection of update operations with custom options.
     *
     * <p>This method provides full control over an atomic find-and-update operation with
     * multiple update operations combined from a collection and custom options.</p>
     *
     * <p>This overload uses the same aggregation-update pipeline and permitted-stage restrictions
     * documented by {@link #findOneAndUpdate(Bson, Collection)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FindOneAndUpdateOptions options = new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER);
     * List<Bson> updates = buildDynamicUpdates();
     * async.findOneAndUpdate(filter, updates, options)
     *      .thenRunAsync(doc -> System.out.println("Result: " + doc));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code findOneAndUpdate} operation fails while converting documents or
     * executing the MongoDB command. This includes an {@link IllegalArgumentException} when {@code objList} contains a null element.</p>
     *
     * @param filter the query filter to find the document
     * @param objList the collection of update operations to apply
     * @param options the options to apply to the operation (null uses defaults)
     * @return a ContinuableFuture that completes with the found document, or {@code null} if no document matches
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code objList} is null or empty
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see FindOneAndUpdateOptions
     * @see #findOneAndUpdate(Bson, Collection)
     */
    public ContinuableFuture<Document> findOneAndUpdate(final Bson filter, final Collection<?> objList, final FindOneAndUpdateOptions options)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotEmpty(objList, cs.objList);

        return asyncExecutor.execute(() -> collectionExecutor.findOneAndUpdate(filter, objList, options));
    }

    /**
     * Asynchronously finds and updates a single document with collection of operations, options, and type conversion.
     *
     * <p>This method provides the most comprehensive control over an atomic find-and-update
     * operation, combining multiple update operations, custom options, and automatic
     * deserialization to the specified type.</p>
     *
     * <p>This overload uses the same aggregation-update pipeline and permitted-stage restrictions
     * documented by {@link #findOneAndUpdate(Bson, Collection)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FindOneAndUpdateOptions options = new FindOneAndUpdateOptions().upsert(true).returnDocument(ReturnDocument.AFTER);
     * async.findOneAndUpdate(filter, updatesList, options, User.class)
     *      .thenRunAsync(user -> processUpdatedUser(user));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code findOneAndUpdate} operation fails while converting documents or
     * executing the MongoDB command. This includes an {@link IllegalArgumentException} when {@code objList} contains a null element.
     * The returned document is converted to {@code rowType} after the server has applied the update, so when that conversion fails the
     * update has already been made: retrying the call updates again.</p>
     *
     * @param <T> the type of the result document
     * @param filter the query filter to find the document
     * @param objList the collection of update operations to apply
     * @param options the options to apply to the operation (null uses defaults)
     * @param rowType the class to deserialize the result document into
     * @return a ContinuableFuture that completes with the found document as the specified type, or {@code null} if no document matches
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code objList} is null or empty, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see FindOneAndUpdateOptions
     * @see #findOneAndUpdate(Bson, Collection, Class)
     */
    public <T> ContinuableFuture<T> findOneAndUpdate(final Bson filter, final Collection<?> objList, final FindOneAndUpdateOptions options,
            final Class<T> rowType) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotEmpty(objList, cs.objList);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.findOneAndUpdate(filter, objList, options, rowType));
    }

    /**
     * Asynchronously finds and replaces a single document atomically.
     *
     * <p>This method performs a non-blocking atomic find-and-replace operation. It finds the
     * first document matching the filter and replaces it entirely (except the _id) with the
     * replacement document. Returns the document before replacement by default.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * User newUser = new User("Jane Doe", "jane@example.com");
     * async.findOneAndReplace(Filters.eq("userId", "123"), newUser)
     *      .thenRunAsync(oldDoc -> System.out.println("Replaced: " + oldDoc));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code findOneAndReplace} operation fails while converting documents or
     * executing the MongoDB command. This includes an {@link IllegalArgumentException} when the converted replacement has a top-level
     * field name starting with {@code $}.</p>
     *
     * @param filter the query filter to find the document
     * @param replacement the replacement document
     * @return a ContinuableFuture that completes with the found document (before replacement by default), or {@code null} if no document matches
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code replacement} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #findOneAndReplace(Bson, Object, FindOneAndReplaceOptions)
     */
    public ContinuableFuture<Document> findOneAndReplace(final Bson filter, final Object replacement)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(replacement, cs.replacement);

        return asyncExecutor.execute(() -> collectionExecutor.findOneAndReplace(filter, replacement));
    }

    /**
     * Asynchronously finds and replaces a single document atomically with type conversion.
     *
     * <p>This method performs a non-blocking atomic find-and-replace operation with automatic
     * deserialization of the returned document to the specified type.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * User replacement = new User("Updated Name", "new@email.com");
     * async.findOneAndReplace(Filters.eq("_id", id), replacement, User.class)
     *      .thenRunAsync(oldUser -> {
     *          if (oldUser != null) {
     *              System.out.println("Previous: " + oldUser.getName());
     *          }
     *      });
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code findOneAndReplace} operation fails while converting documents or
     * executing the MongoDB command. This includes an {@link IllegalArgumentException} when the converted replacement has a top-level
     * field name starting with {@code $}. The returned document is converted to {@code rowType} after the server has replaced the
     * document, so when that conversion fails the replacement has already been made: retrying the call replaces again.</p>
     *
     * @param <T> the type of the result document
     * @param filter the query filter to find the document
     * @param replacement the replacement document
     * @param rowType the class to deserialize the result document into
     * @return a ContinuableFuture that completes with the found document as the specified type, or {@code null} if no document matches
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code replacement} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #findOneAndReplace(Bson, Object)
     */
    public <T> ContinuableFuture<T> findOneAndReplace(final Bson filter, final Object replacement, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(replacement, cs.replacement);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.findOneAndReplace(filter, replacement, rowType));
    }

    /**
     * Asynchronously finds and replaces a single document atomically with custom options.
     *
     * <p>This method performs a non-blocking atomic find-and-replace operation with additional
     * control through FindOneAndReplaceOptions. You can specify whether to return the document
     * before or after replacement, enable upsert, and set other behaviors.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FindOneAndReplaceOptions options = new FindOneAndReplaceOptions()
     *     .returnDocument(ReturnDocument.AFTER)
     *     .upsert(true);
     * async.findOneAndReplace(filter, replacement, options)
     *      .thenRunAsync(doc -> System.out.println("New document: " + doc));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code findOneAndReplace} operation fails while converting documents or
     * executing the MongoDB command. This includes an {@link IllegalArgumentException} when the converted replacement has a top-level
     * field name starting with {@code $}.</p>
     *
     * @param filter the query filter to find the document
     * @param replacement the replacement document
     * @param options the options to apply to the operation (null uses defaults)
     * @return a ContinuableFuture that completes with the found document, or {@code null} if no document matches
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code replacement} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see FindOneAndReplaceOptions
     * @see #findOneAndReplace(Bson, Object)
     */
    public ContinuableFuture<Document> findOneAndReplace(final Bson filter, final Object replacement, final FindOneAndReplaceOptions options)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(replacement, cs.replacement);

        return asyncExecutor.execute(() -> collectionExecutor.findOneAndReplace(filter, replacement, options));
    }

    /**
     * Asynchronously finds and replaces a single document with custom options and type conversion.
     *
     * <p>This method provides full control over an atomic find-and-replace operation with
     * custom options and automatic deserialization to the specified type.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FindOneAndReplaceOptions options = new FindOneAndReplaceOptions().projection(Projections.include("name", "email"));
     * async.findOneAndReplace(filter, newUser, options, User.class)
     *      .thenRunAsync(user -> logUserChange(user));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code findOneAndReplace} operation fails while converting documents or
     * executing the MongoDB command. This includes an {@link IllegalArgumentException} when the converted replacement has a top-level
     * field name starting with {@code $}. The returned document is converted to {@code rowType} after the server has replaced (or, with
     * {@code upsert}, inserted) the document, so when that conversion fails the write has already been made: retrying the call writes
     * again.</p>
     *
     * @param <T> the type of the result document
     * @param filter the query filter to find the document
     * @param replacement the replacement document
     * @param options the options to apply to the operation (null uses defaults)
     * @param rowType the class to deserialize the result document into
     * @return a ContinuableFuture that completes with the found document as the specified type, or {@code null} if no document matches
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code replacement} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see FindOneAndReplaceOptions
     * @see #findOneAndReplace(Bson, Object, Class)
     */
    public <T> ContinuableFuture<T> findOneAndReplace(final Bson filter, final Object replacement, final FindOneAndReplaceOptions options,
            final Class<T> rowType) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(replacement, cs.replacement);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.findOneAndReplace(filter, replacement, options, rowType));
    }

    /**
     * Asynchronously finds and deletes a single document atomically.
     *
     * <p>This method performs a non-blocking atomic find-and-delete operation. It finds the
     * first document matching the filter, deletes it, and returns the deleted document.
     * This is useful when you need to retrieve a document while ensuring it's removed.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.findOneAndDelete(Filters.eq("status", "processed"))
     *      .thenRunAsync(doc -> System.out.println("Deleted document: " + doc));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code findOneAndDelete} operation fails while converting documents or
     * executing the MongoDB command.</p>
     *
     * @param filter the query filter to find the document
     * @return a ContinuableFuture that completes with the deleted document, or {@code null} if no document matches
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #findOneAndDelete(Bson, FindOneAndDeleteOptions)
     * @see #deleteOne(Bson)
     */
    public ContinuableFuture<Document> findOneAndDelete(final Bson filter) throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);

        return asyncExecutor.execute(() -> collectionExecutor.findOneAndDelete(filter));
    }

    /**
     * Asynchronously finds and deletes a single document atomically with type conversion.
     *
     * <p>This method performs a non-blocking atomic find-and-delete operation with automatic
     * deserialization of the deleted document to the specified type.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.findOneAndDelete(Filters.eq("expired", true), Session.class)
     *      .thenRunAsync(session -> logExpiredSession(session));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code findOneAndDelete} operation fails while converting documents or
     * executing the MongoDB command. The deleted document is converted to {@code rowType} after the server has deleted it, so when that
     * conversion fails the document is already gone: retrying the call deletes another matching document.</p>
     *
     * @param <T> the type of the result document
     * @param filter the query filter to find the document
     * @param rowType the class to deserialize the result document into
     * @return a ContinuableFuture that completes with the deleted document as the specified type, or {@code null} if no document matches
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #findOneAndDelete(Bson)
     */
    public <T> ContinuableFuture<T> findOneAndDelete(final Bson filter, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.findOneAndDelete(filter, rowType));
    }

    /**
     * Asynchronously finds and deletes a single document atomically with custom options.
     *
     * <p>This method performs a non-blocking atomic find-and-delete operation with additional
     * control through FindOneAndDeleteOptions. You can specify sort order, projections,
     * and other behaviors for the operation.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FindOneAndDeleteOptions options = new FindOneAndDeleteOptions()
     *     .sort(Sorts.ascending("priority"))
     *     .projection(Projections.include("taskId", "status"));
     * async.findOneAndDelete(Filters.eq("status", "pending"), options)
     *      .thenRunAsync(doc -> processNextTask(doc));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code findOneAndDelete} operation fails while converting documents or
     * executing the MongoDB command.</p>
     *
     * @param filter the query filter to find the document
     * @param options the options to apply to the operation (null uses defaults)
     * @return a ContinuableFuture that completes with the deleted document, or {@code null} if no document matches
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see FindOneAndDeleteOptions
     * @see #findOneAndDelete(Bson)
     */
    public ContinuableFuture<Document> findOneAndDelete(final Bson filter, final FindOneAndDeleteOptions options)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);

        return asyncExecutor.execute(() -> collectionExecutor.findOneAndDelete(filter, options));
    }

    /**
     * Asynchronously finds and deletes a single document with custom options and type conversion.
     *
     * <p>This method provides full control over an atomic find-and-delete operation with
     * custom options and automatic deserialization to the specified type.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FindOneAndDeleteOptions options = new FindOneAndDeleteOptions().maxTime(5, TimeUnit.SECONDS);
     * async.findOneAndDelete(filter, options, Task.class)
     *      .thenRunAsync(task -> completeTask(task));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code findOneAndDelete} operation fails while converting documents or
     * executing the MongoDB command. The deleted document is converted to {@code rowType} after the server has deleted it, so when that
     * conversion fails the document is already gone: retrying the call deletes another matching document.</p>
     *
     * @param <T> the type of the result document
     * @param filter the query filter to find the document
     * @param options the options to apply to the operation (null uses defaults)
     * @param rowType the class to deserialize the result document into
     * @return a ContinuableFuture that completes with the deleted document as the specified type, or {@code null} if no document matches
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see FindOneAndDeleteOptions
     * @see #findOneAndDelete(Bson, Class)
     */
    public <T> ContinuableFuture<T> findOneAndDelete(final Bson filter, final FindOneAndDeleteOptions options, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return asyncExecutor.execute(() -> collectionExecutor.findOneAndDelete(filter, options, rowType));
    }

    /**
     * Asynchronously retrieves distinct values for a specified field.
     *
     * <p>This method performs a non-blocking operation to get all distinct values of a
     * specific field across all documents in the collection. Returns the values as a
     * stream of the specified type. This runs MongoDB's native {@code distinct} command, which unwinds an
     * array-valued field: each array element is a separate distinct value (this includes Java array properties,
     * which the {@link MongoDBBase} codec writes as BSON arrays).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.distinct("category", String.class)
     *      .thenRunAsync(stream -> stream.forEach(System.out::println));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code distinct} operation fails while converting documents or executing
     * the MongoDB command. The command returns every value in one reply, which the delegated call decodes as {@code rowType} before the
     * stream is delivered, so a value that cannot be decoded (for example a string or fractional value requested as {@code Long}, a
     * {@link org.bson.BsonInvalidOperationException}) fails the future; consuming the delivered stream sends no further command.</p>
     *
     * <p>If cancellation of the returned future succeeds, any stream created by this operation is closed,
     * including a stream created after cancellation. Cancellation after successful completion returns
     * {@code false} and does not close the delivered stream; the caller must close it after use.</p>
     *
     * @param <T> the type of the distinct values
     * @param fieldName the field name to get distinct values for
     * @param rowType the class to deserialize the distinct values into
     * @return a ContinuableFuture that completes with a Stream of distinct values
     * @throws IllegalArgumentException if {@code fieldName} is null or empty, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor (or {@code abacus-common}'s shared default {@code N.ASYNC_EXECUTOR})
     *         has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #distinct(String, Bson, Class)
     */
    public <T> ContinuableFuture<Stream<T>> distinct(final String fieldName, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(fieldName, cs.fieldName);
        N.checkArgNotNull(rowType, cs.rowType);

        return executeStream(() -> collectionExecutor.distinct(fieldName, rowType));
    }

    /**
     * Asynchronously retrieves distinct values for a specified field with a filter.
     *
     * <p>This method performs a non-blocking operation to get distinct values of a specific
     * field, but only from documents matching the provided filter. Returns the values as
     * a stream of the specified type. As with {@link #distinct(String, Class)}, an array-valued field is
     * unwound: each array element is a separate distinct value.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.distinct("department", Filters.eq("active", true), String.class)
     *      .thenRunAsync(stream -> stream.sorted().forEach(System.out::println));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code distinct} operation fails while converting documents or executing
     * the MongoDB command. As with {@link #distinct(String, Class)}, every returned value is decoded as {@code rowType} before the stream
     * is delivered, so a value that cannot be decoded fails the future; consuming the delivered stream sends no further command.</p>
     *
     * <p>If cancellation of the returned future succeeds, any stream created by this operation is closed,
     * including a stream created after cancellation. Cancellation after successful completion returns
     * {@code false} and does not close the delivered stream; the caller must close it after use.</p>
     *
     * @param <T> the type of the distinct values
     * @param fieldName the field name to get distinct values for
     * @param filter the query filter to apply before getting distinct values (must not be null)
     * @param rowType the class to deserialize the distinct values into
     * @return a ContinuableFuture that completes with a Stream of distinct values
     * @throws IllegalArgumentException if {@code fieldName} is null or empty, or if {@code filter} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor (or {@code abacus-common}'s shared default {@code N.ASYNC_EXECUTOR})
     *         has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #distinct(String, Class)
     */
    public <T> ContinuableFuture<Stream<T>> distinct(final String fieldName, final Bson filter, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(fieldName, cs.fieldName);
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return executeStream(() -> collectionExecutor.distinct(fieldName, filter, rowType));
    }

    /**
     * Asynchronously executes an aggregation pipeline and returns results as Documents.
     *
     * <p>This method performs a non-blocking aggregation operation using the provided pipeline.
     * Aggregation pipelines allow for complex data transformations and analysis operations
     * including filtering, grouping, sorting, and reshaping documents.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Bson> pipeline = Arrays.asList(
     *     Aggregates.match(Filters.eq("status", "active")),
     *     Aggregates.group("$category", Accumulators.sum("total", 1))
     * );
     * async.aggregate(pipeline).thenRunAsync(stream -> 
     *     stream.forEach(doc -> System.out.println(doc)));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code aggregate} operation fails while converting documents or executing
     * the MongoDB command. This includes the driver's {@link IllegalArgumentException} when {@code pipeline} contains a null stage (only a
     * null {@code pipeline} itself is rejected at the call site). Failures while consuming the returned stream are raised during
     * consumption.</p>
     *
     * <p>If cancellation of the returned future succeeds, any stream created by this operation is closed,
     * including a stream created after cancellation. Cancellation after successful completion returns
     * {@code false} and does not close the delivered stream; the caller must close it after use.</p>
     *
     * @param pipeline the aggregation pipeline to execute
     * @return a ContinuableFuture that completes with a Stream of result Documents
     * @throws IllegalArgumentException if {@code pipeline} is null
     * @throws IllegalStateException if the backing AsyncExecutor (or {@code abacus-common}'s shared default {@code N.ASYNC_EXECUTOR})
     *         has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #aggregate(List, Class)
     * @see com.mongodb.client.model.Aggregates
     */
    public ContinuableFuture<Stream<Document>> aggregate(final List<? extends Bson> pipeline)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(pipeline, cs.pipeline);

        return executeStream(() -> collectionExecutor.aggregate(pipeline));
    }

    /**
     * Asynchronously executes an aggregation pipeline with type conversion.
     *
     * <p>This method performs a non-blocking aggregation operation with automatic
     * deserialization of results to the specified type. Useful when the aggregation
     * output matches a known document structure. Result types that can directly hold a {@link Document}
     * (such as {@code Object} or {@link Bson}) receive the raw output documents.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Bson> pipeline = Arrays.asList(
     *     Aggregates.match(Filters.gte("score", 80)),
     *     Aggregates.sort(Sorts.descending("score"))
     * );
     * async.aggregate(pipeline, StudentResult.class).thenRunAsync(stream ->
     *     stream.limit(10).forEach(result -> System.out.println(result)));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code aggregate} operation fails while converting documents or executing
     * the MongoDB command. This includes the driver's {@link IllegalArgumentException} when {@code pipeline} contains a null stage (only a
     * null {@code pipeline} itself is rejected at the call site). Failures while consuming the returned stream are raised during
     * consumption.</p>
     *
     * <p>If cancellation of the returned future succeeds, any stream created by this operation is closed,
     * including a stream created after cancellation. Cancellation after successful completion returns
     * {@code false} and does not close the delivered stream; the caller must close it after use.</p>
     *
     * @param <T> the type of the result documents
     * @param pipeline the aggregation pipeline to execute
     * @param rowType the class to deserialize the result documents into
     * @return a ContinuableFuture that completes with a Stream of result objects
     * @throws IllegalArgumentException if {@code pipeline} is null, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor (or {@code abacus-common}'s shared default {@code N.ASYNC_EXECUTOR})
     *         has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #aggregate(List)
     * @see com.mongodb.client.model.Aggregates
     */
    public <T> ContinuableFuture<Stream<T>> aggregate(final List<? extends Bson> pipeline, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotNull(pipeline, cs.pipeline);
        N.checkArgNotNull(rowType, cs.rowType);

        return executeStream(() -> collectionExecutor.aggregate(pipeline, rowType));
    }

    /**
     * Asynchronously groups documents by a single field.
     *
     * <p>This method performs a non-blocking group operation on documents by the specified field.
     * It's a convenience method that creates an aggregation pipeline with a $group stage; each
     * resulting document is the raw {@code {_id: <field value>}} group document.
     * This is a beta API and may change in future versions.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.groupBy("department")
     *      .thenRunAsync(stream -> stream.forEach(group -> System.out.println(group.get("_id"))));   // each distinct department
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code groupBy} operation fails while converting documents or executing
     * the MongoDB command. Failures while consuming the returned stream are raised during consumption.</p>
     *
     * <p>If cancellation of the returned future succeeds, any stream created by this operation is closed,
     * including a stream created after cancellation. Cancellation after successful completion returns
     * {@code false} and does not close the delivered stream; the caller must close it after use.</p>
     *
     * @param fieldName the field name to group by. A path with an empty or {@code '$'}-prefixed segment (such as {@code "a..b"} or {@code "$status"}) is rejected
     *        by the delegated {@code groupBy} operation and completes the returned future exceptionally
     * @return a ContinuableFuture that completes with a Stream of grouped Documents
     * @throws IllegalArgumentException if {@code fieldName} is null or empty
     * @throws IllegalStateException if the backing AsyncExecutor (or {@code abacus-common}'s shared default {@code N.ASYNC_EXECUTOR})
     *         has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #groupBy(Collection)
     * @see #aggregate(List)
     */
    @Beta
    public ContinuableFuture<Stream<Document>> groupBy(final String fieldName)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(fieldName, cs.fieldName);

        return executeStream(() -> collectionExecutor.groupBy(fieldName));
    }

    /**
     * Asynchronously groups documents by a single field, converting each group to the specified type.
     *
     * <p>This method performs a non-blocking group operation on documents by the specified field and converts
     * the results as {@link MongoCollectionExecutor#groupBy(String, Class)} does.
     * {@link Document} results are the raw {@code {_id: <key>}} group documents; other Map, bean, and
     * {@code Object} results receive {@code {<fieldName>: <key>}} rows (a dotted {@code fieldName} such as
     * {@code "a.b"} yields the nested row {@code {a: {b: <key>}}}); a single-value {@code rowType}
     * (such as {@code String.class}) emits each group key converted to that type.
     * This is a beta API and may change in future versions.</p>
     *
     * <p>The group of documents that lack the field has key {@code null}: it is emitted as a {@code null} element for a
     * plain wrapper or reference {@code rowType} (such as {@code Integer.class} or {@code String.class}); it is omitted
     * for a {@code rowType} whose default value is not {@code null} &mdash; a primitive such as {@code int.class}, or a
     * holder such as {@code Optional.class}, {@code OptionalInt.class} or {@code Nullable.class} &mdash; rather than
     * converted to that default; it is included as a {@code {<fieldName>: null}} row for Map, bean, and {@code Object}
     * results (nested, such as {@code {a: {b: null}}}, for a dotted {@code fieldName}); and an object-array or
     * {@code Collection} {@code rowType} receives a one-element row holding the row's one top-level value: {@code [null]}
     * for a plain {@code fieldName}, the nested document {@code [{b: null}]} for a dotted {@code fieldName} such as
     * {@code "a.b"}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.groupBy("address.city", String.class)
     *      .thenRunAsync(stream -> stream.forEach(city -> System.out.println(city)));   // each distinct city, e.g. "Paris", "Rome"
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code groupBy} operation fails while converting documents or executing
     * the MongoDB command. Failures while consuming the returned stream are raised during consumption.</p>
     *
     * <p>If cancellation of the returned future succeeds, any stream created by this operation is closed,
     * including a stream created after cancellation. Cancellation after successful completion returns
     * {@code false} and does not close the delivered stream; the caller must close it after use.</p>
     *
     * @param <T> the target type for results
     * @param fieldName the field name to group by. A path with an empty or {@code '$'}-prefixed segment (such as {@code "a..b"} or {@code "$status"}) is rejected
     *        by the delegated {@code groupBy} operation and completes the returned future exceptionally
     * @param rowType the class to convert results to
     * @return a ContinuableFuture that completes with a Stream of typed grouped results
     * @throws IllegalArgumentException if {@code fieldName} is null or empty, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor (or {@code abacus-common}'s shared default {@code N.ASYNC_EXECUTOR})
     *         has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #groupBy(String)
     * @see #groupBy(Collection, Class)
     * @see #aggregate(List, Class)
     */
    @Beta
    public <T> ContinuableFuture<Stream<T>> groupBy(final String fieldName, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(fieldName, cs.fieldName);
        N.checkArgNotNull(rowType, cs.rowType);

        return executeStream(() -> collectionExecutor.groupBy(fieldName, rowType));
    }

    /**
     * Asynchronously groups documents by multiple fields.
     *
     * <p>This method performs a non-blocking group operation on documents by multiple fields.
     * It's a convenience method that creates an aggregation pipeline with a $group stage
     * for composite grouping; each resulting document is the raw group document whose {@code _id} is the
     * composite key, e.g. {@code {_id: {department: <value>, location: <value>}}}.
     * This is a beta API and may change in future versions.</p>
     *
     * <p>Documents that lack one of the group fields and documents holding {@code null} in it form one group; in the
     * {@code _id} key document that field is present with the value {@code null} (for example
     * {@code {_id: {department: "sales", location: null}}}), and a dotted path such as {@code "a.b"} appears as the nested
     * document {@code {a: {b: <value>}}}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.groupBy(Arrays.asList("department", "location"))
     *      .thenRunAsync(stream -> stream.forEach(group -> System.out.println(group)));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code groupBy} operation fails while converting documents or executing
     * the MongoDB command. Failures while consuming the returned stream are raised during consumption.</p>
     *
     * <p>If cancellation of the returned future succeeds, any stream created by this operation is closed,
     * including a stream created after cancellation. Cancellation after successful completion returns
     * {@code false} and does not close the delivered stream; the caller must close it after use.</p>
     *
     * @param fieldNames the collection of field names to group by.
     *        Dotted paths produce nested key fields; paths must have nonempty segments that do not start with {@code '$'}, and no path may be an ancestor of another.
     *        Invalid or overlapping member paths complete the returned future exceptionally.
     * @return a ContinuableFuture that completes with a Stream of grouped Documents
     * @throws IllegalArgumentException if {@code fieldNames} is null or empty
     * @throws IllegalStateException if the backing AsyncExecutor (or {@code abacus-common}'s shared default {@code N.ASYNC_EXECUTOR})
     *         has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #groupBy(String)
     * @see #aggregate(List)
     */
    @Beta
    public ContinuableFuture<Stream<Document>> groupBy(final Collection<String> fieldNames)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(fieldNames, cs.fieldNames);

        return executeStream(() -> collectionExecutor.groupBy(fieldNames));
    }

    /**
     * Asynchronously groups documents by multiple fields, converting each group to the specified type.
     *
     * <p>This method performs a non-blocking composite group operation and converts the results as
     * {@link MongoCollectionExecutor#groupBy(Collection, Class)} does.
     * This is a beta API and may change in future versions.</p>
     *
     * <p>Documents that lack one of the group fields and documents holding {@code null} in it form one group. In the
     * result that field is present with the value {@code null} &mdash; inside {@code _id} for {@link Document} rows, as a
     * top-level field or property for Map, bean and {@code Object} rows &mdash; and a dotted path such as {@code "a.b"}
     * appears as the nested document {@code {a: {b: <value>}}}.</p>
     *
     * <p>If {@code fieldNames} contains only one distinct field and {@code rowType} is a single-value type,
     * each group key is converted to that type; the null-key group is then omitted for a single-value type whose default
     * value is not {@code null} (a primitive class token such as {@code int.class}, or {@code Optional.class},
     * {@code OptionalInt.class}, {@code Nullable.class} and similar holders) and emitted as {@code null} for a plain
     * wrapper or reference single-value type; an array key that merely contains {@code null} (such as {@code [1, null]}) is
     * an ordinary group and is never omitted. With two or more distinct fields each row carries one value per field, so a
     * single-value {@code rowType} cannot hold it: consuming the stream then fails with {@link IllegalArgumentException}.
     * Exception: dotted fields under one top-level field (such as {@code "a.b"} and {@code "a.c"}) arrive as the single
     * nested document {@code {a: {b: ..., c: ...}}}, which is converted as a whole (to its JSON text for {@code String}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.groupBy(Arrays.asList("year", "month"), MonthlyGroup.class)
     *      .thenRunAsync(stream -> stream.forEach(group -> processMonthly(group)));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code groupBy} operation fails while converting documents or executing
     * the MongoDB command. Failures while consuming the returned stream are raised during consumption.</p>
     *
     * <p>If cancellation of the returned future succeeds, any stream created by this operation is closed,
     * including a stream created after cancellation. Cancellation after successful completion returns
     * {@code false} and does not close the delivered stream; the caller must close it after use.</p>
     *
     * @param <T> the target type for results
     * @param fieldNames the collection of field names to group by.
     *        Dotted paths produce nested key fields; paths must have nonempty segments that do not start with {@code '$'}, and no path may be an ancestor of another.
     *        Invalid or overlapping member paths complete the returned future exceptionally.
     * @param rowType the class to convert results to
     * @return a ContinuableFuture that completes with a Stream of typed grouped results
     * @throws IllegalArgumentException if {@code fieldNames} is null or empty, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor (or {@code abacus-common}'s shared default {@code N.ASYNC_EXECUTOR})
     *         has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #groupBy(Collection)
     * @see #groupBy(String, Class)
     * @see #aggregate(List, Class)
     */
    @Beta
    public <T> ContinuableFuture<Stream<T>> groupBy(final Collection<String> fieldNames, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(fieldNames, cs.fieldNames);
        N.checkArgNotNull(rowType, cs.rowType);

        return executeStream(() -> collectionExecutor.groupBy(fieldNames, rowType));
    }

    /**
     * Asynchronously groups documents by a single field and counts frequency in each group.
     *
     * <p>This method performs a non-blocking group operation that both groups documents by the
     * specified field and counts the number of documents in each group. It's a convenience method
     * that creates an aggregation pipeline with a $group stage using a $sum accumulator. Each result is
     * the raw {@code {_id: <field value>, count: <n>}} group document.</p>
     *
     * <p>This is a beta API and may change in future versions.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Count users by department:
     * async.groupByAndCount("department")
     *      .thenRunAsync(stream -> {
     *          stream.forEach(group -> {
     *              System.out.println("Department: " + group.get("_id") + 
     *                               ", Count: " + group.get("count"));
     *          });
     *      });
     *
     * // Count products by category:
     * async.groupByAndCount("category")
     *      .thenRunAsync(stream -> stream.forEach(System.out::println));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code groupByAndCount} operation fails while converting documents or
     * executing the MongoDB command. Failures while consuming the returned stream are raised during consumption.</p>
     *
     * <p>If cancellation of the returned future succeeds, any stream created by this operation is closed,
     * including a stream created after cancellation. Cancellation after successful completion returns
     * {@code false} and does not close the delivered stream; the caller must close it after use.</p>
     *
     * @param fieldName the field name to group by and count. A path with an empty or {@code '$'}-prefixed segment (such as {@code "a..b"} or {@code "$status"}) is rejected
     *        by the delegated {@code groupByAndCount} operation and completes the returned future exceptionally
     * @return a ContinuableFuture that completes with a Stream of Documents containing group keys and counts
     * @throws IllegalArgumentException if {@code fieldName} is null or empty
     * @throws IllegalStateException if the backing AsyncExecutor (or {@code abacus-common}'s shared default {@code N.ASYNC_EXECUTOR})
     *         has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #groupByAndCount(Collection)
     * @see #groupBy(String)
     * @see #aggregate(List)
     */
    @Beta
    public ContinuableFuture<Stream<Document>> groupByAndCount(final String fieldName)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(fieldName, cs.fieldName);

        return executeStream(() -> collectionExecutor.groupByAndCount(fieldName));
    }

    /**
     * Asynchronously groups documents by a single field, counts frequency in each group and converts each group to the
     * specified type.
     *
     * <p>This method performs a non-blocking group-and-count operation and converts the results as
     * {@link MongoCollectionExecutor#groupByAndCount(String, Class)} does.
     * {@link Document} results are the raw {@code {_id: <key>, count: <n>}} group documents; other Map, bean,
     * and {@code Object} results receive {@code {<fieldName>: <key>, count: <n>}} rows. Because each row carries
     * two values, a single-value {@code rowType} (such as {@code String.class}) cannot hold it: consuming the
     * stream then fails with {@link IllegalArgumentException}.</p>
     *
     * <p>This is a beta API and may change in future versions.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.groupByAndCount("category", CategoryCount.class)
     *      .thenRunAsync(stream -> stream.forEach(count -> processCount(count)));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code groupByAndCount} operation fails while converting documents or
     * executing the MongoDB command. This includes an {@link IllegalArgumentException} when {@code fieldName} is {@code "count"} or starts
     * with {@code "count."} (it would collide with the count column) and {@code rowType} is not {@link Document}. Failures while consuming the
     * returned stream are raised during consumption.</p>
     *
     * <p>If cancellation of the returned future succeeds, any stream created by this operation is closed,
     * including a stream created after cancellation. Cancellation after successful completion returns
     * {@code false} and does not close the delivered stream; the caller must close it after use.</p>
     *
     * @param <T> the target type for results
     * @param fieldName the field name to group by and count. A path with an empty or {@code '$'}-prefixed segment (such as {@code "a..b"} or {@code "$status"}) is rejected
     *        by the delegated {@code groupByAndCount} operation and completes the returned future exceptionally
     * @param rowType the class to convert results to
     * @return a ContinuableFuture that completes with a Stream of typed results containing group keys and counts
     * @throws IllegalArgumentException if {@code fieldName} is null or empty, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor (or {@code abacus-common}'s shared default {@code N.ASYNC_EXECUTOR})
     *         has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #groupByAndCount(String)
     * @see #groupByAndCount(Collection, Class)
     * @see #aggregate(List, Class)
     */
    @Beta
    public <T> ContinuableFuture<Stream<T>> groupByAndCount(final String fieldName, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(fieldName, cs.fieldName);
        N.checkArgNotNull(rowType, cs.rowType);

        return executeStream(() -> collectionExecutor.groupByAndCount(fieldName, rowType));
    }

    /**
     * Asynchronously groups documents by multiple fields and counts frequency in each group.
     *
     * <p>This method performs a non-blocking group operation that groups documents by multiple
     * fields and counts the number of documents in each group. It's a convenience method that
     * creates an aggregation pipeline with a $group stage using a $sum accumulator for composite grouping.
     * Each result is the raw group document {@code {_id: {<field>: <value>, ...}, count: <n>}}.</p>
     *
     * <p>Documents that lack one of the group fields and documents holding {@code null} in it form one group; in the
     * {@code _id} key document that field is present with the value {@code null} (for example
     * {@code {_id: {department: "sales", location: null}, count: 2}}), and a dotted path such as {@code "a.b"} appears as
     * the nested document {@code {a: {b: <value>}}}.</p>
     *
     * <p>This is a beta API and may change in future versions.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Count employees by department and location:
     * async.groupByAndCount(Arrays.asList("department", "location"))
     *      .thenRunAsync(stream -> {
     *          stream.forEach(group -> {
     *              Document groupKey = (Document) group.get("_id");
     *              System.out.println("Department: " + groupKey.get("department") +
     *                               ", Location: " + groupKey.get("location") +
     *                               ", Count: " + group.get("count"));
     *          });
     *      });
     *
     * // Count products by category, brand and status:
     * List<String> fields = Arrays.asList("category", "brand", "status");
     * async.groupByAndCount(fields)
     *      .thenRunAsync(stream -> stream.forEach(System.out::println));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code groupByAndCount} operation fails while converting documents or
     * executing the MongoDB command. Failures while consuming the returned stream are raised during consumption.</p>
     *
     * <p>If cancellation of the returned future succeeds, any stream created by this operation is closed,
     * including a stream created after cancellation. Cancellation after successful completion returns
     * {@code false} and does not close the delivered stream; the caller must close it after use.</p>
     *
     * @param fieldNames the collection of field names to group by and count.
     *        Dotted paths produce nested key fields; paths must have nonempty segments that do not start with {@code '$'}, and no path may be an ancestor of another.
     *        Invalid or overlapping member paths complete the returned future exceptionally.
     * @return a ContinuableFuture that completes with a Stream of Documents containing composite group keys and counts
     * @throws IllegalArgumentException if {@code fieldNames} is null or empty
     * @throws IllegalStateException if the backing AsyncExecutor (or {@code abacus-common}'s shared default {@code N.ASYNC_EXECUTOR})
     *         has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #groupByAndCount(String)
     * @see #groupBy(Collection)
     * @see #aggregate(List)
     */
    @Beta
    public ContinuableFuture<Stream<Document>> groupByAndCount(final Collection<String> fieldNames)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(fieldNames, cs.fieldNames);

        return executeStream(() -> collectionExecutor.groupByAndCount(fieldNames));
    }

    /**
     * Asynchronously groups documents by multiple fields, counts frequency in each group and converts each group to the
     * specified type.
     *
     * <p>This method performs a non-blocking composite group-and-count operation and converts the results as
     * {@link MongoCollectionExecutor#groupByAndCount(Collection, Class)} does.</p>
     *
     * <p>Documents that lack one of the group fields and documents holding {@code null} in it form one group. In the
     * result that field is present with the value {@code null} &mdash; inside {@code _id} for {@link Document} rows, as a
     * top-level field or property for Map, bean and {@code Object} rows &mdash; and a dotted path such as {@code "a.b"}
     * appears as the nested document {@code {a: {b: <value>}}}.</p>
     *
     * <p>Because each non-{@link Document} row carries the count as well as the group fields, a single-value
     * {@code rowType} (such as {@code Long.class}) cannot hold it: consuming the stream then fails with
     * {@link IllegalArgumentException}.</p>
     *
     * <p>This is a beta API and may change in future versions.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.groupByAndCount(Arrays.asList("year", "quarter"), QuarterlyCount.class)
     *      .thenRunAsync(stream -> stream.forEach(count -> processQuarterly(count)));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code groupByAndCount} operation fails while converting documents or
     * executing the MongoDB command. This includes an {@link IllegalArgumentException} when {@code fieldNames} contains {@code "count"} or a
     * path starting with {@code "count."} (either would collide with the count column) and {@code rowType} is not {@link Document}. Failures
     * while consuming the returned stream are raised during consumption.</p>
     *
     * <p>If cancellation of the returned future succeeds, any stream created by this operation is closed,
     * including a stream created after cancellation. Cancellation after successful completion returns
     * {@code false} and does not close the delivered stream; the caller must close it after use.</p>
     *
     * @param <T> the target type for results
     * @param fieldNames the collection of field names to group by and count.
     *        Dotted paths produce nested key fields; paths must have nonempty segments that do not start with {@code '$'}, and no path may be an ancestor of another.
     *        Invalid or overlapping member paths complete the returned future exceptionally.
     * @param rowType the class to convert results to
     * @return a ContinuableFuture that completes with a Stream of typed results containing composite group keys and counts
     * @throws IllegalArgumentException if {@code fieldNames} is null or empty, or if {@code rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor (or {@code abacus-common}'s shared default {@code N.ASYNC_EXECUTOR})
     *         has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @see #groupByAndCount(Collection)
     * @see #groupByAndCount(String, Class)
     * @see #aggregate(List, Class)
     */
    @Beta
    public <T> ContinuableFuture<Stream<T>> groupByAndCount(final Collection<String> fieldNames, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(fieldNames, cs.fieldNames);
        N.checkArgNotNull(rowType, cs.rowType);

        return executeStream(() -> collectionExecutor.groupByAndCount(fieldNames, rowType));
    }

    /**
     * Asynchronously executes a map-reduce operation.
     *
     * <p>This method performs a non-blocking map-reduce operation using JavaScript functions.
     * Note: This method is deprecated as MongoDB recommends using the aggregation framework
     * instead for better performance and functionality.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * String mapFunction = "function() { emit(this.category, this.price); }";
     * String reduceFunction = "function(key, values) { return Array.sum(values); }";
     * async.mapReduce(mapFunction, reduceFunction)
     *      .thenRunAsync(stream -> stream.forEach(System.out::println));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code mapReduce} operation fails while converting documents or executing
     * the MongoDB command. Failures while consuming the returned stream are raised during consumption.</p>
     *
     * <p>If cancellation of the returned future succeeds, any stream created by this operation is closed,
     * including a stream created after cancellation. Cancellation after successful completion returns
     * {@code false} and does not close the delivered stream; the caller must close it after use.</p>
     *
     * @param mapFunction the JavaScript map function
     * @param reduceFunction the JavaScript reduce function
     * @return a ContinuableFuture that completes with a Stream of result Documents
     * @throws IllegalArgumentException if {@code mapFunction} is null or empty, or if {@code reduceFunction} is null or empty
     * @throws IllegalStateException if the backing AsyncExecutor (or {@code abacus-common}'s shared default {@code N.ASYNC_EXECUTOR})
     *         has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @deprecated Use {@link #aggregate(List)} with aggregation pipeline instead.
     * @see #aggregate(List)
     */
    @Deprecated
    public ContinuableFuture<Stream<Document>> mapReduce(final String mapFunction, final String reduceFunction)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(mapFunction, cs.mapFunction);
        N.checkArgNotEmpty(reduceFunction, cs.reduceFunction);

        return executeStream(() -> collectionExecutor.mapReduce(mapFunction, reduceFunction));
    }

    /**
     * Asynchronously executes a map-reduce operation with type conversion.
     *
     * <p>This method performs a non-blocking map-reduce operation with automatic
     * deserialization of results to the specified type. Note: This method is deprecated
     * as MongoDB recommends using the aggregation framework instead.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * async.mapReduce(mapFunction, reduceFunction, CategorySum.class)
     *      .thenRunAsync(stream -> stream.forEach(sum -> System.out.println(sum)));
     * }</pre>
     *
     * <p>The returned future completes exceptionally if the delegated {@code mapReduce} operation fails while converting documents or executing
     * the MongoDB command. Failures while consuming the returned stream are raised during consumption.</p>
     *
     * <p>If cancellation of the returned future succeeds, any stream created by this operation is closed,
     * including a stream created after cancellation. Cancellation after successful completion returns
     * {@code false} and does not close the delivered stream; the caller must close it after use.</p>
     *
     * @param <T> the type of the result documents
     * @param mapFunction the JavaScript map function
     * @param reduceFunction the JavaScript reduce function
     * @param rowType the class to deserialize the result documents into
     * @return a ContinuableFuture that completes with a Stream of result objects
     * @throws IllegalArgumentException if {@code mapFunction} is null or empty, or if {@code reduceFunction} is null or empty, or if {@code
     *         rowType} is null
     * @throws IllegalStateException if the backing AsyncExecutor (or {@code abacus-common}'s shared default {@code N.ASYNC_EXECUTOR})
     *         has been shut down before task submission
     * @throws RejectedExecutionException if the backing executor refuses the submitted task, for example because its queue is full or it has
     *         shut down
     * @deprecated Use {@link #aggregate(List, Class)} with aggregation pipeline instead.
     * @see #aggregate(List, Class)
     */
    @Deprecated
    public <T> ContinuableFuture<Stream<T>> mapReduce(final String mapFunction, final String reduceFunction, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        N.checkArgNotEmpty(mapFunction, cs.mapFunction);
        N.checkArgNotEmpty(reduceFunction, cs.reduceFunction);
        N.checkArgNotNull(rowType, cs.rowType);

        return executeStream(() -> collectionExecutor.mapReduce(mapFunction, reduceFunction, rowType));
    }

    private <T> ContinuableFuture<Stream<T>> executeStream(final Callable<Stream<T>> command) {
        final Executor executor = asyncExecutor.getExecutor();
        final CloseOnCancelFuture<T> future = new CloseOnCancelFuture<>();
        // Wrap before submitting: ContinuableFuture.wrap reads abacus-common's shared default executor, which throws
        // IllegalStateException once that pool's JVM shutdown hook has run. Thrown after submission, that failure left
        // the already-running operation (an open cursor, or an aggregate's $out/$merge write) with no future to cancel
        // it or to deliver and close its stream. wrap only stores the reference; the delegate is read later.
        final ContinuableFuture<Stream<T>> wrapped = ContinuableFuture.wrap(future);

        future.setDelegate(asyncExecutor.execute(() -> {
            final Stream<T> stream = command.call();
            future.onResult(stream);
            return stream;
        }));

        // thenUse must follow setDelegate: its delay stage asks the wrapped future isDone() when it is created.
        return wrapped.thenUse(executor);
    }

    private static final class CloseOnCancelFuture<T> implements Future<Stream<T>> {
        private volatile Future<Stream<T>> delegate;
        private Stream<T> stream;
        private boolean cancelled;

        void setDelegate(final Future<Stream<T>> delegate) {
            this.delegate = delegate;
        }

        void onResult(final Stream<T> stream) {
            final boolean closeOnCancel;

            // FutureTask discards a result that arrives after cancellation. Coordinate result
            // publication with cancel() so a late stream's cursor is closed instead of leaked.
            synchronized (this) {
                closeOnCancel = cancelled;

                if (!closeOnCancel) {
                    this.stream = stream;
                }
            }

            if (closeOnCancel && stream != null) {
                closeQuietly(stream);
            }
        }

        /**
         * Releases a stream whose cancellation already succeeded. Stream.close() runs close handlers and may throw;
         * propagating that failure would make Future.cancel() throw instead of returning its documented boolean and
         * would mask the successful cancellation, so cleanup failures are intentionally swallowed here.
         *
         * <p>The close runs with the current thread's interrupt status cleared and restores it afterwards. After a
         * successful {@code cancel(true)}, the worker that publishes a late stream has always been interrupted already
         * (FutureTask interrupts the runner before cancel returns), and the MongoDB sync driver's cursor close on an
         * interrupted thread returns normally without sending {@code killCursors}, leaving the server-side cursor open
         * until it times out.</p>
         *
         * @param stream the stream to close; must not be null
         */
        private static void closeQuietly(final Stream<?> stream) {
            final boolean interrupted = Thread.interrupted();

            try {
                stream.close();
            } catch (final Exception e) {
                // No consumer for a cleanup failure after a successful cancellation.
            } finally {
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }

        @Override
        public boolean cancel(final boolean mayInterruptIfRunning) {
            if (!delegate.cancel(mayInterruptIfRunning)) {
                return false;
            }

            final Stream<T> streamToClose;

            synchronized (this) {
                cancelled = true;
                streamToClose = stream;
                stream = null;
            }

            if (streamToClose != null) {
                closeQuietly(streamToClose);
            }

            return true;
        }

        @Override
        public boolean isCancelled() {
            return delegate.isCancelled();
        }

        @Override
        public boolean isDone() {
            return delegate.isDone();
        }

        @Override
        public Stream<T> get() throws InterruptedException, ExecutionException {
            final Stream<T> result = delegate.get();

            // WHY: the stream is the caller's once get has handed it out; this future only holds it so that a cancellation
            // racing its publication can close it. A completed delegate can no longer be cancelled, so this future must never
            // close the stream from now on; dropping the reference makes that explicit. (It frees no memory: the delegate
            // still holds the stream as its result for as long as the future is reachable.)
            synchronized (this) {
                stream = null;
            }

            return result;
        }

        @Override
        public Stream<T> get(final long timeout, final TimeUnit unit) throws InterruptedException, ExecutionException, TimeoutException {
            final Stream<T> result = delegate.get(timeout, unit);

            // the stream is the caller's now: see get()
            synchronized (this) {
                stream = null;
            }

            return result;
        }
    }
}
