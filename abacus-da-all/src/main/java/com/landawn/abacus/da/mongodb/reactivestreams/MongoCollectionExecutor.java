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

package com.landawn.abacus.da.mongodb.reactivestreams;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TimeZone;

import org.bson.BsonDocument;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.codecs.configuration.CodecConfigurationException;
import org.bson.conversions.Bson;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.ObjectId;
import org.bson.types.Symbol;

import com.landawn.abacus.annotation.Beta;
import com.landawn.abacus.da.cs;
import com.landawn.abacus.da.mongodb.MongoDBBase;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.RowDataset;
import com.landawn.abacus.util.function.Function;
import com.mongodb.BasicDBObject;
import com.mongodb.MongoException;
import com.mongodb.bulk.BulkWriteResult;
import com.mongodb.client.model.BulkWriteOptions;
import com.mongodb.client.model.CountOptions;
import com.mongodb.client.model.DeleteOptions;
import com.mongodb.client.model.EstimatedDocumentCountOptions;
import com.mongodb.client.model.FindOneAndDeleteOptions;
import com.mongodb.client.model.FindOneAndReplaceOptions;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.InsertManyOptions;
import com.mongodb.client.model.InsertOneModel;
import com.mongodb.client.model.InsertOneOptions;
import com.mongodb.client.model.Projections;
import com.mongodb.client.model.ReplaceOptions;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.model.WriteModel;
import com.mongodb.client.result.DeleteResult;
import com.mongodb.client.result.InsertManyResult;
import com.mongodb.client.result.InsertOneResult;
import com.mongodb.client.result.UpdateResult;
import com.mongodb.reactivestreams.client.ChangeStreamPublisher;
import com.mongodb.reactivestreams.client.FindPublisher;
import com.mongodb.reactivestreams.client.MongoCollection;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Reactive MongoDB collection executor providing Publisher-based database operations with full reactive streams support.
 *
 * <p>This class provides a comprehensive reactive interface for MongoDB collection operations, returning
 * Publishers for database operations. It integrates seamlessly with reactive frameworks like Project Reactor,
 * RxJava, and supports the full reactive streams specification including backpressure, error handling,
 * and completion semantics.</p>
 *
 * <h2>Key Features</h2>
 * <h3>Core Capabilities:</h3>
 * <ul>
 *   <li><strong>Publisher-Based Operations:</strong> Database-operation methods return Publishers (typically
 *       {@link Mono} or {@link Flux}) for reactive composition; {@link #coll()} is a synchronous accessor</li>
 *   <li><strong>Backpressure Support:</strong> Honours reactive-streams backpressure via the underlying driver</li>
 *   <li><strong>Error Propagation:</strong> Database failures surface as Publisher {@code onError} signals;
 *       argument validation and write-value conversion can fail synchronously while a publisher is built. A closed
 *       {@code MongoClient} is reported the same split way: {@code exists}, {@code count},
 *       {@code estimatedDocumentCount} and the write methods (inserts, updates, replaces, deletes, bulk writes and
 *       {@code findOneAndXxx}) build their driver operation when called and throw {@link IllegalStateException}
 *       there, while the find-based reads ({@code get}, {@code findFirst}, {@code list}, {@code queryForXxx},
 *       {@code query}), {@code distinct}, {@code aggregate}, {@code groupBy}/{@code groupByAndCount},
 *       {@code mapReduce} and {@code watch} return their publisher and signal it on subscription</li>
 *   <li><strong>Cursor Lifecycle:</strong> The driver's {@link FindPublisher} cursor is opened on subscription
 *       and closed automatically on completion, cancellation, or error</li>
 *   <li><strong>Integration Ready:</strong> Direct compatibility with Reactor, RxJava, and any other library
 *       that consumes {@code org.reactivestreams.Publisher}</li>
 * </ul>
 *
 * <h3>Reactive Patterns:</h3>
 * <ul>
 *   <li><strong>Cold Publishers:</strong> Every returned {@code Mono}/{@code Flux} is <i>cold</i> — no
 *       request is sent to MongoDB until the Publisher is subscribed to, and each new subscription executes
 *       the operation again (and opens a new cursor for find/aggregate). Re-subscribing a write operation
 *       therefore re-issues the write: an update is applied again, but an insert (including the inserts of
 *       {@code bulkInsert}/{@code bulkWrite}) re-sends the {@code _id} values fixed when the method was called and
 *       fails with a duplicate-key error instead of writing again. To write once per subscription, build the
 *       request inside {@code Mono.defer(...)} from new documents (see {@link #insertOne(Object)}).</li>
 *   <li><strong>When Arguments Are Read:</strong> Arguments are validated, and an entity, {@code Map} or name/value-array
 *       argument is converted into a new document, when a method is called; nested values such as a property's
 *       {@code List} are shared with that document, not copied. Field-name collections and the update collections of the
 *       pipeline-update overloads are read then too. A caller-supplied {@link Document} (a filter, sort, projection,
 *       document to insert or replace, or operator update) and the pipeline {@code List} of {@code aggregate}/{@code watch}
 *       are passed to the driver by reference and encoded each time the request is sent, so a change made to them
 *       before or between subscriptions is sent (a non-operator update document is wrapped in {@code $set} as a copy of
 *       its top level). A value in such a document that has no codec is therefore signalled as a
 *       {@link CodecConfigurationException} on subscription, while driver-built expressions such as
 *       {@code Filters.eq(...)} or {@code Updates.set(...)} are encoded when the driver builds the operation, so
 *       {@code exists}, {@code count} and the write methods throw it when called.</li>
 *   <li><strong>Long-lived Streams:</strong> {@link #watch()} returns a cold but long-lived
 *       {@link ChangeStreamPublisher} that opens its change-stream cursor on subscription and does not
 *       naturally complete; cancel the subscription to close the cursor.</li>
 *   <li><strong>Single-Value Operations:</strong> {@code Mono} for at-most-one result; empty Mono indicates
 *       "no match"</li>
 *   <li><strong>Multi-Value Streams:</strong> {@code Flux} for result sets, backed by a server-side cursor</li>
 *   <li><strong>No {@code null} Elements:</strong> Reactive Streams forbids {@code null} elements, so a row or value that
 *       converts to {@code null} is skipped by a {@code Flux} and makes a {@code Mono} complete empty (the blocking
 *       executor can return {@code null} list elements or a present-but-null value in those cases)</li>
 * </ul>
 *
 * <h3>Thread Safety:</h3>
 * <p>This class is thread-safe. All operations can be called concurrently from multiple threads.
 * The underlying reactive MongoDB driver handles thread safety and resource management.</p>
 *
 * <h3>Performance Considerations:</h3>
 * <ul>
 *   <li>Database I/O starts only on subscription; argument validation and write-value conversion may
 *       happen when a publisher is built</li>
 *   <li>Use appropriate schedulers to avoid blocking reactive threads</li>
 *   <li>Honour backpressure when consuming large result sets to avoid unbounded buffering</li>
 *   <li>Consider connection-pool settings for high-concurrency scenarios</li>
 *   <li>Use projection to reduce network bandwidth for large documents</li>
 * </ul>
 *
 * <p><b>Usage Examples:</b></p>
 * <pre>{@code
 * MongoCollectionExecutor executor = reactiveMongoDB.collectionExecutor("users");
 * 
 * // Single-value operations (Mono):
 * Mono<Long> countMono = executor.count();
 * Mono<Document> firstMono = executor.findFirst(Filters.eq("status", "active"));
 *
 * // Multi-value operations (Flux):
 * Flux<Document> docs = executor.list(Filters.gte("age", 18));
 *
 * // With Project Reactor integration:
 * Flux<Document> documents = docs
 *     .filter(doc -> doc.getInteger("score") > 80)
 *     .take(100)
 *     .doOnNext(doc -> System.out.println(doc.toJson()));
 * 
 * // Reactive aggregation pipeline:
 * List<Bson> pipeline = Arrays.asList(
 *     Aggregates.match(Filters.eq("status", "active")),
 *     Aggregates.group("$department", Accumulators.sum("count", 1))
 * );
 * 
 * Flux<Document> aggregated = executor.aggregate(pipeline)
 *     .doOnComplete(() -> System.out.println("Aggregation complete"))
 *     .doOnError(error -> System.err.println("Error: " + error));
 * 
 * // Subscribe to execute:
 * aggregated.subscribe(
 *     result -> processResult(result),
 *     error -> handleError(error),
 *     () -> System.out.println("Processing complete")
 * );
 * }</pre>
 *
 * <p><b>Naming convention:</b> method names match the synchronous
 * {@link com.landawn.abacus.da.mongodb.MongoCollectionExecutor} — a hybrid vocabulary of abacus "house"
 * reads ({@code get}, {@code findFirst}, {@code list}, {@code query}, {@code exists},
 * {@code count}) and MongoDB-driver writes ({@code insertOne}/{@code insertMany},
 * {@code updateOne}/{@code updateMany}, {@code replaceOne}, {@code deleteOne}/{@code deleteMany}).
 * Each result is returned as a reactive {@code Publisher} ({@code Mono}/{@code Flux}).
 * Unlike the blocking API, there is deliberately no {@code gett} and no {@code queryForSingleNonNull}:
 * an empty {@code Mono} already signals absence, so the null-vs-{@code Optional} (and
 * {@code Nullable}-vs-{@code Optional}) distinction those blocking siblings exist for does not
 * apply here — {@code get} and {@link #queryForSingleValue(String, Bson, Class)} cover both.</p>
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
 * <p>A rejected document, and a value that cannot be converted to {@code rowType}, make the returned publisher signal an
 * {@link IllegalArgumentException} once the documents are fetched, except that a number outside the range of a numeric BSON
 * value class (such as {@code 1L << 40} or {@code 1e20} read as a {@code BsonInt32}, or {@code 1e30} as a {@code BsonInt64})
 * makes it signal an {@link ArithmeticException}.</p>
 *
 * @see com.mongodb.reactivestreams.client.MongoCollection
 * @see org.reactivestreams.Publisher
 * @see org.reactivestreams.Subscriber
 * @see reactor.core.publisher.Mono
 * @see reactor.core.publisher.Flux
 * @see com.mongodb.client.model.Filters
 * @see com.mongodb.client.model.Projections
 * @see com.mongodb.client.model.Sorts
 * @see com.mongodb.client.model.Updates
 * @see com.mongodb.client.model.Aggregates
 * @see com.mongodb.client.model.Indexes
 * @see <a href="https://www.mongodb.com/docs/drivers/java/reactive-streams/">MongoDB Reactive Streams Driver</a>
 * @see <a href="https://www.reactive-streams.org/">Reactive Streams Specification</a>
 */
public final class MongoCollectionExecutor {

    /**
     * The prefix shared by all MongoDB operator keys ({@code "$"}).
     */
    static final String _$ = "$";

    /**
     * The MongoDB {@code $set} update operator key.
     */
    static final String _$SET = "$set";

    /**
     * The MongoDB {@code $expr} query operator key.
     */
    static final String _$EXPR = "$expr";

    /**
     * The MongoDB {@code $literal} aggregation operator key.
     */
    static final String _$LITERAL = "$literal";

    /**
     * The MongoDB {@code $group} aggregation stage key.
     */
    static final String _$GROUP = "$group";

    /**
     * The MongoDB {@code $sum} aggregation accumulator key.
     */
    static final String _$SUM = "$sum";

    /**
     * The field name ({@code "count"}) holding the per-group document count in group-by aggregations.
     */
    static final String _COUNT = MongoDBBase.GROUP_COUNT_FIELD;

    private final MongoCollection<Document> coll;

    /**
     * Package-private constructor for creating a reactive MongoDB collection executor.
     *
     * @param coll the reactive MongoDB collection to wrap
     * @throws IllegalArgumentException if {@code coll} is {@code null}
     */
    MongoCollectionExecutor(final MongoCollection<Document> coll) throws IllegalArgumentException {
        this.coll = N.checkArgNotNull(coll, cs.coll);
    }

    /**
     * Returns the underlying reactive MongoDB collection for advanced operations.
     *
     * <p>This method provides direct access to the MongoDB reactive streams driver's
     * {@link com.mongodb.reactivestreams.client.MongoCollection} object, allowing for advanced
     * reactive operations not directly exposed by this executor. The returned collection is the
     * same instance passed to this executor at construction time (codec/read/write settings match
     * whatever was supplied — the framework codec is applied only when the collection was obtained
     * through {@code MongoDB} factory methods that wrap the database with that registry).</p>
     *
     * <p>Unlike most methods on this executor, {@code coll()} is a plain synchronous accessor — it
     * does not return a {@code Publisher} and performs no database I/O; it simply hands back the
     * wrapped collection reference.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * MongoCollection<Document> raw = executor.coll();          // returns the wrapped collection (never null)
     *
     * // Same instance is returned on every call (no copy, no I/O):
     * boolean same = (executor.coll() == executor.coll());      // true
     *
     * // Reach driver features not surfaced by this executor, e.g. namespace / index management:
     * MongoNamespace ns = executor.coll().getNamespace();                                      // e.g. "mydb.users"
     * Publisher<String> indexCreate = executor.coll().createIndex(Indexes.ascending("email")); // cold; runs on subscription
     *
     * // Build your own reactive pipeline directly off the driver publisher:
     * Flux<Document> docs = Flux.from(executor.coll().find(Filters.eq("status", "active"))); // cold Flux
     * }</pre>
     *
     * @return the reactive MongoDB collection instance backing this executor (never {@code null})
     * @see com.mongodb.reactivestreams.client.MongoCollection
     */
    public MongoCollection<Document> coll() {
        return coll;
    }

    /**
     * Checks if a document exists with the specified ObjectId string in a reactive manner.
     *
     * <p>This method provides a reactive way to verify document existence without retrieving the full document,
     * making it efficient for existence checks. The operation completes when the existence check finishes.</p>
     * 
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * MongoCollectionExecutor executor = reactiveMongoDB.collectionExecutor("users");
     *
     * // Typical: document present -> emits true.
     * Mono<Boolean> existsMono = executor.exists("507f1f77bcf86cd799439011");          // cold Mono
     * existsMono.subscribe(exists -> System.out.println(exists ? "found" : "absent")); // e.g. "found"
     *
     * // Typical: no such document -> emits false (never empty for this method).
     * boolean present = executor.exists("507f1f77bcf86cd799439099").block();          // false when absent
     *
     * // Edge/Negative: a null id throws IllegalArgumentException synchronously (at call time,
     * // before any Mono is returned), because the id is parsed eagerly.
     * executor.exists((String) null);                            // throws IllegalArgumentException
     *
     * // Edge/Negative: a non-hex / wrong-length id also throws IllegalArgumentException at call time.
     * executor.exists("not-a-valid-objectid");                   // throws IllegalArgumentException
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails.</p>
     *
     * @param objectId the ObjectId as a string to check for existence
     * @return a Mono that emits {@code true} if a document with the specified ObjectId exists, {@code false} otherwise
     * @throws IllegalArgumentException if {@code objectId} is null or is not a 24-character hexadecimal ObjectId
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @see ObjectId
     */
    public Mono<Boolean> exists(final String objectId) throws IllegalArgumentException, CodecConfigurationException, IllegalStateException {
        return exists(createObjectId(objectId));
    }

    /**
     * Checks if a document exists with the specified ObjectId in a reactive manner.
     *
     * <p>This method provides a reactive way to verify document existence using a typed ObjectId,
     * making it efficient for existence checks. The operation completes when the existence check finishes.</p>
     * 
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ObjectId userId = new ObjectId("507f1f77bcf86cd799439011");
     *
     * // Typical: emits true when present, false when not (never empty).
     * Mono<Boolean> existsMono = executor.exists(userId);                      // cold Mono
     * existsMono.subscribe(exists -> System.out.println("exists: " + exists)); // e.g. "exists: true"
     *
     * // Typical: block for the boolean directly.
     * boolean present = executor.exists(new ObjectId()).block(); // false for a freshly minted id
     *
     * // Edge/Negative: a null ObjectId throws IllegalArgumentException synchronously (at call time),
     * // because the id-to-filter conversion runs eagerly before any Mono is returned.
     * executor.exists((ObjectId) null);                          // throws IllegalArgumentException
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails.</p>
     *
     * @param objectId the ObjectId to check for existence
     * @return a Mono that emits {@code true} if a document with the specified ObjectId exists, {@code false} otherwise
     * @throws IllegalArgumentException if {@code objectId} is null
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @see ObjectId
     */
    public Mono<Boolean> exists(final ObjectId objectId) throws IllegalArgumentException, CodecConfigurationException, IllegalStateException {
        return exists(MongoDBBase.objectIdToFilter(objectId));
    }

    /**
     * Checks if any documents exist matching the specified filter in a reactive manner.
     *
     * <p>This method provides a reactive way to verify if documents matching the given filter exist
     * without retrieving the actual documents. It is implemented as a {@code countDocuments(filter,
     * limit=1)} query, so the server stops after locating the first match.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson activeUserFilter = Filters.eq("status", "active");
     * Mono<Boolean> existsMono = executor.exists(activeUserFilter);
     *
     * existsMono.subscribe(
     *     exists -> System.out.println("Active users exist: " + exists),
     *     error -> System.err.println("Error: " + error)
     * );
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails.</p>
     *
     * @param filter the query filter to match documents against; must not be null
     * @return a {@code Mono} that, on subscription, emits a single {@code Boolean} ({@code true} when
     *         at least one document matches the filter, {@code false} otherwise), then completes
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @see Bson
     * @see com.mongodb.client.model.Filters
     */
    public Mono<Boolean> exists(final Bson filter) throws IllegalArgumentException, CodecConfigurationException, IllegalStateException {
        return count(filter, new CountOptions().limit(1)).map(c -> c > 0);
    }

    /**
     * Counts all documents in the collection in a reactive manner.
     *
     * <p>Delegates to the reactive driver's
     * {@link com.mongodb.reactivestreams.client.MongoCollection#countDocuments()
     * countDocuments()}, which is an accurate (full-scan) count rather than the metadata estimate
     * returned by {@link #estimatedDocumentCount()}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Typical: emits the exact total document count.
     * Mono<Long> countMono = executor.count();                             // cold Mono
     * countMono.subscribe(count -> System.out.println("Total: " + count)); // e.g. "Total: 100"
     *
     * // Typical: block for the value.
     * long total = executor.count().block();                     // e.g. 100L
     *
     * // Edge: an empty collection -> emits 0L (the Mono never completes empty).
     * Long zero = executor.count().block();                      // 0L when the collection has no documents
     *
     * // Edge: cold — calling count() issues no query until something subscribes.
     * Mono<Long> notRunYet = executor.count();                   // no countDocuments() call yet
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails.</p>
     *
     * @return a {@code Mono} that, on subscription, emits exactly one {@code Long} with the total
     *         count of documents in the collection, then completes
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @see com.mongodb.reactivestreams.client.MongoCollection#countDocuments()
     * @see #estimatedDocumentCount()
     */
    public Mono<Long> count() throws IllegalStateException {
        return Mono.from(coll.countDocuments());
    }

    /**
     * Counts documents matching the specified filter reactively.
     *
     * <p>This method provides a reactive way to count documents that match the given filter criteria.
     * The operation is performed asynchronously and the count is emitted when available.</p>
     * 
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson activeFilter = Filters.eq("status", "active");
     *
     * // Typical: emits the number of documents matching the filter.
     * Mono<Long> countMono = executor.count(activeFilter);                  // cold Mono
     * countMono.subscribe(count -> System.out.println("Active: " + count)); // e.g. "Active: 50"
     *
     * // Typical: block for the value.
     * long active = executor.count(activeFilter).block();        // e.g. 50L
     *
     * // Edge: a filter that matches nothing -> emits 0L (never completes empty).
     * Long none = executor.count(Filters.eq("status", "no-such")).block(); // 0L
     *
     * // Edge: cold — no countDocuments() call is issued until subscription.
     * Mono<Long> notRunYet = executor.count(activeFilter);       // nothing sent to the server yet
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails.</p>
     *
     * @param filter the query filter to match documents against; must not be null
     * @return a {@code Mono} that, on subscription, emits a single {@code Long} count of documents
     *         matching the filter, then completes
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @see Bson
     * @see com.mongodb.client.model.Filters
     */
    public Mono<Long> count(final Bson filter) throws IllegalArgumentException, CodecConfigurationException, IllegalStateException {
        N.checkArgNotNull(filter, cs.filter);

        return Mono.from(coll.countDocuments(filter));
    }

    /**
     * Counts documents matching the specified filter with custom options reactively.
     *
     * <p>This method provides a reactive way to count documents with additional counting options
     * such as limit, skip, maxTime, and collation. The operation is performed asynchronously.</p>
     * 
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * CountOptions options = new CountOptions().limit(1000).maxTime(30, TimeUnit.SECONDS);
     *
     * // Typical: count is capped by the options' limit (here at most 1000).
     * Mono<Long> countMono = executor.count(Filters.gte("age", 18), options);        // cold Mono
     * countMono.subscribe(count -> System.out.println("Adults (<=1000): " + count)); // e.g. 1000
     *
     * // Edge: a null options argument is allowed and falls back to the no-options overload.
     * long exact = executor.count(Filters.gte("age", 18), (CountOptions) null).block(); // unconstrained count
     *
     * // Edge: a skip option subtracts from the count.
     * long afterSkip = executor.count(Filters.gte("age", 18), new CountOptions().skip(10)).block();
     *
     * // Edge: no match -> emits 0L (never empty).
     * long none = executor.count(Filters.eq("age", -1), options).block();    // 0L
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails.</p>
     *
     * @param filter the query filter to match documents against; must not be null
     * @param options the count options to apply (may be null to use driver defaults)
     * @return a {@code Mono} that, on subscription, emits a single {@code Long} count of documents
     *         matching the filter with the applied options, then completes
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @see Bson
     * @see CountOptions
     * @see com.mongodb.client.model.Filters
     */
    public Mono<Long> count(final Bson filter, final CountOptions options) throws IllegalArgumentException, CodecConfigurationException, IllegalStateException {
        N.checkArgNotNull(filter, cs.filter);

        if (options == null) {
            return Mono.from(coll.countDocuments(filter));
        } else {
            return Mono.from(coll.countDocuments(filter, options));
        }
    }

    /**
     * Returns an estimated count of documents in the collection reactively.
     *
     * <p>This method provides a reactive way to get an estimated document count, which is faster than
     * an exact count but may be less accurate. It uses collection metadata rather than scanning documents.</p>
     * 
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Typical: fast, metadata-based estimate (may differ slightly from count()).
     * Mono<Long> estimatedCountMono = executor.estimatedDocumentCount();                // cold Mono
     * estimatedCountMono.subscribe(count -> System.out.println("Estimated: " + count)); // e.g. 1000
     *
     * // Typical: block for the value.
     * long approx = executor.estimatedDocumentCount().block();   // e.g. 1000L
     *
     * // Edge: an empty collection -> emits 0L (never completes empty).
     * Long zero = executor.estimatedDocumentCount().block();     // 0L for an empty collection
     *
     * // Edge: cold — no estimate is requested from the server until subscription.
     * Mono<Long> notRunYet = executor.estimatedDocumentCount();  // nothing sent yet
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails.</p>
     *
     * @return a {@code Mono} that, on subscription, emits a single {@code Long} estimated count of
     *         documents in the collection, then completes
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @see com.mongodb.reactivestreams.client.MongoCollection#estimatedDocumentCount()
     */
    public Mono<Long> estimatedDocumentCount() throws IllegalStateException {
        return Mono.from(coll.estimatedDocumentCount());
    }

    /**
     * Returns an estimated count of documents in the collection with custom options reactively.
     *
     * <p>This method provides a reactive way to get an estimated document count with additional options
     * such as maxTime. The estimate is faster than exact counting but may be less accurate.</p>
     * 
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * EstimatedDocumentCountOptions options = new EstimatedDocumentCountOptions()
     *     .maxTime(10, TimeUnit.SECONDS);
     *
     * // Typical: estimate with a server-side time budget.
     * Mono<Long> estimatedCountMono = executor.estimatedDocumentCount(options);         // cold Mono
     * estimatedCountMono.subscribe(count -> System.out.println("Estimated: " + count)); // e.g. 2000
     *
     * // Typical: block for the value.
     * long approx = executor.estimatedDocumentCount(options).block(); // e.g. 2000L
     *
     * // Edge: empty collection -> emits 0L (never completes empty).
     * Long zero = executor.estimatedDocumentCount(options).block(); // 0L for an empty collection
     *
     * // Edge/Negative: exceeding the maxTime budget surfaces a MongoExecutionTimeoutException
     * // as a Mono error (onError), not a thrown exception at call time.
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails.</p>
     *
     * @param options the estimation options to apply; may be null (default options)
     * @return a {@code Mono} that, on subscription, emits a single {@code Long} estimated count, then
     *         completes
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @see EstimatedDocumentCountOptions
     */
    public Mono<Long> estimatedDocumentCount(final EstimatedDocumentCountOptions options) throws IllegalStateException {
        if (options == null) {
            return Mono.from(coll.estimatedDocumentCount());
        } else {
            return Mono.from(coll.estimatedDocumentCount(options));
        }
    }

    /**
     * Retrieves a single document by its ObjectId string in a reactive manner.
     *
     * <p>This method provides a reactive way to retrieve a document using its string ObjectId
     * representation. The ObjectId string is parsed eagerly (before subscription), so an invalid
     * hex string surfaces as a thrown {@link IllegalArgumentException} at call time rather than
     * as a {@code Mono} error signal.</p>
     *
     * <p><b>Empty vs. present semantics:</b> on subscription, the returned {@code Mono} emits the
     * matching {@link Document} and then completes, or completes <i>empty</i> if no document has
     * the specified ObjectId.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Subscribe with all three handlers; completion follows either a value or an empty result.
     * Mono<Document> docMono = executor.get("507f1f77bcf86cd799439011"); // cold Mono
     * docMono.subscribe(
     *     doc -> System.out.println("Found: " + doc.toJson()),
     *     error -> System.err.println("Error: " + error),
     *     () -> System.out.println("Lookup complete"));          // fires after present or empty
     *
     * // Typical: block for the document (null if absent).
     * Document doc = executor.get("507f1f77bcf86cd799439011").block(); // null when no match
     *
     * // Edge: no document with that id -> Mono completes EMPTY (the onComplete handler runs, no onNext).
     *
     * // Edge/Negative: an invalid hex string throws IllegalArgumentException synchronously (at call
     * // time) — the id is parsed eagerly by the ObjectId constructor before any Mono is built.
     * executor.get("invalid");                                   // throws IllegalArgumentException
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param objectId the ObjectId as a string to search for
     * @return a {@code Mono} that emits the found document on subscription, or completes empty
     *         when no document matches the ObjectId
     * @throws IllegalArgumentException if {@code objectId} is null or is not a 24-character hexadecimal ObjectId
     * @see Document
     * @see ObjectId
     * @see com.landawn.abacus.da.mongodb.MongoCollectionExecutor#get(String)
     */
    public Mono<Document> get(final String objectId) throws IllegalArgumentException {
        return get(createObjectId(objectId));
    }

    /**
     * Retrieves a single document by its ObjectId in a reactive manner.
     *
     * <p>This method provides a reactive way to retrieve a document using a typed ObjectId.</p>
     *
     * <p><b>Empty vs. present semantics:</b> on subscription, the returned {@code Mono} emits the
     * matching {@link Document} and then completes, or completes <i>empty</i> if no document has
     * the specified ObjectId.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ObjectId userId = new ObjectId("507f1f77bcf86cd799439011");
     * Mono<Document> docMono = executor.get(userId);
     *
     * docMono.subscribe(
     *     doc -> processDocument(doc),
     *     error -> handleError(error)
     * );
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param objectId the ObjectId to search for
     * @return a {@code Mono} that emits the found document on subscription, or completes empty
     *         when no document matches the ObjectId
     * @throws IllegalArgumentException if {@code objectId} is null
     * @see Document
     * @see ObjectId
     */
    public Mono<Document> get(final ObjectId objectId) throws IllegalArgumentException {
        return get(objectId, Document.class);
    }

    /**
     * Retrieves a single document by its ObjectId string and converts it to the specified type reactively.
     *
     * <p>This method provides a reactive way to retrieve a document and automatically convert it to
     * a Java object of the specified type via the framework's Document mapping helpers
     * ({@code toEntity}/{@link MongoDB#readRow(Document, Class)}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Mono<User> userMono = executor.get("507f1f77bcf86cd799439011", User.class);
     * 
     * userMono.subscribe(
     *     user -> System.out.println("User: " + user.getName()),
     *     error -> System.err.println("Error: " + error)
     * );
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param <T> the type to convert the document to
     * @param objectId the ObjectId as a string to search for
     * @param rowType the Class representing the target type for conversion
     * @return a {@code Mono} that emits the converted object on subscription, or completes empty
     *         when no document matches the ObjectId
     * @throws IllegalArgumentException if {@code objectId} is null or is not a 24-character hexadecimal ObjectId, or if {@code rowType} is null
     * @see ObjectId
     */
    public <T> Mono<T> get(final String objectId, final Class<T> rowType) throws IllegalArgumentException {
        return get(createObjectId(objectId), rowType);
    }

    /**
     * Retrieves a single document by its ObjectId and converts it to the specified type reactively.
     *
     * <p>This method provides a reactive way to retrieve a document and automatically convert it to
     * a Java object of the specified type via the framework's Document mapping helpers
     * ({@code toEntity}/{@link MongoDB#readRow(Document, Class)}).</p>
     * 
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ObjectId userId = new ObjectId("507f1f77bcf86cd799439011");
     * Mono<User> userMono = executor.get(userId, User.class);
     * 
     * userMono.subscribe(
     *     user -> processUser(user),
     *     error -> handleError(error)
     * );
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param <T> the type to convert the document to
     * @param objectId the ObjectId to search for
     * @param rowType the Class representing the target type for conversion
     * @return a {@code Mono} that emits the converted object on subscription, or completes empty
     *         when no document matches the ObjectId
     * @throws IllegalArgumentException if {@code objectId} is null, or if {@code rowType} is null
     * @see ObjectId
     */
    public <T> Mono<T> get(final ObjectId objectId, final Class<T> rowType) throws IllegalArgumentException {
        return get(objectId, null, rowType);
    }

    /**
     * Retrieves a single document by its ObjectId string with field projection and type conversion reactively.
     *
     * <p>This method provides a reactive way to retrieve specific fields from a document identified by
     * its ObjectId string, then convert the result to the specified Java type. Field projection helps
     * reduce network traffic and memory usage by only retrieving necessary fields. A single-value {@code rowType}
     * with exactly one selected field receives that field's value, as described by
     * {@link #findFirst(Collection, Bson, Bson, Class)}.</p>
     * 
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<String> fields = Arrays.asList("name", "email", "status");
     * Mono<User> userMono = executor.get("507f1f77bcf86cd799439011", fields, User.class);
     * 
     * userMono.subscribe(
     *     user -> System.out.println("User basic info: " + user.getName())
     * );
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param <T> the type to convert the projected document to
     * @param objectId the ObjectId as a string to search for
     * @param selectPropNames the collection of field names to include in the projection (null/empty selects all fields); a null name
     *        in it is not rejected when this method is called: the driver signals an {@link IllegalArgumentException} on subscription,
     *        when it encodes the projection
     * @param rowType the Class representing the target type for conversion
     * @return a {@code Mono} that emits the converted projected object on subscription, or completes
     *         empty when no document matches the ObjectId
     * @throws IllegalArgumentException if {@code objectId} is null or is not a 24-character hexadecimal ObjectId, or if {@code rowType} is null
     * @see ObjectId
     * @see com.mongodb.client.model.Projections
     */
    public <T> Mono<T> get(final String objectId, final Collection<String> selectPropNames, final Class<T> rowType) throws IllegalArgumentException {
        return get(createObjectId(objectId), selectPropNames, rowType);
    }

    /**
     * Retrieves a single document by its ObjectId with field projection and type conversion reactively.
     *
     * <p>This method provides a reactive way to retrieve specific fields from a document identified by
     * its ObjectId, then convert the result to the specified Java type. Field projection reduces
     * network traffic and memory usage by only retrieving necessary fields. A single-value {@code rowType}
     * with exactly one selected field receives that field's value, as described by
     * {@link #findFirst(Collection, Bson, Bson, Class)}.</p>
     * 
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ObjectId userId = new ObjectId("507f1f77bcf86cd799439011");
     * Collection<String> fields = Arrays.asList("name", "email");
     * Mono<User> userMono = executor.get(userId, fields, User.class);
     * 
     * userMono.subscribe(
     *     user -> processUserBasicInfo(user)
     * );
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param <T> the type to convert the projected document to
     * @param objectId the ObjectId to search for
     * @param selectPropNames the collection of field names to include in the projection (null/empty selects all fields); a null name
     *        in it is not rejected when this method is called: the driver signals an {@link IllegalArgumentException} on subscription,
     *        when it encodes the projection
     * @param rowType the Class representing the target type for conversion
     * @return a {@code Mono} that emits the converted projected object on subscription, or completes
     *         empty when no document matches the ObjectId
     * @throws IllegalArgumentException if {@code objectId} is null, or if {@code rowType} is null
     * @see ObjectId
     * @see com.mongodb.client.model.Projections
     */
    public <T> Mono<T> get(final ObjectId objectId, final Collection<String> selectPropNames, final Class<T> rowType) throws IllegalArgumentException {
        return findFirst(selectPropNames, MongoDBBase.objectIdToFilter(objectId), null, rowType);
    }

    /**
     * Finds the first document matching the specified filter reactively.
     *
     * <p>This method provides a reactive way to retrieve the first document that matches the given
     * filter criteria. On subscription, the returned {@code Mono} emits the first matching document
     * and completes, or completes empty when no document matches.</p>
     * 
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson filter = Filters.eq("status", "active");
     *
     * // Typical: emits the first matching document, then completes.
     * Mono<Document> docMono = executor.findFirst(filter);                    // cold Mono
     * docMono.subscribe(doc -> System.out.println("First: " + doc.toJson())); // prints once if a doc matched
     *
     * // Typical: block (null if no match).
     * Document first = executor.findFirst(filter).block();       // null when nothing matches
     *
     * // Edge: no document matches -> Mono completes EMPTY (no onNext).
     * executor.findFirst(Filters.eq("status", "no-such"))
     *         .subscribe(d -> {}, e -> {}, () -> System.out.println("none")); // prints "none"
     *
     * // Negative: a null filter is rejected with IllegalArgumentException, thrown synchronously
     * // at the call site (before any Mono is returned).
     * executor.findFirst((Bson) null);                           // throws IllegalArgumentException
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param filter the query filter to match documents against (must not be null)
     * @return a {@code Mono} that emits the first matching document on subscription, or completes
     *         empty when no documents match the filter
     * @throws IllegalArgumentException if {@code filter} is null
     * @see Document
     * @see Bson
     * @see com.mongodb.client.model.Filters
     */
    public Mono<Document> findFirst(final Bson filter) throws IllegalArgumentException {
        return findFirst(filter, Document.class);
    }

    /**
     * Finds the first document matching the specified filter and converts it to the specified type reactively.
     *
     * <p>This method provides a reactive way to retrieve and convert the first document that matches
     * the given filter criteria. The document is automatically converted to the specified Java type
     * via the framework's Document mapping helpers ({@code toEntity}/{@link MongoDB#readRow(Document, Class)}).</p>
     * 
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson filter = Filters.and(
     *     Filters.eq("status", "active"),
     *     Filters.gte("age", 18)
     * );
     * Mono<User> userMono = executor.findFirst(filter, User.class);
     * 
     * userMono.subscribe(
     *     user -> System.out.println("First adult active user: " + user.getName())
     * );
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param <T> the type to convert the document to
     * @param filter the query filter to match documents against (must not be null)
     * @param rowType the Class representing the target type for conversion; must not be null
     * @return a {@code Mono} that emits the first matching document converted to {@code T} on
     *         subscription, or completes empty when no documents match
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @see Bson
     * @see com.mongodb.client.model.Filters
     */
    public <T> Mono<T> findFirst(final Bson filter, final Class<T> rowType) throws IllegalArgumentException {
        return findFirst(null, filter, rowType);
    }

    /**
     * Finds the first document matching the specified filter with field projection and type conversion reactively.
     *
     * <p>This method provides a reactive way to retrieve specific fields from the first document
     * that matches the given filter criteria, then convert the result to the specified Java type.
     * Field projection reduces network traffic and memory usage. A single-value {@code rowType} with exactly one
     * selected field receives that field's value, as described by {@link #findFirst(Collection, Bson, Bson, Class)}.</p>
     * 
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<String> fields = Arrays.asList("name", "email", "createdAt");
     * Bson filter = Filters.eq("department", "Engineering");
     * Mono<User> userMono = executor.findFirst(fields, filter, User.class);
     * 
     * userMono.subscribe(
     *     user -> System.out.println("Engineer: " + user.getName())
     * );
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param <T> the type to convert the projected document to
     * @param selectPropNames the collection of field names to include in the projection (null/empty selects all fields); a null name
     *        in it is not rejected when this method is called: the driver signals an {@link IllegalArgumentException} on subscription,
     *        when it encodes the projection
     * @param filter the query filter to match documents against (must not be null)
     * @param rowType the Class representing the target type for conversion; must not be null
     * @return a {@code Mono} that emits the first matching projected document converted to {@code T}
     *         on subscription, or completes empty when no documents match
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @see Bson
     * @see com.mongodb.client.model.Filters
     * @see com.mongodb.client.model.Projections
     */
    public <T> Mono<T> findFirst(final Collection<String> selectPropNames, final Bson filter, final Class<T> rowType) throws IllegalArgumentException {
        return findFirst(selectPropNames, filter, null, rowType);
    }

    /**
     * Finds the first document matching the filter with projection, sorting, and type conversion.
     *
     * <p>Retrieves the first document that matches the filter criteria, with specified field projection
     * and sorting, then converts the result to the target type. The sort parameter determines
     * which document is considered "first" when multiple documents match. For a single named field (a repeated
     * name, as in {@code ["a", "a"]}, counts as one field) and scalar {@code rowType} (a BSON value type such as {@link Binary}, {@link Code} or {@link Symbol} is scalar here too),
     * the named value is converted directly; if it is absent or BSON null,
     * the {@code Mono} completes empty instead of converting the implicitly projected {@code _id}. A dotted
     * path that traverses a non-null value that is not a {@link Document} (such as an array) fails with a
     * {@link ClassCastException} signalled through the publisher. Result types that can directly hold a {@link Document} (such as {@code Object} or {@link Bson})
     * receive the raw projected document, matching {@code list}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<String> fields = Arrays.asList("name", "score");
     * Bson sort = Sorts.descending("score");
     * Mono<User> topUser = executor.findFirst(fields, filter, sort, User.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param <T> the type to convert the document to
     * @param selectPropNames the collection of field names to include in the projection (null/empty selects all fields); a null name
     *        in it is not rejected when this method is called: the driver signals an {@link IllegalArgumentException} on subscription,
     *        when it encodes the projection
     * @param filter the query filter to match documents against (must not be null)
     * @param sort the sort criteria to determine document order (null for natural order)
     * @param rowType the Class representing the target type for conversion
     * @return a Mono that emits the first matching document converted to type T, or empty if no match
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @see com.mongodb.client.model.Sorts
     */
    @SuppressWarnings("unchecked")
    public <T> Mono<T> findFirst(final Collection<String> selectPropNames, final Bson filter, final Bson sort, final Class<T> rowType)
            throws IllegalArgumentException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        // Same short-circuit as list: raw documents for Document/Map/Object/Bson targets.
        if (rowType.isAssignableFrom(Document.class)) {
            return (Mono<T>) query(selectPropNames, filter, sort, 0, 1).next();
        }

        return query(selectPropNames, filter, sort, 0, 1).next().mapNotNull(toEntity(rowType, selectPropNames));
    }

    /**
     * Finds the first document using explicit Bson projection, filter, sort, and type conversion.
     *
     * <p>Provides full control over the projection by accepting a Bson projection object directly,
     * useful for complex projections like exclusions or computed fields. Results are converted
     * to the specified type. Result types that can directly hold a {@link Document} (such as
     * {@code Object} or {@link Bson}) receive the raw document, matching {@code list}. For a single-value
     * {@code rowType}, the document's sole non-{@code _id} field is converted; a matched document that has
     * only its {@code _id} (for example because it lacks the projected field) has its {@code _id} converted
     * instead. Use {@link #findFirst(Collection, Bson, Bson, Class)} to complete empty in that case.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson projection = Projections.fields(Projections.include("name"), Projections.excludeId());
     * Bson sort = Sorts.ascending("createdAt");
     * Mono<User> firstUser = executor.findFirst(projection, filter, sort, User.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param <T> the type to convert the document to
     * @param projection the Bson projection specification for fields to include/exclude (null for all fields)
     * @param filter the query filter to match documents against (must not be null)
     * @param sort the sort criteria to determine document order (null for natural order)
     * @param rowType the Class representing the target type for conversion
     * @return a Mono that emits the first matching document converted to type T, or empty if no match
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     */
    @SuppressWarnings("unchecked")
    public <T> Mono<T> findFirst(final Bson projection, final Bson filter, final Bson sort, final Class<T> rowType) throws IllegalArgumentException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        // Same short-circuit as list: raw documents for Document/Map/Object/Bson targets.
        if (rowType.isAssignableFrom(Document.class)) {
            return (Mono<T>) executeQuery(projection, filter, sort, 0, 1).next();
        }

        return executeQuery(projection, filter, sort, 0, 1).next().mapNotNull(toEntity(rowType));
    }

    /**
     * Lists all documents matching the specified filter as a reactive {@link Flux} of
     * {@link Document}.
     *
     * <p>Documents are returned as MongoDB {@code Document} objects without type conversion. The
     * underlying {@link com.mongodb.reactivestreams.client.FindPublisher} is wrapped in a
     * {@code Flux}; each subscriber gets an independent cursor.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson filter = Filters.eq("status", "active");
     *
     * // Typical: stream every matching document.
     * Flux<Document> activeDocuments = executor.list(filter);             // cold Flux
     * activeDocuments.subscribe(doc -> System.out.println(doc.toJson())); // one call per document
     *
     * // Typical: collect into a list.
     * List<Document> all = executor.list(filter).collectList().block();
     *
     * // Edge: no document matches -> Flux completes EMPTY.
     * executor.list(Filters.eq("status", "no-such"))
     *         .subscribe(d -> {}, e -> {}, () -> System.out.println("empty")); // prints "empty"
     *
     * // Negative: a null filter is rejected with IllegalArgumentException, thrown synchronously
     * // at the call site (before any Flux is returned).
     * executor.list((Bson) null);                                // throws IllegalArgumentException
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param filter the query filter to match documents against (must not be null)
     * @return a {@code Flux} that, on subscription, emits each matching document, then completes;
     *         completes empty when no documents match
     * @throws IllegalArgumentException if {@code filter} is null
     * @see com.landawn.abacus.da.mongodb.MongoCollectionExecutor#list(Bson)
     */
    public Flux<Document> list(final Bson filter) throws IllegalArgumentException {
        return list(filter, Document.class);
    }

    /**
     * Lists all documents matching the filter, converted to the specified type.
     *
     * <p>Returns a cold {@link Flux} of all documents that match the filter; each subscription opens
     * a new server-side cursor and converts every emitted document to {@code T} via the framework's
     * Document mapping helpers ({@code toEntity}/{@link MongoDB#readRow(Document, Class)}). An object-array or
     * {@link Collection} {@code rowType} receives each document's field values positionally, {@code _id} included (unlike the
     * blocking {@code list}, which converts the sole non-{@code _id} field), as described by
     * {@link #list(Collection, Bson, Bson, int, int, Class)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson filter = Filters.gte("age", 18);
     * Flux<User> adultUsers = executor.list(filter, User.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param <T> the type to convert documents to
     * @param filter the query filter to match documents against (must not be null)
     * @param rowType the Class representing the target type for conversion; must not be null
     * @return a cold {@code Flux} that, on subscription, emits each matching document converted to
     *         {@code T}, then completes; completes empty when no documents match
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     */
    public <T> Flux<T> list(final Bson filter, final Class<T> rowType) throws IllegalArgumentException {
        return list(null, filter, rowType);
    }

    /**
     * Lists documents with pagination support and type conversion.
     *
     * <p>Returns a paginated reactive stream of documents that match the filter,
     * starting from the specified offset and limited to the count. Useful for
     * implementing pagination in reactive applications. An object-array or {@link Collection} {@code rowType} receives each
     * document's field values positionally, {@code _id} included (unlike the blocking {@code list}, which converts the sole
     * non-{@code _id} field), as described by {@link #list(Collection, Bson, Bson, int, int, Class)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * int pageSize = 20;
     * int pageNumber = 3;
     * Flux<User> page = executor.list(filter, pageNumber * pageSize, pageSize, User.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param <T> the type to convert documents to
     * @param filter the query filter to match documents against (must not be null)
     * @param offset the number of documents to skip before returning results
     * @param count the maximum number of documents to return
     * @param rowType the Class representing the target type for conversion
     * @return a Flux that emits matching documents within the specified range, converted to type T
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code offset} is negative, or if {@code count} is negative, or if
     *         {@code rowType} is null
     */
    public <T> Flux<T> list(final Bson filter, final int offset, final int count, final Class<T> rowType) throws IllegalArgumentException {
        return list(null, filter, offset, count, rowType);
    }

    /**
     * Lists documents with field projection and type conversion.
     *
     * <p>Returns a reactive stream of documents matching the filter with only
     * the specified fields included, then converts each to the target type.
     * Projection reduces network traffic and memory usage. A single-value {@code rowType} with exactly one
     * selected field receives that field's values, and an object-array or {@link Collection} {@code rowType} each document's
     * field values positionally, {@code _id} included (unlike the blocking {@code list}, which converts the sole
     * non-{@code _id} field), as described by {@link #list(Collection, Bson, Bson, int, int, Class)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<String> fields = Arrays.asList("name", "email");
     * Flux<User> users = executor.list(fields, filter, User.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param <T> the type to convert documents to
     * @param selectPropNames the collection of field names to include in the projection (null/empty selects all fields); a null name
     *        in it is not rejected when this method is called: the driver signals an {@link IllegalArgumentException} on subscription,
     *        when it encodes the projection
     * @param filter the query filter to match documents against (must not be null)
     * @param rowType the Class representing the target type for conversion
     * @return a Flux that emits all matching documents with projected fields, converted to type T
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     */
    public <T> Flux<T> list(final Collection<String> selectPropNames, final Bson filter, final Class<T> rowType) throws IllegalArgumentException {
        return list(selectPropNames, filter, 0, Integer.MAX_VALUE, rowType);
    }

    /**
     * Lists documents with field projection, pagination, and type conversion.
     *
     * <p>Combines field projection with pagination to return a limited set of documents
     * with only specified fields, starting from an offset. Each document is converted
     * to the target type. A single-value {@code rowType} with exactly one selected field receives that field's
     * values, and an object-array or {@link Collection} {@code rowType} each document's field values positionally,
     * {@code _id} included (unlike the blocking {@code list}, which converts the sole non-{@code _id} field), as described by
     * {@link #list(Collection, Bson, Bson, int, int, Class)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<String> fields = Arrays.asList("id", "name", "score");
     * Flux<User> topScorers = executor.list(fields, filter, 0, 10, User.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param <T> the type to convert documents to
     * @param selectPropNames the collection of field names to include in the projection (null/empty selects all fields); a null name
     *        in it is not rejected when this method is called: when {@code count} is positive, the driver signals an
     *        {@link IllegalArgumentException} on subscription, when it encodes the projection (a {@code count} of 0 sends no projection)
     * @param filter the query filter to match documents against (must not be null)
     * @param offset the number of documents to skip before returning results
     * @param count the maximum number of documents to return
     * @param rowType the Class representing the target type for conversion
     * @return a Flux that emits matching documents within range with projected fields, converted to type T
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code offset} is negative, or if {@code count} is negative, or if
     *         {@code rowType} is null
     */
    public <T> Flux<T> list(final Collection<String> selectPropNames, final Bson filter, final int offset, final int count, final Class<T> rowType)
            throws IllegalArgumentException {
        return list(selectPropNames, filter, null, offset, count, rowType);
    }

    /**
     * Lists documents with field projection, sorting, and type conversion.
     *
     * <p>Returns a sorted reactive stream of documents matching the filter with
     * only specified fields included. Each document is converted to the target type. A single-value
     * {@code rowType} with exactly one selected field receives that field's values, and an object-array or
     * {@link Collection} {@code rowType} each document's field values positionally, {@code _id} included (unlike the blocking
     * {@code list}, which converts the sole non-{@code _id} field), as described by
     * {@link #list(Collection, Bson, Bson, int, int, Class)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<String> fields = Arrays.asList("name", "score");
     * Bson sort = Sorts.descending("score");
     * Flux<User> leaderboard = executor.list(fields, filter, sort, User.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param <T> the type to convert documents to
     * @param selectPropNames the collection of field names to include in the projection (null/empty selects all fields); a null name
     *        in it is not rejected when this method is called: the driver signals an {@link IllegalArgumentException} on subscription,
     *        when it encodes the projection
     * @param filter the query filter to match documents against (must not be null)
     * @param sort the sort criteria to determine document order (null for natural order)
     * @param rowType the Class representing the target type for conversion
     * @return a Flux that emits sorted matching documents with projected fields, converted to type T
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     */
    public <T> Flux<T> list(final Collection<String> selectPropNames, final Bson filter, final Bson sort, final Class<T> rowType)
            throws IllegalArgumentException {
        return list(selectPropNames, filter, sort, 0, Integer.MAX_VALUE, rowType);
    }

    /**
     * Lists documents with all query options: projection, filter, sort, pagination, and type conversion.
     *
     * <p>Provides complete control over the query with field projection, filtering, sorting,
     * and pagination. This is the most comprehensive list method, suitable for complex
     * query requirements in reactive applications. When exactly one field is selected (a repeated name, as in
     * {@code ["a", "a"]}, counts as one field) into a scalar type (a BSON value type such as {@link Binary}, {@link Code} or {@link Symbol} included), dotted paths are resolved
     * and documents missing that value are not emitted
     * (Reactive Streams does not permit {@code null} elements). A dotted path that traverses a non-null value that
     * is not a {@link Document} (such as an array) fails with a {@link ClassCastException} signalled through the
     * publisher. An object-array or {@link Collection} {@code rowType} (such as {@code Object[]} or {@code List}) receives each
     * document's field values positionally, {@code _id} included ({@code {_id: 7, a: 1}} as {@code [7, 1]}), as the blocking
     * executor's {@code findFirst} and {@code stream} do; the blocking {@code list} instead converts the sole non-{@code _id}
     * field.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<String> fields = Arrays.asList("name", "department", "salary");
     * Bson sort = Sorts.orderBy(Sorts.ascending("department"), Sorts.descending("salary"));
     * Flux<Employee> topEarners = executor.list(fields, filter, sort, 0, 5, Employee.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param <T> the type to convert documents to
     * @param selectPropNames the collection of field names to include in the projection (null/empty selects all fields); a null name
     *        in it is not rejected when this method is called: when {@code count} is positive, the driver signals an
     *        {@link IllegalArgumentException} on subscription, when it encodes the projection (a {@code count} of 0 sends no projection)
     * @param filter the query filter to match documents against (must not be null)
     * @param sort the sort criteria to determine document order (null for natural order)
     * @param offset the number of documents to skip before returning results
     * @param count the maximum number of documents to return
     * @param rowType an entity class with getter/setter methods, Map.class, or basic single value type
     * @return a Flux that emits matching documents with all specified constraints, converted to type T
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code offset} is negative, or if {@code count} is negative, or if
     *         {@code rowType} is null
     */
    @SuppressWarnings("unchecked")
    public <T> Flux<T> list(final Collection<String> selectPropNames, final Bson filter, final Bson sort, final int offset, final int count,
            final Class<T> rowType) throws IllegalArgumentException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNegative(offset, cs.offset);
        N.checkArgNotNegative(count, cs.count);
        N.checkArgNotNull(rowType, cs.rowType);

        // Same short-circuit as the sync executor (MongoDBBase.toList / sync stream): when the caller asks
        // for Document/Map/Object, return the raw documents untouched instead of rebuilding them through
        // readRow (which rejects a multi-field document for Object.class and would silently extract a
        // single field from a single-field one).
        if (rowType.isAssignableFrom(Document.class)) {
            return (Flux<T>) query(selectPropNames, filter, sort, offset, count);
        }

        return query(selectPropNames, filter, sort, offset, count).mapNotNull(toEntity(rowType, selectPropNames));
    }

    /**
     * Lists documents with Bson projection, filter, sort, and type conversion.
     *
     * <p>Uses a Bson projection object for complex field specifications,
     * combined with filtering and sorting. All results are converted to the target type. For a single-value
     * {@code rowType}, each document's sole non-{@code _id} field is converted; a document that has only its
     * {@code _id} (for example because it lacks the projected field) has its {@code _id} converted instead. An
     * object-array or {@link Collection} {@code rowType} receives each document's field values positionally, {@code _id}
     * included (unlike the blocking {@code list}, which converts the sole non-{@code _id} field), as described by
     * {@link #list(Collection, Bson, Bson, int, int, Class)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson projection = Projections.fields(Projections.include("name", "age"), Projections.excludeId());
     * Flux<User> users = executor.list(projection, filter, sort, User.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param <T> the type to convert documents to
     * @param projection the Bson projection specification for fields to include/exclude (null for all fields)
     * @param filter the query filter to match documents against (must not be null)
     * @param sort the sort criteria to determine document order (null for natural order)
     * @param rowType the Class representing the target type for conversion
     * @return a Flux that emits all matching sorted documents with projection, converted to type T
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     */
    public <T> Flux<T> list(final Bson projection, final Bson filter, final Bson sort, final Class<T> rowType) throws IllegalArgumentException {
        return list(projection, filter, sort, 0, Integer.MAX_VALUE, rowType);
    }

    /**
     * Lists documents with Bson projection, filter, sort, pagination, and type conversion.
     *
     * <p>Provides maximum flexibility with Bson projection, filtering, sorting, and pagination.
     * This method is ideal for complex queries requiring fine-grained control over all aspects
     * of the query execution. For a single-value {@code rowType}, each document's sole non-{@code _id}
     * field is converted; a document that has only its {@code _id} (for example because it lacks the
     * projected field) has its {@code _id} converted instead. An object-array or {@link Collection} {@code rowType}
     * receives each document's field values positionally, as described by {@link #list(Collection, Bson, Bson, int, int, Class)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson projection = Projections.include("name", "status", "priority");
     * Bson sort = Sorts.descending("priority");
     * Flux<Task> urgentTasks = executor.list(projection, filter, sort, 0, 10, Task.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param <T> the type to convert documents to
     * @param projection the Bson projection specification for fields to include/exclude (null for all fields)
     * @param filter the query filter to match documents against (must not be null)
     * @param sort the sort criteria to determine document order (null for natural order)
     * @param offset the number of documents to skip before returning results
     * @param count the maximum number of documents to return
     * @param rowType an entity class with getter/setter methods, Map.class, or basic single value type
     * @return a Flux that emits matching documents with all specified constraints, converted to type T
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code offset} is negative, or if {@code count} is negative, or if
     *         {@code rowType} is null
     */
    @SuppressWarnings("unchecked")
    public <T> Flux<T> list(final Bson projection, final Bson filter, final Bson sort, final int offset, final int count, final Class<T> rowType)
            throws IllegalArgumentException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNegative(offset, cs.offset);
        N.checkArgNotNegative(count, cs.count);
        N.checkArgNotNull(rowType, cs.rowType);

        // Same short-circuit as the sync executor: raw documents for Document/Map/Object targets.
        if (rowType.isAssignableFrom(Document.class)) {
            return (Flux<T>) executeQuery(projection, filter, sort, offset, count);
        }

        return executeQuery(projection, filter, sort, offset, count).mapNotNull(toEntity(rowType));
    }

    /**
     * Returns a {@code Mono} that, on subscription, queries for the given property of the first
     * matching document as a {@code Boolean} value.
     *
     * <p>Only the named property of the first matched document is read; any remaining documents or
     * fields are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> the returned {@code Mono} completes <i>empty</i> when no
     * document matches the filter, or when a matching document's named field is absent or BSON null.
     * Otherwise it emits the converted {@code Boolean} value and then completes. Because this overload
     * is driven by the wrapper type {@code Boolean.class}, missing/null fields surface as Mono
     * completion (not as the primitive default {@code false}) — there is no separate signal to
     * distinguish "no document matched" from "document matched but value is null".</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Typical: field present -> emits its Boolean value.
     * Mono<Boolean> isActive = executor.queryForBoolean("isActive", Filters.eq("userId", "123")); // cold Mono
     * isActive.subscribe(active -> System.out.println("Active: " + active));                      // prints e.g. "Active: true"
     *
     * // Typical: combine with a default to turn "absent" into a concrete value.
     * Boolean active = executor.queryForBoolean("isActive", Filters.eq("userId", "123"))
     *                          .defaultIfEmpty(false)
     *                          .block();                          // false when no doc / no field
     *
     * // Edge: no document matches the filter -> Mono completes EMPTY (onComplete, no onNext).
     * executor.queryForBoolean("isActive", Filters.eq("userId", "missing")).subscribe(
     *     v -> handleValue(v),                     // never called: no value emitted
     *     err -> handleError(err),                 // never called: no error
     *     () -> System.out.println("no value"));   // prints "no value"
     *
     * // Edge: matching document but the "isActive" field is absent/null -> also completes EMPTY
     * // (the Boolean.class wrapper means there is NO bogus 'false' default).
     *
     * // Negative: an empty propName throws IllegalArgumentException synchronously (at call time,
     * // before any Mono is returned), because propName is validated eagerly.
     * executor.queryForBoolean("", Filters.eq("userId", "123")); // throws IllegalArgumentException
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher, for example an {@link IllegalArgumentException} when the stored
     * value cannot be converted to {@code Boolean} (such as an int64, double or {@code Decimal128} value, an int32 other than
     * {@code 1}/{@code 0}/{@code -1}, or text such as {@code "yes"} once its surrounding whitespace is ignored; empty or
     * whitespace-only text emits {@code false} rather than failing; see {@link com.landawn.abacus.da.mongodb.MongoDBBase}).</p>
     *
     * @param propName the name of the property to retrieve
     * @param filter the query filter to match documents against (must not be null)
     * @return a {@code Mono} that emits the {@code Boolean} field value on subscription, or completes
     *         empty when no document matches or the field is missing/null
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null
     * @see #queryForSingleValue(String, Bson, Class)
     * @see com.landawn.abacus.da.mongodb.MongoCollectionExecutor#queryForBoolean(String, Bson)
     */
    @Beta
    public Mono<Boolean> queryForBoolean(final String propName, final Bson filter) throws IllegalArgumentException {
        return queryForSingleValue(propName, filter, Boolean.class);
    }

    /**
     * Returns a {@code Mono} that, on subscription, queries for the given property of the first
     * matching document as a {@code Character} value.
     *
     * <p>Only the named property of the first matched document is read; any remaining documents or
     * fields are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> the returned {@code Mono} completes <i>empty</i> when no
     * document matches the filter, or when a matching document's named field is absent or BSON null.
     * Otherwise it emits the converted {@code Character} value and then completes. Because this
     * overload is driven by the wrapper type {@code Character.class}, missing/null fields surface as
     * Mono completion (not as the primitive default {@code '\0'}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Typical: field present -> emits the Character value.
     * Mono<Character> grade = executor.queryForChar("grade", Filters.eq("studentId", "456")); // cold Mono
     * grade.subscribe(g -> System.out.println("Grade: " + g));                                // prints e.g. "Grade: A"
     *
     * // Typical: supply a fallback for the absent case.
     * char g = executor.queryForChar("grade", Filters.eq("studentId", "456"))
     *                  .defaultIfEmpty('?').block();             // '?' when no doc / no field
     *
     * // Edge: no match or missing/null field -> Mono completes EMPTY (no onNext).
     * executor.queryForChar("grade", Filters.eq("studentId", "nope"))
     *         .subscribe(g2 -> {}, e -> {}, () -> System.out.println("absent")); // prints "absent"
     *
     * // Negative: a null propName throws IllegalArgumentException synchronously (at call time,
     * // before any Mono is returned), because propName is validated eagerly.
     * executor.queryForChar(null, Filters.eq("studentId", "456")); // throws IllegalArgumentException
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param propName the name of the property to retrieve
     * @param filter the query filter to match documents against (must not be null)
     * @return a {@code Mono} that emits the {@code Character} field value on subscription, or
     *         completes empty when no document matches or the field is missing/null
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null
     * @see #queryForSingleValue(String, Bson, Class)
     * @see com.landawn.abacus.da.mongodb.MongoCollectionExecutor#queryForChar(String, Bson)
     */
    @Beta
    public Mono<Character> queryForChar(final String propName, final Bson filter) throws IllegalArgumentException {
        return queryForSingleValue(propName, filter, Character.class);
    }

    /**
     * Returns a {@code Mono} that, on subscription, queries for the given property of the first
     * matching document as a {@code Byte} value.
     *
     * <p>Only the named property of the first matched document is read; any remaining documents or
     * fields are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> the returned {@code Mono} completes <i>empty</i> when no
     * document matches the filter, or when a matching document's named field is absent or BSON null.
     * Otherwise it emits the converted {@code Byte} value and then completes. Because this overload
     * is driven by the wrapper type {@code Byte.class}, missing/null fields surface as Mono
     * completion (not as the primitive default {@code 0}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Typical: field present -> emits the Byte value.
     * Mono<Byte> statusCode = executor.queryForByte("statusCode", Filters.eq("recordId", id)); // cold Mono
     * statusCode.subscribe(code -> process(code));                                             // process receives e.g. (byte) 5
     *
     * // Typical: default for the absent case (note: no bogus 0 from the wrapper type).
     * byte code = executor.queryForByte("statusCode", Filters.eq("recordId", id))
     *                     .defaultIfEmpty((byte) -1).block();    // -1 when no doc / no field
     *
     * // Edge: no match or missing/null field -> Mono completes EMPTY.
     * executor.queryForByte("statusCode", Filters.eq("recordId", "x"))
     *         .subscribe(b -> {}, e -> {}, () -> System.out.println("absent")); // prints "absent"
     *
     * // Negative: an empty propName throws IllegalArgumentException synchronously (at call time,
     * // before any Mono is returned), because propName is validated eagerly.
     * executor.queryForByte("", Filters.eq("recordId", id)); // throws IllegalArgumentException
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * <p>Numeric conversion that exceeds the requested target range fails with {@link ArithmeticException};
     * this failure is signalled by the publisher after subscription.</p>
     *
     * @param propName the name of the property to retrieve
     * @param filter the query filter to match documents against (must not be null)
     * @return a {@code Mono} that emits the {@code Byte} field value on subscription, or completes
     *         empty when no document matches or the field is missing/null
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null
     * @see #queryForSingleValue(String, Bson, Class)
     * @see com.landawn.abacus.da.mongodb.MongoCollectionExecutor#queryForByte(String, Bson)
     */
    @Beta
    public Mono<Byte> queryForByte(final String propName, final Bson filter) throws IllegalArgumentException {
        return queryForSingleValue(propName, filter, Byte.class);
    }

    /**
     * Returns a {@code Mono} that, on subscription, queries for the given property of the first
     * matching document as a {@code Short} value.
     *
     * <p>Only the named property of the first matched document is read; any remaining documents or
     * fields are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> the returned {@code Mono} completes <i>empty</i> when no
     * document matches the filter, or when a matching document's named field is absent or BSON null.
     * Otherwise it emits the converted {@code Short} value and then completes. Because this overload
     * is driven by the wrapper type {@code Short.class}, missing/null fields surface as Mono
     * completion (not as the primitive default {@code 0}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Typical: field present -> emits the Short value.
     * Mono<Short> quantity = executor.queryForShort("quantity", Filters.eq("productId", id)); // cold Mono
     * quantity.subscribe(q -> System.out.println("Qty: " + q));                               // prints e.g. "Qty: 100"
     *
     * // Typical: default for the absent case.
     * short q = executor.queryForShort("quantity", Filters.eq("productId", id))
     *                   .defaultIfEmpty((short) 0).block();      // 0 only because YOU chose it
     *
     * // Edge: no match or missing/null field -> Mono completes EMPTY.
     * executor.queryForShort("quantity", Filters.eq("productId", "x"))
     *         .subscribe(v -> {}, e -> {}, () -> System.out.println("absent")); // prints "absent"
     *
     * // Negative: a null propName throws IllegalArgumentException synchronously (at call time,
     * // before any Mono is returned), because propName is validated eagerly.
     * executor.queryForShort(null, Filters.eq("productId", id)); // throws IllegalArgumentException
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * <p>Numeric conversion that exceeds the requested target range fails with {@link ArithmeticException};
     * this failure is signalled by the publisher after subscription.</p>
     *
     * @param propName the name of the property to retrieve
     * @param filter the query filter to match documents against (must not be null)
     * @return a {@code Mono} that emits the {@code Short} field value on subscription, or completes
     *         empty when no document matches or the field is missing/null
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null
     * @see #queryForSingleValue(String, Bson, Class)
     * @see com.landawn.abacus.da.mongodb.MongoCollectionExecutor#queryForShort(String, Bson)
     */
    @Beta
    public Mono<Short> queryForShort(final String propName, final Bson filter) throws IllegalArgumentException {
        return queryForSingleValue(propName, filter, Short.class);
    }

    /**
     * Returns a {@code Mono} that, on subscription, queries for the given property of the first
     * matching document as an {@code Integer} value.
     *
     * <p>Only the named property of the first matched document is read; any remaining documents or
     * fields are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> the returned {@code Mono} completes <i>empty</i> when no
     * document matches the filter, or when a matching document's named field is absent or BSON null.
     * Otherwise it emits the converted {@code Integer} value and then completes. Because this
     * overload is driven by the wrapper type {@code Integer.class}, missing/null fields surface as
     * Mono completion (not as the primitive default {@code 0}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Typical: field present -> emits the Integer value.
     * Mono<Integer> age = executor.queryForInt("age", Filters.eq("userId", "user123")); // cold Mono
     * age.subscribe(a -> System.out.println("Age: " + a));                              // prints e.g. "Age: 25"
     *
     * // Typical: default for the absent case.
     * int age2 = executor.queryForInt("age", Filters.eq("userId", "user123"))
     *                    .defaultIfEmpty(-1).block();            // -1 when no doc / no field
     *
     * // Edge: no match or missing/null field -> Mono completes EMPTY (no fabricated 0).
     * executor.queryForInt("age", Filters.eq("userId", "missing"))
     *         .subscribe(v -> {}, e -> {}, () -> System.out.println("absent")); // prints "absent"
     *
     * // Negative: an empty propName throws IllegalArgumentException synchronously (at call time,
     * // before any Mono is returned), because propName is validated eagerly.
     * executor.queryForInt("", Filters.eq("userId", "user123")); // throws IllegalArgumentException
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * <p>Numeric conversion that exceeds the requested target range fails with {@link ArithmeticException};
     * this failure is signalled by the publisher after subscription.</p>
     *
     * @param propName the name of the property to retrieve
     * @param filter the query filter to match documents against (must not be null)
     * @return a {@code Mono} that emits the {@code Integer} field value on subscription, or completes
     *         empty when no document matches or the field is missing/null
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null
     * @see #queryForSingleValue(String, Bson, Class)
     * @see com.landawn.abacus.da.mongodb.MongoCollectionExecutor#queryForInt(String, Bson)
     */
    @Beta
    public Mono<Integer> queryForInt(final String propName, final Bson filter) throws IllegalArgumentException {
        return queryForSingleValue(propName, filter, Integer.class);
    }

    /**
     * Returns a {@code Mono} that, on subscription, queries for the given property of the first
     * matching document as a {@code Long} value.
     *
     * <p>Only the named property of the first matched document is read; any remaining documents or
     * fields are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> the returned {@code Mono} completes <i>empty</i> when no
     * document matches the filter, or when a matching document's named field is absent or BSON null.
     * Otherwise it emits the converted {@code Long} value and then completes. Because this overload
     * is driven by the wrapper type {@code Long.class}, missing/null fields surface as Mono
     * completion (not as the primitive default {@code 0L}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Typical: field present -> emits the Long value.
     * Mono<Long> timestamp = executor.queryForLong("timestamp", Filters.eq("eventId", "evt123")); // cold Mono
     * timestamp.subscribe(t -> System.out.println("Timestamp: " + t));                            // prints e.g. "Timestamp: 1234567890"
     *
     * // Typical: default for the absent case.
     * long ts = executor.queryForLong("timestamp", Filters.eq("eventId", "evt123"))
     *                   .defaultIfEmpty(0L).block();             // 0L only because YOU chose it
     *
     * // Edge: no match or missing/null field -> Mono completes EMPTY (no fabricated 0L).
     * executor.queryForLong("timestamp", Filters.eq("eventId", "nope"))
     *         .subscribe(v -> {}, e -> {}, () -> System.out.println("absent")); // prints "absent"
     *
     * // Negative: a null propName throws IllegalArgumentException synchronously (at call time,
     * // before any Mono is returned), because propName is validated eagerly.
     * executor.queryForLong(null, Filters.eq("eventId", "evt123")); // throws IllegalArgumentException
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * <p>Numeric conversion that exceeds the requested target range fails with {@link ArithmeticException};
     * this failure is signalled by the publisher after subscription.</p>
     *
     * @param propName the name of the property to retrieve
     * @param filter the query filter to match documents against (must not be null)
     * @return a {@code Mono} that emits the {@code Long} field value on subscription, or completes
     *         empty when no document matches or the field is missing/null
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null
     * @see #queryForSingleValue(String, Bson, Class)
     * @see com.landawn.abacus.da.mongodb.MongoCollectionExecutor#queryForLong(String, Bson)
     */
    @Beta
    public Mono<Long> queryForLong(final String propName, final Bson filter) throws IllegalArgumentException {
        return queryForSingleValue(propName, filter, Long.class);
    }

    /**
     * Returns a {@code Mono} that, on subscription, queries for the given property of the first
     * matching document as a {@code Float} value.
     *
     * <p>Only the named property of the first matched document is read; any remaining documents or
     * fields are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> the returned {@code Mono} completes <i>empty</i> when no
     * document matches the filter, or when a matching document's named field is absent or BSON null.
     * Otherwise it emits the converted {@code Float} value and then completes. Because this overload
     * is driven by the wrapper type {@code Float.class}, missing/null fields surface as Mono
     * completion (not as the primitive default {@code 0.0f}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Typical: field present -> emits the Float value.
     * Mono<Float> rating = executor.queryForFloat("rating", Filters.eq("productId", id)); // cold Mono
     * rating.subscribe(r -> System.out.println("Rating: " + r));                          // prints e.g. "Rating: 98.5"
     *
     * // Typical: default for the absent case.
     * float r = executor.queryForFloat("rating", Filters.eq("productId", id))
     *                   .defaultIfEmpty(0.0f).block();           // 0.0f only because YOU chose it
     *
     * // Edge: no match or missing/null field -> Mono completes EMPTY (no fabricated 0.0f).
     * executor.queryForFloat("rating", Filters.eq("productId", "x"))
     *         .subscribe(v -> {}, e -> {}, () -> System.out.println("absent")); // prints "absent"
     *
     * // Negative: an empty propName throws IllegalArgumentException synchronously (at call time,
     * // before any Mono is returned), because propName is validated eagerly.
     * executor.queryForFloat("", Filters.eq("productId", id)); // throws IllegalArgumentException
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param propName the name of the property to retrieve
     * @param filter the query filter to match documents against (must not be null)
     * @return a {@code Mono} that emits the {@code Float} field value on subscription, or completes
     *         empty when no document matches or the field is missing/null
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null
     * @see #queryForDouble(String, Bson)
     * @see #queryForSingleValue(String, Bson, Class)
     * @see com.landawn.abacus.da.mongodb.MongoCollectionExecutor#queryForFloat(String, Bson)
     */
    @Beta
    public Mono<Float> queryForFloat(final String propName, final Bson filter) throws IllegalArgumentException {
        return queryForSingleValue(propName, filter, Float.class);
    }

    /**
     * Returns a {@code Mono} that, on subscription, queries for the given property of the first
     * matching document as a {@code Double} value.
     *
     * <p>Only the named property of the first matched document is read; any remaining documents or
     * fields are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> the returned {@code Mono} completes <i>empty</i> when no
     * document matches the filter, or when a matching document's named field is absent or BSON null.
     * Otherwise it emits the converted {@code Double} value and then completes. Because this overload
     * is driven by the wrapper type {@code Double.class}, missing/null fields surface as Mono
     * completion (not as the primitive default {@code 0.0d}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Typical: field present -> emits the Double value.
     * Mono<Double> price = executor.queryForDouble("price", Filters.eq("itemId", id)); // cold Mono
     * price.subscribe(p -> System.out.println("Price: $" + p));                        // prints e.g. "Price: $19.99"
     *
     * // Typical: default for the absent case.
     * double p = executor.queryForDouble("price", Filters.eq("itemId", id))
     *                    .defaultIfEmpty(0.0d).block();          // 0.0d only because YOU chose it
     *
     * // Edge: no match or missing/null field -> Mono completes EMPTY (no fabricated 0.0d).
     * executor.queryForDouble("price", Filters.eq("itemId", "x"))
     *         .subscribe(v -> {}, e -> {}, () -> System.out.println("absent")); // prints "absent"
     *
     * // Negative: a null propName throws IllegalArgumentException synchronously (at call time,
     * // before any Mono is returned), because propName is validated eagerly.
     * executor.queryForDouble(null, Filters.eq("itemId", id)); // throws IllegalArgumentException
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param propName the name of the property to retrieve
     * @param filter the query filter to match documents against (must not be null)
     * @return a {@code Mono} that emits the {@code Double} field value on subscription, or completes
     *         empty when no document matches or the field is missing/null
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null
     * @see #queryForFloat(String, Bson)
     * @see #queryForSingleValue(String, Bson, Class)
     * @see com.landawn.abacus.da.mongodb.MongoCollectionExecutor#queryForDouble(String, Bson)
     */
    @Beta
    public Mono<Double> queryForDouble(final String propName, final Bson filter) throws IllegalArgumentException {
        return queryForSingleValue(propName, filter, Double.class);
    }

    /**
     * Returns a {@code Mono} that, on subscription, queries for the given property of the first
     * matching document as a {@code String} value.
     *
     * <p>Only the named property of the first matched document is read; any remaining documents or
     * fields are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> the returned {@code Mono} completes <i>empty</i> when no
     * document matches the filter, or when a matching document's named field is absent or BSON null.
     * Otherwise it emits the converted {@code String} value and then completes. Subscribers that need
     * to distinguish "no document matched" from "document matched but value is null" should use the
     * blocking sync API or supply a default via {@code defaultIfEmpty(...)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Typical: field present -> emits the String value.
     * Mono<String> username = executor.queryForString("username", Filters.eq("userId", "u123")); // cold Mono
     * username.subscribe(n -> System.out.println("Username: " + n));                             // prints e.g. "Username: John Doe"
     *
     * // Typical: default for the absent case.
     * String name = executor.queryForString("username", Filters.eq("userId", "u123"))
     *                       .defaultIfEmpty("(unknown)").block(); // "(unknown)" when no doc / no field
     *
     * // Edge: no match or missing/null field -> Mono completes EMPTY (no onNext).
     * executor.queryForString("username", Filters.eq("userId", "missing"))
     *         .subscribe(v -> {}, e -> {}, () -> System.out.println("absent")); // prints "absent"
     *
     * // Negative: an empty propName throws IllegalArgumentException synchronously (at call time,
     * // before any Mono is returned), because propName is validated eagerly.
     * executor.queryForString("", Filters.eq("userId", "u123")); // throws IllegalArgumentException
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param propName the name of the property to retrieve
     * @param filter the query filter to match documents against (must not be null)
     * @return a {@code Mono} that emits the {@code String} field value on subscription, or completes
     *         empty when no document matches or the field is missing/null
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null
     * @see #queryForSingleValue(String, Bson, Class)
     * @see com.landawn.abacus.da.mongodb.MongoCollectionExecutor#queryForString(String, Bson)
     */
    @Beta
    public Mono<String> queryForString(final String propName, final Bson filter) throws IllegalArgumentException {
        return queryForSingleValue(propName, filter, String.class);
    }

    /**
     * Returns a {@code Mono} that, on subscription, queries for the given property of the first
     * matching document as a {@link Date} value.
     *
     * <p>Only the named property of the first matched document is read; any remaining documents or
     * fields are ignored. Commonly used for timestamp fields such as {@code createdAt},
     * {@code updatedAt}, or {@code lastLogin}.</p>
     *
     * <p><b>Empty vs. present semantics:</b> the returned {@code Mono} completes <i>empty</i> when no
     * document matches the filter, or when a matching document's named field is absent or BSON null.
     * Otherwise it emits the converted {@code Date} value and then completes.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Typical: field present -> emits the Date value.
     * Mono<Date> createdAt = executor.queryForDate("createdAt", Filters.eq("recordId", id)); // cold Mono
     * createdAt.subscribe(d -> System.out.println("Created: " + d));                         // prints the stored java.util.Date
     *
     * // Typical: default for the absent case.
     * Date d = executor.queryForDate("createdAt", Filters.eq("recordId", id))
     *                  .defaultIfEmpty(new Date(0L)).block();    // epoch when no doc / no field
     *
     * // Edge: no match or missing/null field -> Mono completes EMPTY (no onNext).
     * executor.queryForDate("createdAt", Filters.eq("recordId", "x"))
     *         .subscribe(v -> {}, e -> {}, () -> System.out.println("absent")); // prints "absent"
     *
     * // Negative: a null propName throws IllegalArgumentException synchronously (at call time,
     * // before any Mono is returned), because propName is validated eagerly.
     * executor.queryForDate(null, Filters.eq("recordId", id)); // throws IllegalArgumentException
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param propName the name of the property to retrieve
     * @param filter the query filter to match documents against (must not be null)
     * @return a {@code Mono} that emits the {@code Date} field value on subscription, or completes
     *         empty when no document matches or the field is missing/null
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null
     * @see #queryForDate(String, Bson, Class)
     * @see #queryForSingleValue(String, Bson, Class)
     * @see com.landawn.abacus.da.mongodb.MongoCollectionExecutor#queryForDate(String, Bson)
     */
    @Beta
    public Mono<Date> queryForDate(final String propName, final Bson filter) throws IllegalArgumentException {
        return queryForSingleValue(propName, filter, Date.class);
    }

    /**
     * Returns a {@code Mono} that, on subscription, queries for the given property of the first
     * matching document as a specific {@link Date} subclass value (e.g. {@link java.sql.Timestamp}).
     *
     * <p>Only the named property of the first matched document is read; any remaining documents or
     * fields are ignored. The value is converted to the requested {@code Date} subclass.</p>
     *
     * <p><b>Empty vs. present semantics:</b> the returned {@code Mono} completes <i>empty</i> when no
     * document matches the filter, or when a matching document's named field is absent or BSON null.
     * Otherwise it emits the converted typed value and then completes.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Typical: field present -> emits the value as the requested Date subclass.
     * Mono<Timestamp> lastModified = executor.queryForDate(
     *     "lastModified", Filters.eq("docId", id), Timestamp.class); // cold Mono
     * lastModified.subscribe(ts -> log(ts));                         // log receives a java.sql.Timestamp
     *
     * // Typical: default for the absent case.
     * Timestamp ts = executor.queryForDate("lastModified", Filters.eq("docId", id), Timestamp.class)
     *                        .defaultIfEmpty(new Timestamp(0L)).block(); // epoch when absent
     *
     * // Edge: no match or missing/null field -> Mono completes EMPTY (no onNext).
     * executor.queryForDate("lastModified", Filters.eq("docId", "x"), Timestamp.class)
     *         .subscribe(v -> {}, e -> {}, () -> System.out.println("absent")); // prints "absent"
     *
     * // Negative: null valueType -> IllegalArgumentException is thrown synchronously at the call site
     * // (before any Mono is returned), because valueType is validated eagerly.
     * executor.queryForDate("lastModified", Filters.eq("docId", id), (Class<Timestamp>) null); // throws IllegalArgumentException
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param <T> the specific Date subtype to return
     * @param propName the name of the property to retrieve
     * @param filter the query filter to match documents against (must not be null)
     * @param valueType the specific Date subclass to convert to
     * @return a {@code Mono} that emits the typed {@code Date} value on subscription, or completes
     *         empty when no document matches or the field is missing/null
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null, or if {@code valueType} is null
     * @see #queryForDate(String, Bson)
     * @see #queryForSingleValue(String, Bson, Class)
     * @see com.landawn.abacus.da.mongodb.MongoCollectionExecutor#queryForDate(String, Bson, Class)
     */
    public <T extends Date> Mono<T> queryForDate(final String propName, final Bson filter, final Class<T> valueType) throws IllegalArgumentException {
        return queryForSingleValue(propName, filter, valueType);
    }

    /**
     * Returns a {@code Mono} that, on subscription, queries for the given property of the first
     * matching document, converted to the specified type.
     *
     * <p>Only the named property of the first matched document is read; any remaining documents or
     * fields are ignored. The value is converted to {@code valueType} via
     * binary-aware scalar conversion: binary payloads can be read as byte arrays or readable {@link java.nio.ByteBuffer} values;
     * a BSON date requested as {@link java.time.LocalDate}, {@link java.time.LocalDateTime}, {@link java.time.LocalTime},
     * {@link java.time.ZonedDateTime}, {@link java.time.OffsetDateTime}, {@link java.time.OffsetTime}, {@link java.util.Calendar}
     * or {@link javax.xml.datatype.XMLGregorianCalendar} is read in UTC, and so is a number requested as one of them other than
     * {@code OffsetTime} (the instant of its epoch milliseconds), while text is read by the library's text conversion (see
     * {@linkplain com.landawn.abacus.da.mongodb.MongoDBBase##date-time Date-Time Conversion});
     * text enclosed in {@code [...]} requested as an array type whose elements accept text (such as {@code String[]} or
     * {@code Object[]}) is parsed as the JSON array text earlier versions stored for an array ({@code "[a, b]"} becomes
     * {@code {"a", "b"}} and {@code "[]"} an empty array; text that does not parse becomes the single element);
     * an embedded document requested as a bean class is read as the embedded document of a bean property is read (the
     * elements of a {@code List<Long>} property become {@code Long}s, a {@code LocalDate} property is read in UTC, a
     * {@code String} or {@code ObjectId} id property takes the document's own {@code id} field, if any, over its {@code _id}),
     * and an array of embedded documents requested as a bean array likewise element by element; other values use
     * {@link com.landawn.abacus.util.N#convert(Object, Class)}.
     * This is the underlying method delegated to by the
     * primitive-wrapper convenience overloads ({@link #queryForBoolean}, {@link #queryForInt}, etc.).
     * A dotted {@code propName} such as {@code "address.city"} reads the nested value; a dotted path that traverses a
     * non-null value that is not a {@link Document} (such as an array) fails with a {@link ClassCastException} signalled
     * through the publisher.</p>
     *
     * <p><b>Empty vs. present semantics:</b> the returned {@code Mono} completes <i>empty</i> when no
     * document matches the filter, or when a matching document's named field is absent or BSON null (or
     * holds a value that converts to {@code null}, such as empty text requested as a number or date).
     * Otherwise it emits the converted value and then completes. Subscribers cannot distinguish "no
     * document matched" from "document matched but value is null" purely from the reactive signal —
     * use the blocking sync API ({@link com.landawn.abacus.da.mongodb.MongoCollectionExecutor}) when
     * that distinction is required. Exception: for a <i>primitive</i> {@code valueType} (for example
     * {@code int.class}), a matched document whose field is absent or BSON null is converted to the
     * primitive default (for example {@code 0}), which is emitted instead of completing empty; use the
     * wrapper type (for example {@code Integer.class}) to get the empty-{@code Mono} behavior. Likewise a holder
     * {@code valueType} whose default value is not {@code null} (such as {@code Optional.class}, {@code OptionalInt.class},
     * {@code Nullable.class} or {@code Holder.class}) emits its empty holder, such as {@code Optional.empty()}, for such a
     * matched document.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Typical: field present -> emits the value converted to the requested type.
     * Mono<BigDecimal> balance = executor.queryForSingleValue(
     *     "balance", Filters.eq("accountId", id), BigDecimal.class); // cold Mono
     * balance.subscribe(b -> processBalance(b));                     // processBalance receives a BigDecimal
     *
     * // Typical: a primitive-wrapper type behaves exactly like the queryForInt convenience overload.
     * Integer v = executor.queryForSingleValue("value", Filters.eq("id", 1), Integer.class)
     *                     .block();                              // e.g. 42, or null if absent
     *
     * // Edge: no match, or matched document whose "balance" field is absent/null
     * // -> Mono completes EMPTY (no onNext); there is no separate "matched but null" signal.
     * executor.queryForSingleValue("balance", Filters.eq("accountId", "x"), BigDecimal.class)
     *         .subscribe(b -> {}, e -> {}, () -> System.out.println("absent")); // prints "absent"
     *
     * // Negative: an empty propName or a null valueType throws IllegalArgumentException synchronously
     * // (at call time, before any Mono is returned), because both are validated eagerly.
     * executor.queryForSingleValue("", Filters.eq("accountId", id), BigDecimal.class); // throws IllegalArgumentException
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher, for example an {@link IllegalArgumentException} when the
     * selected value cannot be converted to {@code valueType}, or the failure of constructing or populating a result bean.</p>
     *
     * <p>Numeric conversion that exceeds the requested target range fails with {@link ArithmeticException};
     * this failure is signalled by the publisher after subscription.</p>
     *
     * @param <V> the type of value to retrieve
     * @param propName the name of the property to retrieve
     * @param filter the query filter to match documents against (must not be null)
     * @param valueType the Class representing the target type for conversion
     * @return a {@code Mono} that emits the converted field value on subscription, or completes empty
     *         when no document matches or the field is missing/null (for a primitive {@code valueType}, a
     *         missing/null field on a matched document emits the primitive default instead, and a holder {@code valueType}
     *         such as {@code Optional.class} emits its empty holder)
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null, or if {@code valueType} is null
     * @see com.landawn.abacus.da.mongodb.MongoCollectionExecutor#queryForSingleValue(String, Bson, Class)
     */
    public <V> Mono<V> queryForSingleValue(final String propName, final Bson filter, final Class<V> valueType) throws IllegalArgumentException {
        N.checkArgNotEmpty(propName, cs.propName);
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(valueType, cs.valueType);

        final List<String> path = propName.indexOf('.') >= 0 ? splitPath(propName) : null;

        return query(Collections.singletonList(propName), filter, null, 0, 1).next()
                .mapNotNull(doc -> N.isEmpty(doc) ? null
                        : MongoDB.convertBsonValue(path == null ? doc.get(propName) : doc.getEmbedded(path, Object.class), valueType));
    }

    // Preserves empty segments (unlike String.split("\\."), which strips trailing empty strings so "." yields []
    // and "address." yields ["address"]), matching MongoDB's empty-field-name path semantics and avoiding regex overhead.
    // Same result as MongoDBBase.splitPath, which is package-private to com.landawn.abacus.da.mongodb and so not reachable here.
    private static List<String> splitPath(final String path) {
        final List<String> segments = new ArrayList<>(4);
        int start = 0;

        for (int dot = path.indexOf('.'); dot >= 0; dot = path.indexOf('.', start)) {
            segments.add(path.substring(start, dot));
            start = dot + 1;
        }

        segments.add(path.substring(start));
        return segments;
    }

    /**
     * Executes a query and returns the results as a {@link Dataset} of {@link Document} rows.
     *
     * <p>Performs a find operation with the specified filter; on subscription, the matching
     * documents are collected into a single {@code Dataset} (which provides tabular data
     * manipulation capabilities) that is emitted once and then the {@code Mono} completes. Even
     * when no documents match, the {@code Mono} emits an empty {@code Dataset} rather than
     * completing empty.</p>
     *
     * <p><b>Note:</b> all matching documents are materialised into memory before the {@code
     * Dataset} is emitted, so this is not suitable for very large result sets — use
     * {@link #list(Bson)} (streaming {@code Flux}) instead in that case.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Typical: materialise all matches into a tabular Dataset.
     * Mono<Dataset> dataset = executor.query(Filters.eq("status", "active")); // cold Mono
     * dataset.subscribe(ds -> System.out.println("rows: " + ds.size()));      // e.g. "rows: 50"
     *
     * // Typical: block and inspect.
     * Dataset ds = executor.query(Filters.eq("status", "active")).block();
     *
     * // Edge: no match -> emits an EMPTY Dataset (size 0); the Mono does NOT complete empty.
     * int rows = executor.query(Filters.eq("status", "no-such")).block().size(); // 0
     *
     * // Negative: a null filter is rejected with IllegalArgumentException, thrown synchronously
     * // at the call site (before any Mono is returned).
     * executor.query((Bson) null);                               // throws IllegalArgumentException
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param filter the query filter to match documents against (must not be null)
     * @return a {@code Mono} that, on subscription, emits exactly one {@code Dataset} containing
     *         all matching documents (possibly empty), then completes; its columns are the fields of the returned documents,
     *         so when no document matches it is empty and has no columns
     * @throws IllegalArgumentException if {@code filter} is null
     * @see com.landawn.abacus.da.mongodb.MongoCollectionExecutor#query(Bson)
     */
    public Mono<Dataset> query(final Bson filter) throws IllegalArgumentException {
        return query(filter, Document.class);
    }

    /**
     * Executes a query and returns results as a typed {@link Dataset}.
     *
     * <p>Materialises every matching document into memory, then emits a single {@code Dataset}
     * whose row schema is derived from {@code rowType}. Even when no documents match, an empty
     * {@code Dataset} is emitted (the {@code Mono} does not complete empty).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Mono<Dataset> userDataset = executor.query(filter, User.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param filter the query filter to match documents against (must not be null)
     * @param rowType the non-null Dataset row type: a bean class, a Map or {@link Document} class, or a single-value class (see
     *        {@linkplain MongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types}). Without a projection a stored
     *        document holds its {@code _id} besides its other fields, so here a single-value class reads only documents that hold nothing
     *        but {@code _id} (column {@code _id}); a returned document that holds a field besides {@code _id}, or a value that cannot be
     *        converted to it, makes the publisher signal an {@link IllegalArgumentException} once the documents are fetched: select one
     *        field ({@link #query(Collection, Bson, Class)}) or use a projection that leaves one field ({@link #query(Bson, Bson, Bson, Class)})
     * @return a {@code Mono} that, on subscription, emits exactly one {@code Dataset} (possibly
     *         empty) and then completes; when no document matches the Dataset is empty and has no columns (use
     *         {@link #query(Collection, Bson, Class)} to keep named columns)
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null or is not a supported row type (such as
     *         {@code String}, {@code MutableInt} or {@code Pair})
     */
    public Mono<Dataset> query(final Bson filter, final Class<?> rowType) throws IllegalArgumentException {
        return query(null, filter, rowType);
    }

    /**
     * Executes a paginated query and returns results as a typed Dataset.
     *
     * <p>Performs a paginated query with the specified filter, offset, and count,
     * returning results in a Dataset structure with typed rows.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Mono<Dataset> pageData = executor.query(filter, 20, 10, User.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param filter the query filter to match documents against (must not be null)
     * @param offset the number of documents to skip before returning results
     * @param count the maximum number of documents to return
     * @param rowType the non-null Dataset row type: a bean class, a Map or {@link Document} class, or a single-value class (see
     *        {@linkplain MongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types}). Without a projection a stored
     *        document holds its {@code _id} besides its other fields, so here a single-value class reads only documents that hold nothing
     *        but {@code _id} (column {@code _id}); a returned document that holds a field besides {@code _id}, or a value that cannot be
     *        converted to it, makes the publisher signal an {@link IllegalArgumentException} once the documents are fetched: select one
     *        field ({@link #query(Collection, Bson, int, int, Class)}) or use a projection that leaves one field
     *        ({@link #query(Bson, Bson, Bson, int, int, Class)})
     * @return a Mono that emits a Dataset with typed rows within the specified range; when no document matches the Dataset is
     *         empty and has no columns (use {@link #query(Collection, Bson, int, int, Class)} to keep named columns)
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code offset} is negative, or if {@code count} is negative, or if
     *         {@code rowType} is null or is not a supported row type (such as {@code String}, {@code MutableInt} or {@code Pair})
     */
    public Mono<Dataset> query(final Bson filter, final int offset, final int count, final Class<?> rowType) throws IllegalArgumentException {
        return query(null, filter, offset, count, rowType);
    }

    /**
     * Executes a query with field projection and returns results as a typed Dataset.
     *
     * <p>Performs a query with field projection, returning only specified fields
     * in a Dataset structure with typed rows for efficient data processing. A dotted field name such as
     * {@code "address.city"} becomes a column holding the nested value; a dotted path that traverses a non-null
     * value that is not a {@link Document} (such as an array) fails with a {@link ClassCastException} signalled
     * through the publisher.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<String> fields = Arrays.asList("name", "department");
     * Mono<Dataset> employeeData = executor.query(fields, filter, Employee.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param selectPropNames the collection of field names to include in the projection (null/empty selects all fields); each name is a
     *        Dataset column, so a null or duplicated name makes the publisher signal an {@link IllegalArgumentException} on subscription
     * @param filter the query filter to match documents against (must not be null)
     * @param rowType the non-null Dataset row type: a bean class, a Map or {@link Document} class, or a single-value class (see
     *        {@linkplain MongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types}), which needs exactly one selected
     *        field: the Dataset then has that one column, each cell the field's value converted to {@code rowType} ({@code null} when it
     *        is missing); with null or empty {@code selectPropNames} it is read as by {@link #query(Bson, Class)}. With two or more selected
     *        fields, or a value that cannot be converted to it, the publisher signals an {@link IllegalArgumentException} once a document
     *        is returned
     * @return a Mono that emits a Dataset with projected fields and typed rows
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null or is not a supported row type (such as
     *         {@code String}, {@code MutableInt} or {@code Pair})
     */
    public Mono<Dataset> query(final Collection<String> selectPropNames, final Bson filter, final Class<?> rowType) throws IllegalArgumentException {
        return query(selectPropNames, filter, 0, Integer.MAX_VALUE, rowType);
    }

    /**
     * Executes a paginated query with field projection and returns results as a typed Dataset.
     *
     * <p>Combines field projection with pagination to return a limited set of documents
     * with only specified fields in a Dataset structure. A dotted field name such as {@code "address.city"}
     * becomes a column holding the nested value; a dotted path that traverses a non-null value that is not a
     * {@link Document} (such as an array) fails with a {@link ClassCastException} signalled through the publisher.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<String> fields = Arrays.asList("id", "name", "email");
     * Mono<Dataset> userData = executor.query(fields, filter, 0, 50, User.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param selectPropNames the collection of field names to include in the projection (null/empty selects all fields); each name is a
     *        Dataset column, so a null or duplicated name makes the publisher signal an {@link IllegalArgumentException} on subscription
     * @param filter the query filter to match documents against (must not be null)
     * @param offset the number of documents to skip before returning results
     * @param count the maximum number of documents to return
     * @param rowType the non-null Dataset row type: a bean class, a Map or {@link Document} class, or a single-value class (see
     *        {@linkplain MongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types}), which needs exactly one selected
     *        field: the Dataset then has that one column, each cell the field's value converted to {@code rowType} ({@code null} when it
     *        is missing); with null or empty {@code selectPropNames} it is read as by {@link #query(Bson, Class)}. With two or more selected
     *        fields, or a value that cannot be converted to it, the publisher signals an {@link IllegalArgumentException} once a document
     *        is returned
     * @return a Mono that emits a Dataset with projected fields and typed rows within range
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code offset} is negative, or if {@code count} is negative, or if
     *         {@code rowType} is null or is not a supported row type (such as {@code String}, {@code MutableInt} or {@code Pair})
     */
    public Mono<Dataset> query(final Collection<String> selectPropNames, final Bson filter, final int offset, final int count, final Class<?> rowType)
            throws IllegalArgumentException {
        return query(selectPropNames, filter, null, offset, count, rowType);
    }

    /**
     * Executes a sorted query with field projection and returns results as a typed Dataset.
     *
     * <p>Performs a sorted query with field projection, returning ordered results
     * with only specified fields in a Dataset structure. A dotted field name such as {@code "address.city"}
     * becomes a column holding the nested value; a dotted path that traverses a non-null value that is not a
     * {@link Document} (such as an array) fails with a {@link ClassCastException} signalled through the publisher.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<String> fields = Arrays.asList("name", "score");
     * Bson sort = Sorts.descending("score");
     * Mono<Dataset> leaderboard = executor.query(fields, filter, sort, Player.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param selectPropNames the collection of field names to include in the projection (null/empty selects all fields); each name is a
     *        Dataset column, so a null or duplicated name makes the publisher signal an {@link IllegalArgumentException} on subscription
     * @param filter the query filter to match documents against (must not be null)
     * @param sort the sort criteria to determine document order (null for natural order)
     * @param rowType the non-null Dataset row type: a bean class, a Map or {@link Document} class, or a single-value class (see
     *        {@linkplain MongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types}), which needs exactly one selected
     *        field: the Dataset then has that one column, each cell the field's value converted to {@code rowType} ({@code null} when it
     *        is missing); with null or empty {@code selectPropNames} it is read as by {@link #query(Bson, Class)}. With two or more selected
     *        fields, or a value that cannot be converted to it, the publisher signals an {@link IllegalArgumentException} once a document
     *        is returned
     * @return a Mono that emits a Dataset with projected fields and sorted typed rows
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null or is not a supported row type (such as
     *         {@code String}, {@code MutableInt} or {@code Pair})
     */
    public Mono<Dataset> query(final Collection<String> selectPropNames, final Bson filter, final Bson sort, final Class<?> rowType)
            throws IllegalArgumentException {
        return query(selectPropNames, filter, sort, 0, Integer.MAX_VALUE, rowType);
    }

    /**
     * Executes a fully customized query and returns results as a typed Dataset.
     *
     * <p>Performs a query with complete control over projection, filtering, sorting,
     * and pagination, returning results in a Dataset structure for advanced data processing. A dotted field
     * name such as {@code "address.city"} becomes a column holding the nested value, read from the returned
     * document rather than converted through {@code rowType} (except in the single-field case below); a dotted path that
     * traverses a non-null value that is not a {@link Document} (such as an array) fails with a {@link ClassCastException}
     * signalled through the publisher.</p>
     *
     * <p>Exception: when exactly one field is selected and {@code rowType} is a single-value class accepted as a row type,
     * that is a BSON value class (such as {@link org.bson.types.Binary}, {@link org.bson.types.Code} or {@link org.bson.BsonString})
     * or another class that passes the row-type check through its bean-like accessors but is not read as a bean (such as
     * {@link java.util.GregorianCalendar}, {@code MutableBoolean}, {@code Holder} or {@code Triple}), the Dataset has
     * that one column, and each cell is the selected (possibly dotted) field's value converted to {@code rowType}, or
     * {@code null} when the field is missing or BSON {@code null}. Two or more selected fields cannot be read into such a
     * class: a returned document makes the publisher signal an {@link IllegalArgumentException}. The {@code Bson}-projection
     * overload {@link #query(Bson, Bson, Bson, int, int, Class)} has no selected names: it names the column after the one field
     * the returned documents hold (never a column {@code value}), and signals an {@link IllegalArgumentException} for a document
     * that holds any other field, for example the {@code _id} a projection keeps by default (see
     * {@linkplain MongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<String> fields = Arrays.asList("id", "name", "salary");
     * Bson sort = Sorts.descending("salary");
     * Mono<Dataset> topEarners = executor.query(fields, filter, sort, 0, 10, Employee.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param selectPropNames the collection of field names to include in the projection (null/empty selects all fields); each name is a
     *        Dataset column, so a null or duplicated name makes the publisher signal an {@link IllegalArgumentException} on subscription
     * @param filter the query filter to match documents against (must not be null)
     * @param sort the sort criteria to determine document order (null for natural order)
     * @param offset the number of documents to skip before returning results
     * @param count the maximum number of documents to return
     * @param rowType the non-null Dataset row type: a bean class, a Map or {@link Document} class, or a single-value class (see
     *        {@linkplain MongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types}), which needs exactly one selected
     *        field: the Dataset then has that one column, each cell the field's value converted to {@code rowType} ({@code null} when it
     *        is missing); with null or empty {@code selectPropNames} it is read as by {@link #query(Bson, Class)}. With two or more selected
     *        fields, or a value that cannot be converted to it, the publisher signals an {@link IllegalArgumentException} once a document
     *        is returned
     * @return a Mono that emits a Dataset with all specified constraints applied
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code offset} is negative, or if {@code count} is negative, or if
     *         {@code rowType} is null or is not a supported row type (such as {@code String}, {@code MutableInt} or {@code Pair})
     */
    public Mono<Dataset> query(final Collection<String> selectPropNames, final Bson filter, final Bson sort, final int offset, final int count,
            final Class<?> rowType) throws IllegalArgumentException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNegative(offset, cs.offset);
        N.checkArgNotNegative(count, cs.count);
        MongoDB.checkResultClass(rowType);

        if (N.isEmpty(selectPropNames)) {
            return query(selectPropNames, filter, sort, offset, count).collectList().map(rowList -> MongoDB.extractData(rowList, rowType));
        }

        // Snapshot the names now: the projection is built from them when this method is called, but the Dataset columns are
        // read on every subscription, so a caller that changed its collection in between got columns that no longer matched
        // the projected fields (a changed name came back as an all-null column). Arrays.asList over a fresh String[] avoids
        // ArrayList slack capacity while tolerating null elements (which fail on subscription when Dataset validates columns).
        final List<String> propNames = Arrays.asList(selectPropNames.toArray(new String[0]));

        // Each name is a Dataset column, so a duplicated name always fails; signal it (on subscription, as before) without
        // building or subscribing the find publisher (extractData would reject it too, but only after every row was fetched).
        // WHY a supplier: Mono.error(Throwable) hands one instance, built at assembly, to every subscriber, so an operator that
        // adds a suppressed exception or rewrites the stack trace of one subscriber's error changed every other subscriber's.
        if (N.newHashSet(propNames).size() != propNames.size()) {
            return Mono.error(() -> new IllegalArgumentException("Duplicated column names found in: " + propNames));
        }

        if (!rowType.isAssignableFrom(Document.class) && isSingleValueType(rowType) && propNames.size() == 1 && propNames.get(0) != null) {
            // BSON value classes that have a getter (Binary, Code, Symbol, BsonString, BsonInt32, BsonBinary, BsonDateTime, ...) pass
            // checkResultClass via Beans.isBeanClass (others, e.g. BsonValue itself, BsonNumber, BsonArray, BsonObjectId, BsonNull, BsonTimestamp,
            // BsonMinKey, BsonMaxKey and BsonUndefined, are rejected there), but represent a single scalar value rather than a bean of accessors: extract the named (possibly dotted) field
            // directly so a missing field becomes a null cell instead of converting _id, and a dotted field converts the leaf. So do
            // the other classes that pass checkResultClass that way but have no bean Type (GregorianCalendar, MutableBoolean, Holder,
            // Triple, ...).
            final String propName = propNames.get(0);
            final List<String> path = propName.indexOf('.') >= 0 ? splitPath(propName) : null;

            return query(propNames, filter, sort, offset, count).collectList()
                    .map(rowList -> extractSingleValueColumnData(propNames, propName, path, rowList, rowType));
        }

        if (!hasDottedName(propNames)) {
            return query(propNames, filter, sort, offset, count).collectList().map(rowList -> MongoDB.extractData(propNames, rowList, rowType));
        } else {
            return query(propNames, filter, sort, offset, count).collectList().map(rowList -> extractDataWithDottedColumns(propNames, rowList, rowType));
        }
    }

    private static boolean hasDottedName(final Collection<String> propNames) {
        for (final String propName : propNames) {
            if (propName != null && propName.indexOf('.') >= 0) {
                return true;
            }
        }

        return false;
    }

    private static Dataset extractSingleValueColumnData(final List<String> propNames, final String propName, final List<String> path,
            final List<Document> rowList, final Class<?> rowType) {
        // Built as the one column directly (no per-row one-entry map read back by N.newDataset).
        final List<Object> column = new ArrayList<>(rowList.size());

        for (final Document doc : rowList) {
            if (doc == null) {
                column.add(null);
            } else {
                final Object raw = path == null ? doc.get(propName) : doc.getEmbedded(path, Object.class);
                column.add(raw == null ? null : MongoDB.convertBsonValue(raw, rowType));
            }
        }

        final List<List<Object>> columnList = new ArrayList<>(1);
        columnList.add(column);

        return RowDataset.fromOwnedColumns(new ArrayList<>(propNames), columnList);
    }

    // A dotted name such as "address.city" is a valid projection, but MongoDB returns it nested ({address: {city: ...}})
    // while Dataset columns are read by flat map key or bean property name, so its column came back all null.
    // Resolve dotted columns from the returned documents instead (a path through a non-Document throws ClassCastException,
    // as in list/findFirst/queryForSingleValue).
    private static Dataset extractDataWithDottedColumns(final Collection<String> selectPropNames, final List<Document> rowList, final Class<?> rowType)
            throws IllegalArgumentException, ClassCastException, RuntimeException {
        final Dataset dataset = MongoDB.extractData(selectPropNames, rowList, rowType);

        if (rowList.isEmpty()) {
            return dataset;
        }

        // Overwrite only the dotted columns in place (one Dataset row per document, in order). Rebuilding the result with
        // Dataset.columns(...) copied every column, so the whole result set was held in memory twice.
        final List<String> columnNames = dataset.columnNames();
        final int rowCount = rowList.size();

        for (int columnIndex = 0, columnCount = columnNames.size(); columnIndex < columnCount; columnIndex++) {
            final String columnName = columnNames.get(columnIndex);

            if (columnName.indexOf('.') >= 0) {
                final List<String> path = splitPath(columnName);

                for (int rowIndex = 0; rowIndex < rowCount; rowIndex++) {
                    final Document row = rowList.get(rowIndex);

                    if (row != null) {
                        dataset.set(rowIndex, columnIndex, row.getEmbedded(path, Object.class));
                    }
                }
            }
        }

        return dataset;
    }

    /**
     * Executes a query with Bson projection and returns results as a typed Dataset.
     *
     * <p>Uses a Bson projection object for complex field specifications combined
     * with filtering and sorting, returning results in a Dataset structure.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson projection = Projections.include("name", "status");
     * Mono<Dataset> statusReport = executor.query(projection, filter, sort, Task.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param projection the Bson projection specification for fields to include/exclude (null for all fields)
     * @param filter the query filter to match documents against (must not be null)
     * @param sort the sort criteria to determine document order (null for natural order)
     * @param rowType the non-null Dataset row type: a bean class, a Map or {@link Document} class, or a single-value class (see
     *        {@linkplain MongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types}), which needs a projection that leaves
     *        one field, so it must exclude {@code _id} unless {@code _id} is that field (for example
     *        {@code Projections.fields(Projections.include("v"), Projections.excludeId())} gives the column {@code v}); a returned document
     *        that holds two or more fields besides {@code _id} or a field other than the one column's, returned documents none of which
     *        holds a field, or a value that cannot be converted to it, make the publisher signal an {@link IllegalArgumentException} once
     *        the documents are fetched
     * @return a Mono that emits a Dataset with projected and sorted typed rows; when no document matches the Dataset is empty and
     *         has no columns, since the field names inside a {@code Bson} projection are not known (use
     *         {@link #query(Collection, Bson, Bson, Class)} to keep the selected columns)
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null or is not a supported row type (such as
     *         {@code String}, {@code MutableInt} or {@code Pair})
     */
    public Mono<Dataset> query(final Bson projection, final Bson filter, final Bson sort, final Class<?> rowType) throws IllegalArgumentException {
        return query(projection, filter, sort, 0, Integer.MAX_VALUE, rowType);
    }

    /**
     * Executes a fully customized query with Bson projection and returns results as a typed Dataset.
     *
     * <p>Provides maximum query flexibility with Bson projection, filtering, sorting,
     * and pagination, returning results in a Dataset for complex data analysis.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson projection = Projections.fields(Projections.include("name"), Projections.computed("total", "$sum"));
     * Mono<Dataset> analysis = executor.query(projection, filter, sort, 0, 100, Report.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB read command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param projection the Bson projection specification for fields to include/exclude (null for all fields)
     * @param filter the query filter to match documents against (must not be null)
     * @param sort the sort criteria to determine document order (null for natural order)
     * @param offset the number of documents to skip before returning results
     * @param count the maximum number of documents to return
     * @param rowType the non-null Dataset row type: a bean class, a Map or {@link Document} class, or a single-value class (see
     *        {@linkplain MongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types}), which needs a projection that leaves
     *        one field, so it must exclude {@code _id} unless {@code _id} is that field (for example
     *        {@code Projections.fields(Projections.include("v"), Projections.excludeId())} gives the column {@code v}); a returned document
     *        that holds two or more fields besides {@code _id} or a field other than the one column's, returned documents none of which
     *        holds a field, or a value that cannot be converted to it, make the publisher signal an {@link IllegalArgumentException} once
     *        the documents are fetched, unlike the single-selected-field case of {@link #query(Collection, Bson, Bson, int, int, Class)},
     *        which reads only the selected field
     * @return a Mono that emits a Dataset with all specified constraints applied; when no document matches the Dataset is empty
     *         and has no columns, since the field names inside a {@code Bson} projection are not known (use
     *         {@link #query(Collection, Bson, Bson, int, int, Class)} to keep the selected columns)
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code offset} is negative, or if {@code count} is negative, or if
     *         {@code rowType} is null or is not a supported row type (such as {@code String}, {@code MutableInt} or {@code Pair})
     */
    public Mono<Dataset> query(final Bson projection, final Bson filter, final Bson sort, final int offset, final int count, final Class<?> rowType)
            throws IllegalArgumentException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNegative(offset, cs.offset);
        N.checkArgNotNegative(count, cs.count);
        MongoDB.checkResultClass(rowType);

        return executeQuery(projection, filter, sort, offset, count).collectList().map(rowList -> MongoDB.extractData(rowList, rowType));
    }

    @SuppressWarnings("unchecked")
    private static <T> Function<Document, T> toEntity(final Class<T> rowType) {
        // Same short-circuit as list/findFirst (and the sync executor's toEntity): without it, readRow's scalar
        // fallback rejects a multi-field document requested as Object/Bson (and converts the sole value of a
        // single-field one) in typed aggregate/mapReduce/findOneAndXxx.
        if (rowType != null && rowType.isAssignableFrom(Document.class)) {
            return doc -> (T) doc;
        }

        final boolean singleValue = rowType != null && isSingleValueType(rowType);

        return doc -> doc == null || (singleValue && doc.isEmpty()) ? null : MongoDB.readRow(doc, rowType);
    }

    private static <T> Function<Document, T> toEntity(final Class<T> rowType, final Collection<String> selectPropNames) {
        if (hasSingleUniquePropName(selectPropNames) && isSingleValueType(rowType)) {
            return singleFieldScalarMapper(selectPropNames.iterator().next(), rowType);
        }

        return toEntity(rowType);
    }

    // A repeated name (["a", "a"]) counts as one: the projection holds that field once, so every returned document has the
    // same single value field as for ["a"] and is read as that one value.
    private static boolean hasSingleUniquePropName(final Collection<String> selectPropNames) {
        if (N.isEmpty(selectPropNames)) {
            return false;
        }

        if (selectPropNames.size() == 1) {
            return true;
        }

        final Iterator<String> it = selectPropNames.iterator();
        final String first = it.next();

        while (it.hasNext()) {
            if (!Objects.equals(first, it.next())) {
                return false;
            }
        }

        return true;
    }

    private static <T> Function<Document, T> singleFieldScalarMapper(final String propName, final Class<T> rowType) {
        if (propName == null) {
            // Defer null-propName validation to row mapping so publisher creation stays non-throwing when a null element
            // is passed in selectPropNames (the driver fails projection encoding on subscription, or this fails on a mock row).
            return doc -> {
                if (doc == null) {
                    return null;
                }

                N.checkArgNotNull(propName, cs.propName);
                return null;
            };
        }

        if (propName.indexOf('.') < 0) {
            return doc -> {
                if (doc == null) {
                    return null;
                }

                final Object value = doc.get(propName);
                return value == null ? null : MongoDB.convertBsonValue(value, rowType);
            };
        }

        // The same mapper processes every result row, so parse a dotted path only once.
        final List<String> path = splitPath(propName);

        return doc -> {
            if (doc == null) {
                return null;
            }

            final Object value = doc.getEmbedded(path, Object.class);
            return value == null ? null : MongoDB.convertBsonValue(value, rowType);
        };
    }

    private static boolean isSingleValueType(final Class<?> rowType) {
        // Binary, Code, Symbol and most scalar BsonValues report a bean Type (they have getters), but readRow reads them as a single
        // value. Classified as beans here, one selected field missing from a document had the document's _id converted (the
        // Flux failed), and a dotted field or dotted group key converted its parent document (Code{code=null}).
        // WHY TimeZone (and every subclass) too: MongoDBBase reads it as one value, the stored zone id, although its Type is a
        // bean (getID/setID). Routed as a bean, a document lacking the one selected field had its _id read as the zone (a
        // String _id naming a zone gave that zone, any other _id failed the Flux), and a dotted field or group key converted its
        // parent document; the Dataset column of a dotted field held the unconverted String.
        if (isBsonValueClass(rowType) || TimeZone.class.isAssignableFrom(rowType)) {
            return true;
        }

        final Type<?> targetType = N.typeOf(rowType);

        return targetType.isObjectArray() == false && targetType.isCollection() == false && targetType.isMap() == false && targetType.isBean() == false;
    }

    /**
     * Whether a single-value grouping/distinct pipeline for {@code rowType} must drop the {@code null} group key server-side.
     *
     * <p>readRow converts an {@code {_id: null}} row to {@code N.defaultValueOf(rowType)}. A {@code null} result is discarded
     * by the publisher (Reactive Streams forbids {@code null} elements), but a primitive default ({@code 0}, {@code false}) or a
     * non-null empty holder ({@code Optional.empty()}, {@code OptionalInt.empty()}, {@code Nullable.empty()}, ...) would be
     * emitted as if it were a group, so those row types get the {@link #nonNullGroupKeyMatch(String)} stage. Shared by
     * {@link MongoCollectionMapper#distinct(String)} and mirrors the blocking {@code MongoCollectionExecutor} rule.</p>
     *
     * @param rowType the single-value row type
     * @return {@code true} if the null-key group must be excluded
     */
    static boolean excludesNullGroupKey(final Class<?> rowType) {
        return rowType.isPrimitive() || N.defaultValueOf(rowType) != null;
    }

    /**
     * Builds the {@code $match} stage that drops only the group whose key at {@code keyPath} is {@code null}, missing or
     * undefined: {@code {$match: {$expr: {$ne: [{$ifNull: ["$<keyPath>", null]}, null]}}}}.
     *
     * <p>The query form {@code {<keyPath>: {$ne: null}}} is not used because query equality to {@code null} also matches an
     * array that contains a {@code null} element, so it would silently drop real array keys such as {@code [null]} or
     * {@code [1, null]}. The aggregation {@code $ne} compares the key as a whole value, and {@code $ifNull} folds a missing
     * or undefined key into {@code null} (aggregation {@code $ne} alone treats a missing field as different from {@code null}).
     * Shared by {@link MongoCollectionMapper#distinct(String)}; mirrors the blocking {@code MongoCollectionExecutor} stage.</p>
     *
     * @param keyPath the path of the group key in the {@code $group} output, such as {@code "_id"} or {@code "_id.a.b"}
     * @return the {@code $match} stage
     */
    static Document nonNullGroupKeyMatch(final String keyPath) {
        return new Document("$match",
                new Document("$expr", new Document("$ne", Arrays.asList(new Document("$ifNull", Arrays.asList("$" + keyPath, null)), null))));
    }

    // Mirrors MongoDBBase.isBsonValueClass (package-private in another package): the BSON value types readRow reads as a single value.
    private static boolean isBsonValueClass(final Class<?> cls) {
        return Binary.class.isAssignableFrom(cls) || Code.class.isAssignableFrom(cls) || Symbol.class.isAssignableFrom(cls)
                || (BsonValue.class.isAssignableFrom(cls) && !(Map.class.isAssignableFrom(cls) || Collection.class.isAssignableFrom(cls)));
    }

    /**
     * Creates a query publisher with the requested projection and pagination.
     *
     * @param selectPropNames the selected property names, or null to include all properties
     * @param filter the query filter
     * @param sort the optional sort specification
     * @param offset the number of results to skip
     * @param count the maximum number of results
     * @return the configured query
     * @throws IllegalArgumentException if {@code filter} is null, or {@code offset} or {@code count} is negative
     */
    private Flux<Document> query(final Collection<String> selectPropNames, final Bson filter, final Bson sort, final int offset, final int count)
            throws IllegalArgumentException {
        if (count == 0 || N.isEmpty(selectPropNames)) {
            // count == 0 makes executeQuery send the always-false {$expr: false} query without a projection, so none is built: the
            // documented contract is that a null name is rejected (by the driver, while encoding the projection) only for a positive count.
            return executeQuery(null, filter, sort, offset, count);
        } else if (selectPropNames instanceof List) {
            return executeQuery(Projections.include((List<String>) selectPropNames), filter, sort, offset, count);
        } else {
            return executeQuery(Projections.include(selectPropNames.toArray(new String[0])), filter, sort, offset, count);
        }
    }

    /**
     * Validates query arguments and configures the driver publisher.
     *
     * @param projection the optional BSON projection
     * @param filter the query filter
     * @param sort the optional sort specification
     * @param offset the number of results to skip
     * @param count the maximum number of results
     * @return the configured query
     * @throws IllegalArgumentException if {@code filter} is null, or {@code offset} or {@code count} is negative
     */
    private Flux<Document> executeQuery(final Bson projection, final Bson filter, final Bson sort, final int offset, final int count)
            throws IllegalArgumentException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNegative(offset, cs.offset);
        N.checkArgNotNegative(count, cs.count);

        if (count == 0) {
            // The MongoDB driver treats limit(0) as "no limit" (return all matching documents).
            // A request for zero documents must yield zero documents, so use an always-false filter.
            return Flux.from(coll.find(new Document(_$EXPR, false)));
        }

        FindPublisher<Document> findIterable = coll.find(filter);

        if (projection != null) {
            findIterable = findIterable.projection(projection);
        }

        if (sort != null) {
            findIterable = findIterable.sort(sort);
        }

        if (offset > 0) {
            findIterable = findIterable.skip(offset);
        }

        if (count < Integer.MAX_VALUE) {
            findIterable = findIterable.limit(count);
        }

        return Flux.from(findIterable);
    }

    /**
     * Opens a change stream watching for changes in the collection.
     *
     * <p>Returns a cold, long-lived {@link ChangeStreamPublisher} that, once subscribed, emits a
     * {@link com.mongodb.client.model.changestream.ChangeStreamDocument ChangeStreamDocument}{@code <}{@link Document}{@code >}
     * for each change event as it occurs in the collection. Unlike the {@code Mono}/{@code Flux}
     * returned by other reactive methods, the change-stream {@code Publisher} does not naturally
     * complete — it stays open until the subscription is cancelled or the cursor is invalidated.
     * Use {@code Flux.from(...)} to integrate with Reactor.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Typical: subscribe and process change events as they arrive (long-lived; normally does not complete on its own).
     * ChangeStreamPublisher<Document> changeStream = executor.watch(); // returned synchronously; never null
     * Disposable sub = Flux.from(changeStream)
     *                      .subscribe(change -> processChange(change)); // runs until cancelled / invalidated
     *
     * // Edge: nothing happens until subscribed — merely calling watch() opens no cursor.
     * ChangeStreamPublisher<Document> cold = executor.watch();        // no server-side cursor yet
     *
     * // Edge: cancel the subscription to close the server-side cursor (it will not complete by itself).
     * sub.dispose();                                                  // cursor closed
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB change-stream subscription fails. Document
     * decoding or result conversion failures are also signalled through the publisher.</p>
     *
     * @return a {@link ChangeStreamPublisher} that emits each change event as it occurs
     * @see com.mongodb.reactivestreams.client.MongoCollection#watch()
     */
    public ChangeStreamPublisher<Document> watch() {
        return coll.watch();
    }

    /**
     * Creates a typed change stream to watch for changes in the collection.
     *
     * <p>Returns a cold, long-lived {@link ChangeStreamPublisher} whose
     * {@code ChangeStreamDocument.fullDocument} is decoded as {@code rowType} using the configured
     * codec registry. Like {@link #watch()}, the stream does not naturally complete — cancel the
     * subscription to close the cursor.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Typical: each ChangeStreamDocument<User> event's fullDocument is decoded as User.
     * ChangeStreamPublisher<User> userChanges = executor.watch(User.class); // never null
     * Disposable sub = Flux.from(userChanges)
     *                      .subscribe(event -> handleUser(event.getFullDocument())); // runs until cancelled
     *
     * // Edge: nothing is opened until subscription — the call itself performs no I/O.
     * ChangeStreamPublisher<User> cold = executor.watch(User.class); // cold until subscribed
     *
     * // Edge: dispose to close the cursor (the stream does not complete on its own).
     * sub.dispose();                                                  // cursor closed
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB change-stream subscription fails. Document
     * decoding or result conversion failures are also signalled through the publisher.</p>
     *
     * @param <T> the type to decode each change event's full document into
     * @param rowType the Class representing the target full-document type; must not be null
     * @return a {@link ChangeStreamPublisher} that emits {@link com.mongodb.client.model.changestream.ChangeStreamDocument} events whose
     *         {@code fullDocument} is decoded as {@code T}
     * @throws IllegalArgumentException if {@code rowType} is null
     * @throws CodecConfigurationException if the codec registry of the underlying collection has no codec for {@code rowType} (the driver
     *         looks it up when it creates the publisher, so this call throws instead of the publisher signalling it on subscription; the
     *         {@link MongoDBBase} registry of a collection obtained by name has one for every class)
     * @see com.mongodb.reactivestreams.client.MongoCollection#watch(Class)
     */
    public <T> ChangeStreamPublisher<T> watch(final Class<T> rowType) throws IllegalArgumentException, CodecConfigurationException {
        N.checkArgNotNull(rowType, cs.rowType);

        return coll.watch(rowType);
    }

    /**
     * Creates a change stream with an aggregation pipeline to watch filtered changes.
     *
     * <p>Returns a cold, long-lived {@link ChangeStreamPublisher} that runs each change event through
     * the supplied aggregation pipeline before publishing it. As with {@link #watch()}, the stream
     * does not naturally complete — cancel the subscription to close the cursor.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Bson> pipeline = Arrays.asList(
     *     Aggregates.match(Filters.in("operationType", "insert", "update"))
     * );
     * ChangeStreamPublisher<Document> filteredChanges = executor.watch(pipeline);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB change-stream subscription fails. Document
     * decoding or result conversion failures are also signalled through the publisher. A {@code null} stage in {@code pipeline} is not
     * rejected when this method is called: the driver signals an {@link IllegalArgumentException} on subscription.</p>
     *
     * @param pipeline the aggregation pipeline applied to change events; must not be null
     * @return a {@link ChangeStreamPublisher} emitting filtered {@link com.mongodb.client.model.changestream.ChangeStreamDocument}
     *         events whose full-document type is {@link Document}
     * @throws IllegalArgumentException if {@code pipeline} is null
     * @see com.mongodb.reactivestreams.client.MongoCollection#watch(List)
     */
    public ChangeStreamPublisher<Document> watch(final List<? extends Bson> pipeline) throws IllegalArgumentException {
        N.checkArgNotNull(pipeline, cs.pipeline);

        return coll.watch(pipeline);
    }

    /**
     * Creates a typed change stream with an aggregation pipeline to watch filtered changes.
     *
     * <p>Combines pipeline filtering with type conversion for change events, providing both
     * selectivity and type-safe full-document decoding. Once subscribed, the publisher does not
     * naturally complete — cancel the subscription to close the server-side cursor.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Bson> pipeline = Arrays.asList(
     *     Aggregates.match(Filters.eq("fullDocument.status", "critical"))
     * );
     * ChangeStreamPublisher<Alert> alerts = executor.watch(pipeline, Alert.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB change-stream subscription fails. Document
     * decoding or result conversion failures are also signalled through the publisher. A {@code null} stage in {@code pipeline} is not
     * rejected when this method is called: the driver signals an {@link IllegalArgumentException} on subscription.</p>
     *
     * @param <T> the type to decode each change event's full document into
     * @param pipeline the aggregation pipeline applied to change events; must not be null
     * @param rowType the Class representing the target full-document type; must not be null
     * @return a {@link ChangeStreamPublisher} emitting filtered {@link com.mongodb.client.model.changestream.ChangeStreamDocument} events
     *         whose {@code fullDocument} is decoded as {@code T}
     * @throws IllegalArgumentException if {@code pipeline} is null, or if {@code rowType} is null
     * @throws CodecConfigurationException if the codec registry of the underlying collection has no codec for {@code rowType} (the driver
     *         looks it up when it creates the publisher, so this call throws instead of the publisher signalling it on subscription; the
     *         {@link MongoDBBase} registry of a collection obtained by name has one for every class)
     * @see com.mongodb.reactivestreams.client.MongoCollection#watch(List, Class)
     */
    public <T> ChangeStreamPublisher<T> watch(final List<? extends Bson> pipeline, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException {
        N.checkArgNotNull(pipeline, cs.pipeline);
        N.checkArgNotNull(rowType, cs.rowType);

        return coll.watch(pipeline, rowType);
    }

    /**
     * Inserts a single document into the collection in a reactive manner.
     *
     * <p>Inserts the provided object as a document in the collection. The object can be a
     * {@link Document}, {@link java.util.Map}, or an entity class with getter/setter methods
     * (non-Document inputs are converted via {@code MongoDBBase.toDocument}).</p>
     *
     * <p><b>Generated {@code _id}:</b> a caller-supplied {@link Document} without an {@code _id} is inserted as-is,
     * so the driver populates the generated {@code _id} on that instance in place (when this method is called, before
     * subscription). A Map or entity is converted to a new document, so a generated {@code _id} is <i>not</i> written
     * back to it; read it from {@link InsertOneResult#getInsertedId()}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Typical: insert an entity; the result carries the generated _id.
     * User newUser = new User("John", "john@example.com");
     * Mono<InsertOneResult> result = executor.insertOne(newUser);   // cold; insert runs on subscription
     * result.subscribe(r -> System.out.println(r.getInsertedId())); // e.g. a BsonObjectId value
     *
     * // Typical: a raw Document is inserted as-is (no conversion).
     * executor.insertOne(new Document("name", "Jane")).block();   // emits one InsertOneResult
     *
     * // Edge: cold publisher — re-subscribing re-issues the SAME insert. The Document to write is built
     * // once, at call time, and the driver builds the write operation eagerly, stamping a generated _id
     * // onto that Document before insertOne returns (i.e. before any subscription). The retry therefore
     * // carries the same _id and fails on the mandatory unique _id index rather than writing a second document.
     * Mono<InsertOneResult> twice = executor.insertOne(new Document("name", "Dup"));
     * twice.block();                                              // insert #1
     * twice.block();                                              // MongoWriteException: E11000 duplicate key
     *
     * // To write repeatedly, build a fresh document per subscription:
     * Mono.defer(() -> executor.insertOne(new Document("name", "Dup"))).repeat(1).blockLast();
     *
     * // Edge/Negative: a duplicate unique key surfaces as a MongoWriteException via onError,
     * // not as a thrown exception at call time.
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails.</p>
     *
     * @param obj the object to insert (Document/Map/entity class); must not be null
     * @return a {@code Mono} that, on subscription, emits exactly one {@link InsertOneResult}
     *         describing the operation, then completes
     * @throws IllegalArgumentException if {@code obj} is null, or if a document value cannot be converted from a Map, bean, or array of String
     *         name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @see #insertOne(Object, InsertOneOptions)
     * @see com.landawn.abacus.da.mongodb.MongoCollectionExecutor#insertOne(Object)
     */
    public Mono<InsertOneResult> insertOne(final Object obj)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        return insertOne(obj, null);
    }

    /**
     * Inserts a single document with options into the collection reactively.
     *
     * <p>Inserts the provided object with custom insert options, such as bypass document
     * validation. Non-{@link Document} input is converted via {@code MongoDBBase.toDocument}
     * before insertion. As with {@link #insertOne(Object)}, a generated {@code _id} is populated in place only on a
     * caller-supplied {@link Document}; for a Map or entity, read it from {@link InsertOneResult#getInsertedId()}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * InsertOneOptions options = new InsertOneOptions().bypassDocumentValidation(true);
     * Mono<InsertOneResult> result = executor.insertOne(entity, options);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails.</p>
     *
     * @param obj the object to insert (Document/Map/entity class); must not be null
     * @param options the options to apply to the insert operation; may be null for driver defaults
     * @return a {@code Mono} that, on subscription, emits exactly one {@link InsertOneResult}, then
     *         completes
     * @throws IllegalArgumentException if {@code obj} is null, or if a document value cannot be converted from a Map, bean, or array of String
     *         name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     */
    public Mono<InsertOneResult> insertOne(final Object obj, final InsertOneOptions options)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        N.checkArgNotNull(obj, cs.obj);

        if (options == null) {
            return Mono.from(coll.insertOne(toDocument(obj)));
        } else {
            return Mono.from(coll.insertOne(toDocument(obj), options));
        }
    }

    /**
     * Inserts multiple documents into the collection reactively.
     *
     * <p>Batch inserts a collection of objects as documents. Each element may be a
     * {@link Document}, {@link java.util.Map}, or an entity class — non-Document elements are
     * converted via {@code MongoDBBase.toDocument}. A bulk insert is more efficient than multiple
     * single inserts. Caller-supplied {@link Document} elements are inserted as-is, so the driver populates a
     * generated {@code _id} on them in place (when this method is called, before subscription); Maps and entities are
     * converted to new documents, so a generated {@code _id} is not written back to them (read it from
     * {@link InsertManyResult#getInsertedIds()}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Typical: batch-insert a list of entities.
     * List<User> users = Arrays.asList(new User("Alice"), new User("Bob"));
     * Mono<InsertManyResult> result = executor.insertMany(users);           // cold; runs on subscription
     * result.subscribe(r -> System.out.println(r.getInsertedIds().size())); // e.g. 2
     *
     * // Typical: a mix of Documents/Maps/entities is accepted (non-Documents are converted).
     * executor.insertMany(Arrays.asList(new Document("k", 1), Map.of("k", 2))).block(); // one InsertManyResult
     *
     * // Edge/Negative: a null collection is rejected synchronously (at call time).
     * executor.insertMany(null);                                  // throws IllegalArgumentException
     *
     * // Edge/Negative: an empty collection is also rejected synchronously.
     * executor.insertMany(Collections.emptyList());              // throws IllegalArgumentException
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails.</p>
     *
     * @param objList the collection of objects to insert (Document/Map/entity classes);
     *                must not be null or empty
     * @return a {@code Mono} that, on subscription, emits exactly one {@link InsertManyResult}, then
     *         completes
     * @throws IllegalArgumentException if {@code objList} is null or empty or contains a null document, or if a document value cannot be converted
     *         from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @see #insertMany(Collection, InsertManyOptions)
     */
    public Mono<InsertManyResult> insertMany(final Collection<?> objList)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        return insertMany(objList, null);
    }

    /**
     * Inserts multiple documents with options into the collection reactively.
     *
     * <p>Batch inserts a collection of objects with custom insert options, such as
     * ordered/unordered insertion. With {@code ordered(false)}, the driver continues after
     * per-document failures and reports them in the resulting bulk-write exception. Caller-supplied
     * {@link Document} instances are passed through even when the batch also contains Maps or beans,
     * so driver-generated {@code _id} values are visible on those same instances; converted Maps and beans do not
     * receive them (read them from {@link InsertManyResult#getInsertedIds()}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * InsertManyOptions options = new InsertManyOptions().ordered(false);
     * Mono<InsertManyResult> result = executor.insertMany(documents, options);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails.</p>
     *
     * @param objList the collection of objects to insert (Document/Map/entity classes);
     *                must not be null or empty
     * @param options the options to apply to the insert operation; may be null for driver defaults
     * @return a {@code Mono} that, on subscription, emits exactly one {@link InsertManyResult}, then
     *         completes
     * @throws IllegalArgumentException if {@code objList} is null or empty or contains a null document, or if a document value cannot be converted
     *         from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     */
    public Mono<InsertManyResult> insertMany(final Collection<?> objList, final InsertManyOptions options)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        N.checkArgNotEmpty(objList, cs.objList);

        final List<Document> docs = toDocument(objList);

        if (options == null) {
            return Mono.from(coll.insertMany(docs));
        } else {
            return Mono.from(coll.insertMany(docs, options));
        }
    }

    /**
     * Converts the supplied value or batch to Documents, retaining existing Document instances.
     *
     * @param obj the source document, bean, map, or name/value array
     * @return the converted document
     * @throws IllegalArgumentException if {@code obj} is null or cannot be converted from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean property getter cannot be accessed or throws while constructing a document
     */
    private static Document toDocument(final Object obj) throws IllegalArgumentException, RuntimeException {
        return obj instanceof Document ? (Document) obj : MongoDBBase.toDocument(obj);
    }

    /**
     * Converts the supplied value or batch to Documents, retaining existing Document instances.
     *
     * @param objList the batch of documents or updates
     * @return the converted documents
     * @throws NullPointerException if {@code objList} is null (callers validate it first)
     * @throws IllegalArgumentException if an element of {@code objList} is null or cannot be converted to a document
     * @throws RuntimeException if a bean property getter cannot be accessed or throws while constructing a document
     */
    @SuppressWarnings("unchecked")
    private static List<Document> toDocument(final Collection<?> objList) throws NullPointerException, IllegalArgumentException, RuntimeException {
        boolean allDocuments = true;
        int index = 0;

        for (final Object obj : objList) {
            if (obj == null) {
                throw new IllegalArgumentException("'" + cs.objList + "' element at index " + index + " cannot be null");
            }

            if (!(obj instanceof Document)) {
                allDocuments = false;
            }

            index++;
        }

        if (allDocuments) {
            return objList instanceof List ? (List<Document>) objList : new ArrayList<>((Collection<Document>) objList);
        }

        final List<Document> docs = new ArrayList<>(objList.size());

        for (final Object entity : objList) {
            // Preserve caller-supplied Documents even in a heterogeneous batch. The driver may
            // populate their generated _id values, just as it does for an all-Document batch.
            docs.add(toDocument(entity));
        }

        return docs;
    }

    /**
     * Updates a single document by string ObjectId reactively.
     *
     * <p>Updates the document with the specified ObjectId using the provided update object. The update
     * object (Bson/Document/Map/entity class) is converted to a Bson update. Documents containing only
     * top-level operator keys are passed through, documents mixing operator and ordinary keys are
     * rejected, and ordinary field documents are wrapped in a {@code $set} operator.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Typical: a plain object is auto-wrapped in {$set: ...}.
     * String objectId = "507f1f77bcf86cd799439011";
     * User updates = new User(); updates.setStatus("active");
     * Mono<UpdateResult> result = executor.updateOne(objectId, updates); // cold; runs on subscription
     * result.subscribe(r -> System.out.println(r.getModifiedCount()));   // e.g. 1 (0 if no doc matched)
     *
     * // Typical: a Document that already starts with an operator is passed through unchanged.
     * executor.updateOne(objectId, new Document("$inc", new Document("loginCount", 1))).block(); // returns an UpdateResult
     *
     * // Edge: no document has that id -> emits an UpdateResult with matchedCount/modifiedCount == 0
     * // (not an error, not empty).
     *
     * // Edge/Negative: an invalid ObjectId hex string throws IllegalArgumentException synchronously
     * // (at call time), because the id is parsed eagerly.
     * executor.updateOne("not-a-valid-id", updates);            // throws IllegalArgumentException
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails.</p>
     *
     * @param objectId the string representation of the document's ObjectId
     * @param update the update specification (Bson/Document/Map/entity class)
     * @return a Mono that emits the UpdateResult containing details about the operation including
     *         matched count, modified count, and upserted id if applicable
     * @throws IllegalArgumentException if {@code objectId} is null or is not a 24-character hexadecimal ObjectId, or if {@code update} is null, or
     *         if an update document has a null field name, mixes operator and ordinary field names, or has no updatable fields after removing {@code _id},
     *         or if an update value cannot be converted from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     */
    public Mono<UpdateResult> updateOne(final String objectId, final Object update)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        return updateOne(createObjectId(objectId), update);
    }

    /**
     * Updates a single document by ObjectId reactively.
     *
     * <p>Updates the document with the specified ObjectId using the provided update object.
     * The update is automatically wrapped in a {@code $set} operator unless it already contains operators.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ObjectId id = new ObjectId("507f1f77bcf86cd799439011");
     * Document updates = new Document("status", "completed");
     * Mono<UpdateResult> result = executor.updateOne(id, updates);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails.</p>
     *
     * @param objectId the ObjectId of the document to update
     * @param update the update specification (Bson/Document/Map/entity class)
     * @return a Mono that emits the UpdateResult containing details about the operation including
     *         matched count, modified count, and upserted id if applicable
     * @throws IllegalArgumentException if {@code objectId} is null, or if {@code update} is null, or if an update document has a null field name,
     *         mixes operator and ordinary field names, or has no updatable fields after removing {@code _id}, or if an update value cannot be converted
     *         from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     */
    public Mono<UpdateResult> updateOne(final ObjectId objectId, final Object update)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        return updateOne(MongoDBBase.objectIdToFilter(objectId), update);
    }

    /**
     * Updates the first document matching the filter reactively.
     *
     * <p>Updates the first document that matches the filter criteria with the provided
     * update specification. The update is automatically wrapped in appropriate update operators.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson filter = Filters.eq("email", "user@example.com");
     *
     * // Typical: a non-operator Document is auto-wrapped in {$set: {lastLogin: ...}}.
     * Document update = new Document("lastLogin", new Date());
     * Mono<UpdateResult> result = executor.updateOne(filter, update);  // cold; runs on subscription
     * result.subscribe(r -> System.out.println(r.getModifiedCount())); // e.g. 1
     *
     * // Typical: a driver-built update (Updates.xxx) is used as-is (NOT re-wrapped in $set).
     * executor.updateOne(filter, Updates.set("verified", true)).block(); // emits one UpdateResult
     *
     * // Edge: only the FIRST matching document is updated, even if several match.
     *
     * // Edge: no match -> emits an UpdateResult with matchedCount == 0 (not empty, not an error).
     * long matched = executor.updateOne(Filters.eq("email", "nobody"), update).block().getMatchedCount(); // 0
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails.</p>
     *
     * @param filter the query filter to identify the document to update
     * @param update the update specification (Bson/Document/Map/entity class)
     * @return a Mono that emits the UpdateResult containing operation details
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code update} is null, or if an update document has a null field name,
     *         mixes operator and ordinary field names, or has no updatable fields after removing {@code _id}, or if an update value cannot be converted
     *         from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     */
    public Mono<UpdateResult> updateOne(final Bson filter, final Object update)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        return updateOne(filter, update, null);
    }

    /**
     * Updates the first document matching the filter with options reactively.
     *
     * <p>Updates the first matching document with custom update options, such as
     * upsert (insert if not exists) or array filters for nested array updates.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * UpdateOptions options = new UpdateOptions().upsert(true);
     * Bson filter = Filters.eq("userId", 123);
     * Mono<UpdateResult> result = executor.updateOne(filter, updates, options);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails.</p>
     *
     * @param filter the query filter to identify the document to update
     * @param update the update specification (Bson/Document/Map/entity class)
     * @param options the options to apply to the update operation; may be null to use default options
     * @return a Mono that emits the UpdateResult containing operation details
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code update} is null, or if an update document has a null field name,
     *         mixes operator and ordinary field names, or has no updatable fields after removing {@code _id}, or if an update value cannot be converted
     *         from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     */
    public Mono<UpdateResult> updateOne(final Bson filter, final Object update, final UpdateOptions options)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        N.checkArgNotNull(filter, cs.filter);

        if (options == null) {
            return Mono.from(coll.updateOne(filter, toBson(update)));
        } else {
            return Mono.from(coll.updateOne(filter, toBson(update), options));
        }
    }

    /**
     * Updates the first document matching the filter using a pipeline of update stages reactively.
     *
     * <p>Applies a list of update operations as a MongoDB <i>pipeline-style</i> update
     * (server requires MongoDB 4.2+). Each element is converted with the same rules as the single-update
     * overloads (see {@link #updateOne(String, Object)}); any non-operator object is wrapped in a {@code $set}.</p>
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
     * // Typical: a pipeline-style update (MongoDB 4.2+).
     * List<Bson> pipeline = Arrays.asList(
     *     Updates.set("total", new Document("$sum", Arrays.asList("$price", "$tax")))
     * );
     * Mono<UpdateResult> result = executor.updateOne(filter, pipeline); // cold; runs on subscription
     * result.subscribe(r -> System.out.println(r.getModifiedCount()));  // e.g. 1
     *
     * // Edge: no match -> emits an UpdateResult with matchedCount == 0 (not empty, not an error).
     *
     * // Edge/Negative: an empty pipeline is rejected synchronously (at call time).
     * executor.updateOne(filter, Collections.emptyList());      // throws IllegalArgumentException
     *
     * // Edge/Negative: a null pipeline is likewise rejected synchronously.
     * executor.updateOne(filter, (Collection<?>) null);         // throws IllegalArgumentException
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails.</p>
     *
     * @param filter the query filter to identify the document to update; must not be null
     * @param objList the pipeline of update stages to apply; must not be null or empty
     * @return a {@code Mono} that emits the {@link UpdateResult} containing operation details
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code objList} is null or empty or contains a null element, or if an
     *         update document has a null field name, mixes operator and ordinary field names, or has no updatable fields after removing {@code _id}, or if
     *         an update value cannot be converted from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     */
    public Mono<UpdateResult> updateOne(final Bson filter, final Collection<?> objList)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        return updateOne(filter, objList, null);
    }

    /**
     * Updates the first document matching the filter using a collection of update operations with options reactively.
     *
     * <p>Applies multiple update operations from a collection to the first matching document with custom options.
     * This corresponds to MongoDB's pipeline-style update form, enabling complex field transformations
     * with upsert and other update behaviors.</p>
     *
     * <p>This overload uses the same aggregation-update pipeline and permitted-stage restrictions
     * documented by {@link #updateOne(Bson, Collection)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * UpdateOptions options = new UpdateOptions().upsert(true);
     * List<Bson> pipeline = Arrays.asList(
     *     new Document("$set", new Document("modified", "$$NOW")));
     * Mono<UpdateResult> result = executor.updateOne(filter, pipeline, options);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails.</p>
     *
     * @param filter the query filter to identify the document to update
     * @param objList the collection of update operations to apply
     * @param options the options to apply to the update operation; may be null to use default options
     * @return a Mono that emits the UpdateResult containing operation details
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code objList} is null or empty or contains a null element, or if an
     *         update document has a null field name, mixes operator and ordinary field names, or has no updatable fields after removing {@code _id}, or if
     *         an update value cannot be converted from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     */
    public Mono<UpdateResult> updateOne(final Bson filter, final Collection<?> objList, final UpdateOptions options)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        N.checkArgNotNull(filter, cs.filter);

        final List<Bson> updateToUse = toBson(objList);

        if (options == null) {
            return Mono.from(coll.updateOne(filter, updateToUse));
        } else {
            return Mono.from(coll.updateOne(filter, updateToUse, options));
        }
    }

    /**
     * Validates and parses a hexadecimal MongoDB object identifier.
     *
     * @param objectId the hexadecimal object identifier
     * @return the parsed object identifier
     * @throws IllegalArgumentException if {@code objectId} is null, empty, or not a 24-character hexadecimal ObjectId
     */
    private static ObjectId createObjectId(final String objectId) throws IllegalArgumentException {
        N.checkArgNotEmpty(objectId, cs.objectId);

        return new ObjectId(objectId);
    }

    /**
     * Normalizes the supplied update or batch into BSON update documents.
     *
     * @param update the update to normalize
     * @return the normalized BSON update
     * @throws IllegalArgumentException if {@code update} is null, cannot be converted from a Map, bean, or name/value array, or produces a
     *         Document, BasicDBObject, or BsonDocument with null field names, mixed operator and ordinary fields, or no fields after removing {@code _id}
     * @throws RuntimeException if a bean property getter cannot be accessed or throws while constructing a document
     */
    private static Bson toBson(final Object update) throws IllegalArgumentException, RuntimeException {
        return toBson(update, false);
    }

    private static final String EMPTY_UPDATE_MESSAGE = "The update payload is empty (no non-null updatable properties besides the immutable _id). This executor requires at least one updatable field";

    /**
     * Normalizes the supplied update into a BSON update document, as {@link #toBson(Object)} does, optionally as a stage of
     * an aggregation-update pipeline.
     *
     * @param update the update to normalize
     * @param pipelineStage whether the result is a pipeline stage: then the values of a converted non-{@code Bson},
     *        non-operator {@code update} (an entity, a {@code Map} or a name/value array) are each wrapped in
     *        {@code {$literal: value}}
     * @return the normalized BSON update
     * @throws IllegalArgumentException if {@code update} is null, or if a non-Bson {@code update} cannot be converted from a Map, bean, or array of
     *         String name/value pairs, or if the resulting document has a null field name, mixes operator and ordinary field names, or has no fields left
     *         after removing {@code _id}
     * @throws RuntimeException if a bean property getter cannot be accessed or throws while constructing a document
     */
    private static Bson toBson(final Object update, final boolean pipelineStage) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(update, cs.update);

        // Note: the second argument (isForUpdate) on MongoDBBase.toDocument is a dead flag, AND
        // MongoCollectionExecutor cannot see the protected (Object, boolean) overload from this
        // package — passing it silently resolved to the public Object... varargs and treated
        // (update, true) as a name/value pair, casting update to String -> ClassCastException
        // for Map/entity updates. Call the public single-arg overload directly.
        final Bson bson = update instanceof Bson ? (Bson) update : MongoDBBase.toDocument(update);

        final Bson bsonToUse;

        // _id is stripped below: it is immutable server-side, and {$set: {_id: ...}} fails for every matched document
        // whose _id differs — breaking the common "fetch entity, modify a field, update by filter" pattern. Fast-fail
        // empty or _id-only non-operator documents before copying them.
        if (bson instanceof final Document doc) {
            if (isOperatorUpdate(doc.keySet())) {
                return doc;
            }

            final int size = doc.size();

            if (size == 0 || (size == 1 && doc.containsKey(MongoDBBase._ID))) {
                throw new IllegalArgumentException(EMPTY_UPDATE_MESSAGE);
            }

            // A caller-supplied Document must not be mutated: strip _id from a copy.
            final Document docToUse = doc == update ? new Document(doc) : doc;
            docToUse.remove(MongoDBBase._ID);

            if (pipelineStage && !(update instanceof Bson)) {
                // In a pipeline, {$set: {f: v}} evaluates v as an aggregation expression: an entity's String "$other" became
                // the value of field "other", "$missing" removed the field, and "$x" inside an array or a nested map was
                // resolved too (proven live). The values of a converted entity/Map are data, so each one is written as a
                // literal, as the classic {$set: ...} update stores them. Caller-built Bson stages stay expressions.
                for (final Map.Entry<String, Object> entry : docToUse.entrySet()) {
                    entry.setValue(new Document(_$LITERAL, entry.getValue()));
                }
            }

            bsonToUse = docToUse;
        } else if (bson instanceof final BasicDBObject dbObject) { //NOSONAR
            if (isOperatorUpdate(dbObject.keySet())) {
                return dbObject;
            }

            final int size = dbObject.size();

            if (size == 0 || (size == 1 && dbObject.containsKey(MongoDBBase._ID))) {
                throw new IllegalArgumentException(EMPTY_UPDATE_MESSAGE);
            }

            // Always caller-supplied (toDocument never returns BasicDBObject): strip _id from a copy.
            final BasicDBObject dbObjectToUse = new BasicDBObject(dbObject);
            dbObjectToUse.remove(MongoDBBase._ID);
            bsonToUse = dbObjectToUse;
        } else if (bson instanceof final BsonDocument bsonDocument) {
            if (isOperatorUpdate(bsonDocument.keySet())) {
                return bsonDocument;
            }

            final boolean hasId = bsonDocument.containsKey(MongoDBBase._ID);
            final int remaining = bsonDocument.size() - (hasId ? 1 : 0);

            if (remaining == 0) {
                throw new IllegalArgumentException(EMPTY_UPDATE_MESSAGE);
            }

            // Copy non-_id entries into a mutable BsonDocument sized for 0.75 load factor: subclasses such as RawBsonDocument are immutable.
            final BsonDocument bsonDocumentToUse = new BsonDocument(Math.max(4, (int) (remaining / 0.75f) + 1));

            for (final Map.Entry<String, BsonValue> entry : bsonDocument.entrySet()) {
                if (!MongoDBBase._ID.equals(entry.getKey())) {
                    bsonDocumentToUse.put(entry.getKey(), entry.getValue());
                }
            }

            bsonToUse = bsonDocumentToUse;
        } else {
            // Other driver-built Bson values (e.g. Updates.set(...)/Updates.combine(...)) are already complete update expressions.
            return bson;
        }

        return new Document(_$SET, bsonToUse);
    }

    /**
     * Rejects a {@code null} element of a collection argument, naming the argument and the element's position.
     *
     * @param elements the collection argument (not {@code null})
     * @param argName the name of the collection argument
     * @throws IllegalArgumentException if {@code elements} contains {@code null}
     */
    private static void checkNoNullElement(final Collection<?> elements, final String argName) throws IllegalArgumentException {
        int index = 0;

        for (final Object element : elements) {
            if (element == null) {
                throw new IllegalArgumentException("'" + argName + "' element at index " + index + " cannot be null");
            }

            index++;
        }
    }

    /**
     * Determines whether the top-level keys form an operator update and rejects MongoDB's invalid
     * mixed form (for example, {@code {$set: {...}, status: "active"}}).
     *
     * @param keys the top-level field names of the update document
     * @return {@code true} if {@code keys} is non-empty and all keys start with {@code "$"}, {@code false} otherwise
     * @throws IllegalArgumentException if {@code keys} contains a null field name or mixes operator keys with ordinary field names
     */
    private static boolean isOperatorUpdate(final Collection<String> keys) throws IllegalArgumentException {
        final Iterator<String> it = keys.iterator();

        if (!it.hasNext()) {
            return false;
        }

        final String firstKey = it.next();

        if (firstKey == null) {
            throw new IllegalArgumentException("An update document cannot contain a null field name");
        }

        final boolean operatorUpdate = firstKey.startsWith(_$);

        while (it.hasNext()) {
            final String key = it.next();

            if (key == null) {
                throw new IllegalArgumentException("An update document cannot contain a null field name");
            } else if (key.startsWith(_$) != operatorUpdate) {
                throw new IllegalArgumentException("An update document cannot mix operator keys (for example, $set) with ordinary field names: " + keys);
            }
        }

        return operatorUpdate;
    }

    /**
     * Normalizes the supplied update or batch into BSON update documents.
     *
     * <p>The values of a converted entity, non-{@code Bson} map or name/value array are written literally
     * ({@code {$set: {f: {$literal: v}}}}); a caller-built {@code Bson} element keeps its values as aggregation
     * expressions.</p>
     *
     * @param objList the batch of documents or updates
     * @return the normalized BSON updates
     * @throws IllegalArgumentException if {@code objList} is null or empty, contains null, or contains an element rejected by {@link #toBson(Object)}
     * @throws RuntimeException if a bean property getter cannot be accessed or throws while constructing a document
     */
    private static List<Bson> toBson(final Collection<?> objList) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotEmpty(objList, cs.objList);

        checkNoNullElement(objList, cs.objList);

        // Document is itself a Bson, but a plain Document is not a complete update-pipeline stage.
        // Normalize every element so {field: value} becomes {$set: {field: value}}, while driver-built
        // Bson stages and operator Documents continue to pass through unchanged.
        final List<Bson> docs = new ArrayList<>(objList.size());

        for (final Object update : objList) {
            docs.add(toBson(update, true));
        }

        return docs;
    }

    /**
     * Updates all documents matching the filter reactively.
     *
     * <p>Updates all documents that match the filter criteria with the provided update
     * specification. The update (Bson/Document/Map/entity class) is converted to a Bson update;
     * operator-only documents are passed through, mixed operator/ordinary documents are rejected, and
     * ordinary field documents are wrapped in a {@code $set} operator. This method is useful for bulk updates where you need to modify multiple documents
     * with the same update operations.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson filter = Filters.eq("status", "pending");
     *
     * // Typical: updates EVERY matching document.
     * Document update = new Document("$set", new Document("status", "processed"));
     * Mono<UpdateResult> result = executor.updateMany(filter, update); // cold; runs on subscription
     * result.subscribe(r -> System.out.println(r.getModifiedCount())); // e.g. 42
     *
     * // Typical: a non-operator object is auto-wrapped in {$set: ...}.
     * executor.updateMany(filter, new Document("processedAt", new Date())).block(); // one UpdateResult
     *
     * // Edge: no match -> emits an UpdateResult with matchedCount/modifiedCount == 0 (not empty).
     * long matched = executor.updateMany(Filters.eq("status", "no-such"), update).block().getMatchedCount(); // 0
     *
     * // Edge: cold publisher — re-subscribing re-issues the bulk update.
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails.</p>
     *
     * @param filter the query filter to identify documents to update; must not be null
     * @param update the update specification which can be a Bson document, Document, Map, or entity class;
     *               must not be null
     * @return a Mono that emits the UpdateResult containing details about the operation including
     *         matched count, modified count, and upserted id if applicable
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code update} is null, or if an update document has a null field name,
     *         mixes operator and ordinary field names, or has no updatable fields after removing {@code _id}, or if an update value cannot be converted
     *         from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @see #updateMany(Bson, Object, UpdateOptions)
     */
    public Mono<UpdateResult> updateMany(final Bson filter, final Object update)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        return updateMany(filter, update, null);
    }

    /**
     * Updates all documents matching the filter with custom options reactively.
     *
     * <p>Updates all matching documents with custom update options. This method provides full control
     * over the update operation including upsert behavior, validation bypass, array filters, and
     * collation settings. It's particularly useful for bulk updates with specific requirements
     * such as creating documents if they don't exist (upsert) or bypassing schema validation.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * UpdateOptions options = new UpdateOptions()
     *     .upsert(true)
     *     .bypassDocumentValidation(true);
     * Bson filter = Filters.lt("version", 2);
     * Document update = new Document("$set", new Document("version", 2));
     * Mono<UpdateResult> result = executor.updateMany(filter, update, options);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails.</p>
     *
     * @param filter the query filter to identify documents to update; must not be null
     * @param update the update specification which can be a Bson document, Document, Map, or entity class;
     *               must not be null
     * @param options the options to apply to the update operation such as upsert, validation bypass,
     *                array filters, or collation; may be null to use default options
     * @return a Mono that emits the UpdateResult containing details about the operation including
     *         matched count, modified count, and upserted id if applicable
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code update} is null, or if an update document has a null field name,
     *         mixes operator and ordinary field names, or has no updatable fields after removing {@code _id}, or if an update value cannot be converted
     *         from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     */
    public Mono<UpdateResult> updateMany(final Bson filter, final Object update, final UpdateOptions options)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        N.checkArgNotNull(filter, cs.filter);

        if (options == null) {
            return Mono.from(coll.updateMany(filter, toBson(update)));
        } else {
            return Mono.from(coll.updateMany(filter, toBson(update), options));
        }
    }

    /**
     * Updates all documents matching the filter using a collection of update operations.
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
     *     new Document("$set", new Document("status", "processed")),
     *     new Document("$set", new Document("lastModified", "$$NOW"))
     * );
     * Mono<UpdateResult> result = executor.updateMany(filter, updates);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails.</p>
     *
     * @param filter the query filter to identify documents to update; must not be null
     * @param objList aggregation update pipeline stages to apply; must not be null or empty
     * @return a Mono that emits the UpdateResult containing operation details
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code objList} is null or empty or contains a null element, or if an
     *         update document has a null field name, mixes operator and ordinary field names, or has no updatable fields after removing {@code _id}, or if
     *         an update value cannot be converted from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @see #updateMany(Bson, Collection, UpdateOptions)
     */
    public Mono<UpdateResult> updateMany(final Bson filter, final Collection<?> objList)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        return updateMany(filter, objList, null);
    }

    /**
     * Updates all documents matching the filter using a collection of update operations with options.
     *
     * <p>This overload uses the same aggregation-update pipeline and permitted-stage restrictions
     * documented by {@link #updateMany(Bson, Collection)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * UpdateOptions options = new UpdateOptions().upsert(true);
     * List<Bson> updates = Arrays.asList(
     *     new Document("$set", new Document("count", new Document("$add", Arrays.asList(
     *         new Document("$ifNull", Arrays.asList("$count", 0)), 1)))),
     *     new Document("$set", new Document("tags", new Document("$setUnion", Arrays.asList(
     *         new Document("$ifNull", Arrays.asList("$tags", Collections.emptyList())), List.of("processed")))))
     * );
     * Mono<UpdateResult> result = executor.updateMany(filter, updates, options);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails.</p>
     *
     * @param filter the query filter to identify documents to update; must not be null
     * @param objList aggregation update pipeline stages to apply; must not be null or empty
     * @param options the options to apply to the update operation; may be null for defaults
     * @return a Mono that emits the UpdateResult containing operation details
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code objList} is null or empty or contains a null element, or if an
     *         update document has a null field name, mixes operator and ordinary field names, or has no updatable fields after removing {@code _id}, or if
     *         an update value cannot be converted from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     */
    public Mono<UpdateResult> updateMany(final Bson filter, final Collection<?> objList, final UpdateOptions options)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        N.checkArgNotNull(filter, cs.filter);

        final List<Bson> updateToUse = toBson(objList);

        if (options == null) {
            return Mono.from(coll.updateMany(filter, updateToUse));
        } else {
            return Mono.from(coll.updateMany(filter, updateToUse, options));
        }
    }

    /**
     * Replaces a single document identified by its ObjectId string reactively.
     *
     * <p>Completely replaces the document with the specified ObjectId with a new document in a reactive manner.
     * Unlike update operations, replace operations replace the entire document. MongoDB retains the matched
     * document's {@code _id} when the replacement omits it; a supplied value must equal the existing
     * {@code _id}. This is useful when you need to completely overwrite a document's content. Returns a Mono.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Typical: completely overwrite the document (the _id is preserved).
     * String id = "507f1f77bcf86cd799439011";
     * Document newDoc = new Document("name", "John").append("age", 30);
     * Mono<UpdateResult> result = executor.replaceOne(id, newDoc);     // cold; runs on subscription
     * result.subscribe(r -> System.out.println(r.getModifiedCount())); // 1 if replaced, else 0
     *
     * // Typical: a non-Document replacement (Map/entity) is converted before replacing.
     * executor.replaceOne(id, Map.of("name", "Jane", "age", 31)).block(); // emits one UpdateResult
     *
     * // Edge: no document has that id -> emits an UpdateResult with matchedCount == 0.
     *
     * // Edge/Negative: an invalid ObjectId hex string throws IllegalArgumentException synchronously
     * // (at call time), because the id is parsed eagerly.
     * executor.replaceOne("xyz", newDoc);                       // throws IllegalArgumentException
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails.
     * A replacement whose converted document has a top-level field
     * name starting with {@code $} (such as {@code $set}) is rejected by the driver with an {@link IllegalArgumentException} that is
     * likewise signalled through the publisher, not thrown at call time.</p>
     *
     * @param objectId string representation of the ObjectId; must be a valid 24-character hex string
     * @param replacement the replacement document which can be Document, Map, or entity class with
     *                    getter/setter methods; must not be null
     * @return a Mono that emits the UpdateResult containing operation details
     * @throws IllegalArgumentException if {@code objectId} is null or is not a 24-character hexadecimal ObjectId, or if {@code replacement} is
     *         null, or if a document value cannot be converted from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @see #replaceOne(ObjectId, Object)
     */
    public Mono<UpdateResult> replaceOne(final String objectId, final Object replacement)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        return replaceOne(createObjectId(objectId), replacement);
    }

    /**
     * Replaces a single document identified by its ObjectId reactively.
     *
     * <p>Completely replaces the document with the specified ObjectId with a new document in a reactive manner.
     * This method provides type-safe ObjectId handling for document replacement operations and returns a Mono.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ObjectId id = new ObjectId("507f1f77bcf86cd799439011");
     * MyEntity entity = new MyEntity("John", 30);
     * Mono<UpdateResult> result = executor.replaceOne(id, entity);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails.
     * A replacement whose converted document has a top-level field
     * name starting with {@code $} (such as {@code $set}) is rejected by the driver with an {@link IllegalArgumentException} that is
     * likewise signalled through the publisher, not thrown at call time.</p>
     *
     * @param objectId the ObjectId of the document to replace; must not be null
     * @param replacement the replacement document which can be Document, Map, or entity class with
     *                    getter/setter methods; must not be null
     * @return a Mono that emits the UpdateResult containing operation details
     * @throws IllegalArgumentException if {@code objectId} is null, or if {@code replacement} is null, or if a document value cannot be converted
     *         from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @see #replaceOne(Bson, Object)
     */
    public Mono<UpdateResult> replaceOne(final ObjectId objectId, final Object replacement)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        return replaceOne(MongoDBBase.objectIdToFilter(objectId), replacement);
    }

    /**
     * Replaces a single document matching the filter reactively.
     *
     * <p>Replaces the first document that matches the filter with the replacement document in a reactive manner.
     * If multiple documents match the filter, only the first one encountered is replaced. MongoDB
     * retains the matched document's {@code _id} when the replacement omits it; a supplied value must
     * equal the existing {@code _id}. Returns a Mono.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson filter = Filters.eq("username", "olduser");
     * Document replacement = new Document("username", "newuser").append("updated", true);
     * Mono<UpdateResult> result = executor.replaceOne(filter, replacement);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails.
     * A replacement whose converted document has a top-level field
     * name starting with {@code $} (such as {@code $set}) is rejected by the driver with an {@link IllegalArgumentException} that is
     * likewise signalled through the publisher, not thrown at call time.</p>
     *
     * @param filter the query filter to identify the document to replace; must not be null
     * @param replacement the replacement document which can be Document, Map, or entity class with
     *                    getter/setter methods; must not be null
     * @return a Mono that emits the UpdateResult containing operation details
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code replacement} is null, or if a document value cannot be converted
     *         from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @see #replaceOne(Bson, Object, ReplaceOptions)
     */
    public Mono<UpdateResult> replaceOne(final Bson filter, final Object replacement)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        return replaceOne(filter, replacement, null);
    }

    /**
     * Replaces a single document matching the filter with custom options reactively.
     *
     * <p>Replaces the first matching document with custom replace options in a reactive manner. This method provides
     * full control over the replace operation including upsert behavior, validation bypass,
     * and collation settings. It's particularly useful when you need to create a document
     * if it doesn't exist (upsert). Returns a Mono.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ReplaceOptions options = new ReplaceOptions().upsert(true);
     * Bson filter = Filters.eq("_id", documentId);
     * Document replacement = new Document("name", "John").append("version", 2);
     * Mono<UpdateResult> result = executor.replaceOne(filter, replacement, options);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails.
     * A replacement whose converted document has a top-level field
     * name starting with {@code $} (such as {@code $set}) is rejected by the driver with an {@link IllegalArgumentException} that is
     * likewise signalled through the publisher, not thrown at call time.</p>
     *
     * @param filter the query filter to identify the document to replace; must not be null
     * @param replacement the replacement document which can be Document, Map, or entity class with
     *                    getter/setter methods; must not be null
     * @param options the options to apply to the replace operation such as upsert or validation bypass;
     *                may be null to use default options
     * @return a Mono that emits the UpdateResult containing operation details including matched count,
     *         modified count, and upserted id if applicable
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code replacement} is null, or if a document value cannot be converted
     *         from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     */
    public Mono<UpdateResult> replaceOne(final Bson filter, final Object replacement, final ReplaceOptions options)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(replacement, cs.replacement);

        if (options == null) {
            return Mono.from(coll.replaceOne(filter, toDocument(replacement)));
        } else {
            return Mono.from(coll.replaceOne(filter, toDocument(replacement), options));
        }
    }

    /**
     * Deletes a single document by its ObjectId string reactively.
     *
     * <p>Deletes the document with the specified ObjectId in a reactive manner. This is a convenience method
     * for the common case of deleting a document by its primary key, returning a Mono.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * String documentId = "507f1f77bcf86cd799439011";
     * Mono<DeleteResult> result = executor.deleteOne(documentId);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails.</p>
     *
     * @param objectId string representation of the ObjectId; must be a valid 24-character hex string
     * @return a Mono that emits the DeleteResult containing the count of deleted documents
     * @throws IllegalArgumentException if {@code objectId} is null or is not a 24-character hexadecimal ObjectId
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @see #deleteOne(ObjectId)
     */
    public Mono<DeleteResult> deleteOne(final String objectId) throws IllegalArgumentException, CodecConfigurationException, IllegalStateException {
        return deleteOne(createObjectId(objectId));
    }

    /**
     * Deletes a single document by its ObjectId reactively.
     *
     * <p>Deletes the document with the specified ObjectId in a reactive manner. This method provides type-safe
     * ObjectId handling for deletion operations and returns a Mono that emits upon completion.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ObjectId id = new ObjectId("507f1f77bcf86cd799439011");
     * Mono<DeleteResult> result = executor.deleteOne(id);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails.</p>
     *
     * @param objectId the ObjectId of the document to delete; must not be null
     * @return a Mono that emits the DeleteResult containing the count of deleted documents
     * @throws IllegalArgumentException if {@code objectId} is null
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @see #deleteOne(Bson)
     */
    public Mono<DeleteResult> deleteOne(final ObjectId objectId) throws IllegalArgumentException, CodecConfigurationException, IllegalStateException {
        return deleteOne(MongoDBBase.objectIdToFilter(objectId));
    }

    /**
     * Deletes a single document matching the filter reactively.
     *
     * <p>Deletes the first document that matches the filter in a reactive manner. If multiple documents match,
     * only the first one encountered is deleted. This method is useful for precise
     * deletion operations based on custom criteria and returns a Mono.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson filter = Filters.and(
     *     Filters.eq("status", "expired"),
     *     Filters.lt("created", oldDate)
     * );
     *
     * // Typical: deletes at most ONE document (the first match).
     * Mono<DeleteResult> result = executor.deleteOne(filter);         // cold; runs on subscription
     * result.subscribe(r -> System.out.println(r.getDeletedCount())); // 1 if a doc matched, else 0
     *
     * // Edge: no document matches -> emits a DeleteResult with deletedCount == 0 (not empty, not an error).
     * long deleted = executor.deleteOne(Filters.eq("status", "no-such")).block().getDeletedCount(); // 0
     *
     * // Edge: even if several documents match, only one is removed.
     *
     * // Edge: cold publisher — re-subscribing re-issues the delete.
     * Mono<DeleteResult> again = executor.deleteOne(filter);  // nothing deleted until subscribed
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails.</p>
     *
     * @param filter the query filter to identify the document to delete; must not be null
     * @return a Mono that emits the DeleteResult containing the count of deleted documents
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @see #deleteOne(Bson, DeleteOptions)
     */
    public Mono<DeleteResult> deleteOne(final Bson filter) throws IllegalArgumentException, CodecConfigurationException, IllegalStateException {
        N.checkArgNotNull(filter, cs.filter);

        return Mono.from(coll.deleteOne(filter));
    }

    /**
     * Deletes a single document matching the filter with custom options reactively.
     *
     * <p>Deletes the first matching document with custom delete options in a reactive manner. This method provides
     * control over the delete operation including collation settings and hint specifications
     * for index usage, returning a Mono that emits upon completion.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * DeleteOptions options = new DeleteOptions()
     *     .collation(Collation.builder().locale("en").build());
     * Bson filter = Filters.eq("username", "JohnDoe");
     * Mono<DeleteResult> result = executor.deleteOne(filter, options);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails.</p>
     *
     * @param filter the query filter to identify the document to delete; must not be null
     * @param options the options to apply to the delete operation such as collation or hint;
     *                may be null to use default options
     * @return a Mono that emits the DeleteResult containing the count of deleted documents
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     */
    public Mono<DeleteResult> deleteOne(final Bson filter, final DeleteOptions options)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException {
        N.checkArgNotNull(filter, cs.filter);

        return Mono.from(options == null ? coll.deleteOne(filter) : coll.deleteOne(filter, options));
    }

    /**
     * Deletes all documents matching the filter reactively.
     *
     * <p>Deletes all documents that match the filter criteria in a reactive manner. This method is useful for
     * bulk deletion operations where multiple documents need to be removed based on
     * common criteria. Use with caution as it can delete multiple documents. Returns a Mono that emits upon completion.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson filter = Filters.eq("status", "archived");
     *
     * // Typical: removes ALL matching documents.
     * Mono<DeleteResult> result = executor.deleteMany(filter);        // cold; runs on subscription
     * result.subscribe(r -> System.out.println(r.getDeletedCount())); // e.g. 42
     *
     * // Edge: no match -> emits a DeleteResult with deletedCount == 0 (not empty, not an error).
     * long deleted = executor.deleteMany(Filters.eq("status", "no-such")).block().getDeletedCount(); // 0
     *
     * // Edge/Caution: an empty filter deletes the ENTIRE collection.
     * // executor.deleteMany(new Document()).block();          // deletes every document
     *
     * // Edge: cold publisher — re-subscribing re-issues the bulk delete.
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails.</p>
     *
     * @param filter the query filter to identify documents to delete; must not be null
     * @return a Mono that emits the DeleteResult containing the count of deleted documents
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @see #deleteMany(Bson, DeleteOptions)
     */
    public Mono<DeleteResult> deleteMany(final Bson filter) throws IllegalArgumentException, CodecConfigurationException, IllegalStateException {
        N.checkArgNotNull(filter, cs.filter);

        return Mono.from(coll.deleteMany(filter));
    }

    /**
     * Deletes all documents matching the filter with custom options.
     *
     * <p>Deletes all matching documents with custom delete options. This method provides
     * full control over bulk deletion operations including collation settings and
     * index hints for optimized performance.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * DeleteOptions options = new DeleteOptions()
     *     .hint(Indexes.ascending("status", "created"));
     * Bson filter = Filters.and(
     *     Filters.eq("status", "expired"),
     *     Filters.lt("created", cutoffDate)
     * );
     * Mono<DeleteResult> result = executor.deleteMany(filter, options);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails.</p>
     *
     * @param filter the query filter to identify documents to delete; must not be null
     * @param options the options to apply to the delete operation such as collation or hint;
     *                may be null to use default options
     * @return a Mono that emits the DeleteResult containing the count of deleted documents
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     */
    public Mono<DeleteResult> deleteMany(final Bson filter, final DeleteOptions options)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException {
        N.checkArgNotNull(filter, cs.filter);

        return Mono.from(options == null ? coll.deleteMany(filter) : coll.deleteMany(filter, options));
    }

    /**
     * Performs a bulk insert of multiple documents in a reactive manner.
     *
     * <p>Inserts each entity as an {@link InsertOneModel} via {@link #bulkWrite(List)} and emits the
     * resulting {@link BulkWriteResult} (use {@link BulkWriteResult#getInsertedCount()} for the
     * inserted count). The operation is atomic at the document level but not for the entire batch —
     * by default (ordered=true) the driver stops at the first failing document; pass an unordered
     * {@link BulkWriteOptions} via {@link #bulkInsert(Collection, BulkWriteOptions)} to continue
     * after errors. In both modes a failed insert makes the publisher signal a
     * {@link com.mongodb.MongoBulkWriteException} instead of emitting a result; its
     * {@link com.mongodb.MongoBulkWriteException#getWriteResult() getWriteResult()} reports what was applied.</p>
     *
     * <p><b>Generated {@code _id}:</b> the driver populates a generated {@code _id} in place on caller-supplied
     * {@link Document} entries that lack one (when this method is called, before subscription). Converted entries
     * (beans and Maps) are copies, so a generated {@code _id} is <i>not</i> written back to the original object;
     * read it from {@link BulkWriteResult#getInserts()} instead.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Typical: emits the BulkWriteResult.
     * List<Document> documents = Arrays.asList(
     *     new Document("name", "Alice").append("age", 25),
     *     new Document("name", "Bob").append("age", 30)
     * );
     * Mono<BulkWriteResult> result = executor.bulkInsert(documents);                 // cold; runs on subscription
     * result.subscribe(r -> System.out.println("inserted " + r.getInsertedCount())); // "inserted 2"
     *
     * // Typical: block for the result directly.
     * BulkWriteResult r = executor.bulkInsert(documents).block();   // r.getInsertedCount() == 2
     *
     * // Edge/Negative: a null collection is rejected synchronously (at call time).
     * executor.bulkInsert(null);                                 // throws IllegalArgumentException
     *
     * // Edge/Negative: an empty collection is also rejected synchronously.
     * executor.bulkInsert(Collections.emptyList());             // throws IllegalArgumentException
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails.</p>
     *
     * @param entities collection of documents or entities to insert; must not be null or empty
     * @return a {@code Mono} that, on subscription, emits exactly one {@link BulkWriteResult}
     *         (use {@link BulkWriteResult#getInsertedCount()} for the inserted count), then completes
     * @throws IllegalArgumentException if {@code entities} is null or empty or contains a null document, or if a document value cannot be converted
     *         from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @see #bulkInsert(Collection, BulkWriteOptions)
     * @see #bulkWrite(List)
     */
    public Mono<BulkWriteResult> bulkInsert(final Collection<?> entities)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        return bulkInsert(entities, null);
    }

    /**
     * Performs bulk insert of multiple documents with custom options.
     *
     * <p>Inserts multiple documents with custom bulk write options. This method provides
     * control over the bulk operation including ordered/unordered execution and validation
     * bypass. Write concern is configured on the underlying collection, not on BulkWriteOptions.
     * Unordered operations can continue after errors and may perform better. Generated {@code _id} values are
     * populated in place only on caller-supplied {@link Document} entries; for beans and Maps, read them from
     * {@link BulkWriteResult#getInserts()}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * BulkWriteOptions options = new BulkWriteOptions()
     *     .ordered(false)
     *     .bypassDocumentValidation(true);
     * List<MyEntity> entities = loadEntities();
     * Mono<BulkWriteResult> result = executor.bulkInsert(entities, options);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails.</p>
     *
     * @param entities collection of documents or entities to insert; must not be null or empty
     * @param options the options to apply to the bulk write operation such as ordered execution
     *                or validation bypass; may be null to use default options
     * @return a Mono that emits the {@link BulkWriteResult} (use {@link BulkWriteResult#getInsertedCount()}
     *         for the inserted count)
     * @throws IllegalArgumentException if {@code entities} is null or empty or contains a null document, or if a document value cannot be converted
     *         from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     */
    public Mono<BulkWriteResult> bulkInsert(final Collection<?> entities, final BulkWriteOptions options)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        N.checkArgNotEmpty(entities, cs.entities);
        checkNoNullElement(entities, cs.entities);

        final List<InsertOneModel<Document>> list = new ArrayList<>(entities.size());

        for (final Object entity : entities) {
            if (entity instanceof final Document doc) {
                list.add(new InsertOneModel<>(doc));
            } else {
                list.add(new InsertOneModel<>(MongoDBBase.toDocument(entity)));
            }
        }

        return executeBulkWrite(list, options);
    }

    /**
     * Executes a bulk write operation with multiple write models.
     *
     * <p>Performs a bulk write operation consisting of multiple insert, update, replace,
     * or delete operations. This method provides maximum flexibility for complex bulk
     * operations where different types of operations need to be executed together. The
     * default driver behaviour is <i>ordered</i>: execution stops at the first failing model.
     * Use {@link #bulkWrite(List, BulkWriteOptions)} with {@code ordered(false)} to continue
     * after errors. In both modes a failed write makes the publisher signal a
     * {@link com.mongodb.MongoBulkWriteException} instead of emitting a result; its
     * {@link com.mongodb.MongoBulkWriteException#getWriteResult() getWriteResult()} reports what was applied.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Typical: mix insert/update/delete in one round-trip.
     * List<WriteModel<Document>> operations = Arrays.asList(
     *     new InsertOneModel<>(new Document("type", "insert")),
     *     new UpdateOneModel<>(filter, update),
     *     new DeleteOneModel<>(deleteFilter)
     * );
     * Mono<BulkWriteResult> result = executor.bulkWrite(operations);                               // cold; runs on subscription
     * result.subscribe(r -> System.out.println(r.getInsertedCount() + "/" + r.getDeletedCount())); // e.g. "1/1"
     *
     * // Typical: block for the aggregate result.
     * BulkWriteResult r = executor.bulkWrite(operations).block();
     *
     * // Edge/Negative: a null list is rejected synchronously (at call time).
     * executor.bulkWrite(null);                                  // throws IllegalArgumentException
     *
     * // Edge/Negative: an empty list is also rejected synchronously.
     * executor.bulkWrite(Collections.emptyList());              // throws IllegalArgumentException
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails.</p>
     *
     * @param requests list of write models representing the operations to perform; must not be null or empty
     * @return a {@code Mono} that, on subscription, emits a single {@link BulkWriteResult} and then
     *         completes
     * @throws IllegalArgumentException if {@code requests} is null or empty, or if it contains a null element
     * @throws UnsupportedOperationException if {@code requests} contains a WriteModel subtype that the MongoDB driver does not support
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @see #bulkWrite(List, BulkWriteOptions)
     */
    public Mono<BulkWriteResult> bulkWrite(final List<? extends WriteModel<? extends Document>> requests)
            throws IllegalArgumentException, UnsupportedOperationException, CodecConfigurationException, IllegalStateException {
        return bulkWrite(requests, null);
    }

    /**
     * Executes a bulk write operation with multiple write models and custom options.
     *
     * <p>Performs a bulk write operation with custom options. This method provides complete
     * control over mixed bulk operations including ordering, validation, and error handling.
     * Unordered operations may provide better performance as they can be executed in parallel.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * BulkWriteOptions options = new BulkWriteOptions().ordered(false);
     * List<WriteModel<Document>> operations = buildOperations();
     * Mono<BulkWriteResult> result = executor.bulkWrite(operations, options);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails.</p>
     *
     * @param requests list of write models representing the operations to perform; must not be null or empty
     * @param options the options to apply to the bulk write operation such as ordered execution;
     *                may be null to use default options
     * @return a Mono that emits the BulkWriteResult containing detailed operation results including
     *         counts for inserted, updated, and deleted documents
     * @throws IllegalArgumentException if {@code requests} is null or empty, or if it contains a null element
     * @throws UnsupportedOperationException if {@code requests} contains a WriteModel subtype that the MongoDB driver does not support
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     */
    public Mono<BulkWriteResult> bulkWrite(final List<? extends WriteModel<? extends Document>> requests, final BulkWriteOptions options)
            throws IllegalArgumentException, UnsupportedOperationException, CodecConfigurationException, IllegalStateException {
        N.checkArgNotEmpty(requests, cs.requests);
        checkNoNullElement(requests, cs.requests);

        return executeBulkWrite(requests, options);
    }

    private Mono<BulkWriteResult> executeBulkWrite(final List<? extends WriteModel<? extends Document>> requests, final BulkWriteOptions options) {
        if (options == null) {
            return Mono.from(coll.bulkWrite(requests));
        } else {
            return Mono.from(coll.bulkWrite(requests, options));
        }
    }

    /**
     * Atomically finds and updates a single document in a reactive manner.
     *
     * <p>Finds a document matching the filter and updates it atomically. The operation is atomic,
     * preventing race conditions in concurrent environments.</p>
     *
     * <p><b>Empty vs. present semantics:</b> on subscription, the returned {@code Mono} emits the
     * document <i>before</i> the update (the default for this overload) and then completes; if no
     * document matches the filter and the operation is not configured to upsert, the {@code Mono}
     * completes <i>empty</i> without emitting.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson filter = Filters.eq("_id", documentId);
     * Document update = new Document("$inc", new Document("counter", 1));
     *
     * // Typical: emits the document AS IT WAS BEFORE the update (this overload's default).
     * Mono<Document> result = executor.findOneAndUpdate(filter, update);            // cold; runs on subscription
     * result.subscribe(before -> System.out.println(before.getInteger("counter"))); // pre-increment value
     *
     * // Typical: a non-operator object is auto-wrapped in {$set: ...}.
     * executor.findOneAndUpdate(filter, new Document("status", "seen")).block(); // emits the prior doc
     *
     * // Edge: no document matches (and no upsert) -> Mono completes EMPTY (no onNext).
     * executor.findOneAndUpdate(Filters.eq("_id", "missing"), update)
     *         .subscribe(d -> {}, e -> {}, () -> System.out.println("no match")); // prints "no match"
     *
     * // Edge: only the FIRST matching document is updated and returned.
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param filter the query filter to find the document; must not be null
     * @param update the update specification (Bson/Document/Map/entity class); must not be null.
     *               Operator-only documents pass through, mixed operator/ordinary documents are rejected,
     *               and ordinary field documents are wrapped in {@code $set}.
     * @return a {@code Mono} that emits the matched document (before update) on subscription, or
     *         completes empty when no document matches the filter
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code update} is null, or if an update document has a null field name,
     *         mixes operator and ordinary field names, or has no updatable fields after removing {@code _id}, or if an update value cannot be converted
     *         from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @see #findOneAndUpdate(Bson, Object, FindOneAndUpdateOptions)
     * @see com.landawn.abacus.da.mongodb.MongoCollectionExecutor#findOneAndUpdate(Bson, Object)
     */
    public Mono<Document> findOneAndUpdate(final Bson filter, final Object update)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        return findOneAndUpdate(filter, update, (FindOneAndUpdateOptions) null);
    }

    /**
     * Atomically finds and updates a single document, returning it as a specific type.
     *
     * <p>Finds a document matching the filter, updates it atomically, and returns the result
     * mapped to the specified type. This method combines atomic update with type-safe
     * deserialization.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson filter = Filters.eq("username", "john");
     * Document update = new Document("$set", new Document("lastLogin", new Date()));
     * Mono<User> user = executor.findOneAndUpdate(filter, update, User.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails. Document decoding or
     * result conversion failures are also signalled through the publisher. Such a failure to decode or convert the returned document is
     * signalled only after the server has applied the update, so resubscribing (for example through {@code retry()}) runs the update
     * again.</p>
     *
     * @param <T> the type of the returned document
     * @param filter the query filter to find the document; must not be null
     * @param update the update operations to apply; must not be null
     * @param rowType the class to deserialize the result into; must not be null ({@link Document}, {@code Map},
     *                {@code Object} or {@link Bson} receive the returned document itself)
     * @return a Mono that emits the found document mapped to the specified type, or completes empty
     *         when no document matches the filter
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code update} is null, or if {@code rowType} is null, or if an update
     *         document has a null field name, mixes operator and ordinary field names, or has no updatable fields after removing {@code _id}, or if an
     *         update value cannot be converted from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @see #findOneAndUpdate(Bson, Object, FindOneAndUpdateOptions, Class)
     */
    public <T> Mono<T> findOneAndUpdate(final Bson filter, final Object update, final Class<T> rowType)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        return findOneAndUpdate(filter, update, null, rowType);
    }

    /**
     * Atomically finds and updates a single document with custom options.
     *
     * <p>Finds and updates a document with full control over the operation. Options include
     * returning the document before or after update, upsert behavior, projection, sort order,
     * and more. This is the most flexible find-and-update method.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FindOneAndUpdateOptions options = new FindOneAndUpdateOptions()
     *     .returnDocument(ReturnDocument.AFTER)
     *     .upsert(true);
     * Bson filter = Filters.eq("_id", id);
     * Document update = new Document("$setOnInsert", defaults);
     * Mono<Document> result = executor.findOneAndUpdate(filter, update, options);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param filter the query filter to find the document; must not be null
     * @param update the update operations to apply; must not be null
     * @param options the options such as upsert, return document, projection, or sort;
     *                may be null to use default options
     * @return a Mono that emits the found document (before or after update based on options), or
     *         completes empty when no document matches the filter
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code update} is null, or if an update document has a null field name,
     *         mixes operator and ordinary field names, or has no updatable fields after removing {@code _id}, or if an update value cannot be converted
     *         from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     */
    public Mono<Document> findOneAndUpdate(final Bson filter, final Object update, final FindOneAndUpdateOptions options)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        N.checkArgNotNull(filter, cs.filter);

        if (options == null) {
            return Mono.from(coll.findOneAndUpdate(filter, toBson(update)));
        } else {
            return Mono.from(coll.findOneAndUpdate(filter, toBson(update), options));
        }
    }

    /**
     * Atomically finds and updates a single document with options, returning it as a specific type.
     *
     * <p>Combines atomic find-and-update with custom options and type-safe deserialization.
     * This method provides maximum flexibility for atomic update operations with typed results.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FindOneAndUpdateOptions options = new FindOneAndUpdateOptions()
     *     .returnDocument(ReturnDocument.AFTER);
     * Bson filter = Filters.eq("_id", userId);
     * Document update = new Document("$inc", new Document("loginCount", 1));
     * Mono<User> user = executor.findOneAndUpdate(filter, update, options, User.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails. Document decoding or
     * result conversion failures are also signalled through the publisher. Such a failure to decode or convert the returned document is
     * signalled only after the server has applied the update, so resubscribing (for example through {@code retry()}) runs the update
     * again.</p>
     *
     * @param <T> the type of the returned document
     * @param filter the query filter to find the document; must not be null
     * @param update the update operations to apply; must not be null
     * @param options the options such as upsert, return document, projection, or sort;
     *                may be null to use default options
     * @param rowType the class to deserialize the result into; must not be null ({@link Document}, {@code Map},
     *                {@code Object} or {@link Bson} receive the returned document itself)
     * @return a Mono that emits the found document mapped to the specified type, or completes empty
     *         when no document matches the filter
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code update} is null, or if {@code rowType} is null, or if an update
     *         document has a null field name, mixes operator and ordinary field names, or has no updatable fields after removing {@code _id}, or if an
     *         update value cannot be converted from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     */
    @SuppressWarnings("unchecked")
    public <T> Mono<T> findOneAndUpdate(final Bson filter, final Object update, final FindOneAndUpdateOptions options, final Class<T> rowType)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(update, cs.update);
        N.checkArgNotNull(rowType, cs.rowType);

        final Mono<Document> mono = findOneAndUpdate(filter, update, options);
        return rowType.isAssignableFrom(Document.class) ? (Mono<T>) mono : mono.mapNotNull(toEntity(rowType));
    }

    /**
     * Atomically finds and updates a document using multiple update operations.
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
     * // Typical: apply a pipeline-style atomic update; emits the prior document by default.
     * List<Bson> updates = Arrays.asList(
     *     new Document("$set", new Document("status", "processing")),
     *     new Document("$set", new Document("lastModified", "$$NOW"))
     * );
     * Mono<Document> result = executor.findOneAndUpdate(filter, updates);         // cold; runs on subscription
     * result.subscribe(before -> System.out.println(before.getString("status"))); // pre-update status
     *
     * // Edge: no match (and no upsert) -> Mono completes EMPTY (no onNext).
     * executor.findOneAndUpdate(Filters.eq("_id", "missing"), updates)
     *         .subscribe(d -> {}, e -> {}, () -> System.out.println("no match")); // prints "no match"
     *
     * // Edge/Negative: an empty pipeline is rejected synchronously (at call time).
     * executor.findOneAndUpdate(filter, Collections.emptyList()); // throws IllegalArgumentException
     *
     * // Edge/Negative: a null pipeline is likewise rejected synchronously.
     * executor.findOneAndUpdate(filter, (Collection<?>) null);    // throws IllegalArgumentException
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param filter the query filter to find the document; must not be null
     * @param objList aggregation update pipeline stages to apply; must not be null or empty
     * @return a Mono that emits the found document, or completes empty when no document matches the filter
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code objList} is null or empty or contains a null element, or if an
     *         update document has a null field name, mixes operator and ordinary field names, or has no updatable fields after removing {@code _id}, or if
     *         an update value cannot be converted from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @see #findOneAndUpdate(Bson, Collection, FindOneAndUpdateOptions)
     */
    public Mono<Document> findOneAndUpdate(final Bson filter, final Collection<?> objList)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        return findOneAndUpdate(filter, objList, (FindOneAndUpdateOptions) null);
    }

    /**
     * Atomically finds and updates a document using multiple operations, returning it as a specific type.
     *
     * <p>Applies multiple update operations atomically and returns the result as the specified type.
     * Combines pipeline updates with type-safe deserialization.</p>
     *
     * <p>This overload uses the same aggregation-update pipeline and permitted-stage restrictions
     * documented by {@link #findOneAndUpdate(Bson, Collection)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Bson> updates = buildUpdatePipeline();
     * Mono<User> user = executor.findOneAndUpdate(filter, updates, User.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails. Document decoding or
     * result conversion failures are also signalled through the publisher. Such a failure to decode or convert the returned document is
     * signalled only after the server has applied the update, so resubscribing (for example through {@code retry()}) runs the update
     * again.</p>
     *
     * @param <T> the type of the returned document
     * @param filter the query filter to find the document; must not be null
     * @param objList collection of update operations to apply; must not be null or empty
     * @param rowType the class to deserialize the result into; must not be null ({@link Document}, {@code Map},
     *                {@code Object} or {@link Bson} receive the returned document itself)
     * @return a Mono that emits the found document mapped to the specified type, or completes empty
     *         when no document matches the filter
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code objList} is null or empty, or if {@code rowType} is null, or if
     *         {@code objList} contains a null element, or if an update document has a null field name, mixes operator and ordinary field names, or has no
     *         updatable fields after removing {@code _id}, or if an update value cannot be converted from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @see #findOneAndUpdate(Bson, Collection, FindOneAndUpdateOptions, Class)
     */
    public <T> Mono<T> findOneAndUpdate(final Bson filter, final Collection<?> objList, final Class<T> rowType)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        return findOneAndUpdate(filter, objList, null, rowType);
    }

    /**
     * Atomically finds and updates a document using multiple operations with custom options.
     *
     * <p>Applies a pipeline of update operations atomically with full control over the operation.
     * This method is useful for complex atomic updates that require multiple operations
     * to be applied in sequence.</p>
     *
     * <p>This overload uses the same aggregation-update pipeline and permitted-stage restrictions
     * documented by {@link #findOneAndUpdate(Bson, Collection)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FindOneAndUpdateOptions options = new FindOneAndUpdateOptions()
     *     .returnDocument(ReturnDocument.AFTER);
     * List<Bson> pipeline = Arrays.asList(
     *     new Document("$set", new Document("status", "processed")),
     *     new Document("$set", new Document("processCount",
     *         new Document("$add", Arrays.asList("$processCount", 1))))
     * );
     * Mono<Document> result = executor.findOneAndUpdate(filter, pipeline, options);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param filter the query filter to find the document; must not be null
     * @param objList collection of update operations to apply as a pipeline; must not be null or empty
     * @param options the options such as upsert, return document, projection, or sort;
     *                may be null to use default options
     * @return a Mono that emits the found document (before or after update based on options), or
     *         completes empty when no document matches the filter
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code objList} is null or empty or contains a null element, or if an
     *         update document has a null field name, mixes operator and ordinary field names, or has no updatable fields after removing {@code _id}, or if
     *         an update value cannot be converted from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     */
    public Mono<Document> findOneAndUpdate(final Bson filter, final Collection<?> objList, final FindOneAndUpdateOptions options)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        N.checkArgNotNull(filter, cs.filter);

        final List<Bson> updateToUse = toBson(objList);

        if (options == null) {
            return Mono.from(coll.findOneAndUpdate(filter, updateToUse));
        } else {
            return Mono.from(coll.findOneAndUpdate(filter, updateToUse, options));
        }
    }

    /**
     * Atomically finds and updates using multiple operations with options, returning as a specific type.
     *
     * <p>The most flexible find-and-update method combining pipeline updates, custom options,
     * and type-safe deserialization. Ideal for complex atomic operations with typed results.</p>
     *
     * <p>This overload uses the same aggregation-update pipeline and permitted-stage restrictions
     * documented by {@link #findOneAndUpdate(Bson, Collection)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FindOneAndUpdateOptions options = new FindOneAndUpdateOptions()
     *     .returnDocument(ReturnDocument.AFTER)
     *     .projection(Projections.exclude("internalField"));
     * List<Bson> pipeline = buildComplexPipeline();
     * Mono<User> user = executor.findOneAndUpdate(filter, pipeline, options, User.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails. Document decoding or
     * result conversion failures are also signalled through the publisher. Such a failure to decode or convert the returned document is
     * signalled only after the server has applied the update, so resubscribing (for example through {@code retry()}) runs the update
     * again.</p>
     *
     * @param <T> the type of the returned document
     * @param filter the query filter to find the document; must not be null
     * @param objList collection of update operations to apply as a pipeline; must not be null or empty
     * @param options the options such as upsert, return document, projection, or sort;
     *                may be null to use default options
     * @param rowType the class to deserialize the result into; must not be null ({@link Document}, {@code Map},
     *                {@code Object} or {@link Bson} receive the returned document itself)
     * @return a Mono that emits the found document mapped to the specified type, or completes empty
     *         when no document matches the filter
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code objList} is null or empty, or if {@code rowType} is null, or if
     *         {@code objList} contains a null element, or if an update document has a null field name, mixes operator and ordinary field names, or has no
     *         updatable fields after removing {@code _id}, or if an update value cannot be converted from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     */
    @SuppressWarnings("unchecked")
    public <T> Mono<T> findOneAndUpdate(final Bson filter, final Collection<?> objList, final FindOneAndUpdateOptions options, final Class<T> rowType)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotEmpty(objList, cs.objList);
        N.checkArgNotNull(rowType, cs.rowType);

        final Mono<Document> mono = findOneAndUpdate(filter, objList, options);
        return rowType.isAssignableFrom(Document.class) ? (Mono<T>) mono : mono.mapNotNull(toEntity(rowType));
    }

    /**
     * Atomically finds and replaces a single document in a reactive manner.
     *
     * <p>Finds a document matching the filter and replaces it entirely with the replacement
     * document. The operation is atomic, preventing race conditions. MongoDB retains the matched
     * document's {@code _id} when the replacement omits it; a supplied value must equal the existing
     * {@code _id}.</p>
     *
     * <p><b>Empty vs. present semantics:</b> on subscription, the returned {@code Mono} emits the
     * matched document <i>before</i> replacement (the default for this overload) and then
     * completes; if no document matches the filter and the operation is not configured to upsert,
     * the {@code Mono} completes <i>empty</i> without emitting.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson filter = Filters.eq("_id", documentId);
     * Document replacement = new Document("name", "New Name").append("version", 2);
     *
     * // Typical: emits the document AS IT WAS BEFORE replacement (this overload's default).
     * Mono<Document> result = executor.findOneAndReplace(filter, replacement);  // cold; runs on subscription
     * result.subscribe(before -> System.out.println(before.getString("name"))); // old name
     *
     * // Edge: no document matches (and no upsert) -> Mono completes EMPTY (no onNext).
     * executor.findOneAndReplace(Filters.eq("_id", "missing"), replacement)
     *         .subscribe(d -> {}, e -> {}, () -> System.out.println("no match")); // prints "no match"
     *
     * // Edge: omitting _id retains the original value; supplying a different _id fails.
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails. Document decoding or
     * result conversion failures are also signalled through the publisher. A replacement whose converted document has a top-level field
     * name starting with {@code $} (such as {@code $set}) is rejected by the driver with an {@link IllegalArgumentException} that is
     * likewise signalled through the publisher, not thrown at call time.</p>
     *
     * @param filter the query filter to find the document; must not be null
     * @param replacement the replacement document (Document/Map/entity class); must not be null
     * @return a {@code Mono} that emits the matched document (before replacement) on subscription,
     *         or completes empty when no document matches the filter
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code replacement} is null, or if a document value cannot be converted
     *         from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @see #findOneAndReplace(Bson, Object, FindOneAndReplaceOptions)
     * @see com.landawn.abacus.da.mongodb.MongoCollectionExecutor#findOneAndReplace(Bson, Object)
     */
    public Mono<Document> findOneAndReplace(final Bson filter, final Object replacement)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        return findOneAndReplace(filter, replacement, (FindOneAndReplaceOptions) null);
    }

    /**
     * Atomically finds and replaces a document, returning it as a specific type.
     *
     * <p>Finds and replaces a document atomically, returning the result as the specified type.
     * Combines atomic replacement with type-safe deserialization.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson filter = Filters.eq("username", "olduser");
     * User newUser = new User("newuser", "email@example.com");
     * Mono<User> oldUser = executor.findOneAndReplace(filter, newUser, User.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails. Document decoding or
     * result conversion failures are also signalled through the publisher; such a failure to decode or convert the returned document is
     * signalled only after the server has applied the replacement, so resubscribing (for example through {@code retry()}) runs the
     * replacement again. A replacement whose converted document has a top-level field
     * name starting with {@code $} (such as {@code $set}) is rejected by the driver with an {@link IllegalArgumentException} that is
     * likewise signalled through the publisher, not thrown at call time.</p>
     *
     * @param <T> the type of the returned document
     * @param filter the query filter to find the document; must not be null
     * @param replacement the replacement document; must not be null
     * @param rowType the class to deserialize the result into; must not be null ({@link Document}, {@code Map},
     *                {@code Object} or {@link Bson} receive the returned document itself)
     * @return a Mono that emits the found document mapped to the specified type, or completes empty
     *         when no document matches the filter
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code replacement} is null, or if {@code rowType} is null, or if a
     *         document value cannot be converted from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @see #findOneAndReplace(Bson, Object, FindOneAndReplaceOptions, Class)
     */
    public <T> Mono<T> findOneAndReplace(final Bson filter, final Object replacement, final Class<T> rowType)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        return findOneAndReplace(filter, replacement, null, rowType);
    }

    /**
     * Atomically finds and replaces a document with custom options.
     *
     * <p>Finds and replaces a document with full control over the operation. Options include
     * returning the document before or after replacement, upsert behavior, projection,
     * sort order, and validation bypass.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FindOneAndReplaceOptions options = new FindOneAndReplaceOptions()
     *     .returnDocument(ReturnDocument.AFTER)
     *     .upsert(true);
     * Bson filter = Filters.eq("_id", id);
     * Document replacement = buildReplacementDocument();
     * Mono<Document> result = executor.findOneAndReplace(filter, replacement, options);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails. Document decoding or
     * result conversion failures are also signalled through the publisher. A replacement whose converted document has a top-level field
     * name starting with {@code $} (such as {@code $set}) is rejected by the driver with an {@link IllegalArgumentException} that is
     * likewise signalled through the publisher, not thrown at call time.</p>
     *
     * @param filter the query filter to find the document; must not be null
     * @param replacement the replacement document; must not be null
     * @param options the options such as upsert, return document, projection, or sort;
     *                may be null to use default options
     * @return a Mono that emits the found document (before or after replacement based on options),
     *         or completes empty when no document matches the filter
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code replacement} is null, or if a document value cannot be converted
     *         from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     */
    public Mono<Document> findOneAndReplace(final Bson filter, final Object replacement, final FindOneAndReplaceOptions options)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(replacement, cs.replacement);

        if (options == null) {
            return Mono.from(coll.findOneAndReplace(filter, toDocument(replacement)));
        } else {
            return Mono.from(coll.findOneAndReplace(filter, toDocument(replacement), options));
        }
    }

    /**
     * Atomically finds and replaces with options, returning as a specific type.
     *
     * <p>The most flexible find-and-replace method combining custom options with type-safe
     * deserialization. Provides complete control over atomic replacement operations with
     * typed results.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FindOneAndReplaceOptions options = new FindOneAndReplaceOptions()
     *     .returnDocument(ReturnDocument.AFTER)
     *     .projection(Projections.include("name", "email"));
     * User newUser = createUser();
     * Mono<User> result = executor.findOneAndReplace(filter, newUser, options, User.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails. Document decoding or
     * result conversion failures are also signalled through the publisher; such a failure to decode or convert the returned document is
     * signalled only after the server has applied the replacement, so resubscribing (for example through {@code retry()}) runs the
     * replacement again. A replacement whose converted document has a top-level field
     * name starting with {@code $} (such as {@code $set}) is rejected by the driver with an {@link IllegalArgumentException} that is
     * likewise signalled through the publisher, not thrown at call time.</p>
     *
     * @param <T> the type of the returned document
     * @param filter the query filter to find the document; must not be null
     * @param replacement the replacement document; must not be null
     * @param options the options such as upsert, return document, projection, or sort;
     *                may be null to use default options
     * @param rowType the class to deserialize the result into; must not be null ({@link Document}, {@code Map},
     *                {@code Object} or {@link Bson} receive the returned document itself)
     * @return a Mono that emits the found document mapped to the specified type, or completes empty
     *         when no document matches the filter
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code replacement} is null, or if {@code rowType} is null, or if a
     *         document value cannot be converted from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, or codec throws while preparing the request before the publisher is returned
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     */
    @SuppressWarnings("unchecked")
    public <T> Mono<T> findOneAndReplace(final Bson filter, final Object replacement, final FindOneAndReplaceOptions options, final Class<T> rowType)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(replacement, cs.replacement);
        N.checkArgNotNull(rowType, cs.rowType);

        final Mono<Document> mono = findOneAndReplace(filter, replacement, options);
        return rowType.isAssignableFrom(Document.class) ? (Mono<T>) mono : mono.mapNotNull(toEntity(rowType));
    }

    /**
     * Atomically finds and deletes a single document in a reactive manner.
     *
     * <p>Finds a document matching the filter and deletes it atomically. This operation is atomic,
     * ensuring the document is retrieved and deleted in a single operation without race conditions.</p>
     *
     * <p><b>Empty vs. present semantics:</b> on subscription, the returned {@code Mono} emits the
     * just-deleted document and then completes, or completes <i>empty</i> when no document matches
     * the filter (nothing is deleted in that case).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson filter = Filters.eq("status", "expired");
     *
     * // Typical: emits the just-deleted document, then completes.
     * Mono<Document> deletedDoc = executor.findOneAndDelete(filter);                // cold; runs on subscription
     * deletedDoc.subscribe(doc -> System.out.println("removed " + doc.get("_id"))); // prints once if a doc was deleted
     *
     * // Edge: no document matches -> nothing is deleted and the Mono completes EMPTY (no onNext).
     * executor.findOneAndDelete(Filters.eq("status", "no-such"))
     *         .subscribe(d -> {}, e -> {}, () -> System.out.println("no match")); // prints "no match"
     *
     * // Edge: only ONE document is removed even if several match.
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param filter the query filter to find the document to delete; must not be null
     * @return a {@code Mono} that emits the deleted document on subscription, or completes empty
     *         when no document matches the filter
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @see #findOneAndDelete(Bson, FindOneAndDeleteOptions)
     * @see com.landawn.abacus.da.mongodb.MongoCollectionExecutor#findOneAndDelete(Bson)
     */
    public Mono<Document> findOneAndDelete(final Bson filter) throws IllegalArgumentException, CodecConfigurationException, IllegalStateException {
        return findOneAndDelete(filter, (FindOneAndDeleteOptions) null);
    }

    /**
     * Atomically finds and deletes a document, returning it as a specific type.
     *
     * <p>Finds and deletes a document atomically, returning the deleted document as the
     * specified type. Combines atomic deletion with type-safe deserialization.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson filter = Filters.eq("_id", userId);
     * Mono<User> deletedUser = executor.findOneAndDelete(filter, User.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails. Document decoding or
     * result conversion failures are also signalled through the publisher. Such a failure to decode or convert the returned document is
     * signalled only after the server has deleted that document, so resubscribing (for example through {@code retry()}) deletes another
     * matching document.</p>
     *
     * @param <T> the type of the returned document
     * @param filter the query filter to find the document to delete; must not be null
     * @param rowType the class to deserialize the deleted document into; must not be null ({@link Document}, {@code Map},
     *                {@code Object} or {@link Bson} receive the deleted document itself)
     * @return a Mono that emits the deleted document mapped to the specified type, or completes empty
     *         when no document matches the filter
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @see #findOneAndDelete(Bson, FindOneAndDeleteOptions, Class)
     */
    public <T> Mono<T> findOneAndDelete(final Bson filter, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException {
        return findOneAndDelete(filter, null, rowType);
    }

    /**
     * Atomically finds and deletes a document with custom options.
     *
     * <p>Finds and deletes a document with control over the operation including projection,
     * sort order, and collation. This method is useful when you need to delete specific
     * documents based on sort criteria or with field projections.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FindOneAndDeleteOptions options = new FindOneAndDeleteOptions()
     *     .sort(Sorts.ascending("priority"))
     *     .projection(Projections.include("_id", "name"));
     * Bson filter = Filters.eq("status", "pending");
     * Mono<Document> result = executor.findOneAndDelete(filter, options);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails. Document decoding or
     * result conversion failures are also signalled through the publisher.</p>
     *
     * @param filter the query filter to find the document to delete; must not be null
     * @param options the options such as projection, sort, or collation;
     *                may be null to use default options
     * @return a Mono that emits the deleted document, or completes empty when no document matches the filter
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     */
    public Mono<Document> findOneAndDelete(final Bson filter, final FindOneAndDeleteOptions options)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException {
        N.checkArgNotNull(filter, cs.filter);

        if (options == null) {
            return Mono.from(coll.findOneAndDelete(filter));
        } else {
            return Mono.from(coll.findOneAndDelete(filter, options));
        }
    }

    /**
     * Atomically finds and deletes with options, returning as a specific type.
     *
     * <p>The most flexible find-and-delete method combining custom options with type-safe
     * deserialization. Provides complete control over atomic deletion operations with
     * typed results.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FindOneAndDeleteOptions options = new FindOneAndDeleteOptions()
     *     .sort(Sorts.descending("created"))
     *     .projection(Projections.exclude("internalData"));
     * Mono<Order> newestOrder = executor.findOneAndDelete(filter, options, Order.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB write command fails. Document decoding or
     * result conversion failures are also signalled through the publisher. Such a failure to decode or convert the returned document is
     * signalled only after the server has deleted that document, so resubscribing (for example through {@code retry()}) deletes another
     * matching document.</p>
     *
     * @param <T> the type of the returned document
     * @param filter the query filter to find the document to delete; must not be null
     * @param options the options such as projection, sort, or collation;
     *                may be null to use default options
     * @param rowType the class to deserialize the deleted document into; must not be null ({@link Document}, {@code Map},
     *                {@code Object} or {@link Bson} receive the deleted document itself)
     * @return a Mono that emits the deleted document mapped to the specified type, or completes empty
     *         when no document matches the filter
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws CodecConfigurationException at call time, if a driver-built expression argument (such as {@code Filters.eq(...)} or
     *         {@code Updates.set(...)}) holds a value with no usable BSON codec, or the collection's codec registry has no codec for
     *         {@link Document}: the driver encodes these while it builds the operation. A value with no codec inside a {@link Document}
     *         argument, or inside a document converted from a Map, bean or name/value array, is encoded only after subscription: the
     *         returned publisher then signals this exception instead
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     */
    @SuppressWarnings("unchecked")
    public <T> Mono<T> findOneAndDelete(final Bson filter, final FindOneAndDeleteOptions options, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        final Mono<Document> mono = findOneAndDelete(filter, options);
        return rowType.isAssignableFrom(Document.class) ? (Mono<T>) mono : mono.mapNotNull(toEntity(rowType));
    }

    /**
     * Finds distinct values for a specified field.
     *
     * <p>Returns distinct values for the specified field across all documents in the collection.
     * Useful for getting unique values such as categories, tags, or statuses. Values are decoded by the driver
     * as {@code rowType}. A BSON {@code null} value is not emitted (Reactive Streams forbids {@code null} elements),
     * unlike the blocking {@link com.landawn.abacus.da.mongodb.MongoCollectionExecutor#distinct(String, Class)}, which
     * includes {@code null}. This runs MongoDB's native {@code distinct} command, which unwinds an array-valued field:
     * each array element is a separate distinct value (this includes Java array properties, which the
     * {@link MongoDBBase} codec writes as BSON arrays).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Typical: emit each unique value of the field, deduplicated server-side.
     * Flux<String> categories = executor.distinct("category", String.class); // cold Flux
     * categories.subscribe(System.out::println);                             // e.g. "books", "electronics", ...
     *
     * // Typical: collect into a list.
     * List<String> all = executor.distinct("category", String.class).collectList().block();
     *
     * // Edge: an empty collection (or a field present on no document) -> Flux completes EMPTY.
     *
     * // Edge: cold — no query is issued until subscription; re-subscribing re-runs it.
     * Flux<String> notRunYet = executor.distinct("category", String.class); // nothing sent yet
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB distinct command fails.
     * Document decoding or result conversion failures are also signalled through the publisher. The command returns every value in one
     * reply, which the driver decodes as {@code rowType} before emitting any: a value that cannot be decoded (an
     * {@link org.bson.BsonInvalidOperationException} for a string or fractional value requested as {@code Long}, or a
     * {@code NumberFormatException}/{@link ArithmeticException} for a {@code rowType} without a driver codec, such as {@code int.class},
     * that the {@link MongoDBBase} codec registry converts) makes the publisher signal that failure without emitting any value.</p>
     *
     * @param <T> the type of the distinct values
     * @param fieldName the field name to get distinct values for; must not be null
     * @param rowType the class type of the distinct values; must not be null
     * @return a cold {@code Flux} that, on subscription, emits each distinct value of the field
     *         (deduplicated by the server), then completes
     * @throws IllegalArgumentException if {@code fieldName} is null or empty, or if {@code rowType} is null
     * @see #distinct(String, Bson, Class)
     */
    public <T> Flux<T> distinct(final String fieldName, final Class<T> rowType) throws IllegalArgumentException {
        N.checkArgNotEmpty(fieldName, cs.fieldName);
        N.checkArgNotNull(rowType, cs.rowType);

        return Flux.from(coll.distinct(fieldName, rowType));
    }

    /**
     * Finds distinct values for a field with a filter.
     *
     * <p>Returns distinct values for the specified field among documents matching the filter.
     * Useful for getting unique values within a subset of documents. As with
     * {@link #distinct(String, Class)}, a BSON {@code null} value is not emitted and an array-valued field is unwound:
     * each array element is a separate distinct value.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson filter = Filters.eq("status", "active");
     * Flux<String> activeUsernames = executor.distinct("username", filter, String.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB distinct command fails.
     * Document decoding or result conversion failures are also signalled through the publisher. As with {@link #distinct(String, Class)},
     * every returned value is decoded as {@code rowType} before any is emitted, so a value that cannot be decoded makes the publisher
     * signal that failure without emitting any value.</p>
     *
     * @param <T> the type of the distinct values
     * @param fieldName the field name to get distinct values for; must not be null
     * @param filter the query filter to apply before finding distinct values; must not be null
     * @param rowType the class type of the distinct values; must not be null
     * @return a cold {@code Flux} that, on subscription, emits each distinct value found among the
     *         filtered documents, then completes
     * @throws IllegalArgumentException if {@code fieldName} is null or empty, or if {@code filter} is null, or if {@code rowType} is null
     */
    public <T> Flux<T> distinct(final String fieldName, final Bson filter, final Class<T> rowType) throws IllegalArgumentException {
        N.checkArgNotEmpty(fieldName, cs.fieldName);
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        return Flux.from(coll.distinct(fieldName, filter, rowType));
    }

    /**
     * Executes an aggregation pipeline in a reactive manner.
     *
     * <p>Processes documents through an aggregation pipeline consisting of multiple stages.
     * Aggregation pipelines enable complex data processing including filtering, grouping,
     * sorting, reshaping, and computing derived values.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Typical: group-and-sum; each output stage document is emitted.
     * List<Bson> pipeline = Arrays.asList(
     *     Aggregates.match(Filters.eq("status", "completed")),
     *     Aggregates.group("$category", Accumulators.sum("total", "$amount"))
     * );
     * Flux<Document> results = executor.aggregate(pipeline);      // cold Flux
     * results.subscribe(doc -> System.out.println(doc.toJson())); // one doc per group
     *
     * // Typical: collect the output.
     * List<Document> grouped = executor.aggregate(pipeline).collectList().block();
     *
     * // Edge: a pipeline that matches nothing -> Flux completes EMPTY.
     * executor.aggregate(Arrays.asList(Aggregates.match(Filters.eq("status", "no-such"))))
     *         .subscribe(d -> {}, e -> {}, () -> System.out.println("empty")); // prints "empty"
     *
     * // Edge: cold — no aggregation runs until subscription; re-subscribing re-runs the pipeline.
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB aggregate command fails.
     * Document decoding or result conversion failures are also signalled through the publisher. A {@code null} stage in
     * {@code pipeline} is not rejected when this method is called: the driver signals an {@link IllegalArgumentException} on
     * subscription.</p>
     *
     * @param pipeline the aggregation pipeline stages; must not be null
     * @return a {@code Flux} that, on subscription, emits each output document produced by the
     *         pipeline, then completes; completes empty if the pipeline yields no documents
     * @throws IllegalArgumentException if {@code pipeline} is null
     * @see #aggregate(List, Class)
     * @see com.landawn.abacus.da.mongodb.MongoCollectionExecutor#aggregate(List)
     */
    public Flux<Document> aggregate(final List<? extends Bson> pipeline) throws IllegalArgumentException {
        return aggregate(pipeline, Document.class);
    }

    /**
     * Executes an aggregation pipeline, decoding each output document as the specified type.
     *
     * <p>The pipeline is always executed against {@link Document}, and each output document is
     * converted to {@code rowType} via {@code toEntity}/{@link MongoDB#readRow(Document, Class)}.
     * Result types that can directly hold a {@link Document} (such as {@code Object} or {@link Bson})
     * receive the raw output documents, matching {@code list(...)}/{@code findFirst(...)}. For a single-value
     * {@code rowType}, an output document that yields no value is skipped rather than emitted, because Reactive Streams
     * forbids {@code null} elements: an empty document for every single-value {@code rowType}, and one whose value is BSON
     * null for a plain wrapper or reference {@code rowType} (such as {@code Integer} or {@code String}). A BSON-null value
     * is not skipped for a {@code rowType} whose default value is not {@code null}: a primitive such as {@code int.class}
     * emits its default ({@code 0}, {@code false}), and a holder such as {@code Optional}, {@code OptionalInt} or
     * {@code Nullable} emits an empty holder ({@code Optional.empty()}, ...).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Bson> pipeline = Arrays.asList(
     *     Aggregates.match(Filters.gte("date", startDate)),
     *     Aggregates.group("$userId",
     *         Accumulators.sum("totalSpent", "$amount"),
     *         Accumulators.avg("avgSpent", "$amount"))
     * );
     * Flux<UserStats> stats = executor.aggregate(pipeline, UserStats.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB aggregate command fails.
     * Document decoding or result conversion failures are also signalled through the publisher. A {@code null} stage in
     * {@code pipeline} is not rejected when this method is called: the driver signals an {@link IllegalArgumentException} on
     * subscription.</p>
     *
     * @param <T> the type of the aggregation results
     * @param pipeline the aggregation pipeline stages; must not be null
     * @param rowType an entity class with getter/setter methods, {@code Map.class}, or a basic
     *                single-value type; must not be null
     * @return a {@code Flux} that, on subscription, emits each pipeline output document decoded
     *         as {@code T}, then completes; completes empty when the pipeline yields no documents
     * @throws IllegalArgumentException if {@code pipeline} is null, or if {@code rowType} is null
     */
    @SuppressWarnings("unchecked")
    public <T> Flux<T> aggregate(final List<? extends Bson> pipeline, final Class<T> rowType) throws IllegalArgumentException {
        N.checkArgNotNull(pipeline, cs.pipeline);
        N.checkArgNotNull(rowType, cs.rowType);

        final Flux<Document> flux = Flux.from(coll.aggregate(pipeline, Document.class));
        return rowType.isAssignableFrom(Document.class) ? (Flux<T>) flux : flux.mapNotNull(toEntity(rowType));
    }

    /**
     * Groups documents by a single field.
     *
     * <p>Groups all documents in the collection by the specified field. This is a convenience
     * method for simple grouping operations. For more complex grouping, use the aggregate method.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Typical: one output document per distinct value, with {_id: <value>}.
     * Flux<Document> groupedByCategory = executor.groupBy("category");        // cold Flux
     * groupedByCategory.subscribe(doc -> System.out.println(doc.get("_id"))); // e.g. "books", "toys"
     *
     * // Typical: collect the group keys.
     * List<Document> groups = executor.groupBy("category").collectList().block();
     *
     * // Edge: an empty collection -> Flux completes EMPTY (no groups).
     *
     * // Edge: cold — no aggregation runs until subscription; re-subscribing re-runs it.
     * Flux<Document> notRunYet = executor.groupBy("category"); // nothing sent yet
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB aggregate command fails.
     * Document decoding or result conversion failures are also signalled through the publisher.</p>
     *
     * @param fieldName the field name to group by; must not be null; a dotted path such as {@code "a.b"} groups by
     *        the nested field, and each segment must be nonempty and must not start with {@code '$'}
     * @return a Flux that emits documents grouped by the specified field
     * @throws IllegalArgumentException if {@code fieldName} is null, empty, or contains an empty or {@code '$'}-prefixed path segment (such as {@code "a..b"} or {@code "$status"})
     * @see #groupBy(String, Class)
     */
    @Beta
    public Flux<Document> groupBy(final String fieldName) throws IllegalArgumentException {
        return groupBy(fieldName, Document.class);
    }

    /**
     * Groups documents by a single field returning results as a specific type.
     *
     * <p>Groups documents by the specified field and maps results to the specified type.
     * This convenience method simplifies common grouping operations with typed results.
     * {@link Document} results are the raw {@code {_id: <key>}} group documents; other Map, bean, and
     * {@code Object} results receive {@code {<fieldName>: <key>}} rows; a single-value {@code rowType}
     * (such as {@code String.class}) emits each group key converted to that type. For a dotted
     * {@code fieldName} such as {@code "address.city"}, the Map/bean/{@code Object} row is nested:
     * {@code {address: {city: <key>}}}. For every single-value {@code rowType}, including a primitive
     * type such as {@code int.class} and a holder such as {@code Optional.class} or {@code Nullable.class}, the group of
     * documents that lack the field (key {@code null}) is not emitted rather than being converted to {@code null}, a
     * primitive default or an empty holder ({@code Optional.empty()}, ...). That group is emitted as a
     * {@code {<fieldName>: null}} row for Map, bean, and {@code Object} results (nested, such as {@code {a: {b: null}}},
     * for a dotted {@code fieldName}) and, for an object-array or {@code Collection} {@code rowType}, as a one-element row
     * holding the row's one top-level value: {@code [null]} for a plain {@code fieldName}, the nested document
     * {@code [{b: null}]} for a dotted {@code fieldName} such as {@code "a.b"}. Only a {@code null} or missing key forms that group: an
     * array key that merely contains {@code null} (such as {@code [1, null]}) is an ordinary group and is never omitted.</p>
     *
     * <p>Paths inside an embedded {@code _id} are supported: grouping {@code "_id.part"} with {@code Map.class} or
     * {@code Object.class} yields {@code {_id: {part: <key>}}} rows.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Flux<CategoryGroup> groups = executor.groupBy("category", CategoryGroup.class);
     * Flux<String> cities = executor.groupBy("address.city", String.class); // e.g. "Paris", "Rome"
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB aggregate command fails.
     * Document decoding or result conversion failures are also signalled through the publisher.</p>
     *
     * @param <T> the type of the grouped results
     * @param fieldName the field name to group by; must not be null; a dotted path such as {@code "a.b"} groups by
     *        the nested field, and each segment must be nonempty and must not start with {@code '$'}
     * @param rowType the class to deserialize results into; must not be null
     * @return a Flux that emits grouped documents mapped to the specified type
     * @throws IllegalArgumentException if {@code fieldName} is null, empty, or contains an empty or {@code '$'}-prefixed path segment (such as {@code "a..b"} or {@code "$status"}),
     *         or if {@code rowType} is null
     * @see #groupBy(Collection, Class)
     */
    @Beta
    public <T> Flux<T> groupBy(final String fieldName, final Class<T> rowType) throws IllegalArgumentException {
        N.checkArgNotEmpty(fieldName, cs.fieldName);
        N.checkArgNotNull(rowType, cs.rowType);

        return aggregate(groupByPipeline(fieldName, false, rowType), rowType);
    }

    /**
     * Groups documents by multiple fields.
     *
     * <p>Groups documents by multiple fields creating composite grouping keys. This is useful
     * for multi-dimensional analysis and reporting.</p>
     *
     * <p>Documents that lack one of the group fields and documents holding {@code null} in it form one group; in the
     * {@code _id} key document that field is present with the value {@code null} (for example
     * {@code {_id: {category: "books", status: null}}}), and a dotted path such as {@code "a.b"} appears as the nested
     * document {@code {a: {b: <value>}}}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Flux<Document> grouped = executor.groupBy(Arrays.asList("category", "status"));
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB aggregate command fails.
     * Document decoding or result conversion failures are also signalled through the publisher.</p>
     *
     * @param fieldNames collection of field names to group by; must not be null or empty.
     *        Dotted paths produce nested key fields; paths must have nonempty segments that do not start with {@code '$'}, and no path may be an ancestor of another.
     * @return a Flux that emits documents grouped by the specified fields
     * @throws IllegalArgumentException if {@code fieldNames} is null or empty,
     *         contains a null path, an empty or {@code '$'}-prefixed path segment, or overlapping paths
     * @see #groupBy(Collection, Class)
     */
    @Beta
    public Flux<Document> groupBy(final Collection<String> fieldNames) throws IllegalArgumentException {
        return groupBy(fieldNames, Document.class);
    }

    /**
     * Groups documents by multiple fields returning results as a specific type.
     *
     * <p>Groups documents by multiple fields and maps results to the specified type.
     * Enables multi-dimensional grouping with type-safe results.</p>
     *
     * <p>Documents that lack one of the group fields and documents holding {@code null} in it form one group. In the
     * result that field is present with the value {@code null} &mdash; inside {@code _id} for {@link Document} rows, as a
     * top-level field or property for Map, bean and {@code Object} rows &mdash; and a dotted path such as {@code "a.b"}
     * appears as the nested document {@code {a: {b: <value>}}}.</p>
     *
     * <p>If {@code fieldNames} contains only one distinct field and {@code rowType} is a single-value type,
     * each group key is converted to that type. The null-key group is omitted for every single-value type,
     * including primitive class tokens such as {@code int.class} and holders such as {@code Optional.class} or
     * {@code Nullable.class}, without emitting a primitive default or an empty holder; an array key that merely contains
     * {@code null} (such as {@code [1, null]}) is an ordinary group and is never omitted.
     * With two or more distinct fields each row carries one value per field, so a single-value {@code rowType}
     * cannot hold it: the publisher then signals an {@link IllegalArgumentException}. Exception: dotted fields
     * under one top-level field (such as {@code "a.b"} and {@code "a.c"}) arrive as the single nested document
     * {@code {a: {b: ..., c: ...}}}, which is converted as a whole (to its JSON text for {@code String}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<String> fields = Arrays.asList("department", "role");
     * Flux<EmployeeGroup> groups = executor.groupBy(fields, EmployeeGroup.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB aggregate command fails.
     * Document decoding or result conversion failures are also signalled through the publisher.</p>
     *
     * @param <T> the type of the grouped results
     * @param fieldNames collection of field names to group by; must not be null or empty.
     *        Dotted paths produce nested key fields; paths must have nonempty segments that do not start with {@code '$'}, and no path may be an ancestor of another.
     * @param rowType the class to deserialize results into; must not be null
     * @return a Flux that emits grouped documents mapped to the specified type
     * @throws IllegalArgumentException if {@code fieldNames} is null or empty,
     *         contains a null path, an empty or {@code '$'}-prefixed path segment, or overlapping paths, or if {@code rowType} is null
     */
    @Beta
    public <T> Flux<T> groupBy(final Collection<String> fieldNames, final Class<T> rowType) throws IllegalArgumentException {
        N.checkArgNotEmpty(fieldNames, cs.fieldNames);
        N.checkArgNotNull(rowType, cs.rowType);

        return aggregateGroups(groupByPipeline(fieldNames, false, rowType), fieldNames, false, rowType);
    }

    /**
     * Groups documents by a field and counts frequency.
     *
     * <p>Groups documents by the specified field and includes a count of documents in each group.
     * This is a common pattern for generating frequency distributions and summaries.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Typical: each output doc is {_id: <value>, count: <frequency>}.
     * Flux<Document> categoryCounts = executor.groupByAndCount("category"); // cold Flux
     * categoryCounts.subscribe(doc ->
     *     System.out.println(doc.get("_id") + " = " + doc.getInteger("count"))); // e.g. "books = 10"
     *
     * // Typical: collect the frequency distribution.
     * List<Document> counts = executor.groupByAndCount("category").collectList().block();
     *
     * // Edge: an empty collection -> Flux completes EMPTY (no counts emitted).
     *
     * // Edge: cold — re-subscribing re-runs the aggregation.
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB aggregate command fails.
     * Document decoding or result conversion failures are also signalled through the publisher.</p>
     *
     * @param fieldName the field name to group by; must not be null; a dotted path such as {@code "a.b"} groups by
     *        the nested field, and each segment must be nonempty and must not start with {@code '$'}
     * @return a Flux that emits documents with _id (group key) and count fields
     * @throws IllegalArgumentException if {@code fieldName} is null, empty, or contains an empty or {@code '$'}-prefixed path segment (such as {@code "a..b"} or {@code "$status"})
     * @see #groupByAndCount(String, Class)
     */
    @Beta
    public Flux<Document> groupByAndCount(final String fieldName) throws IllegalArgumentException {
        return groupByAndCount(fieldName, Document.class);
    }

    /**
     * Groups documents by a field and counts frequency, returning as a specific type.
     *
     * <p>Groups documents by field, counts frequency, and maps results to the specified type.
     * Useful for generating typed frequency distributions and statistical summaries. Each row carries both
     * the group key and its count, so a single-value {@code rowType} (such as {@code Long.class}) fails with an
     * {@link IllegalArgumentException} signalled through the publisher; use a bean, Map or {@link Document} type.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Flux<CategoryCount> counts = executor.groupByAndCount("category", CategoryCount.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB aggregate command fails.
     * Document decoding or result conversion failures are also signalled through the publisher.</p>
     *
     * @param <T> the type of the grouped and counted results
     * @param fieldName the field name to group by; must not be null; a dotted path such as {@code "a.b"} groups by
     *        the nested field, and each segment must be nonempty and must not start with {@code '$'}
     * @param rowType the class to deserialize results into; must not be null
     * @return a Flux that emits grouped and counted documents mapped to the specified type
     * @throws IllegalArgumentException if {@code fieldName} is null, empty, or contains an empty or {@code '$'}-prefixed path segment (such as {@code "a..b"} or {@code "$status"}),
     *         or if {@code rowType} is null, or if {@code fieldName} is
     *         {@code "count"} or starts with {@code "count."}, and {@code rowType} is not {@link Document} (the group key conflicts with the count column)
     */
    @Beta
    public <T> Flux<T> groupByAndCount(final String fieldName, final Class<T> rowType) throws IllegalArgumentException {
        N.checkArgNotEmpty(fieldName, cs.fieldName);
        N.checkArgNotNull(rowType, cs.rowType);

        return aggregateGroups(groupByPipeline(fieldName, true, rowType), Collections.singletonList(fieldName), true, rowType);
    }

    /**
     * Groups documents by multiple fields and counts frequency.
     *
     * <p>Groups documents by multiple fields and includes a count of documents in each group.
     * Useful for multi-dimensional frequency analysis and cross-tabulation.</p>
     *
     * <p>Documents that lack one of the group fields and documents holding {@code null} in it form one group; in the
     * {@code _id} key document that field is present with the value {@code null} (for example
     * {@code {_id: {status: "open", priority: null}, count: 2}}), and a dotted path such as {@code "a.b"} appears as the
     * nested document {@code {a: {b: <value>}}}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Flux<Document> counts = executor.groupByAndCount(Arrays.asList("status", "priority"));
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB aggregate command fails.
     * Document decoding or result conversion failures are also signalled through the publisher.</p>
     *
     * @param fieldNames collection of field names to group by; must not be null or empty.
     *        Dotted paths produce nested key fields; paths must have nonempty segments that do not start with {@code '$'}, and no path may be an ancestor of another.
     * @return a Flux that emits documents with composite _id and count fields
     * @throws IllegalArgumentException if {@code fieldNames} is null or empty,
     *         contains a null path, an empty or {@code '$'}-prefixed path segment, or overlapping paths
     * @see #groupByAndCount(Collection, Class)
     */
    @Beta
    public Flux<Document> groupByAndCount(final Collection<String> fieldNames) throws IllegalArgumentException {
        return groupByAndCount(fieldNames, Document.class);
    }

    /**
     * Groups by multiple fields with counts, returning as a specific type.
     *
     * <p>Groups documents by multiple fields, counts frequency, and maps results to the
     * specified type. Enables complex multi-dimensional analysis with type-safe results. Each row carries
     * the group keys and the count, so a single-value {@code rowType} fails with an
     * {@link IllegalArgumentException} signalled through the publisher; use a bean, Map or {@link Document} type.</p>
     *
     * <p>Documents that lack one of the group fields and documents holding {@code null} in it form one group. In the
     * result that field is present with the value {@code null} &mdash; inside {@code _id} for {@link Document} rows, as a
     * top-level field or property for Map, bean and {@code Object} rows &mdash; and a dotted path such as {@code "a.b"}
     * appears as the nested document {@code {a: {b: <value>}}}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<String> dimensions = Arrays.asList("region", "product");
     * Flux<SalesCount> counts = executor.groupByAndCount(dimensions, SalesCount.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB aggregate command fails.
     * Document decoding or result conversion failures are also signalled through the publisher.</p>
     *
     * @param <T> the type of the grouped and counted results
     * @param fieldNames collection of field names to group by; must not be null or empty.
     *        Dotted paths produce nested key fields; paths must have nonempty segments that do not start with {@code '$'}, and no path may be an ancestor of another.
     * @param rowType the class to deserialize results into; must not be null
     * @return a Flux that emits grouped and counted documents mapped to the specified type
     * @throws IllegalArgumentException if {@code fieldNames} is null or empty,
     *         contains a null path, an empty or {@code '$'}-prefixed path segment, or overlapping paths, or if {@code rowType} is null, or if {@code fieldNames}
     *         contains {@code "count"} or a path starting with {@code "count."}, and {@code rowType} is not {@link Document}
     *         (the group key conflicts with the count column)
     */
    @Beta
    public <T> Flux<T> groupByAndCount(final Collection<String> fieldNames, final Class<T> rowType) throws IllegalArgumentException {
        N.checkArgNotEmpty(fieldNames, cs.fieldNames);
        N.checkArgNotNull(rowType, cs.rowType);

        return aggregateGroups(groupByPipeline(fieldNames, true, rowType), fieldNames, true, rowType);
    }

    /**
     * Runs a grouping pipeline built by {@code groupByPipeline} and converts its rows to {@code rowType}, as
     * {@link #aggregate(List, Class)} does, except that rows a single-value {@code rowType} cannot hold are rejected (see
     * {@link #singleValueGroupRowError(Collection, boolean, Class)}).
     *
     * @param <T> the row type
     * @param pipeline the grouping pipeline
     * @param fieldNames the group fields (validated by {@code groupByPipeline})
     * @param count whether the rows carry the group count
     * @param rowType the requested row type
     * @return the cold publisher of converted rows; a rejected row is signalled as {@link IllegalArgumentException}
     */
    private <T> Flux<T> aggregateGroups(final List<Document> pipeline, final Collection<String> fieldNames, final boolean count, final Class<T> rowType) {
        final String error = singleValueGroupRowError(fieldNames, count, rowType);

        if (error == null) {
            return aggregate(pipeline, rowType);
        }

        return Flux.from(coll.aggregate(pipeline, Document.class)).<T> map(row -> {
            throw new IllegalArgumentException(
                    "Cannot convert document holding " + error + " to single-value type " + ClassUtil.getCanonicalClassName(rowType) + ": " + row);
        });
    }

    /**
     * Returns why a grouping row cannot be converted to the single-value {@code rowType}, or {@code null} when the rows
     * convert normally (including every non-single-value {@code rowType}).
     *
     * <p>WHY: the key of a group field inside {@code _id} (such as {@code "_id.part"}, or {@code "_id"} itself) is projected
     * back under {@code _id}, and the single-value conversion converts a row's sole non-{@code _id} field. So a single-value
     * {@code rowType} received the count of {@code groupByAndCount("_id.part")} (and of {@code (["_id.part", "_id.q"])}) as
     * if it were the group key, and {@code groupBy(["_id.part", "x"])} silently dropped the {@code _id} key and emitted only
     * {@code x} (proven live), where the same calls without {@code _id} paths fail as documented. Only these
     * {@code _id} cases are reported here: without an {@code _id} field the row keeps two or more non-{@code _id} fields
     * and the conversion already rejects it with its own message.</p>
     *
     * @param fieldNames the validated group fields
     * @param count whether the rows carry the group count
     * @param rowType the requested row type
     * @return the description of the values a row holds, or {@code null}
     */
    private static String singleValueGroupRowError(final Collection<String> fieldNames, final boolean count, final Class<?> rowType) {
        if (rowType.isAssignableFrom(Document.class) || !isSingleValueType(rowType)) {
            return null;
        }

        boolean idField = false;
        boolean oneTopLevelField = true;
        String topLevelField = null;

        for (final String fieldName : fieldNames) {
            final int dot = fieldName.indexOf('.');
            final String first = dot < 0 ? fieldName : fieldName.substring(0, dot);

            idField |= MongoDBBase._ID.equals(first);

            if (topLevelField == null) {
                topLevelField = first;
            } else if (!topLevelField.equals(first)) {
                oneTopLevelField = false;
            }
        }

        if (!idField) {
            return null;
        } else if (count) {
            return "the group key and the count";
        } else {
            // Fields under one top-level field (here _id) arrive as that single nested document, converted as a whole.
            return oneTopLevelField ? null : "multiple group key fields";
        }
    }

    private static List<Document> groupByPipeline(final String fieldName, final boolean count, final Class<?> rowType) {
        MongoDBBase.checkGroupFieldPath(fieldName);

        if (count) {
            MongoDBBase.checkGroupFieldNotCountColumn(fieldName, rowType);
        }

        final Document group = new Document(MongoDBBase._ID, _$ + fieldName);

        if (count) {
            group.append(_COUNT, new Document(_$SUM, 1));
        }

        // A scalar rowType reads the key straight from the {_id: key} rows (readRow uses an _id-only row's id).
        // Re-projecting it as {fieldName: "$_id"} would nest a dotted fieldName ("a.b" -> {a: {b: key}}), and the
        // scalar conversion would then receive the embedded document instead of the key.
        if (Document.class.equals(rowType) || (!count && !rowType.isAssignableFrom(Document.class) && isSingleValueType(rowType))) {
            final Document groupStage = new Document(_$GROUP, group);

            if (excludesNullGroupKey(rowType)) {
                // Remove the null group before readRow can convert its key to a primitive default or an empty Optional/Nullable.
                return List.of(groupStage, nonNullGroupKeyMatch(MongoDBBase._ID));
            }

            return List.of(groupStage);
        }

        final Document project = new Document(MongoDBBase._ID, 0).append(fieldName, "$" + MongoDBBase._ID);

        if (count) {
            project.append(_COUNT, 1);
        }

        return List.of(new Document(_$GROUP, group), new Document("$project", MongoDBBase.rebuildEmbeddedIdProjection(project)));
    }

    /**
     * Builds the grouping pipeline and its optional count projection.
     *
     * @param fieldNames the fields to group by.
     *        Dotted paths produce nested key fields; paths must have nonempty segments that do not start with {@code '$'}, and no path may be an ancestor of another.
     * @param count whether to include the group count
     * @param rowType the requested result type
     * @return the aggregation stages
     * @throws IllegalArgumentException if {@code fieldNames} is null or empty,
     *         contains a null path, an empty or {@code '$'}-prefixed path segment, or overlapping paths, or if {@code count} is set, {@code rowType} is not
     *         {@link Document}, and {@code fieldNames} contains {@code "count"} or a path starting with {@code "count."}
     */
    private static List<Document> groupByPipeline(final Collection<String> fieldNames, final boolean count, final Class<?> rowType)
            throws IllegalArgumentException {
        N.checkArgNotEmpty(fieldNames, cs.fieldNames);

        final Document groupFields = new Document();

        for (final String fieldName : fieldNames) {
            // Validate path syntax (null/empty/$-segment/overlap) before count-column collision, matching single-field groupByPipeline.
            MongoDBBase.appendGroupField(groupFields, fieldName);

            if (count) {
                MongoDBBase.checkGroupFieldNotCountColumn(fieldName, rowType);
            }
        }

        final Document group = new Document(MongoDBBase._ID, groupFields);

        if (count) {
            group.append(_COUNT, new Document(_$SUM, 1));
        }

        if (Document.class.equals(rowType)) {
            return List.of(new Document(_$GROUP, group));
        }

        String firstFieldName = null;
        boolean singleField = false;

        if (!count && !rowType.isAssignableFrom(Document.class) && isSingleValueType(rowType)) {
            firstFieldName = fieldNames.iterator().next();
            singleField = true;

            for (final String fieldName : fieldNames) {
                if (!firstFieldName.equals(fieldName)) {
                    singleField = false;
                    break;
                }
            }

            if (singleField && firstFieldName.indexOf('.') >= 0) {
                // Projecting a dotted output name would nest the key again and hide it from scalar readRow conversion.
                final Document groupStage = new Document(_$GROUP, group);
                final Document projectStage = new Document("$project", new Document(MongoDBBase._ID, "$" + MongoDBBase._ID + "." + firstFieldName));

                if (excludesNullGroupKey(rowType)) {
                    return List.of(groupStage, nonNullGroupKeyMatch(MongoDBBase._ID + "." + firstFieldName), projectStage);
                }

                return List.of(groupStage, projectStage);
            }
        }

        final Document project = new Document(MongoDBBase._ID, 0);

        for (final String fieldName : fieldNames) {
            project.append(fieldName, "$" + MongoDBBase._ID + "." + fieldName);
        }

        if (count) {
            project.append(_COUNT, 1);
        }

        final Document groupStage = new Document(_$GROUP, group);
        final Document projectStage = new Document("$project", MongoDBBase.rebuildEmbeddedIdProjection(project));

        if (!count && singleField && excludesNullGroupKey(rowType)) {
            // Match the nested key, not the always-non-null composite _id document.
            return List.of(groupStage, nonNullGroupKeyMatch(MongoDBBase._ID + "." + firstFieldName), projectStage);
        }

        return List.of(groupStage, projectStage);
    }

    /**
     * Executes a map-reduce operation.
     *
     * <p>Performs a server-side map-reduce using the supplied JavaScript functions. Note that
     * server-side map-reduce has been deprecated by MongoDB itself starting with version 5.0 —
     * aggregation pipelines are preferred for both performance and forward compatibility.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Typical: server-side map-reduce; each output doc is {_id: <key>, value: <reduced>}.
     * String mapFunction = "function() { emit(this.category, this.amount); }";
     * String reduceFunction = "function(key, values) { return Array.sum(values); }";
     * Flux<Document> results = executor.mapReduce(mapFunction, reduceFunction);               // cold Flux
     * results.subscribe(doc -> System.out.println(doc.get("_id") + ": " + doc.get("value"))); // one line per key
     *
     * // Typical: collect the results.
     * List<Document> totals = executor.mapReduce(mapFunction, reduceFunction).collectList().block();
     *
     * // Edge: an empty collection -> Flux completes EMPTY.
     *
     * // Edge: cold — no map-reduce runs until subscription; re-subscribing re-runs it.
     * // Note: prefer the aggregate pipeline — server-side map-reduce is deprecated in MongoDB 5.0+.
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB map-reduce command fails.
     * Document decoding or result conversion failures are also signalled through the publisher.</p>
     *
     * @param mapFunction the JavaScript map function; must not be null or empty
     * @param reduceFunction the JavaScript reduce function; must not be null or empty
     * @return a cold {@code Flux} that, on subscription, emits each result document, then completes
     * @throws IllegalArgumentException if {@code mapFunction} is null or empty, or if {@code reduceFunction} is null or empty
     * @deprecated Map-reduce is deprecated in MongoDB 5.0+. Use {@link #aggregate(List)} instead.
     * @see #aggregate(List)
     */
    @Deprecated
    public Flux<Document> mapReduce(final String mapFunction, final String reduceFunction) throws IllegalArgumentException {
        return mapReduce(mapFunction, reduceFunction, Document.class);
    }

    /**
     * Executes a map-reduce operation returning results as a specific type.
     *
     * <p>Performs a server-side map-reduce using the supplied JavaScript functions, decoding each
     * output document to {@code rowType} via the framework's row-conversion path. See
     * {@link #mapReduce(String, String)} for deprecation status.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * String mapFunction = "function() { emit(this.category, this.amount); }";
     * String reduceFunction = "function(key, values) { return Array.sum(values); }";
     * Flux<CategoryTotal> totals = executor.mapReduce(mapFunction, reduceFunction, CategoryTotal.class);
     * }</pre>
     *
     * <p>After subscription, the returned publisher signals a {@link MongoException} if the MongoDB map-reduce command fails.
     * Document decoding or result conversion failures are also signalled through the publisher.</p>
     *
     * @param <T> the type of the map-reduce results
     * @param mapFunction the JavaScript map function; must not be null or empty
     * @param reduceFunction the JavaScript reduce function; must not be null or empty
     * @param rowType the class to deserialize results into; must not be null ({@link Document}, {@code Map},
     *                {@code Object} or {@link Bson} receive the result documents themselves)
     * @return a cold {@code Flux} that, on subscription, emits each result document decoded as
     *         {@code T}, then completes
     * @throws IllegalArgumentException if {@code mapFunction} is null or empty, or if {@code reduceFunction} is null or empty, or if {@code
     *         rowType} is null
     * @deprecated Map-reduce is deprecated in MongoDB 5.0+. Use {@link #aggregate(List, Class)} instead.
     */
    @Deprecated
    @SuppressWarnings("unchecked")
    public <T> Flux<T> mapReduce(final String mapFunction, final String reduceFunction, final Class<T> rowType) throws IllegalArgumentException {
        N.checkArgNotEmpty(mapFunction, cs.mapFunction);
        N.checkArgNotEmpty(reduceFunction, cs.reduceFunction);
        N.checkArgNotNull(rowType, cs.rowType);

        final Flux<Document> flux = Flux.from(coll.mapReduce(mapFunction, reduceFunction, Document.class));
        return rowType.isAssignableFrom(Document.class) ? (Flux<T>) flux : flux.mapNotNull(toEntity(rowType));
    }

}
