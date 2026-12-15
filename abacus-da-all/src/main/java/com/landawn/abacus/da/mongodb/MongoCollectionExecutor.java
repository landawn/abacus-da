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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.TimeZone;
import java.util.concurrent.atomic.AtomicReference;

import org.bson.BsonDocument;
import org.bson.BsonInvalidOperationException;
import org.bson.Document;
import org.bson.codecs.configuration.CodecConfigurationException;
import org.bson.conversions.Bson;
import org.bson.types.ObjectId;

import com.landawn.abacus.annotation.Beta;
import com.landawn.abacus.da.cs;
import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.logging.LoggerFactory;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Fn;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.RowDataset;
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
import com.landawn.abacus.util.function.Function;
import com.landawn.abacus.util.function.ToBooleanFunction;
import com.landawn.abacus.util.function.ToByteFunction;
import com.landawn.abacus.util.function.ToCharFunction;
import com.landawn.abacus.util.function.ToDoubleFunction;
import com.landawn.abacus.util.function.ToFloatFunction;
import com.landawn.abacus.util.function.ToIntFunction;
import com.landawn.abacus.util.function.ToLongFunction;
import com.landawn.abacus.util.function.ToShortFunction;
import com.landawn.abacus.util.stream.Stream;
import com.mongodb.BasicDBObject;
import com.mongodb.MongoBulkWriteException;
import com.mongodb.MongoException;
import com.mongodb.MongoWriteException;
import com.mongodb.bulk.BulkWriteResult;
import com.mongodb.client.ChangeStreamIterable;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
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

/**
 * Comprehensive MongoDB collection executor providing high-level CRUD operations, aggregation pipelines, and advanced query capabilities.
 *
 * <p>This class serves as the primary interface for MongoDB collection operations, offering a rich set of methods
 * for document manipulation, querying and bulk operations. It wraps the MongoDB Java driver's
 * {@code MongoCollection} to provide enhanced functionality, type safety, and convenient utility methods.</p>
 *
 * <h2>Key Features</h2>
 * <h3>Core Capabilities:</h3>
 * <ul>
 *   <li><strong>CRUD Operations:</strong> Complete create, read, update, delete functionality with flexible options</li>
 *   <li><strong>Query Builder Support:</strong> Integration with MongoDB's filter, projection, and sort builders</li>
 *   <li><strong>Aggregation Framework:</strong> Full support for MongoDB's aggregation pipeline operations</li>
 *   <li><strong>Bulk Operations:</strong> Efficient batch processing with ordered and unordered bulk writes</li>
 *   <li><strong>Change Streams:</strong> Real-time monitoring of collection changes via {@code watch} operations</li>
 *   <li><strong>Distinct &amp; Grouping:</strong> Convenience methods for distinct values and group-by counting</li>
 *   <li><strong>Atomic Find-And-Modify:</strong> Find-and-update, find-and-replace, and find-and-delete operations</li>
 *   <li><strong>Async Bridge:</strong> Obtain a non-blocking view via {@link #async()}</li>
 * </ul>
 *
 * <h3>Thread Safety:</h3>
 * <p>This class is thread-safe. All operations can be called concurrently from multiple threads without
 * external synchronization. The underlying MongoDB driver handles connection pooling and thread safety.</p>
 *
 * <h3>Performance Considerations:</h3>
 * <ul>
 *   <li>Use bulk operations for multiple document writes to minimize network round-trips</li>
 *   <li>Create appropriate indexes for frequently queried fields to optimize query performance</li>
 *   <li>Use projection to limit returned fields and reduce network bandwidth</li>
 *   <li>Consider read preferences for replica set deployments to balance load</li>
 *   <li>Use aggregation pipelines for complex data processing to leverage server-side computation</li>
 * </ul>
 *
 * <h3>Error Handling:</h3>
 * <p>Methods that execute MongoDB commands or open cursors may throw {@code MongoException} and its subclasses.
 * Common exceptions include:</p>
 * <ul>
 *   <li>{@code MongoWriteException} - For write operation failures</li>
 *   <li>{@code MongoQueryException} - For query syntax or execution errors</li>
 *   <li>{@code MongoTimeoutException} - For operation timeouts</li>
 *   <li>{@code MongoSecurityException} - For authentication/authorization failures</li>
 * </ul>
 *
 * <p><b>Usage Examples:</b></p>
 * <pre>{@code
 * MongoCollectionExecutor executor = mongoDB.collectionExecutor("users");
 *
 * // Basic CRUD operations:
 * Document user = new Document("name", "John").append("age", 30);
 * executor.insertOne(user);
 *
 * List<Document> results = executor.stream(Filters.gte("age", 18)).toList();
 * executor.updateMany(Filters.eq("active", false), Updates.set("status", "inactive"));
 * executor.deleteOne("507f1f77bcf86cd799439011");
 *
 * // Aggregation pipeline:
 * List<Document> aggregated = executor.aggregate(Arrays.asList(
 *     Aggregates.match(Filters.eq("status", "active")),
 *     Aggregates.group("$department", Accumulators.sum("count", 1)),
 *     Aggregates.sort(Sorts.descending("count"))
 * )).toList();
 *
 * // Bulk operations:
 * List<WriteModel<Document>> operations = Arrays.asList(
 *     new InsertOneModel<>(doc1),
 *     new UpdateOneModel<>(filter, update),
 *     new DeleteOneModel<>(deleteFilter)
 * );
 * BulkWriteResult result = executor.bulkWrite(operations);
 * }</pre>
 *
 * <p><b>Naming convention:</b> this executor uses a <i>hybrid</i> vocabulary. <b>Reads</b> follow the
 * abacus "house" style ({@code get}/{@code gett}, {@code findFirst}, {@code list}, {@code query}
 * returning a {@code Dataset}, {@code stream}, {@code exists}, {@code count}, {@code queryForXxx}),
 * while <b>writes</b> mirror the MongoDB driver ({@code insertOne}/{@code insertMany},
 * {@code updateOne}/{@code updateMany}, {@code replaceOne}, {@code deleteOne}/{@code deleteMany},
 * {@code findOneAndXxx}), plus the abacus-style bulk helpers {@code bulkInsert}/{@code bulkWrite}.</p>
 *
 * <p><b>Field names:</b> filters, sorts, projections, {@code selectPropNames} and {@code propName} name stored document fields,
 * not bean properties. An entity's {@code String} or {@link ObjectId} id property (typed so by the entity class, which may
 * bind the type variable of an id declared by a generic superclass) is stored as {@code _id} (a 24-hex-digit
 * {@code String} as an {@link ObjectId}; see {@link MongoDBBase#toDocument(Object)}), so it is queried as {@code "_id"}:
 * {@code Filters.eq("id", ...)} matches nothing, and {@code queryForSingleValue("id", ...)} reads {@code null} from a matched document.</p>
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
 * <p>A rejected document, and a value that cannot be converted to {@code rowType}, fail the query with
 * {@link IllegalArgumentException} once the documents are fetched, except that a number outside the range of a numeric BSON
 * value class (such as {@code 1L << 40} or {@code 1e20} read as a {@code BsonInt32}, or {@code 1e30} as a {@code BsonInt64})
 * fails with {@link ArithmeticException}.</p>
 *
 * @see MongoCollection
 * @see Document
 * @see Bson
 * @see com.mongodb.client.model.Filters
 * @see com.mongodb.client.model.Projections
 * @see com.mongodb.client.model.Sorts
 * @see com.mongodb.client.model.Updates
 * @see com.mongodb.client.model.Aggregates
 * @see <a href="https://www.mongodb.com/docs/drivers/java/sync/current/fundamentals/builders/">Simplify your Code with Builders</a>
 * @see <a href="https://www.mongodb.com/docs/drivers/java/sync/current/">MongoDB Java Driver</a>
 */
public final class MongoCollectionExecutor {

    private static final Logger logger = LoggerFactory.getLogger(MongoCollectionExecutor.class);

    static final String _$ = "$";

    static final String _$SET = "$set";

    static final String _$EXPR = "$expr";

    static final String _$LITERAL = "$literal";

    static final String _$GROUP = "$group";

    static final String _$SUM = "$sum";

    static final String _COUNT = MongoDBBase.GROUP_COUNT_FIELD;

    private final MongoCollection<Document> coll;

    private final AsyncMongoCollectionExecutor asyncCollExecutor;

    /**
     * Package-private constructor used by {@link MongoDB#collectionExecutor(MongoCollection)} and friends.
     *
     * <p>Instances are not intended to be created directly by user code; obtain one from the parent
     * {@link MongoDB} instance instead.</p>
     *
     * @param coll the underlying MongoDB collection to operate on
     * @param asyncExecutor the executor used by the associated {@link AsyncMongoCollectionExecutor}
     *        for non-blocking calls
     * @throws IllegalArgumentException if {@code coll} or {@code asyncExecutor} is null
     */
    MongoCollectionExecutor(final MongoCollection<Document> coll, final AsyncExecutor asyncExecutor) {
        this.coll = N.checkArgNotNull(coll, cs.coll);
        asyncCollExecutor = new AsyncMongoCollectionExecutor(this, asyncExecutor);
    }

    /**
     * Returns the underlying MongoDB collection instance for advanced operations.
     *
     * <p>This method provides direct access to the native MongoDB Java driver's {@code MongoCollection}
     * for operations not exposed by this executor or when you need fine-grained control over
     * MongoDB driver features like read preferences, write concerns, or custom codecs.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * MongoCollection<Document> collection = executor.coll();      // never null; same instance every call
     * collection.withWriteConcern(WriteConcern.MAJORITY).insertOne(document); // document inserted with majority write concern
     * }</pre>
     *
     * @return the underlying MongoCollection instance
     * @see MongoCollection
     */
    public MongoCollection<Document> coll() {
        return coll;
    }

    /**
     * Returns an asynchronous version of this executor for non-blocking operations.
     *
     * <p>The async executor mirrors this synchronous executor's operations (every public read and write method of this class,
     * including the whole-collection {@code stream()}/{@code stream(Class)} and the typed {@code groupBy}/{@code groupByAndCount}
     * overloads, has an async counterpart of the same name and parameters) but returns {@code ContinuableFuture} instances,
     * enabling non-blocking execution and reactive programming patterns.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncMongoCollectionExecutor asyncExecutor = executor.async(); // never null; shared async view of this executor
     * ContinuableFuture<List<Document>> future = asyncExecutor.list(Filters.eq("status", "active"));
     * }</pre>
     *
     * @return an AsyncMongoCollectionExecutor for asynchronous operations
     * @see AsyncMongoCollectionExecutor
     * @see com.landawn.abacus.util.ContinuableFuture
     */
    public AsyncMongoCollectionExecutor async() {
        return asyncCollExecutor;
    }

    /**
     * Checks if a document exists in the collection by its ObjectId string representation (blocking operation).
     *
     * <p>This method performs an efficient existence check using MongoDB's count operation
     * with a limit of 1. The string must be a valid 24-character hexadecimal ObjectId.</p>
     *
     * <p><b>Note:</b> This method performs a blocking operation. For non-blocking operations, use {@link #async()}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * if (executor.exists("507f1f77bcf86cd799439011")) {                                          // returns true only when a document with that _id exists
     *     executor.updateOne("507f1f77bcf86cd799439011", Updates.set("lastSeen", new Date()));    // returns an UpdateResult
     * }
     *
     * executor.exists("");   // throws IllegalArgumentException (empty objectId)
     * executor.exists((String) null); // throws IllegalArgumentException (null objectId)
     * }</pre>
     *
     * @param objectId the string representation of the ObjectId to check for existence
     * @return {@code true} if a document with the specified ObjectId exists, {@code false} otherwise
     * @throws IllegalArgumentException if {@code objectId} is null or is not a 24-character hexadecimal ObjectId
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see #exists(ObjectId)
     * @see #exists(Bson)
     * @see #async()
     */
    public boolean exists(final String objectId) throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        return exists(createObjectId(objectId));
    }

    /**
     * Checks if a document exists in the collection by its ObjectId.
     *
     * <p>This method provides efficient document existence checking using the native ObjectId type.
     * It performs a count operation with a limit of 1 to minimize resource usage.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ObjectId oid = new ObjectId();
     * boolean exists = executor.exists(oid); // true if a document with _id == oid exists, false otherwise
     * }</pre>
     *
     * @param objectId the ObjectId to check for existence
     * @return {@code true} if a document with the specified ObjectId exists, {@code false} otherwise
     * @throws IllegalArgumentException if {@code objectId} is null
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see ObjectId
     * @see #exists(String)
     */
    public boolean exists(final ObjectId objectId) throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        return exists(MongoDBBase.objectIdToFilter(objectId));
    }

    /**
     * Checks if any documents exist in the collection matching the specified filter.
     *
     * <p>This method performs an efficient existence check using a count operation with a limit of 1.
     * It's more efficient than using {@code find().limit(1)} when you only need to know if matching
     * documents exist without retrieving them.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * boolean hasActiveUsers = executor.exists(Filters.eq("status", "active"));                  // true if at least one match
     * boolean hasRecentUsers = executor.exists(Filters.gte("createdAt", Dates.parseToJUDate("2023-01-01"))); // true if any match
     * executor.exists((Bson) null);                                                              // throws IllegalArgumentException (filter must not be null)
     * }</pre>
     *
     * @param filter the query filter to match documents against (must not be null)
     * @return {@code true} if any documents match the filter, {@code false} otherwise
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see com.mongodb.client.model.Filters
     */
    public boolean exists(final Bson filter) throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        return count(filter, new CountOptions().limit(1)) > 0;
    }

    /**
     * Returns the total number of documents in the collection (blocking operation).
     *
     * <p>This method counts all documents in the collection without applying any filters.
     * For large collections, consider using {@link #estimatedDocumentCount()} for better
     * performance when exact counts are not required.</p>
     *
     * <p><b>Note:</b> This method performs a blocking operation. For non-blocking operations, use {@link #async()}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * long totalUsers = executor.count(); // total document count, e.g. 100 (0 for an empty collection)
     * System.out.println("Total users: " + totalUsers);
     * }</pre>
     *
     * @return the total number of documents in the collection
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see #count(Bson)
     * @see #estimatedDocumentCount()
     * @see #async()
     */
    public long count() throws IllegalStateException, MongoException {
        return coll.countDocuments();
    }

    /**
     * Returns the number of documents in the collection matching the specified filter.
     *
     * <p>This method performs a precise count of documents matching the given filter criteria.
     * The count operation respects any read preference settings configured on the collection.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * long activeUsers = executor.count(Filters.eq("status", "active"));         // number of matching documents (0 if none)
     * long adultUsers = executor.count(Document.parse("{age: {$gte: 18}}"));     // number of matching documents
     * executor.count((Bson) null);                                               // throws IllegalArgumentException (use count() for an unfiltered count)
     * }</pre>
     *
     * @param filter the query filter to count matching documents (must not be null; use {@link #count()}
     *               for an unfiltered count)
     * @return the number of documents matching the filter
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see com.mongodb.client.model.Filters
     * @see #count(Bson, CountOptions)
     */
    public long count(final Bson filter) throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        N.checkArgNotNull(filter, cs.filter);

        return coll.countDocuments(filter);
    }

    /**
     * Returns the number of documents matching the filter with additional count options.
     *
     * <p>This method provides fine-grained control over the count operation through {@code CountOptions},
     * allowing specification of limits, skips, hints, and other count-specific parameters.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * CountOptions options = new CountOptions().limit(1000);
     * long limitedCount = executor.count(Filters.exists("email"), options); // at most 1000 (capped by the limit)
     * long plainCount = executor.count(Filters.exists("email"), null);      // null options -> behaves like count(filter)
     * }</pre>
     *
     * @param filter the query filter to count matching documents (must not be null; use {@link #count()}
     *               for an unfiltered count)
     * @param options additional options for the count operation (null uses defaults)
     * @return the number of documents matching the filter within the specified constraints
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see CountOptions
     * @see com.mongodb.client.model.Filters
     */
    public long count(final Bson filter, final CountOptions options)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        N.checkArgNotNull(filter, cs.filter);

        if (options == null) {
            return coll.countDocuments(filter);
        } else {
            return coll.countDocuments(filter, options);
        }
    }

    /**
     * Returns an estimate of the number of documents in the collection based on collection metadata.
     *
     * <p>This method provides a fast approximation of document count using collection statistics
     * rather than scanning all documents. It's significantly faster than {@code count()} for large
     * collections but may be less accurate, especially after recent write operations.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * long approxUserCount = executor.estimatedDocumentCount(); // fast metadata-based estimate, e.g. ~1000
     * System.out.println("Approximately " + approxUserCount + " users");
     * }</pre>
     *
     * @return an estimated count of documents in the collection
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see MongoCollection#estimatedDocumentCount()
     * @see #count()
     */
    public long estimatedDocumentCount() throws IllegalStateException, MongoException {
        return coll.estimatedDocumentCount();
    }

    /**
     * Returns an estimated document count with additional options for controlling the estimation process.
     *
     * <p>This method allows customization of the estimation operation through {@code EstimatedDocumentCountOptions},
     * namely a server-side time limit ({@code maxTime}) and a command comment. Read preference is configured
     * on the underlying collection, not on {@code EstimatedDocumentCountOptions}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * EstimatedDocumentCountOptions options = new EstimatedDocumentCountOptions()
     *     .maxTime(5, TimeUnit.SECONDS);
     * long estimate = executor.estimatedDocumentCount(options); // estimated count, computed within the 5s limit
     * }</pre>
     *
     * @param options configuration options for the estimation operation; may be null (default options)
     * @return an estimated count of documents in the collection
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see EstimatedDocumentCountOptions
     * @see MongoCollection#estimatedDocumentCount(EstimatedDocumentCountOptions)
     */
    public long estimatedDocumentCount(final EstimatedDocumentCountOptions options) throws IllegalStateException, MongoException {
        if (options == null) {
            return coll.estimatedDocumentCount();
        } else {
            return coll.estimatedDocumentCount(options);
        }
    }

    /**
     * Retrieves a document by its ObjectId string representation.
     *
     * <p>This method performs a find operation using the provided ObjectId string to locate
     * a single document. The ObjectId string must be a valid 24-character hexadecimal representation.</p>
     *
     * <p>For the nullable counterpart that returns the document directly (or {@code null} when not
     * found) instead of an {@link Optional}, use {@link #gett(String)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Optional<Document> user = executor.get("507f1f77bcf86cd799439011"); // present if found, Optional.empty() if not
     * user.ifPresent(doc -> System.out.println("Found user: " + doc.getString("name")));
     * executor.get(""); // throws IllegalArgumentException (empty objectId)
     * }</pre>
     *
     * @param objectId the string representation of the ObjectId to search for
     * @return an Optional containing the document if found, or empty if not found
     * @throws IllegalArgumentException if {@code objectId} is null or is not a 24-character hexadecimal ObjectId
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see Optional
     * @see #get(ObjectId)
     * @see #gett(String)
     */
    public Optional<Document> get(final String objectId) throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        return get(createObjectId(objectId));
    }

    /**
     * Retrieves a document by its ObjectId.
     *
     * <p>This method performs a find operation using the native ObjectId type to locate
     * a single document in the collection efficiently.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ObjectId id = new ObjectId();
     * Optional<Document> result = executor.get(id); // present if a document with _id == id exists, else Optional.empty()
     * }</pre>
     *
     * @param objectId the ObjectId to search for
     * @return an Optional containing the document if found, or empty if not found
     * @throws IllegalArgumentException if {@code objectId} is null
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see ObjectId
     * @see Optional
     * @see #gett(ObjectId)
     */
    public Optional<Document> get(final ObjectId objectId) throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        return get(objectId, Document.class);
    }

    /**
     * Retrieves and converts a document by its ObjectId string with automatic type conversion.
     *
     * <p>This method combines document retrieval with automatic conversion to the specified target type.
     * It supports entity classes, Map types, and primitive types based on document structure.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Optional<User> user = executor.get("507f1f77bcf86cd799439011", User.class); // present (converted) if found, else empty
     * user.ifPresent(u -> System.out.println("User name: " + u.getName()));
     * }</pre>
     *
     * @param <T> the target type for the retrieved document
     * @param objectId the string representation of the ObjectId to search for
     * @param rowType the Class representing the target type for conversion
     * @return an Optional containing the converted object if found, or empty if not found
     * @throws IllegalArgumentException if {@code objectId} is null or is not a 24-character hexadecimal ObjectId, or if {@code rowType} is null, or
     *         if a returned document has multiple non-{@code _id} fields for a scalar result type or a value that cannot be converted to the requested type
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ArrayStoreException if the result type is a reference-array type and a returned document value converted to its component
     *         type is still not an instance of it (a value that cannot be converted to it fails with {@link IllegalArgumentException})
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean or map, or invoking a bean accessor, fails
     * @see #get(ObjectId, Class)
     * @see #gett(String, Class)
     */
    public <T> Optional<T> get(final String objectId, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, ArrayStoreException, RuntimeException {
        return get(createObjectId(objectId), rowType);
    }

    /**
     * Retrieves and converts a document by its ObjectId with automatic type conversion.
     *
     * <p>This method performs efficient document retrieval using the native ObjectId and converts
     * the result to the specified target type. It supports entity classes, collections, and primitive types.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ObjectId id = new ObjectId();
     * Optional<User> user = executor.get(id, User.class); // present (converted to User) if found, else Optional.empty()
     * }</pre>
     *
     * @param <T> the target type for the retrieved document
     * @param objectId the ObjectId to search for
     * @param rowType the Class representing the target type for conversion
     * @return an Optional containing the converted object if found, or empty if not found
     * @throws IllegalArgumentException if {@code objectId} is null, or if {@code rowType} is null, or if a returned document has multiple
     *         non-{@code _id} fields for a scalar result type or a value that cannot be converted to the requested type
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ArrayStoreException if the result type is a reference-array type and a returned document value converted to its component
     *         type is still not an instance of it (a value that cannot be converted to it fails with {@link IllegalArgumentException})
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean or map, or invoking a bean accessor, fails
     * @see #get(ObjectId, Collection, Class)
     * @see #gett(ObjectId, Class)
     */
    public <T> Optional<T> get(final ObjectId objectId, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, ArrayStoreException, RuntimeException {
        return get(objectId, null, rowType);
    }

    /**
     * Retrieves a document with field projection by ObjectId string and converts to the specified type.
     *
     * <p>This method combines document retrieval with field projection and type conversion. Only the specified
     * fields are retrieved from the database, reducing network bandwidth and improving performance for
     * documents with many fields.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<String> fields = Arrays.asList("name", "email", "createdAt");
     * Optional<User> partialUser = executor.get("507f1f77bcf86cd799439011", fields, User.class); // only the 3 fields populated; empty if not found
     * }</pre>
     *
     * @param <T> the target type for the retrieved document
     * @param objectId the string representation of the ObjectId to search for
     * @param selectPropNames collection of field names to include in the projection (null for all fields)
     * @param rowType the Class representing the target type for conversion
     * @return an Optional containing the converted object with projected fields, or empty if not found
     * @throws IllegalArgumentException if {@code objectId} is null or is not a 24-character hexadecimal ObjectId, or if {@code rowType}
     *         is null, or if a returned document has multiple non-{@code _id} fields for a scalar result type or a value that cannot be
     *         converted to the requested type, or if {@code selectPropNames} contains a null name (the driver rejects it while encoding
     *         the query, whatever {@code rowType} is)
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ArrayStoreException if the result type is a reference-array type and a returned document value converted to its component
     *         type is still not an instance of it (a value that cannot be converted to it fails with {@link IllegalArgumentException})
     * @throws ClassCastException if a dotted property path traverses a non-null value that is not a Document
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean or map, or invoking a bean accessor, fails
     * @see #get(ObjectId, Collection, Class)
     * @see #gett(String, Collection, Class)
     */
    public <T> Optional<T> get(final String objectId, final Collection<String> selectPropNames, final Class<T> rowType) throws IllegalArgumentException,
            CodecConfigurationException, IllegalStateException, MongoException, ArrayStoreException, ClassCastException, RuntimeException {
        return get(createObjectId(objectId), selectPropNames, rowType);
    }

    /**
     * Retrieves a document with field projection by ObjectId and converts to the specified type.
     *
     * <p>This method provides efficient document retrieval with projection using the native ObjectId.
     * Field projection reduces the amount of data transferred and can significantly improve performance
     * when working with documents containing many fields or large embedded objects.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<String> fields = Set.of("name", "email");
     * Optional<User> user = executor.get(id, fields, User.class); // present with only name/email populated, else Optional.empty()
     * }</pre>
     *
     * @param <T> the target type for the retrieved document
     * @param objectId the ObjectId to search for
     * @param selectPropNames collection of field names to include (null includes all fields)
     * @param rowType the Class representing the target type for conversion
     * @return an Optional containing the converted object with only the specified fields, or empty if not found
     * @throws IllegalArgumentException if {@code objectId} is null, or if {@code rowType} is null, or if a returned document has
     *         multiple non-{@code _id} fields for a scalar result type or a value that cannot be converted to the requested type, or if
     *         {@code selectPropNames} contains a null name (the driver rejects it while encoding the query, whatever {@code rowType} is)
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ArrayStoreException if the result type is a reference-array type and a returned document value converted to its component
     *         type is still not an instance of it (a value that cannot be converted to it fails with {@link IllegalArgumentException})
     * @throws ClassCastException if a dotted property path traverses a non-null value that is not a Document
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean or map, or invoking a bean accessor, fails
     * @see com.mongodb.client.model.Projections
     * @see #gett(ObjectId, Collection, Class)
     */
    public <T> Optional<T> get(final ObjectId objectId, final Collection<String> selectPropNames, final Class<T> rowType) throws IllegalArgumentException,
            CodecConfigurationException, IllegalStateException, MongoException, ArrayStoreException, ClassCastException, RuntimeException {
        return findFirst(selectPropNames, MongoDBBase.objectIdToFilter(objectId), null, rowType);
    }

    /**
     * Retrieves a document by its ObjectId string representation, returning null if not found.
     *
     * <p>This method is a convenience variant of {@link #get(String)} that returns {@code null} instead
     * of an empty Optional when the document is not found. Use this method when null checks are preferred
     * over Optional handling.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Document user = executor.gett("507f1f77bcf86cd799439011"); // the matching Document, or null if not found
     * if (user != null) {
     *     String name = user.getString("name");
     * }
     * executor.gett(""); // throws IllegalArgumentException (empty objectId)
     * }</pre>
     *
     * @param objectId the string representation of the ObjectId (24 hex characters)
     * @return the matching document, or {@code null} if not found
     * @throws IllegalArgumentException if {@code objectId} is null or is not a 24-character hexadecimal ObjectId
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see #get(String)
     * @see #gett(ObjectId)
     */
    public Document gett(final String objectId) throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        return gett(createObjectId(objectId));
    }

    /**
     * Retrieves a document by its ObjectId, returning null if not found.
     *
     * <p>This method is a convenience variant of {@link #get(ObjectId)} that returns {@code null} instead
     * of an empty Optional when the document is not found. Use this method when null checks are preferred
     * over Optional handling.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ObjectId id = new ObjectId();
     * Document doc = executor.gett(id); // the matching Document, or null if no document has _id == id
     * if (doc != null) {
     *     processDocument(doc);
     * }
     * }</pre>
     *
     * @param objectId the ObjectId to search for
     * @return the matching document, or {@code null} if not found
     * @throws IllegalArgumentException if {@code objectId} is null
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see #get(ObjectId)
     * @see #gett(String)
     */
    public Document gett(final ObjectId objectId) throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        return gett(objectId, Document.class);
    }

    /**
     * Retrieves and converts a document by its ObjectId string, returning null if not found.
     *
     * <p>This method combines document retrieval with automatic type conversion, returning {@code null}
     * instead of an empty Optional when no matching document exists. It supports entity classes,
     * Map types, and primitive types based on the document structure.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * User user = executor.gett("507f1f77bcf86cd799439011", User.class); // the document converted to User, or null if not found
     * if (user != null) {
     *     sendWelcomeEmail(user.getEmail());
     * }
     * }</pre>
     *
     * @param <T> the target type for the retrieved document
     * @param objectId the string representation of the ObjectId (24 hex characters)
     * @param rowType the Class representing the target type for conversion
     * @return the matching document converted to the specified type, or {@code null} if not found
     * @throws IllegalArgumentException if {@code objectId} is null or is not a 24-character hexadecimal ObjectId, or if {@code rowType} is null, or
     *         if a returned document has multiple non-{@code _id} fields for a scalar result type or a value that cannot be converted to the requested type
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ArrayStoreException if the result type is a reference-array type and a returned document value converted to its component
     *         type is still not an instance of it (a value that cannot be converted to it fails with {@link IllegalArgumentException})
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean or map, or invoking a bean accessor, fails
     * @see #get(String, Class)
     * @see #gett(ObjectId, Class)
     */
    public <T> T gett(final String objectId, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, ArrayStoreException, RuntimeException {
        return gett(createObjectId(objectId), rowType);
    }

    /**
     * Retrieves and converts a document by its ObjectId, returning null if not found.
     *
     * <p>This method performs efficient document retrieval using the native ObjectId and converts
     * the result to the specified target type. Returns {@code null} instead of an empty Optional
     * when no matching document exists.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ObjectId id = new ObjectId();
     * User user = executor.gett(id, User.class); // the document converted to User, or null if no document has _id == id
     * if (user != null) {
     *     System.out.println("Found: " + user.getName());
     * }
     * }</pre>
     *
     * @param <T> the target type for the retrieved document
     * @param objectId the ObjectId to search for
     * @param rowType the Class representing the target type for conversion
     * @return the matching document converted to the specified type, or {@code null} if not found
     * @throws IllegalArgumentException if {@code objectId} is null, or if {@code rowType} is null, or if a returned document has multiple
     *         non-{@code _id} fields for a scalar result type or a value that cannot be converted to the requested type
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ArrayStoreException if the result type is a reference-array type and a returned document value converted to its component
     *         type is still not an instance of it (a value that cannot be converted to it fails with {@link IllegalArgumentException})
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean or map, or invoking a bean accessor, fails
     * @see #get(ObjectId, Class)
     * @see #gett(String, Class)
     */
    public <T> T gett(final ObjectId objectId, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, ArrayStoreException, RuntimeException {
        return gett(objectId, null, rowType);
    }

    /**
     * Retrieves a document with field projection by ObjectId string, returning null if not found.
     *
     * <p>This method combines document retrieval with field projection and type conversion, returning
     * {@code null} instead of an empty Optional when no matching document exists. Only the specified
     * fields are retrieved from the database, reducing network bandwidth and improving performance.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<String> fields = Arrays.asList("name", "email", "department");
     * User partialUser = executor.gett("507f1f77bcf86cd799439011", fields, User.class); // only the 3 fields populated, or null if not found
     * if (partialUser != null) {
     *     System.out.println("User department: " + partialUser.getDepartment());
     * }
     * }</pre>
     *
     * @param <T> the target type for the retrieved document
     * @param objectId the string representation of the ObjectId (24 hex characters)
     * @param selectPropNames collection of field names to include in the projection (null for all fields)
     * @param rowType the Class representing the target type for conversion
     * @return the matching document with projected fields converted to the specified type, or {@code null} if not found
     * @throws IllegalArgumentException if {@code objectId} is null or is not a 24-character hexadecimal ObjectId, or if {@code rowType}
     *         is null, or if a returned document has multiple non-{@code _id} fields for a scalar result type or a value that cannot be
     *         converted to the requested type, or if {@code selectPropNames} contains a null name (the driver rejects it while encoding
     *         the query, whatever {@code rowType} is)
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ArrayStoreException if the result type is a reference-array type and a returned document value converted to its component
     *         type is still not an instance of it (a value that cannot be converted to it fails with {@link IllegalArgumentException})
     * @throws ClassCastException if a dotted property path traverses a non-null value that is not a Document
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean or map, or invoking a bean accessor, fails
     * @see #get(String, Collection, Class)
     * @see #gett(ObjectId, Collection, Class)
     */
    public <T> T gett(final String objectId, final Collection<String> selectPropNames, final Class<T> rowType) throws IllegalArgumentException,
            CodecConfigurationException, IllegalStateException, MongoException, ArrayStoreException, ClassCastException, RuntimeException {
        return gett(createObjectId(objectId), selectPropNames, rowType);
    }

    /**
     * Retrieves a document with field projection by ObjectId, returning null if not found.
     *
     * <p>This method provides efficient document retrieval with projection using the native ObjectId,
     * returning {@code null} instead of an empty Optional when no matching document exists. Field
     * projection reduces the amount of data transferred and can significantly improve performance
     * when working with documents containing many fields or large embedded objects.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ObjectId id = new ObjectId();
     * Collection<String> fields = Set.of("name", "email");
     * User user = executor.gett(id, fields, User.class); // only name/email populated, or null if no document has _id == id
     * if (user != null) {
     *     sendEmail(user.getEmail());
     * }
     * }</pre>
     *
     * @param <T> the target type for the retrieved document
     * @param objectId the ObjectId to search for
     * @param selectPropNames collection of field names to include in the projection (null for all fields)
     * @param rowType the Class representing the target type for conversion
     * @return the matching document with projected fields converted to the specified type, or {@code null} if not found
     * @throws IllegalArgumentException if {@code objectId} is null, or if {@code rowType} is null, or if a returned document has
     *         multiple non-{@code _id} fields for a scalar result type or a value that cannot be converted to the requested type, or if
     *         {@code selectPropNames} contains a null name (the driver rejects it while encoding the query, whatever {@code rowType} is)
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ArrayStoreException if the result type is a reference-array type and a returned document value converted to its component
     *         type is still not an instance of it (a value that cannot be converted to it fails with {@link IllegalArgumentException})
     * @throws ClassCastException if a dotted property path traverses a non-null value that is not a Document
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean or map, or invoking a bean accessor, fails
     * @see #get(ObjectId, Collection, Class)
     * @see com.mongodb.client.model.Projections
     */
    public <T> T gett(final ObjectId objectId, final Collection<String> selectPropNames, final Class<T> rowType) throws IllegalArgumentException,
            CodecConfigurationException, IllegalStateException, MongoException, ArrayStoreException, ClassCastException, RuntimeException {
        return findFirst(selectPropNames, MongoDBBase.objectIdToFilter(objectId), null, rowType).orElse(null);
    }

    /**
     * Finds the first document matching the specified filter criteria.
     *
     * <p>This method performs a find operation that returns at most one document matching the given
     * filter. It's equivalent to a find operation with a limit of 1. The result is wrapped in an
     * Optional to handle the case where no matching documents exist.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Optional<Document> user = executor.findFirst(Filters.eq("status", "active")); // first match, or Optional.empty() if none
     * user.ifPresent(doc -> processUser(doc));
     * }</pre>
     *
     * @param filter the query filter to match documents against (must not be null)
     * @return an Optional containing the first matching document, or empty if none found
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see Optional
     * @see Document
     * @see com.mongodb.client.model.Filters
     */
    public Optional<Document> findFirst(final Bson filter) throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        return findFirst(filter, Document.class);
    }

    /**
     * Finds the first document matching the filter with automatic type conversion.
     *
     * <p>This method performs a find operation that returns at most one document matching the given
     * filter, automatically converting the result to the specified type. It supports entity classes,
     * Map types, and primitive types based on document structure.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Optional<User> user = executor.findFirst(Filters.eq("status", "active"), User.class); // first match as User, or empty if none
     * user.ifPresent(u -> System.out.println("Found: " + u.getName()));
     * }</pre>
     *
     * @param <T> the target type for the retrieved document
     * @param filter the query filter to match documents against (must not be null)
     * @param rowType the Class representing the target type for conversion
     * @return an Optional containing the first matching converted object, or empty if none found
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null, or if a returned document has multiple non-{@code
     *         _id} fields for a scalar result type or a value that cannot be converted to the requested type
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ArrayStoreException if the result type is a reference-array type and a returned document value converted to its component
     *         type is still not an instance of it (a value that cannot be converted to it fails with {@link IllegalArgumentException})
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean or map, or invoking a bean accessor, fails
     * @see #findFirst(Collection, Bson, Class)
     */
    public <T> Optional<T> findFirst(final Bson filter, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, ArrayStoreException, RuntimeException {
        return findFirst(null, filter, rowType);
    }

    /**
     * Finds the first document matching the filter with field projection and type conversion.
     *
     * <p>This method combines document finding with field projection and automatic type conversion.
     * Only the specified fields are retrieved from the database, reducing network bandwidth and
     * improving performance. The result is converted to the specified target type.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<String> fields = Arrays.asList("name", "email", "status");
     * Optional<User> partialUser = executor.findFirst(fields,
     *     Filters.eq("department", "Engineering"), User.class); // first Engineering user (only the 3 fields), or empty if none
     * }</pre>
     *
     * @param <T> the target type for the retrieved document
     * @param selectPropNames collection of field names to include in the projection (null for all fields)
     * @param filter the query filter to match documents against (must not be null)
     * @param rowType the Class representing the target type for conversion
     * @return an Optional containing the first matching converted object with projected fields, or empty if none found
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null, or if a returned document has multiple
     *         non-{@code _id} fields for a scalar result type or a value that cannot be converted to the requested type, or if
     *         {@code selectPropNames} contains a null name (the driver rejects it while encoding the query, whatever {@code rowType} is)
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ArrayStoreException if the result type is a reference-array type and a returned document value converted to its component
     *         type is still not an instance of it (a value that cannot be converted to it fails with {@link IllegalArgumentException})
     * @throws ClassCastException if a dotted property path traverses a non-null value that is not a Document
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean or map, or invoking a bean accessor, fails
     * @see com.mongodb.client.model.Projections
     */
    public <T> Optional<T> findFirst(final Collection<String> selectPropNames, final Bson filter, final Class<T> rowType) throws IllegalArgumentException,
            CodecConfigurationException, IllegalStateException, MongoException, ArrayStoreException, ClassCastException, RuntimeException {
        return findFirst(selectPropNames, filter, null, rowType);
    }

    /**
     * Finds the first document matching the filter with field projection, sorting, and type conversion.
     *
     * <p>This method provides comprehensive document finding with field projection, sorting, and automatic
     * type conversion. The sort parameter determines which document is considered "first" when multiple
     * documents match the filter; only the specified fields are retrieved and the document is converted to the target type.
     * When exactly one field is selected (a repeated name, as in {@code ["a", "a"]}, counts as one field) for a scalar
     * {@code rowType} (a BSON value type such as {@link org.bson.types.Binary Binary},
     * {@link org.bson.types.Code Code} or {@link org.bson.types.Symbol Symbol} is scalar here too), that named field is converted
     * directly; a missing field yields {@link Optional#empty()} rather than converting MongoDB's implicit
     * {@code _id} projection. Result types that can directly hold a {@link Document} (such as
     * {@code Object} or {@link Bson}) receive the raw projected document, matching {@code list}/{@code stream}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<String> fields = Arrays.asList("name", "score", "createdAt");
     * Optional<Student> topStudent = executor.findFirst(fields,
     *     Filters.eq("active", true),
     *     Sorts.descending("score"),
     *     Student.class); // highest-scoring active student (sort decides "first"), or empty if none
     * }</pre>
     *
     * @param <T> the target type for the retrieved document
     * @param selectPropNames collection of field names to include in the projection (null for all fields)
     * @param filter the query filter to match documents against (must not be null)
     * @param sort the sort criteria for ordering results (null for no sorting)
     * @param rowType the Class representing the target type for conversion
     * @return an Optional containing the first matching sorted converted object with projected fields, or empty if none found
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null, or if a returned document has multiple
     *         non-{@code _id} fields for a scalar result type or a value that cannot be converted to the requested type, or if
     *         {@code selectPropNames} contains a null name (the driver rejects it while encoding the query, whatever {@code rowType} is)
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ArrayStoreException if the result type is a reference-array type and a returned document value converted to its component
     *         type is still not an instance of it (a value that cannot be converted to it fails with {@link IllegalArgumentException})
     * @throws ClassCastException if a dotted property path traverses a non-null value that is not a Document
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean or map, or invoking a bean accessor, fails
     * @see com.mongodb.client.model.Projections
     * @see com.mongodb.client.model.Sorts
     */
    public <T> Optional<T> findFirst(final Collection<String> selectPropNames, final Bson filter, final Bson sort, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, ArrayStoreException, ClassCastException,
            RuntimeException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        final FindIterable<Document> findIterable = query(selectPropNames, filter, sort, 0, 1);

        // Same short-circuit as list/stream: result types that can directly hold a Document
        // (Object, Bson, Map, Document) receive the raw projected document instead of the
        // single-value extraction below or readRow's scalar fallback.
        final T result = rowType.isAssignableFrom(Document.class) ? (T) findIterable.first() : toEntity(findIterable.first(), rowType, selectPropNames);

        return result == null ? (Optional<T>) Optional.empty() : Optional.of(result);
    }

    /**
     * Finds the first document matching the filter with BSON projection, sorting, and type conversion.
     *
     * <p>This method provides comprehensive document finding with BSON-based projection, sorting, and
     * automatic type conversion. BSON projection allows for more advanced field selection including
     * computed fields and array operations. Result types that can directly hold a {@link Document}
     * (such as {@code Object} or {@link Bson}) receive the raw projected document, matching
     * {@code list}/{@code stream}. For a single-value {@code rowType}, the document's sole non-{@code _id}
     * field is converted; a matched document that has only its {@code _id} (for example because it lacks the
     * projected field) has its {@code _id} converted instead. Use
     * {@link #findFirst(Collection, Bson, Bson, Class)} to get {@link Optional#empty()} in that case.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson projection = Projections.fields(
     *     Projections.include("name", "score"),
     *     Projections.excludeId()
     * );
     * Optional<Student> topStudent = executor.findFirst(projection,
     *     Filters.eq("active", true),
     *     Sorts.descending("score"),
     *     Student.class); // highest-scoring active student with _id excluded, or empty if none
     * }</pre>
     *
     * @param <T> the target type for the retrieved document
     * @param projection BSON projection specification for field selection (null for all fields)
     * @param filter the query filter to match documents against (must not be null)
     * @param sort the sort criteria for ordering results (null for no sorting)
     * @param rowType the Class representing the target type for conversion
     * @return an Optional containing the first matching sorted converted object with projected fields, or empty if none found
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null, or if a returned document has multiple non-{@code
     *         _id} fields for a scalar result type or a value that cannot be converted to the requested type
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ArrayStoreException if the result type is a reference-array type and a returned document value converted to its component
     *         type is still not an instance of it (a value that cannot be converted to it fails with {@link IllegalArgumentException})
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean or map, or invoking a bean accessor, fails
     * @see com.mongodb.client.model.Projections
     * @see com.mongodb.client.model.Sorts
     */
    public <T> Optional<T> findFirst(final Bson projection, final Bson filter, final Bson sort, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, ArrayStoreException, RuntimeException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        final FindIterable<Document> findIterable = executeQuery(projection, filter, sort, 0, 1);

        // Same short-circuit as list/stream: raw document for Document-assignable result types.
        final T result = rowType.isAssignableFrom(Document.class) ? (T) findIterable.first() : toEntity(findIterable, rowType);

        return result == null ? (Optional<T>) Optional.empty() : Optional.of(result);
    }

    /**
     * Retrieves all documents matching the specified filter as a list.
     *
     * <p>This method performs a find operation and returns all matching documents as a List of Document objects.
     * Use this method when you need to retrieve all matching documents at once. For large result sets,
     * consider using streaming operations or pagination to manage memory usage.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Document> activeUsers = executor.list(Filters.eq("status", "active")); // all matching docs; empty list (never null) if none
     * activeUsers.forEach(user -> processUser(user));
     * }</pre>
     *
     * @param filter the query filter to match documents against (must not be null)
     * @return a List containing all matching documents (empty list if none found)
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see Document
     * @see #stream(Bson)
     * @see com.mongodb.client.model.Filters
     */
    public List<Document> list(final Bson filter) throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        return list(filter, Document.class);
    }

    /**
     * Retrieves all documents matching the filter with automatic type conversion.
     *
     * <p>This method performs a find operation and returns all matching documents as a List of the specified type.
     * Each document is automatically converted to the target type. This provides type safety and eliminates
     * manual conversion code. An object-array or {@link Collection} {@code rowType} is read from each document's sole
     * non-{@code _id} field (a document with several is rejected), as described by
     * {@link #list(Collection, Bson, Bson, int, int, Class)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<User> activeUsers = executor.list(Filters.eq("status", "active"), User.class); // matching docs as User; empty list if none
     * activeUsers.forEach(user -> processUser(user));
     * }</pre>
     *
     * @param <T> the target type for the retrieved documents
     * @param filter the query filter to match documents against (must not be null)
     * @param rowType the Class representing the target type for conversion
     * @return a List containing all matching converted objects (empty list if none found)
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null, or if a returned document has multiple non-{@code
     *         _id} fields for a scalar, object-array or {@link Collection} result type, inconsistent scalar projection fields, or a value that cannot be converted to the requested type
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean or map, or invoking a bean accessor, fails
     * @see #list(Bson, int, int, Class)
     */
    public <T> List<T> list(final Bson filter, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, RuntimeException {
        return list(null, filter, rowType);
    }

    /**
     * Retrieves documents matching the filter with pagination and type conversion.
     *
     * <p>This method performs a find operation with pagination support, returning a specific range of
     * matching documents converted to the specified type. This is useful for implementing paginated
     * results and managing memory usage with large datasets. An object-array or {@link Collection} {@code rowType} is
     * read from each document's sole non-{@code _id} field (a document with several is rejected), as described by
     * {@link #list(Collection, Bson, Bson, int, int, Class)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Get second page of 20 active users:
     * List<User> page2Users = executor.list(
     *     Filters.eq("status", "active"), 20, 20, User.class); // up to 20 users after skipping the first 20
     * // executor.list(filter, -1, 20, User.class) -> throws IllegalArgumentException (negative offset)
     * }</pre>
     *
     * @param <T> the target type for the retrieved documents
     * @param filter the query filter to match documents against (must not be null)
     * @param offset the number of documents to skip (0-based)
     * @param count the maximum number of documents to return
     * @param rowType the Class representing the target type for conversion
     * @return a List containing the specified range of matching converted objects
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code offset} is negative, or if {@code count} is negative, or if {@code
     *         rowType} is null, or if a returned document has multiple non-{@code _id} fields for a scalar, object-array or {@link Collection} result type, inconsistent scalar projection
     *         fields, or a value that cannot be converted to the requested type
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean or map, or invoking a bean accessor, fails
     * @see #list(Collection, Bson, int, int, Class)
     */
    public <T> List<T> list(final Bson filter, final int offset, final int count, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, RuntimeException {
        return list(null, filter, offset, count, rowType);
    }

    /**
     * Retrieves all documents matching the filter with field projection and type conversion.
     *
     * <p>This method performs a find operation with field projection, returning all matching documents
     * converted to the specified type. Only the selected properties are retrieved from the database,
     * reducing network bandwidth and memory usage while providing type safety. A single field selected into a scalar
     * type and an object-array or {@link Collection} {@code rowType} are read as described by
     * {@link #list(Collection, Bson, Bson, int, int, Class)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<String> fields = Arrays.asList("name", "email");
     * List<User> users = executor.list(fields, Filters.eq("status", "active"), User.class); // matching users with only name/email; empty list if none
     * }</pre>
     *
     * @param <T> the target type for each document in the result list
     * @param selectPropNames collection of field names to include in projection (null for all fields)
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param rowType the target type for conversion of each document
     * @return a list of all matching documents converted to the specified type
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null, or if a returned document has multiple
     *         non-{@code _id} fields for a scalar, object-array or {@link Collection} result type, inconsistent scalar projection fields, or a value that cannot be
     *         converted to the requested type, or if {@code selectPropNames} contains a null name (the driver rejects it while encoding
     *         the query, whatever {@code rowType} is)
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ClassCastException if a dotted property path traverses a non-null value that is not a Document
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean or map, or invoking a bean accessor, fails
     * @see #list(Collection, Bson, int, int, Class)
     * @see #list(Collection, Bson, Bson, Class)
     */
    public <T> List<T> list(final Collection<String> selectPropNames, final Bson filter, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, ClassCastException, RuntimeException {
        return list(selectPropNames, filter, 0, Integer.MAX_VALUE, rowType);
    }

    /**
     * Retrieves a paginated list of documents with field projection, filtering, and type conversion.
     *
     * <p>This method combines field projection, filtering, and pagination to efficiently retrieve
     * a specific subset of matching documents. This is essential for implementing paginated UIs
     * while minimizing data transfer through projection. A single field selected into a scalar type and an object-array
     * or {@link Collection} {@code rowType} are read as described by {@link #list(Collection, Bson, Bson, int, int, Class)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<String> fields = Arrays.asList("name", "email", "createdAt");
     * List<User> page2Users = executor.list(fields, Filters.eq("status", "active"), 20, 20, User.class); // up to 20 users (skipping 20), only the 3 fields
     * }</pre>
     *
     * @param <T> the target type for each document in the result list
     * @param selectPropNames collection of field names to include in projection (null for all fields)
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param offset number of documents to skip from the beginning (0 for first page)
     * @param count maximum number of documents to return
     * @param rowType the target type for conversion of each document
     * @return a paginated list of matching documents converted to the specified type
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code offset} is negative, or if {@code count} is negative, or
     *         if {@code rowType} is null, or if a returned document has multiple non-{@code _id} fields for a scalar, object-array or
     *         {@link Collection} result type, inconsistent scalar projection fields, or a value that cannot be converted to the requested type, or if
     *         {@code selectPropNames} contains a null name and {@code count} is positive (the driver rejects it while encoding the query,
     *         whatever {@code rowType} is; a {@code count} of 0 sends no projection)
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ClassCastException if a dotted property path traverses a non-null value that is not a Document
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean or map, or invoking a bean accessor, fails
     * @see #list(Collection, Bson, Class)
     * @see #list(Collection, Bson, Bson, int, int, Class)
     */
    public <T> List<T> list(final Collection<String> selectPropNames, final Bson filter, final int offset, final int count, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, ClassCastException, RuntimeException {
        return list(selectPropNames, filter, null, offset, count, rowType);
    }

    /**
     * Retrieves all documents matching the filter with field projection, sorting, and type conversion.
     *
     * <p>This method combines filtering, field projection, and sorting to retrieve all matching
     * documents in a predictable order with only the selected fields. The sorting ensures consistent
     * result ordering, which is important for UI display and pagination consistency. A single field selected into a
     * scalar type and an object-array or {@link Collection} {@code rowType} are read as described by
     * {@link #list(Collection, Bson, Bson, int, int, Class)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<String> fields = Arrays.asList("title", "author", "publishedAt");
     * Bson sort = Sorts.descending("publishedAt");
     * List<Article> articles = executor.list(fields, Filters.eq("status", "published"), sort, Article.class); // all published articles, newest first; empty list if none
     * }</pre>
     *
     * @param <T> the target type for each document in the result list
     * @param selectPropNames collection of field names to include in projection (null for all fields)
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param sort BSON sort specification for result ordering (null for natural order)
     * @param rowType the target type for conversion of each document
     * @return a sorted list of all matching documents converted to the specified type
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null, or if a returned document has multiple
     *         non-{@code _id} fields for a scalar, object-array or {@link Collection} result type, inconsistent scalar projection fields, or a value that cannot be
     *         converted to the requested type, or if {@code selectPropNames} contains a null name (the driver rejects it while encoding
     *         the query, whatever {@code rowType} is)
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ClassCastException if a dotted property path traverses a non-null value that is not a Document
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean or map, or invoking a bean accessor, fails
     * @see #list(Collection, Bson, Class)
     * @see #list(Collection, Bson, Bson, int, int, Class)
     * @see com.mongodb.client.model.Sorts
     */
    public <T> List<T> list(final Collection<String> selectPropNames, final Bson filter, final Bson sort, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, ClassCastException, RuntimeException {
        return list(selectPropNames, filter, sort, 0, Integer.MAX_VALUE, rowType);
    }

    /**
     * Retrieves a list of documents with field projection, filtering, sorting, and pagination support.
     *
     * <p>This method provides comprehensive query capabilities including field selection (projection),
     * filtering criteria, result ordering, and result pagination. It's ideal for retrieving specific
     * data subsets efficiently while minimizing network bandwidth and memory usage through projection.
     * When exactly one field is selected (a repeated name, as in {@code ["a", "a"]}, counts as one field) into a scalar
     * type (a BSON value type such as {@link org.bson.types.Binary Binary},
     * {@link org.bson.types.Code Code} or {@link org.bson.types.Symbol Symbol} included), that requested value is extracted directly;
     * dotted paths such as {@code address.city} resolve the nested value, and a missing value becomes
     * {@code null} instead of being mistaken for MongoDB's implicitly projected {@code _id}.
     * Result types that can directly hold a {@link Document} (such as {@code Object} or {@link Bson})
     * continue to receive the raw projected document.</p>
     *
     * <p>An object-array or {@link Collection} {@code rowType} (such as {@code Object[]} or {@code List}) is read as
     * {@link MongoDBBase#toList(com.mongodb.client.MongoIterable, Class)} reads it: each document's sole non-{@code _id} field is
     * converted to it (a projected array field reads into a {@code List}), and a document with several non-{@code _id} fields is
     * rejected. Unlike for a single field selected into a scalar type, a document that has only its {@code _id} yields {@code null}
     * when another returned document has a non-{@code _id} field, but its converted {@code _id} when none does. {@code findFirst} and {@code stream}
     * instead return each document's field values positionally for such a type ({@code {_id: 7, a: 1}} as {@code [7, 1]}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<String> fields = Arrays.asList("name", "email");
     * Bson sort = Sorts.ascending("name");
     * List<User> users = executor.list(fields, Filters.eq("status", "active"), sort, 0, 10, User.class); // first 10 active users by name; empty list if none
     * }</pre>
     *
     * @param <T> the target type for each document in the result list
     * @param selectPropNames collection of field names to include in projection (null for all fields)
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param sort BSON sort specification for result ordering (null for natural order)
     * @param offset number of documents to skip from the beginning of results (0 for no offset)
     * @param count maximum number of documents to return (Integer.MAX_VALUE for all matching)
     * @param rowType an entity class with getter/setter method, <code>Map.class</code> or basic single value type (Primitive/String/Date...)
     * @return a list of documents converted to the specified type, may be empty but never null
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code offset} is negative, or if {@code count} is negative, or
     *         if {@code rowType} is null, or if a returned document has multiple non-{@code _id} fields for a scalar, object-array or
     *         {@link Collection} result type, inconsistent scalar projection fields, or a value that cannot be converted to the requested type, or if
     *         {@code selectPropNames} contains a null name and {@code count} is positive (the driver rejects it while encoding the query,
     *         whatever {@code rowType} is; a {@code count} of 0 sends no projection)
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ClassCastException if a dotted property path traverses a non-null value that is not a Document
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean or map, or invoking a bean accessor, fails
     * @see #list(Bson, Bson, Bson, int, int, Class)
     * @see com.mongodb.client.model.Filters
     * @see com.mongodb.client.model.Sorts
     */
    public <T> List<T> list(final Collection<String> selectPropNames, final Bson filter, final Bson sort, final int offset, final int count,
            final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, ClassCastException, RuntimeException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNegative(offset, cs.offset);
        N.checkArgNotNegative(count, cs.count);
        N.checkArgNotNull(rowType, cs.rowType);

        final FindIterable<Document> findIterable = query(selectPropNames, filter, sort, offset, count);

        if (!rowType.isAssignableFrom(Document.class) && isSingleValueType(rowType) && hasSingleUniquePropName(selectPropNames)) {
            // Convert each document as the cursor yields it instead of fetching all of them with into(...) first (which held
            // every Document and its value at once). Same per-row logic as toEntity(row, rowType, selectPropNames), hoisted.
            // A conversion failure is thrown only after the cursor is drained, so a later cursor failure still wins, as before.
            final Function<Document, T> rowMapper = singleFieldScalarMapper(selectPropNames.iterator().next(), rowType);
            List<T> result = new ArrayList<>();
            RuntimeException failure = null;

            // Closed with the interrupt status cleared (see MongoDBBase.closeCursor): an async cancel(true) otherwise leaves
            // the server cursor open until its idle timeout.
            try (MongoDBBase.CursorScope<Document> scope = new MongoDBBase.CursorScope<>(findIterable.iterator())) {
                final MongoCursor<Document> cursor = scope.cursor;

                while (cursor.hasNext()) {
                    final Document row = cursor.next();

                    if (failure == null) {
                        try {
                            result.add(rowMapper.apply(row));
                        } catch (final RuntimeException e) {
                            failure = e;
                            result = null;
                        }
                    }
                }
            }

            if (failure != null) {
                throw failure;
            }

            return result;
        }

        return MongoDBBase.toList(findIterable, rowType);
    }

    /**
     * Retrieves all matching documents with BSON projection, filtering, and sorting.
     *
     * <p>This method retrieves all documents matching the specified criteria without pagination.
     * It uses BSON projection for more advanced field selection capabilities compared to simple
     * property name collections. This is suitable when you need all matching results or when
     * the result set is expected to be manageable in size.</p>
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
     * type when no returned document has a non-{@code _id} field.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson projection = Projections.include("name", "email");
     * Bson sort = Sorts.ascending("name");
     * List<User> allActiveUsers = executor.list(projection, Filters.eq("status", "active"), sort, User.class); // all active users by name, only name/email; empty list if none
     * }</pre>
     *
     * @param <T> the target type for each document in the result list
     * @param projection BSON projection specification for field selection (null for all fields)
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param sort BSON sort specification for result ordering (null for natural order)
     * @param rowType an entity class with getter/setter method, <code>Map.class</code> or basic single value type (Primitive/String/Date...)
     * @return a list of all matching documents converted to the specified type, may be empty but never null
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null, or if a returned document has multiple non-{@code
     *         _id} fields for a scalar, object-array or {@link Collection} result type, inconsistent scalar projection fields, or a value that cannot be converted to the requested type
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean or map, or invoking a bean accessor, fails
     * @see #list(Bson, Bson, Bson, int, int, Class)
     * @see com.mongodb.client.model.Projections
     */
    public <T> List<T> list(final Bson projection, final Bson filter, final Bson sort, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, RuntimeException {
        return list(projection, filter, sort, 0, Integer.MAX_VALUE, rowType);
    }

    /**
     * Retrieves a list of documents with BSON projection, filtering, sorting, and pagination support.
     *
     * <p>This method provides the most comprehensive query capabilities using BSON objects for
     * projection, filtering, and sorting. It offers advanced projection features like computed fields,
     * array slicing, and conditional inclusions that are not available with simple field name collections.</p>
     *
     * <p>For a single-value {@code rowType}, each document's sole non-{@code _id} field is converted. A document
     * that has only its {@code _id} (for example because it lacks the projected field) yields {@code null} (the
     * primitive default, such as {@code 0}, for a primitive class token such as {@code int.class}) when another
     * returned document has the projected field, but its converted {@code _id} when none does. Use
     * {@link #list(Collection, Bson, Bson, int, int, Class)} to always get {@code null} for a missing field of a single-value
     * {@code rowType}. An object-array or {@link Collection} {@code rowType} is read the same way, from the sole
     * non-{@code _id} field (unlike {@code findFirst} and {@code stream}, which return each document's field values
     * positionally for such a type), but that advice does not apply to it: every {@code list} overload, the
     * {@link Collection}-selection ones included, yields an {@code _id}-only document's converted {@code _id} for such a
     * type when no returned document has a non-{@code _id} field.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson projection = Projections.fields(
     *     Projections.include("name", "email"),
     *     Projections.slice("tags", 5)
     * );
     * Bson filter = Filters.and(
     *     Filters.eq("status", "active"),
     *     Filters.gte("lastLogin", thirtyDaysAgo)
     * );
     * List<User> recentUsers = executor.list(projection, filter, Sorts.descending("lastLogin"), 0, 50, User.class); // up to 50 most-recent active users; empty list if none
     * }</pre>
     *
     * @param <T> the target type for each document in the result list
     * @param projection BSON projection specification for advanced field selection (null for all fields)
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param sort BSON sort specification for result ordering (null for natural order)
     * @param offset number of documents to skip from the beginning of results (0 for no offset)
     * @param count maximum number of documents to return (Integer.MAX_VALUE for all matching)
     * @param rowType an entity class with getter/setter method, <code>Map.class</code> or basic single value type (Primitive/String/Date...)
     * @return a list of documents converted to the specified type, may be empty but never null
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code offset} is negative, or if {@code count} is negative, or if {@code
     *         rowType} is null, or if a returned document has multiple non-{@code _id} fields for a scalar, object-array or {@link Collection} result type, inconsistent scalar projection
     *         fields, or a value that cannot be converted to the requested type
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean or map, or invoking a bean accessor, fails
     * @see com.mongodb.client.model.Projections
     * @see com.mongodb.client.model.Filters
     * @see com.mongodb.client.model.Sorts
     */
    public <T> List<T> list(final Bson projection, final Bson filter, final Bson sort, final int offset, final int count, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, RuntimeException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNegative(offset, cs.offset);
        N.checkArgNotNegative(count, cs.count);
        N.checkArgNotNull(rowType, cs.rowType);

        final FindIterable<Document> findIterable = executeQuery(projection, filter, sort, offset, count);

        return MongoDBBase.toList(findIterable, rowType);
    }

    /**
     * Executes a query and returns the value of {@code propName} from the first matching document as a boolean value.
     *
     * <p>Only the value of {@code propName} on the first matching document is read; any remaining documents
     * or fields are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code OptionalBoolean.empty()} is returned when no nonempty
     * document matches the filter. When a nonempty document is matched but has no field named {@code propName} (or
     * the stored value is BSON null), the underlying {@code Nullable.of(null)} is unboxed via
     * {@link ToBooleanFunction#UNBOX} to the primitive default {@code false}, so the returned
     * {@code OptionalBoolean} is <i>present</i> and holds {@code false}. Use
     * {@link #queryForSingleValue(String, Bson, Class)} with {@code Boolean.class} if you need to
     * distinguish a missing/null field from a real {@code false} value.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * OptionalBoolean isActive = executor.queryForBoolean("active", Filters.eq("userId", "u1")); // present (false for a missing/null field) if a doc matched; empty if none matched
     * if (isActive.orElse(false)) {
     *     // user is active
     * }
     * }</pre>
     *
     * @param propName the name of the field to retrieve the boolean value from
     * @param filter BSON filter criteria to match documents (must not be null)
     * @return a <i>present</i> {@code OptionalBoolean} holding the converted field value (or {@code false}
     *         for a missing/null field, or for empty or whitespace-only text) when a nonempty document is matched;
     *         {@code OptionalBoolean.empty()} when no nonempty document is found
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null, or if the selected field value cannot be
     *         converted to {@code Boolean} (for example an int64, double or {@code Decimal128} value, an int32 other than {@code 1}/{@code 0}/{@code -1},
     *         or text such as {@code "yes"} once its surrounding whitespace is ignored; see {@link MongoDBBase})
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ClassCastException if a dotted property path traverses a non-null value that is not a Document
     * @throws RuntimeException if a registered converter or type handler throws
     *         while converting the selected value
     * @see #queryForSingleValue(String, Bson, Class)
     */
    @Beta
    public OptionalBoolean queryForBoolean(final String propName, final Bson filter)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, ClassCastException, RuntimeException {
        return queryForSingleValue(propName, filter, Boolean.class).mapToBoolean(ToBooleanFunction.UNBOX);
    }

    /**
     * Executes a query and returns the value of {@code propName} from the first matching document as a char value.
     *
     * <p>Only the value of {@code propName} on the first matching document is read; any remaining documents
     * or fields are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code OptionalChar.empty()} is returned when no nonempty
     * document matches the filter. When a nonempty document is matched but has no field named {@code propName} (or
     * the stored value is BSON null), the underlying {@code Nullable.of(null)} is unboxed via
     * {@link ToCharFunction#UNBOX} to the primitive default {@code (char) 0}, so the returned
     * {@code OptionalChar} is <i>present</i> and holds {@code (char) 0}. Use
     * {@link #queryForSingleValue(String, Bson, Class)} with {@code Character.class} if you need to
     * distinguish a missing/null field from a real {@code (char) 0}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * OptionalChar grade = executor.queryForChar("grade", Filters.eq("studentId", "S12345")); // present ((char) 0 for a missing/null field) if a doc matched; empty if none
     * char letter = grade.orElse(' ');
     * }</pre>
     *
     * @param propName the name of the field to retrieve the character value from
     * @param filter BSON filter criteria to match documents (must not be null)
     * @return a <i>present</i> {@code OptionalChar} holding the converted field value (or {@code (char) 0}
     *         for a missing/null field) when a nonempty document is matched; {@code OptionalChar.empty()} when no
     *         nonempty document is found
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null, or if the selected field value cannot be
     *         converted to the requested value type
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ClassCastException if a dotted property path traverses a non-null value that is not a Document
     * @throws RuntimeException if a registered converter or type handler throws
     *         while converting the selected value
     * @see #queryForSingleValue(String, Bson, Class)
     */
    @Beta
    public OptionalChar queryForChar(final String propName, final Bson filter)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, ClassCastException, RuntimeException {
        return queryForSingleValue(propName, filter, Character.class).mapToChar(ToCharFunction.UNBOX);
    }

    /**
     * Executes a query and returns the value of {@code propName} from the first matching document as a byte value.
     *
     * <p>Only the value of {@code propName} on the first matching document is read; any remaining documents
     * or fields are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code OptionalByte.empty()} is returned when no nonempty
     * document matches the filter. When a nonempty document is matched but has no field named {@code propName} (or
     * the stored value is BSON null), the underlying {@code Nullable.of(null)} is unboxed via
     * {@link ToByteFunction#UNBOX} to the primitive default {@code (byte) 0}, so the returned
     * {@code OptionalByte} is <i>present</i> and holds {@code (byte) 0}. Use
     * {@link #queryForSingleValue(String, Bson, Class)} with {@code Byte.class} if you need to
     * distinguish a missing/null field from a real {@code 0}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * OptionalByte priority = executor.queryForByte("priority", Filters.eq("taskId", "TASK001")); // present ((byte) 0 for a missing/null field) if a doc matched; empty if none
     * byte level = priority.orElse((byte) 0);
     * }</pre>
     *
     * @param propName the name of the field to retrieve the byte value from
     * @param filter BSON filter criteria to match documents (must not be null)
     * @return a <i>present</i> {@code OptionalByte} holding the converted field value (or {@code (byte) 0}
     *         for a missing/null field) when a nonempty document is matched; {@code OptionalByte.empty()} when no
     *         nonempty document is found
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null, or if the selected field value cannot be
     *         converted to the requested value type
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ClassCastException if a dotted property path traverses a non-null value that is not a Document
     * @throws RuntimeException if numeric conversion overflows the target range, or a registered converter or type handler throws
     *         while converting the selected value
     * @see #queryForSingleValue(String, Bson, Class)
     */
    @Beta
    public OptionalByte queryForByte(final String propName, final Bson filter)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, ClassCastException, RuntimeException {
        return queryForSingleValue(propName, filter, Byte.class).mapToByte(ToByteFunction.UNBOX);
    }

    /**
     * Executes a query and returns the value of {@code propName} from the first matching document as a short value.
     *
     * <p>Only the value of {@code propName} on the first matching document is read; any remaining documents
     * or fields are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code OptionalShort.empty()} is returned when no nonempty
     * document matches the filter. When a nonempty document is matched but has no field named {@code propName} (or
     * the stored value is BSON null), the underlying {@code Nullable.of(null)} is unboxed via
     * {@link ToShortFunction#UNBOX} to the primitive default {@code (short) 0}, so the returned
     * {@code OptionalShort} is <i>present</i> and holds {@code (short) 0}. Use
     * {@link #queryForSingleValue(String, Bson, Class)} with {@code Short.class} if you need to
     * distinguish a missing/null field from a real {@code 0}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * OptionalShort stock = executor.queryForShort("stockCount", Filters.eq("productId", "P12345")); // present ((short) 0 for a missing/null field) if a doc matched; empty if none
     * if (stock.orElse((short) 0) > 0) {
     *     // product is in stock
     * }
     * }</pre>
     *
     * @param propName the name of the field to retrieve the short value from
     * @param filter BSON filter criteria to match documents (must not be null)
     * @return a <i>present</i> {@code OptionalShort} holding the converted field value (or
     *         {@code (short) 0} for a missing/null field) when a nonempty document is matched;
     *         {@code OptionalShort.empty()} when no nonempty document is found
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null, or if the selected field value cannot be
     *         converted to the requested value type
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ClassCastException if a dotted property path traverses a non-null value that is not a Document
     * @throws RuntimeException if numeric conversion overflows the target range, or a registered converter or type handler throws
     *         while converting the selected value
     * @see #queryForSingleValue(String, Bson, Class)
     */
    @Beta
    public OptionalShort queryForShort(final String propName, final Bson filter)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, ClassCastException, RuntimeException {
        return queryForSingleValue(propName, filter, Short.class).mapToShort(ToShortFunction.UNBOX);
    }

    /**
     * Executes a query and returns the value of {@code propName} from the first matching document as an int value.
     *
     * <p>Only the value of {@code propName} on the first matching document is read; any remaining documents
     * or fields are ignored. Commonly used for count or numeric-aggregate fields.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code OptionalInt.empty()} is returned when no nonempty
     * document matches the filter. When a nonempty document is matched but has no field named {@code propName} (or
     * the stored value is BSON null), the underlying {@code Nullable.of(null)} is unboxed via
     * {@link ToIntFunction#UNBOX} to the primitive default {@code 0}, so the returned
     * {@code OptionalInt} is <i>present</i> and holds {@code 0}. Use
     * {@link #queryForSingleValue(String, Bson, Class)} with {@code Integer.class} if you need to
     * distinguish a missing/null field from a real {@code 0}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * OptionalInt count = executor.queryForInt("postCount", Filters.eq("userId", "u1")); // present (0 for a missing/null field) if a doc matched; empty if none
     * int totalPosts = count.orElse(0);
     * }</pre>
     *
     * @param propName the name of the field to retrieve the integer value from
     * @param filter BSON filter criteria to match documents (must not be null)
     * @return a <i>present</i> {@code OptionalInt} holding the converted field value (or {@code 0} for a
     *         missing/null field) when a nonempty document is matched; {@code OptionalInt.empty()} when no nonempty document
     *         is found
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null, or if the selected field value cannot be
     *         converted to the requested value type
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ClassCastException if a dotted property path traverses a non-null value that is not a Document
     * @throws RuntimeException if numeric conversion overflows the target range, or a registered converter or type handler throws
     *         while converting the selected value
     * @see #queryForSingleValue(String, Bson, Class)
     */
    @Beta
    public OptionalInt queryForInt(final String propName, final Bson filter)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, ClassCastException, RuntimeException {
        return queryForSingleValue(propName, filter, Integer.class).mapToInt(ToIntFunction.UNBOX);
    }

    /**
     * Executes a query and returns the value of {@code propName} from the first matching document as a long value.
     *
     * <p>Only the value of {@code propName} on the first matching document is read; any remaining documents
     * or fields are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code OptionalLong.empty()} is returned when no nonempty
     * document matches the filter. When a nonempty document is matched but has no field named {@code propName} (or
     * the stored value is BSON null), the underlying {@code Nullable.of(null)} is unboxed via
     * {@link ToLongFunction#UNBOX} to the primitive default {@code 0L}, so the returned
     * {@code OptionalLong} is <i>present</i> and holds {@code 0L}. Use
     * {@link #queryForSingleValue(String, Bson, Class)} with {@code Long.class} if you need to
     * distinguish a missing/null field from a real {@code 0L}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * OptionalLong fileSize = executor.queryForLong("sizeBytes", Filters.eq("fileId", "FILE001")); // present (0L for a missing/null field) if a doc matched; empty if none
     * long size = fileSize.orElse(0L);
     * }</pre>
     *
     * @param propName the name of the field to retrieve the long value from
     * @param filter BSON filter criteria to match documents (must not be null)
     * @return a <i>present</i> {@code OptionalLong} holding the converted field value (or {@code 0L} for a
     *         missing/null field) when a nonempty document is matched; {@code OptionalLong.empty()} when no nonempty document
     *         is found
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null, or if the selected field value cannot be
     *         converted to the requested value type
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ClassCastException if a dotted property path traverses a non-null value that is not a Document
     * @throws RuntimeException if numeric conversion overflows the target range, or a registered converter or type handler throws
     *         while converting the selected value
     * @see #queryForSingleValue(String, Bson, Class)
     */
    @Beta
    public OptionalLong queryForLong(final String propName, final Bson filter)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, ClassCastException, RuntimeException {
        return queryForSingleValue(propName, filter, Long.class).mapToLong(ToLongFunction.UNBOX);
    }

    /**
     * Executes a query and returns the value of {@code propName} from the first matching document as a float value.
     *
     * <p>Only the value of {@code propName} on the first matching document is read; any remaining documents
     * or fields are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code OptionalFloat.empty()} is returned when no nonempty
     * document matches the filter. When a nonempty document is matched but has no field named {@code propName} (or
     * the stored value is BSON null), the underlying {@code Nullable.of(null)} is unboxed via
     * {@link ToFloatFunction#UNBOX} to the primitive default {@code 0.0f}, so the returned
     * {@code OptionalFloat} is <i>present</i> and holds {@code 0.0f}. Use
     * {@link #queryForSingleValue(String, Bson, Class)} with {@code Float.class} if you need to
     * distinguish a missing/null field from a real {@code 0.0f}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * OptionalFloat rating = executor.queryForFloat("rating", Filters.eq("productId", "P12345")); // present (0.0f for a missing/null field) if a doc matched; empty if none
     * float productRating = rating.orElse(0.0f);
     * }</pre>
     *
     * @param propName the name of the field to retrieve the float value from
     * @param filter BSON filter criteria to match documents (must not be null)
     * @return a <i>present</i> {@code OptionalFloat} holding the converted field value (or {@code 0.0f}
     *         for a missing/null field) when a nonempty document is matched; {@code OptionalFloat.empty()} when no
     *         nonempty document is found
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null, or if the selected field value cannot be
     *         converted to the requested value type
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ClassCastException if a dotted property path traverses a non-null value that is not a Document
     * @throws RuntimeException if a registered converter or type handler throws
     *         while converting the selected value
     * @see #queryForSingleValue(String, Bson, Class)
     */
    @Beta
    public OptionalFloat queryForFloat(final String propName, final Bson filter)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, ClassCastException, RuntimeException {
        return queryForSingleValue(propName, filter, Float.class).mapToFloat(ToFloatFunction.UNBOX);
    }

    /**
     * Executes a query and returns the value of {@code propName} from the first matching document as a double value.
     *
     * <p>Only the value of {@code propName} on the first matching document is read; any remaining documents
     * or fields are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code OptionalDouble.empty()} is returned when no nonempty
     * document matches the filter. When a nonempty document is matched but has no field named {@code propName} (or
     * the stored value is BSON null), the underlying {@code Nullable.of(null)} is unboxed via
     * {@link ToDoubleFunction#UNBOX} to the primitive default {@code 0.0d}, so the returned
     * {@code OptionalDouble} is <i>present</i> and holds {@code 0.0d}. Use
     * {@link #queryForSingleValue(String, Bson, Class)} with {@code Double.class} if you need to
     * distinguish a missing/null field from a real {@code 0.0d}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * OptionalDouble balance = executor.queryForDouble("balance", Filters.eq("accountId", "ACC123")); // present (0.0d for a missing/null field) if a doc matched; empty if none
     * double accountBalance = balance.orElse(0.0d);
     * }</pre>
     *
     * @param propName the name of the field to retrieve the double value from
     * @param filter BSON filter criteria to match documents (must not be null)
     * @return a <i>present</i> {@code OptionalDouble} holding the converted field value (or {@code 0.0d}
     *         for a missing/null field) when a nonempty document is matched; {@code OptionalDouble.empty()} when no
     *         nonempty document is found
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null, or if the selected field value cannot be
     *         converted to the requested value type
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ClassCastException if a dotted property path traverses a non-null value that is not a Document
     * @throws RuntimeException if a registered converter or type handler throws
     *         while converting the selected value
     * @see #queryForSingleValue(String, Bson, Class)
     */
    @Beta
    public OptionalDouble queryForDouble(final String propName, final Bson filter)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, ClassCastException, RuntimeException {
        return queryForSingleValue(propName, filter, Double.class).mapToDouble(ToDoubleFunction.UNBOX);
    }

    /**
     * Executes a query and returns the value of {@code propName} from the first matching document as a String value.
     *
     * <p>Only the value of {@code propName} on the first matching document is read; any remaining documents
     * or fields are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code Nullable.empty()} is returned when no nonempty
     * document matches the filter. When a nonempty document matches, the returned {@code Nullable} is
     * <i>present</i> and holds the converted value — which itself may be {@code null} if the field is
     * absent on the matched document or the stored field value is null ({@code Nullable.of(null)}).
     * {@link Nullable} preserves the distinction between "no nonempty document matched" and "document matched but
     * value is null"; callers can use {@link Nullable#isPresent()} and {@link Nullable#isNotNull()}
     * accordingly.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Nullable<String> email = executor.queryForString("email", Filters.eq("userId", "u1")); // present (value may be null) if a doc matched; Nullable.empty() if none
     * String userEmail = email.orElseIfNull(""); // "" if no doc matched OR the matched doc's email is missing/null (orElse("") would return null for the latter)
     * }</pre>
     *
     * @param propName the name of the field to retrieve the string value from
     * @param filter BSON filter criteria to match documents (must not be null)
     * @return a <i>present</i> {@code Nullable<String>} holding the field value (possibly {@code null}
     *         for a missing/null field) when a nonempty document is matched; {@code Nullable.empty()} when no
     *         nonempty document is found
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null, or if the selected field value cannot be
     *         converted to the requested value type
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ClassCastException if a dotted property path traverses a non-null value that is not a Document
     * @throws RuntimeException if a registered converter or type handler throws
     *         while converting the selected value
     * @see #queryForSingleValue(String, Bson, Class)
     */
    @Beta
    public Nullable<String> queryForString(final String propName, final Bson filter)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, ClassCastException, RuntimeException {
        return queryForSingleValue(propName, filter, String.class);
    }

    /**
     * Executes a query and returns the value of {@code propName} from the first matching document as a {@link Date} value.
     *
     * <p>Only the value of {@code propName} on the first matching document is read; any remaining documents
     * or fields are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code Nullable.empty()} is returned when no nonempty
     * document matches the filter. When a nonempty document matches, the returned {@code Nullable} is
     * <i>present</i> and holds the converted value — which itself may be {@code null} if the field is
     * absent on the matched document or the stored field value is null ({@code Nullable.of(null)}),
     * preserving the distinction between "no nonempty document matched" and "document matched but value is null".</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Nullable<Date> lastLogin = executor.queryForDate("lastLoginDate", Filters.eq("userId", "u1")); // present (value may be null) if a doc matched; Nullable.empty() if none
     * Date loginDate = lastLogin.orElse(null);
     * }</pre>
     *
     * @param propName the name of the field to retrieve the Date value from
     * @param filter BSON filter criteria to match documents (must not be null)
     * @return a <i>present</i> {@code Nullable<Date>} holding the field value (possibly {@code null} for
     *         a missing/null field) when a nonempty document is matched; {@code Nullable.empty()} when no nonempty document
     *         is found
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null, or if the selected field value cannot be
     *         converted to the requested value type
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ClassCastException if a dotted property path traverses a non-null value that is not a Document
     * @throws RuntimeException if a registered converter or type handler throws
     *         while converting the selected value
     * @see #queryForDate(String, Bson, Class)
     * @see #queryForSingleValue(String, Bson, Class)
     */
    @Beta
    public Nullable<Date> queryForDate(final String propName, final Bson filter)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, ClassCastException, RuntimeException {
        return queryForSingleValue(propName, filter, Date.class);
    }

    /**
     * Executes a query and returns the value of {@code propName} from the first matching document, converted to the specified {@link Date} subtype.
     *
     * <p>Only the value of {@code propName} on the first matching document is read; any remaining documents
     * or fields are ignored. Use this overload when you need a specific {@code Date} implementation such as
     * {@link java.sql.Date}, {@link java.sql.Timestamp}, or a custom {@code Date} subclass.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code Nullable.empty()} is returned when no nonempty
     * document matches the filter. When a nonempty document matches, the returned {@code Nullable} is
     * <i>present</i> and holds the converted value — which itself may be {@code null} if the field is
     * absent on the matched document or the stored field value is null ({@code Nullable.of(null)}),
     * preserving the distinction between "no nonempty document matched" and "document matched but value is null".</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Nullable<Timestamp> updated = executor.queryForDate("updatedAt",
     *         Filters.eq("recordId", "R001"), Timestamp.class); // present (value may be null) if a doc matched; Nullable.empty() if none
     * Nullable<java.sql.Date> birthDate = executor.queryForDate("birthDate",
     *         Filters.eq("userId", "u1"), java.sql.Date.class); // converted to java.sql.Date; Nullable.empty() if no doc matched
     * }</pre>
     *
     * @param <T> the specific Date subtype to retrieve
     * @param propName the name of the field to retrieve the Date value from
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param valueType the specific Date class to convert the value to
     * @return a <i>present</i> {@code Nullable<T>} holding the converted field value (possibly
     *         {@code null} for a missing/null field) when a nonempty document is matched; {@code Nullable.empty()}
     *         when no nonempty document is found
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null, or if {@code valueType} is null, or if
     *         the selected field value cannot be converted to the requested value type
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ClassCastException if a dotted property path traverses a non-null value that is not a Document
     * @throws RuntimeException if a registered converter or type handler throws
     *         while converting the selected value
     * @see #queryForDate(String, Bson)
     * @see #queryForSingleValue(String, Bson, Class)
     */
    public <T extends Date> Nullable<T> queryForDate(final String propName, final Bson filter, final Class<T> valueType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, ClassCastException, RuntimeException {
        return queryForSingleValue(propName, filter, valueType);
    }

    /**
     * Executes a query and returns the value of {@code propName} from the first matching document, converted to the specified type.
     *
     * <p>Only the value of {@code propName} on the first matching document is read; any remaining documents
     * or fields are ignored. This is the foundational method used by the primitive {@code queryForXxx}
     * convenience methods. Dotted property paths (e.g. {@code "address.city"}) are supported and resolve
     * to the nested value. An embedded document requested as a bean class is read as the embedded document of a bean property
     * is read (the elements of a {@code List<Long>} property become {@code Long}s, a {@code LocalDate} property is read in UTC,
     * a {@code String} or {@code ObjectId} id property takes the document's own {@code id} field, if any, over its {@code _id}),
     * and an array of embedded documents requested as a bean array likewise element by element. A value requested as a
     * date-time class is read by the rules of {@linkplain MongoDBBase##date-time Date-Time Conversion}: a BSON date, and a
     * number as its epoch milliseconds (other than as an {@code OffsetTime}, which rejects a number), in UTC (also as a
     * {@code Calendar} or {@code XMLGregorianCalendar}), text by the library's text conversion.</p>
     *
     * <p><b>Empty vs. present semantics:</b> this method returns {@code Nullable.empty()} when no nonempty document is found.
     * For a matched document, the {@code Nullable} holds the converted field value. A missing or BSON {@code null} field
     * produces a present-but-null {@code Nullable} for a wrapper or reference {@code valueType}. A primitive class token,
     * such as {@code int.class}, instead produces the primitive default value, such as {@code 0}, and a holder {@code valueType} whose
     * default value is not {@code null} (such as {@code Optional.class}, {@code OptionalInt.class}, {@code Nullable.class} or
     * {@code Holder.class}) produces its empty holder, such as {@code Optional.empty()}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Nullable<String> email = executor.queryForSingleValue(
     *         "email", Filters.eq("userId", "u1"), String.class); // present (value may be null) if a doc matched; Nullable.empty() if none
     * Nullable<BigDecimal> price = executor.queryForSingleValue(
     *         "price", Filters.eq("productId", "P001"), BigDecimal.class); // converted to BigDecimal; Nullable.empty() if no doc matched
     * }</pre>
     *
     * @param <V> the target type for the field value
     * @param propName the name of the field to retrieve the value from
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param valueType the target type for conversion of the field value
     * @return a <i>present</i> {@code Nullable<V>} holding the converted field value (possibly
     *         {@code null} for a missing/null field) when a nonempty document is matched; {@code Nullable.empty()}
     *         when no nonempty document is found
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null, or if {@code valueType} is null, or if
     *         the selected field value cannot be converted to the requested value type
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ClassCastException if a dotted property path traverses a non-null value that is not a Document
     * @throws RuntimeException if numeric conversion overflows the target range, or a registered converter or type handler throws
     *         while converting the selected value, or constructing or populating a result bean fails
     * @see #queryForSingleNonNull(String, Bson, Class)
     * @see com.landawn.abacus.util.u.Nullable
     */
    public <V> Nullable<V> queryForSingleValue(final String propName, final Bson filter, final Class<V> valueType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, ClassCastException, RuntimeException {
        N.checkArgNotEmpty(propName, cs.propName);
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(valueType, cs.valueType);

        final FindIterable<Document> findIterable = query(Collections.singletonList(propName), filter, null, 0, 1);

        final Document doc = findIterable.first();

        return N.isEmpty(doc) ? (Nullable<V>) Nullable.empty() : Nullable.of(MongoDBBase.convertBsonValue(getPropValueByPath(doc, propName), valueType));
    }

    // Document.get does a flat key lookup, but a dotted path like "address.city" is a valid projection:
    // the server returns {address: {city: ...}}, so the nested value must be resolved via getEmbedded.
    /**
     * Reads a property directly or follows its dotted path through embedded Documents.
     *
     * @param doc the source document
     * @param propName the property name or dotted path
     * @return the selected value, or null if the path is absent
     * @throws IllegalArgumentException if {@code propName} is null
     * @throws NullPointerException if {@code doc} is null (callers only pass returned documents)
     * @throws ClassCastException if a dotted property path traverses a non-null value that is not a Document
     */
    private static Object getPropValueByPath(final Document doc, final String propName)
            throws IllegalArgumentException, NullPointerException, ClassCastException {
        N.checkArgNotNull(propName, cs.propName);

        return propName.indexOf('.') < 0 ? doc.get(propName) : doc.getEmbedded(MongoDBBase.splitPath(propName), Object.class);
    }

    /**
     * Executes a query and returns the value of {@code propName} from the first matching document, converted to the specified type and wrapped in an {@link Optional} that never carries a null payload.
     *
     * <p>Only the value of {@code propName} on the first matching document is read; any remaining documents
     * or fields are ignored. Dotted property paths (e.g. {@code "address.city"}) are supported and resolve
     * to the nested value. An embedded document requested as a bean class is read as the embedded document of a bean property
     * is read, as by {@link #queryForSingleValue(String, Bson, Class)}.</p>
     *
     * <p><b>Empty vs. present semantics:</b> this method returns {@code Optional.empty()} when no nonempty document is found.
     * For a matched document, its selected field is converted before {@link Optional#of(Object)} wraps the result.
     * If conversion yields {@code null}, this method throws {@link NullPointerException}.
     * Missing or BSON {@code null} fields yield {@code null} for wrapper and reference type tokens, but a primitive token,
     * such as {@code int.class}, yields its non-null boxed default, and a holder token whose default value is not {@code null}
     * (such as {@code Optional.class}, {@code OptionalInt.class}, {@code Nullable.class} or {@code Holder.class}) yields its
     * empty holder, such as {@code Optional.empty()}, wrapped as a present {@code Optional} (no {@link NullPointerException}).
     * Use {@link #queryForSingleValue(String, Bson, Class)} with a wrapper or reference type when a matched-but-null value
     * must be represented.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Optional<Integer> activeCount = executor.queryForSingleNonNull(
     *         "activeUsers", Filters.eq("type", "summary"), Integer.class); // present non-null value if matched; Optional.empty() if no doc matched
     * activeCount.filter(c -> c > 100).ifPresent(c -> sendHighActivityAlert());
     *
     * // If a doc matches but "activeUsers" is absent/null, Optional.of(null) rejects it:
     * executor.queryForSingleNonNull("activeUsers", Filters.eq("type", "summary"), Integer.class); // throws NullPointerException
     * }</pre>
     *
     * @param <V> the target type for the field value
     * @param propName the name of the field to retrieve the value from
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param valueType the target type for conversion of the field value
     * @return a <i>present</i> {@code Optional<V>} holding the converted non-null value when a
     *         document is matched and conversion yields a non-null value; {@code Optional.empty()}
     *         when no nonempty document is found
     * @throws IllegalArgumentException if {@code propName} is null or empty, or if {@code filter} is null, or if {@code valueType} is null, or if
     *         the selected field value cannot be converted to the requested value type
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ClassCastException if a dotted property path traverses a non-null value that is not a Document
     * @throws RuntimeException if numeric conversion overflows the target range, or a registered converter or type handler throws
     *         while converting the selected value, or constructing or populating a result bean fails
     * @throws NullPointerException if a nonempty document is matched and conversion of its selected field to {@code valueType}
     *         yields {@code null}, because {@link Optional#of(Object)} rejects a null payload
     * @see #queryForSingleValue(String, Bson, Class)
     * @see com.landawn.abacus.util.u.Optional
     */
    public <V> Optional<V> queryForSingleNonNull(final String propName, final Bson filter, final Class<V> valueType) throws IllegalArgumentException,
            CodecConfigurationException, IllegalStateException, MongoException, ClassCastException, RuntimeException, NullPointerException {
        N.checkArgNotEmpty(propName, cs.propName);
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(valueType, cs.valueType);

        final FindIterable<Document> findIterable = query(Collections.singletonList(propName), filter, null, 0, 1);

        final Document doc = findIterable.first();

        if (N.isEmpty(doc)) {
            return (Optional<V>) Optional.empty();
        }

        return Optional.of(MongoDBBase.convertBsonValue(getPropValueByPath(doc, propName), valueType));
    }

    /**
     * Executes a query and returns the results as a Dataset with Document rows.
     *
     * <p>This method performs a find operation and converts the results into a tabular Dataset
     * structure with each MongoDB document represented as a row. This provides a convenient
     * way to work with query results in a tabular format, useful for reporting, data analysis,
     * or integration with other data processing frameworks.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Get all active users as a Dataset:
     * Dataset activeUsers = executor.query(Filters.eq("status", "active")); // non-null Dataset; 0 rows if no document matches
     *
     * // Export to CSV:
     * activeUsers.toCsv(new File("active_users.csv"));
     *
     * // Print tabular format:
     * activeUsers.println();
     *
     * // Access column data:
     * List<String> userNames = activeUsers.getColumn("name");
     * }</pre>
     *
     * @param filter BSON filter criteria to match documents (must not be null)
     * @return a Dataset containing the query results with Document-based rows; its columns are the fields of the returned
     *         documents, so when no document matches it is empty and has no columns
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see Dataset
     * @see #query(Bson, Class)
     * @see #query(Collection, Bson, Class)
     */
    public Dataset query(final Bson filter) throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        return query(filter, Document.class);
    }

    /**
     * Executes a query and returns the results as a Dataset with typed rows.
     *
     * <p>This method performs a find operation and converts the results into a Dataset with
     * each document converted to the specified row type. This provides type safety and enables
     * working with strongly-typed data in a tabular format, combining the benefits of object
     * mapping with tabular data operations.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Get active users as a Dataset of User objects:
     * Dataset userDataset = executor.query(Filters.eq("status", "active"), User.class); // non-null Dataset of User rows; 0 rows if none match
     *
     * // Access typed data:
     * List<User> users = userDataset.toList(User.class);
     * User firstUser = userDataset.getRow(0, User.class);
     *
     * // Get data as Maps for flexible processing:
     * Dataset mapDataset = executor.query(Filters.eq("category", "electronics"), Map.class); // non-null Dataset of Map rows; 0 rows if none match
     *
     * // Export with type safety:
     * userDataset.toCsv(new File("typed_users.csv"));
     * }</pre>
     *
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param rowType the Dataset row type: a bean class, a Map or {@link Document} class, or a single-value class (see
     *        {@linkplain MongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types}). Without a projection a stored
     *        document holds its {@code _id} besides its other fields, so here a single-value class reads only documents that hold nothing
     *        but {@code _id} (column {@code _id}); select one field ({@link #query(Collection, Bson, Class)}) or use a projection that
     *        leaves one field ({@link #query(Bson, Bson, Bson, Class)})
     * @return a Dataset containing the query results with typed rows; when no document matches it is empty and has no columns
     *         (use {@link #query(Collection, Bson, Class)} to keep named columns)
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null or is not a supported row type (such as
     *         {@code String}, {@code MutableInt} or {@code Pair}), or if a returned document cannot be converted to a bean {@code rowType}, or if
     *         {@code rowType} is a single-value class and a returned document holds a field besides {@code _id}, or a value cannot be
     *         converted to it (thrown once the documents are fetched; see
     *         {@linkplain MongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types})
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean or map, or invoking a bean accessor, fails
     * @see Dataset
     * @see #query(Bson)
     * @see #query(Collection, Bson, Class)
     */
    public Dataset query(final Bson filter, final Class<?> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, RuntimeException {
        return query(null, filter, rowType);
    }

    /**
     * Executes a paginated query and returns the results as a Dataset with typed rows.
     *
     * <p>This method performs a find operation with pagination support, converting the results
     * into a Dataset with each document converted to the specified row type. This is useful
     * for implementing paginated data views while maintaining type safety and tabular data operations.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Get page 2 of products (20 per page) as a Dataset:
     * Dataset productPage = executor.query(Filters.eq("category", "electronics"), 20, 20, Map.class); // up to 20 rows after skipping 20; 0 rows if none match
     *
     * // Export paginated results:
     * productPage.toCsv(new File("products_page2.csv"));
     *
     * // Process paginated User objects:
     * Dataset userPage = executor.query(Filters.eq("type", "user"), 0, 50, User.class); // first 50 matching documents
     * List<User> firstUsers = userPage.toList(User.class);
     * }</pre>
     *
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param offset number of documents to skip from the beginning (0 for first page)
     * @param count maximum number of documents to return
     * @param rowType the Dataset row type: a bean class, a Map or {@link Document} class, or a single-value class (see
     *        {@linkplain MongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types}). Without a projection a stored
     *        document holds its {@code _id} besides its other fields, so here a single-value class reads only documents that hold nothing
     *        but {@code _id} (column {@code _id}); select one field ({@link #query(Collection, Bson, int, int, Class)}) or use a projection
     *        that leaves one field ({@link #query(Bson, Bson, Bson, int, int, Class)})
     * @return a Dataset containing the paginated query results with typed rows; when no document matches it is empty and has no
     *         columns (use {@link #query(Collection, Bson, int, int, Class)} to keep named columns)
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code offset} is negative, or if {@code count} is negative, or if {@code
     *         rowType} is null or is not a supported row type (such as {@code String}, {@code MutableInt} or {@code Pair}), or if a returned
     *         document cannot be converted to a bean {@code rowType}, or if {@code rowType} is a single-value class and a returned document
     *         holds a field besides {@code _id}, or a value cannot be converted to it (thrown once the documents are fetched; see
     *         {@linkplain MongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types})
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean or map, or invoking a bean accessor, fails
     * @see Dataset
     * @see #query(Bson, Class)
     */
    public Dataset query(final Bson filter, final int offset, final int count, final Class<?> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, RuntimeException {
        return query(null, filter, offset, count, rowType);
    }

    /**
     * Executes a query with field projection and returns the results as a Dataset with typed rows.
     *
     * <p>This method performs a find operation with field projection, converting the results
     * into a Dataset with only the selected fields populated in each typed row. This combination
     * provides both bandwidth optimization through projection and type safety through row conversion.
     * A dotted field name such as {@code "address.city"} becomes a column holding the nested value.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Get active users with selected fields as a Dataset:
     * Collection<String> fields = Arrays.asList("name", "email", "department");
     * Dataset userData = executor.query(fields, Filters.eq("status", "active"), User.class); // Dataset with only the 3 projected columns; 0 rows if none match
     *
     * // Export projected data:
     * userData.toCsv(new File("user_contact_info.csv"));
     *
     * // Access specific columns:
     * List<String> departments = userData.getColumn("department");
     * }</pre>
     *
     * @param selectPropNames collection of field names to include in projection (null for all fields)
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param rowType the Dataset row type: a bean class, a Map or {@link Document} class, or a single-value class (see
     *        {@linkplain MongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types}), which needs exactly one selected
     *        field: the Dataset then has that one column, each cell the field's value converted to {@code rowType} ({@code null} when it
     *        is missing); with null or empty {@code selectPropNames} it is read as by {@link #query(Bson, Class)}
     * @return a Dataset containing the query results with projected fields and typed rows
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null or is not a supported row type (such as
     *         {@code String}, {@code MutableInt} or {@code Pair}), or if a returned document cannot be converted to a bean {@code rowType}, or if
     *         {@code selectPropNames} contains a null or duplicated name (each name is a Dataset column), or if {@code rowType} is a
     *         single-value class and two or more fields are selected and a document is returned, or no field is selected and a returned
     *         document holds a field besides {@code _id}, or a value cannot be converted to it (thrown once the documents are fetched; see
     *         {@linkplain MongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types})
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ClassCastException if a dotted property path traverses a non-null value that is not a Document
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean or map, or invoking a bean accessor, fails
     * @see Dataset
     * @see #query(Collection, Bson, int, int, Class)
     */
    public Dataset query(final Collection<String> selectPropNames, final Bson filter, final Class<?> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, ClassCastException, RuntimeException {
        return query(selectPropNames, filter, 0, Integer.MAX_VALUE, rowType);
    }

    /**
     * Executes a paginated query with field projection and returns the results as a Dataset with typed rows.
     *
     * <p>This method combines field projection, filtering, and pagination to efficiently retrieve
     * a specific subset of documents with only selected fields. The results are converted to the
     * specified row type and organized in a Dataset for tabular operations. A dotted field name such as
     * {@code "address.city"} becomes a column holding the nested value.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Get page 1 of orders with selected fields:
     * Collection<String> orderFields = Arrays.asList("orderId", "customerId", "total", "status");
     * Dataset orderPage = executor.query(orderFields,
     *                                    Filters.eq("status", "pending"),
     *                                    0, 25,
     *                                    Order.class); // up to 25 pending orders with only the projected columns; 0 rows if none match
     *
     * // Export paginated projected data:
     * orderPage.toCsv(new File("pending_orders_page1.csv"));
     *
     * // Calculate totals from projected data:
     * double totalAmount = orderPage.<Double>getColumn("total").stream()
     *                                .mapToDouble(Double::doubleValue)
     *                                .sum();
     * }</pre>
     *
     * @param selectPropNames collection of field names to include in projection (null for all fields)
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param offset number of documents to skip from the beginning (0 for first page)
     * @param count maximum number of documents to return
     * @param rowType the Dataset row type: a bean class, a Map or {@link Document} class, or a single-value class (see
     *        {@linkplain MongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types}), which needs exactly one selected
     *        field: the Dataset then has that one column, each cell the field's value converted to {@code rowType} ({@code null} when it
     *        is missing); with null or empty {@code selectPropNames} it is read as by {@link #query(Bson, Class)}
     * @return a Dataset containing the paginated query results with projected fields and typed rows
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code offset} is negative, or if {@code count} is negative, or if {@code
     *         rowType} is null or is not a supported row type (such as {@code String}, {@code MutableInt} or {@code Pair}), or if a returned
     *         document cannot be converted to a bean {@code rowType}, or if {@code selectPropNames} contains a null or duplicated name (each name
     *         is a Dataset column), or if {@code rowType} is a single-value class and two or more fields are selected and a document is
     *         returned, or no field is selected and a returned document holds a field besides {@code _id}, or a value cannot be converted to
     *         it (thrown once the documents are fetched; see
     *         {@linkplain MongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types})
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ClassCastException if a dotted property path traverses a non-null value that is not a Document
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean or map, or invoking a bean accessor, fails
     * @see Dataset
     * @see #query(Collection, Bson, Class)
     */
    public Dataset query(final Collection<String> selectPropNames, final Bson filter, final int offset, final int count, final Class<?> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, ClassCastException, RuntimeException {
        return query(selectPropNames, filter, null, offset, count, rowType);
    }

    /**
     * Executes a sorted query with field projection and returns the results as a Dataset with typed rows.
     *
     * <p>This method performs a find operation with field projection and sorting, converting all
     * matching results into a Dataset with predictable ordering. The combination of projection,
     * sorting, and type conversion provides optimized data retrieval with consistent ordering.
     * A dotted field name such as {@code "address.city"} becomes a column holding the nested value.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Get all products sorted by price with selected fields:
     * Collection<String> fields = Arrays.asList("name", "price", "category", "rating");
     * Bson filter = Filters.gte("rating", 4.0);
     * Bson sort = Sorts.ascending("price");
     * Dataset productData = executor.query(fields, filter, sort, Product.class); // all high-rated products sorted by price ascending; 0 rows if none match
     *
     * // Export sorted projected data:
     * productData.toCsv(new File("high_rated_products_by_price.csv"));
     *
     * // Analyze sorted data:
     * List<Double> prices = productData.getColumn("price");
     * // Prices are guaranteed to be in ascending order
     * }</pre>
     *
     * @param selectPropNames collection of field names to include in projection (null for all fields)
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param sort BSON sort specification for result ordering (null for natural order)
     * @param rowType the Dataset row type: a bean class, a Map or {@link Document} class, or a single-value class (see
     *        {@linkplain MongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types}), which needs exactly one selected
     *        field: the Dataset then has that one column, each cell the field's value converted to {@code rowType} ({@code null} when it
     *        is missing); with null or empty {@code selectPropNames} it is read as by {@link #query(Bson, Class)}
     * @return a Dataset containing the sorted query results with projected fields and typed rows
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null or is not a supported row type (such as
     *         {@code String}, {@code MutableInt} or {@code Pair}), or if a returned document cannot be converted to a bean {@code rowType}, or if
     *         {@code selectPropNames} contains a null or duplicated name (each name is a Dataset column), or if {@code rowType} is a
     *         single-value class and two or more fields are selected and a document is returned, or no field is selected and a returned
     *         document holds a field besides {@code _id}, or a value cannot be converted to it (thrown once the documents are fetched; see
     *         {@linkplain MongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types})
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ClassCastException if a dotted property path traverses a non-null value that is not a Document
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean or map, or invoking a bean accessor, fails
     * @see Dataset
     * @see #query(Collection, Bson, Bson, int, int, Class)
     * @see com.mongodb.client.model.Sorts
     */
    public Dataset query(final Collection<String> selectPropNames, final Bson filter, final Bson sort, final Class<?> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, ClassCastException, RuntimeException {
        return query(selectPropNames, filter, sort, 0, Integer.MAX_VALUE, rowType);
    }

    /**
     * Executes a sorted and paginated query with field projection and returns the results as a Dataset with typed rows.
     *
     * <p>This method combines field projection, filtering, sorting, and pagination to efficiently retrieve
     * a specific subset of documents with only selected fields, ordered by the specified criteria. The results
     * are converted to the specified row type and organized in a Dataset for tabular operations. A dotted
     * field name such as {@code "address.city"} becomes a column holding the nested value, read from the
     * returned document rather than converted through {@code rowType}.</p>
     *
     * <p>Exception: when exactly one field is selected and {@code rowType} is a single-value class accepted as a row type,
     * that is a BSON value class (such as {@link org.bson.types.Binary}, {@link org.bson.types.Code} or {@link org.bson.BsonString})
     * or another class that passes the row-type check through its bean-like accessors but is not read as a bean (such as
     * {@link java.util.GregorianCalendar}, {@code MutableBoolean}, {@code Holder} or {@code Triple}), the Dataset has
     * that one column, and each cell is the selected (possibly dotted) field's value converted to {@code rowType}, or
     * {@code null} when the field is missing or BSON {@code null}. Two or more selected fields cannot be read into such a
     * class: a returned document is rejected with {@link IllegalArgumentException}. The {@code Bson}-projection overload
     * {@link #query(Bson, Bson, Bson, int, int, Class)} has no selected names: it names the column after the one field the
     * returned documents hold (never a column {@code value}), and rejects with {@link IllegalArgumentException} a document that
     * holds any other field, for example the {@code _id} a projection keeps by default (see
     * {@linkplain MongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Get page 1 of active users sorted by last login date:
     * Collection<String> fields = Arrays.asList("userId", "name", "lastLogin");
     * Bson filter = Filters.eq("status", "active");
     * Bson sort = Sorts.descending("lastLogin");
     * Dataset userPage = executor.query(fields, filter, sort, 0, 50, User.class); // up to 50 active users, most recent login first; 0 rows if none match
     *
     * // Export paginated sorted projected data:
     * userPage.toCsv(new File("active_users_page1_sorted.csv"));
     *
     * // Process sorted data:
     * List<Date> lastLogins = userPage.getColumn("lastLogin");
     * }</pre>
     *
     * @param selectPropNames collection of field names to include in projection (null for all fields)
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param sort BSON sort specification for result ordering (null for natural order)
     * @param offset number of documents to skip from the beginning (0 for first page)
     * @param count maximum number of documents to return
     * @param rowType the Dataset row type: a bean class, a Map or {@link Document} class, or a single-value class (see
     *        {@linkplain MongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types}), which needs exactly one selected
     *        field: the Dataset then has that one column, each cell the field's value converted to {@code rowType} ({@code null} when it
     *        is missing); with null or empty {@code selectPropNames} it is read as by {@link #query(Bson, Class)}
     * @return a Dataset containing the sorted and paginated query results with projected fields and typed rows
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code offset} is negative, or if {@code count} is negative, or if {@code
     *         rowType} is null or is not a supported row type (such as {@code String}, {@code MutableInt} or {@code Pair}), or if a returned
     *         document cannot be converted to a bean {@code rowType}, or if {@code selectPropNames} contains a null or duplicated name (each name
     *         is a Dataset column), or if {@code rowType} is a single-value class and two or more fields are selected and a document is
     *         returned, or no field is selected and a returned document holds a field besides {@code _id}, or a value cannot be converted to
     *         it (thrown once the documents are fetched; see
     *         {@linkplain MongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types})
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ClassCastException if a dotted property path traverses a non-null value that is not a Document
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean or map, or invoking a bean accessor, fails
     */
    public Dataset query(final Collection<String> selectPropNames, final Bson filter, final Bson sort, final int offset, final int count,
            final Class<?> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, ClassCastException, RuntimeException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNegative(offset, cs.offset);
        N.checkArgNotNegative(count, cs.count);
        MongoDBBase.checkResultClass(rowType);

        // Each name is a Dataset column, so a duplicated name always fails; reject it before the projection is even built.
        // (extractData(Collection, MongoIterable, Class) rejects it too, before it opens the cursor, but the dotted path below
        // fetches every row first and then calls the List variant, which rejects it only after that.)
        if (N.notEmpty(selectPropNames) && N.newHashSet(selectPropNames).size() != selectPropNames.size()) {
            throw new IllegalArgumentException("Duplicated column names found in: " + selectPropNames);
        }

        final FindIterable<Document> findIterable = query(selectPropNames, filter, sort, offset, count);

        if (N.isEmpty(selectPropNames)) {
            return MongoDBBase.extractData(findIterable, rowType);
        } else if (!rowType.isAssignableFrom(Document.class) && isSingleValueType(rowType) && selectPropNames.size() == 1) {
            final String firstProp = selectPropNames.iterator().next();

            if (firstProp != null) {
                // BSON value classes that have a getter (Binary, Code, Symbol, BsonString, BsonInt32, BsonBinary, BsonDateTime, ...)
                // pass checkResultClass via Beans.isBeanClass (others, e.g. BsonValue itself, BsonNumber, BsonArray, BsonObjectId, BsonNull,
                // BsonTimestamp, BsonMinKey, BsonMaxKey and BsonUndefined, are rejected there), but represent a single scalar value rather than a bean of accessors: extract the named (possibly dotted)
                // field directly and wrap non-null values as single-column documents, leaving missing fields as null. So do the other
                // classes that pass checkResultClass that way but have no bean Type (GregorianCalendar, MutableBoolean, Holder, Triple,
                // ...): routed as beans, a document missing the field had its _id converted into the cell.
                // The cursor is streamed straight into the one column (no fetched row list, no per-row one-field Document).
                // To keep the failures of fetching every row first and converting afterwards, a conversion failure does not stop
                // the iteration: the rest of the cursor is still read (without retaining values), so a later cursor failure still
                // wins, and the first conversion failure is thrown once the cursor is drained and closed.
                final Function<Document, ?> mapper = singleFieldScalarMapper(firstProp, rowType);
                final List<Object> column = new ArrayList<>();
                RuntimeException conversionFailure = null;

                try (MongoDBBase.CursorScope<Document> scope = new MongoDBBase.CursorScope<>(findIterable.iterator())) {
                    final MongoCursor<Document> cursor = scope.cursor;

                    while (cursor.hasNext()) {
                        final Document row = cursor.next();

                        if (conversionFailure == null) {
                            try {
                                column.add(mapper.apply(row));
                            } catch (final RuntimeException e) {
                                conversionFailure = e;
                                column.clear();
                            }
                        }
                    }
                }

                if (conversionFailure != null) {
                    throw conversionFailure;
                }

                final List<String> columnNameList = new ArrayList<>(selectPropNames);
                final List<List<Object>> columnList = new ArrayList<>(1);
                columnList.add(column);

                return RowDataset.fromOwnedColumns(columnNameList, columnList);
            }
        }

        if (!hasDottedName(selectPropNames)) {
            return MongoDBBase.extractData(selectPropNames, findIterable, rowType);
        }

        // A dotted name such as "address.city" is a valid projection, but MongoDB returns it nested
        // ({address: {city: ...}}) while Dataset columns are read by flat map key or bean property name,
        // so its column came back all null. Resolve dotted columns from the returned documents instead.
        // Not findIterable.into(...): the driver closes that cursor itself, skipping killCursors on an interrupted thread
        // (an async cancel(true)), so the server cursor stayed open until its idle timeout. See MongoDBBase.closeCursor.
        final List<Document> rowList = MongoDBBase.fetchAll(findIterable);
        final Dataset dataset = MongoDBBase.extractData(selectPropNames, rowList, rowType);

        if (rowList.isEmpty()) {
            return dataset;
        }

        // Overwrite only the dotted columns in place: rebuilding through Dataset.columns(...) copies every column,
        // holding the whole result twice. The extracted Dataset is unfrozen and has one row per returned document.
        final List<String> columnNames = dataset.columnNames();
        final int rowCount = rowList.size();

        for (int columnIndex = 0, columnCount = columnNames.size(); columnIndex < columnCount; columnIndex++) {
            final String columnName = columnNames.get(columnIndex);

            if (columnName.indexOf('.') >= 0) {
                final List<String> path = MongoDBBase.splitPath(columnName);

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

    private static boolean hasDottedName(final Collection<String> propNames) {
        for (final String propName : propNames) {
            if (propName != null && propName.indexOf('.') >= 0) {
                return true;
            }
        }

        return false;
    }

    // A repeated name (["a", "a"]) counts as one: the projection holds that field once, so every returned document has the
    // same single value field as for ["a"] and is read as that one value.
    private static boolean hasSingleUniquePropName(final Collection<String> propNames) {
        if (propNames == null || propNames.isEmpty()) {
            return false;
        } else if (propNames.size() == 1) {
            return true;
        }

        final Iterator<String> iter = propNames.iterator();
        final String first = iter.next();

        while (iter.hasNext()) {
            if (!Objects.equals(first, iter.next())) {
                return false;
            }
        }

        return true;
    }

    /**
     * Executes a query with BSON field projection, filtering, and sorting, returning all results as a Dataset with typed rows.
     *
     * <p>This method combines BSON field projection, filtering, and sorting to retrieve all matching
     * documents with only selected fields. The results are converted to the specified row type
     * and organized in a Dataset for tabular operations.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Get all active users with selected fields:
     * Bson projection = Projections.fields(Projections.include("userId", "name", "email"));
     * Bson filter = Filters.eq("status", "active");
     * Bson sort = Sorts.ascending("name");
     * Dataset users = executor.query(projection, filter, sort, User.class); // all active users by name, only the projected fields; 0 rows and NO columns if none match
     *
     * // Export sorted projected data:
     * users.toCsv(new File("active_users.csv"));
     *
     * // Process data (when nothing matched, getColumn throws IllegalArgumentException: the Dataset has no columns):
     * List<String> emails = users.getColumn("email");
     * }</pre>
     *
     * @param projection BSON projection specification for field selection (null for all fields)
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param sort BSON sort specification for result ordering (null for natural order)
     * @param rowType the Dataset row type: a bean class, a Map or {@link Document} class, or a single-value class (see
     *        {@linkplain MongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types}), which needs a projection that leaves
     *        one field, so it must exclude {@code _id} unless {@code _id} is that field (for example
     *        {@code Projections.fields(Projections.include("v"), Projections.excludeId())} gives the column {@code v})
     * @return a Dataset containing all matching query results with projected fields and typed rows; when no document matches
     *         it is empty and has no columns, since the field names inside a {@code Bson} projection are not known (use
     *         {@link #query(Collection, Bson, Bson, Class)} to keep the selected columns)
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null or is not a supported row type (such as
     *         {@code String}, {@code MutableInt} or {@code Pair}), or if a returned document cannot be converted to a bean {@code rowType}, or if
     *         {@code rowType} is a single-value class and a returned document holds two or more fields besides {@code _id} or a field other
     *         than the one column's, or documents are returned and none of them holds a field, or a value cannot be converted to it (thrown
     *         once the documents are fetched; see {@linkplain MongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types})
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean or map, or invoking a bean accessor, fails
     */
    public Dataset query(final Bson projection, final Bson filter, final Bson sort, final Class<?> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, RuntimeException {
        return query(projection, filter, sort, 0, Integer.MAX_VALUE, rowType);
    }

    /**
     * Executes a query with field projection, filtering, sorting, and pagination, returning the results as a Dataset with typed rows.
     *
     * <p>This method combines field projection, filtering, sorting, and pagination to efficiently retrieve
     * a specific subset of documents with only selected fields. The results are converted to the specified row type
     * and organized in a Dataset for tabular operations.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Get page 1 of active users with selected fields:
     * Bson projection = Projections.fields(Projections.include("userId", "name", "email"));
     * Bson filter = Filters.eq("status", "active");
     * Bson sort = Sorts.ascending("name");
     * Dataset userPage = executor.query(projection, filter, sort, 0, 50, User.class); // up to 50 active users by name, only the projected fields; 0 rows and NO columns if none match
     *
     * // Export paginated sorted projected data:
     * userPage.toCsv(new File("active_users_page1.csv"));
     *
     * // Process paginated data (when nothing matched, getColumn throws IllegalArgumentException: the Dataset has no columns):
     * List<String> emails = userPage.getColumn("email");
     * }</pre>
     *
     * @param projection BSON projection specification for field selection (null for all fields)
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param sort BSON sort specification for result ordering (null for natural order)
     * @param offset number of documents to skip from the beginning (0 for first page)
     * @param count maximum number of documents to return
     * @param rowType the Dataset row type: a bean class, a Map or {@link Document} class, or a single-value class (see
     *        {@linkplain MongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types}), which needs a projection that leaves
     *        one field, so it must exclude {@code _id} unless {@code _id} is that field (for example
     *        {@code Projections.fields(Projections.include("v"), Projections.excludeId())} gives the column {@code v})
     * @return a Dataset containing the paginated query results with projected fields and typed rows; when no document matches
     *         it is empty and has no columns, since the field names inside a {@code Bson} projection are not known (use
     *         {@link #query(Collection, Bson, Bson, int, int, Class)} to keep the selected columns)
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code offset} is negative, or if {@code count} is negative, or if {@code
     *         rowType} is null or is not a supported row type (such as {@code String}, {@code MutableInt} or {@code Pair}), or if a returned
     *         document cannot be converted to a bean {@code rowType}, or if {@code rowType} is a single-value class and a returned document
     *         holds two or more fields besides {@code _id} or a field other than the one column's, or documents are returned and none of
     *         them holds a field, or a value cannot be converted to it (thrown once the documents are fetched; see
     *         {@linkplain MongoCollectionExecutor##single-value-rows Single-Value Dataset Row Types})
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean or map, or invoking a bean accessor, fails
     */
    public Dataset query(final Bson projection, final Bson filter, final Bson sort, final int offset, final int count, final Class<?> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, RuntimeException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNegative(offset, cs.offset);
        N.checkArgNotNegative(count, cs.count);
        MongoDBBase.checkResultClass(rowType);

        final FindIterable<Document> findIterable = executeQuery(projection, filter, sort, offset, count);

        return MongoDBBase.extractData(findIterable, rowType);
    }

    /**
     * Creates a stream of all documents in the collection.
     *
     * <p>This method returns a lazy stream of all documents in the collection without any filtering.
     * The stream provides functional programming capabilities for processing large result sets
     * efficiently with automatic cursor management and resource cleanup.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Process all documents in the collection:
     * executor.stream() // returns a lazy Stream over every document; closing it (or completing a terminal op) releases the cursor
     *         .filter(doc -> doc.getInteger("age", 0) > 18)
     *         .limit(100)
     *         .forEach(doc -> processAdultDocument(doc));
     *
     * // Count documents with functional operations:
     * long activeCount = executor.stream()
     *                           .filter(doc -> "active".equals(doc.getString("status")))
     *                           .count();
     *
     * // Transform and collect:
     * List<String> names = executor.stream()
     *                              .map(doc -> doc.getString("name"))
     *                              .filter(Objects::nonNull)
     *                              .collect(Collectors.toList());
     * }</pre>
     *
     * <p>The cursor is opened by this call. Further MongoDB, decoding, or result conversion failures can occur while consuming the returned
     * stream.</p>
     *
     * @return a Stream of Document objects representing all documents in the collection
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see Stream
     * @see #stream(Class)
     * @see #stream(Bson)
     */
    public Stream<Document> stream() throws CodecConfigurationException, IllegalStateException, MongoException {
        return stream(Document.class);
    }

    /**
     * Creates a typed stream of all documents in the collection with automatic conversion.
     *
     * <p>This method returns a lazy stream of all documents in the collection, with each document
     * automatically converted to the specified type. This provides type safety and eliminates
     * the need for manual conversion in stream operations while maintaining efficient lazy evaluation.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Process all users with type safety:
     * executor.stream(User.class) // returns a lazy Stream of every document converted to User
     *         .filter(User::isActive)
     *         .map(User::getEmail)
     *         .filter(Objects::nonNull)
     *         .forEach(email -> sendNotification(email));
     *
     * executor.stream((Class<User>) null); // throws IllegalArgumentException (rowType must not be null; no cursor opened)
     *
     * // Collect typed results:
     * List<User> activeAdults = executor.stream(User.class)
     *                                  .filter(user -> user.getAge() > 18)
     *                                  .filter(User::isActive)
     *                                  .collect(Collectors.toList());
     *
     * // Use with Maps for flexible processing:
     * executor.stream(Map.class)
     *         .filter(map -> "premium".equals(map.get("tier")))
     *         .forEach(this::processPremiumAccount);
     * }</pre>
     *
     * <p>The cursor is opened by this call. Further MongoDB, decoding, or result conversion failures can occur while consuming the returned
     * stream.</p>
     *
     * @param <T> the target type for each document in the stream
     * @param rowType the target type for conversion of each document
     * @return a Stream of typed objects representing all documents in the collection
     * @throws IllegalArgumentException if {@code rowType} is null
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see Stream
     * @see #stream()
     * @see #stream(Bson, Class)
     */
    public <T> Stream<T> stream(final Class<T> rowType) throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        N.checkArgNotNull(rowType, cs.rowType);

        final Function<Document, T> mapper = rowType.isAssignableFrom(Document.class) ? null : toEntity(rowType);
        final MongoCursor<Document> cursor = coll.find().iterator();

        if (mapper == null) {
            return (Stream<T>) Stream.of(cursor).onClose(closeHandler(cursor));
        } else {
            return Stream.of(cursor).map(mapper).onClose(closeHandler(cursor));
        }
    }

    /**
     * Creates a filtered stream of documents from the collection.
     *
     * <p>This method returns a lazy stream of documents matching the specified filter criteria.
     * The stream provides efficient processing of filtered result sets with automatic cursor
     * management and resource cleanup. This is ideal for functional processing of query results.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Process active users:
     * Bson activeFilter = Filters.eq("status", "active");
     * executor.stream(activeFilter) // returns a lazy Stream of the matching documents
     *         .filter(doc -> doc.getDate("lastLogin").after(thirtyDaysAgo))
     *         .forEach(doc -> updateActivityScore(doc));
     *
     * // Find and process premium accounts:
     * Bson premiumFilter = Filters.eq("accountType", "premium");
     * Optional<Document> firstExpired = executor.stream(premiumFilter)
     *                                          .filter(doc -> doc.getDate("expiresAt").before(new Date()))
     *                                          .findFirst();
     *
     * // Aggregate data with streams:
     * double avgAge = executor.stream(Filters.exists("age"))
     *                        .mapToInt(doc -> doc.getInteger("age", 0))
     *                        .average()
     *                        .orElse(0.0);
     * }</pre>
     *
     * <p>The cursor is opened by this call. Further MongoDB, decoding, or result conversion failures can occur while consuming the returned
     * stream.</p>
     *
     * @param filter BSON filter criteria to match documents (must not be null)
     * @return a Stream of Document objects matching the filter criteria
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see Stream
     * @see #stream(Bson, Class)
     * @see com.mongodb.client.model.Filters
     */
    public Stream<Document> stream(final Bson filter) throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        return stream(filter, Document.class);
    }

    /**
     * Creates a filtered, typed stream of documents with automatic conversion.
     *
     * <p>This method combines filtering and type conversion to return a lazy stream of documents
     * matching the specified criteria, with each document automatically converted to the target type.
     * This provides both query filtering and type safety in a single operation.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Process active users with type safety:
     * Bson activeFilter = Filters.eq("status", "active");
     * executor.stream(activeFilter, User.class)
     *         .filter(user -> user.getLastLoginDate().after(recentDate))
     *         .map(User::getEmail)
     *         .forEach(this::sendWelcomeBackEmail);
     *
     * // Find high-value orders:
     * Bson highValueFilter = Filters.gte("total", 1000.0);
     * List<Order> highValueOrders = executor.stream(highValueFilter, Order.class)
     *                                      .filter(order -> order.getStatus() == OrderStatus.PENDING)
     *                                      .collect(Collectors.toList());
     *
     * // Process as Maps for flexible handling:
     * executor.stream(Filters.eq("category", "electronics"), Map.class)
     *         .filter(map -> (Double) map.get("rating") > 4.0)
     *         .limit(10)
     *         .forEach(this::processHighRatedProduct);
     * }</pre>
     *
     * <p>The cursor is opened by this call. Further MongoDB, decoding, or result conversion failures can occur while consuming the returned
     * stream.</p>
     *
     * @param <T> the target type for each document in the stream
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param rowType the target type for conversion of each document
     * @return a Stream of typed objects matching the filter criteria
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see Stream
     * @see #stream(Bson)
     * @see #stream(Bson, int, int, Class)
     */
    public <T> Stream<T> stream(final Bson filter, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        return stream(null, filter, rowType);
    }

    /**
     * Creates a paginated stream of filtered documents with type conversion.
     *
     * <p>This method provides pagination support for large result sets by specifying
     * an offset and count. Useful for implementing pagination in web applications
     * or processing large datasets in chunks.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Get page 3 with 20 items per page
     * executor.stream(filter, 40, 20, Product.class)
     *         .forEach(this::displayProduct);
     * }</pre>
     *
     * <p>The cursor is opened by this call. Further MongoDB, decoding, or result conversion failures can occur while consuming the returned
     * stream.</p>
     *
     * @param <T> the target type for each document
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param offset number of documents to skip (must be {@code >= 0})
     * @param count maximum number of documents to return (must be {@code >= 0})
     * @param rowType the target type for conversion of each document
     * @return a Stream of typed objects with pagination applied
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code offset} is negative, or if {@code count} is negative, or if {@code
     *         rowType} is null
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public <T> Stream<T> stream(final Bson filter, final int offset, final int count, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        return stream(null, filter, offset, count, rowType);
    }

    /**
     * Creates a stream with projection and filtering.
     *
     * <p>This method allows specifying which fields to include in the results,
     * reducing network traffic and improving performance when only specific
     * fields are needed.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Get only name and email fields
     * List<String> fields = Arrays.asList("name", "email");
     * executor.stream(fields, filter, User.class)
     *         .forEach(this::processUser);
     * }</pre>
     *
     * <p>The cursor is opened by this call. Further MongoDB, decoding, or result conversion failures can occur while consuming the returned
     * stream.</p>
     *
     * @param <T> the target type for each document
     * @param selectPropNames collection of field names to include in projection (null for all fields)
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param rowType the target type for conversion of each document
     * @return a Stream of typed objects with specified fields
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null, or if {@code selectPropNames} contains a
     *         null name (the driver rejects it while encoding the query)
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public <T> Stream<T> stream(final Collection<String> selectPropNames, final Bson filter, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        return stream(selectPropNames, filter, 0, Integer.MAX_VALUE, rowType);
    }

    /**
     * Creates a paginated stream with projection and filtering.
     *
     * <p>Combines projection, filtering, and pagination for maximum control over
     * query results. This is the most flexible streaming method for basic queries.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Get specific fields with pagination
     * List<String> fields = Arrays.asList("name", "status");
     * executor.stream(fields, filter, 0, 100, User.class)
     *         .collect(Collectors.toList());
     * }</pre>
     *
     * <p>The cursor is opened by this call. Further MongoDB, decoding, or result conversion failures can occur while consuming the returned
     * stream.</p>
     *
     * @param <T> the target type for each document
     * @param selectPropNames collection of field names to include in projection (null for all fields)
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param offset number of documents to skip
     * @param count maximum number of documents to return
     * @param rowType the target type for conversion of each document
     * @return a Stream of typed objects
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code offset} is negative, or if {@code count} is negative, or if {@code
     *         rowType} is null, or if {@code selectPropNames} contains a null name and {@code count} is positive (the driver rejects it while
     *         encoding the query; a {@code count} of 0 sends no projection)
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public <T> Stream<T> stream(final Collection<String> selectPropNames, final Bson filter, final int offset, final int count, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        return stream(selectPropNames, filter, null, offset, count, rowType);
    }

    /**
     * Creates a sorted stream with projection and filtering.
     *
     * <p>Adds sorting capability to the stream, allowing results to be ordered
     * by one or more fields before processing.</p>
     *
     * <p>When exactly one field is selected (a repeated name, as in {@code ["a", "a"]}, counts as one field) into a
     * single-value {@code rowType}, that field's value is extracted
     * directly (a dotted path such as {@code address.city} resolves the nested value), and a document that lacks
     * the field yields a {@code null} element instead of its converted {@code _id}. Result types that can directly
     * hold a {@link Document} (such as {@code Object} or {@link Bson}) receive the raw projected documents.</p>
     *
     * <p>The selected scalar field is captured when the stream is created. Reusing or changing the supplied field-name
     * collection while consuming the stream does not change which field is read from its rows.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Get users sorted by creation date
     * Bson sort = Sorts.descending("createdAt");
     * executor.stream(fields, filter, sort, User.class)
     *         .limit(10)
     *         .forEach(this::displayRecentUser);
     * }</pre>
     *
     * <p>The cursor is opened by this call. Further MongoDB, decoding, or result conversion failures can occur while consuming the returned
     * stream.</p>
     *
     * @param <T> the target type for each document
     * @param selectPropNames collection of field names to include in projection (null for all fields)
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param sort BSON sort criteria (null for no sorting)
     * @param rowType the target type for conversion of each document
     * @return a sorted Stream of typed objects
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null, or if {@code selectPropNames} contains a
     *         null name (the driver rejects it while encoding the query)
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public <T> Stream<T> stream(final Collection<String> selectPropNames, final Bson filter, final Bson sort, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        return stream(selectPropNames, filter, sort, 0, Integer.MAX_VALUE, rowType);
    }

    /**
     * Creates a fully-featured stream with projection, filtering, sorting, and pagination.
     *
     * <p>This is the most comprehensive streaming method using collection-based projection,
     * providing all query features in a single operation.</p>
     *
     * <p>The selected scalar field is captured when the stream is created. Reusing or changing the supplied field-name
     * collection while consuming the stream does not change which field is read from its rows.</p>
     *
     * <p>When exactly one field is selected (a repeated name, as in {@code ["a", "a"]}, counts as one field) into a
     * single-value {@code rowType}, that field's value is extracted
     * directly (a dotted path such as {@code address.city} resolves the nested value), and a document that lacks
     * the field yields a {@code null} element instead of its converted {@code _id}. Result types that can directly
     * hold a {@link Document} (such as {@code Object} or {@link Bson}) receive the raw projected documents.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Complex query with all features
     * List<String> fields = Arrays.asList("name", "email", "score");
     * Bson filter = Filters.gte("score", 80);
     * Bson sort = Sorts.descending("score");
     * executor.stream(fields, filter, sort, 0, 50, Student.class)
     *         .forEach(this::awardHonor);
     * }</pre>
     *
     * <p>The cursor is opened by this call. Further MongoDB, decoding, or result conversion failures can occur while consuming the returned
     * stream.</p>
     *
     * @param <T> the target type for each document
     * @param selectPropNames collection of field names to include in projection (null for all fields)
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param sort BSON sort criteria (null for no sorting)
     * @param offset number of documents to skip
     * @param count maximum number of documents to return
     * @param rowType the target type for conversion of each document
     * @return a Stream of typed objects matching the projection, filter, sort, and pagination constraints
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code offset} is negative, or if {@code count} is negative, or if {@code
     *         rowType} is null, or if {@code selectPropNames} contains a null name and {@code count} is positive (the driver rejects it while
     *         encoding the query; a {@code count} of 0 sends no projection)
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public <T> Stream<T> stream(final Collection<String> selectPropNames, final Bson filter, final Bson sort, final int offset, final int count,
            final Class<T> rowType) throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNegative(offset, cs.offset);
        N.checkArgNotNegative(count, cs.count);
        N.checkArgNotNull(rowType, cs.rowType);

        final Function<Document, T> mapper = rowType.isAssignableFrom(Document.class) ? null : toEntity(rowType, selectPropNames);
        final MongoCursor<Document> cursor = query(selectPropNames, filter, sort, offset, count).iterator();

        if (mapper == null) {
            return (Stream<T>) Stream.of(cursor).onClose(closeHandler(cursor));
        } else {
            return Stream.of(cursor).map(mapper).onClose(closeHandler(cursor));
        }
    }

    /**
     * Creates a stream with BSON projection, filtering, and sorting.
     *
     * <p>Uses BSON projection for more complex field selection scenarios,
     * such as including/excluding nested fields or using projection operators.</p>
     *
     * <p>For a single-value {@code rowType}, each document's sole non-{@code _id} field is converted; a document
     * that has only its {@code _id} (for example because it lacks the projected field) has its {@code _id}
     * converted instead. Use {@link #stream(Collection, Bson, Bson, Class)} to get {@code null} for a missing field.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Complex projection with nested fields
     * Bson projection = Projections.fields(
     *     Projections.include("name", "address.city"),
     *     Projections.excludeId()
     * );
     * executor.stream(projection, filter, sort, User.class)
     *         .forEach(this::processUser);
     * }</pre>
     *
     * <p>The cursor is opened by this call. Further MongoDB, decoding, or result conversion failures can occur while consuming the returned
     * stream.</p>
     *
     * @param <T> the target type for each document
     * @param projection BSON projection document (null for all fields)
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param sort BSON sort criteria (null for no sorting)
     * @param rowType the target type for conversion of each document
     * @return a Stream of typed objects with the specified projection applied
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public <T> Stream<T> stream(final Bson projection, final Bson filter, final Bson sort, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        return stream(projection, filter, sort, 0, Integer.MAX_VALUE, rowType);
    }

    /**
     * Creates a fully-featured stream with BSON projection.
     *
     * <p>The most flexible streaming method, supporting BSON projection for
     * complex field selection along with all other query features.</p>
     *
     * <p>For a single-value {@code rowType}, each document's sole non-{@code _id} field is converted; a document
     * that has only its {@code _id} (for example because it lacks the projected field) has its {@code _id}
     * converted instead. Use {@link #stream(Collection, Bson, Bson, int, int, Class)} to get {@code null} for a
     * missing field.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Advanced query with all features
     * Bson projection = Projections.fields(
     *     Projections.include("scores"),
     *     Projections.elemMatch("scores", Filters.gte("value", 90))
     * );
     * executor.stream(projection, filter, sort, 0, 10, Student.class)
     *         .forEach(this::processTopScorer);
     * }</pre>
     *
     * <p>The cursor is opened by this call. Further MongoDB, decoding, or result conversion failures can occur while consuming the returned
     * stream.</p>
     *
     * @param <T> the target type for each document
     * @param projection BSON projection document (null for all fields)
     * @param filter BSON filter criteria to match documents (must not be null)
     * @param sort BSON sort criteria (null for no sorting)
     * @param offset number of documents to skip
     * @param count maximum number of documents to return
     * @param rowType the target type for conversion of each document
     * @return a Stream of typed objects matching the projection, filter, sort, and pagination constraints
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code offset} is negative, or if {@code count} is negative, or if {@code
     *         rowType} is null
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public <T> Stream<T> stream(final Bson projection, final Bson filter, final Bson sort, final int offset, final int count, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNegative(offset, cs.offset);
        N.checkArgNotNegative(count, cs.count);
        N.checkArgNotNull(rowType, cs.rowType);

        final Function<Document, T> mapper = rowType.isAssignableFrom(Document.class) ? null : toEntity(rowType);
        final MongoCursor<Document> cursor = executeQuery(projection, filter, sort, offset, count).iterator();

        if (mapper == null) {
            return (Stream<T>) Stream.of(cursor).onClose(closeHandler(cursor));
        } else {
            return Stream.of(cursor).map(mapper).onClose(closeHandler(cursor));
        }
    }

    /**
     * Lock-free one-shot close handler that clears its {@link MongoCursor} reference on first invocation so a retained closed
     * {@link Stream} cannot pin the closed cursor and its decoded batch buffer in memory.
     */
    private static final class CursorCloseHandler extends AtomicReference<MongoCursor<?>> implements Runnable {
        private static final long serialVersionUID = 1L;

        CursorCloseHandler(final MongoCursor<?> cursor) {
            super(cursor);
        }

        @Override
        public void run() {
            final MongoCursor<?> cursor = getAndSet(null);

            if (cursor != null) {
                MongoDBBase.closeCursor(cursor);
            }
        }
    }

    /**
     * Returns the close handler of a stream over {@code cursor}: it closes the cursor once (as {@link Fn#close(AutoCloseable)}
     * does), through {@link MongoDBBase#closeCursor(MongoCursor)}.
     *
     * @param cursor the cursor the stream reads
     * @return the close handler
     */
    private static Runnable closeHandler(final MongoCursor<?> cursor) {
        // Not Fn.close(cursor): a stream closed on an interrupted thread (for example by a task cancelled with cancel(true)
        // while it consumed the stream) closed the cursor with the interrupt status set, which skips killCursors, so the
        // server cursor stayed open until its idle timeout (proven live). closeCursor clears and restores the status.
        return new CursorCloseHandler(cursor);
    }

    /**
     * Converts a FindIterable result to an entity of the specified type.
     *
     * <p>Internal helper method that retrieves the first document from a FindIterable
     * and converts it to the target type. Returns null if no document is found.</p>
     *
     * @param <T> the target type
     * @param findIterable the MongoDB find result
     * @param rowType the target class for conversion
     * @return the converted entity or null if no document found
     * @throws CodecConfigurationException if a request value or result document has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws IllegalArgumentException if the first document has multiple non-{@code _id} fields for a scalar {@code rowType}, or a value that
     *         cannot be converted to {@code rowType}
     * @throws ArrayStoreException if the result type is a reference-array type and a returned document value converted to its component
     *         type is still not an instance of it (a value that cannot be converted to it fails with {@link IllegalArgumentException})
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating the requested map, collection, or bean, or invoking a bean accessor, fails
     */
    private static <T> T toEntity(final FindIterable<Document> findIterable, final Class<T> rowType)
            throws CodecConfigurationException, IllegalStateException, MongoException, IllegalArgumentException, ArrayStoreException, RuntimeException {
        if (findIterable == null) {
            return null;
        }

        final Document doc = findIterable.first();

        return toEntity(doc, rowType);
    }

    /**
     * Converts a Document to an entity of the specified type.
     *
     * <p>Internal helper method for converting a single Document to the target type.
     * Returns null if the document is null, or if it is empty and the requested type is scalar.
     * Result types that can directly hold a {@link Document} (such as {@code Object}, {@link Bson},
     * {@code Map} or {@code Document}) receive the document itself, matching {@code list}/{@code stream}.</p>
     *
     * @param <T> the target type
     * @param doc the document to convert
     * @param rowType the target class for conversion
     * @return the converted result, or null for a null document or an empty scalar result
     * @throws IllegalArgumentException if {@code doc} has multiple non-{@code _id} fields for a scalar {@code rowType}, or a value that cannot be
     *         converted to {@code rowType}
     * @throws ArrayStoreException if the result type is a reference-array type and a returned document value converted to its component
     *         type is still not an instance of it (a value that cannot be converted to it fails with {@link IllegalArgumentException})
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating the requested map, collection, or bean, or invoking a bean accessor, fails
     */
    private static <T> T toEntity(final Document doc, final Class<T> rowType) throws IllegalArgumentException, ArrayStoreException, RuntimeException {
        // Same short-circuit as list/stream/findFirst: without it, readRow's scalar fallback rejects a
        // multi-field document requested as Object/Bson (and converts the sole value of a single-field one).
        if (rowType != null && rowType.isAssignableFrom(Document.class)) {
            return (T) doc;
        }

        return shouldReturnNullForEmptyDocument(doc, rowType) ? null : MongoDBBase.readRow(doc, rowType);
    }

    /**
     * Creates a function that converts Documents to entities.
     *
     * <p>Internal helper that returns a reusable function for converting
     * Documents to the specified entity type within stream operations.</p>
     *
     * @param <T> the target type
     * @param rowType the target class for conversion
     * @return a Function that converts Documents to entities
     */
    private static <T> Function<Document, T> toEntity(final Class<T> rowType) {
        return doc -> toEntity(doc, rowType);
    }

    private static <T> Function<Document, T> toEntity(final Class<T> rowType, final Collection<String> selectPropNames) {
        if (isSingleValueType(rowType) && hasSingleUniquePropName(selectPropNames)) {
            return singleFieldScalarMapper(selectPropNames.iterator().next(), rowType);
        }

        return toEntity(rowType);
    }

    private static <T> Function<Document, T> singleFieldScalarMapper(final String propName, final Class<T> rowType) {
        if (propName == null) {
            // Defer null propName validation until a non-null row is actually read, matching stream/findFirst contracts.
            return doc -> {
                if (doc == null) {
                    return null;
                }

                N.checkArgNotNull(propName, cs.propName);
                return null;
            };
        } else if (propName.indexOf('.') < 0) {
            return doc -> {
                if (doc == null) {
                    return null;
                }

                final Object value = doc.get(propName);

                return value == null ? null : MongoDBBase.convertBsonValue(value, rowType);
            };
        } else {
            // Capture the projection once, and reuse its parsed path for every row instead of allocating per row.
            final List<String> path = MongoDBBase.splitPath(propName);

            return doc -> {
                if (doc == null) {
                    return null;
                }

                final Object value = doc.getEmbedded(path, Object.class);

                return value == null ? null : MongoDBBase.convertBsonValue(value, rowType);
            };
        }
    }

    /**
     * Converts a returned document, honoring an explicit single-property projection.
     *
     * @param <T> the requested result type
     * @param doc the source document
     * @param rowType the requested result type
     * @param selectPropNames the selected property names, or null to include all properties
     * @return the converted result, or null when no result value is available
     * @throws IllegalArgumentException if a returned value cannot be converted to {@code rowType}, or a scalar result has multiple
     *         non-{@code _id} fields, or if a single selected property name is null and a scalar value is extracted from a returned
     *         document
     * @throws ClassCastException if a dotted property path traverses a non-null value that is not a Document
     * @throws ArrayStoreException if the result type is a reference-array type and a returned document value converted to its component
     *         type is still not an instance of it (a value that cannot be converted to it fails with {@link IllegalArgumentException})
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating the requested map, collection, or bean, or invoking a bean accessor, fails
     */
    private static <T> T toEntity(final Document doc, final Class<T> rowType, final Collection<String> selectPropNames)
            throws IllegalArgumentException, ClassCastException, ArrayStoreException, RuntimeException {
        if (doc == null) {
            return null;
        }

        // With a single named projection, a missing value is not the document's _id. readRow's
        // generic scalar fallback cannot know which field was requested and otherwise converts _id,
        // producing a fabricated result for findFirst/stream when the projected field is absent.
        if (isSingleValueType(rowType) && hasSingleUniquePropName(selectPropNames)) {
            final Object value = getPropValueByPath(doc, selectPropNames.iterator().next());

            return value == null ? null : MongoDBBase.convertBsonValue(value, rowType);
        }

        return toEntity(doc, rowType);
    }

    private static boolean isSingleValueType(final Class<?> rowType) {
        // Binary, Code, Symbol and most BsonValue classes report a bean Type (they have getters), but MongoDBBase.readRow/toList read
        // such a row type as ONE value from the document's sole field. Routed as beans here, a single-field projection of a document
        // lacking the field converted its _id instead of yielding null, and the embedded-_id grouping guard was skipped.
        // WHY TimeZone (and every subclass) too: MongoDBBase reads it as one value, the stored zone id, although its Type is a
        // bean (getID/setID). Routed as a bean, a document lacking the one selected field had its _id read as the zone (a
        // String _id naming a zone gave that zone, any other _id failed), and a dotted field or group key converted its
        // parent document; the Dataset column of a dotted field held the unconverted String.
        if (MongoDBBase.isBsonValueClass(rowType) || TimeZone.class.isAssignableFrom(rowType)) {
            return true;
        }

        final Type<?> targetType = N.typeOf(rowType);

        return targetType.isObjectArray() == false && targetType.isCollection() == false && targetType.isMap() == false && targetType.isBean() == false;
    }

    /**
     * Whether a single-value grouping/distinct pipeline for {@code rowType} must drop the {@code null} group key server-side.
     *
     * <p>readRow converts an {@code {_id: null}} row to {@code N.defaultValueOf(rowType)}: {@code null} for a plain wrapper or
     * reference type (emitted as a {@code null} element), but a real-looking value for a primitive ({@code 0}, {@code false})
     * and a non-null empty holder for {@code Optional}, {@code OptionalInt}, {@code u.Optional}, {@code u.Nullable} and similar.
     * Those would masquerade as a group, so they are filtered out with the {@link #nonNullGroupKeyMatch(String)} stage. Shared by
     * {@link MongoCollectionMapper#distinct(String)} so the mapper and the executor agree.</p>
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
     * Shared by {@link MongoCollectionMapper#distinct(String)}.</p>
     *
     * @param keyPath the path of the group key in the {@code $group} output, such as {@code "_id"} or {@code "_id.a.b"}
     * @return the {@code $match} stage
     */
    static Document nonNullGroupKeyMatch(final String keyPath) {
        return new Document("$match",
                new Document("$expr", new Document("$ne", Arrays.asList(new Document("$ifNull", Arrays.asList("$" + keyPath, null)), null))));
    }

    private static boolean shouldReturnNullForEmptyDocument(final Document doc, final Class<?> rowType) {
        if (doc == null) {
            return true;
        }

        if (doc.isEmpty() == false) {
            return false;
        }

        return rowType != null && isSingleValueType(rowType);
    }

    /**
     * Executes a query with field projection.
     *
     * <p>Internal method that constructs and executes a MongoDB query with
     * the specified field projection, filter, sort, and pagination.</p>
     *
     * @param selectPropNames BSON field names to include in projection
     * @param filter query filter
     * @param sort sort criteria
     * @param offset number of documents to skip
     * @param count maximum number of documents
     * @return FindIterable for the query results
     * @throws IllegalArgumentException if {@code filter} is null, or {@code offset} or {@code count} is negative
     */
    private FindIterable<Document> query(final Collection<String> selectPropNames, final Bson filter, final Bson sort, final int offset, final int count)
            throws IllegalArgumentException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNegative(offset, cs.offset);
        N.checkArgNotNegative(count, cs.count);

        if (count == 0 || N.isEmpty(selectPropNames)) {
            // count == 0 makes executeQuery send the always-false {$expr: false} query without a projection, so none is built: the
            // documented contract is that a null name is rejected (by the driver, while encoding the projection) only for a positive count.
            return executeQuery(null, filter, sort, offset, count);
        } else if (selectPropNames instanceof List) {
            return executeQuery(Projections.include((List<String>) selectPropNames), filter, sort, offset, count);
        } else {
            return executeQuery(Projections.include(new ArrayList<>(selectPropNames)), filter, sort, offset, count);
        }
    }

    /**
     * Executes a MongoDB query with all options.
     *
     * <p>Core internal method that executes the actual MongoDB query with
     * projection, filtering, sorting, and pagination options.</p>
     *
     * @param projection BSON projection
     * @param filter query filter
     * @param sort sort criteria
     * @param offset number of documents to skip
     * @param count maximum number of documents
     * @return FindIterable for the query results
     * @throws IllegalArgumentException if {@code filter} is null, or {@code offset} or {@code count} is negative
     */
    private FindIterable<Document> executeQuery(final Bson projection, final Bson filter, final Bson sort, final int offset, final int count)
            throws IllegalArgumentException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNegative(offset, cs.offset);
        N.checkArgNotNegative(count, cs.count);

        if (logger.isDebugEnabled()) {
            final var namespace = coll.getNamespace();
            logger.debug("Querying collection {} with filter: {}", namespace == null ? null : namespace.getFullName(), filter);
        }

        if (count == 0) {
            // The MongoDB driver treats limit(0) as "no limit" (return all matching documents).
            // A request for zero documents must yield zero documents, so use an always-false filter.
            return coll.find(new Document(_$EXPR, false));
        }

        FindIterable<Document> findIterable = coll.find(filter);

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

        return findIterable;
    }

    /**
     * Creates a change stream to monitor all changes in the collection.
     *
     * <p>Change streams allow applications to access real-time data changes
     * without the complexity and risk of tailing the oplog. Returns a change
     * stream that monitors all changes in the collection.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * executor.watch() // returns a ChangeStreamIterable; iterating it (e.g. forEach) blocks and yields change events as they occur
     *     .forEach(change -> System.out.println("Change: " + change));
     * }</pre>
     *
     * <p>The returned change-stream iterable executes when its cursor is opened or consumed. A {@link MongoException} from that operation is
     * raised by cursor creation or iteration.</p>
     *
     * @return a ChangeStreamIterable for monitoring collection changes
     * @see ChangeStreamIterable
     */
    public ChangeStreamIterable<Document> watch() {
        return coll.watch();
    }

    /**
     * Creates a typed change stream to monitor collection changes.
     *
     * <p>Similar to watch(), but each change event's {@code ChangeStreamDocument.fullDocument} is
     * decoded as the specified type for type-safe change processing. The iterated elements are still
     * {@code ChangeStreamDocument<T>} change events, not {@code T} instances.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * executor.watch(UserChange.class) // returns a ChangeStreamIterable whose fullDocument is decoded as UserChange
     *     .forEach(change -> processUserChange(change));
     * }</pre>
     *
     * <p>The returned change-stream iterable executes when its cursor is opened or consumed. A {@link MongoException} from that operation is
     * raised by cursor creation or iteration.</p>
     *
     * @param <T> the type to decode each change event's full document into
     * @param rowType the class to decode each change event's full document into (must not be null)
     * @return a typed ChangeStreamIterable
     * @throws IllegalArgumentException if {@code rowType} is null
     * @throws CodecConfigurationException if the codec registry of the underlying collection has no codec for {@code rowType} (the driver
     *         looks it up when it creates the iterable, so this call throws before any server is contacted; the {@link MongoDBBase} registry of
     *         a collection obtained by name has one for every class)
     */
    public <T> ChangeStreamIterable<T> watch(final Class<T> rowType) throws IllegalArgumentException, CodecConfigurationException {
        N.checkArgNotNull(rowType, cs.rowType);

        return coll.watch(rowType);
    }

    /**
     * Creates a change stream with an aggregation pipeline.
     *
     * <p>Allows filtering and transforming change events using an aggregation
     * pipeline. Useful for monitoring specific types of changes.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Bson> pipeline = Arrays.asList(
     *     Aggregates.match(Filters.in("operationType", "insert", "update"))
     * );
     * executor.watch(pipeline) // returns a ChangeStreamIterable emitting only insert/update change events
     *     .forEach(change -> processChange(change));
     * }</pre>
     *
     * <p>The returned change-stream iterable executes when its cursor is opened or consumed. A {@link MongoException} from that operation is
     * raised by cursor creation or iteration. A {@code null} stage in {@code pipeline} is not rejected by this call: the driver throws an
     * {@link IllegalArgumentException} when the cursor is opened, before contacting a server.</p>
     *
     * @param pipeline aggregation pipeline to apply to change events (must not be null)
     * @return a filtered ChangeStreamIterable
     * @throws IllegalArgumentException if {@code pipeline} is null
     */
    public ChangeStreamIterable<Document> watch(final List<? extends Bson> pipeline) throws IllegalArgumentException {
        N.checkArgNotNull(pipeline, cs.pipeline);

        return coll.watch(pipeline);
    }

    /**
     * Creates a typed change stream with an aggregation pipeline.
     *
     * <p>Combines pipeline filtering with typed decoding of each change event's
     * {@code ChangeStreamDocument.fullDocument}. The iterated elements are still
     * {@code ChangeStreamDocument<T>} change events, not {@code T} instances.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Bson> pipeline = Arrays.asList(
     *     Aggregates.match(Filters.eq("fullDocument.status", "critical"))
     * );
     * executor.watch(pipeline, Alert.class) // returns a ChangeStreamIterable of critical-status change events whose fullDocument is decoded as Alert
     *     .forEach(change -> sendNotification(change.getFullDocument()));
     * }</pre>
     *
     * <p>The returned change-stream iterable executes when its cursor is opened or consumed. A {@link MongoException} from that operation is
     * raised by cursor creation or iteration. A {@code null} stage in {@code pipeline} is not rejected by this call: the driver throws an
     * {@link IllegalArgumentException} when the cursor is opened, before contacting a server.</p>
     *
     * @param <T> the type to decode each change event's full document into
     * @param pipeline aggregation pipeline to apply (must not be null)
     * @param rowType the class to decode each change event's full document into (must not be null)
     * @return a filtered and typed ChangeStreamIterable
     * @throws IllegalArgumentException if {@code pipeline} is null, or if {@code rowType} is null
     * @throws CodecConfigurationException if the codec registry of the underlying collection has no codec for {@code rowType} (the driver
     *         looks it up when it creates the iterable, so this call throws before any server is contacted; the {@link MongoDBBase} registry of
     *         a collection obtained by name has one for every class)
     */
    public <T> ChangeStreamIterable<T> watch(final List<? extends Bson> pipeline, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException {
        N.checkArgNotNull(pipeline, cs.pipeline);
        N.checkArgNotNull(rowType, cs.rowType);

        return coll.watch(pipeline, rowType);
    }

    /**
     * Inserts a single document into the collection (blocking operation).
     *
     * <p>This method inserts a single document into the collection. The object can be a {@link Document},
     * a {@link java.util.Map}, or any bean class with getter/setter methods. Non-{@code Document} inputs
     * are converted via {@link MongoDBBase#toDocument(Object)} — for entity beans this flattens readable
     * properties into a {@code Document}, <i>dropping properties whose getter returns {@code null}</i>
     * (so absent fields are simply not written rather than written as null); {@link java.util.Map}
     * inputs are copied entry-for-entry, including null values.</p>
     *
     * <p><b>Note:</b> This method performs a blocking operation. For non-blocking operations, use {@link #async()}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Insert a Document:
     * Document userDoc = new Document("name", "John")
     *                      .append("email", "john@example.com")
     *                      .append("age", 30);
     * InsertOneResult result = executor.insertOne(userDoc); // userDoc is inserted (an _id is generated if absent); result.getInsertedId() exposes it
     *
     * // Insert an entity:
     * User user = new User("Jane", "jane@example.com", 25);
     * executor.insertOne(user); // entity is converted to a Document and inserted (null properties dropped)
     * }</pre>
     *
     * @param obj the object to insert (must not be null) - can be Document, {@code Map<String, Object>}, or entity class with getter/setter methods
     * @return the {@link InsertOneResult} reported by the server (e.g. the generated {@code _id} via {@link InsertOneResult#getInsertedId()})
     * @throws IllegalArgumentException if {@code obj} is null, or if a document value cannot be converted from a Map, bean, or array of String
     *         name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoWriteException if the server rejects the write, for example because a unique index or document validation rule is violated
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see #insertOne(Object, InsertOneOptions)
     * @see #insertMany(Collection)
     * @see #async()
     */
    public InsertOneResult insertOne(final Object obj)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoWriteException, MongoException {
        N.checkArgNotNull(obj, cs.obj);

        return insertOne(obj, null);
    }

    /**
     * Inserts a single document into the collection with additional options.
     *
     * <p>This method provides fine-grained control over the insert operation through InsertOneOptions,
     * including bypassing document validation and attaching a command comment. Write concern is
     * configured on the underlying collection, not on InsertOneOptions. The object is automatically
     * converted to a BSON document.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * User user = new User("Alice", "alice@example.com", 28);
     *
     * // Insert with custom options:
     * InsertOneOptions options = new InsertOneOptions().bypassDocumentValidation(true);
     * InsertOneResult result = executor.insertOne(user, options); // document inserted bypassing schema validation
     * }</pre>
     *
     * @param obj the object to insert (must not be null) - can be Document, {@code Map<String, Object>}, or entity class with getter/setter methods
     * @param options additional options for the insert operation (null uses defaults)
     * @return the {@link InsertOneResult} reported by the server (e.g. the generated {@code _id} via {@link InsertOneResult#getInsertedId()})
     * @throws IllegalArgumentException if {@code obj} is null, or if a document value cannot be converted from a Map, bean, or array of String
     *         name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoWriteException if the server rejects the write, for example because a unique index or document validation rule is violated
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see InsertOneOptions
     * @see #insertOne(Object)
     */
    public InsertOneResult insertOne(final Object obj, final InsertOneOptions options)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoWriteException, MongoException {
        N.checkArgNotNull(obj, cs.obj);

        if (options == null) {
            return coll.insertOne(toDocument(obj));
        } else {
            return coll.insertOne(toDocument(obj), options);
        }
    }

    /**
     * Inserts multiple documents into the collection in a single operation (blocking operation).
     *
     * <p>This method inserts multiple documents into the collection efficiently in a single batch operation.
     * Each object in the collection can be a Document, Map, or entity class. Caller-supplied {@link Document}
     * instances are inserted as-is, so the driver populates a generated {@code _id} on them in place; Maps and
     * entities are converted to new documents, so a generated {@code _id} is not written back to them (read it from
     * {@link InsertManyResult#getInsertedIds()}). Batch operations are more efficient than individual inserts for multiple documents.</p>
     *
     * <p><b>Note:</b> This method performs a blocking operation. For non-blocking operations, use {@link #async()}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Insert multiple entities:
     * List<User> users = Arrays.asList(
     *     new User("John", "john@example.com", 30),
     *     new User("Jane", "jane@example.com", 25),
     *     new User("Bob", "bob@example.com", 35)
     * );
     * InsertManyResult result = executor.insertMany(users); // all 3 users inserted in one batch; result.getInsertedIds() exposes the generated _ids
     * executor.insertMany(List.of()); // throws IllegalArgumentException (objList must not be empty)
     * }</pre>
     *
     * @param objList collection of objects to insert - each can be Document, {@code Map<String, Object>}, or entity class with getter/setter methods
     * @return the {@link InsertManyResult} reported by the server (e.g. the generated {@code _id}s via {@link InsertManyResult#getInsertedIds()})
     * @throws IllegalArgumentException if {@code objList} is null or empty or contains a null document, or if a document value cannot be converted
     *         from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoBulkWriteException if the server reports a write or write-concern error for one or more requests in the batch
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see #insertMany(Collection, InsertManyOptions)
     * @see #insertOne(Object)
     * @see #async()
     */
    public InsertManyResult insertMany(final Collection<?> objList)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoBulkWriteException, MongoException {
        return insertMany(objList, null);
    }

    /**
     * Inserts multiple documents into the collection with additional options.
     *
     * <p>This method provides fine-grained control over the bulk insert operation through InsertManyOptions,
     * including ordered/unordered execution and document validation settings. Write concern is configured
     * on the underlying collection, not on InsertManyOptions.
     * Non-Document objects are converted to BSON documents before insertion. Caller-supplied
     * {@link Document} instances are passed through even in a heterogeneous batch, allowing the driver
     * to populate generated {@code _id} values on those same instances.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<User> users = Arrays.asList(
     *     new User("John", "john@example.com", 30),
     *     new User("Jane", "jane@example.com", 25)
     * );
     *
     * // Insert with unordered execution (faster for large batches):
     * InsertManyOptions options = new InsertManyOptions().ordered(false);
     * InsertManyResult result = executor.insertMany(users, options); // every user is attempted; if any insert fails, the call still throws MongoBulkWriteException
     * }</pre>
     *
     * @param objList collection of objects to insert - each can be Document, {@code Map<String, Object>}, or entity class with getter/setter methods
     * @param options additional options for the insert operation (null uses defaults)
     * @return the {@link InsertManyResult} reported by the server (e.g. the generated {@code _id}s via {@link InsertManyResult#getInsertedIds()})
     * @throws IllegalArgumentException if {@code objList} is null or empty or contains a null document, or if a document value cannot be converted
     *         from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoBulkWriteException if the server reports a write or write-concern error for one or more requests in the batch
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see InsertManyOptions
     * @see #insertMany(Collection)
     */
    public InsertManyResult insertMany(final Collection<?> objList, final InsertManyOptions options)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoBulkWriteException, MongoException {
        N.checkArgNotEmpty(objList, cs.objList);

        final List<Document> docs = toDocument(objList);

        if (options == null) {
            return coll.insertMany(docs);
        } else {
            return coll.insertMany(docs, options);
        }
    }

    /**
     * Converts an object to a MongoDB Document.
     *
     * <p>Internal helper method that converts various object types to Documents.
     * If the object is already a Document, it's returned as-is. Otherwise,
     * it's converted using the MongoDB utility.</p>
     *
     * @param obj the object to convert
     * @return a Document representation of the object
     * @throws IllegalArgumentException if {@code obj} is null or is not a Document, Map, bean, or array of String name/value pairs, or if such an
     *         array has an odd length or a non-String name
     * @throws RuntimeException if a bean property getter cannot be accessed or throws while constructing a document
     */
    private static Document toDocument(final Object obj) throws IllegalArgumentException, RuntimeException {
        return obj instanceof Document ? (Document) obj : MongoDBBase.toDocument(obj);
    }

    /**
     * Converts a collection of objects to Documents.
     *
     * <p>Internal helper that efficiently converts a collection of objects
     * to a list of Documents, optimizing for the case where objects are
     * already Documents.</p>
     *
     * @param objList the collection of objects to convert
     * @return a List of Documents
     * @throws NullPointerException if {@code objList} is null (callers validate it first)
     * @throws IllegalArgumentException if an element is null or is not a Document, Map, bean, or array of String name/value pairs, or if such an
     *         array has an odd length or a non-String name
     * @throws RuntimeException if a bean property getter cannot be accessed or throws while constructing a document
     */
    private static List<Document> toDocument(final Collection<?> objList) throws NullPointerException, IllegalArgumentException, RuntimeException {
        boolean allDocuments = true;
        int index = 0;

        for (final Object obj : objList) {
            if (obj == null) {
                throw new IllegalArgumentException("'" + cs.objList + "' element at index " + index + " cannot be null");
            } else if (!(obj instanceof Document)) {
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
     * Updates a single document identified by ObjectId string with the specified update operations (blocking operation).
     *
     * <p>This method updates a single document matching the provided ObjectId string with the specified
     * update operations. The update can be a Bson update document, a Document with update operators,
     * a Map, or an entity class.</p>
     *
     * <p><b>Conversion path:</b> The update is converted to a BSON update document as follows. A {@link Document},
     * {@link BasicDBObject}, or {@link BsonDocument} containing only top-level operator keys (keys starting
     * with {@code $}) is passed through unchanged; mixing operator keys with ordinary field names is rejected.
     * Other {@code Bson} implementations, such as expressions produced by {@link com.mongodb.client.model.Updates},
     * are passed through unchanged. Plain documents, maps, and entities are converted as follows:</p>
     * <ul>
     *   <li>Entity beans are flattened via {@link MongoDBBase#toDocument(Object)}, which <i>skips
     *       properties whose getter returns {@code null}</i> — meaning entity nulls cannot be used to clear
     *       fields through this path.</li>
     *   <li>{@link java.util.Map} inputs are copied via {@code putAll}, so map entries with {@code null}
     *       values are preserved and will be sent as {@code $set: {field: null}}.</li>
     *   <li>The immutable {@code _id} field is stripped from the converted document, and the result is
     *       wrapped in a {@code {$set: doc}} envelope. If the payload is empty after conversion (no
     *       non-null updatable properties besides {@code _id}), an {@link IllegalArgumentException} is
     *       thrown — this executor requires at least one updatable field.</li>
     * </ul>
     *
     * <p><b>Note:</b> This method performs a blocking operation. For non-blocking operations, use {@link #async()}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * String userId = "507f1f77bcf86cd799439011";
     *
     * // Update with MongoDB update operators:
     * UpdateResult result1 = executor.updateOne(userId,
     *     Updates.combine(Updates.set("status", "active"), Updates.inc("loginCount", 1))); // returns UpdateResult; matchedCount 0..1
     *
     * // Update with entity (automatically wrapped in $set):
     * User updatedUser = new User();
     * updatedUser.setStatus("inactive");
     * UpdateResult result2 = executor.updateOne(userId, updatedUser); // returns UpdateResult; matchedCount 0..1, modifiedCount 0..1
     * }</pre>
     *
     * @param objectId the string representation of the ObjectId identifying the document to update
     * @param update the update operations - can be Bson, Document with update operators, {@code Map<String, Object>}, or entity class with getter/setter methods
     * @return UpdateResult containing information about the update operation
     * @throws IllegalArgumentException if {@code objectId} is null or is not a 24-character hexadecimal ObjectId, or if {@code update} is null, or
     *         if an update document has a null field name, mixes operator and ordinary field names, or has no updatable fields after removing {@code _id},
     *         or if an update value cannot be converted from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoWriteException if the server rejects the write, for example because a unique index or document validation rule is violated
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see UpdateResult
     * @see #updateOne(ObjectId, Object)
     * @see com.mongodb.client.model.Updates
     * @see #async()
     */
    public UpdateResult updateOne(final String objectId, final Object update)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoWriteException, MongoException {
        return updateOne(createObjectId(objectId), update);
    }

    /**
     * Updates a single document identified by ObjectId.
     *
     * <p>Updates the document with the specified ObjectId. See {@link #updateOne(String, Object)} for the
     * full description of how the {@code update} argument is converted — in particular, entity bean
     * properties whose getter returns {@code null} are <i>dropped</i> during conversion, while
     * {@link java.util.Map} entries with {@code null} values are preserved (and would be sent as
     * {@code $set: {field: null}}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ObjectId id = new ObjectId("507f1f77bcf86cd799439011");
     * executor.updateOne(id, Updates.set("lastModified", new Date())); // returns UpdateResult; matchedCount 1 if the document exists, else 0
     * }</pre>
     *
     * @param objectId the ObjectId of the document to update
     * @param update can be Bson/Document/{@code Map<String, Object>}/entity class with getter/setter methods
     * @return UpdateResult containing update operation details
     * @throws IllegalArgumentException if {@code objectId} is null, or if {@code update} is null, or if an update document has a null field name,
     *         mixes operator and ordinary field names, or has no updatable fields after removing {@code _id}, or if an update value cannot be converted
     *         from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoWriteException if the server rejects the write, for example because a unique index or document validation rule is violated
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see #updateOne(String, Object)
     */
    public UpdateResult updateOne(final ObjectId objectId, final Object update)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoWriteException, MongoException {
        return updateOne(MongoDBBase.objectIdToFilter(objectId), update);
    }

    /**
     * Updates a single document matching the filter.
     *
     * <p>Updates the first document that matches the filter criteria. See {@link #updateOne(String, Object)}
     * for the full update conversion rules, including operator-document handling, wrapping plain documents
     * (including {@link BsonDocument}) in {@code $set}, removing the immutable {@code _id}, and handling null values.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson filter = Filters.eq("email", "john@example.com");
     * executor.updateOne(filter, Updates.set("verified", true)); // returns UpdateResult; updates the first matching document only
     * }</pre>
     *
     * @param filter BSON filter to identify the document
     * @param update can be Bson/Document/{@code Map<String, Object>}/entity class with getter/setter methods
     * @return UpdateResult containing update operation details
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code update} is null, or if an update document has a null field name,
     *         mixes operator and ordinary field names, or has no updatable fields after removing {@code _id}, or if an update value cannot be converted
     *         from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoWriteException if the server rejects the write, for example because a unique index or document validation rule is violated
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see #updateOne(String, Object)
     */
    public UpdateResult updateOne(final Bson filter, final Object update)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoWriteException, MongoException {
        N.checkArgNotNull(filter, cs.filter);

        return updateOne(filter, update, null);
    }

    /**
     * Updates a single document with additional options.
     *
     * <p>Provides control over the update operation including upsert behavior, validation bypass,
     * collation, and array filters. Write concern is configured on the underlying collection, not
     * on UpdateOptions.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * UpdateOptions options = new UpdateOptions().upsert(true);
     * executor.updateOne(filter, update, options); // returns UpdateResult; with upsert, getUpsertedId() is non-null when a new doc is created
     * }</pre>
     *
     * @param filter BSON filter to identify the document
     * @param update can be Bson/Document/{@code Map<String, Object>}/entity class with getter/setter methods
     * @param options additional update options (null uses defaults)
     * @return UpdateResult containing update operation details
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code update} is null, or if an update document has a null field name,
     *         mixes operator and ordinary field names, or has no updatable fields after removing {@code _id}, or if an update value cannot be converted
     *         from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoWriteException if the server rejects the write, for example because a unique index or document validation rule is violated
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public UpdateResult updateOne(final Bson filter, final Object update, final UpdateOptions options)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoWriteException, MongoException {
        N.checkArgNotNull(filter, cs.filter);

        if (options == null) {
            return coll.updateOne(filter, toBson(update));
        } else {
            return coll.updateOne(filter, toBson(update), options);
        }
    }

    /**
     * Updates a single document using multiple update operations.
     *
     * <p>Applies a collection of update operations to the first matching document.
     * Useful for complex updates requiring multiple operations.</p>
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
     * executor.updateOne(filter, updates); // returns UpdateResult; applies the aggregation-pipeline updates to the first match
     * }</pre>
     *
     * @param filter BSON filter to identify the document
     * @param objList collection of update operations
     * @return UpdateResult containing update operation details
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code objList} is null or empty or contains a null element, or if an
     *         update document has a null field name, mixes operator and ordinary field names, or has no updatable fields after removing {@code _id}, or if
     *         an update value cannot be converted from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoWriteException if the server rejects the write, for example because a unique index or document validation rule is violated
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public UpdateResult updateOne(final Bson filter, final Collection<?> objList)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoWriteException, MongoException {
        N.checkArgNotNull(filter, cs.filter);

        return updateOne(filter, objList, null);
    }

    /**
     * Updates a single document using multiple update operations with options.
     *
     * <p>Applies a collection of update operations to the first matching document
     * with additional control through UpdateOptions.</p>
     *
     * <p>This overload uses the same aggregation-update pipeline and permitted-stage restrictions
     * documented by {@link #updateOne(Bson, Collection)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * UpdateOptions options = new UpdateOptions().upsert(true);
     * executor.updateOne(filter, updatesList, options); // returns UpdateResult; upsert creates a doc when no match exists
     * }</pre>
     *
     * @param filter BSON filter to identify the document
     * @param objList collection of update operations
     * @param options additional update options (null uses defaults)
     * @return UpdateResult containing update operation details
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code objList} is null or empty or contains a null element, or if an
     *         update document has a null field name, mixes operator and ordinary field names, or has no updatable fields after removing {@code _id}, or if
     *         an update value cannot be converted from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoWriteException if the server rejects the write, for example because a unique index or document validation rule is violated
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public UpdateResult updateOne(final Bson filter, final Collection<?> objList, final UpdateOptions options)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoWriteException, MongoException {
        N.checkArgNotNull(filter, cs.filter);

        final List<Bson> updateToUse = toBson(objList);

        if (options == null) {
            return coll.updateOne(filter, updateToUse);
        } else {
            return coll.updateOne(filter, updateToUse, options);
        }
    }

    /**
     * Creates an ObjectId from a string representation.
     *
     * <p>Internal helper method that validates and creates an ObjectId
     * from its string representation.</p>
     *
     * @param objectId the string representation of the ObjectId
     * @return the created ObjectId
     * @throws IllegalArgumentException if {@code objectId} is null or is not a 24-character hexadecimal ObjectId
     */
    private static ObjectId createObjectId(final String objectId) throws IllegalArgumentException {
        N.checkArgNotEmpty(objectId, cs.objectId);

        return new ObjectId(objectId);
    }

    /**
     * Converts an update object to BSON format.
     *
     * <p>Internal helper that converts various update formats to BSON.
     * If the update doesn't contain MongoDB operators (starting with $),
     * it's automatically wrapped in a $set operation. Operator keys and ordinary field keys may
     * not be mixed in the same top-level document.</p>
     *
     * @param update the update object to convert
     * @return BSON representation of the update
     * @throws IllegalArgumentException if {@code update} is null, or if a non-Bson {@code update} cannot be converted from a Map, bean, or array of
     *         String name/value pairs, or if the resulting document has a null field name, mixes operator and ordinary field names, or has no fields left
     *         after removing {@code _id}
     * @throws RuntimeException if a bean property getter cannot be accessed or throws while constructing a document
     */
    private static Bson toBson(final Object update) throws IllegalArgumentException, RuntimeException {
        return toBson(update, false);
    }

    /**
     * Converts an update object to BSON format, as {@link #toBson(Object)} does, optionally as a stage of an
     * aggregation-update pipeline.
     *
     * @param update the update object to convert
     * @param pipelineStage whether the result is a pipeline stage: then the values of a converted non-{@code Bson},
     *        non-operator {@code update} (an entity, a {@code Map} or a name/value array) are each wrapped in
     *        {@code {$literal: value}}
     * @return BSON representation of the update
     * @throws IllegalArgumentException if {@code update} is null, or if a non-Bson {@code update} cannot be converted from a Map, bean, or array of
     *         String name/value pairs, or if the resulting document has a null field name, mixes operator and ordinary field names, or has no fields left
     *         after removing {@code _id}
     * @throws RuntimeException if a bean property getter cannot be accessed or throws while constructing a document
     */
    private static Bson toBson(final Object update, final boolean pipelineStage) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(update, cs.update);

        // Note: the isForUpdate flag on MongoDBBase.toDocument(Object, boolean) is dead, so the
        // public single-arg overload is called directly. (This also keeps the call identical to
        // the reactive sibling, where that protected overload is inaccessible cross-package and
        // passing (update, true) would silently bind to the Object... varargs instead.)
        final Bson bson = update instanceof Bson ? (Bson) update : MongoDBBase.toDocument(update);

        final Bson bsonToUse;

        if (bson instanceof final Document doc) {
            if (isOperatorUpdate(doc.keySet())) {
                return doc;
            }

            // A caller-supplied Document must not be mutated: strip _id from a copy.
            final Document docToUse = doc == update ? new Document(doc) : doc;
            docToUse.remove(MongoDBBase._ID);

            if (pipelineStage && !(update instanceof Bson)) {
                // In a pipeline, {$set: {f: v}} evaluates v as an aggregation expression: an entity's String "$other" became
                // the value of field "other", "$missing" removed the field, and "$x" inside an array or a nested map was
                // resolved too (proven live). The values of a converted entity/Map are data, so each one is written as a
                // literal, as the classic {$set: ...} update stores them. Caller-built Bson stages stay expressions.
                for (final java.util.Map.Entry<String, Object> entry : docToUse.entrySet()) {
                    entry.setValue(new Document(_$LITERAL, entry.getValue()));
                }
            }

            bsonToUse = docToUse;
        } else if (bson instanceof final BasicDBObject dbObject) { //NOSONAR
            if (isOperatorUpdate(dbObject.keySet())) {
                return dbObject;
            }

            // Always caller-supplied (toDocument never returns BasicDBObject): strip _id from a copy.
            final BasicDBObject dbObjectToUse = new BasicDBObject(dbObject);
            dbObjectToUse.remove(MongoDBBase._ID);
            bsonToUse = dbObjectToUse;
        } else if (bson instanceof final BsonDocument bsonDocument) {
            if (isOperatorUpdate(bsonDocument.keySet())) {
                return bsonDocument;
            }

            // Copy into a mutable BsonDocument: subclasses such as RawBsonDocument are immutable, so clone()/remove() throws.
            final int remaining = bsonDocument.size() - (bsonDocument.containsKey(MongoDBBase._ID) ? 1 : 0);

            if (remaining <= 0) {
                // Same rejection (and message) as the empty-payload check below, raised before copying a payload that would be empty
                // once _id is removed; that later check still covers the Document and BasicDBObject branches.
                throw new IllegalArgumentException(
                        "The update payload is empty (no non-null updatable properties besides the immutable _id). This executor requires at least one updatable field");
            }

            final BsonDocument bsonDocumentToUse = new BsonDocument(Math.max(4, (int) (remaining / 0.75f) + 1));
            bsonDocumentToUse.putAll(bsonDocument);
            bsonDocumentToUse.remove(MongoDBBase._ID);
            bsonToUse = bsonDocumentToUse;
        } else {
            // Other driver-built Bson values (e.g. Updates.set(...)/Updates.combine(...)) are already complete update expressions.
            return bson;
        }

        // _id was stripped above: it is immutable server-side, and {$set: {_id: ...}} fails for every
        // matched document whose _id differs — breaking the common "fetch entity, modify a field,
        // update by filter" pattern (updateMany with an entity payload failed on all but one document).

        // This executor requires a nonempty plain-object update after removing the immutable _id.
        if (bsonToUse instanceof final Document doc && doc.isEmpty() || bsonToUse instanceof final BasicDBObject dbObject && dbObject.isEmpty()
                || bsonToUse instanceof final BsonDocument bsonDocument && bsonDocument.isEmpty()) {
            throw new IllegalArgumentException(
                    "The update payload is empty (no non-null updatable properties besides the immutable _id). This executor requires at least one updatable field");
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
     * @return {@code true} if all keys are {@code $}-prefixed operator names, or {@code false} if {@code keys} is empty or contains only ordinary field names
     * @throws IllegalArgumentException if {@code keys} contains a null field name, or mixes operator keys with ordinary field names
     */
    private static boolean isOperatorUpdate(final Collection<String> keys) throws IllegalArgumentException {
        final Iterator<String> iter = keys.iterator();

        if (!iter.hasNext()) {
            return false;
        }

        final String firstKey = iter.next();

        if (firstKey == null) {
            throw new IllegalArgumentException("An update document cannot contain a null field name");
        }

        final boolean operatorUpdate = firstKey.startsWith(_$);

        while (iter.hasNext()) {
            final String key = iter.next();

            if (key == null) {
                throw new IllegalArgumentException("An update document cannot contain a null field name");
            } else if (key.startsWith(_$) != operatorUpdate) {
                throw new IllegalArgumentException("An update document cannot mix operator keys (for example, $set) with ordinary field names: " + keys);
            }
        }

        return operatorUpdate;
    }

    /**
     * Converts a collection of update objects to BSON format.
     *
     * <p>Every element is normalized independently. A {@link Document} implements {@link Bson}, but
     * a plain document such as {@code {status: "active"}} is still an update payload and must be
     * wrapped as a {@code $set} pipeline stage; treating all BSON values as ready-made stages would
     * pass invalid pipeline syntax to the driver. The values of a converted entity, non-{@code Bson} map or
     * name/value array are written literally ({@code {$set: {f: {$literal: v}}}}); a caller-built {@code Bson}
     * element keeps its values as aggregation expressions.</p>
     *
     * @param objList the collection of update objects
     * @return a List of BSON updates
     * @throws IllegalArgumentException if {@code objList} is null or empty or contains a null element, or if any element is rejected by {@link
     *         #toBson(Object)}
     * @throws RuntimeException if a bean property getter cannot be accessed or throws while constructing a document
     */
    private static List<Bson> toBson(final Collection<?> objList) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotEmpty(objList, cs.objList);

        checkNoNullElement(objList, cs.objList);

        final List<Bson> docs = new ArrayList<>(objList.size());

        for (final Object update : objList) {
            docs.add(toBson(update, true));
        }

        return docs;
    }

    /**
     * Updates multiple documents matching the filter with the specified update operations (blocking operation).
     *
     * <p>This method updates every document that matches the given filter. The update is converted exactly as
     * by {@link #updateOne(String, Object)}; see that method for the full update conversion rules,
     * including operator-document handling, wrapping plain documents (including {@link BsonDocument}) in
     * {@code $set}, removing the immutable {@code _id}, and handling null values.</p>
     *
     * <p><b>Note:</b> This is an update of many documents in a single server call but it is <i>not</i>
     * an atomic operation across documents — MongoDB applies the update to each matching document in
     * turn, and other clients can observe partially-updated state mid-operation. Each individual
     * document update is atomic.</p>
     *
     * <p><b>Note:</b> This method performs a blocking operation. For non-blocking operations, use {@link #async()}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Update all inactive users:
     * Bson filter = Filters.eq("status", "inactive");
     * Bson update = Updates.set("status", "archived");
     * UpdateResult result = executor.updateMany(filter, update); // returns UpdateResult; matchedCount/modifiedCount cover ALL matches (0 if none)
     * System.out.println("Updated " + result.getModifiedCount() + " users");
     * }</pre>
     *
     * @param filter the query filter to identify documents to update
     * @param update the update operations to apply; can be Bson/Document/{@code Map<String, Object>}/entity class with getter/setter methods
     * @return UpdateResult containing information about the update operation
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code update} is null, or if an update document has a null field name,
     *         mixes operator and ordinary field names, or has no updatable fields after removing {@code _id}, or if an update value cannot be converted
     *         from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoWriteException if the server rejects the write, for example because a unique index or document validation rule is violated
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see #updateMany(Bson, Object, UpdateOptions)
     * @see #updateOne(Bson, Object)
     * @see UpdateResult
     * @see #async()
     */
    public UpdateResult updateMany(final Bson filter, final Object update)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoWriteException, MongoException {
        N.checkArgNotNull(filter, cs.filter);

        return updateMany(filter, update, null);
    }

    /**
     * Updates multiple documents matching the filter with the specified update operations and options.
     *
     * <p>This method updates every document that matches the given filter with additional control
     * through {@link UpdateOptions}. Options allow specification of upsert behavior,
     * bypass document validation, collation, and array filters for advanced update scenarios. Write
     * concern is configured on the underlying collection, not on UpdateOptions. The update payload
     * undergoes the same {@code $set}-wrapping conversion described in {@link #updateOne(String, Object)}.
     * As with all multi-document writes, the operation is not atomic across documents.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Update with upsert and array filters:
     * Bson filter = Filters.eq("category", "electronics");
     * Bson update = Updates.inc("inventory.$[item].quantity", -1);
     * UpdateOptions options = new UpdateOptions()
     *     .upsert(false)
     *     .arrayFilters(Arrays.asList(Filters.gte("item.quantity", 1)));
     *
     * UpdateResult result = executor.updateMany(filter, update, options); // returns UpdateResult; applies to every matching document
     * }</pre>
     *
     * @param filter the query filter to identify documents to update
     * @param update the update operations to apply; can be Bson/Document/{@code Map<String, Object>}/entity class with getter/setter methods
     * @param options additional options for the update operation (null uses defaults)
     * @return UpdateResult containing information about the update operation
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code update} is null, or if an update document has a null field name,
     *         mixes operator and ordinary field names, or has no updatable fields after removing {@code _id}, or if an update value cannot be converted
     *         from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoWriteException if the server rejects the write, for example because a unique index or document validation rule is violated
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see #updateMany(Bson, Object)
     * @see UpdateOptions
     * @see UpdateResult
     */
    public UpdateResult updateMany(final Bson filter, final Object update, final UpdateOptions options)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoWriteException, MongoException {
        N.checkArgNotNull(filter, cs.filter);

        if (options == null) {
            return coll.updateMany(filter, toBson(update));
        } else {
            return coll.updateMany(filter, toBson(update), options);
        }
    }

    /**
     * Updates multiple documents matching the filter using a collection of update operations.
     *
     * <p>This method performs a bulk update operation using multiple update documents or objects.
     * Each item in the collection represents an update operation that will be applied to matching
     * documents. This is useful for performing multiple different updates in a single operation.</p>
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
     * // Apply multiple pipeline-stage updates to matching documents:
     * Bson filter = Filters.eq("status", "pending");
     * List<Bson> updates = Arrays.asList(
     *     Updates.set("status", "processed"),
     *     Updates.set("processedAt", new Date())
     * );
     * UpdateResult result = executor.updateMany(filter, updates); // returns UpdateResult; pipeline updates applied to every match
     * }</pre>
     *
     * @param filter the query filter to identify documents to update
     * @param objList collection of update operations; each can be Bson/Document/Map or entity objects
     * @return UpdateResult containing information about the update operation
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code objList} is null or empty or contains a null element, or if an
     *         update document has a null field name, mixes operator and ordinary field names, or has no updatable fields after removing {@code _id}, or if
     *         an update value cannot be converted from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoWriteException if the server rejects the write, for example because a unique index or document validation rule is violated
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see #updateMany(Bson, Collection, UpdateOptions)
     * @see #updateMany(Bson, Object)
     */
    public UpdateResult updateMany(final Bson filter, final Collection<?> objList)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoWriteException, MongoException {
        N.checkArgNotNull(filter, cs.filter);

        return updateMany(filter, objList, null);
    }

    /**
     * Updates multiple documents matching the filter using a collection of update operations with options.
     *
     * <p>This method performs a bulk update operation using multiple update documents with additional
     * control through UpdateOptions, such as upsert, validation bypass, collation, and hints. Array
     * filters cannot be used with aggregation-update pipelines. Write concern is configured on the
     * underlying collection, not on UpdateOptions.</p>
     *
     * <p>This overload uses the same aggregation-update pipeline and permitted-stage restrictions
     * documented by {@link #updateMany(Bson, Collection)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Complex pipeline update with multiple stages and options:
     * Bson filter = Filters.eq("status", "shipping");
     * List<Bson> updates = Arrays.asList(
     *     Updates.set("status", "delivered"),
     *     Updates.set("deliveredAt", LocalDateTime.now()),
     *     new Document("$unset", "trackingTemp")
     * );
     * UpdateOptions options = new UpdateOptions().bypassDocumentValidation(true);
     * UpdateResult result = executor.updateMany(filter, updates, options); // returns UpdateResult; updates every match, bypassing validation
     * }</pre>
     *
     * @param filter the query filter to identify documents to update
     * @param objList collection of update operations; each can be Bson/Document/Map or entity objects
     * @param options additional options for the update operation (null uses defaults)
     * @return UpdateResult containing information about the update operation
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code objList} is null or empty or contains a null element, or if an
     *         update document has a null field name, mixes operator and ordinary field names, or has no updatable fields after removing {@code _id}, or if
     *         an update value cannot be converted from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoWriteException if the server rejects the write, for example because a unique index or document validation rule is violated
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see #updateMany(Bson, Collection)
     * @see UpdateOptions
     */
    public UpdateResult updateMany(final Bson filter, final Collection<?> objList, final UpdateOptions options)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoWriteException, MongoException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotEmpty(objList, cs.objList);

        final List<Bson> updateToUse = toBson(objList);

        if (options == null) {
            return coll.updateMany(filter, updateToUse);
        } else {
            return coll.updateMany(filter, updateToUse, options);
        }
    }

    /**
     * Replaces a document identified by ObjectId string.
     *
     * <p>Completely replaces the document with the specified ObjectId string. Unlike update operations,
     * this swaps the entire document body. The replacement must not contain MongoDB update operators
     * (keys starting with {@code $}); if it does, the driver will reject the call.</p>
     *
     * <p><b>_id handling:</b> The matched document's existing {@code _id} is retained. If the replacement
     * itself contains an {@code _id} that differs from the matched document's {@code _id}, the server
     * rejects the operation. If the replacement omits {@code _id}, the original is retained.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * String id = "507f1f77bcf86cd799439011";
     * User newUser = new User("John", "john@example.com");
     * executor.replaceOne(id, newUser); // returns UpdateResult; matchedCount 1 if the document exists (its _id is retained), else 0
     * }</pre>
     *
     * @param objectId string representation of the ObjectId
     * @param replacement can be Document/{@code Map<String, Object>}/entity class with getter/setter methods
     * @return UpdateResult containing replace operation details
     * @throws IllegalArgumentException if {@code objectId} is null or is not a 24-character hexadecimal ObjectId, or if {@code replacement} is
     *         null, or if a document value cannot be converted from a Map, bean, or array of String name/value pairs, or if the converted
     *         replacement has a top-level field name starting with {@code $} (rejected by the driver before the command is sent)
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoWriteException if the server rejects the write, for example because a unique index or document validation rule is violated
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public UpdateResult replaceOne(final String objectId, final Object replacement)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoWriteException, MongoException {
        return replaceOne(createObjectId(objectId), replacement);
    }

    /**
     * Replaces a document identified by ObjectId.
     *
     * <p>Completely replaces the document with the specified ObjectId. MongoDB retains the matched
     * document's {@code _id} when the replacement omits it. A replacement that supplies {@code _id}
     * must supply the same value; see {@link #replaceOne(String, Object)} for the full rules and the
     * prohibition on update operators in the replacement.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ObjectId id = new ObjectId("507f1f77bcf86cd799439011");
     * Document newDoc = new Document("name", "Jane").append("status", "active");
     * executor.replaceOne(id, newDoc); // returns UpdateResult; whole document body is swapped, _id preserved
     * }</pre>
     *
     * @param objectId the ObjectId of the document to replace
     * @param replacement can be Document/{@code Map<String, Object>}/entity class with getter/setter methods
     * @return UpdateResult containing replace operation details
     * @throws IllegalArgumentException if {@code objectId} is null, or if {@code replacement} is null, or if a document value cannot be converted
     *         from a Map, bean, or array of String name/value pairs, or if the converted replacement has a top-level field name starting
     *         with {@code $} (rejected by the driver before the command is sent)
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoWriteException if the server rejects the write, for example because a unique index or document validation rule is violated
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public UpdateResult replaceOne(final ObjectId objectId, final Object replacement)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoWriteException, MongoException {
        return replaceOne(MongoDBBase.objectIdToFilter(objectId), replacement);
    }

    /**
     * Replaces a single document matching the filter.
     *
     * <p>Replaces the first document that matches the filter criteria with the replacement document.
     * The matched document's {@code _id} is retained; see {@link #replaceOne(String, Object)} for the
     * full {@code _id}-handling rules and the prohibition on update operators in the replacement.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson filter = Filters.eq("email", "old@example.com");
     * User newUser = new User("John", "new@example.com");
     * executor.replaceOne(filter, newUser); // returns UpdateResult; replaces the first matching document only
     * }</pre>
     *
     * @param filter BSON filter to identify the document
     * @param replacement can be Document/{@code Map<String, Object>}/entity class with getter/setter methods
     * @return UpdateResult containing replace operation details
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code replacement} is null, or if a document value cannot be converted
     *         from a Map, bean, or array of String name/value pairs, or if the converted replacement has a top-level field name starting
     *         with {@code $} (rejected by the driver before the command is sent)
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoWriteException if the server rejects the write, for example because a unique index or document validation rule is violated
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public UpdateResult replaceOne(final Bson filter, final Object replacement)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoWriteException, MongoException {
        return replaceOne(filter, replacement, null);
    }

    /**
     * Replaces a single document with additional options.
     *
     * <p>Provides control over the replace operation including upsert behavior, validation bypass,
     * and collation through ReplaceOptions. Write concern is configured on the underlying collection,
     * not on ReplaceOptions.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ReplaceOptions options = new ReplaceOptions().upsert(true);
     * executor.replaceOne(filter, replacement, options); // returns UpdateResult; upsert inserts the replacement when no match exists
     * }</pre>
     *
     * @param filter BSON filter to identify the document
     * @param replacement can be Document/{@code Map<String, Object>}/entity class with getter/setter methods
     * @param options additional replace options (null uses defaults)
     * @return UpdateResult containing replace operation details
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code replacement} is null, or if a document value cannot be converted
     *         from a Map, bean, or array of String name/value pairs, or if the converted replacement has a top-level field name starting
     *         with {@code $} (rejected by the driver before the command is sent)
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoWriteException if the server rejects the write, for example because a unique index or document validation rule is violated
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public UpdateResult replaceOne(final Bson filter, final Object replacement, final ReplaceOptions options)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoWriteException, MongoException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(replacement, cs.replacement);

        if (options == null) {
            return coll.replaceOne(filter, toDocument(replacement));
        } else {
            return coll.replaceOne(filter, toDocument(replacement), options);
        }
    }

    /**
     * Deletes the document with the specified ObjectId string from the collection (blocking operation).
     *
     * <p><b>Note:</b> This method performs a blocking operation. For non-blocking operations, use {@link #async()}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * String id = "507f1f77bcf86cd799439011";
     * DeleteResult result = executor.deleteOne(id); // returns DeleteResult; getDeletedCount() is 1 if the document existed, else 0
     * System.out.println("Deleted: " + result.getDeletedCount());
     * }</pre>
     *
     * @param objectId string representation of the ObjectId
     * @return DeleteResult containing deletion details
     * @throws IllegalArgumentException if {@code objectId} is null or is not a 24-character hexadecimal ObjectId
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoWriteException if the server rejects the delete with a write error
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see #async()
     */
    public DeleteResult deleteOne(final String objectId)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoWriteException, MongoException {
        return deleteOne(createObjectId(objectId));
    }

    /**
     * Deletes the document with the specified ObjectId from the collection.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ObjectId id = new ObjectId("507f1f77bcf86cd799439011");
     * DeleteResult result = executor.deleteOne(id); // returns DeleteResult; getDeletedCount() 1 if a document with _id == id existed, else 0
     * }</pre>
     *
     * @param objectId the ObjectId of the document to delete
     * @return DeleteResult containing deletion details
     * @throws IllegalArgumentException if {@code objectId} is null
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoWriteException if the server rejects the delete with a write error
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public DeleteResult deleteOne(final ObjectId objectId)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoWriteException, MongoException {
        return deleteOne(MongoDBBase.objectIdToFilter(objectId));
    }

    /**
     * Deletes the first document that matches the filter criteria.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson filter = Filters.eq("status", "expired");
     * DeleteResult result = executor.deleteOne(filter); // returns DeleteResult; deletes the FIRST matching document only (getDeletedCount() 0 or 1)
     * }</pre>
     *
     * @param filter BSON filter to identify the document
     * @return DeleteResult containing deletion details
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoWriteException if the server rejects the delete with a write error
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public DeleteResult deleteOne(final Bson filter)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoWriteException, MongoException {
        N.checkArgNotNull(filter, cs.filter);

        return coll.deleteOne(filter);
    }

    /**
     * Deletes a single document with additional options, including collation and hint specifications.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * DeleteOptions options = new DeleteOptions().collation(collation);
     * executor.deleteOne(filter, options); // returns DeleteResult; deletes the first match using the supplied collation
     * }</pre>
     *
     * @param filter BSON filter to identify the document
     * @param options additional delete options (null uses defaults)
     * @return DeleteResult containing deletion details
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoWriteException if the server rejects the delete with a write error
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public DeleteResult deleteOne(final Bson filter, final DeleteOptions options)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoWriteException, MongoException {
        N.checkArgNotNull(filter, cs.filter);

        return options == null ? coll.deleteOne(filter) : coll.deleteOne(filter, options);
    }

    /**
     * Deletes all documents that match the filter criteria (blocking operation).
     *
     * <p><b>Note:</b> This method performs a blocking operation. For non-blocking operations, use {@link #async()}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson filter = Filters.lt("expiryDate", new Date());
     * DeleteResult result = executor.deleteMany(filter); // returns DeleteResult; getDeletedCount() is the number of ALL matches removed (0 if none)
     * System.out.println("Deleted " + result.getDeletedCount() + " documents");
     * }</pre>
     *
     * @param filter BSON filter to identify documents to delete
     * @return DeleteResult containing deletion details
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoWriteException if the server rejects the delete with a write error
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public DeleteResult deleteMany(final Bson filter)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoWriteException, MongoException {
        N.checkArgNotNull(filter, cs.filter);

        return coll.deleteMany(filter);
    }

    /**
     * Deletes all matching documents with additional control through DeleteOptions.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * DeleteOptions options = new DeleteOptions().collation(collation);
     * DeleteResult result = executor.deleteMany(filter, options); // returns DeleteResult; deletes every match using the supplied collation
     * }</pre>
     *
     * @param filter BSON filter to identify documents to delete
     * @param options additional delete options (null uses defaults)
     * @return DeleteResult containing deletion details
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoWriteException if the server rejects the delete with a write error
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public DeleteResult deleteMany(final Bson filter, final DeleteOptions options)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoWriteException, MongoException {
        N.checkArgNotNull(filter, cs.filter);

        return options == null ? coll.deleteMany(filter) : coll.deleteMany(filter, options);
    }

    /**
     * Performs bulk insert of multiple entities.
     *
     * <p>Efficiently inserts a collection of entities using MongoDB's bulk write API by wrapping each
     * element in an {@link InsertOneModel}. Entries that are already {@link Document}s are inserted
     * as-is; other entries are converted via {@link MongoDBBase#toDocument(Object)} (Map/bean
     * flattening — entity getters returning {@code null} are dropped). More efficient than individual
     * inserts for large datasets.</p>
     *
     * <p><b>Generated {@code _id}:</b> the driver populates a generated {@code _id} in place on caller-supplied
     * {@link Document} entries that lack one. Converted entries (beans and Maps) are copies, so a generated
     * {@code _id} is <i>not</i> written back to the original object; read it from
     * {@link BulkWriteResult#getInserts()} instead.</p>
     *
     * <p><b>Atomicity:</b> The batch is executed as a single bulk-write call, but it is <i>not</i> a
     * multi-document transaction — see {@link #bulkWrite(List)} for details.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<User> users = generateUsers(1000);
     * BulkWriteResult result = executor.bulkInsert(users); // result.getInsertedCount() is e.g. 1000
     * System.out.println("Inserted " + result.getInsertedCount() + " users");
     * executor.bulkInsert(List.of()); // throws IllegalArgumentException (entities must not be empty)
     * }</pre>
     *
     * @param entities collection of entities to insert
     * @return the {@link BulkWriteResult} reported by the server (use {@link BulkWriteResult#getInsertedCount()} for the inserted count)
     * @throws IllegalArgumentException if {@code entities} is null or empty or contains a null document, or if a document value cannot be converted
     *         from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoBulkWriteException if the server reports a write or write-concern error for one or more requests in the batch
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public BulkWriteResult bulkInsert(final Collection<?> entities)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoBulkWriteException, MongoException {
        return bulkInsert(entities, null);
    }

    /**
     * Performs bulk insert with additional options.
     *
     * <p>Provides control over bulk insert behavior including ordered/unordered execution and
     * validation bypass through BulkWriteOptions. Write concern is configured on the underlying
     * collection, not on BulkWriteOptions. Entry conversion and generated-{@code _id} handling are the same as
     * {@link #bulkInsert(Collection)}: only caller-supplied {@link Document} entries receive the generated
     * {@code _id} in place.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * BulkWriteOptions options = new BulkWriteOptions().ordered(false);
     * BulkWriteResult result = executor.bulkInsert(entities, options); // every entity is attempted; any failed insert still throws MongoBulkWriteException
     * }</pre>
     *
     * @param entities collection of entities to insert
     * @param options additional bulk write options (null uses defaults)
     * @return the {@link BulkWriteResult} reported by the server (use {@link BulkWriteResult#getInsertedCount()} for the inserted count)
     * @throws IllegalArgumentException if {@code entities} is null or empty or contains a null document, or if a document value cannot be converted
     *         from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoBulkWriteException if the server reports a write or write-concern error for one or more requests in the batch
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public BulkWriteResult bulkInsert(final Collection<?> entities, final BulkWriteOptions options)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoBulkWriteException, MongoException {
        N.checkArgNotEmpty(entities, cs.entities);
        checkNoNullElement(entities, cs.entities);

        final List<InsertOneModel<Document>> list = new ArrayList<>(entities.size());

        for (final Object entity : entities) {
            if (entity instanceof Document) {
                list.add(new InsertOneModel<>((Document) entity));
            } else {
                list.add(new InsertOneModel<>(MongoDBBase.toDocument(entity)));
            }
        }

        return executeBulkWrite(list, options);
    }

    /**
     * Executes bulk write operations.
     *
     * <p>Performs multiple write operations (insert, update, delete) in a single
     * batch for maximum efficiency.</p>
     *
     * <p><b>Atomicity:</b> Each individual {@link WriteModel} is atomic against a single document,
     * but the bulk write as a whole is <i>not</i> a multi-document transaction — other clients may
     * observe state where some operations in the batch have been applied and others have not. By
     * default ({@code ordered = true}) the server stops on the first failure; pass
     * {@link BulkWriteOptions#ordered(boolean) ordered(false)} via the other overload to continue past
     * individual failures. In both modes a failed write makes the call throw {@link MongoBulkWriteException}
     * instead of returning a result; its {@link MongoBulkWriteException#getWriteResult() getWriteResult()} reports
     * what was applied.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<WriteModel<Document>> operations = Arrays.asList(
     *     new InsertOneModel<>(doc1),
     *     new UpdateOneModel<>(filter, update),
     *     new DeleteOneModel<>(deleteFilter)
     * );
     * BulkWriteResult result = executor.bulkWrite(operations); // returns BulkWriteResult (insert/match/modify/delete counts) for all 3 ops
     * executor.bulkWrite(List.of());                           // throws IllegalArgumentException (requests must not be empty)
     * }</pre>
     *
     * @param requests list of write operations to execute
     * @return BulkWriteResult containing operation details
     * @throws IllegalArgumentException if {@code requests} is null or empty, or contains a null write model
     * @throws UnsupportedOperationException if {@code requests} contains a WriteModel subtype that the MongoDB driver does not support
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoBulkWriteException if the server reports a write or write-concern error for one or more requests in the batch
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public BulkWriteResult bulkWrite(final List<? extends WriteModel<? extends Document>> requests) throws IllegalArgumentException,
            UnsupportedOperationException, CodecConfigurationException, IllegalStateException, MongoBulkWriteException, MongoException {
        return bulkWrite(requests, null);
    }

    /**
     * Executes bulk write operations with additional options.
     *
     * <p>Provides control over bulk write execution including ordered/unordered processing and
     * validation bypass. Write concern is configured on the underlying collection, not on
     * BulkWriteOptions. See {@link #bulkWrite(List)} for the atomicity
     * semantics — individual operations are atomic against a single document but the
     * batch as a whole is not a multi-document transaction.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * BulkWriteOptions options = new BulkWriteOptions()
     *     .ordered(false)
     *     .bypassDocumentValidation(true);
     * BulkWriteResult result = executor.bulkWrite(operations, options); // every operation is attempted; any failed write still throws MongoBulkWriteException
     * }</pre>
     *
     * @param requests list of write operations to execute
     * @param options additional bulk write options (null uses defaults)
     * @return BulkWriteResult containing operation details
     * @throws IllegalArgumentException if {@code requests} is null or empty, or contains a null write model
     * @throws UnsupportedOperationException if {@code requests} contains a WriteModel subtype that the MongoDB driver does not support
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoBulkWriteException if the server reports a write or write-concern error for one or more requests in the batch
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public BulkWriteResult bulkWrite(final List<? extends WriteModel<? extends Document>> requests, final BulkWriteOptions options)
            throws IllegalArgumentException, UnsupportedOperationException, CodecConfigurationException, IllegalStateException, MongoBulkWriteException,
            MongoException {
        N.checkArgNotEmpty(requests, cs.requests);
        checkNoNullElement(requests, cs.requests);

        return executeBulkWrite(requests, options);
    }

    private BulkWriteResult executeBulkWrite(final List<? extends WriteModel<? extends Document>> requests, final BulkWriteOptions options) {
        if (options == null) {
            return coll.bulkWrite(requests);
        } else {
            return coll.bulkWrite(requests, options);
        }
    }

    /**
     * Finds and updates a single document atomically.
     *
     * <p>Atomically finds the first document matching {@code filter}, applies {@code update}, and
     * returns the matched document. Useful for implementing locks or counters. The update payload
     * undergoes the same {@code $set}-wrapping conversion described in {@link #updateOne(String, Object)}.</p>
     *
     * <p><b>Return value:</b> With no options supplied, the driver default
     * {@link com.mongodb.client.model.ReturnDocument#BEFORE BEFORE} applies, so this returns the
     * pre-update document; use the {@link FindOneAndUpdateOptions} overload with
     * {@link FindOneAndUpdateOptions#returnDocument} to get the post-update document instead.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson filter = Filters.eq("_id", id);
     * Bson update = Updates.inc("counter", 1);
     * Document original = executor.findOneAndUpdate(filter, update); // returns the PRE-update document (default BEFORE), or null if no match
     * }</pre>
     *
     * @param filter BSON filter to identify the document
     * @param update update operations to apply
     * @return the matched document (pre-update by default), or {@code null} if no document matches
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code update} is null, or if an update document has a null field name,
     *         mixes operator and ordinary field names, or has no updatable fields after removing {@code _id}, or if an update value cannot be converted
     *         from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @see #updateOne(String, Object)
     */
    public Document findOneAndUpdate(final Bson filter, final Object update)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoException {
        return findOneAndUpdate(filter, update, (FindOneAndUpdateOptions) null);
    }

    /**
     * Finds and updates a single document atomically with type conversion.
     *
     * <p>Atomically finds and updates a document, returning the result as the specified type.</p>
     *
     * <p><b>Result conversion:</b> the returned document is converted to {@code rowType} after the server has applied the update. A
     * conversion failure (for example a document with several fields requested as a single-value type) is thrown with the update already
     * applied, so retrying the call updates a matching document again.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * User original = executor.findOneAndUpdate(filter, update, User.class); // PRE-update doc converted to User (default BEFORE), or null if no match
     * }</pre>
     *
     * @param <T> the target type for the result
     * @param filter BSON filter to identify the document
     * @param update update operations to apply
     * @param rowType class to convert the result to
     * @return the original document as the specified type, or null if not found
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code update} is null, or if {@code rowType} is null, or if an update
     *         document has a null field name, mixes operator and ordinary field names, or has no updatable fields after removing {@code _id}, or if an
     *         update value cannot be converted from a Map, bean, or array of String name/value pairs, or if the returned document cannot be converted to
     *         {@code rowType} (the update has then already been applied)
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ArrayStoreException if the result type is a reference-array type and a returned document value converted to its component
     *         type is still not an instance of it (a value that cannot be converted to it fails with {@link IllegalArgumentException})
     */
    public <T> T findOneAndUpdate(final Bson filter, final Object update, final Class<T> rowType)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoException, ArrayStoreException {
        return findOneAndUpdate(filter, update, null, rowType);
    }

    /**
     * Finds and updates a single document atomically with options.
     *
     * <p>Provides full control over the find-and-update operation including
     * projection, sort, upsert, and whether to return the original or updated document.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FindOneAndUpdateOptions options = new FindOneAndUpdateOptions()
     *     .returnDocument(ReturnDocument.AFTER)
     *     .upsert(true);
     * Document updated = executor.findOneAndUpdate(filter, update, options); // returns the POST-update document (AFTER); upsert creates one if no match
     * }</pre>
     *
     * @param filter BSON filter to identify the document
     * @param update update operations to apply
     * @param options additional options (null uses defaults)
     * @return the document (original or updated based on options), or null if not found
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code update} is null, or if an update document has a null field name,
     *         mixes operator and ordinary field names, or has no updatable fields after removing {@code _id}, or if an update value cannot be converted
     *         from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public Document findOneAndUpdate(final Bson filter, final Object update, final FindOneAndUpdateOptions options)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoException {
        N.checkArgNotNull(filter, cs.filter);

        if (options == null) {
            return coll.findOneAndUpdate(filter, toBson(update));
        } else {
            return coll.findOneAndUpdate(filter, toBson(update), options);
        }
    }

    /**
     * Finds and updates a single document atomically with options and type conversion.
     *
     * <p>Combines atomic find-and-update with type conversion and full option control.</p>
     *
     * <p><b>Result conversion:</b> the returned document is converted to {@code rowType} after the server has applied the update (and
     * the upsert, if any). A conversion failure is thrown with that write already applied, so retrying the call writes again.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FindOneAndUpdateOptions options = new FindOneAndUpdateOptions()
     *     .returnDocument(ReturnDocument.AFTER);
     * User updated = executor.findOneAndUpdate(filter, update, options, User.class); // POST-update doc converted to User (AFTER), or null if no match
     * }</pre>
     *
     * @param <T> the target type for the result
     * @param filter BSON filter to identify the document
     * @param update update operations to apply
     * @param options additional options (null uses defaults)
     * @param rowType class to convert the result to
     * @return the document as the specified type, or null if not found
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code update} is null, or if {@code rowType} is null, or if an update
     *         document has a null field name, mixes operator and ordinary field names, or has no updatable fields after removing {@code _id}, or if an
     *         update value cannot be converted from a Map, bean, or array of String name/value pairs, or if the returned document cannot be converted to
     *         {@code rowType} (the update has then already been applied)
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ArrayStoreException if the result type is a reference-array type and a returned document value converted to its component
     *         type is still not an instance of it (a value that cannot be converted to it fails with {@link IllegalArgumentException})
     */
    public <T> T findOneAndUpdate(final Bson filter, final Object update, final FindOneAndUpdateOptions options, final Class<T> rowType)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoException, ArrayStoreException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(update, cs.update);
        N.checkArgNotNull(rowType, cs.rowType);

        if (options == null) {
            return toEntity(coll.findOneAndUpdate(filter, toBson(update)), rowType);
        } else {
            return toEntity(coll.findOneAndUpdate(filter, toBson(update), options), rowType);
        }
    }

    /**
     * Finds and updates a document using multiple update operations.
     *
     * <p>Atomically applies multiple update operations to a single document.</p>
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
     *     Updates.set("lastModified", new Date())
     * );
     * Document result = executor.findOneAndUpdate(filter, updates); // returns the PRE-update document (default BEFORE), or null if no match
     * }</pre>
     *
     * @param filter BSON filter to identify the document
     * @param objList collection of update operations
     * @return the original document before update, or null if not found
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code objList} is null or empty or contains a null element, or if an
     *         update document has a null field name, mixes operator and ordinary field names, or has no updatable fields after removing {@code _id}, or if
     *         an update value cannot be converted from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public Document findOneAndUpdate(final Bson filter, final Collection<?> objList)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoException {
        return findOneAndUpdate(filter, objList, (FindOneAndUpdateOptions) null);
    }

    /**
     * Finds and updates a document using multiple operations with type conversion.
     *
     * <p>Atomically applies multiple updates and returns the result as the specified type.</p>
     *
     * <p>This overload uses the same aggregation-update pipeline and permitted-stage restrictions
     * documented by {@link #findOneAndUpdate(Bson, Collection)}.</p>
     *
     * <p><b>Result conversion:</b> the returned document is converted to {@code rowType} after the server has applied the update. A
     * conversion failure is thrown with the update already applied, so retrying the call updates a matching document again.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Order original = executor.findOneAndUpdate(filter, updatesList, Order.class); // PRE-update doc converted to Order (default BEFORE), or null if no match
     * }</pre>
     *
     * @param <T> the target type for the result
     * @param filter BSON filter to identify the document
     * @param objList collection of update operations
     * @param rowType class to convert the result to
     * @return the original document as the specified type, or null if not found
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code objList} is null or empty, or if {@code rowType} is null, or if
     *         {@code objList} contains a null element, or if an update document has a null field name, mixes operator and ordinary field names, or has no
     *         updatable fields after removing {@code _id}, or if an update value cannot be converted from a Map, bean, or array of String name/value pairs,
     *         or if the returned document cannot be converted to {@code rowType} (the update has then already been applied)
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ArrayStoreException if the result type is a reference-array type and a returned document value converted to its component
     *         type is still not an instance of it (a value that cannot be converted to it fails with {@link IllegalArgumentException})
     */
    public <T> T findOneAndUpdate(final Bson filter, final Collection<?> objList, final Class<T> rowType)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoException, ArrayStoreException {
        return findOneAndUpdate(filter, objList, null, rowType);
    }

    /**
     * Finds and updates a document using multiple operations with options.
     *
     * <p>Provides full control over atomic update with multiple operations.</p>
     *
     * <p>This overload uses the same aggregation-update pipeline and permitted-stage restrictions
     * documented by {@link #findOneAndUpdate(Bson, Collection)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FindOneAndUpdateOptions options = new FindOneAndUpdateOptions()
     *     .returnDocument(ReturnDocument.AFTER);
     * Document updated = executor.findOneAndUpdate(filter, updatesList, options); // returns the POST-update document (AFTER), or null if no match
     * }</pre>
     *
     * @param filter BSON filter to identify the document
     * @param objList collection of update operations
     * @param options additional options (null uses defaults)
     * @return the document (original or updated based on options), or null if not found
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code objList} is null or empty or contains a null element, or if an
     *         update document has a null field name, mixes operator and ordinary field names, or has no updatable fields after removing {@code _id}, or if
     *         an update value cannot be converted from a Map, bean, or array of String name/value pairs
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public Document findOneAndUpdate(final Bson filter, final Collection<?> objList, final FindOneAndUpdateOptions options)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoException {
        N.checkArgNotNull(filter, cs.filter);

        final List<Bson> updateToUse = toBson(objList);

        if (options == null) {
            return coll.findOneAndUpdate(filter, updateToUse);
        } else {
            return coll.findOneAndUpdate(filter, updateToUse, options);
        }
    }

    /**
     * Finds and updates using multiple operations with options and type conversion.
     *
     * <p>The most flexible find-and-update method with multiple operations.</p>
     *
     * <p>This overload uses the same aggregation-update pipeline and permitted-stage restrictions
     * documented by {@link #findOneAndUpdate(Bson, Collection)}.</p>
     *
     * <p><b>Result conversion:</b> the returned document is converted to {@code rowType} after the server has applied the update (and
     * the upsert, if any). A conversion failure is thrown with that write already applied, so retrying the call writes again.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FindOneAndUpdateOptions options = new FindOneAndUpdateOptions()
     *     .projection(Projections.include("name", "status"));
     * User result = executor.findOneAndUpdate(filter, updatesList, options, User.class); // matched doc (projected) as User, or null if no match
     * }</pre>
     *
     * @param <T> the target type for the result
     * @param filter BSON filter to identify the document
     * @param objList collection of update operations
     * @param options additional options (null uses defaults)
     * @param rowType class to convert the result to
     * @return the document as the specified type, or null if not found
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code objList} is null or empty, or if {@code rowType} is null, or if
     *         {@code objList} contains a null element, or if an update document has a null field name, mixes operator and ordinary field names, or has no
     *         updatable fields after removing {@code _id}, or if an update value cannot be converted from a Map, bean, or array of String name/value pairs,
     *         or if the returned document cannot be converted to {@code rowType} (the update has then already been applied)
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ArrayStoreException if the result type is a reference-array type and a returned document value converted to its component
     *         type is still not an instance of it (a value that cannot be converted to it fails with {@link IllegalArgumentException})
     */
    public <T> T findOneAndUpdate(final Bson filter, final Collection<?> objList, final FindOneAndUpdateOptions options, final Class<T> rowType)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoException, ArrayStoreException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotEmpty(objList, cs.objList);
        N.checkArgNotNull(rowType, cs.rowType);

        final List<Bson> updateToUse = toBson(objList);

        if (options == null) {
            return toEntity(coll.findOneAndUpdate(filter, updateToUse), rowType);
        } else {
            return toEntity(coll.findOneAndUpdate(filter, updateToUse, options), rowType);
        }
    }

    /**
     * Finds and replaces a single document atomically.
     *
     * <p>Atomically finds the first document matching {@code filter} and replaces it entirely with
     * {@code replacement}. The replacement is converted via {@link MongoDBBase#toDocument(Object)} when
     * it is not already a {@link Document}; entity getters returning {@code null} are dropped.</p>
     *
     * <p><b>Return value:</b> With no options supplied, the driver default
     * {@link com.mongodb.client.model.ReturnDocument#BEFORE BEFORE} applies, so this returns the
     * pre-replacement document; use the {@link FindOneAndReplaceOptions} overload with
     * {@link FindOneAndReplaceOptions#returnDocument} to obtain the post-replacement document.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * User newUser = new User("John", "john@example.com");
     * Document original = executor.findOneAndReplace(filter, newUser); // returns the PRE-replacement document (default BEFORE), or null if no match
     * }</pre>
     *
     * @param filter BSON filter to identify the document
     * @param replacement the replacement document
     * @return the matched document (pre-replacement by default), or {@code null} if no document matches
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code replacement} is null, or if a document value cannot be converted
     *         from a Map, bean, or array of String name/value pairs, or if the converted replacement has a top-level field name starting
     *         with {@code $} (rejected by the driver before the command is sent)
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public Document findOneAndReplace(final Bson filter, final Object replacement)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoException {
        return findOneAndReplace(filter, replacement, (FindOneAndReplaceOptions) null);
    }

    /**
     * Finds and replaces a document atomically with type conversion.
     *
     * <p>Atomically replaces a document and returns the result as the specified type.</p>
     *
     * <p><b>Result conversion:</b> the returned document is converted to {@code rowType} after the server has replaced the document. A
     * conversion failure is thrown with the replacement already applied, so retrying the call replaces a matching document again.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * User original = executor.findOneAndReplace(filter, newUser, User.class); // PRE-replacement doc converted to User (default BEFORE), or null if no match
     * }</pre>
     *
     * @param <T> the target type for the result
     * @param filter BSON filter to identify the document
     * @param replacement the replacement document
     * @param rowType class to convert the result to
     * @return the original document as the specified type, or null if not found
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code replacement} is null, or if {@code rowType} is null, or if a
     *         document value cannot be converted from a Map, bean, or array of String name/value pairs, or if the converted replacement has a
     *         top-level field name starting with {@code $} (rejected by the driver before the command is sent), or if the returned document cannot
     *         be converted to {@code rowType} (the replacement has then already been applied)
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ArrayStoreException if the result type is a reference-array type and a returned document value converted to its component
     *         type is still not an instance of it (a value that cannot be converted to it fails with {@link IllegalArgumentException})
     */
    public <T> T findOneAndReplace(final Bson filter, final Object replacement, final Class<T> rowType)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoException, ArrayStoreException {
        return findOneAndReplace(filter, replacement, null, rowType);
    }

    /**
     * Finds and replaces a document atomically with options.
     *
     * <p>Provides full control over the find-and-replace operation including
     * projection, sort, upsert, and whether to return the original or new document.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FindOneAndReplaceOptions options = new FindOneAndReplaceOptions()
     *     .returnDocument(ReturnDocument.AFTER)
     *     .upsert(true);
     * Document newDoc = executor.findOneAndReplace(filter, replacement, options); // returns the POST-replacement document (AFTER); upsert inserts if no match
     * }</pre>
     *
     * @param filter BSON filter to identify the document
     * @param replacement the replacement document
     * @param options additional options (null uses defaults)
     * @return the document (original or new based on options), or null if not found
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code replacement} is null, or if a document value cannot be converted
     *         from a Map, bean, or array of String name/value pairs, or if the converted replacement has a top-level field name starting
     *         with {@code $} (rejected by the driver before the command is sent)
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public Document findOneAndReplace(final Bson filter, final Object replacement, final FindOneAndReplaceOptions options)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(replacement, cs.replacement);

        if (options == null) {
            return coll.findOneAndReplace(filter, toDocument(replacement));
        } else {
            return coll.findOneAndReplace(filter, toDocument(replacement), options);
        }
    }

    /**
     * Finds and replaces with options and type conversion.
     *
     * <p>The most flexible find-and-replace method with full option control and type conversion.</p>
     *
     * <p><b>Result conversion:</b> the returned document is converted to {@code rowType} after the server has replaced (or, with
     * upsert, inserted) the document. A conversion failure is thrown with that write already applied, so retrying the call writes again.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FindOneAndReplaceOptions options = new FindOneAndReplaceOptions()
     *     .projection(Projections.exclude("_id"));
     * User result = executor.findOneAndReplace(filter, newUser, options, User.class); // matched doc (projected) as User, or null if no match
     * }</pre>
     *
     * @param <T> the target type for the result
     * @param filter BSON filter to identify the document
     * @param replacement the replacement document
     * @param options additional options (null uses defaults)
     * @param rowType class to convert the result to
     * @return the document as the specified type, or null if not found
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code replacement} is null, or if {@code rowType} is null, or if a
     *         document value cannot be converted from a Map, bean, or array of String name/value pairs, or if the converted replacement has a
     *         top-level field name starting with {@code $} (rejected by the driver before the command is sent), or if the returned document cannot
     *         be converted to {@code rowType} (the replacement has then already been applied)
     * @throws RuntimeException if a bean accessor, BSON implementation, codec, or value converter throws during request or result conversion
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ArrayStoreException if the result type is a reference-array type and a returned document value converted to its component
     *         type is still not an instance of it (a value that cannot be converted to it fails with {@link IllegalArgumentException})
     */
    public <T> T findOneAndReplace(final Bson filter, final Object replacement, final FindOneAndReplaceOptions options, final Class<T> rowType)
            throws IllegalArgumentException, RuntimeException, CodecConfigurationException, IllegalStateException, MongoException, ArrayStoreException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(replacement, cs.replacement);
        N.checkArgNotNull(rowType, cs.rowType);

        if (options == null) {
            return toEntity(coll.findOneAndReplace(filter, toDocument(replacement)), rowType);
        } else {
            return toEntity(coll.findOneAndReplace(filter, toDocument(replacement), options), rowType);
        }
    }

    /**
     * Finds and deletes a single document atomically.
     *
     * <p>Atomically finds and deletes a document, returning the deleted document.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson filter = Filters.eq("status", "expired");
     * Document deleted = executor.findOneAndDelete(filter); // returns the deleted document, or null if no document matched
     * }</pre>
     *
     * @param filter BSON filter to identify the document
     * @return the deleted document, or null if not found
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public Document findOneAndDelete(final Bson filter) throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        return findOneAndDelete(filter, (FindOneAndDeleteOptions) null);
    }

    /**
     * Finds and deletes a document atomically with type conversion.
     *
     * <p>Atomically deletes a document and returns it as the specified type.</p>
     *
     * <p><b>Result conversion:</b> the returned document is converted to {@code rowType} after the server has deleted it. A conversion
     * failure (for example a document with several fields requested as a single-value type) is thrown with the document already deleted,
     * so retrying the call deletes another matching document.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * User deleted = executor.findOneAndDelete(filter, User.class); // deleted document converted to User, or null if none matched
     * }</pre>
     *
     * @param <T> the target type for the result
     * @param filter BSON filter to identify the document
     * @param rowType class to convert the result to
     * @return the deleted document as the specified type, or null if not found
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null, or if the returned document cannot be converted to
     *         {@code rowType} (the document has then already been deleted)
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ArrayStoreException if the result type is a reference-array type and a returned document value converted to its component
     *         type is still not an instance of it (a value that cannot be converted to it fails with {@link IllegalArgumentException})
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean or map, or invoking a bean accessor, fails
     */
    public <T> T findOneAndDelete(final Bson filter, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, ArrayStoreException, RuntimeException {
        return findOneAndDelete(filter, null, rowType);
    }

    /**
     * Finds and deletes a document atomically with options.
     *
     * <p>Provides control over the find-and-delete operation including
     * projection, sort, and collation.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FindOneAndDeleteOptions options = new FindOneAndDeleteOptions()
     *     .sort(Sorts.ascending("priority"));
     * Document deleted = executor.findOneAndDelete(filter, options); // deletes (and returns) the lowest-priority match, or null if none
     * }</pre>
     *
     * @param filter BSON filter to identify the document
     * @param options additional options (null uses defaults)
     * @return the deleted document, or null if not found
     * @throws IllegalArgumentException if {@code filter} is null
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public Document findOneAndDelete(final Bson filter, final FindOneAndDeleteOptions options)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        N.checkArgNotNull(filter, cs.filter);

        if (options == null) {
            return coll.findOneAndDelete(filter);
        } else {
            return coll.findOneAndDelete(filter, options);
        }
    }

    /**
     * Finds and deletes with options and type conversion.
     *
     * <p>The most flexible find-and-delete method with full option control and type conversion.</p>
     *
     * <p><b>Result conversion:</b> the returned document is converted to {@code rowType} after the server has deleted it. A conversion
     * failure is thrown with the document already deleted, so retrying the call deletes another matching document.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FindOneAndDeleteOptions options = new FindOneAndDeleteOptions()
     *     .projection(Projections.include("name", "email"));
     * User deleted = executor.findOneAndDelete(filter, options, User.class); // deleted doc (only name/email) as User, or null if none matched
     * }</pre>
     *
     * @param <T> the target type for the result
     * @param filter BSON filter to identify the document
     * @param options additional options (null uses defaults)
     * @param rowType class to convert the result to
     * @return the deleted document as the specified type, or null if not found
     * @throws IllegalArgumentException if {@code filter} is null, or if {@code rowType} is null, or if the returned document cannot be converted to
     *         {@code rowType} (the document has then already been deleted)
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws ArrayStoreException if the result type is a reference-array type and a returned document value converted to its component
     *         type is still not an instance of it (a value that cannot be converted to it fails with {@link IllegalArgumentException})
     * @throws RuntimeException if converting a result value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean or map, or invoking a bean accessor, fails
     */
    public <T> T findOneAndDelete(final Bson filter, final FindOneAndDeleteOptions options, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException, ArrayStoreException, RuntimeException {
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        if (options == null) {
            return toEntity(coll.findOneAndDelete(filter), rowType);
        } else {
            return toEntity(coll.findOneAndDelete(filter, options), rowType);
        }
    }

    /**
     * Returns a stream of distinct values for the specified field.
     *
     * <p>Retrieves all unique values for a field across the collection. This runs MongoDB's native {@code distinct}
     * command, which unwinds an array-valued field: each array element is a separate distinct value (this includes
     * Java array properties, which the {@link MongoDBBase} codec writes as BSON arrays).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * executor.distinct("category", String.class) // returns a lazy Stream of the unique "category" values (null included if a document stores the field as null)
     *     .forEach(category -> System.out.println("Category: " + category));
     * }</pre>
     *
     * <p>The {@code distinct} command runs when this method is called and returns every value in one reply, which is decoded as
     * {@code rowType} right away: a value that cannot be decoded (for example a string or fractional value requested as {@code Long})
     * makes this call throw, and consuming the returned stream sends no further command.</p>
     *
     * @param <T> the type of the distinct values
     * @param fieldName the field to get distinct values for
     * @param rowType the class of the field values
     * @return a Stream of distinct values
     * @throws IllegalArgumentException if {@code fieldName} is null or empty, or if {@code rowType} is null, or if a returned value cannot be
     *         converted to a {@code rowType} that has no driver codec (such as {@code int.class}, which the {@link MongoDBBase} codec registry
     *         converts)
     * @throws BsonInvalidOperationException if a returned value cannot be decoded as {@code rowType}, for example a string or fractional
     *         value requested as {@code Long}, or a value that is not a document requested as a bean
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws RuntimeException if a returned value overflows the numeric range of a {@code rowType} without a driver codec, or a registered
     *         converter or type handler throws while converting it
     */
    public <T> Stream<T> distinct(final String fieldName, final Class<T> rowType) throws IllegalArgumentException, BsonInvalidOperationException,
            CodecConfigurationException, IllegalStateException, MongoException, RuntimeException {
        N.checkArgNotEmpty(fieldName, cs.fieldName);
        N.checkArgNotNull(rowType, cs.rowType);

        final MongoCursor<T> cursor = coll.distinct(fieldName, rowType).iterator();

        return Stream.of(cursor).onClose(closeHandler(cursor));
    }

    /**
     * Returns a stream of distinct values with filtering.
     *
     * <p>Retrieves unique values for a field from documents matching the filter. As with
     * {@link #distinct(String, Class)}, an array-valued field is unwound: each array element is a separate distinct
     * value.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Bson filter = Filters.gte("price", 100);
     * executor.distinct("brand", filter, String.class) // returns a lazy Stream of unique "brand" values among matching docs
     *     .forEach(brand -> System.out.println("Premium brand: " + brand));
     * }</pre>
     *
     * <p>As with {@link #distinct(String, Class)}, the command runs and every returned value is decoded as {@code rowType} when this method
     * is called, so a value that cannot be decoded makes this call throw; consuming the returned stream sends no further command.</p>
     *
     * @param <T> the type of the distinct values
     * @param fieldName the field to get distinct values for
     * @param filter BSON filter to apply before getting distinct values (must not be null)
     * @param rowType the class of the field values
     * @return a Stream of distinct values from filtered documents
     * @throws IllegalArgumentException if {@code fieldName} is null or empty, or if {@code filter} is null, or if {@code rowType} is null, or if
     *         a returned value cannot be converted to a {@code rowType} that has no driver codec (such as {@code int.class}, which the
     *         {@link MongoDBBase} codec registry converts)
     * @throws BsonInvalidOperationException if a returned value cannot be decoded as {@code rowType}, for example a string or fractional
     *         value requested as {@code Long}, or a value that is not a document requested as a bean
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @throws RuntimeException if a returned value overflows the numeric range of a {@code rowType} without a driver codec, or a registered
     *         converter or type handler throws while converting it
     */
    public <T> Stream<T> distinct(final String fieldName, final Bson filter, final Class<T> rowType) throws IllegalArgumentException,
            BsonInvalidOperationException, CodecConfigurationException, IllegalStateException, MongoException, RuntimeException {
        N.checkArgNotEmpty(fieldName, cs.fieldName);
        N.checkArgNotNull(filter, cs.filter);
        N.checkArgNotNull(rowType, cs.rowType);

        final MongoCursor<T> cursor = coll.distinct(fieldName, filter, rowType).iterator();

        return Stream.of(cursor).onClose(closeHandler(cursor));
    }

    /**
     * Executes an aggregation pipeline on the collection.
     *
     * <p>Processes documents through a series of stages to transform and analyze data.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Bson> pipeline = Arrays.asList(
     *     Aggregates.match(Filters.eq("status", "active")),
     *     Aggregates.group("$category", Accumulators.sum("total", 1))
     * );
     * executor.aggregate(pipeline) // returns a lazy Stream of the pipeline's output documents
     *     .forEach(doc -> System.out.println(doc));
     * }</pre>
     *
     * <p>The cursor is opened by this call. Further MongoDB, decoding, or result conversion failures can occur while consuming the returned
     * stream.</p>
     *
     * @param pipeline the aggregation pipeline stages
     * @return a Stream of aggregation results as Documents
     * @throws IllegalArgumentException if {@code pipeline} is null or contains a null stage (the driver rejects it while building the
     *         operation, before contacting a server)
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public Stream<Document> aggregate(final List<? extends Bson> pipeline)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        return aggregate(pipeline, Document.class);
    }

    /**
     * Executes an aggregation pipeline with type conversion.
     *
     * <p>Processes documents through an aggregation pipeline and converts results to the specified type.
     * Result types that can directly hold a {@link Document} (such as {@code Object} or {@link Bson}) receive
     * the raw output documents, matching {@code list}/{@code stream}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Bson> pipeline = Arrays.asList(
     *     Aggregates.match(Filters.gte("score", 80)),
     *     Aggregates.project(Projections.include("name", "score"))
     * );
     * executor.aggregate(pipeline, StudentScore.class) // returns a lazy Stream of pipeline outputs converted to StudentScore
     *     .forEach(score -> processScore(score));
     * }</pre>
     *
     * <p>The cursor is opened by this call. Further MongoDB, decoding, or result conversion failures can occur while consuming the returned
     * stream.</p>
     *
     * @param <T> the target type for results
     * @param pipeline the aggregation pipeline stages
     * @param rowType the class to convert results to
     * @return a Stream of typed aggregation results
     * @throws IllegalArgumentException if {@code pipeline} is null or contains a null stage (the driver rejects it while building the
     *         operation, before contacting a server), or if {@code rowType} is null
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    public <T> Stream<T> aggregate(final List<? extends Bson> pipeline, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        N.checkArgNotNull(pipeline, cs.pipeline);
        N.checkArgNotNull(rowType, cs.rowType);

        final Function<Document, T> mapper = rowType.isAssignableFrom(Document.class) ? null : toEntity(rowType);
        final MongoCursor<Document> cursor = coll.aggregate(pipeline, Document.class).iterator();

        if (mapper == null) {
            return (Stream<T>) Stream.of(cursor).onClose(closeHandler(cursor));
        } else {
            return Stream.of(cursor).map(mapper).onClose(closeHandler(cursor));
        }
    }

    /**
     * Groups documents by a single field.
     *
     * <p>A convenience method for simple grouping operations. Creates an aggregation
     * pipeline that groups documents by the specified field.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * executor.groupBy("category") // returns a lazy Stream of {_id: <category value>} group documents
     *     .forEach(group -> System.out.println(group));
     * }</pre>
     *
     * <p>The cursor is opened by this call. Further MongoDB, decoding, or result conversion failures can occur while consuming the returned
     * stream.</p>
     *
     * @param fieldName the field to group by; a dotted path such as {@code "a.b"} groups by the nested field, and each segment must be nonempty and must not start with {@code '$'}
     * @return a Stream of grouped documents
     * @throws IllegalArgumentException if {@code fieldName} is null, empty, or contains an empty or {@code '$'}-prefixed path segment (such as {@code "a..b"} or {@code "$status"})
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    @Beta
    public Stream<Document> groupBy(final String fieldName)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        return groupBy(fieldName, Document.class);
    }

    /**
     * Groups documents by a single field with type conversion.
     *
     * <p>Groups documents and converts results to the specified type.
     * {@link Document} results are the raw {@code {_id: <key>}} group documents; other Map, bean, and
     * {@code Object} results receive {@code {<fieldName>: <key>}} rows (a dotted {@code fieldName} such as
     * {@code "a.b"} yields the nested row {@code {a: {b: <key>}}}); a single-value {@code rowType}
     * (such as {@code String.class}) emits each group key converted to that type. The group of documents that
     * lack the field has key {@code null}: it is emitted as a {@code null} element for a plain wrapper or reference
     * {@code rowType} (such as {@code Integer.class} or {@code String.class}); it is omitted for a {@code rowType}
     * whose default value is not {@code null} &mdash; a primitive such as {@code int.class}, or a holder such as
     * {@code Optional.class}, {@code OptionalInt.class} or {@code Nullable.class} &mdash; rather than converted to that
     * default ({@code 0}, {@code Optional.empty()}, ...); it is included as a {@code {<fieldName>: null}} row for
     * Map, bean, and {@code Object} results (nested, such as {@code {a: {b: null}}}, for a dotted {@code fieldName});
     * and an object-array or {@code Collection} {@code rowType} (one element per top-level row field) receives a
     * one-element row holding that field's value: {@code [null]} for a plain {@code fieldName}, the nested document
     * {@code [{b: null}]} for a dotted {@code fieldName} such as {@code "a.b"}. Only a {@code null} or missing key forms that group: an
     * array key that merely contains {@code null} (such as {@code [1, null]}) is an ordinary group and is never omitted.</p>
     *
     * <p>Paths inside an embedded {@code _id} are supported: grouping {@code "_id.part"} with {@code Map.class} or
     * {@code Object.class} yields {@code {_id: {part: <key>}}} rows.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * executor.groupBy("department", DepartmentGroup.class) // returns a lazy Stream of group documents converted to DepartmentGroup
     *     .forEach(group -> processDepartment(group));
     * List<String> cities = executor.groupBy("address.city", String.class).toList(); // the group keys, e.g. ["Paris", "Rome"]
     * }</pre>
     *
     * <p>The cursor is opened by this call. Further MongoDB, decoding, or result conversion failures can occur while consuming the returned
     * stream.</p>
     *
     * @param <T> the target type for results
     * @param fieldName the field to group by; a dotted path such as {@code "a.b"} groups by the nested field, and each segment must be nonempty and must not start with {@code '$'}
     * @param rowType the class to convert results to
     * @return a Stream of typed grouped documents
     * @throws IllegalArgumentException if {@code fieldName} is null, empty, or contains an empty or {@code '$'}-prefixed path segment (such as {@code "a..b"} or {@code "$status"}),
     *         or if {@code rowType} is null
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    @Beta
    public <T> Stream<T> groupBy(final String fieldName, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        N.checkArgNotEmpty(fieldName, cs.fieldName);
        N.checkArgNotNull(rowType, cs.rowType);

        return aggregate(groupByPipeline(fieldName, false, rowType), rowType);
    }

    /**
     * Groups documents by multiple fields.
     *
     * <p>Creates an aggregation pipeline that groups documents by multiple fields.</p>
     *
     * <p>Documents that lack one of the group fields and documents holding {@code null} in it form one group; in the
     * {@code _id} key document that field is present with the value {@code null} (for example
     * {@code {_id: {category: "books", status: null}}}), and a dotted path such as {@code "a.b"} appears as the nested
     * document {@code {a: {b: <value>}}}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<String> fields = Arrays.asList("category", "status");
     * executor.groupBy(fields) // returns a lazy Stream of {_id: {category, status}} group documents
     *     .forEach(group -> System.out.println(group));
     * }</pre>
     *
     * <p>The cursor is opened by this call. Further MongoDB, decoding, or result conversion failures can occur while consuming the returned
     * stream.</p>
     *
     * @param fieldNames collection of fields to group by.
     *        Dotted paths produce nested key fields; paths must have nonempty segments that do not start with {@code '$'}, and no path may be an ancestor of another.
     * @return a Stream of grouped documents
     * @throws IllegalArgumentException if {@code fieldNames} is null or empty,
     *         contains a null path, an empty or {@code '$'}-prefixed path segment, or overlapping paths
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    @Beta
    public Stream<Document> groupBy(final Collection<String> fieldNames)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        return groupBy(fieldNames, Document.class);
    }

    /**
     * Groups documents by multiple fields with type conversion.
     *
     * <p>Groups by multiple fields and converts results to the specified type.</p>
     *
     * <p>Documents that lack one of the group fields and documents holding {@code null} in it form one group. In the
     * result that field is present with the value {@code null} &mdash; inside {@code _id} for {@link Document} rows, as a
     * top-level field or property for Map, bean and {@code Object} rows &mdash; and a dotted path such as {@code "a.b"}
     * appears as the nested document {@code {a: {b: <value>}}}.</p>
     *
     * <p>If {@code fieldNames} contains only one distinct field and {@code rowType} is a single-value type,
     * each group key is converted to that type. The null-key group is omitted for a single-value type whose default
     * value is not {@code null} (a primitive class token such as {@code int.class}, or {@code Optional.class},
     * {@code OptionalInt.class}, {@code Nullable.class} and similar holders) and emitted as {@code null} for a plain
     * wrapper or reference single-value type; an array key that merely contains {@code null} (such as {@code [1, null]}) is
     * an ordinary group and is never omitted.
     * With two or more distinct fields each row carries one value per field, so a single-value {@code rowType}
     * cannot hold it: consuming the stream then fails with {@link IllegalArgumentException}. Exception: dotted fields
     * under one top-level field (such as {@code "a.b"} and {@code "a.c"}) arrive as the single nested document
     * {@code {a: {b: ..., c: ...}}}, which is converted as a whole (to its JSON text for {@code String}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<String> fields = Arrays.asList("year", "month");
     * executor.groupBy(fields, MonthlyGroup.class) // returns a lazy Stream of year/month group documents converted to MonthlyGroup
     *     .forEach(group -> processMonthly(group));
     * }</pre>
     *
     * <p>The cursor is opened by this call. Further MongoDB, decoding, or result conversion failures can occur while consuming the returned
     * stream.</p>
     *
     * @param <T> the target type for results
     * @param fieldNames collection of fields to group by.
     *        Dotted paths produce nested key fields; paths must have nonempty segments that do not start with {@code '$'}, and no path may be an ancestor of another.
     * @param rowType the class to convert results to
     * @return a Stream of typed grouped documents
     * @throws IllegalArgumentException if {@code fieldNames} is null or empty,
     *         contains a null path, an empty or {@code '$'}-prefixed path segment, or overlapping paths, or if {@code rowType} is null
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    @Beta
    public <T> Stream<T> groupBy(final Collection<String> fieldNames, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        N.checkArgNotEmpty(fieldNames, cs.fieldNames);
        N.checkArgNotNull(rowType, cs.rowType);

        return aggregateGroups(groupByPipeline(fieldNames, false, rowType), fieldNames, false, rowType);
    }

    /**
     * Groups documents by a field and counts frequency.
     *
     * <p>A convenience method that groups documents and includes a count of documents in each group.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * executor.groupByAndCount("status") // returns a lazy Stream of {_id: <status>, count: <n>} documents
     *     .forEach(group -> System.out.println(
     *         "Status: " + group.get("_id") + ", Count: " + group.get("count")));
     * }</pre>
     *
     * <p>The cursor is opened by this call. Further MongoDB, decoding, or result conversion failures can occur while consuming the returned
     * stream.</p>
     *
     * @param fieldName the field to group by; a dotted path such as {@code "a.b"} groups by the nested field, and each segment must be nonempty and must not start with {@code '$'}
     * @return a Stream of documents with group id and count
     * @throws IllegalArgumentException if {@code fieldName} is null, empty, or contains an empty or {@code '$'}-prefixed path segment (such as {@code "a..b"} or {@code "$status"})
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    @Beta
    public Stream<Document> groupByAndCount(final String fieldName)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        return groupByAndCount(fieldName, Document.class);
    }

    /**
     * Groups and counts with type conversion.
     *
     * <p>Groups documents, counts frequency, and converts results to the specified type.
     * {@link Document} results are the raw {@code {_id: <key>, count: <n>}} group documents; other Map, bean,
     * and {@code Object} results receive {@code {<fieldName>: <key>, count: <n>}} rows. Because each row carries
     * two values, a single-value {@code rowType} (such as {@code String.class}) cannot hold it: consuming the
     * stream then fails with {@link IllegalArgumentException}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * executor.groupByAndCount("category", CategoryCount.class) // returns a lazy Stream of per-category count documents converted to CategoryCount
     *     .forEach(count -> processCount(count));
     * }</pre>
     *
     * <p>The cursor is opened by this call. Further MongoDB, decoding, or result conversion failures can occur while consuming the returned
     * stream.</p>
     *
     * @param <T> the target type for results
     * @param fieldName the field to group by; a dotted path such as {@code "a.b"} groups by the nested field, and each segment must be nonempty and must not start with {@code '$'}
     * @param rowType the class to convert results to
     * @return a Stream of typed documents with counts
     * @throws IllegalArgumentException if {@code fieldName} is null, empty, or contains an empty or {@code '$'}-prefixed path segment (such as {@code "a..b"} or {@code "$status"}),
     *         or if {@code rowType} is null, or if {@code fieldName} is
     *         {@code "count"} or starts with {@code "count."} (it would collide with the count column), and {@code rowType} is not {@link Document}
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    @Beta
    public <T> Stream<T> groupByAndCount(final String fieldName, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        N.checkArgNotEmpty(fieldName, cs.fieldName);
        N.checkArgNotNull(rowType, cs.rowType);

        return aggregateGroups(groupByPipeline(fieldName, true, rowType), List.of(fieldName), true, rowType);
    }

    /**
     * Groups documents by multiple fields and counts frequency.
     *
     * <p>Groups by multiple fields and includes a count of documents in each group.</p>
     *
     * <p>Documents that lack one of the group fields and documents holding {@code null} in it form one group; in the
     * {@code _id} key document that field is present with the value {@code null} (for example
     * {@code {_id: {category: "books", status: null}, count: 2}}), and a dotted path such as {@code "a.b"} appears as the
     * nested document {@code {a: {b: <value>}}}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<String> fields = Arrays.asList("category", "status");
     * executor.groupByAndCount(fields) // returns a lazy Stream of {_id: {category, status}, count: <n>} documents
     *     .forEach(group -> processGroupCount(group));
     * }</pre>
     *
     * <p>The cursor is opened by this call. Further MongoDB, decoding, or result conversion failures can occur while consuming the returned
     * stream.</p>
     *
     * @param fieldNames collection of fields to group by.
     *        Dotted paths produce nested key fields; paths must have nonempty segments that do not start with {@code '$'}, and no path may be an ancestor of another.
     * @return a Stream of documents with group ids and counts
     * @throws IllegalArgumentException if {@code fieldNames} is null or empty,
     *         contains a null path, an empty or {@code '$'}-prefixed path segment, or overlapping paths
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    @Beta
    public Stream<Document> groupByAndCount(final Collection<String> fieldNames)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        return groupByAndCount(fieldNames, Document.class);
    }

    /**
     * Groups by multiple fields, counts, and converts to type.
     *
     * <p>The most flexible grouping and counting method with type conversion.</p>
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
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<String> fields = Arrays.asList("year", "quarter");
     * executor.groupByAndCount(fields, QuarterlyCount.class) // returns a lazy Stream of year/quarter count documents converted to QuarterlyCount
     *     .forEach(count -> processQuarterly(count));
     * }</pre>
     *
     * <p>The cursor is opened by this call. Further MongoDB, decoding, or result conversion failures can occur while consuming the returned
     * stream.</p>
     *
     * @param <T> the target type for results
     * @param fieldNames collection of fields to group by.
     *        Dotted paths produce nested key fields; paths must have nonempty segments that do not start with {@code '$'}, and no path may be an ancestor of another.
     * @param rowType the class to convert results to
     * @return a Stream of typed documents with counts
     * @throws IllegalArgumentException if {@code fieldNames} is null or empty,
     *         contains a null path, an empty or {@code '$'}-prefixed path segment, or overlapping paths, or if {@code rowType} is null, or if {@code fieldNames} contains
     *         {@code "count"} or a path starting with {@code "count."} (either would collide with the count column), and
     *         {@code rowType} is not {@link Document}
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     */
    @Beta
    public <T> Stream<T> groupByAndCount(final Collection<String> fieldNames, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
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
     * @return the lazy stream of converted rows; a rejected row fails the consumption with {@link IllegalArgumentException}
     */
    private <T> Stream<T> aggregateGroups(final List<Document> pipeline, final Collection<String> fieldNames, final boolean count, final Class<T> rowType) {
        final String error = singleValueGroupRowError(fieldNames, count, rowType);

        if (error == null) {
            return aggregate(pipeline, rowType);
        }

        final MongoCursor<Document> cursor = coll.aggregate(pipeline, Document.class).iterator();

        return Stream.of(cursor).<T> map(row -> {
            throw new IllegalArgumentException(
                    "Cannot convert document holding " + error + " to single-value type " + ClassUtil.getCanonicalClassName(rowType) + ": " + row);
        }).onClose(closeHandler(cursor));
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

    private static List<Document> groupByPipeline(final String fieldName, final boolean count, final Class<?> rowType) throws IllegalArgumentException {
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
     *         {@link Document}, and a group field is {@code "count"} or starts with {@code "count."}
     */
    private static List<Document> groupByPipeline(final Collection<String> fieldNames, final boolean count, final Class<?> rowType)
            throws IllegalArgumentException {
        N.checkArgNotEmpty(fieldNames, cs.fieldNames);

        final Document groupFields = new Document();

        for (final String fieldName : fieldNames) {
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
     * Executes a map-reduce operation on the collection.
     *
     * <p>Performs server-side JavaScript processing using map and reduce functions.
     * Note: Map-reduce is deprecated in MongoDB 5.0+. Use aggregation pipeline instead.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * String mapFunction = "function() { emit(this.category, 1); }";
     * String reduceFunction = "function(key, values) { return Array.sum(values); }";
     * executor.mapReduce(mapFunction, reduceFunction) // returns a lazy Stream of the map-reduce output documents
     *     .forEach(result -> System.out.println(result));
     * }</pre>
     *
     * <p>The cursor is opened by this call. Further MongoDB, decoding, or result conversion failures can occur while consuming the returned
     * stream.</p>
     *
     * @param mapFunction JavaScript map function as string
     * @param reduceFunction JavaScript reduce function as string
     * @return a Stream of map-reduce results
     * @throws IllegalArgumentException if {@code mapFunction} is null or empty, or if {@code reduceFunction} is null or empty
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @deprecated Map-reduce is deprecated in MongoDB 5.0+. Use aggregate() instead.
     */
    @Deprecated
    public Stream<Document> mapReduce(final String mapFunction, final String reduceFunction)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        return mapReduce(mapFunction, reduceFunction, Document.class);
    }

    /**
     * Executes map-reduce with type conversion.
     *
     * <p>Performs map-reduce and converts results to the specified type.
     * Note: Map-reduce is deprecated in MongoDB 5.0+. Use aggregation pipeline instead.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * executor.mapReduce(mapFunction, reduceFunction, CategoryTotal.class) // returns a lazy Stream of map-reduce outputs converted to CategoryTotal
     *     .forEach(total -> processTotal(total));
     * }</pre>
     *
     * <p>The cursor is opened by this call. Further MongoDB, decoding, or result conversion failures can occur while consuming the returned
     * stream.</p>
     *
     * @param <T> the target type for results
     * @param mapFunction JavaScript map function as string
     * @param reduceFunction JavaScript reduce function as string
     * @param rowType the class to convert results to
     * @return a Stream of typed map-reduce results
     * @throws IllegalArgumentException if {@code mapFunction} is null or empty, or if {@code reduceFunction} is null or empty, or if {@code
     *         rowType} is null
     * @throws CodecConfigurationException if a request value or requested result type has no usable BSON codec
     * @throws IllegalStateException if the {@code MongoClient} that owns the underlying collection has been closed
     * @throws MongoException if the MongoDB command cannot complete because of a connection, authentication, server, or command error
     * @deprecated Map-reduce is deprecated in MongoDB 5.0+. Use aggregate() instead.
     */
    @Deprecated
    public <T> Stream<T> mapReduce(final String mapFunction, final String reduceFunction, final Class<T> rowType)
            throws IllegalArgumentException, CodecConfigurationException, IllegalStateException, MongoException {
        N.checkArgNotEmpty(mapFunction, cs.mapFunction);
        N.checkArgNotEmpty(reduceFunction, cs.reduceFunction);
        N.checkArgNotNull(rowType, cs.rowType);

        final Function<Document, T> mapper = rowType.isAssignableFrom(Document.class) ? null : toEntity(rowType);
        final MongoCursor<Document> cursor = coll.mapReduce(mapFunction, reduceFunction, Document.class).iterator();

        if (mapper == null) {
            return (Stream<T>) Stream.of(cursor).onClose(closeHandler(cursor));
        } else {
            return Stream.of(cursor).map(mapper).onClose(closeHandler(cursor));
        }
    }

}
