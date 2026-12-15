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

import org.bson.Document;

import com.landawn.abacus.da.cs;
import com.landawn.abacus.da.mongodb.MongoDBBase;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.N;
import com.mongodb.reactivestreams.client.MongoCollection;
import com.mongodb.reactivestreams.client.MongoDatabase;

/**
 * Reactive MongoDB database executor providing reactive streams support for non-blocking database operations.
 *
 * <p>This class extends {@link MongoDBBase} and integrates with MongoDB's
 * <strong>reactive streams</strong> driver
 * ({@link com.mongodb.reactivestreams.client.MongoDatabase}) to provide
 * Publisher-Subscriber based database operations. Database-operation methods on the produced
 * executors and mappers return {@link org.reactivestreams.Publisher Publisher}-valued results rather
 * than blocking on the calling thread; this facade's database/collection accessors and factories
 * return configured handles synchronously. The resulting API is suitable for reactive programming
 * patterns, backpressure handling, and integration with frameworks such as Project Reactor, RxJava,
 * and Akka Streams.</p>
 *
 * <p>For a blocking, synchronous variant built on the standard MongoDB driver, see
 * {@link com.landawn.abacus.da.mongodb.MongoDB}.</p>
 *
 * <p>This class has no {@code close()} method: it neither owns nor closes the {@code MongoClient} that created the
 * database. The caller closes that client when it is no longer needed; operations run through the collections, executors
 * and mappers obtained from this instance then fail with {@link IllegalStateException}. Writes and counts
 * ({@code exists}, {@code count}, {@code estimatedDocumentCount}, inserts, updates, replaces, deletes, bulk writes and
 * {@code findOneAndXxx}) build their driver operation when called and throw it there, while find-based reads,
 * {@code distinct}, {@code aggregate}, the grouping methods, {@code mapReduce} and {@code watch} return their publisher
 * and signal it on subscription (see {@link MongoCollectionExecutor}).</p>
 *
 * <h2>Key Features</h2>
 * <h3>Core Capabilities:</h3>
 * <ul>
 *   <li><strong>Reactive Streams:</strong> Full Publisher-Subscriber pattern support with backpressure</li>
 *   <li><strong>Non-blocking I/O:</strong> Driver I/O operations are represented as Publishers for
 *       asynchronous execution</li>
 *   <li><strong>Framework Integration:</strong> Compatible with Reactor, RxJava, and other reactive libraries</li>
 *   <li><strong>Stream Processing:</strong> Natural integration with stream processing pipelines</li>
 *   <li><strong>Resource Management:</strong> The driver manages cursor and connection-pool behavior;
 *       the caller remains responsible for the owning MongoDB client</li>
 *   <li><strong>Error Propagation:</strong> Driver failures use Publisher error signals; factory argument
 *       validation can fail synchronously</li>
 * </ul>
 *
 * <h3>Reactive Patterns:</h3>
 * <p>This executor supports various reactive patterns:</p>
 * <ul>
 *   <li><strong>Cold Publishers:</strong> Operations that start when subscribed to</li>
 *   <li><strong>Backpressure:</strong> Subscriber-controlled flow of data</li>
 *   <li><strong>Error Handling:</strong> Exception propagation through reactive streams</li>
 *   <li><strong>Completion Signals:</strong> Proper stream completion notification</li>
 * </ul>
 *
 * <h3>Thread Safety:</h3>
 * <p>This class is thread-safe. All operations can be called concurrently from multiple threads.
 * The underlying reactive streams implementation handles thread safety and concurrency.</p>
 *
 * <h3>Performance Considerations:</h3>
 * <ul>
 *   <li>MongoDB I/O represented by a Publisher starts on subscription; handle creation and argument
 *       validation happen immediately</li>
 *   <li>Backpressure prevents memory overflow with large result sets</li>
 *   <li>Connection pooling is managed by the MongoDB reactive driver</li>
 *   <li>Use proper Scheduler for computational work to avoid blocking I/O threads</li>
 * </ul>
 *
 * <p><b>Usage Examples:</b></p>
 * <pre>{@code
 * // Basic reactive setup:
 * MongoDB reactiveMongoDB = new MongoDB(reactiveDatabase);
 * MongoCollectionExecutor executor = reactiveMongoDB.collectionExecutor("users");
 * 
 * // With Project Reactor:
 * Flux<String> flux = executor.list(Filters.eq("status", "active"))
 *     .filter(doc -> doc.getInteger("age") > 18)
 *     .map(doc -> doc.getString("name"))
 *     .doOnNext(System.out::println);
 *
 * // Subscribe to start processing:
 * Disposable subscription = flux.subscribe(
 *     name -> System.out.println("User: " + name),
 *     error -> System.err.println("Error: " + error),
 *     () -> System.out.println("Processing complete")
 * );
 *
 * // Type-safe reactive mapping:
 * MongoCollectionMapper<User> mapper = reactiveMongoDB.collectionMapper(User.class);
 * Flux<User> users = mapper.list(Filters.eq("department", "Engineering"))
 *     .take(100)  // Limit processing
 *     .buffer(10) // Process in batches
 *     .flatMap(batch -> processBatch(batch));
 * }</pre>
 *
 * <p><strong>Important:</strong> Define a {@code String}- or {@code ObjectId}-typed "id" property (or one
 * annotated with {@code @Id}) in Java entities to map to MongoDB's "_id" field; an id property of any
 * other type is stored as an ordinary field. Writing an entity's id property as "_id" requires a setter method
 * (records and other setter-less immutable beans store a non-null {@code id} component under its own field name on
 * write and fall back to "_id" on read when that field is absent). The type is the one the entity class gives the
 * property, so an id declared by a generic superclass ({@code class Base<K> { @Id K id; }}) maps to "_id" for
 * {@code Entity extends Base<String>}.</p>
 *
 * @see com.landawn.abacus.da.mongodb.MongoDB
 * @see MongoDBBase
 * @see com.mongodb.reactivestreams.client.MongoDatabase
 * @see org.reactivestreams.Publisher
 * @see org.reactivestreams.Subscriber
 * @see com.mongodb.client.model.Filters
 * @see com.mongodb.client.model.Projections
 * @see com.mongodb.client.model.Sorts
 * @see com.mongodb.client.model.Updates
 * @see com.mongodb.client.model.Aggregates
 * @see com.mongodb.client.model.Indexes
 * @see <a href="https://www.mongodb.com/docs/drivers/java/reactive-streams/">MongoDB Reactive Streams Driver</a>
 * @see <a href="https://www.reactive-streams.org/">Reactive Streams Specification</a>
 */
public final class MongoDB extends MongoDBBase {

    private final MongoDatabase mongoDatabase;

    /**
     * Constructs a reactive MongoDB executor with the specified reactive database instance.
     *
     * <p>This constructor initializes the reactive MongoDB wrapper with the MongoDB reactive streams
     * database. The database is configured with the framework's custom codec registry to support
     * automatic POJO mapping and reactive BSON type conversions. That registry (the driver's default
     * codecs plus the framework's general bean codec) <i>replaces</i> the registry the supplied database
     * was configured with, so custom codecs registered on the client or database are not used by
     * collections obtained through this instance.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * MongoClient reactiveClient = MongoClients.create("mongodb://localhost:27017");
     * com.mongodb.reactivestreams.client.MongoDatabase reactiveDb =
     *     reactiveClient.getDatabase("myapp");
     *
     * MongoDB reactiveMongoDB = new MongoDB(reactiveDb);          // non-null wrapper; wraps reactiveDb with the framework codec registry
     *
     * // Edge case - null database is rejected eagerly:
     * new MongoDB(null);                                         // throws IllegalArgumentException: 'mongoDB' cannot be null
     * }</pre>
     *
     * @param mongoDB the reactive MongoDB database instance to wrap
     * @throws IllegalArgumentException if {@code mongoDB} is {@code null}
     * @see com.mongodb.reactivestreams.client.MongoDatabase
     */
    public MongoDB(final MongoDatabase mongoDB) throws IllegalArgumentException {
        N.checkArgNotNull(mongoDB, cs.mongoDB);
        mongoDatabase = mongoDB.withCodecRegistry(codecRegistry);
    }

    /**
     * Returns the underlying reactive MongoDB database instance for advanced operations.
     *
     * <p>This method provides direct access to the MongoDB reactive streams driver's {@code MongoDatabase}
     * object, allowing for advanced reactive operations not directly exposed by this wrapper. The returned
     * database instance is pre-configured with the appropriate codec registry for POJO mapping.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * MongoDB reactiveMongoDB = new MongoDB(reactiveDatabase);
     *
     * MongoDatabase db = reactiveMongoDB.db();                   // returns the codec-configured reactive MongoDatabase (never null)
     *
     * // Use reactive driver features directly (results are Reactive Streams Publishers, not abacus Stream):
     * Publisher<String> collectionNames = db.listCollectionNames();  // a cold Publisher; no I/O until subscribed
     *
     * // Repeated calls return the same wrapped instance:
     * boolean same = (db == reactiveMongoDB.db());              // returns true
     * }</pre>
     *
     * @return the reactive MongoDB database instance
     * @see com.mongodb.reactivestreams.client.MongoDatabase
     */
    public MongoDatabase db() {
        return mongoDatabase;
    }

    /**
     * Returns a reactive MongoDB collection for {@link Document} values.
     *
     * <p>This method returns a reactive collection that works with MongoDB's {@code Document} type.
     * Its database-I/O methods return Publishers, while metadata and configuration accessors remain
     * synchronous. This provides flexibility for dynamic document structures and reactive processing
     * pipelines.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * MongoDB reactiveMongoDB = new MongoDB(reactiveDatabase);
     *
     * MongoCollection<Document> userCollection = reactiveMongoDB.collection("users");  // returns a reactive MongoCollection<Document> (never null)
     * Publisher<Document> findPublisher = userCollection.find();                       // a cold Publisher; no query runs until subscribed
     *
     * // Process with reactive streams (a Reactive Streams Publisher, not abacus Stream):
     * Flux.from(findPublisher)
     *     .subscribe(doc -> System.out.println(doc.toJson()));
     *
     * // The name need not pre-exist: MongoDB creates the collection lazily on first write.
     * MongoCollection<Document> brandNew = reactiveMongoDB.collection("not_yet_created");  // returns a handle; no server round-trip here
     *
     * // The collection name is validated up front, consistent with collectionExecutor(String):
     * reactiveMongoDB.collection((String) null);                                       // throws IllegalArgumentException ("collectionName")
     * }</pre>
     *
     * @param collectionName the name of the MongoDB collection to retrieve
     * @return a reactive MongoCollection configured for Document operations
     * @throws IllegalArgumentException if collectionName is null or empty
     * @see Document
     * @see com.mongodb.reactivestreams.client.MongoCollection
     */
    public MongoCollection<Document> collection(final String collectionName) throws IllegalArgumentException {
        N.checkArgNotEmpty(collectionName, cs.collectionName);

        return mongoDatabase.getCollection(collectionName);
    }

    /**
     * Returns a reactive MongoDB collection configured for a specific Java type with automatic POJO mapping.
     *
     * <p>This method returns a strongly-typed reactive collection that automatically converts between
     * MongoDB documents and Java objects. Driver publishers serialize and deserialize values through
     * the configured codec registry and honour downstream demand.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * MongoDB reactiveMongoDB = new MongoDB(reactiveDatabase);
     *
     * MongoCollection<User> userCollection = reactiveMongoDB.collection("users", User.class);  // returns a reactive MongoCollection<User> (never null)
     * Publisher<User> userPublisher = userCollection.find();                                   // a cold Publisher; decoding uses the codec registry on subscription
     *
     * // Type-safe reactive processing (a Reactive Streams Publisher, not abacus Stream):
     * Flux.from(userPublisher)
     *     .filter(User::isActive)
     *     .map(User::getName)
     *     .subscribe(System.out::println);
     *
     * // Document.class is also valid and yields the same untyped view as collection(name):
     * MongoCollection<Document> raw = reactiveMongoDB.collection("users", Document.class);     // returns a Document-typed reactive collection
     *
     * // Both arguments are validated up front, consistent with collectionMapper(String, Class):
     * reactiveMongoDB.collection(null, User.class);                                           // throws IllegalArgumentException ("collectionName")
     * reactiveMongoDB.collection("users", (Class<User>) null);                                // throws IllegalArgumentException ("rowType")
     * }</pre>
     *
     * @param <T> the Java type for documents in this reactive collection
     * @param collectionName the name of the MongoDB collection to retrieve
     * @param rowType the Class object representing the document type
     * @return a reactive MongoCollection configured for the specified type
     * @throws IllegalArgumentException if collectionName is null or empty, or rowType is null
     * @see com.mongodb.reactivestreams.client.MongoCollection
     */
    public <T> MongoCollection<T> collection(final String collectionName, final Class<T> rowType) throws IllegalArgumentException {
        N.checkArgNotEmpty(collectionName, cs.collectionName);
        N.checkArgNotNull(rowType, cs.rowType);

        return mongoDatabase.getCollection(collectionName, rowType);
    }

    /**
     * Creates a reactive MongoCollectionExecutor for performing Publisher-based operations on the specified collection.
     *
     * <p>The reactive MongoCollectionExecutor provides a higher-level API for common MongoDB reactive operations
     * including CRUD operations, aggregation pipelines, and bulk operations. Its database-operation methods
     * return Publishers that integrate with reactive streams frameworks; {@code coll()} is a synchronous accessor.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * MongoDB reactiveMongoDB = new MongoDB(reactiveDatabase);
     *
     * MongoCollectionExecutor executor = reactiveMongoDB.collectionExecutor("users");  // returns a new executor wrapping the "users" collection (never null)
     *
     * // Reactive operations return Reactive Streams Publishers (Flux/Mono), not abacus Stream:
     * Flux<Document> findPublisher = executor.list(Filters.eq("status", "active"));    // cold Flux; query runs on subscription
     * Mono<InsertOneResult> insertPublisher = executor.insertOne(newUser);             // cold Mono; insert runs on subscription
     *
     * // Chain reactive operations:
     * executor.list(Filters.eq("priority", "high"))
     *     .take(10)
     *     .subscribe(doc -> processHighPriorityItem(doc));
     *
     * // Each call returns a distinct executor instance (no pooling):
     * boolean shared = (executor == reactiveMongoDB.collectionExecutor("users"));      // returns false
     *
     * // Edge case - null name is rejected eagerly:
     * reactiveMongoDB.collectionExecutor((String) null);                               // throws IllegalArgumentException: 'collectionName' cannot be null or empty
     * }</pre>
     *
     * @param collectionName the name of the MongoDB collection
     * @return a reactive MongoCollectionExecutor for the specified collection
     * @throws IllegalArgumentException if collectionName is null or empty
     * @see MongoCollectionExecutor
     * @see org.reactivestreams.Publisher
     */
    public MongoCollectionExecutor collectionExecutor(final String collectionName) throws IllegalArgumentException {
        N.checkArgNotEmpty(collectionName, cs.collectionName);

        return new MongoCollectionExecutor(mongoDatabase.getCollection(collectionName));
    }

    /**
     * Creates a reactive MongoCollectionExecutor for performing Publisher-based operations on the provided collection instance.
     *
     * <p>This overload allows you to pass a pre-configured reactive MongoCollection instance,
     * which is useful when you need specific collection-level configurations like read preferences,
     * write concerns, or custom codec registries while maintaining reactive capabilities.</p>
     *
     * <p>The collection is used as-is, including its codec registry: unlike a collection obtained by name, it
     * does not receive this instance's framework codec registry, so writing an entity with a nested bean
     * property, or with an array property other than {@code byte[]} (such as a {@code String[]}, which the
     * framework registry stores as a BSON array), fails with {@code CodecConfigurationException} unless the
     * collection comes from {@link #db()} (or its own registry can encode that value). The driver encodes such a
     * value only when the write runs, so the exception is signalled through the write's publisher on subscription,
     * not thrown when the publisher is built.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * MongoDB reactiveMongoDB = new MongoDB(reactiveDatabase);
     * MongoCollection<Document> customCollection = reactiveMongoDB.db()   // keeps the framework codec registry
     *     .getCollection("users")
     *     .withReadPreference(ReadPreference.secondaryPreferred());
     *
     * MongoCollectionExecutor executor = reactiveMongoDB.collectionExecutor(customCollection);  // returns a new executor wrapping the supplied collection (never null)
     *
     * // The provided collection is wrapped as-is, so its custom settings are preserved:
     * boolean same = (executor.coll() == customCollection);                                    // returns true
     *
     * // All operations will use the custom collection settings; results are Reactive Streams Publishers:
     * Publisher<Long> countPublisher = executor.count();                                       // a cold Publisher; counts on subscription
     *
     * // Edge case - null collection is rejected eagerly:
     * reactiveMongoDB.collectionExecutor((MongoCollection<Document>) null);                    // throws IllegalArgumentException: 'collection' cannot be null
     * }</pre>
     *
     * @param collection the reactive MongoDB collection instance to wrap
     * @return a reactive MongoCollectionExecutor for the provided collection
     * @throws IllegalArgumentException if collection is null
     * @see MongoCollectionExecutor
     * @see com.mongodb.reactivestreams.client.MongoCollection
     */
    public MongoCollectionExecutor collectionExecutor(final MongoCollection<Document> collection) throws IllegalArgumentException {
        N.checkArgNotNull(collection, cs.collection);

        return new MongoCollectionExecutor(collection);
    }

    /**
     * Creates a reactive MongoCollectionMapper for object-document mapping with automatic collection naming.
     *
     * <p>This convenience method creates a reactive mapper using the simple class name as the collection name.
     * The mapper provides reactive object-document mapping capabilities, automatically converting between
     * Java objects and MongoDB documents with Publisher-based operations and proper backpressure handling.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * MongoDB reactiveMongoDB = new MongoDB(reactiveDatabase);
     *
     * MongoCollectionMapper<User> userMapper = reactiveMongoDB.collectionMapper(User.class);  // returns a mapper bound to the "User" collection (simple class name)
     *
     * // Reactive operations return a Reactive Streams Publisher (Flux/Mono), not abacus Stream:
     * Flux<User> userFlux = userMapper.list(Filters.eq("active", true));            // cold Flux; query runs on subscription
     * userFlux
     *     .doOnNext(user -> System.out.println("Active user: " + user.getName()))
     *     .subscribe();
     *
     * // The collection name is derived from the SIMPLE class name, not the fully-qualified name:
     * MongoCollectionMapper<Order> orderMapper = reactiveMongoDB.collectionMapper(Order.class);  // uses "Order", not "com.example.Order"
     *
     * // Edge case - null rowType is rejected eagerly, consistent with collectionMapper(String, Class):
     * reactiveMongoDB.collectionMapper((Class<User>) null);                                  // throws IllegalArgumentException ("rowType")
     * }</pre>
     *
     * @param <T> the entity type for reactive mapping
     * @param rowType the Class object representing the entity type
     * @return a reactive MongoCollectionMapper for the specified entity type
     * @throws IllegalArgumentException if rowType is null, or if rowType has an empty simple name (for example, an anonymous
     *         class), because the derived collection name must not be empty
     * @see MongoCollectionMapper
     * @see org.reactivestreams.Publisher
     */
    public <T> MongoCollectionMapper<T> collectionMapper(final Class<T> rowType) throws IllegalArgumentException {
        N.checkArgNotNull(rowType, cs.rowType);

        return collectionMapper(ClassUtil.getSimpleClassName(rowType), rowType);
    }

    /**
     * Creates a reactive MongoCollectionMapper for the specified collection and entity type.
     *
     * <p>This method creates a strongly-typed reactive collection mapper that provides object-document
     * mapping (ODM) capabilities for MongoDB collections with reactive streams support. The mapper handles
     * automatic conversion between Java entities and BSON documents with Publisher-based operations.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * MongoDB reactiveMongoDB = new MongoDB(reactiveDatabase);
     *
     * MongoCollectionMapper<User> userMapper = reactiveMongoDB.collectionMapper("users", User.class);  // returns a mapper bound to the "users" collection (never null)
     *
     * // Reactive type-safe operations return Reactive Streams Publishers (Flux/Mono), not abacus Stream:
     * Flux<User> activeUsers = userMapper.list(Filters.eq("status", "active"));  // cold Flux; query runs on subscription
     * Mono<InsertOneResult> insertResult = userMapper.insertOne(newUser);        // cold Mono; insert runs on subscription
     *
     * // Process with backpressure:
     * activeUsers
     *     .buffer(100)  // Process in batches
     *     .subscribe(batch -> processBatch(batch));
     *
     * // Edge case - null collection name is rejected eagerly:
     * reactiveMongoDB.collectionMapper((String) null, User.class);                        // throws IllegalArgumentException: 'collectionName' cannot be null or empty
     *
     * // Edge case - null rowType is rejected eagerly:
     * reactiveMongoDB.collectionMapper("users", (Class<User>) null);                      // throws IllegalArgumentException: 'rowType' cannot be null
     * }</pre>
     *
     * @param <T> the entity type for reactive object-document mapping
     * @param collectionName the name of the MongoDB collection to map
     * @param rowType the Class representing the entity type
     * @return a reactive MongoCollectionMapper configured for the specified type and collection
     * @throws IllegalArgumentException if collectionName is null or empty, or rowType is null
     * @see MongoCollectionMapper
     * @see org.reactivestreams.Publisher
     * @see #collectionMapper(Class)
     */
    @SuppressWarnings("rawtypes")
    public <T> MongoCollectionMapper<T> collectionMapper(final String collectionName, final Class<T> rowType) throws IllegalArgumentException {
        N.checkArgNotEmpty(collectionName, cs.collectionName);
        N.checkArgNotNull(rowType, cs.rowType);

        return new MongoCollectionMapper(collectionExecutor(collectionName), rowType);
    }

    /**
     * Creates a reactive MongoCollectionMapper for an existing reactive MongoCollection with custom configuration.
     *
     * <p>This method allows creation of a reactive mapper using a pre-configured reactive MongoCollection instance,
     * which is useful when you need specific collection-level settings like custom read preferences,
     * write concerns, or codec registries while maintaining reactive object-document mapping capabilities.</p>
     *
     * <p>The collection is used as-is, including its codec registry: unlike a collection obtained by name, it
     * does not receive this instance's framework codec registry, so writing an entity with a nested bean
     * property, or with an array property other than {@code byte[]} (such as a {@code String[]}, which the
     * framework registry stores as a BSON array), fails with {@code CodecConfigurationException} unless the
     * collection comes from {@link #db()} (or its own registry can encode that value). The driver encodes such a
     * value only when the write runs, so the exception is signalled through the write's publisher on subscription,
     * not thrown when the publisher is built.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * MongoDB reactiveMongoDB = new MongoDB(reactiveDatabase);
     * MongoCollection<Document> customCollection = reactiveMongoDB.db()   // keeps the framework codec registry
     *     .getCollection("users")
     *     .withWriteConcern(WriteConcern.MAJORITY)
     *     .withReadPreference(ReadPreference.primaryPreferred());
     *
     * MongoCollectionMapper<User> mapper = reactiveMongoDB.collectionMapper(customCollection, User.class);  // returns a mapper wrapping the supplied collection (never null)
     *
     * // The provided collection is wrapped as-is, so its custom settings are preserved:
     * boolean same = (mapper.collectionExecutor().coll() == customCollection);                            // returns true
     *
     * // All operations use custom collection settings; results are Reactive Streams Publishers, not abacus Stream:
     * Flux<User> users = mapper.list(Filters.eq("department", "Engineering"));                  // cold Flux; query runs on subscription
     *
     * // Edge case - null collection is rejected eagerly:
     * reactiveMongoDB.collectionMapper((MongoCollection<Document>) null, User.class);                    // throws IllegalArgumentException: 'collection' cannot be null
     *
     * // Edge case - null rowType is rejected eagerly:
     * reactiveMongoDB.collectionMapper(customCollection, (Class<User>) null);                            // throws IllegalArgumentException: 'rowType' cannot be null
     * }</pre>
     *
     * @param <T> the entity type for reactive object-document mapping
     * @param collection the pre-configured reactive MongoDB collection instance
     * @param rowType the Class representing the entity type for mapping
     * @return a reactive MongoCollectionMapper for the provided collection and type
     * @throws IllegalArgumentException if collection or rowType is null
     * @see MongoCollectionMapper
     * @see com.mongodb.reactivestreams.client.MongoCollection
     */
    @SuppressWarnings("rawtypes")
    public <T> MongoCollectionMapper<T> collectionMapper(final MongoCollection<Document> collection, final Class<T> rowType) throws IllegalArgumentException {
        N.checkArgNotNull(collection, cs.collection);
        N.checkArgNotNull(rowType, cs.rowType);

        return new MongoCollectionMapper(collectionExecutor(collection), rowType);
    }

    /**
     * Converts a BSON {@link Document} into an instance of {@code rowType} using the same mapping
     * rules as the synchronous variant. This {@code protected static} method is a bridge that
     * delegates to {@link MongoDBBase#readRow(Document, Class)} (so a {@link org.bson.BsonDocument} or
     * {@link org.bson.RawBsonDocument} {@code rowType} receives the row encoded through the framework codec registry, and a
     * {@link org.bson.BsonArray} or {@link org.bson.RawBsonArray} {@code rowType} the row's values encoded the same way; another
     * {@code BsonArray} or {@code BsonDocument} subclass is rejected); it exists so reactive
     * collaborators in this package can decode rows without referencing the protected helper on
     * the base class directly (this class is {@code final}, so it has no subclasses).
     *
     * @param <T> the target row type
     * @param row the BSON document to convert; if {@code null}, the helper's null-handling
     *            contract applies (the default value of {@code rowType} is returned, or
     *            {@code null} when {@code rowType} is {@code null})
     * @param rowType the target Java class to map the document to, or {@code null} to produce an {@code Object[]}
     * @return an instance of {@code rowType} populated from {@code row}
     * @throws IllegalArgumentException if {@code rowType} is a {@link java.util.Collection} or {@link java.util.Map} type that cannot be
     *         instantiated or that rejects a field value (a {@code null} value in an {@code ArrayDeque} or {@code ConcurrentHashMap}, or values
     *         a {@code TreeSet} cannot compare, for example), if a bean {@code rowType} cannot be populated from the row, if a scalar {@code rowType} is requested for a row with multiple
     *         non-{@code _id} fields, if {@code rowType} is a {@code BsonArray} or {@code BsonDocument} subclass other than
     *         {@link org.bson.RawBsonArray} and {@link org.bson.RawBsonDocument}, or if a field value cannot be converted to {@code rowType}
     * @throws ArrayStoreException if {@code rowType} is a reference-array type and a row value converted to its component type is
     *         still not an instance of it (a value that cannot be converted to it fails with {@link IllegalArgumentException})
     * @throws org.bson.codecs.configuration.CodecConfigurationException if {@code rowType} is {@link org.bson.BsonDocument},
     *         {@link org.bson.RawBsonDocument}, {@link org.bson.BsonArray}, {@link org.bson.RawBsonArray} or a {@link org.bson.BsonValue}
     *         class and a value has no usable codec (for example a
     *         {@code UUID}, since the framework codec registry specifies no UUID representation)
     * @throws RuntimeException if converting a row value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing the requested collection, map, or bean, adding row values, or invoking a bean accessor fails
     * @see MongoDBBase#readRow(Document, Class)
     */
    protected static <T> T readRow(final Document row, final Class<T> rowType) throws IllegalArgumentException, ArrayStoreException, RuntimeException {
        return MongoDBBase.readRow(row, rowType);
    }

    /**
     * Converts a decoded field value for reactive result mapping. This bridge delegates to
     * {@link MongoDBBase#convertBsonValue(Object, Class)}, so binary data becomes readable {@code byte[]} or
     * {@code ByteBuffer} values, a {@link java.util.Date} requested as {@link java.time.LocalDate},
     * {@link java.time.LocalDateTime} or {@link java.time.LocalTime} is read in UTC, as the driver's codecs write those types,
     * one requested as {@link java.time.ZonedDateTime}, {@link java.time.OffsetDateTime}, {@link java.time.OffsetTime},
     * {@link java.util.Calendar} or {@link javax.xml.datatype.XMLGregorianCalendar} is read in UTC as well, and so is a number
     * requested as one of these classes other than {@code OffsetTime} (the instant of its epoch milliseconds), while text is
     * read by the library's text conversion (see {@linkplain MongoDBBase##date-time Date-Time Conversion}),
     * a {@link org.bson.BsonRegularExpression} requested as {@link java.util.regex.Pattern} is compiled with its options as flags,
     * stored JSON array literals for string-element array types and text stored for {@link Number} itself are parsed back,
     * {@link org.bson.BsonDocument} / {@link org.bson.BsonArray} and Java containers/documents requested as
     * {@link org.bson.RawBsonDocument} or {@link org.bson.RawBsonArray} are encoded into their raw forms,
     * a decoded Java value requested as a {@link org.bson.BsonValue} class is encoded into it, an embedded document requested
     * as a bean class (a record too) is read as an embedded bean document is, and a collection or array requested as an
     * object-array type has each element converted to its component type by the same rules.
     *
     * @param <T> the requested value type
     * @param value the decoded field value, possibly null
     * @param targetType the requested Java type
     * @return the converted field value
     * @throws IllegalArgumentException if {@code targetType} is null or the value cannot be converted to the requested type (also an
     *         embedded document requested as a BSON value type such as {@link org.bson.types.Binary} or {@link org.bson.types.Code} that does
     *         not describe it, or a value whose BSON form is not of a requested {@link org.bson.BsonValue} class, such as an {@code Integer}
     *         requested as {@code BsonString})
     * @throws org.bson.codecs.configuration.CodecConfigurationException if a value requested as a {@link org.bson.BsonValue} class has no
     *         usable codec
     * @throws RuntimeException if numeric conversion overflows the target range ({@link ArithmeticException}), or a registered
     *         converter or type handler, or a bean constructor or setter, throws while converting the selected value
     * @see MongoDBBase#convertBsonValue(Object, Class)
     */
    protected static <T> T convertBsonValue(final Object value, final Class<T> targetType) throws IllegalArgumentException, RuntimeException {
        return MongoDBBase.convertBsonValue(value, targetType);
    }

    /**
     * Validates supported {@link com.landawn.abacus.util.Dataset} row types for reactive query overloads by delegating to
     * {@link MongoDBBase#checkResultClass(Class)}.
     *
     * @param rowType the requested row type
     * @throws IllegalArgumentException if {@code rowType} is {@code null}, or is neither a class {@code Beans.isBeanClass} accepts (an entity,
     *         or a single-value class accepted for its getters, such as {@link org.bson.types.Binary} or {@code Holder}) nor assignable to
     *         {@link java.util.Map}, or is a {@link java.util.TimeZone} subclass that no stored time zone id is read as (such as
     *         {@link java.util.SimpleTimeZone}: only the id of a time zone is stored, and it is read as the zone
     *         {@code TimeZone.getTimeZone(id)} gives; use {@code TimeZone} as the row type)
     */
    protected static void checkResultClass(final Class<?> rowType) throws IllegalArgumentException {
        MongoDBBase.checkResultClass(rowType);
    }

}
