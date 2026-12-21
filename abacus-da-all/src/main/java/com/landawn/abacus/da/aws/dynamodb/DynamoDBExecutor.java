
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

package com.landawn.abacus.da.aws.dynamodb;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.IntFunction;

import com.amazonaws.AmazonClientException;
import com.amazonaws.services.dynamodbv2.AmazonDynamoDBClient;
import com.amazonaws.services.dynamodbv2.datamodeling.DynamoDBMapper;
import com.amazonaws.services.dynamodbv2.datamodeling.DynamoDBMapperConfig;
import com.amazonaws.services.dynamodbv2.model.AttributeAction;
import com.amazonaws.services.dynamodbv2.model.AttributeValue;
import com.amazonaws.services.dynamodbv2.model.AttributeValueUpdate;
import com.amazonaws.services.dynamodbv2.model.BatchGetItemRequest;
import com.amazonaws.services.dynamodbv2.model.BatchGetItemResult;
import com.amazonaws.services.dynamodbv2.model.BatchWriteItemRequest;
import com.amazonaws.services.dynamodbv2.model.BatchWriteItemResult;
import com.amazonaws.services.dynamodbv2.model.ComparisonOperator;
import com.amazonaws.services.dynamodbv2.model.Condition;
import com.amazonaws.services.dynamodbv2.model.DeleteItemRequest;
import com.amazonaws.services.dynamodbv2.model.DeleteItemResult;
import com.amazonaws.services.dynamodbv2.model.DeleteRequest;
import com.amazonaws.services.dynamodbv2.model.GetItemRequest;
import com.amazonaws.services.dynamodbv2.model.GetItemResult;
import com.amazonaws.services.dynamodbv2.model.KeysAndAttributes;
import com.amazonaws.services.dynamodbv2.model.PutItemRequest;
import com.amazonaws.services.dynamodbv2.model.PutItemResult;
import com.amazonaws.services.dynamodbv2.model.PutRequest;
import com.amazonaws.services.dynamodbv2.model.QueryRequest;
import com.amazonaws.services.dynamodbv2.model.QueryResult;
import com.amazonaws.services.dynamodbv2.model.ScanRequest;
import com.amazonaws.services.dynamodbv2.model.ScanResult;
import com.amazonaws.services.dynamodbv2.model.UpdateItemRequest;
import com.amazonaws.services.dynamodbv2.model.UpdateItemResult;
import com.amazonaws.services.dynamodbv2.model.WriteRequest;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.da.StoredJson;
import com.landawn.abacus.da.ValueWrappers;
import com.landawn.abacus.da.cs;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.logging.LoggerFactory;
import com.landawn.abacus.parser.ParserUtil.PropInfo;
import com.landawn.abacus.query.QueryUtil;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.IOUtil;
import com.landawn.abacus.util.IntFunctions;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.Strings;
import com.landawn.abacus.util.function.Function;
import com.landawn.abacus.util.stream.Stream;

/**
 * Maps DynamoDB items to Java beans, maps, arrays, collections, and scalar values using AWS SDK v1.
 *
 * <p>Use {@link #mapper(Class)} for a table with an annotated entity and one or two key properties.
 * The request overloads also accept SDK requests directly. Batch calls send one request, so keep each
 * batch within the service limits of 25 writes or 100 reads. To retry unprocessed reads, use the
 * underlying client to obtain the unprocessed keys.</p>
 *
 * <p>{@code list} and {@code query} decode successive pages into a list or dataset. A nonempty
 * {@code exclusiveStartKey} requests a single page from these methods. {@code stream} and {@code scan}
 * fetch pages lazily, following the continuation key even when a filter leaves a page empty. Their
 * starting key determines the first page and their request limit applies to each page.</p>
 *
 * <p>{@link #close()} closes the supplied client. Finish consuming streams and awaiting asynchronous calls
 * before closing it. Use {@link #async()} for asynchronous operations on the same client.</p>
 *
 * <pre>{@code
 * try (DynamoDBExecutor executor = new DynamoDBExecutor(client)) {
 *     DynamoDBExecutor.Mapper<User> users = executor.mapper(User.class);
 *     User user = new User("123", "John Doe");
 *     users.putItem(user);
 *     User retrieved = users.getItem(user);
 * }
 * }</pre>
 *
 * <p><b>Validation:</b> Constructors and methods throw {@link IllegalArgumentException} (not {@code NullPointerException})
 * when a required argument, including a request object such as {@code GetItemRequest} or {@code PutItemRequest}, is
 * {@code null}. Exception: the table-name/key/item/request-items arguments of the thin pass-through overloads (for
 * example {@code getItem(String, Map)}, {@code putItem(String, Map)}, {@code batchWriteItem(Map)}) are not checked
 * locally; they are sent to the SDK as-is and a {@code null} or invalid value surfaces as an
 * {@link AmazonClientException} (typically a service {@code ValidationException}), as documented on each method.
 * Parameters documented as nullable (for example a {@code null} result object, item, or projection list)
 * are accepted as described on each method. The {@link IllegalStateException} thrown when a {@link ConditionBuilder}
 * is reused after {@link ConditionBuilder#build()} signals builder state, not a {@code null} argument.</p>
 *
 * <p><b>AWS SDK v1 vs v2:</b> This class wraps the legacy AWS SDK v1 client
 * ({@link com.amazonaws.services.dynamodbv2.AmazonDynamoDBClient}) and the v1
 * {@link com.amazonaws.services.dynamodbv2.model.AttributeValue} model. The v2 variant lives in the
 * {@code com.landawn.abacus.da.aws.dynamodb.v2} sub-package and wraps {@code software.amazon.awssdk.services.dynamodb}
 * types; the two are not interchangeable.</p>
 *
 * <p><b>Container rows:</b> sequenced maps, sets and collections preserve the returned item's iteration order.
 * A bidirectional map requires distinct, non-null values. Immutable row types are finalized after decoding.
 * {@link java.util.concurrent.ArrayBlockingQueue} rows have capacity for all attributes (one for an empty projected row)
 * and reject null values. Copy-on-write lists and sets are constructed in bulk, avoiding a backing-array copy
 * for every attribute. DynamoDB does not guarantee attribute order. Use a bean or map row to identify values by name.</p>
 *
 * <p>A typed object-array row converts each attribute to its component type. For a {@code ByteBuffer[][]}
 * row, each list of binary attributes becomes an array of readable buffers. A {@code SequencedSet[]}
 * row preserves the order of first occurrences in each returned list.</p>
 *
 * <p>When reading a caller-built SDK item, each list or map is decoded independently.
 * Two fields can reference the same child. Cyclic attribute values and nested maps with
 * duplicate string names are rejected with {@link IllegalArgumentException}.</p>
 *
 * <p><b>Naming convention</b></p>
 * <p>Item operations follow the DynamoDB SDK, including {@code getItem}, {@code batchGetItem},
 * {@code putItem}, {@code updateItem}, {@code deleteItem} and {@code batchWriteItem}.
 * Alongside {@code query} and {@code scan}, the executor provides {@code list} and {@code stream}
 * for mapped results and {@code query} overloads that return a {@code Dataset}.</p>
 *
 * @see com.amazonaws.services.dynamodbv2.AmazonDynamoDBClient
 * @see AsyncDynamoDBExecutor
 * @see <a href="https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/">DynamoDB Developer Guide</a>
 */
public final class DynamoDBExecutor extends DynamoDBExecutorBase implements AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(DynamoDBExecutor.class);

    private static final ItemDecoder<AttributeValue> ITEM_DECODER = new ItemDecoder<>(AttributeValue.class, DynamoDBExecutor::toValue,
            DynamoDBExecutor::toValue, (value, type) -> decodeAttribute(value, true, null, attributeTarget(type)));

    static {
        N.registerConverter(AttributeValue.class, ITEM_DECODER.typed());
    }

    /**
     * Lazy holder for the shared, library-default {@link AsyncExecutor} used for asynchronous operations by
     * executors constructed without an explicit {@code AsyncExecutor}, so static utility access does not allocate
     * thread pools during class initialization. The core pool is {@code max(64, CPU_CORES * 8)} threads, created as
     * tasks arrive and kept when idle. The maximum pool size {@code max(128, CPU_CORES * 16)} and the 180&nbsp;second
     * keep-alive are passed as well, but {@link AsyncExecutor} queues tasks in an unbounded queue, so at most the core
     * number of tasks run at once and further ones wait in that queue.
     */
    private static final class DefaultAsyncExecutorHolder {
        static final AsyncExecutor INSTANCE = new AsyncExecutor(//
                N.max(64, IOUtil.CPU_CORES * 8), // coreThreadPoolSize
                N.max(128, IOUtil.CPU_CORES * 16), // maxThreadPoolSize
                180L, TimeUnit.SECONDS);
    }

    private final AmazonDynamoDBClient dynamoDBClient;

    private final DynamoDBMapper mapper;

    private final AsyncDynamoDBExecutor asyncDBExecutor;

    /**
     * Constructs a new DynamoDBExecutor with the specified DynamoDB client using default configuration.
     *
     * <p>This constructor uses default DynamoDBMapperConfig and the shared, library-default async
     * executor (a single static, CPU-sized thread pool shared by all executors constructed without
     * an explicit {@link AsyncExecutor}). Requests are sent through the supplied client as configured: its
     * retry, timeout, and connection-pool settings are not changed by this executor.</p>
     *
     * <p><b>Default Configuration:</b></p>
     * <ul>
     * <li>Default DynamoDBMapperConfig with standard naming conventions</li>
     * <li>CPU-optimized async thread pool (max(64, CPU_CORES * 8) core threads)</li>
     * <li>The supplied client's own retry and connection settings</li>
     * <li>No automatic release of the client: call {@link #close()} when the executor is no longer needed</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // build() is declared to return the AmazonDynamoDB interface; the instance it creates is an AmazonDynamoDBClient
     * AmazonDynamoDBClient dynamoClient = (AmazonDynamoDBClient) AmazonDynamoDBClientBuilder.standard()
     *     .withCredentials(credentialsProvider)
     *     .withRegion(Regions.US_EAST_1)
     *     .build();
     *
     * DynamoDBExecutor executor = new DynamoDBExecutor(dynamoClient);
     * }</pre>
     *
     * @param dynamoDB the Amazon DynamoDB client to use for database operations. Must not be null.
     * @throws IllegalArgumentException if dynamoDB is null
     * @see #DynamoDBExecutor(AmazonDynamoDBClient, DynamoDBMapperConfig)
     * @see #DynamoDBExecutor(AmazonDynamoDBClient, DynamoDBMapperConfig, AsyncExecutor)
     */
    public DynamoDBExecutor(final AmazonDynamoDBClient dynamoDB) throws IllegalArgumentException {
        this(dynamoDB, null);
    }

    /**
     * Constructs a new DynamoDBExecutor with specified DynamoDB client and mapper configuration.
     *
     * <p>This constructor allows customization of DynamoDB mapping behavior including save behavior,
     * read consistency, table-name resolution, and other mapper-specific settings while using the default async executor.
     * The configuration controls how Java objects are mapped to and from DynamoDB items.</p>
     *
     * <p><b>Configuration Options:</b></p>
     * <ul>
     * <li>Save behavior and consistent-read settings</li>
     * <li>Table-name overrides, prefixes, and resolvers</li>
     * <li>Pagination loading strategy</li>
     * <li>Conversion schema and type-converter factory</li>
     * <li>Request metrics and batch load/write retry strategies</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * DynamoDBMapperConfig config = DynamoDBMapperConfig.builder()
     *     .withTableNameOverride(DynamoDBMapperConfig.TableNameOverride.withTableNamePrefix("dev_"))
     *     .withConsistentReads(DynamoDBMapperConfig.ConsistentReads.CONSISTENT)
     *     .build();
     *
     * DynamoDBExecutor executor = new DynamoDBExecutor(dynamoClient, config);
     * }</pre>
     *
     * @param dynamoDB the Amazon DynamoDB client to use for database operations. Must not be null.
     * @param config the DynamoDB mapper configuration for object mapping behavior, or null to use defaults
     * @throws IllegalArgumentException if dynamoDB is null
     * @see DynamoDBMapperConfig
     * @see #DynamoDBExecutor(AmazonDynamoDBClient)
     */
    public DynamoDBExecutor(final AmazonDynamoDBClient dynamoDB, final DynamoDBMapperConfig config) throws IllegalArgumentException {
        this(dynamoDB, config, DefaultAsyncExecutorHolder.INSTANCE);
    }

    /**
     * Constructs a new DynamoDBExecutor with full customization of client, configuration, and async execution.
     *
     * <p>This constructor provides complete control over all aspects of the executor including the underlying
     * DynamoDB client, object mapping configuration, and the async executor used for asynchronous operations.
     * The async executor should be properly configured for your application's concurrency requirements.</p>
     *
     * <p><b>Custom Async Executor Benefits:</b></p>
     * <ul>
     * <li>Control over thread pool size and behavior</li>
     * <li>Custom task scheduling and queuing strategies</li>
     * <li>Integration with existing executor services</li>
     * <li>Resource sharing across application components</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncExecutor customAsyncExecutor = new AsyncExecutor(
     *     16,                     // core threads: at most 16 tasks run at once
     *     32,                     // max threads: never reached, the task queue is unbounded
     *     300L, TimeUnit.SECONDS  // keep alive time (applies only above the core size)
     * );
     *
     * DynamoDBMapperConfig config = DynamoDBMapperConfig.builder()
     *     .withSaveBehavior(DynamoDBMapperConfig.SaveBehavior.UPDATE)
     *     .build();
     *
     * DynamoDBExecutor executor = new DynamoDBExecutor(dynamoClient, config, customAsyncExecutor);
     * }</pre>
     *
     * @param dynamoDBClient the Amazon DynamoDB client to use for database operations. Must not be null.
     * @param config the DynamoDB mapper configuration for object mapping behavior, or null to use defaults
     * @param asyncExecutor the async executor for handling asynchronous operations. Must not be null.
     * @throws IllegalArgumentException if dynamoDBClient or asyncExecutor is null
     * @see AsyncExecutor
     * @see DynamoDBMapperConfig
     */
    public DynamoDBExecutor(final AmazonDynamoDBClient dynamoDBClient, final DynamoDBMapperConfig config, final AsyncExecutor asyncExecutor)
            throws IllegalArgumentException {
        if (dynamoDBClient == null) {
            throw new IllegalArgumentException("dynamoDBClient cannot be null");
        }
        if (asyncExecutor == null) {
            throw new IllegalArgumentException("asyncExecutor cannot be null");
        }
        this.dynamoDBClient = dynamoDBClient;
        asyncDBExecutor = new AsyncDynamoDBExecutor(this, asyncExecutor);
        mapper = config == null ? new DynamoDBMapper(dynamoDBClient) : new DynamoDBMapper(dynamoDBClient, config);
    }

    /**
     * Returns the underlying Amazon DynamoDB client used by this executor.
     *
     * <p>This provides direct access to the DynamoDB client for operations not covered by this executor
     * or for advanced configuration. Use with caution as direct client usage bypasses this executor's
     * object mapping and convenience features.</p>
     *
     * <p><b>Direct Client Usage:</b></p>
     * <ul>
     * <li>Advanced table management operations (create, delete, describe tables)</li>
     * <li>Index management and global secondary index operations</li>
     * <li>Low-level conditional, batch, and transactional requests</li>
     * <li>Custom request configurations not supported by executor</li>
     * <li>AWS SDK v1 specific features and optimizations</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AmazonDynamoDBClient client = executor.dynamoDBClient();
     *
     * // Direct table operations
     * ListTablesResult tables = client.listTables();
     *
     * // Advanced configuration
     * client.setTimeOffset(1000);
     * }</pre>
     *
     * @return the AmazonDynamoDBClient instance used by this executor, never null
     * @see AmazonDynamoDBClient
     */
    public AmazonDynamoDBClient dynamoDBClient() {
        return dynamoDBClient;
    }

    /**
     * Returns the default DynamoDB mapper configured for this executor.
     *
     * <p>The mapper handles automatic conversion between Java objects and DynamoDB AttributeValues,
     * including support for annotations like @DynamoDBTable, @DynamoDBHashKey, @DynamoDBAttribute, etc.
     * Note that this is the AWS SDK {@link DynamoDBMapper}; it is exposed only as a convenience and is
     * <em>not</em> the mechanism behind this executor's own entity-based operations (the {@link Mapper}
     * inner class and {@code toItem}/{@code toEntity} helpers), which operate directly on the underlying
     * {@link AmazonDynamoDBClient}.</p>
     *
     * <p><b>Mapper Capabilities:</b></p>
     * <ul>
     * <li>Object-to-item mapping using annotations</li>
     * <li>Automatic type conversion for primitives, collections, and custom types</li>
     * <li>Annotated nested/document type mapping</li>
     * <li>Paginated query/scan result lists and batch load/write helpers</li>
     * <li>Optimistic locking with version fields</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * DynamoDBMapper mapper = executor.dynamoDBMapper();
     *
     * // Direct mapper operations
     * User user = mapper.load(User.class, "userId123");
     * mapper.save(user);
     *
     * // Batch operations take annotated key objects and group results by table name
     * User key = new User();
     * key.setUserId("userId123");
     * Map<String, List<Object>> usersByTable = mapper.batchLoad(List.of(key));
     * }</pre>
     *
     * @return the DynamoDBMapper instance configured with this executor's settings, never null
     * @see DynamoDBMapper
     * @see #dynamoDBMapper(DynamoDBMapperConfig)
     */
    public DynamoDBMapper dynamoDBMapper() {
        return mapper;
    }

    /**
     * Creates a new DynamoDB mapper with the specified configuration.
     *
     * <p>This allows creating mappers with different configurations than the default one used by this executor.
     * Useful for operations requiring different naming policies, table name overrides, or other mapper-specific settings.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * DynamoDBMapperConfig config = DynamoDBMapperConfig.builder()
     *     .withSaveBehavior(DynamoDBMapperConfig.SaveBehavior.CLOBBER)
     *     .build();
     * DynamoDBMapper customMapper = executor.dynamoDBMapper(config);
     * }</pre>
     *
     * @param config the DynamoDB mapper configuration to use; may be {@code null}, in which case the
     *               SDK's default configuration is used
     * @return a new DynamoDBMapper instance configured with the specified settings, never null
     */
    public DynamoDBMapper dynamoDBMapper(final DynamoDBMapperConfig config) {
        return new DynamoDBMapper(dynamoDBClient, config);
    }

    private final Map<Class<?>, Mapper<?>> mapperPool = new ConcurrentHashMap<>();

    /**
     * Creates a type-safe mapper for the specified entity class with automatic table name detection.
     *
     * <p>This method creates a cached mapper that provides type-safe operations for a specific entity class.
     * The table name is automatically derived from @Table annotations on the class. The mapper uses
     * CAMEL_CASE naming policy by default for attribute name conversion.</p>
     *
     * <p>Entity classes must be annotated with @Table, @javax.persistence.Table, or @jakarta.persistence.Table
     * to specify the DynamoDB table name. One ID property represents a simple partition key; two ID
     * properties represent a composite partition-and-sort key. Mapping fails if no ID or more than
     * two IDs are declared. The ID properties are those annotated with {@code @Id} or {@code @ReadOnlyId} (or a JPA
     * {@code @Id}); when no property is annotated, a property named {@code id} of type {@code int}/{@code Integer},
     * {@code long}/{@code Long}, {@code String}, {@code java.sql.Timestamp} or {@code UUID} is the ID by convention.</p>
     *
     * <p>Items are read back into the class as by {@link #toEntity(Map, Class)} (see "Target construction" there): through a
     * no-args constructor (which may be private) and setters or public non-final fields; or, for a class abacus-common treats
     * as immutable (one with no setter and no public non-final field, even if it has a no-args constructor, or one without a
     * no-args constructor), through a builder, a record's canonical constructor, or a constructor taking all its properties
     * (or, failing that, if it has computed getter-only properties, its field-backed properties) in declaration order. A
     * concrete class that can be built none of these ways (for example a class with getters only and a no-args constructor) is
     * still written, updated and deleted through its mapper, but every read method of the mapper refuses it with
     * {@link IllegalArgumentException}, since no item could be read into it.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * @Table(name = "Users")
     * public class User {
     *     @Id private String userId;
     *     private String name;
     *     // getters/setters
     * }
     *
     * Mapper<User> userMapper = executor.mapper(User.class);
     * User user = userMapper.getItem(asKey("userId", "123"));
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetEntityClass the entity class to create mapper for. Must be annotated with @Table. Must not be null.
     * @return a cached Mapper instance for the specified entity class, never null
     * @throws IllegalArgumentException if {@code targetEntityClass} is null, is a {@link Map} type, is not a bean, lacks
     *         {@code @Table}, has fewer than one or more than two ID properties, or has duplicate or empty attribute names
     */
    public <T> Mapper<T> mapper(final Class<T> targetEntityClass) throws IllegalArgumentException {
        N.checkArgNotNull(targetEntityClass, cs.targetEntityClass);

        // Every value is built from its own Class key, so only this lookup needs a cast.
        @SuppressWarnings("unchecked")
        final Mapper<T> result = (Mapper<T>) mapperPool.computeIfAbsent(targetEntityClass,
                cls -> mapper(cls, entityTable(cls, "DynamoDBExecutor"), NamingPolicy.CAMEL_CASE));

        return result;
    }

    /**
     * Creates a type-safe mapper for the specified entity class with explicit table name and naming policy.
     *
     * <p>This method creates a mapper with full customization of table name and attribute naming policy.
     * Unlike the single-parameter version, this doesn't require @Table annotations and allows complete
     * control over table mapping. Each call creates a new mapper instance (not cached).</p>
     *
     * <p>The naming policy controls how Java property names are converted to DynamoDB attribute names:</p>
     * <ul>
     * <li>CAMEL_CASE - "userName" → "userName"</li>
     * <li>UPPER_CAMEL_CASE - "userName" → "UserName"</li>
     * <li>SNAKE_CASE - "userName" → "user_name"</li>
     * <li>SCREAMING_SNAKE_CASE - "userName" → "USER_NAME"</li>
     * <li>KEBAB_CASE - "userName" → "user-name"</li>
     * <li>NO_CHANGE - keeps each property name unchanged</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Mapper<Product> productMapper = executor.mapper(
     *     Product.class,
     *     "dev_products",
     *     NamingPolicy.SNAKE_CASE
     * );
     * productMapper.putItem(new Product("PROD-123", "Widget"));
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetEntityClass the entity class to create mapper for. Must be a valid bean class with
     *                          one or two ID properties (as described on {@link #mapper(Class)}). Must not be null.
     * @param tableName the DynamoDB table name to use for operations. Must not be null or empty.
     * @param namingPolicy the naming policy for converting property names to attribute names; if {@code null},
     *                     {@link NamingPolicy#CAMEL_CASE} is used.
     * @return a new Mapper instance configured with the specified parameters, never null
     * @throws IllegalArgumentException if {@code tableName} is null or empty, or if {@code targetEntityClass} is null,
     *         is a {@link Map} type, is not a bean, has fewer than one or more than two ID properties, or has duplicate
     *         or empty attribute names
     */
    public <T> Mapper<T> mapper(final Class<T> targetEntityClass, final String tableName, final NamingPolicy namingPolicy) throws IllegalArgumentException {
        return new Mapper<>(targetEntityClass, this, tableName, namingPolicy);
    }

    /**
     * Returns an asynchronous version of this DynamoDB executor for non-blocking operations.
     *
     * <p>The returned AsyncDynamoDBExecutor provides the direct DynamoDB operations of this synchronous executor
     * but returns {@link com.landawn.abacus.util.ContinuableFuture} instances for them, allowing for asynchronous
     * programming patterns. It exposes no entity {@link Mapper} operations; those are available only from the mappers
     * of this executor ({@link #mapper(Class)}, {@link #mapper(Class, String, NamingPolicy)}). All async operations share
     * the same underlying DynamoDB client and configuration.</p>
     *
     * <p>The async executor uses the {@link AsyncExecutor} supplied during construction. When the default
     * is used, it is a shared thread pool of {@code max(64, CPU_CORES * 8)} threads (its larger maximum size never takes
     * effect, because {@link AsyncExecutor} queues further tasks in an unbounded queue), shared by all executors of this class
     * constructed without an explicit {@link AsyncExecutor}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ContinuableFuture<User> future = executor.async().getItem(tableName, key, User.class);
     * future.thenRunAsync(user -> {
     *     // Process user asynchronously
     *     System.out.println(user == null ? "(not found)" : user.getName());
     * });
     * }</pre>
     *
     * @return an AsyncDynamoDBExecutor instance sharing this executor's configuration, never null
     */
    public AsyncDynamoDBExecutor async() {
        return asyncDBExecutor;
    }

    /**
     * Creates a single-attribute key map for DynamoDB operations.
     *
     * <p>This convenience method creates a key map with a single partition key, commonly used
     * for simple primary keys. The value is automatically converted to an AttributeValue.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> key = asKey("userId", "user123");
     * // Results in a map of one entry: "userId" -> AttributeValue with S = "user123"
     * }</pre>
     *
     * @param keyName the non-null, non-empty name of the key attribute (usually the partition key)
     * @param value the non-null, non-empty scalar key value; DynamoDB keys support String, Number,
     *              and binary values only (binary as a {@link ByteBuffer}: an array, a {@code byte[]} included, is rejected).
     *              A supplied {@link AttributeValue}, including one inside an {@code Optional}, {@code Nullable} or {@code Holder},
     *              is used directly and must set exactly one of {@code S}, {@code N} or {@code B} and no other member.
     * @return a Map containing the single key-value pair as AttributeValue, never null
     * @throws IllegalArgumentException if {@code keyName} is null or empty or the value is not a valid DynamoDB key value
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     * @see #asKey(String, Object, String, Object)
     */
    public static Map<String, AttributeValue> asKey(final String keyName, final Object value) throws IllegalArgumentException, RuntimeException {
        final AttributeValue keyValue = toKeyAttributeValue(keyName, value);
        final Map<String, AttributeValue> key = N.newLinkedHashMap(1);
        key.put(keyName, keyValue);
        return key;
    }

    /**
     * Creates a composite key map with partition key and sort key for DynamoDB operations.
     *
     * <p>This convenience method creates a key map with both partition key and sort key,
     * commonly used for composite primary keys in DynamoDB tables. Both values are
     * automatically converted to AttributeValues.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> key = asKey("userId", "user123", "timestamp", 1640995200L);
     * // Results in two entries: "userId" -> AttributeValue with S = "user123",
     * //                         "timestamp" -> AttributeValue with N = "1640995200"
     * }</pre>
     *
     * @param keyName the non-null, non-empty name of the partition key attribute
     * @param value the non-null, non-empty scalar partition-key value
     * @param keyName2 the non-null, non-empty name of the sort key attribute
     * @param value2 the non-null, non-empty scalar sort-key value
     * @return a Map containing both key-value pairs as AttributeValues, never null
     * @throws IllegalArgumentException if a key name is null or empty, the names are equal, or a value is not a valid DynamoDB key value
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     * @see #asKey(String, Object)
     */
    public static Map<String, AttributeValue> asKey(final String keyName, final Object value, final String keyName2, final Object value2)
            throws IllegalArgumentException, RuntimeException {
        final AttributeValue keyValue = toKeyAttributeValue(keyName, value);
        N.checkArgNotEmpty(keyName2, cs.keyName2);
        N.checkArgument(!keyName.equals(keyName2), "Partition-key and sort-key names must be different: %s", keyName);
        final AttributeValue keyValue2 = toKeyAttributeValue(keyName2, value2);

        final Map<String, AttributeValue> key = N.newLinkedHashMap(2);
        key.put(keyName, keyValue);
        key.put(keyName2, keyValue2);
        return key;
    }

    /**
     * Unsupported legacy overload retained for source compatibility.
     *
     * <p>A DynamoDB primary key contains exactly one partition-key attribute and, optionally,
     * one sort-key attribute. Consequently a three-attribute map can never be a valid primary
     * key. Use {@link #asItem(String, Object, String, Object, String, Object)} for an arbitrary
     * three-attribute item or condition-value map.</p>
     *
     * @param keyName ignored
     * @param value ignored
     * @param keyName2 ignored
     * @param value2 ignored
     * @param keyName3 ignored
     * @param value3 ignored
     * @return never returns normally
     * @throws IllegalArgumentException always, because DynamoDB keys contain at most two attributes
     * @deprecated DynamoDB does not support three-attribute primary keys; use {@code asItem(...)}
     */
    @SuppressWarnings("unused")
    @Deprecated
    public static Map<String, AttributeValue> asKey(final String keyName, final Object value, final String keyName2, final Object value2, final String keyName3,
            final Object value3) throws IllegalArgumentException {
        throw new IllegalArgumentException("A DynamoDB primary key must contain one or two attributes, not three");
    }

    /**
     * Creates a one- or two-attribute key map from name-value pairs.
     *
     * <p>The array must contain one or two name-value pairs. DynamoDB primary keys contain
     * one partition key and, optionally, one sort key; use {@link #asItem(Object...)} for
     * maps containing any other number of attributes.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // With two or four separate arguments the fixed-arity asKey overloads are called; this overload takes the array.
     * Object[] pairs = { "userId", "user123", "timestamp", System.currentTimeMillis() };
     * Map<String, AttributeValue> key = asKey(pairs);
     * }</pre>
     *
     * @param nameValuePairs one or two name-value pairs; the even-indexed elements must be Strings
     * @return a Map containing one or two valid key attributes, never null
     * @throws IllegalArgumentException if {@code nameValuePairs} is null, does not contain one or two pairs, contains duplicate/empty names,
     *         or contains an invalid key value
     * @throws ClassCastException if an even-indexed argument is not a String
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     */
    public static Map<String, AttributeValue> asKey(final Object... nameValuePairs) throws IllegalArgumentException, ClassCastException, RuntimeException {
        N.checkArgNotNull(nameValuePairs, cs.nameValuePairs);

        if (nameValuePairs.length == 2) {
            return asKey((String) nameValuePairs[0], nameValuePairs[1]);
        } else if (nameValuePairs.length == 4) {
            return asKey((String) nameValuePairs[0], nameValuePairs[1], (String) nameValuePairs[2], nameValuePairs[3]);
        }

        throw new IllegalArgumentException("A DynamoDB primary key requires one or two name-value pairs; received " + nameValuePairs.length + " arguments");
    }

    /**
     * Creates a single-attribute item map for DynamoDB operations.
     *
     * <p>This convenience method creates an item map with a single attribute, useful for
     * simple PutItem operations or when building items incrementally. The value is
     * automatically converted to an appropriate AttributeValue based on its type.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> item = asItem("email", "user@example.com");
     * // Results in a single entry: "email" -> AttributeValue with S = "user@example.com"
     *
     * // Can be extended with putAll
     * item.putAll(asItem("age", 25));
     * }</pre>
     *
     * @param attrName the name of the attribute. Must not be {@code null} or empty.
     * @param value the value for the attribute, automatically converted to AttributeValue
     * @return a mutable, insertion-ordered {@link java.util.LinkedHashMap} containing the
     *         single attribute-value pair, never {@code null}
     * @throws IllegalArgumentException if {@code attrName} is null or empty, or if a value being converted is {@code Float.NaN},
     *         {@code Double.NaN}, or a floating-point infinity
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     * @see #asItem(String, Object, String, Object)
     * @see #toAttributeValue(Object)
     */
    public static Map<String, AttributeValue> asItem(final String attrName, final Object value) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotEmpty(attrName, cs.attrName);

        final Map<String, AttributeValue> item = N.newLinkedHashMap(1);
        item.put(attrName, toAttributeValue(value));
        return item;
    }

    /**
     * Creates a two-attribute item map for DynamoDB operations.
     *
     * <p>This convenience method creates an item map with two attributes, commonly used
     * for items with both required attributes like partition key and sort key.
     * Values are automatically converted to appropriate AttributeValues.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> item = asItem(
     *     "userId", "user123",
     *     "email", "user@example.com"
     * );
     * // Results in two entries:
     * //   "userId" -> AttributeValue with S = "user123"
     * //   "email"  -> AttributeValue with S = "user@example.com"
     * }</pre>
     *
     * @param attrName the name of the first attribute. Must not be {@code null} or empty.
     * @param value the value for the first attribute
     * @param attrName2 the name of the second attribute. Must not be {@code null} or empty.
     * @param value2 the value for the second attribute
     * @return a Map containing both attribute-value pairs, never {@code null}
     * @throws IllegalArgumentException if {@code attrName} or {@code attrName2} is null or empty, or if a value being converted is
     *         {@code Float.NaN}, {@code Double.NaN}, or a floating-point infinity
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     * @see #asItem(String, Object, String, Object, String, Object)
     */
    public static Map<String, AttributeValue> asItem(final String attrName, final Object value, final String attrName2, final Object value2)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotEmpty(attrName, cs.attrName);
        N.checkArgNotEmpty(attrName2, cs.attrName2);

        final Map<String, AttributeValue> item = N.newLinkedHashMap(2);
        item.put(attrName, toAttributeValue(value));
        item.put(attrName2, toAttributeValue(value2));
        return item;
    }

    /**
     * Creates a three-attribute item map for DynamoDB operations.
     *
     * <p>This convenience method creates an item map with three attributes, useful for
     * items with multiple required fields. Values are automatically converted to
     * appropriate AttributeValues based on their types.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> item = asItem(
     *     "userId", "user123",
     *     "timestamp", System.currentTimeMillis(),
     *     "status", "ACTIVE"
     * );
     * // Results in three entries:
     * //   "userId"    -> AttributeValue with S = "user123"
     * //   "timestamp" -> AttributeValue with N = the current epoch-millisecond value
     * //   "status"    -> AttributeValue with S = "ACTIVE"
     * }</pre>
     *
     * @param attrName the name of the first attribute. Must not be {@code null} or empty.
     * @param value the value for the first attribute
     * @param attrName2 the name of the second attribute. Must not be {@code null} or empty.
     * @param value2 the value for the second attribute
     * @param attrName3 the name of the third attribute. Must not be {@code null} or empty.
     * @param value3 the value for the third attribute
     * @return a Map containing all three attribute-value pairs, never {@code null}
     * @throws IllegalArgumentException if {@code attrName}, {@code attrName2}, or {@code attrName3} is null or empty, or if a value being
     *         converted is {@code Float.NaN}, {@code Double.NaN}, or a floating-point infinity
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     * @see #asItem(Object...)
     */
    public static Map<String, AttributeValue> asItem(final String attrName, final Object value, final String attrName2, final Object value2,
            final String attrName3, final Object value3) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotEmpty(attrName, cs.attrName);
        N.checkArgNotEmpty(attrName2, cs.attrName2);
        N.checkArgNotEmpty(attrName3, cs.attrName3);

        final Map<String, AttributeValue> item = N.newLinkedHashMap(3);
        item.put(attrName, toAttributeValue(value));
        item.put(attrName2, toAttributeValue(value2));
        item.put(attrName3, toAttributeValue(value3));
        return item;
    }

    /**
     * Creates an item map from variable arguments in name-value pairs.
     *
     * <p>Supply alternating attribute names and values. Values are converted by {@link #toAttributeValue(Object)}.</p>
     * <p>When a name occurs more than once, its last value wins.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> item = asItem(
     *     "userId", "user123",
     *     "age", 30,
     *     "premium", true,
     *     "balance", new BigDecimal("99.99")
     * );
     * // Results in four entries:
     * //   "userId"  -> AttributeValue with S    = "user123"
     * //   "age"     -> AttributeValue with N    = "30"
     * //   "premium" -> AttributeValue with BOOL = true
     * //   "balance" -> AttributeValue with N    = "99.99"
     * }</pre>
     *
     * @param nameValuePairs variable arguments in name-value pairs. Must have even number of arguments.
     *          Even-indexed arguments (0, 2, 4, ...) must be non-empty Strings (attribute names).
     * @return a LinkedHashMap containing all attribute-value pairs, never {@code null}
     * @throws IllegalArgumentException if {@code nameValuePairs} is {@code null}, the argument count is not even, an attribute name is
     *         {@code null} or empty, or a value being converted is {@code Float.NaN}, {@code Double.NaN}, or a floating-point infinity
     * @throws ClassCastException if an even-indexed argument is not a String
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     */
    public static Map<String, AttributeValue> asItem(final Object... nameValuePairs) throws IllegalArgumentException, ClassCastException, RuntimeException {
        N.checkArgNotNull(nameValuePairs, cs.nameValuePairs);

        if ((nameValuePairs.length % 2) != 0) {
            throw new IllegalArgumentException("Parameters must be name-value pairs (an even number of arguments)");
        }

        final Map<String, AttributeValue> item = N.newLinkedHashMap(nameValuePairs.length / 2);

        for (int i = 0; i < nameValuePairs.length; i += 2) {
            final String attrName = (String) nameValuePairs[i];
            N.checkArgNotEmpty(attrName, cs.attrName);
            item.put(attrName, toAttributeValue(nameValuePairs[i + 1]));
        }

        return item;
    }

    /**
     * Creates a single-attribute update map for DynamoDB UpdateItem operations.
     *
     * <p>This convenience method creates an update map with a single attribute using
     * the default PUT action. The value is automatically converted to an AttributeValue
     * and wrapped in an AttributeValueUpdate.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValueUpdate> updates = asUpdateItem("lastModified", Instant.now());
     * // Results in a single entry: "lastModified" -> AttributeValueUpdate with PUT action
     *
     * Map<String, AttributeValue> key = asKey("userId", "user123");
     * UpdateItemResult result = executor.updateItem("Users", key, updates);
     * }</pre>
     *
     * @param attrName the name of the attribute to update. Must not be {@code null} or empty.
     * @param value the new value for the attribute, automatically converted
     * @return a Map containing the single attribute update, never {@code null}
     * @throws IllegalArgumentException if {@code attrName} is null or empty, or if a value being converted is {@code Float.NaN},
     *         {@code Double.NaN}, or a floating-point infinity
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     * @see #asUpdateItem(String, Object, String, Object)
     * @see #toAttributeValueUpdate(Object)
     */
    public static Map<String, AttributeValueUpdate> asUpdateItem(final String attrName, final Object value) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotEmpty(attrName, cs.attrName);

        final Map<String, AttributeValueUpdate> item = N.newLinkedHashMap(1);
        item.put(attrName, toAttributeValueUpdate(value));
        return item;
    }

    /**
     * Creates a two-attribute update map for DynamoDB UpdateItem operations.
     *
     * <p>This convenience method creates an update map with two attributes, both using
     * the default PUT action. Values are automatically converted to AttributeValues
     * and wrapped in AttributeValueUpdate objects.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValueUpdate> updates = asUpdateItem(
     *     "email", "newemail@example.com",
     *     "lastModified", System.currentTimeMillis()
     * );
     * // Results in two entries:
     * //   "email"        -> AttributeValueUpdate with PUT action
     * //   "lastModified" -> AttributeValueUpdate with PUT action
     *
     * Map<String, AttributeValue> key = asKey("userId", "user123");
     * UpdateItemResult result = executor.updateItem("Users", key, updates);
     * }</pre>
     *
     * @param attrName the name of the first attribute to update. Must not be {@code null} or empty.
     * @param value the new value for the first attribute
     * @param attrName2 the name of the second attribute to update. Must not be {@code null} or empty.
     * @param value2 the new value for the second attribute
     * @return a Map containing both attribute updates, never {@code null}
     * @throws IllegalArgumentException if {@code attrName} or {@code attrName2} is null or empty, or if a value being converted is
     *         {@code Float.NaN}, {@code Double.NaN}, or a floating-point infinity
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     * @see #asUpdateItem(String, Object, String, Object, String, Object)
     */
    public static Map<String, AttributeValueUpdate> asUpdateItem(final String attrName, final Object value, final String attrName2, final Object value2)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotEmpty(attrName, cs.attrName);
        N.checkArgNotEmpty(attrName2, cs.attrName2);

        final Map<String, AttributeValueUpdate> item = N.newLinkedHashMap(2);
        item.put(attrName, toAttributeValueUpdate(value));
        item.put(attrName2, toAttributeValueUpdate(value2));
        return item;
    }

    /**
     * Creates a three-attribute update map for DynamoDB UpdateItem operations.
     *
     * <p>This convenience method creates an update map with three attributes, all using
     * the default PUT action. Values are automatically converted to AttributeValues
     * and wrapped in AttributeValueUpdate objects.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValueUpdate> updates = asUpdateItem(
     *     "status", "VERIFIED",
     *     "verifiedAt", Instant.now().toEpochMilli(),
     *     "verifiedBy", "admin123"
     * );
     * // Each entry maps the attribute name to an AttributeValueUpdate with PUT action.
     *
     * Map<String, AttributeValue> key = asKey("userId", "user123");
     * UpdateItemResult result = executor.updateItem("Users", key, updates);
     * }</pre>
     *
     * @param attrName the name of the first attribute to update. Must not be {@code null} or empty.
     * @param value the new value for the first attribute
     * @param attrName2 the name of the second attribute to update. Must not be {@code null} or empty.
     * @param value2 the new value for the second attribute
     * @param attrName3 the name of the third attribute to update. Must not be {@code null} or empty.
     * @param value3 the new value for the third attribute
     * @return a Map containing all three attribute updates, never {@code null}
     * @throws IllegalArgumentException if {@code attrName}, {@code attrName2}, or {@code attrName3} is null or empty, or if a value being
     *         converted is {@code Float.NaN}, {@code Double.NaN}, or a floating-point infinity
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     * @see #asUpdateItem(Object...)
     */
    public static Map<String, AttributeValueUpdate> asUpdateItem(final String attrName, final Object value, final String attrName2, final Object value2,
            final String attrName3, final Object value3) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotEmpty(attrName, cs.attrName);
        N.checkArgNotEmpty(attrName2, cs.attrName2);
        N.checkArgNotEmpty(attrName3, cs.attrName3);

        final Map<String, AttributeValueUpdate> item = N.newLinkedHashMap(3);
        item.put(attrName, toAttributeValueUpdate(value));
        item.put(attrName2, toAttributeValueUpdate(value2));
        item.put(attrName3, toAttributeValueUpdate(value3));
        return item;
    }

    /**
     * Creates an update item map from variable arguments in name-value pairs.
     *
     * <p>Supply alternating attribute names and values. All updates use the {@code PUT} action.</p>
     * <p>When a name occurs more than once, its last value wins.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValueUpdate> updates = asUpdateItem(
     *     "status", "ACTIVE",
     *     "lastLogin", Instant.now().toString(),
     *     "loginCount", 42,
     *     "updatedBy", "admin"   // four pairs: up to three pairs call the fixed-arity overloads
     * );
     * }</pre>
     *
     * @param nameValuePairs variable arguments in name-value pairs. Must have an even number of arguments and the
     *          even-indexed elements (the attribute names) must be non-empty Strings.
     * @return a LinkedHashMap containing all attribute updates with PUT action, never null
     * @throws IllegalArgumentException if {@code nameValuePairs} is {@code null}, the argument count is not even, an attribute name is
     *         {@code null} or empty, or a value being converted is {@code Float.NaN}, {@code Double.NaN}, or a floating-point infinity
     * @throws ClassCastException if an even-indexed argument is not a String
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     */
    public static Map<String, AttributeValueUpdate> asUpdateItem(final Object... nameValuePairs)
            throws IllegalArgumentException, ClassCastException, RuntimeException {
        N.checkArgNotNull(nameValuePairs, cs.nameValuePairs);

        if ((nameValuePairs.length % 2) != 0) {
            throw new IllegalArgumentException("Parameters must be name-value pairs (an even number of arguments)");
        }

        final Map<String, AttributeValueUpdate> item = N.newLinkedHashMap(nameValuePairs.length / 2);

        for (int i = 0; i < nameValuePairs.length; i += 2) {
            final String attrName = (String) nameValuePairs[i];
            N.checkArgNotEmpty(attrName, cs.attrName);
            item.put(attrName, toAttributeValueUpdate(nameValuePairs[i + 1]));
        }

        return item;
    }

    /**
     * Converts a Java object to a DynamoDB v1 {@link AttributeValue} with automatic scalar-type
     * detection.
     *
     * <p>The resulting AttributeValue has exactly one slot populated, chosen from the object's
     * runtime type:</p>
     *
     * <ul>
     * <li><b>{@code null}</b> &rarr; {@code NULL = true}</li>
     * <li><b>{@link AttributeValue}</b>, including one held by {@code Optional}, {@code Nullable} or {@link Holder},
     *     is returned as-is.</li>
     * <li><b>Number types</b> (Integer, Long, Double, BigDecimal, {@code AtomicInteger}, {@code AtomicLong}, etc.) &rarr; {@code N}
     *     (DynamoDB's number type — stored as the value's stringified form). A finite number whose text is not a decimal number, such
     *     as an abacus {@code Fraction} ({@code "3/4"}), &rarr; {@code S} holding that text, from which a {@code Fraction}
     *     or {@code Number} property, element or value reads back as that {@code Fraction}. This also works for a
     *     {@code Number} in JSON text, including {@code List<Number>}, {@code Map<String, Number>} and nested beans.
     *     A custom {@link Number} whose rendered text is {@code null} is written as {@code NULL = true}.
     *     A number held by an {@code Optional}, {@code Nullable}, or {@link Holder} is written as {@code S} text.</li>
     * <li><b>Boolean</b> &rarr; {@code BOOL}</li>
     * <li><b>{@link ByteBuffer}</b>, or a ByteBuffer held by present {@code Optional}, {@code Nullable}, or
     *     {@link Holder} wrappers at any nesting depth &rarr; {@code B} (binary; the buffer is stored as-is, not copied)</li>
     * <li><b>Everything else</b> &rarr; {@code S} (string), produced by the registered
     *     {@link Type} for the object's class (so e.g. {@code java.util.Date},
     *     {@code java.time.LocalDateTime}, and {@code UUID} are written as their canonical strings).
     *     A {@code java.util.Date} is written in whole seconds (for example {@code "2023-11-14T22:13:20Z"}), so its
     *     milliseconds are lost; {@code java.sql.Timestamp}, {@code Calendar}, {@code Instant} and the other
     *     {@code java.time} types keep them.
     *     A value that the Type renders as {@code null} text, such as an empty {@code Optional},
     *     {@code Nullable}, or {@link Holder}, is written as {@code NULL = true}.</li>
     * </ul>
     *
     * <p><b>Scope:</b> this helper produces only scalar AttributeValues (unless a ready-made {@link AttributeValue}
     * is passed directly or through a wrapper, in which case it is returned as-is). It does not build {@code SS},
     * {@code NS}, {@code BS}, {@code L}, or {@code M} (set / list / map) AttributeValues — instead
     * collections and maps are serialised to their string form via {@code S}. If you need typed
     * list/map AttributeValues, build them manually using {@code new AttributeValue().withL(...)} or
     * {@code .withM(...)}. A list or array of {@link AttributeValue} objects is stored as a JSON array of
     * tagged attributes. Binary attributes in this array use the buffer's remaining bytes without advancing it.
     * In ordinary bean or collection JSON a nested {@link ByteBuffer} is rendered from the bytes before its
     * position: a read-mode buffer (position {@code 0}) becomes an empty string, so its bytes are lost, while a
     * write-mode buffer contributes the Base64 text of its content; build a {@code BS}/{@code L} value instead. A
     * {@code byte[]} is likewise not binary here: it is written as {@code S} text such as {@code "[1, 2, 3]"}.
     * Nested beans and collections (or a bean/collection passed directly to this helper) are serialized as JSON text;
     * a numeric format annotation ({@code @JsonXmlField(numberFormat = ...)}) on a wrapper-typed property
     * ({@code Optional}, {@code Nullable}, or {@link Holder}) is not supported in that form and fails while writing.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AttributeValue stringAttr = toAttributeValue("Hello World");   // S: "Hello World"
     * AttributeValue numberAttr = toAttributeValue(42);              // N: "42"
     * AttributeValue boolAttr   = toAttributeValue(true);            // BOOL: true
     * AttributeValue nullAttr   = toAttributeValue(null);            // NULL: true
     * }</pre>
     *
     * @param value the Java object to convert; may be {@code null}
     * @return a new {@link AttributeValue} representing {@code value} (or {@code value} itself if it is already an {@link AttributeValue}); never {@code null}
     * @throws IllegalArgumentException if {@code value} is a non-finite floating-point number or contains a cyclic wrapper chain
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     */
    public static AttributeValue toAttributeValue(final Object value) throws IllegalArgumentException, RuntimeException {
        if (value instanceof final AttributeValue av) {
            return av;
        }

        final AttributeValue attrVal = new AttributeValue();

        if (value == null) {
            attrVal.withNULL(Boolean.TRUE);
        } else {
            // Only the value that supplied this class token is passed to Type.stringOf.
            @SuppressWarnings("unchecked")
            final Type<Object> type = N.typeOf((Class<Object>) value.getClass());

            if (type.isNumber() || value instanceof Number) {
                final String text = type.stringOf(value);

                if (text == null) {
                    // Guard against custom Number implementations whose text form is null so we never emit an untyped AttributeValue.
                    attrVal.withNULL(Boolean.TRUE);
                } else {
                    // Check the rendered text, not only Double/Float: MutableDouble, MutableFloat, DoubleAdder, etc. also render
                    // NaN/Infinity, which DynamoDB rejects as an N value only after the request is sent.
                    N.checkArgument(!isNonFiniteNumberText(text), "DynamoDB numbers must be finite: %s", value);

                    if (isDecimalNumberText(text)) {
                        attrVal.setN(text);
                    } else {
                        // A number type whose text is not a decimal literal (abacus Fraction renders "3/4") would be an N value that
                        // DynamoDB rejects. Keep the text as S: lossless, and it reads back through the type's own valueOf.
                        attrVal.setS(text);
                    }
                }
            } else if (type.isBoolean()) {
                attrVal.setBOOL((Boolean) value);
            } else if (type.isByteBuffer()) {
                attrVal.setB((ByteBuffer) value);
            } else {
                // A read-modify-write of Optional<AttributeValue> must preserve the stored kind.
                final Object unwrapped = ValueWrappers.unwrap(value);
                if (unwrapped instanceof final AttributeValue attribute) {
                    return attribute;
                }
                if (unwrapped instanceof final AttributeValue[] array) {
                    return attrVal.withS(N.toJson(storedSequence(Arrays.asList(array), null)));
                } else if (unwrapped instanceof final List<?> list && isAttributeSequence(list)) {
                    return attrVal.withS(N.toJson(storedSequence(list, null)));
                }
                // A wrapped byte[] stays text, like a bare byte[].
                final ByteBuffer wrappedBuffer = unwrapped instanceof final ByteBuffer buffer ? buffer : null;
                final String text = wrappedBuffer == null ? type.stringOf(value) : null;

                if (wrappedBuffer != null) {
                    // The wrapper's text form encodes only the bytes before the buffer's position, so a readable buffer
                    // was stored as empty text. Store the buffer as binary, as for a bare ByteBuffer.
                    attrVal.setB(wrappedBuffer);
                } else if (text == null) {
                    // An empty Optional/Nullable/Holder has no text form; S(null) would leave no attribute type set.
                    attrVal.withNULL(Boolean.TRUE);
                } else {
                    attrVal.setS(text);
                }
            }
        }

        return attrVal;
    }

    private static boolean isAttributeSequence(final List<?> values) {
        // Avoid opening a second iterator on ordinary lists or probing one-shot collections.
        if (values.isEmpty()) {
            return false;
        }
        final Object first = values.getFirst();
        return (first == null || first instanceof AttributeValue) && values.stream().allMatch(value -> value == null || value instanceof AttributeValue);
    }

    // The bean serializer misses v1's overloaded list/set setters and serializes a
    // ByteBuffer's written prefix. Keep the existing S format with explicit kind tags.
    private static List<Object> storedSequence(final List<?> values, final AttributePath parent) {
        final List<Object> result = new ArrayList<>(values.size());
        for (final Object value : values) {
            result.add(value == null ? null : storedForm((AttributeValue) value, parent));
        }
        return result;
    }

    private static Map<String, ?> storedForm(final AttributeValue value, final AttributePath parent) {
        // Never pick one tag and silently lose another on a malformed mutable SDK value.
        final int kinds = (value.getS() == null ? 0 : 1) + (value.getN() == null ? 0 : 1) + (value.getB() == null ? 0 : 1) + (value.getBOOL() == null ? 0 : 1)
                + (value.getNULL() == null ? 0 : 1) + (value.getSS() == null ? 0 : 1) + (value.getNS() == null ? 0 : 1) + (value.getBS() == null ? 0 : 1)
                + (value.getL() == null ? 0 : 1) + (value.getM() == null ? 0 : 1);
        if (kinds != 1) {
            throw new IllegalArgumentException("Expected a single DynamoDB attribute kind");
        }
        if (value.getS() != null) {
            return Map.of("s", value.getS());
        } else if (value.getN() != null) {
            return Map.of("n", value.getN());
        } else if (value.getB() != null) {
            return Map.of("b", encodeBytes(value.getB()));
        } else if (value.getBOOL() != null) {
            return Map.of("bOOL", value.getBOOL());
        } else if (value.getNULL() != null) {
            return Map.of("null", value.getNULL());
        } else if (value.getSS() != null) {
            return Map.of("ss", value.getSS());
        } else if (value.getNS() != null) {
            return Map.of("ns", value.getNS());
        } else if (value.getBS() != null) {
            return Map.of("bs", decodeSetMembers(value.getBS(), DynamoDBExecutor::encodeBytes));
        } else if (value.getL() != null) {
            return Map.of("l", storedSequence(value.getL(), new AttributePath(value, parent)));
        }
        final AttributePath path = new AttributePath(value, parent);
        final Map<String, Object> entries = LinkedHashMap.newLinkedHashMap(value.getM().size());
        value.getM().forEach((name, child) -> {
            if (name == null || child == null || entries.put(name, storedForm(child, path)) != null) {
                throw new IllegalArgumentException("Invalid or duplicate DynamoDB attribute name or value: " + name);
            }
        });
        return Map.of("m", entries);
    }

    private static String encodeBytes(final ByteBuffer value) {
        return Base64.getEncoder().encodeToString((byte[]) readableBytesOfBuffer(value, byte[].class));
    }

    /**
     * Converts and validates a primary-key value. DynamoDB accepts only non-empty String,
     * Number, or binary values for partition and sort keys.
     *
     * @throws IllegalArgumentException if {@code keyName} is null or empty, or {@code value} is null, a collection, map, or array
     *         (including inside a value wrapper), a non-finite floating-point number, or does not convert to a non-empty String, Number, or binary value
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     */
    static AttributeValue toKeyAttributeValue(final String keyName, final Object value) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotEmpty(keyName, cs.keyName);
        N.checkArgument(value != null, "DynamoDB key attribute '%s' must not be null", keyName);

        // Unwrap value wrappers (Optional, Nullable, Holder) so wrapped collections, maps, arrays, and booleans
        // are rejected just like bare non-key values instead of being stringified into S keys.
        final Object unwrapped = ValueWrappers.unwrap(value);
        if (unwrapped != null) {
            N.checkArgument(!(unwrapped instanceof Collection) && !(unwrapped instanceof Map) && !unwrapped.getClass().isArray(),
                    "DynamoDB key attribute '%s' must be scalar, not %s", keyName, ClassUtil.getCanonicalClassName(unwrapped.getClass()));
        }

        if (!(unwrapped instanceof Boolean)) {
            // Validate the exact prebuilt key we unwrapped, including its non-scalar members.
            final AttributeValue attrVal = unwrapped instanceof final AttributeValue key ? key : toAttributeValue(value);
            // The SDK permits several members on one AttributeValue. A valid S cannot legitimize a
            // second member, even a false BOOL or an explicitly empty collection.
            if (unwrapped instanceof AttributeValue) {
                final int scalars = (attrVal.getS() == null ? 0 : 1) + (attrVal.getN() == null ? 0 : 1) + (attrVal.getB() == null ? 0 : 1);
                N.checkArgument(
                        scalars == 1 && attrVal.getBOOL() == null && attrVal.getNULL() == null && attrVal.getSS() == null && attrVal.getNS() == null
                                && attrVal.getBS() == null && attrVal.getL() == null && attrVal.getM() == null,
                        "DynamoDB key attribute '%s' must contain exactly one S, N or B member", keyName);
            }
            if (Strings.isNotEmpty(attrVal.getS()) || isDecimalNumberText(attrVal.getN()) || attrVal.getB() != null && attrVal.getB().hasRemaining()) {
                return attrVal;
            }
        }

        throw new IllegalArgumentException("DynamoDB key attribute '" + keyName
                + "' must be a non-empty String, finite Number, or non-empty binary value; received " + ClassUtil.getCanonicalClassName(value.getClass()));
    }

    /**
     * Creates an AttributeValueUpdate with PUT action for the specified value.
     *
     * <p>This convenience method creates an AttributeValueUpdate using the default PUT action,
     * which replaces the existing attribute value with the new value. The input value is automatically
     * converted to an AttributeValue using the same rules as {@link #toAttributeValue(Object)}.</p>
     *
     * <p>This is equivalent to calling {@code toAttributeValueUpdate(value, AttributeAction.PUT)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValueUpdate> updates = new HashMap<>();
     * updates.put("name", toAttributeValueUpdate("John Doe"));   // PUT action
     * updates.put("age", toAttributeValueUpdate(30));            // PUT action
     * }</pre>
     *
     * @param value the value to create AttributeValueUpdate for, can be null
     * @return an AttributeValueUpdate with PUT action containing the converted value, never null
     * @throws IllegalArgumentException if a value being converted is {@code Float.NaN}, {@code Double.NaN}, or a floating-point infinity
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     * @see #toAttributeValueUpdate(Object, AttributeAction)
     * @see #toAttributeValue(Object)
     */
    public static AttributeValueUpdate toAttributeValueUpdate(final Object value) throws IllegalArgumentException, RuntimeException {
        return toAttributeValueUpdate(value, AttributeAction.PUT);
    }

    /**
     * Creates an AttributeValueUpdate with the specified action and value.
     *
     * <p>This method provides full control over AttributeValueUpdate creation by allowing specification
     * of both the value and the update action. Common actions include:</p>
     *
     * <ul>
     * <li><b>PUT</b> - Replace the attribute value (default behavior)</li>
     * <li><b>ADD</b> - Add to numeric values or add elements to sets</li>
     * <li><b>DELETE</b> - Remove the attribute or remove elements from sets</li>
     * </ul>
     *
     * <p><b>Set elements:</b> {@code value} is converted by {@link #toAttributeValue(Object)}, which never builds an
     * {@code SS}, {@code NS}, or {@code BS} value: a Java {@code Set} (or any other collection or array, a {@code byte[]}
     * included) becomes {@code S} text, while DynamoDB accepts {@code ADD} only with a number or set value and removes elements
     * only for a set {@code DELETE} value. To add or remove set elements, build the update from a set value directly, for
     * example {@code new AttributeValueUpdate(new AttributeValue().withSS("a"), AttributeAction.ADD)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Replace value
     * AttributeValueUpdate put = toAttributeValueUpdate("new value", AttributeAction.PUT);
     *
     * // Add to numeric value
     * AttributeValueUpdate add = toAttributeValueUpdate(5, AttributeAction.ADD);
     *
     * // Delete attribute
     * AttributeValueUpdate delete = toAttributeValueUpdate(null, AttributeAction.DELETE);
     * }</pre>
     *
     * @param value the value for the update operation, can be null for DELETE actions; for DELETE, a null value or an empty
     *        {@code Optional}, {@code Nullable}, or {@link Holder} sends no value, which removes the attribute
     * @param action the update action to perform; must not be {@code null}
     * @return an AttributeValueUpdate with the specified action and converted value, never null
     * @throws IllegalArgumentException if {@code action} is {@code null}, or if a value being converted is {@code Float.NaN},
     *         {@code Double.NaN}, or a floating-point infinity
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     * @see #toAttributeValue(Object)
     */
    public static AttributeValueUpdate toAttributeValueUpdate(final Object value, final AttributeAction action)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(action, cs.action);

        final AttributeValue attrVal = toAttributeValue(value);

        // DELETE without a value removes the attribute. DynamoDB rejects NULL as a DELETE value, so a null value and an empty
        // Optional, Nullable, or Holder (both converted to NULL) request that removal instead.
        return new AttributeValueUpdate(AttributeAction.DELETE.equals(action) && Boolean.TRUE.equals(attrVal.getNULL()) ? null : attrVal, action);
    }

    /**
     * Converts an entity object to a DynamoDB item map using CAMEL_CASE naming policy.
     *
     * <p>This method converts Java objects (POJOs, Maps, or Object arrays) to DynamoDB item format.
     * The conversion uses reflection for POJOs, direct mapping for Maps, and name-value pairs for arrays.
     * Null bean properties are excluded; every other bean property is written, including properties marked
     * {@code transient}, {@code @Transient} or {@code @NonColumn} (these markers are not consulted).
     * For {@code Map} and {@code Object[]} inputs a {@code null} value
     * is written as a DynamoDB NULL attribute. A {@code Map} entity must be keyed by {@code String}: its keys
     * become the attribute names as they are, so a non-String key fails with {@link ClassCastException}. A {@code Map} is
     * converted as a map even when its class is annotated as an entity.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * User user = new User("123", "John", 30);
     * Map<String, AttributeValue> item = toItem(user);
     * // Results in: {"userId": {S: "123"}, "name": {S: "John"}, "age": {N: "30"}}
     * }</pre>
     *
     * @param entity the entity to convert (POJO, Map, or Object array), must not be {@code null}
     * @return a Map of attribute names to AttributeValues, never {@code null}
     * @throws IllegalArgumentException if the entity is null, the entity type is unsupported, a name is null or empty,
     *         two names map to one attribute (even if a bean property is null), a property-pair array has an odd length or a non-String name, or
     *         a value cannot be encoded, including a non-finite number or cyclic wrapper chain
     * @throws ClassCastException if {@code entity} is a {@code Map} with a non-String key
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     */
    public static Map<String, AttributeValue> toItem(final Object entity) throws IllegalArgumentException, ClassCastException, RuntimeException {
        return toItem(entity, NamingPolicy.CAMEL_CASE);
    }

    /**
     * Converts an entity object to a DynamoDB item map with specified naming policy.
     *
     * <p>This method provides full control over how property names are converted to DynamoDB attribute names.
     * It supports POJOs with getter/setter methods, Maps, and Object arrays as name-value pairs. Null bean properties are
     * excluded; every other bean property is written, including properties marked {@code transient}, {@code @Transient} or
     * {@code @NonColumn} (these markers are not consulted). A {@code Map} entity must be
     * keyed by {@code String}: its keys are the attribute names (converted by the naming policy, not to text), so a non-String
     * key fails with {@link ClassCastException}. {@link NamingPolicy#CAMEL_CASE} keeps {@code Map} keys (and {@code Object[]}
     * names) as they are instead of converting them, so {@code "user_name"} stays {@code "user_name"}. A {@code Map} is
     * converted as a map even when its class is annotated as an entity.</p>
     *
     * <p><b>Naming Policy Examples:</b></p>
     * <ul>
     * <li>CAMEL_CASE: userName → userName</li>
     * <li>UPPER_CAMEL_CASE: userName → UserName</li>
     * <li>SNAKE_CASE: userName → user_name</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Product product = new Product("PROD-123", "Widget");
     * Map<String, AttributeValue> item = toItem(product, NamingPolicy.SCREAMING_SNAKE_CASE);
     * // Results in: {"PRODUCT_ID": {S: "PROD-123"}, "PRODUCT_NAME": {S: "Widget"}}
     * }</pre>
     *
     * @param entity the entity to convert (POJO, Map, or Object array), must not be {@code null}
     * @param namingPolicy the naming policy for attribute names, must not be {@code null}
     * @return a Map of attribute names to AttributeValues, never null
     * @throws IllegalArgumentException if the entity or naming policy is null, the entity type is unsupported, a name is null or empty,
     *         two names map to one attribute (even if a bean property is null), a property-pair array has an odd length or a non-String name, or
     *         a value cannot be encoded, including a non-finite number or cyclic wrapper chain
     * @throws ClassCastException if {@code entity} is a {@code Map} with a non-String key
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     */
    public static Map<String, AttributeValue> toItem(final Object entity, final NamingPolicy namingPolicy)
            throws IllegalArgumentException, ClassCastException, RuntimeException {
        return encodeAttributes(entity, namingPolicy, DynamoDBExecutor::toAttributeValue);
    }

    /**
     * Converts an entity to a DynamoDB update item map using CAMEL_CASE naming policy.
     *
     * <p>This method creates {@link AttributeValueUpdate} objects with {@link AttributeAction#PUT} action.
     * Null bean properties are excluded; every other bean property is written, including properties marked
     * {@code transient}, {@code @Transient} or {@code @NonColumn} (these markers are not consulted).
     * For {@link Map} and {@code Object[]} inputs a {@code null} value
     * is written as a PUT of a NULL attribute.
     * Supported inputs are beans with getter/setter methods, {@link Map}, and {@code Object[]} name-value pairs. A {@code Map}
     * entity must be keyed by {@code String}: its keys become the attribute names as they are, so a non-String key fails with
     * {@link ClassCastException}. A {@code Map} is converted as a map even when its class is annotated as an entity.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * User user = new User();
     * user.setEmail("newemail@example.com");
     * Map<String, AttributeValueUpdate> updates = toUpdateItem(user);
     * }</pre>
     *
     * @param entity the entity to convert to update map, must not be {@code null}
     * @return a Map of attribute names to AttributeValueUpdate objects, never {@code null}
     * @throws IllegalArgumentException if the entity is null, the entity type is unsupported, a name is null or empty,
     *         two names map to one attribute (even if a bean property is null), a property-pair array has an odd length or a non-String name, or
     *         a value cannot be encoded, including a non-finite number or cyclic wrapper chain
     * @throws ClassCastException if {@code entity} is a {@code Map} with a non-String key
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     */
    public static Map<String, AttributeValueUpdate> toUpdateItem(final Object entity) throws IllegalArgumentException, ClassCastException, RuntimeException {
        return toUpdateItem(entity, NamingPolicy.CAMEL_CASE);
    }

    /**
     * Converts an entity to a DynamoDB update item map with specified naming policy.
     *
     * <p>This method creates {@link AttributeValueUpdate} objects with {@link AttributeAction#PUT} action,
     * providing control over how property names are converted to attribute names. Null bean properties are
     * excluded; every other bean property is written, including properties marked {@code transient}, {@code @Transient} or
     * {@code @NonColumn} (these markers are not consulted). For {@link Map} and
     * {@code Object[]} inputs a {@code null} value is written as a PUT of a
     * NULL attribute. Supported inputs are beans with getter/setter methods, {@link Map}, and
     * {@code Object[]} name-value pairs. A {@code Map} entity must be keyed by {@code String}: its keys are the attribute names
     * (converted by the naming policy, not to text), so a non-String key fails with {@link ClassCastException}.
     * {@link NamingPolicy#CAMEL_CASE} keeps {@code Map} keys (and {@code Object[]} names) as they are instead of converting
     * them. A {@code Map} is converted as a map even when its class is annotated as an entity.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Product product = new Product();
     * product.setPrice(29.99);
     * Map<String, AttributeValueUpdate> updates = toUpdateItem(
     *     product,
     *     NamingPolicy.SNAKE_CASE
     * );
     * // Results in: {"price": AttributeValueUpdate with PUT action}
     * }</pre>
     *
     * @param entity the entity to convert to update map, must not be {@code null}
     * @param namingPolicy the naming policy for attribute names, must not be {@code null}
     * @return a Map of attribute names to AttributeValueUpdate objects, never null
     * @throws IllegalArgumentException if the entity or naming policy is null, the entity type is unsupported, a name is null or empty,
     *         two names map to one attribute (even if a bean property is null), a property-pair array has an odd length or a non-String name, or
     *         a value cannot be encoded, including a non-finite number or cyclic wrapper chain
     * @throws ClassCastException if {@code entity} is a {@code Map} with a non-String key
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     */
    public static Map<String, AttributeValueUpdate> toUpdateItem(final Object entity, final NamingPolicy namingPolicy)
            throws IllegalArgumentException, ClassCastException, RuntimeException {
        return encodeAttributes(entity, namingPolicy, DynamoDBExecutor::toAttributeValueUpdate);
    }

    /**
     * Converts a collection of Java objects (entities or maps) into a list of DynamoDB item maps
     * using the default {@link NamingPolicy#CAMEL_CASE} naming policy.
     *
     * @param entities the entities, maps, or {@code Object[]} property pairs to convert
     * @return a list of item maps in iteration order; never {@code null}
     * @throws IllegalArgumentException if {@code entities} is null, or an element is null or cannot be converted by
     *         {@link #toItem(Object, NamingPolicy)}
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     */
    static List<Map<String, AttributeValue>> toItem(final Collection<?> entities) throws IllegalArgumentException, RuntimeException {
        return toItem(entities, NamingPolicy.CAMEL_CASE);
    }

    /**
     * Converts a collection of Java objects (entities or maps) into a list of DynamoDB item maps
     * using the supplied naming policy.
     *
     * @param entities the entities, maps, or {@code Object[]} property pairs to convert
     * @param namingPolicy naming policy applied to attribute names; must not be {@code null}
     * @return a list of item maps in iteration order; never {@code null}
     * @throws IllegalArgumentException if {@code entities} or {@code namingPolicy} is null, or
     *         if an element is null or cannot be converted by {@link #toItem(Object, NamingPolicy)}
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     */
    static List<Map<String, AttributeValue>> toItem(final Collection<?> entities, final NamingPolicy namingPolicy)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(entities, cs.entities);
        N.checkArgNotNull(namingPolicy, cs.namingPolicy);

        final List<Map<String, AttributeValue>> attrsList = batchBuffer(entities);

        for (final Object entity : entities) {
            attrsList.add(toItem(entity, namingPolicy));
        }

        return attrsList;
    }

    /**
     * Converts a collection of Java objects (entities or maps) into a list of DynamoDB update-item maps
     * (each value wrapped in an {@link AttributeValueUpdate} with PUT action) using the default
     * {@link NamingPolicy#CAMEL_CASE} naming policy.
     *
     * @param entities the entities, maps, or {@code Object[]} property pairs to convert
     * @return a list of update-item maps in iteration order; never {@code null}
     * @throws IllegalArgumentException if {@code entities} is null, or an element is null or cannot be converted by
     *         {@link #toUpdateItem(Object, NamingPolicy)}
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     */
    static List<Map<String, AttributeValueUpdate>> toUpdateItem(final Collection<?> entities) throws IllegalArgumentException, RuntimeException {
        return toUpdateItem(entities, NamingPolicy.CAMEL_CASE);
    }

    /**
     * Converts a collection of Java objects (entities or maps) into a list of DynamoDB update-item maps
     * (each value wrapped in an {@link AttributeValueUpdate} with PUT action) using the supplied
     * naming policy.
     *
     * @param entities the entities, maps, or {@code Object[]} property pairs to convert
     * @param namingPolicy naming policy applied to attribute names; must not be {@code null}
     * @return a list of update-item maps in iteration order; never {@code null}
     * @throws IllegalArgumentException if {@code entities} or {@code namingPolicy} is null, or
     *         if an element is null or cannot be converted by {@link #toUpdateItem(Object, NamingPolicy)}
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     */
    static List<Map<String, AttributeValueUpdate>> toUpdateItem(final Collection<?> entities, final NamingPolicy namingPolicy)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(entities, cs.entities);
        N.checkArgNotNull(namingPolicy, cs.namingPolicy);

        final List<Map<String, AttributeValueUpdate>> attrsList = batchBuffer(entities);

        for (final Object entity : entities) {
            attrsList.add(toUpdateItem(entity, namingPolicy));
        }

        return attrsList;
    }

    /**
     * Converts a DynamoDB item to a Map of Java objects.
     *
     * <p>This method converts DynamoDB AttributeValues to their corresponding Java types,
     * handling all DynamoDB data types including strings, numbers, booleans, nulls, lists, maps, and sets.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> item = new HashMap<>();
     * item.put("name", new AttributeValue().withS("Alice"));
     * item.put("age", new AttributeValue().withN("30"));
     * Map<String, Object> map = toMap(item);
     * String name = (String) map.get("name");
     * int age = Integer.parseInt((String) map.get("age")); // numbers are returned as Strings
     * }</pre>
     *
     * @param item the DynamoDB item to convert
     * @return a Map with converted Java objects, or null if input is null
     * @throws IllegalArgumentException if an attribute value in {@code item} has no supported DynamoDB type, contains a cycle,
     *         or contains a map with duplicate names
     */
    public static Map<String, Object> toMap(final Map<String, AttributeValue> item) throws IllegalArgumentException {
        return toMap(item, IntFunctions.ofMap());
    }

    /**
     * Converts a DynamoDB item to a Map using a custom map supplier.
     *
     * <p>This method allows you to specify the type of Map to create (e.g., HashMap, TreeMap, LinkedHashMap)
     * while converting DynamoDB AttributeValues to Java objects.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> item = new HashMap<>();
     * item.put("name", new AttributeValue().withS("Alice"));
     * Map<String, Object> treeMap = toMap(item, IntFunctions.ofTreeMap());
     * }</pre>
     *
     * @param item the DynamoDB item to convert
     * @param mapSupplier function to create the Map instance. Existing entries are retained and must
     *                    have keys distinct from all item names under the supplied map's key comparison.
     * @return a Map with converted Java objects, or null if input is null
     * @throws IllegalArgumentException if {@code mapSupplier} is {@code null}, an attribute value in {@code item} has no supported
     *         DynamoDB type or contains a cycle or duplicate names, or the supplied map already contains a key, merges distinct names, or rejects
     *         an attribute name or decoded value (for example, a {@code NULL} attribute for a {@code ConcurrentHashMap})
     * @throws RuntimeException if {@code mapSupplier} throws while creating the result map
     * @throws NullPointerException if {@code mapSupplier} returns null for a non-empty {@code item}
     */
    public static Map<String, Object> toMap(final Map<String, AttributeValue> item, final IntFunction<? extends Map<String, Object>> mapSupplier)
            throws IllegalArgumentException, RuntimeException, NullPointerException {
        N.checkArgNotNull(mapSupplier, cs.mapSupplier);

        if (item == null) {
            return null; // NOSONAR
        }

        return fillMapRow(item, mapSupplier.apply(item.size()), DynamoDBExecutor::toValue);
    }

    /**
     * Converts a DynamoDB {@link GetItemResult} to a Java entity of the specified class.
     *
     * <p>This method extracts the item from the {@code GetItemResult} and converts it to an entity via
     * {@link #toEntity(Map, Class)}. If the result is {@code null} or contains no item (the key was not
     * found), this method returns {@code null}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * GetItemResult result = dynamoDBClient.getItem(tableName, key);
     * User user = DynamoDBExecutor.toEntity(result, User.class);            // user populated from the item
     *
     * // Key not found -> getItem() is null -> returns null
     * User none = DynamoDBExecutor.toEntity(new GetItemResult(), User.class); // returns null
     *
     * User n = DynamoDBExecutor.toEntity((GetItemResult) null, User.class);   // returns null
     * }</pre>
     *
     * @param <T> the target entity type
     * @param getItemResult the {@code GetItemResult} containing the item to convert; may be {@code null}
     * @param targetClass the class to convert the item to; must be a bean class (a record or a builder-based bean included; see
     *                    {@link #toEntity(Map, Class)}), not a {@link Map} type, and must not be {@code null}
     * @return the converted entity instance, or {@code null} if {@code getItemResult} is {@code null} or contains no item
     * @throws IllegalArgumentException if {@code targetClass} is null, or an item is present and {@code targetClass} is not a bean class or
     *         is a {@link Map} type (an entity-annotated {@code Map} subclass included), or its attributes cannot be mapped to the bean
     *         properties (including a cycle or duplicate names in a decoded attribute)
     * @throws RuntimeException if an attribute cannot be converted to the requested Java type, or the target bean or container cannot be constructed or
     *         populated
     * @throws ParsingException if recursive construction of an {@code EnumMap} is required but its resolved key type is not a concrete enum,
     *         or a value read with a field number format does not completely match that format
     * @see #toEntity(Map, Class)
     */
    public static <T> T toEntity(final GetItemResult getItemResult, final Class<T> targetClass) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        if (getItemResult == null) {
            return null;
        }

        return toEntity(getItemResult.getItem(), targetClass);
    }

    /**
     * Converts a DynamoDB item (map of AttributeValues) into an instance of the specified entity class.
     *
     * <p>For each attribute in {@code item} the converter:</p>
     * <ul>
     *   <li>looks up the matching property on {@code targetClass} and writes the converted value if found.
     *       An exact, case-sensitive {@code @Column} name takes precedence over a Java property of the same name.
     *       A naming-policy spelling of an unaliased property also takes precedence over a non-exact column match.
     *       These rules apply to items and direct {@code M} beans. JSON reads prefer exact Java property names,
     *       then exact column names, then folded matches;</li>
     *   <li>if the attribute name contains a {@code '.'} (dot) and no top-level property matches, treats
     *       it as a nested-property path and assigns into the nested bean, converting the value as for the last property
     *       of the path named directly.
     *       A dotted path needs a no-argument constructor for each missing intermediate bean.
     *       Use an {@code M} attribute for a nested record. A path through such a record fails with
     *       {@link IllegalArgumentException} if missing or {@link ClassCastException} if already set. A getter-only
     *       intermediate must expose the stored instance. When it returns {@code null}, the attribute is skipped
     *       before decoding. For a copying accessor, the mapper assigns the updated child through its setter.
     *       Builders follow map iteration order. A plain attribute replaces the whole property, including earlier
     *       dotted updates. Subsequent dotted attributes update the replacement, creating a new child if it was
     *       {@code null}. Collection paths update the current first element, creating one if necessary.
     *       The element type can be fixed by a collection subclass. An update can reorder a set or priority queue.
     *       Use a list when sibling attributes must update the same member of a multi-element collection.
     *       A skipped path leaves a missing collection unset.</li>
     *   <li>silently ignores attributes that match neither a property nor a dotted path, and attributes of read-only
     *       properties, which cannot be assigned. In a mutable bean a getter without a setter is a property only in an
     *       {@code @Entity} class or a subclass of one, where {@link #toItem(Object)} writes its value: it is such a read-only
     *       property when no field of the same name backs it (a computed value) or it is marked {@code @AccessFieldByMethod},
     *       and is otherwise assigned through that field. In another mutable bean (a plain or {@code @Table} class) it is not a
     *       property at all, so it is neither written nor read. In a record, a public no-argument instance method named like a getter ({@code getX()}, {@code isX()} or {@code hasX()}) is a property
     *       too: {@link #toItem(Object)} writes it, and reading an item into the record ignores that attribute, since the canonical
     *       constructor builds the record from its components alone. A computed getter (one no field backs) of an immutable
     *       {@code @Entity} bean that is built through a constructor over its field-backed properties only (a constructor that
     *       also takes the computed property receives the stored value) is treated the same way, as is a property of a builder-based
     *       bean that its builder has no setter for: written by {@link #toItem(Object)}, ignored on read. An ignored attribute is not decoded or converted, so a stored value that does not fit the getter's
     *       type cannot fail the item; a dotted attribute whose path starts at such a property of {@code targetClass}, or ends at
     *       such a property of a nested immutable bean, is ignored the same way.</li>
     * </ul>
     *
     * <p>An item property declared as {@link AttributeValue} receives the original mutable attribute, including
     * a {@code NULL} attribute. This also applies inside generic wrappers, nested beans, and the declared
     * elements or values of native lists and maps. Changes to that attribute are visible in the source item.
     * For a collection of attributes, a scalar supplies one element and set members become new scalar
     * attributes of the corresponding kind. A stored JSON array of tagged attributes, including an empty
     * array, restores the original sequence. A single map supplies a map or bean element with the same
     * attribute types as an explicit list.</p>
     *
     * <p>Other attribute payloads are converted by {@code toValue(AttributeValue, Class)}, which handles
     * scalars ({@code S}, {@code N}, {@code BOOL}, {@code B}, {@code NULL}), the typed sets
     * ({@code SS}, {@code NS}, {@code BS}), and nested {@code L}/{@code M} structures; set, list, and map values are
     * read into fresh mutable collections, independent of the source collections. Note that
     * DynamoDB {@code N} values arrive as Strings and are coerced to the property's declared type via
     * {@link N#convert(Object, Class)}; a {@code B} (binary) value is copied into a {@code byte[]} property; and the JSON
     * text that {@link #toItem(Object)} writes (as an {@code S} value) for a collection, map, array, or nested-bean property is
     * parsed back into that property's declared type. Native binary values in collections, arrays, maps, and directly mapped bean properties
     * are converted to their declared {@code byte[]} or {@link ByteBuffer} type without consuming source buffers. This conversion follows
     * nested containers, bean type parameters, and generic {@code Optional}, {@code Nullable}, and {@link Holder} wrappers;
     * {@code Object}-typed slots retain their natural Java representations. Base64 text read into a {@link ByteBuffer} property of the
     * item or of a directly mapped bean, or into the ByteBuffer of an item's {@code Optional}, {@code Nullable}, or {@link Holder}
     * property (which {@link #toItem(Object)} writes back as binary), is readable from position zero. Base64 text read with JSON
     * semantics (in the beans described below, or in JSON text) follows the JSON codec's buffer convention instead: the decoded bytes
     * precede the buffer's position, so call {@link ByteBuffer#flip()} before reading them.</p>
     *
     * <p>Enum properties use their declared representation, so a {@code CODE} enum accepts both the constant names that
     * {@link #toItem(Object)} writes and numeric codes. {@code Number} properties use JSON numeric inference for {@code N} values.
     * A decimal that would lose precision through a {@code Double} is kept as a {@link java.math.BigDecimal}, including
     * in native lists, maps, nested beans and supported wrappers. An {@code Iterable<T>} receives a list of
     * converted elements. In stored {@code S} text, a {@code Number} map key or set member retains significant
     * trailing zeros when needed to distinguish entries. Wrappers and JSON containers can carry {@code NaN}
     * and infinities as text. This includes {@code S} values nested in lists or maps and the
     * elements of {@code SS}. Typed reads reject non-finite {@code N} or {@code NS} values, including signed and padded spellings,
     * before conversion. Untyped {@link #toMap(Map)} reads preserve the SDK's original text.
     * Text for a parameterized type, or for an array of one, is read with the complete declared type. A native value whose shape does
     * not match a typed container, an object array, or another parameterized type (for example an {@code M} or {@code BOOL} attribute
     * for a {@code List<Long>} property) is converted or rejected instead of being stored unconverted: a collection or array receives it
     * as its single element, read as the element type the way the JSON reader reads a value that is not an array, and other types read
     * its JSON form through their codec. A binary value for a typed collection or object array becomes its single element when the
     * elements are binary or untyped and supplies its byte values when they are other scalars, also in directly mapped beans; a binary
     * value for a typed map, a pair or other parameterized type, or a collection of containers or beans is rejected.</p>
     *
     * <p>Typed Optional, Nullable, and Holder properties retain their declared contents for native values and serialized text. A
     * {@code NULL} attribute for a Holder of another wrapper yields a Holder of the empty inner wrapper.
     * Beans read through item collections, maps, or generic wrappers use JSON read semantics throughout their nested objects and arrays:
     * supported property formats (for {@code BOOL} values as for text), enum representations, and property exposure are honored,
     * unsupported format/type combinations are rejected, values of another shape are converted or rejected as described above, and
     * unmatched dotted names are ignored. Unformatted {@code Number} values use JSON numeric inference. As in the JSON reader,
     * class-level number formats apply to numeric properties, while generic numeric wrappers require an explicit field format.
     * Class-level formats use the resolved property types of each generic bean instantiation.
     * Format patterns are normalized with {@link String#trim()}. Field date formats follow the JSON reader's precedence:
     * {@link JsonXmlField#dateFormat()}, then Fastjson 2 {@code JSONField.format}, then Jackson {@code JsonFormat.pattern}.
     * An empty pattern falls through to the next annotation; a nonempty pattern that trims to empty disables the date format,
     * suppressing lower-priority formats. Trimming removes leading and trailing characters at or below U+0020;
     * other Unicode whitespace remains part of the pattern.
     * An effective date format takes precedence over the number format, so an unsupported date format on a numeric
     * wrapper is rejected even when a number format is present.
     * Explicit numeric-wrapper formats use the same conversion for JSON text and native containers read with JSON semantics:
     * integral targets truncate fractional parts toward zero, BigDecimal targets retain precision and scale, and floating-point
     * targets retain negative zero. Recursive generic beans retain these rules even when a property becomes a numeric
     * wrapper only after several recurrences. Abstract {@code Number} properties retain a {@code BigDecimal} when a
     * {@code Double} would round the source decimal. A formatted value must match the complete pattern.</p>
     *
     * <p>In native and JSON maps, distinct names that convert to the same typed key (such as {@code "1"} and
     * {@code "01"} for a {@code Long} key) cause an {@link IllegalArgumentException} to prevent silent data loss.</p>
     *
     * <p>Direct native bean and bean-array properties instead retain map-to-bean rules: SERIALIZE_ONLY properties that have a write path
     * (a writable field or a setter) and dotted paths are assigned, read-only properties (including getter-only properties of an
     * {@code @AccessFieldByMethod} bean) are skipped, property types (including generics and enum representations) are retained, and scalar conversion
     * does not apply JSON date/number formats. Their nested containers retain the dependency's native conversion factories and
     * map-key collision checks. A String assignable to a container's element type remains a single literal element in this context.</p>
     *
     * <p><b>Target construction:</b> a bean with a no-args constructor (a private one included) and setters or public non-final
     * fields is created through that constructor and then filled property by property. Any other bean counts as immutable (a
     * bean with getters only does even when it has a no-args constructor, and so does a bean without a no-args constructor):
     * it is built through a builder, a record's canonical constructor, or a constructor taking all its properties in
     * declaration order; an immutable bean with computed getter-only properties and no such constructor is built through a
     * constructor taking its field-backed properties in declaration order. So records and builder-based or other immutable
     * beans are supported; a record's helper getters and such computed properties are not constructor arguments and are ignored
     * on read. An immutable bean with none of these (for example a bean with getters only and a no-args constructor, or with
     * only a constructor taking some of its field-backed properties) fails with {@link UnsupportedOperationException} when an
     * item is present (the read methods of a {@link Mapper} of such a class throw {@link IllegalArgumentException} instead).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> item = dynamoDBClient.getItem(tableName, key).getItem();
     * User user = DynamoDBExecutor.toEntity(item, User.class);
     * }</pre>
     *
     * @param <T> the target entity type
     * @param item the DynamoDB item as a map of attribute names to AttributeValues; may be {@code null}
     * @param targetClass the class to convert the item to; must be a bean class (a record or a builder-based bean included; see
     *                    "Target construction" above), not a {@link Map} type, and must not be {@code null}
     * @return the converted entity instance, or {@code null} if {@code item} is {@code null}
     * @throws IllegalArgumentException if {@code targetClass} is null, or an item is present and {@code targetClass} is not a bean class or
     *         is a {@link Map} type (an entity-annotated {@code Map} subclass included), or its attributes cannot be mapped to the bean
     *         properties (including a cycle or duplicate names in a decoded attribute)
     * @throws RuntimeException if an attribute cannot be converted to the requested Java type, or the target bean or container cannot be constructed or
     *         populated
     * @throws ParsingException if recursive construction of an {@code EnumMap} is required but its resolved key type is not a concrete enum,
     *         or a value read with a field number format does not completely match that format
     */
    public static <T> T toEntity(final Map<String, AttributeValue> item, final Class<T> targetClass) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return ITEM_DECODER.toEntity(item, N.typeOf(targetClass));
    }

    /**
     * Returns the item of a getItem response, or {@code null} for a {@code null} response.
     *
     * <p>The SDK client never returns {@code null}; a custom or un-stubbed (mock) client can. Such a response is read like one
     * without an item (the default value of the target class), as the paginated query/scan reads and the v2 executor already
     * do, instead of failing with a {@code NullPointerException}.</p>
     */
    private static Map<String, AttributeValue> itemOf(final GetItemResult getItemResult) {
        return getItemResult == null ? null : getItemResult.getItem();
    }

    /**
     * Returns the per-table items of a batchGetItem response, or {@code null} for a {@code null} response, which is read like a
     * response without items (an empty map) for the reason given on {@link #itemOf(GetItemResult)}.
     */
    private static Map<String, List<Map<String, AttributeValue>>> responsesOf(final BatchGetItemResult batchGetItemResult) {
        return batchGetItemResult == null ? null : batchGetItemResult.getResponses();
    }

    /**
     * Converts a returned DynamoDB item to the requested Java representation.
     *
     * @throws IllegalArgumentException if an attribute has no supported value or a scalar target is requested for an item that does not contain exactly
     *         one attribute
     * @throws RuntimeException if an attribute cannot be converted to the requested Java type, or the target bean or container cannot be constructed or
     *         populated
     */
    private static <T> T readRow(final Map<String, AttributeValue> row, final Class<T> rowClass) throws IllegalArgumentException, RuntimeException {
        return readItem(row, rowClass, ITEM_DECODER);
    }

    /**
     * Creates a row converter; attribute-conversion failures are thrown when the returned function is applied.
     *
     * @throws IllegalArgumentException if {@code rowClass} is null
     */
    private static <T> Function<Map<String, AttributeValue>, T> createRowMapper(final Class<T> rowClass) throws IllegalArgumentException {
        return rowMapper(rowClass, ITEM_DECODER);
    }

    /**
     * Converts an {@link AttributeValue} to its natural Java value.
     *
     * <p>This method extracts the value from the {@code AttributeValue} based on its underlying DynamoDB type
     * (S, N, BOOL, B, SS, NS, BS, L, or M) without applying any explicit target type conversion.
     * If the {@code AttributeValue} is {@code null} or represents a NULL value, it returns {@code null}.</p>
     *
     * @param x the {@code AttributeValue} to convert, can be {@code null}
     * @return the converted value, or {@code null} if {@code x} is {@code null} or represents a NULL value
     * @throws IllegalArgumentException if the type is unsupported or the value contains a cycle or duplicate map names
     */
    static Object toValue(final AttributeValue x) throws IllegalArgumentException {
        return decodeAttribute(x, false);
    }

    // The v1 SDK model is mutable. Track only current ancestors by identity, since a shared
    // value can safely occur in two sibling positions and equals itself traverses the model.
    private record AttributePath(AttributeValue value, AttributePath parent) {
        AttributePath {
            for (AttributePath ancestor = parent; ancestor != null; ancestor = ancestor.parent) {
                if (ancestor.value == value) {
                    throw new IllegalArgumentException("Cyclic DynamoDB attribute value");
                }
            }
        }
    }

    private static Object decodeAttribute(final AttributeValue x, final boolean typed) {
        return decodeAttribute(x, typed, null, null);
    }

    private static AttributeValue storedAttribute(final StoredJson token) {
        final String kind = storedKind(token);
        final StoredJson value = token.get(0);
        final AttributeValue result = new AttributeValue();
        return switch (kind) {
            case "S" -> result.withS(storedText(value));
            case "N" -> result.withN(storedNumber(value));
            case "B" -> result.withB(ByteBuffer.wrap(storedBytes(value)));
            case "BOOL" -> result.withBOOL(storedBoolean(value));
            case "NULL" -> result.withNULL(storedBoolean(value));
            case "SS" -> result.withSS(storedList(value, DynamoDBExecutorBase::storedText));
            case "NS" -> result.withNS(storedList(value, DynamoDBExecutorBase::storedNumber));
            case "BS" -> result.withBS(storedList(value, entry -> ByteBuffer.wrap(storedBytes(entry))));
            case "L" -> result.withL(storedList(value, DynamoDBExecutor::storedAttribute));
            case "M" -> result.withM(storedMap(value, DynamoDBExecutor::storedAttribute));
            default -> throw new IllegalArgumentException("Unknown DynamoDB attribute kind: " + kind);
        };
    }

    // Carry the typed-read flag through native lists and maps. Once decoded, S and N are
    // both Strings and an invalid N would be indistinguishable from a wrapper's stored text.
    private static Object decodeAttribute(final AttributeValue x, final boolean typed, final AttributePath parent, final Type<?> target) {
        // A declared SDK slot retains the entire attribute, including an explicit NULL member.
        if (target != null && target.javaType() == AttributeValue.class) {
            return x;
        }
        if (x == null || (x.getNULL() != null && x.isNULL())) {
            return null;
        }

        final Type<?> elementType = attributeElement(target, false);
        if (x.getS() != null && (elementType != null || target != null && target.isMap()) && storedElementClass(target) == AttributeValue.class) {
            return storedAttributes(x.getS(), x, target, DynamoDBExecutor::storedAttribute);
        }
        if (elementType != null && elementType.javaType() == AttributeValue.class) {
            // Preserve the kind even when a scalar supplies a singleton collection.
            if (x.getL() != null) {
                return new ArrayList<>(x.getL());
            } else if (x.getSS() != null) {
                return decodeSetMembers(x.getSS(), AttributeValue::new);
            } else if (x.getNS() != null) {
                return decodeSetMembers(x.getNS(), n -> new AttributeValue().withN(nativeNumber(n)));
            } else if (x.getBS() != null) {
                return decodeSetMembers(x.getBS(), b -> new AttributeValue().withB(b));
            }
            return singletonList(x);
        }

        if (Strings.isNotEmpty(x.getS())) {
            return x.getS();
        } else if (Strings.isNotEmpty(x.getN())) {
            return typed ? nativeNumber(x.getN()) : x.getN();
        } else if (x.getBOOL() != null) {
            return x.getBOOL();
        } else if (x.getB() != null) {
            return x.getB();
        } else if (N.notEmpty(x.getSS())) {
            // Copy every SDK collection (here and in the empty fallbacks below): the getters return the model's own
            // mutable list/map, so handing it out let a mutated entity/map property (or a second entity mapped from
            // the same item) silently change the source item. Matches the v2 executor. Elements are kept as-is.
            return new ArrayList<>(x.getSS());
        } else if (N.notEmpty(x.getNS())) {
            return typed ? nativeNumberSet(x.getNS()) : new ArrayList<>(x.getNS());
        } else if (N.notEmpty(x.getBS())) {
            return new ArrayList<>(x.getBS());
        } else if (N.notEmpty(x.getL())) {
            final AttributePath path = new AttributePath(x, parent);
            final List<AttributeValue> attrVals = x.getL();
            final List<Object> tmp = new ArrayList<>(attrVals.size());

            for (final AttributeValue attrVal : attrVals) {
                tmp.add(decodeAttribute(attrVal, typed, path, elementType));
            }

            return tmp;
        } else if (N.notEmpty(x.getM())) {
            if (elementType != null && isSingletonMapTarget(elementType)) {
                return singletonList(decodeAttribute(x, typed, parent, elementType));
            }
            final AttributePath path = new AttributePath(x, parent);
            final Map<String, AttributeValue> attrMap = x.getM();
            if (target != null && target.isBean() && !target.isMap()) {
                // Keep the v1 ancestor path and duplicate-name check while deferring property decoding.
                final Map<String, AttributeValue> attributes = new LinkedHashMap<>(attrMap);
                if (attributes.size() != attrMap.size()) {
                    throw new IllegalArgumentException("Duplicate DynamoDB attribute name in nested bean");
                }
                return new NativeBean<>(attributes, (value, type) -> decodeAttribute(value, typed, path, attributeTarget(type)));
            }
            final Type<?> valueType = attributeElement(target, true);
            // Don't instantiate from the input map's runtime class: a caller-built AttributeValue may hold
            // an immutable map (Map.of/unmodifiableMap) that N.newMap cannot instantiate.
            // Sized for the entry count (a plain LinkedHashMap(n) is rehashed once its 0.75 load factor is exceeded).
            final Map<String, Object> tmp = N.newLinkedHashMap(attrMap.size());

            for (final Map.Entry<String, AttributeValue> entry : attrMap.entrySet()) {
                // An IdentityHashMap can supply duplicate names, including null-valued entries.
                final int size = tmp.size();
                tmp.put(entry.getKey(), decodeAttribute(entry.getValue(), typed, path, valueType));
                if (tmp.size() == size) {
                    throw new IllegalArgumentException("Duplicate DynamoDB attribute name: " + entry.getKey());
                }
            }

            return tmp;
        } else if (x.getS() != null) {
            return x.getS();
        } else if (x.getN() != null) {
            return x.getN();
        } else if (x.getSS() != null || x.getNS() != null || x.getBS() != null || x.getL() != null) {
            // Only reached when every set/list member is null or empty: a fresh empty list, not the SDK's own (see above).
            return new ArrayList<>(0);
        } else if (x.getM() != null) {
            return new LinkedHashMap<>(0);
        } else if (x.getNULL() != null) {
            return x.getNULL();
        } else {
            throw new IllegalArgumentException("Unsupported Attribute type: " + x);
        }
    }

    /**
     * Converts an {@link AttributeValue} to a Java value of the specified type.
     *
     * <p>A request for {@link AttributeValue} itself returns the original attribute even for {@code NULL}.
     * The conversions below apply to other target types.</p>
     *
     * <p>This method extracts the value from the {@code AttributeValue} based on its underlying DynamoDB type
     * and, if {@code targetClass} is provided and not already assignable, converts it to that class.
     * If the {@code AttributeValue} is {@code null} or represents a NULL value, it returns {@code null} when
     * {@code targetClass} is {@code null}, otherwise the default value for {@code targetClass}.</p>
     *
     * <p>Before target conversion, {@code SS}/{@code NS}/{@code BS} and {@code L} values are returned as a new mutable {@code ArrayList}
     * ({@code NS} elements stay number text, {@code BS} elements are the SDK's {@code ByteBuffer}s) and {@code M} as a new
     * mutable {@code LinkedHashMap}, empty ones included; the {@code AttributeValue}'s own collections are never handed out.</p>
     *
     * @param <T> the type of the value to convert to
     * @param x the {@code AttributeValue} to convert, can be {@code null}
     * @param targetClass the class of the target value, can be {@code null}
     * @return the original attribute for an {@link AttributeValue} target, otherwise the converted value
     *         or the target's default for a missing or {@code NULL} attribute
     * @throws IllegalArgumentException if the type is unsupported or the value contains a cycle or duplicate map names
     * @throws RuntimeException if the decoded attribute cannot be converted to {@code targetClass}
     */
    static <T> T toValue(final AttributeValue x, final Class<T> targetClass) throws IllegalArgumentException, RuntimeException {
        if (targetClass == AttributeValue.class) {
            return targetClass.cast(x);
        }

        // An array row's component may itself be an array, a bound collection or a bean.
        final Object value = targetClass == null || targetClass == Object.class ? decodeAttribute(x, targetClass != null)
                : ITEM_DECODER.property().apply(x, N.typeOf(targetClass));
        return attributeValue(value, targetClass);
    }

    /**
     * Converts a map of table items (from batch operations) to entities of the specified type.
     * This method is typically used internally to process batch get results.
     *
     * @param <T> the target entity type
     * @param tableItems map of table names to lists of items (AttributeValue maps)
     * @param targetClass entity class (built as described on {@link #toEntity(Map, Class)}), a {@code Map} class, an object array
     *                    class, a {@code Collection} class, or a single-value type for single-column rows; must not be {@code null}
     * @return map of table names to lists of converted entities
     * @throws IllegalArgumentException if {@code targetClass} is null, or an item cannot be
     *         converted to {@code targetClass}
     * @throws RuntimeException if an attribute cannot be converted to the requested Java type, or the target bean or container cannot be constructed or
     *         populated
     */
    static <T> Map<String, List<T>> toEntities(final Map<String, List<Map<String, AttributeValue>>> tableItems, final Class<T> targetClass)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        final Map<String, List<T>> tableEntities = N.newLinkedHashMap(N.size(tableItems));

        if (N.notEmpty(tableItems)) {
            final Function<Map<String, AttributeValue>, T> mapper = createRowMapper(targetClass);

            for (final Map.Entry<String, List<Map<String, AttributeValue>>> entry : tableItems.entrySet()) {
                tableEntities.put(entry.getKey(), mapRows(entry.getValue(), 0, Integer.MAX_VALUE, mapper));
            }
        }

        return tableEntities;
    }

    /**
     * Converts a QueryResult to a list of entities of the specified type.
     *
     * <p>This method extracts items only from the supplied {@code queryResult} and converts
     * them to {@code targetClass}. It does <i>not</i> follow {@code LastEvaluatedKey} —
     * for transparent pagination across pages use {@link #list(QueryRequest, Class)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * QueryResult result = dynamoDBClient.query(queryRequest);
     * List<User> users = DynamoDBExecutor.toList(result, User.class);
     * }</pre>
     *
     * @param <T> the target entity type
     * @param queryResult the QueryResult from a DynamoDB query operation; may be {@code null}. Its items must be non-null
     *                    maps, as the service returns them: a hand-built result holding a {@code null} item is not supported
     *                    (the SDK v1 result keeps such a null; bean and {@code Map} rows map it to a {@code null} row, every other
     *                    row type fails with {@code NullPointerException})
     * @param targetClass entity class (built as described on {@link #toEntity(Map, Class)}), a {@code Map} class, an object array
     *                    class, a {@code Collection} class, or a single-value type for single-column rows
     * @return list of converted entities from this response page only; empty when the response is
     *         {@code null} or has no items
     * @throws IllegalArgumentException if {@code targetClass} is null, or a selected row cannot be converted to {@code targetClass}
     * @throws RuntimeException if an attribute cannot be converted to the requested Java type, or the target bean or container cannot be constructed or
     *         populated
     */
    public static <T> List<T> toList(final QueryResult queryResult, final Class<T> targetClass) throws IllegalArgumentException, RuntimeException {
        return toList(queryResult, 0, Integer.MAX_VALUE, targetClass);
    }

    /**
     * Converts a QueryResult to a list of entities with offset and count limits.
     * This method provides pagination support for query results.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * QueryResult result = dynamoDBClient.query(queryRequest);
     * // Get items 10-19 (skip first 10, take next 10)
     * List<User> users = DynamoDBExecutor.toList(result, 10, 10, User.class);
     *
     * // A null response is treated like a response with no items
     * List<User> none = DynamoDBExecutor.toList((QueryResult) null, 0, 10, User.class);
     * }</pre>
     *
     * @param <T> the target entity type
     * @param queryResult the QueryResult from a DynamoDB query operation; may be {@code null}. Its items must be non-null
     *                    maps, as the service returns them: a hand-built result holding a {@code null} item is not supported
     *                    (the SDK v1 result keeps such a null; bean and {@code Map} rows map it to a {@code null} row, every other
     *                    row type fails with {@code NullPointerException})
     * @param offset number of items to skip from the beginning
     * @param count maximum number of items to return
     * @param targetClass entity class (built as described on {@link #toEntity(Map, Class)}), a {@code Map} class, an object array
     *                    class, a {@code Collection} class, or a single-value type for single-column rows
     * @return list of converted entities within the specified range
     * @throws IllegalArgumentException if offset or count is negative, or {@code targetClass} is null, or a selected row cannot be
     *         converted to {@code targetClass}
     * @throws RuntimeException if an attribute cannot be converted to the requested Java type, or the target bean or container cannot be constructed or
     *         populated
     */
    public static <T> List<T> toList(final QueryResult queryResult, final int offset, final int count, final Class<T> targetClass)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgument(offset >= 0 && count >= 0, "'offset' and 'count' can't be negative: %s, %s", offset, count);
        N.checkArgNotNull(targetClass, cs.targetClass);

        if (queryResult == null) {
            return new ArrayList<>(0);
        }

        return toList(queryResult.getItems(), offset, count, targetClass);
    }

    /**
     * Converts a ScanResult to a list of entities of the specified type.
     *
     * <p>This method extracts items only from the supplied {@code scanResult} and converts
     * them to {@code targetClass}. It does <i>not</i> follow {@code LastEvaluatedKey} —
     * use the streaming {@code scan(...)} overloads when you need every matching item.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ScanResult result = dynamoDBClient.scan(scanRequest);
     * List<Product> products = DynamoDBExecutor.toList(result, Product.class);
     * }</pre>
     *
     * @param <T> the target entity type
     * @param scanResult the ScanResult from a DynamoDB scan operation; may be {@code null}. Its items must be non-null
     *                   maps, as the service returns them: a hand-built result holding a {@code null} item is not supported
     *                   (the SDK v1 result keeps such a null; bean and {@code Map} rows map it to a {@code null} row, every other
     *                   row type fails with {@code NullPointerException})
     * @param targetClass entity class (built as described on {@link #toEntity(Map, Class)}), a {@code Map} class, an object array
     *                    class, a {@code Collection} class, or a single-value type for single-column rows
     * @return list of converted entities from this response page only; empty when the response is
     *         {@code null} or has no items
     * @throws IllegalArgumentException if {@code targetClass} is null, or a selected row cannot be converted to {@code targetClass}
     * @throws RuntimeException if an attribute cannot be converted to the requested Java type, or the target bean or container cannot be constructed or
     *         populated
     */
    public static <T> List<T> toList(final ScanResult scanResult, final Class<T> targetClass) throws IllegalArgumentException, RuntimeException {
        return toList(scanResult, 0, Integer.MAX_VALUE, targetClass);
    }

    /**
     * Converts a ScanResult to a list of entities with offset and count limits.
     * This method provides pagination support for scan results.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ScanResult result = dynamoDBClient.scan(scanRequest);
     * // Get items 20-39 (skip first 20, take next 20)
     * List<Product> products = DynamoDBExecutor.toList(result, 20, 20, Product.class);
     *
     * // A null response is treated like a response with no items
     * List<Product> none = DynamoDBExecutor.toList((ScanResult) null, 0, 20, Product.class);
     * }</pre>
     *
     * @param <T> the target entity type
     * @param scanResult the ScanResult from a DynamoDB scan operation; may be {@code null}. Its items must be non-null
     *                   maps, as the service returns them: a hand-built result holding a {@code null} item is not supported
     *                   (the SDK v1 result keeps such a null; bean and {@code Map} rows map it to a {@code null} row, every other
     *                   row type fails with {@code NullPointerException})
     * @param offset number of items to skip from the beginning
     * @param count maximum number of items to return
     * @param targetClass entity class (built as described on {@link #toEntity(Map, Class)}), a {@code Map} class, an object array
     *                    class, a {@code Collection} class, or a single-value type for single-column rows
     * @return list of converted entities within the specified range
     * @throws IllegalArgumentException if offset or count is negative, or {@code targetClass} is null, or a selected row cannot be
     *         converted to {@code targetClass}
     * @throws RuntimeException if an attribute cannot be converted to the requested Java type, or the target bean or container cannot be constructed or
     *         populated
     */
    public static <T> List<T> toList(final ScanResult scanResult, final int offset, final int count, final Class<T> targetClass)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgument(offset >= 0 && count >= 0, "'offset' and 'count' can't be negative: %s, %s", offset, count);
        N.checkArgNotNull(targetClass, cs.targetClass);

        if (scanResult == null) {
            return new ArrayList<>(0);
        }

        return toList(scanResult.getItems(), offset, count, targetClass);
    }

    /**
     * Converts a list of DynamoDB items to a list of values of the specified type.
     *
     * @param <T> the target entity type
     * @param items list of DynamoDB items as AttributeValue maps
     * @param targetClass entity class (built as described on {@link #toEntity(Map, Class)}), a {@code Map} class, an object array
     *                    class, a {@code Collection} class, or a single-value type for single-column rows
     * @return list of converted values
     * @throws IllegalArgumentException if {@code targetClass} is null, or an item cannot be converted to {@code targetClass}
     * @throws RuntimeException if an attribute cannot be converted to the requested Java type, or the target bean or container cannot be constructed or
     *         populated
     */
    static <T> List<T> toList(final List<Map<String, AttributeValue>> items, final Class<T> targetClass) throws IllegalArgumentException, RuntimeException {
        return toList(items, 0, Integer.MAX_VALUE, targetClass);
    }

    /**
     * Converts a list of DynamoDB items to a list of values of the specified type,
     * with offset and count limits.
     *
     * @param <T> the target entity type
     * @param items list of DynamoDB items as AttributeValue maps
     * @param offset number of items to skip
     * @param count maximum number of items to convert
     * @param targetClass entity class (built as described on {@link #toEntity(Map, Class)}), a {@code Map} class, an object array
     *                    class, a {@code Collection} class, or a single-value type for single-column rows
     * @return list of converted values within the specified range
     * @throws IllegalArgumentException if {@code offset} or {@code count} is negative, {@code targetClass} is null, or a selected
     *         item cannot be converted to {@code targetClass}
     * @throws RuntimeException if an attribute cannot be converted to the requested Java type, or the target bean or container cannot be constructed or
     *         populated
     */
    static <T> List<T> toList(final List<Map<String, AttributeValue>> items, final int offset, final int count, final Class<T> targetClass)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgument(offset >= 0 && count >= 0, "'offset' and 'count' can't be negative: %s, %s", offset, count);

        return mapRows(items, offset, count, createRowMapper(targetClass));
    }

    /**
     * Extracts data from a QueryResult into a Dataset for tabular operations.
     * Datasets provide column-oriented data manipulation capabilities.
     *
     * <p><b>Single page only:</b> This method operates exclusively on the items already in the
     * supplied {@code queryResult}. It does <i>not</i> follow {@code LastEvaluatedKey} or fetch
     * subsequent pages — use {@link #query(QueryRequest)} for transparent pagination.</p>
     *
     * <p>The columns are the attribute names of the items in order of first appearance; an item lacking an attribute gets
     * {@code null} there, so an item without any attribute becomes a row of {@code null}s ({@link #toList(QueryResult, Class)}
     * converts such an item by itself, for example into an empty {@code Map}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * QueryResult result = dynamoDBClient.query(queryRequest);
     * Dataset dataset = DynamoDBExecutor.extractData(result);
     * dataset.println();   // Print as table
     * }</pre>
     *
     * @param queryResult the QueryResult to extract data from. Must not be {@code null}; its items must be non-null maps,
     *                    as the service returns them (a hand-built result holding a {@code null} item fails with {@code NullPointerException}).
     * @return a Dataset containing the items from this single response page in tabular format;
     *         empty when the response carries no items, and also when none of its items has any attribute, because a Dataset
     *         without columns has no rows
     * @throws IllegalArgumentException if {@code queryResult} is {@code null}, or an attribute value has no supported DynamoDB type
     */
    public static Dataset extractData(final QueryResult queryResult) throws IllegalArgumentException {
        return extractData(queryResult, 0, Integer.MAX_VALUE);
    }

    /**
     * Extracts data from a QueryResult into a Dataset with pagination.
     * Provides control over which items to include in the Dataset.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * QueryResult result = dynamoDBClient.query(queryRequest);
     * // Extract items 5-14 (skip first 5, take next 10)
     * Dataset dataset = DynamoDBExecutor.extractData(result, 5, 10);
     * }</pre>
     *
     * @param queryResult the QueryResult to extract data from. Must not be {@code null}; its items must be non-null maps,
     *                    as the service returns them (a hand-built result holding a {@code null} item fails with {@code NullPointerException}).
     * @param offset number of items to skip from the beginning
     * @param count maximum number of items to include
     * @return a Dataset containing the specified range of results; empty also when none of the selected items has any attribute,
     *         because a Dataset without columns has no rows
     * @throws IllegalArgumentException if {@code queryResult} is {@code null}, if offset or count is negative, or a selected attribute
     *         value has no supported DynamoDB type
     */
    public static Dataset extractData(final QueryResult queryResult, final int offset, final int count) throws IllegalArgumentException {
        N.checkArgNotNull(queryResult, cs.queryResult);

        return extractData(queryResult.getItems(), offset, count);
    }

    /**
     * Extracts data from a ScanResult into a Dataset for tabular operations.
     * Datasets provide SQL-like operations and easy data export capabilities.
     *
     * <p><b>Single page only:</b> This method operates exclusively on the items already in the
     * supplied {@code scanResult}. It does <i>not</i> follow {@code LastEvaluatedKey} or fetch
     * subsequent pages — use {@link #scan(ScanRequest)} (which streams with automatic pagination)
     * if you need every matching item.</p>
     *
     * <p>The columns are the attribute names of the items in order of first appearance; an item lacking an attribute gets
     * {@code null} there, so an item without any attribute becomes a row of {@code null}s ({@link #toList(ScanResult, Class)}
     * converts such an item by itself, for example into an empty {@code Map}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ScanResult result = dynamoDBClient.scan(scanRequest);
     * Dataset dataset = DynamoDBExecutor.extractData(result);
     * dataset.toCsv(new File("data.csv"));
     * }</pre>
     *
     * @param scanResult the ScanResult to extract data from. Must not be {@code null}; its items must be non-null maps,
     *                   as the service returns them (a hand-built result holding a {@code null} item fails with {@code NullPointerException}).
     * @return a Dataset containing the items from this single response page in tabular format;
     *         empty when the response carries no items, and also when none of its items has any attribute, because a Dataset
     *         without columns has no rows
     * @throws IllegalArgumentException if {@code scanResult} is {@code null}, or an attribute value has no supported DynamoDB type
     */
    public static Dataset extractData(final ScanResult scanResult) throws IllegalArgumentException {
        return extractData(scanResult, 0, Integer.MAX_VALUE);
    }

    /**
     * Extracts data from a ScanResult into a Dataset with pagination.
     * Provides control over which items to include in the Dataset.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ScanResult result = dynamoDBClient.scan(scanRequest);
     * // Extract first 100 items only
     * Dataset dataset = DynamoDBExecutor.extractData(result, 0, 100);
     * }</pre>
     *
     * @param scanResult the ScanResult to extract data from. Must not be {@code null}; its items must be non-null maps,
     *                   as the service returns them (a hand-built result holding a {@code null} item fails with {@code NullPointerException}).
     * @param offset number of items to skip from the beginning
     * @param count maximum number of items to include
     * @return a Dataset containing the specified range of results; empty also when none of the selected items has any attribute,
     *         because a Dataset without columns has no rows
     * @throws IllegalArgumentException if {@code scanResult} is {@code null}, if offset or count is negative, or a selected attribute
     *         value has no supported DynamoDB type
     */
    public static Dataset extractData(final ScanResult scanResult, final int offset, final int count) throws IllegalArgumentException {
        N.checkArgNotNull(scanResult, cs.scanResult);

        return extractData(scanResult.getItems(), offset, count);
    }

    /**
     * Builds a {@link Dataset} over a {@code [offset, offset + count)} slice of {@code items}.
     *
     * <p>Columns are the union of all attribute names that appear in the selected slice, in
     * first-seen order. Missing attributes yield a {@code null} cell. When no selected item has any
     * attribute the result is empty, because a Dataset without columns has no rows.</p>
     *
     * @param items the source rows (may be {@code null} or empty)
     * @param offset zero-based index of the first row to include; must be {@code >= 0}
     * @param count maximum number of rows to include; must be {@code >= 0}
     * @return a Dataset over the selected slice, or an empty Dataset when {@code items} is empty,
     *         {@code count == 0}, or {@code offset} is past the end
     * @throws IllegalArgumentException if {@code offset} or {@code count} is negative, or a selected attribute value has no supported
     *         DynamoDB type
     */
    static Dataset extractData(final List<Map<String, AttributeValue>> items, final int offset, final int count) throws IllegalArgumentException {
        final ItemColumns<AttributeValue> columns = new ItemColumns<>(DynamoDBExecutor::toValue);
        columns.addRows(items, offset, count);
        return columns.finish();
    }

    /**
     * Retrieves a single item from DynamoDB table using the specified primary key.
     *
     * <p>This method performs a GetItem operation with eventually consistent reads by default.
     * The returned item is automatically converted from DynamoDB AttributeValues to a Map
     * of Java objects for easy manipulation.</p>
     *
     * <p><b>Read Consistency:</b> Uses eventually consistent reads by default, which provides
     * better performance and lower cost but may not reflect the most recent write operations.
     * Use {@link #getItem(String, Map, Boolean)} with consistentRead=true for strong consistency.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> key = asKey("userId", "user123");
     * Map<String, Object> item = executor.getItem("Users", key);
     * if (item != null) {
     *     String name = (String) item.get("name");
     *     int age = Integer.parseInt((String) item.get("age")); // numbers are returned as Strings
     * }
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param key the primary key of the item to retrieve. Must not be null or empty.
     * @return a Map containing the item attributes, or null if item doesn't exist
     * @throws AmazonClientException if the request is rejected by the underlying DynamoDB client (for example, when tableName or key is null or
     *         invalid)
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     * @see #getItem(String, Map, Boolean)
     * @see #getItem(String, Map, Class)
     */
    public Map<String, Object> getItem(final String tableName, final Map<String, AttributeValue> key) throws AmazonClientException, RuntimeException {
        if (logger.isDebugEnabled()) {
            logger.debug("getItem on table: {}", tableName);
        }

        return getItem(tableName, key, PROP_MAP_TYPE);
    }

    /**
     * Retrieves a single item from DynamoDB table with specified read consistency.
     *
     * <p>This method performs a GetItem operation with configurable read consistency.
     * Strong consistent reads ensure you get the most up-to-date data but consume more
     * read capacity and have higher latency than eventually consistent reads.</p>
     *
     * <p><b>Read Consistency Options ({@code Boolean} — three-valued):</b></p>
     * <ul>
     * <li>{@code null} &mdash; <em>not set</em> on the request; DynamoDB applies its default
     *     (eventually consistent reads)</li>
     * <li>{@link Boolean#FALSE} &mdash; explicit eventually-consistent read</li>
     * <li>{@link Boolean#TRUE} &mdash; strongly-consistent read; sees every prior committed write
     *     but doubles the consumed read-capacity cost and has higher latency</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> key = asKey("userId", "user123");
     * Map<String, Object> item = executor.getItem("Users", key, true);   // Strong consistency
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param key the primary key of the item to retrieve. Must not be null or empty.
     * @param consistentRead {@link Boolean#TRUE} for strongly-consistent reads;
     *                       {@link Boolean#FALSE} or {@code null} for eventually-consistent reads
     * @return a Map containing the item attributes, or null if item doesn't exist
     * @throws AmazonClientException if the request is rejected by the underlying DynamoDB client (for example, when tableName or key is null or
     *         invalid)
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     * @see #getItem(String, Map)
     */
    public Map<String, Object> getItem(final String tableName, final Map<String, AttributeValue> key, final Boolean consistentRead)
            throws AmazonClientException, RuntimeException {
        return getItem(tableName, key, consistentRead, PROP_MAP_TYPE);
    }

    /**
     * Retrieves a single item using a fully configured GetItemRequest.
     * This method provides maximum flexibility for GetItem operations.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * GetItemRequest request = new GetItemRequest()
     *     .withTableName("Users")
     *     .withKey(asKey("userId", "user123"))
     *     .withConsistentRead(true)
     *     .withProjectionExpression("userId, #name, email")
     *     .withExpressionAttributeNames(Map.of("#name", "name"));
     * Map<String, Object> item = executor.getItem(request);
     * }</pre>
     *
     * @param getItemRequest the complete request with all parameters. Must not be {@code null}.
     * @return a Map containing the item attributes, or null if item doesn't exist
     * @throws IllegalArgumentException if {@code getItemRequest} is null
     * @throws AmazonClientException if the SDK cannot send the getItem request or DynamoDB rejects it because of credentials, table/key data,
     *         conditions, or service limits
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     */
    public Map<String, Object> getItem(final GetItemRequest getItemRequest) throws IllegalArgumentException, AmazonClientException, RuntimeException {
        return getItem(getItemRequest, PROP_MAP_TYPE);
    }

    /**
     * Retrieves a single item from DynamoDB table and converts it to the specified type.
     *
     * <p>This method performs a GetItem operation with eventually consistent reads and automatically
     * converts the result to the specified target class. The conversion supports entity classes
     * with getter/setter methods, Maps, Collections, arrays, and primitive types.</p>
     *
     * <p><b>Supported Target Types:</b></p>
     * <ul>
     * <li><b>Entity Classes:</b> POJOs with getter/setter methods (automatic mapping), records, and builder-based or other
     *     immutable beans (built as described on {@link #toEntity(Map, Class)})</li>
     * <li><b>Map Types:</b> Map&lt;String, Object&gt;, LinkedHashMap, etc.</li>
     * <li><b>Collection Types:</b> List, Set, etc. (values from all attributes)</li>
     * <li><b>Array Types:</b> Object[], String[], etc.</li>
     * <li><b>Primitive Types:</b> For single-attribute results</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Entity mapping
     * Map<String, AttributeValue> key = asKey("userId", "user123");
     * User user = executor.getItem("Users", key, User.class);
     *
     * // Map result
     * Map<String, Object> userMap = executor.getItem("Users", key, Map.class);
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param tableName the name of the DynamoDB table; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param key the primary key of the item to retrieve. Must not be null or empty.
     * @param targetClass the class to convert the result to. Must not be null.
     * @return an instance of targetClass containing the item data; if the item doesn't exist, the default value of
     *         {@code targetClass}: {@code null} for entity, {@code Map}, collection, array, and most scalar types, the primitive
     *         default (e.g. {@code 0} or {@code false}) for a primitive, an empty {@code Optional}, {@code OptionalInt} (and the
     *         like) or {@code Nullable} for those wrapper types, and a {@code Holder} of {@code null} for {@link Holder}
     * @throws IllegalArgumentException if targetClass is null or unsupported
     * @throws AmazonClientException if the request is rejected by the underlying DynamoDB client (for example, when tableName or key is null or
     *         invalid)
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     * @see #getItem(String, Map, Boolean, Class)
     */
    public <T> T getItem(final String tableName, final Map<String, AttributeValue> key, final Class<T> targetClass)
            throws IllegalArgumentException, AmazonClientException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return readRow(itemOf(dynamoDBClient.getItem(tableName, key)), targetClass);
    }

    /**
     * Retrieves a single item from DynamoDB table with specified consistency and converts it to the target type.
     *
     * <p>This method combines the flexibility of configurable read consistency with automatic type conversion.
     * It's the most comprehensive getItem method, providing full control over both consistency model and
     * result type conversion.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> key = asKey("userId", "user123");
     * User user = executor.getItem("Users", key, true, User.class);   // Strong consistency + entity mapping
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param tableName the name of the DynamoDB table; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param key the primary key of the item to retrieve. Must not be null or empty.
     * @param consistentRead true for strongly consistent reads, false/null for eventually consistent reads
     * @param targetClass the class to convert the result to. Must not be null.
     * @return an instance of targetClass containing the item data; if the item doesn't exist, the default value of
     *         {@code targetClass}: {@code null} for entity, {@code Map}, collection, array, and most scalar types, the primitive
     *         default (e.g. {@code 0} or {@code false}) for a primitive, an empty {@code Optional}, {@code OptionalInt} (and the
     *         like) or {@code Nullable} for those wrapper types, and a {@code Holder} of {@code null} for {@link Holder}
     * @throws IllegalArgumentException if targetClass is null or unsupported
     * @throws AmazonClientException if the request is rejected by the underlying DynamoDB client (for example, when tableName or key is null or
     *         invalid)
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     */
    public <T> T getItem(final String tableName, final Map<String, AttributeValue> key, final Boolean consistentRead, final Class<T> targetClass)
            throws IllegalArgumentException, AmazonClientException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return readRow(itemOf(dynamoDBClient.getItem(tableName, key, consistentRead)), targetClass);
    }

    /**
     * Retrieves a single item using a GetItemRequest and converts it to the specified type.
     * This method combines the flexibility of a complete request with automatic type conversion.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * GetItemRequest request = new GetItemRequest()
     *     .withTableName("Users")
     *     .withKey(asKey("userId", "user123"));
     * User user = executor.getItem(request, User.class);
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param getItemRequest the complete request with all parameters. Must not be {@code null}.
     * @param targetClass the class to convert the result to. Must not be {@code null}.
     *                    {@link AttributeValue} requests the original attribute of a single-column result.
     * @return an instance of targetClass containing the item data; if the item doesn't exist, the default value of
     *         {@code targetClass}: {@code null} for entity, {@code Map}, collection, array, and most scalar types, the primitive
     *         default (e.g. {@code 0} or {@code false}) for a primitive, an empty {@code Optional}, {@code OptionalInt} (and the
     *         like) or {@code Nullable} for those wrapper types, and a {@code Holder} of {@code null} for {@link Holder}
     * @throws IllegalArgumentException if getItemRequest or targetClass is null, or targetClass is unsupported
     * @throws AmazonClientException if the SDK cannot send the getItem request or DynamoDB rejects it because of credentials, table/key data,
     *         conditions, or service limits
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     */
    public <T> T getItem(final GetItemRequest getItemRequest, final Class<T> targetClass)
            throws IllegalArgumentException, AmazonClientException, RuntimeException {
        N.checkArgNotNull(getItemRequest, cs.getItemRequest);
        N.checkArgNotNull(targetClass, cs.targetClass);

        return readRow(itemOf(dynamoDBClient.getItem(getItemRequest)), targetClass);
    }

    /**
     * Retrieves multiple items from one or more DynamoDB tables in a single batch operation.
     *
     * <p>This method performs a BatchGetItem operation to efficiently retrieve multiple items.
     * DynamoDB batch operations can retrieve up to 100 items and consume up to 16 MB of data.
     * If the request exceeds these limits, you'll need to make multiple batch calls.</p>
     *
     * <p><b>Batch Operation Limits:</b></p>
     * <ul>
     * <li>Maximum 100 items per batch request</li>
     * <li>Maximum 16 MB total response size</li>
     * <li>Items can span multiple tables</li>
     * </ul>
     *
     * <p><b>Unprocessed items:</b> If DynamoDB cannot process every key (for example due to size
     * limits or throughput throttling) the remaining keys are reported by
     * {@code BatchGetItemResult.getUnprocessedKeys()}. <em>This method does not auto-retry them</em>;
     * because it returns only the responses map, any unprocessed keys are silently dropped — as does
     * every {@code batchGetItem} overload on this executor. Call the underlying client directly
     * ({@code dynamoDBClient().batchGetItem(request)}) when you need to detect and re-issue
     * unprocessed keys with exponential back-off.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, KeysAndAttributes> requestItems = new HashMap<>();
     *
     * // Request multiple users
     * List<Map<String, AttributeValue>> userKeys = Arrays.asList(
     *     asKey("userId", "user1"),
     *     asKey("userId", "user2")
     * );
     * requestItems.put("Users", new KeysAndAttributes().withKeys(userKeys));
     *
     * Map<String, List<Map<String, Object>>> results = executor.batchGetItem(requestItems);
     * List<Map<String, Object>> users = results.getOrDefault("Users", List.of());
     * }</pre>
     *
     * @param requestItems a map of table names to KeysAndAttributes specifying which items to retrieve. Must not be null.
     * @return a map of table names to lists of retrieved items, never null. Unprocessed keys are not included.
     * @throws AmazonClientException if the request is rejected by the underlying DynamoDB client (for example, when requestItems is null or
     *         invalid)
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     * @see #batchGetItem(Map, String)
     * @see #batchGetItem(Map, Class)
     */
    public Map<String, List<Map<String, Object>>> batchGetItem(final Map<String, KeysAndAttributes> requestItems)
            throws AmazonClientException, RuntimeException {
        return batchGetItem(requestItems, PROP_MAP_TYPE);
    }

    /**
     * Retrieves multiple items from DynamoDB tables, forwarding {@code returnConsumedCapacity} to the
     * service. This overload still returns only the per-table item lists; consumed-capacity details
     * from the service response are not exposed. To inspect capacity, call
     * {@code dynamoDBClient().batchGetItem(...)} directly.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, KeysAndAttributes> requestItems = createRequestItems();
     * Map<String, List<Map<String, Object>>> results =
     *     executor.batchGetItem(requestItems, "TOTAL");
     * // results contains only retrieved items; capacity is not available on this return value
     * }</pre>
     *
     * @param requestItems a map of table names to KeysAndAttributes specifying which items to retrieve
     * @param returnConsumedCapacity "NONE", "TOTAL", or "INDEXES" forwarded to the service (not returned here)
     * @return a map of table names to lists of retrieved items
     * @throws AmazonClientException if the request is rejected by the underlying DynamoDB client (for example, when requestItems is null or
     *         invalid)
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     */
    public Map<String, List<Map<String, Object>>> batchGetItem(final Map<String, KeysAndAttributes> requestItems, final String returnConsumedCapacity)
            throws AmazonClientException, RuntimeException {
        return batchGetItem(requestItems, returnConsumedCapacity, PROP_MAP_TYPE);
    }

    /**
     * Retrieves multiple items using a fully configured BatchGetItemRequest.
     * This method provides complete control over batch get operations.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * BatchGetItemRequest request = new BatchGetItemRequest()
     *     .withRequestItems(requestItems);
     * Map<String, List<Map<String, Object>>> results = executor.batchGetItem(request);
     * }</pre>
     *
     * @param batchGetItemRequest the complete batch get request. Must not be {@code null}.
     * @return a map of table names to lists of retrieved items
     * @throws IllegalArgumentException if batchGetItemRequest is null
     * @throws AmazonClientException if the SDK cannot send the batchGetItem request or DynamoDB rejects it because of credentials, table/key
     *         data, conditions, or service limits
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     */
    public Map<String, List<Map<String, Object>>> batchGetItem(final BatchGetItemRequest batchGetItemRequest)
            throws IllegalArgumentException, AmazonClientException, RuntimeException {
        return batchGetItem(batchGetItemRequest, PROP_MAP_TYPE);
    }

    /**
     * Retrieves multiple items from DynamoDB tables and converts them to the specified type.
     *
     * <p>This method combines the efficiency of batch operations with automatic type conversion.
     * All retrieved items are converted to the specified target class using the same mapping
     * rules as single-item operations.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, KeysAndAttributes> requestItems = new HashMap<>();
     * List<Map<String, AttributeValue>> keys = Arrays.asList(
     *     asKey("userId", "user1"),
     *     asKey("userId", "user2")
     * );
     * requestItems.put("Users", new KeysAndAttributes().withKeys(keys));
     *
     * Map<String, List<User>> results = executor.batchGetItem(requestItems, User.class);
     * List<User> users = results.getOrDefault("Users", List.of());
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param requestItems a map of table names to KeysAndAttributes specifying which items to retrieve. Must not be null.
     * @param targetClass the class to convert retrieved items to. Must not be null.
     * @return a map of table names to lists of converted items, never null
     * @throws IllegalArgumentException if targetClass is null or unsupported
     * @throws AmazonClientException if the request is rejected by the underlying DynamoDB client (for example, when requestItems is null or
     *         invalid)
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     */
    public <T> Map<String, List<T>> batchGetItem(final Map<String, KeysAndAttributes> requestItems, final Class<T> targetClass)
            throws IllegalArgumentException, AmazonClientException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return toEntities(responsesOf(dynamoDBClient.batchGetItem(requestItems)), targetClass);
    }

    /**
     * Retrieves multiple items with automatic type conversion, forwarding
     * {@code returnConsumedCapacity} to the service. The return value is only the converted
     * per-table item lists; capacity metrics are not exposed on this API.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, KeysAndAttributes> requestItems = createRequestItems();
     * Map<String, List<User>> results =
     *     executor.batchGetItem(requestItems, "TOTAL", User.class);
     * // results contains only converted items; capacity is not available on this return value
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param requestItems a map of table names to KeysAndAttributes. Must not be {@code null}.
     * @param returnConsumedCapacity "NONE", "TOTAL", or "INDEXES" forwarded to the service (not returned here)
     * @param targetClass the class to convert retrieved items to. Must not be {@code null}.
     * @return a map of table names to lists of converted items
     * @throws IllegalArgumentException if targetClass is null or unsupported
     * @throws AmazonClientException if the request is rejected by the underlying DynamoDB client (for example, when requestItems is null or
     *         invalid)
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     */
    public <T> Map<String, List<T>> batchGetItem(final Map<String, KeysAndAttributes> requestItems, final String returnConsumedCapacity,
            final Class<T> targetClass) throws IllegalArgumentException, AmazonClientException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return toEntities(responsesOf(dynamoDBClient.batchGetItem(requestItems, returnConsumedCapacity)), targetClass);
    }

    /**
     * Retrieves multiple items using a BatchGetItemRequest and converts them to the specified type.
     * This method provides complete control with automatic type conversion.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * BatchGetItemRequest request = new BatchGetItemRequest()
     *     .withRequestItems(requestItems);
     * Map<String, List<User>> results = executor.batchGetItem(request, User.class);
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param batchGetItemRequest the complete batch get request. Must not be {@code null}.
     * @param targetClass the class to convert retrieved items to. Must not be {@code null}.
     * @return a map of table names to lists of converted items
     * @throws IllegalArgumentException if batchGetItemRequest or targetClass is null, or targetClass is unsupported
     * @throws AmazonClientException if the SDK cannot send the batchGetItem request or DynamoDB rejects it because of credentials, table/key
     *         data, conditions, or service limits
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     */
    public <T> Map<String, List<T>> batchGetItem(final BatchGetItemRequest batchGetItemRequest, final Class<T> targetClass)
            throws IllegalArgumentException, AmazonClientException, RuntimeException {
        N.checkArgNotNull(batchGetItemRequest, cs.batchGetItemRequest);
        N.checkArgNotNull(targetClass, cs.targetClass);

        return toEntities(responsesOf(dynamoDBClient.batchGetItem(batchGetItemRequest)), targetClass);
    }

    /**
     * Inserts or replaces an item in the specified DynamoDB table.
     *
     * <p>This method performs a PutItem operation which creates a new item or completely replaces
     * an existing item with the same primary key. All attributes in the existing item are replaced.
     * To update only specific attributes while preserving others, use {@link #updateItem} instead.</p>
     *
     * <p><strong>Important:</strong> PutItem is an atomic operation that either succeeds or fails
     * completely. If an item with the same primary key already exists, it will be overwritten.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> item = asItem(
     *     "userId", "user123",
     *     "name", "John Doe",
     *     "email", "john@example.com",
     *     "createdAt", System.currentTimeMillis()
     * );
     *
     * PutItemResult result = executor.putItem("Users", item);
     * // result.getConsumedCapacity() is null: this overload does not request consumed capacity
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param item the item to put, as a map of attribute names to AttributeValues. Must not be {@code null}.
     * @return a {@link PutItemResult} containing operation metadata (consumed capacity is not requested by this overload;
     *         use {@link #putItem(PutItemRequest)} with {@code ReturnConsumedCapacity} to obtain it)
     * @throws AmazonClientException if the request is rejected by the underlying DynamoDB client (for example, when tableName or item is null or
     *         invalid)
     * @see #putItem(String, Map, String)
     * @see #updateItem
     */
    public PutItemResult putItem(final String tableName, final Map<String, AttributeValue> item) throws AmazonClientException {
        if (logger.isDebugEnabled()) {
            logger.debug("putItem on table: {}", tableName);
        }

        return dynamoDBClient.putItem(tableName, item);
    }

    /**
     * Inserts or replaces an item in DynamoDB table with return value options.
     *
     * <p>This method performs a PutItem operation with the ability to return information
     * about the item that was replaced. This is useful for auditing or when you need to
     * know what data was overwritten.</p>
     *
     * <p><strong>Return Values Options:</strong></p>
     * <ul>
     * <li><strong>NONE:</strong> Nothing is returned (default)</li>
     * <li><strong>ALL_OLD:</strong> Returns all attributes of the replaced item</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> item = asItem(
     *     "userId", "user123",
     *     "name", "Jane Doe",
     *     "updatedAt", Instant.now().toEpochMilli()
     * );
     *
     * PutItemResult result = executor.putItem("Users", item, "ALL_OLD");
     * Map<String, AttributeValue> oldItem = result.getAttributes();
     * if (oldItem != null) {
     *     System.out.println("Replaced item: " + oldItem);
     * }
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param item the item to put, as a map of attribute names to AttributeValues. Must not be {@code null}.
     * @param returnValues specifies what to return: "NONE" or "ALL_OLD"
     * @return a {@link PutItemResult} containing operation metadata and optionally the replaced item
     * @throws AmazonClientException if the request is rejected by the underlying DynamoDB client (for example, when tableName or item is null or
     *         invalid)
     * @see com.amazonaws.services.dynamodbv2.model.ReturnValue
     */
    public PutItemResult putItem(final String tableName, final Map<String, AttributeValue> item, final String returnValues) throws AmazonClientException {
        return dynamoDBClient.putItem(tableName, item, returnValues);
    }

    /**
     * Inserts or replaces an item using a fully configured PutItemRequest.
     *
     * <p>This method provides complete control over the PutItem operation, allowing you to
     * specify conditional expressions, return values, consumed capacity details, and more.
     * Use this method when you need advanced features like conditional puts or custom
     * write concerns.</p>
     *
     * <p><strong>Advanced Features:</strong></p>
     * <ul>
     * <li>Conditional expressions to prevent overwrites</li>
     * <li>Return consumed capacity for monitoring</li>
     * <li>Return item collection metrics for LSI</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * PutItemRequest request = new PutItemRequest()
     *     .withTableName("Users")
     *     .withItem(asItem("userId", "user123", "name", "John"))
     *     .withConditionExpression("attribute_not_exists(userId)") // Only if new
     *     .withReturnConsumedCapacity(ReturnConsumedCapacity.TOTAL);
     *
     * try {
     *     PutItemResult result = executor.putItem(request);
     *     System.out.println("Item created successfully");
     * } catch (ConditionalCheckFailedException e) {
     *     System.out.println("Item already exists");
     * }
     * }</pre>
     *
     * @param putItemRequest the complete request with all parameters. Must not be {@code null}.
     * @return a {@link PutItemResult} containing operation metadata and optional return values
     * @throws IllegalArgumentException if {@code putItemRequest} is null
     * @throws AmazonClientException if the SDK cannot send the putItem request or DynamoDB rejects it because of credentials, table/key data,
     *         conditions, or service limits
     */
    public PutItemResult putItem(final PutItemRequest putItemRequest) throws IllegalArgumentException, AmazonClientException {
        N.checkArgNotNull(putItemRequest, cs.putItemRequest);

        return dynamoDBClient.putItem(putItemRequest);
    }

    /**
     * Package-private overload that converts the supplied entity to a DynamoDB item via
     * {@link #toItem(Object)} and performs a {@code PutItem}.
     *
     * <p>This is intentionally not exposed publicly because the {@code Object} parameter would clash
     * with {@link #putItem(String, Map)} and create overload-resolution ambiguity for callers
     * passing a {@code Map}-typed entity. Public callers should serialize their entity via
     * {@link #toItem(Object)} and use {@link #putItem(String, Map)}, or go through {@link Mapper}.</p>
     *
     * @param tableName the name of the DynamoDB table to put the item into; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param entity the entity to put; a bean with getter/setter methods, a {@code Map}, or an
     *               {@code Object[]} of alternating name/value pairs; must not be null
     * @return the {@link PutItemResult} from the PutItem operation, containing metadata about the operation
     * @throws IllegalArgumentException if {@code entity} is null or cannot be converted by {@link #toItem(Object)}
     * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
     * @throws AmazonClientException if the SDK cannot send the putItem request or DynamoDB rejects it
     */
    PutItemResult putItem(final String tableName, final Object entity) throws IllegalArgumentException, RuntimeException, AmazonClientException {
        return putItem(tableName, toItem(entity));
    }

    /**
     * Package-private overload that converts the supplied entity to a DynamoDB item via
     * {@link #toItem(Object)}, performs a {@code PutItem}, and applies {@code returnValues}.
     *
     * <p>This is intentionally not exposed publicly for the same reason as
     * {@link #putItem(String, Object)} — the {@code Object} parameter would clash with the
     * {@code Map}-accepting public entry point. For DynamoDB {@code PutItem} the only valid
     * {@code returnValues} are {@code "NONE"} (default) and {@code "ALL_OLD"}; the {@code UPDATED_*}
     * and {@code ALL_NEW} forms apply to {@code UpdateItem}.</p>
     *
     * @param tableName the name of the DynamoDB table to put the item into; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param entity the entity to put; a bean with getter/setter methods, a {@code Map}, or an
     *               {@code Object[]} of alternating name/value pairs; must not be null
     * @param returnValues {@code "NONE"} (default) or {@code "ALL_OLD"} to retrieve the previous item
     * @return the {@link PutItemResult} from the PutItem operation, containing metadata and optionally the old item
     * @throws IllegalArgumentException if {@code entity} is null or cannot be converted by {@link #toItem(Object)}
     * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
     * @throws AmazonClientException if the SDK cannot send the putItem request or DynamoDB rejects it
     */
    PutItemResult putItem(final String tableName, final Object entity, final String returnValues)
            throws IllegalArgumentException, RuntimeException, AmazonClientException {
        return putItem(tableName, toItem(entity), returnValues);
    }

    /**
     * Performs batch write operations (puts and deletes) across multiple tables.
     *
     * <p>This method executes multiple PutItem and DeleteItem operations in a single call,
     * significantly improving performance for bulk operations. Each batch can contain up
     * to 25 write requests with a maximum total size of 16 MB.</p>
     *
     * <p><strong>Batch Write Limitations:</strong></p>
     * <ul>
     * <li>Maximum 25 items per batch</li>
     * <li>Maximum 16 MB total request size</li>
     * <li>Cannot use conditional expressions</li>
     * <li>Operations are not transactional</li>
     * <li>Unprocessed items may need retry</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<WriteRequest> userWrites = Arrays.asList(
     *     new WriteRequest(new PutRequest(asItem("userId", "user1", "name", "Alice"))),
     *     new WriteRequest(new PutRequest(asItem("userId", "user2", "name", "Bob"))),
     *     new WriteRequest(new DeleteRequest(asKey("userId", "user3")))
     * );
     *
     * Map<String, List<WriteRequest>> requestItems = Map.of("Users", userWrites);
     *
     * BatchWriteItemResult result = executor.batchWriteItem(requestItems);
     * if (!result.getUnprocessedItems().isEmpty()) {
     *     // Retry unprocessed items
     *     executor.batchWriteItem(result.getUnprocessedItems());
     * }
     * }</pre>
     *
     * @param requestItems map of table names to lists of write requests (puts/deletes). Must not be {@code null}.
     * @return a {@link BatchWriteItemResult} containing any unprocessed items (consumed capacity is not requested by this overload)
     * @throws AmazonClientException if the request is rejected by the underlying DynamoDB client (for example, when requestItems is null, or
     *         when DynamoDB's batch limits are exceeded, which fails with a service {@code ValidationException})
     * @see #batchWriteItem(BatchWriteItemRequest)
     */
    public BatchWriteItemResult batchWriteItem(final Map<String, List<WriteRequest>> requestItems) throws AmazonClientException {
        return dynamoDBClient.batchWriteItem(requestItems);
    }

    /**
     * Performs batch write operations using a fully configured BatchWriteItemRequest.
     *
     * <p>This method provides complete control over batch write operations, including
     * options for consumed capacity reporting and request metrics. Use this when you
     * need detailed information about the batch operation's resource consumption.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * BatchWriteItemRequest request = new BatchWriteItemRequest()
     *     .withRequestItems(requestItems)
     *     .withReturnConsumedCapacity(ReturnConsumedCapacity.TOTAL)
     *     .withReturnItemCollectionMetrics(ReturnItemCollectionMetrics.SIZE);
     *
     * BatchWriteItemResult result = executor.batchWriteItem(request);
     * System.out.println("Total consumed capacity: " + result.getConsumedCapacity());
     * }</pre>
     *
     * @param batchWriteItemRequest the complete batch write request. Must not be {@code null}.
     * @return a {@link BatchWriteItemResult} with unprocessed items and optional metrics
     * @throws IllegalArgumentException if {@code batchWriteItemRequest} is null
     * @throws AmazonClientException if the SDK cannot send the batchWriteItem request or DynamoDB rejects it because of credentials, table/key
     *         data, conditions, or service limits
     */
    public BatchWriteItemResult batchWriteItem(final BatchWriteItemRequest batchWriteItemRequest) throws IllegalArgumentException, AmazonClientException {
        N.checkArgNotNull(batchWriteItemRequest, cs.batchWriteItemRequest);

        return dynamoDBClient.batchWriteItem(batchWriteItemRequest);
    }

    /**
     * Updates specific attributes of an existing item in DynamoDB.
     *
     * <p>This method performs partial updates on an item, modifying only the specified
     * attributes while leaving others unchanged. Unlike PutItem, which replaces the entire
     * item, UpdateItem allows fine-grained control over individual attributes.</p>
     *
     * <p><strong>Update Actions:</strong></p>
     * <ul>
     * <li><strong>PUT:</strong> Sets the attribute to a new value</li>
     * <li><strong>ADD:</strong> Adds to numeric values or adds elements to sets</li>
     * <li><strong>DELETE:</strong> Removes the attribute or removes elements from sets</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> key = asKey("userId", "user123");
     *
     * Map<String, AttributeValueUpdate> updates = new HashMap<>();
     * updates.put("lastLogin", toAttributeValueUpdate(Instant.now().toString()));
     * updates.put("loginCount", new AttributeValueUpdate()
     *     .withAction(AttributeAction.ADD)
     *     .withValue(toAttributeValue(1)));
     * updates.put("tempToken", new AttributeValueUpdate()
     *     .withAction(AttributeAction.DELETE));
     *
     * UpdateItemResult result = executor.updateItem("Users", key, updates);
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param key the primary key identifying the item to update. Must not be {@code null}.
     * @param attributeUpdates map of attribute names to update actions; a {@code null} or empty map is sent as no update, which
     *        (as DynamoDB's UpdateItem does) succeeds and creates a key-only item when none exists
     * @return an {@link UpdateItemResult} containing operation metadata
     * @throws AmazonClientException if the request is rejected by the underlying DynamoDB client (for example, when tableName or key is
     *         null or invalid, or an update is invalid)
     * @see #updateItem(String, Map, Map, String)
     */
    public UpdateItemResult updateItem(final String tableName, final Map<String, AttributeValue> key, final Map<String, AttributeValueUpdate> attributeUpdates)
            throws AmazonClientException {
        if (logger.isDebugEnabled()) {
            logger.debug("updateItem on table: {}", tableName);
        }

        return dynamoDBClient.updateItem(tableName, key, attributeUpdates);
    }

    /**
     * Updates item attributes with options to return values.
     *
     * <p>This method performs partial updates with the ability to retrieve attribute values
     * before or after the update operation. This is useful for audit trails, optimistic
     * locking patterns, or when you need to verify the update results.</p>
     *
     * <p><strong>Return Values Options:</strong></p>
     * <ul>
     * <li><strong>NONE:</strong> Nothing returned (default)</li>
     * <li><strong>ALL_OLD:</strong> All attributes before update</li>
     * <li><strong>UPDATED_OLD:</strong> Only updated attributes before update</li>
     * <li><strong>ALL_NEW:</strong> All attributes after update</li>
     * <li><strong>UPDATED_NEW:</strong> Only updated attributes after update</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> key = asKey("userId", "user123");
     * Map<String, AttributeValueUpdate> updates = asUpdateItem(
     *     "email", "newemail@example.com",
     *     "updatedAt", System.currentTimeMillis()
     * );
     *
     * UpdateItemResult result = executor.updateItem("Users", key, updates, "ALL_NEW");
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param key the primary key identifying the item to update. Must not be {@code null}.
     * @param attributeUpdates map of attribute names to update actions; a {@code null} or empty map is sent as no update, which
     *        (as DynamoDB's UpdateItem does) succeeds and creates a key-only item when none exists
     * @param returnValues specifies what to return (see method description)
     * @return an {@link UpdateItemResult} containing operation metadata and optional values
     * @throws AmazonClientException if the request is rejected by the underlying DynamoDB client (for example, when tableName or key is
     *         null or invalid, or an update is invalid)
     * @see com.amazonaws.services.dynamodbv2.model.ReturnValue
     */
    public UpdateItemResult updateItem(final String tableName, final Map<String, AttributeValue> key, final Map<String, AttributeValueUpdate> attributeUpdates,
            final String returnValues) throws AmazonClientException {
        return dynamoDBClient.updateItem(tableName, key, attributeUpdates, returnValues);
    }

    /**
     * Updates an item using a fully configured UpdateItemRequest.
     *
     * <p>This method provides complete control over update operations, including conditional
     * expressions, update expressions, return values, and consumed capacity reporting.
     * Use this for advanced update scenarios requiring conditions or complex expressions.</p>
     *
     * <p><strong>Advanced Features:</strong></p>
     * <ul>
     * <li>Conditional expressions to prevent concurrent updates</li>
     * <li>Update expressions for complex operations</li>
     * <li>Expression attribute names/values for reserved words</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * UpdateItemRequest request = new UpdateItemRequest()
     *     .withTableName("Users")
     *     .withKey(asKey("userId", "user123"))
     *     .withUpdateExpression("SET #n = :name, #c = #c + :inc")
     *     .withExpressionAttributeNames(Map.of(
     *         "#n", "name",
     *         "#c", "counter"
     *     ))
     *     .withExpressionAttributeValues(Map.of(
     *         ":name", toAttributeValue("New Name"),
     *         ":inc", toAttributeValue(1),
     *         ":old", toAttributeValue("Old Name")
     *     ))
     *     .withConditionExpression("#n = :old")
     *     .withReturnValues("ALL_NEW");
     *
     * UpdateItemResult result = executor.updateItem(request);
     * }</pre>
     *
     * @param updateItemRequest the complete update request. Must not be {@code null}.
     * @return an {@link UpdateItemResult} containing operation results
     * @throws IllegalArgumentException if {@code updateItemRequest} is null
     * @throws AmazonClientException if the SDK cannot send the updateItem request or DynamoDB rejects it because of credentials, table/key data,
     *         conditions, or service limits
     */
    public UpdateItemResult updateItem(final UpdateItemRequest updateItemRequest) throws IllegalArgumentException, AmazonClientException {
        N.checkArgNotNull(updateItemRequest, cs.updateItemRequest);

        return dynamoDBClient.updateItem(updateItemRequest);
    }

    /**
     * Deletes a single item from the specified DynamoDB table.
     *
     * <p>This method performs a DeleteItem operation to remove an entire item from the table.
     * If the item doesn't exist, the operation completes successfully without error.
     * To verify deletion or retrieve the deleted item's data, use the overload with returnValues.</p>
     *
     * <p><strong>Important:</strong> Deletion is permanent and cannot be undone. Consider
     * implementing soft deletes (marking items as deleted) if you need recovery options.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> key = asKey("userId", "user123");
     *
     * DeleteItemResult result = executor.deleteItem("Users", key);
     * // result.getConsumedCapacity() is null: this overload does not request consumed capacity
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param key the primary key of the item to delete. Must not be {@code null}.
     * @return a {@link DeleteItemResult} containing operation metadata
     * @throws AmazonClientException if the request is rejected by the underlying DynamoDB client (for example, when tableName or key is null or
     *         invalid)
     * @see #deleteItem(String, Map, String)
     */
    public DeleteItemResult deleteItem(final String tableName, final Map<String, AttributeValue> key) throws AmazonClientException {
        if (logger.isDebugEnabled()) {
            logger.debug("deleteItem on table: {}", tableName);
        }

        return dynamoDBClient.deleteItem(tableName, key);
    }

    /**
     * Deletes an item with options to return the deleted item's attributes.
     *
     * <p>This method performs a DeleteItem operation with the ability to retrieve the
     * attributes of the deleted item. This is useful for audit logs, undo operations,
     * or confirming what was actually deleted.</p>
     *
     * <p><strong>Return Values Options:</strong></p>
     * <ul>
     * <li><strong>NONE:</strong> Nothing returned (default)</li>
     * <li><strong>ALL_OLD:</strong> All attributes of the deleted item</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> key = asKey("userId", "user123");
     *
     * DeleteItemResult result = executor.deleteItem("Users", key, "ALL_OLD");
     * Map<String, AttributeValue> deletedItem = result.getAttributes();
     * if (deletedItem != null) {
     *     System.out.println("Deleted user: " + deletedItem.get("name"));
     *     // Could save to audit log or archive table
     * }
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param key the primary key of the item to delete. Must not be {@code null}.
     * @param returnValues "NONE" or "ALL_OLD" to get deleted item attributes
     * @return a {@link DeleteItemResult} containing metadata and optionally the deleted item
     * @throws AmazonClientException if the request is rejected by the underlying DynamoDB client (for example, when tableName or key is null or
     *         invalid)
     * @see com.amazonaws.services.dynamodbv2.model.ReturnValue
     */
    public DeleteItemResult deleteItem(final String tableName, final Map<String, AttributeValue> key, final String returnValues) throws AmazonClientException {
        return dynamoDBClient.deleteItem(tableName, key, returnValues);
    }

    /**
     * Deletes an item using a fully configured DeleteItemRequest.
     *
     * <p>This method provides complete control over delete operations, including conditional
     * expressions to prevent accidental deletions, return values, and consumed capacity
     * reporting. Use this for safe deletes with conditions or when you need detailed metrics.</p>
     *
     * <p><strong>Advanced Features:</strong></p>
     * <ul>
     * <li>Conditional expressions for safe deletes</li>
     * <li>Return deleted item attributes</li>
     * <li>Consumed capacity reporting</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * DeleteItemRequest request = new DeleteItemRequest()
     *     .withTableName("Users")
     *     .withKey(asKey("userId", "user123"))
     *     .withConditionExpression("attribute_exists(userId) AND #s = :status")
     *     .withExpressionAttributeNames(Map.of("#s", "status"))
     *     .withExpressionAttributeValues(Map.of(":status", toAttributeValue("INACTIVE")))
     *     .withReturnValues("ALL_OLD");
     *
     * try {
     *     DeleteItemResult result = executor.deleteItem(request);
     *     System.out.println("Deleted inactive user: " + result.getAttributes());
     * } catch (ConditionalCheckFailedException e) {
     *     System.out.println("User not found or still active");
     * }
     * }</pre>
     *
     * @param deleteItemRequest the complete delete request. Must not be {@code null}.
     * @return a {@link DeleteItemResult} containing operation results
     * @throws IllegalArgumentException if {@code deleteItemRequest} is null
     * @throws AmazonClientException if the SDK cannot send the deleteItem request or DynamoDB rejects it because of credentials, table/key data,
     *         conditions, or service limits
     */
    public DeleteItemResult deleteItem(final DeleteItemRequest deleteItemRequest) throws IllegalArgumentException, AmazonClientException {
        N.checkArgNotNull(deleteItemRequest, cs.deleteItemRequest);

        return dynamoDBClient.deleteItem(deleteItemRequest);
    }

    /**
     * Executes a DynamoDB query and returns results as a list of maps.
     *
     * <p>This method performs a Query operation and returns results as a list of maps,
     * where each map represents an item with attribute names as keys and attribute values
     * as values. This is useful for generic data retrieval without specific type conversion.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * QueryRequest request = new QueryRequest()
     *     .withTableName("Sales")
     *     .withKeyConditionExpression("#region = :region")
     *     .withExpressionAttributeNames(Map.of("#region", "region"))
     *     .withExpressionAttributeValues(Map.of(
     *         ":region", toAttributeValue("US-WEST")
     *     ));
     *
     * List<Map<String, Object>> sales = executor.list(request);
     * sales.forEach(System.out::println);   // Print each item as a map
     * }</pre>
     *
     * @param queryRequest the query parameters. Must not be {@code null}.
     * @return the query items materialized according to the pagination behavior of
     *         {@link #list(QueryRequest, Class)}, never {@code null}
     * @throws IllegalArgumentException if queryRequest is null
     * @throws AmazonClientException if the SDK cannot send the query request or DynamoDB rejects it because of credentials, table/key data,
     *         conditions, or service limits
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     */
    public List<Map<String, Object>> list(final QueryRequest queryRequest) throws IllegalArgumentException, AmazonClientException, RuntimeException {
        return list(queryRequest, PROP_MAP_TYPE);
    }

    /**
     * Executes a DynamoDB query and returns results as a list of entities.
     *
     * <p>This method performs a Query operation and converts results to a list of
     * the specified target class. It supports both maps and entity classes with
     * getter/setter methods for attribute access.</p>
     *
     * <p><b>Automatic pagination:</b> If the first response carries a non-empty
     * {@code lastEvaluatedKey} <i>and</i> the caller did not set a non-empty {@code exclusiveStartKey} on the
     * request, this method transparently issues follow-up queries (cloning the request and
     * advancing {@code exclusiveStartKey}) until every page has been read, and returns the
     * concatenated results. If the caller did set a non-empty {@code exclusiveStartKey}, only the single
     * page is returned — pagination is deferred to the caller. Note that a {@code Limit} set on
     * the request acts as a page size only — auto-pagination still fetches ALL matching rows.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * QueryRequest request = new QueryRequest()
     *     .withTableName("Sales")
     *     .withKeyConditionExpression("#region = :region")
     *     .withExpressionAttributeNames(Map.of("#region", "region"))
     *     .withExpressionAttributeValues(Map.of(
     *         ":region", toAttributeValue("US-WEST")
     *     ));
     *
     * List<Sale> sales = executor.list(request, Sale.class);
     * sales.forEach(System.out::println);   // Print each sale object
     * }</pre>
     *
     * @param <T> the type of objects to return
     * @param queryRequest the query parameters. Must not be {@code null}.
     * @param targetClass the class to convert retrieved items to. Must not be {@code null}.
     * @return a list of converted items aggregated across all pages (when pagination is auto-driven),
     *         never {@code null}; empty when the query matches nothing (or the client returns no response at all). A null
     *         response ends the result there: for the first page the list is empty, for a later page the list holds the rows
     *         of the pages before it and no further page is requested
     * @throws IllegalArgumentException if queryRequest or targetClass is null, or a returned item cannot be converted to {@code targetClass}
     * @throws AmazonClientException if the SDK cannot send the query request or DynamoDB rejects it because of credentials, table/key data,
     *         conditions, or service limits
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     */
    public <T> List<T> list(final QueryRequest queryRequest, final Class<T> targetClass)
            throws IllegalArgumentException, AmazonClientException, RuntimeException {
        N.checkArgNotNull(queryRequest, cs.queryRequest);
        N.checkArgNotNull(targetClass, cs.targetClass);

        final Function<Map<String, AttributeValue>, T> rowMapper = createRowMapper(targetClass);
        final ArrayList<T> rows = new ArrayList<>();
        queryPages(queryRequest, items -> addRows(items, rowMapper, rows));
        return rows;
    }

    /**
     * Feeds one page at a time to the list or column builder. An explicit start key requests one page.
     * A filtered page can have no items and still carry a continuation key.
     */
    private void queryPages(final QueryRequest queryRequest, final Consumer<List<Map<String, AttributeValue>>> addPage) {
        final boolean singlePage = N.notEmpty(queryRequest.getExclusiveStartKey());
        QueryRequest request = queryRequest;

        while (true) {
            final QueryResult page = dynamoDBClient.query(request);

            if (page == null) {
                return;
            }

            addPage.accept(page.getItems());
            final Map<String, AttributeValue> next = page.getLastEvaluatedKey();

            if (N.isEmpty(next) || singlePage) {
                return;
            }

            request = queryRequest.clone().withExclusiveStartKey(next);
        }
    }

    /**
     * Executes a DynamoDB query and returns results as a Dataset for tabular analysis.
     *
     * <p>This method performs a Query operation and returns results in a {@link Dataset} format,
     * which provides a tabular view with columns and rows. Datasets are ideal for analytical
     * operations, data manipulation, and when you need to work with query results in a
     * spreadsheet-like format.</p>
     *
     * <p><strong>Dataset Benefits:</strong></p>
     * <ul>
     * <li>Column-oriented operations</li>
     * <li>Built-in aggregation functions</li>
     * <li>Easy data export (CSV, JSON, etc.)</li>
     * <li>SQL-like operations</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * QueryRequest request = new QueryRequest()
     *     .withTableName("Sales")
     *     .withKeyConditionExpression("#region = :region")
     *     .withExpressionAttributeNames(Map.of("#region", "region"))
     *     .withExpressionAttributeValues(Map.of(
     *         ":region", toAttributeValue("US-WEST")
     *     ));
     *
     * Dataset sales = executor.query(request);
     *
     * // Tabular operations (numbers are materialized as Strings). The columns are the attribute names of the
     * // returned items: an item without "revenue" has a null cell, and no item with it means no such column.
     * sales.println();   // Print as table
     * double totalRevenue = !sales.containsColumn("revenue") ? 0.0
     *     : sales.<String>getColumn("revenue").stream()
     *         .filter(Objects::nonNull)
     *         .mapToDouble(Double::parseDouble)
     *         .sum();
     *
     * // Export to CSV
     * sales.toCsv(new File("sales.csv"));
     * }</pre>
     *
     * <p><b>Automatic pagination:</b> When the caller has not set a non-empty {@code exclusiveStartKey} on
     * the request, all pages are fetched and concatenated into the returned Dataset. If the
     * caller did set a non-empty {@code exclusiveStartKey}, only the single page returned by DynamoDB is
     * materialized.</p>
     *
     * @param queryRequest the query parameters. Must not be {@code null}.
     * @return a {@link Dataset} containing the query results materialized according to the
     *         pagination behavior above, never {@code null}; its columns are the attribute names of the returned items, so it
     *         is empty and has no columns when the query matches nothing, and also empty when no returned item has any
     *         attribute (for example a projection of attributes the items lack), because a Dataset without columns has no rows
     * @throws IllegalArgumentException if queryRequest is null
     * @throws AmazonClientException if the SDK cannot send the query request or DynamoDB rejects it because of credentials, table/key data,
     *         conditions, or service limits
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     * @see #query(QueryRequest, Class)
     */
    public Dataset query(final QueryRequest queryRequest) throws IllegalArgumentException, AmazonClientException, RuntimeException {
        return query(queryRequest, PROP_MAP_TYPE);
    }

    /**
     * Executes a DynamoDB query and returns results as a Dataset for the specified target class.
     *
     * <p>This method performs a Query operation and converts results to a {@link Dataset} of the
     * specified target class. It supports both maps and entity classes with getter/setter methods
     * for attribute access, allowing you to work with structured data in a tabular format.
     * Note that, when the caller has not supplied a non-empty {@code exclusiveStartKey}, a {@code Limit}
     * acts as a page size only and auto-pagination still fetches all matching rows. Supplying a non-empty
     * exclusive start key requests one page.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * QueryRequest request = new QueryRequest()
     *     .withTableName("Sales")
     *     .withKeyConditionExpression("#region = :region")
     *     .withExpressionAttributeNames(Map.of("#region", "region"))
     *     .withExpressionAttributeValues(Map.of(
     *         ":region", toAttributeValue("US-WEST")
     *     ));
     *
     * Dataset sales = executor.query(request, Sale.class);
     * sales.println();   // Print as table
     * }</pre>
     *
     * @param queryRequest the query parameters. Must not be {@code null}.
     * @param targetClass the class to convert retrieved items to; if {@code null} or a {@link Map} type, each
     *                    attribute becomes a column whose values are converted as by {@link #toMap(Map)}
     *                    (for example, numbers are materialized as Strings). Otherwise it must be an entity class (a record or
     *                    a builder-based bean included, see {@link #toEntity(Map, Class)}), whose properties become the columns:
     *                    a Dataset cannot be built from
     *                    object-array, collection, or single-value rows, so any other type is rejected before the query
     *                    request is sent (use {@link #list(QueryRequest, Class)} for those)
     * @return a {@link Dataset} containing query results in tabular format; all pages are
     *         materialized only when the request has no exclusive start key. When the query matches nothing the Dataset
     *         is empty and has no columns, for an entity class too. For a {@code null} or {@code Map} type it is empty also
     *         when no returned item has any attribute, because a Dataset without columns has no rows
     * @throws IllegalArgumentException if queryRequest is null, if {@code targetClass} is not {@code null}, a {@code Map} type, or an
     *         entity class (checked before any request is sent, even if the query would match nothing), or if a returned item
     *         cannot be converted to {@code targetClass}
     * @throws AmazonClientException if the SDK cannot send the query request or DynamoDB rejects it because of credentials, table/key data,
     *         conditions, or service limits
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     */
    public Dataset query(final QueryRequest queryRequest, final Class<?> targetClass) throws IllegalArgumentException, AmazonClientException, RuntimeException {
        N.checkArgNotNull(queryRequest, cs.queryRequest);
        // Fail before the first request: N.newDataset would reject the row type only after every page was read.
        checkDatasetRowType(targetClass);

        if (targetClass == null || Map.class.isAssignableFrom(targetClass)) {
            final ItemColumns<AttributeValue> columns = new ItemColumns<>(DynamoDBExecutor::toValue);
            queryPages(queryRequest, columns::addPage);
            return columns.finish();
        } else {
            return N.newDataset(list(queryRequest, targetClass));
        }
    }

    /**
     * Creates a Stream of maps for DynamoDB query results with automatic pagination.
     *
     * <p>This method performs a Query operation and returns results as a lazy-evaluated {@link Stream}
     * of maps, where each map represents an item with attribute names as keys and values as objects.
     * The stream automatically handles DynamoDB pagination, fetching additional pages as needed
     * during iteration; an {@code exclusiveStartKey} set on the request is only the starting point, as described on
     * {@link #stream(QueryRequest, Class)}.</p>
     *
     * <p><strong>Stream Benefits:</strong></p>
     * <ul>
     * <li><strong>Memory Efficient:</strong> Items are loaded on-demand, not all at once</li>
     * <li><strong>Automatic Pagination:</strong> Transparently handles LastEvaluatedKey</li>
     * <li><strong>Lazy Evaluation:</strong> Processing only occurs during terminal operations</li>
     * <li><strong>Functional Operations:</strong> Full support for filter, map, reduce, etc.</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * QueryRequest request = new QueryRequest()
     *     .withTableName("Sales")
     *     .withKeyConditionExpression("#region = :region")
     *     .withExpressionAttributeNames(Map.of("#region", "region"))
     *     .withExpressionAttributeValues(Map.of(
     *         ":region", toAttributeValue("US-WEST")
     *     ));
     *
     * try (Stream<Map<String, Object>> stream = executor.stream(request)) {
     *     double totalRevenue = stream
     *         .filter(item -> "COMPLETED".equals(item.get("status")))
     *         .mapToDouble(item -> Double.parseDouble((String) item.get("revenue"))) // numbers are returned as Strings
     *         .sum();
     *     System.out.println("Total revenue: " + totalRevenue);
     * }
     * }</pre>
     *
     * @param queryRequest the query parameters. Must not be {@code null}.
     * @return a {@link Stream} of maps representing query results with automatic pagination; fetching or converting items can fail during stream traversal
     * @throws IllegalArgumentException if queryRequest is null
     * @see #stream(QueryRequest, Class)
     */
    public Stream<Map<String, Object>> stream(final QueryRequest queryRequest) throws IllegalArgumentException {
        return stream(queryRequest, PROP_MAP_TYPE);
    }

    /**
     * Creates a Stream of typed objects for DynamoDB query results with automatic pagination.
     *
     * <p>This method performs a Query operation and returns results as a lazy-evaluated {@link Stream}
     * of the specified target class. The stream automatically handles DynamoDB pagination and converts
     * each item to the target type using the same mapping rules as other query methods. Unlike
     * {@link #list(QueryRequest, Class)} and {@link #query(QueryRequest, Class)}, which return a single page when the request
     * sets {@code exclusiveStartKey}, the stream only starts from that key and still continues to the last page; a
     * {@code Limit} on the request is the page size, not a cap on the streamed rows (use {@code Stream.limit} for that).</p>
     *
     * <p><strong>Stream Benefits:</strong></p>
     * <ul>
     * <li><strong>Memory Efficient:</strong> Items are loaded on-demand, not all at once</li>
     * <li><strong>Automatic Pagination:</strong> Transparently handles LastEvaluatedKey</li>
     * <li><strong>Lazy Evaluation:</strong> Processing only occurs during terminal operations</li>
     * <li><strong>Functional Operations:</strong> Full support for filter, map, reduce, etc.</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * QueryRequest request = new QueryRequest()
     *     .withTableName("Users")
     *     .withKeyConditionExpression("#status = :status")
     *     .withExpressionAttributeNames(Map.of("#status", "status"))
     *     .withExpressionAttributeValues(Map.of(
     *         ":status", toAttributeValue("ACTIVE")
     *     ));
     *
     * try (Stream<User> userStream = executor.stream(request, User.class)) {
     *     List<String> adminEmails = userStream
     *         .filter(user -> "ADMIN".equals(user.getRole()))
     *         .map(User::getEmail)
     *         .collect(Collectors.toList());
     * }
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param queryRequest the query parameters. Must not be {@code null}.
     * @param targetClass the class to convert retrieved items to. Must not be {@code null}.
     * @return a {@link Stream} of converted objects with automatic pagination; fetching or converting items can fail during stream traversal
     * @throws IllegalArgumentException if queryRequest is null, or if targetClass is null
     */
    public <T> Stream<T> stream(final QueryRequest queryRequest, final Class<T> targetClass) throws IllegalArgumentException {
        N.checkArgNotNull(queryRequest, cs.queryRequest);
        N.checkArgNotNull(targetClass, cs.targetClass);

        final PageIterator<QueryResult, AttributeValue> pages = new PageIterator<>(QueryResult::getLastEvaluatedKey, QueryResult::getItems) {
            private final QueryRequest request = queryRequest.clone();

            @Override
            protected QueryResult fetchPage(final Map<String, AttributeValue> continuation) {
                if (continuation != null) {
                    request.setExclusiveStartKey(continuation);
                }

                return dynamoDBClient.query(request);
            }
        };

        return pages.rows(createRowMapper(targetClass));
    }

    /**
     * Creates a Stream of maps for DynamoDB scan results with automatic pagination and attributes to get.
     *
     * <p>This method performs a Scan operation with specified attributes to retrieve and returns results
     * as a lazy-evaluated {@link Stream} of maps. The stream automatically handles DynamoDB pagination,
     * fetching additional pages as needed during iteration.</p>
     *
     * <p><strong>Stream Benefits:</strong></p>
     * <ul>
     * <li><strong>Memory Efficient:</strong> Items are loaded on-demand, not all at once</li>
     * <li><strong>Automatic Pagination:</strong> Transparently handles LastEvaluatedKey</li>
     * <li><strong>Lazy Evaluation:</strong> Processing only occurs during terminal operations</li>
     * <li><strong>Functional Operations:</strong> Full support for filter, map, reduce, etc.</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Project only "userId" and "name"; the stream lazily fetches each page from DynamoDB.
     * try (Stream<Map<String, Object>> rows = executor.scan("Users", N.asList("userId", "name"))) {
     *     rows.forEach(row -> System.out.println(row.get("userId") + " -> " + row.get("name")));
     * }   // each row is a Map<String, Object> keyed by attribute name
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table; must not be {@code null} (an empty name is rejected by DynamoDB)
     * @param attributesToGet the list of attributes to retrieve; may be {@code null} or empty to retrieve all attributes
     * @return a {@link Stream} of maps representing scan results with automatic pagination; fetching or converting items can fail during stream traversal
     * @throws IllegalArgumentException if tableName is null
     */
    public Stream<Map<String, Object>> scan(final String tableName, final List<String> attributesToGet) throws IllegalArgumentException {
        return scan(tableName, attributesToGet, null, PROP_MAP_TYPE);
    }

    /**
     * Creates a Stream of maps for DynamoDB scan results with automatic pagination and filter conditions.
     *
     * <p>This method performs a Scan operation with optional filter conditions and returns results
     * as a lazy-evaluated {@link Stream} of maps. The stream automatically handles DynamoDB pagination,
     * fetching additional pages as needed during iteration.</p>
     *
     * <p><strong>Stream Benefits:</strong></p>
     * <ul>
     * <li><strong>Memory Efficient:</strong> Items are loaded on-demand, not all at once</li>
     * <li><strong>Automatic Pagination:</strong> Transparently handles LastEvaluatedKey</li>
     * <li><strong>Lazy Evaluation:</strong> Processing only occurs during terminal operations</li>
     * <li><strong>Functional Operations:</strong> Full support for filter, map, reduce, etc.</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Server-side filter: only items whose "status" attribute equals "active".
     * Map<String, Condition> filter = Filters.eq("status", "active");
     * try (Stream<Map<String, Object>> rows = executor.scan("Users", filter)) {
     *     long active = rows.count();
     * }   // 'active' = number of matching items across all pages
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table; must not be {@code null} (an empty name is rejected by DynamoDB)
     * @param scanFilter the filter conditions for the scan; may be {@code null} to apply no filter
     * @return a {@link Stream} of maps representing scan results with automatic pagination; fetching or converting items can fail during stream traversal
     * @throws IllegalArgumentException if tableName is null
     */
    public Stream<Map<String, Object>> scan(final String tableName, final Map<String, Condition> scanFilter) throws IllegalArgumentException {
        return scan(tableName, null, scanFilter, PROP_MAP_TYPE);
    }

    /**
     * Creates a Stream of maps for DynamoDB scan results with automatic pagination, attributes to get, and filter conditions.
     *
     * <p>This method performs a Scan operation with specified attributes to retrieve and optional filter conditions,
     * returning results as a lazy-evaluated {@link Stream} of maps. The stream automatically handles DynamoDB pagination,
     * fetching additional pages as needed during iteration.</p>
     *
     * <p><strong>Stream Benefits:</strong></p>
     * <ul>
     * <li><strong>Memory Efficient:</strong> Items are loaded on-demand, not all at once</li>
     * <li><strong>Automatic Pagination:</strong> Transparently handles LastEvaluatedKey</li>
     * <li><strong>Lazy Evaluation:</strong> Processing only occurs during terminal operations</li>
     * <li><strong>Functional Operations:</strong> Full support for filter, map, reduce, etc.</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Project "userId"/"email" and filter on "status" == "active" in one scan.
     * Map<String, Condition> filter = Filters.eq("status", "active");
     * try (Stream<Map<String, Object>> rows = executor.scan("Users", N.asList("userId", "email"), filter)) {
     *     List<Object> emails = rows.map(row -> row.get("email")).toList();
     * }   // 'emails' holds the "email" attribute of each matching item
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table; must not be {@code null} (an empty name is rejected by DynamoDB)
     * @param attributesToGet the list of attributes to retrieve; may be {@code null} or empty to retrieve all attributes
     * @param scanFilter the filter conditions for the scan; may be {@code null} to apply no filter
     * @return a {@link Stream} of maps representing scan results with automatic pagination; fetching or converting items can fail during stream traversal
     * @throws IllegalArgumentException if tableName is null
     */
    public Stream<Map<String, Object>> scan(final String tableName, final List<String> attributesToGet, final Map<String, Condition> scanFilter)
            throws IllegalArgumentException {
        return scan(tableName, attributesToGet, scanFilter, PROP_MAP_TYPE);
    }

    /**
     * Creates a Stream of maps for DynamoDB scan results with automatic pagination.
     *
     * <p>This method performs a Scan operation and returns results as a lazy-evaluated {@link Stream}
     * of maps, where each map represents an item with attribute names as keys and values as objects.
     * The stream automatically handles DynamoDB pagination, fetching additional pages as needed
     * during iteration; an {@code exclusiveStartKey} set on the request is only the starting point, as described on
     * {@link #scan(ScanRequest, Class)}.</p>
     *
     * <p><strong>Stream Benefits:</strong></p>
     * <ul>
     * <li><strong>Memory Efficient:</strong> Items are loaded on-demand, not all at once</li>
     * <li><strong>Automatic Pagination:</strong> Transparently handles LastEvaluatedKey</li>
     * <li><strong>Lazy Evaluation:</strong> Processing only occurs during terminal operations</li>
     * <li><strong>Functional Operations:</strong> Full support for filter, map, reduce, etc.</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ScanRequest request = new ScanRequest("Users")
     *     .withScanFilter(Filters.notNull("email"));
     * try (Stream<Map<String, Object>> rows = executor.scan(request)) {
     *     rows.limit(10).forEach(System.out::println);
     * }   // prints up to 10 item maps; pages are fetched lazily as the stream is consumed
     * }</pre>
     *
     * @param scanRequest the scan parameters. Must not be {@code null}.
     * @return a {@link Stream} of maps representing scan results with automatic pagination; fetching or converting items can fail during stream traversal
     * @throws IllegalArgumentException if scanRequest is null
     */
    public Stream<Map<String, Object>> scan(final ScanRequest scanRequest) throws IllegalArgumentException {
        return scan(scanRequest, PROP_MAP_TYPE);
    }

    /**
     * Creates a Stream of typed objects for DynamoDB scan results with specified attributes.
     *
     * <p>This method performs a Scan operation on the specified table, retrieving only the
     * requested attributes, and returns results as a lazy-evaluated {@link Stream} of the
     * specified target class. The stream automatically handles DynamoDB pagination and converts
     * each item to the target type.</p>
     *
     * <p><strong>Stream Benefits:</strong></p>
     * <ul>
     * <li><strong>Memory Efficient:</strong> Items are loaded on-demand, not all at once</li>
     * <li><strong>Automatic Pagination:</strong> Transparently handles LastEvaluatedKey</li>
     * <li><strong>Lazy Evaluation:</strong> Processing only occurs during terminal operations</li>
     * <li><strong>Functional Operations:</strong> Full support for filter, map, reduce, etc.</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<String> attributes = Arrays.asList("userId", "name", "email");
     *
     * try (Stream<User> userStream = executor.scan("Users", attributes, User.class)) {
     *     List<String> activeEmails = userStream
     *         .filter(user -> user.getName() != null)
     *         .map(User::getEmail)
     *         .collect(Collectors.toList());
     * }
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param tableName the name of the DynamoDB table; must not be {@code null} (an empty name is rejected by DynamoDB)
     * @param attributesToGet the list of attributes to retrieve; may be {@code null} or empty to retrieve all attributes
     * @param targetClass the class to convert retrieved items to. Must not be {@code null}.
     * @return a {@link Stream} of converted objects with automatic pagination; fetching or converting items can fail during stream traversal
     * @throws IllegalArgumentException if tableName or targetClass is null
     */
    public <T> Stream<T> scan(final String tableName, final List<String> attributesToGet, final Class<T> targetClass) throws IllegalArgumentException {
        return scan(tableName, attributesToGet, null, targetClass);
    }

    /**
     * Creates a Stream of typed objects for DynamoDB scan results with filter conditions.
     *
     * <p>This method performs a Scan operation with filter conditions and returns results as a
     * lazy-evaluated {@link Stream} of the specified target class. The stream automatically handles
     * DynamoDB pagination and converts each item to the target type. Filter conditions are applied
     * server-side to reduce data transfer and improve performance.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, Condition> filters = Map.of(
     *     "status", new Condition()
     *         .withComparisonOperator(ComparisonOperator.EQ)
     *         .withAttributeValueList(toAttributeValue("ACTIVE"))
     * );
     *
     * try (Stream<User> activeUsers = executor.scan("Users", filters, User.class)) {
     *     long count = activeUsers.count();
     *     System.out.println("Active users: " + count);
     * }
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param tableName the name of the DynamoDB table; must not be {@code null} (an empty name is rejected by DynamoDB)
     * @param scanFilter the filter conditions for the scan; may be {@code null} to apply no filter
     * @param targetClass the class to convert retrieved items to. Must not be {@code null}.
     * @return a {@link Stream} of converted objects with automatic pagination; fetching or converting items can fail during stream traversal
     * @throws IllegalArgumentException if tableName or targetClass is null
     */
    public <T> Stream<T> scan(final String tableName, final Map<String, Condition> scanFilter, final Class<T> targetClass) throws IllegalArgumentException {
        return scan(tableName, null, scanFilter, targetClass);
    }

    /**
     * Creates a Stream of typed objects for DynamoDB scan results with specified attributes and filter conditions.
     *
     * <p>This method performs a Scan operation with both attribute selection and filter conditions,
     * returning results as a lazy-evaluated {@link Stream} of the specified target class. This combination
     * provides optimal performance by retrieving only needed attributes and filtering server-side.</p>
     *
     * <p><strong>Stream Benefits:</strong></p>
     * <ul>
     * <li><strong>Memory Efficient:</strong> Items are loaded on-demand, not all at once</li>
     * <li><strong>Automatic Pagination:</strong> Transparently handles LastEvaluatedKey</li>
     * <li><strong>Lazy Evaluation:</strong> Processing only occurs during terminal operations</li>
     * <li><strong>Functional Operations:</strong> Full support for filter, map, reduce, etc.</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<String> attributes = Arrays.asList("userId", "name", "department");
     * Map<String, Condition> filters = Map.of(
     *     "department", new Condition()
     *         .withComparisonOperator(ComparisonOperator.EQ)
     *         .withAttributeValueList(toAttributeValue("Engineering"))
     * );
     *
     * try (Stream<Employee> engineers = executor.scan("Employees", attributes, filters, Employee.class)) {
     *     List<String> engineerNames = engineers
     *         .map(Employee::getName)
     *         .sorted()
     *         .collect(Collectors.toList());
     * }
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param tableName the name of the DynamoDB table; must not be {@code null} (an empty name is rejected by DynamoDB)
     * @param attributesToGet the list of attributes to retrieve; may be {@code null} or empty to retrieve all attributes
     * @param scanFilter the filter conditions for the scan; may be {@code null} to apply no filter
     * @param targetClass the class to convert retrieved items to. Must not be {@code null}.
     * @return a {@link Stream} of converted objects with automatic pagination; fetching or converting items can fail during stream traversal
     * @throws IllegalArgumentException if tableName or targetClass is null
     */
    public <T> Stream<T> scan(final String tableName, final List<String> attributesToGet, final Map<String, Condition> scanFilter, final Class<T> targetClass)
            throws IllegalArgumentException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(targetClass, cs.targetClass);

        return scanOwned(
                new ScanRequest().withTableName(tableName).withAttributesToGet(N.isEmpty(attributesToGet) ? null : attributesToGet).withScanFilter(scanFilter),
                targetClass);
    }

    /**
     * Creates a Stream of typed objects for DynamoDB scan results using a fully configured ScanRequest.
     *
     * <p>This method performs a Scan operation using a complete {@link ScanRequest} and returns results
     * as a lazy-evaluated {@link Stream} of the specified target class. The stream automatically handles
     * DynamoDB pagination by managing LastEvaluatedKey internally, providing seamless iteration over
     * large result sets without memory concerns.</p>
     *
     * <p><strong>Automatic Pagination Implementation:</strong></p>
     * <ul>
     * <li>Uses internal iterator to manage scan state</li>
     * <li>Automatically sets ExclusiveStartKey for subsequent pages</li>
     * <li>Continues until LastEvaluatedKey is null (no more items)</li>
     * <li>Lazy loading - only fetches pages as needed during iteration</li>
     * <li>An {@code ExclusiveStartKey} set on the request is only the starting point (the stream still continues to the
     *     last page), and a {@code Limit} is the page size, not a cap on the streamed rows</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ScanRequest request = new ScanRequest()
     *     .withTableName("Products")
     *     .withFilterExpression("price BETWEEN :low AND :high")
     *     .withExpressionAttributeValues(Map.of(
     *         ":low", toAttributeValue(100),
     *         ":high", toAttributeValue(500)
     *     ))
     *     .withProjectionExpression("productId, #name, category, price")   // category is needed by groupingBy below
     *     .withExpressionAttributeNames(Map.of("#name", "name"))
     *     .withLimit(50);   // Page size
     *
     * try (Stream<Product> products = executor.scan(request, Product.class)) {
     *     Map<String, Double> avgPriceByCategory = products
     *         .collect(Collectors.groupingBy(
     *             Product::getCategory,
     *             Collectors.averagingDouble(Product::getPrice)
     *         ));
     * }
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param scanRequest the complete scan request with all parameters. Must not be {@code null}.
     * @param targetClass the class to convert retrieved items to. Must not be {@code null}.
     * @return a {@link Stream} of converted objects with automatic pagination; fetching or converting items can fail during stream traversal
     * @throws IllegalArgumentException if scanRequest or targetClass is null
     * @see #scan(ScanRequest)
     */
    public <T> Stream<T> scan(final ScanRequest scanRequest, final Class<T> targetClass) throws IllegalArgumentException {
        N.checkArgNotNull(scanRequest, cs.scanRequest);
        N.checkArgNotNull(targetClass, cs.targetClass);

        return scanOwned(scanRequest.clone(), targetClass);
    }

    private <T> Stream<T> scanOwned(final ScanRequest ownedRequest, final Class<T> targetClass) {
        final PageIterator<ScanResult, AttributeValue> pages = new PageIterator<>(ScanResult::getLastEvaluatedKey, ScanResult::getItems) {
            @Override
            protected ScanResult fetchPage(final Map<String, AttributeValue> continuation) {
                if (continuation != null) {
                    ownedRequest.setExclusiveStartKey(continuation);
                }

                return dynamoDBClient.scan(ownedRequest);
            }
        };

        return pages.rows(createRowMapper(targetClass));
    }

    /**
     * Closes the underlying DynamoDB client and releases its network resources.
     *
     * <p>This delegates to {@link AmazonDynamoDBClient#shutdown()}. Call this method when this
     * executor — and the {@code AmazonDynamoDBClient} passed into its constructor — is no longer
     * needed so that HTTP connections, idle thread pools, and socket resources held by the SDK can
     * be released. After calling {@code close()}, the underlying client and any
     * {@link AsyncDynamoDBExecutor} returned by {@link #async()} can no longer be used to make
     * requests.</p>
     *
     * <p><b>Note:</b> The {@link AsyncExecutor} passed to the constructor is not shut down here
     * because it may be shared with other components.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * try (DynamoDBExecutor executor = new DynamoDBExecutor(dynamoDBClient)) {
     *     executor.putItem("Users", DynamoDBExecutor.asItem("id", "1"));
     * }
     * }</pre>
     *
     */
    @Override
    public void close() {
        dynamoDBClient.shutdown();
    }

    /**
     * Type-safe wrapper that binds a specific entity class, table name, and
     * {@link NamingPolicy} together to provide a simplified, strongly typed API over the
     * surrounding {@link DynamoDBExecutor}.
     *
     * <p>Each {@code Mapper} captures:</p>
     * <ul>
     *   <li>the target entity class (which must be a bean, not a {@link Map} type, and declare one ID property for a simple
     *       key, or two for a composite partition-and-sort key; see {@link DynamoDBExecutor#mapper(Class)} for which
     *       properties are IDs);</li>
     *   <li>the DynamoDB table name to operate on;</li>
     *   <li>the {@link NamingPolicy} used both to translate entity property names to attribute
     *       names when writing items and to compute the key attribute name(s) used by
     *       {@code getItem}/{@code updateItem}/{@code deleteItem}/{@code batchGetItem}/{@code batchDeleteItem}.</li>
     * </ul>
     *
     * <p>Overloads that accept a fully built single-item request object (e.g. {@link GetItemRequest},
     * {@link PutItemRequest}, {@link QueryRequest}, {@link ScanRequest}) will fill the table name from
     * this mapper if it is empty, and reject the request if it explicitly names a different table. The table name is set
     * on the caller's request object itself, so a request once filled by one mapper names that table afterwards: passing
     * it to a mapper of another table is rejected.
     * For the batch request types ({@link BatchGetItemRequest}, {@link BatchWriteItemRequest}) the
     * table name is the request-items map key, so those requests are validated only — the mapper
     * rejects entries naming a different table but does not fill anything in.</p>
     *
     * <p>Entity-based key operations validate every ID before contacting DynamoDB. Each ID must
     * convert to a non-empty String, finite Number, or non-empty binary value (a {@link ByteBuffer}); null, Boolean,
     * collection, map, array (a {@code byte[]} included), and empty String/binary IDs are rejected with
     * {@link IllegalArgumentException}.</p>
     *
     * <p>Every property must resolve to a distinct, nonempty attribute name after applying {@code @Column}
     * and the naming policy. The mapper validates the declared class at construction. Put and update also
     * validate subclass properties before sending a request. If a subclass implements {@code Map},
     * its entries supply the attributes, with the mapper's validated key taking precedence.</p>
     *
     * <p>A mapper can be created for a concrete class that no item can be read into: a class abacus-common treats as immutable
     * (one with getters only, even if it has a no-args constructor, or one without a no-args constructor that can be invoked)
     * that has neither a builder, a record's canonical constructor, nor a constructor taking its properties (see
     * {@link DynamoDBExecutor#toEntity(Map, Class)}). Its put, update and delete methods work, but its read methods (the
     * {@code getItem}, {@code batchGetItem}, {@code list}, {@code query}, {@code stream} and {@code scan} methods) throw
     * {@link IllegalArgumentException}, naming the class and the remedy, before a request is sent. The check runs on the first
     * read and is remembered once it passes. An abstract class or interface is not checked.</p>
     *
     * <p>Instances are thread-safe and intended to be cached and reused; obtain them via
     * {@link DynamoDBExecutor#mapper(Class)} or
     * {@link DynamoDBExecutor#mapper(Class, String, NamingPolicy)}.</p>
     *
     * @param <T> the entity type bound to this mapper
     */
    public static class Mapper<T> {
        private final DynamoDBExecutor dynamoDBExecutor;
        private final String tableName;
        private final EntityMapping<T> mapping;
        // Only subclasses that passed attribute validation enter this mapper-local set.
        private final Set<Class<?>> checkedSubclasses = ConcurrentHashMap.newKeySet();

        /**
         * Package-private constructor invoked by
         * {@link DynamoDBExecutor#mapper(Class, String, NamingPolicy)}; not part of the public API.
         *
         * <p>Resolves the entity's one or two ID properties via
         * {@link QueryUtil#idPropNames(Class)} (failing fast if zero or more than two are declared)
         * and caches the corresponding {@link PropInfo}s and DynamoDB key attribute names. Key
         * attribute names are computed by passing each ID {@code PropInfo} through {@code namingPolicy}
         * so they match what {@link DynamoDBExecutor#toItem(Object, NamingPolicy)} writes when the
         * same property is serialised.</p>
         *
         * @param targetEntityClass the entity class; must be a bean with one or two ID properties
         * @param dynamoDBExecutor the enclosing executor used for all I/O; must not be {@code null}
         * @param tableName the DynamoDB table name; must not be {@code null} or empty
         * @param namingPolicy the naming policy applied to property names; {@code null} defaults to
         *                     {@link NamingPolicy#CAMEL_CASE}
         * @throws IllegalArgumentException if the executor or entity class is null, the table name is null or empty,
         *         or the entity is a {@link Map} type, is not a bean, has fewer than one or more than two ID properties,
         *         or has duplicate or empty attribute names
         */
        Mapper(final Class<T> targetEntityClass, final DynamoDBExecutor dynamoDBExecutor, final String tableName, final NamingPolicy namingPolicy)
                throws IllegalArgumentException {
            mapping = new EntityMapping<>(targetEntityClass, namingPolicy, checkedSubclasses);
            N.checkArgNotNull(dynamoDBExecutor, cs.dynamoDBExecutor);
            N.checkArgNotEmpty(tableName, cs.tableName);

            this.dynamoDBExecutor = dynamoDBExecutor;
            this.tableName = tableName;
        }

        /**
         * Retrieves a single item from DynamoDB using the key values extracted from the provided entity.
         *
         * <p>This method uses eventual consistency by default for better performance and lower cost.
         * The key values are automatically extracted from the entity's ID fields.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * User user = new User();
         * user.setId("123");
         * User retrieved = mapper.getItem(user);
         * if (retrieved != null) {
         *     System.out.println("Found user: " + retrieved.getName());
         * }
         * }</pre>
         *
         * @param entity the entity containing the key values to search for, must not be {@code null}
         * @return the retrieved entity from DynamoDB, or {@code null} if not found
         * @throws IllegalArgumentException if entity is {@code null} or an ID is null, empty, or not a supported scalar key value, or no item
         *         can be read into this mapper's entity class (see {@link Mapper})
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request or mapping a returned item
         * @throws AmazonClientException if the SDK cannot send the getItem request or DynamoDB rejects it because of credentials, table/key
         *         data, conditions, or service limits
         */
        public T getItem(final T entity) throws IllegalArgumentException, RuntimeException, AmazonClientException {
            return dynamoDBExecutor.getItem(tableName, createKey(entity), mapping.readTargetClass());
        }

        /**
         * Retrieves a single item from DynamoDB using the key values extracted from the provided entity.
         *
         * <p>This method allows you to specify the read consistency model. Use strongly consistent reads
         * when you need the most up-to-date data, though it will consume more capacity and have higher latency.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * User user = new User();
         * user.setId("123");
         * User retrieved = mapper.getItem(user, true);   // strongly consistent read
         * if (retrieved != null) {
         *     System.out.println("Latest user data: " + retrieved.getName());
         * }
         * }</pre>
         *
         * @param entity the entity containing the key values to search for, must not be {@code null}
         * @param consistentRead if true, performs a strongly consistent read; if false or {@code null}, uses eventual consistency
         * @return the retrieved entity from DynamoDB, or {@code null} if not found
         * @throws IllegalArgumentException if entity is {@code null} or an ID is null, empty, or not a supported scalar key value, or no item
         *         can be read into this mapper's entity class (see {@link Mapper})
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request or mapping a returned item
         * @throws AmazonClientException if the SDK cannot send the getItem request or DynamoDB rejects it because of credentials, table/key
         *         data, conditions, or service limits
         */
        public T getItem(final T entity, final Boolean consistentRead) throws IllegalArgumentException, RuntimeException, AmazonClientException {
            return dynamoDBExecutor.getItem(tableName, createKey(entity), consistentRead, mapping.readTargetClass());
        }

        /**
         * Retrieves a single item from DynamoDB using the provided key map.
         *
         * <p>This method allows direct specification of the primary key as a map of AttributeValue objects,
         * providing flexibility when the key is constructed programmatically or from external sources.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, AttributeValue> key = new HashMap<>();
         * key.put("userId", new AttributeValue().withS("123"));
         * User retrieved = mapper.getItem(key);
         * if (retrieved != null) {
         *     System.out.println("Found user: " + retrieved.getName());
         * }
         * }</pre>
         *
         * @param key a map of attribute names to AttributeValue objects representing the primary key, must not be {@code null}
         * @return the retrieved entity from DynamoDB, or {@code null} if not found
         * @throws IllegalArgumentException if key is {@code null}, or no item can be read into this mapper's entity class (see {@link Mapper})
         * @throws AmazonClientException if the SDK cannot send the getItem request or DynamoDB rejects it because of credentials, table/key
         *         data, conditions, or service limits
         * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
         *         constructed or populated
         */
        public T getItem(final Map<String, AttributeValue> key) throws IllegalArgumentException, AmazonClientException, RuntimeException {
            N.checkArgNotNull(key, cs.key);

            return dynamoDBExecutor.getItem(tableName, key, mapping.readTargetClass());
        }

        /**
         * Retrieves a single item from DynamoDB using a custom GetItemRequest.
         *
         * <p>This method provides full control over the GetItem operation by accepting a complete request object.
         * If no table name is specified in the request, the mapper's configured table name is used automatically.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * GetItemRequest request = new GetItemRequest()
         *     .withKey(key)
         *     .withConsistentRead(true)
         *     .withProjectionExpression("userId, #name, email")
         *     .withExpressionAttributeNames(Map.of("#name", "name"));
         * User retrieved = mapper.getItem(request);
         * }</pre>
         *
         * @param getItemRequest the GetItemRequest containing query parameters, must not be {@code null}
         * @return the retrieved entity from DynamoDB, or {@code null} if not found
         * @throws IllegalArgumentException if getItemRequest is {@code null} or specifies a different table than configured, or no item can be
         *         read into this mapper's entity class (see {@link Mapper})
         * @throws AmazonClientException if the SDK cannot send the getItem request or DynamoDB rejects it because of credentials, table/key
         *         data, conditions, or service limits
         * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
         *         constructed or populated
         */
        public T getItem(final GetItemRequest getItemRequest) throws IllegalArgumentException, AmazonClientException, RuntimeException {
            N.checkArgNotNull(getItemRequest, cs.getItemRequest);
            final Class<T> targetClass = mapping.readTargetClass();
            return dynamoDBExecutor.getItem(checkItem(getItemRequest), targetClass);
        }

        /**
         * Retrieves multiple items from DynamoDB in a single batch operation using key values extracted from entities.
         *
         * <p>This method efficiently retrieves multiple items in a single request (up to 100 items).
         * The key values are automatically extracted from each entity's ID fields. This is significantly
         * more efficient than making individual getItem calls for each entity.</p>
         *
         * <p>DynamoDB limits batch get operations to 100 items per request; this method does NOT split
         * larger collections automatically — the caller is responsible for batching to stay within the
         * service limit.</p>
         *
         * <p><b>Unprocessed keys:</b> keys that DynamoDB leaves unprocessed (for example under throttling or the 16 MB
         * response limit) are not retried: their items are silently missing from the returned list, as for every
         * {@code batchGetItem} overload of {@link DynamoDBExecutor}. Call the executor's
         * {@link DynamoDBExecutor#dynamoDBClient() client} directly to detect and retry them. DynamoDB returns the items in
         * no particular order, so the list does not follow the order of {@code entities}.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * List<User> userStubs = Arrays.asList(user1, user2, user3);
         * List<User> retrieved = mapper.batchGetItem(userStubs);
         * System.out.println("Retrieved " + retrieved.size() + " users");
         * }</pre>
         *
         * @param entities collection of entities containing the key values to search for, must not be {@code null}
         * @return list of retrieved entities from DynamoDB for this mapper's table; empty list if none
         *         found or if the response had no items for this table, never {@code null}; items of unprocessed keys are
         *         not included
         * @throws IllegalArgumentException if {@code entities} or an element is null, or an entity ID is null, empty, or not a supported
         *         scalar key value (a non-finite number or a Boolean included), or no item can be read into this mapper's entity class
         *         (see {@link Mapper})
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request or mapping a returned item
         * @throws AmazonClientException if the SDK cannot send the batchGetItem request or DynamoDB rejects it because of credentials, table/key
         *         data, conditions, or service limits
         */
        public List<T> batchGetItem(final Collection<? extends T> entities) throws IllegalArgumentException, RuntimeException, AmazonClientException {
            return tableRows(dynamoDBExecutor.batchGetItem(createKeys(entities), mapping.readTargetClass()), tableName);
        }

        /**
         * Retrieves multiple items from DynamoDB in a single batch operation, forwarding
         * {@code returnConsumedCapacity} to the service. Only the list of entities is returned;
         * capacity details are not available on this result (use the underlying client if needed).
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * List<User> users = Arrays.asList(user1, user2, user3);
         * List<User> retrieved = mapper.batchGetItem(users, "TOTAL");
         * // retrieved is the entity list only; capacity is not exposed on this return value
         * }</pre>
         *
         * @param entities collection of entities containing the key values to search for, must not be {@code null}
         * @param returnConsumedCapacity "NONE", "TOTAL", or "INDEXES" forwarded to the service (not returned here)
         * @return list of retrieved entities from DynamoDB; empty list if none found. Items of keys DynamoDB leaves unprocessed
         *         are not included (see {@link #batchGetItem(Collection)})
         * @throws IllegalArgumentException if {@code entities} or an element is null, or an entity ID is null, empty, or not a supported
         *         scalar key value (a non-finite number or a Boolean included), or no item can be read into this mapper's entity class
         *         (see {@link Mapper})
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request or mapping a returned item
         * @throws AmazonClientException if the SDK cannot send the batchGetItem request or DynamoDB rejects it because of credentials, table/key
         *         data, conditions, or service limits
         */
        public List<T> batchGetItem(final Collection<? extends T> entities, final String returnConsumedCapacity)
                throws IllegalArgumentException, RuntimeException, AmazonClientException {
            return tableRows(dynamoDBExecutor.batchGetItem(createKeys(entities), returnConsumedCapacity, mapping.readTargetClass()), tableName);
        }

        /**
         * Retrieves multiple items from DynamoDB using a custom BatchGetItemRequest.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * BatchGetItemRequest request = new BatchGetItemRequest()
         *     .withRequestItems(requestItems);
         * List<User> retrieved = mapper.batchGetItem(request);
         * }</pre>
         *
         * @param batchGetItemRequest the BatchGetItemRequest containing query parameters, must not be {@code null}
         * @return list of retrieved entities from DynamoDB; empty list if none found. Items of keys DynamoDB leaves unprocessed
         *         are not included (see {@link #batchGetItem(Collection)})
         * @throws IllegalArgumentException if the request specifies a different table than configured, or if {@code batchGetItemRequest} is
         *         {@code null}, or no item can be read into this mapper's entity class (see {@link Mapper})
         * @throws AmazonClientException if the SDK cannot send the batchGetItem request or DynamoDB rejects it because of credentials, table/key
         *         data, conditions, or service limits
         * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
         *         constructed or populated
         */
        public List<T> batchGetItem(final BatchGetItemRequest batchGetItemRequest) throws IllegalArgumentException, AmazonClientException, RuntimeException {
            return tableRows(dynamoDBExecutor.batchGetItem(checkItem(batchGetItemRequest), mapping.readTargetClass()), tableName);
        }

        /**
         * Creates or replaces an item in DynamoDB with the provided entity.
         *
         * <p>This method converts the entity to DynamoDB format and performs a PutItem operation.
         * If an item with the same primary key exists, it will be completely replaced with the new entity.
         * All non-null attributes from the entity are written to DynamoDB.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * User user = new User("123", "John Doe");
         * user.setEmail("john@example.com");
         * PutItemResult result = mapper.putItem(user);
         * System.out.println("Item saved successfully");
         * }</pre>
         *
         * @param entity the entity to save to DynamoDB, must not be {@code null}
         * @return the PutItemResult containing operation metadata, never {@code null}
         * @throws IllegalArgumentException if entity is {@code null}, an ID is null, empty, or not a supported scalar key value, or a
         *         property value is {@code Float.NaN}, {@code Double.NaN}, or a floating-point infinity,
         *         or {@code entity} is a subclass instance with a duplicate or empty attribute name
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         * @throws AmazonClientException if the SDK cannot send the putItem request or DynamoDB rejects it because of credentials, table/key
         *         data, conditions, or service limits
         */
        public PutItemResult putItem(final T entity) throws IllegalArgumentException, RuntimeException, AmazonClientException {
            return dynamoDBExecutor.putItem(tableName, encodeEntityItem(entity));
        }

        /**
         * Creates or replaces an item in DynamoDB with the provided entity,
         * optionally returning the old item values.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * User user = new User("123", "John Doe");
         * PutItemResult result = mapper.putItem(user, "ALL_OLD");
         * }</pre>
         *
         * @param entity the entity to save to DynamoDB, must not be {@code null}
         * @param returnValues specifies which attributes to return (e.g., "ALL_OLD", "NONE")
         * @return the PutItemResult containing operation metadata and optionally old values
         * @throws IllegalArgumentException if entity is {@code null}, an ID is null, empty, or not a supported scalar key value, or a
         *         property value is {@code Float.NaN}, {@code Double.NaN}, or a floating-point infinity,
         *         or {@code entity} is a subclass instance with a duplicate or empty attribute name
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         * @throws AmazonClientException if the SDK cannot send the putItem request or DynamoDB rejects it because of credentials, table/key
         *         data, conditions, or service limits
         */
        public PutItemResult putItem(final T entity, final String returnValues) throws IllegalArgumentException, RuntimeException, AmazonClientException {
            return dynamoDBExecutor.putItem(tableName, encodeEntityItem(entity), returnValues);
        }

        /**
         * Creates or replaces an item in DynamoDB using a custom PutItemRequest.
         * If no table name is specified in the request, uses the mapper's configured table name.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * PutItemRequest request = new PutItemRequest()
         *     .withItem(item)
         *     .withReturnValues("ALL_OLD");
         * PutItemResult result = mapper.putItem(request);
         * }</pre>
         *
         * @param putItemRequest the PutItemRequest containing the item and parameters, must not be {@code null}
         * @return the PutItemResult containing operation metadata
         * @throws IllegalArgumentException if the request specifies a different table than configured, or if {@code putItemRequest} is
         *         {@code null}
         * @throws AmazonClientException if the SDK cannot send the putItem request or DynamoDB rejects it because of credentials, table/key
         *         data, conditions, or service limits
         */
        public PutItemResult putItem(final PutItemRequest putItemRequest) throws IllegalArgumentException, AmazonClientException {
            return dynamoDBExecutor.putItem(checkItem(putItemRequest));
        }

        /**
         * Creates or replaces multiple items in DynamoDB in a single batch operation.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * List<User> users = Arrays.asList(user1, user2, user3);
         * BatchWriteItemResult result = mapper.batchPutItem(users);
         * }</pre>
         *
         * @param entities collection of entities to save to DynamoDB, must not be {@code null}
         * @return the BatchWriteItemResult containing operation metadata and any unprocessed items (not retried by this method)
         * @throws IllegalArgumentException if {@code entities} or an element is null, an entity ID is null, empty, or not a supported scalar
         *         key value (a non-finite number or a Boolean included), or a property value is a non-finite floating-point number,
         *         or an entity is a subclass instance with a duplicate or empty attribute name
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         * @throws AmazonClientException if the SDK cannot send the batchWriteItem request or DynamoDB rejects it because of credentials, table/key
         *         data, conditions, or service limits (including exceeding the 25-item batch limit)
         */
        public BatchWriteItemResult batchPutItem(final Collection<? extends T> entities)
                throws IllegalArgumentException, RuntimeException, AmazonClientException {
            return dynamoDBExecutor.batchWriteItem(createBatchPutRequest(entities));
        }

        /**
         * Updates an existing item in DynamoDB with the non-null values from the provided entity.
         *
         * <p>This method performs a partial update, modifying only the attributes that have non-null
         * values in the entity. Unlike putItem which replaces the entire item, this method preserves
         * any attributes not included in the entity. As with DynamoDB's UpdateItem, no condition is sent:
         * when no item has the entity's key, a new item holding the key and these attributes is created.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * User user = new User();
         * user.setId("123");
         * user.setName("Updated Name");
         * UpdateItemResult result = mapper.updateItem(user);
         * System.out.println("Item updated successfully");
         * }</pre>
         *
         * @param entity the entity containing updated values and key information, must not be {@code null}
         * @return the UpdateItemResult containing operation metadata, never {@code null}
         * @throws IllegalArgumentException if entity is {@code null}, an ID is invalid, a property value is a non-finite floating-point
         *         number, or no non-key attributes are populated,
         *         or {@code entity} is a subclass instance with a duplicate or empty attribute name
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         * @throws AmazonClientException if the SDK cannot send the updateItem request or DynamoDB rejects it because of credentials, table/key
         *         data, conditions, or service limits
         */
        public UpdateItemResult updateItem(final T entity) throws IllegalArgumentException, RuntimeException, AmazonClientException {
            final Map<String, AttributeValue> key = createKey(entity);

            return dynamoDBExecutor.updateItem(tableName, key, createUpdateItem(entity, key));
        }

        /**
         * Updates an existing item in DynamoDB with the non-null values from the provided entity,
         * optionally returning values. As with {@link #updateItem(Object)}, an item is created when none has the entity's key.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * User user = new User();
         * user.setId("123");
         * user.setName("Updated Name");
         * UpdateItemResult result = mapper.updateItem(user, "ALL_NEW");
         * }</pre>
         *
         * @param entity the entity containing updated values and key information, must not be {@code null}
         * @param returnValues specifies which attributes to return (e.g., "ALL_NEW", "ALL_OLD", "UPDATED_NEW")
         * @return the UpdateItemResult containing operation metadata and optionally attribute values
         * @throws IllegalArgumentException if entity is {@code null}, an ID is invalid, a property value is a non-finite floating-point
         *         number, or no non-key attributes are populated,
         *         or {@code entity} is a subclass instance with a duplicate or empty attribute name
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         * @throws AmazonClientException if the SDK cannot send the updateItem request or DynamoDB rejects it because of credentials, table/key
         *         data, conditions, or service limits
         */
        public UpdateItemResult updateItem(final T entity, final String returnValues) throws IllegalArgumentException, RuntimeException, AmazonClientException {
            final Map<String, AttributeValue> key = createKey(entity);

            return dynamoDBExecutor.updateItem(tableName, key, createUpdateItem(entity, key), returnValues);
        }

        /**
         * Updates an item in DynamoDB using a custom UpdateItemRequest.
         * If no table name is specified in the request, uses the mapper's configured table name.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * UpdateItemRequest request = new UpdateItemRequest()
         *     .withKey(key)
         *     .withUpdateExpression("SET #n = :val")
         *     .withExpressionAttributeNames(Map.of("#n", "name"))
         *     .withExpressionAttributeValues(Map.of(":val", new AttributeValue().withS("New Name")));
         * UpdateItemResult result = mapper.updateItem(request);
         * }</pre>
         *
         * @param updateItemRequest the UpdateItemRequest containing update expressions and parameters, must not be {@code null}
         * @return the UpdateItemResult containing operation metadata
         * @throws IllegalArgumentException if the request specifies a different table than configured, or if {@code updateItemRequest} is
         *         {@code null}
         * @throws AmazonClientException if the SDK cannot send the updateItem request or DynamoDB rejects it because of credentials, table/key
         *         data, conditions, or service limits
         */
        public UpdateItemResult updateItem(final UpdateItemRequest updateItemRequest) throws IllegalArgumentException, AmazonClientException {
            return dynamoDBExecutor.updateItem(checkItem(updateItemRequest));
        }

        /**
         * Deletes an item from DynamoDB using the key values extracted from the provided entity.
         *
         * <p>This method removes the entire item from the table. The key values are automatically
         * extracted from the entity's ID fields. If the item doesn't exist, the operation completes
         * successfully without error.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * User user = new User();
         * user.setId("123");
         * DeleteItemResult result = mapper.deleteItem(user);
         * System.out.println("Item deleted successfully");
         * }</pre>
         *
         * @param entity the entity containing the key values for deletion, must not be {@code null}
         * @return the DeleteItemResult containing operation metadata, never {@code null}
         * @throws IllegalArgumentException if entity is {@code null} or an ID is null, empty, or not a supported scalar key value
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         * @throws AmazonClientException if the SDK cannot send the deleteItem request or DynamoDB rejects it because of credentials, table/key
         *         data, conditions, or service limits
         */
        public DeleteItemResult deleteItem(final T entity) throws IllegalArgumentException, RuntimeException, AmazonClientException {
            return dynamoDBExecutor.deleteItem(tableName, createKey(entity));
        }

        /**
         * Deletes an item from DynamoDB using the key values extracted from the provided entity,
         * optionally returning the deleted item.
         *
         * <p>This method deletes an item and can optionally return the attributes of the deleted item,
         * which is useful for auditing, maintaining backups, or implementing undo functionality.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * User user = new User();
         * user.setId("123");
         * DeleteItemResult result = mapper.deleteItem(user, "ALL_OLD");
         * Map<String, AttributeValue> deletedItem = result.getAttributes();
         * if (deletedItem != null) {
         *     System.out.println("Deleted user: " + deletedItem.get("name").getS());
         * }
         * }</pre>
         *
         * @param entity the entity containing the key values for deletion, must not be {@code null}
         * @param returnValues specifies which attributes to return: "ALL_OLD" returns all attributes
         *                    of the deleted item, "NONE" returns nothing (default)
         * @return the DeleteItemResult containing operation metadata and optionally the deleted item's attributes
         * @throws IllegalArgumentException if entity is {@code null} or an ID is null, empty, or not a supported scalar key value
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         * @throws AmazonClientException if the SDK cannot send the deleteItem request or DynamoDB rejects it because of credentials, table/key
         *         data, conditions, or service limits
         */
        public DeleteItemResult deleteItem(final T entity, final String returnValues) throws IllegalArgumentException, RuntimeException, AmazonClientException {
            return dynamoDBExecutor.deleteItem(tableName, createKey(entity), returnValues);
        }

        /**
         * Deletes an item from DynamoDB using the provided key map.
         *
         * <p>This method allows direct specification of the primary key as a map of AttributeValue objects,
         * providing flexibility when the key is constructed programmatically or from external sources.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, AttributeValue> key = new HashMap<>();
         * key.put("userId", new AttributeValue().withS("123"));
         * DeleteItemResult result = mapper.deleteItem(key);
         * System.out.println("Item deleted successfully");
         * }</pre>
         *
         * @param key a map of attribute names to AttributeValue objects representing the primary key, must not be {@code null}
         * @return the DeleteItemResult containing operation metadata
         * @throws IllegalArgumentException if key is {@code null}
         * @throws AmazonClientException if the SDK cannot send the deleteItem request or DynamoDB rejects it because of credentials, table/key
         *         data, conditions, or service limits
         */
        public DeleteItemResult deleteItem(final Map<String, AttributeValue> key) throws IllegalArgumentException, AmazonClientException {
            N.checkArgNotNull(key, cs.key);

            return dynamoDBExecutor.deleteItem(tableName, key);
        }

        /**
         * Deletes an item from DynamoDB using a custom DeleteItemRequest for maximum control.
         *
         * <p>This method provides complete flexibility by accepting a fully configured DeleteItemRequest,
         * allowing you to specify conditional expressions, return values, and other advanced parameters.
         * If no table name is specified in the request, the mapper's configured table name is used.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, AttributeValue> key = new HashMap<>();
         * key.put("userId", new AttributeValue().withS("123"));
         *
         * DeleteItemRequest request = new DeleteItemRequest()
         *     .withKey(key)
         *     .withConditionExpression("attribute_exists(userId)")
         *     .withReturnValues("ALL_OLD");
         *
         * try {
         *     DeleteItemResult result = mapper.deleteItem(request);
         *     System.out.println("Item deleted: " + result.getAttributes());
         * } catch (ConditionalCheckFailedException e) {
         *     System.out.println("Item does not exist");
         * }
         * }</pre>
         *
         * @param deleteItemRequest the DeleteItemRequest containing deletion parameters, must not be {@code null}
         * @return the DeleteItemResult containing operation metadata and optional return attributes
         * @throws IllegalArgumentException if the request specifies a different table than configured, or if deleteItemRequest is {@code null}
         * @throws AmazonClientException if the SDK cannot send the deleteItem request or DynamoDB rejects it because of credentials, table/key
         *         data, conditions, or service limits
         */
        public DeleteItemResult deleteItem(final DeleteItemRequest deleteItemRequest) throws IllegalArgumentException, AmazonClientException {
            return dynamoDBExecutor.deleteItem(checkItem(deleteItemRequest));
        }

        /**
         * Deletes multiple items from DynamoDB in a single batch operation for improved performance.
         *
         * <p>This method performs batch delete operations, which can delete up to 25 items in a single
         * network request. This is significantly more efficient than individual delete operations when
         * you need to remove multiple items.</p>
         *
         * <p><b>Batch Delete Limitations:</b></p>
         * <ul>
         * <li>Maximum 25 items per batch request</li>
         * <li>Maximum 16 MB total request size</li>
         * <li>Cannot use conditional expressions</li>
         * </ul>
         *
         * <p><b>Unprocessed items:</b> When DynamoDB cannot perform every requested delete (typically
         * due to provisioned throughput throttling or item-size limits) the remaining
         * {@link WriteRequest}s are returned via {@code BatchWriteItemResult.getUnprocessedItems()}.
         * This method does <em>not</em> retry them automatically — the caller is responsible for
         * inspecting the result and re-issuing the unprocessed requests (usually with exponential
         * back-off).</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * User user1 = new User();
         * user1.setId("123");
         * User user2 = new User();
         * user2.setId("456");
         * User user3 = new User();
         * user3.setId("789");
         *
         * List<User> users = Arrays.asList(user1, user2, user3);
         * BatchWriteItemResult result = mapper.batchDeleteItem(users);
         *
         * // Check for unprocessed items
         * if (!result.getUnprocessedItems().isEmpty()) {
         *     System.out.println("Some items were not deleted and need retry");
         * }
         * }</pre>
         *
         * @param entities collection of entities containing the key values for deletion, must not be {@code null}
         * @return the BatchWriteItemResult containing operation metadata and any unprocessed items
         * @throws IllegalArgumentException if {@code entities} or an element is null, or an entity ID is null, empty, or not a supported
         *         scalar key value (a non-finite number or a Boolean included)
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         * @throws AmazonClientException if the SDK cannot send the batchWriteItem request or DynamoDB rejects it because of credentials,
         *         table/key data, conditions, or service limits (including exceeding the 25-item batch limit)
         */
        public BatchWriteItemResult batchDeleteItem(final Collection<? extends T> entities)
                throws IllegalArgumentException, RuntimeException, AmazonClientException {
            return dynamoDBExecutor.batchWriteItem(createBatchDeleteRequest(entities));
        }

        /**
         * Performs a batch write operation (put and/or delete) using a custom BatchWriteItemRequest for full control.
         *
         * <p>This method provides complete flexibility by accepting a fully configured BatchWriteItemRequest,
         * allowing you to specify return consumed capacity, item collection metrics, and other advanced
         * parameters. The request's table entries are validated only — entries naming a different table
         * than this mapper's are rejected; the table name is not filled in.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * List<WriteRequest> writeRequests = Arrays.asList(
         *     new WriteRequest().withPutRequest(new PutRequest().withItem(item1)),
         *     new WriteRequest().withDeleteRequest(new DeleteRequest().withKey(key2))
         * );
         *
         * BatchWriteItemRequest request = new BatchWriteItemRequest()
         *     .withRequestItems(Map.of(tableName, writeRequests))
         *     .withReturnConsumedCapacity(ReturnConsumedCapacity.TOTAL);
         *
         * BatchWriteItemResult result = mapper.batchWriteItem(request);
         * System.out.println("Consumed capacity: " + result.getConsumedCapacity());
         * }</pre>
         *
         * @param batchWriteItemRequest the BatchWriteItemRequest containing write operations, must not be {@code null}
         * @return the BatchWriteItemResult containing operation metadata and any unprocessed items
         * @throws IllegalArgumentException if the request specifies a different table than configured, or if batchWriteItemRequest is
         *         {@code null}
         * @throws AmazonClientException if the SDK cannot send the batchWriteItem request or DynamoDB rejects it because of credentials,
         *         table/key data, conditions, or service limits
         */
        public BatchWriteItemResult batchWriteItem(final BatchWriteItemRequest batchWriteItemRequest) throws IllegalArgumentException, AmazonClientException {
            return dynamoDBExecutor.batchWriteItem(checkItem(batchWriteItemRequest));
        }

        /**
         * Executes a query operation and returns matching items as a list.
         *
         * <p>This method performs a Query operation to find items based on primary key and optionally
         * sort key conditions. When the request has no exclusive start key, all pages are loaded
         * into memory; an explicit exclusive start key materializes one page. For large result sets,
         * consider using the {@link #stream(QueryRequest)} method instead.</p>
         *
         * <p>If no table name is specified in the request, the mapper's configured table name is used.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * QueryRequest request = new QueryRequest()
         *     .withKeyConditionExpression("userId = :id")
         *     .withFilterExpression("age > :minAge")
         *     // one map for ALL bindings: a second withExpressionAttributeValues call would REPLACE the first
         *     .withExpressionAttributeValues(Map.of(
         *         ":id", new AttributeValue().withS("123"),
         *         ":minAge", new AttributeValue().withN("18")
         *     ));
         *
         * List<User> results = mapper.list(request);
         * System.out.println("Found " + results.size() + " users");
         * results.forEach(user -> System.out.println(user.getName()));
         * }</pre>
         *
         * @param queryRequest the QueryRequest containing query parameters, must not be {@code null}
         * @return list of entities matching the query conditions, never {@code null}
         * @throws IllegalArgumentException if the request specifies a different table than configured, or if queryRequest is {@code null}, or
         *         no item can be read into this mapper's entity class (see {@link Mapper})
         * @throws AmazonClientException if the SDK cannot send the query request or DynamoDB rejects it because of credentials, table/key data,
         *         conditions, or service limits
         * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
         *         constructed or populated
         * @see #stream(QueryRequest)
         */
        public List<T> list(final QueryRequest queryRequest) throws IllegalArgumentException, AmazonClientException, RuntimeException {
            N.checkArgNotNull(queryRequest, cs.queryRequest);
            final Class<T> targetClass = mapping.readTargetClass();
            return dynamoDBExecutor.list(checkQueryRequest(queryRequest), targetClass);
        }

        /**
         * Executes a query operation and returns the results as a Dataset for tabular analysis.
         *
         * <p>This method performs a Query operation and returns results in a {@link Dataset} format,
         * which provides a tabular view with columns and rows. Datasets are ideal for analytical
         * operations, aggregations, and when you need to work with query results in a structured,
         * spreadsheet-like format.</p>
         *
         * <p>If no table name is specified in the request, the mapper's configured table name is used.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * QueryRequest request = new QueryRequest()
         *     .withKeyConditionExpression("userId = :id")
         *     .withExpressionAttributeValues(Map.of(
         *         ":id", new AttributeValue().withS("123")
         *     ));
         *
         * Dataset results = mapper.query(request);
         *
         * // Print tabular view
         * results.println();
         *
         * // Perform aggregations over a numeric column (a result without items has no columns at all)
         * double avgAge = results.isEmpty() ? 0.0
         *     : results.<Number>getColumn("age").stream()
         *         .filter(Objects::nonNull)   // an item without an "age" attribute leaves a null cell
         *         .mapToDouble(Number::doubleValue)
         *         .average()
         *         .orElse(0.0);
         * System.out.println("Average age: " + avgAge);
         * }</pre>
         *
         * @param queryRequest the QueryRequest containing query parameters, must not be {@code null}
         * @return Dataset containing the query results with tabular structure, never {@code null}; its columns are the entity
         *         properties, except that a query matching nothing returns an empty Dataset without any columns
         * @throws IllegalArgumentException if the request specifies a different table than configured, or if queryRequest is {@code null}, or
         *         no item can be read into this mapper's entity class (see {@link Mapper})
         * @throws AmazonClientException if the SDK cannot send the query request or DynamoDB rejects it because of credentials, table/key data,
         *         conditions, or service limits
         * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
         *         constructed or populated
         * @see #list(QueryRequest)
         * @see #stream(QueryRequest)
         */
        public Dataset query(final QueryRequest queryRequest) throws IllegalArgumentException, AmazonClientException, RuntimeException {
            N.checkArgNotNull(queryRequest, cs.queryRequest);
            final Class<T> targetClass = mapping.readTargetClass();
            return dynamoDBExecutor.query(checkQueryRequest(queryRequest), targetClass);
        }

        /**
         * Executes a query operation and returns the results as a Stream for memory-efficient processing.
         *
         * <p>This method performs a Query operation and returns results as a lazily-evaluated Stream,
         * which is ideal for processing large result sets without loading all items into memory at once.
         * The stream automatically handles pagination, seamlessly fetching additional pages as needed. Unlike
         * {@link #list(QueryRequest)} and {@link #query(QueryRequest)}, an exclusive start key on the request is only the starting
         * point: the stream still continues to the last page.</p>
         *
         * <p>If no table name is specified in the request, the mapper's configured table name is used.</p>
         *
         * <p><b>Important:</b> Streams should be closed after use to release resources. Use try-with-resources
         * for automatic resource management.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * QueryRequest request = new QueryRequest()
         *     .withKeyConditionExpression("userId = :id")
         *     .withExpressionAttributeValues(Map.of(
         *         ":id", new AttributeValue().withS("123")
         *     ));
         *
         * try (Stream<User> stream = mapper.stream(request)) {
         *     // Find first active user (a Stream allows only ONE terminal operation)
         *     Optional<User> firstActive = stream
         *         .filter(u -> u.isActive())
         *         .findFirst();
         * }
         *
         * // Counting matching items needs its own stream:
         * try (Stream<User> stream = mapper.stream(request)) {
         *     long count = stream.filter(u -> u.getAge() > 18).count();
         * }
         * }</pre>
         *
         * @param queryRequest the QueryRequest containing query parameters, must not be {@code null}
         * @return Stream of entities matching the query conditions with lazy evaluation and automatic pagination; fetching or converting items can fail during stream traversal
         * @throws IllegalArgumentException if the request specifies a different table than configured, or if queryRequest is {@code null}, or
         *         no item can be read into this mapper's entity class (see {@link Mapper})
         * @see #list(QueryRequest)
         */
        public Stream<T> stream(final QueryRequest queryRequest) throws IllegalArgumentException {
            N.checkArgNotNull(queryRequest, cs.queryRequest);
            final Class<T> targetClass = mapping.readTargetClass();
            return dynamoDBExecutor.stream(checkQueryRequest(queryRequest), targetClass);
        }

        /**
         * Performs a full table scan with projection to retrieve only specified attributes.
         *
         * <p>This method scans every item in the table, which is an expensive operation for large tables.
         * Attribute projection reduces network transfer but does not reduce read capacity consumption.
         * Consider using Query operations with indexes instead of Scan when possible.</p>
         *
         * <p><b>Performance Warning:</b> Scan operations read every item in the table and consume
         * significant read capacity. Use with caution on large tables.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * List<String> attrs = Arrays.asList("id", "name", "email");
         * try (Stream<User> stream = mapper.scan(attrs)) {
         *     stream.limit(100)  // Process only first 100 items
         *         .forEach(System.out::println);
         * }
         * }</pre>
         *
         * @param attributesToGet list of attribute names to retrieve; {@code null} or empty retrieves all attributes
         * @return Stream of all entities in the table with specified attributes, providing lazy evaluation; fetching or converting items can fail during stream traversal
         * @throws IllegalArgumentException if no item can be read into this mapper's entity class (see {@link Mapper})
         * @see #scan(ScanRequest)
         */
        public Stream<T> scan(final List<String> attributesToGet) {
            return dynamoDBExecutor.scan(tableName, attributesToGet, mapping.readTargetClass());
        }

        /**
         * Performs a table scan with filter conditions applied to results.
         *
         * <p>This method scans every item in the table and applies filters to determine which items
         * to return. <strong>Important:</strong> Filters are applied AFTER reading items, so you are
         * charged for reading all items in the table, not just the filtered results.</p>
         *
         * <p><b>Performance Warning:</b> Scan operations with filters still read every item in the
         * table and consume full read capacity. Use Query operations with indexes for better efficiency.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = new HashMap<>();
         * filter.put("age", new Condition()
         *     .withComparisonOperator(ComparisonOperator.GT)
         *     .withAttributeValueList(new AttributeValue().withN("18")));
         *
         * try (Stream<User> stream = mapper.scan(filter)) {
         *     stream.forEach(System.out::println);
         * }
         * }</pre>
         *
         * @param scanFilter map of attribute names to {@link Condition} objects for filtering results,
         *                  or {@code null} to apply no filter (scans all items)
         * @return Stream of entities matching the filter conditions; fetching or converting items can fail during stream traversal
         * @throws IllegalArgumentException if no item can be read into this mapper's entity class (see {@link Mapper})
         * @see #scan(ScanRequest)
         */
        public Stream<T> scan(final Map<String, Condition> scanFilter) {
            return dynamoDBExecutor.scan(tableName, scanFilter, mapping.readTargetClass());
        }

        /**
         * Performs a table scan with both attribute projection and filter conditions.
         *
         * <p>This method scans every item in the table, applies filters, and returns only the specified
         * attributes. Attribute projection reduces network transfer but does not reduce read capacity
         * costs, as filters are applied after reading items.</p>
         *
         * <p><b>Performance Warning:</b> Despite projection and filtering, this operation still reads
         * every item in the table and consumes full read capacity. Consider Query operations with
         * indexes for better efficiency.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * List<String> attrs = Arrays.asList("id", "name", "email");
         *
         * Map<String, Condition> filter = new HashMap<>();
         * filter.put("status", new Condition()
         *     .withComparisonOperator(ComparisonOperator.EQ)
         *     .withAttributeValueList(new AttributeValue("active")));
         *
         * try (Stream<User> stream = mapper.scan(attrs, filter)) {
         *     stream.limit(50)  // Process first 50 matching items
         *         .forEach(System.out::println);
         * }
         * }</pre>
         *
         * @param attributesToGet list of attribute names to retrieve; {@code null} or empty retrieves all attributes
         * @param scanFilter map of attribute names to {@link Condition} objects for filtering results,
         *                  or {@code null} to apply no filter (scans all items)
         * @return Stream of entities with specified attributes matching the filter conditions; fetching or converting items can fail during stream traversal
         * @throws IllegalArgumentException if no item can be read into this mapper's entity class (see {@link Mapper})
         * @see #scan(ScanRequest)
         */
        public Stream<T> scan(final List<String> attributesToGet, final Map<String, Condition> scanFilter) {
            return dynamoDBExecutor.scan(tableName, attributesToGet, scanFilter, mapping.readTargetClass());
        }

        /**
         * Performs a table scan using a custom ScanRequest for maximum control.
         *
         * <p>This method provides complete flexibility by accepting a fully configured ScanRequest,
         * allowing you to specify filter expressions, projection expressions, parallel scan segments,
         * pagination settings, and other advanced parameters. If no table name is specified in the
         * request, the mapper's configured table name is used. An exclusive start key on the request is only the
         * starting point: the stream still continues to the last page.</p>
         *
         * <p><b>Advanced Scan Features:</b></p>
         * <ul>
         * <li>Filter expressions for complex filtering logic</li>
         * <li>Projection expressions for attribute selection</li>
         * <li>Parallel scan with segment and total segments parameters</li>
         * <li>Consistent read configuration</li>
         * <li>Return consumed capacity for monitoring</li>
         * <li>Index name for scanning secondary indexes</li>
         * </ul>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * ScanRequest request = new ScanRequest()
         *     .withLimit(100)
         *     .withFilterExpression("age > :min AND #status = :active")
         *     .withExpressionAttributeNames(Map.of("#status", "status", "#name", "name"))
         *     .withExpressionAttributeValues(Map.of(
         *         ":min", new AttributeValue().withN("18"),
         *         ":active", new AttributeValue("ACTIVE")
         *     ))
         *     .withProjectionExpression("id, #name, email");
         *
         * try (Stream<User> stream = mapper.scan(request)) {
         *     stream.forEach(System.out::println);
         * }
         * }</pre>
         *
         * @param scanRequest the ScanRequest containing scan parameters, must not be {@code null}
         * @return Stream of entities matching the scan parameters with lazy evaluation and automatic pagination; fetching or converting items can fail during stream traversal
         * @throws IllegalArgumentException if the request specifies a different table than configured, or if scanRequest is {@code null}, or
         *         no item can be read into this mapper's entity class (see {@link Mapper})
         * @see #scan(List, Map)
         */
        public Stream<T> scan(final ScanRequest scanRequest) throws IllegalArgumentException {
            N.checkArgNotNull(scanRequest, cs.scanRequest);
            final Class<T> targetClass = mapping.readTargetClass();
            return dynamoDBExecutor.scan(checkScanRequest(scanRequest), targetClass);
        }

        /**
         * Builds the mapped DynamoDB request attributes after checking the supplied entities.
         *
         * @throws IllegalArgumentException if {@code entity} is null or one of its primary-key values is missing or is not a supported nonempty
         *         scalar value
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         */
        private Map<String, AttributeValue> createKey(final T entity) throws IllegalArgumentException, RuntimeException {
            return mapping.key(entity, DynamoDBExecutor::toKeyAttributeValue);
        }

        private Map<String, AttributeValue> encodeEntityItem(final T entity) throws IllegalArgumentException, RuntimeException {
            return mapping.item(entity, DynamoDBExecutor::toKeyAttributeValue, DynamoDBExecutor::toAttributeValue);
        }

        /** Reuses the key already read and validated for the request. */
        private Map<String, AttributeValueUpdate> createUpdateItem(final T entity, final Map<String, AttributeValue> key)
                throws IllegalArgumentException, RuntimeException {
            final Map<String, AttributeValueUpdate> attributeUpdates = mapping.updates(entity, key, DynamoDBExecutor::toAttributeValueUpdate,
                    value -> new AttributeValueUpdate(value, AttributeAction.PUT));

            N.checkArgument(N.notEmpty(attributeUpdates), "No non-key attributes to update for table '%s'", tableName);
            return attributeUpdates;
        }

        /**
         * Builds the mapped DynamoDB request attributes after checking the supplied entities.
         *
         * @throws IllegalArgumentException if {@code entities} is null, contains a null entity, or a primary-key value is missing or is not a
         *         supported nonempty scalar value
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         */
        private Map<String, KeysAndAttributes> createKeys(final Collection<? extends T> entities) throws IllegalArgumentException, RuntimeException {
            N.checkArgNotNull(entities, cs.entities);

            final List<Map<String, AttributeValue>> keys = batchBuffer(entities);

            for (final T entity : entities) {
                keys.add(createKey(entity));
            }

            final Map<String, KeysAndAttributes> requestItems = N.newLinkedHashMap(1);
            requestItems.put(tableName, new KeysAndAttributes().withKeys(keys));
            return requestItems;
        }

        /**
         * Builds the mapped DynamoDB request attributes after checking the supplied entities.
         *
         * @throws IllegalArgumentException if {@code entities} is null, contains a null entity, or a primary-key value is missing or is not a
         *         supported nonempty scalar value
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         */
        private Map<String, List<WriteRequest>> createBatchPutRequest(final Collection<? extends T> entities)
                throws IllegalArgumentException, RuntimeException {
            N.checkArgNotNull(entities, cs.entities);

            final List<WriteRequest> writeRequests = batchBuffer(entities);

            for (final T entity : entities) {
                writeRequests.add(new WriteRequest().withPutRequest(new PutRequest().withItem(encodeEntityItem(entity))));
            }

            final Map<String, List<WriteRequest>> requestItems = N.newLinkedHashMap(1);
            requestItems.put(tableName, writeRequests);
            return requestItems;
        }

        /**
         * Builds the mapped DynamoDB request attributes after checking the supplied entities.
         *
         * @throws IllegalArgumentException if {@code entities} is null, contains a null entity, or a primary-key value is missing or is not a
         *         supported nonempty scalar value
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         */
        private Map<String, List<WriteRequest>> createBatchDeleteRequest(final Collection<? extends T> entities)
                throws IllegalArgumentException, RuntimeException {
            N.checkArgNotNull(entities, cs.entities);

            final List<WriteRequest> writeRequests = batchBuffer(entities);

            for (final T entity : entities) {
                writeRequests.add(new WriteRequest().withDeleteRequest(new DeleteRequest().withKey(createKey(entity))));
            }

            final Map<String, List<WriteRequest>> requestItems = N.newLinkedHashMap(1);
            requestItems.put(tableName, writeRequests);
            return requestItems;
        }

        /**
         * Checks the request and applies this mapper's table name when none is specified.
         *
         * @throws IllegalArgumentException if the request is null or specifies a table name different from this mapper's table
         */
        private GetItemRequest checkItem(final GetItemRequest getItemRequest) throws IllegalArgumentException {
            N.checkArgNotNull(getItemRequest, cs.getItemRequest);

            if (Strings.isEmpty(getItemRequest.getTableName())) {
                getItemRequest.setTableName(tableName);
            } else {
                checkTableName(tableName, getItemRequest.getTableName());
            }

            return getItemRequest;
        }

        /**
         * Checks the request, validating that every table name in the request-items map matches this
         * mapper's table; nothing is filled in.
         *
         * @throws IllegalArgumentException if the request is null or specifies a table name different from this mapper's table
         */
        private BatchGetItemRequest checkItem(final BatchGetItemRequest batchGetItemRequest) throws IllegalArgumentException {
            N.checkArgNotNull(batchGetItemRequest, cs.batchGetItemRequest);
            checkBatchTables(tableName, batchGetItemRequest.getRequestItems());
            return batchGetItemRequest;
        }

        /**
         * Checks the request, validating that every table name in the request-items map matches this
         * mapper's table; nothing is filled in.
         *
         * @throws IllegalArgumentException if the request is null or specifies a table name different from this mapper's table
         */
        private BatchWriteItemRequest checkItem(final BatchWriteItemRequest batchWriteItemRequest) throws IllegalArgumentException {
            N.checkArgNotNull(batchWriteItemRequest, cs.batchWriteItemRequest);
            checkBatchTables(tableName, batchWriteItemRequest.getRequestItems());
            return batchWriteItemRequest;
        }

        /**
         * Checks the request and applies this mapper's table name when none is specified.
         *
         * @throws IllegalArgumentException if the request is null or specifies a table name different from this mapper's table
         */
        private PutItemRequest checkItem(final PutItemRequest putItemRequest) throws IllegalArgumentException {
            N.checkArgNotNull(putItemRequest, cs.putItemRequest);

            if (Strings.isEmpty(putItemRequest.getTableName())) {
                putItemRequest.setTableName(tableName);
            } else {
                checkTableName(tableName, putItemRequest.getTableName());
            }

            return putItemRequest;
        }

        /**
         * Checks the request and applies this mapper's table name when none is specified.
         *
         * @throws IllegalArgumentException if the request is null or specifies a table name different from this mapper's table
         */
        private UpdateItemRequest checkItem(final UpdateItemRequest updateItemRequest) throws IllegalArgumentException {
            N.checkArgNotNull(updateItemRequest, cs.updateItemRequest);

            if (Strings.isEmpty(updateItemRequest.getTableName())) {
                updateItemRequest.setTableName(tableName);
            } else {
                checkTableName(tableName, updateItemRequest.getTableName());
            }

            return updateItemRequest;
        }

        /**
         * Checks the request and applies this mapper's table name when none is specified.
         *
         * @throws IllegalArgumentException if the request is null or specifies a table name different from this mapper's table
         */
        private DeleteItemRequest checkItem(final DeleteItemRequest deleteItemRequest) throws IllegalArgumentException {
            N.checkArgNotNull(deleteItemRequest, cs.deleteItemRequest);

            if (Strings.isEmpty(deleteItemRequest.getTableName())) {
                deleteItemRequest.setTableName(tableName);
            } else {
                checkTableName(tableName, deleteItemRequest.getTableName());
            }

            return deleteItemRequest;
        }

        /**
         * Checks the request and applies this mapper's table name when none is specified.
         *
         * @throws IllegalArgumentException if the request is null or specifies a table name different from this mapper's table
         */
        private QueryRequest checkQueryRequest(final QueryRequest queryRequest) throws IllegalArgumentException {
            N.checkArgNotNull(queryRequest, cs.queryRequest);

            if (Strings.isEmpty(queryRequest.getTableName())) {
                queryRequest.setTableName(tableName);
            } else {
                checkTableName(tableName, queryRequest.getTableName());
            }

            return queryRequest;
        }

        /**
         * Checks the request and applies this mapper's table name when none is specified.
         *
         * @throws IllegalArgumentException if the request is null or specifies a table name different from this mapper's table
         */
        private ScanRequest checkScanRequest(final ScanRequest scanRequest) throws IllegalArgumentException {
            N.checkArgNotNull(scanRequest, cs.scanRequest);

            if (Strings.isEmpty(scanRequest.getTableName())) {
                scanRequest.setTableName(tableName);
            } else {
                checkTableName(tableName, scanRequest.getTableName());
            }

            return scanRequest;
        }
    }

    /**
     * Static factory helpers that build single-attribute {@link Condition} maps consumable by the
     * legacy v1 {@code ScanRequest.withScanFilter(...)} and {@code QueryRequest.withQueryFilter(...)} APIs.
     *
     * <p>Each method returns a {@code Map<String, Condition>} containing exactly one entry — the
     * attribute name and a {@code Condition} carrying the chosen {@link ComparisonOperator} and the
     * supplied operand(s) converted via {@link #toAttributeValue(Object)}. The map is intended to be
     * passed directly to the scan/query overloads on {@link DynamoDBExecutor}.</p>
     *
     * <p>To combine multiple attribute conditions into one filter map, use {@link #builder()}.</p>
     *
     * <p>Note that v1 query/scan filters are server-evaluated after the read, so they reduce
     * returned items but not consumed read capacity; for production workloads prefer FilterExpression
     * with key conditions and a Global/Local secondary index where possible.</p>
     */
    public static final class Filters {
        private Filters() {
            // utility class — not instantiable
        }

        private static Map<String, Condition> singleConditionMap(final String attrName, final Condition condition) {
            final Map<String, Condition> map = N.newLinkedHashMap(1);
            map.put(attrName, condition);
            return map;
        }

        /**
         * Creates an equality condition for the specified attribute.
         * Matches items where the attribute value equals the provided value.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.eq("status", "active");
         * // Matches all items where status = "active"
         * }</pre>
         *
         * @param attrName the name of the attribute to compare
         * @param attrValue the value to compare against
         * @return a Map containing the equality condition for use in DynamoDB operations
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or if a value being converted is {@code Float.NaN},
         *         {@code Double.NaN}, or a floating-point infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public static Map<String, Condition> eq(final String attrName, final Object attrValue) throws IllegalArgumentException, RuntimeException {
            N.checkArgNotEmpty(attrName, cs.attrName);

            return singleConditionMap(attrName,
                    new Condition().withComparisonOperator(ComparisonOperator.EQ).withAttributeValueList(toAttributeValue(attrValue)));
        }

        /**
         * Creates a not-equal condition for the specified attribute.
         * Matches items where the attribute value does not equal the provided value.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.ne("status", "deleted");
         * // Matches all items where status != "deleted"
         * }</pre>
         *
         * @param attrName the name of the attribute to compare
         * @param attrValue the value to compare against
         * @return a Map containing the not-equal condition for use in DynamoDB operations
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or if a value being converted is {@code Float.NaN},
         *         {@code Double.NaN}, or a floating-point infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public static Map<String, Condition> ne(final String attrName, final Object attrValue) throws IllegalArgumentException, RuntimeException {
            N.checkArgNotEmpty(attrName, cs.attrName);

            return singleConditionMap(attrName,
                    new Condition().withComparisonOperator(ComparisonOperator.NE).withAttributeValueList(toAttributeValue(attrValue)));
        }

        /**
         * Creates a greater-than condition for the specified attribute.
         * Matches items where the attribute value is greater than the provided value.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.gt("age", 18);
         * // Matches all items where age > 18
         * }</pre>
         *
         * @param attrName the name of the attribute to compare
         * @param attrValue the value to compare against
         * @return a Map containing the greater-than condition for use in DynamoDB operations
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or if a value being converted is {@code Float.NaN},
         *         {@code Double.NaN}, or a floating-point infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public static Map<String, Condition> gt(final String attrName, final Object attrValue) throws IllegalArgumentException, RuntimeException {
            N.checkArgNotEmpty(attrName, cs.attrName);

            return singleConditionMap(attrName,
                    new Condition().withComparisonOperator(ComparisonOperator.GT).withAttributeValueList(toAttributeValue(attrValue)));
        }

        /**
         * Creates a greater-than-or-equal condition for the specified attribute.
         * Matches items where the attribute value is greater than or equal to the provided value.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.ge("score", 60);
         * // Matches all items where score >= 60
         * }</pre>
         *
         * @param attrName the name of the attribute to compare
         * @param attrValue the value to compare against
         * @return a Map containing the greater-than-or-equal condition for use in DynamoDB operations
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or if a value being converted is {@code Float.NaN},
         *         {@code Double.NaN}, or a floating-point infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public static Map<String, Condition> ge(final String attrName, final Object attrValue) throws IllegalArgumentException, RuntimeException {
            N.checkArgNotEmpty(attrName, cs.attrName);

            return singleConditionMap(attrName,
                    new Condition().withComparisonOperator(ComparisonOperator.GE).withAttributeValueList(toAttributeValue(attrValue)));
        }

        /**
         * Creates a less-than condition for the specified attribute.
         * Matches items where the attribute value is less than the provided value.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.lt("price", 100);
         * // Matches all items where price < 100
         * }</pre>
         *
         * @param attrName the name of the attribute to compare
         * @param attrValue the value to compare against
         * @return a Map containing the less-than condition for use in DynamoDB operations
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or if a value being converted is {@code Float.NaN},
         *         {@code Double.NaN}, or a floating-point infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public static Map<String, Condition> lt(final String attrName, final Object attrValue) throws IllegalArgumentException, RuntimeException {
            N.checkArgNotEmpty(attrName, cs.attrName);

            return singleConditionMap(attrName,
                    new Condition().withComparisonOperator(ComparisonOperator.LT).withAttributeValueList(toAttributeValue(attrValue)));
        }

        /**
         * Creates a less-than-or-equal condition for the specified attribute.
         * Matches items where the attribute value is less than or equal to the provided value.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.le("quantity", 10);
         * // Matches all items where quantity <= 10
         * }</pre>
         *
         * @param attrName the name of the attribute to compare
         * @param attrValue the value to compare against
         * @return a Map containing the less-than-or-equal condition for use in DynamoDB operations
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or if a value being converted is {@code Float.NaN},
         *         {@code Double.NaN}, or a floating-point infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public static Map<String, Condition> le(final String attrName, final Object attrValue) throws IllegalArgumentException, RuntimeException {
            N.checkArgNotEmpty(attrName, cs.attrName);

            return singleConditionMap(attrName,
                    new Condition().withComparisonOperator(ComparisonOperator.LE).withAttributeValueList(toAttributeValue(attrValue)));
        }

        /**
         * Creates a between condition for the specified attribute.
         * Matches items where the attribute value is between the two provided values (inclusive).
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.bt("age", 18, 65);
         * // Matches all items where age >= 18 AND age <= 65
         * }</pre>
         *
         * @param attrName the name of the attribute to compare
         * @param minAttrValue the minimum value (inclusive)
         * @param maxAttrValue the maximum value (inclusive)
         * @return a Map containing the between condition for use in DynamoDB operations
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or if a value being converted is {@code Float.NaN},
         *         {@code Double.NaN}, or a floating-point infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public static Map<String, Condition> bt(final String attrName, final Object minAttrValue, final Object maxAttrValue)
                throws IllegalArgumentException, RuntimeException {
            N.checkArgNotEmpty(attrName, cs.attrName);

            return singleConditionMap(attrName, new Condition().withComparisonOperator(ComparisonOperator.BETWEEN)
                    .withAttributeValueList(toAttributeValue(minAttrValue), toAttributeValue(maxAttrValue)));
        }

        /**
         * Creates a {@link ComparisonOperator#NULL} condition for the specified attribute.
         * Matches items where the attribute does <em>not exist</em> on the item. The legacy {@code NULL} operator tests
         * nonexistence only: an attribute whose value is the DynamoDB {@code NULL} data type still <em>exists</em> (for
         * example a {@code null} value that {@link DynamoDBExecutor#toItem(Object)} writes for a {@code Map} entry), so it
         * is not matched.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.isNull("deletedAt");
         * // Matches all items that do not have a "deletedAt" attribute
         * }</pre>
         *
         * @param attrName the name of the attribute to check
         * @return a Map containing the NULL condition for use in DynamoDB scan/query filters
         * @throws IllegalArgumentException if {@code attrName} is null or empty
         */
        public static Map<String, Condition> isNull(final String attrName) throws IllegalArgumentException {
            N.checkArgNotEmpty(attrName, cs.attrName);

            return singleConditionMap(attrName, new Condition().withComparisonOperator(ComparisonOperator.NULL));
        }

        /**
         * Creates a {@link ComparisonOperator#NOT_NULL} condition for the specified attribute.
         * Matches items where the attribute <em>exists</em> on the item, also when its value is the DynamoDB {@code NULL}
         * data type.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.notNull("email");
         * // Matches all items that have an "email" attribute
         * }</pre>
         *
         * @param attrName the name of the attribute to check
         * @return a Map containing the NOT_NULL condition for use in DynamoDB scan/query filters
         * @throws IllegalArgumentException if {@code attrName} is null or empty
         */
        public static Map<String, Condition> notNull(final String attrName) throws IllegalArgumentException {
            N.checkArgNotEmpty(attrName, cs.attrName);

            return singleConditionMap(attrName, new Condition().withComparisonOperator(ComparisonOperator.NOT_NULL));
        }

        /**
         * Creates a contains condition for the specified attribute.
         * For strings, matches items where the attribute value contains the specified substring.
         * For sets, matches items where the set contains the specified value.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.contains("tags", "important");
         * // Matches items where tags contains "important"
         * }</pre>
         *
         * @param attrName the name of the attribute to check
         * @param attrValue the value or substring to search for
         * @return a Map containing the contains condition for use in DynamoDB operations
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or if a value being converted is {@code Float.NaN},
         *         {@code Double.NaN}, or a floating-point infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public static Map<String, Condition> contains(final String attrName, final Object attrValue) throws IllegalArgumentException, RuntimeException {
            N.checkArgNotEmpty(attrName, cs.attrName);

            return singleConditionMap(attrName,
                    new Condition().withComparisonOperator(ComparisonOperator.CONTAINS).withAttributeValueList(toAttributeValue(attrValue)));
        }

        /**
         * Creates a not-contains condition for the specified attribute.
         * For strings, matches items where the attribute value does not contain the specified substring.
         * For sets, matches items where the set does not contain the specified value.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.notContains("description", "deprecated");
         * // Matches items where description doesn't contain "deprecated"
         * }</pre>
         *
         * @param attrName the name of the attribute to check
         * @param attrValue the value or substring to search for
         * @return a Map containing the not-contains condition for use in DynamoDB operations
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or if a value being converted is {@code Float.NaN},
         *         {@code Double.NaN}, or a floating-point infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public static Map<String, Condition> notContains(final String attrName, final Object attrValue) throws IllegalArgumentException, RuntimeException {
            N.checkArgNotEmpty(attrName, cs.attrName);

            return singleConditionMap(attrName,
                    new Condition().withComparisonOperator(ComparisonOperator.NOT_CONTAINS).withAttributeValueList(toAttributeValue(attrValue)));
        }

        /**
         * Creates a begins-with condition for the specified attribute.
         * Matches items where a String or Binary attribute value begins with the specified prefix.
         * Use a {@link ByteBuffer} for a binary prefix.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.beginsWith("email", "admin@");
         * // Matches all items where email starts with "admin@"
         * }</pre>
         *
         * @param attrName the name of the attribute to check
         * @param attrValue the prefix to match
         * @return a Map containing the begins-with condition for use in DynamoDB operations
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or if a value being converted is {@code Float.NaN},
         *         {@code Double.NaN}, or a floating-point infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public static Map<String, Condition> beginsWith(final String attrName, final Object attrValue) throws IllegalArgumentException, RuntimeException {
            N.checkArgNotEmpty(attrName, cs.attrName);

            return singleConditionMap(attrName,
                    new Condition().withComparisonOperator(ComparisonOperator.BEGINS_WITH).withAttributeValueList(toAttributeValue(attrValue)));
        }

        /**
         * Creates an IN condition for the specified attribute using varargs.
         * Matches items where the attribute value equals any of the provided values.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.in("status", "active", "pending", "processing");
         * // Matches items where status is "active", "pending", or "processing"
         * }</pre>
         *
         * @param attrName the name of the attribute to check
         * @param attrValues variable number of values to match against
         * @return a Map containing the IN condition for use in DynamoDB operations
         * @throws IllegalArgumentException if {@code attrName} or {@code attrValues} is null or empty, or if a value being converted is
         *         {@code Float.NaN}, {@code Double.NaN}, or a floating-point infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding a condition value
         */
        public static Map<String, Condition> in(final String attrName, final Object... attrValues) throws IllegalArgumentException, RuntimeException {
            final Map<String, Condition> result = N.newLinkedHashMap(1);

            in(result, attrName, attrValues);

            return result;
        }

        /**
         * Creates an IN condition for the specified attribute using a Collection.
         * Matches items where the attribute value equals any value in the collection.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * List<String> statuses = Arrays.asList("active", "pending", "processing");
         * Map<String, Condition> filter = Filters.in("status", statuses);
         * // Matches items where status is in the list
         * }</pre>
         *
         * @param attrName the name of the attribute to check
         * @param attrValues collection of values to match against
         * @return a Map containing the IN condition for use in DynamoDB operations
         * @throws IllegalArgumentException if {@code attrName} or {@code attrValues} is null or empty, or if a value being converted is
         *         {@code Float.NaN}, {@code Double.NaN}, or a floating-point infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding a condition value
         */
        public static Map<String, Condition> in(final String attrName, final Collection<?> attrValues) throws IllegalArgumentException, RuntimeException {
            final Map<String, Condition> result = N.newLinkedHashMap(1);

            in(result, attrName, attrValues);

            return result;
        }

        /**
         * Adds an IN condition for the specified attribute to the supplied output map.
         *
         * @param output the map to add the condition to; must not be {@code null}
         * @param attrName the name of the attribute to check; must not be empty
         * @param attrValues variable number of values to match against; must not be null or empty
         * @throws IllegalArgumentException if {@code attrName} or {@code attrValues} is null or empty, or a condition value is a floating-point NaN or infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        static void in(final Map<String, Condition> output, final String attrName, final Object... attrValues)
                throws IllegalArgumentException, RuntimeException {
            N.checkArgNotEmpty(attrName, cs.attrName);
            N.checkArgNotEmpty(attrValues, cs.attrValues);

            final AttributeValue[] attributeValueList = new AttributeValue[attrValues.length];

            for (int i = 0, len = attrValues.length; i < len; i++) {
                attributeValueList[i] = toAttributeValue(attrValues[i]);
            }

            final Condition cond = new Condition().withComparisonOperator(ComparisonOperator.IN).withAttributeValueList(attributeValueList);

            output.put(attrName, cond);
        }

        /**
         * Adds an IN condition for the specified attribute to the supplied output map.
         *
         * @param output the map to add the condition to; must not be {@code null}
         * @param attrName the name of the attribute to check; must not be empty
         * @param attrValues collection of values to match against; must not be null or empty
         * @throws IllegalArgumentException if {@code attrName} or {@code attrValues} is null or empty, or a condition value is a floating-point NaN or infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        static void in(final Map<String, Condition> output, final String attrName, final Collection<?> attrValues)
                throws IllegalArgumentException, RuntimeException {
            N.checkArgNotEmpty(attrName, cs.attrName);
            N.checkArgNotEmpty(attrValues, cs.attrValues);

            // Build a List rather than a fixed-size array so concurrent collections that grow or shrink
            // during iteration cannot trigger ArrayIndexOutOfBoundsException or leave trailing nulls.
            final List<AttributeValue> attributeValueList = batchBuffer(attrValues);

            for (final Object attrValue : attrValues) {
                attributeValueList.add(toAttributeValue(attrValue));
            }

            N.checkArgNotEmpty(attributeValueList, cs.attrValues);

            final Condition cond = new Condition().withComparisonOperator(ComparisonOperator.IN).withAttributeValueList(attributeValueList);

            output.put(attrName, cond);
        }

        /**
         * Creates a new ConditionBuilder for constructing complex filter conditions.
         * The builder allows chaining multiple conditions together for a single scan or query operation.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filters = Filters.builder()
         *     .eq("status", "active")
         *     .gt("age", 18)
         *     .notNull("email")
         *     .build();
         * }</pre>
         *
         * @return a new ConditionBuilder instance
         */
        public static ConditionBuilder builder() {
            return new ConditionBuilder();
        }
    }

    /**
     * Fluent builder that accumulates per-attribute {@link Condition}s into a single
     * {@code Map<String, Condition>} suitable for v1 {@code ScanRequest.withScanFilter(...)} or
     * {@code QueryRequest.withQueryFilter(...)}.
     *
     * <p>Because the underlying map is keyed by attribute name, adding a second condition for the
     * same attribute will overwrite the first. Instances are <em>not</em> thread-safe and are
     * single-use — see {@link #build()} for the drain-on-build contract.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, Condition> filters = Filters.builder()
     *     .eq("status", "active")
     *     .gt("age", 18)
     *     .le("price", 100)
     *     .build();
     * }</pre>
     *
     */
    public static final class ConditionBuilder {
        private Map<String, Condition> condMap;

        /**
         * Checks that this builder still owns its condition map.
         *
         * @throws IllegalStateException if {@link #build()} has already detached the map
         */
        private void assertNotBuilt() throws IllegalStateException {
            if (condMap == null) {
                throw new IllegalStateException("This condition builder has already been built");
            }
        }

        /**
         * Constructs a new ConditionBuilder instance.
         *
         * <p>Initializes an empty condition map that will be populated through the builder methods.</p>
         */
        ConditionBuilder() {
            condMap = new LinkedHashMap<>();
        }

        /**
         * Creates a new ConditionBuilder instance.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filters = ConditionBuilder.create().eq("status", "ACTIVE").build();
         * }</pre>
         *
         * @return a new ConditionBuilder instance
         * @deprecated Use {@link Filters#builder()} instead.
         */
        @Deprecated
        public static ConditionBuilder create() {
            return new ConditionBuilder();
        }

        /**
         * Adds an equality condition for the specified attribute.
         * Matches items where the attribute value equals the provided value.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.builder().eq("status", "active").build();
         * // filter.get("status") -> Condition with EQ operator and one value "active"
         *
         * // Chains with other conditions; returns the same builder for fluent use.
         * ConditionBuilder b = Filters.builder().eq("status", "active").gt("age", 18);
         * }</pre>
         *
         * @param attrName the name of the attribute to compare
         * @param attrValue the value to compare against
         * @return this builder for method chaining
         * @throws IllegalStateException if {@link #build()} has already detached this builder's condition map
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or a condition value is a floating-point NaN or infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public ConditionBuilder eq(final String attrName, final Object attrValue) throws IllegalStateException, IllegalArgumentException, RuntimeException {
            assertNotBuilt();
            N.checkArgNotEmpty(attrName, cs.attrName);

            condMap.put(attrName, new Condition().withComparisonOperator(ComparisonOperator.EQ).withAttributeValueList(toAttributeValue(attrValue)));

            return this;
        }

        /**
         * Adds a not-equal condition for the specified attribute.
         * Matches items where the attribute value does not equal the provided value.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.builder().ne("status", "deleted").build();
         * // filter.get("status") -> Condition with NE operator and one value "deleted"
         *
         * // Re-adding the same attribute overwrites the prior condition for that attribute.
         * Map<String, Condition> f = Filters.builder().eq("x", 1).ne("x", 2).build();
         * // f has a single entry "x" -> NE 2 (the eq was replaced)
         * }</pre>
         *
         * @param attrName the name of the attribute to compare
         * @param attrValue the value to compare against
         * @return this builder for method chaining
         * @throws IllegalStateException if {@link #build()} has already detached this builder's condition map
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or a condition value is a floating-point NaN or infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public ConditionBuilder ne(final String attrName, final Object attrValue) throws IllegalStateException, IllegalArgumentException, RuntimeException {
            assertNotBuilt();
            N.checkArgNotEmpty(attrName, cs.attrName);

            condMap.put(attrName, new Condition().withComparisonOperator(ComparisonOperator.NE).withAttributeValueList(toAttributeValue(attrValue)));

            return this;
        }

        /**
         * Adds a greater-than condition for the specified attribute.
         * Matches items where the attribute value is greater than the provided value.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.builder().gt("age", 18).build();
         * // filter.get("age") -> Condition with GT operator and value "18" (numbers stored as N strings)
         * }</pre>
         *
         * @param attrName the name of the attribute to compare
         * @param attrValue the value to compare against
         * @return this builder for method chaining
         * @throws IllegalStateException if {@link #build()} has already detached this builder's condition map
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or a condition value is a floating-point NaN or infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public ConditionBuilder gt(final String attrName, final Object attrValue) throws IllegalStateException, IllegalArgumentException, RuntimeException {
            assertNotBuilt();
            N.checkArgNotEmpty(attrName, cs.attrName);

            condMap.put(attrName, new Condition().withComparisonOperator(ComparisonOperator.GT).withAttributeValueList(toAttributeValue(attrValue)));

            return this;
        }

        /**
         * Adds a greater-than-or-equal condition for the specified attribute.
         * Matches items where the attribute value is greater than or equal to the provided value.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.builder().ge("score", 60).build();
         * // filter.get("score") -> Condition with GE operator and value "60"
         * }</pre>
         *
         * @param attrName the name of the attribute to compare
         * @param attrValue the value to compare against
         * @return this builder for method chaining
         * @throws IllegalStateException if {@link #build()} has already detached this builder's condition map
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or a condition value is a floating-point NaN or infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public ConditionBuilder ge(final String attrName, final Object attrValue) throws IllegalStateException, IllegalArgumentException, RuntimeException {
            assertNotBuilt();
            N.checkArgNotEmpty(attrName, cs.attrName);

            condMap.put(attrName, new Condition().withComparisonOperator(ComparisonOperator.GE).withAttributeValueList(toAttributeValue(attrValue)));

            return this;
        }

        /**
         * Adds a less-than condition for the specified attribute.
         * Matches items where the attribute value is less than the provided value.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.builder().lt("price", 100).build();
         * // filter.get("price") -> Condition with LT operator and value "100"
         * }</pre>
         *
         * @param attrName the name of the attribute to compare
         * @param attrValue the value to compare against
         * @return this builder for method chaining
         * @throws IllegalStateException if {@link #build()} has already detached this builder's condition map
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or a condition value is a floating-point NaN or infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public ConditionBuilder lt(final String attrName, final Object attrValue) throws IllegalStateException, IllegalArgumentException, RuntimeException {
            assertNotBuilt();
            N.checkArgNotEmpty(attrName, cs.attrName);

            condMap.put(attrName, new Condition().withComparisonOperator(ComparisonOperator.LT).withAttributeValueList(toAttributeValue(attrValue)));

            return this;
        }

        /**
         * Adds a less-than-or-equal condition for the specified attribute.
         * Matches items where the attribute value is less than or equal to the provided value.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.builder().le("quantity", 10).build();
         * // filter.get("quantity") -> Condition with LE operator and value "10"
         * }</pre>
         *
         * @param attrName the name of the attribute to compare
         * @param attrValue the value to compare against
         * @return this builder for method chaining
         * @throws IllegalStateException if {@link #build()} has already detached this builder's condition map
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or a condition value is a floating-point NaN or infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public ConditionBuilder le(final String attrName, final Object attrValue) throws IllegalStateException, IllegalArgumentException, RuntimeException {
            assertNotBuilt();
            N.checkArgNotEmpty(attrName, cs.attrName);

            condMap.put(attrName, new Condition().withComparisonOperator(ComparisonOperator.LE).withAttributeValueList(toAttributeValue(attrValue)));

            return this;
        }

        /**
         * Adds a between condition for the specified attribute.
         * Matches items where the attribute value is between the two provided values (inclusive).
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.builder().bt("age", 18, 65).build();
         * // filter.get("age") -> Condition with BETWEEN operator and two values ["18", "65"]
         * }</pre>
         *
         * @param attrName the name of the attribute to compare
         * @param minAttrValue the minimum value (inclusive)
         * @param maxAttrValue the maximum value (inclusive)
         * @return this builder for method chaining
         * @throws IllegalStateException if {@link #build()} has already detached this builder's condition map
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or a condition value is a floating-point NaN or infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public ConditionBuilder bt(final String attrName, final Object minAttrValue, final Object maxAttrValue)
                throws IllegalStateException, IllegalArgumentException, RuntimeException {
            assertNotBuilt();
            N.checkArgNotEmpty(attrName, cs.attrName);

            condMap.put(attrName, new Condition().withComparisonOperator(ComparisonOperator.BETWEEN)
                    .withAttributeValueList(toAttributeValue(minAttrValue), toAttributeValue(maxAttrValue)));

            return this;
        }

        /**
         * Adds a {@link ComparisonOperator#NULL} condition for the specified attribute.
         * Matches items where the attribute does not exist on the item; an attribute whose value is the DynamoDB
         * {@code NULL} data type exists, so it is not matched.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.builder().isNull("deletedAt").build();
         * // filter.get("deletedAt") -> Condition with NULL operator and no attributeValueList
         * }</pre>
         *
         * @param attrName the name of the attribute to check
         * @return this builder for method chaining
         * @throws IllegalStateException if {@link #build()} has already detached this builder's condition map
         * @throws IllegalArgumentException if {@code attrName} is null or empty
         */
        public ConditionBuilder isNull(final String attrName) throws IllegalStateException, IllegalArgumentException {
            assertNotBuilt();
            N.checkArgNotEmpty(attrName, cs.attrName);

            condMap.put(attrName, new Condition().withComparisonOperator(ComparisonOperator.NULL));

            return this;
        }

        /**
         * Adds a {@link ComparisonOperator#NOT_NULL} condition for the specified attribute.
         * Matches items where the attribute exists on the item, also when its value is the DynamoDB {@code NULL} data type.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.builder().notNull("email").build();
         * // filter.get("email") -> Condition with NOT_NULL operator and no attributeValueList
         * }</pre>
         *
         * @param attrName the name of the attribute to check
         * @return this builder for method chaining
         * @throws IllegalStateException if {@link #build()} has already detached this builder's condition map
         * @throws IllegalArgumentException if {@code attrName} is null or empty
         */
        public ConditionBuilder notNull(final String attrName) throws IllegalStateException, IllegalArgumentException {
            assertNotBuilt();
            N.checkArgNotEmpty(attrName, cs.attrName);

            condMap.put(attrName, new Condition().withComparisonOperator(ComparisonOperator.NOT_NULL));

            return this;
        }

        /**
         * Adds a contains condition for the specified attribute.
         * For strings, matches items where the attribute value contains the specified substring.
         * For sets, matches items where the set contains the specified value.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.builder().contains("tags", "important").build();
         * // filter.get("tags") -> Condition with CONTAINS operator and value "important"
         * }</pre>
         *
         * @param attrName the name of the attribute to check
         * @param attrValue the value or substring to search for
         * @return this builder for method chaining
         * @throws IllegalStateException if {@link #build()} has already detached this builder's condition map
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or a condition value is a floating-point NaN or infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public ConditionBuilder contains(final String attrName, final Object attrValue)
                throws IllegalStateException, IllegalArgumentException, RuntimeException {
            assertNotBuilt();
            N.checkArgNotEmpty(attrName, cs.attrName);

            condMap.put(attrName, new Condition().withComparisonOperator(ComparisonOperator.CONTAINS).withAttributeValueList(toAttributeValue(attrValue)));

            return this;
        }

        /**
         * Adds a not-contains condition for the specified attribute.
         * For strings, matches items where the attribute value does not contain the specified substring.
         * For sets, matches items where the set does not contain the specified value.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.builder().notContains("description", "deprecated").build();
         * // filter.get("description") -> Condition with NOT_CONTAINS operator and value "deprecated"
         * }</pre>
         *
         * @param attrName the name of the attribute to check
         * @param attrValue the value or substring to search for
         * @return this builder for method chaining
         * @throws IllegalStateException if {@link #build()} has already detached this builder's condition map
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or a condition value is a floating-point NaN or infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public ConditionBuilder notContains(final String attrName, final Object attrValue)
                throws IllegalStateException, IllegalArgumentException, RuntimeException {
            assertNotBuilt();
            N.checkArgNotEmpty(attrName, cs.attrName);

            condMap.put(attrName, new Condition().withComparisonOperator(ComparisonOperator.NOT_CONTAINS).withAttributeValueList(toAttributeValue(attrValue)));

            return this;
        }

        /**
         * Adds a begins-with condition for the specified attribute.
         * Matches items where a String or Binary attribute value begins with the specified prefix.
         * Use a {@link ByteBuffer} for a binary prefix.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.builder().beginsWith("email", "admin@").build();
         * // filter.get("email") -> Condition with BEGINS_WITH operator and value "admin@"
         * }</pre>
         *
         * @param attrName the name of the attribute to check
         * @param attrValue the prefix to match
         * @return this builder for method chaining
         * @throws IllegalStateException if {@link #build()} has already detached this builder's condition map
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or a condition value is a floating-point NaN or infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public ConditionBuilder beginsWith(final String attrName, final Object attrValue)
                throws IllegalStateException, IllegalArgumentException, RuntimeException {
            assertNotBuilt();
            N.checkArgNotEmpty(attrName, cs.attrName);

            condMap.put(attrName, new Condition().withComparisonOperator(ComparisonOperator.BEGINS_WITH).withAttributeValueList(toAttributeValue(attrValue)));

            return this;
        }

        /**
         * Adds an IN condition for the specified attribute using varargs.
         * Matches items where the attribute value equals any of the provided values.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.builder().in("status", "active", "pending").build();
         * // filter.get("status") -> Condition with IN operator and two values ["active", "pending"]
         *
         * // DynamoDB requires at least one operand for IN.
         * Filters.builder().in("status"); // throws IllegalArgumentException
         * }</pre>
         *
         * @param attrName the name of the attribute to check
         * @param attrValues variable number of values to match against
         * @return this builder for method chaining
         * @throws IllegalStateException if {@link #build()} has already detached this builder's condition map
         * @throws IllegalArgumentException if {@code attrName} or {@code attrValues} is null or empty, or a condition value is a floating-point
         *         NaN or infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public ConditionBuilder in(final String attrName, final Object... attrValues) throws IllegalStateException, IllegalArgumentException, RuntimeException {
            assertNotBuilt();
            Filters.in(condMap, attrName, attrValues);

            return this;
        }

        /**
         * Adds an IN condition for the specified attribute using a Collection.
         * Matches items where the attribute value equals any value in the collection.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * List<String> validStatuses = Arrays.asList("active", "pending");
         * builder.in("status", validStatuses)
         *        .gt("createdAt", yesterday);
         * }</pre>
         *
         * @param attrName the name of the attribute to check
         * @param attrValues collection of values to match against
         * @return this builder for method chaining
         * @throws IllegalStateException if {@link #build()} has already detached this builder's condition map
         * @throws IllegalArgumentException if {@code attrName} or {@code attrValues} is null or empty, or a condition value is a floating-point
         *         NaN or infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public ConditionBuilder in(final String attrName, final Collection<?> attrValues)
                throws IllegalStateException, IllegalArgumentException, RuntimeException {
            assertNotBuilt();
            Filters.in(condMap, attrName, attrValues);

            return this;
        }

        /**
         * Returns the accumulated {@code attrName -> Condition} map and detaches it from this builder.
         *
         * <p>After this call the builder is drained: its internal map reference is cleared, so any
         * subsequent {@code eq/ne/gt/...} or {@code build()} call on this builder instance will throw
         * {@link IllegalStateException}. Create a fresh {@link Filters#builder()} when you need
         * another condition set.</p>
         *
         * <p>The map is a mutable {@link LinkedHashMap} that iterates in the order the attributes were first added; adding
         * a second condition for an attribute replaces its condition but keeps its position.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filters = Filters.builder()
         *     .eq("status", "active")
         *     .gt("age", 18)
         *     .build();
         * // Use filters in scan or query operations
         * }</pre>
         *
         * @return the live condition map that was accumulated by this builder; may be empty if no conditions were added,
         *         never {@code null}
         * @throws IllegalStateException if {@code build()} has already been called on this builder
         */
        public Map<String, Condition> build() throws IllegalStateException {
            assertNotBuilt();

            final Map<String, Condition> result = condMap;

            condMap = null;

            return result;
        }
    }
}
