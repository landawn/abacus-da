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

package com.landawn.abacus.da.aws.dynamodb.v2;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiFunction;
import java.util.function.IntFunction;

import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.da.cs;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBExecutorBase;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.logging.LoggerFactory;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.parser.ParserUtil.BeanInfo;
import com.landawn.abacus.parser.ParserUtil.PropInfo;
import com.landawn.abacus.query.QueryUtil;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.Beans;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Fn;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.IntFunctions;
import com.landawn.abacus.util.InternalUtil;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.ObjIterator;
import com.landawn.abacus.util.RowDataset;
import com.landawn.abacus.util.Strings;
import com.landawn.abacus.util.function.Function;
import com.landawn.abacus.util.stream.Stream;

import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeAction;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.AttributeValueUpdate;
import software.amazon.awssdk.services.dynamodb.model.BatchGetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.BatchGetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemResponse;
import software.amazon.awssdk.services.dynamodb.model.ComparisonOperator;
import software.amazon.awssdk.services.dynamodb.model.Condition;
import software.amazon.awssdk.services.dynamodb.model.DeleteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.DeleteItemResponse;
import software.amazon.awssdk.services.dynamodb.model.DeleteRequest;
import software.amazon.awssdk.services.dynamodb.model.DynamoDbException;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.KeysAndAttributes;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.PutItemResponse;
import software.amazon.awssdk.services.dynamodb.model.PutRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;
import software.amazon.awssdk.services.dynamodb.model.ScanRequest;
import software.amazon.awssdk.services.dynamodb.model.ScanResponse;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemResponse;
import software.amazon.awssdk.services.dynamodb.model.WriteRequest;

/**
 * Synchronous DynamoDB executor for AWS SDK v2 providing comprehensive DynamoDB operations with modern API.
 *
 * <p>This executor serves as a high-level synchronous wrapper around AWS DynamoDB SDK v2, offering both
 * raw AttributeValue operations and automatic object mapping. Built on the modern AWS SDK v2 architecture,
 * it provides improved performance, better resource management, and enhanced type safety compared to v1 implementations.</p>
 *
 * <h2>Features and Architecture</h2>
 * <h3>AWS SDK v2 Benefits:</h3>
 * <ul>
 * <li><b>Improved Performance</b> - More efficient HTTP client and connection management</li>
 * <li><b>Better Resource Management</b> - Automatic resource cleanup and connection pooling</li>
 * <li><b>Enhanced Type Safety</b> - Builder patterns and immutable request/response objects</li>
 * <li><b>Modern API Design</b> - Fluent builders and optional value handling</li>
 * <li><b>Reduced Dependencies</b> - Smaller footprint with modular architecture</li>
 * </ul>
 *
 * <h3>Key Features:</h3>
 * <ul>
 * <li><b>Complete CRUD Operations</b> - Create, read, update, and delete with conditional operation support</li>
 * <li><b>Batch Operations</b> - Efficient batch get/write helpers (caller must respect the 25-item write / 100-item read service limits; this wrapper does not auto-split)</li>
 * <li><b>Query &amp; Scan</b> - Flexible querying with GSI/LSI support, filtering, and transparent {@code lastEvaluatedKey} pagination on list/query/stream/scan</li>
 * <li><b>Object Mapping</b> - Seamless conversion between Java objects and DynamoDB AttributeValues</li>
 * <li><b>Stream Processing</b> - Memory-efficient streaming for large result sets with pagination support</li>
 * <li><b>Type-Safe Mappers</b> - Entity-specific mappers with compile-time type checking</li>
 * <li><b>Thread Safety</b> - Fully thread-safe with efficient concurrent access patterns</li>
 * </ul>
 *
 * <h3>DynamoDB Core Concepts:</h3>
 * <ul>
 * <li><b>Partition Key (Hash Key)</b> - Primary key component determining data distribution</li>
 * <li><b>Sort Key (Range Key)</b> - Optional secondary key component for composite keys</li>
 * <li><b>Global Secondary Index (GSI)</b> - Alternative access patterns with different keys</li>
 * <li><b>Local Secondary Index (LSI)</b> - Alternative sort key sharing same partition key</li>
 * <li><b>Eventually Consistent Reads</b> - Default read model with better performance</li>
 * <li><b>Strongly Consistent Reads</b> - Guaranteed latest data with higher cost</li>
 * <li><b>Conditional Operations</b> - Atomic operations with condition expressions</li>
 * </ul>
 *
 * <h3>Performance Characteristics:</h3>
 * <ul>
 * <li>Batch operations: Up to 25 items for writes, 100 items for reads</li>
 * <li>Query operations: More efficient than Scan for targeted retrieval</li>
 * <li>Scan operations: Full table traversal with filtering capabilities</li>
 * <li>Projection expressions: Retrieve only required attributes for efficiency</li>
 * <li>Pagination: Automatic handling of large result sets</li>
 * </ul>
 *
 * <h3>Thread Safety &amp; Concurrency:</h3>
 * <p>This executor is fully thread-safe and optimized for concurrent access. The underlying DynamoDbClient
 * uses connection pooling and is designed for high-throughput scenarios with multiple threads.</p>
 *
 * <p><b>Usage Examples:</b></p>
 * <pre>{@code
 * // Initialize executor with v2 client
 * DynamoDbClient client = DynamoDbClient.builder()
 *     .region(Region.US_EAST_1)
 *     .build();
 * DynamoDBExecutor executor = new DynamoDBExecutor(client);
 *
 * // Entity-based operations
 * User user = new User("123", "John Doe", 30);
 * executor.mapper(User.class).putItem(user);
 * User retrieved = executor.mapper(User.class).getItem(user);
 *
 * // Raw operations with builders
 * GetItemRequest request = GetItemRequest.builder()
 *     .tableName("Users")
 *     .key(asKey("userId", "123"))
 *     .consistentRead(true)
 *     .build();
 * User result = executor.getItem(request, User.class);
 *
 * // Query with expression builders
 * QueryRequest query = QueryRequest.builder()
 *     .tableName("Users")
 *     .keyConditionExpression("userId = :userId")
 *     .expressionAttributeValues(Map.of(
 *         ":userId", AttributeValue.fromS("123")
 *     ))
 *     .build();
 * List<User> users = executor.list(query, User.class);
 * }</pre>
 *
 * <h3>Migration from v1:</h3>
 * <p>The operation names resemble the v1 executor, but the client, request, response, and attribute types belong to
 * AWS SDK v2 and are not interchangeable with v1 types. A {@code byte[]} is written as a binary attribute here;
 * the v1 executor writes it as text. The asynchronous facade uses {@link java.util.concurrent.CompletableFuture}.</p>
 *
 * <p><b>Collection rows:</b> reads with a collection row class decode each attribute in the item's iteration order.
 * {@link java.util.concurrent.ArrayBlockingQueue} rows have capacity for all attributes (one for an empty projected row)
 * and reject null values. {@link java.util.concurrent.CopyOnWriteArrayList} rows preserve nulls and duplicates and are
 * constructed in bulk, avoiding a backing-array copy for every attribute. Attribute iteration order is not a service
 * guarantee; use a bean or map row when values must be identified by name.</p>
 *
 * <p><b>Naming convention:</b> this executor mirrors the AWS DynamoDB SDK (v2) vocabulary
 * ({@code getItem}, {@code batchGetItem}, {@code query}, {@code scan}, {@code putItem},
 * {@code updateItem}, {@code deleteItem}, {@code batchWriteItem}), augmented with a few abacus-style
 * conveniences ({@code list}/{@code stream} returning mapped results, {@code query} returning a
 * {@code Dataset}). It does <i>not</i> adopt the abacus "house" CRUD vocabulary
 * ({@code findFirst}/{@code insert}/{@code update}/{@code delete}) used by the {@code Condition}-based
 * executors such as Cassandra and BigQuery.</p>
 *
 * @see <a href="https://sdk.amazonaws.com/java/api/latest/software/amazon/awssdk/services/dynamodb/DynamoDbClient.html">DynamoDbClient</a>
 * @see <a href="https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/">DynamoDB Developer Guide</a>
 * @see <a href="https://aws.amazon.com/blogs/developer/aws-sdk-for-java-2-x-released/">AWS SDK v2 Release Notes</a>
 */
public final class DynamoDBExecutor extends DynamoDBExecutorBase {

    private static final Logger logger = LoggerFactory.getLogger(DynamoDBExecutor.class);

    // Shared by every item toAttributeValue builds: safe only because an SDK v2 AttributeValue is immutable (it has no setters,
    // and its toBuilder() copies). Do not port this to SDK v1, whose AttributeValue is mutable (setS, withNULL, ...): a caller
    // changing one item's value would change it in every other item.
    private static final AttributeValue ATTR_NULL = AttributeValue.fromNul(true);
    private static final AttributeValue ATTR_TRUE = AttributeValue.fromBool(true);
    private static final AttributeValue ATTR_FALSE = AttributeValue.fromBool(false);

    static {
        final BiFunction<AttributeValue, Class<?>, Object> converter = DynamoDBExecutor::toValue;

        N.registerConverter(AttributeValue.class, converter);
    }

    private final DynamoDbClient dynamoDBClient;

    /**
     * Constructs a new DynamoDBExecutor with the specified AWS SDK v2 DynamoDB client.
     *
     * <p>The executor will use the provided client for all DynamoDB operations, inheriting
     * its configuration including region, credentials, retry strategy, endpoint configuration,
     * and HTTP client settings. The client should be properly configured before passing
     * to this constructor.</p>
     *
     * <p><b>Client Configuration Best Practices:</b></p>
     * <ul>
     * <li>Configure appropriate AWS credentials (IAM roles, profiles, or explicit credentials)</li>
     * <li>Set the correct AWS region for your DynamoDB tables</li>
     * <li>Configure retry strategy and timeout settings for your use case</li>
     * <li>Optimize HTTP client settings for expected load (connection pool size, timeouts)</li>
     * <li>Enable SDK metrics and logging for monitoring and debugging</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * DynamoDbClient client = DynamoDbClient.builder()
     *     .region(Region.US_EAST_1)
     *     .credentialsProvider(DefaultCredentialsProvider.create())
     *     .overrideConfiguration(ClientOverrideConfiguration.builder()
     *         .retryStrategy(retry -> retry.maxAttempts(4))   // the first attempt plus up to 3 retries
     *         .build())
     *     .build();
     * DynamoDBExecutor executor = new DynamoDBExecutor(client);
     * }</pre>
     *
     * @param dynamoDBClient the AWS SDK v2 DynamoDB client to use for operations. Must not be null.
     * @throws IllegalArgumentException if dynamoDBClient is null
     */
    public DynamoDBExecutor(final DynamoDbClient dynamoDBClient) throws IllegalArgumentException {
        if (dynamoDBClient == null) {
            throw new IllegalArgumentException("dynamoDBClient cannot be null");
        }
        this.dynamoDBClient = dynamoDBClient;
    }

    /**
     * Returns the underlying DynamoDB client used by this executor.
     *
     * <p>This provides direct access to the AWS SDK v2 DynamoDbClient for operations not covered
     * by this executor or for advanced configuration. The v2 client offers improved performance
     * and additional features compared to the v1 client.</p>
     *
     * <p><b>Direct Client Capabilities:</b></p>
     * <ul>
     * <li>Table management operations (create, delete, describe, update)</li>
     * <li>Global Secondary Index management</li>
     * <li>Stream operations and change data capture</li>
     * <li>Advanced pagination with response iterators</li>
     * <li>Waiter utilities for table state changes</li>
     * <li>Enhanced error handling with specific exception types</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * DynamoDbClient client = executor.dynamoDBClient();
     *
     * // Table management
     * ListTablesResponse tables = client.listTables();
     *
     * // Wait for table to become active
     * client.waiter().waitUntilTableExists(DescribeTableRequest.builder()
     *     .tableName("MyTable")
     *     .build());
     *
     * // Advanced pagination
     * ScanIterable scanResults = client.scanPaginator(ScanRequest.builder()
     *     .tableName("MyTable")
     *     .build());
     * }</pre>
     *
     * @return the DynamoDbClient instance used by this executor, never null
     * @see DynamoDbClient
     */
    public DynamoDbClient dynamoDBClient() {
        return dynamoDBClient;
    }

    /**
     * Creates an asynchronous executor backed by the given async client — the v2 counterpart of the
     * v1 {@code DynamoDBExecutor.async()} bridge.
     *
     * <p>Unlike the v1 SDK, where a single {@code AmazonDynamoDB} client serves both styles (so the
     * v1 bridge takes no arguments), the AWS SDK v2 splits the client into {@link DynamoDbClient} and
     * {@link DynamoDbAsyncClient}. An async executor therefore cannot be derived from this executor's
     * synchronous client; the sibling async client must be supplied. A new
     * {@link AsyncDynamoDBExecutor} is created on every call — cache it if you bridge frequently.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * DynamoDbAsyncClient asyncClient = DynamoDbAsyncClient.create();
     * AsyncDynamoDBExecutor asyncExecutor = executor.async(asyncClient);
     *
     * CompletableFuture<Map<String, Object>> future = asyncExecutor.getItem("MyTable", key);
     * }</pre>
     *
     * @param dynamoDBAsyncClient the async client to back the returned executor (must not be null)
     * @return a new {@link AsyncDynamoDBExecutor} backed by {@code dynamoDBAsyncClient}
     * @throws IllegalArgumentException if {@code dynamoDBAsyncClient} is null
     * @see AsyncDynamoDBExecutor#sync(DynamoDbClient)
     */
    public AsyncDynamoDBExecutor async(final DynamoDbAsyncClient dynamoDBAsyncClient) throws IllegalArgumentException {
        N.checkArgNotNull(dynamoDBAsyncClient, cs.dynamoDBAsyncClient);

        return new AsyncDynamoDBExecutor(dynamoDBAsyncClient);
    }

    @SuppressWarnings("rawtypes")
    private final Map<Class<?>, Mapper> mapperPool = new ConcurrentHashMap<>();

    /**
     * Creates a type-safe mapper for the specified entity class with automatic table name detection.
     *
     * <p>This method creates a cached mapper that provides type-safe operations for a specific
     * entity class using AWS SDK v2. The table name is automatically derived from @Table annotations
     * on the class, and the mapper uses CAMEL_CASE naming policy by default for attribute
     * name conversion.</p>
     *
     * <p><b>Entity Class Requirements:</b></p>
     * <ul>
     * <li>Must be annotated with @Table, @javax.persistence.Table, or @jakarta.persistence.Table</li>
     * <li>Must expose its properties through getters or record accessors (they are read when an item is written)</li>
     * <li>Must declare one ID property (partition key) or two (partition and sort key): the properties annotated with
     *     {@code @Id} or {@code @ReadOnlyId} (or a JPA {@code @Id}); when no property is annotated, a property named
     *     {@code id} of type {@code int}/{@code Integer}, {@code long}/{@code Long}, {@code String},
     *     {@code java.sql.Timestamp} or {@code UUID} is the ID by convention</li>
     * <li>Must be constructible when an item is read: through a no-args constructor (which may be private) and setters or
     *     public non-final fields; or, for a class abacus-common treats as immutable (one with no setter and no public non-final
     *     field, even if it has a no-args constructor, or one without a no-args constructor), through a builder, a record's
     *     canonical constructor, or a constructor taking all its properties (or, failing that, if it has computed getter-only
     *     properties, its field-backed properties) in declaration order; a record's helper getters and such computed
     *     properties are not constructor arguments and are ignored on read. A concrete class that can be built none of these
     *     ways (for example a class with getters only and a no-args constructor) is still written, updated and deleted through
     *     its mapper, but every read method of the mapper refuses it with {@link IllegalArgumentException}, since no item could
     *     be read into it</li>
     * </ul>
     *
     * <p><b>Mapper Features with AWS SDK v2:</b></p>
     * <ul>
     * <li>Type-safe CRUD operations with compile-time checking</li>
     * <li>Automatic conversion between Java objects and DynamoDB items</li>
     * <li>Enhanced performance with v2 SDK optimizations</li>
     * <li>Immutable request objects for better thread safety</li>
     * <li>Built-in support for batch operations</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * @Table("Users")
     * public class User {
     *     @Id
     *     private String userId;
     *     private String name;
     *     private String email;
     *     // getters and setters...
     * }
     *
     * DynamoDBExecutor.Mapper<User> userMapper = executor.mapper(User.class);
     *
     * // Type-safe operations
     * User newUser = new User();
     * newUser.setUserId("user123");
     * newUser.setName("John Doe");
     *
     * userMapper.putItem(newUser);
     * User retrieved = userMapper.getItem(newUser);
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetEntityClass the entity class to create mapper for. Must be annotated with @Table. Must not be null.
     * @return a cached Mapper instance for the specified entity class, never null
     * @throws IllegalArgumentException if {@code targetEntityClass} is null, is not a bean class or is a {@link Map} type (an entity-annotated
     *         {@code Map} subclass included), is missing {@code @Table}, does not declare one or two ID properties, or two IDs map to the
     *         same DynamoDB attribute name, or a non-ID property maps to a key attribute name
     * @see #mapper(Class, String, NamingPolicy)
     */
    public <T> Mapper<T> mapper(final Class<T> targetEntityClass) throws IllegalArgumentException {
        N.checkArgNotNull(targetEntityClass, cs.targetEntityClass);

        @SuppressWarnings("unchecked")
        Mapper<T> result = mapperPool.computeIfAbsent(targetEntityClass, cls -> {
            // The Mapper constructor repeats this check, but the class must be refused before its table name is read: an
            // @Entity-annotated Map subclass passes Beans.isBeanClass, so without @Table it was told to add @Table (which only
            // led to the constructor's rejection), and a non-bean class failed in getBeanInfo with another message.
            N.checkArgument(Beans.isBeanClass(cls) && !Map.class.isAssignableFrom(cls), "{} is not an entity class with getter/setter method",
                    ClassUtil.getCanonicalClassName(cls));

            final BeanInfo entityInfo = ParserUtil.getBeanInfo(cls);

            if (entityInfo.tableName.isEmpty()) {
                throw new IllegalArgumentException("Entity class " + ClassUtil.getCanonicalClassName(cls)
                        + " must be annotated with @Table (com.landawn.abacus.annotation, javax.persistence, or jakarta.persistence). Alternatively, use DynamoDBExecutor.mapper(Class<T> targetEntityClass, String tableName, NamingPolicy namingPolicy)");
            }

            return mapper(cls, entityInfo.tableName.get(), NamingPolicy.CAMEL_CASE);
        });

        return result;
    }

    /**
     * Creates a type-safe mapper for the specified entity class with explicit table name and naming policy.
     *
     * <p>This method creates a mapper with full customization of table name and attribute naming policy
     * using AWS SDK v2. Unlike the single-parameter version, this doesn't require @Table annotations and
     * allows complete control over table mapping. Each call creates a new mapper instance (not cached).</p>
     *
     * <p><b>Naming Policy Options:</b></p>
     * <ul>
     * <li><b>CAMEL_CASE</b> - "userName" → "userName" (DynamoDB standard)</li>
     * <li><b>UPPER_CAMEL_CASE</b> - "userName" → "UserName"</li>
     * <li><b>SNAKE_CASE</b> - "userName" → "user_name"</li>
     * <li><b>SCREAMING_SNAKE_CASE</b> - "userName" → "USER_NAME"</li>
     * <li><b>KEBAB_CASE</b> - "userName" → "user-name"</li>
     * <li><b>NO_CHANGE</b> - keeps property names exactly as declared</li>
     * </ul>
     *
     * <p><b>Use Cases:</b></p>
     * <ul>
     * <li>Working with existing tables without modifying entity annotations</li>
     * <li>Supporting multiple table naming conventions</li>
     * <li>Dynamic table name generation (e.g., with prefixes or suffixes)</li>
     * <li>Legacy system integration with specific naming requirements</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * public class Product {
     *     @Id
     *     private String productId;
     *     private String productName;
     *     private BigDecimal price;
     *     // getters and setters...
     * }
     *
     * // Map to table with underscore convention
     * DynamoDBExecutor.Mapper<Product> mapper = executor.mapper(
     *     Product.class,
     *     "product_catalog",
     *     NamingPolicy.SNAKE_CASE
     * );
     *
     * // productName becomes "product_name" in DynamoDB
     * Product product = new Product();
     * product.setProductId("PROD-123");
     * product.setProductName("Widget");
     *
     * mapper.putItem(product);
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetEntityClass the entity class to create mapper for. Must be a valid bean class with one or two ID properties (as described
     *                          on {@link #mapper(Class)}). Must not be null.
     * @param tableName the DynamoDB table name to use for operations. Must not be null or empty.
     * @param namingPolicy the naming policy for converting property names to attribute names. If {@code null}, defaults to {@link NamingPolicy#CAMEL_CASE}.
     * @return a new Mapper instance configured with the specified parameters, never null
     * @throws IllegalArgumentException if {@code targetEntityClass} is null, is not a bean class or is a {@link Map} type (an entity-annotated
     *         {@code Map} subclass included), has no ID property (no {@code @Id} field and no fallback property named {@code id}) or more
     *         than two {@code @Id} fields, two IDs map to the same attribute name, a non-ID property maps to a key attribute name (see
     *         {@link Mapper}), or {@code tableName} is null/empty
     * @see NamingPolicy
     * @see #mapper(Class)
     */
    public <T> Mapper<T> mapper(final Class<T> targetEntityClass, final String tableName, final NamingPolicy namingPolicy) throws IllegalArgumentException {
        return new Mapper<>(targetEntityClass, this, tableName, namingPolicy);
    }

    /**
     * Creates a single-attribute key map for DynamoDB operations using AWS SDK v2.
     *
     * <p>This convenience method creates a key map with a single partition key, commonly used
     * for simple primary keys in DynamoDB tables. The value is automatically converted to
     * an AttributeValue using AWS SDK v2's enhanced type system.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> key = asKey("userId", "user123");
     * // Results in: {"userId": AttributeValue.fromS("user123")}
     *
     * // Use with GetItem operation
     * GetItemRequest request = GetItemRequest.builder()
     *     .tableName("Users")
     *     .key(key)
     *     .build();
     * }</pre>
     *
     * @param keyName the non-empty name of the key attribute (usually the partition key)
     * @param value the non-null, non-empty scalar key value; DynamoDB keys support String, Number,
     *              and binary values only
     * @return a Map containing the single key-value pair as AttributeValue, never null
     * @throws IllegalArgumentException if {@code keyName} is null or empty, or {@code value} is not a valid DynamoDB key value
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     * @see #asKey(String, Object, String, Object)
     * @see #asItem(String, Object)
     */
    public static Map<String, AttributeValue> asKey(final String keyName, final Object value) throws IllegalArgumentException, RuntimeException {
        final AttributeValue keyValue = toKeyAttributeValue(keyName, value);
        final Map<String, AttributeValue> key = N.newLinkedHashMap(1);
        key.put(keyName, keyValue);
        return key;
    }

    /**
     * Creates a composite key map with partition key and sort key for DynamoDB operations using AWS SDK v2.
     *
     * <p>This convenience method creates a key map with both partition key and sort key,
     * commonly used for composite primary keys in DynamoDB tables. Both values are
     * automatically converted to AttributeValues using AWS SDK v2's type-safe conversion.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> key = asKey(
     *     "userId", "user123",
     *     "timestamp", 1640995200L
     * );
     * // Results in: {
     * //   "userId": AttributeValue.fromS("user123"),
     * //   "timestamp": AttributeValue.fromN("1640995200")
     * // }
     *
     * // Use with DeleteItem operation
     * DeleteItemRequest request = DeleteItemRequest.builder()
     *     .tableName("UserEvents")
     *     .key(key)
     *     .build();
     * }</pre>
     *
     * @param keyName the non-empty name of the partition key attribute
     * @param value the non-null, non-empty scalar partition-key value
     * @param keyName2 the non-empty name of the sort key attribute
     * @param value2 the non-null, non-empty scalar sort-key value
     * @return a Map containing both key-value pairs as AttributeValues, never null
     * @throws IllegalArgumentException if {@code keyName} or {@code keyName2} is null or empty, the names are equal, or a value is not a
     *         valid DynamoDB key value
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     * @see #asKey(String, Object)
     * @see #asItem(String, Object, String, Object)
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
     * Creates a one- or two-attribute key map from name-value pairs using AWS SDK v2.
     *
     * <p>The array must contain one or two name-value pairs. DynamoDB primary keys contain
     * one partition key and, optionally, one sort key; use {@link #asItem(Object...)} for
     * maps containing any other number of attributes.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // With two or four separate arguments the fixed-arity asKey overloads are called; this overload takes the array.
     * Object[] pairs = { "userId", "user123", "timestamp", 1640995200L };
     * Map<String, AttributeValue> key = asKey(pairs);
     * // Results in: {
     * //   "userId": AttributeValue.fromS("user123"),
     * //   "timestamp": AttributeValue.fromN("1640995200")
     * // }
     *
     * // Use with GetItem operation
     * GetItemRequest request = GetItemRequest.builder()
     *     .tableName("Users")
     *     .key(key)
     *     .build();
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
     * Creates a single-attribute item map for DynamoDB operations using AWS SDK v2.
     *
     * <p>This convenience method creates a Map with a single attribute, commonly used for
     * simple items in DynamoDB tables. The value is automatically converted to an AttributeValue
     * using AWS SDK v2's type-safe conversion.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> item = asItem("name", "John Doe");
     * // Results in: {"name": AttributeValue.fromS("John Doe")}
     *
     * // Use with PutItem operation
     * PutItemRequest request = PutItemRequest.builder()
     *     .tableName("Users")
     *     .item(item)
     *     .build();
     * }</pre>
     *
     * @param attrName the name of the attribute. Must not be null or empty.
     * @param value the value for the attribute, automatically converted to AttributeValue
     * @return a Map containing the single attribute as AttributeValue, never null
     * @throws IllegalArgumentException if {@code attrName} is null or empty, or if a value being converted is {@code Float.NaN},
     *         {@code Double.NaN}, or a floating-point infinity
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     */
    public static Map<String, AttributeValue> asItem(final String attrName, final Object value) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotEmpty(attrName, cs.attrName);

        final Map<String, AttributeValue> item = N.newLinkedHashMap(1);
        item.put(attrName, toAttributeValue(value));
        return item;
    }

    /**
     * Creates an item with two attributes for DynamoDB operations using AWS SDK v2.
     *
     * <p>This method allows creating a map with two attributes, where each attribute
     * name is paired with its corresponding value. The values are automatically converted
     * to DynamoDB {@code AttributeValue} objects using the {@code toAttributeValue} method.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> item = asItem("name", "John Doe", "age", 30);
     * // Results in: {"name": AttributeValue.fromS("John Doe"), "age": AttributeValue.fromN("30")}
     * }</pre>
     *
     * @param attrName  the name of the first attribute. Must not be null or empty.
     * @param value     the value of the first attribute, automatically converted to {@code AttributeValue}.
     * @param attrName2 the name of the second attribute. Must not be null or empty.
     * @param value2    the value of the second attribute, automatically converted to {@code AttributeValue}.
     * @return an item containing the two attributes as {@code AttributeValue} objects. Never null.
     * @throws IllegalArgumentException if {@code attrName} or {@code attrName2} is null or empty, or if a value being converted is
     *         {@code Float.NaN}, {@code Double.NaN}, or a floating-point infinity
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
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
     * Creates an item with three attributes for DynamoDB operations using AWS SDK v2.
     *
     * <p>This method allows creating a map with three attributes, where each attribute
     * name is paired with its corresponding value. The values are automatically converted
     * to DynamoDB {@code AttributeValue} objects using the {@code toAttributeValue} method.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> item = asItem("name", "John Doe", "age", 30, "city", "New York");
     * // Results in: {"name": AttributeValue.fromS("John Doe"), "age": AttributeValue.fromN("30"), "city": AttributeValue.fromS("New York")}
     * }</pre>
     *
     * @param attrName  the name of the first attribute. Must not be null or empty.
     * @param value     the value of the first attribute, automatically converted to {@code AttributeValue}.
     * @param attrName2 the name of the second attribute. Must not be null or empty.
     * @param value2    the value of the second attribute, automatically converted to {@code AttributeValue}.
     * @param attrName3 the name of the third attribute. Must not be null or empty.
     * @param value3    the value of the third attribute, automatically converted to {@code AttributeValue}.
     * @return an item containing the three attributes as {@code AttributeValue} objects. Never null.
     * @throws IllegalArgumentException if {@code attrName}, {@code attrName2}, or {@code attrName3} is null or empty, or if a value being
     *         converted is {@code Float.NaN}, {@code Double.NaN}, or a floating-point infinity
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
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
     * Creates an item with an arbitrary number of attributes for DynamoDB operations using AWS SDK v2.
     *
     * <p>This method allows creating a map with an arbitrary number of attributes, where each attribute
     * name is paired with its corresponding value. The values are automatically converted to DynamoDB
     * {@code AttributeValue} objects using the {@code toAttributeValue} method.</p>
     *
     * <p><b>Note:</b> This convenience method may be confused with entity conversion.
     * Use {@link #toItem(Object)} or {@link #toItem(Object, NamingPolicy)} for POJO/Map conversion.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> item = asItem("name", "John Doe", "age", 30, "city", "New York",
     *     "status", "ACTIVE");   // four pairs: up to three pairs call the fixed-arity overloads
     * // Results in: {"name": AttributeValue.fromS("John Doe"), "age": AttributeValue.fromN("30"), "city": AttributeValue.fromS("New York"),
     * //              "status": AttributeValue.fromS("ACTIVE")}
     * }</pre>
     *
     * @param nameValuePairs an array of alternating attribute names and values, must not be {@code null}
     * @return an item containing the attributes as {@code AttributeValue} objects, never null
     * @throws IllegalArgumentException if {@code nameValuePairs} is {@code null} or the array length is odd, if an attribute name is
     *         {@code null} or empty, or if a value being converted is {@code Float.NaN}, {@code Double.NaN}, or a floating-point infinity
     * @throws ClassCastException if an even-indexed argument is not a String
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     */
    public static Map<String, AttributeValue> asItem(final Object... nameValuePairs) throws IllegalArgumentException, ClassCastException, RuntimeException {
        N.checkArgNotNull(nameValuePairs, cs.nameValuePairs);

        if ((nameValuePairs.length % 2) != 0) {
            throw new IllegalArgumentException("Parameters must be name-value pairs (an even number of arguments)");
        }

        final Map<String, AttributeValue> item = N.newLinkedHashMap(nameValuePairs.length / 2);

        for (int i = 0; i < nameValuePairs.length; i++) {
            final String attrName = (String) nameValuePairs[i];
            N.checkArgNotEmpty(attrName, cs.attrName);
            item.put(attrName, toAttributeValue(nameValuePairs[++i]));
        }

        return item;
    }

    /**
     * Creates a single-attribute update map for DynamoDB UpdateItem operations using AWS SDK v2.
     *
     * <p>This method creates a Map with a single AttributeValueUpdate, which is commonly used
     * for updating a single attribute in DynamoDB items. The value is automatically converted
     * to an AttributeValueUpdate using the {@code toAttributeValueUpdate} method.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValueUpdate> update = asUpdateItem("name", "John Doe");
     * // Results in: {"name": AttributeValueUpdate.builder().value(AttributeValue.fromS("John Doe")).action(AttributeAction.PUT).build()}
     *
     * // Use with UpdateItem operation
     * UpdateItemRequest request = UpdateItemRequest.builder()
     *     .tableName("Users")
     *     .key(asKey("userId", "user123"))
     *     .attributeUpdates(update)
     *     .build();
     * }</pre>
     *
     * @param attrName the name of the attribute to update. Must not be null or empty.
     * @param value the value for the attribute, automatically converted to AttributeValueUpdate
     * @return a Map containing the single AttributeValueUpdate, never null
     * @throws IllegalArgumentException if {@code attrName} is null or empty, or if a value being converted is {@code Float.NaN},
     *         {@code Double.NaN}, or a floating-point infinity
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     */
    public static Map<String, AttributeValueUpdate> asUpdateItem(final String attrName, final Object value) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotEmpty(attrName, cs.attrName);

        final Map<String, AttributeValueUpdate> item = N.newLinkedHashMap(1);
        item.put(attrName, toAttributeValueUpdate(value));
        return item;
    }

    /**
     * Creates an update item with two attributes for DynamoDB operations using AWS SDK v2.
     *
     * <p>This method allows creating a map with two attributes, where each attribute
     * name is paired with its corresponding AttributeValueUpdate. The values are automatically converted
     * to AttributeValueUpdates using the {@code toAttributeValueUpdate} method.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValueUpdate> update = asUpdateItem("name", "John Doe", "age", 30);
     * // Results in: {"name": AttributeValueUpdate.builder().value(AttributeValue.fromS("John Doe")).action(AttributeAction.PUT).build(),
     * //              "age": AttributeValueUpdate.builder().value(AttributeValue.fromN("30")).action(AttributeAction.PUT).build()}
     * }</pre>
     *
     * @param attrName  the name of the first attribute to update. Must not be null or empty.
     * @param value     the value of the first attribute, automatically converted to {@code AttributeValueUpdate}.
     * @param attrName2 the name of the second attribute to update. Must not be null or empty.
     * @param value2    the value of the second attribute, automatically converted to {@code AttributeValueUpdate}.
     * @return an item containing the two attributes as {@code AttributeValueUpdate} objects. Never null.
     * @throws IllegalArgumentException if {@code attrName} or {@code attrName2} is null or empty, or if a value being converted is
     *         {@code Float.NaN}, {@code Double.NaN}, or a floating-point infinity
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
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
     * Creates an update item with three attributes for DynamoDB operations using AWS SDK v2.
     *
     * <p>This method allows creating a map with three attributes, where each attribute
     * name is paired with its corresponding AttributeValueUpdate. The values are automatically converted
     * to AttributeValueUpdates using the {@code toAttributeValueUpdate} method.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValueUpdate> update = asUpdateItem("name", "John Doe", "age", 30, "city", "New York");
     * // Results in: {"name": AttributeValueUpdate.builder().value(AttributeValue.fromS("John Doe")).action(AttributeAction.PUT).build(),
     * //              "age": AttributeValueUpdate.builder().value(AttributeValue.fromN("30")).action(AttributeAction.PUT).build(),
     * //              "city": AttributeValueUpdate.builder().value(AttributeValue.fromS("New York")).action(AttributeAction.PUT).build()}
     * }</pre>
     *
     * @param attrName  the name of the first attribute to update. Must not be null or empty.
     * @param value     the value of the first attribute, automatically converted to {@code AttributeValueUpdate}.
     * @param attrName2 the name of the second attribute to update. Must not be null or empty.
     * @param value2    the value of the second attribute, automatically converted to {@code AttributeValueUpdate}.
     * @param attrName3 the name of the third attribute to update. Must not be null or empty.
     * @param value3    the value of the third attribute, automatically converted to {@code AttributeValueUpdate}.
     * @return an item containing the three attributes as {@code AttributeValueUpdate} objects. Never null.
     * @throws IllegalArgumentException if {@code attrName}, {@code attrName2}, or {@code attrName3} is null or empty, or if a value being
     *         converted is {@code Float.NaN}, {@code Double.NaN}, or a floating-point infinity
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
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
     * Creates an update item with an arbitrary number of attributes for DynamoDB operations using AWS SDK v2.
     *
     * <p>This method allows creating a map with an arbitrary number of attributes, where each attribute
     * name is paired with its corresponding AttributeValueUpdate. The values are automatically converted
     * to AttributeValueUpdates using the {@code toAttributeValueUpdate} method.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValueUpdate> update = asUpdateItem("name", "John Doe", "age", 30, "city", "New York",
     *     "status", "ACTIVE");   // four pairs: up to three pairs call the fixed-arity overloads
     * // Results in: {"name": AttributeValueUpdate.builder().value(AttributeValue.fromS("John Doe")).action(AttributeAction.PUT).build(),
     * //              "age": AttributeValueUpdate.builder().value(AttributeValue.fromN("30")).action(AttributeAction.PUT).build(),
     * //              "city": AttributeValueUpdate.builder().value(AttributeValue.fromS("New York")).action(AttributeAction.PUT).build(),
     * //              "status": AttributeValueUpdate.builder().value(AttributeValue.fromS("ACTIVE")).action(AttributeAction.PUT).build()}
     * }</pre>
     *
     * <p><b>Note:</b> This convenience method may be confused with entity conversion.
     * Use {@link #toUpdateItem(Object)} or {@link #toUpdateItem(Object, NamingPolicy)} for POJO/Map conversion.</p>
     *
     * @param nameValuePairs an array of alternating attribute names and values, must not be {@code null}
     * @return an item containing the attributes as {@code AttributeValueUpdate} objects, never null
     * @throws IllegalArgumentException if {@code nameValuePairs} is {@code null} or the array length is odd, if an attribute name is
     *         {@code null} or empty, or if a value being converted is {@code Float.NaN}, {@code Double.NaN}, or a floating-point infinity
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

        for (int i = 0; i < nameValuePairs.length; i++) {
            final String attrName = (String) nameValuePairs[i];
            N.checkArgNotEmpty(attrName, cs.attrName);
            item.put(attrName, toAttributeValueUpdate(nameValuePairs[++i]));
        }

        return item;
    }

    /**
     * Converts a Java object to a DynamoDB AttributeValue using AWS SDK v2 with automatic type detection.
     *
     * <p>This method performs intelligent type mapping to convert Java objects into appropriate DynamoDB
     * AttributeValue instances using AWS SDK v2's builder patterns. The conversion rules are:</p>
     *
     * <ul>
     * <li><b>null</b> → AttributeValue with NULL=true using fromNul(true)</li>
     * <li><b>Number types</b> (Integer, Long, Double, BigDecimal, etc.) → N (Number) using fromN(). A finite number whose text
     *     is not a decimal number, such as an abacus {@code Fraction} ({@code "3/4"}), → S holding that text, from which a
     *     {@code Fraction} or {@code Number} property, element or value reads back as that {@code Fraction}. A
     *     {@code Fraction} inside a value written as JSON text (a {@code List<Number>}, {@code Map<String, Number>} or nested
     *     bean property) does not read back</li>
     * <li><b>Boolean</b> → BOOL using fromBool()</li>
     * <li><b>byte[]</b> → B (Binary) using fromB() with SdkBytes</li>
     * <li><b>ByteBuffer</b> → B (Binary) using fromB() with SdkBytes, copying the buffer's remaining bytes (position to limit)</li>
     * <li><b>A byte[] or ByteBuffer held by present {@code Optional}, {@code Nullable}, or {@link Holder} wrappers</b>, at any
     *     nesting depth → B, as for the bare value</li>
     * <li><b>All other types</b> → S (String) using fromS() with string conversion; a value whose registered type renders it
     *     as {@code null} text, such as an empty {@code Optional}, {@code Nullable}, or {@link Holder}, → NULL=true. A
     *     {@code java.util.Date} is written in whole seconds (for example {@code "2023-11-14T22:13:20Z"}), so its milliseconds
     *     are lost; {@code java.sql.Timestamp}, {@code Calendar}, {@code Instant} and the other {@code java.time} types keep
     *     them. Other
     *     types include {@code AtomicInteger} and {@code AtomicLong}, which abacus-common does not type as numbers (written as S
     *     text such as {@code "5"}), a number held by a present {@code Optional}, {@code Nullable}, or {@link Holder} (also S
     *     text, {@code Optional.of(5)} as {@code "5"}), and the SDK's own {@link SdkBytes} and {@link AttributeValue}, which are neither binary
     *     nor passed through: they are written as their {@code toString()} text (for example {@code "SdkBytes(bytes=0x6162)"}),
     *     so pass {@code sdkBytes.asByteArray()} for a binary value and put a ready-made AttributeValue into the item map
     *     directly</li>
     * </ul>
     *
     * <p><b>SDK v2 Improvements:</b></p>
     * <ul>
     * <li>Immutable AttributeValue objects for better thread safety</li>
     * <li>Type-safe factory methods (fromS, fromN, fromBool, etc.)</li>
     * <li>Enhanced binary data handling with SdkBytes</li>
     * <li>Better null value representation</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AttributeValue stringAttr = toAttributeValue("Hello World");       // S: "Hello World"
     * AttributeValue numberAttr = toAttributeValue(42);                  // N: "42"
     * AttributeValue boolAttr = toAttributeValue(true);                  // BOOL: true
     * AttributeValue nullAttr = toAttributeValue(null);                  // NULL: true
     * AttributeValue binaryAttr = toAttributeValue("data".getBytes());   // B: binary data
     * }</pre>
     *
     * <p><b>Scope:</b> this helper produces only scalar AttributeValues. It does not build {@code SS},
     * {@code NS}, {@code BS}, {@code L}, or {@code M} values — collections, maps, arrays (other than
     * {@code byte[]}), and beans are serialised to their JSON string form and stored as {@code S}.
     * If you need typed set/list/map AttributeValues, build them with the AWS SDK v2 factories
     * ({@code AttributeValue.fromL(...)}, {@code AttributeValue.fromM(...)}, {@code AttributeValue.fromSs(...)}, ...) directly.
     * In that JSON form a nested {@code ByteBuffer} is rendered from the bytes before its position: a read-mode buffer
     * (position {@code 0}) becomes an empty string, so its bytes are lost, while a write-mode buffer contributes the
     * Base64 text of its content. Use {@code byte[]} there, or build a {@code BS}/{@code L} value instead. A numeric
     * format annotation ({@code @JsonXmlField(numberFormat = ...)}) on a wrapper-typed property inside a bean or
     * collection passed to this helper is not supported and fails while writing.</p>
     *
     * @param value the Java object to convert, can be null
     * @return an AttributeValue representing the input value with appropriate type mapping, never null
     * @throws IllegalArgumentException if {@code value} is a non-finite floating-point number
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     */
    public static AttributeValue toAttributeValue(final Object value) throws IllegalArgumentException, RuntimeException {
        if (value == null) {
            return ATTR_NULL;
        } else {
            @SuppressWarnings("unchecked")
            final Type<Object> type = N.typeOf((Class<Object>) value.getClass());

            if (type.isNumber()) {
                final String text = type.stringOf(value);
                // Check the rendered text rather than only Double/Float values: other numeric types (MutableDouble,
                // MutableFloat, DoubleAdder) also render a non-finite value as NaN/Infinity, which DynamoDB rejects.
                N.checkArgument(!isNonFiniteNumberText(text), "DynamoDB numbers must be finite: %s", value);
                // A number type whose text is not a decimal literal (abacus Fraction renders "3/4") would be an N value that
                // DynamoDB rejects. Keep the text as S: lossless, and it reads back through the type's own valueOf.
                return isDecimalNumberText(text) ? AttributeValue.fromN(text) : AttributeValue.fromS(text);
            } else if (type.isBoolean()) {
                return Boolean.TRUE.equals(value) ? ATTR_TRUE : ATTR_FALSE;
            } else if (value instanceof byte[]) {
                return AttributeValue.fromB(SdkBytes.fromByteArray((byte[]) value));
            } else if (type.isByteBuffer()) {
                return AttributeValue.fromB(SdkBytes.fromByteBuffer((ByteBuffer) value));
            }

            final Object wrappedBinary = wrappedBinary(value);

            if (wrappedBinary instanceof final ByteBuffer buffer) {
                // The wrapper's text form encodes only the bytes before the buffer's position, so a readable buffer
                // was stored as empty text. Store its remaining bytes as binary, as for a bare ByteBuffer.
                return AttributeValue.fromB(SdkBytes.fromByteBuffer(buffer));
            } else if (wrappedBinary instanceof final byte[] bytes) {
                // Binary like a bare byte[], instead of JSON array text that a binary key or attribute cannot match.
                return AttributeValue.fromB(SdkBytes.fromByteArray(bytes));
            }

            final String text = type.stringOf(value);

            // An empty Optional/Nullable/Holder has no text form; fromS(null) would leave no attribute type set.
            return text == null ? ATTR_NULL : AttributeValue.fromS(text);
        }
    }

    /**
     * Returns whether {@code text} is the Java rendering of a NaN or infinite floating-point value.
     */
    private static boolean isNonFiniteNumberText(final String text) {
        return "NaN".equals(text) || "Infinity".equals(text) || "-Infinity".equals(text);
    }

    /**
     * Converts and validates a primary-key value. DynamoDB accepts only non-empty String,
     * Number, or binary values for partition and sort keys.
     *
     * @param keyName the key attribute name, used in validation messages
     * @param value the key value to validate and convert
     * @return the converted key attribute value, never {@code null}
     * @throws IllegalArgumentException if {@code keyName} is null or empty, or {@code value} is null, a collection, a map, an array other
     *         than {@code byte[]}, a non-finite floating-point number, or converts to an empty String/binary value or a non-String,
     *         non-Number, non-binary attribute
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     */
    @SuppressWarnings("null")
    static AttributeValue toKeyAttributeValue(final String keyName, final Object value) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotEmpty(keyName, cs.keyName);
        N.checkArgument(value != null, "DynamoDB key attribute '%s' must not be null", keyName);
        N.checkArgument(!(value instanceof Collection) && !(value instanceof Map) && (!value.getClass().isArray() || value instanceof byte[]),
                "DynamoDB key attribute '%s' must be scalar, not %s", keyName, ClassUtil.getCanonicalClassName(value.getClass()));

        final AttributeValue attrVal = toAttributeValue(value);
        if (Strings.isNotEmpty(attrVal.s()) || Strings.isNotEmpty(attrVal.n()) || (attrVal.b() != null && attrVal.b().asByteArrayUnsafe().length > 0)) {
            return attrVal;
        }

        throw new IllegalArgumentException("DynamoDB key attribute '" + keyName
                + "' must be a non-empty String, finite Number, or non-empty binary value; received " + ClassUtil.getCanonicalClassName(value.getClass()));
    }

    /**
     * Creates an AttributeValueUpdate with PUT action for the specified value using AWS SDK v2.
     *
     * <p>This convenience method creates an AttributeValueUpdate using the default PUT action,
     * which replaces the existing attribute value with the new value. The input value is automatically
     * converted to an AttributeValue using SDK v2's type-safe conversion methods.</p>
     *
     * <p>This is equivalent to calling {@code toAttributeValueUpdate(value, AttributeAction.PUT)}.</p>
     *
     * <p><b>SDK v2 Benefits:</b></p>
     * <ul>
     * <li>Immutable AttributeValueUpdate objects for thread safety</li>
     * <li>Builder patterns for complex update operations</li>
     * <li>Enhanced type safety with enum-based actions</li>
     * <li>Better integration with expression-based updates</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValueUpdate> updates = new HashMap<>();
     * updates.put("name", toAttributeValueUpdate("John Doe"));                      // PUT action
     * updates.put("age", toAttributeValueUpdate(30));                               // PUT action
     * updates.put("lastLogin", toAttributeValueUpdate(Instant.now().toString()));   // PUT action
     *
     * UpdateItemRequest request = UpdateItemRequest.builder()
     *     .tableName("Users")
     *     .key(asKey("userId", "123"))
     *     .attributeUpdates(updates)
     *     .build();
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
     * Creates an AttributeValueUpdate with the specified action and value using AWS SDK v2.
     *
     * <p>This method provides full control over AttributeValueUpdate creation by allowing specification
     * of both the value and the update action using AWS SDK v2's builder patterns. The method supports
     * all DynamoDB update actions with enhanced type safety and immutable objects.</p>
     *
     * <p><b>Available Actions:</b></p>
     * <ul>
     * <li><b>PUT</b> - Replace the attribute value completely (default behavior)</li>
     * <li><b>ADD</b> - Add to numeric values, or add elements to sets</li>
     * <li><b>DELETE</b> - Remove the attribute entirely, or remove elements from sets</li>
     * </ul>
     *
     * <p><b>Set elements:</b> {@code value} is converted by {@link #toAttributeValue(Object)}, which never builds an
     * {@code SS}, {@code NS}, or {@code BS} value: a Java {@code Set} (or any other collection or array except {@code byte[]})
     * becomes {@code S} JSON text, while DynamoDB accepts {@code ADD} only with a number or set value and removes elements
     * only for a set {@code DELETE} value. To add or remove set elements, build the update from a set value directly, for
     * example {@code AttributeValueUpdate.builder().action(AttributeAction.ADD).value(AttributeValue.fromSs(List.of("a"))).build()}.</p>
     *
     * <p><b>SDK v2 Improvements:</b></p>
     * <ul>
     * <li>Immutable AttributeValueUpdate objects for better thread safety</li>
     * <li>Builder patterns for complex update operations</li>
     * <li>Enhanced type safety with enum-based actions</li>
     * <li>Better integration with expression-based updates</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Replace attribute value
     * AttributeValueUpdate put = toAttributeValueUpdate("updated name", AttributeAction.PUT);
     *
     * // Increment a numeric counter
     * AttributeValueUpdate increment = toAttributeValueUpdate(1, AttributeAction.ADD);
     *
     * // Decrement a numeric value
     * AttributeValueUpdate decrement = toAttributeValueUpdate(-5, AttributeAction.ADD);
     *
     * // Delete an attribute entirely
     * AttributeValueUpdate delete = toAttributeValueUpdate(null, AttributeAction.DELETE);
     *
     * // Use in UpdateItem operation
     * Map<String, AttributeValueUpdate> updates = new HashMap<>();
     * updates.put("loginCount", increment);
     * updates.put("lastLogin", toAttributeValueUpdate(Instant.now().toString()));
     *
     * UpdateItemRequest request = UpdateItemRequest.builder()
     *     .tableName("Users")
     *     .key(asKey("userId", "user123"))
     *     .attributeUpdates(updates)
     *     .build();
     * }</pre>
     *
     * @param value the value for the update operation, can be null for DELETE actions; for DELETE, a null value or an empty
     *        {@code Optional}, {@code Nullable}, or {@link Holder} sends no value, which removes the attribute
     * @param action the update action to perform using AWS SDK v2 AttributeAction enum; may be
     *               {@code null}, which leaves {@code Action} unset so DynamoDB applies its default
     *               ({@code PUT})
     * @return an AttributeValueUpdate with the specified action and converted value, never null
     * @throws IllegalArgumentException if a value being converted is {@code Float.NaN}, {@code Double.NaN}, or a floating-point infinity
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     * @see #toAttributeValue(Object)
     * @see #toAttributeValueUpdate(Object)
     */
    public static AttributeValueUpdate toAttributeValueUpdate(final Object value, final AttributeAction action)
            throws IllegalArgumentException, RuntimeException {
        final AttributeValueUpdate.Builder builder = AttributeValueUpdate.builder().action(action);
        final AttributeValue attrVal = toAttributeValue(value);

        // DELETE without a value removes the attribute. DynamoDB rejects NULL as a DELETE value, so a null value and an empty
        // Optional, Nullable, or Holder (both converted to NULL) request that removal instead.
        if (!AttributeAction.DELETE.equals(action) || !Boolean.TRUE.equals(attrVal.nul())) {
            builder.value(attrVal);
        }

        return builder.build();
    }

    /**
     * Converts a Java object to a DynamoDB item Map using AWS SDK v2 with automatic type detection.
     *
     * <p>This method converts a Java object (Entity, Map, or {@code Object[]} of alternating
     * name/value pairs) into a DynamoDB item Map, where each property is represented as an
     * {@link AttributeValue}. The conversion uses the {@link NamingPolicy#CAMEL_CASE} naming policy.
     * For bean entities, properties with {@code null} values are skipped; every other bean property is written, including
     * properties marked {@code transient}, {@code @Transient} or {@code @NonColumn} (these markers are not consulted). For
     * {@code Map} inputs all entries (including {@code null} values) are preserved, also for a {@code Map} subclass annotated
     * as an entity. A {@code Map} entity must be keyed by {@code String}: its keys
     * become the attribute names as they are, so a non-String key fails with {@link ClassCastException}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> item = toItem(myEntity);
     * }</pre>
     *
     * @param entity the Java object (Entity, Map, or Object[]) to convert, must not be {@code null}
     * @return a Map representing the DynamoDB item, never null
     * @throws IllegalArgumentException if {@code entity} is {@code null}, is not an Entity, Map, or Object[], is an Object[] with an odd length or a
     *         non-String or empty name (or a {@code Map} entity has a {@code null} or empty key), or if a value being converted is {@code Float.NaN},
     *         {@code Double.NaN}, or a floating-point infinity
     * @throws ClassCastException if {@code entity} is a Map with a non-String key
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     */
    public static Map<String, AttributeValue> toItem(final Object entity) throws IllegalArgumentException, ClassCastException, RuntimeException {
        return toItem(entity, NamingPolicy.CAMEL_CASE);
    }

    /**
     * Converts a Java object to a DynamoDB item Map using AWS SDK v2 with specified naming policy.
     *
     * <p>This method converts a Java object (Entity, Map, or {@code Object[]} of alternating
     * name/value pairs) into a DynamoDB item Map, where each property is represented as an
     * {@link AttributeValue}. The supplied naming policy is applied to attribute names; bean
     * properties annotated with {@code @Column} use their column name instead. For bean entities,
     * properties with {@code null} values are skipped; every other bean property is written, including properties marked
     * {@code transient}, {@code @Transient} or {@code @NonColumn} (these markers are not consulted). For {@code Map} inputs
     * all entries are preserved, also for a {@code Map} subclass annotated as an entity. A {@code Map} entity must be keyed by
     * {@code String}: its keys are the attribute names (converted by the
     * naming policy, not to text), so a non-String key fails with {@link ClassCastException}. {@link NamingPolicy#CAMEL_CASE}
     * keeps {@code Map} keys (and {@code Object[]} names) as they are instead of converting them, so {@code "user_name"} stays
     * {@code "user_name"}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> item = toItem(myEntity, NamingPolicy.UPPER_CAMEL_CASE);
     * }</pre>
     *
     * @param entity the Java object (Entity, Map, or Object[]) to convert, must not be {@code null}
     * @param namingPolicy the naming policy to use for attribute names, must not be {@code null}
     * @return a Map representing the DynamoDB item, never null
     * @throws IllegalArgumentException if {@code entity} or {@code namingPolicy} is {@code null}, if {@code entity} is not an Entity, Map, or
     *         Object[] or is an Object[] with an odd length or a non-String or empty name (or a {@code Map} entity has a {@code null} or empty key),
     *         or such a name or key that {@code namingPolicy} converts to an empty name (for example {@code "_"} under
     *         {@link NamingPolicy#SNAKE_CASE}), or if a value being converted is {@code Float.NaN}, {@code Double.NaN}, or a floating-point
     *         infinity
     * @throws ClassCastException if {@code entity} is a Map with a non-String key
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     */
    public static Map<String, AttributeValue> toItem(final Object entity, final NamingPolicy namingPolicy)
            throws IllegalArgumentException, ClassCastException, RuntimeException {
        N.checkArgNotNull(entity, cs.entity);
        N.checkArgNotNull(namingPolicy, cs.namingPolicy);

        final boolean keepRawKey = namingPolicy == NamingPolicy.CAMEL_CASE || namingPolicy == NamingPolicy.NO_CHANGE;
        final Map<String, AttributeValue> attrs;
        final Class<?> cls = entity.getClass();

        // Test Map before bean: Beans.isBeanClass also accepts an @Entity-annotated Map subclass, whose only bean properties
        // are its Map getters, so the bean path dropped every entry and wrote keySet/values/entrySet/size/empty instead. The
        // read side (readRow, list, query) already returns such a class as a Map of the item's attributes.
        if (entity instanceof Map) {
            final Map<String, Object> map = (Map<String, Object>) entity;
            attrs = N.newLinkedHashMap(map.size());
            // A null or empty key is rejected locally, as asItem and an Object[] entity's names are: as an attribute name the SDK
            // or DynamoDB would reject it only when the request is sent. A converting naming policy can also turn a non-empty key
            // into "" (e.g. "_" under SNAKE_CASE), so the converted name is checked too.

            if (keepRawKey) {
                for (final Map.Entry<String, Object> entry : map.entrySet()) {
                    attrs.put(N.checkArgNotEmpty(entry.getKey(), cs.attrName), toAttributeValue(entry.getValue()));
                }
            } else {
                for (final Map.Entry<String, Object> entry : map.entrySet()) {
                    attrs.put(N.checkArgNotEmpty(namingPolicy.convert(N.checkArgNotEmpty(entry.getKey(), cs.attrName)), cs.attrName),
                            toAttributeValue(entry.getValue()));
                }
            }
        } else if (Beans.isBeanClass(cls)) {
            final BeanInfo entityInfo = ParserUtil.getBeanInfo(cls);
            attrs = N.newLinkedHashMap(entityInfo.propInfoList.size());
            Object propValue = null;

            for (final PropInfo propInfo : entityInfo.propInfoList) {
                propValue = propInfo.getPropValue(entity);

                if (propValue == null) {
                    continue;
                }

                attrs.put(getAttrName(propInfo, namingPolicy), toAttributeValue(propValue));
            }
        } else if (entity instanceof Object[]) {
            return toItem(DynamoDBExecutorBase.asProps((Object[]) entity), namingPolicy);
        } else {
            throw new IllegalArgumentException("Unsupported type: " + ClassUtil.getCanonicalClassName(cls)
                    + ". Only entity classes with getter/setter methods, Map<String, Object>, or Object[] name-value pairs are supported");
        }

        return attrs;
    }

    /**
     * Converts a Java object to a DynamoDB update item Map using AWS SDK v2 with automatic type detection.
     *
     * <p>This method converts a Java object (Entity, Map, or {@code Object[]} of alternating
     * name/value pairs) into a DynamoDB update item Map, where each value is wrapped in an
     * {@link AttributeValueUpdate} with the default PUT action. The conversion uses the
     * {@link NamingPolicy#CAMEL_CASE} naming policy. For bean entities, properties with
     * {@code null} values are skipped; every other bean property is written, including properties marked {@code transient},
     * {@code @Transient} or {@code @NonColumn} (these markers are not consulted). For {@code Map} inputs all entries are
     * preserved, also for a {@code Map} subclass annotated as an entity. A {@code Map} entity must be keyed
     * by {@code String}: its keys become the attribute names as they are, so a non-String key fails with
     * {@link ClassCastException}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValueUpdate> updateItem = toUpdateItem(myEntity);
     * }</pre>
     *
     * @param entity the Java object (Entity, Map, or Object[]) to convert, must not be {@code null}
     * @return a Map representing the DynamoDB update item, never null
     * @throws IllegalArgumentException if {@code entity} is {@code null}, is not an Entity, Map, or Object[], is an Object[] with an odd length or a
     *         non-String or empty name (or a {@code Map} entity has a {@code null} or empty key), or if a value being converted is {@code Float.NaN},
     *         {@code Double.NaN}, or a floating-point infinity
     * @throws ClassCastException if {@code entity} is a Map with a non-String key
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     */
    public static Map<String, AttributeValueUpdate> toUpdateItem(final Object entity) throws IllegalArgumentException, ClassCastException, RuntimeException {
        return toUpdateItem(entity, NamingPolicy.CAMEL_CASE);
    }

    /**
     * Converts a Java object to a DynamoDB update item Map using AWS SDK v2 with specified naming policy.
     *
     * <p>This method converts a Java object (Entity, Map, or {@code Object[]} of alternating
     * name/value pairs) into a DynamoDB update item Map, where each value is wrapped in an
     * {@link AttributeValueUpdate} with the default PUT action. The supplied naming policy is
     * applied to attribute names; bean properties annotated with {@code @Column} use their column
     * name instead. For bean entities, properties with {@code null} values are skipped; every other bean property is written,
     * including properties marked {@code transient}, {@code @Transient} or {@code @NonColumn} (these markers are not
     * consulted). For {@code Map} inputs all entries are preserved, also for a {@code Map} subclass annotated as an entity. A
     * {@code Map} entity must be keyed by {@code String}: its keys are the
     * attribute names (converted by the naming policy, not to text), so a non-String key fails with
     * {@link ClassCastException}. {@link NamingPolicy#CAMEL_CASE} keeps {@code Map} keys (and {@code Object[]} names) as they
     * are instead of converting them.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValueUpdate> updateItem = toUpdateItem(myEntity, NamingPolicy.UPPER_CAMEL_CASE);
     * }</pre>
     *
     * @param entity the Java object (Entity, Map, or Object[]) to convert, must not be {@code null}
     * @param namingPolicy the naming policy to use for attribute names, must not be {@code null}
     * @return a Map representing the DynamoDB update item, never null
     * @throws IllegalArgumentException if {@code entity} or {@code namingPolicy} is {@code null}, if {@code entity} is not an Entity, Map, or
     *         Object[] or is an Object[] with an odd length or a non-String or empty name (or a {@code Map} entity has a {@code null} or empty key),
     *         or such a name or key that {@code namingPolicy} converts to an empty name (for example {@code "_"} under
     *         {@link NamingPolicy#SNAKE_CASE}), or if a value being converted is {@code Float.NaN}, {@code Double.NaN}, or a floating-point
     *         infinity
     * @throws ClassCastException if {@code entity} is a Map with a non-String key
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     */
    public static Map<String, AttributeValueUpdate> toUpdateItem(final Object entity, final NamingPolicy namingPolicy)
            throws IllegalArgumentException, ClassCastException, RuntimeException {
        N.checkArgNotNull(entity, cs.entity);
        N.checkArgNotNull(namingPolicy, cs.namingPolicy);

        final boolean keepRawKey = namingPolicy == NamingPolicy.CAMEL_CASE || namingPolicy == NamingPolicy.NO_CHANGE;
        final Map<String, AttributeValueUpdate> attrs;
        final Class<?> cls = entity.getClass();

        // Map before bean, as in toItem: an @Entity-annotated Map subclass is a Map of attributes, not a bean of Map getters.
        if (entity instanceof Map) {
            final Map<String, Object> map = (Map<String, Object>) entity;
            attrs = N.newLinkedHashMap(map.size());
            // A null or empty key is rejected locally, as asItem and an Object[] entity's names are: as an attribute name the SDK
            // or DynamoDB would reject it only when the request is sent. A converting naming policy can also turn a non-empty key
            // into "" (e.g. "_" under SNAKE_CASE), so the converted name is checked too.

            if (keepRawKey) {
                for (final Map.Entry<String, Object> entry : map.entrySet()) {
                    attrs.put(N.checkArgNotEmpty(entry.getKey(), cs.attrName), toAttributeValueUpdate(entry.getValue()));
                }
            } else {
                for (final Map.Entry<String, Object> entry : map.entrySet()) {
                    attrs.put(N.checkArgNotEmpty(namingPolicy.convert(N.checkArgNotEmpty(entry.getKey(), cs.attrName)), cs.attrName),
                            toAttributeValueUpdate(entry.getValue()));
                }
            }
        } else if (Beans.isBeanClass(cls)) {
            final BeanInfo entityInfo = ParserUtil.getBeanInfo(cls);
            attrs = N.newLinkedHashMap(entityInfo.propInfoList.size());
            Object propValue = null;

            for (final PropInfo propInfo : entityInfo.propInfoList) {
                propValue = propInfo.getPropValue(entity);

                if (propValue == null) {
                    continue;
                }

                attrs.put(getAttrName(propInfo, namingPolicy), toAttributeValueUpdate(propValue));
            }
        } else if (entity instanceof Object[]) {
            return toUpdateItem(DynamoDBExecutorBase.asProps((Object[]) entity), namingPolicy);
        } else {
            throw new IllegalArgumentException("Unsupported type: " + ClassUtil.getCanonicalClassName(cls)
                    + ". Only entity classes with getter/setter methods, Map<String, Object>, or Object[] name-value pairs are supported");
        }

        return attrs;
    }

    /**
     * Converts a collection of Java objects (entities or maps) into a list of DynamoDB item maps
     * using the default {@link NamingPolicy#CAMEL_CASE} naming policy.
     *
     * @param entities the entities, maps, or {@code Object[]} property pairs to convert
     * @return a list of item maps in iteration order; never {@code null}
     * @throws IllegalArgumentException if {@code entities} is null, or an element is null, is not an Entity, Map, or Object[], or is an Object[] with
     *         an odd length or a non-String or empty name (or a {@code Map} entity has a {@code null} or empty key), or if a value being converted is
     *         {@code Float.NaN}, {@code Double.NaN}, or a floating-point infinity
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
     * @param namingPolicy naming policy applied to attribute names
     * @return a list of item maps in iteration order; never {@code null}
     * @throws IllegalArgumentException if {@code entities} is null, if {@code entities} is non-empty and {@code namingPolicy} is null, or if an
     *         element is null, is not an Entity, Map, or Object[], or is an Object[] with an odd length or a non-String or empty name (or a
     *         {@code Map} entity has a {@code null} or empty key), or such a name or key that {@code namingPolicy} converts to an empty name,
     *         or if a value being converted is {@code Float.NaN}, {@code Double.NaN}, or a floating-point infinity
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     */
    static List<Map<String, AttributeValue>> toItem(final Collection<?> entities, final NamingPolicy namingPolicy)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(entities, cs.entities);

        final List<Map<String, AttributeValue>> attrsList = new ArrayList<>(entities.size());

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
     * @throws IllegalArgumentException if {@code entities} is null, or an element is null, is not an Entity, Map, or Object[], or is an Object[] with
     *         an odd length or a non-String or empty name (or a {@code Map} entity has a {@code null} or empty key), or if a value being converted is
     *         {@code Float.NaN}, {@code Double.NaN}, or a floating-point infinity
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
     * @param namingPolicy naming policy applied to attribute names
     * @return a list of update-item maps in iteration order; never {@code null}
     * @throws IllegalArgumentException if {@code entities} is null, if {@code entities} is non-empty and {@code namingPolicy} is null, or if an
     *         element is null, is not an Entity, Map, or Object[], or is an Object[] with an odd length or a non-String or empty name (or a
     *         {@code Map} entity has a {@code null} or empty key), or such a name or key that {@code namingPolicy} converts to an empty name,
     *         or if a value being converted is {@code Float.NaN}, {@code Double.NaN}, or a floating-point infinity
     * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
     */
    static List<Map<String, AttributeValueUpdate>> toUpdateItem(final Collection<?> entities, final NamingPolicy namingPolicy)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(entities, cs.entities);

        final List<Map<String, AttributeValueUpdate>> attrsList = new ArrayList<>(entities.size());

        for (final Object entity : entities) {
            attrsList.add(toUpdateItem(entity, namingPolicy));
        }

        return attrsList;
    }

    /**
     * Builds a map from alternating property name/value pairs.
     *
     * <p>The input is interpreted as alternating key-value pairs:
     * {@code [key1, value1, key2, value2, ...]}. Keys are coerced to {@code String} via
     * {@link String#valueOf(Object)}, so non-String keys are accepted (unlike {@link #asItem(Object...)}).
     * The result preserves insertion order.</p>
     *
     * <p>Named with the {@code as} prefix (like {@link #asItem(Object...)}) because it <i>builds</i> a
     * map from loose name/value pairs; the {@code to*} converters ({@link #toMap(Map)},
     * {@link #toItem(Object)}, ...) convert an existing object instead.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, Object> map = asMap("name", "John", "age", 30);
     * // returns a LinkedHashMap: {"name"=John, "age"=30}
     *
     * Map<String, Object> empty = asMap();
     * // returns an empty map
     *
     * Map<String, Object> none = asMap((Object[]) null);
     * // returns null
     *
     * asMap("name", "John", "age");
     * // throws IllegalArgumentException (odd array length)
     * }</pre>
     *
     * @param propNameAndValues the alternating property name and value pairs, may be {@code null}
     * @return a map containing the key-value pairs, or {@code null} if input is {@code null}
     * @throws IllegalArgumentException if the array length is odd
     * @see #asItem(Object...)
     */
    public static Map<String, Object> asMap(final Object... propNameAndValues) throws IllegalArgumentException {
        if (propNameAndValues == null) {
            return null; // NOSONAR
        }

        if ((propNameAndValues.length % 2) != 0) {
            throw new IllegalArgumentException("The length of property name/value array must be even: " + propNameAndValues.length);
        }

        final Map<String, Object> props = N.newLinkedHashMap(propNameAndValues.length / 2);

        for (int i = 0, len = propNameAndValues.length; i < len; i += 2) {
            props.put(String.valueOf(propNameAndValues[i]), propNameAndValues[i + 1]);
        }

        return props;
    }

    /**
     * Converts a DynamoDB item map to a standard Java map using a default {@code HashMap} supplier.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> item = new HashMap<>();
     * item.put("id", AttributeValue.fromS("u1"));
     * item.put("age", AttributeValue.fromN("30"));
     * item.put("active", AttributeValue.fromBool(true));
     * Map<String, Object> map = toMap(item);             // {id="u1", age="30", active=true}
     *
     * // A NULL attribute maps to a present key with a null value
     * Map<String, Object> n = toMap(Map.of("x", AttributeValue.fromNul(true)));
     * boolean present = n.containsKey("x");              // returns true
     * Object value = n.get("x");                         // returns null
     *
     * Map<String, Object> empty = toMap(new HashMap<>()); // returns an empty (non-null) map
     * Map<String, Object> none = toMap((Map<String, AttributeValue>) null); // returns null
     * }</pre>
     *
     * @param item the DynamoDB item map with {@link AttributeValue} objects, can be {@code null}
     * @return a Map with converted Java objects, or {@code null} if {@code item} is {@code null}
     * @throws IllegalArgumentException if an attribute value in {@code item} has no supported DynamoDB type
     */
    public static Map<String, Object> toMap(final Map<String, AttributeValue> item) throws IllegalArgumentException {
        return toMap(item, IntFunctions.ofMap());
    }

    /**
     * Converts a DynamoDB item map to a standard Java map using a custom map supplier.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> item = new HashMap<>();
     * item.put("b", AttributeValue.fromS("2"));
     * item.put("a", AttributeValue.fromS("1"));
     *
     * // Supply a TreeMap to get sorted keys
     * Map<String, Object> sorted = toMap(item, size -> new TreeMap<>());
     * String firstKey = sorted.keySet().iterator().next();   // returns "a"
     *
     * // Supply a LinkedHashMap to preserve insertion order
     * Map<String, Object> ordered = toMap(item, size -> new LinkedHashMap<>());
     *
     * Map<String, Object> none = toMap(null, size -> new HashMap<>()); // returns null
     * }</pre>
     *
     * @param item the DynamoDB item map with {@link AttributeValue} objects, can be {@code null}
     * @param mapSupplier function to create the target map instance, receiving the expected size
     * @return a Map with converted Java objects, or {@code null} if {@code item} is {@code null}
     * @throws IllegalArgumentException if {@code mapSupplier} is {@code null}, an attribute value in {@code item} has no supported
     *         DynamoDB type, or the map from {@code mapSupplier} rejects an attribute name or decoded value (for example, a
     *         {@code NULL} attribute for a {@code ConcurrentHashMap})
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
     * Converts a DynamoDB GetItemResponse to a Java entity of the specified class.
     *
     * <p>This method extracts the item from the GetItemResponse and converts it to an entity
     * using the specified target class. If the response does not contain an item, it returns null.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * GetItemResponse resp = GetItemResponse.builder()
     *     .item(Map.of("id", AttributeValue.fromS("u1"), "name", AttributeValue.fromS("Alice")))
     *     .build();
     * User user = toEntity(resp, User.class);          // user.getId()="u1", user.getName()="Alice"
     *
     * // No item present (key not found) -> null
     * User none = toEntity(GetItemResponse.builder().build(), User.class); // returns null
     *
     * User n = toEntity((GetItemResponse) null, User.class);               // returns null
     * }</pre>
     *
     * @param <T> the type of the entity to convert to
     * @param getItemResponse the GetItemResponse containing the item to convert, can be {@code null}
     * @param targetClass the entity class to instantiate; must be a bean class (not a {@link Map} type) built through a no-args
     *                    constructor (private works) and setters or public non-final fields, a builder, a record's canonical
     *                    constructor, or a constructor taking all its properties (or, failing that, if it has computed getter-only
     *                    properties, its field-backed properties) in declaration order; a class with getters only needs one of the
     *                    latter, even with a no-args constructor (see {@link #toEntity(Map, Class)}). Must not be null.
     * @return an instance of the target class representing the item, or null if {@code getItemResponse}
     *         is null or contains no item
     * @throws IllegalArgumentException if {@code targetClass} is null, or an item is present and {@code targetClass} is not a bean class,
     *         is a {@link Map} type (an entity-annotated {@code Map} subclass included), or the item's attributes cannot be mapped to the
     *         bean properties
     * @throws RuntimeException if an attribute cannot be converted to the requested Java type, or the target bean or container cannot be constructed or
     *         populated
     * @throws ParsingException if recursive construction of an {@code EnumMap} is required but its resolved key type is not a concrete enum,
     *         or a value read with a field number format does not completely match that format
     */
    public static <T> T toEntity(final GetItemResponse getItemResponse, final Class<T> targetClass) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        if (getItemResponse == null || !getItemResponse.hasItem()) {
            return null;
        }

        return toEntity(getItemResponse.item(), targetClass);
    }

    /**
     * Converts a DynamoDB item Map to a Java entity of the specified class.
     *
     * <p>Each attribute is mapped to a property whose name matches the attribute name (or whose
     * {@code @Column} alias matches it). Attribute names containing a {@code '.'} are treated as
     * nested-property paths (e.g. {@code "address.city"}), whose values are converted as for the last property of the path
     * named directly. Such a path is assigned through the dependency's path setter, which creates a missing intermediate bean
     * through its no-args constructor and assigns into an existing one in place: a path through a nested record or another
     * bean without a no-args constructor fails the item ({@link IllegalArgumentException} when the intermediate value is
     * missing, {@link ClassCastException} when an earlier attribute already set it); read such a nested bean from an {@code M}
     * attribute instead. A read-only intermediate property (such as a computed getter-only property) is written into the instance its
     * getter returns; when it returns {@code null} the attribute is ignored without its value being decoded, as that property
     * named directly is. An intermediate bean whose accessors copy it is set on its owner again after the write, so the value is
     * kept; in a builder-based {@code targetClass}, the first intermediate of a path is the one created for an earlier dotted
     * attribute of the item (a plain attribute of that property before it is replaced). From its first collection property
     * on, a path is written by the dependency's path setter, which writes into the first element of the collection, or into a
     * new bean it adds when the collection is missing or empty; a read-only property that returns {@code null} there drops
     * the attribute too, except in a bean the path setter creates (a new element, or a bean it creates for a {@code null}
     * property after the collection), where it fails the item with {@link UnsupportedOperationException}. In a builder-based
     * {@code targetClass}, a path whose first property is the collection reads it from the builder and fails the item with
     * {@link ClassCastException}.
     * Attributes that do not
     * correspond to any declared property are silently ignored, as are attributes of read-only properties, which cannot be
     * assigned. In a mutable bean a getter without a setter is a property only in an {@code @Entity}-annotated class or a
     * subclass of one, where {@link #toItem(Object)} writes its value: it is such a read-only property when no field of the
     * same name backs it (a computed value) or it is marked {@code @AccessFieldByMethod}, and is otherwise assigned through
     * that field. In any other mutable bean (a plain or {@code @Table} class) it is no property at all, neither written nor
     * read. In a record, a public no-argument instance method named like a getter
     * ({@code getX()}, {@code isX()} or {@code hasX()}) is a property too: {@link #toItem(Object)} writes it, and reading an
     * item into the record ignores that attribute, since the canonical constructor builds the record from its components alone.
     * A computed getter (one no field backs) of an immutable {@code @Entity} bean that is built through a constructor over its
     * field-backed properties only (a constructor that also takes the computed property receives the stored value) is treated
     * the same way, as is a property of a builder-based bean that its builder has no setter for: written by
     * {@link #toItem(Object)}, ignored on read. An ignored attribute is not decoded or converted, so a
     * stored value that does not fit the getter's type cannot fail the item; a dotted attribute whose path starts at such a
     * property of {@code targetClass}, or ends at such a property of a nested immutable bean, is ignored the same way.</p>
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
     * <p>Native binary values in collections, arrays, maps, and directly mapped bean properties are converted to their declared
     * {@code byte[]} or {@link ByteBuffer} type. This conversion follows nested containers, bean type parameters, and generic
     * {@code Optional}, {@code Nullable}, and {@link Holder} wrappers. ByteBuffer results from binary attributes, and Base64 text read
     * into a {@link ByteBuffer} property of the item or of a directly mapped bean, or into the ByteBuffer of an item's
     * {@code Optional}, {@code Nullable}, or {@link Holder} property (which {@link #toItem(Object)} writes back as binary), are readable
     * from position zero, and {@code Object}-typed slots retain their natural Java representations. Base64 text read with JSON
     * semantics (in the beans described below, or in JSON text) follows the JSON codec's buffer convention instead: the decoded bytes
     * precede the buffer's position, so call {@link ByteBuffer#flip()} before reading them.</p>
     *
     * <p>Enum properties use their declared representation, so a {@code CODE} enum accepts both the constant names that
     * {@link #toItem(Object)} writes and numeric codes. {@code Number} properties use JSON numeric inference for {@code N} values.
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
     * wrapper only after several recurrences. Recursive schemas with no reachable field number format use the ordinary
     * typed JSON reader. The complete formatted value must match; trailing content is rejected.</p>
     *
     * <p>Direct native bean and bean-array properties instead retain map-to-bean rules: SERIALIZE_ONLY properties that have a write path
     * (a writable field or a setter) and dotted paths are assigned, read-only properties (including getter-only properties of an
     * {@code @AccessFieldByMethod} bean) are skipped, property types (including generics and enum representations) are retained, and scalar conversion
     * does not apply JSON date/number formats. Their nested containers retain the dependency's native conversion factories and
     * map-key collision checks. A String assignable to a container's element type remains a single literal element in this context.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> item = new LinkedHashMap<>();
     * item.put("id", AttributeValue.fromS("u1"));
     * item.put("age", AttributeValue.fromN("30"));
     * User user = toEntity(item, User.class);          // user.getId()="u1", user.getAge()=30
     *
     * // Unknown attributes are silently ignored
     * Map<String, AttributeValue> withExtra = new LinkedHashMap<>();
     * withExtra.put("id", AttributeValue.fromS("u1"));
     * withExtra.put("noSuchField", AttributeValue.fromS("x"));
     * User u2 = toEntity(withExtra, User.class);        // id="u1"; "noSuchField" ignored
     *
     * // An empty map yields a fresh entity with default (null) properties
     * User empty = toEntity(new HashMap<>(), User.class); // non-null; empty.getId()==null
     *
     * User n = toEntity((Map<String, AttributeValue>) null, User.class); // returns null
     * }</pre>
     *
     * @param <T> the type of the entity to convert to
     * @param item the Map representing the DynamoDB item, can be {@code null}
     * @param targetClass the entity class to instantiate; must be a bean class (not a {@link Map} type) built through a no-args
     *                    constructor (private works) and setters or public non-final fields, a builder, a record's canonical
     *                    constructor, or a constructor taking all its properties (or, failing that, if it has computed getter-only
     *                    properties, its field-backed properties) in declaration order, as described under "Target construction"
     *                    above; a bean built none of these ways (a bean with getters only and a no-args constructor included) fails
     *                    with {@link UnsupportedOperationException}. Must not be null.
     * @return an instance of {@code targetClass} populated from {@code item}, or {@code null} if {@code item} is {@code null}
     * @throws IllegalArgumentException if {@code targetClass} is null, or {@code item} is non-null and {@code targetClass} is not a bean class,
     *         is a {@link Map} type (an entity-annotated {@code Map} subclass included), or the item's attributes cannot be mapped to the
     *         bean properties
     * @throws RuntimeException if an attribute cannot be converted to the requested Java type, or the target bean or container cannot be constructed or
     *         populated
     * @throws ParsingException if recursive construction of an {@code EnumMap} is required but its resolved key type is not a concrete enum,
     *         or a value read with a field number format does not completely match that format
     */
    public static <T> T toEntity(final Map<String, AttributeValue> item, final Class<T> targetClass) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return toEntity(item, N.typeOf(targetClass), DynamoDBExecutor::toValue, MappingContext.ITEM);
    }

    /**
     * Reads a row from a DynamoDB {@link GetItemResponse} and converts it to a value of the specified class.
     *
     * <p>This method extracts the item from the {@code GetItemResponse} and converts it to a value
     * (entity, Map, array, collection, or single value) of the specified class. If the response does not
     * contain an item, it returns {@code null} when {@code rowClass} is {@code null}, otherwise the default
     * value for {@code rowClass}.</p>
     *
     * @param <T> the type of the value to convert to
     * @param getItemResponse the {@code GetItemResponse} containing the item to convert, can be {@code null}
     * @param rowClass the class of the value to convert to, can be {@code null}
     * @return an instance of {@code rowClass} representing the item, or the default value of {@code rowClass}
     *         (or {@code null} if {@code rowClass} is {@code null}) if no item is present
     * @throws IllegalArgumentException if an item is present and cannot be converted to {@code rowClass}
     * @throws RuntimeException if an attribute cannot be converted to the requested Java type, or the target bean or container cannot be constructed or
     *         populated
     */
    static <T> T readRow(final GetItemResponse getItemResponse, final Class<T> rowClass) throws IllegalArgumentException, RuntimeException {
        if (getItemResponse == null || !getItemResponse.hasItem()) {
            return rowClass == null ? null : N.defaultValueOf(rowClass);
        }

        return readRow(getItemResponse.item(), rowClass);
    }

    /**
     * Reads a row from a DynamoDB item Map and converts it to a value of the specified class.
     *
     * <p>This method converts the given item Map to a value of the specified class. The target class may be
     * an object array, collection, Map, bean/entity, or a single-value type (when the row has a single column).
     * If {@code row} is {@code null}, it returns {@code null} when {@code rowClass} is {@code null}, otherwise
     * the default value for {@code rowClass}.</p>
     *
     * @param <T> the type of the value to convert to
     * @param row the Map representing the DynamoDB item, can be {@code null}
     * @param rowClass the class of the value to convert to, can be {@code null}
     * @return an instance of {@code rowClass} representing the item, or the default value of {@code rowClass}
     *         (or {@code null} if {@code rowClass} is {@code null}) if {@code row} is {@code null}
     * @throws IllegalArgumentException if the row/column type is not supported
     * @throws RuntimeException if an attribute cannot be converted to the requested Java type, or the target bean or container cannot be constructed or
     *         populated
     */
    @SuppressWarnings("rawtypes")
    static <T> T readRow(final Map<String, AttributeValue> row, final Class<T> rowClass) throws IllegalArgumentException, RuntimeException {
        if (row == null) {
            return rowClass == null ? null : N.defaultValueOf(rowClass);
        }

        final Type<T> rowType = rowClass == null ? null : N.typeOf(rowClass);
        final int columnCount = row.size();

        if (rowType == null || rowType.isObjectArray()) {
            final Object[] a = rowClass == null ? new Object[columnCount] : N.newArray(rowClass.getComponentType(), columnCount);
            final Class<?> componentType = a.getClass().getComponentType();
            int idx = 0;

            for (final Map.Entry<String, AttributeValue> entry : row.entrySet()) {
                a[idx++] = toValue(entry.getValue(), componentType);
            }

            return (T) a;
        } else if (rowType.isCollection()) {
            return (T) readCollectionRow(row, (Class<Collection>) rowClass, DynamoDBExecutor::toValue);
        } else if (rowType.isMap()) {
            return (T) toRowClass(toMap(row, IntFunctions.ofMap((Class<Map>) rowClass)), rowClass);
        } else if (rowType.isBean()) {
            return toEntity(row, rowType, DynamoDBExecutor::toValue, MappingContext.ITEM);
        } else if (columnCount == 1) {
            return toValue(row.values().iterator().next(), rowClass);
        } else {
            throw new IllegalArgumentException("Column count must be 1 to map a row to the single-value type: " + ClassUtil.getCanonicalClassName(rowClass)
                    + ", but the row has " + columnCount + " columns");
        }
    }

    // N.newCollection and IntFunctions.ofMap return a mutable stand-in for a row class they cannot create as such (an
    // ArrayList for ImmutableList, a HashSet for ImmutableSet, a HashMap for ImmutableMap, a TreeMap for ImmutableSortedMap).
    // WHY: handing the stand-in back as the row put HashMaps into a List<ImmutableMap> (toList/list/stream), which failed with
    // ClassCastException only where the caller read a row, and made getItem(..., ImmutableMap.class) return a HashMap.
    // N.convert copies such a stand-in into the requested immutable type, keeping the values as they are; a stand-in that it
    // cannot turn into the row class (an EnumMap row class, whose keys must be enums, or an AbstractQueue) now fails with
    // IllegalArgumentException instead of being returned as a row of another class. A null row (a null element of a
    // hand-built item list read into a Map row type) stays null, as in the v1 executor's twin of this helper.
    private static Object toRowClass(final Object row, final Class<?> rowClass) {
        return row == null || rowClass.isInstance(row) ? row : N.convert(row, rowClass);
    }

    /**
     * Creates a reusable row mapper that converts a DynamoDB item map to a value of the specified class.
     *
     * <p>The returned function applies the same conversion rules as {@link #readRow(Map, Class)}: object
     * arrays, collections, Maps, and bean/entity classes are mapped structurally, while any other class
     * requires the row to have exactly one column.</p>
     *
     * @param <T> the type of the value to convert to
     * @param rowClass the class of the value to convert to, must not be {@code null}
     * @return a function converting an item map to a {@code rowClass} value, never {@code null}
     * @throws IllegalArgumentException if {@code rowClass} is {@code null}
     */
    @SuppressWarnings("rawtypes")
    static <T> Function<Map<String, AttributeValue>, T> createRowMapper(final Class<T> rowClass) throws IllegalArgumentException {
        N.checkArgNotNull(rowClass, cs.rowClass);

        final Type<T> rowType = N.typeOf(rowClass);

        if (rowType.isObjectArray()) {
            final Class<?> componentType = rowClass.getComponentType();
            return row -> {
                final Object[] a = N.newArray(componentType, row.size());
                int idx = 0;

                for (final Map.Entry<String, AttributeValue> entry : row.entrySet()) {
                    a[idx++] = toValue(entry.getValue(), componentType);
                }

                return (T) a;
            };
        } else if (rowType.isCollection()) {
            return row -> (T) readCollectionRow(row, (Class<Collection>) rowClass, DynamoDBExecutor::toValue);
        } else if (rowType.isMap()) {
            // Resolve the map supplier on the first row, then reuse it: IntFunctions.ofMap throws for a Map class it cannot
            // instantiate (e.g. an abstract HashMap subclass), and that failure belongs to applying the mapper (as documented
            // for readRow and the list/stream conversions), not to creating it, so an empty result still returns no rows. A
            // racing first call (parallel stream) only resolves the same stateless supplier twice.
            final IntFunction<? extends Map<String, Object>>[] mapSupplierHolder = new IntFunction[1];

            return row -> {
                IntFunction<? extends Map<String, Object>> mapSupplier = mapSupplierHolder[0];

                if (mapSupplier == null) {
                    //noinspection rawtypes
                    mapSupplier = IntFunctions.ofMap((Class<Map>) rowClass);
                    mapSupplierHolder[0] = mapSupplier;
                }

                return (T) toRowClass(toMap(row, mapSupplier), rowClass);
            };
        } else if (rowType.isBean()) {
            // Reuse the resolved row type instead of re-validating and looking it up for every row.
            return row -> toEntity(row, rowType, DynamoDBExecutor::toValue, MappingContext.ITEM);
        } else {
            return row -> {
                if (row.size() != 1) {
                    throw new IllegalArgumentException("Column count must be 1 to map a row to the single-value type: "
                            + ClassUtil.getCanonicalClassName(rowClass) + ", but the row has " + row.size() + " columns");
                }

                return toValue(row.values().iterator().next(), rowClass);
            };
        }
    }

    /**
     * Resolves the DynamoDB attribute name for a bean property; bridge for {@link AsyncDynamoDBExecutor}'s
     * static import, delegating to the shared implementation.
     *
     * @param propInfo the bean property metadata
     * @param namingPolicy the naming policy to apply when no {@code @Column} name is present
     * @return the attribute name to use for the property, never {@code null}
     */
    protected static String getAttrName(final PropInfo propInfo, final NamingPolicy namingPolicy) {
        return DynamoDBExecutorBase.getAttrName(propInfo, namingPolicy);
    }

    /**
     * Rejects an entity class with a non-ID property that maps to a primary-key attribute name; bridge for
     * {@link AsyncDynamoDBExecutor}'s static import, delegating to the shared implementation.
     *
     * @param beanInfo the metadata of the entity class
     * @param keyPropInfos the mapper's ID properties (matched by name)
     * @param keyAttrNames the DynamoDB key attribute names of {@code keyPropInfos}, in the same order
     * @param namingPolicy the mapper's naming policy
     * @throws IllegalArgumentException if a non-ID property of {@code beanInfo} maps to a key attribute name
     */
    protected static void checkNoKeyAttributeAlias(final BeanInfo beanInfo, final List<PropInfo> keyPropInfos, final List<String> keyAttrNames,
            final NamingPolicy namingPolicy) throws IllegalArgumentException {
        DynamoDBExecutorBase.checkNoKeyAttributeAlias(beanInfo, keyPropInfos, keyAttrNames, namingPolicy);
    }

    /**
     * Rejects a concrete entity class that no item can be read into; bridge for {@link AsyncDynamoDBExecutor}'s static import,
     * delegating to the shared implementation.
     *
     * @param beanInfo the metadata of the mapper's entity class
     * @throws IllegalArgumentException if the class is concrete and abacus-common can create no instance of it on read (it is
     *         immutable to abacus-common and has neither a builder nor a constructor taking its properties)
     */
    protected static void checkReadableEntityClass(final BeanInfo beanInfo) throws IllegalArgumentException {
        DynamoDBExecutorBase.checkReadableEntityClass(beanInfo);
    }

    /**
     * Checks the row type of {@code query(QueryRequest, Class)} before any request is sent; bridge for
     * {@link AsyncDynamoDBExecutor}'s static import, delegating to the shared implementation.
     *
     * @param targetClass the requested row type; {@code null} passes
     * @throws IllegalArgumentException if {@code targetClass} is not {@code null} and is neither a {@link Map} type nor a bean class
     */
    protected static void checkDatasetRowType(final Class<?> targetClass) throws IllegalArgumentException {
        DynamoDBExecutorBase.checkDatasetRowType(targetClass);
    }

    /**
     * Converts an {@link AttributeValue} to its natural Java value.
     *
     * <p>This method extracts the value from the {@code AttributeValue} based on its underlying DynamoDB type
     * (S, N, BOOL, B, SS, NS, BS, L, or M) without applying any explicit target type conversion: an {@code N}
     * value is returned as its raw decimal String (as are the elements of an {@code NS} set), a {@code B} value as a
     * {@code byte[]}, and {@code L}/{@code M} values as a {@code List}/{@code Map} of recursively converted values.
     * If the {@code AttributeValue} is {@code null} or represents a NULL value, it returns {@code null}.</p>
     *
     * @param x the {@code AttributeValue} to convert, can be {@code null}
     * @return the converted value, or {@code null} if {@code x} is {@code null} or represents a NULL value
     * @throws IllegalArgumentException if the attribute type is not supported
     */
    static Object toValue(final AttributeValue x) throws IllegalArgumentException {
        return toValue(x, null);
    }

    /**
     * Converts an {@link AttributeValue} to a Java value of the specified type.
     *
     * <p>This method extracts the value from the {@code AttributeValue} based on its underlying DynamoDB type
     * and, if {@code targetClass} is provided and not already assignable, converts it to that class (so an
     * {@code N} value, decoded as its raw decimal String, becomes e.g. an {@code Integer} or {@code BigDecimal}).
     * If the {@code AttributeValue} is {@code null} or represents a NULL value, it returns {@code null} when
     * {@code targetClass} is {@code null}, otherwise the default value for {@code targetClass}.</p>
     *
     * @param <T> the type of the value to convert to
     * @param x the {@code AttributeValue} to convert, can be {@code null}
     * @param targetClass the class of the target value, can be {@code null}
     * @return the converted value, or {@code null}/default value for {@code targetClass} if {@code x} is
     *         {@code null} or represents a NULL value
     * @throws IllegalArgumentException if the attribute type is not supported
     * @throws RuntimeException if the decoded attribute cannot be converted to {@code targetClass}
     */
    static <T> T toValue(final AttributeValue x, final Class<T> targetClass) throws IllegalArgumentException, RuntimeException {
        if (x == null || N.isTrue(x.nul())) {
            return targetClass == null ? null : N.defaultValueOf(targetClass);
        }

        Object ret = null;

        if (Strings.isNotEmpty(x.s())) {
            ret = x.s();
        } else if (Strings.isNotEmpty(x.n())) {
            ret = x.n();
        } else if (x.bool() != null) {
            ret = x.bool();
        } else if (x.b() != null) {
            ret = x.b().asByteArray();
        } else if (x.hasSs()) {
            // The SDK returns unmodifiable lists for SS/NS; copy them like the L/M/BS branches
            // so a converted item is a plain Java value and matches the v1 executor's mutable set lists.
            ret = new ArrayList<>(x.ss());
        } else if (x.hasNs()) {
            ret = new ArrayList<>(x.ns());
        } else if (x.hasBs()) {
            final List<SdkBytes> bs = x.bs();
            final List<byte[]> val = new ArrayList<>(bs.size());

            for (SdkBytes b : bs) {
                val.add(b.asByteArray());
            }

            ret = val;
        } else if (x.hasL()) {
            final List<AttributeValue> attrVals = x.l();
            final List<Object> val = new ArrayList<>(attrVals.size());

            for (final AttributeValue attrVal : attrVals) {
                val.add(toValue(attrVal));
            }

            ret = val;
        } else if (x.hasM()) {
            final Map<String, AttributeValue> attrMap = x.m();
            final Map<String, Object> val = N.newLinkedHashMap(attrMap.size());

            for (final Map.Entry<String, AttributeValue> entry : attrMap.entrySet()) {
                val.put(entry.getKey(), toValue(entry.getValue()));
            }

            ret = val;
        } else if (x.s() != null) {
            ret = x.s();
        } else if (x.n() != null) {
            ret = x.n();
        } else if (x.nul() != null) {
            // Degenerate hand-built AttributeValue with NUL=false (DynamoDB itself only emits NUL=true,
            // which is handled at the top). Mirrors the v1 getNULL() fallback instead of throwing.
            ret = x.nul();
        } else {
            throw new IllegalArgumentException("Unsupported Attribute type: " + x);
        }

        if (targetClass == null || ret == null || targetClass.isAssignableFrom(ret.getClass())) {
            return (T) ret;
        }

        return (T) convertValue(ret, targetClass);
    }

    /**
     * Converts a BatchGetItemResponse to a Map of entity lists, where each key is the table name and the value is a list of entities.
     *
     * <p>This method extracts the responses from the BatchGetItemResponse and converts them to a Map of entity lists
     * using the specified target class. If the response does not contain any items, it returns an empty map.</p>
     *
     * @param <T> the type of the entities to convert to
     * @param batchGetItemResponse the BatchGetItemResponse containing the items to convert, can be {@code null}
     * @param targetClass the class of the entities to convert to
     * @return a Map where each key is the table name and the value is a list of entities, never null
     * @throws IllegalArgumentException if the response contains table results and {@code targetClass} is null, or an item cannot be
     *         converted to {@code targetClass}
     * @throws RuntimeException if an attribute cannot be converted to the requested Java type, or the target bean or container cannot be constructed or
     *         populated
     */
    static <T> Map<String, List<T>> toEntities(final BatchGetItemResponse batchGetItemResponse, final Class<T> targetClass)
            throws IllegalArgumentException, RuntimeException {
        if (batchGetItemResponse == null || !batchGetItemResponse.hasResponses()) {
            return new LinkedHashMap<>();
        }

        return toEntities(batchGetItemResponse.responses(), targetClass);
    }

    /**
     * Converts a Map of table items to a Map of entity lists, where each key is the table name and the value is a list of entities.
     *
     * <p>This method extracts the items from the provided map and converts them to a Map of entity lists
     * using the specified target class. If the map does not contain any items, it returns an empty map.</p>
     *
     * @param <T> the type of the entities to convert to
     * @param tableItems a Map where each key is the table name and the value is a list of items (Maps)
     * @param targetClass the class of the entities to convert to
     * @return a Map where each key is the table name and the value is a list of entities, never null
     * @throws IllegalArgumentException if {@code tableItems} is non-empty and {@code targetClass} is null, or an item cannot be converted
     *         to {@code targetClass}
     * @throws RuntimeException if an attribute cannot be converted to the requested Java type, or the target bean or container cannot be constructed or
     *         populated
     */
    static <T> Map<String, List<T>> toEntities(final Map<String, List<Map<String, AttributeValue>>> tableItems, final Class<T> targetClass)
            throws IllegalArgumentException, RuntimeException {
        final Map<String, List<T>> tableEntities = N.newLinkedHashMap(N.size(tableItems));

        if (N.notEmpty(tableItems)) {
            final Function<Map<String, AttributeValue>, T> mapper = createRowMapper(targetClass);

            for (final Map.Entry<String, List<Map<String, AttributeValue>>> entry : tableItems.entrySet()) {
                final List<Map<String, AttributeValue>> items = entry.getValue();
                final List<T> list = new ArrayList<>(N.size(items));

                if (N.notEmpty(items)) {
                    for (final Map<String, AttributeValue> item : items) {
                        list.add(mapper.apply(item));
                    }
                }

                tableEntities.put(entry.getKey(), list);
            }
        }

        return tableEntities;
    }

    /**
     * Converts a QueryResponse to a List of entities of the specified class.
     *
     * <p>This method extracts the items from the QueryResponse and converts them to a List of entities
     * using the specified target class. If the response does not contain any items (no {@code Items} member, or an empty
     * one), it returns an empty list. An item without attributes (the SDK stores a {@code null} item of a hand-built response
     * as an empty map) becomes an empty bean, {@code Map}, array or collection, and is rejected for a single-value
     * {@code targetClass} because it has no column.</p>
     *
     * <p><b>Single page only:</b> Only the items already present in {@code queryResult} are converted;
     * this does not follow {@code lastEvaluatedKey}. Use {@link #list(QueryRequest, Class)} for
     * transparent pagination.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * QueryResponse qr = QueryResponse.builder()
     *     .items(List.of(Map.of("id", AttributeValue.fromS("1")),
     *                    Map.of("id", AttributeValue.fromS("2"))))
     *     .build();
     * List<User> users = toList(qr, User.class);       // size 2; users.get(0).getId()="1"
     *
     * // No items / null response -> empty (non-null) list
     * List<User> none = toList(QueryResponse.builder().build(), User.class); // returns []
     * List<User> n = toList((QueryResponse) null, User.class);               // returns []
     * }</pre>
     *
     * @param <T> the type of the entities to convert to
     * @param queryResult the QueryResponse containing the items to convert
     * @param targetClass the class of the entities to convert to
     * @return a List of entities, never null
     * @throws IllegalArgumentException if {@code targetClass} is null, or a selected row cannot be converted to {@code targetClass}
     * @throws RuntimeException if an attribute cannot be converted to the requested Java type, or the target bean or container cannot be constructed or
     *         populated
     */
    public static <T> List<T> toList(final QueryResponse queryResult, final Class<T> targetClass) throws IllegalArgumentException, RuntimeException {
        return toList(queryResult, 0, Integer.MAX_VALUE, targetClass);
    }

    /**
     * Converts a QueryResponse to a List of entities, slicing the single response page.
     *
     * <p><b>Single page only:</b> Only the items present in {@code queryResult} are considered;
     * {@code offset} and {@code count} index into <i>that</i> page (not across all paginated
     * results). For end-to-end pagination use the {@link #list(QueryRequest, Class)} overload.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * QueryResponse qr = QueryResponse.builder()
     *     .items(List.of(Map.of("id", AttributeValue.fromS("1")),
     *                    Map.of("id", AttributeValue.fromS("2")),
     *                    Map.of("id", AttributeValue.fromS("3"))))
     *     .build();
     * List<User> page = toList(qr, 1, 2, User.class);  // size 2; ids "2","3"
     *
     * // Offset past the end -> empty list
     * List<User> empty = toList(qr, 5, 10, User.class); // returns []
     *
     * // A null result returns an empty list after the offset/count range has been validated.
     * List<User> none = toList((QueryResponse) null, 0, 10, User.class); // returns []
     *
     * List<User> bad = toList(qr, -1, 1, User.class);  // throws IllegalArgumentException
     * }</pre>
     *
     * @param <T> the type of the entities to convert to
     * @param queryResult the QueryResponse containing the items to convert
     * @param offset the starting index within the single response page (0-based)
     * @param count the maximum number of items to take from {@code offset}
     * @param targetClass the class of the entities to convert to
     * @return a List of entities materialized from the sliced page, never null
     * @throws IllegalArgumentException if {@code offset} or {@code count} is negative, or {@code targetClass} is null, or a selected row cannot be
     *         converted to {@code targetClass}
     * @throws RuntimeException if an attribute cannot be converted to the requested Java type, or the target bean or container cannot be constructed or
     *         populated
     */
    public static <T> List<T> toList(final QueryResponse queryResult, final int offset, final int count, final Class<T> targetClass)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgument(offset >= 0 && count >= 0, "'offset' and 'count' can't be negative: %s, %s", offset, count);
        N.checkArgNotNull(targetClass, cs.targetClass);

        if (queryResult == null || !queryResult.hasItems()) {
            return new ArrayList<>(0);
        }

        return toList(queryResult.items(), offset, count, targetClass);
    }

    /**
     * Converts a ScanResponse to a List of entities of the specified class.
     *
     * <p>This method extracts the items from the ScanResponse and converts them to a List of entities
     * using the specified target class. If the response does not contain any items, it returns an empty list.</p>
     *
     * <p><b>Single page only:</b> Only the items already present in {@code scanResult} are converted;
     * this does not follow {@code lastEvaluatedKey}. Use the streaming {@code scan(...)} overloads to
     * iterate every matching item.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ScanResponse sr = ScanResponse.builder()
     *     .items(List.of(Map.of("id", AttributeValue.fromS("a")),
     *                    Map.of("id", AttributeValue.fromS("b"))))
     *     .build();
     * List<User> users = toList(sr, User.class);       // size 2; users.get(0).getId()="a"
     *
     * List<User> none = toList(ScanResponse.builder().build(), User.class); // returns []
     * }</pre>
     *
     * @param <T> the type of the entities to convert to
     * @param scanResult the ScanResponse containing the items to convert
     * @param targetClass the class of the entities to convert to
     * @return a List of entities, never null
     * @throws IllegalArgumentException if {@code targetClass} is null, or a selected row cannot be converted to {@code targetClass}
     * @throws RuntimeException if an attribute cannot be converted to the requested Java type, or the target bean or container cannot be constructed or
     *         populated
     */
    public static <T> List<T> toList(final ScanResponse scanResult, final Class<T> targetClass) throws IllegalArgumentException, RuntimeException {
        return toList(scanResult, 0, Integer.MAX_VALUE, targetClass);
    }

    /**
     * Converts a ScanResponse to a List of entities, slicing the single response page.
     *
     * <p><b>Single page only:</b> Only the items present in {@code scanResult} are considered;
     * {@code offset} and {@code count} index into <i>that</i> page (not across all paginated
     * results). Use the streaming {@code scan(...)} overloads to iterate every matching item.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ScanResponse sr = ScanResponse.builder()
     *     .items(List.of(Map.of("id", AttributeValue.fromS("a")),
     *                    Map.of("id", AttributeValue.fromS("b")),
     *                    Map.of("id", AttributeValue.fromS("c"))))
     *     .build();
     * List<User> page = toList(sr, 1, 1, User.class);  // size 1; page.get(0).getId()="b"
     *
     * List<User> bad = toList(sr, 0, -1, User.class);  // throws IllegalArgumentException
     * }</pre>
     *
     * @param <T> the type of the entities to convert to
     * @param scanResult the ScanResponse containing the items to convert
     * @param offset the starting index within the single response page (0-based)
     * @param count the maximum number of items to take from {@code offset}
     * @param targetClass the class of the entities to convert to
     * @return a List of entities materialized from the sliced page, never null
     * @throws IllegalArgumentException if {@code offset} or {@code count} is negative, or {@code targetClass} is null, or a selected row cannot be
     *         converted to {@code targetClass}
     * @throws RuntimeException if an attribute cannot be converted to the requested Java type, or the target bean or container cannot be constructed or
     *         populated
     */
    public static <T> List<T> toList(final ScanResponse scanResult, final int offset, final int count, final Class<T> targetClass)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgument(offset >= 0 && count >= 0, "'offset' and 'count' can't be negative: %s, %s", offset, count);
        N.checkArgNotNull(targetClass, cs.targetClass);

        if (scanResult == null || !scanResult.hasItems()) {
            return new ArrayList<>(0);
        }

        return toList(scanResult.items(), offset, count, targetClass);
    }

    /**
     * Converts a List of DynamoDB items (Maps) to a List of entities of the specified class.
     *
     * <p>This method extracts the items from the provided list and converts them to a List of entities
     * using the specified target class. If the list is empty, it returns an empty list.</p>
     *
     * @param <T> the type of the entities to convert to
     * @param items the List of DynamoDB items (Maps) to convert
     * @param targetClass the class of the entities to convert to
     * @return a List of entities, never null
     * @throws IllegalArgumentException if {@code targetClass} is null, or an item cannot be converted to {@code targetClass}
     * @throws RuntimeException if an attribute cannot be converted to the requested Java type, or the target bean or container cannot be constructed or
     *         populated
     */
    static <T> List<T> toList(final List<Map<String, AttributeValue>> items, final Class<T> targetClass) throws IllegalArgumentException, RuntimeException {
        return toList(items, 0, Integer.MAX_VALUE, targetClass);
    }

    /**
     * Converts a List of DynamoDB items (Maps) to a List of entities of the specified class with pagination support.
     *
     * <p>This method extracts the items from the provided list and converts them to a List of entities
     * using the specified target class, starting from the given offset and limiting the number of items to count.
     * If the list is empty, it returns an empty list.</p>
     *
     * @param <T> the type of the entities to convert to
     * @param items the List of DynamoDB items (Maps) to convert
     * @param offset the starting index for pagination
     * @param count the maximum number of items to return
     * @param targetClass the class of the entities to convert to
     * @return a List of entities, never null
     * @throws IllegalArgumentException if {@code offset} or {@code count} is negative, {@code targetClass} is null, or a selected item cannot
     *         be converted to {@code targetClass}
     * @throws RuntimeException if an attribute cannot be converted to the requested Java type, or the target bean or container cannot be constructed or
     *         populated
     */
    static <T> List<T> toList(final List<Map<String, AttributeValue>> items, final int offset, int count, final Class<T> targetClass)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgument(offset >= 0 && count >= 0, "'offset' and 'count' can't be negative: %s, %s", offset, count);

        final Function<Map<String, AttributeValue>, T> mapper = createRowMapper(targetClass);
        final int size = N.size(items);
        final List<T> resultList = new ArrayList<>(offset < size ? N.min(count, size - offset) : 0);

        for (int i = offset; i < size && count > 0; i++, count--) {
            resultList.add(mapper.apply(items.get(i)));
        }

        return resultList;
    }

    /**
     * Extracts a Dataset from a QueryResponse.
     *
     * <p><b>Single page only:</b> This method materializes only the items present in the supplied
     * {@code queryResult}. It does <i>not</i> follow {@code lastEvaluatedKey} or fetch additional
     * pages — use {@link #query(QueryRequest)} for transparent pagination.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * QueryResponse qr = QueryResponse.builder()
     *     .items(List.of(Map.of("id", AttributeValue.fromS("1"), "name", AttributeValue.fromS("Alice")),
     *                    Map.of("id", AttributeValue.fromS("2"), "name", AttributeValue.fromS("Bob"))))
     *     .build();
     * Dataset ds = extractData(qr);                    // ds.size()==2; columns: id, name
     *
     * // No items -> empty Dataset (size 0)
     * Dataset empty = extractData(QueryResponse.builder().build()); // empty.size()==0
     *
     * Dataset n = extractData((QueryResponse) null);   // throws IllegalArgumentException
     * }</pre>
     *
     * @param queryResult the QueryResponse containing the items to convert. Must not be {@code null}.
     * @return a Dataset containing the items from this single response page, never {@code null};
     *         empty when the response carries no items, and also when none of its items has any attribute, because a Dataset
     *         without columns has no rows
     * @throws IllegalArgumentException if {@code queryResult} is {@code null}, or an attribute value has no supported DynamoDB type
     * @see #extractData(QueryResponse, int, int)
     */
    public static Dataset extractData(final QueryResponse queryResult) throws IllegalArgumentException {
        return extractData(queryResult, 0, Integer.MAX_VALUE);
    }

    /**
     * Extracts a Dataset from a QueryResponse, slicing the single response page.
     *
     * <p><b>Single page only:</b> Only the items present in {@code queryResult} are considered;
     * {@code offset} and {@code count} index into <i>that</i> page (not across all paginated
     * results). For end-to-end pagination use {@link #query(QueryRequest)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * QueryResponse qr = QueryResponse.builder()
     *     .items(List.of(Map.of("id", AttributeValue.fromS("1")),
     *                    Map.of("id", AttributeValue.fromS("2")),
     *                    Map.of("id", AttributeValue.fromS("3"))))
     *     .build();
     * Dataset ds = extractData(qr, 1, 2);              // ds.size()==2 (rows 2 and 3)
     *
     * Dataset bad = extractData(qr, -1, 1);                // throws IllegalArgumentException
     * Dataset n = extractData((QueryResponse) null, 0, 1); // throws IllegalArgumentException
     * }</pre>
     *
     * @param queryResult the QueryResponse containing the items to convert. Must not be {@code null}.
     * @param offset the starting index within the single response page (0-based)
     * @param count the maximum number of items to take from {@code offset}
     * @return a Dataset containing the sliced page, never null; empty also when none of the selected items has any attribute,
     *         because a Dataset without columns has no rows
     * @throws IllegalArgumentException if {@code queryResult} is {@code null}, {@code offset} or {@code count} is negative, or a selected
     *         attribute value has no supported DynamoDB type
     */
    public static Dataset extractData(final QueryResponse queryResult, final int offset, final int count) throws IllegalArgumentException {
        N.checkArgNotNull(queryResult, cs.queryResult);

        return extractData(queryResult.items(), offset, count);
    }

    /**
     * Extracts a Dataset from a ScanResponse.
     *
     * <p><b>Single page only:</b> This method materializes only the items present in the supplied
     * {@code scanResult}. It does <i>not</i> follow {@code lastEvaluatedKey} or fetch additional
     * pages — use the streaming {@code scan(...)} overloads when you need every matching item.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ScanResponse sr = ScanResponse.builder()
     *     .items(List.of(Map.of("id", AttributeValue.fromS("1")),
     *                    Map.of("id", AttributeValue.fromS("2"))))
     *     .build();
     * Dataset ds = extractData(sr);                    // ds.size()==2; column: id
     *
     * Dataset empty = extractData(ScanResponse.builder().build()); // empty.size()==0
     * Dataset n = extractData((ScanResponse) null);                // throws IllegalArgumentException
     * }</pre>
     *
     * @param scanResult the ScanResponse containing the items to convert. Must not be {@code null}.
     * @return a Dataset containing the items from this single response page, never {@code null};
     *         empty when the response carries no items, and also when none of its items has any attribute, because a Dataset
     *         without columns has no rows
     * @throws IllegalArgumentException if {@code scanResult} is {@code null}, or an attribute value has no supported DynamoDB type
     * @see #extractData(ScanResponse, int, int)
     */
    public static Dataset extractData(final ScanResponse scanResult) throws IllegalArgumentException {
        return extractData(scanResult, 0, Integer.MAX_VALUE);
    }

    /**
     * Extracts a Dataset from a ScanResponse, slicing the single response page.
     *
     * <p><b>Single page only:</b> Only the items present in {@code scanResult} are considered;
     * {@code offset} and {@code count} index into <i>that</i> page (not across all paginated
     * results). Use the streaming {@code scan(...)} overloads to iterate every matching item.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ScanResponse sr = ScanResponse.builder()
     *     .items(List.of(Map.of("id", AttributeValue.fromS("1")),
     *                    Map.of("id", AttributeValue.fromS("2")),
     *                    Map.of("id", AttributeValue.fromS("3"))))
     *     .build();
     * Dataset ds = extractData(sr, 1, 1);              // ds.size()==1 (row 2)
     *
     * Dataset bad = extractData(sr, 0, -1);            // throws IllegalArgumentException
     * }</pre>
     *
     * @param scanResult the ScanResponse containing the items to convert. Must not be {@code null}.
     * @param offset the starting index within the single response page (0-based)
     * @param count the maximum number of items to take from {@code offset}
     * @return a Dataset containing the sliced page, never null; empty also when none of the selected items has any attribute,
     *         because a Dataset without columns has no rows
     * @throws IllegalArgumentException if {@code scanResult} is {@code null}, {@code offset} or {@code count} is negative, or a selected
     *         attribute value has no supported DynamoDB type
     */
    public static Dataset extractData(final ScanResponse scanResult, final int offset, final int count) throws IllegalArgumentException {
        N.checkArgNotNull(scanResult, cs.scanResult);

        return extractData(scanResult.items(), offset, count);
    }

    /**
     * Extracts a Dataset from a List of DynamoDB items (Maps).
     *
     * <p>This method extracts the items from the provided list and converts them to a Dataset.
     * If the list is empty, it returns an empty Dataset. The columns are the attribute names of the selected items in order
     * of first appearance; an item lacking an attribute gets {@code null} there. When no selected item has any attribute the
     * result is empty, because a Dataset without columns has no rows.</p>
     *
     * @param items the List of DynamoDB items (Maps) to convert
     * @param offset the starting index within {@code items} (0-based)
     * @param count the maximum number of items to take from {@code offset}
     * @return a Dataset containing the extracted data, never null
     * @throws IllegalArgumentException if {@code offset} or {@code count} is negative, or a selected attribute value has no supported
     *         DynamoDB type
     */
    static Dataset extractData(final List<Map<String, AttributeValue>> items, final int offset, final int count) throws IllegalArgumentException {
        N.checkArgument(offset >= 0 && count >= 0, "'offset' and 'count' can't be negative: %s, %s", offset, count);

        if (N.isEmpty(items) || count == 0 || offset >= items.size()) {
            return N.newEmptyDataset();
        }

        final int rowCount = N.min(count, items.size() - offset);
        final Set<String> columnNames = N.newLinkedHashSet();

        for (int i = offset, to = offset + rowCount; i < to; i++) {
            columnNames.addAll(items.get(i).keySet());
        }

        final int columnCount = columnNames.size();

        if (columnCount == 0) {
            return N.newEmptyDataset();
        }

        final List<String> columnNameList = new ArrayList<>(columnNames);
        final List<List<Object>> columnList = new ArrayList<>(columnCount);

        for (int i = 0; i < columnCount; i++) {
            columnList.add(new ArrayList<>(rowCount));
        }

        for (int i = offset, to = offset + rowCount; i < to; i++) {
            final Map<String, AttributeValue> item = items.get(i);

            for (int j = 0; j < columnCount; j++) {
                columnList.get(j).add(toValue(item.get(columnNameList.get(j))));
            }
        }

        // The public RowDataset constructor copies every column; these lists are freshly built and never exposed,
        // so hand them over instead of holding two copies of the whole result at once.
        return RowDataset.fromOwnedColumns(columnNameList, columnList);
    }

    /**
     * Retrieves an item from the specified DynamoDB table using AWS SDK v2.
     *
     * <p>This method performs an eventually consistent read by default and returns the item
     * as a Map of attribute names to Java objects. The method leverages AWS SDK v2's enhanced
     * performance and improved resource management for better efficiency.</p>
     *
     * <p><b>AWS SDK v2 Benefits:</b></p>
     * <ul>
     * <li>Improved performance with efficient HTTP client</li>
     * <li>Better resource management with automatic cleanup</li>
     * <li>Enhanced type safety with builder patterns</li>
     * <li>Reduced memory footprint</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> key = asKey("productId", "PROD-123");
     *
     * Map<String, Object> item = executor.getItem("Products", key);
     * if (item != null) {
     *     System.out.println("Product name: " + item.get("productName"));
     *     System.out.println("Price: $" + item.get("price"));
     * } else {
     *     System.out.println("Product not found");
     * }
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table to retrieve the item from; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param key the primary key of the item to retrieve, must include all key attributes. Must not be null.
     * @return the item as a Map of attribute names to values, or null if the item doesn't exist
     * @throws DynamoDbException if DynamoDB rejects the request (a null/empty {@code tableName} or a null {@code key} fails service-side
     *         validation)
     * @throws SdkException if the SDK cannot send the getItem request or DynamoDB rejects it because of credentials, table/key data, conditions,
     *         or service limits
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     * @see #getItem(String, Map, Boolean)
     * @see #getItem(String, Map, Class)
     */
    public Map<String, Object> getItem(final String tableName, final Map<String, AttributeValue> key) throws DynamoDbException, SdkException, RuntimeException {
        if (logger.isDebugEnabled()) {
            logger.debug("getItem on table: {}", tableName);
        }

        return getItem(tableName, key, PROP_MAP_TYPE);
    }

    /**
     * Retrieves an item from the specified DynamoDB table with configurable read consistency using AWS SDK v2.
     *
     * <p>This method performs a GetItem operation with the ability to specify read consistency level.
     * AWS SDK v2 provides enhanced performance and better resource management for this operation
     * compared to the v1 SDK.</p>
     *
     * <p><b>Read Consistency Trade-offs:</b></p>
     * <ul>
     * <li><b>Eventually Consistent (false/null):</b> Default behavior, better performance, lower cost,
     *     may not reflect most recent writes immediately</li>
     * <li><b>Strongly Consistent (true):</b> Guaranteed most recent data, higher latency,
     *     consumes more read capacity units</li>
     * </ul>
     *
     * <p><b>AWS SDK v2 Improvements:</b></p>
     * <ul>
     * <li>More efficient HTTP client with better connection pooling</li>
     * <li>Reduced memory allocation during request/response processing</li>
     * <li>Enhanced retry logic with exponential backoff</li>
     * <li>Better error handling with specific exception types</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> key = asKey("accountId", "ACC-12345");
     *
     * // Eventually consistent read (default)
     * Map<String, Object> item1 = executor.getItem("Accounts", key, false);
     *
     * // Strongly consistent read for critical data
     * Map<String, Object> item2 = executor.getItem("Accounts", key, true);
     *
     * if (item2 != null) {
     *     // numeric (N) attributes are materialized as their raw number String
     *     BigDecimal balance = new BigDecimal((String) item2.get("balance"));
     *     System.out.println("Current balance: $" + balance);
     * }
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table to retrieve from; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param key the primary key of the item to retrieve, must include all key attributes. Must not be null.
     * @param consistentRead true for strongly consistent reads, false/null for eventually consistent reads
     * @return the item as a Map of attribute names to values, or null if the item doesn't exist
     * @throws DynamoDbException if DynamoDB rejects the request (a null/empty {@code tableName} or a null {@code key} fails service-side
     *         validation)
     * @throws SdkException if the SDK cannot send the getItem request or DynamoDB rejects it because of credentials, table/key data, conditions,
     *         or service limits
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     * @see #getItem(String, Map)
     * @see #getItem(String, Map, Boolean, Class)
     */
    public Map<String, Object> getItem(final String tableName, final Map<String, AttributeValue> key, final Boolean consistentRead)
            throws DynamoDbException, SdkException, RuntimeException {
        return getItem(tableName, key, consistentRead, PROP_MAP_TYPE);
    }

    /**
     * Retrieves an item using a fully configured GetItemRequest for maximum control.
     *
     * <p>This method provides complete flexibility by accepting a fully configured GetItemRequest,
     * allowing you to specify all available DynamoDB parameters including projection expressions,
     * expression attribute names, consistent read settings, and return consumed capacity options.</p>
     *
     * <p><b>Advanced Features Available:</b></p>
     * <ul>
     * <li>Projection expressions to retrieve only specific attributes</li>
     * <li>Expression attribute names for reserved word handling</li>
     * <li>Consistent read configuration per request</li>
     * <li>Return consumed capacity for monitoring read capacity usage</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * GetItemRequest request = GetItemRequest.builder()
     *     .tableName("Users")
     *     .key(Map.of("userId", AttributeValue.builder().s("user123").build()))
     *     .projectionExpression("userId, email, #name, createdAt")
     *     .expressionAttributeNames(Map.of("#name", "name"))  // 'name' is reserved
     *     .consistentRead(true)
     *     .returnConsumedCapacity(ReturnConsumedCapacity.TOTAL)
     *     .build();
     *
     * Map<String, Object> item = executor.getItem(request);
     * }</pre>
     *
     * @param getItemRequest the complete request with all parameters. Must not be null.
     * @return the item as a Map of attribute names to values, or null if the item doesn't exist
     * @throws IllegalArgumentException if {@code getItemRequest} is null
     * @throws SdkException if the SDK cannot send the getItem request or DynamoDB rejects it because of credentials, table/key data, conditions,
     *         or service limits
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     */
    public Map<String, Object> getItem(final GetItemRequest getItemRequest) throws IllegalArgumentException, SdkException, RuntimeException {
        return getItem(getItemRequest, PROP_MAP_TYPE);
    }

    /**
     * Retrieves an item from the specified DynamoDB table using AWS SDK v2 and converts it to a specific class.
     *
     * <p>This method performs an eventually consistent read by default and returns the item
     * as an instance of the specified target class. The method leverages AWS SDK v2's enhanced
     * performance and improved resource management for better efficiency.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> key = asKey("id", "u1");
     * User user = executor.getItem("Users", key, User.class);  // mapped entity, or null if absent
     *
     * // Read straight into a Map
     * Map<String, Object> m = executor.getItem("Users", key, Clazz.ofMap(String.class, Object.class));
     *
     * // Missing item: the default value of the target type (null for a bean or Map, 0 for int, an empty Optional)
     * User none = executor.getItem("Users", asKey("id", "missing"), User.class); // null
     * int n = executor.getItem("Counters", asKey("id", "missing"), int.class);   // 0
     * Optional<?> o = executor.getItem("Counters", asKey("id", "missing"), Optional.class); // Optional.empty()
     * }</pre>
     *
     * @param <T> the type of the entity to convert to
     * @param tableName the name of the DynamoDB table to retrieve from; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param key the primary key of the item to retrieve, must include all key attributes. Must not be null.
     * @param targetClass the class of the entity to convert to. Must not be null.
     * @return an instance of the target class representing the item, or the default value of {@code targetClass} when the item doesn't
     *         exist: {@code null} for a bean, {@code Map}, collection, array or other reference type, the default such as {@code 0} or
     *         {@code false} for a primitive, and an empty value for an {@code Optional}-like wrapper (JDK {@code Optional} and
     *         {@code OptionalInt}/{@code OptionalLong}/{@code OptionalDouble}, Abacus {@code Optional} and {@code Nullable}) or a
     *         {@link Holder} holding {@code null}
     * @throws IllegalArgumentException if {@code targetClass} is null, or a returned item cannot be converted to {@code targetClass}
     * @throws DynamoDbException if DynamoDB rejects the request (a null/empty {@code tableName} or a null {@code key} fails service-side
     *         validation)
     * @throws SdkException if the SDK cannot send the getItem request or DynamoDB rejects it because of credentials, table/key data, conditions,
     *         or service limits
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     */
    public <T> T getItem(final String tableName, final Map<String, AttributeValue> key, final Class<T> targetClass)
            throws IllegalArgumentException, DynamoDbException, SdkException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        final GetItemRequest getItemRequest = GetItemRequest.builder().tableName(tableName).key(key).build();

        return getItem(getItemRequest, targetClass);
    }

    /**
     * Retrieves an item from the specified DynamoDB table using AWS SDK v2 and converts it to a specific class.
     *
     * <p>This method performs a GetItem operation with configurable read consistency and converts the result
     * to an instance of the specified target class. It leverages AWS SDK v2's enhanced performance and
     * resource management for efficient operations.</p>
     *
     * <p><b>Read Consistency:</b></p>
     * <ul>
     * <li><b>Eventually Consistent (false/null):</b> Default behavior, better performance, lower cost,
     *     may not reflect most recent writes immediately.</li>
     * <li><b>Strongly Consistent (true):</b> Guaranteed most recent data, higher latency,
     *     consumes more read capacity units.</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> key = asKey("userId", "user123");
     * User user = executor.getItem("Users", key, true, User.class);
     * }</pre>
     *
     * @param <T> the type of the entity to convert to
     * @param tableName the name of the DynamoDB table to retrieve from; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param key the primary key of the item to retrieve, must include all key attributes. Must not be null.
     * @param consistentRead true for strongly consistent reads, false/null for eventually consistent reads
     * @param targetClass the class of the entity to convert to. Must not be null.
     * @return an instance of the target class representing the item, or the default value of {@code targetClass} when the item doesn't
     *         exist: {@code null} for a bean, {@code Map}, collection, array or other reference type, the default such as {@code 0} or
     *         {@code false} for a primitive, and an empty value for an {@code Optional}-like wrapper (JDK {@code Optional} and
     *         {@code OptionalInt}/{@code OptionalLong}/{@code OptionalDouble}, Abacus {@code Optional} and {@code Nullable}) or a
     *         {@link Holder} holding {@code null}
     * @throws IllegalArgumentException if {@code targetClass} is null, or a returned item cannot be converted to {@code targetClass}
     * @throws DynamoDbException if DynamoDB rejects the request (a null/empty {@code tableName} or a null {@code key} fails service-side
     *         validation)
     * @throws SdkException if the SDK cannot send the getItem request or DynamoDB rejects it because of credentials, table/key data, conditions,
     *         or service limits
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     */
    public <T> T getItem(final String tableName, final Map<String, AttributeValue> key, final Boolean consistentRead, final Class<T> targetClass)
            throws IllegalArgumentException, DynamoDbException, SdkException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        final GetItemRequest getItemRequest = GetItemRequest.builder().tableName(tableName).key(key).consistentRead(consistentRead).build();

        return getItem(getItemRequest, targetClass);
    }

    /**
     * Retrieves an item using a GetItemRequest and converts it to the specified type.
     *
     * <p>This method combines the flexibility of a complete request with automatic type conversion.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * GetItemRequest request = GetItemRequest.builder()
     *     .tableName("Users")
     *     .key(asKey("userId", "user123"))
     *     .build();
     * User user = executor.getItem(request, User.class);
     * }</pre>
     *
     * @param <T> the type of the entity to convert to
     * @param getItemRequest the complete request with all parameters. Must not be null.
     * @param targetClass the class to convert the result to. Must not be null.
     * @return an instance of {@code targetClass} containing the item data, or the default value of {@code targetClass} when the item
     *         doesn't exist: {@code null} for a bean, {@code Map}, collection, array or other reference type, the default such as
     *         {@code 0} or {@code false} for a primitive, and an empty value for an {@code Optional}-like wrapper (JDK {@code Optional}
     *         and {@code OptionalInt}/{@code OptionalLong}/{@code OptionalDouble}, Abacus {@code Optional} and {@code Nullable}) or a
     *         {@link Holder} holding {@code null}
     * @throws IllegalArgumentException if {@code getItemRequest} or {@code targetClass} is null, or the returned item cannot be converted to
     *         {@code targetClass}
     * @throws SdkException if the SDK cannot send the getItem request or DynamoDB rejects it because of credentials, table/key data, conditions,
     *         or service limits
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     */
    public <T> T getItem(final GetItemRequest getItemRequest, final Class<T> targetClass) throws IllegalArgumentException, SdkException, RuntimeException {
        N.checkArgNotNull(getItemRequest, cs.getItemRequest);
        N.checkArgNotNull(targetClass, cs.targetClass);

        return readRow(dynamoDBClient.getItem(getItemRequest), targetClass);
    }

    /**
     * Performs a batch get operation to retrieve multiple items from multiple tables using AWS SDK v2.
     *
     * <p>This method can retrieve up to 100 items in a single call with a maximum total size of 16 MB.
     * AWS SDK v2 provides enhanced performance for batch operations with better connection management
     * and more efficient request processing.</p>
     *
     * <p><b>Batch Operation Benefits:</b></p>
     * <ul>
     * <li>Retrieves up to 100 items across multiple tables in one request</li>
     * <li>More efficient than individual GetItem calls</li>
     * <li>Support for different consistency settings per table</li>
     * <li>Projection expressions for retrieving specific attributes only</li>
     * </ul>
     *
     * <p><b>Unprocessed Keys:</b> If DynamoDB throttles the request or returns partial results,
     * the keys that could not be processed are returned by the SDK in the
     * {@link BatchGetItemResponse#unprocessedKeys()} field. This wrapper does <i>not</i> auto-retry
     * unprocessed keys, and every overload returns only the converted responses map. Call
     * {@link #dynamoDBClient()} directly when the response metadata must be inspected and the
     * unprocessed keys re-submitted (normally with exponential backoff).</p>
     *
     * <p><b>AWS SDK v2 Enhancements:</b></p>
     * <ul>
     * <li>Better memory management for large batch requests</li>
     * <li>Improved connection pooling and reuse</li>
     * <li>Enhanced error handling for partial failures</li>
     * <li>More efficient JSON serialization/deserialization</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Batch get from multiple tables
     * KeysAndAttributes userKeys = KeysAndAttributes.builder()
     *     .keys(Arrays.asList(
     *         asKey("userId", "user1"),
     *         asKey("userId", "user2")
     *     ))
     *     .projectionExpression("userId, #name, email")
     *     .expressionAttributeNames(Map.of("#name", "name"))
     *     .consistentRead(false)
     *     .build();
     *
     * KeysAndAttributes orderKeys = KeysAndAttributes.builder()
     *     .keys(Arrays.asList(
     *         asKey("orderId", "order1"),
     *         asKey("orderId", "order2")
     *     ))
     *     .build();
     *
     * Map<String, KeysAndAttributes> requestItems = Map.of(
     *     "Users", userKeys,
     *     "Orders", orderKeys
     * );
     *
     * Map<String, List<Map<String, Object>>> results =
     *     executor.batchGetItem(requestItems);
     *
     * List<Map<String, Object>> users = results.get("Users");
     * List<Map<String, Object>> orders = results.get("Orders");
     *
     * System.out.println("Retrieved " + users.size() + " users");
     * System.out.println("Retrieved " + orders.size() + " orders");
     * }</pre>
     *
     * @param requestItems a map where keys are table names and values are KeysAndAttributes
     *                    objects specifying the items to retrieve from each table. Must not be null.
     * @return a map of table names to lists of retrieved items, where each item is represented
     *         as a Map of attribute names to values
     * @throws DynamoDbException if DynamoDB rejects the request (a null {@code requestItems} or a batch exceeding DynamoDB's limits fails with a
     *         service {@code ValidationException})
     * @throws SdkException if the SDK cannot send the batchGetItem request or DynamoDB rejects it because of credentials, table/key data,
     *         conditions, or service limits
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     * @see KeysAndAttributes
     * @see #batchGetItem(Map, String)
     */
    public Map<String, List<Map<String, Object>>> batchGetItem(final Map<String, KeysAndAttributes> requestItems)
            throws DynamoDbException, SdkException, RuntimeException {
        return batchGetItem(requestItems, PROP_MAP_TYPE);
    }

    /**
     * Performs a batch get operation to retrieve multiple items from multiple tables using AWS SDK v2.
     *
     * <p>This method can retrieve up to 100 items in a single call with a maximum total size of 16 MB.
     * {@code returnConsumedCapacity} is forwarded to the service, but this overload still returns only
     * the per-table item lists; the consumed-capacity details of the response are not exposed. To
     * inspect capacity, call {@code dynamoDBClient().batchGetItem(...)} directly.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, KeysAndAttributes> requestItems = Map.of(
     *     "Users", KeysAndAttributes.builder()
     *         .keys(List.of(asKey("userId", "user1"), asKey("userId", "user2")))
     *         .build()
     * );
     * Map<String, List<Map<String, Object>>> results =
     *     executor.batchGetItem(requestItems, "TOTAL");
     * // results contains only retrieved items; capacity is not available on this return value
     * }</pre>
     *
     * @param requestItems a map where keys are table names and values are KeysAndAttributes
     *                    objects specifying the items to retrieve from each table. Must not be null.
     * @param returnConsumedCapacity "INDEXES", "TOTAL", or "NONE", forwarded to the service (not returned here)
     * @return a map of table names to lists of retrieved items, where each item is represented
     *         as a Map of attribute names to values
     * @throws DynamoDbException if DynamoDB rejects the request (a null {@code requestItems} or a batch exceeding DynamoDB's limits fails with a
     *         service {@code ValidationException})
     * @throws SdkException if the SDK cannot send the batchGetItem request or DynamoDB rejects it because of credentials, table/key data,
     *         conditions, or service limits
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     */
    public Map<String, List<Map<String, Object>>> batchGetItem(final Map<String, KeysAndAttributes> requestItems, final String returnConsumedCapacity)
            throws DynamoDbException, SdkException, RuntimeException {
        return batchGetItem(requestItems, returnConsumedCapacity, PROP_MAP_TYPE);
    }

    /**
     * Performs a batch get operation to retrieve multiple items from multiple tables using AWS SDK v2.
     *
     * <p>This method can retrieve up to 100 items in a single call with a maximum total size of 16 MB.
     * All request options (including {@code returnConsumedCapacity}) are forwarded to the service, but
     * only the per-table item lists are returned; response metadata such as consumed capacity and
     * unprocessed keys is not exposed.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * BatchGetItemRequest batchGetItemRequest = BatchGetItemRequest.builder()
     *     .requestItems(requestItems)
     *     .returnConsumedCapacity("TOTAL")
     *     .build();
     *
     * Map<String, List<Map<String, Object>>> results =
     *     executor.batchGetItem(batchGetItemRequest);
     * }</pre>
     *
     * @param batchGetItemRequest the BatchGetItemRequest containing the request items and options. Must not be null.
     * @return a map of table names to lists of retrieved items, where each item is represented
     *         as a Map of attribute names to values
     * @throws IllegalArgumentException if {@code batchGetItemRequest} is null
     * @throws SdkException if the SDK cannot send the batchGetItem request or DynamoDB rejects it because of credentials, table/key data,
     *         conditions, or service limits
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     */
    public Map<String, List<Map<String, Object>>> batchGetItem(final BatchGetItemRequest batchGetItemRequest)
            throws IllegalArgumentException, SdkException, RuntimeException {
        return batchGetItem(batchGetItemRequest, PROP_MAP_TYPE);
    }

    /**
     * Performs a batch get operation to retrieve multiple items from multiple tables using AWS SDK v2.
     *
     * <p>This method retrieves items from multiple tables in a single batch request. It converts the
     * retrieved items into a map where the keys are table names and the values are lists of entities
     * of the specified target class.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, KeysAndAttributes> requestItems = Map.of(
     *     "Users", KeysAndAttributes.builder()
     *         .keys(List.of(asKey("userId", "user1"), asKey("userId", "user2")))
     *         .build()
     * );
     * Map<String, List<User>> results = executor.batchGetItem(requestItems, User.class);
     * List<User> users = results.get("Users");
     * }</pre>
     *
     * @param <T> the type of the entities to convert to
     * @param requestItems a map where keys are table names and values are KeysAndAttributes objects
     *                     specifying the items to retrieve from each table. Must not be null.
     * @param targetClass the class of the entities to convert to. Must not be null.
     * @return a map where each key is a table name and the value is a list of entities of the specified
     *         target class. Never null.
     * @throws IllegalArgumentException if {@code targetClass} is null, or a returned item cannot be converted to {@code targetClass}
     * @throws DynamoDbException if DynamoDB rejects the request (a null {@code requestItems} fails service-side validation)
     * @throws SdkException if the SDK cannot send the batchGetItem request or DynamoDB rejects it because of credentials, table/key data,
     *         conditions, or service limits
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     */
    public <T> Map<String, List<T>> batchGetItem(final Map<String, KeysAndAttributes> requestItems, final Class<T> targetClass)
            throws IllegalArgumentException, DynamoDbException, SdkException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        final BatchGetItemRequest batchGetItemRequest = BatchGetItemRequest.builder().requestItems(requestItems).build();

        return batchGetItem(batchGetItemRequest, targetClass);
    }

    /**
     * Performs a batch get operation to retrieve multiple items from multiple tables using AWS SDK v2.
     *
     * <p>This method retrieves items from multiple tables in a single batch request, forwarding
     * {@code returnConsumedCapacity} to the service, and converts the retrieved items into a map where
     * the keys are table names and the values are lists of entities of the specified target class. The
     * return value is only the converted per-table item lists; consumed-capacity details are not exposed.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, KeysAndAttributes> requestItems = Map.of(
     *     "Users", KeysAndAttributes.builder()
     *         .keys(List.of(asKey("userId", "user1"), asKey("userId", "user2")))
     *         .build()
     * );
     * Map<String, List<User>> results = executor.batchGetItem(requestItems, "TOTAL", User.class);
     * List<User> users = results.get("Users");
     * }</pre>
     *
     * @param <T> the type of the entities to convert to
     * @param requestItems a map where keys are table names and values are KeysAndAttributes objects
     *                     specifying the items to retrieve from each table. Must not be null.
     * @param returnConsumedCapacity "INDEXES", "TOTAL", or "NONE", forwarded to the service (not returned here)
     * @param targetClass the class of the entities to convert to. Must not be null.
     * @return a map where each key is a table name and the value is a list of entities of the specified
     *         target class. Never null.
     * @throws IllegalArgumentException if {@code targetClass} is null, or a returned item cannot be converted to {@code targetClass}
     * @throws DynamoDbException if DynamoDB rejects the request (a null {@code requestItems} fails service-side validation)
     * @throws SdkException if the SDK cannot send the batchGetItem request or DynamoDB rejects it because of credentials, table/key data,
     *         conditions, or service limits
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     */
    public <T> Map<String, List<T>> batchGetItem(final Map<String, KeysAndAttributes> requestItems, final String returnConsumedCapacity,
            final Class<T> targetClass) throws IllegalArgumentException, DynamoDbException, SdkException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        final BatchGetItemRequest batchGetItemRequest = BatchGetItemRequest.builder()
                .requestItems(requestItems)
                .returnConsumedCapacity(returnConsumedCapacity)
                .build();

        return batchGetItem(batchGetItemRequest, targetClass);
    }

    /**
     * Executes a batch get item request and converts the results to entities of the specified type.
     *
     * <p>This method performs a batch get operation using the provided BatchGetItemRequest and converts
     * the retrieved items into a map where the keys are table names and the values are lists of entities
     * of the specified target class.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * BatchGetItemRequest request = BatchGetItemRequest.builder()
     *     .requestItems(Map.of(
     *         "Users", KeysAndAttributes.builder()
     *             .keys(List.of(asKey("userId", "user1"), asKey("userId", "user2")))
     *             .build()
     *     ))
     *     .build();
     * Map<String, List<User>> results = executor.batchGetItem(request, User.class);
     * List<User> users = results.get("Users");
     * }</pre>
     *
     * @param <T> the type of the entities to convert to
     * @param batchGetItemRequest the BatchGetItemRequest containing the request items and options. Must not be null.
     * @param targetClass the class of the entities to convert to. Must not be null.
     * @return a map where each key is a table name and the value is a list of entities of the specified
     *         target class. Never null.
     * @throws IllegalArgumentException if {@code batchGetItemRequest} or {@code targetClass} is null, or a returned item cannot be converted to
     *         {@code targetClass}
     * @throws SdkException if the SDK cannot send the batchGetItem request or DynamoDB rejects it because of credentials, table/key data,
     *         conditions, or service limits
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     */
    public <T> Map<String, List<T>> batchGetItem(final BatchGetItemRequest batchGetItemRequest, final Class<T> targetClass)
            throws IllegalArgumentException, SdkException, RuntimeException {
        N.checkArgNotNull(batchGetItemRequest, cs.batchGetItemRequest);
        N.checkArgNotNull(targetClass, cs.targetClass);

        return toEntities(dynamoDBClient.batchGetItem(batchGetItemRequest), targetClass);
    }

    /**
     * Inserts or replaces an item in the specified DynamoDB table using AWS SDK v2.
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
     * Map<String, AttributeValue> item = Map.of(
     *     "userId", AttributeValue.builder().s("user123").build(),
     *     "name", AttributeValue.builder().s("John Doe").build(),
     *     "email", AttributeValue.builder().s("john@example.com").build(),
     *     "createdAt", AttributeValue.builder().n(String.valueOf(System.currentTimeMillis())).build()
     * );
     *
     * PutItemResponse result = executor.putItem("Users", item);
     * // result.consumedCapacity() is null: this overload does not request consumed capacity
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param item the item to put, as a map of attribute names to AttributeValues. Must not be null.
     * @return a {@link PutItemResponse} containing operation metadata (consumed capacity is not requested by this overload;
     *         use {@link #putItem(PutItemRequest)} with {@code returnConsumedCapacity} to obtain it)
     * @throws DynamoDbException if DynamoDB rejects the request (a null/empty {@code tableName} or a null {@code item} fails service-side
     *         validation)
     * @throws SdkException if the SDK cannot send the putItem request or DynamoDB rejects it because of credentials, table/key data, conditions,
     *         or service limits
     * @see #putItem(String, Map, String)
     * @see #updateItem(String, Map, Map)
     */
    public PutItemResponse putItem(final String tableName, final Map<String, AttributeValue> item) throws DynamoDbException, SdkException {
        if (logger.isDebugEnabled()) {
            logger.debug("putItem on table: {}", tableName);
        }

        final PutItemRequest putItemRequest = PutItemRequest.builder().tableName(tableName).item(item).build();

        return putItem(putItemRequest);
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
     * Map<String, AttributeValue> item = Map.of(
     *     "userId", AttributeValue.builder().s("user123").build(),
     *     "name", AttributeValue.builder().s("Jane Doe").build(),
     *     "updatedAt", AttributeValue.builder().n(String.valueOf(Instant.now().toEpochMilli())).build()
     * );
     *
     * PutItemResponse result = executor.putItem("Users", item, "ALL_OLD");
     * Map<String, AttributeValue> oldItem = result.attributes();
     * if (!oldItem.isEmpty()) {
     *     System.out.println("Replaced item: " + oldItem);
     * }
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param item the item to put, as a map of attribute names to AttributeValues. Must not be null.
     * @param returnValues specifies what to return: "NONE" or "ALL_OLD"
     * @return a {@link PutItemResponse} containing operation metadata and optionally the replaced item
     * @throws DynamoDbException if DynamoDB rejects the request (a null/empty {@code tableName} or a null {@code item} fails service-side
     *         validation)
     * @throws SdkException if the SDK cannot send the putItem request or DynamoDB rejects it because of credentials, table/key data, conditions,
     *         or service limits
     * @see software.amazon.awssdk.services.dynamodb.model.ReturnValue
     */
    public PutItemResponse putItem(final String tableName, final Map<String, AttributeValue> item, final String returnValues)
            throws DynamoDbException, SdkException {
        final PutItemRequest putItemRequest = PutItemRequest.builder().tableName(tableName).item(item).returnValues(returnValues).build();

        return putItem(putItemRequest);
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
     * PutItemRequest request = PutItemRequest.builder()
     *     .tableName("Users")
     *     .item(Map.of(
     *         "userId", AttributeValue.builder().s("user123").build(),
     *         "name", AttributeValue.builder().s("John").build()
     *     ))
     *     .conditionExpression("attribute_not_exists(userId)") // Only if new
     *     .returnConsumedCapacity(ReturnConsumedCapacity.TOTAL)
     *     .build();
     *
     * try {
     *     PutItemResponse result = executor.putItem(request);
     *     System.out.println("Item created successfully");
     * } catch (ConditionalCheckFailedException e) {
     *     System.out.println("Item already exists");
     * }
     * }</pre>
     *
     * @param putItemRequest the complete request with all parameters. Must not be null.
     * @return a {@link PutItemResponse} containing operation metadata and optional return values
     * @throws IllegalArgumentException if {@code putItemRequest} is null
     * @throws SdkException if the SDK cannot send the putItem request or DynamoDB rejects it because of credentials, table/key data, conditions,
     *         or service limits
     */
    public PutItemResponse putItem(final PutItemRequest putItemRequest) throws IllegalArgumentException, SdkException {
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
     * @return the response from the PutItem operation, containing metadata about the operation
     * @throws IllegalArgumentException if {@code entity} is {@code null}, is not an Entity, Map, or Object[], is an Object[] with an odd length or a
     *         non-String or empty name (or a {@code Map} entity has a {@code null} or empty key), or if a value being converted is {@code Float.NaN},
     *         {@code Double.NaN}, or a floating-point infinity
     * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
     * @throws SdkException if the SDK cannot send the putItem request or DynamoDB rejects it because of credentials, table/key data, conditions,
     *         or service limits
     */
    // There isn't much benefit to adding a method for "Object entity",
    // and it may cause errors because "Object" is ambiguous with any type.
    PutItemResponse putItem(final String tableName, final Object entity) throws IllegalArgumentException, RuntimeException, SdkException {
        PutItemRequest putItemRequest = PutItemRequest.builder().tableName(tableName).item(toItem(entity)).build();

        return putItem(putItemRequest);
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
     * @return the response from the PutItem operation, containing metadata and optionally the old item
     * @throws IllegalArgumentException if {@code entity} is {@code null}, is not an Entity, Map, or Object[], is an Object[] with an odd length or a
     *         non-String or empty name (or a {@code Map} entity has a {@code null} or empty key), or if a value being converted is {@code Float.NaN},
     *         {@code Double.NaN}, or a floating-point infinity
     * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
     * @throws SdkException if the SDK cannot send the putItem request or DynamoDB rejects it because of credentials, table/key data, conditions,
     *         or service limits
     */
    PutItemResponse putItem(final String tableName, final Object entity, final String returnValues)
            throws IllegalArgumentException, RuntimeException, SdkException {
        PutItemRequest putItemRequest = PutItemRequest.builder().tableName(tableName).item(toItem(entity)).returnValues(returnValues).build();

        return putItem(putItemRequest);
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
     *     WriteRequest.builder()
     *         .putRequest(PutRequest.builder()
     *             .item(asItem("userId", "user1", "name", "Alice"))
     *             .build())
     *         .build(),
     *     WriteRequest.builder()
     *         .putRequest(PutRequest.builder()
     *             .item(asItem("userId", "user2", "name", "Bob"))
     *             .build())
     *         .build(),
     *     WriteRequest.builder()
     *         .deleteRequest(DeleteRequest.builder()
     *             .key(asKey("userId", "user3"))
     *             .build())
     *         .build()
     * );
     *
     * Map<String, List<WriteRequest>> requestItems = Map.of("Users", userWrites);
     *
     * BatchWriteItemResponse result = executor.batchWriteItem(requestItems);
     * if (!result.unprocessedItems().isEmpty()) {
     *     // Retry unprocessed items
     *     executor.batchWriteItem(result.unprocessedItems());
     * }
     * }</pre>
     *
     * @param requestItems map of table names to lists of write requests (puts/deletes). Must not be null.
     * @return a {@link BatchWriteItemResponse} containing any unprocessed items (consumed capacity is not requested by this overload)
     * @throws DynamoDbException if DynamoDB rejects the request (a null {@code requestItems} or a batch exceeding DynamoDB's limits fails with a
     *         service {@code ValidationException})
     * @throws SdkException if the SDK cannot send the batchWriteItem request or DynamoDB rejects it because of credentials, table/key data,
     *         conditions, or service limits
     * @see #batchWriteItem(BatchWriteItemRequest)
     */
    public BatchWriteItemResponse batchWriteItem(final Map<String, List<WriteRequest>> requestItems) throws DynamoDbException, SdkException {
        final BatchWriteItemRequest batchWriteItemRequest = BatchWriteItemRequest.builder().requestItems(requestItems).build();

        return dynamoDBClient.batchWriteItem(batchWriteItemRequest);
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
     * BatchWriteItemRequest request = BatchWriteItemRequest.builder()
     *     .requestItems(requestItems)
     *     .returnConsumedCapacity(ReturnConsumedCapacity.TOTAL)
     *     .returnItemCollectionMetrics(ReturnItemCollectionMetrics.SIZE)
     *     .build();
     *
     * BatchWriteItemResponse result = executor.batchWriteItem(request);
     * System.out.println("Total consumed capacity: " + result.consumedCapacity());
     * }</pre>
     *
     * @param batchWriteItemRequest the complete batch write request. Must not be null.
     * @return a {@link BatchWriteItemResponse} with unprocessed items and optional metrics
     * @throws IllegalArgumentException if {@code batchWriteItemRequest} is null
     * @throws SdkException if the SDK cannot send the batchWriteItem request or DynamoDB rejects it because of credentials, table/key data,
     *         conditions, or service limits
     */
    public BatchWriteItemResponse batchWriteItem(final BatchWriteItemRequest batchWriteItemRequest) throws IllegalArgumentException, SdkException {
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
     * updates.put("loginCount", AttributeValueUpdate.builder()
     *     .action(AttributeAction.ADD)
     *     .value(toAttributeValue(1))
     *     .build());
     * updates.put("tempToken", AttributeValueUpdate.builder()
     *     .action(AttributeAction.DELETE)
     *     .build());
     *
     * UpdateItemResponse result = executor.updateItem("Users", key, updates);
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param key the primary key identifying the item to update. Must not be null.
     * @param attributeUpdates map of attribute names to update actions. A {@code null} or empty map is not rejected: the request
     *        then updates nothing, and DynamoDB creates an item holding only the key attributes when none exists
     * @return an {@link UpdateItemResponse} containing operation metadata
     * @throws DynamoDbException if DynamoDB rejects the request (a null/empty {@code tableName} or a null {@code key} fails service-side
     *         validation)
     * @throws SdkException if the SDK cannot send the updateItem request or DynamoDB rejects it because of credentials, table/key data,
     *         conditions, or service limits
     * @see #updateItem(String, Map, Map, String)
     */
    public UpdateItemResponse updateItem(final String tableName, final Map<String, AttributeValue> key,
            final Map<String, AttributeValueUpdate> attributeUpdates) throws DynamoDbException, SdkException {
        if (logger.isDebugEnabled()) {
            logger.debug("updateItem on table: {}", tableName);
        }

        final UpdateItemRequest updateItemRequest = UpdateItemRequest.builder().tableName(tableName).key(key).attributeUpdates(attributeUpdates).build();

        return updateItem(updateItemRequest);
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
     * UpdateItemResponse result = executor.updateItem("Users", key, updates, "ALL_NEW");
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param key the primary key identifying the item to update. Must not be null.
     * @param attributeUpdates map of attribute names to update actions. A {@code null} or empty map is not rejected: the request
     *        then updates nothing, and DynamoDB creates an item holding only the key attributes when none exists
     * @param returnValues specifies what to return: "NONE", "ALL_OLD", "UPDATED_OLD", "ALL_NEW", or "UPDATED_NEW"
     * @return an {@link UpdateItemResponse} containing operation metadata and optional values
     * @throws DynamoDbException if DynamoDB rejects the request (a null/empty {@code tableName} or a null {@code key} fails service-side
     *         validation)
     * @throws SdkException if the SDK cannot send the updateItem request or DynamoDB rejects it because of credentials, table/key data,
     *         conditions, or service limits
     * @see software.amazon.awssdk.services.dynamodb.model.ReturnValue
     */
    public UpdateItemResponse updateItem(final String tableName, final Map<String, AttributeValue> key,
            final Map<String, AttributeValueUpdate> attributeUpdates, final String returnValues) throws DynamoDbException, SdkException {
        final UpdateItemRequest updateItemRequest = UpdateItemRequest.builder()
                .tableName(tableName)
                .key(key)
                .attributeUpdates(attributeUpdates)
                .returnValues(returnValues)
                .build();

        return updateItem(updateItemRequest);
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
     * UpdateItemRequest request = UpdateItemRequest.builder()
     *     .tableName("Users")
     *     .key(asKey("userId", "user123"))
     *     .updateExpression("SET #n = :name, #c = #c + :inc")
     *     .expressionAttributeNames(Map.of(
     *         "#n", "name",
     *         "#c", "counter"
     *     ))
     *     .expressionAttributeValues(Map.of(
     *         ":name", toAttributeValue("New Name"),
     *         ":inc", toAttributeValue(1),
     *         ":old", toAttributeValue("Old Name")
     *     ))
     *     .conditionExpression("#n = :old")
     *     .returnValues(ReturnValue.ALL_NEW)
     *     .build();
     *
     * UpdateItemResponse result = executor.updateItem(request);
     * }</pre>
     *
     * @param updateItemRequest the complete update request. Must not be null.
     * @return an {@link UpdateItemResponse} containing operation results
     * @throws IllegalArgumentException if {@code updateItemRequest} is null
     * @throws SdkException if the SDK cannot send the updateItem request or DynamoDB rejects it because of credentials, table/key data,
     *         conditions, or service limits
     */
    public UpdateItemResponse updateItem(final UpdateItemRequest updateItemRequest) throws IllegalArgumentException, SdkException {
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
     * DeleteItemResponse result = executor.deleteItem("Users", key);
     * // result.consumedCapacity() is null: this overload does not request consumed capacity
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param key the primary key of the item to delete. Must not be null.
     * @return a {@link DeleteItemResponse} containing operation metadata
     * @throws DynamoDbException if DynamoDB rejects the request (a null/empty {@code tableName} or a null {@code key} fails service-side
     *         validation)
     * @throws SdkException if the SDK cannot send the deleteItem request or DynamoDB rejects it because of credentials, table/key data,
     *         conditions, or service limits
     * @see #deleteItem(String, Map, String)
     */
    public DeleteItemResponse deleteItem(final String tableName, final Map<String, AttributeValue> key) throws DynamoDbException, SdkException {
        if (logger.isDebugEnabled()) {
            logger.debug("deleteItem on table: {}", tableName);
        }

        DeleteItemRequest deleteItemRequest = DeleteItemRequest.builder().tableName(tableName).key(key).build();

        return deleteItem(deleteItemRequest);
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
     * DeleteItemResponse result = executor.deleteItem("Users", key, "ALL_OLD");
     * Map<String, AttributeValue> deletedItem = result.attributes();
     * if (!deletedItem.isEmpty()) {
     *     System.out.println("Deleted user: " + deletedItem.get("name"));
     *     // Could save to audit log or archive table
     * }
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param key the primary key of the item to delete. Must not be null.
     * @param returnValues "NONE" or "ALL_OLD" to get deleted item attributes
     * @return a {@link DeleteItemResponse} containing metadata and optionally the deleted item
     * @throws DynamoDbException if DynamoDB rejects the request (a null/empty {@code tableName} or a null {@code key} fails service-side
     *         validation)
     * @throws SdkException if the SDK cannot send the deleteItem request or DynamoDB rejects it because of credentials, table/key data,
     *         conditions, or service limits
     * @see software.amazon.awssdk.services.dynamodb.model.ReturnValue
     */
    public DeleteItemResponse deleteItem(final String tableName, final Map<String, AttributeValue> key, final String returnValues)
            throws DynamoDbException, SdkException {
        final DeleteItemRequest deleteItemRequest = DeleteItemRequest.builder().tableName(tableName).key(key).returnValues(returnValues).build();

        return deleteItem(deleteItemRequest);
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
     * DeleteItemRequest request = DeleteItemRequest.builder()
     *     .tableName("Users")
     *     .key(asKey("userId", "user123"))
     *     .conditionExpression("attribute_exists(userId) AND #s = :status")
     *     .expressionAttributeNames(Map.of("#s", "status"))
     *     .expressionAttributeValues(Map.of(":status", AttributeValue.builder().s("INACTIVE").build()))
     *     .returnValues("ALL_OLD")
     *     .build();
     *
     * try {
     *     DeleteItemResponse result = executor.deleteItem(request);
     *     System.out.println("Deleted inactive user: " + result.attributes());
     * } catch (ConditionalCheckFailedException e) {
     *     System.out.println("User not found or still active");
     * }
     * }</pre>
     *
     * @param deleteItemRequest the complete delete request. Must not be null.
     * @return a {@link DeleteItemResponse} containing operation results
     * @throws IllegalArgumentException if {@code deleteItemRequest} is null
     * @throws SdkException if the SDK cannot send the deleteItem request or DynamoDB rejects it because of credentials, table/key data,
     *         conditions, or service limits
     */
    public DeleteItemResponse deleteItem(final DeleteItemRequest deleteItemRequest) throws IllegalArgumentException, SdkException {
        N.checkArgNotNull(deleteItemRequest, cs.deleteItemRequest);

        return dynamoDBClient.deleteItem(deleteItemRequest);
    }

    /**
     * Lists items from the specified DynamoDB table using a QueryRequest.
     *
     * <p>This method performs a query operation using AWS SDK v2 and returns the results as a list
     * of attribute maps. When the caller has not set {@code exclusiveStartKey} on the request, all
     * pages are fetched and concatenated; if the caller did set {@code exclusiveStartKey}, only the
     * single page returned by DynamoDB is materialized.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * QueryRequest queryRequest = QueryRequest.builder()
     *     .tableName("Users")
     *     .keyConditionExpression("userId = :v1")
     *     .expressionAttributeValues(Map.of(":v1", AttributeValue.builder().s("user123").build()))
     *     .build();
     * List<Map<String, Object>> results = executor.list(queryRequest);
     * }</pre>
     *
     * @param queryRequest the QueryRequest containing the table name and query parameters. Must not be null.
     * @return a list of maps representing the items retrieved by the query. Never null.
     * @throws IllegalArgumentException if queryRequest is null
     * @throws SdkException if the SDK cannot send the list request or DynamoDB rejects it because of credentials, table/key data, conditions, or
     *         service limits
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     */
    public List<Map<String, Object>> list(final QueryRequest queryRequest) throws IllegalArgumentException, SdkException, RuntimeException {
        return list(queryRequest, PROP_MAP_TYPE);
    }

    /**
     * Lists items from the specified DynamoDB table using a QueryRequest and converts the results to entities of the specified type.
     *
     * <p>This method performs a query operation using AWS SDK v2 and returns the results as a list of entities
     * of the specified target class. If the query result is paginated and no exclusive start key was set on the
     * request, this method automatically fetches and aggregates all remaining pages. When the caller has
     * already set {@code exclusiveStartKey}, only the single returned page is materialized. Note that a
     * {@code limit} set on the request acts as a page size only — auto-pagination still fetches ALL
     * matching rows.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * QueryRequest queryRequest = QueryRequest.builder()
     *     .tableName("Users")
     *     .keyConditionExpression("userId = :v1")
     *     .expressionAttributeValues(Map.of(":v1", AttributeValue.builder().s("user123").build()))
     *     .build();
     * List<User> results = executor.list(queryRequest, User.class);
     * }</pre>
     *
     * @param <T> the type of the entities to convert to
     * @param queryRequest the QueryRequest containing the table name and query parameters. Must not be null.
     * @param targetClass the class of the entities to convert to. Must not be null.
     * @return a list of entities aggregated across all pages (when pagination is auto-driven),
     *         never {@code null}; empty when the query matches nothing (or the client returns no response at all). A null
     *         response ends the result there: for the first page the list is empty, for a later page the list holds the rows
     *         of the pages before it and no further page is requested
     * @throws IllegalArgumentException if {@code queryRequest} or {@code targetClass} is null, or a returned item cannot be converted to
     *         {@code targetClass}
     * @throws SdkException if the SDK cannot send the list request or DynamoDB rejects it because of credentials, table/key data, conditions, or
     *         service limits
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     */
    public <T> List<T> list(final QueryRequest queryRequest, final Class<T> targetClass) throws IllegalArgumentException, SdkException, RuntimeException {
        N.checkArgNotNull(queryRequest, cs.queryRequest);
        N.checkArgNotNull(targetClass, cs.targetClass);

        final Function<Map<String, AttributeValue>, T> rowMapper = createRowMapper(targetClass);
        final QueryResponse queryResult = dynamoDBClient.query(queryRequest);

        // A null response only comes from an un-stubbed client; keep the empty-result behaviour of the former toList path
        // (no rows, and no further page is requested).
        if (queryResult == null) {
            return new ArrayList<>(0);
        }

        final List<T> res = new ArrayList<>(N.size(queryResult.items()));
        addRows(queryResult, rowMapper, res);

        if (N.notEmpty(queryResult.lastEvaluatedKey()) && N.isEmpty(queryRequest.exclusiveStartKey())) {
            QueryResponse newQueryResult = queryResult;

            do {
                final Map<String, AttributeValue> lastEvaluatedKey = newQueryResult.lastEvaluatedKey();
                final QueryRequest newQueryRequest = queryRequest.copy(builder -> builder.exclusiveStartKey(lastEvaluatedKey));
                newQueryResult = dynamoDBClient.query(newQueryRequest);

                // A null later page only comes from an un-stubbed client as well; like a null first page it ends the result
                // there (the rows gathered so far are kept, no rows are added, and no further page is requested).
                if (newQueryResult == null) {
                    break;
                }

                // Convert each page straight into the result, with one row mapper, instead of through a per-page list.
                addRows(newQueryResult, rowMapper, res);
            } while (N.notEmpty(newQueryResult.lastEvaluatedKey()));
        }

        return res;
    }

    /**
     * Converts the items of one query page with {@code rowMapper} and appends them to {@code output}; a page without an
     * {@code Items} member adds nothing. Shared with {@link AsyncDynamoDBExecutor}, whose page chain converts each page
     * the same way with one row mapper.
     *
     * @throws RuntimeException if {@code rowMapper} cannot convert an item
     */
    static <T> void addRows(final QueryResponse page, final Function<Map<String, AttributeValue>, T> rowMapper, final List<T> output) {
        if (page.hasItems()) {
            for (final Map<String, AttributeValue> item : page.items()) {
                output.add(rowMapper.apply(item));
            }
        }
    }

    /**
     * Queries items from the specified DynamoDB table using a QueryRequest and returns the results as a Dataset.
     *
     * <p>This method performs a query operation using AWS SDK v2 and returns the results as a Dataset.</p>
     *
     * <p><b>Automatic pagination:</b> When the caller has not set {@code exclusiveStartKey} on the
     * request, all pages are fetched and concatenated into the returned Dataset. If the caller did
     * set {@code exclusiveStartKey}, only the single page returned by DynamoDB is materialized.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * QueryRequest queryRequest = QueryRequest.builder()
     *     .tableName("Users")
     *     .keyConditionExpression("userId = :v1")
     *     .expressionAttributeValues(Map.of(":v1", AttributeValue.builder().s("user123").build()))
     *     .build();
     * Dataset results = executor.query(queryRequest);
     * }</pre>
     *
     * @param queryRequest the QueryRequest containing the table name and query parameters. Must not be null.
     * @return a Dataset containing the items retrieved by the query, never {@code null}; empty when
     *         the query matches nothing, and also when no returned item has any attribute (for example a projection of
     *         attributes the items lack), because a Dataset without columns has no rows
     * @throws IllegalArgumentException if queryRequest is null
     * @throws SdkException if the SDK cannot send the query request or DynamoDB rejects it because of credentials, table/key data, conditions,
     *         or service limits
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     */
    public Dataset query(final QueryRequest queryRequest) throws IllegalArgumentException, SdkException, RuntimeException {
        return query(queryRequest, PROP_MAP_TYPE);
    }

    /**
     * Queries items from the specified DynamoDB table using a QueryRequest and converts the results to a Dataset.
     *
     * <p>This method performs a query operation using AWS SDK v2 and returns the results as a Dataset
     * containing entities of the specified target class. If {@code targetClass} is a {@link Map} type,
     * the Dataset is built directly from the raw item attributes. If the query result is paginated and no
     * exclusive start key was set on the request, this method automatically fetches and aggregates all
     * remaining pages. Note that a {@code limit} set on the request acts as a page size only —
     * auto-pagination still fetches ALL matching rows.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * QueryRequest queryRequest = QueryRequest.builder()
     *     .tableName("Users")
     *     .keyConditionExpression("userId = :v1")
     *     .expressionAttributeValues(Map.of(":v1", AttributeValue.builder().s("user123").build()))
     *     .build();
     * Dataset results = executor.query(queryRequest, User.class);
     * }</pre>
     *
     * @param queryRequest the QueryRequest containing the table name and query parameters. Must not be null.
     * @param targetClass the row type to convert each item to; must not be null. Pass a {@link Map} subtype
     *                     (e.g. {@code Map.class}) to keep rows as raw attribute maps instead of mapped entities. Any other
     *                     type must be a bean class, whose properties become the columns: an array, collection or single-value
     *                     type is rejected before the query request is sent, because such rows have no column names (use
     *                     {@link #list(QueryRequest, Class)} for them).
     * @return a Dataset built from the query results. Never null. When the query matches nothing the Dataset is empty and has no
     *         columns, for a bean class too (its properties become the columns only of a non-empty result). For a {@link Map} type
     *         it is empty also when no returned item has any attribute, because a Dataset without columns has no rows.
     * @throws IllegalArgumentException if {@code queryRequest} or {@code targetClass} is null, {@code targetClass} is neither a
     *         {@link Map} type nor a bean class (checked before any request is sent, even if the query would match nothing), or a
     *         returned item cannot be converted to {@code targetClass}
     * @throws SdkException if the SDK cannot send the query request or DynamoDB rejects it because of credentials, table/key data, conditions,
     *         or service limits
     * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
     *         constructed or populated
     */
    public Dataset query(final QueryRequest queryRequest, final Class<?> targetClass) throws IllegalArgumentException, SdkException, RuntimeException {
        N.checkArgNotNull(queryRequest, cs.queryRequest);
        N.checkArgNotNull(targetClass, cs.targetClass);
        // Fail before the first request: N.newDataset would reject the row type only after every page was read.
        checkDatasetRowType(targetClass);

        if (Map.class.isAssignableFrom(targetClass)) {
            final QueryResponse queryResult = dynamoDBClient.query(queryRequest);

            // A null response (e.g. an un-stubbed client) ends the result: an empty Dataset, no further page is requested.
            if (queryResult == null) {
                return N.newEmptyDataset();
            }

            List<Map<String, AttributeValue>> items = queryResult.items();

            if (N.notEmpty(queryResult.lastEvaluatedKey()) && N.isEmpty(queryRequest.exclusiveStartKey())) {
                // QueryResponse.items() returns an immutable list, so copy it before aggregating subsequent pages.
                items = new ArrayList<>(items);
                QueryResponse newQueryResult = queryResult;

                do {
                    final Map<String, AttributeValue> lastEvaluatedKey = newQueryResult.lastEvaluatedKey();
                    final QueryRequest newQueryRequest = queryRequest.copy(builder -> builder.exclusiveStartKey(lastEvaluatedKey));
                    newQueryResult = dynamoDBClient.query(newQueryRequest);

                    // A null later page (e.g. an un-stubbed client) ends the result; the items gathered so far are kept.
                    if (newQueryResult == null) {
                        break;
                    }

                    if (newQueryResult.hasItems()) {
                        items.addAll(newQueryResult.items());
                    }
                } while (N.notEmpty(newQueryResult.lastEvaluatedKey()));
            }

            return extractData(items, 0, N.size(items));
        } else {
            return N.newDataset(list(queryRequest, targetClass));
        }
    }

    /**
     * Streams items from the specified DynamoDB table using a QueryRequest.
     *
     * <p>This method performs a query operation using AWS SDK v2 and returns the results as a stream of maps.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * QueryRequest queryRequest = QueryRequest.builder()
     *     .tableName("Users")
     *     .keyConditionExpression("userId = :v1")
     *     .expressionAttributeValues(Map.of(":v1", AttributeValue.builder().s("user123").build()))
     *     .build();
     * Stream<Map<String, Object>> results = executor.stream(queryRequest);
     * results.forEach(System.out::println);
     * }</pre>
     *
     * @param queryRequest the QueryRequest containing the table name and query parameters. Must not be null.
     * @return a stream of maps representing the items retrieved by the query. Never null; fetching or converting items can fail during
     *         stream traversal
     * @throws IllegalArgumentException if queryRequest is null
     */
    public Stream<Map<String, Object>> stream(final QueryRequest queryRequest) throws IllegalArgumentException {
        return stream(queryRequest, PROP_MAP_TYPE);
    }

    /**
     * Streams items from the specified DynamoDB table using a QueryRequest and converts the results to entities of the specified type.
     *
     * <p>This method performs a query operation using AWS SDK v2 and returns the results as a lazy
     * stream of entities of the specified target class. The stream transparently follows
     * {@code lastEvaluatedKey}, issuing additional Query calls on demand until DynamoDB stops
     * returning a continuation key, so it is suitable for arbitrarily large result sets. Unlike
     * {@link #list(QueryRequest, Class)} and {@link #query(QueryRequest, Class)}, which return a single page when the request
     * sets {@code exclusiveStartKey}, the stream only starts from that key and still continues to the last page; a
     * {@code limit} on the request is the page size, not a cap on the streamed rows (use {@code Stream.limit} for that).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * QueryRequest queryRequest = QueryRequest.builder()
     *     .tableName("Users")
     *     .keyConditionExpression("userId = :v1")
     *     .expressionAttributeValues(Map.of(":v1", AttributeValue.builder().s("user123").build()))
     *     .build();
     * Stream<User> results = executor.stream(queryRequest, User.class);
     * results.forEach(System.out::println);
     * }</pre>
     *
     * @param <T> the type of the entities to convert to
     * @param queryRequest the QueryRequest containing the table name and query parameters. Must not be null.
     * @param targetClass the class of the entities to convert to. Must not be null.
     * @return a lazy stream of entities that auto-paginates via {@code lastEvaluatedKey}. Never null; fetching or converting items can fail
     *         during stream traversal
     * @throws IllegalArgumentException if queryRequest or targetClass is null
     */
    public <T> Stream<T> stream(final QueryRequest queryRequest, final Class<T> targetClass) throws IllegalArgumentException {
        N.checkArgNotNull(queryRequest, cs.queryRequest);
        N.checkArgNotNull(targetClass, cs.targetClass);

        final Iterator<List<Map<String, AttributeValue>>> iterator = new ObjIterator<>() {
            private QueryRequest newQueryRequest = queryRequest;
            private boolean firstPage = true;
            private Map<String, AttributeValue> lastEvaluatedKey = null;
            private List<Map<String, AttributeValue>> items = null;

            /**
             * Fetches pages as needed to determine whether another nonempty page exists.
             *
             * @throws SdkException if DynamoDB rejects a page request or the client cannot send the request or read its response
             */
            @Override
            public boolean hasNext() throws SdkException {
                if (items == null || items.isEmpty()) {
                    while (firstPage || N.notEmpty(lastEvaluatedKey)) {
                        if (!firstPage) {
                            final Map<String, AttributeValue> startKey = lastEvaluatedKey;
                            newQueryRequest = newQueryRequest.copy(builder -> builder.exclusiveStartKey(startKey));
                        }

                        // Keep each QueryResponse local so response metadata and consumed page references are not retained across pages.
                        final QueryResponse queryResult = dynamoDBClient.query(newQueryRequest);
                        // Cleared only after the call returns, so a failed first request is re-sent if the caller retries hasNext().
                        firstPage = false;

                        // A null response (e.g. an un-stubbed client) ends the stream instead of throwing NullPointerException.
                        if (queryResult == null) {
                            lastEvaluatedKey = null;
                            items = null;
                            break;
                        }

                        lastEvaluatedKey = queryResult.lastEvaluatedKey();

                        if (queryResult.hasItems() && !queryResult.items().isEmpty()) {
                            items = queryResult.items();
                            break;
                        } else {
                            items = null;
                        }
                    }
                }

                return N.notEmpty(items);
            }

            /**
             * Returns the next nonempty page, fetching it if necessary.
             *
             * @throws SdkException if DynamoDB rejects a page request or the client cannot send the request or read its response
             * @throws NoSuchElementException if all result pages have been exhausted
             */
            @Override
            public List<Map<String, AttributeValue>> next() throws SdkException, NoSuchElementException {
                if (!hasNext()) {
                    throw new NoSuchElementException(InternalUtil.ERROR_MSG_FOR_NO_SUCH_EX);
                }

                final List<Map<String, AttributeValue>> ret = items;
                items = null;
                return ret;
            }
        };

        return Stream.of(iterator).flatmap(Fn.identity()).map(createRowMapper(targetClass));
    }

    /**
     * Scans items from the specified DynamoDB table and retrieves only the specified attributes.
     *
     * <p>This method performs a scan operation using AWS SDK v2 and returns the results as a stream
     * of maps, where each map represents an item with the specified attributes.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<String> attributesToGet = List.of("id", "name", "status");
     * Stream<Map<String, Object>> results = executor.scan("Users", attributesToGet);
     * results.forEach(System.out::println);
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table to scan; must not be {@code null} (an empty name is rejected by DynamoDB)
     * @param attributesToGet a list of attribute names to retrieve for each item, or null/empty to retrieve all attributes
     * @return a stream of maps representing the items retrieved by the scan, containing only the specified attributes. Never null; fetching
     *         or converting items can fail during stream traversal
     * @throws IllegalArgumentException if tableName is null
     */
    public Stream<Map<String, Object>> scan(final String tableName, final List<String> attributesToGet) throws IllegalArgumentException {
        N.checkArgNotNull(tableName, cs.tableName);

        final ScanRequest scanRequest = ScanRequest.builder().tableName(tableName).attributesToGet(N.isEmpty(attributesToGet) ? null : attributesToGet).build();

        return scan(scanRequest);
    }

    /**
     * Scans items from the specified DynamoDB table with a scan filter.
     *
     * <p>This method performs a scan operation using AWS SDK v2 and returns the results as a stream of maps.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, Condition> scanFilter = Filters.eq("status", "active");
     * Stream<Map<String, Object>> results = executor.scan("Users", scanFilter);
     * results.forEach(System.out::println);
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table to scan; must not be {@code null} (an empty name is rejected by DynamoDB)
     * @param scanFilter a map of conditions to filter the scan results, or null for no filter
     * @return a stream of maps representing the items retrieved by the scan. Never null; fetching or converting items can fail during
     *         stream traversal
     * @throws IllegalArgumentException if tableName is null
     */
    public Stream<Map<String, Object>> scan(final String tableName, final Map<String, Condition> scanFilter) throws IllegalArgumentException {
        N.checkArgNotNull(tableName, cs.tableName);

        final ScanRequest scanRequest = ScanRequest.builder().tableName(tableName).scanFilter(scanFilter).build();

        return scan(scanRequest);
    }

    /**
     * Scans items from the specified DynamoDB table with attributes to get and a scan filter.
     *
     * <p>This method performs a scan operation using AWS SDK v2 and returns the results as a stream of maps.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<String> attributesToGet = Arrays.asList("userId", "name");
     * Map<String, Condition> scanFilter = Filters.eq("status", "active");
     * Stream<Map<String, Object>> results = executor.scan("Users", attributesToGet, scanFilter);
     * results.forEach(System.out::println);
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table to scan; must not be {@code null} (an empty name is rejected by DynamoDB)
     * @param attributesToGet a list of attribute names to retrieve, or null/empty to retrieve all attributes
     * @param scanFilter a map of conditions to filter the scan results, or null for no filter
     * @return a stream of maps representing the items retrieved by the scan. Never null; fetching or converting items can fail during
     *         stream traversal
     * @throws IllegalArgumentException if tableName is null
     */
    public Stream<Map<String, Object>> scan(final String tableName, final List<String> attributesToGet, final Map<String, Condition> scanFilter)
            throws IllegalArgumentException {
        N.checkArgNotNull(tableName, cs.tableName);

        final ScanRequest scanRequest = ScanRequest.builder()
                .tableName(tableName)
                .attributesToGet(N.isEmpty(attributesToGet) ? null : attributesToGet)
                .scanFilter(scanFilter)
                .build();

        return scan(scanRequest);
    }

    /**
     * Scans items from the specified DynamoDB table using a ScanRequest and returns the results as a stream of maps.
     *
     * <p>This method performs a scan operation using AWS SDK v2 and returns the results as a stream of maps.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ScanRequest scanRequest = ScanRequest.builder()
     *     .tableName("Users")
     *     .build();
     * Stream<Map<String, Object>> results = executor.scan(scanRequest);
     * results.forEach(System.out::println);
     * }</pre>
     *
     * @param scanRequest the ScanRequest containing the table name and scan parameters. Must not be null.
     * @return a stream of maps representing the items retrieved by the scan. Never null; fetching or converting items can fail during
     *         stream traversal
     * @throws IllegalArgumentException if scanRequest is null
     */
    public Stream<Map<String, Object>> scan(final ScanRequest scanRequest) throws IllegalArgumentException {
        return scan(scanRequest, PROP_MAP_TYPE);
    }

    /**
     * Scans items from the specified DynamoDB table retrieving only the specified attributes,
     * and converts the results to a stream of entities of the specified type.
     *
     * <p>This method performs a scan operation using AWS SDK v2 and returns the results as a stream of entities
     * of the specified target class.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<String> attributesToGet = Arrays.asList("userId", "name");
     * Stream<User> results = executor.scan("Users", attributesToGet, User.class);
     * results.forEach(System.out::println);
     * }</pre>
     *
     * @param <T> the type of the entities to convert to
     * @param tableName the name of the DynamoDB table to scan; must not be {@code null} (an empty name is rejected by DynamoDB)
     * @param attributesToGet a list of attribute names to retrieve, or null/empty to retrieve all attributes
     * @param targetClass the class of the entities to convert to. Must not be null.
     * @return a stream of entities of the specified target class. Never null; fetching or converting items can fail during stream traversal
     * @throws IllegalArgumentException if tableName or targetClass is null
     */
    public <T> Stream<T> scan(final String tableName, final List<String> attributesToGet, final Class<T> targetClass) throws IllegalArgumentException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(targetClass, cs.targetClass);

        final ScanRequest scanRequest = ScanRequest.builder().tableName(tableName).attributesToGet(N.isEmpty(attributesToGet) ? null : attributesToGet).build();

        return scan(scanRequest, targetClass);
    }

    /**
     * Scans items from the specified DynamoDB table using a ScanRequest with a scan filter and converts the results to a stream of entities of the specified type.
     *
     * <p>This method performs a scan operation using AWS SDK v2 and returns the results as a stream of entities
     * of the specified target class.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, Condition> scanFilter = Filters.eq("status", "active");
     * Stream<User> results = executor.scan("Users", scanFilter, User.class);
     * results.forEach(System.out::println);
     * }</pre>
     *
     * @param <T> the type of the entities to convert to
     * @param tableName the name of the DynamoDB table to scan; must not be {@code null} (an empty name is rejected by DynamoDB)
     * @param scanFilter a map of conditions to filter the scan results, or null for no filter
     * @param targetClass the class of the entities to convert to. Must not be null.
     * @return a stream of entities of the specified target class. Never null; fetching or converting items can fail during stream traversal
     * @throws IllegalArgumentException if tableName or targetClass is null
     */
    public <T> Stream<T> scan(final String tableName, final Map<String, Condition> scanFilter, final Class<T> targetClass) throws IllegalArgumentException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(targetClass, cs.targetClass);

        final ScanRequest scanRequest = ScanRequest.builder().tableName(tableName).scanFilter(scanFilter).build();

        return scan(scanRequest, targetClass);
    }

    /**
     * Scans items from the specified DynamoDB table using a ScanRequest with attributes to get and a scan filter,
     * and converts the results to a stream of entities of the specified type.
     *
     * <p>This method performs a scan operation using AWS SDK v2 and returns the results as a stream of entities
     * of the specified target class.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<String> attributesToGet = Arrays.asList("userId", "name");
     * Map<String, Condition> scanFilter = Filters.eq("status", "active");
     * Stream<User> results = executor.scan("Users", attributesToGet, scanFilter, User.class);
     * results.forEach(System.out::println);
     * }</pre>
     *
     * @param <T> the type of the entities to convert to
     * @param tableName the name of the DynamoDB table to scan; must not be {@code null} (an empty name is rejected by DynamoDB)
     * @param attributesToGet a list of attribute names to retrieve, or null/empty to retrieve all attributes
     * @param scanFilter a map of conditions to filter the scan results, or null for no filter
     * @param targetClass the class of the entities to convert to. Must not be null.
     * @return a stream of entities of the specified target class. Never null; fetching or converting items can fail during stream traversal
     * @throws IllegalArgumentException if tableName or targetClass is null
     */
    public <T> Stream<T> scan(final String tableName, final List<String> attributesToGet, final Map<String, Condition> scanFilter, final Class<T> targetClass)
            throws IllegalArgumentException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(targetClass, cs.targetClass);

        final ScanRequest scanRequest = ScanRequest.builder()
                .tableName(tableName)
                .attributesToGet(N.isEmpty(attributesToGet) ? null : attributesToGet)
                .scanFilter(scanFilter)
                .build();

        return scan(scanRequest, targetClass);
    }

    /**
     * Scans items from the specified DynamoDB table using a ScanRequest and converts the results
     * to a lazy stream of entities of the specified type.
     *
     * <p>The returned stream transparently follows {@code lastEvaluatedKey}, issuing additional Scan
     * calls on demand until DynamoDB stops returning a continuation key, so it is suitable for full
     * table traversals of arbitrary size. An {@code exclusiveStartKey} on the request is only the starting point (the stream
     * still continues to the last page), and a {@code limit} is the page size, not a cap on the streamed rows.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ScanRequest scanRequest = ScanRequest.builder()
     *     .tableName("Users")
     *     .build();
     * Stream<User> results = executor.scan(scanRequest, User.class);
     * results.forEach(System.out::println);
     * }</pre>
     *
     * @param <T> the type of the entities to convert to
     * @param scanRequest the ScanRequest containing the table name and scan parameters. Must not be null.
     * @param targetClass the class of the entities to convert to. Must not be null.
     * @return a lazy stream of entities that auto-paginates via {@code lastEvaluatedKey}. Never null; fetching or converting items can fail
     *         during stream traversal
     * @throws IllegalArgumentException if scanRequest or targetClass is null
     */
    public <T> Stream<T> scan(final ScanRequest scanRequest, final Class<T> targetClass) throws IllegalArgumentException {
        N.checkArgNotNull(scanRequest, cs.scanRequest);
        N.checkArgNotNull(targetClass, cs.targetClass);

        final Iterator<List<Map<String, AttributeValue>>> iterator = new ObjIterator<>() {
            private ScanRequest newScanRequest = scanRequest;
            private boolean firstPage = true;
            private Map<String, AttributeValue> lastEvaluatedKey = null;
            private List<Map<String, AttributeValue>> items = null;

            /**
             * Fetches pages as needed to determine whether another nonempty page exists.
             *
             * @throws SdkException if DynamoDB rejects a page request or the client cannot send the request or read its response
             */
            @Override
            public boolean hasNext() throws SdkException {
                if (items == null || items.isEmpty()) {
                    while (firstPage || N.notEmpty(lastEvaluatedKey)) {
                        if (!firstPage) {
                            final Map<String, AttributeValue> startKey = lastEvaluatedKey;
                            newScanRequest = newScanRequest.copy(builder -> builder.exclusiveStartKey(startKey));
                        }

                        // Keep each ScanResponse local so response metadata and consumed page references are not retained across pages.
                        final ScanResponse scanResult = dynamoDBClient.scan(newScanRequest);
                        // Cleared only after the call returns, so a failed first request is re-sent if the caller retries hasNext().
                        firstPage = false;

                        // A null response (e.g. an un-stubbed client) ends the stream instead of throwing NullPointerException.
                        if (scanResult == null) {
                            lastEvaluatedKey = null;
                            items = null;
                            break;
                        }

                        lastEvaluatedKey = scanResult.lastEvaluatedKey();

                        if (scanResult.hasItems() && !scanResult.items().isEmpty()) {
                            items = scanResult.items();
                            break;
                        } else {
                            items = null;
                        }
                    }
                }

                return N.notEmpty(items);
            }

            /**
             * Returns the next nonempty page, fetching it if necessary.
             *
             * @throws SdkException if DynamoDB rejects a page request or the client cannot send the request or read its response
             * @throws NoSuchElementException if all result pages have been exhausted
             */
            @Override
            public List<Map<String, AttributeValue>> next() throws SdkException, NoSuchElementException {
                if (!hasNext()) {
                    throw new NoSuchElementException(InternalUtil.ERROR_MSG_FOR_NO_SUCH_EX);
                }

                final List<Map<String, AttributeValue>> ret = items;
                items = null;
                return ret;
            }
        };

        return Stream.of(iterator).flatmap(Fn.identity()).map(createRowMapper(targetClass));
    }

    /**
     * Closes this DynamoDB executor and releases all associated resources using AWS SDK v2.
     *
     * <p>This method delegates to {@link DynamoDbClient#close()}. The exact resources released
     * depend on the client's configured HTTP implementation and ownership model. Because the
     * client is supplied to this executor, closing the executor also closes that client; do not
     * close this executor while another component still needs the same client.</p>
     *
     * <p><b>Best Practices:</b></p>
     * <ul>
     * <li>Always call close() when finished with the executor</li>
     * <li>Call close() from a finally block for guaranteed cleanup</li>
     * <li>Ensure all operations complete before closing</li>
     * <li>Don't share closed executors between threads</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * DynamoDbClient client = DynamoDbClient.builder()
     *     .region(Region.US_EAST_1)
     *     .build();
     *
     * DynamoDBExecutor executor = new DynamoDBExecutor(client);
     * try {
     *     Map<String, Object> item = executor.getItem(tableName, key);
     * } finally {
     *     executor.close();   // Ensure cleanup
     * }
     * }</pre>
     *
     * @see DynamoDbClient#close()
     */
    public void close() {
        if (dynamoDBClient != null) {
            dynamoDBClient.close();
        }
    }

    /**
     * A generic mapper class for performing CRUD operations on DynamoDB entities.
     *
     * <p>This mapper provides a simplified interface for interacting with DynamoDB tables,
     * automatically handling entity-to-DynamoDB attribute conversions and supporting batch operations.
     * The mapper requires entities to have one or two ID properties (annotated, or the conventional {@code id} property described
     * on {@link DynamoDBExecutor#mapper(Class)}) and to be bean classes whose properties have getters or record accessors; items are read back into them as by {@link DynamoDBExecutor#toEntity(Map, Class)}, which also builds
     * records (through their canonical constructor), builder-based beans and beans with a constructor taking all their
     * properties, or failing that their field-backed properties when they also have computed getter-only ones. A record's helper getter and
     * such a computed property are written with the item and ignored when it is read back.</p>
     *
     * <p>The mapper is initialized through the DynamoDBExecutor and is tied to a specific table and entity class.
     * It handles key extraction, attribute conversion, and provides both single-item and batch operations.</p>
     *
     * <p>Entity-based key operations validate every ID before contacting DynamoDB. Each ID must
     * convert to a non-empty String, finite Number, or non-empty binary value; null, Boolean,
     * collection, map, array (other than {@code byte[]}, the binary key), and empty String/binary IDs are rejected with
     * {@link IllegalArgumentException}.</p>
     *
     * <p>Only the ID properties may map to the key attribute names: a class with another property whose {@code @Column} name (or
     * naming-policy name) equals a key attribute name is refused with {@link IllegalArgumentException} when the mapper is
     * created, since a put would write that property's value over the validated key. A subclass instance declaring such a
     * property is refused the same way by the put and update methods. A subclass instance that is a {@code Map} is not checked:
     * it is written from its entries, as {@link DynamoDBExecutor#toItem(Object)} writes a {@code Map}, with the validated key
     * replacing an entry named like a key attribute.</p>
     *
     * <p>A mapper can be created for a concrete class that no item can be read into: a class abacus-common treats as immutable
     * (one with getters only, even if it has a no-args constructor, or one without a no-args constructor that can be invoked)
     * that has neither a builder nor a constructor taking its properties as described above. Its put, update and delete
     * methods work, but its read methods (the {@code getItem}, {@code batchGetItem}, {@code list}, {@code query},
     * {@code stream} and {@code scan} methods) throw {@link IllegalArgumentException}, naming the class and the remedy, before a
     * request is sent. The check runs on the first read and is remembered once it passes. An abstract class or interface is not
     * checked.</p>
     *
     * <p><b>Thread Safety:</b> Instances of this class are thread-safe and can be shared across multiple threads.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * DynamoDBExecutor executor = new DynamoDBExecutor(dynamoDbClient);
     * Mapper<User> userMapper = executor.mapper(User.class);
     *
     * // Get a single item
     * User user = userMapper.getItem(asKey("userId", "12345"));
     *
     * // Put a new item
     * User newUser = new User("67890", "John Doe");
     * userMapper.putItem(newUser);
     *
     * // Batch operations
     * List<User> users = Arrays.asList(user1, user2, user3);
     * userMapper.batchPutItem(users);
     * }</pre>
     *
     * @param <T> the type of entity this mapper handles. Must be a valid bean class (not a {@link Map} type) with getter methods, read
     *            back through a no-args constructor and setters (or public non-final fields), a builder, a record's canonical constructor, or a constructor
     *            taking all its properties (or, failing that, if it has computed getter-only properties, its field-backed properties) in
     *            declaration order, and one field annotated with {@code @Id} for a
     *            simple key (or, with no {@code @Id} field, a property named {@code id} of a conventional ID type, as described on
     *            {@link DynamoDBExecutor#mapper(Class)}), or two {@code @Id} fields for a composite partition-and-sort key.
     * @author haiyangli
     * @since 1.0
     */
    public static class Mapper<T> {
        private final DynamoDBExecutor dynamoDBExecutor;
        private final String tableName;
        private final Class<T> targetEntityClass;
        private final BeanInfo entityInfo;
        private final List<String> keyPropNames;
        private final List<PropInfo> keyPropInfos;
        private final NamingPolicy namingPolicy;
        // Subclasses of targetEntityClass that passed checkNoKeyAttributeAlias; a refused subclass is never added, so it is
        // checked (and refused) again on every call. Strong references are deliberate. abacus-common's BeanInfo pool is capped
        // and evicts entries (since 8.3.5), so it does not pin the class for good: this set is what keeps a checked subclass,
        // and so its class loader, reachable for as long as the mapper is. That is accepted because the set is bounded by the
        // number of entity subclasses the application passes to this one mapper (one reference each), and a weak set would
        // only buy a repeated check of a class that is normally loaded for the life of the application anyway.
        private final Set<Class<?>> checkedSubclasses = ConcurrentHashMap.newKeySet();
        // Set once a read found that items can be read into targetEntityClass (see readTargetClass()).
        private volatile boolean readable;

        /**
         * Constructs a new Mapper instance for the specified entity class.
         *
         * <p>This constructor validates that the target class is a proper bean class (setters are optional: a record, a
         * builder-based bean or a bean with a constructor taking its properties is accepted; whether an item can be read into
         * the class is checked by the first read) with one or two ID fields defined. It initializes the mapper
         * with the necessary metadata for entity-to-DynamoDB conversions.</p>
         *
         * @param targetEntityClass the class of entities this mapper will handle; must be a valid bean class with ID annotations
         * @param dynamoDBExecutor the executor to use for DynamoDB operations; must not be null
         * @param tableName the name of the DynamoDB table; must not be null or empty
         * @param namingPolicy the naming policy for attribute name conversion; uses CAMEL_CASE if null
         * @throws IllegalArgumentException if {@code targetEntityClass} is null, is not a bean class or is a {@link Map} type (an
         *         entity-annotated {@code Map} subclass included), {@code dynamoDBExecutor} is null,
         *         {@code tableName} is null/empty, {@code targetEntityClass} has no ID property (no {@code @Id} field and no fallback
         *         property named {@code id}) or more than two {@code @Id} fields, or two ID properties map to the same DynamoDB
         *         attribute name, or a non-ID property maps to a key attribute name (for example a second {@code @Column("pk")}); a
         *         put would write that property over the key, so such a class is refused rather than mapped (an entity subclass
         *         declaring such a property is refused by the put and update methods with {@link IllegalArgumentException})
         */
        Mapper(final Class<T> targetEntityClass, final DynamoDBExecutor dynamoDBExecutor, final String tableName, final NamingPolicy namingPolicy)
                throws IllegalArgumentException {
            N.checkArgNotNull(targetEntityClass, cs.targetEntityClass);
            // Beans.isBeanClass also accepts an @Entity-annotated Map subclass, but toItem and the row readers treat a Map as its
            // entries (toEntity rejects a Map type), so such a mapper validated a key read from an ID property that it never sent
            // (the item lacked the key).
            N.checkArgument(Beans.isBeanClass(targetEntityClass) && !Map.class.isAssignableFrom(targetEntityClass),
                    "{} is not an entity class with getter/setter method", ClassUtil.getCanonicalClassName(targetEntityClass));

            final List<String> idPropNames = QueryUtil.idPropNames(targetEntityClass);

            if (idPropNames.isEmpty() || idPropNames.size() > 2) {
                throw new IllegalArgumentException("A DynamoDB primary key requires one partition-key property and may have one sort-key property, but found "
                        + idPropNames.size() + " ID properties " + idPropNames + " in class: " + ClassUtil.getCanonicalClassName(targetEntityClass));
            }

            final NamingPolicy effectiveNamingPolicy = namingPolicy == null ? NamingPolicy.CAMEL_CASE : namingPolicy;
            final BeanInfo validatedEntityInfo = ParserUtil.getBeanInfo(targetEntityClass);
            final List<PropInfo> validatedKeyPropInfos = Stream.of(idPropNames).map(validatedEntityInfo::getPropInfo).toList();
            // Key names must use the same property metadata and naming policy as item conversion.
            final List<String> validatedKeyPropNames = Stream.of(validatedKeyPropInfos).map(it -> getAttrName(it, effectiveNamingPolicy)).toList();

            if (validatedKeyPropNames.size() == 2 && validatedKeyPropNames.get(0).equals(validatedKeyPropNames.get(1))) {
                throw new IllegalArgumentException("ID properties " + idPropNames + " in " + ClassUtil.getCanonicalClassName(targetEntityClass)
                        + " both map to DynamoDB key attribute '" + validatedKeyPropNames.get(0) + "'");
            }

            // A non-key property named like a key attribute (e.g. a second @Column("pk")) would make a put write its value over the
            // validated key, while an update had to drop it: refuse the ambiguous mapping instead.
            checkNoKeyAttributeAlias(validatedEntityInfo, validatedKeyPropInfos, validatedKeyPropNames, effectiveNamingPolicy);

            N.checkArgNotNull(dynamoDBExecutor, cs.dynamoDBExecutor);
            N.checkArgNotEmpty(tableName, cs.tableName);

            this.dynamoDBExecutor = dynamoDBExecutor;
            this.targetEntityClass = targetEntityClass;
            this.entityInfo = validatedEntityInfo;
            this.tableName = tableName;
            this.namingPolicy = effectiveNamingPolicy;
            keyPropInfos = validatedKeyPropInfos;
            keyPropNames = validatedKeyPropNames;
        }

        /**
         * Returns the entity class for a read method, after checking (once per mapper) that an item can be read into it.
         *
         * @throws IllegalArgumentException if the entity class is a concrete class that no item can be read into
         */
        private Class<T> readTargetClass() throws IllegalArgumentException {
            if (!readable) {
                // WHY: checked by the first read, not when the mapper is created: a class no item can be read into (getters only
                // and a no-args constructor, as JPA entities are often written) is still written, updated and deleted through its
                // mapper, and only a read needs an instance. The read fails here, before a request is sent, with an exception that
                // names the class and the remedy instead of abacus-common's "No all arguments constructor found".
                checkReadableEntityClass(entityInfo);
                readable = true;
            }

            return targetEntityClass;
        }

        /**
         * Retrieves an item from DynamoDB using the key values extracted from the provided entity.
         *
         * <p>This method extracts the key attributes from the entity object and uses them to
         * fetch the corresponding item from DynamoDB. The entity parameter should have its
         * key fields populated.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * User keyEntity = new User();
         * keyEntity.setUserId("12345");
         * User fullUser = userMapper.getItem(keyEntity);
         * }</pre>
         *
         * @param entity an entity instance with populated key fields
         * @return the retrieved entity with all attributes populated, or null if not found
         * @throws IllegalArgumentException if {@code entity} is null or an ID is null, empty, or not a supported scalar key value, or no
         *         item can be read into this mapper's entity class (see {@link Mapper})
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request or mapping a returned item
         * @throws SdkException if the SDK cannot send the getItem request or DynamoDB rejects it because of credentials, table/key data,
         *         conditions, or service limits
         */
        public T getItem(final T entity) throws IllegalArgumentException, RuntimeException, SdkException {
            return dynamoDBExecutor.getItem(tableName, createKey(entity), readTargetClass());
        }

        /**
         * Retrieves an item from DynamoDB with optional consistent read guarantee.
         *
         * <p>When consistentRead is true, DynamoDB returns the most recent data reflecting all writes
         * that received a successful response prior to the read. This may have higher latency and
         * lower throughput than eventually consistent reads.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * User keyEntity = new User();
         * keyEntity.setUserId("12345");
         * User user = userMapper.getItem(keyEntity, true);   // Consistent read
         * }</pre>
         *
         * @param entity an entity instance with populated key fields
         * @param consistentRead true for strongly consistent read, {@code false} for eventually consistent, null to use default
         * @return the retrieved entity with all attributes populated, or null if not found
         * @throws IllegalArgumentException if {@code entity} is null or an ID is null, empty, or not a supported scalar key value, or no
         *         item can be read into this mapper's entity class (see {@link Mapper})
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request or mapping a returned item
         * @throws SdkException if the SDK cannot send the getItem request or DynamoDB rejects it because of credentials, table/key data,
         *         conditions, or service limits
         */
        public T getItem(final T entity, final Boolean consistentRead) throws IllegalArgumentException, RuntimeException, SdkException {
            return dynamoDBExecutor.getItem(tableName, createKey(entity), consistentRead, readTargetClass());
        }

        /**
         * Retrieves an item from DynamoDB using the provided key attributes.
         *
         * <p>This method allows direct specification of key attributes without requiring an entity instance.
         * The key map should contain all required key attributes for the table (partition key and sort key if applicable).</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, AttributeValue> key = asKey("userId", "12345");
         * User user = userMapper.getItem(key);
         * }</pre>
         *
         * @param key a map containing the key attributes (partition key and sort key if applicable)
         * @return the retrieved entity with all attributes populated, or null if not found
         * @throws IllegalArgumentException if no item can be read into this mapper's entity class (see {@link Mapper})
         * @throws DynamoDbException if DynamoDB rejects the request (a null {@code key} fails service-side validation)
         * @throws SdkException if the SDK cannot send the getItem request or DynamoDB rejects it because of credentials, table/key data,
         *         conditions, or service limits
         * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
         *         constructed or populated
         */
        public T getItem(final Map<String, AttributeValue> key) throws DynamoDbException, SdkException, RuntimeException {
            return dynamoDBExecutor.getItem(tableName, key, readTargetClass());
        }

        /**
         * Retrieves an item using a fully configured GetItemRequest.
         *
         * <p>This method provides full control over the get operation, allowing specification of
         * projection expressions, return consumed capacity, and other advanced options.
         * If the table name is not specified in the request, it will be automatically set to this mapper's table.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * GetItemRequest request = GetItemRequest.builder()
         *     .key(asKey("userId", "12345"))
         *     .projectionExpression("userId, userName, email")
         *     .build();
         * User user = userMapper.getItem(request);
         * }</pre>
         *
         * @param getItemRequest the fully configured request object
         * @return the retrieved entity, or null if not found
         * @throws IllegalArgumentException if {@code getItemRequest} is null or specifies a different table than this mapper's table, or no
         *         item can be read into this mapper's entity class (see {@link Mapper})
         * @throws SdkException if the SDK cannot send the getItem request or DynamoDB rejects it because of credentials, table/key data,
         *         conditions, or service limits
         * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
         *         constructed or populated
         */
        public T getItem(final GetItemRequest getItemRequest) throws IllegalArgumentException, SdkException, RuntimeException {
            return dynamoDBExecutor.getItem(checkItem(getItemRequest), readTargetClass());
        }

        /**
         * Retrieves multiple items from DynamoDB in a single batch operation.
         *
         * <p>This method extracts keys from the provided entities and fetches all corresponding items
         * in a single batch request. This is more efficient than multiple individual getItem calls.
         * DynamoDB limits batch get operations to 100 items per request; this method does NOT split
         * larger collections automatically — the caller is responsible for batching to stay within
         * the service limit.</p>
         *
         * <p><b>Unprocessed keys:</b> keys that DynamoDB leaves unprocessed (for example under throttling or the 16 MB
         * response limit) are not retried: their items are silently missing from the returned list, as for every
         * {@code batchGetItem} overload of {@link DynamoDBExecutor}. Call the executor's
         * {@link DynamoDBExecutor#dynamoDBClient() client} directly to detect and retry them. DynamoDB returns the items in
         * no particular order, so the list does not follow the order of {@code entities}.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * List<User> keyEntities = Arrays.asList(
         *     new User("12345"),
         *     new User("67890"),
         *     new User("11111")
         * );
         * List<User> users = userMapper.batchGetItem(keyEntities);
         * }</pre>
         *
         * @param entities collection of entities with populated key fields
         * @return list of retrieved entities, never {@code null}; may be smaller than the input because keys without an item and
         *         keys DynamoDB leaves unprocessed contribute nothing
         * @throws IllegalArgumentException if {@code entities} or an element is null, or an entity ID is null, empty, or not a supported
         *         scalar key value (a non-finite number or a Boolean included), or no item can be read into this mapper's entity class
         *         (see {@link Mapper})
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request or mapping a returned item
         * @throws SdkException if the SDK cannot send the batchGetItem request or DynamoDB rejects it because of credentials, table/key data,
         *         conditions, or service limits
         */
        public List<T> batchGetItem(final Collection<? extends T> entities) throws IllegalArgumentException, RuntimeException, SdkException {
            final Map<String, List<T>> map = dynamoDBExecutor.batchGetItem(createKeys(entities), readTargetClass());

            if (N.isEmpty(map)) {
                return new ArrayList<>();
            } else {
                final List<T> result = map.get(tableName);
                return result != null ? result : new ArrayList<>();
            }
        }

        /**
         * Retrieves multiple items in a single batch operation, forwarding {@code returnConsumedCapacity}
         * to the service.
         *
         * <p>Only the list of entities is returned; the consumed-capacity details of the response are
         * not available on this result (call {@code dynamoDBClient().batchGetItem(...)} on the executor
         * directly if you need them).</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * List<User> users = userMapper.batchGetItem(keyEntities, "TOTAL");
         * // users is the entity list only; capacity is not exposed on this return value
         * }</pre>
         *
         * @param entities collection of entities with populated key fields
         * @param returnConsumedCapacity "INDEXES", "TOTAL", or "NONE", forwarded to the service (not returned here)
         * @return list of retrieved entities, never {@code null}; may be smaller than the input because keys without an item and
         *         keys DynamoDB leaves unprocessed contribute nothing (see {@link #batchGetItem(Collection)})
         * @throws IllegalArgumentException if {@code entities} or an element is null, or an entity ID is null, empty, or not a supported
         *         scalar key value (a non-finite number or a Boolean included), or no item can be read into this mapper's entity class
         *         (see {@link Mapper})
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request or mapping a returned item
         * @throws SdkException if the SDK cannot send the batchGetItem request or DynamoDB rejects it because of credentials, table/key data,
         *         conditions, or service limits
         */
        public List<T> batchGetItem(final Collection<? extends T> entities, final String returnConsumedCapacity)
                throws IllegalArgumentException, RuntimeException, SdkException {
            final Map<String, List<T>> map = dynamoDBExecutor.batchGetItem(createKeys(entities), returnConsumedCapacity, readTargetClass());

            if (N.isEmpty(map)) {
                return new ArrayList<>();
            } else {
                final List<T> result = map.get(tableName);
                return result != null ? result : new ArrayList<>();
            }
        }

        /**
         * Retrieves multiple items using a fully configured BatchGetItemRequest.
         *
         * <p>This method provides full control over the batch get operation, including
         * attribute projections and consumed capacity settings.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * BatchGetItemRequest request = BatchGetItemRequest.builder()
         *     .requestItems(Map.of("Users", KeysAndAttributes.builder()
         *         .keys(List.of(asKey("id", "u1"), asKey("id", "u2")))
         *         .build()))
         *     .returnConsumedCapacity("TOTAL")
         *     .build();
         * List<User> users = userMapper.batchGetItem(request);
         * }</pre>
         *
         * @param batchGetItemRequest the fully configured batch request
         * @return list of retrieved entities, never {@code null}; items of keys DynamoDB leaves unprocessed are not included (see
         *         {@link #batchGetItem(Collection)})
         * @throws IllegalArgumentException if {@code batchGetItemRequest} is null or specifies a different table than this mapper's table,
         *         or no item can be read into this mapper's entity class (see {@link Mapper})
         * @throws SdkException if the SDK cannot send the batchGetItem request or DynamoDB rejects it because of credentials, table/key data,
         *         conditions, or service limits
         * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
         *         constructed or populated
         */
        public List<T> batchGetItem(final BatchGetItemRequest batchGetItemRequest) throws IllegalArgumentException, SdkException, RuntimeException {
            final Map<String, List<T>> map = dynamoDBExecutor.batchGetItem(checkItem(batchGetItemRequest), readTargetClass());

            if (N.isEmpty(map)) {
                return new ArrayList<>();
            } else {
                final List<T> result = map.get(tableName);
                return result != null ? result : new ArrayList<>();
            }
        }

        /**
         * Saves an entity to DynamoDB, creating a new item or replacing an existing one.
         *
         * <p>This method converts the entity to DynamoDB attributes using the configured naming policy
         * and writes it to the table. If an item with the same key already exists, it will be completely replaced.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * User user = new User("12345", "John Doe", "john@example.com");
         * PutItemResponse response = userMapper.putItem(user);
         * }</pre>
         *
         * @param entity the entity to save; all non-null fields will be written
         * @return the response from DynamoDB containing metadata about the operation
         * @throws IllegalArgumentException if {@code entity} is null or an ID is null, empty, or not a supported scalar key value,
         *         or a property value is a floating-point NaN or infinity,
         *         or {@code entity} is a subclass instance declaring a non-ID property that maps to a key attribute name
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         * @throws SdkException if the SDK cannot send the putItem request or DynamoDB rejects it because of credentials, table/key data,
         *         conditions, or service limits
         */
        public PutItemResponse putItem(final T entity) throws IllegalArgumentException, RuntimeException, SdkException {
            return dynamoDBExecutor.putItem(tableName, encodeEntityItem(entity));
        }

        /**
         * Saves an entity with optional return values specification.
         *
         * <p>This method allows you to specify what values should be returned after the put operation,
         * such as the old item's attributes before it was replaced.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * User user = new User("12345", "John Doe", "john@example.com");
         * PutItemResponse response = userMapper.putItem(user, "ALL_OLD");
         * // response will contain the previous item's attributes if it existed
         * }</pre>
         *
         * @param entity the entity to save
         * @param returnValues specify "NONE" (default) or "ALL_OLD" for what to return
         * @return the response from DynamoDB, potentially containing old item attributes
         * @throws IllegalArgumentException if {@code entity} is null or an ID is null, empty, or not a supported scalar key value,
         *         or a property value is a floating-point NaN or infinity,
         *         or {@code entity} is a subclass instance declaring a non-ID property that maps to a key attribute name
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         * @throws SdkException if the SDK cannot send the putItem request or DynamoDB rejects it because of credentials, table/key data,
         *         conditions, or service limits
         */
        public PutItemResponse putItem(final T entity, final String returnValues) throws IllegalArgumentException, RuntimeException, SdkException {
            return dynamoDBExecutor.putItem(tableName, encodeEntityItem(entity), returnValues);
        }

        /**
         * Saves an item using a fully configured PutItemRequest.
         *
         * <p>This method provides full control over the put operation, including conditional expressions,
         * return values, and other advanced options. If the table name is not specified in the request,
         * it will be automatically set to this mapper's table.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * PutItemRequest request = PutItemRequest.builder()
         *     .item(toItem(user))
         *     .conditionExpression("attribute_not_exists(userId)")
         *     .build();
         * PutItemResponse response = userMapper.putItem(request);
         * }</pre>
         *
         * @param putItemRequest the fully configured request object
         * @return the response from DynamoDB
         * @throws IllegalArgumentException if {@code putItemRequest} is null or specifies a different table than this mapper's table
         * @throws SdkException if the SDK cannot send the putItem request or DynamoDB rejects it because of credentials, table/key data,
         *         conditions, or service limits
         */
        public PutItemResponse putItem(final PutItemRequest putItemRequest) throws IllegalArgumentException, SdkException {
            return dynamoDBExecutor.putItem(checkItem(putItemRequest));
        }

        /**
         * Saves multiple entities to DynamoDB in a single batch operation.
         *
         * <p>This method is more efficient than multiple individual putItem calls for bulk inserts.
         * DynamoDB limits batch write operations to 25 items per request; this method does NOT split
         * larger collections automatically — the caller is responsible for batching to stay within
         * the service limit. Each item write is atomic, but the batch as a whole is not transactional;
         * any individual writes that DynamoDB could not process are returned in
         * {@link BatchWriteItemResponse#unprocessedItems()} and must be retried by the caller.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * List<User> users = Arrays.asList(
         *     new User("1", "Alice"),
         *     new User("2", "Bob"),
         *     new User("3", "Charlie")
         * );
         * BatchWriteItemResponse response = userMapper.batchPutItem(users);
         * }</pre>
         *
         * @param entities collection of entities to save
         * @return the response containing information about unprocessed items if any
         * @throws IllegalArgumentException if {@code entities} or an element is null, or an entity ID is null, empty, or not a supported
         *         scalar key value (a non-finite number or a Boolean included), or a property value is a floating-point NaN or infinity,
         *         or an entity is a subclass instance declaring a non-ID property that maps to a key attribute name
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         * @throws SdkException if the SDK cannot send the batchPutItem request or DynamoDB rejects it because of credentials, table/key data,
         *         conditions, or service limits
         */
        public BatchWriteItemResponse batchPutItem(final Collection<? extends T> entities) throws IllegalArgumentException, RuntimeException, SdkException {
            return dynamoDBExecutor.batchWriteItem(createBatchPutRequest(entities));
        }

        /**
         * Updates an existing item in DynamoDB with the non-null fields from the entity.
         *
         * <p>This method performs a partial update, only modifying attributes that are non-null
         * in the provided entity. The key fields must be populated to identify the item to update.
         * Fields with null values in the entity will not be modified in DynamoDB.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * User updates = new User();
         * updates.setUserId("12345");
         * updates.setEmail("newemail@example.com");
         * // Only email will be updated, other fields remain unchanged
         * UpdateItemResponse response = userMapper.updateItem(updates);
         * }</pre>
         *
         * @param entity the entity containing updates; key fields must be populated
         * @return the response from DynamoDB containing metadata about the operation
         * @throws IllegalArgumentException if {@code entity} is null, an ID is invalid, a property value is a floating-point NaN or infinity,
         *         or no non-key attributes are populated,
         *         or {@code entity} is a subclass instance declaring a non-ID property that maps to a key attribute name
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         * @throws SdkException if the SDK cannot send the updateItem request or DynamoDB rejects it because of credentials, table/key data,
         *         conditions, or service limits
         */
        public UpdateItemResponse updateItem(final T entity) throws IllegalArgumentException, RuntimeException, SdkException {
            final Map<String, AttributeValue> key = createKey(entity);

            return dynamoDBExecutor.updateItem(tableName, key, createUpdateItem(entity, key));
        }

        /**
         * Updates an item with optional return values specification.
         *
         * <p>This method allows you to specify what values should be returned after the update,
         * such as all new attribute values or only the updated attributes.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * User updates = new User();
         * updates.setUserId("12345");
         * updates.setEmail("newemail@example.com");
         * UpdateItemResponse response = userMapper.updateItem(updates, "ALL_NEW");
         * // response will contain all attributes of the item after the update
         * }</pre>
         *
         * @param entity the entity containing updates
         * @param returnValues specify "ALL_NEW", "ALL_OLD", "UPDATED_NEW", "UPDATED_OLD", or "NONE"
         * @return the response from DynamoDB, potentially containing item attributes
         * @throws IllegalArgumentException if {@code entity} is null, an ID is invalid, a property value is a floating-point NaN or infinity,
         *         or no non-key attributes are populated,
         *         or {@code entity} is a subclass instance declaring a non-ID property that maps to a key attribute name
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         * @throws SdkException if the SDK cannot send the updateItem request or DynamoDB rejects it because of credentials, table/key data,
         *         conditions, or service limits
         */
        public UpdateItemResponse updateItem(final T entity, final String returnValues) throws IllegalArgumentException, RuntimeException, SdkException {
            final Map<String, AttributeValue> key = createKey(entity);

            return dynamoDBExecutor.updateItem(tableName, key, createUpdateItem(entity, key), returnValues);
        }

        /**
         * Updates an item using a fully configured UpdateItemRequest.
         *
         * <p>This method provides full control over the update operation, including update expressions,
         * conditional expressions, and return values. If the table name is not specified in the request,
         * it will be automatically set to this mapper's table.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * UpdateItemRequest request = UpdateItemRequest.builder()
         *     .key(asKey("userId", "12345"))
         *     .updateExpression("SET #email = :email")
         *     .expressionAttributeNames(Map.of("#email", "email"))
         *     .expressionAttributeValues(Map.of(":email", AttributeValue.builder().s("new@example.com").build()))
         *     .build();
         * UpdateItemResponse response = userMapper.updateItem(request);
         * }</pre>
         *
         * @param updateItemRequest the fully configured request object
         * @return the response from DynamoDB
         * @throws IllegalArgumentException if {@code updateItemRequest} is null or specifies a different table than this mapper's table
         * @throws SdkException if the SDK cannot send the updateItem request or DynamoDB rejects it because of credentials, table/key data,
         *         conditions, or service limits
         */
        public UpdateItemResponse updateItem(final UpdateItemRequest updateItemRequest) throws IllegalArgumentException, SdkException {
            return dynamoDBExecutor.updateItem(checkItem(updateItemRequest));
        }

        /**
         * Deletes an item from DynamoDB using the key values extracted from the provided entity.
         *
         * <p>This method extracts the key attributes from the entity and deletes the corresponding
         * item from DynamoDB. Only the key fields need to be populated in the entity.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * User userToDelete = new User();
         * userToDelete.setUserId("12345");
         * DeleteItemResponse response = userMapper.deleteItem(userToDelete);
         * }</pre>
         *
         * @param entity an entity instance with populated key fields
         * @return the response from DynamoDB containing metadata about the operation
         * @throws IllegalArgumentException if {@code entity} is null or an ID is null, empty, or not a supported scalar key value
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         * @throws SdkException if the SDK cannot send the deleteItem request or DynamoDB rejects it because of credentials, table/key data,
         *         conditions, or service limits
         */
        public DeleteItemResponse deleteItem(final T entity) throws IllegalArgumentException, RuntimeException, SdkException {
            return dynamoDBExecutor.deleteItem(tableName, createKey(entity));
        }

        /**
         * Deletes an item with optional return values specification.
         *
         * <p>This method allows you to specify that the deleted item's attributes should be
         * returned in the response, useful for logging or confirmation purposes.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * User userToDelete = new User();
         * userToDelete.setUserId("12345");
         * DeleteItemResponse response = userMapper.deleteItem(userToDelete, "ALL_OLD");
         * // response will contain the deleted item's attributes
         * }</pre>
         *
         * @param entity an entity instance with populated key fields
         * @param returnValues specify "ALL_OLD" or "NONE" for what to return
         * @return the response from DynamoDB, potentially containing the deleted item's attributes
         * @throws IllegalArgumentException if {@code entity} is null or an ID is null, empty, or not a supported scalar key value
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         * @throws SdkException if the SDK cannot send the deleteItem request or DynamoDB rejects it because of credentials, table/key data,
         *         conditions, or service limits
         */
        public DeleteItemResponse deleteItem(final T entity, final String returnValues) throws IllegalArgumentException, RuntimeException, SdkException {
            return dynamoDBExecutor.deleteItem(tableName, createKey(entity), returnValues);
        }

        /**
         * Deletes an item from DynamoDB using the provided key attributes.
         *
         * <p>This method allows direct specification of key attributes without requiring an entity instance.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, AttributeValue> key = asKey("userId", "12345");
         * DeleteItemResponse response = userMapper.deleteItem(key);
         * }</pre>
         *
         * @param key a map containing the key attributes (partition key and sort key if applicable)
         * @return the response from DynamoDB containing metadata about the operation
         * @throws DynamoDbException if DynamoDB rejects the request (a null {@code key} fails service-side validation)
         * @throws SdkException if the SDK cannot send the deleteItem request or DynamoDB rejects it because of credentials, table/key data,
         *         conditions, or service limits
         */
        public DeleteItemResponse deleteItem(final Map<String, AttributeValue> key) throws DynamoDbException, SdkException {
            return dynamoDBExecutor.deleteItem(tableName, key);
        }

        /**
         * Deletes an item using a fully configured DeleteItemRequest.
         *
         * <p>This method provides full control over the delete operation, including conditional expressions
         * and return values. If the table name is not specified in the request, it will be automatically
         * set to this mapper's table.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * DeleteItemRequest request = DeleteItemRequest.builder()
         *     .key(asKey("userId", "12345"))
         *     .conditionExpression("attribute_exists(userId)")
         *     .returnValues("ALL_OLD")
         *     .build();
         * DeleteItemResponse response = userMapper.deleteItem(request);
         * }</pre>
         *
         * @param deleteItemRequest the fully configured request object
         * @return the response from DynamoDB
         * @throws IllegalArgumentException if {@code deleteItemRequest} is null or specifies a different table than this mapper's table
         * @throws SdkException if the SDK cannot send the deleteItem request or DynamoDB rejects it because of credentials, table/key data,
         *         conditions, or service limits
         */
        public DeleteItemResponse deleteItem(final DeleteItemRequest deleteItemRequest) throws IllegalArgumentException, SdkException {
            return dynamoDBExecutor.deleteItem(checkItem(deleteItemRequest));
        }

        /**
         * Deletes multiple items from DynamoDB in a single batch operation.
         *
         * <p>This method is more efficient than multiple individual deleteItem calls for bulk deletions.
         * DynamoDB limits batch write operations to 25 items per request; this method does NOT split
         * larger collections automatically — the caller is responsible for batching to stay within
         * the service limit. Each delete is atomic, but the batch as a whole is not transactional;
         * any individual deletes that DynamoDB could not process are returned in
         * {@link BatchWriteItemResponse#unprocessedItems()} and must be retried by the caller.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * List<User> usersToDelete = Arrays.asList(
         *     new User("12345"),
         *     new User("67890"),
         *     new User("11111")
         * );
         * BatchWriteItemResponse response = userMapper.batchDeleteItem(usersToDelete);
         * }</pre>
         *
         * @param entities collection of entities with populated key fields to delete
         * @return the response containing information about unprocessed items if any
         * @throws IllegalArgumentException if {@code entities} or an element is null, or an entity ID is null, empty, or not a supported
         *         scalar key value (a non-finite number or a Boolean included)
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         * @throws SdkException if the SDK cannot send the batchDeleteItem request or DynamoDB rejects it because of credentials, table/key data,
         *         conditions, or service limits
         */
        public BatchWriteItemResponse batchDeleteItem(final Collection<? extends T> entities) throws IllegalArgumentException, RuntimeException, SdkException {
            return dynamoDBExecutor.batchWriteItem(createBatchDeleteRequest(entities));
        }

        /**
         * Performs a batch write operation using a fully configured BatchWriteItemRequest.
         *
         * <p>This method can handle mixed operations (puts and deletes) in a single batch request.
         * It provides full control over the batch operation parameters.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, List<WriteRequest>> requestItems = new HashMap<>();
         * requestItems.put(tableName, Arrays.asList(
         *     WriteRequest.builder().putRequest(PutRequest.builder().item(item1).build()).build(),
         *     WriteRequest.builder().deleteRequest(DeleteRequest.builder().key(key2).build()).build()
         * ));
         * BatchWriteItemRequest request = BatchWriteItemRequest.builder()
         *     .requestItems(requestItems)
         *     .build();
         * BatchWriteItemResponse response = userMapper.batchWriteItem(request);
         * }</pre>
         *
         * @param batchWriteItemRequest the fully configured batch request
         * @return the response containing information about unprocessed items if any
         * @throws IllegalArgumentException if {@code batchWriteItemRequest} is null or specifies a different table than this mapper's table
         * @throws SdkException if the SDK cannot send the batchWriteItem request or DynamoDB rejects it because of credentials, table/key data,
         *         conditions, or service limits
         */
        public BatchWriteItemResponse batchWriteItem(final BatchWriteItemRequest batchWriteItemRequest) throws IllegalArgumentException, SdkException {
            return dynamoDBExecutor.batchWriteItem(checkItem(batchWriteItemRequest));
        }

        /**
         * Executes a query and returns the results as a list of entities.
         *
         * <p>This method performs a query operation on the table using the provided query request
         * and converts the results to entity objects. Queries are efficient for retrieving multiple
         * items with the same partition key. When the request has no {@code exclusiveStartKey}, all pages are
         * loaded into memory; a request that sets one materializes only the single page DynamoDB returns (see
         * {@link DynamoDBExecutor#list(QueryRequest, Class)}). If the request names no table, this mapper's table is used.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * QueryRequest request = QueryRequest.builder()
         *     .keyConditionExpression("userId = :userId")
         *     .expressionAttributeValues(Map.of(":userId", AttributeValue.builder().s("12345").build()))
         *     .build();
         * List<User> users = userMapper.list(request);
         * }</pre>
         *
         * @param queryRequest the query request with key conditions and other parameters
         * @return a list of entities matching the query; empty list if no matches found
         * @throws IllegalArgumentException if {@code queryRequest} is null or specifies a different table than this mapper's table, or no
         *         item can be read into this mapper's entity class (see {@link Mapper})
         * @throws SdkException if the SDK cannot send the list request or DynamoDB rejects it because of credentials, table/key data,
         *         conditions, or service limits
         * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
         *         constructed or populated
         */
        public List<T> list(final QueryRequest queryRequest) throws IllegalArgumentException, SdkException, RuntimeException {
            return dynamoDBExecutor.list(checkQueryRequest(queryRequest), readTargetClass());
        }

        /**
         * Executes a query and returns the results as a Dataset.
         *
         * <p>This method provides query results in a Dataset format, which offers additional
         * functionality for data manipulation and analysis beyond a simple list. Pages are materialized as by
         * {@link #list(QueryRequest)}: all of them when the request has no {@code exclusiveStartKey}, otherwise only the
         * single returned page. If the request names no table, this mapper's table is used.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * QueryRequest request = QueryRequest.builder()
         *     .keyConditionExpression("userId = :userId")
         *     .expressionAttributeValues(Map.of(":userId", AttributeValue.builder().s("12345").build()))
         *     .build();
         * Dataset dataset = userMapper.query(request);
         * // Use Dataset methods for further processing
         * }</pre>
         *
         * @param queryRequest the query request with key conditions and other parameters
         * @return a Dataset containing the query results, never {@code null}; its columns are the entity properties, except that a
         *         query matching nothing returns an empty Dataset without any columns
         * @throws IllegalArgumentException if {@code queryRequest} is null or specifies a different table than this mapper's table, or no
         *         item can be read into this mapper's entity class (see {@link Mapper})
         * @throws SdkException if the SDK cannot send the query request or DynamoDB rejects it because of credentials, table/key data,
         *         conditions, or service limits
         * @throws RuntimeException if a returned attribute cannot be converted to the requested result type, or a result bean or container cannot be
         *         constructed or populated
         */
        public Dataset query(final QueryRequest queryRequest) throws IllegalArgumentException, SdkException, RuntimeException {
            return dynamoDBExecutor.query(checkQueryRequest(queryRequest), readTargetClass());
        }

        /**
         * Executes a query and returns the results as a Stream of entities.
         *
         * <p>This method is ideal for processing large result sets lazily. The stream will
         * automatically handle pagination, fetching additional pages as needed when elements
         * are consumed from the stream. An {@code exclusiveStartKey} on the request is only the starting point: unlike
         * {@link #list(QueryRequest)}, the stream still continues to the last page. If the request names no table, this
         * mapper's table is used.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * QueryRequest request = QueryRequest.builder()
         *     .keyConditionExpression("userId = :userId")
         *     .expressionAttributeValues(Map.of(":userId", AttributeValue.builder().s("12345").build()))
         *     .build();
         * userMapper.stream(request)
         *     .filter(user -> user.getAge() > 18)
         *     .forEach(user -> System.out.println(user.getName()));
         * }</pre>
         *
         * @param queryRequest the query request with key conditions and other parameters
         * @return a Stream of entities; the stream should be closed after use; fetching or converting items can fail during stream
         *         traversal
         * @throws IllegalArgumentException if {@code queryRequest} is null or specifies a different table than this mapper's table, or no
         *         item can be read into this mapper's entity class (see {@link Mapper})
         */
        public Stream<T> stream(final QueryRequest queryRequest) throws IllegalArgumentException {
            return dynamoDBExecutor.stream(checkQueryRequest(queryRequest), readTargetClass());
        }

        /**
         * Performs a table scan with optional attribute projection.
         *
         * <p>This method scans the entire table and returns a stream of entities. You can specify
         * which attributes to retrieve to reduce data transfer and improve performance.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * List<String> attributes = Arrays.asList("userId", "userName", "email");
         * Stream<User> users = userMapper.scan(attributes);
         * users.forEach(user -> System.out.println(user.getUserName()));
         * }</pre>
         *
         * @param attributesToGet list of attribute names to retrieve; null or empty to get all attributes
         * @return a Stream of entities from the scan operation; fetching or converting items can fail during stream traversal
         * @throws IllegalArgumentException if no item can be read into this mapper's entity class (see {@link Mapper})
         */
        public Stream<T> scan(final List<String> attributesToGet) {
            return dynamoDBExecutor.scan(tableName, attributesToGet, readTargetClass());
        }

        /**
         * Performs a filtered table scan.
         *
         * <p>This method scans the table and applies the specified filter conditions to the results.
         * Note that filtering happens after items are read, so this still consumes read capacity
         * for all scanned items.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.gt("age", 18);
         * Stream<User> adults = userMapper.scan(filter);
         * adults.forEach(System.out::println);
         * }</pre>
         *
         * @param scanFilter map of attribute names to conditions for filtering results, or null for no filter
         * @return a Stream of entities matching the filter conditions; fetching or converting items can fail during stream traversal
         * @throws IllegalArgumentException if no item can be read into this mapper's entity class (see {@link Mapper})
         */
        public Stream<T> scan(final Map<String, Condition> scanFilter) {
            return dynamoDBExecutor.scan(tableName, scanFilter, readTargetClass());
        }

        /**
         * Performs a filtered table scan with attribute projection.
         *
         * <p>This method combines filtering and attribute projection, allowing you to both limit
         * which items are returned and which attributes are included in each item.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * List<String> attributes = Arrays.asList("userId", "userName");
         * Map<String, Condition> filter = Filters.eq("status", "ACTIVE");
         * Stream<User> activeUsers = userMapper.scan(attributes, filter);
         * activeUsers.forEach(System.out::println);
         * }</pre>
         *
         * @param attributesToGet list of attribute names to retrieve; null or empty to get all attributes
         * @param scanFilter map of attribute names to conditions for filtering results, or null for no filter
         * @return a Stream of entities matching the filter with only specified attributes; fetching or converting items can fail during
         *         stream traversal
         * @throws IllegalArgumentException if no item can be read into this mapper's entity class (see {@link Mapper})
         */
        public Stream<T> scan(final List<String> attributesToGet, final Map<String, Condition> scanFilter) {
            return dynamoDBExecutor.scan(tableName, attributesToGet, scanFilter, readTargetClass());
        }

        /**
         * Performs a scan using a fully configured ScanRequest.
         *
         * <p>This method provides full control over the scan operation, including filter expressions,
         * projection expressions, and pagination settings. If the table name is not specified in
         * the request, it will be automatically set to this mapper's table.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * ScanRequest request = ScanRequest.builder()
         *     .filterExpression("age > :minAge")
         *     .expressionAttributeValues(Map.of(":minAge", AttributeValue.builder().n("18").build()))
         *     .projectionExpression("userId, userName, age")
         *     .build();
         * Stream<User> users = userMapper.scan(request);
         * users.forEach(System.out::println);
         * }</pre>
         *
         * @param scanRequest the fully configured scan request
         * @return a Stream of entities from the scan operation; fetching or converting items can fail during stream traversal
         * @throws IllegalArgumentException if {@code scanRequest} is null or specifies a different table than this mapper's table, or no
         *         item can be read into this mapper's entity class (see {@link Mapper})
         */
        public Stream<T> scan(final ScanRequest scanRequest) throws IllegalArgumentException {
            return dynamoDBExecutor.scan(checkScanRequest(scanRequest), readTargetClass());
        }

        /**
         * Builds the mapped DynamoDB request attributes after checking the supplied entities.
         *
         * @throws IllegalArgumentException if {@code entity} is null or one of its primary-key values is missing or is not a supported nonempty
         *         scalar value
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         */
        private Map<String, AttributeValue> createKey(final T entity) throws IllegalArgumentException, RuntimeException {
            N.checkArgNotNull(entity, cs.entity);

            final Map<String, AttributeValue> key = N.newHashMap(keyPropNames.size());

            for (int i = 0, len = keyPropNames.size(); i < len; i++) {
                final String keyPropName = keyPropNames.get(i);
                key.put(keyPropName, toKeyAttributeValue(keyPropName, keyPropInfos.get(i).getPropValue(entity)));
            }

            return key;
        }

        /**
         * Refuses a subclass instance whose class declares a non-ID property mapped to a key attribute name (see
         * {@code checkNoKeyAttributeAlias}); each passing subclass is checked once per mapper.
         *
         * @throws IllegalArgumentException if {@code subclass} has a non-ID property that maps to a key attribute name
         */
        private void checkSubclassKeyAttributes(final Class<?> subclass) throws IllegalArgumentException {
            if (!checkedSubclasses.contains(subclass)) {
                checkNoKeyAttributeAlias(ParserUtil.getBeanInfo(subclass), keyPropInfos, keyPropNames, namingPolicy);
                checkedSubclasses.add(subclass);
            }
        }

        private Map<String, AttributeValue> encodeEntityItem(final T entity) throws IllegalArgumentException, RuntimeException {
            final Map<String, AttributeValue> key = createKey(entity);

            if (entity.getClass() != targetEntityClass) {
                final Map<String, AttributeValue> attrs;

                if (entity instanceof Map || !Beans.isBeanClass(entity.getClass())) {
                    // Not encoded as a bean by toItem (a Map is written by its entries), so no key property is read again.
                    // WHY no key-alias check here: the check reads the subclass's BeanInfo, which does not exist for a Map
                    // subclass that is not an @Entity (ParserUtil.getBeanInfo throws "Not a bean class"), so running it first
                    // refused the very instances this branch is for; and for an @Entity Map subclass its bean properties are
                    // not what is written. An entry named like a key attribute is replaced by the validated key below.
                    attrs = DynamoDBExecutor.toItem(entity, namingPolicy);
                } else {
                    // Subclass instances may declare additional properties beyond targetEntityClass's BeanInfo; one of them
                    // mapped to a key attribute would overwrite the key just validated, so it is refused as in the constructor.
                    checkSubclassKeyAttributes(entity.getClass());

                    // WHY: a copy of toItem's bean branch over the SUBCLASS's BeanInfo that reuses the key values createKey just
                    // read and validated: each key property is read exactly once per put, so a key getter that is not idempotent
                    // (another value, null, or an exception on its second call) cannot change or fail the item. The subclass's
                    // ID properties are other PropInfo instances than keyPropInfos, so they are matched by property name (as
                    // checkNoKeyAttributeAlias does); each takes the validated value at the position and under the attribute
                    // name toItem gives it. It must mirror toItem's bean branch (property order, null skipping, getAttrName
                    // naming, toAttributeValue), or a mapped put would write an item other than toItem(entity) for the same bean.
                    final BeanInfo subclassInfo = ParserUtil.getBeanInfo(entity.getClass());
                    final String keyPropName0 = keyPropInfos.get(0).name;
                    final String keyPropName1 = keyPropInfos.size() == 2 ? keyPropInfos.get(1).name : null;
                    attrs = N.newLinkedHashMap(subclassInfo.propInfoList.size() + keyPropNames.size());

                    for (final PropInfo propInfo : subclassInfo.propInfoList) {
                        if (propInfo.name.equals(keyPropName0)) {
                            attrs.put(getAttrName(propInfo, namingPolicy), key.get(keyPropNames.get(0)));
                        } else if (propInfo.name.equals(keyPropName1)) {
                            attrs.put(getAttrName(propInfo, namingPolicy), key.get(keyPropNames.get(1)));
                        } else {
                            final Object propValue = propInfo.getPropValue(entity);

                            if (propValue != null) {
                                attrs.put(getAttrName(propInfo, namingPolicy), toAttributeValue(propValue));
                            }
                        }
                    }
                }

                // The validated key is always written under the mapper's key attribute names: a no-op for the usual subclass
                // (its ID properties map to those names), an addition when the subclass has no such property or re-maps it.
                for (final String keyPropName : keyPropNames) {
                    attrs.put(keyPropName, key.get(keyPropName));
                }

                return attrs;
            }

            // Same-class fast path: a copy of toItem's bean branch that reuses the key values createKey just read and validated
            // instead of reading the key properties a second time. It must mirror that branch (property order, null skipping,
            // getAttrName naming, toAttributeValue), or a mapped put would write an item other than toItem(entity) for the same bean.
            final Map<String, AttributeValue> attrs = N.newLinkedHashMap(entityInfo.propInfoList.size());
            final PropInfo keyProp0 = keyPropInfos.get(0);
            final PropInfo keyProp1 = keyPropInfos.size() == 2 ? keyPropInfos.get(1) : null;

            for (final PropInfo propInfo : entityInfo.propInfoList) {
                if (propInfo == keyProp0) {
                    attrs.put(keyPropNames.get(0), key.get(keyPropNames.get(0)));
                } else if (propInfo == keyProp1) {
                    attrs.put(keyPropNames.get(1), key.get(keyPropNames.get(1)));
                } else {
                    final Object propValue = propInfo.getPropValue(entity);

                    if (propValue != null) {
                        attrs.put(getAttrName(propInfo, namingPolicy), toAttributeValue(propValue));
                    }
                }
            }

            return attrs;
        }

        /**
         * Builds the non-key attributes for an update request. The key properties are not read here: {@code key} carries the values
         * {@code createKey} read and validated for the same request, so each key property is read once per mapped update.
         *
         * @param entity the entity to update
         * @param key the key {@code createKey(entity)} returned for this request
         * @throws IllegalArgumentException if the entity is null, an attribute value is invalid, or there are no non-key attributes to update
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         */
        private Map<String, AttributeValueUpdate> createUpdateItem(final T entity, final Map<String, AttributeValue> key)
                throws IllegalArgumentException, RuntimeException {
            N.checkArgNotNull(entity, cs.entity);

            final Map<String, AttributeValueUpdate> attributeUpdates;

            if (entity.getClass() == targetEntityClass) {
                // Same-class fast path: a copy of toUpdateItem's bean branch that skips the key properties instead of reading
                // them and removing their entries afterwards (createKey already reads them for the request key). It must mirror
                // that branch (property order, null skipping, getAttrName naming, toAttributeValueUpdate) minus the key
                // attributes, or a mapped update would send other attribute updates than the subclass path below.
                attributeUpdates = N.newLinkedHashMap(entityInfo.propInfoList.size());
                final PropInfo keyProp0 = keyPropInfos.get(0);
                final PropInfo keyProp1 = keyPropInfos.size() == 2 ? keyPropInfos.get(1) : null;

                for (final PropInfo propInfo : entityInfo.propInfoList) {
                    if (propInfo == keyProp0 || propInfo == keyProp1) {
                        continue;
                    }

                    final Object propValue = propInfo.getPropValue(entity);

                    if (propValue == null) {
                        continue;
                    }

                    // No other property maps to a key attribute name: the constructor refuses such a class.
                    attributeUpdates.put(getAttrName(propInfo, namingPolicy), toAttributeValueUpdate(propValue));
                }
            } else {
                if (entity instanceof Map || !Beans.isBeanClass(entity.getClass())) {
                    // Not encoded as a bean by toUpdateItem (a Map is written by its entries), so no key property is read again.
                    // The key-alias check is for bean subclasses only (see encodeEntityItem): it needs the subclass's BeanInfo,
                    // which a Map subclass that is not an @Entity does not have. An entry named like a key attribute is removed
                    // below.
                    attributeUpdates = DynamoDBExecutor.toUpdateItem(entity, namingPolicy);
                } else {
                    checkSubclassKeyAttributes(entity.getClass());

                    // WHY: a copy of toUpdateItem's bean branch over the SUBCLASS's BeanInfo that does not read the key properties
                    // again (createKey read them for the request key), so a key getter that is not idempotent cannot fail or
                    // change the update. The subclass's ID properties are matched by property name, as in encodeEntityItem: one
                    // mapped to its key attribute is left out, one the subclass re-mapped to another attribute name keeps that
                    // attribute with the validated key value. It must mirror toUpdateItem's bean branch (property order, null
                    // skipping, getAttrName naming, toAttributeValueUpdate) minus the key attributes.
                    final BeanInfo subclassInfo = ParserUtil.getBeanInfo(entity.getClass());
                    final String keyPropName0 = keyPropInfos.get(0).name;
                    final String keyPropName1 = keyPropInfos.size() == 2 ? keyPropInfos.get(1).name : null;
                    attributeUpdates = N.newLinkedHashMap(subclassInfo.propInfoList.size());

                    for (final PropInfo propInfo : subclassInfo.propInfoList) {
                        final int keyIndex = propInfo.name.equals(keyPropName0) ? 0 : propInfo.name.equals(keyPropName1) ? 1 : -1;

                        if (keyIndex >= 0) {
                            final String attrName = getAttrName(propInfo, namingPolicy);

                            if (!keyPropNames.contains(attrName)) {
                                attributeUpdates.put(attrName,
                                        AttributeValueUpdate.builder().action(AttributeAction.PUT).value(key.get(keyPropNames.get(keyIndex))).build());
                            }

                            continue;
                        }

                        final Object propValue = propInfo.getPropValue(entity);

                        if (propValue != null) {
                            attributeUpdates.put(getAttrName(propInfo, namingPolicy), toAttributeValueUpdate(propValue));
                        }
                    }
                }

                for (final String keyPropName : keyPropNames) {
                    attributeUpdates.remove(keyPropName);
                }
            }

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

            final List<Map<String, AttributeValue>> keys = new ArrayList<>(entities.size());

            for (final T entity : entities) {
                keys.add(createKey(entity));
            }

            final Map<String, KeysAndAttributes> requestItems = N.newLinkedHashMap(1);
            requestItems.put(tableName, KeysAndAttributes.builder().keys(keys).build());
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

            final List<WriteRequest> keys = new ArrayList<>(entities.size());

            for (final T entity : entities) {
                keys.add(WriteRequest.builder().putRequest(PutRequest.builder().item(encodeEntityItem(entity)).build()).build());
            }

            final Map<String, List<WriteRequest>> requestItems = N.newLinkedHashMap(1);
            requestItems.put(tableName, keys);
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

            final List<WriteRequest> keys = new ArrayList<>(entities.size());

            for (final T entity : entities) {
                keys.add(WriteRequest.builder().deleteRequest(DeleteRequest.builder().key(createKey(entity)).build()).build());
            }

            final Map<String, List<WriteRequest>> requestItems = N.newLinkedHashMap(1);
            requestItems.put(tableName, keys);
            return requestItems;
        }

        /**
         * Checks the request and applies this mapper's table name when none is specified.
         *
         * @throws IllegalArgumentException if the request is null or specifies a table name different from this mapper's table
         */
        private GetItemRequest checkItem(final GetItemRequest item) throws IllegalArgumentException {
            N.checkArgNotNull(item, cs.getItemRequest);

            if (Strings.isEmpty(item.tableName())) {
                return item.copy(builder -> builder.tableName(tableName));
            } else {
                checkTableName(item.tableName());
            }

            return item;
        }

        /**
         * Checks that the request is non-null and that every table it names is this mapper's table. Unlike the
         * single-item requests, a batch request keys its items by table name, so no table name is substituted.
         *
         * @throws IllegalArgumentException if the request is null or names a table different from this mapper's table
         */
        private BatchGetItemRequest checkItem(final BatchGetItemRequest item) throws IllegalArgumentException {
            N.checkArgNotNull(item, cs.batchGetItemRequest);

            if (item.requestItems() != null) {
                for (final String tableNameInRequest : item.requestItems().keySet()) {
                    checkTableName(tableNameInRequest);
                }
            }

            return item;

        }

        /**
         * Checks that the request is non-null and that every table it names is this mapper's table. Unlike the
         * single-item requests, a batch request keys its items by table name, so no table name is substituted.
         *
         * @throws IllegalArgumentException if the request is null or names a table different from this mapper's table
         */
        private BatchWriteItemRequest checkItem(final BatchWriteItemRequest item) throws IllegalArgumentException {
            N.checkArgNotNull(item, cs.batchWriteItemRequest);

            if (item.requestItems() != null) {
                for (final String tableNameInRequest : item.requestItems().keySet()) {
                    checkTableName(tableNameInRequest);
                }
            }

            return item;
        }

        /**
         * Checks the request and applies this mapper's table name when none is specified.
         *
         * @throws IllegalArgumentException if the request is null or specifies a table name different from this mapper's table
         */
        private PutItemRequest checkItem(final PutItemRequest item) throws IllegalArgumentException {
            N.checkArgNotNull(item, cs.putItemRequest);

            if (Strings.isEmpty(item.tableName())) {
                return item.copy(builder -> builder.tableName(tableName));
            } else {
                checkTableName(item.tableName());
            }

            return item;
        }

        /**
         * Checks the request and applies this mapper's table name when none is specified.
         *
         * @throws IllegalArgumentException if the request is null or specifies a table name different from this mapper's table
         */
        private UpdateItemRequest checkItem(final UpdateItemRequest item) throws IllegalArgumentException {
            N.checkArgNotNull(item, cs.updateItemRequest);

            if (Strings.isEmpty(item.tableName())) {
                return item.copy(builder -> builder.tableName(tableName));
            } else {
                checkTableName(item.tableName());
            }

            return item;
        }

        /**
         * Checks the request and applies this mapper's table name when none is specified.
         *
         * @throws IllegalArgumentException if the request is null or specifies a table name different from this mapper's table
         */
        private DeleteItemRequest checkItem(final DeleteItemRequest item) throws IllegalArgumentException {
            N.checkArgNotNull(item, cs.deleteItemRequest);

            if (Strings.isEmpty(item.tableName())) {
                return item.copy(builder -> builder.tableName(tableName));
            } else {
                checkTableName(item.tableName());
            }

            return item;
        }

        /**
         * Checks the request and applies this mapper's table name when none is specified.
         *
         * @throws IllegalArgumentException if the request is null or specifies a table name different from this mapper's table
         */
        private QueryRequest checkQueryRequest(final QueryRequest queryRequest) throws IllegalArgumentException {
            N.checkArgNotNull(queryRequest, cs.queryRequest);

            if (Strings.isEmpty(queryRequest.tableName())) {
                return queryRequest.copy(builder -> builder.tableName(tableName));
            } else {
                checkTableName(queryRequest.tableName());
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

            if (Strings.isEmpty(scanRequest.tableName())) {
                return scanRequest.copy(builder -> builder.tableName(tableName));
            } else {
                checkTableName(scanRequest.tableName());
            }

            return scanRequest;
        }

        /**
         * Checks that a request targets this mapper's table.
         *
         * @throws IllegalArgumentException if {@code tableNameInRequest} differs from this mapper's table name
         */
        private void checkTableName(final String tableNameInRequest) throws IllegalArgumentException {
            if (!tableName.equals(tableNameInRequest)) {
                throw new IllegalArgumentException("Table name mismatch: request has '" + tableNameInRequest + "' but mapper expects '" + tableName + "'");
            }
        }
    }

    /**
     * Utility class providing static factory methods for creating DynamoDB filter conditions.
     *
     * <p>This class offers a convenient API for building scan and query filters without directly
     * constructing Condition objects. All methods return Map objects that can be used directly
     * with scan operations or combined using the ConditionBuilder.</p>
     *
     * <p>The class provides static factory methods for all DynamoDB comparison operators including
     * equality, range comparisons, null checks, and string operations, plus a {@link #builder()}
     * method that returns a fluent {@link ConditionBuilder} for composing compound filters.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Simple equality filter
     * Map<String, Condition> filter = Filters.eq("status", "ACTIVE");
     *
     * // Range filter
     * Map<String, Condition> ageFilter = Filters.bt("age", 18, 65);
     *
     * // Complex filter using builder
     * Map<String, Condition> complexFilter = Filters.builder()
     *     .eq("status", "ACTIVE")
     *     .gt("age", 18)
     *     .contains("email", "@example.com")
     *     .build();
     * }</pre>
     *
     * @author haiyangli
     * @since 1.0
     */
    public static final class Filters {
        private Filters() {
            // singleton for Utility class
        }

        private static Map<String, Condition> singleConditionMap(final String attrName, final Condition condition) {
            final Map<String, Condition> result = N.newLinkedHashMap(1);
            result.put(attrName, condition);
            return result;
        }

        /**
         * Creates an equality condition filter.
         *
         * <p>This filter matches items where the specified attribute equals the given value.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.eq("userId", "12345"); // {userId -> EQ "12345"}, size 1
         * }</pre>
         *
         * @param attrName the name of the attribute to compare
         * @param attrValue the value to compare against
         * @return a map containing the equality condition
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or if a value being converted is {@code Float.NaN},
         *         {@code Double.NaN}, or a floating-point infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public static Map<String, Condition> eq(final String attrName, final Object attrValue) throws IllegalArgumentException, RuntimeException {
            N.checkArgNotEmpty(attrName, cs.attrName);

            return singleConditionMap(attrName,
                    Condition.builder().comparisonOperator(ComparisonOperator.EQ).attributeValueList(toAttributeValue(attrValue)).build());
        }

        /**
         * Creates a not-equal condition filter.
         *
         * <p>This filter matches items where the specified attribute does not equal the given value.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.ne("status", "DELETED"); // {status -> NE "DELETED"}, size 1
         * }</pre>
         *
         * @param attrName the name of the attribute to compare
         * @param attrValue the value to compare against
         * @return a map containing the not-equal condition
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or if a value being converted is {@code Float.NaN},
         *         {@code Double.NaN}, or a floating-point infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public static Map<String, Condition> ne(final String attrName, final Object attrValue) throws IllegalArgumentException, RuntimeException {
            N.checkArgNotEmpty(attrName, cs.attrName);

            return singleConditionMap(attrName,
                    Condition.builder().comparisonOperator(ComparisonOperator.NE).attributeValueList(toAttributeValue(attrValue)).build());
        }

        /**
         * Creates a greater-than condition filter.
         *
         * <p>This filter matches items where the specified attribute is greater than the given value.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.gt("age", 18); // {age -> GT "18"}, size 1
         * }</pre>
         *
         * @param attrName the name of the attribute to compare
         * @param attrValue the value to compare against
         * @return a map containing the greater-than condition
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or if a value being converted is {@code Float.NaN},
         *         {@code Double.NaN}, or a floating-point infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public static Map<String, Condition> gt(final String attrName, final Object attrValue) throws IllegalArgumentException, RuntimeException {
            N.checkArgNotEmpty(attrName, cs.attrName);

            return singleConditionMap(attrName,
                    Condition.builder().comparisonOperator(ComparisonOperator.GT).attributeValueList(toAttributeValue(attrValue)).build());
        }

        /**
         * Creates a greater-than-or-equal condition filter.
         *
         * <p>This filter matches items where the specified attribute is greater than or equal to the given value.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.ge("score", 60); // {score -> GE "60"}, size 1
         * }</pre>
         *
         * @param attrName the name of the attribute to compare
         * @param attrValue the value to compare against
         * @return a map containing the greater-than-or-equal condition
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or if a value being converted is {@code Float.NaN},
         *         {@code Double.NaN}, or a floating-point infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public static Map<String, Condition> ge(final String attrName, final Object attrValue) throws IllegalArgumentException, RuntimeException {
            N.checkArgNotEmpty(attrName, cs.attrName);

            return singleConditionMap(attrName,
                    Condition.builder().comparisonOperator(ComparisonOperator.GE).attributeValueList(toAttributeValue(attrValue)).build());
        }

        /**
         * Creates a less-than condition filter.
         *
         * <p>This filter matches items where the specified attribute is less than the given value.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.lt("price", 100.00); // {price -> LT "100.0"}, size 1
         * }</pre>
         *
         * @param attrName the name of the attribute to compare
         * @param attrValue the value to compare against
         * @return a map containing the less-than condition
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or if a value being converted is {@code Float.NaN},
         *         {@code Double.NaN}, or a floating-point infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public static Map<String, Condition> lt(final String attrName, final Object attrValue) throws IllegalArgumentException, RuntimeException {
            N.checkArgNotEmpty(attrName, cs.attrName);

            return singleConditionMap(attrName,
                    Condition.builder().comparisonOperator(ComparisonOperator.LT).attributeValueList(toAttributeValue(attrValue)).build());
        }

        /**
         * Creates a less-than-or-equal condition filter.
         *
         * <p>This filter matches items where the specified attribute is less than or equal to the given value.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.le("quantity", 10); // {quantity -> LE "10"}, size 1
         * }</pre>
         *
         * @param attrName the name of the attribute to compare
         * @param attrValue the value to compare against
         * @return a map containing the less-than-or-equal condition
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or if a value being converted is {@code Float.NaN},
         *         {@code Double.NaN}, or a floating-point infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public static Map<String, Condition> le(final String attrName, final Object attrValue) throws IllegalArgumentException, RuntimeException {
            N.checkArgNotEmpty(attrName, cs.attrName);

            return singleConditionMap(attrName,
                    Condition.builder().comparisonOperator(ComparisonOperator.LE).attributeValueList(toAttributeValue(attrValue)).build());
        }

        /**
         * Creates a between condition filter for range queries.
         *
         * <p>This filter matches items where the specified attribute value is between the min and max values, inclusive.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.bt("age", 18, 65); // {age -> BETWEEN ["18","65"]}, size 1
         * }</pre>
         *
         * @param attrName the name of the attribute to compare
         * @param minAttrValue the minimum value (inclusive)
         * @param maxAttrValue the maximum value (inclusive)
         * @return a map containing the between condition
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or if a value being converted is {@code Float.NaN},
         *         {@code Double.NaN}, or a floating-point infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public static Map<String, Condition> bt(final String attrName, final Object minAttrValue, final Object maxAttrValue)
                throws IllegalArgumentException, RuntimeException {
            N.checkArgNotEmpty(attrName, cs.attrName);

            return singleConditionMap(attrName,
                    Condition.builder()
                            .comparisonOperator(ComparisonOperator.BETWEEN)
                            .attributeValueList(toAttributeValue(minAttrValue), toAttributeValue(maxAttrValue))
                            .build());
        }

        /**
         * Creates a null check condition filter.
         *
         * <p>This filter matches items where the specified attribute does not exist. Note that the
         * legacy {@code NULL} comparison operator tests attribute <i>nonexistence</i> only: an
         * attribute whose value is the DynamoDB {@code NULL} data type still <i>exists</i>, so it is
         * NOT matched by this filter.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.isNull("deletedAt"); // {deletedAt -> NULL}, size 1
         * }</pre>
         *
         * @param attrName the name of the attribute to check
         * @return a map containing the null condition
         * @throws IllegalArgumentException if {@code attrName} is null or empty
         */
        public static Map<String, Condition> isNull(final String attrName) throws IllegalArgumentException {
            N.checkArgNotEmpty(attrName, cs.attrName);

            return singleConditionMap(attrName, Condition.builder().comparisonOperator(ComparisonOperator.NULL).build());
        }

        /**
         * Creates a not-null check condition filter.
         *
         * <p>This filter matches items where the specified attribute exists. Note that the legacy
         * {@code NOT_NULL} comparison operator tests attribute <i>existence</i> only: an attribute
         * whose value is the DynamoDB {@code NULL} data type still <i>exists</i>, so it IS matched
         * by this filter.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.notNull("email"); // {email -> NOT_NULL}, size 1
         * }</pre>
         *
         * @param attrName the name of the attribute to check
         * @return a map containing the not-null condition
         * @throws IllegalArgumentException if {@code attrName} is null or empty
         */
        public static Map<String, Condition> notNull(final String attrName) throws IllegalArgumentException {
            N.checkArgNotEmpty(attrName, cs.attrName);

            return singleConditionMap(attrName, Condition.builder().comparisonOperator(ComparisonOperator.NOT_NULL).build());
        }

        /**
         * Creates a contains condition filter for substring matching.
         *
         * <p>This filter matches items where the specified attribute contains the given value as a substring.
         * For set attributes, it checks if the set contains the specified value.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.contains("description", "important"); // {description -> CONTAINS "important"}, size 1
         * }</pre>
         *
         * @param attrName the name of the attribute to search in
         * @param attrValue the value to search for
         * @return a map containing the contains condition
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or if a value being converted is {@code Float.NaN},
         *         {@code Double.NaN}, or a floating-point infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public static Map<String, Condition> contains(final String attrName, final Object attrValue) throws IllegalArgumentException, RuntimeException {
            N.checkArgNotEmpty(attrName, cs.attrName);

            return singleConditionMap(attrName,
                    Condition.builder().comparisonOperator(ComparisonOperator.CONTAINS).attributeValueList(toAttributeValue(attrValue)).build());
        }

        /**
         * Creates a not-contains condition filter.
         *
         * <p>This filter matches items where the specified attribute does not contain the given value.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.notContains("tags", "deprecated"); // {tags -> NOT_CONTAINS "deprecated"}, size 1
         * }</pre>
         *
         * @param attrName the name of the attribute to search in
         * @param attrValue the value that should not be present
         * @return a map containing the not-contains condition
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or if a value being converted is {@code Float.NaN},
         *         {@code Double.NaN}, or a floating-point infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public static Map<String, Condition> notContains(final String attrName, final Object attrValue) throws IllegalArgumentException, RuntimeException {
            N.checkArgNotEmpty(attrName, cs.attrName);

            return singleConditionMap(attrName,
                    Condition.builder().comparisonOperator(ComparisonOperator.NOT_CONTAINS).attributeValueList(toAttributeValue(attrValue)).build());
        }

        /**
         * Creates a begins-with condition filter for prefix matching.
         *
         * <p>This filter matches items where the specified String or Binary attribute begins with the given prefix.
         * Binary prefixes may be supplied as {@code byte[]} or {@link ByteBuffer} values.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.beginsWith("email", "admin@"); // {email -> BEGINS_WITH "admin@"}, size 1
         * }</pre>
         *
         * @param attrName the name of the String or Binary attribute to check
         * @param attrValue the String or Binary prefix to match
         * @return a map containing the begins-with condition
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or if a value being converted is {@code Float.NaN},
         *         {@code Double.NaN}, or a floating-point infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public static Map<String, Condition> beginsWith(final String attrName, final Object attrValue) throws IllegalArgumentException, RuntimeException {
            N.checkArgNotEmpty(attrName, cs.attrName);

            return singleConditionMap(attrName,
                    Condition.builder().comparisonOperator(ComparisonOperator.BEGINS_WITH).attributeValueList(toAttributeValue(attrValue)).build());
        }

        /**
         * Creates an IN condition filter with variable arguments.
         *
         * <p>This filter matches items where the specified attribute's value is one of the provided values.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.in("status", "ACTIVE", "PENDING", "PROCESSING"); // {status -> IN ["ACTIVE","PENDING","PROCESSING"]}, size 1
         * }</pre>
         *
         * @param attrName the name of the attribute to check
         * @param attrValues the values to match against
         * @return a map containing the IN condition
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
         * Creates an IN condition filter with a collection of values.
         *
         * <p>This filter matches items where the specified attribute's value is one of the values in the collection.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * List<String> validStatuses = Arrays.asList("ACTIVE", "PENDING", "PROCESSING");
         * Map<String, Condition> filter = Filters.in("status", validStatuses); // {status -> IN ["ACTIVE","PENDING","PROCESSING"]}, size 1
         *
         * Filters.in("status", List.of()); // throws IllegalArgumentException (an IN list needs at least one value)
         * }</pre>
         *
         * @param attrName the name of the attribute to check
         * @param attrValues collection of values to match against
         * @return a map containing the IN condition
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
         * Adds an IN condition for the specified attribute to the given condition map.
         *
         * @param output the condition map to add the IN condition to
         * @param attrName the name of the attribute to check
         * @param attrValues the values to match against
         * @throws IllegalArgumentException if {@code attrName} or {@code attrValues} is null or empty, or if a value being converted is
         *         {@code Float.NaN}, {@code Double.NaN}, or a floating-point infinity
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

            final Condition cond = Condition.builder().comparisonOperator(ComparisonOperator.IN).attributeValueList(attributeValueList).build();

            output.put(attrName, cond);
        }

        /**
         * Adds an IN condition for the specified attribute to the given condition map.
         *
         * @param output the condition map to add the IN condition to
         * @param attrName the name of the attribute to check
         * @param attrValues collection of values to match against
         * @throws IllegalArgumentException if {@code attrName} or {@code attrValues} is null or empty, or if a value being converted is
         *         {@code Float.NaN}, {@code Double.NaN}, or a floating-point infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        static void in(final Map<String, Condition> output, final String attrName, final Collection<?> attrValues)
                throws IllegalArgumentException, RuntimeException {
            N.checkArgNotEmpty(attrName, cs.attrName);
            N.checkArgNotEmpty(attrValues, cs.attrValues);

            final AttributeValue[] attributeValueList = new AttributeValue[attrValues.size()];

            int i = 0;
            for (final Object attrValue : attrValues) {
                attributeValueList[i++] = toAttributeValue(attrValue);
            }

            final Condition cond = Condition.builder().comparisonOperator(ComparisonOperator.IN).attributeValueList(attributeValueList).build();

            output.put(attrName, cond);
        }

        /**
         * Creates a new ConditionBuilder for constructing complex filter conditions.
         *
         * <p>The builder allows chaining multiple conditions together to create compound filters
         * for scan and query operations.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> filter = Filters.builder()
         *     .eq("status", "ACTIVE")
         *     .gt("age", 18)
         *     .le("age", 65)
         *     .notNull("email")
         *     .build();                                  // 3 conditions: status, age (le overwrites gt), email
         * }</pre>
         *
         * @return a new ConditionBuilder instance
         */
        public static ConditionBuilder builder() {
            return new ConditionBuilder();
        }
    }

    /**
     * A builder class for constructing complex DynamoDB filter conditions using a fluent API.
     *
     * <p>This builder allows chaining multiple condition methods to create compound filters
     * for scan and query operations. Each method adds a condition for a specific attribute,
     * and the build() method returns the complete filter as a Map.</p>
     *
     * <p>The builder follows the builder pattern and provides a more readable way to construct
     * complex filters compared to manually creating and combining Condition objects.</p>
     *
     * <p><b>Thread Safety:</b> This builder is NOT thread-safe and should not be shared between threads.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, Condition> complexFilter = Filters.builder()
     *     .eq("status", "ACTIVE")
     *     .bt("age", 25, 65)
     *     .contains("skills", "Java")
     *     .notNull("email")
     *     .in("department", "Engineering", "Research", "Development")
     *     .build();                                  // 5 conditions, one per distinct attribute
     *
     * // Use with a mapper
     * Stream<Employee> employees = mapper.scan(complexFilter);
     * employees.forEach(System.out::println);
     * }</pre>
     *
     * @author haiyangli
     * @since 1.0
     */
    public static final class ConditionBuilder {
        private Map<String, Condition> condMap;

        /**
         * Checks that this builder still owns its condition map.
         *
         * @throws NullPointerException if {@link #build()} has already detached the map
         */
        private void assertNotBuilt() throws NullPointerException {
            Objects.requireNonNull(condMap, "This condition builder has already been built");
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
         * Map<String, Condition> cond = ConditionBuilder.create()
         *     .eq("status", "active")
         *     .gt("age", 18)
         *     .build();                                  // 2 conditions: EQ status, GT age
         *
         * // Prefer Filters.builder() (this factory is deprecated)
         * Map<String, Condition> same = Filters.builder().eq("status", "active").build();
         *
         * // build() empties the builder; a second build() returns null
         * ConditionBuilder b = ConditionBuilder.create().eq("x", 1);
         * Map<String, Condition> first = b.build();      // non-null, size 1
         * Map<String, Condition> second = b.build();     // returns null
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
         * Adds an equality condition to the filter.
         *
         * <p>The condition will match items where the specified attribute equals the given value.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * builder.eq("userId", "12345"); // adds {userId -> EQ "12345"}; returns this builder
         * }</pre>
         *
         * @param attrName the name of the attribute to compare
         * @param attrValue the value to compare against
         * @return this builder instance for method chaining
         * @throws NullPointerException if {@link #build()} has already detached this builder's condition map
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or a condition value is a floating-point NaN or infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public ConditionBuilder eq(final String attrName, final Object attrValue) throws NullPointerException, IllegalArgumentException, RuntimeException {
            assertNotBuilt();
            N.checkArgNotEmpty(attrName, cs.attrName);

            condMap.put(attrName, Condition.builder().comparisonOperator(ComparisonOperator.EQ).attributeValueList(toAttributeValue(attrValue)).build());

            return this;
        }

        /**
         * Adds a not-equal condition to the filter.
         *
         * <p>The condition will match items where the specified attribute does not equal the given value.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * builder.ne("status", "DELETED"); // adds {status -> NE "DELETED"}; returns this builder
         * }</pre>
         *
         * @param attrName the name of the attribute to compare
         * @param attrValue the value to compare against
         * @return this builder instance for method chaining
         * @throws NullPointerException if {@link #build()} has already detached this builder's condition map
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or a condition value is a floating-point NaN or infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public ConditionBuilder ne(final String attrName, final Object attrValue) throws NullPointerException, IllegalArgumentException, RuntimeException {
            assertNotBuilt();
            N.checkArgNotEmpty(attrName, cs.attrName);

            condMap.put(attrName, Condition.builder().comparisonOperator(ComparisonOperator.NE).attributeValueList(toAttributeValue(attrValue)).build());

            return this;
        }

        /**
         * Adds a greater-than condition to the filter.
         *
         * <p>The condition will match items where the specified attribute is greater than the given value.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * builder.gt("age", 18); // adds {age -> GT "18"}; returns this builder
         * }</pre>
         *
         * @param attrName the name of the attribute to compare
         * @param attrValue the value to compare against
         * @return this builder instance for method chaining
         * @throws NullPointerException if {@link #build()} has already detached this builder's condition map
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or a condition value is a floating-point NaN or infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public ConditionBuilder gt(final String attrName, final Object attrValue) throws NullPointerException, IllegalArgumentException, RuntimeException {
            assertNotBuilt();
            N.checkArgNotEmpty(attrName, cs.attrName);

            condMap.put(attrName, Condition.builder().comparisonOperator(ComparisonOperator.GT).attributeValueList(toAttributeValue(attrValue)).build());

            return this;
        }

        /**
         * Adds a greater-than-or-equal condition to the filter.
         *
         * <p>The condition will match items where the specified attribute is greater than or equal to the given value.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * builder.ge("score", 60); // adds {score -> GE "60"}; returns this builder
         * }</pre>
         *
         * @param attrName the name of the attribute to compare
         * @param attrValue the value to compare against
         * @return this builder instance for method chaining
         * @throws NullPointerException if {@link #build()} has already detached this builder's condition map
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or a condition value is a floating-point NaN or infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public ConditionBuilder ge(final String attrName, final Object attrValue) throws NullPointerException, IllegalArgumentException, RuntimeException {
            assertNotBuilt();
            N.checkArgNotEmpty(attrName, cs.attrName);

            condMap.put(attrName, Condition.builder().comparisonOperator(ComparisonOperator.GE).attributeValueList(toAttributeValue(attrValue)).build());

            return this;
        }

        /**
         * Adds a less-than condition to the filter.
         *
         * <p>The condition will match items where the specified attribute is less than the given value.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * builder.lt("price", 100.00); // adds {price -> LT "100.0"}; returns this builder
         * }</pre>
         *
         * @param attrName the name of the attribute to compare
         * @param attrValue the value to compare against
         * @return this builder instance for method chaining
         * @throws NullPointerException if {@link #build()} has already detached this builder's condition map
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or a condition value is a floating-point NaN or infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public ConditionBuilder lt(final String attrName, final Object attrValue) throws NullPointerException, IllegalArgumentException, RuntimeException {
            assertNotBuilt();
            N.checkArgNotEmpty(attrName, cs.attrName);

            condMap.put(attrName, Condition.builder().comparisonOperator(ComparisonOperator.LT).attributeValueList(toAttributeValue(attrValue)).build());

            return this;
        }

        /**
         * Adds a less-than-or-equal condition to the filter.
         *
         * <p>The condition will match items where the specified attribute is less than or equal to the given value.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * builder.le("quantity", 10); // adds {quantity -> LE "10"}; returns this builder
         * }</pre>
         *
         * @param attrName the name of the attribute to compare
         * @param attrValue the value to compare against
         * @return this builder instance for method chaining
         * @throws NullPointerException if {@link #build()} has already detached this builder's condition map
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or a condition value is a floating-point NaN or infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public ConditionBuilder le(final String attrName, final Object attrValue) throws NullPointerException, IllegalArgumentException, RuntimeException {
            assertNotBuilt();
            N.checkArgNotEmpty(attrName, cs.attrName);

            condMap.put(attrName, Condition.builder().comparisonOperator(ComparisonOperator.LE).attributeValueList(toAttributeValue(attrValue)).build());

            return this;
        }

        /**
         * Adds a between condition to the filter for range queries.
         *
         * <p>The condition will match items where the specified attribute value is between
         * the min and max values, inclusive.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * builder.bt("age", 18, 65); // adds {age -> BETWEEN ["18","65"]}; returns this builder
         * }</pre>
         *
         * @param attrName the name of the attribute to compare
         * @param minAttrValue the minimum value (inclusive)
         * @param maxAttrValue the maximum value (inclusive)
         * @return this builder instance for method chaining
         * @throws NullPointerException if {@link #build()} has already detached this builder's condition map
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or a condition value is a floating-point NaN or infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public ConditionBuilder bt(final String attrName, final Object minAttrValue, final Object maxAttrValue)
                throws NullPointerException, IllegalArgumentException, RuntimeException {
            assertNotBuilt();
            N.checkArgNotEmpty(attrName, cs.attrName);

            condMap.put(attrName,
                    Condition.builder()
                            .comparisonOperator(ComparisonOperator.BETWEEN)
                            .attributeValueList(toAttributeValue(minAttrValue), toAttributeValue(maxAttrValue))
                            .build());

            return this;
        }

        /**
         * Adds a null check condition to the filter.
         *
         * <p>The condition will match items where the specified attribute does not exist. Note that
         * the legacy {@code NULL} comparison operator tests attribute <i>nonexistence</i> only: an
         * attribute whose value is the DynamoDB {@code NULL} data type still <i>exists</i>, so it is
         * NOT matched by this condition.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * builder.isNull("deletedAt"); // adds {deletedAt -> NULL}; returns this builder
         * }</pre>
         *
         * @param attrName the name of the attribute to check
         * @return this builder instance for method chaining
         * @throws NullPointerException if {@link #build()} has already detached this builder's condition map
         * @throws IllegalArgumentException if {@code attrName} is null or empty
         */
        public ConditionBuilder isNull(final String attrName) throws NullPointerException, IllegalArgumentException {
            assertNotBuilt();
            N.checkArgNotEmpty(attrName, cs.attrName);

            condMap.put(attrName, Condition.builder().comparisonOperator(ComparisonOperator.NULL).build());

            return this;
        }

        /**
         * Adds a not-null check condition to the filter.
         *
         * <p>The condition will match items where the specified attribute exists. Note that the
         * legacy {@code NOT_NULL} comparison operator tests attribute <i>existence</i> only: an
         * attribute whose value is the DynamoDB {@code NULL} data type still <i>exists</i>, so it
         * IS matched by this condition.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * builder.notNull("email"); // adds {email -> NOT_NULL}; returns this builder
         * }</pre>
         *
         * @param attrName the name of the attribute to check
         * @return this builder instance for method chaining
         * @throws NullPointerException if {@link #build()} has already detached this builder's condition map
         * @throws IllegalArgumentException if {@code attrName} is null or empty
         */
        public ConditionBuilder notNull(final String attrName) throws NullPointerException, IllegalArgumentException {
            assertNotBuilt();
            N.checkArgNotEmpty(attrName, cs.attrName);

            condMap.put(attrName, Condition.builder().comparisonOperator(ComparisonOperator.NOT_NULL).build());

            return this;
        }

        /**
         * Adds a contains condition to the filter for substring matching.
         *
         * <p>The condition will match items where the specified attribute contains the given value as a substring.
         * For set attributes, it checks if the set contains the specified value.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * builder.contains("description", "important"); // adds {description -> CONTAINS "important"}; returns this builder
         * }</pre>
         *
         * @param attrName the name of the attribute to search in
         * @param attrValue the value to search for
         * @return this builder instance for method chaining
         * @throws NullPointerException if {@link #build()} has already detached this builder's condition map
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or a condition value is a floating-point NaN or infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public ConditionBuilder contains(final String attrName, final Object attrValue)
                throws NullPointerException, IllegalArgumentException, RuntimeException {
            assertNotBuilt();
            N.checkArgNotEmpty(attrName, cs.attrName);

            condMap.put(attrName, Condition.builder().comparisonOperator(ComparisonOperator.CONTAINS).attributeValueList(toAttributeValue(attrValue)).build());

            return this;
        }

        /**
         * Adds a not-contains condition to the filter.
         *
         * <p>The condition will match items where the specified attribute does not contain the given value.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * builder.notContains("tags", "deprecated"); // adds {tags -> NOT_CONTAINS "deprecated"}; returns this builder
         * }</pre>
         *
         * @param attrName the name of the attribute to search in
         * @param attrValue the value that should not be present
         * @return this builder instance for method chaining
         * @throws NullPointerException if {@link #build()} has already detached this builder's condition map
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or a condition value is a floating-point NaN or infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public ConditionBuilder notContains(final String attrName, final Object attrValue)
                throws NullPointerException, IllegalArgumentException, RuntimeException {
            assertNotBuilt();
            N.checkArgNotEmpty(attrName, cs.attrName);

            condMap.put(attrName,
                    Condition.builder().comparisonOperator(ComparisonOperator.NOT_CONTAINS).attributeValueList(toAttributeValue(attrValue)).build());

            return this;
        }

        /**
         * Adds a begins-with condition to the filter for prefix matching.
         *
         * <p>The condition will match items where the specified String or Binary attribute begins with the given prefix.
         * Binary prefixes may be supplied as {@code byte[]} or {@link ByteBuffer} values.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * builder.beginsWith("email", "admin@"); // adds {email -> BEGINS_WITH "admin@"}; returns this builder
         * }</pre>
         *
         * @param attrName the name of the String or Binary attribute to check
         * @param attrValue the String or Binary prefix to match
         * @return this builder instance for method chaining
         * @throws NullPointerException if {@link #build()} has already detached this builder's condition map
         * @throws IllegalArgumentException if {@code attrName} is null or empty, or a condition value is a floating-point NaN or infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public ConditionBuilder beginsWith(final String attrName, final Object attrValue)
                throws NullPointerException, IllegalArgumentException, RuntimeException {
            assertNotBuilt();
            N.checkArgNotEmpty(attrName, cs.attrName);

            condMap.put(attrName,
                    Condition.builder().comparisonOperator(ComparisonOperator.BEGINS_WITH).attributeValueList(toAttributeValue(attrValue)).build());

            return this;
        }

        /**
         * Adds an IN condition to the filter with variable arguments.
         *
         * <p>The condition will match items where the specified attribute's value is one of the provided values.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * builder.in("status", "ACTIVE", "PENDING", "PROCESSING"); // adds {status -> IN ["ACTIVE","PENDING","PROCESSING"]}; returns this builder
         * }</pre>
         *
         * @param attrName the name of the attribute to check
         * @param attrValues the values to match against
         * @return this builder instance for method chaining
         * @throws NullPointerException if {@link #build()} has already detached this builder's condition map
         * @throws IllegalArgumentException if {@code attrName} or {@code attrValues} is null or empty, or a condition value is a floating-point
         *         NaN or infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public ConditionBuilder in(final String attrName, final Object... attrValues) throws NullPointerException, IllegalArgumentException, RuntimeException {
            assertNotBuilt();
            Filters.in(condMap, attrName, attrValues);

            return this;
        }

        /**
         * Adds an IN condition to the filter with a collection of values.
         *
         * <p>The condition will match items where the specified attribute's value is one of the values in the collection.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * List<String> validStatuses = Arrays.asList("ACTIVE", "PENDING", "PROCESSING");
         * builder.in("status", validStatuses); // adds {status -> IN ["ACTIVE","PENDING","PROCESSING"]}; returns this builder
         * }</pre>
         *
         * @param attrName the name of the attribute to check
         * @param attrValues collection of values to match against
         * @return this builder instance for method chaining
         * @throws NullPointerException if {@link #build()} has already detached this builder's condition map
         * @throws IllegalArgumentException if {@code attrName} or {@code attrValues} is null or empty, or a condition value is a floating-point
         *         NaN or infinity
         * @throws RuntimeException if a value converter or an entity property accessor fails while encoding an attribute value
         */
        public ConditionBuilder in(final String attrName, final Collection<?> attrValues)
                throws NullPointerException, IllegalArgumentException, RuntimeException {
            assertNotBuilt();
            Filters.in(condMap, attrName, attrValues);

            return this;
        }

        /**
         * Builds the final filter condition map.
         *
         * <p>Returns a map containing all the conditions added to this builder.
         * After calling this method, the builder cannot be reused.</p>
         *
         * <p>The map is a mutable {@link LinkedHashMap} that iterates in the order the attributes were first added; adding
         * a second condition for an attribute replaces its condition but keeps its position.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * ConditionBuilder builder = Filters.builder().eq("status", "ACTIVE").gt("age", 18);
         * Map<String, Condition> filter = builder.build(); // the accumulated conditions, size 2
         * Map<String, Condition> again = builder.build();  // returns null (builder already consumed)
         * }</pre>
         *
         * @return a map containing all the conditions built by this builder, or {@code null} if {@code build()} was already called
         */
        public Map<String, Condition> build() {
            final Map<String, Condition> result = condMap;

            condMap = null;

            return result;
        }
    }
}
