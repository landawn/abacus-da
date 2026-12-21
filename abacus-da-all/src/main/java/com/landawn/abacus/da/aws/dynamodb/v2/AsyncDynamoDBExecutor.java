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

import static com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.batchDeletes;
import static com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.batchKeys;
import static com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.batchPuts;
import static com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.createRowMapper;
import static com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.forTable;
import static com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.readRow;
import static com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntities;
import static com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;

import com.landawn.abacus.da.cs;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBExecutorBase;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.ExceptionUtil;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.function.Function;
import com.landawn.abacus.util.stream.Stream;

import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeAction;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.AttributeValueUpdate;
import software.amazon.awssdk.services.dynamodb.model.BatchGetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemResponse;
import software.amazon.awssdk.services.dynamodb.model.Condition;
import software.amazon.awssdk.services.dynamodb.model.DeleteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.DeleteItemResponse;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.KeysAndAttributes;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.PutItemResponse;
import software.amazon.awssdk.services.dynamodb.model.QueryRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;
import software.amazon.awssdk.services.dynamodb.model.ScanRequest;
import software.amazon.awssdk.services.dynamodb.model.ScanResponse;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemResponse;
import software.amazon.awssdk.services.dynamodb.model.WriteRequest;

/**
 * Executes DynamoDB operations with an AWS SDK v2 {@link DynamoDbAsyncClient}.
 *
 * <p>Single-item and batch operations return {@link CompletableFuture} results. To retry unprocessed
 * reads, use the underlying client to obtain the unprocessed keys. Keep each batch within the
 * service limits of 25 writes or 100 reads.</p>
 *
 * <p>{@code list} and {@code query} decode each page as it arrives. A nonempty
 * {@code exclusiveStartKey} requests a single page. {@code stream} and {@code scan} return a future
 * holding a lazy stream. They start at the supplied key and follow continuation keys until the stream
 * ends. The thread consuming the stream blocks while each page is fetched.</p>
 *
 * <h2>Completion threads</h2>
 * <p>Single-item and batch CRUD futures, as well as single-page {@code list}/{@code query} calls (those
 * carrying a non-empty {@code exclusiveStartKey}), are completed on whatever thread the underlying
 * {@link DynamoDbAsyncClient} dispatches its asynchronous responses on: by default the SDK's
 * future-completion thread pool ({@code sdk-async-response-*} threads), or the executor configured via
 * {@code DynamoDbAsyncClientBuilder.asyncConfiguration(...)}. Auto-paginating {@code list}/{@code query}
 * calls (without an {@code exclusiveStartKey}) instead run their page callbacks and deliver their result
 * on the {@code pageExecutor} supplied to {@link #AsyncDynamoDBExecutor(DynamoDbAsyncClient, Executor)},
 * or by default {@code CompletableFuture}'s default asynchronous executor (the common
 * {@code ForkJoinPool}, or a new thread for every task when the common pool's parallelism is below two,
 * which is the default on a host with one or two available processors). A failed page request of
 * {@code list}/{@code query} is the exception: it fails the returned future on the SDK's response thread,
 * as for single-item futures. {@code stream} and {@code scan} do no I/O when invoked and return an
 * already-completed future on the calling thread holding a lazy {@link Stream}; its page fetches block
 * the thread that consumes it (do not consume the stream on an SDK response thread or inside a
 * {@code ForkJoinPool.commonPool()} task). Continuations attached with
 * {@code thenApply}/{@code thenAccept} may run on the completing thread, or immediately on the attaching thread
 * if the future is already complete. Push CPU-heavy or blocking work onto your own executor with the {@code *Async} variants (e.g.
 * {@code thenApplyAsync(fn, myExecutor)}) to avoid tying up the SDK's response threads or the common pool.</p>
 *
 * <p>{@link #close()} closes the supplied client. Wait for outstanding futures and finish consuming
 * streams before closing it.</p>
 *
 * <pre>{@code
 * try (AsyncDynamoDBExecutor executor = new AsyncDynamoDBExecutor(client)) {
 *     CompletableFuture<User> first = executor.getItem("Users", key1, User.class);
 *     CompletableFuture<User> second = executor.getItem("Users", key2, User.class);
 *     List<User> both = first.thenCombine(second, Arrays::asList).join();
 * }
 * }</pre>
 *
 * <h2>Error handling</h2>
 * <p>All CompletableFuture results may complete exceptionally with {@link software.amazon.awssdk.core.exception.SdkException}
 * (including {@link software.amazon.awssdk.services.dynamodb.model.DynamoDbException} subclasses such as
 * ResourceNotFoundException, ConditionalCheckFailedException, and ProvisionedThroughputExceededException) or item-conversion
 * {@link RuntimeException}s, wrapped in {@link java.util.concurrent.CompletionException} (or {@link ExecutionException} from
 * {@code get()}). For {@link #stream} and {@link #scan}, page-fetch and item-conversion failures are thrown directly by the
 * consuming stream operation rather than completing the returned future exceptionally.</p>
 *
 * <p>If the client itself throws when starting the first request, that exception reaches the caller
 * directly. Once pagination starts, failures to submit subsequent requests complete the result
 * future exceptionally. {@code stream} and {@code scan} send no request before their stream is consumed, so there
 * every request, the first included, fails the consuming stream operation as described above.</p>
 *
 * <p>Argument checks and request building run on the calling thread before the request is sent, so their failures are thrown
 * directly by the method instead of completing the returned future exceptionally: an {@link IllegalArgumentException} for a
 * {@code null} mandatory argument or an unsupported target class, and the {@link IllegalArgumentException} or other
 * {@link RuntimeException} raised while checking or encoding the request (for example by every {@link Mapper} method that
 * takes an entity, a collection of entities or a request: a missing key value, an entity that cannot be encoded, a request for
 * another table).</p>
 *
 * <p><b>Naming convention</b></p>
 * <p>Operations share the synchronous SDK v2 executor's names, including {@code getItem},
 * {@code query}, {@code scan}, {@code putItem}, {@code updateItem}, {@code deleteItem},
 * {@code list} and {@code stream}. Asynchronous results use {@link CompletableFuture}.</p>
 *
 * @see DynamoDbAsyncClient
 * @see com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor
 * @see com.landawn.abacus.da.aws.dynamodb.AsyncDynamoDBExecutor
 * @see CompletableFuture
 * @see <a href="https://sdk.amazonaws.com/java/api/latest/software/amazon/awssdk/services/dynamodb/DynamoDbAsyncClient.html">DynamoDbAsyncClient JavaDoc</a>
 * @see <a href="https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/">DynamoDB Developer Guide</a>
 */
public final class AsyncDynamoDBExecutor extends DynamoDBExecutorBase implements AutoCloseable {

    // A client's CompletableFuture subclass can run async actions inline. With already completed pages
    // that would recurse through the entire query on one stack. Use the JDK default unless the caller supplies one.
    private static final Executor PAGE_EXECUTOR = new CompletableFuture<Void>().defaultExecutor();

    private final DynamoDbAsyncClient dynamoDBClient;
    private final Executor pageExecutor;

    /**
     * Constructs a new {@code AsyncDynamoDBExecutor} wrapping the specified AWS SDK v2 async client.
     *
     * <p>The executor uses the provided client for all DynamoDB operations and inherits its
     * configuration — region, credentials provider, retry strategy, HTTP/connection settings, and
     * the async-execution {@code Executor} attached via
     * {@code DynamoDbAsyncClientBuilder.asyncConfiguration(...)}. Configure the client fully before
     * passing it here. Auto-paginating {@code list}/{@code query} page callbacks run on
     * {@code CompletableFuture}'s default asynchronous executor; use
     * {@link #AsyncDynamoDBExecutor(DynamoDbAsyncClient, Executor)} to supply a dedicated executor.</p>
     *
     * <p><b>Ownership note:</b> calling {@link #close()} on this executor closes the supplied
     * client. Do not share the client with code that expects to control its lifecycle.</p>
     *
     * <p><b>Client Configuration checklist:</b></p>
     * <ul>
     * <li>Appropriate AWS credentials provider</li>
     * <li>Correct AWS region</li>
     * <li>Suitable retry strategy (for example {@code .overrideConfiguration(o -> o.retryStrategy(r -> r.maxAttempts(4)))})
     *     and request timeout settings</li>
     * <li>Connection-pool size appropriate for your concurrency profile</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * DynamoDbAsyncClient client = DynamoDbAsyncClient.builder()
     *     .region(Region.US_EAST_1)
     *     .build();
     *
     * try (AsyncDynamoDBExecutor executor = new AsyncDynamoDBExecutor(client)) {
     *     User user = executor.getItem("Users", key, User.class).join();
     * }
     * }</pre>
     *
     * @param dynamoDBClient the DynamoDB async client to use for operations. Must not be null.
     * @throws IllegalArgumentException if {@code dynamoDBClient} is null
     * @see #AsyncDynamoDBExecutor(DynamoDbAsyncClient, Executor)
     */
    public AsyncDynamoDBExecutor(final DynamoDbAsyncClient dynamoDBClient) throws IllegalArgumentException {
        this(dynamoDBClient, PAGE_EXECUTOR);
    }

    /**
     * Constructs a new {@code AsyncDynamoDBExecutor} wrapping the specified AWS SDK v2 async client
     * and running auto-paginating {@code list}/{@code query} page callbacks on the given executor.
     *
     * <p>An executor may run callbacks inline. Even if every page is already available, pagination uses
     * constant stack space. With an inline executor, the initial call can process all pages before returning.</p>
     *
     * <p>Supplying a dedicated {@code pageExecutor} isolates multi-page decoding and continuation
     * dispatch from {@link java.util.concurrent.ForkJoinPool#commonPool()} (and avoids per-task thread
     * creation on 1–2 vCPU hosts). Single-item, batch, and single-page ({@code exclusiveStartKey})
     * queries still complete on the client's response thread, and {@code stream}/{@code scan} return
     * an already-completed future on the calling thread.</p>
     *
     * <p><b>Ownership note:</b> calling {@link #close()} closes {@code dynamoDBClient}, but does
     * <i>not</i> shut down {@code pageExecutor}; the caller retains lifecycle ownership of
     * {@code pageExecutor}.</p>
     *
     * @param dynamoDBClient the DynamoDB async client to use for operations. Must not be null.
     * @param pageExecutor the executor used to run auto-paginating {@code list}/{@code query} page
     *        callbacks. Must not be null.
     * @throws IllegalArgumentException if {@code dynamoDBClient} or {@code pageExecutor} is null
     */
    public AsyncDynamoDBExecutor(final DynamoDbAsyncClient dynamoDBClient, final Executor pageExecutor) throws IllegalArgumentException {
        if (dynamoDBClient == null) {
            throw new IllegalArgumentException("dynamoDBClient cannot be null");
        }
        N.checkArgNotNull(pageExecutor, "pageExecutor");

        this.dynamoDBClient = dynamoDBClient;
        this.pageExecutor = pageExecutor;
    }

    /**
     * Returns the underlying DynamoDB async client used by this executor.
     *
     * <p>This provides direct access to the async client for operations not covered by this executor
     * or for advanced configuration. Use with caution as direct client usage bypasses this executor's
     * object mapping and convenience features.</p>
     *
     * <p>The returned client is the same instance used internally and should not be closed
     * separately from this executor.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * CompletableFuture<DescribeTableResponse> meta =
     *     executor.dynamoDBAsyncClient().describeTable(r -> r.tableName("Users"));
     * }</pre>
     *
     * @return the DynamoDbAsyncClient instance used by this executor, never null
     */
    public DynamoDbAsyncClient dynamoDBAsyncClient() {
        return dynamoDBClient;
    }

    /**
     * Creates a synchronous executor backed by the given sync client — the v2 counterpart of the
     * v1 {@code AsyncDynamoDBExecutor.sync()} bridge.
     *
     * <p>Unlike the v1 SDK, where the async wrapper holds the synchronous executor it delegates to
     * (so the v1 bridge takes no arguments), this executor calls {@link DynamoDbAsyncClient}
     * directly and holds no synchronous sibling. The {@link DynamoDbClient} to back the synchronous
     * executor must therefore be supplied, and a new {@link DynamoDBExecutor} is created on every
     * call — cache it if you bridge frequently.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * try (DynamoDBExecutor syncExecutor = asyncExecutor.sync(DynamoDbClient.create())) {
     *     Map<String, Object> item = syncExecutor.getItem("MyTable", key);
     * }
     * }</pre>
     *
     * @param dynamoDBSyncClient the synchronous client to back the returned executor (must not be null)
     * @return a new {@link DynamoDBExecutor} backed by {@code dynamoDBSyncClient}
     * @throws IllegalArgumentException if {@code dynamoDBSyncClient} is null
     * @see DynamoDBExecutor#async(DynamoDbAsyncClient)
     */
    public DynamoDBExecutor sync(final DynamoDbClient dynamoDBSyncClient) throws IllegalArgumentException {
        N.checkArgNotNull(dynamoDBSyncClient, cs.dynamoDBSyncClient);

        return new DynamoDBExecutor(dynamoDBSyncClient);
    }

    private final Map<Class<?>, Mapper<?>> mapperPool = new ConcurrentHashMap<>();

    /**
     * Creates a type-safe async mapper for the specified entity class with automatic table name detection.
     *
     * <p>This method creates a cached async mapper that provides type-safe asynchronous operations for a specific
     * entity class. The table name is automatically derived from @Table annotations on the class. The mapper
     * uses CAMEL_CASE naming policy by default for attribute name conversion.</p>
     *
     * <p>Entity classes must be annotated with @Table, @javax.persistence.Table, or @jakarta.persistence.Table
     * to specify the DynamoDB table name. The ID properties are those annotated with {@code @Id} or {@code @ReadOnlyId} (or a
     * JPA {@code @Id}); when no property is annotated, a property named {@code id} of type {@code int}/{@code Integer},
     * {@code long}/{@code Long}, {@code String}, {@code java.sql.Timestamp} or {@code UUID} is the ID by convention.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * @Table(name = "Users")
     * public class User {
     *     @Id
     *     private String userId;
     *     private String name;
     *     // getters and setters...
     * }
     *
     * // Typical: table name is derived from @Table(name = "Users")
     * AsyncDynamoDBExecutor.Mapper<User> userMapper = executor.mapper(User.class);
     * CompletableFuture<User> userFuture = userMapper.getItem(user);
     *
     * // Mappers are cached per class -> the same instance is returned
     * AsyncDynamoDBExecutor.Mapper<User> again = executor.mapper(User.class);   // returns same instance as userMapper
     *
     * // Edge: a class without @Table cannot be auto-mapped
     * executor.mapper(NoTableEntity.class);   // throws IllegalArgumentException (use mapper(Class, tableName, policy))
     *
     * // Edge: a null class is rejected
     * executor.mapper((Class<User>) null);    // throws IllegalArgumentException
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetEntityClass the entity class to create a mapper for. Must be annotated with one of
     *                          the supported {@code @Table} annotations. Must not be null.
     * @return a cached async {@link Mapper} instance for the specified entity class, never null
     * @throws IllegalArgumentException if {@code targetEntityClass} is null, is a {@link Map} type, is not a bean, lacks
     *         {@code @Table}, has fewer than one or more than two ID properties, or has duplicate or empty attribute names
     */
    public <T> Mapper<T> mapper(final Class<T> targetEntityClass) throws IllegalArgumentException {
        N.checkArgNotNull(targetEntityClass, cs.targetEntityClass);

        // Every value is built from its own Class key, so only this lookup needs a cast.
        @SuppressWarnings("unchecked")
        final Mapper<T> result = (Mapper<T>) mapperPool.computeIfAbsent(targetEntityClass,
                cls -> mapper(cls, entityTable(cls, "AsyncDynamoDBExecutor"), NamingPolicy.CAMEL_CASE));

        return result;
    }

    /**
     * Creates a type-safe async mapper for the specified entity class with explicit table name and naming policy.
     *
     * <p>This method creates an async mapper with full customization of table name and attribute naming policy.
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
     * <li>NO_CHANGE - keeps property names exactly as declared</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * public class Product {
     *     @Id
     *     private String productId;
     *     private String name;
     *     // getters and setters...
     * }
     *
     * // Typical: explicit table + naming policy, no @Table required
     * AsyncDynamoDBExecutor.Mapper<Product> mapper =
     *     executor.mapper(Product.class, "ProductTable", NamingPolicy.SNAKE_CASE);   // new instance (not cached)
     * CompletableFuture<Product> future = mapper.getItem(product);
     *
     * // Each call builds a fresh mapper -> instances are distinct
     * AsyncDynamoDBExecutor.Mapper<Product> other =
     *     executor.mapper(Product.class, "ProductTable", NamingPolicy.SNAKE_CASE);   // != mapper
     *
     * // Edge: null namingPolicy is accepted and defaults to CAMEL_CASE
     * executor.mapper(Product.class, "ProductTable", null);   // ok, uses CAMEL_CASE
     *
     * // Edge: an empty (or null) table name is rejected
     * executor.mapper(Product.class, "", NamingPolicy.CAMEL_CASE);   // throws IllegalArgumentException
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetEntityClass the entity class to create a mapper for. Must be a valid bean class. Must not be null.
     * @param tableName the DynamoDB table name to use for operations. Must not be null or empty.
     * @param namingPolicy the naming policy for converting property names to attribute names. If null, defaults to CAMEL_CASE.
     * @return a new async Mapper instance configured with the specified parameters, never null
     * @throws IllegalArgumentException if {@code tableName} is null or empty, or if {@code targetEntityClass} is null,
     *         is a {@link Map} type, is not a bean, has fewer than one or more than two ID properties, or has duplicate
     *         or empty attribute names
     */
    public <T> Mapper<T> mapper(final Class<T> targetEntityClass, final String tableName, final NamingPolicy namingPolicy) throws IllegalArgumentException {
        return new Mapper<>(targetEntityClass, this, tableName, namingPolicy);
    }

    /**
     * Asynchronously retrieves an item from the specified DynamoDB table.
     *
     * <p>This method performs an eventually consistent read by default and returns the item
     * as a Map of attribute names to Java objects. The CompletableFuture will complete with
     * null if the item doesn't exist, or complete exceptionally if the operation fails.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> key = Map.of("userId", AttributeValue.builder().s("user123").build());
     *
     * // Typical: item present -> a Map keyed by attribute name
     * CompletableFuture<Map<String, Object>> itemFuture = executor.getItem("Users", key);
     * Map<String, Object> item = itemFuture.get();    // e.g. {userId=user123, name=John}; blocks until complete
     *
     * // Edge: item absent -> the future completes with null (NOT an empty map)
     * Map<String, AttributeValue> missing = Map.of("userId", AttributeValue.builder().s("nope").build());
     * Map<String, Object> none = executor.getItem("Users", missing).get();   // returns null
     *
     * itemFuture.thenAccept(it -> {
     *     if (it != null) {
     *         System.out.println("User name: " + it.get("name"));
     *     } else {
     *         System.out.println("User not found");
     *     }
     * }).exceptionally(ex -> {       // ex is a CompletionException wrapping the SDK exception
     *     logger.error("Failed to get user", ex);
     *     return null;
     * });
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table to retrieve the item from; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param key the primary key of the item to retrieve. Must include all key attributes. Must not be null.
     * @return a {@code CompletableFuture} that completes with the item as a {@code Map<String, Object>}
     *         (or {@code null} when the item does not exist), or completes exceptionally with
     *         a {@link java.util.concurrent.CompletionException} wrapping the underlying
     *         {@link software.amazon.awssdk.services.dynamodb.model.DynamoDbException}
     * @see #getItem(String, Map, Boolean)
     * @see DynamoDbAsyncClient#getItem(GetItemRequest)
     */
    public CompletableFuture<Map<String, Object>> getItem(final String tableName, final Map<String, AttributeValue> key) {
        return getItem(tableName, key, PROP_MAP_TYPE);
    }

    /**
     * Asynchronously retrieves an item from the specified table with optional consistent read.
     *
     * <p>This method allows you to control the read consistency level while maintaining all benefits
     * of asynchronous execution. Strongly consistent reads ensure you get the most recent item data
     * but consume more read capacity and may have slightly higher latency.</p>
     *
     * <p><b>Read Consistency Trade-offs:</b></p>
     * <ul>
     * <li><b>Eventually Consistent (false/null):</b> Lower latency, better throughput, lower cost</li>
     * <li><b>Strongly Consistent (true):</b> Guaranteed latest data, higher resource consumption</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> key = Map.of("accountId", AttributeValue.builder().s("ACC-456").build());
     *
     * // Use strong consistency for financial data
     * CompletableFuture<Map<String, Object>> accountFuture =
     *     executor.getItem("Accounts", key, true);
     *
     * accountFuture.orTimeout(5, TimeUnit.SECONDS)
     *              .thenAccept(account -> {
     *                  if (account != null) {
     *                      processAccount(account);
     *                  }
     *              })
     *              .exceptionally(ex -> {
     *                  if (ex.getCause() instanceof TimeoutException) { // ex is a CompletionException wrapper here
     *                      logger.warn("Account lookup timed out");
     *                  }
     *                  return null;
     *              });
     * }</pre>
     *
     * @param tableName the name of the table to get the item from; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param key the primary key of the item to retrieve. Must include all key attributes. Must not be null.
     * @param consistentRead whether to perform a consistent read (true) or eventually consistent read (false/null)
     * @return a {@code CompletableFuture} that completes with the item as a {@code Map<String, Object>}
     *         (or {@code null} when the item does not exist), or completes exceptionally with
     *         a {@link java.util.concurrent.CompletionException} wrapping the underlying
     *         {@link software.amazon.awssdk.services.dynamodb.model.DynamoDbException}
     */
    public CompletableFuture<Map<String, Object>> getItem(final String tableName, final Map<String, AttributeValue> key, final Boolean consistentRead) {
        return getItem(tableName, key, consistentRead, PROP_MAP_TYPE);
    }

    /**
     * Asynchronously retrieves an item using a GetItemRequest.
     *
     * <p>This method provides complete control over the get operation, allowing you to specify
     * all parameters including projection expressions, return consumed capacity, and more.
     * This is the most flexible way to retrieve items from DynamoDB asynchronously. Only the
     * converted item is returned; response metadata such as consumed capacity is not exposed
     * (call {@link #dynamoDBAsyncClient()} directly when you need it).</p>
     *
     * <p><b>Advanced Features Available:</b></p>
     * <ul>
     * <li>Projection expressions for retrieving specific attributes</li>
     * <li>Expression attribute names for reserved words</li>
     * <li>Return consumed capacity (forwarded to the service; not returned here)</li>
     * <li>Consistent read configuration</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * GetItemRequest request = GetItemRequest.builder()
     *     .tableName("Products")
     *     .key(Map.of("productId", AttributeValue.builder().s("PROD-789").build()))
     *     .projectionExpression("productName, price, inStock")
     *     .consistentRead(true)
     *     .returnConsumedCapacity(ReturnConsumedCapacity.TOTAL)
     *     .build();
     *
     * // Typical: present item -> Map of attribute name -> value
     * CompletableFuture<Map<String, Object>> productFuture = executor.getItem(request);
     * Map<String, Object> product = productFuture.get();   // e.g. {productName=Widget, price=9.99}; blocks
     *
     * // Edge: when the key matches no item the future completes with null
     * GetItemRequest missing = request.copy(b -> b.key(Map.of("productId", AttributeValue.fromS("none"))));
     * Map<String, Object> absent = executor.getItem(missing).get();   // returns null
     *
     * productFuture.thenAccept(item -> {
     *     if (item != null) {
     *         System.out.println("Product: " + item.get("productName"));
     *         System.out.println("Price: " + item.get("price"));
     *     }
     * });
     * }</pre>
     *
     * @param getItemRequest the complete GetItemRequest with all parameters configured. Must not be null.
     * @return a CompletableFuture that completes with the item as a Map of attribute names to values,
     *         or {@code null} if not found
     * @throws IllegalArgumentException if {@code getItemRequest} is null — it is rejected before the request is sent, so this is thrown
     *         synchronously instead of being reported through the returned {@code CompletableFuture}
     */
    public CompletableFuture<Map<String, Object>> getItem(final GetItemRequest getItemRequest) throws IllegalArgumentException {
        return getItem(getItemRequest, PROP_MAP_TYPE);
    }

    /**
     * Asynchronously retrieves a single item from DynamoDB table and converts it to the specified type.
     *
     * <p>This method performs an async GetItem operation with eventually consistent reads by default.
     * The returned CompletableFuture will complete with the converted item when the operation succeeds,
     * or complete exceptionally if the operation fails.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> key = Map.of("id", AttributeValue.builder().s("u1").build());
     *
     * // Typical: present item -> a populated entity
     * CompletableFuture<User> userFuture = executor.getItem("Users", key, User.class);
     * User user = userFuture.get();    // e.g. User{id=u1, name=Alice}; blocks until complete
     *
     * // Edge: absent item -> the entity variant completes with null
     * Map<String, AttributeValue> missing = Map.of("id", AttributeValue.builder().s("none").build());
     * User absent = executor.getItem("Users", missing, User.class).get();   // returns null
     *
     * userFuture.thenApply(u -> u == null ? "missing" : u.getName())
     *           .thenAccept(name -> System.out.println("User name: " + name))
     *           .exceptionally(ex -> {     // ex is a CompletionException wrapping the cause
     *               logger.error("Failed to get user", ex);
     *               return null;
     *           });
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param tableName the name of the DynamoDB table; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param key the primary key of the item to retrieve. Must not be null or empty.
     * @param targetClass the class to convert the result to. Must not be null.
     * @return a {@code CompletableFuture} that completes with the converted item, or {@code null}
     *         for reference types when the item does not exist (a primitive {@code targetClass} yields
     *         its default value such as {@code 0} or {@code false}, and an {@code Optional}, {@code Nullable} or
     *         {@code Holder} class an empty wrapper); completes exceptionally with a
     *         {@link java.util.concurrent.CompletionException} wrapping the underlying SDK or result-conversion exception
     *         on failure
     * @throws IllegalArgumentException if {@code targetClass} is null
     * @see DynamoDbAsyncClient#getItem(GetItemRequest)
     * @see <a href="https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_GetItem.html">GetItem API Reference</a>
     */
    public <T> CompletableFuture<T> getItem(final String tableName, final Map<String, AttributeValue> key, final Class<T> targetClass)
            throws IllegalArgumentException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        final GetItemRequest getItemRequest = GetItemRequest.builder().tableName(tableName).key(key).build();

        return getItem(getItemRequest, targetClass);
    }

    /**
     * Asynchronously retrieves a single item with specified read consistency and converts it to the target type.
     *
     * <p>This method provides full control over read consistency while maintaining the benefits of asynchronous
     * execution. Strongly consistent reads ensure the most up-to-date data but consume more read capacity
     * and may have slightly higher latency.</p>
     *
     * <p><b>Read Consistency Impact on Async Operations:</b></p>
     * <ul>
     * <li><b>Eventually Consistent:</b> Lower latency, better throughput, lower cost</li>
     * <li><b>Strongly Consistent:</b> Guaranteed latest data, higher resource consumption</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Strong consistency for critical reads
     * CompletableFuture<User> userFuture =
     *     executor.getItem("Users", key, true, User.class);
     *
     * userFuture.orTimeout(5, TimeUnit.SECONDS)
     *           .thenAccept(user -> processUser(user))
     *           .exceptionally(ex -> {
     *               if (ex.getCause() instanceof TimeoutException) { // ex is a CompletionException wrapper here
     *                   logger.warn("Get item timed out");
     *               }
     *               return null;
     *           });
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param tableName the name of the DynamoDB table; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param key the primary key of the item to retrieve. Must not be null or empty.
     * @param consistentRead true for strongly consistent reads, false/null for eventually consistent reads
     * @param targetClass the class to convert the result to. Must not be null.
     * @return a {@code CompletableFuture} that completes with the converted item, or {@code null}
     *         for reference types when the item does not exist (a primitive {@code targetClass} yields
     *         its default value such as {@code 0} or {@code false}, and an {@code Optional}, {@code Nullable} or
     *         {@code Holder} class an empty wrapper); completes exceptionally with a
     *         {@link java.util.concurrent.CompletionException} wrapping the underlying SDK or result-conversion exception
     *         on failure
     * @throws IllegalArgumentException if {@code targetClass} is null
     * @see DynamoDbAsyncClient#getItem(GetItemRequest)
     * @see <a href="https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_GetItem.html">GetItem API Reference</a>
     */
    public <T> CompletableFuture<T> getItem(final String tableName, final Map<String, AttributeValue> key, final Boolean consistentRead,
            final Class<T> targetClass) throws IllegalArgumentException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        final GetItemRequest getItemRequest = GetItemRequest.builder().tableName(tableName).key(key).consistentRead(consistentRead).build();

        return getItem(getItemRequest, targetClass);
    }

    /**
     * Asynchronously retrieves an item using a GetItemRequest and converts it to the target type.
     *
     * <p>The request controls projection and consistency. The returned future carries only the item.
     * Use {@link #dynamoDBAsyncClient()} directly to inspect the response metadata.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * public class ProductSummary {
     *     private String productId;
     *     private String productName;
     *     private Boolean inStock;
     *     // getters and setters...
     * }
     *
     * GetItemRequest request = GetItemRequest.builder()
     *     .tableName("Products")
     *     .key(Map.of("productId", AttributeValue.builder().s("PROD-123").build()))
     *     .projectionExpression("productId, #name, inStock")
     *     .expressionAttributeNames(Map.of("#name", "productName"))
     *     .consistentRead(false)
     *     .build();
     *
     * CompletableFuture<ProductSummary> productFuture =
     *     executor.getItem(request, ProductSummary.class);
     *
     * productFuture.thenCompose(product -> {
     *     if (product != null && Boolean.TRUE.equals(product.getInStock())) {
     *         return processAvailableProduct(product);
     *     } else {
     *         return CompletableFuture.completedFuture(null);
     *     }
     * });
     * }</pre>
     *
     * @param <T> the type to convert the item to
     * @param getItemRequest the complete GetItemRequest with all parameters configured. Must not be null.
     * @param targetClass the class to convert the item to: an entity class, which needs a no-args constructor and setters (or public
     *                    non-final fields), a builder, a record's canonical constructor, or a constructor taking all its properties (or,
     *                    failing that, if it has computed getter-only properties, its field-backed properties) in declaration order (see
     *                    {@link DynamoDBExecutor#toEntity(Map, Class)}), a {@code Map} class, an object-array or collection class, or a single-value type for an item with exactly one
     *                    attribute (a returned item with any other attribute count then fails the future with
     *                    {@link IllegalArgumentException}). Must not be null.
     * @return a {@code CompletableFuture} that completes with the item converted to {@code T}
     *         (or {@code null} for reference types when the item does not exist; a primitive
     *         {@code targetClass} yields its default value such as {@code 0} or {@code false}, and an
     *         {@code Optional}, {@code Nullable} or {@code Holder} class an empty wrapper),
     *         or completes exceptionally with the underlying SDK or result-conversion exception wrapped in
     *         {@link java.util.concurrent.CompletionException}
     * @throws IllegalArgumentException if {@code getItemRequest} or {@code targetClass} is null — the null argument is rejected before
     *         the request is sent, so this is thrown synchronously instead of being reported through the returned {@code CompletableFuture}
     */
    public <T> CompletableFuture<T> getItem(final GetItemRequest getItemRequest, final Class<T> targetClass) throws IllegalArgumentException {
        N.checkArgNotNull(getItemRequest, cs.getItemRequest);
        N.checkArgNotNull(targetClass, cs.targetClass);

        return dynamoDBClient.getItem(getItemRequest).thenApply(getItemResponse -> readRow(getItemResponse, targetClass));
    }

    /**
     * Asynchronously performs a batch get operation to retrieve multiple items from multiple tables.
     *
     * <p>This method can retrieve up to 100 items in a single async call, with a maximum total size
     * of 16 MB. If any requested items are not found, they will simply be omitted from the
     * results. The operation performs eventually consistent reads by default and returns a
     * CompletableFuture for non-blocking execution.</p>
     *
     * <p><b>Unprocessed keys:</b> DynamoDB may return some keys as unprocessed when batch limits
     * are reached or throttling occurs. This executor does not automatically retry them, and its
     * batch-get overloads return only converted response items. Call {@link #dynamoDBAsyncClient()}
     * directly to inspect {@code BatchGetItemResponse.unprocessedKeys()} and re-issue them (normally
     * with exponential backoff).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * KeysAndAttributes userKeys = KeysAndAttributes.builder()
     *     .keys(Arrays.asList(
     *         Map.of("userId", AttributeValue.builder().s("user1").build()),
     *         Map.of("userId", AttributeValue.builder().s("user2").build())
     *     ))
     *     .projectionExpression("userId, #name, email")
     *     .expressionAttributeNames(Map.of("#name", "name"))
     *     .build();
     *
     * Map<String, KeysAndAttributes> requestItems = Map.of("Users", userKeys);
     *
     * CompletableFuture<Map<String, List<Map<String, Object>>>> batchFuture =
     *     executor.batchGetItem(requestItems);
     *
     * batchFuture.thenAccept(results -> {
     *     List<Map<String, Object>> users = results.getOrDefault("Users", List.of());
     *     System.out.println("Retrieved " + users.size() + " users");
     *     users.forEach(user -> System.out.println(user.get("name")));
     * }).exceptionally(ex -> {
     *     logger.error("Batch get failed", ex);
     *     return null;
     * });
     * }</pre>
     *
     * @param requestItems a map where keys are table names and values are KeysAndAttributes
     *                    objects specifying the items to retrieve from each table. Must not be null.
     * @return a CompletableFuture containing a map of table names to lists of retrieved items,
     *         where each item is represented as a Map of attribute names to values; completes
     *         exceptionally (wrapped in {@link java.util.concurrent.CompletionException}) with a
     *         {@link software.amazon.awssdk.services.dynamodb.model.DynamoDbException} if DynamoDB
     *         rejects the request — a null {@code requestItems} or a batch exceeding DynamoDB's
     *         limits fails with a service {@code ValidationException}
     * @see #batchGetItem(Map, String)
     */
    public CompletableFuture<Map<String, List<Map<String, Object>>>> batchGetItem(final Map<String, KeysAndAttributes> requestItems) {
        return batchGetItem(requestItems, PROP_MAP_TYPE);
    }

    /**
     * Asynchronously performs a batch get operation, forwarding {@code returnConsumedCapacity} to the service.
     *
     * <p>{@code returnConsumedCapacity} is set on the request sent to DynamoDB, but this overload
     * still completes with only the per-table item lists; the consumed-capacity details of the
     * response are not exposed. To inspect capacity, call
     * {@code dynamoDBAsyncClient().batchGetItem(...)} directly.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * KeysAndAttributes productKeys = KeysAndAttributes.builder()
     *     .keys(Arrays.asList(
     *         Map.of("productId", AttributeValue.builder().s("PROD-1").build()),
     *         Map.of("productId", AttributeValue.builder().s("PROD-2").build())
     *     ))
     *     .consistentRead(true) // Higher capacity consumption
     *     .build();
     *
     * Map<String, KeysAndAttributes> requestItems = Map.of("Products", productKeys);
     *
     * CompletableFuture<Map<String, List<Map<String, Object>>>> future =
     *     executor.batchGetItem(requestItems, "TOTAL");
     *
     * future.thenAccept(results -> {
     *     System.out.println("Retrieved " + results.getOrDefault("Products", List.of()).size() + " products");
     *     // The converted map does not expose consumed-capacity metadata; call the underlying
     *     // DynamoDbAsyncClient directly when that metadata is required.
     * });
     * }</pre>
     *
     * @param requestItems a map of table names to KeysAndAttributes specifying the items to retrieve.
     *                    Must not be null.
     * @param returnConsumedCapacity "INDEXES", "TOTAL", or "NONE", forwarded to the service (the capacity
     *                              details are not returned here)
     * @return a CompletableFuture containing a map of table names to lists of retrieved items;
     *         completes exceptionally (wrapped in {@link java.util.concurrent.CompletionException})
     *         with a {@link software.amazon.awssdk.services.dynamodb.model.DynamoDbException} if
     *         DynamoDB rejects the request (a null {@code requestItems} fails service-side validation)
     */
    public CompletableFuture<Map<String, List<Map<String, Object>>>> batchGetItem(final Map<String, KeysAndAttributes> requestItems,
            final String returnConsumedCapacity) {
        return batchGetItem(requestItems, returnConsumedCapacity, PROP_MAP_TYPE);
    }

    /**
     * Asynchronously performs a batch get operation using a BatchGetItemRequest.
     *
     * <p>This method provides complete control over the batch get operation, allowing you
     * to specify all parameters including projection expressions, consistent reads per table,
     * and return consumed capacity settings. All operations execute asynchronously with
     * CompletableFuture support. All request options are forwarded to the service, but only the
     * per-table item lists are returned; response metadata such as consumed capacity and
     * unprocessed keys is not exposed.</p>
     *
     * <p><b>Advanced Configuration Options:</b></p>
     * <ul>
     * <li>Per-table projection expressions and attribute filtering</li>
     * <li>Mixed consistency requirements across different tables</li>
     * <li>Consumed-capacity requests (forwarded to the service; not returned here)</li>
     * <li>Custom retry and timeout configurations</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * BatchGetItemRequest request = BatchGetItemRequest.builder()
     *     .requestItems(Map.of(
     *         "Orders", KeysAndAttributes.builder()
     *             .keys(Arrays.asList(
     *                 Map.of("orderId", AttributeValue.builder().s("ORD-001").build()),
     *                 Map.of("orderId", AttributeValue.builder().s("ORD-002").build())
     *             ))
     *             .projectionExpression("orderId, customerId, #total, #status")
     *             .expressionAttributeNames(Map.of("#total", "total", "#status", "status"))
     *             .consistentRead(true)
     *             .build(),
     *         "OrderItems", KeysAndAttributes.builder()
     *             .keys(Arrays.asList(
     *                 Map.of("orderId", AttributeValue.builder().s("ORD-001").build(),
     *                       "itemId", AttributeValue.builder().s("ITEM-A").build())
     *             ))
     *             .build()
     *     ))
     *     .returnConsumedCapacity(ReturnConsumedCapacity.INDEXES)
     *     .build();
     *
     * CompletableFuture<Map<String, List<Map<String, Object>>>> future =
     *     executor.batchGetItem(request);
     *
     * future.thenAccept(results -> {
     *     results.forEach((table, items) -> {
     *         System.out.println(table + ": " + items.size() + " items");
     *     });
     * });
     * }</pre>
     *
     * @param batchGetItemRequest the complete BatchGetItemRequest with all parameters configured.
     *                           Must not be null.
     * @return a CompletableFuture containing a map of table names to lists of retrieved items
     * @throws IllegalArgumentException if {@code batchGetItemRequest} is null
     */
    public CompletableFuture<Map<String, List<Map<String, Object>>>> batchGetItem(final BatchGetItemRequest batchGetItemRequest)
            throws IllegalArgumentException {
        return batchGetItem(batchGetItemRequest, PROP_MAP_TYPE);
    }

    /**
     * Asynchronously retrieves multiple items from DynamoDB in a batch operation.
     *
     * <p>This method performs a batch get operation to retrieve items from one or more tables
     * efficiently in a single request. The items are converted to the specified target class type.
     * This is more efficient than multiple individual getItem calls.</p>
     *
     * <p><b>Batch Limits:</b></p>
     * <ul>
     * <li>Maximum 100 items per request across all tables</li>
     * <li>Maximum 16 MB total response size</li>
     * <li>Eventually consistent reads by default (set {@code consistentRead} per table on
     *     {@link KeysAndAttributes} for strongly consistent reads)</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, KeysAndAttributes> requestItems = new HashMap<>();
     * List<Map<String, AttributeValue>> keys = Arrays.asList(
     *     Map.of("userId", AttributeValue.builder().s("user1").build()),
     *     Map.of("userId", AttributeValue.builder().s("user2").build())
     * );
     * requestItems.put("Users", KeysAndAttributes.builder().keys(keys).build());
     *
     * executor.batchGetItem(requestItems, User.class)
     *     .thenAccept(results -> {
     *         List<User> users = results.getOrDefault("Users", List.of());
     *         System.out.println("Retrieved " + users.size() + " users");
     *     });
     * }</pre>
     *
     * @param <T> the type of objects to return
     * @param requestItems map of table names to keys and attributes to retrieve. Must not be null.
     * @param targetClass the class to convert results to. Must not be null.
     * @return a CompletableFuture containing a map of table names to lists of retrieved items; an item that cannot be converted
     *         to {@code targetClass} fails the future with the conversion exception wrapped in
     *         {@link java.util.concurrent.CompletionException}
     * @throws IllegalArgumentException if {@code targetClass} is null
     */
    public <T> CompletableFuture<Map<String, List<T>>> batchGetItem(final Map<String, KeysAndAttributes> requestItems, final Class<T> targetClass)
            throws IllegalArgumentException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        final BatchGetItemRequest batchGetItemRequest = BatchGetItemRequest.builder().requestItems(requestItems).build();

        return batchGetItem(batchGetItemRequest, targetClass);
    }

    /**
     * Asynchronously retrieves multiple items, forwarding {@code returnConsumedCapacity} to the service.
     *
     * <p>This method is similar to {@link #batchGetItem(Map, Class)} but additionally asks
     * DynamoDB to report the read capacity consumed by the operation. The returned future still
     * completes with only the converted per-table item lists; the consumed-capacity details of the
     * response are not exposed (call {@code dynamoDBAsyncClient().batchGetItem(...)} directly if you
     * need them).</p>
     *
     * <p><b>Consumed Capacity Options (as sent to the service):</b></p>
     * <ul>
     * <li><b>NONE</b> - No consumed capacity info requested (default)</li>
     * <li><b>TOTAL</b> - Requests total consumed capacity</li>
     * <li><b>INDEXES</b> - Requests consumed capacity for each table and index</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, KeysAndAttributes> requestItems = createBatchKeys(userIds);
     *
     * executor.batchGetItem(requestItems, "TOTAL", User.class)
     *     .thenAccept(results -> {
     *         List<User> users = results.getOrDefault("Users", List.of());
     *         System.out.println("Retrieved " + users.size() + " users");
     *         // Consumed-capacity metadata is not exposed by the converted result
     *     });
     * }</pre>
     *
     * @param <T> the type of objects to return
     * @param requestItems map of table names to keys and attributes to retrieve. Must not be null.
     * @param returnConsumedCapacity "NONE", "TOTAL", or "INDEXES", forwarded to the service (not returned here)
     * @param targetClass the class to convert results to. Must not be null.
     * @return a CompletableFuture containing a map of table names to lists of retrieved items; an item that cannot be converted
     *         to {@code targetClass} fails the future with the conversion exception wrapped in
     *         {@link java.util.concurrent.CompletionException}
     * @throws IllegalArgumentException if {@code targetClass} is null
     */
    public <T> CompletableFuture<Map<String, List<T>>> batchGetItem(final Map<String, KeysAndAttributes> requestItems, final String returnConsumedCapacity,
            final Class<T> targetClass) throws IllegalArgumentException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        final BatchGetItemRequest batchGetItemRequest = BatchGetItemRequest.builder()
                .requestItems(requestItems)
                .returnConsumedCapacity(returnConsumedCapacity)
                .build();

        return batchGetItem(batchGetItemRequest, targetClass);
    }

    /**
     * Asynchronously retrieves multiple items using a custom BatchGetItemRequest.
     *
     * <p>This method provides full control over the batch get operation, allowing
     * specification of all DynamoDB batch get parameters including projection expressions,
     * consistency settings, and consumed-capacity requests across multiple tables. Only the
     * converted per-table item lists are returned; response metadata such as consumed capacity
     * and unprocessed keys is not exposed.</p>
     *
     * <p><b>Advanced Features:</b></p>
     * <ul>
     * <li>Projection expressions to retrieve specific attributes</li>
     * <li>Consistent read options per table</li>
     * <li>Expression attribute names for reserved words</li>
     * <li>Consumed-capacity requests (forwarded to the service; not returned here)</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, KeysAndAttributes> requestItems = new HashMap<>();
     * requestItems.put("Users", KeysAndAttributes.builder()
     *     .keys(userKeys)
     *     .projectionExpression("userId, email, #s")
     *     .expressionAttributeNames(Map.of("#s", "status"))
     *     .consistentRead(true)
     *     .build());
     *
     * BatchGetItemRequest request = BatchGetItemRequest.builder()
     *     .requestItems(requestItems)
     *     .returnConsumedCapacity(ReturnConsumedCapacity.TOTAL)
     *     .build();
     *
     * executor.batchGetItem(request, User.class)
     *     .thenAccept(results -> processResults(results));
     * }</pre>
     *
     * @param <T> the type of objects to return
     * @param batchGetItemRequest the complete BatchGetItemRequest. Must not be null.
     * @param targetClass the class to convert results to. Must not be null.
     * @return a CompletableFuture containing a map of table names to lists of retrieved items; an item that cannot be converted
     *         to {@code targetClass} fails the future with the conversion exception wrapped in
     *         {@link java.util.concurrent.CompletionException}
     * @throws IllegalArgumentException if batchGetItemRequest or targetClass is null
     */
    public <T> CompletableFuture<Map<String, List<T>>> batchGetItem(final BatchGetItemRequest batchGetItemRequest, final Class<T> targetClass)
            throws IllegalArgumentException {
        N.checkArgNotNull(batchGetItemRequest, cs.batchGetItemRequest);
        N.checkArgNotNull(targetClass, cs.targetClass);

        return dynamoDBClient.batchGetItem(batchGetItemRequest).thenApply(batchGetItemResponse -> toEntities(batchGetItemResponse, targetClass));
    }

    /**
     * Asynchronously puts an item into the specified DynamoDB table using AWS SDK v2.
     *
     * <p>Creates an item or replaces an entire item with the same key. The response omits prior attributes.
     * To prevent overwrites, use a condition in {@link #putItem(PutItemRequest)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> item = new HashMap<>();
     * item.put("userId", AttributeValue.fromS("user123"));
     * item.put("name", AttributeValue.fromS("John Doe"));
     * item.put("email", AttributeValue.fromS("john@example.com"));
     * item.put("createdAt", AttributeValue.fromN(String.valueOf(Instant.now().toEpochMilli())));
     *
     * // Typical: completes with the SDK PutItemResponse (default returnValues=NONE, so attributes() is empty)
     * CompletableFuture<PutItemResponse> future = executor.putItem("Users", item);
     * PutItemResponse resp = future.get();   // the response forwarded straight from the async client; blocks
     *
     * future.thenAccept(response -> {
     *         System.out.println("Item saved successfully");
     *         // response.consumedCapacity() is null: this overload does not request consumed capacity
     *     })
     *     .exceptionally(ex -> {
     *         // no condition is sent, so an existing item is replaced rather than rejected;
     *         // use putItem(PutItemRequest) with a conditionExpression to create-only
     *         logger.error("Failed to save item", ex);
     *         return null;
     *     });
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table to put the item into; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param item the item to put, represented as a map of attribute names to AttributeValue objects.
     *            Must include all required attributes. Must not be null.
     * @return a CompletableFuture containing the PutItemResponse with operation metadata; completes
     *         exceptionally (wrapped in {@link java.util.concurrent.CompletionException}) with a
     *         {@link software.amazon.awssdk.services.dynamodb.model.DynamoDbException} if DynamoDB
     *         rejects the request (a null/empty {@code tableName} or a null {@code item} fails
     *         service-side validation)
     * @see #putItem(String, Map, String)
     * @see PutItemResponse
     */
    public CompletableFuture<PutItemResponse> putItem(final String tableName, final Map<String, AttributeValue> item) {
        final PutItemRequest putItemRequest = PutItemRequest.builder().tableName(tableName).item(item).build();

        return putItem(putItemRequest);
    }

    /**
     * Asynchronously puts an item into DynamoDB table with return value specification using AWS SDK v2.
     *
     * <p>This method creates a new item or replaces an existing item while allowing you to specify
     * what values should be returned after the operation completes. This is useful for retrieving
     * the old item values or confirming the operation success with specific attributes.</p>
     *
     * <p><b>Return Value Options (PutItem):</b></p>
     * <ul>
     * <li><b>NONE</b> - Nothing is returned (default, best performance)</li>
     * <li><b>ALL_OLD</b> - Returns all attributes of the replaced item, if one existed</li>
     * </ul>
     * <p>The {@code UPDATED_OLD} / {@code ALL_NEW} / {@code UPDATED_NEW} values apply to
     * {@code UpdateItem}, not to {@code PutItem}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> newItem = Map.of(
     *     "userId", AttributeValue.fromS("user123"),
     *     "name", AttributeValue.fromS("John Updated"),
     *     "version", AttributeValue.fromN("2")
     * );
     *
     * CompletableFuture<PutItemResponse> future =
     *     executor.putItem("Users", newItem, "ALL_OLD");
     *
     * future.thenAccept(response -> {
     *         Map<String, AttributeValue> oldAttributes = response.attributes();
     *         if (!oldAttributes.isEmpty()) {
     *             System.out.println("Previous item: " + oldAttributes);
     *         } else {
     *             System.out.println("Item was newly created");
     *         }
     *     })
     *     .exceptionally(ex -> {
     *         logger.error("Put item failed", ex);
     *         return null;
     *     });
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table to put the item into; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param item the item to put, as a map of attribute names to AttributeValue objects. Must not be null.
     * @param returnValues specifies what values to return for PutItem: {@code "NONE"} or {@code "ALL_OLD"}
     * @return a CompletableFuture containing the PutItemResponse with the requested return values;
     *         completes exceptionally (wrapped in {@link java.util.concurrent.CompletionException})
     *         with a {@link software.amazon.awssdk.services.dynamodb.model.DynamoDbException} if
     *         DynamoDB rejects the request (a null/empty {@code tableName} or a null {@code item}
     *         fails service-side validation)
     * @see #putItem(String, Map)
     */
    public CompletableFuture<PutItemResponse> putItem(final String tableName, final Map<String, AttributeValue> item, final String returnValues) {
        final PutItemRequest putItemRequest = PutItemRequest.builder().tableName(tableName).item(item).returnValues(returnValues).build();

        return putItem(putItemRequest);
    }

    /**
     * Asynchronously puts an item using a complete PutItemRequest with AWS SDK v2.
     *
     * <p>This method provides maximum flexibility by accepting a fully configured PutItemRequest.
     * You can specify all DynamoDB PutItem parameters including condition expressions,
     * expression attribute names/values, return value specifications, and capacity monitoring.</p>
     *
     * <p><b>Advanced Features Available:</b></p>
     * <ul>
     * <li>Conditional puts with condition expressions</li>
     * <li>Expression attribute names for reserved words</li>
     * <li>Expression attribute values for dynamic conditions</li>
     * <li>Return consumed capacity for monitoring</li>
     * <li>Return item collection metrics</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * PutItemRequest request = PutItemRequest.builder()
     *     .tableName("Users")
     *     .item(Map.of(
     *         "userId", AttributeValue.fromS("user123"),
     *         "email", AttributeValue.fromS("user@example.com"),
     *         "version", AttributeValue.fromN("1")
     *     ))
     *     .conditionExpression("attribute_not_exists(userId)")  // Only create if new
     *     .returnValues(ReturnValue.ALL_OLD)
     *     .returnConsumedCapacity(ReturnConsumedCapacity.TOTAL)
     *     .build();
     *
     * CompletableFuture<PutItemResponse> future = executor.putItem(request);
     *
     * future.thenAccept(response -> {
     *         System.out.println("Consumed capacity: " + response.consumedCapacity().capacityUnits());
     *     })
     *     .exceptionally(ex -> {
     *         if (ex.getCause() instanceof ConditionalCheckFailedException) {
     *             System.err.println("User already exists");
     *         }
     *         return null;
     *     });
     * }</pre>
     *
     * @param putItemRequest the complete PutItemRequest with all parameters configured. Must not be null.
     * @return a {@code CompletableFuture} that completes with the {@link PutItemResponse}, or
     *         completes exceptionally (wrapped in {@link java.util.concurrent.CompletionException})
     *         on SDK error — common causes include
     *         {@link software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException}
     * @throws IllegalArgumentException if {@code putItemRequest} is null — it is rejected before the request is sent, so this is thrown
     *         synchronously instead of being reported through the returned {@code CompletableFuture}
     * @see PutItemRequest
     * @see PutItemResponse
     */
    public CompletableFuture<PutItemResponse> putItem(final PutItemRequest putItemRequest) throws IllegalArgumentException {
        N.checkArgNotNull(putItemRequest, cs.putItemRequest);

        return dynamoDBClient.putItem(putItemRequest);
    }

    /**
     * Package-private overload that converts a Java entity object to a DynamoDB item via
     * {@link com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor#toItem(Object)} and then puts it
     * into {@code tableName}.
     *
     * <p>This overload is not exposed publicly because the {@code Object} parameter would clash with
     * {@link #putItem(String, Map)} and create overload-resolution ambiguity for callers passing a
     * {@code Map}-typed entity. Public callers should serialize their entity to a
     * {@code Map<String, AttributeValue>} via {@code DynamoDBExecutor.toItem(...)} and use
     * {@link #putItem(String, Map)} directly, or go through {@link Mapper}.</p>
     *
     * @param tableName the name of the DynamoDB table to put the item into; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param entity the entity object to convert and store; must not be null
     * @return a CompletableFuture containing the PutItemResponse with operation metadata
     * @throws IllegalArgumentException if {@code entity} is {@code null}, is not an Entity, Map, or Object[], is an Object[] with an odd length or a
     *         non-String or empty name (or a {@code Map} entity has a {@code null} or empty key), or if a value being converted is {@code Float.NaN},
     *         {@code Double.NaN}, or a floating-point infinity
     * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
     * @see #putItem(String, Object, String)
     * @see #putItem(String, Map)
     */
    CompletableFuture<PutItemResponse> putItem(final String tableName, final Object entity) throws IllegalArgumentException, RuntimeException {
        return putItem(tableName, toItem(entity));
    }

    /**
     * Package-private overload that converts a Java entity object to a DynamoDB item via
     * {@link com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor#toItem(Object)}, puts it into
     * {@code tableName}, and applies {@code returnValues}.
     *
     * <p>This overload is not exposed publicly for the same reason as
     * {@link #putItem(String, Object)} — the {@code Object} parameter would clash with the
     * {@code Map}-accepting public entry point. For DynamoDB v2 the valid values for
     * {@code returnValues} on a {@code PutItem} are only {@code "NONE"} and {@code "ALL_OLD"} (the
     * {@code UPDATED_*}/{@code ALL_NEW} forms apply to {@code UpdateItem}).</p>
     *
     * @param tableName the name of the DynamoDB table to put the item into; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param entity the entity object to convert and store; must not be null
     * @param returnValues {@code "NONE"} (default) or {@code "ALL_OLD"} to retrieve the previous item
     * @return a CompletableFuture containing the PutItemResponse with requested return values
     * @throws IllegalArgumentException if {@code entity} is {@code null}, is not an Entity, Map, or Object[], is an Object[] with an odd length or a
     *         non-String or empty name (or a {@code Map} entity has a {@code null} or empty key), or if a value being converted is {@code Float.NaN},
     *         {@code Double.NaN}, or a floating-point infinity
     * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
     * @see #putItem(String, Object)
     * @see #putItem(String, Map, String)
     */
    CompletableFuture<PutItemResponse> putItem(final String tableName, final Object entity, final String returnValues)
            throws IllegalArgumentException, RuntimeException {
        return putItem(tableName, toItem(entity), returnValues);
    }

    /**
     * Asynchronously performs batch write operations on DynamoDB tables.
     *
     * <p>This method efficiently writes or deletes multiple items across one or more tables
     * in a single request. Each table can have a mix of put and delete operations.
     * Batch writes are atomic at the item level but not at the batch level.</p>
     *
     * <p><b>Batch Write Limits:</b></p>
     * <ul>
     * <li>Maximum 25 write requests per batch</li>
     * <li>Maximum 16 MB total request size</li>
     * <li>Maximum 400 KB per individual item</li>
     * <li>No conditional expressions supported</li>
     * <li>No return values for individual operations</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, List<WriteRequest>> requestItems = new HashMap<>();
     * List<WriteRequest> userWrites = new ArrayList<>();
     *
     * // Add put requests
     * userWrites.add(WriteRequest.builder()
     *     .putRequest(PutRequest.builder()
     *         .item(Map.of(
     *             "userId", AttributeValue.fromS("user1"),
     *             "name", AttributeValue.fromS("Alice")
     *         ))
     *         .build())
     *     .build());
     *
     * // Add delete requests
     * userWrites.add(WriteRequest.builder()
     *     .deleteRequest(DeleteRequest.builder()
     *         .key(Map.of("userId", AttributeValue.fromS("user2")))
     *         .build())
     *     .build());
     *
     * requestItems.put("Users", userWrites);
     *
     * executor.batchWriteItem(requestItems)
     *     .thenAccept(response -> {
     *         if (response.unprocessedItems().isEmpty()) {
     *             System.out.println("All items processed successfully");
     *         } else {
     *             System.out.println("Some items were not processed");
     *             // Retry unprocessed items
     *         }
     *     });
     * }</pre>
     *
     * @param requestItems map of table names to lists of write requests. Must not be null.
     * @return a CompletableFuture containing the BatchWriteItemResponse with unprocessed items if any;
     *         completes exceptionally (wrapped in {@link java.util.concurrent.CompletionException})
     *         with a {@link software.amazon.awssdk.services.dynamodb.model.DynamoDbException} if
     *         DynamoDB rejects the request (a null {@code requestItems} or a batch exceeding
     *         DynamoDB's limits fails with a service {@code ValidationException})
     */
    public CompletableFuture<BatchWriteItemResponse> batchWriteItem(final Map<String, List<WriteRequest>> requestItems) {
        final BatchWriteItemRequest batchWriteItemRequest = BatchWriteItemRequest.builder().requestItems(requestItems).build();

        return batchWriteItem(batchWriteItemRequest);
    }

    /**
     * Asynchronously performs batch write operations using a custom BatchWriteItemRequest.
     *
     * <p>This method provides full control over batch write operations, allowing specification
     * of all parameters including return consumed capacity and metrics. Useful for complex
     * batch operations across multiple tables with detailed monitoring requirements.</p>
     *
     * <p><b>Advanced Features:</b></p>
     * <ul>
     * <li>Mixed put and delete operations</li>
     * <li>Operations across multiple tables</li>
     * <li>Consumed capacity reporting</li>
     * <li>Item collection metrics for local secondary indexes</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * BatchWriteItemRequest request = BatchWriteItemRequest.builder()
     *     .requestItems(createBatchWriteRequests())
     *     .returnConsumedCapacity(ReturnConsumedCapacity.TOTAL)
     *     .returnItemCollectionMetrics(ReturnItemCollectionMetrics.SIZE)
     *     .build();
     *
     * executor.batchWriteItem(request)
     *     .thenAccept(response -> {
     *         System.out.println("Total consumed capacity: " +
     *             response.consumedCapacity().stream()
     *                 .mapToDouble(c -> c.capacityUnits())
     *                 .sum());
     *
     *         if (!response.unprocessedItems().isEmpty()) {
     *             // Retry logic for unprocessed items
     *             retryUnprocessedItems(response.unprocessedItems());
     *         }
     *     });
     * }</pre>
     *
     * @param batchWriteItemRequest the complete BatchWriteItemRequest. Must not be null.
     * @return a CompletableFuture containing BatchWriteItemResponse with operation results
     * @throws IllegalArgumentException if {@code batchWriteItemRequest} is null — it is rejected before the request is sent, so this is thrown
     *         synchronously instead of being reported through the returned {@code CompletableFuture}
     */
    public CompletableFuture<BatchWriteItemResponse> batchWriteItem(final BatchWriteItemRequest batchWriteItemRequest) throws IllegalArgumentException {
        N.checkArgNotNull(batchWriteItemRequest, cs.batchWriteItemRequest);

        return dynamoDBClient.batchWriteItem(batchWriteItemRequest);
    }

    /**
     * Asynchronously updates an item in DynamoDB table using attribute updates with AWS SDK v2.
     *
     * <p>This method modifies an existing item by specifying which attributes to update using
     * AttributeValueUpdate objects. Each update can use different actions (PUT, ADD, DELETE)
     * to modify attributes in various ways. If the item doesn't exist, a new item is created
     * with the specified attributes (unless a condition expression prevents it).</p>
     *
     * <p><b>Update Actions:</b></p>
     * <ul>
     * <li><b>PUT</b> - Set attribute to new value (replace existing)</li>
     * <li><b>ADD</b> - Add to numeric values or add elements to sets</li>
     * <li><b>DELETE</b> - Remove attribute or remove elements from sets</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> key = DynamoDBExecutor.asKey("userId", "user123");
     *
     * Map<String, AttributeValueUpdate> updates = new HashMap<>();
     * updates.put("loginCount", AttributeValueUpdate.builder()
     *     .value(AttributeValue.fromN("1"))
     *     .action(AttributeAction.ADD)
     *     .build());
     * updates.put("lastLogin", AttributeValueUpdate.builder()
     *     .value(AttributeValue.fromS(Instant.now().toString()))
     *     .action(AttributeAction.PUT)
     *     .build());
     *
     * CompletableFuture<UpdateItemResponse> future =
     *     executor.updateItem("Users", key, updates);
     *
     * future.thenAccept(response -> {
     *         System.out.println("Item updated successfully");
     *     })
     *     .exceptionally(ex -> {
     *         logger.error("Update failed", ex);
     *         return null;
     *     });
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table containing the item to update; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param key the primary key of the item to update, must include all key attributes. Must not be null.
     * @param attributeUpdates a map of attribute names to AttributeValueUpdate objects specifying the updates. A {@code null} or
     *        empty map is not rejected: the request then updates nothing, and DynamoDB creates an item holding only the key
     *        attributes when none exists
     * @return a CompletableFuture containing the UpdateItemResponse with operation metadata;
     *         completes exceptionally (wrapped in {@link java.util.concurrent.CompletionException})
     *         with a {@link software.amazon.awssdk.services.dynamodb.model.DynamoDbException} if
     *         DynamoDB rejects the request (a null/empty {@code tableName} or a null {@code key}
     *         fails service-side validation)
     * @see AttributeValueUpdate
     */
    public CompletableFuture<UpdateItemResponse> updateItem(final String tableName, final Map<String, AttributeValue> key,
            final Map<String, AttributeValueUpdate> attributeUpdates) {
        final UpdateItemRequest updateItemRequest = UpdateItemRequest.builder().tableName(tableName).key(key).attributeUpdates(attributeUpdates).build();

        return updateItem(updateItemRequest);
    }

    /**
     * Asynchronously updates an item with return value specification.
     *
     * <p>This method is similar to {@link #updateItem(String, Map, Map)} but allows
     * specifying which values to return after the update. This is useful for retrieving
     * the updated values or the old values for audit purposes.</p>
     *
     * <p><b>Return Value Options:</b></p>
     * <ul>
     * <li><b>NONE</b> - No values returned (default)</li>
     * <li><b>ALL_OLD</b> - All attributes before the update</li>
     * <li><b>UPDATED_OLD</b> - Only updated attributes before the update</li>
     * <li><b>ALL_NEW</b> - All attributes after the update</li>
     * <li><b>UPDATED_NEW</b> - Only updated attributes after the update</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> key = DynamoDBExecutor.asKey("userId", "user123");
     * Map<String, AttributeValueUpdate> updates = createUpdates();
     *
     * executor.updateItem("Users", key, updates, "ALL_NEW")
     *     .thenAccept(response -> {
     *         Map<String, AttributeValue> newAttributes = response.attributes();
     *         System.out.println("Updated user: " + newAttributes);
     *     });
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param key the primary key of the item to update. Must not be null.
     * @param attributeUpdates map of updates to apply. A {@code null} or empty map is not rejected: the request then updates
     *        nothing, and DynamoDB creates an item holding only the key attributes when none exists
     * @param returnValues specifies which values to return
     * @return a CompletableFuture containing the UpdateItemResponse with the requested values;
     *         completes exceptionally (wrapped in {@link java.util.concurrent.CompletionException})
     *         with a {@link software.amazon.awssdk.services.dynamodb.model.DynamoDbException} if
     *         DynamoDB rejects the request (a null/empty {@code tableName} or a null {@code key}
     *         fails service-side validation)
     */
    public CompletableFuture<UpdateItemResponse> updateItem(final String tableName, final Map<String, AttributeValue> key,
            final Map<String, AttributeValueUpdate> attributeUpdates, final String returnValues) {
        final UpdateItemRequest updateItemRequest = UpdateItemRequest.builder()
                .tableName(tableName)
                .key(key)
                .attributeUpdates(attributeUpdates)
                .returnValues(returnValues)
                .build();

        return updateItem(updateItemRequest);
    }

    /**
     * Asynchronously updates an item using a complete UpdateItemRequest with AWS SDK v2.
     *
     * <p>This method provides maximum flexibility for update operations by accepting a fully
     * configured UpdateItemRequest. You can use modern expression-based updates, conditional
     * updates, and access all advanced DynamoDB update features.</p>
     *
     * <p><b>Advanced Update Features:</b></p>
     * <ul>
     * <li>Update expressions for modern, efficient updates</li>
     * <li>Condition expressions for conditional updates</li>
     * <li>Expression attribute names and values</li>
     * <li>Atomic counters and set operations</li>
     * <li>Return value specifications</li>
     * <li>Capacity consumption monitoring</li>
     * </ul>
     *
     * <p><b>Usage Example with Update Expressions:</b></p>
     * <pre>{@code
     * UpdateItemRequest request = UpdateItemRequest.builder()
     *     .tableName("Users")
     *     .key(DynamoDBExecutor.asKey("userId", "user123"))
     *     .updateExpression("SET #name = :name, #updated = :time ADD #loginCount :inc")
     *     .conditionExpression("attribute_exists(userId)")  // Only update if exists
     *     .expressionAttributeNames(Map.of(
     *         "#name", "userName",
     *         "#updated", "lastUpdated",
     *         "#loginCount", "loginCount"
     *     ))
     *     .expressionAttributeValues(Map.of(
     *         ":name", AttributeValue.fromS("John Updated"),
     *         ":time", AttributeValue.fromN(String.valueOf(Instant.now().toEpochMilli())),
     *         ":inc", AttributeValue.fromN("1")
     *     ))
     *     .returnValues(ReturnValue.UPDATED_NEW)
     *     .build();
     *
     * CompletableFuture<UpdateItemResponse> future = executor.updateItem(request);
     *
     * future.thenAccept(response -> {
     *         Map<String, AttributeValue> updatedAttrs = response.attributes();
     *         System.out.println("Updated attributes: " + updatedAttrs);
     *     })
     *     .exceptionally(ex -> {
     *         if (ex.getCause() instanceof ConditionalCheckFailedException) {
     *             System.err.println("Item doesn't exist for update");
     *         }
     *         return null;
     *     });
     * }</pre>
     *
     * @param updateItemRequest the complete UpdateItemRequest with all parameters configured. Must not be null.
     * @return a CompletableFuture containing the UpdateItemResponse with operation results
     * @throws IllegalArgumentException if {@code updateItemRequest} is null — it is rejected before the request is sent, so this is thrown
     *         synchronously instead of being reported through the returned {@code CompletableFuture}
     * @see UpdateItemRequest
     * @see UpdateItemResponse
     */
    public CompletableFuture<UpdateItemResponse> updateItem(final UpdateItemRequest updateItemRequest) throws IllegalArgumentException {
        N.checkArgNotNull(updateItemRequest, cs.updateItemRequest);

        return dynamoDBClient.updateItem(updateItemRequest);
    }

    /**
     * Asynchronously deletes an item from DynamoDB table.
     *
     * <p>This method removes an item from the specified table using its primary key.
     * DynamoDB's {@code DeleteItem} is idempotent — deleting a non-existent item completes
     * successfully without error. By default, no information about the deleted item is returned;
     * use {@link #deleteItem(String, Map, String)} with {@code "ALL_OLD"} to recover it.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> key = Map.of(
     *     "userId", AttributeValue.fromS("user123")
     * );
     *
     * executor.deleteItem("Users", key)
     *     .thenAccept(response -> {
     *         System.out.println("Item deleted successfully");
     *     })
     *     .exceptionally(ex -> {
     *         logger.error("Delete failed", ex);
     *         return null;
     *     });
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param key the primary key of the item to delete. Must include all key attributes. Must not be null.
     * @return a CompletableFuture containing the DeleteItemResponse with operation metadata;
     *         completes exceptionally (wrapped in {@link java.util.concurrent.CompletionException})
     *         with a {@link software.amazon.awssdk.services.dynamodb.model.DynamoDbException} if
     *         DynamoDB rejects the request (a null/empty {@code tableName} or a null {@code key}
     *         fails service-side validation)
     */
    public CompletableFuture<DeleteItemResponse> deleteItem(final String tableName, final Map<String, AttributeValue> key) {
        final DeleteItemRequest deleteItemRequest = DeleteItemRequest.builder().tableName(tableName).key(key).build();

        return deleteItem(deleteItemRequest);
    }

    /**
     * Asynchronously deletes an item with return value specification.
     *
     * <p>This method deletes an item and optionally returns the attributes of the deleted item.
     * This is useful for audit trails or confirming what was actually deleted.</p>
     *
     * <p><b>Return Value Options:</b></p>
     * <ul>
     * <li><b>NONE</b> - No values returned (default)</li>
     * <li><b>ALL_OLD</b> - All attributes of the deleted item</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, AttributeValue> key = DynamoDBExecutor.asKey("userId", "user123");
     *
     * executor.deleteItem("Users", key, "ALL_OLD")
     *     .thenAccept(response -> {
     *         Map<String, AttributeValue> deletedItem = response.attributes();
     *         if (!deletedItem.isEmpty()) {
     *             System.out.println("Deleted user: " + deletedItem.get("userId").s());
     *             archiveDeletedUser(deletedItem);
     *         } else {
     *             System.out.println("Item didn't exist");
     *         }
     *     });
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table; not checked locally: DynamoDB rejects a {@code null} or empty name
     * @param key the primary key of the item to delete. Must not be null.
     * @param returnValues specifies whether to return the deleted item: "NONE" or "ALL_OLD"
     * @return a CompletableFuture containing the DeleteItemResponse with the requested values;
     *         completes exceptionally (wrapped in {@link java.util.concurrent.CompletionException})
     *         with a {@link software.amazon.awssdk.services.dynamodb.model.DynamoDbException} if
     *         DynamoDB rejects the request (a null/empty {@code tableName} or a null {@code key}
     *         fails service-side validation)
     */
    public CompletableFuture<DeleteItemResponse> deleteItem(final String tableName, final Map<String, AttributeValue> key, final String returnValues) {
        final DeleteItemRequest deleteItemRequest = DeleteItemRequest.builder().tableName(tableName).key(key).returnValues(returnValues).build();

        return deleteItem(deleteItemRequest);
    }

    /**
     * Asynchronously deletes an item using a custom DeleteItemRequest.
     *
     * <p>This method provides full control over the delete operation, allowing specification
     * of conditional expressions, return values, and consumed capacity reporting.</p>
     *
     * <p><b>Advanced Features:</b></p>
     * <ul>
     * <li>Conditional deletes with condition expressions</li>
     * <li>Return deleted item attributes</li>
     * <li>Consumed capacity reporting</li>
     * <li>Expression attribute names and values</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * DeleteItemRequest request = DeleteItemRequest.builder()
     *     .tableName("Users")
     *     .key(DynamoDBExecutor.asKey("userId", "user123"))
     *     .conditionExpression("attribute_exists(userId) AND #status = :inactive")
     *     .expressionAttributeNames(Map.of("#status", "status"))
     *     .expressionAttributeValues(Map.of(
     *         ":inactive", AttributeValue.fromS("INACTIVE")
     *     ))
     *     .returnValues(ReturnValue.ALL_OLD)
     *     .returnConsumedCapacity(ReturnConsumedCapacity.TOTAL)
     *     .build();
     *
     * executor.deleteItem(request)
     *     .thenAccept(response -> {
     *         System.out.println("Deleted inactive user");
     *         System.out.println("Consumed capacity: " + response.consumedCapacity());
     *     })
     *     .exceptionally(ex -> {
     *         if (ex.getCause() instanceof ConditionalCheckFailedException) {
     *             System.err.println("User is not inactive or doesn't exist");
     *         }
     *         return null;
     *     });
     * }</pre>
     *
     * @param deleteItemRequest the complete DeleteItemRequest. Must not be null.
     * @return a CompletableFuture containing DeleteItemResponse with operation results
     * @throws IllegalArgumentException if {@code deleteItemRequest} is null — it is rejected before the request is sent, so this is thrown
     *         synchronously instead of being reported through the returned {@code CompletableFuture}
     */
    public CompletableFuture<DeleteItemResponse> deleteItem(final DeleteItemRequest deleteItemRequest) throws IllegalArgumentException {
        N.checkArgNotNull(deleteItemRequest, cs.deleteItemRequest);

        return dynamoDBClient.deleteItem(deleteItemRequest);
    }

    /**
     * Asynchronously executes a query and returns matching items as a list of Maps.
     *
     * <p>This method performs a Query operation that retrieves items matching the partition key
     * and any specified filter conditions. When the caller has not set
     * {@code exclusiveStartKey} on the request, the method auto-paginates and concatenates every
     * returned page into a single list, which is convenient but may consume significant memory
     * for large result sets. If {@code exclusiveStartKey} <i>is</i> set, only the single page
     * returned by DynamoDB is materialized.</p>
     *
     * <p><b>Important Notes:</b></p>
     * <ul>
     * <li>Auto-paginates only when the caller has not set {@code exclusiveStartKey}</li>
     * <li>A {@code limit} set on the request is only the page size: auto-pagination still reads every matching item</li>
     * <li>May perform multiple API calls for large result sets</li>
     * <li>Results are loaded entirely into memory</li>
     * <li>Consider using {@link #stream(QueryRequest)} for large datasets</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * QueryRequest queryRequest = QueryRequest.builder()
     *     .tableName("Orders")
     *     .keyConditionExpression("customerId = :customerId")
     *     .expressionAttributeValues(Map.of(
     *         ":customerId", AttributeValue.fromS("CUSTOMER123")
     *     ))
     *     .build();
     *
     * // Typical: every matching item as a Map (when no exclusive start key is supplied)
     * CompletableFuture<List<Map<String, Object>>> future = executor.list(queryRequest);
     * List<Map<String, Object>> orders = future.get();   // e.g. [{orderId=ORD-1}, ...]; blocks
     *
     * // Edge: no matches -> an empty list (never null)
     * // orders.isEmpty() == true when the partition key has no items
     *
     * future.thenAccept(items -> {
     *     System.out.println("Found " + items.size() + " orders");
     *     items.forEach(order ->
     *         System.out.println("Order: " + order.get("orderId")));
     * });
     * }</pre>
     *
     * <p><b>Threading note:</b> same as {@link #list(QueryRequest, Class)}: auto-paginating response conversion runs on the
     * configured {@code pageExecutor} (by default {@code CompletableFuture}'s default asynchronous executor; see the class
     * documentation), while a single-page request (with a non-empty {@code exclusiveStartKey}) converts on the client's response
     * thread. Completing the returned future early (for example with {@code cancel(...)} or {@code orTimeout(...)}) cancels the
     * in-flight page request and stops pagination so no further page is requested.</p>
     *
     * @param queryRequest the QueryRequest with all parameters configured. Must not be null.
     * @return a CompletableFuture containing the matching items materialized under the pagination
     *         behavior above, represented as Maps; an empty list when the query matches nothing (or the client completes with
     *         no response at all). A null response ends the result there, as for {@link #list(QueryRequest, Class)}. A failed page
     *         request, or a failure converting an item to a Map, fails the future with that exception wrapped in
     *         {@link java.util.concurrent.CompletionException}
     * @throws IllegalArgumentException if queryRequest is null
     * @see #list(QueryRequest, Class)
     * @see #stream(QueryRequest)
     */
    public CompletableFuture<List<Map<String, Object>>> list(final QueryRequest queryRequest) throws IllegalArgumentException {
        return list(queryRequest, PROP_MAP_TYPE);
    }

    /**
     * Asynchronously executes a query and returns matching items as a list of typed objects.
     *
     * <p>This method performs a Query operation and converts the results to instances of the
     * specified target class. It automatically handles pagination when no exclusive start key is
     * supplied. This provides type safety and automatic object mapping for entity classes.</p>
     *
     * <p><b>Pagination Behavior:</b></p>
     * <ul>
     * <li>Automatically fetches all pages of results when {@code exclusiveStartKey} is NOT set on
     *     the request; if the caller has set it, only the single page returned is materialized</li>
     * <li>A {@code limit} set on the request is only the page size, not a cap on the result: auto-pagination still fetches
     *     every matching item (use {@link #stream(QueryRequest, Class)} with {@code Stream.limit(...)} to stop early)</li>
     * <li>Continues until no more items are available</li>
     * <li>All results loaded into memory at once</li>
     * <li>May timeout for very large result sets</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * QueryRequest queryRequest = QueryRequest.builder()
     *     .tableName("Orders")
     *     .indexName("customer-date-index")
     *     .keyConditionExpression("customerId = :id AND orderDate > :date")
     *     .expressionAttributeValues(Map.of(
     *         ":id", AttributeValue.fromS("CUSTOMER123"),
     *         ":date", AttributeValue.fromS("2024-01-01")
     *     ))
     *     .scanIndexForward(false)  // Most recent first
     *     .build();
     *
     * CompletableFuture<List<Order>> future = executor.list(queryRequest, Order.class);
     * future.thenAccept(orders -> {
     *     System.out.println("Found " + orders.size() + " recent orders");
     *     orders.forEach(order -> processOrder(order));
     * });
     * }</pre>
     *
     * <p><b>Threading note:</b> auto-paginating response conversion runs on the configured {@code pageExecutor} (by default
     * {@code CompletableFuture}'s default asynchronous executor; see the class documentation), while a single-page request
     * (with a non-empty {@code exclusiveStartKey}) converts directly on the client's response thread. Auto-pagination composes the
     * asynchronous page requests without blocking a worker thread. Completing the returned future early (for example with
     * {@code cancel(...)} or {@code orTimeout(...)}) cancels the in-flight page request and stops pagination so no further page
     * is requested. Every page is converted with the same row mapper straight into the result list, exactly as the synchronous
     * {@link DynamoDBExecutor#list(QueryRequest, Class)} converts its pages, so the two return identical rows for the
     * same responses.</p>
     *
     * @param <T> the type of objects to return
     * @param queryRequest the QueryRequest with query parameters. Must not be null.
     * @param targetClass the class to convert results to. Must not be null.
     * @return a CompletableFuture containing the matching items materialized under the pagination
     *         behavior above as typed objects; an empty list when the query matches nothing (or the client completes with no
     *         response at all). A null response ends the result there: for the first page the list is empty, for a later page
     *         the list holds the rows of the pages before it and no further page is requested. A failed page request, or an item
     *         that cannot be converted to {@code targetClass} (for example a multi-attribute item for a single-value type), fails
     *         the future with that exception wrapped in {@link java.util.concurrent.CompletionException}
     * @throws IllegalArgumentException if queryRequest or targetClass is null
     */
    public <T> CompletableFuture<List<T>> list(final QueryRequest queryRequest, final Class<T> targetClass) throws IllegalArgumentException {
        N.checkArgNotNull(queryRequest, cs.queryRequest);
        N.checkArgNotNull(targetClass, cs.targetClass);

        return queryRows(queryRequest, targetClass, rows -> rows);
    }

    private <T, R> CompletableFuture<R> queryRows(final QueryRequest request, final Class<T> targetClass, final Function<List<T>, R> finish) {
        final Function<Map<String, AttributeValue>, T> mapper = createRowMapper(targetClass);
        final ArrayList<T> rows = new ArrayList<>();
        return queryPages(request, items -> addRows(items, mapper, rows), () -> finish.apply(rows));
    }

    private <R> CompletableFuture<R> queryPages(final QueryRequest request, final Consumer<List<Map<String, AttributeValue>>> addPage,
            final Supplier<R> finish) {
        // Single-page requests (explicit exclusiveStartKey) never recurse, so compose directly on
        // the SDK response thread without an unnecessary pageExecutor hop.
        if (N.notEmpty(request.exclusiveStartKey())) {
            final CompletableFuture<QueryResponse> pageFuture = dynamoDBClient.query(request);
            final CompletableFuture<R> result = pageFuture.thenApply(page -> {
                if (page != null) {
                    addPage.accept(page.items());
                }
                return finish.get();
            });
            result.whenComplete((ignored, error) -> {
                if (!pageFuture.isDone()) {
                    pageFuture.cancel(true);
                }
            });
            return result;
        }

        final CompletableFuture<R> result = new CompletableFuture<>();
        final AtomicReference<CompletableFuture<QueryResponse>> activePage = new AtomicReference<>();
        // Propagate caller cancellation or timeout to whichever SDK page request is currently in flight.
        result.whenComplete((ignored, error) -> {
            final CompletableFuture<QueryResponse> inFlight = activePage.getAndSet(null);
            if (inFlight != null && !inFlight.isDone()) {
                inFlight.cancel(true);
            }
        });
        queryPage(request, addPage, finish, result, activePage, new PageCallbacks());
        return result;
    }

    // One instance per query. A page can submit just one successor, so a single pending slot suffices.
    // An inline executor (including CallerRunsPolicy) may submit that successor before the current
    // callback returns. Let the running callback drain it, keeping stack depth independent of page count.
    private final class PageCallbacks implements Executor {
        private final AtomicInteger outstanding = new AtomicInteger();
        private Runnable pending;

        @Override
        public void execute(final Runnable task) {
            pageExecutor.execute(() -> {
                pending = task;
                // The counter also publishes the pending task if a different thread took the next page.
                if (outstanding.getAndIncrement() == 0) {
                    do {
                        final Runnable current = pending;
                        pending = null;
                        current.run();
                    } while (outstanding.decrementAndGet() != 0);
                }
            });
        }
    }

    // Each callback schedules at most one successor. Keeping only the caller's future avoids a chain of
    // dependent futures spanning the entire query and lets cancellation or timeout cancel the active page and stop further reads.
    private <R> void queryPage(final QueryRequest request, final Consumer<List<Map<String, AttributeValue>>> addPage, final Supplier<R> finish,
            final CompletableFuture<R> result, final AtomicReference<CompletableFuture<QueryResponse>> activePage, final Executor callbacks) {
        // Cancellation or timeout can win while the preceding page's key is read and the next
        // request is copied. Check at dispatch as well as on arrival, before starting another read.
        if (result.isDone()) {
            return;
        }

        final CompletableFuture<QueryResponse> pageFuture = dynamoDBClient.query(request);
        activePage.set(pageFuture);
        // Re-check after publishing activePage so a concurrent cancel/timeout before set() cannot miss this page.
        if (result.isDone()) {
            if (pageFuture != null && activePage.compareAndSet(pageFuture, null)) {
                pageFuture.cancel(true);
            }
            return;
        }

        pageFuture.thenAcceptAsync(page -> {
            activePage.compareAndSet(pageFuture, null);
            if (result.isDone()) {
                return;
            }

            if (page != null) {
                addPage.accept(page.items());

                if (result.isDone()) {
                    return;
                }

                final Map<String, AttributeValue> next = page.lastEvaluatedKey();
                if (N.notEmpty(next)) {
                    queryPage(request.copy(builder -> builder.exclusiveStartKey(next)), addPage, finish, result, activePage, callbacks);
                    return;
                }
            }

            if (!result.isDone()) {
                result.complete(finish.get());
            }
        }, callbacks).exceptionally(failure -> {
            activePage.compareAndSet(pageFuture, null);
            // Preserve the dependent stage's exception for get(), join() and failure handlers.
            result.completeExceptionally(failure);
            return null;
        });
    }

    /**
     * Asynchronously executes a query and returns results as a {@link Dataset}.
     *
     * <p>This method performs a Query operation and materializes the rows into a {@code Dataset},
     * which provides rich functionality for data manipulation, filtering, grouping, and aggregation.
     * Like {@link #list(QueryRequest)}, the call auto-paginates and concatenates pages only when
     * the caller has not set {@code exclusiveStartKey} on the request.</p>
     *
     * <p><b>Dataset Features:</b></p>
     * <ul>
     * <li>Column-based operations</li>
     * <li>Grouping and aggregation</li>
     * <li>Filtering and transformation</li>
     * <li>SQL-like operations on results</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * QueryRequest queryRequest = QueryRequest.builder()
     *     .tableName("Sales")
     *     .keyConditionExpression("storeId = :storeId")
     *     .expressionAttributeValues(Map.of(
     *         ":storeId", AttributeValue.fromS("STORE001")
     *     ))
     *     .build();
     *
     * // Typical: rows materialized into a Dataset (here as raw attribute-name -> value maps)
     * CompletableFuture<Dataset> future = executor.query(queryRequest);
     * Dataset ds = future.get();   // one row per matching item; empty Dataset when none match
     * // Edge: matching items without any attribute (e.g. a projection of attributes they lack) give an empty Dataset too,
     * // because a Dataset without columns has no rows
     *
     * future.thenAccept(dataset -> {
     *         // Group sales by product and sum amounts. Map rows hold numeric (N) attributes as their
     *         // raw number String, so parse them (a (Number) cast would throw ClassCastException)
     *         Dataset grouped = dataset.groupBy("productId", "amount", "totalAmount",
     *             Collectors.summingDouble(v -> Double.parseDouble((String) v)));
     *
     *         System.out.println("Sales by product:");
     *         grouped.println();
     *     });
     * }</pre>
     *
     * <p><b>Threading note:</b> auto-paginating response conversion runs on the configured {@code pageExecutor} (by default
     * {@code CompletableFuture}'s default asynchronous executor; see the class documentation), while a single-page request
     * (with a non-empty {@code exclusiveStartKey}) converts directly on the client's response thread. Auto-pagination composes the
     * asynchronous page requests without blocking a worker thread. Completing the returned future early (for example with
     * {@code cancel(...)} or {@code orTimeout(...)}) cancels the in-flight page request and stops pagination so no further page
     * is requested.</p>
     *
     * @param queryRequest the QueryRequest with query parameters. Must not be null.
     * @return a CompletableFuture containing a Dataset with results materialized under the same
     *         pagination behavior as {@link #list(QueryRequest)}; empty when the query matches nothing, and also when no returned
     *         item has any attribute, because a Dataset without columns has no rows. A failed page request, or a failure
     *         converting an item to a Map, fails the future with that exception wrapped in
     *         {@link java.util.concurrent.CompletionException}
     * @throws IllegalArgumentException if queryRequest is null
     * @see #query(QueryRequest, Class)
     */
    public CompletableFuture<Dataset> query(final QueryRequest queryRequest) throws IllegalArgumentException {
        return query(queryRequest, PROP_MAP_TYPE);
    }

    /**
     * Asynchronously executes a query and returns results as a typed Dataset.
     *
     * <p>This method performs a Query operation and returns results in a Dataset format
     * with type conversion to the specified class. This combines the benefits of Dataset
     * operations with type safety for entity classes.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * QueryRequest queryRequest = QueryRequest.builder()
     *     .tableName("Products")
     *     .indexName("category-price-index")
     *     .keyConditionExpression("category = :category")
     *     .filterExpression("price > :minPrice")
     *     .expressionAttributeValues(Map.of(
     *         ":category", AttributeValue.fromS("Electronics"),
     *         ":minPrice", AttributeValue.fromN("100")
     *     ))
     *     .build();
     *
     * executor.query(queryRequest, Product.class)
     *     .thenAccept(dataset -> {
     *         // Work with typed Product objects in Dataset
     *         double avgPrice = dataset.stream(Product.class)
     *             .mapToDouble(product -> product.getPrice())
     *             .average()
     *             .orElse(0.0);
     *
     *         System.out.println("Average price: $" + avgPrice);
     *     });
     * }</pre>
     *
     * <p><b>Automatic pagination:</b> When the caller has not set {@code exclusiveStartKey} on the
     * request, all pages are fetched and concatenated into the returned Dataset; if it was set,
     * only the single page returned by DynamoDB is materialized. A {@code limit} set on the request is only the page size:
     * auto-pagination still fetches every matching item.</p>
     *
     * <p><b>Threading note:</b> auto-paginating response conversion runs on the configured {@code pageExecutor} (by default
     * {@code CompletableFuture}'s default asynchronous executor; see the class documentation), while a single-page request
     * (with a non-empty {@code exclusiveStartKey}) converts directly on the client's response thread. Auto-pagination composes the
     * asynchronous page requests without blocking a worker thread. Completing the returned future early (for example with
     * {@code cancel(...)} or {@code orTimeout(...)}) cancels the in-flight page request and stops pagination so no further page
     * is requested.</p>
     *
     * @param queryRequest the QueryRequest with query parameters. Must not be null.
     * @param targetClass the row type for the Dataset; must not be null. Pass a {@link Map} subtype
     *                    (e.g. {@code Map.class}) to keep rows as raw maps of attribute name → value, or a bean class to map
     *                    each item to an entity whose properties are the columns. No other row type (an array, a collection
     *                    or a single-value type) can be turned into a Dataset, so this method throws for it before any request
     *                    is sent
     * @return a CompletableFuture that completes with a {@link Dataset} containing the query results. When the query matches
     *         nothing the Dataset is empty and has no columns, for a bean class too (its properties become the columns only of a
     *         non-empty result); for a {@link Map} type it is empty also when no returned item has any attribute, because a
     *         Dataset without columns has no rows. A failed page request, or an item that cannot be converted to a bean
     *         {@code targetClass}, fails the future with that exception wrapped in {@link java.util.concurrent.CompletionException}
     * @throws IllegalArgumentException if queryRequest or targetClass is null, or targetClass is neither a {@link Map} type nor a
     *         bean class (thrown by this call, before any request is sent, even if the query would match nothing)
     */
    public CompletableFuture<Dataset> query(final QueryRequest queryRequest, final Class<?> targetClass) throws IllegalArgumentException {
        N.checkArgNotNull(queryRequest, cs.queryRequest);
        N.checkArgNotNull(targetClass, cs.targetClass);
        // Fail at the call, like the other argument checks: N.newDataset would reject the row type only after every page was read.
        checkDatasetRowType(targetClass);

        if (Map.class.isAssignableFrom(targetClass)) {
            final ItemColumns<AttributeValue> columns = new ItemColumns<>(DynamoDBExecutor::toValue);
            return queryPages(queryRequest, columns::addPage, columns::finish);
        }

        return queryRows(queryRequest, targetClass, N::newDataset);
    }

    /**
     * Asynchronously executes a query and returns matching items as a memory-efficient Stream.
     *
     * <p>This method creates a lazy-loading Stream that fetches query results on-demand using
     * pagination. This is the preferred approach for processing large result sets as it minimizes
     * memory usage and allows for efficient processing of millions of items.</p>
     *
     * <p><b>Stream Benefits:</b></p>
     * <ul>
     * <li>Memory-efficient - loads data in pages as needed</li>
     * <li>Lazy evaluation - only fetches what you process</li>
     * <li>Functional processing with Stream API</li>
     * <li>Automatic pagination handling</li>
     * <li>Can be interrupted or limited easily</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * QueryRequest queryRequest = QueryRequest.builder()
     *     .tableName("Events")
     *     .keyConditionExpression("userId = :userId AND #timestamp > :since")
     *     .expressionAttributeNames(Map.of("#timestamp", "timestamp"))
     *     .expressionAttributeValues(Map.of(
     *         ":userId", AttributeValue.fromS("user123"),
     *         ":since", AttributeValue.fromN(String.valueOf(Instant.now().minus(30, ChronoUnit.DAYS).toEpochMilli()))
     *     ))
     *     .build();
     *
     * // Typical: a lazy Stream; terminal ops drive page fetches and block the consuming thread
     * CompletableFuture<Stream<Map<String, Object>>> future = executor.stream(queryRequest);
     * try (Stream<Map<String, Object>> eventStream = future.join()) {
     *     long recentEvents = eventStream
     *         .filter(event -> "ERROR".equals(event.get("level")))
     *         .limit(100)  // Process only first 100 errors
     *         .peek(event -> processErrorEvent(event))
     *         .count();
     *     System.out.println("Processed " + recentEvents + " error events");
     * }
     *
     * // Or materialize all matching rows into a list
     * List<Map<String, Object>> all;
     * try (Stream<Map<String, Object>> s = executor.stream(queryRequest).get()) {
     *     all = s.toList();
     * }
     * }</pre>
     *
     * @param queryRequest the QueryRequest with all parameters configured. Must not be null.
     * @return a CompletableFuture containing a Stream of matching items as Maps
     * @throws IllegalArgumentException if queryRequest is null
     * @see #stream(QueryRequest, Class)
     * @see #list(QueryRequest)
     */
    public CompletableFuture<Stream<Map<String, Object>>> stream(final QueryRequest queryRequest) throws IllegalArgumentException {
        return stream(queryRequest, PROP_MAP_TYPE);
    }

    /**
     * Asynchronously executes a query and returns matching items as a typed Stream.
     *
     * <p>This method creates a lazy-loading Stream that fetches query results on-demand
     * and converts them to instances of the specified target class. Combines memory
     * efficiency with type safety for large result sets.</p>
     *
     * <p><b>Pagination and Streaming:</b></p>
     * <ul>
     * <li>Pages are fetched as the stream is consumed</li>
     * <li>Each page requires a network call to DynamoDB</li>
     * <li>An {@code exclusiveStartKey} set on the request is only where the stream starts: it then follows
     *     {@code lastEvaluatedKey} through the last page (unlike {@link #list(QueryRequest, Class)}, which returns just that
     *     one page), and {@code limit} is the page size, not a cap on the streamed items</li>
     * <li>Stream can be interrupted at any point</li>
     * <li>Ideal for processing large datasets incrementally</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * QueryRequest queryRequest = QueryRequest.builder()
     *     .tableName("Transactions")
     *     .keyConditionExpression("accountId = :accountId")
     *     .filterExpression("amount > :threshold")
     *     .expressionAttributeValues(Map.of(
     *         ":accountId", AttributeValue.fromS("ACC123"),
     *         ":threshold", AttributeValue.fromN("1000")
     *     ))
     *     .build();
     *
     * CompletableFuture<Stream<Transaction>> future =
     *     executor.stream(queryRequest, Transaction.class);
     *
     * try (Stream<Transaction> transactionStream = future.join()) {
     *     // Process large transactions efficiently
     *     Map<String, Double> totals = transactionStream
     *         .collect(Collectors.groupingBy(
     *             Transaction::getCategory,
     *             Collectors.summingDouble(Transaction::getAmount)
     *         ));
     *
     *     totals.forEach((category, total) ->
     *         System.out.println(category + ": $" + total));
     * }
     * }</pre>
     *
     * <p><b>Threading note:</b> constructing the lazy {@link Stream} performs no I/O, so the returned
     * {@code CompletableFuture} is already completed on the calling thread without scheduling a background task;
     * the wrapped iterator then performs each page fetch synchronously inside the consumer's thread via a blocking
     * {@code dynamoDBClient.query(...).get()}, so terminal operations on the returned stream block
     * the consuming thread (do not consume the stream inside a non-blocking callback on an SDK response thread or
     * {@link java.util.concurrent.ForkJoinPool#commonPool()}). If a page request fails, the stream operation throws the
     * request's failure (typically an {@code SdkException}) unwrapped from the page future. If that wait is
     * interrupted, the in-flight page future is cancelled, the consumer thread's interrupt status is preserved,
     * and the stream operation fails with a runtime exception. Items are converted to {@code targetClass} while the
     * stream is consumed too, so a conversion failure (for example an {@link IllegalArgumentException} for a single-value
     * type and an item with more than one attribute) is also thrown by the stream operation; neither kind of failure is
     * reported through the returned {@code CompletableFuture}, which completes normally.</p>
     *
     * @param <T> the type of objects in the stream
     * @param queryRequest the QueryRequest with query parameters. Must not be null.
     * @param targetClass the class to convert results to. Must not be null.
     * @return an already-completed CompletableFuture holding a lazy {@link Stream} of typed objects
     * @throws IllegalArgumentException if queryRequest or targetClass is null
     */
    public <T> CompletableFuture<Stream<T>> stream(final QueryRequest queryRequest, final Class<T> targetClass) throws IllegalArgumentException {
        N.checkArgNotNull(queryRequest, cs.queryRequest);
        N.checkArgNotNull(targetClass, cs.targetClass);

        final PageIterator<QueryResponse, AttributeValue> pages = new PageIterator<>(QueryResponse::lastEvaluatedKey, QueryResponse::items) {
            @Override
            protected QueryResponse fetchPage(final Map<String, AttributeValue> continuation) {
                final QueryRequest request = continuation == null ? queryRequest : queryRequest.copy(builder -> builder.exclusiveStartKey(continuation));
                return awaitPage(dynamoDBClient.query(request));
            }
        };

        // Constructing the lazy Stream performs no I/O; returning a completed future avoids
        // scheduling onto ForkJoinPool.commonPool() where blocking stream consumers can starve or deadlock.
        return CompletableFuture.completedFuture(pages.rows(createRowMapper(targetClass)));
    }

    /** The lazy stream's consumer waits for each page and can interrupt the wait. */
    private static <R> R awaitPage(final CompletableFuture<R> page) {
        try {
            return page.get();
        } catch (final InterruptedException e) {
            // Cancel the in-flight async page request so it does not keep running after the consumer stops waiting.
            page.cancel(true);
            Thread.currentThread().interrupt();
            throw ExceptionUtil.toRuntimeException(e, true);
        } catch (final ExecutionException e) {
            // Rethrow an Error unchanged, matching the synchronous stream's failure semantics.
            throw ExceptionUtil.toRuntimeException(e, true, true);
        }
    }

    /**
     * Asynchronously scans a table and returns specified attributes as a Stream.
     *
     * <p>This method performs a table scan operation, retrieving only the specified attributes
     * from all items in the table. Scans are expensive operations that read every item
     * in the table regardless of any filter conditions.</p>
     *
     * <p><b>Performance Warning:</b> Scans consume read capacity for every item in the table.
     * Consider using Query operations with appropriate indexes for better performance.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<String> attributes = Arrays.asList("userId", "email", "status");
     *
     * // Typical: lazy Stream of projected items; terminal ops fetch pages and block the consuming thread
     * CompletableFuture<Stream<Map<String, Object>>> future = executor.scan("Users", attributes);
     * try (Stream<Map<String, Object>> stream = future.join()) {
     *     long activeUsers = stream
     *         .filter(user -> "ACTIVE".equals(user.get("status")))
     *         .count();
     *     System.out.println("Active users: " + activeUsers);
     * }
     *
     * // Or materialize all matching rows into a list
     * List<Map<String, Object>> rows;
     * try (Stream<Map<String, Object>> s = executor.scan("Users", attributes).get()) {
     *     rows = s.toList();
     * }
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table to scan; must not be {@code null} (an empty name is rejected by DynamoDB)
     * @param attributesToGet list of attribute names to retrieve; null or empty for all attributes
     * @return a CompletableFuture containing a Stream of items as Maps
     * @throws IllegalArgumentException if tableName is null
     */
    public CompletableFuture<Stream<Map<String, Object>>> scan(final String tableName, final List<String> attributesToGet) throws IllegalArgumentException {
        return scan(tableName, attributesToGet, null, PROP_MAP_TYPE);
    }

    /**
     * Asynchronously scans a table with filter conditions.
     *
     * <p>This method performs a table scan with specified filter conditions. Note that
     * filters are applied AFTER items are read, so this still consumes read capacity
     * for all items in the table. The filter only reduces the amount of data transferred.</p>
     *
     * <p><b>Important:</b> Scan filters don't reduce read costs - they only reduce network transfer.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, Condition> scanFilter = new HashMap<>();
     * scanFilter.put("age", Condition.builder()
     *     .comparisonOperator(ComparisonOperator.GE)
     *     .attributeValueList(AttributeValue.builder().n("18").build())
     *     .build());
     * scanFilter.put("country", Condition.builder()
     *     .comparisonOperator(ComparisonOperator.EQ)
     *     .attributeValueList(AttributeValue.builder().s("USA").build())
     *     .build());
     *
     * try (Stream<Map<String, Object>> stream = executor.scan("Users", scanFilter).join()) {
     *     stream.forEach(user -> processEligibleUser(user));
     * }
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table to scan; must not be {@code null} (an empty name is rejected by DynamoDB)
     * @param scanFilter map of attribute names to filter conditions, or null for no filter
     * @return a CompletableFuture containing a Stream of filtered items
     * @throws IllegalArgumentException if tableName is null
     */
    public CompletableFuture<Stream<Map<String, Object>>> scan(final String tableName, final Map<String, Condition> scanFilter)
            throws IllegalArgumentException {
        return scan(tableName, null, scanFilter, PROP_MAP_TYPE);
    }

    /**
     * Asynchronously scans a table with both attribute projection and filtering.
     *
     * <p>This method combines attribute projection and filtering in a single scan operation.
     * Only specified attributes are retrieved, and results are filtered according to the
     * provided conditions. Remember that filtering happens after reading items.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<String> attributes = Arrays.asList("userId", "email", "lastLogin");
     * Map<String, Condition> filter = Map.of(
     *     "lastLogin", Condition.builder()
     *         .comparisonOperator(ComparisonOperator.GT)
     *         .attributeValueList(AttributeValue.builder()
     *             .n(String.valueOf(Instant.now().minus(30, ChronoUnit.DAYS).toEpochMilli()))
     *             .build())
     *         .build()
     * );
     *
     * try (Stream<Map<String, Object>> stream = executor.scan("Users", attributes, filter).join()) {
     *     List<String> recentUserEmails = stream
     *         .map(user -> (String) user.get("email"))
     *         .collect(Collectors.toList());
     *     sendReengagementEmails(recentUserEmails);
     * }
     * }</pre>
     *
     * @param tableName the name of the DynamoDB table to scan; must not be {@code null} (an empty name is rejected by DynamoDB)
     * @param attributesToGet list of attribute names to retrieve; null or empty for all attributes
     * @param scanFilter map of attribute names to filter conditions, or null for no filter
     * @return a CompletableFuture containing a Stream of filtered items with specified attributes
     * @throws IllegalArgumentException if tableName is null
     */
    public CompletableFuture<Stream<Map<String, Object>>> scan(final String tableName, final List<String> attributesToGet,
            final Map<String, Condition> scanFilter) throws IllegalArgumentException {
        return scan(tableName, attributesToGet, scanFilter, PROP_MAP_TYPE);
    }

    /**
     * Asynchronously scans a table using a custom ScanRequest.
     *
     * <p>This method provides full control over the scan operation through a complete
     * ScanRequest. Returns results as a Stream of Maps for memory-efficient processing
     * of large tables.</p>
     *
     * <p><b>Advanced Scan Features:</b></p>
     * <ul>
     * <li>Filter expressions for complex conditions</li>
     * <li>Projection expressions for attribute selection</li>
     * <li>Parallel scans for large tables</li>
     * <li>Consistent reads (expensive for scans)</li>
     * <li>Pagination control with limit and exclusiveStartKey</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ScanRequest scanRequest = ScanRequest.builder()
     *     .tableName("Products")
     *     .filterExpression("price BETWEEN :min AND :max AND inStock = :true")
     *     .projectionExpression("productId, productName, price")
     *     .expressionAttributeValues(Map.of(
     *         ":min", AttributeValue.builder().n("10").build(),
     *         ":max", AttributeValue.builder().n("100").build(),
     *         ":true", AttributeValue.builder().bool(true).build()
     *     ))
     *     .limit(100)  // Process in batches of 100
     *     .build();
     *
     * try (Stream<Map<String, Object>> stream = executor.scan(scanRequest).join()) {
     *     stream.forEach(product -> displayProduct(product));
     * }
     * }</pre>
     *
     * @param scanRequest the complete ScanRequest with all parameters. Must not be null.
     * @return a CompletableFuture containing a Stream of items as Maps
     * @throws IllegalArgumentException if scanRequest is null
     * @see #scan(ScanRequest, Class)
     */
    public CompletableFuture<Stream<Map<String, Object>>> scan(final ScanRequest scanRequest) throws IllegalArgumentException {
        return scan(scanRequest, PROP_MAP_TYPE);
    }

    /**
     * Asynchronously scans a table and returns specified attributes as a typed Stream.
     *
     * <p>This method performs a table scan operation with attribute projection and
     * converts results to instances of the specified target class. Provides type safety
     * while maintaining memory efficiency through streaming.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<String> attributes = Arrays.asList("userId", "name", "email");
     *
     * try (Stream<User> userStream = executor.scan("Users", attributes, User.class).join()) {
     *     List<User> users = userStream
     *         .filter(user -> user.getEmail() != null)
     *         .collect(Collectors.toList());
     *     System.out.println("Found " + users.size() + " users with email");
     * }
     * }</pre>
     *
     * @param <T> the type of objects in the stream
     * @param tableName the name of the DynamoDB table to scan; must not be {@code null} (an empty name is rejected by DynamoDB)
     * @param attributesToGet list of attribute names to retrieve; null or empty for all attributes
     * @param targetClass the class to convert results to. Must not be null.
     * @return a CompletableFuture containing a Stream of typed objects
     * @throws IllegalArgumentException if tableName or targetClass is null
     */
    public <T> CompletableFuture<Stream<T>> scan(final String tableName, final List<String> attributesToGet, final Class<T> targetClass)
            throws IllegalArgumentException {
        return scan(tableName, attributesToGet, null, targetClass);
    }

    /**
     * Asynchronously scans a table with filter conditions and returns results as a typed Stream.
     *
     * <p>This method performs a table scan with specified filter conditions and converts
     * the results to instances of the specified target class. This provides type safety
     * while allowing for filtering of results.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, Condition> scanFilter = new HashMap<>();
     * scanFilter.put("status", Condition.builder()
     *     .comparisonOperator(ComparisonOperator.EQ)
     *     .attributeValueList(AttributeValue.builder().s("ACTIVE").build())
     *     .build());
     *
     * try (Stream<User> userStream = executor.scan("Users", scanFilter, User.class).join()) {
     *     userStream.forEach(user -> processActiveUser(user));
     * }
     * }</pre>
     *
     * @param <T> the type of objects in the stream
     * @param tableName the name of the DynamoDB table to scan; must not be {@code null} (an empty name is rejected by DynamoDB)
     * @param scanFilter map of attribute names to filter conditions, or null for no filter
     * @param targetClass the class to convert results to. Must not be null.
     * @return a CompletableFuture containing a Stream of typed objects
     * @throws IllegalArgumentException if tableName or targetClass is null
     */
    public <T> CompletableFuture<Stream<T>> scan(final String tableName, final Map<String, Condition> scanFilter, final Class<T> targetClass)
            throws IllegalArgumentException {
        return scan(tableName, null, scanFilter, targetClass);
    }

    /**
     * Asynchronously scans a table with attribute projection and filter conditions,
     * returning results as a typed Stream.
     *
     * <p>This method combines attribute projection and filtering in a single scan operation,
     * converting results to instances of the specified target class. This provides type safety
     * while allowing for efficient processing of large datasets.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<String> attributes = Arrays.asList("userId", "email", "status");
     * Map<String, Condition> scanFilter = new HashMap<>();
     * scanFilter.put("status", Condition.builder()
     *     .comparisonOperator(ComparisonOperator.EQ)
     *     .attributeValueList(AttributeValue.builder().s("ACTIVE").build())
     *     .build());
     *
     * try (Stream<User> userStream = executor.scan("Users", attributes, scanFilter, User.class).join()) {
     *     userStream.forEach(user -> processActiveUser(user));
     * }
     * }</pre>
     *
     * @param <T> the type of objects in the stream
     * @param tableName the name of the DynamoDB table to scan; must not be {@code null} (an empty name is rejected by DynamoDB)
     * @param attributesToGet list of attribute names to retrieve; null or empty for all attributes
     * @param scanFilter map of attribute names to filter conditions, or null for no filter
     * @param targetClass the class to convert results to. Must not be null.
     * @return a CompletableFuture containing a Stream of typed objects
     * @throws IllegalArgumentException if tableName or targetClass is null
     */
    public <T> CompletableFuture<Stream<T>> scan(final String tableName, final List<String> attributesToGet, final Map<String, Condition> scanFilter,
            final Class<T> targetClass) throws IllegalArgumentException {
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
     * Asynchronously scans a table using a custom ScanRequest and returns results as a typed Stream.
     *
     * <p>This method provides full control over the scan operation through a complete ScanRequest
     * and converts results to instances of the specified target class. This allows for type-safe
     * processing of large datasets while maintaining memory efficiency through streaming.</p>
     *
     * <p><b>Pagination:</b> an {@code exclusiveStartKey} set on the request is only where the scan starts: the stream then
     * follows {@code lastEvaluatedKey} through the last page, and {@code limit} is the page size, not a cap on the streamed
     * items (use {@code Stream.limit(...)} to stop early).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ScanRequest scanRequest = ScanRequest.builder()
     *     .tableName("Orders")
     *     .filterExpression("#status = :status")
     *     .expressionAttributeNames(Map.of("#status", "status"))
     *     .expressionAttributeValues(Map.of(
     *         ":status", AttributeValue.fromS("PENDING")
     *     ))
     *     .build();
     *
     * CompletableFuture<Stream<Order>> future = executor.scan(scanRequest, Order.class);
     * try (Stream<Order> orderStream = future.join()) {
     *     orderStream.forEach(order -> processPendingOrder(order));
     * }
     * }</pre>
     *
     * <p><b>Threading note:</b> identical to {@link #stream(QueryRequest, Class)} — constructing the lazy
     * {@link Stream} performs no I/O, so the returned {@code CompletableFuture} is already completed on the calling thread
     * without scheduling a background task; each page is fetched synchronously inside the consuming
     * thread, so terminal operations block (do not consume the stream inside a non-blocking callback on an SDK response
     * thread or {@link java.util.concurrent.ForkJoinPool#commonPool()}). If a page request fails, the stream operation throws
     * the request's failure (typically an {@code SdkException}) unwrapped from the page future. If a page
     * wait is interrupted, the in-flight page future is cancelled, the consumer thread's interrupt status is preserved,
     * and the stream operation fails with a runtime exception. Item conversion to {@code targetClass} also runs while the
     * stream is consumed, so its failures are thrown by the stream operation as well; neither kind of failure is reported
     * through the returned {@code CompletableFuture}, which completes normally.</p>
     *
     * @param <T> the type of objects in the stream
     * @param scanRequest the complete ScanRequest with all parameters. Must not be null.
     * @param targetClass the class to convert results to. Must not be null.
     * @return an already-completed CompletableFuture holding a lazy {@link Stream} of typed objects
     * @throws IllegalArgumentException if scanRequest or targetClass is null
     */
    public <T> CompletableFuture<Stream<T>> scan(final ScanRequest scanRequest, final Class<T> targetClass) throws IllegalArgumentException {
        N.checkArgNotNull(scanRequest, cs.scanRequest);
        N.checkArgNotNull(targetClass, cs.targetClass);

        final PageIterator<ScanResponse, AttributeValue> pages = new PageIterator<>(ScanResponse::lastEvaluatedKey, ScanResponse::items) {
            @Override
            protected ScanResponse fetchPage(final Map<String, AttributeValue> continuation) {
                final ScanRequest request = continuation == null ? scanRequest : scanRequest.copy(builder -> builder.exclusiveStartKey(continuation));
                return awaitPage(dynamoDBClient.scan(request));
            }
        };

        // Constructing the lazy Stream performs no I/O; returning a completed future avoids
        // scheduling onto ForkJoinPool.commonPool() where blocking stream consumers can starve or deadlock.
        return CompletableFuture.completedFuture(pages.rows(createRowMapper(targetClass)));
    }

    /**
     * Closes this async executor and releases the resources held by the underlying client.
     *
     * <p>This method calls {@link DynamoDbAsyncClient#close()} on the wrapped client, which closes
     * HTTP connections, shuts down internal async resources, and releases any other system resources
     * held by the SDK. After calling this method, no further operations should be performed on this
     * executor — they will fail because the underlying client is closed (with the default Netty HTTP client, the returned
     * future fails with an {@code SdkClientException} wrapped in a {@code CompletionException}; the {@code stream} and
     * {@code scan} futures still complete normally, and consuming their stream throws the {@code SdkClientException}).</p>
     *
     * <p><b>Note on shared clients:</b> if the {@link DynamoDbAsyncClient} passed to the constructor
     * is also used elsewhere, calling {@code close()} here will close it for those callers too.</p>
     *
     * <p>Closing the client can fail in-flight requests. Wait for outstanding {@link CompletableFuture}s
     * to finish first. The resources released depend on the HTTP client's configuration and ownership.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * try (AsyncDynamoDBExecutor executor = new AsyncDynamoDBExecutor(client)) {
     *     User user = executor.getItem(tableName, key, User.class).join();
     * }
     * }</pre>
     *
     * @see DynamoDbAsyncClient#close()
     */
    @Override
    public void close() {
        dynamoDBClient.close();
    }

    /**
     * A generic mapper class for asynchronous DynamoDB operations on entity objects.
     *
     * <p>This nested class provides a high-level abstraction for common DynamoDB operations including
     * CRUD operations (Create, Read, Update, Delete), batch operations, queries, and scans, bound to
     * a single entity type and a single table. All operations are asynchronous and return
     * {@link CompletableFuture} instances backed by the enclosing executor's
     * {@link DynamoDbAsyncClient}.</p>
     *
     * <p>The mapper automatically handles:</p>
     * <ul>
     *   <li>Entity-to-DynamoDB item conversion using configurable naming policies</li>
     *   <li>Primary key extraction from entities using {@code @Id} annotations</li>
     *   <li>Type conversions between Java objects and DynamoDB {@link AttributeValue}s</li>
     *   <li>Batch operation request construction (subject to DynamoDB's batch limits — 25 items per
     *       batch-write, 100 items per batch-get)</li>
     * </ul>
     *
     * <p>Entity-based key operations validate every ID before creating a future or contacting
     * DynamoDB. Each ID must convert to a non-empty String, finite Number, or non-empty binary
     * value; null, Boolean, collection, map, array (other than {@code byte[]}, the binary key), and empty String/binary IDs are
     * rejected with {@link IllegalArgumentException}.</p>
     *
     * <p>Every property must resolve to a distinct, nonempty attribute name after applying {@code @Column}
     * and the naming policy. The mapper validates the declared class at construction. Put and update also
     * validate subclass properties before sending a request or creating a future. If a subclass implements {@code Map},
     * its entries supply the attributes, with the mapper's validated key taking precedence.</p>
     *
     * <p>A mapper can be created for a concrete class that no item can be read into: a class abacus-common treats as immutable
     * (one with getters only, even if it has a no-args constructor, or one without a no-args constructor that can be invoked)
     * that has neither a builder, a record's canonical constructor, nor a constructor taking its properties (see
     * {@link DynamoDBExecutor#toEntity(Map, Class)}). Its put, update and delete methods work, but its read methods (the
     * {@code getItem}, {@code batchGetItem}, {@code list}, {@code query}, {@code stream} and {@code scan} methods) throw
     * {@link IllegalArgumentException}, naming the class and the remedy, on the calling thread before a future is created. The
     * check runs on the first read and is remembered once it passes. An abstract class or interface is not checked.</p>
     *
     * <p><b>Thread Safety:</b> instances of this class are thread-safe and can be shared
     * across multiple threads.</p>
     *
     * <p><b>SDK version:</b> this is the AWS SDK v2 variant; it is separate from the v1 mapper in
     * {@code com.landawn.abacus.da.aws.dynamodb.DynamoDBExecutor.Mapper}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Create a mapper for User entities
     * AsyncDynamoDBExecutor.Mapper<User> userMapper =
     *     executor.mapper(User.class, "users-table", NamingPolicy.CAMEL_CASE);
     *
     * // Use the mapper for operations
     * User user = new User();
     * user.setUserId("123");
     * user.setName("John Doe");
     *
     * userMapper.putItem(user)
     *     .thenAccept(response -> System.out.println("User saved"));
     * }</pre>
     *
     * @param <T> the type of entity this mapper handles. Must be a valid bean class (not a {@link Map} type) with getter methods, read
     *            back through a no-args constructor and setters (or public non-final fields), a builder, a record's canonical constructor, or a constructor
     *            taking all its properties (or, failing that, if it has computed getter-only properties, its field-backed properties) in
     *            declaration order, and one field annotated with {@code @Id} for a
     *            simple key (or, with no {@code @Id} field, a property named {@code id} of a conventional ID type, as described on
     *            {@link AsyncDynamoDBExecutor#mapper(Class)}), or two {@code @Id} fields for a composite partition-and-sort key.
     * @author haiyangli
     * @since 1.0
     */
    public static class Mapper<T> {
        private final AsyncDynamoDBExecutor dynamoDBExecutor;
        private final String tableName;
        private final EntityMapping<T> mapping;
        // Only subclasses that passed attribute validation enter this mapper-local set.
        private final Set<Class<?>> checkedSubclasses = ConcurrentHashMap.newKeySet();

        /**
         * Constructs a new Mapper instance for the specified entity class and DynamoDB table.
         *
         * <p>This constructor validates that the entity class is a proper bean class (setters are optional: a record, a
         * builder-based bean or a bean with a constructor taking its properties is accepted; whether an item can be read into
         * the class is checked by the first read) and has one or two fields annotated with {@code @Id} for the primary key
         * (a class with no {@code @Id} field falls back to a property named {@code id}).
         * The naming policy determines how Java property names are converted to DynamoDB attribute names.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * AsyncDynamoDBExecutor.Mapper<Product> productMapper =
         *     executor.mapper(Product.class, "products-table", NamingPolicy.SCREAMING_SNAKE_CASE);
         * }</pre>
         *
         * @param targetEntityClass the class of entities this mapper will handle. Must not be null
         *                         and must be a valid bean class with one or two {@code @Id} fields
         *                         (or a fallback property named {@code id}).
         * @param dynamoDBExecutor the async executor for DynamoDB operations. Must not be null.
         * @param tableName the name of the DynamoDB table. Must not be null or empty.
         * @param namingPolicy the policy for converting property names to attribute names.
         *                    If null, defaults to CAMEL_CASE.
         * @throws IllegalArgumentException if the executor or entity class is null, the table name is null or empty,
         *         or the entity is a {@link Map} type, is not a bean, has fewer than one or more than two ID properties,
         *         or has duplicate or empty attribute names
         */
        Mapper(final Class<T> targetEntityClass, final AsyncDynamoDBExecutor dynamoDBExecutor, final String tableName, final NamingPolicy namingPolicy)
                throws IllegalArgumentException {
            mapping = new EntityMapping<>(targetEntityClass, namingPolicy, checkedSubclasses);
            N.checkArgNotNull(dynamoDBExecutor, cs.dynamoDBExecutor);
            N.checkArgNotEmpty(tableName, cs.tableName);

            this.dynamoDBExecutor = dynamoDBExecutor;
            this.tableName = tableName;
        }

        /**
         * Asynchronously retrieves an item using an entity instance as the key.
         *
         * <p>This method extracts the primary key values from the provided entity instance
         * and uses them to retrieve the complete item from DynamoDB. The entity must have
         * the key attributes properly set (usually the @Id annotated fields).</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * User userKey = new User();
         * userKey.setUserId("user123");   // Primary key
         *
         * CompletableFuture<User> future = userMapper.getItem(userKey);
         * future.thenAccept(user -> {
         *     if (user != null) {
         *         System.out.println("Found user: " + user.getName());
         *     }
         * });
         * }</pre>
         *
         * @param entity the entity instance with key attributes set. Must not be null.
         * @return a CompletableFuture that completes with the retrieved entity, or {@code null} if not found;
         *         result-mapping failures complete the future exceptionally
         * @throws IllegalArgumentException if {@code entity} is null or an ID is null, empty, or not a supported scalar key value, or no
         *         item can be read into this mapper's entity class (see {@link Mapper})
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         */
        public CompletableFuture<T> getItem(final T entity) throws IllegalArgumentException, RuntimeException {
            return dynamoDBExecutor.getItem(tableName, createKey(entity), mapping.readTargetClass());
        }

        /**
         * Asynchronously retrieves an item using an entity instance as the key with read consistency control.
         *
         * <p>This method is similar to {@link #getItem(Object)} but allows specification of read consistency.
         * Strongly consistent reads return the most recent data but may have higher latency and consume
         * more read capacity units than eventually consistent reads.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * User userKey = new User();
         * userKey.setUserId("user123");
         *
         * // Strongly consistent read
         * userMapper.getItem(userKey, true)
         *     .thenAccept(user -> System.out.println("Latest user data: " + user));
         * }</pre>
         *
         * @param entity the entity instance with key attributes set. Must not be null.
         * @param consistentRead true for strongly consistent reads, {@code false} for eventually consistent,
         *                      null to use AWS-default behavior
         * @return a CompletableFuture that completes with the retrieved entity, or {@code null} if not found;
         *         result-mapping failures complete the future exceptionally
         * @throws IllegalArgumentException if {@code entity} is null or an ID is null, empty, or not a supported scalar key value, or no
         *         item can be read into this mapper's entity class (see {@link Mapper})
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         */
        public CompletableFuture<T> getItem(final T entity, final Boolean consistentRead) throws IllegalArgumentException, RuntimeException {
            return dynamoDBExecutor.getItem(tableName, createKey(entity), consistentRead, mapping.readTargetClass());
        }

        /**
         * Asynchronously retrieves an item using a DynamoDB key map.
         *
         * <p>This method provides direct control over the key specification using DynamoDB's
         * AttributeValue format. This is useful when working with composite keys or when
         * the key is already in AttributeValue format.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, AttributeValue> key = new HashMap<>();
         * key.put("userId", AttributeValue.builder().s("user123").build());
         *
         * userMapper.getItem(key)
         *     .thenAccept(user -> System.out.println("Found: " + user));
         * }</pre>
         *
         * @param key a map of attribute names to AttributeValues representing the primary key.
         *           Must not be null and must contain all key attributes; an incomplete key
         *           fails with the SDK's validation exception through the returned future
         * @return a CompletableFuture that completes with the retrieved entity, or {@code null} if not found;
         *         result-mapping failures complete the future exceptionally
         * @throws IllegalArgumentException if {@code key} is null or no item can be read into this mapper's entity class (see {@link Mapper})
         */
        public CompletableFuture<T> getItem(final Map<String, AttributeValue> key) throws IllegalArgumentException {
            N.checkArgNotNull(key, cs.key);

            return dynamoDBExecutor.getItem(tableName, key, mapping.readTargetClass());
        }

        /**
         * Asynchronously retrieves an item using a custom GetItemRequest.
         *
         * <p>This method provides full control over the get operation, allowing specification
         * of projection expressions, return-consumed-capacity, and other advanced options.
         * If the table name is empty on the supplied request, the mapper's table name is
         * substituted; if it is non-empty and does not match the mapper's table, an
         * {@link IllegalArgumentException} is thrown.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * GetItemRequest request = GetItemRequest.builder()
         *     .key(DynamoDBExecutor.asKey("userId", "user123"))   // table name omitted -> mapper's table is substituted
         *     .projectionExpression("userId, email, lastLogin")
         *     .build();
         *
         * userMapper.getItem(request).thenAccept(user -> {
         *     if (user != null) {
         *         System.out.println("User email: " + user.getEmail());
         *     }
         * });
         *
         * // Edge: a request naming a different table is rejected before any call
         * GetItemRequest wrong = GetItemRequest.builder()
         *     .tableName("OtherTable").key(DynamoDBExecutor.asKey("userId", "user123")).build();
         * userMapper.getItem(wrong);   // throws IllegalArgumentException (table name mismatch)
         * }</pre>
         *
         * @param getItemRequest the complete GetItemRequest. Must not be null.
         * @return a CompletableFuture that completes with the retrieved entity, or {@code null}
         *         when the item does not exist; result-mapping failures complete the future exceptionally
         * @throws IllegalArgumentException if {@code getItemRequest} is null, or if the request specifies a non-empty table name that differs
         *         from this mapper's table, or no item can be read into this mapper's entity class (see {@link Mapper})
         */
        public CompletableFuture<T> getItem(final GetItemRequest getItemRequest) throws IllegalArgumentException {
            return dynamoDBExecutor.getItem(forTable(tableName, getItemRequest), mapping.readTargetClass());
        }

        /**
         * Asynchronously retrieves multiple items using a collection of entity instances as keys.
         *
         * <p>This method extracts primary keys from the provided entity instances and performs
         * a batch get operation to retrieve up to 100 items efficiently. This is much more
         * efficient than individual getItem calls when retrieving multiple items.</p>
         *
         * <p><b>Batch Limits and Performance:</b></p>
         * <ul>
         * <li>Maximum 100 items per batch request</li>
         * <li>Maximum 16 MB total response size</li>
         * <li>Single network round-trip for multiple items</li>
         * <li>Eventually consistent reads by default</li>
         * </ul>
         *
         * <p><b>Unprocessed keys:</b> keys that DynamoDB leaves unprocessed (for example under throttling or the 16 MB
         * response limit) are not retried: their items are silently missing from the returned list, as for every
         * {@code batchGetItem} overload of {@link AsyncDynamoDBExecutor}. Call the executor's
         * {@link AsyncDynamoDBExecutor#dynamoDBAsyncClient() client} directly to detect and retry them. DynamoDB returns the
         * items in no particular order, so the list does not follow the order of {@code entities}.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * List<User> userKeys = Arrays.asList(
         *     createUserKey("user1"),
         *     createUserKey("user2"),
         *     createUserKey("user3")
         * );
         *
         * CompletableFuture<List<User>> future = userMapper.batchGetItem(userKeys);
         * future.thenAccept(users -> {
         *     System.out.println("Retrieved " + users.size() + " users");
         *     users.forEach(user -> System.out.println(user.getName()));
         * });
         * }</pre>
         *
         * @param entities collection of entity instances with key attributes set. Must not be null.
         * @return a CompletableFuture containing the list of retrieved entities, never {@code null}; it may be smaller than the input
         *         because keys without an item and keys DynamoDB leaves unprocessed contribute nothing; result-mapping failures
         *         complete the future exceptionally
         * @throws IllegalArgumentException if {@code entities} (or any element in it) is null, or an ID is null, empty, or not a supported
         *         scalar key value, or no item can be read into this mapper's entity class (see {@link Mapper})
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         */
        public CompletableFuture<List<T>> batchGetItem(final Collection<? extends T> entities) throws IllegalArgumentException, RuntimeException {
            return dynamoDBExecutor.batchGetItem(batchKeys(tableName, entities, mapping), mapping.readTargetClass())
                    .thenApply(response -> tableRows(response, tableName));
        }

        /**
         * Asynchronously retrieves multiple items, forwarding {@code returnConsumedCapacity} to the service.
         *
         * <p>This method is similar to {@link #batchGetItem(Collection)} but sets
         * {@code returnConsumedCapacity} on the request. Only the list of entities is returned; the
         * consumed-capacity details of the response are not available on this result (call
         * {@code dynamoDBAsyncClient().batchGetItem(...)} on the executor directly if you need them).</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * List<User> userKeys = createUserKeys(userIds);
         *
         * userMapper.batchGetItem(userKeys, "TOTAL")
         *     .thenAccept(users -> {
         *         System.out.println("Retrieved " + users.size() + " users");
         *         // Consumed-capacity metadata is not exposed by the converted result
         *     });
         * }</pre>
         *
         * @param entities collection of entity instances with key attributes set. Must not be null.
         * @param returnConsumedCapacity "INDEXES", "TOTAL", or "NONE", forwarded to the service (not returned here)
         * @return a CompletableFuture containing the list of retrieved entities, never {@code null}; it may be smaller than the input
         *         because keys without an item and keys DynamoDB leaves unprocessed contribute nothing (see
         *         {@link #batchGetItem(Collection)}); result-mapping failures complete the future exceptionally
         * @throws IllegalArgumentException if {@code entities} (or any element in it) is null, or an ID is null, empty, or not a supported
         *         scalar key value, or no item can be read into this mapper's entity class (see {@link Mapper})
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         */
        public CompletableFuture<List<T>> batchGetItem(final Collection<? extends T> entities, final String returnConsumedCapacity)
                throws IllegalArgumentException, RuntimeException {
            return dynamoDBExecutor.batchGetItem(batchKeys(tableName, entities, mapping), returnConsumedCapacity, mapping.readTargetClass())
                    .thenApply(response -> tableRows(response, tableName));
        }

        /**
         * Asynchronously retrieves multiple items using a custom BatchGetItemRequest.
         *
         * <p>This method provides full control over the batch get operation, allowing
         * specification of projection expressions, read consistency, and other advanced options.
         * Every table named in the request must be this mapper's table (another table is rejected
         * with {@link IllegalArgumentException}); no table name is substituted, so the request items
         * must be keyed by this mapper's table name.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * BatchGetItemRequest request = BatchGetItemRequest.builder()
         *     .requestItems(createBatchKeys(userIds))
         *     .returnConsumedCapacity("TOTAL")
         *     .build();
         *
         * userMapper.batchGetItem(request)
         *     .thenAccept(users -> processUsers(users));
         * }</pre>
         *
         * @param batchGetItemRequest the complete BatchGetItemRequest. Must not be null.
         * @return a CompletableFuture containing the list of retrieved entities from this mapper's table, never {@code null}; items
         *         of keys DynamoDB leaves unprocessed are not included (see {@link #batchGetItem(Collection)}); result-mapping
         *         failures complete the future exceptionally
         * @throws IllegalArgumentException if {@code batchGetItemRequest} is null or the request specifies a different table name, or no
         *         item can be read into this mapper's entity class (see {@link Mapper})
         */
        public CompletableFuture<List<T>> batchGetItem(final BatchGetItemRequest batchGetItemRequest) throws IllegalArgumentException {
            return dynamoDBExecutor.batchGetItem(forTable(tableName, batchGetItemRequest), mapping.readTargetClass())
                    .thenApply(response -> tableRows(response, tableName));
        }

        /**
         * Asynchronously puts an entity into the DynamoDB table.
         *
         * <p>This method converts the entity to a DynamoDB item and stores it in the table.
         * If an item with the same primary key already exists, it will be completely replaced.
         * The conversion follows the configured naming policy and handles all supported data types.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * User newUser = new User();
         * newUser.setUserId("user123");
         * newUser.setName("John Doe");
         * newUser.setEmail("john@example.com");
         *
         * CompletableFuture<PutItemResponse> future = userMapper.putItem(newUser);
         * future.thenAccept(response -> {
         *     System.out.println("User saved successfully");
         * });
         * }</pre>
         *
         * @param entity the entity to save. Must not be null and must have all required attributes.
         * @return a CompletableFuture containing the PutItemResponse with operation metadata
         * @throws IllegalArgumentException if {@code entity} is null, an ID is null, empty, or not a supported scalar key value, or a
         *         property value is {@code Float.NaN}, {@code Double.NaN}, or a floating-point infinity,
         *         or {@code entity} is a subclass instance with a duplicate or empty attribute name
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         */
        public CompletableFuture<PutItemResponse> putItem(final T entity) throws IllegalArgumentException, RuntimeException {
            return dynamoDBExecutor.putItem(tableName, encodeEntityItem(entity));
        }

        /**
         * Asynchronously puts an entity into the table with return values specification.
         *
         * <p>This method allows retrieving the old item values when replacing an existing item.
         * This is useful for audit trails or when you need to know what was replaced.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * User updatedUser = new User();
         * updatedUser.setUserId("user123");
         * updatedUser.setName("Jane Doe");
         *
         * userMapper.putItem(updatedUser, "ALL_OLD")
         *     .thenAccept(response -> {
         *         // response.attributes() contains the old item if it existed
         *         System.out.println("Replaced user data");
         *     });
         * }</pre>
         *
         * @param entity the entity to save. Must not be null.
         * @param returnValues specifies which attributes to return. Valid values:
         *                    "NONE" (default), "ALL_OLD"
         * @return a CompletableFuture containing the PutItemResponse with specified return values
         * @throws IllegalArgumentException if {@code entity} is null, an ID is null, empty, or not a supported scalar key value, or a
         *         property value is {@code Float.NaN}, {@code Double.NaN}, or a floating-point infinity,
         *         or {@code entity} is a subclass instance with a duplicate or empty attribute name
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         */
        public CompletableFuture<PutItemResponse> putItem(final T entity, final String returnValues) throws IllegalArgumentException, RuntimeException {
            return dynamoDBExecutor.putItem(tableName, encodeEntityItem(entity), returnValues);
        }

        /**
         * Asynchronously puts an item using a custom PutItemRequest.
         *
         * <p>This method provides full control over the put operation, allowing specification
         * of conditional expressions, return values, and other advanced options. If the table
         * name is not specified in the request, it will be automatically set.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * PutItemRequest request = PutItemRequest.builder()
         *     .item(DynamoDBExecutor.toItem(user))
         *     .conditionExpression("attribute_not_exists(userId)")
         *     .build();
         *
         * userMapper.putItem(request)
         *     .thenAccept(response -> System.out.println("New user created"))
         *     .exceptionally(ex -> {
         *         System.out.println("User already exists");
         *         return null;
         *     });
         * }</pre>
         *
         * @param putItemRequest the complete PutItemRequest. Must not be null.
         * @return a CompletableFuture containing the PutItemResponse
         * @throws IllegalArgumentException if {@code putItemRequest} is null or the request specifies a different table name
         */
        public CompletableFuture<PutItemResponse> putItem(final PutItemRequest putItemRequest) throws IllegalArgumentException {
            return dynamoDBExecutor.putItem(forTable(tableName, putItemRequest));
        }

        /**
         * Asynchronously performs a batch put operation for multiple entities.
         *
         * <p>This method efficiently writes multiple items to DynamoDB in a single request.
         * It's much more efficient than individual {@code putItem} calls when saving multiple items.
         * Batch writes do not support conditional expressions.</p>
         *
         * <p><b>DynamoDB batch limits</b> (enforced by the service; this method does not split):</p>
         * <ul>
         * <li>Maximum 25 items per batch request</li>
         * <li>Maximum 16 MB total request size</li>
         * <li>Maximum 400 KB per individual item</li>
         * <li>No conditional expressions supported</li>
         * </ul>
         *
         * <p><b>Unprocessed items:</b> DynamoDB may return some items as unprocessed if throughput
         * is exceeded; this method does NOT automatically retry them. Inspect
         * {@link BatchWriteItemResponse#unprocessedItems()} on the result and re-submit as needed.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * List<User> newUsers = Arrays.asList(
         *     createUser("user1", "Alice"),
         *     createUser("user2", "Bob"),
         *     createUser("user3", "Charlie")
         * );
         *
         * userMapper.batchPutItem(newUsers)
         *     .thenAccept(response -> {
         *         if (response.unprocessedItems().isEmpty()) {
         *             System.out.println("All users saved successfully");
         *         }
         *     });
         * }</pre>
         *
         * @param entities collection of entities to save. Must not be null and the caller is
         *                 responsible for keeping the batch within DynamoDB's 25-item limit.
         * @return a CompletableFuture containing the BatchWriteItemResponse with unprocessed items if any
         * @throws IllegalArgumentException if {@code entities} (or any element in it) is null, an ID is null, empty, or not a supported
         *         scalar key value, or a property value is {@code Float.NaN}, {@code Double.NaN}, or a floating-point infinity,
         *         or an entity is a subclass instance with a duplicate or empty attribute name
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         */
        public CompletableFuture<BatchWriteItemResponse> batchPutItem(final Collection<? extends T> entities)
                throws IllegalArgumentException, RuntimeException {
            return dynamoDBExecutor.batchWriteItem(batchPuts(tableName, entities, mapping));
        }

        /**
         * Asynchronously updates an item using an entity instance.
         *
         * <p>This method extracts the primary key from the entity and creates update operations
         * for all non-null, non-key properties (no change tracking is performed — every non-null
         * property is written), making it suitable for partial updates. The key attributes are used to identify the item.
         * As with DynamoDB's UpdateItem, no condition is sent: when no item has the entity's key, a new item holding the key
         * and these attributes is created (use {@link #updateItem(UpdateItemRequest)} with a condition expression to update
         * only an existing item).</p>
         *
         * <p><b>Update Behavior:</b></p>
         * <ul>
         * <li>Only non-null entity properties are updated</li>
         * <li>Uses PUT action for all attribute updates</li>
         * <li>Null properties are ignored (not deleted); primitive properties are never null, so their
         *     current values (possibly the defaults {@code 0}/{@code false}) are always written</li>
         * <li>Key attributes are used for item identification only</li>
         * </ul>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * User updateUser = new User();
         * updateUser.setUserId("user123");          // Key for identification
         * updateUser.setEmail("new@example.com");
         * updateUser.setLastLogin(Instant.now());
         * // Email, lastLogin, and any other non-null or primitive properties will be written.
         *
         * CompletableFuture<UpdateItemResponse> future = userMapper.updateItem(updateUser);
         * future.thenAccept(response -> {
         *     System.out.println("User updated successfully");
         * });
         * }</pre>
         *
         * @param entity the entity instance with key and updated attributes set. Must not be null.
         * @return a CompletableFuture containing the UpdateItemResponse with operation metadata
         * @throws IllegalArgumentException if {@code entity} is null, an ID is invalid, a property value is {@code Float.NaN},
         *         {@code Double.NaN}, or a floating-point infinity, or no non-key attributes are populated,
         *         or {@code entity} is a subclass instance with a duplicate or empty attribute name
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         */
        public CompletableFuture<UpdateItemResponse> updateItem(final T entity) throws IllegalArgumentException, RuntimeException {
            final Map<String, AttributeValue> key = createKey(entity);

            return dynamoDBExecutor.updateItem(tableName, key, createUpdateItem(entity, key));
        }

        /**
         * Asynchronously updates an item with return values specification.
         *
         * <p>This method is similar to {@link #updateItem(Object)} but allows specifying
         * which values to return after the update. This is useful for retrieving the updated
         * values or the old values for audit purposes. As with {@link #updateItem(Object)}, an item is created when none
         * has the entity's key.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * User updateUser = new User();
         * updateUser.setUserId("user123");
         * updateUser.setEmail("updated@example.com");
         *
         * userMapper.updateItem(updateUser, "ALL_NEW")
         *     .thenAccept(response -> {
         *         // response.attributes() contains all attributes after update
         *         System.out.println("Updated user: " + response.attributes());
         *     });
         * }</pre>
         *
         * @param entity the entity instance with key and updated attributes set. Must not be null.
         * @param returnValues specifies which attributes to return. Valid values:
         *                    "NONE", "ALL_OLD", "UPDATED_OLD", "ALL_NEW", "UPDATED_NEW"
         * @return a CompletableFuture containing the UpdateItemResponse with specified return values
         * @throws IllegalArgumentException if {@code entity} is null, an ID is invalid, a property value is {@code Float.NaN},
         *         {@code Double.NaN}, or a floating-point infinity, or no non-key attributes are populated,
         *         or {@code entity} is a subclass instance with a duplicate or empty attribute name
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         */
        public CompletableFuture<UpdateItemResponse> updateItem(final T entity, final String returnValues) throws IllegalArgumentException, RuntimeException {
            final Map<String, AttributeValue> key = createKey(entity);

            return dynamoDBExecutor.updateItem(tableName, key, createUpdateItem(entity, key), returnValues);
        }

        /**
         * Asynchronously updates an item using a custom UpdateItemRequest.
         *
         * <p>This method provides full control over the update operation, allowing specification
         * of update expressions, conditional expressions, and other advanced options. If the table
         * name is not specified in the request, it will be automatically set.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * UpdateItemRequest request = UpdateItemRequest.builder()
         *     .key(DynamoDBExecutor.asKey("userId", "user123"))
         *     .updateExpression("SET #email = :email, #count = #count + :inc")
         *     .expressionAttributeNames(Map.of("#email", "email", "#count", "loginCount"))
         *     .expressionAttributeValues(Map.of(
         *         ":email", AttributeValue.builder().s("new@example.com").build(),
         *         ":inc", AttributeValue.builder().n("1").build()
         *     ))
         *     .build();
         *
         * userMapper.updateItem(request)
         *     .thenAccept(response -> System.out.println("User updated"));
         * }</pre>
         *
         * @param updateItemRequest the complete UpdateItemRequest. Must not be null.
         * @return a CompletableFuture containing the UpdateItemResponse
         * @throws IllegalArgumentException if {@code updateItemRequest} is null or the request specifies a different table name
         */
        public CompletableFuture<UpdateItemResponse> updateItem(final UpdateItemRequest updateItemRequest) throws IllegalArgumentException {
            return dynamoDBExecutor.updateItem(forTable(tableName, updateItemRequest));
        }

        /**
         * Asynchronously deletes an item using an entity instance as the key.
         *
         * <p>This method extracts the primary key from the entity and deletes the corresponding
         * item from DynamoDB. Only the key attributes need to be set in the entity; other
         * attributes are ignored.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * User userToDelete = new User();
         * userToDelete.setUserId("user123");   // Only key needed
         *
         * userMapper.deleteItem(userToDelete)
         *     .thenAccept(response -> System.out.println("User deleted"));
         * }</pre>
         *
         * @param entity the entity instance with key attributes set. Must not be null.
         * @return a CompletableFuture containing the DeleteItemResponse with operation metadata
         * @throws IllegalArgumentException if {@code entity} is null or an ID is null, empty, or not a supported scalar key value
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         */
        public CompletableFuture<DeleteItemResponse> deleteItem(final T entity) throws IllegalArgumentException, RuntimeException {
            return dynamoDBExecutor.deleteItem(tableName, createKey(entity));
        }

        /**
         * Asynchronously deletes an item with return values specification.
         *
         * <p>This method is similar to {@link #deleteItem(Object)} but allows retrieving
         * the deleted item's attributes. This is useful for audit trails or confirming
         * what was actually deleted.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * User userToDelete = new User();
         * userToDelete.setUserId("user123");
         *
         * userMapper.deleteItem(userToDelete, "ALL_OLD")
         *     .thenAccept(response -> {
         *         if (!response.attributes().isEmpty()) {
         *             System.out.println("Deleted user: " + response.attributes());
         *         }
         *     });
         * }</pre>
         *
         * @param entity the entity instance with key attributes set. Must not be null.
         * @param returnValues specifies which attributes to return. Valid values:
         *                    "NONE" (default), "ALL_OLD"
         * @return a CompletableFuture containing the DeleteItemResponse with specified return values
         * @throws IllegalArgumentException if {@code entity} is null or an ID is null, empty, or not a supported scalar key value
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         */
        public CompletableFuture<DeleteItemResponse> deleteItem(final T entity, final String returnValues) throws IllegalArgumentException, RuntimeException {
            return dynamoDBExecutor.deleteItem(tableName, createKey(entity), returnValues);
        }

        /**
         * Asynchronously deletes an item using a DynamoDB key map.
         *
         * <p>This method provides direct control over the key specification using DynamoDB's
         * AttributeValue format. This is useful when working with composite keys or when
         * the key is already in AttributeValue format.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, AttributeValue> key = new HashMap<>();
         * key.put("userId", AttributeValue.builder().s("user123").build());
         *
         * userMapper.deleteItem(key)
         *     .thenAccept(response -> System.out.println("Item deleted"));
         * }</pre>
         *
         * @param key a map of attribute names to AttributeValues representing the primary key.
         *           Must not be null and must contain all key attributes; an incomplete key
         *           fails with the SDK's validation exception through the returned future
         * @return a CompletableFuture containing the DeleteItemResponse
         * @throws IllegalArgumentException if {@code key} is null
         */
        public CompletableFuture<DeleteItemResponse> deleteItem(final Map<String, AttributeValue> key) throws IllegalArgumentException {
            N.checkArgNotNull(key, cs.key);

            return dynamoDBExecutor.deleteItem(tableName, key);
        }

        /**
         * Asynchronously deletes an item using a custom DeleteItemRequest.
         *
         * <p>This method provides full control over the delete operation, allowing specification
         * of conditional expressions and return values. If the table name is not specified
         * in the request, it will be automatically set.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * DeleteItemRequest request = DeleteItemRequest.builder()
         *     .key(DynamoDBExecutor.asKey("userId", "user123"))
         *     .conditionExpression("attribute_exists(userId)")
         *     .returnValues("ALL_OLD")
         *     .build();
         *
         * userMapper.deleteItem(request)
         *     .thenAccept(response -> System.out.println("Deleted: " + response.attributes()))
         *     .exceptionally(ex -> {
         *         System.out.println("Item not found");
         *         return null;
         *     });
         * }</pre>
         *
         * @param deleteItemRequest the complete DeleteItemRequest. Must not be null.
         * @return a CompletableFuture containing the DeleteItemResponse
         * @throws IllegalArgumentException if {@code deleteItemRequest} is null or the request specifies a different table name
         */
        public CompletableFuture<DeleteItemResponse> deleteItem(final DeleteItemRequest deleteItemRequest) throws IllegalArgumentException {
            return dynamoDBExecutor.deleteItem(forTable(tableName, deleteItemRequest));
        }

        /**
         * Asynchronously performs a batch delete operation for multiple entities.
         *
         * <p>This method efficiently deletes multiple items from DynamoDB in a single request.
         * It's much more efficient than individual deleteItem calls when removing multiple items.
         * Note that batch operations do not support conditional expressions.</p>
         *
         * <p><b>Batch Limits:</b></p>
         * <ul>
         * <li>Maximum 25 items per batch request</li>
         * <li>No conditional expressions supported</li>
         * <li>No return values for deleted items</li>
         * </ul>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * List<User> usersToDelete = Arrays.asList(
         *     createUserKey("user1"),
         *     createUserKey("user2"),
         *     createUserKey("user3")
         * );
         *
         * userMapper.batchDeleteItem(usersToDelete)
         *     .thenAccept(response -> {
         *         if (response.unprocessedItems().isEmpty()) {
         *             System.out.println("All users deleted successfully");
         *         }
         *     });
         * }</pre>
         *
         * @param entities collection of entities with key attributes set. Must not be null.
         * @return a CompletableFuture containing the BatchWriteItemResponse with unprocessed items if any
         * @throws IllegalArgumentException if {@code entities} (or any element in it) is null, or an ID is null, empty, or not a supported
         *         scalar key value
         * @throws RuntimeException if an entity property accessor or value converter fails while constructing the request
         */
        public CompletableFuture<BatchWriteItemResponse> batchDeleteItem(final Collection<? extends T> entities)
                throws IllegalArgumentException, RuntimeException {
            return dynamoDBExecutor.batchWriteItem(batchDeletes(tableName, entities, mapping));
        }

        /**
         * Asynchronously performs a batch write operation using a custom BatchWriteItemRequest.
         *
         * <p>This method provides full control over batch write operations, allowing mixed
         * put and delete requests in a single batch. This is the most flexible batch operation
         * but requires manual request construction.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, List<WriteRequest>> requestItems = new HashMap<>();
         * List<WriteRequest> writeRequests = new ArrayList<>();
         *
         * // Add put requests
         * writeRequests.add(WriteRequest.builder()
         *     .putRequest(PutRequest.builder().item(DynamoDBExecutor.toItem(newUser)).build())
         *     .build());
         *
         * // Add delete requests
         * writeRequests.add(WriteRequest.builder()
         *     .deleteRequest(DeleteRequest.builder().key(DynamoDBExecutor.asKey("userId", oldUser.getUserId())).build())
         *     .build());
         *
         * requestItems.put("users-table", writeRequests);
         * BatchWriteItemRequest request = BatchWriteItemRequest.builder()
         *     .requestItems(requestItems)
         *     .build();
         *
         * userMapper.batchWriteItem(request)
         *     .thenAccept(response -> processResponse(response));
         * }</pre>
         *
         * @param batchWriteItemRequest the complete BatchWriteItemRequest. Must not be null.
         * @return a CompletableFuture containing the BatchWriteItemResponse
         * @throws IllegalArgumentException if {@code batchWriteItemRequest} is null or the request specifies a different table name
         */
        public CompletableFuture<BatchWriteItemResponse> batchWriteItem(final BatchWriteItemRequest batchWriteItemRequest) throws IllegalArgumentException {
            return dynamoDBExecutor.batchWriteItem(forTable(tableName, batchWriteItemRequest));
        }

        /**
         * Asynchronously executes a query and returns results as a list.
         *
         * <p>This method performs a query operation on the table using the specified query request
         * and returns matching items as a list. All pages are returned when the request has no
         * exclusive start key; otherwise only the requested page is materialized. Queries are
         * efficient for retrieving items with a specific partition key value and optional sort key
         * conditions. Completing the returned future early (for example with {@code cancel(...)}) stops the
         * pagination, as for {@link AsyncDynamoDBExecutor#list(QueryRequest, Class)}. If the request names no table, this
         * mapper's table is used.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * QueryRequest request = QueryRequest.builder()
         *     .keyConditionExpression("userId = :userId")
         *     .expressionAttributeValues(Map.of(
         *         ":userId", AttributeValue.builder().s("user123").build()
         *     ))
         *     .build();
         *
         * userMapper.list(request)
         *     .thenAccept(users -> {
         *         System.out.println("Found " + users.size() + " matching users");
         *     });
         * }</pre>
         *
         * @param queryRequest the QueryRequest specifying query parameters. Must not be null.
         * @return a CompletableFuture containing entities materialized according to the pagination
         *         behavior above; a failed page request, or an item that cannot be converted to the entity class, fails the future
         *         with that exception wrapped in {@link java.util.concurrent.CompletionException}
         * @throws IllegalArgumentException if {@code queryRequest} is null or the request specifies a different table name, or no item can
         *         be read into this mapper's entity class (see {@link Mapper})
         */
        public CompletableFuture<List<T>> list(final QueryRequest queryRequest) throws IllegalArgumentException {
            return dynamoDBExecutor.list(forTable(tableName, queryRequest), mapping.readTargetClass());
        }

        /**
         * Asynchronously executes a query and returns results as a Dataset.
         *
         * <p>This method performs a query operation and returns results in a Dataset format,
         * which provides additional functionality for data manipulation and analysis beyond
         * a simple list. Datasets support operations like filtering, mapping, and aggregation.
         * Pagination, and stopping it by completing the returned future early, work as for
         * {@link AsyncDynamoDBExecutor#query(QueryRequest, Class)}: all pages are materialized when the request has no
         * {@code exclusiveStartKey}, otherwise only the single returned page. If the request names no table, this mapper's
         * table is used.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * QueryRequest request = QueryRequest.builder()
         *     .indexName("email-index")
         *     .keyConditionExpression("email = :email")
         *     .expressionAttributeValues(Map.of(
         *         ":email", AttributeValue.builder().s("user@example.com").build()
         *     ))
         *     .build();
         *
         * userMapper.query(request)
         *     .thenAccept(dataset -> {
         *         // Use Dataset operations for analysis
         *         Dataset usersPerDept = dataset.groupBy("department", "userId", "userCount", Collectors.counting());
         *         usersPerDept.println();
         *     });
         * }</pre>
         *
         * @param queryRequest the QueryRequest specifying query parameters. Must not be null.
         * @return a CompletableFuture containing a Dataset of matching entities, whose columns are the entity properties, except that a
         *         query matching nothing gives an empty Dataset without any columns; a failed page request, or an item that cannot be
         *         converted to the entity class, fails the future with that exception wrapped in
         *         {@link java.util.concurrent.CompletionException}
         * @throws IllegalArgumentException if {@code queryRequest} is null or the request specifies a different table name, or no item can
         *         be read into this mapper's entity class (see {@link Mapper})
         */
        public CompletableFuture<Dataset> query(final QueryRequest queryRequest) throws IllegalArgumentException {
            return dynamoDBExecutor.query(forTable(tableName, queryRequest), mapping.readTargetClass());
        }

        /**
         * Asynchronously executes a query and returns results as a Stream.
         *
         * <p>This method performs a query operation and returns results as a Stream for
         * efficient processing of large result sets. The Stream allows lazy evaluation
         * and can handle pagination automatically for large queries. An {@code exclusiveStartKey} on the request is only
         * the starting point: unlike {@link #list(QueryRequest)}, the stream still continues to the last page. Pages are
         * fetched, and failures thrown, while the stream is consumed, as for
         * {@link AsyncDynamoDBExecutor#stream(QueryRequest, Class)}. If the request names no table, this mapper's table is
         * used.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * QueryRequest request = QueryRequest.builder()
         *     .indexName("status-index")   // a key condition may only use key attributes, so query a GSI keyed on status
         *     .keyConditionExpression("#status = :status")
         *     .expressionAttributeNames(Map.of("#status", "status"))
         *     .expressionAttributeValues(Map.of(
         *         ":status", AttributeValue.builder().s("ACTIVE").build()
         *     ))
         *     .limit(100)  // Process in batches
         *     .build();
         *
         * try (Stream<User> stream = userMapper.stream(request).join()) {
         *     stream.filter(user -> user.getAge() > 18)
         *           .map(User::getEmail)
         *           .forEach(email -> sendNotification(email));
         * }
         * }</pre>
         *
         * @param queryRequest the QueryRequest specifying query parameters. Must not be null.
         * @return a CompletableFuture containing a Stream of matching entities
         * @throws IllegalArgumentException if {@code queryRequest} is null or the request specifies a different table name, or no item can
         *         be read into this mapper's entity class (see {@link Mapper})
         */
        public CompletableFuture<Stream<T>> stream(final QueryRequest queryRequest) throws IllegalArgumentException {
            return dynamoDBExecutor.stream(forTable(tableName, queryRequest), mapping.readTargetClass());
        }

        /**
         * Asynchronously performs a table scan with specified attributes to retrieve.
         *
         * <p>This method scans the entire table and returns all items, optionally projecting
         * only the specified attributes. Scans are expensive operations that read every item
         * in the table and should be used sparingly.</p>
         *
         * <p><b>Performance Warning:</b> Scans consume read capacity for every item in the table,
         * regardless of whether they match any filter criteria.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * List<String> attributes = Arrays.asList("userId", "email", "lastLogin");
         *
         * try (Stream<User> stream = userMapper.scan(attributes).join()) {
         *     stream.forEach(user -> System.out.println(user.getEmail()));
         * }
         * }</pre>
         *
         * @param attributesToGet list of attribute names to retrieve; null or empty for all attributes
         * @return a CompletableFuture containing a Stream of all entities in the table
         * @throws IllegalArgumentException if no item can be read into this mapper's entity class (see {@link Mapper})
         */
        public CompletableFuture<Stream<T>> scan(final List<String> attributesToGet) throws IllegalArgumentException {
            return dynamoDBExecutor.scan(tableName, attributesToGet, mapping.readTargetClass());
        }

        /**
         * Asynchronously performs a table scan with filter conditions.
         *
         * <p>This method scans the entire table with specified filter conditions. Note that
         * filters are applied after the scan reads items, so this still consumes read capacity
         * for all items in the table. Consider using queries with indexes for better performance.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Condition> scanFilter = new HashMap<>();
         * scanFilter.put("age", Condition.builder()
         *     .comparisonOperator(ComparisonOperator.GT)
         *     .attributeValueList(AttributeValue.builder().n("18").build())
         *     .build());
         *
         * try (Stream<User> stream = userMapper.scan(scanFilter).join()) {
         *     stream.forEach(user -> processAdultUser(user));
         * }
         * }</pre>
         *
         * @param scanFilter map of attribute names to filter conditions, or null for no filter
         * @return a CompletableFuture containing a Stream of entities matching the filter
         * @throws IllegalArgumentException if no item can be read into this mapper's entity class (see {@link Mapper})
         */
        public CompletableFuture<Stream<T>> scan(final Map<String, Condition> scanFilter) throws IllegalArgumentException {
            return dynamoDBExecutor.scan(tableName, scanFilter, mapping.readTargetClass());
        }

        /**
         * Asynchronously performs a table scan with both projection and filter.
         *
         * <p>This method combines attribute projection and filtering in a single scan operation.
         * This is useful when you need specific attributes from items matching certain criteria,
         * but remember that scans are expensive operations.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * List<String> attributes = Arrays.asList("userId", "email");
         * Map<String, Condition> filter = createAgeFilter(18);
         *
         * try (Stream<User> stream = userMapper.scan(attributes, filter).join()) {
         *     List<String> emails = stream.map(User::getEmail)
         *                                 .collect(Collectors.toList());
         *     sendBulkEmail(emails);
         * }
         * }</pre>
         *
         * @param attributesToGet list of attribute names to retrieve; null or empty for all attributes
         * @param scanFilter map of attribute names to filter conditions, or null for no filter
         * @return a CompletableFuture containing a Stream of filtered entities
         * @throws IllegalArgumentException if no item can be read into this mapper's entity class (see {@link Mapper})
         */
        public CompletableFuture<Stream<T>> scan(final List<String> attributesToGet, final Map<String, Condition> scanFilter) throws IllegalArgumentException {
            return dynamoDBExecutor.scan(tableName, attributesToGet, scanFilter, mapping.readTargetClass());
        }

        /**
         * Asynchronously performs a scan using a custom ScanRequest.
         *
         * <p>This method provides full control over the scan operation, allowing specification
         * of filter expressions, pagination, parallel scans, and other advanced options.
         * If the table name is not specified in the request, it will be automatically set.</p>
         *
         * <p><b>Advanced Features:</b></p>
         * <ul>
         * <li>Filter expressions for complex conditions</li>
         * <li>Pagination with exclusiveStartKey</li>
         * <li>Parallel scans for large tables</li>
         * <li>Consistent reads (Note: expensive for scans)</li>
         * </ul>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * ScanRequest request = ScanRequest.builder()
         *     .filterExpression("age > :minAge AND #status = :status")
         *     .expressionAttributeNames(Map.of("#status", "status"))
         *     .expressionAttributeValues(Map.of(
         *         ":minAge", AttributeValue.builder().n("21").build(),
         *         ":status", AttributeValue.builder().s("ACTIVE").build()
         *     ))
         *     .limit(1000)
         *     .build();
         *
         * try (Stream<User> stream = userMapper.scan(request).join()) {
         *     processActiveAdults(stream);
         * }
         * }</pre>
         *
         * @param scanRequest the complete ScanRequest. Must not be null.
         * @return a CompletableFuture containing a Stream of entities from the scan
         * @throws IllegalArgumentException if {@code scanRequest} is null or the request specifies a different table name, or no item can
         *         be read into this mapper's entity class (see {@link Mapper})
         */
        public CompletableFuture<Stream<T>> scan(final ScanRequest scanRequest) throws IllegalArgumentException {
            return dynamoDBExecutor.scan(forTable(tableName, scanRequest), mapping.readTargetClass());
        }

        /**
         * Builds the primary-key attribute map of {@code entity}, validating every key value.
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
                    value -> AttributeValueUpdate.builder().action(AttributeAction.PUT).value(value).build());

            N.checkArgument(N.notEmpty(attributeUpdates), "No non-key attributes to update for table '%s'", tableName);
            return attributeUpdates;
        }
    }
}
