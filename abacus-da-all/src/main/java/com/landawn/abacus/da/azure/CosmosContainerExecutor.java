/*
 * Copyright (C) 2022 HaiYang Li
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
package com.landawn.abacus.da.azure;

import static com.landawn.abacus.query.Dsl.PAC;
import static com.landawn.abacus.query.Dsl.PLC;
import static com.landawn.abacus.query.Dsl.PSC;

import java.net.HttpURLConnection;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReferenceArray;

import com.azure.cosmos.CosmosContainer;
import com.azure.cosmos.CosmosException;
import com.azure.cosmos.models.CosmosItemIdentity;
import com.azure.cosmos.models.CosmosItemRequestOptions;
import com.azure.cosmos.models.CosmosItemResponse;
import com.azure.cosmos.models.CosmosPatchItemRequestOptions;
import com.azure.cosmos.models.CosmosPatchOperations;
import com.azure.cosmos.models.CosmosQueryRequestOptions;
import com.azure.cosmos.models.FeedResponse;
import com.azure.cosmos.models.PartitionKey;
import com.azure.cosmos.models.SqlParameter;
import com.azure.cosmos.models.SqlQuerySpec;
import com.azure.cosmos.util.CosmosPagedIterable;
import com.landawn.abacus.annotation.Beta;
import com.landawn.abacus.annotation.NonColumn;
import com.landawn.abacus.da.ContainerTypes;
import com.landawn.abacus.da.DottedPaths;
import com.landawn.abacus.da.cs;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.parser.ParserUtil.BeanInfo;
import com.landawn.abacus.parser.ParserUtil.PropInfo;
import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.query.Dsl;
import com.landawn.abacus.query.QueryUtil;
import com.landawn.abacus.query.QueryUtil.ColumnInfo;
import com.landawn.abacus.query.SqlBuilder;
import com.landawn.abacus.query.condition.AbstractBetween;
import com.landawn.abacus.query.condition.AbstractIn;
import com.landawn.abacus.query.condition.AbstractInSubQuery;
import com.landawn.abacus.query.condition.Binary;
import com.landawn.abacus.query.condition.Cell;
import com.landawn.abacus.query.condition.ComposableCell;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.query.condition.Junction;
import com.landawn.abacus.query.condition.SubQuery;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.Beans;
import com.landawn.abacus.util.ImmutableMap;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.OperationType;
import com.landawn.abacus.util.Strings;
import com.landawn.abacus.util.u.Optional;
import com.landawn.abacus.util.stream.Stream;

/**
 * Performs document operations and streams query results from one Azure Cosmos DB {@link CosmosContainer}.
 * The caller supplies the container and manages its client. Item operations expose SDK responses, including
 * request charges and entity tags. A missing item produces an empty result from {@link #get(String, PartitionKey, Class)}
 * or {@code null} from {@link #gett(String, PartitionKey, Class)}.
 *
 * <p>Pass Cosmos SQL or a {@link SqlQuerySpec} directly, or use a {@link Condition} to build a query with
 * bound values. The configured naming policy applies to generated queries. The SDK controls document serialization.</p>
 *
 * <p><b>Basic Usage Examples:</b></p>
 * <pre>{@code
 * // Initialize with Cosmos DB container
 * try (CosmosClient client = new CosmosClientBuilder()
 *         .endpoint("https://myaccount.documents.azure.com:443/")
 *         .key("mykey")
 *         .buildClient()) {
 *
 *     CosmosContainer container = client.getDatabase("ecommerce")
 *                                       .getContainer("products");
 *     CosmosContainerExecutor executor = new CosmosContainerExecutor(container);
 *
 *     // Document operations
 *     Product product = new Product("prod123", "Laptop", "Electronics", 999.99);
 *
 *     // Create
 *     CosmosItemResponse<Product> response = executor.createItem(product);
 *     System.out.println("RUs consumed: " + response.getRequestCharge());
 *
 *     // Read
 *     Product retrieved = executor.readItem("prod123",
 *                                           new PartitionKey("Electronics"),
 *                                           Product.class).getItem();
 *
 *     // Update (replace by id within the partition)
 *     product.setPrice(899.99);
 *     executor.replaceItem("prod123", new PartitionKey("Electronics"), product);
 *
 *     // Delete
 *     executor.deleteItem("prod123", new PartitionKey("Electronics"));
 * }
 * }</pre>
 *
 * <p><b>Advanced Query Examples:</b></p>
 * <pre>{@code
 * // Parameterized SQL queries via SqlQuerySpec
 * SqlQuerySpec spec = new SqlQuerySpec(
 *     "SELECT * FROM c WHERE c.category = @category AND c.price > @minPrice",
 *     Arrays.asList(
 *         new SqlParameter("@category", "Electronics"),
 *         new SqlParameter("@minPrice", 500.0)
 *     )
 * );
 * List<Product> expensiveElectronics = executor.streamItems(spec, Product.class)
 *                                              .toList();
 *
 * // Condition-based queries built from the integrated query API
 * Condition cond = Filters.and(
 *     Filters.eq("category", "Electronics"),
 *     Filters.between("price", 100, 1000));
 * List<Product> products = executor.streamItems(cond, Product.class).toList();
 *
 * // Stream processing for large result sets
 * executor.streamItems("SELECT * FROM c WHERE c.inStock = true", Product.class)
 *        .filter(p -> p.getPrice() > 100)
 *        .forEach(System.out::println);
 * }</pre>
 *
 * <h2>Partition Key Considerations</h2>
 * <p>Cosmos DB requires partition keys for optimal performance. This executor handles partition keys in several ways:</p>
 * <ul>
 * <li>Automatic extraction from document objects when possible</li>
 * <li>Explicit partition key specification for operations</li>
 * <li>Cross-partition query support with performance implications</li>
 * </ul>
 *
 * <h2>Request Units (RU) Management</h2>
 * <p>Most operations return response objects that include RU consumption information, enabling cost monitoring
 * and optimization. The executor supports request options for fine-tuning performance characteristics.</p>
 *
 * <h2>Thread Safety</h2>
 * <p>This class is thread-safe and designed for concurrent use. The underlying {@link CosmosContainer}
 * is thread-safe, and this executor maintains no mutable state that would cause thread safety issues.
 * Mutable SDK request-options objects, however, should not be modified or shared across concurrent calls.</p>
 *
 * <p>The SDK writes the partition key of an operation into a non-null request-options object passed with it (for example to
 * {@code readItem}, {@code get}, {@code replaceItem}, {@code patchItem}, {@code deleteItem(String, PartitionKey, ...)},
 * {@code deleteAllItemsByPartitionKey}, or the {@code createItem}/{@code upsertItem} overloads that take a partition key), and a
 * partition key held by the options takes precedence over the one in an item. Reusing such an options object for
 * {@code createItem(item, options)}, {@code upsertItem(item, options)}, or {@code deleteItem(item, options)} therefore targets the
 * earlier partition: the write is rejected because the partition keys differ, and the delete removes the item with the same id in
 * that partition, if there is one. Likewise, {@code readAllItems}/{@code streamAllItems} store their partition key in the
 * {@link CosmosQueryRequestOptions} passed with them, so reusing that object for a query scopes the query to that partition.
 * Use a new options object for each call.</p>
 *
 * <h2>Streaming and Read-Ahead</h2>
 * <p>{@code streamItems} and {@code streamAllItems} subscribe to the SDK's page stream on first consumption.
 * Closing an unused stream sends no requests. A terminal operation closes the stream and cancels outstanding reads.
 * When using {@code iterator()}, close the stream explicitly with try-with-resources. Service failures surface as a
 * {@link CosmosException} during consumption.</p>
 *
 * <p>The SDK may read ahead by hundreds of pages, even for a short-circuiting operation. Its partition prefetch
 * options do not bound the entire pipeline. Reading by page avoids the additional buffering of the SDK's item stream.</p>
 *
 * <h2>Lifecycle</h2>
 * <p>This executor does not own or close the client from which the container was obtained. The caller remains
 * responsible for closing the owning {@code CosmosClient} when it is no longer needed.</p>
 *
 * <h2>Naming Policy Integration</h2>
 * <p>The executor supports configurable naming policies for mapping Java property names to Cosmos DB field names
 * when constructing queries through the {@link SqlBuilder}-based overloads (the {@link Condition}-based
 * {@code streamItems} methods). Supported policies are:</p>
 * <ul>
 * <li><strong>{@link NamingPolicy#SNAKE_CASE}:</strong> {@code firstName} maps to {@code first_name}</li>
 * <li><strong>{@link NamingPolicy#SCREAMING_SNAKE_CASE}:</strong> {@code firstName} maps to {@code FIRST_NAME}</li>
 * <li><strong>{@link NamingPolicy#CAMEL_CASE}:</strong> {@code firstName} stays as {@code firstName}</li>
 * </ul>
 * <p>The naming policy does <i>not</i> affect document serialization performed by the underlying
 * Cosmos SDK; only the SQL identifiers generated by {@code SqlBuilder} are transformed.
 * Values supplied through {@link Condition} objects are sent as Cosmos query parameters.
 * The SDK's default serializer stores Java property names unchanged (a {@code firstName} property is
 * written as the JSON field {@code firstName}), so for items written through this executor with the default
 * serializer use {@link NamingPolicy#CAMEL_CASE}; with the default {@link NamingPolicy#SNAKE_CASE} policy,
 * a multi-word property such as {@code firstName} is queried as {@code c.first_name} and matches only
 * items whose JSON field is actually named {@code first_name} (for example via {@code @JsonProperty} or a
 * custom item serializer).</p>
 *
 * <p><b>Naming convention:</b> this executor mirrors the Azure Cosmos DB SDK's "Item" vocabulary
 * ({@code readItem}, {@code readMany}, {@code readAllItems}, {@code queryItems}, {@code createItem},
 * {@code upsertItem}, {@code replaceItem}, {@code patchItem}, {@code deleteItem}), augmented with a few
 * abacus-style conveniences (the {@code get}/{@code gett} pair returning an {@code Optional} / a nullable
 * item for a missing document, and {@code streamItems} including
 * a {@code Condition}-based overload). It does <i>not</i> adopt the abacus "house" CRUD vocabulary
 * ({@code findFirst}/{@code list}/{@code insert}/{@code update}) used by the {@code Condition}-based
 * executors such as Cassandra and BigQuery.</p>
 *
 * @see CosmosContainer
 * @see CosmosItemResponse
 * @see SqlQuerySpec
 * @see PartitionKey
 * @see SqlBuilder
 * @see com.landawn.abacus.query.Filters
 */
@Beta
public class CosmosContainerExecutor {

    private static final Set<String> COSMOS_CONDITION_KEYWORDS = Set.of("AND", "OR", "NOT", "BETWEEN", "IN", "LIKE", "IS", "NULL", "TRUE", "FALSE", "UNDEFINED",
            "SELECT", "FROM", "WHERE", "DISTINCT", "TOP", "AS", "JOIN", "ON", "WITHIN", "OFFSET", "LIMIT", "ORDER", "BY", "ASC", "DESC", "GROUP", "HAVING");

    // Keyword tokens of the Cosmos DB NoSQL grammar that cannot be used as identifiers (the grammar's identifier rule admits only
    // ALL, FIRST and LAST among its keywords). A property named like one must be written with the bracket accessor: c["value"]
    // is valid while c.value is a syntax error, and such a name cannot be the FROM source. These keywords are case-insensitive.
    private static final Set<String> COSMOS_RESERVED_WORDS = Set.of("AND", "ARRAY", "AS", "ASC", "BETWEEN", "BY", "DESC", "DISTINCT", "ESCAPE", "EXISTS",
            "FROM", "GROUP", "IN", "JOIN", "LEFT", "LIKE", "LIMIT", "NOT", "OFFSET", "OR", "ORDER", "RANK", "RIGHT", "SELECT", "TOP", "VALUE", "WHERE");

    // The keywords that stay keywords where the SQL builder copied an expression as written (inside an array literal, after a glued
    // ':'): the operators and literals of a Cosmos DB expression; IS, which the condition rewrite turns into a function call
    // (x IS NULL is IS_NULL(x)); and AS, which no valid expression holds there but which is kept a keyword rather than read as a
    // column. The clause keywords (VALUE, ORDER, TOP, ...) are not among them: outside a sub-query they can only be names. ESCAPE is
    // such a keyword only before a string literal (LIKE 'a!%' ESCAPE '!').
    private static final Set<String> COSMOS_EXPRESSION_KEYWORDS = Set.of("NOT", "AND", "OR", "IN", "IS", "BETWEEN", "LIKE", "AS", "TRUE", "FALSE", "NULL",
            "UNDEFINED");

    // The literal keywords and udf are reserved only in this exact lower-case spelling (c.NULL is an ordinary property path).
    private static final Set<String> COSMOS_LOWER_CASE_RESERVED_WORDS = Set.of("true", "false", "null", "undefined", "udf");

    private static final List<String> COSMOS_OPERAND_BOUNDARIES = List.of("WHERE", "AND", "OR", "BETWEEN");
    private static final List<String> UNSUPPORTED_IS_TESTS = List.of("NAN", "INFINITE", "UNKNOWN");

    // Keywords directly followed by an operand expression. Any other name or literal before AND/OR/BETWEEN in the condition
    // completes an operand (clause keywords such as VALUE or TOP occur only inside subqueries, so there they are property names).
    private static final Set<String> COSMOS_OPERAND_INTRODUCING_KEYWORDS = Set.of("AND", "OR", "NOT", "BETWEEN", "LIKE");

    // Keywords a positional placeholder can directly follow ("WHERE ? + x IS NULL", "AND ? IS NULL"); a '?' after one of them is a
    // placeholder operand, never a ternary delimiter.
    private static final Set<String> COSMOS_KEYWORDS_BEFORE_OPERAND = Set.of("AND", "OR", "NOT", "BETWEEN", "LIKE", "IN", "IS", "WHERE", "SELECT", "VALUE",
            "DISTINCT", "ESCAPE", "TOP", "OFFSET", "LIMIT", "BY", "ON", "XOR");

    // Cosmos DB SQL requires every property reference to be bound to the FROM source/alias; bare
    // identifiers (e.g. "category") are a syntax error. Building with this alias makes SqlBuilder
    // emit a Cosmos-valid form, e.g. SELECT * FROM entity c WHERE c.category = @p0.
    private static final String COSMOS_ALIAS = "c";

    // The nesting depth of subscripts glued to a name from which abacus-query's SQL builder copies a subscript's interior as written
    // instead of rendering its names (QueryUtil.MAX_RENDERED_SUBSCRIPT_DEPTH, private there).
    private static final int MAX_RENDERED_SQL_SUBSCRIPT_DEPTH = 8;

    // How deep sub-queries of a raw expression are nested at most where they are read side by side (appendCosmosNamesMapped calls
    // itself once per level); a sub-query nested deeper is copied as generated.
    private static final int MAX_COSMOS_SUB_QUERY_READ_DEPTH = 32;

    private static final String[] PARAM_NAMES = new String[32];

    static {
        for (int i = 0; i < PARAM_NAMES.length; i++) {
            PARAM_NAMES[i] = "@p" + i;
        }
    }

    private final CosmosContainer cosmosContainer;
    private final NamingPolicy namingPolicy;
    private final Dsl dsl;

    /**
     * Constructs a new CosmosContainerExecutor with the default naming policy.
     *
     * <p>Uses {@link NamingPolicy#SNAKE_CASE} as the default naming policy. The naming
     * policy is applied only when this executor builds SQL on the caller's behalf via the
     * {@link Condition}-based {@code streamItems} overloads; it does <i>not</i> influence
     * how documents are serialized/deserialized by the underlying Cosmos SDK. Because the SDK's
     * default serializer keeps Java property names unchanged, use
     * {@link #CosmosContainerExecutor(CosmosContainer, NamingPolicy)} with {@link NamingPolicy#CAMEL_CASE}
     * to query multi-word properties (such as {@code firstName}) of items written with that serializer.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * CosmosContainer container = client.getDatabase("ecommerce").getContainer("products");
     *
     * // Typical: wrap a container; the wrapped instance is exposed via cosmosContainer()
     * CosmosContainerExecutor executor = new CosmosContainerExecutor(container);
     * executor.cosmosContainer(); // returns the same 'container' instance (==)
     *
     * // Edge: null container is rejected eagerly
     * new CosmosContainerExecutor((CosmosContainer) null); // throws IllegalArgumentException
     * }</pre>
     *
     * @param cosmosContainer the Cosmos DB container to wrap (must not be null)
     * @throws IllegalArgumentException if {@code cosmosContainer} is null
     */
    public CosmosContainerExecutor(final CosmosContainer cosmosContainer) throws IllegalArgumentException {
        this(cosmosContainer, NamingPolicy.SNAKE_CASE);
    }

    /**
     * Constructs a new CosmosContainerExecutor with the specified naming policy.
     *
     * <p>The naming policy is used by the {@link Condition}-based {@code streamItems}
     * overloads when this executor generates SQL via {@link SqlBuilder}; it controls how
     * Java property names are rendered as SQL identifiers (for example, {@code firstName}
     * becomes {@code first_name} under {@link NamingPolicy#SNAKE_CASE}). It does <i>not</i>
     * affect document JSON serialization performed by the Cosmos SDK.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * CosmosContainer container = client.getDatabase("ecommerce").getContainer("products");
     *
     * // Typical: SCREAMING_SNAKE_CASE renders e.g. firstName -> FIRST_NAME in generated SQL
     * CosmosContainerExecutor executor =
     *     new CosmosContainerExecutor(container, NamingPolicy.SCREAMING_SNAKE_CASE);
     * executor.cosmosContainer(); // returns the same 'container' instance (==)
     *
     * // Typical: CAMEL_CASE keeps property names as-is in generated SQL
     * new CosmosContainerExecutor(container, NamingPolicy.CAMEL_CASE);
     *
     * // Edge: null container is rejected
     * new CosmosContainerExecutor(null, NamingPolicy.SNAKE_CASE); // throws IllegalArgumentException
     *
     * // Edge: null naming policy is rejected
     * new CosmosContainerExecutor(container, (NamingPolicy) null); // throws IllegalArgumentException
     * }</pre>
     *
     * @param cosmosContainer the Cosmos DB container to wrap (must not be null)
     * @param namingPolicy the naming policy used for SQL identifier generation
     *                     (must not be null; one of {@link NamingPolicy#SNAKE_CASE},
     *                     {@link NamingPolicy#SCREAMING_SNAKE_CASE}, or
     *                     {@link NamingPolicy#CAMEL_CASE})
     * @throws IllegalArgumentException if {@code cosmosContainer} or {@code namingPolicy} is null, or if {@code namingPolicy} is not one of the
     *         three supported policies
     */
    public CosmosContainerExecutor(final CosmosContainer cosmosContainer, final NamingPolicy namingPolicy) throws IllegalArgumentException {
        N.checkArgNotNull(cosmosContainer, "cosmosContainer");
        N.checkArgNotNull(namingPolicy, cs.namingPolicy);
        dsl = switch (namingPolicy) {
            case SNAKE_CASE -> PSC;
            case SCREAMING_SNAKE_CASE -> PAC;
            case CAMEL_CASE -> PLC;
            default -> throw new IllegalArgumentException(
                    "Unsupported naming policy: " + namingPolicy + ". Only SNAKE_CASE, SCREAMING_SNAKE_CASE and CAMEL_CASE are supported");
        };
        this.cosmosContainer = cosmosContainer;
        this.namingPolicy = namingPolicy;
    }

    /**
     * Returns the underlying Cosmos DB container.
     *
     * <p>This provides direct access to the wrapped {@link CosmosContainer} for operations
     * not provided by this executor.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * CosmosContainer container = client.getDatabase("ecommerce").getContainer("products");
     * CosmosContainerExecutor executor = new CosmosContainerExecutor(container);
     *
     * // Returns the exact same instance passed to the constructor (never null)
     * CosmosContainer raw = executor.cosmosContainer(); // raw == container
     *
     * // Use for SDK operations not wrapped by this executor
     * raw.read(); // direct CosmosContainer call
     * }</pre>
     *
     * @return the underlying CosmosContainer instance
     */
    public CosmosContainer cosmosContainer() {
        return cosmosContainer;
    }

    /**
     * Returns the naming policy configured for this executor.
     *
     * <p>The naming policy controls how Java property names are rendered as SQL identifiers
     * by the {@link Condition}-based {@code streamItems} overloads. It does <i>not</i> affect
     * document serialization performed by the Cosmos SDK.</p>
     *
     * @return the configured {@link NamingPolicy} (never {@code null})
     */
    public NamingPolicy namingPolicy() {
        return namingPolicy;
    }

    /**
     * Creates a new item in the container.
     *
     * <p>The item will be serialized to JSON and inserted into the container. The partition key
     * will be extracted automatically from the item based on the container's partition key definition.
     * This is the simplest form of item creation, using default request options and automatic
     * partition key detection.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Define a product entity
     * Product product = new Product();
     * product.setId("prod123");
     * product.setName("Laptop");
     * product.setCategory("Electronics"); // Assuming category is the partition key
     * product.setPrice(999.99);
     *
     * // Create the item
     * CosmosItemResponse<Product> response = executor.createItem(product);
     *
     * // Access response metadata
     * System.out.println("Request charge: " + response.getRequestCharge() + " RUs");
     * System.out.println("Status code: " + response.getStatusCode());
     * System.out.println("ETag: " + response.getETag());
     *
     * // Get the created item
     * Product createdProduct = response.getItem();
     * }</pre>
     *
     * @param <T> the type of the item to create
     * @param item the item to create (must not be null)
     * @return a CosmosItemResponse containing the created item and metadata including RU consumption
     * @throws IllegalArgumentException if {@code item} is null or the default Cosmos serializer cannot convert it to a JSON document, including
     *         failure of an item property getter
     * @throws CosmosException if Cosmos rejects the create request because the item already exists, its data or partition key is invalid, or
     *         authorization fails
     */
    public <T> CosmosItemResponse<T> createItem(final T item) throws IllegalArgumentException, CosmosException {
        N.checkArgNotNull(item, cs.item);

        return cosmosContainer.createItem(item);
    }

    /**
     * Creates a new item in the container with explicit partition key and options.
     *
     * <p>This method provides full control over the create operation by allowing explicit
     * specification of the partition key and request options such as consistency level,
     * indexing directives, and response-body suppression. This is useful when you need to override
     * automatic partition key detection or when you want fine-grained control over the
     * operation behavior.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Product product = new Product("prod123", "Laptop", "Electronics", 999.99);
     *
     * // Create with explicit partition key
     * PartitionKey partitionKey = new PartitionKey("Electronics");
     *
     * // Configure request options
     * CosmosItemRequestOptions options = new CosmosItemRequestOptions();
     * options.setConsistencyLevel(ConsistencyLevel.STRONG);
     *
     * // createItem already rejects an existing id in the same partition with HTTP 409.
     * // If-None-Match is ignored for writes; no conditional-create header is needed.
     *
     * // Create the item
     * CosmosItemResponse<Product> response = executor.createItem(
     *     product,
     *     partitionKey,
     *     options
     * );
     *
     * System.out.println("Created with RU charge: " + response.getRequestCharge());
     * }</pre>
     *
     * @param <T> the type of the item to create
     * @param item the item to create (must not be null)
     * @param partitionKey the partition key for the item (may be null, in which case the partition key
     *                     is extracted from the item content by the Azure Cosmos SDK)
     * @param options additional options for the create operation (can be null for default behavior)
     * @return a CosmosItemResponse containing the created item and metadata
     * @throws IllegalArgumentException if {@code item} is null or the default Cosmos serializer cannot convert it to a JSON document, including
     *         failure of an item property getter
     * @throws CosmosException if Cosmos rejects the create request because the item already exists, its data or partition key is invalid, or
     *         authorization fails
     */
    public <T> CosmosItemResponse<T> createItem(final T item, final PartitionKey partitionKey, final CosmosItemRequestOptions options)
            throws IllegalArgumentException, CosmosException {
        N.checkArgNotNull(item, cs.item);

        return cosmosContainer.createItem(item, partitionKey, options);
    }

    /**
     * Creates a new item in the container with specified options.
     *
     * <p>This method creates a new document in the container with additional request options
     * but uses the automatic partition key extraction from the item. Useful when you need
     * to control aspects like consistency level or an indexing directive without explicitly
     * specifying the partition key.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Product product = new Product("prod456", "Mouse", "Electronics", 29.99);
     *
     * // Configure options without explicit partition key
     * CosmosItemRequestOptions options = new CosmosItemRequestOptions();
     * options.setContentResponseOnWriteEnabled(false);           // Reduce the response payload
     * options.setIndexingDirective(IndexingDirective.EXCLUDE);   // Skip indexing for this item
     *
     * CosmosItemResponse<Product> response = executor.createItem(product, options);
     *
     * System.out.println("Item created, RU charge: " + response.getRequestCharge());
     * }</pre>
     *
     * @param <T> the type of the item to create
     * @param item the item to create (must not be null)
     * @param options additional options for the create operation (can be null for default behavior). Do not reuse an options
     *                object passed to an operation with a partition key: the SDK stored that key in it, and the key would be used
     *                instead of the item's (see the class documentation).
     * @return a CosmosItemResponse containing the created item and metadata
     * @throws IllegalArgumentException if {@code item} is null or the default Cosmos serializer cannot convert it to a JSON document, including
     *         failure of an item property getter
     * @throws CosmosException if Cosmos rejects the create request because the item already exists, its data or partition key is invalid, or
     *         authorization fails
     */
    public <T> CosmosItemResponse<T> createItem(final T item, final CosmosItemRequestOptions options) throws IllegalArgumentException, CosmosException {
        N.checkArgNotNull(item, cs.item);

        return cosmosContainer.createItem(item, options);
    }

    /**
     * Creates or updates an item in the container (upsert operation).
     *
     * <p>If an item with the same id and partition key exists, it will be replaced.
     * If it doesn't exist, a new item will be created. The partition key is automatically
     * extracted from the item based on the container's partition key definition. This
     * operation is useful for scenarios where you don't know whether the item already exists.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Create or update a product
     * Product product = new Product();
     * product.setId("prod789");
     * product.setName("Keyboard");
     * product.setCategory("Electronics");
     * product.setPrice(79.99);
     * product.setLastUpdated(System.currentTimeMillis());
     *
     * // Upsert - will create if new, replace if exists
     * CosmosItemResponse<Product> response = executor.upsertItem(product);
     *
     * // Check if it was created (201) or replaced (200)
     * int statusCode = response.getStatusCode();
     * if (statusCode == 201) {
     *     System.out.println("New item created");
     * } else if (statusCode == 200) {
     *     System.out.println("Existing item updated");
     * }
     *
     * System.out.println("RU consumed: " + response.getRequestCharge());
     * }</pre>
     *
     * @param <T> the type of the item to upsert
     * @param item the item to create or update (must not be null)
     * @return a CosmosItemResponse containing the upserted item and metadata
     * @throws IllegalArgumentException if {@code item} is null or the default Cosmos serializer cannot convert it to a JSON document, including
     *         failure of an item property getter
     * @throws CosmosException if Cosmos rejects the upsert request because its data or partition key is invalid, its access condition fails, or
     *         authorization fails
     *
     * @see #createItem(Object) for create-only operations
     * @see #replaceItem(String, PartitionKey, Object, CosmosItemRequestOptions) for replace-only operations
     */
    public <T> CosmosItemResponse<T> upsertItem(final T item) throws IllegalArgumentException, CosmosException {
        N.checkArgNotNull(item, cs.item);

        return cosmosContainer.upsertItem(item);
    }

    /**
     * Creates or updates an item with explicit partition key and options.
     *
     * <p>Performs an upsert operation with full control over partition key and request options.
     * This is useful when you need to override the automatic partition key detection or
     * when you want to specify options like consistency level, an indexing directive, or conditional updates.</p>
     *
     * <p>An If-Match ETag is checked only when the upsert replaces an existing item. If the item is absent,
     * the service creates it without checking that ETag. Use
     * {@link #replaceItem(String, PartitionKey, Object, CosmosItemRequestOptions)} when a concurrent deletion must cause failure.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * PartitionKey partitionKey = new PartitionKey("Electronics");
     * CosmosItemResponse<Product> current =
     *     executor.readItem("prod999", partitionKey, Product.class);
     * Product product = current.getItem();
     * product.setPrice(299.99);
     *
     * // Configure upsert options
     * CosmosItemRequestOptions options = new CosmosItemRequestOptions();
     * options.setConsistencyLevel(ConsistencyLevel.SESSION);
     *
     * // Check the ETag when replacing an existing item. If it was deleted, upsert creates it again.
     * options.setIfMatchETag(current.getETag());
     *
     * try {
     *     CosmosItemResponse<Product> response = executor.upsertItem(
     *         product,
     *         partitionKey,
     *         options
     *     );
     *     System.out.println("Upsert successful, RU: " + response.getRequestCharge());
     * } catch (CosmosException e) {
     *     if (e.getStatusCode() == 412) {
     *         System.out.println("Precondition failed - item was modified");
     *     }
     * }
     * }</pre>
     *
     * @param <T> the type of the item to upsert
     * @param item the item to create or update (must not be null)
     * @param partitionKey the partition key for the item (may be null, in which case the partition key
     *                     is extracted from the item content by the Azure Cosmos SDK)
     * @param options additional options for the upsert operation (can be null for default behavior)
     * @return a CosmosItemResponse containing the upserted item and metadata
     * @throws IllegalArgumentException if {@code item} is null or the default Cosmos serializer cannot convert it to a JSON document, including
     *         failure of an item property getter
     * @throws CosmosException if Cosmos rejects the upsert request because its data or partition key is invalid, its access condition fails, or
     *         authorization fails
     */
    public <T> CosmosItemResponse<T> upsertItem(final T item, final PartitionKey partitionKey, final CosmosItemRequestOptions options)
            throws IllegalArgumentException, CosmosException {
        N.checkArgNotNull(item, cs.item);

        return cosmosContainer.upsertItem(item, partitionKey, options);
    }

    /**
     * Creates or updates an item with specified options.
     *
     * <p>Performs an upsert operation using automatic partition key extraction from the item
     * but allows specification of request options such as consistency level, an indexing directive,
     * or conditional operations.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Product product = new Product("prod555", "Headphones", "Electronics", 149.99);
     *
     * // Omit the item body from the write response
     * CosmosItemRequestOptions options = new CosmosItemRequestOptions();
     * options.setContentResponseOnWriteEnabled(false); // Don't return the document body
     *
     * CosmosItemResponse<Product> response = executor.upsertItem(product, options);
     *
     * // Response will not contain the item, but metadata is available
     * System.out.println("Upsert completed with RU: " + response.getRequestCharge());
     * System.out.println("Status: " + response.getStatusCode());
     * }</pre>
     *
     * @param <T> the type of the item to upsert
     * @param item the item to create or update (must not be null)
     * @param options additional options for the upsert operation (can be null for default behavior). Do not reuse an options
     *                object passed to an operation with a partition key: the SDK stored that key in it, and the key would be used
     *                instead of the item's (see the class documentation).
     * @return a CosmosItemResponse containing the upserted item and metadata
     * @throws IllegalArgumentException if {@code item} is null or the default Cosmos serializer cannot convert it to a JSON document, including
     *         failure of an item property getter
     * @throws CosmosException if Cosmos rejects the upsert request because its data or partition key is invalid, its access condition fails, or
     *         authorization fails
     */
    public <T> CosmosItemResponse<T> upsertItem(final T item, final CosmosItemRequestOptions options) throws IllegalArgumentException, CosmosException {
        N.checkArgNotNull(item, cs.item);

        return cosmosContainer.upsertItem(item, options);
    }

    /**
     * Replaces an existing item with a new item using default request options.
     *
     * <p>This is a convenience overload of {@link #replaceItem(String, PartitionKey, Object, CosmosItemRequestOptions)}
     * with {@code null} request options.</p>
     *
     * @param <T> the type of the new item
     * @param oldItemId the id of the existing item to replace (must not be null or empty)
     * @param partitionKey the partition key of the item to replace (may be null, in which case the partition
     *                     key is extracted from {@code newItem} by the Azure Cosmos SDK)
     * @param newItem the new item that will replace the existing one (must not be null)
     * @return a {@link CosmosItemResponse} containing the replaced item and metadata such as
     *         RU charge, ETag, and status code
     * @throws IllegalArgumentException if {@code oldItemId} is null or empty, {@code newItem} is null, or the default Cosmos serializer
     *         cannot convert {@code newItem} to a JSON document
     * @throws CosmosException if the item is absent or Cosmos rejects the replacement data or partition key
     * @see #replaceItem(String, PartitionKey, Object, CosmosItemRequestOptions)
     * @see #upsertItem(Object)
     */
    public <T> CosmosItemResponse<T> replaceItem(final String oldItemId, final PartitionKey partitionKey, final T newItem)
            throws IllegalArgumentException, CosmosException {
        return replaceItem(oldItemId, partitionKey, newItem, null);
    }

    /**
     * Replaces an existing item with a new item.
     *
     * <p>This operation completely replaces the existing document with the new item.
     * The item must exist or the operation will fail. This is different from upsert
     * which will create the item if it doesn't exist.</p>
     *
     * <p>The replace operation is atomic and will either succeed completely or fail
     * without making any changes. It can be used with conditional options to perform
     * optimistic concurrency control using ETags.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * PartitionKey partitionKey = new PartitionKey("Electronics");
     * CosmosItemResponse<Product> current =
     *     executor.readItem("prod123", partitionKey, Product.class);
     * Product existingProduct = current.getItem();
     *
     * // Modify the product
     * Product updatedProduct = new Product(existingProduct.getId(),
     *                                     "Updated Laptop",
     *                                     "Electronics",
     *                                     1099.99);
     *
     * // Replace with ETag for optimistic concurrency
     * CosmosItemRequestOptions options = new CosmosItemRequestOptions()
     *     .setIfMatchETag(current.getETag());
     *
     * CosmosItemResponse<Product> response = executor.replaceItem(
     *     "prod123",
     *     partitionKey,
     *     updatedProduct,
     *     options
     * );
     * }</pre>
     *
     * @param <T> the type of the new item
     * @param oldItemId the id of the existing item to replace (must not be null or empty)
     * @param partitionKey the partition key of the item to replace (may be null, in which case the partition
     *                     key is extracted from {@code newItem} by the Azure Cosmos SDK)
     * @param newItem the new item that will replace the existing one (must not be null)
     * @param options additional options for the replace operation (can be null for default behavior)
     * @return a {@link CosmosItemResponse} containing the replaced item and metadata such as
     *         RU charge, ETag, and status code
     * @throws IllegalArgumentException if {@code oldItemId} is null or empty, {@code newItem} is null, or the default Cosmos serializer
     *         cannot convert {@code newItem} to a JSON document
     * @throws CosmosException if the item is absent, an ETag condition fails, or Cosmos rejects the replacement data or partition key
     *
     * @see #upsertItem(Object) for create-or-replace operations
     */
    public <T> CosmosItemResponse<T> replaceItem(final String oldItemId, final PartitionKey partitionKey, final T newItem,
            final CosmosItemRequestOptions options) throws IllegalArgumentException, CosmosException {
        checkItemId(oldItemId, cs.oldItemId);
        N.checkArgNotNull(newItem, cs.newItem);

        return cosmosContainer.replaceItem(newItem, oldItemId, partitionKey, options);
    }

    /**
     * Rejects a null or empty item id. WHY empty: Cosmos DB has no item with an empty id, and the SDK builds the path of the request from
     * the id, so an empty one addresses the item collection itself ({@code .../colls/c/docs}). A point read of it returns the feed of the
     * partition, which is then deserialized as if it were one item, and a delete, replace or patch is sent to the collection.
     */
    private static void checkItemId(final String itemId, final String argName) throws IllegalArgumentException {
        N.checkArgNotEmpty(itemId, argName);
    }

    /**
     * Performs partial updates on an item using patch operations.
     *
     * <p>Patch operations allow you to modify specific fields of a document without
     * replacing the entire document. This is more efficient than read-modify-write
     * patterns and supports atomic operations like increment, add, remove, and replace.
     * Patch operations are executed atomically on the server side.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * String itemId = "prod123";
     * PartitionKey partitionKey = new PartitionKey("Electronics");
     *
     * // Create patch operations
     * CosmosPatchOperations patchOps = CosmosPatchOperations.create();
     *
     * // Update price
     * patchOps.replace("/price", 899.99);
     *
     * // Increment view count
     * patchOps.increment("/viewCount", 1);
     *
     * // Add new field
     * patchOps.add("/tags", Arrays.asList("sale", "featured"));
     *
     * // Remove a field
     * patchOps.remove("/deprecated");
     *
     * // Execute patch
     * CosmosItemResponse<Product> response = executor.patchItem(
     *     itemId,
     *     partitionKey,
     *     patchOps,
     *     Product.class
     * );
     *
     * Product patchedProduct = response.getItem();
     * System.out.println("Patched price: " + patchedProduct.getPrice());
     * System.out.println("RU consumed: " + response.getRequestCharge());
     * }</pre>
     *
     * @param <T> the type of the item to patch
     * @param itemId the id of the item to patch (must not be null or empty)
     * @param partitionKey the partition key of the item (must not be null)
     * @param cosmosPatchOperations the patch operations to apply (must not be null)
     * @param targetClass the class type for deserializing the response (must not be null)
     * @return a CosmosItemResponse containing the patched item and metadata
     * @throws IllegalArgumentException if {@code itemId} is null or empty, or {@code partitionKey}, {@code cosmosPatchOperations}, or
     *         {@code targetClass} is null. The SDK stores the result type without checking it, so a null type would otherwise only fail
     *         later, when {@code getItem()} is called.
     * @throws CosmosException if the item or patch path is absent, an access condition fails, or Cosmos rejects the patch operations
     *
     * @see CosmosPatchOperations for available patch operations
     */
    public <T> CosmosItemResponse<T> patchItem(final String itemId, final PartitionKey partitionKey, final CosmosPatchOperations cosmosPatchOperations,
            final Class<T> targetClass) throws IllegalArgumentException, CosmosException {
        checkItemId(itemId, cs.itemId);
        N.checkArgNotNull(partitionKey, cs.partitionKey);
        N.checkArgNotNull(cosmosPatchOperations, cs.cosmosPatchOperations);
        N.checkArgNotNull(targetClass, cs.targetClass);

        return cosmosContainer.patchItem(itemId, partitionKey, cosmosPatchOperations, targetClass);
    }

    /**
     * Performs partial updates on an item using patch operations with additional options.
     *
     * <p>Extended patch operation that allows specification of additional options such as
     * consistency level, conditional patch based on ETag, or custom request options.
     * This provides full control over the patch operation behavior and enables advanced
     * scenarios like optimistic concurrency control.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * String itemId = "prod456";
     * PartitionKey partitionKey = new PartitionKey("Electronics");
     * String existingETag = executor.readItem(itemId, partitionKey, Product.class).getETag();
     *
     * // Create patch operations
     * CosmosPatchOperations patchOps = CosmosPatchOperations.create()
     *     .replace("/price", 799.99)
     *     .increment("/stockQuantity", -1);
     *
     * // Configure patch options with conditional update
     * CosmosPatchItemRequestOptions options = new CosmosPatchItemRequestOptions();
     * options.setIfMatchETag(existingETag);                             // Only patch if ETag matches
     * options.setFilterPredicate("from c where c.stockQuantity > 0");   // Conditional logic
     *
     * try {
     *     CosmosItemResponse<Product> response = executor.patchItem(
     *         itemId,
     *         partitionKey,
     *         patchOps,
     *         options,
     *         Product.class
     *     );
     *     System.out.println("Patch successful, new stock: " + response.getItem().getStockQuantity());
     * } catch (CosmosException e) {
     *     if (e.getStatusCode() == 412) {
     *         System.out.println("Patch failed: ETag mismatch or filter condition not met");
     *     }
     * }
     * }</pre>
     *
     * @param <T> the type of the item to patch
     * @param itemId the id of the item to patch (must not be null or empty)
     * @param partitionKey the partition key of the item (must not be null)
     * @param cosmosPatchOperations the patch operations to apply (must not be null)
     * @param options additional options for the patch operation (can be null for default behavior)
     * @param targetClass the class type for deserializing the response (must not be null)
     * @return a CosmosItemResponse containing the patched item and metadata
     * @throws IllegalArgumentException if {@code itemId} is null or empty, or {@code partitionKey}, {@code cosmosPatchOperations}, or
     *         {@code targetClass} is null. The SDK stores the result type without checking it, so a null type would otherwise only fail
     *         later, when {@code getItem()} is called.
     * @throws CosmosException if the item or patch path is absent, an access condition fails, or Cosmos rejects the patch operations
     *
     * @see CosmosPatchOperations for available patch operations
     * @see CosmosPatchItemRequestOptions for available options
     */
    public <T> CosmosItemResponse<T> patchItem(final String itemId, final PartitionKey partitionKey, final CosmosPatchOperations cosmosPatchOperations,
            final CosmosPatchItemRequestOptions options, final Class<T> targetClass) throws IllegalArgumentException, CosmosException {
        checkItemId(itemId, cs.itemId);
        N.checkArgNotNull(partitionKey, cs.partitionKey);
        N.checkArgNotNull(cosmosPatchOperations, cs.cosmosPatchOperations);
        N.checkArgNotNull(targetClass, cs.targetClass);

        return cosmosContainer.patchItem(itemId, partitionKey, cosmosPatchOperations, options, targetClass);
    }

    /**
     * Deletes an item from the container using the item object and default request options.
     *
     * <p>This is a convenience overload of {@link #deleteItem(Object, CosmosItemRequestOptions)}
     * with {@code null} request options.</p>
     *
     * @param item the item object containing id and partition key information (must not be null)
     * @return a CosmosItemResponse with metadata about the delete operation
     * @throws IllegalArgumentException if {@code item} is null or the default Cosmos serializer cannot convert it to a JSON document
     * @throws CosmosException if the item is absent or Cosmos rejects the delete request
     * @see #deleteItem(Object, CosmosItemRequestOptions)
     */
    public CosmosItemResponse<Object> deleteItem(final Object item) throws IllegalArgumentException, CosmosException {
        return deleteItem(item, null);
    }

    /**
     * Deletes an item from the container using the item object.
     *
     * <p>The item's id and partition key are automatically extracted from the provided
     * object to identify and delete the document. The entire object is not required,
     * only the id and partition key fields need to be populated. Make sure that the id is set, because neither this
     * method nor the SDK checks it: for a missing or {@code null} id the SDK asks for the id {@code "null"}, and fails with a 404
     * if there is none; for an empty id it sends the request to the item collection itself, which
     * {@link #deleteItem(String, PartitionKey, CosmosItemRequestOptions)} rejects.</p>
     *
     * <p>A partition key held by {@code options} takes precedence over the item's. The SDK stores the partition key of an
     * operation into the options object passed with it, so an options object reused from, for example, a {@code readItem}
     * call deletes the item with this id in the partition of that earlier call; use a new options object.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * CosmosItemResponse<Product> current = executor.readItem(
     *     "prod123", new PartitionKey("Electronics"), Product.class);
     * Product productToDelete = current.getItem();
     *
     * CosmosItemRequestOptions options = new CosmosItemRequestOptions();
     * options.setIfMatchETag(current.getETag()); // Only delete if not modified
     *
     * try {
     *     CosmosItemResponse<Object> response = executor.deleteItem(productToDelete, options);
     *     System.out.println("Delete RU cost: " + response.getRequestCharge());
     * } catch (CosmosException e) {
     *     if (e.getStatusCode() == 412) {
     *         System.out.println("Delete failed: Item was modified");
     *     } else {
     *         throw e;
     *     }
     * }
     * }</pre>
     *
     * @param item the item object containing id and partition key information (must not be null)
     * @param options additional options for the delete operation (can be null for default behavior)
     * @return a CosmosItemResponse with metadata about the delete operation
     * @throws IllegalArgumentException if {@code item} is null or the default Cosmos serializer cannot convert it to a JSON document
     * @throws CosmosException if the item is absent, an access condition fails, or Cosmos rejects the delete request
     */
    public CosmosItemResponse<Object> deleteItem(final Object item, final CosmosItemRequestOptions options) throws IllegalArgumentException, CosmosException {
        N.checkArgNotNull(item, cs.item);

        return cosmosContainer.deleteItem(item, options);
    }

    /**
     * Deletes an item from the container using explicit id and partition key with default request options.
     *
     * <p>This is a convenience overload of {@link #deleteItem(String, PartitionKey, CosmosItemRequestOptions)}
     * with {@code null} request options.</p>
     *
     * @param itemId the id of the item to delete (must not be null or empty)
     * @param partitionKey the partition key of the item to delete (must not be null)
     * @return a CosmosItemResponse with metadata about the delete operation
     * @throws IllegalArgumentException if {@code itemId} is null or empty, or {@code partitionKey} is null
     * @throws CosmosException if the item is absent or Cosmos rejects the delete request
     * @see #deleteItem(String, PartitionKey, CosmosItemRequestOptions)
     */
    public CosmosItemResponse<Object> deleteItem(final String itemId, final PartitionKey partitionKey) throws IllegalArgumentException, CosmosException {
        return deleteItem(itemId, partitionKey, null);
    }

    /**
     * Deletes an item from the container using explicit id and partition key.
     *
     * <p>This method provides direct deletion using the item's unique identifiers
     * without requiring the full item object. This is more efficient when you
     * only have the id and partition key values.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Simple delete by id and partition key
     * String itemId = "prod123";
     * PartitionKey partitionKey = new PartitionKey("Electronics");
     *
     * CosmosItemResponse<Object> response = executor.deleteItem(
     *     itemId,
     *     partitionKey,
     *     null
     * );
     *
     * System.out.println("Item deleted");
     * System.out.println("Status code: " + response.getStatusCode()); // 204 for successful delete
     * System.out.println("RU consumed: " + response.getRequestCharge());
     *
     * // Delete with additional request options
     * CosmosItemRequestOptions options = new CosmosItemRequestOptions();
     * executor.deleteItem("prod456", new PartitionKey("Books"), options);
     * }</pre>
     *
     * @param itemId the id of the item to delete (must not be null or empty)
     * @param partitionKey the partition key of the item to delete (must not be null)
     * @param options additional options for the delete operation (can be null for default behavior)
     * @return a CosmosItemResponse with metadata about the delete operation
     * @throws IllegalArgumentException if {@code itemId} is null or empty, or {@code partitionKey} is null. Neither is checked by the SDK:
     *         a null id is reported as a 404 CosmosException, an empty id addresses the item collection instead of an item, and a null
     *         partition key is reported as an UnsupportedOperationException raised after the container metadata has been resolved.
     * @throws CosmosException if the item is absent, an access condition fails, or Cosmos rejects the delete request
     */
    public CosmosItemResponse<Object> deleteItem(final String itemId, final PartitionKey partitionKey, final CosmosItemRequestOptions options)
            throws IllegalArgumentException, CosmosException {
        checkItemId(itemId, cs.itemId);
        N.checkArgNotNull(partitionKey, cs.partitionKey);

        return cosmosContainer.deleteItem(itemId, partitionKey, options);
    }

    /**
     * Deletes all items within a specific partition using default request options.
     *
     * <p>This is a convenience overload of {@link #deleteAllItemsByPartitionKey(PartitionKey, CosmosItemRequestOptions)}
     * with {@code null} request options.</p>
     *
     * <p><b>Warning:</b> This operation cannot be undone and will delete all items in the partition.
     * Use with caution in production environments.</p>
     *
     * @param partitionKey the partition key identifying the partition to clear (must not be null)
     * @return a CosmosItemResponse with metadata about the bulk delete operation
     * @throws IllegalArgumentException if {@code partitionKey} is null
     * @throws CosmosException if Cosmos rejects the partition-delete request because of authorization, throttling, or an invalid partition key
     * @see #deleteAllItemsByPartitionKey(PartitionKey, CosmosItemRequestOptions)
     */
    public CosmosItemResponse<Object> deleteAllItemsByPartitionKey(final PartitionKey partitionKey) throws IllegalArgumentException, CosmosException {
        return deleteAllItemsByPartitionKey(partitionKey, null);
    }

    /**
     * Deletes all items within a specific partition.
     *
     * <p>This is a bulk delete operation that removes all documents within the specified
     * partition. This operation is more efficient than deleting items individually
     * and is useful for partition-level cleanup operations. This is a server-side
     * operation that deletes the items in the background after the response is returned.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Delete all products in the "Discontinued" category
     * PartitionKey partitionKey = new PartitionKey("Discontinued");
     *
     * // Perform the bulk delete
     * CosmosItemResponse<Object> response = executor.deleteAllItemsByPartitionKey(
     *     partitionKey,
     *     null
     * );
     *
     * System.out.println("Partition deletion accepted; cleanup continues in the background");
     * System.out.println("Status: " + response.getStatusCode());
     * System.out.println("RU consumed: " + response.getRequestCharge());
     *
     * // With options
     * CosmosItemRequestOptions options = new CosmosItemRequestOptions();
     * executor.deleteAllItemsByPartitionKey(
     *     new PartitionKey("TempData"),
     *     options
     * );
     * }</pre>
     *
     * <p><b>Warning:</b> This operation cannot be undone and will delete all items in the partition.
     * Use with caution in production environments.</p>
     *
     * @param partitionKey the partition key identifying the partition to clear (must not be null)
     * @param options additional options for the delete operation (can be null for default behavior)
     * @return a CosmosItemResponse with metadata about the bulk delete operation
     * @throws IllegalArgumentException if {@code partitionKey} is null. The SDK does not check it: a null partition key surfaces as an
     *         UnsupportedOperationException raised after the container metadata has been resolved.
     * @throws CosmosException if Cosmos rejects the partition-delete request because of authorization, throttling, or an invalid partition key
     */
    public CosmosItemResponse<Object> deleteAllItemsByPartitionKey(final PartitionKey partitionKey, final CosmosItemRequestOptions options)
            throws IllegalArgumentException, CosmosException {
        N.checkArgNotNull(partitionKey, cs.partitionKey);

        return cosmosContainer.deleteAllItemsByPartitionKey(partitionKey, options);
    }

    /**
     * Reads a single item by id and partition key, returning an empty {@link Optional} when the item does not exist.
     *
     * <p>This is the absence-tolerant counterpart to {@link #readItem(String, PartitionKey, Class)}: instead of
     * letting a {@link CosmosException} with HTTP {@code 404 Not Found} and substatus code {@code 0} propagate when
     * the document is missing, this method returns {@link Optional#empty()}. Non-zero 404 substatuses (such as
     * {@code 404/1002} {@code ReadSessionNotAvailable} or {@code 404/1003} {@code OwnerResourceNotFound}) and all
     * other failures (throttling, connectivity, etc.) still propagate as a {@code CosmosException}. Like {@code readItem},
     * this is executed as an efficient point read (typically 1 RU for items up to 1KB).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Optional<Product> product = executor.get("prod123", new PartitionKey("Electronics"), Product.class);
     *
     * product.ifPresentOrElse(
     *     p -> System.out.println("Found: " + p.getName()),
     *     () -> System.out.println("No such product"));    // taken when the id/partition-key has no item (404/0)
     * }</pre>
     *
     * @param <T> the type of the item to read
     * @param itemId the id of the item to read (must not be null or empty)
     * @param partitionKey the partition key of the item (must not be null)
     * @param targetClass the class type for deserializing the response (must not be null)
     * @return an {@code Optional} holding the item if it exists, or {@link Optional#empty()} if no item exists for
     *         the given id and partition key (HTTP 404 with substatus 0)
     * @throws IllegalArgumentException if {@code itemId} is null or empty, or {@code partitionKey} or {@code targetClass} is null
     * @throws CosmosException if the read request fails with an HTTP status other than 404, or with 404 and a non-zero substatus (such as
     *         404/1002 or 404/1003)
     * @throws IllegalStateException if the default Cosmos item serializer cannot convert the returned document to {@code targetClass}
     * @see #readItem(String, PartitionKey, Class)
     * @see #get(String, PartitionKey, CosmosItemRequestOptions, Class)
     * @see #gett(String, PartitionKey, Class)
     */
    public <T> Optional<T> get(final String itemId, final PartitionKey partitionKey, final Class<T> targetClass)
            throws IllegalArgumentException, CosmosException, IllegalStateException {
        return Optional.ofNullable(gett(itemId, partitionKey, targetClass));
    }

    /**
     * Reads a single item with additional options, returning an empty {@link Optional} when the item does not exist.
     *
     * <p>This is the absence-tolerant counterpart to
     * {@link #readItem(String, PartitionKey, CosmosItemRequestOptions, Class)}: a {@link CosmosException} with HTTP
     * {@code 404 Not Found} and substatus code {@code 0} is translated into {@link Optional#empty()} rather than
     * propagated. Non-zero 404 substatuses (such as {@code 404/1002} {@code ReadSessionNotAvailable} or
     * {@code 404/1003} {@code OwnerResourceNotFound}) and all other failures still propagate as a {@code CosmosException}.
     * The {@code options} argument allows specifying consistency level, session token, and other point-read settings.
     * Note that a conditional read returning {@code 304 Not Modified} (for example when {@code If-None-Match} matches
     * the item's ETag) has a {@code null} response body and therefore also returns {@link Optional#empty()}; use
     * {@link #readItem(String, PartitionKey, CosmosItemRequestOptions, Class)} when you need to distinguish a
     * {@code 304} response from an absent item.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * CosmosItemRequestOptions options = new CosmosItemRequestOptions();
     * options.setConsistencyLevel(ConsistencyLevel.STRONG);
     *
     * Optional<Product> product = executor.get("prod456", new PartitionKey("Electronics"), options, Product.class);
     * }</pre>
     *
     * @param <T> the type of the item to read
     * @param itemId the id of the item to read (must not be null or empty)
     * @param partitionKey the partition key of the item (must not be null)
     * @param options additional options for the read operation (can be null for default behavior)
     * @param targetClass the class type for deserializing the response (must not be null)
     * @return an {@code Optional} holding the item if it exists, or {@link Optional#empty()} if no item exists for
     *         the given id and partition key (HTTP 404 with substatus 0)
     *         or if a conditional read returns {@code 304 Not Modified} with an empty body
     * @throws IllegalArgumentException if {@code itemId} is null or empty, or {@code partitionKey} or {@code targetClass} is null
     * @throws CosmosException if the read request fails with an HTTP status other than 404, or with 404 and a non-zero substatus (such as
     *         404/1002 or 404/1003)
     * @throws IllegalStateException if the default Cosmos item serializer cannot convert the returned document to {@code targetClass}
     * @see #readItem(String, PartitionKey, CosmosItemRequestOptions, Class)
     * @see #get(String, PartitionKey, Class)
     * @see #gett(String, PartitionKey, CosmosItemRequestOptions, Class)
     */
    public <T> Optional<T> get(final String itemId, final PartitionKey partitionKey, final CosmosItemRequestOptions options, final Class<T> targetClass)
            throws IllegalArgumentException, CosmosException, IllegalStateException {
        return Optional.ofNullable(gett(itemId, partitionKey, options, targetClass));
    }

    /**
     * Reads a single item by id and partition key, returning {@code null} when the item does not exist.
     *
     * <p>This is the null-returning sibling of {@link #get(String, PartitionKey, Class)} (the abacus
     * {@code get}/{@code gett} pairing used across the library's executors): a {@link CosmosException}
     * with HTTP {@code 404 Not Found} and substatus code {@code 0} is translated into a {@code null} return
     * rather than propagated. Non-zero 404 substatuses (such as {@code 404/1002} {@code ReadSessionNotAvailable}
     * or {@code 404/1003} {@code OwnerResourceNotFound}) and all other failures (throttling, connectivity, etc.)
     * still propagate as a {@code CosmosException}. Like {@code readItem}, this is executed as an efficient point
     * read (typically 1 RU for items up to 1KB).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Product product = executor.gett("prod123", new PartitionKey("Electronics"), Product.class);
     *
     * if (product == null) {
     *     System.out.println("No such product");   // taken when the id/partition-key has no item (404/0)
     * }
     * }</pre>
     *
     * @param <T> the type of the item to read
     * @param itemId the id of the item to read (must not be null or empty)
     * @param partitionKey the partition key of the item (must not be null)
     * @param targetClass the class type for deserializing the response (must not be null)
     * @return the item if it exists, or {@code null} if no item exists for
     *         the given id and partition key (HTTP 404 with substatus 0)
     * @throws IllegalArgumentException if {@code itemId} is null or empty, or {@code partitionKey} or {@code targetClass} is null
     * @throws CosmosException if the read request fails with an HTTP status other than 404, or with 404 and a non-zero substatus (such as
     *         404/1002 or 404/1003)
     * @throws IllegalStateException if the default Cosmos item serializer cannot convert the returned document to {@code targetClass}
     * @see #get(String, PartitionKey, Class)
     * @see #gett(String, PartitionKey, CosmosItemRequestOptions, Class)
     */
    public <T> T gett(final String itemId, final PartitionKey partitionKey, final Class<T> targetClass)
            throws IllegalArgumentException, CosmosException, IllegalStateException {
        try {
            return readItem(itemId, partitionKey, targetClass).getItem();
        } catch (final CosmosException e) {
            if (isItemAbsent(e)) {
                return null;
            }

            throw e;
        }
    }

    /**
     * Reads a single item with additional options, returning {@code null} when the item does not exist.
     *
     * <p>This is the null-returning sibling of
     * {@link #get(String, PartitionKey, CosmosItemRequestOptions, Class)} (the abacus {@code get}/{@code gett}
     * pairing): a {@link CosmosException} with HTTP {@code 404 Not Found} and substatus code {@code 0} is
     * translated into a {@code null} return rather than propagated. Non-zero 404 substatuses (such as
     * {@code 404/1002} {@code ReadSessionNotAvailable} or {@code 404/1003} {@code OwnerResourceNotFound}) and all
     * other failures still propagate as a {@code CosmosException}. The {@code options} argument allows specifying
     * consistency level, session token, and other point-read settings. Note that a conditional read returning
     * {@code 304 Not Modified} (for example when {@code If-None-Match} matches the item's ETag) has a {@code null}
     * response body and therefore also returns {@code null}; use
     * {@link #readItem(String, PartitionKey, CosmosItemRequestOptions, Class)} when you need to distinguish a
     * {@code 304} response from an absent item.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * CosmosItemRequestOptions options = new CosmosItemRequestOptions();
     * options.setConsistencyLevel(ConsistencyLevel.STRONG);
     *
     * Product product = executor.gett("prod456", new PartitionKey("Electronics"), options, Product.class);
     * }</pre>
     *
     * @param <T> the type of the item to read
     * @param itemId the id of the item to read (must not be null or empty)
     * @param partitionKey the partition key of the item (must not be null)
     * @param options additional options for the read operation (can be null for default behavior)
     * @param targetClass the class type for deserializing the response (must not be null)
     * @return the item if it exists, or {@code null} if no item exists for
     *         the given id and partition key (HTTP 404 with substatus 0)
     *         or if a conditional read returns {@code 304 Not Modified} with an empty body
     * @throws IllegalArgumentException if {@code itemId} is null or empty, or {@code partitionKey} or {@code targetClass} is null
     * @throws CosmosException if the read request fails with an HTTP status other than 404, or with 404 and a non-zero substatus (such as
     *         404/1002 or 404/1003)
     * @throws IllegalStateException if the default Cosmos item serializer cannot convert the returned document to {@code targetClass}
     * @see #get(String, PartitionKey, CosmosItemRequestOptions, Class)
     * @see #gett(String, PartitionKey, Class)
     */
    public <T> T gett(final String itemId, final PartitionKey partitionKey, final CosmosItemRequestOptions options, final Class<T> targetClass)
            throws IllegalArgumentException, CosmosException, IllegalStateException {
        try {
            return readItem(itemId, partitionKey, options, targetClass).getItem();
        } catch (final CosmosException e) {
            if (isItemAbsent(e)) {
                return null;
            }

            throw e;
        }
    }

    /**
     * Whether {@code e} reports that the item of a point read does not exist: a 404 with substatus 0 (or none), the rule by which the SDK
     * itself omits absent items from a {@code readMany} result. Any other 404 says nothing about the item: 1002 (ReadSessionNotAvailable)
     * is a replica that has not caught up with the session token, and 1003 (OwnerResourceNotFound) a missing container or database, which
     * the SDK also reports when it cannot resolve the container before sending the read.
     */
    private static boolean isItemAbsent(final CosmosException e) {
        return e.getStatusCode() == HttpURLConnection.HTTP_NOT_FOUND && e.getSubStatusCode() == 0;
    }

    /**
     * Reads a single item from the container by id and partition key.
     *
     * <p>This is the most efficient way to retrieve a document when you know both
     * the id and partition key. The operation is executed as a point read with
     * minimal latency and RU consumption (typically 1 RU for items up to 1KB).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Read a product by id and partition key
     * String itemId = "prod123";
     * PartitionKey partitionKey = new PartitionKey("Electronics");
     *
     * CosmosItemResponse<Product> response = executor.readItem(
     *     itemId,
     *     partitionKey,
     *     Product.class
     * );
     *
     * // Access the item
     * Product product = response.getItem();
     * System.out.println("Product: " + product.getName());
     * System.out.println("Price: $" + product.getPrice());
     *
     * // Access metadata
     * System.out.println("RU consumed: " + response.getRequestCharge());
     * System.out.println("ETag: " + response.getETag());
     * System.out.println("Activity ID: " + response.getActivityId());
     * }</pre>
     *
     * @param <T> the type of the item to read
     * @param itemId the id of the item to read (must not be null or empty)
     * @param partitionKey the partition key of the item (must not be null)
     * @param targetClass the class type for deserializing the response (must not be null)
     * @return a CosmosItemResponse containing the item and metadata
     * @throws IllegalArgumentException if {@code itemId} is null or empty, or {@code partitionKey} or {@code targetClass} is null. None of
     *         the three is checked by the SDK: a null id is reported as a 404 CosmosException, an empty id reads the feed of the partition
     *         as if it were one item, a null partition key is reported as an UnsupportedOperationException, and a null target class only
     *         fails later, when {@code getItem()} is called.
     * @throws CosmosException if the item is absent or Cosmos rejects the read request because of authorization, throttling, or an invalid
     *         partition key
     */
    public <T> CosmosItemResponse<T> readItem(final String itemId, final PartitionKey partitionKey, final Class<T> targetClass)
            throws IllegalArgumentException, CosmosException {
        checkItemId(itemId, cs.itemId);
        N.checkArgNotNull(partitionKey, cs.partitionKey);
        N.checkArgNotNull(targetClass, cs.targetClass);

        return cosmosContainer.readItem(itemId, partitionKey, targetClass);
    }

    /**
     * Reads a single item with additional options.
     *
     * <p>Extended point read operation that allows specification of consistency level,
     * session token, or other request options. Useful when you need specific
     * consistency guarantees or want to optimize for specific scenarios.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * String itemId = "prod456";
     * PartitionKey partitionKey = new PartitionKey("Electronics");
     *
     * // Configure read options
     * CosmosItemRequestOptions options = new CosmosItemRequestOptions();
     *
     * // Set strong consistency for critical reads
     * options.setConsistencyLevel(ConsistencyLevel.STRONG);
     *
     * // Read the item
     * CosmosItemResponse<Product> response = executor.readItem(
     *     itemId,
     *     partitionKey,
     *     options,
     *     Product.class
     * );
     *
     * Product product = response.getItem();
     * System.out.println("Read with strong consistency: " + product.getName());
     * System.out.println("Session token: " + response.getSessionToken());
     * }</pre>
     *
     * @param <T> the type of the item to read
     * @param itemId the id of the item to read (must not be null or empty)
     * @param partitionKey the partition key of the item (must not be null)
     * @param options additional options for the read operation (can be null for default behavior)
     * @param targetClass the class type for deserializing the response (must not be null)
     * @return a CosmosItemResponse containing the item and metadata
     * @throws IllegalArgumentException if {@code itemId} is null or empty, or {@code partitionKey} or {@code targetClass} is null. None of
     *         the three is checked by the SDK: a null id is reported as a 404 CosmosException, an empty id reads the feed of the partition
     *         as if it were one item, a null partition key is reported as an UnsupportedOperationException, and a null target class only
     *         fails later, when {@code getItem()} is called.
     * @throws CosmosException if the item is absent or Cosmos rejects the read request because of authorization, throttling, or an invalid
     *         partition key
     */
    public <T> CosmosItemResponse<T> readItem(final String itemId, final PartitionKey partitionKey, final CosmosItemRequestOptions options,
            final Class<T> targetClass) throws IllegalArgumentException, CosmosException {
        checkItemId(itemId, cs.itemId);
        N.checkArgNotNull(partitionKey, cs.partitionKey);
        N.checkArgNotNull(targetClass, cs.targetClass);

        return cosmosContainer.readItem(itemId, partitionKey, options, targetClass);
    }

    /**
     * Reads multiple items in a single request using their identities.
     *
     * <p>Batch read operation that efficiently retrieves multiple documents by their
     * id and partition key combinations. This is more efficient than multiple individual
     * read operations and returns all results in a single response. The operation can
     * span multiple partitions.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Create list of item identities to read
     * List<CosmosItemIdentity> identities = Arrays.asList(
     *     new CosmosItemIdentity(new PartitionKey("Electronics"), "prod123"),
     *     new CosmosItemIdentity(new PartitionKey("Electronics"), "prod456"),
     *     new CosmosItemIdentity(new PartitionKey("Books"), "book789")
     * );
     *
     * // Read multiple items at once
     * FeedResponse<Product> response = executor.readMany(identities, Product.class);
     *
     * // Process results
     * List<Product> products = response.getResults();
     * System.out.println("Retrieved " + products.size() + " items");
     *
     * for (Product product : products) {
     *     System.out.println("Product: " + product.getName());
     * }
     *
     * // Check total RU consumed
     * System.out.println("Total RU: " + response.getRequestCharge());
     *
     * // Note: Items not found will not be included in results
     * // Check count to see if all items were found
     * if (products.size() < identities.size()) {
     *     System.out.println("Some items were not found");
     * }
     * }</pre>
     *
     * @param <T> the type of the items to read
     * @param itemIdentityList list of item identities (id and partition key pairs, must not be null or contain null elements)
     * @param targetClass the class type for deserializing the response items (must not be null)
     * @return a FeedResponse containing all found items (items not found will be omitted)
     * @throws IllegalArgumentException if {@code itemIdentityList} is null or contains a null element, or {@code targetClass} is null. The SDK
     *         dereferences the list and its elements only after the container metadata has been resolved, so an unchecked null would fail after a
     *         round trip rather than at the call site.
     * @throws CosmosException if Cosmos rejects the batch-read request because of invalid item identities, authorization, or throttling
     *
     * @see CosmosItemIdentity for item identity specification
     */
    public <T> FeedResponse<T> readMany(final List<CosmosItemIdentity> itemIdentityList, final Class<T> targetClass)
            throws IllegalArgumentException, CosmosException {
        checkReadManyArguments(itemIdentityList, targetClass);

        return cosmosContainer.readMany(itemIdentityList, targetClass);
    }

    /**
     * Reads multiple items with session token for consistency.
     *
     * <p>Batch read operation with session-level consistency. The session token
     * ensures that the read operation reflects all writes that were acknowledged
     * within the same session, providing session consistency guarantees. This is
     * useful for read-your-writes scenarios across multiple items.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // First, perform a write and capture its session token
     * Product newProduct = new Product("prod789", "Keyboard", "Electronics", 79.99);
     * CosmosItemResponse<Product> writeResponse = executor.createItem(newProduct);
     * String sessionToken = writeResponse.getSessionToken();
     *
     * // Now read multiple items using the session token
     * List<CosmosItemIdentity> identities = Arrays.asList(
     *     new CosmosItemIdentity(new PartitionKey("Electronics"), "prod789"),
     *     new CosmosItemIdentity(new PartitionKey("Electronics"), "prod123"),
     *     new CosmosItemIdentity(new PartitionKey("Electronics"), "prod456")
     * );
     *
     * // Read with session consistency
     * FeedResponse<Product> response = executor.readMany(
     *     identities,
     *     sessionToken,
     *     Product.class
     * );
     *
     * // The token preserves read-your-writes consistency for the applicable partition
     * List<Product> products = response.getResults();
     * System.out.println("Read " + products.size() + " items with session consistency");
     * }</pre>
     *
     * @param <T> the type of the items to read
     * @param itemIdentityList list of item identities (id and partition key pairs, must not be null or contain null elements)
     * @param sessionToken the session token for consistency (can be null for default consistency)
     * @param targetClass the class type for deserializing the response items (must not be null)
     * @return a FeedResponse containing all found items
     * @throws IllegalArgumentException if {@code itemIdentityList} is null or contains a null element, or {@code targetClass} is null. The SDK
     *         dereferences the list and its elements only after the container metadata has been resolved, so an unchecked null would fail after a
     *         round trip rather than at the call site.
     * @throws CosmosException if Cosmos rejects the batch-read request because of invalid item identities, authorization, or throttling
     */
    public <T> FeedResponse<T> readMany(final List<CosmosItemIdentity> itemIdentityList, final String sessionToken, final Class<T> targetClass)
            throws IllegalArgumentException, CosmosException {
        checkReadManyArguments(itemIdentityList, targetClass);

        return cosmosContainer.readMany(itemIdentityList, sessionToken, targetClass);
    }

    private static void checkReadManyArguments(final List<CosmosItemIdentity> itemIdentityList, final Class<?> targetClass) {
        N.checkArgNotNull(itemIdentityList, cs.itemIdentityList);
        N.checkArgNotNull(targetClass, cs.targetClass);

        for (final CosmosItemIdentity identity : itemIdentityList) {
            if (identity == null) {
                throw new IllegalArgumentException("itemIdentityList cannot contain null elements");
            }
        }
    }

    /**
     * Reads all items within a specific partition.
     *
     * <p>Retrieves all documents within the specified partition. This operation
     * scans the entire partition and returns all items. Use with caution on
     * large partitions as it can be resource-intensive. The results are paginated
     * automatically by the CosmosPagedIterable.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Read all products in Electronics category
     * PartitionKey partitionKey = new PartitionKey("Electronics");
     * CosmosPagedIterable<Product> pagedResults = executor.readAllItems(
     *     partitionKey,
     *     Product.class
     * );
     *
     * // Iterate through all items (handles pagination automatically)
     * for (Product product : pagedResults) {
     *     System.out.println("Product: " + product.getName());
     * }
     *
     * // Or iterate by pages for more control
     * pagedResults.iterableByPage().forEach(page -> {
     *     System.out.println("Page RU charge: " + page.getRequestCharge());
     *     page.getResults().forEach(product -> {
     *         System.out.println("  - " + product.getName());
     *     });
     * });
     * }</pre>
     *
     * @param <T> the type of the items to read
     * @param partitionKey the partition key identifying the partition to scan (must not be null)
     * @param targetClass the class type for deserializing the response items (must not be null)
     * @return a CosmosPagedIterable for iterating through all items;
     *         Cosmos service failures are raised as {@link CosmosException} when the returned results are consumed.
     * @throws IllegalArgumentException if {@code partitionKey} or {@code targetClass} is null. Neither is checked eagerly by the SDK, so an
     *         unchecked null would only fail once the result is consumed.
     *
     * @see #streamAllItems(PartitionKey, Class) for stream-based processing
     */
    public <T> CosmosPagedIterable<T> readAllItems(final PartitionKey partitionKey, final Class<T> targetClass) throws IllegalArgumentException {
        N.checkArgNotNull(partitionKey, cs.partitionKey);
        N.checkArgNotNull(targetClass, cs.targetClass);

        return cosmosContainer.readAllItems(partitionKey, targetClass);
    }

    /**
     * Reads all items within a partition with query options.
     *
     * <p>Extended partition scan with additional query options such as parallelism,
     * buffering, consistency level, or a session token. Provides more control over the
     * scanning behavior and resource usage.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * PartitionKey partitionKey = new PartitionKey("Electronics");
     *
     * // Configure query options
     * CosmosQueryRequestOptions options = new CosmosQueryRequestOptions();
     * options.setMaxDegreeOfParallelism(4);   // Parallel query execution
     * options.setMaxBufferedItemCount(100);   // Buffer size
     *
     * CosmosPagedIterable<Product> pagedResults = executor.readAllItems(
     *     partitionKey,
     *     options,
     *     Product.class
     * );
     *
     * // Process with pagination control
     * int pageCount = 0;
     * for (FeedResponse<Product> page : pagedResults.iterableByPage()) {
     *     pageCount++;
     *     System.out.println("Page " + pageCount + ": " +
     *         page.getResults().size() + " items, " +
     *         page.getRequestCharge() + " RUs");
     * }
     * }</pre>
     *
     * @param <T> the type of the items to read
     * @param partitionKey the partition key identifying the partition to scan (must not be null)
     * @param options query options controlling the scan behavior (can be null for default behavior). The SDK stores
     *                {@code partitionKey} into a non-null {@code options} object, so reusing that object for a later query scopes the
     *                query to this partition.
     * @param targetClass the class type for deserializing the response items (must not be null)
     * @return a CosmosPagedIterable for iterating through all items;
     *         Cosmos service failures are raised as {@link CosmosException} when the returned results are consumed.
     * @throws IllegalArgumentException if {@code partitionKey} or {@code targetClass} is null (neither is checked eagerly by the SDK, so an
     *         unchecked null would only fail once the result is consumed).
     */
    public <T> CosmosPagedIterable<T> readAllItems(final PartitionKey partitionKey, final CosmosQueryRequestOptions options, final Class<T> targetClass)
            throws IllegalArgumentException {
        N.checkArgNotNull(partitionKey, cs.partitionKey);
        N.checkArgNotNull(targetClass, cs.targetClass);

        return cosmosContainer.readAllItems(partitionKey, options, targetClass);
    }

    /**
     * Streams all items within a partition for functional-style processing.
     *
     * <p>Returns an Abacus {@link Stream} backed by the underlying {@link CosmosPagedIterable}
     * and supports the usual pipeline operations (filter, map, collect, etc.). Iteration is on
     * the calling thread; the Cosmos SDK handles continuation tokens internally.</p>
     *
     * <p>No page is requested until the stream is consumed. The SDK then reads ahead of the consumer on its own, up to about
     * 100 pages (more than 256 when an availability strategy of the end-to-end latency policy applies to two or more regions),
     * until the stream is closed; a terminal operation closes it, so {@code first()} or an early
     * {@code limit}/{@code takeWhile} stops the reads once the terminal operation completes (see "Streaming and Read-Ahead"
     * in the class documentation).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * PartitionKey partitionKey = new PartitionKey("Electronics");
     *
     * // Stream and process items functionally
     * List<String> expensiveProducts = executor.streamAllItems(partitionKey, Product.class)
     *     .filter(p -> p.getPrice() > 500)
     *     .map(Product::getName)
     *     .sorted()
     *     .collect(Collectors.toList());
     *
     * System.out.println("Expensive products: " + expensiveProducts);
     *
     * // Calculate statistics
     * DoubleSummaryStatistics stats = executor.streamAllItems(partitionKey, Product.class)
     *     .mapToDouble(Product::getPrice)
     *     .summaryStatistics();
     *
     * System.out.println("Average price: $" + stats.getAverage());
     * System.out.println("Max price: $" + stats.getMax());
     * System.out.println("Total products: " + stats.getCount());
     * }</pre>
     *
     * @param <T> the type of the items to stream
     * @param partitionKey the partition key identifying the partition to scan (must not be null)
     * @param targetClass the class type for deserializing the items (must not be null)
     * @return a {@link Stream} of items for functional processing;
     *         Cosmos service failures are raised as {@link CosmosException} when the returned results are consumed.
     * @throws IllegalArgumentException if {@code partitionKey} or {@code targetClass} is null. Neither is checked eagerly by the SDK, so an
     *         unchecked null would only fail once the result is consumed.
     *
     * @see #readAllItems(PartitionKey, Class) for paginated results
     */
    public <T> Stream<T> streamAllItems(final PartitionKey partitionKey, final Class<T> targetClass) throws IllegalArgumentException {
        return streamByPage(readAllItems(partitionKey, targetClass));
    }

    /**
     * Streams all items within a partition with query options.
     *
     * <p>Stream-based partition scan with additional control over query behavior.
     * Combines the efficiency of streaming with options such as buffering,
     * parallelism, and consistency level.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * PartitionKey partitionKey = new PartitionKey("Electronics");
     *
     * // Configure options for optimized streaming
     * CosmosQueryRequestOptions options = new CosmosQueryRequestOptions();
     * options.setMaxBufferedItemCount(500);   // Buffer size
     *
     * // Stream with options and process
     * long count = executor.streamAllItems(partitionKey, options, Product.class)
     *     .filter(p -> p.getPrice() < 100)
     *     .peek(p -> System.out.println("Processing: " + p.getName()))
     *     .count();
     *
     * System.out.println("Total affordable products: " + count);
     * }</pre>
     *
     * @param <T> the type of the items to stream
     * @param partitionKey the partition key identifying the partition to scan (must not be null)
     * @param options query options controlling the scan behavior (can be null for default behavior). The SDK stores
     *                {@code partitionKey} into a non-null {@code options} object, so reusing that object for a later query scopes the
     *                query to this partition.
     * @param targetClass the class type for deserializing the items (must not be null)
     * @return a {@link Stream} of items for functional processing;
     *         Cosmos service failures are raised as {@link CosmosException} when the returned results are consumed.
     * @throws IllegalArgumentException if {@code partitionKey} or {@code targetClass} is null (neither is checked eagerly by the SDK, so an
     *         unchecked null would only fail once the result is consumed).
     */
    public <T> Stream<T> streamAllItems(final PartitionKey partitionKey, final CosmosQueryRequestOptions options, final Class<T> targetClass)
            throws IllegalArgumentException {
        return streamByPage(readAllItems(partitionKey, options, targetClass));
    }

    /**
     * Executes a SQL query against the container.
     *
     * <p>Runs a SQL query using Cosmos DB's SQL API syntax. The query can include
     * SELECT, WHERE, ORDER BY, and other SQL constructs supported by Cosmos DB.
     * Results are returned as a paginated iterable.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Simple query
     * String query = "SELECT * FROM c WHERE c.category = 'Electronics' AND c.price > 100";
     * CosmosPagedIterable<Product> results = executor.queryItems(query, Product.class);
     *
     * for (Product product : results) {
     *     System.out.println(product.getName() + ": $" + product.getPrice());
     * }
     *
     * // Query with ORDER BY and projection
     * String query2 = "SELECT c.id, c.name, c.price FROM c " +
     *                 "WHERE c.inStock = true " +
     *                 "ORDER BY c.price DESC";
     *
     * CosmosPagedIterable<Product> topProducts = executor.queryItems(query2, Product.class);
     *
     * // Track RU consumption by page
     * for (FeedResponse<Product> page : topProducts.iterableByPage()) {
     *     System.out.println("Retrieved " + page.getResults().size() +
     *         " items, RU: " + page.getRequestCharge());
     * }
     * }</pre>
     *
     * @param <T> the type of the items in the query result
     * @param query the nonblank SQL query string
     * @param targetClass the class type for deserializing the query results (must not be null)
     * @return a CosmosPagedIterable for iterating through query results;
     *         Cosmos service failures are raised as {@link CosmosException} when the returned results are consumed.
     * @throws IllegalArgumentException if {@code query} is null or blank, or {@code targetClass} is null
     */
    public <T> CosmosPagedIterable<T> queryItems(final String query, final Class<T> targetClass) throws IllegalArgumentException {
        return queryItems(query, null, targetClass);
    }

    /**
     * Executes a SQL query with additional query options.
     *
     * <p>Extended query execution with options for controlling query behavior such as
     * partition-key scope, parallelism, buffering, and consistency level. Omitting a
     * partition key allows the SDK to query across partitions.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * String query = "SELECT * FROM c WHERE c.price BETWEEN 100 AND 500";
     *
     * // Configure query options
     * CosmosQueryRequestOptions options = new CosmosQueryRequestOptions();
     *
     * // Single partition query for better performance
     * options.setPartitionKey(new PartitionKey("Electronics"));
     *
     * // Control parallelism and buffering
     * options.setMaxDegreeOfParallelism(4);
     * options.setMaxBufferedItemCount(1000);
     *
     * // Execute query
     * CosmosPagedIterable<Product> results = executor.queryItems(
     *     query,
     *     options,
     *     Product.class
     * );
     *
     * // Cross-partition query example
     * CosmosQueryRequestOptions crossPartitionOptions = new CosmosQueryRequestOptions();
     * // Enable cross-partition by not setting partition key
     * crossPartitionOptions.setMaxDegreeOfParallelism(-1); // Auto parallelism
     *
     * String globalQuery = "SELECT * FROM c WHERE c.featured = true";
     * CosmosPagedIterable<Product> featuredProducts = executor.queryItems(
     *     globalQuery,
     *     crossPartitionOptions,
     *     Product.class
     * );
     * }</pre>
     *
     * @param <T> the type of the items in the query result
     * @param query the nonblank SQL query string
     * @param options query options controlling execution behavior (can be null for default behavior)
     * @param targetClass the class type for deserializing the query results (must not be null)
     * @return a CosmosPagedIterable for iterating through query results;
     *         Cosmos service failures are raised as {@link CosmosException} when the returned results are consumed.
     * @throws IllegalArgumentException if {@code query} is null or blank, {@code targetClass} is null,
     *         or {@code options} sets both a partition key and a feed range
     */
    public <T> CosmosPagedIterable<T> queryItems(final String query, final CosmosQueryRequestOptions options, final Class<T> targetClass)
            throws IllegalArgumentException {
        N.checkArgNotNull(query, cs.query);
        N.checkArgNotNull(targetClass, cs.targetClass);
        checkQueryText(query);

        return cosmosContainer.queryItems(query, options, targetClass);
    }

    /**
     * Executes a parameterized SQL query specification.
     *
     * <p>Runs a parameterized query using SqlQuerySpec which supports parameter binding
     * for safe and efficient query execution. This prevents SQL injection and allows
     * for query plan reuse. Parameters are bound using named parameter markers
     * (e.g. {@code @category}) in the SQL text.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Create parameterized query
     * SqlQuerySpec querySpec = new SqlQuerySpec(
     *     "SELECT * FROM c WHERE c.category = @category AND c.price BETWEEN @minPrice AND @maxPrice"
     * ).setParameters(
     *     Arrays.asList(
     *         new SqlParameter("@category", "Electronics"),
     *         new SqlParameter("@minPrice", 100.0),
     *         new SqlParameter("@maxPrice", 1000.0)
     *     )
     * );
     *
     * CosmosPagedIterable<Product> results = executor.queryItems(querySpec, Product.class);
     *
     * for (Product product : results) {
     *     System.out.println("Found: " + product.getName());
     * }
     * }</pre>
     *
     * @param <T> the type of the items in the query result
     * @param querySpec the SQL query specification with nonblank query text
     * @param targetClass the class type for deserializing the query results (must not be null)
     * @return a CosmosPagedIterable for iterating through query results;
     *         Cosmos service failures are raised as {@link CosmosException} when the returned results are consumed.
     * @throws IllegalArgumentException if {@code querySpec} or {@code targetClass} is null, or the query text is null or blank
     *
     * @see SqlQuerySpec for parameterized query construction
     * @see com.azure.cosmos.models.SqlParameter for parameter specification
     */
    public <T> CosmosPagedIterable<T> queryItems(final SqlQuerySpec querySpec, final Class<T> targetClass) throws IllegalArgumentException {
        return queryItems(querySpec, null, targetClass);
    }

    /**
     * Executes a parameterized SQL query with additional options.
     *
     * <p>Extended parameterized query execution combining the safety of parameter binding
     * with advanced query options such as partition-key scoping, parallelism, buffering,
     * or consistency level.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * SqlQuerySpec spec = new SqlQuerySpec(
     *     "SELECT * FROM c WHERE c.category = @cat AND c.price > @min"
     * ).setParameters(Arrays.asList(
     *     new SqlParameter("@cat", "Electronics"),
     *     new SqlParameter("@min", 100.0)));
     *
     * // Typical: scope the query to a single partition for efficiency
     * CosmosQueryRequestOptions options = new CosmosQueryRequestOptions();
     * options.setPartitionKey(new PartitionKey("Electronics"));
     * CosmosPagedIterable<Product> results = executor.queryItems(spec, options, Product.class);
     * for (Product p : results) {
     *     System.out.println(p.getName());
     * }
     *
     * // Typical: null options uses cross-partition defaults
     * CosmosPagedIterable<Product> all = executor.queryItems(spec, (CosmosQueryRequestOptions) null, Product.class);
     *
     * // Edge: a malformed query is only validated when the iterable is enumerated
     * SqlQuerySpec bad = new SqlQuerySpec("SELECT * FROM"); // no error here
     * for (Product p : executor.queryItems(bad, options, Product.class)) { } // throws CosmosException on iteration
     * }</pre>
     *
     * @param <T> the type of the items in the query result
     * @param querySpec the SQL query specification with nonblank query text
     * @param options query options controlling execution behavior (can be null for defaults)
     * @param targetClass the class type for deserializing the query results (must not be null)
     * @return a CosmosPagedIterable for iterating through query results;
     *         Cosmos service failures are raised as {@link CosmosException} when the returned results are consumed.
     * @throws IllegalArgumentException if {@code querySpec} or {@code targetClass} is null, or the query text is null or blank,
     *         or if {@code options} sets both a partition key and a feed range
     * @see SqlQuerySpec
     * @see CosmosQueryRequestOptions
     */
    public <T> CosmosPagedIterable<T> queryItems(final SqlQuerySpec querySpec, final CosmosQueryRequestOptions options, final Class<T> targetClass)
            throws IllegalArgumentException {
        N.checkArgNotNull(querySpec, cs.querySpec);
        N.checkArgNotNull(targetClass, cs.targetClass);
        checkQueryText(querySpec.getQueryText());

        return cosmosContainer.queryItems(querySpec, options, targetClass);
    }

    private static void checkQueryText(final String query) {
        if (Strings.isBlank(query)) {
            throw new IllegalArgumentException("Query text must not be null or blank");
        }
    }

    /**
     * Streams query results for functional processing.
     *
     * <p>Executes a SQL query and returns results as a Stream for functional-style
     * processing, enabling pipeline operations like filtering, mapping, and reduction.
     * No page is fetched until the stream is consumed; the SDK then reads ahead of the consumer on its own, more than 256 pages
     * for a consumer slower than the service, until the stream is closed (see "Streaming and Read-Ahead" in the class
     * documentation).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Stream query results and process functionally
     * String query = "SELECT * FROM c WHERE c.category = 'Electronics'";
     *
     * List<String> productNames = executor.streamItems(query, Product.class)
     *     .filter(p -> p.getPrice() > 100)
     *     .map(Product::getName)
     *     .sorted()
     *     .collect(Collectors.toList());
     *
     * System.out.println("Products over $100: " + productNames);
     *
     * // Calculate aggregates
     * String allQuery = "SELECT * FROM c";
     * double averagePrice = executor.streamItems(allQuery, Product.class)
     *     .mapToDouble(Product::getPrice)
     *     .average()
     *     .orElse(0.0);
     *
     * System.out.println("Average price: $" + averagePrice);
     *
     * // Count with condition
     * long expensiveCount = executor.streamItems(query, Product.class)
     *     .filter(p -> p.getPrice() > 500)
     *     .count();
     * }</pre>
     *
     * @param <T> the type of the items in the query result
     * @param query the nonblank SQL query string
     * @param targetClass the class type for deserializing the query results (must not be null)
     * @return a Stream of query results for functional processing;
     *         Cosmos service failures are raised as {@link CosmosException} when the returned results are consumed.
     * @throws IllegalArgumentException if {@code query} is null or blank, or {@code targetClass} is null
     *
     * @see #queryItems(String, Class) for paginated results
     */
    public <T> Stream<T> streamItems(final String query, final Class<T> targetClass) throws IllegalArgumentException {
        return streamItems(query, null, targetClass);
    }

    /**
     * Streams query results with query options.
     *
     * <p>Stream-based query execution with additional options for controlling
     * query behavior. Combines the efficiency of streaming with options like
     * partition key scope and consistency level.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * String query = "SELECT * FROM c WHERE c.inStock = true";
     *
     * // Configure options for single partition query
     * CosmosQueryRequestOptions options = new CosmosQueryRequestOptions();
     * options.setPartitionKey(new PartitionKey("Electronics"));
     *
     * // Stream with options
     * Map<String, Long> categoryCount = executor.streamItems(query, options, Product.class)
     *     .collect(Collectors.groupingBy(
     *         Product::getSubCategory,
     *         Collectors.counting()
     *     ));
     *
     * categoryCount.forEach((category, count) ->
     *     System.out.println(category + ": " + count + " items")
     * );
     * }</pre>
     *
     * @param <T> the type of the items in the query result
     * @param query the nonblank SQL query string
     * @param options query options controlling execution behavior (can be null for default behavior)
     * @param targetClass the class type for deserializing the query results (must not be null)
     * @return a Stream of query results for functional processing;
     *         Cosmos service failures are raised as {@link CosmosException} when the returned results are consumed.
     * @throws IllegalArgumentException if {@code query} is null or blank, {@code targetClass} is null,
     *         or {@code options} sets both a partition key and a feed range
     */
    public <T> Stream<T> streamItems(final String query, final CosmosQueryRequestOptions options, final Class<T> targetClass) throws IllegalArgumentException {
        return streamByPage(queryItems(query, options, targetClass));
    }

    /**
     * Streams parameterized query results.
     *
     * <p>Executes a parameterized query and returns results as a Stream.
     * Combines the safety of parameter binding with the efficiency of
     * stream-based result processing.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Create parameterized query
     * SqlQuerySpec querySpec = new SqlQuerySpec(
     *     "SELECT * FROM c WHERE c.category = @cat AND c.price BETWEEN @min AND @max"
     * ).setParameters(
     *     Arrays.asList(
     *         new SqlParameter("@cat", "Electronics"),
     *         new SqlParameter("@min", 50.0),
     *         new SqlParameter("@max", 500.0)
     *     )
     * );
     *
     * // Stream and process
     * List<Product> affordableProducts = executor.streamItems(querySpec, Product.class)
     *     .sorted(Comparator.comparing(Product::getPrice))
     *     .limit(10)
     *     .collect(Collectors.toList());
     *
     * System.out.println("Top 10 affordable products:");
     * affordableProducts.forEach(p ->
     *     System.out.println(p.getName() + ": $" + p.getPrice())
     * );
     * }</pre>
     *
     * @param <T> the type of the items in the query result
     * @param querySpec the SQL query specification with nonblank query text
     * @param targetClass the class type for deserializing the query results (must not be null)
     * @return a Stream of query results for functional processing;
     *         Cosmos service failures are raised as {@link CosmosException} when the returned results are consumed.
     * @throws IllegalArgumentException if {@code querySpec} or {@code targetClass} is null, or the query text is null or blank
     */
    public <T> Stream<T> streamItems(final SqlQuerySpec querySpec, final Class<T> targetClass) throws IllegalArgumentException {
        return streamItems(querySpec, null, targetClass);
    }

    /**
     * Streams parameterized query results with options.
     *
     * <p>Advanced stream-based query execution combining parameter binding,
     * query options, and efficient result streaming. Provides the most
     * comprehensive control over parameterized query execution.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Build parameterized query
     * SqlQuerySpec querySpec = new SqlQuerySpec(
     *     "SELECT * FROM c WHERE ARRAY_CONTAINS(c.tags, @tag) AND c.rating >= @minRating"
     * ).setParameters(
     *     Arrays.asList(
     *         new SqlParameter("@tag", "featured"),
     *         new SqlParameter("@minRating", 4.0)
     *     )
     * );
     *
     * // Configure options
     * CosmosQueryRequestOptions options = new CosmosQueryRequestOptions();
     * options.setPartitionKey(new PartitionKey("Electronics"));
     * options.setMaxDegreeOfParallelism(2);
     *
     * // Stream with full control
     * executor.streamItems(querySpec, options, Product.class)
     *     .mapToDouble(Product::getPrice)
     *     .average()
     *     .ifPresent(avg ->
     *     System.out.println("Average price of featured products: $" + avg)
     * );
     * }</pre>
     *
     * @param <T> the type of the items in the query result
     * @param querySpec the SQL query specification with nonblank query text
     * @param options query options controlling execution behavior (can be null for default behavior)
     * @param targetClass the class type for deserializing the query results (must not be null)
     * @return a Stream of query results for functional processing;
     *         Cosmos service failures are raised as {@link CosmosException} when the returned results are consumed.
     * @throws IllegalArgumentException if {@code querySpec} or {@code targetClass} is null, or the query text is null or blank,
     *         or if {@code options} sets both a partition key and a feed range
     */
    public <T> Stream<T> streamItems(final SqlQuerySpec querySpec, final CosmosQueryRequestOptions options, final Class<T> targetClass)
            throws IllegalArgumentException {
        return streamByPage(queryItems(querySpec, options, targetClass));
    }

    /**
     * Streams items matching a condition using the query builder.
     *
     * <p>Builds a Cosmos DB query from the condition. Property names are mapped to stored names by their
     * {@link com.landawn.abacus.annotation.Column @Column} name or the configured naming policy and qualified with the {@code c} alias, and
     * condition values are sent as query parameters. Use only condition operators supported by the Cosmos DB for NoSQL query language.
     * The rules below matter mostly for raw expressions ({@code Filters.expr}) and for names that need special treatment.</p>
     *
     * <p><b>Rewritten tests.</b> SQL forms that Cosmos DB lacks are rewritten or rejected:</p>
     * <ul>
     * <li>{@code x IS NULL} becomes {@code IS_NULL(c.x)} and {@code x IS NOT NULL} becomes {@code NOT IS_NULL(c.x)}. Cosmos DB distinguishes
     *     an explicit JSON {@code null} from an absent property: {@code Filters.isNull("x")} does not match items that lack {@code x},
     *     while {@code Filters.isNotNull("x")} does.</li>
     * <li>{@code x IS TRUE}/{@code IS FALSE} (from {@code Filters.isTrue}, for example) become {@code c.x = true}/{@code c.x = false}, and
     *     {@code x IS NOT TRUE}/{@code IS NOT FALSE} become {@code c.x != true}/{@code c.x != false}. Unlike SQL {@code IS NOT TRUE}, such a
     *     comparison never matches an item that lacks {@code x} or whose {@code x} is {@code null} or not a Boolean. After a unary
     *     {@code NOT}, which Cosmos DB binds tighter than a comparison, it is parenthesized ({@code NOT (c.x = true)}).</li>
     * <li>A bound {@code IS ?} or {@code IS NOT ?} becomes {@code =} or {@code !=}.</li>
     * <li>{@code IS [NOT] NAN}, {@code IS [NOT] INFINITE} and {@code IS [NOT] UNKNOWN} (from {@code Filters.isNaN} or
     *     {@code isInfinite}, for example) are rejected, because a JSON number is never NaN or infinite. Test for a number with
     *     {@code Filters.expr("IS_NUMBER(x)")}.</li>
     * </ul>
     * <p>In a raw expression, the operand of such a test extends left up to the nearest top-level {@code AND}, {@code OR}, {@code BETWEEN}, unary {@code NOT},
     * comparison operator, comma, colon, ternary {@code ?}, enclosing opening parenthesis, bracket or brace, {@code ORDER BY}/{@code GROUP BY}
     * or subquery {@code SELECT [TOP n] [DISTINCT] [VALUE]}. Arithmetic, {@code ??} and shift operators stay inside it
     * ({@code x >> 1 IS NULL} becomes {@code IS_NULL(c.x >> 1)}). A trailing {@code IS NULL} tests a complete
     * {@code [NOT] IN} or {@code [NOT] LIKE} predicate. Unlike in SQL, the test binds tighter than a symbolic comparison:
     * {@code a > b IS NULL} becomes {@code c.a > IS_NULL(c.b)}. Write {@code (a > b) IS NULL} to test the whole comparison.</p>
     *
     * <p><b>Reserved words.</b> A property or path segment named like a Cosmos DB reserved word ({@code value}, {@code order},
     * {@code group}, {@code top}, ...), or whose name is not a plain ASCII identifier, is written with the bracket accessor
     * ({@code c["value"]}), also inside subqueries and after object literals. For example,
     * {@code {"order": id}.order} becomes {@code {"order": c.id}["order"]}. Two kinds of words need care in a raw expression:</p>
     * <ul>
     * <li>{@code true}, {@code false}, {@code null} and {@code undefined} (in lower case, or in any case under
     *     {@link NamingPolicy#SCREAMING_SNAKE_CASE}) are literals unless the entity has a property of that name or a {@code .} or {@code [}
     *     follows ({@code null.x} is {@code c["null"].x}). A value condition does not change that: {@code Filters.eq("null", 1)} renders
     *     {@code null = @p0} if there is no such property; use {@code c["null"]} in a raw expression.</li>
     * <li>{@code not} is the logical {@code NOT} where an operand can follow it, and a field where none does ({@code not = 1} is
     *     {@code c["not"] = 1}). Before an operand it is a field too if the entity has a property of that name and no {@code (} follows
     *     directly, if brackets with exactly one element follow ({@code not[0]}, but also {@code NOT [1] = tags}), or if it stands
     *     between an arithmetic, comparison or {@code ?} operator and a sign ({@code score = not - 1} is
     *     {@code c.score = c["not"] - 1}). Write {@code c["not"]} to name such a field elsewhere, also before {@code IS}, {@code IN},
     *     {@code LIKE} and {@code BETWEEN}. To negate a comparison, always use parentheses: {@code NOT ([1] = tags)}.</li>
     * </ul>
     *
     * <p><b>Column names.</b></p>
     * <ul>
     * <li>A {@code @Column} name that is a path is sent as written: {@code @Column(name = "address.city")} is the nested path
     *     {@code c.address.city}. Brackets can enclose an integer index or a quoted key ({@code metrics[0]["value"]}). Map a stored field
     *     whose name holds a dot with the bracket accessor, {@code @Column(name = "c[\"address.city\"]")}.</li>
     * <li>Any other name, such as {@code first-name}, {@code a b}, {@code o'clock} or {@code a.b-c}, is one field and is written with the
     *     bracket accessor ({@code c["first-name"]}), in conditions, selections and the text of a {@code Filters.subQuery(...)}.</li>
     * <li>Such a name spelled in a raw expression is read as the column: with {@code @Column(name = "x-1")},
     *     {@code Filters.expr("x-1 > 0")} is {@code c["x-1"] > 0}, so write arithmetic with spaces ({@code x - 1 > 0}). It is read as
     *     arithmetic instead if a later part is itself a property ({@code e-mail} with a property {@code mail}), or under
     *     {@link NamingPolicy#SCREAMING_SNAKE_CASE}. The Java property name works in every case.</li>
     * <li>A number in a raw expression, a selected expression or subquery text is always the number, also if a column is named so
     *     ({@code @Column(name = "2023")}). Such a column is reached through its property name. Only a selected name that is nothing but
     *     the column name ({@code "2023"}) is the column too.</li>
     * </ul>
     *
     * <p><b>Member names.</b> Except on a path of nested members (below), a name after a {@code .} is a member name even if it is spelled
     * like a property. Only the naming policy applies to it: {@code meta . firstName} becomes {@code c.meta . first_name} under
     * {@link NamingPolicy#SNAKE_CASE}. A member literally named {@code c} after a spaced {@code .} is taken for the item alias and dropped;
     * write {@code meta["c"].y}. The members named directly after an object literal are written as spelled, like its keys, with or
     * without whitespace around the {@code .}: {@code {"firstName": id} . firstName} keeps {@code firstName} under every naming policy.
     * Nested object literals keep their keys as well. Once a key selects an entity property, subsequent members follow
     * the naming policy, so {@code {"p": profile}.p.firstName} selects {@code first_name} under {@link NamingPolicy#SNAKE_CASE}.
     * Inside a subquery written in a raw expression the literal-key rule holds only without whitespace.</p>
     *
     * <p><b>FROM source.</b> The source is the entity's table name if that is a plain identifier and no reserved word, or a {@code @Table}
     * name that is a subquery in parentheses, {@code (SELECT VALUE ...)}. Any other name, such as {@code Order} or {@code sales.orders}, is
     * dropped: the query reads {@code FROM c}, which Cosmos DB resolves to the queried container just the same.</p>
     *
     * <p><b>Subqueries.</b> Write a subquery as Cosmos SQL text in {@code Filters.subQuery(...)}, for example
     * {@code Filters.exists(Filters.subQuery("SELECT VALUE 1 FROM t IN c.tags WHERE t = ?", List.of("x")))}:</p>
     * <ul>
     * <li>Its names are sent as written, apart from the {@code IS} tests, literals, reserved words and column names described above, and its
     *     {@code ?} placeholders are bound like those of the surrounding condition. Refer to the outer item as {@code c}.</li>
     * <li>Comments in it are removed, as they are in {@code Filters.expr} text. {@code --} always starts a comment outside a string
     *     literal, also in {@code a --1}; write {@code a - -1}.</li>
     * <li>A subquery built from an entity class ({@code Filters.subQuery(Product.class, List.of("id"), cond)}) is rendered as relational
     *     SQL with a quoted alias, which Cosmos DB rejects.</li>
     * <li>In a subquery written inside {@code Filters.expr(...)} or a selected expression, qualify every property of the item with
     *     {@code c}: {@code EXISTS(SELECT VALUE t FROM t IN c.tags WHERE t = c.firstName)}. Only such a name is mapped to its column. Any
     *     other name is a keyword or an alias of the subquery: it is converted by the naming policy but gets no {@code c}, so
     *     {@code FROM t IN tags} does not refer to the item. If the subquery itself reads {@code FROM c}, the names after {@code c.} in it
     *     follow the naming policy alone, without their {@code @Column} names.</li>
     * <li>In such a subquery, names inside an array literal or glued to a {@code :} stay as written, and unquoted object-literal
     *     keys are converted. All its names, also those after {@code c.}, stay as written if a nested array literal or one with a
     *     {@code ]} in a string literal precedes it in the expression ({@code [[1]] = tags AND EXISTS(...)}): write the subquery
     *     first, or in an expression of its own. Under {@link NamingPolicy#SCREAMING_SNAKE_CASE} its own aliases are upper-cased too,
     *     so that {@code c['y']} in it becomes {@code C['y']} and silently matches nothing.</li>
     * </ul>
     *
     * <p><b>Array and object literals.</b> Names inside an array literal, or glued to a {@code :} ({@code flag ? a:firstName}), are mapped
     * like every other name: {@code [firstName IS NULL] = [true]} becomes {@code [IS_NULL(c.first_name)] = [true]} under
     * {@link NamingPolicy#SNAKE_CASE}. An object-literal key is a member name and is sent as written, while its value is mapped:
     * {@code {firstName: firstName}} becomes {@code {firstName: c.first_name}}.</p>
     *
     * <p><b>Limits of raw expressions.</b> The SQL builder reads some text differently from Cosmos DB:</p>
     * <ul>
     * <li>It ends an array literal at the first {@code ]}, also at one inside a string literal, and may then convert words of a later string
     *     literal ({@code ['a]b'] = tags AND name = 'foo bar'} under {@link NamingPolicy#SCREAMING_SNAKE_CASE}) or make one space of
     *     several in it. A query with a literal found to be altered this way is rejected, and so is one that holds a name in an array
     *     literal or glued to a {@code :} that cannot be mapped reliably. The check stops at the first point where the generated text can
     *     no longer be matched with the expression as written (for example after a column name {@code o'clock} written in the
     *     expression), so supply such strings through value conditions such as {@code Filters.eq}, or keep the array literal in an
     *     expression of its own. In the text after that point, a property named like a keyword is not mapped after {@code ??} or a
     *     {@code :} either ({@code x ?? date}).</li>
     * <li>Property names after a backslash-escaped quote ({@code name = 'O\'Brien' AND bonusPoints > 1}) are qualified but not converted
     *     by the naming policy. Supply such a value through a value condition too.</li>
     * <li>A keyword spelled like a property or column can be read as that property, under
     *     {@link NamingPolicy#SCREAMING_SNAKE_CASE} in any letter case. Keywords in a subquery or a predicate such as
     *     {@code x IS NOT NULL}, {@code x NOT IN (1, 2)} or {@code x NOT LIKE 'a%'} keep their operator meaning. A standalone
     *     {@code NOT} in {@code NOT flag} can still refer to a property named {@code not}. Use {@code Filters.not} to express
     *     negation unambiguously and the bracket accessor for a property named like a keyword, also as the left operand of a
     *     predicate ({@code c["like"] NOT LIKE 'a%'}).</li>
     * <li>A property named {@code select} right after a {@code (} is read as the start of a subquery, so the names after it lose their
     *     {@code @Column} names. Write {@code (c.select = 1 OR firstName = 'x')}.</li>
     * <li>Inside an array literal and after a glued {@code :}, an upper-case operator or literal keyword ({@code NOT}, {@code AND},
     *     {@code IN}, {@code NULL}, ...) stays the keyword unless a property has exactly that name.</li>
     * </ul>
     *
     * <p><b>Placeholders.</b> A single {@code ?} outside string literals is a positional placeholder unless it follows a complete operand
     * (a name, a literal, a closing parenthesis, bracket or brace, or a placeholder) and is followed by more text; then it is Cosmos DB's
     * conditional operator. So {@code and(eq("id", x), expr("(flag ? name : id) = 'a'"))} binds one parameter. The coalesce operator
     * {@code ??} is never counted.</p>
     *
     * <p><b>Nested members.</b> A condition such as {@code Filters.eq("homeAddress.city", "x")} addresses
     * {@code c.homeAddress.city} under {@link NamingPolicy#CAMEL_CASE}. The same mapping applies inside expressions such as
     * {@code Filters.expr("UPPER(homeAddress.city) = 'X'")}. Use exact Java property names joined by dots. Each segment
     * uses its {@link com.landawn.abacus.annotation.Column @Column} name or the configured naming policy. For example,
     * {@code homeAddress.zipCode} becomes {@code c.home_address.zip_code} under {@link NamingPolicy#SNAKE_CASE}.
     * The executor follows generic bindings and recursive references for the length of the supplied path.</p>
     *
     * <p>Reserved words and names such as {@code house-no} use bracket accessors. A nested column name that is itself
     * a path continues the enclosing path. Both {@code @Column(name = "geo.city")} and {@code @Column(name = "c.geo.city")} on a
     * member of {@code home} address {@code c.home.geo.city}. A leading {@code c.} or {@code c[} refers to the item alias.
     * For a map such as {@code @Column(name = "m") Map<String, Object> meta}, {@code meta.k} addresses {@code c.m.k}.
     * An unknown suffix follows the naming policy. Use {@code c["homeAddress"]["city"]} to specify stored names directly.</p>
     *
     * <p><b>Arrays.</b> A member access on an array is undefined in Cosmos DB. For a collection or array of beans,
     * {@code homes.city} would silently yield no value. The executor rejects it with {@code IllegalArgumentException}
     * in a condition, raw expression or projection. This applies to {@code Address[]}, {@code List<Address>}, {@code Iterable<Address>},
     * a subclass such as {@code Homes extends ArrayList<Address>} and a {@code List<T>} whose owner binds
     * {@code T} to {@code Address}. Select the entire array with {@code c["homes"]}, use an index such as
     * {@code homes[0].city}, or test elements with one subquery for each array on the path.</p>
     * <pre>{@code
     * Filters.exists(Filters.subQuery("SELECT VALUE 1 FROM t IN c.homes WHERE t.city = ?", List.of("x")))
     * }</pre>
     *
     * <p>Each segment must resolve to a mapped property for the array check to apply. It prefers exact Java property names
     * and then exact column names before alternate case, underscores and {@code @JsonXmlField} aliases.
     * The last segment may itself be a bean or another array, as in {@code homes.country} or {@code homes.phones}.
     * An unknown member, {@code @NonColumn}, {@code @Transient}, or
     * traversal through a map, {@code Optional} or a property explicitly marked {@code @Column} ends the check.</p>
     *
     * <p><b>Sub-entities.</b> The SQL builder can expand a bean or a collection of beans into the columns of a separate
     * table. A whole property used as a condition operand, such as {@code Filters.isNull("homeAddress")}, or selected
     * by name is rejected if the builder expands it. This also applies to alternate spellings and aliases.
     * Use {@code @Column} without a name to treat the property as one column. For a {@code @NonColumn} property,
     * use a bracket accessor with the stored name, such as {@code Filters.expr("IS_NULL(c[\"homeAddress\"])")}, or
     * {@code c["home_address"]} if the documents follow {@link NamingPolicy#SNAKE_CASE}: a bracket accessor is sent as written.</p>
     *
     * <p>A selection is also rejected if it contains a path the builder expands through a sub-entity table, including
     * {@code UPPER(homeAddress.city)}, {@code c.homeAddress.city} and {@code [homeAddress.city]}. This expansion
     * requires exact property names joined directly by dots. A path ending at a nested object or array can still be
     * selected when the builder leaves that path intact. For example, {@code homeAddress.country} can select the
     * nested object at {@code c.homeAddress.country} under {@link NamingPolicy#CAMEL_CASE}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * import static com.landawn.abacus.query.Filters.*;
     *
     * // Simple condition query
     * Condition condition = and(
     *     eq("category", "Electronics"),
     *     gt("price", 100.0),
     *     eq("featured", true));
     *
     * List<Product> results = executor.streamItems(condition, Product.class)
     *     .collect(Collectors.toList());
     *
     * // Complex condition with multiple operators
     * Condition complexCond = and(
     *     eq("category", "Electronics"),
     *     between("price", 50.0, 500.0),
     *     in("brand", Arrays.asList("Apple", "Samsung", "Sony")),
     *     notEqual("status", "discontinued"));
     *
     * executor.streamItems(complexCond, Product.class)
     *     .forEach(p -> System.out.println(p.getName() + ": $" + p.getPrice()));
     *
     * // Condition with OR logic
     * Condition orCond = or(
     *     eq("featured", true),
     *     gt("rating", 4.5));
     *
     * long featuredCount = executor.streamItems(orCond, Product.class).count();
     * }</pre>
     *
     * @param <T> the type of the items to stream
     * @param whereClause the condition object defining the WHERE clause (can be null for no filter)
     * @param targetClass the class type for deserializing the results (must not be null)
     * @return a Stream of items matching the condition;
     *         Cosmos service failures are raised as {@link CosmosException} when the returned results are consumed.
     * @throws IllegalArgumentException if
     *         <ul>
     *         <li>{@code targetClass} is null, or is not a bean class with properties, such as {@code Map} or {@code JsonNode} (the query
     *             builder derives the FROM source and property names from it);</li>
     *         <li>{@code whereClause} has a null operator or is or contains a {@code Criteria}, standalone {@code SubQuery}, SQL clause, JOIN,
     *             {@code ON}/{@code USING} connector, {@code Any}, {@code All} or {@code Some} used as a predicate by itself, or blank or
     *             comment-only {@code SqlExpression} (rejected by {@code SqlBuilder.where(Condition)});</li>
     *         <li>it names a whole sub-entity property without {@code @Column} or a path through a collection or an array of beans;</li>
     *         <li>it holds a name inside an array literal or glued to a {@code :} that cannot be mapped reliably, a string literal that the
     *             SQL builder changed, or an {@code IS [NOT] NAN}, {@code INFINITE} or {@code UNKNOWN} test (all described above);</li>
     *         <li>the generated query has a different number of positional placeholders and parameter values when the parameter list is
     *             nonempty; or</li>
     *         <li>the Cosmos SDK's default JSON serializer cannot convert a condition value, for example a bean without properties or a
     *             {@code java.util.Optional} (values are converted when the query is created).</li>
     *         </ul>
     * @see Condition for condition construction
     * @see com.landawn.abacus.query.Filters for available filter operations
     */
    public <T> Stream<T> streamItems(final Condition whereClause, final Class<T> targetClass) throws IllegalArgumentException {
        return streamItems(whereClause, null, targetClass);
    }

    /**
     * Streams items matching a condition with query options.
     *
     * <p>Extended condition-based query with additional options for controlling
     * execution behavior. Combines structured query building with advanced
     * query options like partition key scope and consistency level.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * import static com.landawn.abacus.query.Filters.*;
     *
     * // Build condition
     * Condition condition = and(
     *     eq("category", "Electronics"),
     *     ge("price", 100.0),
     *     le("price", 1000.0));
     *
     * // Configure options
     * CosmosQueryRequestOptions options = new CosmosQueryRequestOptions();
     * options.setPartitionKey(new PartitionKey("Electronics"));
     *
     * // Stream with condition and options
     * List<Product> midRangeProducts = executor.streamItems(condition, options, Product.class)
     *     .sorted(Comparator.comparing(Product::getPrice))
     *     .collect(Collectors.toList());
     *
     * System.out.println("Found " + midRangeProducts.size() + " products");
     * }</pre>
     *
     * @param <T> the type of the items to stream
     * @param whereClause the condition object defining the WHERE clause (can be null for no filter)
     * @param options query options controlling execution behavior (can be null for default behavior)
     * @param targetClass the class type for deserializing the results (must not be null)
     * @return a Stream of items matching the condition;
     *         Cosmos service failures are raised as {@link CosmosException} when the returned results are consumed.
     * @throws IllegalArgumentException if {@code targetClass} or {@code whereClause} is rejected as described for
     *         {@link #streamItems(Condition, Class)}, or if {@code options} sets both a partition key and a feed range (rejected by the SDK
     *         when the query is created)
     */
    public <T> Stream<T> streamItems(final Condition whereClause, final CosmosQueryRequestOptions options, final Class<T> targetClass)
            throws IllegalArgumentException {
        return streamItems(null, whereClause, options, targetClass);
    }

    /**
     * Streams selected properties of items matching a condition.
     *
     * <p>Projection query that selects only specified properties from items matching
     * the condition. This reduces the response payload and network bandwidth by retrieving
     * only the required fields. Field names are automatically mapped according to
     * the configured naming policy.</p>
     *
     * <p>The selection is sent as a {@code SELECT VALUE} object with one member per selected property or expression, keyed by the
     * selected text ({@code "flag ? a : b": c.flag ? c.a : c.b}). Distinct spellings retain distinct keys, even if they
     * map to the same expression. Repeating a selection emits the same key again, so use distinct names for separate results.
     * A selected expression is qualified and rewritten like the condition
     * (see {@link #streamItems(Condition, Class)}): every property reference gets the {@code c} alias, including names that are not
     * properties of the entity, a conditional ({@code flag ? a : b}) or index bracket ({@code [name IS NULL]} becomes
     * {@code [IS_NULL(c.name)]}) is supported, and {@code x IS NULL} becomes {@code IS_NULL(c.x)}. A name inside an array literal or
     * glued to a {@code :} is mapped like any other name ({@code [firstName, id]} is {@code [c.first_name, c.id]} under
     * {@link NamingPolicy#SNAKE_CASE}), and an object-literal key is sent exactly as written while its value is mapped
     * ({@code {a: firstName}} is {@code {a: c.first_name}}). A selected expression written under
     * {@link NamingPolicy#SCREAMING_SNAKE_CASE} has every name upper-cased, including subquery keywords (see
     * {@link #streamItems(Condition, Class)} for all of these). A wildcard ({@code *} or {@code c.*}) next to other selections, a selected
     * {@code c.*} even by itself (a {@code *} by itself selects whole items, as an empty selection does), and an expression with an
     * inline alias ({@code id AS label}), cannot be a member of that object and are rejected with an {@code IllegalStateException}.</p>
     *
     * <p>Each member is read back into {@code targetClass} by its key, and properties of the result that the bean does not have are
     * ignored: the value of a selected expression is lost unless the bean has a property with that JSON name (for example through
     * Jackson's {@code @JsonProperty("UPPER(name)")}). {@code targetClass} must be a bean class, so the result cannot be read as a
     * {@code Map} or {@code JsonNode} either; select expressions through
     * {@link #queryItems(String, Class)} with a {@code SELECT VALUE} object and member names of your own instead.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * import static com.landawn.abacus.query.Filters.*;
     *
     * // Select specific fields to reduce the response payload
     * Collection<String> selectFields = Arrays.asList("id", "name", "price");
     * Condition condition = and(
     *     eq("category", "Electronics"),
     *     eq("featured", true));
     *
     * // Stream with projection
     * List<Product> products = executor.streamItems(selectFields, condition, Product.class)
     *     .collect(Collectors.toList());
     *
     * // Only id, name, and price fields will be populated
     * products.forEach(p ->
     *     System.out.println(p.getId() + ": " + p.getName() + " - $" + p.getPrice())
     * );
     *
     * // Projection for report generation
     * Collection<String> reportFields = Arrays.asList("name", "price", "category");
     * Condition reportCond = gt("price", 100.0);
     *
     * executor.streamItems(reportFields, reportCond, Product.class)
     *     .forEach(p -> generateReport(p));
     * }</pre>
     *
     * @param <T> the type of the items to stream
     * @param selectPropNames property names to select in encounter order (null or empty selects all fields)
     * @param whereClause the condition object defining the WHERE clause (can be null for no filter)
     * @param targetClass the class type for deserializing the results (must not be null)
     * @return a Stream of items with only selected properties populated;
     *         Cosmos service failures are raised as {@link CosmosException} when the returned results are consumed.
     * @throws IllegalArgumentException if {@code targetClass} or {@code whereClause} is rejected as described for
     *         {@link #streamItems(Condition, Class)}, or if {@code selectPropNames} contains a null, empty, or blank element, a sub-entity
     *         property without {@code @Column}, a path the SQL builder maps through such a property's table (a path to one of its own
     *         columns, such as {@code homeAddress.city}), a path through a collection or an array of beans, an expression that is rejected
     *         in a condition for the same reason, or an expression with a SQL comment (unlike in {@code Filters.expr}, comments are not
     *         removed from a selection)
     * @throws IllegalStateException if the generated selected-property expressions cannot be converted to a Cosmos projection, such as
     *         a wildcard next to other selections, a {@code c.*} selection (also alone), an expression with an inline {@code AS} alias, or
     *         a selection that holds a comma outside string literals, brackets, braces and parentheses ({@code "[firstName], lastName"};
     *         select its parts separately)
     */
    public <T> Stream<T> streamItems(final Collection<String> selectPropNames, final Condition whereClause, final Class<T> targetClass)
            throws IllegalArgumentException, IllegalStateException {
        return streamItems(selectPropNames, whereClause, null, targetClass);
    }

    /**
     * Streams selected properties with condition and query options.
     *
     * <p>Advanced projection query combining property selection, condition-based
     * filtering, and query options. This provides the most comprehensive control
     * over query construction and execution using the integrated query builder.
     * Field names are automatically converted according to the naming policy.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * import static com.landawn.abacus.query.Filters.*;
     *
     * // CAMEL_CASE queries stockQuantity as c.stockQuantity, the field name written by the SDK's default serializer
     * CosmosContainerExecutor executor = new CosmosContainerExecutor(container, NamingPolicy.CAMEL_CASE);
     *
     * // Select specific fields with condition and options
     * Collection<String> fields = Arrays.asList("id", "name", "price", "stockQuantity");
     * Condition condition = and(
     *     eq("category", "Electronics"),
     *     gt("price", 50.0),
     *     eq("featured", true));
     *
     * // Configure query options
     * CosmosQueryRequestOptions options = new CosmosQueryRequestOptions();
     * options.setPartitionKey(new PartitionKey("Electronics"));
     *
     * // Stream with projection, condition, and options
     * List<Product> optimizedResults = executor.streamItems(
     *     fields,
     *     condition,
     *     options,
     *     Product.class
     * ).collect(Collectors.toList());
     *
     * // Process results - only selected fields are populated
     * System.out.println("Retrieved " + optimizedResults.size() + " products");
     * optimizedResults.forEach(p ->
     *     System.out.println(p.getName() + ": $" + p.getPrice() +
     *                       " (Stock: " + p.getStockQuantity() + ")")
     * );
     *
     * // Example with null selectPropNames to fetch all fields
     * Stream<Product> allFieldsStream = executor.streamItems(
     *     null,  // Select all fields
     *     eq("featured", true),
     *     new CosmosQueryRequestOptions(),
     *     Product.class
     * );
     * }</pre>
     *
     * @param <T> the type of the items to stream
     * @param selectPropNames property names to select in encounter order (null or empty selects all fields)
     * @param whereClause the condition object defining the WHERE clause (can be null for no filter)
     * @param options query options controlling execution behavior (can be null for default behavior)
     * @param targetClass the class type for deserializing the results (must not be null)
     * @return a Stream of items with only selected properties populated;
     *         Cosmos service failures are raised as {@link CosmosException} when the returned results are consumed.
     * @throws IllegalArgumentException if an argument is rejected as described for {@link #streamItems(Collection, Condition, Class)}, or if
     *         {@code options} sets both a partition key and a feed range (rejected by the SDK when the query is created)
     * @throws IllegalStateException if the selection cannot be converted to a Cosmos projection as described for
     *         {@link #streamItems(Collection, Condition, Class)}
     * @see NamingPolicy for field name mapping behavior
     * @see com.landawn.abacus.query.Filters for available filter operations
     */
    public <T> Stream<T> streamItems(final Collection<String> selectPropNames, final Condition whereClause, final CosmosQueryRequestOptions options,
            final Class<T> targetClass) throws IllegalArgumentException, IllegalStateException {
        final SP sp = prepareQuery(targetClass, selectPropNames, whereClause);

        return streamByPage(cosmosContainer.queryItems(toSqlQuerySpec(sp), options, targetClass));
    }

    /**
     * Streams the items of {@code pagedIterable} page by page. The paged iterable must already be created, so that argument errors
     * the SDK detects when the query is created are still thrown by the calling method.
     */
    private static <T> Stream<T> streamByPage(final CosmosPagedIterable<T> pagedIterable) {
        // The SDK subscribes as soon as streamByPage() is called. Defer the subscription until the first
        // iterator advance and keep cancellation attached to the stream, even after a short-circuiting operation.
        return Stream.defer(() -> {
            final java.util.stream.Stream<FeedResponse<T>> pages = pagedIterable.streamByPage();

            try {
                return Stream.of(pages.iterator()).onClose(pages::close);
            } catch (final RuntimeException | Error failure) {
                // No stream has taken ownership yet. Preserve an iterator failure if cleanup also fails.
                try {
                    pages.close();
                } catch (final RuntimeException | Error closeFailure) {
                    if (closeFailure != failure) {
                        failure.addSuppressed(closeFailure);
                    }
                }

                throw failure;
            }
        }).flatmap(page -> N.nullToEmpty(page.getResults()));
    }

    /**
     * Converts the generated query and its positional parameter values to a {@link SqlQuerySpec} with parameters named {@code @p0}, {@code @p1}, ...
     *
     * @throws IllegalArgumentException if the parameter list is nonempty and its size differs from the number of unquoted positional placeholders
     */
    private static SqlQuerySpec toSqlQuerySpec(final SP sp) throws IllegalArgumentException {
        if (N.isEmpty(sp.parameters())) {
            return new SqlQuerySpec(sp.query());
        }

        final int parameterCount = sp.parameters().size();
        final String query = rewritePositionalParameters(sp.query(), parameterCount);
        final List<SqlParameter> sqlParameters = N.newArrayList(parameterCount);

        for (int i = 0; i < parameterCount; i++) {
            sqlParameters.add(new SqlParameter(i < PARAM_NAMES.length ? PARAM_NAMES[i] : "@p" + i, sp.parameters().get(i)));
        }

        return new SqlQuerySpec(query, sqlParameters);
    }

    /**
     * Converts positional SQL placeholders to Cosmos parameter names. A {@code ??} (the Cosmos coalesce operator) is not a placeholder,
     * and neither is the {@code ?} of Cosmos DB's conditional operator ({@code flag ? a : b}), recognized as a {@code ?} that follows a
     * complete operand and precedes more text (see {@link #isCosmosTernaryDelimiter}). A {@code ?} inside a string literal is not a
     * placeholder either. {@code query} holds no comments: {@link #toCosmosColumnNames} removed them before any other rewrite.
     *
     * @throws IllegalArgumentException if the number of unquoted positional placeholders differs from the supplied parameter count
     */
    private static String rewritePositionalParameters(final String query, final int parameterCount) throws IllegalArgumentException {
        final int len = query.length();
        final StringBuilder sb = new StringBuilder(len + parameterCount * 3);
        int totalPlaceholders = 0;
        int copied = 0;

        for (int i = 0; i < len; i++) {
            final char ch = query.charAt(i);

            if (ch == '\'' || ch == '"') {
                i = cosmosStringEnd(query, i, len) - 1;
            } else if (ch == '?' && i + 1 < len && query.charAt(i + 1) == '?') {
                // Match the query builder's left-to-right pairing. A run of "???" ends with a placeholder.
                i++;
            } else if (ch == '?' && !isCosmosTernaryDelimiter(query, i)) {
                sb.append(query, copied, i);
                // A positional '?' separates tokens by itself. Its named replacement must
                // stay separate from an adjacent keyword, especially in "?AND" and "VALUE?".
                if (i > 0 && isCosmosNamePart(query, i - 1)) {
                    sb.append(' ');
                }
                if (totalPlaceholders < PARAM_NAMES.length) {
                    sb.append(PARAM_NAMES[totalPlaceholders]);
                } else {
                    sb.append("@p").append(totalPlaceholders);
                }
                totalPlaceholders++;
                copied = i + 1;
                if (copied < len && isCosmosNamePart(query, copied)) {
                    sb.append(' ');
                }
            }
        }

        if (totalPlaceholders != parameterCount) {
            throw new IllegalArgumentException("Query parameter count mismatch: expected " + parameterCount + " placeholders but found " + totalPlaceholders);
        }

        return copied == 0 ? query : sb.append(query, copied, len).toString();
    }

    /**
     * Builds the Cosmos query using the configured naming policy and mapped properties.
     * Releases the internal builder on both successful construction and configuration failure.
     *
     * @throws IllegalArgumentException if {@code targetClass} is null or the selected properties or condition cannot be represented by the SQL builder
     * @throws IllegalStateException if a requested projection cannot be converted to a Cosmos VALUE object
     */
    private SP prepareQuery(final Class<?> targetClass, final Collection<String> requestedNames, final Condition whereClause)
            throws IllegalArgumentException, IllegalStateException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        // An unordered collection can yield a different order on each traversal. Both SQL renderings
        // and the positional projection check must work from the same sequence.
        final List<String> selectPropNames = requestedNames == null ? List.of() : new ArrayList<>(requestedNames);
        // NO_MAPPING for most entities: only one with a sub-entity property, an array of beans, a number-like @Column name, a
        // @Column name other than the property's name under the naming policy or a bean marked @Column needs its own mapping
        final CosmosSqlBuilder.Mapping cosmosMapping = CosmosSqlBuilder.mapping(targetClass, namingPolicy);
        checkNoSubEntitySelection(targetClass, selectPropNames, namingPolicy, cosmosMapping);
        checkNoSubEntityCondition(targetClass, whereClause, namingPolicy);

        final ImmutableMap<String, ColumnInfo> cosmosPropColumnInfoMap = cosmosMapping.map();
        final SqlBuilder sqlBuilder;

        if (cosmosPropColumnInfoMap != null) {
            sqlBuilder = CosmosSqlBuilder.select(dsl, selectPropNames, targetClass, cosmosPropColumnInfoMap);
        } else if (N.isEmpty(selectPropNames)) {
            sqlBuilder = dsl.select("*");
        } else {
            sqlBuilder = dsl.select(selectPropNames);
        }

        // The select(...) creation above sits outside the release-guarding try/catch on purpose: the Dsl factories
        // validate their arguments before acquiring the pooled StringBuilder, so a creation-time failure owns its
        // own cleanup. The try/catch guarantees release for failures in from/where/limit/build, among them the rejection of a
        // path through a collection or an array of beans, which CosmosSqlBuilder's mapping throws when the builder resolves it.
        final SP built;
        try {
            sqlBuilder.from(targetClass, COSMOS_ALIAS);

            if (whereClause != null) {
                sqlBuilder.where(whereClause);
            }

            built = sqlBuilder.build();
        } catch (final RuntimeException | Error e) {
            try {
                // Callers never receive this builder. Its terminal build releases the pooled buffer even if
                // incomplete; if already released, its closed-state guard prevents another decrement.
                sqlBuilder.build();
            } catch (final RuntimeException | Error cleanupFailure) {
                // Preserve the original configuration/build failure over an incomplete or closed-builder failure.
            }

            throw e;
        }

        // per class and naming policy, like the mapping above: nothing of it is rebuilt for a query
        final CosmosSqlBuilder.ColumnNames columnNames = CosmosSqlBuilder.columnNames(targetClass, namingPolicy);
        // First of all, while the text is still exactly what the SQL builder emitted: the names it copied as written (inside an array
        // literal, glued to a ':') are mapped as it maps every other name, and object-literal keys get their spelling back.
        final SP mapped = mapCosmosNamesLeftAsWritten(built, targetClass, selectPropNames, whereClause, columnNames, cosmosPropColumnInfoMap, namingPolicy);
        final SP named = toCosmosColumnNames(mapped, columnNames);
        checkNoUnsupportedIsTest(named.query());

        final SP sp = toCosmosFromSource(named);
        // The projection is converted first, while each selected expression is still the text the SQL builder emitted (apart from the
        // column-name rewrite, which it maps back): an expression it rendered unchanged (it names no property of the entity) has no
        // alias, and its text is the result key. The condition rewrite then runs over the VALUE object too, where ':' bounds an
        // IS NULL operand ("k": IS_NULL(c.x)).
        final SP projected = N.isEmpty(selectPropNames) ? sp : toCosmosProjection(sp, selectPropNames, columnNames.names(), namingPolicy);

        return escapeCosmosReservedPropertyNames(toCosmosConditionSyntax(projected, namingPolicy));
    }

    /**
     * Maps the names of the generated query that the SQL builder copied as written instead of mapping them, and gives the
     * object-literal keys it converted their spelling back ({@link #appendCosmosNamesMapped}). Everything else of {@code built}
     * is returned unchanged, and so is a query that holds neither an array literal, nor a name glued to a {@code :}, nor an object
     * literal, nor one of the names the third paragraph lists (nearly every query).
     *
     * <p>The SQL builder reads a {@code [} that is not glued to a name as the start of a bracket-quoted SQL identifier, which it
     * copies up to the next {@code ]} ({@code [firstName, id]}; a nested or doubled bracket makes it copy more, up to the rest of the
     * expression), and a name glued to a {@code :} as a named parameter ({@code flag ? a:firstName}, {@code {a:firstName}}). Left
     * so, such a name gets the {@code c} alias but neither its column name nor the rejection of a path through a collection or an array of
     * beans, and the query silently reads a member no document has. An object-literal key is the opposite case: it is a member name of the
     * object, not a property reference, but the builder converts every key but one glued to the <code>{</code> like a name
     * ({@code {a: 1, b: 2}} becomes {@code {a: 1, B: 2}} under {@link NamingPolicy#SCREAMING_SNAKE_CASE}).</p>
     *
     * <p>The builder also copies a name that starts with a {@code $} ({@code $ref = 1}), and it takes a few words of a valid Cosmos DB
     * expression for the wrong kind: a property named {@code array} before a {@code [}, or like a keyword after {@code ??}
     * ({@code a ?? from}) or the ternary colon ({@code a ? b: from}), is a keyword for it. Conversely it can read the operator
     * of {@code x NOT LIKE 'a%'} or {@code x NOT BETWEEN 1 AND 2} as a name, including in mixed case. These are corrected in the same way.</p>
     *
     * <p>WHY a second rendering: the generated text alone cannot tell a name the builder copied from one it converted to the same
     * spelling, and the spelling of a converted key is lost. So the same selection and condition are rendered once more by a
     * builder that maps and converts nothing ({@link #asWrittenCosmosQuery}), which yields the same text with every name as it was
     * written, and the two are read side by side ({@link #appendCosmosNamesMapped}). A name that reads the same in both, where the
     * builder copies text (inside {@code [...]}, glued to a {@code :}, or after an array literal whose brackets the builder does not
     * read as Cosmos DB does, up to the end of that raw expression, which the second rendering records), is written as the builder
     * renders a name ({@link CosmosSqlBuilder#renderedName}):
     * that is right whether the builder copied it or converted it to the same text. A key is written as it was written. Whether
     * a name was copied or converted is never guessed from the generated text. A few of the builder's reading rules are repeated,
     * to read the two texts side by side and to know where the builder copies: what a name is ({@link #sqlNameEnd}), which names it
     * never converts (a function, a literal prefix, {@code ARRAY[}), that a {@code :} glues a name, and where a bracket-quoted
     * identifier ends ({@link #sqlBracketQuotedEnd}, {@link #isSqlSubscriptGlueChar}). If one of them is wrong for some text, the two
     * renderings do not match and nothing is mapped (next paragraph); a name is never mapped on the strength of such a rule alone.
     * Whether the second rendering is made at all is decided from the generated text by more of them, which err towards making it:
     * which subscripts glued to a name the builder renders itself, and which it may have copied ({@link #mayHoldCosmosNamesLeftAsWritten}).</p>
     *
     * <p>The two renderings are the same text except for the names the builder mapped and the aliases it added. If they agree up
     * to the opening quote of a string literal of the query as written (one not glued to a name) and differ inside it, the builder
     * converted text that Cosmos DB reads as a string literal (a word in a literal that follows an array literal holding a
     * {@code ]} in a string), and the query is rejected: it must not compare against a value the user never wrote. If they are
     * found to differ in any other way (the builder read the text in a way this method does not know), nothing can be mapped
     * reliably; the query is then left as generated if no name in it needs mapping, and rejected otherwise
     * ({@link #checkNoCosmosNameLeftAsWritten}): it must not
     * silently read a member no document has. A select list that was not generated item by item from the selections (a selection
     * holding a top-level comma) is left as generated, and so rejected by {@link #toCosmosProjection}.</p>
     *
     * @param columnNames the column names and the FROM clause of the queried class ({@link CosmosSqlBuilder#columnNames})
     * @param cosmosPropColumnInfoMap the mapping {@link CosmosSqlBuilder} used, or {@code null} if the builder used its own
     * @throws IllegalArgumentException if a name the builder copied is a path through a collection or an array of beans, if the
     *         builder changed the text of a string literal, or if the generated query cannot be read side by side with the query as
     *         written and holds a name that needs mapping
     */
    private static SP mapCosmosNamesLeftAsWritten(final SP built, final Class<?> targetClass, final Collection<String> selectPropNames,
            final Condition whereClause, final CosmosSqlBuilder.ColumnNames columnNames, final ImmutableMap<String, ColumnInfo> cosmosPropColumnInfoMap,
            final NamingPolicy namingPolicy) throws IllegalArgumentException {
        final String query = built.query();

        if (!mayHoldCosmosNamesLeftAsWritten(query)) {
            return built;
        }

        final String fromClause = columnNames.fromClause();

        // the mapping the SQL builder resolved the names of this query through (AbstractQueryBuilder.setEntityClass)
        final ImmutableMap<String, ColumnInfo> propColumnInfoMap = cosmosPropColumnInfoMap != null ? cosmosPropColumnInfoMap
                : Beans.isBeanClass(targetClass) ? QueryUtil.propToColumnInfoMap(targetClass, namingPolicy) : null;
        final AsWrittenQuery asWritten = asWrittenCosmosQuery(selectPropNames, whereClause);
        final String mapped = asWritten == null ? null
                : cosmosNamesMapped(query, asWritten, fromClause, N.size(selectPropNames), targetClass, propColumnInfoMap, namingPolicy);

        if (mapped == null) {
            // read with the column names the builder emitted verbatim in the bracket accessor: one that holds a quote (c.o'clock)
            // would hide the text after it
            checkNoCosmosNameLeftAsWritten(columnNames.names() == null ? query : rewriteCosmosColumnNames(query, columnNames.names(), fromClause, false, false),
                    fromClause, targetClass, propColumnInfoMap, namingPolicy, asWritten == null ? null : asWritten.copiedTails());

            return built;
        }

        return mapped.equals(query) ? built : new SP(mapped, built.parameters());
    }

    /**
     * {@code query} with the names the SQL builder copied as written mapped and its object-literal keys as written
     * ({@link #mapCosmosNamesLeftAsWritten}), or {@code null} if it cannot be read side by side with {@code asWrittenQuery}.
     *
     * @param selectionCount the number of selections the select list was generated from (0 for {@code SELECT *})
     * @throws IllegalArgumentException as {@link #appendCosmosNamesMapped} throws it
     */
    private static String cosmosNamesMapped(final String query, final AsWrittenQuery asWrittenQuery, final String fromClause, final int selectionCount,
            final Class<?> targetClass, final ImmutableMap<String, ColumnInfo> propColumnInfoMap, final NamingPolicy namingPolicy)
            throws IllegalArgumentException {
        final String asWritten = asWrittenQuery.query();
        final String select = "SELECT ";
        final String from = " FROM ";
        final String where = " WHERE ";

        if (!query.startsWith(select) || !asWritten.startsWith(select)) {
            return null;
        }

        // Only the query as written is searched for its clauses: it holds nothing but the user's text. In the generated query a
        // column name the builder emitted verbatim can hold a quote (c.o'clock), which hides the FROM after it from any search, so
        // its select list is read side by side with the as-written one, which also tells where it ends.
        final int asWrittenFromIndex = indexOfTopLevelKeyword(asWritten, select.length(), from);

        if (asWrittenFromIndex < 0) {
            return null;
        }

        final int asWrittenWhereIndex = indexOfTopLevelKeyword(asWritten, asWrittenFromIndex + from.length(), where);
        final StringBuilder sb = new StringBuilder(query.length() + 32).append(select);
        // WHY: a selection that holds a top-level comma ("[firstName], lastName") is rendered as several items, of which only the last
        // has the builder's alias, and is rejected as no member of the VALUE object ("Unexpected generated projection"). Mapped item
        // by item, each part would get an alias of its own and be sent as a member with a made-up key. Such a select list (and
        // SELECT *) is left exactly as generated, so that it is still rejected.
        final boolean generatedPerSelection = selectionCount > 0 && countTopLevelSqlItems(asWritten, select.length(), asWrittenFromIndex) == selectionCount;
        int fromIndex;

        try {
            fromIndex = appendCosmosNamesMapped(sb, query, select.length(), query.length(), asWrittenQuery, select.length(), asWrittenFromIndex, 0, true,
                    targetClass, propColumnInfoMap, namingPolicy);
        } catch (final IllegalArgumentException e) {
            if (generatedPerSelection) {
                throw e;
            }

            fromIndex = -1; // of a select list that is not mapped anyway: the projection rejects it
        }

        if (fromIndex < 0 || !query.startsWith(from, fromIndex)) {
            return null;
        }

        if (!generatedPerSelection) {
            sb.setLength(select.length());
            sb.append(query, select.length(), fromIndex);
        }

        if (asWrittenWhereIndex < 0) {
            sb.append(query, fromIndex, query.length());

            return sb.toString();
        }

        // A @Table name can hold anything (a quote, the word WHERE): the generated FROM clause is skipped as a whole. Any other
        // source is the entity's name, an identifier.
        final int whereIndex = fromClause != null && query.startsWith(fromClause, fromIndex) ? fromIndex + fromClause.length()
                : query.indexOf(where, fromIndex + from.length());

        if (whereIndex < 0 || !query.startsWith(where, whereIndex)) {
            return null;
        }

        sb.append(query, fromIndex, whereIndex + where.length());

        return appendCosmosNamesMapped(sb, query, whereIndex + where.length(), query.length(), asWrittenQuery, asWrittenWhereIndex + where.length(),
                asWritten.length(), 0, false, targetClass, propColumnInfoMap, namingPolicy) == query.length() ? sb.toString() : null;
    }

    /**
     * Rejects {@code query}, a generated query that could not be read side by side with the query as written
     * ({@link #mapCosmosNamesLeftAsWritten}), if it holds, outside string literals and sub-queries, a name inside an array literal,
     * glued to a single {@code :} or after an array literal whose brackets the builder does not read as Cosmos DB does, that the SQL
     * builder would render differently from how it is spelled there: a name the builder
     * may have copied as written, which would be qualified as it is and silently read a member no document has. A name that is
     * rendered as it is spelled (a column name, a stored member under the naming policy, a function, the item alias) passes, and so
     * does one that only lacks the alias, which it gets when the query is qualified, unless it is spelled like a keyword; so a query
     * without names that need mapping is still sent as generated. The text the builder copied after such an array literal ends
     * where the copied text of the raw expression ends, if {@code copiedTails} holds it, else at the end of the query; an operator
     * or literal keyword in its upper-case spelling ({@link #COSMOS_EXPRESSION_KEYWORDS}) passes there (outside an array literal and
     * not glued to a {@code :}), as the keyword the builder writes for a structured condition after the raw expression.
     *
     * @param copiedTails the texts the builder copied as written from such an array literal to the end of a raw expression, as the
     *        query as written holds them ({@link AsWrittenQuery#copiedTails}), or {@code null}
     * @throws IllegalArgumentException if {@code query} holds such a name
     */
    private static void checkNoCosmosNameLeftAsWritten(final String query, final String fromClause, final Class<?> targetClass,
            final ImmutableMap<String, ColumnInfo> propColumnInfoMap, final NamingPolicy namingPolicy, final List<String> copiedTails)
            throws IllegalArgumentException {
        final int len = query.length();
        final StringBuilder open = new StringBuilder(8);
        int arrayDepth = 0;
        int arrayStart = -1;
        // the start of an array literal after which the builder may have copied everything as written (see appendCosmosNamesMapped),
        // and the end of what it copied
        int copiedTailStart = -1;
        int copiedTailEnd = -1;

        for (int i = 0; i < len; i++) {
            final char ch = query.charAt(i);

            if (ch == '\'' || ch == '"') {
                i = quotedTokenEnd(query, i, len) - 1;
            } else if (i + 1 < len && (ch == '-' && query.charAt(i + 1) == '-' || ch == '/' && query.charAt(i + 1) == '*')) {
                i = cosmosCommentEnd(query, i, len) - 1;
            } else if (ch == '(' && startsWithCosmosKeyword(query, skipCosmosWhitespaceAndComments(query, i + 1), "SELECT")) {
                i = cosmosParenthesisEnd(query, i, len) - 1;
            } else if (fromClause != null && open.length() == 0 && query.startsWith(fromClause, i)) {
                i += fromClause.length() - 1;
            } else if (ch == '(' || ch == '[' || ch == '{') {
                open.append(ch);

                if (ch == '[') {
                    if (arrayDepth++ == 0) {
                        arrayStart = i;
                    }

                    if (i >= copiedTailEnd && (i == 0 || !isSqlSubscriptGlueChar(query.charAt(i - 1))) && isCopiedBeyondCosmosArray(query, i, len)) {
                        copiedTailStart = i;
                        copiedTailEnd = copiedTailEnd(query, i, copiedTails);
                    }
                }
            } else if ((ch == ')' || ch == ']' || ch == '}') && open.length() > 0
                    && open.charAt(open.length() - 1) == (ch == ')' ? '(' : ch == ']' ? '[' : '{')) {
                open.setLength(open.length() - 1);

                if (ch == ']') {
                    arrayDepth--;
                }
            } else if (ch == '$' && startsDollarName(query, i)) {
                final int wordEnd = sqlNameEnd(query, i, len);
                final String word = query.substring(i, wordEnd);
                final int next = skipCosmosWhitespace(query, wordEnd);
                final String mapped = next < len && (query.charAt(next) == '(' || query.charAt(next) == ':') ? null
                        : mappedDollarName(word, targetClass, propColumnInfoMap, namingPolicy);

                if (mapped != null && !mapped.equals(word) && !mapped.equals(COSMOS_ALIAS + "." + word)) {
                    throw unmappableCosmosName(word, word);
                }

                i = wordEnd - 1;
            } else if (isSqlNameStart(query, i) && (i == 0 || !isCosmosNamePart(query, i - 1) && query.charAt(i - 1) != '.' && query.charAt(i - 1) != '@')) {
                final int wordEnd = sqlNameEnd(query, i, len);
                final String word = query.substring(i, wordEnd);
                final int next = skipCosmosWhitespace(query, wordEnd);
                final char nextChar = next < len ? query.charAt(next) : 0;
                final char gluedChar = wordEnd < len ? query.charAt(wordEnd) : 0;
                final boolean gluedToColon = i > 0 && query.charAt(i - 1) == ':' && (i == 1 || query.charAt(i - 2) != ':');

                // WHY an upper-case operator or literal keyword after such an array literal passes: where the copied text ends cannot
                // always be told here (a tail that does not read the same in both renderings), and the builder writes these keywords
                // itself for the structured conditions after the raw expression (BETWEEN ? AND ?, IS NULL, LIKE ?), which must not
                // be rejected as unmappable for an entity with a property named like one.
                final boolean arrayProperty = isCosmosArrayProperty(query, i, word, nextChar, propColumnInfoMap);

                if ((arrayDepth > 0 || gluedToColon || arrayProperty || i < copiedTailEnd && !COSMOS_EXPRESSION_KEYWORDS.contains(word)) && nextChar != '('
                        && gluedChar != '\'' && gluedChar != '"' && gluedChar != '`' && !COSMOS_ALIAS.equals(word)
                        && (arrayProperty || !"ARRAY".equalsIgnoreCase(word))
                        && !(nextChar == ':' && open.length() > 0 && open.charAt(open.length() - 1) == '{' && isAtCosmosObjectMemberStart(query, i, 0))) {
                    final String rendered = mappedCosmosName(word, nextChar, targetClass, propColumnInfoMap, namingPolicy);

                    final String upperCaseWord = word.toUpperCase(Locale.ROOT);
                    // A name that only lacks the alias gets it when the query is qualified (a stored name written bare), unless it is
                    // spelled, in any letter case, like a keyword that mappedCosmosName keeps a keyword there: bare, the qualification
                    // may read that as the keyword ([not - 1] negates -1), so a property named so must be mapped here or rejected. A
                    // clause keyword (ORDER, VALUE) stands where only a name can, and is qualified as the column of that name. A keyword
                    // in another letter case (is, and under SCREAMING_SNAKE_CASE) is read as that keyword either way.
                    final boolean expressionKeyword = COSMOS_EXPRESSION_KEYWORDS.contains(upperCaseWord) || COSMOS_LOWER_CASE_RESERVED_WORDS.contains(word)
                            || "ESCAPE".equals(upperCaseWord) && (nextChar == '\'' || nextChar == '"');

                    if (!rendered.equals(word) && !(rendered.equals(COSMOS_ALIAS + "." + word) && !expressionKeyword)
                            && !(rendered.equalsIgnoreCase(word) && COSMOS_CONDITION_KEYWORDS.contains(upperCaseWord))) {
                        final int arrayEnd = arrayDepth > 0 ? cosmosArrayEnd(query, arrayStart, len) : -1;
                        final String fragment = arrayDepth > 0 ? query.substring(arrayStart, arrayEnd < 0 ? wordEnd : arrayEnd + 1)
                                : gluedToColon ? ":" + word : i < copiedTailEnd ? query.substring(copiedTailStart, wordEnd) : word;

                        throw unmappableCosmosName(word, fragment);
                    }
                }

                i = wordEnd - 1;
            } else if (i > 0 && query.charAt(i - 1) == '.' && isSqlNameStart(query, i)) {
                final int wordEnd = sqlNameEnd(query, i, len);

                if ((arrayDepth > 0 || i < copiedTailEnd) && isMemberAfterCosmosDelimiter(query, i, 0)) {
                    final String word = query.substring(i, wordEnd);
                    final int next = skipCosmosWhitespace(query, wordEnd);
                    final char nextChar = next < len ? query.charAt(next) : 0;
                    final char gluedChar = wordEnd < len ? query.charAt(wordEnd) : 0;

                    if (!isKeptBySqlBuilder(word, nextChar, gluedChar)) {
                        final String rendered = CosmosSqlBuilder.renderedName(null, word, namingPolicy);

                        if (!rendered.equals(word)) {
                            final int arrayEnd = arrayDepth > 0 ? cosmosArrayEnd(query, arrayStart, len) : -1;
                            final String fragment = arrayDepth > 0 ? query.substring(arrayStart, arrayEnd < 0 ? wordEnd : arrayEnd + 1)
                                    : query.substring(copiedTailStart, wordEnd);

                            throw unmappableCosmosName(word, fragment);
                        }
                    }
                }

                i = wordEnd - 1;
            }
        }
    }

    private static IllegalArgumentException unmappableCosmosName(final String word, final String fragment) {
        return new IllegalArgumentException("Cannot map '" + word + "' in '" + fragment + "': the SQL builder copies "
                + (fragment.equals(word) ? "this name" : "a name inside an array literal, after a nested array literal or glued to ':'")
                + " as written, and the query it generated could not be compared with the query as written to tell which names it"
                + " copied, so the name cannot be mapped reliably. Write the name as the document has it, with the bracket accessor (" + COSMOS_ALIAS
                + "[\"stored name\"]), which is sent as written, or move the array literal or the ternary into a" + " Filters.expr or selection of its own");
    }

    /**
     * Whether the SQL builder never converts {@code word}: a function name, a literal prefix or name glued to a quote, or
     * {@code ARRAY[}.
     *
     * @param nextChar the first character after the word and the whitespace after it, or {@code 0}
     * @param gluedChar the character right after the word, or {@code 0}
     */
    private static boolean isKeptBySqlBuilder(final String word, final char nextChar, final char gluedChar) {
        return nextChar == '(' || gluedChar == '\'' || gluedChar == '"' || gluedChar == '`' || gluedChar == '[' && "ARRAY".equalsIgnoreCase(word);
    }

    /**
     * Whether the name at {@code nameIndex}, right after a {@code .}, is a member of what a closing parenthesis, bracket or brace ends,
     * or of a name before a spaced {@code .}.
     */
    private static boolean isMemberAfterCosmosDelimiter(final String text, final int nameIndex, final int start) {
        final char beforeDot = nameIndex - 2 >= start ? text.charAt(nameIndex - 2) : 0;

        return beforeDot == ')' || beforeDot == ']' || beforeDot == '}'
                || Character.isWhitespace(beforeDot) && isSpacedCosmosMemberAccess(text, nameIndex - 1, start);
    }

    /**
     * Whether {@code query}, as the SQL builder generated it, can hold a name the builder copied as written or an object literal:
     * a {@code [} that is not the subscript of a name the builder converts ({@link #isSubscriptOfConvertedSqlName}), a subscript of
     * such a name whose interior the builder may still have copied ({@link #mayCopySqlSubscriptInterior}), or one of
     * {@link #MAX_RENDERED_SQL_SUBSCRIPT_DEPTH} or more subscripts (the builder copies the interior of a subscript nested that deep),
     * a name glued to a single {@code :}, or a <code>{</code>; or a word it may have read as the wrong kind: a name starting with
     * {@code $}, a word named {@code array} before a {@code [}, a bare name after {@code ??} or after a {@code :} glued to a name or
     * number ({@code flag ? x: date}), or a name directly after {@code operand NOT}. Quoted text is not told apart: a needless
     * {@code true} only costs the second rendering.
     */
    private static boolean mayHoldCosmosNamesLeftAsWritten(final String query) {
        int subscripts = 0;

        for (int i = 0, len = query.length(); i < len; i++) {
            final char ch = query.charAt(i);

            // WHY the count and the interior test: the builder renders the interior of a subscript glued to a converted name only up
            // to a nesting depth of 8 and only if it holds no comment, '#' or '$' and is closed; otherwise it copies the interior as
            // written ("tags[fooBar /* c */] = 1", nine nested "meta[", an unclosed "tags[fooBar"). Counting every subscript bounds the
            // depth without reading quotes.
            if (ch == '{'
                    || ch == '[' && (!isSubscriptOfConvertedSqlName(query, i) || ++subscripts >= MAX_RENDERED_SQL_SUBSCRIPT_DEPTH
                            || mayCopySqlSubscriptInterior(query, i) || isSubscriptOfArrayWord(query, i))
                    || ch == ':' && i + 1 < len && isSqlNameStart(query, i + 1) && (i == 0 || query.charAt(i - 1) != ':')
                    || ch == ':' && i > 0 && isSqlNameChar(query.charAt(i - 1)) && isBeforeBareCosmosName(query, i + 1)
                    || ch == '$' && startsDollarName(query, i)
                    // (the next character first: the test of the "??" reads the whole run of question marks before it)
                    || ch == '?' && isBeforeBareCosmosName(query, i + 1) && endsWithCosmosCoalesce(query, i + 1, 0)
                    || (ch == 'N' || ch == 'n') && isPredicateNotBeforeName(query, i)) {
                return true;
            }
        }

        return false;
    }

    /** Whether the word directly before the {@code [} at {@code bracketIndex} is {@code array}, in any case, and no member name. */
    private static boolean isSubscriptOfArrayWord(final String query, final int bracketIndex) {
        final int start = bracketIndex - "ARRAY".length();

        return start >= 0 && query.regionMatches(true, start, "ARRAY", 0, "ARRAY".length()) && (start == 0 || !isSqlNameChar(query.charAt(start - 1)));
    }

    /** Whether a name without the item alias follows the whitespace, if any, at {@code index}. */
    private static boolean isBeforeBareCosmosName(final String query, final int index) {
        final int next = skipCosmosWhitespace(query, index);

        return next < query.length() && isSqlNameStart(query, next) && !query.startsWith(COSMOS_ALIAS + ".", next);
    }

    /** Whether the word at {@code index} is a {@code NOT} between a complete operand and a name, where only an operator can stand. */
    private static boolean isPredicateNotBeforeName(final String query, final int index) {
        if (!startsWithCosmosKeyword(query, index, "NOT") || index == 0 || isCosmosNamePart(query, index - 1)) {
            return false;
        }

        final int next = skipCosmosWhitespace(query, index + "NOT".length());
        final int previousEnd = skipBackCosmosWhitespace(query, index, 0);

        // A mixed-case operator can be converted without the alias (LiKe becomes li_ke). Only the generated WHERE
        // clause starts a condition here. An operand such as SOMEWHERE or c.WHERE can end in the same five letters.
        return next < query.length() && isSqlNameStart(query, next) && !query.startsWith(" WHERE", previousEnd - " WHERE".length())
                && followsCompleteCosmosOperand(query, previousEnd - 1, 0);
    }

    /**
     * Whether the SQL builder may have copied as written the interior of the subscript opening at {@code bracketIndex}, a subscript
     * of a name it converts ({@link #isSubscriptOfConvertedSqlName}): the subscript is never closed, its interior holds a comment, a
     * {@code #} or a {@code $} (it does not read the interior then), or it continues a subscript ({@code x[a][b]}) and holds a
     * {@code [} or a quote (it reads it as a bracket-quoted identifier then). The subscript ends as the builder ends it
     * ({@link #sqlSubscriptEnd}).
     */
    private static boolean mayCopySqlSubscriptInterior(final String query, final int bracketIndex) {
        final int len = query.length();
        final int close = sqlSubscriptEnd(query, bracketIndex + 1);

        if (close >= len) {
            return true;
        }

        final boolean continued = bracketIndex > 0 && query.charAt(bracketIndex - 1) == ']';

        for (int i = bracketIndex + 1; i < close; i++) {
            final char ch = query.charAt(i);

            if (ch == '#' || ch == '$' || i + 1 < close && (ch == '-' && query.charAt(i + 1) == '-' || ch == '/' && query.charAt(i + 1) == '*')
                    || continued && (ch == '[' || ch == '\'' || ch == '"' || ch == '`')) {
                return true;
            }
        }

        return false;
    }

    /**
     * The index of the {@code ]} that closes the subscript whose interior starts at {@code fromIndex}, as the SQL builder ends a
     * subscript glued to a name: brackets nest, quoted regions (with backslash escapes and doubled quotes) and comments are skipped;
     * or the length of {@code text} if it is never closed.
     */
    private static int sqlSubscriptEnd(final String text, final int fromIndex) {
        final int len = text.length();
        int depth = 1;

        for (int i = fromIndex; i < len; i++) {
            final char ch = text.charAt(i);

            if (ch == '\'' || ch == '"' || ch == '`') {
                i = sqlBackslashEscapedQuoteEnd(text, i + 1, ch);
            } else if (ch == '/' && i + 1 < len && text.charAt(i + 1) == '*') {
                final int close = text.indexOf("*/", i + 2);
                i = close < 0 ? len : close + 1;
            } else if (ch == '-' && i + 1 < len && text.charAt(i + 1) == '-') {
                while (i + 1 < len && text.charAt(i + 1) != '\n' && text.charAt(i + 1) != '\r') {
                    i++;
                }
            } else if (ch == '[') {
                depth++;
            } else if (ch == ']' && --depth == 0) {
                return i;
            }
        }

        return len;
    }

    /**
     * The index of the quote that closes the quoted region whose content starts at {@code fromIndex}, as the SQL builder's tokenizer
     * reads it (a quote after an odd run of backslashes is escaped, a doubled quote is an escaped quote), or the length of
     * {@code text}.
     */
    private static int sqlBackslashEscapedQuoteEnd(final String text, final int fromIndex, final char quote) {
        for (int close = text.indexOf(quote, fromIndex); close >= 0; close = text.indexOf(quote, close + 1)) {
            int backslashStart = close;

            while (backslashStart > fromIndex && text.charAt(backslashStart - 1) == '\\') {
                backslashStart--;
            }

            if (((close - backslashStart) & 1) != 0) {
                continue;
            }

            if (close + 1 < text.length() && text.charAt(close + 1) == quote) {
                close++;
            } else {
                return close;
            }
        }

        return text.length();
    }

    /**
     * Whether the {@code [} at {@code bracketIndex} is a subscript whose interior the SQL builder renders itself: it is glued (by a
     * letter, digit, {@code _} or {@code $}, {@link #isSqlSubscriptGlueChar}) to a name that the builder converts, that is one
     * starting with an underscore or Unicode identifier start ({@link #isSqlNameStart}; e.g. {@code tags[x]}, {@code c.tags[0]},
     * {@code c["a"]}), or directly continues such a subscript ({@code x["a"]["b"]}; an earlier bracket decides). The builder copies a
     * whole word as written if it starts with anything else (such as a digit or {@code @}), its subscript included, and reads a
     * {@code [} after any other character (a combining mark, a soft hyphen, half of a surrogate pair) as a bracket-quoted identifier,
     * which it copies too. Whether it still copies the interior of such a subscript is {@link #mayCopySqlSubscriptInterior}.
     */
    private static boolean isSubscriptOfConvertedSqlName(final String query, final int bracketIndex) {
        // WHY not just "glued to a letter or digit": the builder converts only a word starting with a convertible name start
        // (not a digit, "1a[firstName]", or a variable, "@p[firstName]"); any other word is copied as written, its subscript included.
        if (bracketIndex > 0 && query.charAt(bracketIndex - 1) == ']') {
            return true;
        }

        // WHY the glue character first: a name character that is no letter or digit (a combining accent before the '[') continues the
        // word, but the builder glues a subscript only after a letter, digit, '_' or '$', so it reads the '[...]' after such a
        // character as a bracket-quoted identifier and copies it.
        if (bracketIndex == 0 || !isSqlSubscriptGlueChar(query.charAt(bracketIndex - 1))) {
            return false;
        }

        int start = bracketIndex;

        while (start > 0 && isSqlNameChar(query.charAt(start - 1))) {
            start--;
        }

        return start < bracketIndex && isSqlNameStart(query, start) && (start == 0 || query.charAt(start - 1) != '@');
    }

    /**
     * The selection and condition of a query rendered by a SQL builder that maps no property and converts no name
     * ({@code NamingPolicy.NO_CHANGE}, no entity class): the text the SQL builder generated for the query, token for token, with
     * every name as it was written and without the aliases of the selections, and where in it each raw expression was rendered
     * ({@link AsWrittenQuery}). {@code null} if it cannot be built.
     *
     * @throws IllegalArgumentException if the SQL builder changed a string literal of a raw expression ({@link #changedCosmosLiteral})
     */
    private static AsWrittenQuery asWrittenCosmosQuery(final Collection<String> selectPropNames, final Condition whereClause) throws IllegalArgumentException {
        final AsWrittenSqlBuilder sqlBuilder;

        try {
            sqlBuilder = AsWrittenSqlBuilder.select(selectPropNames);
        } catch (final RuntimeException e) {
            return null;
        }

        AsWrittenQuery asWritten = null;
        boolean built = false;

        try {
            sqlBuilder.from("t " + COSMOS_ALIAS);

            if (whereClause != null) {
                sqlBuilder.where(whereClause);
            }

            built = true;
            final String query = sqlBuilder.build().query();

            asWritten = new AsWrittenQuery(query, sqlBuilder.rawRanges(query));
        } catch (final RuntimeException e) {
            // WHY no return: a string literal found changed before the failure must still be rejected, below. Without this rendering
            // nothing else can tell ("['a]b'] = tags AND name = 'x  y'" next to a condition that cannot be rendered twice).
        } finally {
            if (!built) {
                try {
                    // releases the builder's pooled buffer, as in prepareQuery
                    sqlBuilder.build();
                } catch (final RuntimeException | Error cleanupFailure) {
                    // nothing was built: the query is processed without this rendering
                }
            }
        }

        if (sqlBuilder.literalChange != null) {
            throw sqlBuilder.literalChange;
        }

        return asWritten;
    }

    /**
     * A query rendered as written ({@link #asWrittenCosmosQuery}) and where in it the SQL builder rendered each raw expression (the
     * text of a {@code Filters.expr}, a selected expression): {@code rawRanges} holds the start and the end of each, in the order
     * they occur, or is {@code null} if there is none or where they are cannot be told. Never modified.
     */
    private record AsWrittenQuery(String query, int[] rawRanges) {

        /** The end of the raw expression that holds {@code index} of {@link #query}, or {@code -1} if none holds it. */
        int rawExpressionEnd(final int index) {
            if (rawRanges == null) {
                return -1;
            }

            // rawRanges() verifies increasing, disjoint [start, end) pairs. Re-scanning them for each
            // subscript would visit all earlier expressions repeatedly on long compound conditions.
            int low = 0;
            int high = rawRanges.length / 2 - 1;

            while (low <= high) {
                final int mid = (low + high) >>> 1;
                final int start = rawRanges[2 * mid];
                final int end = rawRanges[2 * mid + 1];

                if (index < start) {
                    high = mid - 1;
                } else if (index >= end) {
                    low = mid + 1;
                } else {
                    return end;
                }
            }

            return -1;
        }

        /**
         * The texts the SQL builder copied as written after an array literal it does not read as Cosmos DB does
         * ({@link #isCopiedBeyondCosmosArray}): of each raw expression of the condition, its text from the first such literal
         * outside string literals, comments and sub-queries to its end, as {@link #checkNoCosmosNameLeftAsWritten} looks for such
         * a literal. Not of a selection, where the builder also copies the text after what it reads as an inline alias.
         */
        List<String> copiedTails() {
            if (rawRanges == null) {
                return null;
            }

            final List<String> tails = new ArrayList<>(2);
            final int fromIndex = indexOfTopLevelKeyword(query, 0, " FROM ");

            for (int r = 0; r < rawRanges.length; r += 2) {
                if (rawRanges[r] < fromIndex) {
                    continue;
                }

                final int start = rawRanges[r];
                final int end = rawRanges[r + 1];

                for (int i = start; i < end; i++) {
                    final char ch = query.charAt(i);

                    if (ch == '\'' || ch == '"') {
                        i = cosmosStringEnd(query, i, end) - 1;
                    } else if (i + 1 < end && (ch == '-' && query.charAt(i + 1) == '-' || ch == '/' && query.charAt(i + 1) == '*')) {
                        i = cosmosCommentEnd(query, i, end) - 1;
                    } else if (ch == '(' && startsWithCosmosKeyword(query, skipCosmosWhitespaceAndComments(query, i + 1), "SELECT")) {
                        i = cosmosParenthesisEnd(query, i, end) - 1;
                    } else if (ch == '[' && (i == 0 || !isSqlSubscriptGlueChar(query.charAt(i - 1))) && isCopiedBeyondCosmosArray(query, i, end)) {
                        tails.add(query.substring(i, end));
                        break;
                    }
                }
            }

            return tails;
        }
    }

    /** Validate before either SQL builder takes ownership of a pooled buffer. */
    private static List<String> checkedSelection(final Collection<String> names) {
        if (N.isEmpty(names)) {
            return List.of("*");
        }

        final List<String> selection = names instanceof final List<String> list ? list : new ArrayList<>(names);

        for (int i = 0; i < selection.size(); i++) {
            if (Strings.isBlank(selection.get(i))) {
                throw new IllegalArgumentException("propOrColumnNames[" + i + "] must not be null, empty, or blank");
            }
        }

        return selection;
    }

    /**
     * The SQL builder of {@link #asWrittenCosmosQuery}: what {@code Dsl.PSB.select(...)} creates (no naming policy, no entity
     * class), which records where it renders each raw expression ({@code appendStringExpr}).
     */
    private static final class AsWrittenSqlBuilder extends SqlBuilder {

        private record RawExpression(int start, String text) {
        }

        private final List<RawExpression> expressions = new ArrayList<>(2);
        // the rejection of the first string literal the builder changed, if any
        private IllegalArgumentException literalChange;

        private AsWrittenSqlBuilder(final List<String> propOrColumnNames) {
            super(Dsl.PSB.sqlDialect());

            // what Dsl.select(...) sets on the builder it creates
            _op = OperationType.QUERY;
            _propOrColumnNames = propOrColumnNames;
        }

        /**
         * {@code Dsl.PSB.select(selectPropNames)}, or {@code Dsl.PSB.select("*")} for an empty selection, with the same argument
         * check.
         *
         * @throws IllegalArgumentException if {@code selectPropNames} holds a null, empty or blank element
         */
        static AsWrittenSqlBuilder select(final Collection<String> selectPropNames) throws IllegalArgumentException {
            return new AsWrittenSqlBuilder(checkedSelection(selectPropNames));
        }

        @Override
        protected void appendStringExpr(final String expr, final boolean isFromAppendColumn) {
            final int start = _sb.length();

            super.appendStringExpr(expr, isFromAppendColumn);

            final int end = _sb.length();

            if (end > start) {
                final String text = _sb.substring(start, end);

                expressions.add(new RawExpression(start, text));

                if (literalChange == null) {
                    literalChange = changedCosmosLiteral(expr, text);
                }
            }
        }

        /**
         * Where in {@code query}, the text this builder built, it rendered each raw expression ({@link AsWrittenQuery#rawRanges}), or
         * {@code null} if there is none or one is not found where it was rendered (the built text drops a leading space).
         */
        int[] rawRanges(final String query) {
            final int size = expressions.size();

            if (size == 0) {
                return null;
            }

            final RawExpression first = expressions.get(0);
            final int shift = query.startsWith(first.text(), first.start()) ? 0 : 1;
            final int[] ranges = new int[size * 2];
            int previousEnd = 0;

            for (int i = 0; i < size; i++) {
                final RawExpression expression = expressions.get(i);
                final int start = expression.start() - shift;

                // a range out of order (an expression rendered inside another) or not where it was rendered: not told reliably
                if (start < previousEnd || !query.startsWith(expression.text(), start)) {
                    return null;
                }

                ranges[2 * i] = start;
                ranges[2 * i + 1] = previousEnd = start + expression.text().length();
            }

            return ranges;
        }
    }

    /**
     * Appends {@code out[outStart, outEnd)}, a select list or a condition as the SQL builder generated it, with the names it copied
     * as written mapped and its object-literal keys as written, reading it side by side with {@code in[inStart, inEnd)}, the same
     * text rendered as written ({@link #asWrittenCosmosQuery}); see {@link #mapCosmosNamesLeftAsWritten}.
     *
     * <p>A name is read as the builder reads one: it starts with an ASCII letter or underscore that follows no name character,
     * {@code .} or {@code @}, and runs over name characters and dots. A name before {@code (} (a function), glued to a quote, or
     * {@code ARRAY[} (if no property is named so) is never converted by the builder and stays. A name that starts with a {@code $} is
     * read apart from these ({@link #mappedDollarName}). A string literal must be the same in both texts.</p>
     *
     * <p>A sub-query (a parenthesis that starts with {@code SELECT}) outside the raw expressions ({@link AsWrittenQuery#rawRanges}: a
     * {@code Filters.subQuery}, whose text is not the builder's to map, or one the builder rendered for an entity class) is copied
     * from {@code out} exactly as the builder generated it; only its string literals are compared
     * ({@link #checkNoCosmosLiteralChangedInSubQuery}). A sub-query written in a raw expression is read side by side like the rest
     * (by a call of its own), by the rules the builder converts it by: a name qualified with the item alias keeps the builder's
     * mapping ({@link #renderedCosmosSubQueryName}), any other name is converted by the naming policy alone, and a name inside an
     * array literal or glued to a {@code :} and an object-literal key keep what the builder made of them. If it cannot be read so, it
     * is copied as generated like any other sub-query.</p>
     *
     * <p>In a select list, a selection that is changed here and has no alias gets the alias the builder gives every selection it
     * converts, its text as selected, which keys its member of the VALUE object ({@link #appendCosmosProjectionEntry}).</p>
     *
     * @param outEnd the end of the generated text; for a select list the end of the query, since where the list ends is only known
     *        once it is read (the index returned)
     * @param asWritten the query as written; {@code in} is its text
     * @param subQueryDepth the number of sub-queries of a raw expression that {@code in[inStart, inEnd)} is nested in: 0 outside any,
     *        else it is the text inside the parentheses of the innermost one
     * @return the index of {@code out} up to which it was read when {@code in} was read whole (for a condition, {@code outEnd} if
     *         the two match), or {@code -1} if the two texts differ in more than the names the builder mapped ({@code sb} is then to
     *         be discarded)
     * @throws IllegalArgumentException if a name the builder copied is a path through a collection or an array of beans, or if the
     *         two texts agree up to the opening quote of a string literal of {@code in} (a quote not glued to a name) and differ inside it
     */
    private static int appendCosmosNamesMapped(final StringBuilder sb, final String out, final int outStart, final int outEnd, final AsWrittenQuery asWritten,
            final int inStart, final int inEnd, final int subQueryDepth, final boolean selectList, final Class<?> targetClass,
            final ImmutableMap<String, ColumnInfo> propColumnInfoMap, final NamingPolicy namingPolicy) throws IllegalArgumentException {
        final String in = asWritten.query();
        final String aliasStart = " AS \"";
        final boolean subQuery = subQueryDepth > 0;
        // Track opening positions so a closing brace can resolve a path against its own literal.
        final ArrayDeque<Integer> open = new ArrayDeque<>(8);
        int arrayDepth = 0;
        // Set after an array literal that the builder's bracket-quoted reading ends elsewhere than Cosmos DB's ("[[a], [b]]",
        // "[[a]]", "['a]b']"): the builder copies as written from there on, up to the end of the raw expression ("in" index; the
        // end of the text if that cannot be told).
        // WHY up to there: the builder renders what follows the raw expression itself (a structured BETWEEN ? AND ?, IS NULL or
        // LIKE ? in the same junction). Read as copied, its keywords were mapped as the properties named like them
        // (BETWEEN ? c["AND"] ?), a query Cosmos DB rejects, or rejected as unmappable.
        int copiedTailEnd = -1;
        // Where a path directly after an object literal stands: 0 outside one, 1 after the literal or a member, 2 after a '.'.
        // WHY: the keys of the literal stay as the user wrote them, so its members have to as well. The builder leaves only a member
        // glued to the '}' alone: '{"firstName": id} . firstName' became the member first_name, which that object does not have. A
        // subscript ends the path, as it does for the builder: '.a[0].firstName' is converted with or without spaces.
        int objectLiteralPath = 0;
        int literalKeyEnd = -1;
        // the end of the last LIKE or BETWEEN after a NOT
        int negatedPredicateEnd = -1;
        // the current selection of a select list: where it starts in out and in sb
        int itemStart = outStart;
        int itemMappedStart = sb.length();
        boolean itemChanged = false;
        boolean itemAliased = false;
        int i = inStart;
        int j = outStart;

        while (i < inEnd) {
            final char ch = in.charAt(i);

            if (selectList && open.isEmpty() && out.startsWith(aliasStart, j)) {
                final int aliasEnd = sqlQuotedIdentifierEnd(out, j + aliasStart.length() - 1, outEnd);

                if (aliasEnd == outEnd || out.charAt(aliasEnd) == ',' || out.startsWith(" FROM ", aliasEnd)) {
                    // The alias the builder gave the selection that ends here. The text as written has it too where the builder adds it for
                    // another reason than a changed name (a '.' in the selection).
                    sb.append(out, j, aliasEnd);

                    if (i + aliasEnd - j <= inEnd && in.regionMatches(i, out, j, aliasEnd - j)) {
                        i += aliasEnd - j;
                    }

                    j = aliasEnd;
                    itemAliased = true;
                    continue;
                }
            }

            final boolean objectLiteralMember = !subQuery && objectLiteralPath == 2;

            if (ch == '\'' || ch == '"') {
                final int end = cosmosStringEnd(in, i, inEnd);

                objectLiteralPath = 0;

                if (j + end - i > outEnd || !out.regionMatches(j, in, i, end - i)) {
                    // A quote glued to a name (other than a keyword, LIKE'a%') opens no literal of a valid query: it is part of a column
                    // name that the column-name pass writes with the bracket accessor (o'clock for @Column(name = "o'clock"), as in
                    // "[o'clock] = tags"). There the two texts merely cannot be read side by side, and the query is checked as one that
                    // cannot be mapped.
                    if (j < outEnd && out.charAt(j) == ch && opensCosmosLiteral(in, i, inStart)) {
                        // WHY: the two texts agree up to the quote that opens this literal and differ inside it, so the SQL builder
                        // converted text that Cosmos DB reads as a string literal: it reads a '[' that is not glued to a name as a
                        // bracket-quoted identifier up to the next ']', also when that ']' is inside a string literal, and then
                        // takes the quotes after it the other way round (literals as names, names as literals). Sent with the altered
                        // literal ('foo bar' as 'FOO bar'), the query would compare against a value the user never wrote.
                        throw cosmosLiteralChanged(in.substring(i, end), out.substring(j, cosmosStringEnd(out, j, outEnd)));
                    }

                    return -1;
                }

                sb.append(in, i, end);
                j += end - i;
                i = end;
            } else if (i + 1 < inEnd && (ch == '-' && in.charAt(i + 1) == '-' || ch == '/' && in.charAt(i + 1) == '*')) {
                // A comment the builder copied (inside an array literal it reads as an identifier): removed by the column-name pass,
                // so the words in it are no names.
                final int end = cosmosCommentEnd(in, i, inEnd);

                if (j + end - i > outEnd || !out.regionMatches(j, in, i, end - i)) {
                    return -1;
                }

                sb.append(in, i, end);
                j += end - i;
                i = end;
            } else if (ch == '(' && startsWithCosmosKeyword(in, skipCosmosWhitespaceAndComments(in, i + 1), "SELECT")) {
                objectLiteralPath = 0;

                if (j >= outEnd || out.charAt(j) != '(') {
                    return -1;
                }

                // (nested deeper than any real query, a sub-query is copied as generated, below, so that the reading stays shallow)
                if (subQueryDepth < MAX_COSMOS_SUB_QUERY_READ_DEPTH && asWritten.rawExpressionEnd(i) >= 0 && isCosmosSubQueryText(in, i)) {
                    // WHY read side by side: a column name the builder emitted verbatim can hold a quote (c.o'clock), which a search
                    // for the ')' in the generated text would misread, and a name the builder mapped although it is not qualified has
                    // to be written back.
                    final int inSubQueryEnd = cosmosSubQueryEnd(in, i, inEnd);
                    final int mark = sb.length();

                    if (in.charAt(inSubQueryEnd - 1) == ')') {
                        sb.append('(');

                        final int outSubQueryLast = appendCosmosNamesMapped(sb, out, j + 1, outEnd, asWritten, i + 1, inSubQueryEnd - 1, subQueryDepth + 1,
                                false, targetClass, propColumnInfoMap, namingPolicy);

                        if (outSubQueryLast >= 0 && outSubQueryLast < outEnd && out.charAt(outSubQueryLast) == ')') {
                            sb.append(')');

                            if (selectList && !itemChanged) {
                                itemChanged = sb.length() - mark != outSubQueryLast + 1 - j;

                                for (int k = j; !itemChanged && k <= outSubQueryLast; k++) {
                                    itemChanged = sb.charAt(mark + k - j) != out.charAt(k);
                                }
                            }

                            i = inSubQueryEnd;
                            j = outSubQueryLast + 1;
                            continue;
                        }

                        sb.setLength(mark);
                    }
                }

                // Any other sub-query, and one that cannot be read side by side, is sent as the builder generated it (raw sub-query
                // text is not the builder's to map, and a structured sub-query is rendered by a builder of its own), so each text
                // skips its own; only its string literals are compared.
                final int outGroupEnd = cosmosParenthesisEnd(out, j, outEnd);
                final int inGroupEnd = cosmosParenthesisEnd(in, i, inEnd);

                checkNoCosmosLiteralChangedInSubQuery(in, i, inGroupEnd, out, j, outGroupEnd, propColumnInfoMap, namingPolicy);

                sb.append(out, j, outGroupEnd);
                i = inGroupEnd;
                j = outGroupEnd;
            } else if (ch == '$' && !subQuery && startsDollarName(in, i)) {
                final int wordEnd = sqlNameEnd(in, i, inEnd);
                final String word = in.substring(i, wordEnd);
                final int next = Math.min(skipCosmosWhitespace(in, wordEnd), inEnd);
                final char nextChar = next < inEnd ? in.charAt(next) : 0;
                final boolean objectKey = nextChar == ':' && !open.isEmpty() && in.charAt(open.peek()) == '{' && isAtCosmosObjectMemberStart(in, i, inStart);
                final String mapped = objectKey || nextChar == '(' ? null : mappedDollarName(word, targetClass, propColumnInfoMap, namingPolicy);

                if (out.startsWith(word, j) && (j + word.length() == outEnd || !isSqlNameChar(out.charAt(j + word.length())))) {
                    sb.append(mapped == null ? word : mapped);
                    itemChanged |= mapped != null && !mapped.equals(word);
                    j += word.length();

                    if (mapped != null && wordEnd >= copiedTailEnd) {
                        // The outer chain already covers all nested subscripts. Scanning each inner $d[...] again
                        // would make the work quadratic in the depth of $d[$d[...]].
                        copiedTailEnd = sqlNameChainEnd(in, wordEnd, inEnd);
                    }
                } else {
                    // The name is the whole expression, which the builder does map or convert.
                    final int end = renderedCosmosNameEnd(out, j, outEnd, mapped == null ? CosmosSqlBuilder.renderedName(null, word, namingPolicy) : mapped);

                    if (end < 0) {
                        return -1;
                    }

                    sb.append(out, j, end);
                    j = end;
                }

                objectLiteralPath = 0;
                i = wordEnd;
            } else if (isSqlNameStart(in, i) && (i == inStart || !isCosmosNamePart(in, i - 1) && in.charAt(i - 1) != '.' && in.charAt(i - 1) != '@')) {
                final int wordEnd = sqlNameEnd(in, i, inEnd);
                final String word = in.substring(i, wordEnd);
                final String member = objectLiteralMember ? renderCosmosLiteralMember(word, literalKeyEnd - i, namingPolicy) : word;
                final int length = word.length();
                final int next = Math.min(skipCosmosWhitespace(in, wordEnd), inEnd);
                final char nextChar = next < inEnd ? in.charAt(next) : 0;
                final char gluedChar = wordEnd < inEnd ? in.charAt(wordEnd) : 0;
                // as written in both texts: copied by the builder, or converted to the same text
                final boolean same = j + length <= outEnd && out.startsWith(word, j) && (j + length == outEnd || !isSqlNameChar(out.charAt(j + length)));
                final boolean arrayProperty = !subQuery && isCosmosArrayProperty(in, i, word, nextChar, propColumnInfoMap);
                final boolean keptByBuilder = !arrayProperty && isKeptBySqlBuilder(word, nextChar, gluedChar);
                final boolean operandProperty = !subQuery && !keptByBuilder
                        && isCosmosOperandProperty(in, i, word, inStart, negatedPredicateEnd, targetClass, propColumnInfoMap);
                final boolean negatedPredicate = !subQuery && !operandProperty && isNegatedCosmosPredicate(in, i, word, inStart);
                // The text the builder wrote, or should have written, for a word it reads as a keyword.
                final String keyword = arrayProperty || operandProperty || negatedPredicate ? CosmosSqlBuilder.renderedName(null, word, namingPolicy) : null;
                // A name before ':' right after '{' or ',' of an object literal is a key (elsewhere ':' is the ternary else-delimiter).
                final boolean objectKey = nextChar == ':' && (next + 1 >= inEnd || in.charAt(next + 1) != ':') && word.indexOf('.') < 0 && !open.isEmpty()
                        && in.charAt(open.peek()) == '{' && isAtCosmosObjectMemberStart(in, i, inStart);
                final boolean gluedToColon = i > inStart && in.charAt(i - 1) == ':' && (i - 1 == inStart || in.charAt(i - 2) != ':');

                if (keyword != null && !objectKey && !objectLiteralMember) {
                    // WHY: the builder reads some words as the wrong kind. LIKE and BETWEEN after NOT are operators, also if a property is
                    // named so (x NOT LIKE 'a%' became c.X NOT c.LIKE 'a%'). "array" before a '[' and a word such as date, value or from
                    // after "??" or NOT LIKE are the property of that name, which it copies as a keyword (without its @Column name).
                    final String property = CosmosSqlBuilder.renderedName(propColumnInfoMap, word, namingPolicy);
                    // (an operator in mixed case, which the naming policy splits like a name, "LiKe" as "li_ke", stays as written)
                    final String mapped = !negatedPredicate ? property : keyword.equalsIgnoreCase(word) ? keyword : word;

                    if (negatedPredicate) {
                        negatedPredicateEnd = wordEnd;
                    }

                    int end = same ? j + length : renderedCosmosNameEnd(out, j, outEnd, keyword);

                    if (end < 0) {
                        end = renderedCosmosNameEnd(out, j, outEnd, property);
                    }

                    if (end < 0) {
                        return -1;
                    }

                    itemChanged |= !out.regionMatches(j, mapped, 0, Math.max(mapped.length(), end - j));
                    sb.append(mapped);
                    j = end;
                } else if (same) {
                    // inside a sub-query written in a raw expression a name the builder copied stays as written (documented)
                    if (!subQuery && !objectKey && !objectLiteralMember && !keptByBuilder && (arrayDepth > 0 || i < copiedTailEnd || gluedToColon)) {
                        final String rendered = mappedCosmosName(word, nextChar, targetClass, propColumnInfoMap, namingPolicy);

                        sb.append(rendered);
                        itemChanged |= !rendered.equals(word);
                    } else {
                        sb.append(member);
                        itemChanged |= !member.equals(word);
                    }

                    j += length;
                } else if (subQuery) {
                    if (keptByBuilder) {
                        return -1;
                    }

                    String rendered = CosmosSqlBuilder.renderedName(null, word, namingPolicy);
                    int end = renderedCosmosNameEnd(out, j, outEnd, rendered);

                    if (end < 0) {
                        final String mapped = renderedCosmosSubQueryName(word, propColumnInfoMap, namingPolicy);
                        end = mapped == null ? -1 : renderedCosmosNameEnd(out, j, outEnd, mapped);

                        // WHY only a qualified name keeps the mapping: any other name in a sub-query is a keyword or an alias of it,
                        // never a property. The builder follows that rule too, but it reads a '[' that opens an array literal as a
                        // quoted name up to the first ']' that is not doubled. A '(' hidden in there, of this sub-query or of a call in
                        // it ("EXISTS(SELECT [f(c.a[0])] FROM ..."), makes the builder lose track of where the sub-query is, and it
                        // takes the FROM after it for a property named from.
                        if (word.startsWith(COSMOS_ALIAS + ".")) {
                            rendered = mapped;
                        }
                    }

                    if (end < 0) {
                        return -1;
                    }

                    sb.append(rendered);
                    j = end;
                } else {
                    // converted by the builder: the text it rendered is known, which keeps the two texts side by side
                    String rendered;

                    try {
                        rendered = keptByBuilder ? null : CosmosSqlBuilder.renderedName(propColumnInfoMap, word, namingPolicy);
                    } catch (final IllegalArgumentException e) {
                        return -1; // not what the builder rendered: it would have thrown this itself
                    }

                    if (rendered != null && rendered.startsWith(COSMOS_ALIAS + ".") && !out.startsWith(rendered, j)
                            && out.startsWith(rendered.substring(COSMOS_ALIAS.length() + 1), j)) {
                        // WHY: the builder writes the alias before a column only if it found the alias in the FROM clause, and it
                        // finds none after a @Table name holding a quote ("o'neil c": the quote opens a string that never ends), so
                        // there it renders every name bare. Every bare name gets the alias later anyway.
                        rendered = rendered.substring(COSMOS_ALIAS.length() + 1);
                    }

                    if (rendered == null || j + rendered.length() > outEnd || !out.startsWith(rendered, j)) {
                        return -1;
                    }

                    if (objectKey || objectLiteralMember) {
                        // Object keys and references to them must have the same spelling.
                        sb.append(member);
                        itemChanged |= !member.equals(rendered);
                    } else {
                        sb.append(rendered);
                    }

                    j += rendered.length();
                }

                // (a name is read with the '.' glued to its end: "a. firstName")
                objectLiteralPath = !objectLiteralMember ? 0 : word.endsWith(".") ? 2 : 1;
                i = wordEnd;
            } else if (i > inStart && in.charAt(i - 1) == '.' && isSqlNameStart(in, i)) {
                final int wordEnd = sqlNameEnd(in, i, inEnd);
                final String word = in.substring(i, wordEnd);
                final String member = objectLiteralMember ? renderCosmosLiteralMember(word, literalKeyEnd - i, namingPolicy) : word;
                final int length = word.length();
                final boolean same = j + length <= outEnd && out.startsWith(word, j) && (j + length == outEnd || !isSqlNameChar(out.charAt(j + length)));

                if (same) {
                    final int next = Math.min(skipCosmosWhitespace(in, wordEnd), inEnd);
                    final char nextChar = next < inEnd ? in.charAt(next) : 0;
                    final char gluedChar = wordEnd < inEnd ? in.charAt(wordEnd) : 0;

                    // Inside an array literal or copied tail, the SQL builder copied ".member" verbatim after ')', ']' or '}'
                    // (e.g. "[[1]] = matrix AND tags[0].firstName = 'y'", "[fn(x).firstName] = ['y']"). Convert it by the
                    // naming policy alone, matching how the builder renders the same member outside the copied region (which
                    // leaves a member of an object literal as written).
                    if (!subQuery && !objectLiteralMember && (arrayDepth > 0 || i < copiedTailEnd) && !isKeptBySqlBuilder(word, nextChar, gluedChar)
                            && isMemberAfterCosmosDelimiter(in, i, inStart)) {
                        final String rendered = CosmosSqlBuilder.renderedName(null, word, namingPolicy);

                        sb.append(rendered);
                        itemChanged |= !rendered.equals(word);
                    } else {
                        sb.append(member);
                        itemChanged |= !member.equals(word);
                    }

                    j += length;
                } else {
                    // A name after a '.' that follows a delimited part or a closing bracket (x ["a"].firstName): where the builder
                    // converts it at all, it does so by the naming policy alone.
                    final String rendered = CosmosSqlBuilder.renderedName(null, word, namingPolicy);

                    if (j + rendered.length() > outEnd || !out.startsWith(rendered, j)) {
                        return -1;
                    }

                    sb.append(objectLiteralMember ? member : rendered);
                    itemChanged |= objectLiteralMember && !rendered.equals(member);
                    j += rendered.length();
                }

                objectLiteralPath = !objectLiteralMember ? 0 : word.endsWith(".") ? 2 : 1;
                i = wordEnd;
            } else {
                if (j >= outEnd || out.charAt(j) != ch) {
                    return -1;
                }

                if (!Character.isWhitespace(ch)) {
                    objectLiteralPath = ch == '}' ? 1 : ch == '.' && objectLiteralPath == 1 ? 2 : 0;
                }

                if (ch == '(' || ch == '[' || ch == '{') {
                    open.push(i);

                    if (ch == '[') {
                        arrayDepth++;

                        // (inside a sub-query nothing the builder copied is mapped: no tail is needed there)
                        if (!subQuery && i >= copiedTailEnd && (i == inStart || !isSqlSubscriptGlueChar(in.charAt(i - 1)))) {
                            // The builder's tokenizer reads one raw expression at a time. Not in a select list: there the builder
                            // also copies the text after what it reads as an inline alias, which is no raw expression; the
                            // selection ends at its comma instead.
                            final int rawEnd = selectList ? -1 : asWritten.rawExpressionEnd(i);

                            if (isCopiedBeyondCosmosArray(in, i, rawEnd < 0 ? inEnd : rawEnd)) {
                                copiedTailEnd = rawEnd < 0 ? inEnd : rawEnd;
                            }
                        }
                    }
                } else if ((ch == ')' || ch == ']' || ch == '}') && !open.isEmpty() && in.charAt(open.peek()) == (ch == ')' ? '(' : ch == ']' ? '[' : '{')) {
                    final int opening = open.pop();
                    if (ch == '}' && !subQuery) {
                        literalKeyEnd = cosmosLiteralKeyEnd(in, opening, i, inEnd);
                    }

                    if (ch == ']') {
                        arrayDepth--;
                    }
                } else if (selectList && ch == ',' && open.isEmpty()) {
                    // the end of a selection: the builder renders each on its own
                    if (itemChanged && !itemAliased) {
                        keySelectionByItsText(sb, itemMappedStart, out, itemStart, j);
                    }

                    itemStart = j + 1;
                    itemMappedStart = sb.length() + 1;
                    itemChanged = false;
                    itemAliased = false;
                    copiedTailEnd = -1;
                }

                sb.append(ch);
                i++;
                j++;
            }
        }

        if (selectList && out.startsWith(aliasStart, j)) {
            final int aliasEnd = sqlQuotedIdentifierEnd(out, j + aliasStart.length() - 1, outEnd);

            if (aliasEnd == outEnd || out.startsWith(" FROM ", aliasEnd)) {
                // the alias of the last selection
                sb.append(out, j, aliasEnd);
                j = aliasEnd;
                itemAliased = true;
            }
        }

        if (selectList && itemChanged && !itemAliased) {
            keySelectionByItsText(sb, itemMappedStart, out, itemStart, j);
        }

        return j;
    }

    /**
     * The text the SQL builder renders for {@code word}, a name of a sub-query written in a raw expression, when it maps it through
     * {@code propColumnInfoMap} ({@link CosmosSqlBuilder#renderedName}), or {@code null} for a path the builder rejects.
     */
    private static String renderedCosmosSubQueryName(final String word, final ImmutableMap<String, ColumnInfo> propColumnInfoMap,
            final NamingPolicy namingPolicy) {
        try {
            return CosmosSqlBuilder.renderedName(propColumnInfoMap, word, namingPolicy);
        } catch (final IllegalArgumentException e) {
            return null; // not what the builder rendered: it would have thrown this itself
        }
    }

    /**
     * The index after {@code rendered}, the text of a whole name, at {@code index} of {@code out}, or {@code -1} if {@code out} does
     * not hold it there. It may lack its item alias: the builder writes none after a {@code @Table} name holding a quote.
     */
    private static int renderedCosmosNameEnd(final String out, final int index, final int outEnd, final String rendered) {
        final String aliasPrefix = COSMOS_ALIAS + ".";
        int end = out.startsWith(rendered, index) ? index + rendered.length() : -1;

        if (end < 0 && rendered.startsWith(aliasPrefix) && out.startsWith(rendered.substring(aliasPrefix.length()), index)) {
            end = index + rendered.length() - aliasPrefix.length();
        }

        return end > outEnd || end >= 0 && end < outEnd && isSqlNameChar(out.charAt(end)) ? -1 : end;
    }

    /**
     * The text a name that the SQL builder copied as written is mapped to: what the builder renders for a name
     * ({@link CosmosSqlBuilder#renderedName}), as it renders the same word outside an array literal, except that an operator or
     * literal keyword that can occur in an expression ({@link #COSMOS_EXPRESSION_KEYWORDS}, and {@code ESCAPE} before a string
     * literal) in its upper-case spelling is not looked up in the mapping, only converted by the naming policy, unless a property
     * of {@code targetClass} is named exactly so.
     *
     * @param nextChar the first character after the word and the whitespace after it, or {@code 0}
     */
    private static String mappedCosmosName(final String word, final char nextChar, final Class<?> targetClass,
            final ImmutableMap<String, ColumnInfo> propColumnInfoMap, final NamingPolicy namingPolicy) throws IllegalArgumentException {
        // WHY: the builder's mapping also has every column name as a key, and under SCREAMING_SNAKE_CASE the column of a property
        // named like a keyword (not, in, as) is the keyword itself, so the keyword of "[x IS NOT NULL]" or "[x NOT IN (1, 2)]" would be
        // mapped as that property (c.X IS c["NOT"] null). The property is still the property where it is written by its own name
        // ([not - 1]). WHY only these keywords: any other word, such as VALUE or ORDER, is a name wherever it can stand in an
        // expression, so a column named so (@Column(name = "VALUE")) is that column inside the brackets as outside them.
        if (propColumnInfoMap != null && (COSMOS_EXPRESSION_KEYWORDS.contains(word) || "ESCAPE".equals(word) && (nextChar == '\'' || nextChar == '"'))
                && !isDeclaredCosmosProperty(targetClass, word)) {
            return CosmosSqlBuilder.renderedName(null, word, namingPolicy);
        }

        return CosmosSqlBuilder.renderedName(propColumnInfoMap, word, namingPolicy);
    }

    /** Whether {@code word} names a Java property exactly, independent of column aliases and naming-policy conversions. */
    private static boolean isDeclaredCosmosProperty(final Class<?> targetClass, final String word) {
        final PropInfo propInfo = Beans.isBeanClass(targetClass) ? ParserUtil.getBeanInfo(targetClass).getPropInfo(word) : null;

        return propInfo != null && propInfo.name.equals(word);
    }

    /**
     * Whether the {@code $} at {@code index} of {@code text} starts a name ({@code $ref}): it is not part of a longer name, path or
     * parameter and starts no <code>${...}</code> marker.
     */
    private static boolean startsDollarName(final String text, final int index) {
        return text.charAt(index) == '$' && (index + 1 == text.length() || text.charAt(index + 1) != '{')
                && (index == 0 || !isCosmosNamePart(text, index - 1) && !isQualifiedCosmosName(text, index));
    }

    /**
     * What {@code word}, a name of a raw expression that starts with {@code $}, is mapped to if its first segment is exactly a property
     * of {@code targetClass}, as every other name is ({@link CosmosSqlBuilder#renderedName}), or {@code null} if it is none: such a name
     * stays as spelled ({@code $type}).
     *
     * @throws IllegalArgumentException if {@code word} is a path through a collection or an array of beans
     */
    private static String mappedDollarName(final String word, final Class<?> targetClass, final ImmutableMap<String, ColumnInfo> propColumnInfoMap,
            final NamingPolicy namingPolicy) throws IllegalArgumentException {
        // WHY: in an expression the SQL builder reads no name that starts with a '$' and copies it, so "$ref = 1" would be sent without
        // the property's @Column name or the naming policy, which Filters.eq("$ref", 1) applies.
        if (propColumnInfoMap == null || !Beans.isBeanClass(targetClass)) {
            return null;
        }

        // (a name is read with the '.' glued to its end: "$meta. key")
        final String path = word.endsWith(".") ? word.substring(0, word.length() - 1) : word;
        final int dot = path.indexOf('.');
        final String root = dot < 0 ? path : path.substring(0, dot);
        final PropInfo propInfo = ParserUtil.getBeanInfo(targetClass).getPropInfo(root);

        return propInfo == null || !propInfo.name.equals(root) ? null
                : CosmosSqlBuilder.renderedName(propColumnInfoMap, path, namingPolicy) + word.substring(path.length());
    }

    /** The end of the subscripts and members glued to the name that ends at {@code nameEnd} ({@code [0].zipCode}), or {@code nameEnd}. */
    private static int sqlNameChainEnd(final String text, final int nameEnd, final int end) {
        int i = nameEnd;

        while (i < end) {
            if (text.charAt(i) == '[') {
                i = sqlSubscriptEnd(text, i + 1) + 1;
            } else if (i > nameEnd && text.charAt(i) == '.' && i + 1 < end && isSqlNameChar(text.charAt(i + 1))) {
                i = sqlNameEnd(text, i + 1, end);
            } else {
                break;
            }
        }

        return Math.min(i, end);
    }

    /**
     * Whether {@code word} at {@code index} of {@code text}, followed by {@code nextChar}, is a property or column named {@code array}
     * with a subscript, not a member after a spaced {@code .}. The SQL builder reads it as the start of an {@code ARRAY[...]}
     * constructor, which Cosmos DB does not have.
     */
    private static boolean isCosmosArrayProperty(final String text, final int index, final String word, final char nextChar,
            final ImmutableMap<String, ColumnInfo> propColumnInfoMap) {
        return nextChar == '[' && "ARRAY".equalsIgnoreCase(word) && propColumnInfoMap != null && propColumnInfoMap.get(word) != null
                && !isQualifiedCosmosName(text, index);
    }

    /**
     * Whether {@code word} at {@code index} of {@code text} is a property or column right after a {@code ??}, after a {@code :} and
     * whitespace, or after the {@code LIKE} or {@code BETWEEN} that ends at {@code negatedPredicateEnd} and follows a {@code NOT}. The
     * SQL builder reads the second {@code ?}, the {@code :} of {@code flag ? x: date} together with what it is glued to, or a property
     * named like the operator, as an operand, so it takes a word there that can be a keyword ({@code date}, {@code value},
     * {@code from}) for one. A logical {@code NOT} or a literal is a property here only if the entity declares it with that
     * spelling. A physical column named {@code NOT} for a property {@code not} must leave {@code x ?? NOT y} alone.
     */
    private static boolean isCosmosOperandProperty(final String text, final int index, final String word, final int start, final int negatedPredicateEnd,
            final Class<?> targetClass, final ImmutableMap<String, ColumnInfo> propColumnInfoMap) {
        if (propColumnInfoMap == null) {
            return false;
        }

        final int previousEnd = skipBackCosmosWhitespace(text, index, start);
        // (a name glued to the ':', which the builder copies, is mapped by the caller)
        final boolean followsSpacedColon = previousEnd > start && previousEnd < index && text.charAt(previousEnd - 1) == ':';

        if (previousEnd != negatedPredicateEnd && !followsSpacedColon && !endsWithCosmosCoalesce(text, previousEnd, start)) {
            return false;
        }

        final String upperCaseWord = word.toUpperCase(Locale.ROOT);

        return propColumnInfoMap.get(word) != null
                && (!"NOT".equals(upperCaseWord) && !isCosmosLiteralKeyword(upperCaseWord) || isDeclaredCosmosProperty(targetClass, word));
    }

    /** Whether {@code text[start, end)} ends with a {@code ??}: a run of question marks is read in pairs, so {@code ???} ends with a placeholder. */
    private static boolean endsWithCosmosCoalesce(final CharSequence text, final int end, final int start) {
        return end - 2 >= start && text.charAt(end - 1) == '?' && (end - startOfCosmosQuestionMarkRun(text, end - 1)) % 2 == 0;
    }

    /**
     * Whether {@code word} at {@code index} of {@code text} is the operator of a {@code x NOT LIKE} or {@code x NOT BETWEEN} predicate:
     * it follows a {@code NOT} that follows a complete operand. After any other {@code NOT} it is a name ({@code NOT like = 1}).
     */
    private static boolean isNegatedCosmosPredicate(final String text, final int index, final String word, final int start) {
        if (!"LIKE".equalsIgnoreCase(word) && !"BETWEEN".equalsIgnoreCase(word)) {
            return false;
        }

        final int previous = skipBackCosmosWhitespace(text, index, start) - 1;
        final int operandEnd = skipPrecedingCosmosNot(text, previous, start);

        return operandEnd < previous && followsCompleteCosmosOperand(text, operandEnd, start);
    }

    /**
     * Whether the parenthesis at {@code parenIndex} of {@code in}, the query as written, which starts with the word {@code SELECT},
     * opens a sub-query rather than an expression on a property named {@code select} ({@code (select ? 1 : 2)}, {@code (select = 1)}):
     * it follows {@code EXISTS}, it has a FROM clause ({@link #hasCosmosSubqueryFromClause}), or its {@code SELECT} is followed by
     * {@code VALUE}, {@code TOP} or {@code DISTINCT}.
     */
    private static boolean isCosmosSubQueryText(final String in, final int parenIndex) {
        // WHY: an unqualified name in a sub-query is never a property, but one after a property named select at the start of a
        // parenthesis can be: (select[0] ? 'x' : firstName).
        final int selectEnd = skipCosmosWhitespaceAndComments(in, parenIndex + 1) + "SELECT".length();

        if (isCosmosExistsSubquery(in, parenIndex, 0) || hasCosmosSubqueryFromClause(in, selectEnd)) {
            return true;
        }

        final int next = skipCosmosWhitespace(in, selectEnd);

        return next > selectEnd
                && (startsWithCosmosKeyword(in, next, "VALUE") || startsWithCosmosKeyword(in, next, "TOP") || startsWithCosmosKeyword(in, next, "DISTINCT"));
    }

    /** The index after the last character before {@code index} of {@code in} that is not whitespace, but not before {@code start}. */
    private static int skipBackCosmosWhitespace(final CharSequence in, final int index, final int start) {
        int end = index;

        while (end > start && Character.isWhitespace(in.charAt(end - 1))) {
            end--;
        }

        return end;
    }

    /**
     * The end of the text the SQL builder copied as written from the array literal at {@code openIndex} of {@code query}
     * ({@link #checkNoCosmosNameLeftAsWritten}): after the longest of {@code copiedTails} that {@code query} holds there, else the end
     * of {@code query}.
     */
    private static int copiedTailEnd(final String query, final int openIndex, final List<String> copiedTails) {
        int end = -1;

        if (copiedTails != null) {
            for (final String tail : copiedTails) {
                if (openIndex + tail.length() > end && query.startsWith(tail, openIndex)) {
                    end = openIndex + tail.length();
                }
            }
        }

        return end < 0 ? query.length() : end;
    }

    /**
     * Rejects the sub-query {@code in[inStart, inEnd)} of the query as written if the SQL builder changed one of its string literals
     * in the text it generated for it, {@code out[outStart, outEnd)}, by the rule of {@link #appendCosmosNamesMapped}: the two texts
     * agree up to the opening quote of the literal (one not glued to a name) and differ inside it. The names of the two texts are
     * not compared, only that each has one where the other has one (the builder converts and qualifies the names of a sub-query
     * written in a raw expression, keywords included: {@code VALUE} may become {@code value}), and a name whose column the builder
     * writes as a bracket accessor ({@code c["2.5"]}) is taken as rendered so; every other character must be the same. Where the two
     * cannot be read side by side so, nothing is concluded and the sub-query is not rejected.
     *
     * @param propColumnInfoMap the mapping the SQL builder resolved the names through, or {@code null}
     * @throws IllegalArgumentException if a string literal of the sub-query was changed
     */
    private static void checkNoCosmosLiteralChangedInSubQuery(final String in, final int inStart, final int inEnd, final String out, final int outStart,
            final int outEnd, final ImmutableMap<String, ColumnInfo> propColumnInfoMap, final NamingPolicy namingPolicy) throws IllegalArgumentException {
        // WHY: the sub-query is copied from the generated text unread, so a literal the builder changed inside it ("EXISTS(SELECT
        // VALUE t FROM t IN c.tags WHERE ['a]b'] = [t] AND t = 'fooBar baz')" holds 'foo_bar baz' under SNAKE_CASE) must be rejected
        // here, as the same change is outside a sub-query.
        int i = inStart;
        int j = outStart;

        while (i < inEnd && j < outEnd) {
            final char ch = in.charAt(i);

            if (ch == '\'' || ch == '"') {
                final int end = cosmosStringEnd(in, i, inEnd);

                if (out.charAt(j) != ch) {
                    return;
                }

                if (j + end - i > outEnd || !out.regionMatches(j, in, i, end - i)) {
                    if (!opensCosmosLiteral(in, i, inStart)) {
                        return;
                    }

                    throw cosmosLiteralChanged(in.substring(i, end), out.substring(j, cosmosStringEnd(out, j, outEnd)));
                }

                j += end - i;
                i = end;
            } else if (i + 1 < inEnd && (ch == '-' && in.charAt(i + 1) == '-' || ch == '/' && in.charAt(i + 1) == '*')) {
                final int end = cosmosCommentEnd(in, i, inEnd);

                if (j + end - i > outEnd || !out.regionMatches(j, in, i, end - i)) {
                    return;
                }

                j += end - i;
                i = end;
            } else if (ch != '.' && isSqlNameChar(ch)) {
                // a name, keyword or number, which the builder may have rendered otherwise
                int wordEnd = i + 1;

                while (wordEnd < inEnd && isSqlNameChar(in.charAt(wordEnd))) {
                    wordEnd++;
                }

                // WHY: the builder writes the column of some properties as a bracket accessor itself (a number-like @Column(name = "2.5"),
                // or a stored name written as @Column(name = "c[\"geo.city\"]")). Its quoted part is no literal of the query as written,
                // so the accessor is passed as a whole, as the name it renders.
                final String accessor = isSqlNameStart(in, i) && (i == inStart || in.charAt(i - 1) != '@' && in.charAt(i - 1) != '.')
                        ? renderedBracketAccessor(in.substring(i, wordEnd), propColumnInfoMap, namingPolicy)
                        : null;

                if (accessor != null && out.startsWith(accessor, j) && j + accessor.length() <= outEnd) {
                    i = wordEnd;
                    j += accessor.length();
                    continue;
                }

                if (out.charAt(j) == '.' || !isSqlNameChar(out.charAt(j))) {
                    return;
                }

                i = wordEnd;

                while (j < outEnd && isSqlNameChar(out.charAt(j))) {
                    j++;
                }
            } else {
                if (out.charAt(j) != ch) {
                    return;
                }

                i++;
                j++;
            }
        }
    }

    /**
     * What the SQL builder renders for {@code word} ({@link CosmosSqlBuilder#renderedName}) if that is a bracket accessor
     * ({@code c["2.5"]}, a {@code @Column(name = "c[\"geo.city\"]")} name), else {@code null}, also for a word the builder rejects.
     */
    private static String renderedBracketAccessor(final String word, final ImmutableMap<String, ColumnInfo> propColumnInfoMap,
            final NamingPolicy namingPolicy) {
        if (propColumnInfoMap == null) {
            return null;
        }

        try {
            final String rendered = CosmosSqlBuilder.renderedName(propColumnInfoMap, word, namingPolicy);

            return rendered.indexOf('[') >= 0 ? rendered : null;
        } catch (final IllegalArgumentException e) {
            return null; // a path through a collection or an array of beans: the builder rejected the query itself
        }
    }

    /**
     * The rejection of the first string literal of {@code expr}, a raw expression, that is not the same in {@code rendered}, what the
     * SQL builder makes of the expression without mapping a name, after an array literal that the builder ends elsewhere than Cosmos
     * DB does ({@link #isCopiedBeyondCosmosArray}); {@code null} if there is none up to the first quote glued to a name, which can be
     * part of a column name ({@code o'clock}).
     */
    private static IllegalArgumentException changedCosmosLiteral(final String expr, final String rendered) {
        // WHY compared here too: the two texts that appendCosmosNamesMapped reads side by side both come from the SQL builder, which
        // takes the quotes after such an array literal the other way round and so cleans up the inside of the literals after it. In
        // "['a]b', 'x  y'] = tags" it makes one space of the two in 'x  y', in both texts.
        final int len = expr.length();
        boolean misread = false;
        int j = 0;

        for (int i = 0; i < len; i++) {
            final char ch = expr.charAt(i);

            if (ch == '\'' || ch == '"') {
                if (!opensCosmosLiteral(expr, i, 0)) {
                    return null;
                }

                final int end = cosmosStringEnd(expr, i, len);
                final int renderedLength = rendered.length();

                while (j < renderedLength && rendered.charAt(j) != '\'' && rendered.charAt(j) != '"') {
                    j = startsCosmosComment(rendered, j) ? cosmosCommentEnd(rendered, j, renderedLength) : j + 1;
                }

                if (!rendered.regionMatches(j, expr, i, end - i)) {
                    return misread
                            ? cosmosLiteralChanged(expr.substring(i, end),
                                    j < renderedLength ? rendered.substring(j, cosmosStringEnd(rendered, j, renderedLength)) : "a part of a comment")
                            : null;
                }

                j += end - i;
                i = end - 1;
            } else if (startsCosmosComment(expr, i)) {
                i = cosmosCommentEnd(expr, i, len) - 1;
            } else if (ch == '[' && !misread) {
                misread = (i == 0 || !isSqlSubscriptGlueChar(expr.charAt(i - 1))) && isCopiedBeyondCosmosArray(expr, i, len);
            }
        }

        return null;
    }

    /**
     * Whether the quote at {@code quoteIndex} of {@code text} opens a string literal: it is not glued to a name, of which it would be
     * a part (a column {@code o'clock}), or only to a keyword an operand can follow ({@code LIKE'a%'}, {@code ESCAPE'!'}).
     *
     * @param start where the text to read starts
     */
    private static boolean opensCosmosLiteral(final String text, final int quoteIndex, final int start) {
        int wordStart = quoteIndex;

        while (wordStart > start && isSqlNameChar(text.charAt(wordStart - 1))) {
            wordStart--;
        }

        return wordStart == quoteIndex || COSMOS_KEYWORDS_BEFORE_OPERAND.contains(text.substring(wordStart, quoteIndex).toUpperCase(Locale.ROOT));
    }

    private static boolean startsCosmosComment(final String text, final int index) {
        return text.startsWith("--", index) || text.startsWith("/*", index);
    }

    /** The rejection of a string literal of a raw expression that the SQL builder changed ({@link #appendCosmosNamesMapped}). */
    private static IllegalArgumentException cosmosLiteralChanged(final String written, final String generated) {
        return new IllegalArgumentException("Cannot send the string literal " + written + ": the SQL builder changed it to " + generated
                + ", because it read the text before it differently from Cosmos DB (it ends an array literal at the first ']', also at one inside a"
                + " string literal). Supply the string values of this expression through value conditions such as Filters.eq, which send them as"
                + " parameters, or keep the array literal in a Filters.expr or selection of its own");
    }

    /**
     * Whether the SQL builder copies more than the array literal opening at {@code openIndex} (a {@code [} that is not glued to a
     * name): its bracket-quoted reading ends elsewhere than the literal does for Cosmos DB, with its comments read as comments or as
     * text, or nowhere.
     */
    private static boolean isCopiedBeyondCosmosArray(final String text, final int openIndex, final int end) {
        final int bracketQuotedEnd = sqlBracketQuotedEnd(text, openIndex, end);

        // WHY nowhere is answered at once: without a closing ']' the builder copies the rest of the expression, and comparing the
        // two ends takes two scans to the end of the text for this '[' and again for every later one, quadratic in the number of
        // brackets ("[ [ [ ..."). The caller asks once more only after a literal both readings end at the same ']'.
        // WHY a second reading that skips comments: the builder copies a comment inside the brackets, and an apostrophe in it hides the
        // string literal after it from the first reading, which then ends at the builder's ']' too ("[flag /* it's */, 'a]b'] = tags").
        return bracketQuotedEnd < 0 || bracketQuotedEnd != cosmosArrayEnd(text, openIndex, end)
                || bracketQuotedEnd != closingDelimiter(text, openIndex, end, '[', ']', true);
    }

    /** The number of items of the select list {@code query[start, end)}: one more than its commas outside quotes, parentheses, brackets and braces. */
    private static int countTopLevelSqlItems(final String query, final int start, final int end) {
        int count = 1;
        int comma = findTopLevelToken(query, start, end, ",", false);

        while (comma >= 0) {
            count++;
            comma = findTopLevelToken(query, comma + 1, end, ",", false);
        }

        return count;
    }

    /**
     * Gives the selection {@code out[start, end)}, which the SQL builder emitted as selected and without an alias and whose mapped
     * text is {@code sb[mappedStart, ...)}, the alias the builder gives a selection it converts: {@code AS "text as selected"}
     * (stripped, a quote doubled), which keys its member of the VALUE object. A selection that holds an inline alias
     * ({@code [a] AS x}) cannot be a member of that object: it is put back as generated, and {@link #toCosmosProjection} rejects it.
     */
    private static void keySelectionByItsText(final StringBuilder sb, final int mappedStart, final String out, final int start, final int end) {
        if (lastIndexOfTopLevelAs(out, start, end) >= 0) {
            sb.setLength(mappedStart);
            sb.append(out, start, end);
        } else {
            sb.append(" AS \"").append(out.substring(start, end).strip().replace("\"", "\"\"")).append('"');
        }
    }

    // A generated alias doubles quotes and treats backslashes literally. Cosmos strings allow backslash escapes too.
    private static int quotedTokenEnd(final String text, final int start, final int end) {
        return opensSqlQuotedAlias(text, start) ? sqlQuotedIdentifierEnd(text, start, end) : cosmosStringEnd(text, start, end);
    }

    /** The index after the quoted SQL identifier (a quote in it is doubled) that opens at {@code quoteIndex}, or {@code end}. */
    private static int sqlQuotedIdentifierEnd(final String text, final int quoteIndex, final int end) {
        for (int i = quoteIndex + 1; i < end; i++) {
            if (text.charAt(i) == '"') {
                if (i + 1 < end && text.charAt(i + 1) == '"') {
                    i++;
                } else {
                    return i + 1;
                }
            }
        }

        return end;
    }

    // Follow the path only while it selects literal keys. For {"a": {"b": profile}}.a.b.firstName,
    // "a" and "b" are keys but "firstName" is a member of the stored profile.
    private static int cosmosLiteralKeyEnd(final String text, int opening, final int closing, final int end) {
        int keyEnd = closing + 1;
        int dot = skipCosmosWhitespaceAndComments(text, keyEnd);
        while (dot < end && text.charAt(dot) == '.') {
            final int key = skipCosmosWhitespaceAndComments(text, dot + 1);
            if (key >= end || !isCosmosNameStart(text, key)) {
                break;
            }
            keyEnd = skipCosmosName(text, key);
            dot = skipCosmosWhitespaceAndComments(text, keyEnd);
            if (dot >= end || text.charAt(dot) != '.') {
                break;
            }
            opening = nestedCosmosObject(text, opening, closing, key, keyEnd);
            if (opening < 0) {
                break;
            }
        }
        return keyEnd;
    }

    // Search direct keys only. Skip strings and balanced expressions in unrelated values,
    // so a comma in a function call or a key in a sibling object cannot change the path.
    private static int nestedCosmosObject(final String text, final int opening, final int closing, final int key, final int keyEnd) {
        int i = skipCosmosWhitespaceAndComments(text, opening + 1);
        while (i < closing && text.charAt(i) != '}') {
            final boolean quoted = text.charAt(i) == '"' || text.charAt(i) == '\'';
            final int end = quoted ? cosmosStringEnd(text, i, closing) : skipCosmosName(text, i);
            final int colon = skipCosmosWhitespaceAndComments(text, end);
            if (colon >= closing || text.charAt(colon) != ':') {
                return -1;
            }
            final int name = quoted ? i + 1 : i;
            final int length = (quoted ? end - 1 : end) - name;
            i = skipCosmosWhitespaceAndComments(text, colon + 1);
            if (length == keyEnd - key && text.regionMatches(name, text, key, length)) {
                return cosmosObjectLiteralValue(text, i, closing);
            }
            while (i < closing && text.charAt(i) != ',' && text.charAt(i) != '}') {
                final char ch = text.charAt(i);
                if (ch == '"' || ch == '\'') {
                    i = cosmosStringEnd(text, i, closing);
                } else if (ch == '(' || ch == '[' || ch == '{') {
                    final int close = closingDelimiter(text, i, closing, ch, ch == '(' ? ')' : ch == '[' ? ']' : '}', true);
                    if (close < 0) {
                        return -1;
                    }
                    i = close + 1;
                } else {
                    i++;
                }
                i = skipCosmosWhitespaceAndComments(text, i);
            }
            if (i < closing && text.charAt(i) == ',') {
                i = skipCosmosWhitespaceAndComments(text, i + 1);
            }
        }
        return -1;
    }

    /**
     * The index of the <code>{</code> of the object literal that the member value starting at {@code start} is, also in parentheses
     * ({@code ({"a": id})}), or {@code -1} if it is none; {@code end} is where an enclosing literal closes.
     */
    private static int cosmosObjectLiteralValue(final String text, final int start, final int end) {
        int opening = start;
        int parentheses = 0;

        while (opening < end && text.charAt(opening) == '(') {
            parentheses++;
            opening = skipCosmosWhitespaceAndComments(text, opening + 1);
        }

        if (opening >= end || text.charAt(opening) != '{') {
            return -1;
        }

        final int close = closingDelimiter(text, opening, end, '{', '}', true);

        if (close < 0) {
            return -1;
        }

        // WHY the text after the literal: the value of {"a": x}.a is what x holds, whose members are no keys of a literal.
        int next = skipCosmosWhitespaceAndComments(text, close + 1);

        while (parentheses > 0 && next < end && text.charAt(next) == ')') {
            parentheses--;
            next = skipCosmosWhitespaceAndComments(text, next + 1);
        }

        return parentheses == 0 && (next >= end || text.charAt(next) != '.' && text.charAt(next) != '[') ? opening : -1;
    }

    // The SQL builder may group several dotted members into one word, including a trailing dot.
    private static String renderCosmosLiteralMember(final String word, final int keyEnd, final NamingPolicy namingPolicy) {
        final int suffix = Math.max(0, keyEnd + 1);
        return suffix >= word.length() ? word : word.substring(0, suffix) + CosmosSqlBuilder.renderedName(null, word.substring(suffix), namingPolicy);
    }

    /** The index after the Cosmos DB string literal (backslash escapes, doubled quotes) that opens at {@code quoteIndex}, or {@code end}. */
    private static int cosmosStringEnd(final String text, final int quoteIndex, final int end) {
        final char quote = text.charAt(quoteIndex);

        for (int i = quoteIndex + 1; i < end; i++) {
            final char ch = text.charAt(i);

            if (ch == '\\' && i + 1 < end) {
                i++;
            } else if (ch == quote) {
                if (i + 1 < end && text.charAt(i + 1) == quote) {
                    i++;
                } else {
                    return i + 1;
                }
            }
        }

        return end;
    }

    /**
     * The end of the comment that starts at {@code start}, as {@link #rewriteCosmosColumnNames} removes it: a {@code --} comment up to
     * (not including) the next line feed or carriage return, a block comment up to and including its <code>*&#47;</code>, or
     * {@code end}.
     */
    private static int cosmosCommentEnd(final String text, final int start, final int end) {
        if (text.charAt(start) == '-') {
            int i = start + 2;

            while (i < end && text.charAt(i) != '\n' && text.charAt(i) != '\r') {
                i++;
            }

            return i;
        }

        final int close = text.indexOf("*/", start + 2);

        return close < 0 || close + 2 > end ? end : close + 2;
    }

    /**
     * The index after the {@code )} that closes the {@code (} at {@code openIndex}, outside string literals and comments (as
     * {@link #appendCosmosNamesMapped} skips them), or {@code end}.
     */
    private static int cosmosSubQueryEnd(final String text, final int openIndex, final int end) {
        final int close = closingDelimiter(text, openIndex, end, '(', ')', true);
        return close < 0 ? end : close + 1;
    }

    /** The index after the {@code )} that closes the {@code (} at {@code openIndex}, outside string literals, or {@code end}. */
    private static int cosmosParenthesisEnd(final String text, final int openIndex, final int end) {
        final int close = closingDelimiter(text, openIndex, end, '(', ')', false);
        return close < 0 ? end : close + 1;
    }

    /**
     * The index of the {@code ]} that closes the array literal opening at {@code openIndex} as Cosmos DB reads it (brackets nest,
     * string literals are skipped), or {@code -1}.
     */
    private static int cosmosArrayEnd(final String text, final int openIndex, final int end) {
        return closingDelimiter(text, openIndex, end, '[', ']', false);
    }

    /**
     * Whether the brackets that open at {@code openIndex} are neither empty nor hold a {@code ,} between two elements. Nesting deeper
     * than any real expression is not followed, so that a long run of {@code NOT [} is read in linear time.
     */
    private static boolean holdsOneCosmosElement(final String text, final int openIndex) {
        final int len = text.length();
        final int first = skipCosmosWhitespace(text, openIndex + 1);

        if (first < len && text.charAt(first) == ']') {
            return false;
        }

        int depth = 1;

        for (int i = first; i < len && depth <= 100; i++) {
            final char ch = text.charAt(i);

            if (ch == '\'' || ch == '"') {
                i = cosmosStringEnd(text, i, len) - 1;
            } else if (ch == '[' || ch == '(' || ch == '{') {
                depth++;
            } else if ((ch == ']' || ch == ')' || ch == '}') && --depth == 0) {
                return true;
            } else if (ch == ',' && depth == 1) {
                return false;
            }
        }

        return true;
    }

    private static int closingDelimiter(final String text, final int openIndex, final int end, final char open, final char close, final boolean skipComments) {
        int depth = 0;

        for (int i = openIndex; i < end; i++) {
            final char ch = text.charAt(i);

            if (ch == '\'' || ch == '"') {
                i = cosmosStringEnd(text, i, end) - 1;
            } else if (skipComments && i + 1 < end && (ch == '-' && text.charAt(i + 1) == '-' || ch == '/' && text.charAt(i + 1) == '*')) {
                i = cosmosCommentEnd(text, i, end) - 1;
            } else if (ch == open) {
                depth++;
            } else if (ch == close && --depth == 0) {
                return i;
            }
        }

        return -1;
    }

    /**
     * The index of the {@code ]} that closes the {@code [} at {@code openIndex} read as a bracket-quoted SQL identifier, as the SQL
     * builder reads a {@code [} that is not glued to a name: the first {@code ]} that is not doubled, whatever is before it, or
     * {@code -1}.
     */
    private static int sqlBracketQuotedEnd(final String text, final int openIndex, final int end) {
        for (int i = openIndex + 1; i < end; i++) {
            if (text.charAt(i) == ']') {
                if (i + 1 < end && text.charAt(i + 1) == ']') {
                    i++;
                } else {
                    return i;
                }
            }
        }

        return -1;
    }

    /** Whether the name before {@code index} of {@code text} starts an object member: only whitespace is between it and a <code>{</code> or {@code ,}. */
    private static boolean isAtCosmosObjectMemberStart(final String text, final int index, final int start) {
        int previous = index - 1;

        while (previous >= start && Character.isWhitespace(text.charAt(previous))) {
            previous--;
        }

        return previous >= start && (text.charAt(previous) == '{' || text.charAt(previous) == ',');
    }

    /**
     * The end of the name that starts at {@code start} of {@code text}, as the SQL builder reads the name of a raw expression:
     * letters, digits, {@code _}, {@code $} (not before <code>{</code>) and the dots of a path ({@code c.firstName},
     * {@code homeAddress.city}; not a dot before a quoted or bracketed part).
     */
    private static int sqlNameEnd(final String text, final int start, final int end) {
        int i = start + 1;

        while (i < end) {
            final char ch = text.charAt(i);

            if (ch == '.' || ch == '$') {
                final char following = i + 1 < end ? text.charAt(i + 1) : 0;

                if (ch == '.' ? following == '"' || following == '`' || following == '[' : following == '{') {
                    break;
                }
            } else if (!isSqlNameChar(ch)) {
                break;
            }

            i++;
        }

        return i;
    }

    /** A character of a name of a raw expression, or a dot or {@code $} that continues one, as the SQL builder reads it. */
    private static boolean isSqlNameChar(final char ch) {
        return ch < 128 ? ch == '_' || ch == '.' || ch == '$' || ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9'
                : Character.isUnicodeIdentifierPart(ch) || Character.isSurrogate(ch);
    }

    /**
     * The first character of a name the SQL builder converts, matching {@code QueryUtil.isRawIdentifierStart}:
     * an ASCII letter or underscore, or a non-ASCII Unicode identifier start code point.
     */
    private static boolean isSqlNameStart(final CharSequence text, final int index) {
        final char ch = text.charAt(index);
        return ch < 128 ? ch == '_' || ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z'
                : Character.isUnicodeIdentifierStart(Character.codePointAt(text, index));
    }

    /**
     * A character after which the SQL builder reads a {@code [} as a subscript glued to a name, not as a bracket-quoted identifier:
     * any letter or digit (also a non-ASCII one), {@code _} or {@code $}, as its tokenizer reads it. Whether the builder converts the
     * names inside such a subscript is another rule, which depends on the whole word ({@link #isSubscriptOfConvertedSqlName}).
     */
    private static boolean isSqlSubscriptGlueChar(final char ch) {
        return ch == '_' || ch == '$' || Character.isLetterOrDigit(ch);
    }

    /**
     * Rejects a selection that the SQL builder renders through a bean-typed (sub-entity) property's table name: such a property
     * selected by itself ({@code homeAddress}, which the builder expands into the sub-entity's columns {@code address.city},
     * {@code address.zip}), or a selected text holding, anywhere, a path the builder maps through one ({@code homeAddress.city},
     * {@code UPPER(homeAddress.city)}, {@code flag ? homeAddress.city : id}, {@code c.homeAddress.city},
     * {@code [homeAddress.city]}), which it renders as {@code address.city}. Qualified like every other projection expression, that
     * is {@code c.address.city}, which silently yields no value, so the selection is refused before any query is built.
     *
     * <p>A path is matched the way the SQL builder maps it: a dotted name, not quoted, not after a {@code .} or {@code @} and not
     * followed by {@code (}, optionally after the item alias ({@code c.}), that is exactly (case-sensitively, without
     * {@code @JsonXmlField} aliases) a column path of a sub-entity property, that is a path to one of the sub-entity's own columns
     * at any depth the builder expands. Other names, including indexed members and paths ending at a bean, follow the
     * ordinary document mapping. A sub-entity property selected by itself is matched case-insensitively and by alias.</p>
     *
     * <p>A selected text holding a path through a collection or an array of beans, matched the same way, is rejected too, and
     * this is tested first, so that such a path gets the message that is true of it whether or not the builder also maps it
     * through a sub-entity's table: {@code homes.city} on {@code List<Address> homes}; on {@code Address[] homes} (an array is an
     * ordinary property to the SQL builder, which would send the path as written, {@code c.homes.city}, and that yields no value
     * either); and a path through a collection that the builder's mapping does not enumerate (in a cycle of classes, below an
     * array). Which paths these are is decided by the same test as for a condition
     * ({@code CosmosSqlBuilder.Mapping.isArrayPath}).</p>
     *
     * @param cosmosMapping the Cosmos mapping of {@code targetClass} under {@code namingPolicy}
     * @throws IllegalArgumentException if a selected name is such a selection
     */
    private static void checkNoSubEntitySelection(final Class<?> targetClass, final Collection<String> selectPropNames, final NamingPolicy namingPolicy,
            final CosmosSqlBuilder.Mapping cosmosMapping) throws IllegalArgumentException {
        // WHY: qualified, such a selection would silently return nothing, so the failure is loud and names a workaround. A condition on
        // such a path is mapped to the document path instead (CosmosSqlBuilder). A selection cannot be: the whole property is expanded
        // by the builder's select list, and a selected path would be keyed by its text ("homeAddress.city"), which no property of the
        // entity reads back.
        if (N.isEmpty(selectPropNames) || Map.class.isAssignableFrom(targetClass) || !Beans.isBeanClass(targetClass)) {
            return;
        }

        final BeanInfo beanInfo = ParserUtil.getBeanInfo(targetClass);
        Map<String, String> propColumnNames = null;

        for (final String selectPropName : selectPropNames) {
            if (selectPropName == null) {
                continue; // rejected by the SQL builder
            }

            final String name = selectPropName.strip();
            final PropInfo propInfo = name.isEmpty() ? null : beanInfo.getPropInfo(name);
            String root = propInfo != null && propInfo.isSubEntity ? propInfo.name : null;

            // A selection that starts with '[' (an array literal) or a dot (a number, ".5 + homeAddress.city") is checked like any
            // other: its names are mapped like any other name, so a path in it is rendered, or has no value, exactly as elsewhere.
            if (root == null && cosmosMapping.arrayPathMap() != null && name.indexOf('.') >= 0) {
                // WHY here: the builder's lookup of the selected path would throw the rejection worded for a condition.
                // WHY before the sub-entity test: a path through a collection of beans can also be a path the builder maps through a
                // sub-entity's table. The advice of that message (@Column on the collection) would make the builder send the path as
                // written, c.homes.city, the silent no-value projection this check exists to prevent.
                final String arrayPath = findMappedPath(name, cosmosMapping::isArrayPath);

                if (arrayPath != null) {
                    throw CosmosSqlBuilder.arrayPathRejection(targetClass, arrayPath, namingPolicy, selectPropName);
                }
            }

            if (root == null && N.notEmpty(beanInfo.subEntityPropNameList) && name.indexOf('.') >= 0) {
                if (propColumnNames == null) {
                    propColumnNames = QueryUtil.propToColumnNameMap(targetClass, namingPolicy);
                }

                root = findSubEntityPathRoot(name, propColumnNames, cosmosMapping);
            }

            if (root != null) {
                throw new IllegalArgumentException("Cannot select '" + selectPropName + "': property '" + root + "' of " + targetClass.getSimpleName()
                        + " is a bean-typed (sub-entity) property, which the SQL builder renders through the sub-entity class's table name, so"
                        + " the projection would silently yield no value. "
                        + cosmosSubEntityRemedy(beanInfo.getPropInfo(root), root, "select the path", cosmosSubEntityAccessor(beanInfo, root, namingPolicy)));
            }
        }
    }

    /**
     * Rejects a condition on a whole bean-typed (sub-entity) property ({@code Filters.isNull("homeAddress")},
     * {@code Filters.eq("homes", x)}), anywhere in the condition tree outside a subquery. The SQL builder expands such a property into
     * the sub-entity's column list ({@code c.address.city, IS_NULL(c.address.zip)}), which Cosmos DB rejects as a syntax error only
     * once the query is sent. The property is matched like the builder's property lookup, as a sub-entity property selected by
     * itself is in {@link #checkNoSubEntitySelection}; a path through such a property ({@code homeAddress.city}) and a raw expression
     * are not checked here: {@link CosmosSqlBuilder} maps such a path to the document path, or rejects it when it runs through a
     * collection or an array of beans.
     *
     * @throws IllegalArgumentException if the condition names such a property
     */
    private static void checkNoSubEntityCondition(final Class<?> targetClass, final Condition whereClause, final NamingPolicy namingPolicy)
            throws IllegalArgumentException {
        if (whereClause == null || Map.class.isAssignableFrom(targetClass) || !Beans.isBeanClass(targetClass)) {
            return;
        }

        final BeanInfo beanInfo = ParserUtil.getBeanInfo(targetClass);

        if (N.notEmpty(beanInfo.subEntityPropNameList)) {
            checkNoSubEntityCondition(targetClass, beanInfo, whereClause, namingPolicy);
        }
    }

    private static void checkNoSubEntityCondition(final Class<?> targetClass, final BeanInfo beanInfo, final Condition condition,
            final NamingPolicy namingPolicy) throws IllegalArgumentException {
        if (condition instanceof Junction junction) {
            for (final Condition element : junction.conditions()) {
                checkNoSubEntityCondition(targetClass, beanInfo, element, namingPolicy);
            }
        } else if (condition instanceof ComposableCell cell) {
            if (!(cell.condition() instanceof SubQuery)) {
                checkNoSubEntityCondition(targetClass, beanInfo, cell.condition(), namingPolicy);
            }
        } else if (condition instanceof Cell cell) {
            if (!(cell.condition() instanceof SubQuery)) {
                checkNoSubEntityCondition(targetClass, beanInfo, cell.condition(), namingPolicy);
            }
        } else if (condition instanceof Binary binary) {
            checkNoSubEntityConditionProperty(targetClass, beanInfo, binary.propName(), namingPolicy);
        } else if (condition instanceof AbstractBetween between) {
            checkNoSubEntityConditionProperty(targetClass, beanInfo, between.propName(), namingPolicy);
        } else if (condition instanceof AbstractIn in) {
            for (final String propName : in.propNames()) {
                checkNoSubEntityConditionProperty(targetClass, beanInfo, propName, namingPolicy);
            }
        } else if (condition instanceof AbstractInSubQuery inSubQuery) {
            for (final String propName : inSubQuery.propNames()) {
                checkNoSubEntityConditionProperty(targetClass, beanInfo, propName, namingPolicy);
            }
        }
    }

    private static void checkNoSubEntityConditionProperty(final Class<?> targetClass, final BeanInfo beanInfo, final String propName,
            final NamingPolicy namingPolicy) throws IllegalArgumentException {
        final PropInfo propInfo = N.isEmpty(propName) ? null : beanInfo.getPropInfo(propName);

        if (propInfo != null && propInfo.isSubEntity) {
            // the example is Java source: the accessor's quotes and escapes are written as a string literal has them
            final String accessor = cosmosSubEntityAccessor(beanInfo, propInfo.name, namingPolicy).replace("\\", "\\\\").replace("\"", "\\\"");

            throw new IllegalArgumentException("Cannot use '" + propName + "' in a condition: property '" + propInfo.name + "' of "
                    + targetClass.getSimpleName() + " is a bean-typed (sub-entity) property, which the SQL builder expands into the sub-entity"
                    + " class's column list, a condition Cosmos DB rejects. "
                    + cosmosSubEntityRemedy(propInfo, propInfo.name, "write the condition", "Filters.expr(\"IS_NULL(" + accessor + ")\")"));
        }
    }

    /**
     * The bracket accessor of the sub-entity property {@code propName} under its stored name, which a rejection names as the workaround
     * ({@code c["home_address"]} for {@code homeAddress} under {@link NamingPolicy#SNAKE_CASE}).
     */
    private static String cosmosSubEntityAccessor(final BeanInfo beanInfo, final String propName, final NamingPolicy namingPolicy) {
        // WHY the stored name: a bracket accessor is sent as written, so with the Java name it would read a member no document has.
        final StringBuilder sb = new StringBuilder(propName.length() + 8).append(COSMOS_ALIAS);
        CosmosSqlBuilder.appendCosmosMemberPath(sb, beanInfo, propName, namingPolicy, true);

        return sb.toString();
    }

    /**
     * The workaround named in a sub-entity rejection: {@code @Column} (without a name) maps such a property as an ordinary one, except
     * when it is {@code @NonColumn}, which the SQL builder still expands (and {@code @Column} does not override), so only the bracket
     * accessor is named then.
     */
    private static String cosmosSubEntityRemedy(final PropInfo propInfo, final String propName, final String action, final String example) {
        if (propInfo != null && propInfo.isAnnotationPresent(NonColumn.class)) {
            return "'" + propName + "' is @NonColumn, which does not stop that, so " + action + " with the bracket accessor, for example " + example;
        }

        return "Annotate '" + propName + "' with @Column (without a name) to map it as an ordinary property, or " + action
                + " with the bracket accessor, for example " + example;
    }

    /**
     * Returns the root of the first unquoted dotted path that the builder expands through a sub-entity table.
     * The Cosmos mapping omits the builder's guesses about collection elements. A name after {@code .} or
     * {@code @} or followed by {@code (} is left alone. A leading item alias ({@code c.homeAddress.city}) is dropped.
     */
    private static String findSubEntityPathRoot(final String text, final Map<String, String> propColumnNames, final CosmosSqlBuilder.Mapping mapping) {
        final String path = findMappedPath(text, name -> propColumnNames.containsKey(name) && (mapping.map() == null || mapping.map().containsKey(name)));

        return path == null ? null : path.substring(0, path.indexOf('.'));
    }

    /**
     * Returns the first unquoted dotted name in {@code text}, without a leading item alias ({@code c.}), that
     * {@code isPath} accepts, or {@code null}; a name is read as {@link #findSubEntityPathRoot} describes.
     */
    private static String findMappedPath(final String text, final java.util.function.Predicate<String> isPath) {
        final int len = text.length();
        char quote = 0;

        for (int i = 0; i < len; i++) {
            final char ch = text.charAt(i);

            if (quote != 0) {
                if (ch == '\\' && i + 1 < len) {
                    i++;
                } else if (ch == quote && i + 1 < len && text.charAt(i + 1) == quote) {
                    i++;
                } else if (ch == quote) {
                    quote = 0;
                }
            } else if (ch == '\'' || ch == '"') {
                quote = ch;
            } else if (isCosmosNameStart(text, i)) {
                final int start = i;

                // scan the dotted name: name segments joined by a '.' directly followed by another name
                while (++i < len && (isCosmosNamePart(text, i) || text.charAt(i) == '.' && i + 1 < len && isCosmosNameStart(text, i + 1))) {
                    // continue
                }

                final char previous = start == 0 ? 0 : text.charAt(start - 1);

                if (previous != '.' && previous != '@' && (start == 0 || !isCosmosNamePart(text, start - 1)) && (i >= len || text.charAt(i) != '(')) {
                    final String word = text.substring(start, i);
                    final String path = word.startsWith(COSMOS_ALIAS + ".") ? word.substring(COSMOS_ALIAS.length() + 1) : word;

                    if (path.indexOf('.') > 0 && isPath.test(path)) {
                        return path;
                    }
                }

                i--;
            }
        }

        return null;
    }

    /**
     * Writes each mapped column name ({@code @Column}) of {@code targetClass} that is not a Cosmos DB property path
     * ({@link #isCosmosPathExpression}), such as {@code a b}, {@code first-name} or {@code o'clock}, with the bracket accessor
     * ({@code c["a b"]}), and drops a {@code @Table} name holding a quote from the FROM clause ({@code FROM c}). A column name that is
     * a path ({@code address.city}, {@code c["first name"]}) is an expression the user wrote for Cosmos DB and stays as written.
     *
     * <p>The SQL builder emits such a column name verbatim, bare or, when it is shaped like one SQL identifier, after the alias
     * ({@code c.first-name}), which Cosmos DB reads as arithmetic ({@code c.first-c.name}) or a syntax error ({@code c.a c.b}), and a
     * quote in it ({@code o'clock}, {@code @Table(name = "o'neil")}) opens a string literal that swallows the rest of the query. Only
     * text outside string literals is rewritten, and only a whole name: not one directly after {@code .}, {@code @} or a name
     * character, or directly followed by {@code .} or a name character, which is part of a longer path or name. A raw expression that
     * spells such a column name ({@code Filters.expr("first-name = 'x'")}) is read as that column too, provided the naming policy
     * keeps its spelling ({@link NamingPolicy#SCREAMING_SNAKE_CASE} makes it {@code FIRST-NAME}, which is arithmetic). A column name
     * that is a number the SQL builder writes after the alias ({@code 2023}, {@code -1}; see {@link #isAliasQualifiedCosmosNumber}) is
     * rewritten only there ({@code c.2023}): a bare occurrence ({@code year = 2023}) is the number. Any other numeric name
     * ({@code 1.5}), which the builder would write bare, is not rewritten here at all: {@link CosmosSqlBuilder} maps its property to
     * the bracket accessor, so the number in the generated text is always one the user wrote. The column names rewritten are those of
     * {@link #nonPathCosmosColumnNames}.</p>
     *
     * <p>The same pass removes the comments of the query, which only raw sub-query text can still hold (the SQL builder removes them
     * from {@code Filters.expr} text and rejects them in selections): outside string literals and the SQL builder's quoted aliases,
     * and outside a column name or FROM source the builder emitted verbatim ({@code c.a--b} for {@code @Column(name = "a--b")}), each
     * {@code --} comment up to (not including) the next line feed or carriage return or the end of the text, and each
     * {@code /* *}{@code /} comment (not nested) up to and including the next <code>*&#47;</code> or the end of the text, as
     * abacus-query's ParsedSql reads them, is replaced with one space. WHY: every later rewrite (placeholders, ternaries, IS tests,
     * reserved names, qualification, projection) would otherwise have to skip comments itself, or count a {@code ?} in one as a
     * placeholder and take a quote in one ({@code -- don't}) for the start of a string literal.</p>
     *
     * @param columnNames the column names and the FROM source of the queried class ({@link CosmosSqlBuilder#columnNames})
     */
    private static SP toCosmosColumnNames(final SP sp, final CosmosSqlBuilder.ColumnNames columnNames) {
        final String query = sp.query();
        final boolean hasComment = query.indexOf("--") >= 0 || query.indexOf("/*") >= 0;

        if (columnNames.names() == null && !columnNames.dropFromSource() && !hasComment) {
            return sp;
        }

        return new SP(rewriteCosmosColumnNames(query, columnNames.names(), columnNames.fromClause(), columnNames.dropFromSource(), hasComment),
                sp.parameters());
    }

    /**
     * Returns the mapped column names ({@code @Column}) of {@code targetClass} that are not Cosmos DB property paths
     * ({@link #isCosmosPathExpression}) and are written with the bracket accessor, longest first, or {@code null} if there are none.
     * Computed once per class and naming policy ({@link CosmosSqlBuilder#columnNames}).
     *
     * <p>This includes a column name whose first segment is itself a property ({@code x-1} next to a property {@code x}): the SQL
     * builder renders a condition on or a selection of the column's own property as {@code c.x-1}, which only the column reading
     * keeps correct. A raw expression that spells the same text ({@code Filters.expr("x-1 > 0")}) is then read as that column too,
     * since the generated text cannot tell the two apart; arithmetic on {@code x} is written with spaces ({@code x - 1}). A column
     * name that is a number the builder would write bare ({@code 1.5}, {@code +7}) is left out: {@link CosmosSqlBuilder} renders its
     * property with the bracket accessor, so such a number in the generated text is always a literal.</p>
     */
    private static List<String> nonPathCosmosColumnNames(final Class<?> targetClass, final NamingPolicy namingPolicy) {
        if (Map.class.isAssignableFrom(targetClass) || !Beans.isBeanClass(targetClass)) {
            return null;
        }

        final BeanInfo beanInfo = ParserUtil.getBeanInfo(targetClass);
        Map<String, String> propColumnNames = null;
        List<String> columnNames = null;

        for (final PropInfo propInfo : beanInfo.propInfoList) {
            if (propInfo.columnName.isPresent() && !isCosmosPathExpression(propInfo.columnName.get())) {
                if (propColumnNames == null) {
                    propColumnNames = QueryUtil.propToColumnNameMap(targetClass, namingPolicy);
                }

                // null for a property the SQL builder does not map to a column (@NonColumn, @Transient, ...)
                final String columnName = propColumnNames.get(propInfo.name);

                // A number the builder would write bare (1.5) or a quote-leading column name ('foo', "id") is never in the generated
                // text: CosmosSqlBuilder maps its property to the bracket accessor itself, so numbers, string literals and AS "..."
                // aliases written by the user stay untouched.
                // Keep embedded quotes here too: array literals can contain the physical name verbatim even
                // though the property is already mapped to a bracket accessor before SQL validation.
                if (columnName != null && !isCosmosPathExpression(columnName) && !CosmosSqlBuilder.isLiteralColumnName(columnName)) {
                    // WHY: kept even when its first segment is a property (x-1 next to x): the builder renders eq("y", v) and a
                    // selection of y as c.x-1, which is arithmetic on x unless it is read as the column. The unspaced raw text "x-1"
                    // is read as the column as a consequence (documented; arithmetic is spelled "x - 1").
                    if (columnNames == null) {
                        columnNames = new ArrayList<>();
                    }

                    if (!columnNames.contains(columnName)) {
                        columnNames.add(columnName);
                    }
                }
            }
        }

        if (columnNames != null) {
            // longest first, so a name is never matched by a shorter name it starts with ("a b" before "a b c" would cut it)
            columnNames.sort((a, b) -> Integer.compare(b.length(), a.length()));
        }

        return columnNames;
    }

    /**
     * Writes each of {@code columnNames} (may be {@code null}) that occurs in {@code query} outside string literals as a whole name
     * with the bracket accessor, and keeps ({@code fromClause}) or drops ({@code dropFromSource}) the generated FROM source; see
     * {@link #toCosmosColumnNames}. Also applied to a selected text alone ({@code fromClause} {@code null}) to find the text the SQL
     * builder emitted for it.
     *
     * @param removeComments whether to replace each comment outside string literals, quoted aliases, column names and the FROM source
     *        with one space (see {@link #toCosmosColumnNames})
     */
    private static String rewriteCosmosColumnNames(final String query, final List<String> columnNames, final String fromClause, final boolean dropFromSource,
            final boolean removeComments) {
        final int len = query.length();
        final StringBuilder sb = new StringBuilder(len + 16);
        final String aliasPrefix = COSMOS_ALIAS + ".";
        boolean fromSeen = false;
        int depth = 0;

        for (int i = 0; i < len; i++) {
            final char ch = query.charAt(i);

            if (!fromSeen && depth == 0 && fromClause != null && query.startsWith(fromClause, i)
                    && (i + fromClause.length() == len || query.charAt(i + fromClause.length()) == ' ')) {
                // The generated FROM source: kept as written, or dropped when not a valid Cosmos FROM source (Cosmos DB
                // resolves any FROM source to the queried container, so FROM c is the same query).
                sb.append(dropFromSource ? " FROM " + COSMOS_ALIAS : fromClause);
                i += fromClause.length() - 1;
                fromSeen = true;
                continue;
            }

            // Skip string literals and SQL builder quoted aliases (AS "...") BEFORE column-name matching so a quote-containing
            // @Column name can never rewrite a string literal or an alias.
            if (ch == '\'' || ch == '"') {
                final int end = quotedTokenEnd(query, i, len);
                sb.append(query, i, end);
                i = end - 1;
                continue;
            }

            if (columnNames != null && (i == 0 || !isCosmosNamePart(query, i - 1) && query.charAt(i - 1) != '.' && query.charAt(i - 1) != '@')) {
                final int afterAlias = query.startsWith(aliasPrefix, i) ? i + aliasPrefix.length() : -1;
                String matched = null;
                int matchEnd = -1;

                for (final String columnName : columnNames) {
                    // the alias-qualified form first: "c.first-name" is one column, not the alias before a bare "first-name"
                    if (afterAlias > 0 && isCosmosColumnNameAt(query, afterAlias, columnName)) {
                        matched = columnName;
                        matchEnd = afterAlias + columnName.length();
                        break;
                    } else if (!isAliasQualifiedCosmosNumber(columnName) && isCosmosColumnNameAt(query, i, columnName)) {
                        // WHY: the SQL builder writes a number-like name after the alias (c.2023) for the property, so a bare occurrence in
                        // raw text ("year = 2023", with @Column(name = "2023")) is the number it spells, not the field c["2023"]. A numeric
                        // name it would write bare (1.5) is not among columnNames: CosmosSqlBuilder renders its property as c["1.5"] itself.
                        matched = columnName;
                        matchEnd = i + columnName.length();
                        break;
                    }
                }

                if (matched != null) {
                    sb.append(COSMOS_ALIAS).append("[\"");
                    appendCosmosJsonStringContent(sb, matched, 0, matched.length(), false);
                    sb.append("\"]");
                    i = matchEnd - 1;
                    continue;
                }
            }

            // After the FROM source and the column names, which the SQL builder emits verbatim and which may hold "--" (c.a--b).
            if (removeComments && i + 1 < len && (ch == '-' && query.charAt(i + 1) == '-' || ch == '/' && query.charAt(i + 1) == '*')) {
                sb.append(' ');
                i = cosmosCommentEnd(query, i, len) - 1;
                continue;
            }

            if (ch == '(' || ch == '[' || ch == '{') {
                depth++;
            } else if ((ch == ')' || ch == ']' || ch == '}') && depth > 0) {
                depth--;
            }

            sb.append(ch);
        }

        return sb.toString();
    }

    /** Whether {@code columnName} occurs at {@code index} of {@code query} as a whole name: not directly followed by a name character or {@code .}. */
    private static boolean isCosmosColumnNameAt(final String query, final int index, final String columnName) {
        final int end = index + columnName.length();

        return query.startsWith(columnName, index) && (end == query.length() || !isCosmosNamePart(query, end) && query.charAt(end) != '.');
    }

    /**
     * Whether {@code name} spells a number literal that the SQL builder writes after the alias when it renders a property mapped to it
     * ({@code c.2023}): a {@link #isCosmosNumericLiteral number} holding neither {@code .} nor {@code +} ({@code 2023}, {@code 007},
     * {@code 1e5}, {@code 1e-5}, {@code -1}). The builder would write any other number bare ({@code 1.5}, {@code .5}, {@code 1.},
     * {@code +7}, {@code 1e+5}), the same under every naming policy, which is why {@link CosmosSqlBuilder} maps a property with such
     * a column name itself.
     */
    private static boolean isAliasQualifiedCosmosNumber(final String name) {
        return name.indexOf('.') < 0 && name.indexOf('+') < 0 && isCosmosNumericLiteral(name);
    }

    /**
     * Whether {@code name} as a whole spells a number literal, optionally signed: digits with an optional fraction and exponent
     * ({@code 2023}, {@code 1.5}, {@code 1e3}, {@code -1}) or a fraction alone ({@code .5}).
     */
    private static boolean isCosmosNumericLiteral(final String name) {
        final boolean signed = name.startsWith("-") || name.startsWith("+");

        return cosmosNumberEnd(name, signed ? 1 : 0) == name.length();
    }

    /**
     * The index after the unsigned number that starts at {@code start} of {@code text}: ASCII digits with an optional fraction and
     * exponent, or a fraction alone; or {@code -1} if there are no digits or the exponent has none.
     */
    private static int cosmosNumberEnd(final String text, final int start) {
        final int len = text.length();
        int i = skipAsciiDigits(text, start);
        int digits = i - start;

        if (i < len && text.charAt(i) == '.') {
            final int fractionStart = i + 1;

            i = skipAsciiDigits(text, fractionStart);
            digits += i - fractionStart;
        }

        if (digits == 0) {
            return -1;
        }

        if (i < len && (text.charAt(i) == 'e' || text.charAt(i) == 'E')) {
            i++;

            if (i < len && (text.charAt(i) == '-' || text.charAt(i) == '+')) {
                i++;
            }

            final int exponentStart = i;
            i = skipAsciiDigits(text, exponentStart);

            if (i == exponentStart) {
                return -1;
            }
        }

        return i;
    }

    private static int skipAsciiDigits(final String text, final int start) {
        int i = start;

        while (i < text.length() && text.charAt(i) >= '0' && text.charAt(i) <= '9') {
            i++;
        }

        return i;
    }

    /**
     * Whether {@code name} is a Cosmos DB property path: a name ({@link #isCosmosNameStart} then {@link #isCosmosNamePart}) followed by
     * any number of {@code .name} member accesses and {@code [...]} accessors, such as {@code city}, {@code address.city} or
     * {@code c["first name"]}. Such a {@code @Column} name is an expression the condition rewrite already reads as intended.
     */
    private static boolean isCosmosPathExpression(final String name) {
        final int len = name.length();

        if (len == 0 || !isCosmosNameStart(name, 0)) {
            return false;
        }

        int i = skipCosmosName(name, 0);

        while (i < len) {
            final char ch = name.charAt(i);

            if (ch == '.' && i + 1 < len && isCosmosNameStart(name, i + 1)) {
                i = skipCosmosName(name, i + 1);
            } else if (ch == '[') {
                // Accept a bracket segment only when its interior is a single quoted string literal ("..." / '...')
                // or a non-empty ASCII integer (0, 1, ...), so column names like "latency[ms]" or "latency[in ms]"
                // are not mistaken for Cosmos property paths.
                // Whitespace can separate the brackets from the token, but cannot split an index.
                final int contentStart = skipCosmosWhitespace(name, i + 1);
                if (contentStart >= len) {
                    return false;
                }

                final char first = name.charAt(contentStart);
                final int tokenEnd;

                if (first == '\'' || first == '"') {
                    tokenEnd = cosmosStringEnd(name, contentStart, len);
                } else if (first >= '0' && first <= '9') {
                    tokenEnd = skipAsciiDigits(name, contentStart);
                } else {
                    return false;
                }

                final int close = skipCosmosWhitespace(name, tokenEnd);
                if (close >= len || name.charAt(close) != ']') {
                    return false;
                }
                i = close + 1;
            } else {
                return false;
            }
        }

        return true;
    }

    /** The end of the name that starts at {@code start} of {@code text}. */
    private static int skipCosmosName(final String text, final int start) {
        int i = start + 1;

        while (i < text.length() && isCosmosNamePart(text, i)) {
            i++;
        }

        return i;
    }

    /**
     * Rejects an {@code IS [NOT] NAN}, {@code IS [NOT] INFINITE} or {@code IS [NOT] UNKNOWN} test outside string literals, which the
     * SQL builder renders for {@code Filters.isNaN}, {@code isNotNaN}, {@code isInfinite}, {@code isNotInfinite} (and for
     * {@code Filters.is(x, Filters.expr("UNKNOWN"))}). Cosmos DB has no such test: the keyword would be qualified like a property
     * ({@code c.score IS c.NAN}), a syntax error reported only once the query is sent.
     *
     * @throws IllegalArgumentException if {@code query} holds such a test
     */
    private static void checkNoUnsupportedIsTest(final String query) throws IllegalArgumentException {
        final int len = query.length();

        for (int i = 0; i < len; i++) {
            final char ch = query.charAt(i);

            if (ch == '\'' || ch == '"') {
                i = quotedTokenEnd(query, i, len) - 1;
            } else if (startsCosmosIsTest(query, i)) {
                int next = skipCosmosWhitespace(query, i + "IS".length());

                if (startsWithCosmosKeyword(query, next, "NOT")) {
                    next = skipCosmosWhitespace(query, next + "NOT".length());
                }

                for (final String test : UNSUPPORTED_IS_TESTS) {
                    if (next > i + "IS".length() && startsWithCosmosKeyword(query, next, test)) {
                        final String clause = query.substring(i, next + test.length());

                        throw new IllegalArgumentException("Cosmos DB for NoSQL has no '" + clause + "' test"
                                + ("UNKNOWN".equals(test) ? "; use Filters.isNull or Filters.isNotNull instead"
                                        : " (from Filters.isNaN, isNotNaN, isInfinite or isNotInfinite): a JSON number is never NaN or infinite. To test"
                                                + " whether a value is a number, use Filters.expr(\"IS_NUMBER(x)\") instead"));
                    }
                }
            }
        }
    }

    private static int skipCosmosWhitespace(final CharSequence text, final int start) {
        int i = start;

        while (i < text.length() && Character.isWhitespace(text.charAt(i))) {
            i++;
        }

        return i;
    }

    /**
     * The index of the first character at or after {@code start} of {@code text} that is neither whitespace nor in a comment
     * ({@link #cosmosCommentEnd}), or the length of {@code text}.
     */
    private static int skipCosmosWhitespaceAndComments(final String text, final int start) {
        // WHY: the generated text still holds the comments of a raw expression where the SQL builder copied it (inside an array
        // literal: "[EXISTS(/* c */ SELECT VALUE 1 FROM t IN c.tags)]"), and a sub-query is one also with a comment before its SELECT.
        final int len = text.length();
        int i = skipCosmosWhitespace(text, start);

        while (i + 1 < len && (text.charAt(i) == '-' && text.charAt(i + 1) == '-' || text.charAt(i) == '/' && text.charAt(i + 1) == '*')) {
            i = skipCosmosWhitespace(text, cosmosCommentEnd(text, i, len));
        }

        return i;
    }

    /**
     * The SQL builder names the FROM source after the entity's table name. Cosmos DB ignores that name (any identifier refers to the
     * queried container), but it must be a plain identifier that is not a reserved word: {@code FROM order c} (entity {@code Order})
     * is a syntax error, a dotted name such as {@code FROM sales.orders c} would iterate the {@code orders} property of every
     * item, and a name holding whitespace ({@code FROM sales orders c}) is a source, an alias and a stray name, a syntax error. Such a
     * source is dropped, leaving {@code FROM c}, which queries the container under the alias. Only a subquery source, wrapped as a
     * whole in one pair of parentheses and starting with {@code SELECT} ({@code @Table(name = "(SELECT VALUE ...)")}), is kept as written
     * (see {@link #isParenthesizedCosmosSource}); other parenthesized text ({@code (orders)}) is dropped too.
     */
    private static SP toCosmosFromSource(final SP sp) {
        final String query = sp.query();
        // Top-level only: a selected expression can hold a subquery with its own FROM and WHERE
        // ("ARRAY(SELECT VALUE t FROM t IN c.tags WHERE t = 'a')"), which a plain indexOf found first and took for the item's source.
        final int fromIndex = indexOfTopLevelKeyword(query, 0, " FROM ");

        if (fromIndex < 0) {
            return sp;
        }

        final int sourceStart = fromIndex + " FROM ".length();
        final int whereIndex = indexOfTopLevelKeyword(query, sourceStart, " WHERE ");
        final int fromEnd = whereIndex < 0 ? query.length() : whereIndex;
        final String aliasSuffix = " " + COSMOS_ALIAS;

        if (fromEnd - aliasSuffix.length() <= sourceStart || !query.startsWith(aliasSuffix, fromEnd - aliasSuffix.length())) {
            return sp;
        }

        final int sourceEnd = fromEnd - aliasSuffix.length();
        final String source = query.substring(sourceStart, sourceEnd);

        // A subquery's FROM inside a selected expression is never taken for the source (top-level search above).
        if (isPlainCosmosIdentifier(source) && !isCosmosReservedWord(source) || isParenthesizedCosmosSource(source)) {
            return sp;
        }

        return new SP(query.substring(0, sourceStart) + query.substring(sourceEnd + 1), sp.parameters());
    }

    /**
     * Rewrites a member access to a property named like a Cosmos DB reserved word ({@code c.value}, {@code c.tags[0].order}), or
     * whose name is not a plain ASCII identifier (the grammar's identifier token, so {@code c.prénom}, {@code c.a$b} or {@code c.$type}), to the
     * equivalent bracket accessor ({@code c["value"]}), which is the only form the Cosmos DB grammar accepts for such a name. Names
     * followed by an argument list ({@code udf.like(...)}) are function names and string literals are left unchanged.
     */
    private static SP escapeCosmosReservedPropertyNames(final SP sp) {
        final String query = sp.query();
        final int len = query.length();
        StringBuilder sb = null;
        int lastCopied = 0;

        for (int i = 0; i < len; i++) {
            final char ch = query.charAt(i);

            if (ch == '\'' || ch == '"') {
                i = cosmosStringEnd(query, i, len) - 1;
            } else if (ch == '.' && i > 0 && i + 1 < len) {
                final int targetEnd = skipBackCosmosWhitespace(query, i, 0) - 1;
                final int nameStart = skipCosmosWhitespace(query, i + 1);

                if (targetEnd >= 0 && nameStart < len && isCosmosMemberAccessTarget(query, targetEnd, targetEnd < i - 1 || nameStart > i + 1)
                        && isCosmosNameStart(query, nameStart)) {
                    // A leading '$' ($type) is included: the grammar has no '$' token at all, so only c["$type"] can reach such a name.
                    final int nameEnd = skipCosmosName(query, nameStart);
                    final String name = query.substring(nameStart, nameEnd);
                    final int next = skipCosmosWhitespace(query, nameEnd);

                    if ((isCosmosReservedWord(name) || !isPlainCosmosIdentifier(name)) && (next >= len || query.charAt(next) != '(')) {
                        if (sb == null) {
                            sb = new StringBuilder(len + 16);
                        }

                        // Java identifiers may contain ignorable control characters that require JSON escaping.
                        sb.append(query, lastCopied, targetEnd + 1).append("[\"");
                        appendCosmosJsonStringContent(sb, name, 0, name.length(), false);
                        sb.append("\"]");
                        lastCopied = nameEnd;
                    }

                    i = nameEnd - 1;
                }
            }
        }

        if (sb == null) {
            return sp;
        }

        sb.append(query, lastCopied, len);
        return new SP(sb.toString(), sp.parameters());
    }

    private static boolean isCosmosMemberAccessTarget(final CharSequence text, final int previousIndex, final boolean spacedDot) {
        final char previousChar = text.charAt(previousIndex);

        if (previousChar == ']' || previousChar == ')' || previousChar == '}') {
            return true;
        } else if (!isCosmosNamePart(text, previousIndex)) {
            return false;
        } else if (!spacedDot) {
            return true;
        }

        // With whitespace around '.', ensure the preceding token is an identifier (not a trailing-dot numeric literal such as
        // "1. OR active") and not a bare clause/predicate keyword such as "WHERE .value".
        int tokenStart = previousIndex;

        while (tokenStart > 0 && isCosmosNamePart(text, tokenStart - 1)) {
            tokenStart--;
        }

        if (!isCosmosNameStart(text, tokenStart)) {
            return false;
        }

        // A preceding reserved word can itself be a member, including in a chain like
        // obj . order . value. The preceding dot may be separated from it by whitespace.
        final int beforeToken = skipBackCosmosWhitespace(text, tokenStart, 0);
        if (beforeToken > 0 && text.charAt(beforeToken - 1) == '.') {
            return true;
        }

        return !COSMOS_CONDITION_KEYWORDS.contains(text.subSequence(tokenStart, previousIndex + 1).toString().toUpperCase(Locale.ROOT));
    }

    private static boolean isCosmosReservedWord(final String identifier) {
        final int len = identifier.length();

        // Fast path for the common property name: every reserved word is 2 ("AS") to 9 ("undefined") characters long.
        if (len < 2 || len > 9) {
            return false;
        }

        if (COSMOS_LOWER_CASE_RESERVED_WORDS.contains(identifier) || COSMOS_RESERVED_WORDS.contains(identifier)) {
            return true;
        }

        // The COSMOS_RESERVED_WORDS keywords are case-insensitive (value, Value). Only an all-ASCII-letter name can spell one, so
        // anything else is rejected without allocating an upper-case copy; an all-upper-case name was already looked up above.
        boolean hasLowerAscii = false;

        for (int i = 0; i < len; i++) {
            final char ch = identifier.charAt(i);

            if (ch >= 'a' && ch <= 'z') {
                hasLowerAscii = true;
            } else if (!(ch >= 'A' && ch <= 'Z')) {
                return false;
            }
        }

        return hasLowerAscii && COSMOS_RESERVED_WORDS.contains(identifier.toUpperCase(Locale.ROOT));
    }

    /**
     * Whether {@code source} is a subquery wrapped as a whole in one pair of parentheses: it starts with {@code (} that is closed by
     * its last character, and the text inside starts, after optional whitespace, with the keyword {@code SELECT} in any case
     * ({@code (SELECT VALUE t FROM t IN c.tags)}). Any other parenthesized text ({@code ()}, {@code (orders)}) is no valid source.
     */
    private static boolean isParenthesizedCosmosSource(final String source) {
        final int len = source.length();

        if (len < 2 || source.charAt(0) != '(' || source.charAt(len - 1) != ')'
                || !startsWithCosmosKeyword(source, skipCosmosWhitespace(source, 1), "SELECT")) {
            return false;
        }

        return closingDelimiter(source, 0, len, '(', ')', false) == len - 1;
    }

    /**
     * Whether every {@code '...'} and {@code "..."} string literal of {@code text} closes: a quote doubled inside one, or a character
     * escaped with a backslash, is part of it.
     */
    private static boolean closesCosmosQuotes(final String text) {
        final int len = text.length();
        char quote = 0;

        for (int i = 0; i < len; i++) {
            final char ch = text.charAt(i);

            if (quote != 0) {
                if (ch == '\\' && i + 1 < len) {
                    i++;
                } else if (ch == quote) {
                    quote = 0; // (a doubled quote closes and reopens the literal)
                }
            } else if (ch == '\'' || ch == '"') {
                quote = ch;
            }
        }

        return quote == 0;
    }

    /** Matches the grammar's identifier token: an ASCII letter or underscore followed by ASCII letters, digits, or underscores. */
    private static boolean isPlainCosmosIdentifier(final String name) {
        if (name.isEmpty()) {
            return false;
        }

        for (int i = 0; i < name.length(); i++) {
            final char ch = name.charAt(i);

            if (!(ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch == '_' || i > 0 && ch >= '0' && ch <= '9')) {
                return false;
            }
        }

        return true;
    }

    /**
     * {@link Character#isJavaIdentifierPart(int)} for the character at {@code index} of {@code text}. Either half of a surrogate pair
     * answers for the whole code point, so a name containing a character outside the BMP (such as U+20000) is scanned as one name:
     * the {@code char} overload is false for every surrogate and would split such a name.
     */
    private static boolean isCosmosNamePart(final CharSequence text, final int index) {
        final char ch = text.charAt(index);

        return Character.isSurrogate(ch) ? Character.isJavaIdentifierPart(codePointAround(text, index)) : Character.isJavaIdentifierPart(ch);
    }

    /** {@link Character#isJavaIdentifierStart(int)} for the character at {@code index}, surrogate pairs as in {@link #isCosmosNamePart}. */
    private static boolean isCosmosNameStart(final CharSequence text, final int index) {
        final char ch = text.charAt(index);

        return Character.isSurrogate(ch) ? Character.isJavaIdentifierStart(codePointAround(text, index)) : Character.isJavaIdentifierStart(ch);
    }

    /** The code point of the surrogate pair the char at {@code index} belongs to, or that char itself if it is unpaired. */
    private static int codePointAround(final CharSequence text, final int index) {
        final char ch = text.charAt(index);

        if (Character.isLowSurrogate(ch) && index > 0 && Character.isHighSurrogate(text.charAt(index - 1))) {
            return Character.toCodePoint(text.charAt(index - 1), ch);
        }

        return Character.codePointAt(text, index);
    }

    private static SP toCosmosConditionSyntax(final SP sp, final NamingPolicy namingPolicy) {
        final SP qualifiedSp = qualifyCosmosConditionIdentifiers(sp, namingPolicy);
        final String query = qualifiedSp.query();
        StringBuilder sb = null;
        int copied = 0;

        // A test can be glued to the operand, as in "(x)IS NULL". Inspect the IS token once, then
        // trim whitespace before it only on a match. Retrying every spelling at each space was quadratic.
        for (int i = 0, len = query.length(); i < len; i++) {
            final char ch = query.charAt(i);

            if (ch == '\'' || ch == '"') {
                i = cosmosStringEnd(query, i, len) - 1;
            } else if (startsCosmosIsTest(query, i)) {
                final IsTest test = cosmosIsTest(query, i);

                if (test == null) {
                    continue;
                }

                if (sb == null) {
                    sb = new StringBuilder(len + 16);
                }

                final int mark = sb.length();
                sb.append(query, copied, skipBackCosmosWhitespace(query, i, copied));

                if ("NULL".equals(test.value())) {
                    final int expressionStart = findCosmosPropertyStart(sb);

                    if (expressionStart == sb.length()) {
                        sb.setLength(mark);
                        continue;
                    }

                    // Inserting in place avoids copying the operand to a temporary string. Keep a space
                    // before the function when the operand was glued to a keyword, as in NOT(x) IS NULL,
                    // or to a TOP placeholder, which becomes a parameter name (TOP @p0 IS_NULL(...)).
                    final boolean separate = expressionStart > 0 && (isCosmosNamePart(sb, expressionStart - 1)
                            || sb.charAt(expressionStart - 1) == '?' && endsWithCosmosSelectClauseStart(sb, expressionStart));
                    sb.insert(expressionStart, test.negated() ? "NOT IS_NULL(" : "IS_NULL(").append(')');
                    if (separate) {
                        sb.insert(expressionStart, ' ');
                    }
                } else {
                    appendCosmosIsComparison(sb, test);
                }

                copied = test.end();
                i = copied - 1;
            }
        }

        final String cosmosQuery = sb == null ? query : sb.append(query, copied, query.length()).toString();

        // abacus-query qualifies identifiers inside raw expressions, including an alias after AS. An alias is a
        // name, not a property path: "AS id" must not become "AS c.id", which Cosmos DB rejects as a syntax error.
        final String normalizedQuery = removeQualifiedAliases(cosmosQuery);
        return normalizedQuery.equals(query) ? qualifiedSp : new SP(normalizedQuery, qualifiedSp.parameters());
    }

    private static boolean startsCosmosIsTest(final String query, final int index) {
        final char ch = query.charAt(index);
        return (ch == 'I' || ch == 'i') && startsWithCosmosKeyword(query, index, "IS")
                && (index == 0 || !isCosmosNamePart(query, index - 1) && !isQualifiedCosmosName(query, index));
    }

    private record IsTest(int end, boolean negated, String value) {
    }

    /** Reads one {@code IS [NOT] NULL}, truth-value or bound test, allowing arbitrary whitespace between words. */
    private static IsTest cosmosIsTest(final String query, final int index) {
        // startsWithCosmosKeyword already checks the boundary after IS and NOT.
        // A single '?' supplies that boundary even without intervening whitespace.
        int start = skipCosmosWhitespace(query, index + 2);
        final boolean negated = startsWithCosmosKeyword(query, start, "NOT");

        if (negated) {
            start = skipCosmosWhitespace(query, start + 3);
        }

        if (startsWithCosmosKeyword(query, start, "NULL")) {
            return new IsTest(start + 4, negated, "NULL");
        } else if (startsWithCosmosKeyword(query, start, "TRUE")) {
            return new IsTest(start + 4, negated, "true");
        } else if (startsWithCosmosKeyword(query, start, "FALSE")) {
            return new IsTest(start + 5, negated, "false");
        } else if (start < query.length() && query.charAt(start) == '?' && !query.startsWith("??", start)
                && (negated || !isCosmosTernaryDelimiter(query, start))) {
            // A single bound value becomes a comparison. Keep both coalesce and a
            // conditional on a subquery alias (SELECT VALUE is?1:0 FROM is IN ...).
            return new IsTest(start + 1, negated, "?");
        }

        return null;
    }

    /**
     * Appends the comparison ({@code " = true"}, {@code " != ?"}, ...), the Cosmos DB form of an {@code IS [NOT] TRUE},
     * {@code IS [NOT] FALSE} or {@code IS [NOT] ?} test, to the operand that ends {@code sb} ({@link #findCosmosPropertyStart}), in
     * parentheses if a unary {@code NOT} directly precedes that operand: {@code NOT x IS TRUE} becomes {@code NOT (c.x = true)}.
     */
    private static void appendCosmosIsComparison(final StringBuilder sb, final IsTest test) {
        // WHY: SQL reads NOT x IS TRUE as NOT (x IS TRUE), but Cosmos DB binds a unary NOT tighter than a comparison, so the rewritten
        // NOT c.x = true was (NOT c.x) = true, which silently dropped the items whose x is null, missing or not a Boolean. Only after
        // a unary NOT: elsewhere the comparison binds as it always did (a = b IS TRUE stays a = b = true, that is (a = b) = true).
        final int operandStart = findCosmosPropertyStart(sb);
        final int keywordEnd = skipBackCosmosWhitespace(sb, operandStart, 0);

        final int notStart = keywordEnd - "NOT".length();

        final boolean parenthesize = operandStart < sb.length() && notStart >= 0 && endsWith(sb, keywordEnd, "NOT")
                && (notStart == 0 || !isCosmosNamePart(sb, notStart - 1) && !isQualifiedCosmosName(sb, notStart));

        if (parenthesize) {
            sb.insert(operandStart, '(');
        }

        sb.append(test.negated() ? " != " : " = ").append(test.value());

        if (parenthesize) {
            sb.append(')');
        }
    }

    private static String removeQualifiedAliases(final String query) {
        final String tableAliasPrefix = COSMOS_ALIAS + ".";
        final int len = query.length();
        StringBuilder sb = null;
        int lastCopied = 0;

        for (int i = 0; i < len; i++) {
            final char ch = query.charAt(i);

            if (ch == '\'' || ch == '"') {
                i = cosmosStringEnd(query, i, len) - 1;
            } else if ((ch == 'A' || ch == 'a') && i + 1 < len && (query.charAt(i + 1) == 'S' || query.charAt(i + 1) == 's')
                    && (i == 0 || (!isCosmosNamePart(query, i - 1) && query.charAt(i - 1) != '.')) && i + 2 < len
                    && Character.isWhitespace(query.charAt(i + 2))) {
                final int aliasStart = skipCosmosWhitespace(query, i + 2);

                if (query.startsWith(tableAliasPrefix, aliasStart)) {
                    if (sb == null) {
                        sb = new StringBuilder(len);
                    }

                    sb.append(query, lastCopied, i).append("AS ");
                    lastCopied = aliasStart + tableAliasPrefix.length();
                    i = lastCopied - 1;
                }
            }
        }

        if (sb == null) {
            return query;
        }

        sb.append(query, lastCopied, len);
        return sb.toString();
    }

    private static SP qualifyCosmosConditionIdentifiers(final SP sp, final NamingPolicy namingPolicy) {
        final String query = sp.query();
        final int whereIndex = indexOfTopLevelKeyword(query, 0, " WHERE ");

        if (whereIndex < 0) {
            return sp;
        }

        final String qualifiedQuery = qualifyCosmosIdentifiers(query, whereIndex + " WHERE ".length(), namingPolicy);
        return qualifiedQuery.equals(query) ? sp : new SP(qualifiedQuery, sp.parameters());
    }

    /**
     * Qualifies the property references of the expression text from {@code conditionStart} to the end of {@code query} with the item
     * alias (and normalizes literal keywords and SCREAMING_SNAKE_CASE alias accessors), copying {@code query[0, conditionStart)}
     * unchanged. Used for the WHERE condition and for each selected expression, so both sides read raw expressions the same way.
     */
    private static String qualifyCosmosIdentifiers(final String query, final int conditionStart, final NamingPolicy namingPolicy) {
        final int len = query.length();
        final StringBuilder sb = new StringBuilder(query.length() + 16).append(query, 0, conditionStart);
        int subqueryParenthesisDepth = 0;

        for (int i = conditionStart; i < len; i++) {
            final char ch = query.charAt(i);

            if (ch == '\'' || ch == '"') {
                final int end = cosmosStringEnd(query, i, len);
                sb.append(query, i, end);
                i = end - 1;
            } else if (ch == '(' && subqueryParenthesisDepth > 0) {
                subqueryParenthesisDepth++;
                sb.append(ch);
            } else if (ch == ')' && subqueryParenthesisDepth > 0) {
                subqueryParenthesisDepth--;
                sb.append(ch);
            } else if (isCosmosNameStart(query, i)) {
                // A name may start with '$' (the common JSON "$type"): Cosmos DB has no '$' token, so an unqualified $type is always a
                // syntax error, while c.$type is rewritten to the valid c["$type"] by escapeCosmosReservedPropertyNames.
                final int identifierStart = i;

                i = skipCosmosName(query, identifierStart);
                final String identifier = query.substring(identifierStart, i);
                final int previous = skipBackCosmosWhitespace(query, identifierStart, conditionStart) - 1;
                final int next = skipCosmosWhitespace(query, i);

                final char previousChar = previous < conditionStart ? 0 : query.charAt(previous);
                final char nextChar = next >= len ? 0 : query.charAt(next);
                final boolean itemAlias = COSMOS_ALIAS.equals(identifier);

                if (previousChar == '.' && previous < identifierStart - 1 && itemAlias && i + 1 < len && query.charAt(i) == '.'
                        && isCosmosNameStart(query, i + 1) && isSpacedCosmosMemberAccess(query, previous, conditionStart)) {
                    // WHY: the SQL builder qualifies a property name after a spaced '.' as it would anywhere ("meta . firstName" ->
                    // "meta . c.firstName", "c. value" -> "c. c.value"), turning a member access into the path meta.c.firstName. A name
                    // after a member-access '.' is a member name, so the alias is dropped and the name is kept as the member.
                    // i is at the '.' after "c": the loop's increment skips it, and the member name after it is then read as following a
                    // '.', so it stays unqualified (and a reserved one is bracketed by escapeCosmosReservedPropertyNames)
                    continue;
                }

                if (itemAlias && (previousChar == '{' || previousChar == ',') && i + 1 < len && query.charAt(i) == '.' && isCosmosNameStart(query, i + 1)) {
                    final int keyEnd = skipCosmosName(query, i + 1);
                    final int afterKey = skipCosmosWhitespace(query, keyEnd);

                    if (afterKey < len && query.charAt(afterKey) == ':') {
                        // WHY: the SQL builder qualifies an object-literal key named like a property ("{a: name, b: id}" ->
                        // "{a: name, c.b: id}"), a syntax error. A name before ':' right after '{' or ',' is a key (elsewhere ':' is the
                        // ternary else-delimiter), so the alias is dropped. What is left is the column name the builder mapped the key
                        // to: a key outside a sub-query already has its spelling back (mapCosmosNamesLeftAsWritten) and never gets
                        // here, so this only keeps a key inside a sub-query written in a raw expression from being a syntax error.
                        sb.append(query, i + 1, keyEnd);
                        i = keyEnd - 1;
                        continue;
                    }
                }

                if (previousChar == '.' || previousChar == '@' || previousChar == '$' || itemAlias && (nextChar == '.' || nextChar == '[')
                        || identifierStart > conditionStart && isCosmosNamePart(query, identifierStart - 1)) {
                    // a member or parameter name, the item alias itself, or the rest of a number (1e5): never qualified, no keyword
                    sb.append(identifier);
                    i--;
                    continue;
                }

                // A user-defined-function call (udf.name(...)) is not a property path. A name before ':' is an object-literal key only
                // when it starts an object member, right after '{' or ','; elsewhere ':' is the ternary else-delimiter and the name is
                // a property operand ("flag ? b : c" -> "c.flag ? c.b : c.c", while "{a: x}" keeps the key a unqualified).
                final boolean objectKey = nextChar == ':' && (previousChar == '{' || previousChar == ',');
                final boolean functionOrObjectKey = nextChar == '(' || objectKey
                        || nextChar == '.' && "udf".equalsIgnoreCase(identifier) && isFollowedByCosmosFunctionName(query, next + 1);
                final String normalizedIdentifier = identifier.toUpperCase(Locale.ROOT);
                // ESCAPE is a keyword only in Cosmos DB's "x LIKE 'a!%' ESCAPE '!'" form, where a string literal follows it; elsewhere
                // (e.g. "active AND escape") it is an ordinary property name and stays alias-qualified.
                final boolean escapeKeyword = "ESCAPE".equals(normalizedIdentifier) && (nextChar == '\'' || nextChar == '"');
                // A literal spelled as Cosmos DB spells it (lower case), or in any case under SCREAMING_SNAKE_CASE, which upper-cases it.
                final boolean literalSpelling = isCosmosLiteralKeyword(normalizedIdentifier)
                        && (namingPolicy == NamingPolicy.SCREAMING_SNAKE_CASE || identifier.equals(identifier.toLowerCase(Locale.ROOT)));
                final boolean keywordToken = COSMOS_CONDITION_KEYWORDS.contains(normalizedIdentifier)
                        && !isCosmosKeywordPropertyReference(query, sb, normalizedIdentifier, literalSpelling, previous, next, conditionStart) || escapeKeyword;
                // SCREAMING_SNAKE_CASE upper-cases every identifier of a raw expression, including the item alias of Cosmos DB's
                // bracket property accessor (c['first name'] -> C['first name']). Cosmos identifiers are case-sensitive, so the alias
                // is restored instead of being qualified as a property path (c.C['first name'] silently matches nothing). Inside a
                // subquery, C may be a local alias and is left alone. The same applies to the alias before a spaced member-access '.'
                // ("c. value" -> "C. c.VALUE"), where the builder neither keeps nor maps it: restored, the member name after it is kept
                // by the spaced-dot rule above (c["VALUE"]).
                final boolean spacedDotAfter = nextChar == '.' && (next > i || next + 1 < len && Character.isWhitespace(query.charAt(next + 1)));
                final boolean upperCasedAliasAccessor = namingPolicy == NamingPolicy.SCREAMING_SNAKE_CASE && subqueryParenthesisDepth == 0
                        && (nextChar == '[' || spacedDotAfter) && COSMOS_ALIAS.equalsIgnoreCase(identifier);

                if (subqueryParenthesisDepth == 0 && "SELECT".equals(normalizedIdentifier) && previousChar == '('
                        && (isCosmosExistsSubquery(query, previous, conditionStart) || keywordToken && !functionOrObjectKey
                                || hasCosmosSubqueryFromClause(query, i) || isCosmosFromLessScalarSubquery(query, i, identifier, namingPolicy))) {
                    // SELECT VALUE and scalar projections can omit FROM. Preserve their scope too; the FROM look-ahead
                    // distinguishes SELECT * FROM ... from a property expression such as (select * 2).
                    // EXISTS (also in NOT EXISTS) requires a subquery, so its projection may start with [, +/- or (
                    // without making SELECT an array property, arithmetic operand or function name.
                    // Outer-alias qualification must resume only after the subquery's closing parenthesis.
                    subqueryParenthesisDepth = 1;
                }

                if (functionOrObjectKey) {
                    sb.append(identifier);
                } else if (!keywordToken && !upperCasedAliasAccessor && subqueryParenthesisDepth == 0) {
                    sb.append(COSMOS_ALIAS).append('.').append(identifier);
                } else if (upperCasedAliasAccessor) {
                    sb.append(COSMOS_ALIAS);
                } else if (escapeKeyword) {
                    // ESCAPE glued to its literal can bypass the builder's naming-policy normalization.
                    sb.append(namingPolicy == NamingPolicy.SCREAMING_SNAKE_CASE ? "ESCAPE" : "escape");
                } else if (keywordToken && isCosmosLiteralKeyword(normalizedIdentifier)) {
                    // Cosmos DB literals (true, false, null, undefined) are case-sensitive and must be lower case,
                    // but a naming policy such as SCREAMING_SNAKE_CASE upper-cases every token of a raw expression.
                    sb.append(identifier.toLowerCase(Locale.ROOT));
                } else {
                    sb.append(identifier);
                }

                i--;
            } else {
                sb.append(ch);
            }
        }

        return sb.toString();
    }

    /** Whether the {@code .} at {@code dotIndex} is a member access: it follows (possibly after whitespace) a name, {@code ]}, {@code )} or <code>}</code>. */
    private static boolean isSpacedCosmosMemberAccess(final CharSequence query, final int dotIndex, final int conditionStart) {
        final int targetEnd = skipBackCosmosWhitespace(query, dotIndex, conditionStart) - 1;

        return targetEnd >= conditionStart && isCosmosMemberAccessTarget(query, targetEnd, true);
    }

    private static boolean isQualifiedCosmosName(final CharSequence text, final int start) {
        if (start == 0) {
            return false;
        }

        // Reserved members are escaped after the IS pass. At this point "t . where" still
        // looks like a clause boundary, while the dot in "1. OR x" belongs to the number.
        final int previous = skipBackCosmosWhitespace(text, start, 0) - 1;
        return previous == start - 1 ? text.charAt(previous) == '.' || text.charAt(previous) == '@'
                : previous >= 0 && text.charAt(previous) == '.' && isSpacedCosmosMemberAccess(text, previous, 0);
    }

    private static boolean isCosmosExistsSubquery(final String query, final int openingParenthesis, final int conditionStart) {
        final int keywordEnd = skipBackCosmosWhitespace(query, openingParenthesis, conditionStart);

        final int keywordStart = keywordEnd - "EXISTS".length();
        return keywordStart >= conditionStart && query.regionMatches(true, keywordStart, "EXISTS", 0, "EXISTS".length())
                && (keywordStart == conditionStart || !isCosmosNamePart(query, keywordStart - 1) && query.charAt(keywordStart - 1) != '.');
    }

    /**
     * Recognizes a FROM-less projection without confusing direct array access or binary arithmetic on a property named
     * {@code select} with a subquery. Empty arrays are unambiguous. Other array and unary projections require whitespace after
     * SELECT, and syntax alone cannot distinguish them from every property expression. In those cases, ordinary property casing
     * for the configured naming policy wins; the opposite casing selects the subquery interpretation. The projection must be
     * complete before its enclosing parenthesis, an AS alias, or a WHERE clause.
     */
    private static boolean isCosmosFromLessScalarSubquery(final String query, final int selectEnd, final String identifier, final NamingPolicy namingPolicy) {
        final int projectionStart = skipCosmosWhitespace(query, selectEnd);

        if (projectionStart >= query.length()) {
            return false;
        }

        final char projectionType = query.charAt(projectionStart);
        final boolean separatedFromSelect = projectionStart > selectEnd;

        if (projectionType == '[' && isCosmosEmptyArrayProjection(query, projectionStart)) {
            return hasCosmosArrayProjection(query, projectionStart);
        }

        final boolean hasPropertyCasing = namingPolicy == NamingPolicy.SCREAMING_SNAKE_CASE ? "SELECT".equals(identifier) : "select".equals(identifier);
        if (hasPropertyCasing) {
            return false;
        }

        if (projectionType == '[' && separatedFromSelect) {
            return hasCosmosArrayProjection(query, projectionStart);
        } else if (separatedFromSelect && (projectionType == '-' || projectionType == '+')) {
            return hasCosmosUnaryNumericProjection(query, projectionStart);
        }

        return false;
    }

    private static boolean isCosmosEmptyArrayProjection(final String query, final int projectionStart) {
        final int i = skipCosmosWhitespace(query, projectionStart + 1);

        return i < query.length() && query.charAt(i) == ']';
    }

    private static boolean hasCosmosArrayProjection(final String query, final int projectionStart) {
        final int end = cosmosArrayEnd(query, projectionStart, query.length());
        return end >= 0 && isCosmosFromLessProjectionEnd(query, end + 1);
    }

    private static boolean hasCosmosUnaryNumericProjection(final String query, final int projectionStart) {
        final int end = cosmosNumberEnd(query, projectionStart + 1);

        return end >= 0 && isCosmosFromLessProjectionEnd(query, end);
    }

    private static boolean isCosmosFromLessProjectionEnd(final String query, final int projectionEnd) {
        int i = skipCosmosWhitespace(query, projectionEnd);

        if (i < query.length() && query.charAt(i) == ')') {
            return true;
        } else if (i == projectionEnd) {
            return false;
        }

        if (isCosmosKeywordBeforeWhitespace(query, i, "AS")) {
            i = skipCosmosWhitespace(query, i + "AS".length());

            if (i >= query.length() || !isCosmosNameStart(query, i)) {
                return false;
            }

            i = skipCosmosWhitespace(query, skipCosmosName(query, i));

            if (i < query.length() && query.charAt(i) == ')') {
                return true;
            }
        }

        return isCosmosKeywordBeforeWhitespace(query, i, "WHERE");
    }

    /** Whether {@code keyword}, in any case, is at {@code index} of {@code text} with whitespace directly after it. */
    private static boolean isCosmosKeywordBeforeWhitespace(final String text, final int index, final String keyword) {
        final int end = index + keyword.length();

        return end < text.length() && text.regionMatches(true, index, keyword, 0, keyword.length()) && Character.isWhitespace(text.charAt(end));
    }

    private static boolean hasCosmosSubqueryFromClause(final String query, final int selectEnd) {
        int parenthesisDepth = 0;

        for (int i = selectEnd; i < query.length(); i++) {
            final char ch = query.charAt(i);

            if (ch == '\'' || ch == '"') {
                i = cosmosStringEnd(query, i, query.length()) - 1;
            } else if (ch == '(') {
                parenthesisDepth++;
            } else if (ch == ')') {
                if (parenthesisDepth == 0) {
                    return false;
                }

                parenthesisDepth--;
            } else if (parenthesisDepth == 0 && i > 0 && Character.isWhitespace(query.charAt(i - 1))
                    && query.regionMatches(true, i, "FROM", 0, "FROM".length())) {
                final int fromEnd = i + "FROM".length();

                if (fromEnd < query.length() && Character.isWhitespace(query.charAt(fromEnd))) {
                    final int sourceStart = skipCosmosWhitespace(query, fromEnd);

                    if (sourceStart >= query.length()) {
                        return false;
                    }

                    // Without an input source, FROM is a property in expressions such as (select * from + 1), not a clause.
                    final char firstSourceChar = query.charAt(sourceStart);
                    if (isCosmosNameStart(query, sourceStart)) {
                        final int sourceEnd = skipCosmosName(query, sourceStart);

                        final String sourceKeyword = query.substring(sourceStart, sourceEnd).toUpperCase(Locale.ROOT);
                        return switch (sourceKeyword) {
                            case "IN", "IS", "BETWEEN", "LIKE", "WITHIN", "NOT", "AND", "OR", "WHERE", "GROUP", "ORDER", "HAVING", "OFFSET", "LIMIT", "JOIN", "ON", "AS", "SELECT", "FROM" -> false;
                            default -> true;
                        };
                    }

                    if (firstSourceChar == '[') {
                        final int elementStart = skipCosmosWhitespace(query, sourceStart + 1);

                        if (elementStart < query.length()) {
                            final char firstElementChar = query.charAt(elementStart);
                            // A scalar literal subscript on a from property is not evidence of a FROM source.
                            if (Character.isDigit(firstElementChar) || firstElementChar == '\'' || firstElementChar == '"'
                                    || (firstElementChar == '-' || firstElementChar == '+') && elementStart + 1 < query.length()
                                            && Character.isDigit(query.charAt(elementStart + 1))) {
                                return false;
                            }
                        }
                    }

                    return firstSourceChar == '(' || firstSourceChar == '[' || firstSourceChar == '\'' || firstSourceChar == '"' || firstSourceChar == '@';
                }
            }
        }

        return false;
    }

    /**
     * Recognizes keyword-named properties from their operand context. Logical tokens, BETWEEN, and paired coalesce operators
     * also delimit operands; literal keywords retain their existing meaning in these otherwise ambiguous positions.
     *
     * @param identifier the token, upper-cased
     * @param literalSpelling whether the token is a literal keyword ({@code true}, {@code false}, {@code null}, {@code undefined})
     *        spelled in lower case, or in any case under {@link NamingPolicy#SCREAMING_SNAKE_CASE}
     */
    private static boolean isCosmosKeywordPropertyReference(final String query, final StringBuilder qualifiedPrefix, final String identifier,
            final boolean literalSpelling, final int previous, final int next, final int conditionStart) {
        final char previousChar = previous < conditionStart ? 0 : query.charAt(previous);

        // WHY: Cosmos DB reads these four as literals wherever an operand can be ("(null | 1) = bits", "true = flag"); only a member
        // access or subscript after one ("null.x", "undefined[0]") makes it a property path. A property of the entity named like one
        // (getNull(), a field undefined) is qualified by the SQL builder (c.null) and never reaches this check; a value condition on
        // such a name that is no property (Filters.eq("null", 1)) renders text that cannot be told apart from the literal. Another
        // spelling (NULL under CAMEL_CASE) is read by the operand-context rules below.
        if (literalSpelling) {
            return next < query.length() && (query.charAt(next) == '.' || query.charAt(next) == '[');
        }

        // Determine from the already-qualified prefix whether a single preceding '?' is a ternary conditional delimiter
        // (so earlier keyword properties like "on" are already qualified as "c.on" and recognized as a ternary condition).
        final boolean followsTernaryDelimiter = previousChar == '?' && previous > conditionStart && query.charAt(previous - 1) != '?'
                && followsTernaryCondition(qualifiedPrefix, skipBackCosmosWhitespace(qualifiedPrefix, qualifiedPrefix.length(), conditionStart) - 1);

        // AND, OR, BETWEEN and LIKE (also NOT BETWEEN, NOT LIKE) right after a complete operand are the binary keyword, so a sign,
        // decimal point or bracket after them starts their right operand ("price BETWEEN -1 AND 1", "price > 1 AND -price < 0",
        // "id LIKE ['a%'][0]"). A property named and/or/between/like can follow only an operator, a parenthesis, or a keyword that
        // introduces an operand, never an operand.
        final boolean negatable = "BETWEEN".equals(identifier) || "LIKE".equals(identifier);

        if ((negatable || "AND".equals(identifier) || "OR".equals(identifier)) && !followsTernaryDelimiter
                && followsCompleteCosmosOperand(query, negatable ? skipPrecedingCosmosNot(query, previous, conditionStart) : previous, conditionStart)) {
            return false;
        }

        // NOT before a sign or a decimal literal is the unary keyword (NOT -price > 0): read as a property, the bracket accessor
        // turns it into the valid but unrelated arithmetic c["NOT"] - c.price, which silently matches nothing. Right after an operator
        // (price = not - 1) a NOT before a sign stays a property: a logical NOT there would negate a number, which is always undefined.
        // After the ternary else-delimiter ':', an object-literal ':' or a '[' it is the keyword ("flag ? true : NOT -bits > 0",
        // "[NOT -bits > 0]"): those positions also start a negated predicate, and the text cannot tell the two apart. A property of the
        // entity named not is qualified before this rule runs (c.not: by the SQL builder, or inside an array literal and after a glued
        // ':' by mapCosmosNamesLeftAsWritten) and never reaches it;
        // a field named not that is no property is written c["not"] in those positions. NOT before a decimal literal is always the keyword (WHY: read as a
        // property, "x = not .5" became c["not"] .5, a syntax error).
        if ("NOT".equals(identifier) && next + 1 < query.length()
                && ((query.charAt(next) == '-' || query.charAt(next) == '+') && "=<>!+-*/%~|&^?".indexOf(previousChar) < 0
                        || query.charAt(next) == '.' && Character.isDigit(query.charAt(next + 1)))) {
            return false;
        }

        // NOT before brackets that are empty or hold several elements is the unary keyword before an array literal
        // ("NOT [1, 2] = tags"): they are no subscript, and c["NOT"] [1, 2] is a syntax error. Brackets with one element can be either
        // ("not [0] = 1"); there it stays the property.
        if ("NOT".equals(identifier) && next < query.length() && query.charAt(next) == '[' && !holdsOneCosmosElement(query, next)) {
            return false;
        }

        if (next < query.length()) {
            final char nextChar = query.charAt(next);

            // A comparison, arithmetic operator, path separator, array subscript, or predicate
            // immediately following the token makes it an operand/property, even when its name
            // collides with a Cosmos SQL keyword (for example: order = @p0 or group IS NULL).
            final boolean followedByPredicateOperator = startsWithCosmosKeyword(query, next, "IS") || startsWithCosmosKeyword(query, next, "IN")
                    || startsWithCosmosKeyword(query, next, "LIKE") || startsWithCosmosKeyword(query, next, "BETWEEN")
                    || startsWithCosmosKeyword(query, next, "WITHIN") || startsWithCosmosKeyword(query, next, "NOT");

            if ("=<>!+-*/%|&^.[".indexOf(nextChar) >= 0 || followedByPredicateOperator && !isCosmosLiteralOrPredicateKeyword(identifier)) {
                return true;
            }
        }

        // A keyword spelling can also be a value/property when it occupies a complete operand
        // position, such as IS_DEFINED(order), IIF(flag, order, false), or active AND order.
        // Literal keywords remain literals in these ambiguous positions.
        int previousTokenStart = previous + 1;

        while (previousTokenStart > conditionStart && isCosmosNamePart(query, previousTokenStart - 1)) {
            previousTokenStart--;
        }

        // Logical operators and BETWEEN introduce an operand; inspect the whole token rather than its final character.
        final String previousToken = query.substring(previousTokenStart, previous + 1);
        final boolean followsOperandKeyword = "AND".equalsIgnoreCase(previousToken) || "OR".equalsIgnoreCase(previousToken)
                || "NOT".equalsIgnoreCase(previousToken) || "BETWEEN".equalsIgnoreCase(previousToken);
        // Only ?? is coalesce; a single ? is an operand boundary only when it is a ternary delimiter (not a placeholder).
        final boolean followsCoalesceOperator = previous > conditionStart && previousChar == '?' && query.charAt(previous - 1) == '?';
        final boolean precedesCoalesceOperator = next + 1 < query.length() && query.charAt(next) == '?' && query.charAt(next + 1) == '?';
        // A single '?' with a matching ':' starts a ternary on a clause-keyword property (e.g. "(order ? 1 : 0)", "(on ? 1 : 0)");
        // exclude literal and predicate/logical operators so "AND ?", "OR ?", "NOT ?", "IN ?", "LIKE ?", "BETWEEN ?", "IS ?" stay operators.
        final boolean precedesTernaryDelimiter = next < query.length() && query.charAt(next) == '?'
                && (next + 1 >= query.length() || query.charAt(next + 1) != '?') && !isCosmosLiteralOrPredicateKeyword(identifier)
                && hasMatchingTernaryColon(query, next);
        // A ':' that does not follow '{' or ',' (an object-literal key) is the ternary else-delimiter, so the token ends the true branch
        // ("flag ? order : d", "flag ? order AND active : false", "flag ? order ?? false : false").
        final boolean endsTernaryTrueBranch = next < query.length() && query.charAt(next) == ':' && previousChar != '{' && previousChar != ',';
        final boolean operandPosition = previousChar == 0 || previousChar == '(' || previousChar == ',' || "=<>!+-*/%|&^~[:".indexOf(previousChar) >= 0
                || followsOperandKeyword || followsCoalesceOperator || followsTernaryDelimiter;
        final boolean followedByValueBoundary = next >= query.length() || query.charAt(next) == ')' || query.charAt(next) == ']' || query.charAt(next) == '}'
                || query.charAt(next) == ',' || startsWithCosmosKeyword(query, next, "AND") || startsWithCosmosKeyword(query, next, "OR")
                || precedesCoalesceOperator || precedesTernaryDelimiter || endsTernaryTrueBranch;

        if (operandPosition && followedByValueBoundary && !isCosmosLiteralKeyword(identifier)) {
            return true;
        }

        // On the right-hand side of an operator, clause keywords such as ORDER can also be
        // legitimate property names. Preserve actual literals and predicate operators. NOT followed by the start of another operand
        // (active = NOT deleted, score != NOT EXISTS(...)) is the unary keyword there too: read as a property, two operands would be
        // juxtaposed (c.active = c["NOT"] c.deleted), which Cosmos DB rejects as a syntax error.
        return "=<>!+-*/%|&^~[:".indexOf(previousChar) >= 0 && !isCosmosLiteralKeyword(identifier)
                && !("NOT".equals(identifier) && startsCosmosNegatedOperand(query, next));
    }

    /**
     * Whether the single {@code ?} at {@code questionIndex} is followed by a non-empty true branch and a matching {@code :} at the
     * same nesting depth (ignoring colons inside string literals and nested parentheses, brackets, or object literals).
     */
    private static boolean hasMatchingTernaryColon(final String query, final int questionIndex) {
        final int len = query.length();
        final int first = skipCosmosWhitespace(query, questionIndex + 1);

        if (first >= len || query.charAt(first) == ':') {
            return false;
        }

        int parenDepth = 0;
        int bracketDepth = 0;
        int braceDepth = 0;

        for (int i = first; i < len; i++) {
            final char ch = query.charAt(i);

            if (ch == '\'' || ch == '"') {
                i = cosmosStringEnd(query, i, len) - 1;
            } else if (ch == '(') {
                parenDepth++;
            } else if (ch == ')') {
                if (parenDepth == 0) {
                    return false;
                }
                parenDepth--;
            } else if (ch == '[') {
                bracketDepth++;
            } else if (ch == ']') {
                if (bracketDepth == 0) {
                    return false;
                }
                bracketDepth--;
            } else if (ch == '{') {
                braceDepth++;
            } else if (ch == '}') {
                if (braceDepth == 0) {
                    return false;
                }
                braceDepth--;
            } else if (parenDepth == 0 && bracketDepth == 0 && braceDepth == 0) {
                if (ch == ':') {
                    return true;
                } else if (ch == ',') {
                    return false;
                }
            }
        }

        return false;
    }

    /**
     * Whether the text at {@code start} begins an operand that a complete operand cannot be followed by: a name (other than a
     * keyword that continues a predicate, such as AND, IN or IS, or an ESCAPE followed by a string literal; any other
     * {@code escape} is a property name), a literal keyword, a string, a number, an object, a parameter, or
     * a bitwise NOT. A sign, {@code .}, {@code [}, {@code (} or {@code ?} is not included: the caller keeps a property named
     * {@code not} before a sign, {@code .} or {@code [} before reaching this check ({@code score = not - 1}, {@code not[0]}), a
     * {@code NOT} followed by {@code (} is never qualified, and {@code not ? a : b} is a valid conditional on such a property.
     */
    private static boolean startsCosmosNegatedOperand(final String query, final int start) {
        if (start >= query.length()) {
            return false;
        }

        final char ch = query.charAt(start);

        if (ch == '\'' || ch == '"' || ch == '{' || ch == '@' || ch == '~' || ch >= '0' && ch <= '9') {
            return true;
        }

        // A standalone positional placeholder '?' (neither '??' coalesce nor a ternary delimiter with a matching ':')
        // is a negated operand (e.g. "active = NOT ?"), whereas "score = not ? 1 : 2" is a conditional on property "not".
        if (ch == '?' && (start + 1 >= query.length() || query.charAt(start + 1) != '?') && !hasMatchingTernaryColon(query, start)) {
            return true;
        }

        if (!isCosmosNameStart(query, start)) {
            return false;
        }

        final int end = skipCosmosName(query, start);

        return switch (query.substring(start, end).toUpperCase(Locale.ROOT)) {
            case "AND", "OR", "IN", "LIKE", "BETWEEN", "IS", "WITHIN" -> false;
            // WHY: ESCAPE is a keyword only before a string literal (LIKE 'a!%' ESCAPE '!'; see the escapeKeyword rule of the
            // condition rewriter); elsewhere it is a property name, so "active = NOT escape" negates that property.
            case "ESCAPE" -> {
                final int afterEscape = skipCosmosWhitespace(query, end);

                yield !(afterEscape < query.length() && (query.charAt(afterEscape) == '\'' || query.charAt(afterEscape) == '"'));
            }
            // "not NOT IN (...)" negates a predicate on a property named not; "NOT NOT x" is a double negation.
            case "NOT" -> {
                final int afterNot = skipCosmosWhitespace(query, end);

                yield !(startsWithCosmosKeyword(query, afterNot, "IN") || startsWithCosmosKeyword(query, afterNot, "LIKE")
                        || startsWithCosmosKeyword(query, afterNot, "BETWEEN"));
            }
            default -> true;
        };
    }

    /**
     * Whether the token ending at {@code previous} completes an operand: a closing parenthesis, bracket, brace or quote, a number,
     * a name (including a literal keyword or a property named like a keyword), but not a keyword that introduces an operand, or a
     * positional placeholder {@code ?}, but not a {@code ?} that is half of a coalesce {@code ??} or a ternary delimiter.
     */
    private static boolean followsCompleteCosmosOperand(final String query, final int previous, final int conditionStart) {
        if (previous < conditionStart) {
            return false;
        }

        final char previousChar = query.charAt(previous);

        if (previousChar == ')' || previousChar == ']' || previousChar == '}' || previousChar == '\'' || previousChar == '"') {
            return true;
        }

        if (previousChar == '?') {
            // WHY: a positional placeholder is a complete operand too ("name = ? AND ['a'] = tags", "? OR -x > 0"), so the AND or OR
            // after it is the keyword whatever follows. A '?' that is half of a coalesce "??" or the ternary delimiter
            // ("flag ? and : x") completes nothing.
            return (previous == conditionStart || query.charAt(previous - 1) != '?') && !isCosmosTernaryDelimiter(query, previous);
        }

        if (!isCosmosNamePart(query, previous)) {
            return false;
        }

        int tokenStart = previous;

        while (tokenStart > conditionStart && isCosmosNamePart(query, tokenStart - 1)) {
            tokenStart--;
        }

        // A path segment (c.not) or parameter (@not) is a name, whatever its spelling.
        return tokenStart > conditionStart && (query.charAt(tokenStart - 1) == '.' || query.charAt(tokenStart - 1) == '@')
                || !COSMOS_OPERAND_INTRODUCING_KEYWORDS.contains(query.substring(tokenStart, previous + 1).toUpperCase(Locale.ROOT));
    }

    /** Returns the end of the token before a {@code NOT} ending at {@code previous} ({@code x NOT BETWEEN}), else {@code previous}. */
    private static int skipPrecedingCosmosNot(final String query, final int previous, final int conditionStart) {
        final int notStart = previous - "NOT".length() + 1;

        if (notStart < conditionStart || !query.regionMatches(true, notStart, "NOT", 0, "NOT".length()) || notStart > conditionStart
                && (isCosmosNamePart(query, notStart - 1) || query.charAt(notStart - 1) == '.' || query.charAt(notStart - 1) == '@')) {
            return previous;
        }

        return skipBackCosmosWhitespace(query, notStart, conditionStart) - 1;
    }

    private static boolean isFollowedByCosmosFunctionName(final String query, final int start) {
        final int nameStart = skipCosmosWhitespace(query, start);

        if (nameStart >= query.length() || !isCosmosNameStart(query, nameStart)) {
            return false;
        }

        final int afterName = skipCosmosWhitespace(query, skipCosmosName(query, nameStart));

        return afterName < query.length() && query.charAt(afterName) == '(';
    }

    private static boolean startsWithCosmosKeyword(final String query, final int start, final String keyword) {
        final int end = start + keyword.length();
        return end <= query.length() && query.regionMatches(true, start, keyword, 0, keyword.length())
                && (end == query.length() || !isCosmosNamePart(query, end));
    }

    private static boolean isCosmosLiteralOrPredicateKeyword(final String identifier) {
        return switch (identifier) {
            case "AND", "OR", "NOT", "BETWEEN", "IN", "LIKE", "IS", "NULL", "TRUE", "FALSE", "UNDEFINED", "WITHIN" -> true;
            default -> false;
        };
    }

    private static boolean isCosmosLiteralKeyword(final String identifier) {
        return switch (identifier) {
            case "NULL", "TRUE", "FALSE", "UNDEFINED" -> true;
            default -> false;
        };
    }

    private static int findCosmosPropertyStart(final StringBuilder sb) {
        int index = sb.length();
        int parenthesisDepth = 0;
        int bracketDepth = 0;
        int braceDepth = 0;
        char quote = 0;

        while (index > 0) {
            if (quote == 0 && parenthesisDepth == 0 && bracketDepth == 0 && braceDepth == 0) {
                // Raw subqueries may use tabs, newlines or no space before a parenthesis. Match whole
                // WHERE tokens as well as AND/OR/NOT so the operand never swallows a preceding FROM clause.
                if (endsWithCosmosSelectClauseStart(sb, index)) {
                    return index;
                }

                if (endsWithOperandBoundary(sb, index)) {
                    return skipCosmosWhitespace(sb, index);
                }
            }

            final char ch = sb.charAt(index - 1);

            if (quote != 0) {
                index--;

                if (ch == quote && (index == 0 || sb.charAt(index - 1) != '\\')) {
                    quote = 0;
                }

                continue;
            }

            if (Character.isWhitespace(ch)) {
                index = skipBackCosmosWhitespace(sb, index, 0);
            } else if (ch == '\'' || ch == '"') {
                quote = ch;
                index--;
            } else if (ch == ')') {
                parenthesisDepth++;
                index--;
            } else if (ch == '(') {
                if (parenthesisDepth == 0) {
                    return index;
                }

                parenthesisDepth--;
                index--;
            } else if (ch == ']') {
                bracketDepth++;
                index--;
            } else if (ch == '[') {
                // An unmatched '[' opens the array literal or index that encloses the operand, exactly like an unmatched '(':
                // "[x IS NULL]" -> "[IS_NULL(c.x)]".
                if (bracketDepth == 0) {
                    return index;
                }

                bracketDepth--;
                index--;
            } else if (ch == '}') {
                braceDepth++;
                index--;
            } else if (ch == '{') {
                if (braceDepth == 0) {
                    return index;
                }

                braceDepth--;
                index--;
            } else if (parenthesisDepth == 0 && bracketDepth == 0 && braceDepth == 0 && ch == '?') {
                // Stop only at a ternary conditional delimiter (flag ? x IS NULL : false). Cosmos's coalesce operator (x ?? y IS NULL)
                // and a positional placeholder in operand position ("? IS NULL", "(? IS NULL OR t = ?)", "t.a + ? IS NULL",
                // "t.a ?? ? IS NULL") stay inside the operand: stopping at a placeholder would leave an empty operand, so the
                // IS NULL is not rewritten and Cosmos DB rejects the query.
                final int runStart = startOfCosmosQuestionMarkRun(sb, index - 1);

                if (index - runStart == 1 && isCosmosTernaryDelimiter(sb, index - 1)) {
                    return skipCosmosWhitespace(sb, index);
                }

                index = runStart;
            } else if ((ch == '<' || ch == '>') && (index >= 2 && sb.charAt(index - 2) == ch || index < sb.length() && sb.charAt(index) == ch)) {
                // A doubled '<'/'>' is a shift operator (<<, >>, >>>), which binds tighter than IS NULL and stays inside the operand:
                // "x >> 1 IS NULL" -> IS_NULL(c.x >> 1), not "c.x >> IS_NULL(1)". Skip the whole run of the same character.
                while (index > 0 && sb.charAt(index - 1) == ch) {
                    index--;
                }
            } else if (parenthesisDepth == 0 && bracketDepth == 0 && braceDepth == 0
                    && (ch == ',' || ch == ':' || ch == '=' || ch == '!' || ch == '<' || ch == '>')) {
                // Comparison/equality operators (=, !=, <, >, <=, >=, <>) end the operand, so IS NULL binds to the right-hand side
                // only: "flag = x IS NULL" -> "c.flag = IS_NULL(c.x)", "a > b IS NULL" -> "c.a > IS_NULL(c.b)". This deliberately
                // differs from ANSI SQL precedence (where IS binds looser than comparison): IS_NULL(c.flag = c.x) tests a boolean that
                // is never null, so the predicate would silently match nothing.
                return skipCosmosWhitespace(sb, index);
            } else {
                index--;
            }
        }

        return sb.length();
    }

    /**
     * Whether {@code sb[0, endIndex)} ends with the keywords that open a projection: {@code SELECT}, optionally
     * followed by any of {@code TOP n} (a number or {@code ?}), {@code DISTINCT} and {@code VALUE}, each at most once, in any case and
     * separated by whitespace, as in {@code (SELECT VALUE t.x IS NULL FROM t IN c.tags)}. A keyword after a {@code .} or {@code @} is
     * a name. A literal, parenthesized operand, parameter or unary operator can start immediately after a keyword.
     */
    private static boolean endsWithCosmosSelectClauseStart(final CharSequence sb, final int endIndex) {
        if (endIndex == 0) {
            return false;
        }

        if (!Character.isWhitespace(sb.charAt(endIndex - 1))) {
            // SELECT VALUE-1 and SELECT VALUE? start a projection without whitespace. Keep a
            // coalesce operator inside its operand instead of treating it as a placeholder.
            final char next = endIndex == sb.length() ? 0 : sb.charAt(endIndex);
            if ("([{'\"+-~@?".indexOf(next) < 0 || next == '?' && endIndex + 1 < sb.length() && sb.charAt(endIndex + 1) == '?') {
                return false;
            }
        }

        int end = endIndex;
        boolean expectTop = false;
        // the modifiers met so far: VALUE 1, DISTINCT 2, TOP 4
        int seen = 0;

        while (true) {
            end = skipBackCosmosWhitespace(sb, end, 0);

            int start = end;

            if (start > 0 && sb.charAt(start - 1) == '?' && (start == 1 || sb.charAt(start - 2) != '?')) {
                start--; // a TOP count placeholder
            } else {
                while (start > 0 && isCosmosNamePart(sb, start - 1)) {
                    start--;
                }
            }

            if (start == end || isQualifiedCosmosName(sb, start) || start > 0 && !Character.isWhitespace(sb.charAt(start - 1)) && sb.charAt(start - 1) != '(') {
                return false;
            }

            final String word = sb.subSequence(start, end).toString().toUpperCase(Locale.ROOT);

            // WHY each modifier at most once: a projection opens with each of TOP n, DISTINCT and VALUE once at most, and walking back
            // over any number of them would take a run of words named so ("value value ... value") time quadratic in its length.
            if (expectTop) {
                if (!"TOP".equals(word) || (seen & 4) != 0) {
                    return false;
                }

                expectTop = false;
                seen |= 4;
            } else if ("SELECT".equals(word)) {
                return true;
            } else if ("?".equals(word) || isAsciiInteger(word)) {
                expectTop = true;
            } else if ("VALUE".equals(word) && (seen & 1) == 0) {
                seen |= 1;
            } else if ("DISTINCT".equals(word) && (seen & 2) == 0) {
                seen |= 2;
            } else {
                return false;
            }

            if (start == 0 || sb.charAt(start - 1) == '(') {
                return false;
            }

            end = start;
        }
    }

    private static boolean isAsciiInteger(final String word) {
        return !word.isEmpty() && skipAsciiDigits(word, 0) == word.length();
    }

    /** The index of the first {@code ?} of the run of adjacent question marks that ends at {@code lastIndex}. */
    private static int startOfCosmosQuestionMarkRun(final CharSequence text, final int lastIndex) {
        int runStart = lastIndex;

        while (runStart > 0 && text.charAt(runStart - 1) == '?') {
            runStart--;
        }

        return runStart;
    }

    /**
     * Whether the standalone {@code ?} at {@code questionIndex} is a ternary conditional delimiter rather than a positional placeholder:
     * it follows a complete operand (a name, literal, closing bracket, quote, or placeholder; not an operator, a keyword such as AND, or
     * nothing) and is followed by text. A run of adjacent question marks pairs left to right like abacus-query and
     * {@link #rewritePositionalParameters} do ({@code ??} is coalesce, so an odd run ends with a placeholder after a coalesce). A single
     * {@code ?} before this one is a complete operand only if it is a placeholder, that is, if it is not itself a delimiter: in
     * {@code flag ? ? : b} (a raw subquery binding the true branch) the second {@code ?} is the placeholder.
     */
    private static boolean isCosmosTernaryDelimiter(final CharSequence text, final int questionIndex) {
        final int next = skipCosmosWhitespace(text, questionIndex + 1);

        if (next >= text.length()) {
            return false; // trailing: the placeholder is the (last part of the) IS NULL operand.
        }

        return followsTernaryCondition(text, questionIndex);
    }

    /**
     * Whether the standalone {@code ?} at {@code questionIndex} follows a complete operand that can serve as a ternary condition
     * (without inspecting what follows {@code questionIndex}).
     */
    private static boolean followsTernaryCondition(final CharSequence text, final int questionIndex) {
        // delimiter(q) = completesOperand(token before q); for a single '?' p before q, completesOperand(p) = !delimiter(p). Walk such
        // a whitespace-separated chain of single question marks iteratively (each one is followed by text: the next '?'), flipping the
        // answer once per step, down to the first other token.
        boolean flipped = false;
        int current = questionIndex;

        while (true) {
            final int previous = skipBackCosmosWhitespace(text, current, 0) - 1;

            if (previous < 0) {
                return flipped;
            }

            final char previousChar = text.charAt(previous);

            if (previousChar == '?') {
                final int runStart = startOfCosmosQuestionMarkRun(text, previous);

                if (runStart == previous) {
                    flipped = !flipped;
                    current = previous;
                    continue;
                }

                // An odd run ends with a single placeholder after a coalesce, a complete operand; an even run is all coalesce operators.
                return ((previous - runStart) % 2 == 0) != flipped;
            }

            if (previousChar == ')' || previousChar == ']' || previousChar == '}' || previousChar == '\'' || previousChar == '"') {
                return !flipped;
            }

            if (!isCosmosNamePart(text, previous)) {
                return flipped; // an operator, comma, colon, or opening bracket introduces an operand.
            }

            int tokenStart = previous;

            while (tokenStart > 0 && isCosmosNamePart(text, tokenStart - 1)) {
                tokenStart--;
            }

            // A path segment (c.and) or parameter (@p0) is a name, whatever its spelling.
            if (isQualifiedCosmosName(text, tokenStart)) {
                return !flipped;
            }
            final String word = text.subSequence(tokenStart, previous + 1).toString().toUpperCase(Locale.ROOT);
            if ("IS".equals(word)) {
                // IS starts a bound comparison only after an operand. Otherwise it is
                // itself a name. Look past it iteratively, just as for a preceding '?'.
                flipped = !flipped;
                current = tokenStart;
                continue;
            }
            return !COSMOS_KEYWORDS_BEFORE_OPERAND.contains(word) != flipped;
        }
    }

    /**
     * Whether {@code sb[0, endIndex)} ends with WHERE, AND, OR, BETWEEN, unary NOT, ORDER BY, or GROUP BY (any case) as whole tokens: not part of
     * a longer identifier, not a property after a path separator, and not followed by an identifier character.
     */
    private static boolean endsWithOperandBoundary(final StringBuilder sb, final int endIndex) {
        if (endIndex < sb.length() && isCosmosNamePart(sb, endIndex)) {
            return false;
        }

        for (final String keyword : COSMOS_OPERAND_BOUNDARIES) {
            if (endsWithWholeKeyword(sb, endIndex, keyword)) {
                return true;
            }
        }

        if (endsWithWholeKeyword(sb, endIndex, "NOT")) {
            // Splitting a negated predicate at NOT would generate invalid SQL such as x NOT IS_NULL(IN (...)).
            final int next = skipCosmosWhitespace(sb, endIndex);
            return !startsWithCosmosKeyword(sb, next, "IN") && !startsWithCosmosKeyword(sb, next, "LIKE");
        }

        if (endsWithWholeKeyword(sb, endIndex, "BY")) {
            final int byStart = endIndex - "BY".length();
            final int beforeBy = skipBackCosmosWhitespace(sb, byStart, 0);

            return beforeBy < byStart && (endsWithWholeKeyword(sb, beforeBy, "ORDER") || endsWithWholeKeyword(sb, beforeBy, "GROUP"));
        }

        return false;
    }

    private static boolean startsWithCosmosKeyword(final StringBuilder sb, final int start, final String keyword) {
        final int end = start + keyword.length();
        return end <= sb.length() && endsWith(sb, end, keyword) && (end == sb.length() || !isCosmosNamePart(sb, end));
    }

    private static boolean endsWithWholeKeyword(final StringBuilder sb, final int endIndex, final String keyword) {
        final int startIndex = endIndex - keyword.length();

        return startIndex >= 0 && endsWith(sb, endIndex, keyword)
                && (startIndex == 0 || !isCosmosNamePart(sb, startIndex - 1) && !isQualifiedCosmosName(sb, startIndex));
    }

    /**
     * Case-insensitive suffix test, matching the {@code regionMatches(true, ...)} keyword detection used
     * elsewhere in this class. A case-sensitive test here would fail to recognize a lower/mixed-case
     * {@code and}/{@code or}/{@code not} in a caller-supplied raw expression as a clause boundary, and the
     * operand scan would then swallow the preceding predicate.
     */
    private static boolean endsWith(final StringBuilder sb, final int endIndex, final String value) {
        final int startIndex = endIndex - value.length();

        if (startIndex < 0) {
            return false;
        }

        for (int i = 0; i < value.length(); i++) {
            if (Character.toUpperCase(sb.charAt(startIndex + i)) != Character.toUpperCase(value.charAt(i))) {
                return false;
            }
        }

        return true;
    }

    private static int indexOfTopLevelKeyword(final String sql, final int fromIndex, final String keyword) {
        return findTopLevelToken(sql, fromIndex, sql.length(), keyword, false);
    }

    /** Skips nested expressions, quoted tokens and operand names after {@code ??} or {@code :} when locating a clause, alias or projection separator. */
    private static int findTopLevelToken(final String sql, final int fromIndex, final int end, final String keyword, final boolean last) {
        final int limit = end - keyword.length();
        int match = -1;
        int parenDepth = 0;
        int bracketDepth = 0;
        int braceDepth = 0;

        for (int i = fromIndex; i <= limit; i++) {
            final char ch = sql.charAt(i);

            if (ch == '\'' || ch == '"') {
                i = quotedTokenEnd(sql, i, end) - 1;
            } else if (ch == '(') {
                parenDepth++;
            } else if (ch == ')' && parenDepth > 0) {
                parenDepth--;
            } else if (ch == '[') {
                bracketDepth++;
            } else if (ch == ']' && bracketDepth > 0) {
                bracketDepth--;
            } else if (ch == '{') {
                braceDepth++;
            } else if (ch == '}' && braceDepth > 0) {
                braceDepth--;
            } else if (parenDepth == 0 && bracketDepth == 0 && braceDepth == 0 && sql.startsWith(keyword, i)) {
                // In "a ? b: FROM FROM t c" or "a ?? FROM FROM t c" the first FROM is the missing operand.
                final int previousEnd = skipBackCosmosWhitespace(sql, i, fromIndex);
                if (previousEnd > fromIndex && (sql.charAt(previousEnd - 1) == ':' || endsWithCosmosCoalesce(sql, previousEnd, fromIndex))) {
                    continue;
                }

                if (!last) {
                    return i;
                }
                match = i;
            }
        }

        return match;
    }

    /**
     * Rewrites a generated projection as a Cosmos VALUE object.
     *
     * @param columnNames the column names {@link #toCosmosColumnNames} rewrote in {@code sp} (may be {@code null})
     * @throws IllegalStateException if the generated query lacks the expected SELECT/FROM structure or a selection cannot be a member
     *         of the VALUE object (see {@link #appendCosmosProjectionEntry})
     */
    private static SP toCosmosProjection(final SP sp, final Collection<String> selectPropNames, final List<String> columnNames, final NamingPolicy namingPolicy)
            throws IllegalStateException {
        // SqlBuilder uses quoted SQL aliases (AS "property"), which Cosmos DB does not accept.
        // A VALUE object projection both uses valid Cosmos syntax and preserves Java property names
        // when the configured naming policy maps the stored field to a different identifier.
        final String query = sp.query();
        final String selectPrefix = "SELECT ";
        final int fromIndex = indexOfTopLevelKeyword(query, selectPrefix.length(), " FROM ");

        if (!query.startsWith(selectPrefix) || fromIndex < 0) {
            throw new IllegalStateException("Unexpected generated SELECT query: " + query);
        }

        if (isWildcardProjection(query, selectPrefix.length(), fromIndex)) {
            return sp;
        }

        // The builder emits one item per selection in encounter order. Matching by position keeps distinct keys
        // when two spellings render identically and prevents a split expression from borrowing a sibling's key.
        final Iterator<String> selections = selectPropNames.iterator();
        final StringBuilder sb = new StringBuilder(query.length() + 16).append("SELECT VALUE { ");
        int itemStart = selectPrefix.length();

        while (true) {
            final int comma = findTopLevelToken(query, itemStart, fromIndex, ",", false);
            final int itemEnd = comma < 0 ? fromIndex : comma;
            final int aliasIndex = lastIndexOfTopLevelAs(query, itemStart, itemEnd);

            if (!selections.hasNext()) {
                throw new IllegalStateException("Unexpected generated projection: " + query.substring(itemStart, itemEnd));
            }

            appendCosmosProjectionEntry(sb, query, itemStart, itemEnd, itemStart > selectPrefix.length(), aliasIndex, selections.next(), columnNames,
                    namingPolicy);

            if (comma < 0) {
                break;
            }

            itemStart = comma + 1 < fromIndex && query.charAt(comma + 1) == ' ' ? comma + 2 : comma + 1;
        }

        if (selections.hasNext()) {
            throw new IllegalStateException("Missing generated projection: " + selections.next());
        }

        sb.append(" }").append(query, fromIndex, query.length());

        return new SP(sb.toString(), sp.parameters());
    }

    private static boolean isWildcardProjection(final String query, final int start, final int end) {
        final int star = skipCosmosWhitespace(query, start);

        return star < end && query.charAt(star) == '*' && skipBackCosmosWhitespace(query, end, star) == star + 1;
    }

    /**
     * Appends one {@code "key": expression} member of the VALUE object. An expression with SqlBuilder's quoted alias
     * ({@code c.x AS "x"}) is keyed by that alias; so is a selection whose names {@link #mapCosmosNamesLeftAsWritten} mapped
     * ({@code [firstName, id]}, which the builder copies as written and without an alias), which got the same alias there. An
     * expression without an alias is one the SQL builder emitted as selected, apart from its whitespace, and that needed no mapping,
     * because it names no property of the entity and no name the naming policy converts ({@code flag ? a : b}, {@code [1, 2]}); the
     * selected text is the key, as it would be the SQL builder's implicit alias. Either expression is then qualified like a WHERE condition
     * ({@link #qualifyCosmosIdentifiers}), which qualifies the names that are still bare: names that are not properties of the
     * entity. A property name is never qualified as written here: the SQL builder mapped it, or, where the builder copies text
     * (inside an array literal, glued to a ternary {@code :} as in {@code flag?a:b}, which it reads as a named parameter),
     * {@link #mapCosmosNamesLeftAsWritten} did.
     *
     * @param selection the corresponding selection before name conversion
     * @param columnNames the non-path column names that may have been rewritten as bracket accessors
     * @throws IllegalStateException if the expression is empty or a wildcard ({@code *}, {@code c.*}), which a VALUE object cannot
     *         hold, has an alias that is not a single quoted identifier, or has no alias and matches neither the
     *         selected expression nor its column-name rewrite ({@link #equalsExceptCosmosWhitespace})
     */
    private static void appendCosmosProjectionEntry(final StringBuilder sb, final String query, final int start, final int end, final boolean prependComma,
            final int aliasIndex, final String selection, final List<String> columnNames, final NamingPolicy namingPolicy) {
        if (aliasIndex < 0) {
            final int s = Math.min(skipCosmosWhitespace(query, start), end);
            final int e = skipBackCosmosWhitespace(query, end, s);

            // Only a selection the SQL builder emitted as selected, apart from its whitespace, is taken as raw text. A part of one
            // selected text that holds a top-level comma ("id, name" renders c.id, c.name AS "id, name") is not, and would be keyed by
            // its rendered text.
            final String rendered = query.substring(s, e);
            final String selectedText = stripSqlWhitespace(selection);
            final boolean matches = equalsExceptCosmosWhitespace(rendered, selectedText)
                    || columnNames != null && equalsExceptCosmosWhitespace(rendered, rewriteCosmosColumnNames(selectedText, columnNames, null, false, false));

            if (s == e || !matches || isWildcardProjectionExpression(query, s, e)) {
                throw new IllegalStateException("Unexpected generated projection: " + query.substring(start, end));
            }

            sb.append(prependComma ? ", \"" : "\"");
            appendCosmosJsonStringContent(sb, selectedText, 0, selectedText.length(), false);
            sb.append("\": ").append(qualifyCosmosIdentifiers(rendered, 0, namingPolicy));
            return;
        }

        final int aliasStart = aliasIndex + 4;

        if (aliasIndex <= start || aliasStart >= end - 1 || query.charAt(aliasStart) != '"' || query.charAt(end - 1) != '"'
                || !isSingleSqlQuotedIdentifier(query, aliasStart, end) || isWildcardProjectionExpression(query, start, aliasIndex)) {
            throw new IllegalStateException("Unexpected generated projection: " + query.substring(start, end));
        }

        sb.append(prependComma ? ", \"" : "\"");
        final String selectedText = stripSqlWhitespace(selection);

        // WHY: an alias made from the generated text (keySelectionByItsText) has the whitespace the SQL builder collapsed
        // ("[price]  = [1]" became "[price] = [1]"), but the member is keyed by the text as selected.
        if (equalsExceptCosmosWhitespace(query.substring(aliasStart + 1, end - 1).replace("\"\"", "\""), selectedText)) {
            appendCosmosJsonStringContent(sb, selectedText, 0, selectedText.length(), false);
        } else {
            // Unescape SQL doubled quotes ("") from SqlBuilder's identifier alias.
            appendCosmosJsonStringContent(sb, query, aliasStart + 1, end - 1, true);
        }

        sb.append("\": ").append(qualifyCosmosIdentifiers(query.substring(start, aliasIndex), 0, namingPolicy));
    }

    /**
     * Whether {@code generated}, a selection as the SQL builder rendered it, is {@code selected} apart from whitespace: a run of
     * whitespace in one stands where a run stands in the other. String literals must be the same.
     */
    private static boolean equalsExceptCosmosWhitespace(final String generated, final String selected) {
        // WHY: the SQL builder writes each whitespace run between two tokens as one space, and it adds no alias to a selection it changed
        // in no other way, so "c.price\n* 2" comes back as "c.price * 2".
        if (generated.equals(selected)) {
            return true;
        }

        final int generatedLen = generated.length();
        final int selectedLen = selected.length();
        int i = 0;
        int j = 0;

        while (i < generatedLen && j < selectedLen) {
            final char ch = generated.charAt(i);
            final boolean space = isSqlWhitespace(ch);

            if (space != isSqlWhitespace(selected.charAt(j))) {
                return false;
            } else if (space) {
                while (i < generatedLen && isSqlWhitespace(generated.charAt(i))) {
                    i++;
                }

                while (j < selectedLen && isSqlWhitespace(selected.charAt(j))) {
                    j++;
                }
            } else {
                final int end = ch == '\'' || ch == '"' ? cosmosStringEnd(generated, i, generatedLen) : i + 1;

                if (!selected.regionMatches(j, generated, i, end - i)) {
                    return false;
                }

                j += end - i;
                i = end;
            }
        }

        return i == generatedLen && j == selectedLen;
    }

    /** {@code text} without the {@link #isSqlWhitespace} characters at its ends, which the SQL builder drops ({@code strip()} keeps a no-break space). */
    private static String stripSqlWhitespace(final String text) {
        int start = 0;
        int end = text.length();

        while (start < end && isSqlWhitespace(text.charAt(start))) {
            start++;
        }

        while (end > start && isSqlWhitespace(text.charAt(end - 1))) {
            end--;
        }

        return text.substring(start, end);
    }

    /** Whether {@code ch} separates tokens for the SQL builder: whitespace, or a space character such as a no-break space. */
    private static boolean isSqlWhitespace(final char ch) {
        return Character.isWhitespace(ch) || Character.isSpaceChar(ch);
    }

    /**
     * Whether {@code query[start, end)} is a wildcard projection expression ({@code *}, {@code c.*}, {@code c . *}),
     * which cannot be a member of a Cosmos {@code SELECT VALUE} object.
     */
    private static boolean isWildcardProjectionExpression(final String query, final int start, final int end) {
        final int s = skipCosmosWhitespace(query, start);
        final int e = skipBackCosmosWhitespace(query, end, s);

        if (s >= e || query.charAt(e - 1) != '*') {
            return false;
        }

        if (e - s == 1) {
            return true;
        }

        final int beforeStar = skipBackCosmosWhitespace(query, e - 1, s) - 1;
        return beforeStar >= s && query.charAt(beforeStar) == '.';
    }

    /**
     * Appends {@code text[from, to)} as the content of a JSON string literal: {@code \} and {@code "} are escaped, and so is a control
     * character, which a Cosmos DB string literal cannot hold unescaped. With {@code unescapeDoubledQuotes}, a doubled {@code ""} (SQL
     * identifier escaping) is one quote.
     */
    private static void appendCosmosJsonStringContent(final StringBuilder sb, final String text, final int from, final int to,
            final boolean unescapeDoubledQuotes) {
        for (int i = from; i < to; i++) {
            final char ch = text.charAt(i);

            if (ch == '"' && unescapeDoubledQuotes && i + 1 < to && text.charAt(i + 1) == '"') {
                sb.append("\\\"");
                i++;
            } else if (ch == '\\' || ch == '"') {
                sb.append('\\').append(ch);
            } else if (ch < 0x20) {
                sb.append("\\u00").append(Character.forDigit(ch >> 4, 16)).append(Character.forDigit(ch & 0xf, 16));
            } else {
                sb.append(ch);
            }
        }
    }

    private static int lastIndexOfTopLevelAs(final String sql, final int start, final int end) {
        return findTopLevelToken(sql, start, end, " AS ", true);
    }

    /**
     * Whether the {@code "} at {@code quoteIndex} of {@code sql} opens the SQL builder's quoted alias ({@code c.x AS "x"}): a SQL
     * identifier, in which a quote is escaped by doubling it and {@code \} is an ordinary character, unlike a Cosmos DB string literal
     * with its JSON-style backslash escapes. Only the generated query before {@link #toCosmosProjection} holds such aliases.
     */
    private static boolean opensSqlQuotedAlias(final String sql, final int quoteIndex) {
        return sql.charAt(quoteIndex) == '"' && quoteIndex >= 4 && sql.startsWith(" AS ", quoteIndex - 4);
    }

    private static boolean isSingleSqlQuotedIdentifier(final String sql, final int quoteStart, final int quoteEndExclusive) {
        for (int i = quoteStart + 1; i < quoteEndExclusive - 1; i++) {
            if (sql.charAt(i) == '"') {
                if (i + 1 >= quoteEndExclusive - 1 || sql.charAt(i + 1) != '"') {
                    return false;
                }

                i++;
            }
        }

        return true;
    }

    /**
     * A {@link SqlBuilder} that resolves the properties of the queried entity through a Cosmos-specific mapping
     * ({@link #cosmosPropColumnInfoMap}) where the SQL builder's own mapping names something no document has, or something that
     * cannot be told from other text once it is rendered:
     * <ul>
     * <li>a path through a bean-typed (sub-entity) property ({@code homeAddress.city}), which the builder maps to the sub-entity
     * class's table name ({@code address.city}), is the document path {@code c.homeAddress.city};</li>
     * <li>a path through a collection or an array of beans ({@code homes.city}) is rejected at the moment the builder resolves it
     * ({@link CosmosPathMap});</li>
     * <li>a property whose {@code @Column} name is a number the builder writes without the alias ({@code 1.5}, {@code .5},
     * {@code +7}) is the bracket accessor ({@code c["1.5"]}), and the column name itself is no key, so the same text written by the
     * user is the number;</li>
     * <li>a non-path member containing a quote is a bracket accessor before SQL validation, e.g.
     * {@code @Column("o'clock")} becomes {@code c["o'clock"]};</li>
     * <li>a path the builder would write by the naming policy alone can still use the
     * {@code @Column} name of each property on it ({@code meta.k} with {@code @Column(name = "m") Map meta} is {@code c.m.k};
     * {@link #columnPath}).</li>
     * </ul>
     * Only {@link #prepareQuery} creates it, and only for an entity that needs such a mapping.
     */
    private static final class CosmosSqlBuilder extends SqlBuilder {

        // An array starts a new scope for the subquery example. Keep its bound element type so
        // a nested path can continue without rescanning the prefix or losing the owner's arguments.
        private record PathEnd(int arrayIndex, Type<?> element) {
            private static final PathEnd COMPLETE = new PathEnd(-1, null);
            private static final PathEnd UNRESOLVED = new PathEnd(-2, null);
        }

        /**
         * The mapping of an entity class under a naming policy: {@link #cosmosPropColumnInfoMap} ({@code null} if the SQL builder's own
         * mapping needs no change) and, if a path of the class can run through a collection or an array of beans at all, the map
         * behind it, which tells such a path ({@code null} otherwise). Immutable.
         */
        record Mapping(ImmutableMap<String, ColumnInfo> map, CosmosPathMap arrayPathMap) {

            /** Whether {@code propPath} is a path of the class through a collection or an array of beans, which a lookup rejects. */
            boolean isArrayPath(final String propPath) {
                return arrayPathMap != null && arrayPathMap.isArrayPath(propPath);
            }
        }

        private static final Mapping NO_MAPPING = new Mapping(null, null);

        /**
         * The map behind {@link Mapping#map} of an entity with a bean, collection-of-beans or array-of-beans property, or with a
         * property whose path is written otherwise than the SQL builder writes it ({@link #isColumnPathRoot}). For the former
         * ({@code rejectsArrayPaths}), the lookup of a key that is a path through a collection or an array of beans ({@code homes.city}
         * on a property {@code List<Address> homes} or {@code Address[] homes}) throws the rejection ({@link #arrayPathRejection}). For
         * the latter ({@code resolvesColumnPaths}), the lookup of a key that has no entry and is a plain dotted name not starting with
         * the item alias ({@link #isPlainSqlDottedName}; never a whole selected expression, which the builder also looks up as one key)
         * resolves a known document path when its stored name differs from the default rendering
         * ({@link #columnPath}). Unknown members keep the normal SQL builder rendering.
         *
         * <p>Check array paths only when a dotted name has no direct entry. The walk follows the supplied name
         * through the current bean and element types. It handles recursive classes and inherited element types
         * without enumerating every possible path or caching names taken from query text.</p>
         *
         * <p>WHY a throwing lookup: the SQL builder resolves every name of the queried entity (the property of a value condition, a
         * name spelled in a raw expression, an alias-qualified name {@code c.homes.city}) by one {@code get} on this map, or on the
         * same map registered for the alias, and renders what it gets. The lookup is therefore the moment such a path is known to be
         * resolved, and nothing has to be read back from generated text, where a {@code @Column} name, literal or comment could be
         * mistaken for it. The exception leaves the builder through {@code from}/{@code where}, inside the release-guarding
         * {@code try} of {@link #prepareQuery}, and the cached map keeps no per-query state. Only {@code get} and
         * {@code getOrDefault} reject: {@code containsKey} and iteration resolve nothing.</p>
         */
        private static final class CosmosPathMap extends HashMap<String, ColumnInfo> {
            private static final long serialVersionUID = 1L;

            private final Class<?> targetClass;
            private final NamingPolicy namingPolicy;
            private final boolean rejectsArrayPaths;
            private final boolean resolvesColumnPaths;

            CosmosPathMap(final Map<String, ColumnInfo> map, final Class<?> targetClass, final NamingPolicy namingPolicy, final boolean rejectsArrayPaths,
                    final boolean resolvesColumnPaths) {
                super(map);
                this.targetClass = targetClass;
                this.namingPolicy = namingPolicy;
                this.rejectsArrayPaths = rejectsArrayPaths;
                this.resolvesColumnPaths = resolvesColumnPaths;
            }

            @Override
            public ColumnInfo get(final Object key) {
                final ColumnInfo columnInfo = super.get(key);

                if (columnInfo != null || !(key instanceof final String name) || name.indexOf('.') <= 0) {
                    return columnInfo;
                }
                final PathKind kind = rejectsArrayPaths ? classifyPath(targetClass, name) : PathKind.DOCUMENT;
                if (kind == PathKind.ARRAY) {
                    throw arrayPathRejection(targetClass, name, namingPolicy, null);
                }

                // An unknown name keeps the builder's rendering. Do not walk the bean again, format the
                // whole expression or allocate a second copy just to discover that nothing changed.
                return kind == PathKind.DOCUMENT && resolvesColumnPaths && isPlainSqlDottedName(name) ? columnPath(targetClass, name, namingPolicy) : null;
            }

            /**
             * Whether {@code key} is a dotted name the SQL builder resolves as one: name characters ({@link #isSqlNameChar}, no
             * digit first, no <code>${</code>) and single dots between them, whose first segment is not the item alias.
             */
            private static boolean isPlainSqlDottedName(final String key) {
                // WHY: the builder also looks up a whole selected expression ("meta.k = 1") as one key before it reads its names, which
                // is no path. A key that starts with the item alias (c.firstName) is alias-qualified: the builder looks it up again
                // without the alias, so a property named c must not take it.
                final int len = key.length();
                final int firstDot = key.indexOf('.');

                // (an empty key: the builder looks a name like "c. meta.k" up without its alias, which can leave nothing)
                if (len == 0) {
                    return false;
                }

                final char first = key.charAt(0);

                // (any name character may start a property name, also '$' or a non-ASCII letter: $d.k for a property $d)
                if (firstDot <= 0 || !isSqlNameChar(first) || first >= '0' && first <= '9' || first == '$' && key.charAt(1) == '{' || key.charAt(len - 1) == '.'
                        || key.startsWith(COSMOS_ALIAS + ".")) {
                    return false;
                }

                for (int i = 1; i < len; i++) {
                    final char ch = key.charAt(i);

                    if (ch == '.' ? key.charAt(i - 1) == '.' : !isSqlNameChar(ch) || ch == '$' && i + 1 < len && key.charAt(i + 1) == '{') {
                        return false;
                    }
                }

                return true;
            }

            /** Whether a lookup of {@code propPath} throws the rejection. */
            boolean isArrayPath(final String propPath) {
                return !containsKey(propPath) && classifyPath(targetClass, propPath) == PathKind.ARRAY;
            }

            @Override
            public ColumnInfo getOrDefault(final Object key, final ColumnInfo defaultValue) {
                final ColumnInfo columnInfo = get(key);

                return columnInfo == null ? defaultValue : columnInfo;
            }
        }

        // WHY: building the mapping copies the builder's whole map and walks each sub-entity path, about the time it takes to prepare
        // the query. It depends only on the class and the naming policy, so it is kept per class (ClassValue: no class-loader
        // pinning), one slot per naming policy. AtomicReferenceArray safely publishes CosmosPathMap (which extends HashMap and has
        // non-final superclass fields) across threads.
        private static final ClassValue<AtomicReferenceArray<Mapping>> MAPPINGS = new ClassValue<>() {
            @Override
            protected AtomicReferenceArray<Mapping> computeValue(final Class<?> type) {
                return new AtomicReferenceArray<>(NamingPolicy.values().length);
            }
        };

        /** The cached {@link Mapping} of {@code targetClass} under {@code namingPolicy}; never {@code null}. */
        static Mapping mapping(final Class<?> targetClass, final NamingPolicy namingPolicy) {
            if (targetClass == null) {
                return NO_MAPPING;
            }

            final AtomicReferenceArray<Mapping> slots = MAPPINGS.get(targetClass);
            final int ordinal = namingPolicy.ordinal();
            Mapping mapping = slots.get(ordinal);

            if (mapping == null) {
                mapping = cosmosPropColumnInfoMap(targetClass, namingPolicy);
                if (!slots.compareAndSet(ordinal, null, mapping)) {
                    mapping = slots.get(ordinal);
                }
            }

            return mapping;
        }

        /**
         * What the column-name pass ({@link #toCosmosColumnNames}) needs of an entity class under a naming policy: the column names
         * written with the bracket accessor ({@link #nonPathCosmosColumnNames}; unmodifiable, {@code null} if there are none), the
         * FROM clause the SQL builder generates for a {@code @Table} name ({@code null} without one), and whether that source is not
         * a valid Cosmos FROM source and should be dropped to {@code FROM c} before later passes (any {@code @Table} name that is
         * neither a plain non-reserved identifier nor a parenthesized subquery source whose string literals all close, see
         * {@link CosmosContainerExecutor#closesCosmosQuotes}). Immutable.
         */
        record ColumnNames(List<String> names, String fromClause, boolean dropFromSource) {
        }

        /** A class without mapped properties: a {@code Map}, or no bean class. */
        private static final ColumnNames NO_COLUMN_NAMES = new ColumnNames(null, null, false);

        // WHY: the column names and the FROM clause depend only on the class and the naming policy too. They are kept like MAPPINGS, but
        // in a cache of their own because they are read at another point of prepareQuery: after the SQL builder has validated and
        // built the query, so that a class the builder rejects fails there and not while this is computed.
        private static final ClassValue<AtomicReferenceArray<ColumnNames>> COLUMN_NAMES = new ClassValue<>() {
            @Override
            protected AtomicReferenceArray<ColumnNames> computeValue(final Class<?> type) {
                return new AtomicReferenceArray<>(NamingPolicy.values().length);
            }
        };

        /** The cached {@link ColumnNames} of {@code targetClass} under {@code namingPolicy}; never {@code null}. */
        static ColumnNames columnNames(final Class<?> targetClass, final NamingPolicy namingPolicy) {
            if (targetClass == null || Map.class.isAssignableFrom(targetClass) || !Beans.isBeanClass(targetClass)) {
                return NO_COLUMN_NAMES;
            }

            final AtomicReferenceArray<ColumnNames> slots = COLUMN_NAMES.get(targetClass);
            final int ordinal = namingPolicy.ordinal();
            ColumnNames columnNames = slots.get(ordinal);

            if (columnNames == null) {
                final BeanInfo beanInfo = ParserUtil.getBeanInfo(targetClass);
                final String tableName = beanInfo.tableName.isPresent() ? beanInfo.tableName.get() : null;
                final List<String> names = nonPathCosmosColumnNames(targetClass, namingPolicy);

                // Only a @Table name can differ from a plain identifier; drop any invalid Cosmos FROM source here so names
                // such as "my WHERE table", "sales (v2", or "IS NAN" cannot confuse later passes.
                columnNames = new ColumnNames(names == null ? null : Collections.unmodifiableList(names),
                        tableName == null ? null : " FROM " + tableName + " " + COSMOS_ALIAS,
                        tableName != null && !(isPlainCosmosIdentifier(tableName) && !isCosmosReservedWord(tableName)
                                || isParenthesizedCosmosSource(tableName) && closesCosmosQuotes(tableName)));
                if (!slots.compareAndSet(ordinal, null, columnNames)) {
                    columnNames = slots.get(ordinal);
                }
            }

            return columnNames;
        }

        /**
         * The text the SQL builder renders for {@code word}, a name of a raw expression (dots included: {@code firstName},
         * {@code homeAddress.city}, {@code c.firstName}), when it maps the names of the queried entity through
         * {@code propColumnInfoMap} under the item alias: the same lookups in the same order as the builder's own
         * {@code normalizeColumnName(ImmutableMap, String)}, which cannot be called without a builder. A property is its column,
         * after the alias unless the mapping holds the whole reference; an alias-qualified name is looked up without the alias; any
         * other name is converted by the naming policy (a SQL keyword stays as written).
         *
         * @param propColumnInfoMap the mapping the builder uses for the queried class ({@code null} for a class without one)
         * @throws IllegalArgumentException if {@code word} is a path through a collection or an array of beans
         *         ({@link CosmosPathMap})
         */
        static String renderedName(final ImmutableMap<String, ColumnInfo> propColumnInfoMap, final String word, final NamingPolicy namingPolicy)
                throws IllegalArgumentException {
            final String aliasPrefix = COSMOS_ALIAS + ".";

            if (propColumnInfoMap != null) {
                ColumnInfo columnInfo = propColumnInfoMap.get(word);

                if (columnInfo == null && word.length() > aliasPrefix.length() && word.startsWith(aliasPrefix)) {
                    columnInfo = propColumnInfoMap.get(word.substring(aliasPrefix.length()));
                }

                if (columnInfo != null) {
                    return columnInfo.isUnqualified() ? aliasPrefix + columnInfo.columnName() : columnInfo.columnName();
                }
            }

            return word.length() > aliasPrefix.length() && word.startsWith(aliasPrefix)
                    ? aliasPrefix + normalizeColumnName(word.substring(aliasPrefix.length()), namingPolicy)
                    : normalizeColumnName(word, namingPolicy);
        }

        private final Class<?> mappedClass;
        private final ImmutableMap<String, ColumnInfo> mappedPropColumnInfoMap;
        // State of one retry of appendStringExpr with rendered column names hidden from the SQL builder's quote check.
        // Lazily allocated only if quote-safe retry is triggered.
        private boolean quoteSafeRendering;
        private String mappedNamePlaceholderPrefix;
        private Map<String, String> mappedNameOriginals;

        /**
         * A rendered Cosmos path can contain quoted keys whose escaping differs from SQL. If validation of the
         * complete expression fails, retry with the mapped paths hidden behind plain identifiers, then restore
         * their exact text. The mapping itself must already be valid when the builder checks each column.
         */
        @Override
        protected void appendStringExpr(final String expr, final boolean isFromAppendColumn) {
            final int start = _sb.length();

            try {
                super.appendStringExpr(expr, isFromAppendColumn);
                return;
            } catch (final IllegalArgumentException e) {
                if (isFromAppendColumn || e.getMessage() == null || !e.getMessage().contains("unterminated quoted literal or identifier")) {
                    throw e;
                }

                // The parent restored the buffer before throwing; keep that invariant if another build throws differently.
                _sb.setLength(start);
                final String prefix = mappedNamePlaceholderPrefix(expr);
                quoteSafeRendering = true;
                mappedNamePlaceholderPrefix = prefix;
                if (mappedNameOriginals == null) {
                    mappedNameOriginals = new HashMap<>();
                } else {
                    mappedNameOriginals.clear();
                }

                try {
                    super.appendStringExpr(expr, isFromAppendColumn);
                    if (!mappedNameOriginals.isEmpty()) {
                        restoreMappedNames(start, prefix, mappedNameOriginals);
                    }
                } finally {
                    quoteSafeRendering = false;
                    mappedNamePlaceholderPrefix = null;
                    mappedNameOriginals.clear();
                }
            }
        }

        @Override
        protected String normalizeColumnName(final ImmutableMap<String, ColumnInfo> propColumnNameMap, final String propName) {
            final String rendered = super.normalizeColumnName(propColumnNameMap, propName);

            if (!quoteSafeRendering || isPlainRenderedName(rendered)) {
                return rendered;
            }

            final String placeholder = mappedNamePlaceholderPrefix + mappedNameOriginals.size() + "__";
            mappedNameOriginals.put(placeholder, rendered);
            return placeholder;
        }

        private static String mappedNamePlaceholderPrefix(final String expr) {
            String prefix = "__cosmos_mapped_name_";

            while (expr.contains(prefix)) {
                prefix = "_" + prefix;
            }

            return prefix;
        }

        private static boolean isPlainRenderedName(final String name) {
            if (name.isEmpty()) {
                return false;
            }

            for (int i = 0; i < name.length(); i++) {
                final char ch = name.charAt(i);

                if (!(ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || ch == '_' || ch == '$' || ch == '.')) {
                    return false;
                }
            }

            return true;
        }

        private void restoreMappedNames(final int start, final String prefix, final Map<String, String> originals) {
            final String text = _sb.substring(start);
            final StringBuilder restored = new StringBuilder(text.length());
            int index = 0;

            while (index < text.length()) {
                final int placeholderStart = text.indexOf(prefix, index);

                if (placeholderStart < 0) {
                    restored.append(text, index, text.length());
                    break;
                }

                restored.append(text, index, placeholderStart);
                int digitsEnd = placeholderStart + prefix.length();

                while (digitsEnd < text.length() && Character.isDigit(text.charAt(digitsEnd))) {
                    digitsEnd++;
                }

                if (digitsEnd > placeholderStart + prefix.length() && text.startsWith("__", digitsEnd)) {
                    final String original = originals.get(text.substring(placeholderStart, digitsEnd + 2));

                    if (original != null) {
                        restored.append(original);
                        index = digitsEnd + 2;
                        continue;
                    }
                }

                restored.append(prefix);
                index = placeholderStart + prefix.length();
            }

            _sb.setLength(start);
            _sb.append(restored);
        }

        private CosmosSqlBuilder(final Dsl dsl, final Collection<String> propOrColumnNames, final Class<?> mappedClass,
                final ImmutableMap<String, ColumnInfo> mappedPropColumnInfoMap) {
            super(dsl.sqlDialect());

            this.mappedClass = mappedClass;
            this.mappedPropColumnInfoMap = mappedPropColumnInfoMap;
            // what Dsl.select(...) sets on the builder it creates
            _op = OperationType.QUERY;
            _propOrColumnNames = propOrColumnNames;
        }

        /**
         * {@code dsl.select(selectPropNames)} (or {@code dsl.select("*")} for an empty selection) with the same argument checks and
         * messages, creating a builder that maps the properties of {@code mappedClass} through {@code mappedPropColumnInfoMap}.
         *
         * @throws IllegalArgumentException if {@code selectPropNames} holds a null, empty or blank element
         */
        static SqlBuilder select(final Dsl dsl, final Collection<String> selectPropNames, final Class<?> mappedClass,
                final ImmutableMap<String, ColumnInfo> mappedPropColumnInfoMap) throws IllegalArgumentException {
            return new CosmosSqlBuilder(dsl, checkedSelection(selectPropNames), mappedClass, mappedPropColumnInfoMap);
        }

        @Override
        protected void setEntityClass(final Class<?> entityClass) {
            super.setEntityClass(entityClass);

            if (mappedClass.equals(entityClass) && _propColumnNameMap != null) {
                _propColumnNameMap = mappedPropColumnInfoMap;
            }
        }

        @Override
        protected void addPropColumnMapForAlias(final Class<?> entityClass, final String alias) {
            super.addPropColumnMapForAlias(entityClass, alias);

            // the mapping an alias-qualified name of a raw expression (c.homeAddress.city, c.rate) is resolved through
            if (mappedClass.equals(entityClass)) {
                _aliasPropColumnNameMap.put(alias, mappedPropColumnInfoMap);
            }
        }

        /**
         * Returns the SQL builder's property-to-column mapping of {@code targetClass} with the entries described at
         * {@link CosmosSqlBuilder} replaced, or {@link #NO_MAPPING} if the builder's own mapping needs no change (nearly every entity).
         *
         * <p>A path through a sub-entity property is written as the document has it: the item alias, then each property's name as a
         * top-level property is queried (its {@code @Column} name, else its name under the naming policy), with the bracket accessor
         * for a name that is not a plain identifier or is a reserved word.</p>
         *
         * <p>A nested {@code @Column} name that is itself a property path continues the path it is nested in, as written: on a
         * property of a sub-entity {@code home}, {@code @Column(name = "geo.city")} is {@code c.home.geo.city}. At the top level such a
         * name may start with the item alias, which the query keeps as the alias ({@code @Column(name = "c.geo.city")} is
         * {@code c.geo.city}, {@code @Column(name = "c[\"first.name\"]")} is {@code c["first.name"]}), and the class of a nested property
         * may be queried on its own too. So a leading {@code c.} or {@code c[} of a nested column name is the alias as well, not a
         * member named {@code c}: it is dropped, and the rest continues the nested path ({@code c.home.geo.city},
         * {@code c.home["first.name"]}). A column named just {@code c} is the member {@code c} ({@code c.home.c}), as it is at the top
         * level ({@code c.c}).</p>
         *
         * <p>The builder only enumerates some paths through collections and can infer the wrong element
         * from a subclass's parameters. Remove these entries so {@link CosmosPathMap} checks all such paths
         * using the declared element type. An explicit {@code @Column} or a map ends the array check.
         * The rest of its path follows the naming policy, as described in {@link #columnPath}.</p>
         */
        static Mapping cosmosPropColumnInfoMap(final Class<?> targetClass, final NamingPolicy namingPolicy) {
            if (targetClass == null || Map.class.isAssignableFrom(targetClass) || !Beans.isBeanClass(targetClass)) {
                return NO_MAPPING;
            }

            final BeanInfo beanInfo = pathRoot(targetClass);
            // Inspect only the root. Nested paths are resolved on demand, even when two classes refer to one another.
            boolean arrayPathsPossible = false;
            boolean columnPathsPossible = false;
            boolean preMappedColumn = false;

            for (final PropInfo rawProperty : beanInfo.propInfoList) {
                final PropInfo property = ContainerTypes.boundedProperty(beanInfo, rawProperty);
                // BeanInfo can recognize a raw bounded superclass property as a sub-entity even when @Table excludes it.
                // Check only mapped properties, including bounds that need resolving before their bean or array type is known.
                arrayPathsPossible = arrayPathsPossible
                        || (rawProperty.isSubEntity || isBeanArray(property) || !property.isMarkedAsColumn && isPathBean(property.type))
                                && isMappedProperty(targetClass, property);
                columnPathsPossible = columnPathsPossible || isColumnPathRoot(targetClass, property, namingPolicy);
                if (arrayPathsPossible && columnPathsPossible) {
                    break;
                }
                preMappedColumn = preMappedColumn || property.columnName.isPresent() && isPreMappedBracketColumn(property.columnName.get());
            }

            if (!arrayPathsPossible && !columnPathsPossible && !preMappedColumn) {
                return NO_MAPPING;
            }

            final ImmutableMap<String, String> propColumnNames = QueryUtil.propToColumnNameMap(targetClass, namingPolicy);
            final ImmutableMap<String, ColumnInfo> columns = QueryUtil.propToColumnInfoMap(targetClass, namingPolicy);
            // Build the cached map in place. Copying it again would allocate a second entry for every mapped field.
            final CosmosPathMap pathMap = arrayPathsPossible || columnPathsPossible
                    ? new CosmosPathMap(columns, targetClass, namingPolicy, arrayPathsPossible, columnPathsPossible)
                    : null;
            final Map<String, ColumnInfo> result = pathMap == null ? new HashMap<>(columns) : pathMap;

            for (final Map.Entry<String, String> entry : propColumnNames.entrySet()) {
                final String propName = entry.getKey();
                final String columnName = entry.getValue();

                if (propName.indexOf('.') > 0) {
                    final StringBuilder sb = new StringBuilder(propName.length() + 8).append(COSMOS_ALIAS);
                    final PathEnd end = appendCosmosMemberPath(sb, beanInfo, propName, namingPolicy, false);

                    if (end == PathEnd.COMPLETE) {
                        result.put(propName, new ColumnInfo(sb.toString(), false));
                    } else if (end.element() != null) {
                        // Tagged<T> extends ArrayList<Address> may have no elements of type T. Drop paths inferred from T
                        // so filters and projections agree on the members that actually exist on Address.
                        result.remove(propName);
                    }
                } else if (isPreMappedBracketColumn(columnName)) {
                    final StringBuilder sb = new StringBuilder(columnName.length() + 5).append(COSMOS_ALIAS).append("[\"");
                    appendCosmosJsonStringContent(sb, columnName, 0, columnName.length(), false);
                    final ColumnInfo accessor = new ColumnInfo(sb.append("\"]").toString(), false);
                    result.put(propName, accessor);

                    if (!propColumnNames.containsKey(columnName)) {
                        if (isLiteralColumnName(columnName)) {
                            // Leave a number (1.5) or string literal ('foo', "id") in a raw expression unchanged.
                            result.remove(columnName);
                        } else {
                            // The builder accepts the physical name as well as the Java property in a selection or predicate.
                            result.put(columnName, accessor);
                        }
                    }
                }
            }

            return new Mapping(ImmutableMap.wrap(result), arrayPathsPossible ? pathMap : null);
        }

        // The builder may omit recursive paths and paths through a generic bean. These still need
        // each segment's @Column name, just like a bean stored as a single column.
        private static boolean isColumnPathRoot(final Class<?> beanClass, final PropInfo propInfo, final NamingPolicy namingPolicy) {
            return isMappedProperty(beanClass, propInfo) && (isPathBean(propInfo.type)
                    || propInfo.columnName.isPresent() && !propInfo.columnName.get().equals(normalizeColumnName(propInfo.name, namingPolicy)));
        }

        private static boolean isPathBean(final Type<?> type) {
            final Class<?> cls = type.javaType();
            return !cls.isArray() && !type.isCollection() && !Map.class.isAssignableFrom(cls) && Beans.isBeanClass(cls);
        }

        private static BeanInfo pathRoot(final Class<?> root) {
            return ParserUtil.getBeanInfo(ContainerTypes.boundedBeanType(N.typeOf(root)));
        }

        private static BeanInfo pathBean(final Type<?> type) {
            // Getting metadata by raw class loses the T in, for example, Group<Address>.entries of type List<T>.
            return isPathBean(type) ? ParserUtil.getBeanInfo(ContainerTypes.boundedBeanType(type)) : null;
        }

        /**
         * The column of {@code propPath}, a dotted name that is no key of the mapping of {@code rootClass}, if its document path
         * differs from what the SQL builder renders for it (the name under the naming policy, which gets the item alias later), else
         * {@code null}. Its first segment must spell exactly a property of {@code rootClass} that {@link #isColumnPathRoot} accepts;
         * from there each segment that spells exactly a mapped property of the bean the path has reached (through beans only, not
         * through a collection, an array or a map) is written as {@link #appendCosmosMemberPath} writes it, by its {@code @Column}
         * name or else its name under the naming policy, and the rest as the builder renders it: {@code meta.k} with
         * {@code @Column(name = "m") Map<String, Object> meta} is {@code c.m.k}, {@code named.city} with {@code @Column(name = "addr") Address named}
         * is {@code c.addr.city}, and {@code @Column(name = "first-name") Map<String, Object> meta} makes {@code meta.k} {@code c["first-name"].k}.
         */
        static ColumnInfo columnPath(final Class<?> rootClass, final String propPath, final NamingPolicy namingPolicy) {
            // Resolve the known prefix before applying the naming policy to the rest. Otherwise meta.k
            // and meta would address different fields when meta is stored under the name "m".
            final String rendered = normalizeColumnName(propPath, namingPolicy);
            final StringBuilder sb = new StringBuilder(propPath.length() + 8).append(COSMOS_ALIAS);
            BeanInfo owner = pathRoot(rootClass);
            int start = 0;

            while (true) {
                final int dotIndex = propPath.indexOf('.', start);
                final String segment = propPath.substring(start, dotIndex < 0 ? propPath.length() : dotIndex);
                final PropInfo propInfo = owner == null ? null : ContainerTypes.boundedProperty(owner, owner.getPropInfo(segment));

                if (propInfo == null || !propInfo.name.equals(segment)
                        || !(start == 0 ? isColumnPathRoot(owner.clazz, propInfo, namingPolicy) : isMappedProperty(owner.clazz, propInfo))) {
                    if (start == 0) {
                        return null;
                    }

                    sb.append('.').append(renderedPathRest(rendered, propPath, start, namingPolicy));
                    break;
                }

                appendCosmosMemberName(sb, propInfo, namingPolicy, false);

                if (dotIndex < 0) {
                    break;
                }

                owner = pathBean(propInfo.type);
                start = dotIndex + 1;
            }

            final String path = sb.toString();

            return path.equals(COSMOS_ALIAS + "." + rendered) ? null : new ColumnInfo(path, false);
        }

        /**
         * The part of {@code rendered}, what the SQL builder renders for the dotted name {@code propPath}, that it renders for
         * {@code propPath} from {@code start} on (the text after as many dots as {@code propPath} has before {@code start}), or that
         * rest converted on its own if the rendering does not have the same dots.
         */
        private static String renderedPathRest(final String rendered, final String propPath, final int start, final NamingPolicy namingPolicy) {
            if (Strings.countMatches(rendered, '.') == Strings.countMatches(propPath, '.')) {
                int index = -1;

                for (int dots = Strings.countMatches(propPath.substring(0, start), '.'); dots > 0; dots--) {
                    index = rendered.indexOf('.', index + 1);
                }

                return rendered.substring(index + 1);
            }

            return normalizeColumnName(propPath.substring(start), namingPolicy);
        }

        // A collection subclass can fix or rearrange the type of its elements. The builder sees
        // Addresses extends ArrayList<Address> as Addresses<Object> and leaves its dotted paths unmapped.
        private static Type<?> arrayElement(final PropInfo property) {
            // Cosmos stores an Iterable as an array even though the Java type is not a Collection.
            final Type<?> type = Iterable.class.equals(property.type.javaType()) ? ContainerTypes.iterableAsList(property.type) : property.type;
            return type.isCollection() || type.isObjectArray() ? ContainerTypes.element(type) : null;
        }

        private static boolean isBeanArray(final PropInfo property) {
            final Type<?> element = property.isMarkedAsColumn ? null : arrayElement(property);
            return element != null && isPathBean(element);
        }

        /** Whether the SQL builder maps {@code propInfo}, a property of {@code beanClass}, at all (it is not {@code @NonColumn}, {@code @Transient}, ...). */
        private static boolean isMappedProperty(final Class<?> beanClass, final PropInfo propInfo) {
            final com.landawn.abacus.annotation.Table table = beanClass.getAnnotation(com.landawn.abacus.annotation.Table.class);

            return !QueryUtil.isNonColumn(table == null ? null : N.toSet(table.columnFields()), table == null ? null : N.toSet(table.nonColumnFields()),
                    propInfo);
        }

        private enum PathKind {
            DOCUMENT, ARRAY, UNKNOWN
        }

        /**
         * Classifies a dotted name that has no direct mapping. An array path must resolve every member
         * of the intervening beans. An explicit column on an array element's bean property
         * changes its stored name without making the preceding array traversable.
         */
        private static PathKind classifyPath(final Class<?> rootClass, final String propPath) {
            BeanInfo owner = pathRoot(rootClass);
            boolean throughArray = false;
            int start = 0;

            while (owner != null) {
                final int dot = propPath.indexOf('.', start);
                final int end = dot < 0 ? propPath.length() : dot;
                if (end == start) {
                    return PathKind.UNKNOWN;
                }

                // Resolve aliases, alternate spellings, and raw bounded superclass properties.
                final PropInfo property = ContainerTypes.boundedProperty(owner, DottedPaths.property(owner, propPath.substring(start, end)));
                if (property == null || !isMappedProperty(owner.clazz, property)) {
                    return PathKind.UNKNOWN;
                }

                if (dot < 0) {
                    // Even a path ending at another collection, such as homes.phones, is undefined on an array.
                    return throughArray ? PathKind.ARRAY : PathKind.DOCUMENT;
                }
                if (property.isMarkedAsColumn && !throughArray) {
                    return PathKind.DOCUMENT;
                }

                final Type<?> element = arrayElement(property);
                throughArray |= element != null;
                owner = pathBean(element == null ? property.type : element);
                start = dot + 1;
            }

            return PathKind.UNKNOWN;
        }

        // The SQL builder can validate a mapped name before it appends any text. At that point
        // an embedded quote is data in a Cosmos member name, while a real path already has its own syntax.
        static boolean isPreMappedBracketColumn(final String columnName) {
            return isLiteralColumnName(columnName)
                    || (columnName.indexOf('\'') >= 0 || columnName.indexOf('"') >= 0 || columnName.indexOf('`') >= 0 || columnName.indexOf('$') >= 0)
                            && !isCosmosPathExpression(columnName);
        }

        // The raw spelling could also be a number, a string literal or a quoted projection alias.
        static boolean isLiteralColumnName(final String columnName) {
            return isBareWrittenCosmosNumber(columnName) || !columnName.isEmpty() && (columnName.charAt(0) == '\'' || columnName.charAt(0) == '"');
        }

        /**
         * Whether {@code columnName} is a number the SQL builder writes without the alias when it renders a property mapped to it
         * ({@code 1.5}, {@code .5}, {@code 1.}, {@code +7}, {@code 1e+5}); see {@link #isAliasQualifiedCosmosNumber}.
         */
        static boolean isBareWrittenCosmosNumber(final String columnName) {
            return isCosmosNumericLiteral(columnName) && !isAliasQualifiedCosmosNumber(columnName);
        }

        /**
         * Writes the stored names up to and including the first array that would need an iterator.
         * A path ending at the array itself is complete. Selection hints use bracket accessors even
         * for plain names, because the SQL builder would otherwise expand them as sub-entities.
         */
        private static PathEnd appendCosmosMemberPath(final StringBuilder sb, final BeanInfo root, final String propPath, final NamingPolicy namingPolicy,
                final boolean bracketAccessors) {
            BeanInfo owner = root;
            int start = 0;

            while (owner != null) {
                final int dot = propPath.indexOf('.', start);
                final PropInfo property = ContainerTypes.boundedProperty(owner,
                        DottedPaths.property(owner, propPath.substring(start, dot < 0 ? propPath.length() : dot)));
                if (property == null) {
                    return PathEnd.UNRESOLVED;
                }

                appendCosmosMemberName(sb, property, namingPolicy, bracketAccessors);
                if (dot < 0) {
                    return PathEnd.COMPLETE;
                }

                final Type<?> element = arrayElement(property);
                if (element != null) {
                    return new PathEnd(dot, element);
                }

                owner = pathBean(property.type);
                start = dot + 1;
            }

            return PathEnd.UNRESOLVED;
        }

        /**
         * Appends to {@code sb} the member {@code propInfo} as the document has it: {@code .name} for its {@code @Column} name or else
         * its name under the naming policy, the bracket accessor for a name that is not a plain identifier or is a reserved word, and
         * a {@code @Column} name that is a path as written (without a leading item alias); see {@link #appendCosmosMemberPath}.
         */
        private static void appendCosmosMemberName(final StringBuilder sb, final PropInfo propInfo, final NamingPolicy namingPolicy,
                final boolean bracketAccessors) {
            final boolean hasColumnName = propInfo.columnName.isPresent();
            final String name = hasColumnName ? propInfo.columnName.get() : normalizeColumnName(propInfo.name, namingPolicy);

            if (isPlainCosmosIdentifier(name) && !isCosmosReservedWord(name) && !bracketAccessors) {
                sb.append('.').append(name);
            } else if (hasColumnName && isCosmosPathExpression(name) && !(bracketAccessors && isPlainCosmosIdentifier(name))) {
                final int aliasLength = COSMOS_ALIAS.length();

                if (name.length() > aliasLength && name.startsWith(COSMOS_ALIAS) && (name.charAt(aliasLength) == '.' || name.charAt(aliasLength) == '[')) {
                    // the item alias of a column name written for the top level (c.geo.city, c["first.name"]): the rest continues
                    sb.append(name, aliasLength, name.length());
                } else {
                    sb.append('.').append(name);
                }
            } else {
                sb.append("[\"");
                appendCosmosJsonStringContent(sb, name, 0, name.length(), false);
                sb.append("\"]");
            }
        }

        /**
         * The rejection of {@code propPath}, a path of {@code targetClass} through a collection or an array of beans
         * ({@link Mapping#isArrayPath}; {@code homes.city} on a property {@code List<Address> homes} or {@code Address[] homes}): resolved by the
         * SQL builder in a condition (a value condition, or a name spelled in a raw expression), or found in the selected text
         * {@code selection} if that is not {@code null}.
         */
        static IllegalArgumentException arrayPathRejection(final Class<?> targetClass, final String propPath, final NamingPolicy namingPolicy,
                final String selection) {
            // WHY: neither rendering of the SQL builder, through the element class's table name (c.address.city) or as written for an
            // array (c.homes.city), has a value, so the condition would silently match nothing, and there is no path to rewrite it to:
            // fail before the query is sent, like a condition on the whole property, and name what does test the elements.
            final StringBuilder arrayPath = new StringBuilder(propPath.length() + 8).append(COSMOS_ALIAS);
            final BeanInfo root = pathRoot(targetClass);
            final PathEnd end = appendCosmosMemberPath(arrayPath, root, propPath, namingPolicy, false);

            if (end.arrayIndex() < 0) {
                // not reached: only a path that runs through a collection or an array is rejected
                return new IllegalArgumentException("Cannot use '" + propPath + "': a path through a collection or array of beans of "
                        + targetClass.getSimpleName() + " has no value in Cosmos DB");
            }

            final String arrayProp = propPath.substring(0, end.arrayIndex());
            final String reason = "property '" + arrayProp + "' of " + targetClass.getSimpleName()
                    + " is a collection or array of beans, and a path through an array has no value in Cosmos DB, so the ";

            if (selection != null) {
                // WHY the array as the document has it, with the bracket accessor (c["homes"]), not just "the array itself": a collection of
                // beans cannot be selected by its name (the builder expands it), neither can an array below a sub-entity (main.phones), and
                // with @Column a path through the collection is sent as written. The bracket accessor is sent as written and selects the
                // array in each case, at any depth and under every naming policy.
                final StringBuilder arrayAccessor = new StringBuilder(arrayProp.length() + 16).append(COSMOS_ALIAS);
                appendCosmosMemberPath(arrayAccessor, root, arrayProp, namingPolicy, true);

                return new IllegalArgumentException("Cannot select '" + selection + "': " + reason
                        + "projection would silently yield no value. Select the array itself with the bracket accessor, " + arrayAccessor
                        + ", and read the members from its elements");
            }

            // WHY the member as the element has it: under SNAKE_CASE or with a @Column name, the name the user wrote (t.zipCode) is not
            // the stored member (t.zip_code). It is named by the code that names every other path; a rest that is no property path of
            // the element class stays as written.
            // WHY one sub-query per array: a rest that runs through another collection or array (homes.phones.areaCode) is a path through
            // an array again (t.phones.area_code), so each further array is iterated by a nested EXISTS sub-query of its own.
            final StringBuilder example = new StringBuilder(96).append("SELECT VALUE 1 FROM t IN ").append(arrayPath).append(" WHERE ");
            BeanInfo element = pathBean(end.element());
            String rest = propPath.substring(end.arrayIndex() + 1);
            String iterator = "t";
            int depth = 1;

            while (true) {
                final StringBuilder member = new StringBuilder(rest.length() + 8).append(iterator);
                final PathEnd next = appendCosmosMemberPath(member, element, rest, namingPolicy, false);
                if (next.arrayIndex() < 0) {
                    example.append(next == PathEnd.COMPLETE ? member : iterator + "." + rest).append(" = ?");
                    break;
                }

                element = pathBean(next.element());
                rest = rest.substring(next.arrayIndex() + 1);
                iterator = "t" + ++depth;
                example.append("EXISTS (SELECT VALUE 1 FROM ").append(iterator).append(" IN ").append(member).append(" WHERE ");
            }

            for (int i = 1; i < depth; i++) {
                example.append(')');
            }

            // the example is Java source: a bracket accessor's quotes and escapes (t["house-no"]) are written as a string literal has them
            final String subQuery = example.toString().replace("\\", "\\\\").replace("\"", "\\\"");

            return new IllegalArgumentException("Cannot use '" + propPath + "' in a condition: " + reason
                    + "condition would silently match nothing. Test its elements with a subquery, for example Filters.exists(Filters.subQuery(\"" + subQuery
                    + "\", List.of(value)))");
        }
    }
}
