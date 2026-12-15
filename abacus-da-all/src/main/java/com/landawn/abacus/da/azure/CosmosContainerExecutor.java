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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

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
import com.landawn.abacus.util.Beans;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.ImmutableMap;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.ObjIterator;
import com.landawn.abacus.util.OperationType;
import com.landawn.abacus.util.Strings;
import com.landawn.abacus.util.u.Optional;
import com.landawn.abacus.util.stream.Stream;

/**
 * Comprehensive executor for Azure Cosmos DB container operations providing a high-level, simplified interface
 * for document database operations with built-in query building capabilities.
 *
 * <p>This class serves as a sophisticated wrapper around the Azure Cosmos DB Java SDK's {@link CosmosContainer},
 * offering developer-friendly methods for all common document operations. It seamlessly integrates with the
 * Abacus query building framework to provide structured, fluent query construction while maintaining full access
 * to Cosmos DB's advanced features.</p>
 *
 * <h2>Core Capabilities</h2>
 * <h3>Document and Query Operations</h3>
 * <ul>
 * <li><strong>Document Operations:</strong>
 *     <ul>
 *     <li>Create, read, update, delete operations with type safety</li>
 *     <li>Upsert operations for create-or-update scenarios</li>
 *     <li>Patch operations for efficient partial updates</li>
 *     </ul>
 * </li>
 * <li><strong>Advanced Querying:</strong>
 *     <ul>
 *     <li>SQL-like queries with parameter binding</li>
 *     <li>Integration with SqlBuilder for dynamic query construction</li>
 *     <li>Support for cross-partition and single-partition queries</li>
 *     <li>Streaming results for large result sets</li>
 *     </ul>
 * </li>
 * <li><strong>Cosmos DB Integration:</strong>
 *     <ul>
 *     <li>Automatic partition key handling</li>
 *     <li>Request units (RU) tracking and optimization</li>
 *     <li>Consistency level configuration</li>
 *     <li>Per-item indexing directive support</li>
 *     </ul>
 * </li>
 * <li><strong>Developer Experience:</strong>
 *     <ul>
 *     <li>Automatic POJO ↔ JSON conversion</li>
 *     <li>Configurable naming policies for field mapping</li>
 *     <li>Exception handling and error reporting</li>
 *     <li>Stream-based result processing</li>
 *     </ul>
 * </li>
 * </ul>
 *
 * <p><b>Basic Usage Examples:</b></p>
 * <pre>{@code
 * // Initialize with Cosmos DB container
 * try (CosmosClient client = new CosmosClientBuilder()
 *         .endpoint("https://myaccount.documents.azure.com:443/")
 *         .key("mykey")
 *         .buildClient()) {
 *
 * CosmosContainer container = client.getDatabase("ecommerce")
 *                                  .getContainer("products");
 * CosmosContainerExecutor executor = new CosmosContainerExecutor(container);
 *
 * // Document operations
 * Product product = new Product("prod123", "Laptop", "Electronics", 999.99);
 *
 * // Create
 * CosmosItemResponse<Product> response = executor.createItem(product);
 * System.out.println("RUs consumed: " + response.getRequestCharge());
 *
 * // Read
 * Product retrieved = executor.readItem("prod123",
 *                                      new PartitionKey("Electronics"),
 *                                      Product.class).getItem();
 *
 * // Update (replace by id within the partition)
 * product.setPrice(899.99);
 * executor.replaceItem("prod123", new PartitionKey("Electronics"), product, null);
 *
 * // Delete
 * executor.deleteItem("prod123", new PartitionKey("Electronics"), null);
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
 * <h3>Partition Key Considerations</h3>
 * <p>Cosmos DB requires partition keys for optimal performance. This executor handles partition keys in several ways:</p>
 * <ul>
 * <li>Automatic extraction from document objects when possible</li>
 * <li>Explicit partition key specification for operations</li>
 * <li>Cross-partition query support with performance implications</li>
 * </ul>
 *
 * <h3>Request Units (RU) Management</h3>
 * <p>Most operations return response objects that include RU consumption information, enabling cost monitoring
 * and optimization. The executor supports request options for fine-tuning performance characteristics.</p>
 *
 * <h3>Thread Safety</h3>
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
 * <h3>Streaming and Read-Ahead</h3>
 * <p>The {@code streamItems} and {@code streamAllItems} methods read the SDK's {@link CosmosPagedIterable} page by page. No page
 * is requested until the stream is consumed, a stream closed without being consumed sends no request, and closing a stream
 * cancels the reads still in progress. Once consumption starts, however, the SDK's query pipeline (which also serves
 * {@code readAllItems}) reads ahead on its own, whatever the consumer requests: it fetches page after page until its internal
 * Reactor buffers are full, which with azure-cosmos 4.83 is somewhat more than 256 pages ahead of the consumer for a query
 * (Reactor's default {@code flatMap} concurrency, plus the prefetch of the partitions being read) and about 85 to 105 pages for
 * {@code readAllItems} (by default the SDK sizes that prefetch by the number of CPUs). When an availability strategy of the
 * end-to-end latency policy applies to two or more regions, the SDK also passes the pages of {@code readAllItems} through a
 * default-concurrency {@code flatMap}, so it too reads more than 256 pages ahead. The options' {@code maxBufferedItemCount}
 * and {@code maxDegreeOfParallelism} do not lower that bound much: they only size the prefetch of each partition (the
 * buffered item count divided by the page size and the number of partitions read at once, at most 32 pages), so a small
 * {@code maxBufferedItemCount} lowers the read-ahead by up to about 30 pages, while the fixed share stays (the 256-page
 * {@code flatMap} of a query, and about 64 pages from the two {@code flatMap}s with which the SDK resolves the container and
 * partition of {@code readAllItems}). {@code maxDegreeOfParallelism} lets a cross-partition query read several partitions
 * at once (by default they are read one after another, except by an {@code ORDER BY} query, which reads all of them at
 * once). The SDK also passes a page on only after it has read the next one. Abacus streams close themselves when a terminal
 * operation completes, so {@code first()} typically reads two pages and {@code limit(n).toList()} about one page more than
 * it needs; but a stream consumed more slowly than the service responds can hold that many pages in memory, and a stream
 * iterated through {@code iterator()} or abandoned before a terminal operation keeps the SDK reading until it is closed, so
 * close it (for example with try-with-resources). A Cosmos service failure is raised as a {@link CosmosException} when the
 * stream is consumed. A {@link CosmosPagedIterable} returned by {@code queryItems}
 * or {@code readAllItems} reads ahead the same way through its {@code iterableByPage()}, and about another 200 to 250 pages
 * further (a second {@code flatMap} flattens the pages into items) when it is iterated item by item or through its
 * {@code stream()}, which also starts reading as soon as that stream is created.</p>
 *
 * <h3>Lifecycle</h3>
 * <p>This executor does not own or close the client from which the container was obtained. The caller remains
 * responsible for closing the owning {@code CosmosClient} when it is no longer needed.</p>
 *
 * <h3>Naming Policy Integration</h3>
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

    private static final List<String> COSMOS_LOGICAL_KEYWORDS = List.of("AND", "OR", "NOT");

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

    // The clause keywords of a sub-query that the SQL builder maps as a property where a key of the entity's mapping is spelled like
    // one (SELECT value t -> SELECT c["value"] t); inside a sub-query written in a raw expression they are restored as written.
    private static final Set<String> COSMOS_SUB_QUERY_CLAUSE_KEYWORDS = Set.of("SELECT", "VALUE", "TOP", "DISTINCT", "FROM", "IN", "JOIN", "WHERE", "ORDER",
            "GROUP", "BY", "OFFSET", "LIMIT", "AS");

    private static final String[] PARAM_NAMES = new String[32];

    static {
        for (int i = 0; i < PARAM_NAMES.length; i++) {
            PARAM_NAMES[i] = "@p" + i;
        }
    }

    private final CosmosContainer cosmosContainer;
    private final NamingPolicy namingPolicy;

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
     * new CosmosContainerExecutor((CosmosContainer) null); // throws IllegalArgumentException: "cosmosContainer cannot be null"
     * }</pre>
     *
     * @param cosmosContainer the Cosmos DB container to wrap (must not be null)
     * @throws IllegalArgumentException if {@code cosmosContainer} is null
     */
    public CosmosContainerExecutor(final CosmosContainer cosmosContainer) throws IllegalArgumentException {
        if (cosmosContainer == null) {
            throw new IllegalArgumentException("cosmosContainer cannot be null");
        }
        this.cosmosContainer = cosmosContainer;
        this.namingPolicy = NamingPolicy.SNAKE_CASE;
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
     * new CosmosContainerExecutor(null, NamingPolicy.SNAKE_CASE); // throws IllegalArgumentException: "cosmosContainer cannot be null"
     *
     * // Edge: null naming policy is rejected
     * new CosmosContainerExecutor(container, (NamingPolicy) null); // throws IllegalArgumentException: "namingPolicy cannot be null"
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
        if (cosmosContainer == null) {
            throw new IllegalArgumentException("cosmosContainer cannot be null");
        }
        if (namingPolicy == null) {
            throw new IllegalArgumentException("namingPolicy cannot be null");
        }
        // Fail fast: prepareQuery supports only these three policies; without this check an
        // unsupported policy would surface as an IllegalStateException on the first Condition-based query.
        if (namingPolicy != NamingPolicy.SNAKE_CASE && namingPolicy != NamingPolicy.SCREAMING_SNAKE_CASE && namingPolicy != NamingPolicy.CAMEL_CASE) {
            throw new IllegalArgumentException(
                    "Unsupported naming policy: " + namingPolicy + ". Only SNAKE_CASE, SCREAMING_SNAKE_CASE and CAMEL_CASE are supported");
        }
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
     * @param oldItemId the id of the existing item to replace (must not be null)
     * @param partitionKey the partition key of the item to replace (may be null, in which case the partition
     *                     key is extracted from {@code newItem} by the Azure Cosmos SDK)
     * @param newItem the new item that will replace the existing one (must not be null)
     * @param options additional options for the replace operation (can be null for default behavior)
     * @return a {@link CosmosItemResponse} containing the replaced item and metadata such as
     *         RU charge, ETag, and status code
     * @throws IllegalArgumentException if {@code oldItemId} or {@code newItem} is null, or the default Cosmos serializer cannot convert {@code
     *         newItem} to a JSON document
     * @throws CosmosException if the item is absent, an ETag condition fails, or Cosmos rejects the replacement data or partition key
     *
     * @see #upsertItem(Object) for create-or-replace operations
     */
    public <T> CosmosItemResponse<T> replaceItem(final String oldItemId, final PartitionKey partitionKey, final T newItem,
            final CosmosItemRequestOptions options) throws IllegalArgumentException, CosmosException {
        N.checkArgNotNull(oldItemId, cs.oldItemId);
        N.checkArgNotNull(newItem, cs.newItem);

        return cosmosContainer.replaceItem(newItem, oldItemId, partitionKey, options);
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
     * @param itemId the id of the item to patch (must not be null)
     * @param partitionKey the partition key of the item (must not be null)
     * @param cosmosPatchOperations the patch operations to apply (must not be null)
     * @param targetClass the class type for deserializing the response (must not be null)
     * @return a CosmosItemResponse containing the patched item and metadata
     * @throws IllegalArgumentException if {@code itemId}, {@code partitionKey}, {@code cosmosPatchOperations}, or {@code targetClass} is null.
     *         The SDK stores the result type without checking it, so a null type would otherwise only fail later, when {@code getItem()} is
     *         called.
     * @throws CosmosException if the item or patch path is absent, an access condition fails, or Cosmos rejects the patch operations
     *
     * @see CosmosPatchOperations for available patch operations
     */
    public <T> CosmosItemResponse<T> patchItem(final String itemId, final PartitionKey partitionKey, final CosmosPatchOperations cosmosPatchOperations,
            final Class<T> targetClass) throws IllegalArgumentException, CosmosException {
        N.checkArgNotNull(itemId, cs.itemId);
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
     * @param itemId the id of the item to patch (must not be null)
     * @param partitionKey the partition key of the item (must not be null)
     * @param cosmosPatchOperations the patch operations to apply (must not be null)
     * @param options additional options for the patch operation (can be null for default behavior)
     * @param targetClass the class type for deserializing the response (must not be null)
     * @return a CosmosItemResponse containing the patched item and metadata
     * @throws IllegalArgumentException if {@code itemId}, {@code partitionKey}, {@code cosmosPatchOperations}, or {@code targetClass} is null.
     *         The SDK stores the result type without checking it, so a null type would otherwise only fail later, when {@code getItem()} is
     *         called.
     * @throws CosmosException if the item or patch path is absent, an access condition fails, or Cosmos rejects the patch operations
     *
     * @see CosmosPatchOperations for available patch operations
     * @see CosmosPatchItemRequestOptions for available options
     */
    public <T> CosmosItemResponse<T> patchItem(final String itemId, final PartitionKey partitionKey, final CosmosPatchOperations cosmosPatchOperations,
            final CosmosPatchItemRequestOptions options, final Class<T> targetClass) throws IllegalArgumentException, CosmosException {
        N.checkArgNotNull(itemId, cs.itemId);
        N.checkArgNotNull(partitionKey, cs.partitionKey);
        N.checkArgNotNull(cosmosPatchOperations, cs.cosmosPatchOperations);
        N.checkArgNotNull(targetClass, cs.targetClass);

        return cosmosContainer.patchItem(itemId, partitionKey, cosmosPatchOperations, options, targetClass);
    }

    /**
     * Deletes an item from the container using the item object.
     *
     * <p>The item's id and partition key are automatically extracted from the provided
     * object to identify and delete the document. The entire object is not required,
     * only the id and partition key fields need to be populated.</p>
     *
     * <p>A partition key held by {@code options} takes precedence over the item's. The SDK stores the partition key of an
     * operation into the options object passed with it, so an options object reused from, for example, a {@code readItem}
     * call deletes the item with this id in the partition of that earlier call; use a new options object.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Option 1: Delete using full object
     * CosmosItemResponse<Product> current = executor.readItem(
     *     "prod123", new PartitionKey("Electronics"), Product.class);
     * Product productToDelete = current.getItem();
     *
     * CosmosItemResponse<Object> response = executor.deleteItem(productToDelete, null);
     * System.out.println("Delete RU cost: " + response.getRequestCharge());
     *
     * // Option 2: Delete with conditional options
     * CosmosItemRequestOptions options = new CosmosItemRequestOptions();
     * options.setIfMatchETag(current.getETag()); // Only delete if not modified
     *
     * try {
     *     executor.deleteItem(productToDelete, options);
     *     System.out.println("Item deleted successfully");
     * } catch (CosmosException e) {
     *     if (e.getStatusCode() == 412) {
     *         System.out.println("Delete failed: Item was modified");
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
     * @param itemId the id of the item to delete (must not be null)
     * @param partitionKey the partition key of the item to delete (must not be null)
     * @param options additional options for the delete operation (can be null for default behavior)
     * @return a CosmosItemResponse with metadata about the delete operation
     * @throws IllegalArgumentException if {@code itemId} or {@code partitionKey} is null. Neither is checked by the SDK: a null id is reported
     *         as a 404 CosmosException and a null partition key as an UnsupportedOperationException raised after the container metadata has been
     *         resolved.
     * @throws CosmosException if the item is absent, an access condition fails, or Cosmos rejects the delete request
     */
    public CosmosItemResponse<Object> deleteItem(final String itemId, final PartitionKey partitionKey, final CosmosItemRequestOptions options)
            throws IllegalArgumentException, CosmosException {
        N.checkArgNotNull(itemId, cs.itemId);
        N.checkArgNotNull(partitionKey, cs.partitionKey);

        return cosmosContainer.deleteItem(itemId, partitionKey, options);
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
     * letting a {@link CosmosException} with a {@code 404 Not Found} status propagate when the document is missing,
     * this method returns {@link Optional#empty()}. All other failures (throttling, connectivity, etc.)
     * still propagate as a {@code CosmosException}. Like {@code readItem}, this is executed as an efficient point read
     * (typically 1 RU for items up to 1KB).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Optional<Product> product = executor.get("prod123", new PartitionKey("Electronics"), Product.class);
     *
     * product.ifPresentOrElse(
     *     p -> System.out.println("Found: " + p.getName()),
     *     () -> System.out.println("No such product"));    // taken when the id/partition-key has no item (404)
     * }</pre>
     *
     * @param <T> the type of the item to read
     * @param itemId the id of the item to read (must not be null)
     * @param partitionKey the partition key of the item (must not be null)
     * @param targetClass the class type for deserializing the response (must not be null)
     * @return an {@code Optional} holding the item if it exists, or {@link Optional#empty()} if no item exists for the given id/partition key (404)
     * @throws IllegalArgumentException if {@code itemId}, {@code partitionKey}, or {@code targetClass} is null (rejected by
     *         {@link #readItem(String, PartitionKey, Class)} before the request is sent; without that check a null id would be swallowed by the
     *         404 handling and reported as an empty result)
     * @throws CosmosException if the read request fails with an HTTP status other than 404, such as an authorization or throttling failure
     * @throws IllegalStateException if the default Cosmos item serializer cannot convert the returned document to {@code targetClass}
     * @see #readItem(String, PartitionKey, Class)
     * @see #get(String, PartitionKey, CosmosItemRequestOptions, Class)
     * @see #gett(String, PartitionKey, Class)
     */
    public <T> Optional<T> get(final String itemId, final PartitionKey partitionKey, final Class<T> targetClass)
            throws IllegalArgumentException, CosmosException, IllegalStateException {
        try {
            return Optional.ofNullable(readItem(itemId, partitionKey, targetClass).getItem());
        } catch (final CosmosException e) {
            if (e.getStatusCode() == HttpURLConnection.HTTP_NOT_FOUND) {
                return Optional.empty();
            }

            throw e;
        }
    }

    /**
     * Reads a single item with additional options, returning an empty {@link Optional} when the item does not exist.
     *
     * <p>This is the absence-tolerant counterpart to
     * {@link #readItem(String, PartitionKey, CosmosItemRequestOptions, Class)}: a {@link CosmosException} with a
     * {@code 404 Not Found} status is translated into {@link Optional#empty()} rather than propagated. All other
     * failures still propagate as a {@code CosmosException}. The {@code options} argument allows specifying
     * consistency level, session token, and other point-read settings.</p>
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
     * @param itemId the id of the item to read (must not be null)
     * @param partitionKey the partition key of the item (must not be null)
     * @param options additional options for the read operation (can be null for default behavior)
     * @param targetClass the class type for deserializing the response (must not be null)
     * @return an {@code Optional} holding the item if it exists, or {@link Optional#empty()} if no item exists for the given id/partition key (404)
     * @throws IllegalArgumentException if {@code itemId}, {@code partitionKey}, or {@code targetClass} is null (rejected by
     *         {@link #readItem(String, PartitionKey, CosmosItemRequestOptions, Class)} before the request is sent; without that check a null id
     *         would be swallowed by the 404 handling and reported as an empty result)
     * @throws CosmosException if the read request fails with an HTTP status other than 404, such as an authorization or throttling failure
     * @throws IllegalStateException if the default Cosmos item serializer cannot convert the returned document to {@code targetClass}
     * @see #readItem(String, PartitionKey, CosmosItemRequestOptions, Class)
     * @see #get(String, PartitionKey, Class)
     * @see #gett(String, PartitionKey, CosmosItemRequestOptions, Class)
     */
    public <T> Optional<T> get(final String itemId, final PartitionKey partitionKey, final CosmosItemRequestOptions options, final Class<T> targetClass)
            throws IllegalArgumentException, CosmosException, IllegalStateException {
        try {
            return Optional.ofNullable(readItem(itemId, partitionKey, options, targetClass).getItem());
        } catch (final CosmosException e) {
            if (e.getStatusCode() == HttpURLConnection.HTTP_NOT_FOUND) {
                return Optional.empty();
            }

            throw e;
        }
    }

    /**
     * Reads a single item by id and partition key, returning {@code null} when the item does not exist.
     *
     * <p>This is the null-returning sibling of {@link #get(String, PartitionKey, Class)} (the abacus
     * {@code get}/{@code gett} pairing used across the library's executors): a {@link CosmosException}
     * with a {@code 404 Not Found} status is translated into a {@code null} return rather than
     * propagated. All other failures (throttling, connectivity, etc.) still propagate
     * as a {@code CosmosException}. Like {@code readItem}, this is executed as an efficient point read
     * (typically 1 RU for items up to 1KB).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Product product = executor.gett("prod123", new PartitionKey("Electronics"), Product.class);
     *
     * if (product == null) {
     *     System.out.println("No such product");   // taken when the id/partition-key has no item (404)
     * }
     * }</pre>
     *
     * @param <T> the type of the item to read
     * @param itemId the id of the item to read (must not be null)
     * @param partitionKey the partition key of the item (must not be null)
     * @param targetClass the class type for deserializing the response (must not be null)
     * @return the item if it exists, or {@code null} if no item exists for the given id/partition key (404)
     * @throws IllegalArgumentException if {@code itemId}, {@code partitionKey}, or {@code targetClass} is null (rejected by
     *         {@link #readItem(String, PartitionKey, Class)} before the request is sent; without that check a null id would be swallowed by the
     *         404 handling and reported as a {@code null} item)
     * @throws CosmosException if the read request fails with an HTTP status other than 404, such as an authorization or throttling failure
     * @throws IllegalStateException if the default Cosmos item serializer cannot convert the returned document to {@code targetClass}
     * @see #get(String, PartitionKey, Class)
     * @see #gett(String, PartitionKey, CosmosItemRequestOptions, Class)
     */
    public <T> T gett(final String itemId, final PartitionKey partitionKey, final Class<T> targetClass)
            throws IllegalArgumentException, CosmosException, IllegalStateException {
        try {
            return readItem(itemId, partitionKey, targetClass).getItem();
        } catch (final CosmosException e) {
            if (e.getStatusCode() == HttpURLConnection.HTTP_NOT_FOUND) {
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
     * pairing): a {@link CosmosException} with a {@code 404 Not Found} status is translated into a
     * {@code null} return rather than propagated. All other failures still propagate as a
     * {@code CosmosException}. The {@code options} argument allows specifying consistency level,
     * session token, and other point-read settings.</p>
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
     * @param itemId the id of the item to read (must not be null)
     * @param partitionKey the partition key of the item (must not be null)
     * @param options additional options for the read operation (can be null for default behavior)
     * @param targetClass the class type for deserializing the response (must not be null)
     * @return the item if it exists, or {@code null} if no item exists for the given id/partition key (404)
     * @throws IllegalArgumentException if {@code itemId}, {@code partitionKey}, or {@code targetClass} is null (rejected by
     *         {@link #readItem(String, PartitionKey, CosmosItemRequestOptions, Class)} before the request is sent; without that check a null id
     *         would be swallowed by the 404 handling and reported as a {@code null} item)
     * @throws CosmosException if the read request fails with an HTTP status other than 404, such as an authorization or throttling failure
     * @throws IllegalStateException if the default Cosmos item serializer cannot convert the returned document to {@code targetClass}
     * @see #get(String, PartitionKey, CosmosItemRequestOptions, Class)
     * @see #gett(String, PartitionKey, Class)
     */
    public <T> T gett(final String itemId, final PartitionKey partitionKey, final CosmosItemRequestOptions options, final Class<T> targetClass)
            throws IllegalArgumentException, CosmosException, IllegalStateException {
        try {
            return readItem(itemId, partitionKey, options, targetClass).getItem();
        } catch (final CosmosException e) {
            if (e.getStatusCode() == HttpURLConnection.HTTP_NOT_FOUND) {
                return null;
            }

            throw e;
        }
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
     * @param itemId the id of the item to read (must not be null)
     * @param partitionKey the partition key of the item (must not be null)
     * @param targetClass the class type for deserializing the response (must not be null)
     * @return a CosmosItemResponse containing the item and metadata
     * @throws IllegalArgumentException if {@code itemId}, {@code partitionKey}, or {@code targetClass} is null. None of the three is checked
     *         by the SDK: a null id is reported as a 404 CosmosException, a null partition key as an UnsupportedOperationException, and a null
     *         target class only fails later, when {@code getItem()} is called.
     * @throws CosmosException if the item is absent or Cosmos rejects the read request because of authorization, throttling, or an invalid
     *         partition key
     */
    public <T> CosmosItemResponse<T> readItem(final String itemId, final PartitionKey partitionKey, final Class<T> targetClass)
            throws IllegalArgumentException, CosmosException {
        N.checkArgNotNull(itemId, cs.itemId);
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
     * @param itemId the id of the item to read (must not be null)
     * @param partitionKey the partition key of the item (must not be null)
     * @param options additional options for the read operation (can be null for default behavior)
     * @param targetClass the class type for deserializing the response (must not be null)
     * @return a CosmosItemResponse containing the item and metadata
     * @throws IllegalArgumentException if {@code itemId}, {@code partitionKey}, or {@code targetClass} is null. None of the three is checked
     *         by the SDK: a null id is reported as a 404 CosmosException, a null partition key as an UnsupportedOperationException, and a null
     *         target class only fails later, when {@code getItem()} is called.
     * @throws CosmosException if the item is absent or Cosmos rejects the read request because of authorization, throttling, or an invalid
     *         partition key
     */
    public <T> CosmosItemResponse<T> readItem(final String itemId, final PartitionKey partitionKey, final CosmosItemRequestOptions options,
            final Class<T> targetClass) throws IllegalArgumentException, CosmosException {
        N.checkArgNotNull(itemId, cs.itemId);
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
        N.checkArgNotNull(itemIdentityList, cs.itemIdentityList);
        N.checkArgNotNull(targetClass, cs.targetClass);

        for (final CosmosItemIdentity identity : itemIdentityList) {
            if (identity == null) {
                throw new IllegalArgumentException("itemIdentityList cannot contain null elements");
            }
        }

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
        N.checkArgNotNull(itemIdentityList, cs.itemIdentityList);
        N.checkArgNotNull(targetClass, cs.targetClass);

        for (final CosmosItemIdentity identity : itemIdentityList) {
            if (identity == null) {
                throw new IllegalArgumentException("itemIdentityList cannot contain null elements");
            }
        }

        return cosmosContainer.readMany(itemIdentityList, sessionToken, targetClass);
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
     * <p>This API is annotated {@link Beta} and may change in a future release.</p>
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
    @Beta
    public <T> Stream<T> streamAllItems(final PartitionKey partitionKey, final Class<T> targetClass) throws IllegalArgumentException {
        N.checkArgNotNull(partitionKey, cs.partitionKey);
        N.checkArgNotNull(targetClass, cs.targetClass);

        return streamByPage(cosmosContainer.readAllItems(partitionKey, targetClass));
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
     * <p>This API is annotated {@link Beta} and may change in a future release.</p>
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
    @Beta
    public <T> Stream<T> streamAllItems(final PartitionKey partitionKey, final CosmosQueryRequestOptions options, final Class<T> targetClass)
            throws IllegalArgumentException {
        N.checkArgNotNull(partitionKey, cs.partitionKey);
        N.checkArgNotNull(targetClass, cs.targetClass);

        return streamByPage(cosmosContainer.readAllItems(partitionKey, options, targetClass));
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
     * @param query the SQL query string (e.g., "SELECT * FROM c WHERE c.status = 'active'", must not be null)
     * @param targetClass the class type for deserializing the query results (must not be null)
     * @return a CosmosPagedIterable for iterating through query results;
     *         Cosmos service failures are raised as {@link CosmosException} when the returned results are consumed.
     * @throws IllegalArgumentException if {@code query} or {@code targetClass} is null. Neither is checked eagerly by the SDK, so an unchecked
     *         null would only fail once the result is consumed.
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
     * @param query the SQL query string (must not be null)
     * @param options query options controlling execution behavior (can be null for default behavior)
     * @param targetClass the class type for deserializing the query results (must not be null)
     * @return a CosmosPagedIterable for iterating through query results;
     *         Cosmos service failures are raised as {@link CosmosException} when the returned results are consumed.
     * @throws IllegalArgumentException if {@code query} or {@code targetClass} is null. Neither is checked eagerly by the SDK, so an unchecked
     *         null would only fail once the result is consumed. The SDK also throws it, when the query is created, if {@code options} sets both
     *         a partition key and a feed range.
     */
    public <T> CosmosPagedIterable<T> queryItems(final String query, final CosmosQueryRequestOptions options, final Class<T> targetClass)
            throws IllegalArgumentException {
        N.checkArgNotNull(query, cs.query);
        N.checkArgNotNull(targetClass, cs.targetClass);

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
     * @param querySpec the SQL query specification with parameters (must not be null)
     * @param targetClass the class type for deserializing the query results (must not be null)
     * @return a CosmosPagedIterable for iterating through query results;
     *         Cosmos service failures are raised as {@link CosmosException} when the returned results are consumed.
     * @throws IllegalArgumentException if {@code querySpec} or {@code targetClass} is null. Neither is checked eagerly by the SDK, so an
     *         unchecked null would only fail once the result is consumed.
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
     * @param querySpec the SQL query specification with bound parameters (must not be null)
     * @param options query options controlling execution behavior (can be null for defaults)
     * @param targetClass the class type for deserializing the query results (must not be null)
     * @return a CosmosPagedIterable for iterating through query results;
     *         Cosmos service failures are raised as {@link CosmosException} when the returned results are consumed.
     * @throws IllegalArgumentException if {@code querySpec} or {@code targetClass} is null. Neither is checked eagerly by the SDK, so an
     *         unchecked null would only fail once the result is consumed. The SDK also throws it, when the query is created, if
     *         {@code options} sets both a partition key and a feed range.
     * @see SqlQuerySpec
     * @see CosmosQueryRequestOptions
     */
    public <T> CosmosPagedIterable<T> queryItems(final SqlQuerySpec querySpec, final CosmosQueryRequestOptions options, final Class<T> targetClass)
            throws IllegalArgumentException {
        N.checkArgNotNull(querySpec, cs.querySpec);
        N.checkArgNotNull(targetClass, cs.targetClass);

        return cosmosContainer.queryItems(querySpec, options, targetClass);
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
     * @param query the SQL query string (must not be null)
     * @param targetClass the class type for deserializing the query results (must not be null)
     * @return a Stream of query results for functional processing;
     *         Cosmos service failures are raised as {@link CosmosException} when the returned results are consumed.
     * @throws IllegalArgumentException if {@code query} or {@code targetClass} is null. Neither is checked eagerly by the SDK, so an unchecked
     *         null would only fail once the result is consumed.
     *
     * @see #queryItems(String, Class) for paginated results
     */
    public final <T> Stream<T> streamItems(final String query, final Class<T> targetClass) throws IllegalArgumentException {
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
     * @param query the SQL query string (must not be null)
     * @param options query options controlling execution behavior (can be null for default behavior)
     * @param targetClass the class type for deserializing the query results (must not be null)
     * @return a Stream of query results for functional processing;
     *         Cosmos service failures are raised as {@link CosmosException} when the returned results are consumed.
     * @throws IllegalArgumentException if {@code query} or {@code targetClass} is null. Neither is checked eagerly by the SDK, so an unchecked
     *         null would only fail once the result is consumed. The SDK also throws it, when the query is created, if {@code options} sets both
     *         a partition key and a feed range.
     */
    public final <T> Stream<T> streamItems(final String query, final CosmosQueryRequestOptions options, final Class<T> targetClass)
            throws IllegalArgumentException {
        N.checkArgNotNull(query, cs.query);
        N.checkArgNotNull(targetClass, cs.targetClass);

        return streamByPage(cosmosContainer.queryItems(query, options, targetClass));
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
     * @param querySpec the SQL query specification with parameters (must not be null)
     * @param targetClass the class type for deserializing the query results (must not be null)
     * @return a Stream of query results for functional processing;
     *         Cosmos service failures are raised as {@link CosmosException} when the returned results are consumed.
     * @throws IllegalArgumentException if {@code querySpec} or {@code targetClass} is null. Neither is checked eagerly by the SDK, so an
     *         unchecked null would only fail once the result is consumed.
     */
    public final <T> Stream<T> streamItems(final SqlQuerySpec querySpec, final Class<T> targetClass) throws IllegalArgumentException {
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
     * @param querySpec the SQL query specification with parameters (must not be null)
     * @param options query options controlling execution behavior (can be null for default behavior)
     * @param targetClass the class type for deserializing the query results (must not be null)
     * @return a Stream of query results for functional processing;
     *         Cosmos service failures are raised as {@link CosmosException} when the returned results are consumed.
     * @throws IllegalArgumentException if {@code querySpec} or {@code targetClass} is null. Neither is checked eagerly by the SDK, so an
     *         unchecked null would only fail once the result is consumed. The SDK also throws it, when the query is created, if
     *         {@code options} sets both a partition key and a feed range.
     */
    public final <T> Stream<T> streamItems(final SqlQuerySpec querySpec, final CosmosQueryRequestOptions options, final Class<T> targetClass)
            throws IllegalArgumentException {
        N.checkArgNotNull(querySpec, cs.querySpec);
        N.checkArgNotNull(targetClass, cs.targetClass);

        return streamByPage(cosmosContainer.queryItems(querySpec, options, targetClass));
    }

    /**
     * Streams items matching a condition using the query builder.
     *
     * <p>Uses the integrated Abacus query builder to construct and execute queries
     * based on condition objects. This provides structured query construction
     * with automatic field name mapping according to the configured naming policy.
     * Use only condition operators supported by the Cosmos DB for NoSQL query language.</p>
     *
     * <p>Property references are qualified with the {@code c} alias, and SQL forms that Cosmos DB lacks are rewritten:
     * {@code x IS NULL} becomes {@code IS_NULL(c.x)}, {@code x IS NOT NULL} becomes {@code NOT IS_NULL(c.x)},
     * {@code x IS TRUE}/{@code IS FALSE} (for example from {@code Filters.isTrue}) become {@code c.x = true}/{@code c.x = false}, and
     * {@code x IS NOT TRUE}/{@code IS NOT FALSE} (for example from {@code Filters.isNot("x", true)}) become {@code c.x != true}/
     * {@code c.x != false}, in parentheses after a unary {@code NOT}, which Cosmos DB binds tighter than a comparison
     * ({@code NOT x IS TRUE} becomes {@code NOT (c.x = true)}), also when its words are separated by other whitespace (tabs, line
     * breaks, several spaces) or the test is glued to a closing parenthesis or bracket ({@code LOWER(x)IS NULL} becomes
     * {@code IS_NULL(LOWER(c.x))}); unlike SQL
     * {@code IS NOT TRUE}, such a Cosmos comparison never matches an item that lacks {@code x} or whose {@code x} is {@code null} or not a Boolean, because Cosmos DB comparisons between different JSON types are undefined.
     * Cosmos DB distinguishes an explicit JSON {@code null} from an absent property, and {@code IS_NULL} is false for an
     * absent property: {@code Filters.isNull("x")} does not match items that lack {@code x}, while
     * {@code Filters.isNotNull("x")} does. In a raw expression, the operand of {@code IS [NOT] NULL} extends left only up to the
     * nearest top-level {@code AND}/{@code OR}/{@code NOT}, comma, colon, enclosing opening parenthesis, bracket or brace
     * ({@code [x IS NULL]} becomes {@code [IS_NULL(c.x)]}), a subquery's {@code SELECT [TOP n] [DISTINCT] [VALUE]} (the subquery
     * text {@code SELECT VALUE t.x IS NULL FROM t IN c.tags} becomes {@code SELECT VALUE IS_NULL(t.x) FROM t IN c.tags}),
     * ternary {@code ?} ({@code flag ? x IS NULL : false} becomes
     * {@code c.flag ? IS_NULL(c.x) : false}), or comparison operator ({@code =},
     * {@code !=}, {@code <}, {@code >}, {@code <=}, {@code >=}, {@code <>}), so it binds to the right-hand operand of a comparison:
     * {@code flag = x IS NULL} becomes {@code c.flag = IS_NULL(c.x)} and {@code a > b IS NULL} becomes {@code c.a > IS_NULL(c.b)}.
     * This differs from SQL, where {@code IS NULL} binds looser than a comparison; parenthesize ({@code (a > b) IS NULL}) to test the
     * whole comparison. Arithmetic, coalesce ({@code ??}) and shift operators ({@code <<}, {@code >>}, {@code >>>}) stay inside the
     * operand: {@code x >> 1 IS NULL} becomes {@code IS_NULL(c.x >> 1)}. So does a positional placeholder: in a raw subquery,
     * {@code (? IS NULL OR t = ?)} becomes {@code (IS_NULL(@p0) OR t = @p1)} and {@code t.a + ? IS NULL} becomes
     * {@code IS_NULL(t.a + @p0)}. Cosmos DB has no {@code IS [NOT] NAN}, {@code IS [NOT] INFINITE} or {@code IS [NOT] UNKNOWN} test
     * (a JSON number is never NaN or infinite), so a condition from {@code Filters.isNaN}, {@code isNotNaN}, {@code isInfinite} or
     * {@code isNotInfinite}, or such a test in a raw expression, is rejected with an {@code IllegalArgumentException}; test for a number
     * with {@code Filters.expr("IS_NUMBER(x)")} instead.</p>
     *
     * <p>A property, or a segment of a property path, named like a Cosmos DB reserved word (such as {@code value}, {@code order},
     * {@code group}, {@code desc}, {@code top}, or {@code select}), or whose name is not a plain ASCII identifier, is written with the
     * bracket accessor, for example {@code c["value"]}, because Cosmos DB rejects {@code c.value} as a syntax error; this also applies
     * inside subqueries. The literals {@code true}, {@code false}, {@code null} and {@code undefined} (in lower case, or in any case
     * under {@link NamingPolicy#SCREAMING_SNAKE_CASE}) are never property references except before a {@code .} or {@code [}
     * ({@code null.x} is {@code c["null"].x}): {@code true = flag} is {@code true = c.flag}. A property of the entity named like one
     * (a field {@code undefined}, a getter {@code getNull()}) is qualified by the SQL builder and stays the property
     * ({@code c["null"]}), but a value condition on such a name that is not a property ({@code Filters.eq("null", 1)}) renders
     * {@code null = @p0}; write such a field as {@code c["null"]} in a raw expression instead. A {@code not} before a sign is a
     * field right after an arithmetic, comparison or {@code ?} operator ({@code score = not - 1} is {@code c.score = c["not"] - 1})
     * and the logical {@code NOT} elsewhere, also after a {@code :} or {@code [} ({@code flag ? true : NOT -bits > 0} is
     * {@code c.flag ? true : NOT -c.bits > 0}); a {@code not} before a decimal literal ({@code NOT .5}) is always the logical
     * {@code NOT}. A {@code not} before a {@code [} is a field with a subscript, also with whitespace between: {@code NOT [1] = tags}
     * is sent as {@code c["NOT"] [1] = c.tags}. Cosmos DB binds a unary {@code NOT} tighter than a comparison anyway (it would read
     * {@code NOT [1] = c.tags} as {@code (NOT [1]) = c.tags}), so a comparison is negated with parentheses: {@code NOT ([1] = tags)}. A
     * property of the entity named {@code not} is the property wherever it is written by its own name and not directly before a
     * {@code (}, also inside an array literal ({@code [not - 1]} is {@code [c["not"] - 1]}); before a {@code (} the SQL builder reads
     * it as a function name, so it stays the keyword ({@code not (bits = 1)} is {@code not (c.bits = 1)}). Any other
     * field named so is written {@code c["not"]} where the rule reads the keyword. After a positional placeholder, {@code AND} and
     * {@code OR} are the operators, as after any other complete operand ({@code name = ? AND ['a'] = tags}). A
     * {@link com.landawn.abacus.annotation.Column @Column} name that is not a property path, such as
     * {@code first-name}, {@code a b} or {@code o'clock}, is written with the bracket accessor too ({@code c["first-name"]},
     * {@code c["o'clock"]}), in conditions and selections alike, also inside the text of a {@code Filters.subQuery(...)}; a dotted
     * name that is not a path as a whole, such as {@code @Column("a.b-c")}, is one field ({@code c["a.b-c"]}). Spelled in a raw
     * expression ({@code Filters.expr("first-name = 'x'")}), such a column name is read as that column, as the SQL builder reads it,
     * also when its first segment is a property: with {@code @Column("x-1")} next to a property {@code x}, {@code Filters.expr("x-1 > 0")}
     * is {@code c["x-1"] > 0}, so write arithmetic on {@code x} with spaces ({@code x - 1 > 0} is {@code c.x - 1 > 0}). It is not read
     * as the column when the builder qualifies a later segment as a property: with {@code @Column("e-mail")} and a property
     * {@code mail} (with or without a property {@code e}), {@code e-mail} stays the arithmetic {@code c.e-c.mail}, while with only a
     * property {@code e} it is the column {@code c["e-mail"]}; nor under {@link NamingPolicy#SCREAMING_SNAKE_CASE}, which upper-cases
     * it ({@code FIRST-NAME} becomes {@code c.FIRST-c.NAME}). A column name that is a number ({@code @Column("2023")}) is the column
     * only where the SQL builder writes it after the alias ({@code Filters.eq("y2023", 1)} is {@code c["2023"] = @p0}); a bare number
     * in a raw expression, a selected expression or sub-query text ({@code year = 2023}) stays the number. So does one that spells a
     * numeric name holding a {@code .} or {@code +} ({@code @Column("1.5")}, {@code ".5"}, {@code "+7"}): {@code year > 1.5} is
     * {@code c.year > 1.5} whatever columns the entity declares. Every numeric column is reached through its property name, in a
     * value condition, a selection and a raw expression alike: with {@code @Column("1.5") rate}, {@code Filters.expr("rate > 1.5")} is
     * {@code c["1.5"] > 1.5}. A
     * {@code @Column} name that is a path is sent as written: {@code @Column("address.city")} is the
     * nested path {@code c.address.city}, so a stored field whose name holds a dot is mapped with the bracket accessor,
     * {@code @Column("c[\"address.city\"]")}. A name after a {@code .} is a member name, also after a spaced {@code .}: {@code meta . firstName} stays
     * {@code c.meta . firstName}, even if {@code firstName} is a property. The naming policy still converts such a member name as it
     * converts every name of a raw expression ({@code meta . firstName} and {@code meta.firstName} become {@code c.meta . first_name}
     * and {@code c.meta.first_name} under {@link NamingPolicy#SNAKE_CASE}), except one glued to a {@code .} that follows whitespace
     * ({@code meta .firstName} stays {@code c.meta .firstName}). Because the alias the SQL builder puts before such a
     * property is dropped there, a member literally named {@code c} after a spaced {@code .} ({@code meta . c.y}) cannot be told apart
     * from it and becomes {@code c.meta . y}; write such a member with the bracket accessor ({@code meta["c"].y}). The FROM source is the entity's table name when that name is
     * a plain identifier that is not a reserved word. Another name (an entity named {@code Order}, or a {@code @Table} name such as
     * {@code sales.orders}, {@code sales orders} or {@code o'neil}) is dropped, so the query reads {@code FROM c}, which Cosmos DB
     * resolves to the queried container just the same; only a {@code @Table} name that is a subquery wrapped as a whole in parentheses
     * and starting with {@code SELECT}, such as {@code (SELECT VALUE ...)}, is kept as written ({@code (orders)} is dropped too).</p>
     *
     * <p>{@code EXISTS} and {@code NOT EXISTS} subqueries supplied through {@code Filters.subQuery(...)} retain their own
     * identifiers, including array, unary, and parenthesized projections that omit {@code FROM}. Qualification with {@code c}
     * resumes for properties in the surrounding condition after the subquery closes. Use {@code Filters.subQuery(...)} for
     * literal subquery SQL; {@code Filters.expr(...)} still applies the SQL builder's property mapping and naming policy. A subquery
     * built from an entity class ({@code Filters.subQuery(Product.class, List.of("id"), cond)}) is rendered as relational SQL with a
     * quoted alias ({@code SELECT id AS "id" FROM product WHERE ...}), which Cosmos DB rejects as a syntax error; write it as Cosmos
     * SQL text instead, such as {@code Filters.subQuery("SELECT VALUE 1 FROM t IN c.tags WHERE t = ?", List.of("x"))}, whose
     * {@code ?} placeholders are bound like those of the surrounding condition. Comments in such text ({@code -- ...} up to the end of
     * the line, {@code /* ... *}{@code /}) are removed, each replaced by one space, as the SQL builder removes them from
     * {@code Filters.expr} text, so a {@code ?}, quote or keyword inside one has no effect; {@code --} always starts a comment outside
     * a string literal, also in {@code a --1}, so write a double negation with a space ({@code a - -1}).</p>
     *
     * <p>Within one {@code Filters.expr(...)}, the SQL builder cannot tell whether a backslash escapes a quote, so property names
     * after a backslash-escaped quote (as in {@code name = 'O\'Brien' AND bonusPoints > 1}) are qualified but not converted by the
     * naming policy ({@code c.bonusPoints} rather than {@code c.bonus_points} under {@link NamingPolicy#SNAKE_CASE}). Supply such values
     * through value conditions such as {@code Filters.eq}, which send them as query parameters, or keep the literal in its own
     * expression. A name inside an array literal ({@code [...]}) and a name glued to a {@code :} ({@code flag ? a:firstName},
     * {@code {a:firstName}}), which the SQL builder copies as written (it reads the former as a bracket-quoted SQL identifier and the
     * latter as a named parameter), are mapped like every other name of the expression, in conditions and selections alike:
     * {@code Filters.expr("[firstName IS NULL] = [true]")} renders {@code [IS_NULL(c.first_name)] = [true]} under
     * {@link NamingPolicy#SNAKE_CASE}, a property with a {@code @Column} name is that column
     * ({@code ARRAY_CONTAINS([firstName, lastName], 'a')} with {@code @Column("fn") firstName} is
     * {@code ARRAY_CONTAINS([c.fn, c.last_name], 'a')}), and a path through a collection or an array of beans is rejected there
     * too. Inside a subquery written in the expression, where the SQL builder converts and qualifies the other names as it does
     * outside, the names in an array literal or glued to a {@code :} are the exception: they stay as written. The SQL builder ends
     * an array literal at the first {@code ]}, also at one inside a string literal, and then reads the quotes after it the other way
     * round, so that it converts words inside a later string literal (for {@code ['a]b'] = tags AND name = 'foo bar'} it generates
     * {@code 'FOO bar'} under {@link NamingPolicy#SCREAMING_SNAKE_CASE}). The rule: when the generated text and the expression as
     * written agree up to the opening quote of a string literal (a quote glued to a name, as in a column name {@code o'clock}, opens
     * none) and differ inside it, the query is rejected with an {@code IllegalArgumentException} rather than sent with the altered
     * literal. Inside a sub-query written in the expression, whose names the builder converts, only the literals are compared: the
     * names are taken to match wherever both texts have one. The two texts are compared from the start, so a literal after the
     * point where they stop matching is not checked, in a sub-query or not (for example after a quote glued to a name, such as a
     * column name {@code o'clock} written in the expression: {@code [o'clock] = tags AND ['a]b'] = [1] AND 'foo bar' = 'x'} is sent
     * as the builder generated it). Supply such strings through value conditions such
     * as {@code Filters.eq}, or keep the array literal in an expression of its own. If the two cannot be matched for another reason
     * while a name in those positions needs mapping, the query is rejected too, rather than sent with that name unmapped; write the
     * name as stored with the bracket accessor ({@code c["first_name"]}). A selection that holds a comma outside string literals,
     * brackets, braces and parentheses ({@code "[firstName], lastName"}) is not one member of the result and is rejected with an
     * {@code IllegalStateException}; select its parts separately.</p>
     *
     * <p>Under {@link NamingPolicy#SCREAMING_SNAKE_CASE} the SQL builder upper-cases every identifier of a {@code Filters.expr(...)}
     * expression, including the item alias of Cosmos DB's bracket property accessor ({@code c['x']}). The alias is restored for the
     * surrounding condition, also in function-argument position ({@code ARRAY_CONTAINS(c['tags'], 'x')}), but not inside a subquery
     * written in the same {@code Filters.expr(...)}, where {@code C} may be the subquery's own alias: in
     * {@code EXISTS(SELECT VALUE t FROM t IN c.children WHERE t.x = c['y'])} the outer-item accessor renders as {@code C['y']} (and the
     * subquery's own identifiers as {@code T}, {@code c.CHILDREN}, {@code T.X}), which silently matches nothing. Supply such a subquery
     * through {@code Filters.subQuery(...)}, which bypasses the SQL builder's naming-policy identifier conversion (while still normalizing
     * {@code IS [NOT] NULL}, uppercase boolean/null literals, and reserved or non-ASCII {@code .prop} member accesses, and writing a
     * {@code @Column} name that is not a property path with the bracket accessor, {@code first-name} as {@code c["first-name"]}), and
     * keep the outer accessors in the surrounding condition. The same upper-casing reaches every other name of such an expression,
     * including one in a selected expression.</p>
     *
     * <p>The SQL builder maps a word of a raw expression that is spelled like a key of its mapping of the entity (a property name or
     * a column name) as that property, also a keyword: under {@link NamingPolicy#SCREAMING_SNAKE_CASE} a keyword in any letter case
     * when the entity has a property named like it, under {@link NamingPolicy#CAMEL_CASE} and {@link NamingPolicy#SNAKE_CASE} the
     * keyword in that property's lower-case spelling, and under every policy one spelled like a {@code @Column} name
     * ({@code @Column("VALUE")}). A clause keyword of a subquery written in the expression or a selected expression ({@code SELECT},
     * {@code DISTINCT}, {@code TOP} and {@code VALUE} of its projection, {@code FROM}, {@code IN} and {@code JOIN} of its FROM
     * clause, {@code WHERE}, {@code ORDER BY}, {@code GROUP BY}, {@code OFFSET}, {@code LIMIT} and {@code AS}) mapped so
     * ({@code SELECT value t FROM t IN c.tags} became {@code SELECT c["value"] t ...}, which Cosmos DB runs as a projection of
     * {@code c["value"]} aliased {@code t}, silently returning objects instead of the elements) is written back as written where it
     * stands in clause position, while the same word as an operand stays the property ({@code WHERE t = value} is
     * {@code WHERE t = c["value"]}), also as the projection ({@code SELECT VALUE value FROM ...} is
     * {@code SELECT value c["value"] FROM ...}, {@code SELECT TOP 1 in FROM ...} is {@code SELECT TOP 1 c["in"] FROM ...}); so does a
     * word spelled like a projection modifier right before {@code FROM}, which is the projection ({@code SELECT TOP 1 value FROM ...}
     * and {@code SELECT DISTINCT value FROM ...} project {@code c["value"]}). Should the generated
     * query not be readable side by side with the query as written, such a
     * subquery is rejected with an {@code IllegalArgumentException} instead; supply it through {@code Filters.subQuery(...)} then.
     * Nothing else is written back: an entity with a property named like an operator keyword ({@code not}, {@code in}, {@code as},
     * {@code escape}) cannot use that keyword in such a spelling elsewhere in a raw expression ({@code x IS NOT NULL} becomes
     * {@code c.X IS c["NOT"] null} under {@link NamingPolicy#SCREAMING_SNAKE_CASE}, and {@code name LIKE 'a!%' escape '!'} becomes
     * {@code c.name LIKE 'a!%' c["escape"] '!'} under {@link NamingPolicy#CAMEL_CASE} with a property {@code escape}, which Cosmos DB
     * rejects); use the structured conditions ({@code Filters.isNotNull}, {@code Filters.not}, {@code Filters.like}) or
     * {@code Filters.subQuery(...)} there. A keyword directly before {@code (} always stays the keyword, because the builder reads
     * it as a function name, so an IN list ({@code x IN (1, 2)}) and {@code NOT (bits = 1)} work under every policy. Inside an array
     * literal and after a glued {@code :}, where the builder maps nothing, an upper-case operator or literal keyword
     * ({@code NOT}, {@code AND}, {@code OR}, {@code IN}, {@code IS}, {@code BETWEEN}, {@code LIKE}, {@code AS}, {@code ESCAPE} before
     * a string literal, {@code TRUE}, {@code FALSE}, {@code NULL}, {@code UNDEFINED}) stays the keyword also before other text
     * ({@code [x IS NOT NULL]} is {@code [NOT IS_NULL(c.X)]}), while the property is the property where it is written by its own
     * name ({@code [not - 1]}). Any
     * other word is mapped there as outside the brackets under every naming policy, so a column named like a clause keyword
     * ({@code @Column("VALUE")}) is that column in both ({@code [VALUE] = tags} is {@code [c["VALUE"]] = c.tags} under
     * {@link NamingPolicy#CAMEL_CASE}). An object-literal key is a member
     * name of the object, not a property reference: it is sent exactly as written under every naming policy, after <code>{</code>
     * and after {@code ,} alike, also in a nested object, while the member's value is an expression and is mapped. So
     * {@code {a: x, b: y}} renders {@code {a: c.X, b: c.Y}} under {@link NamingPolicy#SCREAMING_SNAKE_CASE}, and
     * {@code {a: 1, firstName: x}} renders {@code {a: 1, firstName: c.x}} under {@link NamingPolicy#SNAKE_CASE}, whether or not
     * {@code firstName} is a property (Cosmos DB keys are case-sensitive). Only inside a subquery written in the same
     * {@code Filters.expr(...)} is an unquoted key still converted like a name; quote the key there ({@code {"b": y}}) or use
     * {@code Filters.subQuery(...)}.</p>
     *
     * <p>A single {@code ?} outside string literals is a positional placeholder unless it is Cosmos DB's conditional operator
     * ({@code flag ? a : b}) in a {@code Filters.expr(...)} or in a subquery's SQL text: a {@code ?} that follows a complete operand
     * (a name, a literal, a closing parenthesis, bracket or brace, or a placeholder) and is followed by more text is the conditional
     * delimiter and is not bound, so {@code and(eq("id", x), expr("(flag ? name : id) = 'a'"))} binds one parameter. A placeholder must
     * therefore follow an operator, comma, colon, opening parenthesis or bracket, or a keyword such as {@code AND}, {@code IN} or
     * {@code VALUE}, as it always does in SQL generated from conditions and in valid Cosmos SQL text. The coalesce operator {@code ??}
     * is never counted.</p>
     *
     * <p>A property whose type is a bean, or a collection of beans, is a sub-entity to the SQL builder, which maps a path through it
     * to the sub-entity class's table ({@code address.city} for {@code homeAddress.city} on a property {@code homeAddress} of type
     * {@code Address}), a field no document has. In a condition, such a path addresses the nested document field instead:
     * {@code Filters.eq("homeAddress.city", "x")} renders {@code c.homeAddress.city = @p0}, and so does the path spelled in a raw
     * expression ({@code Filters.expr("UPPER(homeAddress.city) = 'X'")}, {@code c.homeAddress.city}). Each segment is named as a
     * top-level property is, by its {@code @Column} name or else by its name under the naming policy
     * ({@code c.home_address.zip_code} under {@link NamingPolicy#SNAKE_CASE}), with the bracket accessor for a name that is a reserved
     * word or no plain identifier ({@code c.homeAddress["house-no"]}); a nested {@code @Column} name that is itself a path continues
     * the nested path as written ({@code @Column("geo.city")} is {@code c.homeAddress.geo.city}), without a leading item alias
     * ({@code @Column("c.geo.city")} and {@code @Column("c[\"first.name\"]")} are {@code c.homeAddress.geo.city} and
     * {@code c.homeAddress["first.name"]}). A path through a collection or an array of beans ({@code homes.city} on a property
     * {@code List<Address> homes} or {@code Address[] homes} without {@code @Column}) has no value
     * in Cosmos DB, where a member access on an array is undefined, so a condition holding one, as a value condition or in a raw
     * expression, and a selected text holding one, is rejected with an {@code IllegalArgumentException}; test the
     * elements with a subquery
     * ({@code Filters.exists(Filters.subQuery("SELECT VALUE 1 FROM t IN c.homes WHERE t.city = ?", List.of("x")))}, nested once
     * more for each further collection or array on the path) or an index
     * ({@code homes[0].city}). What is rejected is exactly a path whose every segment names a mapped property (not
     * {@code @NonColumn} or {@code @Transient}) of the bean class reached so far, in any spelling the bean's property lookup
     * resolves (another letter case, underscores, a {@code @JsonXmlField} alias: {@code children.Id} and {@code HOMES.city} are
     * rejected like {@code children.id} and {@code homes.city}), whose segments before the last are beans,
     * collections of beans or arrays of beans without {@code @Column}, at least one of them a collection or an array, and whose
     * last segment is any such property, a column, a bean or another collection or array ({@code homes.country} and
     * {@code homes.phones} are rejected like {@code homes.city}); at any depth, also where the
     * classes refer to themselves or each other ({@code children.children.id} on {@code Node[] children}). Any other spelling is
     * not rejected: an unknown member ({@code homes.other}), a path through any other container ({@code Optional<Address>},
     * {@code Map<String, Address>}) or through a container marked {@code @Column}, and a path that is not a key of the SQL
     * builder's mapping and runs through beans only ({@code parent.parent.id} on a self-referential {@code Node parent}, which is
     * the document path {@code c.parent.parent.id}) are sent as written under the naming policy, except that a path whose first
     * segment spells exactly a property that is no sub-entity (a map, a bean marked {@code @Column}, any other property; not one named
     * {@code c}, which is the item alias there) is written
     * like a sub-entity path as far as it runs through beans: each segment that spells exactly a property of the bean reached so far
     * by that property's {@code @Column} name or else its name under the naming policy, the rest under the naming policy. So
     * {@code meta.k} with {@code @Column("m") Map<String, Object> meta} is {@code c.m.k}, as {@code meta} is {@code c.m}, in a value
     * condition, a raw expression and a selection alike, and {@code named.city} with {@code @Column("addr") Address named} is
     * {@code c.addr.city}; a {@code @Column} name that is not a path is the bracket accessor there too
     * ({@code c["first-name"].k}). Selecting a sub-entity property
     * ({@code homeAddress}), which the SQL builder expands into the sub-entity's columns, through {@code selectPropNames} is rejected
     * with an {@code IllegalArgumentException}, and so is a selected text that holds, anywhere, a path the SQL builder maps through
     * a sub-entity's table: a path to one of the sub-entity's own columns, at any depth the builder expands
     * ({@code homeAddress.city}, {@code homeAddress.country.isoCode}, {@code UPPER(homeAddress.city)},
     * {@code flag ? homeAddress.city : id}, {@code c.homeAddress.city}, {@code [homeAddress.city]}). A path through a sub-entity
     * that the builder does not map that way, one that ends at a nested bean or at a collection of beans, is not rejected: it is
     * selected as the document path ({@code homeAddress.country} is {@code c.homeAddress.country}, or
     * {@code c.home_address.country} under {@link NamingPolicy#SNAKE_CASE}). A path through beans only is mapped by the SQL
     * builder, and so rewritten in a condition and rejected in a selection, only when it spells the property name exactly and
     * directly joins its segments with {@code .}; {@code HomeAddress.city}, {@code homeAddress .city},
     * {@code homes[0].city}, a path through a {@code @JsonXmlField} alias and a quoted text are
     * sent as written. A condition on such a whole property ({@code Filters.isNull("homeAddress")}, {@code Filters.eq("homes", x)},
     * also inside {@code and}/{@code or}/{@code not}), which the SQL builder expands into the sub-entity's column list
     * ({@code c.address.city, IS_NULL(c.address.zip)}, a query Cosmos DB rejects), is rejected with an
     * {@code IllegalArgumentException} too; its property name is matched like the builder's property lookup, case-insensitively and
     * by alias. Annotate such a property with
     * {@link com.landawn.abacus.annotation.Column @Column} (without a name) so that it is mapped as an ordinary property
     * ({@code c.homeAddress.city} under {@link NamingPolicy#CAMEL_CASE}; selecting it projects the whole nested object; a
     * {@code @NonColumn} property is expanded all the same, so it needs the bracket accessor), or write the
     * path with the bracket accessor, whose names are sent as written, for example
     * {@code Filters.expr("c[\"homeAddress\"][\"city\"] = 'x'")}.</p>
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
     * @throws IllegalArgumentException if {@code targetClass} is null (rejected before any query is built or sent) or is not a
     *         bean class with properties, such as {@code Map} or {@code JsonNode} (the query builder derives the FROM source and property
     *         names from it), if
     *         {@code whereClause} has a null operator or is or contains a {@code Criteria}, standalone {@code SubQuery}, SQL clause, JOIN,
     *         {@code ON}/{@code USING} connector, quantified-subquery operand, or blank or comment-only {@code SqlExpression} (rejected by
     *         {@code SqlBuilder.where(Condition)}), if it names a whole bean-typed (sub-entity) property without {@code @Column} or a
     *         path through a collection or an array of beans, or holds a name inside an array literal or glued to a {@code :} that
     *         cannot be mapped reliably or a string literal that the SQL builder changed (see
     *         {@link #streamItems(Condition, Class)}), if it holds an {@code IS [NOT] NAN}, {@code IS [NOT] INFINITE} or
     *         {@code IS [NOT] UNKNOWN} test (for example from {@code Filters.isNaN}), which Cosmos DB lacks, if the generated query has a
     *         different number of positional placeholders and parameter values when the parameter list is nonempty, or if the Cosmos
     *         SDK's default JSON serializer cannot convert a condition value (for example a bean without properties or a
     *         {@code java.util.Optional}); values are converted when the query is created
     * @see Condition for condition construction
     * @see com.landawn.abacus.query.Filters for available filter operations
     */
    @Beta
    public final <T> Stream<T> streamItems(final Condition whereClause, final Class<T> targetClass) throws IllegalArgumentException {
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
     * @throws IllegalArgumentException if {@code targetClass} is null (rejected before any query is built or sent) or is not a
     *         bean class with properties, such as {@code Map} or {@code JsonNode} (the query builder derives the FROM source and property
     *         names from it), if
     *         {@code whereClause} has a null operator or is or contains a {@code Criteria}, standalone {@code SubQuery}, SQL clause, JOIN,
     *         {@code ON}/{@code USING} connector, quantified-subquery operand, or blank or comment-only {@code SqlExpression} (rejected by
     *         {@code SqlBuilder.where(Condition)}), if it names a whole bean-typed (sub-entity) property without {@code @Column} or a
     *         path through a collection or an array of beans, or holds a name inside an array literal or glued to a {@code :} that
     *         cannot be mapped reliably or a string literal that the SQL builder changed (see
     *         {@link #streamItems(Condition, Class)}), if it holds an {@code IS [NOT] NAN}, {@code IS [NOT] INFINITE} or
     *         {@code IS [NOT] UNKNOWN} test (see {@link #streamItems(Condition, Class)}), if the generated query has a different number of
     *         positional placeholders and parameter values when the parameter list is nonempty, if the Cosmos SDK's default JSON
     *         serializer cannot convert a condition value (for example a bean without properties or a {@code java.util.Optional}), or if
     *         {@code options} sets both a partition key and a feed range (rejected by the SDK); all of these are detected when the query
     *         is created
     */
    @Beta
    public final <T> Stream<T> streamItems(final Condition whereClause, final CosmosQueryRequestOptions options, final Class<T> targetClass)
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
     * selected text ({@code "flag ? a : b": c.flag ? c.a : c.b}). A selected expression is qualified and rewritten like the condition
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
     * @param selectPropNames collection of property names to select (null or empty for SELECT *, selecting all fields)
     * @param whereClause the condition object defining the WHERE clause (can be null for no filter)
     * @param targetClass the class type for deserializing the results (must not be null)
     * @return a Stream of items with only selected properties populated;
     *         Cosmos service failures are raised as {@link CosmosException} when the returned results are consumed.
     * @throws IllegalArgumentException if {@code targetClass} is null (rejected before any query is built or sent) or is not a
     *         bean class with properties, such as {@code Map} or {@code JsonNode} (the query builder derives the FROM source and property
     *         names from it), if
     *         {@code selectPropNames} contains a null, empty, or blank element or an element that is a bean-typed property without
     *         {@code @Column}, or holds a path the SQL builder maps through such a property's table (a path to one of its own columns,
     *         such as {@code homeAddress.city}) or a path through a collection or an array of beans (see
     *         {@link #streamItems(Condition, Class)}), if {@code whereClause} has a null operator or is
     *         or contains a {@code Criteria}, standalone {@code SubQuery}, SQL clause, JOIN, {@code ON}/{@code USING} connector,
     *         quantified-subquery operand, or blank or comment-only {@code SqlExpression} (rejected by {@code SqlBuilder.where(Condition)}),
     *         or names a whole sub-entity property or a path through a collection or an array of beans, if the condition or a selected
     *         expression holds a name inside an array literal or glued to a {@code :} that cannot be mapped reliably, a string literal that
     *         the SQL builder changed (see {@link #streamItems(Condition, Class)}), or an {@code IS [NOT] NAN},
     *         {@code IS [NOT] INFINITE} or {@code IS [NOT] UNKNOWN} test, if the generated query has a different number of positional
     *         placeholders and parameter values when the parameter list is nonempty, or if the Cosmos SDK's default JSON serializer cannot
     *         convert a condition value (for example a bean without properties or a {@code java.util.Optional}); values are converted when
     *         the query is created
     * @throws IllegalStateException if the generated selected-property expressions cannot be converted to a Cosmos projection, such as
     *         a wildcard next to other selections, a {@code c.*} selection (also alone), an expression with an inline {@code AS} alias, or
     *         a selection that holds a comma outside string literals, brackets, braces and parentheses ({@code "[firstName], lastName"};
     *         select its parts separately)
     */
    @Beta
    public final <T> Stream<T> streamItems(final Collection<String> selectPropNames, final Condition whereClause, final Class<T> targetClass)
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
     *     options,
     *     Product.class
     * );
     * }</pre>
     *
     * @param <T> the type of the items to stream
     * @param selectPropNames collection of property names to select (null or empty for SELECT *, selecting all fields)
     * @param whereClause the condition object defining the WHERE clause (can be null for no filter)
     * @param options query options controlling execution behavior (can be null for default behavior)
     * @param targetClass the class type for deserializing the results (must not be null)
     * @return a Stream of items with only selected properties populated;
     *         Cosmos service failures are raised as {@link CosmosException} when the returned results are consumed.
     * @throws IllegalArgumentException if {@code targetClass} is null (rejected before any query is built or sent) or is not a
     *         bean class with properties, such as {@code Map} or {@code JsonNode} (the query builder derives the FROM source and property
     *         names from it), if
     *         {@code selectPropNames} contains a null, empty, or blank element or an element that is a bean-typed property without
     *         {@code @Column}, or holds a path the SQL builder maps through such a property's table (a path to one of its own columns,
     *         such as {@code homeAddress.city}) or a path through a collection or an array of beans (see
     *         {@link #streamItems(Condition, Class)}), if {@code whereClause} has a null operator or is
     *         or contains a {@code Criteria}, standalone {@code SubQuery}, SQL clause, JOIN, {@code ON}/{@code USING} connector,
     *         quantified-subquery operand, or blank or comment-only {@code SqlExpression} (rejected by {@code SqlBuilder.where(Condition)}),
     *         or names a whole sub-entity property or a path through a collection or an array of beans, if the condition or a selected
     *         expression holds a name inside an array literal or glued to a {@code :} that cannot be mapped reliably, a string literal that
     *         the SQL builder changed (see {@link #streamItems(Condition, Class)}), or an {@code IS [NOT] NAN},
     *         {@code IS [NOT] INFINITE} or {@code IS [NOT] UNKNOWN} test, if the generated query has a different number of positional
     *         placeholders and parameter values when the parameter list is nonempty, if the Cosmos SDK's default JSON serializer cannot
     *         convert a condition value (for example a bean without properties or a {@code java.util.Optional}), or if {@code options}
     *         sets both a partition key and a feed range (rejected by the SDK); all of these are detected when the query is created
     * @throws IllegalStateException if the generated selected-property expressions cannot be converted to a Cosmos projection, such as
     *         a wildcard next to other selections, a {@code c.*} selection (also alone), an expression with an inline {@code AS} alias, or
     *         a selection that holds a comma outside string literals, brackets, braces and parentheses (see
     *         {@link #streamItems(Collection, Condition, Class)})
     * @see NamingPolicy for field name mapping behavior
     * @see com.landawn.abacus.query.Filters for available filter operations
     */
    @Beta
    public final <T> Stream<T> streamItems(final Collection<String> selectPropNames, final Condition whereClause, final CosmosQueryRequestOptions options,
            final Class<T> targetClass) throws IllegalArgumentException, IllegalStateException {
        final SP sp = prepareQuery(targetClass, selectPropNames, whereClause);

        return streamByPage(cosmosContainer.queryItems(toSqlQuerySpec(sp), options, targetClass));
    }

    /**
     * Streams the items of {@code pagedIterable} page by page. The paged iterable must already be created, so that argument errors
     * the SDK detects when the query is created are still thrown by the calling method.
     */
    private static <T> Stream<T> streamByPage(final CosmosPagedIterable<T> pagedIterable) {
        // WHY: CosmosPagedIterable.stream() subscribes at once to the SDK's item flux, which flattens the pages with a flatMap that
        // requests 256 pages on top of the SDK pipeline's own read-ahead, so it read several hundred pages ahead (461 measured against a
        // fake gateway with azure-cosmos 4.83), also for a stream never consumed, and closing the stream did not cancel it.
        // streamByPage() adds only the blocking iterator's one-page prefetch to the pipeline's own read-ahead (for a query, a flatMap
        // of 256 pages plus the partition prefetch: 261 to 273 pages measured; readAllItems has no such flatMap (unless an
        // availability strategy applies to two or more regions, which adds a default-concurrency one), only the about 64
        // pages of its two container/partition flatMaps plus the partition prefetch: 85 to 105 measured, with 2 to 64 CPUs; no
        // option lowers either much) and cancels the subscription when the stream is closed, which the abacus stream does after its
        // terminal operation; deferring it sends nothing until the stream is consumed. Failures are still thrown on consumption, as
        // before. What must hold: the page stream is created (subscribed) only by the first hasNext()/next() of a consumed stream,
        // and closing a stream that was never consumed creates and cancels nothing. The deferral is written out here (an
        // ObjIterator.defer supplier that runs on first use, and an onClose that closes only a page stream that exists) instead of
        // using Stream.defer, so that this does not depend on what Stream.defer does on close: up to abacus-common 8.3.4, closing a
        // deferred stream that was never consumed ran its supplier, which subscribed and requested the first page only to cancel
        // it (8.3.5 no longer does).
        final Holder<java.util.stream.Stream<FeedResponse<T>>> pages = new Holder<>();

        return Stream.of(ObjIterator.<FeedResponse<T>> defer(() -> {
            final java.util.stream.Stream<FeedResponse<T>> pageStream = pagedIterable.streamByPage();

            try {
                final java.util.Iterator<FeedResponse<T>> iterator = pageStream.iterator();
                pages.setValue(pageStream);
                return iterator;
            } catch (final Throwable e) {
                try {
                    pageStream.close();
                } catch (final Throwable suppressed) {
                    e.addSuppressed(suppressed);
                }

                throw e;
            }
        })).onClose(() -> {
            final java.util.stream.Stream<FeedResponse<T>> pageStream = pages.value();

            if (pageStream != null) {
                pages.setValue(null);
                pageStream.close();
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
        final StringBuilder sb = new StringBuilder(query.length() + parameterCount * 3);
        final int len = query.length();
        int replaced = 0;
        int totalPlaceholders = 0;
        char quote = 0;

        for (int i = 0; i < len; i++) {
            final char ch = query.charAt(i);

            if (quote != 0) {
                sb.append(ch);

                if (ch == '\\' && i + 1 < len) {
                    // Cosmos string literals use JSON-style backslash escapes. Copy the escaped
                    // character verbatim so an escaped quote cannot terminate the literal.
                    sb.append(query.charAt(++i));
                } else if (ch == quote && i + 1 < len && query.charAt(i + 1) == quote) {
                    // Keep doubled delimiters inside the quoted region so embedded question marks are not treated as placeholders.
                    sb.append(query.charAt(++i));
                } else if (ch == quote) {
                    quote = 0;
                }
            } else if (ch == '\'' || ch == '"') {
                quote = ch;
                sb.append(ch);
            } else if (ch == '?' && i + 1 < len && query.charAt(i + 1) == '?') {
                // "??" is the Cosmos DB coalesce operator from a raw expression such as "(c.discount ?? 0) > 1", never two
                // placeholders: SqlBuilder always separates its placeholders with an operator, keyword, or comma. Pairing left to
                // right ("???" = "??" + one placeholder), skipping string literals, matches how abacus-query's ParsedSql counts the
                // user-written bindings of a raw sub-query, so both counts agree; the comments it skips are no longer in the query
                // (toCosmosColumnNames removed them).
                sb.append(ch).append(query.charAt(++i));
            } else if (ch == '?' && isCosmosTernaryDelimiter(query, i)) {
                // The conditional operator of a raw expression or subquery ("flag ? a : b", "(t ? 1 : 0) = 1"). Counted as a placeholder,
                // it failed every condition that also carried a parameter value with a count mismatch. A placeholder never follows a
                // complete operand: the SQL builder emits it after an operator, comma, opening bracket or keyword ("= ?", "IN (?, ?)",
                // "BETWEEN ? AND ?", "LIKE ?"), and so does valid Cosmos SQL text. The same rule ends an IS NULL operand.
                sb.append(ch);
            } else if (ch == '?') {
                totalPlaceholders++;

                if (replaced < parameterCount) {
                    sb.append("@p").append(replaced++);
                } else {
                    sb.append(ch);
                }
            } else {
                sb.append(ch);
            }
        }

        if (totalPlaceholders != parameterCount) {
            throw new IllegalArgumentException("Query parameter count mismatch: expected " + parameterCount + " placeholders but found " + totalPlaceholders);
        }

        return sb.toString();
    }

    /**
     * Builds the Cosmos query using the configured naming policy and mapped properties.
     *
     * @throws IllegalArgumentException if {@code targetClass} is null or the selected properties or condition cannot be represented by the SQL builder
     * @throws IllegalStateException if a requested projection cannot be converted to a Cosmos VALUE object
     */
    private SP prepareQuery(final Class<?> targetClass, final Collection<String> selectPropNames, final Condition whereClause)
            throws IllegalArgumentException, IllegalStateException {
        return prepareQuery(targetClass, selectPropNames, whereClause, 0);
    }

    /**
     * Builds the Cosmos query using the configured naming policy and mapped properties.
     * Releases the internal builder on both successful construction and configuration failure.
     *
     * @throws IllegalArgumentException if {@code targetClass} is null or the selected properties or condition cannot be represented by the SQL builder
     * @throws IllegalStateException if a requested projection cannot be converted to a Cosmos VALUE object
     */
    private SP prepareQuery(final Class<?> targetClass, final Collection<String> selectPropNames, final Condition whereClause, final int count)
            throws IllegalArgumentException, IllegalStateException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        // NO_MAPPING for most entities: only one with a sub-entity property, an array of beans, a number-like @Column name, a
        // @Column name other than the property's name under the naming policy or a bean marked @Column needs its own mapping
        final CosmosSqlBuilder.Mapping cosmosMapping = CosmosSqlBuilder.mapping(targetClass, namingPolicy);
        checkNoSubEntitySelection(targetClass, selectPropNames, namingPolicy, cosmosMapping);
        checkNoSubEntityCondition(targetClass, whereClause);

        final Dsl dsl;

        switch (namingPolicy) {
            case SNAKE_CASE:
                dsl = PSC;
                break;

            case SCREAMING_SNAKE_CASE:
                dsl = PAC;
                break;

            case CAMEL_CASE:
                dsl = PLC;
                break;

            default:
                throw new IllegalStateException("Unsupported naming policy: " + namingPolicy);
        }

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

            if (count > 0) {
                sqlBuilder.limit(count);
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
        final SP mapped = mapCosmosNamesLeftAsWritten(built, targetClass, selectPropNames, whereClause, count, columnNames, cosmosPropColumnInfoMap,
                namingPolicy);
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
     * Maps the names of the generated query that the SQL builder copied as written instead of mapping them, gives the
     * object-literal keys it converted their spelling back, and writes back the clause keywords of a sub-query written in a raw
     * expression that it mapped as properties named like them ({@link #appendCosmosNamesMapped}). Everything else of {@code built}
     * is returned unchanged, and so is a query that holds neither an array literal, nor a name glued to a {@code :}, nor an object
     * literal, nor, for an entity whose mapping has a key spelled like such a keyword, a sub-query (nearly every query).
     *
     * <p>The SQL builder reads a {@code [} that is not glued to a name as the start of a bracket-quoted SQL identifier, which it
     * copies up to the next {@code ]} ({@code [firstName, id]}; a nested or doubled bracket makes it copy more, up to the rest of the
     * expression), and a name glued to a {@code :} as a named parameter ({@code flag ? a:firstName}, {@code {a:firstName}}). Such a
     * name got neither its column name ({@code @Column}, the naming policy, the bracket accessor of a numeric column, the document
     * path of a sub-entity) nor the rejection of a path through a collection or an array of beans, and was then qualified like a
     * mapped name ({@code c.firstName}): the query silently read a member no document has, while the same name outside the brackets
     * was mapped. An object-literal key is the opposite case: it is a member name of the object, not a property reference, but the
     * builder converts every key but one glued to the <code>{</code> like a name ({@code {a: 1, b: 2}} became {@code {a: 1, B: 2}} under
     * {@link NamingPolicy#SCREAMING_SNAKE_CASE}, and a key named like a property became its column name).</p>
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
     *         written and holds a name that needs mapping or a sub-query of a raw expression with a clause keyword spelled like a key
     *         of the mapping ({@link #checkNoCosmosClauseKeywordMappedInSubQuery})
     */
    private static SP mapCosmosNamesLeftAsWritten(final SP built, final Class<?> targetClass, final Collection<String> selectPropNames,
            final Condition whereClause, final int count, final CosmosSqlBuilder.ColumnNames columnNames,
            final ImmutableMap<String, ColumnInfo> cosmosPropColumnInfoMap, final NamingPolicy namingPolicy) throws IllegalArgumentException {
        final String query = built.query();

        // WHY the sub-query test: inside a sub-query written in a raw expression the builder maps a clause keyword spelled like a
        // key of the entity's mapping (SELECT value t, with a property value) as that property (SELECT c["value"] t), which Cosmos
        // DB reads as a projection with an alias and runs, returning objects instead of values. Only the second rendering tells
        // the keyword as written, so a query that can hold such a sub-query gets it too.
        if (!mayHoldCosmosNamesLeftAsWritten(query) && !(columnNames.clauseKeywordKey() && Strings.indexOfIgnoreCase(query, "SELECT", 1) >= 0)) {
            return built;
        }

        final String fromClause = columnNames.fromClause();

        // the mapping the SQL builder resolved the names of this query through (AbstractQueryBuilder.setEntityClass)
        final ImmutableMap<String, ColumnInfo> propColumnInfoMap = cosmosPropColumnInfoMap != null ? cosmosPropColumnInfoMap
                : Beans.isBeanClass(targetClass) ? QueryUtil.propToColumnInfoMap(targetClass, namingPolicy) : null;
        final AsWrittenQuery asWritten = asWrittenCosmosQuery(selectPropNames, whereClause, count);
        final String mapped = asWritten == null ? null
                : cosmosNamesMapped(query, asWritten, fromClause, N.size(selectPropNames), targetClass, propColumnInfoMap, namingPolicy);

        if (mapped == null) {
            if (asWritten != null && columnNames.clauseKeywordKey()) {
                checkNoCosmosClauseKeywordMappedInSubQuery(asWritten, targetClass, propColumnInfoMap);
            }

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
        // by item, its first part got an alias of its own, so the one selection was sent as two members with made-up keys. Such a
        // select list (and SELECT *) is left exactly as generated, so that it is still rejected.
        final boolean generatedPerSelection = selectionCount > 0 && countTopLevelSqlItems(asWritten, select.length(), asWrittenFromIndex) == selectionCount;
        int fromIndex;

        try {
            fromIndex = appendCosmosNamesMapped(sb, query, select.length(), query.length(), asWrittenQuery, select.length(), asWrittenFromIndex, -1, 0, true,
                    targetClass, propColumnInfoMap, namingPolicy);
        } catch (final IllegalArgumentException e) {
            if (generatedPerSelection) {
                throw e;
            }

            fromIndex = -1; // of a select list that is not mapped anyway: the projection rejects it, as before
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
                asWritten.length(), -1, 0, false, targetClass, propColumnInfoMap, namingPolicy) == query.length() ? sb.toString() : null;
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
                i = (opensSqlQuotedAlias(query, i) ? sqlQuotedIdentifierEnd(query, i, len) : cosmosStringEnd(query, i, len)) - 1;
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
            } else if (isAsciiNameStart(ch) && (i == 0 || !isCosmosNamePart(query, i - 1) && query.charAt(i - 1) != '.' && query.charAt(i - 1) != '@')) {
                final int wordEnd = sqlNameEnd(query, i, len);
                final String word = query.substring(i, wordEnd);
                final int next = skipCosmosWhitespace(query, wordEnd);
                final char nextChar = next < len ? query.charAt(next) : 0;
                final char gluedChar = wordEnd < len ? query.charAt(wordEnd) : 0;
                final boolean gluedToColon = i > 0 && query.charAt(i - 1) == ':' && (i == 1 || query.charAt(i - 2) != ':');

                // WHY an upper-case operator or literal keyword after such an array literal passes: where the copied text ends cannot
                // always be told here (a tail that does not read the same in both renderings), and the builder writes these keywords
                // itself for the structured conditions after the raw expression (BETWEEN ? AND ?, IS NULL, LIKE ?), which were
                // rejected as unmappable for an entity with a property named like one.
                if ((arrayDepth > 0 || gluedToColon || i < copiedTailEnd && !COSMOS_EXPRESSION_KEYWORDS.contains(word)) && nextChar != '(' && gluedChar != '\''
                        && gluedChar != '"' && gluedChar != '`' && !COSMOS_ALIAS.equals(word) && !"ARRAY".equalsIgnoreCase(word)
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
                                : gluedToColon ? ":" + word : query.substring(copiedTailStart, wordEnd);

                        throw new IllegalArgumentException("Cannot map '" + word + "' in '" + fragment
                                + "': the SQL builder copies a name inside an array literal, after a nested array literal or glued to ':' as"
                                + " written, and the query it generated could not be compared with the query as written to tell which names it"
                                + " copied, so the name cannot be mapped reliably. Write the name as the document has it, with the bracket accessor ("
                                + COSMOS_ALIAS + "[\"stored name\"]), which is sent as written, or move the array literal or the ternary into a"
                                + " Filters.expr or selection of its own");
                    }
                }

                i = wordEnd - 1;
            }
        }
    }

    /**
     * Whether {@code query}, as the SQL builder generated it, can hold a name the builder copied as written or an object literal:
     * a {@code [} that is not the subscript of a name the builder converts ({@link #isSubscriptOfConvertedSqlName}), a subscript of
     * such a name whose interior the builder may still have copied ({@link #mayCopySqlSubscriptInterior}), or one of
     * {@link #MAX_RENDERED_SQL_SUBSCRIPT_DEPTH} or more subscripts (the builder copies the interior of a subscript nested that deep),
     * a name glued to a single {@code :}, or a <code>{</code>. Quoted text is not told apart: a needless {@code true} only costs the
     * second rendering.
     */
    private static boolean mayHoldCosmosNamesLeftAsWritten(final String query) {
        int subscripts = 0;

        for (int i = 0, len = query.length(); i < len; i++) {
            final char ch = query.charAt(i);

            // WHY the count and the interior test: the builder renders the interior of a subscript glued to a converted name only up
            // to a nesting depth of 8 and only if it holds no comment, '#' or '$' and is closed; otherwise it copies the interior as
            // written. Such a query was not read for copied names at all ("tags[fooBar /* c */] = 1", nine nested "meta[", an unclosed
            // "tags[fooBar"), so their names were sent unmapped. Counting every subscript bounds the depth without reading quotes.
            if (ch == '{' || ch == '['
                    && (!isSubscriptOfConvertedSqlName(query, i) || ++subscripts >= MAX_RENDERED_SQL_SUBSCRIPT_DEPTH || mayCopySqlSubscriptInterior(query, i))
                    || ch == ':' && i + 1 < len && isAsciiNameStart(query.charAt(i + 1)) && (i == 0 || query.charAt(i - 1) != ':')) {
                return true;
            }
        }

        return false;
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
     * starting with an ASCII letter or underscore ({@code tags[x]}, {@code c.tags[0]}, {@code c["a"]}), or directly continues such a
     * subscript ({@code x["a"]["b"]}; an earlier bracket decides). The builder copies a whole word as written if it starts with
     * anything else, its subscript included, and reads a {@code [} after any other character (a combining mark, a soft hyphen, half
     * of a surrogate pair) as a bracket-quoted identifier, which it copies too. Whether it still copies the interior of such a
     * subscript is {@link #mayCopySqlSubscriptInterior}.
     */
    private static boolean isSubscriptOfConvertedSqlName(final String query, final int bracketIndex) {
        // WHY not just "glued to a letter or digit": the builder converts only a word that starts with an ASCII letter or
        // underscore, so the names in the subscript of any other word (one that starts with a non-ASCII letter or a digit,
        // "1a[firstName]", or a variable, "@p[firstName]") were copied as written, and the query was not read for copied names at all.
        if (bracketIndex > 0 && query.charAt(bracketIndex - 1) == ']') {
            return true;
        }

        // WHY the glue character first: a name character that is no letter or digit (the combining accent U+0301 of"café[fooBar]")
        // continues the word, but the builder glues a subscript only after a letter, digit, '_' or '$', so it read "[fooBar]" as a
        // bracket-quoted identifier and copied it, while the word scan below took it for a converted subscript.
        if (bracketIndex == 0 || !isSqlSubscriptGlueChar(query.charAt(bracketIndex - 1))) {
            return false;
        }

        int start = bracketIndex;

        while (start > 0 && isSqlNameChar(query.charAt(start - 1))) {
            start--;
        }

        return start < bracketIndex && isAsciiNameStart(query.charAt(start)) && (start == 0 || query.charAt(start - 1) != '@');
    }

    /**
     * The selection and condition of a query rendered by a SQL builder that maps no property and converts no name
     * ({@code NamingPolicy.NO_CHANGE}, no entity class): the text the SQL builder generated for the query, token for token, with
     * every name as it was written and without the aliases of the selections, and where in it each raw expression was rendered
     * ({@link AsWrittenQuery}). {@code null} if it cannot be built.
     */
    private static AsWrittenQuery asWrittenCosmosQuery(final Collection<String> selectPropNames, final Condition whereClause, final int count) {
        final AsWrittenSqlBuilder sqlBuilder;

        try {
            sqlBuilder = AsWrittenSqlBuilder.select(selectPropNames);
        } catch (final RuntimeException e) {
            return null;
        }

        boolean built = false;

        try {
            sqlBuilder.from("t " + COSMOS_ALIAS);

            if (whereClause != null) {
                sqlBuilder.where(whereClause);
            }

            if (count > 0) {
                sqlBuilder.limit(count);
            }

            built = true;
            final String query = sqlBuilder.build().query();

            return new AsWrittenQuery(query, sqlBuilder.rawRanges(query));
        } catch (final RuntimeException e) {
            return null;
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
    }

    /**
     * A query rendered as written ({@link #asWrittenCosmosQuery}) and where in it the SQL builder rendered each raw expression (the
     * text of a {@code Filters.expr}, a selected expression): {@code rawRanges} holds the start and the end of each, in the order
     * they occur, or is {@code null} if there is none or where they are cannot be told. Never modified.
     */
    private record AsWrittenQuery(String query, int[] rawRanges) {

        /** The end of the raw expression that holds {@code index} of {@link #query}, or {@code -1} if none holds it. */
        int rawExpressionEnd(final int index) {
            if (rawRanges != null) {
                for (int i = 0; i < rawRanges.length && rawRanges[i] <= index; i += 2) {
                    if (index < rawRanges[i + 1]) {
                        return rawRanges[i + 1];
                    }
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

    /**
     * The SQL builder of {@link #asWrittenCosmosQuery}: what {@code Dsl.PSB.select(...)} creates (no naming policy, no entity
     * class), which records where it renders each raw expression ({@code appendStringExpr}).
     */
    private static final class AsWrittenSqlBuilder extends SqlBuilder {

        // the start and end in the builder's buffer of each raw expression rendered, and the text rendered there
        private final List<int[]> rawExpressionRanges = new ArrayList<>(2);
        private final List<String> rawExpressionTexts = new ArrayList<>(2);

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
            final List<String> propOrColumnNames = N.isEmpty(selectPropNames) ? Arrays.asList("*") : new ArrayList<>(selectPropNames);

            // Checked before the constructor takes the builder's pooled buffer, as the Dsl factory does.
            for (int i = 0, size = propOrColumnNames.size(); i < size; i++) {
                if (Strings.isBlank(propOrColumnNames.get(i))) {
                    throw new IllegalArgumentException("propOrColumnNames[" + i + "] must not be null, empty, or blank");
                }
            }

            return new AsWrittenSqlBuilder(propOrColumnNames);
        }

        @Override
        protected void appendStringExpr(final String expr, final boolean isFromAppendColumn) {
            final int start = _sb.length();

            super.appendStringExpr(expr, isFromAppendColumn);

            final int end = _sb.length();

            if (end > start) {
                rawExpressionRanges.add(new int[] { start, end });
                rawExpressionTexts.add(_sb.substring(start, end));
            }
        }

        /**
         * Where in {@code query}, the text this builder built, it rendered each raw expression ({@link AsWrittenQuery#rawRanges}), or
         * {@code null} if there is none or one is not found where it was rendered (the built text drops a leading space).
         */
        int[] rawRanges(final String query) {
            final int size = rawExpressionRanges.size();

            if (size == 0) {
                return null;
            }

            final int shift = query.startsWith(rawExpressionTexts.get(0), rawExpressionRanges.get(0)[0]) ? 0 : 1;
            final int[] ranges = new int[size * 2];
            int previousEnd = 0;

            for (int i = 0; i < size; i++) {
                final int start = rawExpressionRanges.get(i)[0] - shift;

                // a range out of order (an expression rendered inside another) or not where it was rendered: not told reliably
                if (start < previousEnd || !query.startsWith(rawExpressionTexts.get(i), start)) {
                    return null;
                }

                ranges[2 * i] = start;
                ranges[2 * i + 1] = previousEnd = rawExpressionRanges.get(i)[1] - shift;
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
     * {@code ARRAY[} is never converted by the builder and stays. A string literal must be the same in both texts.</p>
     *
     * <p>A sub-query (a parenthesis that starts with {@code SELECT}) outside the raw expressions ({@link AsWrittenQuery#rawRanges}: a
     * {@code Filters.subQuery}, whose text is not the builder's to map, or one the builder rendered for an entity class) is copied
     * from {@code out} exactly as the builder generated it; only its string literals are compared
     * ({@link #checkNoCosmosLiteralChangedInSubQuery}). A sub-query written in a raw expression is read side by side like the rest
     * (by a call of its own, {@code subQueryStart}), by the rules the builder converts it by: its names keep the builder's mapping,
     * a name inside an array literal or glued to a {@code :} and an object-literal key keep what the builder made of them, and a
     * clause keyword in clause position that the builder mapped as a property named like it gets its spelling back
     * ({@link #isCosmosSubQueryClauseKeyword}). If it cannot be read so, it is copied as generated like any other sub-query, and
     * rejected if it holds a clause keyword spelled like a key of the mapping ({@link #checkNoCosmosClauseKeywordMappedInSubQuery}).</p>
     *
     * <p>In a select list, a selection that is changed here and has no alias gets the alias the builder gives every selection it
     * converts, its text as selected, which keys its member of the VALUE object ({@link #appendCosmosProjectionEntry}).</p>
     *
     * @param outEnd the end of the generated text; for a select list the end of the query, since where the list ends is only known
     *        once it is read (the index returned)
     * @param asWritten the query as written; {@code in} is its text
     * @param subQueryStart {@code -1}, or the index in {@code in} of the {@code (} of the sub-query of a raw expression whose text
     *        (inside its parentheses) {@code in[inStart, inEnd)} is
     * @param subQueryDepth the number of sub-queries {@code in[inStart, inEnd)} is nested in (0 outside any)
     * @return the index of {@code out} up to which it was read when {@code in} was read whole (for a condition, {@code outEnd} if
     *         the two match), or {@code -1} if the two texts differ in more than the names the builder mapped ({@code sb} is then to
     *         be discarded)
     * @throws IllegalArgumentException if a name the builder copied is a path through a collection or an array of beans, or if the
     *         two texts agree up to the opening quote of a string literal of {@code in} (a quote not glued to a name) and differ inside it
     */
    private static int appendCosmosNamesMapped(final StringBuilder sb, final String out, final int outStart, final int outEnd, final AsWrittenQuery asWritten,
            final int inStart, final int inEnd, final int subQueryStart, final int subQueryDepth, final boolean selectList, final Class<?> targetClass,
            final ImmutableMap<String, ColumnInfo> propColumnInfoMap, final NamingPolicy namingPolicy) throws IllegalArgumentException {
        final String in = asWritten.query();
        final String aliasStart = " AS \"";
        final boolean subQuery = subQueryStart >= 0;
        // the '(', '[' and '{' open at the current position outside string literals and sub-queries, innermost last
        final StringBuilder open = new StringBuilder(8);
        int arrayDepth = 0;
        // Set after an array literal that the builder's bracket-quoted reading ends elsewhere than Cosmos DB's ("[[a], [b]]",
        // "[[a]]", "['a]b']"): the builder copies as written from there on, up to the end of the raw expression ("in" index; the
        // end of the text if that cannot be told).
        // WHY up to there: the builder renders what follows the raw expression itself (a structured BETWEEN ? AND ?, IS NULL or
        // LIKE ? in the same junction). Read as copied, its keywords were mapped as the properties named like them
        // (BETWEEN ? c["AND"] ?), a query Cosmos DB rejects, or rejected as unmappable.
        int copiedTailEnd = -1;
        // the current selection of a select list: where it starts in out and in sb
        int itemStart = outStart;
        int itemMappedStart = sb.length();
        boolean itemChanged = false;
        boolean itemAliased = false;
        int i = inStart;
        int j = outStart;

        while (i < inEnd) {
            final char ch = in.charAt(i);

            if (selectList && open.length() == 0 && out.startsWith(aliasStart, j)) {
                final int aliasEnd = sqlQuotedIdentifierEnd(out, j + aliasStart.length() - 1, outEnd);

                if (aliasEnd == outEnd || out.charAt(aliasEnd) == ',' || out.startsWith(" FROM ", aliasEnd)) {
                    // the alias the builder gave the selection that ends here; the as-written text has it only for a selection
                    // whose whitespace the builder normalized
                    sb.append(out, j, aliasEnd);

                    if (i + aliasEnd - j <= inEnd && in.regionMatches(i, out, j, aliasEnd - j)) {
                        i += aliasEnd - j;
                    }

                    j = aliasEnd;
                    itemAliased = true;
                    continue;
                }
            }

            if (ch == '\'' || ch == '"') {
                final int end = cosmosStringEnd(in, i, inEnd);

                if (j + end - i > outEnd || !out.regionMatches(j, in, i, end - i)) {
                    // A quote glued to a name opens no literal of a valid query: it is part of a column name that the column-name
                    // pass writes with the bracket accessor (o'clock for @Column("o'clock"), as in "[o'clock] = tags"). There the
                    // two texts merely cannot be read side by side, and the query is checked as one that cannot be mapped.
                    if (j < outEnd && out.charAt(j) == ch && (i == inStart || !isSqlNameChar(in.charAt(i - 1)))) {
                        // WHY: the two texts agree up to the quote that opens this literal and differ inside it, so the SQL builder
                        // converted text that Cosmos DB reads as a string literal: it reads a '[' that is not glued to a name as a
                        // bracket-quoted identifier up to the next ']', also when that ']' is inside a string literal, and then
                        // takes the quotes after it the other way round (literals as names, names as literals). The query was sent
                        // with the altered literal ('foo bar' as 'FOO bar'), comparing against a value the user never wrote.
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
                if (j >= outEnd || out.charAt(j) != '(') {
                    return -1;
                }

                final boolean raw = asWritten.rawExpressionEnd(i) >= 0 && isCosmosSubQueryText(in, i);

                // (nested deeper than any real query, a sub-query is copied as generated, below, so that the reading stays shallow)
                if (raw && subQueryDepth < MAX_COSMOS_SUB_QUERY_READ_DEPTH) {
                    // WHY read side by side: a sub-query written in a raw expression is converted by the builder like the rest of
                    // the expression, also a clause keyword spelled like a key of the entity's mapping (SELECT value t ->
                    // SELECT c["value"] t), which Cosmos DB runs as a projection with an alias. Copied as generated, that was sent;
                    // read side by side, the keyword gets its spelling back.
                    // (where it ends in the generated text is where the side-by-side reading of the text as written ends: a column
                    // name the builder emitted verbatim can hold a quote, c.o'clock, which a search for the ')' would misread)
                    final int inSubQueryEnd = cosmosSubQueryEnd(in, i, inEnd);
                    final int mark = sb.length();

                    if (in.charAt(inSubQueryEnd - 1) == ')') {
                        sb.append('(');

                        final int outSubQueryLast = appendCosmosNamesMapped(sb, out, j + 1, outEnd, asWritten, i + 1, inSubQueryEnd - 1, i, subQueryDepth + 1,
                                false, targetClass, propColumnInfoMap, namingPolicy);

                        if (outSubQueryLast >= 0 && outSubQueryLast < outEnd && out.charAt(outSubQueryLast) == ')') {
                            sb.append(')');
                            itemChanged |= !sb.substring(mark).equals(out.substring(j, outSubQueryLast + 1));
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

                if (raw) {
                    checkNoCosmosClauseKeywordMappedInSubQuery(in, i, inGroupEnd, targetClass, propColumnInfoMap);
                }

                sb.append(out, j, outGroupEnd);
                i = inGroupEnd;
                j = outGroupEnd;
            } else if (isAsciiNameStart(ch) && (i == inStart || !isCosmosNamePart(in, i - 1) && in.charAt(i - 1) != '.' && in.charAt(i - 1) != '@')) {
                final int wordEnd = sqlNameEnd(in, i, inEnd);
                final String word = in.substring(i, wordEnd);
                final int length = word.length();
                final int next = Math.min(skipCosmosWhitespace(in, wordEnd), inEnd);
                final char nextChar = next < inEnd ? in.charAt(next) : 0;
                final char gluedChar = wordEnd < inEnd ? in.charAt(wordEnd) : 0;
                // as written in both texts: copied by the builder, or converted to the same text
                final boolean same = j + length <= outEnd && out.startsWith(word, j) && (j + length == outEnd || !isSqlNameChar(out.charAt(j + length)));
                final boolean keptByBuilder = nextChar == '(' || gluedChar == '\'' || gluedChar == '"' || gluedChar == '`'
                        || gluedChar == '[' && "ARRAY".equalsIgnoreCase(word);
                // A name before ':' right after '{' or ',' of an object literal is a key (elsewhere ':' is the ternary else-delimiter).
                final boolean objectKey = nextChar == ':' && (next + 1 >= inEnd || in.charAt(next + 1) != ':') && word.indexOf('.') < 0 && open.length() > 0
                        && open.charAt(open.length() - 1) == '{' && isAtCosmosObjectMemberStart(in, i, inStart);
                final boolean gluedToColon = i > inStart && in.charAt(i - 1) == ':' && (i - 1 == inStart || in.charAt(i - 2) != ':');

                if (same) {
                    // inside a sub-query written in a raw expression a name the builder copied stays as written (documented)
                    if (!subQuery && !objectKey && !keptByBuilder && (arrayDepth > 0 || i < copiedTailEnd || gluedToColon)) {
                        final String rendered = mappedCosmosName(word, nextChar, targetClass, propColumnInfoMap, namingPolicy);

                        sb.append(rendered);
                        itemChanged |= !rendered.equals(word);
                    } else {
                        sb.append(word);
                    }

                    j += length;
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
                        // there it renders every name bare. Read only with the alias, such a query never matched, and a name the
                        // builder copied next to one it converted was rejected. Every bare name gets the alias later anyway.
                        rendered = rendered.substring(COSMOS_ALIAS.length() + 1);
                    }

                    if (rendered == null || j + rendered.length() > outEnd || !out.startsWith(rendered, j)) {
                        return -1;
                    }

                    if (subQuery) {
                        // a key of an object literal in a sub-query keeps what the builder made of it (documented); a clause keyword
                        // that the builder mapped as a property named like it is the keyword (see the sub-query branch above)
                        final boolean clauseKeyword = isCosmosSubQueryClauseKeyword(in, i, word, subQueryStart, open.length() == 0)
                                && !rendered.equals(CosmosSqlBuilder.renderedName(null, word, namingPolicy));

                        sb.append(clauseKeyword ? word : rendered);
                        itemChanged |= clauseKeyword;
                    } else if (objectKey) {
                        // WHY: a key is a member name of the object the query compares or returns, not a property reference, so it
                        // is written exactly as the user wrote it under every naming policy, after '{' and after ',' alike.
                        sb.append(word);
                        itemChanged = true;
                    } else {
                        sb.append(rendered);
                    }

                    j += rendered.length();
                }

                i = wordEnd;
            } else if (isAsciiNameStart(ch) && in.charAt(i - 1) == '.'
                    && (j >= outEnd || out.charAt(j) != ch || !sameSqlNameAt(in, i, inEnd, out, j, outEnd))) {
                // A name after a '.' that follows a delimited part or a closing bracket (x ["a"].firstName): where the builder
                // converts it at all, it does so by the naming policy alone.
                final int wordEnd = sqlNameEnd(in, i, inEnd);
                final String rendered = CosmosSqlBuilder.renderedName(null, in.substring(i, wordEnd), namingPolicy);

                if (j + rendered.length() > outEnd || !out.startsWith(rendered, j)) {
                    return -1;
                }

                sb.append(rendered);
                j += rendered.length();
                i = wordEnd;
            } else {
                if (j >= outEnd || out.charAt(j) != ch) {
                    return -1;
                }

                if (ch == '(' || ch == '[' || ch == '{') {
                    open.append(ch);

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
                } else if ((ch == ')' || ch == ']' || ch == '}') && open.length() > 0
                        && open.charAt(open.length() - 1) == (ch == ')' ? '(' : ch == ']' ? '[' : '{')) {
                    open.setLength(open.length() - 1);

                    if (ch == ']') {
                        arrayDepth--;
                    }
                } else if (selectList && ch == ',' && open.length() == 0) {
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
        // named like a keyword (not, in, as) is the keyword itself, so the keyword of "[x IS NOT NULL]" or "[x NOT IN (1, 2)]" was
        // mapped as that property (c.X IS c["NOT"] null). Inside the brackets the keyword was a keyword before names there were
        // mapped, and stays one; the property is still the property where it is written by its own name ([not - 1]). WHY only
        // these keywords: any other word, such as VALUE or ORDER, is a name wherever it can stand in an expression, so a column
        // named so (@Column("VALUE")) is that column inside the brackets as outside them; converted by the naming policy alone it
        // was value under CAMEL_CASE and SNAKE_CASE, a member no document has.
        if (propColumnInfoMap != null && (COSMOS_EXPRESSION_KEYWORDS.contains(word) || "ESCAPE".equals(word) && (nextChar == '\'' || nextChar == '"'))
                && Beans.isBeanClass(targetClass)) {
            final PropInfo propInfo = ParserUtil.getBeanInfo(targetClass).getPropInfo(word);

            if (propInfo == null || !propInfo.name.equals(word)) {
                return CosmosSqlBuilder.renderedName(null, word, namingPolicy);
            }
        }

        return CosmosSqlBuilder.renderedName(propColumnInfoMap, word, namingPolicy);
    }

    /**
     * Whether {@code word}, at {@code index} of {@code in} (the text of a sub-query written in a raw expression, whose {@code (} is
     * at {@code subQueryStart}), is a clause keyword of the sub-query in clause position, where Cosmos DB reads it as that keyword
     * whatever the entity's properties are called: {@code SELECT} right after the sub-query's {@code (}; {@code DISTINCT},
     * {@code TOP} or {@code VALUE} among the keywords that open its projection ({@link #endsWithCosmosSelectClauseStart});
     * {@code BY} after {@code ORDER} or {@code GROUP}; and {@code FROM}, {@code IN}, {@code JOIN}, {@code WHERE}, {@code ORDER},
     * {@code GROUP}, {@code OFFSET}, {@code LIMIT} or {@code AS} at the top level of the sub-query after a complete operand
     * ({@link #followsCompleteCosmosSubQueryOperand}). Anywhere else (an operand, {@code WHERE t = value}) such a word is a name.
     *
     * @param topLevel whether no parenthesis, bracket or brace is open between the sub-query's {@code (} and {@code index}
     */
    private static boolean isCosmosSubQueryClauseKeyword(final String in, final int index, final String word, final int subQueryStart, final boolean topLevel) {
        final String keyword = word.toUpperCase(Locale.ROOT);

        if (!COSMOS_SUB_QUERY_CLAUSE_KEYWORDS.contains(keyword)) {
            return false;
        }

        return switch (keyword) {
            case "SELECT" -> skipCosmosWhitespaceAndComments(in, subQueryStart + 1) == index;
            // WHY not right before the FROM clause: a projection modifier needs a projection after it, so a word spelled so there
            // is the projection itself, a property (SELECT TOP 1 value FROM ..., SELECT DISTINCT value FROM ...); written back as
            // the keyword, the sub-query had no projection, which Cosmos DB rejects. (A FROM followed by another FROM is the
            // projection, a property named from: SELECT VALUE from FROM ... keeps its VALUE.)
            case "DISTINCT", "TOP", "VALUE" -> endsWithCosmosSelectClauseStart(in, index, "VALUE".equals(keyword) ? 1 : "DISTINCT".equals(keyword) ? 2 : 4)
                    && !startsCosmosFromClause(in, index + word.length());
            case "BY" -> {
                int end = index;

                while (end > subQueryStart + 1 && Character.isWhitespace(in.charAt(end - 1))) {
                    end--;
                }

                yield end < index && (endsWithCosmosWord(in, end, "ORDER", subQueryStart) || endsWithCosmosWord(in, end, "GROUP", subQueryStart));
            }
            default -> topLevel && followsCompleteCosmosSubQueryOperand(in, index, subQueryStart);
        };
    }

    /**
     * Whether the parenthesis at {@code parenIndex} of {@code in}, the query as written, which starts with the word {@code SELECT},
     * opens a sub-query rather than an expression on a property named {@code select} ({@code (select ? 1 : 2)}, {@code (select = 1)}):
     * it follows {@code EXISTS}, it has a FROM clause ({@link #hasCosmosSubqueryFromClause}), or its {@code SELECT} is followed by
     * {@code VALUE}, {@code TOP} or {@code DISTINCT}.
     */
    private static boolean isCosmosSubQueryText(final String in, final int parenIndex) {
        // WHY: only such a sub-query gets its clause keywords written back; a property named select at the start of a parenthesis
        // was otherwise taken for the keyword and left unmapped.
        final int selectEnd = skipCosmosWhitespaceAndComments(in, parenIndex + 1) + "SELECT".length();

        if (isCosmosExistsSubquery(in, parenIndex, 0) || hasCosmosSubqueryFromClause(in, selectEnd)) {
            return true;
        }

        final int next = skipCosmosWhitespace(in, selectEnd);

        return next > selectEnd
                && (startsWithCosmosKeyword(in, next, "VALUE") || startsWithCosmosKeyword(in, next, "TOP") || startsWithCosmosKeyword(in, next, "DISTINCT"));
    }

    /**
     * Whether the first word at or after {@code index} of {@code in} (whitespace and comments skipped) is {@code FROM}, in any case,
     * and the word after it is not {@code FROM} again (then the first is a projection, a property named {@code from}).
     */
    private static boolean startsCosmosFromClause(final String in, final int index) {
        final int from = skipCosmosWhitespaceAndComments(in, index);

        return startsWithCosmosKeyword(in, from, "FROM") && !startsWithCosmosKeyword(in, skipCosmosWhitespaceAndComments(in, from + "FROM".length()), "FROM");
    }

    /** Whether {@code text[subQueryStart + 1, end)} ends with {@code word}, in any case, as a whole name (not after a {@code .} or {@code @}). */
    private static boolean endsWithCosmosWord(final String text, final int end, final String word, final int subQueryStart) {
        final int start = end - word.length();

        return start > subQueryStart && text.regionMatches(true, start, word, 0, word.length()) && !isCosmosNamePart(text, start - 1)
                && text.charAt(start - 1) != '.' && text.charAt(start - 1) != '@';
    }

    /**
     * Whether the token before {@code index} of {@code in}, after the {@code (} of the sub-query at {@code subQueryStart}, completes an
     * operand, so that a clause keyword can follow it: a closing parenthesis, bracket, brace or quote, a name, number or path
     * segment that is not a keyword introducing an operand, a positional placeholder, or the {@code *} of {@code SELECT *}; but not
     * the count of {@code TOP n}, which the projection follows.
     */
    private static boolean followsCompleteCosmosSubQueryOperand(final String in, final int index, final int subQueryStart) {
        int previous = index - 1;

        while (previous > subQueryStart && Character.isWhitespace(in.charAt(previous))) {
            previous--;
        }

        if (previous <= subQueryStart) {
            return false;
        }

        final char previousChar = in.charAt(previous);

        if (previousChar == ')' || previousChar == ']' || previousChar == '}' || previousChar == '\'' || previousChar == '"') {
            return true;
        } else if (previousChar == '*') {
            return endsWithCosmosSelectClauseStart(in, previous); // SELECT *, SELECT DISTINCT *, not a product
        } else if (previousChar == '?') {
            return in.charAt(previous - 1) != '?' && !isCosmosTernaryDelimiter(in, previous)
                    && !endsWithCosmosWord(in, skipBackCosmosWhitespace(in, previous, subQueryStart), "TOP", subQueryStart);
        } else if (!isCosmosNamePart(in, previous)) {
            return false;
        }

        int tokenStart = previous;

        while (tokenStart > subQueryStart + 1 && isCosmosNamePart(in, tokenStart - 1)) {
            tokenStart--;
        }

        final char beforeToken = in.charAt(tokenStart - 1);
        final String token = in.substring(tokenStart, previous + 1).toUpperCase(Locale.ROOT);

        if (beforeToken == '.' || beforeToken == '@') {
            return true;
        }

        // WHY: a word spelled like a projection modifier that is itself the projection (SELECT VALUE value FROM ..., SELECT TOP 1
        // value FROM ...; see isCosmosSubQueryClauseKeyword) completes the operand. Taken for the modifier, the FROM after it was
        // read as the projection and, under SCREAMING_SNAKE_CASE with properties value and from, written as the property
        // (SELECT VALUE c["VALUE"] c["FROM"] T IN c.TAGS, a syntax error).
        if (("VALUE".equals(token) || "DISTINCT".equals(token) || "TOP".equals(token))
                && !isCosmosSubQueryClauseKeyword(in, tokenStart, in.substring(tokenStart, previous + 1), subQueryStart, true)) {
            return true;
        }

        // WHY not the count of TOP n: the projection follows it (SELECT TOP 1 in FROM ...), so a word there is an operand, not a
        // clause keyword; written back as one, a property named in was sent bare (SELECT TOP 1 in), a syntax error.
        return !(COSMOS_KEYWORDS_BEFORE_OPERAND.contains(token) || "FROM".equals(token) || "JOIN".equals(token) || "AS".equals(token) || "ORDER".equals(token)
                || "GROUP".equals(token)) && !endsWithCosmosWord(in, skipBackCosmosWhitespace(in, tokenStart, subQueryStart), "TOP", subQueryStart);
    }

    /** The index after the last character before {@code index} of {@code in} that is not whitespace, but not before {@code subQueryStart + 1}. */
    private static int skipBackCosmosWhitespace(final String in, final int index, final int subQueryStart) {
        int end = index;

        while (end > subQueryStart + 1 && Character.isWhitespace(in.charAt(end - 1))) {
            end--;
        }

        return end;
    }

    /**
     * Rejects the query as written ({@code asWritten}), which could not be read side by side with the query the SQL builder generated,
     * if a sub-query written in one of its raw expressions holds a word that is a clause keyword ({@link #COSMOS_SUB_QUERY_CLAUSE_KEYWORDS},
     * in any case) and a key of {@code propColumnInfoMap} as it is spelled: the builder mapped it as a property, and where it stood
     * cannot be told, so the keyword could not be restored.
     *
     * @throws IllegalArgumentException if a sub-query holds such a word
     */
    private static void checkNoCosmosClauseKeywordMappedInSubQuery(final AsWrittenQuery asWritten, final Class<?> targetClass,
            final ImmutableMap<String, ColumnInfo> propColumnInfoMap) throws IllegalArgumentException {
        // WHY: the builder sends a sub-query of a raw expression with such a keyword mapped (SELECT value t -> SELECT c["value"] t),
        // which Cosmos DB runs and answers with objects instead of values. Where the keyword cannot be restored, the query must not
        // be sent silently wrong.
        final String in = asWritten.query();
        final int[] rawRanges = asWritten.rawRanges();

        if (rawRanges == null || propColumnInfoMap == null) {
            return;
        }

        for (int r = 0; r < rawRanges.length; r += 2) {
            final int end = rawRanges[r + 1];

            for (int i = rawRanges[r]; i < end; i++) {
                final char ch = in.charAt(i);

                if ((ch == '\'' || ch == '"') && (i == 0 || !isSqlNameChar(in.charAt(i - 1)))) {
                    // a quote glued to a name opens no literal: it is part of a column name (o'clock), as in appendCosmosNamesMapped
                    i = cosmosStringEnd(in, i, end) - 1;
                } else if (ch == '(' && startsWithCosmosKeyword(in, skipCosmosWhitespaceAndComments(in, i + 1), "SELECT") && isCosmosSubQueryText(in, i)) {
                    final int subQueryEnd = cosmosParenthesisEnd(in, i, end);

                    checkNoCosmosClauseKeywordMappedInSubQuery(in, i, subQueryEnd, targetClass, propColumnInfoMap);
                    i = subQueryEnd - 1;
                }
            }
        }
    }

    /**
     * Rejects the sub-query {@code in[subQueryStart, subQueryEnd)} of a raw expression of the query as written, which could not be
     * read side by side with the text the SQL builder generated for it, if it holds a clause keyword in clause position
     * ({@link #isCosmosSubQueryClauseKeyword}; in a nested sub-query, in that one's clause position) spelled like a key of
     * {@code propColumnInfoMap}: the builder mapped it as a property, and where it stood in the generated text cannot be told, so
     * the keyword could not be restored. The same word as an operand ({@code WHERE t = value}) is the property the builder mapped,
     * and passes.
     *
     * @throws IllegalArgumentException if the sub-query holds such a keyword
     */
    private static void checkNoCosmosClauseKeywordMappedInSubQuery(final String in, final int subQueryStart, final int subQueryEnd, final Class<?> targetClass,
            final ImmutableMap<String, ColumnInfo> propColumnInfoMap) throws IllegalArgumentException {
        if (propColumnInfoMap == null) {
            return;
        }

        // WHY clause position only: any word spelled like a key was rejected, so a sub-query that compares with a property named
        // value (WHERE t = value) or order, which the builder maps right, was refused although it had been sent correctly.
        // The innermost sub-query: where its '(' is, the index after its ')', and the parentheses, brackets and braces open in it;
        // the enclosing ones are saved in "saved" (start, end, depth each), so that nesting needs no recursion.
        int start = subQueryStart;
        int end = subQueryEnd;
        int depth = 0;
        int[] saved = new int[12];
        int savedCount = 0;

        for (int i = subQueryStart + 1; i < subQueryEnd; i++) {
            final char ch = in.charAt(i);

            if (savedCount > 0 && i >= end - 1) {
                // the ')' that closes a nested sub-query
                savedCount -= 3;
                start = saved[savedCount];
                end = saved[savedCount + 1];
                depth = saved[savedCount + 2];
            } else if ((ch == '\'' || ch == '"') && !isSqlNameChar(in.charAt(i - 1))) {
                i = cosmosStringEnd(in, i, subQueryEnd) - 1;
            } else if (ch == '(' && startsWithCosmosKeyword(in, skipCosmosWhitespaceAndComments(in, i + 1), "SELECT") && isCosmosSubQueryText(in, i)) {
                if (savedCount == saved.length) {
                    saved = Arrays.copyOf(saved, saved.length * 2);
                }

                saved[savedCount++] = start;
                saved[savedCount++] = end;
                saved[savedCount++] = depth;
                start = i;
                end = Math.min(cosmosParenthesisEnd(in, i, end), end);
                depth = 0;
            } else if (ch == '(' || ch == '[' || ch == '{') {
                depth++;
            } else if ((ch == ')' || ch == ']' || ch == '}') && depth > 0) {
                depth--;
            } else if (isAsciiNameStart(ch) && !isCosmosNamePart(in, i - 1) && in.charAt(i - 1) != '.' && in.charAt(i - 1) != '@') {
                final int wordEnd = sqlNameEnd(in, i, end);
                final String word = in.substring(i, wordEnd);

                if (COSMOS_SUB_QUERY_CLAUSE_KEYWORDS.contains(word.toUpperCase(Locale.ROOT)) && propColumnInfoMap.containsKey(word)
                        && isCosmosSubQueryClauseKeyword(in, i, word, start, depth == 0)) {
                    throw new IllegalArgumentException("Cannot send the sub-query '" + in.substring(subQueryStart, subQueryEnd) + "' as written: "
                            + targetClass.getSimpleName() + " has a property or column spelled '" + word + "', so the SQL builder maps the keyword '" + word
                            + "' as that property, and the query could not be compared with the query as written to tell where it stands."
                            + " Supply the sub-query through Filters.subQuery(...), whose text the SQL builder sends as written");
                }

                i = wordEnd - 1;
            }
        }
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
        // WHY: the sub-query was copied from the generated text unread, so a literal the builder changed inside it ("EXISTS(SELECT
        // VALUE t FROM t IN c.tags WHERE ['a]b'] = [t] AND t = 'fooBar baz')" sent 'foo_bar baz' under SNAKE_CASE) was sent, while
        // the same change outside a sub-query is rejected.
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
                    if (i > inStart && isSqlNameChar(in.charAt(i - 1))) {
                        return; // a quote glued to a name opens no literal (a column name such as o'clock)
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

                // WHY: the builder writes the column of some properties as a bracket accessor itself (a number-like @Column("2.5"),
                // or a stored name written as @Column("c[\"geo.city\"]")), whose quoted part was then compared with the literal of
                // the query as written: geo["k"] = 'x' was rejected as if "k" had been changed to "geo.city". The accessor is passed
                // as a whole, as the name it renders.
                final String accessor = isAsciiNameStart(ch) && (i == inStart || in.charAt(i - 1) != '@' && in.charAt(i - 1) != '.')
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
     * ({@code c["2.5"]}, a {@code @Column("c[\"geo.city\"]")} name), else {@code null}, also for a word the builder rejects.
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

    /** The rejection of a string literal of a raw expression that the SQL builder changed ({@link #appendCosmosNamesMapped}). */
    private static IllegalArgumentException cosmosLiteralChanged(final String written, final String generated) {
        return new IllegalArgumentException("Cannot send the string literal " + written + ": the SQL builder changed it to " + generated
                + ", because it read the text before it differently from Cosmos DB (it ends an array literal at the first ']', also at one inside a"
                + " string literal). Supply the string values of this expression through value conditions such as Filters.eq, which send them as"
                + " parameters, or keep the array literal in a Filters.expr or selection of its own");
    }

    /**
     * Whether the SQL builder copies more than the array literal opening at {@code openIndex} (a {@code [} that is not glued to a
     * name): its bracket-quoted reading ends elsewhere than the literal does for Cosmos DB, or nowhere.
     */
    private static boolean isCopiedBeyondCosmosArray(final String text, final int openIndex, final int end) {
        final int bracketQuotedEnd = sqlBracketQuotedEnd(text, openIndex, end);

        // WHY nowhere is answered at once: without a closing ']' the builder copies the rest of the expression, and comparing the
        // two ends meant two scans to the end of the text for this '[' and again for every later one ("[ [ [ ..." took time
        // quadratic in the number of brackets). The caller asks once more only after a literal both readings end at the same ']'.
        return bracketQuotedEnd < 0 || bracketQuotedEnd != cosmosArrayEnd(text, openIndex, end);
    }

    /** The number of items of the select list {@code query[start, end)}: one more than its commas outside quotes, parentheses, brackets and braces. */
    private static int countTopLevelSqlItems(final String query, final int start, final int end) {
        int count = 1;
        int depth = 0;

        for (int i = start; i < end; i++) {
            final char ch = query.charAt(i);

            if (ch == '\'' || ch == '"') {
                i = (opensSqlQuotedAlias(query, i) ? sqlQuotedIdentifierEnd(query, i, end) : cosmosStringEnd(query, i, end)) - 1;
            } else if (ch == '(' || ch == '[' || ch == '{') {
                depth++;
            } else if ((ch == ')' || ch == ']' || ch == '}') && depth > 0) {
                depth--;
            } else if (ch == ',' && depth == 0) {
                count++;
            }
        }

        return count;
    }

    /**
     * Gives the selection {@code out[start, end)}, which the SQL builder emitted as selected and without an alias and whose mapped
     * text is {@code sb[mappedStart, ...)}, the alias the builder gives a selection it converts: {@code AS "text as selected"}
     * (stripped, a quote doubled), which keys its member of the VALUE object. A selection that holds an inline alias
     * ({@code [a] AS x}) cannot be a member of that object: it is put back as generated, so that it is rejected as before.
     */
    private static void keySelectionByItsText(final StringBuilder sb, final int mappedStart, final String out, final int start, final int end) {
        if (lastIndexOfTopLevelAs(out, start, end) >= 0) {
            sb.setLength(mappedStart);
            sb.append(out, start, end);
        } else {
            sb.append(" AS \"").append(out.substring(start, end).strip().replace("\"", "\"\"")).append('"');
        }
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
        int depth = 0;

        for (int i = openIndex; i < end; i++) {
            final char ch = text.charAt(i);

            if (ch == '\'' || ch == '"') {
                i = cosmosStringEnd(text, i, end) - 1;
            } else if (i + 1 < end && (ch == '-' && text.charAt(i + 1) == '-' || ch == '/' && text.charAt(i + 1) == '*')) {
                i = cosmosCommentEnd(text, i, end) - 1;
            } else if (ch == '(') {
                depth++;
            } else if (ch == ')' && --depth == 0) {
                return i + 1;
            }
        }

        return end;
    }

    /** The index after the {@code )} that closes the {@code (} at {@code openIndex}, outside string literals, or {@code end}. */
    private static int cosmosParenthesisEnd(final String text, final int openIndex, final int end) {
        int depth = 0;

        for (int i = openIndex; i < end; i++) {
            final char ch = text.charAt(i);

            if (ch == '\'' || ch == '"') {
                i = cosmosStringEnd(text, i, end) - 1;
            } else if (ch == '(') {
                depth++;
            } else if (ch == ')' && --depth == 0) {
                return i + 1;
            }
        }

        return end;
    }

    /**
     * The index of the {@code ]} that closes the array literal opening at {@code openIndex} as Cosmos DB reads it (brackets nest,
     * string literals are skipped), or {@code -1}.
     */
    private static int cosmosArrayEnd(final String text, final int openIndex, final int end) {
        int depth = 0;

        for (int i = openIndex; i < end; i++) {
            final char ch = text.charAt(i);

            if (ch == '\'' || ch == '"') {
                i = cosmosStringEnd(text, i, end) - 1;
            } else if (ch == '[') {
                depth++;
            } else if (ch == ']' && --depth == 0) {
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

    /** Whether the same name, ending at the same kind of character, starts at {@code i} of {@code in} and at {@code j} of {@code out}. */
    private static boolean sameSqlNameAt(final String in, final int i, final int inEnd, final String out, final int j, final int outEnd) {
        final int length = sqlNameEnd(in, i, inEnd) - i;

        return j + length <= outEnd && out.regionMatches(j, in, i, length) && (j + length == outEnd || !isSqlNameChar(out.charAt(j + length)));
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
     * The first character of a name the SQL builder converts: an ASCII letter or an underscore. abacus-query 4.10.1 also converts a
     * word that starts with a non-ASCII letter; such a word is still read here as one the builder copies, which only makes the query
     * be read for copied names as well: every name is mapped either way (pinned by
     * {@code CosmosContainerExecutorFix20261208Test.testNameInSubscriptOfWordTheBuilderCopiesIsMapped}).
     */
    private static boolean isAsciiNameStart(final char ch) {
        return ch == '_' || ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z';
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
     * at any depth the builder expands. Anything else ({@code HomeAddress.city}, a path through an alias, {@code homeAddress .city},
     * {@code homes[0].city}, and a path that ends at a nested bean or collection of beans, {@code homeAddress.country}) is rendered
     * as written under the naming policy, which is the document path, so it is not rejected. A sub-entity property selected by
     * itself is matched like the builder's property lookup, that is also case-insensitively and by alias.</p>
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
        // WHY: before the projection was qualified, the table-named path (address.city) reached Cosmos DB unqualified and was rejected
        // loudly; qualifying it made such a selection silently return nothing. Keep the failure loud, here and with a workaround.
        // A condition on such a path is mapped to the document path instead (CosmosSqlBuilder). The selection stays rejected: the
        // whole property is still expanded by the builder's select list, and a selected path would be keyed by its text
        // ("homeAddress.city"), which no property of the entity reads back.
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

            // A selection that starts with '[' (an array literal) is checked like any other: its names are mapped like any other
            // name (mapCosmosNamesLeftAsWritten), so a path in it is rendered, or has no value, exactly as outside the brackets.
            // WHY ">= 0": a selection that starts with a dot (a number, ".5 + homeAddress.city") skipped both path tests, so it was
            // sent without a value, or rejected with the wording for a condition; findMappedPath reads every dotted name in it.
            if (root == null && cosmosMapping.arrayPathMap() != null && name.indexOf('.') >= 0) {
                // WHY here: without this, the builder's lookup of the selected path would throw the rejection worded for a condition.
                // WHY before the sub-entity test: a path through a collection of beans is also a path the builder maps through a
                // sub-entity's table, so it got the sub-entity message, whose advice (@Column on the collection) makes the builder
                // send the path as written, c.homes.city, the silent no-value projection this check exists to prevent. The same path
                // in another letter case got the array message. Now every spelling gets the one message that is true of it.
                final String arrayPath = findMappedPath(name, cosmosMapping::isArrayPath);

                if (arrayPath != null) {
                    throw CosmosSqlBuilder.arrayPathRejection(targetClass, arrayPath, namingPolicy, selectPropName);
                }
            }

            if (root == null && N.notEmpty(beanInfo.subEntityPropNameList) && name.indexOf('.') >= 0) {
                if (propColumnNames == null) {
                    propColumnNames = QueryUtil.propToColumnNameMap(targetClass, namingPolicy);
                }

                root = findSubEntityPathRoot(name, propColumnNames);
            }

            if (root != null) {
                throw new IllegalArgumentException("Cannot select '" + selectPropName + "': property '" + root + "' of " + targetClass.getSimpleName()
                        + " is a bean-typed (sub-entity) property, which the SQL builder renders through the sub-entity class's table name, so"
                        + " the projection would silently yield no value. "
                        + cosmosSubEntityRemedy(beanInfo.getPropInfo(root), root, "select the path", "c[\"" + root + "\"]"));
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
    private static void checkNoSubEntityCondition(final Class<?> targetClass, final Condition whereClause) throws IllegalArgumentException {
        if (whereClause == null || Map.class.isAssignableFrom(targetClass) || !Beans.isBeanClass(targetClass)) {
            return;
        }

        final BeanInfo beanInfo = ParserUtil.getBeanInfo(targetClass);

        if (N.notEmpty(beanInfo.subEntityPropNameList)) {
            checkNoSubEntityCondition(targetClass, beanInfo, whereClause);
        }
    }

    private static void checkNoSubEntityCondition(final Class<?> targetClass, final BeanInfo beanInfo, final Condition condition)
            throws IllegalArgumentException {
        if (condition instanceof Junction junction) {
            for (final Condition element : junction.conditions()) {
                checkNoSubEntityCondition(targetClass, beanInfo, element);
            }
        } else if (condition instanceof ComposableCell cell) {
            if (!(cell.condition() instanceof SubQuery)) {
                checkNoSubEntityCondition(targetClass, beanInfo, cell.condition());
            }
        } else if (condition instanceof Cell cell) {
            if (!(cell.condition() instanceof SubQuery)) {
                checkNoSubEntityCondition(targetClass, beanInfo, cell.condition());
            }
        } else if (condition instanceof Binary binary) {
            checkNoSubEntityConditionProperty(targetClass, beanInfo, binary.propName());
        } else if (condition instanceof AbstractBetween between) {
            checkNoSubEntityConditionProperty(targetClass, beanInfo, between.propName());
        } else if (condition instanceof AbstractIn in) {
            for (final String propName : in.propNames()) {
                checkNoSubEntityConditionProperty(targetClass, beanInfo, propName);
            }
        } else if (condition instanceof AbstractInSubQuery inSubQuery) {
            for (final String propName : inSubQuery.propNames()) {
                checkNoSubEntityConditionProperty(targetClass, beanInfo, propName);
            }
        }
    }

    private static void checkNoSubEntityConditionProperty(final Class<?> targetClass, final BeanInfo beanInfo, final String propName)
            throws IllegalArgumentException {
        final PropInfo propInfo = N.isEmpty(propName) ? null : beanInfo.getPropInfo(propName);

        if (propInfo != null && propInfo.isSubEntity) {
            throw new IllegalArgumentException("Cannot use '" + propName + "' in a condition: property '" + propInfo.name + "' of "
                    + targetClass.getSimpleName() + " is a bean-typed (sub-entity) property, which the SQL builder expands into the sub-entity"
                    + " class's column list, a condition Cosmos DB rejects. "
                    + cosmosSubEntityRemedy(propInfo, propInfo.name, "write the condition", "Filters.expr(\"IS_NULL(c[\\\"" + propInfo.name + "\\\"])\")"));
        }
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
     * Returns the root property of the first unquoted dotted name in {@code text} that the SQL builder maps through a sub-entity
     * table, that is a key of {@code propColumnNames} holding a {@code .} (only sub-entity column paths do; a property name never
     * does), or {@code null}. Like the builder, a name after {@code .} or {@code @} or followed by {@code (} is not mapped, and a
     * leading item alias ({@code c.homeAddress.city}) is dropped.
     */
    private static String findSubEntityPathRoot(final String text, final Map<String, String> propColumnNames) {
        final String path = findMappedPath(text, propColumnNames::containsKey);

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
     * ({@code c.first-name}). Qualified as a property path it was arithmetic ({@code c.first-c.name}) or a syntax error
     * ({@code c.a c.b}), and a quote in it ({@code o'clock}, {@code @Table("o'neil")}) opened a string literal that swallowed the rest
     * of the query, so parameters were miscounted. Only text outside string literals is rewritten, and only a whole name: not one
     * directly after {@code .}, {@code @} or a name character, or directly followed by {@code .} or a name character, which is part of
     * a longer path or name. A raw expression that spells such a column name ({@code Filters.expr("first-name = 'x'")}) is read as
     * that column too, as the SQL builder reads it. A column name that is a number the SQL builder writes after the alias
     * ({@code 2023}, {@code -1}; see {@link #isAliasQualifiedCosmosNumber}) is rewritten only there ({@code c.2023}): a bare occurrence
     * ({@code year = 2023}) is the number. Any other numeric name ({@code 1.5}), which the builder would write bare, is not rewritten
     * here at all: {@link CosmosSqlBuilder} maps its property to the bracket accessor, so the number in the generated text is always
     * one the user wrote. The column names rewritten are those of {@link #nonPathCosmosColumnNames}.</p>
     *
     * <p>The same pass removes the comments of the query, which only raw sub-query text can still hold (the SQL builder removes them
     * from {@code Filters.expr} text and rejects them in selections): outside string literals and the SQL builder's quoted aliases,
     * and outside a column name or FROM source the builder emitted verbatim ({@code c.a--b} for {@code @Column("a--b")}), each
     * {@code --} comment up to (not including) the next line feed or carriage return or the end of the text, and each
     * {@code /* *}{@code /} comment (not nested) up to and including the next <code>*&#47;</code> or the end of the text, as
     * abacus-query's ParsedSql reads them, is replaced with one space. WHY: each later rewrite (placeholders, ternaries, IS tests, the
     * IS-test guard, reserved names, qualification, projection) read a comment as query text, and they disagreed: a {@code ?} in a
     * comment was counted as a placeholder, a quote in one ({@code -- don't}) opened a string literal that hid the rest of the query
     * from the IS NULL and reserved-name rewrites, and an IS NULL in one wrapped part of the comment. Without comments every rewrite
     * reads the same text.</p>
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

                // A number the builder would write bare (1.5) is never in the generated text: CosmosSqlBuilder maps its property to
                // the bracket accessor itself, so that the same text written by the user stays the number.
                if (columnName != null && !isCosmosPathExpression(columnName) && !CosmosSqlBuilder.isBareWrittenCosmosNumber(columnName)) {
                    // WHY: kept even when its first segment is a property (x-1 next to x): the builder renders eq("y", v) and a
                    // selection of y as c.x-1, so leaving such a column out turned them into arithmetic on x. The unspaced raw text
                    // "x-1" is read as the column as a consequence (documented; arithmetic is spelled "x - 1").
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
        char quote = 0;
        boolean sqlIdentifier = false;

        for (int i = 0; i < len; i++) {
            final char ch = query.charAt(i);

            if (quote != 0) {
                sb.append(ch);

                if (ch == '\\' && !sqlIdentifier && i + 1 < len) {
                    sb.append(query.charAt(++i));
                } else if (ch == quote && i + 1 < len && query.charAt(i + 1) == quote) {
                    sb.append(query.charAt(++i));
                } else if (ch == quote) {
                    quote = 0;
                }

                continue;
            }

            if (!fromSeen && depth == 0 && fromClause != null && query.startsWith(fromClause, i)
                    && (i + fromClause.length() == len || query.charAt(i + fromClause.length()) == ' ')) {
                // The generated FROM source: kept as written, or dropped when a quote in it would open a string literal (Cosmos DB
                // resolves any FROM source to the queried container, so FROM c is the same query).
                sb.append(dropFromSource ? " FROM " + COSMOS_ALIAS : fromClause);
                i += fromClause.length() - 1;
                fromSeen = true;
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
                        // WHY: with @Column("2023") a bare number in raw text ("year = 2023", "year + 2023", sub-query text) became the
                        // field c["2023"], silently comparing against another field. The SQL builder writes such a name after the alias
                        // (c.2023) for the property, so a bare occurrence is the number it spells. A numeric name it would write bare
                        // (1.5) is not among columnNames: CosmosSqlBuilder renders its property as c["1.5"] itself.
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
                int end;

                if (ch == '-') {
                    end = i + 2;

                    while (end < len && query.charAt(end) != '\n' && query.charAt(end) != '\r') {
                        end++;
                    }
                } else {
                    final int close = query.indexOf("*/", i + 2);
                    end = close < 0 ? len : close + 2;
                }

                sb.append(' ');
                i = end - 1;
                continue;
            }

            if (ch == '\'' || ch == '"') {
                quote = ch;
                // WHY: in the builder's alias (AS "CONCAT(name,""\"""")") a backslash is no escape; read as one, it skipped the
                // closing quote, so the rest of the query was taken for string content and left unrewritten.
                sqlIdentifier = opensSqlQuotedAlias(query, i);
            } else if (ch == '(' || ch == '[' || ch == '{') {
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
        final int len = name.length();
        int i = len > 0 && (name.charAt(0) == '-' || name.charAt(0) == '+') ? 1 : 0;
        int digits = 0;

        while (i < len && name.charAt(i) >= '0' && name.charAt(i) <= '9') {
            i++;
            digits++;
        }

        if (i < len && name.charAt(i) == '.') {
            i++;

            while (i < len && name.charAt(i) >= '0' && name.charAt(i) <= '9') {
                i++;
                digits++;
            }
        }

        if (digits == 0) {
            return false;
        }

        if (i < len && (name.charAt(i) == 'e' || name.charAt(i) == 'E')) {
            i++;

            if (i < len && (name.charAt(i) == '-' || name.charAt(i) == '+')) {
                i++;
            }

            final int exponentStart = i;

            while (i < len && name.charAt(i) >= '0' && name.charAt(i) <= '9') {
                i++;
            }

            if (i == exponentStart) {
                return false;
            }
        }

        return i == len;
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
                char quote = 0;
                int j = i + 1;

                for (; j < len; j++) {
                    final char c = name.charAt(j);

                    if (quote != 0) {
                        if (c == '\\') {
                            j++;
                        } else if (c == quote) {
                            quote = 0;
                        }
                    } else if (c == '\'' || c == '"') {
                        quote = c;
                    } else if (c == ']') {
                        break;
                    } else if (c == '[') {
                        return false;
                    }
                }

                if (j >= len || j == i + 1) {
                    return false;
                }

                i = j + 1;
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
     * {@code Filters.is(x, Filters.expr("UNKNOWN"))}). Cosmos DB has no such test: qualified like a property, the keyword became
     * {@code c.score IS c.NAN}, which Cosmos DB rejects as a syntax error only once the query is sent.
     *
     * @throws IllegalArgumentException if {@code query} holds such a test
     */
    private static void checkNoUnsupportedIsTest(final String query) throws IllegalArgumentException {
        // "IS", not "IS ": any whitespace can follow it ("x IS\tNAN"), which the scan below accepts
        if (Strings.indexOfIgnoreCase(query, "IS") < 0) {
            return;
        }

        final int len = query.length();
        char quote = 0;
        boolean sqlIdentifier = false;

        for (int i = 0; i < len; i++) {
            final char ch = query.charAt(i);

            if (quote != 0) {
                if (ch == '\\' && !sqlIdentifier && i + 1 < len) {
                    i++;
                } else if (ch == quote && i + 1 < len && query.charAt(i + 1) == quote) {
                    i++;
                } else if (ch == quote) {
                    quote = 0;
                }
            } else if (ch == '\'' || ch == '"') {
                quote = ch;
                // the builder's quoted alias is a SQL identifier: '\' is no escape there (see opensSqlQuotedAlias)
                sqlIdentifier = opensSqlQuotedAlias(query, i);
            } else if ((ch == 'I' || ch == 'i') && startsWithCosmosKeyword(query, i, "IS")
                    && (i == 0 || !isCosmosNamePart(query, i - 1) && query.charAt(i - 1) != '.' && query.charAt(i - 1) != '@')) {
                int next = skipCosmosWhitespace(query, i + "IS".length());

                if (startsWithCosmosKeyword(query, next, "NOT")) {
                    next = skipCosmosWhitespace(query, next + "NOT".length());
                }

                for (final String test : new String[] { "NAN", "INFINITE", "UNKNOWN" }) {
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

    private static int skipCosmosWhitespace(final String text, final int start) {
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
        // literal: "[EXISTS(/* c */ SELECT VALUE 1 FROM t IN c.tags)]"), so a sub-query whose SELECT follows a comment was not
        // taken for one, and its keywords were mapped as columns named like them (c["SELECT"] c["VALUE"]).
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
     * whole in one pair of parentheses and starting with {@code SELECT} ({@code @Table("(SELECT VALUE ...)")}), is kept as written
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

        // WHY: a @Table name holding whitespace was kept as written ("FROM sales orders c"), which Cosmos DB rejects as a syntax
        // error. Every source but a plain identifier that is not a reserved word, or a parenthesized subquery source, is dropped. A
        // subquery's FROM inside a selected expression is never taken for it (top-level search above).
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
        char quote = 0;

        for (int i = 0; i < len; i++) {
            final char ch = query.charAt(i);

            if (quote != 0) {
                if (ch == '\\' && i + 1 < len) {
                    i++;
                } else if (ch == quote && i + 1 < len && query.charAt(i + 1) == quote) {
                    i++;
                } else if (ch == quote) {
                    quote = 0;
                }
            } else if (ch == '\'' || ch == '"') {
                quote = ch;
            } else if (ch == '.' && i > 0 && i + 1 < len) {
                int targetEnd = i - 1;

                while (targetEnd >= 0 && Character.isWhitespace(query.charAt(targetEnd))) {
                    targetEnd--;
                }

                int nameStart = i + 1;

                while (nameStart < len && Character.isWhitespace(query.charAt(nameStart))) {
                    nameStart++;
                }

                if (targetEnd >= 0 && nameStart < len && isCosmosMemberAccessTarget(query, targetEnd, targetEnd < i - 1 || nameStart > i + 1)
                        && isCosmosNameStart(query, nameStart)) {
                    // A leading '$' ($type) is included: the grammar has no '$' token at all, so only c["$type"] can reach such a name.
                    int nameEnd = nameStart;

                    while (++nameEnd < len && isCosmosNamePart(query, nameEnd)) {
                        // scan the complete property name
                    }

                    final String name = query.substring(nameStart, nameEnd);
                    int next = nameEnd;

                    while (next < len && Character.isWhitespace(query.charAt(next))) {
                        next++;
                    }

                    if ((isCosmosReservedWord(name) || !isPlainCosmosIdentifier(name)) && (next >= len || query.charAt(next) != '(')) {
                        if (sb == null) {
                            sb = new StringBuilder(len + 16);
                        }

                        sb.append(query, lastCopied, targetEnd + 1).append("[\"").append(name).append("\"]");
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

        if (previousChar == ']' || previousChar == ')') {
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

        if (tokenStart > 0 && text.charAt(tokenStart - 1) == '.') {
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
     * (A source holding a quote never gets here: {@link #toCosmosColumnNames} already replaced it.)
     */
    private static boolean isParenthesizedCosmosSource(final String source) {
        final int len = source.length();

        if (len < 2 || source.charAt(0) != '(' || source.charAt(len - 1) != ')'
                || !startsWithCosmosKeyword(source, skipCosmosWhitespace(source, 1), "SELECT")) {
            return false;
        }

        int depth = 0;
        char quote = 0;

        for (int i = 0; i < len; i++) {
            final char ch = source.charAt(i);

            // (a parenthesis inside a string literal, WHERE t.kind = ')', is none: it ended the source there, which was dropped)
            if (quote != 0) {
                if (ch == '\\' && i + 1 < len) {
                    i++;
                } else if (ch == quote) {
                    quote = 0;
                }
            } else if (ch == '\'' || ch == '"') {
                quote = ch;
            } else if (ch == '(') {
                depth++;
            } else if (ch == ')' && --depth == 0 && i < len - 1) {
                return false;
            }
        }

        return depth == 0 && quote == 0;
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
     * the {@code char} overload is false for every surrogate, which split such a name ({@code a𠀀b = ?} became {@code c.a𠀀c.b = @p0}).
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
        final String cosmosQuery;

        // "IS" rather than " IS ": an IS test can be glued to the operand before it ("(x)IS NULL") and be followed by any whitespace
        // ("IS\tNULL"); see cosmosIsTestEnd
        if (Strings.indexOfIgnoreCase(query, "IS") < 0) {
            cosmosQuery = query;
        } else {
            final StringBuilder sb = new StringBuilder(query.length() + 16);
            final int len = query.length();
            char quote = 0;
            int testEnd;

            for (int i = 0; i < len; i++) {
                final char ch = query.charAt(i);

                if (quote != 0) {
                    sb.append(ch);

                    if (ch == '\\' && i + 1 < len) {
                        sb.append(query.charAt(++i));
                    } else if (ch == quote && i + 1 < len && query.charAt(i + 1) == quote) {
                        sb.append(query.charAt(++i));
                    } else if (ch == quote) {
                        quote = 0;
                    }
                } else if (ch == '\'' || ch == '"') {
                    quote = ch;
                    sb.append(ch);
                } else if ((testEnd = cosmosIsTestEnd(query, i, "IS NOT NULL")) > 0) {
                    final int expressionStart = findCosmosPropertyStart(sb);

                    if (expressionStart < sb.length()) {
                        final String expression = sb.substring(expressionStart);
                        truncateBeforeCosmosFunctionCall(sb, expressionStart);
                        sb.append("NOT IS_NULL(").append(expression).append(')');
                        i = testEnd - 1;
                    } else {
                        sb.append(ch);
                    }
                } else if ((testEnd = cosmosIsTestEnd(query, i, "IS NULL")) > 0) {
                    final int expressionStart = findCosmosPropertyStart(sb);

                    if (expressionStart < sb.length()) {
                        final String expression = sb.substring(expressionStart);
                        truncateBeforeCosmosFunctionCall(sb, expressionStart);
                        sb.append("IS_NULL(").append(expression).append(')');
                        i = testEnd - 1;
                    } else {
                        sb.append(ch);
                    }
                } else if ((testEnd = cosmosIsTestEnd(query, i, "IS NOT TRUE")) > 0) {
                    // Boolean IS/IS NOT conditions are rendered with inline SQL truth-value keywords
                    // (x IS TRUE), which Cosmos DB does not support; rewrite them to comparisons.
                    appendCosmosIsComparison(sb, " != true");
                    i = testEnd - 1;
                } else if ((testEnd = cosmosIsTestEnd(query, i, "IS NOT FALSE")) > 0) {
                    appendCosmosIsComparison(sb, " != false");
                    i = testEnd - 1;
                } else if ((testEnd = cosmosIsTestEnd(query, i, "IS TRUE")) > 0) {
                    appendCosmosIsComparison(sb, " = true");
                    i = testEnd - 1;
                } else if ((testEnd = cosmosIsTestEnd(query, i, "IS FALSE")) > 0) {
                    appendCosmosIsComparison(sb, " = false");
                    i = testEnd - 1;
                } else if ((testEnd = cosmosIsTestEnd(query, i, "IS NOT ?")) > 0
                        // WHY: "x IS ?" / "x IS NOT ?" (a bound IS test, as earlier abacus-query versions rendered Filters.is /
                        // isNot with a Boolean, or as a raw expression or subquery text spells it) has no Cosmos DB form, so it becomes
                        // an equality test. A "??" after IS is the coalesce operator, not that placeholder, and is left as written
                        // ("x IS ?? y" must not become "x = ?? y").
                        && (testEnd >= len || query.charAt(testEnd) != '?')) {
                    appendCosmosIsComparison(sb, " != ?");
                    i = testEnd - 1;
                } else if ((testEnd = cosmosIsTestEnd(query, i, "IS ?")) > 0 && (testEnd >= len || query.charAt(testEnd) != '?')) {
                    appendCosmosIsComparison(sb, " = ?");
                    i = testEnd - 1;
                } else {
                    sb.append(ch);
                }
            }

            cosmosQuery = sb.toString();
        }

        // abacus-query qualifies identifiers inside raw expressions, including an alias after AS. An alias is a
        // name, not a property path: "AS id" must not become "AS c.id", which Cosmos DB rejects as a syntax error.
        final String normalizedQuery = removeQualifiedAliases(cosmosQuery);
        return normalizedQuery.equals(query) ? qualifiedSp : new SP(normalizedQuery, qualifiedSp.parameters());
    }

    /**
     * The end of the IS test {@code test} ({@code "IS NULL"}, {@code "IS NOT ?"}, ...; its words matched in any case and separated by
     * any run of whitespace) at {@code index} of {@code query}, or {@code -1} if there is none: after a run of whitespace that starts at
     * {@code index} ({@code x IS NULL}, {@code x\tIS\nNULL}), or starting at {@code index} when glued to the character before it,
     * which is neither whitespace nor a name character, {@code .} or {@code @} ({@code (x)IS NULL}, {@code LOWER(x)IS TRUE}): the
     * same IS tests {@link #checkNoUnsupportedIsTest} recognizes. Each keyword must not be directly followed by a name character.
     */
    private static int cosmosIsTestEnd(final String query, final int index, final String test) {
        final int len = query.length();
        int pos;

        if (Character.isWhitespace(query.charAt(index))) {
            // WHY: only a single space was accepted, so "t.h\tIS NULL", "IS\tNULL", "IS  NULL" and "IS NOT\nNULL" (raw sub-query text)
            // reached Cosmos DB unconverted, although the IS-test guard read them as IS tests.
            pos = skipCosmosWhitespace(query, index);
        } else if (index > 0 && !Character.isWhitespace(query.charAt(index - 1)) && !isCosmosNamePart(query, index - 1) && query.charAt(index - 1) != '.'
                && query.charAt(index - 1) != '@') {
            // WHY: only the spaced form was rewritten, so "(x)IS NULL" and "LOWER(x)IS NULL" reached Cosmos DB, which has no IS NULL
            // and rejects the query, although the IS-test guard already read the glued form as an IS test.
            pos = index;
        } else {
            return -1;
        }

        int wordStart = 0;

        while (true) {
            final int wordEnd = test.indexOf(' ', wordStart);
            final String word = wordEnd < 0 ? test.substring(wordStart) : test.substring(wordStart, wordEnd);

            if (!query.regionMatches(true, pos, word, 0, word.length())) {
                return -1;
            }

            pos += word.length();

            if (!"?".equals(word) && pos < len && isCosmosNamePart(query, pos)) {
                return -1;
            }

            if (wordEnd < 0) {
                return pos;
            }

            final int next = skipCosmosWhitespace(query, pos);

            if (next == pos) {
                return -1;
            }

            pos = next;
            wordStart = wordEnd + 1;
        }
    }

    /**
     * Cuts {@code sb} back to the start of an IS NULL operand. An operand glued to a keyword ({@code NOT(x) IS NULL}) gets a separating
     * space, so the function call does not fuse with the keyword ({@code NOTIS_NULL(...)}).
     */
    private static void truncateBeforeCosmosFunctionCall(final StringBuilder sb, final int expressionStart) {
        sb.setLength(expressionStart);

        if (expressionStart > 0 && isCosmosNamePart(sb, expressionStart - 1)) {
            sb.append(' ');
        }
    }

    /**
     * Appends {@code comparison} ({@code " = true"}, {@code " != ?"}, ...), the Cosmos DB form of an {@code IS [NOT] TRUE},
     * {@code IS [NOT] FALSE} or {@code IS [NOT] ?} test, to the operand that ends {@code sb} ({@link #findCosmosPropertyStart}), in
     * parentheses if a unary {@code NOT} directly precedes that operand: {@code NOT x IS TRUE} becomes {@code NOT (c.x = true)}.
     */
    private static void appendCosmosIsComparison(final StringBuilder sb, final String comparison) {
        // WHY: SQL reads NOT x IS TRUE as NOT (x IS TRUE), but Cosmos DB binds a unary NOT tighter than a comparison, so the rewritten
        // NOT c.x = true was (NOT c.x) = true, which silently dropped the items whose x is null, missing or not a Boolean. Only after
        // a unary NOT: elsewhere the comparison binds as it always did (a = b IS TRUE stays a = b = true, that is (a = b) = true).
        final int operandStart = findCosmosPropertyStart(sb);
        int keywordEnd = operandStart;

        while (keywordEnd > 0 && Character.isWhitespace(sb.charAt(keywordEnd - 1))) {
            keywordEnd--;
        }

        final int notStart = keywordEnd - "NOT".length();

        if (operandStart < sb.length() && notStart >= 0 && endsWith(sb, keywordEnd, "NOT")
                && (notStart == 0 || !isCosmosNamePart(sb, notStart - 1) && sb.charAt(notStart - 1) != '.' && sb.charAt(notStart - 1) != '@')) {
            sb.insert(operandStart, '(').append(comparison).append(')');
        } else {
            sb.append(comparison);
        }
    }

    private static String removeQualifiedAliases(final String query) {
        final String tableAliasPrefix = COSMOS_ALIAS + ".";
        final int len = query.length();
        StringBuilder sb = null;
        int lastCopied = 0;
        char quote = 0;

        for (int i = 0; i < len; i++) {
            final char ch = query.charAt(i);

            if (quote != 0) {
                if (ch == '\\' && i + 1 < len) {
                    i++;
                } else if (ch == quote && i + 1 < len && query.charAt(i + 1) == quote) {
                    i++;
                } else if (ch == quote) {
                    quote = 0;
                }
            } else if (ch == '\'' || ch == '"') {
                quote = ch;
            } else if ((ch == 'A' || ch == 'a') && i + 1 < len && (query.charAt(i + 1) == 'S' || query.charAt(i + 1) == 's')
                    && (i == 0 || (!isCosmosNamePart(query, i - 1) && query.charAt(i - 1) != '.')) && i + 2 < len
                    && Character.isWhitespace(query.charAt(i + 2))) {
                int aliasStart = i + 2;

                while (aliasStart < len && Character.isWhitespace(query.charAt(aliasStart))) {
                    aliasStart++;
                }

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
        char quote = 0;
        int subqueryParenthesisDepth = 0;

        for (int i = conditionStart; i < len; i++) {
            final char ch = query.charAt(i);

            if (quote != 0) {
                sb.append(ch);

                if (ch == '\\' && i + 1 < len) {
                    sb.append(query.charAt(++i));
                } else if (ch == quote && i + 1 < len && query.charAt(i + 1) == quote) {
                    sb.append(query.charAt(++i));
                } else if (ch == quote) {
                    quote = 0;
                }
            } else if (ch == '\'' || ch == '"') {
                quote = ch;
                sb.append(ch);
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

                while (++i < len && isCosmosNamePart(query, i)) {
                    // scan the complete identifier
                }

                final String identifier = query.substring(identifierStart, i);
                int previous = identifierStart - 1;
                int next = i;

                while (previous >= conditionStart && Character.isWhitespace(query.charAt(previous))) {
                    previous--;
                }

                while (next < len && Character.isWhitespace(query.charAt(next))) {
                    next++;
                }

                final char previousChar = previous < conditionStart ? 0 : query.charAt(previous);
                final char nextChar = next >= len ? 0 : query.charAt(next);

                if (previousChar == '.' && previous < identifierStart - 1 && COSMOS_ALIAS.equals(identifier) && i + 1 < len && query.charAt(i) == '.'
                        && isCosmosNameStart(query, i + 1) && isSpacedCosmosMemberAccess(query, previous, conditionStart)) {
                    // WHY: the SQL builder qualifies a property name after a spaced '.' as it would anywhere ("meta . firstName" ->
                    // "meta . c.firstName", "c. value" -> "c. c.value"), turning a member access into the path meta.c.firstName. A name
                    // after a member-access '.' is a member name, so the alias is dropped and the name is kept as the member.
                    // i is at the '.' after "c": the loop's increment skips it, and the member name after it is then read as following a
                    // '.', so it stays unqualified (and a reserved one is bracketed by escapeCosmosReservedPropertyNames)
                    continue;
                }

                if (COSMOS_ALIAS.equals(identifier) && (previousChar == '{' || previousChar == ',') && i + 1 < len && query.charAt(i) == '.'
                        && isCosmosNameStart(query, i + 1)) {
                    final int keyEnd = skipCosmosName(query, i + 1);
                    int afterKey = keyEnd;

                    while (afterKey < len && Character.isWhitespace(query.charAt(afterKey))) {
                        afterKey++;
                    }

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

                final boolean alreadyQualified = previousChar == '.' || previousChar == '@' || previousChar == '$';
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
                        && !isCosmosKeywordPropertyReference(query, normalizedIdentifier, literalSpelling, previous, next, conditionStart) || escapeKeyword;
                // SCREAMING_SNAKE_CASE upper-cases every identifier of a raw expression, including the item alias of Cosmos DB's
                // bracket property accessor (c['first name'] -> C['first name']). Cosmos identifiers are case-sensitive, so the alias
                // is restored instead of being qualified as a property path (c.C['first name'] silently matches nothing). Inside a
                // subquery, C may be a local alias and is left alone. The same applies to the alias before a spaced member-access '.'
                // ("c. value" -> "C. c.VALUE"), where the builder neither keeps nor maps it: restored, the member name after it is kept
                // by the spaced-dot rule above (c["VALUE"]).
                final boolean spacedDotAfter = nextChar == '.' && (next > i || next + 1 < len && Character.isWhitespace(query.charAt(next + 1)));
                final boolean upperCasedAliasAccessor = namingPolicy == NamingPolicy.SCREAMING_SNAKE_CASE && subqueryParenthesisDepth == 0
                        && (nextChar == '[' || spacedDotAfter) && COSMOS_ALIAS.equalsIgnoreCase(identifier) && !COSMOS_ALIAS.equals(identifier);
                final boolean keywordOrAlias = COSMOS_ALIAS.equals(identifier) && (nextChar == '.' || nextChar == '[') || upperCasedAliasAccessor
                        || keywordToken;
                final boolean attachedToPreviousIdentifier = identifierStart > conditionStart && isCosmosNamePart(query, identifierStart - 1);
                final boolean standalone = !alreadyQualified && !functionOrObjectKey && !attachedToPreviousIdentifier;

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

                if (standalone && !keywordOrAlias && subqueryParenthesisDepth == 0) {
                    sb.append(COSMOS_ALIAS).append('.').append(identifier);
                } else if (standalone && upperCasedAliasAccessor) {
                    sb.append(COSMOS_ALIAS);
                } else if (standalone && escapeKeyword) {
                    // ESCAPE glued to its literal can bypass the builder's naming-policy normalization.
                    sb.append(namingPolicy == NamingPolicy.SCREAMING_SNAKE_CASE ? "ESCAPE" : "escape");
                } else if (standalone && keywordToken && isCosmosLiteralKeyword(normalizedIdentifier)) {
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

    /** Whether the {@code .} at {@code dotIndex} is a member access: it follows (possibly after whitespace) a name, {@code ]} or {@code )}. */
    private static boolean isSpacedCosmosMemberAccess(final String query, final int dotIndex, final int conditionStart) {
        int targetEnd = dotIndex - 1;

        while (targetEnd >= conditionStart && Character.isWhitespace(query.charAt(targetEnd))) {
            targetEnd--;
        }

        return targetEnd >= conditionStart && isCosmosMemberAccessTarget(query, targetEnd, true);
    }

    private static boolean isCosmosExistsSubquery(final String query, final int openingParenthesis, final int conditionStart) {
        int keywordEnd = openingParenthesis;

        while (keywordEnd > conditionStart && Character.isWhitespace(query.charAt(keywordEnd - 1))) {
            keywordEnd--;
        }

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
        int projectionStart = selectEnd;
        while (projectionStart < query.length() && Character.isWhitespace(query.charAt(projectionStart))) {
            projectionStart++;
        }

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
        int i = projectionStart + 1;
        while (i < query.length() && Character.isWhitespace(query.charAt(i))) {
            i++;
        }

        return i < query.length() && query.charAt(i) == ']';
    }

    private static boolean hasCosmosArrayProjection(final String query, final int projectionStart) {
        int bracketDepth = 0;
        char quote = 0;

        for (int i = projectionStart; i < query.length(); i++) {
            final char ch = query.charAt(i);

            if (quote != 0) {
                if (ch == '\\' && i + 1 < query.length()) {
                    i++;
                } else if (ch == quote && i + 1 < query.length() && query.charAt(i + 1) == quote) {
                    i++;
                } else if (ch == quote) {
                    quote = 0;
                }
            } else if (ch == '\'' || ch == '"') {
                quote = ch;
            } else if (ch == '[') {
                bracketDepth++;
            } else if (ch == ']' && --bracketDepth == 0) {
                return isCosmosFromLessProjectionEnd(query, i + 1);
            }
        }

        return false;
    }

    private static boolean hasCosmosUnaryNumericProjection(final String query, final int projectionStart) {
        int i = projectionStart + 1;
        if (i >= query.length() || Character.isWhitespace(query.charAt(i))) {
            return false;
        }

        int digitCount = 0;
        while (i < query.length() && Character.isDigit(query.charAt(i))) {
            i++;
            digitCount++;
        }

        if (i < query.length() && query.charAt(i) == '.') {
            i++;
            while (i < query.length() && Character.isDigit(query.charAt(i))) {
                i++;
                digitCount++;
            }
        }

        if (digitCount == 0) {
            return false;
        }

        if (i < query.length() && (query.charAt(i) == 'e' || query.charAt(i) == 'E')) {
            i++;
            if (i < query.length() && (query.charAt(i) == '-' || query.charAt(i) == '+')) {
                i++;
            }

            final int exponentStart = i;
            while (i < query.length() && Character.isDigit(query.charAt(i))) {
                i++;
            }

            if (i == exponentStart) {
                return false;
            }
        }

        return isCosmosFromLessProjectionEnd(query, i);
    }

    private static boolean isCosmosFromLessProjectionEnd(final String query, final int projectionEnd) {
        int i = projectionEnd;
        while (i < query.length() && Character.isWhitespace(query.charAt(i))) {
            i++;
        }

        if (i < query.length() && query.charAt(i) == ')') {
            return true;
        } else if (i == projectionEnd || i >= query.length()) {
            return false;
        }

        if (i + "WHERE".length() < query.length() && query.regionMatches(true, i, "WHERE", 0, "WHERE".length())
                && Character.isWhitespace(query.charAt(i + "WHERE".length()))) {
            return true;
        } else if (i + "AS".length() >= query.length() || !query.regionMatches(true, i, "AS", 0, "AS".length())
                || !Character.isWhitespace(query.charAt(i + "AS".length()))) {
            return false;
        }

        i += "AS".length();
        while (i < query.length() && Character.isWhitespace(query.charAt(i))) {
            i++;
        }

        if (i >= query.length() || !isCosmosNameStart(query, i)) {
            return false;
        }

        while (++i < query.length() && isCosmosNamePart(query, i)) {
            // scan the alias
        }

        while (i < query.length() && Character.isWhitespace(query.charAt(i))) {
            i++;
        }

        return i < query.length() && (query.charAt(i) == ')' || i + "WHERE".length() < query.length()
                && query.regionMatches(true, i, "WHERE", 0, "WHERE".length()) && Character.isWhitespace(query.charAt(i + "WHERE".length())));
    }

    private static boolean hasCosmosSubqueryFromClause(final String query, final int selectEnd) {
        int parenthesisDepth = 0;
        char quote = 0;

        for (int i = selectEnd; i < query.length(); i++) {
            final char ch = query.charAt(i);

            if (quote != 0) {
                if (ch == '\\' && i + 1 < query.length()) {
                    i++;
                } else if (ch == quote && i + 1 < query.length() && query.charAt(i + 1) == quote) {
                    i++;
                } else if (ch == quote) {
                    quote = 0;
                }
            } else if (ch == '\'' || ch == '"') {
                quote = ch;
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
                    int sourceStart = fromEnd;
                    while (sourceStart < query.length() && Character.isWhitespace(query.charAt(sourceStart))) {
                        sourceStart++;
                    }

                    if (sourceStart >= query.length()) {
                        return false;
                    }

                    // Without an input source, FROM is a property in expressions such as (select * from + 1), not a clause.
                    final char firstSourceChar = query.charAt(sourceStart);
                    if (isCosmosNameStart(query, sourceStart)) {
                        int sourceEnd = sourceStart + 1;
                        while (sourceEnd < query.length() && isCosmosNamePart(query, sourceEnd)) {
                            sourceEnd++;
                        }

                        final String sourceKeyword = query.substring(sourceStart, sourceEnd).toUpperCase(Locale.ROOT);
                        return switch (sourceKeyword) {
                            case "IN", "IS", "BETWEEN", "LIKE", "WITHIN", "NOT", "AND", "OR", "WHERE", "GROUP", "ORDER", "HAVING", "OFFSET", "LIMIT", "JOIN", "ON", "AS", "SELECT", "FROM" -> false;
                            default -> true;
                        };
                    }

                    if (firstSourceChar == '[') {
                        int elementStart = sourceStart + 1;
                        while (elementStart < query.length() && Character.isWhitespace(query.charAt(elementStart))) {
                            elementStart++;
                        }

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
    private static boolean isCosmosKeywordPropertyReference(final String query, final String identifier, final boolean literalSpelling, final int previous,
            final int next, final int conditionStart) {
        final char previousChar = previous < conditionStart ? 0 : query.charAt(previous);

        // WHY: a literal keyword before an operator was read as a property named like it: "(null | 1) = bits", "true = flag" and
        // "false & bits" became c["null"] | 1, c["true"] = c.flag and c["false"] & c.bits (under SCREAMING_SNAKE_CASE c.TRUE), a field
        // that is never there. Cosmos DB reads all four as literals; only a member access or subscript after one ("null.x",
        // "undefined[0]") makes it a property path. A property of the entity named like one (getNull(), a field undefined) is
        // qualified by the SQL builder (c.null) and never reaches this check; a value condition on such a name that is no property
        // (Filters.eq("null", 1)) renders text that cannot be told apart from the literal. Another spelling (NULL under CAMEL_CASE)
        // keeps the operand-context rules below.
        if (literalSpelling) {
            return next < query.length() && (query.charAt(next) == '.' || query.charAt(next) == '[');
        }

        // AND, OR and BETWEEN (also NOT BETWEEN) right after a complete operand are the binary keyword, so a sign, decimal point or
        // bracket after them starts their right operand: "price BETWEEN -1 AND 1" and "price > 1 AND -price < 0" were read as
        // arithmetic on a property named like the keyword (c["BETWEEN"] -1, c["AND"] -c.price), a syntax error. A property named
        // and/or/between can follow only an operator, a parenthesis, or a keyword that introduces an operand, never an operand.
        if (("AND".equals(identifier) || "OR".equals(identifier) || "BETWEEN".equals(identifier)) && followsCompleteCosmosOperand(query,
                "BETWEEN".equals(identifier) ? skipPrecedingCosmosNot(query, previous, conditionStart) : previous, conditionStart)) {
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
        // Only ?? is coalesce; a single ? may be a placeholder and is not added as a general operand boundary.
        final boolean followsCoalesceOperator = previous > conditionStart && previousChar == '?' && query.charAt(previous - 1) == '?';
        final boolean precedesCoalesceOperator = next + 1 < query.length() && query.charAt(next) == '?' && query.charAt(next + 1) == '?';
        // A ':' that does not follow '{' or ',' (an object-literal key) is the ternary else-delimiter, so the token ends the true branch
        // and, right after the '?' delimiter, is that whole branch: "flag ? order : d" -> c.flag ? c["order"] : c.d.
        final boolean endsTernaryTrueBranch = next < query.length() && query.charAt(next) == ':' && previousChar != '{' && previousChar != ',';
        final boolean operandPosition = previousChar == 0 || previousChar == '(' || previousChar == ',' || "=<>!+-*/%|&^~[:".indexOf(previousChar) >= 0
                || followsOperandKeyword || followsCoalesceOperator || previousChar == '?' && endsTernaryTrueBranch;
        final boolean followedByValueBoundary = next >= query.length() || query.charAt(next) == ')' || query.charAt(next) == ']' || query.charAt(next) == '}'
                || query.charAt(next) == ',' || startsWithCosmosKeyword(query, next, "AND") || startsWithCosmosKeyword(query, next, "OR")
                || precedesCoalesceOperator || endsTernaryTrueBranch;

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

        if (!isCosmosNameStart(query, start)) {
            return false;
        }

        int end = start + 1;

        while (end < query.length() && isCosmosNamePart(query, end)) {
            end++;
        }

        return switch (query.substring(start, end).toUpperCase(Locale.ROOT)) {
            case "AND", "OR", "IN", "LIKE", "BETWEEN", "IS", "WITHIN" -> false;
            // WHY: ESCAPE is a keyword only before a string literal (LIKE 'a!%' ESCAPE '!'; see the escapeKeyword
            // rule of the condition rewriter); elsewhere it is a property name, so "active = NOT escape" negates that property. Taken
            // as a keyword here, NOT was read as a property and two operands were juxtaposed (c.active = c["NOT"] c["escape"]).
            case "ESCAPE" -> {
                int afterEscape = end;

                while (afterEscape < query.length() && Character.isWhitespace(query.charAt(afterEscape))) {
                    afterEscape++;
                }

                yield !(afterEscape < query.length() && (query.charAt(afterEscape) == '\'' || query.charAt(afterEscape) == '"'));
            }
            // "not NOT IN (...)" negates a predicate on a property named not; "NOT NOT x" is a double negation.
            case "NOT" -> {
                int afterNot = end;

                while (afterNot < query.length() && Character.isWhitespace(query.charAt(afterNot))) {
                    afterNot++;
                }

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
            // WHY: a positional placeholder is a complete operand too ("name = ? AND ['a'] = tags", "? OR -x > 0"). Not counted
            // as one, the AND or OR after it was read as a property wherever a '[', a sign or an operator followed it
            // (c.name = ? c["AND"] ['a']), a syntax error. A '?' that is half of a coalesce "??" or the ternary delimiter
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

        int index = notStart - 1;

        while (index >= conditionStart && Character.isWhitespace(query.charAt(index))) {
            index--;
        }

        return index;
    }

    private static boolean isFollowedByCosmosFunctionName(final String query, final int start) {
        final int len = query.length();
        int i = start;

        while (i < len && Character.isWhitespace(query.charAt(i))) {
            i++;
        }

        if (i >= len || !isCosmosNameStart(query, i)) {
            return false;
        }

        while (++i < len && isCosmosNamePart(query, i)) {
            // scan the function name
        }

        while (i < len && Character.isWhitespace(query.charAt(i))) {
            i++;
        }

        return i < len && query.charAt(i) == '(';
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
            // " NOT " is a boundary too, so "NOT x IS NULL" renders as "NOT IS_NULL(x)" rather than
            // "IS_NULL(NOT x)". The whole-token " IS NOT NULL" branch is matched before this method is
            // ever called, so that form is unaffected.
            if (quote == 0 && parenthesisDepth == 0 && bracketDepth == 0 && braceDepth == 0) {
                if (endsWith(sb, index, " WHERE ")) {
                    return index;
                }

                // WHY: a sub-query's projection keywords end the operand like WHERE does; the scan ran past them to the enclosing
                // '(' and wrapped the keywords too: EXISTS(IS_NULL(SELECT VALUE t.x) FROM t IN c.tags), a syntax error.
                if (endsWithCosmosSelectClauseStart(sb, index)) {
                    return index;
                }

                // AND/OR/NOT are recognized as whole tokens, also when glued to a preceding ')', ']' or literal or to a following '('
                // ("(a = 1)AND b IS NULL", "NOT(b) IS NULL"). Requiring surrounding spaces let the scan run on to WHERE and wrap the
                // preceding predicate: IS_NULL((c.a = 1)AND c.b), which Cosmos DB evaluates as false for every item.
                if (endsWithLogicalKeyword(sb, index)) {
                    while (index < sb.length() && Character.isWhitespace(sb.charAt(index))) {
                        index++;
                    }

                    return index;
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

            if (ch == '\'' || ch == '"') {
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
                // "[x IS NULL]" -> "[IS_NULL(c.x)]". Breaking out here reported an empty operand, so IS NULL was left unrewritten.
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
                    while (index < sb.length() && Character.isWhitespace(sb.charAt(index))) {
                        index++;
                    }

                    return index;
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
                // differs from ANSI SQL precedence (where IS binds looser than comparison): without a boundary the scan ran on to
                // WHERE and rendered IS_NULL(c.flag = c.x), a boolean that is never null, so the predicate silently matched nothing.
                while (index < sb.length() && Character.isWhitespace(sb.charAt(index))) {
                    index++;
                }

                return index;
            } else {
                index--;
            }
        }

        return sb.length();
    }

    /**
     * Whether {@code sb[0, endIndex)} ends with whitespace after the keywords that open a projection: {@code SELECT}, optionally
     * followed by any of {@code TOP n} (a number or {@code ?}), {@code DISTINCT} and {@code VALUE}, each at most once, in any case and
     * separated by whitespace, as in {@code (SELECT VALUE t.x IS NULL FROM t IN c.tags)}. A keyword after a {@code .} or {@code @} is
     * a name.
     */
    private static boolean endsWithCosmosSelectClauseStart(final CharSequence sb, final int endIndex) {
        return endsWithCosmosSelectClauseStart(sb, endIndex, 0);
    }

    /**
     * {@link #endsWithCosmosSelectClauseStart(CharSequence, int)}, where the modifiers in {@code seenModifiers} (VALUE 1, DISTINCT 2,
     * TOP 4) are already taken: by the word at {@code endIndex} that is asked about.
     */
    private static boolean endsWithCosmosSelectClauseStart(final CharSequence sb, final int endIndex, final int seenModifiers) {
        if (endIndex == 0 || !Character.isWhitespace(sb.charAt(endIndex - 1))) {
            return false;
        }

        int end = endIndex;
        boolean expectTop = false;
        // the modifiers met so far: VALUE 1, DISTINCT 2, TOP 4
        int seen = seenModifiers;

        while (true) {
            while (end > 0 && Character.isWhitespace(sb.charAt(end - 1))) {
                end--;
            }

            int start = end;

            if (start > 0 && sb.charAt(start - 1) == '?' && (start == 1 || sb.charAt(start - 2) != '?')) {
                start--; // a TOP count placeholder
            } else {
                while (start > 0 && isCosmosNamePart(sb, start - 1)) {
                    start--;
                }
            }

            if (start == end || start > 0 && (sb.charAt(start - 1) == '.' || sb.charAt(start - 1) == '@')
                    || start > 0 && !Character.isWhitespace(sb.charAt(start - 1)) && sb.charAt(start - 1) != '(') {
                return false;
            }

            final String word = sb.subSequence(start, end).toString().toUpperCase(Locale.ROOT);

            // WHY each modifier at most once: a projection opens with each of TOP n, DISTINCT and VALUE once at most, and walking back
            // over any number of them made a run of words named so ("value value ... value") take time quadratic in its length.
            if (expectTop) {
                if (!"TOP".equals(word) || (seen & 4) != 0) {
                    return false;
                }

                expectTop = false;
                seen |= 4;
            } else if ("SELECT".equals(word)) {
                return true;
            } else if ("?".equals(word) || word.chars().allMatch(ch -> ch >= '0' && ch <= '9')) {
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
        int next = questionIndex + 1;

        while (next < text.length() && Character.isWhitespace(text.charAt(next))) {
            next++;
        }

        if (next >= text.length()) {
            return false; // trailing: the placeholder is the (last part of the) IS NULL operand.
        }

        // delimiter(q) = completesOperand(token before q); for a single '?' p before q, completesOperand(p) = !delimiter(p). Walk such
        // a whitespace-separated chain of single question marks iteratively (each one is followed by text: the next '?'), flipping the
        // answer once per step, down to the first other token.
        boolean flipped = false;
        int current = questionIndex;

        while (true) {
            int previous = current - 1;

            while (previous >= 0 && Character.isWhitespace(text.charAt(previous))) {
                previous--;
            }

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

            return completesCosmosOperandBeforeQuestionMark(text, previous) != flipped;
        }
    }

    /** Whether the token ending at {@code previous} (not a {@code ?} and not whitespace) completes an operand. */
    private static boolean completesCosmosOperandBeforeQuestionMark(final CharSequence text, final int previous) {
        final char previousChar = text.charAt(previous);

        if (previousChar == ')' || previousChar == ']' || previousChar == '}' || previousChar == '\'' || previousChar == '"') {
            return true;
        }

        if (!isCosmosNamePart(text, previous)) {
            return false; // an operator, comma, colon, or opening bracket: the '?' is a placeholder operand.
        }

        int tokenStart = previous;

        while (tokenStart > 0 && isCosmosNamePart(text, tokenStart - 1)) {
            tokenStart--;
        }

        // A path segment (c.and) or parameter (@p0) is a name, whatever its spelling.
        return tokenStart > 0 && (text.charAt(tokenStart - 1) == '.' || text.charAt(tokenStart - 1) == '@')
                || !COSMOS_KEYWORDS_BEFORE_OPERAND.contains(text.subSequence(tokenStart, previous + 1).toString().toUpperCase(Locale.ROOT));
    }

    /**
     * Whether {@code sb[0, endIndex)} ends with AND, OR, or NOT (any case) as a whole token: not part of a longer identifier, not a
     * property after a path separator, and not followed by an identifier character.
     */
    private static boolean endsWithLogicalKeyword(final StringBuilder sb, final int endIndex) {
        if (endIndex < sb.length() && isCosmosNamePart(sb, endIndex)) {
            return false;
        }

        for (final String keyword : COSMOS_LOGICAL_KEYWORDS) {
            final int startIndex = endIndex - keyword.length();

            if (startIndex >= 0 && endsWith(sb, endIndex, keyword)
                    && (startIndex == 0 || !isCosmosNamePart(sb, startIndex - 1) && sb.charAt(startIndex - 1) != '.')) {
                return true;
            }
        }

        return false;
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
        final int len = sql.length();
        final int limit = len - keyword.length();
        int parenDepth = 0;
        int bracketDepth = 0;
        int braceDepth = 0;
        char quote = 0;
        boolean sqlIdentifier = false;

        for (int i = fromIndex; i <= limit; i++) {
            final char ch = sql.charAt(i);

            if (quote != 0) {
                if (ch == '\\' && !sqlIdentifier && i + 1 < len) {
                    i++;
                } else if (ch == quote && i + 1 < len && sql.charAt(i + 1) == quote) {
                    i++;
                } else if (ch == quote) {
                    quote = 0;
                }
            } else if (ch == '\'' || ch == '"') {
                quote = ch;
                // WHY: read as an escape, the '\' in an alias such as AS "CONCAT(name,""\"""")" skipped the closing quote, so FROM
                // was never found and the query was rejected as an unexpected SELECT query.
                sqlIdentifier = opensSqlQuotedAlias(sql, i);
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
                return i;
            }
        }

        return -1;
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

        // Each selection as selected (stripped) and as the column-name rewrite renders it, which the SQL builder's unaliased text for it
        // has gone through by now (UPPER(first-name) is UPPER(c["first-name"])): the entry is keyed by what was selected.
        final List<String[]> selectedTexts = new ArrayList<>();

        for (final String selectPropName : N.nullToEmpty(selectPropNames)) {
            if (selectPropName != null) {
                final String text = selectPropName.strip();
                selectedTexts.add(new String[] { text, columnNames == null ? text : rewriteCosmosColumnNames(text, columnNames, null, false, false) });
            }
        }

        final boolean[] usedSelections = new boolean[selectedTexts.size()];

        final StringBuilder sb = new StringBuilder(query.length() + 16).append("SELECT VALUE { ");
        int itemStart = selectPrefix.length();
        int itemCount = 0;
        int parenDepth = 0;
        int bracketDepth = 0;
        int braceDepth = 0;
        char quote = 0;
        boolean sqlIdentifier = false;

        for (int i = selectPrefix.length(); i <= fromIndex; i++) {
            final boolean atEnd = i == fromIndex;
            final char ch = atEnd ? ',' : query.charAt(i);

            if (!atEnd && quote != 0) {
                if (ch == '\\' && !sqlIdentifier && i + 1 < fromIndex) {
                    i++;
                } else if (ch == quote && i + 1 < fromIndex && query.charAt(i + 1) == quote) {
                    i++;
                } else if (ch == quote) {
                    quote = 0;
                }
            } else if (!atEnd && (ch == '\'' || ch == '"')) {
                quote = ch;
                // the builder's quoted alias is a SQL identifier: '\' is no escape there (see opensSqlQuotedAlias)
                sqlIdentifier = opensSqlQuotedAlias(query, i);
            } else if (!atEnd && ch == '(') {
                parenDepth++;
            } else if (!atEnd && ch == ')' && parenDepth > 0) {
                parenDepth--;
            } else if (!atEnd && ch == '[') {
                bracketDepth++;
            } else if (!atEnd && ch == ']' && bracketDepth > 0) {
                bracketDepth--;
            } else if (!atEnd && ch == '{') {
                braceDepth++;
            } else if (!atEnd && ch == '}' && braceDepth > 0) {
                braceDepth--;
            } else if (atEnd || (ch == ',' && parenDepth == 0 && bracketDepth == 0 && braceDepth == 0)) {
                appendCosmosProjectionEntry(sb, query, itemStart, i, itemCount++ > 0, selectedTexts, usedSelections, namingPolicy);
                itemStart = !atEnd && i + 1 < fromIndex && query.charAt(i + 1) == ' ' ? i + 2 : i + 1;
            }
        }

        sb.append(" }").append(query, fromIndex, query.length());

        return new SP(sb.toString(), sp.parameters());
    }

    private static boolean isWildcardProjection(final String query, final int start, final int end) {
        int s = start;
        int e = end;

        while (s < e && Character.isWhitespace(query.charAt(s))) {
            s++;
        }

        while (e > s && Character.isWhitespace(query.charAt(e - 1))) {
            e--;
        }

        return e - s == 1 && query.charAt(s) == '*';
    }

    /**
     * Appends one {@code "key": expression} member of the VALUE object. An expression with SqlBuilder's quoted alias
     * ({@code c.x AS "x"}) is keyed by that alias; so is a selection whose names {@link #mapCosmosNamesLeftAsWritten} mapped
     * ({@code [firstName, id]}, which the builder copies as written and without an alias), which got the same alias there. An
     * expression without an alias is one the SQL builder emitted exactly as selected and that needed no mapping, because it names no
     * property of the entity and no name the naming policy converts ({@code flag ? a : b}, {@code [1, 2]}); its text is the key, as
     * it would be the SQL builder's implicit alias. Either expression is then qualified like a WHERE condition
     * ({@link #qualifyCosmosIdentifiers}), which qualifies the names that are still bare: names that are not properties of the
     * entity. A property name is never qualified as written here: the SQL builder mapped it, or, where the builder copies text
     * (inside an array literal, glued to a ternary {@code :} as in {@code flag?a:b}, which it reads as a named parameter),
     * {@link #mapCosmosNamesLeftAsWritten} did.
     *
     * @param selectedTexts each selection, in order, as selected (stripped of surrounding whitespace) and as rewritten by
     *        {@link #rewriteCosmosColumnNames}; an expression without an alias is keyed by the selected text of the first selection, not
     *        yet used by an earlier expression (marked in {@code usedSelections}), that it is in either form, or else of any such selection
     * @throws IllegalStateException if the expression is empty or a wildcard ({@code *}, {@code c.*}), which a VALUE object cannot
     *         hold, has an alias that is not a single quoted identifier (an inline {@code AS label}), or has no alias but is not one of
     *         the selections
     */
    private static void appendCosmosProjectionEntry(final StringBuilder sb, final String query, final int start, final int end, final boolean prependComma,
            final List<String[]> selectedTexts, final boolean[] usedSelections, final NamingPolicy namingPolicy) {
        final int aliasIndex = lastIndexOfTopLevelAs(query, start, end);

        if (aliasIndex < 0) {
            int s = start;
            int e = end;

            while (s < e && Character.isWhitespace(query.charAt(s))) {
                s++;
            }

            while (e > s && Character.isWhitespace(query.charAt(e - 1))) {
                e--;
            }

            // Only a selection the SQL builder emitted exactly as selected is taken as raw text. A part of one selected text that holds
            // a top-level comma ("id, name" renders c.id, c.name AS "id, name") is not, and would be keyed by its rendered text.
            final String rendered = query.substring(s, e);
            String selectedText = null;

            // An unused selection first: UPPER(first-name) and UPPER(c["first-name"]) render alike, and each keeps its own key.
            for (int pass = 0; pass < 2 && selectedText == null && s < e; pass++) {
                for (int k = 0; k < selectedTexts.size(); k++) {
                    if ((pass == 1 || !usedSelections[k]) && (rendered.equals(selectedTexts.get(k)[0]) || rendered.equals(selectedTexts.get(k)[1]))) {
                        usedSelections[k] = true;
                        selectedText = selectedTexts.get(k)[0];
                        break;
                    }
                }
            }

            if (selectedText == null || query.charAt(e - 1) == '*' && (e - s == 1 || query.charAt(e - 2) == '.')) {
                throw new IllegalStateException("Unexpected generated projection: " + query.substring(start, end));
            }

            sb.append(prependComma ? ", \"" : "\"");
            appendCosmosJsonStringContent(sb, selectedText, 0, selectedText.length(), false);
            sb.append("\": ").append(qualifyCosmosIdentifiers(query.substring(s, e), 0, namingPolicy));
            return;
        }

        final int aliasStart = aliasIndex + 4;

        if (aliasIndex <= start || aliasStart >= end - 1 || query.charAt(aliasStart) != '"' || query.charAt(end - 1) != '"'
                || !isSingleSqlQuotedIdentifier(query, aliasStart, end)) {
            throw new IllegalStateException("Unexpected generated projection: " + query.substring(start, end));
        }

        sb.append(prependComma ? ", \"" : "\"");
        // Unescape SQL doubled quotes ("") from SqlBuilder's identifier alias.
        appendCosmosJsonStringContent(sb, query, aliasStart + 1, end - 1, true);
        sb.append("\": ").append(qualifyCosmosIdentifiers(query.substring(start, aliasIndex), 0, namingPolicy));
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
                sb.append(String.format(Locale.ROOT, "\\u%04x", (int) ch));
            } else {
                sb.append(ch);
            }
        }
    }

    private static int lastIndexOfTopLevelAs(final String sql, final int start, final int end) {
        int lastAs = -1;
        int parenDepth = 0;
        int bracketDepth = 0;
        int braceDepth = 0;
        char quote = 0;
        boolean sqlIdentifier = false;

        for (int i = start; i <= end - 4; i++) {
            final char ch = sql.charAt(i);

            if (quote != 0) {
                if (ch == '\\' && !sqlIdentifier && i + 1 < end) {
                    i++;
                } else if (ch == quote && i + 1 < end && sql.charAt(i + 1) == quote) {
                    i++;
                } else if (ch == quote) {
                    quote = 0;
                }
            } else if (ch == '\'' || ch == '"') {
                quote = ch;
                // the builder's quoted alias is a SQL identifier: '\' is no escape there (see opensSqlQuotedAlias)
                sqlIdentifier = opensSqlQuotedAlias(sql, i);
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
            } else if (parenDepth == 0 && bracketDepth == 0 && braceDepth == 0 && sql.startsWith(" AS ", i)) {
                lastAs = i;
            }
        }

        return lastAs;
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
     * <li>a path through a property that is no sub-entity, which the builder writes by the naming policy alone, is written with the
     * {@code @Column} name of each property on it ({@code meta.k} with {@code @Column("m") Map meta} is {@code c.m.k};
     * {@link #columnPath}).</li>
     * </ul>
     * Only {@link #prepareQuery} creates it, and only for an entity that needs such a mapping.
     */
    private static final class CosmosSqlBuilder extends SqlBuilder {

        /**
         * The value of every key of the SQL builder's own mapping that is a path through a collection of beans. It is recognized by
         * identity only, when the SQL builder looks such a key up ({@link CosmosPathMap#get}); its text is never rendered.
         */
        private static final ColumnInfo ARRAY_PATH = new ColumnInfo("<path through an array of beans>", false);

        /** {@link #appendCosmosMemberPath}: every segment was appended. */
        private static final int PATH_COMPLETE = -1;

        /** {@link #appendCosmosMemberPath}: a segment is no property of the bean class it is read from. */
        private static final int PATH_UNRESOLVED = -2;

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
         * returns its document path where that differs from what the builder renders for a name without an entry
         * ({@link #columnPath}: {@code meta.k} with
         * {@code @Column("m") Map meta} is {@code c.m.k}), by the same walk, bounded by the length of the name and not memoized.
         *
         * <p>Such a path is a key mapped to {@link #ARRAY_PATH} (the paths the SQL builder's own mapping enumerates through a
         * collection of beans), or it is no key at all and is recognized by walking it over the bean classes
         * ({@link #isBeanArrayPath}): a path through an array of beans, which is an ordinary property to the builder, and a path
         * through a collection the builder does not enumerate (below an array, in a cycle of classes such as
         * {@code Node { List<Node> more; Node[] children; }}, or deeper than the builder expands sub-entities). WHY a walk and no
         * keys: enumerating those paths left every self-referential array unrejected (a class was entered once per path) and grew
         * the cached map combinatorially for densely connected classes (hundreds of thousands of entries). The walk is bounded by
         * the length of the looked-up name, needs no cycle guard, and runs only for a dotted name that has no entry; every other
         * lookup is the one hash lookup it was. Nothing is memoized: looked-up names come from user text.</p>
         *
         * <p>WHY a throwing lookup: the SQL builder resolves every name of the queried entity (the property of a value condition, a
         * name spelled in a raw expression, an alias-qualified name {@code c.homes.city}) by one {@code get} on this map, or on the
         * same map registered for the alias, and renders what it gets. The lookup is therefore the moment such a path is known to be
         * resolved. The first implementation mapped the key to a marker text and searched the generated query for it, which mistook
         * user data for the marker: a {@code @Column} name starting with the marker's control character (U+0001) failed with
         * {@code StringIndexOutOfBoundsException}, and a string literal equal to a marker rejected a valid query. Nothing is read back from generated text now, so no
         * {@code @Column} name, property name, literal, comment, parameter value or sub-query text can trigger or break the
         * rejection. The exception leaves the builder through {@code from}/{@code where}, inside the release-guarding {@code try} of
         * {@link #prepareQuery}, and the cached map keeps no per-query state. Only {@code get} and {@code getOrDefault} reject:
         * {@code containsKey} and iteration resolve nothing.</p>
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

                if (columnInfo == null ? isUnmappedArrayPath(key) : columnInfo == ARRAY_PATH) { // NOSONAR identity: the sentinel instance
                    throw arrayPathRejection(targetClass, (String) key, namingPolicy, null);
                }

                if (columnInfo == null && resolvesColumnPaths && key instanceof String && isPlainSqlDottedName((String) key)) {
                    return columnPath(targetClass, (String) key, namingPolicy);
                }

                return columnInfo;
            }

            /**
             * Whether {@code key} is a dotted name the SQL builder resolves as one: name characters ({@link #isSqlNameChar}, no
             * digit first, no <code>${</code>) and single dots between them, whose first segment is not the item alias.
             */
            private static boolean isPlainSqlDottedName(final String key) {
                // WHY: the builder also looks up a whole selected expression ("meta.k = 1") as one key before it reads its names, and
                // resolved as a path, its text after the first '.' was converted by the naming policy (c.m.k_=c._1). A key that starts
                // with the item alias (c.firstName) is alias-qualified: the builder looks it up without the alias, so a property named
                // c must not take it (it read c.cc.firstName).
                final int len = key.length();
                final int firstDot = key.indexOf('.');

                // (an empty key: the builder looks a name like "c. meta.k" up without its alias, which can leave nothing; it failed
                // with a StringIndexOutOfBoundsException)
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
                final ColumnInfo columnInfo = super.get(propPath);

                return columnInfo == null ? isUnmappedArrayPath(propPath) : columnInfo == ARRAY_PATH; // NOSONAR identity
            }

            private boolean isUnmappedArrayPath(final Object key) {
                return rejectsArrayPaths && key instanceof String && ((String) key).indexOf('.') > 0 && isBeanArrayPath(targetClass, (String) key);
            }

            @Override
            public ColumnInfo getOrDefault(final Object key, final ColumnInfo defaultValue) {
                final ColumnInfo columnInfo = get(key);

                return columnInfo == null ? defaultValue : columnInfo;
            }
        }

        // WHY: the mapping was rebuilt for every query (a copy of the builder's whole map plus a walk per sub-entity path), which
        // doubled the time to prepare a query of such an entity. It depends only on the class and the naming policy, and is
        // immutable, so it is kept per class (ClassValue: no class-loader pinning), one slot per naming policy. A racing first
        // use builds it twice and keeps either (records: safely published).
        private static final ClassValue<Mapping[]> MAPPINGS = new ClassValue<>() {
            @Override
            protected Mapping[] computeValue(final Class<?> type) {
                return new Mapping[NamingPolicy.values().length];
            }
        };

        /** The cached {@link Mapping} of {@code targetClass} under {@code namingPolicy}; never {@code null}. */
        static Mapping mapping(final Class<?> targetClass, final NamingPolicy namingPolicy) {
            if (targetClass == null) {
                return NO_MAPPING;
            }

            final Mapping[] slots = MAPPINGS.get(targetClass);
            Mapping mapping = slots[namingPolicy.ordinal()];

            if (mapping == null) {
                mapping = cosmosPropColumnInfoMap(targetClass, namingPolicy);
                slots[namingPolicy.ordinal()] = mapping;
            }

            return mapping;
        }

        /**
         * What the column-name pass ({@link #toCosmosColumnNames}) needs of an entity class under a naming policy: the column names
         * written with the bracket accessor ({@link #nonPathCosmosColumnNames}; unmodifiable, {@code null} if there are none), the
         * FROM clause the SQL builder generates for a {@code @Table} name ({@code null} without one), and whether that source holds
         * a quote that could open a string literal and is dropped (any source holding a quote, but a parenthesized subquery source
         * whose string literals all close, see {@link CosmosContainerExecutor#closesCosmosQuotes}); and, for {@link #mapCosmosNamesLeftAsWritten}, whether a key of the mapping the SQL builder resolves
         * names through is spelled, in any case, like a clause keyword of a sub-query ({@link #COSMOS_SUB_QUERY_CLAUSE_KEYWORDS}).
         * Immutable.
         */
        record ColumnNames(List<String> names, String fromClause, boolean dropFromSource, boolean clauseKeywordKey) {
        }

        /** A class without mapped properties: a {@code Map}, or no bean class. */
        private static final ColumnNames NO_COLUMN_NAMES = new ColumnNames(null, null, false, false);

        // WHY: the column names were collected, checked against the builder's mapping and sorted, and the FROM clause was put
        // together, for every query, although they depend only on the class and the naming policy. Kept like MAPPINGS, in a cache of
        // its own because it is read at another point of prepareQuery: after the SQL builder has validated and built the query, so
        // that a class the builder rejects fails there, as before, and not while this is computed.
        private static final ClassValue<ColumnNames[]> COLUMN_NAMES = new ClassValue<>() {
            @Override
            protected ColumnNames[] computeValue(final Class<?> type) {
                return new ColumnNames[NamingPolicy.values().length];
            }
        };

        /** The cached {@link ColumnNames} of {@code targetClass} under {@code namingPolicy}; never {@code null}. */
        static ColumnNames columnNames(final Class<?> targetClass, final NamingPolicy namingPolicy) {
            if (targetClass == null || Map.class.isAssignableFrom(targetClass) || !Beans.isBeanClass(targetClass)) {
                return NO_COLUMN_NAMES;
            }

            final ColumnNames[] slots = COLUMN_NAMES.get(targetClass);
            ColumnNames columnNames = slots[namingPolicy.ordinal()];

            if (columnNames == null) {
                final BeanInfo beanInfo = ParserUtil.getBeanInfo(targetClass);
                final String tableName = beanInfo.tableName.isPresent() ? beanInfo.tableName.get() : null;
                final List<String> names = nonPathCosmosColumnNames(targetClass, namingPolicy);
                final ImmutableMap<String, ColumnInfo> cosmosMap = mapping(targetClass, namingPolicy).map();
                boolean clauseKeywordKey = false;

                for (final String key : (cosmosMap != null ? cosmosMap : QueryUtil.propToColumnInfoMap(targetClass, namingPolicy)).keySet()) {
                    if (key.length() <= "DISTINCT".length() && COSMOS_SUB_QUERY_CLAUSE_KEYWORDS.contains(key.toUpperCase(Locale.ROOT))) {
                        clauseKeywordKey = true;
                        break;
                    }
                }

                // Only a @Table name can differ from a plain identifier; it is skipped (or dropped) as a whole, so a column rewrite
                // cannot reach into it.
                columnNames = new ColumnNames(names == null ? null : Collections.unmodifiableList(names),
                        tableName == null ? null : " FROM " + tableName + " " + COSMOS_ALIAS,
                        tableName != null && (tableName.indexOf('\'') >= 0 || tableName.indexOf('"') >= 0)
                                && !(isParenthesizedCosmosSource(tableName) && closesCosmosQuotes(tableName)),
                        clauseKeywordKey);
                slots[namingPolicy.ordinal()] = columnNames;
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
            final List<String> propOrColumnNames = N.isEmpty(selectPropNames) ? Arrays.asList("*") : new ArrayList<>(selectPropNames);

            // Checked before the constructor takes the builder's pooled buffer, as the Dsl factory does.
            for (int i = 0, size = propOrColumnNames.size(); i < size; i++) {
                if (Strings.isBlank(propOrColumnNames.get(i))) {
                    throw new IllegalArgumentException("propOrColumnNames[" + i + "] must not be null, empty, or blank");
                }
            }

            return new CosmosSqlBuilder(dsl, propOrColumnNames, mappedClass, mappedPropColumnInfoMap);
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
         * property of a sub-entity {@code home}, {@code @Column("geo.city")} is {@code c.home.geo.city}. At the top level such a
         * name may start with the item alias, which the query keeps as the alias ({@code @Column("c.geo.city")} is
         * {@code c.geo.city}, {@code @Column("c[\"first.name\"]")} is {@code c["first.name"]}), and the class of a nested property
         * may be queried on its own too. So a leading {@code c.} or {@code c[} of a nested column name is the alias as well, not a
         * member named {@code c}: it is dropped, and the rest continues the nested path ({@code c.home.geo.city},
         * {@code c.home["first.name"]}). WHY: the name was appended whole ({@code c.home.c["first.name"]}), a member no document
         * has. A column named just {@code c} is the member {@code c} ({@code c.home.c}), as it is at the top level ({@code c.c}).</p>
         *
         * <p>A key that is a path through a collection of beans is mapped to {@link #ARRAY_PATH}. The builder's own mapping has such
         * keys only for a {@code Collection} of beans ({@code List}, {@code Set}, ...), the only container it expands as a
         * sub-entity, and only as far as it expands sub-entities. Every other path through a collection or an array of beans
         * ({@code Address[] homes} without {@code @Column} is an ordinary property to the builder) is no key; the map recognizes it
         * when it is looked up ({@link CosmosPathMap}, {@link #isBeanArrayPath}). Any other container
         * ({@code Optional<Address>}, {@code Map<String, Address>}) and a bean, collection or array marked {@code @Column} is an
         * ordinary property whose document value is an object, or not known to be an array: a path written through one is not
         * rejected; it is written with the {@code @Column} name of each property on it as far as it runs through beans, and the
         * rest under the naming policy ({@link #columnPath}).</p>
         */
        static Mapping cosmosPropColumnInfoMap(final Class<?> targetClass, final NamingPolicy namingPolicy) {
            if (targetClass == null || Map.class.isAssignableFrom(targetClass) || !Beans.isBeanClass(targetClass)) {
                return NO_MAPPING;
            }

            final BeanInfo beanInfo = ParserUtil.getBeanInfo(targetClass);
            // A path through a collection or an array of beans starts with a bean, collection-of-beans (both sub-entities) or
            // array-of-beans property of the class itself, whatever the classes below refer to (themselves included), so the
            // class's own properties tell whether there can be one: nothing below is searched. The same holds for a path that is
            // written otherwise than the builder writes it (isColumnPathRoot).
            boolean arrayPathsPossible = N.notEmpty(beanInfo.subEntityPropNameList);
            boolean columnPathsPossible = false;
            boolean special = arrayPathsPossible;

            for (int i = 0, size = beanInfo.propInfoList.size(); i < size; i++) {
                final PropInfo propInfo = beanInfo.propInfoList.get(i);

                arrayPathsPossible = arrayPathsPossible || isBeanArray(propInfo);
                columnPathsPossible = columnPathsPossible || isColumnPathRoot(targetClass, propInfo, namingPolicy);
                special = special || arrayPathsPossible || columnPathsPossible
                        || propInfo.columnName.isPresent() && isBareWrittenCosmosNumber(propInfo.columnName.get());
            }

            if (!special) {
                return NO_MAPPING;
            }

            final ImmutableMap<String, String> propColumnNames = QueryUtil.propToColumnNameMap(targetClass, namingPolicy);
            // WHY always for such a class: a class whose sub-entity paths the builder leaves out as cyclic (Node { Node[] children;
            // Node parent; }) had no entry to replace and so got no mapping, and its paths through arrays were sent as written.
            Map<String, ColumnInfo> result = arrayPathsPossible ? new HashMap<>(QueryUtil.propToColumnInfoMap(targetClass, namingPolicy)) : null;

            for (final Map.Entry<String, String> entry : propColumnNames.entrySet()) {
                final String propName = entry.getKey();
                final String columnName = entry.getValue();
                final ColumnInfo cosmosColumn;

                if (propName.indexOf('.') > 0) {
                    // only a path through a sub-entity property is a key holding a '.': a property name never does
                    final StringBuilder sb = new StringBuilder(propName.length() + 8).append(COSMOS_ALIAS);
                    final int pathEnd = appendCosmosMemberPath(sb, targetClass, propName, namingPolicy, true);

                    // PATH_UNRESOLVED: a segment is no property, so the builder's own mapping is kept
                    cosmosColumn = pathEnd == PATH_COMPLETE ? new ColumnInfo(sb.toString(), false) : pathEnd == PATH_UNRESOLVED ? null : ARRAY_PATH;
                } else if (isBareWrittenCosmosNumber(columnName)) {
                    final StringBuilder sb = new StringBuilder(columnName.length() + 5).append(COSMOS_ALIAS).append("[\"");
                    appendCosmosJsonStringContent(sb, columnName, 0, columnName.length(), false);
                    cosmosColumn = new ColumnInfo(sb.append("\"]").toString(), false);
                } else {
                    cosmosColumn = null;
                }

                if (cosmosColumn != null) {
                    if (result == null) {
                        result = new HashMap<>(QueryUtil.propToColumnInfoMap(targetClass, namingPolicy));
                    }

                    // never alias-qualified by the builder (isUnqualified false): the name already is the whole reference
                    result.put(propName, cosmosColumn);

                    if (cosmosColumn != ARRAY_PATH && propName.indexOf('.') < 0 && !propColumnNames.containsKey(columnName)) { // NOSONAR identity
                        // WHY: the builder's mapping also has the column name as a key, so a 1.5 the user wrote in a raw expression
                        // was "mapped" like the property and could not be told from it. Without the key it stays the number.
                        result.remove(columnName);
                    }
                }
            }

            if (result == null && columnPathsPossible) {
                result = new HashMap<>(QueryUtil.propToColumnInfoMap(targetClass, namingPolicy));
            }

            if (result == null) {
                return NO_MAPPING;
            }

            if (!arrayPathsPossible && !columnPathsPossible) {
                return new Mapping(ImmutableMap.wrap(result), null);
            }

            final CosmosPathMap pathMap = new CosmosPathMap(result, targetClass, namingPolicy, arrayPathsPossible, columnPathsPossible);

            return new Mapping(ImmutableMap.wrap(pathMap), arrayPathsPossible ? pathMap : null);
        }

        /**
         * Whether a path that starts with {@code propInfo}, a property of {@code beanClass}, may be written otherwise than the SQL
         * builder writes a dotted name it has no key for, which is the whole name under the naming policy: the property is mapped,
         * is no sub-entity (whose paths the builder's mapping holds), and has a {@code @Column} name other than its name under the
         * naming policy ({@code @Column("m") Map<String, Object> meta}) or is a bean marked {@code @Column}, whose own properties may
         * have one ({@link #columnPath}).
         */
        private static boolean isColumnPathRoot(final Class<?> beanClass, final PropInfo propInfo, final NamingPolicy namingPolicy) {
            if (propInfo.isSubEntity || !isMappedProperty(beanClass, propInfo)) {
                return false;
            }

            return propInfo.columnName.isPresent() && !propInfo.columnName.get().equals(normalizeColumnName(propInfo.name, namingPolicy))
                    || plainBeanClass(propInfo) != null;
        }

        /** The class of {@code propInfo} if it is a bean class, not a {@code Map}, a collection or an array; else {@code null}. */
        private static Class<?> plainBeanClass(final PropInfo propInfo) {
            final Class<?> clazz = propInfo.clazz;

            return !clazz.isArray() && !propInfo.type.isCollection() && !Map.class.isAssignableFrom(clazz) && Beans.isBeanClass(clazz) ? clazz : null;
        }

        /**
         * The column of {@code propPath}, a dotted name that is no key of the mapping of {@code rootClass}, if its document path
         * differs from what the SQL builder renders for it (the name under the naming policy, which gets the item alias later), else
         * {@code null}. Its first segment must spell exactly a property of {@code rootClass} that {@link #isColumnPathRoot} accepts;
         * from there each segment that spells exactly a mapped property of the bean the path has reached (through beans only, not
         * through a collection, an array or a map) is written as {@link #appendCosmosMemberPath} writes it, by its {@code @Column}
         * name or else its name under the naming policy, and the rest as the builder renders it: {@code meta.k} with
         * {@code @Column("m") Map<String, Object> meta} is {@code c.m.k}, {@code named.city} with {@code @Column("addr") Address named}
         * is {@code c.addr.city}, and {@code @Column("first-name") Map<String, Object> meta} makes {@code meta.k} {@code c["first-name"].k}.
         */
        static ColumnInfo columnPath(final Class<?> rootClass, final String propPath, final NamingPolicy namingPolicy) {
            // WHY: the builder has a key for a property and for each sub-entity path, but a dotted name through any other property
            // is no key, and it writes such a name by the naming policy alone. With a @Column name that differs, the path read a
            // member no document has (c.meta.k), while the property on its own is queried by its column (c.m); a path through a
            // sub-entity, by contrast, is written with each segment's @Column name. Every name the builder resolves, in a value
            // condition, a raw expression and a selection, is looked up in this map, so the path is written right in all of them.
            final String rendered = normalizeColumnName(propPath, namingPolicy);
            final StringBuilder sb = new StringBuilder(propPath.length() + 8).append(COSMOS_ALIAS);
            Class<?> beanClass = rootClass;
            int start = 0;

            while (true) {
                final int dotIndex = propPath.indexOf('.', start);
                final String segment = propPath.substring(start, dotIndex < 0 ? propPath.length() : dotIndex);
                final PropInfo propInfo = beanClass == null ? null : ParserUtil.getBeanInfo(beanClass).getPropInfo(segment);

                if (propInfo == null || !propInfo.name.equals(segment)
                        || !(start == 0 ? isColumnPathRoot(beanClass, propInfo, namingPolicy) : isMappedProperty(beanClass, propInfo))) {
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

                beanClass = plainBeanClass(propInfo);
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

        /**
         * Whether {@code propInfo} is an array of beans without {@code @Column}: the array counterpart of a collection of beans, which
         * is a sub-entity property unless it is marked {@code @Column}.
         */
        private static boolean isBeanArray(final PropInfo propInfo) {
            final Class<?> componentType = propInfo.clazz.getComponentType();

            return componentType != null && !propInfo.isMarkedAsColumn && !Map.class.isAssignableFrom(componentType) && Beans.isBeanClass(componentType);
        }

        /** Whether the SQL builder maps {@code propInfo}, a property of {@code beanClass}, at all (it is not {@code @NonColumn}, {@code @Transient}, ...). */
        private static boolean isMappedProperty(final Class<?> beanClass, final PropInfo propInfo) {
            final com.landawn.abacus.annotation.Table table = beanClass.getAnnotation(com.landawn.abacus.annotation.Table.class);

            return table == null ? !QueryUtil.isNonColumn(null, null, propInfo)
                    : !QueryUtil.isNonColumn(N.toSet(table.columnFields()), N.toSet(table.nonColumnFields()), propInfo);
        }

        /**
         * Whether {@code propPath} is a property path of {@code rootClass} that runs through a collection or an array of beans, the
         * path the SQL builder would map (or, through an array, send as written) and no document has:
         * <ul>
         * <li>every segment names, in any spelling {@code BeanInfo.getPropInfo} resolves (another letter case, underscores, a
         * {@code @JsonXmlField} alias), a property that the builder maps (not {@code @NonColumn}, {@code @Transient} or left out by
         * {@code @Table}) of the bean class the path has reached;</li>
         * <li>every segment before the last is a bean, a {@code Collection} of beans or an array of beans without {@code @Column}
         * (the path goes on with its bean or element class), and at least one of them is a collection or an array;</li>
         * <li>the last segment is any such property, whatever its type: a column, a bean ({@code homes.country}) or another
         * collection or array ({@code homes.phones}).</li>
         * </ul>
         * Anything else is no such path and is sent as written, as before: an unknown member ({@code homes.other}), a path
         * through another container ({@code Optional}, {@code Map}), and one through
         * {@code @Column} or {@code @NonColumn} containers. The walk is as long as the path, so a cycle
         * of classes ({@code children.children.id}) needs no guard.
         */
        static boolean isBeanArrayPath(final Class<?> rootClass, final String propPath) {
            // WHY: an array of beans is no sub-entity to the SQL builder, so its mapping has no key for a path through one, and
            // Filters.eq("homes.city", x) on Address[] homes was sent as c.homes.city: undefined for an array, it silently matched
            // nothing, which is what the same path through a List<Address> is rejected for.
            final int len = propPath.length();
            Class<?> beanClass = rootClass;
            boolean throughArray = false;
            int start = 0;

            while (beanClass != null && !Map.class.isAssignableFrom(beanClass) && Beans.isBeanClass(beanClass)) {
                final int dotIndex = propPath.indexOf('.', start);
                final int end = dotIndex < 0 ? len : dotIndex;

                if (end == start) {
                    return false;
                }

                final String propName = propPath.substring(start, end);
                final PropInfo propInfo = ParserUtil.getBeanInfo(beanClass).getPropInfo(propName);

                // WHY any spelling BeanInfo.getPropInfo resolves (another letter case, underscores, a @JsonXmlField alias), not only
                // the exact name: only the exact name is a key of the builder's mapping, so children.Id or HOMES.city was no key,
                // was not walked as a path either, and was sent under the naming policy (c.children.id), reaching the array
                // unrejected while children.id was rejected. The same path must not pass or fail by its capitalisation; the
                // whole-property rejection resolves names this way too.
                if (propInfo == null || !isMappedProperty(beanClass, propInfo)) {
                    return false;
                }

                if (dotIndex < 0) {
                    // WHY whatever the last property is: a path that ended at a bean or at another collection or array
                    // (homes.country, homes.phones) was taken for no such path and sent as written, so
                    // Filters.isNull("homes.country") on Home[] homes rendered IS_NULL(c.homes.country). That is as undefined as
                    // c.homes.city: the member is never evaluated on an element, and the condition silently matched nothing.
                    return throughArray;
                }

                if (propInfo.isSubEntity) {
                    if (propInfo.type.isCollection()) {
                        throughArray = true;
                        beanClass = propInfo.type.elementType().javaType();
                    } else {
                        beanClass = propInfo.clazz;
                    }
                } else if (isBeanArray(propInfo)) {
                    throughArray = true;
                    beanClass = propInfo.clazz.getComponentType();
                } else {
                    return false;
                }

                start = dotIndex + 1;
            }

            return false;
        }

        /**
         * Whether {@code columnName} is a number the SQL builder writes without the alias when it renders a property mapped to it
         * ({@code 1.5}, {@code .5}, {@code 1.}, {@code +7}, {@code 1e+5}); see {@link #isAliasQualifiedCosmosNumber}.
         */
        static boolean isBareWrittenCosmosNumber(final String columnName) {
            return isCosmosNumericLiteral(columnName) && !isAliasQualifiedCosmosNumber(columnName);
        }

        /**
         * Appends to {@code sb} the members of {@code propPath}, a property path of {@code rootClass}, as the document has them (see
         * {@link #cosmosPropColumnInfoMap}). {@code sb} holds the reference of what {@code rootClass} is stored as: the item alias
         * {@code c}, or the iterator of a sub-query over an array.
         *
         * @param stopAtArray whether to stop at a property before the last that is a collection or an array, whose elements a path
         *        cannot address; otherwise the path continues with the element class
         * @return {@link #PATH_COMPLETE}; or {@link #PATH_UNRESOLVED} (what was appended is to be discarded); or, with
         *         {@code stopAtArray}, the index in {@code propPath} of the {@code .} after the first such property, which is the last
         *         one appended
         */
        private static int appendCosmosMemberPath(final StringBuilder sb, final Class<?> rootClass, final String propPath, final NamingPolicy namingPolicy,
                final boolean stopAtArray) {
            return appendCosmosMemberPath(sb, rootClass, propPath, namingPolicy, stopAtArray, false);
        }

        /**
         * {@link #appendCosmosMemberPath(StringBuilder, Class, String, NamingPolicy, boolean)}; with {@code bracketAccessors}, a member
         * whose name is a plain identifier is appended with the bracket accessor too ({@code c["main"]["phones"]} for
         * {@code c.main.phones}): the form the SQL builder sends as written wherever it is used.
         */
        private static int appendCosmosMemberPath(final StringBuilder sb, final Class<?> rootClass, final String propPath, final NamingPolicy namingPolicy,
                final boolean stopAtArray, final boolean bracketAccessors) {
            Class<?> beanClass = rootClass;
            int start = 0;

            while (start <= propPath.length()) {
                if (beanClass == null || Map.class.isAssignableFrom(beanClass) || !Beans.isBeanClass(beanClass)) {
                    return PATH_UNRESOLVED;
                }

                final int dotIndex = propPath.indexOf('.', start);
                final boolean last = dotIndex < 0;
                final PropInfo propInfo = ParserUtil.getBeanInfo(beanClass).getPropInfo(propPath.substring(start, last ? propPath.length() : dotIndex));

                if (propInfo == null) {
                    return PATH_UNRESOLVED;
                }

                appendCosmosMemberName(sb, propInfo, namingPolicy, bracketAccessors);

                final boolean collection = propInfo.type.isCollection();

                if (!last && (collection || propInfo.clazz.isArray())) {
                    if (stopAtArray) {
                        return dotIndex;
                    }

                    beanClass = collection ? propInfo.type.elementType().javaType() : propInfo.clazz.getComponentType();
                } else {
                    beanClass = propInfo.clazz;
                }

                start = last ? propPath.length() + 1 : dotIndex + 1;
            }

            return PATH_COMPLETE;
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
            // WHY: the SQL builder rendered such a path through the element class's table name (c.address.city), or as written for
            // an array (c.homes.city). Neither has a value for an array, so the condition silently matched nothing, and there is no
            // path to rewrite it to: fail before the query is sent, like a condition on the whole property, and name what does test
            // the elements.
            final StringBuilder arrayPath = new StringBuilder(propPath.length() + 8).append(COSMOS_ALIAS);
            final int arrayEnd = appendCosmosMemberPath(arrayPath, targetClass, propPath, namingPolicy, true);

            if (arrayEnd < 0) {
                // not reached: only a path that runs through a collection or an array is rejected
                return new IllegalArgumentException("Cannot use '" + propPath + "': a path through a collection or array of beans of "
                        + targetClass.getSimpleName() + " has no value in Cosmos DB");
            }

            final String arrayProp = propPath.substring(0, arrayEnd);
            final String reason = "property '" + arrayProp + "' of " + targetClass.getSimpleName()
                    + " is a collection or array of beans, and a path through an array has no value in Cosmos DB, so the ";

            if (selection != null) {
                // WHY the array as the document has it, with the bracket accessor (c["homes"]), not just "the array itself": a
                // collection of beans without @Column is a sub-entity property, which cannot be selected by its name (the builder
                // expands it); with @Column a path through it is sent as written; and an array below a sub-entity (main.phones) is
                // a sub-entity path, rejected by its name too. So neither the property name nor @Column was advice that worked. The
                // bracket accessor is sent as written and selects the array for a collection and an array alike, at any depth and
                // under every naming policy.
                final StringBuilder arrayAccessor = new StringBuilder(arrayProp.length() + 16).append(COSMOS_ALIAS);
                appendCosmosMemberPath(arrayAccessor, targetClass, arrayProp, namingPolicy, false, true);

                return new IllegalArgumentException("Cannot select '" + selection + "': " + reason
                        + "projection would silently yield no value. Select the array itself with the bracket accessor, " + arrayAccessor
                        + ", and read the members from its elements");
            }

            // WHY the member as the element has it: the example named it as the user wrote the property (t.zipCode), which under
            // SNAKE_CASE or with a @Column name is not the stored member (t.zip_code), so the suggested query matched nothing either.
            // It is named by the code that names every other path; a rest that is no property path of the element class stays as
            // written.
            // WHY one sub-query per array: when the rest ran through another collection or array (homes.phones.areaCode), the
            // example tested t.phones.area_code, a path through an array again, which matches nothing just as the rejected
            // condition would. Each further array is iterated by a nested EXISTS sub-query of its own.
            final StringBuilder example = new StringBuilder(96).append("SELECT VALUE 1 FROM t IN ").append(arrayPath).append(" WHERE ");
            Class<?> elementClass = arrayElementClass(targetClass, arrayProp);
            String rest = propPath.substring(arrayEnd + 1);
            String iterator = "t";
            int depth = 1;

            while (true) {
                final StringBuilder member = new StringBuilder(rest.length() + 8).append(iterator);
                final int nextArrayEnd = appendCosmosMemberPath(member, elementClass, rest, namingPolicy, true);

                if (nextArrayEnd < 0) {
                    example.append(nextArrayEnd == PATH_COMPLETE ? member : iterator + "." + rest).append(" = ?");
                    break;
                }

                elementClass = arrayElementClass(elementClass, rest.substring(0, nextArrayEnd));
                rest = rest.substring(nextArrayEnd + 1);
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

        /**
         * The element class of the collection or array that {@code arrayProp}, a path of {@code rootClass} through bean properties,
         * ends at, or {@code null} if it does not resolve to one.
         */
        private static Class<?> arrayElementClass(final Class<?> rootClass, final String arrayProp) {
            Class<?> beanClass = rootClass;
            int start = 0;

            while (beanClass != null && !Map.class.isAssignableFrom(beanClass) && Beans.isBeanClass(beanClass)) {
                final int dotIndex = arrayProp.indexOf('.', start);
                final PropInfo propInfo = ParserUtil.getBeanInfo(beanClass)
                        .getPropInfo(arrayProp.substring(start, dotIndex < 0 ? arrayProp.length() : dotIndex));

                if (propInfo == null) {
                    return null;
                }

                if (dotIndex < 0) {
                    return propInfo.type.isCollection() ? propInfo.type.elementType().javaType() : propInfo.clazz.getComponentType();
                }

                beanClass = propInfo.clazz;
                start = dotIndex + 1;
            }

            return null;
        }
    }
}
