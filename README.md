# abacus-da

[![Maven Central](https://img.shields.io/maven-central/v/com.landawn.abacus/abacus-da-all.svg)](https://central.sonatype.com/artifact/com.landawn.abacus/abacus-da-all/2.9.3)
[![Javadocs](https://img.shields.io/badge/javadoc-2.9.3-brightgreen.svg)](https://www.javadoc.io/doc/com.landawn.abacus/abacus-da-all/2.9.3/index.html)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](./LICENSE.txt)

**abacus-da** is a Java data-access toolkit for MongoDB, Cassandra, DynamoDB, HBase,
Azure Cosmos DB, Google BigQuery, and Neo4j OGM. It wraps native clients with
conveniences for entity mapping, CRUD, parameterized queries, tabular results,
and streams, while retaining access to native request and response types.

The integrations share conventions, but their query syntax, keys, transactions,
consistency, pagination, and async behavior remain backend-specific. The wrappers
do not automatically provision databases or migrate schemas.

## Contents

- [Integrations and artifacts](#integrations-and-artifacts)
- [Installation](#installation)
- [Core API conventions](#core-api-conventions)
- [MongoDB](#mongodb)
- [Cassandra](#cassandra)
- [CQL builder reference](#cql-builder-reference)
- [DynamoDB](#dynamodb)
- [HBase](#hbase)
- [Azure Cosmos DB](#azure-cosmos-db)
- [Google BigQuery](#google-bigquery)
- [Neo4j](#neo4j)
- [Async and reactive reference](#async-and-reactive-reference)
- [Resource management and operational guidance](#resource-management-and-operational-guidance)
- [Troubleshooting](#troubleshooting)
- [Building and testing](#building-and-testing)
- [Documentation and related projects](#documentation-and-related-projects)
- [License](#license)

## Integrations and artifacts

All artifacts use group ID `com.landawn.abacus`. Packages in this table are
relative to `com.landawn.abacus.da`.

| Integration | Artifact | Package and entry points |
| --- | --- | --- |
| MongoDB synchronous | `abacus-da-mongodb` | `mongodb.MongoDB`, `MongoCollectionExecutor`, `MongoCollectionMapper<T>` |
| MongoDB reactive | `abacus-da-mongodb` | `mongodb.reactivestreams.MongoDB`, `MongoCollectionExecutor`, `MongoCollectionMapper<T>` |
| Cassandra driver 4 | `abacus-da-cassandra` | `cassandra.CassandraExecutor`, `CqlBuilder`, `CqlMapper`, `ParsedCql`, `ResultSets` |
| Cassandra driver 3 | `abacus-da-cassandra` | `cassandra.v3.CassandraExecutor` |
| DynamoDB AWS SDK v2 | `abacus-da-aws` | `aws.dynamodb.v2.DynamoDBExecutor`, `AsyncDynamoDBExecutor` |
| DynamoDB AWS SDK v1 | `abacus-da-aws` | `aws.dynamodb.DynamoDBExecutor`, `AsyncDynamoDBExecutor` |
| HBase 2.x | `abacus-da-hbase` | `hbase.HBaseExecutor`, `AnyGet`, `AnyPut`, `AnyScan`, other `Any*` wrappers |
| Azure Cosmos DB | `abacus-da-azure` | `azure.CosmosContainerExecutor` |
| Google BigQuery | `abacus-da-gcp` | `gcp.BigQueryExecutor` |
| Neo4j OGM | `abacus-da-all` | `neo4j.Neo4jExecutor` |

Use `abacus-da-all` for all implementation classes, or choose individual backend
artifacts. Avoid combining `abacus-da-all` with individual artifacts because they
contain duplicate classes. If you use multiple individual artifacts on one
classpath, keep them at the same version so their shared mapping classes agree.

Elasticsearch, Solr, Lucene, Hadoop/HDFS, Spark, Blink, S3, and RDS classes in this
checkout are **package-private placeholders with no usable public API**. Their
presence in the source does not provide integrations for those services. There
is no separate Neo4j artifact in this reactor.

## Installation

### Requirements and dependency ownership

Use **JDK 21 or later**. Configure the backend, schema, credentials, region or
datacenter, and networking separately.

The integration modules declare `abacus-common`, `abacus-query`, and vendor SDKs
with **provided** scope. Include the libraries you use on the application's
compile and runtime classpaths, even with the all-in-one artifact.

The installation examples use adapter version `2.9.3` and its matching libraries.
For changes in this checkout, use the locally built adapter and the core versions
in the [driver dependency reference](#driver-dependency-reference).
For synchronous MongoDB, set the compiler release to 21 and add the following
dependencies to your application's Maven `<dependencies>` element.

```xml
<dependency>
    <groupId>com.landawn.abacus</groupId>
    <artifactId>abacus-da-mongodb</artifactId>
    <version>2.9.3</version>
</dependency>
<dependency>
    <groupId>com.landawn.abacus</groupId>
    <artifactId>abacus-common</artifactId>
    <version>8.3.3</version>
</dependency>
<dependency>
    <groupId>com.landawn.abacus</groupId>
    <artifactId>abacus-query</artifactId>
    <version>4.9.8</version>
</dependency>
<dependency>
    <groupId>org.mongodb</groupId>
    <artifactId>mongodb-driver-sync</artifactId>
    <version>5.14.0</version>
</dependency>
```

The equivalent Gradle Kotlin DSL build uses the same four dependencies.

```kotlin
java {
    toolchain {
        languageVersion.set(JavaLanguageVersion.of(21))
    }
}

dependencies {
    implementation("com.landawn.abacus:abacus-da-mongodb:2.9.3")
    implementation("com.landawn.abacus:abacus-common:8.3.3")
    implementation("com.landawn.abacus:abacus-query:4.9.8")
    implementation("org.mongodb:mongodb-driver-sync:5.14.0")
}
```

### Driver dependency reference

For this checkout, use `com.landawn.abacus:abacus-common:8.3.6` and
`com.landawn.abacus:abacus-query:4.10.1`. Include the driver for the adapter
you use. The versions below come from the [parent POM](./pom.xml).

| API | Additional Maven coordinates (`groupId:artifactId:version`) |
| --- | --- |
| MongoDB sync | `org.mongodb:mongodb-driver-sync:5.14.0` |
| MongoDB reactive | `org.mongodb:mongodb-driver-reactivestreams:5.14.0`, `io.projectreactor:reactor-core:3.8.8` |
| Cassandra driver 4 | `org.apache.cassandra:java-driver-core:4.19.4` |
| Cassandra driver 3 | `com.datastax.cassandra:cassandra-driver-core:3.11.5`, `com.datastax.cassandra:cassandra-driver-mapping:3.11.5`, `com.codahale.metrics:metrics-core:3.0.2` |
| DynamoDB SDK v2 | `software.amazon.awssdk:dynamodb:2.57.8` |
| DynamoDB SDK v1 | `com.amazonaws:aws-java-sdk-dynamodb:1.12.797` |
| HBase | `org.apache.hbase:hbase-client:2.6.7`, `org.apache.hbase:hbase-common:2.6.7` |
| Cosmos DB | `com.azure:azure-cosmos:4.83.0` |
| BigQuery | `com.google.cloud:google-cloud-bigquery:2.74.0` |
| Neo4j | `org.neo4j:neo4j-ogm-core:5.0.11`, plus the OGM transport implementation for your connection |

Cassandra 4 uses Apache Cassandra artifact coordinates but retains Java packages
under `com.datastax.oss.driver.api`. The driver-3 adapter requires the legacy API.
HBase 3 removes public APIs used by this adapter. Use the HBase 2 baseline.
The BigQuery adapter uses Guava's `AtomicDouble` in numeric conversions.
Keep the driver's Guava dependency on your classpath. This build uses
`com.google.guava:guava:33.7.2-jre`.

`CqlMapper` XML persistence also needs Jakarta XML Binding at runtime; the build
uses `jakarta.xml.bind:jakarta.xml.bind-api:4.0.5` in its tests. Consult the
[parent POM](./pom.xml) and module POMs for complete dependency/scope definitions.

## Core API conventions

### Result shapes

These are recurring conventions, not a promise that every executor exposes
every method or uses the same argument order.

| Result shape | Typical methods | Use |
| --- | --- | --- |
| Optional entity | `get`, `findFirst`, Neo4j `findOnly` | Represent an absent result explicitly |
| Nullable entity | `gett`, DynamoDB `getItem`, Neo4j `load` | Handle `null` when nothing matches |
| Materialized rows | `list`, Neo4j `loadAll` | A bounded result fits in memory |
| Tabular data | `query`, static `extractData` | Work with an abacus `Dataset` |
| Row traversal | `stream`, HBase/DynamoDB `scan` | Consume results without collecting every row |
| Scalar | `queryForSingleValue`, `queryForSingleNonNull`, backend-specific `queryForInt`, etc. | Read a selected value |
| Native result | `execute`, native request overloads | Retain backend metadata and controls |

Cassandra's unique-result reads can throw `DuplicateResultException`; use
`findFirst` when accepting the first row is intentional. HBase's raw `get`
returns an HBase `Result`, whose empty state is checked with `isEmpty()`.

### Imports and mapping

Many return types belong to abacus-common:

```java
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.ContinuableFuture;
import com.landawn.abacus.util.stream.Stream;
import com.landawn.abacus.util.u.Nullable;
import com.landawn.abacus.util.u.Optional;
```

These `Stream` and `Optional` types differ from their `java.util` counterparts.
`Nullable<T>` can distinguish an absent result from a present null value;
`queryForSingleNonNull` collapses null into an empty optional. Check the selected
overload's contract when nulls and multiple results matter.

MongoDB filters use `com.mongodb.client.model.Filters`; CQL/generated SQL
conditions use `com.landawn.abacus.query.Filters`. Avoid conflicting imports.

Start entity mapping with ordinary Java beans having a no-argument constructor
and getters/setters. Use explicit table, property, and key metadata. Abacus
annotations include `com.landawn.abacus.annotation.Table`, `Id`, and `Column`
where supported. Neo4j uses OGM metadata; Cosmos DB uses Azure SDK serialization.

Generated Cassandra and BigQuery statements default to snake-case naming.
DynamoDB v2's mapper defaults to camel case. MongoDB recommends a Java `id`
property for BSON `_id`. HBase also needs column-family mapping. A single bean
definition does not necessarily have identical storage semantics across backends.

When mapping rows to beans, Cassandra, DynamoDB, BigQuery and MongoDB look for a
direct property or alias before following a dotted name such as `orders.city`.
Avoid ambiguous names. For example, `team.name` on a `Team` bean can be a
class-qualified reference to its own `name` property. Give the nested column a
distinct alias when both interpretations are possible.

For typed JSON, declare both map arguments, for example `Map<String, Number>`.
The type factory cannot represent a one-argument map subclass such as
`ByName<Number>` when `ByName<V> extends LinkedHashMap<String, V>`. A direct
declaration can fail. An inherited declaration inside a container can leave
that position untyped, so a decimal can lose digits. A concrete subclass
with fixed key and value types also works.

Use `BigDecimal` for a fixed decimal type. A declared `Number` can yield a
`BigDecimal` when a `Double` would lose precision. Distinct map keys must
remain distinct after conversion. For example, the names `"1"` and `"01"`
cannot both serve as keys in a `Map<Long, String>`.

A path through a collection updates its current first member. Use a list when
several columns must update the same member of a collection that already
contains multiple elements. Updating a set or priority queue can change which
member comes first. For a priority queue the mapper selects its current head.

Examples below are independent. Unless a complete class is shown, place imports
at file level and executable statements inside a method. Handle or declare checked
exceptions such as I/O and future-wait failures. Named prerequisites are supplied
by the application or preceding example.

## MongoDB

Source: [MongoDB](./abacus-da-all/src/main/java/com/landawn/abacus/da/mongodb/MongoDB.java),
[MongoCollectionExecutor](./abacus-da-all/src/main/java/com/landawn/abacus/da/mongodb/MongoCollectionExecutor.java),
[MongoCollectionMapper](./abacus-da-all/src/main/java/com/landawn/abacus/da/mongodb/MongoCollectionMapper.java).

### Connect and perform CRUD

Run MongoDB at `localhost:27017`. This example writes to `myapp.users`.
The application owns the client.

```java
import java.util.List;
import org.bson.Document;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;
import com.landawn.abacus.da.mongodb.MongoDB;
import com.landawn.abacus.da.mongodb.MongoCollectionExecutor;
import com.landawn.abacus.util.stream.Stream;

try (MongoClient client = MongoClients.create("mongodb://localhost:27017")) {
    MongoDB database = new MongoDB(client.getDatabase("myapp"));
    MongoCollectionExecutor users = database.collectionExecutor("users");

    var inserted = users.insertOne(new Document("name", "Alice").append("age", 30));
    var identity = Filters.eq("_id", inserted.getInsertedId());
    List<Document> adults = users.list(Filters.gte("age", 18));

    users.updateOne(identity, Updates.set("age", 31));
    try (Stream<Document> rows = users.stream(Filters.gte("age", 18))) {
        rows.forEach(System.out::println);
    }

    users.deleteOne(identity);
}
```

The `get(String)`/`gett(String)` convenience overloads expect a hexadecimal
ObjectId string. For string-valued IDs, use `Filters.eq("_id", yourId)` with
`findFirst` or another filter-based method.

### Typed reads and aggregation

Use `database.collectionMapper("users", User.class)` for a reusable typed mapper,
or `users.list(filter, User.class)` for an individual typed read. The bean must
match the stored document. Read overloads accept selected property names or BSON
projections, filters, sorting, offsets, and counts. Use stable sorting for paging.

For a bean with a `String` or `ObjectId` identifier, use a scalar `_id`.
A string identifier in stored JSON keeps the spelling of a bare number,
including trailing zeros. In an embedded document, an explicit field for
the ID takes precedence over `_id`, even if that field is null. To retain
a structured `_id`, read the row as a `Document` or a map.

The mapper uses a property's generic arguments when reading a BSON array or
stored JSON text. For example, if `Group<T>` defines an inner class
`Items extends ArrayList<T>`, a property declared as `Group<Long>.Items`
receives `Long` elements. Keep the enclosing type parameter when declaring
the property. The same rule applies to a dotted field such as `invoice.items`.

Within the client lifetime above, aggregate using native MongoDB builders:

```java
import java.util.List;
import org.bson.Document;
import com.mongodb.client.model.Accumulators;
import com.mongodb.client.model.Aggregates;
import com.mongodb.client.model.Sorts;
import com.landawn.abacus.util.stream.Stream;

try (Stream<Document> summary = users.aggregate(List.of(
        Aggregates.group("$department", Accumulators.sum("count", 1)),
        Aggregates.sort(Sorts.descending("count"))))) {
    summary.forEach(System.out::println);
}
```

| Operation | API families |
| --- | --- |
| Reads | `exists`, `count`, `estimatedDocumentCount`, `get`/`gett`, `findFirst`, `list`, `query`, `stream` |
| Writes | `insertOne`, `insertMany`, `updateOne`, `updateMany`, `replaceOne`, `deleteOne`, `deleteMany` |
| Bulk | `bulkInsert`, `bulkWrite` with driver `WriteModel` and `BulkWriteOptions` |
| Read and modify | `findOneAndUpdate`, `findOneAndReplace`, `findOneAndDelete` |
| Aggregation/observation | `aggregate`, `distinct`, `groupBy`, `watch` |
| Native access | `database.db()`, `database.collection(...)`, `users.coll()` |

The `MongoDB` wrapper installs its own codec registry, replacing the supplied
database's registry. Custom codecs configured on the original client/database
are not automatically preserved.

When reading a document, the mapper checks collection elements, map keys and
values, and wrapper contents against their declared types. A number in a
`List<CharSequence>` becomes text. For a nested abstract bean, provide a
builder or declare a concrete implementation. Use `Document` or `Object`
to keep an embedded document as supplied.

### Reactive MongoDB

Use the separate `mongodb.reactivestreams` package and reactive driver.
Methods return Reactor `Mono`/`Flux` implementing Reactive Streams `Publisher`;
in particular, `list` returns a `Flux<T>`, not a materialized Java list.

```java
import org.bson.Document;
import reactor.core.publisher.Mono;
import com.mongodb.client.model.Filters;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import com.landawn.abacus.da.mongodb.reactivestreams.MongoDB;

MongoClient client = MongoClients.create("mongodb://localhost:27017");
MongoDB database = new MongoDB(client.getDatabase("myapp"));
Mono<Long> adultCount = database.collectionExecutor("users")
        .list(Filters.gte("age", 18), Document.class)
        .count();
// Compose/return adultCount, or subscribe with error handling.
// Close client at application shutdown, after subscriptions finish.
```

Creating a publisher does not consume results. Keep the client alive through
completion/cancellation. The synchronous executor's `async()` facade instead
schedules blocking driver calls on worker threads.

## Cassandra

Source: [CassandraExecutor](./abacus-da-all/src/main/java/com/landawn/abacus/da/cassandra/CassandraExecutor.java),
[CassandraExecutorBase](./abacus-da-all/src/main/java/com/landawn/abacus/da/cassandra/CassandraExecutorBase.java).

### Schema and entity

The example assumes a local instance with datacenter `datacenter1` and this schema:

```sql
CREATE KEYSPACE IF NOT EXISTS myapp
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

CREATE TABLE IF NOT EXISTS myapp.users (
    id text PRIMARY KEY,
    name text,
    email text
);
```

This replication configuration is for a single-node local example. Match your
actual deployment's topology when configuring a production keyspace.

```java
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.Table;

@Table(name = "users")
public class User {
    @Id
    private String id;
    private String name;
    private String email;

    public User() { }

    public User(String id, String name, String email) {
        this.id = id;
        this.name = name;
        this.email = email;
    }

    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    public String getEmail() { return email; }
    public void setEmail(String email) { this.email = email; }
}
```

### Connect, bind values, and read

```java
import java.net.InetSocketAddress;
import java.util.List;
import com.datastax.oss.driver.api.core.CqlSession;
import com.landawn.abacus.da.cassandra.CassandraExecutor;
import com.landawn.abacus.util.stream.Stream;
import com.landawn.abacus.util.u.Optional;

CqlSession session = CqlSession.builder()
        .addContactPoint(new InetSocketAddress("127.0.0.1", 9042))
        .withLocalDatacenter("datacenter1")
        .withKeyspace("myapp")
        .build();

try (CassandraExecutor db = new CassandraExecutor(session)) {
    db.insert(new User("u-1", "Alice", "alice@example.com"));
    Optional<User> found = db.get(User.class, "u-1");

    List<User> rows = db.list(User.class,
            "SELECT id, name, email FROM users WHERE id = ?", "u-1");

    db.execute("UPDATE users SET email = :email WHERE id = :id",
            java.util.Map.<String, Object>of("email", "new@example.com", "id", "u-1"));

    try (Stream<User> stream = db.stream(User.class,
            "SELECT id, name, email FROM users LIMIT 100")) {
        stream.forEach(user -> System.out.println(user.getName()));
    }

    db.delete(User.class, "u-1");
}
```

Bind data values with positional or named markers such as `?` or `:id`.
Use one style per statement and supply each required value. Keep identifiers
and raw CQL fragments under application control.

Both drivers support mixed collections when each element has a compatible
conversion. For example, a list of addresses can include a native UDT and a
map of its field names to values. A codec that accepts the entire collection
takes precedence. Otherwise, each value needs a matching codec or a supported
conversion. Converting a list or set to a map, or the reverse, requires a
codec for that conversion. A codec can write a null column or UDT field.
Collection elements, map keys and map values must each produce a non-null
encoding. Binding rejects distinct keys that convert to the same key. Equal
set members produce a single entry.

### CRUD and driver controls

| Need | API |
| --- | --- |
| Key lookup | `get(Class, ids...)`, `gett(Class, ids...)`, `exists(Class, ids...)` |
| Entity writes | `insert(entity)`, `update(entity)`, `delete(entity)` |
| Selected-property update | `update(entity, propNamesToUpdate)` |
| Conditions | Overloads accepting abacus-query `Condition` |
| Batches | `batchInsert`/`batchUpdate` with driver batch type; `batchDelete` for entity collections |
| Queries | `findFirst`, `list`, `query`, `stream`, scalar query methods |
| Native controls | `execute(Statement<?>)`, `session()`, constructor `StatementSettings` |
| Conversion | Static `toEntity`, `toMap`, `toList`, `extractData`; `ResultSets` helpers |
| Query/naming configuration | Constructor overloads with `CqlMapper` and `NamingPolicy` |

Annotate primary-key properties with `@Id` so generated updates and deletes can
identify the row. Composite keys must match the schema. `registerKeys` is a
deprecated alternative. Use `@Column` to override the stored name. The default
`NamingPolicy.SNAKE_CASE` maps `firstName` to `first_name` in generated statements.

For a scalar key, `db.get(User.class, java.util.Map.of("id", "u-1"))` has the
same effect as `db.get(User.class, "u-1")`. For composite keys, pass values in
key order or supply one map containing every key property exactly once. Omit
non-key entries. A map passed for a single map-valued or UDT key is the entire
value. The same rules apply to `gett`, `exists`, `delete` and the async API.

Cassandra still enforces partition/clustering key, index, ordering, and filtering
rules. Wrapping an arbitrary non-key query does not make it valid or efficient.
Use driver paging state for page navigation. Lists materialize results; streams
can fetch additional pages while being consumed.

For driver 3, import `com.landawn.abacus.da.cassandra.v3.CassandraExecutor` and
supply a `com.datastax.driver.core.Session`. Do not mix driver generations'
sessions, rows, or statements. Closing an executor closes its wrapped session;
assign one lifecycle owner if sessions are shared.

## CQL builder reference

Source: [CqlBuilder](./abacus-da-all/src/main/java/com/landawn/abacus/da/cassandra/CqlBuilder.java),
[ParsedCql](./abacus-da-all/src/main/java/com/landawn/abacus/da/cassandra/ParsedCql.java),
[CqlMapper](./abacus-da-all/src/main/java/com/landawn/abacus/da/cassandra/CqlMapper.java).

`CqlBuilder.Dsl` provides immutable factories. Each statement call creates a
mutable builder. Complete it once with `build()` to obtain text and parameters
and release internal resources. With `db` and `User` from the Cassandra example:

```java
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.PSC;
import java.util.List;
import com.landawn.abacus.query.Filters;

var statement = PSC.select("id", "name", "email")
        .from("users")
        .where(Filters.eq("id", "u-1"))
        .build();

System.out.println(statement.query());
// SELECT id, name, email FROM users WHERE id = ?

List<User> users = db.list(User.class,
        statement.query(), statement.parameters().toArray());
```

Pass both the generated query and parameters to execution.

| Parameter style | Preserve names | snake_case | SCREAMING_SNAKE_CASE | camelCase |
| --- | --- | --- | --- | --- |
| Positional `?` | `PSB` | `PSC` | `PAC` | `PLC` |
| Named `:name` | `NSB` | `NSC` | `NAC` | `NLC` |

Raw literal factories `SCCB`, `ACCB`, and `LCCB` are deprecated. Prefer
parameterized factories for application data.

| Capability | Methods |
| --- | --- |
| Statements | `select`, `selectFrom`, `insert`, `update`, `deleteFrom` |
| Conditions/projection | `where`, `set`, `orderBy`, `groupBy`, `limit` |
| Expiration/write time | `usingTTL(seconds)`, `usingTimestamp(timestamp)` |
| Conditional writes | `ifNotExists`, `ifExists`, `onlyIf` |
| Filtering | `allowFiltering`, rendered after other supported clauses |
| Completion | `build()`; `apply`/`accept` also finalize the builder |

Builders are single-use and require exclusive access. Share the DSL constants
when building multiple statements. Identifiers follow the chosen naming policy.
Explicit table strings keep their spelling except for reserved-keyword quoting.
Explicitly quoted CQL identifiers remain case-sensitive.
Specify each stored column once in an insert, assignment list or column
deletion. For example, unquoted `Name` and `name` refer to the same CQL column.
Use primary key properties to identify the row and omit them from assignments
and column deletions. When you pass a different bean to `set`, its property
names apply only to that assignment list. Later conditions use the class
passed to `update`, or the first bean mapping supplied by `set` if the
update has no mapping of its own.

An entity projection normally aliases a stored column to its Java name.
If the alias would hide a different column, the builder keeps the column name.
Supply explicit aliases to choose your own result names.

SQL-only features such as offsets, `HAVING`, unions, and `FOR UPDATE` are rejected.
Some inherited methods can still render syntax Cassandra rejects, such as joins.
Successful construction does not validate the server schema. Use `limit(count)`
and driver paging state rather than SQL offsets.

`ParsedCql` parses markers and exposes parameterized CQL and parameter names.
`CqlMapper` manages reusable named query definitions, including XML load/save.
These utilities prepare queries; they do not execute them or create schema.

## DynamoDB

Source: [SDK v2 executor](./abacus-da-all/src/main/java/com/landawn/abacus/da/aws/dynamodb/v2/DynamoDBExecutor.java),
[SDK v1 executor](./abacus-da-all/src/main/java/com/landawn/abacus/da/aws/dynamodb/DynamoDBExecutor.java).

### AWS SDK v2 example

Create `Users` with string partition key `id`. Configure credentials through
the SDK credential provider chain and select the table's region. For DynamoDB
Local, configure an endpoint override and local credentials separately.

```java
import java.util.List;
import java.util.Map;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.QueryRequest;
import com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor;

DynamoDbClient client = DynamoDbClient.builder().region(Region.US_WEST_2).build();
try (DynamoDBExecutor db = new DynamoDBExecutor(client)) {
    db.putItem("Users", DynamoDBExecutor.asItem(
            "id", "u-1", "name", "Alice", "email", "alice@example.com"));

    Map<String, Object> user = db.getItem("Users", DynamoDBExecutor.asKey("id", "u-1"));

    QueryRequest request = QueryRequest.builder()
            .tableName("Users")
            .keyConditionExpression("#id = :id")
            .expressionAttributeNames(Map.of("#id", "id"))
            .expressionAttributeValues(DynamoDBExecutor.asItem(":id", "u-1"))
            .build();
    List<Map<String, Object>> matches = db.list(request);

    db.deleteItem("Users", DynamoDBExecutor.asKey("id", "u-1"));
}
```

`asKey`, `asItem`, `toAttributeValue`, `toItem`, `toMap`, and `toEntity` bridge
Java values and SDK attribute maps. Raw attribute names must match the schema.
A query needs a valid key condition; filtering does not replace a partition-key query.

### Typed mapper

The v2 mapper uses abacus/JPA table and ID metadata. Use the `User` bean above with
`@Table(name = "Users")` instead of `@Table(name = "users")`, then within the executor lifetime:

```java
var mapper = db.mapper(User.class);
mapper.putItem(new User("u-1", "Alice", "alice@example.com"));
User found = mapper.getItem(new User("u-1", null, null));
```

Alternatively, `db.mapper(User.class, "Users", NamingPolicy.CAMEL_CASE)` supplies
the table explicitly (`NamingPolicy` is in `com.landawn.abacus.util`). The mapper
requires one or two ID properties; use `@Id`. A property named `id` is a fallback
when no ID is annotated. Select a naming policy that matches stored attribute names
and validate both partition/sort key mappings for composite keys.
When reading an attribute, an exact `@Column` mapping takes precedence over
a Java property name. Give every stored attribute a distinct name. The writer
rejects two properties that would overwrite each other.

### Pagination and batches

For v2 `list(QueryRequest)` and `query(QueryRequest)`, an empty `exclusiveStartKey`
enables automatic traversal of all pages. A nonempty start key makes those methods
materialize one page. Request `limit` is a page limit, **not a total result limit**
during automatic pagination. For manual paging, including the first page, use
`db.dynamoDBClient().query(request)` and retain its `lastEvaluatedKey`.

`stream(QueryRequest)` and `scan(ScanRequest)` expose row streams. Close them after
consumption and bound work deliberately; a scan can read a whole table. Empty
pages may still have continuation keys, so follow the key rather than interpreting
zero returned items as completion.

`batchWriteItem` returns the native response: inspect unprocessed items and arrange
appropriate retries. Use native request/response APIs when unprocessed keys,
consumed capacity, conditional outcomes, or other metadata are required.
A batch is not automatically a transaction or an all-or-nothing operation.

### Driver generations

| Concern | AWS SDK v1 | AWS SDK v2 |
| --- | --- | --- |
| Package | `aws.dynamodb` | `aws.dynamodb.v2` |
| Client | `AmazonDynamoDBClient` | `DynamoDbClient` |
| Requests | Mutable requests with `with...` methods | Immutable requests built with `.builder()` |
| Async entry | `db.async()` | `db.async(DynamoDbAsyncClient)` or `AsyncDynamoDBExecutor` |
| Future | `ContinuableFuture<T>` | `CompletableFuture<T>` |
| Execution | Worker-thread wrapper | AWS asynchronous client |

The v1 path includes AWS `DynamoDBMapper` integration and configuration. Do not
copy v1 request classes or mapping assumptions into v2. A v2 async client has its
own lifetime; closing the synchronous executor does not close that separate client.

## HBase

Source: [HBaseExecutor](./abacus-da-all/src/main/java/com/landawn/abacus/da/hbase/HBaseExecutor.java),
[ColumnFamily](./abacus-da-all/src/main/java/com/landawn/abacus/da/hbase/annotation/ColumnFamily.java).

Provide configuration, normally through `hbase-site.xml` on the classpath.
The example assumes a `users` table with an `info` column family.

```java
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.util.Bytes;
import com.landawn.abacus.da.hbase.AnyGet;
import com.landawn.abacus.da.hbase.AnyPut;
import com.landawn.abacus.da.hbase.AnyScan;
import com.landawn.abacus.da.hbase.HBaseExecutor;
import com.landawn.abacus.util.stream.Stream;

try (Connection connection = ConnectionFactory.createConnection(HBaseConfiguration.create());
     HBaseExecutor db = new HBaseExecutor(connection)) {
    db.put("users", AnyPut.of("u-1").addColumn("info", "name", "Alice"));

    Result row = db.get("users", AnyGet.of("u-1"));
    if (!row.isEmpty()) {
        System.out.println(Bytes.toString(row.getValue(Bytes.toBytes("info"), Bytes.toBytes("name"))));
    }

    try (Stream<Result> rows = db.scan("users",
            AnyScan.create().addColumn("info", "name").setLimit(100))) {
        rows.forEach(System.out::println);
    }
}
```

| Wrapper | Role |
| --- | --- |
| `AnyGet` | Row key and selected families/qualifiers |
| `AnyPut` | Cells to write, with optional timestamps |
| `AnyScan` | Row range, columns, filters, scan limits |
| `AnyDelete` | Row, family, or qualifier deletion |
| `AnyAppend` | Append cell values |
| `AnyIncrement` | Increment numeric values |
| `AnyRowMutations` | Group mutations for one row |

Native HBase `Get`, `Put`, `Scan`, and other requests are also accepted.
For entity mapping, use `@Table`, `@Id` for the row key, `@Column` for a qualifier,
and `com.landawn.abacus.da.hbase.annotation.ColumnFamily` for family selection.
A class-level family can be overridden on a property. `mapper(Class)` and its
table/naming-policy overload create typed `HBaseMapper` instances. See the
[HBase integration test](./abacus-da-all/src/test/java/com/landawn/abacus/da/hbase/HBaseExecutorIT.java)
for a complete mapped entity.

Choose a row key type that preserves every byte. To read a key with leading
zeros such as `0012`, use `String` or `byte[]`. A numeric property would change
the key on a later write. The mapper verifies the final key after applying
setters or a builder. When writing versions of a cell, supply a distinct
timestamp for every version.
Scan streams own scanner resources, so use try-with-resources, especially for
early termination. `async()` schedules synchronous work; a future holding a stream
does not eagerly consume that scan.

## Azure Cosmos DB

Source: [CosmosContainerExecutor](./abacus-da-all/src/main/java/com/landawn/abacus/da/azure/CosmosContainerExecutor.java).

Create the database and container through the SDK or your infrastructure tools.
This example assumes `myapp.users` with partition key path `/tenantId`, and
`COSMOS_ENDPOINT`/`COSMOS_KEY` environment variables.

```java
import java.util.Map;
import com.azure.cosmos.CosmosClient;
import com.azure.cosmos.CosmosClientBuilder;
import com.azure.cosmos.models.CosmosItemRequestOptions;
import com.azure.cosmos.models.CosmosQueryRequestOptions;
import com.azure.cosmos.models.PartitionKey;
import com.azure.cosmos.models.SqlParameter;
import com.azure.cosmos.models.SqlQuerySpec;
import com.landawn.abacus.da.azure.CosmosContainerExecutor;

try (CosmosClient client = new CosmosClientBuilder()
        .endpoint(System.getenv("COSMOS_ENDPOINT"))
        .key(System.getenv("COSMOS_KEY"))
        .buildClient()) {
    CosmosContainerExecutor users = new CosmosContainerExecutor(
            client.getDatabase("myapp").getContainer("users"));
    PartitionKey tenant = new PartitionKey("tenant-a");

    users.createItem(Map.of("id", "u-1", "tenantId", "tenant-a", "name", "Alice"),
            tenant, new CosmosItemRequestOptions());

    var found = users.get("u-1", tenant, Map.class);
    SqlQuerySpec query = new SqlQuerySpec("SELECT * FROM c WHERE c.name = @name",
            java.util.List.of(new SqlParameter("@name", "Alice")));
    CosmosQueryRequestOptions options = new CosmosQueryRequestOptions().setPartitionKey(tenant);
    users.queryItems(query, options, Map.class).forEach(System.out::println);

    users.deleteItem("u-1", tenant, new CosmosItemRequestOptions());
}
```

The partition key is part of item identity. A matching `id` with the wrong
partition key does not identify the intended item.

In generated conditions, a dotted path addresses a nested object. For an
array of objects, use an index or an `EXISTS` subquery. For example, when
`homes` contains addresses, `homes.city` cannot test each address. Use
`Filters.exists(Filters.subQuery("SELECT VALUE 1 FROM t IN c.homes WHERE t.city = ?", List.of("Paris")))`.
The check also applies when a collection subclass or a generic owner supplies
the address type. Use the document's stored field names in the subquery.

| Need | API |
| --- | --- |
| Create/overwrite | `createItem`, `upsertItem`, `replaceItem` |
| Partial update | `patchItem` with `CosmosPatchOperations` |
| Point read | `get`/`gett`, `readItem` returning `CosmosItemResponse<T>` |
| Multiple items | `readMany`, `readAllItems`, `streamAllItems` |
| SQL | `queryItems` returning `CosmosPagedIterable<T>`, `streamItems` returning abacus streams |
| Delete | `deleteItem`, `deleteAllItemsByPartitionKey` |
| Native access | `cosmosContainer()` |

Retain native responses for request charge, ETag, diagnostics, and session
metadata. Use request options for query controls and `SqlQuerySpec` for parameters.
`get`/`gett` translate not-found responses to empty optional/null; `readItem`
exposes SDK response/error behavior. This wrapper is synchronous, without `async()`.

## Google BigQuery

Source: [BigQueryExecutor](./abacus-da-all/src/main/java/com/landawn/abacus/da/gcp/BigQueryExecutor.java).

Configure credentials and project selection through the Google SDK. The example
uses an existing `my-project.my_dataset.users` table and the earlier `User` bean;
replace the table identifier with your own.

```java
import java.util.List;
import com.google.cloud.bigquery.BigQueryOptions;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.QueryParameterValue;
import com.landawn.abacus.da.gcp.BigQueryExecutor;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.stream.Stream;

BigQueryExecutor db = new BigQueryExecutor(BigQueryOptions.getDefaultInstance().getService());
String sql = "SELECT id, name, email FROM `my-project.my_dataset.users` WHERE id = ?";
List<User> users = db.list(User.class, sql, "u-1");
Dataset table = db.query(User.class, sql, "u-1");

QueryJobConfiguration config = QueryJobConfiguration.newBuilder(
        "SELECT id, name, email FROM `my-project.my_dataset.users` WHERE id = @id")
        .setUseLegacySql(false)
        .addNamedParameter("id", QueryParameterValue.string("u-1"))
        .build();
try (Stream<User> rows = db.stream(User.class, config)) {
    rows.forEach(user -> System.out.println(user.getName()));
}
```

`execute(sql, parameters...)` binds positional `?` values and waits for a query
job. Use `QueryJobConfiguration` with `stream`, or the native `bigQuery()` service,
for named parameters and additional job controls. Streaming avoids collecting
every row into a Java list; query submission/completion still blocks.

| Need | API |
| --- | --- |
| Parameterized SQL | `execute(String, Object...)` returning `TableResult` |
| Typed reads | `list`, `stream`, `query`, scalar query methods |
| Generated entity DML | `insert`, `update`, `delete` |
| Conditions | Overloads accepting abacus-query `Condition` |
| Existing result conversion | Static `toEntity`, `toMap`, `toList`, `extractData` |
| Native access | `bigQuery()` |

Generated entity operations submit SQL DML jobs. Configure the table, naming
policy and key properties for updates and deletes. Use explicit `@Table`
metadata for fully qualified table names.

Bind SQL NULL with a typed value such as `QueryParameterValue.string(null)`.
Untyped null parameters are rejected. To bind a BigQuery DATE, use
`java.sql.Date` or an explicitly typed DATE parameter. A raw Java
`LocalDate` binds as a string.

For repeated results, declare an element type such as `List<Instant>` or
`Iterable<ByteBuffer>` so the mapper can decode `TIMESTAMP` or `BYTES` cells.
For a single `STRUCT`, choose a bean, collection, map, array or client record.
When constructing a repeated record by hand, a map may omit fields. Use
schema field names or keys that uniquely identify the fields to decode.
A positional row must supply exactly one value per field in schema order.
You can mix these rows with client records, including inside value wrappers.
The mapper reads a single-use iterable once and reports invalid manual
records by field and index, such as `rows[2]`.

A hand-built scalar cell can also hold an object array or iterable. For
example, a property of type `List<Optional<Long>>` receives a number in
each nonempty optional, even when the input wraps a client cell. A raw
`Object` slot can keep a reference unchanged. The mapper rejects cycles
it encounters when converting nested values, hashing map keys or comparing
members of a set or a bidirectional map.

A text property marked `@JsonXmlField(isJsonRawValue = true)` keeps supplied
JSON text. An absent wrapper becomes null. A Java enum such as `GREEN` becomes
the JSON string `"GREEN"`. This applies to beans, records and datasets.

For a text target, the mapper encodes the remaining bytes in a `ByteBuffer` as
Base64 without moving its position. A `byte[]` containing `{1, 2}` gives `AQI=`
in a `BYTES` field and `[1, 2]` in a JSON field. Use the original field name
if converting it to a map key would make the field type ambiguous.

Supply a whole `INT64` number that fits the Java target and the signed 64-bit
range. This also applies to elements inside collections, maps, arrays and
wrapped properties. With two integer fields, `[1.0,2e1]` produces `[1,20]` and
`[1,2.5]` raises an exception. Use digits with an optional sign for quoted
integers. For a bean property with a number pattern, use text matching that
pattern. With `numberFormat = "0%"`, `"100%"` gives `1L` and `"25%"` cannot
supply a whole number. Numeric sequences mapped to `byte[]` must contain
whole values from -128 to 127. A BigQuery `BYTES` cell represents one
binary value.

When a Base64 string in a JSON column maps to `ByteBuffer`, the buffer starts
at position zero. This also applies to set members and map keys. In a JSON
column, `null` gives a missing buffer while `"null"` is valid Base64 and gives
a three-byte buffer. Use `String` to read the original JSON text.

If interrupted while waiting, `execute` restores the interrupt flag and propagates
a runtime exception. There is no executor `async()`; use native job APIs when
job-level control is needed.

## Neo4j

Source: [Neo4jExecutor](./abacus-da-all/src/main/java/com/landawn/abacus/da/neo4j/Neo4jExecutor.java).

This integration wraps an OGM `SessionFactory`. Add `abacus-da-all`, OGM core,
and an appropriate OGM transport. Configure your connection and the package
containing OGM-annotated entities. With an application-owned
`SessionFactory sessionFactory`:

```java
import java.util.Map;
import com.landawn.abacus.da.neo4j.Neo4jExecutor;
import com.landawn.abacus.util.stream.Stream;

Neo4jExecutor db = new Neo4jExecutor(sessionFactory);
try (Stream<Map<String, Object>> rows = db.stream(
        "MATCH (p:Person) WHERE p.name = $name RETURN p.name AS name",
        Map.of("name", "Alice"))) {
    rows.forEach(System.out::println);
}
```

Use `save`, `load`, `loadAll`, and `delete` for OGM entities. Load overloads
accept filters, sort order, pagination, and relationship depth. `findOnly` returns
a unique-result optional. Cypher streams support map and typed rows.

Use Java values in filters. The executor applies the mapped converter to a
whole property, including a byte array or a collection. For `IN`, pass a list
of candidate values. A one-item list remains a list. A converter set directly
on the filter takes precedence.
Custom filter functions can pass each complete candidate to their value
transformer. For a native point comparison, name the property that stores
the point. Multiple distance comparisons can share the same query.

A nested filter on a pet's `title` uses the pet's field mapping, even if the
owner also has a `title`. Supply the target type of each step. On a node, use
`OR` within one path. The direct field and a one-step path to it are equivalent.

For relationship entities, direct endpoints and one-step paths support
alternatives such as `to.name = 'a' OR (from.name = 'b' AND to.name = 'c')`
with the same node label. Use explicit Cypher if each alternative tests both
endpoints or if an `OR` involves a longer path or crosses between relationship
and endpoint properties. Also use explicit aliases for distinct deep paths
that end in the same field and label. See [Neo4jExecutor](abacus-da-all/src/main/java/com/landawn/abacus/da/neo4j/Neo4jExecutor.java)
for filter copying and OGM's other limits.

Neo4j materializes query rows before the borrowed session returns to the pool.
The stream traverses those rows in memory. Use pagination for large result sets.

For several operations in one transaction, use a session callback and explicitly
manage the OGM transaction:

```java
import org.neo4j.ogm.transaction.Transaction;

// personA and personB are application-defined OGM entities.
db.run(session -> {
    try (Transaction tx = session.beginTransaction()) {
        session.save(personA);
        session.save(personB);
        tx.commit();
    }
});
```

`run` and `call` are marked `@Beta`. Borrowed sessions are cleared and returned
to an internal pool after the callback. Do not retain the session or return lazy
work depending on it. Returned entities are detached from the cleared session.
Close the owning `SessionFactory` at shutdown. There is no executor `async()`.

## Async and reactive reference

| Integration | Entry point | Execution/result model |
| --- | --- | --- |
| MongoDB sync | `collectionExecutor.async()` | `ContinuableFuture`; synchronous driver calls on `AsyncExecutor` |
| MongoDB reactive | `mongodb.reactivestreams.MongoDB` | Reactor `Mono`/`Flux` over the reactive driver |
| Cassandra 4 | `executor.async()` | `ContinuableFuture` over driver async execution; preparation may block |
| Cassandra 3 | `executor.async()` | `ContinuableFuture` over the driver-3 async result API |
| DynamoDB v1 | `executor.async()` | `ContinuableFuture`; worker-thread facade |
| DynamoDB v2 | `executor.async(asyncClient)` | `CompletableFuture` with `DynamoDbAsyncClient` |
| HBase | `executor.async()` | `ContinuableFuture`; worker-thread facade |
| Cosmos DB, BigQuery, Neo4j | No executor `async()` | Synchronous wrappers; use native client facilities where needed |

While the synchronous MongoDB client remains active:

```java
import java.util.List;
import org.bson.Document;
import com.mongodb.client.model.Filters;
import com.landawn.abacus.util.ContinuableFuture;

ContinuableFuture<List<Document>> future = users.async().list(Filters.gte("age", 18));
List<Document> adults = future.get(); // Blocks this calling thread while waiting.
```

Use continuation/composition methods when the caller should continue working.
For DynamoDB v2, use standard `CompletableFuture` composition. Avoid blocking
waits on event-loop threads. Constructors accepting `AsyncExecutor` allow
application control over scheduling of blocking driver work.

A future of a stream does not mean later iteration is asynchronous. Cassandra
async streams can fetch later pages synchronously; mapping/page failures can
surface during consumption. Keep clients alive through future completion **and**
result consumption, and close returned streams.

Handle immediate validation/preparation failures as well as exceptional future
completion. An async name does not guarantee every stage runs off the caller thread.

## Resource management and operational guidance

### Ownership

| Object | Lifecycle rule |
| --- | --- |
| MongoDB wrappers | Close the application-owned `MongoClient` |
| Cassandra executor | `close()` closes the wrapped session |
| DynamoDB synchronous executor | `close()` shuts down/closes its wrapped v1/v2 client |
| DynamoDB v2 async executor | `close()` closes its own async client. Wait for outstanding futures first. |
| HBase executor | `close()` releases admin and connection. Close handles obtained with `getTable()` yourself. |
| Cosmos wrapper | Close the owning `CosmosClient` |
| BigQuery wrapper | Keep the SDK service available while submitting/consuming queries; no executor close method |
| Neo4j wrapper | Close the owning `SessionFactory`; obey callback session boundaries |
| Returned streams | Consume and close within the client/session lifetime |

Both synchronous Cassandra and DynamoDB driver generations, the SDK v2
`AsyncDynamoDBExecutor`, and `HBaseExecutor` implement `AutoCloseable`.
Use try-with-resources when the executor owns the client or session. The HBase
example registers its connection first so it is closed even if acquiring the
admin fails. Async facades that share their synchronous executor's resources
must finish their work before that executor closes.

Reuse native clients according to their SDK contracts. The short lifetimes in
examples demonstrate ownership; services commonly keep clients for the whole
application lifetime rather than creating one per request.

### Query size, consistency, and failures

- Select only required columns/attributes. Lists and `Dataset` results consume
  memory proportional to returned data. Use bounded queries or streams for large results.
- Distinguish page size from total result size. Retain continuation tokens or
  paging state for resumable reads and use stable ordering where supported.
- Configure credentials, pools, timeouts, retries, and consistency through native
  clients/request options. There is no cross-service transaction or consistency model.
- Bind user data through parameters or conditions. Allowlist dynamic identifiers,
  projections, and raw query fragments separately.
- Inspect native write responses for conditional outcomes, unprocessed work,
  and diagnostics. Before retrying a write, account for idempotency and the
  possibility that the earlier attempt succeeded.
- Preserve exception causes. Authentication, invalid queries, mapping failures,
  and transient service errors require different remedies.

## Troubleshooting

| Symptom | What to check |
| --- | --- |
| Class-file version/compiler release error | Use JDK 21+; check `java -version` and `mvn -version` |
| Missing abacus classes | Add `abacus-common` and `abacus-query`; provided dependencies are not supplied to consumers |
| Missing driver/Reactor/OGM classes | Add the dependencies for the selected API, including its transport where needed |
| `NoSuchMethodError` or incompatible requests | Check dependency convergence and driver generations against the POM baseline |
| `Optional`/`Stream` type mismatch | Import the abacus types returned by the method |
| Cassandra query rejected | Check schema, key restrictions, valid CQL, and bind values |
| Wrong generated table/column names | Check `@Table`, `@Column`, keys, and naming policy |
| MongoDB string ID parse failure | ObjectId convenience methods need hexadecimal IDs; use a filter for custom IDs |
| Custom MongoDB codec ignored | The wrapper replaces the supplied database codec registry |
| DynamoDB results exceed request `limit` | Auto-pagination treats it as a page limit; use native responses for manual paging |
| Cosmos item missing | Check both `id` and partition key; inspect `readItem` diagnostics |
| BigQuery null/temporal binding failure | Use a typed `QueryParameterValue` matching the SQL type |
| HBase mapping failure | Check family, qualifier, row key, and byte encoding |
| Reactive MongoDB does no work | Compose/subscribe and keep the client alive through completion |
| Async failure occurs during iteration | A completed future may hold a lazy stream; handle errors during consumption |
| Search/Spark/S3 helper cannot be imported | These are package-private placeholders in this checkout |

## Building and testing

This is a Maven reactor. Production source and tests live under `abacus-da-all`;
individual modules compile selected packages from the same source tree.

| Location | Contents |
| --- | --- |
| `pom.xml` | Version, Java baseline, dependency management, shared plugins |
| `abacus-da-all/src/main/java` | All implementation packages |
| `abacus-da-all/src/test/java` | Unit tests, mapping examples, integration tests |
| Backend module POMs | Package selection and dependencies |
| `docs/` | Supporting material and historical HTML previews |
| `TESTING.md` | Test commands, fixture requirements, organization |

Compile all modules from the repository root:

```shell
mvn -DskipTests compile
```

Install this checkout into your local Maven repository for applications to consume
(including source/Javadoc packaging; skip local artifact signing):

```shell
mvn -DskipTests -Dgpg.skip=true install
```

Run unit tests and generate coverage:

```shell
mvn -pl abacus-da-all clean test jacoco:report
```

Surefire runs `*Test.java`. Most cases use in-memory inputs or mocked clients.
Some also probe local MongoDB and DynamoDB Local and use temporary data when
available. See [TESTING.md](./TESTING.md) before running with local services.
Maven may need network access to resolve dependencies on a fresh machine.
Reports are in `abacus-da-all/target/surefire-reports`. Coverage is at
`abacus-da-all/target/site/jacoco/index.html`.

Select a fully qualified test name when driver generations share class names:

```shell
mvn -pl abacus-da-all "-Dtest=com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBMappingTest" test
```

Integration tests match `*IT` and run only with the `integration-tests` profile.
Prepare the disposable fixture in [TESTING.md](./TESTING.md), then select a suite:

```shell
mvn -pl abacus-da-all -Pintegration-tests "-Dit.test=DynamoDBExecutorIT" verify "-Dgpg.skip=true"
```

Integration suites can create/modify backend data. Omitting the selector runs all
integration suites. The testing guide also documents direct Failsafe invocation
without packaging or rerunning unit tests; include its `verify` goal so failures
fail the build.

## Documentation and related projects

- [Published Javadoc](https://www.javadoc.io/doc/com.landawn.abacus/abacus-da-all): select the version matching your dependency.
- [Implementation source](./abacus-da-all/src/main/java/com/landawn/abacus/da): detailed contracts, overloads, conversions, and examples for this checkout.
- [Tests and fixtures](./abacus-da-all/src/test/java/com/landawn/abacus/da): focused usage examples and backend contracts.
- [Testing guide](./TESTING.md) and [release history](./CHANGES.md).
- [Project wiki](https://github.com/landawn/abacus-da/wiki): supplementary material; compare older examples with your API version.
- [abacus-common](https://github.com/landawn/abacus-common): `Dataset`, streams, futures, mapping, and utilities.
- [abacus-query](https://github.com/landawn/abacus-query): query builders and conditions.
- [abacus-jdbc](https://github.com/landawn/abacus-jdbc): relational JDBC access.

## License

Licensed under the [Apache License 2.0](./LICENSE.txt).
