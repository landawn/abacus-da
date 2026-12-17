# Java adapter review, 15–16 December 2026

The second review found additional problems in key binding, property conversion and generated
queries. The clean JDK 21 build passed all **8,522 default tests**. Eight local integration suites
added **381 passes** and one emulator skip. Live HBase and Neo4j checks remain unverified.

- [Changes and regression tests](#what-changed) and [second review findings](#second-review)
- [Build, coverage and source index](#verification) and [local integration tests](#local-integration-tests)
- [Allocation measurements](#allocation-measurements), including the higher cost of nested JSON text in MongoDB
- [Compatibility and limits](#compatibility-and-limits) and [migration details](../CHANGES.md)

## Scope

The review started at `c0944cd`. All seven Maven modules use the production files in
[abacus-da-all/src/main/java](../abacus-da-all/src/main/java). Six driver-specific modules compile
subsets of that tree. Four agents reviewed the files by adapter and compared driver generations,
synchronous and asynchronous implementations, and shared code. A second pass went through the
local changes from the beginning, including new files and the tests for each change. It included
independent checks of the conversion, binding and query generation paths. In total the working
tree changes cover 67 production files and 163 test files, including 15 new production files
and 50 new test files.

All 52 original Java files defining classes or annotations changed. The 16 package descriptors were
reviewed and left unchanged. For the 11 package-private placeholders in AWS, Blink, Hadoop, search
and Spark, the changes only remove redundant documentation and empty constructors where Java
provides the same package-private constructor.

| Source group | Original files | Files after changes | Original lines | Lines after changes |
| --- | ---: | ---: | ---: | ---: |
| Shared | 1 | 9 | 928 | 5,226 |
| AWS | 10 | 10 | 22,163 | 19,464 |
| Azure | 2 | 2 | 7,775 | 7,160 |
| Cassandra | 12 | 16 | 34,699 | 33,337 |
| GCP | 2 | 2 | 5,474 | 6,582 |
| HBase | 16 | 16 | 21,415 | 19,872 |
| MongoDB | 10 | 11 | 37,533 | 35,938 |
| Neo4j | 2 | 4 | 3,723 | 4,321 |
| Blink, Hadoop, search and Spark | 13 | 13 | 364 | 292 |
| **Total** | **68** | **83** | **134,074** | **132,192** |

The counts include comments, Javadoc, package declarations and blank lines. The production tree
shrank by 1,882 lines. The test tree grew from 442 to 492 Java files. The 15 new production files
isolate container type resolution, row construction, numeric and JSON conversion, binary conversion,
dotted properties, wrapper traversal, Cassandra conversions and CQL scanning, MongoDB collection
operations and Neo4j filter mapping. The shared helpers are internal. Each smaller module compiles
and packages the helpers it uses.

## What changed

| Area | Example of the failure | Change and regression coverage |
| --- | --- | --- |
| Shared type conversion | `Amounts extends ArrayList<Number>` appeared as a list of untyped objects. Long decimals rounded and map subclasses could swap key and value types. | Resolve effective generic arguments through the class hierarchy. Keep unbound variables on the standard JSON path. See `ContainerTypesTest`, `TypedJsonTest` and `DynamoDBRecursiveJsonAllocationTest`. |
| Row construction | A driver could fill an immutable collection property but reject it as a row. Adding fields to a copy-on-write list repeatedly copied earlier values. | Build rows in mutable buffers, finish them once, and retain the existing constructor rules for custom codecs. Verify ordering, immutability and duplicate bidirectional values in `RowContainersTest` and driver tests. |
| Nested properties | A setter that copies its argument could receive an empty child, and updating an existing set member could leave it in the wrong hash bucket. | Populate new children before publishing them. Reindex sets and priority queues from the inside out, including after a throwing setter. See `DottedPathsTest`, `MongoDottedCollectionsTest` and `MongoDottedAliasTest`. |
| Cassandra | A quoted marker or a marker next to a collection delimiter could change the number of parameters. Interrupting a page fetch could start another request. A named ID map was bound directly to a UUID column. | Share the CQL scanner and reuse outstanding requests. Validate named keys in primary key order while preserving a map that is itself a key. Decode readable buffers before hashing collection members or map keys. See `CassandraExecutorBaseTest`, `CassandraContainersTest` and both `CassandraExecutorIT` suites. |
| DynamoDB | Iteration-only SDK lists cannot provide a size or a second iterator. Two Java properties could write the same attribute. | Consume input and result pages incrementally. Validate mapped names before dispatch. See `DynamoDBPagedInputTest`, `DynamoDBQueryWindowTest` and `DynamoDBAttributeNameTest`. |
| BigQuery | Repeated records and binary STRUCT fields could lose their declared types. A converted map key could replace another key. | Decode the field using the schema and the actual destination type. Reject key collisions and report the original column name if a map rejects a value. See `BigQueryInheritedContainerTest` and `BigQueryNumberMappingTest`. |
| Cosmos DB | Queries could reorder parameters near `IS`, reuse projection names, or silently miss a field in a generic bean or collection. | Preserve bound values and literal text. Reject invalid projections and blank input. Resolve stored field names and inherited element types in `CosmosContainerExecutorConsistencyTest` and `CosmosContainerExecutorIT`. |
| HBase | Reversing a prefix scan could select the wrong interval. Naming aliases could lose newer cells or versions. | Compute prefix bounds in either call order and merge aliased versions by timestamp. Reuse family metadata and allocate version state on demand. See `HBaseColumnAliasTest`, `HBaseContainerTypeTest` and the mutation and scan tests. |
| MongoDB | Projection rules differed between APIs. Cursor cleanup could mask a failure, and typed values in BSON strings could lose digits. | Share projection handling and give each subscription separate state. Preserve original failures, typed JSON values and generic builder arguments. See `MongoProjectionBoundaryTest`, `MongoJsonMapTest` and `MongoNestedIdRegressionTest`. |
| Neo4j | OGM could compare a field on the wrong node, turn an `OR` into an `AND`, flatten a one-item `IN` list or apply the wrong converter. | Copy the whole group, bind each field to its mapped owner, and validate paths before dispatch. Test both the Cypher and the values passed to the driver in `Neo4jExecutorDeepReview2026OgmContractTest` and `Neo4jExecutorFix11Test`. |

### Second review

The second review compared each implementation with its documented contract and its callers.
New regression tests exercised both valid inputs and failures, including failures partway through
conversion. The following cases exposed issues that the first set of tests missed.

| Area | Cases added or corrected | Where to look |
| --- | --- | --- |
| Shared conversion | A declared type could repeat under different generic bindings. Repeated schema walks visited the same binding along many paths. The revised readers preserve owner arguments and distinguish repeated children from recursion. | `ContainerTypesTest`, `TypedJsonTest`, `JsonBuffersTest` |
| Stored JSON | Deserializing a nested key as ordinary values could change its scale, order or bytes. Re-parsing every child also copied nested text repeatedly. The reader indexes a document once, then decodes each token for the declared destination. | `StoredJsonTest`, `StoredJsonAllocationTest`, `HBaseRowKeyIdentityTest` |
| Dotted writes | A failed conversion could publish an incomplete child or leave an existing collection member in the wrong position. Builder assignments could lose a prior direct or dotted write. | `DottedPathsTest` and adapter tests for direct and nested assignments |
| Cassandra | Mixed native values, application codecs and UDT maps could select a codec based on only one element. Tests compare the selected codecs and encoded values, including empty prefixes, nested containers and converted-key collisions. A separate CQL builder check covers quoted names, repeated assignments and primary keys across naming policies, failed setters and callbacks that re-enter the builder. | Both `CassandraCollectionBindingTest` suites, `CassandraContainersTest`, `CassandraBinaryAllocationTest` and CQL builder tests |
| BigQuery data | Iterating a supplied sequence twice lost values. Converting a JSON map to text could discard unread bytes. Inserting a buffer at its limit collapsed distinct set members. The reader decodes each cell or supplied property before insertion. | `BigQuerySuppliedIterableTest`, `BigQuerySuppliedRecordTest`, `BigQueryJsonBufferTest` |
| BigQuery containers | Object arrays in scalar cells could keep a client cell inside an optional of a different declared type. Recursive input could overflow the stack during text conversion, key lookups, duplicate checks or error handling. The new tests cover each stage and check that ordinary row slots still keep opaque values. | `BigQueryWrappedCellTest`, `TypedJsonTest`, `RowContainersTest` |
| BigQuery text | Raw JSON fields could receive an unquoted enum or an empty string for an absent wrapper. Repeated or manually supplied buffers could encode the consumed prefix and lose the remaining bytes. Tests compare beans, records, datasets, nested containers and converted map keys. | `BigQueryGenericMappingTest` |
| BigQuery numbers | A fractional or oversized `INT64` could be narrowed before checking its range. Wrapped cells could lose their timestamps or skip validation when the outer Java types matched. The adapter checks the original value and the target range, including after percent scaling and when forming single-element collections. | `BigQueryInt64Test`, `BigQueryWrappedCellTest` |
| DynamoDB | Attribute traversal needed cycle checks for mutable SDK values. A Java property and an exact stored name could compete for a value. | `DynamoDBAttributeTraversalTest`, `DynamoDBAttributeNameTest` |
| Cosmos DB | Compact operators such as `IS?` in a subquery could consume the wrong argument. Tests compare the generated query, binding order and literal text. | `CosmosContainerExecutorConsistencyTest` |
| HBase | Setters and builders could transform a row key after the initial conversion. A mutation could target a cell twice through aliases or repeated timestamps. | `HBaseRowKeyIdentityTest`, `HBaseVersionedContainerTest`, `HBaseColumnAliasTest` |
| MongoDB | Fields inside an inner class could lose their enclosing generic type. A binary value intended as a single array element could expand into multiple elements. Tests cover native BSON, stored text, projections, wrapped values and recursive properties. A document or array `_id` now fails when a scalar identifier is required. Repeated properties keep their last value and order when mapping a stored object. | `MongoEnclosingTypeTest`, `MongoRecursiveConversionTest`, `MongoBsonScalarRowsTest`, `MongoWrappedPropertyTest`, `MongoScalarIdentifierTest`, `MongoJsonMapTest` |
| Neo4j | Filter parameters could bypass a custom converter, collide between distance comparisons, or bind a condition to the wrong alias. Tests check the entire statement and the arguments sent to the driver. | `Neo4jExecutorDeepReview2026OgmContractTest`, `Neo4jExecutorFix11Test` |

### Documentation

The adapter Javadocs cover resource ownership, conversion errors, limits and lazy results. The
HBase `@ColumnFamily` example was compiled and run with assertions enabled. It verifies the four
family and qualifier pairs produced by the put. All 49 asynchronous HBase examples also compiled.
Across the seven Javadoc outputs, 6,483 links to anchors within the adapter packages resolved.
This counts each distinct link once per referring page, excluding class-use pages.
[README.md](../README.md) covers lifecycle management and shows conversion examples.
[CHANGES.md](../CHANGES.md) lists compatibility changes, including stricter input checks.

The MongoDB CRUD example compiled against the seven JARs resolved from the four listed
dependencies for 2.9.3. It also compiled with the 2.9.4 adapter and the core libraries
from this checkout. Both classpaths mapped an in-memory document to the same record.
This check left the example database untouched.

The standalone GCP JAR passed 30 field checks on each of four classpaths. These used
Jackson alone, Fastjson2 alone, both libraries and neither library. Only the annotations
present at runtime affected raw JSON conversion.

## Verification

Run from the repository root with JDK 21 and a populated Maven cache.

```text
mvn -o -B "-Dgpg.skip=true" -pl "abacus-da-all,abacus-da-aws,abacus-da-azure,abacus-da-cassandra,abacus-da-gcp,abacus-da-hbase,abacus-da-mongodb" clean verify
```

All seven modules passed the clean build, including Javadoc with doclint and source and binary
JAR packaging. The default suite passed **8,522 tests** across 437 suites, up from 7,297 in
the original and 7,716 after the first review. All three runs had zero failures, errors and skips.
All 390 original suites ran again. Of these, 48 gained 379 cases in total. The 47 added suites
ran 848 cases, including two moved from `MongoDBBaseLineCoverageTest` to `ContainerTypesTest`
when the type resolver became shared code.

Compiling all production sources with JDK 21 source lint produced no warnings. The final
Javadoc edits and fixture cleanup left the SHA-256 digests of all 242 production class files
unchanged from the previous passing build. The examples and new fixtures use the `name`
member of `@Column` and `@Table`.

Compiling the 163 changed test files with the same lint settings left 44 diagnostics on
changed lines. They covered the deprecated Cassandra driver 3 executor, direct stream iteration
for pagination and error checks, attempts to clear immutable results, and an explicit close
during scanner setup. That test closes the stream before the scanner is returned.

| JaCoCo metric | Before | After |
| --- | ---: | ---: |
| Classes | 142 / 142 (100.00%) | 206 / 206 (100.00%) |
| Methods | 4,043 / 4,043 (100.00%) | 4,516 / 4,522 (99.87%) |
| Lines | 21,178 / 21,607 (98.01%) | 21,765 / 22,099 (98.49%) |
| Branches | 18,113 / 20,221 (89.58%) | 20,776 / 22,837 (90.98%) |

Coverage reflects the default suite. Changes to the implementation also changed the number of
executable lines and branches. Of the 9,622 executable lines added or replaced relative to
`c0944cd`, **9,540 (99.15%)** ran according to JaCoCo. This comparison uses the
new side of each `git diff -U0` change and all lines from added sources. It counts a line as covered
when at least one instruction on the line ran. A line with a call that throws can look
uncovered when control never reaches the next probe.

Six measured methods had no hits. They were a Neo4j filter value accessor, three unsupported
read or formatting methods on a Cassandra driver 3 write codec, a fallback for a driver
without registry access and a type-check predicate. Error handling and other branches also
remain uncovered.

<details>
<summary>Review index by source file</summary>

Paths are relative to `com/landawn/abacus/da`. The last two columns show covered and total lines
and branches from the default JaCoCo run. A dash means JaCoCo recorded no entries for that metric.
The index includes the new helpers. Each file can contain several classes.

| Source | Review focus | Lines | Branches |
| --- | --- | ---: | ---: |
| [`cs`](../abacus-da-all/src/main/java/com/landawn/abacus/da/cs.java) | Shared argument names, including the HBase family key | — | — |
| [`ContainerTypes`](../abacus-da-all/src/main/java/com/landawn/abacus/da/ContainerTypes.java) (new) | Effective generic types through subclasses and reordered type arguments | 366 / 369 | 382 / 420 |
| [`DottedPaths`](../abacus-da-all/src/main/java/com/landawn/abacus/da/DottedPaths.java) (new) | Nested setters and builders, set membership and priority queue ordering | 252 / 252 | 261 / 282 |
| [`JsonBuffers`](../abacus-da-all/src/main/java/com/landawn/abacus/da/JsonBuffers.java) (new) | Readable buffers before hashing, written prefixes for the Cassandra codec and duplicate detection | 57 / 57 | 71 / 76 |
| [`NumberText`](../abacus-da-all/src/main/java/com/landawn/abacus/da/NumberText.java) (new) | Exact numeric tokens and overflow handling | 70 / 70 | 129 / 134 |
| [`RowContainers`](../abacus-da-all/src/main/java/com/landawn/abacus/da/RowContainers.java) (new) | Buffer allocation, bulk writes, ordering and immutable results | 41 / 41 | 86 / 90 |
| [`StoredJson`](../abacus-da-all/src/main/java/com/landawn/abacus/da/StoredJson.java) (new) | Token boundaries, escaped text, nulls, key identity, nested documents and memory use | 176 / 176 | 220 / 232 |
| [`TypedJson`](../abacus-da-all/src/main/java/com/landawn/abacus/da/TypedJson.java) (new) | Stored key identity, declared types, field formats, recursive containers and collision checks | 527 / 529 | 772 / 816 |
| [`ValueWrappers`](../abacus-da-all/src/main/java/com/landawn/abacus/da/ValueWrappers.java) (new) | Wrapper traversal, empty values and cycle detection | 38 / 38 | 40 / 40 |
| [`aws/dynamodb/AsyncDynamoDBExecutor`](../abacus-da-all/src/main/java/com/landawn/abacus/da/aws/dynamodb/AsyncDynamoDBExecutor.java) | SDK v1 asynchronous contracts and ownership documentation | 75 / 75 | — |
| [`aws/dynamodb/DynamoDBExecutor`](../abacus-da-all/src/main/java/com/landawn/abacus/da/aws/dynamodb/DynamoDBExecutor.java) | SDK v1 iteration, request mapping and resource lifetime | 585 / 585 | 191 / 194 |
| [`aws/dynamodb/DynamoDBExecutorBase`](../abacus-da-all/src/main/java/com/landawn/abacus/da/aws/dynamodb/DynamoDBExecutorBase.java) | Attribute names, cycles, nested SDK values, map keys and shared JSON conversion | 615 / 616 | 740 / 780 |
| [`aws/dynamodb/v2/AsyncDynamoDBExecutor`](../abacus-da-all/src/main/java/com/landawn/abacus/da/aws/dynamodb/v2/AsyncDynamoDBExecutor.java) | Cancellation, page requests and shared SDK v2 batch construction | 189 / 189 | 23 / 24 |
| [`aws/dynamodb/v2/DynamoDBExecutor`](../abacus-da-all/src/main/java/com/landawn/abacus/da/aws/dynamodb/v2/DynamoDBExecutor.java) | SDK v2 paging, batch input and close behavior | 601 / 601 | 190 / 194 |
| [`azure/CosmosContainerExecutor`](../abacus-da-all/src/main/java/com/landawn/abacus/da/azure/CosmosContainerExecutor.java) | Query operators, parameter order, projections, stored names and paths through generic beans | 2,016 / 2,078 | 2,663 / 3,108 |
| [`cassandra/AsyncCassandraExecutor`](../abacus-da-all/src/main/java/com/landawn/abacus/da/cassandra/AsyncCassandraExecutor.java) | Driver 4 statement dispatch and lazy result handling | 14 / 14 | — |
| [`cassandra/AsyncCassandraExecutorBase`](../abacus-da-all/src/main/java/com/landawn/abacus/da/cassandra/AsyncCassandraExecutorBase.java) | Shared asynchronous overloads and single evaluation under contention | 179 / 181 | 42 / 44 |
| [`cassandra/CassandraContainers`](../abacus-da-all/src/main/java/com/landawn/abacus/da/cassandra/CassandraContainers.java) (new) | Typed collections, map keys and collision detection | 155 / 155 | 203 / 230 |
| [`cassandra/CassandraExecutor`](../abacus-da-all/src/main/java/com/landawn/abacus/da/cassandra/CassandraExecutor.java) | Driver 4 vectors, batches, UDTs, mixed codecs and null encodings | 1,729 / 1,775 | 2,012 / 2,241 |
| [`cassandra/CassandraExecutorBase`](../abacus-da-all/src/main/java/com/landawn/abacus/da/cassandra/CassandraExecutorBase.java) | Named keys, entity metadata, mapping and shared conversions | 730 / 737 | 454 / 482 |
| [`cassandra/CassandraValues`](../abacus-da-all/src/main/java/com/landawn/abacus/da/cassandra/CassandraValues.java) (new) | Value wrappers, binary buffers and declared property types | 87 / 87 | 178 / 196 |
| [`cassandra/CqlBuilder`](../abacus-da-all/src/main/java/com/landawn/abacus/da/cassandra/CqlBuilder.java) | Identifiers, marker handling, quote scanning and builder state | 1,517 / 1,544 | 1,247 / 1,356 |
| [`cassandra/CqlColumns`](../abacus-da-all/src/main/java/com/landawn/abacus/da/cassandra/CqlColumns.java) (new) | CQL case folding, quoted names, duplicate column detection and key protection | 145 / 145 | 151 / 172 |
| [`cassandra/CqlMapper`](../abacus-da-all/src/main/java/com/landawn/abacus/da/cassandra/CqlMapper.java) | Validated XML attributes and one immutable snapshot | 205 / 206 | 109 / 114 |
| [`cassandra/CqlText`](../abacus-da-all/src/main/java/com/landawn/abacus/da/cassandra/CqlText.java) (new) | Quoted and commented regions, delimiters and marker boundaries | 29 / 29 | 31 / 32 |
| [`cassandra/ParsedCql`](../abacus-da-all/src/main/java/com/landawn/abacus/da/cassandra/ParsedCql.java) | Shared token scanning, placeholder order and CQL rewriting | 230 / 231 | 270 / 292 |
| [`cassandra/ResultSets`](../abacus-da-all/src/main/java/com/landawn/abacus/da/cassandra/ResultSets.java) | Interrupted page fetches and execution information | 42 / 42 | 16 / 16 |
| [`cassandra/v3/AsyncCassandraExecutor`](../abacus-da-all/src/main/java/com/landawn/abacus/da/cassandra/v3/AsyncCassandraExecutor.java) | Driver 3 statement dispatch and lazy result handling | 14 / 14 | — |
| [`cassandra/v3/CassandraExecutor`](../abacus-da-all/src/main/java/com/landawn/abacus/da/cassandra/v3/CassandraExecutor.java) | Driver 3 batches, UDTs, tuple prefixes, collection codecs and row mapping | 1,716 / 1,768 | 1,912 / 2,152 |
| [`gcp/BigQueryExecutor`](../abacus-da-all/src/main/java/com/landawn/abacus/da/gcp/BigQueryExecutor.java) | Record widths, wrappers, one-shot input, typed arrays, cycles, exact INT64, timestamps, raw JSON and binary values | 1,884 / 1,923 | 2,572 / 2,838 |
| [`hbase/AnyAppend`](../abacus-da-all/src/main/java/com/landawn/abacus/da/hbase/AnyAppend.java) | Family and timestamp checks, copying and queued values | 57 / 57 | 6 / 6 |
| [`hbase/AnyDelete`](../abacus-da-all/src/main/java/com/landawn/abacus/da/hbase/AnyDelete.java) | Marker type validation and failed mutation cleanup | 90 / 91 | 24 / 25 |
| [`hbase/AnyGet`](../abacus-da-all/src/main/java/com/landawn/abacus/da/hbase/AnyGet.java) | Wrapped buffer slices and family validation | 95 / 95 | 18 / 18 |
| [`hbase/AnyIncrement`](../abacus-da-all/src/main/java/com/landawn/abacus/da/hbase/AnyIncrement.java) | Eight-byte amounts and comparisons with integral values | 75 / 75 | 20 / 20 |
| [`hbase/AnyMutation`](../abacus-da-all/src/main/java/com/landawn/abacus/da/hbase/AnyMutation.java) | Durability on copies, timestamps and queued-cell comparisons | 97 / 97 | 64 / 68 |
| [`hbase/AnyOperation`](../abacus-da-all/src/main/java/com/landawn/abacus/da/hbase/AnyOperation.java) | Row slices and shared family validation | 31 / 31 | 20 / 20 |
| [`hbase/AnyOperationWithAttributes`](../abacus-da-all/src/main/java/com/landawn/abacus/da/hbase/AnyOperationWithAttributes.java) | Attribute ownership, binary data and wrapper documentation | 15 / 15 | — |
| [`hbase/AnyPut`](../abacus-da-all/src/main/java/com/landawn/abacus/da/hbase/AnyPut.java) | Row slices, duplicate qualifiers and timestamps, mutation copies and durability | 239 / 239 | 108 / 108 |
| [`hbase/AnyQuery`](../abacus-da-all/src/main/java/com/landawn/abacus/da/hbase/AnyQuery.java) | Per-family time ranges and validation | 36 / 36 | — |
| [`hbase/AnyRowMutations`](../abacus-da-all/src/main/java/com/landawn/abacus/da/hbase/AnyRowMutations.java) | Single-row scope, supported operations and atomicity documentation | 35 / 35 | 6 / 6 |
| [`hbase/AnyScan`](../abacus-da-all/src/main/java/com/landawn/abacus/da/hbase/AnyScan.java) | Forward and reverse prefix boundaries and ordering of setters | 157 / 157 | 40 / 44 |
| [`hbase/AsyncHBaseExecutor`](../abacus-da-all/src/main/java/com/landawn/abacus/da/hbase/AsyncHBaseExecutor.java) | Family checks, delegation and compiled examples | 186 / 186 | — |
| [`hbase/HBaseExecutor`](../abacus-da-all/src/main/java/com/landawn/abacus/da/hbase/HBaseExecutor.java) | Family resolution, aliases, versions, buffers and resource scope | 1,546 / 1,555 | 1,121 / 1,185 |
| [`hbase/annotation/ColumnFamily`](../abacus-da-all/src/main/java/com/landawn/abacus/da/hbase/annotation/ColumnFamily.java) | Family selection rules and an executable mapping example | — | — |
| [`mongodb/AsyncMongoCollectionExecutor`](../abacus-da-all/src/main/java/com/landawn/abacus/da/mongodb/AsyncMongoCollectionExecutor.java) | Stream ownership on completion, cancellation and result retrieval | 396 / 396 | 11 / 12 |
| [`mongodb/MongoCollectionExecutor`](../abacus-da-all/src/main/java/com/landawn/abacus/da/mongodb/MongoCollectionExecutor.java) | Projection validation, cursor cleanup and aggregation | 340 / 341 | 121 / 130 |
| [`mongodb/MongoCollectionMapper`](../abacus-da-all/src/main/java/com/landawn/abacus/da/mongodb/MongoCollectionMapper.java) | Distinct values, scalar rows and null grouping keys | 110 / 110 | 8 / 8 |
| [`mongodb/MongoCollectionSupport`](../abacus-da-all/src/main/java/com/landawn/abacus/da/mongodb/MongoCollectionSupport.java) (new) | Shared pipeline and projection construction | 255 / 256 | 218 / 222 |
| [`mongodb/MongoDB`](../abacus-da-all/src/main/java/com/landawn/abacus/da/mongodb/MongoDB.java) | Collection lookup and typed mapper construction | 25 / 25 | — |
| [`mongodb/MongoDBBase`](../abacus-da-all/src/main/java/com/landawn/abacus/da/mongodb/MongoDBBase.java) | BSON and JSON tokens, identifiers, nested type bindings, builders and recursion | 2,543 / 2,604 | 3,417 / 3,756 |
| [`mongodb/reactivestreams/MongoCollectionExecutor`](../abacus-da-all/src/main/java/com/landawn/abacus/da/mongodb/reactivestreams/MongoCollectionExecutor.java) | Publisher state, projection validation and aggregation | 293 / 293 | 112 / 118 |
| [`mongodb/reactivestreams/MongoCollectionMapper`](../abacus-da-all/src/main/java/com/landawn/abacus/da/mongodb/reactivestreams/MongoCollectionMapper.java) | Reactive distinct values, scalar rows and null grouping keys | 97 / 97 | 8 / 8 |
| [`mongodb/reactivestreams/MongoDB`](../abacus-da-all/src/main/java/com/landawn/abacus/da/mongodb/reactivestreams/MongoDB.java) | Reactive collection lookup and typed mapper construction | 25 / 25 | — |
| [`neo4j/MappedFilter`](../abacus-da-all/src/main/java/com/landawn/abacus/da/neo4j/MappedFilter.java) (new) | Per-step OGM metadata, terminal names, typed values and aliases | 170 / 172 | 174 / 186 |
| [`neo4j/Neo4jExecutor`](../abacus-da-all/src/main/java/com/landawn/abacus/da/neo4j/Neo4jExecutor.java) | Session ownership, transaction cleanup and filter delegation | 276 / 283 | 67 / 78 |
| [`neo4j/Neo4jFilters`](../abacus-da-all/src/main/java/com/landawn/abacus/da/neo4j/Neo4jFilters.java) (new) | Independent copies, endpoint direction and Boolean grouping | 289 / 298 | 248 / 264 |

The 11 package-private placeholders have no public operations. JaCoCo recorded one covered
constructor line for each of the three search classes and no executable lines for the other
eight placeholders. None have measured branches.

- [`aws/AWSRDSUtil`](../abacus-da-all/src/main/java/com/landawn/abacus/da/aws/AWSRDSUtil.java), [`aws/AWSS3Util`](../abacus-da-all/src/main/java/com/landawn/abacus/da/aws/AWSS3Util.java)
- [`blink/DataSetUtil`](../abacus-da-all/src/main/java/com/landawn/abacus/da/blink/DataSetUtil.java), [`blink/DataStreamUtil`](../abacus-da-all/src/main/java/com/landawn/abacus/da/blink/DataStreamUtil.java)
- [`hadoop/HDFSUtil`](../abacus-da-all/src/main/java/com/landawn/abacus/da/hadoop/HDFSUtil.java), [`hadoop/HadoopUtil`](../abacus-da-all/src/main/java/com/landawn/abacus/da/hadoop/HadoopUtil.java)
- [`search/ElasticsearchExecutor`](../abacus-da-all/src/main/java/com/landawn/abacus/da/search/ElasticsearchExecutor.java), [`search/LuceneExecutor`](../abacus-da-all/src/main/java/com/landawn/abacus/da/search/LuceneExecutor.java), [`search/SolrExecutor`](../abacus-da-all/src/main/java/com/landawn/abacus/da/search/SolrExecutor.java)
- [`spark/DStreamUtil`](../abacus-da-all/src/main/java/com/landawn/abacus/da/spark/DStreamUtil.java), [`spark/DatasetUtil`](../abacus-da-all/src/main/java/com/landawn/abacus/da/spark/DatasetUtil.java)

The 16 `package-info.java` files describe their packages and have no executable code.

</details>

The default suite runs in `abacus-da-all`. The six adapter modules compile and package their own binaries,
sources and Javadoc. Each binary contained all expected top-level classes. Source JAR entries matched the
working tree after line-ending normalization. All 360 class files across the six individual
artifacts matched the corresponding classes in the full JAR byte for byte. JDK 21 `jdeps`
found no missing classes in the adapter namespace in any of the seven JARs. Applications
still provide vendor dependencies.

### Local integration tests

Maven offline mode controls dependency resolution. Some tests connect to local fixtures. See
[TESTING.md](../TESTING.md) for setup and teardown. A separate Failsafe run selected eight suites
after the clean build. Coverage instrumentation stayed off to keep the comparison above limited to
the default suite. The command uses port 19042 from the setup example.
The verification run used port 54443, assigned to the temporary container.

```text
mvn -o -B -pl abacus-da-all -Pintegration-tests "-Dabacus.test.cassandra.port=19042" "-Dit.test=DynamoDBExecutorIT,CosmosContainerExecutorIT,CassandraExecutorIT,BigQueryExecutorIT,MongoDBIT,MongoGroupingPathIT" "-Djacoco.skip=true" test-compile failsafe:integration-test failsafe:verify
```

| Local suite | Passed | Skipped |
| --- | ---: | ---: |
| DynamoDB Local, SDK v2 | 81 | 0 |
| Cosmos DB emulator | 45 | 1 |
| Cassandra 5, driver v4 | 73 | 0 |
| Cassandra 5, driver v3 | 74 | 0 |
| BigQuery emulator | 82 | 0 |
| MongoDB round trips | 22 | 0 |
| Synchronous MongoDB grouping | 2 | 0 |
| Reactive MongoDB grouping | 2 | 0 |
| **Total** | **381** | **1** |

The Cosmos emulator returned HTTP 400 with substatus 0 for `deleteAllItemsByPartitionKey`.
The integration test now verifies a read in the same partition and requires a matching failure
from the SDK before skipping this operation. Other errors fail the test. A separate SDK probe
checks SQL support so an executor error cannot suppress the query suite. All Cosmos SQL tests
ran. The default tests verify partition key validation and delegation to the SDK.
The table counts each test once.

A new Cosmos integration case stored two documents with opposite values under `street` and
`streetName`. Each spelling matched exactly one document. A condition on `owner.main.street`
had to find the ID corresponding to `@Column(name = "streetName")`. The same test checked that a
path through `owner.entries` yielded a usable `EXISTS` subquery and ran it against the array.
Both queries returned the intended ID.

A check of the JUnit declarations in all 492 test sources found 7,896 default test methods
and 389 integration methods. The Surefire and Failsafe XML reports accounted for all default
methods and 382 integration methods, including the skip above. The 178 parameterized methods
accounted for 804 individual test cases. Four HBase methods and three Neo4j methods were outside
the selected suites because the local HBase service and optional Neo4j drivers were unavailable.

The first Cassandra integration run in this review exposed a failure on both drivers. A map containing the ID
of a single UUID key was bound as a map to the UUID column. Four new unit tests reproduced errors
in named-key handling. A fifth covers scalar declarations such as `CharSequence` and `AtomicLong`.
The live suites now check reads and existence before deletion, then verify that a lookup returns
empty after deletion. The queries also compare entire song entities and verify the
individual tags in map and dataset results.

The Cassandra suites used the [shared fixture schema](../abacus-da-all/src/test/resources/cassandra/simplex.cql)
on a separate port. They include four reads of literal values from `system.local`, using `findFirst` and
`list` with each driver. They cover blobs, binary fields inside generic beans, sets and map keys, a
high-precision decimal and quoted marker characters. The review left the existing local server on
port 9042 and its `simplex` data intact.

The temporary Cassandra and BigQuery containers were removed after the tests. The DynamoDB Local tests required three unused
table names. MongoDB round trips used a fresh database, and the grouping tests used literal documents.
The Cosmos tests created their own database. No remote services, artifact signing or deployment were needed.

### Additional checks

The Neo4j unit tests passed on OGM 5.0.7, 5.0.10 and 5.0.11, with 222 tests in each run.
On OGM 5.0.11, 77 contract tests generated 234 statements with a mocked driver.
The Neo4j 5.26.5 Cypher 5 parser accepted all of them. The 367 parameter references
matched their bindings with no missing or unused names. A separate set of 24 comparisons
checked stored property names and converted values at different path depths.

Generated checks covered both `count` and `loadAll`. For each accepted case, the checks
compared the aliases, operators and bound values in the generated statement with the
intended endpoints or node paths. Unsupported combinations stopped before dispatch.

| Generated cases | Total | Accepted | Rejected | Mismatches |
| --- | ---: | ---: | ---: | ---: |
| Relationship predicates, up to five filters | 74,896 | 58,784 | 16,112 | 0 |
| Node predicates, up to four filters | 41,370 | 8,454 | 32,916 | 0 |

The generated cases yielded 606 distinct relationship statements and 1,846 distinct
node statements. Combining them with the contract tests and removing duplicates gave
2,581 unique statements. Neo4j's preparatory rewrites and semantic checker accepted
all 2,581. The check also rejected controls with an undefined variable and a type error.
These offline checks exercise query generation and analysis. A live server is still needed
to verify query execution, driver transport and database results.

A comparison of 4,218 Cosmos path lookups covered three naming policies, three document
classes, generic owners, aliases, nested collections and recursive parent references.
Of these lookups, 3,591 were unchanged. All 627 changes involved names that previously
had no mapping. The new mappings resolved 510 stored names and rejected 117 paths through
an array of beans. The resolved paths and rejections matched the declared types and names.
The selection check and the condition lookup agreed about which paths crossed an array.

An independent Cosmos SDK probe reproduced HTTP 400 with substatus 0 after a successful write
and read. A separate set of 38 checks with mocked clients exercised the skip conditions. They
verified that failures in setup, adapter-only failures, errors with a different substatus,
throttling and server errors remain visible.

A Cassandra comparison passed 153 combinations of key types and property names. Across both drivers,
34 additional reads passed on five isolated tables. Fourteen pairs of `exists` and projected
`get` calls found the expected rows. Six `exists` calls confirmed missing keys. The fixtures included
frozen maps and UDTs with an `id` member, text and numeric scalar keys and a composite key with
an aliased UUID column. The same map shape bound the whole key for the first two cases and supplied
a named scalar for the text case.

The Cassandra comparisons also exercised collections with native values, UDT field maps,
registered codecs and nested containers. These covered 92,784 cases with driver 3 and
123,330 with driver 4. For CQL, 847 record declarations under four naming policies gave
3,388 mappings. The checks covered successful statements and rejections for duplicate
columns or inconsistent record metadata. A separate set of 128,880 checks covered CQL
fields, identifiers and naming policies, including 102 rejections.

BigQuery checks included 40,068 combinations of row shapes and 18,300 iterable conversions.
The harness checked the declared types of accepted values and compared changes in outcomes.
For example, `[1.0,2e1]` can be read as two integers, while `[1.00000000000001,2]` fails.
A separate 109,476 comparisons checked nested integer ranges, single-element collections,
primitive arrays and wrapped values. The numeric token reader agreed with the reference
conversion in 140,000 cases, including exponents, malformed input and values just outside
the signed 64-bit range. Another 1,200 cases checked aliases and numeric fields in nested records.

A separate group of 15,456 checks exercised arrays, client cells and wrappers in BigQuery
results. Before the cycle checks were extended, 3,412 cases overflowed the stack. The revised
mapper rejected these with `IllegalArgumentException`. It also rejected 30 cases in which
an optional could keep a client cell that violated the declared element type. Another
1,916 cases checked sets, bidirectional maps, sorted collections and copy-on-write sets,
including identity-based values, duplicate detection and exception messages.

Text mapping checks covered 4,896 scalar and repeated cases and 3,672 nested record cases.
Java's Base64 encoder supplied reference results for 576 buffer and field combinations.
The checks also verified that each buffer retained its position and limit.

Further checks covered CQL tokenization, 125,000 numeric literals, 2,380 HBase routing
combinations and 41,280 stored JSON inputs, including 3,264 reference conversions. A MongoDB
comparison covered 46,875 document and target combinations. A further 25,200 comparisons
checked that changing the intermediate document preserved field order, identifiers, nested
values and failures. The final build also matched the reviewed behavior in 757 cases involving
identifier fields, aliases, formats and cycles. Another 5,940 cases compared the format cache
against the dependency's metadata with different generic bindings and initialization orders.
An explicit JSON type takes precedence over the storage type when applying class-level
number and date patterns.

The generated comparisons ran in temporary test programs. They used the established behavior
for unaffected inputs and the intended conversion or an independently calculated result for
changed behavior. Counts can overlap. None are included in the Surefire and Failsafe totals.

JDK 21 reflection found all **2,999** original entries among the **3,203** revised public entries.
The comparison included accessible classes, constructors, fields and inherited public methods.
It used erased parameter and return types, included bridge methods and excluded methods declared
by `Object`. Of the 204 additional entries, 195 are on new internal helpers. The internal
`cs.family` constant accounts for one more, and `MongoDBBase.splitPath` appears on the base
and two subclasses. The SDK v2 asynchronous DynamoDB executor also inherits `asProps`.
The last four entries are overloads of `CqlBuilder.set` whose declared return type changed
from `AbstractQueryBuilder` to `CqlBuilder`. The compiler provides bridges for their old signatures.

A separate comparison of declared public and protected members found 53 old declarations with
no exact match. These include interfaces added to executors, changes to declared unchecked exceptions,
methods now inherited from base classes and removed protected helpers. These checks cannot guarantee
full source or binary compatibility. See [CHANGES.md](../CHANGES.md) for subclass and reflection details.

## Allocation measurements

The tables give **allocated bytes per operation** for in-memory conversions. The three columns
compare `c0944cd`, the code at the start of the second review and the final build. Each version
ran in a separate JDK 21 JVM with a 384 MiB maximum heap and the same cached dependencies.
The probe warmed each case, kept the result in a volatile field, and measured five loops with
`ThreadMXBean.getCurrentThreadAllocatedBytes()`. Each entry is the median of the five averages,
rounded down to whole bytes. The probe checked results before timing and after each loop.
A dash means the code failed the correctness check or could not convert the input.

These measurements exclude network calls and work on other threads. They describe the fixtures
below. Allocation can change with JVM optimization. Retained heap and end-to-end latency require
separate measurements.

### BigQuery

Each operation mapped a row containing 128 groups of eight consecutive values from 501 to 1,524.
The JSON targets were `List<Iterable<Long>>`. The STRUCT targets were `List<List<Long>>`
or `List<Map<String,Long>>` for fields `a0` through `a7`. The probe checked the type and value
of all 1,024 numbers. Each case used 92 warm-up rows and 80 rows per trial.

| Allocation per operation | Original | First review | Second review |
| --- | ---: | ---: | ---: |
| JSON, supplied longs | 156,216 | 147,920 | 14,120 |
| JSON, supplied strings | 190,912 | 190,832 | 41,768 |
| JSON, client cells containing arrays | — | — | 64,328 |
| STRUCT, lists of longs | 68,992 | 68,824 | 13,000 |
| STRUCT, lists of integers | 68,960 | 68,792 | 41,672 |
| STRUCT, lists of strings | 73,056 | 72,888 | 41,672 |
| STRUCT, client records | 83,328 | 82,136 | 34,504 |
| STRUCT, maps of integers | 185,764 | 185,560 | 91,848 |

The earlier JSON reader left a string where a typed iterable was required for a client cell.
The revised reader checks each row and can retain compatible values. Reading the client's
STRUCT records used 59% less allocation than the original.

### MongoDB

The entity had a `String` ID setter, 64 string fields and an optional `Number` field. The document
included an `ObjectId` under `_id`. The precision case also supplied the text
`2.5000000000000001`, which the original version rounded. The probe checked the ID, each string
and the exact decimal. It used 12,000 warm-up reads and 13,000 reads per trial.

| Allocation per operation | Original | First review | Second review |
| --- | ---: | ---: | ---: |
| Entity with 64 strings and ID | 3,752 | 512 | 496 |
| Same entity with the precise decimal | — | 4,304 | 1,032 |
| 16 integers into `ArrayList` | 296 | 136 | 136 |
| 16 integers into `CopyOnWriteArrayList` | 920 | 256 | 256 |
| 512 integers into `ArrayList` | 6,760 | 2,088 | 2,120 |
| 512 integers into `CopyOnWriteArrayList` | 534,600 | 4,192 | 4,224 |
| 80 nested records from JSON text | 29,512 | 29,512 | 56,067 |
| 80 nested records from BSON documents | 30,592 | 28,696 | 9,064 |

The list fixtures checked the requested runtime class and each integer in order. Both warm-up and
trial counts were 4,096 for 16 fields and 256 for 512 fields. Bulk construction cut allocations for
a 512-element copy-on-write list by 99% compared with the original.

The nested inputs each produced one array element with 80 linked records. Each record had a name,
a cost and a child. The last name was 4,096 characters long. The probe checked all fields down to
the last child, using 12 reads for warm-up and 12 per trial. Direct BSON conversion avoided
intermediate documents. Stored JSON allocated 90% more than the original on this integer-only fixture.
The reader indexes token boundaries once per input to preserve numeric text, duplicate names and
key identity. Sizing an ordered map for the fields and moving repeated entries in place saved
5,109 bytes per read on this input compared with an earlier version of the indexed reader.
`StoredJsonAllocationTest` checks how allocation grows with nesting.

### HBase

The row key was `row`. Family `cf` contained two string fields and, in the versioned cases,
`events` as `List<HBaseColumn<Integer>>` and `history` as `Map<String,HBaseColumn<String>>`.
Values were the text `123` with descending timestamps. The probe checked the key, both strings,
each version, and the row key and cell count of every generated put. Reads used 5,200 warm-up
calls and 5,800 calls per trial. Writes used 240 warm-up batches and 120 batches per trial,
each writing the same bean 64 times. Both figures are per row.

| Allocation per operation | Original | First review | Second review |
| --- | ---: | ---: | ---: |
| Read, no versioned fields | 712 | 600 | 640 |
| Read, one version per field | 2,416 | 1,342 | 1,408 |
| Read, 24 versions per field | 10,256 | 6,952 | 6,760 |
| Write, no versioned fields | 654 | 557 | 605 |
| Write, one version per field | 1,038 | 845 | 893 |
| Write, 24 versions per field | 7,054 | 6,845 | 6,909 |

Reads can reuse the cells in the client result. Writes check for duplicate qualifiers and timestamps.
The extra checks increase the cost of short rows relative to the first review. Versioned writes
reuse timestamp state when the input order permits it.

### Cosmos DB

The executor caches each property mapping. These measurements cover building that mapping with
`SNAKE_CASE`, using reflection with a reused argument array. The address had six fields, one
with an alias. The probe checked `home.unit` against `c.home.box` and checked that the mapper
rejected `homes.city` through the list. Each case used 12,000 warm-up calls and 14,000 calls per trial.

| Allocation per operation | Original | First review | Second review |
| --- | ---: | ---: | ---: |
| Two strings and one address | 3,808 | 3,176 | 3,344 |
| 64 strings and one address | 9,536 | 6,536 | 7,680 |
| Two strings and a list of addresses | 2,827 | 2,232 | 2,232 |

The wide mapping used 19% less allocation than the original. Building the cache now
costs more than in the first review for this class. It resolves additional names in generic owners
and checks paths through collections.

## Compatibility and limits

- [CHANGES.md](../CHANGES.md) lists migration details, including removed protected helpers, stricter mapping
  errors and executor ownership. Subclasses that relied on these details may need changes and recompilation.
- Generated Cassandra statements reject duplicate writes and assignments to key columns.
  When a raw expression is required, check its quoted identifiers and parameter names explicitly.
- A BigQuery `INT64` converted to a Java integer must be whole and fit both ranges.
  For a positional STRUCT, supply exactly one value per field in schema order.
- Use a document or map result for a structured MongoDB `_id`. Selecting an array or
  document as a scalar identifier now raises an exception.
- For a single scalar Cassandra key, `Map.of("id", value)` supplies the named key. The same map on
  a map-valued or UDT key supplies the entire value. Use `Filters.eq("id", map)` for a custom codec
  that requires a literal map even though the key declaration is scalar.
- Map entries with distinct names that convert to the same key fail. Repeating the exact same JSON property name
  keeps the last value. A bidirectional map also needs unique non-null values.
- The dependency's type factory rejects some parameterized map declarations that supply a single argument,
  for example `ByName<Long>` when `ByName<V> extends LinkedHashMap<String,V>`. In an inherited nested
  declaration, an unsupported argument can fall back to `Object`. That can leave an untyped map or an
  `Object[]` and round high-precision decimals. Use `Map<String,Long>`, `Map<String,Number>` or a concrete
  subclass with fixed arguments. A raw row API retains its own driver-specific value policy.
- The mapper checks direct properties and aliases first. On a `Team` bean, `team.name` can match the
  root `name` as a class-qualified property. Use distinct aliases for ambiguous columns.
- A dotted path selects the current first element of a collection or the head of a priority queue.
  Sets and priority queues can reorder after a write.
  Use a list when sibling columns must update the same pre-existing member.
- An untyped conversion that has already rounded a number cannot recover the original digits. Use a typed
  destination when parsing the original text. Cassandra binary fields use readable buffers, while its
  registered JSON string codec retains the Abacus written-buffer convention.
- In generated Cosmos queries, a dotted path through a collection of beans needs an index or
  an `EXISTS` subquery. This includes collections whose elements are bound through a subclass or a
  generic parent. Use the stored names in an explicit subquery.
- In HBase, use `String` or `byte[]` for noncanonical numeric keys such as `0012`. Give different writers
  distinct family and qualifier pairs. Aliases cannot recover which writer produced one ambiguous cell.
- For Neo4j filters, pass Java property values. A converter on the filter takes priority over the
  mapped converter. A comparison on a converted array or collection passes the entire value to
  the converter. For `IN`, each candidate is a complete value.
- On a Neo4j node, keep alternatives on one path. A direct field and a single step to it can share
  one predicate group. Use explicit Cypher for distinct deep paths with the same terminal field
  and label, which OGM can bind to one alias.
- For relationship entities, direct and one-step endpoint alternatives preserve each conjunction.
  Use explicit Cypher for multi-step disjunctions, `OR` between an endpoint and an edge property,
  or two alternatives that each require both endpoints. OGM also restricts certain combinations
  of labels. The executor raises `UnsupportedOperationException` for unsupported combinations.
  Invalid relationship fields and missing or unmapped types raise `IllegalArgumentException`.
- A custom Neo4j filter or path-segment subclass, or an incompatible OGM filter layout, disables
  copying for the group. OGM may then modify the original objects. See the
  [filter documentation](../abacus-da-all/src/main/java/com/landawn/abacus/da/neo4j/Neo4jExecutor.java)
  for the complete fallback rules.
