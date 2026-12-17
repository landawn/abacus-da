# Testing

Use JDK 21 and Maven. Test sources are in `abacus-da-all/src/test/java`.

## Default test suite

From the repository root:

```text
mvn -pl abacus-da-all clean test jacoco:report
```

Surefire discovers `**/*Test.java` directly and fails the build on test failures.
The optional `AbacusDATestSuite` is an IDE entry point. Maven runs each suite
once. Most cases use in-memory fixtures or mocked clients. A few tests also
probe local services. Use disposable local fixtures if you run them.

- MongoDB tests using `MongoLiveTestSupport` probe `localhost:27017` for the
  `$documents` stage. Some create and drop temporary collections or databases.
  Connection failures and an unsupported stage cause skips. Other command
  errors, including authorization failures, can fail the suite.
- The SDK v2 `AsyncDynamoDBExecutorReview20261102Test` probes DynamoDB Local on
  `localhost:8000` with dummy credentials. Its live case skips if the probe
  fails. Otherwise it creates a uniquely named table and deletes it in cleanup.

Maven's `-o` uses cached dependencies. It does not disable client connections
made by tests. To run just the shared conversion checks with no service probes,
use the following command.

```text
mvn -o -pl abacus-da-all "-Dtest=ContainerTypesTest,DottedPathsTest,NumberTextTest,JsonBuffersTest,RowContainersTest,StoredJsonTest,StoredJsonAllocationTest,TypedJsonTest,ValueWrappersTest" test
```

To check both Cassandra drivers' collection codecs and the BigQuery and MongoDB
mapping cases without starting a database, run the following offline tests.
The Cassandra tests encode real driver values against local statement metadata.
Selecting the simple class name runs both versions.

```text
mvn -o -pl abacus-da-all "-Dtest=CassandraCollectionBindingTest,BigQueryGenericMappingTest,BigQueryInt64Test,BigQueryWrappedCellTest,BigQueryJsonBufferTest,BigQuerySuppliedRecordTest,BigQuerySuppliedIterableTest,MongoBeanReadTest,MongoContainerOrderTest,MongoEnclosingTypeTest,MongoJsonMapTest,MongoScalarIdentifierTest" test
```

Use a fully qualified class name to run one driver version when test names match.

```text
mvn -pl abacus-da-all "-Dtest=com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBMappingTest" test
```

Reports are in `abacus-da-all/target/surefire-reports`. Coverage is in
`abacus-da-all/target/site/jacoco/index.html`. JaCoCo's agent argument is passed to
the forked JVM along with the existing Java module-access options. Start with
`clean` when comparing coverage so earlier unit or integration runs are excluded.

## Integration tests

Dedicated `*IT` suites run through Failsafe only with the `integration-tests`
profile. Prepare the required local fixture, then select a suite.

```text
mvn -pl abacus-da-all -Pintegration-tests "-Dit.test=DynamoDBExecutorIT" verify "-Dgpg.skip=true"
```

To compile and run only the selected integration tests, without packaging or
rerunning unit tests:

```text
mvn -pl abacus-da-all -Pintegration-tests "-Dit.test=DynamoDBExecutorIT,CosmosContainerExecutorIT,MongoGroupingPathIT,MongoDBIT" test-compile failsafe:integration-test failsafe:verify
```

Omitting `-Dit.test` from the profile's `verify` command selects all `*IT`
classes. Include Failsafe's `verify` goal when invoking it directly: that goal
makes integration failures fail the build. Reports are in
`abacus-da-all/target/failsafe-reports`. A selector that matches no integration
tests fails instead of reporting a successful empty run.

| Suite | Required fixture and ownership |
| --- | --- |
| DynamoDBExecutorIT | DynamoDB Local at localhost:8000, dummy credentials, and unused TestTable, UserTable, RangeTable names. These names exercise entity annotations. The suite refuses existing tables and deletes only tables it created. |
| CosmosContainerExecutorIT | Cosmos emulator at https://localhost:8081 with the public emulator key. A unique database is created and deleted per run. The certificate-validation property is restored. An SDK probe checks SQL support. The partition deletion test skips only when the adapter and a direct SDK call both return HTTP 400 with substatus 0 on a partition verified by a read. |
| MongoDBIT | MongoDB at localhost:27017. A unique database is created for the run, then dropped and the client closed. |
| MongoGroupingPathIT, sync and reactive | MongoDB with database-level $documents support. Captured pipelines execute against literal documents without creating or changing collections. |
| CassandraExecutorIT, drivers v3 and v4 | Disposable local Cassandra 5 with the [simplex schema](abacus-da-all/src/test/resources/cassandra/simplex.cql). The suites change data, tables and types. The default port is 9042. Use `-Dabacus.test.cassandra.port` for a separate instance as shown below. |
| BigQueryExecutorIT | The test-project BigQuery emulator at localhost:9050. A unique dataset is created and deleted per run. |
| HBaseExecutorIT | Local HBase and ZooKeeper at localhost:2181, with an unused account table name. The suite refuses an existing table and removes only its own table. |
| Neo4jJdbcIT, Neo4jOGMIT | Optional JDBC/OGM drivers and a disposable Neo4j fixture matching the source configuration. These legacy examples write graph data. Missing optional drivers or supported availability probes report skips. |

### Running the Cassandra and BigQuery suites in disposable containers

From the repository root, start the Cassandra container in a separate terminal.
Use a free loopback port. The example maps port 19042 to Cassandra's port 9042.
Keep the container running until both driver suites finish.

```text
docker run --rm --name abacus-da-test-cassandra --publish 127.0.0.1:19042:9042 cassandra:5.0
```

Wait for the server to accept CQL connections. In PowerShell, load the schema once
into that container, then select both driver versions. The port override points both
suites at the local test instance. The driver 4 override uses `datacenter1`, the
default for this image.

```powershell
Get-Content -LiteralPath abacus-da-all/src/test/resources/cassandra/simplex.cql | docker exec --interactive abacus-da-test-cassandra cqlsh
mvn -pl abacus-da-all -Pintegration-tests "-Dabacus.test.cassandra.port=19042" "-Dit.test=CassandraExecutorIT" test-compile failsafe:integration-test failsafe:verify
```

For BigQuery, start the emulator in a separate terminal and wait for the REST server.

```text
docker run --rm --publish 127.0.0.1:9050:9050 ghcr.io/goccy/bigquery-emulator:latest --project=test-project
```

Run the round trips against that project.

```text
mvn -pl abacus-da-all -Pintegration-tests "-Dit.test=BigQueryExecutorIT" test-compile failsafe:integration-test failsafe:verify
```

Stop each foreground container with Ctrl+C after its tests finish. Docker removes
the temporary container and its anonymous volumes on exit.

## Test organization

- Mirror the production package, including `aws.dynamodb.v2` and
  `cassandra.v3`. Keep SDK-specific assertions independent even when their
  source looks similar.
- Keep pure conversion, parameter validation, SQL/CQL construction, and mocked
  delegation in `*Test`. Put actual server round trips in `*IT`. A unit fixture
  must not initialize a live client or session as a side effect.
- Split large classes by responsibility. BigQuery has query, mutation,
  parameter, mapping, structured mapping, generic mapping, matrix, and builder
  lifecycle suites. DynamoDB has executor, mapper, mapping, and filter suites
  for each SDK. CQL builder tests are grouped by statement family. MongoDB executor
  suites separate mutation, query, scalar-query, streaming, and mapping contracts;
  the async facade has corresponding delegation suites. Cassandra base executor
  tests separate statement construction, synchronous operations, and async facades.
- Within a class, place fields and lifecycle methods first, related test
  families together, and fixture/helper types last. Keep success, empty/null,
  invalid input, and regression cases near the operation they exercise. Source
  order is for reading; do not introduce execution-order dependencies.
- Prefer descriptive behavior names for new or rewritten tests. Use named
  parameterized cases when setup, operation, and assertions are the same and
  only input/output data differs. Preserve overload-specific contracts and
  regression explanations when consolidating cases.
- Use exact value, structure, exception, and interaction assertions. Console
  output or a size check alone does not establish the expected contract.
  Keep performance loops out of the default correctness suite.
- Reuse `MockitoTestBase` where annotation-based mocks are initialized manually;
  it closes the returned Mockito resource after each test. Existing
  MockitoExtension fixtures may continue to use the extension. Keep shared
  helpers limited to the tests that actually use them. Keep reusable mapping data
  and assertions in fixture/support classes without test methods, so tests do not
  depend on another executable test class.
- Async delegation tests must execute submitted work. Use a real
  `AsyncExecutor(Runnable::run)` for deterministic delegation checks, then assert
  arguments and result identity/value at the synchronous boundary. Keep explicit
  scheduling and future-failure checks separate. A mocked task runner returning a
  prebuilt future does not verify the delegated operation.
- Use fixed timestamps and bounded completion signals. Pagination cancellation
  checks use `ObservedPageFuture` to await the page-processing stage after the
  public result completes; do not replace that signal with a sleep.

The [initial cleanup report](report/unit-test-cleanup.md) records the earlier suite
migration. The [standardization report](report/unit-test-standardization.md) and
[consolidation ledger](report/unit-test-consolidation.tsv) document the October
2026 cleanup, retained test owners and coverage comparison.

The [December 2026 adapter review](report/deep-review-2026-12-15.md) includes the
JDK 21 verification command, coverage comparison, allocation measurements and
compatibility notes for the shared code and the individual adapter modules.
