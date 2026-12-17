package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiFunction;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.cql.AsyncResultSet;
import com.datastax.oss.driver.api.core.cql.BatchType;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.type.DataType;
import com.datastax.oss.driver.api.core.type.codec.TypeCodec;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.api.core.type.codec.registry.MutableCodecRegistry;
import com.datastax.oss.protocol.internal.ProtocolConstants;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.da.cassandra.CassandraExecutor.StatementSettings;
import com.landawn.abacus.exception.DuplicateResultException;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.util.ContinuableFuture;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.u.Nullable;
import com.landawn.abacus.util.u.Optional;
import com.landawn.abacus.util.stream.Stream;

@ExtendWith(MockitoExtension.class)
public class CassandraExecutorTest extends TestBase {

    @Mock
    private CqlSession mockSession;

    @Mock
    private MutableCodecRegistry mockCodecRegistry;

    @Mock
    private ResultSet mockResultSet;

    @Mock
    private AsyncResultSet mockAsyncResultSet;

    @Mock
    private Row mockRow;

    @Mock
    private PreparedStatement mockPreparedStatement;

    @Mock
    private BoundStatement mockBoundStatement;

    @Mock
    private ColumnDefinitions mockColumnDefinitions;

    @Mock
    private ColumnDefinition mockColumnDef;

    @Mock
    private DataType mockDataType;

    @Mock
    private TypeCodec<Object> mockTypeCodec;

    private CassandraExecutor executor;

    @BeforeEach
    public void setUp() {
        when(mockSession.getContext()).thenReturn(mock(com.datastax.oss.driver.api.core.context.DriverContext.class));
        when(mockSession.getContext().getCodecRegistry()).thenReturn(mockCodecRegistry);
        executor = new CassandraExecutor(mockSession);
    }

    // Construction and configuration

    @Test
    public void testConstructors() {
        // Test constructor with session only
        CassandraExecutor executor1 = new CassandraExecutor(mockSession);
        assertNotNull(executor1);

        // Test constructor with settings
        StatementSettings settings = StatementSettings.builder().fetchSize(100).build();
        CassandraExecutor executor2 = new CassandraExecutor(mockSession, settings);
        assertNotNull(executor2);

        // Test constructor with CqlMapper
        CqlMapper mapper = new CqlMapper();
        CassandraExecutor executor3 = new CassandraExecutor(mockSession, settings, mapper);
        assertNotNull(executor3);

        // Test constructor with NamingPolicy
        CassandraExecutor executor4 = new CassandraExecutor(mockSession, settings, mapper, NamingPolicy.SNAKE_CASE);
        assertNotNull(executor4);

        assertThrows(IllegalArgumentException.class, () -> new CassandraExecutor(null));
    }

    @Test
    public void testStatementSettings() {
        // Test StatementSettings builder
        StatementSettings settings = StatementSettings.builder()
                .consistency(com.datastax.oss.driver.api.core.ConsistencyLevel.QUORUM)
                .serialConsistency(com.datastax.oss.driver.api.core.ConsistencyLevel.LOCAL_SERIAL)
                .fetchSize(100)
                .timeout(java.time.Duration.ofSeconds(10))
                .traceQuery(true)
                .build();

        assertNotNull(settings);
        assertEquals(com.datastax.oss.driver.api.core.ConsistencyLevel.QUORUM, settings.consistency());
        assertEquals(com.datastax.oss.driver.api.core.ConsistencyLevel.LOCAL_SERIAL, settings.serialConsistency());
        assertEquals(100, settings.fetchSize());
        assertEquals(java.time.Duration.ofSeconds(10), settings.timeout());
        assertTrue(settings.traceQuery());
    }

    // Metadata and validation

    @Test
    public void testRegisteredBeanCodecTakesPrecedenceOverParameterExpansion() {
        final MutableCodecRegistry registry = new com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry("bean-test");
        CassandraExecutor.registerTypeCodec(registry, TestEntity.class);
        when(mockSession.getContext().getCodecRegistry()).thenReturn(registry);
        final CassandraExecutor codecExecutor = new CassandraExecutor(mockSession);
        final String query = "INSERT INTO custom_values (payload) VALUES (?)";
        when(mockSession.prepare(query)).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.getVariableDefinitions()).thenReturn(mockColumnDefinitions);
        when(mockColumnDefinitions.size()).thenReturn(1);
        when(mockColumnDefinitions.get(0)).thenReturn(mockColumnDef);
        when(mockColumnDef.getType()).thenReturn(com.datastax.oss.driver.api.core.type.DataTypes.TEXT);
        when(mockColumnDef.getName()).thenReturn(com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("payload"));
        final Object[][] bound = new Object[1][];
        when(mockPreparedStatement.bind(any(Object[].class))).thenAnswer(invocation -> {
            bound[0] = (Object[]) invocation.getRawArguments()[0];
            return mockBoundStatement;
        });
        final TestEntity value = new TestEntity();
        value.setName("original");

        codecExecutor.prepareStatement(query, value);
        assertSame(value, bound[0][0]);
        codecExecutor.prepareStatement(query, List.of(value));
        assertSame(value, bound[0][0]);
        codecExecutor.prepareStatement(query, Map.of("payload", value));
        assertSame(value, bound[0][0]);
    }

    @Test
    public void testRegisteredEnumCodecTakesPrecedenceOverScalarConversion() {
        final MutableCodecRegistry registry = new com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry("enum-test");
        when(mockSession.getContext().getCodecRegistry()).thenReturn(registry);
        final CassandraExecutor codecExecutor = new CassandraExecutor(mockSession);
        final String query = "INSERT INTO custom_values (payload) VALUES (?)";
        when(mockSession.prepare(query)).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.getVariableDefinitions()).thenReturn(mockColumnDefinitions);
        when(mockColumnDefinitions.size()).thenReturn(1);
        when(mockColumnDefinitions.get(0)).thenReturn(mockColumnDef);
        when(mockColumnDef.getType()).thenReturn(com.datastax.oss.driver.api.core.type.DataTypes.TEXT);
        when(mockColumnDef.getName()).thenReturn(com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("payload"));
        final Object[][] bound = new Object[1][];
        when(mockPreparedStatement.bind(any(Object[].class))).thenAnswer(invocation -> {
            bound[0] = (Object[]) invocation.getRawArguments()[0];
            return mockBoundStatement;
        });
        final java.time.DayOfWeek value = java.time.DayOfWeek.MONDAY;

        // Without a value-specific codec, the existing scalar conversion remains available.
        codecExecutor.prepareStatement(query, value);
        assertEquals("MONDAY", bound[0][0]);
        codecExecutor.prepareStatement(query, List.of(value));
        assertEquals("MONDAY", bound[0][0]);
        codecExecutor.prepareStatement(query, Map.of("payload", value));
        assertEquals("MONDAY", bound[0][0]);

        final java.util.concurrent.atomic.AtomicReference<RuntimeException> acceptanceFailure = new java.util.concurrent.atomic.AtomicReference<>();
        registry.register(new CassandraExecutor.StringCodec<>(java.time.DayOfWeek.class) {
            @Override
            public boolean accepts(final Object candidate) {
                if (candidate instanceof java.time.DayOfWeek && acceptanceFailure.get() != null) {
                    throw acceptanceFailure.get();
                }
                return super.accepts(candidate);
            }
        });

        codecExecutor.prepareStatement(query, value);
        assertSame(value, bound[0][0]);
        codecExecutor.prepareStatement(query, List.of(value));
        assertSame(value, bound[0][0]);
        codecExecutor.prepareStatement(query, Map.of("payload", value));
        assertSame(value, bound[0][0]);

        // A registered codec's failure must propagate, rather than silently falling back to String.
        final IllegalStateException failure = new IllegalStateException("codec acceptance failed");
        acceptanceFailure.set(failure);
        assertSame(failure, assertThrows(IllegalStateException.class, () -> codecExecutor.prepareStatement(query, value)));
        assertSame(failure, assertThrows(IllegalStateException.class, () -> codecExecutor.prepareStatement(query, List.of(value))));
        assertSame(failure, assertThrows(IllegalStateException.class, () -> codecExecutor.prepareStatement(query, Map.of("payload", value))));
    }

    // Row and entity mapping

    @Test
    public void testExtractData() {
        // Setup mock data
        List<Row> rows = Arrays.asList(mockRow);
        when(mockResultSet.iterator()).thenAnswer(invocation -> rows.iterator());
        when(mockResultSet.getColumnDefinitions()).thenReturn(mockColumnDefinitions);
        when(mockColumnDefinitions.size()).thenReturn(2);
        when(mockColumnDefinitions.get(0)).thenReturn(mock(com.datastax.oss.driver.api.core.cql.ColumnDefinition.class));
        when(mockColumnDefinitions.get(1)).thenReturn(mock(com.datastax.oss.driver.api.core.cql.ColumnDefinition.class));
        when(mockColumnDefinitions.get(0).getName()).thenReturn(com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("id"));
        when(mockColumnDefinitions.get(1).getName()).thenReturn(com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("name"));

        // Test without target class
        Dataset dataset1 = CassandraExecutor.extractData(mockResultSet);
        assertNotNull(dataset1);

        // Test with target class
        Dataset dataset2 = CassandraExecutor.extractData(mockResultSet, TestEntity.class);
        assertNotNull(dataset2);
    }

    /**
     * Regression guard for {@code extractData(ResultSet, Class)} with a non-bean, non-Map target
     * class: scalar column values must be kept raw. Previously the column class for non-bean targets
     * defaulted to {@code Object[].class}, which forced every scalar through
     * {@code N.convert(value, Object[].class)} and wrapped it into an {@code Object[]}.
     */
    @Test
    public void testExtractData_nonBeanTargetClass_keepsScalarValuesRaw() {
        when(mockResultSet.iterator()).thenAnswer(invocation -> Arrays.asList(mockRow).iterator());
        when(mockResultSet.getColumnDefinitions()).thenReturn(mockColumnDefinitions);
        when(mockColumnDefinitions.size()).thenReturn(1);
        when(mockColumnDefinitions.get(0)).thenReturn(mockColumnDef);
        when(mockColumnDef.getName()).thenReturn(com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("title"));
        when(mockRow.getObject(0)).thenReturn("abc");

        Dataset ds = CassandraExecutor.extractData(mockResultSet, String.class);

        assertEquals(1, ds.size());
        // The Dataset cursor starts at row 0; the scalar must be the raw String, not Object[].
        Object value = ds.get("title");
        assertEquals("abc", value);
    }

    @Test
    public void testExtractDataUsesColumnToPropertyMappingForTypeConversion() {
        final ColumnDefinition column = mock(ColumnDefinition.class);
        when(mockResultSet.getColumnDefinitions()).thenReturn(mockColumnDefinitions);
        when(mockColumnDefinitions.size()).thenReturn(1);
        when(mockColumnDefinitions.get(0)).thenReturn(column);
        when(column.getName()).thenReturn(com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("order_count"));
        when(mockResultSet.iterator()).thenAnswer(invocation -> Arrays.asList(mockRow).iterator());
        when(mockRow.getObject(0)).thenReturn(7L);

        final Dataset dataset = CassandraExecutor.extractData(mockResultSet, TestEntity.class);
        assertEquals(Integer.valueOf(7), dataset.getColumn("order_count").get(0));
    }

    @Test
    public void testRowMappingTargetClassIsRejectedAsAnIllegalArgument() {
        // The target/value class is consumed by the abacus row-mapping layer, not by the driver,
        // so a null is rejected up front rather than surfacing as an NPE (or a silent Object[] mapping)
        // once a row is read.
        assertThrows(IllegalArgumentException.class, () -> executor.findFirst((Class<Object>) null, "SELECT name FROM test"));
        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleValue((Class<Object>) null, "SELECT name FROM test"));
        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleNonNull((Class<Object>) null, "SELECT name FROM test"));
        assertThrows(IllegalArgumentException.class, () -> executor.list((Class<Object>) null, "SELECT name FROM test"));
        assertThrows(IllegalArgumentException.class, () -> executor.stream((Class<Object>) null, "SELECT name FROM test"));

        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(mockResultSet, (Class<Object>) null));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(mockRow, (Class<Object>) null));
    }

    @Test
    public void testSliceN_udtCodecMapDecodeReadsCaseDistinctFieldsByPosition() {
        // UDT fields "Val" and val differ only by case. Reading a field by its internal name goes through the driver's
        // CQL-form (case-insensitive) lookup, so both map entries used to receive the first field's value
        // ({Val=1, val=1}, reproduced against a live Cassandra).
        final com.datastax.oss.driver.api.core.type.UserDefinedType userType = new com.datastax.oss.driver.internal.core.type.DefaultUserDefinedType(
                com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("ks"), com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("case_type"),
                false,
                List.of(com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("Val"), com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("val")),
                List.of(com.datastax.oss.driver.api.core.type.DataTypes.INT, com.datastax.oss.driver.api.core.type.DataTypes.INT));
        final CassandraExecutor.UDTCodec<Map> mapCodec = CassandraExecutor.UDTCodec.create(userType, Map.class);

        final Map<?, ?> decoded = mapCodec.decode(mapCodec.encode(Map.of("Val", 1, "val", 2), ProtocolVersion.V4), ProtocolVersion.V4);

        assertEquals(1, decoded.get("Val"));
        assertEquals(2, decoded.get("val"));
    }

    @Test
    public void testToEntity() {
        // Setup mock data
        when(mockRow.getColumnDefinitions()).thenReturn(mockColumnDefinitions);
        when(mockColumnDefinitions.size()).thenReturn(2);
        when(mockColumnDefinitions.get(0)).thenReturn(mock(com.datastax.oss.driver.api.core.cql.ColumnDefinition.class));
        when(mockColumnDefinitions.get(1)).thenReturn(mock(com.datastax.oss.driver.api.core.cql.ColumnDefinition.class));
        when(mockColumnDefinitions.get(0).getName()).thenReturn(com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("id"));
        when(mockColumnDefinitions.get(1).getName()).thenReturn(com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("name"));
        when(mockRow.getObject(0)).thenReturn(1L);
        when(mockRow.getObject(1)).thenReturn("test");

        TestEntity entity = CassandraExecutor.toEntity(mockRow, TestEntity.class);
        assertNotNull(entity);
    }

    @Test
    public void testToList() {
        // Setup mock data
        List<Row> rows = Arrays.asList(mockRow);
        when(mockResultSet.all()).thenReturn(rows);
        when(mockResultSet.iterator()).thenAnswer(invocation -> rows.iterator());
        when(mockResultSet.getColumnDefinitions()).thenReturn(mockColumnDefinitions);
        when(mockColumnDefinitions.size()).thenReturn(1);
        when(mockColumnDefinitions.get(0)).thenReturn(mockColumnDef);
        when(mockColumnDef.getName()).thenReturn(com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("id"));
        when(mockRow.getColumnDefinitions()).thenReturn(mockColumnDefinitions);

        // Test with Row class
        List<Row> rowList = CassandraExecutor.toList(mockResultSet, Row.class);
        assertEquals(1, rowList.size());

        // Test with other target class
        List<TestEntity> entityList = CassandraExecutor.toList(mockResultSet, TestEntity.class);
        assertNotNull(entityList);
    }

    @Test
    public void testToListObjectClassReturnsRawRows() {
        // Object.class is assignable from Row, so toList returns the raw driver Row objects
        // (passthrough) without mapping or first-column extraction.
        when(mockResultSet.iterator()).thenReturn(List.of(mockRow).iterator());

        final List<Object> result = CassandraExecutor.toList(mockResultSet, Object.class);

        assertEquals(1, result.size());
        org.junit.jupiter.api.Assertions.assertSame(mockRow, result.get(0));
    }

    @Test
    public void testToMap() {
        // Setup mock data
        when(mockRow.getColumnDefinitions()).thenReturn(mockColumnDefinitions);
        when(mockColumnDefinitions.size()).thenReturn(2);
        when(mockColumnDefinitions.get(0)).thenReturn(mock(com.datastax.oss.driver.api.core.cql.ColumnDefinition.class));
        when(mockColumnDefinitions.get(1)).thenReturn(mock(com.datastax.oss.driver.api.core.cql.ColumnDefinition.class));
        when(mockColumnDefinitions.get(0).getName()).thenReturn(com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("id"));
        when(mockColumnDefinitions.get(1).getName()).thenReturn(com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("name"));
        when(mockRow.getObject(0)).thenReturn(1L);
        when(mockRow.getObject(1)).thenReturn("test");

        // Test default toMap
        Map<String, Object> map1 = CassandraExecutor.toMap(mockRow);
        assertNotNull(map1);
        assertEquals(2, map1.size());

        // Test toMap with supplier
        Map<String, Object> map2 = CassandraExecutor.toMap(mockRow, HashMap::new);
        assertNotNull(map2);
        assertEquals(2, map2.size());
    }

    @Test
    public void testToMapPropagatesColumnDecodingFailure() {
        when(mockRow.getColumnDefinitions()).thenReturn(mockColumnDefinitions);
        when(mockColumnDefinitions.size()).thenReturn(1);
        when(mockColumnDefinitions.get(0)).thenReturn(mockColumnDef);
        when(mockColumnDef.getName()).thenReturn(com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("payload"));
        final IllegalStateException failure = new IllegalStateException("column codec failed");
        when(mockRow.getObject(0)).thenThrow(failure);

        assertSame(failure, assertThrows(IllegalStateException.class, () -> CassandraExecutor.toMap(mockRow)));
        assertSame(failure, assertThrows(IllegalStateException.class, () -> CassandraExecutor.toMap(mockRow, HashMap::new)));
    }

    @Test
    public void testTypedArrayRowTargetConvertsColumnValuesToComponentType() {
        // Typed array targets (documented alongside Object[]) used to store the raw driver value, so an int column
        // read into String[]/Long[] threw ArrayStoreException (reproduced against a live Cassandra).
        when(mockResultSet.getColumnDefinitions()).thenReturn(mockColumnDefinitions);
        when(mockColumnDefinitions.size()).thenReturn(2);
        when(mockResultSet.iterator()).thenAnswer(invocation -> List.of(mockRow).iterator());
        when(mockRow.getObject(0)).thenReturn(1);
        when(mockRow.getObject(1)).thenReturn(null);
        // A driver row carries its result set's ColumnDefinitions; a row with other definitions is read by its own (readRow).
        when(mockRow.getColumnDefinitions()).thenReturn(mockColumnDefinitions);

        final List<String[]> strings = CassandraExecutor.toList(mockResultSet, String[].class);
        assertEquals(1, strings.size());
        assertEquals(Arrays.asList("1", null), Arrays.asList(strings.get(0)));

        final List<Object[]> objects = CassandraExecutor.toList(mockResultSet, Object[].class);
        assertEquals(Arrays.asList(1, null), Arrays.asList(objects.get(0)));

        // Single-row path (findFirst/gett) goes through readRow.
        when(mockResultSet.iterator()).thenReturn(List.of(mockRow).iterator());
        final Long[] longs = executor.fetchOnlyOne(Long[].class, mockResultSet);
        assertEquals(Arrays.asList(1L, null), Arrays.asList(longs));
    }

    // Queries and results

    @Test
    public void testAsyncFindFirst() {
        // Setup mock data
        when(mockSession.prepare(anyString())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.bind(any(Object[].class))).thenReturn(mockBoundStatement);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(CompletableFuture.completedFuture(mockAsyncResultSet));

        ContinuableFuture<Optional<TestEntity>> future = executor.async().findFirst(TestEntity.class, "SELECT * FROM test", new Object[0]);
        assertNotNull(future);
    }

    @Test
    public void testAsyncGet() {
        // Setup mock data
        when(mockSession.prepare(anyString())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.bind(any(Object[].class))).thenReturn(mockBoundStatement);
        stubSingleBigintParameter();
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(CompletableFuture.completedFuture(mockAsyncResultSet));

        ContinuableFuture<Optional<TestEntity>> future = executor.async().get(TestEntity.class, Arrays.asList("id"), Filters.eq("id", 1L));
        assertNotNull(future);
    }

    @Test
    public void testAsyncGett() {
        // Setup mock data
        when(mockSession.prepare(anyString())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.bind(any(Object[].class))).thenReturn(mockBoundStatement);
        stubSingleBigintParameter();
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(CompletableFuture.completedFuture(mockAsyncResultSet));

        ContinuableFuture<TestEntity> future = executor.async().gett(TestEntity.class, Arrays.asList("id"), Filters.eq("id", 1L));
        assertNotNull(future);
    }

    @Test
    public void testAsyncQueryForSingleNonNull() {
        // Setup mock data
        when(mockSession.prepare(anyString())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.bind(any(Object[].class))).thenReturn(mockBoundStatement);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(CompletableFuture.completedFuture(mockAsyncResultSet));

        ContinuableFuture<Optional<String>> future = executor.async().queryForSingleNonNull(String.class, "SELECT name FROM test", new Object[0]);
        assertNotNull(future);
    }

    @Test
    public void testAsyncqueryForSingleValue() {
        // Setup mock data
        when(mockSession.prepare(anyString())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.bind(any(Object[].class))).thenReturn(mockBoundStatement);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(CompletableFuture.completedFuture(mockAsyncResultSet));

        ContinuableFuture<Nullable<String>> future = executor.async().queryForSingleValue(String.class, "SELECT name FROM test", new Object[0]);
        assertNotNull(future);
    }

    @Test
    public void testAsyncStream() {
        // Setup mock data
        when(mockSession.prepare(anyString())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.bind(any(Object[].class))).thenReturn(mockBoundStatement);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(CompletableFuture.completedFuture(mockAsyncResultSet));

        // Test asyncStream with query and parameters
        ContinuableFuture<Stream<Object[]>> future1 = executor.async().stream("SELECT * FROM test", new Object[0]);
        assertNotNull(future1);

        // Test asyncStream with BiFunction rowMapper
        ContinuableFuture<Stream<TestEntity>> future2 = executor.async().stream("SELECT * FROM test", (columnDefs, row) -> new TestEntity(), new Object[0]);
        assertNotNull(future2);
    }

    @Test
    public void testAsyncStreamWithStatement() {
        // Setup mock data
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(CompletableFuture.completedFuture(mockAsyncResultSet));

        ContinuableFuture<Stream<TestEntity>> future = executor.async().stream(mockBoundStatement, (columnDefs, row) -> new TestEntity());
        assertNotNull(future);
    }

    @Test
    public void testCoverageCS_sqlTimeTargetOnLaterRowsStreamFindFirstAndSingleNonNull() {
        // N.convert(LocalTime, java.sql.Time) parses the text and rejects a fractional second or a whole minute. The single-value
        // row mapper converts later rows (and a leading null) on a separate branch from the first row; stream, findFirst and
        // queryForSingleNonNull are separate read paths as well.
        final java.time.LocalTime fractional = java.time.LocalTime.of(1, 2, 3, 456_789_000);
        final java.time.LocalTime wholeMinute = java.time.LocalTime.of(12, 30);
        final java.text.SimpleDateFormat timeFormat = new java.text.SimpleDateFormat("HH:mm:ss.SSS");
        final List<String> expected = Arrays.asList(null, "01:02:03.456", "00:00:00.000", "12:30:00.000");
        final ResultSet withLeadingNull = coverageCSTimeResultSet(null, fractional, java.time.LocalTime.MIDNIGHT, wholeMinute);
        final ResultSet firstFractional = coverageCSTimeResultSet(fractional, wholeMinute);
        when(mockSession.prepare(anyString())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.bind(any(Object[].class))).thenReturn(mockBoundStatement);
        when(mockSession.execute(any(Statement.class))).thenReturn(withLeadingNull, withLeadingNull, firstFractional, firstFractional, firstFractional);

        assertEquals(expected,
                CassandraExecutor.toList(withLeadingNull, java.sql.Time.class).stream().map(t -> t == null ? null : timeFormat.format(t)).toList());
        assertEquals(expected, executor.list(java.sql.Time.class, "SELECT t FROM times").stream().map(t -> t == null ? null : timeFormat.format(t)).toList());
        assertEquals(expected, executor.stream(java.sql.Time.class, "SELECT t FROM times").map(t -> t == null ? null : timeFormat.format(t)).toList());
        assertEquals("01:02:03.456", timeFormat.format(executor.findFirst(java.sql.Time.class, "SELECT t FROM times").get()));
        assertEquals("01:02:03.456", timeFormat.format(executor.queryForSingleNonNull(java.sql.Time.class, "SELECT t FROM times").get()));
        assertEquals(Arrays.asList("01:02:03.456", "12:30:00.000"),
                executor.list(java.sql.Time.class, "SELECT t FROM times").stream().map(timeFormat::format).toList());
    }

    @Test
    public void testExecuteRejectsParametersForParameterlessQuery() {
        final String query = "SELECT * FROM parameterless_query";
        when(mockSession.prepare(query)).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.getVariableDefinitions()).thenReturn(mockColumnDefinitions);
        when(mockColumnDefinitions.size()).thenReturn(0);

        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> executor.execute(query, 1L));
        assertTrue(ex.getMessage().contains("expected 0 but got 1"), ex.getMessage());
    }

    @Test
    public void testFindFirst() {
        // Setup mock data
        when(mockSession.prepare(anyString())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.bind(any(Object[].class))).thenReturn(mockBoundStatement);
        stubSingleBigintParameter();
        when(mockColumnDef.getName()).thenReturn(com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("id"));
        when(mockSession.execute(any(Statement.class))).thenReturn(mockResultSet);
        when(mockResultSet.one()).thenReturn(mockRow);
        when(mockRow.getColumnDefinitions()).thenReturn(mockColumnDefinitions);

        Optional<TestEntity> result = executor.findFirst(TestEntity.class, "SELECT * FROM test WHERE id = ?", 1L);
        assertTrue(result.isPresent());
    }

    @Test
    public void testFindFirst_singleColumnNullValue_throwsNullPointerException() {
        // Separate column-defs mock for the result-set side, so we don't have
        // to set up bound-statement variable types.
        ColumnDefinitions rowCols = mock(ColumnDefinitions.class);
        when(rowCols.size()).thenReturn(1);

        when(mockSession.prepare(anyString())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.bind(any(Object[].class))).thenReturn(mockBoundStatement);
        stubSingleBigintParameter();
        when(mockSession.execute(any(Statement.class))).thenReturn(mockResultSet);
        when(mockResultSet.one()).thenReturn(mockRow);
        when(mockRow.getColumnDefinitions()).thenReturn(rowCols);
        when(mockRow.getObject(0)).thenReturn(null);

        assertThrows(NullPointerException.class, () -> executor.findFirst(String.class, "SELECT name FROM test WHERE id = ?", 1L));
    }

    @Test
    public void testGett() throws DuplicateResultException {
        // Setup mock data
        when(mockSession.prepare(anyString())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.bind(any(Object[].class))).thenReturn(mockBoundStatement);
        stubSingleBigintParameter();
        when(mockColumnDef.getName()).thenReturn(com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("id"));
        when(mockSession.execute(any(Statement.class))).thenReturn(mockResultSet);
        when(mockResultSet.iterator()).thenReturn(Arrays.asList(mockRow).iterator());
        when(mockRow.getColumnDefinitions()).thenReturn(mockColumnDefinitions);

        // Test gett with selectPropNames and whereClause
        TestEntity result = executor.gett(TestEntity.class, Arrays.asList("id", "name"), Filters.eq("id", 1L));
        assertNotNull(result);
    }

    @Test
    public void testQueryForSingleNonNull() {
        // Setup mock data
        when(mockSession.prepare(anyString())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.bind(any(Object[].class))).thenReturn(mockBoundStatement);
        stubSingleBigintParameter();
        when(mockSession.execute(any(Statement.class))).thenReturn(mockResultSet);
        when(mockResultSet.one()).thenReturn(mockRow);
        when(mockRow.getObject(0)).thenReturn("test");

        Optional<String> result = executor.queryForSingleNonNull(String.class, "SELECT name FROM test WHERE id = ?", 1L);
        assertTrue(result.isPresent());
        assertEquals("test", result.get());
    }

    @Test
    public void testQueryForSingleNonNull_nullValue_throwsNullPointerException() {
        when(mockSession.prepare(anyString())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.bind(any(Object[].class))).thenReturn(mockBoundStatement);
        stubSingleBigintParameter();
        when(mockSession.execute(any(Statement.class))).thenReturn(mockResultSet);
        when(mockResultSet.one()).thenReturn(mockRow);
        when(mockRow.getObject(0)).thenReturn(null);

        assertThrows(NullPointerException.class, () -> executor.queryForSingleNonNull(String.class, "SELECT name FROM test WHERE id = ?", 1L));
    }

    @Test
    public void testqueryForSingleValue() {
        // Setup mock data
        when(mockSession.prepare(anyString())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.bind(any(Object[].class))).thenReturn(mockBoundStatement);
        stubSingleBigintParameter();
        when(mockSession.execute(any(Statement.class))).thenReturn(mockResultSet);
        when(mockResultSet.one()).thenReturn(mockRow);
        when(mockRow.getObject(0)).thenReturn("test");

        Nullable<String> result = executor.queryForSingleValue(String.class, "SELECT name FROM test WHERE id = ?", 1L);
        assertTrue(result.isPresent());
        assertEquals("test", result.get());
    }

    @Test
    public void testSliceN_blobColumnReadIntoByteArrayTargetsKeepsBytes() {
        final ColumnDefinitions cols = mock(ColumnDefinitions.class);
        final ColumnDefinition dataCol = mock(ColumnDefinition.class);
        when(cols.size()).thenReturn(1);
        when(cols.get(0)).thenReturn(dataCol);
        when(dataCol.getName()).thenReturn(com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("data"));
        when(mockRow.getColumnDefinitions()).thenReturn(cols);
        when(mockRow.getObject(0)).thenAnswer(invocation -> ByteBuffer.wrap(new byte[] { 4, 5 }));
        when(mockResultSet.getColumnDefinitions()).thenReturn(cols);
        when(mockResultSet.iterator()).thenAnswer(invocation -> Arrays.asList(mockRow).iterator());

        // toEntity: byte[] bean property
        org.junit.jupiter.api.Assertions.assertArrayEquals(new byte[] { 4, 5 }, CassandraExecutor.toEntity(mockRow, SliceNBlobEntity.class).getData());

        // readFirstColumn (queryForSingleValue family) and single-value row mapping (list/findFirst/stream)
        org.junit.jupiter.api.Assertions.assertArrayEquals(new byte[] { 4, 5 }, executor.readFirstColumn(mockRow, byte[].class));
        org.junit.jupiter.api.Assertions.assertArrayEquals(new byte[] { 4, 5 }, CassandraExecutor.toList(mockResultSet, byte[].class).get(0));

        // extractData with an entity whose matching property is byte[]
        final Dataset ds = CassandraExecutor.extractData(mockResultSet, SliceNBlobEntity.class);
        org.junit.jupiter.api.Assertions.assertArrayEquals(new byte[] { 4, 5 }, (byte[]) ds.getColumn("data").get(0));
    }

    @Test
    public void testSliceN_emptyParameterContainerForParameterlessQueryBindsNothing() {
        // An empty Map/Collection/array supplies zero parameters, which matches a query without bind markers; the
        // container itself used to be counted as one value ("expected 0 but got 1", reproduced against a live Cassandra).
        final String query = "SELECT * FROM parameterless_query";
        when(mockSession.prepare(query)).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.getVariableDefinitions()).thenReturn(mockColumnDefinitions);
        when(mockColumnDefinitions.size()).thenReturn(0);
        final Object[][] bound = new Object[1][];
        when(mockPreparedStatement.bind(any(Object[].class))).thenAnswer(invocation -> {
            bound[0] = (Object[]) invocation.getRawArguments()[0];
            return mockBoundStatement;
        });

        for (final Object emptyContainer : new Object[] { new HashMap<String, Object>(), List.of(), new Object[0] }) {
            bound[0] = null;
            assertSame(mockBoundStatement, executor.prepareStatement(query, emptyContainer));
            assertEquals(0, bound[0].length);
        }

        // A non-empty container or a scalar is still rejected for a parameterless query.
        assertThrows(IllegalArgumentException.class, () -> executor.prepareStatement(query, List.of(1L)));
        assertThrows(IllegalArgumentException.class, () -> executor.prepareStatement(query, 1L));
    }

    @Test
    public void testStream() {
        // Setup mock data
        when(mockSession.prepare(anyString())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.bind(any(Object[].class))).thenReturn(mockBoundStatement);
        when(mockSession.execute(any(Statement.class))).thenReturn(mockResultSet);
        when(mockResultSet.iterator()).thenReturn(Arrays.asList(mockRow).iterator());

        // Test stream with BiFunction rowMapper
        Stream<TestEntity> stream = executor.stream("SELECT * FROM test", (columnDefs, row) -> new TestEntity(), new Object[0]);
        assertNotNull(stream);
        assertEquals(1, stream.count());
    }

    @Test
    public void testStreamWithStatement() {
        // Setup mock data
        when(mockSession.execute(any(Statement.class))).thenReturn(mockResultSet);
        when(mockResultSet.iterator()).thenReturn(Arrays.asList(mockRow).iterator());

        Stream<TestEntity> stream = executor.stream(mockBoundStatement, (columnDefs, row) -> new TestEntity());
        assertNotNull(stream);
        assertEquals(1, stream.count());
    }

    @Test
    public void testUdtBlobFieldsAcceptByteArraysInBeansMapsAndLists() {
        final com.datastax.oss.driver.api.core.type.UserDefinedType userType = new com.datastax.oss.driver.internal.core.type.DefaultUserDefinedType(
                com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("ks"), com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("blob_type"),
                false, List.of(com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("data")),
                List.of(com.datastax.oss.driver.api.core.type.DataTypes.BLOB));
        final CassandraExecutor.UDTCodec<SliceNBlobEntity> beanCodec = CassandraExecutor.UDTCodec.create(userType, SliceNBlobEntity.class);
        final CassandraExecutor.UDTCodec<Map> mapCodec = CassandraExecutor.UDTCodec.create(userType, Map.class);
        final CassandraExecutor.UDTCodec<List> listCodec = CassandraExecutor.UDTCodec.create(userType, List.class);

        for (final byte[] bytes : new byte[][] { new byte[0], { 1, 2, 3 } }) {
            final SliceNBlobEntity bean = new SliceNBlobEntity();
            bean.setData(bytes);
            org.junit.jupiter.api.Assertions.assertArrayEquals(bytes,
                    beanCodec.decode(beanCodec.encode(bean, ProtocolVersion.V4), ProtocolVersion.V4).getData());
            assertEquals(ByteBuffer.wrap(bytes), mapCodec.decode(mapCodec.encode(Map.of("data", bytes), ProtocolVersion.V4), ProtocolVersion.V4).get("data"));
            assertEquals(ByteBuffer.wrap(bytes), listCodec.decode(listCodec.encode(List.of(bytes), ProtocolVersion.V4), ProtocolVersion.V4).get(0));
            org.junit.jupiter.api.Assertions.assertArrayEquals(bytes, beanCodec.parse(beanCodec.format(bean)).getData());
        }

        final ByteBuffer buffer = ByteBuffer.wrap(new byte[] { 9, 4, 5 });
        buffer.position(1);
        assertEquals(ByteBuffer.wrap(new byte[] { 4, 5 }),
                mapCodec.decode(mapCodec.encode(Map.of("data", buffer), ProtocolVersion.V4), ProtocolVersion.V4).get("data"));
        assertEquals(1, buffer.position());
        assertNull(beanCodec.decode(beanCodec.encode(new SliceNBlobEntity(), ProtocolVersion.V4), ProtocolVersion.V4).getData());
    }

    @Test
    public void testVerifyCS_valueTypeParametersWithGettersAreBoundAsValues() {
        when(mockSession.getContext().getCodecRegistry())
                .thenReturn(new com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry("verify-cs-value-params"));
        final CassandraExecutor codecExecutor = new CassandraExecutor(mockSession);

        // A Calendar subclass (abacus handles every Calendar as a value) is converted to the timestamp column's Instant.
        final Object[][] tsBound = verifyCSPrepare("SELECT * FROM ev WHERE ts = ?", "ts", com.datastax.oss.driver.api.core.type.DataTypes.TIMESTAMP);
        final java.util.GregorianCalendar calendarSubclass = new java.util.GregorianCalendar() {
        };
        calendarSubclass.setTimeInMillis(1_600_000_000_000L);
        codecExecutor.prepareStatement("SELECT * FROM ev WHERE ts = ?", calendarSubclass);
        assertEquals(Arrays.asList(java.time.Instant.ofEpochMilli(1_600_000_000_000L)), Arrays.asList(tsBound[0]));

        // A heap or direct ByteBuffer is one positional value, not a bean of named values: too few values for two markers
        // (it was read as a bean and failed with "Missing required parameter: 'a'").
        final String twoBlobs = "SELECT * FROM blobs WHERE a = ? AND b = ?";
        verifyCSPrepare(twoBlobs, "a", com.datastax.oss.driver.api.core.type.DataTypes.BLOB, "b", com.datastax.oss.driver.api.core.type.DataTypes.BLOB);

        for (final ByteBuffer buffer : List.of(ByteBuffer.wrap(new byte[] { 1 }), ByteBuffer.allocateDirect(1))) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> codecExecutor.prepareStatement(twoBlobs, buffer));
            assertTrue(e.getMessage().startsWith("Not enough parameters for parameterized query: expected 2 but got 1"), e.getMessage());
        }

        // Beans and records still supply named values.
        final String byKey = "SELECT * FROM t WHERE id = ? AND name = ?";
        final Object[][] keyBound = verifyCSPrepare(byKey, "id", com.datastax.oss.driver.api.core.type.DataTypes.BIGINT, "name",
                com.datastax.oss.driver.api.core.type.DataTypes.TEXT);
        final TestEntity entity = new TestEntity();
        entity.setId(7L);
        entity.setName("n");
        codecExecutor.prepareStatement(byKey, entity);
        assertEquals(Arrays.asList(7L, "n"), Arrays.asList(keyBound[0]));
        codecExecutor.prepareStatement(byKey, new VerifyCSKey(8L, "r"));
        assertEquals(Arrays.asList(8L, "r"), Arrays.asList(keyBound[0]));
    }

    // Resource lifecycle

    @Test
    public void tryWithResourcesClosesTheSessionOnFailure() {
        final IllegalStateException expected = new IllegalStateException("mapper failed");
        final IllegalStateException thrown = assertThrows(IllegalStateException.class, () -> {
            try (CassandraExecutor owned = executor) {
                assertSame(mockSession, owned.session());
                throw expected;
            }
        });

        assertSame(expected, thrown);
        verify(mockSession).close();
    }

    @Test
    public void testClose() {
        when(mockSession.isClosed()).thenReturn(false);
        executor.close();
        verify(mockSession, times(1)).close();
    }

    // Additional contracts

    @Test
    public void testNullFunctionalInterfaceArguments() {
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toMap((Row) null, null));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toMap(mock(Row.class), null));
        assertThrows(IllegalArgumentException.class, () -> executor.stream("SELECT * FROM test", (BiFunction<ColumnDefinitions, Row, Object>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.stream((Statement<?>) null, (BiFunction<ColumnDefinitions, Row, Object>) null));
    }

    /** A null required argument of the v4 executor's public API is rejected with IllegalArgumentException, not NullPointerException. */
    @Test
    public void testNullRequiredArgumentsThrowIAE() {
        assertThrows(IllegalArgumentException.class, () -> new CassandraExecutor(null, null, null, null));
        assertThrows(IllegalArgumentException.class, () -> executor.registerTypeCodec(null));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.registerTypeCodec((MutableCodecRegistry) null, TestEntity.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.registerTypeCodec(mockCodecRegistry, null));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.extractData((ResultSet) null));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.extractData((ResultSet) null, TestEntity.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList((ResultSet) null, TestEntity.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity((Row) null, TestEntity.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toMap((Row) null));
        assertThrows(IllegalArgumentException.class, () -> executor.execute((Statement<?>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.gett(null, "id-1"));
        assertThrows(IllegalArgumentException.class, () -> executor.exists((Class<?>) null, Filters.eq("id", 1)));
        assertThrows(IllegalArgumentException.class,
                () -> CassandraExecutor.UDTCodec.create((com.datastax.oss.driver.api.core.type.UserDefinedType) null, (Class<Object>) null));
        assertThrows(IllegalArgumentException.class,
                () -> CassandraExecutor.UDTCodec.create((com.datastax.oss.driver.api.core.session.Session) null, "ks", "udt", Map.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.UDTCodec.create(mockSession, null, "udt", Map.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.UDTCodec.create(mockSession, "ks", null, Map.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.UDTCodec.create(mockSession, "ks", "udt", null));

        assertThrows(IllegalArgumentException.class,
                () -> CassandraExecutor.UDTCodec.create((com.datastax.oss.driver.api.core.type.UserDefinedType) null, Map.class));
    }

    @Test
    public void testAsyncExecute() {
        // Setup mock data
        when(mockSession.prepare(anyString())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.bind(any(Object[].class))).thenReturn(mockBoundStatement);
        when(mockPreparedStatement.getVariableDefinitions()).thenReturn(mockColumnDefinitions);
        when(mockColumnDefinitions.size()).thenReturn(1);
        when(mockColumnDefinitions.get(0)).thenReturn(mockColumnDef);
        when(mockColumnDef.getType()).thenReturn(mockDataType);
        when(mockDataType.getProtocolCode()).thenReturn(ProtocolConstants.DataType.BIGINT);
        // lenient: a named Map keyed by the marker name now goes straight to named binding without a codec lookup
        org.mockito.Mockito.lenient().when(mockCodecRegistry.codecFor(any(DataType.class))).thenReturn(mockTypeCodec);
        when(mockSession.executeAsync(any(Statement.class))).thenReturn(CompletableFuture.completedFuture(mockAsyncResultSet));

        // Test asyncExecute with query only
        ContinuableFuture<ResultSet> future1 = executor.async().execute("SELECT * FROM test");
        assertNotNull(future1);

        // Test asyncExecute with parameters
        ContinuableFuture<ResultSet> future2 = executor.async().execute("SELECT * FROM test WHERE id = ?", 1L);
        assertNotNull(future2);

        // Test asyncExecute with Map parameters
        Map<String, Object> params = new HashMap<>();
        params.put("id", 1L);
        ContinuableFuture<ResultSet> future3 = executor.async().execute("SELECT * FROM test WHERE id = :id", params);
        assertNotNull(future3);

        // Test asyncExecute with Statement
        ContinuableFuture<ResultSet> future4 = executor.async().execute(mockBoundStatement);
        assertNotNull(future4);
    }

    @Test
    public void testAsyncExecuteWithSingleEntryMapStillUsesNamedBinding() {
        when(mockSession.prepare(anyString())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.getVariableDefinitions()).thenReturn(mockColumnDefinitions);
        when(mockColumnDefinitions.size()).thenReturn(2);

        final Map<String, Object> params = new HashMap<>();
        params.put("firstName", "John");

        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                () -> executor.async().execute("SELECT * FROM test WHERE first_name = :firstName AND last_name = :lastName", params));

        assertTrue(ex.getMessage().contains("Missing required parameter"));
    }

    @Test
    public void testEntityParameterBindingResolvesColumnAnnotatedProperty() {
        // A bean bound as the parameter source resolves a driver variable named by @Column ("cnt") through the
        // column-to-property mapping, as toEntity/extractData already do, instead of failing as a missing parameter.
        final MutableCodecRegistry registry = new com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry("column-annotation-test");
        when(mockSession.getContext().getCodecRegistry()).thenReturn(registry);
        final CassandraExecutor codecExecutor = new CassandraExecutor(mockSession);
        final String query = "INSERT INTO renamed_columns (id, cnt) VALUES (?, ?)";
        final ColumnDefinition idDef = mock(ColumnDefinition.class);
        final ColumnDefinition cntDef = mock(ColumnDefinition.class);
        when(mockSession.prepare(query)).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.getVariableDefinitions()).thenReturn(mockColumnDefinitions);
        when(mockColumnDefinitions.size()).thenReturn(2);
        when(mockColumnDefinitions.get(0)).thenReturn(idDef);
        when(mockColumnDefinitions.get(1)).thenReturn(cntDef);
        when(idDef.getType()).thenReturn(com.datastax.oss.driver.api.core.type.DataTypes.BIGINT);
        when(idDef.getName()).thenReturn(com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("id"));
        when(cntDef.getType()).thenReturn(com.datastax.oss.driver.api.core.type.DataTypes.INT);
        when(cntDef.getName()).thenReturn(com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("cnt"));
        final Object[][] bound = new Object[1][];
        when(mockPreparedStatement.bind(any(Object[].class))).thenAnswer(invocation -> {
            bound[0] = (Object[]) invocation.getRawArguments()[0];
            return mockBoundStatement;
        });
        final RenamedColumnEntity entity = new RenamedColumnEntity();
        entity.setId(7L);
        entity.setOrderCount(3);

        codecExecutor.prepareStatement(query, entity);

        assertEquals(2, bound[0].length);
        assertEquals(7L, bound[0][0]);
        assertEquals(3, bound[0][1]);

        // A variable that matches neither a property nor a @Column name is still reported as missing.
        when(cntDef.getName()).thenReturn(com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("no_such_column"));
        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> codecExecutor.prepareStatement(query, entity));
        assertTrue(ex.getMessage().contains("no_such_column"), ex.getMessage());
    }

    @Test
    public void testExecute() {
        // Setup mock data
        when(mockSession.prepare(anyString())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.bind(any(Object[].class))).thenReturn(mockBoundStatement);
        when(mockPreparedStatement.getVariableDefinitions()).thenReturn(mockColumnDefinitions);
        when(mockColumnDefinitions.size()).thenReturn(1);
        when(mockColumnDefinitions.get(0)).thenReturn(mockColumnDef);
        when(mockColumnDef.getType()).thenReturn(mockDataType);
        when(mockDataType.getProtocolCode()).thenReturn(ProtocolConstants.DataType.BIGINT);
        // lenient: a named Map keyed by the marker name now goes straight to named binding without a codec lookup
        org.mockito.Mockito.lenient().when(mockCodecRegistry.codecFor(any(DataType.class))).thenReturn(mockTypeCodec);
        when(mockSession.execute(any(Statement.class))).thenReturn(mockResultSet);

        // Test execute with query only
        ResultSet result1 = executor.execute("SELECT * FROM test");
        assertNotNull(result1);

        // Test execute with parameters
        ResultSet result2 = executor.execute("SELECT * FROM test WHERE id = ?", 1L);
        assertNotNull(result2);

        // Test execute with Map parameters
        Map<String, Object> params = new HashMap<>();
        params.put("id", 1L);
        ResultSet result3 = executor.execute("SELECT * FROM test WHERE id = :id", params);
        assertNotNull(result3);

        // Test execute with Statement
        ResultSet result4 = executor.execute(mockBoundStatement);
        assertNotNull(result4);
    }

    @Test
    public void testExecuteRejectsTooManyPositionalParameters() {
        final String query = "SELECT * FROM one_parameter_query WHERE id = ?";
        when(mockSession.prepare(query)).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.getVariableDefinitions()).thenReturn(mockColumnDefinitions);
        when(mockColumnDefinitions.size()).thenReturn(1);

        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> executor.execute(query, 1L, 2L));
        assertTrue(ex.getMessage().contains("Too many parameters"), ex.getMessage());
        assertTrue(ex.getMessage().contains("expected 1 but got 2"), ex.getMessage());
    }

    @Test
    public void testExecuteWithSingleEntryMapStillUsesNamedBinding() {
        when(mockSession.prepare(anyString())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.getVariableDefinitions()).thenReturn(mockColumnDefinitions);
        when(mockColumnDefinitions.size()).thenReturn(2);

        final Map<String, Object> params = new HashMap<>();
        params.put("firstName", "John");

        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                () -> executor.execute("SELECT * FROM test WHERE first_name = :firstName AND last_name = :lastName", params));

        assertTrue(ex.getMessage().contains("Missing required parameter"));
    }

    @Test
    public void invalidLaterBatchRowIsRejectedBeforePreparingAnyStatement() {
        final List<Map<String, Object>> props = List.of(Map.of("id", 1L), Map.of());

        assertThrows(IllegalArgumentException.class, () -> executor.prepareBatchInsertStatement(TestEntity.class, props, BatchType.LOGGED));

        verify(mockSession, never()).prepare(anyString());
    }

    @Test
    public void testNamedMapParameterForSingleMapColumnMarkerBindsTheNamedValue() {
        // execute(String, Map) documents the Map as NAME -> VALUE. For a query with one named marker whose column is itself a
        // map type, the Map used to be bound as the column value (a Map is assignable to the map column's Java type), which
        // the driver then failed to encode (ClassCastException against a live Cassandra).
        final MutableCodecRegistry registry = new com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry("named-map-test");
        when(mockSession.getContext().getCodecRegistry()).thenReturn(registry);
        final CassandraExecutor codecExecutor = new CassandraExecutor(mockSession);
        final String namedQuery = "UPDATE t SET m = :m WHERE id = 1";
        final String positionalQuery = "UPDATE t SET m = ? WHERE id = 1";
        when(mockSession.prepare(positionalQuery)).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.getVariableDefinitions()).thenReturn(mockColumnDefinitions);
        when(mockColumnDefinitions.size()).thenReturn(1);
        when(mockColumnDefinitions.get(0)).thenReturn(mockColumnDef);
        when(mockColumnDef.getType()).thenReturn(com.datastax.oss.driver.api.core.type.DataTypes.mapOf(com.datastax.oss.driver.api.core.type.DataTypes.TEXT,
                com.datastax.oss.driver.api.core.type.DataTypes.INT));
        final Object[][] bound = new Object[1][];
        when(mockPreparedStatement.bind(any(Object[].class))).thenAnswer(invocation -> {
            bound[0] = (Object[]) invocation.getRawArguments()[0];
            return mockBoundStatement;
        });
        final Map<String, Integer> columnValue = Map.of("a", 1);

        codecExecutor.prepareStatement(namedQuery, Map.of("m", columnValue));
        assertEquals(1, bound[0].length);
        assertEquals(columnValue, bound[0][0]);

        // A Map that is not keyed by the marker name, or a Map for a positional marker, is still bound as the column value.
        codecExecutor.prepareStatement(namedQuery, columnValue);
        assertSame(columnValue, bound[0][0]);
        final Map<String, Integer> positionalValue = Map.of("m", 5);
        codecExecutor.prepareStatement(positionalQuery, positionalValue);
        assertSame(positionalValue, bound[0][0]);
    }

    @Test
    public void testPrepareStatementCachesResolvedCqlButReturnsFreshBoundStatements() {
        final String firstCql = "SELECT * FROM mapper_cache_first";
        final String secondCql = "SELECT * FROM mapper_cache_second";
        final CqlMapper mapper = new CqlMapper();
        mapper.add("lookup", firstCql);

        final PreparedStatement firstPrepared = mock(PreparedStatement.class);
        final PreparedStatement secondPrepared = mock(PreparedStatement.class);
        final BoundStatement firstBound = mock(BoundStatement.class);
        final BoundStatement nextFirstBound = mock(BoundStatement.class);
        final BoundStatement secondBound = mock(BoundStatement.class);
        when(mockSession.prepare(firstCql)).thenReturn(firstPrepared);
        when(mockSession.prepare(secondCql)).thenReturn(secondPrepared);
        when(firstPrepared.bind(any(Object[].class))).thenReturn(firstBound, nextFirstBound);
        when(secondPrepared.bind(any(Object[].class))).thenReturn(secondBound);

        final CassandraExecutor mappedExecutor = new CassandraExecutor(mockSession, null, mapper);
        assertSame(firstBound, mappedExecutor.prepareStatement("lookup"));
        assertSame(nextFirstBound, mappedExecutor.prepareStatement("lookup"));
        assertNotSame(firstBound, nextFirstBound);
        verify(mockSession, times(1)).prepare(firstCql);

        mapper.remove("lookup");
        mapper.add("lookup", secondCql);

        assertSame(secondBound, mappedExecutor.prepareStatement("lookup"));
        verify(mockSession, times(1)).prepare(secondCql);
    }

    @Test
    public void testPrepareStatementWithoutRequiredParametersThrows() {
        final String query = "SELECT * FROM users WHERE id = ?";

        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> executor.prepareStatement(query));
        assertTrue(ex.getMessage().contains("expected 1"), ex.getMessage());
    }

    @Test
    public void testReadOnlyCodecRegistryIsAcceptedUntilRegistrationIsRequested() {
        final CqlSession session = mock(CqlSession.class);
        final com.datastax.oss.driver.api.core.context.DriverContext context = mock(com.datastax.oss.driver.api.core.context.DriverContext.class);
        final CodecRegistry readOnlyRegistry = mock(CodecRegistry.class);
        when(session.getContext()).thenReturn(context);
        when(context.getCodecRegistry()).thenReturn(readOnlyRegistry);

        final CassandraExecutor readOnlyExecutor = new CassandraExecutor(session);
        assertThrows(IllegalStateException.class, () -> readOnlyExecutor.registerTypeCodec(TestEntity.class));
    }

    @Test
    public void testSession() {
        assertEquals(mockSession, executor.session());
    }

    // abacus-common 8.x N.convert maps ByteBuffer -> byte[] to null and byte[] -> ByteBuffer to a buffer whose
    // position == limit, and PropInfo.setPropValue(ByteBuffer into a byte[] property) stores null. Every BLOB
    // read into a byte[] target therefore came back null, and a byte[] bound to a BLOB marker was sent as an
    // empty blob.

    @Test
    public void testSliceN_bindByteArrayToBlobMarkerKeepsAllBytes() {
        final String query = "SELECT * FROM slice_n_blobs WHERE data = ?";
        final Object[][] bound = new Object[1][];
        when(mockSession.prepare(query)).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.getVariableDefinitions()).thenReturn(mockColumnDefinitions);
        when(mockColumnDefinitions.size()).thenReturn(1);
        when(mockColumnDefinitions.get(0)).thenReturn(mockColumnDef);
        when(mockColumnDef.getType()).thenReturn(mockDataType);
        when(mockDataType.getProtocolCode()).thenReturn(ProtocolConstants.DataType.BLOB);
        when(mockCodecRegistry.codecFor(mockDataType)).thenReturn(mockTypeCodec);
        when(mockPreparedStatement.bind(any(Object[].class))).thenAnswer(invocation -> {
            bound[0] = (Object[]) invocation.getRawArguments()[0];
            return mockBoundStatement;
        });

        executor.prepareStatement(query, new byte[] { 1, 2, 3 });

        assertEquals(1, bound[0].length);
        assertEquals(ByteBuffer.wrap(new byte[] { 1, 2, 3 }), bound[0][0]);
        assertEquals(3, ((ByteBuffer) bound[0][0]).remaining());
    }

    @Test
    public void testSliceN_readOnlyPropertyInheritedFromEntitySuperclassIsSkippedOnRead() {
        // abacus-common 8.1.0 lists a getter-only property inherited from an @Entity superclass, so the generated
        // INSERT/SELECT include its column; reading it back used to fail the whole row with UnsupportedOperationException
        // (reproduced against a live Cassandra through list/findFirst/gett/stream).
        final ColumnDefinitions cols = mock(ColumnDefinitions.class);
        final ColumnDefinition nameCol = mock(ColumnDefinition.class);
        final ColumnDefinition displayCol = mock(ColumnDefinition.class);
        when(cols.size()).thenReturn(2);
        when(cols.get(0)).thenReturn(nameCol);
        when(cols.get(1)).thenReturn(displayCol);
        when(nameCol.getName()).thenReturn(com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("name"));
        when(displayCol.getName()).thenReturn(com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("display"));
        when(mockRow.getColumnDefinitions()).thenReturn(cols);
        when(mockRow.getObject(0)).thenReturn("n1");

        final SliceNReadOnlyChild entity = CassandraExecutor.toEntity(mockRow, SliceNReadOnlyChild.class);
        assertEquals("n1", entity.getName());
        assertEquals("computed", entity.getDisplay());
        org.mockito.Mockito.verify(mockRow, org.mockito.Mockito.never()).getObject(1);

        // Same for a UDT decoded into such a bean.
        final com.datastax.oss.driver.api.core.type.UserDefinedType userType = new com.datastax.oss.driver.internal.core.type.DefaultUserDefinedType(
                com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("ks"), com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("ro_type"),
                false,
                List.of(com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("name"),
                        com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("display")),
                List.of(com.datastax.oss.driver.api.core.type.DataTypes.TEXT, com.datastax.oss.driver.api.core.type.DataTypes.TEXT));
        final CassandraExecutor.UDTCodec<SliceNReadOnlyChild> beanCodec = CassandraExecutor.UDTCodec.create(userType, SliceNReadOnlyChild.class);
        final SliceNReadOnlyChild source = new SliceNReadOnlyChild();
        source.setName("n2");

        final SliceNReadOnlyChild decoded = beanCodec.decode(beanCodec.encode(source, ProtocolVersion.V4), ProtocolVersion.V4);
        assertEquals("n2", decoded.getName());
    }

    @Test
    public void testSliceN_singleBeanLikeValueTypeParameterIsBoundPositionally() {
        // Beans.isBeanClass is true for value types such as GregorianCalendar (Calendar.getInstance()) and ByteBuffer, so a
        // single such value was read as a named-parameter bean ("Missing required parameter: 'ts'"), although the same value
        // among two or more positional parameters is converted to the column's Java type and bound.
        final MutableCodecRegistry registry = new com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry("bean-like-value-test");
        when(mockSession.getContext().getCodecRegistry()).thenReturn(registry);
        final CassandraExecutor codecExecutor = new CassandraExecutor(mockSession);
        final String query = "SELECT * FROM ev WHERE ts = ?";
        when(mockSession.prepare(query)).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.getVariableDefinitions()).thenReturn(mockColumnDefinitions);
        when(mockColumnDefinitions.size()).thenReturn(1);
        when(mockColumnDefinitions.get(0)).thenReturn(mockColumnDef);
        org.mockito.Mockito.lenient().when(mockColumnDef.getName()).thenReturn(com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("ts"));
        when(mockColumnDef.getType()).thenReturn(com.datastax.oss.driver.api.core.type.DataTypes.TIMESTAMP);
        final Object[][] bound = new Object[1][];
        when(mockPreparedStatement.bind(any(Object[].class))).thenAnswer(invocation -> {
            bound[0] = (Object[]) invocation.getRawArguments()[0];
            return mockBoundStatement;
        });
        final java.util.Calendar calendar = java.util.Calendar.getInstance();
        calendar.setTimeInMillis(1_600_000_000_000L);

        assertSame(mockBoundStatement, codecExecutor.prepareStatement(query, calendar));

        assertEquals(1, bound[0].length);
        assertEquals(java.time.Instant.ofEpochMilli(1_600_000_000_000L), bound[0][0]);
    }

    @Test
    public void testSliceN_sortedMapWithNonStringKeysForSingleNamedMarkerIsBoundAsValue() {
        // The named-container check probed the Map with the marker's String name; a TreeMap<Integer, String> (the value
        // of a map<int, text> column) threw ClassCastException from containsKey instead of being bound as the value.
        final MutableCodecRegistry registry = new com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry("sorted-map-test");
        when(mockSession.getContext().getCodecRegistry()).thenReturn(registry);
        final CassandraExecutor codecExecutor = new CassandraExecutor(mockSession);
        final String namedQuery = "UPDATE t SET m = :m WHERE id = 1";
        final String positionalQuery = "UPDATE t SET m = ? WHERE id = 1";
        when(mockSession.prepare(positionalQuery)).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.getVariableDefinitions()).thenReturn(mockColumnDefinitions);
        when(mockColumnDefinitions.size()).thenReturn(1);
        when(mockColumnDefinitions.get(0)).thenReturn(mockColumnDef);
        when(mockColumnDef.getType()).thenReturn(com.datastax.oss.driver.api.core.type.DataTypes.mapOf(com.datastax.oss.driver.api.core.type.DataTypes.INT,
                com.datastax.oss.driver.api.core.type.DataTypes.TEXT));
        final Object[][] bound = new Object[1][];
        when(mockPreparedStatement.bind(any(Object[].class))).thenAnswer(invocation -> {
            bound[0] = (Object[]) invocation.getRawArguments()[0];
            return mockBoundStatement;
        });
        final java.util.TreeMap<Integer, String> columnValue = new java.util.TreeMap<>(Map.of(1, "a"));

        codecExecutor.prepareStatement(namedQuery, columnValue);

        assertEquals(1, bound[0].length);
        assertSame(columnValue, bound[0][0]);
    }

    @Test
    public void testSliceN_timeColumnWithFractionalSecondReadsIntoSqlTime() {
        // A CQL time value has nanosecond precision and the driver decodes it as a LocalTime. The abacus conversion to
        // java.sql.Time goes through the text "01:02:03.456" and rejects the fractional second, so reading such a value into
        // a java.sql.Time property/target failed the whole row (so did a time on a whole minute, "01:02"; other whole seconds
        // converted fine).
        final java.time.LocalTime localTime = java.time.LocalTime.of(1, 2, 3, 456_789_000);
        final long expectedMillis = java.sql.Time.valueOf(java.time.LocalTime.of(1, 2, 3)).getTime() + 456;
        final ColumnDefinitions cols = mock(ColumnDefinitions.class);
        final ColumnDefinition timeCol = mock(ColumnDefinition.class);
        when(cols.size()).thenReturn(1);
        when(cols.get(0)).thenReturn(timeCol);
        when(timeCol.getName()).thenReturn(com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("t"));
        when(mockRow.getColumnDefinitions()).thenReturn(cols);
        when(mockRow.getObject(0)).thenReturn(localTime);

        assertEquals(expectedMillis, CassandraExecutor.toEntity(mockRow, SliceNTimeBean.class).getT().getTime());

        // Single-value targets (findFirst/gett/list/queryForSingleValue) convert through the same helper.
        when(mockResultSet.getColumnDefinitions()).thenReturn(cols);
        when(mockResultSet.iterator()).thenAnswer(invocation -> List.of(mockRow).iterator());
        assertEquals(expectedMillis, CassandraExecutor.toList(mockResultSet, java.sql.Time.class).get(0).getTime());

        // A UDT time field decoded into a java.sql.Time bean property.
        final com.datastax.oss.driver.api.core.type.UserDefinedType userType = new com.datastax.oss.driver.internal.core.type.DefaultUserDefinedType(
                com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("ks"), com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("time_type"),
                false, List.of(com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("t")),
                List.of(com.datastax.oss.driver.api.core.type.DataTypes.TIME));
        final CassandraExecutor.UDTCodec<Map> mapCodec = CassandraExecutor.UDTCodec.create(userType, Map.class);
        final CassandraExecutor.UDTCodec<SliceNTimeBean> beanCodec = CassandraExecutor.UDTCodec.create(userType, SliceNTimeBean.class);
        final ByteBuffer bytes = mapCodec.encode(Map.of("t", localTime), ProtocolVersion.V4);

        assertEquals(expectedMillis, beanCodec.decode(bytes, ProtocolVersion.V4).getT().getTime());
    }

    @Test
    public void testSliceN_udtCodecUnsupportedJavaTypeMessageNamesTheClass() {
        // The message concatenated the Class object, rendering "Invalid Java class type: class java.lang.String".
        final com.datastax.oss.driver.api.core.type.UserDefinedType userType = new com.datastax.oss.driver.internal.core.type.DefaultUserDefinedType(
                com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("ks"), com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("msg_type"),
                false, List.of(com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("v")), List.of(com.datastax.oss.driver.api.core.type.DataTypes.INT));
        final CassandraExecutor.UDTCodec<String> stringCodec = CassandraExecutor.UDTCodec.create(userType, String.class);
        final CassandraExecutor.UDTCodec<Map> mapCodec = CassandraExecutor.UDTCodec.create(userType, Map.class);
        final ByteBuffer bytes = mapCodec.encode(Map.of("v", 1), ProtocolVersion.V4);

        final IllegalArgumentException encodeError = assertThrows(IllegalArgumentException.class, () -> stringCodec.encode("x", ProtocolVersion.V4));
        final IllegalArgumentException decodeError = assertThrows(IllegalArgumentException.class, () -> stringCodec.decode(bytes, ProtocolVersion.V4));

        for (final IllegalArgumentException e : List.of(encodeError, decodeError)) {
            assertTrue(e.getMessage().startsWith("Invalid Java class type: java.lang.String."), e.getMessage());
        }
    }

    @Test
    public void testStringCodecHonorsCqlLiteralAndNullContracts() {
        final CassandraExecutor.StringCodec<TestEntity> codec = new CassandraExecutor.StringCodec<>(TestEntity.class);
        final TestEntity entity = new TestEntity();
        entity.setId(11L);
        entity.setName("O'Brien");

        final String literal = codec.format(entity);
        assertTrue(literal.startsWith("'") && literal.endsWith("'"), literal);
        assertEquals(entity.getName(), codec.parse(literal).getName());

        final ByteBuffer encodedNull = codec.encode(null, ProtocolVersion.DEFAULT);
        assertNull(encodedNull);
        assertNull(codec.decode(null, ProtocolVersion.DEFAULT));
    }

    @Test
    public void testUDTCodec() {
        // Test UDTCodec creation
        com.datastax.oss.driver.api.core.type.UserDefinedType mockUDT = mock(com.datastax.oss.driver.api.core.type.UserDefinedType.class);

        CassandraExecutor.UDTCodec<TestEntity> codec = CassandraExecutor.UDTCodec.create(mockUDT, TestEntity.class);
        assertNotNull(codec);

        // Test with Collection
        CassandraExecutor.UDTCodec<List> listCodec = CassandraExecutor.UDTCodec.create(mockUDT, List.class);
        assertNotNull(listCodec);

        // Test with Map
        CassandraExecutor.UDTCodec<Map> mapCodec = CassandraExecutor.UDTCodec.create(mockUDT, Map.class);
        assertNotNull(mapCodec);
    }

    @Test
    public void testVerifyCS_timeColumnReadsIntoSqlTimeOnEveryReadPath() {
        // N.convert(LocalTime, java.sql.Time) parses the LocalTime's text, so it failed for a fractional second AND for a
        // time on a whole minute ("00:00", "12:00"); every read path into a java.sql.Time target must convert it.
        final ColumnDefinitions cols = mock(ColumnDefinitions.class);
        final ColumnDefinition timeCol = mock(ColumnDefinition.class);
        org.mockito.Mockito.lenient().when(cols.size()).thenReturn(1);
        org.mockito.Mockito.lenient().when(cols.get(0)).thenReturn(timeCol);
        org.mockito.Mockito.lenient().when(timeCol.getName()).thenReturn(com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("t"));
        final com.datastax.oss.driver.api.core.type.UserDefinedType userType = new com.datastax.oss.driver.internal.core.type.DefaultUserDefinedType(
                com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("ks"),
                com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("verify_cs_time"), false,
                List.of(com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("t")), List.of(com.datastax.oss.driver.api.core.type.DataTypes.TIME));
        final CassandraExecutor.UDTCodec<Map> mapCodec = CassandraExecutor.UDTCodec.create(userType, Map.class);
        final CassandraExecutor.UDTCodec<SliceNTimeBean> beanCodec = CassandraExecutor.UDTCodec.create(userType, SliceNTimeBean.class);
        when(mockSession.prepare(anyString())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.bind(any(Object[].class))).thenReturn(mockBoundStatement);

        for (final java.time.LocalTime localTime : List.of(java.time.LocalTime.of(1, 2, 3, 456_789_000), java.time.LocalTime.MIDNIGHT, java.time.LocalTime.NOON,
                java.time.LocalTime.MAX, java.time.LocalTime.of(1, 2, 3))) {
            final long expected = java.sql.Time.valueOf(localTime.withNano(0)).getTime() + localTime.getNano() / 1_000_000;
            final Row row = mock(Row.class);
            org.mockito.Mockito.lenient().when(row.getColumnDefinitions()).thenReturn(cols);
            org.mockito.Mockito.lenient().when(row.getObject(0)).thenReturn(localTime);
            final ResultSet resultSet = mock(ResultSet.class);
            org.mockito.Mockito.lenient().when(resultSet.getColumnDefinitions()).thenReturn(cols);
            org.mockito.Mockito.lenient().when(resultSet.one()).thenReturn(row);
            org.mockito.Mockito.lenient().when(resultSet.iterator()).thenAnswer(invocation -> List.of(row).iterator());
            when(mockSession.execute(any(Statement.class))).thenReturn(resultSet);

            assertEquals(expected, CassandraExecutor.toEntity(row, SliceNTimeBean.class).getT().getTime(), localTime::toString); // bean property
            assertEquals(expected, CassandraExecutor.toList(resultSet, java.sql.Time.class).get(0).getTime(), localTime::toString); // row mapper
            assertEquals(expected, CassandraExecutor.toList(resultSet, java.sql.Time[].class).get(0)[0].getTime(), localTime::toString); // typed array
            assertEquals(expected, executor.fetchOnlyOne(java.sql.Time.class, resultSet).getTime(), localTime::toString); // readRow
            assertEquals(expected, executor.fetchOnlyOne(java.sql.Time[].class, resultSet)[0].getTime(), localTime::toString);
            assertEquals(expected, ((java.sql.Time) CassandraExecutor.extractData(resultSet, SliceNTimeBean.class).getColumn("t").get(0)).getTime(),
                    localTime::toString);
            assertEquals(expected, executor.readFirstColumn(row, java.sql.Time.class).getTime(), localTime::toString); // async single value
            assertEquals(expected, executor.queryForSingleValue(java.sql.Time.class, "SELECT t FROM times").get().getTime(), localTime::toString);
            assertEquals(expected, beanCodec.decode(mapCodec.encode(Map.of("t", localTime), ProtocolVersion.V4), ProtocolVersion.V4).getT().getTime(),
                    localTime::toString); // UDT field

            // A LocalTime target keeps the driver value.
            assertSame(localTime, CassandraExecutor.toList(resultSet, java.time.LocalTime.class).get(0));
        }
    }

    private void stubSingleBigintParameter() {
        when(mockPreparedStatement.getVariableDefinitions()).thenReturn(mockColumnDefinitions);
        when(mockColumnDefinitions.size()).thenReturn(1);
        when(mockColumnDefinitions.get(0)).thenReturn(mockColumnDef);
        when(mockColumnDef.getType()).thenReturn(mockDataType);
        when(mockDataType.getProtocolCode()).thenReturn(ProtocolConstants.DataType.BIGINT);
    }

    public static class SliceNBlobEntity {
        private byte[] data;

        public byte[] getData() {
            return data;
        }

        public void setData(byte[] data) {
            this.data = data;
        }
    }

    @com.landawn.abacus.annotation.Entity
    public static class SliceNReadOnlyBase {
        public String getDisplay() {
            return "computed";
        }
    }

    public static class SliceNReadOnlyChild extends SliceNReadOnlyBase {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class SliceNTimeBean {
        private java.sql.Time t;

        public java.sql.Time getT() {
            return t;
        }

        public void setT(final java.sql.Time t) {
            this.t = t;
        }
    }

    // ---- 2026-10-02 sliceN end ----

    // ---- 2026-10-02 verifyCS ----

    public record VerifyCSKey(Long id, String name) {
    }

    /** Stubs {@code mockSession.prepare(query)} with the given variables; element 0 of the result receives the bound values. */
    private Object[][] verifyCSPrepare(final String query, final Object... namesAndTypes) {
        final PreparedStatement preparedStatement = mock(PreparedStatement.class);
        final ColumnDefinitions variables = mock(ColumnDefinitions.class);
        final Object[][] bound = new Object[1][];
        org.mockito.Mockito.lenient().when(mockSession.prepare(query)).thenReturn(preparedStatement);
        org.mockito.Mockito.lenient().when(preparedStatement.getVariableDefinitions()).thenReturn(variables);
        org.mockito.Mockito.lenient().when(variables.size()).thenReturn(namesAndTypes.length / 2);

        for (int i = 0; i < namesAndTypes.length; i += 2) {
            final ColumnDefinition variable = mock(ColumnDefinition.class);
            org.mockito.Mockito.lenient().when(variables.get(i / 2)).thenReturn(variable);
            org.mockito.Mockito.lenient()
                    .when(variable.getName())
                    .thenReturn(com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal((String) namesAndTypes[i]));
            org.mockito.Mockito.lenient().when(variable.getType()).thenReturn((DataType) namesAndTypes[i + 1]);
        }

        org.mockito.Mockito.lenient().when(preparedStatement.bind(any(Object[].class))).thenAnswer(invocation -> {
            bound[0] = (Object[]) invocation.getRawArguments()[0];
            return mockBoundStatement;
        });

        return bound;
    }

    // ---- 2026-10-02 verifyCS end ----

    // ---- 2026-10-04 coverageCS ----

    /** A result set over single-column {@code time} rows holding the driver's LocalTime values. */
    private static ResultSet coverageCSTimeResultSet(final java.time.LocalTime... times) {
        final ColumnDefinitions cols = mock(ColumnDefinitions.class);
        final ColumnDefinition timeCol = mock(ColumnDefinition.class);
        org.mockito.Mockito.lenient().when(cols.size()).thenReturn(1);
        org.mockito.Mockito.lenient().when(cols.get(0)).thenReturn(timeCol);
        org.mockito.Mockito.lenient().when(timeCol.getName()).thenReturn(com.datastax.oss.driver.api.core.CqlIdentifier.fromInternal("t"));
        final List<Row> rows = new java.util.ArrayList<>();

        for (final java.time.LocalTime time : times) {
            final Row row = mock(Row.class);
            org.mockito.Mockito.lenient().when(row.getColumnDefinitions()).thenReturn(cols);
            org.mockito.Mockito.lenient().when(row.getObject(0)).thenReturn(time);
            rows.add(row);
        }

        final ResultSet resultSet = mock(ResultSet.class);
        org.mockito.Mockito.lenient().when(resultSet.getColumnDefinitions()).thenReturn(cols);
        org.mockito.Mockito.lenient().when(resultSet.iterator()).thenAnswer(invocation -> rows.iterator());
        org.mockito.Mockito.lenient().when(resultSet.one()).thenReturn(rows.isEmpty() ? null : rows.get(0));

        return resultSet;
    }

    // ---- 2026-10-04 coverageCS end ----

    // Test entity class
    public static class RenamedColumnEntity {
        private Long id;
        @Column("cnt")
        private Integer orderCount;

        public Long getId() {
            return id;
        }

        public void setId(Long id) {
            this.id = id;
        }

        public Integer getOrderCount() {
            return orderCount;
        }

        public void setOrderCount(Integer orderCount) {
            this.orderCount = orderCount;
        }
    }

    public static class TestEntity {
        private Long id;
        private String name;
        @Column("order_count")
        private Integer orderCount;

        public Long getId() {
            return id;
        }

        public void setId(Long id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }

        public Integer getOrderCount() {
            return orderCount;
        }

        public void setOrderCount(Integer orderCount) {
            this.orderCount = orderCount;
        }
    }
}
