package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.AllocationAssertions.assertLinearAllocation;
import static com.landawn.abacus.da.AllocationAssertions.assumeAllocationCountersAvailable;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;
import java.util.function.Supplier;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.context.DriverContext;
import com.datastax.oss.driver.api.core.cql.AsyncResultSet;
import com.datastax.oss.driver.api.core.cql.BatchStatement;
import com.datastax.oss.driver.api.core.cql.BatchType;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.ExecutionInfo;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.BatchItem;

/**
 * Allocation and page-retention tests for Cassandra batch builders, nested binary decoding,
 * and paged result-set extraction.
 */
public class CassandraAllocationTest extends TestBase {

    @Test
    void advancedWrapperDoesNotRetainFirstPage() throws Exception {
        final AsyncResultSet firstPage = mock(AsyncResultSet.class);
        final AsyncResultSet secondPage = mock(AsyncResultSet.class);
        final Row firstRow = mock(Row.class);
        final Row secondRow = mock(Row.class);
        final ExecutionInfo firstInfo = mock(ExecutionInfo.class);
        final ExecutionInfo secondInfo = mock(ExecutionInfo.class);
        when(firstPage.currentPage()).thenReturn(List.of(firstRow));
        when(firstPage.hasMorePages()).thenReturn(true);
        when(firstPage.fetchNextPage()).thenReturn(CompletableFuture.completedFuture(secondPage));
        when(firstPage.getExecutionInfo()).thenReturn(firstInfo);
        when(secondPage.currentPage()).thenReturn(List.of(secondRow));
        when(secondPage.getExecutionInfo()).thenReturn(secondInfo);

        final ResultSet resultSet = ResultSets.wrap(firstPage);
        final Iterator<Row> rows = resultSet.iterator();
        assertSame(firstRow, rows.next());
        assertTrue(rows.hasNext());
        assertSame(secondRow, rows.next());
        assertFalse(rows.hasNext());
        assertSame(rows, resultSet.iterator());
        assertEquals(List.of(firstInfo, secondInfo), resultSet.getExecutionInfos());

        for (final Field field : resultSet.getClass().getDeclaredFields()) {
            if (!Modifier.isStatic(field.getModifiers())) {
                field.setAccessible(true);
                assertNotSame(firstPage, field.get(resultSet), "Consumed first page retained by " + field.getName());
            }
        }
    }

    @Test
    void v4ListConvertsRowsBeforeFetchingTheNextPage() {
        assertEquals(List.of("first", "second"), CassandraExecutor.toList(v4Rows(), String.class));
    }

    @Test
    void v4DatasetConvertsRowsBeforeFetchingTheNextPage() {
        assertEquals(List.of("first", "second"), CassandraExecutor.extractData(v4Rows()).getColumn("value"));
    }

    @Test
    void v3ListConvertsRowsBeforeFetchingTheNextPage() {
        assertEquals(List.of("first", "second"), com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(v3Rows(), String.class));
    }

    @Test
    void v3DatasetConvertsRowsBeforeFetchingTheNextPage() {
        assertEquals(List.of("first", "second"), com.landawn.abacus.da.cassandra.v3.CassandraExecutor.extractData(v3Rows()).getColumn("value"));
    }

    @Test
    void v4ConversionFailureLeavesSubsequentPagesUnread() {
        for (final boolean dataset : new boolean[] { false, true }) {
            final IllegalStateException failure = new IllegalStateException("decode failure");
            final ResultSet resultSet = v4Rows(failure);
            assertSame(failure, assertThrows(IllegalStateException.class, () -> {
                if (dataset) {
                    CassandraExecutor.extractData(resultSet);
                } else {
                    CassandraExecutor.toList(resultSet, String.class);
                }
            }));
            assertEquals("second", resultSet.iterator().next().getObject(0));
        }
    }

    @Test
    void v3ConversionFailureLeavesSubsequentPagesUnread() {
        for (final boolean dataset : new boolean[] { false, true }) {
            final IllegalStateException failure = new IllegalStateException("decode failure");
            final com.datastax.driver.core.ResultSet resultSet = v3Rows(failure);
            assertSame(failure, assertThrows(IllegalStateException.class, () -> {
                if (dataset) {
                    com.landawn.abacus.da.cassandra.v3.CassandraExecutor.extractData(resultSet);
                } else {
                    com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(resultSet, String.class);
                }
            }));
            assertEquals("second", resultSet.iterator().next().getObject(0));
        }
    }

    @Test
    void negativeRemainingCountsOnlyDisableThePresizingHint() {
        final ResultSet v4List = v4Rows();
        final ResultSet v4Dataset = v4Rows();
        final com.datastax.driver.core.ResultSet v3List = v3Rows();
        final com.datastax.driver.core.ResultSet v3Dataset = v3Rows();
        when(v4List.getAvailableWithoutFetching()).thenReturn(-1);
        when(v4Dataset.getAvailableWithoutFetching()).thenReturn(-1);
        when(v3List.getAvailableWithoutFetching()).thenReturn(-1);
        when(v3Dataset.getAvailableWithoutFetching()).thenReturn(-1);

        assertEquals(List.of("first", "second"), CassandraExecutor.toList(v4List, String.class));
        assertEquals(List.of("first", "second"), CassandraExecutor.extractData(v4Dataset, String.class).getColumn("value"));
        assertEquals(List.of("first", "second"), com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(v3List, String.class));
        assertEquals(List.of("first", "second"), com.landawn.abacus.da.cassandra.v3.CassandraExecutor.extractData(v3Dataset, String.class).getColumn("value"));
    }

    @ParameterizedTest(name = "written={0}")
    @ValueSource(booleans = { false, true })
    void nestedBuffersAreDecodedOnceInLinearAllocation(final boolean written) {
        assumeAllocationCountersAvailable();
        final String small = nestedAttachmentJson(12);
        final String large = nestedAttachmentJson(48);
        checkAttachments(readAttachment(small, written), written, 12);
        checkAttachments(readAttachment(large, written), written, 48);
        assertLinearAllocation(written ? "Cassandra written buffers" : "Cassandra readable buffers", () -> readAttachment(small, written),
                () -> readAttachment(large, written));
    }

    @Test
    void allBatchFactoriesAvoidQuadraticStatementCopies() {
        assumeAllocationCountersAvailable();
        final CassandraExecutor executor = batchAllocationExecutor();
        final BatchItem item = new BatchItem(1L, 10L);
        final Map<String, Object> properties = Map.of("id", 1L, "value", 10L);
        try {
            assertAll(() -> checkBatchAllocation("entity inserts", size -> {
                final List<BatchItem> input = Collections.nCopies(size, item);
                return () -> executor.prepareBatchInsertStatement(input, BatchType.UNLOGGED);
            }), () -> checkBatchAllocation("map inserts", size -> {
                final List<Map<String, Object>> input = Collections.nCopies(size, properties);
                return () -> executor.prepareBatchInsertStatement(BatchItem.class, input, BatchType.UNLOGGED);
            }), () -> checkBatchAllocation("entity updates", size -> {
                final List<BatchItem> input = Collections.nCopies(size, item);
                return () -> executor.prepareBatchUpdateStatement(input, List.of("value"), BatchType.UNLOGGED);
            }), () -> checkBatchAllocation("map updates", size -> {
                final List<Map<String, Object>> input = Collections.nCopies(size, properties);
                return () -> executor.prepareBatchUpdateStatement(BatchItem.class, input, BatchType.UNLOGGED);
            }), () -> checkBatchAllocation("parameter updates", size -> {
                final List<Object[]> input = Collections.nCopies(size, new Object[] { 10L, 1L });
                return () -> executor.prepareBatchUpdateStatement("UPDATE items SET value = ? WHERE id = ?", input, BatchType.UNLOGGED);
            }));
        } finally {
            executor.close();
        }
    }

    // ---- helpers and fixtures ----

    public record Attachment(ByteBuffer chunk, List<Attachment> parts) {
    }

    private static Attachment readAttachment(final String text, final boolean written) {
        return (Attachment) (written ? CassandraContainers.readDeclaredJson(Attachment.class, text)
                : CassandraContainers.readDeclaredText(Attachment.class, text));
    }

    private static String nestedAttachmentJson(final int depth) {
        return "{\"chunk\":\"AQI=\",\"parts\":[".repeat(depth) + "]}".repeat(depth);
    }

    private static void checkAttachments(Attachment value, final boolean written, final int depth) {
        for (int i = 0; i < depth; i++) {
            final ByteBuffer bytes = value.chunk();
            assertEquals(written ? 2 : 0, bytes.position());
            assertEquals(ByteBuffer.wrap(new byte[] { 1, 2 }), bytes.duplicate().rewind());
            assertEquals(i + 1 == depth ? 0 : 1, value.parts().size());
            if (!value.parts().isEmpty()) {
                value = value.parts().getFirst();
            }
        }
    }

    private static void checkBatchAllocation(final String name, final IntFunction<Supplier<BatchStatement>> factory) {
        final Supplier<BatchStatement> small = factory.apply(512);
        final Supplier<BatchStatement> large = factory.apply(2048);
        assertEquals(512, small.get().size());
        assertEquals(2048, large.get().size());
        assertLinearAllocation(name, small, large);
    }

    private static CassandraExecutor batchAllocationExecutor() {
        final BoundStatement bound = stub(BoundStatement.class, (proxy, method, args) -> {
            throw new AssertionError("Unexpected bound statement method: " + method.getName());
        });
        final ColumnDefinition column = stub(ColumnDefinition.class, (proxy, method, args) -> switch (method.getName()) {
            case "getType" -> DataTypes.BIGINT;
            default -> throw new AssertionError("Unexpected column method: " + method.getName());
        });
        final ColumnDefinitions columns = stub(ColumnDefinitions.class, (proxy, method, args) -> switch (method.getName()) {
            case "size" -> 2;
            case "get" -> column;
            default -> throw new AssertionError("Unexpected columns method: " + method.getName());
        });
        final PreparedStatement prepared = stub(PreparedStatement.class, (proxy, method, args) -> switch (method.getName()) {
            case "getVariableDefinitions" -> columns;
            case "bind" -> bound;
            default -> throw new AssertionError("Unexpected prepared statement method: " + method.getName());
        });
        final DriverContext context = stub(DriverContext.class, (proxy, method, args) -> switch (method.getName()) {
            case "getCodecRegistry" -> CodecRegistry.DEFAULT;
            default -> throw new AssertionError("Unexpected context method: " + method.getName());
        });
        final CqlSession session = stub(CqlSession.class, (proxy, method, args) -> switch (method.getName()) {
            case "getContext" -> context;
            case "getKeyspace" -> Optional.empty();
            case "prepare" -> prepared;
            case "isClosed" -> false;
            case "close" -> null;
            default -> throw new AssertionError("Unexpected session method: " + method.getName());
        });
        return new CassandraExecutor(session);
    }

    private static <T> T stub(final Class<T> type, final InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] { type }, handler));
    }

    private static ResultSet v4Rows() {
        return v4Rows(null);
    }

    private static ResultSet v4Rows(final RuntimeException failure) {
        final ResultSet resultSet = mock(ResultSet.class);
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);
        final ColumnDefinition column = mock(ColumnDefinition.class);
        when(resultSet.getColumnDefinitions()).thenReturn(columns);
        when(columns.size()).thenReturn(1);
        when(columns.get(0)).thenReturn(column);
        when(column.getName()).thenReturn(CqlIdentifier.fromInternal("value"));
        final AtomicInteger decoded = new AtomicInteger();
        final List<Row> rows = new ArrayList<>();
        for (final String value : List.of("first", "second")) {
            final Row row = mock(Row.class);
            when(row.getColumnDefinitions()).thenReturn(columns);
            when(row.getObject(0)).thenAnswer(invocation -> {
                decoded.incrementAndGet();
                if (failure != null && "first".equals(value)) {
                    throw failure;
                }
                return value;
            });
            rows.add(row);
        }
        final Iterator<Row> cursor = pagedRows(rows, decoded);
        when(resultSet.iterator()).thenReturn(cursor);
        when(resultSet.all()).thenAnswer(invocation -> drain(cursor));
        when(resultSet.getAvailableWithoutFetching()).thenReturn(1);
        return resultSet;
    }

    private static com.datastax.driver.core.ResultSet v3Rows() {
        return v3Rows(null);
    }

    private static com.datastax.driver.core.ResultSet v3Rows(final RuntimeException failure) {
        final com.datastax.driver.core.ResultSet resultSet = mock(com.datastax.driver.core.ResultSet.class);
        final com.datastax.driver.core.ColumnDefinitions columns = mock(com.datastax.driver.core.ColumnDefinitions.class);
        when(resultSet.getColumnDefinitions()).thenReturn(columns);
        when(columns.size()).thenReturn(1);
        when(columns.getName(0)).thenReturn("value");
        final AtomicInteger decoded = new AtomicInteger();
        final List<com.datastax.driver.core.Row> rows = new ArrayList<>();
        for (final String value : List.of("first", "second")) {
            final com.datastax.driver.core.Row row = mock(com.datastax.driver.core.Row.class);
            when(row.getColumnDefinitions()).thenReturn(columns);
            when(row.getObject(0)).thenAnswer(invocation -> {
                decoded.incrementAndGet();
                if (failure != null && "first".equals(value)) {
                    throw failure;
                }
                return value;
            });
            rows.add(row);
        }
        final Iterator<com.datastax.driver.core.Row> cursor = pagedRows(rows, decoded);
        when(resultSet.iterator()).thenReturn(cursor);
        when(resultSet.all()).thenAnswer(invocation -> drain(cursor));
        when(resultSet.getAvailableWithoutFetching()).thenReturn(1);
        return resultSet;
    }

    private static <T> Iterator<T> pagedRows(final List<T> rows, final AtomicInteger decoded) {
        return new Iterator<>() {
            private int position;

            @Override
            public boolean hasNext() {
                return position < rows.size();
            }

            @Override
            public T next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                assertEquals(position, decoded.get(), "Decode each page before retrieving another, without buffering all driver rows");
                return rows.get(position++);
            }
        };
    }

    private static <T> List<T> drain(final Iterator<T> rows) {
        final List<T> result = new ArrayList<>();
        rows.forEachRemaining(result::add);
        return result;
    }
}
