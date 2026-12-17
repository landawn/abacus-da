package com.landawn.abacus.da.aws.dynamodb.v2;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;

import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.stream.Stream;

import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.AttributeValueUpdate;
import software.amazon.awssdk.services.dynamodb.model.BatchGetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.BatchGetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.DynamoDbException;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.PutItemResponse;
import software.amazon.awssdk.services.dynamodb.model.QueryRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;
import software.amazon.awssdk.services.dynamodb.model.ScanRequest;
import software.amazon.awssdk.services.dynamodb.model.ScanResponse;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemResponse;

public class DynamoDBV2DeepReview2026Test extends DynamoDBExecutorTestSupport {

    @Mock
    private DynamoDbAsyncClient mockAsyncClient;

    @Entity
    public static class EntityMapWithoutTable extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }

    @Table(name = "TestTable")
    public static class SubTestEntity extends TestEntity {
        private String extra;

        public String getExtra() {
            return extra;
        }

        public void setExtra(final String extra) {
            this.extra = extra;
        }
    }

    @Test
    public void testAsItemAndAsUpdateItem_VarargsRejectNullAndEmptyAttrName() {
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asItem("a", 1, "", 2, "c", 3, "d", 4));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asItem("a", 1, null, 2, "c", 3, "d", 4));
        assertThrows(ClassCastException.class, () -> DynamoDBExecutor.asItem("a", 1, 123, 2, "c", 3, "d", 4));

        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asUpdateItem("a", 1, "", 2, "c", 3, "d", 4));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asUpdateItem("a", 1, null, 2, "c", 3, "d", 4));
        assertThrows(ClassCastException.class, () -> DynamoDBExecutor.asUpdateItem("a", 1, 123, 2, "c", 3, "d", 4));
    }

    /**
     * The null/Boolean AttributeValues are cached constants (each conversion returns the same instance), an empty binary key is
     * rejected, and a {@code byte[]} key becomes a {@code B} value holding exactly its bytes. The {@code assertSame} checks fail
     * for a conversion that builds a new instance each time; the binary-key checks pin the key encoding.
     */
    @Test
    public void testCachedAttributeValueConstantsAndBinaryKeys() {
        assertSame(DynamoDBExecutor.toAttributeValue(null), DynamoDBExecutor.toAttributeValue(null));
        assertSame(DynamoDBExecutor.toAttributeValue(true), DynamoDBExecutor.toAttributeValue(Boolean.TRUE));
        assertSame(DynamoDBExecutor.toAttributeValue(false), DynamoDBExecutor.toAttributeValue(Boolean.FALSE));

        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("pk", new byte[0]));
        final AttributeValue binaryKey = DynamoDBExecutor.asKey("pk", new byte[] { 1, 2 }).get("pk");
        assertEquals(AttributeValue.Type.B, binaryKey.type());
        assertArrayEquals(new byte[] { 1, 2 }, binaryKey.b().asByteArray());
    }

    /**
     * Outcome guard: {@link NamingPolicy#NO_CHANGE} keeps {@code Map} keys exactly as they are (snake_case and camelCase
     * alike) in {@code toItem}/{@code toUpdateItem}. Its shortcut in the {@code keepRawKey} check is not observable, because
     * {@code NO_CHANGE.convert} is the identity; the assertion pins the outcome, whichever branch produces it.
     */
    @Test
    public void testNoChangePolicyKeepsMapKeys_Guard() {
        final Map<String, Object> raw = new LinkedHashMap<>();
        raw.put("first_name", "Ada");
        raw.put("lastName", "Lovelace");
        assertEquals(List.of("first_name", "lastName"), List.copyOf(DynamoDBExecutor.toItem(raw, NamingPolicy.NO_CHANGE).keySet()));
        assertEquals(List.of("first_name", "lastName"), List.copyOf(DynamoDBExecutor.toUpdateItem(raw, NamingPolicy.NO_CHANGE).keySet()));
    }

    @Test
    public void testMapper_RejectsEntityAnnotatedMapWithoutTableInSyncAndAsync() {
        final AsyncDynamoDBExecutor asyncExecutor = new AsyncDynamoDBExecutor(mockAsyncClient);

        final IllegalArgumentException syncEx = assertThrows(IllegalArgumentException.class, () -> executor.mapper(EntityMapWithoutTable.class));
        assertTrue(syncEx.getMessage().contains("is not an entity class"));

        final IllegalArgumentException asyncEx = assertThrows(IllegalArgumentException.class, () -> asyncExecutor.mapper(EntityMapWithoutTable.class));
        assertTrue(asyncEx.getMessage().contains("is not an entity class"));
    }

    @Test
    public void testMapper_BatchGetItemTableLookupAndSinglePassEncoding() throws Exception {
        final AsyncDynamoDBExecutor asyncExecutor = new AsyncDynamoDBExecutor(mockAsyncClient);
        final DynamoDBExecutor.Mapper<TestEntity> syncMapper = executor.mapper(TestEntity.class);
        final AsyncDynamoDBExecutor.Mapper<TestEntity> asyncMapper = asyncExecutor.mapper(TestEntity.class);

        final BatchGetItemResponse otherTableResponse = BatchGetItemResponse.builder()
                .responses(Map.of("OtherTable", List.of(Map.of("id", AttributeValue.fromS("wrong")))))
                .build();
        when(mockDynamoDbClient.batchGetItem(any(BatchGetItemRequest.class))).thenReturn(otherTableResponse);
        when(mockAsyncClient.batchGetItem(any(BatchGetItemRequest.class))).thenReturn(CompletableFuture.completedFuture(otherTableResponse));

        final TestEntity key = new TestEntity();
        key.setId("k1");
        assertTrue(syncMapper.batchGetItem(List.of(key)).isEmpty());
        assertTrue(asyncMapper.batchGetItem(List.of(key)).get().isEmpty());

        when(mockDynamoDbClient.putItem(any(PutItemRequest.class))).thenReturn(PutItemResponse.builder().build());
        when(mockDynamoDbClient.updateItem(any(UpdateItemRequest.class))).thenReturn(UpdateItemResponse.builder().build());

        final SubTestEntity sub = new SubTestEntity();
        sub.setId("sub-1");
        sub.setName("Alice");
        sub.setExtra("bonus");

        syncMapper.putItem(sub);
        final ArgumentCaptor<PutItemRequest> putCaptor = ArgumentCaptor.forClass(PutItemRequest.class);
        verify(mockDynamoDbClient).putItem(putCaptor.capture());
        assertEquals("bonus", putCaptor.getValue().item().get("extra").s());

        syncMapper.updateItem(sub);
        final ArgumentCaptor<UpdateItemRequest> updateCaptor = ArgumentCaptor.forClass(UpdateItemRequest.class);
        verify(mockDynamoDbClient).updateItem(updateCaptor.capture());
        final Map<String, AttributeValueUpdate> updates = updateCaptor.getValue().attributeUpdates();
        assertFalse(updates.containsKey("id"));
        assertEquals("Alice", updates.get("name").value().s());
        assertEquals("bonus", updates.get("extra").value().s());
    }

    @Test
    public void testSyncAndAsyncNullResponsesAndCancelledFutureShortCircuit() throws Exception {
        when(mockDynamoDbClient.query(any(QueryRequest.class))).thenReturn(null);
        when(mockDynamoDbClient.scan(any(ScanRequest.class))).thenReturn(null);

        assertTrue(executor.query(QueryRequest.builder().tableName("TestTable").build(), Map.class).isEmpty());
        try (Stream<TestEntity> s = executor.stream(QueryRequest.builder().tableName("TestTable").build(), TestEntity.class)) {
            assertTrue(s.toList().isEmpty());
        }
        try (Stream<TestEntity> s = executor.scan(ScanRequest.builder().tableName("TestTable").build(), TestEntity.class)) {
            assertTrue(s.toList().isEmpty());
        }

        final AsyncDynamoDBExecutor asyncExecutor = new AsyncDynamoDBExecutor(mockAsyncClient);
        when(mockAsyncClient.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(null));
        when(mockAsyncClient.scan(any(ScanRequest.class))).thenReturn(CompletableFuture.completedFuture(null));

        assertTrue(asyncExecutor.list(QueryRequest.builder().tableName("TestTable").build(), TestEntity.class).get().isEmpty());
        assertTrue(asyncExecutor.query(QueryRequest.builder().tableName("TestTable").build(), Map.class).get().isEmpty());
        try (Stream<TestEntity> s = asyncExecutor.stream(QueryRequest.builder().tableName("TestTable").build(), TestEntity.class).get()) {
            assertTrue(s.toList().isEmpty());
        }
        try (Stream<TestEntity> s = asyncExecutor.scan(ScanRequest.builder().tableName("TestTable").build(), TestEntity.class).get()) {
            assertTrue(s.toList().isEmpty());
        }

        // Cancelled returned future short-circuits before fetching page 2.
        org.mockito.Mockito.clearInvocations(mockAsyncClient);
        final CompletableFuture<QueryResponse> page1Future = new CompletableFuture<>();
        when(mockAsyncClient.query(any(QueryRequest.class))).thenReturn(page1Future);

        final CompletableFuture<List<TestEntity>> listFuture = asyncExecutor.list(QueryRequest.builder().tableName("TestTable").build(), TestEntity.class);
        listFuture.cancel(true);

        page1Future.complete(QueryResponse.builder()
                .items(List.of(Map.of("id", AttributeValue.fromS("1"))))
                .lastEvaluatedKey(Map.of("id", AttributeValue.fromS("1")))
                .build());
        java.util.concurrent.ForkJoinPool.commonPool().awaitQuiescence(2, java.util.concurrent.TimeUnit.SECONDS);

        // Only the initial page request was sent; page 2 is never requested once resultFuture.isDone(). (appendQueryPages also
        // checks that on entry; the checks inside the page callbacks are pinned by the
        // testCancelledReturnedFuture_* tests below.)
        verify(mockAsyncClient, times(1)).query(any(QueryRequest.class));
    }

    @Table(name = "TestTable")
    public static class RecordingRow {
        static final AtomicInteger CONVERTED = new AtomicInteger();

        // Deliberately not named "id": with no field of the property's name, the mapper must call setId, which records the conversion.
        private String value;

        public String getId() {
            return value;
        }

        public void setId(final String id) {
            CONVERTED.incrementAndGet();
            this.value = id;
        }
    }

    private static final QueryRequest CANCEL_TEST_REQUEST = QueryRequest.builder().tableName("TestTable").build();
    private static final Map<String, AttributeValue> LAST_KEY = Map.of("id", AttributeValue.fromS("1"));
    private static final QueryResponse PAGE_WITH_MORE = QueryResponse.builder()
            .items(List.of(Map.of("id", AttributeValue.fromS("1"))))
            .lastEvaluatedKey(LAST_KEY)
            .build();

    @Test
    void completedPagesCannotReenterPaginationThroughAnInlineClientExecutor() throws Exception {
        for (final boolean list : List.of(true, false)) {
            final DynamoDbAsyncClient client = mock(DynamoDbAsyncClient.class);
            final AtomicInteger inlineCallbacks = new AtomicInteger();
            final CompletableFuture<QueryResponse> first = new CompletableFuture<>() {
                @Override
                public Executor defaultExecutor() {
                    return task -> {
                        inlineCallbacks.incrementAndGet();
                        task.run();
                    };
                }
            };
            first.complete(PAGE_WITH_MORE);
            when(client.query(any(QueryRequest.class))).thenReturn(first).thenReturn(CompletableFuture.completedFuture(QueryResponse.builder().build()));

            try (AsyncDynamoDBExecutor executor = new AsyncDynamoDBExecutor(client)) {
                assertEquals(1, list ? executor.list(CANCEL_TEST_REQUEST).get(5, TimeUnit.SECONDS).size()
                        : executor.query(CANCEL_TEST_REQUEST).get(5, TimeUnit.SECONDS).size());
            }

            verify(client, times(2)).query(any(QueryRequest.class));
            assertEquals(0, inlineCallbacks.get(), "inline callbacks recurse once per already-completed page");
        }
    }

    private static void awaitDependent(final CompletableFuture<?> page) {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);

        while (page.getNumberOfDependents() == 0) {
            assertTrue(System.nanoTime() < deadline, "the executor never attached its page callback");
            Thread.onSpinWait();
        }
    }

    /**
     * A page that arrives after the caller completed the returned future is neither converted nor read: the page callbacks of
     * list (listAllPages, appendQueryPages) and of the raw-Map query (its first-page callback, appendRawQueryPages) return at once
     * when resultFuture is done. Before, only the entry of appendQueryPages/appendRawQueryPages checked it, so the page in flight
     * at cancel time was still converted (and read) for nobody.
     */
    @Test
    public void testCancelledReturnedFuture_FirstListPageDeliveredAfterCancelIsNotConverted() throws Exception {
        // list: cancelled before the first page arrives -> the first page is not converted.
        final DynamoDbAsyncClient client = mock(DynamoDbAsyncClient.class);
        final ObservedPageFuture<QueryResponse> firstPage = new ObservedPageFuture<>();
        when(client.query(any(QueryRequest.class))).thenReturn(firstPage);
        RecordingRow.CONVERTED.set(0);

        final CompletableFuture<List<RecordingRow>> result = new AsyncDynamoDBExecutor(client).list(CANCEL_TEST_REQUEST, RecordingRow.class);
        assertTrue(result.cancel(true));
        firstPage.complete(PAGE_WITH_MORE);
        firstPage.awaitPageChain();

        assertEquals(0, RecordingRow.CONVERTED.get());
        verify(client, times(1)).query(any(QueryRequest.class));
    }

    @Test
    public void cancellationWhileReadingTheContinuationKeyPreventsTheNextRequest() throws Exception {
        for (final boolean list : List.of(true, false)) {
            final DynamoDbAsyncClient client = mock(DynamoDbAsyncClient.class);
            final ObservedPageFuture<QueryResponse> first = new ObservedPageFuture<>();
            when(client.query(any(QueryRequest.class))).thenReturn(first);

            try (AsyncDynamoDBExecutor executor = new AsyncDynamoDBExecutor(client)) {
                final CompletableFuture<?> result = list ? executor.list(CANCEL_TEST_REQUEST) : executor.query(CANCEL_TEST_REQUEST);
                final QueryResponse page = mock(QueryResponse.class);
                // Reproduce a timeout after the decoder's last completion check without timing a race.
                when(page.lastEvaluatedKey()).thenAnswer(call -> {
                    result.cancel(false);
                    return LAST_KEY;
                });

                first.complete(page);
                first.awaitPageChain();
                assertTrue(result.isCancelled());
                verify(client).query(any(QueryRequest.class));
            }
        }
    }

    @Test
    public void testCancelledReturnedFuture_ListPageInFlightAtCancelIsNotConverted() throws Exception {
        // list: cancelled while page 2 is in flight -> page 2 is not converted and page 3 is not requested.
        final DynamoDbAsyncClient client = mock(DynamoDbAsyncClient.class);
        final ObservedPageFuture<QueryResponse> secondPage = new ObservedPageFuture<>();
        when(client.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(PAGE_WITH_MORE), secondPage);
        RecordingRow.CONVERTED.set(0);

        final CompletableFuture<List<RecordingRow>> result = new AsyncDynamoDBExecutor(client).list(CANCEL_TEST_REQUEST, RecordingRow.class);
        verify(client, timeout(5000).times(2)).query(any(QueryRequest.class));
        awaitDependent(secondPage);
        assertEquals(1, RecordingRow.CONVERTED.get());

        assertTrue(result.cancel(true));
        secondPage.complete(QueryResponse.builder().items(List.of(Map.of("id", AttributeValue.fromS("2")))).lastEvaluatedKey(LAST_KEY).build());
        secondPage.awaitPageChain();

        assertEquals(1, RecordingRow.CONVERTED.get());
        verify(client, times(2)).query(any(QueryRequest.class));
    }

    @Test
    public void testCancelledReturnedFuture_FirstRawQueryPageDeliveredAfterCancelIsNotRead() throws Exception {
        // query(Map): cancelled before the first page arrives -> the first page is not read at all.
        final DynamoDbAsyncClient client = mock(DynamoDbAsyncClient.class);
        final ObservedPageFuture<QueryResponse> firstPage = new ObservedPageFuture<>();
        when(client.query(any(QueryRequest.class))).thenReturn(firstPage);

        final CompletableFuture<Dataset> result = new AsyncDynamoDBExecutor(client).query(CANCEL_TEST_REQUEST, Map.class);
        assertTrue(result.cancel(true));
        final QueryResponse lateFirstPage = mock(QueryResponse.class);
        firstPage.complete(lateFirstPage);
        firstPage.awaitPageChain();

        verifyNoInteractions(lateFirstPage);
        verify(client, times(1)).query(any(QueryRequest.class));
    }

    @Test
    public void testCancelledReturnedFuture_RawQueryPageInFlightAtCancelIsNotRead() throws Exception {
        // query(Map): cancelled while page 2 is in flight -> page 2 is not read and page 3 is not requested.
        final DynamoDbAsyncClient client = mock(DynamoDbAsyncClient.class);
        final ObservedPageFuture<QueryResponse> secondPage = new ObservedPageFuture<>();
        when(client.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(PAGE_WITH_MORE), secondPage);

        final CompletableFuture<Dataset> result = new AsyncDynamoDBExecutor(client).query(CANCEL_TEST_REQUEST, Map.class);
        verify(client, timeout(5000).times(2)).query(any(QueryRequest.class));
        awaitDependent(secondPage);

        assertTrue(result.cancel(true));
        final QueryResponse lateSecondPage = mock(QueryResponse.class);
        secondPage.complete(lateSecondPage);
        secondPage.awaitPageChain();

        verifyNoInteractions(lateSecondPage);
        verify(client, times(2)).query(any(QueryRequest.class));
    }

    /**
     * A null later page (e.g. an un-stubbed client) in the raw-Map query Dataset path ends the result with the rows of the
     * earlier pages, in the sync query and in the async query's appendRawQueryPages, instead of throwing NullPointerException
     * (before, the null page's items()/hasItems() was dereferenced).
     */
    @Test
    public void testRawMapQueryDataset_NullLaterPageKeepsEarlierRows() throws Exception {
        when(mockDynamoDbClient.query(any(QueryRequest.class))).thenReturn(PAGE_WITH_MORE, (QueryResponse) null);

        final Dataset syncResult = executor.query(CANCEL_TEST_REQUEST, Map.class);
        assertEquals(1, syncResult.size());
        assertEquals("1", syncResult.get(0, syncResult.getColumnIndex("id")));
        verify(mockDynamoDbClient, times(2)).query(any(QueryRequest.class));

        when(mockAsyncClient.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(PAGE_WITH_MORE),
                CompletableFuture.completedFuture(null));

        final Dataset asyncResult = new AsyncDynamoDBExecutor(mockAsyncClient).query(CANCEL_TEST_REQUEST, Map.class).get(5, TimeUnit.SECONDS);
        assertEquals(1, asyncResult.size());
        assertEquals("1", asyncResult.get(0, asyncResult.getColumnIndex("id")));
        verify(mockAsyncClient, times(2)).query(any(QueryRequest.class));
    }

    private static final List<Map<String, AttributeValue>> RETRY_ROWS = List.of(Map.of("id", AttributeValue.fromS("1")));
    private static final QueryRequest RETRY_QUERY = QueryRequest.builder().tableName("TestTable").build();
    private static final ScanRequest RETRY_SCAN = ScanRequest.builder().tableName("TestTable").build();

    private static DynamoDbException throttled() {
        return (DynamoDbException) DynamoDbException.builder().message("throttled").build();
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testSyncStream_RetryAfterFailedFirstPageSendsTheRequestAgain() {
        when(mockDynamoDbClient.query(any(QueryRequest.class))).thenThrow(throttled()).thenReturn(QueryResponse.builder().items(RETRY_ROWS).build());

        try (Stream<Map> s = executor.stream(RETRY_QUERY, Map.class)) {
            assertRetriedFirstPage(s.iterator(), DynamoDbException.class);
        }

        verify(mockDynamoDbClient, times(2)).query(any(QueryRequest.class));
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testSyncScan_RetryAfterFailedFirstPageSendsTheRequestAgain() {
        when(mockDynamoDbClient.scan(any(ScanRequest.class))).thenThrow(throttled()).thenReturn(ScanResponse.builder().items(RETRY_ROWS).build());

        try (Stream<Map> s = executor.scan(RETRY_SCAN, Map.class)) {
            assertRetriedFirstPage(s.iterator(), DynamoDbException.class);
        }

        verify(mockDynamoDbClient, times(2)).scan(any(ScanRequest.class));
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testAsyncStream_RetryAfterFailedFirstPageSendsTheRequestAgain() throws Exception {
        when(mockAsyncClient.query(any(QueryRequest.class))).thenReturn(CompletableFuture.failedFuture(throttled()),
                CompletableFuture.completedFuture(QueryResponse.builder().items(RETRY_ROWS).build()));

        try (Stream<Map> s = new AsyncDynamoDBExecutor(mockAsyncClient).stream(RETRY_QUERY, Map.class).get()) {
            assertRetriedFirstPage(s.iterator(), RuntimeException.class);
        }

        verify(mockAsyncClient, times(2)).query(any(QueryRequest.class));
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testAsyncScan_RetryAfterFailedFirstPageSendsTheRequestAgain() throws Exception {
        when(mockAsyncClient.scan(any(ScanRequest.class))).thenReturn(CompletableFuture.failedFuture(throttled()),
                CompletableFuture.completedFuture(ScanResponse.builder().items(RETRY_ROWS).build()));

        try (Stream<Map> s = new AsyncDynamoDBExecutor(mockAsyncClient).scan(RETRY_SCAN, Map.class).get()) {
            assertRetriedFirstPage(s.iterator(), RuntimeException.class);
        }

        verify(mockAsyncClient, times(2)).scan(any(ScanRequest.class));
    }

    /**
     * Asserts that a failed first page request is sent again when the caller retries hasNext() on a sync or async stream/scan
     * iterator. The iterators must keep their first-page flag set until the
     * first request succeeds; clearing it before the request would make the retry end the stream without sending one.
     */
    @SuppressWarnings("rawtypes")
    private static void assertRetriedFirstPage(final Iterator<Map> iter, final Class<? extends RuntimeException> failure) {
        assertThrows(failure, iter::hasNext);
        assertTrue(iter.hasNext());
        assertEquals("1", iter.next().get("id"));
        assertFalse(iter.hasNext());
    }

    public abstract static class AbstractRowMap extends HashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }

    /**
     * A Map row class that cannot be instantiated fails when a row is converted, as documented, not when the row mapper is
     * created. The map supplier must stay lazily resolved; resolving it
     * eagerly would make an empty result fail instead of returning no rows (and, in the async list, make the call itself throw).
     */
    @Test
    public void testUnconstructibleMapRowClass_EmptyResultReturnsNoRowsAndRowConversionStillFails() throws Exception {
        final QueryRequest queryRequest = QueryRequest.builder().tableName("TestTable").build();
        final ScanRequest scanRequest = ScanRequest.builder().tableName("TestTable").build();
        final QueryResponse emptyQuery = QueryResponse.builder().items(List.of()).build();
        final QueryResponse oneRow = QueryResponse.builder().items(List.of(Map.of("id", AttributeValue.fromS("1")))).build();

        when(mockDynamoDbClient.query(any(QueryRequest.class))).thenReturn(emptyQuery);
        when(mockDynamoDbClient.scan(any(ScanRequest.class))).thenReturn(ScanResponse.builder().items(List.of()).build());

        assertTrue(executor.list(queryRequest, AbstractRowMap.class).isEmpty());
        try (Stream<AbstractRowMap> s = executor.stream(queryRequest, AbstractRowMap.class)) {
            assertTrue(s.toList().isEmpty());
        }
        try (Stream<AbstractRowMap> s = executor.scan(scanRequest, AbstractRowMap.class)) {
            assertTrue(s.toList().isEmpty());
        }

        final AsyncDynamoDBExecutor asyncExecutor = new AsyncDynamoDBExecutor(mockAsyncClient);
        when(mockAsyncClient.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(emptyQuery),
                CompletableFuture.completedFuture(oneRow));
        assertTrue(asyncExecutor.list(queryRequest, AbstractRowMap.class).get().isEmpty());

        final ExecutionException asyncFailure = assertThrows(ExecutionException.class, () -> asyncExecutor.list(queryRequest, AbstractRowMap.class).get());
        assertTrue(asyncFailure.getCause() instanceof IllegalArgumentException, String.valueOf(asyncFailure.getCause()));

        when(mockDynamoDbClient.query(any(QueryRequest.class))).thenReturn(oneRow);
        assertThrows(IllegalArgumentException.class, () -> executor.list(queryRequest, AbstractRowMap.class));
        try (Stream<AbstractRowMap> s = executor.stream(queryRequest, AbstractRowMap.class)) {
            assertThrows(IllegalArgumentException.class, s::toList);
        }
    }
}
