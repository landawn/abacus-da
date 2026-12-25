package com.landawn.abacus.da.aws.dynamodb.v2;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.stream.Stream;

import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeAction;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.BatchGetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.BatchGetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemResponse;
import software.amazon.awssdk.services.dynamodb.model.DeleteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.DeleteItemResponse;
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
 * Pins the SDK v2 {@link AsyncDynamoDBExecutor} contracts whose Javadoc was completed in the 2026-12-16b review.
 */
public class AsyncDynamoDBExecutorDeepReview1216bTest {

    private static final String TABLE = "T";

    @Test
    void cancellationDuringTheNextDispatchAlsoCancelsTheNewRequest() {
        final var client = mock(DynamoDbAsyncClient.class);
        final var request = QueryRequest.builder().tableName(TABLE).build();
        final var next = Map.of("id", AttributeValue.fromS("cursor"));
        final var first = new CompletableFuture<QueryResponse>();
        final var second = new CompletableFuture<QueryResponse>();
        when(client.query(request)).thenReturn(first);
        try (var executor = new AsyncDynamoDBExecutor(client, Runnable::run)) {
            final var rows = executor.list(request);
            // The first page is finished, but query() has not yet handed back the next page's future.
            // Cancelling here exercises that interval deterministically without a thread or a sleep.
            when(client.query(request.copy(builder -> builder.exclusiveStartKey(next)))).thenAnswer(call -> {
                rows.cancel(true);
                return second;
            });
            first.complete(QueryResponse.builder().lastEvaluatedKey(next).build());
            assertTrue(rows.isCancelled());
            assertTrue(second.isCancelled());
            verify(client, times(2)).query(any(QueryRequest.class));
        }
    }

    /**
     * {@code Mapper.updateItem(T)} and {@code updateItem(T, String)} are upserts, as the v1 mapper documents: the request carries
     * no condition, so DynamoDB creates the item when no item has the key.
     */
    @Test
    public void mapperUpdateItem_sendsNoCondition_soItIsAnUpsert() throws Exception {
        final DynamoDbAsyncClient client = mock(DynamoDbAsyncClient.class);
        final AtomicReference<UpdateItemRequest> sent = new AtomicReference<>();
        when(client.updateItem(any(UpdateItemRequest.class))).thenAnswer(invocation -> {
            sent.set(invocation.getArgument(0));
            return CompletableFuture.completedFuture(UpdateItemResponse.builder().build());
        });

        final AsyncDynamoDBExecutor.Mapper<Item> mapper = new AsyncDynamoDBExecutor(client).mapper(Item.class, TABLE, NamingPolicy.CAMEL_CASE);
        final Item item = new Item();
        item.setId("k1");
        item.setName("n1");

        for (final String returnValues : new String[] { null, "ALL_NEW" }) {
            sent.set(null);
            (returnValues == null ? mapper.updateItem(item) : mapper.updateItem(item, returnValues)).get(5, TimeUnit.SECONDS);

            final UpdateItemRequest request = sent.get();
            assertEquals(TABLE, request.tableName());
            assertNull(request.conditionExpression());
            assertFalse(request.hasExpected());
            assertNull(request.updateExpression());
            assertEquals(Map.of("id", "k1"), Map.of("id", request.key().get("id").s()));
            assertEquals(AttributeAction.PUT, request.attributeUpdates().get("name").action());
            assertEquals("n1", request.attributeUpdates().get("name").value().s());
            assertFalse(request.attributeUpdates().containsKey("id"));
        }
    }

    /**
     * {@code stream} and {@code scan} send no request before the stream is consumed: a client that throws on the first request
     * does not make the call throw nor fail the returned future; the consuming stream operation throws it.
     */
    @Test
    public void streamAndScan_firstRequestThrowsOnlyWhenTheStreamIsConsumed() throws Exception {
        final DynamoDbAsyncClient client = mock(DynamoDbAsyncClient.class);
        final IllegalStateException thrown = new IllegalStateException("client threw");
        when(client.query(any(QueryRequest.class))).thenThrow(thrown);
        when(client.scan(any(ScanRequest.class))).thenThrow(thrown);

        final AsyncDynamoDBExecutor executor = new AsyncDynamoDBExecutor(client);
        final CompletableFuture<Stream<Map<String, Object>>> queried = executor.stream(QueryRequest.builder().tableName(TABLE).build());
        final CompletableFuture<Stream<Map<String, Object>>> scanned = executor.scan(ScanRequest.builder().tableName(TABLE).build());

        final Stream<Map<String, Object>> queryStream = queried.get(5, TimeUnit.SECONDS);
        final Stream<Map<String, Object>> scanStream = scanned.get(5, TimeUnit.SECONDS);
        verify(client, never()).query(any(QueryRequest.class));
        verify(client, never()).scan(any(ScanRequest.class));
        assertTrue(queried.isDone() && !queried.isCompletedExceptionally());
        assertTrue(scanned.isDone() && !scanned.isCompletedExceptionally());

        assertSame(thrown, assertThrows(IllegalStateException.class, queryStream::toList));
        assertSame(thrown, assertThrows(IllegalStateException.class, scanStream::toList));
    }

    @Test
    public void streamAndScan_returnAlreadyCompletedFuturesSynchronously() {
        final DynamoDbAsyncClient client = mock(DynamoDbAsyncClient.class);
        final AsyncDynamoDBExecutor executor = new AsyncDynamoDBExecutor(client);

        final CompletableFuture<Stream<Map<String, Object>>> queryFuture = executor.stream(QueryRequest.builder().tableName(TABLE).build());
        final CompletableFuture<Stream<Map<String, Object>>> scanFuture = executor.scan(ScanRequest.builder().tableName(TABLE).build());

        // Returning CompletableFuture.completedFuture avoids scheduling onto ForkJoinPool.commonPool().
        assertTrue(queryFuture.isDone() && !queryFuture.isCompletedExceptionally());
        assertTrue(scanFuture.isDone() && !scanFuture.isCompletedExceptionally());
        verify(client, never()).query(any(QueryRequest.class));
        verify(client, never()).scan(any(ScanRequest.class));
    }

    @Test
    public void listAndQuery_cancelAndTimeoutCancelInFlightPageFuture() throws Exception {
        final QueryResponse pageWithMore = QueryResponse.builder()
                .items(List.of(Map.of("id", AttributeValue.fromS("1"))))
                .lastEvaluatedKey(Map.of("id", AttributeValue.fromS("1")))
                .build();

        // 1. Multi-page cancel before page 1 cancels firstPage actively.
        final DynamoDbAsyncClient client1 = mock(DynamoDbAsyncClient.class);
        final ObservedPageFuture<QueryResponse> firstPage = new ObservedPageFuture<>();
        when(client1.query(any(QueryRequest.class))).thenReturn(firstPage);
        final CompletableFuture<List<Map<String, Object>>> listFuture = new AsyncDynamoDBExecutor(client1)
                .list(QueryRequest.builder().tableName(TABLE).build());
        assertTrue(listFuture.cancel(true));
        assertTrue(firstPage.isCancelled());
        firstPage.awaitPageChain();

        // 2. Multi-page timeout during page 2 cancels secondPage actively.
        final DynamoDbAsyncClient client2 = mock(DynamoDbAsyncClient.class);
        final ObservedPageFuture<QueryResponse> secondPage = new ObservedPageFuture<>();
        when(client2.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(pageWithMore), secondPage);
        final CompletableFuture<Dataset> queryFuture = new AsyncDynamoDBExecutor(client2).query(QueryRequest.builder().tableName(TABLE).build());
        verify(client2, timeout(5000).times(2)).query(any(QueryRequest.class));
        // Wait until page 2 has been published to activePage and its callback attached before timing out.
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (secondPage.getNumberOfDependents() == 0) {
            assertTrue(System.nanoTime() < deadline, "page 2 callback was not attached in time");
            Thread.onSpinWait();
        }
        final ExecutionException timeoutEx = assertThrows(ExecutionException.class,
                () -> queryFuture.orTimeout(1, TimeUnit.MILLISECONDS).get(5, TimeUnit.SECONDS));
        assertTrue(timeoutEx.getCause() instanceof TimeoutException);
        assertTrue(secondPage.isCancelled());
        secondPage.awaitPageChain();

        // 3. Single-page (exclusiveStartKey) cancel cancels the in-flight page future actively.
        final DynamoDbAsyncClient client3 = mock(DynamoDbAsyncClient.class);
        final ObservedPageFuture<QueryResponse> singlePage = new ObservedPageFuture<>();
        when(client3.query(any(QueryRequest.class))).thenReturn(singlePage);
        final QueryRequest singleReq = QueryRequest.builder().tableName(TABLE).exclusiveStartKey(Map.of("id", AttributeValue.fromS("0"))).build();
        final CompletableFuture<List<Map<String, Object>>> singleFuture = new AsyncDynamoDBExecutor(client3).list(singleReq);
        assertTrue(singleFuture.cancel(true));
        assertTrue(singlePage.isCancelled());
        singlePage.awaitPageChain();
    }

    /** A converted read future is a dependent of the SDK future, so its early completion has to be passed on explicitly. */
    @Test
    public void getItemAndBatchGetItem_cancelAndTimeoutCancelInFlightRequest() throws Exception {
        final Map<String, AttributeValue> key = Map.of("id", AttributeValue.fromS("1"));
        final Map<String, KeysAndAttributes> keys = Map.of(TABLE, KeysAndAttributes.builder().keys(key).build());
        final Item item = new Item();
        item.setId("1");

        final List<Function<AsyncDynamoDBExecutor, CompletableFuture<?>>> reads = List.of( //
                executor -> executor.getItem(TABLE, key), //
                executor -> executor.getItem(TABLE, key, true, Item.class), //
                executor -> executor.batchGetItem(keys), //
                executor -> executor.batchGetItem(keys, "TOTAL", Item.class), //
                executor -> executor.mapper(Item.class, TABLE, NamingPolicy.CAMEL_CASE).getItem(item), //
                executor -> executor.mapper(Item.class, TABLE, NamingPolicy.CAMEL_CASE).batchGetItem(List.of(item)), //
                executor -> executor.mapper(Item.class, TABLE, NamingPolicy.CAMEL_CASE).batchGetItem(List.of(item), "TOTAL"), //
                executor -> executor.mapper(Item.class, TABLE, NamingPolicy.CAMEL_CASE).batchGetItem(BatchGetItemRequest.builder().requestItems(keys).build()));

        for (int i = 0; i < reads.size(); i++) {
            for (final boolean timeout : new boolean[] { false, true }) {
                final DynamoDbAsyncClient client = mock(DynamoDbAsyncClient.class);
                final CompletableFuture<GetItemResponse> get = new CompletableFuture<>();
                final CompletableFuture<BatchGetItemResponse> batch = new CompletableFuture<>();
                when(client.getItem(any(GetItemRequest.class))).thenReturn(get);
                when(client.batchGetItem(any(BatchGetItemRequest.class))).thenReturn(batch);

                final CompletableFuture<?> result = reads.get(i).apply(new AsyncDynamoDBExecutor(client));

                if (timeout) {
                    final ExecutionException failure = assertThrows(ExecutionException.class,
                            () -> result.orTimeout(1, TimeUnit.MILLISECONDS).get(5, TimeUnit.SECONDS));
                    assertTrue(failure.getCause() instanceof TimeoutException);
                    // The waiting thread can wake up just before the timeout thread runs the dependent action.
                    CompletableFuture.anyOf(get, batch).handle((response, error) -> null).get(5, TimeUnit.SECONDS);
                } else {
                    assertTrue(result.cancel(true));
                }

                assertTrue(get.isCancelled() ^ batch.isCancelled(), "read " + i);
            }
        }
    }

    @Test
    void writesPropagateCancellationTimeoutAndSdkFailure() throws Exception {
        for (final String mode : List.of("cancel", "timeout", "failure")) {
            final DynamoDbAsyncClient client = mock(DynamoDbAsyncClient.class);
            final CompletableFuture<PutItemResponse> put = new CompletableFuture<>();
            final CompletableFuture<BatchWriteItemResponse> batch = new CompletableFuture<>();
            final CompletableFuture<UpdateItemResponse> update = new CompletableFuture<>();
            final CompletableFuture<DeleteItemResponse> delete = new CompletableFuture<>();
            when(client.putItem(any(PutItemRequest.class))).thenReturn(put);
            when(client.batchWriteItem(any(BatchWriteItemRequest.class))).thenReturn(batch);
            when(client.updateItem(any(UpdateItemRequest.class))).thenReturn(update);
            when(client.deleteItem(any(DeleteItemRequest.class))).thenReturn(delete);

            final AsyncDynamoDBExecutor executor = new AsyncDynamoDBExecutor(client);
            final List<CompletableFuture<?>> requests = List.of(put, batch, update, delete);
            final List<CompletableFuture<?>> results = List.of(executor.putItem(PutItemRequest.builder().tableName(TABLE).build()),
                    executor.batchWriteItem(BatchWriteItemRequest.builder().build()), executor.updateItem(UpdateItemRequest.builder().tableName(TABLE).build()),
                    executor.deleteItem(DeleteItemRequest.builder().tableName(TABLE).build()));

            for (int i = 0; i < requests.size(); i++) {
                final CompletableFuture<?> request = requests.get(i);
                final CompletableFuture<?> result = results.get(i);
                if (mode.equals("failure")) {
                    final RuntimeException failure = new IllegalStateException("write failed");
                    request.completeExceptionally(failure);
                    assertSame(failure, assertThrows(ExecutionException.class, () -> result.get(5, TimeUnit.SECONDS)).getCause());
                    assertFalse(request.isCancelled());
                    continue;
                }

                if (mode.equals("timeout")) {
                    final ExecutionException failure = assertThrows(ExecutionException.class,
                            () -> result.orTimeout(1, TimeUnit.MILLISECONDS).get(5, TimeUnit.SECONDS));
                    assertTrue(failure.getCause() instanceof TimeoutException);
                    request.handle((response, error) -> null).get(5, TimeUnit.SECONDS);
                } else {
                    assertTrue(result.cancel(true));
                }
                assertTrue(request.isCancelled(), mode + " for write " + i);
            }
        }
    }

    @Test
    public void constructorWithCustomPageExecutor_runsMultiPageOnSuppliedExecutor_skipsForSinglePage() throws Exception {
        final DynamoDbAsyncClient client = mock(DynamoDbAsyncClient.class);
        assertThrows(IllegalArgumentException.class, () -> new AsyncDynamoDBExecutor(null, Runnable::run));
        assertThrows(IllegalArgumentException.class, () -> new AsyncDynamoDBExecutor(client, null));

        final AtomicInteger pageExecutorCalls = new AtomicInteger();
        final Executor customExecutor = task -> {
            pageExecutorCalls.incrementAndGet();
            task.run();
        };

        final QueryResponse page1 = QueryResponse.builder()
                .items(List.of(Map.of("id", AttributeValue.fromS("1"))))
                .lastEvaluatedKey(Map.of("id", AttributeValue.fromS("1")))
                .build();
        final QueryResponse page2 = QueryResponse.builder().items(List.of(Map.of("id", AttributeValue.fromS("2")))).build();
        when(client.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(page1), CompletableFuture.completedFuture(page2));

        final AsyncDynamoDBExecutor executor = new AsyncDynamoDBExecutor(client, customExecutor);

        // Single-page request (with exclusiveStartKey) bypasses pageExecutor completely.
        final QueryRequest singleReq = QueryRequest.builder().tableName(TABLE).exclusiveStartKey(Map.of("id", AttributeValue.fromS("0"))).build();
        final List<Map<String, Object>> singleResult = executor.list(singleReq).get(5, TimeUnit.SECONDS);
        assertEquals(1, singleResult.size());
        assertEquals(0, pageExecutorCalls.get());

        // Auto-paginating request (without exclusiveStartKey) uses the supplied pageExecutor.
        when(client.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(page1), CompletableFuture.completedFuture(page2));
        final List<Map<String, Object>> multiResult = executor.list(QueryRequest.builder().tableName(TABLE).build()).get(5, TimeUnit.SECONDS);
        assertEquals(2, multiResult.size());
        assertEquals(2, pageExecutorCalls.get());
        verify(client, times(3)).query(any(QueryRequest.class));
    }

    @Test
    public void immediatePagesOnAnInlineExecutorUseBoundedStackSpace() throws Exception {
        final int pages = 5_000;
        final DynamoDbAsyncClient client = mock(DynamoDbAsyncClient.class);
        final AtomicInteger callbacks = new AtomicInteger();
        final AsyncDynamoDBExecutor executor = new AsyncDynamoDBExecutor(client, task -> {
            callbacks.incrementAndGet();
            task.run();
        });
        when(client.query(any(QueryRequest.class))).thenAnswer(inv -> {
            final QueryRequest request = inv.getArgument(0);
            final int page = request.hasExclusiveStartKey() ? Integer.parseInt(request.exclusiveStartKey().get("id").n()) + 1 : 1;
            final Map<String, AttributeValue> key = Map.of("id", AttributeValue.fromN(Integer.toString(page)));
            // A filtered page can be empty and still have a continuation.
            final QueryResponse response = page == pages ? QueryResponse.builder().items(List.of(key)).build()
                    : QueryResponse.builder().lastEvaluatedKey(key).build();
            return CompletableFuture.completedFuture(response);
        });

        final QueryRequest request = QueryRequest.builder().tableName(TABLE).build();
        assertEquals(List.of(Map.of("id", "5000")), executor.list(request).get(10, TimeUnit.SECONDS));
        assertEquals(pages, callbacks.get());
        final Dataset data = executor.query(request).get(10, TimeUnit.SECONDS);
        assertEquals(1, data.size());
        assertEquals("5000", data.get(0, 0));
        assertEquals(2 * pages, callbacks.get());
    }

    @Test
    public void streamAndScan_interruptedAwaitPageCancelsInFlightFuture() {
        final DynamoDbAsyncClient client = mock(DynamoDbAsyncClient.class);
        final CompletableFuture<QueryResponse> pendingQuery = new CompletableFuture<>();
        final CompletableFuture<ScanResponse> pendingScan = new CompletableFuture<>();
        when(client.query(any(QueryRequest.class))).thenReturn(pendingQuery);
        when(client.scan(any(ScanRequest.class))).thenReturn(pendingScan);
        final AsyncDynamoDBExecutor executor = new AsyncDynamoDBExecutor(client);

        // Pre-interrupting the calling thread makes CompletableFuture.get() throw InterruptedException deterministically.
        try (Stream<Map<String, Object>> qs = executor.stream(QueryRequest.builder().tableName(TABLE).build()).join()) {
            Thread.currentThread().interrupt();
            assertThrows(RuntimeException.class, qs::toList);
            assertTrue(Thread.currentThread().isInterrupted());
            assertTrue(pendingQuery.isCancelled());
        } finally {
            Thread.interrupted();
        }

        try (Stream<Map<String, Object>> ss = executor.scan(ScanRequest.builder().tableName(TABLE).build()).join()) {
            Thread.currentThread().interrupt();
            assertThrows(RuntimeException.class, ss::toList);
            assertTrue(Thread.currentThread().isInterrupted());
            assertTrue(pendingScan.isCancelled());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    public void batchWriteItemMap_delegatesToBatchWriteItemRequest() throws Exception {
        final DynamoDbAsyncClient client = mock(DynamoDbAsyncClient.class);
        final BatchWriteItemResponse expected = BatchWriteItemResponse.builder().build();
        when(client.batchWriteItem(any(BatchWriteItemRequest.class))).thenReturn(CompletableFuture.completedFuture(expected));
        final AsyncDynamoDBExecutor executor = new AsyncDynamoDBExecutor(client);

        final Map<String, List<WriteRequest>> items = Map.of(TABLE,
                List.of(WriteRequest.builder().putRequest(PutRequest.builder().item(DynamoDBExecutor.asItem("id", "1")).build()).build()));
        assertSame(expected, executor.batchWriteItem(items).get(5, TimeUnit.SECONDS));

        final ArgumentCaptor<BatchWriteItemRequest> captor = ArgumentCaptor.forClass(BatchWriteItemRequest.class);
        verify(client).batchWriteItem(captor.capture());
        assertEquals(items, captor.getValue().requestItems());
    }

    public static class Item {
        private String id;
        private String name;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }
}
