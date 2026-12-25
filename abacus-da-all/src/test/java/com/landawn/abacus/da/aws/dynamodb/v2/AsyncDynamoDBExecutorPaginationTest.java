/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.aws.dynamodb.v2;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;

import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.stream.Stream;

import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.QueryRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;
import software.amazon.awssdk.services.dynamodb.model.ResourceNotFoundException;
import software.amazon.awssdk.services.dynamodb.model.ScanRequest;
import software.amazon.awssdk.services.dynamodb.model.ScanResponse;

/**
 * Verifies SDK v2 {@link AsyncDynamoDBExecutor} auto-pagination, page-executor scheduling, stack-safety,
 * cancellation/timeout propagation via {@link ObservedPageFuture}, and failure-threading contracts.
 */
public class AsyncDynamoDBExecutorPaginationTest extends MockitoTestBase {

    private static final String TABLE = "TestTable";
    private static final QueryRequest BASE_QUERY = QueryRequest.builder().tableName(TABLE).build();
    private static final Map<String, AttributeValue> LAST_KEY = Map.of("id", AttributeValue.fromS("1"));
    private static final QueryResponse PAGE_WITH_MORE = QueryResponse.builder()
            .items(List.of(Map.of("id", AttributeValue.fromS("1"))))
            .lastEvaluatedKey(LAST_KEY)
            .build();
    private static final List<String> PAGINATING_QUERY_METHODS = List.of("list", "list(Entity)", "query", "query(LinkedHashMap)", "query(Entity)",
            "mapper.list", "mapper.query");

    @Mock
    private DynamoDbAsyncClient mockDynamoDbAsyncClient;

    private AsyncDynamoDBExecutor asyncExecutor;

    @BeforeEach
    public void setUp() {
        asyncExecutor = new AsyncDynamoDBExecutor(mockDynamoDbAsyncClient);
    }

    // ---- Multi-page list, query, stream & scan ----

    @Test
    public void testListMergesPagesWithOneRowMapperMatchingSyncExecutor() throws Exception {
        final Map<String, AttributeValue> key1 = Map.of("id", AttributeValue.fromS("2"));
        final Map<String, AttributeValue> key2 = Map.of("id", AttributeValue.fromS("2b"));
        final QueryResponse page1 = QueryResponse.builder()
                .items(List.of(Map.of("id", AttributeValue.fromS("1"), "name", AttributeValue.fromS("a")),
                        Map.of("id", AttributeValue.fromS("2"), "name", AttributeValue.fromS("b"))))
                .lastEvaluatedKey(key1)
                .build();
        final QueryResponse page2 = QueryResponse.builder().lastEvaluatedKey(key2).build();
        final QueryResponse page3 = QueryResponse.builder().items(List.of(Map.of("id", AttributeValue.fromS("3"), "name", AttributeValue.fromS("c")))).build();

        for (final Class<?> rowType : List.of(TestEntity.class, Map.class)) {
            final DynamoDbAsyncClient asyncClient = mock(DynamoDbAsyncClient.class);
            when(asyncClient.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(page1), CompletableFuture.completedFuture(page2),
                    CompletableFuture.completedFuture(page3));
            final DynamoDbClient syncClient = mock(DynamoDbClient.class);
            when(syncClient.query(any(QueryRequest.class))).thenReturn(page1, page2, page3);

            final List<?> asyncRows = new AsyncDynamoDBExecutor(asyncClient).list(BASE_QUERY, rowType).get(5, TimeUnit.SECONDS);
            final List<?> syncRows = new DynamoDBExecutor(syncClient).list(BASE_QUERY, rowType);

            assertEquals(3, asyncRows.size(), rowType.getSimpleName());
            assertEquals(List.of("1", "2", "3"), asyncRows.stream().map(AsyncDynamoDBExecutorPaginationTest::idOf).toList(), rowType.getSimpleName());
            assertEquals(List.of("a", "b", "c"), asyncRows.stream().map(AsyncDynamoDBExecutorPaginationTest::nameOf).toList(), rowType.getSimpleName());
            assertEquals(syncRows.stream().map(AsyncDynamoDBExecutorPaginationTest::idOf).toList(),
                    asyncRows.stream().map(AsyncDynamoDBExecutorPaginationTest::idOf).toList());
            assertEquals(syncRows.stream().map(AsyncDynamoDBExecutorPaginationTest::nameOf).toList(),
                    asyncRows.stream().map(AsyncDynamoDBExecutorPaginationTest::nameOf).toList());
            assertEquals(syncRows.get(0).getClass(), asyncRows.get(0).getClass(), rowType.getSimpleName());

            final ArgumentCaptor<QueryRequest> requests = ArgumentCaptor.forClass(QueryRequest.class);
            verify(asyncClient, times(3)).query(requests.capture());
            assertTrue(requests.getAllValues().get(0).exclusiveStartKey().isEmpty());
            assertEquals(key1, requests.getAllValues().get(1).exclusiveStartKey());
            assertEquals(key2, requests.getAllValues().get(2).exclusiveStartKey());
        }
    }

    @Test
    public void testListPaginationDoesNotBlockOnFutureGet() throws Exception {
        final QueryResponse page2 = QueryResponse.builder().items(List.of(Map.of("id", AttributeValue.fromS("2")))).build();
        final CompletableFuture<QueryResponse> page2Future = new CompletableFuture<>() {
            @Override
            public QueryResponse get() {
                throw new AssertionError("Pagination must compose the future instead of blocking on get()");
            }
        };
        page2Future.complete(page2);

        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(PAGE_WITH_MORE), page2Future);

        assertEquals(2, asyncExecutor.list(BASE_QUERY, Map.class).get().size());
    }

    @Test
    public void testQueryPaginationAggregatesImmutableItems() throws Exception {
        final QueryResponse page1 = QueryResponse.builder()
                .items(List.of(Map.of("id", AttributeValue.fromS("a"))))
                .lastEvaluatedKey(Map.of("id", AttributeValue.fromS("a")))
                .build();
        final QueryResponse page2 = QueryResponse.builder()
                .items(List.of(Map.of("id", AttributeValue.fromS("b")), Map.of("id", AttributeValue.fromS("c"))))
                .build();

        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(page1),
                CompletableFuture.completedFuture(page2));
        assertEquals(3, asyncExecutor.query(BASE_QUERY).get().size());

        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(page1),
                CompletableFuture.completedFuture(page2));
        assertEquals(3, asyncExecutor.query(BASE_QUERY, Map.class).get().size());
    }

    @Test
    public void testListAndQueryTreatRequestLimitAsPageSizeAndReadEveryPage() throws Exception {
        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class))).thenAnswer(inv -> {
            final QueryRequest request = inv.getArgument(0);
            return CompletableFuture.completedFuture(request.exclusiveStartKey().isEmpty() ? PAGE_WITH_MORE
                    : QueryResponse.builder().items(List.of(Map.of("id", AttributeValue.fromS("2")))).build());
        });
        final QueryRequest queryRequest = QueryRequest.builder().tableName(TABLE).limit(1).build();

        assertAll(
                () -> assertEquals(List.of("1", "2"),
                        asyncExecutor.list(queryRequest, TestEntity.class).get(5, TimeUnit.SECONDS).stream().map(TestEntity::getId).toList()),
                () -> assertEquals(2, asyncExecutor.list(queryRequest).get(5, TimeUnit.SECONDS).size()),
                () -> assertEquals(2, asyncExecutor.query(queryRequest).get(5, TimeUnit.SECONDS).size()),
                () -> assertEquals(2, asyncExecutor.query(queryRequest, TestEntity.class).get(5, TimeUnit.SECONDS).size()));

        final ArgumentCaptor<QueryRequest> requests = ArgumentCaptor.forClass(QueryRequest.class);
        verify(mockDynamoDbAsyncClient, times(8)).query(requests.capture());
        assertEquals(Collections.nCopies(8, 1), requests.getAllValues().stream().map(QueryRequest::limit).toList());
    }

    @Test
    public void testExclusiveStartKeyReturnsSinglePageForListAndQueryWhileStreamAndScanContinue() throws Exception {
        final Map<String, AttributeValue> esk = Map.of("id", AttributeValue.fromS("0"));
        final QueryRequest singlePageQuery = QueryRequest.builder().tableName(TABLE).exclusiveStartKey(esk).build();

        for (final String method : PAGINATING_QUERY_METHODS) {
            final DynamoDbAsyncClient client = mock(DynamoDbAsyncClient.class);
            when(client.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(PAGE_WITH_MORE),
                    CompletableFuture.completedFuture(QueryResponse.builder().items(List.of(Map.of("id", AttributeValue.fromS("2")))).build()));

            final Object value = invokePaginatingQuery(new AsyncDynamoDBExecutor(client), method, singlePageQuery).get(5, TimeUnit.SECONDS);
            assertEquals(1, value instanceof Dataset ? ((Dataset) value).size() : ((List<?>) value).size(), method);
            verify(client, times(1)).query(any(QueryRequest.class));
        }

        final Map<String, AttributeValue> key1 = Map.of("id", AttributeValue.fromS("1"));
        final Map<String, AttributeValue> key2 = Map.of("id", AttributeValue.fromS("2"));
        final List<Map<String, AttributeValue>> rows = List.of(key1, key2, Map.of("id", AttributeValue.fromS("3")));
        final List<Map<String, AttributeValue>> leks = Arrays.asList(key1, key2, null);

        final DynamoDbAsyncClient listClient = mock(DynamoDbAsyncClient.class);
        final DynamoDbAsyncClient streamClient = mock(DynamoDbAsyncClient.class);
        final DynamoDbAsyncClient scanClient = mock(DynamoDbAsyncClient.class);
        final Function<QueryRequest, CompletableFuture<QueryResponse>> queryPage = request -> {
            final int i = request.exclusiveStartKey().equals(esk) ? 0 : request.exclusiveStartKey().equals(key1) ? 1 : 2;
            final QueryResponse.Builder page = QueryResponse.builder().items(List.of(rows.get(i)));
            return CompletableFuture.completedFuture(leks.get(i) == null ? page.build() : page.lastEvaluatedKey(leks.get(i)).build());
        };
        when(listClient.query(any(QueryRequest.class))).thenAnswer(inv -> queryPage.apply(inv.getArgument(0)));
        when(streamClient.query(any(QueryRequest.class))).thenAnswer(inv -> queryPage.apply(inv.getArgument(0)));
        when(scanClient.scan(any(ScanRequest.class))).thenAnswer(inv -> {
            final ScanRequest request = inv.getArgument(0);
            final int i = request.exclusiveStartKey().equals(esk) ? 0 : request.exclusiveStartKey().equals(key1) ? 1 : 2;
            final ScanResponse.Builder page = ScanResponse.builder().items(List.of(rows.get(i)));
            return CompletableFuture.completedFuture(leks.get(i) == null ? page.build() : page.lastEvaluatedKey(leks.get(i)).build());
        });

        final QueryRequest queryRequest = QueryRequest.builder().tableName(TABLE).exclusiveStartKey(esk).limit(1).build();
        final ScanRequest scanRequest = ScanRequest.builder().tableName(TABLE).exclusiveStartKey(esk).limit(1).build();

        final List<TestEntity> listed = new AsyncDynamoDBExecutor(listClient).list(queryRequest, TestEntity.class).get(5, TimeUnit.SECONDS);
        final List<String> streamed = new AsyncDynamoDBExecutor(streamClient).stream(queryRequest, TestEntity.class)
                .get(5, TimeUnit.SECONDS)
                .map(TestEntity::getId)
                .toList();
        final List<String> scanned = new AsyncDynamoDBExecutor(scanClient).scan(scanRequest, TestEntity.class)
                .get(5, TimeUnit.SECONDS)
                .map(TestEntity::getId)
                .toList();

        final ArgumentCaptor<QueryRequest> streamRequests = ArgumentCaptor.forClass(QueryRequest.class);
        final ArgumentCaptor<ScanRequest> scanRequests = ArgumentCaptor.forClass(ScanRequest.class);
        verify(listClient, times(1)).query(any(QueryRequest.class));
        verify(streamClient, times(3)).query(streamRequests.capture());
        verify(scanClient, times(3)).scan(scanRequests.capture());

        assertAll(() -> assertEquals(List.of("1"), listed.stream().map(TestEntity::getId).toList()), () -> assertEquals(List.of("1", "2", "3"), streamed),
                () -> assertEquals(List.of("1", "2", "3"), scanned),
                () -> assertEquals(List.of(esk, key1, key2), streamRequests.getAllValues().stream().map(QueryRequest::exclusiveStartKey).toList()),
                () -> assertEquals(List.of(esk, key1, key2), scanRequests.getAllValues().stream().map(ScanRequest::exclusiveStartKey).toList()),
                () -> assertEquals(List.of(1, 1, 1), streamRequests.getAllValues().stream().map(QueryRequest::limit).toList()),
                () -> assertEquals(List.of(1, 1, 1), scanRequests.getAllValues().stream().map(ScanRequest::limit).toList()));
    }

    @Test
    public void testStreamAndScanSkipEmptyIntermediatePages() throws Exception {
        final QueryResponse qp1 = QueryResponse.builder().items(List.of()).lastEvaluatedKey(Map.of("id", AttributeValue.fromS("k1"))).build();
        final QueryResponse qp2 = QueryResponse.builder()
                .items(List.of(Map.of("id", AttributeValue.fromS("1")), Map.of("id", AttributeValue.fromS("2"))))
                .build();
        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(qp1), CompletableFuture.completedFuture(qp2));
        try (Stream<Map<String, Object>> s = asyncExecutor.stream(BASE_QUERY).get()) {
            assertEquals(2, s.count());
        }

        final ScanResponse sp1 = ScanResponse.builder().items(List.of()).lastEvaluatedKey(Map.of("id", AttributeValue.fromS("k1"))).build();
        final ScanResponse sp2 = ScanResponse.builder()
                .items(List.of(Map.of("id", AttributeValue.fromS("1")), Map.of("id", AttributeValue.fromS("2")), Map.of("id", AttributeValue.fromS("3"))))
                .build();
        when(mockDynamoDbAsyncClient.scan(any(ScanRequest.class))).thenReturn(CompletableFuture.completedFuture(sp1), CompletableFuture.completedFuture(sp2));
        try (Stream<Map<String, Object>> s = asyncExecutor.scan(ScanRequest.builder().tableName(TABLE).build()).get()) {
            assertEquals(3, s.count());
        }
    }

    @Test
    public void testNullFirstAndLaterPagesEndPaginationCleanlyForListAndRawMapQuery() throws Exception {
        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(null));
        final List<TestEntity> emptyList = asyncExecutor.list(BASE_QUERY, TestEntity.class).get();
        assertNotNull(emptyList);
        assertTrue(emptyList.isEmpty());
        emptyList.add(new TestEntity());
        assertEquals(1, emptyList.size());
        assertTrue(asyncExecutor.query(BASE_QUERY, Map.class).get().isEmpty());

        final QueryResponse page1 = QueryResponse.builder()
                .items(List.of(Map.of("id", AttributeValue.fromS("1")), Map.of("id", AttributeValue.fromS("2"))))
                .lastEvaluatedKey(Map.of("id", AttributeValue.fromS("2")))
                .build();
        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(page1),
                CompletableFuture.completedFuture(null));

        final CompletableFuture<List<TestEntity>> listFuture = asyncExecutor.list(BASE_QUERY, TestEntity.class);
        final List<TestEntity> listResult = listFuture.get(5, TimeUnit.SECONDS);
        assertTrue(listFuture.isDone() && !listFuture.isCompletedExceptionally());
        assertEquals(List.of("1", "2"), listResult.stream().map(TestEntity::getId).toList());

        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(PAGE_WITH_MORE),
                CompletableFuture.completedFuture(null));
        final Dataset queryResult = asyncExecutor.query(BASE_QUERY, Map.class).get(5, TimeUnit.SECONDS);
        assertEquals(1, queryResult.size());
        assertEquals("1", queryResult.get(0, queryResult.getColumnIndex("id")));

        // Single-page query (explicit exclusiveStartKey) completing with null returns an empty list / dataset.
        final QueryRequest singlePage = QueryRequest.builder().tableName(TABLE).exclusiveStartKey(Map.of("id", AttributeValue.fromS("0"))).build();
        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(null));
        assertTrue(asyncExecutor.list(singlePage, TestEntity.class).get(5, TimeUnit.SECONDS).isEmpty());
        assertTrue(asyncExecutor.query(singlePage, Map.class).get(5, TimeUnit.SECONDS).isEmpty());
    }

    // ---- Custom pageExecutor & stack/reentrancy safety ----

    @Test
    public void testCustomPageExecutorRunsMultiPageAndSkipsSinglePage() throws Exception {
        final AtomicInteger pageExecutorCalls = new AtomicInteger();
        final Executor customExecutor = task -> {
            pageExecutorCalls.incrementAndGet();
            task.run();
        };

        final QueryResponse page2 = QueryResponse.builder().items(List.of(Map.of("id", AttributeValue.fromS("2")))).build();
        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(PAGE_WITH_MORE),
                CompletableFuture.completedFuture(page2));

        final AsyncDynamoDBExecutor customExec = new AsyncDynamoDBExecutor(mockDynamoDbAsyncClient, customExecutor);

        final QueryRequest singleReq = QueryRequest.builder().tableName(TABLE).exclusiveStartKey(Map.of("id", AttributeValue.fromS("0"))).build();
        assertEquals(1, customExec.list(singleReq).get(5, TimeUnit.SECONDS).size());
        assertEquals(0, pageExecutorCalls.get());

        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(PAGE_WITH_MORE),
                CompletableFuture.completedFuture(page2));
        assertEquals(2, customExec.list(BASE_QUERY).get(5, TimeUnit.SECONDS).size());
        assertEquals(2, pageExecutorCalls.get());
        verify(mockDynamoDbAsyncClient, times(3)).query(any(QueryRequest.class));
    }

    @Test
    public void testImmediatePagesOnInlineExecutorUseBoundedStackSpace() throws Exception {
        final int pages = 5_000;
        final AtomicInteger callbacks = new AtomicInteger();
        final AsyncDynamoDBExecutor inlineExec = new AsyncDynamoDBExecutor(mockDynamoDbAsyncClient, task -> {
            callbacks.incrementAndGet();
            task.run();
        });
        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class))).thenAnswer(inv -> {
            final QueryRequest request = inv.getArgument(0);
            final int page = request.hasExclusiveStartKey() ? Integer.parseInt(request.exclusiveStartKey().get("id").n()) + 1 : 1;
            final Map<String, AttributeValue> key = Map.of("id", AttributeValue.fromN(Integer.toString(page)));
            final QueryResponse response = page == pages ? QueryResponse.builder().items(List.of(key)).build()
                    : QueryResponse.builder().lastEvaluatedKey(key).build();
            return CompletableFuture.completedFuture(response);
        });

        assertEquals(List.of(Map.of("id", "5000")), inlineExec.list(BASE_QUERY).get(10, TimeUnit.SECONDS));
        assertEquals(pages, callbacks.get());
        final Dataset data = inlineExec.query(BASE_QUERY).get(10, TimeUnit.SECONDS);
        assertEquals(1, data.size());
        assertEquals("5000", data.get(0, 0));
        assertEquals(2 * pages, callbacks.get());
    }

    @Test
    public void testCompletedPagesCannotReenterPaginationThroughInlineClientExecutor() throws Exception {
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
                assertEquals(1, list ? executor.list(BASE_QUERY).get(5, TimeUnit.SECONDS).size() : executor.query(BASE_QUERY).get(5, TimeUnit.SECONDS).size());
            }

            verify(client, times(2)).query(any(QueryRequest.class));
            assertEquals(0, inlineCallbacks.get(), "inline callbacks recurse once per already-completed page");
        }
    }

    // ---- Cancellation & timeout propagation (ObservedPageFuture) ----

    @Test
    @SuppressWarnings("unchecked")
    public void testEveryPaginatingEntryPointStopsWhenReturnedFutureCompletesEarly() throws Exception {
        final Map<String, AttributeValue> row = Map.of("id", AttributeValue.fromS("1"));
        final QueryResponse lastPage = QueryResponse.builder().items(List.of(row)).build();
        final List<String> wrong = new ArrayList<>();

        for (final String method : PAGINATING_QUERY_METHODS) {
            for (final String mode : List.of("cancelBeforeFirstPage", "cancelDuringPage2", "orTimeoutDuringPage2", "completeOnTimeoutDuringPage2",
                    "notCompletedEarly")) {
                final DynamoDbAsyncClient client = mock(DynamoDbAsyncClient.class);
                final AsyncDynamoDBExecutor executor = new AsyncDynamoDBExecutor(client);
                final ObservedPageFuture<QueryResponse> firstPage = new ObservedPageFuture<>();
                final ObservedPageFuture<QueryResponse> secondPage = new ObservedPageFuture<>();
                when(client.query(any(QueryRequest.class))).thenReturn(firstPage, secondPage, CompletableFuture.completedFuture(lastPage));

                final CompletableFuture<Object> result = (CompletableFuture<Object>) invokePaginatingQuery(executor, method, BASE_QUERY);
                final long expectedCalls;

                if (mode.equals("cancelBeforeFirstPage")) {
                    assertTrue(result.cancel(true));
                    firstPage.complete(PAGE_WITH_MORE);
                    expectedCalls = 1;
                } else {
                    firstPage.complete(PAGE_WITH_MORE);
                    verify(client, timeout(5000).times(2)).query(any(QueryRequest.class));

                    if (mode.equals("cancelDuringPage2")) {
                        awaitDependent(secondPage);
                        assertTrue(result.cancel(true));
                        expectedCalls = 2;
                    } else if (mode.equals("orTimeoutDuringPage2")) {
                        final ExecutionException e = assertThrows(ExecutionException.class,
                                () -> result.orTimeout(1, TimeUnit.MILLISECONDS).get(5, TimeUnit.SECONDS));
                        assertTrue(e.getCause() instanceof TimeoutException, method + ": " + e.getCause());
                        expectedCalls = 2;
                    } else if (mode.equals("completeOnTimeoutDuringPage2")) {
                        assertEquals("fallback", result.completeOnTimeout("fallback", 1, TimeUnit.MILLISECONDS).get(5, TimeUnit.SECONDS));
                        expectedCalls = 2;
                    } else {
                        expectedCalls = 3;
                    }

                    secondPage.complete(PAGE_WITH_MORE);
                }

                firstPage.awaitPageChain();
                if (expectedCalls > 1) {
                    secondPage.awaitPageChain();
                }

                if (mode.equals("notCompletedEarly")) {
                    final Object value = result.get(5, TimeUnit.SECONDS);
                    assertEquals(3, value instanceof Dataset ? ((Dataset) value).size() : ((List<?>) value).size(), method);
                } else if (mode.startsWith("cancel")) {
                    assertTrue(result.isCancelled(), method);
                }

                if (queryCallCount(client) != expectedCalls) {
                    wrong.add(method + "/" + mode + ": " + queryCallCount(client) + " query requests, expected " + expectedCalls);
                }
            }
        }

        assertTrue(wrong.isEmpty(), wrong.toString());
    }

    @Test
    public void testCancelAndTimeoutActivelyCancelInFlightPageFuture() throws Exception {
        // 1. Multi-page cancel before page 1 cancels firstPage actively.
        final DynamoDbAsyncClient client1 = mock(DynamoDbAsyncClient.class);
        final ObservedPageFuture<QueryResponse> firstPage = new ObservedPageFuture<>();
        when(client1.query(any(QueryRequest.class))).thenReturn(firstPage);
        final CompletableFuture<List<Map<String, Object>>> listFuture = new AsyncDynamoDBExecutor(client1).list(BASE_QUERY);
        assertTrue(listFuture.cancel(true));
        assertTrue(firstPage.isCancelled());
        firstPage.awaitPageChain();

        // 2. Multi-page timeout during page 2 cancels secondPage actively.
        final DynamoDbAsyncClient client2 = mock(DynamoDbAsyncClient.class);
        final ObservedPageFuture<QueryResponse> secondPage = new ObservedPageFuture<>();
        when(client2.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(PAGE_WITH_MORE), secondPage);
        final CompletableFuture<Dataset> queryFuture = new AsyncDynamoDBExecutor(client2).query(BASE_QUERY);
        verify(client2, timeout(5000).times(2)).query(any(QueryRequest.class));
        awaitDependent(secondPage);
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

    @Test
    public void testCancellationDuringNextPageDispatchAlsoCancelsNewRequest() {
        final Map<String, AttributeValue> next = Map.of("id", AttributeValue.fromS("cursor"));
        final CompletableFuture<QueryResponse> first = new CompletableFuture<>();
        final CompletableFuture<QueryResponse> second = new CompletableFuture<>();
        when(mockDynamoDbAsyncClient.query(BASE_QUERY)).thenReturn(first);

        try (AsyncDynamoDBExecutor executor = new AsyncDynamoDBExecutor(mockDynamoDbAsyncClient, Runnable::run)) {
            final CompletableFuture<List<Map<String, Object>>> rows = executor.list(BASE_QUERY);
            when(mockDynamoDbAsyncClient.query(BASE_QUERY.copy(builder -> builder.exclusiveStartKey(next)))).thenAnswer(call -> {
                rows.cancel(true);
                return second;
            });
            first.complete(QueryResponse.builder().lastEvaluatedKey(next).build());
            assertTrue(rows.isCancelled());
            assertTrue(second.isCancelled());
            verify(mockDynamoDbAsyncClient, times(2)).query(any(QueryRequest.class));
        }
    }

    @Test
    public void testCancellationDuringNextPageDispatchHandlesNullAndAlreadyClaimedPageFuture() throws Exception {
        final Map<String, AttributeValue> next = Map.of("id", AttributeValue.fromS("cursor"));
        final CompletableFuture<QueryResponse> first = new CompletableFuture<>();
        when(mockDynamoDbAsyncClient.query(BASE_QUERY)).thenReturn(first);

        try (AsyncDynamoDBExecutor executor = new AsyncDynamoDBExecutor(mockDynamoDbAsyncClient, Runnable::run)) {
            final CompletableFuture<List<Map<String, Object>>> rows = executor.list(BASE_QUERY);
            when(mockDynamoDbAsyncClient.query(BASE_QUERY.copy(builder -> builder.exclusiveStartKey(next)))).thenAnswer(call -> {
                rows.cancel(true);
                return null;
            });
            first.complete(QueryResponse.builder().lastEvaluatedKey(next).build());
            assertTrue(rows.isCancelled());
            verify(mockDynamoDbAsyncClient, times(2)).query(any(QueryRequest.class));
        }

        // Simulate a concurrent cancel claiming activePage between activePage.set(pageFuture) and result.isDone().
        final DynamoDbAsyncClient raceClient = mock(DynamoDbAsyncClient.class);
        final CompletableFuture<QueryResponse> inFlight = new CompletableFuture<>();
        when(raceClient.query(BASE_QUERY)).thenReturn(inFlight);
        final AtomicReference<CompletableFuture<QueryResponse>> activePage = new AtomicReference<>();
        final AtomicInteger doneChecks = new AtomicInteger();
        final CompletableFuture<List<Object>> result = new CompletableFuture<>() {
            @Override
            public boolean isDone() {
                if (doneChecks.incrementAndGet() == 2) {
                    activePage.getAndSet(null);
                    super.cancel(true);
                    return true;
                }
                return super.isDone();
            }
        };

        final Method queryPage = AsyncDynamoDBExecutor.class.getDeclaredMethod("queryPage", QueryRequest.class, Consumer.class, Supplier.class,
                CompletableFuture.class, AtomicReference.class, Executor.class);
        queryPage.setAccessible(true);
        try (AsyncDynamoDBExecutor raceExecutor = new AsyncDynamoDBExecutor(raceClient, Runnable::run)) {
            queryPage.invoke(raceExecutor, BASE_QUERY, (Consumer<List<Map<String, AttributeValue>>>) items -> {
            }, (Supplier<List<Object>>) List::of, result, activePage, (Executor) Runnable::run);
        }

        assertTrue(result.isCancelled());
        assertFalse(inFlight.isCancelled());
    }

    @Test
    public void testCancellationWhileReadingFinalPageLastEvaluatedKeySkipsFinishing() throws Exception {
        final ObservedPageFuture<QueryResponse> finalPageFuture = new ObservedPageFuture<>();
        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class))).thenReturn(finalPageFuture);

        final CompletableFuture<List<Map<String, Object>>> result = asyncExecutor.list(BASE_QUERY);
        final QueryResponse finalPage = mock(QueryResponse.class);
        when(finalPage.items()).thenReturn(List.of(Map.of("id", AttributeValue.fromS("1"))));
        when(finalPage.lastEvaluatedKey()).thenAnswer(call -> {
            result.cancel(false);
            return Map.of();
        });

        finalPageFuture.complete(finalPage);
        finalPageFuture.awaitPageChain();
        assertTrue(result.isCancelled());
        verify(mockDynamoDbAsyncClient, times(1)).query(any(QueryRequest.class));
    }

    @Test
    public void testCancellationWhileReadingPageItemsOrContinuationKeyPreventsNextRequest() throws Exception {
        final ObservedPageFuture<QueryResponse> pending = new ObservedPageFuture<>();
        final QueryResponse page = mock(QueryResponse.class);
        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class))).thenReturn(pending);

        final CompletableFuture<List<Map<String, Object>>> listResult = asyncExecutor.list(BASE_QUERY);
        when(page.items()).thenAnswer(call -> {
            listResult.cancel(false);
            return List.of(Map.of("id", AttributeValue.fromS("1")));
        });
        pending.complete(page);
        pending.awaitPageChain();

        assertTrue(listResult.isCancelled());
        verify(page, never()).lastEvaluatedKey();
        verify(mockDynamoDbAsyncClient).query(any(QueryRequest.class));

        for (final boolean list : List.of(true, false)) {
            final DynamoDbAsyncClient client = mock(DynamoDbAsyncClient.class);
            final ObservedPageFuture<QueryResponse> first = new ObservedPageFuture<>();
            when(client.query(any(QueryRequest.class))).thenReturn(first);

            try (AsyncDynamoDBExecutor executor = new AsyncDynamoDBExecutor(client)) {
                final CompletableFuture<?> result = list ? executor.list(BASE_QUERY) : executor.query(BASE_QUERY);
                final QueryResponse continuationPage = mock(QueryResponse.class);
                when(continuationPage.lastEvaluatedKey()).thenAnswer(call -> {
                    result.cancel(false);
                    return LAST_KEY;
                });

                first.complete(continuationPage);
                first.awaitPageChain();
                assertTrue(result.isCancelled());
                verify(client).query(any(QueryRequest.class));
            }
        }
    }

    @Test
    public void testCancelledReturnedFutureSkipsConvertingLateListPages() throws Exception {
        // First page delivered after cancel is not converted.
        final DynamoDbAsyncClient client1 = mock(DynamoDbAsyncClient.class);
        final ObservedPageFuture<QueryResponse> firstPage = new ObservedPageFuture<>();
        when(client1.query(any(QueryRequest.class))).thenReturn(firstPage);
        RecordingRow.CONVERTED.set(0);

        final CompletableFuture<List<RecordingRow>> result1 = new AsyncDynamoDBExecutor(client1).list(BASE_QUERY, RecordingRow.class);
        assertTrue(result1.cancel(true));
        firstPage.complete(PAGE_WITH_MORE);
        firstPage.awaitPageChain();
        assertEquals(0, RecordingRow.CONVERTED.get());
        verify(client1, times(1)).query(any(QueryRequest.class));

        // Second page in flight at cancel is not converted and page 3 is not requested.
        final DynamoDbAsyncClient client2 = mock(DynamoDbAsyncClient.class);
        final ObservedPageFuture<QueryResponse> secondPage = new ObservedPageFuture<>();
        when(client2.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(PAGE_WITH_MORE), secondPage);
        RecordingRow.CONVERTED.set(0);

        final CompletableFuture<List<RecordingRow>> result2 = new AsyncDynamoDBExecutor(client2).list(BASE_QUERY, RecordingRow.class);
        verify(client2, timeout(5000).times(2)).query(any(QueryRequest.class));
        awaitDependent(secondPage);
        assertEquals(1, RecordingRow.CONVERTED.get());

        assertTrue(result2.cancel(true));
        secondPage.complete(QueryResponse.builder().items(List.of(Map.of("id", AttributeValue.fromS("2")))).lastEvaluatedKey(LAST_KEY).build());
        secondPage.awaitPageChain();
        assertEquals(1, RecordingRow.CONVERTED.get());
        verify(client2, times(2)).query(any(QueryRequest.class));
    }

    @Test
    public void testCancelledReturnedFutureSkipsReadingLateRawQueryPages() throws Exception {
        // First page delivered after cancel is not read.
        final DynamoDbAsyncClient client1 = mock(DynamoDbAsyncClient.class);
        final ObservedPageFuture<QueryResponse> firstPage = new ObservedPageFuture<>();
        when(client1.query(any(QueryRequest.class))).thenReturn(firstPage);

        final CompletableFuture<Dataset> result1 = new AsyncDynamoDBExecutor(client1).query(BASE_QUERY, Map.class);
        assertTrue(result1.cancel(true));
        final QueryResponse lateFirstPage = mock(QueryResponse.class);
        firstPage.complete(lateFirstPage);
        firstPage.awaitPageChain();
        verifyNoInteractions(lateFirstPage);
        verify(client1, times(1)).query(any(QueryRequest.class));

        // Second page in flight at cancel is not read and page 3 is not requested.
        final DynamoDbAsyncClient client2 = mock(DynamoDbAsyncClient.class);
        final ObservedPageFuture<QueryResponse> secondPage = new ObservedPageFuture<>();
        when(client2.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(PAGE_WITH_MORE), secondPage);

        final CompletableFuture<Dataset> result2 = new AsyncDynamoDBExecutor(client2).query(BASE_QUERY, Map.class);
        verify(client2, timeout(5000).times(2)).query(any(QueryRequest.class));
        awaitDependent(secondPage);
        assertTrue(result2.cancel(true));
        final QueryResponse lateSecondPage = mock(QueryResponse.class);
        secondPage.complete(lateSecondPage);
        secondPage.awaitPageChain();
        verifyNoInteractions(lateSecondPage);
        verify(client2, times(2)).query(any(QueryRequest.class));
    }

    // ---- Failure propagation & completing-thread semantics ----

    @Test
    @SuppressWarnings("unchecked")
    public void testListAndQueryFailureShapesMatchPlainDependentStage() throws Exception {
        final ResourceNotFoundException failure = ResourceNotFoundException.builder().message("gone").build();
        final IllegalStateException thrown = new IllegalStateException("client threw");

        for (final String method : PAGINATING_QUERY_METHODS) {
            final DynamoDbAsyncClient syncThrowing = mock(DynamoDbAsyncClient.class);
            when(syncThrowing.query(any(QueryRequest.class))).thenThrow(thrown);
            assertSame(thrown,
                    assertThrows(IllegalStateException.class, () -> invokePaginatingQuery(new AsyncDynamoDBExecutor(syncThrowing), method, BASE_QUERY)),
                    method);

            for (final String failurePoint : List.of("firstPageFails", "thirdPageFails", "secondRequestThrows")) {
                final DynamoDbAsyncClient client = mock(DynamoDbAsyncClient.class);
                if (failurePoint.equals("firstPageFails")) {
                    when(client.query(any(QueryRequest.class))).thenReturn(CompletableFuture.failedFuture(failure));
                } else if (failurePoint.equals("thirdPageFails")) {
                    when(client.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(PAGE_WITH_MORE),
                            CompletableFuture.completedFuture(PAGE_WITH_MORE), CompletableFuture.failedFuture(failure));
                } else {
                    when(client.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(PAGE_WITH_MORE)).thenThrow(thrown);
                }

                final Throwable cause = failurePoint.equals("secondRequestThrows") ? thrown : failure;
                final CompletableFuture<Object> result = (CompletableFuture<Object>) invokePaginatingQuery(new AsyncDynamoDBExecutor(client), method,
                        BASE_QUERY);
                final String where = method + "/" + failurePoint;

                assertSame(cause, assertThrows(ExecutionException.class, () -> result.get(5, TimeUnit.SECONDS)).getCause(), where);
                final CompletionException joined = assertThrows(CompletionException.class, result::join, where);
                assertSame(cause, joined.getCause(), where);
                assertSame(joined, result.exceptionally(e -> e).join(), where);
                assertSame(joined, result.handle((r, e) -> e).join(), where);
                final Throwable[] seen = new Throwable[1];
                result.whenComplete((r, e) -> seen[0] = e).exceptionally(e -> null).join();
                assertSame(joined, seen[0], where);
                assertTrue(result.isCompletedExceptionally() && !result.isCancelled(), where);
            }
        }

        // Row conversion failure on a later page fails the future the same way.
        final DynamoDbAsyncClient client = mock(DynamoDbAsyncClient.class);
        when(client.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(PAGE_WITH_MORE), CompletableFuture
                .completedFuture(QueryResponse.builder().items(List.of(Map.of("id", AttributeValue.fromS("2"), "x", AttributeValue.fromS("y")))).build()));
        final CompletableFuture<List<String>> converted = new AsyncDynamoDBExecutor(client).list(BASE_QUERY, String.class);
        final Throwable conversionFailure = assertThrows(ExecutionException.class, () -> converted.get(5, TimeUnit.SECONDS)).getCause();
        assertTrue(conversionFailure instanceof IllegalArgumentException && conversionFailure.getMessage().startsWith("Column count must be 1"),
                String.valueOf(conversionFailure));
        assertSame(conversionFailure, assertThrows(CompletionException.class, converted::join).getCause());
    }

    @Test
    public void testListAndQueryForwardMultiPageResultsAndFailures() throws Exception {
        final Map<String, AttributeValue> row = Map.of("id", AttributeValue.fromS("1"));
        final ResourceNotFoundException failure = ResourceNotFoundException.builder().message("gone").build();

        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(PAGE_WITH_MORE),
                CompletableFuture.completedFuture(PAGE_WITH_MORE.copy(b -> b.lastEvaluatedKey(Map.of("id", AttributeValue.fromS("2"))))),
                CompletableFuture.completedFuture(QueryResponse.builder().items(List.of(row)).build()), CompletableFuture.completedFuture(PAGE_WITH_MORE),
                CompletableFuture.failedFuture(failure), CompletableFuture.completedFuture(PAGE_WITH_MORE), CompletableFuture.failedFuture(failure));

        assertEquals(3, asyncExecutor.list(BASE_QUERY, TestEntity.class).get().size());

        final CompletableFuture<Dataset> failedQuery = asyncExecutor.query(BASE_QUERY);
        assertSame(failure, assertThrows(ExecutionException.class, failedQuery::get).getCause());
        final Throwable seen = failedQuery.handle((r, e) -> e).get();
        assertTrue(seen instanceof CompletionException && seen.getCause() == failure, String.valueOf(seen));

        assertSame(failure, assertThrows(ExecutionException.class, () -> asyncExecutor.query(BASE_QUERY, TestEntity.class).get()).getCause());
    }

    @Test
    public void testFailedFirstPageFailsResultOnPageCompletingThreadForEveryPaginatingEntryPoint() {
        final List<Executable> checks = new ArrayList<>();

        for (final String method : PAGINATING_QUERY_METHODS) {
            checks.add(() -> {
                final DynamoDbAsyncClient client = mock(DynamoDbAsyncClient.class);
                final CompletableFuture<QueryResponse> page = new CompletableFuture<>();
                when(client.query(any(QueryRequest.class))).thenReturn(page);

                final CompletableFuture<?> result = invokePaginatingQuery(new AsyncDynamoDBExecutor(client), method, BASE_QUERY);
                final AtomicReference<String> completingThread = new AtomicReference<>();
                final AtomicReference<Throwable> failure = new AtomicReference<>();
                final CountDownLatch done = new CountDownLatch(1);
                result.whenComplete((r, ex) -> {
                    completingThread.set(Thread.currentThread().getName());
                    failure.set(ex);
                    done.countDown();
                });

                final ResourceNotFoundException cause = ResourceNotFoundException.builder().message("gone").build();
                final Thread sdkThread = new Thread(() -> page.completeExceptionally(new CompletionException(cause)), "sdk-async-response-sim");
                sdkThread.start();
                sdkThread.join(5000);

                assertTrue(done.await(5, TimeUnit.SECONDS), method);
                assertEquals("sdk-async-response-sim", completingThread.get(), method);
                assertInstanceOf(CompletionException.class, failure.get(), method);
                assertSame(cause, failure.get().getCause(), method);
            });
        }

        assertAll(checks);
    }

    @Test
    public void testFailedLaterPageFailsResultOnPageCompletingThread() throws Exception {
        final CompletableFuture<QueryResponse> page2 = new CompletableFuture<>();
        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(PAGE_WITH_MORE), page2);

        final CompletableFuture<List<Map<String, Object>>> result = asyncExecutor.list(BASE_QUERY);
        verify(mockDynamoDbAsyncClient, timeout(5000).times(2)).query(any(QueryRequest.class));
        awaitDependent(page2);

        if (ForkJoinPool.getCommonPoolParallelism() > 1) {
            assertTrue(ForkJoinPool.commonPool().awaitQuiescence(5, TimeUnit.SECONDS));
        } else {
            Thread.sleep(200);
        }

        final AtomicReference<String> completingThread = new AtomicReference<>();
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final CountDownLatch done = new CountDownLatch(1);
        result.whenComplete((r, ex) -> {
            completingThread.set(Thread.currentThread().getName());
            failure.set(ex);
            done.countDown();
        });

        final ResourceNotFoundException cause = ResourceNotFoundException.builder().message("gone").build();
        final Thread sdkThread = new Thread(() -> page2.completeExceptionally(new CompletionException(cause)), "sdk-async-response-sim");
        sdkThread.start();
        sdkThread.join(5000);

        assertTrue(done.await(5, TimeUnit.SECONDS));
        assertEquals("sdk-async-response-sim", completingThread.get());
        assertInstanceOf(CompletionException.class, failure.get());
        assertSame(cause, failure.get().getCause());
    }

    // ---- Helpers & fixtures ----

    private static CompletableFuture<?> invokePaginatingQuery(final AsyncDynamoDBExecutor executor, final String method, final QueryRequest queryRequest) {
        return switch (method) {
            case "list" -> executor.list(queryRequest);
            case "list(Entity)" -> executor.list(queryRequest, TestEntity.class);
            case "query" -> executor.query(queryRequest);
            case "query(LinkedHashMap)" -> executor.query(queryRequest, LinkedHashMap.class);
            case "query(Entity)" -> executor.query(queryRequest, TestEntity.class);
            case "mapper.list" -> executor.mapper(TestEntity.class).list(queryRequest);
            case "mapper.query" -> executor.mapper(TestEntity.class).query(queryRequest);
            default -> throw new IllegalArgumentException(method);
        };
    }

    private static long queryCallCount(final DynamoDbAsyncClient client) {
        return mockingDetails(client).getInvocations().stream().filter(i -> i.getMethod().getName().equals("query")).count();
    }

    private static void awaitDependent(final CompletableFuture<?> page) {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (page.getNumberOfDependents() == 0) {
            assertTrue(System.nanoTime() < deadline, "the executor never attached its page callback");
            Thread.onSpinWait();
        }
    }

    private static String idOf(final Object row) {
        return row instanceof final Map<?, ?> map ? (String) map.get("id") : ((TestEntity) row).getId();
    }

    private static String nameOf(final Object row) {
        return row instanceof final Map<?, ?> map ? (String) map.get("name") : ((TestEntity) row).getName();
    }

    @Table(name = TABLE)
    public static class TestEntity {
        @Id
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

    @Table(name = TABLE)
    public static class RecordingRow {
        static final AtomicInteger CONVERTED = new AtomicInteger();

        private String value;

        public String getId() {
            return value;
        }

        public void setId(final String id) {
            CONVERTED.incrementAndGet();
            this.value = id;
        }
    }
}
