/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.aws.dynamodb;

import static com.amazonaws.services.dynamodbv2.datamodeling.DynamoDBMapperConfig.PaginationLoadingStrategy.ITERATION_ONLY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;

import com.amazonaws.services.dynamodbv2.AmazonDynamoDBClient;
import com.amazonaws.services.dynamodbv2.datamodeling.DynamoDBMapperConfig.PaginationLoadingStrategy;
import com.amazonaws.services.dynamodbv2.datamodeling.PaginatedList;
import com.amazonaws.services.dynamodbv2.model.AttributeValue;
import com.amazonaws.services.dynamodbv2.model.KeysAndAttributes;
import com.amazonaws.services.dynamodbv2.model.QueryRequest;
import com.amazonaws.services.dynamodbv2.model.QueryResult;
import com.amazonaws.services.dynamodbv2.model.ScanRequest;
import com.amazonaws.services.dynamodbv2.model.ScanResult;
import com.amazonaws.services.dynamodbv2.model.WriteRequest;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.da.aws.dynamodb.v2.AsyncDynamoDBExecutor;
import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.NamingPolicy;

import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.BatchGetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.BatchGetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemResponse;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;

/**
 * Cross-SDK (v1 and v2) contracts for single-pass {@code PaginatedList} / {@code ITERATION_ONLY} inputs,
 * sequential query-window traversal, sparse-page column ordering, and early failure before subsequent pages.
 */
class DynamoDBPaginationAndWindowTest {

    // ---- Single-pass / ITERATION_ONLY inputs ----

    @Test
    void inConditionsConsumeIterationOnlyValuesOnceAcrossSdks() {
        final List<String> ids = List.of("a", "b");

        final var v1Expected = List.of(new AttributeValue("a"), new AttributeValue("b"));
        assertEquals(v1Expected, DynamoDBExecutor.Filters.in("id", page(ITERATION_ONLY, ids, false)).get("id").getAttributeValueList());
        final var v1Builder = DynamoDBExecutor.Filters.builder().in("id", page(ITERATION_ONLY, ids, false));
        assertThrows(IllegalArgumentException.class, () -> v1Builder.in("id", page(ITERATION_ONLY, List.of(), false)));
        assertEquals(v1Expected, v1Builder.build().get("id").getAttributeValueList());

        final var v2Expected = List.of(fromS("a"), fromS("b"));
        final var filter = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.Filters.in("id", page(ITERATION_ONLY, ids, false));
        assertEquals(v2Expected, filter.get("id").attributeValueList());
        final var v2Builder = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.Filters.builder().in("id", page(ITERATION_ONLY, ids, false));
        assertThrows(IllegalArgumentException.class, () -> v2Builder.in("id", page(ITERATION_ONLY, List.of(), false)));
        assertEquals(v2Expected, v2Builder.build().get("id").attributeValueList());
    }

    @ParameterizedTest
    @EnumSource(PaginationLoadingStrategy.class)
    void windowSkipsWithoutDecodingAndDoesNotRequestNextPage(final PaginationLoadingStrategy strategy) {
        final List<Map<String, AttributeValue>> items = List.of(Map.of("bad", new AttributeValue()), Map.of("id", new AttributeValue("a")));
        final QueryResult result = mock(QueryResult.class);
        when(result.getItems()).thenReturn(page(strategy, items, true));

        assertTrue(DynamoDBExecutor.toList(result, 0, 0, String.class).isEmpty());
        assertEquals(List.of("a"), DynamoDBExecutor.toList(result, 1, 1, String.class));

        when(result.getItems()).thenReturn(page(strategy, items, true));
        assertTrue(DynamoDBExecutor.extractData(result, 0, 0).isEmpty());
        assertEquals(List.of("a"), DynamoDBExecutor.extractData(result, 1, 1).getColumn("id"));
    }

    @Test
    void scanConsumesIterationOnlyProjectionOnceAndOmitsEmptyProjection() throws Exception {
        final List<String> names = List.of("id", "name");
        final AmazonDynamoDBClient legacy = mock(AmazonDynamoDBClient.class);
        final DynamoDbClient sync = mock(DynamoDbClient.class);
        final DynamoDbAsyncClient async = mock(DynamoDbAsyncClient.class);
        when(async.scan(any(software.amazon.awssdk.services.dynamodb.model.ScanRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(software.amazon.awssdk.services.dynamodb.model.ScanResponse.builder().build()));

        try (DynamoDBExecutor db = new DynamoDBExecutor(legacy);
             var sdk = new com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor(sync);
             var futureDb = sdk.async(async)) {
            for (final List<String> projection : List.of(names, List.<String> of())) {
                assertTrue(db.scan("users", page(ITERATION_ONLY, projection, false)).toList().isEmpty());
                assertTrue(sdk.scan("users", page(ITERATION_ONLY, projection, false)).toList().isEmpty());
                assertTrue(futureDb.scan("users", page(ITERATION_ONLY, projection, false)).get(5, TimeUnit.SECONDS).toList().isEmpty());
            }

            final ArgumentCaptor<ScanRequest> legacyRequests = ArgumentCaptor.captor();
            verify(legacy, times(2)).scan(legacyRequests.capture());
            assertEquals(names, legacyRequests.getAllValues().getFirst().getAttributesToGet());
            assertNull(legacyRequests.getAllValues().getLast().getAttributesToGet());

            final ArgumentCaptor<software.amazon.awssdk.services.dynamodb.model.ScanRequest> requests = ArgumentCaptor.captor();
            verify(sync, times(2)).scan(requests.capture());
            verify(async, times(2)).scan(requests.capture());
            assertEquals(names, requests.getAllValues().getFirst().attributesToGet());
            assertFalse(requests.getAllValues().get(1).hasAttributesToGet());
            assertEquals(requests.getAllValues().subList(0, 2), requests.getAllValues().subList(2, 4));
        }
    }

    @Test
    void legacyQueryStreamAndScanAcceptIterationOnlyResponses() throws Exception {
        final AmazonDynamoDBClient queryClient = mock(AmazonDynamoDBClient.class);
        final QueryRequest request = new QueryRequest().withTableName("users");
        final QueryResult empty = mock(QueryResult.class);
        when(empty.getItems()).thenAnswer(call -> page(ITERATION_ONLY, List.of(), false));
        when(empty.getLastEvaluatedKey()).thenReturn(Map.of("id", new AttributeValue("cursor")));
        final QueryResult data = mock(QueryResult.class);
        when(data.getItems()).thenAnswer(call -> page(ITERATION_ONLY, List.of(Map.of("id", new AttributeValue("a"))), false));
        when(queryClient.query(any(QueryRequest.class))).thenReturn(empty, data, empty, data, empty, data);

        try (DynamoDBExecutor db = new DynamoDBExecutor(queryClient, null, new AsyncExecutor(Runnable::run))) {
            assertEquals(List.of("a"), db.list(request, String.class));
            assertEquals(List.of("a"), db.query(request).getColumn("id"));
            assertEquals(List.of("a"), db.async().stream(request, String.class).get(5, TimeUnit.SECONDS).toList());
        }
        verify(queryClient, times(6)).query(any(QueryRequest.class));

        final AmazonDynamoDBClient scanClient = mock(AmazonDynamoDBClient.class);
        final Map<String, AttributeValue> start = Map.of("id", new AttributeValue("start"));
        final ScanRequest scanRequest = new ScanRequest("users").withExclusiveStartKey(start);
        final Map<String, AttributeValue> next = Map.of("id", new AttributeValue("next"));
        final ScanResult emptyScan = new ScanResult().withLastEvaluatedKey(next);
        final ScanResult scanData = mock(ScanResult.class);
        when(scanData.getItems()).thenReturn(page(ITERATION_ONLY, List.of(Map.of("id", new AttributeValue("row"))), true));
        final List<Map<String, AttributeValue>> keys = new ArrayList<>();
        when(scanClient.scan(any(ScanRequest.class))).thenAnswer(call -> {
            keys.add(Map.copyOf(call.<ScanRequest> getArgument(0).getExclusiveStartKey()));
            return keys.size() == 1 ? emptyScan : scanData;
        });

        try (DynamoDBExecutor db = new DynamoDBExecutor(scanClient);
             var rows = db.scan(scanRequest)) {
            verify(scanClient, never()).scan(any(ScanRequest.class));
            assertEquals(List.of(Map.of("id", "row")), rows.limit(1).toList());
        }
        assertEquals(start, scanRequest.getExclusiveStartKey());
        assertEquals(List.of(start, next), keys);
    }

    @Test
    void sdkV2SyncAndAsyncAcceptIterationOnlyResponses() throws Exception {
        final DynamoDbClient sync = mock(DynamoDbClient.class);
        final DynamoDbAsyncClient async = mock(DynamoDbAsyncClient.class);
        final var request = software.amazon.awssdk.services.dynamodb.model.QueryRequest.builder().tableName("users").build();
        final QueryResponse data = mock(QueryResponse.class);
        final var row = Map.of("id", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("a"));
        when(data.items()).thenAnswer(call -> page(ITERATION_ONLY, List.of(row), false));
        when(sync.query(request)).thenReturn(data);
        when(async.query(request)).thenReturn(CompletableFuture.completedFuture(data));

        try (var db = new com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor(sync);
             var futureDb = db.async(async)) {
            assertEquals(List.of("a"), db.stream(request, String.class).toList());
            assertEquals(List.of("a"), futureDb.list(request, String.class).get(5, TimeUnit.SECONDS));
            assertEquals(List.of("a"), futureDb.query(request).get(5, TimeUnit.SECONDS).getColumn("id"));
            assertEquals(List.of("a"), futureDb.stream(request, String.class).get(5, TimeUnit.SECONDS).toList());
        }
    }

    @Test
    void mappedBatchesConsumeIterationOnlySourcesOnce() throws Exception {
        final AmazonDynamoDBClient legacy = mock(AmazonDynamoDBClient.class);
        final DynamoDbClient sync = mock(DynamoDbClient.class);
        final DynamoDbAsyncClient async = mock(DynamoDbAsyncClient.class);
        when(async.batchGetItem(any(BatchGetItemRequest.class))).thenReturn(CompletableFuture.completedFuture(BatchGetItemResponse.builder().build()));
        when(async.batchWriteItem(any(BatchWriteItemRequest.class))).thenReturn(CompletableFuture.completedFuture(BatchWriteItemResponse.builder().build()));

        try (DynamoDBExecutor db = new DynamoDBExecutor(legacy);
             var sdk = new com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor(sync);
             var futureDb = sdk.async(async)) {
            final var mapper = db.mapper(Entity.class, "users", NamingPolicy.CAMEL_CASE);
            mapper.batchGetItem(entities());
            mapper.batchPutItem(entities());
            mapper.batchDeleteItem(entities());
            final ArgumentCaptor<Map<String, KeysAndAttributes>> legacyGet = ArgumentCaptor.captor();
            final ArgumentCaptor<Map<String, List<WriteRequest>>> legacyWrites = ArgumentCaptor.captor();
            verify(legacy).batchGetItem(legacyGet.capture());
            verify(legacy, times(2)).batchWriteItem(legacyWrites.capture());
            final var keys = List.of(Map.of("id", new AttributeValue("1")), Map.of("id", new AttributeValue("2")));
            assertEquals(keys, legacyGet.getValue().get("users").getKeys());
            assertEquals(
                    List.of(Map.of("id", new AttributeValue("1"), "name", new AttributeValue("first")),
                            Map.of("id", new AttributeValue("2"), "name", new AttributeValue("second"))),
                    legacyWrites.getAllValues().getFirst().get("users").stream().map(write -> write.getPutRequest().getItem()).toList());
            assertEquals(keys, legacyWrites.getAllValues().getLast().get("users").stream().map(write -> write.getDeleteRequest().getKey()).toList());

            final var v2 = sdk.mapper(Entity.class, "users", NamingPolicy.CAMEL_CASE);
            v2.batchGetItem(entities());
            v2.batchPutItem(entities());
            v2.batchDeleteItem(entities());
            final ArgumentCaptor<BatchGetItemRequest> syncGet = ArgumentCaptor.captor();
            final ArgumentCaptor<BatchWriteItemRequest> syncWrites = ArgumentCaptor.captor();
            verify(sync).batchGetItem(syncGet.capture());
            verify(sync, times(2)).batchWriteItem(syncWrites.capture());
            assertV2Batches(syncGet.getValue(), syncWrites.getAllValues());

            final var v2Async = futureDb.mapper(Entity.class, "users", NamingPolicy.CAMEL_CASE);
            v2Async.batchGetItem(entities()).get(5, TimeUnit.SECONDS);
            v2Async.batchPutItem(entities()).get(5, TimeUnit.SECONDS);
            v2Async.batchDeleteItem(entities()).get(5, TimeUnit.SECONDS);
            final ArgumentCaptor<BatchGetItemRequest> asyncGet = ArgumentCaptor.captor();
            final ArgumentCaptor<BatchWriteItemRequest> asyncWrites = ArgumentCaptor.captor();
            verify(async).batchGetItem(asyncGet.capture());
            verify(async, times(2)).batchWriteItem(asyncWrites.capture());
            assertV2Batches(asyncGet.getValue(), asyncWrites.getAllValues());
        }
    }

    // ---- Sequential query windows, sparse pages, and fail-fast pagination ----

    @Test
    void listAndDatasetVisitOnlyRequestedSequentialWindow() {
        final var legacy = sequentialPage(new AttributeValue("A"), new AttributeValue("B"));
        assertEquals(List.of("A", "B"), DynamoDBExecutor.toList(legacy, 1, 2, String.class));
        assertEquals(List.of("id"), DynamoDBExecutor.extractData(legacy, 1, 2).columnNames());

        final QueryResponse page = mock(QueryResponse.class);
        when(page.hasItems()).thenReturn(true);
        when(page.items()).thenReturn(sequentialPage(fromS("A"), fromS("B")));
        assertEquals(List.of("A", "B"), com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toList(page, 1, 2, String.class));
        assertEquals(List.of("id"), com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.extractData(page, 1, 2).columnNames());
    }

    @Test
    void sparsePagesDecodeBeforeNextRequestAndMaintainFirstSeenColumnOrderAcrossSdks() throws Exception {
        final AmazonDynamoDBClient legacyClient = mock(AmazonDynamoDBClient.class);
        final var legacyReq = new QueryRequest().withTableName("users");
        final var legacyFirst = new AttributeValue("first");
        final var legacyLast = new AttributeValue("last");
        final QueryResult legacyPage = new QueryResult().withItems(List.of(Map.of(), Map.of("id", legacyFirst))).withLastEvaluatedKey(Map.of("id", legacyLast));
        when(legacyClient.query(any(QueryRequest.class))).thenReturn(legacyPage).thenAnswer(call -> {
            legacyFirst.setS("reused");
            return new QueryResult().withItems(List.of(Map.of("note", legacyLast), Map.of(), Map.of("id", legacyLast), Map.of()));
        });
        try (DynamoDBExecutor executor = new DynamoDBExecutor(legacyClient)) {
            assertSparseRows(executor.query(legacyReq));
        }

        final var v2Req = software.amazon.awssdk.services.dynamodb.model.QueryRequest.builder().tableName("users").build();
        final var first = fromS("first");
        final var last = fromS("last");
        final QueryResponse page = QueryResponse.builder().items(List.of(Map.of(), Map.of("id", first))).lastEvaluatedKey(Map.of("id", first)).build();
        final QueryResponse filtered = QueryResponse.builder().lastEvaluatedKey(Map.of("id", last)).build();
        final QueryResponse end = QueryResponse.builder().items(List.of(Map.of("note", last), Map.of(), Map.of("id", last), Map.of())).build();
        final DynamoDbClient sync = mock(DynamoDbClient.class);
        final DynamoDbAsyncClient async = mock(DynamoDbAsyncClient.class);
        when(sync.query(any(software.amazon.awssdk.services.dynamodb.model.QueryRequest.class))).thenReturn(page, filtered, end);
        when(async.query(any(software.amazon.awssdk.services.dynamodb.model.QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(page))
                .thenReturn(CompletableFuture.completedFuture(filtered))
                .thenReturn(CompletableFuture.completedFuture(end));

        try (var client = new com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor(sync);
             AsyncDynamoDBExecutor asyncClient = client.async(async)) {
            assertSparseRows(client.query(v2Req));
            assertSparseRows(asyncClient.query(v2Req).get(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void malformedAttributeFailsBeforeRequestingMorePages() {
        final var request = software.amazon.awssdk.services.dynamodb.model.QueryRequest.builder().tableName("users").build();
        final QueryResponse bad = QueryResponse.builder()
                .items(List.of(Map.of("id", software.amazon.awssdk.services.dynamodb.model.AttributeValue.builder().build())))
                .lastEvaluatedKey(Map.of("id", fromS("more")))
                .build();
        final QueryResponse end = QueryResponse.builder().build();
        final DynamoDbClient sync = mock(DynamoDbClient.class);
        final DynamoDbAsyncClient async = mock(DynamoDbAsyncClient.class);
        when(sync.query(any(software.amazon.awssdk.services.dynamodb.model.QueryRequest.class))).thenReturn(bad, end);
        when(async.query(any(software.amazon.awssdk.services.dynamodb.model.QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(bad))
                .thenReturn(CompletableFuture.completedFuture(end));

        try (var client = new com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor(sync);
             AsyncDynamoDBExecutor asyncClient = client.async(async)) {
            assertThrows(IllegalArgumentException.class, () -> client.query(request));
            final CompletableFuture<Dataset> response = asyncClient.query(request);
            assertInstanceOf(IllegalArgumentException.class, assertThrows(ExecutionException.class, () -> response.get(5, TimeUnit.SECONDS)).getCause());
            verify(sync).query(any(software.amazon.awssdk.services.dynamodb.model.QueryRequest.class));
            verify(async).query(any(software.amazon.awssdk.services.dynamodb.model.QueryRequest.class));
        }
    }

    // ---- Helpers & fixtures ----

    private static <T> List<T> page(final PaginationLoadingStrategy strategy, final List<T> items, final boolean more) {
        return new PaginatedList<>(null, null, null, strategy) {
            {
                allResults.addAll(items);
            }

            @Override
            protected boolean atEndOfResults() {
                return !more;
            }

            @Override
            protected List<T> fetchNextPage() {
                throw new AssertionError("A window must stop before the next page");
            }
        };
    }

    private static List<Entity> entities() {
        return page(ITERATION_ONLY, List.of(new Entity("1", "first"), new Entity("2", "second")), false);
    }

    private static void assertV2Batches(final BatchGetItemRequest get, final List<BatchWriteItemRequest> writes) {
        final var keys = List.of(Map.of("id", fromS("1")), Map.of("id", fromS("2")));
        assertEquals(keys, get.requestItems().get("users").keys());
        assertEquals(List.of(Map.of("id", fromS("1"), "name", fromS("first")), Map.of("id", fromS("2"), "name", fromS("second"))),
                writes.getFirst().requestItems().get("users").stream().map(write -> write.putRequest().item()).toList());
        assertEquals(keys, writes.getLast().requestItems().get("users").stream().map(write -> write.deleteRequest().key()).toList());
    }

    private static <V> List<Map<String, V>> sequentialPage(final V first, final V second) {
        final List<Map<String, V>> items = new LinkedList<>() {
            private static final long serialVersionUID = 1L;

            @Override
            public Map<String, V> get(final int index) {
                throw new AssertionError("Indexed access at row " + index);
            }
        };
        items.add(Map.of("outside", first));
        items.add(Map.of("id", first));
        items.add(Map.of("id", second));
        items.add(Map.of("after", second));
        return items;
    }

    private static void assertSparseRows(final Dataset data) {
        assertEquals(List.of("id", "note"), data.columnNames());
        assertEquals(Arrays.asList(null, "first", null, null, "last", null), data.getColumn("id"));
        assertEquals(Arrays.asList(null, null, "last", null, null, null), data.getColumn("note"));
    }

    public record Entity(@Id String id, String name) {
    }
}
