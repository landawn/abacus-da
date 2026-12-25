package com.landawn.abacus.da.aws.dynamodb;

import static com.amazonaws.services.dynamodbv2.datamodeling.DynamoDBMapperConfig.PaginationLoadingStrategy.ITERATION_ONLY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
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
import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.NamingPolicy;

import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.BatchGetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.BatchGetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemResponse;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;

class DynamoDBPagedInputTest {
    // Use the real SDK iterator. Even its eager variant rejects listIterator, while ITERATION_ONLY
    // also rejects size, isEmpty and a second attempt to acquire the iterator.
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

    @Test
    void legacyInConditionsConsumeIterationOnlyValuesOnce() {
        final List<String> ids = List.of("a", "b");
        final var expected = List.of(new AttributeValue("a"), new AttributeValue("b"));
        assertEquals(expected, DynamoDBExecutor.Filters.in("id", page(ITERATION_ONLY, ids, false)).get("id").getAttributeValueList());

        final var builder = DynamoDBExecutor.Filters.builder().in("id", page(ITERATION_ONLY, ids, false));
        assertThrows(IllegalArgumentException.class, () -> builder.in("id", page(ITERATION_ONLY, List.of(), false)));
        assertEquals(expected, builder.build().get("id").getAttributeValueList());
    }

    @Test
    void sdkV2InConditionsConsumeIterationOnlyValuesOnce() {
        final List<String> ids = List.of("a", "b");
        final var expected = List.of(fromS("a"), fromS("b"));
        final var filter = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.Filters.in("id", page(ITERATION_ONLY, ids, false));
        assertEquals(expected, filter.get("id").attributeValueList());

        final var builder = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.Filters.builder().in("id", page(ITERATION_ONLY, ids, false));
        assertThrows(IllegalArgumentException.class, () -> builder.in("id", page(ITERATION_ONLY, List.of(), false)));
        assertEquals(expected, builder.build().get("id").attributeValueList());
    }

    @ParameterizedTest
    @EnumSource(PaginationLoadingStrategy.class)
    void aWindowSkipsWithoutDecodingAndDoesNotRequestTheNextPage(final PaginationLoadingStrategy strategy) {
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
    void scanConsumesAnIterationOnlyProjectionOnceAndOmitsAnEmptyProjection() throws Exception {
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
    void legacyQueryAndLazyStreamAcceptIterationOnlyResponses() throws Exception {
        final AmazonDynamoDBClient client = mock(AmazonDynamoDBClient.class);
        final QueryRequest request = new QueryRequest().withTableName("users");
        final QueryResult empty = mock(QueryResult.class);
        when(empty.getItems()).thenAnswer(call -> page(ITERATION_ONLY, List.of(), false));
        when(empty.getLastEvaluatedKey()).thenReturn(Map.of("id", new AttributeValue("cursor")));
        final QueryResult data = mock(QueryResult.class);
        when(data.getItems()).thenAnswer(call -> page(ITERATION_ONLY, List.of(Map.of("id", new AttributeValue("a"))), false));
        when(client.query(any(QueryRequest.class))).thenReturn(empty, data, empty, data, empty, data);

        try (DynamoDBExecutor db = new DynamoDBExecutor(client, null, new AsyncExecutor(Runnable::run))) {
            assertEquals(List.of("a"), db.list(request, String.class));
            assertEquals(List.of("a"), db.query(request).getColumn("id"));
            assertEquals(List.of("a"), db.async().stream(request, String.class).get(5, TimeUnit.SECONDS).toList());
        }
        verify(client, times(6)).query(any(QueryRequest.class));
    }

    @Test
    void mapScanCopiesTheStartKeyAndStopsAtTheFirstRowOnASinglePassPage() {
        final AmazonDynamoDBClient client = mock(AmazonDynamoDBClient.class);
        final Map<String, AttributeValue> start = Map.of("id", new AttributeValue("start"));
        final ScanRequest request = new ScanRequest("users").withExclusiveStartKey(start);
        final Map<String, AttributeValue> next = Map.of("id", new AttributeValue("next"));
        final ScanResult empty = new ScanResult().withLastEvaluatedKey(next);
        final ScanResult data = mock(ScanResult.class);
        when(data.getItems()).thenReturn(page(ITERATION_ONLY, List.of(Map.of("id", new AttributeValue("row"))), true));
        // The SDK v1 request is mutable. Record the key at dispatch, before the stream advances the cursor.
        final List<Map<String, AttributeValue>> keys = new ArrayList<>();
        when(client.scan(any(ScanRequest.class))).thenAnswer(call -> {
            keys.add(Map.copyOf(call.<ScanRequest> getArgument(0).getExclusiveStartKey()));
            return keys.size() == 1 ? empty : data;
        });

        try (DynamoDBExecutor db = new DynamoDBExecutor(client);
             var rows = db.scan(request)) {
            verify(client, never()).scan(any(ScanRequest.class));
            assertEquals(List.of(Map.of("id", "row")), rows.limit(1).toList());
        }
        assertEquals(start, request.getExclusiveStartKey());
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

    public record Entity(@Id String id, String name) {
    }

    private static List<Entity> entities() {
        return page(ITERATION_ONLY, List.of(new Entity("1", "first"), new Entity("2", "second")), false);
    }

    @Test
    void mappedBatchesConsumeTheSourceOnce() throws Exception {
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

    private static void assertV2Batches(final BatchGetItemRequest get, final List<BatchWriteItemRequest> writes) {
        final var keys = List.of(Map.of("id", fromS("1")), Map.of("id", fromS("2")));
        assertEquals(keys, get.requestItems().get("users").keys());
        assertEquals(List.of(Map.of("id", fromS("1"), "name", fromS("first")), Map.of("id", fromS("2"), "name", fromS("second"))),
                writes.getFirst().requestItems().get("users").stream().map(write -> write.putRequest().item()).toList());
        assertEquals(keys, writes.getLast().requestItems().get("users").stream().map(write -> write.deleteRequest().key()).toList());
    }
}
