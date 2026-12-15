package com.landawn.abacus.da.aws.dynamodb.v2;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.Test;
import org.mockito.Mock;

import com.landawn.abacus.util.NamingPolicy;

import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.BatchGetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.BatchGetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.KeysAndAttributes;

/**
 * SDK v2 twins of the v1 {@code DynamoDBExecutor} read and write checks: attribute names taken from an {@code Object[]} or {@code Map} entity must be
 * non-empty (also after naming-policy conversion), and (a guard) getItem/batchGetItem read a {@code null} client response as one
 * without items.
 */
public class DynamoDBExecutorReview20261120Test extends DynamoDBExecutorTestSupport {

    private static final NamingPolicy[] POLICIES = { NamingPolicy.CAMEL_CASE, NamingPolicy.NO_CHANGE, NamingPolicy.SNAKE_CASE,
            NamingPolicy.SCREAMING_SNAKE_CASE };

    @Mock
    private DynamoDbAsyncClient mockAsyncClient;

    /**
     * An empty attribute name in an {@code Object[]} entity and a {@code null} or empty key of a {@code Map} entity are rejected
     * with IllegalArgumentException under every naming policy, as asItem and asUpdateItem do, before any request is sent
     * (otherwise only DynamoDB would refuse the request). Valid names keep their order and conversion.
     */
    @Test
    public void testToItemAndToUpdateItem_RejectNullAndEmptyAttributeNames() {
        final Map<String, Object> emptyKey = new LinkedHashMap<>();
        emptyKey.put("a", 1);
        emptyKey.put("", 2);
        final Map<String, Object> nullKey = new HashMap<>();
        nullKey.put("a", 1);
        nullKey.put(null, 2);

        for (final NamingPolicy np : POLICIES) {
            assertAll(np.name(), () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toItem(new Object[] { "a", 1, "", 2 }, np)),
                    () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toUpdateItem(new Object[] { "", 2 }, np)),
                    () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toItem(emptyKey, np)),
                    () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toUpdateItem(emptyKey, np)),
                    () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toItem(nullKey, np)),
                    () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toUpdateItem(nullKey, np)));
        }

        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toItem(emptyKey));

        // A non-empty name that the naming policy converts to "" is rejected too ("_" under SNAKE_CASE converts to "").
        for (final NamingPolicy np : new NamingPolicy[] { NamingPolicy.SNAKE_CASE, NamingPolicy.SCREAMING_SNAKE_CASE }) {
            assertAll(np.name() + " \"_\"", () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toItem(Map.of("_", 1), np)),
                    () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toUpdateItem(Map.of("_", 1), np)),
                    () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toItem(new Object[] { "_", 1 }, np)),
                    () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toUpdateItem(new Object[] { "_", 1 }, np)));
        }
        // NO_CHANGE and CAMEL_CASE keep the key as it is, so "_" stays a valid attribute name there.
        assertEquals(List.of("_"), List.copyOf(DynamoDBExecutor.toItem(Map.of("_", 1), NamingPolicy.NO_CHANGE).keySet()));
        assertEquals(List.of("_"), List.copyOf(DynamoDBExecutor.toUpdateItem(new Object[] { "_", 1 }).keySet()));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toUpdateItem(new Object[] { "", 2 }));

        final Map<String, AttributeValue> item = DynamoDBExecutor.toItem(new Object[] { "b", 1, "x", null, "userName", "n" }, NamingPolicy.SNAKE_CASE);
        assertEquals(List.of("b", "x", "user_name"), List.copyOf(item.keySet()));
        assertEquals(Boolean.TRUE, item.get("x").nul());

        final Map<String, Object> valid = new LinkedHashMap<>();
        valid.put("b", 1);
        valid.put("userName", null);
        assertEquals(List.of("B", "USER_NAME"), List.copyOf(DynamoDBExecutor.toUpdateItem(valid, NamingPolicy.SCREAMING_SNAKE_CASE).keySet()));
        assertEquals(List.of("b", "userName"), List.copyOf(DynamoDBExecutor.toItem(valid).keySet()));
    }

    /**
     * Guard (the v1 twin is {@code DynamoDBExecutorReview20261120Test} in the v1 package): a {@code null} response from the sync
     * client or a future completed with {@code null} by the async client is read like a response without an item.
     */
    @Test
    public void testGetItemAndBatchGetItem_NullClientResponseReadAsNoItem_SyncAndAsync() throws Exception {
        final Map<String, AttributeValue> key = DynamoDBExecutor.asKey("id", "1");
        final Map<String, KeysAndAttributes> requestItems = Map.of("TestTable", KeysAndAttributes.builder().keys(List.of(key)).build());

        assertAll(() -> assertNull(executor.getItem("TestTable", key, TestEntity.class)),
                () -> assertNull(executor.getItem(GetItemRequest.builder().tableName("TestTable").key(key).build(), TestEntity.class)),
                () -> assertNull(executor.getItem("TestTable", key)), () -> assertEquals(0, (int) executor.getItem("TestTable", key, int.class)),
                () -> assertEquals(Map.of(), executor.batchGetItem(requestItems, TestEntity.class)),
                () -> assertEquals(Map.of(), executor.batchGetItem(BatchGetItemRequest.builder().requestItems(requestItems).build())));

        when(mockAsyncClient.getItem(any(GetItemRequest.class))).thenReturn(CompletableFuture.<GetItemResponse> completedFuture(null));
        when(mockAsyncClient.batchGetItem(any(BatchGetItemRequest.class))).thenReturn(CompletableFuture.<BatchGetItemResponse> completedFuture(null));
        final AsyncDynamoDBExecutor async = new AsyncDynamoDBExecutor(mockAsyncClient);

        assertNull(async.getItem("TestTable", key, TestEntity.class).get());
        assertEquals(Map.of(), async.batchGetItem(requestItems, TestEntity.class).get());
    }

    /**
     * The sync and async {@code Mapper.batchGetItem(Collection, String)} read the mapper's own table from the response, as the
     * {@code batchGetItem(Collection)} overloads do: a response holding only another table's items gives an empty list, and one
     * holding another table first gives this table's items. Before the 2026-11-20 change the overloads took the first table
     * of the response, so they returned the other table's items.
     */
    @Test
    public void testMapperBatchGetItemWithConsumedCapacity_ReadsTheMapperTable_SyncAndAsync() throws Exception {
        final Map<String, List<Map<String, AttributeValue>>> otherOnly = new LinkedHashMap<>();
        otherOnly.put("OtherTable", List.of(Map.of("id", AttributeValue.fromS("wrong"))));
        final Map<String, List<Map<String, AttributeValue>>> otherFirst = new LinkedHashMap<>(otherOnly);
        otherFirst.put("TestTable", List.of(Map.of("id", AttributeValue.fromS("right"), "name", AttributeValue.fromS("Alice"))));
        final BatchGetItemResponse otherOnlyResponse = BatchGetItemResponse.builder().responses(otherOnly).build();
        final BatchGetItemResponse otherFirstResponse = BatchGetItemResponse.builder().responses(otherFirst).build();

        when(mockDynamoDbClient.batchGetItem(any(BatchGetItemRequest.class))).thenReturn(otherOnlyResponse, otherFirstResponse, otherFirstResponse);
        when(mockAsyncClient.batchGetItem(any(BatchGetItemRequest.class))).thenReturn(CompletableFuture.completedFuture(otherOnlyResponse),
                CompletableFuture.completedFuture(otherFirstResponse), CompletableFuture.completedFuture(otherFirstResponse));

        final TestEntity key = new TestEntity();
        key.setId("k1");
        final List<TestEntity> keys = List.of(key);
        final DynamoDBExecutor.Mapper<TestEntity> syncMapper = executor.mapper(TestEntity.class);
        final AsyncDynamoDBExecutor.Mapper<TestEntity> asyncMapper = new AsyncDynamoDBExecutor(mockAsyncClient).mapper(TestEntity.class);

        assertEquals(List.of(), syncMapper.batchGetItem(keys, "TOTAL"));
        assertEquals(List.of(), asyncMapper.batchGetItem(keys, "TOTAL").get());

        final List<TestEntity> syncFound = syncMapper.batchGetItem(keys, "TOTAL");
        final List<TestEntity> asyncFound = asyncMapper.batchGetItem(keys, "TOTAL").get();
        for (final List<TestEntity> found : List.of(syncFound, asyncFound)) {
            assertEquals(1, found.size());
            assertEquals("right", found.get(0).getId());
            assertEquals("Alice", found.get(0).getName());
        }

        // Neighbour: the overloads without consumed capacity agree.
        assertEquals(List.of("right"), syncMapper.batchGetItem(keys).stream().map(TestEntity::getId).toList());
        assertEquals(List.of("right"), asyncMapper.batchGetItem(keys).get().stream().map(TestEntity::getId).toList());
    }
}
