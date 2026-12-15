package com.landawn.abacus.da.aws.dynamodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.amazonaws.services.dynamodbv2.model.AttributeValue;
import com.amazonaws.services.dynamodbv2.model.BatchGetItemRequest;
import com.amazonaws.services.dynamodbv2.model.GetItemRequest;
import com.amazonaws.services.dynamodbv2.model.KeysAndAttributes;
import com.landawn.abacus.util.NamingPolicy;

/**
 * SDK v1 {@code DynamoDBExecutor} read and write checks: getItem/batchGetItem tolerate a {@code null} client response, attribute names taken from
 * an {@code Object[]} or {@code Map} entity must be non-empty, and a name the naming policy converts to "" is rejected too.
 */
public class DynamoDBExecutorReview20261120Test extends DynamoDBExecutorTestSupport {

    private static final NamingPolicy[] POLICIES = { NamingPolicy.CAMEL_CASE, NamingPolicy.NO_CHANGE, NamingPolicy.SNAKE_CASE,
            NamingPolicy.SCREAMING_SNAKE_CASE };

    /**
     * A {@code null} response from the client (an un-stubbed mock here) is read like a response without an item: the typed and
     * Map-returning getItem overloads return the target's default value and the batchGetItem overloads an empty map, as the
     * paginated reads and the v2 executor do. None of them fails with NullPointerException.
     */
    @Test
    public void testGetItemAndBatchGetItem_NullClientResponseReadAsNoItem() {
        final Map<String, AttributeValue> key = DynamoDBExecutor.asKey("id", "1");
        final Map<String, KeysAndAttributes> requestItems = Map.of("TestTable", new KeysAndAttributes().withKeys(List.of(key)));

        assertAll(() -> assertNull(executor.getItem("TestTable", key, TestEntity.class)),
                () -> assertNull(executor.getItem("TestTable", key, true, TestEntity.class)),
                () -> assertNull(executor.getItem(new GetItemRequest("TestTable", key), TestEntity.class)),
                () -> assertNull(executor.getItem("TestTable", key)), () -> assertNull(executor.getItem("TestTable", key, Boolean.TRUE)),
                () -> assertNull(executor.getItem(new GetItemRequest("TestTable", key))),
                () -> assertEquals(0, (int) executor.getItem("TestTable", key, int.class)),
                () -> assertEquals(Map.of(), executor.batchGetItem(requestItems, TestEntity.class)),
                () -> assertEquals(Map.of(), executor.batchGetItem(requestItems, "TOTAL", TestEntity.class)),
                () -> assertEquals(Map.of(), executor.batchGetItem(new BatchGetItemRequest(requestItems), TestEntity.class)),
                () -> assertEquals(Map.of(), executor.batchGetItem(requestItems)),
                () -> assertEquals(Map.of(), executor.batchGetItem(new BatchGetItemRequest(requestItems))),
                () -> assertNull(executor.mapper(TestEntity.class).getItem(entity("1"))),
                () -> assertNull(executor.async().getItem("TestTable", key, TestEntity.class).get()),
                () -> assertEquals(Map.of(), executor.async().batchGetItem(requestItems, TestEntity.class).get()));
    }

    /**
     * An empty attribute name in an {@code Object[]} entity (through {@code DynamoDBExecutorBase.asProps}) and a {@code null} or
     * empty key of a {@code Map} entity are rejected with IllegalArgumentException under every naming policy, as asItem and
     * asUpdateItem do, before any request is sent (otherwise only DynamoDB would refuse the request). Valid names keep
     * their order and conversion.
     */
    @Test
    public void testToItemAndToUpdateItem_RejectNullAndEmptyAttributeNames() {
        final Map<String, Object> emptyKey = new LinkedHashMap<>();
        emptyKey.put("a", 1);
        emptyKey.put("", 2);
        final Map<String, Object> nullKey = new HashMap<>();
        nullKey.put("a", 1);
        nullKey.put(null, 2);

        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutorBase.asProps(new Object[] { "a", 1, "", 2 }));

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

        // Neighbours that keep working: non-empty names, a null value, a one-character name.
        final Map<String, AttributeValue> item = DynamoDBExecutor.toItem(new Object[] { "b", 1, "x", null, "userName", "n" }, NamingPolicy.SNAKE_CASE);
        assertEquals(List.of("b", "x", "user_name"), List.copyOf(item.keySet()));
        assertEquals(Boolean.TRUE, item.get("x").getNULL());
        final Map<String, Object> valid = new LinkedHashMap<>();
        valid.put("b", 1);
        valid.put("userName", null);
        assertEquals(List.of("B", "USER_NAME"), List.copyOf(DynamoDBExecutor.toUpdateItem(valid, NamingPolicy.SCREAMING_SNAKE_CASE).keySet()));
        assertEquals(List.of("b", "userName"), List.copyOf(DynamoDBExecutor.toItem(valid).keySet()));
    }

    /**
     * {@code Mapper.batchGetItem(Collection, String)} reads the mapper's own table from the response, as the
     * {@code batchGetItem(Collection)} overload does: a response holding only another table's items gives an empty list, and one
     * holding another table first gives this table's items. Before the 2026-11-20 change the overload took the first table
     * of the response, so it returned the other table's items.
     */
    @Test
    @SuppressWarnings("unchecked")
    public void testMapperBatchGetItemWithConsumedCapacity_ReadsTheMapperTable() {
        final DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);
        final List<TestEntity> keys = List.of(entity("k1"));

        final Map<String, List<Map<String, AttributeValue>>> otherOnly = new LinkedHashMap<>();
        otherOnly.put("OtherTable", List.of(Map.of("id", new AttributeValue("wrong"))));
        final Map<String, List<Map<String, AttributeValue>>> otherFirst = new LinkedHashMap<>(otherOnly);
        otherFirst.put("TestTable", List.of(Map.of("id", new AttributeValue("right"), "name", new AttributeValue("Alice"))));

        org.mockito.Mockito.when(mockDynamoDBClient.batchGetItem(org.mockito.ArgumentMatchers.anyMap(), org.mockito.ArgumentMatchers.eq("TOTAL")))
                .thenReturn(new com.amazonaws.services.dynamodbv2.model.BatchGetItemResult().withResponses(otherOnly))
                .thenReturn(new com.amazonaws.services.dynamodbv2.model.BatchGetItemResult().withResponses(otherFirst))
                .thenReturn(new com.amazonaws.services.dynamodbv2.model.BatchGetItemResult().withResponses(Map.of()));
        org.mockito.Mockito.when(mockDynamoDBClient.batchGetItem(org.mockito.ArgumentMatchers.anyMap()))
                .thenReturn(new com.amazonaws.services.dynamodbv2.model.BatchGetItemResult().withResponses(otherFirst));

        assertEquals(List.of(), mapper.batchGetItem(keys, "TOTAL"));

        final List<TestEntity> found = mapper.batchGetItem(keys, "TOTAL");
        assertEquals(1, found.size());
        assertEquals("right", found.get(0).getId());
        assertEquals("Alice", found.get(0).getName());

        // Neighbours: an empty response still gives a new empty list, and the overload without consumed capacity agrees.
        assertEquals(List.of(), mapper.batchGetItem(keys, "TOTAL"));
        assertEquals(List.of("right"), mapper.batchGetItem(keys).stream().map(TestEntity::getId).toList());
    }

    private static TestEntity entity(final String id) {
        final TestEntity e = new TestEntity();
        e.setId(id);
        return e;
    }
}
