package com.landawn.abacus.da.aws.dynamodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.amazonaws.services.dynamodbv2.model.AttributeValue;

class DynamoDBAttributeTraversalTest {
    public record Payload(Object data) {
    }

    @Test
    void mutableSdkListsAndMapsCannotReferToAnAncestor() {
        final var list = new AttributeValue();
        list.setL(List.of(list));
        final var map = new AttributeValue();
        map.setM(Map.of("child", map));
        final var indirect = new AttributeValue();
        indirect.setM(Map.of("children", new AttributeValue().withL(new AttributeValue("ok"), indirect)));
        for (final AttributeValue value : List.of(list, map, indirect)) {
            final Map<String, AttributeValue> item = Map.of("data", value);
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toMap(item));
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(item, Payload.class));
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toValue(value, List.class));
            // Unknown attributes are ignored without decoding their values.
            assertEquals(new Payload("safe"), DynamoDBExecutor.toEntity(Map.of("unknown", value, "data", new AttributeValue("safe")), Payload.class));
        }
    }

    @Test
    void siblingsCanReuseTheSameModelAndReceiveIndependentContainers() {
        final var leaf = new AttributeValue().withM(Map.of("name", new AttributeValue("value")));
        final var shared = new AttributeValue().withL(leaf, leaf);
        final var data = new AttributeValue().withM(Map.of("a", shared, "b", shared));
        final var item = Map.of("data", data);
        final var expectedList = List.of(Map.of("name", "value"), Map.of("name", "value"));
        final var expected = Map.of("a", expectedList, "b", expectedList);
        for (final Object result : List.of(DynamoDBExecutor.toMap(item).get("data"), DynamoDBExecutor.toEntity(item, Payload.class).data())) {
            assertEquals(expected, result);
            final Map<?, ?> fields = (Map<?, ?>) result;
            assertNotSame(fields.get("a"), fields.get("b"));
            final List<?> first = (List<?>) fields.get("a");
            assertNotSame(first.get(0), first.get(1));
        }
        assertEquals(2, shared.getL().size());
    }

    @Test
    void nestedMapDoesNotSilentlyMergeEqualNamesFromAnIdentityMap() {
        // The v1 model retains a supplied map as-is, even if it compares keys by identity.
        final Map<String, AttributeValue> names = new IdentityHashMap<>();
        names.put(new String("id"), new AttributeValue().withNULL(true));
        names.put(new String("id"), new AttributeValue().withN("42"));
        final var item = Map.of("data", new AttributeValue().withM(names));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toMap(item)).getMessage().contains("id"));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(item, Payload.class));
        assertEquals(2, names.size());
    }
}
