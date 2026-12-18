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
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.util.NamingPolicy;

import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeAction;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.AttributeValueUpdate;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemResponse;

/**
 * Pins SDK v2 {@link DynamoDBExecutor} contracts reviewed (and, for {@code Mapper.updateItem}, documented) in the 2026-12-16b
 * review.
 */
public class DynamoDBExecutorDeepReview1216bTest {

    private static final String TABLE = "T";

    /**
     * {@code Mapper.updateItem(T)} and {@code updateItem(T, String)} are upserts, as their Javadoc now says (parity with the v1
     * mapper): the request carries no condition, so DynamoDB creates the item when no item has the key.
     */
    @Test
    public void mapperUpdateItem_sendsNoCondition_soItIsAnUpsert() {
        final DynamoDbClient client = mock(DynamoDbClient.class);
        final List<UpdateItemRequest> sent = new ArrayList<>();
        when(client.updateItem(any(UpdateItemRequest.class))).thenAnswer(invocation -> {
            sent.add(invocation.getArgument(0));
            return UpdateItemResponse.builder().build();
        });

        final DynamoDBExecutor.Mapper<Item> mapper = new DynamoDBExecutor(client).mapper(Item.class, TABLE, NamingPolicy.CAMEL_CASE);
        final Item item = new Item();
        item.setId("k1");
        item.setName("n1");

        mapper.updateItem(item);
        mapper.updateItem(item, "ALL_NEW");

        assertEquals(2, sent.size());

        for (final UpdateItemRequest request : sent) {
            assertEquals(TABLE, request.tableName());
            assertNull(request.conditionExpression());
            assertFalse(request.hasExpected());
            assertNull(request.updateExpression());
            assertEquals("k1", request.key().get("id").s());
            assertEquals(1, request.key().size());
            assertEquals(AttributeAction.PUT, request.attributeUpdates().get("name").action());
            assertEquals("n1", request.attributeUpdates().get("name").value().s());
            assertFalse(request.attributeUpdates().containsKey("id"));
        }

        assertNull(sent.get(0).returnValuesAsString());
        assertEquals("ALL_NEW", sent.get(1).returnValuesAsString());
    }

    /** An entity with only its key populated has nothing to update: rejected before any request is sent. */
    @Test
    public void mapperUpdateItem_keyOnlyEntity_isRejectedBeforeAnyRequest() {
        final DynamoDbClient client = mock(DynamoDbClient.class);
        final DynamoDBExecutor.Mapper<Item> mapper = new DynamoDBExecutor(client).mapper(Item.class, TABLE, NamingPolicy.CAMEL_CASE);
        final Item item = new Item();
        item.setId("k1");

        assertThrows(IllegalArgumentException.class, () -> mapper.updateItem(item));
        assertThrows(IllegalArgumentException.class, () -> mapper.updateItem(item, "ALL_NEW"));
        verify(client, never()).updateItem(any(UpdateItemRequest.class));
    }

    /**
     * {@code toAttributeValueUpdate(value, null)} leaves the action unset (DynamoDB then applies PUT), unlike the v1 executor which
     * rejects a null action; a DELETE of {@code null} or of an empty wrapper sends no value, which removes the attribute.
     */
    @Test
    public void toAttributeValueUpdate_nullActionAndValuelessDelete() {
        final AttributeValueUpdate unset = DynamoDBExecutor.toAttributeValueUpdate(5, (AttributeAction) null);
        assertNull(unset.actionAsString());
        assertEquals("5", unset.value().n());

        assertNull(DynamoDBExecutor.toAttributeValueUpdate(null, AttributeAction.DELETE).value());
        assertNull(DynamoDBExecutor.toAttributeValueUpdate(Optional.empty(), AttributeAction.DELETE).value());
        assertEquals(Boolean.TRUE, DynamoDBExecutor.toAttributeValueUpdate(null, AttributeAction.PUT).value().nul());
    }

    /** Key values must be non-empty String, finite Number, or non-empty binary values. */
    @Test
    public void asKey_rejectsNonKeyShapes_andKeepsBinaryKeysBinary() {
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", Boolean.TRUE));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", ""));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", new byte[0]));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", ByteBuffer.allocate(4).position(4)));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", Optional.empty()));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", Double.NaN));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", List.of("a")));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", "a", "id", "b"));

        final Map<String, AttributeValue> key = DynamoDBExecutor.asKey("pk", new byte[] { 1, 2 }, "sk", 7L);
        assertEquals(List.of("pk", "sk"), new ArrayList<>(key.keySet()));
        assertEquals(2, key.get("pk").b().asByteArray().length);
        assertEquals("7", key.get("sk").n());
    }

    /** The NULL attribute constants are shared: safe because SDK v2 AttributeValues are immutable. */
    @Test
    public void toAttributeValue_nullAndBooleansUseSharedImmutableValues() {
        assertSame(DynamoDBExecutor.toAttributeValue(null), DynamoDBExecutor.toAttributeValue(null));
        assertSame(DynamoDBExecutor.toAttributeValue(true), DynamoDBExecutor.toAttributeValue(Boolean.TRUE));
        assertTrue(DynamoDBExecutor.toAttributeValue(true).bool());
        assertFalse(DynamoDBExecutor.toAttributeValue(false).bool());
    }

    @com.landawn.abacus.annotation.Table(name = TABLE)
    public static class Item {
        @com.landawn.abacus.annotation.Id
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
