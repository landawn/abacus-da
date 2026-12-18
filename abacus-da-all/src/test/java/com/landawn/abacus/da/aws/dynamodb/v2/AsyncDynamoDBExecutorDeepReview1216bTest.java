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

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.stream.Stream;

import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeAction;
import software.amazon.awssdk.services.dynamodb.model.QueryRequest;
import software.amazon.awssdk.services.dynamodb.model.ScanRequest;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemResponse;

/**
 * Pins the SDK v2 {@link AsyncDynamoDBExecutor} contracts whose Javadoc was completed in the 2026-12-16b review.
 */
public class AsyncDynamoDBExecutorDeepReview1216bTest {

    private static final String TABLE = "T";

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
