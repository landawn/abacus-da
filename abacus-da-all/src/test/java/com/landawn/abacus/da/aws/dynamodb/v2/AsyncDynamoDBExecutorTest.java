/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.aws.dynamodb.v2;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.net.URI;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;

import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.ImmutableMap;
import com.landawn.abacus.util.ImmutableNavigableMap;
import com.landawn.abacus.util.ImmutableSet;
import com.landawn.abacus.util.ImmutableSortedMap;
import com.landawn.abacus.util.ImmutableSortedSet;
import com.landawn.abacus.util.MutableBoolean;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.stream.Collectors;
import com.landawn.abacus.util.stream.Stream;
import com.landawn.abacus.util.u;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeAction;
import software.amazon.awssdk.services.dynamodb.model.AttributeDefinition;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.AttributeValueUpdate;
import software.amazon.awssdk.services.dynamodb.model.BatchGetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.BatchGetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemResponse;
import software.amazon.awssdk.services.dynamodb.model.BillingMode;
import software.amazon.awssdk.services.dynamodb.model.ComparisonOperator;
import software.amazon.awssdk.services.dynamodb.model.Condition;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.DeleteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.DeleteItemResponse;
import software.amazon.awssdk.services.dynamodb.model.DynamoDbException;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.KeySchemaElement;
import software.amazon.awssdk.services.dynamodb.model.KeyType;
import software.amazon.awssdk.services.dynamodb.model.KeysAndAttributes;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.PutItemResponse;
import software.amazon.awssdk.services.dynamodb.model.PutRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;
import software.amazon.awssdk.services.dynamodb.model.ScalarAttributeType;
import software.amazon.awssdk.services.dynamodb.model.ScanRequest;
import software.amazon.awssdk.services.dynamodb.model.ScanResponse;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemResponse;
import software.amazon.awssdk.services.dynamodb.model.WriteRequest;

/**
 * Verifies SDK v2 {@link AsyncDynamoDBExecutor} core operations: construction, sync bridge, CRUD, batch, single-page
 * query/scan/stream, cancellation/timeout propagation, error handling, lifecycle, and live DynamoDB Local checks.
 */
public class AsyncDynamoDBExecutorTest extends MockitoTestBase {

    private static final String TABLE = "T";

    @Mock
    private DynamoDbAsyncClient mockDynamoDbAsyncClient;

    private AsyncDynamoDBExecutor asyncExecutor;

    @BeforeEach
    public void setUp() {
        asyncExecutor = new AsyncDynamoDBExecutor(mockDynamoDbAsyncClient);
    }

    // ---- Constructors, client accessor & sync bridge ----

    @Test
    public void testConstructorsClientAccessorAndSyncBridge() {
        final IllegalArgumentException nullClient = assertThrows(IllegalArgumentException.class, () -> new AsyncDynamoDBExecutor(null));
        assertEquals("dynamoDBClient cannot be null", nullClient.getMessage());
        assertThrows(IllegalArgumentException.class, () -> new AsyncDynamoDBExecutor(null, Runnable::run));
        assertThrows(IllegalArgumentException.class, () -> new AsyncDynamoDBExecutor(mockDynamoDbAsyncClient, null));

        assertSame(mockDynamoDbAsyncClient, asyncExecutor.dynamoDBAsyncClient());

        final DynamoDbClient syncClient = mock(DynamoDbClient.class);
        assertSame(syncClient, asyncExecutor.sync(syncClient).dynamoDBClient());

        final IllegalArgumentException nullSync = assertThrows(IllegalArgumentException.class, () -> asyncExecutor.sync(null));
        assertTrue(nullSync.getMessage().contains("dynamoDBSyncClient"), nullSync.getMessage());
    }

    // ---- getItem ----

    @Test
    public void testGetItemOverloads() throws Exception {
        final Map<String, AttributeValue> key = Map.of("id", AttributeValue.fromS("123"));
        final GetItemRequest request = GetItemRequest.builder().tableName("TestTable").key(key).build();
        final GetItemResponse response = GetItemResponse.builder()
                .item(Map.of("id", AttributeValue.fromS("123"), "name", AttributeValue.fromS("Test")))
                .build();
        when(mockDynamoDbAsyncClient.getItem(any(GetItemRequest.class))).thenReturn(CompletableFuture.completedFuture(response));

        final Map<String, Object> byKey = asyncExecutor.getItem("TestTable", key).get();
        assertEquals("123", byKey.get("id"));
        assertEquals("Test", byKey.get("name"));

        assertEquals("123", asyncExecutor.getItem("TestTable", key, true).get().get("id"));
        assertEquals("123", asyncExecutor.getItem(request).get().get("id"));

        final TestEntity entity = asyncExecutor.getItem("TestTable", key, TestEntity.class).get();
        assertEquals("123", entity.getId());
        assertEquals("Test", entity.getName());
        assertEquals("123", asyncExecutor.getItem("TestTable", key, true, TestEntity.class).get().getId());
        assertEquals("123", asyncExecutor.getItem(request, TestEntity.class).get().getId());
    }

    @Test
    public void testGetItemMissingAndNullResponsesYieldTargetDefaultsAndEmptyWrappers() throws Exception {
        final Map<String, AttributeValue> key = Map.of("id", AttributeValue.fromS("missing"));
        final GetItemRequest request = GetItemRequest.builder().tableName("TestTable").key(key).build();

        when(mockDynamoDbAsyncClient.getItem(any(GetItemRequest.class))).thenReturn(CompletableFuture.completedFuture(GetItemResponse.builder().build()));
        assertAll(() -> assertNull(asyncExecutor.getItem("TestTable", key).get()),
                () -> assertNull(asyncExecutor.getItem("TestTable", key, Integer.class).get()),
                () -> assertNull(asyncExecutor.getItem("TestTable", key, false, TestEntity.class).get()),
                () -> assertNull(asyncExecutor.getItem(request, String.class).get()),
                () -> assertEquals(0, (int) asyncExecutor.getItem("TestTable", key, int.class).get()),
                () -> assertEquals(0L, (long) asyncExecutor.getItem(request, long.class).get()),
                () -> assertEquals(false, asyncExecutor.getItem("TestTable", key, true, boolean.class).get()),
                () -> assertEquals(Optional.empty(), asyncExecutor.getItem("TestTable", key, Optional.class).get()),
                () -> assertEquals(Optional.empty(), asyncExecutor.getItem("TestTable", key, true, Optional.class).get()),
                () -> assertEquals(Optional.empty(), asyncExecutor.getItem(request, Optional.class).get()),
                () -> assertFalse(asyncExecutor.getItem(request, u.Optional.class).get().isPresent()),
                () -> assertFalse(asyncExecutor.getItem(request, u.Nullable.class).get().isPresent()),
                () -> assertNull(asyncExecutor.getItem(request, Holder.class).get().value()));

        when(mockDynamoDbAsyncClient.getItem(any(GetItemRequest.class))).thenReturn(CompletableFuture.completedFuture(null));
        assertNull(asyncExecutor.getItem("TestTable", key, TestEntity.class).get());
    }

    @Test
    public void testGetItemBinaryByteBufferRecordsBuildersAndSingleValueValidation() throws Exception {
        final byte[] bytes = { 1, 2, 3 };
        when(mockDynamoDbAsyncClient.getItem(any(GetItemRequest.class))).thenReturn(
                CompletableFuture.completedFuture(GetItemResponse.builder().item(Map.of("data", AttributeValue.fromB(SdkBytes.fromByteArray(bytes)))).build()));
        final ByteBuffer buf = asyncExecutor.getItem(TABLE, Map.of("id", AttributeValue.fromS("1")), ByteBuffer.class).get();
        assertEquals(bytes.length, buf.remaining());
        final byte[] read = new byte[buf.remaining()];
        buf.get(read);
        assertArrayEquals(bytes, read);

        final Map<String, AttributeValue> item = Map.of("id", AttributeValue.fromS("a"), "n", AttributeValue.fromN("3"));
        when(mockDynamoDbAsyncClient.getItem(any(GetItemRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(GetItemResponse.builder().item(item).build()));
        final Map<String, AttributeValue> key = Map.of("id", AttributeValue.fromS("a"));
        final GetItemRequest request = GetItemRequest.builder().tableName("TestTable").key(key).build();

        assertAll(() -> assertEquals(new RecordEntity("a", 3), asyncExecutor.getItem(request, RecordEntity.class).get(5, TimeUnit.SECONDS)),
                () -> assertEquals(new RecordEntity("a", 3), asyncExecutor.getItem("TestTable", key, RecordEntity.class).get(5, TimeUnit.SECONDS)), () -> {
                    final BuilderEntity bean = asyncExecutor.getItem(request, BuilderEntity.class).get(5, TimeUnit.SECONDS);
                    assertEquals("a", bean.getId());
                    assertEquals(3, bean.getN());
                }, () -> assertEquals(2, asyncExecutor.getItem(request, Object[].class).get(5, TimeUnit.SECONDS).length),
                () -> assertEquals(2, asyncExecutor.getItem(request, List.class).get(5, TimeUnit.SECONDS).size()), () -> {
                    final ExecutionException e = assertThrows(ExecutionException.class,
                            () -> asyncExecutor.getItem(request, String.class).get(5, TimeUnit.SECONDS));
                    assertTrue(e.getCause() instanceof IllegalArgumentException, String.valueOf(e.getCause()));
                    assertTrue(e.getCause().getMessage().startsWith("Column count must be 1"), e.getCause().getMessage());
                });
    }

    @Test
    public void testTypedReadsParseJsonArrayAndKeepBracketedNonJsonTextForStringArrays() throws Exception {
        final Map<String, AttributeValue> jsonItem = Map.of("id", AttributeValue.fromS("1"), "tags", AttributeValue.fromS("[\"a\",\"b\"]"));
        when(mockDynamoDbAsyncClient.getItem(any(GetItemRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(GetItemResponse.builder().item(jsonItem).build()));
        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(QueryResponse.builder().items(List.of(jsonItem)).build()));
        final QueryRequest queryRequest = QueryRequest.builder().tableName(TABLE).build();

        final List<StringArrayEntity> jsonReads = new ArrayList<>();
        jsonReads.add(asyncExecutor.getItem(TABLE, Map.of("id", AttributeValue.fromS("1")), StringArrayEntity.class).get());
        jsonReads.addAll(asyncExecutor.list(queryRequest, StringArrayEntity.class).get());
        jsonReads.addAll(asyncExecutor.stream(queryRequest, StringArrayEntity.class).get().toList());
        jsonReads.addAll(asyncExecutor.query(queryRequest, StringArrayEntity.class).get().toList(StringArrayEntity.class));
        assertEquals(4, jsonReads.size());
        for (final StringArrayEntity e : jsonReads) {
            assertArrayEquals(new String[] { "a", "b" }, e.getTags());
        }

        final Map<String, AttributeValue> plainItem = Map.of("id", AttributeValue.fromS("1"), "tags", AttributeValue.fromS("[a] and [b]"));
        when(mockDynamoDbAsyncClient.getItem(any(GetItemRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(GetItemResponse.builder().item(plainItem).build()));
        when(mockDynamoDbAsyncClient.scan(any(ScanRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(ScanResponse.builder().items(List.of(plainItem)).build()));
        assertArrayEquals(new String[] { "[a] and [b]" },
                asyncExecutor.getItem(TABLE, Map.of("id", AttributeValue.fromS("1")), StringArrayEntity.class).get().getTags());
        assertArrayEquals(new String[] { "[a] and [b]" },
                asyncExecutor.scan(TABLE, (List<String>) null, StringArrayEntity.class).get().toList().get(0).getTags());
    }

    // ---- batchGetItem ----

    @Test
    public void testBatchGetItemOverloadsAndNullResponse() throws Exception {
        final Map<String, KeysAndAttributes> requestItems = Map.of("TestTable",
                KeysAndAttributes.builder().keys(List.of(Map.of("id", AttributeValue.fromS("1")), Map.of("id", AttributeValue.fromS("2")))).build());
        final BatchGetItemRequest request = BatchGetItemRequest.builder().requestItems(requestItems).build();
        final BatchGetItemResponse response = BatchGetItemResponse.builder()
                .responses(Map.of("TestTable",
                        List.of(Map.of("id", AttributeValue.fromS("1"), "name", AttributeValue.fromS("Item1")),
                                Map.of("id", AttributeValue.fromS("2"), "name", AttributeValue.fromS("Item2")))))
                .build();
        when(mockDynamoDbAsyncClient.batchGetItem(any(BatchGetItemRequest.class))).thenReturn(CompletableFuture.completedFuture(response));

        assertEquals(2, asyncExecutor.batchGetItem(requestItems).get().get("TestTable").size());
        assertEquals(2, asyncExecutor.batchGetItem(requestItems, "TOTAL").get().get("TestTable").size());
        assertEquals(2, asyncExecutor.batchGetItem(request).get().get("TestTable").size());
        assertEquals(2, asyncExecutor.batchGetItem(requestItems, TestEntity.class).get().get("TestTable").size());
        assertEquals(2, asyncExecutor.batchGetItem(requestItems, "TOTAL", TestEntity.class).get().get("TestTable").size());
        assertEquals(2, asyncExecutor.batchGetItem(request, TestEntity.class).get().get("TestTable").size());

        when(mockDynamoDbAsyncClient.batchGetItem(any(BatchGetItemRequest.class))).thenReturn(CompletableFuture.completedFuture(null));
        assertEquals(Map.of(), asyncExecutor.batchGetItem(requestItems, TestEntity.class).get());
    }

    // ---- putItem, batchWriteItem, updateItem, deleteItem ----

    @Test
    public void testPutItemOverloadsAndEntityConversion() throws Exception {
        final CompletableFuture<PutItemResponse> future = new CompletableFuture<>();
        when(mockDynamoDbAsyncClient.putItem(any(PutItemRequest.class))).thenReturn(future);

        final Map<String, AttributeValue> item = DynamoDBExecutor.toItem(Map.of("id", "a", "firstName", "Ada"));
        final PutItemRequest explicitRequest = PutItemRequest.builder().tableName("TestTable").item(Map.of("id", AttributeValue.fromS("1"))).build();

        final CompletableFuture<PutItemResponse> first = asyncExecutor.putItem("people", item);
        final CompletableFuture<PutItemResponse> second = asyncExecutor.putItem("people", item, "ALL_OLD");
        final CompletableFuture<PutItemResponse> third = asyncExecutor.putItem(explicitRequest);

        final PutItemResponse response = PutItemResponse.builder().build();
        future.complete(response);
        assertSame(response, first.join());
        assertSame(response, second.join());
        assertSame(response, third.join());

        final ArgumentCaptor<PutItemRequest> requests = ArgumentCaptor.forClass(PutItemRequest.class);
        verify(mockDynamoDbAsyncClient, times(3)).putItem(requests.capture());
        assertEquals("people", requests.getAllValues().get(0).tableName());
        assertEquals(item, requests.getAllValues().get(0).item());
        assertEquals("ALL_OLD", requests.getAllValues().get(1).returnValuesAsString());
        assertSame(explicitRequest, requests.getAllValues().get(2));
    }

    @Test
    public void testBatchWriteItemOverloads() throws Exception {
        final BatchWriteItemResponse expected = BatchWriteItemResponse.builder().build();
        when(mockDynamoDbAsyncClient.batchWriteItem(any(BatchWriteItemRequest.class))).thenReturn(CompletableFuture.completedFuture(expected));

        final Map<String, List<WriteRequest>> items = Map.of(TABLE,
                List.of(WriteRequest.builder().putRequest(PutRequest.builder().item(DynamoDBExecutor.asItem("id", "1")).build()).build()));
        assertSame(expected, asyncExecutor.batchWriteItem(items).get(5, TimeUnit.SECONDS));

        final BatchWriteItemRequest request = BatchWriteItemRequest.builder().requestItems(items).build();
        assertSame(expected, asyncExecutor.batchWriteItem(request).get(5, TimeUnit.SECONDS));

        final ArgumentCaptor<BatchWriteItemRequest> captor = ArgumentCaptor.forClass(BatchWriteItemRequest.class);
        verify(mockDynamoDbAsyncClient, times(2)).batchWriteItem(captor.capture());
        assertEquals(items, captor.getAllValues().get(0).requestItems());
        assertSame(request, captor.getAllValues().get(1));
    }

    @Test
    public void testUpdateItemOverloadsAndNullOrEmptyAttributeUpdates() throws Exception {
        final UpdateItemResponse response = UpdateItemResponse.builder().build();
        when(mockDynamoDbAsyncClient.updateItem(any(UpdateItemRequest.class))).thenReturn(CompletableFuture.completedFuture(response));

        final Map<String, AttributeValue> key = DynamoDBExecutor.asKey("pk", "a");
        final Map<String, AttributeValueUpdate> updates = Map.of("name",
                AttributeValueUpdate.builder().value(AttributeValue.fromS("Updated")).action(AttributeAction.PUT).build());
        final UpdateItemRequest explicitRequest = UpdateItemRequest.builder().tableName("TestTable").key(key).build();

        assertSame(response, asyncExecutor.updateItem("TestTable", key, updates).get());
        assertSame(response, asyncExecutor.updateItem("TestTable", key, updates, "ALL_NEW").get());
        assertSame(response, asyncExecutor.updateItem(explicitRequest).get());
        assertSame(response, asyncExecutor.updateItem(TABLE, key, null).get());
        assertSame(response, asyncExecutor.updateItem(TABLE, key, new HashMap<>(), "ALL_NEW").get());

        final ArgumentCaptor<UpdateItemRequest> captor = ArgumentCaptor.forClass(UpdateItemRequest.class);
        verify(mockDynamoDbAsyncClient, times(5)).updateItem(captor.capture());

        final UpdateItemRequest nullUpdates = captor.getAllValues().get(3);
        assertEquals(TABLE, nullUpdates.tableName());
        assertEquals(key, nullUpdates.key());
        assertFalse(nullUpdates.hasAttributeUpdates());
        assertNull(nullUpdates.updateExpression());

        final UpdateItemRequest emptyUpdates = captor.getAllValues().get(4);
        assertEquals(0, emptyUpdates.attributeUpdates().size());
        assertEquals("ALL_NEW", emptyUpdates.returnValuesAsString());
    }

    @Test
    public void testDeleteItemOverloads() throws Exception {
        final DeleteItemResponse response = DeleteItemResponse.builder().build();
        when(mockDynamoDbAsyncClient.deleteItem(any(DeleteItemRequest.class))).thenReturn(CompletableFuture.completedFuture(response));

        final Map<String, AttributeValue> key = Map.of("id", AttributeValue.fromS("123"));
        final DeleteItemRequest request = DeleteItemRequest.builder().tableName("TestTable").key(key).build();

        assertSame(response, asyncExecutor.deleteItem("TestTable", key).get());
        assertSame(response, asyncExecutor.deleteItem("TestTable", key, "ALL_OLD").get());
        assertSame(response, asyncExecutor.deleteItem(request).get());
    }

    @Test
    public void testNullArgumentsThrowSynchronouslyBeforeAnyRequest() {
        final QueryRequest queryRequest = QueryRequest.builder().tableName("TestTable").build();
        final ScanRequest scanRequest = ScanRequest.builder().tableName("TestTable").build();
        final BatchGetItemRequest batchGetRequest = BatchGetItemRequest.builder().build();

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> asyncExecutor.getItem((GetItemRequest) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> asyncExecutor.getItem((GetItemRequest) null, Map.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> asyncExecutor.batchGetItem((BatchGetItemRequest) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> asyncExecutor.batchGetItem((BatchGetItemRequest) null, Map.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> asyncExecutor.batchGetItem(batchGetRequest, (Class<?>) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> asyncExecutor.putItem((PutItemRequest) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> asyncExecutor.batchWriteItem((BatchWriteItemRequest) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> asyncExecutor.updateItem((UpdateItemRequest) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> asyncExecutor.deleteItem((DeleteItemRequest) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> asyncExecutor.list((QueryRequest) null, Map.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> asyncExecutor.list(queryRequest, (Class<?>) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> asyncExecutor.query((QueryRequest) null, Map.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> asyncExecutor.query(queryRequest, (Class<?>) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> asyncExecutor.stream((QueryRequest) null, Map.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> asyncExecutor.stream(queryRequest, (Class<?>) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> asyncExecutor.scan((ScanRequest) null, Map.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> asyncExecutor.scan(scanRequest, (Class<?>) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> asyncExecutor.scan((String) null, List.of("id"))),
                () -> assertThrows(IllegalArgumentException.class, () -> asyncExecutor.scan((String) null, Map.<String, Condition> of())),
                () -> assertThrows(IllegalArgumentException.class, () -> asyncExecutor.scan((String) null, List.of("id"), Map.<String, Condition> of())),
                () -> assertThrows(IllegalArgumentException.class, () -> asyncExecutor.scan((String) null, List.of("id"), Map.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> asyncExecutor.scan((String) null, Map.<String, Condition> of(), Map.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> asyncExecutor.scan((String) null, List.of("id"), Map.<String, Condition> of(), Map.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> asyncExecutor.scan("TestTable", List.of("id"), (Class<?>) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> asyncExecutor.scan("TestTable", Map.<String, Condition> of(), (Class<?>) null)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> asyncExecutor.scan("TestTable", List.of("id"), Map.<String, Condition> of(), (Class<?>) null)));
        verifyNoInteractions(mockDynamoDbAsyncClient);
    }

    // ---- Cancellation, timeout & SDK failure propagation ----

    @Test
    public void testGetItemAndBatchGetItemCancelAndTimeoutCancelInFlightRequest() throws Exception {
        final Map<String, AttributeValue> key = Map.of("id", AttributeValue.fromS("1"));
        final Map<String, KeysAndAttributes> keys = Map.of(TABLE, KeysAndAttributes.builder().keys(key).build());
        final TestEntity item = new TestEntity();
        item.setId("1");

        final List<Function<AsyncDynamoDBExecutor, CompletableFuture<?>>> reads = List.of( //
                executor -> executor.getItem(TABLE, key), //
                executor -> executor.getItem(TABLE, key, true, TestEntity.class), //
                executor -> executor.batchGetItem(keys), //
                executor -> executor.batchGetItem(keys, "TOTAL", TestEntity.class), //
                executor -> executor.mapper(TestEntity.class, TABLE, NamingPolicy.CAMEL_CASE).getItem(item), //
                executor -> executor.mapper(TestEntity.class, TABLE, NamingPolicy.CAMEL_CASE).batchGetItem(List.of(item)), //
                executor -> executor.mapper(TestEntity.class, TABLE, NamingPolicy.CAMEL_CASE).batchGetItem(List.of(item), "TOTAL"), //
                executor -> executor.mapper(TestEntity.class, TABLE, NamingPolicy.CAMEL_CASE)
                        .batchGetItem(BatchGetItemRequest.builder().requestItems(keys).build()));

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
                    CompletableFuture.anyOf(get, batch).handle((response, error) -> null).get(5, TimeUnit.SECONDS);
                } else {
                    assertTrue(result.cancel(true));
                }

                assertTrue(get.isCancelled() ^ batch.isCancelled(), "read " + i);
            }
        }
    }

    @Test
    public void testWritesPropagateCancellationTimeoutAndSdkFailure() throws Exception {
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

    // ---- list & query single-page & row-type contracts ----

    @Test
    public void testListAndQueryBasicNumericStringsEmptyDatasetsAndUnsupportedRowTypes() throws Exception {
        final QueryRequest queryRequest = QueryRequest.builder().tableName("TestTable").build();
        final List<Executable> unsupportedChecks = new ArrayList<>();
        for (final Class<?> rowType : List.of(String.class, Integer.class, int.class, Object.class, Object[].class, String[].class, List.class, Set.class,
                Optional.class, Holder.class, MutableBoolean.class)) {
            unsupportedChecks.add(() -> {
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> asyncExecutor.query(queryRequest, rowType),
                        rowType.getName());
                assertTrue(e.getMessage().startsWith("Unsupported row type: " + ClassUtil.getCanonicalClassName(rowType)), e.getMessage());
            });
        }
        assertAll(unsupportedChecks);
        verifyNoInteractions(mockDynamoDbAsyncClient);

        final QueryResponse salesResponse = QueryResponse.builder()
                .items(List.of(Map.of("productId", AttributeValue.fromS("p1"), "amount", AttributeValue.fromN("12.5")),
                        Map.of("productId", AttributeValue.fromS("p1"), "amount", AttributeValue.fromN("2.5"))))
                .build();
        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(salesResponse));

        final Dataset dataset = asyncExecutor.query(QueryRequest.builder().tableName("Sales").build()).get();
        assertEquals("12.5", dataset.moveToRow(0).get("amount"));
        final Dataset grouped = dataset.groupBy("productId", "amount", "totalAmount", Collectors.summingDouble(v -> Double.parseDouble((String) v)));
        assertEquals(15.0, ((Number) grouped.moveToRow(0).get("totalAmount")).doubleValue(), 0.0);

        final QueryResponse oneRow = QueryResponse.builder()
                .items(List.of(Map.of("id", AttributeValue.fromS("123"), "name", AttributeValue.fromS("Test"))))
                .build();
        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(oneRow));
        assertEquals(1, asyncExecutor.list(queryRequest).get().size());
        assertEquals("123", asyncExecutor.list(queryRequest, TestEntity.class).get().get(0).getId());
        assertEquals(1, asyncExecutor.query(queryRequest, Map.class).get().size());
        assertEquals(1, asyncExecutor.query(queryRequest, HashMap.class).get().size());
        assertEquals(1, asyncExecutor.query(queryRequest, AnnotatedMapRow.class).get().size());
        assertEquals(1, asyncExecutor.query(queryRequest, TestEntity.class).get().size());

        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class)))
                .thenAnswer(inv -> CompletableFuture.completedFuture(QueryResponse.builder().items(List.of(Map.of(), Map.of())).count(2).build()));
        final Dataset emptyMapRows = asyncExecutor.query(queryRequest).get(5, TimeUnit.SECONDS);
        final Dataset emptyTypedMapRows = asyncExecutor.query(queryRequest, HashMap.class).get(5, TimeUnit.SECONDS);
        final Dataset nonEmptyBeanRows = asyncExecutor.query(queryRequest, TestEntity.class).get(5, TimeUnit.SECONDS);
        assertAll(() -> assertEquals(0, emptyMapRows.size()), () -> assertTrue(emptyMapRows.columnNames().isEmpty()),
                () -> assertEquals(0, emptyTypedMapRows.size()), () -> assertEquals(2, nonEmptyBeanRows.size()),
                () -> assertEquals(List.of(Map.of(), Map.of()), asyncExecutor.list(queryRequest).get(5, TimeUnit.SECONDS)));

        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(QueryResponse.builder().build()));
        final Dataset noMatchBean = asyncExecutor.query(queryRequest, TestEntity.class).get(5, TimeUnit.SECONDS);
        assertEquals(0, noMatchBean.size());
        assertTrue(noMatchBean.columnNames().isEmpty());
    }

    @Test
    public void testConversionFailuresFailReturnedFutureWrappedInCompletionException() {
        final Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("id", AttributeValue.fromS("a"));
        item.put("count", AttributeValue.fromS("not-a-number"));
        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class)))
                .thenAnswer(inv -> CompletableFuture.completedFuture(QueryResponse.builder().items(List.of(item)).build()));
        when(mockDynamoDbAsyncClient.batchGetItem(any(BatchGetItemRequest.class)))
                .thenAnswer(inv -> CompletableFuture.completedFuture(BatchGetItemResponse.builder().responses(Map.of(TABLE, List.of(item))).build()));

        final AsyncDynamoDBExecutor.Mapper<CountEntity> mapper = asyncExecutor.mapper(CountEntity.class, TABLE, NamingPolicy.CAMEL_CASE);
        final QueryRequest queryRequest = QueryRequest.builder().tableName(TABLE).build();
        final CountEntity key = new CountEntity();
        key.setId("a");

        assertAll(() -> assertFutureFailsWith(IllegalArgumentException.class, asyncExecutor.list(queryRequest, String.class)),
                () -> assertFutureFailsWith(RuntimeException.class, asyncExecutor.list(queryRequest, CountEntity.class)),
                () -> assertFutureFailsWith(RuntimeException.class, asyncExecutor.query(queryRequest, CountEntity.class)),
                () -> assertFutureFailsWith(IllegalArgumentException.class, asyncExecutor.batchGetItem(Map.of(), String.class)),
                () -> assertFutureFailsWith(IllegalArgumentException.class, asyncExecutor.batchGetItem(Map.of(), "TOTAL", String.class)),
                () -> assertFutureFailsWith(IllegalArgumentException.class, asyncExecutor.batchGetItem(BatchGetItemRequest.builder().build(), String.class)),
                () -> assertFutureFailsWith(RuntimeException.class, mapper.list(queryRequest)),
                () -> assertFutureFailsWith(RuntimeException.class, mapper.query(queryRequest)),
                () -> assertFutureFailsWith(RuntimeException.class, mapper.batchGetItem(BatchGetItemRequest.builder().build())),
                () -> assertFutureFailsWith(RuntimeException.class, mapper.batchGetItem(List.of(key))));
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void testImmutableRowClassesThroughAsyncReaders() throws Exception {
        final Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("id", AttributeValue.fromS("a"));
        item.put("n", AttributeValue.fromN("2"));
        final Map<String, Object> expectedMap = new HashMap<>();
        expectedMap.put("id", "a");
        expectedMap.put("n", "2");
        final Map<String, KeysAndAttributes> keys = Map.of("TestTable",
                KeysAndAttributes.builder().keys(List.of(Map.of("id", AttributeValue.fromS("a")))).build());
        when(mockDynamoDbAsyncClient.getItem(any(GetItemRequest.class)))
                .thenAnswer(inv -> CompletableFuture.completedFuture(GetItemResponse.builder().item(item).build()));
        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class)))
                .thenAnswer(inv -> CompletableFuture.completedFuture(QueryResponse.builder().items(List.of(item)).build()));
        when(mockDynamoDbAsyncClient.scan(any(ScanRequest.class)))
                .thenAnswer(inv -> CompletableFuture.completedFuture(ScanResponse.builder().items(List.of(item)).build()));
        when(mockDynamoDbAsyncClient.batchGetItem(any(BatchGetItemRequest.class)))
                .thenAnswer(inv -> CompletableFuture.completedFuture(BatchGetItemResponse.builder().responses(Map.of("TestTable", List.of(item))).build()));
        final GetItemRequest getItemRequest = GetItemRequest.builder().tableName("TestTable").key(Map.of("id", AttributeValue.fromS("a"))).build();
        final QueryRequest queryRequest = QueryRequest.builder().tableName("TestTable").build();

        final Object mapRow = asyncExecutor.getItem(getItemRequest, ImmutableMap.class).get(5, TimeUnit.SECONDS);
        final Object setRow = asyncExecutor.getItem(getItemRequest, ImmutableSortedSet.class).get(5, TimeUnit.SECONDS);
        final Object listRow = asyncExecutor.list(queryRequest, ImmutableList.class).get(5, TimeUnit.SECONDS).get(0);
        final Object streamRow = asyncExecutor.stream(queryRequest, ImmutableSet.class).get(5, TimeUnit.SECONDS).first().orElseNull();
        final Object scanRow = asyncExecutor.scan(ScanRequest.builder().tableName("TestTable").build(), ImmutableNavigableMap.class)
                .get(5, TimeUnit.SECONDS)
                .first()
                .orElseNull();
        final Object batchRow = asyncExecutor.batchGetItem(keys, ImmutableSortedMap.class).get(5, TimeUnit.SECONDS).get("TestTable").get(0);

        assertAll(() -> assertTrue(mapRow instanceof ImmutableMap, mapRow.getClass().getName()), () -> assertEquals(expectedMap, mapRow),
                () -> assertTrue(setRow instanceof ImmutableSortedSet, setRow.getClass().getName()),
                () -> assertEquals(List.of("2", "a"), new ArrayList<>((Collection<?>) setRow)),
                () -> assertTrue(listRow instanceof ImmutableList, listRow.getClass().getName()), () -> assertEquals(List.of("a", "2"), listRow),
                () -> assertTrue(streamRow instanceof ImmutableSet, streamRow.getClass().getName()),
                () -> assertTrue(scanRow instanceof ImmutableNavigableMap, scanRow.getClass().getName()), () -> assertEquals(expectedMap, scanRow),
                () -> assertTrue(batchRow instanceof ImmutableSortedMap, batchRow.getClass().getName()), () -> assertEquals(expectedMap, batchRow));
    }

    // ---- stream & scan ----

    @Test
    public void testStreamAndScanOverloadsAndEmptyProjectionOrNullFilter() throws Exception {
        final QueryRequest queryReq = QueryRequest.builder().tableName("TestTable").build();
        final ScanRequest scanReq = ScanRequest.builder().tableName("TestTable").build();
        final QueryResponse queryRes = QueryResponse.builder().items(List.of(Map.of("id", AttributeValue.fromS("123")))).build();
        final ScanResponse scanRes = ScanResponse.builder().items(List.of(Map.of("id", AttributeValue.fromS("123")))).build();
        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(queryRes));
        when(mockDynamoDbAsyncClient.scan(any(ScanRequest.class))).thenReturn(CompletableFuture.completedFuture(scanRes));

        final Map<String, Condition> filter = Map.of("status",
                Condition.builder().comparisonOperator(ComparisonOperator.EQ).attributeValueList(AttributeValue.fromS("active")).build());
        assertAll(() -> assertEquals(1, asyncExecutor.stream(queryReq).get().count()),
                () -> assertEquals(1, asyncExecutor.stream(queryReq, TestEntity.class).get().count()),
                () -> assertEquals(1, asyncExecutor.scan("TestTable", List.of("id", "name")).get().count()),
                () -> assertEquals(1, asyncExecutor.scan("TestTable", filter).get().count()),
                () -> assertEquals(1, asyncExecutor.scan("TestTable", List.of("id"), filter).get().count()),
                () -> assertEquals(1, asyncExecutor.scan(scanReq).get().count()),
                () -> assertEquals(1, asyncExecutor.scan("TestTable", List.of("id"), TestEntity.class).get().count()),
                () -> assertEquals(1, asyncExecutor.scan("TestTable", filter, TestEntity.class).get().count()),
                () -> assertEquals(1, asyncExecutor.scan("TestTable", List.of("id"), filter, TestEntity.class).get().count()),
                () -> assertEquals(1, asyncExecutor.scan(scanReq, TestEntity.class).get().count()));

        // Empty attributesToGet omits legacy projection; null scanFilter sends no filter.
        final DynamoDbAsyncClient cleanClient = mock(DynamoDbAsyncClient.class);
        when(cleanClient.scan(any(ScanRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(ScanResponse.builder().items(List.of(Map.of("id", AttributeValue.fromS("1")))).build()));
        final AsyncDynamoDBExecutor cleanExec = new AsyncDynamoDBExecutor(cleanClient);

        assertEquals(1, cleanExec.scan("TestTable", List.of()).get().count());
        assertEquals(1, cleanExec.scan("TestTable", List.of(), Map.<String, Condition> of()).get().count());
        assertEquals(1, cleanExec.scan("TestTable", List.of(), Map.class).get().count());
        assertEquals(1, cleanExec.scan("TestTable", List.of(), Map.<String, Condition> of(), Map.class).get().count());
        assertEquals(1, cleanExec.scan("TestTable", (Map<String, Condition>) null).get().count());
        assertEquals(1, cleanExec.scan("TestTable", (List<String>) null, (Map<String, Condition>) null).get().count());
        assertEquals(1, cleanExec.scan("TestTable", (Map<String, Condition>) null, TestEntity.class).get().count());
        assertEquals(1, cleanExec.scan("TestTable", (List<String>) null, (Map<String, Condition>) null, TestEntity.class).get().count());

        final ArgumentCaptor<ScanRequest> captor = ArgumentCaptor.forClass(ScanRequest.class);
        verify(cleanClient, times(8)).scan(captor.capture());
        for (int i = 0; i < 4; i++) {
            assertFalse(captor.getAllValues().get(i).hasAttributesToGet());
        }
        for (int i = 4; i < 8; i++) {
            assertEquals("TestTable", captor.getAllValues().get(i).tableName());
            assertFalse(captor.getAllValues().get(i).hasScanFilter());
            assertFalse(captor.getAllValues().get(i).hasAttributesToGet());
        }
    }

    @Test
    public void testStreamAndScanReturnCompletedFuturesLazilyOnConsumingThread() throws Exception {
        final List<String> requestThreads = new CopyOnWriteArrayList<>();
        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class))).thenAnswer(inv -> {
            requestThreads.add(Thread.currentThread().getName());
            return CompletableFuture.completedFuture(QueryResponse.builder().items(List.of(Map.of("id", AttributeValue.fromS("1")))).build());
        });
        when(mockDynamoDbAsyncClient.scan(any(ScanRequest.class))).thenAnswer(inv -> {
            requestThreads.add(Thread.currentThread().getName());
            return CompletableFuture.completedFuture(ScanResponse.builder().items(List.of(Map.of("id", AttributeValue.fromS("2")))).build());
        });

        final CompletableFuture<Stream<TestEntity>> queryFuture = asyncExecutor.stream(QueryRequest.builder().tableName("TestTable").build(), TestEntity.class);
        final CompletableFuture<Stream<TestEntity>> scanFuture = asyncExecutor.scan(ScanRequest.builder().tableName("TestTable").build(), TestEntity.class);
        assertTrue(queryFuture.isDone() && !queryFuture.isCompletedExceptionally());
        assertTrue(scanFuture.isDone() && !scanFuture.isCompletedExceptionally());
        verify(mockDynamoDbAsyncClient, never()).query(any(QueryRequest.class));
        verify(mockDynamoDbAsyncClient, never()).scan(any(ScanRequest.class));

        final Stream<TestEntity> queryStream = queryFuture.get(5, TimeUnit.SECONDS);
        final Stream<TestEntity> scanStream = scanFuture.get(5, TimeUnit.SECONDS);
        assertTrue(requestThreads.isEmpty(), requestThreads.toString());
        assertEquals(List.of("1"), queryStream.map(TestEntity::getId).toList());
        assertEquals(List.of("2"), scanStream.map(TestEntity::getId).toList());
        assertEquals(List.of(Thread.currentThread().getName(), Thread.currentThread().getName()), requestThreads);
    }

    @Test
    public void testStreamAndScanDeferFirstRequestThrowAndConversionFailuresToTraversal() throws Exception {
        final IllegalStateException thrown = new IllegalStateException("client threw");
        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class))).thenThrow(thrown);
        when(mockDynamoDbAsyncClient.scan(any(ScanRequest.class))).thenThrow(thrown);

        final CompletableFuture<Stream<Map<String, Object>>> queried = asyncExecutor.stream(QueryRequest.builder().tableName(TABLE).build());
        final CompletableFuture<Stream<Map<String, Object>>> scanned = asyncExecutor.scan(ScanRequest.builder().tableName(TABLE).build());
        final Stream<Map<String, Object>> queryStream = queried.get(5, TimeUnit.SECONDS);
        final Stream<Map<String, Object>> scanStream = scanned.get(5, TimeUnit.SECONDS);
        verify(mockDynamoDbAsyncClient, never()).query(any(QueryRequest.class));
        verify(mockDynamoDbAsyncClient, never()).scan(any(ScanRequest.class));
        assertSame(thrown, assertThrows(IllegalStateException.class, queryStream::toList));
        assertSame(thrown, assertThrows(IllegalStateException.class, scanStream::toList));

        final DynamoDbAsyncClient conversionClient = mock(DynamoDbAsyncClient.class);
        final Map<String, AttributeValue> twoCol = Map.of("id", AttributeValue.fromS("a"), "n", AttributeValue.fromN("3"));
        when(conversionClient.query(any(QueryRequest.class)))
                .thenAnswer(inv -> CompletableFuture.completedFuture(QueryResponse.builder().items(List.of(twoCol)).build()));
        when(conversionClient.scan(any(ScanRequest.class)))
                .thenAnswer(inv -> CompletableFuture.completedFuture(ScanResponse.builder().items(List.of(twoCol)).build()));
        final AsyncDynamoDBExecutor conversionExec = new AsyncDynamoDBExecutor(conversionClient);

        final CompletableFuture<Stream<String>> qf = conversionExec.stream(QueryRequest.builder().tableName("TestTable").build(), String.class);
        final CompletableFuture<Stream<Integer>> sf = conversionExec.scan(ScanRequest.builder().tableName("TestTable").build(), Integer.class);
        assertFalse(qf.isCompletedExceptionally());
        assertFalse(sf.isCompletedExceptionally());
        assertTrue(assertThrows(IllegalArgumentException.class, qf.get(5, TimeUnit.SECONDS)::toList).getMessage().startsWith("Column count must be 1"));
        assertTrue(assertThrows(IllegalArgumentException.class, sf.get(5, TimeUnit.SECONDS)::toList).getMessage().startsWith("Column count must be 1"));
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testStreamAndScanPageFailuresInterruptsExhaustedIteratorsAndFirstPageRetry() throws Exception {
        // Error & RuntimeException page failures rethrown unwrapped (first and later pages, untyped and typed).
        final AssertionError firstPageError = new AssertionError("first page failed");
        final AssertionError laterPageError = new AssertionError("later page failed");
        final IllegalStateException runtimeFailure = new IllegalStateException("page failed");
        final Map<String, AttributeValue> lek = Map.of("id", AttributeValue.fromS("1"));
        final QueryRequest queryReq = QueryRequest.builder().tableName("TestTable").build();
        final ScanRequest scanReq = ScanRequest.builder().tableName("TestTable").build();

        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class))).thenReturn(CompletableFuture.failedFuture(firstPageError),
                CompletableFuture.failedFuture(runtimeFailure),
                CompletableFuture.completedFuture(QueryResponse.builder().items(List.of(lek)).lastEvaluatedKey(lek).build()),
                CompletableFuture.failedFuture(laterPageError));
        when(mockDynamoDbAsyncClient.scan(any(ScanRequest.class))).thenReturn(CompletableFuture.failedFuture(firstPageError),
                CompletableFuture.failedFuture(runtimeFailure),
                CompletableFuture.completedFuture(ScanResponse.builder().items(List.of(lek)).lastEvaluatedKey(lek).build()),
                CompletableFuture.failedFuture(laterPageError));

        try (Stream<?> q1 = asyncExecutor.stream(queryReq).join();
             Stream<?> s1 = asyncExecutor.scan(scanReq).join();
             Stream<?> q2 = asyncExecutor.stream(queryReq).join();
             Stream<?> s2 = asyncExecutor.scan(scanReq).join();
             Stream<TestEntity> q3 = asyncExecutor.stream(queryReq, TestEntity.class).join();
             Stream<TestEntity> s3 = asyncExecutor.scan(scanReq, TestEntity.class).join()) {
            assertSame(firstPageError, assertThrows(AssertionError.class, q1.iterator()::hasNext));
            assertSame(firstPageError, assertThrows(AssertionError.class, s1.iterator()::hasNext));
            assertSame(runtimeFailure, assertThrows(IllegalStateException.class, q2.iterator()::hasNext));
            assertSame(runtimeFailure, assertThrows(IllegalStateException.class, s2.iterator()::hasNext));
            assertSame(laterPageError, assertThrows(AssertionError.class, q3::toList));
            assertSame(laterPageError, assertThrows(AssertionError.class, s3::toList));
        }

        // Interrupted awaitPage preserves interrupt status and cancels in-flight future.
        final CompletableFuture<QueryResponse> pendingQuery = new CompletableFuture<>();
        final CompletableFuture<ScanResponse> pendingScan = new CompletableFuture<>();
        final CompletableFuture<ScanResponse> pendingTypedScan = new CompletableFuture<>();
        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class))).thenReturn(pendingQuery);
        when(mockDynamoDbAsyncClient.scan(any(ScanRequest.class))).thenReturn(pendingScan, pendingTypedScan);

        try (Stream<Map<String, Object>> qs = asyncExecutor.stream(queryReq).join()) {
            Thread.currentThread().interrupt();
            assertThrows(RuntimeException.class, qs::toList);
            assertTrue(Thread.currentThread().isInterrupted());
            assertTrue(pendingQuery.isCancelled());
        } finally {
            Thread.interrupted();
        }
        try (Stream<Map<String, Object>> ss = asyncExecutor.scan(scanReq).join()) {
            Thread.currentThread().interrupt();
            assertThrows(RuntimeException.class, ss::toList);
            assertTrue(Thread.currentThread().isInterrupted());
            assertTrue(pendingScan.isCancelled());
        } finally {
            Thread.interrupted();
        }
        try (Stream<Map> typedScan = asyncExecutor.scan(scanReq, Map.class).join()) {
            Thread.currentThread().interrupt();
            assertThrows(RuntimeException.class, typedScan::count);
            assertTrue(Thread.currentThread().isInterrupted());
            assertTrue(pendingTypedScan.isCancelled());
        } finally {
            Thread.interrupted();
        }

        // Exhausted iterators reject next().
        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(QueryResponse.builder().build()));
        when(mockDynamoDbAsyncClient.scan(any(ScanRequest.class))).thenReturn(CompletableFuture.completedFuture(ScanResponse.builder().build()));
        try (Stream<?> query = asyncExecutor.stream(queryReq).join();
             Stream<?> scan = asyncExecutor.scan(scanReq).join()) {
            final Iterator<?> qIter = query.iterator();
            final Iterator<?> sIter = scan.iterator();
            assertFalse(qIter.hasNext());
            assertFalse(sIter.hasNext());
            assertThrows(NoSuchElementException.class, qIter::next);
            assertThrows(NoSuchElementException.class, sIter::next);
        }

        // Null responses produce empty streams.
        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(null));
        when(mockDynamoDbAsyncClient.scan(any(ScanRequest.class))).thenReturn(CompletableFuture.completedFuture(null));
        try (Stream<TestEntity> qs = asyncExecutor.stream(queryReq, TestEntity.class).get();
             Stream<TestEntity> ss = asyncExecutor.scan(scanReq, TestEntity.class).get()) {
            assertTrue(qs.toList().isEmpty());
            assertTrue(ss.toList().isEmpty());
        }

        // Retry after failed first page sends request again.
        final List<Map<String, AttributeValue>> rows = List.of(Map.of("id", AttributeValue.fromS("1")));
        final DynamoDbException throttled = (DynamoDbException) DynamoDbException.builder().message("throttled").build();
        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class))).thenReturn(CompletableFuture.failedFuture(throttled),
                CompletableFuture.completedFuture(QueryResponse.builder().items(rows).build()));
        try (Stream<Map> s = asyncExecutor.stream(queryReq, Map.class).get()) {
            final Iterator<Map> iter = s.iterator();
            assertThrows(RuntimeException.class, iter::hasNext);
            assertTrue(iter.hasNext());
            assertEquals("1", iter.next().get("id"));
            assertFalse(iter.hasNext());
        }
        when(mockDynamoDbAsyncClient.scan(any(ScanRequest.class))).thenReturn(CompletableFuture.failedFuture(throttled),
                CompletableFuture.completedFuture(ScanResponse.builder().items(rows).build()));
        try (Stream<Map> s = asyncExecutor.scan(scanReq, Map.class).get()) {
            final Iterator<Map> iter = s.iterator();
            assertThrows(RuntimeException.class, iter::hasNext);
            assertTrue(iter.hasNext());
            assertEquals("1", iter.next().get("id"));
            assertFalse(iter.hasNext());
        }
    }

    @Test
    public void testUnconstructibleMapRowClassFailsLazilyOnRowConversion() throws Exception {
        final QueryRequest queryRequest = QueryRequest.builder().tableName("TestTable").build();
        final QueryResponse emptyQuery = QueryResponse.builder().items(List.of()).build();
        final QueryResponse oneRow = QueryResponse.builder().items(List.of(Map.of("id", AttributeValue.fromS("1")))).build();
        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(emptyQuery),
                CompletableFuture.completedFuture(oneRow));

        assertTrue(asyncExecutor.list(queryRequest, AbstractRowMap.class).get().isEmpty());
        final ExecutionException asyncFailure = assertThrows(ExecutionException.class, () -> asyncExecutor.list(queryRequest, AbstractRowMap.class).get());
        assertTrue(asyncFailure.getCause() instanceof IllegalArgumentException, String.valueOf(asyncFailure.getCause()));
    }

    // ---- close & closed-client behavior ----

    @Test
    public void testCloseDelegatesAndClosedExecutorFailsFuturesWhileStreamsFailOnConsumption() throws Exception {
        asyncExecutor.close();
        verify(mockDynamoDbAsyncClient, times(1)).close();

        final DynamoDbAsyncClient client = DynamoDbAsyncClient.builder()
                .endpointOverride(URI.create("http://localhost:1"))
                .region(Region.US_EAST_1)
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("dummy", "dummy")))
                .build();
        final AsyncDynamoDBExecutor closed = new AsyncDynamoDBExecutor(client);
        closed.close();

        final Map<String, AttributeValue> key = Map.of("id", AttributeValue.fromS("x"));
        final QueryRequest queryRequest = QueryRequest.builder().tableName(TABLE).build();
        final CompletableFuture<Stream<Map<String, Object>>> streamFuture = closed.stream(queryRequest);
        final CompletableFuture<Stream<Map<String, Object>>> scanFuture = closed.scan(ScanRequest.builder().tableName(TABLE).build());

        assertAll(() -> assertClosedClientFailure(closed.putItem(TABLE, key)), () -> assertClosedClientFailure(closed.getItem(TABLE, key)),
                () -> assertClosedClientFailure(closed.list(queryRequest)), () -> assertClosedClientFailure(closed.query(queryRequest)),
                () -> assertClosedClientFailure(closed.batchWriteItem(Map.of())), () -> {
                    final Stream<Map<String, Object>> stream = streamFuture.get(10, TimeUnit.SECONDS);
                    assertFalse(streamFuture.isCompletedExceptionally());
                    assertThrows(SdkClientException.class, stream::toList);
                }, () -> {
                    final Stream<Map<String, Object>> stream = scanFuture.get(10, TimeUnit.SECONDS);
                    assertFalse(scanFuture.isCompletedExceptionally());
                    assertThrows(SdkClientException.class, stream::toList);
                });
    }

    /**
     * Live check against DynamoDB Local (skipped when it is not running on localhost:8000): an UpdateItem with null or empty
     * attribute updates succeeds and creates a key-only item; a failed condition reaches exceptionally(...) as a
     * CompletionException wrapping ConditionalCheckFailedException; and a call after close() fails through the returned
     * future with an SdkClientException wrapped in a CompletionException.
     */
    @Test
    public void testLiveUpdateItemWithoutUpdatesConditionFailureWrappingAndClosedClient() throws Exception {
        final DynamoDbAsyncClient client = newLocalClient();
        final String table = "AsyncLiveProbe_" + UUID.randomUUID().toString().replace("-", "");

        try {
            try {
                client.listTables().get(3, TimeUnit.SECONDS);
            } catch (final Exception e) {
                Assumptions.abort("DynamoDB Local is not available on localhost:8000: " + e);
            }

            client.createTable(b -> b.tableName(table)
                    .keySchema(KeySchemaElement.builder().attributeName("id").keyType(KeyType.HASH).build())
                    .attributeDefinitions(AttributeDefinition.builder().attributeName("id").attributeType(ScalarAttributeType.S).build())
                    .billingMode(BillingMode.PAY_PER_REQUEST)).get(10, TimeUnit.SECONDS);

            try {
                final AsyncDynamoDBExecutor executor = new AsyncDynamoDBExecutor(client);
                final Map<String, AttributeValue> k1 = Map.of("id", AttributeValue.fromS("k1"));
                final Map<String, AttributeValue> k2 = Map.of("id", AttributeValue.fromS("k2"));

                executor.updateItem(table, k1, null).get(10, TimeUnit.SECONDS);
                executor.updateItem(table, k2, new HashMap<>(), "ALL_NEW").get(10, TimeUnit.SECONDS);

                assertEquals(Map.of("id", "k1"), executor.getItem(table, k1).get(10, TimeUnit.SECONDS));
                assertEquals(Map.of("id", "k2"), executor.getItem(table, k2).get(10, TimeUnit.SECONDS));

                final AtomicReference<Throwable> seen = new AtomicReference<>();
                executor.putItem(PutItemRequest.builder().tableName(table).item(k1).conditionExpression("attribute_not_exists(id)").build())
                        .exceptionally(ex -> {
                            seen.set(ex);
                            return null;
                        })
                        .get(10, TimeUnit.SECONDS);

                assertInstanceOf(CompletionException.class, seen.get());
                assertInstanceOf(ConditionalCheckFailedException.class, seen.get().getCause());
            } finally {
                client.deleteTable(b -> b.tableName(table)).get(10, TimeUnit.SECONDS);
            }
        } finally {
            client.close();
        }

        final AsyncDynamoDBExecutor closed = new AsyncDynamoDBExecutor(newLocalClient());
        closed.close();

        final AtomicReference<Throwable> afterClose = new AtomicReference<>();
        closed.putItem(TABLE, Map.of("id", AttributeValue.fromS("x"))).handle((r, ex) -> {
            afterClose.set(ex);
            return null;
        }).get(10, TimeUnit.SECONDS);

        assertInstanceOf(CompletionException.class, afterClose.get());
        assertInstanceOf(SdkClientException.class, afterClose.get().getCause());
    }

    // ---- Helpers & fixtures ----

    private static DynamoDbAsyncClient newLocalClient() {
        return DynamoDbAsyncClient.builder()
                .endpointOverride(URI.create("http://localhost:8000"))
                .region(Region.US_EAST_1)
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("dummy", "dummy")))
                .build();
    }

    private static void assertFutureFailsWith(final Class<? extends Throwable> causeType, final CompletableFuture<?> future) throws Exception {
        final AtomicReference<Throwable> seen = new AtomicReference<>();
        future.handle((r, ex) -> {
            seen.set(ex);
            return null;
        }).get(5, TimeUnit.SECONDS);

        assertInstanceOf(CompletionException.class, seen.get());
        assertInstanceOf(causeType, seen.get().getCause());
        assertInstanceOf(causeType, assertThrows(ExecutionException.class, () -> future.get(5, TimeUnit.SECONDS)).getCause());
    }

    private static void assertClosedClientFailure(final CompletableFuture<?> future) throws Exception {
        final AtomicReference<Throwable> seen = new AtomicReference<>();
        future.handle((r, ex) -> {
            seen.set(ex);
            return null;
        }).get(10, TimeUnit.SECONDS);

        assertInstanceOf(CompletionException.class, seen.get());
        assertInstanceOf(SdkClientException.class, seen.get().getCause());
    }

    @Table(name = "TestTable")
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

    public static class CountEntity {
        private String id;
        private int count;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public int getCount() {
            return count;
        }

        public void setCount(final int count) {
            this.count = count;
        }
    }

    public static class StringArrayEntity {
        private String id;
        private String[] tags;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String[] getTags() {
            return tags;
        }

        public void setTags(final String[] tags) {
            this.tags = tags;
        }
    }

    public record RecordEntity(@Id String id, int n) {
    }

    public static final class BuilderEntity {
        @Id
        private final String id;
        private final int n;

        private BuilderEntity(final String id, final int n) {
            this.id = id;
            this.n = n;
        }

        public String getId() {
            return id;
        }

        public int getN() {
            return n;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private String id;
            private int n;

            public Builder id(final String id) {
                this.id = id;
                return this;
            }

            public Builder n(final int n) {
                this.n = n;
                return this;
            }

            public BuilderEntity build() {
                return new BuilderEntity(id, n);
            }
        }
    }

    @Entity
    public static class AnnotatedMapRow extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }

    public abstract static class AbstractRowMap extends HashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }
}
