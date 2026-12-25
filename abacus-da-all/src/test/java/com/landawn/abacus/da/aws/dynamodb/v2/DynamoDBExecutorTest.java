/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.aws.dynamodb.v2;

import static com.landawn.abacus.da.AllocationAssertions.assertLinearAllocation;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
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

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.AbstractQueue;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.ArgumentCaptor;

import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.da.TestLogging;
import com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.Filters;
import com.landawn.abacus.logging.LoggerFactory;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.Clazz;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.ImmutableBiMap;
import com.landawn.abacus.util.ImmutableCollection;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.ImmutableMap;
import com.landawn.abacus.util.ImmutableNavigableMap;
import com.landawn.abacus.util.ImmutableNavigableSet;
import com.landawn.abacus.util.ImmutableSet;
import com.landawn.abacus.util.ImmutableSortedMap;
import com.landawn.abacus.util.ImmutableSortedSet;
import com.landawn.abacus.util.MutableBoolean;
import com.landawn.abacus.util.stream.Stream;
import com.landawn.abacus.util.u;

import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeAction;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.AttributeValueUpdate;
import software.amazon.awssdk.services.dynamodb.model.BatchGetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.BatchGetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemResponse;
import software.amazon.awssdk.services.dynamodb.model.Condition;
import software.amazon.awssdk.services.dynamodb.model.DeleteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.DeleteItemResponse;
import software.amazon.awssdk.services.dynamodb.model.DynamoDbException;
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
 * Verifies SDK v2 {@link DynamoDBExecutor} instance operations: construction, bridges, CRUD, batch, query, scan, stream,
 * collection/immutable rows, and lifecycle.
 */
public class DynamoDBExecutorTest extends DynamoDBExecutorTestSupport {

    // ---- Construction, client accessor & async bridge ----

    @Test
    public void testConstructorAndClientAccessors() {
        assertThrows(IllegalArgumentException.class, () -> new DynamoDBExecutor(null));

        final DynamoDbClient client = executor.dynamoDBClient();
        assertSame(mockDynamoDbClient, client);

        final DynamoDbAsyncClient asyncClient = mock(DynamoDbAsyncClient.class);
        assertSame(asyncClient, executor.async(asyncClient).dynamoDBAsyncClient());

        final IllegalArgumentException nullAsync = assertThrows(IllegalArgumentException.class, () -> executor.async(null));
        assertTrue(nullAsync.getMessage().contains("dynamoDBAsyncClient"), nullAsync.getMessage());
    }

    // ---- getItem ----

    @Test
    public void testGetItemOverloads() {
        final Map<String, AttributeValue> key = Map.of("id", AttributeValue.fromS("123"));
        final GetItemResponse response = GetItemResponse.builder()
                .item(Map.of("id", AttributeValue.fromS("123"), "name", AttributeValue.fromS("test")))
                .build();
        final GetItemRequest request = GetItemRequest.builder().tableName("TestTable").key(key).build();
        when(mockDynamoDbClient.getItem(any(GetItemRequest.class))).thenReturn(response);

        final Map<String, Object> byKey = executor.getItem("TestTable", key);
        assertEquals("123", byKey.get("id"));
        assertEquals("test", byKey.get("name"));

        final Map<String, Object> byConsistentRead = executor.getItem("TestTable", key, Boolean.TRUE);
        assertEquals("123", byConsistentRead.get("id"));

        final Map<String, Object> byRequest = executor.getItem(request);
        assertEquals("123", byRequest.get("id"));
        assertEquals("test", byRequest.get("name"));

        final TestEntity entityByKey = executor.getItem("TestTable", key, TestEntity.class);
        assertEquals("123", entityByKey.getId());
        assertEquals("test", entityByKey.getName());

        final TestEntity entityByConsistentRead = executor.getItem("TestTable", key, true, TestEntity.class);
        assertEquals("123", entityByConsistentRead.getId());

        final TestEntity entityByRequest = executor.getItem(request, TestEntity.class);
        assertEquals("123", entityByRequest.getId());
        assertEquals("test", entityByRequest.getName());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testGetItemRequestRowTargetShapes() {
        final GetItemRequest req = GetItemRequest.builder().tableName("T").key(Map.of("id", AttributeValue.fromS("1"))).build();

        final Map<String, AttributeValue> twoCol = new LinkedHashMap<>();
        twoCol.put("a", AttributeValue.fromS("x"));
        twoCol.put("b", AttributeValue.fromS("y"));
        when(mockDynamoDbClient.getItem(any(GetItemRequest.class))).thenReturn(GetItemResponse.builder().item(twoCol).build());

        assertEquals(2, executor.<List<?>> getItem(req, (Class<List<?>>) (Class<?>) List.class).size());
        assertEquals("x", executor.<Map<?, ?>> getItem(req, (Class<Map<?, ?>>) (Class<?>) Map.class).get("a"));
        assertEquals(2, executor.getItem(req, Object[].class).length);
        assertThrows(IllegalArgumentException.class, () -> executor.getItem(req, String.class));

        when(mockDynamoDbClient.getItem(any(GetItemRequest.class)))
                .thenReturn(GetItemResponse.builder().item(Map.of("v", AttributeValue.fromS("hello"))).build());
        assertEquals("hello", executor.getItem(req, String.class));

        final Map<String, AttributeValue> bufItem = Map.of("buf", AttributeValue.fromB(SdkBytes.fromByteArray(new byte[] { 4, 5 })));
        when(mockDynamoDbClient.getItem(any(GetItemRequest.class))).thenReturn(GetItemResponse.builder().item(bufItem).build());
        final ByteBuffer buf = executor.getItem(req, ByteBuffer.class);
        assertEquals(0, buf.position());
        assertEquals(2, buf.remaining());
        assertEquals(4, buf.get(0));
        assertEquals(5, buf.get(1));
    }

    @Test
    public void testGetItemNumericAttributesDecodeAsStringsAndConvertForTypedTargets() {
        final Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("count", AttributeValue.fromN("30"));
        item.put("price", AttributeValue.fromN("1.50"));
        item.put("ids", AttributeValue.fromNs(List.of("7", "8")));

        final Map<String, Object> map = DynamoDBExecutor.toMap(item);
        assertEquals("30", map.get("count"));
        assertEquals("1.50", map.get("price"));
        assertEquals(List.of("7", "8"), map.get("ids"));

        when(mockDynamoDbClient.getItem(any(GetItemRequest.class)))
                .thenReturn(GetItemResponse.builder().item(Map.of("count", AttributeValue.fromN("30"))).build());
        final GetItemRequest request = GetItemRequest.builder().tableName("TestTable").key(DynamoDBExecutor.asKey("id", "1")).build();
        assertEquals(Long.valueOf(30L), executor.getItem(request, Long.class));
        assertEquals(new BigDecimal("30"), executor.getItem(request, BigDecimal.class));
        assertEquals("30", executor.getItem(request, String.class));

        final TypedCollectionEntity entity = DynamoDBExecutor
                .toEntity(Map.of("id", AttributeValue.fromS("1"), "tags", AttributeValue.fromNs(List.of("7", "8"))), TypedCollectionEntity.class);
        assertTrue(entity.getTags().containsAll(List.of(7L, 8L)), "expected typed elements, got " + entity.getTags());
    }

    @Test
    public void testGetItemMissingAndNullResponsesYieldTargetDefaults() {
        final Map<String, AttributeValue> key = DynamoDBExecutor.asKey("id", "missing");
        final GetItemRequest request = GetItemRequest.builder().tableName("TestTable").key(key).build();

        // Empty GetItemResponse
        when(mockDynamoDbClient.getItem(any(GetItemRequest.class))).thenReturn(GetItemResponse.builder().build());
        assertAll(() -> assertNull(executor.getItem("TestTable", key)), () -> assertNull(executor.getItem("TestTable", key, TestEntity.class)),
                () -> assertNull(executor.getItem("TestTable", key, false, TestEntity.class)),
                () -> assertNull(executor.getItem("TestTable", key, Integer.class)), () -> assertNull(executor.getItem(request, TestEntity.class)),
                () -> assertEquals(0, (int) executor.getItem("TestTable", key, int.class)), () -> assertEquals(0, (int) executor.getItem(request, int.class)),
                () -> assertEquals(false, executor.getItem("TestTable", key, true, boolean.class)),
                () -> assertEquals(Optional.empty(), executor.getItem("TestTable", key, Optional.class)),
                () -> assertEquals(OptionalInt.empty(), executor.getItem("TestTable", key, true, OptionalInt.class)),
                () -> assertFalse(executor.getItem("TestTable", key, u.Optional.class).isPresent()),
                () -> assertFalse(executor.getItem(request, u.Nullable.class).isPresent()), () -> assertNull(executor.getItem(request, Holder.class).value()));

        // Null client response
        when(mockDynamoDbClient.getItem(any(GetItemRequest.class))).thenReturn(null);
        assertAll(() -> assertNull(executor.getItem("TestTable", key)), () -> assertNull(executor.getItem("TestTable", key, TestEntity.class)),
                () -> assertNull(executor.getItem(request, TestEntity.class)), () -> assertEquals(0, (int) executor.getItem("TestTable", key, int.class)));
    }

    @Test
    public void testGetItemNullArgumentsThrowEagerly() {
        final GetItemRequest req = GetItemRequest.builder().tableName("T").key(Map.of("id", AttributeValue.fromS("1"))).build();

        assertThrows(IllegalArgumentException.class, () -> executor.getItem((GetItemRequest) null));
        assertThrows(IllegalArgumentException.class, () -> executor.getItem((GetItemRequest) null, TestEntity.class));
        assertThrows(IllegalArgumentException.class, () -> executor.getItem(req, null));
        verifyNoInteractions(mockDynamoDbClient);
    }

    // ---- batchGetItem ----

    @Test
    public void testBatchGetItemOverloadsAndEmptyResponses() {
        final Map<String, KeysAndAttributes> requestItems = Map.of("TestTable",
                KeysAndAttributes.builder().keys(List.of(Map.of("id", AttributeValue.fromS("1")))).build());
        final BatchGetItemRequest request = BatchGetItemRequest.builder().requestItems(requestItems).build();
        final BatchGetItemResponse populated = BatchGetItemResponse.builder()
                .responses(Map.of("TestTable", List.of(Map.of("id", AttributeValue.fromS("1")))))
                .build();
        when(mockDynamoDbClient.batchGetItem(any(BatchGetItemRequest.class))).thenReturn(populated);

        assertEquals(1, executor.batchGetItem(requestItems).get("TestTable").size());
        assertEquals(1, executor.batchGetItem(requestItems, "TOTAL").get("TestTable").size());
        assertEquals(1, executor.batchGetItem(request).get("TestTable").size());
        assertEquals("1", executor.batchGetItem(requestItems, TestEntity.class).get("TestTable").get(0).getId());
        assertEquals("1", executor.batchGetItem(requestItems, "TOTAL", TestEntity.class).get("TestTable").get(0).getId());
        assertEquals("1", executor.batchGetItem(request, TestEntity.class).get("TestTable").get(0).getId());

        when(mockDynamoDbClient.batchGetItem(any(BatchGetItemRequest.class))).thenReturn(BatchGetItemResponse.builder().build());
        assertEquals(Map.of(), executor.batchGetItem(requestItems, TestEntity.class));

        when(mockDynamoDbClient.batchGetItem(any(BatchGetItemRequest.class))).thenReturn(null);
        assertEquals(Map.of(), executor.batchGetItem(requestItems, TestEntity.class));
        assertEquals(Map.of(), executor.batchGetItem(request));
    }

    @Test
    public void testBatchGetItemNullArgumentsThrowEagerly() {
        final BatchGetItemRequest req = BatchGetItemRequest.builder().build();
        assertThrows(IllegalArgumentException.class, () -> executor.batchGetItem((BatchGetItemRequest) null, Map.class));
        assertThrows(IllegalArgumentException.class, () -> executor.batchGetItem(req, (Class<?>) null));
        verify(mockDynamoDbClient, never()).batchGetItem(any(BatchGetItemRequest.class));
    }

    // ---- putItem, batchWriteItem, updateItem, deleteItem ----

    @Test
    public void testPutItemOverloadsAndReturnValues() {
        final PutItemResponse response = PutItemResponse.builder().build();
        when(mockDynamoDbClient.putItem(any(PutItemRequest.class))).thenReturn(response);

        final Map<String, AttributeValue> item = DynamoDBExecutor.toItem(Map.of("id", "a", "firstName", "Ada"));
        assertSame(response, executor.putItem("people", item));
        assertSame(response, executor.putItem("people", item, "ALL_OLD"));

        final PutItemRequest explicitRequest = PutItemRequest.builder().tableName("TestTable").item(Map.of("id", AttributeValue.fromS("1"))).build();
        assertSame(response, executor.putItem(explicitRequest));

        final ArgumentCaptor<PutItemRequest> requests = ArgumentCaptor.forClass(PutItemRequest.class);
        verify(mockDynamoDbClient, times(3)).putItem(requests.capture());
        assertEquals("people", requests.getAllValues().get(0).tableName());
        assertEquals(item, requests.getAllValues().get(0).item());
        assertEquals("ALL_OLD", requests.getAllValues().get(1).returnValuesAsString());
        assertSame(explicitRequest, requests.getAllValues().get(2));
    }

    @Test
    public void testBatchWriteItemMapDelegatesToRequest() {
        final BatchWriteItemResponse expected = BatchWriteItemResponse.builder().build();
        when(mockDynamoDbClient.batchWriteItem(any(BatchWriteItemRequest.class))).thenReturn(expected);

        final Map<String, List<WriteRequest>> items = Map.of("TestTable",
                List.of(WriteRequest.builder().putRequest(PutRequest.builder().item(DynamoDBExecutor.asItem("id", "1")).build()).build()));
        assertSame(expected, executor.batchWriteItem(items));

        final ArgumentCaptor<BatchWriteItemRequest> captor = ArgumentCaptor.forClass(BatchWriteItemRequest.class);
        verify(mockDynamoDbClient).batchWriteItem(captor.capture());
        assertEquals(items, captor.getValue().requestItems());
    }

    @Test
    public void testUpdateItemOverloadsAndNullOrEmptyAttributeUpdates() {
        final UpdateItemResponse response = UpdateItemResponse.builder().build();
        when(mockDynamoDbClient.updateItem(any(UpdateItemRequest.class))).thenReturn(response);

        final Map<String, AttributeValue> key = DynamoDBExecutor.asKey("pk", "a");
        final Map<String, AttributeValueUpdate> updates = Map.of("name",
                AttributeValueUpdate.builder().value(AttributeValue.fromS("updated")).action(AttributeAction.PUT).build());
        final UpdateItemRequest explicitRequest = UpdateItemRequest.builder().tableName("TestTable").key(key).build();

        assertSame(response, executor.updateItem("TestTable", key, updates));
        assertSame(response, executor.updateItem("TestTable", key, updates, "ALL_NEW"));
        assertSame(response, executor.updateItem(explicitRequest));
        assertSame(response, executor.updateItem("T", key, null));
        assertSame(response, executor.updateItem("T", key, new HashMap<>(), "ALL_NEW"));

        final ArgumentCaptor<UpdateItemRequest> captor = ArgumentCaptor.forClass(UpdateItemRequest.class);
        verify(mockDynamoDbClient, times(5)).updateItem(captor.capture());

        final UpdateItemRequest nullUpdates = captor.getAllValues().get(3);
        assertEquals("T", nullUpdates.tableName());
        assertEquals(key, nullUpdates.key());
        assertFalse(nullUpdates.hasAttributeUpdates());
        assertNull(nullUpdates.updateExpression());

        final UpdateItemRequest emptyUpdates = captor.getAllValues().get(4);
        assertEquals(0, emptyUpdates.attributeUpdates().size());
        assertEquals("ALL_NEW", emptyUpdates.returnValuesAsString());
    }

    @Test
    public void testDeleteItemOverloads() {
        final DeleteItemResponse response = DeleteItemResponse.builder().build();
        when(mockDynamoDbClient.deleteItem(any(DeleteItemRequest.class))).thenReturn(response);

        final Map<String, AttributeValue> key = Map.of("id", AttributeValue.fromS("123"));
        final DeleteItemRequest request = DeleteItemRequest.builder().tableName("TestTable").key(key).build();

        assertSame(response, executor.deleteItem("TestTable", key));
        assertSame(response, executor.deleteItem("TestTable", key, "ALL_OLD"));
        assertSame(response, executor.deleteItem(request));
    }

    @Test
    public void testNullMutationRequestObjectsThrowEagerly() {
        assertThrows(IllegalArgumentException.class, () -> executor.putItem((PutItemRequest) null));
        assertThrows(IllegalArgumentException.class, () -> executor.batchWriteItem((BatchWriteItemRequest) null));
        assertThrows(IllegalArgumentException.class, () -> executor.updateItem((UpdateItemRequest) null));
        assertThrows(IllegalArgumentException.class, () -> executor.deleteItem((DeleteItemRequest) null));
        verifyNoInteractions(mockDynamoDbClient);
    }

    @Test
    public void testItemOperationsLogWhenDebugIsEnabled() throws Exception {
        final GetItemResponse getResponse = GetItemResponse.builder().build();
        final PutItemResponse putResponse = PutItemResponse.builder().build();
        final UpdateItemResponse updateResponse = UpdateItemResponse.builder().build();
        final DeleteItemResponse deleteResponse = DeleteItemResponse.builder().build();
        final Map<String, AttributeValue> key = DynamoDBExecutor.asKey("id", "1");
        final Map<String, AttributeValue> item = DynamoDBExecutor.asItem("id", "1");
        final Map<String, AttributeValueUpdate> updates = Map.of("name", AttributeValueUpdate.builder().value(AttributeValue.fromS("Ada")).build());

        when(mockDynamoDbClient.getItem(any(GetItemRequest.class))).thenReturn(getResponse);
        when(mockDynamoDbClient.putItem(any(PutItemRequest.class))).thenReturn(putResponse);
        when(mockDynamoDbClient.updateItem(any(UpdateItemRequest.class))).thenReturn(updateResponse);
        when(mockDynamoDbClient.deleteItem(any(DeleteItemRequest.class))).thenReturn(deleteResponse);

        try (AutoCloseable ignored = TestLogging.enableDebug(DynamoDBExecutor.class)) {
            assertTrue(LoggerFactory.getLogger(DynamoDBExecutor.class).isDebugEnabled());
            assertNull(executor.getItem("Users", key));
            assertSame(putResponse, executor.putItem("Users", item));
            assertSame(updateResponse, executor.updateItem("Users", key, updates));
            assertSame(deleteResponse, executor.deleteItem("Users", key));
        }

        verify(mockDynamoDbClient).getItem(any(GetItemRequest.class));
        verify(mockDynamoDbClient).putItem(any(PutItemRequest.class));
        verify(mockDynamoDbClient).updateItem(any(UpdateItemRequest.class));
        verify(mockDynamoDbClient).deleteItem(any(DeleteItemRequest.class));
    }

    // ---- list & query ----

    @Test
    public void testListBasicAndMultiPageIncludingItemlessPages() {
        final QueryRequest req = QueryRequest.builder().tableName("TestTable").build();
        when(mockDynamoDbClient.query(req)).thenReturn(QueryResponse.builder().items(List.of(Map.of("id", AttributeValue.fromS("123")))).build());
        assertEquals(1, executor.list(req).size());

        final QueryResponse page1 = QueryResponse.builder()
                .items(List.of(Map.of("id", AttributeValue.fromS("1")), Map.of("id", AttributeValue.fromS("2"))))
                .lastEvaluatedKey(Map.of("id", AttributeValue.fromS("2")))
                .build();
        final QueryResponse page2 = QueryResponse.builder().lastEvaluatedKey(Map.of("id", AttributeValue.fromS("2b"))).build();
        final QueryResponse page3 = QueryResponse.builder().items(List.of()).lastEvaluatedKey(Map.of("id", AttributeValue.fromS("2c"))).build();
        final QueryResponse page4 = QueryResponse.builder().items(List.of(Map.of("id", AttributeValue.fromS("3")))).build();

        when(mockDynamoDbClient.query(any(QueryRequest.class))).thenReturn(page1, page2, page3, page4);
        final List<TestEntity> entities = executor.list(req, TestEntity.class);
        final ArgumentCaptor<QueryRequest> captor = ArgumentCaptor.forClass(QueryRequest.class);
        verify(mockDynamoDbClient, times(5)).query(captor.capture());

        assertAll(() -> assertEquals(List.of("1", "2", "3"), entities.stream().map(TestEntity::getId).toList()),
                () -> assertDoesNotThrow(() -> entities.add(new TestEntity())), () -> assertNull(captor.getAllValues().get(1).exclusiveStartKey().get("id")),
                () -> assertEquals("2", captor.getAllValues().get(2).exclusiveStartKey().get("id").s()),
                () -> assertEquals("2b", captor.getAllValues().get(3).exclusiveStartKey().get("id").s()),
                () -> assertEquals("2c", captor.getAllValues().get(4).exclusiveStartKey().get("id").s()));

        when(mockDynamoDbClient.query(any(QueryRequest.class))).thenReturn(page1, page2, page3, page4);
        assertEquals(List.of("1", "2", "3"), executor.list(req, String.class));
    }

    @Test
    public void testListNullResponseAndNullLaterPageEndPaginationCleanly() {
        final QueryRequest req = QueryRequest.builder().tableName("TestTable").build();
        when(mockDynamoDbClient.query(any(QueryRequest.class))).thenReturn(null);

        final List<TestEntity> emptyResult = executor.list(req, TestEntity.class);
        assertTrue(emptyResult.isEmpty());
        assertDoesNotThrow(() -> emptyResult.add(new TestEntity()));
        verify(mockDynamoDbClient, times(1)).query(any(QueryRequest.class));

        final QueryResponse page1 = QueryResponse.builder()
                .items(List.of(Map.of("id", AttributeValue.fromS("1")), Map.of("id", AttributeValue.fromS("2"))))
                .lastEvaluatedKey(Map.of("id", AttributeValue.fromS("2")))
                .build();
        when(mockDynamoDbClient.query(any(QueryRequest.class))).thenReturn(page1, (QueryResponse) null);

        final List<TestEntity> partial = executor.list(req, TestEntity.class);
        assertEquals(List.of("1", "2"), partial.stream().map(TestEntity::getId).toList());
        final ArgumentCaptor<QueryRequest> captor = ArgumentCaptor.forClass(QueryRequest.class);
        verify(mockDynamoDbClient, times(3)).query(captor.capture());
        assertTrue(captor.getAllValues().get(1).exclusiveStartKey().isEmpty());
        assertEquals("2", captor.getAllValues().get(2).exclusiveStartKey().get("id").s());
    }

    @Test
    public void testQueryPaginationImmutableItemsAndNullPages() {
        final QueryRequest req = QueryRequest.builder().tableName("TestTable").build();
        final QueryResponse page1 = QueryResponse.builder()
                .items(List.of(Map.of("id", AttributeValue.fromS("a"))))
                .lastEvaluatedKey(Map.of("id", AttributeValue.fromS("a")))
                .build();
        final QueryResponse page2 = QueryResponse.builder()
                .items(List.of(Map.of("id", AttributeValue.fromS("b")), Map.of("id", AttributeValue.fromS("c"))))
                .build();

        when(mockDynamoDbClient.query(any(QueryRequest.class))).thenReturn(page1, page2);
        assertEquals(3, executor.query(req).size());

        when(mockDynamoDbClient.query(any(QueryRequest.class))).thenReturn(page1, page2);
        assertEquals(3, executor.query(req, Map.class).size());

        when(mockDynamoDbClient.query(any(QueryRequest.class))).thenReturn(page2);
        assertEquals(2, executor.query(req, Clazz.PROPS_MAP).size());

        when(mockDynamoDbClient.query(any(QueryRequest.class))).thenReturn(null);
        assertTrue(executor.query(req, Map.class).isEmpty());

        when(mockDynamoDbClient.query(any(QueryRequest.class))).thenReturn(page1, (QueryResponse) null);
        final Dataset partial = executor.query(req, Map.class);
        assertEquals(1, partial.size());
        assertEquals("a", partial.get(0, partial.getColumnIndex("id")));

        when(mockDynamoDbClient.query(any(QueryRequest.class))).thenReturn(QueryResponse.builder().build());
        final Dataset emptyBean = executor.query(req, TestEntity.class);
        assertEquals(0, emptyBean.size());
        assertTrue(emptyBean.columnNames().isEmpty());
        assertThrows(IllegalArgumentException.class, () -> emptyBean.getColumn("name"));
    }

    @Test
    public void testQueryRejectsNullArgumentsAndUnsupportedRowTypesBeforeAnyRequest() {
        final QueryRequest req = QueryRequest.builder().tableName("TestTable").build();
        final List<Class<?>> unsupported = List.of(String.class, Integer.class, int.class, Object.class, Object[].class, String[].class, List.class, Set.class,
                Optional.class, Holder.class, MutableBoolean.class);
        final List<Executable> checks = new ArrayList<>();

        for (final Class<?> rowType : unsupported) {
            checks.add(() -> {
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> executor.query(req, rowType), rowType.getName());
                assertTrue(e.getMessage().startsWith("Unsupported row type: " + ClassUtil.getCanonicalClassName(rowType)), e.getMessage());
            });
        }

        checks.add(() -> assertThrows(IllegalArgumentException.class, () -> executor.query((QueryRequest) null)));
        checks.add(() -> assertThrows(IllegalArgumentException.class, () -> executor.query(null, TestEntity.class)));
        checks.add(() -> assertThrows(IllegalArgumentException.class, () -> executor.query(req, (Class<?>) null)));

        assertAll(checks);
        verifyNoInteractions(mockDynamoDbClient);

        final Map<String, AttributeValue> twoCol = new LinkedHashMap<>();
        twoCol.put("id", AttributeValue.fromS("1"));
        twoCol.put("name", AttributeValue.fromS("n"));
        final QueryResponse oneItem = QueryResponse.builder().items(List.of(twoCol)).build();
        when(mockDynamoDbClient.query(any(QueryRequest.class))).thenReturn(oneItem);

        assertAll(() -> assertEquals(List.of("id", "name"), executor.query(req, Map.class).columnNames()),
                () -> assertEquals(1, executor.query(req, AnnotatedMapRow.class).size()),
                () -> assertEquals("n", executor.query(req, TestEntity.class).toList(TestEntity.class).get(0).getName()),
                () -> assertEquals(1, executor.list(req, Object[].class).size()));
        verify(mockDynamoDbClient, times(4)).query(any(QueryRequest.class));
    }

    // ---- stream & scan ----

    @Test
    public void testStreamAndScanOverloads() {
        final QueryRequest queryReq = QueryRequest.builder().tableName("TestTable").build();
        final ScanRequest scanReq = ScanRequest.builder().tableName("TestTable").build();
        final QueryResponse queryRes = QueryResponse.builder().items(List.of(Map.of("id", AttributeValue.fromS("1")))).build();
        final ScanResponse scanRes = ScanResponse.builder().items(List.of(Map.of("id", AttributeValue.fromS("1")))).build();
        when(mockDynamoDbClient.query(any(QueryRequest.class))).thenReturn(queryRes);
        when(mockDynamoDbClient.scan(any(ScanRequest.class))).thenReturn(scanRes);

        final Map<String, Condition> filter = Filters.eq("status", "active");
        assertAll(() -> assertEquals(1, executor.stream(queryReq).count()), () -> assertEquals(1, executor.stream(queryReq, TestEntity.class).count()),
                () -> assertEquals(1, executor.scan("TestTable", List.of("id", "name")).count()),
                () -> assertEquals(1, executor.scan("TestTable", filter).count()),
                () -> assertEquals(1, executor.scan("TestTable", List.of("id"), filter).count()), () -> assertEquals(1, executor.scan(scanReq).count()),
                () -> assertEquals(1, executor.scan("TestTable", List.of("id"), TestEntity.class).count()),
                () -> assertEquals(1, executor.scan("TestTable", filter, TestEntity.class).count()),
                () -> assertEquals(1, executor.scan("TestTable", List.of("id"), filter, TestEntity.class).count()),
                () -> assertEquals(1, executor.scan(scanReq, TestEntity.class).count()));
    }

    @Test
    public void testScanEmptyAttributesToGetOmitsLegacyProjection() {
        when(mockDynamoDbClient.scan(any(ScanRequest.class))).thenReturn(ScanResponse.builder().items(List.of()).build());

        assertEquals(0, executor.scan("TestTable", List.of()).count());

        final ArgumentCaptor<ScanRequest> requestCaptor = ArgumentCaptor.forClass(ScanRequest.class);
        verify(mockDynamoDbClient).scan(requestCaptor.capture());
        assertFalse(requestCaptor.getValue().hasAttributesToGet());
    }

    @Test
    public void testStreamAndScanSkipEmptyIntermediatePagesAndContinueFromExclusiveStartKey() {
        final Map<String, AttributeValue> startKey = Map.of("id", AttributeValue.fromS("0"));
        final QueryRequest queryReq = QueryRequest.builder().tableName("TestTable").limit(1).exclusiveStartKey(startKey).build();
        final ScanRequest scanReq = ScanRequest.builder().tableName("TestTable").limit(1).exclusiveStartKey(startKey).build();

        final QueryResponse emptyQueryPage = QueryResponse.builder().items(List.of()).lastEvaluatedKey(Map.of("id", AttributeValue.fromS("k1"))).build();
        final QueryResponse dataQueryPage = QueryResponse.builder()
                .items(List.of(Map.of("id", AttributeValue.fromS("1")), Map.of("id", AttributeValue.fromS("2"))))
                .build();
        when(mockDynamoDbClient.query(any(QueryRequest.class))).thenReturn(emptyQueryPage, dataQueryPage);
        assertEquals(2, executor.stream(QueryRequest.builder().tableName("TestTable").build()).count());

        final ScanResponse emptyScanPage = ScanResponse.builder().items(List.of()).lastEvaluatedKey(Map.of("id", AttributeValue.fromS("k1"))).build();
        final ScanResponse dataScanPage = ScanResponse.builder()
                .items(List.of(Map.of("id", AttributeValue.fromS("1")), Map.of("id", AttributeValue.fromS("2")), Map.of("id", AttributeValue.fromS("3"))))
                .build();
        when(mockDynamoDbClient.scan(any(ScanRequest.class))).thenReturn(emptyScanPage, dataScanPage);
        assertEquals(3, executor.scan(ScanRequest.builder().tableName("TestTable").build()).count());

        final QueryResponse qp1 = QueryResponse.builder()
                .items(List.of(Map.of("id", AttributeValue.fromS("1"))))
                .lastEvaluatedKey(Map.of("id", AttributeValue.fromS("1")))
                .build();
        final QueryResponse qp2 = QueryResponse.builder().items(List.of(Map.of("id", AttributeValue.fromS("2")))).build();
        final ScanResponse sp1 = ScanResponse.builder()
                .items(List.of(Map.of("id", AttributeValue.fromS("1"))))
                .lastEvaluatedKey(Map.of("id", AttributeValue.fromS("1")))
                .build();
        final ScanResponse sp2 = ScanResponse.builder().items(List.of(Map.of("id", AttributeValue.fromS("2")))).build();

        when(mockDynamoDbClient.query(any(QueryRequest.class))).thenReturn(qp1, qp2);
        final List<String> listed = executor.list(queryReq, String.class);
        when(mockDynamoDbClient.query(any(QueryRequest.class))).thenReturn(qp1, qp2);
        final List<String> streamed = executor.stream(queryReq, String.class).toList();
        when(mockDynamoDbClient.scan(any(ScanRequest.class))).thenReturn(sp1, sp2);
        final List<String> scanned = executor.scan(scanReq, String.class).toList();

        assertEquals(List.of("1"), listed);
        assertEquals(List.of("1", "2"), streamed);
        assertEquals(List.of("1", "2"), scanned);
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testStreamAndScanNullResponsesExhaustedIteratorsAndFirstPageRetry() {
        when(mockDynamoDbClient.query(any(QueryRequest.class))).thenReturn(null);
        when(mockDynamoDbClient.scan(any(ScanRequest.class))).thenReturn(null);
        try (Stream<TestEntity> qs = executor.stream(QueryRequest.builder().tableName("TestTable").build(), TestEntity.class);
             Stream<TestEntity> ss = executor.scan(ScanRequest.builder().tableName("TestTable").build(), TestEntity.class)) {
            assertTrue(qs.toList().isEmpty());
            assertTrue(ss.toList().isEmpty());
        }

        when(mockDynamoDbClient.query(any(QueryRequest.class))).thenReturn(QueryResponse.builder().build());
        when(mockDynamoDbClient.scan(any(ScanRequest.class))).thenReturn(ScanResponse.builder().build());
        try (Stream<?> query = executor.stream(QueryRequest.builder().tableName("Users").build());
             Stream<?> scan = executor.scan(ScanRequest.builder().tableName("Users").build())) {
            final Iterator<?> queryRows = query.iterator();
            final Iterator<?> scanRows = scan.iterator();
            assertFalse(queryRows.hasNext());
            assertFalse(scanRows.hasNext());
            assertThrows(NoSuchElementException.class, queryRows::next);
            assertThrows(NoSuchElementException.class, scanRows::next);
        }

        final List<Map<String, AttributeValue>> rows = List.of(Map.of("id", AttributeValue.fromS("1")));
        final DynamoDbException throttled = (DynamoDbException) DynamoDbException.builder().message("throttled").build();
        when(mockDynamoDbClient.query(any(QueryRequest.class))).thenThrow(throttled).thenReturn(QueryResponse.builder().items(rows).build());
        try (Stream<Map> s = executor.stream(QueryRequest.builder().tableName("TestTable").build(), Map.class)) {
            final Iterator<Map> iter = s.iterator();
            assertThrows(DynamoDbException.class, iter::hasNext);
            assertTrue(iter.hasNext());
            assertEquals("1", iter.next().get("id"));
            assertFalse(iter.hasNext());
        }

        when(mockDynamoDbClient.scan(any(ScanRequest.class))).thenThrow(throttled).thenReturn(ScanResponse.builder().items(rows).build());
        try (Stream<Map> s = executor.scan(ScanRequest.builder().tableName("TestTable").build(), Map.class)) {
            final Iterator<Map> iter = s.iterator();
            assertThrows(DynamoDbException.class, iter::hasNext);
            assertTrue(iter.hasNext());
            assertEquals("1", iter.next().get("id"));
            assertFalse(iter.hasNext());
        }
    }

    @Test
    public void testUnconstructibleMapRowClassFailsLazilyOnRowConversion() {
        final QueryRequest queryRequest = QueryRequest.builder().tableName("TestTable").build();
        final ScanRequest scanRequest = ScanRequest.builder().tableName("TestTable").build();
        final QueryResponse emptyQuery = QueryResponse.builder().items(List.of()).build();
        final QueryResponse oneRow = QueryResponse.builder().items(List.of(Map.of("id", AttributeValue.fromS("1")))).build();

        when(mockDynamoDbClient.query(any(QueryRequest.class))).thenReturn(emptyQuery);
        when(mockDynamoDbClient.scan(any(ScanRequest.class))).thenReturn(ScanResponse.builder().items(List.of()).build());

        assertTrue(executor.list(queryRequest, AbstractRowMap.class).isEmpty());
        try (Stream<AbstractRowMap> s = executor.stream(queryRequest, AbstractRowMap.class)) {
            assertTrue(s.toList().isEmpty());
        }
        try (Stream<AbstractRowMap> s = executor.scan(scanRequest, AbstractRowMap.class)) {
            assertTrue(s.toList().isEmpty());
        }

        when(mockDynamoDbClient.query(any(QueryRequest.class))).thenReturn(oneRow);
        assertThrows(IllegalArgumentException.class, () -> executor.list(queryRequest, AbstractRowMap.class));
        try (Stream<AbstractRowMap> s = executor.stream(queryRequest, AbstractRowMap.class)) {
            assertThrows(IllegalArgumentException.class, s::toList);
        }
    }

    @Test
    public void testStreamAndScanNullArgsThrowEagerly() {
        final QueryRequest queryRequest = QueryRequest.builder().tableName("TestTable").build();
        final ScanRequest scanRequest = ScanRequest.builder().tableName("TestTable").build();

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> executor.stream((QueryRequest) null, Map.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.stream(queryRequest, (Class<?>) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.scan((ScanRequest) null, Map.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.scan(scanRequest, (Class<?>) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.scan((String) null, List.of("id"))),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.scan((String) null, Map.<String, Condition> of())),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.scan((String) null, List.of("id"), Map.<String, Condition> of())),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.scan((String) null, List.of("id"), Map.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.scan((String) null, Map.<String, Condition> of(), Map.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.scan((String) null, List.of("id"), Map.<String, Condition> of(), Map.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.scan("TestTable", List.of("id"), (Class<?>) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.scan("TestTable", Map.<String, Condition> of(), (Class<?>) null)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> executor.scan("TestTable", List.of("id"), Map.<String, Condition> of(), (Class<?>) null)));
        verifyNoInteractions(mockDynamoDbClient);
    }

    // ---- Collection & immutable row types ----

    @Test
    public void testCollectionRowTypesPreserveOrderBinaryValuesAndRejectQueueNulls() {
        final Map<String, AttributeValue> item = syntheticRow(3);
        item.put("column1", AttributeValue.fromN("2"));
        final GetItemRequest request = GetItemRequest.builder().tableName("test").build();
        when(mockDynamoDbClient.getItem(request)).thenReturn(GetItemResponse.builder().item(item).build());

        final ArrayBlockingQueue<?> queue = executor.getItem(request, ArrayBlockingQueue.class);
        assertEquals(List.of("value", "2", "value"), new ArrayList<>(queue));
        assertEquals(0, queue.remainingCapacity());
        assertEquals(List.of("value", "2", "value"), new ArrayList<>(DynamoDBExecutor.toList(List.of(item), ArrayBlockingQueue.class).getFirst()));

        final ArrayBlockingQueue<?> emptyQueue = DynamoDBExecutor.toList(List.of(Map.<String, AttributeValue> of()), ArrayBlockingQueue.class).getFirst();
        assertTrue(emptyQueue.isEmpty());
        assertEquals(1, emptyQueue.remainingCapacity());

        final Map<String, AttributeValue> withNull = syntheticRow(2);
        withNull.put("missing", AttributeValue.fromNul(true));
        when(mockDynamoDbClient.getItem(request)).thenReturn(GetItemResponse.builder().item(withNull).build());
        final CopyOnWriteArrayList<?> cow = executor.getItem(request, CopyOnWriteArrayList.class);
        assertInstanceOf(CopyOnWriteArrayList.class, cow);
        assertEquals(Arrays.asList("value", "value", null), cow);
        assertNull(cow.get(2));
        assertEquals(cow, DynamoDBExecutor.toList(List.of(withNull), CopyOnWriteArrayList.class).getFirst());
        cow.clear();
        assertEquals(3, withNull.size());

        final byte[] bytes = { 1, 2, 3 };
        final Map<String, AttributeValue> binaryItem = Map.of("binary", AttributeValue.fromB(SdkBytes.fromByteArray(bytes)));
        assertArrayEquals(bytes,
                assertInstanceOf(byte[].class, DynamoDBExecutor.toList(List.of(binaryItem), CopyOnWriteArrayList.class).getFirst().getFirst()));
        assertArrayEquals(bytes, assertInstanceOf(byte[].class, DynamoDBExecutor.toList(List.of(binaryItem), ArrayBlockingQueue.class).getFirst().element()));

        final Map<String, AttributeValue> nullOnly = Map.of("missing", AttributeValue.fromNul(true));
        final IllegalArgumentException nullQueueEx = assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutor.toList(List.of(nullOnly), ArrayBlockingQueue.class));
        assertTrue(nullQueueEx.getMessage().startsWith("Attribute (missing, null)"), nullQueueEx.getMessage());
        assertInstanceOf(NullPointerException.class, nullQueueEx.getCause());
    }

    @Test
    public void testCopyOnWriteRowAllocationGrowsLinearlyWithAttributeCount() {
        final List<Map<String, AttributeValue>> small = List.of(syntheticRow(512));
        final List<Map<String, AttributeValue>> large = List.of(syntheticRow(2048));
        assertEquals(Collections.nCopies(2048, "value"), DynamoDBExecutor.toList(large, CopyOnWriteArrayList.class).getFirst());
        assertLinearAllocation("DynamoDB v2 CopyOnWriteArrayList rows", () -> DynamoDBExecutor.toList(small, CopyOnWriteArrayList.class),
                () -> DynamoDBExecutor.toList(large, CopyOnWriteArrayList.class));
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void testEveryRowReaderReturnsTheRequestedImmutableOrMutableRowClass() {
        final Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("id", AttributeValue.fromS("a"));
        item.put("n", AttributeValue.fromN("2"));
        final Map<String, Object> expectedMap = new HashMap<>();
        expectedMap.put("id", "a");
        expectedMap.put("n", "2");
        final Map<String, KeysAndAttributes> keys = Map.of("TestTable", KeysAndAttributes.builder().keys(List.of(DynamoDBExecutor.asKey("id", "a"))).build());
        final QueryResponse queryResponse = QueryResponse.builder().items(List.of(item)).build();
        final QueryRequest queryRequest = QueryRequest.builder().tableName("TestTable").build();
        final GetItemRequest getItemRequest = GetItemRequest.builder().tableName("TestTable").key(DynamoDBExecutor.asKey("id", "a")).build();
        final List<Map<String, AttributeValue>> itemsWithNull = new ArrayList<>();
        itemsWithNull.add(null);

        when(mockDynamoDbClient.query(any(QueryRequest.class))).thenReturn(queryResponse);
        when(mockDynamoDbClient.scan(any(ScanRequest.class))).thenReturn(ScanResponse.builder().items(List.of(item)).build());
        when(mockDynamoDbClient.getItem(any(GetItemRequest.class))).thenReturn(GetItemResponse.builder().item(item).build());
        when(mockDynamoDbClient.batchGetItem(any(BatchGetItemRequest.class)))
                .thenReturn(BatchGetItemResponse.builder().responses(Map.of("TestTable", List.of(item))).build());

        assertAll(() -> {
            final Object row = DynamoDBExecutor.toList(queryResponse, ImmutableMap.class).get(0);
            assertTrue(row instanceof ImmutableMap, row.getClass().getName());
            assertEquals(expectedMap, row);
        }, () -> {
            final Object row = executor.list(queryRequest, ImmutableList.class).get(0);
            assertTrue(row instanceof ImmutableList, row.getClass().getName());
            assertEquals(List.of("a", "2"), row);
        }, () -> {
            final Object row = DynamoDBExecutor.toList(queryResponse, ImmutableSet.class).get(0);
            assertTrue(row instanceof ImmutableSet, row.getClass().getName());
            assertEquals(Set.of("a", "2"), row);
        }, () -> {
            final Object row = executor.list(queryRequest, ImmutableSortedMap.class).get(0);
            assertTrue(row instanceof ImmutableSortedMap, row.getClass().getName());
            assertEquals(expectedMap, row);
        }, () -> assertTrue(executor.getItem("TestTable", DynamoDBExecutor.asKey("id", "a"), ImmutableMap.class) instanceof ImmutableMap),
                () -> assertTrue(executor.getItem("TestTable", DynamoDBExecutor.asKey("id", "a"), ImmutableList.class) instanceof ImmutableList),
                () -> assertEquals(LinkedHashMap.class, DynamoDBExecutor.toList(queryResponse, LinkedHashMap.class).get(0).getClass()), () -> {
                    final Object row = executor.stream(queryRequest, ImmutableMap.class).first().orElseNull();
                    assertTrue(row instanceof ImmutableMap, row.getClass().getName());
                    assertEquals(expectedMap, row);
                }, () -> {
                    final Object row = executor.scan(ScanRequest.builder().tableName("TestTable").build(), ImmutableSet.class).first().orElseNull();
                    assertTrue(row instanceof ImmutableSet, row.getClass().getName());
                    assertEquals(Set.of("a", "2"), row);
                }, () -> {
                    final Object row = executor.batchGetItem(keys, ImmutableList.class).get("TestTable").get(0);
                    assertTrue(row instanceof ImmutableList, row.getClass().getName());
                    assertEquals(List.of("a", "2"), row);
                }, () -> {
                    final Object row = DynamoDBExecutor.toList(ScanResponse.builder().items(List.of(item)).build(), ImmutableNavigableMap.class).get(0);
                    assertTrue(row instanceof ImmutableNavigableMap, row.getClass().getName());
                    assertEquals(List.of("id", "n"), new ArrayList<>(((Map<?, ?>) row).keySet()));
                }, () -> {
                    final Object row = executor.getItem(getItemRequest, ImmutableSortedSet.class);
                    assertTrue(row instanceof ImmutableSortedSet, row.getClass().getName());
                    assertEquals(List.of("2", "a"), new ArrayList<>((Collection<?>) row));
                }, () -> {
                    final Object row = DynamoDBExecutor.toList(queryResponse, 0, 1, ImmutableNavigableSet.class).get(0);
                    assertTrue(row instanceof ImmutableNavigableSet, row.getClass().getName());
                    assertEquals(List.of("2", "a"), new ArrayList<>((Collection<?>) row));
                }, () -> assertEquals(TreeMap.class, executor.getItem(getItemRequest, TreeMap.class).getClass()),
                () -> assertEquals(LinkedList.class, DynamoDBExecutor.toList(queryResponse, LinkedList.class).get(0).getClass()),
                () -> assertEquals(TreeSet.class, executor.list(queryRequest, TreeSet.class).get(0).getClass()),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toList(queryResponse, EnumMap.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.getItem(getItemRequest, AbstractQueue.class)),
                () -> assertEquals(expectedMap, DynamoDBExecutor.toList(queryResponse, ImmutableBiMap.class).getFirst()),
                () -> assertEquals(List.of("a", "2"), new ArrayList<>(DynamoDBExecutor.toList(queryResponse, ImmutableCollection.class).getFirst())),
                () -> assertNull(DynamoDBExecutor.toList(itemsWithNull, 0, 1, ImmutableMap.class).get(0)),
                () -> assertNull(DynamoDBExecutor.toList(itemsWithNull, 0, 1, LinkedHashMap.class).get(0)));
    }

    // ---- close ----

    @Test
    public void testClose() {
        executor.close();
        verify(mockDynamoDbClient, times(1)).close();
    }

    // ---- Helpers & fixtures ----

    private static Map<String, AttributeValue> syntheticRow(final int size) {
        final Map<String, AttributeValue> item = new LinkedHashMap<>();
        for (int i = 0; i < size; i++) {
            item.put("column" + i, AttributeValue.fromS("value"));
        }
        return item;
    }

    @Entity
    public static class AnnotatedMapRow extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }

    public abstract static class AbstractRowMap extends HashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }
}
