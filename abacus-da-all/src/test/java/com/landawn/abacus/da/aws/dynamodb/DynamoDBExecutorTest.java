package com.landawn.abacus.da.aws.dynamodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.util.AbstractQueue;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.mockito.Mock;

import com.amazonaws.AmazonServiceException;
import com.amazonaws.services.dynamodbv2.AmazonDynamoDBClient;
import com.amazonaws.services.dynamodbv2.datamodeling.DynamoDBMapper;
import com.amazonaws.services.dynamodbv2.datamodeling.DynamoDBMapperConfig;
import com.amazonaws.services.dynamodbv2.model.AttributeAction;
import com.amazonaws.services.dynamodbv2.model.AttributeValue;
import com.amazonaws.services.dynamodbv2.model.AttributeValueUpdate;
import com.amazonaws.services.dynamodbv2.model.BatchGetItemRequest;
import com.amazonaws.services.dynamodbv2.model.BatchGetItemResult;
import com.amazonaws.services.dynamodbv2.model.BatchWriteItemRequest;
import com.amazonaws.services.dynamodbv2.model.BatchWriteItemResult;
import com.amazonaws.services.dynamodbv2.model.ComparisonOperator;
import com.amazonaws.services.dynamodbv2.model.Condition;
import com.amazonaws.services.dynamodbv2.model.DeleteItemRequest;
import com.amazonaws.services.dynamodbv2.model.DeleteItemResult;
import com.amazonaws.services.dynamodbv2.model.GetItemRequest;
import com.amazonaws.services.dynamodbv2.model.GetItemResult;
import com.amazonaws.services.dynamodbv2.model.KeysAndAttributes;
import com.amazonaws.services.dynamodbv2.model.PutItemRequest;
import com.amazonaws.services.dynamodbv2.model.PutItemResult;
import com.amazonaws.services.dynamodbv2.model.PutRequest;
import com.amazonaws.services.dynamodbv2.model.QueryRequest;
import com.amazonaws.services.dynamodbv2.model.QueryResult;
import com.amazonaws.services.dynamodbv2.model.ScanRequest;
import com.amazonaws.services.dynamodbv2.model.ScanResult;
import com.amazonaws.services.dynamodbv2.model.UpdateItemRequest;
import com.amazonaws.services.dynamodbv2.model.UpdateItemResult;
import com.amazonaws.services.dynamodbv2.model.WriteRequest;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.da.TestLogging;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBExecutor.Filters;
import com.landawn.abacus.logging.LoggerFactory;
import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.ClassUtil;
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
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.u.Nullable;
import com.landawn.abacus.util.stream.Stream;

public class DynamoDBExecutorTest extends DynamoDBExecutorTestSupport {

    @Mock
    private DynamoDBMapperConfig mockMapperConfig;

    // Construction and configuration

    @org.junit.jupiter.api.Test
    public void test_streamScan_nullRequest_throwIAE() {
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> executor.stream((QueryRequest) null, com.landawn.abacus.da.Account.class));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> executor.scan((ScanRequest) null, com.landawn.abacus.da.Account.class));
    }

    @Test
    public void testConstructor_NullConfigOk() {
        AsyncExecutor exec = new AsyncExecutor(1, 2, 60L, TimeUnit.SECONDS);
        DynamoDBExecutor e = new DynamoDBExecutor(mockDynamoDBClient, null, exec);
        assertNotNull(e);
        assertNotNull(e.dynamoDBMapper());
    }

    @Test
    public void testConstructor_NullAsyncExecutorThrows() {
        assertThrows(IllegalArgumentException.class, () -> new DynamoDBExecutor(mockDynamoDBClient, mockMapperConfig, null));
    }

    @Test
    public void testConstructor_NullClientThrows() {
        assertThrows(IllegalArgumentException.class, () -> new DynamoDBExecutor(null));
    }

    @Test
    public void testConstructor_NullClientWithConfigAndAsyncThrows() {
        AsyncExecutor exec = new AsyncExecutor(1, 2, 60L, TimeUnit.SECONDS);
        assertThrows(IllegalArgumentException.class, () -> new DynamoDBExecutor(null, mockMapperConfig, exec));
    }

    @Test
    public void testConstructor_NullClientWithConfigThrows() {
        assertThrows(IllegalArgumentException.class, () -> new DynamoDBExecutor(null, mockMapperConfig));
    }

    @Test
    public void testConstructorWithAsyncExecutor() {
        AsyncExecutor asyncExecutor = new AsyncExecutor(2, 4, 60L, TimeUnit.SECONDS);
        DynamoDBExecutor executorWithAsync = new DynamoDBExecutor(mockDynamoDBClient, mockMapperConfig, asyncExecutor);
        assertNotNull(executorWithAsync);
    }

    @Test
    public void testConstructorWithConfig() {
        DynamoDBExecutor executorWithConfig = new DynamoDBExecutor(mockDynamoDBClient, mockMapperConfig);
        assertNotNull(executorWithConfig);
    }

    @Test
    public void testDynamoDBClient() {
        AmazonDynamoDBClient client = executor.dynamoDBClient();
        assertNotNull(client);
        assertEquals(mockDynamoDBClient, client);
    }

    // Attribute and key conversion

    @Test
    public void testtoAttributeValueUpdate() {
        AttributeValueUpdate result = DynamoDBExecutor.toAttributeValueUpdate("test");
        assertNotNull(result);
        assertEquals("test", result.getValue().getS());
        assertEquals(AttributeAction.PUT.toString(), result.getAction());
    }

    @Test
    public void testtoAttributeValueUpdateWithAction() {
        AttributeValueUpdate result = DynamoDBExecutor.toAttributeValueUpdate("test", AttributeAction.DELETE);
        assertNotNull(result);
        assertEquals("test", result.getValue().getS());
        assertEquals(AttributeAction.DELETE.toString(), result.getAction());

        result = DynamoDBExecutor.toAttributeValueUpdate(null, AttributeAction.DELETE);
        assertNotNull(result);
        assertNull(result.getValue());
        assertEquals(AttributeAction.DELETE.toString(), result.getAction());
    }

    @Test
    public void testToAttributeValue_StoredMapRejectsNullNameNullChildAndDuplicateName() {
        final Map<String, AttributeValue> nullKeyMap = new HashMap<>();
        nullKeyMap.put(null, new AttributeValue("a"));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toAttributeValue(List.of(new AttributeValue().withM(nullKeyMap))));

        final Map<String, AttributeValue> nullChildMap = new HashMap<>();
        nullChildMap.put("k", null);
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toAttributeValue(List.of(new AttributeValue().withM(nullChildMap))));

        final Map<String, AttributeValue> dupKeyMap = new IdentityHashMap<>();
        dupKeyMap.put(new String("k"), new AttributeValue("a"));
        dupKeyMap.put(new String("k"), new AttributeValue("b"));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toAttributeValue(List.of(new AttributeValue().withM(dupKeyMap))));
    }

    @Test
    public void testToKeyAttributeValue_EmptyWrappersThrowIAE() {
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toKeyAttributeValue("id", Optional.empty()));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toKeyAttributeValue("id", Nullable.empty()));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toKeyAttributeValue("id", Holder.of(null)));
    }

    @Test
    public void testToValue_NullAndFalseNullAttributes() {
        assertNull(DynamoDBExecutor.toValue((AttributeValue) null));
        assertNull(DynamoDBExecutor.toValue((AttributeValue) null, String.class));
        assertEquals(0, DynamoDBExecutor.toValue((AttributeValue) null, int.class));
        assertEquals(Boolean.FALSE, DynamoDBExecutor.toValue(new AttributeValue().withNULL(Boolean.FALSE)));
        assertEquals("false", DynamoDBExecutor.toValue(new AttributeValue().withNULL(Boolean.FALSE), String.class));
    }

    // Row and entity mapping

    @Test
    public void testGetItem_ReadRowNullItem_EntityClass() {
        Map<String, AttributeValue> key = Map.of("id", new AttributeValue().withS("missing"));
        when(mockDynamoDBClient.getItem(eq("T"), any(Map.class))).thenReturn(new GetItemResult());

        TestEntity result = executor.getItem("T", key, TestEntity.class);
        assertNull(result);
    }

    @Test
    public void testGetItem_ReadRowNullItem_PrimitiveClass() {
        // null row + primitive rowClass should yield default value (0 for int)
        Map<String, AttributeValue> key = Map.of("id", new AttributeValue().withS("missing"));
        when(mockDynamoDBClient.getItem(eq("T"), any(Map.class))).thenReturn(new GetItemResult());

        Integer result = executor.getItem("T", key, int.class);
        assertEquals(0, result);
    }

    @Test
    public void testGetItem_ReadRowAsCollectionClass() {
        Map<String, AttributeValue> key = Map.of("id", new AttributeValue().withS("1"));
        Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("a", new AttributeValue().withS("x"));
        item.put("b", new AttributeValue().withS("y"));
        when(mockDynamoDBClient.getItem(eq("T"), any(Map.class))).thenReturn(new GetItemResult().withItem(item));

        List<?> result = executor.<List<?>> getItem("T", key, (Class<List<?>>) (Class<?>) List.class);
        assertNotNull(result);
        assertEquals(2, result.size());
    }

    @Test
    public void testGetItem_ReadRowAsMapClass() {
        Map<String, AttributeValue> key = Map.of("id", new AttributeValue().withS("1"));
        Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("a", new AttributeValue().withS("x"));
        when(mockDynamoDBClient.getItem(eq("T"), any(Map.class))).thenReturn(new GetItemResult().withItem(item));

        Map<?, ?> result = executor.<Map<?, ?>> getItem("T", key, (Class<Map<?, ?>>) (Class<?>) Map.class);
        assertNotNull(result);
        assertEquals("x", result.get("a"));
    }

    @Test
    public void testGetItem_ReadRowAsObjectArrayClass() {
        Map<String, AttributeValue> key = Map.of("id", new AttributeValue().withS("1"));
        Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("a", new AttributeValue().withS("x"));
        item.put("b", new AttributeValue().withS("y"));
        when(mockDynamoDBClient.getItem(eq("T"), any(Map.class))).thenReturn(new GetItemResult().withItem(item));

        Object[] result = executor.getItem("T", key, Object[].class);
        assertNotNull(result);
        assertEquals(2, result.length);
    }

    @Test
    public void testGetItem_ReadRowAsSingleValueClass() {
        Map<String, AttributeValue> key = Map.of("id", new AttributeValue().withS("1"));
        Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("v", new AttributeValue().withS("hello"));
        when(mockDynamoDBClient.getItem(eq("T"), any(Map.class))).thenReturn(new GetItemResult().withItem(item));

        String result = executor.getItem("T", key, String.class);
        assertEquals("hello", result);
    }

    @Test
    public void testGetItem_ReadRowAsSingleValueClass_MultiColumnThrows() {
        Map<String, AttributeValue> key = Map.of("id", new AttributeValue().withS("1"));
        Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("a", new AttributeValue().withS("1"));
        item.put("b", new AttributeValue().withS("2"));
        when(mockDynamoDBClient.getItem(eq("T"), any(Map.class))).thenReturn(new GetItemResult().withItem(item));

        assertThrows(IllegalArgumentException.class, () -> executor.getItem("T", key, String.class));
    }

    // Consistent-read overload + ReadRow branches
    @Test
    public void testGetItemConsistentRead_ReadRowAsObjectArrayClass() {
        Map<String, AttributeValue> key = Map.of("id", new AttributeValue().withS("1"));
        Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("a", new AttributeValue().withS("x"));
        when(mockDynamoDBClient.getItem(eq("T"), any(Map.class), eq(Boolean.TRUE))).thenReturn(new GetItemResult().withItem(item));

        Object[] result = executor.getItem("T", key, Boolean.TRUE, Object[].class);
        assertNotNull(result);
        assertEquals(1, result.length);
    }

    // GetItemRequest overload + ReadRow Collection branch
    @Test
    public void testGetItemWithRequest_ReadRowAsCollectionClass() {
        GetItemRequest req = new GetItemRequest().withTableName("T");
        Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("a", new AttributeValue().withS("x"));
        when(mockDynamoDBClient.getItem(any(GetItemRequest.class))).thenReturn(new GetItemResult().withItem(item));

        List<?> result = executor.<List<?>> getItem(req, (Class<List<?>>) (Class<?>) List.class);
        assertEquals(1, result.size());
    }

    // Factories and insert operations

    @Test
    public void testPutItem() {
        String tableName = "TestTable";
        Map<String, AttributeValue> item = new HashMap<>();
        item.put("id", new AttributeValue().withS("123"));

        PutItemResult putItemResult = new PutItemResult();

        when(mockDynamoDBClient.putItem(tableName, item)).thenReturn(putItemResult);

        PutItemResult result = executor.putItem(tableName, item);

        assertNotNull(result);
    }

    @Test
    public void testPutItem_StringMap_PackagePrivate() {
        when(mockDynamoDBClient.putItem(eq("T"), any(Map.class))).thenReturn(new PutItemResult());
        PutItemResult result = executor.putItem("T", Map.of("id", new AttributeValue().withS("1")));
        assertNotNull(result);
    }

    @Test
    public void testPutItem_ConvertedEntity() {
        TestEntity entity = new TestEntity();
        entity.setId("po1");
        when(mockDynamoDBClient.putItem(eq("TestTable"), any(Map.class))).thenReturn(new PutItemResult());

        PutItemResult result = executor.putItem("TestTable", DynamoDBExecutor.toItem(entity));
        assertNotNull(result);
    }

    @Test
    public void testPutItem_ConvertedEntityReturnValues() {
        TestEntity entity = new TestEntity();
        entity.setId("po2");
        when(mockDynamoDBClient.putItem(eq("TestTable"), any(Map.class), eq("ALL_OLD"))).thenReturn(new PutItemResult());

        PutItemResult result = executor.putItem("TestTable", DynamoDBExecutor.toItem(entity), "ALL_OLD");
        assertNotNull(result);
    }

    // put/update/delete overloads taking request objects
    @Test
    public void testPutItemWithRequest() {
        PutItemRequest req = new PutItemRequest().withTableName("TestTable").withItem(Map.of("id", new AttributeValue().withS("1")));
        PutItemResult res = new PutItemResult();
        when(mockDynamoDBClient.putItem(req)).thenReturn(res);

        PutItemResult result = executor.putItem(req);
        assertNotNull(result);
    }

    @Test
    public void testPutItemWithReturnValues() {
        Map<String, AttributeValue> item = Map.of("id", new AttributeValue().withS("1"));
        PutItemResult res = new PutItemResult();
        when(mockDynamoDBClient.putItem("TestTable", item, "ALL_OLD")).thenReturn(res);

        PutItemResult result = executor.putItem("TestTable", item, "ALL_OLD");
        assertNotNull(result);
    }

    // Updates and deletes

    @Test
    public void testDeleteItem() {
        String tableName = "TestTable";
        Map<String, AttributeValue> key = new HashMap<>();
        key.put("id", new AttributeValue().withS("123"));

        DeleteItemResult deleteItemResult = new DeleteItemResult();

        when(mockDynamoDBClient.deleteItem(tableName, key)).thenReturn(deleteItemResult);

        DeleteItemResult result = executor.deleteItem(tableName, key);

        assertNotNull(result);
    }

    @Test
    public void testDeleteItem_StringMap_PackagePrivate() {
        when(mockDynamoDBClient.deleteItem(eq("T"), any(Map.class))).thenReturn(new DeleteItemResult());
        DeleteItemResult result = executor.deleteItem("T", Map.of("id", new AttributeValue().withS("1")));
        assertNotNull(result);
    }

    @Test
    public void testDeleteItemWithRequest() {
        DeleteItemRequest req = new DeleteItemRequest().withTableName("TestTable").withKey(Map.of("id", new AttributeValue().withS("1")));
        DeleteItemResult res = new DeleteItemResult();
        when(mockDynamoDBClient.deleteItem(req)).thenReturn(res);

        DeleteItemResult result = executor.deleteItem(req);
        assertNotNull(result);
    }

    @Test
    public void testDeleteItemWithReturnValues() {
        Map<String, AttributeValue> key = Map.of("id", new AttributeValue().withS("1"));
        DeleteItemResult res = new DeleteItemResult();
        when(mockDynamoDBClient.deleteItem("TestTable", key, "ALL_OLD")).thenReturn(res);

        DeleteItemResult result = executor.deleteItem("TestTable", key, "ALL_OLD");
        assertNotNull(result);
    }

    @Test
    public void testUpdateItem() {
        String tableName = "TestTable";
        Map<String, AttributeValue> key = new HashMap<>();
        key.put("id", new AttributeValue().withS("123"));
        Map<String, AttributeValueUpdate> attributeUpdates = new HashMap<>();
        attributeUpdates.put("name", new AttributeValueUpdate().withValue(new AttributeValue().withS("updated")).withAction(AttributeAction.PUT));

        UpdateItemResult updateItemResult = new UpdateItemResult();

        when(mockDynamoDBClient.updateItem(tableName, key, attributeUpdates)).thenReturn(updateItemResult);

        UpdateItemResult result = executor.updateItem(tableName, key, attributeUpdates);

        assertNotNull(result);
    }

    @Test
    public void testUpdateItem_StringMapMap_PackagePrivate() {
        when(mockDynamoDBClient.updateItem(eq("T"), any(Map.class), any(Map.class))).thenReturn(new UpdateItemResult());
        UpdateItemResult result = executor.updateItem("T", Map.of("id", new AttributeValue().withS("1")),
                Map.of("name", new AttributeValueUpdate().withValue(new AttributeValue().withS("x"))));
        assertNotNull(result);
    }

    @Test
    public void testUpdateItemWithRequest() {
        UpdateItemRequest req = new UpdateItemRequest().withTableName("TestTable").withKey(Map.of("id", new AttributeValue().withS("1")));
        UpdateItemResult res = new UpdateItemResult();
        when(mockDynamoDBClient.updateItem(req)).thenReturn(res);

        UpdateItemResult result = executor.updateItem(req);
        assertNotNull(result);
    }

    @Test
    public void testUpdateItemWithReturnValues() {
        Map<String, AttributeValue> key = Map.of("id", new AttributeValue().withS("1"));
        Map<String, AttributeValueUpdate> upd = Map.of("name",
                new AttributeValueUpdate().withValue(new AttributeValue().withS("x")).withAction(AttributeAction.PUT));
        UpdateItemResult res = new UpdateItemResult();
        when(mockDynamoDBClient.updateItem("TestTable", key, upd, "ALL_NEW")).thenReturn(res);

        UpdateItemResult result = executor.updateItem("TestTable", key, upd, "ALL_NEW");
        assertNotNull(result);
    }

    // Queries and results

    @Test
    public void testBatchGetItem() {
        Map<String, KeysAndAttributes> requestItems = new HashMap<>();
        KeysAndAttributes keysAndAttributes = new KeysAndAttributes();
        List<Map<String, AttributeValue>> keys = new ArrayList<>();
        Map<String, AttributeValue> key = new HashMap<>();
        key.put("id", new AttributeValue().withS("1"));
        keys.add(key);
        keysAndAttributes.setKeys(keys);
        requestItems.put("TestTable", keysAndAttributes);

        BatchGetItemResult batchGetItemResult = new BatchGetItemResult();
        Map<String, List<Map<String, AttributeValue>>> responses = new HashMap<>();
        List<Map<String, AttributeValue>> items = new ArrayList<>();
        Map<String, AttributeValue> item = new HashMap<>();
        item.put("id", new AttributeValue().withS("1"));
        items.add(item);
        responses.put("TestTable", items);
        batchGetItemResult.setResponses(responses);

        when(mockDynamoDBClient.batchGetItem(requestItems)).thenReturn(batchGetItemResult);

        Map<String, List<Map<String, Object>>> result = executor.batchGetItem(requestItems);

        assertNotNull(result);
        assertEquals(1, result.size());
        assertEquals(1, result.get("TestTable").size());
    }

    @Test
    public void testBatchGetItem_NullArgsThrowIAE() {
        final Map<String, KeysAndAttributes> requestItems = Map.of("T",
                new KeysAndAttributes().withKeys(List.of(Map.of("id", new AttributeValue().withS("1")))));

        assertThrows(IllegalArgumentException.class, () -> executor.batchGetItem(requestItems, (Class<TestEntity>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.batchGetItem(requestItems, "TOTAL", (Class<TestEntity>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.batchGetItem((BatchGetItemRequest) null));
        assertThrows(IllegalArgumentException.class, () -> executor.batchGetItem((BatchGetItemRequest) null, TestEntity.class));
        assertThrows(IllegalArgumentException.class, () -> executor.batchGetItem(new BatchGetItemRequest(), (Class<TestEntity>) null));
    }

    @Test
    public void testBatchGetItem_WithClassDoesNotThrowOnEmpty() {
        Map<String, KeysAndAttributes> req = Map.of("TestTable", new KeysAndAttributes().withKeys(List.of(Map.of("id", new AttributeValue().withS("1")))));
        when(mockDynamoDBClient.batchGetItem(req)).thenReturn(new BatchGetItemResult());

        Map<String, List<TestEntity>> result = executor.batchGetItem(req, TestEntity.class);
        assertNotNull(result);
        assertEquals(0, result.size());
    }

    @Test
    public void testBatchGetItemMapWithReturnConsumedCapacityAndClass() {
        Map<String, KeysAndAttributes> requestItems = Map.of("TestTable",
                new KeysAndAttributes().withKeys(List.of(Map.of("id", new AttributeValue().withS("1")))));
        BatchGetItemResult res = new BatchGetItemResult().withResponses(Map.of("TestTable", List.of(Map.of("id", new AttributeValue().withS("1")))));
        when(mockDynamoDBClient.batchGetItem(requestItems, "TOTAL")).thenReturn(res);

        Map<String, List<TestEntity>> result = executor.batchGetItem(requestItems, "TOTAL", TestEntity.class);
        assertNotNull(result);
        assertEquals(1, result.get("TestTable").size());
        assertEquals("1", result.get("TestTable").get(0).getId());
    }

    @Test
    public void testBatchGetItemWithRequest() {
        BatchGetItemRequest req = new BatchGetItemRequest()
                .withRequestItems(Map.of("TestTable", new KeysAndAttributes().withKeys(List.of(Map.of("id", new AttributeValue().withS("1"))))));
        BatchGetItemResult res = new BatchGetItemResult().withResponses(Map.of("TestTable", List.of(Map.of("id", new AttributeValue().withS("1")))));
        when(mockDynamoDBClient.batchGetItem(req)).thenReturn(res);

        Map<String, List<Map<String, Object>>> result = executor.batchGetItem(req);
        assertNotNull(result);
        assertEquals(1, result.get("TestTable").size());
    }

    @Test
    public void testBatchGetItemWithRequestAndClass() {
        BatchGetItemRequest req = new BatchGetItemRequest()
                .withRequestItems(Map.of("TestTable", new KeysAndAttributes().withKeys(List.of(Map.of("id", new AttributeValue().withS("1"))))));
        BatchGetItemResult res = new BatchGetItemResult().withResponses(Map.of("TestTable", List.of(Map.of("id", new AttributeValue().withS("1")))));
        when(mockDynamoDBClient.batchGetItem(req)).thenReturn(res);

        Map<String, List<TestEntity>> result = executor.batchGetItem(req, TestEntity.class);
        assertNotNull(result);
        assertEquals(1, result.get("TestTable").size());
        assertEquals("1", result.get("TestTable").get(0).getId());
    }

    // batchGetItem overloads
    @Test
    public void testBatchGetItemWithReturnConsumedCapacity() {
        Map<String, KeysAndAttributes> requestItems = Map.of("TestTable",
                new KeysAndAttributes().withKeys(List.of(Map.of("id", new AttributeValue().withS("1")))));
        BatchGetItemResult res = new BatchGetItemResult().withResponses(Map.of("TestTable", List.of(Map.of("id", new AttributeValue().withS("1")))));
        when(mockDynamoDBClient.batchGetItem(requestItems, "TOTAL")).thenReturn(res);

        Map<String, List<Map<String, Object>>> result = executor.batchGetItem(requestItems, "TOTAL");
        assertNotNull(result);
        assertEquals(1, result.get("TestTable").size());
    }

    @Test
    public void testGetItem() {
        String tableName = "TestTable";
        Map<String, AttributeValue> key = new HashMap<>();
        key.put("id", new AttributeValue().withS("123"));

        GetItemResult getItemResult = new GetItemResult();
        Map<String, AttributeValue> item = new HashMap<>();
        item.put("id", new AttributeValue().withS("123"));
        item.put("name", new AttributeValue().withS("test"));
        getItemResult.setItem(item);

        when(mockDynamoDBClient.getItem(tableName, key)).thenReturn(getItemResult);

        Map<String, Object> result = executor.getItem(tableName, key);

        assertNotNull(result);
        assertEquals("123", result.get("id"));
        assertEquals("test", result.get("name"));
    }

    @Test
    public void testGetItem_NullTargetClassThrowsIAE() {
        final Map<String, AttributeValue> key = Map.of("id", new AttributeValue().withS("1"));

        assertThrows(IllegalArgumentException.class, () -> executor.getItem("T", key, (Class<TestEntity>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.getItem("T", key, Boolean.TRUE, (Class<TestEntity>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.getItem(new GetItemRequest(), (Class<TestEntity>) null));
    }

    @Test
    public void testGetItem_SingleBinaryAttributeToByteArray() {
        final Map<String, AttributeValue> key = Map.of("id", new AttributeValue().withS("1"));
        final Map<String, AttributeValue> item = Map.of("data", new AttributeValue().withB(ByteBuffer.wrap(new byte[] { 7, 8 })));
        when(mockDynamoDBClient.getItem("T", key)).thenReturn(new GetItemResult().withItem(item));

        org.junit.jupiter.api.Assertions.assertArrayEquals(new byte[] { 7, 8 }, executor.getItem("T", key, byte[].class));
        org.junit.jupiter.api.Assertions.assertArrayEquals(new byte[] { 7, 8 }, DynamoDBExecutor.toValue(item.get("data"), byte[].class));
    }

    @Test
    public void testGetItemWithConsistentRead() {
        String tableName = "TestTable";
        Map<String, AttributeValue> key = new HashMap<>();
        key.put("id", new AttributeValue().withS("123"));
        Boolean consistentRead = true;

        GetItemResult getItemResult = new GetItemResult();
        Map<String, AttributeValue> item = new HashMap<>();
        item.put("id", new AttributeValue().withS("123"));
        getItemResult.setItem(item);

        when(mockDynamoDBClient.getItem(tableName, key, consistentRead)).thenReturn(getItemResult);

        Map<String, Object> result = executor.getItem(tableName, key, consistentRead);

        assertNotNull(result);
        assertEquals("123", result.get("id"));
    }

    @Test
    public void testGetItemWithConsistentReadAndClass() {
        Map<String, AttributeValue> key = Map.of("id", new AttributeValue().withS("1"));
        GetItemResult res = new GetItemResult().withItem(Map.of("id", new AttributeValue().withS("1")));
        when(mockDynamoDBClient.getItem("TestTable", key, true)).thenReturn(res);

        TestEntity result = executor.getItem("TestTable", key, true, TestEntity.class);
        assertNotNull(result);
        assertEquals("1", result.getId());
    }

    // GetItemRequest-based overloads
    @Test
    public void testGetItemWithGetItemRequest() {
        GetItemRequest req = new GetItemRequest().withTableName("TestTable").withKey(Map.of("id", new AttributeValue().withS("1")));
        GetItemResult res = new GetItemResult().withItem(Map.of("id", new AttributeValue().withS("1"), "name", new AttributeValue().withS("n")));
        when(mockDynamoDBClient.getItem(req)).thenReturn(res);

        Map<String, Object> result = executor.getItem(req);
        assertNotNull(result);
        assertEquals("1", result.get("id"));
        assertEquals("n", result.get("name"));
    }

    @Test
    public void testGetItemWithGetItemRequestAndClass() {
        GetItemRequest req = new GetItemRequest().withTableName("TestTable").withKey(Map.of("id", new AttributeValue().withS("1")));
        GetItemResult res = new GetItemResult().withItem(Map.of("id", new AttributeValue().withS("1"), "name", new AttributeValue().withS("n")));
        when(mockDynamoDBClient.getItem(req)).thenReturn(res);

        TestEntity result = executor.getItem(req, TestEntity.class);
        assertNotNull(result);
        assertEquals("1", result.getId());
        assertEquals("n", result.getName());
    }

    @Test
    public void testGetItemWithTargetClass() {
        String tableName = "TestTable";
        Map<String, AttributeValue> key = new HashMap<>();
        key.put("id", new AttributeValue().withS("123"));

        GetItemResult getItemResult = new GetItemResult();
        Map<String, AttributeValue> item = new HashMap<>();
        item.put("id", new AttributeValue().withS("123"));
        item.put("name", new AttributeValue().withS("test"));
        getItemResult.setItem(item);

        when(mockDynamoDBClient.getItem(tableName, key)).thenReturn(getItemResult);

        TestEntity result = executor.getItem(tableName, key, TestEntity.class);

        assertNotNull(result);
        assertEquals("123", result.getId());
        assertEquals("test", result.getName());
    }

    @Test
    public void testList() {
        QueryRequest queryRequest = new QueryRequest().withTableName("TestTable");

        QueryResult queryResult = new QueryResult();
        List<Map<String, AttributeValue>> items = new ArrayList<>();
        Map<String, AttributeValue> item = new HashMap<>();
        item.put("id", new AttributeValue().withS("123"));
        items.add(item);
        queryResult.setItems(items);

        when(mockDynamoDBClient.query(queryRequest)).thenReturn(queryResult);

        List<Map<String, Object>> result = executor.list(queryRequest);

        assertNotNull(result);
        assertEquals(1, result.size());
    }

    @Test
    public void testListQueryStream_NullArgsThrowIAE() {
        assertThrows(IllegalArgumentException.class, () -> executor.list((QueryRequest) null));
        assertThrows(IllegalArgumentException.class, () -> executor.list((QueryRequest) null, TestEntity.class));
        assertThrows(IllegalArgumentException.class, () -> executor.list(new QueryRequest(), (Class<TestEntity>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.query((QueryRequest) null));
        assertThrows(IllegalArgumentException.class, () -> executor.query((QueryRequest) null, TestEntity.class));
        assertThrows(IllegalArgumentException.class, () -> executor.stream((QueryRequest) null));
        assertThrows(IllegalArgumentException.class, () -> executor.stream(new QueryRequest(), (Class<TestEntity>) null));
    }

    @Test
    public void testListWithClassPaginates() {
        // list(QueryRequest, Class) covers the pagination branch as well.
        QueryRequest req = new QueryRequest().withTableName("TestTable");
        QueryResult page1 = new QueryResult().withItems(List.of(Map.of("id", new AttributeValue().withS("1"))))
                .withLastEvaluatedKey(Map.of("id", new AttributeValue().withS("1")));
        QueryResult page2 = new QueryResult().withItems(List.of(Map.of("id", new AttributeValue().withS("2"))));

        when(mockDynamoDBClient.query(any(QueryRequest.class))).thenReturn(page1, page2);

        List<TestEntity> result = executor.list(req, TestEntity.class);
        assertNotNull(result);
        assertEquals(2, result.size());
    }

    @Test
    public void testQuery() {
        QueryRequest queryRequest = new QueryRequest().withTableName("TestTable");

        QueryResult queryResult = new QueryResult();
        List<Map<String, AttributeValue>> items = new ArrayList<>();
        Map<String, AttributeValue> item = new HashMap<>();
        item.put("id", new AttributeValue().withS("123"));
        items.add(item);
        queryResult.setItems(items);

        when(mockDynamoDBClient.query(queryRequest)).thenReturn(queryResult);

        Dataset result = executor.query(queryRequest);

        assertNotNull(result);
        assertEquals(1, result.size());
    }

    @Test
    public void testQueryWithClass_MapBranch() {
        QueryRequest req = new QueryRequest().withTableName("TestTable");
        QueryResult res = new QueryResult().withItems(List.of(Map.of("id", new AttributeValue().withS("1"))));
        when(mockDynamoDBClient.query(any(QueryRequest.class))).thenReturn(res);

        Dataset ds = executor.query(req, com.landawn.abacus.util.Clazz.PROPS_MAP);
        assertNotNull(ds);
        assertEquals(1, ds.size());
    }

    @Test
    public void testQueryWithClassEntityBranch() {
        // query(QueryRequest, Class) with a non-Map class goes through list(...) path.
        QueryRequest req = new QueryRequest().withTableName("TestTable");
        QueryResult res = new QueryResult().withItems(List.of(Map.of("id", new AttributeValue().withS("1"))));
        when(mockDynamoDBClient.query(any(QueryRequest.class))).thenReturn(res);

        Dataset ds = executor.query(req, TestEntity.class);
        assertNotNull(ds);
        assertEquals(1, ds.size());
    }

    @Test
    public void testScan() {
        String tableName = "TestTable";
        List<String> attributesToGet = List.of("id", "name");

        ScanResult scanResult = new ScanResult();
        List<Map<String, AttributeValue>> items = new ArrayList<>();
        Map<String, AttributeValue> item = new HashMap<>();
        item.put("id", new AttributeValue().withS("123"));
        items.add(item);
        scanResult.setItems(items);

        when(mockDynamoDBClient.scan(any(ScanRequest.class))).thenReturn(scanResult);

        Stream<Map<String, Object>> stream = executor.scan(tableName, attributesToGet);

        assertNotNull(stream);
        assertEquals(1, stream.count());
    }

    // AWS SDK v1 marshals an explicitly set empty AttributesToGet list as "[]", which DynamoDB rejects with a
    // ValidationException (the member must have at least one element). Mirrors the v2 executor: null and empty both
    // mean "retrieve all attributes".
    @Test
    public void testScan_EmptyAttributesToGetOmitsLegacyProjection() {
        when(mockDynamoDBClient.scan(any(ScanRequest.class))).thenReturn(new ScanResult().withItems(new ArrayList<>()));

        assertEquals(0, executor.scan("TestTable", List.of()).count());
        assertEquals(0, executor.scan("TestTable", new ArrayList<>(), Filters.eq("status", "active")).count());
        assertEquals(0, executor.scan("TestTable", List.of(), TestEntity.class).count());
        assertEquals(0, executor.scan("TestTable", new ArrayList<>(), Filters.eq("status", "active"), TestEntity.class).count());

        ArgumentCaptor<ScanRequest> captor = ArgumentCaptor.forClass(ScanRequest.class);
        verify(mockDynamoDBClient, times(4)).scan(captor.capture());

        for (ScanRequest sent : captor.getAllValues()) {
            assertEquals("TestTable", sent.getTableName());
            assertNull(sent.getAttributesToGet(), "empty attributesToGet must not be sent as an empty AttributesToGet list");
        }

        assertNull(captor.getAllValues().get(0).getScanFilter());
        assertNotNull(captor.getAllValues().get(1).getScanFilter());
        assertEquals(ComparisonOperator.EQ.toString(), captor.getAllValues().get(1).getScanFilter().get("status").getComparisonOperator());
    }

    // The stream reads lazily, so the caller can reuse the collections before or while it is consumed.
    @Test
    public void testScan_LaterChangesToTheArgumentsDoNotAffectTheStream() {
        final Map<String, AttributeValue> row = Map.of("id", new AttributeValue("1"));
        final List<Integer> filterSizes = new ArrayList<>();
        final List<String> attributes = new ArrayList<>(List.of("id"));
        final Map<String, Condition> filter = Filters.eq("status", "active");
        when(mockDynamoDBClient.scan(any(ScanRequest.class))).thenAnswer(call -> {
            final ScanRequest sent = call.getArgument(0);
            assertEquals(List.of("id"), sent.getAttributesToGet());
            filterSizes.add(sent.getScanFilter().size());
            return new ScanResult().withItems(List.of(row)).withLastEvaluatedKey(filterSizes.size() == 1 ? row : null);
        });

        try (Stream<Map<String, Object>> stream = executor.scan("TestTable", attributes, filter)) {
            attributes.clear();
            filter.clear();
            assertEquals(2, stream.count());
        }

        assertEquals(List.of(1, 1), filterSizes);
    }

    @Test
    public void testScanRequest_LaterChangesToItDoNotAffectTheStream() {
        final Map<String, AttributeValue> row = Map.of("id", new AttributeValue("1"));
        final Map<String, Condition> filter = Filters.eq("status", "active");
        final Map<String, String> names = new HashMap<>(Map.of("#s", "status"));
        final Map<String, AttributeValue> values = new HashMap<>(Map.of(":s", new AttributeValue("active")));
        final Map<String, AttributeValue> startKey = new HashMap<>(row);
        final ScanRequest request = new ScanRequest().withTableName("TestTable")
                .withAttributesToGet("id")
                .withScanFilter(filter)
                .withExpressionAttributeNames(names)
                .withExpressionAttributeValues(values)
                .withExclusiveStartKey(startKey);
        final ScanRequest expected = new ScanRequest().withTableName("TestTable")
                .withAttributesToGet("id")
                .withScanFilter(Map.copyOf(filter))
                .withExpressionAttributeNames(Map.copyOf(names))
                .withExpressionAttributeValues(Map.copyOf(values))
                .withExclusiveStartKey(row);
        final AtomicInteger pages = new AtomicInteger();
        when(mockDynamoDBClient.scan(any(ScanRequest.class))).thenAnswer(call -> {
            assertEquals(expected, call.getArgument(0));
            // Also between two pages.
            values.put(":s", new AttributeValue("other"));
            return new ScanResult().withItems(List.of(row)).withLastEvaluatedKey(pages.incrementAndGet() == 1 ? row : null);
        });

        try (Stream<Map<String, Object>> stream = executor.scan(request)) {
            request.withAttributesToGet("name");
            filter.clear();
            names.clear();
            values.clear();
            startKey.clear();
            assertEquals(2, stream.count());
        }

        assertEquals(2, pages.get());
        assertSame(values, request.getExpressionAttributeValues());
    }

    @Test
    public void testStreamQueryRequest_LaterChangesToItDoNotAffectTheStream() {
        final Map<String, AttributeValue> row = Map.of("id", new AttributeValue("1"));
        final Map<String, Condition> keyConditions = Filters.eq("id", "1");
        final Map<String, Condition> filter = Filters.eq("status", "active");
        final Map<String, String> names = new HashMap<>(Map.of("#s", "status"));
        final Map<String, AttributeValue> values = new HashMap<>(Map.of(":s", new AttributeValue("active")));
        final Map<String, AttributeValue> startKey = new HashMap<>(row);
        final QueryRequest request = new QueryRequest().withTableName("TestTable")
                .withAttributesToGet("id")
                .withKeyConditions(keyConditions)
                .withQueryFilter(filter)
                .withExpressionAttributeNames(names)
                .withExpressionAttributeValues(values)
                .withExclusiveStartKey(startKey);
        final QueryRequest expected = new QueryRequest().withTableName("TestTable")
                .withAttributesToGet("id")
                .withKeyConditions(Map.copyOf(keyConditions))
                .withQueryFilter(Map.copyOf(filter))
                .withExpressionAttributeNames(Map.copyOf(names))
                .withExpressionAttributeValues(Map.copyOf(values))
                .withExclusiveStartKey(row);
        final AtomicInteger pages = new AtomicInteger();
        when(mockDynamoDBClient.query(any(QueryRequest.class))).thenAnswer(call -> {
            assertEquals(expected, call.getArgument(0));
            // Also between two pages.
            values.put(":s", new AttributeValue("other"));
            return new QueryResult().withItems(List.of(row)).withLastEvaluatedKey(pages.incrementAndGet() == 1 ? row : null);
        });

        try (Stream<Map<String, Object>> stream = executor.stream(request)) {
            request.withAttributesToGet("name");
            keyConditions.clear();
            filter.clear();
            names.clear();
            values.clear();
            startKey.clear();
            assertEquals(2, stream.count());
        }

        assertEquals(2, pages.get());
        assertSame(values, request.getExpressionAttributeValues());
    }

    @Test
    public void testScan_NullAndNonEmptyAttributesToGetPreserved() {
        when(mockDynamoDBClient.scan(any(ScanRequest.class))).thenReturn(new ScanResult().withItems(new ArrayList<>()));

        assertEquals(0, executor.scan("TestTable", (List<String>) null).count());
        assertEquals(0, executor.scan("TestTable", List.of("id", "name"), TestEntity.class).count());

        ArgumentCaptor<ScanRequest> captor = ArgumentCaptor.forClass(ScanRequest.class);
        verify(mockDynamoDBClient, times(2)).scan(captor.capture());

        assertNull(captor.getAllValues().get(0).getAttributesToGet());
        assertEquals(List.of("id", "name"), captor.getAllValues().get(1).getAttributesToGet());
    }

    @Test
    public void testScan_NullArgsThrowIAE() {
        assertThrows(IllegalArgumentException.class, () -> executor.scan((String) null, (List<String>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.scan((String) null, (Map<String, Condition>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.scan((String) null, (List<String>) null, (Map<String, Condition>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.scan((ScanRequest) null));
        assertThrows(IllegalArgumentException.class, () -> executor.scan("T", (List<String>) null, (Class<TestEntity>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.scan("T", (Map<String, Condition>) null, (Class<TestEntity>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.scan("T", (List<String>) null, (Map<String, Condition>) null, (Class<TestEntity>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.scan(new ScanRequest(), (Class<TestEntity>) null));
    }

    // scan overloads
    @Test
    public void testScanByTableNameAndScanFilter() {
        ScanResult res = new ScanResult().withItems(List.of(Map.of("id", new AttributeValue().withS("1"))));
        when(mockDynamoDBClient.scan(any(ScanRequest.class))).thenReturn(res);

        Stream<Map<String, Object>> stream = executor.scan("TestTable", Filters.eq("status", "active"));
        assertNotNull(stream);
        assertEquals(1, stream.count());
    }

    @Test
    public void testScanByTableNameAttrsAndScanFilter() {
        ScanResult res = new ScanResult().withItems(List.of(Map.of("id", new AttributeValue().withS("1"))));
        when(mockDynamoDBClient.scan(any(ScanRequest.class))).thenReturn(res);

        Stream<Map<String, Object>> stream = executor.scan("TestTable", List.of("id"), Filters.eq("status", "active"));
        assertNotNull(stream);
        assertEquals(1, stream.count());
    }

    @Test
    public void testScanWithAttrsAndClass() {
        ScanResult res = new ScanResult().withItems(List.of(Map.of("id", new AttributeValue().withS("1"))));
        when(mockDynamoDBClient.scan(any(ScanRequest.class))).thenReturn(res);

        Stream<TestEntity> stream = executor.scan("TestTable", List.of("id"), TestEntity.class);
        assertNotNull(stream);
        assertEquals(1, stream.count());
    }

    @Test
    public void testScanWithAttrsFilterAndClass() {
        ScanResult res = new ScanResult().withItems(List.of(Map.of("id", new AttributeValue().withS("1"))));
        when(mockDynamoDBClient.scan(any(ScanRequest.class))).thenReturn(res);

        Stream<TestEntity> stream = executor.scan("TestTable", List.of("id"), Filters.eq("status", "active"), TestEntity.class);
        assertNotNull(stream);
        assertEquals(1, stream.count());
    }

    @Test
    public void testScanWithFilterAndClass() {
        ScanResult res = new ScanResult().withItems(List.of(Map.of("id", new AttributeValue().withS("1"))));
        when(mockDynamoDBClient.scan(any(ScanRequest.class))).thenReturn(res);

        Stream<TestEntity> stream = executor.scan("TestTable", Filters.eq("status", "active"), TestEntity.class);
        assertNotNull(stream);
        assertEquals(1, stream.count());
    }

    @Test
    public void testStream() {
        QueryRequest queryRequest = new QueryRequest().withTableName("TestTable");

        QueryResult queryResult = new QueryResult();
        List<Map<String, AttributeValue>> items = new ArrayList<>();
        Map<String, AttributeValue> item = new HashMap<>();
        item.put("id", new AttributeValue().withS("123"));
        items.add(item);
        queryResult.setItems(items);

        when(mockDynamoDBClient.query(any(QueryRequest.class))).thenReturn(queryResult);

        Stream<Map<String, Object>> stream = executor.stream(queryRequest);

        assertNotNull(stream);
        assertEquals(1, stream.count());
    }

    @Test
    public void testStreamWithClass() {
        QueryRequest req = new QueryRequest().withTableName("TestTable");
        QueryResult res = new QueryResult().withItems(List.of(Map.of("id", new AttributeValue().withS("1"))));
        when(mockDynamoDBClient.query(any(QueryRequest.class))).thenReturn(res);

        Stream<TestEntity> stream = executor.stream(req, TestEntity.class);
        assertNotNull(stream);
        assertEquals(1, stream.count());
    }

    // Resource lifecycle

    @Test
    public void testClose() {
        executor.close();
        verify(mockDynamoDBClient, times(1)).shutdown();
    }

    // Additional contracts

    @Test
    public void testAsync() {
        AsyncDynamoDBExecutor asyncExecutor = executor.async();
        assertNotNull(asyncExecutor);
    }

    @Test
    public void testBatchWriteItem() {
        Map<String, List<WriteRequest>> requestItems = new HashMap<>();
        List<WriteRequest> writeRequests = new ArrayList<>();
        WriteRequest writeRequest = new WriteRequest();
        PutRequest putRequest = new PutRequest();
        Map<String, AttributeValue> item = new HashMap<>();
        item.put("id", new AttributeValue().withS("123"));
        putRequest.setItem(item);
        writeRequest.setPutRequest(putRequest);
        writeRequests.add(writeRequest);
        requestItems.put("TestTable", writeRequests);

        BatchWriteItemResult batchWriteItemResult = new BatchWriteItemResult();

        when(mockDynamoDBClient.batchWriteItem(requestItems)).thenReturn(batchWriteItemResult);

        BatchWriteItemResult result = executor.batchWriteItem(requestItems);

        assertNotNull(result);
    }

    @Test
    public void testBatchWriteItemWithRequest() {
        BatchWriteItemRequest req = new BatchWriteItemRequest()
                .withRequestItems(Map.of("TestTable", List.of(new WriteRequest(new PutRequest(Map.of("id", new AttributeValue().withS("1")))))));
        BatchWriteItemResult res = new BatchWriteItemResult();
        when(mockDynamoDBClient.batchWriteItem(req)).thenReturn(res);

        BatchWriteItemResult result = executor.batchWriteItem(req);
        assertNotNull(result);
    }

    @Test
    public void testDynamoDBMapper() {
        DynamoDBMapper mapper = executor.dynamoDBMapper();
        assertNotNull(mapper);
    }

    @Test
    public void testDynamoDBMapperWithConfig() {
        DynamoDBMapper mapper = executor.dynamoDBMapper(mockMapperConfig);
        assertNotNull(mapper);
    }

    @Test
    public void testRequestObjectOverloads_NullRequestThrowsIAEBeforeClientCall() {
        assertThrows(IllegalArgumentException.class, () -> executor.getItem((GetItemRequest) null));
        assertThrows(IllegalArgumentException.class, () -> executor.getItem((GetItemRequest) null, TestEntity.class));
        assertThrows(IllegalArgumentException.class, () -> executor.putItem((PutItemRequest) null));
        assertThrows(IllegalArgumentException.class, () -> executor.batchWriteItem((BatchWriteItemRequest) null));
        assertThrows(IllegalArgumentException.class, () -> executor.updateItem((UpdateItemRequest) null));
        assertThrows(IllegalArgumentException.class, () -> executor.deleteItem((DeleteItemRequest) null));

        org.mockito.Mockito.verifyNoInteractions(mockDynamoDBClient);
    }

    @Test
    public void testStaticHelpers_NullRequiredArgumentThrowsIAE() {
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.extractData((QueryResult) null));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.extractData((QueryResult) null, -1, 1));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.extractData((ScanResult) null));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.extractData((ScanResult) null, 0, 1));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toItem((java.util.Collection<?>) null));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toItem((java.util.Collection<?>) null, NamingPolicy.CAMEL_CASE));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toUpdateItem((java.util.Collection<?>) null));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toUpdateItem((java.util.Collection<?>) null, NamingPolicy.CAMEL_CASE));
    }

    @Test
    public void testToAttributeValueUpdate_NullActionIsLeftToTheServiceDefault() {
        final AttributeValueUpdate unset = DynamoDBExecutor.toAttributeValueUpdate("v", null);
        assertEquals(null, unset.getAction());
        assertEquals(new AttributeValue("v"), unset.getValue());
        // Only DELETE drops a null value.
        assertEquals(new AttributeValue().withNULL(true), DynamoDBExecutor.toAttributeValueUpdate(null, null).getValue());
        assertEquals(new AttributeValueUpdate().withAction(AttributeAction.DELETE), DynamoDBExecutor.toAttributeValueUpdate(null, AttributeAction.DELETE));
    }

    // ---- Debug logging, null responses, update passthrough, pagination, retries, and row kinds ----

    @Test
    public void testItemMutationsLogWhenDebugIsEnabled() throws Exception {
        final GetItemResult getResult = new GetItemResult();
        final PutItemResult putResult = new PutItemResult();
        final UpdateItemResult updateResult = new UpdateItemResult();
        final DeleteItemResult deleteResult = new DeleteItemResult();
        final Map<String, AttributeValue> key = DynamoDBExecutor.asKey("id", "1");
        final Map<String, AttributeValue> item = DynamoDBExecutor.asItem("id", "1");
        final Map<String, AttributeValueUpdate> updates = Map.of("name", new AttributeValueUpdate().withValue(new AttributeValue().withS("Ada")));

        when(mockDynamoDBClient.getItem(eq("Users"), ArgumentMatchers.<Map<String, AttributeValue>> any())).thenReturn(getResult);
        when(mockDynamoDBClient.putItem(eq("Users"), ArgumentMatchers.<Map<String, AttributeValue>> any())).thenReturn(putResult);
        when(mockDynamoDBClient.updateItem(eq("Users"), ArgumentMatchers.<Map<String, AttributeValue>> any(),
                ArgumentMatchers.<Map<String, AttributeValueUpdate>> any())).thenReturn(updateResult);
        when(mockDynamoDBClient.deleteItem(eq("Users"), ArgumentMatchers.<Map<String, AttributeValue>> any())).thenReturn(deleteResult);

        try (AutoCloseable ignored = TestLogging.enableDebug(DynamoDBExecutor.class)) {
            assertTrue(LoggerFactory.getLogger(DynamoDBExecutor.class).isDebugEnabled());
            assertNull(executor.getItem("Users", key));
            assertSame(putResult, executor.putItem("Users", item));
            assertSame(updateResult, executor.updateItem("Users", key, updates));
            assertSame(deleteResult, executor.deleteItem("Users", key));
        }

        verify(mockDynamoDBClient).getItem(eq("Users"), ArgumentMatchers.<Map<String, AttributeValue>> any());
        verify(mockDynamoDBClient).putItem(eq("Users"), ArgumentMatchers.<Map<String, AttributeValue>> any());
        verify(mockDynamoDBClient).updateItem(eq("Users"), ArgumentMatchers.<Map<String, AttributeValue>> any(),
                ArgumentMatchers.<Map<String, AttributeValueUpdate>> any());
        verify(mockDynamoDBClient).deleteItem(eq("Users"), ArgumentMatchers.<Map<String, AttributeValue>> any());
    }

    @Test
    public void testGetItemAndBatchGetItem_NullClientResponseReadAsNoItem() {
        final Map<String, AttributeValue> key = DynamoDBExecutor.asKey("id", "1");
        final Map<String, KeysAndAttributes> requestItems = Map.of("TestTable", new KeysAndAttributes().withKeys(List.of(key)));
        final TestEntity entity = new TestEntity();
        entity.setId("1");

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
                () -> assertNull(executor.mapper(TestEntity.class).getItem(entity)),
                () -> assertNull(executor.async().getItem("TestTable", key, TestEntity.class).get()),
                () -> assertEquals(Map.of(), executor.async().batchGetItem(requestItems, TestEntity.class).get()));
    }

    @Test
    public void testUpdateItem_NullAndEmptyUpdatesPassedToClient() {
        final Map<String, AttributeValue> key = DynamoDBExecutor.asKey("id", "a");
        final UpdateItemResult nullResult = new UpdateItemResult();
        when(mockDynamoDBClient.updateItem(eq("t"), eq(key), isNull())).thenReturn(nullResult);
        assertSame(nullResult, executor.updateItem("t", key, null));
        verify(mockDynamoDBClient).updateItem(eq("t"), eq(key), isNull());

        final Map<String, AttributeValueUpdate> updates = new HashMap<>();
        final UpdateItemResult emptyResult = new UpdateItemResult();
        when(mockDynamoDBClient.updateItem(eq("t"), eq(key), eq(updates), eq("ALL_NEW"))).thenReturn(emptyResult);
        assertSame(emptyResult, executor.updateItem("t", key, updates, "ALL_NEW"));
        verify(mockDynamoDBClient).updateItem(eq("t"), eq(key), any(), eq("ALL_NEW"));
    }

    @Test
    public void testList_ConvertsEveryPageInOrderIncludingItemlessAndNullPages() {
        final QueryResult page1 = new QueryResult().withItems(List.of(Map.of("id", new AttributeValue().withS("1"))))
                .withLastEvaluatedKey(Map.of("id", new AttributeValue().withS("1")));
        final QueryResult page2 = new QueryResult().withLastEvaluatedKey(Map.of("id", new AttributeValue().withS("1b")));
        final QueryResult page3 = new QueryResult()
                .withItems(List.of(Map.of("id", new AttributeValue().withS("2")), Map.of("id", new AttributeValue().withS("3"))));
        when(mockDynamoDBClient.query(any(QueryRequest.class))).thenReturn(page1, page2, page3);

        final List<TestEntity> result = executor.list(new QueryRequest().withTableName("TestTable"), TestEntity.class);
        assertEquals(List.of("1", "2", "3"), result.stream().map(TestEntity::getId).toList());
        assertEquals(1, page1.getItems().size());
        result.add(new TestEntity());
        verify(mockDynamoDBClient, times(3)).query(any(QueryRequest.class));

        when(mockDynamoDBClient.query(any(QueryRequest.class))).thenReturn(new QueryResult());
        final List<Map<String, Object>> emptyResult = executor.list(new QueryRequest().withTableName("TestTable"));
        assertTrue(emptyResult.isEmpty());
        emptyResult.add(new HashMap<>());
        assertEquals(1, emptyResult.size());

        final AmazonDynamoDBClient nullFirstClient = mock(AmazonDynamoDBClient.class);
        when(nullFirstClient.query(any(QueryRequest.class))).thenReturn(null);
        final List<TestEntity> nullFirst = new DynamoDBExecutor(nullFirstClient).list(new QueryRequest().withTableName("TestTable"), TestEntity.class);
        assertNotNull(nullFirst);
        assertTrue(nullFirst.isEmpty());
        nullFirst.add(new TestEntity());
        assertEquals(1, nullFirst.size());
        verify(nullFirstClient, times(1)).query(any(QueryRequest.class));

        final AmazonDynamoDBClient nullLaterClient = mock(AmazonDynamoDBClient.class);
        final QueryResult firstWithMore = new QueryResult()
                .withItems(List.of(Map.of("id", new AttributeValue().withS("1")), Map.of("id", new AttributeValue().withS("2"))))
                .withLastEvaluatedKey(Map.of("id", new AttributeValue().withS("2")));
        when(nullLaterClient.query(any(QueryRequest.class))).thenReturn(firstWithMore, (QueryResult) null);
        final List<TestEntity> partial = new DynamoDBExecutor(nullLaterClient).list(new QueryRequest().withTableName("TestTable"), TestEntity.class);
        assertEquals(List.of("1", "2"), partial.stream().map(TestEntity::getId).toList());
        final ArgumentCaptor<QueryRequest> captor = ArgumentCaptor.forClass(QueryRequest.class);
        verify(nullLaterClient, times(2)).query(captor.capture());
        assertNull(captor.getAllValues().get(0).getExclusiveStartKey());
        assertEquals("2", captor.getAllValues().get(1).getExclusiveStartKey().get("id").getS());
    }

    @Test
    public void testQueryStreamScan_NullResponsesMissingItemsAndPaginatedImmutability() throws Exception {
        when(mockDynamoDBClient.query(any(QueryRequest.class))).thenReturn(new QueryResult());
        assertEquals(0, executor.query(new QueryRequest().withTableName("TestTable"), Map.class).size());

        when(mockDynamoDBClient.query(any(QueryRequest.class))).thenReturn(null);
        when(mockDynamoDBClient.scan(any(ScanRequest.class))).thenReturn(null);
        assertTrue(executor.query(new QueryRequest().withTableName("TestTable"), Map.class).isEmpty());
        try (Stream<TestEntity> s = executor.stream(new QueryRequest().withTableName("TestTable"), TestEntity.class)) {
            assertTrue(s.toList().isEmpty());
        }
        try (Stream<TestEntity> s = executor.scan(new ScanRequest().withTableName("TestTable"), TestEntity.class)) {
            assertTrue(s.toList().isEmpty());
        }

        final QueryResult page1 = new QueryResult().withLastEvaluatedKey(Map.of("id", new AttributeValue("u0")));
        final QueryResult page2 = new QueryResult().withItems(List.of(Map.of("id", new AttributeValue("u1"), "name", new AttributeValue("Bob"))))
                .withLastEvaluatedKey(Map.of("id", new AttributeValue("u1")));
        when(mockDynamoDBClient.query(any(QueryRequest.class))).thenReturn(page1, page2, null);
        final AsyncDynamoDBExecutor asyncExec = new AsyncDynamoDBExecutor(executor, new AsyncExecutor(Runnable::run));
        assertEquals(1, asyncExec.query(new QueryRequest().withTableName("TestTable"), Map.class).get().size());

        final AmazonDynamoDBClient client = mock(AmazonDynamoDBClient.class);
        final QueryResult first = new QueryResult().withItems(Map.of("id", new AttributeValue("1")))
                .withLastEvaluatedKey(Map.of("id", new AttributeValue("1")));
        final QueryResult last = new QueryResult().withItems(Map.of("id", new AttributeValue("2")));
        when(client.query(any(QueryRequest.class))).thenReturn(first, last, first, last);
        final DynamoDBExecutor immutableCheckExec = new DynamoDBExecutor(client);
        assertEquals(2, immutableCheckExec.query(new QueryRequest("table")).size());
        assertEquals(1, first.getItems().size());
        assertEquals(2, immutableCheckExec.query(new QueryRequest("table")).size());
    }

    @Test
    public void testQueryAndScanStreams_EmptyPageContinuationExhaustionAndFirstPageRetry() {
        final Map<String, AttributeValue> resume = Map.of("id", new AttributeValue().withS("start"));
        final QueryResult emptyPage = new QueryResult().withItems(Collections.emptyList()).withLastEvaluatedKey(resume);
        final QueryResult rowPage = new QueryResult().withItems(List.of(idItem("row-1"), idItem("row-2")));
        final List<Map<String, AttributeValue>> queryStartKeys = new ArrayList<>();
        when(mockDynamoDBClient.query(any(QueryRequest.class))).thenAnswer(invocation -> {
            final QueryRequest sent = invocation.getArgument(0);
            queryStartKeys.add(sent.getExclusiveStartKey() == null ? null : new LinkedHashMap<>(sent.getExclusiveStartKey()));
            return queryStartKeys.size() == 1 ? emptyPage : rowPage;
        });

        try (Stream<TestEntity> rows = executor.stream(new QueryRequest().withTableName("Users"), TestEntity.class)) {
            final Iterator<TestEntity> items = rows.iterator();
            assertTrue(queryStartKeys.isEmpty());
            assertTrue(items.hasNext());
            assertTrue(items.hasNext());
            assertEquals("row-1", items.next().getId());
            assertEquals("row-2", items.next().getId());
            assertFalse(items.hasNext());
            assertThrows(NoSuchElementException.class, items::next);
        }
        assertNull(queryStartKeys.get(0));
        assertEquals(resume, queryStartKeys.get(1));
        assertEquals(2, queryStartKeys.size());

        final ScanResult firstScan = new ScanResult().withItems(List.of(idItem("a"), idItem("a2"))).withLastEvaluatedKey(resume);
        final ScanResult secondScan = new ScanResult().withItems(List.of(idItem("b")));
        final List<Map<String, AttributeValue>> scanStartKeys = new ArrayList<>();
        when(mockDynamoDBClient.scan(any(ScanRequest.class))).thenAnswer(invocation -> {
            final ScanRequest sent = invocation.getArgument(0);
            scanStartKeys.add(sent.getExclusiveStartKey() == null ? null : new LinkedHashMap<>(sent.getExclusiveStartKey()));
            return scanStartKeys.size() == 1 ? firstScan : secondScan;
        });

        try (Stream<TestEntity> rows = executor.scan(new ScanRequest().withTableName("Users"), TestEntity.class)) {
            final Iterator<TestEntity> items = rows.iterator();
            assertTrue(scanStartKeys.isEmpty());
            assertEquals("a", items.next().getId());
            assertEquals("a2", items.next().getId());
            assertEquals(1, scanStartKeys.size());
            assertEquals("b", items.next().getId());
            assertFalse(items.hasNext());
            assertThrows(NoSuchElementException.class, items::next);
        }
        assertNull(scanStartKeys.get(0));
        assertEquals(resume, scanStartKeys.get(1));
        assertEquals(2, scanStartKeys.size());

        final AmazonDynamoDBClient retryClient = mock(AmazonDynamoDBClient.class);
        final DynamoDBExecutor retryExec = new DynamoDBExecutor(retryClient);
        when(retryClient.query(any(QueryRequest.class))).thenThrow(new AmazonServiceException("throttled"))
                .thenReturn(new QueryResult().withItems(List.of(Map.of("id", new AttributeValue("1")))));
        when(retryClient.scan(any(ScanRequest.class))).thenThrow(new AmazonServiceException("throttled"))
                .thenReturn(new ScanResult().withItems(List.of(Map.of("id", new AttributeValue("1")))));

        try (@SuppressWarnings("rawtypes")
        Stream<Map> s = retryExec.stream(new QueryRequest().withTableName("TestTable"), Map.class)) {
            assertRetriedFirstPage(s.iterator());
        }
        try (@SuppressWarnings("rawtypes")
        Stream<Map> s = retryExec.scan(new ScanRequest().withTableName("TestTable"), Map.class)) {
            assertRetriedFirstPage(s.iterator());
        }
        verify(retryClient, times(2)).query(any(QueryRequest.class));
        verify(retryClient, times(2)).scan(any(ScanRequest.class));
    }

    @Test
    public void testQueryWithClass_UnsupportedRowTypeRejectedBeforeAnyRequest() {
        final QueryRequest req = new QueryRequest().withTableName("TestTable");
        final QueryResult oneItem = new QueryResult().withItems(List.of(Map.of("id", new AttributeValue().withS("1"))));
        when(mockDynamoDBClient.query(any(QueryRequest.class))).thenReturn(oneItem, new QueryResult().withItems(new ArrayList<>()));
        final List<Class<?>> unsupported = List.of(String.class, Integer.class, int.class, Object.class, Object[].class, String[].class, List.class, Set.class,
                Optional.class, Holder.class, MutableBoolean.class, AttributeValue.class);
        final List<Executable> checks = new ArrayList<>();

        for (final Class<?> rowType : unsupported) {
            checks.add(() -> {
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> executor.query(req, rowType), rowType.getName());
                assertTrue(e.getMessage().startsWith("Unsupported row type: " + ClassUtil.getCanonicalClassName(rowType)), e.getMessage());
            });
        }

        assertAll(checks);
        verify(mockDynamoDBClient, never()).query(any(QueryRequest.class));

        when(mockDynamoDBClient.query(any(QueryRequest.class))).thenReturn(oneItem);
        assertAll(() -> assertEquals(1, executor.query(req, (Class<?>) null).size()), () -> assertEquals(1, executor.query(req, Map.class).size()),
                () -> assertEquals(1, executor.query(req, AnnotatedMapRow.class).size()), () -> assertEquals(1, executor.query(req, TestEntity.class).size()));
        verify(mockDynamoDBClient, times(4)).query(any(QueryRequest.class));
    }

    @Test
    public void testCollectionRowTypes_QueuesCopyOnWriteAndNullRejection() {
        final Map<String, AttributeValue> queueItem = filledRow(3);
        queueItem.put("column1", new AttributeValue().withN("2"));
        final GetItemRequest queueReq = new GetItemRequest().withTableName("test");
        when(mockDynamoDBClient.getItem(queueReq)).thenReturn(new GetItemResult().withItem(queueItem));

        final ArrayBlockingQueue<?> actualQueue = executor.getItem(queueReq, ArrayBlockingQueue.class);
        assertEquals(List.of("value", "2", "value"), new ArrayList<>(actualQueue));
        assertEquals(0, actualQueue.remainingCapacity());
        assertEquals(List.of("value", "2", "value"), new ArrayList<>(DynamoDBExecutor.toList(List.of(queueItem), ArrayBlockingQueue.class).getFirst()));

        final ArrayBlockingQueue<?> emptyQueue = DynamoDBExecutor.toList(List.of(Map.<String, AttributeValue> of()), ArrayBlockingQueue.class).getFirst();
        assertTrue(emptyQueue.isEmpty());
        assertEquals(1, emptyQueue.remainingCapacity());

        final Map<String, AttributeValue> cowItem = filledRow(2);
        cowItem.put("missing", new AttributeValue().withNULL(true));
        final GetItemRequest cowReq = new GetItemRequest().withTableName("test");
        when(mockDynamoDBClient.getItem(cowReq)).thenReturn(new GetItemResult().withItem(cowItem));

        final CopyOnWriteArrayList<?> actualCow = executor.getItem(cowReq, CopyOnWriteArrayList.class);
        assertInstanceOf(CopyOnWriteArrayList.class, actualCow);
        assertEquals(Arrays.asList("value", "value", null), actualCow);
        assertNull(actualCow.get(2));
        assertEquals(actualCow, DynamoDBExecutor.toList(List.of(cowItem), CopyOnWriteArrayList.class).getFirst());
        actualCow.clear();
        assertEquals(3, cowItem.size());

        final ByteBuffer bytes = ByteBuffer.wrap(new byte[] { 9, 1, 2, 3 });
        bytes.position(1);
        final Map<String, AttributeValue> binaryItem = Map.of("binary", new AttributeValue().withB(bytes));
        assertSame(bytes, DynamoDBExecutor.toList(List.of(binaryItem), CopyOnWriteArrayList.class).getFirst().getFirst());
        assertSame(bytes, DynamoDBExecutor.toList(List.of(binaryItem), ArrayBlockingQueue.class).getFirst().element());
        assertEquals(1, bytes.position());

        final Map<String, AttributeValue> nullAttr = Map.of("missing", new AttributeValue().withNULL(true));
        final IllegalArgumentException listErr = assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutor.toList(List.of(nullAttr), ArrayBlockingQueue.class));
        assertTrue(listErr.getMessage().startsWith("Attribute (missing, null)"), listErr.getMessage());
        assertInstanceOf(NullPointerException.class, listErr.getCause());

        final Map<String, AttributeValue> key = DynamoDBExecutor.asKey("id", "1");
        final Map<String, AttributeValue> itemWithNull = new LinkedHashMap<>();
        itemWithNull.put("id", new AttributeValue().withS("1"));
        itemWithNull.put("gone", new AttributeValue().withNULL(true));
        when(mockDynamoDBClient.getItem("t", key)).thenReturn(new GetItemResult().withItem(itemWithNull));
        final IllegalArgumentException getErr = assertThrows(IllegalArgumentException.class, () -> executor.getItem("t", key, ArrayBlockingQueue.class));
        assertEquals("Attribute (gone, null) is not accepted by the row collection " + ArrayBlockingQueue.class.getName(), getErr.getMessage());
        assertInstanceOf(NullPointerException.class, getErr.getCause());
        assertEquals(Arrays.asList("1", null), executor.getItem("t", key, ArrayList.class));
    }

    @Test
    public void testUnconstructibleMapRowClass_EmptyResultReturnsNoRowsAndRowConversionFails() {
        when(mockDynamoDBClient.query(any(QueryRequest.class))).thenReturn(new QueryResult().withItems(new ArrayList<>()));
        when(mockDynamoDBClient.scan(any(ScanRequest.class))).thenReturn(new ScanResult().withItems(new ArrayList<>()));

        assertTrue(executor.list(new QueryRequest().withTableName("TestTable"), AbstractRowMap.class).isEmpty());
        try (Stream<AbstractRowMap> s = executor.stream(new QueryRequest().withTableName("TestTable"), AbstractRowMap.class)) {
            assertTrue(s.toList().isEmpty());
        }
        try (Stream<AbstractRowMap> s = executor.scan(new ScanRequest().withTableName("TestTable"), AbstractRowMap.class)) {
            assertTrue(s.toList().isEmpty());
        }

        when(mockDynamoDBClient.query(any(QueryRequest.class))).thenReturn(new QueryResult().withItems(List.of(Map.of("id", new AttributeValue("1")))));
        assertThrows(IllegalArgumentException.class, () -> executor.list(new QueryRequest().withTableName("TestTable"), AbstractRowMap.class));
        try (Stream<AbstractRowMap> s = executor.stream(new QueryRequest().withTableName("TestTable"), AbstractRowMap.class)) {
            assertThrows(IllegalArgumentException.class, s::toList);
        }
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void testRecordTargetsAndImmutableRowClassesAcrossEveryRowReader() {
        final Map<String, AttributeValue> recordItem = new LinkedHashMap<>();
        recordItem.put("id", new AttributeValue().withS("r1"));
        recordItem.put("count", new AttributeValue().withN("2"));
        when(mockDynamoDBClient.getItem(eq("RecordTable"), any(Map.class))).thenReturn(new GetItemResult().withItem(recordItem));
        when(mockDynamoDBClient.query(any(QueryRequest.class))).thenReturn(new QueryResult().withItems(List.of(recordItem)));

        final RecordRow expected = new RecordRow("r1", 2);
        final DynamoDBExecutor.Mapper<RecordRow> mapper = executor.mapper(RecordRow.class);
        final Dataset dataset = executor.query(new QueryRequest("RecordTable"), RecordRow.class);

        assertAll(() -> assertEquals(expected, executor.getItem("RecordTable", DynamoDBExecutor.asKey("id", "r1"), RecordRow.class)),
                () -> assertEquals(expected, mapper.getItem(new RecordRow("r1", 0))),
                () -> assertEquals(List.of("id", "count"), new ArrayList<>(dataset.columnNames())), () -> assertEquals(1, dataset.size()),
                () -> assertThrows(UnsupportedOperationException.class, () -> DynamoDBExecutor.toEntity(recordItem, PartialConstructorBean.class)),
                () -> assertNull(DynamoDBExecutor.toEntity((Map<String, AttributeValue>) null, PartialConstructorBean.class)));

        final String table = "RowKinds";
        final Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("id", new AttributeValue().withS("a"));
        item.put("n", new AttributeValue().withN("2"));
        final Map<String, Object> expectedMap = new HashMap<>();
        expectedMap.put("id", "a");
        expectedMap.put("n", "2");
        final List<Map<String, AttributeValue>> itemsWithNull = new ArrayList<>();
        itemsWithNull.add(null);
        final Map<String, AttributeValue> key = DynamoDBExecutor.asKey("id", "a");
        final Map<String, KeysAndAttributes> keys = new LinkedHashMap<>();
        keys.put(table, new KeysAndAttributes().withKeys(key));
        final Map<String, List<Map<String, AttributeValue>>> responses = new LinkedHashMap<>();
        responses.put(table, List.of(item));
        final QueryResult queryResult = new QueryResult().withItems(List.of(item));

        when(mockDynamoDBClient.getItem(eq(table), any(Map.class))).thenReturn(new GetItemResult().withItem(item));
        when(mockDynamoDBClient.getItem(eq(table), any(Map.class), any(Boolean.class))).thenReturn(new GetItemResult().withItem(item));
        when(mockDynamoDBClient.getItem(any(GetItemRequest.class))).thenReturn(new GetItemResult().withItem(item));
        when(mockDynamoDBClient.query(any(QueryRequest.class))).thenReturn(new QueryResult().withItems(List.of(item)));
        when(mockDynamoDBClient.scan(any(ScanRequest.class))).thenReturn(new ScanResult().withItems(List.of(item)));
        when(mockDynamoDBClient.batchGetItem(any(Map.class))).thenReturn(new BatchGetItemResult().withResponses(responses));

        assertAll(() -> {
            final Object row = DynamoDBExecutor.toList(queryResult, ImmutableMap.class).get(0);
            assertInstanceOf(ImmutableMap.class, row);
            assertEquals(expectedMap, row);
        }, () -> {
            final Object row = executor.list(new QueryRequest(table), ImmutableSortedMap.class).get(0);
            assertInstanceOf(ImmutableSortedMap.class, row);
            assertEquals(expectedMap, row);
        }, () -> {
            final Object row = executor.stream(new QueryRequest(table), ImmutableList.class).first().orElseNull();
            assertInstanceOf(ImmutableList.class, row);
            assertEquals(List.of("a", "2"), row);
        }, () -> {
            final Object row = executor.getItem(table, key, ImmutableSet.class);
            assertInstanceOf(ImmutableSet.class, row);
            assertEquals(Set.of("a", "2"), row);
        }, () -> assertNull(DynamoDBExecutor.toList(new QueryResult().withItems(itemsWithNull), ImmutableMap.class).get(0)),
                () -> assertEquals(LinkedHashMap.class, DynamoDBExecutor.toList(queryResult, LinkedHashMap.class).get(0).getClass()), () -> {
                    final Object row = executor.getItem(table, key, ImmutableMap.class);
                    assertInstanceOf(ImmutableMap.class, row);
                    assertEquals(expectedMap, row);
                }, () -> {
                    final Object row = executor.getItem(table, key, Boolean.TRUE, ImmutableSortedSet.class);
                    assertInstanceOf(ImmutableSortedSet.class, row);
                    assertEquals(List.of("2", "a"), new ArrayList<>((Collection<?>) row));
                }, () -> {
                    final Object row = executor.getItem(new GetItemRequest(table, key), ImmutableNavigableMap.class);
                    assertInstanceOf(ImmutableNavigableMap.class, row);
                    assertEquals(List.of("id", "n"), new ArrayList<>(((Map<?, ?>) row).keySet()));
                }, () -> {
                    final Object row = DynamoDBExecutor.toList(queryResult, ImmutableNavigableSet.class).get(0);
                    assertInstanceOf(ImmutableNavigableSet.class, row);
                    assertEquals(List.of("2", "a"), new ArrayList<>((Collection<?>) row));
                }, () -> {
                    final Object row = DynamoDBExecutor.toList(new ScanResult().withItems(List.of(item)), 0, 1, ImmutableList.class).get(0);
                    assertInstanceOf(ImmutableList.class, row);
                    assertEquals(List.of("a", "2"), row);
                }, () -> {
                    final Object row = executor.scan(new ScanRequest(table), ImmutableSortedMap.class).first().orElseNull();
                    assertInstanceOf(ImmutableSortedMap.class, row);
                    assertEquals(expectedMap, row);
                }, () -> {
                    final Object row = executor.batchGetItem(keys, ImmutableMap.class).get(table).get(0);
                    assertInstanceOf(ImmutableMap.class, row);
                    assertEquals(expectedMap, row);
                }, () -> assertEquals(TreeMap.class, executor.getItem(table, key, TreeMap.class).getClass()),
                () -> assertEquals(LinkedList.class, DynamoDBExecutor.toList(queryResult, LinkedList.class).get(0).getClass()),
                () -> assertEquals(TreeSet.class, executor.list(new QueryRequest(table), TreeSet.class).get(0).getClass()),
                () -> assertEquals(HashMap.class, DynamoDBExecutor.toList(queryResult, Map.class).get(0).getClass()),
                () -> assertEquals(ArrayList.class, DynamoDBExecutor.toList(queryResult, List.class).get(0).getClass()),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toList(queryResult, EnumMap.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.getItem(table, key, AbstractQueue.class)),
                () -> assertEquals(expectedMap, DynamoDBExecutor.toList(queryResult, ImmutableBiMap.class).getFirst()),
                () -> assertEquals(List.of("a", "2"), new ArrayList<>(DynamoDBExecutor.toList(queryResult, ImmutableCollection.class).getFirst())),
                () -> assertTrue(DynamoDBExecutor.toList(new QueryResult().withItems(new ArrayList<>()), EnumMap.class).isEmpty()));
    }

    @Test
    public void testList_WithExclusiveStartKeyStopsAfterSinglePageEvenWithLastEvaluatedKey() {
        final Map<String, AttributeValue> startKey = Map.of("id", new AttributeValue("start"));
        final Map<String, AttributeValue> nextKey = Map.of("id", new AttributeValue("next"));
        final QueryRequest request = new QueryRequest("T").withExclusiveStartKey(startKey);
        when(mockDynamoDBClient.query(request)).thenReturn(new QueryResult().withItems(List.of(idItem("1"))).withLastEvaluatedKey(nextKey));

        final List<Map<String, Object>> rows = executor.list(request);

        assertEquals(1, rows.size());
        assertEquals("1", rows.get(0).get("id"));
        verify(mockDynamoDBClient, times(1)).query(any(QueryRequest.class));
    }

    // ---- Helpers & fixtures ----

    private static Map<String, AttributeValue> idItem(final String id) {
        final Map<String, AttributeValue> row = new LinkedHashMap<>();
        row.put("id", new AttributeValue().withS(id));
        return row;
    }

    private static Map<String, AttributeValue> filledRow(final int size) {
        final Map<String, AttributeValue> item = new LinkedHashMap<>();
        for (int i = 0; i < size; i++) {
            item.put("column" + i, new AttributeValue().withS("value"));
        }
        return item;
    }

    @SuppressWarnings("rawtypes")
    private static void assertRetriedFirstPage(final Iterator<Map> iter) {
        assertThrows(AmazonServiceException.class, iter::hasNext);
        assertTrue(iter.hasNext());
        assertEquals("1", iter.next().get("id"));
        assertFalse(iter.hasNext());
    }

    @Entity
    public static class AnnotatedMapRow extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }

    public abstract static class AbstractRowMap extends HashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }

    @Table("RecordTable")
    public record RecordRow(@Id String id, int count) {
    }

    public static class PartialConstructorBean {
        private String id;
        private int count;

        public PartialConstructorBean(final String id) {
            this.id = id;
        }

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
}
