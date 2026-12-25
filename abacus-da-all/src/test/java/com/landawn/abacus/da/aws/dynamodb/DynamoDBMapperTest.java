package com.landawn.abacus.da.aws.dynamodb;

import static com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.READABLE;
import static com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.UNREADABLE;
import static com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.idOf;
import static com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.nameOf;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;

import com.amazonaws.services.dynamodbv2.model.AttributeAction;
import com.amazonaws.services.dynamodbv2.model.AttributeValue;
import com.amazonaws.services.dynamodbv2.model.AttributeValueUpdate;
import com.amazonaws.services.dynamodbv2.model.BatchGetItemRequest;
import com.amazonaws.services.dynamodbv2.model.BatchGetItemResult;
import com.amazonaws.services.dynamodbv2.model.BatchWriteItemRequest;
import com.amazonaws.services.dynamodbv2.model.BatchWriteItemResult;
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
import com.landawn.abacus.da.aws.dynamodb.DynamoDBExecutor.Filters;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.AbstractDoc;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.AliasDoc;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.Doc;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.EntityMapDoc;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.JpaStyle;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.MapDoc;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.Rec;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Fraction;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.stream.Stream;

public class DynamoDBMapperTest extends DynamoDBExecutorTestSupport {

    // Construction and configuration

    /**
     * Regression test for bug in DynamoDBExecutor.Mapper.createBatchPutRequest:
     * it previously used toItem(entity) (always CAMEL_CASE) instead of
     * toItem(entity, namingPolicy), so batchPutItem ignored the mapper's configured
     * NamingPolicy while putItem/updateItem honored it. This produced inconsistent
     * attribute names (e.g. "firstName" vs "first_name") for the same entity.
     */
    @org.junit.jupiter.api.Test
    public void test_mapper_nullEntityArgs_throwIAE() {
        final DynamoDBExecutor.Mapper<com.landawn.abacus.da.Account> mapper = executor.mapper(com.landawn.abacus.da.Account.class, "account",
                com.landawn.abacus.util.NamingPolicy.CAMEL_CASE);

        // Entity methods: guarded at the createKey/toItem chokepoints (was NPE).
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class, () -> mapper.getItem((com.landawn.abacus.da.Account) null));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class, () -> mapper.putItem((com.landawn.abacus.da.Account) null));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class, () -> mapper.updateItem((com.landawn.abacus.da.Account) null));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class, () -> mapper.deleteItem((com.landawn.abacus.da.Account) null));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class, () -> mapper.batchGetItem((List<com.landawn.abacus.da.Account>) null));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class, () -> mapper.batchPutItem((List<com.landawn.abacus.da.Account>) null));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class, () -> mapper.batchDeleteItem((List<com.landawn.abacus.da.Account>) null));
    }

    @org.junit.jupiter.api.Test
    public void test_mapper_nullRequestArgs_throwIAE() {
        final DynamoDBExecutor.Mapper<com.landawn.abacus.da.Account> mapper = executor.mapper(com.landawn.abacus.da.Account.class, "account",
                com.landawn.abacus.util.NamingPolicy.CAMEL_CASE);

        // Request-object methods: guarded at the check* chokepoints (was NPE).
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> mapper.getItem((com.amazonaws.services.dynamodbv2.model.GetItemRequest) null));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class, () -> mapper.stream((QueryRequest) null));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class, () -> mapper.scan((ScanRequest) null));
    }

    @Test
    public void testMapperBatchPutItemRespectsNamingPolicy() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class, "TestTable", NamingPolicy.SNAKE_CASE);

        TestEntity entity = new TestEntity();
        entity.setId("123");
        entity.setFirstName("John");

        // Mapper.batchPutItem -> createBatchPutRequest returns a Map, so the Map overload of batchWriteItem is invoked.
        when(mockDynamoDBClient.batchWriteItem(any(Map.class))).thenReturn(new BatchWriteItemResult());

        mapper.batchPutItem(List.of(entity));

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Map<String, List<WriteRequest>>> captor = ArgumentCaptor.forClass(Map.class);
        verify(mockDynamoDBClient).batchWriteItem(captor.capture());

        Map<String, AttributeValue> writtenItem = captor.getValue().get("TestTable").get(0).getPutRequest().getItem();

        // With SNAKE_CASE the attribute must be "first_name", not the CAMEL_CASE "firstName".
        assertTrue(writtenItem.containsKey("first_name"), "Expected snake_case attribute name 'first_name' but got: " + writtenItem.keySet());
        assertEquals("John", writtenItem.get("first_name").getS());
        assertEquals("123", writtenItem.get("id").getS());
    }

    @Test
    public void testMapperConstructor_NonBeanMessageNamesClassOnce() {
        final IllegalArgumentException notBean = assertThrows(IllegalArgumentException.class, () -> executor.mapper(Integer.class, "t", null));
        assertEquals("java.lang.Integer is not an entity class with getter/setter method", notBean.getMessage());

        final IllegalArgumentException nested = assertThrows(IllegalArgumentException.class,
                () -> executor.mapper(BlankKeyValue.class, "t", NamingPolicy.CAMEL_CASE));
        assertEquals(BlankKeyValue.class.getCanonicalName() + " is not an entity class with getter/setter method", nested.getMessage());
    }

    /**
     * Regression test for bug in DynamoDBExecutor.Mapper.createKey: it computed the
     * key attribute name as the raw Java field name (or @Column override) without
     * applying the configured NamingPolicy. Mapper.putItem honored NamingPolicy via
     * toItem(entity, namingPolicy), so a SNAKE_CASE mapper wrote "user_id" but the
     * subsequent getItem/deleteItem/updateItem/batch* looked up "userId" — the row
     * was unreachable through the mapper API once persisted.
     */
    @Test
    public void testMapperCreateKeyRespectsNamingPolicy() {
        DynamoDBExecutor.Mapper<TestEntityWithUserId> mapper = executor.mapper(TestEntityWithUserId.class, "TestTable", NamingPolicy.SNAKE_CASE);

        TestEntityWithUserId entity = new TestEntityWithUserId();
        entity.setUserId("u123");

        when(mockDynamoDBClient.getItem(any(String.class), any(Map.class))).thenReturn(new GetItemResult());

        mapper.getItem(entity);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Map<String, AttributeValue>> keyCaptor = ArgumentCaptor.forClass(Map.class);
        verify(mockDynamoDBClient).getItem(any(String.class), keyCaptor.capture());

        Map<String, AttributeValue> capturedKey = keyCaptor.getValue();

        // With SNAKE_CASE the key attribute must be "user_id" (matching what putItem writes),
        // not the raw field name "userId". Before the fix, the captured key was "userId".
        assertTrue(capturedKey.containsKey("user_id"), "Expected snake_case key attribute 'user_id' but got: " + capturedKey.keySet());
        assertEquals("u123", capturedKey.get("user_id").getS());
    }

    // Factories and insert operations

    @Test
    public void testMapperBatchPutItem() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);

        List<TestEntity> entities = new ArrayList<>();
        TestEntity entity = new TestEntity();
        entity.setId("123");
        entities.add(entity);

        BatchWriteItemResult batchWriteItemResult = new BatchWriteItemResult();

        when(mockDynamoDBClient.batchWriteItem(any(Map.class))).thenReturn(batchWriteItemResult);

        BatchWriteItemResult result = mapper.batchPutItem(entities);

        assertNotNull(result);
    }

    @Test
    public void testMapperGetItem_StringArrayPropRoundTripsThroughPutItem() {
        DynamoDBExecutor.Mapper<ObjectArrayPropsEntity> mapper = executor.mapper(ObjectArrayPropsEntity.class);
        ObjectArrayPropsEntity entity = new ObjectArrayPropsEntity();
        entity.setId("id-1");
        entity.setTags(new String[] { "red", "green" });

        when(mockDynamoDBClient.putItem(eq("TestTable"), any())).thenReturn(new PutItemResult());
        mapper.putItem(entity);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Map<String, AttributeValue>> itemCaptor = ArgumentCaptor.forClass(Map.class);
        verify(mockDynamoDBClient).putItem(eq("TestTable"), itemCaptor.capture());

        when(mockDynamoDBClient.getItem(eq("TestTable"), any())).thenReturn(new GetItemResult().withItem(itemCaptor.getValue()));

        assertArrayEquals(new String[] { "red", "green" }, mapper.getItem(entity).getTags());
    }

    @Test
    public void testMapperPutItem() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);

        TestEntity entity = new TestEntity();
        entity.setId("123");
        entity.setName("Test");

        PutItemResult putItemResult = new PutItemResult();

        when(mockDynamoDBClient.putItem(eq("TestTable"), any(Map.class))).thenReturn(putItemResult);

        PutItemResult result = mapper.putItem(entity);

        assertNotNull(result);
    }

    // Mapper.putItem(PutItemRequest) with no tableName set
    @Test
    public void testMapperPutItemRequest_NoTableNameSet() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);
        PutItemRequest req = new PutItemRequest().withItem(Map.of("id", new AttributeValue().withS("p2")));
        when(mockDynamoDBClient.putItem(any(PutItemRequest.class))).thenReturn(new PutItemResult());

        PutItemResult result = mapper.putItem(req);
        assertNotNull(result);
        assertEquals("TestTable", req.getTableName());
    }

    // Mapper.putItem(entity, returnValues)
    @Test
    public void testMapperPutItemWithReturnValues() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);
        TestEntity entity = new TestEntity();
        entity.setId("p1");
        when(mockDynamoDBClient.putItem(eq("TestTable"), any(Map.class), eq("ALL_OLD"))).thenReturn(new PutItemResult());

        PutItemResult result = mapper.putItem(entity, "ALL_OLD");
        assertNotNull(result);
    }

    // Updates and deletes

    @Test
    public void testMapperBatchDeleteItem() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);

        List<TestEntity> entities = new ArrayList<>();
        TestEntity entity = new TestEntity();
        entity.setId("123");
        entities.add(entity);

        BatchWriteItemResult batchWriteItemResult = new BatchWriteItemResult();

        when(mockDynamoDBClient.batchWriteItem(any(Map.class))).thenReturn(batchWriteItemResult);

        BatchWriteItemResult result = mapper.batchDeleteItem(entities);

        assertNotNull(result);
    }

    // Mapper.batchWriteItem(BatchWriteItemRequest)
    @Test
    public void testMapperBatchWriteItemRequest_NoTableNameSet() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);
        BatchWriteItemRequest req = new BatchWriteItemRequest().withRequestItems(
                Map.of("TestTable", List.of(new WriteRequest().withPutRequest(new PutRequest().withItem(Map.of("id", new AttributeValue().withS("b1")))))));
        when(mockDynamoDBClient.batchWriteItem(req)).thenReturn(new BatchWriteItemResult());

        BatchWriteItemResult result = mapper.batchWriteItem(req);
        assertNotNull(result);
    }

    @Test
    public void testMapperDeleteItem() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);

        TestEntity entity = new TestEntity();
        entity.setId("123");

        DeleteItemResult deleteItemResult = new DeleteItemResult();

        when(mockDynamoDBClient.deleteItem(eq("TestTable"), any(Map.class))).thenReturn(deleteItemResult);

        DeleteItemResult result = mapper.deleteItem(entity);

        assertNotNull(result);
    }

    // Mapper.deleteItem(Map<String, AttributeValue>)
    @Test
    public void testMapperDeleteItemByKey() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);
        Map<String, AttributeValue> key = Map.of("id", new AttributeValue().withS("d2"));
        when(mockDynamoDBClient.deleteItem(eq("TestTable"), eq(key))).thenReturn(new DeleteItemResult());

        DeleteItemResult result = mapper.deleteItem(key);
        assertNotNull(result);
    }

    // Mapper.deleteItem(DeleteItemRequest)
    @Test
    public void testMapperDeleteItemRequest_NoTableNameSet() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);
        DeleteItemRequest req = new DeleteItemRequest().withKey(Map.of("id", new AttributeValue().withS("d3")));
        when(mockDynamoDBClient.deleteItem(any(DeleteItemRequest.class))).thenReturn(new DeleteItemResult());

        DeleteItemResult result = mapper.deleteItem(req);
        assertNotNull(result);
        assertEquals("TestTable", req.getTableName());
    }

    // Mapper.deleteItem(entity, returnValues)
    @Test
    public void testMapperDeleteItemWithReturnValues() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);
        TestEntity entity = new TestEntity();
        entity.setId("d1");
        when(mockDynamoDBClient.deleteItem(eq("TestTable"), any(Map.class), eq("ALL_OLD"))).thenReturn(new DeleteItemResult());

        DeleteItemResult result = mapper.deleteItem(entity, "ALL_OLD");
        assertNotNull(result);
    }

    // Mapper.getItem(GetItemRequest) with no tableName set (defaults to mapper's tableName)
    @Test
    public void testMapperGetItemRequest_NoTableNameSet() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);
        GetItemRequest req = new GetItemRequest().withKey(Map.of("id", new AttributeValue().withS("x")));
        when(mockDynamoDBClient.getItem(any(GetItemRequest.class))).thenReturn(new GetItemResult().withItem(Map.of("id", new AttributeValue().withS("x"))));

        TestEntity result = mapper.getItem(req);
        assertNotNull(result);
        assertEquals("TestTable", req.getTableName());
    }

    @Test
    public void testMapperUpdateItem() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);

        TestEntity entity = new TestEntity();
        entity.setId("123");
        entity.setName("Updated");

        UpdateItemResult updateItemResult = new UpdateItemResult();

        when(mockDynamoDBClient.updateItem(eq("TestTable"), any(Map.class), any(Map.class))).thenReturn(updateItemResult);

        UpdateItemResult result = mapper.updateItem(entity);
        assertNotNull(result);

        ArgumentCaptor<Map> keyCaptor = ArgumentCaptor.forClass(Map.class);
        ArgumentCaptor<Map> updatesCaptor = ArgumentCaptor.forClass(Map.class);
        verify(mockDynamoDBClient).updateItem(eq("TestTable"), keyCaptor.capture(), updatesCaptor.capture());

        Map<String, AttributeValue> key = keyCaptor.getValue();
        Map<String, AttributeValueUpdate> updates = updatesCaptor.getValue();
        assertTrue(key.containsKey("id"));
        assertTrue(!updates.containsKey("id"));
        assertTrue(updates.containsKey("name"));
    }

    // Mapper.updateItem(UpdateItemRequest) with no tableName set
    @Test
    public void testMapperUpdateItemRequest_NoTableNameSet() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);
        UpdateItemRequest req = new UpdateItemRequest().withKey(Map.of("id", new AttributeValue().withS("u2")));
        when(mockDynamoDBClient.updateItem(any(UpdateItemRequest.class))).thenReturn(new UpdateItemResult());

        UpdateItemResult result = mapper.updateItem(req);
        assertNotNull(result);
        assertEquals("TestTable", req.getTableName());
    }

    // Mapper.updateItem(entity, returnValues)
    @Test
    public void testMapperUpdateItemWithReturnValues() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);
        TestEntity entity = new TestEntity();
        entity.setId("u1");
        entity.setName("updated");
        when(mockDynamoDBClient.updateItem(eq("TestTable"), any(Map.class), any(Map.class), eq("ALL_NEW"))).thenReturn(new UpdateItemResult());

        UpdateItemResult result = mapper.updateItem(entity, "ALL_NEW");
        assertNotNull(result);

        ArgumentCaptor<Map> keyCaptor = ArgumentCaptor.forClass(Map.class);
        ArgumentCaptor<Map> updatesCaptor = ArgumentCaptor.forClass(Map.class);
        verify(mockDynamoDBClient).updateItem(eq("TestTable"), keyCaptor.capture(), updatesCaptor.capture(), eq("ALL_NEW"));

        Map<String, AttributeValue> key = keyCaptor.getValue();
        Map<String, AttributeValueUpdate> updates = updatesCaptor.getValue();
        assertTrue(key.containsKey("id"));
        assertTrue(!updates.containsKey("id"));
        assertTrue(updates.containsKey("name"));
    }

    // Queries and results

    @Test
    public void testMapperBatchGetItem() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);

        List<TestEntity> entities = new ArrayList<>();
        TestEntity entity1 = new TestEntity();
        entity1.setId("1");
        entities.add(entity1);
        TestEntity entity2 = new TestEntity();
        entity2.setId("2");
        entities.add(entity2);

        BatchGetItemResult batchGetItemResult = new BatchGetItemResult();
        Map<String, List<Map<String, AttributeValue>>> responses = new HashMap<>();
        List<Map<String, AttributeValue>> items = new ArrayList<>();
        Map<String, AttributeValue> item1 = new HashMap<>();
        item1.put("id", new AttributeValue().withS("1"));
        items.add(item1);
        Map<String, AttributeValue> item2 = new HashMap<>();
        item2.put("id", new AttributeValue().withS("2"));
        items.add(item2);
        responses.put("TestTable", items);
        batchGetItemResult.setResponses(responses);

        when(mockDynamoDBClient.batchGetItem(any(Map.class))).thenReturn(batchGetItemResult);

        List<TestEntity> result = mapper.batchGetItem(entities);

        assertNotNull(result);
        assertEquals(2, result.size());
        assertEquals("1", result.get(0).getId());
        assertEquals("2", result.get(1).getId());
    }

    // Mapper.batchGetItem with empty responses returns empty list
    @Test
    public void testMapperBatchGetItem_EmptyResponses() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);
        BatchGetItemResult emptyRes = new BatchGetItemResult();
        when(mockDynamoDBClient.batchGetItem(any(Map.class))).thenReturn(emptyRes);

        List<TestEntity> result = mapper.batchGetItem(List.of());
        assertNotNull(result);
        assertEquals(0, result.size());
    }

    // Mapper.batchGetItem(BatchGetItemRequest)
    @Test
    public void testMapperBatchGetItemRequest() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);
        BatchGetItemRequest req = new BatchGetItemRequest()
                .withRequestItems(Map.of("TestTable", new KeysAndAttributes().withKeys(List.of(Map.of("id", new AttributeValue().withS("b1"))))));
        BatchGetItemResult res = new BatchGetItemResult().withResponses(Map.of("TestTable", List.of(Map.of("id", new AttributeValue().withS("b1")))));
        when(mockDynamoDBClient.batchGetItem(req)).thenReturn(res);

        List<TestEntity> result = mapper.batchGetItem(req);
        assertNotNull(result);
        assertEquals(1, result.size());
    }

    // Mapper.batchGetItem(Collection, returnConsumedCapacity)
    @Test
    public void testMapperBatchGetItemWithReturnConsumedCapacity() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);
        TestEntity e1 = new TestEntity();
        e1.setId("1");

        BatchGetItemResult res = new BatchGetItemResult().withResponses(Map.of("TestTable", List.of(Map.of("id", new AttributeValue().withS("1")))));
        when(mockDynamoDBClient.batchGetItem(any(Map.class), eq("TOTAL"))).thenReturn(res);

        List<TestEntity> result = mapper.batchGetItem(List.of(e1), "TOTAL");
        assertNotNull(result);
        assertEquals(1, result.size());
    }

    @Test
    public void testMapperGetItem() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);

        TestEntity entity = new TestEntity();
        entity.setId("123");

        GetItemResult getItemResult = new GetItemResult();
        Map<String, AttributeValue> item = new HashMap<>();
        item.put("id", new AttributeValue().withS("123"));
        item.put("name", new AttributeValue().withS("Test"));
        getItemResult.setItem(item);

        when(mockDynamoDBClient.getItem(eq("TestTable"), any(Map.class))).thenReturn(getItemResult);

        TestEntity result = mapper.getItem(entity);

        assertNotNull(result);
        assertEquals("123", result.getId());
        assertEquals("Test", result.getName());
    }

    // Mapper.getItem(Map<String, AttributeValue>)
    @Test
    public void testMapperGetItemByKey() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);
        Map<String, AttributeValue> key = Map.of("id", new AttributeValue().withS("abc"));
        GetItemResult res = new GetItemResult().withItem(Map.of("id", new AttributeValue().withS("abc")));
        when(mockDynamoDBClient.getItem(eq("TestTable"), eq(key))).thenReturn(res);

        TestEntity result = mapper.getItem(key);
        assertNotNull(result);
        assertEquals("abc", result.getId());
    }

    // Mapper.getItem(entity, consistentRead) - new overload not yet tested
    @Test
    public void testMapperGetItemWithConsistentRead() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);
        TestEntity entity = new TestEntity();
        entity.setId("123");

        GetItemResult res = new GetItemResult().withItem(Map.of("id", new AttributeValue().withS("123")));
        when(mockDynamoDBClient.getItem(eq("TestTable"), any(Map.class), eq(Boolean.TRUE))).thenReturn(res);

        TestEntity result = mapper.getItem(entity, Boolean.TRUE);
        assertNotNull(result);
        assertEquals("123", result.getId());
    }

    @Test
    public void testMapperList() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);

        QueryRequest queryRequest = new QueryRequest().withTableName("TestTable");

        QueryResult queryResult = new QueryResult();
        List<Map<String, AttributeValue>> items = new ArrayList<>();
        Map<String, AttributeValue> item = new HashMap<>();
        item.put("id", new AttributeValue().withS("123"));
        items.add(item);
        queryResult.setItems(items);

        when(mockDynamoDBClient.query(queryRequest)).thenReturn(queryResult);

        List<TestEntity> result = mapper.list(queryRequest);

        assertNotNull(result);
        assertEquals(1, result.size());
    }

    @Test
    public void testMapperQuery() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);

        QueryRequest queryRequest = new QueryRequest().withTableName("TestTable");

        QueryResult queryResult = new QueryResult();
        List<Map<String, AttributeValue>> items = new ArrayList<>();
        Map<String, AttributeValue> item = new HashMap<>();
        item.put("id", new AttributeValue().withS("123"));
        items.add(item);
        queryResult.setItems(items);

        when(mockDynamoDBClient.query(queryRequest)).thenReturn(queryResult);

        Dataset result = mapper.query(queryRequest);

        assertNotNull(result);
        assertEquals(1, result.size());
    }

    @Test
    public void testMapperScan() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);

        ScanRequest scanRequest = new ScanRequest().withTableName("TestTable");

        ScanResult scanResult = new ScanResult();
        List<Map<String, AttributeValue>> items = new ArrayList<>();
        Map<String, AttributeValue> item = new HashMap<>();
        item.put("id", new AttributeValue().withS("123"));
        items.add(item);
        scanResult.setItems(items);

        when(mockDynamoDBClient.scan(any(ScanRequest.class))).thenReturn(scanResult);

        Stream<TestEntity> stream = mapper.scan(scanRequest);

        assertNotNull(stream);
        assertEquals(1, stream.count());
    }

    @Test
    public void testMapperScan_EmptyAttributesToGetOmitsLegacyProjection() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);
        when(mockDynamoDBClient.scan(any(ScanRequest.class))).thenReturn(new ScanResult().withItems(new ArrayList<>()));

        assertEquals(0, mapper.scan(List.of()).count());
        assertEquals(0, mapper.scan(List.of(), Filters.notNull("id")).count());

        ArgumentCaptor<ScanRequest> captor = ArgumentCaptor.forClass(ScanRequest.class);
        verify(mockDynamoDBClient, times(2)).scan(captor.capture());

        for (ScanRequest sent : captor.getAllValues()) {
            assertEquals("TestTable", sent.getTableName());
            assertNull(sent.getAttributesToGet());
        }
    }

    // Mapper.scan(attributesToGet) overload
    @Test
    public void testMapperScanWithAttributes() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);
        ScanResult res = new ScanResult().withItems(List.of(Map.of("id", new AttributeValue().withS("s1"))));
        when(mockDynamoDBClient.scan(any(ScanRequest.class))).thenReturn(res);

        Stream<TestEntity> stream = mapper.scan(List.of("id"));
        assertNotNull(stream);
        assertEquals(1, stream.count());
    }

    // Mapper.scan(attributesToGet, scanFilter)
    @Test
    public void testMapperScanWithAttrsAndFilter() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);
        ScanResult res = new ScanResult().withItems(List.of(Map.of("id", new AttributeValue().withS("s3"))));
        when(mockDynamoDBClient.scan(any(ScanRequest.class))).thenReturn(res);

        Stream<TestEntity> stream = mapper.scan(List.of("id"), Filters.eq("status", "active"));
        assertNotNull(stream);
        assertEquals(1, stream.count());
    }

    // Mapper.scan(scanFilter)
    @Test
    public void testMapperScanWithFilter() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);
        ScanResult res = new ScanResult().withItems(List.of(Map.of("id", new AttributeValue().withS("s2"))));
        when(mockDynamoDBClient.scan(any(ScanRequest.class))).thenReturn(res);

        Stream<TestEntity> stream = mapper.scan(Filters.eq("status", "active"));
        assertNotNull(stream);
        assertEquals(1, stream.count());
    }

    @Test
    public void testMapperStream() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);

        QueryRequest queryRequest = new QueryRequest().withTableName("TestTable");

        QueryResult queryResult = new QueryResult();
        List<Map<String, AttributeValue>> items = new ArrayList<>();
        Map<String, AttributeValue> item = new HashMap<>();
        item.put("id", new AttributeValue().withS("123"));
        items.add(item);
        queryResult.setItems(items);

        when(mockDynamoDBClient.query(any(QueryRequest.class))).thenReturn(queryResult);

        Stream<TestEntity> stream = mapper.stream(queryRequest);

        assertNotNull(stream);
        assertEquals(1, stream.count());
    }

    // Additional contracts

    /** Invalid entity IDs must fail locally instead of producing a rejected DynamoDB request. */
    @Test
    public void testMapperRejectsMissingAndEmptyKeyValues() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);
        TestEntity entity = new TestEntity();

        assertThrows(IllegalArgumentException.class, () -> mapper.getItem(entity));
        assertThrows(IllegalArgumentException.class, () -> mapper.putItem(entity));
        assertThrows(IllegalArgumentException.class, () -> mapper.batchPutItem(List.of(entity)));

        entity.setId("");
        assertThrows(IllegalArgumentException.class, () -> mapper.getItem(entity));
        assertThrows(IllegalArgumentException.class, () -> mapper.putItem(entity));

        entity.setId("valid-id");
        assertThrows(IllegalArgumentException.class, () -> mapper.updateItem(entity));
    }

    @Test
    public void testMapper_NullKeyMapThrowsIAE() {
        final DynamoDBExecutor.Mapper<TestEntityWithUserId> mapper = executor.mapper(TestEntityWithUserId.class);

        assertThrows(IllegalArgumentException.class, () -> mapper.getItem((Map<String, AttributeValue>) null));
        assertThrows(IllegalArgumentException.class, () -> mapper.deleteItem((Map<String, AttributeValue>) null));
    }

    // The mapper() messages concatenated the Class object itself, rendering "Entity class class com...$NoTableEntity" and
    // "class java.lang.Integer is not an entity class"; they now name the class by its canonical name.
    @Test
    public void testMapper_ErrorMessagesNameClassOnce() {
        final IllegalArgumentException noTable = assertThrows(IllegalArgumentException.class, () -> executor.mapper(NoTableEntity.class));
        assertTrue(noTable.getMessage().startsWith("Entity class " + com.landawn.abacus.util.ClassUtil.getCanonicalClassName(NoTableEntity.class) + " must"),
                noTable.getMessage());
        org.junit.jupiter.api.Assertions.assertFalse(noTable.getMessage().contains("class class"), noTable.getMessage());

        final IllegalArgumentException notBean = assertThrows(IllegalArgumentException.class, () -> executor.mapper(Integer.class, "t", null));
        assertTrue(notBean.getMessage().startsWith("java.lang.Integer is not an entity class"), notBean.getMessage());
    }

    @Test
    public void testMapper_NoTableAnnotationThrows() {
        assertThrows(IllegalArgumentException.class, () -> executor.mapper(NoTableEntity.class));
    }

    // Tests for Mapper inner class
    @Test
    public void testMapperCreation() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);
        assertNotNull(mapper);
    }

    @Test
    public void testMapperSupportsCompositePrimaryKeyAndRejectsMoreThanTwoIds() {
        final DynamoDBExecutor.Mapper<CompositeKeyEntity> mapper = executor.mapper(CompositeKeyEntity.class);
        final CompositeKeyEntity entity = new CompositeKeyEntity();
        entity.setPartitionId("tenant-1");
        entity.setSortId("item-9");
        when(mockDynamoDBClient.getItem(eq("TestTable"), any(Map.class))).thenReturn(new GetItemResult());

        mapper.getItem(entity);

        @SuppressWarnings("unchecked")
        final ArgumentCaptor<Map<String, AttributeValue>> keyCaptor = ArgumentCaptor.forClass(Map.class);
        verify(mockDynamoDBClient).getItem(eq("TestTable"), keyCaptor.capture());
        assertEquals("tenant-1", keyCaptor.getValue().get("partitionId").getS());
        assertEquals("item-9", keyCaptor.getValue().get("sortId").getS());
        assertThrows(IllegalArgumentException.class, () -> executor.mapper(ThreeKeyEntity.class));
        assertThrows(IllegalArgumentException.class, () -> executor.mapper(CompositeKeyNameCollisionEntity.class, "TestTable", NamingPolicy.SNAKE_CASE));
    }

    @Test
    public void testMapperWithWrongTableName() {
        DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);

        GetItemRequest request = new GetItemRequest().withTableName("WrongTable").withKey(Map.of("id", new AttributeValue().withS("123")));

        assertThrows(IllegalArgumentException.class, () -> {
            mapper.getItem(request);
        });
    }

    // Entity used to exercise mapper() failure when @Table is missing
    public static class NoTableEntity {
        @com.landawn.abacus.annotation.Id
        private String id;

        public String getId() {
            return id;
        }

        public void setId(String id) {
            this.id = id;
        }
    }

    @com.landawn.abacus.annotation.Table(name = "TestTable")
    private static class CompositeKeyEntity {
        @com.landawn.abacus.annotation.Id
        private String partitionId;
        @com.landawn.abacus.annotation.Id
        private String sortId;

        public String getPartitionId() {
            return partitionId;
        }

        public void setPartitionId(final String partitionId) {
            this.partitionId = partitionId;
        }

        public String getSortId() {
            return sortId;
        }

        public void setSortId(final String sortId) {
            this.sortId = sortId;
        }
    }

    @com.landawn.abacus.annotation.Table(name = "TestTable")
    private static class ThreeKeyEntity {
        @com.landawn.abacus.annotation.Id
        private String firstId;
        @com.landawn.abacus.annotation.Id
        private String secondId;
        @com.landawn.abacus.annotation.Id
        private String thirdId;

        public String getFirstId() {
            return firstId;
        }

        public void setFirstId(final String firstId) {
            this.firstId = firstId;
        }

        public String getSecondId() {
            return secondId;
        }

        public void setSecondId(final String secondId) {
            this.secondId = secondId;
        }

        public String getThirdId() {
            return thirdId;
        }

        public void setThirdId(final String thirdId) {
            this.thirdId = thirdId;
        }
    }

    @com.landawn.abacus.annotation.Table(name = "TestTable")
    private static class TestEntityWithUserId {
        @com.landawn.abacus.annotation.Id
        private String userId;
        private String firstName;

        public String getUserId() {
            return userId;
        }

        public void setUserId(String userId) {
            this.userId = userId;
        }

        public String getFirstName() {
            return firstName;
        }

        public void setFirstName(String firstName) {
            this.firstName = firstName;
        }
    }

    private static class CompositeKeyNameCollisionEntity {
        @com.landawn.abacus.annotation.Id
        private String partitionKey;
        @com.landawn.abacus.annotation.Id
        private String partition_key;

        public String getPartitionKey() {
            return partitionKey;
        }

        public void setPartitionKey(final String partitionKey) {
            this.partitionKey = partitionKey;
        }

        public String getPartition_key() {
            return partition_key;
        }

        public void setPartition_key(final String partition_key) {
            this.partition_key = partition_key;
        }
    }

    @Test
    public void testMapperRejectsEntityAnnotatedMapSubclass() {
        final String expected = MapRowEntity.class.getCanonicalName() + " is not an entity class with getter/setter method";

        assertAll(() -> assertEquals(expected, assertThrows(IllegalArgumentException.class, () -> executor.mapper(MapRowEntity.class, "T", null)).getMessage()),
                () -> assertEquals(expected, assertThrows(IllegalArgumentException.class, () -> executor.mapper(MapRowEntity.class)).getMessage()),
                () -> assertTrue(assertThrows(IllegalArgumentException.class, () -> executor.mapper(EntityMapWithoutTable.class)).getMessage()
                        .contains("is not an entity class")),
                () -> assertNotNull(executor.mapper(TestEntity.class, "T", null)));
        verifyNoInteractions(mockDynamoDBClient);
    }

    @Test
    public void testMapper_UnreadableEntityDoesNotMutateRequestTableName() {
        final DynamoDBExecutor.Mapper<UnreadableEntity> mapper = executor.mapper(UnreadableEntity.class, "T", NamingPolicy.CAMEL_CASE);

        final GetItemRequest getReq = new GetItemRequest().withKey(DynamoDBExecutor.asKey("id", "k1"));
        final QueryRequest listReq = new QueryRequest();
        final QueryRequest queryReq = new QueryRequest();
        final QueryRequest streamReq = new QueryRequest();
        final ScanRequest scanReq = new ScanRequest();

        assertThrows(IllegalArgumentException.class, () -> mapper.getItem(getReq));
        assertThrows(IllegalArgumentException.class, () -> mapper.list(listReq));
        assertThrows(IllegalArgumentException.class, () -> mapper.query(queryReq));
        assertThrows(IllegalArgumentException.class, () -> mapper.stream(streamReq));
        assertThrows(IllegalArgumentException.class, () -> mapper.scan(scanReq));

        assertNull(getReq.getTableName());
        assertNull(listReq.getTableName());
        assertNull(queryReq.getTableName());
        assertNull(streamReq.getTableName());
        assertNull(scanReq.getTableName());
        verifyNoInteractions(mockDynamoDBClient);
    }

    @Test
    public void testMapper_RequestTableValidationAndBlankScanTableName() {
        final String mismatch = "Table name mismatch: request has 'Other' but mapper expects 'TestTable'";
        final DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);
        final Map<String, AttributeValue> key = DynamoDBExecutor.asKey("id", "1");

        assertEquals(mismatch,
                assertThrows(IllegalArgumentException.class, () -> mapper.getItem(new GetItemRequest().withTableName("Other").withKey(key))).getMessage());
        assertEquals(mismatch,
                assertThrows(IllegalArgumentException.class, () -> mapper.putItem(new PutItemRequest().withTableName("Other").withItem(key))).getMessage());
        assertEquals(mismatch,
                assertThrows(IllegalArgumentException.class, () -> mapper.updateItem(new UpdateItemRequest().withTableName("Other").withKey(key)))
                        .getMessage());
        assertEquals(mismatch,
                assertThrows(IllegalArgumentException.class, () -> mapper.deleteItem(new DeleteItemRequest().withTableName("Other").withKey(key)))
                        .getMessage());

        final GetItemResult getResult = new GetItemResult().withItem(Map.of("id", s("1")));
        final PutItemResult putResult = new PutItemResult();
        final UpdateItemResult updateResult = new UpdateItemResult();
        final DeleteItemResult deleteResult = new DeleteItemResult();
        when(mockDynamoDBClient.getItem(any(GetItemRequest.class))).thenReturn(getResult);
        when(mockDynamoDBClient.putItem(any(PutItemRequest.class))).thenReturn(putResult);
        when(mockDynamoDBClient.updateItem(any(UpdateItemRequest.class))).thenReturn(updateResult);
        when(mockDynamoDBClient.deleteItem(any(DeleteItemRequest.class))).thenReturn(deleteResult);
        when(mockDynamoDBClient.scan(any(ScanRequest.class))).thenReturn(new ScanResult());

        assertEquals("1", mapper.getItem(new GetItemRequest().withTableName("TestTable").withKey(key)).getId());
        assertSame(putResult, mapper.putItem(new PutItemRequest().withTableName("TestTable").withItem(key)));
        assertSame(updateResult, mapper.updateItem(new UpdateItemRequest().withTableName("TestTable").withKey(key)));
        assertSame(deleteResult, mapper.deleteItem(new DeleteItemRequest().withTableName("TestTable").withKey(key)));

        final ScanRequest scanRequest = new ScanRequest();
        try (Stream<TestEntity> rows = mapper.scan(scanRequest)) {
            assertFalse(rows.iterator().hasNext());
        }
        assertEquals("TestTable", scanRequest.getTableName());
        final ArgumentCaptor<ScanRequest> sentScan = ArgumentCaptor.forClass(ScanRequest.class);
        verify(mockDynamoDBClient).scan(sentScan.capture());
        assertEquals("TestTable", sentScan.getValue().getTableName());
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void testMapper_BatchGetItemEmptyAndTableLookup() {
        final DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);
        final TestEntity key = new TestEntity();
        key.setId("k1");

        when(mockDynamoDBClient.batchGetItem(ArgumentMatchers.<Map<String, KeysAndAttributes>> any(), eq("TOTAL"))).thenReturn(new BatchGetItemResult());
        when(mockDynamoDBClient.batchGetItem(any(BatchGetItemRequest.class))).thenReturn(new BatchGetItemResult());

        final List<TestEntity> byEntities = mapper.batchGetItem(List.of(key), "TOTAL");
        final List<TestEntity> byRequest = mapper.batchGetItem(new BatchGetItemRequest());
        assertEquals(ArrayList.class, byEntities.getClass());
        assertEquals(ArrayList.class, byRequest.getClass());
        assertTrue(byEntities.isEmpty());
        assertTrue(byRequest.isEmpty());

        final Map<String, List<Map<String, AttributeValue>>> otherOnly = new LinkedHashMap<>();
        otherOnly.put("OtherTable", List.of(Map.of("id", s("wrong"))));
        final Map<String, List<Map<String, AttributeValue>>> otherFirst = new LinkedHashMap<>(otherOnly);
        otherFirst.put("TestTable", List.of(Map.of("id", s("right"), "name", s("Alice"))));

        when(mockDynamoDBClient.batchGetItem(anyMap())).thenReturn(new BatchGetItemResult().withResponses(otherOnly));
        when(mockDynamoDBClient.batchGetItem(any(BatchGetItemRequest.class))).thenReturn(new BatchGetItemResult().withResponses(otherOnly));
        assertTrue(mapper.batchGetItem(List.of(key)).isEmpty());
        assertTrue(mapper.batchGetItem(new BatchGetItemRequest()).isEmpty());

        when(mockDynamoDBClient.batchGetItem(anyMap(), eq("TOTAL"))).thenReturn(new BatchGetItemResult().withResponses(otherOnly))
                .thenReturn(new BatchGetItemResult().withResponses(otherFirst))
                .thenReturn(new BatchGetItemResult().withResponses(Map.of()));
        when(mockDynamoDBClient.batchGetItem(anyMap())).thenReturn(new BatchGetItemResult().withResponses(otherFirst));

        assertEquals(List.of(), mapper.batchGetItem(List.of(key), "TOTAL"));
        final List<TestEntity> found = mapper.batchGetItem(List.of(key), "TOTAL");
        assertEquals(1, found.size());
        assertEquals("right", found.get(0).getId());
        assertEquals("Alice", found.get(0).getName());
        assertEquals(List.of(), mapper.batchGetItem(List.of(key), "TOTAL"));
        assertEquals(List.of("right"), mapper.batchGetItem(List.of(key)).stream().map(TestEntity::getId).toList());
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void testMapper_SinglePassEncodingSubclassFallbackConventionIdAndFractionKey() {
        when(mockDynamoDBClient.putItem(eq("TestTable"), anyMap())).thenReturn(new PutItemResult());
        when(mockDynamoDBClient.updateItem(eq("TestTable"), anyMap(), anyMap())).thenReturn(new UpdateItemResult());

        final DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class, "TestTable", NamingPolicy.NO_CHANGE);
        final SubTestEntity sub = new SubTestEntity();
        sub.setId("sub-1");
        sub.setName("Alice");
        sub.setExtra("bonus");

        mapper.putItem(sub);
        final ArgumentCaptor<Map<String, AttributeValue>> putCaptor = (ArgumentCaptor) ArgumentCaptor.forClass(Map.class);
        verify(mockDynamoDBClient).putItem(eq("TestTable"), putCaptor.capture());
        assertEquals("bonus", putCaptor.getValue().get("extra").getS());

        mapper.updateItem(sub);
        final ArgumentCaptor<Map<String, AttributeValueUpdate>> updateCaptor = (ArgumentCaptor) ArgumentCaptor.forClass(Map.class);
        verify(mockDynamoDBClient).updateItem(eq("TestTable"), anyMap(), updateCaptor.capture());
        assertFalse(updateCaptor.getValue().containsKey("id"));
        assertEquals("Alice", updateCaptor.getValue().get("name").getValue().getS());
        assertEquals("bonus", updateCaptor.getValue().get("extra").getValue().getS());

        final DynamoDBExecutor.Mapper<ConventionIdEntity> conventionMapper = executor.mapper(ConventionIdEntity.class);
        final ConventionIdEntity keyOnly = new ConventionIdEntity();
        keyOnly.setId("k1");
        when(mockDynamoDBClient.getItem(eq("ConventionTable"), any(Map.class))).thenReturn(new GetItemResult());
        final ConventionIdEntity missing = conventionMapper.getItem(keyOnly);
        final ArgumentCaptor<Map<String, AttributeValue>> keyCaptor = ArgumentCaptor.forClass(Map.class);
        verify(mockDynamoDBClient).getItem(eq("ConventionTable"), keyCaptor.capture());

        final DynamoDBExecutor.Mapper<TestEntity> testMapper = executor.mapper(TestEntity.class);
        final DynamoDBExecutor.Mapper<TestEntity> otherMapper = executor.mapper(TestEntity.class, "OtherTable", null);
        final QueryRequest shared = new QueryRequest().withKeyConditionExpression("id = :id").withExpressionAttributeValues(Map.of(":id", s("1")));
        when(mockDynamoDBClient.query(any(QueryRequest.class))).thenReturn(new QueryResult().withItems(new ArrayList<>()));
        final List<TestEntity> firstRows = testMapper.list(shared);

        assertAll(() -> assertNull(missing), () -> assertEquals(Map.of("id", s("k1")), keyCaptor.getValue()), () -> assertTrue(firstRows.isEmpty()),
                () -> assertEquals("TestTable", shared.getTableName()),
                () -> assertEquals("Table name mismatch: request has 'TestTable' but mapper expects 'OtherTable'",
                        assertThrows(IllegalArgumentException.class, () -> otherMapper.list(shared)).getMessage()));

        final DynamoDBExecutor.Mapper<FractionEntity> fractionMapper = executor.mapper(FractionEntity.class, "FractionTable", NamingPolicy.CAMEL_CASE);
        final FractionEntity entity = new FractionEntity();
        entity.setId(Fraction.of(1, 3));
        entity.setRatio(Fraction.of(3, 4));
        final Map<String, AttributeValue> stored = new LinkedHashMap<>();
        stored.put("id", s("1/3"));
        stored.put("ratio", s("3/4"));
        when(mockDynamoDBClient.getItem(eq("FractionTable"), any())).thenReturn(new GetItemResult().withItem(stored));
        final FractionEntity read = fractionMapper.getItem(entity);
        fractionMapper.putItem(entity);

        final ArgumentCaptor<Map<String, AttributeValue>> fracKey = ArgumentCaptor.forClass(Map.class);
        verify(mockDynamoDBClient).getItem(eq("FractionTable"), fracKey.capture());
        final ArgumentCaptor<Map<String, AttributeValue>> fracItem = ArgumentCaptor.forClass(Map.class);
        verify(mockDynamoDBClient).putItem(eq("FractionTable"), fracItem.capture());
        assertAll(() -> assertEquals(s("1/3"), fracKey.getValue().get("id")), () -> assertEquals(s("1/3"), fracItem.getValue().get("id")),
                () -> assertEquals(s("3/4"), fracItem.getValue().get("ratio")), () -> assertEquals(Fraction.of(1, 3), read.getId()),
                () -> assertEquals(Fraction.of(3, 4), read.getRatio()));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testMapper_RecordWithHelperGettersRoundTrip() {
        when(mockDynamoDBClient.putItem(anyString(), anyMap())).thenReturn(new PutItemResult());
        final DynamoDBExecutor.Mapper<Rec> mapper = executor.mapper(Rec.class, "T", NamingPolicy.CAMEL_CASE);
        final Rec record = new Rec("i", 3);

        mapper.putItem(record);

        final ArgumentCaptor<Map<String, AttributeValue>> items = ArgumentCaptor.forClass(Map.class);
        verify(mockDynamoDBClient).putItem(eq("T"), items.capture());
        final Map<String, AttributeValue> stored = new LinkedHashMap<>(items.getValue());
        assertEquals(Map.of("id", s("i"), "n", n("3"), "label", s("i#3"), "when", s("2020-01-02")), stored);

        when(mockDynamoDBClient.getItem(eq("T"), anyMap())).thenReturn(new GetItemResult().withItem(stored));
        assertEquals(record, mapper.getItem(record));

        stored.put("when", new AttributeValue().withM(Map.of("year", n("2020"), "month", n("1"), "day", n("2"))));
        stored.put("label", new AttributeValue().withL(s("x")));
        assertEquals(record, mapper.getItem(record));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testMapper_MapSubclassInstancesWriteEntriesAndBeanAliasIsStillRefused() {
        when(mockDynamoDBClient.putItem(anyString(), anyMap())).thenReturn(new PutItemResult());
        when(mockDynamoDBClient.putItem(anyString(), anyMap(), any(String.class))).thenReturn(new PutItemResult());
        when(mockDynamoDBClient.updateItem(anyString(), anyMap(), anyMap())).thenReturn(new UpdateItemResult());
        when(mockDynamoDBClient.batchWriteItem(anyMap())).thenReturn(new BatchWriteItemResult());

        final Map<String, AttributeValue> expectedItem = Map.of("id", s("k"), "x", n("1"), "y", s("v"));
        final DynamoDBExecutor.Mapper<Doc> mapper = executor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE);

        mapper.putItem(mapDoc(new MapDoc()));
        mapper.putItem(mapDoc(new EntityMapDoc()));
        final ArgumentCaptor<Map<String, AttributeValue>> puts = ArgumentCaptor.forClass(Map.class);
        verify(mockDynamoDBClient, times(2)).putItem(eq("T"), puts.capture());
        assertEquals(expectedItem, puts.getAllValues().get(0));
        assertEquals(expectedItem, puts.getAllValues().get(1));

        mapper.putItem(mapDoc(new MapDoc()), "ALL_OLD");
        final ArgumentCaptor<Map<String, AttributeValue>> rvPuts = ArgumentCaptor.forClass(Map.class);
        verify(mockDynamoDBClient).putItem(eq("T"), rvPuts.capture(), eq("ALL_OLD"));
        assertEquals(expectedItem, rvPuts.getValue());

        mapper.batchPutItem(List.of(mapDoc(new MapDoc()), mapDoc(new EntityMapDoc())));
        final ArgumentCaptor<Map<String, List<WriteRequest>>> batchRequests = ArgumentCaptor.forClass(Map.class);
        verify(mockDynamoDBClient).batchWriteItem(batchRequests.capture());
        final List<WriteRequest> writes = batchRequests.getValue().get("T");
        assertEquals(expectedItem, writes.get(0).getPutRequest().getItem());
        assertEquals(expectedItem, writes.get(1).getPutRequest().getItem());

        mapper.updateItem(mapDoc(new MapDoc()));
        mapper.updateItem(mapDoc(new EntityMapDoc()));
        final ArgumentCaptor<Map<String, AttributeValue>> keys = ArgumentCaptor.forClass(Map.class);
        final ArgumentCaptor<Map<String, AttributeValueUpdate>> updates = ArgumentCaptor.forClass(Map.class);
        verify(mockDynamoDBClient, times(2)).updateItem(eq("T"), keys.capture(), updates.capture());
        assertEquals(Map.of("id", s("k")), keys.getAllValues().get(0));
        assertEquals(Map.of("x", new AttributeValueUpdate(n("1"), AttributeAction.PUT), "y", new AttributeValueUpdate(s("v"), AttributeAction.PUT)),
                updates.getAllValues().get(0));
        assertEquals(Set.of("x", "y"), updates.getAllValues().get(1).keySet());

        final AliasDoc aliasDoc = new AliasDoc();
        aliasDoc.setId("k");
        aliasDoc.setName("n");
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> mapper.putItem(aliasDoc)),
                () -> assertThrows(IllegalArgumentException.class, () -> mapper.updateItem(aliasDoc)),
                () -> assertThrows(IllegalArgumentException.class, () -> mapper.batchPutItem(List.of(aliasDoc))));
    }

    @Test
    public void testMapper_ReadableClassesReadAndUnreadableClassesWriteButRefuseReads() {
        when(mockDynamoDBClient.getItem(anyString(), anyMap())).thenReturn(new GetItemResult().withItem(Map.of("id", s("k"), "name", s("Ann"))));
        final List<Executable> readableChecks = new ArrayList<>();
        for (final Class<?> cls : READABLE) {
            readableChecks.add(() -> {
                final DynamoDBExecutor.Mapper<?> mapper = executor.mapper(cls, "T", NamingPolicy.CAMEL_CASE);
                for (int i = 0; i < 2; i++) {
                    final Object read = mapper.getItem(Map.of("id", s("k")));
                    assertEquals("k", idOf(read), cls.getSimpleName());
                    assertEquals("Ann", nameOf(read), cls.getSimpleName());
                }
            });
        }
        readableChecks.add(() -> assertNotNull(executor.mapper(AbstractDoc.class, "T", NamingPolicy.CAMEL_CASE)));
        readableChecks.add(() -> assertThrows(UnsupportedOperationException.class, () -> DynamoDBExecutor.toEntity(Map.of("id", s("k")), AbstractDoc.class)));
        assertAll(readableChecks);

        when(mockDynamoDBClient.putItem(anyString(), anyMap())).thenReturn(new PutItemResult());
        when(mockDynamoDBClient.updateItem(anyString(), anyMap(), anyMap())).thenReturn(new UpdateItemResult());
        when(mockDynamoDBClient.batchWriteItem(anyMap())).thenReturn(new BatchWriteItemResult());

        final DynamoDBExecutor.Mapper<JpaStyle> jpaMapper = executor.mapper(JpaStyle.class);
        final JpaStyle doc = new JpaStyle("k", "Ann", 0);
        jpaMapper.putItem(doc);
        jpaMapper.batchPutItem(List.of(doc));
        jpaMapper.updateItem(doc);
        jpaMapper.deleteItem(doc);
        jpaMapper.batchDeleteItem(List.of(doc));
        final int sent = mockingDetails(mockDynamoDBClient).getInvocations().size();

        final Map<String, Condition> noFilter = new HashMap<>();
        final List<Executable> reads = List.of(() -> jpaMapper.getItem(doc), () -> jpaMapper.getItem(doc, true), () -> jpaMapper.getItem(Map.of("id", s("k"))),
                () -> jpaMapper.getItem(new GetItemRequest().withKey(Map.of("id", s("k")))), () -> jpaMapper.batchGetItem(List.of(doc)),
                () -> jpaMapper.batchGetItem(List.of(doc), "NONE"),
                () -> jpaMapper.batchGetItem(new BatchGetItemRequest().withRequestItems(Map.of("J", new KeysAndAttributes().withKeys(Map.of("id", s("k")))))),
                () -> jpaMapper.list(new QueryRequest()), () -> jpaMapper.query(new QueryRequest()), () -> jpaMapper.stream(new QueryRequest()),
                () -> jpaMapper.scan(List.of("id")), () -> jpaMapper.scan(noFilter), () -> jpaMapper.scan(List.of("id"), noFilter),
                () -> jpaMapper.scan(new ScanRequest()));
        final List<Executable> unreadableChecks = new ArrayList<>();
        for (final Executable read : reads) {
            unreadableChecks.add(() -> {
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, read);
                assertTrue(e.getMessage().contains("JpaStyle") && e.getMessage().contains("setters"), e.getMessage());
            });
        }
        assertAll(unreadableChecks);
        assertEquals(sent, mockingDetails(mockDynamoDBClient).getInvocations().size());

        final List<Executable> remedyChecks = new ArrayList<>();
        for (final Class<?> cls : UNREADABLE) {
            remedyChecks.add(() -> {
                final DynamoDBExecutor.Mapper<?> mapper = executor.mapper(cls, "T", NamingPolicy.CAMEL_CASE);
                for (int i = 0; i < 2; i++) {
                    final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> mapper.getItem(Map.of("id", s("k"))),
                            cls.getSimpleName());
                    assertTrue(e.getMessage().contains(cls.getSimpleName()) && e.getMessage().contains("setters"), e.getMessage());
                    assertTrue(e.getMessage().contains("no no-args constructor that can be invoked"), e.getMessage());
                }
                assertThrows(UnsupportedOperationException.class, () -> DynamoDBExecutor.toEntity(Map.of("id", s("k")), cls), cls.getSimpleName());
                assertThrows(UnsupportedOperationException.class, () -> DynamoDBExecutor.toEntity(new LinkedHashMap<>(), cls), cls.getSimpleName());
            });
        }
        assertAll(remedyChecks);
        assertEquals(Map.of("id", s("k"), "name", s("Ann")), DynamoDBExecutor.toItem(new JpaStyle("k", "Ann", 0)));
    }

    private static AttributeValue s(final String value) {
        return new AttributeValue().withS(value);
    }

    private static AttributeValue n(final String value) {
        return new AttributeValue().withN(value);
    }

    private static <T extends MapDoc> T mapDoc(final T doc) {
        doc.setId("k");
        doc.setName("bean-name-is-not-written");
        doc.put("id", "entry-id-is-replaced-by-the-validated-key");
        doc.put("x", 1);
        doc.put("y", "v");
        return doc;
    }

    @Entity
    @Table(name = "T")
    public static class MapRowEntity extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;

        @Id
        private String id;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }
    }

    @Entity
    public static class EntityMapWithoutTable extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }

    @Table(name = "TestTable")
    public static class SubTestEntity extends TestEntity {
        private String extra;

        public String getExtra() {
            return extra;
        }

        public void setExtra(final String extra) {
            this.extra = extra;
        }
    }

    @Table(name = "ConventionTable")
    public static class ConventionIdEntity {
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

    @Table(name = "FractionTable")
    public static class FractionEntity {
        @Id
        private Fraction id;
        private Fraction ratio;
        private Integer count;

        public Fraction getId() {
            return id;
        }

        public void setId(final Fraction id) {
            this.id = id;
        }

        public Fraction getRatio() {
            return ratio;
        }

        public void setRatio(final Fraction ratio) {
            this.ratio = ratio;
        }

        public Integer getCount() {
            return count;
        }

        public void setCount(final Integer count) {
            this.count = count;
        }
    }

    public static class UnreadableEntity {
        @Id
        private String id;
        private String name;

        public UnreadableEntity(final String id, final String name, final int extra) {
            this.id = id;
            this.name = name;
        }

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
