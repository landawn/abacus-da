package com.landawn.abacus.da.aws.dynamodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;

import com.amazonaws.services.dynamodbv2.AmazonDynamoDBClient;

import com.amazonaws.services.dynamodbv2.model.AttributeValue;
import com.amazonaws.services.dynamodbv2.model.AttributeValueUpdate;
import com.amazonaws.services.dynamodbv2.model.BatchGetItemRequest;
import com.amazonaws.services.dynamodbv2.model.BatchWriteItemRequest;
import com.amazonaws.services.dynamodbv2.model.BatchWriteItemResult;
import com.amazonaws.services.dynamodbv2.model.Condition;
import com.amazonaws.services.dynamodbv2.model.DeleteItemRequest;
import com.amazonaws.services.dynamodbv2.model.DeleteItemResult;
import com.amazonaws.services.dynamodbv2.model.GetItemRequest;
import com.amazonaws.services.dynamodbv2.model.KeysAndAttributes;
import com.amazonaws.services.dynamodbv2.model.PutItemRequest;
import com.amazonaws.services.dynamodbv2.model.PutItemResult;
import com.amazonaws.services.dynamodbv2.model.QueryRequest;
import com.amazonaws.services.dynamodbv2.model.ScanRequest;
import com.amazonaws.services.dynamodbv2.model.UpdateItemRequest;
import com.amazonaws.services.dynamodbv2.model.UpdateItemResult;
import com.amazonaws.services.dynamodbv2.model.WriteRequest;
import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.ContinuableFuture;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.Throwables;
import com.landawn.abacus.util.stream.Stream;

public class AsyncDynamoDBExecutorTest extends MockitoTestBase {

    @Mock
    private DynamoDBExecutor mockDynamoDBExecutor;

    @Mock
    private AsyncExecutor mockAsyncExecutor;

    private AsyncDynamoDBExecutor asyncExecutor;

    @BeforeEach
    public void setUp() throws InterruptedException, ExecutionException {
        asyncExecutor = new AsyncDynamoDBExecutor(mockDynamoDBExecutor, mockAsyncExecutor);

        // Configure mock async executor to execute synchronously for testing
        when(mockAsyncExecutor.execute(any(Throwables.Runnable.class))).thenAnswer(invocation -> {
            Throwables.Runnable<?> task = invocation.getArgument(0);
            task.run();
            return ContinuableFuture.completed(null);
        });
        when(mockAsyncExecutor.execute(any(Callable.class))).thenAnswer(invocation -> {
            Callable<?> task = invocation.getArgument(0);
            return ContinuableFuture.completed(task.call());
        });
    }

    // Factories and insert operations

    @Test
    public void testPutItem() throws InterruptedException, ExecutionException {
        String tableName = "TestTable";
        Map<String, AttributeValue> item = new HashMap<>();
        item.put("id", new AttributeValue().withS("123"));

        PutItemResult expectedResult = new PutItemResult();

        when(mockDynamoDBExecutor.putItem(tableName, item)).thenReturn(expectedResult);

        ContinuableFuture<PutItemResult> future = asyncExecutor.putItem(tableName, item);
        PutItemResult result = future.get();

        assertNotNull(result);
        verify(mockDynamoDBExecutor, times(1)).putItem(tableName, item);
    }

    @Test
    public void testPutItemWithRequest() throws InterruptedException, ExecutionException {
        PutItemRequest request = new PutItemRequest();

        PutItemResult expectedResult = new PutItemResult();

        when(mockDynamoDBExecutor.putItem(request)).thenReturn(expectedResult);

        ContinuableFuture<PutItemResult> future = asyncExecutor.putItem(request);
        PutItemResult result = future.get();

        assertNotNull(result);
        verify(mockDynamoDBExecutor, times(1)).putItem(request);
    }

    @Test
    public void testPutItemWithReturnValues() throws InterruptedException, ExecutionException {
        String tableName = "TestTable";
        Map<String, AttributeValue> item = new HashMap<>();
        item.put("id", new AttributeValue().withS("123"));
        String returnValues = "ALL_OLD";

        PutItemResult expectedResult = new PutItemResult();

        when(mockDynamoDBExecutor.putItem(tableName, item, returnValues)).thenReturn(expectedResult);

        ContinuableFuture<PutItemResult> future = asyncExecutor.putItem(tableName, item, returnValues);
        PutItemResult result = future.get();

        assertNotNull(result);
        verify(mockDynamoDBExecutor, times(1)).putItem(tableName, item, returnValues);
    }

    // Updates and deletes

    @Test
    public void testDeleteItem() throws InterruptedException, ExecutionException {
        String tableName = "TestTable";
        Map<String, AttributeValue> key = Map.of("id", new AttributeValue().withS("123"));

        DeleteItemResult expectedResult = new DeleteItemResult();

        when(mockDynamoDBExecutor.deleteItem(tableName, key)).thenReturn(expectedResult);

        ContinuableFuture<DeleteItemResult> future = asyncExecutor.deleteItem(tableName, key);
        DeleteItemResult result = future.get();

        assertNotNull(result);
        verify(mockDynamoDBExecutor, times(1)).deleteItem(tableName, key);
    }

    @Test
    public void testDeleteItemWithRequest() throws InterruptedException, ExecutionException {
        DeleteItemRequest request = new DeleteItemRequest();

        DeleteItemResult expectedResult = new DeleteItemResult();

        when(mockDynamoDBExecutor.deleteItem(request)).thenReturn(expectedResult);

        ContinuableFuture<DeleteItemResult> future = asyncExecutor.deleteItem(request);
        DeleteItemResult result = future.get();

        assertNotNull(result);
        verify(mockDynamoDBExecutor, times(1)).deleteItem(request);
    }

    @Test
    public void testDeleteItemWithReturnValues() throws InterruptedException, ExecutionException {
        String tableName = "TestTable";
        Map<String, AttributeValue> key = Map.of("id", new AttributeValue().withS("123"));
        String returnValues = "ALL_OLD";

        DeleteItemResult expectedResult = new DeleteItemResult();

        when(mockDynamoDBExecutor.deleteItem(tableName, key, returnValues)).thenReturn(expectedResult);

        ContinuableFuture<DeleteItemResult> future = asyncExecutor.deleteItem(tableName, key, returnValues);
        DeleteItemResult result = future.get();

        assertNotNull(result);
        verify(mockDynamoDBExecutor, times(1)).deleteItem(tableName, key, returnValues);
    }

    @Test
    public void testUpdateItem() throws InterruptedException, ExecutionException {
        String tableName = "TestTable";
        Map<String, AttributeValue> key = Map.of("id", new AttributeValue().withS("123"));
        Map<String, AttributeValueUpdate> attributeUpdates = new HashMap<>();

        UpdateItemResult expectedResult = new UpdateItemResult();

        when(mockDynamoDBExecutor.updateItem(tableName, key, attributeUpdates)).thenReturn(expectedResult);

        ContinuableFuture<UpdateItemResult> future = asyncExecutor.updateItem(tableName, key, attributeUpdates);
        UpdateItemResult result = future.get();

        assertNotNull(result);
        verify(mockDynamoDBExecutor, times(1)).updateItem(tableName, key, attributeUpdates);
    }

    @Test
    public void testUpdateItemWithRequest() throws InterruptedException, ExecutionException {
        UpdateItemRequest request = new UpdateItemRequest();

        UpdateItemResult expectedResult = new UpdateItemResult();

        when(mockDynamoDBExecutor.updateItem(request)).thenReturn(expectedResult);

        ContinuableFuture<UpdateItemResult> future = asyncExecutor.updateItem(request);
        UpdateItemResult result = future.get();

        assertNotNull(result);
        verify(mockDynamoDBExecutor, times(1)).updateItem(request);
    }

    @Test
    public void testUpdateItemWithReturnValues() throws InterruptedException, ExecutionException {
        String tableName = "TestTable";
        Map<String, AttributeValue> key = Map.of("id", new AttributeValue().withS("123"));
        Map<String, AttributeValueUpdate> attributeUpdates = new HashMap<>();
        String returnValues = "ALL_NEW";

        UpdateItemResult expectedResult = new UpdateItemResult();

        when(mockDynamoDBExecutor.updateItem(tableName, key, attributeUpdates, returnValues)).thenReturn(expectedResult);

        ContinuableFuture<UpdateItemResult> future = asyncExecutor.updateItem(tableName, key, attributeUpdates, returnValues);
        UpdateItemResult result = future.get();

        assertNotNull(result);
        verify(mockDynamoDBExecutor, times(1)).updateItem(tableName, key, attributeUpdates, returnValues);
    }

    // Queries and results

    @Test
    public void testBatchGetItem() throws InterruptedException, ExecutionException {
        Map<String, KeysAndAttributes> requestItems = new HashMap<>();
        KeysAndAttributes keysAndAttributes = new KeysAndAttributes();
        keysAndAttributes.setKeys(List.of(Map.of("id", new AttributeValue().withS("1"))));
        requestItems.put("TestTable", keysAndAttributes);

        Map<String, List<Map<String, Object>>> expectedResult = new HashMap<>();
        expectedResult.put("TestTable", List.of(Map.of("id", "1")));

        when(mockDynamoDBExecutor.batchGetItem(requestItems)).thenReturn(expectedResult);

        ContinuableFuture<Map<String, List<Map<String, Object>>>> future = asyncExecutor.batchGetItem(requestItems);
        Map<String, List<Map<String, Object>>> result = future.get();

        assertNotNull(result);
        assertEquals(1, result.size());
        assertTrue(result.containsKey("TestTable"));
        verify(mockDynamoDBExecutor, times(1)).batchGetItem(requestItems);
    }

    @Test
    public void testBatchGetItemWithRequest() throws InterruptedException, ExecutionException {
        BatchGetItemRequest request = new BatchGetItemRequest();

        Map<String, List<Map<String, Object>>> expectedResult = new HashMap<>();

        when(mockDynamoDBExecutor.batchGetItem(request)).thenReturn(expectedResult);

        ContinuableFuture<Map<String, List<Map<String, Object>>>> future = asyncExecutor.batchGetItem(request);
        Map<String, List<Map<String, Object>>> result = future.get();

        assertNotNull(result);
        verify(mockDynamoDBExecutor, times(1)).batchGetItem(request);
    }

    @Test
    public void testBatchGetItemWithRequestAndClass() throws InterruptedException, ExecutionException {
        BatchGetItemRequest request = new BatchGetItemRequest();
        Map<String, List<TestEntity>> expected = new HashMap<>();
        when(mockDynamoDBExecutor.batchGetItem(request, TestEntity.class)).thenReturn(expected);

        ContinuableFuture<Map<String, List<TestEntity>>> future = asyncExecutor.batchGetItem(request, TestEntity.class);
        assertNotNull(future.get());
        verify(mockDynamoDBExecutor, times(1)).batchGetItem(request, TestEntity.class);
    }

    @Test
    public void testBatchGetItemWithReturnConsumedCapacity() throws InterruptedException, ExecutionException {
        Map<String, KeysAndAttributes> requestItems = new HashMap<>();
        requestItems.put("TestTable", new KeysAndAttributes());
        String returnConsumedCapacity = "TOTAL";

        Map<String, List<Map<String, Object>>> expectedResult = new HashMap<>();

        when(mockDynamoDBExecutor.batchGetItem(requestItems, returnConsumedCapacity)).thenReturn(expectedResult);

        ContinuableFuture<Map<String, List<Map<String, Object>>>> future = asyncExecutor.batchGetItem(requestItems, returnConsumedCapacity);
        Map<String, List<Map<String, Object>>> result = future.get();

        assertNotNull(result);
        verify(mockDynamoDBExecutor, times(1)).batchGetItem(requestItems, returnConsumedCapacity);
    }

    @Test
    public void testBatchGetItemWithReturnConsumedCapacityAndClass() throws InterruptedException, ExecutionException {
        Map<String, KeysAndAttributes> requestItems = new HashMap<>();
        requestItems.put("TestTable", new KeysAndAttributes());
        Map<String, List<TestEntity>> expected = new HashMap<>();
        when(mockDynamoDBExecutor.batchGetItem(requestItems, "TOTAL", TestEntity.class)).thenReturn(expected);

        ContinuableFuture<Map<String, List<TestEntity>>> future = asyncExecutor.batchGetItem(requestItems, "TOTAL", TestEntity.class);
        assertNotNull(future.get());
        verify(mockDynamoDBExecutor, times(1)).batchGetItem(requestItems, "TOTAL", TestEntity.class);
    }

    @Test
    public void testBatchGetItemWithTargetClass() throws InterruptedException, ExecutionException {
        Map<String, KeysAndAttributes> requestItems = new HashMap<>();
        requestItems.put("TestTable", new KeysAndAttributes());

        Map<String, List<TestEntity>> expectedResult = new HashMap<>();

        when(mockDynamoDBExecutor.batchGetItem(requestItems, TestEntity.class)).thenReturn(expectedResult);

        ContinuableFuture<Map<String, List<TestEntity>>> future = asyncExecutor.batchGetItem(requestItems, TestEntity.class);
        Map<String, List<TestEntity>> result = future.get();

        assertNotNull(result);
        verify(mockDynamoDBExecutor, times(1)).batchGetItem(requestItems, TestEntity.class);
    }

    @Test
    public void testGetItemWithConsistentRead() throws InterruptedException, ExecutionException {
        String tableName = "TestTable";
        Map<String, AttributeValue> key = new HashMap<>();
        key.put("id", new AttributeValue().withS("123"));
        Boolean consistentRead = true;

        Map<String, Object> expectedResult = new HashMap<>();
        expectedResult.put("id", "123");

        when(mockDynamoDBExecutor.getItem(tableName, key, consistentRead)).thenReturn(expectedResult);

        ContinuableFuture<Map<String, Object>> future = asyncExecutor.getItem(tableName, key, consistentRead);
        Map<String, Object> result = future.get();

        assertNotNull(result);
        assertEquals("123", result.get("id"));
        verify(mockDynamoDBExecutor, times(1)).getItem(tableName, key, consistentRead);
    }

    @Test
    public void testGetItemWithConsistentReadAndTargetClass() throws InterruptedException, ExecutionException {
        String tableName = "TestTable";
        Map<String, AttributeValue> key = Map.of("id", new AttributeValue().withS("123"));
        Boolean consistentRead = true;

        TestEntity expectedEntity = new TestEntity();
        expectedEntity.setId("123");

        when(mockDynamoDBExecutor.getItem(tableName, key, consistentRead, TestEntity.class)).thenReturn(expectedEntity);

        ContinuableFuture<TestEntity> future = asyncExecutor.getItem(tableName, key, consistentRead, TestEntity.class);
        TestEntity result = future.get();

        assertNotNull(result);
        assertEquals("123", result.getId());
        verify(mockDynamoDBExecutor, times(1)).getItem(tableName, key, consistentRead, TestEntity.class);
    }

    @Test
    public void testGetItemWithRequest() throws InterruptedException, ExecutionException {
        GetItemRequest request = new GetItemRequest().withTableName("TestTable").withKey(Map.of("id", new AttributeValue().withS("123")));

        Map<String, Object> expectedResult = new HashMap<>();
        expectedResult.put("id", "123");

        when(mockDynamoDBExecutor.getItem(request)).thenReturn(expectedResult);

        ContinuableFuture<Map<String, Object>> future = asyncExecutor.getItem(request);
        Map<String, Object> result = future.get();

        assertNotNull(result);
        assertEquals("123", result.get("id"));
        verify(mockDynamoDBExecutor, times(1)).getItem(request);
    }

    @Test
    public void testGetItemWithRequestAndTargetClass() throws InterruptedException, ExecutionException {
        GetItemRequest request = new GetItemRequest().withTableName("TestTable").withKey(Map.of("id", new AttributeValue().withS("123")));

        TestEntity expectedEntity = new TestEntity();
        expectedEntity.setId("123");

        when(mockDynamoDBExecutor.getItem(request, TestEntity.class)).thenReturn(expectedEntity);

        ContinuableFuture<TestEntity> future = asyncExecutor.getItem(request, TestEntity.class);
        TestEntity result = future.get();

        assertNotNull(result);
        assertEquals("123", result.getId());
        verify(mockDynamoDBExecutor, times(1)).getItem(request, TestEntity.class);
    }

    @Test
    public void testGetItemWithTableNameAndKey() throws InterruptedException, ExecutionException {
        String tableName = "TestTable";
        Map<String, AttributeValue> key = new HashMap<>();
        key.put("id", new AttributeValue().withS("123"));

        Map<String, Object> expectedResult = new HashMap<>();
        expectedResult.put("id", "123");
        expectedResult.put("name", "Test");

        when(mockDynamoDBExecutor.getItem(tableName, key)).thenReturn(expectedResult);

        ContinuableFuture<Map<String, Object>> future = asyncExecutor.getItem(tableName, key);
        Map<String, Object> result = future.get();

        assertNotNull(result);
        assertEquals("123", result.get("id"));
        assertEquals("Test", result.get("name"));
        verify(mockDynamoDBExecutor, times(1)).getItem(tableName, key);
    }

    @Test
    public void testGetItemWithTargetClass() throws InterruptedException, ExecutionException {
        String tableName = "TestTable";
        Map<String, AttributeValue> key = Map.of("id", new AttributeValue().withS("123"));

        TestEntity expectedEntity = new TestEntity();
        expectedEntity.setId("123");
        expectedEntity.setName("Test");

        when(mockDynamoDBExecutor.getItem(tableName, key, TestEntity.class)).thenReturn(expectedEntity);

        ContinuableFuture<TestEntity> future = asyncExecutor.getItem(tableName, key, TestEntity.class);
        TestEntity result = future.get();

        assertNotNull(result);
        assertEquals("123", result.getId());
        assertEquals("Test", result.getName());
        verify(mockDynamoDBExecutor, times(1)).getItem(tableName, key, TestEntity.class);
    }

    // Pins that typed async reads go through the sync row conversion, so a getter-only property inherited from an
    // @Entity superclass (written by toItem) is skipped on read instead of failing the item with UnsupportedOperationException.
    @Test
    public void testGetItemWithTargetClass_inheritsSyncReadOnlyPropertySkip() throws Exception {
        final DynamoDBExecutorTestSupport.ReadOnlyPropSubEntity source = new DynamoDBExecutorTestSupport.ReadOnlyPropSubEntity();
        source.setId("id-1");
        source.setName("n");
        final Map<String, AttributeValue> item = DynamoDBExecutor.toItem(source);
        assertEquals("computed:id-1", item.get("computed").getS());

        final AmazonDynamoDBClient client = mock(AmazonDynamoDBClient.class);
        when(client.getItem(org.mockito.ArgumentMatchers.eq("TestTable"), any()))
                .thenReturn(new com.amazonaws.services.dynamodbv2.model.GetItemResult().withItem(item));
        final AsyncDynamoDBExecutor async = new DynamoDBExecutor(client).async();

        final DynamoDBExecutorTestSupport.ReadOnlyPropSubEntity result = async
                .getItem("TestTable", DynamoDBExecutor.asKey("id", "id-1"), DynamoDBExecutorTestSupport.ReadOnlyPropSubEntity.class)
                .get();

        assertEquals("id-1", result.getId());
        assertEquals("n", result.getName());
        assertEquals("computed:id-1", result.getComputed());
    }

    @Test
    public void testList() throws InterruptedException, ExecutionException {
        QueryRequest queryRequest = new QueryRequest();

        List<Map<String, Object>> expectedResult = new ArrayList<>();
        expectedResult.add(Map.of("id", "123"));

        when(mockDynamoDBExecutor.list(queryRequest)).thenReturn(expectedResult);

        ContinuableFuture<List<Map<String, Object>>> future = asyncExecutor.list(queryRequest);
        List<Map<String, Object>> result = future.get();

        assertNotNull(result);
        assertEquals(1, result.size());
        verify(mockDynamoDBExecutor, times(1)).list(queryRequest);
    }

    @Test
    public void testListWithTargetClass() throws InterruptedException, ExecutionException {
        QueryRequest queryRequest = new QueryRequest();

        List<TestEntity> expectedResult = new ArrayList<>();
        TestEntity entity = new TestEntity();
        entity.setId("123");
        expectedResult.add(entity);

        when(mockDynamoDBExecutor.list(queryRequest, TestEntity.class)).thenReturn(expectedResult);

        ContinuableFuture<List<TestEntity>> future = asyncExecutor.list(queryRequest, TestEntity.class);
        List<TestEntity> result = future.get();

        assertNotNull(result);
        assertEquals(1, result.size());
        assertEquals("123", result.get(0).getId());
        verify(mockDynamoDBExecutor, times(1)).list(queryRequest, TestEntity.class);
    }

    @Test
    public void testQuery() throws InterruptedException, ExecutionException {
        QueryRequest queryRequest = new QueryRequest();

        Dataset expectedResult = N.newEmptyDataset();

        when(mockDynamoDBExecutor.query(queryRequest)).thenReturn(expectedResult);

        ContinuableFuture<Dataset> future = asyncExecutor.query(queryRequest);
        Dataset result = future.get();

        assertNotNull(result);
        verify(mockDynamoDBExecutor, times(1)).query(queryRequest);
    }

    @Test
    public void testQueryWithTargetClass() throws InterruptedException, ExecutionException {
        QueryRequest queryRequest = new QueryRequest();

        Dataset expectedResult = N.newEmptyDataset();

        when(mockDynamoDBExecutor.query(queryRequest, TestEntity.class)).thenReturn(expectedResult);

        ContinuableFuture<Dataset> future = asyncExecutor.query(queryRequest, TestEntity.class);
        Dataset result = future.get();

        assertNotNull(result);
        verify(mockDynamoDBExecutor, times(1)).query(queryRequest, TestEntity.class);
    }

    // Pins that the async scan overloads delegate to the sync overloads instead of building their own ScanRequest, so they
    // inherit the sync fix: an empty attributesToGet list means "all attributes" (null on the wire), not an invalid empty list.
    @Test
    public void testScanWithEmptyAttributesToGet_inheritsSyncAllAttributesHandling() throws Exception {
        final com.amazonaws.services.dynamodbv2.AmazonDynamoDBClient client = org.mockito.Mockito
                .mock(com.amazonaws.services.dynamodbv2.AmazonDynamoDBClient.class);
        when(client.scan(any(ScanRequest.class)))
                .thenReturn(new com.amazonaws.services.dynamodbv2.model.ScanResult().withItems(List.of(Map.of("id", new AttributeValue("1")))));
        final AsyncDynamoDBExecutor async = new DynamoDBExecutor(client).async();

        assertEquals(1, async.scan("T", new ArrayList<>()).get().count());
        assertEquals(1, async.scan("T", new ArrayList<>(), (Map<String, Condition>) null).get().count());
        assertEquals(1, async.scan("T", new ArrayList<>(), Map.class).get().count());
        assertEquals(1, async.scan("T", new ArrayList<>(), (Map<String, Condition>) null, Map.class).get().count());

        final org.mockito.ArgumentCaptor<ScanRequest> captor = org.mockito.ArgumentCaptor.forClass(ScanRequest.class);
        verify(client, times(4)).scan(captor.capture());

        for (final ScanRequest request : captor.getAllValues()) {
            assertEquals("T", request.getTableName());
            org.junit.jupiter.api.Assertions.assertNull(request.getAttributesToGet());
        }
    }

    @Test
    public void testScanWithAllParameters() throws InterruptedException, ExecutionException {
        String tableName = "TestTable";
        List<String> attributesToGet = List.of("id", "name");
        Map<String, Condition> scanFilter = new HashMap<>();

        Stream<Map<String, Object>> expectedResult = Stream.just(Map.of("id", "123"));

        when(mockDynamoDBExecutor.scan(tableName, attributesToGet, scanFilter)).thenReturn(expectedResult);

        ContinuableFuture<Stream<Map<String, Object>>> future = asyncExecutor.scan(tableName, attributesToGet, scanFilter);
        Stream<Map<String, Object>> result = future.get();

        assertNotNull(result);
        assertEquals(1, result.count());
        verify(mockDynamoDBExecutor, times(1)).scan(tableName, attributesToGet, scanFilter);
    }

    @Test
    public void testScanWithAttrsFilterAndClass() throws InterruptedException, ExecutionException {
        List<String> attrs = List.of("id");
        Map<String, Condition> scanFilter = new HashMap<>();
        TestEntity entity = new TestEntity();
        entity.setId("123");
        Stream<TestEntity> expected = Stream.of(entity);
        when(mockDynamoDBExecutor.scan("TestTable", attrs, scanFilter, TestEntity.class)).thenReturn(expected);

        ContinuableFuture<Stream<TestEntity>> future = asyncExecutor.scan("TestTable", attrs, scanFilter, TestEntity.class);
        Stream<TestEntity> result = future.get();
        assertNotNull(result);
        assertEquals(1, result.count());
        verify(mockDynamoDBExecutor, times(1)).scan("TestTable", attrs, scanFilter, TestEntity.class);
    }

    @Test
    public void testScanWithFilterAndClass() throws InterruptedException, ExecutionException {
        Map<String, Condition> scanFilter = new HashMap<>();
        TestEntity entity = new TestEntity();
        entity.setId("123");
        Stream<TestEntity> expected = Stream.of(entity);
        when(mockDynamoDBExecutor.scan("TestTable", scanFilter, TestEntity.class)).thenReturn(expected);

        ContinuableFuture<Stream<TestEntity>> future = asyncExecutor.scan("TestTable", scanFilter, TestEntity.class);
        Stream<TestEntity> result = future.get();
        assertNotNull(result);
        assertEquals(1, result.count());
        verify(mockDynamoDBExecutor, times(1)).scan("TestTable", scanFilter, TestEntity.class);
    }

    @Test
    public void testScanWithRequest() throws InterruptedException, ExecutionException {
        ScanRequest scanRequest = new ScanRequest();

        Stream<Map<String, Object>> expectedResult = Stream.just(Map.of("id", "123"));

        when(mockDynamoDBExecutor.scan(scanRequest)).thenReturn(expectedResult);

        ContinuableFuture<Stream<Map<String, Object>>> future = asyncExecutor.scan(scanRequest);
        Stream<Map<String, Object>> result = future.get();

        assertNotNull(result);
        assertEquals(1, result.count());
        verify(mockDynamoDBExecutor, times(1)).scan(scanRequest);
    }

    @Test
    public void testScanWithRequestAndClass() throws InterruptedException, ExecutionException {
        ScanRequest scanRequest = new ScanRequest();
        TestEntity entity = new TestEntity();
        entity.setId("123");
        Stream<TestEntity> expected = Stream.of(entity);
        when(mockDynamoDBExecutor.scan(scanRequest, TestEntity.class)).thenReturn(expected);

        ContinuableFuture<Stream<TestEntity>> future = asyncExecutor.scan(scanRequest, TestEntity.class);
        Stream<TestEntity> result = future.get();
        assertNotNull(result);
        assertEquals(1, result.count());
        verify(mockDynamoDBExecutor, times(1)).scan(scanRequest, TestEntity.class);
    }

    @Test
    public void testScanWithTableNameAndAttributesToGet() throws InterruptedException, ExecutionException {
        String tableName = "TestTable";
        List<String> attributesToGet = List.of("id", "name");

        Stream<Map<String, Object>> expectedResult = Stream.just(Map.of("id", "123"));

        when(mockDynamoDBExecutor.scan(tableName, attributesToGet)).thenReturn(expectedResult);

        ContinuableFuture<Stream<Map<String, Object>>> future = asyncExecutor.scan(tableName, attributesToGet);
        Stream<Map<String, Object>> result = future.get();

        assertNotNull(result);
        assertEquals(1, result.count());
        verify(mockDynamoDBExecutor, times(1)).scan(tableName, attributesToGet);
    }

    @Test
    public void testScanWithTableNameAndScanFilter() throws InterruptedException, ExecutionException {
        String tableName = "TestTable";
        Map<String, Condition> scanFilter = new HashMap<>();

        Stream<Map<String, Object>> expectedResult = Stream.just(Map.of("id", "123"));

        when(mockDynamoDBExecutor.scan(tableName, scanFilter)).thenReturn(expectedResult);

        ContinuableFuture<Stream<Map<String, Object>>> future = asyncExecutor.scan(tableName, scanFilter);
        Stream<Map<String, Object>> result = future.get();

        assertNotNull(result);
        assertEquals(1, result.count());
        verify(mockDynamoDBExecutor, times(1)).scan(tableName, scanFilter);
    }

    @Test
    public void testScanWithTargetClass() throws InterruptedException, ExecutionException {
        String tableName = "TestTable";
        List<String> attributesToGet = List.of("id");

        TestEntity entity = new TestEntity();
        entity.setId("123");
        Stream<TestEntity> expectedResult = Stream.of(entity);

        when(mockDynamoDBExecutor.scan(tableName, attributesToGet, TestEntity.class)).thenReturn(expectedResult);

        ContinuableFuture<Stream<TestEntity>> future = asyncExecutor.scan(tableName, attributesToGet, TestEntity.class);
        Stream<TestEntity> result = future.get();

        assertNotNull(result);
        assertEquals(1, result.count());
        verify(mockDynamoDBExecutor, times(1)).scan(tableName, attributesToGet, TestEntity.class);
    }

    @Test
    public void testStream() throws InterruptedException, ExecutionException {
        QueryRequest queryRequest = new QueryRequest();

        Stream<Map<String, Object>> expectedResult = Stream.just(Map.of("id", "123"));

        when(mockDynamoDBExecutor.stream(queryRequest)).thenReturn(expectedResult);

        ContinuableFuture<Stream<Map<String, Object>>> future = asyncExecutor.stream(queryRequest);
        Stream<Map<String, Object>> result = future.get();

        assertNotNull(result);
        assertEquals(1, result.count());
        verify(mockDynamoDBExecutor, times(1)).stream(queryRequest);
    }

    @Test
    public void testStreamWithTargetClass() throws InterruptedException, ExecutionException {
        QueryRequest queryRequest = new QueryRequest();

        TestEntity entity = new TestEntity();
        entity.setId("123");
        Stream<TestEntity> expectedResult = Stream.of(entity);

        when(mockDynamoDBExecutor.stream(queryRequest, TestEntity.class)).thenReturn(expectedResult);

        ContinuableFuture<Stream<TestEntity>> future = asyncExecutor.stream(queryRequest, TestEntity.class);
        Stream<TestEntity> result = future.get();

        assertNotNull(result);
        assertEquals(1, result.count());
        verify(mockDynamoDBExecutor, times(1)).stream(queryRequest, TestEntity.class);
    }

    // Additional contracts

    @Test
    public void testNullRequestObjectThrowsSynchronouslyAsIAE() {
        final com.amazonaws.services.dynamodbv2.AmazonDynamoDBClient client = org.mockito.Mockito
                .mock(com.amazonaws.services.dynamodbv2.AmazonDynamoDBClient.class);
        final AsyncDynamoDBExecutor async = new DynamoDBExecutor(client).async();

        assertThrows(IllegalArgumentException.class, () -> async.getItem((GetItemRequest) null));
        assertThrows(IllegalArgumentException.class, () -> async.getItem((GetItemRequest) null, Map.class));
        assertThrows(IllegalArgumentException.class, () -> async.putItem((PutItemRequest) null));
        assertThrows(IllegalArgumentException.class, () -> async.batchWriteItem((BatchWriteItemRequest) null));
        assertThrows(IllegalArgumentException.class, () -> async.updateItem((UpdateItemRequest) null));
        assertThrows(IllegalArgumentException.class, () -> async.deleteItem((DeleteItemRequest) null));

        org.mockito.Mockito.verifyNoInteractions(client);

        // Also verify no background task is ever submitted to the backing AsyncExecutor on null requests.
        assertThrows(IllegalArgumentException.class, () -> asyncExecutor.getItem((GetItemRequest) null));
        assertThrows(IllegalArgumentException.class, () -> asyncExecutor.getItem((GetItemRequest) null, TestEntity.class));
        assertThrows(IllegalArgumentException.class, () -> asyncExecutor.putItem((PutItemRequest) null));
        assertThrows(IllegalArgumentException.class, () -> asyncExecutor.batchWriteItem((BatchWriteItemRequest) null));
        assertThrows(IllegalArgumentException.class, () -> asyncExecutor.updateItem((UpdateItemRequest) null));
        assertThrows(IllegalArgumentException.class, () -> asyncExecutor.deleteItem((DeleteItemRequest) null));

        verify(mockAsyncExecutor, times(0)).execute(any(Callable.class));
    }

    @Test
    public void testNullArguments_rejectedEagerlyWithIAE() {
        assertThrows(IllegalArgumentException.class, () -> asyncExecutor.getItem("T", new HashMap<>(), (Class<TestEntity>) null));
        assertThrows(IllegalArgumentException.class, () -> asyncExecutor.getItem("T", new HashMap<>(), Boolean.TRUE, (Class<TestEntity>) null));
        assertThrows(IllegalArgumentException.class, () -> asyncExecutor.getItem(new GetItemRequest(), (Class<TestEntity>) null));
        assertThrows(IllegalArgumentException.class, () -> asyncExecutor.batchGetItem((BatchGetItemRequest) null));
        assertThrows(IllegalArgumentException.class, () -> asyncExecutor.batchGetItem((BatchGetItemRequest) null, TestEntity.class));
        assertThrows(IllegalArgumentException.class, () -> asyncExecutor.list((QueryRequest) null));
        assertThrows(IllegalArgumentException.class, () -> asyncExecutor.list((QueryRequest) null, TestEntity.class));
        assertThrows(IllegalArgumentException.class, () -> asyncExecutor.query((QueryRequest) null));
        assertThrows(IllegalArgumentException.class, () -> asyncExecutor.query((QueryRequest) null, TestEntity.class));
        assertThrows(IllegalArgumentException.class, () -> asyncExecutor.stream((QueryRequest) null));
        assertThrows(IllegalArgumentException.class, () -> asyncExecutor.stream((QueryRequest) null, TestEntity.class));
        assertThrows(IllegalArgumentException.class, () -> asyncExecutor.scan((String) null, (List<String>) null));
        assertThrows(IllegalArgumentException.class, () -> asyncExecutor.scan((String) null, (Map<String, Condition>) null));
        assertThrows(IllegalArgumentException.class, () -> asyncExecutor.scan((String) null, (List<String>) null, (Map<String, Condition>) null));
        assertThrows(IllegalArgumentException.class, () -> asyncExecutor.scan((ScanRequest) null));
        assertThrows(IllegalArgumentException.class, () -> asyncExecutor.scan((ScanRequest) null, TestEntity.class));

        // Every guard fires on the calling thread, so no task was ever submitted to the async executor.
        verify(mockAsyncExecutor, times(0)).execute(any(Callable.class));
    }

    @Test
    public void testBatchWriteItem() throws InterruptedException, ExecutionException {
        Map<String, List<WriteRequest>> requestItems = new HashMap<>();

        BatchWriteItemResult expectedResult = new BatchWriteItemResult();

        when(mockDynamoDBExecutor.batchWriteItem(requestItems)).thenReturn(expectedResult);

        ContinuableFuture<BatchWriteItemResult> future = asyncExecutor.batchWriteItem(requestItems);
        BatchWriteItemResult result = future.get();

        assertNotNull(result);
        verify(mockDynamoDBExecutor, times(1)).batchWriteItem(requestItems);
    }

    @Test
    public void testBatchWriteItemWithRequest() throws InterruptedException, ExecutionException {
        BatchWriteItemRequest request = new BatchWriteItemRequest();

        BatchWriteItemResult expectedResult = new BatchWriteItemResult();

        when(mockDynamoDBExecutor.batchWriteItem(request)).thenReturn(expectedResult);

        ContinuableFuture<BatchWriteItemResult> future = asyncExecutor.batchWriteItem(request);
        BatchWriteItemResult result = future.get();

        assertNotNull(result);
        verify(mockDynamoDBExecutor, times(1)).batchWriteItem(request);
    }

    @Test
    public void testSync() throws InterruptedException, ExecutionException {
        DynamoDBExecutor syncExecutor = asyncExecutor.sync();
        assertNotNull(syncExecutor);
        assertEquals(mockDynamoDBExecutor, syncExecutor);
    }

    @Test
    public void testConstructor_NullArgumentsThrowIAE() {
        final AsyncExecutor syncRunner = new AsyncExecutor(Runnable::run);
        assertThrows(IllegalArgumentException.class, () -> new AsyncDynamoDBExecutor(null, syncRunner));
        assertThrows(IllegalArgumentException.class, () -> new AsyncDynamoDBExecutor(mockDynamoDBExecutor, null));
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    public void testPutItem_ConvertedEntitiesReachClient(final boolean withReturnValues) throws Exception {
        final AmazonDynamoDBClient client = mock(AmazonDynamoDBClient.class);
        final PutItemResult response = new PutItemResult();
        final Map<String, AttributeValue> expected = Map.of("id", new AttributeValue("a"), "firstName", new AttributeValue("Ada"));
        when(client.putItem("people", expected)).thenReturn(response);
        when(client.putItem("people", expected, "ALL_OLD")).thenReturn(response);
        final AsyncDynamoDBExecutor executor = new AsyncDynamoDBExecutor(new DynamoDBExecutor(client), new AsyncExecutor(Runnable::run));
        final Map<String, AttributeValue> item = DynamoDBExecutor.toItem(Map.of("id", "a", "firstName", "Ada"));
        final var future = withReturnValues ? executor.putItem("people", item, "ALL_OLD") : executor.putItem("people", item);
        assertSame(response, future.get());
        if (withReturnValues) {
            verify(client).putItem("people", expected, "ALL_OLD");
        } else {
            verify(client).putItem("people", expected);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    public void testPutItem_EntityWriteFailuresReportedThroughFuture(final boolean withReturnValues) {
        final AmazonDynamoDBClient client = mock(AmazonDynamoDBClient.class);
        final Map<String, AttributeValue> expected = Map.of("id", new AttributeValue("a"));
        final IllegalStateException failure = new IllegalStateException("write failed");
        when(client.putItem("people", expected)).thenThrow(failure);
        when(client.putItem("people", expected, "ALL_OLD")).thenThrow(failure);
        final AsyncDynamoDBExecutor executor = new AsyncDynamoDBExecutor(new DynamoDBExecutor(client), new AsyncExecutor(Runnable::run));
        final Map<String, AttributeValue> item = DynamoDBExecutor.toItem(Map.of("id", "a"));
        final var future = withReturnValues ? executor.putItem("people", item, "ALL_OLD") : executor.putItem("people", item);
        assertSame(failure, assertThrows(ExecutionException.class, future::get).getCause());
    }

    @Test
    public void testQueryWithClass_UnsupportedRowTypeThrownAtCallBeforeAnyRequest() throws Exception {
        final QueryRequest queryRequest = new QueryRequest().withTableName("T");
        final List<org.junit.jupiter.api.function.Executable> checks = new ArrayList<>();

        for (final Class<?> rowType : List.of(String.class, int.class, Object.class, Object[].class, List.class, com.landawn.abacus.util.Holder.class,
                AttributeValue.class)) {
            checks.add(() -> assertTrue(
                    assertThrows(IllegalArgumentException.class, () -> asyncExecutor.query(queryRequest, rowType), rowType.getName()).getMessage()
                            .startsWith("Unsupported row type: "),
                    rowType.getName()));
        }

        final AmazonDynamoDBClient client = mock(AmazonDynamoDBClient.class);
        checks.add(() -> assertThrows(IllegalArgumentException.class, () -> new DynamoDBExecutor(client).async().query(queryRequest, String.class)));

        org.junit.jupiter.api.Assertions.assertAll(checks);
        verify(mockAsyncExecutor, times(0)).execute(any(Callable.class));
        org.mockito.Mockito.verifyNoInteractions(mockDynamoDBExecutor, client);

        when(mockDynamoDBExecutor.query(any(QueryRequest.class), any())).thenReturn(N.newEmptyDataset());

        for (final Class<?> rowType : java.util.Arrays.asList(null, Map.class, TestEntity.class)) {
            assertNotNull(asyncExecutor.query(queryRequest, rowType).get());
        }

        verify(mockAsyncExecutor, times(3)).execute(any(Callable.class));
    }

    @Test
    public void testGetItemWithClass_RecordTargetIsBuiltThroughItsConstructor() throws Exception {
        final AmazonDynamoDBClient client = mock(AmazonDynamoDBClient.class);
        final Map<String, AttributeValue> key = Map.of("id", new AttributeValue("r1"));
        final Map<String, AttributeValue> missingKey = Map.of("id", new AttributeValue("none"));
        when(client.getItem("T", key)).thenReturn(new com.amazonaws.services.dynamodbv2.model.GetItemResult()
                .withItem(Map.of("id", new AttributeValue("r1"), "count", new AttributeValue().withN("3"))));
        when(client.getItem("T", missingKey)).thenReturn(new com.amazonaws.services.dynamodbv2.model.GetItemResult());
        when(client.query(any(QueryRequest.class))).thenReturn(new com.amazonaws.services.dynamodbv2.model.QueryResult()
                .withItems(List.of(Map.of("id", new AttributeValue("r2"), "count", new AttributeValue().withN("4")))));
        final AsyncDynamoDBExecutor executor = new AsyncDynamoDBExecutor(new DynamoDBExecutor(client), new AsyncExecutor(Runnable::run));

        org.junit.jupiter.api.Assertions.assertAll(() -> assertEquals(new RecordRow("r1", 3), executor.getItem("T", key, RecordRow.class).get()),
                () -> org.junit.jupiter.api.Assertions.assertNull(executor.getItem("T", missingKey, RecordRow.class).get()),
                () -> assertEquals(List.of(new RecordRow("r2", 4)), executor.stream(new QueryRequest().withTableName("T"), RecordRow.class).get().toList()));
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void testImmutableRowClassesThroughAsyncFacade() throws Exception {
        final AmazonDynamoDBClient client = mock(AmazonDynamoDBClient.class);
        final Map<String, AttributeValue> item = new java.util.LinkedHashMap<>();
        item.put("id", new AttributeValue("a"));
        item.put("n", new AttributeValue().withN("2"));
        final Map<String, Object> expectedMap = new HashMap<>();
        expectedMap.put("id", "a");
        expectedMap.put("n", "2");
        final Map<String, AttributeValue> key = new java.util.LinkedHashMap<>();
        key.put("id", new AttributeValue("a"));
        final Map<String, KeysAndAttributes> keys = new java.util.LinkedHashMap<>();
        keys.put("T", new KeysAndAttributes().withKeys(key));
        final Map<String, List<Map<String, AttributeValue>>> responses = new java.util.LinkedHashMap<>();
        responses.put("T", List.of(item));
        when(client.getItem("T", key)).thenReturn(new com.amazonaws.services.dynamodbv2.model.GetItemResult().withItem(item));
        when(client.getItem(any(GetItemRequest.class))).thenReturn(new com.amazonaws.services.dynamodbv2.model.GetItemResult().withItem(item));
        when(client.query(any(QueryRequest.class))).thenReturn(new com.amazonaws.services.dynamodbv2.model.QueryResult().withItems(List.of(item)));
        when(client.scan(any(ScanRequest.class))).thenReturn(new com.amazonaws.services.dynamodbv2.model.ScanResult().withItems(List.of(item)));
        when(client.batchGetItem(any(Map.class))).thenReturn(new com.amazonaws.services.dynamodbv2.model.BatchGetItemResult().withResponses(responses));
        final AsyncDynamoDBExecutor executor = new AsyncDynamoDBExecutor(new DynamoDBExecutor(client), new AsyncExecutor(Runnable::run));

        final Object mapRow = executor.getItem("T", key, com.landawn.abacus.util.ImmutableMap.class).get();
        final Object setRow = executor.getItem(new GetItemRequest("T", key), com.landawn.abacus.util.ImmutableSortedSet.class).get();
        final Object listRow = executor.list(new QueryRequest("T"), com.landawn.abacus.util.ImmutableList.class).get().get(0);
        final Object streamRow = executor.stream(new QueryRequest("T"), com.landawn.abacus.util.ImmutableSet.class).get().first().orElseNull();
        final Object scanRow = executor.scan(new ScanRequest("T"), com.landawn.abacus.util.ImmutableNavigableMap.class).get().first().orElseNull();
        final Object batchRow = executor.batchGetItem(keys, com.landawn.abacus.util.ImmutableSortedMap.class).get().get("T").get(0);

        org.junit.jupiter.api.Assertions.assertAll(() -> assertTrue(mapRow instanceof com.landawn.abacus.util.ImmutableMap, mapRow.getClass().getName()),
                () -> assertEquals(expectedMap, mapRow),
                () -> assertTrue(setRow instanceof com.landawn.abacus.util.ImmutableSortedSet, setRow.getClass().getName()),
                () -> assertEquals(List.of("2", "a"), new ArrayList<>((java.util.Collection<?>) setRow)),
                () -> assertTrue(listRow instanceof com.landawn.abacus.util.ImmutableList, listRow.getClass().getName()),
                () -> assertEquals(List.of("a", "2"), listRow),
                () -> assertTrue(streamRow instanceof com.landawn.abacus.util.ImmutableSet, streamRow.getClass().getName()),
                () -> assertTrue(scanRow instanceof com.landawn.abacus.util.ImmutableNavigableMap, scanRow.getClass().getName()),
                () -> assertEquals(expectedMap, scanRow),
                () -> assertTrue(batchRow instanceof com.landawn.abacus.util.ImmutableSortedMap, batchRow.getClass().getName()),
                () -> assertEquals(expectedMap, batchRow));
    }

    private static class TestEntity {
        private String id;
        private String name;

        public String getId() throws InterruptedException, ExecutionException {
            return id;
        }

        public void setId(String id) {
            this.id = id;
        }

        public String getName() throws InterruptedException, ExecutionException {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }
    }

    public record RecordRow(String id, int count) {
    }
}
