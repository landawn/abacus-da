/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.aws.dynamodb.v2;

import static com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.idOf;
import static com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.nameOf;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.mockito.ArgumentCaptor;

import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.AbstractDoc;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.Doc;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.EntityMapDoc;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.JpaStyle;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.MapDoc;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.Rec;
import com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.Filters;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Fraction;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.stream.Stream;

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
 * Verifies SDK v2 {@link DynamoDBExecutor.Mapper} construction, validation, CRUD, batch, query, scan, stream,
 * request table-name auto-fill, and entity readability contracts.
 */
public class DynamoDBMapperTest extends DynamoDBExecutorTestSupport {

    private static final Map<String, AttributeValue> MAP_DOC_ITEM = Map.of("id", s("k"), "x", n("1"), "y", s("v"));
    private static final Map<String, AttributeValueUpdate> MAP_DOC_UPDATES = Map.of("x",
            AttributeValueUpdate.builder().value(n("1")).action(AttributeAction.PUT).build(), "y",
            AttributeValueUpdate.builder().value(s("v")).action(AttributeAction.PUT).build());

    // ---- Construction & validation ----

    @Test
    public void testMapperCreationAndErrorMessages() {
        assertNotNull(executor.mapper(TestEntity.class));

        final IllegalArgumentException noTable = assertThrows(IllegalArgumentException.class, () -> executor.mapper(NoTableEntity.class));
        assertTrue(noTable.getMessage().startsWith("Entity class " + ClassUtil.getCanonicalClassName(NoTableEntity.class) + " must"), noTable.getMessage());
        assertFalse(noTable.getMessage().contains("class class"), noTable.getMessage());

        final IllegalArgumentException notBean = assertThrows(IllegalArgumentException.class, () -> executor.mapper(Integer.class, "t", null));
        assertEquals("java.lang.Integer is not an entity class with getter/setter method", notBean.getMessage());

        assertThrows(IllegalArgumentException.class, () -> executor.mapper(InvalidEntity.class, "TestTable", NamingPolicy.CAMEL_CASE));
    }

    @Test
    public void testMapperRejectsEntityAnnotatedMapSubclasses() {
        final String expectedWithTable = MapRowEntityWithTable.class.getCanonicalName() + " is not an entity class with getter/setter method";

        assertAll(
                () -> assertEquals(expectedWithTable,
                        assertThrows(IllegalArgumentException.class, () -> executor.mapper(MapRowEntityWithTable.class, "T", null)).getMessage()),
                () -> assertEquals(expectedWithTable,
                        assertThrows(IllegalArgumentException.class, () -> executor.mapper(MapRowEntityWithTable.class)).getMessage()),
                () -> assertTrue(assertThrows(IllegalArgumentException.class, () -> executor.mapper(EntityMapWithoutTable.class)).getMessage()
                        .contains("is not an entity class")),
                () -> assertNotNull(executor.mapper(TestEntity.class, "T", null)));
        verifyNoInteractions(mockDynamoDbClient);
    }

    @Test
    public void testMapperSupportsCompositePrimaryKeyAndRejectsMoreThanTwoIdsOrCollisions() {
        final DynamoDBExecutor.Mapper<CompositeKeyEntity> mapper = executor.mapper(CompositeKeyEntity.class);
        final CompositeKeyEntity entity = new CompositeKeyEntity();
        entity.setPartitionId("tenant-1");
        entity.setSortId("item-9");
        when(mockDynamoDbClient.getItem(any(GetItemRequest.class))).thenReturn(GetItemResponse.builder().build());

        mapper.getItem(entity);

        final ArgumentCaptor<GetItemRequest> requestCaptor = ArgumentCaptor.forClass(GetItemRequest.class);
        verify(mockDynamoDbClient).getItem(requestCaptor.capture());
        assertEquals("tenant-1", requestCaptor.getValue().key().get("partitionId").s());
        assertEquals("item-9", requestCaptor.getValue().key().get("sortId").s());
        assertThrows(IllegalArgumentException.class, () -> executor.mapper(ThreeKeyEntity.class));
        assertThrows(IllegalArgumentException.class, () -> executor.mapper(CompositeKeyNameCollisionEntity.class, "TestTable", NamingPolicy.SNAKE_CASE));
    }

    @Test
    public void testMapperReadsEveryReadableEntityClassAndAllowsAbstractClass() {
        final GetItemResponse found = GetItemResponse.builder().item(item("id", s("k"), "name", s("Ann"))).build();
        when(mockDynamoDbClient.getItem(any(GetItemRequest.class))).thenReturn(found);
        final List<Executable> checks = new ArrayList<>();

        for (final Class<?> cls : DynamoDBMappingFixtures.READABLE) {
            checks.add(() -> {
                final DynamoDBExecutor.Mapper<?> mapper = executor.mapper(cls, "T", NamingPolicy.CAMEL_CASE);
                for (int i = 0; i < 2; i++) {
                    final Object read = mapper.getItem(item("id", s("k")));
                    assertEquals("k", idOf(read), cls.getSimpleName());
                    assertEquals("Ann", nameOf(read), cls.getSimpleName());
                }
            });
        }

        checks.add(() -> assertNotNull(executor.mapper(AbstractDoc.class, "T", NamingPolicy.CAMEL_CASE)));
        assertAll(checks);
    }

    @Test
    public void testMapperOfUnreadableClassWritesAndRefusesEveryRead() {
        when(mockDynamoDbClient.putItem(any(PutItemRequest.class))).thenReturn(PutItemResponse.builder().build());
        when(mockDynamoDbClient.updateItem(any(UpdateItemRequest.class))).thenReturn(UpdateItemResponse.builder().build());
        when(mockDynamoDbClient.deleteItem(any(DeleteItemRequest.class))).thenReturn(DeleteItemResponse.builder().build());
        when(mockDynamoDbClient.batchWriteItem(any(BatchWriteItemRequest.class))).thenReturn(BatchWriteItemResponse.builder().build());

        final DynamoDBExecutor.Mapper<JpaStyle> mapper = executor.mapper(JpaStyle.class);
        final JpaStyle doc = new JpaStyle("k", "Ann", 0);

        mapper.putItem(doc);
        mapper.batchPutItem(List.of(doc));
        mapper.updateItem(doc);
        mapper.deleteItem(doc);
        mapper.batchDeleteItem(List.of(doc));
        final int sent = mockingDetails(mockDynamoDbClient).getInvocations().size();
        assertTrue(sent >= 5, "every write reached the client: " + sent);

        final Map<String, Condition> noFilter = new HashMap<>();
        final BatchGetItemRequest batchGetRequest = BatchGetItemRequest.builder()
                .requestItems(Map.of("J", KeysAndAttributes.builder().keys(List.of(item("id", s("k")))).build()))
                .build();
        final List<Executable> reads = List.of(() -> mapper.getItem(doc), () -> mapper.getItem(doc, true), () -> mapper.getItem(item("id", s("k"))),
                () -> mapper.getItem(GetItemRequest.builder().key(item("id", s("k"))).build()), () -> mapper.batchGetItem(List.of(doc)),
                () -> mapper.batchGetItem(List.of(doc), "NONE"), () -> mapper.batchGetItem(batchGetRequest), () -> mapper.list(QueryRequest.builder().build()),
                () -> mapper.query(QueryRequest.builder().build()), () -> mapper.stream(QueryRequest.builder().build()), () -> mapper.scan(List.of("id")),
                () -> mapper.scan(noFilter), () -> mapper.scan(List.of("id"), noFilter), () -> mapper.scan(ScanRequest.builder().build()));

        final List<Executable> checks = new ArrayList<>();
        for (final Executable read : reads) {
            checks.add(() -> {
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, read);
                assertTrue(e.getMessage().contains("JpaStyle") && e.getMessage().contains("setters"), e.getMessage());
            });
        }
        assertAll(checks);
        assertEquals(sent, mockingDetails(mockDynamoDbClient).getInvocations().size());
    }

    @Test
    public void testEveryReadOfUnreadableClassesNamesTheClassAndRemedy() {
        final List<Executable> checks = new ArrayList<>();

        for (final Class<?> cls : DynamoDBMappingFixtures.UNREADABLE) {
            checks.add(() -> {
                final DynamoDBExecutor.Mapper<?> mapper = executor.mapper(cls, "T", NamingPolicy.CAMEL_CASE);
                for (int i = 0; i < 2; i++) {
                    final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> mapper.getItem(item("id", s("k"))),
                            cls.getSimpleName());
                    assertTrue(e.getMessage().contains(cls.getSimpleName()) && e.getMessage().contains("setters"), e.getMessage());
                    assertTrue(e.getMessage().contains("no no-args constructor that can be invoked"), e.getMessage());
                }
                assertThrows(UnsupportedOperationException.class, () -> DynamoDBExecutor.toEntity(item("id", s("k")), cls), cls.getSimpleName());
            });
        }

        assertAll(checks);
    }

    // ---- getItem ----

    @Test
    public void testMapperGetItemOverloadsAndNamingPolicyKey() {
        final DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);
        final TestEntity keyEntity = new TestEntity();
        keyEntity.setId("123");
        final Map<String, AttributeValue> key = Map.of("id", s("123"));
        final GetItemResponse response = GetItemResponse.builder().item(Map.of("id", s("123"), "name", s("Test"))).build();
        when(mockDynamoDbClient.getItem(any(GetItemRequest.class))).thenReturn(response);

        assertEquals("Test", mapper.getItem(keyEntity).getName());
        assertEquals("123", mapper.getItem(keyEntity, true).getId());
        assertEquals("123", mapper.getItem(key).getId());
        assertEquals("123", mapper.getItem(GetItemRequest.builder().tableName("TestTable").key(key).build()).getId());
        assertEquals("123", mapper.getItem(GetItemRequest.builder().key(key).build()).getId());

        assertThrows(IllegalArgumentException.class, () -> mapper.getItem(GetItemRequest.builder().tableName("WrongTable").key(key).build()));

        final DynamoDBExecutor.Mapper<TestEntityWithUserId> snakeMapper = executor.mapper(TestEntityWithUserId.class, "TestTable", NamingPolicy.SNAKE_CASE);
        final TestEntityWithUserId user = new TestEntityWithUserId();
        user.setUserId("u-1");
        when(mockDynamoDbClient.getItem(any(GetItemRequest.class))).thenReturn(GetItemResponse.builder().build());
        snakeMapper.getItem(user);

        final ArgumentCaptor<GetItemRequest> captor = ArgumentCaptor.forClass(GetItemRequest.class);
        verify(mockDynamoDbClient, times(6)).getItem(captor.capture());
        final Map<String, AttributeValue> sentKey = captor.getAllValues().get(5).key();
        assertTrue(sentKey.containsKey("user_id"), "key should contain 'user_id', actual: " + sentKey.keySet());
        assertEquals("u-1", sentKey.get("user_id").s());
    }

    @Test
    public void testMapperFractionKeyAndItemRoundTripAsString() {
        final DynamoDBExecutor.Mapper<FractionEntity> mapper = executor.mapper(FractionEntity.class, "FractionTable", NamingPolicy.CAMEL_CASE);
        final FractionEntity entity = new FractionEntity();
        entity.setId(Fraction.of(1, 3));
        entity.setRatio(Fraction.of(3, 4));
        final Map<String, AttributeValue> stored = new LinkedHashMap<>();
        stored.put("id", s("1/3"));
        stored.put("ratio", s("3/4"));
        when(mockDynamoDbClient.getItem(any(GetItemRequest.class))).thenReturn(GetItemResponse.builder().item(stored).build());

        final FractionEntity read = mapper.getItem(entity);
        mapper.putItem(entity);

        final ArgumentCaptor<GetItemRequest> getCaptor = ArgumentCaptor.forClass(GetItemRequest.class);
        verify(mockDynamoDbClient).getItem(getCaptor.capture());
        final ArgumentCaptor<PutItemRequest> putCaptor = ArgumentCaptor.forClass(PutItemRequest.class);
        verify(mockDynamoDbClient).putItem(putCaptor.capture());
        assertAll(() -> assertEquals(s("1/3"), getCaptor.getValue().key().get("id")), () -> assertEquals(s("1/3"), putCaptor.getValue().item().get("id")),
                () -> assertEquals(s("3/4"), putCaptor.getValue().item().get("ratio")), () -> assertEquals(Fraction.of(1, 3), read.getId()),
                () -> assertEquals(Fraction.of(3, 4), read.getRatio()));
    }

    @Test
    public void testMapperRoundTripOfRecordWithHelperGetters() {
        final Rec record = new Rec("i", 3);
        final Map<String, AttributeValue> expectedItem = Map.of("id", s("i"), "n", n("3"), "label", s("i#3"), "when", s("2020-01-02"));
        when(mockDynamoDbClient.putItem(any(PutItemRequest.class))).thenReturn(PutItemResponse.builder().build());

        final DynamoDBExecutor.Mapper<Rec> mapper = executor.mapper(Rec.class, "T", NamingPolicy.CAMEL_CASE);
        mapper.putItem(record);

        final ArgumentCaptor<PutItemRequest> puts = ArgumentCaptor.forClass(PutItemRequest.class);
        verify(mockDynamoDbClient).putItem(puts.capture());
        final Map<String, AttributeValue> stored = new LinkedHashMap<>(puts.getValue().item());
        assertEquals(expectedItem, stored);

        when(mockDynamoDbClient.getItem(any(GetItemRequest.class))).thenAnswer(call -> GetItemResponse.builder().item(new LinkedHashMap<>(stored)).build());
        assertEquals(record, mapper.getItem(record));

        stored.put("when", AttributeValue.fromM(Map.of("year", n("2020"), "month", n("1"), "day", n("2"))));
        stored.put("label", AttributeValue.fromL(List.of(s("x"))));
        assertEquals(record, mapper.getItem(record));
    }

    // ---- batchGetItem ----

    @Test
    public void testMapperBatchGetItemOverloadsEmptyResponseUnprocessedKeysAndTableLookup() {
        final DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);
        final TestEntity e1 = new TestEntity();
        e1.setId("1");
        final TestEntity e2 = new TestEntity();
        e2.setId("2");

        final BatchGetItemResponse twoItems = BatchGetItemResponse.builder()
                .responses(Map.of("TestTable", List.of(Map.of("id", s("1")), Map.of("id", s("2")))))
                .build();
        when(mockDynamoDbClient.batchGetItem(any(BatchGetItemRequest.class))).thenReturn(twoItems);
        final List<TestEntity> byEntities = mapper.batchGetItem(List.of(e1, e2));
        assertEquals(List.of("1", "2"), byEntities.stream().map(TestEntity::getId).toList());

        final BatchGetItemRequest request = BatchGetItemRequest.builder()
                .requestItems(Map.of("TestTable", KeysAndAttributes.builder().keys(List.of(Map.of("id", s("1")))).build()))
                .build();
        assertEquals(2, mapper.batchGetItem(request).size());
        assertEquals(2, mapper.batchGetItem(List.of(e1), "TOTAL").size());

        // Empty response returns a fresh ArrayList for every overload.
        when(mockDynamoDbClient.batchGetItem(any(BatchGetItemRequest.class))).thenReturn(BatchGetItemResponse.builder().build());
        final List<TestEntity> emptyByEntities = mapper.batchGetItem(List.of(e1));
        final List<TestEntity> emptyByCapacity = mapper.batchGetItem(List.of(e1), "TOTAL");
        final List<TestEntity> emptyByRequest = mapper.batchGetItem(BatchGetItemRequest.builder().build());
        assertEquals(ArrayList.class, emptyByEntities.getClass());
        assertEquals(ArrayList.class, emptyByCapacity.getClass());
        assertEquals(ArrayList.class, emptyByRequest.getClass());
        assertTrue(emptyByEntities.isEmpty() && emptyByCapacity.isEmpty() && emptyByRequest.isEmpty());

        // Unprocessed keys are silently omitted from the returned list.
        when(mockDynamoDbClient.batchGetItem(any(BatchGetItemRequest.class))).thenReturn(BatchGetItemResponse.builder()
                .responses(Map.of("TestTable", List.of(Map.of("id", s("2")))))
                .unprocessedKeys(Map.of("TestTable", KeysAndAttributes.builder().keys(List.of(Map.of("id", s("1")))).build()))
                .build());
        assertEquals(List.of("2"), mapper.batchGetItem(List.of(e1, e2)).stream().map(TestEntity::getId).toList());

        // Reads the mapper's own table even when another table appears alone or first in the response.
        final Map<String, List<Map<String, AttributeValue>>> otherOnly = Map.of("OtherTable", List.of(Map.of("id", s("wrong"))));
        final Map<String, List<Map<String, AttributeValue>>> otherFirst = new LinkedHashMap<>(otherOnly);
        otherFirst.put("TestTable", List.of(Map.of("id", s("right"), "name", s("Alice"))));
        when(mockDynamoDbClient.batchGetItem(any(BatchGetItemRequest.class))).thenReturn(BatchGetItemResponse.builder().responses(otherOnly).build(),
                BatchGetItemResponse.builder().responses(otherOnly).build(), BatchGetItemResponse.builder().responses(otherFirst).build(),
                BatchGetItemResponse.builder().responses(otherFirst).build());

        assertTrue(mapper.batchGetItem(List.of(e1)).isEmpty());
        assertTrue(mapper.batchGetItem(List.of(e1), "TOTAL").isEmpty());
        final List<TestEntity> withCapacity = mapper.batchGetItem(List.of(e1), "TOTAL");
        assertEquals(1, withCapacity.size());
        assertEquals("right", withCapacity.get(0).getId());
        assertEquals("Alice", withCapacity.get(0).getName());
        assertEquals(List.of("right"), mapper.batchGetItem(List.of(e1)).stream().map(TestEntity::getId).toList());
    }

    // ---- putItem & batchPutItem ----

    @Test
    public void testMapperPutItemAndBatchPutItemOverloadsAndNamingPolicy() {
        final DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);
        final TestEntity entity = new TestEntity();
        entity.setId("123");
        entity.setName("Test");

        when(mockDynamoDbClient.putItem(any(PutItemRequest.class))).thenReturn(PutItemResponse.builder().build());
        when(mockDynamoDbClient.batchWriteItem(any(BatchWriteItemRequest.class))).thenReturn(BatchWriteItemResponse.builder().build());

        assertNotNull(mapper.putItem(entity));
        assertNotNull(mapper.putItem(entity, "ALL_OLD"));
        assertNotNull(mapper.putItem(PutItemRequest.builder().tableName("TestTable").item(Map.of("id", s("123"))).build()));
        assertThrows(IllegalArgumentException.class, () -> mapper.putItem(PutItemRequest.builder().tableName("WrongTable").item(Map.of("id", s("1"))).build()));
        assertNotNull(mapper.batchPutItem(List.of(entity)));

        final SubTestEntity sub = new SubTestEntity();
        sub.setId("sub-1");
        sub.setName("Alice");
        sub.setExtra("bonus");
        mapper.putItem(sub);
        final ArgumentCaptor<PutItemRequest> putCaptor = ArgumentCaptor.forClass(PutItemRequest.class);
        verify(mockDynamoDbClient, times(4)).putItem(putCaptor.capture());
        assertEquals("bonus", putCaptor.getAllValues().get(3).item().get("extra").s());

        final DynamoDBExecutor.Mapper<NamingPolicyEntity> snakeMapper = executor.mapper(NamingPolicyEntity.class, "TestTable", NamingPolicy.SNAKE_CASE);
        final NamingPolicyEntity npEntity = new NamingPolicyEntity();
        npEntity.setId("123");
        npEntity.setUserName("Alice");
        snakeMapper.batchPutItem(List.of(npEntity));

        final ArgumentCaptor<BatchWriteItemRequest> batchCaptor = ArgumentCaptor.forClass(BatchWriteItemRequest.class);
        verify(mockDynamoDbClient, times(2)).batchWriteItem(batchCaptor.capture());
        final Map<String, AttributeValue> writtenItem = batchCaptor.getAllValues().get(1).requestItems().get("TestTable").get(0).putRequest().item();
        assertTrue(writtenItem.containsKey("user_name"));
        assertEquals("Alice", writtenItem.get("user_name").s());
    }

    @Test
    public void testMapperWritesMapSubclassInstancesFromTheirEntriesUnderValidatedKey() {
        when(mockDynamoDbClient.putItem(any(PutItemRequest.class))).thenReturn(PutItemResponse.builder().build());
        when(mockDynamoDbClient.updateItem(any(UpdateItemRequest.class))).thenReturn(UpdateItemResponse.builder().build());
        when(mockDynamoDbClient.batchWriteItem(any(BatchWriteItemRequest.class))).thenReturn(BatchWriteItemResponse.builder().build());

        final DynamoDBExecutor.Mapper<Doc> mapper = executor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE);
        mapper.putItem(mapDoc(new MapDoc()));
        mapper.putItem(mapDoc(new MapDoc()), "ALL_OLD");
        mapper.putItem(mapDoc(new EntityMapDoc()));
        mapper.batchPutItem(List.of(mapDoc(new MapDoc()), mapDoc(new EntityMapDoc())));
        mapper.updateItem(mapDoc(new MapDoc()));
        mapper.updateItem(mapDoc(new EntityMapDoc()));

        final ArgumentCaptor<PutItemRequest> puts = ArgumentCaptor.forClass(PutItemRequest.class);
        verify(mockDynamoDbClient, times(3)).putItem(puts.capture());
        for (final PutItemRequest put : puts.getAllValues()) {
            assertEquals(MAP_DOC_ITEM, put.item());
        }

        final ArgumentCaptor<BatchWriteItemRequest> batches = ArgumentCaptor.forClass(BatchWriteItemRequest.class);
        verify(mockDynamoDbClient).batchWriteItem(batches.capture());
        final List<WriteRequest> writes = batches.getValue().requestItems().get("T");
        assertEquals(MAP_DOC_ITEM, writes.get(0).putRequest().item());
        assertEquals(MAP_DOC_ITEM, writes.get(1).putRequest().item());

        final ArgumentCaptor<UpdateItemRequest> updates = ArgumentCaptor.forClass(UpdateItemRequest.class);
        verify(mockDynamoDbClient, times(2)).updateItem(updates.capture());
        for (final UpdateItemRequest update : updates.getAllValues()) {
            assertEquals(Map.of("id", s("k")), update.key());
            assertEquals(MAP_DOC_UPDATES, update.attributeUpdates());
        }
    }

    // ---- updateItem ----

    @Test
    public void testMapperUpdateItemOverloadsUpsertSemanticsAndSubclassAttributes() {
        final List<UpdateItemRequest> sent = new ArrayList<>();
        when(mockDynamoDbClient.updateItem(any(UpdateItemRequest.class))).thenAnswer(invocation -> {
            sent.add(invocation.getArgument(0));
            return UpdateItemResponse.builder().build();
        });

        final DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);
        final TestEntity entity = new TestEntity();
        entity.setId("k1");
        entity.setName("n1");

        assertNotNull(mapper.updateItem(entity));
        assertNotNull(mapper.updateItem(entity, "ALL_NEW"));
        assertNotNull(mapper.updateItem(UpdateItemRequest.builder().tableName("TestTable").key(Map.of("id", s("123"))).build()));
        assertThrows(IllegalArgumentException.class,
                () -> mapper.updateItem(UpdateItemRequest.builder().tableName("WrongTable").key(Map.of("id", s("1"))).build()));

        for (int i = 0; i < 2; i++) {
            final UpdateItemRequest req = sent.get(i);
            assertEquals("TestTable", req.tableName());
            assertNull(req.conditionExpression());
            assertFalse(req.hasExpected());
            assertNull(req.updateExpression());
            assertEquals(Map.of("id", s("k1")), req.key());
            assertEquals(AttributeAction.PUT, req.attributeUpdates().get("name").action());
            assertEquals("n1", req.attributeUpdates().get("name").value().s());
            assertFalse(req.attributeUpdates().containsKey("id"));
        }
        assertNull(sent.get(0).returnValuesAsString());
        assertEquals("ALL_NEW", sent.get(1).returnValuesAsString());

        final SubTestEntity sub = new SubTestEntity();
        sub.setId("sub-1");
        sub.setName("Alice");
        sub.setExtra("bonus");
        mapper.updateItem(sub);
        final Map<String, AttributeValueUpdate> subUpdates = sent.get(3).attributeUpdates();
        assertFalse(subUpdates.containsKey("id"));
        assertEquals("Alice", subUpdates.get("name").value().s());
        assertEquals("bonus", subUpdates.get("extra").value().s());
    }

    @Test
    public void testMapperUpdateItemRejectsKeyOnlyEntityBeforeAnyRequest() {
        final DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);
        final TestEntity entity = new TestEntity();
        entity.setId("k1");

        assertThrows(IllegalArgumentException.class, () -> mapper.updateItem(entity));
        assertThrows(IllegalArgumentException.class, () -> mapper.updateItem(entity, "ALL_NEW"));
        verify(mockDynamoDbClient, never()).updateItem(any(UpdateItemRequest.class));
    }

    // ---- deleteItem, batchDeleteItem & batchWriteItem ----

    @Test
    public void testMapperDeleteBatchDeleteAndBatchWriteOverloads() {
        final DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);
        final TestEntity entity = new TestEntity();
        entity.setId("123");
        final Map<String, AttributeValue> key = Map.of("id", s("123"));

        when(mockDynamoDbClient.deleteItem(any(DeleteItemRequest.class))).thenReturn(DeleteItemResponse.builder().build());
        when(mockDynamoDbClient.batchWriteItem(any(BatchWriteItemRequest.class))).thenReturn(BatchWriteItemResponse.builder().build());

        assertNotNull(mapper.deleteItem(entity));
        assertNotNull(mapper.deleteItem(entity, "ALL_OLD"));
        assertNotNull(mapper.deleteItem(key));
        assertNotNull(mapper.deleteItem(DeleteItemRequest.builder().tableName("TestTable").key(key).build()));
        assertThrows(IllegalArgumentException.class, () -> mapper.deleteItem(DeleteItemRequest.builder().tableName("WrongTable").key(key).build()));

        assertNotNull(mapper.batchDeleteItem(List.of(entity)));
        assertNotNull(mapper.batchWriteItem(BatchWriteItemRequest.builder()
                .requestItems(Map.of("TestTable", List.of(WriteRequest.builder().putRequest(PutRequest.builder().item(key).build()).build())))
                .build()));
        assertThrows(IllegalArgumentException.class,
                () -> mapper.batchWriteItem(BatchWriteItemRequest.builder()
                        .requestItems(Map.of("WrongTable", List.of(WriteRequest.builder().putRequest(PutRequest.builder().item(key).build()).build())))
                        .build()));

        final DynamoDBExecutor.Mapper<TestEntityWithUserId> snakeMapper = executor.mapper(TestEntityWithUserId.class, "TestTable", NamingPolicy.SNAKE_CASE);
        final TestEntityWithUserId user = new TestEntityWithUserId();
        user.setUserId("u-42");
        snakeMapper.batchDeleteItem(List.of(user));

        final ArgumentCaptor<BatchWriteItemRequest> captor = ArgumentCaptor.forClass(BatchWriteItemRequest.class);
        verify(mockDynamoDbClient, times(3)).batchWriteItem(captor.capture());
        final Map<String, AttributeValue> deleteKey = captor.getAllValues().get(2).requestItems().get("TestTable").get(0).deleteRequest().key();
        assertTrue(deleteKey.containsKey("user_id"), "delete key should contain 'user_id', actual: " + deleteKey.keySet());
        assertEquals("u-42", deleteKey.get("user_id").s());
    }

    // ---- list, query, stream & scan ----

    @Test
    public void testMapperListQueryStreamAndScanOverloads() {
        final DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);
        final QueryRequest queryReq = QueryRequest.builder().tableName("TestTable").build();
        final ScanRequest scanReq = ScanRequest.builder().tableName("TestTable").build();
        final QueryResponse queryRes = QueryResponse.builder().items(List.of(Map.of("id", s("123")))).build();
        final ScanResponse scanRes = ScanResponse.builder().items(List.of(Map.of("id", s("123")))).build();
        when(mockDynamoDbClient.query(any(QueryRequest.class))).thenReturn(queryRes);
        when(mockDynamoDbClient.scan(any(ScanRequest.class))).thenReturn(scanRes);

        final Map<String, Condition> filter = Filters.eq("status", "active");
        assertEquals(1, mapper.list(queryReq).size());
        assertEquals(1, mapper.query(queryReq).size());
        assertEquals(1, mapper.stream(queryReq).count());
        assertEquals(1, mapper.scan(List.of("id")).count());
        assertEquals(1, mapper.scan(filter).count());
        assertEquals(1, mapper.scan(List.of("id"), filter).count());
        assertEquals(1, mapper.scan(scanReq).count());

        assertThrows(IllegalArgumentException.class, () -> mapper.list(QueryRequest.builder().tableName("WrongTable").build()));
        assertThrows(IllegalArgumentException.class, () -> mapper.scan(ScanRequest.builder().tableName("WrongTable").build()));

        when(mockDynamoDbClient.query(any(QueryRequest.class))).thenReturn(QueryResponse.builder().build());
        final Dataset emptyFromMapper = mapper.query(QueryRequest.builder().build());
        assertTrue(emptyFromMapper.columnNames().isEmpty());
    }

    @Test
    public void testMapperScanWithNullFilterSendsNoFilter() {
        when(mockDynamoDbClient.scan(any(ScanRequest.class))).thenReturn(ScanResponse.builder().items(List.of(Map.of("id", s("1")))).build());
        final DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);

        final List<TestEntity> byFilter = mapper.scan((Map<String, Condition>) null).toList();
        final List<TestEntity> byAttributesAndFilter = mapper.scan(List.of("id"), (Map<String, Condition>) null).toList();

        final ArgumentCaptor<ScanRequest> captor = ArgumentCaptor.forClass(ScanRequest.class);
        verify(mockDynamoDbClient, times(2)).scan(captor.capture());
        assertAll(() -> assertEquals("1", byFilter.get(0).getId()), () -> assertEquals("1", byAttributesAndFilter.get(0).getId()),
                () -> assertFalse(captor.getAllValues().get(0).hasScanFilter()), () -> assertFalse(captor.getAllValues().get(1).hasScanFilter()),
                () -> assertEquals(List.of("id"), captor.getAllValues().get(1).attributesToGet()));
    }

    @ParameterizedTest
    @NullAndEmptySource
    public void testMapperFillsMissingTableNameWhilePreservingAllRequestOptions(final String missingTable) {
        final DynamoDBExecutor.Mapper<SimpleItem> mapper = executor.mapper(SimpleItem.class, "people", NamingPolicy.CAMEL_CASE);
        final RequestBundle input = requestBundle(missingTable);
        final RequestBundle expected = requestBundle("people");
        final PutItemResponse put = PutItemResponse.builder().build();
        final UpdateItemResponse update = UpdateItemResponse.builder().build();
        final DeleteItemResponse delete = DeleteItemResponse.builder().build();
        when(mockDynamoDbClient.getItem(expected.get())).thenReturn(GetItemResponse.builder().build());
        when(mockDynamoDbClient.putItem(expected.put())).thenReturn(put);
        when(mockDynamoDbClient.updateItem(expected.update())).thenReturn(update);
        when(mockDynamoDbClient.deleteItem(expected.delete())).thenReturn(delete);
        when(mockDynamoDbClient.query(expected.query())).thenReturn(QueryResponse.builder().build());
        when(mockDynamoDbClient.scan(expected.scan())).thenReturn(ScanResponse.builder().build());

        assertNull(mapper.getItem(input.get()));
        assertSame(put, mapper.putItem(input.put()));
        assertSame(update, mapper.updateItem(input.update()));
        assertSame(delete, mapper.deleteItem(input.delete()));
        assertEquals(0, mapper.query(input.query()).size());
        try (Stream<SimpleItem> rows = mapper.scan(input.scan())) {
            assertEquals(0L, rows.count());
        }
        verify(mockDynamoDbClient).getItem(expected.get());
        verify(mockDynamoDbClient).putItem(expected.put());
        verify(mockDynamoDbClient).updateItem(expected.update());
        verify(mockDynamoDbClient).deleteItem(expected.delete());
        verify(mockDynamoDbClient).query(expected.query());
        verify(mockDynamoDbClient).scan(expected.scan());
        assertEquals(requestBundle(missingTable), input);
    }

    // ---- Argument validation ----

    @Test
    public void testMapperNullMissingEmptyAndNonFiniteInputsThrowBeforeSendingRequests() {
        final DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class);
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> mapper.getItem((TestEntity) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> mapper.getItem((Map<String, AttributeValue>) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> mapper.deleteItem((Map<String, AttributeValue>) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> mapper.batchGetItem((Collection<TestEntity>) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> mapper.batchPutItem((Collection<TestEntity>) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> mapper.batchPutItem(Arrays.asList((TestEntity) null))),
                () -> assertThrows(IllegalArgumentException.class, () -> mapper.batchDeleteItem((Collection<TestEntity>) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> mapper.getItem((GetItemRequest) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> mapper.batchGetItem((BatchGetItemRequest) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> mapper.batchWriteItem((BatchWriteItemRequest) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> mapper.putItem((PutItemRequest) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> mapper.updateItem((UpdateItemRequest) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> mapper.deleteItem((DeleteItemRequest) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> mapper.list((QueryRequest) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> mapper.scan((ScanRequest) null)));

        final TestEntity entity = new TestEntity();
        assertThrows(IllegalArgumentException.class, () -> mapper.getItem(entity));
        assertThrows(IllegalArgumentException.class, () -> mapper.putItem(entity));
        assertThrows(IllegalArgumentException.class, () -> mapper.batchPutItem(List.of(entity)));
        entity.setId("");
        assertThrows(IllegalArgumentException.class, () -> mapper.getItem(entity));
        assertThrows(IllegalArgumentException.class, () -> mapper.putItem(entity));

        final DynamoDBExecutor.Mapper<NonFiniteValueEntity> nfMapper = executor.mapper(NonFiniteValueEntity.class, "TestTable", NamingPolicy.CAMEL_CASE);
        final NonFiniteValueEntity nfEntity = new NonFiniteValueEntity();
        nfEntity.setId("1");
        for (final double value : new double[] { Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY }) {
            nfEntity.setValue(value);
            assertThrows(IllegalArgumentException.class, () -> nfMapper.putItem(nfEntity));
            assertThrows(IllegalArgumentException.class, () -> nfMapper.putItem(nfEntity, "ALL_OLD"));
            assertThrows(IllegalArgumentException.class, () -> nfMapper.batchPutItem(List.of(nfEntity)));
            assertThrows(IllegalArgumentException.class, () -> nfMapper.updateItem(nfEntity));
            assertThrows(IllegalArgumentException.class, () -> nfMapper.updateItem(nfEntity, "ALL_NEW"));
        }

        verifyNoInteractions(mockDynamoDbClient);
    }

    // ---- Helpers & fixtures ----

    private static AttributeValue s(final String value) {
        return AttributeValue.fromS(value);
    }

    private static AttributeValue n(final String value) {
        return AttributeValue.fromN(value);
    }

    private static Map<String, AttributeValue> item(final Object... namesAndValues) {
        final Map<String, AttributeValue> result = new LinkedHashMap<>();
        for (int i = 0; i < namesAndValues.length; i += 2) {
            result.put((String) namesAndValues[i], (AttributeValue) namesAndValues[i + 1]);
        }
        return result;
    }

    private static <T extends MapDoc> T mapDoc(final T doc) {
        doc.setId("k");
        doc.setName("bean-name-is-not-written");
        doc.put("id", "entry-id-is-replaced-by-the-validated-key");
        doc.put("x", 1);
        doc.put("y", "v");
        return doc;
    }

    private static RequestBundle requestBundle(final String tableName) {
        final Map<String, AttributeValue> key = Map.of("id", s("a"));
        final Map<String, AttributeValue> values = Map.of(":id", s("a"));
        return new RequestBundle(GetItemRequest.builder().tableName(tableName).key(key).consistentRead(true).projectionExpression("id").build(),
                PutItemRequest.builder().tableName(tableName).item(key).conditionExpression("attribute_not_exists(id)").returnValues("ALL_OLD").build(),
                UpdateItemRequest.builder()
                        .tableName(tableName)
                        .key(key)
                        .updateExpression("SET name = :id")
                        .expressionAttributeValues(values)
                        .returnValues("ALL_NEW")
                        .build(),
                DeleteItemRequest.builder().tableName(tableName).key(key).conditionExpression("attribute_exists(id)").returnValues("ALL_OLD").build(),
                QueryRequest.builder()
                        .tableName(tableName)
                        .keyConditionExpression("id = :id")
                        .expressionAttributeValues(values)
                        .limit(5)
                        .consistentRead(true)
                        .build(),
                ScanRequest.builder()
                        .tableName(tableName)
                        .filterExpression("id = :id")
                        .expressionAttributeValues(values)
                        .limit(5)
                        .consistentRead(true)
                        .build());
    }

    private record RequestBundle(GetItemRequest get, PutItemRequest put, UpdateItemRequest update, DeleteItemRequest delete, QueryRequest query,
            ScanRequest scan) {
    }

    public static class SimpleItem {
        @Id
        private String id;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }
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

    public static class NonFiniteValueEntity {
        private String id;
        private double value;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public double getValue() {
            return value;
        }

        public void setValue(final double value) {
            this.value = value;
        }
    }

    public static class NoTableEntity {
        @Id
        private String id;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }
    }

    @Table(name = "FractionTable")
    public static class FractionEntity {
        @Id
        private Fraction id;
        private Fraction ratio;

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
    }

    @Table(name = "TestTable")
    private static class CompositeKeyEntity {
        @Id
        private String partitionId;
        @Id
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

    @Table(name = "TestTable")
    private static class ThreeKeyEntity {
        @Id
        private String firstId;
        @Id
        private String secondId;
        @Id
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

    private static class TestEntityWithUserId {
        @Id
        private String userId;
        private String userName;

        public String getUserId() {
            return userId;
        }

        public void setUserId(final String userId) {
            this.userId = userId;
        }

        public String getUserName() {
            return userName;
        }

        public void setUserName(final String userName) {
            this.userName = userName;
        }
    }

    private static class NamingPolicyEntity {
        @Id
        private String id;
        private String userName;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getUserName() {
            return userName;
        }

        public void setUserName(final String userName) {
            this.userName = userName;
        }
    }

    private static class InvalidEntity {
        private String firstName;
        private String lastName;

        public String getFirstName() {
            return firstName;
        }

        public void setFirstName(final String firstName) {
            this.firstName = firstName;
        }

        public String getLastName() {
            return lastName;
        }

        public void setLastName(final String lastName) {
            this.lastName = lastName;
        }
    }

    private static class CompositeKeyNameCollisionEntity {
        @Id
        private String partitionKey;
        @Id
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

    @Entity
    @Table(name = "T")
    public static class MapRowEntityWithTable extends LinkedHashMap<String, Object> {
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
}
