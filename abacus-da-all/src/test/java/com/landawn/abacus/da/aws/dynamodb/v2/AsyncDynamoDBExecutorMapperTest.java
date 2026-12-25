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
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;

import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.AbstractDoc;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.Doc;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.EntityMapDoc;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.JpaStyle;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.MapDoc;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.Rec;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.stream.Stream;

import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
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
 * Verifies SDK v2 {@link AsyncDynamoDBExecutor.Mapper} construction, caching, validation, CRUD, batch, query, scan,
 * stream, request table-name auto-fill, and entity readability contracts.
 */
public class AsyncDynamoDBExecutorMapperTest extends MockitoTestBase {

    private static final Map<String, AttributeValue> MAP_DOC_ITEM = Map.of("id", s("k"), "x", n("1"), "y", s("v"));
    private static final Map<String, AttributeValueUpdate> MAP_DOC_UPDATES = Map.of("x",
            AttributeValueUpdate.builder().value(n("1")).action(AttributeAction.PUT).build(), "y",
            AttributeValueUpdate.builder().value(s("v")).action(AttributeAction.PUT).build());

    @Mock
    private DynamoDbAsyncClient mockDynamoDbAsyncClient;

    private AsyncDynamoDBExecutor asyncExecutor;

    @BeforeEach
    public void setUp() {
        asyncExecutor = new AsyncDynamoDBExecutor(mockDynamoDbAsyncClient);
    }

    // ---- Creation, caching & validation ----

    @Test
    public void testMapperCreationCachingAndErrorMessages() {
        final AsyncDynamoDBExecutor.Mapper<TestEntity> mapper = asyncExecutor.mapper(TestEntity.class);
        assertNotNull(mapper);
        assertSame(mapper, asyncExecutor.mapper(TestEntity.class));
        assertNotNull(asyncExecutor.mapper(TestEntity.class, "TestTable", NamingPolicy.CAMEL_CASE));

        final IllegalArgumentException noTable = assertThrows(IllegalArgumentException.class, () -> asyncExecutor.mapper(NoTableEntity.class));
        assertTrue(noTable.getMessage().startsWith("Entity class " + ClassUtil.getCanonicalClassName(NoTableEntity.class) + " must"), noTable.getMessage());
        assertFalse(noTable.getMessage().contains("class class"), noTable.getMessage());

        final IllegalArgumentException notBean = assertThrows(IllegalArgumentException.class, () -> asyncExecutor.mapper(Integer.class, "t", null));
        assertEquals("java.lang.Integer is not an entity class with getter/setter method", notBean.getMessage());
    }

    @Test
    public void testMapperRejectsEntityAnnotatedMapSubclasses() {
        final String expected = MapRowEntityWithTable.class.getCanonicalName() + " is not an entity class with getter/setter method";

        assertAll(
                () -> assertEquals(expected,
                        assertThrows(IllegalArgumentException.class, () -> asyncExecutor.mapper(MapRowEntityWithTable.class, "T", null)).getMessage()),
                () -> assertEquals(expected,
                        assertThrows(IllegalArgumentException.class, () -> asyncExecutor.mapper(MapRowEntityWithTable.class)).getMessage()),
                () -> assertTrue(assertThrows(IllegalArgumentException.class, () -> asyncExecutor.mapper(EntityMapWithoutTable.class)).getMessage()
                        .contains("is not an entity class")),
                () -> assertNotNull(asyncExecutor.mapper(TestEntity.class, "T", null)));
        verifyNoInteractions(mockDynamoDbAsyncClient);
    }

    @Test
    public void testMapperKeyDiscoveryCompositeKeysAndArrayIdRules() throws Exception {
        // Fallback to `id` property when no @Id annotation is present.
        final AsyncDynamoDBExecutor.Mapper<NoTableEntity> fallbackMapper = asyncExecutor.mapper(NoTableEntity.class, "FallbackTable", null);
        when(mockDynamoDbAsyncClient.getItem(any(GetItemRequest.class))).thenReturn(CompletableFuture.completedFuture(GetItemResponse.builder().build()));
        final NoTableEntity fallbackKey = new NoTableEntity();
        fallbackKey.setId("k1");
        fallbackMapper.getItem(fallbackKey).get();

        // Composite primary key & >2 IDs / collision rejection.
        final AsyncDynamoDBExecutor.Mapper<CompositeKeyEntity> compositeMapper = asyncExecutor.mapper(CompositeKeyEntity.class);
        final CompositeKeyEntity composite = new CompositeKeyEntity();
        composite.setPartitionId("partition-1");
        composite.setSortId("sort-1");
        compositeMapper.getItem(composite).get();
        assertThrows(IllegalArgumentException.class, () -> asyncExecutor.mapper(ThreeKeyEntity.class));
        assertThrows(IllegalArgumentException.class, () -> asyncExecutor.mapper(CompositeKeyNameCollisionEntity.class, "TestTable", NamingPolicy.SNAKE_CASE));

        final ArgumentCaptor<GetItemRequest> gets = ArgumentCaptor.forClass(GetItemRequest.class);
        verify(mockDynamoDbAsyncClient, times(2)).getItem(gets.capture());
        assertEquals("FallbackTable", gets.getAllValues().get(0).tableName());
        assertEquals(Map.of("id", s("k1")), gets.getAllValues().get(0).key());
        assertEquals("partition-1", gets.getAllValues().get(1).key().get("partitionId").s());
        assertEquals("sort-1", gets.getAllValues().get(1).key().get("sortId").s());

        // Non-byte[] array ID rejected across every key operation; byte[] ID sent as B; empty byte[] names byte[].
        final AsyncDynamoDBExecutor.Mapper<ArrayIdEntity> arrayMapper = asyncExecutor.mapper(ArrayIdEntity.class, "TestTable", null);
        final ArrayIdEntity arrayEntity = new ArrayIdEntity();
        arrayEntity.setId(new String[] { "a" });
        arrayEntity.setName("n");
        final List<Executable> arrayCalls = List.of(() -> arrayMapper.getItem(arrayEntity), () -> arrayMapper.getItem(arrayEntity, true),
                () -> arrayMapper.putItem(arrayEntity), () -> arrayMapper.updateItem(arrayEntity), () -> arrayMapper.deleteItem(arrayEntity),
                () -> arrayMapper.batchGetItem(List.of(arrayEntity)), () -> arrayMapper.batchPutItem(List.of(arrayEntity)),
                () -> arrayMapper.batchDeleteItem(List.of(arrayEntity)));
        final List<Executable> checks = new ArrayList<>();
        for (final Executable call : arrayCalls) {
            checks.add(() -> assertEquals("DynamoDB key attribute 'id' must be scalar, not java.lang.String[]",
                    assertThrows(IllegalArgumentException.class, call).getMessage()));
        }
        assertAll(checks);

        final AsyncDynamoDBExecutor.Mapper<BinaryIdEntity> binaryMapper = asyncExecutor.mapper(BinaryIdEntity.class, "TestTable", NamingPolicy.CAMEL_CASE);
        final BinaryIdEntity emptyBinary = new BinaryIdEntity();
        emptyBinary.setId(new byte[0]);
        assertEquals("DynamoDB key attribute 'id' must be a non-empty String, finite Number, or non-empty binary value; received byte[]",
                assertThrows(IllegalArgumentException.class, () -> binaryMapper.getItem(emptyBinary)).getMessage());

        final BinaryIdEntity validBinary = new BinaryIdEntity();
        validBinary.setId(new byte[] { 1, 2 });
        assertNull(binaryMapper.getItem(validBinary).get(5, TimeUnit.SECONDS));
        verify(mockDynamoDbAsyncClient, times(3)).getItem(gets.capture());
        assertEquals(SdkBytes.fromByteArray(new byte[] { 1, 2 }), gets.getAllValues().get(gets.getAllValues().size() - 1).key().get("id").b());
    }

    @Test
    public void testMapperReadsEveryReadableEntityClassAndAllowsAbstractClass() {
        final GetItemResponse found = GetItemResponse.builder().item(item("id", s("k"), "name", s("Ann"))).build();
        when(mockDynamoDbAsyncClient.getItem(any(GetItemRequest.class))).thenReturn(CompletableFuture.completedFuture(found));
        final List<Executable> checks = new ArrayList<>();

        for (final Class<?> cls : DynamoDBMappingFixtures.READABLE) {
            checks.add(() -> {
                final AsyncDynamoDBExecutor.Mapper<?> asyncMapper = asyncExecutor.mapper(cls, "T", NamingPolicy.CAMEL_CASE);
                for (int i = 0; i < 2; i++) {
                    final Object asyncRead = asyncMapper.getItem(item("id", s("k"))).get(5, TimeUnit.SECONDS);
                    assertEquals("k", idOf(asyncRead), cls.getSimpleName());
                    assertEquals("Ann", nameOf(asyncRead), cls.getSimpleName());
                }
            });
        }

        checks.add(() -> assertNotNull(asyncExecutor.mapper(AbstractDoc.class, "T", NamingPolicy.CAMEL_CASE)));
        assertAll(checks);
    }

    @Test
    public void testMapperOfUnreadableClassWritesAndRefusesEveryReadOnCallingThread() throws Exception {
        when(mockDynamoDbAsyncClient.putItem(any(PutItemRequest.class))).thenReturn(CompletableFuture.completedFuture(PutItemResponse.builder().build()));
        when(mockDynamoDbAsyncClient.updateItem(any(UpdateItemRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(UpdateItemResponse.builder().build()));
        when(mockDynamoDbAsyncClient.deleteItem(any(DeleteItemRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(DeleteItemResponse.builder().build()));
        when(mockDynamoDbAsyncClient.batchWriteItem(any(BatchWriteItemRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(BatchWriteItemResponse.builder().build()));

        final AsyncDynamoDBExecutor.Mapper<JpaStyle> mapper = asyncExecutor.mapper(JpaStyle.class);
        final JpaStyle doc = new JpaStyle("k", "Ann", 0);

        mapper.putItem(doc).get(5, TimeUnit.SECONDS);
        mapper.batchPutItem(List.of(doc)).get(5, TimeUnit.SECONDS);
        mapper.updateItem(doc).get(5, TimeUnit.SECONDS);
        mapper.deleteItem(doc).get(5, TimeUnit.SECONDS);
        mapper.batchDeleteItem(List.of(doc)).get(5, TimeUnit.SECONDS);
        final int sent = mockingDetails(mockDynamoDbAsyncClient).getInvocations().size();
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
        assertEquals(sent, mockingDetails(mockDynamoDbAsyncClient).getInvocations().size());

        final List<Executable> unreadableChecks = new ArrayList<>();
        for (final Class<?> cls : DynamoDBMappingFixtures.UNREADABLE) {
            unreadableChecks.add(() -> {
                final AsyncDynamoDBExecutor.Mapper<?> unreadableMapper = asyncExecutor.mapper(cls, "T", NamingPolicy.CAMEL_CASE);
                for (int i = 0; i < 2; i++) {
                    final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> unreadableMapper.getItem(item("id", s("k"))),
                            cls.getSimpleName());
                    assertTrue(e.getMessage().contains(cls.getSimpleName()) && e.getMessage().contains("setters"), e.getMessage());
                    assertTrue(e.getMessage().contains("no no-args constructor that can be invoked"), e.getMessage());
                }
            });
        }
        assertAll(unreadableChecks);
    }

    // ---- getItem ----

    @Test
    public void testMapperGetItemOverloadsAndNamingPolicyKey() throws Exception {
        final AsyncDynamoDBExecutor.Mapper<TestEntity> mapper = asyncExecutor.mapper(TestEntity.class);
        final TestEntity entity = new TestEntity();
        entity.setId("123");
        final Map<String, AttributeValue> key = Map.of("id", s("123"));
        final GetItemResponse response = GetItemResponse.builder().item(Map.of("id", s("123"), "name", s("Test"))).build();
        when(mockDynamoDbAsyncClient.getItem(any(GetItemRequest.class))).thenReturn(CompletableFuture.completedFuture(response));

        assertEquals("Test", mapper.getItem(entity).get().getName());
        assertEquals("123", mapper.getItem(entity, true).get().getId());
        assertEquals("123", mapper.getItem(key).get().getId());
        assertEquals("123", mapper.getItem(GetItemRequest.builder().tableName("TestTable").key(key).build()).get().getId());
        assertThrows(IllegalArgumentException.class, () -> mapper.getItem(GetItemRequest.builder().tableName("WrongTable").key(key).build()));

        final AsyncDynamoDBExecutor.Mapper<NamingPolicyKeyEntity> snakeMapper = asyncExecutor.mapper(NamingPolicyKeyEntity.class, "TestTable",
                NamingPolicy.SNAKE_CASE);
        final NamingPolicyKeyEntity user = new NamingPolicyKeyEntity();
        user.setUserId("u-1");
        when(mockDynamoDbAsyncClient.getItem(any(GetItemRequest.class))).thenReturn(CompletableFuture.completedFuture(GetItemResponse.builder().build()));
        snakeMapper.getItem(user).get();

        final ArgumentCaptor<GetItemRequest> captor = ArgumentCaptor.forClass(GetItemRequest.class);
        verify(mockDynamoDbAsyncClient, times(5)).getItem(captor.capture());
        final Map<String, AttributeValue> sentKey = captor.getAllValues().get(4).key();
        assertTrue(sentKey.containsKey("user_id"), "key should contain 'user_id', actual: " + sentKey.keySet());
        assertEquals("u-1", sentKey.get("user_id").s());
    }

    @Test
    public void testMapperAcceptsRecordBuilderHelperGettersAndReadOnlyInheritedProperties() throws Exception {
        // Record & builder entities without setters.
        when(mockDynamoDbAsyncClient.getItem(any(GetItemRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(GetItemResponse.builder().item(Map.of("id", s("a"), "n", n("3"))).build()));
        when(mockDynamoDbAsyncClient.putItem(any(PutItemRequest.class))).thenReturn(CompletableFuture.completedFuture(PutItemResponse.builder().build()));
        final AsyncDynamoDBExecutor.Mapper<RecordEntity> recordMapper = asyncExecutor.mapper(RecordEntity.class, "TestTable", null);
        final AsyncDynamoDBExecutor.Mapper<BuilderEntity> builderMapper = asyncExecutor.mapper(BuilderEntity.class, "TestTable", null);

        assertEquals(new RecordEntity("a", 3), recordMapper.getItem(new RecordEntity("a", 0)).get(5, TimeUnit.SECONDS));
        final BuilderEntity read = builderMapper.getItem(BuilderEntity.builder().id("a").build()).get(5, TimeUnit.SECONDS);
        recordMapper.putItem(new RecordEntity("b", 4)).get(5, TimeUnit.SECONDS);
        builderMapper.putItem(BuilderEntity.builder().id("c").n(5).build()).get(5, TimeUnit.SECONDS);

        final ArgumentCaptor<GetItemRequest> gets = ArgumentCaptor.forClass(GetItemRequest.class);
        final ArgumentCaptor<PutItemRequest> puts = ArgumentCaptor.forClass(PutItemRequest.class);
        verify(mockDynamoDbAsyncClient, times(2)).getItem(gets.capture());
        verify(mockDynamoDbAsyncClient, times(2)).putItem(puts.capture());
        assertAll(() -> assertEquals("a", read.getId()), () -> assertEquals(3, read.getN()),
                () -> assertEquals(List.of(Map.of("id", s("a")), Map.of("id", s("a"))), gets.getAllValues().stream().map(GetItemRequest::key).toList()),
                () -> assertEquals(Map.of("id", s("b"), "n", n("4")), puts.getAllValues().get(0).item()),
                () -> assertEquals(Map.of("id", s("c"), "n", n("5")), puts.getAllValues().get(1).item()));

        // Record with helper getters round trip.
        final Rec record = new Rec("i", 3);
        final Map<String, AttributeValue> expectedRecItem = Map.of("id", s("i"), "n", n("3"), "label", s("i#3"), "when", s("2020-01-02"));
        final AsyncDynamoDBExecutor.Mapper<Rec> recMapper = asyncExecutor.mapper(Rec.class, "T", NamingPolicy.CAMEL_CASE);
        recMapper.putItem(record).get(5, TimeUnit.SECONDS);
        verify(mockDynamoDbAsyncClient, times(3)).putItem(puts.capture());
        final Map<String, AttributeValue> stored = new LinkedHashMap<>(puts.getAllValues().get(puts.getAllValues().size() - 1).item());
        assertEquals(expectedRecItem, stored);
        when(mockDynamoDbAsyncClient.getItem(any(GetItemRequest.class)))
                .thenAnswer(call -> CompletableFuture.completedFuture(GetItemResponse.builder().item(new LinkedHashMap<>(stored)).build()));
        assertEquals(record, recMapper.getItem(record).get(5, TimeUnit.SECONDS));
        stored.put("when", AttributeValue.fromM(Map.of("year", n("2020"), "month", n("1"), "day", n("2"))));
        stored.put("label", AttributeValue.fromL(List.of(s("x"))));
        assertEquals(record, recMapper.getItem(record).get(5, TimeUnit.SECONDS));

        // Read-only inherited property attribute is written and skipped across all async mapper reads.
        final AsyncDynamoDBExecutor.Mapper<ReadOnlyPropSubEntity> roMapper = asyncExecutor.mapper(ReadOnlyPropSubEntity.class);
        final ReadOnlyPropSubEntity source = new ReadOnlyPropSubEntity();
        source.setId("id-1");
        source.setName("n");
        roMapper.putItem(source).get();
        verify(mockDynamoDbAsyncClient, times(4)).putItem(puts.capture());
        final Map<String, AttributeValue> roItem = puts.getAllValues().get(puts.getAllValues().size() - 1).item();
        assertEquals("computed:id-1", roItem.get("computed").s());

        when(mockDynamoDbAsyncClient.getItem(any(GetItemRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(GetItemResponse.builder().item(roItem).build()));
        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(QueryResponse.builder().items(List.of(roItem)).build()));
        when(mockDynamoDbAsyncClient.batchGetItem(any(BatchGetItemRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(BatchGetItemResponse.builder().responses(Map.of("AsyncReadOnlyTable", List.of(roItem))).build()));

        final List<ReadOnlyPropSubEntity> reads = new ArrayList<>();
        reads.add(roMapper.getItem(source).get());
        reads.addAll(roMapper.list(QueryRequest.builder().build()).get());
        reads.addAll(roMapper.stream(QueryRequest.builder().build()).get().toList());
        reads.addAll(roMapper.batchGetItem(List.of(source)).get());
        assertEquals(4, reads.size());
        for (final ReadOnlyPropSubEntity e : reads) {
            assertEquals("id-1", e.getId());
            assertEquals("n", e.getName());
            assertEquals("computed:id-1", e.getComputed());
        }
    }

    // ---- batchGetItem ----

    @Test
    public void testMapperBatchGetItemOverloadsEmptyResponseTableLookupAndConversionFailure() throws Exception {
        final AsyncDynamoDBExecutor.Mapper<TestEntity> mapper = asyncExecutor.mapper(TestEntity.class);
        final TestEntity e1 = new TestEntity();
        e1.setId("1");
        final TestEntity e2 = new TestEntity();
        e2.setId("2");
        final BatchGetItemRequest request = BatchGetItemRequest.builder()
                .requestItems(Map.of("TestTable", KeysAndAttributes.builder().keys(List.of(Map.of("id", s("1")))).build()))
                .build();

        final BatchGetItemResponse twoItems = BatchGetItemResponse.builder()
                .responses(Map.of("TestTable", List.of(Map.of("id", s("1")), Map.of("id", s("2")))))
                .build();
        when(mockDynamoDbAsyncClient.batchGetItem(any(BatchGetItemRequest.class))).thenReturn(CompletableFuture.completedFuture(twoItems));
        assertEquals(2, mapper.batchGetItem(List.of(e1, e2)).get().size());
        assertEquals(2, mapper.batchGetItem(List.of(e1), "TOTAL").get().size());
        assertEquals(2, mapper.batchGetItem(request).get().size());

        // Empty response returns a new ArrayList for every overload.
        when(mockDynamoDbAsyncClient.batchGetItem(any(BatchGetItemRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(BatchGetItemResponse.builder().build()));
        final List<TestEntity> byEntities = mapper.batchGetItem(List.of(e1)).join();
        final List<TestEntity> byCapacity = mapper.batchGetItem(List.of(e1), "TOTAL").join();
        final List<TestEntity> byRequest = mapper.batchGetItem(request).join();
        assertEquals(ArrayList.class, byEntities.getClass());
        assertEquals(ArrayList.class, byCapacity.getClass());
        assertEquals(ArrayList.class, byRequest.getClass());
        assertTrue(byEntities.isEmpty() && byCapacity.isEmpty() && byRequest.isEmpty());

        // Reads mapper's own table even when another table is alone or first.
        final Map<String, List<Map<String, AttributeValue>>> otherOnly = Map.of("OtherTable", List.of(Map.of("id", s("wrong"))));
        final Map<String, List<Map<String, AttributeValue>>> otherFirst = new LinkedHashMap<>(otherOnly);
        otherFirst.put("TestTable", List.of(Map.of("id", s("right"), "name", s("Alice"))));
        when(mockDynamoDbAsyncClient.batchGetItem(any(BatchGetItemRequest.class))).thenReturn(
                CompletableFuture.completedFuture(BatchGetItemResponse.builder().responses(otherOnly).build()),
                CompletableFuture.completedFuture(BatchGetItemResponse.builder().responses(otherOnly).build()),
                CompletableFuture.completedFuture(BatchGetItemResponse.builder().responses(otherFirst).build()),
                CompletableFuture.completedFuture(BatchGetItemResponse.builder().responses(otherFirst).build()));

        assertTrue(mapper.batchGetItem(List.of(e1)).get().isEmpty());
        assertTrue(mapper.batchGetItem(List.of(e1), "TOTAL").get().isEmpty());
        final List<TestEntity> found = mapper.batchGetItem(List.of(e1), "TOTAL").get();
        assertEquals(1, found.size());
        assertEquals("right", found.get(0).getId());
        assertEquals("Alice", found.get(0).getName());
        assertEquals(List.of("right"), mapper.batchGetItem(List.of(e1)).get().stream().map(TestEntity::getId).toList());

        // Conversion failures complete futures exceptionally.
        final AsyncDynamoDBExecutor.Mapper<NumericResultEntity> numMapper = asyncExecutor.mapper(NumericResultEntity.class, "TestTable",
                NamingPolicy.CAMEL_CASE);
        final NumericResultEntity key = new NumericResultEntity();
        key.setId("1");
        final Map<String, AttributeValue> invalidItem = Map.of("id", s("1"), "count", s("not-a-number"));
        when(mockDynamoDbAsyncClient.getItem(any(GetItemRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(GetItemResponse.builder().item(invalidItem).build()));
        when(mockDynamoDbAsyncClient.batchGetItem(any(BatchGetItemRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(BatchGetItemResponse.builder().responses(Map.of("TestTable", List.of(invalidItem))).build()));

        for (final CompletableFuture<?> result : List.of(numMapper.getItem(key), numMapper.getItem(key, true), numMapper.batchGetItem(List.of(key)),
                numMapper.batchGetItem(List.of(key), "TOTAL"))) {
            assertTrue(result.isCompletedExceptionally());
            assertTrue(assertThrows(ExecutionException.class, result::get).getCause() instanceof RuntimeException);
        }
    }

    // ---- putItem, batchPutItem, updateItem, deleteItem, batchDeleteItem, batchWriteItem ----

    @Test
    public void testMapperPutBatchPutUpdateDeleteAndBatchWriteOverloads() throws Exception {
        final AsyncDynamoDBExecutor.Mapper<TestEntity> mapper = asyncExecutor.mapper(TestEntity.class);
        final TestEntity entity = new TestEntity();
        entity.setId("123");
        entity.setName("Updated");
        final Map<String, AttributeValue> key = Map.of("id", s("123"));

        when(mockDynamoDbAsyncClient.putItem(any(PutItemRequest.class))).thenReturn(CompletableFuture.completedFuture(PutItemResponse.builder().build()));
        when(mockDynamoDbAsyncClient.batchWriteItem(any(BatchWriteItemRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(BatchWriteItemResponse.builder().build()));
        when(mockDynamoDbAsyncClient.updateItem(any(UpdateItemRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(UpdateItemResponse.builder().build()));
        when(mockDynamoDbAsyncClient.deleteItem(any(DeleteItemRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(DeleteItemResponse.builder().build()));

        assertNotNull(mapper.putItem(entity).get());
        assertNotNull(mapper.putItem(entity, "ALL_OLD").get());
        assertNotNull(mapper.putItem(PutItemRequest.builder().tableName("TestTable").item(key).build()).get());
        assertNotNull(mapper.batchPutItem(List.of(entity)).get());

        assertNotNull(mapper.updateItem(entity).get());
        assertNotNull(mapper.updateItem(entity, "ALL_NEW").get());
        assertNotNull(mapper.updateItem(UpdateItemRequest.builder().tableName("TestTable").key(key).build()).get());

        assertNotNull(mapper.deleteItem(entity).get());
        assertNotNull(mapper.deleteItem(entity, "ALL_OLD").get());
        assertNotNull(mapper.deleteItem(key).get());
        assertNotNull(mapper.deleteItem(DeleteItemRequest.builder().tableName("TestTable").key(key).build()).get());
        assertNotNull(mapper.batchDeleteItem(List.of(entity)).get());
        assertNotNull(mapper.batchWriteItem(BatchWriteItemRequest.builder()
                .requestItems(Map.of("TestTable", List.of(WriteRequest.builder().putRequest(PutRequest.builder().item(key).build()).build())))
                .build()).get());

        // Naming policy applied on batchPutItem.
        final AsyncDynamoDBExecutor.Mapper<NamingPolicyEntity> snakeMapper = asyncExecutor.mapper(NamingPolicyEntity.class, "TestTable",
                NamingPolicy.SNAKE_CASE);
        final NamingPolicyEntity npEntity = new NamingPolicyEntity();
        npEntity.setId("123");
        npEntity.setUserName("Alice");
        snakeMapper.batchPutItem(List.of(npEntity)).get();

        final ArgumentCaptor<BatchWriteItemRequest> batchCaptor = ArgumentCaptor.forClass(BatchWriteItemRequest.class);
        verify(mockDynamoDbAsyncClient, times(4)).batchWriteItem(batchCaptor.capture());
        final Map<String, AttributeValue> writtenItem = batchCaptor.getAllValues().get(3).requestItems().get("TestTable").get(0).putRequest().item();
        assertEquals("Alice", writtenItem.get("user_name").s());
    }

    @Test
    public void testMapperUpdateItemSendsNoConditionSoItIsAnUpsert() throws Exception {
        final AtomicReference<UpdateItemRequest> sent = new AtomicReference<>();
        when(mockDynamoDbAsyncClient.updateItem(any(UpdateItemRequest.class))).thenAnswer(inv -> {
            sent.set(inv.getArgument(0));
            return CompletableFuture.completedFuture(UpdateItemResponse.builder().build());
        });

        final AsyncDynamoDBExecutor.Mapper<TestEntity> mapper = asyncExecutor.mapper(TestEntity.class, "T", NamingPolicy.CAMEL_CASE);
        final TestEntity item = new TestEntity();
        item.setId("k1");
        item.setName("n1");

        for (final String returnValues : new String[] { null, "ALL_NEW" }) {
            sent.set(null);
            (returnValues == null ? mapper.updateItem(item) : mapper.updateItem(item, returnValues)).get(5, TimeUnit.SECONDS);

            final UpdateItemRequest request = sent.get();
            assertEquals("T", request.tableName());
            assertNull(request.conditionExpression());
            assertFalse(request.hasExpected());
            assertNull(request.updateExpression());
            assertEquals("k1", request.key().get("id").s());
            assertEquals(AttributeAction.PUT, request.attributeUpdates().get("name").action());
            assertEquals("n1", request.attributeUpdates().get("name").value().s());
            assertFalse(request.attributeUpdates().containsKey("id"));
        }
    }

    @Test
    public void testMapperWritesMapSubclassInstancesFromTheirEntriesUnderValidatedKey() throws Exception {
        when(mockDynamoDbAsyncClient.putItem(any(PutItemRequest.class))).thenReturn(CompletableFuture.completedFuture(PutItemResponse.builder().build()));
        when(mockDynamoDbAsyncClient.updateItem(any(UpdateItemRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(UpdateItemResponse.builder().build()));
        when(mockDynamoDbAsyncClient.batchWriteItem(any(BatchWriteItemRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(BatchWriteItemResponse.builder().build()));

        final AsyncDynamoDBExecutor.Mapper<Doc> mapper = asyncExecutor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE);
        mapper.putItem(mapDoc(new MapDoc())).get(5, TimeUnit.SECONDS);
        mapper.putItem(mapDoc(new MapDoc()), "ALL_OLD").get(5, TimeUnit.SECONDS);
        mapper.putItem(mapDoc(new EntityMapDoc())).get(5, TimeUnit.SECONDS);
        mapper.batchPutItem(List.of(mapDoc(new MapDoc()), mapDoc(new EntityMapDoc()))).get(5, TimeUnit.SECONDS);
        mapper.updateItem(mapDoc(new MapDoc())).get(5, TimeUnit.SECONDS);
        mapper.updateItem(mapDoc(new EntityMapDoc())).get(5, TimeUnit.SECONDS);

        final ArgumentCaptor<PutItemRequest> puts = ArgumentCaptor.forClass(PutItemRequest.class);
        verify(mockDynamoDbAsyncClient, times(3)).putItem(puts.capture());
        for (final PutItemRequest put : puts.getAllValues()) {
            assertEquals(MAP_DOC_ITEM, put.item());
        }

        final ArgumentCaptor<BatchWriteItemRequest> batches = ArgumentCaptor.forClass(BatchWriteItemRequest.class);
        verify(mockDynamoDbAsyncClient).batchWriteItem(batches.capture());
        final List<WriteRequest> writes = batches.getValue().requestItems().get("T");
        assertEquals(MAP_DOC_ITEM, writes.get(0).putRequest().item());
        assertEquals(MAP_DOC_ITEM, writes.get(1).putRequest().item());

        final ArgumentCaptor<UpdateItemRequest> updates = ArgumentCaptor.forClass(UpdateItemRequest.class);
        verify(mockDynamoDbAsyncClient, times(2)).updateItem(updates.capture());
        for (final UpdateItemRequest update : updates.getAllValues()) {
            assertEquals(Map.of("id", s("k")), update.key());
            assertEquals(MAP_DOC_UPDATES, update.attributeUpdates());
        }
    }

    // ---- list, query, stream & scan ----

    @Test
    public void testMapperListQueryStreamAndScanOverloadsAndExclusiveStartKeyRules() throws Exception {
        final AsyncDynamoDBExecutor.Mapper<TestEntity> mapper = asyncExecutor.mapper(TestEntity.class);
        final QueryRequest queryReq = QueryRequest.builder().tableName("TestTable").build();
        final ScanRequest scanReq = ScanRequest.builder().tableName("TestTable").build();
        final QueryResponse queryRes = QueryResponse.builder().items(List.of(Map.of("id", s("123")))).build();
        final ScanResponse scanRes = ScanResponse.builder().items(List.of(Map.of("id", s("123")))).build();
        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(queryRes));
        when(mockDynamoDbAsyncClient.scan(any(ScanRequest.class))).thenReturn(CompletableFuture.completedFuture(scanRes));

        assertEquals(1, mapper.list(queryReq).get().size());
        assertEquals(1, mapper.query(queryReq).get().size());
        assertEquals(1, mapper.stream(queryReq).get().count());
        assertEquals(1, mapper.scan(List.of("id")).get().count());
        assertEquals(1, mapper.scan(new HashMap<>()).get().count());
        assertEquals(1, mapper.scan(List.of("id"), new HashMap<>()).get().count());
        assertEquals(1, mapper.scan(scanReq).get().count());
        assertEquals(1, mapper.scan((Map<String, Condition>) null).get().count());
        assertEquals(1, mapper.scan((List<String>) null, (Map<String, Condition>) null).get().count());

        // Empty query returns empty Dataset without columns.
        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(QueryResponse.builder().build()));
        final Dataset emptyRows = mapper.query(queryReq).get(5, TimeUnit.SECONDS);
        assertEquals(0, emptyRows.size());
        assertTrue(emptyRows.columnNames().isEmpty());

        // Mapper fills missing table name and respects exclusiveStartKey rules across list/query/stream.
        final Map<String, AttributeValue> esk = Map.of("id", s("0"));
        final Map<String, AttributeValue> lek = Map.of("id", s("1"));
        when(mockDynamoDbAsyncClient.query(any(QueryRequest.class))).thenAnswer(inv -> {
            final QueryRequest request = inv.getArgument(0);
            return CompletableFuture.completedFuture(
                    esk.equals(request.exclusiveStartKey()) ? QueryResponse.builder().items(List.of(Map.of("id", s("1")))).lastEvaluatedKey(lek).build()
                            : QueryResponse.builder().items(List.of(Map.of("id", s("2")))).build());
        });
        final QueryRequest noTable = QueryRequest.builder().exclusiveStartKey(esk).build();
        final List<String> listed = mapper.list(noTable).get(5, TimeUnit.SECONDS).stream().map(TestEntity::getId).toList();
        final int queried = mapper.query(noTable).get(5, TimeUnit.SECONDS).size();
        final List<String> streamed = mapper.stream(noTable).get(5, TimeUnit.SECONDS).map(TestEntity::getId).toList();

        assertEquals(List.of("1"), listed);
        assertEquals(1, queried);
        assertEquals(List.of("1", "2"), streamed);

        final ArgumentCaptor<QueryRequest> sent = ArgumentCaptor.forClass(QueryRequest.class);
        verify(mockDynamoDbAsyncClient, times(8)).query(sent.capture());
        assertEquals(Collections.nCopies(4, "TestTable"), sent.getAllValues().subList(4, 8).stream().map(QueryRequest::tableName).toList());
    }

    @ParameterizedTest
    @NullAndEmptySource
    public void testMapperFillsMissingTableNameWhilePreservingAllRequestOptions(final String missingTable) {
        final AsyncDynamoDBExecutor.Mapper<SimpleItem> mapper = asyncExecutor.mapper(SimpleItem.class, "people", NamingPolicy.CAMEL_CASE);
        final RequestBundle input = requestBundle(missingTable);
        final RequestBundle expected = requestBundle("people");
        final PutItemResponse put = PutItemResponse.builder().build();
        final UpdateItemResponse update = UpdateItemResponse.builder().build();
        final DeleteItemResponse delete = DeleteItemResponse.builder().build();
        when(mockDynamoDbAsyncClient.getItem(expected.get())).thenReturn(CompletableFuture.completedFuture(GetItemResponse.builder().build()));
        when(mockDynamoDbAsyncClient.putItem(expected.put())).thenReturn(CompletableFuture.completedFuture(put));
        when(mockDynamoDbAsyncClient.updateItem(expected.update())).thenReturn(CompletableFuture.completedFuture(update));
        when(mockDynamoDbAsyncClient.deleteItem(expected.delete())).thenReturn(CompletableFuture.completedFuture(delete));
        when(mockDynamoDbAsyncClient.query(expected.query())).thenReturn(CompletableFuture.completedFuture(QueryResponse.builder().build()));
        when(mockDynamoDbAsyncClient.scan(expected.scan())).thenReturn(CompletableFuture.completedFuture(ScanResponse.builder().build()));

        assertNull(mapper.getItem(input.get()).join());
        assertSame(put, mapper.putItem(input.put()).join());
        assertSame(update, mapper.updateItem(input.update()).join());
        assertSame(delete, mapper.deleteItem(input.delete()).join());
        assertEquals(0, mapper.query(input.query()).join().size());
        try (Stream<SimpleItem> rows = mapper.scan(input.scan()).join()) {
            assertEquals(0L, rows.count());
        }
        verify(mockDynamoDbAsyncClient).getItem(expected.get());
        verify(mockDynamoDbAsyncClient).putItem(expected.put());
        verify(mockDynamoDbAsyncClient).updateItem(expected.update());
        verify(mockDynamoDbAsyncClient).deleteItem(expected.delete());
        verify(mockDynamoDbAsyncClient).query(expected.query());
        verify(mockDynamoDbAsyncClient).scan(expected.scan());
        assertEquals(requestBundle(missingTable), input);
    }

    // ---- Argument validation ----

    @Test
    public void testMapperNullAndInvalidKeyArgumentsThrowSynchronouslyBeforeAnyRequest() {
        final AsyncDynamoDBExecutor.Mapper<TestEntity> mapper = asyncExecutor.mapper(TestEntity.class);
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
        entity.setId("valid-id");
        assertThrows(IllegalArgumentException.class, () -> mapper.updateItem(entity));

        verifyNoInteractions(mockDynamoDbAsyncClient);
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

    public static class NumericResultEntity {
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

    private static class NoTableEntity {
        private String id;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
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

    private static class NamingPolicyKeyEntity {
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

    public static class ArrayIdEntity {
        @Id
        private String[] id;
        private String name;

        public String[] getId() {
            return id;
        }

        public void setId(final String[] id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class BinaryIdEntity {
        @Id
        private byte[] id;

        public byte[] getId() {
            return id;
        }

        public void setId(final byte[] id) {
            this.id = id;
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
    public static class ReadOnlyPropBaseEntity {
        @Id
        private String id;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getComputed() {
            return "computed:" + id;
        }
    }

    @Table(name = "AsyncReadOnlyTable")
    public static class ReadOnlyPropSubEntity extends ReadOnlyPropBaseEntity {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }
}
