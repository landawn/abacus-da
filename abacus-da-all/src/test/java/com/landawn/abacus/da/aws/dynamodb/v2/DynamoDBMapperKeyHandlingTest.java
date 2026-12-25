/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.aws.dynamodb.v2;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import com.landawn.abacus.annotation.AccessFieldByMethod;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.AliasDoc;
import com.landawn.abacus.util.NamingPolicy;

import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeAction;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.AttributeValueUpdate;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemResponse;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.PutItemResponse;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemResponse;
import software.amazon.awssdk.services.dynamodb.model.WriteRequest;

/**
 * Verifies SDK v2 sync and async mapper key-attribute contracts: key-column alias rejection, subclass validation caching,
 * fast-path vs generic/subclass parity, and single-read validated key propagation for subclass puts and updates.
 */
public class DynamoDBMapperKeyHandlingTest extends DynamoDBExecutorTestSupport {

    private static final NamingPolicy[] ALL_POLICIES = { NamingPolicy.CAMEL_CASE, NamingPolicy.NO_CHANGE, NamingPolicy.SNAKE_CASE,
            NamingPolicy.SCREAMING_SNAKE_CASE };
    private static final List<NamingPolicy> WRITE_POLICIES = List.of(NamingPolicy.CAMEL_CASE, NamingPolicy.SNAKE_CASE, NamingPolicy.SCREAMING_SNAKE_CASE);

    private static final Map<String, AttributeValue> DOC_ITEM = Map.of("id", AttributeValue.fromS("first"), "name", AttributeValue.fromS("n"), "extra",
            AttributeValue.fromS("x"));
    private static final Map<String, AttributeValue> RANGED_ITEM = Map.of("pk", AttributeValue.fromS("p1"), "sort_no", AttributeValue.fromN("1"), "user_name",
            AttributeValue.fromS("u"), "more_data", AttributeValue.fromS("m"));
    private static final Map<String, AttributeValue> STRICT_DOC_ITEM = Map.of("id", AttributeValue.fromS("k1"), "name", AttributeValue.fromS("n"), "extra",
            AttributeValue.fromS("x"));
    private static final Map<String, AttributeValue> STRICT_RANGED_ITEM = Map.of("pk", AttributeValue.fromS("p1"), "sort_no", AttributeValue.fromN("7"),
            "user_name", AttributeValue.fromS("u"), "more_data", AttributeValue.fromS("m"));
    private static final Map<String, AttributeValueUpdate> STRICT_DOC_UPDATES = Map.of("name", putAction(AttributeValue.fromS("n")), "extra",
            putAction(AttributeValue.fromS("x")));
    private static final Map<String, AttributeValueUpdate> STRICT_RANGED_UPDATES = Map.of("user_name", putAction(AttributeValue.fromS("u")), "more_data",
            putAction(AttributeValue.fromS("m")));

    private DynamoDbClient writeClient;
    private DynamoDbAsyncClient asyncClient;
    private DynamoDBExecutor writeExecutor;
    private AsyncDynamoDBExecutor asyncExecutor;

    @BeforeEach
    public void setUpWriteClients() {
        resetWriteClients();
    }

    private void resetWriteClients() {
        writeClient = mock(DynamoDbClient.class);
        asyncClient = mock(DynamoDbAsyncClient.class);
        writeExecutor = new DynamoDBExecutor(writeClient);
        asyncExecutor = new AsyncDynamoDBExecutor(asyncClient);
        when(writeClient.putItem(any(PutItemRequest.class))).thenReturn(PutItemResponse.builder().build());
        when(writeClient.updateItem(any(UpdateItemRequest.class))).thenReturn(UpdateItemResponse.builder().build());
        when(writeClient.batchWriteItem(any(BatchWriteItemRequest.class))).thenReturn(BatchWriteItemResponse.builder().build());
        when(asyncClient.putItem(any(PutItemRequest.class))).thenReturn(CompletableFuture.completedFuture(PutItemResponse.builder().build()));
        when(asyncClient.updateItem(any(UpdateItemRequest.class))).thenReturn(CompletableFuture.completedFuture(UpdateItemResponse.builder().build()));
        when(asyncClient.batchWriteItem(any(BatchWriteItemRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(BatchWriteItemResponse.builder().build()));
    }

    // ---- Key-attribute alias validation & fast-path parity ----

    @Test
    public void testMapperRejectsNonKeyPropertyWithKeyColumnName() {
        for (final NamingPolicy np : ALL_POLICIES) {
            final IllegalArgumentException syncEx = assertThrows(IllegalArgumentException.class,
                    () -> executor.mapper(ShadowedKeyEntity.class, "ShadowTable", np));
            assertTrue(syncEx.getMessage().contains("'shadow'") && syncEx.getMessage().contains("'PK'") && syncEx.getMessage().contains("'userId'"),
                    syncEx.getMessage());

            final IllegalArgumentException asyncEx = assertThrows(IllegalArgumentException.class,
                    () -> asyncExecutor.mapper(ShadowedKeyEntity.class, "ShadowTable", np));
            assertTrue(asyncEx.getMessage().contains("'shadow'") && asyncEx.getMessage().contains("'PK'"), asyncEx.getMessage());
        }

        assertThrows(IllegalArgumentException.class, () -> executor.mapper(ShadowedKeyEntity.class));
        assertThrows(IllegalArgumentException.class, () -> asyncExecutor.mapper(ShadowedKeyEntity.class));
    }

    @Test
    public void testMapperRejectsNamingPolicyAliasOfKeyAttributeOnlyUnderCollidingPolicy() {
        assertThrows(IllegalArgumentException.class, () -> executor.mapper(PolicyAliasEntity.class, "PolicyTable", NamingPolicy.SNAKE_CASE));
        assertThrows(IllegalArgumentException.class, () -> asyncExecutor.mapper(PolicyAliasEntity.class, "PolicyTable", NamingPolicy.SNAKE_CASE));

        assertNotNull(executor.mapper(PolicyAliasEntity.class, "PolicyTable", NamingPolicy.CAMEL_CASE));
        assertNotNull(asyncExecutor.mapper(PolicyAliasEntity.class, "PolicyTable", NamingPolicy.CAMEL_CASE));
    }

    @Test
    public void testMapperRejectsAliasOfSortKeyAttribute() {
        for (final NamingPolicy np : ALL_POLICIES) {
            for (final IllegalArgumentException ex : List.of(
                    assertThrows(IllegalArgumentException.class, () -> executor.mapper(SortKeyAliasSubEntity.class, "SortTable", np)),
                    assertThrows(IllegalArgumentException.class, () -> asyncExecutor.mapper(SortKeyAliasSubEntity.class, "SortTable", np)))) {
                assertTrue(ex.getMessage().contains("'legacySort'") && ex.getMessage().contains("'SK'") && ex.getMessage().contains("'sortKey'")
                        && !ex.getMessage().contains("'userId'"), np + ": " + ex.getMessage());
            }
            assertNotNull(executor.mapper(SortKeyEntity.class, "SortTable", np));
            assertNotNull(asyncExecutor.mapper(SortKeyEntity.class, "SortTable", np));
        }

        for (final IllegalArgumentException policyEx : List.of(
                assertThrows(IllegalArgumentException.class, () -> executor.mapper(SortKeyPolicyAliasEntity.class, "SortPolicyTable", NamingPolicy.SNAKE_CASE)),
                assertThrows(IllegalArgumentException.class,
                        () -> asyncExecutor.mapper(SortKeyPolicyAliasEntity.class, "SortPolicyTable", NamingPolicy.SNAKE_CASE)))) {
            assertTrue(policyEx.getMessage().contains("'sortKey'") && policyEx.getMessage().contains("'sort_key'") && policyEx.getMessage().contains("'sk'"),
                    policyEx.getMessage());
        }
        assertNotNull(executor.mapper(SortKeyPolicyAliasEntity.class, "SortPolicyTable", NamingPolicy.CAMEL_CASE));
        assertNotNull(asyncExecutor.mapper(SortKeyPolicyAliasEntity.class, "SortPolicyTable", NamingPolicy.CAMEL_CASE));

        final SortKeyAliasSubEntity sub = new SortKeyAliasSubEntity();
        sub.setUserId("u1");
        sub.setSortKey("real-sort");
        sub.setName("Alice");
        sub.setLegacySort("legacy-sort");

        final DynamoDBExecutor.Mapper<SortKeyEntity> syncMapper = executor.mapper(SortKeyEntity.class);
        assertThrows(IllegalArgumentException.class, () -> syncMapper.putItem(sub));
        assertThrows(IllegalArgumentException.class, () -> syncMapper.putItem(sub, "ALL_OLD"));
        assertThrows(IllegalArgumentException.class, () -> syncMapper.batchPutItem(List.of(sub)));
        assertThrows(IllegalArgumentException.class, () -> syncMapper.updateItem(sub));
        verifyNoInteractions(mockDynamoDbClient);

        final AsyncDynamoDBExecutor.Mapper<SortKeyEntity> asyncMapper = asyncExecutor.mapper(SortKeyEntity.class);
        assertThrows(IllegalArgumentException.class, () -> asyncMapper.putItem(sub));
        assertThrows(IllegalArgumentException.class, () -> asyncMapper.putItem(sub, "ALL_OLD"));
        assertThrows(IllegalArgumentException.class, () -> asyncMapper.batchPutItem(List.of(sub)));
        assertThrows(IllegalArgumentException.class, () -> asyncMapper.updateItem(sub));
        verifyNoInteractions(asyncClient);
    }

    @Test
    public void testMapperRefusesSubclassWithKeyAttributeAliasBeforeAnyRequest() {
        final KeyAliasSubEntity sub = new KeyAliasSubEntity();
        sub.setId("real-key");
        sub.setName("Alice");
        sub.setLegacyId("legacy-key");

        final DynamoDBExecutor.Mapper<TestEntity> syncMapper = executor.mapper(TestEntity.class);
        assertThrows(IllegalArgumentException.class, () -> syncMapper.putItem(sub));
        assertThrows(IllegalArgumentException.class, () -> syncMapper.putItem(sub, "ALL_OLD"));
        assertThrows(IllegalArgumentException.class, () -> syncMapper.batchPutItem(List.of(sub)));
        assertThrows(IllegalArgumentException.class, () -> syncMapper.updateItem(sub));
        verifyNoInteractions(mockDynamoDbClient);

        final AsyncDynamoDBExecutor.Mapper<TestEntity> asyncMapper = asyncExecutor.mapper(TestEntity.class);
        assertThrows(IllegalArgumentException.class, () -> asyncMapper.putItem(sub));
        assertThrows(IllegalArgumentException.class, () -> asyncMapper.putItem(sub, "ALL_OLD"));
        assertThrows(IllegalArgumentException.class, () -> asyncMapper.batchPutItem(List.of(sub)));
        assertThrows(IllegalArgumentException.class, () -> asyncMapper.updateItem(sub));
        verifyNoInteractions(asyncClient);

        final DynamoDBExecutor.Mapper<DynamoDBMappingFixtures.Doc> docMapper = executor.mapper(DynamoDBMappingFixtures.Doc.class, "T", NamingPolicy.CAMEL_CASE);
        final AsyncDynamoDBExecutor.Mapper<DynamoDBMappingFixtures.Doc> asyncDocMapper = asyncExecutor.mapper(DynamoDBMappingFixtures.Doc.class, "T",
                NamingPolicy.CAMEL_CASE);
        final AliasDoc aliasDoc = new AliasDoc();
        aliasDoc.setId("k");
        aliasDoc.setName("n");

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> docMapper.putItem(aliasDoc)),
                () -> assertThrows(IllegalArgumentException.class, () -> docMapper.updateItem(aliasDoc)),
                () -> assertThrows(IllegalArgumentException.class, () -> docMapper.batchPutItem(List.of(aliasDoc))),
                () -> assertThrows(IllegalArgumentException.class, () -> asyncDocMapper.putItem(aliasDoc)),
                () -> assertThrows(IllegalArgumentException.class, () -> asyncDocMapper.updateItem(aliasDoc)),
                () -> assertThrows(IllegalArgumentException.class, () -> asyncDocMapper.batchPutItem(List.of(aliasDoc))));
    }

    @Test
    public void testMapperCachesOnlyPassingSubclasses() throws Exception {
        final KeyAliasSubEntity sub = new KeyAliasSubEntity();
        sub.setId("real-key");
        sub.setName("Alice");
        sub.setLegacyId("legacy-key");
        final ParitySubEntity passing = fill(new ParitySubEntity());

        for (final Object mapper : new Object[] { executor.mapper(TestEntity.class), asyncExecutor.mapper(TestEntity.class) }) {
            for (int i = 0; i < 2; i++) {
                assertThrows(IllegalArgumentException.class, () -> invoke(mapper, "encodeEntityItem", sub));
                assertThrows(IllegalArgumentException.class, () -> invoke(mapper, "createUpdateItem", sub));
                assertFalse(checkedSubclasses(mapper).contains(KeyAliasSubEntity.class));
            }
        }

        for (final Object mapper : new Object[] { executor.mapper(ParityEntity.class, "ParityTable", NamingPolicy.CAMEL_CASE),
                asyncExecutor.mapper(ParityEntity.class, "ParityTable", NamingPolicy.CAMEL_CASE) }) {
            assertFalse(checkedSubclasses(mapper).contains(ParitySubEntity.class));
            invoke(mapper, "encodeEntityItem", passing);
            assertTrue(checkedSubclasses(mapper).contains(ParitySubEntity.class));
            assertEquals((Object) invoke(mapper, "encodeEntityItem", fill(new ParityEntity())), invoke(mapper, "encodeEntityItem", passing));
        }

        verifyNoInteractions(mockDynamoDbClient, asyncClient);
    }

    @Test
    public void testMapperFastPathsMatchGenericAndSubclassPaths() throws Exception {
        for (final NamingPolicy np : ALL_POLICIES) {
            final ParityEntity same = fill(new ParityEntity());
            final ParitySubEntity sub = fill(new ParitySubEntity());

            final Map<String, AttributeValue> genericItem = DynamoDBExecutor.toItem(same, np);
            final Map<String, AttributeValueUpdate> genericUpdate = DynamoDBExecutor.toUpdateItem(same, np);
            final String pk = "PK";
            final String sk = np.convert("sortKey");
            assertEquals(AttributeValue.fromS("u1"), genericItem.get(pk), np.name());
            assertEquals(AttributeValue.fromN("42"), genericItem.get(sk), np.name());
            assertFalse(genericItem.containsKey(np.convert("missing")), np.name());
            genericUpdate.remove(pk);
            genericUpdate.remove(sk);

            for (final Object mapper : new Object[] { executor.mapper(ParityEntity.class, "ParityTable", np),
                    asyncExecutor.mapper(ParityEntity.class, "ParityTable", np) }) {
                final String label = mapper.getClass().getName() + " " + np;

                final Map<String, AttributeValue> fastItem = invoke(mapper, "encodeEntityItem", same);
                final Map<String, AttributeValue> subItem = invoke(mapper, "encodeEntityItem", sub);
                assertOrderedEquals(genericItem, fastItem, label + " put fast vs generic");
                assertOrderedEquals(genericItem, subItem, label + " put subclass vs generic");

                final Map<String, AttributeValueUpdate> fastUpdate = invoke(mapper, "createUpdateItem", same);
                final Map<String, AttributeValueUpdate> subUpdate = invoke(mapper, "createUpdateItem", sub);
                assertOrderedEquals(genericUpdate, fastUpdate, label + " update fast vs generic");
                assertOrderedEquals(genericUpdate, subUpdate, label + " update subclass vs generic");
            }
        }
    }

    // ---- Subclass validated-key preservation & single-read guarantees ----

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    public void testPutOfSubclassWritesValidatedHashKeyAndPreservesKeyOrder(final boolean async) throws Exception {
        final Map<String, AttributeValue> item = put(async, Doc.class, new SubDoc("n", "x", "first", "second"), NamingPolicy.CAMEL_CASE, false);
        assertEquals(DOC_ITEM, item);
        assertEquals(new ArrayList<>(DynamoDBExecutor.toItem(new SubDoc("n", "x", "k")).keySet()), new ArrayList<>(item.keySet()));

        resetWriteClients();
        assertEquals(DOC_ITEM, put(async, Doc.class, new SubDoc("n", "x", "first", null), NamingPolicy.CAMEL_CASE, false));

        resetWriteClients();
        assertEquals(DOC_ITEM, put(async, Doc.class, new SubDoc("n", "x", "first", ""), NamingPolicy.CAMEL_CASE, true));
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    public void testBatchPutAndCompositeKeyPutOfSubclassesWriteValidatedKeys(final boolean async) throws Exception {
        final List<WriteRequest> docWrites = batchPut(async, Doc.class, List.of(new SubDoc("n", "x", "first", "second"), new SubDoc("n", "x", "first", null)),
                NamingPolicy.CAMEL_CASE);
        assertEquals(DOC_ITEM, docWrites.get(0).putRequest().item());
        assertEquals(DOC_ITEM, docWrites.get(1).putRequest().item());

        resetWriteClients();
        assertEquals(RANGED_ITEM, put(async, Ranged.class, new SubRanged(new String[] { "p1", "p2" }, new Integer[] { 1, 2 }), NamingPolicy.SNAKE_CASE, false));

        resetWriteClients();
        final List<WriteRequest> rangedWrites = batchPut(async, Ranged.class, List.of(new SubRanged(new String[] { "p1", null }, new Integer[] { 1, null })),
                NamingPolicy.SNAKE_CASE);
        assertEquals(RANGED_ITEM, rangedWrites.get(0).putRequest().item());
    }

    @ParameterizedTest
    @CsvSource({ "false,false,true", "false,false,false", "false,true,true", "true,false,true", "true,false,false", "true,true,true" })
    public void testPutOfSubclassReadsHashKeyOnce(final boolean async, final boolean withReturnValues, final boolean throwOnSecondRead) throws Exception {
        final CountingDoc doc = new CountingDoc("k1", "n", "x", throwOnSecondRead);

        assertEquals(STRICT_DOC_ITEM, put(async, Doc.class, doc, NamingPolicy.CAMEL_CASE, withReturnValues));
        assertEquals(1, doc.idReadCount());
    }

    @ParameterizedTest
    @CsvSource({ "false,false,true", "false,true,false", "true,false,true", "true,true,false" })
    public void testPutOfSubclassReadsHashAndRangeKeysOnce(final boolean async, final boolean withReturnValues, final boolean throwOnSecondRead)
            throws Exception {
        final CountingRanged ranged = new CountingRanged("p1", 7, throwOnSecondRead);

        assertEquals(STRICT_RANGED_ITEM, put(async, Ranged.class, ranged, NamingPolicy.SNAKE_CASE, withReturnValues));
        assertEquals(1, ranged.partReadCount());
        assertEquals(1, ranged.sortReadCount());
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    public void testBatchPutOfSubclassesReadsEachKeyOnce(final boolean async) throws Exception {
        final CountingDoc strictDoc = new CountingDoc("k1", "n", "x", true);
        final CountingDoc countingDoc = new CountingDoc("k1", "n", "x", false);
        final List<WriteRequest> docWrites = batchPut(async, Doc.class, List.of(strictDoc, countingDoc), NamingPolicy.CAMEL_CASE);

        assertEquals(STRICT_DOC_ITEM, docWrites.get(0).putRequest().item());
        assertEquals(STRICT_DOC_ITEM, docWrites.get(1).putRequest().item());
        assertEquals(1, strictDoc.idReadCount());
        assertEquals(1, countingDoc.idReadCount());

        resetWriteClients();

        final CountingRanged strict = new CountingRanged("p1", 7, true);
        final CountingRanged counting = new CountingRanged("p1", 7, false);
        final List<WriteRequest> writes = batchPut(async, Ranged.class, List.of(strict, counting), NamingPolicy.SNAKE_CASE);

        assertEquals(STRICT_RANGED_ITEM, writes.get(0).putRequest().item());
        assertEquals(STRICT_RANGED_ITEM, writes.get(1).putRequest().item());
        assertEquals(1, strict.partReadCount());
        assertEquals(1, strict.sortReadCount());
        assertEquals(1, counting.partReadCount());
        assertEquals(1, counting.sortReadCount());
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    public void testPutOfSubclassMatchesToItemAcrossPoliciesAndFieldHiding(final boolean async) throws Exception {
        for (final NamingPolicy policy : WRITE_POLICIES) {
            assertPutEqualsToItem(async, Doc.class, new CountingDoc("k1", "n", "x", false), policy);
            assertPutEqualsToItem(async, Doc.class, new CountingDoc("k1", null, "x", false), policy);
            assertPutEqualsToItem(async, Doc.class, new CountingDoc("k1", "n", null, false), policy);
            assertPutEqualsToItem(async, Ranged.class, new CountingRanged("p1", 7, false), policy);

            final CountingRanged noOptionals = new CountingRanged("p1", 7, false);
            noOptionals.setUserName(null);
            noOptionals.setMoreData(null);
            assertPutEqualsToItem(async, Ranged.class, noOptionals, policy);

            final HidingDoc hiding = new HidingDoc();
            hiding.setId("h1");
            hiding.setLabel("l");
            hiding.setCount(3);
            assertPutEqualsToItem(async, FieldDoc.class, hiding, policy);

            final HidingDoc sparse = new HidingDoc();
            sparse.setId("h2");
            assertPutEqualsToItem(async, FieldDoc.class, sparse, policy);

            final RemappedDoc remapped = new RemappedDoc();
            remapped.setId("r1");
            remapped.setLabel("l");
            resetWriteClients();
            final Map<String, AttributeValue> item = put(async, FieldDoc.class, remapped, policy, false);
            final String keyAttr = policy == NamingPolicy.SCREAMING_SNAKE_CASE ? "ID" : "id";
            final Map<String, AttributeValue> expected = DynamoDBExecutor.toItem(remapped, policy);
            expected.put(keyAttr, AttributeValue.fromS("r1"));
            assertEquals(new ArrayList<>(expected.entrySet()), new ArrayList<>(item.entrySet()));
        }
    }

    @ParameterizedTest
    @CsvSource({ "false,false,true", "false,false,false", "false,true,true", "true,false,true", "true,false,false", "true,true,true" })
    public void testUpdateOfSubclassReadsHashKeyOnce(final boolean async, final boolean withReturnValues, final boolean throwOnSecondRead) throws Exception {
        final CountingDoc doc = new CountingDoc("k1", "n", "x", throwOnSecondRead);
        final UpdateItemRequest request = update(async, Doc.class, doc, NamingPolicy.CAMEL_CASE, withReturnValues);

        assertEquals(Map.of("id", AttributeValue.fromS("k1")), request.key());
        assertEquals(STRICT_DOC_UPDATES, request.attributeUpdates());
        assertEquals(1, doc.idReadCount());
    }

    @ParameterizedTest
    @CsvSource({ "false,false,true", "false,true,false", "true,false,true", "true,true,false" })
    public void testUpdateOfSubclassReadsHashAndRangeKeysOnce(final boolean async, final boolean withReturnValues, final boolean throwOnSecondRead)
            throws Exception {
        final CountingRanged ranged = new CountingRanged("p1", 7, throwOnSecondRead);
        final UpdateItemRequest request = update(async, Ranged.class, ranged, NamingPolicy.SNAKE_CASE, withReturnValues);

        assertEquals(Map.of("pk", AttributeValue.fromS("p1"), "sort_no", AttributeValue.fromN("7")), request.key());
        assertEquals(STRICT_RANGED_UPDATES, request.attributeUpdates());
        assertEquals(1, ranged.partReadCount());
        assertEquals(1, ranged.sortReadCount());
    }

    @Test
    public void testUpdateOfSubclassWithoutNonKeyAttributesIsRefusedAfterOneKeyRead() {
        final CountingDoc syncDoc = new CountingDoc("k1", null, null, true);
        final DynamoDBExecutor.Mapper<Doc> mapper = writeExecutor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE);

        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> mapper.updateItem(syncDoc));
        assertEquals("No non-key attributes to update for table 'T'", e.getMessage());
        assertEquals(1, syncDoc.idReadCount());

        final CountingDoc asyncDoc = new CountingDoc("k1", null, null, true);
        final AsyncDynamoDBExecutor.Mapper<Doc> asyncMapper = asyncExecutor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE);

        e = assertThrows(IllegalArgumentException.class, () -> asyncMapper.updateItem(asyncDoc));
        assertEquals("No non-key attributes to update for table 'T'", e.getMessage());
        assertEquals(1, asyncDoc.idReadCount());
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    public void testUpdateOfSubclassMatchesToUpdateItemWithoutKeyAcrossPolicies(final boolean async) throws Exception {
        for (final NamingPolicy policy : WRITE_POLICIES) {
            final String idAttr = policy == NamingPolicy.SCREAMING_SNAKE_CASE ? "ID" : "id";
            final String sortAttr = policy == NamingPolicy.CAMEL_CASE ? "sortNo" : policy == NamingPolicy.SNAKE_CASE ? "sort_no" : "SORT_NO";

            assertUpdateEqualsToUpdateItem(async, Doc.class, new CountingDoc("k1", "n", "x", false), policy, idAttr);
            assertUpdateEqualsToUpdateItem(async, Doc.class, new CountingDoc("k1", null, "x", false), policy, idAttr);
            assertUpdateEqualsToUpdateItem(async, Doc.class, new CountingDoc("k1", "n", null, false), policy, idAttr);
            assertUpdateEqualsToUpdateItem(async, Ranged.class, new CountingRanged("p1", 7, false), policy, "pk", sortAttr);

            final CountingRanged oneOptional = new CountingRanged("p1", 7, false);
            oneOptional.setUserName(null);
            assertUpdateEqualsToUpdateItem(async, Ranged.class, oneOptional, policy, "pk", sortAttr);

            final HidingDoc hiding = new HidingDoc();
            hiding.setId("h1");
            hiding.setLabel("l");
            hiding.setCount(3);
            assertUpdateEqualsToUpdateItem(async, FieldDoc.class, hiding, policy, idAttr);

            final HidingDoc sparse = new HidingDoc();
            sparse.setId("h2");
            assertUpdateEqualsToUpdateItem(async, FieldDoc.class, sparse, policy, idAttr);

            final RemappedDoc remapped = new RemappedDoc();
            remapped.setId("r1");
            remapped.setLabel("l");
            resetWriteClients();
            final UpdateItemRequest request = update(async, FieldDoc.class, remapped, policy, false);
            final Map<String, AttributeValueUpdate> expected = DynamoDBExecutor.toUpdateItem(remapped, policy);
            expected.remove(idAttr);
            assertEquals(new ArrayList<>(expected.entrySet()), new ArrayList<>(request.attributeUpdates().entrySet()));
            assertEquals(Map.of(idAttr, AttributeValue.fromS("r1")), request.key());
        }
    }

    // ---- Helpers ----

    private static AttributeValueUpdate putAction(final AttributeValue value) {
        return AttributeValueUpdate.builder().action(AttributeAction.PUT).value(value).build();
    }

    private <T> Map<String, AttributeValue> put(final boolean async, final Class<T> mappedClass, final T entity, final NamingPolicy policy,
            final boolean withReturnValues) throws Exception {
        final ArgumentCaptor<PutItemRequest> puts = ArgumentCaptor.forClass(PutItemRequest.class);
        if (async) {
            final AsyncDynamoDBExecutor.Mapper<T> mapper = asyncExecutor.mapper(mappedClass, "T", policy);
            (withReturnValues ? mapper.putItem(entity, "ALL_OLD") : mapper.putItem(entity)).get(5, TimeUnit.SECONDS);
            verify(asyncClient).putItem(puts.capture());
        } else {
            final DynamoDBExecutor.Mapper<T> mapper = writeExecutor.mapper(mappedClass, "T", policy);
            if (withReturnValues) {
                mapper.putItem(entity, "ALL_OLD");
            } else {
                mapper.putItem(entity);
            }
            verify(writeClient).putItem(puts.capture());
        }
        return puts.getValue().item();
    }

    private <T> List<WriteRequest> batchPut(final boolean async, final Class<T> mappedClass, final List<? extends T> entities, final NamingPolicy policy)
            throws Exception {
        final ArgumentCaptor<BatchWriteItemRequest> batches = ArgumentCaptor.forClass(BatchWriteItemRequest.class);
        if (async) {
            asyncExecutor.mapper(mappedClass, "T", policy).batchPutItem(entities).get(5, TimeUnit.SECONDS);
            verify(asyncClient).batchWriteItem(batches.capture());
        } else {
            writeExecutor.mapper(mappedClass, "T", policy).batchPutItem(entities);
            verify(writeClient).batchWriteItem(batches.capture());
        }
        return batches.getValue().requestItems().get("T");
    }

    private <T> UpdateItemRequest update(final boolean async, final Class<T> mappedClass, final T entity, final NamingPolicy policy,
            final boolean withReturnValues) throws Exception {
        final ArgumentCaptor<UpdateItemRequest> requests = ArgumentCaptor.forClass(UpdateItemRequest.class);
        if (async) {
            final AsyncDynamoDBExecutor.Mapper<T> mapper = asyncExecutor.mapper(mappedClass, "T", policy);
            (withReturnValues ? mapper.updateItem(entity, "ALL_NEW") : mapper.updateItem(entity)).get(5, TimeUnit.SECONDS);
            verify(asyncClient).updateItem(requests.capture());
        } else {
            final DynamoDBExecutor.Mapper<T> mapper = writeExecutor.mapper(mappedClass, "T", policy);
            if (withReturnValues) {
                mapper.updateItem(entity, "ALL_NEW");
            } else {
                mapper.updateItem(entity);
            }
            verify(writeClient).updateItem(requests.capture());
        }
        return requests.getValue();
    }

    private <T> void assertPutEqualsToItem(final boolean async, final Class<T> mappedClass, final T entity, final NamingPolicy policy) throws Exception {
        resetWriteClients();
        final Map<String, AttributeValue> item = put(async, mappedClass, entity, policy, false);
        final Map<String, AttributeValue> expected = DynamoDBExecutor.toItem(entity, policy);
        assertEquals(expected, item);
        assertEquals(new ArrayList<>(expected.entrySet()), new ArrayList<>(item.entrySet()));
    }

    private <T> void assertUpdateEqualsToUpdateItem(final boolean async, final Class<T> mappedClass, final T entity, final NamingPolicy policy,
            final String... keyAttrs) throws Exception {
        resetWriteClients();
        final UpdateItemRequest request = update(async, mappedClass, entity, policy, false);
        final Map<String, AttributeValue> item = DynamoDBExecutor.toItem(entity, policy);
        final Map<String, AttributeValueUpdate> expected = DynamoDBExecutor.toUpdateItem(entity, policy);
        final Map<String, AttributeValue> expectedKey = new HashMap<>();

        for (final String keyAttr : keyAttrs) {
            expected.remove(keyAttr);
            expectedKey.put(keyAttr, item.get(keyAttr));
        }

        assertEquals(new ArrayList<>(expected.entrySet()), new ArrayList<>(request.attributeUpdates().entrySet()));
        assertEquals(expectedKey, request.key());
    }

    private static Set<?> checkedSubclasses(final Object mapper) throws Exception {
        final Field field = mapper.getClass().getDeclaredField("checkedSubclasses");
        field.setAccessible(true);
        return (Set<?>) field.get(mapper);
    }

    private static void assertOrderedEquals(final Map<String, ?> expected, final Map<String, ?> actual, final String label) {
        assertEquals(expected, actual, label);
        assertEquals(new ArrayList<>(expected.keySet()), new ArrayList<>(actual.keySet()), label);
    }

    @SuppressWarnings("unchecked")
    private static <R> R invoke(final Object mapper, final String methodName, final Object entity) throws Exception {
        final boolean withKey = "createUpdateItem".equals(methodName);
        final Method method = withKey ? mapper.getClass().getDeclaredMethod(methodName, Object.class, Map.class)
                : mapper.getClass().getDeclaredMethod(methodName, Object.class);
        method.setAccessible(true);

        try {
            return (R) (withKey ? method.invoke(mapper, entity, invoke(mapper, "createKey", entity)) : method.invoke(mapper, entity));
        } catch (final InvocationTargetException e) {
            throw (Exception) e.getCause();
        }
    }

    private static <E extends ParityEntity> E fill(final E e) {
        e.setNote("n");
        e.setUserId("u1");
        e.setCount(7);
        e.setActive(Boolean.TRUE);
        e.setSortKey(42L);
        e.setDisplayName("Ada");
        e.setBlob(new byte[] { 1, 2, 3 });
        e.setTags(List.of("a", "b"));
        final Map<String, Object> attrs = new LinkedHashMap<>();
        attrs.put("k", 1);
        attrs.put("s", "v");
        e.setAttrs(attrs);
        return e;
    }

    // ---- Fixtures ----

    @Table(name = "ShadowTable")
    public static class ShadowedKeyEntity {
        @Id
        @Column("PK")
        private String userId;
        @Id
        private String sortKey;
        private String firstName;
        @Column("PK")
        private String shadow;

        public String getUserId() {
            return userId;
        }

        public void setUserId(final String userId) {
            this.userId = userId;
        }

        public String getSortKey() {
            return sortKey;
        }

        public void setSortKey(final String sortKey) {
            this.sortKey = sortKey;
        }

        public String getFirstName() {
            return firstName;
        }

        public void setFirstName(final String firstName) {
            this.firstName = firstName;
        }

        public String getShadow() {
            return shadow;
        }

        public void setShadow(final String shadow) {
            this.shadow = shadow;
        }
    }

    @Table(name = "PolicyTable")
    public static class PolicyAliasEntity {
        @Id
        @Column("user_id")
        private String id;
        private String userId;
        private String name;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getUserId() {
            return userId;
        }

        public void setUserId(final String userId) {
            this.userId = userId;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    @Table(name = "TestTable")
    public static class KeyAliasSubEntity extends TestEntity {
        @Column("id")
        private String legacyId;

        public String getLegacyId() {
            return legacyId;
        }

        public void setLegacyId(final String legacyId) {
            this.legacyId = legacyId;
        }
    }

    @Table(name = "ParityTable")
    public static class ParityEntity {
        private String note;
        @Id
        @Column("PK")
        private String userId;
        private Integer count;
        private Boolean active;
        @Id
        private Long sortKey;
        @Column("display")
        private String displayName;
        private byte[] blob;
        private List<String> tags;
        private Map<String, Object> attrs;
        private String missing;

        public String getNote() {
            return note;
        }

        public void setNote(final String note) {
            this.note = note;
        }

        public String getUserId() {
            return userId;
        }

        public void setUserId(final String userId) {
            this.userId = userId;
        }

        public Integer getCount() {
            return count;
        }

        public void setCount(final Integer count) {
            this.count = count;
        }

        public Boolean getActive() {
            return active;
        }

        public void setActive(final Boolean active) {
            this.active = active;
        }

        public Long getSortKey() {
            return sortKey;
        }

        public void setSortKey(final Long sortKey) {
            this.sortKey = sortKey;
        }

        public String getDisplayName() {
            return displayName;
        }

        public void setDisplayName(final String displayName) {
            this.displayName = displayName;
        }

        public byte[] getBlob() {
            return blob;
        }

        public void setBlob(final byte[] blob) {
            this.blob = blob;
        }

        public List<String> getTags() {
            return tags;
        }

        public void setTags(final List<String> tags) {
            this.tags = tags;
        }

        public Map<String, Object> getAttrs() {
            return attrs;
        }

        public void setAttrs(final Map<String, Object> attrs) {
            this.attrs = attrs;
        }

        public String getMissing() {
            return missing;
        }

        public void setMissing(final String missing) {
            this.missing = missing;
        }
    }

    @Table(name = "ParityTable")
    public static class ParitySubEntity extends ParityEntity {
    }

    @Table(name = "SortTable")
    public static class SortKeyEntity {
        @Id
        @Column("PK")
        private String userId;
        @Id
        @Column("SK")
        private String sortKey;
        private String name;

        public String getUserId() {
            return userId;
        }

        public void setUserId(final String userId) {
            this.userId = userId;
        }

        public String getSortKey() {
            return sortKey;
        }

        public void setSortKey(final String sortKey) {
            this.sortKey = sortKey;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    @Table(name = "SortTable")
    public static class SortKeyAliasSubEntity extends SortKeyEntity {
        @Column("SK")
        private String legacySort;

        public String getLegacySort() {
            return legacySort;
        }

        public void setLegacySort(final String legacySort) {
            this.legacySort = legacySort;
        }
    }

    @Table(name = "SortPolicyTable")
    public static class SortKeyPolicyAliasEntity {
        @Id
        private String userId;
        @Id
        @Column("sort_key")
        private String sk;
        private String sortKey;

        public String getUserId() {
            return userId;
        }

        public void setUserId(final String userId) {
            this.userId = userId;
        }

        public String getSk() {
            return sk;
        }

        public void setSk(final String sk) {
            this.sk = sk;
        }

        public String getSortKey() {
            return sortKey;
        }

        public void setSortKey(final String sortKey) {
            this.sortKey = sortKey;
        }
    }

    @AccessFieldByMethod
    public static class Doc {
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

    @AccessFieldByMethod
    public static class SubDoc extends Doc {
        private final List<String> ids;
        private int reads;
        private String extra;

        public SubDoc() {
            ids = List.of();
        }

        SubDoc(final String name, final String extra, final String... ids) {
            setName(name);
            this.extra = extra;
            this.ids = Arrays.asList(ids);
        }

        @Override
        public String getId() {
            return ids.get(Math.min(reads++, ids.size() - 1));
        }

        public String getExtra() {
            return extra;
        }

        public void setExtra(final String extra) {
            this.extra = extra;
        }
    }

    @AccessFieldByMethod
    public static class CountingDoc extends Doc {
        private final String idValue;
        private final boolean throwOnSecondRead;
        private int idReads;
        private String extra;

        public CountingDoc() {
            this(null, null, null, false);
        }

        CountingDoc(final String id, final String name, final String extra, final boolean throwOnSecondRead) {
            idValue = id;
            setName(name);
            this.extra = extra;
            this.throwOnSecondRead = throwOnSecondRead;
        }

        @Override
        public String getId() {
            if (++idReads > 1 && throwOnSecondRead) {
                throw new IllegalStateException("ID read " + idReads + " times");
            }
            return idValue;
        }

        int idReadCount() {
            return idReads;
        }

        public String getExtra() {
            return extra;
        }

        public void setExtra(final String extra) {
            this.extra = extra;
        }
    }

    @AccessFieldByMethod
    public static class Ranged {
        @Id
        @Column("pk")
        private String partId;
        @Id
        private Integer sortNo;
        private String userName = "u";

        public String getPartId() {
            return partId;
        }

        public void setPartId(final String partId) {
            this.partId = partId;
        }

        public Integer getSortNo() {
            return sortNo;
        }

        public void setSortNo(final Integer sortNo) {
            this.sortNo = sortNo;
        }

        public String getUserName() {
            return userName;
        }

        public void setUserName(final String userName) {
            this.userName = userName;
        }
    }

    @AccessFieldByMethod
    public static class SubRanged extends Ranged {
        private final String[] parts;
        private final Integer[] sorts;
        private int partReads;
        private int sortReads;
        private String moreData = "m";

        public SubRanged() {
            this(new String[] { "p" }, new Integer[] { 0 });
        }

        SubRanged(final String[] parts, final Integer[] sorts) {
            this.parts = parts;
            this.sorts = sorts;
        }

        @Override
        public String getPartId() {
            return parts[Math.min(partReads++, parts.length - 1)];
        }

        @Override
        public Integer getSortNo() {
            return sorts[Math.min(sortReads++, sorts.length - 1)];
        }

        public String getMoreData() {
            return moreData;
        }

        public void setMoreData(final String moreData) {
            this.moreData = moreData;
        }
    }

    @AccessFieldByMethod
    public static class CountingRanged extends Ranged {
        private final String part;
        private final Integer sort;
        private final boolean throwOnSecondRead;
        private int partReads;
        private int sortReads;
        @Column("more_data")
        private String moreData = "m";

        public CountingRanged() {
            this(null, null, false);
        }

        CountingRanged(final String part, final Integer sort, final boolean throwOnSecondRead) {
            this.part = part;
            this.sort = sort;
            this.throwOnSecondRead = throwOnSecondRead;
        }

        @Override
        public String getPartId() {
            if (++partReads > 1 && throwOnSecondRead) {
                throw new IllegalStateException("Hash key read " + partReads + " times");
            }
            return part;
        }

        @Override
        public Integer getSortNo() {
            if (++sortReads > 1 && throwOnSecondRead) {
                throw new IllegalStateException("Range key read " + sortReads + " times");
            }
            return sort;
        }

        int partReadCount() {
            return partReads;
        }

        int sortReadCount() {
            return sortReads;
        }

        public String getMoreData() {
            return moreData;
        }

        public void setMoreData(final String moreData) {
            this.moreData = moreData;
        }
    }

    public static class FieldDoc {
        private String label;
        @Id
        private String id;
        private Integer count;

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public Integer getCount() {
            return count;
        }

        public void setCount(final Integer count) {
            this.count = count;
        }
    }

    public static class HidingDoc extends FieldDoc {
        @Id
        private String id;
        private String tailNote = "t";

        @Override
        public String getId() {
            return id;
        }

        @Override
        public void setId(final String id) {
            super.setId(id);
            this.id = id;
        }

        public String getTailNote() {
            return tailNote;
        }

        public void setTailNote(final String tailNote) {
            this.tailNote = tailNote;
        }
    }

    public static class RemappedDoc extends FieldDoc {
        @Id
        @Column("doc_key")
        private String id;

        @Override
        public String getId() {
            return id;
        }

        @Override
        public void setId(final String id) {
            super.setId(id);
            this.id = id;
        }
    }
}
