/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.aws.dynamodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;

import com.amazonaws.services.dynamodbv2.AmazonDynamoDBClient;
import com.amazonaws.services.dynamodbv2.model.AttributeAction;
import com.amazonaws.services.dynamodbv2.model.AttributeValue;
import com.amazonaws.services.dynamodbv2.model.AttributeValueUpdate;
import com.amazonaws.services.dynamodbv2.model.BatchWriteItemResult;
import com.amazonaws.services.dynamodbv2.model.PutItemResult;
import com.amazonaws.services.dynamodbv2.model.WriteRequest;
import com.landawn.abacus.annotation.AccessFieldByMethod;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.util.NamingPolicy;

/**
 * SDK v1 {@link DynamoDBExecutor.Mapper} key-attribute rules: key-alias rejection for partition and sort keys,
 * same-class fast-path parity with {@code toItem}/{@code toUpdateItem}, and single-read validated key handling
 * on subclass puts and updates.
 */
public class DynamoDBMapperKeyHandlingTest extends DynamoDBExecutorTestSupport {

    private static final NamingPolicy[] ALL_POLICIES = { NamingPolicy.CAMEL_CASE, NamingPolicy.NO_CHANGE, NamingPolicy.SNAKE_CASE,
            NamingPolicy.SCREAMING_SNAKE_CASE };
    private static final List<NamingPolicy> NAMING_POLICIES = List.of(NamingPolicy.CAMEL_CASE, NamingPolicy.SNAKE_CASE, NamingPolicy.SCREAMING_SNAKE_CASE);

    private static final Map<String, AttributeValue> STRICT_DOC_ITEM = Map.of("id", new AttributeValue("k1"), "name", new AttributeValue("n"), "extra",
            new AttributeValue("x"));
    private static final Map<String, AttributeValue> STRICT_RANGED_ITEM = Map.of("pk", new AttributeValue("p1"), "sort_no", new AttributeValue().withN("7"),
            "user_name", new AttributeValue("u"), "more_data", new AttributeValue("m"));
    private static final Map<String, AttributeValueUpdate> STRICT_DOC_UPDATES = Map.of("name", put(new AttributeValue("n")), "extra",
            put(new AttributeValue("x")));
    private static final Map<String, AttributeValueUpdate> STRICT_RANGED_UPDATES = Map.of("user_name", put(new AttributeValue("u")), "more_data",
            put(new AttributeValue("m")));

    // ---- Key-attribute aliasing & fast-path parity ----

    @Test
    void rejectsNonKeyPropertyAliasingPartitionOrSortKeyAttribute() {
        for (final NamingPolicy np : ALL_POLICIES) {
            final IllegalArgumentException pkEx = assertThrows(IllegalArgumentException.class,
                    () -> executor.mapper(ShadowedKeyEntity.class, "ShadowTable", np));
            assertTrue(pkEx.getMessage().contains("'shadow'") && pkEx.getMessage().contains("'PK'") && pkEx.getMessage().contains("'userId'"),
                    pkEx.getMessage());

            final IllegalArgumentException skEx = assertThrows(IllegalArgumentException.class,
                    () -> executor.mapper(SortKeyAliasSubEntity.class, "SortTable", np));
            assertTrue(skEx.getMessage().contains("'legacySort'") && skEx.getMessage().contains("'SK'") && skEx.getMessage().contains("'sortKey'")
                    && !skEx.getMessage().contains("'userId'"), skEx.getMessage());
            assertNotNull(executor.mapper(SortKeyEntity.class, "SortTable", np));
        }

        assertThrows(IllegalArgumentException.class, () -> executor.mapper(ShadowedKeyEntity.class));
        assertThrows(IllegalArgumentException.class, () -> executor.mapper(PolicyAliasEntity.class, "PolicyTable", NamingPolicy.SNAKE_CASE));
        assertNotNull(executor.mapper(PolicyAliasEntity.class, "PolicyTable", NamingPolicy.CAMEL_CASE));

        final IllegalArgumentException sortPolicyEx = assertThrows(IllegalArgumentException.class,
                () -> executor.mapper(SortKeyPolicyAliasEntity.class, "SortPolicyTable", NamingPolicy.SNAKE_CASE));
        assertTrue(sortPolicyEx.getMessage().contains("'sortKey'") && sortPolicyEx.getMessage().contains("'sort_key'")
                && sortPolicyEx.getMessage().contains("'sk'"), sortPolicyEx.getMessage());
        assertNotNull(executor.mapper(SortKeyPolicyAliasEntity.class, "SortPolicyTable", NamingPolicy.CAMEL_CASE));
    }

    @Test
    void subclassWithKeyAttributeAliasIsRefusedWithoutCachingFailuresWhilePassingSubclassIsCached() throws Exception {
        final KeyAliasSubEntity pkSub = new KeyAliasSubEntity();
        pkSub.setId("real-key");
        pkSub.setName("Alice");
        pkSub.setLegacyId("legacy-key");

        final DynamoDBExecutor.Mapper<TestEntity> pkMapper = executor.mapper(TestEntity.class);
        for (int i = 0; i < 2; i++) {
            assertThrows(IllegalArgumentException.class, () -> pkMapper.putItem(pkSub));
            assertThrows(IllegalArgumentException.class, () -> pkMapper.putItem(pkSub, "ALL_OLD"));
            assertThrows(IllegalArgumentException.class, () -> pkMapper.batchPutItem(List.of(pkSub)));
            assertThrows(IllegalArgumentException.class, () -> pkMapper.updateItem(pkSub));
            assertFalse(checkedSubclasses(pkMapper).contains(KeyAliasSubEntity.class));
        }

        final SortKeyAliasSubEntity skSub = new SortKeyAliasSubEntity();
        skSub.setUserId("u1");
        skSub.setSortKey("real-sort");
        skSub.setName("Alice");
        skSub.setLegacySort("legacy-sort");

        final DynamoDBExecutor.Mapper<SortKeyEntity> skMapper = executor.mapper(SortKeyEntity.class);
        assertThrows(IllegalArgumentException.class, () -> skMapper.putItem(skSub));
        assertThrows(IllegalArgumentException.class, () -> skMapper.putItem(skSub, "ALL_OLD"));
        assertThrows(IllegalArgumentException.class, () -> skMapper.batchPutItem(List.of(skSub)));
        assertThrows(IllegalArgumentException.class, () -> skMapper.updateItem(skSub));

        final DynamoDBExecutor.Mapper<ParityEntity> parityMapper = executor.mapper(ParityEntity.class, "ParityTable", NamingPolicy.CAMEL_CASE);
        final ParitySubEntity passing = fill(new ParitySubEntity());
        assertFalse(checkedSubclasses(parityMapper).contains(ParitySubEntity.class));
        invoke(parityMapper, "encodeEntityItem", passing);
        assertTrue(checkedSubclasses(parityMapper).contains(ParitySubEntity.class));
        assertEquals((Object) invoke(parityMapper, "encodeEntityItem", fill(new ParityEntity())), invoke(parityMapper, "encodeEntityItem", passing));

        verifyNoInteractions(mockDynamoDBClient);
    }

    @Test
    void fastPathsMatchGenericAndSubclassPaths() throws Exception {
        for (final NamingPolicy np : ALL_POLICIES) {
            final ParityEntity same = fill(new ParityEntity());
            final ParitySubEntity sub = fill(new ParitySubEntity());

            final Map<String, AttributeValue> genericItem = DynamoDBExecutor.toItem(same, np);
            final Map<String, AttributeValueUpdate> genericUpdate = DynamoDBExecutor.toUpdateItem(same, np);
            final String pk = "PK";
            final String sk = np.convert("sortKey");
            assertEquals(new AttributeValue().withS("u1"), genericItem.get(pk), np.name());
            assertEquals(new AttributeValue().withN("42"), genericItem.get(sk), np.name());
            assertFalse(genericItem.containsKey(np.convert("missing")), np.name());
            genericUpdate.remove(pk);
            genericUpdate.remove(sk);

            final DynamoDBExecutor.Mapper<ParityEntity> mapper = executor.mapper(ParityEntity.class, "ParityTable", np);

            assertOrderedEquals(genericItem, invoke(mapper, "encodeEntityItem", same), np + " put fast vs generic");
            assertOrderedEquals(genericItem, invoke(mapper, "encodeEntityItem", sub), np + " put subclass vs generic");
            assertOrderedEquals(genericUpdate, invoke(mapper, "createUpdateItem", same), np + " update fast vs generic");
            assertOrderedEquals(genericUpdate, invoke(mapper, "createUpdateItem", sub), np + " update subclass vs generic");
        }
    }

    // ---- Subclass puts: validated key preservation & single key read ----

    @Test
    void subclassPutsWriteValidatedHashKeyNotSecondRead() {
        final AmazonDynamoDBClient client = stubbedWriteClient();
        final DynamoDBExecutor exec = new DynamoDBExecutor(client);
        final DynamoDBExecutor.Mapper<Doc> mapper = exec.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE);

        mapper.putItem(new SubDoc("n", "x", "first", "second"));
        final Map<String, AttributeValue> firstPut = capturedPut(client);
        assertEquals(Map.of("id", new AttributeValue("first"), "name", new AttributeValue("n"), "extra", new AttributeValue("x")), firstPut);
        assertEquals(new ArrayList<>(DynamoDBExecutor.toItem(new SubDoc("n", "x", "k")).keySet()), new ArrayList<>(firstPut.keySet()));

        final AmazonDynamoDBClient nullSecondClient = stubbedWriteClient();
        new DynamoDBExecutor(nullSecondClient).mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE).putItem(new SubDoc("n", "x", "first", null));
        assertEquals(Map.of("id", new AttributeValue("first"), "name", new AttributeValue("n"), "extra", new AttributeValue("x")),
                capturedPut(nullSecondClient));

        final AmazonDynamoDBClient returnValuesClient = stubbedWriteClient();
        new DynamoDBExecutor(returnValuesClient).mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE).putItem(new SubDoc("n", "x", "first", ""), "ALL_OLD");
        @SuppressWarnings("unchecked")
        final ArgumentCaptor<Map<String, AttributeValue>> rvItems = ArgumentCaptor.forClass(Map.class);
        verify(returnValuesClient).putItem(eq("T"), rvItems.capture(), eq("ALL_OLD"));
        assertEquals(new AttributeValue("first"), rvItems.getValue().get("id"));

        final AmazonDynamoDBClient batchClient = stubbedWriteClient();
        new DynamoDBExecutor(batchClient).mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE)
                .batchPutItem(List.of(new SubDoc("a", "x", "a1", "a2"), new SubDoc("b", "y", "b1", null)));
        final List<WriteRequest> writes = capturedBatch(batchClient);
        assertEquals(Map.of("id", new AttributeValue("a1"), "name", new AttributeValue("a"), "extra", new AttributeValue("x")),
                writes.get(0).getPutRequest().getItem());
        assertEquals(Map.of("id", new AttributeValue("b1"), "name", new AttributeValue("b"), "extra", new AttributeValue("y")),
                writes.get(1).getPutRequest().getItem());
    }

    @Test
    void subclassPutsWriteValidatedCompositeKeyUnderMappedAttributeNames() {
        final AmazonDynamoDBClient putClient = stubbedWriteClient();
        new DynamoDBExecutor(putClient).mapper(Ranged.class, "T", NamingPolicy.SNAKE_CASE)
                .putItem(new SubRanged(new String[] { "p1", "p2" }, new Integer[] { 1, 2 }));
        assertEquals(Map.of("pk", new AttributeValue("p1"), "sort_no", new AttributeValue().withN("1"), "user_name", new AttributeValue("u"), "more_data",
                new AttributeValue("m")), capturedPut(putClient));

        final AmazonDynamoDBClient batchClient = stubbedWriteClient();
        new DynamoDBExecutor(batchClient).mapper(Ranged.class, "T", NamingPolicy.SNAKE_CASE)
                .batchPutItem(List.of(new SubRanged(new String[] { "p1", null }, new Integer[] { 1, null })));
        assertEquals(Map.of("pk", new AttributeValue("p1"), "sort_no", new AttributeValue().withN("1"), "user_name", new AttributeValue("u"), "more_data",
                new AttributeValue("m")), capturedBatch(batchClient).get(0).getPutRequest().getItem());
    }

    @ParameterizedTest
    @CsvSource({ "false, true", "false, false", "true, true" })
    void subclassPutReadsHashKeyExactlyOnce(final boolean withReturnValues, final boolean throwOnSecondRead) {
        final AmazonDynamoDBClient client = stubbedWriteClient();
        final CountingDoc doc = new CountingDoc("k1", "n", "x", throwOnSecondRead);
        final DynamoDBExecutor.Mapper<Doc> mapper = new DynamoDBExecutor(client).mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE);

        if (withReturnValues) {
            mapper.putItem(doc, "ALL_OLD");
            @SuppressWarnings("unchecked")
            final ArgumentCaptor<Map<String, AttributeValue>> items = ArgumentCaptor.forClass(Map.class);
            verify(client).putItem(eq("T"), items.capture(), eq("ALL_OLD"));
            assertEquals(STRICT_DOC_ITEM, items.getValue());
        } else {
            mapper.putItem(doc);
            assertEquals(STRICT_DOC_ITEM, capturedPut(client));
        }
        assertEquals(1, doc.idReadCount());
    }

    @ParameterizedTest
    @CsvSource({ "false, true", "true, false" })
    void subclassPutReadsCompositeKeyExactlyOnce(final boolean withReturnValues, final boolean throwOnSecondRead) {
        final AmazonDynamoDBClient client = stubbedWriteClient();
        final CountingRanged ranged = new CountingRanged("p1", 7, throwOnSecondRead);
        final DynamoDBExecutor.Mapper<Ranged> mapper = new DynamoDBExecutor(client).mapper(Ranged.class, "T", NamingPolicy.SNAKE_CASE);

        if (withReturnValues) {
            mapper.putItem(ranged, "ALL_OLD");
            @SuppressWarnings("unchecked")
            final ArgumentCaptor<Map<String, AttributeValue>> items = ArgumentCaptor.forClass(Map.class);
            verify(client).putItem(eq("T"), items.capture(), eq("ALL_OLD"));
            assertEquals(STRICT_RANGED_ITEM, items.getValue());
        } else {
            mapper.putItem(ranged);
            assertEquals(STRICT_RANGED_ITEM, capturedPut(client));
        }
        assertEquals(1, ranged.partReadCount());
        assertEquals(1, ranged.sortReadCount());
    }

    @Test
    void subclassBatchPutsReadEachHashAndCompositeKeyExactlyOnce() {
        final AmazonDynamoDBClient hashClient = stubbedWriteClient();
        final CountingDoc strictDoc = new CountingDoc("k1", "n", "x", true);
        final CountingDoc countingDoc = new CountingDoc("k1", "n", "x", false);
        new DynamoDBExecutor(hashClient).mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE).batchPutItem(List.of(strictDoc, countingDoc));

        final List<WriteRequest> docWrites = capturedBatch(hashClient);
        assertEquals(STRICT_DOC_ITEM, docWrites.get(0).getPutRequest().getItem());
        assertEquals(STRICT_DOC_ITEM, docWrites.get(1).getPutRequest().getItem());
        assertEquals(1, strictDoc.idReadCount());
        assertEquals(1, countingDoc.idReadCount());

        final AmazonDynamoDBClient rangedClient = stubbedWriteClient();
        final CountingRanged strictRanged = new CountingRanged("p1", 7, true);
        final CountingRanged countingRanged = new CountingRanged("p1", 7, false);
        new DynamoDBExecutor(rangedClient).mapper(Ranged.class, "T", NamingPolicy.SNAKE_CASE).batchPutItem(List.of(strictRanged, countingRanged));

        final List<WriteRequest> rangedWrites = capturedBatch(rangedClient);
        assertEquals(STRICT_RANGED_ITEM, rangedWrites.get(0).getPutRequest().getItem());
        assertEquals(STRICT_RANGED_ITEM, rangedWrites.get(1).getPutRequest().getItem());
        assertEquals(1, strictRanged.partReadCount());
        assertEquals(1, strictRanged.sortReadCount());
        assertEquals(1, countingRanged.partReadCount());
        assertEquals(1, countingRanged.sortReadCount());
    }

    @Test
    void subclassPutMatchesToItemAcrossPoliciesAndRemappedKeyProperty() {
        for (final NamingPolicy policy : NAMING_POLICIES) {
            assertPutEqualsToItem(Doc.class, new CountingDoc("k1", "n", "x", false), policy);
            assertPutEqualsToItem(Doc.class, new CountingDoc("k1", null, "x", false), policy);
            assertPutEqualsToItem(Doc.class, new CountingDoc("k1", "n", null, false), policy);
            assertPutEqualsToItem(Ranged.class, new CountingRanged("p1", 7, false), policy);

            final CountingRanged noOptionals = new CountingRanged("p1", 7, false);
            noOptionals.setUserName(null);
            noOptionals.setMoreData(null);
            assertPutEqualsToItem(Ranged.class, noOptionals, policy);

            final HidingDoc hiding = new HidingDoc();
            hiding.setId("h1");
            hiding.setLabel("l");
            hiding.setCount(3);
            assertPutEqualsToItem(FieldDoc.class, hiding, policy);

            final HidingDoc sparse = new HidingDoc();
            sparse.setId("h2");
            assertPutEqualsToItem(FieldDoc.class, sparse, policy);

            final RemappedDoc remapped = new RemappedDoc();
            remapped.setId("r1");
            remapped.setLabel("l");
            final AmazonDynamoDBClient client = stubbedWriteClient();
            new DynamoDBExecutor(client).mapper(FieldDoc.class, "T", policy).putItem(remapped);

            final Map<String, AttributeValue> item = capturedPut(client);
            final String keyAttr = policy == NamingPolicy.SCREAMING_SNAKE_CASE ? "ID" : "id";
            final Map<String, AttributeValue> expected = DynamoDBExecutor.toItem(remapped, policy);
            expected.put(keyAttr, new AttributeValue("r1"));
            assertEquals(new ArrayList<>(expected.entrySet()), new ArrayList<>(item.entrySet()));
        }
    }

    // ---- Subclass updates: single key read & parity with toUpdateItem ----

    @ParameterizedTest
    @CsvSource({ "false, true", "false, false", "true, true" })
    void subclassUpdateReadsHashKeyExactlyOnce(final boolean withReturnValues, final boolean throwOnSecondRead) {
        final CountingDoc doc = new CountingDoc("k1", "n", "x", throwOnSecondRead);
        final List<Map<String, ?>> request = captureUpdate(Doc.class, doc, NamingPolicy.CAMEL_CASE, withReturnValues);

        assertEquals(Map.of("id", new AttributeValue("k1")), request.get(0));
        assertEquals(STRICT_DOC_UPDATES, request.get(1));
        assertEquals(1, doc.idReadCount());
    }

    @ParameterizedTest
    @CsvSource({ "false, true", "true, false" })
    void subclassUpdateReadsCompositeKeyExactlyOnce(final boolean withReturnValues, final boolean throwOnSecondRead) {
        final CountingRanged ranged = new CountingRanged("p1", 7, throwOnSecondRead);
        final List<Map<String, ?>> request = captureUpdate(Ranged.class, ranged, NamingPolicy.SNAKE_CASE, withReturnValues);

        assertEquals(Map.of("pk", new AttributeValue("p1"), "sort_no", new AttributeValue().withN("7")), request.get(0));
        assertEquals(STRICT_RANGED_UPDATES, request.get(1));
        assertEquals(1, ranged.partReadCount());
        assertEquals(1, ranged.sortReadCount());
    }

    @Test
    void subclassUpdateWithoutNonKeyAttributesIsRefusedAfterOneKeyRead() {
        final CountingDoc doc = new CountingDoc("k1", null, null, true);
        final DynamoDBExecutor.Mapper<Doc> mapper = executor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE);

        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> mapper.updateItem(doc));
        assertEquals("No non-key attributes to update for table 'T'", e.getMessage());
        assertEquals(1, doc.idReadCount());
    }

    @Test
    void subclassUpdateMatchesToUpdateItemWithoutKeyAcrossPoliciesAndRemappedKeyProperty() {
        for (final NamingPolicy policy : NAMING_POLICIES) {
            final String idAttr = policy == NamingPolicy.SCREAMING_SNAKE_CASE ? "ID" : "id";
            final String sortAttr = policy == NamingPolicy.CAMEL_CASE ? "sortNo" : policy == NamingPolicy.SNAKE_CASE ? "sort_no" : "SORT_NO";

            assertUpdateEqualsToUpdateItem(Doc.class, new CountingDoc("k1", "n", "x", false), policy, idAttr);
            assertUpdateEqualsToUpdateItem(Doc.class, new CountingDoc("k1", null, "x", false), policy, idAttr);
            assertUpdateEqualsToUpdateItem(Doc.class, new CountingDoc("k1", "n", null, false), policy, idAttr);
            assertUpdateEqualsToUpdateItem(Ranged.class, new CountingRanged("p1", 7, false), policy, "pk", sortAttr);

            final CountingRanged oneOptional = new CountingRanged("p1", 7, false);
            oneOptional.setUserName(null);
            assertUpdateEqualsToUpdateItem(Ranged.class, oneOptional, policy, "pk", sortAttr);

            final HidingDoc hiding = new HidingDoc();
            hiding.setId("h1");
            hiding.setLabel("l");
            hiding.setCount(3);
            assertUpdateEqualsToUpdateItem(FieldDoc.class, hiding, policy, idAttr);

            final HidingDoc sparse = new HidingDoc();
            sparse.setId("h2");
            assertUpdateEqualsToUpdateItem(FieldDoc.class, sparse, policy, idAttr);

            final RemappedDoc remapped = new RemappedDoc();
            remapped.setId("r1");
            remapped.setLabel("l");
            final List<Map<String, ?>> request = captureUpdate(FieldDoc.class, remapped, policy, false);
            final Map<String, AttributeValueUpdate> expected = DynamoDBExecutor.toUpdateItem(remapped, policy);
            expected.remove(idAttr);
            assertEquals(new ArrayList<>(expected.entrySet()), new ArrayList<>(request.get(1).entrySet()));
            assertEquals(Map.of(idAttr, new AttributeValue("r1")), request.get(0));
        }
    }

    // ---- Helpers & fixtures ----

    private static AmazonDynamoDBClient stubbedWriteClient() {
        final AmazonDynamoDBClient client = mock(AmazonDynamoDBClient.class);
        when(client.putItem(anyString(), anyMap())).thenReturn(new PutItemResult());
        when(client.putItem(anyString(), anyMap(), any(String.class))).thenReturn(new PutItemResult());
        when(client.batchWriteItem(anyMap())).thenReturn(new BatchWriteItemResult());
        return client;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, AttributeValue> capturedPut(final AmazonDynamoDBClient client) {
        final ArgumentCaptor<Map<String, AttributeValue>> items = ArgumentCaptor.forClass(Map.class);
        verify(client).putItem(eq("T"), items.capture());
        return items.getValue();
    }

    @SuppressWarnings("unchecked")
    private static List<WriteRequest> capturedBatch(final AmazonDynamoDBClient client) {
        final ArgumentCaptor<Map<String, List<WriteRequest>>> requests = ArgumentCaptor.forClass(Map.class);
        verify(client).batchWriteItem(requests.capture());
        return requests.getValue().get("T");
    }

    private static <T> void assertPutEqualsToItem(final Class<T> mappedClass, final T entity, final NamingPolicy policy) {
        final AmazonDynamoDBClient client = stubbedWriteClient();
        new DynamoDBExecutor(client).mapper(mappedClass, "T", policy).putItem(entity);

        final Map<String, AttributeValue> item = capturedPut(client);
        final Map<String, AttributeValue> expected = DynamoDBExecutor.toItem(entity, policy);
        assertEquals(expected, item);
        assertEquals(new ArrayList<>(expected.entrySet()), new ArrayList<>(item.entrySet()));
    }

    @SuppressWarnings("unchecked")
    private static <T> List<Map<String, ?>> captureUpdate(final Class<T> mappedClass, final T entity, final NamingPolicy policy,
            final boolean withReturnValues) {
        final AmazonDynamoDBClient client = stubbedWriteClient();
        final DynamoDBExecutor.Mapper<T> mapper = new DynamoDBExecutor(client).mapper(mappedClass, "T", policy);
        final ArgumentCaptor<Map<String, AttributeValue>> keys = ArgumentCaptor.forClass(Map.class);
        final ArgumentCaptor<Map<String, AttributeValueUpdate>> updates = ArgumentCaptor.forClass(Map.class);

        if (withReturnValues) {
            mapper.updateItem(entity, "ALL_NEW");
            verify(client).updateItem(eq("T"), keys.capture(), updates.capture(), eq("ALL_NEW"));
        } else {
            mapper.updateItem(entity);
            verify(client).updateItem(eq("T"), keys.capture(), updates.capture());
        }

        return List.of(keys.getValue(), updates.getValue());
    }

    private static <T> void assertUpdateEqualsToUpdateItem(final Class<T> mappedClass, final T entity, final NamingPolicy policy, final String... keyAttrs) {
        final List<Map<String, ?>> request = captureUpdate(mappedClass, entity, policy, false);
        final Map<String, AttributeValue> item = DynamoDBExecutor.toItem(entity, policy);
        final Map<String, AttributeValueUpdate> expected = DynamoDBExecutor.toUpdateItem(entity, policy);
        final Map<String, AttributeValue> expectedKey = new HashMap<>();

        for (final String keyAttr : keyAttrs) {
            expected.remove(keyAttr);
            expectedKey.put(keyAttr, item.get(keyAttr));
        }

        assertEquals(new ArrayList<>(expected.entrySet()), new ArrayList<>(request.get(1).entrySet()));
        assertEquals(expectedKey, request.get(0));
    }

    private static AttributeValueUpdate put(final AttributeValue value) {
        return new AttributeValueUpdate(value, AttributeAction.PUT);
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
        e.setBlob(ByteBuffer.wrap(new byte[] { 1, 2, 3 }));
        e.setTags(List.of("a", "b"));
        final Map<String, Object> attrs = new LinkedHashMap<>();
        attrs.put("k", 1);
        attrs.put("s", "v");
        e.setAttrs(attrs);
        return e;
    }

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
        private ByteBuffer blob;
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

        public ByteBuffer getBlob() {
            return blob;
        }

        public void setBlob(final ByteBuffer blob) {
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
        private int partReads;
        private int sortReads;
        private final String[] parts;
        private final Integer[] sorts;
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
