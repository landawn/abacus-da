package com.landawn.abacus.da.aws.dynamodb.v2;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.landawn.abacus.annotation.AccessFieldByMethod;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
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
 * A mapped put of a subclass instance must write the key that the mapper validated (sync and async v2 mappers): the item used to
 * be re-encoded by {@code toItem}, which read the key properties a second time and dropped the validated key.
 */
public class DynamoDBV2MapperSubclassKeyFix20261121Test {

    private static final Map<String, AttributeValue> DOC_ITEM = Map.of("id", AttributeValue.fromS("first"), "name", AttributeValue.fromS("n"), "extra",
            AttributeValue.fromS("x"));
    private static final Map<String, AttributeValue> RANGED_ITEM = Map.of("pk", AttributeValue.fromS("p1"), "sort_no", AttributeValue.fromN("1"), "user_name",
            AttributeValue.fromS("u"), "more_data", AttributeValue.fromS("m"));

    private DynamoDbClient client;
    private DynamoDbAsyncClient asyncClient;
    private DynamoDBExecutor executor;
    private AsyncDynamoDBExecutor asyncExecutor;

    @BeforeEach
    public void setUp() {
        client = mock(DynamoDbClient.class);
        asyncClient = mock(DynamoDbAsyncClient.class);
        executor = new DynamoDBExecutor(client);
        asyncExecutor = new AsyncDynamoDBExecutor(asyncClient);
        when(client.putItem(any(PutItemRequest.class))).thenReturn(PutItemResponse.builder().build());
        when(client.batchWriteItem(any(BatchWriteItemRequest.class))).thenReturn(BatchWriteItemResponse.builder().build());
        when(asyncClient.putItem(any(PutItemRequest.class))).thenReturn(CompletableFuture.completedFuture(PutItemResponse.builder().build()));
        when(asyncClient.updateItem(any(UpdateItemRequest.class))).thenReturn(CompletableFuture.completedFuture(UpdateItemResponse.builder().build()));
        when(asyncClient.batchWriteItem(any(BatchWriteItemRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(BatchWriteItemResponse.builder().build()));
    }

    private Map<String, AttributeValue> syncPut() {
        final ArgumentCaptor<PutItemRequest> puts = ArgumentCaptor.forClass(PutItemRequest.class);
        verify(client).putItem(puts.capture());
        return puts.getValue().item();
    }

    private Map<String, AttributeValue> asyncPut() {
        final ArgumentCaptor<PutItemRequest> puts = ArgumentCaptor.forClass(PutItemRequest.class);
        verify(asyncClient).putItem(puts.capture());
        return puts.getValue().item();
    }

    private List<WriteRequest> syncBatch() {
        final ArgumentCaptor<BatchWriteItemRequest> batches = ArgumentCaptor.forClass(BatchWriteItemRequest.class);
        verify(client).batchWriteItem(batches.capture());
        return batches.getValue().requestItems().get("T");
    }

    private List<WriteRequest> asyncBatch() {
        final ArgumentCaptor<BatchWriteItemRequest> batches = ArgumentCaptor.forClass(BatchWriteItemRequest.class);
        verify(asyncClient).batchWriteItem(batches.capture());
        return batches.getValue().requestItems().get("T");
    }

    // Sync mapper

    @Test
    public void syncPutOfSubclassWritesTheValidatedHashKeyNotASecondRead() {
        executor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE).putItem(new SubDoc("n", "x", "first", "second"));

        final Map<String, AttributeValue> item = syncPut();
        assertEquals(DOC_ITEM, item);
        // The key keeps the position toItem gives it.
        assertEquals(new ArrayList<>(DynamoDBExecutor.toItem(new SubDoc("n", "x", "k")).keySet()), new ArrayList<>(item.keySet()));
    }

    @Test
    public void syncPutOfSubclassWritesTheValidatedKeyWhenTheSecondReadIsNull() {
        executor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE).putItem(new SubDoc("n", "x", "first", null));

        assertEquals(DOC_ITEM, syncPut());
    }

    @Test
    public void syncPutWithReturnValuesOfSubclassWritesTheValidatedKey() {
        executor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE).putItem(new SubDoc("n", "x", "first", ""), "ALL_OLD");

        assertEquals(DOC_ITEM, syncPut());
    }

    @Test
    public void syncBatchPutOfSubclassesWritesTheValidatedHashKeys() {
        executor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE)
                .batchPutItem(List.of(new SubDoc("n", "x", "first", "second"), new SubDoc("n", "x", "first", null)));

        final List<WriteRequest> writes = syncBatch();
        assertEquals(DOC_ITEM, writes.get(0).putRequest().item());
        assertEquals(DOC_ITEM, writes.get(1).putRequest().item());
    }

    @Test
    public void syncPutOfSubclassWritesTheValidatedHashAndRangeKeyUnderTheirAttributeNames() {
        executor.mapper(Ranged.class, "T", NamingPolicy.SNAKE_CASE).putItem(new SubRanged(new String[] { "p1", "p2" }, new Integer[] { 1, 2 }));

        // @Column("pk") names the hash key, the naming policy the range key: one attribute each, holding the validated value.
        assertEquals(RANGED_ITEM, syncPut());
    }

    @Test
    public void syncBatchPutOfSubclassWritesTheValidatedHashAndRangeKeyWhenTheSecondReadIsNull() {
        executor.mapper(Ranged.class, "T", NamingPolicy.SNAKE_CASE)
                .batchPutItem(List.of(new SubRanged(new String[] { "p1", null }, new Integer[] { 1, null })));

        assertEquals(RANGED_ITEM, syncBatch().get(0).putRequest().item());
    }

    // Async mapper

    @Test
    public void asyncPutOfSubclassWritesTheValidatedHashKeyNotASecondRead() throws Exception {
        asyncExecutor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE).putItem(new SubDoc("n", "x", "first", "second")).get(5, TimeUnit.SECONDS);

        final Map<String, AttributeValue> item = asyncPut();
        assertEquals(DOC_ITEM, item);
        assertEquals(new ArrayList<>(DynamoDBExecutor.toItem(new SubDoc("n", "x", "k")).keySet()), new ArrayList<>(item.keySet()));
    }

    @Test
    public void asyncPutOfSubclassWritesTheValidatedKeyWhenTheSecondReadIsNull() throws Exception {
        asyncExecutor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE).putItem(new SubDoc("n", "x", "first", null)).get(5, TimeUnit.SECONDS);

        assertEquals(DOC_ITEM, asyncPut());
    }

    @Test
    public void asyncPutWithReturnValuesOfSubclassWritesTheValidatedKey() throws Exception {
        asyncExecutor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE).putItem(new SubDoc("n", "x", "first", ""), "ALL_OLD").get(5, TimeUnit.SECONDS);

        assertEquals(DOC_ITEM, asyncPut());
    }

    @Test
    public void asyncBatchPutOfSubclassesWritesTheValidatedHashKeys() throws Exception {
        asyncExecutor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE)
                .batchPutItem(List.of(new SubDoc("n", "x", "first", "second"), new SubDoc("n", "x", "first", null)))
                .get(5, TimeUnit.SECONDS);

        final List<WriteRequest> writes = asyncBatch();
        assertEquals(DOC_ITEM, writes.get(0).putRequest().item());
        assertEquals(DOC_ITEM, writes.get(1).putRequest().item());
    }

    @Test
    public void asyncPutOfSubclassWritesTheValidatedHashAndRangeKeyUnderTheirAttributeNames() throws Exception {
        asyncExecutor.mapper(Ranged.class, "T", NamingPolicy.SNAKE_CASE)
                .putItem(new SubRanged(new String[] { "p1", "p2" }, new Integer[] { 1, 2 }))
                .get(5, TimeUnit.SECONDS);

        assertEquals(RANGED_ITEM, asyncPut());
    }

    @Test
    public void asyncBatchPutOfSubclassWritesTheValidatedHashAndRangeKeyWhenTheSecondReadIsNull() throws Exception {
        asyncExecutor.mapper(Ranged.class, "T", NamingPolicy.SNAKE_CASE)
                .batchPutItem(List.of(new SubRanged(new String[] { "p1", null }, new Integer[] { 1, null })))
                .get(5, TimeUnit.SECONDS);

        assertEquals(RANGED_ITEM, asyncBatch().get(0).putRequest().item());
    }

    // Round 2: the subclass path reads each key property exactly once (it used to read it again through toItem).

    private static final Map<String, AttributeValue> STRICT_DOC_ITEM = Map.of("id", AttributeValue.fromS("k1"), "name", AttributeValue.fromS("n"), "extra",
            AttributeValue.fromS("x"));
    private static final Map<String, AttributeValue> STRICT_RANGED_ITEM = Map.of("pk", AttributeValue.fromS("p1"), "sort_no", AttributeValue.fromN("7"),
            "user_name", AttributeValue.fromS("u"), "more_data", AttributeValue.fromS("m"));
    private static final List<NamingPolicy> POLICIES = List.of(NamingPolicy.CAMEL_CASE, NamingPolicy.SNAKE_CASE, NamingPolicy.SCREAMING_SNAKE_CASE);

    /** Puts {@code entity} through the sync or the async mapper of {@code mappedClass} and returns the item sent. */
    private <T> Map<String, AttributeValue> put(final boolean async, final Class<T> mappedClass, final T entity, final NamingPolicy policy,
            final boolean withReturnValues) throws Exception {
        if (async) {
            final AsyncDynamoDBExecutor.Mapper<T> mapper = asyncExecutor.mapper(mappedClass, "T", policy);
            (withReturnValues ? mapper.putItem(entity, "ALL_OLD") : mapper.putItem(entity)).get(5, TimeUnit.SECONDS);
            return asyncPut();
        } else {
            final DynamoDBExecutor.Mapper<T> mapper = executor.mapper(mappedClass, "T", policy);

            if (withReturnValues) {
                mapper.putItem(entity, "ALL_OLD");
            } else {
                mapper.putItem(entity);
            }

            return syncPut();
        }
    }

    private <T> List<WriteRequest> batchPut(final boolean async, final Class<T> mappedClass, final List<? extends T> entities, final NamingPolicy policy)
            throws Exception {
        if (async) {
            asyncExecutor.mapper(mappedClass, "T", policy).batchPutItem(entities).get(5, TimeUnit.SECONDS);
            return asyncBatch();
        } else {
            executor.mapper(mappedClass, "T", policy).batchPutItem(entities);
            return syncBatch();
        }
    }

    private void putOfSubclassReadsTheHashKeyOnce(final boolean async, final boolean withReturnValues, final boolean throwOnSecondRead) throws Exception {
        final CountingDoc doc = new CountingDoc("k1", "n", "x", throwOnSecondRead);

        assertEquals(STRICT_DOC_ITEM, put(async, Doc.class, doc, NamingPolicy.CAMEL_CASE, withReturnValues));
        assertEquals(1, doc.idReadCount());
    }

    private void putOfSubclassReadsTheHashAndRangeKeyOnce(final boolean async, final boolean withReturnValues, final boolean throwOnSecondRead)
            throws Exception {
        final CountingRanged ranged = new CountingRanged("p1", 7, throwOnSecondRead);

        assertEquals(STRICT_RANGED_ITEM, put(async, Ranged.class, ranged, NamingPolicy.SNAKE_CASE, withReturnValues));
        assertEquals(1, ranged.partReadCount());
        assertEquals(1, ranged.sortReadCount());
    }

    private void batchPutOfSubclassesReadsEachKeyOnce(final boolean async) throws Exception {
        final CountingDoc strictDoc = new CountingDoc("k1", "n", "x", true);
        final CountingDoc countingDoc = new CountingDoc("k1", "n", "x", false);
        final List<WriteRequest> docWrites = batchPut(async, Doc.class, List.of(strictDoc, countingDoc), NamingPolicy.CAMEL_CASE);

        assertEquals(STRICT_DOC_ITEM, docWrites.get(0).putRequest().item());
        assertEquals(STRICT_DOC_ITEM, docWrites.get(1).putRequest().item());
        assertEquals(1, strictDoc.idReadCount());
        assertEquals(1, countingDoc.idReadCount());

        setUp();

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

    @Test
    public void syncPutOfSubclassReadsTheHashKeyOnceEvenIfASecondReadWouldThrow() throws Exception {
        putOfSubclassReadsTheHashKeyOnce(false, false, true);
    }

    @Test
    public void syncPutOfSubclassReadsTheHashKeyExactlyOnce() throws Exception {
        putOfSubclassReadsTheHashKeyOnce(false, false, false);
    }

    @Test
    public void syncPutWithReturnValuesOfSubclassReadsTheHashKeyOnceEvenIfASecondReadWouldThrow() throws Exception {
        putOfSubclassReadsTheHashKeyOnce(false, true, true);
    }

    @Test
    public void syncPutOfSubclassReadsTheHashAndRangeKeyOnceEvenIfASecondReadWouldThrow() throws Exception {
        putOfSubclassReadsTheHashAndRangeKeyOnce(false, false, true);
    }

    @Test
    public void syncPutWithReturnValuesOfSubclassReadsTheHashAndRangeKeyExactlyOnce() throws Exception {
        putOfSubclassReadsTheHashAndRangeKeyOnce(false, true, false);
    }

    @Test
    public void syncBatchPutOfSubclassesReadsEachKeyOnceEvenIfASecondReadWouldThrow() throws Exception {
        batchPutOfSubclassesReadsEachKeyOnce(false);
    }

    @Test
    public void asyncPutOfSubclassReadsTheHashKeyOnceEvenIfASecondReadWouldThrow() throws Exception {
        putOfSubclassReadsTheHashKeyOnce(true, false, true);
    }

    @Test
    public void asyncPutOfSubclassReadsTheHashKeyExactlyOnce() throws Exception {
        putOfSubclassReadsTheHashKeyOnce(true, false, false);
    }

    @Test
    public void asyncPutWithReturnValuesOfSubclassReadsTheHashKeyOnceEvenIfASecondReadWouldThrow() throws Exception {
        putOfSubclassReadsTheHashKeyOnce(true, true, true);
    }

    @Test
    public void asyncPutOfSubclassReadsTheHashAndRangeKeyOnceEvenIfASecondReadWouldThrow() throws Exception {
        putOfSubclassReadsTheHashAndRangeKeyOnce(true, false, true);
    }

    @Test
    public void asyncPutWithReturnValuesOfSubclassReadsTheHashAndRangeKeyExactlyOnce() throws Exception {
        putOfSubclassReadsTheHashAndRangeKeyOnce(true, true, false);
    }

    @Test
    public void asyncBatchPutOfSubclassesReadsEachKeyOnceEvenIfASecondReadWouldThrow() throws Exception {
        batchPutOfSubclassesReadsEachKeyOnce(true);
    }

    /** The item of a mapped put of {@code entity}, which must be exactly {@code toItem(entity, policy)}: entries, values and order. */
    private <T> void assertPutEqualsToItem(final boolean async, final Class<T> mappedClass, final T entity, final NamingPolicy policy) throws Exception {
        setUp();

        final Map<String, AttributeValue> item = put(async, mappedClass, entity, policy, false);
        final Map<String, AttributeValue> expected = DynamoDBExecutor.toItem(entity, policy);
        assertEquals(expected, item);
        assertEquals(new ArrayList<>(expected.entrySet()), new ArrayList<>(item.entrySet()));
    }

    private void putOfSubclassWritesExactlyTheItemOfToItem(final boolean async) throws Exception {
        for (final NamingPolicy policy : POLICIES) {
            // Extra property, overridden key getter, a null and a non-null non-key property (hash-only key).
            assertPutEqualsToItem(async, Doc.class, new CountingDoc("k1", "n", "x", false), policy);
            assertPutEqualsToItem(async, Doc.class, new CountingDoc("k1", null, "x", false), policy);
            assertPutEqualsToItem(async, Doc.class, new CountingDoc("k1", "n", null, false), policy);
            // @Column key and @Column extra property, hash + range key.
            assertPutEqualsToItem(async, Ranged.class, new CountingRanged("p1", 7, false), policy);

            final CountingRanged noOptionals = new CountingRanged("p1", 7, false);
            noOptionals.setUserName(null);
            noOptionals.setMoreData(null);
            assertPutEqualsToItem(async, Ranged.class, noOptionals, policy);

            // Fields read directly (no @AccessFieldByMethod), properties declared before and after the keys, a subclass that
            // hides the key field and overrides its accessors.
            final HidingDoc hiding = new HidingDoc();
            hiding.setId("h1");
            hiding.setLabel("l");
            hiding.setCount(3);
            assertPutEqualsToItem(async, FieldDoc.class, hiding, policy);

            final HidingDoc sparse = new HidingDoc();
            sparse.setId("h2");
            assertPutEqualsToItem(async, FieldDoc.class, sparse, policy);
        }
    }

    @Test
    public void syncPutOfSubclassWritesExactlyTheItemOfToItem() throws Exception {
        putOfSubclassWritesExactlyTheItemOfToItem(false);
    }

    @Test
    public void asyncPutOfSubclassWritesExactlyTheItemOfToItem() throws Exception {
        putOfSubclassWritesExactlyTheItemOfToItem(true);
    }

    private void putOfSubclassThatRemapsTheKeyPropertyStillWritesTheValidatedKeyAttribute(final boolean async) throws Exception {
        for (final NamingPolicy policy : POLICIES) {
            final RemappedDoc doc = new RemappedDoc();
            doc.setId("r1");
            doc.setLabel("l");

            setUp();

            final Map<String, AttributeValue> item = put(async, FieldDoc.class, doc, policy, false);
            final String keyAttr = policy == NamingPolicy.SCREAMING_SNAKE_CASE ? "ID" : "id";
            // toItem's item, plus the validated key under the mapper's key attribute name (added last when toItem has none).
            final Map<String, AttributeValue> expected = DynamoDBExecutor.toItem(doc, policy);
            expected.put(keyAttr, AttributeValue.fromS("r1"));
            assertEquals(new ArrayList<>(expected.entrySet()), new ArrayList<>(item.entrySet()));
        }
    }

    @Test
    public void syncPutOfSubclassThatRemapsTheKeyPropertyStillWritesTheValidatedKeyAttribute() throws Exception {
        putOfSubclassThatRemapsTheKeyPropertyStillWritesTheValidatedKeyAttribute(false);
    }

    @Test
    public void asyncPutOfSubclassThatRemapsTheKeyPropertyStillWritesTheValidatedKeyAttribute() throws Exception {
        putOfSubclassThatRemapsTheKeyPropertyStillWritesTheValidatedKeyAttribute(true);
    }

    // Round 2: a mapped update of a subclass instance reads each key property exactly once too (toUpdateItem read it again).

    private static AttributeValueUpdate putAction(final AttributeValue value) {
        return AttributeValueUpdate.builder().action(AttributeAction.PUT).value(value).build();
    }

    private static final Map<String, AttributeValueUpdate> STRICT_DOC_UPDATES = Map.of("name", putAction(AttributeValue.fromS("n")), "extra",
            putAction(AttributeValue.fromS("x")));
    private static final Map<String, AttributeValueUpdate> STRICT_RANGED_UPDATES = Map.of("user_name", putAction(AttributeValue.fromS("u")), "more_data",
            putAction(AttributeValue.fromS("m")));

    /** Runs a mapped update of {@code entity} through the sync or the async mapper and returns the request sent. */
    private <T> UpdateItemRequest update(final boolean async, final Class<T> mappedClass, final T entity, final NamingPolicy policy,
            final boolean withReturnValues) throws Exception {
        final ArgumentCaptor<UpdateItemRequest> requests = ArgumentCaptor.forClass(UpdateItemRequest.class);

        if (async) {
            final AsyncDynamoDBExecutor.Mapper<T> mapper = asyncExecutor.mapper(mappedClass, "T", policy);
            (withReturnValues ? mapper.updateItem(entity, "ALL_NEW") : mapper.updateItem(entity)).get(5, TimeUnit.SECONDS);
            verify(asyncClient).updateItem(requests.capture());
        } else {
            final DynamoDBExecutor.Mapper<T> mapper = executor.mapper(mappedClass, "T", policy);

            if (withReturnValues) {
                mapper.updateItem(entity, "ALL_NEW");
            } else {
                mapper.updateItem(entity);
            }

            verify(client).updateItem(requests.capture());
        }

        return requests.getValue();
    }

    private void updateOfSubclassReadsTheHashKeyOnce(final boolean async, final boolean withReturnValues, final boolean throwOnSecondRead) throws Exception {
        final CountingDoc doc = new CountingDoc("k1", "n", "x", throwOnSecondRead);
        final UpdateItemRequest request = update(async, Doc.class, doc, NamingPolicy.CAMEL_CASE, withReturnValues);

        assertEquals(Map.of("id", AttributeValue.fromS("k1")), request.key());
        assertEquals(STRICT_DOC_UPDATES, request.attributeUpdates());
        assertEquals(1, doc.idReadCount());
    }

    private void updateOfSubclassReadsTheHashAndRangeKeyOnce(final boolean async, final boolean withReturnValues, final boolean throwOnSecondRead)
            throws Exception {
        final CountingRanged ranged = new CountingRanged("p1", 7, throwOnSecondRead);
        final UpdateItemRequest request = update(async, Ranged.class, ranged, NamingPolicy.SNAKE_CASE, withReturnValues);

        assertEquals(Map.of("pk", AttributeValue.fromS("p1"), "sort_no", AttributeValue.fromN("7")), request.key());
        assertEquals(STRICT_RANGED_UPDATES, request.attributeUpdates());
        assertEquals(1, ranged.partReadCount());
        assertEquals(1, ranged.sortReadCount());
    }

    @Test
    public void syncUpdateOfSubclassReadsTheHashKeyOnceEvenIfASecondReadWouldThrow() throws Exception {
        updateOfSubclassReadsTheHashKeyOnce(false, false, true);
    }

    @Test
    public void syncUpdateOfSubclassReadsTheHashKeyExactlyOnce() throws Exception {
        updateOfSubclassReadsTheHashKeyOnce(false, false, false);
    }

    @Test
    public void syncUpdateWithReturnValuesOfSubclassReadsTheHashKeyOnceEvenIfASecondReadWouldThrow() throws Exception {
        updateOfSubclassReadsTheHashKeyOnce(false, true, true);
    }

    @Test
    public void syncUpdateOfSubclassReadsTheHashAndRangeKeyOnceEvenIfASecondReadWouldThrow() throws Exception {
        updateOfSubclassReadsTheHashAndRangeKeyOnce(false, false, true);
    }

    @Test
    public void syncUpdateWithReturnValuesOfSubclassReadsTheHashAndRangeKeyExactlyOnce() throws Exception {
        updateOfSubclassReadsTheHashAndRangeKeyOnce(false, true, false);
    }

    @Test
    public void asyncUpdateOfSubclassReadsTheHashKeyOnceEvenIfASecondReadWouldThrow() throws Exception {
        updateOfSubclassReadsTheHashKeyOnce(true, false, true);
    }

    @Test
    public void asyncUpdateOfSubclassReadsTheHashKeyExactlyOnce() throws Exception {
        updateOfSubclassReadsTheHashKeyOnce(true, false, false);
    }

    @Test
    public void asyncUpdateWithReturnValuesOfSubclassReadsTheHashKeyOnceEvenIfASecondReadWouldThrow() throws Exception {
        updateOfSubclassReadsTheHashKeyOnce(true, true, true);
    }

    @Test
    public void asyncUpdateOfSubclassReadsTheHashAndRangeKeyOnceEvenIfASecondReadWouldThrow() throws Exception {
        updateOfSubclassReadsTheHashAndRangeKeyOnce(true, false, true);
    }

    @Test
    public void asyncUpdateWithReturnValuesOfSubclassReadsTheHashAndRangeKeyExactlyOnce() throws Exception {
        updateOfSubclassReadsTheHashAndRangeKeyOnce(true, true, false);
    }

    @Test
    public void updateOfSubclassWithoutNonKeyAttributesIsRefusedAfterOneKeyRead() {
        final CountingDoc syncDoc = new CountingDoc("k1", null, null, true);
        final DynamoDBExecutor.Mapper<Doc> mapper = executor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE);

        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> mapper.updateItem(syncDoc));
        assertEquals("No non-key attributes to update for table 'T'", e.getMessage());
        assertEquals(1, syncDoc.idReadCount());

        final CountingDoc asyncDoc = new CountingDoc("k1", null, null, true);
        final AsyncDynamoDBExecutor.Mapper<Doc> asyncMapper = asyncExecutor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE);

        e = assertThrows(IllegalArgumentException.class, () -> asyncMapper.updateItem(asyncDoc));
        assertEquals("No non-key attributes to update for table 'T'", e.getMessage());
        assertEquals(1, asyncDoc.idReadCount());
    }

    /**
     * The attribute updates of a mapped update of {@code entity} must be exactly {@code toUpdateItem(entity, policy)} without the
     * key attributes (entries, values and order), and the request key the entity's key.
     */
    private <T> void assertUpdateEqualsToUpdateItem(final boolean async, final Class<T> mappedClass, final T entity, final NamingPolicy policy,
            final String... keyAttrs) throws Exception {
        setUp();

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

    private void updateOfSubclassSendsExactlyTheUpdatesOfToUpdateItemWithoutTheKey(final boolean async) throws Exception {
        for (final NamingPolicy policy : POLICIES) {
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

            // A subclass that re-maps the key property keeps that attribute; only the mapper's key attribute is left out.
            final RemappedDoc remapped = new RemappedDoc();
            remapped.setId("r1");
            remapped.setLabel("l");
            setUp();

            final UpdateItemRequest request = update(async, FieldDoc.class, remapped, policy, false);
            final Map<String, AttributeValueUpdate> expected = DynamoDBExecutor.toUpdateItem(remapped, policy);
            expected.remove(idAttr);

            assertEquals(new ArrayList<>(expected.entrySet()), new ArrayList<>(request.attributeUpdates().entrySet()));
            assertEquals(Map.of(idAttr, AttributeValue.fromS("r1")), request.key());
        }
    }

    @Test
    public void syncUpdateOfSubclassSendsExactlyTheUpdatesOfToUpdateItemWithoutTheKey() throws Exception {
        updateOfSubclassSendsExactlyTheUpdatesOfToUpdateItemWithoutTheKey(false);
    }

    @Test
    public void asyncUpdateOfSubclassSendsExactlyTheUpdatesOfToUpdateItemWithoutTheKey() throws Exception {
        updateOfSubclassSendsExactlyTheUpdatesOfToUpdateItemWithoutTheKey(true);
    }

    /** Its ID getter counts its calls and, when asked to, throws on every call after the first. */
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

    /** Its ID getters count their calls and, when asked to, throw on every call after the first. */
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

    /** Hides the key field and overrides its accessors; both fields hold the same value. */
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

    /** Re-declares the key field under another attribute name; both fields hold the same value. */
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

    /** Its ID getter returns the given values in turn (a {@code null} included), then keeps returning the last one. */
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

    /** Its ID getters return the given values in turn (a {@code null} included), then keep returning the last one. */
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
}
