package com.landawn.abacus.da.aws.dynamodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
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
import com.landawn.abacus.util.NamingPolicy;

/**
 * A mapped put of a subclass instance must write the key that the mapper validated: the item used to be re-encoded by
 * {@code toItem}, which read the key properties a second time and dropped the validated key.
 */
public class DynamoDBMapperSubclassKeyFix20261121Test {

    private AmazonDynamoDBClient client;
    private DynamoDBExecutor executor;

    @BeforeEach
    public void setUp() {
        client = mock(AmazonDynamoDBClient.class);
        executor = new DynamoDBExecutor(client);
        when(client.putItem(anyString(), anyMap())).thenReturn(new PutItemResult());
        when(client.putItem(anyString(), anyMap(), any(String.class))).thenReturn(new PutItemResult());
        when(client.batchWriteItem(anyMap())).thenReturn(new BatchWriteItemResult());
    }

    @SuppressWarnings("unchecked")
    private Map<String, AttributeValue> capturedPut() {
        final ArgumentCaptor<Map<String, AttributeValue>> items = ArgumentCaptor.forClass(Map.class);
        verify(client).putItem(eq("T"), items.capture());
        return items.getValue();
    }

    @SuppressWarnings("unchecked")
    private List<WriteRequest> capturedBatch() {
        final ArgumentCaptor<Map<String, List<WriteRequest>>> requests = ArgumentCaptor.forClass(Map.class);
        verify(client).batchWriteItem(requests.capture());
        return requests.getValue().get("T");
    }

    @Test
    public void putOfSubclassWritesTheValidatedHashKeyNotASecondRead() {
        final DynamoDBExecutor.Mapper<Doc> mapper = executor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE);

        mapper.putItem(new SubDoc("n", "x", "first", "second"));

        final Map<String, AttributeValue> item = capturedPut();
        assertEquals(Map.of("id", new AttributeValue("first"), "name", new AttributeValue("n"), "extra", new AttributeValue("x")), item);
        // The key keeps the position toItem gives it.
        assertEquals(new ArrayList<>(DynamoDBExecutor.toItem(new SubDoc("n", "x", "k")).keySet()), new ArrayList<>(item.keySet()));
    }

    @Test
    public void putOfSubclassWritesTheValidatedKeyWhenTheSecondReadIsNull() {
        final DynamoDBExecutor.Mapper<Doc> mapper = executor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE);

        mapper.putItem(new SubDoc("n", "x", "first", null));

        assertEquals(Map.of("id", new AttributeValue("first"), "name", new AttributeValue("n"), "extra", new AttributeValue("x")), capturedPut());
    }

    @Test
    public void putWithReturnValuesOfSubclassWritesTheValidatedKey() {
        final DynamoDBExecutor.Mapper<Doc> mapper = executor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE);

        mapper.putItem(new SubDoc("n", "x", "first", ""), "ALL_OLD");

        @SuppressWarnings("unchecked")
        final ArgumentCaptor<Map<String, AttributeValue>> items = ArgumentCaptor.forClass(Map.class);
        verify(client).putItem(eq("T"), items.capture(), eq("ALL_OLD"));
        assertEquals(new AttributeValue("first"), items.getValue().get("id"));
    }

    @Test
    public void batchPutOfSubclassesWritesTheValidatedHashKeys() {
        final DynamoDBExecutor.Mapper<Doc> mapper = executor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE);

        mapper.batchPutItem(List.of(new SubDoc("a", "x", "a1", "a2"), new SubDoc("b", "y", "b1", null)));

        final List<WriteRequest> writes = capturedBatch();
        assertEquals(Map.of("id", new AttributeValue("a1"), "name", new AttributeValue("a"), "extra", new AttributeValue("x")),
                writes.get(0).getPutRequest().getItem());
        assertEquals(Map.of("id", new AttributeValue("b1"), "name", new AttributeValue("b"), "extra", new AttributeValue("y")),
                writes.get(1).getPutRequest().getItem());
    }

    @Test
    public void putOfSubclassWritesTheValidatedHashAndRangeKeyUnderTheirAttributeNames() {
        final DynamoDBExecutor.Mapper<Ranged> mapper = executor.mapper(Ranged.class, "T", NamingPolicy.SNAKE_CASE);

        mapper.putItem(new SubRanged(new String[] { "p1", "p2" }, new Integer[] { 1, 2 }));

        // @Column("pk") names the hash key, the naming policy the range key: one attribute each, holding the validated value.
        assertEquals(Map.of("pk", new AttributeValue("p1"), "sort_no", new AttributeValue().withN("1"), "user_name", new AttributeValue("u"), "more_data",
                new AttributeValue("m")), capturedPut());
    }

    @Test
    public void batchPutOfSubclassWritesTheValidatedHashAndRangeKeyWhenTheSecondReadIsNull() {
        final DynamoDBExecutor.Mapper<Ranged> mapper = executor.mapper(Ranged.class, "T", NamingPolicy.SNAKE_CASE);

        mapper.batchPutItem(List.of(new SubRanged(new String[] { "p1", null }, new Integer[] { 1, null })));

        assertEquals(Map.of("pk", new AttributeValue("p1"), "sort_no", new AttributeValue().withN("1"), "user_name", new AttributeValue("u"), "more_data",
                new AttributeValue("m")), capturedBatch().get(0).getPutRequest().getItem());
    }

    // Round 2: the subclass path reads each key property exactly once (it used to read it again through toItem).

    private static final Map<String, AttributeValue> STRICT_DOC_ITEM = Map.of("id", new AttributeValue("k1"), "name", new AttributeValue("n"), "extra",
            new AttributeValue("x"));
    private static final Map<String, AttributeValue> STRICT_RANGED_ITEM = Map.of("pk", new AttributeValue("p1"), "sort_no", new AttributeValue().withN("7"),
            "user_name", new AttributeValue("u"), "more_data", new AttributeValue("m"));

    @Test
    public void putOfSubclassReadsTheHashKeyOnceEvenIfASecondReadWouldThrow() {
        final CountingDoc doc = new CountingDoc("k1", "n", "x", true);

        executor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE).putItem(doc);

        assertEquals(STRICT_DOC_ITEM, capturedPut());
        assertEquals(1, doc.idReadCount());
    }

    @Test
    public void putOfSubclassReadsTheHashKeyExactlyOnce() {
        final CountingDoc doc = new CountingDoc("k1", "n", "x", false);

        executor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE).putItem(doc);

        assertEquals(STRICT_DOC_ITEM, capturedPut());
        assertEquals(1, doc.idReadCount());
    }

    @Test
    public void putWithReturnValuesOfSubclassReadsTheHashKeyOnceEvenIfASecondReadWouldThrow() {
        final CountingDoc doc = new CountingDoc("k1", "n", "x", true);

        executor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE).putItem(doc, "ALL_OLD");

        @SuppressWarnings("unchecked")
        final ArgumentCaptor<Map<String, AttributeValue>> items = ArgumentCaptor.forClass(Map.class);
        verify(client).putItem(eq("T"), items.capture(), eq("ALL_OLD"));
        assertEquals(STRICT_DOC_ITEM, items.getValue());
        assertEquals(1, doc.idReadCount());
    }

    @Test
    public void batchPutOfSubclassesReadsEachHashKeyOnceEvenIfASecondReadWouldThrow() {
        final CountingDoc strict = new CountingDoc("k1", "n", "x", true);
        final CountingDoc counting = new CountingDoc("k1", "n", "x", false);

        executor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE).batchPutItem(List.of(strict, counting));

        final List<WriteRequest> writes = capturedBatch();
        assertEquals(STRICT_DOC_ITEM, writes.get(0).getPutRequest().getItem());
        assertEquals(STRICT_DOC_ITEM, writes.get(1).getPutRequest().getItem());
        assertEquals(1, strict.idReadCount());
        assertEquals(1, counting.idReadCount());
    }

    @Test
    public void putOfSubclassReadsTheHashAndRangeKeyOnceEvenIfASecondReadWouldThrow() {
        final CountingRanged ranged = new CountingRanged("p1", 7, true);

        executor.mapper(Ranged.class, "T", NamingPolicy.SNAKE_CASE).putItem(ranged);

        assertEquals(STRICT_RANGED_ITEM, capturedPut());
        assertEquals(1, ranged.partReadCount());
        assertEquals(1, ranged.sortReadCount());
    }

    @Test
    public void putWithReturnValuesOfSubclassReadsTheHashAndRangeKeyExactlyOnce() {
        final CountingRanged ranged = new CountingRanged("p1", 7, false);

        executor.mapper(Ranged.class, "T", NamingPolicy.SNAKE_CASE).putItem(ranged, "ALL_OLD");

        @SuppressWarnings("unchecked")
        final ArgumentCaptor<Map<String, AttributeValue>> items = ArgumentCaptor.forClass(Map.class);
        verify(client).putItem(eq("T"), items.capture(), eq("ALL_OLD"));
        assertEquals(STRICT_RANGED_ITEM, items.getValue());
        assertEquals(1, ranged.partReadCount());
        assertEquals(1, ranged.sortReadCount());
    }

    @Test
    public void batchPutOfSubclassesReadsEachHashAndRangeKeyOnceEvenIfASecondReadWouldThrow() {
        final CountingRanged strict = new CountingRanged("p1", 7, true);
        final CountingRanged counting = new CountingRanged("p1", 7, false);

        executor.mapper(Ranged.class, "T", NamingPolicy.SNAKE_CASE).batchPutItem(List.of(strict, counting));

        final List<WriteRequest> writes = capturedBatch();
        assertEquals(STRICT_RANGED_ITEM, writes.get(0).getPutRequest().getItem());
        assertEquals(STRICT_RANGED_ITEM, writes.get(1).getPutRequest().getItem());
        assertEquals(1, strict.partReadCount());
        assertEquals(1, strict.sortReadCount());
        assertEquals(1, counting.partReadCount());
        assertEquals(1, counting.sortReadCount());
    }

    /** The item of a mapped put of {@code entity}, which must be exactly {@code toItem(entity, policy)}: entries, values and order. */
    private <T> void assertPutEqualsToItem(final Class<T> mappedClass, final T entity, final NamingPolicy policy) {
        setUp();
        executor.mapper(mappedClass, "T", policy).putItem(entity);

        final Map<String, AttributeValue> item = capturedPut();
        final Map<String, AttributeValue> expected = DynamoDBExecutor.toItem(entity, policy);
        assertEquals(expected, item);
        assertEquals(new ArrayList<>(expected.entrySet()), new ArrayList<>(item.entrySet()));
    }

    private static final List<NamingPolicy> POLICIES = List.of(NamingPolicy.CAMEL_CASE, NamingPolicy.SNAKE_CASE, NamingPolicy.SCREAMING_SNAKE_CASE);

    @Test
    public void putOfSubclassWritesExactlyTheItemOfToItem() {
        for (final NamingPolicy policy : POLICIES) {
            // Extra property, overridden key getter, a null and a non-null non-key property (hash-only key).
            assertPutEqualsToItem(Doc.class, new CountingDoc("k1", "n", "x", false), policy);
            assertPutEqualsToItem(Doc.class, new CountingDoc("k1", null, "x", false), policy);
            assertPutEqualsToItem(Doc.class, new CountingDoc("k1", "n", null, false), policy);
            // @Column key and @Column extra property, hash + range key.
            assertPutEqualsToItem(Ranged.class, new CountingRanged("p1", 7, false), policy);

            final CountingRanged noOptionals = new CountingRanged("p1", 7, false);
            noOptionals.setUserName(null);
            noOptionals.setMoreData(null);
            assertPutEqualsToItem(Ranged.class, noOptionals, policy);

            // Fields read directly (no @AccessFieldByMethod), properties declared before and after the keys, a subclass that
            // hides the key field and overrides its accessors.
            final HidingDoc hiding = new HidingDoc();
            hiding.setId("h1");
            hiding.setLabel("l");
            hiding.setCount(3);
            assertPutEqualsToItem(FieldDoc.class, hiding, policy);

            final HidingDoc sparse = new HidingDoc();
            sparse.setId("h2");
            assertPutEqualsToItem(FieldDoc.class, sparse, policy);
        }
    }

    @Test
    public void putOfSubclassThatRemapsTheKeyPropertyStillWritesTheValidatedKeyAttribute() {
        for (final NamingPolicy policy : POLICIES) {
            final RemappedDoc doc = new RemappedDoc();
            doc.setId("r1");
            doc.setLabel("l");

            setUp();
            executor.mapper(FieldDoc.class, "T", policy).putItem(doc);

            final Map<String, AttributeValue> item = capturedPut();
            final String keyAttr = policy == NamingPolicy.SCREAMING_SNAKE_CASE ? "ID" : "id";
            // toItem's item, plus the validated key under the mapper's key attribute name (added last when toItem has none).
            final Map<String, AttributeValue> expected = DynamoDBExecutor.toItem(doc, policy);
            expected.put(keyAttr, new AttributeValue("r1"));
            assertEquals(new ArrayList<>(expected.entrySet()), new ArrayList<>(item.entrySet()));
        }
    }

    // Round 2: a mapped update of a subclass instance reads each key property exactly once too (toUpdateItem read it again).

    private static AttributeValueUpdate put(final AttributeValue value) {
        return new AttributeValueUpdate(value, AttributeAction.PUT);
    }

    private static final Map<String, AttributeValueUpdate> STRICT_DOC_UPDATES = Map.of("name", put(new AttributeValue("n")), "extra",
            put(new AttributeValue("x")));
    private static final Map<String, AttributeValueUpdate> STRICT_RANGED_UPDATES = Map.of("user_name", put(new AttributeValue("u")), "more_data",
            put(new AttributeValue("m")));

    /** Runs a mapped update of {@code entity} and returns the captured key (index 0) and attribute updates (index 1). */
    @SuppressWarnings("unchecked")
    private <T> List<Map<String, ?>> update(final Class<T> mappedClass, final T entity, final NamingPolicy policy, final boolean withReturnValues) {
        final DynamoDBExecutor.Mapper<T> mapper = executor.mapper(mappedClass, "T", policy);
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

    private void updateOfSubclassReadsTheHashKeyOnce(final boolean withReturnValues, final boolean throwOnSecondRead) {
        final CountingDoc doc = new CountingDoc("k1", "n", "x", throwOnSecondRead);
        final List<Map<String, ?>> request = update(Doc.class, doc, NamingPolicy.CAMEL_CASE, withReturnValues);

        assertEquals(Map.of("id", new AttributeValue("k1")), request.get(0));
        assertEquals(STRICT_DOC_UPDATES, request.get(1));
        assertEquals(1, doc.idReadCount());
    }

    private void updateOfSubclassReadsTheHashAndRangeKeyOnce(final boolean withReturnValues, final boolean throwOnSecondRead) {
        final CountingRanged ranged = new CountingRanged("p1", 7, throwOnSecondRead);
        final List<Map<String, ?>> request = update(Ranged.class, ranged, NamingPolicy.SNAKE_CASE, withReturnValues);

        assertEquals(Map.of("pk", new AttributeValue("p1"), "sort_no", new AttributeValue().withN("7")), request.get(0));
        assertEquals(STRICT_RANGED_UPDATES, request.get(1));
        assertEquals(1, ranged.partReadCount());
        assertEquals(1, ranged.sortReadCount());
    }

    @Test
    public void updateOfSubclassReadsTheHashKeyOnceEvenIfASecondReadWouldThrow() {
        updateOfSubclassReadsTheHashKeyOnce(false, true);
    }

    @Test
    public void updateOfSubclassReadsTheHashKeyExactlyOnce() {
        updateOfSubclassReadsTheHashKeyOnce(false, false);
    }

    @Test
    public void updateWithReturnValuesOfSubclassReadsTheHashKeyOnceEvenIfASecondReadWouldThrow() {
        updateOfSubclassReadsTheHashKeyOnce(true, true);
    }

    @Test
    public void updateOfSubclassReadsTheHashAndRangeKeyOnceEvenIfASecondReadWouldThrow() {
        updateOfSubclassReadsTheHashAndRangeKeyOnce(false, true);
    }

    @Test
    public void updateWithReturnValuesOfSubclassReadsTheHashAndRangeKeyExactlyOnce() {
        updateOfSubclassReadsTheHashAndRangeKeyOnce(true, false);
    }

    @Test
    public void updateOfSubclassWithoutNonKeyAttributesIsRefusedAfterOneKeyRead() {
        final CountingDoc doc = new CountingDoc("k1", null, null, true);
        final DynamoDBExecutor.Mapper<Doc> mapper = executor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE);

        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> mapper.updateItem(doc));
        assertEquals("No non-key attributes to update for table 'T'", e.getMessage());
        assertEquals(1, doc.idReadCount());
    }

    /**
     * The attribute updates of a mapped update of {@code entity} must be exactly {@code toUpdateItem(entity, policy)} without the
     * key attributes (entries, values and order), and the request key the entity's key.
     */
    private <T> void assertUpdateEqualsToUpdateItem(final Class<T> mappedClass, final T entity, final NamingPolicy policy, final String... keyAttrs) {
        setUp();

        final List<Map<String, ?>> request = update(mappedClass, entity, policy, false);
        final Map<String, AttributeValue> item = DynamoDBExecutor.toItem(entity, policy);
        final Map<String, AttributeValueUpdate> expected = DynamoDBExecutor.toUpdateItem(entity, policy);
        final Map<String, AttributeValue> expectedKey = new java.util.HashMap<>();

        for (final String keyAttr : keyAttrs) {
            expected.remove(keyAttr);
            expectedKey.put(keyAttr, item.get(keyAttr));
        }

        assertEquals(new ArrayList<>(expected.entrySet()), new ArrayList<>(request.get(1).entrySet()));
        assertEquals(expectedKey, request.get(0));
    }

    @Test
    public void updateOfSubclassSendsExactlyTheUpdatesOfToUpdateItemWithoutTheKey() {
        for (final NamingPolicy policy : POLICIES) {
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
        }
    }

    @Test
    public void updateOfSubclassThatRemapsTheKeyPropertySendsTheSameUpdatesAsToUpdateItemWithoutTheKeyAttribute() {
        for (final NamingPolicy policy : POLICIES) {
            final RemappedDoc doc = new RemappedDoc();
            doc.setId("r1");
            doc.setLabel("l");

            setUp();

            final List<Map<String, ?>> request = update(FieldDoc.class, doc, policy, false);
            final String idAttr = policy == NamingPolicy.SCREAMING_SNAKE_CASE ? "ID" : "id";
            final Map<String, AttributeValueUpdate> expected = DynamoDBExecutor.toUpdateItem(doc, policy);
            expected.remove(idAttr);

            assertEquals(new ArrayList<>(expected.entrySet()), new ArrayList<>(request.get(1).entrySet()));
            assertEquals(Map.of(idAttr, new AttributeValue("r1")), request.get(0));
        }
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
}
