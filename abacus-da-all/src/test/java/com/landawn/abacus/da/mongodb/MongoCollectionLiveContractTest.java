package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.SimpleTimeZone;
import java.util.TimeZone;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

import org.bson.BsonInvalidOperationException;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.landawn.abacus.util.ContinuableFuture;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.stream.Stream;
import com.mongodb.bulk.BulkWriteResult;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Aggregates;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.FindOneAndDeleteOptions;
import com.mongodb.client.model.FindOneAndReplaceOptions;
import com.mongodb.client.model.ReplaceOptions;
import com.mongodb.client.model.Sorts;
import com.mongodb.client.result.InsertManyResult;
import com.mongodb.client.result.InsertOneResult;
import com.mongodb.client.result.UpdateResult;

/**
 * Live MongoDB contract tests (skipped when no compatible local MongoDB is reachable) covering call-time validation,
 * generated-{@code _id} write-back, operator replacement rejection, {@code distinct} null preservation, composite
 * {@code groupBy}/{@code groupByAndCount} null-key semantics, and {@link TimeZone} single-value row routing.
 */
public class MongoCollectionLiveContractTest {

    private static final List<String> GROUP_FIELDS = List.of("a", "b");
    private static final Bson K1 = Filters.eq("k", 1);
    private static final Bson HAS_A = Filters.exists("a");

    // ---- Call-time failures, post-write conversion failures, and stored _id names ----

    @Test
    public void documentedCallTimeFailuresAndPostWriteConversionFailure() {
        try (MongoClient client = MongoLiveTestSupport.documentsClient()) {
            final MongoDatabase db = client.getDatabase("test");
            final String collectionName = collectionName("doc_contract");
            final MongoCollectionExecutor executor = new MongoDB(db).collectionExecutor(collectionName);

            try {
                executor.insertMany(Arrays.asList(new Document("name", "a").append("n", 1).append("k", "del"),
                        new Document("name", "b").append("n", "text").append("k", "del"), new Document("name", "c").append("n", 2.5)));

                final Bson all = Filters.empty();
                final List<String> nullName = Arrays.asList((String) null);
                final List<String> nameAndNull = Arrays.asList("name", null);
                final List<String> duplicated = Arrays.asList("name", "name");

                assertAll(() -> assertThrows(IllegalArgumentException.class, () -> executor.list(nullName, all, Map.class)),
                        () -> assertThrows(IllegalArgumentException.class, () -> executor.list(nameAndNull, all, Named.class)),
                        () -> assertThrows(IllegalArgumentException.class, () -> executor.findFirst(nullName, Filters.eq("name", "zz"), Map.class)),
                        () -> assertThrows(IllegalArgumentException.class, () -> executor.get(new ObjectId(), nullName, Named.class)),
                        () -> assertThrows(IllegalArgumentException.class, () -> executor.stream(nullName, all, Map.class)),
                        () -> assertThrows(IllegalArgumentException.class, () -> executor.query(nullName, all, Map.class)),
                        () -> assertEquals(new ArrayList<>(), executor.list(nullName, all, 0, 0, Map.class)),
                        () -> assertEquals(0, executor.stream(nullName, all, 0, 0, Map.class).count()),
                        () -> assertThrows(IllegalArgumentException.class, () -> executor.query(nullName, all, 0, 0, Map.class)),
                        () -> assertThrows(IllegalArgumentException.class, () -> executor.query(duplicated, all, Map.class)),
                        () -> assertThrows(IllegalArgumentException.class, () -> executor.query(duplicated, Filters.eq("name", "zz"), Named.class)),
                        () -> assertThrows(IllegalArgumentException.class, () -> executor.query(duplicated, all, 0, 0, Map.class)),
                        // distinct decodes in the call: the failure is not deferred to the consumption of the stream.
                        () -> assertThrows(BsonInvalidOperationException.class, () -> executor.distinct("n", Long.class)),
                        () -> assertThrows(BsonInvalidOperationException.class, () -> executor.distinct("n", all, Long.class)),
                        () -> assertThrows(IllegalArgumentException.class, () -> executor.distinct("n", int.class)),
                        () -> assertThrows(IllegalArgumentException.class, () -> executor.aggregate(Arrays.asList(null, Aggregates.match(all)))),
                        () -> assertThrows(IllegalArgumentException.class,
                                () -> executor.aggregate(Arrays.asList(Aggregates.match(all), null), Document.class)));

                // The deleted document {_id, name, n, k} has several fields: Integer cannot hold it, but it is gone already.
                final Bson toDelete = Filters.eq("k", "del");

                assertThrows(IllegalArgumentException.class, () -> executor.findOneAndDelete(toDelete, Integer.class));
                assertEquals(1L, executor.count(toDelete));
                assertThrows(IllegalArgumentException.class, () -> executor.findOneAndDelete(toDelete, new FindOneAndDeleteOptions(), Integer.class));
                assertEquals(0L, executor.count(toDelete));
                assertTrue(executor.exists(Filters.eq("name", "c")));

                // Field names are stored names: the entity's id property is stored as _id (a 24-hex String as an ObjectId).
                final String hexId = new ObjectId().toHexString();
                final Identified entity = new Identified();
                entity.setId(hexId);
                entity.setName("e");
                executor.insertOne(entity);

                assertAll(() -> assertEquals(0L, executor.count(Filters.eq("id", hexId))),
                        () -> assertEquals(1L, executor.count(Filters.eq("_id", new ObjectId(hexId)))),
                        () -> assertTrue(executor.queryForSingleValue("id", Filters.eq("name", "e"), String.class).isPresent()),
                        () -> assertNull(executor.queryForSingleValue("id", Filters.eq("name", "e"), String.class).orElseThrow()),
                        () -> assertEquals(hexId, executor.queryForSingleValue("_id", Filters.eq("name", "e"), String.class).orElseThrow()));
            } finally {
                db.getCollection(collectionName).drop();
            }
        }
    }

    // ---- TimeZone single-value row routing ----

    @Test
    public void timeZoneRowTypeMissingSelectedFieldIsNoValueNotTheId() throws Exception {
        withTimeZoneCollection((executor, async, mapper) -> {
            assertFalse(executor.findFirst(List.of("tz"), K1, TimeZone.class).isPresent());
            assertFalse(async.findFirst(List.of("tz"), K1, TimeZone.class).get().isPresent());
            assertFalse(mapper.findFirst(List.of("tz"), K1).isPresent());
            assertFalse(executor.findFirst(List.of("tz"), K1, SimpleTimeZone.class).isPresent());
            // A null element, as for String.
            assertEquals(Arrays.asList((String) null), zoneIds(executor.list(List.of("tz"), K1, TimeZone.class)));
            assertEquals(Arrays.asList((String) null), zoneIds(async.list(List.of("tz"), K1, TimeZone.class).get()));
            assertEquals(Arrays.asList((String) null), zoneIds(mapper.list(List.of("tz"), K1)));
            assertEquals(Arrays.asList((String) null), zoneIds(executor.stream(List.of("tz"), K1, TimeZone.class).toList()));

            // A present field is still read, and a SimpleTimeZone target still rejects a stored zone.
            assertEquals("America/New_York", executor.findFirst(List.of("tz"), Filters.eq("k", 3), TimeZone.class).get().getID());
            assertThrows(IllegalArgumentException.class, () -> executor.findFirst(List.of("tz"), Filters.eq("k", 3), SimpleTimeZone.class));
        });
    }

    @Test
    public void timeZoneRowTypeDottedSelectedFieldIsTheZone() throws Exception {
        withTimeZoneCollection((executor, async, mapper) -> {
            final Set<String> nested = Set.of("Asia/Tokyo", "Europe/Berlin");

            assertEquals(nested, zoneIdSet(executor.list(List.of("a.tz"), HAS_A, TimeZone.class)));
            assertEquals(nested, zoneIdSet(async.list(List.of("a.tz"), HAS_A, TimeZone.class).get()));
            assertEquals(nested, zoneIdSet(mapper.list(List.of("a.tz"), HAS_A)));
            assertEquals(nested, zoneIdSet(executor.stream(List.of("a.tz"), HAS_A, TimeZone.class).toList()));
        });
    }

    @Test
    public void timeZoneRowTypeDatasetColumnOfDottedFieldHoldsTimeZones() throws Exception {
        withTimeZoneCollection((executor, async, mapper) -> {
            final Bson byId = Sorts.ascending("_id");

            assertZoneColumn(executor.query(List.of("a.tz"), HAS_A, byId, TimeZone.class), "Asia/Tokyo", "Europe/Berlin");
            assertZoneColumn(async.query(List.of("a.tz"), HAS_A, byId, TimeZone.class).get(), "Asia/Tokyo", "Europe/Berlin");
            assertZoneColumn(mapper.query(List.of("a.tz"), HAS_A, byId), "Asia/Tokyo", "Europe/Berlin");
            assertZoneColumn(executor.query(List.of("a.tz"), Filters.eq("k", 2), TimeZone.class), "Asia/Tokyo");
        });
    }

    // ---- Generated _id write-back on insertOne, insertMany, and bulkInsert ----

    @Test
    public void syncExecutorWritesGeneratedIdBackOnlyIntoDocuments() {
        try (MongoClient client = MongoLiveTestSupport.documentsClient()) {
            final MongoCollection<Document> coll = client.getDatabase("test").getCollection(collectionName("generated_id_write_back"));

            try {
                final MongoCollectionExecutor executor = new MongoCollectionExecutor(coll, MongoDBBase.DEFAULT_ASYNC_EXECUTOR);

                Document doc = newDocument();
                Map<String, Object> map = newMap();
                Account bean = newBean();

                final InsertOneResult one = executor.insertOne(doc);
                assertEquals(one.getInsertedId().asObjectId().getValue(), doc.get("_id"));
                executor.insertOne(map);
                assertUntouched(map);
                executor.insertOne(bean);
                assertUntouched(bean);

                // insertMany: a heterogeneous batch still keeps the caller's Document instance.
                doc = newDocument();
                map = newMap();
                bean = newBean();
                final InsertManyResult many = executor.insertMany(List.of(doc, map, bean));
                assertEquals(3, many.getInsertedIds().size());
                assertEquals(many.getInsertedIds().get(0).asObjectId().getValue(), doc.get("_id"));
                assertUntouched(map);
                assertUntouched(bean);

                // bulkInsert
                doc = newDocument();
                map = newMap();
                bean = newBean();
                final BulkWriteResult bulk = executor.bulkInsert(List.of(doc, map, bean));
                assertEquals(3, bulk.getInserts().size());
                assertEquals(bulk.getInserts().get(0).getId().asObjectId().getValue(), doc.get("_id"));
                assertUntouched(map);
                assertUntouched(bean);

                assertEquals(9, coll.countDocuments());
            } finally {
                coll.drop();
            }
        }
    }

    @Test
    public void asyncExecutorWritesGeneratedIdBackOnlyIntoDocuments() throws Exception {
        try (MongoClient client = MongoLiveTestSupport.documentsClient()) {
            final MongoCollection<Document> coll = client.getDatabase("test").getCollection(collectionName("generated_id_write_back"));

            try {
                final MongoCollectionExecutor executor = new MongoCollectionExecutor(coll, MongoDBBase.DEFAULT_ASYNC_EXECUTOR);
                final AsyncMongoCollectionExecutor async = new AsyncMongoCollectionExecutor(executor, MongoDBBase.DEFAULT_ASYNC_EXECUTOR);

                Document doc = newDocument();
                Map<String, Object> map = newMap();
                Account bean = newBean();
                final InsertOneResult one = async.insertOne(doc).get();
                assertEquals(one.getInsertedId().asObjectId().getValue(), doc.get("_id"));
                async.insertOne(map).get();
                assertUntouched(map);
                async.insertOne(bean).get();
                assertUntouched(bean);

                doc = newDocument();
                map = newMap();
                bean = newBean();
                final InsertManyResult many = async.insertMany(List.of(doc, map, bean)).get();
                assertEquals(many.getInsertedIds().get(0).asObjectId().getValue(), doc.get("_id"));
                assertUntouched(map);
                assertUntouched(bean);

                doc = newDocument();
                map = newMap();
                bean = newBean();
                final BulkWriteResult bulk = async.bulkInsert(List.of(doc, map, bean)).get();
                assertEquals(bulk.getInserts().get(0).getId().asObjectId().getValue(), doc.get("_id"));
                assertUntouched(map);
                assertUntouched(bean);

                assertEquals(9, coll.countDocuments());
            } finally {
                coll.drop();
            }
        }
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    @Test
    public void mapperWritesGeneratedIdBackOnlyIntoDocuments() {
        try (MongoClient client = MongoLiveTestSupport.documentsClient()) {
            final MongoCollection<Document> coll = client.getDatabase("test").getCollection(collectionName("generated_id_write_back"));

            try {
                final MongoCollectionExecutor executor = new MongoCollectionExecutor(coll, MongoDBBase.DEFAULT_ASYNC_EXECUTOR);
                final MongoCollectionMapper<Document> documentMapper = new MongoCollectionMapper<>(executor, Document.class);
                final MongoCollectionMapper<Map> mapMapper = new MongoCollectionMapper<>(executor, Map.class);
                final MongoCollectionMapper<Account> beanMapper = new MongoCollectionMapper<>(executor, Account.class);

                Document doc = newDocument();
                Map<String, Object> map = newMap();
                Account bean = newBean();
                assertEquals(documentMapper.insertOne(doc).getInsertedId().asObjectId().getValue(), doc.get("_id"));
                mapMapper.insertOne(map);
                assertUntouched(map);
                beanMapper.insertOne(bean);
                assertUntouched(bean);

                doc = newDocument();
                map = newMap();
                bean = newBean();
                assertEquals(documentMapper.insertMany(List.of(doc)).getInsertedIds().get(0).asObjectId().getValue(), doc.get("_id"));
                mapMapper.insertMany(List.of(map));
                assertUntouched(map);
                beanMapper.insertMany(List.of(bean));
                assertUntouched(bean);

                doc = newDocument();
                map = newMap();
                bean = newBean();
                assertEquals(documentMapper.bulkInsert(List.of(doc)).getInserts().get(0).getId().asObjectId().getValue(), doc.get("_id"));
                mapMapper.bulkInsert(List.of(map));
                assertUntouched(map);
                beanMapper.bulkInsert(List.of(bean));
                assertUntouched(bean);

                assertEquals(9, coll.countDocuments());
            } finally {
                coll.drop();
            }
        }
    }

    // ---- Operator replacement rejection ----

    @SuppressWarnings({ "rawtypes", "unchecked" })
    @Test
    public void topLevelOperatorNamesAreRejectedAtTheCallAndNestedOnesAccepted() throws Exception {
        try (MongoClient client = MongoLiveTestSupport.documentsClient()) {
            final MongoCollection<Document> coll = client.getDatabase("test").getCollection(collectionName("operator_replacement"));

            try {
                final ObjectId oid = new ObjectId();
                final Document stored = new Document("_id", oid).append("a", 1);
                coll.insertOne(stored);

                final MongoCollectionExecutor executor = new MongoCollectionExecutor(coll, MongoDBBase.DEFAULT_ASYNC_EXECUTOR);
                final AsyncMongoCollectionExecutor async = new AsyncMongoCollectionExecutor(executor, MongoDBBase.DEFAULT_ASYNC_EXECUTOR);
                final MongoCollectionMapper<Document> documentMapper = new MongoCollectionMapper<>(executor, Document.class);
                final MongoCollectionMapper<Map> mapMapper = new MongoCollectionMapper<>(executor, Map.class);
                final Bson filter = Filters.eq("_id", oid);

                final Document operatorDocument = new Document("$set", new Document("a", 2));
                final Map<String, Object> operatorMap = new LinkedHashMap<>();
                operatorMap.put("$set", 1);

                for (final Object replacement : List.of(operatorDocument, operatorMap)) {
                    assertRejected(() -> executor.replaceOne(oid.toHexString(), replacement));
                    assertRejected(() -> executor.replaceOne(oid, replacement));
                    assertRejected(() -> executor.replaceOne(filter, replacement));
                    assertRejected(() -> executor.replaceOne(filter, replacement, new ReplaceOptions()));
                    assertRejected(() -> executor.findOneAndReplace(filter, replacement));
                    assertRejected(() -> executor.findOneAndReplace(filter, replacement, Map.class));
                    assertRejected(() -> executor.findOneAndReplace(filter, replacement, new FindOneAndReplaceOptions()));
                    assertRejected(() -> executor.findOneAndReplace(filter, replacement, new FindOneAndReplaceOptions(), Document.class));

                    assertFutureRejected(async.replaceOne(oid.toHexString(), replacement));
                    assertFutureRejected(async.replaceOne(oid, replacement));
                    assertFutureRejected(async.replaceOne(filter, replacement));
                    assertFutureRejected(async.replaceOne(filter, replacement, new ReplaceOptions()));
                    assertFutureRejected(async.findOneAndReplace(filter, replacement));
                    assertFutureRejected(async.findOneAndReplace(filter, replacement, new FindOneAndReplaceOptions()));
                }

                assertRejected(() -> documentMapper.replaceOne(oid.toHexString(), operatorDocument));
                assertRejected(() -> documentMapper.replaceOne(oid, operatorDocument));
                assertRejected(() -> documentMapper.replaceOne(filter, operatorDocument));
                assertRejected(() -> documentMapper.replaceOne(filter, operatorDocument, new ReplaceOptions()));
                assertRejected(() -> documentMapper.findOneAndReplace(filter, operatorDocument));
                assertRejected(() -> documentMapper.findOneAndReplace(filter, operatorDocument, new FindOneAndReplaceOptions()));
                assertRejected(() -> mapMapper.replaceOne(filter, operatorMap));
                assertRejected(() -> mapMapper.findOneAndReplace(filter, operatorMap));

                // Rejected before the command is sent: the stored document is untouched.
                assertEquals(stored, coll.find(filter).first());

                // A $-prefixed name below the top level is not an update operator and is accepted.
                final Document nested = new Document("a", new Document("$set", 1));
                final UpdateResult accepted = executor.replaceOne(filter, nested);
                assertEquals(1, accepted.getMatchedCount());
                assertEquals(new Document("_id", oid).append("a", new Document("$set", 1)), coll.find(filter).first());

                final Map<String, Object> nestedMap = new LinkedHashMap<>();
                nestedMap.put("a", Map.of("$set", 2));
                assertEquals(1, executor.replaceOne(filter, nestedMap).getMatchedCount());
                assertEquals(new Document("_id", oid).append("a", new Document("$set", 2)), coll.find(filter).first());
            } finally {
                coll.drop();
            }
        }
    }

    // ---- distinct and grouping ----

    @Test
    public void syncDistinctKeepsBsonNull() {
        try (MongoClient client = MongoLiveTestSupport.documentsClient()) {
            final MongoCollection<Document> coll = client.getDatabase("test").getCollection(collectionName("distinct_null"));

            try {
                coll.insertMany(List.of(new Document("v", "a"), new Document("v", null), new Document("v", "b"), new Document("w", 1)));

                final MongoCollectionExecutor executor = new MongoCollectionExecutor(coll, MongoDBBase.DEFAULT_ASYNC_EXECUTOR);

                try (Stream<String> values = executor.distinct("v", String.class)) {
                    final List<String> list = values.toList();
                    assertEquals(3, list.size(), String.valueOf(list));
                    assertTrue(list.contains(null), String.valueOf(list));
                    assertEquals(new HashSet<>(Arrays.asList("a", null, "b")), new HashSet<>(list));
                }

                try (Stream<String> values = executor.distinct("v", Filters.ne("v", "a"), String.class)) {
                    assertEquals(new HashSet<>(Arrays.asList(null, "b")), new HashSet<>(values.toList()));
                }

                try (Stream<String> values = executor.distinct("v", Filters.eq("v", null), String.class)) {
                    assertEquals(Arrays.asList((String) null), values.toList());
                }
            } finally {
                coll.drop();
            }
        }
    }

    @Test
    public void timeZoneRowTypeDottedGroupKeyAndDistinctFieldAreTheZones() throws Exception {
        withTimeZoneCollection((executor, async, mapper) -> {
            final Set<String> groups = new HashSet<>(Arrays.asList("Asia/Tokyo", "Europe/Berlin", null));

            assertEquals(groups, zoneIdSet(executor.groupBy("a.tz", TimeZone.class).toList()));
            assertEquals(groups, zoneIdSet(executor.groupBy(List.of("a.tz"), TimeZone.class).toList()));
            assertEquals(groups, zoneIdSet(async.groupBy("a.tz", TimeZone.class).get().toList()));
            assertEquals(groups, zoneIdSet(mapper.groupBy("a.tz").toList()));
            assertEquals(groups, zoneIdSet(mapper.groupBy(List.of("a.tz")).toList()));

            assertEquals(new HashSet<>(Arrays.asList("UTC", "Asia/Tokyo", null)), zoneIdSet(mapper.distinct("a.b").toList()));
            // The executor's distinct decodes through the codec registry.
            assertEquals(Set.of("UTC", "Asia/Tokyo"), zoneIdSet(executor.distinct("a.b", TimeZone.class).toList()));
        });
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    @Test
    public void missingAndNullGroupFieldsFormOneGroupWithNullInTheKey() throws Exception {
        try (MongoClient client = MongoLiveTestSupport.documentsClient()) {
            final MongoCollection<Document> coll = client.getDatabase("test").getCollection(collectionName("group_null_key"));

            try {
                coll.insertMany(List.of(new Document("a", 1).append("b", 2), new Document("a", 1), new Document("a", 1).append("b", null),
                        new Document("a", 2).append("b", 2)));

                final MongoCollectionExecutor executor = new MongoCollectionExecutor(coll, MongoDBBase.DEFAULT_ASYNC_EXECUTOR);
                final AsyncMongoCollectionExecutor async = executor.async();
                final MongoCollectionMapper<Map> mapMapper = new MongoCollectionMapper<>(executor, Map.class);
                final MongoCollectionMapper<Document> documentMapper = new MongoCollectionMapper<>(executor, Document.class);

                final Document key12 = new Document("a", 1).append("b", 2);
                final Document key1Null = new Document("a", 1).append("b", null);
                final Document key22 = new Document("a", 2).append("b", 2);

                final Set<Document> documentGroups = Set.of(new Document("_id", key12), new Document("_id", key1Null), new Document("_id", key22));
                final Set<Document> documentCounts = Set.of(new Document("_id", key12).append("count", 1), new Document("_id", key1Null).append("count", 2),
                        new Document("_id", key22).append("count", 1));
                final Set<Document> mapGroups = Set.of(key12, key1Null, key22);
                final Set<Document> mapCounts = Set.of(new Document(key12).append("count", 1), new Document(key1Null).append("count", 2),
                        new Document(key22).append("count", 1));

                assertEquals(documentGroups, toDocumentSet(executor.groupBy(GROUP_FIELDS)));
                assertEquals(documentCounts, toDocumentSet(executor.groupByAndCount(GROUP_FIELDS)));
                assertEquals(mapGroups, toDocumentSet(executor.groupBy(GROUP_FIELDS, Map.class)));
                assertEquals(mapCounts, toDocumentSet(executor.groupByAndCount(GROUP_FIELDS, Map.class)));

                assertEquals(documentGroups, toDocumentSet(async.groupBy(GROUP_FIELDS).get()));
                assertEquals(documentCounts, toDocumentSet(async.groupByAndCount(GROUP_FIELDS).get()));

                assertEquals(mapGroups, toDocumentSet(mapMapper.groupBy(GROUP_FIELDS)));
                assertEquals(mapCounts, toDocumentSet(mapMapper.groupByAndCount(GROUP_FIELDS)));
                assertEquals(documentGroups, toDocumentSet(documentMapper.groupBy(GROUP_FIELDS)));
                assertEquals(documentCounts, toDocumentSet(documentMapper.groupByAndCount(GROUP_FIELDS)));

                final List<Document> nullKeyRows = executor.groupByAndCount(GROUP_FIELDS, Map.class)
                        .map(row -> new Document(row))
                        .filter(row -> !Integer.valueOf(2).equals(row.get("b")))
                        .toList();
                assertEquals(1, nullKeyRows.size());
                assertTrue(nullKeyRows.get(0).containsKey("b"));
                assertNull(nullKeyRows.get(0).get("b"));
                assertEquals(2, nullKeyRows.get(0).get("count"));
            } finally {
                coll.drop();
            }
        }
    }

    @Test
    public void nestedGroupFieldsAppearAsNestedDocumentsWithNullLeaves() throws Exception {
        try (MongoClient client = MongoLiveTestSupport.documentsClient()) {
            final MongoCollection<Document> coll = client.getDatabase("test").getCollection(collectionName("group_null_key"));

            try {
                coll.insertMany(List.of(new Document("a", 1).append("n", new Document("m", 2)), new Document("a", 1),
                        new Document("a", 1).append("n", new Document("m", null)), new Document("a", 1).append("n", null)));

                final MongoCollectionExecutor executor = new MongoCollectionExecutor(coll, MongoDBBase.DEFAULT_ASYNC_EXECUTOR);
                final List<String> fields = List.of("a", "n.m");

                final Document key2 = new Document("a", 1).append("n", new Document("m", 2));
                final Document keyNull = new Document("a", 1).append("n", new Document("m", null));

                assertEquals(Set.of(new Document("_id", key2), new Document("_id", keyNull)), toDocumentSet(executor.groupBy(fields)));
                assertEquals(Set.of(new Document("_id", key2).append("count", 1), new Document("_id", keyNull).append("count", 3)),
                        toDocumentSet(executor.groupByAndCount(fields)));
                assertEquals(Set.of(key2, keyNull), toDocumentSet(executor.groupBy(fields, Map.class)));
                assertEquals(Set.of(new Document(key2).append("count", 1), new Document(keyNull).append("count", 3)),
                        toDocumentSet(executor.groupByAndCount(fields, Map.class)));
                assertEquals(Set.of(new Document("_id", key2).append("count", 1), new Document("_id", keyNull).append("count", 3)),
                        toDocumentSet(executor.async().groupByAndCount(fields).get()));
            } finally {
                coll.drop();
            }
        }
    }

    @Test
    public void arrayKeysHoldingNullAreKeptWhenTheNullGroupIsDropped() throws Exception {
        try (MongoClient client = MongoLiveTestSupport.documentsClient()) {
            final MongoCollection<Document> coll = client.getDatabase("test").getCollection(collectionName("group_null_key"));

            try {
                coll.insertMany(List.of(new Document("tags", Arrays.asList(1, null)), new Document("tags", Arrays.asList((Object) null)),
                        new Document("tags", null), new Document("other", 1), new Document("tags", List.of(2)),
                        new Document("a", new Document("tags", Arrays.asList(1, null))), new Document("a", new Document("tags", null))));

                final MongoCollectionExecutor executor = new MongoCollectionExecutor(coll, MongoDBBase.DEFAULT_ASYNC_EXECUTOR);

                assertEquals(3, executor.groupBy("tags", Optional.class).filter(Optional::isPresent).count());
                assertEquals(3, executor.groupBy("tags", Optional.class).count());
                assertEquals(3, executor.groupBy(List.of("tags"), Optional.class).count());
                assertEquals(3, new MongoCollectionMapper<>(executor, Optional.class).distinct("tags").count());
                assertEquals(1, executor.groupBy(List.of("a.tags"), Optional.class).count());
            } finally {
                coll.drop();
            }
        }
    }

    // ---- Helpers and fixtures ----

    private interface TimeZoneLiveCheck {
        void run(MongoCollectionExecutor executor, AsyncMongoCollectionExecutor async, MongoCollectionMapper<TimeZone> mapper) throws Exception;
    }

    private static void withTimeZoneCollection(final TimeZoneLiveCheck check) throws Exception {
        try (MongoClient client = MongoLiveTestSupport.documentsClient()) {
            final MongoCollection<Document> coll = client.getDatabase("test").getCollection(collectionName("time_zone_row"));

            try {
                coll.insertMany(List.of(new Document("_id", "Europe/Paris").append("k", 1),
                        new Document("_id", "x2").append("a", new Document("tz", "Asia/Tokyo").append("b", "UTC")).append("k", 2),
                        new Document("_id", "x3").append("tz", "America/New_York")
                                .append("a", new Document("tz", "Europe/Berlin").append("b", "Asia/Tokyo"))
                                .append("k", 3)));

                final MongoCollectionExecutor executor = new MongoDB(client.getDatabase("test")).collectionExecutor(coll.getNamespace().getCollectionName());

                check.run(executor, executor.async(), new MongoCollectionMapper<>(executor, TimeZone.class));
            } finally {
                coll.drop();
            }
        }
    }

    private static List<String> zoneIds(final Collection<? extends TimeZone> zones) {
        final List<String> result = new ArrayList<>(zones.size());

        for (final TimeZone zone : zones) {
            result.add(zone == null ? null : zone.getID());
        }

        return result;
    }

    private static Set<String> zoneIdSet(final Collection<? extends TimeZone> zones) {
        return new HashSet<>(zoneIds(zones));
    }

    private static void assertZoneColumn(final Dataset dataset, final String... expectedIds) {
        assertEquals(List.of("a.tz"), dataset.columnNames());
        assertEquals(expectedIds.length, dataset.size());

        for (int i = 0; i < expectedIds.length; i++) {
            final Object cell = dataset.get(i, 0);
            assertInstanceOf(TimeZone.class, cell, String.valueOf(cell));
            assertEquals(expectedIds[i], ((TimeZone) cell).getID());
        }
    }

    private static Document newDocument() {
        return new Document("name", "document");
    }

    private static Map<String, Object> newMap() {
        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("name", "map");
        return map;
    }

    private static Account newBean() {
        final Account bean = new Account();
        bean.setName("bean");
        return bean;
    }

    private static void assertUntouched(final Map<String, Object> map) {
        assertFalse(map.containsKey("_id"), () -> "a converted Map must not receive the generated _id: " + map);
        assertEquals(Map.of("name", "map"), map);
    }

    private static void assertUntouched(final Account bean) {
        assertNull(bean.getId(), "a converted bean must not receive the generated _id");
    }

    private static void assertRejected(final Executable call) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, call);
        assertTrue(e.getMessage().contains("$set"), e.getMessage());
    }

    private static void assertFutureRejected(final ContinuableFuture<?> future) {
        final ExecutionException e = assertThrows(ExecutionException.class, future::get);
        final IllegalArgumentException cause = assertInstanceOf(IllegalArgumentException.class, e.getCause());
        assertTrue(cause.getMessage().contains("$set"), cause.getMessage());
    }

    private static Set<Document> toDocumentSet(final Stream<?> rows) {
        return toDocumentSet(rows.toList());
    }

    @SuppressWarnings("unchecked")
    private static Set<Document> toDocumentSet(final Collection<?> rows) {
        final Set<Document> result = new HashSet<>();

        for (final Object row : rows) {
            result.add(new Document((Map<String, Object>) row));
        }

        return result;
    }

    private static String collectionName(final String prefix) {
        return "abacus_da_" + prefix + "_" + UUID.randomUUID().toString().replace("-", "");
    }

    public static class Named {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class Identified {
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

    public static class Account {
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
}
