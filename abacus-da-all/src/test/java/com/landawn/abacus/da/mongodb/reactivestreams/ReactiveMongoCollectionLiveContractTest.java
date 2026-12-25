package com.landawn.abacus.da.mongodb.reactivestreams;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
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
import java.util.function.Supplier;

import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.Document;
import org.bson.codecs.configuration.CodecConfigurationException;
import org.bson.conversions.Bson;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Publisher;

import com.landawn.abacus.da.mongodb.MongoLiveTestSupport;
import com.landawn.abacus.util.Dataset;
import com.mongodb.bulk.BulkWriteResult;
import com.mongodb.client.MongoClient;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.FindOneAndReplaceOptions;
import com.mongodb.client.model.InsertOneModel;
import com.mongodb.client.model.ReplaceOptions;
import com.mongodb.client.model.Sorts;
import com.mongodb.client.model.Updates;
import com.mongodb.client.result.InsertManyResult;
import com.mongodb.client.result.InsertOneResult;
import com.mongodb.reactivestreams.client.MongoClients;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

/**
 * Live-server contract tests for reactive {@link MongoCollectionExecutor} and {@link MongoCollectionMapper}.
 * Skipped automatically via {@link MongoLiveTestSupport#documentsClient()} when no MongoDB instance with
 * {@code $documents} support is reachable on {@code localhost:27017}; every test creates and drops its own
 * uniquely named temporary collection or database.
 */
public class ReactiveMongoCollectionLiveContractTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final List<String> GROUP_FIELDS = List.of("a", "b");
    private static final Bson K1 = Filters.eq("k", 1);
    private static final Bson HAS_A = Filters.exists("a");

    // Client lifecycle & codec timing

    @Test
    @SuppressWarnings("deprecation")
    public void testClosedClientThrowsAtCallForCountsAndWritesButSignalsReadsOnSubscription() {
        requireLiveMongo();

        final com.mongodb.reactivestreams.client.MongoClient client = MongoClients.create(MongoLiveTestSupport.clientSettings());
        final MongoCollectionExecutor executor = new MongoDB(client.getDatabase(dbName())).collectionExecutor("c");
        client.close();

        assertThrows(IllegalStateException.class, () -> executor.exists(Filters.empty()));
        assertThrows(IllegalStateException.class, () -> executor.count());
        assertThrows(IllegalStateException.class, () -> executor.count(Filters.empty()));
        assertThrows(IllegalStateException.class, () -> executor.estimatedDocumentCount());
        assertThrows(IllegalStateException.class, () -> executor.insertOne(new Document("a", 1)));
        assertThrows(IllegalStateException.class, () -> executor.insertMany(List.of(new Document("a", 1))));
        assertThrows(IllegalStateException.class, () -> executor.updateOne(Filters.empty(), Updates.set("a", 1)));
        assertThrows(IllegalStateException.class, () -> executor.updateMany(Filters.empty(), List.of(Updates.set("a", 1))));
        assertThrows(IllegalStateException.class, () -> executor.replaceOne(Filters.empty(), new Document("a", 1)));
        assertThrows(IllegalStateException.class, () -> executor.deleteOne(Filters.empty()));
        assertThrows(IllegalStateException.class, () -> executor.deleteMany(Filters.empty()));
        assertThrows(IllegalStateException.class, () -> executor.bulkInsert(List.of(new Document("a", 1))));
        assertThrows(IllegalStateException.class, () -> executor.bulkWrite(List.of(new InsertOneModel<>(new Document("a", 1)))));
        assertThrows(IllegalStateException.class, () -> executor.findOneAndUpdate(Filters.empty(), Updates.set("a", 1)));
        assertThrows(IllegalStateException.class, () -> executor.findOneAndReplace(Filters.empty(), new Document("a", 1)));
        assertThrows(IllegalStateException.class, () -> executor.findOneAndDelete(Filters.empty()));

        signalled(IllegalStateException.class, () -> executor.get(new ObjectId()));
        signalled(IllegalStateException.class, () -> executor.findFirst(Filters.empty()));
        signalled(IllegalStateException.class, () -> executor.list(Filters.empty()));
        signalled(IllegalStateException.class, () -> executor.query(Filters.empty()));
        signalled(IllegalStateException.class, () -> executor.queryForInt("a", Filters.empty()));
        signalled(IllegalStateException.class, () -> executor.distinct("a", Integer.class));
        signalled(IllegalStateException.class, () -> executor.aggregate(List.of()));
        signalled(IllegalStateException.class, () -> executor.groupBy("a"));
        signalled(IllegalStateException.class, () -> executor.groupByAndCount(List.of("a", "b")));
        signalled(IllegalStateException.class, () -> executor.mapReduce("function() { emit(1, 1); }", "function(k, v) { return 1; }"));
        signalled(IllegalStateException.class, () -> executor.watch());
    }

    @Test
    public void testCodecFailureTimingOnCollectionWithoutFrameworkRegistry() {
        requireLiveMongo();

        final String dbName = dbName();

        try (com.mongodb.reactivestreams.client.MongoClient client = MongoClients.create(MongoLiveTestSupport.clientSettings())) {
            try {
                final MongoDB mongoDB = new MongoDB(client.getDatabase(dbName));
                final MongoCollectionExecutor executor = mongoDB.collectionExecutor(client.getDatabase(dbName).getCollection("c"));
                final UncodecableItem noCodec = new UncodecableItem();

                assertThrows(CodecConfigurationException.class, () -> executor.count(Filters.eq("item", noCodec)));
                assertThrows(CodecConfigurationException.class, () -> executor.updateOne(Filters.empty(), Updates.set("item", noCodec)));

                signalled(CodecConfigurationException.class, () -> executor.count(new Document("item", noCodec)));
                signalled(CodecConfigurationException.class, () -> executor.list(Filters.eq("item", noCodec)));
                signalled(CodecConfigurationException.class, () -> executor.insertOne(new UncodecableHolder()));
                signalled(CodecConfigurationException.class, () -> executor.updateOne(Filters.empty(), new UncodecableHolder()));
            } finally {
                Mono.from(client.getDatabase(dbName).drop()).block(TIMEOUT);
            }
        }
    }

    @Test
    public void testCodecFailureDocumentValueIsSignalledThroughPublisher() {
        try (MongoClient syncClient = MongoLiveTestSupport.documentsClient();
             com.mongodb.reactivestreams.client.MongoClient client = MongoClients.create(MongoLiveTestSupport.clientSettings())) {
            final String name = collectionName("codec_timing");
            final MongoCollectionExecutor ex = new MongoDB(client.getDatabase("test")).collectionExecutor(name);
            final UUID uuid = UUID.randomUUID();

            try {
                assertThrows(CodecConfigurationException.class, () -> ex.count(new Document("u", uuid)).block(TIMEOUT));
                assertThrows(CodecConfigurationException.class, () -> ex.insertOne(new Document("u", uuid)).block(TIMEOUT));
                assertThrows(CodecConfigurationException.class, () -> ex.updateOne(Filters.eq("a", 1), new Document("u", uuid)).block(TIMEOUT));
                assertThrows(CodecConfigurationException.class, () -> ex.bulkInsert(List.of(new Document("u", uuid))).block(TIMEOUT));
                assertThrows(CodecConfigurationException.class, () -> ex.list(new Document("u", uuid)).collectList().block(TIMEOUT));
            } finally {
                syncClient.getDatabase("test").getCollection(name).drop();
            }
        }
    }

    // Row mapping & container reads

    @Test
    public void testBsonDocumentRowTypeOnEveryReactiveConversionPath() {
        requireLiveMongo();

        final String dbName = dbName();

        try (com.mongodb.reactivestreams.client.MongoClient client = MongoClients.create(MongoLiveTestSupport.clientSettings())) {
            try {
                final MongoCollectionExecutor executor = new MongoDB(client.getDatabase(dbName)).collectionExecutor("c");
                final ObjectId id = new ObjectId();
                executor.insertOne(new Document("_id", id).append("a", 1).append("b", new Document("c", "x"))).block(TIMEOUT);

                final BsonDocument listed = executor.list(Filters.empty(), BsonDocument.class).blockFirst(TIMEOUT);
                assertNotNull(listed);
                assertEquals(id, listed.getObjectId("_id").getValue());
                assertEquals(new BsonInt32(1), listed.get("a"));
                assertEquals("x", listed.getDocument("b").getString("c").getValue());

                assertEquals(listed, executor.findFirst(Filters.eq("a", 1), BsonDocument.class).block(TIMEOUT));
                assertEquals(listed, executor.get(id, BsonDocument.class).block(TIMEOUT));
                assertEquals(List.of(listed),
                        executor.aggregate(List.of(new Document("$match", new Document("a", 1))), BsonDocument.class).collectList().block(TIMEOUT));
                assertEquals(new BsonDocument("a", new BsonInt32(1)), executor.groupBy("a", BsonDocument.class).blockFirst(TIMEOUT));
                assertEquals(new BsonDocument("count", new BsonInt32(1)).append("a", new BsonInt32(1)),
                        executor.groupByAndCount("a", BsonDocument.class).blockFirst(TIMEOUT));
                assertEquals(listed, executor.findOneAndUpdate(Filters.eq("a", 1), Updates.set("d", 2), BsonDocument.class).block(TIMEOUT));
            } finally {
                Mono.from(client.getDatabase(dbName).drop()).block(TIMEOUT);
            }
        }
    }

    @Test
    public void testListIntoObjectArrayOrCollectionIsPositional() {
        requireLiveMongo();

        final String dbName = dbName();

        try (com.mongodb.reactivestreams.client.MongoClient client = MongoClients.create(MongoLiveTestSupport.clientSettings())) {
            try {
                final MongoCollectionExecutor executor = new MongoDB(client.getDatabase(dbName)).collectionExecutor("c");
                executor.insertOne(new Document("_id", 7).append("a", 1)).block(TIMEOUT);

                assertArrayEquals(new Object[] { 7, 1 }, executor.list(List.of("a"), Filters.empty(), Object[].class).blockFirst(TIMEOUT));
                assertEquals(List.of(7, 1), executor.list(List.of("a"), Filters.empty(), List.class).blockFirst(TIMEOUT));
                assertEquals(List.of(7, 1), executor.list(new Document("a", 1), Filters.empty(), null, List.class).blockFirst(TIMEOUT));
            } finally {
                Mono.from(client.getDatabase(dbName).drop()).block(TIMEOUT);
            }
        }
    }

    // TimeZone single-value row type

    @Test
    public void testTimeZoneRowTypeMissingSelectedFieldEmitsNothingNotId() {
        withTimeZoneLiveCollection((executor, mapper) -> {
            assertNull(executor.findFirst(List.of("tz"), K1, TimeZone.class).block(TIMEOUT));
            assertNull(mapper.findFirst(List.of("tz"), K1).block(TIMEOUT));
            assertNull(executor.findFirst(List.of("tz"), K1, SimpleTimeZone.class).block(TIMEOUT));
            assertEquals(List.of(), executor.list(List.of("tz"), K1, TimeZone.class).collectList().block(TIMEOUT));
            assertEquals(List.of(), mapper.list(List.of("tz"), K1).collectList().block(TIMEOUT));
            assertEquals(Set.of("America/New_York"), idSet(executor.list(List.of("tz"), new Document(), TimeZone.class).collectList().block(TIMEOUT)));
            assertEquals(Set.of("America/New_York"), idSet(mapper.list(List.of("tz"), new Document()).collectList().block(TIMEOUT)));

            assertThrows(IllegalArgumentException.class, () -> executor.findFirst(List.of("tz"), Filters.eq("k", 3), SimpleTimeZone.class).block(TIMEOUT));
        });
    }

    @Test
    public void testTimeZoneRowTypeDottedSelectedFieldIsZone() {
        withTimeZoneLiveCollection((executor, mapper) -> {
            final Set<String> nested = Set.of("Asia/Tokyo", "Europe/Berlin");

            assertEquals(nested, idSet(executor.list(List.of("a.tz"), HAS_A, TimeZone.class).collectList().block(TIMEOUT)));
            assertEquals(nested, idSet(mapper.list(List.of("a.tz"), HAS_A).collectList().block(TIMEOUT)));
        });
    }

    @Test
    public void testTimeZoneRowTypeDottedGroupKeyAndDistinctFieldAreZones() {
        withTimeZoneLiveCollection((executor, mapper) -> {
            final Set<String> nested = Set.of("Asia/Tokyo", "Europe/Berlin");

            assertEquals(nested, idSet(executor.groupBy("a.tz", TimeZone.class).collectList().block(TIMEOUT)));
            assertEquals(nested, idSet(executor.groupBy(List.of("a.tz"), TimeZone.class).collectList().block(TIMEOUT)));
            assertEquals(nested, idSet(mapper.groupBy("a.tz").collectList().block(TIMEOUT)));
            assertEquals(nested, idSet(mapper.groupBy(List.of("a.tz")).collectList().block(TIMEOUT)));

            assertEquals(Set.of("UTC", "Asia/Tokyo"), idSet(mapper.distinct("a.b").collectList().block(TIMEOUT)));
            assertEquals(Set.of("UTC", "Asia/Tokyo"), idSet(executor.distinct("a.b", TimeZone.class).collectList().block(TIMEOUT)));
        });
    }

    @Test
    public void testTimeZoneRowTypeDatasetColumnOfDottedFieldHoldsTimeZones() {
        withTimeZoneLiveCollection((executor, mapper) -> {
            final Bson byId = Sorts.ascending("_id");

            assertZoneColumn(executor.query(List.of("a.tz"), HAS_A, byId, TimeZone.class).block(TIMEOUT), "Asia/Tokyo", "Europe/Berlin");
            assertZoneColumn(mapper.query(List.of("a.tz"), HAS_A, byId).block(TIMEOUT), "Asia/Tokyo", "Europe/Berlin");
            assertZoneColumn(executor.query(List.of("a.tz"), Filters.eq("k", 2), TimeZone.class).block(TIMEOUT), "Asia/Tokyo");
        });
    }

    // Generated _id write-back on insertOne / insertMany / bulkInsert

    @Test
    public void testExecutorStampsDocumentsBeforeSubscriptionAndLeavesMapsAndBeansUntouched() {
        try (MongoClient syncClient = MongoLiveTestSupport.documentsClient();
             com.mongodb.reactivestreams.client.MongoClient reactiveClient = MongoClients.create(MongoLiveTestSupport.clientSettings())) {
            final String name = collectionName("generated_id_write_back");
            final com.mongodb.client.MongoCollection<Document> syncColl = syncClient.getDatabase("test").getCollection(name);

            try {
                final MongoCollectionExecutor executor = new MongoCollectionExecutor(reactiveClient.getDatabase("test").getCollection(name));

                Document doc = newDocument();
                Map<String, Object> map = newMap();
                Account bean = newBean();

                final Mono<InsertOneResult> one = executor.insertOne(doc);
                final Object idBeforeSubscription = doc.get("_id");
                assertNotNull(idBeforeSubscription, "the driver stamps the generated _id when the publisher is built, before subscription");
                assertEquals(ObjectId.class, idBeforeSubscription.getClass());
                assertEquals(idBeforeSubscription, one.block(TIMEOUT).getInsertedId().asObjectId().getValue());
                executor.insertOne(map).block(TIMEOUT);
                assertUntouched(map);
                executor.insertOne(bean).block(TIMEOUT);
                assertUntouched(bean);

                doc = newDocument();
                map = newMap();
                bean = newBean();
                final Mono<InsertManyResult> many = executor.insertMany(List.of(doc, map, bean));
                final Object manyIdBeforeSubscription = doc.get("_id");
                assertNotNull(manyIdBeforeSubscription);
                assertEquals(manyIdBeforeSubscription, many.block(TIMEOUT).getInsertedIds().get(0).asObjectId().getValue());
                assertUntouched(map);
                assertUntouched(bean);

                doc = newDocument();
                map = newMap();
                bean = newBean();
                final Mono<BulkWriteResult> bulk = executor.bulkInsert(List.of(doc, map, bean));
                final Object bulkIdBeforeSubscription = doc.get("_id");
                assertNotNull(bulkIdBeforeSubscription);
                assertEquals(bulkIdBeforeSubscription, bulk.block(TIMEOUT).getInserts().get(0).getId().asObjectId().getValue());
                assertUntouched(map);
                assertUntouched(bean);

                assertEquals(9, syncColl.countDocuments());
            } finally {
                syncColl.drop();
            }
        }
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    @Test
    public void testMapperStampsDocumentsBeforeSubscriptionAndLeavesMapsAndBeansUntouched() {
        try (MongoClient syncClient = MongoLiveTestSupport.documentsClient();
             com.mongodb.reactivestreams.client.MongoClient reactiveClient = MongoClients.create(MongoLiveTestSupport.clientSettings())) {
            final String name = collectionName("generated_id_write_back");
            final com.mongodb.client.MongoCollection<Document> syncColl = syncClient.getDatabase("test").getCollection(name);

            try {
                final MongoCollectionExecutor executor = new MongoCollectionExecutor(reactiveClient.getDatabase("test").getCollection(name));
                final MongoCollectionMapper<Document> documentMapper = new MongoCollectionMapper<>(executor, Document.class);
                final MongoCollectionMapper<Map> mapMapper = new MongoCollectionMapper<>(executor, Map.class);
                final MongoCollectionMapper<Account> beanMapper = new MongoCollectionMapper<>(executor, Account.class);

                Document doc = newDocument();
                Map<String, Object> map = newMap();
                Account bean = newBean();
                final Mono<InsertOneResult> one = documentMapper.insertOne(doc);
                final Object idBeforeSubscription = doc.get("_id");
                assertNotNull(idBeforeSubscription);
                assertEquals(idBeforeSubscription, one.block(TIMEOUT).getInsertedId().asObjectId().getValue());
                mapMapper.insertOne(map).block(TIMEOUT);
                assertUntouched(map);
                beanMapper.insertOne(bean).block(TIMEOUT);
                assertUntouched(bean);

                doc = newDocument();
                map = newMap();
                bean = newBean();
                final Mono<InsertManyResult> many = documentMapper.insertMany(List.of(doc));
                assertNotNull(doc.get("_id"));
                assertEquals(doc.get("_id"), many.block(TIMEOUT).getInsertedIds().get(0).asObjectId().getValue());
                mapMapper.insertMany(List.of(map)).block(TIMEOUT);
                assertUntouched(map);
                beanMapper.insertMany(List.of(bean)).block(TIMEOUT);
                assertUntouched(bean);

                doc = newDocument();
                map = newMap();
                bean = newBean();
                final Mono<BulkWriteResult> bulk = documentMapper.bulkInsert(List.of(doc));
                assertNotNull(doc.get("_id"));
                assertEquals(doc.get("_id"), bulk.block(TIMEOUT).getInserts().get(0).getId().asObjectId().getValue());
                mapMapper.bulkInsert(List.of(map)).block(TIMEOUT);
                assertUntouched(map);
                beanMapper.bulkInsert(List.of(bean)).block(TIMEOUT);
                assertUntouched(bean);

                assertEquals(9, syncColl.countDocuments());
            } finally {
                syncColl.drop();
            }
        }
    }

    // Top-level operator names on replaceOne / findOneAndReplace

    @SuppressWarnings({ "rawtypes", "unchecked" })
    @Test
    public void testTopLevelOperatorNamesAreSignalledThroughPublisherAndNestedOnesAccepted() {
        try (MongoClient syncClient = MongoLiveTestSupport.documentsClient();
             com.mongodb.reactivestreams.client.MongoClient reactiveClient = MongoClients.create(MongoLiveTestSupport.clientSettings())) {
            final String name = collectionName("operator_replacement");
            final com.mongodb.client.MongoCollection<Document> syncColl = syncClient.getDatabase("test").getCollection(name);

            try {
                final ObjectId oid = new ObjectId();
                final Document stored = new Document("_id", oid).append("a", 1);
                syncColl.insertOne(stored);

                final MongoCollectionExecutor executor = new MongoCollectionExecutor(reactiveClient.getDatabase("test").getCollection(name));
                final MongoCollectionMapper<Document> documentMapper = new MongoCollectionMapper<>(executor, Document.class);
                final MongoCollectionMapper<Map> mapMapper = new MongoCollectionMapper<>(executor, Map.class);
                final Bson filter = Filters.eq("_id", oid);

                final Document operatorDocument = new Document("$set", new Document("a", 2));
                final Map<String, Object> operatorMap = new LinkedHashMap<>();
                operatorMap.put("$set", 1);

                for (final Object replacement : List.of(operatorDocument, operatorMap)) {
                    assertSignalsReplacementRejection(executor.replaceOne(oid.toHexString(), replacement));
                    assertSignalsReplacementRejection(executor.replaceOne(oid, replacement));
                    assertSignalsReplacementRejection(executor.replaceOne(filter, replacement));
                    assertSignalsReplacementRejection(executor.replaceOne(filter, replacement, new ReplaceOptions()));
                    assertSignalsReplacementRejection(executor.findOneAndReplace(filter, replacement));
                    assertSignalsReplacementRejection(executor.findOneAndReplace(filter, replacement, Map.class));
                    assertSignalsReplacementRejection(executor.findOneAndReplace(filter, replacement, new FindOneAndReplaceOptions()));
                    assertSignalsReplacementRejection(executor.findOneAndReplace(filter, replacement, new FindOneAndReplaceOptions(), Document.class));
                }

                assertSignalsReplacementRejection(documentMapper.replaceOne(oid.toHexString(), operatorDocument));
                assertSignalsReplacementRejection(documentMapper.replaceOne(oid, operatorDocument));
                assertSignalsReplacementRejection(documentMapper.replaceOne(filter, operatorDocument));
                assertSignalsReplacementRejection(documentMapper.replaceOne(filter, operatorDocument, new ReplaceOptions()));
                assertSignalsReplacementRejection(documentMapper.findOneAndReplace(filter, operatorDocument));
                assertSignalsReplacementRejection(documentMapper.findOneAndReplace(filter, operatorDocument, new FindOneAndReplaceOptions()));
                assertSignalsReplacementRejection(mapMapper.replaceOne(filter, operatorMap));
                assertSignalsReplacementRejection(mapMapper.findOneAndReplace(filter, operatorMap));

                assertEquals(stored, syncColl.find(filter).first());

                assertEquals(1, executor.replaceOne(filter, new Document("a", new Document("$set", 1))).block(TIMEOUT).getMatchedCount());
                assertEquals(new Document("_id", oid).append("a", new Document("$set", 1)), syncColl.find(filter).first());

                final Map<String, Object> nestedMap = new LinkedHashMap<>();
                nestedMap.put("a", Map.of("$set", 2));
                assertEquals(1, executor.replaceOne(filter, nestedMap).block(TIMEOUT).getMatchedCount());
                assertEquals(new Document("_id", oid).append("a", new Document("$set", 2)), syncColl.find(filter).first());
            } finally {
                syncColl.drop();
            }
        }
    }

    // Distinct null & group null-key contracts

    @Test
    public void testReactiveDistinctDropsBsonNullServerReports() {
        try (MongoClient syncClient = MongoLiveTestSupport.documentsClient();
             com.mongodb.reactivestreams.client.MongoClient reactiveClient = MongoClients.create(MongoLiveTestSupport.clientSettings())) {
            final String name = collectionName("distinct_null");
            final com.mongodb.client.MongoCollection<Document> syncColl = syncClient.getDatabase("test").getCollection(name);

            try {
                syncColl.insertMany(List.of(new Document("v", "a"), new Document("v", null), new Document("v", "b"), new Document("w", 1)));

                final List<String> raw = syncColl.distinct("v", String.class).into(new ArrayList<>());
                assertTrue(raw.contains(null), String.valueOf(raw));
                assertEquals(3, raw.size());

                final MongoCollectionExecutor executor = new MongoCollectionExecutor(reactiveClient.getDatabase("test").getCollection(name));

                final List<String> values = executor.distinct("v", String.class).collectList().block(TIMEOUT);
                assertEquals(Set.of("a", "b"), new HashSet<>(values));
                assertEquals(2, values.size());
                assertFalse(values.contains(null));

                assertEquals(List.of("b"), executor.distinct("v", Filters.ne("v", "a"), String.class).collectList().block(TIMEOUT));
                assertEquals(List.of(), executor.distinct("v", Filters.eq("v", null), String.class).collectList().block(TIMEOUT));
            } finally {
                syncColl.drop();
            }
        }
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testMissingAndNullGroupFieldsFormOneGroupWithNullInKey() {
        try (MongoClient syncClient = MongoLiveTestSupport.documentsClient();
             com.mongodb.reactivestreams.client.MongoClient reactiveClient = MongoClients.create(MongoLiveTestSupport.clientSettings())) {
            final String name = collectionName("group_null_key");
            final com.mongodb.client.MongoCollection<Document> syncColl = syncClient.getDatabase("test").getCollection(name);

            try {
                syncColl.insertMany(List.of(new Document("a", 1).append("b", 2), new Document("a", 1), new Document("a", 1).append("b", null),
                        new Document("a", 2).append("b", 2)));

                final MongoCollectionExecutor executor = new MongoCollectionExecutor(reactiveClient.getDatabase("test").getCollection(name));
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

                assertEquals(documentGroups, toSet(executor.groupBy(GROUP_FIELDS)));
                assertEquals(documentCounts, toSet(executor.groupByAndCount(GROUP_FIELDS)));
                assertEquals(mapGroups, toSet(executor.groupBy(GROUP_FIELDS, Map.class)));
                assertEquals(mapCounts, toSet(executor.groupByAndCount(GROUP_FIELDS, Map.class)));

                assertEquals(mapGroups, toSet(mapMapper.groupBy(GROUP_FIELDS)));
                assertEquals(mapCounts, toSet(mapMapper.groupByAndCount(GROUP_FIELDS)));
                assertEquals(documentGroups, toSet(documentMapper.groupBy(GROUP_FIELDS)));
                assertEquals(documentCounts, toSet(documentMapper.groupByAndCount(GROUP_FIELDS)));

                final List<Document> nullKeyRows = executor.groupByAndCount(GROUP_FIELDS, Map.class)
                        .map(row -> new Document(row))
                        .filter(row -> !Integer.valueOf(2).equals(row.get("b")))
                        .collectList()
                        .block(TIMEOUT);
                assertEquals(1, nullKeyRows.size());
                assertTrue(nullKeyRows.get(0).containsKey("b"));
                assertNull(nullKeyRows.get(0).get("b"));
                assertEquals(2, nullKeyRows.get(0).get("count"));
            } finally {
                syncColl.drop();
            }
        }
    }

    @Test
    public void testNestedGroupFieldsAppearAsNestedDocumentsWithNullLeaves() {
        try (MongoClient syncClient = MongoLiveTestSupport.documentsClient();
             com.mongodb.reactivestreams.client.MongoClient reactiveClient = MongoClients.create(MongoLiveTestSupport.clientSettings())) {
            final String name = collectionName("group_null_key");
            final com.mongodb.client.MongoCollection<Document> syncColl = syncClient.getDatabase("test").getCollection(name);

            try {
                syncColl.insertMany(List.of(new Document("a", 1).append("n", new Document("m", 2)), new Document("a", 1),
                        new Document("a", 1).append("n", new Document("m", null)), new Document("a", 1).append("n", null)));

                final MongoCollectionExecutor executor = new MongoCollectionExecutor(reactiveClient.getDatabase("test").getCollection(name));
                final List<String> fields = List.of("a", "n.m");

                final Document key2 = new Document("a", 1).append("n", new Document("m", 2));
                final Document keyNull = new Document("a", 1).append("n", new Document("m", null));

                assertEquals(Set.of(new Document("_id", key2), new Document("_id", keyNull)), toSet(executor.groupBy(fields)));
                assertEquals(Set.of(new Document("_id", key2).append("count", 1), new Document("_id", keyNull).append("count", 3)),
                        toSet(executor.groupByAndCount(fields)));
                assertEquals(Set.of(key2, keyNull), toSet(executor.groupBy(fields, Map.class)));
                assertEquals(Set.of(new Document(key2).append("count", 1), new Document(keyNull).append("count", 3)),
                        toSet(executor.groupByAndCount(fields, Map.class)));
            } finally {
                syncColl.drop();
            }
        }
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testArrayKeysHoldingNullAreKeptWhenNullGroupIsDropped() {
        try (MongoClient syncClient = MongoLiveTestSupport.documentsClient();
             com.mongodb.reactivestreams.client.MongoClient reactiveClient = MongoClients.create(MongoLiveTestSupport.clientSettings())) {
            final String name = collectionName("group_null_key");
            final com.mongodb.client.MongoCollection<Document> syncColl = syncClient.getDatabase("test").getCollection(name);

            try {
                syncColl.insertMany(List.of(new Document("tags", Arrays.asList(1, null)), new Document("tags", Arrays.asList((Object) null)),
                        new Document("tags", null), new Document("other", 1), new Document("tags", List.of(2)),
                        new Document("a", new Document("tags", Arrays.asList(1, null))), new Document("a", new Document("tags", null))));

                final MongoCollectionExecutor executor = new MongoCollectionExecutor(reactiveClient.getDatabase("test").getCollection(name));
                final MongoCollectionMapper<Optional> optionalMapper = new MongoCollectionMapper<>(executor, Optional.class);

                assertEquals(3L, executor.groupBy("tags", Optional.class).filter(Optional::isPresent).count().block(TIMEOUT));
                assertEquals(3L, executor.groupBy("tags", Optional.class).count().block(TIMEOUT));
                assertEquals(3L, executor.groupBy(List.of("tags"), Optional.class).count().block(TIMEOUT));
                assertEquals(3L, optionalMapper.distinct("tags").count().block(TIMEOUT));
                assertEquals(3L, optionalMapper.groupBy("tags").count().block(TIMEOUT));
                assertEquals(1L, executor.groupBy(List.of("a.tags"), Optional.class).count().block(TIMEOUT));
            } finally {
                syncColl.drop();
            }
        }
    }

    // Helpers & fixture types

    private interface LiveCheck {
        void run(MongoCollectionExecutor executor, MongoCollectionMapper<TimeZone> mapper);
    }

    private static void withTimeZoneLiveCollection(final LiveCheck check) {
        try (MongoClient syncClient = MongoLiveTestSupport.documentsClient();
             com.mongodb.reactivestreams.client.MongoClient reactiveClient = MongoClients.create(MongoLiveTestSupport.clientSettings())) {
            final String name = collectionName("time_zone_row");
            final com.mongodb.client.MongoCollection<Document> syncColl = syncClient.getDatabase("test").getCollection(name);

            try {
                syncColl.insertMany(List.of(new Document("_id", "Europe/Paris").append("k", 1),
                        new Document("_id", "x2").append("a", new Document("tz", "Asia/Tokyo").append("b", "UTC")).append("k", 2),
                        new Document("_id", "x3").append("tz", "America/New_York")
                                .append("a", new Document("tz", "Europe/Berlin").append("b", "Asia/Tokyo"))
                                .append("k", 3)));

                final MongoCollectionExecutor executor = new MongoDB(reactiveClient.getDatabase("test")).collectionExecutor(name);
                check.run(executor, new MongoCollectionMapper<>(executor, TimeZone.class));
            } finally {
                syncColl.drop();
            }
        }
    }

    private static void requireLiveMongo() {
        MongoLiveTestSupport.documentsClient().close();
    }

    private static <T extends Throwable> T signalled(final Class<T> type, final Supplier<? extends Publisher<?>> call) {
        final Publisher<?> publisher = call.get();
        return assertThrows(type, () -> Flux.from(publisher).collectList().block(TIMEOUT));
    }

    private static void assertSignalsReplacementRejection(final Mono<?> mono) {
        StepVerifier.create(mono).expectErrorSatisfies(e -> {
            assertInstanceOf(IllegalArgumentException.class, e);
            assertTrue(e.getMessage().contains("$set"), e.getMessage());
        }).verify(TIMEOUT);

        final IllegalArgumentException blocked = assertThrows(IllegalArgumentException.class, () -> mono.block(TIMEOUT));
        assertTrue(blocked.getMessage().contains("$set"), blocked.getMessage());
    }

    private static Set<String> idSet(final Collection<? extends TimeZone> zones) {
        final Set<String> result = new HashSet<>();

        for (final TimeZone zone : zones) {
            result.add(zone.getID());
        }

        return result;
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

    private static Set<Document> toSet(final Flux<?> rows) {
        return toSet(rows.collectList().block(TIMEOUT));
    }

    @SuppressWarnings("unchecked")
    private static Set<Document> toSet(final Collection<?> rows) {
        final Set<Document> result = new HashSet<>();

        for (final Object row : rows) {
            result.add(new Document((Map<String, Object>) row));
        }

        return result;
    }

    private static String dbName() {
        return "abacus_da_reactive_live_" + UUID.randomUUID().toString().replace("-", "");
    }

    private static String collectionName(final String prefix) {
        return "abacus_da_reactive_" + prefix + "_" + UUID.randomUUID().toString().replace("-", "");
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

    public static class UncodecableItem {
        private String x = "v";

        public String getX() {
            return x;
        }

        public void setX(final String x) {
            this.x = x;
        }
    }

    public static class UncodecableHolder {
        private String name = "n";
        private String[] tags = { "a", "b" };

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public String[] getTags() {
            return tags;
        }

        public void setTags(final String[] tags) {
            this.tags = tags;
        }
    }
}
