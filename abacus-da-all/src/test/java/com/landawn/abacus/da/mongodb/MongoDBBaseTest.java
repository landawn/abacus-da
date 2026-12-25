/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;
import java.util.TreeMap;

import org.bson.BSONObject;
import org.bson.Document;
import org.bson.codecs.Codec;
import org.bson.codecs.DecoderContext;
import org.bson.conversions.Bson;
import org.bson.json.JsonReader;
import org.bson.types.Binary;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.IntFunctions;
import com.mongodb.BasicDBObject;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.MongoIterable;

/**
 * Core tests for {@link MongoDBBase} utilities, argument validation, group-field/projection helpers,
 * and {@link MongoCollectionSupport} contracts.
 */
class MongoDBBaseTest {

    // ---- objectIdToFilter ----

    @Test
    void objectIdToFilterWithValidAndInvalidArguments() {
        final ObjectId objectId = new ObjectId();
        final Bson fromObjectId = MongoDBBase.objectIdToFilter(objectId);
        assertNotNull(fromObjectId);
        assertEquals(objectId, ((Document) fromObjectId).get("_id"));

        final Bson fromHex = MongoDBBase.objectIdToFilter(MongoDBBaseTestFixtures.SAMPLE_OID_HEX);
        assertNotNull(fromHex);
        assertInstanceOf(ObjectId.class, ((Document) fromHex).get("_id"));
        assertEquals(new ObjectId(MongoDBBaseTestFixtures.SAMPLE_OID_HEX), ((Document) fromHex).get("_id"));

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.objectIdToFilter((ObjectId) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.objectIdToFilter((String) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.objectIdToFilter("")),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.objectIdToFilter("not-an-objectid")));
    }

    // ---- toMap ----

    @Test
    void toMapWithDefaultAndCustomSuppliers() {
        final Document doc = new Document("name", "test").append("value", 123);
        final Map<String, Object> defaultMap = MongoDBBase.toMap(doc);
        assertEquals("test", defaultMap.get("name"));
        assertEquals(123, defaultMap.get("value"));

        final Map<String, Object> hashMap = MongoDBBase.toMap(new Document("name", "test"), HashMap::new);
        assertInstanceOf(HashMap.class, hashMap);
        assertEquals("test", hashMap.get("name"));

        final Map<String, Object> linked = MongoDBBase.toMap(new Document("first", 1).append("second", 2), IntFunctions.ofMap(LinkedHashMap.class));
        assertInstanceOf(LinkedHashMap.class, linked);
        assertEquals(2, linked.size());

        final Map<String, Object> tree = MongoDBBase.toMap(new Document("b", 1).append("a", 2), IntFunctions.ofMap(TreeMap.class));
        assertInstanceOf(TreeMap.class, tree);
        assertEquals(2, tree.size());
        assertEquals(1, tree.get("b"));

        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toMap(new Document(), null));
    }

    // ---- Group field path & embedded _id projection helpers ----

    @Test
    void appendGroupFieldMapsMissingFieldsToNullKeyAndRejectsConflictingPrefixes() {
        final Document groupFields = new Document();
        MongoDBBase.appendGroupField(groupFields, "a");
        MongoDBBase.appendGroupField(groupFields, "n.m");
        MongoDBBase.appendGroupField(groupFields, "n.k");
        MongoDBBase.appendGroupField(groupFields, "n.m");

        assertAll(
                () -> assertEquals(new Document("a", new Document("$ifNull", Arrays.asList("$a", null))).append("n",
                        new Document("m", new Document("$ifNull", Arrays.asList("$n.m", null))).append("k",
                                new Document("$ifNull", Arrays.asList("$n.k", null)))),
                        groupFields),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.appendGroupField(groupFields, "n")),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.appendGroupField(groupFields, "a.b")),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.appendGroupField(groupFields, "n.m.x")));

        final Document withScalarPrefix = new Document("a", "scalar");
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.appendGroupField(withScalarPrefix, "a.b"));

        final Document withNonListIfNull = new Document("a", new Document("$ifNull", "not-a-list"));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.appendGroupField(withNonListIfNull, "a"));

        final Document withMultiKeyDoc = new Document("a", new Document("x", 1).append("y", 2));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.appendGroupField(withMultiKeyDoc, "a"));
    }

    @Test
    void rebuildEmbeddedIdProjectionRejectsExplicitNullPrefixConflict() {
        final Document project = new Document("_id.a", null).append("_id.a.b", "$y");
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.rebuildEmbeddedIdProjection(project));
    }

    @Test
    void checkGroupFieldNotCountColumnAllowsNullAndDocumentAndRejectsCountForNonDocument() {
        assertDoesNotThrow(() -> MongoDBBase.checkGroupFieldNotCountColumn(null, Map.class));
        assertDoesNotThrow(() -> MongoDBBase.checkGroupFieldNotCountColumn("count", Document.class));
        assertDoesNotThrow(() -> MongoDBBase.checkGroupFieldNotCountColumn("count.sub", Document.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.checkGroupFieldNotCountColumn("count", Map.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.checkGroupFieldNotCountColumn("count.sub", Map.class));
    }

    @Test
    @SuppressWarnings("deprecation")
    void registerIdPropertyRejectsGetterOnlyAndSetterOnlyProperties() {
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.registerIdProperty(GetterOnlyIdBean.class, "id"));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.registerIdProperty(SetterOnlyIdBean.class, "id"));
    }

    @Test
    void groupFieldPathNonLeadingDollarIsAccepted() {
        for (final String path : List.of("price$", "a$", "a.b$c", "a$b.c$")) {
            assertDoesNotThrow(() -> MongoDBBase.checkGroupFieldPath(path), path);
        }

        final Document groupFields = new Document();
        MongoDBBase.appendGroupField(groupFields, "price$");
        MongoDBBase.appendGroupField(groupFields, "a.b$c");

        final Document project = MongoDBBase.rebuildEmbeddedIdProjection(new Document("_id.a$", "$x"));

        assertAll(() -> assertEquals(new Document("$ifNull", Arrays.asList("$price$", null)), groupFields.get("price$")),
                () -> assertEquals(new Document("b$c", new Document("$ifNull", Arrays.asList("$a.b$c", null))), groupFields.get("a")),
                () -> assertEquals(new Document("$mergeObjects", List.of(new Document("a$", "$x"))), project.get("_id")));
    }

    @Test
    void rebuildEmbeddedIdProjectionSkipsNullKeysAndRejectsDollarSegments() {
        final Document project = new Document("_id.a", "$x");
        project.put(null, 1);

        final Document rebuilt = MongoDBBase.rebuildEmbeddedIdProjection(project);

        assertAll(() -> assertEquals(new Document("$mergeObjects", List.of(new Document("a", "$x"))), rebuilt.get("_id")),
                () -> assertEquals(1, rebuilt.get(null)), () -> assertFalse(rebuilt.containsKey("_id.a")));

        for (final String key : List.of("_id.$a", "_id.a.$b", "_id.$")) {
            final Document invalid = new Document("_id", 0).append(key, "$x");
            final Document original = new Document(invalid);

            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.rebuildEmbeddedIdProjection(invalid), key);
            assertEquals(original, invalid, key);
        }
    }

    // ---- checkResultClass & null argument validation ----

    @Test
    void checkResultClassAcceptsBeansAndMapsAndRejectsScalarsAndPrimitives() {
        MongoDBBase.checkResultClass(Document.class);
        MongoDBBase.checkResultClass(Map.class);
        MongoDBBase.checkResultClass(TestEntity.class);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.checkResultClass(int.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.checkResultClass(String.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.checkResultClass(Date.class));

        try (JsonReader reader = new JsonReader("{\"name\":\"Alice\"}")) {
            final Codec<TestEntity> codec = new MongoDBBase.GeneralCodecRegistry().get(TestEntity.class);
            final TestEntity decoded = codec.decode(reader, DecoderContext.builder().build());
            assertEquals("Alice", decoded.getName());
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void nullRequiredArgumentsAreIllegalArgumentsAndDocumentedNullsAreAccepted() {
        final FindIterable<Document> mockFindIterable = mock(FindIterable.class);

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toMap((Document) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toMap(null, IntFunctions.ofMap())),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toJson((Bson) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toJson((BSONObject) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toJson((BasicDBObject) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toBson((Object) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toBson(new Object[] { null })),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDocument((Object) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDocument(new Object[] { null })),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDocument(null, false)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toBSONObject((Object) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toBSONObject(new Object[] { null })),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDBObject((Object) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDBObject(new Object[] { null })),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(null, Document.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(mockFindIterable, null)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData((MongoIterable<?>) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData((MongoIterable<?>) null, Map.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(null, (MongoIterable<?>) null, Map.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.stream((MongoIterable<Document>) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.stream((MongoIterable<Document>) null, Document.class)));

        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDocument((Object) null));
        assertTrue(e.getMessage().contains("obj"), e.getMessage());

        assertTrue(MongoDBBase.toDocument((Object[]) null).isEmpty());
        assertEquals(0, MongoDBBase.stream((MongoCursor<Document>) null).count());
        assertNull(MongoDBBase.toEntity(null, TestEntity.class));
    }

    // ---- MongoCollectionSupport contracts ----

    @Test
    void documentColumnsFailsFastOnNullAndNonNullRowMix() {
        final Document doc = new Document("a", 1);

        final MongoCollectionSupport.DocumentColumns docThenNull = new MongoCollectionSupport.DocumentColumns(null);
        docThenNull.accept(doc);
        docThenNull.accept(null);
        docThenNull.accept(new Document("b", 2));
        final IllegalArgumentException ex1 = assertThrows(IllegalArgumentException.class, docThenNull::toDataset);
        assertEquals("'row' cannot be null", ex1.getMessage());

        final MongoCollectionSupport.DocumentColumns nullThenDoc = new MongoCollectionSupport.DocumentColumns(null);
        nullThenDoc.accept(null);
        nullThenDoc.accept(doc);
        final IllegalArgumentException ex2 = assertThrows(IllegalArgumentException.class, nullThenDoc::toDataset);
        assertEquals("'row' cannot be null", ex2.getMessage());

        final MongoCollectionSupport.DocumentColumns allNull = new MongoCollectionSupport.DocumentColumns(null);
        allNull.accept(null);
        allNull.accept(null);
        assertEquals(0, allNull.toDataset().size());
    }

    @Test
    void updateDocumentAvoidsCopyWhenIdIsAbsentAndCopiesWhenIdIsPresent() {
        final Document withoutId = new Document("name", "alice").append("age", 30);
        final Document wrappedWithoutId = (Document) MongoCollectionSupport.updateDocument(withoutId);
        assertSame(withoutId, wrappedWithoutId.get("$set"));

        final Document withId = new Document("_id", 1).append("name", "bob");
        final Document wrappedWithId = (Document) MongoCollectionSupport.updateDocument(withId);
        assertNotSame(withId, wrappedWithId.get("$set"));
        assertEquals(new Document("name", "bob"), wrappedWithId.get("$set"));
        assertEquals(1, withId.get("_id"));
    }

    @Test
    void extractDottedColumnsConvertsBoundMapValues() {
        final List<Document> rows = List.of(new Document("meta", new Document("count", "42")), new Document("meta", new Document("count", 9)));
        final Dataset ds = MongoCollectionSupport.extractDottedColumns(List.of("meta.count"), rows, LongMap.class);
        assertEquals(List.of("meta.count"), ds.columnNames());
        assertEquals(42L, (Long) ds.get(0, 0));
        assertEquals(9L, (Long) ds.get(1, 0));
    }

    @Test
    void singleValueCellMapperAndRowTypeClassifier() {
        assertTrue(MongoCollectionSupport.isSingleValueRowType(Binary.class));
        assertTrue(MongoCollectionSupport.isSingleValueRowType(TimeZone.class));
        assertFalse(MongoCollectionSupport.isSingleValueRowType(Document.class));
        assertFalse(MongoCollectionSupport.isSingleValueRowType(Object.class));
        assertFalse(MongoCollectionSupport.isSingleValueRowType(Map.class));
        assertFalse(MongoCollectionSupport.isSingleValueRowType(TestEntity.class));

        final var holderMapper = MongoCollectionSupport.singleValueCellMapper("v", Holder.class);
        assertNull(holderMapper.apply(new Document("_id", 1)));
        assertNull(holderMapper.apply(new Document("v", null)));
        assertEquals("ok", ((Holder<?>) holderMapper.apply(new Document("v", "ok"))).value());

        final var binaryMapper = MongoCollectionSupport.singleValueCellMapper("payload", Binary.class);
        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> binaryMapper.apply(new Document("payload", "not-binary")));
        assertTrue(ex.getMessage().contains("Binary"), ex.getMessage());
        assertTrue(ex.getMessage().contains("payload"), ex.getMessage());
        assertInstanceOf(IllegalArgumentException.class, ex.getCause());

        final var dotted = MongoCollectionSupport.singleValueCellMapper("meta.payload", Binary.class);
        final IllegalArgumentException nested = assertThrows(IllegalArgumentException.class,
                () -> dotted.apply(new Document("meta", new Document("payload", "not-binary"))));
        assertTrue(nested.getMessage().contains("meta.payload"), nested.getMessage());

        final var tzMapper = MongoCollectionSupport.singleValueCellMapper("tz", TimeZone.class);
        final IllegalArgumentException tzEx = assertThrows(IllegalArgumentException.class, () -> tzMapper.apply(new Document("tz", "Not/A_Real_Zone")));
        assertTrue(tzEx.getMessage().contains("Not/A_Real_Zone") && tzEx.getMessage().contains("tz"), tzEx.getMessage());
    }

    // ---- Fixture types ----

    public static class TestEntity {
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

    public static class LongMap extends LinkedHashMap<String, Long> {
        private static final long serialVersionUID = 1L;
    }

    public static class GetterOnlyIdBean {
        public String getId() {
            return "id";
        }
    }

    public static class SetterOnlyIdBean {
        @SuppressWarnings("unused")
        private String id;
        private String name;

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
