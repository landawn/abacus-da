/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonType;
import org.bson.Document;
import org.bson.codecs.configuration.CodecConfigurationException;
import org.bson.codecs.pojo.annotations.BsonId;
import org.bson.codecs.pojo.annotations.BsonIgnore;
import org.bson.codecs.pojo.annotations.BsonProperty;
import org.bson.codecs.pojo.annotations.BsonRepresentation;
import org.bson.conversions.Bson;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.exception.ParsingException;
import com.mongodb.BasicDBObject;
import com.mongodb.client.model.Filters;

public class MongoJsonAndRecordRegressionTest {

    @Test
    void rejectsRecursiveCompoundFiltersAtTheRootAndInsideDocuments() {
        // The driver calls each child directly without consulting the codec registry.
        final List<Bson> children = new ArrayList<>();
        final Bson cycle = Filters.and(children);
        children.add(Filters.or(cycle));

        assertThrows(ParsingException.class, () -> MongoDB.toJson(cycle));
        assertThrows(ParsingException.class, () -> MongoDB.toJson(new Document("filter", cycle)));
        assertThrows(ParsingException.class, () -> MongoDB.toJson(new BasicDBObject("filter", cycle)));
        assertEquals("{\"x\": 1}", MongoDB.toJson(Filters.eq("x", 1)));
    }

    @Test
    void rejectsAnExcessivelyDeepAcyclicFilter() {
        Bson nested = Filters.eq("x", 1);
        for (int i = 0; i < 5000; i++) {
            nested = Filters.and(nested);
        }

        final Bson filter = nested;
        assertThrows(ParsingException.class, () -> MongoDB.toJson(filter));
        assertThrows(ParsingException.class, () -> MongoDB.toJson(new Document("filter", filter)));
        assertEquals("{\"filter\": {\"x\": 1}}", MongoDB.toJson(new Document("filter", Filters.eq("x", 1))));
    }

    @Test
    void validatesContainerKeysBeforeHashingThem() {
        final Map<Object, Object> map = new IdentityHashMap<>();
        final List<Object> key = new ArrayList<>();
        key.add(key);
        map.put(key, 1);
        assertThrows(ParsingException.class, () -> MongoDB.toJson(new Document("map", map)));

        key.set(0, map);
        assertThrows(ParsingException.class, () -> MongoDB.toJson(new BasicDBObject("map", map)));

        record WrappedKey(List<Object> elements) {
        }

        key.set(0, key);
        map.clear();
        map.put(new WrappedKey(key), 1);
        assertThrows(ParsingException.class, () -> MongoDB.toJson(new Document("map", map)));
    }

    private static List<Object> onePassList() {
        return new ArrayList<>(List.of(1, new BsonInt32(2))) {
            private boolean read;

            @Override
            public Iterator<Object> iterator() {
                assertFalse(read, "list iterated twice");
                read = true;
                return super.iterator();
            }
        };
    }

    @Test
    void sharesTheSourceBetweenPlainFieldsAndDriverFiltersInEitherOrder() {
        final List<Object> first = onePassList();
        final List<Object> second = onePassList();
        final List<Object> third = onePassList();

        assertEquals("{\"a\": [1, 2], \"f\": {\"x\": [1, 2]}}", MongoDB.toJson(new Document("a", first).append("f", Filters.eq("x", first))));
        assertEquals("{\"f\": {\"x\": [1, 2]}, \"a\": [1, 2]}", MongoDB.toJson(new Document("f", Filters.eq("x", second)).append("a", second)));
        assertEquals("{\"$and\": [{\"x\": [1, 2]}, {\"y\": [1, 2]}]}", MongoDB.toJson(Filters.and(Filters.eq("x", third), Filters.eq("y", third))));
    }

    @Test
    void snapshotsSinglePassContainersNestedInAFilter() {
        final Set<Object> values = new LinkedHashSet<>(List.of(1, new BsonInt32(2))) {
            private boolean read;

            @Override
            public Iterator<Object> iterator() {
                assertFalse(read, "set iterated twice");
                read = true;
                return super.iterator();
            }
        };
        final Map<String, Object> map = new AbstractMap<>() {
            private boolean read;

            @Override
            public Set<Entry<String, Object>> entrySet() {
                assertFalse(read, "map iterated twice");
                read = true;
                return Set.of(Map.entry("v", values));
            }
        };

        assertEquals("{\"f\": {\"x\": {\"v\": [1, 2]}}, \"map\": {\"v\": [1, 2]}, \"set\": [1, 2]}",
                MongoDB.toJson(new Document("f", Filters.eq("x", map)).append("map", map).append("set", values)));
    }

    public record IterableValue(Iterable<Object> values) {
    }

    @Test
    void sharesInputsWithIterableRecordComponents() {
        final List<Object> values = onePassList();
        assertEquals("{\"a\": [1, 2], \"f\": {\"x\": {\"values\": [1, 2]}}}",
                MongoDB.toJson(new Document("a", values).append("f", Filters.eq("x", new IterableValue(values)))));
    }

    // These builders iterate the source themselves. Their codecs see each element only after the source has been read.
    private static Bson compoundFilter(final List<Object> values) {
        final Bson in = Filters.in("x", values);
        return Filters.or(Filters.and(in, Filters.nin("y", values)), Filters.nor(in, Filters.not(Filters.all("z", values))));
    }

    @Test
    void sharesOnePassValuesWithDirectlyIteratingBuildersInsideCompoundFilters() {
        final List<Object> first = onePassList();
        final List<Object> second = onePassList();
        final BsonDocument driver = compoundFilter(List.of(1, new BsonInt32(2))).toBsonDocument(Document.class, MongoDBBase.codecRegistry);
        final String expected = MongoDB.toJson(driver);

        assertEquals(expected, MongoDB.toJson(compoundFilter(onePassList())));
        assertEquals("{\"a\": [1, 2], \"f\": " + expected + "}", MongoDB.toJson(new Document("a", first).append("f", compoundFilter(first))));
        assertEquals("{\"f\": " + expected + ", \"a\": [1, 2]}", MongoDB.toJson(new Document("f", compoundFilter(second)).append("a", second)));
    }

    public record Collision(@BsonProperty("alias") String name) {
        public String getAlias() {
            return "other";
        }

        public String getExtra() {
            return "unmapped";
        }
    }

    public record Accessor(@BsonId String key, @BsonProperty("label") String name) {
        public String key() {
            return "new-" + key;
        }

        public String name() {
            return name.toUpperCase(Locale.ROOT);
        }
    }

    public record IdAccessor(@BsonId @BsonRepresentation(BsonType.OBJECT_ID) String id) {
        public String id() {
            return id.replace("-", "");
        }
    }

    public record Valid(Collision collision, Accessor accessor, IdAccessor converted) {
    }

    @Test
    void legacyBuildersUseOnlyComponentAccessorsBeforeApplyingTheDriverRepresentation() {
        final Valid bean = new Valid(new Collision("original"), new Accessor("key", "alice"), new IdAccessor("507f1f77-bcf86cd799439011"));
        final BsonDocument expected = MongoDB.toDocument(bean).toBsonDocument(Document.class, MongoDBBase.codecRegistry);

        for (final Map<String, Object> map : List.<Map<String, Object>> of(MongoDB.toBSONObject(bean), MongoDB.toDBObject(bean))) {
            assertEquals(Map.of("alias", "original"), map.get("collision"));
            assertEquals(Map.of("_id", "new-key", "label", "ALICE"), map.get("accessor"));
            assertEquals(Map.of("_id", new ObjectId("507f1f77bcf86cd799439011")), map.get("converted"));
            assertEquals(expected, new Document(map).toBsonDocument(Document.class, MongoDBBase.codecRegistry));
        }
    }

    public record Ignored(@BsonId String id, @BsonIgnore String secret) {
    }

    public record BadRepresentation(@BsonId @BsonRepresentation(BsonType.INT32) String id, String name) {
    }

    public record BadType(@BsonId @BsonRepresentation(BsonType.OBJECT_ID) Integer id, String name) {
    }

    public record Invalid(Ignored ignored, BadRepresentation representation, BadType type) {
    }

    @Test
    void invalidRecordAnnotationsAreRejectedEvenWhenTheComponentIsNull() {
        for (final Invalid bean : List.of(new Invalid(new Ignored("key", "secret"), null, null), new Invalid(new Ignored("key", null), null, null),
                new Invalid(null, new BadRepresentation("1", "name"), null), new Invalid(null, new BadRepresentation(null, "name"), null),
                new Invalid(null, null, new BadType(1, "name")), new Invalid(null, null, new BadType(null, "name")))) {
            assertThrows(CodecConfigurationException.class, () -> MongoDB.toDocument(bean).toBsonDocument(Document.class, MongoDBBase.codecRegistry).size());
            assertThrows(CodecConfigurationException.class, () -> MongoDB.toBSONObject(bean));
            assertThrows(CodecConfigurationException.class, () -> MongoDB.toDBObject(bean));
        }
    }
}
