/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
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
import java.util.function.Function;

import org.bson.BSONObject;
import org.bson.BasicBSONEncoder;
import org.bson.BasicBSONObject;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonType;
import org.bson.Document;
import org.bson.LazyBSONCallback;
import org.bson.LazyBSONObject;
import org.bson.codecs.configuration.CodecConfigurationException;
import org.bson.codecs.configuration.CodecRegistry;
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
import com.mongodb.client.model.Updates;

public class MongoJsonAndRecordRegressionTest {

    @Test
    void rejectsRecursiveCompoundFiltersAtTheRootAndInsideDocuments() {
        // The driver calls each child directly without consulting the codec registry.
        final List<Bson> children = new ArrayList<>();
        final Bson cycle = Filters.and(children);
        children.add(Filters.or(cycle));

        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(cycle));
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new Document("filter", cycle)));
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new BasicDBObject("filter", cycle)));
        assertEquals("{\"x\": 1}", MongoDBBase.toJson(Filters.eq("x", 1)));
    }

    @Test
    void rejectsAnExcessivelyDeepAcyclicFilter() {
        Bson nested = Filters.eq("x", 1);
        for (int i = 0; i < 5000; i++) {
            nested = Filters.and(nested);
        }

        final Bson filter = nested;
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(filter));
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new Document("filter", filter)));
        assertEquals("{\"filter\": {\"x\": 1}}", MongoDBBase.toJson(new Document("filter", Filters.eq("x", 1))));
    }

    @Test
    void validatesContainerKeysBeforeHashingThem() {
        final Map<Object, Object> map = new IdentityHashMap<>();
        final List<Object> key = new ArrayList<>();
        key.add(key);
        map.put(key, 1);
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new Document("map", map)));

        key.set(0, map);
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new BasicDBObject("map", map)));

        record WrappedKey(List<Object> elements) {
        }

        key.set(0, key);
        map.clear();
        map.put(new WrappedKey(key), 1);
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new Document("map", map)));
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

        assertEquals("{\"a\": [1, 2], \"f\": {\"x\": [1, 2]}}", MongoDBBase.toJson(new Document("a", first).append("f", Filters.eq("x", first))));
        assertEquals("{\"f\": {\"x\": [1, 2]}, \"a\": [1, 2]}", MongoDBBase.toJson(new Document("f", Filters.eq("x", second)).append("a", second)));
        assertEquals("{\"$and\": [{\"x\": [1, 2]}, {\"y\": [1, 2]}]}", MongoDBBase.toJson(Filters.and(Filters.eq("x", third), Filters.eq("y", third))));
    }

    @Test
    void sharesInputsWithComparisonsAndArrayElementsThatBypassTheCodecRegistry() {
        final List<Function<Bson, Bson>> builders = List.of(child -> Filters.ne("f", child), child -> Filters.gte("f", child),
                child -> Filters.in("f", List.of(child)), child -> Filters.nin("f", List.of(child)),
                child -> Filters.all("f", List.of(Filters.elemMatch("codes", child))), child -> Updates.pushEach("f", List.of(child)),
                child -> Updates.addEachToSet("f", List.of(child)), child -> Updates.pullAll("f", List.of(child)));

        for (final Function<Bson, Bson> builder : builders) {
            final Bson expected = builder.apply(Filters.in("x", List.of(1, 2)));
            final BsonDocument rendered = expected.toBsonDocument(Document.class, MongoDBBase.codecRegistry);
            final List<Object> values = onePassList();
            final Bson actual = builder.apply(Filters.in("x", values));
            assertEquals(MongoDBBase.toJson(new Document("v", List.of(1, 2)).append("f", rendered)),
                    MongoDBBase.toJson(new Document("v", values).append("f", actual)));
        }
    }

    @Test
    void rejectsRecursiveFilterValues() {
        final List<Bson> elements = new ArrayList<>();
        final Bson cyclic = Filters.in("x", elements);
        elements.add(cyclic);
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(cyclic));
    }

    @Test
    void cyclicExceptionCausesPreserveTheOriginalFailure() {
        final RuntimeException failure = new IllegalStateException("Cannot encode value") {
            private static final long serialVersionUID = 1L;
            private boolean visited;

            @Override
            public synchronized Throwable getCause() {
                // Fail promptly if a regression would otherwise loop indefinitely.
                assertFalse(visited, "Repeated visit to the same exception");
                visited = true;
                return super.getCause();
            }
        };
        failure.initCause(new IllegalArgumentException(failure));
        final Bson failing = new Bson() {
            @Override
            public <TDocument> BsonDocument toBsonDocument(final Class<TDocument> documentClass, final CodecRegistry registry) {
                throw failure;
            }
        };

        assertSame(failure, assertThrows(IllegalStateException.class, () -> MongoDBBase.toJson(failing)));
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
                MongoDBBase.toJson(new Document("f", Filters.eq("x", map)).append("map", map).append("set", values)));
    }

    public record IterableValue(Iterable<Object> values) {
    }

    @Test
    void sharesInputsWithIterableRecordComponents() {
        final List<Object> values = onePassList();
        assertEquals("{\"a\": [1, 2], \"f\": {\"x\": {\"values\": [1, 2]}}}",
                MongoDBBase.toJson(new Document("a", values).append("f", Filters.eq("x", new IterableValue(values)))));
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
        final String expected = MongoDBBase.toJson(driver);

        assertEquals(expected, MongoDBBase.toJson(compoundFilter(onePassList())));
        assertEquals("{\"a\": [1, 2], \"f\": " + expected + "}", MongoDBBase.toJson(new Document("a", first).append("f", compoundFilter(first))));
        assertEquals("{\"f\": " + expected + ", \"a\": [1, 2]}", MongoDBBase.toJson(new Document("f", compoundFilter(second)).append("a", second)));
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
        final BsonDocument expected = MongoDBBase.toDocument(bean).toBsonDocument(Document.class, MongoDBBase.codecRegistry);

        for (final Map<String, Object> map : List.<Map<String, Object>> of(MongoDBBase.toBSONObject(bean), MongoDBBase.toDBObject(bean))) {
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
            assertThrows(CodecConfigurationException.class,
                    () -> MongoDBBase.toDocument(bean).toBsonDocument(Document.class, MongoDBBase.codecRegistry).size());
            assertThrows(CodecConfigurationException.class, () -> MongoDBBase.toBSONObject(bean));
            assertThrows(CodecConfigurationException.class, () -> MongoDBBase.toDBObject(bean));
            // A failed check is repeated, not remembered as passed.
            assertThrows(CodecConfigurationException.class, () -> MongoDBBase.toBSONObject(bean));
        }
    }

    @Test
    void lazyDocumentsAreRenderedByTheirFieldsAtEveryLevel() {
        final BasicBSONObject source = new BasicBSONObject("a", 1).append("d", new BasicBSONObject("x", 2))
                .append("l", List.of(1, new BasicBSONObject("y", 3)));
        final BSONObject lazy = new LazyBSONObject(new BasicBSONEncoder().encode(source), new LazyBSONCallback());
        final String expected = "{\"a\": 1, \"d\": {\"x\": 2}, \"l\": [1, {\"y\": 3}]}";

        assertEquals(expected, MongoDBBase.toJson(source));
        assertEquals(expected, MongoDBBase.toJson(lazy));
        assertEquals("{\"k\": " + expected + ", \"s\": [" + expected + "]}", MongoDBBase.toJson(new Document("k", lazy).append("s", List.of(lazy))));
    }

    /** A legacy document that is not a Map and contains itself. */
    private static final class SelfReference implements BSONObject {
        @Override
        public Map<String, Object> toMap() {
            return Map.of("self", this);
        }

        @Override
        public Object put(final String key, final Object value) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void putAll(final BSONObject other) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void putAll(@SuppressWarnings("rawtypes") final Map other) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Object get(final String key) {
            return toMap().get(key);
        }

        @Override
        public Object removeField(final String key) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean containsField(final String key) {
            return toMap().containsKey(key);
        }

        @Override
        public Set<String> keySet() {
            return Set.of("self");
        }
    }

    @Test
    void aLegacyDocumentContainingItselfIsRejected() {
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new SelfReference()));
    }
}
