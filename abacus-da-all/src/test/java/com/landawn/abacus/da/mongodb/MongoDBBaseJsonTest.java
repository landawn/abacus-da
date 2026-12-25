/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.time.Duration;
import java.time.LocalDate;
import java.util.AbstractCollection;
import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import org.bson.BSONObject;
import org.bson.BasicBSONEncoder;
import org.bson.BasicBSONObject;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonDocumentReader;
import org.bson.BsonDocumentWriter;
import org.bson.BsonDouble;
import org.bson.BsonInt32;
import org.bson.BsonNull;
import org.bson.BsonString;
import org.bson.BsonType;
import org.bson.Document;
import org.bson.LazyBSONCallback;
import org.bson.LazyBSONObject;
import org.bson.codecs.Codec;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.DocumentCodec;
import org.bson.codecs.EncoderContext;
import org.bson.codecs.RepresentationConfigurable;
import org.bson.codecs.configuration.CodecProvider;
import org.bson.codecs.configuration.CodecRegistry;
import org.bson.codecs.pojo.annotations.BsonId;
import org.bson.codecs.pojo.annotations.BsonRepresentation;
import org.bson.conversions.Bson;
import org.bson.types.Binary;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.util.Multiset;
import com.landawn.abacus.util.N;
import com.mongodb.BasicDBObject;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.model.Aggregates;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Projections;
import com.mongodb.client.model.Sorts;
import com.mongodb.client.model.Updates;

/**
 * Unit tests for {@link MongoDBBase#fromJson} and {@link MongoDBBase#toJson} overloads,
 * covering plain/driver BSON rendering, single-pass container traversal, recursion/cycle guards,
 * thread-local depth isolation, and legacy BSON/DB objects.
 */
class MongoDBBaseJsonTest {

    private static final String HEX = MongoDBBaseTestFixtures.SAMPLE_OID_HEX;

    // ---- fromJson(String, Class) ----

    @Test
    void fromJsonParsesDocumentBsonAndLegacyObjects() {
        final String json = "{\"name\":\"test\",\"value\":123}";

        final Document doc = MongoDBBase.fromJson(json, Document.class);
        assertEquals("test", doc.getString("name"));
        assertEquals(123, doc.getInteger("value"));

        final Bson bson = MongoDBBase.fromJson("{\"name\":\"test\"}", Bson.class);
        assertInstanceOf(Document.class, bson);

        final BasicBSONObject bsonObj = MongoDBBase.fromJson("{\"name\":\"test\"}", BasicBSONObject.class);
        assertEquals("test", bsonObj.getString("name"));

        final BasicDBObject dbObj = MongoDBBase.fromJson("{\"name\":\"test\"}", BasicDBObject.class);
        assertEquals("test", dbObj.getString("name"));
    }

    @Test
    void fromJsonRejectsNullAndUnsupportedRowTypes() {
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.fromJson("{}", null));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.fromJson("{}", String.class));
    }

    // ---- toJson(Bson): core rendering & null checks ----

    @Test
    void toJsonRejectsNullInputsAcrossOverloads() {
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toJson((Bson) null));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toJson((BSONObject) null));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toJson((BasicDBObject) null));
    }

    @Test
    void toJsonRendersPlainDocumentsAndMapsUnchanged() {
        final Document doc = new Document("name", "test").append("value", 123);
        final String compact = MongoDBBase.toJson(doc).replaceAll("\\s+", "");
        assertTrue(compact.contains("\"name\":\"test\""), compact);
        assertTrue(compact.contains("\"value\":123"), compact);

        final Document binaryDoc = new Document("b", new byte[] { 1, 2 }).append("_id", new ObjectId(HEX))
                .append("d", new Date(0))
                .append("l", List.of(1, "x"));
        assertEquals("{\"b\": [1, 2], \"_id\": \"" + HEX + "\", \"d\": 0, \"l\": [1, \"x\"]}", MongoDBBase.toJson(binaryDoc));

        final Document plain = new Document("s", "x").append("n", 1)
                .append("list", new ArrayList<>(List.of(1, List.of(2, 3), Map.of("k", "v"))))
                .append("set", new LinkedHashSet<>(List.of("a", "b")))
                .append("deque", new ArrayDeque<>(List.of(4, 5)))
                .append("array", new Object[] { 6, new Object[] { 7 } })
                .append("doc", new Document("inner", new LinkedHashMap<>(Map.of("z", 8))));
        assertEquals(N.toJson(plain), MongoDBBase.toJson(plain));
        assertEquals(N.toJson(plain), MongoDBBase.toJson(new BasicDBObject(plain)));

        assertEquals("{\"a\": [1, 2, {\"x\": 3}], \"b\": [4, 5]}", MongoDBBase.toJson(
                new Document("a", new Object[] { 1, new BsonInt32(2), Filters.eq("x", 3) }).append("b", new ArrayDeque<>(List.of(new BsonInt32(4), 5)))));
    }

    @Test
    void toJsonRendersDriverBuiltBsonAndNestedDriverValues() {
        assertEquals(MongoDBBase.toJson(new Document("a", 1)), MongoDBBase.toJson(Filters.eq("a", 1)));
        assertEquals(MongoDBBase.toJson(new Document("name", "John")), MongoDBBase.toJson(Filters.eq("name", "John")));
        assertEquals(MongoDBBase.toJson(new Document("age", new Document("$gt", 5L))), MongoDBBase.toJson(Filters.gt("age", 5L)));

        final BsonDocument bsonDoc = new BsonDocument("a", new BsonInt32(1)).append("s", new BsonString("x"));
        assertEquals(MongoDBBase.toJson(new Document("a", 1).append("s", "x")), MongoDBBase.toJson(bsonDoc));

        final Document orDoc = new Document("$or", List.of(Filters.eq("a", 1), Filters.gt("b", 2)));
        assertEquals("{\"$or\": [{\"a\": 1}, {\"b\": {\"$gt\": 2}}]}", MongoDBBase.toJson(orDoc));
        assertEquals(MongoDBBase.toJson(Filters.or(Filters.eq("a", 1), Filters.gt("b", 2))), MongoDBBase.toJson(orDoc));

        final Document nestedBson = new Document("x", new BsonDocument("a", new BsonInt32(1))).append("n", new BsonInt32(2));
        assertAll(() -> assertEquals("{\"x\": {\"a\": 1}, \"n\": 2}", MongoDBBase.toJson(nestedBson)),
                () -> assertEquals(MongoDBBase.toJson(new BsonDocument("x", new BsonDocument("a", new BsonInt32(1))).append("n", new BsonInt32(2))),
                        MongoDBBase.toJson(nestedBson)));

        final Document containers = new Document("x", List.of(List.of(Filters.eq("a", 1)), new Object[] { new BsonInt32(5) }))
                .append("arr", new BsonArray(List.of(new BsonInt32(1), new BsonDouble(2.5))))
                .append("n", BsonNull.VALUE)
                .append("d", new Document("f", Filters.in("a", 1, 2)));
        assertEquals("{\"x\": [[{\"a\": 1}], [5]], \"arr\": [1, 2.5], \"n\": null, \"d\": {\"f\": {\"a\": {\"$in\": [1, 2]}}}}",
                MongoDBBase.toJson(containers));
    }

    @Test
    void toJsonGuardedRegistryMatchesCodecRegistryAndHonorsRecordAnnotations() {
        final Bean bean = new Bean();
        bean.setId("abc");
        bean.setRec(new Rec("r", 1));

        final List<Bson> values = List.of(Filters.eq("d", new Date(5)), Filters.eq("e", Color.RED), Filters.eq("r", new Rec("n", 2)),
                Filters.eq("oid", new OidRec(HEX, "n")), Filters.eq("b", bean), Filters.in("l", List.of(1, new Rec("a", 1))),
                Filters.eq("ld", LocalDate.of(2020, 1, 2)), Filters.eq("bin", new Binary(new byte[] { 1 })),
                Filters.eq("s", new LinkedHashSet<>(List.of(2, 1))), Filters.and(Filters.eq("a", 1), Filters.or(Filters.gt("b", 2), Filters.exists("c"))),
                Updates.combine(Updates.set("a", new Rec("q", 3))), Sorts.orderBy(Sorts.ascending("a"), Sorts.descending("b")),
                Projections.fields(Projections.include("a"), Projections.excludeId()),
                Filters.eq("doc", new Document("k", List.of(new Document("z", new ObjectId(HEX))))));
        final DocumentCodec codec = new DocumentCodec(MongoDBBase.codecRegistry);

        for (final Bson value : values) {
            final BsonDocument direct = value.toBsonDocument(Document.class, MongoDBBase.codecRegistry);
            final String expected = N.toJson(codec.decode(new BsonDocumentReader(direct), DecoderContext.builder().build()));

            assertEquals(expected, MongoDBBase.toJson(value), value.toString());
            assertEquals("{\"v\": " + expected + "}", MongoDBBase.toJson(new Document("v", value)), value.toString());
        }

        assertEquals("{\"f\": {\"r\": {\"_id\": \"" + HEX + "\", \"name\": \"n\"}}}",
                MongoDBBase.toJson(new Document("f", Filters.eq("r", new OidRec(HEX, "n")))));
    }

    @Test
    void toJsonRendersMultisetAsNToJsonDoes() {
        final Document plain = new Document("ms", Multiset.of("a", "a", "b"));

        assertAll(() -> assertEquals(N.toJson(plain), MongoDBBase.toJson(plain)),
                () -> assertEquals("{\"ms\": \"{\\\"a\\\": 2, \\\"b\\\": 1}\"}", MongoDBBase.toJson(new BasicDBObject("ms", Multiset.of("a", "a", "b")))),
                () -> assertEquals("{\"ms\": \"{\\\"a\\\": 2}\", \"f\": {\"x\": 1}}",
                        MongoDBBase.toJson(new Document("ms", Multiset.of("a", "a")).append("f", Filters.eq("x", 1)))),
                () -> assertEquals("{\"l\": [\"{\\\"a\\\": 1}\", 2]}", MongoDBBase.toJson(new Document("l", List.of(Multiset.of("a"), new BsonInt32(2))))));
    }

    // ---- toJson(Bson): single-pass traversal, sharing & key order ----

    @Test
    void toJsonReadsSinglePassCollectionsOnce() {
        assertAll(() -> assertEquals("{\"a\": [1, 2, 3]}", MongoDBBase.toJson(new Document("a", new OnePass()))),
                () -> assertEquals("{\"a\": [1, 2, 3], \"f\": {\"x\": 1}}",
                        MongoDBBase.toJson(new Document("a", new OnePass()).append("f", Filters.eq("x", 1)))),
                () -> assertEquals("{\"a\": [1, 2, 3]}", MongoDBBase.toJson(new BasicDBObject("a", new OnePass()))),
                () -> assertEquals("{\"a\": [1, 2, 3]}", MongoDBBase.toJson(new BasicBSONObject("a", new OnePass()))),
                () -> assertEquals("{\"a\": [[1, 2, 3]]}", MongoDBBase.toJson(new Document("a", List.of(new OnePass())))));

        final CountingList list = new CountingList(List.of(new BsonInt32(1), 2, 3));
        assertEquals("{\"a\": [1, 2, 3]}", MongoDBBase.toJson(new Document("a", list)));
        assertEquals(1, list.iterators.get());
    }

    @Test
    void toJsonReadsSharedListsAndSetsOnceEvenWhenBsonValueComesLast() {
        for (final Object last : List.of(3, new BsonInt32(3))) {
            final List<Object> values = List.of(1, 2, last);
            final List<Object> list = new ArrayList<>(values) {
                private static final long serialVersionUID = 1L;
                boolean read;

                @Override
                public Iterator<Object> iterator() {
                    assertFalse(read, "list iterated twice");
                    read = true;
                    return super.iterator();
                }
            };
            final Set<Object> set = new LinkedHashSet<>(values) {
                private static final long serialVersionUID = 1L;
                boolean read;

                @Override
                public Iterator<Object> iterator() {
                    assertFalse(read, "set iterated twice");
                    read = true;
                    return super.iterator();
                }
            };

            final Document doc = new Document("list", list).append("set", set).append("again", new Object[] { list, set });
            assertEquals("{\"list\": [1, 2, 3], \"set\": [1, 2, 3], \"again\": [[1, 2, 3], [1, 2, 3]]}", MongoDBBase.toJson(doc));
        }
    }

    @Test
    void toJsonPreservesOriginalOrderOfUnorderedMapsAndSets() {
        final ChangingOrder<Object> set = new ChangingOrder<>(List.of(1, 2, new BsonInt32(3)));
        final ChangingOrder<Map.Entry<String, Object>> entries = new ChangingOrder<>(
                List.of(Map.entry("a", 1), Map.entry("b", 2), Map.entry("c", new BsonInt32(3))));
        final Map<String, Object> map = new AbstractMap<>() {
            @Override
            public Set<Entry<String, Object>> entrySet() {
                return entries;
            }
        };

        final Document doc = new Document("s", set).append("m", map).append("same", map);
        assertEquals("{\"s\": [1, 2, 3], \"m\": {\"a\": 1, \"b\": 2, \"c\": 3}, \"same\": {\"a\": 1, \"b\": 2, \"c\": 3}}", MongoDBBase.toJson(doc));
        assertEquals(1, set.reads);
        assertEquals(1, entries.reads);
    }

    @Test
    void toJsonSharesSinglePassValuesAcrossPlainFieldsFiltersAggregatesAndUpdates() {
        final List<Object> first = onePassBsonList();
        final List<Object> second = onePassBsonList();
        final List<Object> third = onePassBsonList();

        assertEquals("{\"a\": [1, 2], \"f\": {\"x\": [1, 2]}}", MongoDBBase.toJson(new Document("a", first).append("f", Filters.eq("x", first))));
        assertEquals("{\"f\": {\"x\": [1, 2]}, \"a\": [1, 2]}", MongoDBBase.toJson(new Document("f", Filters.eq("x", second)).append("a", second)));
        assertEquals("{\"$and\": [{\"x\": [1, 2]}, {\"y\": [1, 2]}]}", MongoDBBase.toJson(Filters.and(Filters.eq("x", third), Filters.eq("y", third))));

        assertSharedOnePassInput(shared -> new Document("a", shared).append("f", Filters.elemMatch("x", Filters.in("y", shared))));
        assertSharedOnePassInput(shared -> new Document("f", Filters.elemMatch("x", Filters.in("y", shared))).append("a", shared));
        assertSharedOnePassInput(shared -> new Document("a", shared).append("f", Filters.eq("x", Filters.in("y", shared))));
        assertSharedOnePassInput(shared -> new Document("a", shared).append("f", new BasicDBObject("x", Filters.elemMatch("y", Filters.in("z", shared)))));
        assertSharedOnePassInput(shared -> new Document("a", shared).append("stage", Aggregates.match(Filters.in("y", shared))));
        assertSharedOnePassInput(shared -> new Document("a", shared).append("u", Updates.pushEach("x", shared)));
        assertSharedOnePassInput(shared -> new Document("a", shared).append("u", Updates.addEachToSet("x", shared)));
        assertSharedOnePassInput(shared -> new Document("a", shared).append("u", Updates.pullAll("x", shared)));
        assertSharedOnePassInput(shared -> new Document("a", shared).append("u", Updates.pull("x", Filters.in("y", shared))));
        assertSharedOnePassInput(
                shared -> new Document("a", shared).append("u", Updates.combine(Updates.pushEach("x", shared), Updates.pull("y", Filters.in("z", shared)))));
    }

    @Test
    void toJsonSharesInputsWithComparisonsArrayBuildersAndCompoundFilters() {
        final List<Function<Bson, Bson>> builders = List.of(child -> Filters.ne("f", child), child -> Filters.gte("f", child),
                child -> Filters.in("f", List.of(child)), child -> Filters.nin("f", List.of(child)),
                child -> Filters.all("f", List.of(Filters.elemMatch("codes", child))), child -> Updates.pushEach("f", List.of(child)),
                child -> Updates.addEachToSet("f", List.of(child)), child -> Updates.pullAll("f", List.of(child)));

        for (final Function<Bson, Bson> builder : builders) {
            final Bson expected = builder.apply(Filters.in("x", List.of(1, 2)));
            final BsonDocument rendered = expected.toBsonDocument(Document.class, MongoDBBase.codecRegistry);
            final List<Object> values = onePassBsonList();
            final Bson actual = builder.apply(Filters.in("x", values));
            assertEquals(MongoDBBase.toJson(new Document("v", List.of(1, 2)).append("f", rendered)),
                    MongoDBBase.toJson(new Document("v", values).append("f", actual)));
        }

        final List<Object> first = onePassBsonList();
        final List<Object> second = onePassBsonList();
        final BsonDocument driver = compoundFilter(List.of(1, new BsonInt32(2))).toBsonDocument(Document.class, MongoDBBase.codecRegistry);
        final String expected = MongoDBBase.toJson(driver);

        assertEquals(expected, MongoDBBase.toJson(compoundFilter(onePassBsonList())));
        assertEquals("{\"a\": [1, 2], \"f\": " + expected + "}", MongoDBBase.toJson(new Document("a", first).append("f", compoundFilter(first))));
        assertEquals("{\"f\": " + expected + ", \"a\": [1, 2]}", MongoDBBase.toJson(new Document("f", compoundFilter(second)).append("a", second)));
    }

    @Test
    void toJsonSnapshotsSinglePassContainersNestedInFilterRecordAndWholeDocumentUpdates() {
        final Set<Object> values = new LinkedHashSet<>(List.of(1, new BsonInt32(2))) {
            private static final long serialVersionUID = 1L;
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

        final List<Object> recordValues = onePassBsonList();
        assertEquals("{\"a\": [1, 2], \"f\": {\"x\": {\"values\": [1, 2]}}}",
                MongoDBBase.toJson(new Document("a", recordValues).append("f", Filters.eq("x", new IterableValue(recordValues)))));

        final var iterator = List.of(1, 2).iterator();
        final Iterable<Integer> oneShot = () -> iterator;
        final Bson fields = Filters.in("codes", oneShot);
        final Bson update = Updates.combine(Updates.set(fields), Updates.setOnInsert(fields));
        final BsonDocument expectedUpdate = BsonDocument.parse("""
                {"$set":{"codes":{"$in":[1,2]}}, "$setOnInsert":{"codes":{"$in":[1,2]}}}
                """);
        assertEquals(expectedUpdate, BsonDocument.parse(MongoDBBase.toJson(update)));
    }

    // ---- toJson(Bson): key validation, cycles, depth limits & thread-local state ----

    @Test
    void toJsonRejectsDuplicateAndNonStringMapKeys() {
        final Map<Object, Object> identityDup = new IdentityHashMap<>();
        identityDup.put(new String("same"), null);
        identityDup.put(new String("same"), new BsonInt32(1));
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new Document("map", identityDup)));

        final IdentityHashMap<Object, Object> duplicates = new IdentityHashMap<>();
        duplicates.put("k", 1);
        duplicates.put(new String("k"), 2);
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(Filters.eq("x", duplicates)));
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new Document("f", Filters.eq("x", duplicates))));
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(Filters.elemMatch("f", Filters.eq("x", duplicates))));

        final Map<Object, Object> decodedDup = new LinkedHashMap<>();
        decodedDup.put("key", null);
        decodedDup.put(new BsonString("key"), 2);
        final ParsingException failure = assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new Document("a", decodedDup)));
        assertTrue(failure.getMessage().contains("Duplicate JSON field names"));
        assertEquals(2, decodedDup.size());

        final Map<BsonString, Object> nonStringKeys = Map.of(new BsonString("key"), 1);
        final RuntimeException direct = assertThrows(RuntimeException.class, () -> MongoDBBase.toJson(Filters.eq("a", nonStringKeys)));
        assertTrue(MongoDBBaseTestFixtures.hasCause(direct, ClassCastException.class), direct.toString());
        final RuntimeException nested = assertThrows(RuntimeException.class, () -> MongoDBBase.toJson(new Document("f", Filters.eq("a", nonStringKeys))));
        assertTrue(MongoDBBaseTestFixtures.hasCause(nested, ClassCastException.class), nested.toString());
        assertThrows(ClassCastException.class,
                () -> Filters.eq("a", nonStringKeys).toBsonDocument(BsonDocument.class, MongoClientSettings.getDefaultCodecRegistry()));
        assertEquals("{\"a\": {\"key\": 1}}", MongoDBBase.toJson(new Document("a", nonStringKeys)));
    }

    @Test
    void toJsonRejectsCyclicDocumentsFiltersUpdatesAndContainerKeys() {
        final Document self = new Document("k", 1);
        self.append("f", Filters.eq("w", self));

        final Document branching = new Document("k", 1);
        branching.append("a", Filters.eq("x", branching)).append("b", Filters.eq("y", List.of(branching, branching)));

        final Bson topLevel = Filters.eq("w", self);

        assertTimeoutPreemptively(Duration.ofSeconds(30),
                () -> assertAll(() -> assertThrows(ParsingException.class, () -> MongoDBBase.toJson(self)),
                        () -> assertThrows(ParsingException.class, () -> MongoDBBase.toJson(branching)),
                        () -> assertThrows(ParsingException.class, () -> MongoDBBase.toJson(topLevel)),
                        () -> assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new BasicDBObject("d", self)))));
        assertEquals("{\"f\": {\"x\": 1}}", MongoDBBase.toJson(new Document("f", Filters.eq("x", 1))));
        assertEquals("{\"x\": 1}", MongoDBBase.toJson(Filters.eq("x", 1)));

        final Document plainCycle = new Document("k", 1);
        plainCycle.append("me", plainCycle);
        final List<Object> cyclicList = new ArrayList<>();
        cyclicList.add(new BsonInt32(1));
        cyclicList.add(cyclicList);
        assertAll(() -> assertTrue(assertThrows(ParsingException.class, () -> MongoDBBase.toJson(plainCycle)).getMessage().contains("circular")),
                () -> assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new Document("l", cyclicList))));

        final List<Bson> children = new ArrayList<>();
        final Bson compoundCycle = Filters.and(children);
        children.add(Filters.or(compoundCycle));
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(compoundCycle));
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new Document("filter", compoundCycle)));
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new BasicDBObject("filter", compoundCycle)));
        assertEquals("{\"x\": 1}", MongoDBBase.toJson(Filters.eq("x", 1)));

        final List<Bson> filterElements = new ArrayList<>();
        final Bson cyclicIn = Filters.in("x", filterElements);
        filterElements.add(cyclicIn);
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(cyclicIn));

        final List<Bson> updateChildren = new ArrayList<>();
        final Bson cyclicUpdate = Updates.combine(updateChildren);
        updateChildren.add(Updates.set("x", 1));
        updateChildren.add(cyclicUpdate);
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(cyclicUpdate));
        updateChildren.removeLast();
        assertEquals(BsonDocument.parse("{'$set':{x:1}}"), BsonDocument.parse(MongoDBBase.toJson(cyclicUpdate)));

        final Map<Object, Object> cyclicKeyMap = new IdentityHashMap<>();
        final List<Object> cyclicKey = new ArrayList<>();
        cyclicKey.add(cyclicKey);
        cyclicKeyMap.put(cyclicKey, 1);
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new Document("map", cyclicKeyMap)));
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(Filters.eq("x", cyclicKeyMap)));
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new Document("f", Filters.eq("x", cyclicKeyMap))));

        cyclicKey.set(0, cyclicKeyMap);
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new BasicDBObject("map", cyclicKeyMap)));

        record WrappedKey(List<Object> elements) {
        }
        cyclicKey.set(0, cyclicKey);
        cyclicKeyMap.clear();
        cyclicKeyMap.put(new WrappedKey(cyclicKey), 1);
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new Document("map", cyclicKeyMap)));
    }

    @Test
    void toJsonRejectsBranchingCyclesAndKeyMutatedIntoCycleDuringEncoding() {
        final Document doc = new Document() {
            private static final long serialVersionUID = 1L;
            int visits;

            @Override
            public Set<Map.Entry<String, Object>> entrySet() {
                assertEquals(1, ++visits);
                return super.entrySet();
            }
        };
        doc.append("left", doc).append("right", doc);
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(doc));

        final Object[] array = new Object[1];
        array[0] = List.of(array, doc);
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new BasicDBObject("cycle", array)));

        record Key(List<Object> values) {
        }
        final List<Object> values = new ArrayList<>();
        final Bson mutatingValue = new Bson() {
            @Override
            public <TDocument> BsonDocument toBsonDocument(final Class<TDocument> type, final CodecRegistry registry) {
                values.add(values);
                return new BsonDocument();
            }
        };
        final Document source = new Document("fields", Map.of(new Key(values), mutatingValue));
        final ParsingException failure = assertThrows(ParsingException.class, () -> MongoDBBase.toJson(source));
        assertInstanceOf(StackOverflowError.class, failure.getCause());
        assertTrue(failure.getMessage().contains("map key"));
    }

    @Test
    void toJsonBoundsBsonContainerDepthAndDeepNesting() {
        final BsonDocument cyclicDoc = new BsonDocument();
        cyclicDoc.append("self", cyclicDoc);
        final BsonArray cyclicArray = new BsonArray();
        cyclicArray.add(cyclicArray);
        final BsonDocument withArray = new BsonDocument("array", cyclicArray);
        final BsonDocument shared = new BsonDocument("v", new BsonInt32(1));

        assertAll(() -> assertThrows(ParsingException.class, () -> MongoDBBase.toJson(cyclicDoc)),
                () -> assertThrows(ParsingException.class, () -> MongoDBBase.toJson(withArray)),
                () -> assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new Document("doc", cyclicDoc))),
                () -> assertEquals("{\"a\": {\"v\": 1}, \"b\": {\"v\": 1}}", MongoDBBase.toJson(new BsonDocument("a", shared).append("b", shared))));

        final BsonDocument root = new BsonDocument();
        BsonDocument leaf = root;
        for (int i = 1; i < 256; i++) {
            final BsonDocument child = new BsonDocument();
            leaf.append("next", child);
            leaf = child;
        }
        root.append("sibling", new BsonArray());
        assertEquals(256, MongoDBBase.toJson(root).chars().filter(ch -> ch == '{').count());
        leaf.append("tooDeep", new BsonArray());
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(root));

        final Object deep = nestedLists(20_000, 1);
        assertAll(() -> assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new Document("d", deep))),
                () -> assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new Document("d", nestedLists(20_000, Filters.eq("x", 1))))),
                () -> assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new Document("f", Filters.eq("x", deep)))),
                () -> assertThrows(ParsingException.class, () -> MongoDBBase.toJson(Filters.eq("x", deep))),
                () -> assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new Document("d", nestedLists(300, 1)))));

        final String acceptedJson = MongoDBBase.toJson(new Document("f", Filters.eq("x", nestedLists(250, 1))));
        assertTrue(acceptedJson.startsWith("{\"f\": {\"x\": [[["), acceptedJson);
        assertEquals(250, acceptedJson.chars().filter(ch -> ch == '[').count());
        assertEquals(250, MongoDBBase.toJson(new Document("d", nestedLists(250, new BsonInt32(1)))).chars().filter(ch -> ch == '[').count());

        Bson deepFilter = Filters.eq("x", 1);
        for (int i = 0; i < 5000; i++) {
            deepFilter = Filters.and(deepFilter);
        }
        final Bson filter = deepFilter;
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(filter));
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new Document("filter", filter)));
        assertEquals("{\"filter\": {\"x\": 1}}", MongoDBBase.toJson(new Document("filter", Filters.eq("x", 1))));
    }

    @Test
    void toJsonHandlesCustomBuildersAndCyclicExceptionCauses() {
        final var delegate = new AtomicReference<Bson>();
        final Bson customRecursive = new Bson() {
            @Override
            public <TDocument> BsonDocument toBsonDocument(final Class<TDocument> type, final CodecRegistry registry) {
                return delegate.get().toBsonDocument(type, registry);
            }
        };
        delegate.set(customRecursive);
        final ParsingException failure = assertThrows(ParsingException.class, () -> MongoDBBase.toJson(customRecursive));
        assertInstanceOf(StackOverflowError.class, failure.getCause());
        delegate.set(new BsonDocument());
        assertEquals("{}", MongoDBBase.toJson(customRecursive));

        final var captured = new AtomicReference<Codec<Document>>();
        final Bson customCodecUser = new Bson() {
            @Override
            public <TDocument> BsonDocument toBsonDocument(final Class<TDocument> type, final CodecRegistry registry) {
                captured.set(registry.get(Document.class, registry));
                return new BsonDocument("x", new BsonInt32(1));
            }
        };
        assertEquals("{\"x\": 1}", MongoDBBase.toJson(customCodecUser));
        final Codec<Document> codec = captured.get();
        assertNotNull(codec);
        assertSame(Document.class, codec.getEncoderClass());
        final Document source = new Document("a", List.of(new Document("b", 5)));
        final BsonDocument encoded = new BsonDocument();
        try (var writer = new BsonDocumentWriter(encoded)) {
            codec.encode(writer, source, EncoderContext.builder().build());
        }
        assertEquals(BsonDocument.parse("{a:[{b:5}]}"), encoded);
        try (var reader = new BsonDocumentReader(encoded)) {
            assertEquals(source, codec.decode(reader, DecoderContext.builder().build()));
        }

        final RuntimeException cyclicError = new IllegalStateException("Cannot encode value") {
            private static final long serialVersionUID = 1L;
            private boolean visited;

            @Override
            public synchronized Throwable getCause() {
                assertFalse(visited, "Repeated visit to the same exception");
                visited = true;
                return super.getCause();
            }
        };
        cyclicError.initCause(new IllegalArgumentException(cyclicError));
        final Bson failing = new Bson() {
            @Override
            public <TDocument> BsonDocument toBsonDocument(final Class<TDocument> documentClass, final CodecRegistry registry) {
                throw cyclicError;
            }
        };
        assertSame(cyclicError, assertThrows(IllegalStateException.class, () -> MongoDBBase.toJson(failing)));
    }

    @Test
    void toJsonIsolatesDepthStateAcrossReentrantCallsFailuresAndThreads() throws Exception {
        final Document cyclic = new Document("k", 1);
        cyclic.append("f", Filters.eq("w", cyclic));

        assertAll(() -> assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new Document("f", Filters.eq("r", new Reentrant(cyclic, "x"))))),
                () -> assertThrows(ParsingException.class, () -> MongoDBBase.toJson(Filters.eq("r", new Reentrant(cyclic, "x")))),
                () -> assertEquals("{\"f\": {\"r\": {\"a\": 1, \"b\": \"{\\\"inner\\\": {\\\"z\\\": 1}}\"}}}",
                        MongoDBBase.toJson(new Document("f", Filters.eq("r", new Reentrant(1, "x"))))));
        assertEquals("{\"x\": 1}", MongoDBBase.toJson(Filters.eq("x", 1)));

        assertThrows(RuntimeException.class, () -> MongoDBBase.toJson(new Document("f", Filters.eq("t", List.of(List.of(new Throwing()))))));
        assertThrows(RuntimeException.class, () -> MongoDBBase.toJson(Filters.eq("t", new Throwing())));
        assertEquals("{\"f\": {\"x\": 1}}", MongoDBBase.toJson(new Document("f", Filters.eq("x", 1))));

        final ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            final List<Future<Boolean>> results = new ArrayList<>();
            for (int i = 0; i < 16; i++) {
                final boolean cut = i % 2 == 0;
                results.add(pool.submit((Callable<Boolean>) () -> {
                    for (int j = 0; j < 5; j++) {
                        if (cut) {
                            assertThrows(ParsingException.class, () -> MongoDBBase.toJson(cyclic));
                        } else {
                            assertEquals("{\"f\": {\"x\": [1, 2]}}", MongoDBBase.toJson(new Document("f", Filters.eq("x", List.of(1, 2)))));
                        }
                    }
                    return true;
                }));
            }
            for (final Future<Boolean> result : results) {
                assertTrue(result.get());
            }
        } finally {
            pool.shutdownNow();
        }
    }

    // ---- toJson(BSONObject) & toJson(BasicDBObject) ----

    @Test
    void toJsonHandlesBsonObjectBasicDbObjectLazyDocumentsAndCycles() {
        final BasicBSONObject mapObject = new BasicBSONObject("name", "Ada");
        final BSONObject custom = mock(BSONObject.class);
        final Map<String, Object> asMap = Map.of("name", "Ada");
        when(custom.toMap()).thenReturn(asMap);
        assertEquals(N.toJson(mapObject), MongoDBBase.toJson(mapObject));
        assertEquals(N.toJson(asMap), MongoDBBase.toJson(custom));

        final BasicDBObject db = new BasicDBObject("f", Filters.eq("a", 1)).append("v", new BsonInt32(3));
        final BasicBSONObject bson = new BasicBSONObject("f", List.of(Filters.eq("a", 1)));
        assertAll(() -> assertEquals("{\"f\": {\"a\": 1}, \"v\": 3}", MongoDBBase.toJson(db)),
                () -> assertEquals("{\"f\": [{\"a\": 1}]}", MongoDBBase.toJson(bson)));

        final BasicBSONObject source = new BasicBSONObject("a", 1).append("d", new BasicBSONObject("x", 2))
                .append("l", List.of(1, new BasicBSONObject("y", 3)));
        final BSONObject lazy = new LazyBSONObject(new BasicBSONEncoder().encode(source), new LazyBSONCallback());
        final String expected = "{\"a\": 1, \"d\": {\"x\": 2}, \"l\": [1, {\"y\": 3}]}";
        assertEquals(expected, MongoDBBase.toJson(source));
        assertEquals(expected, MongoDBBase.toJson(lazy));
        assertEquals("{\"k\": " + expected + ", \"s\": [" + expected + "]}", MongoDBBase.toJson(new Document("k", lazy).append("s", List.of(lazy))));

        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new SelfReference()));
    }

    @Test
    void jsonCodecRegistryProviderTwoArgLookupDelegatesToThreeArgLookup() throws Exception {
        final Field registryField = MongoDBBase.class.getDeclaredField("JSON_CODEC_REGISTRY");
        registryField.setAccessible(true);
        final CodecRegistry jsonRegistry = (CodecRegistry) registryField.get(null);

        final Field providersField = jsonRegistry.getClass().getDeclaredField("codecProviders");
        providersField.setAccessible(true);
        @SuppressWarnings("unchecked")
        final List<CodecProvider> providers = (List<CodecProvider>) providersField.get(jsonRegistry);
        assertEquals(1, providers.size());

        final CodecProvider provider = providers.get(0);
        final Codec<String> stringCodec = provider.get(String.class, jsonRegistry);
        assertNotNull(stringCodec);
        assertInstanceOf(RepresentationConfigurable.class, stringCodec);

        final Codec<Integer> intCodec = provider.get(Integer.class, jsonRegistry);
        assertNotNull(intCodec);
        assertFalse(intCodec instanceof RepresentationConfigurable);
    }

    @Test
    void filterInputsAndSnapshotFilterCoverFallbackAndCodecValuePaths() throws Exception {
        // Public toJson paths for builderValues (non-snapshotted Bson + multiple snapshotted Bson children),
        // diamond-shared filters, BSONObject values inside driver filters, and non-collection Iterable encoder classes.
        final Bson shared = Filters.eq("a", 1);
        final Bson multiIn = Filters.in("x", List.of(new Document("k", 1), Filters.not(Filters.eq("p", 2)), Filters.not(Filters.eq("q", 3))));
        assertEquals(
                "{\"f\": {\"$and\": [{\"a\": 1}, {\"a\": 1}]}, \"m\": {\"x\": {\"$in\": [{\"k\": 1}, {\"p\": {\"$not\": {\"$eq\": 2}}}, {\"q\": {\"$not\": {\"$eq\": 3}}}]}}, \"b\": {\"db\": {\"y\": 4}}}",
                MongoDBBase
                        .toJson(new Document("f", Filters.and(shared, shared)).append("m", multiIn).append("b", Filters.eq("db", new BasicDBObject("y", 4)))));
        assertEquals("{\"r\": {\"values\": [1, 2]}}", MongoDBBase.toJson(new Document("r", new IterableValue(List.of(1, 2)))));

        // Exceeding MAX_JSON_DEPTH (256) on nested snapshotted filters hits snapshotFilter depth guard (L1381)
        Bson deepNot = Filters.eq("a", 1);
        for (int i = 0; i < 265; i++) {
            deepNot = Filters.not(deepNot);
        }
        final Bson tooDeepFilter = deepNot;
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new Document("f", tooDeepFilter)));

        // FilterInputs reflective fallback helpers
        final Class<?> filterInputsClass = Class.forName(MongoDBBase.class.getName() + "$FilterInputs");
        final Method fieldMethod = filterInputsClass.getDeclaredMethod("field", Class.class, String.class);
        fieldMethod.setAccessible(true);
        final Method hierarchyMethod = filterInputsClass.getDeclaredMethod("fieldFromHierarchy", Class.class, String.class);
        hierarchyMethod.setAccessible(true);
        final Method readMethod = filterInputsClass.getDeclaredMethod("read", Field.class, Bson.class);
        readMethod.setAccessible(true);

        assertNull(fieldMethod.invoke(null, java.net.URL.class, "protocol"));
        assertNull(hierarchyMethod.invoke(null, Object.class, "noSuchField"));
        assertNull(readMethod.invoke(null, null, shared));

        final Field privateField = InaccessibleFieldHolder.class.getDeclaredField("secret");
        assertNull(readMethod.invoke(null, privateField, shared));

        // JsonTraversal.copyFilter fallback branches on freshly-created local builder instances
        final Class<?> traversalClass = Class.forName(MongoDBBase.class.getName() + "$JsonTraversal");
        final Constructor<?> traversalCtor = traversalClass.getDeclaredConstructor();
        traversalCtor.setAccessible(true);
        final Method snapshotFilter = traversalClass.getDeclaredMethod("snapshotFilter", Bson.class, int.class);
        snapshotFilter.setAccessible(true);
        final Method codecValue = traversalClass.getDeclaredMethod("codecValue", Object.class, Class.class);
        codecValue.setAccessible(true);

        final Object traversal = traversalCtor.newInstance();
        final List<Integer> list = List.of(1, 2);
        assertSame(list, codecValue.invoke(traversal, list, Object.class));

        assertFallbackUnchanged(traversalCtor, snapshotFilter, withFilterInputField(filterInputsClass, "OPERATOR", Filters.in("x", List.of(1)), "$custom"));
        assertFallbackUnchanged(traversalCtor, snapshotFilter, withFilterInputField(filterInputsClass, "NAME", Filters.in("x", List.of(1)), null));
        assertFallbackUnchanged(traversalCtor, snapshotFilter, withFilterInputField(filterInputsClass, "OPERATOR", Filters.in("x", List.of(1)), null));
        assertFallbackUnchanged(traversalCtor, snapshotFilter, withFilterInputField(filterInputsClass, "VALUES", Filters.in("x", List.of(1)), null));
        assertFallbackUnchanged(traversalCtor, snapshotFilter, withFilterInputField(filterInputsClass, "NEGATED", Filters.not(Filters.eq("a", 1)), null));
        assertFallbackUnchanged(traversalCtor, snapshotFilter, withFilterInputField(filterInputsClass, "CONNECTIVE", Filters.or(Filters.eq("a", 1)), null));
        assertFallbackUnchanged(traversalCtor, snapshotFilter, withFilterInputField(filterInputsClass, "CONJUNCTS", Filters.and(Filters.eq("a", 1)), null));
        assertFallbackUnchanged(traversalCtor, snapshotFilter,
                withFilterInputField(filterInputsClass, "ELEM_MATCH_NAME", Filters.elemMatch("a", Filters.eq("b", 1)), null));
        assertFallbackUnchanged(traversalCtor, snapshotFilter,
                withFilterInputField(filterInputsClass, "ELEM_MATCH_FILTER", Filters.elemMatch("a", Filters.eq("b", 1)), null));
        assertFallbackUnchanged(traversalCtor, snapshotFilter,
                withFilterInputField(filterInputsClass, "ENCODING_NAME", Filters.eq("a", Filters.eq("b", 1)), null));
        assertFallbackUnchanged(traversalCtor, snapshotFilter,
                withFilterInputField(filterInputsClass, "COMPARISON_NAME", Filters.gt("a", Filters.eq("b", 1)), null));
        assertFallbackUnchanged(traversalCtor, snapshotFilter,
                withFilterInputField(filterInputsClass, "COMPARISON_OPERATOR", Filters.gt("a", Filters.eq("b", 1)), null));
        assertFallbackUnchanged(traversalCtor, snapshotFilter,
                withFilterInputField(filterInputsClass, "EACH_NAME", Updates.pushEach("a", List.of(1), new com.mongodb.client.model.PushOptions()), null));
        assertFallbackUnchanged(traversalCtor, snapshotFilter,
                withFilterInputField(filterInputsClass, "EACH_VALUES", Updates.pushEach("a", List.of(1), new com.mongodb.client.model.PushOptions()), null));
        assertFallbackUnchanged(traversalCtor, snapshotFilter,
                withFilterInputField(filterInputsClass, "EACH_OPTIONS", Updates.pushEach("a", List.of(1), new com.mongodb.client.model.PushOptions()), null));
        assertFallbackUnchanged(traversalCtor, snapshotFilter,
                withFilterInputField(filterInputsClass, "EACH_NAME", Updates.addEachToSet("a", List.of(1)), null));
        assertFallbackUnchanged(traversalCtor, snapshotFilter,
                withFilterInputField(filterInputsClass, "EACH_VALUES", Updates.addEachToSet("a", List.of(1)), null));
        assertFallbackUnchanged(traversalCtor, snapshotFilter,
                withFilterInputField(filterInputsClass, "EACH_OPERATOR", Updates.addEachToSet("a", List.of(1)), "$other"));
        assertFallbackUnchanged(traversalCtor, snapshotFilter,
                withFilterInputField(filterInputsClass, "PULL_ALL_NAME", Updates.pullAll("a", List.of(1)), null));
        assertFallbackUnchanged(traversalCtor, snapshotFilter,
                withFilterInputField(filterInputsClass, "PULL_ALL_VALUES", Updates.pullAll("a", List.of(1)), null));
        assertFallbackUnchanged(traversalCtor, snapshotFilter,
                withFilterInputField(filterInputsClass, "COMPOSITE_UPDATES", Updates.combine(Updates.set("a", 1)), null));
        assertFallbackUnchanged(traversalCtor, snapshotFilter,
                withFilterInputField(filterInputsClass, "UPDATE_NAME", Updates.set("a", Filters.eq("b", 1)), null));
        assertFallbackUnchanged(traversalCtor, snapshotFilter,
                withFilterInputField(filterInputsClass, "UPDATE_OPERATOR", Updates.set("a", Filters.eq("b", 1)), null));
        assertFallbackUnchanged(traversalCtor, snapshotFilter,
                withFilterInputField(filterInputsClass, "KEY_VALUE_NAME", Updates.set(Filters.eq("b", 1)), null));
        assertFallbackUnchanged(traversalCtor, snapshotFilter,
                withFilterInputField(filterInputsClass, "KEY_VALUE_VALUE", Updates.set(Filters.eq("b", 1)), null));
        assertFallbackUnchanged(traversalCtor, snapshotFilter,
                withFilterInputField(filterInputsClass, "STAGE_NAME", Aggregates.match(Filters.eq("a", 1)), null));
        assertFallbackUnchanged(traversalCtor, snapshotFilter,
                withFilterInputField(filterInputsClass, "STAGE_VALUE", Aggregates.match(Filters.eq("a", 1)), null));
    }

    private static void assertFallbackUnchanged(final Constructor<?> traversalCtor, final Method snapshotFilter, final Bson mutated) throws Exception {
        assertSame(mutated, snapshotFilter.invoke(traversalCtor.newInstance(), mutated, 1));
    }

    private static Bson withFilterInputField(final Class<?> filterInputsClass, final String constantName, final Bson target, final Object value)
            throws Exception {
        final Field constant = filterInputsClass.getDeclaredField(constantName);
        constant.setAccessible(true);
        final Field targetField = (Field) constant.get(null);
        targetField.set(target, value);
        return target;
    }

    private static final class InaccessibleFieldHolder {
        @SuppressWarnings("unused")
        private String secret = "hidden";
    }

    // ---- Helpers & Fixtures ----

    private static List<Object> onePassPlainList() {
        return new ArrayList<>(List.of(1, 2, 3)) {
            private static final long serialVersionUID = 1L;
            private boolean read;

            @Override
            public Iterator<Object> iterator() {
                assertFalse(read, "list iterated twice");
                read = true;
                return super.iterator();
            }
        };
    }

    private static List<Object> onePassBsonList() {
        return new ArrayList<>(List.of(1, new BsonInt32(2))) {
            private static final long serialVersionUID = 1L;
            private boolean read;

            @Override
            public Iterator<Object> iterator() {
                assertFalse(read, "list iterated twice");
                read = true;
                return super.iterator();
            }
        };
    }

    private static void assertSharedOnePassInput(final Function<List<Object>, Document> build) {
        final String expected = MongoDBBase.toJson(build.apply(new ArrayList<>(List.of(1, 2, 3))));
        assertEquals(expected, MongoDBBase.toJson(build.apply(onePassPlainList())));
    }

    private static Bson compoundFilter(final List<Object> values) {
        final Bson in = Filters.in("x", values);
        return Filters.or(Filters.and(in, Filters.nin("y", values)), Filters.nor(in, Filters.not(Filters.all("z", values))));
    }

    private static Object nestedLists(final int depth, final Object leaf) {
        Object value = leaf;
        for (int i = 0; i < depth; i++) {
            value = new ArrayList<>(List.of(value));
        }
        return value;
    }

    static final class OnePass extends AbstractCollection<Object> {
        private Iterator<Object> elements = List.<Object> of(1, 2, 3).iterator();

        @Override
        public Iterator<Object> iterator() {
            final Iterator<Object> result = elements;
            elements = Collections.emptyIterator();
            return result;
        }

        @Override
        public int size() {
            return 3;
        }
    }

    static final class CountingList extends ArrayList<Object> {
        private static final long serialVersionUID = 1L;
        final AtomicInteger iterators = new AtomicInteger();

        CountingList(final List<?> elements) {
            super(elements);
        }

        @Override
        public Iterator<Object> iterator() {
            iterators.incrementAndGet();
            return super.iterator();
        }
    }

    private static final class ChangingOrder<E> extends AbstractSet<E> {
        final List<E> values;
        int reads;

        ChangingOrder(final List<E> values) {
            this.values = values;
        }

        @Override
        public Iterator<E> iterator() {
            return (++reads % 2 == 1 ? values : values.reversed()).iterator();
        }

        @Override
        public int size() {
            return values.size();
        }
    }

    public record Reentrant(Object a, String b) {
        @Override
        public String b() {
            try {
                return MongoDBBase.toJson(new Document("inner", Filters.eq("z", 1)));
            } catch (final RuntimeException e) {
                return "inner failed: " + e.getClass().getSimpleName();
            }
        }
    }

    public static class Throwing {
        public String getName() {
            throw new IllegalStateException("getter failed");
        }

        public void setName(final String name) {
        }
    }

    public enum Color {
        RED
    }

    public record Rec(String name, int qty) {
    }

    public record OidRec(@BsonId @BsonRepresentation(BsonType.OBJECT_ID) String key, String name) {
    }

    public record IterableValue(Iterable<Object> values) {
    }

    public static class Bean {
        private String id;
        private Rec rec;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public Rec getRec() {
            return rec;
        }

        public void setRec(final Rec rec) {
            this.rec = rec;
        }
    }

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
}
