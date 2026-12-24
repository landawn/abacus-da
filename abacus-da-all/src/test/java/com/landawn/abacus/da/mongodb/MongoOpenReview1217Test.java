/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import org.bson.BsonDocument;
import org.bson.BsonString;
import org.bson.Document;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.util.Dataset;
import com.mongodb.BasicDBObject;
import com.mongodb.client.model.Aggregates;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;

public class MongoOpenReview1217Test {

    public record Box<T>(T value) {
    }

    public record Inner(Box<String> box) {
    }

    public record Root(Inner nested) {
    }

    public record Outer<T>(Box<T> box) {
    }

    public record Wrap(Outer<String> outer) {
    }

    @Test
    void legacyBuildersConvertNestedGenericRecords() {
        final Root root = new Root(new Inner(new Box<>("value")));
        final BsonDocument expected = Document.parse("{\"nested\": {\"box\": {\"value\": \"value\"}}}")
                .toBsonDocument(Document.class, MongoDBBase.codecRegistry);

        assertEquals(expected, new Document(MongoDBBase.toDBObject(root)).toBsonDocument(Document.class, MongoDBBase.codecRegistry));
        assertEquals(expected, new Document(MongoDBBase.toBSONObject(root)).toBsonDocument(Document.class, MongoDBBase.codecRegistry));
        assertEquals("{\"nested\": {\"box\": {\"value\": \"value\"}}}", MongoDBBase.toJson(MongoDBBase.toDBObject(root)));
        assertEquals("{\"nested\": {\"box\": {\"value\": \"value\"}}}", MongoDBBase.toJson(MongoDBBase.toBSONObject(root)));

        final Wrap wrap = new Wrap(new Outer<>(new Box<>("value")));
        final BsonDocument expectedWrap = Document.parse("{\"outer\": {\"box\": {\"value\": \"value\"}}}")
                .toBsonDocument(Document.class, MongoDBBase.codecRegistry);
        assertEquals(expectedWrap, new Document(MongoDBBase.toDBObject(wrap)).toBsonDocument(Document.class, MongoDBBase.codecRegistry));
        assertEquals(expectedWrap, new Document(MongoDBBase.toBSONObject(wrap)).toBsonDocument(Document.class, MongoDBBase.codecRegistry));
    }

    private static List<Object> onePassList() {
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

    private static void assertSharedInput(final Function<List<Object>, Document> build) {
        final String expected = MongoDBBase.toJson(build.apply(new ArrayList<>(List.of(1, 2, 3))));
        assertEquals(expected, MongoDBBase.toJson(build.apply(onePassList())));
    }

    @Test
    void toJsonSharesSinglePassValuesWithNestedFiltersAndUpdateBuilders() {
        assertSharedInput(shared -> new Document("a", shared).append("f", Filters.elemMatch("x", Filters.in("y", shared))));
        assertSharedInput(shared -> new Document("f", Filters.elemMatch("x", Filters.in("y", shared))).append("a", shared));
        assertSharedInput(shared -> new Document("a", shared).append("f", Filters.eq("x", Filters.in("y", shared))));
        assertSharedInput(shared -> new Document("a", shared).append("f", new BasicDBObject("x", Filters.elemMatch("y", Filters.in("z", shared)))));
        assertSharedInput(shared -> new Document("a", shared).append("stage", Aggregates.match(Filters.in("y", shared))));
        assertSharedInput(shared -> new Document("a", shared).append("u", Updates.pushEach("x", shared)));
        assertSharedInput(shared -> new Document("a", shared).append("u", Updates.addEachToSet("x", shared)));
        assertSharedInput(shared -> new Document("a", shared).append("u", Updates.pullAll("x", shared)));
        assertSharedInput(shared -> new Document("a", shared).append("u", Updates.pull("x", Filters.in("y", shared))));
        assertSharedInput(
                shared -> new Document("a", shared).append("u", Updates.combine(Updates.pushEach("x", shared), Updates.pull("y", Filters.in("z", shared)))));
    }

    @Test
    void duplicateAndCyclicFilterMapKeysAlwaysRaiseParsingException() {
        final IdentityHashMap<Object, Object> duplicates = new IdentityHashMap<>();
        duplicates.put("k", 1);
        duplicates.put(new String("k"), 2);

        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(Filters.eq("x", duplicates)));
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new Document("f", Filters.eq("x", duplicates))));
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(Filters.elemMatch("f", Filters.eq("x", duplicates))));

        final List<Object> cyclicKey = new ArrayList<>();
        cyclicKey.add(cyclicKey);
        final IdentityHashMap<Object, Object> cyclic = new IdentityHashMap<>();
        cyclic.put(cyclicKey, 1);

        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(Filters.eq("x", cyclic)));
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new Document("f", Filters.eq("x", cyclic))));
    }

    private static boolean hasCause(final Throwable error, final Class<? extends Throwable> type) {
        for (Throwable cause = error; cause != null; cause = cause.getCause()) {
            if (type.isInstance(cause)) {
                return true;
            }
        }

        return false;
    }

    @Test
    void nonStringBsonMapKeysAreRejectedWhereverTheDriverEncodesTheFilter() {
        final Map<BsonString, Object> map = Map.of(new BsonString("key"), 1);

        final RuntimeException direct = assertThrows(RuntimeException.class, () -> MongoDBBase.toJson(Filters.eq("a", map)));
        assertTrue(hasCause(direct, ClassCastException.class), direct.toString());

        final RuntimeException nested = assertThrows(RuntimeException.class, () -> MongoDBBase.toJson(new Document("f", Filters.eq("a", map))));
        assertTrue(hasCause(nested, ClassCastException.class), nested.toString());

        assertThrows(ClassCastException.class,
                () -> Filters.eq("a", map).toBsonDocument(BsonDocument.class, com.mongodb.MongoClientSettings.getDefaultCodecRegistry()));

        // Plain JSON map rendering still turns keys into JSON field names.
        assertEquals("{\"a\": {\"key\": 1}}", MongoDBBase.toJson(new Document("a", map)));
    }

    @Entity
    public static class EntityLongs extends ArrayList<Long> {
        private static final long serialVersionUID = 1L;

        public EntityLongs() {
        }

        public EntityLongs(final List<Long> values) {
            super(values);
        }
    }

    @Test
    void entityCollectionRowsRemainPositionalDatasetRows() {
        final EntityLongs row = new EntityLongs(List.of(1L, 2L));
        final Dataset result = MongoDBBase.extractData(List.of("first", "second"), List.of(row), EntityLongs.class);

        assertEquals(List.of(1L), result.getColumn("first"));
        assertEquals(List.of(2L), result.getColumn("second"));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of("first"), List.of(row), EntityLongs.class));
    }
}
