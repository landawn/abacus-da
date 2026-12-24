package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.AbstractCollection;
import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.GregorianCalendar;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;
import java.util.concurrent.atomic.AtomicInteger;

import org.bson.BasicBSONObject;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonType;
import org.bson.Document;
import org.bson.codecs.pojo.annotations.BsonId;
import org.bson.codecs.pojo.annotations.BsonProperty;
import org.bson.codecs.pojo.annotations.BsonRepresentation;
import org.bson.conversions.Bson;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.N;
import com.mongodb.BasicDBObject;
import com.mongodb.client.MongoIterable;
import com.mongodb.client.model.Filters;

/**
 * Fixes of an external review (2026-12-16c) of the 2026-12-16b round's {@link MongoDBBase} changes: {@code toJson} read every
 * collection twice and recursed without bound (findings 5 and 6), {@code toBSONObject}/{@code toDBObject} ignored the record
 * codec annotations of a nested record (8), {@code toList} and the Dataset paths read single-value rows ({@code ByteBuffer},
 * {@code TimeZone}, ...) as beans of their accessors (9), and the rejection message called the row's {@code toString} (10).
 */
public class MongoDBBaseFix1216cTest {

    // ---------------------------------------------------------------- finding 5: single traversal

    /** A collection whose elements can be iterated only once (a second iterator is empty). */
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

    /** A list counting the iterators it hands out. */
    static final class CountingList extends ArrayList<Object> {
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

    /** The preliminary scan for driver values exhausted a collection that can be iterated once: [1, 2, 3] was rendered []. */
    @Test
    void toJson_singlePassCollectionIsReadOnce() {
        assertAll(() -> assertEquals("{\"a\": [1, 2, 3]}", MongoDBBase.toJson(new Document("a", new OnePass()))),
                () -> assertEquals("{\"a\": [1, 2, 3], \"f\": {\"x\": 1}}",
                        MongoDBBase.toJson(new Document("a", new OnePass()).append("f", Filters.eq("x", 1)))),
                () -> assertEquals("{\"a\": [1, 2, 3]}", MongoDBBase.toJson(new BasicDBObject("a", new OnePass()))),
                () -> assertEquals("{\"a\": [1, 2, 3]}", MongoDBBase.toJson(new BasicBSONObject("a", new OnePass()))),
                () -> assertEquals("{\"a\": [[1, 2, 3]]}", MongoDBBase.toJson(new Document("a", List.of(new OnePass())))));
    }

    /** A list holding a driver value was iterated by the scan and again by the copy; now once (the copy is what N.toJson writes). */
    @Test
    void toJson_collectionHoldingDriverValueIsTraversedOnce() {
        final CountingList list = new CountingList(List.of(new BsonInt32(1), 2, 3));

        assertEquals("{\"a\": [1, 2, 3]}", MongoDBBase.toJson(new Document("a", list)));
        assertEquals(1, list.iterators.get());
    }

    @Test
    void toJson_readsListsAndSetsOnceEvenWhenSharedOrTheFirstBsonValueComesLast() {
        for (final Object last : List.of(3, new BsonInt32(3))) {
            final List<Object> values = List.of(1, 2, last);
            final List<Object> list = new ArrayList<>(values) {
                boolean read;

                @Override
                public Iterator<Object> iterator() {
                    assertFalse(read, "list iterated twice");
                    read = true;
                    return super.iterator();
                }
            };
            final Set<Object> set = new LinkedHashSet<>(values) {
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

    /** A second iterator need not return the same prefix, even when the contents never change. */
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

    @Test
    void toJson_preservesTheOriginalOrderOfUnorderedMapsAndSets() {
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
    void toJson_neverSilentlyMergesDistinctMapEntriesWhileTakingTheSnapshot() {
        final Map<String, Object> map = new IdentityHashMap<>();
        map.put(new String("same"), null);
        map.put(new String("same"), new BsonInt32(1));
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new Document("map", map)));
    }

    /** A document without driver values renders as N.toJson renders it, collections of every kind included. */
    @Test
    void toJson_plainDocumentRendersAsBefore() {
        final Document plain = new Document("s", "x").append("n", 1)
                .append("list", new ArrayList<>(List.of(1, List.of(2, 3), Map.of("k", "v"))))
                .append("set", new LinkedHashSet<>(List.of("a", "b")))
                .append("deque", new ArrayDeque<>(List.of(4, 5)))
                .append("array", new Object[] { 6, new Object[] { 7 } })
                .append("doc", new Document("inner", new LinkedHashMap<>(Map.of("z", 8))));

        assertEquals(N.toJson(plain), MongoDBBase.toJson(plain));
        assertEquals(N.toJson(plain), MongoDBBase.toJson(new BasicDBObject(plain)));

        // driver values anywhere are still decoded, the rest kept
        assertEquals("{\"a\": [1, 2, {\"x\": 3}], \"b\": [4, 5]}", MongoDBBase.toJson(
                new Document("a", new Object[] { 1, new BsonInt32(2), Filters.eq("x", 3) }).append("b", new ArrayDeque<>(List.of(new BsonInt32(4), 5)))));
    }

    // ---------------------------------------------------------------- finding 6: bounded recursion

    /** A document holding Filters.eq("w", document) (itself) overflowed the stack; N.toJson rejects a cycle with ParsingException. */
    @Test
    void toJson_cycleThroughDriverFilterIsRejected() {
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

        // the cut encoding leaves no state behind on the thread
        assertEquals("{\"f\": {\"x\": 1}}", MongoDBBase.toJson(new Document("f", Filters.eq("x", 1))));
        assertEquals("{\"x\": 1}", MongoDBBase.toJson(Filters.eq("x", 1)));
    }

    /** Plain cycles and cycles containing a BSON leaf both fail with a parsing error. */
    @Test
    void toJson_plainCycleIsRejected() {
        final Document self = new Document("k", 1);
        self.append("me", self);
        final List<Object> list = new ArrayList<>();
        list.add(new BsonInt32(1));
        list.add(list);

        assertAll(() -> assertTrue(assertThrows(ParsingException.class, () -> MongoDBBase.toJson(self)).getMessage().contains("circular")),
                () -> assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new Document("l", list))));
    }

    @Test
    void toJson_rejectsBranchingCyclesBeforeRevisitingTheirChildren() {
        // Bound the test's own work even if a regression starts exploring both branches down to the depth limit.
        final Document doc = new Document() {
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
    }

    @Test
    void toJson_boundsDirectBsonDocumentAndArrayDecoding() {
        final BsonDocument doc = new BsonDocument();
        doc.append("self", doc);
        final BsonArray array = new BsonArray();
        array.add(array);
        final BsonDocument withArray = new BsonDocument("array", array);
        final BsonDocument shared = new BsonDocument("v", new BsonInt32(1));

        assertAll(() -> assertThrows(ParsingException.class, () -> MongoDBBase.toJson(doc)),
                () -> assertThrows(ParsingException.class, () -> MongoDBBase.toJson(withArray)),
                () -> assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new Document("doc", doc))),
                () -> assertEquals("{\"a\": {\"v\": 1}, \"b\": {\"v\": 1}}", MongoDBBase.toJson(new BsonDocument("a", shared).append("b", shared))));
    }

    @Test
    void toJson_countsOnlyOpenBsonContainersAtTheDepthLimit() {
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
    }

    private static Object nestedLists(final int depth, final Object leaf) {
        Object value = leaf;

        for (int i = 0; i < depth; i++) {
            value = new ArrayList<>(List.of(value));
        }

        return value;
    }

    /** Deeply nested collections overflowed the stack in the scan (and in a filter's codecs); now ParsingException. */
    @Test
    void toJson_deepNestingIsRejected() {
        final Object deep = nestedLists(20_000, 1);

        assertAll(() -> assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new Document("d", deep))),
                () -> assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new Document("d", nestedLists(20_000, Filters.eq("x", 1))))),
                () -> assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new Document("f", Filters.eq("x", deep)))),
                () -> assertThrows(ParsingException.class, () -> MongoDBBase.toJson(Filters.eq("x", deep))),
                () -> assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new Document("d", nestedLists(300, 1)))));
    }

    /** Nesting N.toJson writes is still written, also inside a driver filter. */
    @Test
    void toJson_deepButAcceptedNestingIsRendered() {
        final String json = MongoDBBase.toJson(new Document("f", Filters.eq("x", nestedLists(250, 1))));

        assertTrue(json.startsWith("{\"f\": {\"x\": [[["), json);
        assertEquals(250, json.chars().filter(ch -> ch == '[').count());
        assertEquals(250, MongoDBBase.toJson(new Document("d", nestedLists(250, new BsonInt32(1)))).chars().filter(ch -> ch == '[').count());
    }

    // ---------------------------------------------------------------- finding 8: nested record codec annotations

    public record IdRec(@BsonId String key, String name) {
    }

    public record PropRec(String name, @BsonProperty("_id") String key) {
    }

    public record OidRec(String name, @BsonId @BsonRepresentation(BsonType.OBJECT_ID) String key) {
    }

    public record AliasRec(@BsonProperty("n") String name, int qty) {
    }

    public record PlainRec(String id, String name) {
    }

    public record DuplicateAlias(@BsonProperty("a") String first, @BsonProperty("a") String second) {
    }

    public record AliasAndName(@BsonProperty("second") String first, String second) {
    }

    public record DuplicateId(@BsonId String key, @BsonProperty("_id") String other) {
    }

    public record Conflicts(DuplicateAlias aliases, AliasAndName name, DuplicateId ids) {
    }

    @Test
    void legacyBuildersRejectConflictingRecordFieldsEvenForOmittedNullComponents() {
        for (final Conflicts bean : List.of(new Conflicts(new DuplicateAlias("one", "two"), null, null),
                new Conflicts(null, new AliasAndName(null, "two"), null), new Conflicts(null, null, new DuplicateId("one", "two")))) {
            final String duplicate = bean.aliases() != null ? "'a'" : bean.name() != null ? "'second'" : "'_id'";
            assertTrue(assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toBSONObject(bean)).getMessage().contains(duplicate));
            assertTrue(assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDBObject(bean)).getMessage().contains(duplicate));
        }
    }

    public static class Holding {
        private IdRec idRec;
        private PropRec propRec;
        private OidRec oidRec;
        private AliasRec aliasRec;
        private PlainRec plainRec;

        public IdRec getIdRec() {
            return idRec;
        }

        public void setIdRec(final IdRec idRec) {
            this.idRec = idRec;
        }

        public PropRec getPropRec() {
            return propRec;
        }

        public void setPropRec(final PropRec propRec) {
            this.propRec = propRec;
        }

        public OidRec getOidRec() {
            return oidRec;
        }

        public void setOidRec(final OidRec oidRec) {
            this.oidRec = oidRec;
        }

        public AliasRec getAliasRec() {
            return aliasRec;
        }

        public void setAliasRec(final AliasRec aliasRec) {
            this.aliasRec = aliasRec;
        }

        public PlainRec getPlainRec() {
            return plainRec;
        }

        public void setPlainRec(final PlainRec plainRec) {
            this.plainRec = plainRec;
        }
    }

    private static final String HEX = "507f1f77bcf86cd799439011";

    private static BsonDocument encoded(final Map<String, Object> map) {
        return new Document(map).toBsonDocument(Document.class, MongoDBBase.codecRegistry);
    }

    /**
     * toBSONObject/toDBObject kept a nested record's component names and values, where the codec registry writes the toDocument
     * of the same bean with the record codec: {@code @BsonId} and {@code @BsonProperty("_id")} as {@code _id} (first),
     * {@code @BsonProperty("n")} as {@code n}, and {@code @BsonRepresentation(OBJECT_ID)} as an ObjectId.
     */
    @SuppressWarnings("unchecked")
    @Test
    void toBSONObjectAndToDBObject_nestedRecordsFollowTheRecordCodec() {
        final Holding holding = new Holding();
        holding.setIdRec(new IdRec("k1", "n1"));
        holding.setPropRec(new PropRec("n2", "k2"));
        holding.setOidRec(new OidRec("n3", HEX));
        holding.setAliasRec(new AliasRec("n4", 4));
        holding.setPlainRec(new PlainRec("k5", "n5"));

        final BsonDocument expected = encoded(MongoDBBase.toDocument(holding));

        for (final Map<String, Object> map : List.<Map<String, Object>> of(MongoDBBase.toBSONObject(holding), MongoDBBase.toDBObject(holding))) {
            assertEquals(expected, encoded(map), map.getClass().getSimpleName());

            for (final String prop : List.of("idRec", "propRec", "oidRec", "aliasRec", "plainRec")) {
                // the same field order too (an embedded document's equality match is order-sensitive)
                assertEquals(new ArrayList<>(expected.getDocument(prop).keySet()), new ArrayList<>(((Map<String, Object>) map.get(prop)).keySet()), prop);
            }

            assertEquals(List.of("_id", "name"), new ArrayList<>(((Map<String, Object>) map.get("oidRec")).keySet()));
            assertEquals(new ObjectId(HEX), ((Map<String, Object>) map.get("oidRec")).get("_id"));
            assertEquals(Map.of("n", "n4", "qty", 4), map.get("aliasRec"));
            assertEquals(Map.of("id", "k5", "name", "n5"), map.get("plainRec"));
        }

        // an ObjectId representation of a value that is no ObjectId's hex digits fails, as the record codec fails
        final Holding bad = new Holding();
        bad.setOidRec(new OidRec("n", "not-hex"));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toBSONObject(bad));
    }

    /** The record codec is honored also inside a driver filter rendered by toJson (its String codec is left unwrapped). */
    @Test
    void toJson_recordWithObjectIdRepresentationInFilter() {
        assertEquals("{\"f\": {\"r\": {\"_id\": \"" + HEX + "\", \"name\": \"n\"}}}",
                MongoDBBase.toJson(new Document("f", Filters.eq("r", new OidRec("n", HEX)))));
    }

    // ---------------------------------------------------------------- finding 9: single-value rows are not beans

    @SuppressWarnings("unchecked")
    static <T> MongoIterable<T> iterable(final List<?> rows) {
        return (MongoIterable<T>) Proxy.newProxyInstance(MongoIterable.class.getClassLoader(), new Class<?>[] { MongoIterable.class },
                (proxy, method, args) -> {
                    if ("iterator".equals(method.getName()) || "cursor".equals(method.getName())) {
                        return new MongoIterableStubs.ListCursor<>(rows);
                    }

                    throw new UnsupportedOperationException(method.getName());
                });
    }

    public static class NameRow {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    private static List<Object> singleValues() {
        return List.of(ByteBuffer.wrap(new byte[] { 1, 2 }), TimeZone.getTimeZone("UTC"), new GregorianCalendar(2020, 0, 1), Holder.of("x"));
    }

    /** toList read a ByteBuffer row as {limit, position}, a TimeZone as {ID, rawOffset}, ...: now rejected as the BSON value rows are. */
    @Test
    void toList_singleValueRowRequestedAsMapOrBeanIsRejected() {
        for (final Object value : singleValues()) {
            for (final Class<?> target : List.of(Map.class, LinkedHashMap.class, BsonDocument.class, NameRow.class)) {
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable(List.of(value)), target),
                        value.getClass() + " as " + target.getSimpleName());
                assertTrue(e.getMessage().startsWith("Cannot convert document of class "), e.getMessage());
            }

            // also after a document row
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable(List.of(new Document("name", "a"), value)), Map.class));
        }

        // map and bean rows keep converting
        assertEquals("a", MongoDBBase.toList(iterable(List.of(new Document("name", "a"))), NameRow.class).get(0).getName());
    }

    /**
     * The Dataset paths read the same rows consistently: without selected names a single value cannot name columns
     * (a TimeZone became the columns ID and rawOffset), and with one selected column it is that column's cell, as an Integer
     * or a Binary row is (a TimeZone, and of a bean row type a ByteBuffer or a Holder, left the cell null).
     */
    @Test
    void extractData_singleValueRowsAreSingleCells() {
        for (final Object value : singleValues()) {
            for (final Class<?> target : List.of(Map.class, NameRow.class)) {
                final String label = value.getClass() + " as " + target.getSimpleName();
                final Dataset dataset = MongoDBBase.extractData(List.of("v"), List.of(value), target);

                assertEquals(List.of("v"), dataset.columnNames(), label);
                assertEquals(value, dataset.getColumn("v").get(0), label);
                assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of(value), target), label);
            }
        }

        assertEquals(5, MongoDBBase.extractData(List.of("v"), List.of(5), NameRow.class).getColumn("v").get(0));
    }

    // ---------------------------------------------------------------- finding 10: the rejection message

    /** The rejection message called the row's toString: a throwing one replaced the IllegalArgumentException, a cyclic one overflowed. */
    @Test
    void toList_rejectionMessageDoesNotCallRowToString() {
        final Object throwing = new Object() {
            @Override
            public String toString() {
                throw new IllegalStateException("toString failed");
            }
        };
        final List<Object> first = new ArrayList<>();
        final List<Object> second = new ArrayList<>();
        first.add(second);
        second.add(first);

        final IllegalArgumentException e1 = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable(List.of(throwing)), Map.class));
        final IllegalArgumentException e2 = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable(List.of(first)), Map.class));
        final IllegalArgumentException e3 = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable(List.of(first)), NameRow.class));

        assertAll(
                () -> assertTrue(
                        e1.getMessage().contains(throwing.getClass().getName().replace('$', '.')) || e1.getMessage().contains("MongoDBBaseFix1216cTest"),
                        e1.getMessage()),
                () -> assertEquals("Cannot convert document of class java.util.ArrayList to class: java.util.Map", e2.getMessage()),
                () -> assertTrue(e3.getMessage().endsWith("MongoDBBaseFix1216cTest.NameRow"), e3.getMessage()),
                () -> assertFalse(e2.getMessage().contains("[[")), () -> assertInstanceOf(IllegalArgumentException.class, e1));
    }
}
