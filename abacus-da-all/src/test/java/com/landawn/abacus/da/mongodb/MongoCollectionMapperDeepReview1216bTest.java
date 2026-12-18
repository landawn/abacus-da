package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.Binary;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.util.u.Optional;
import com.landawn.abacus.util.stream.Stream;
import com.mongodb.client.AggregateIterable;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Aggregates;
import com.mongodb.client.model.Filters;

/**
 * Deep review 2026-12-16b of the blocking {@link MongoCollectionMapper} (slice S14). The mapper is pure delegation plus its own
 * {@code distinct} pipeline; these tests pin the delegation (the mapped type reaches every read path), the distinct pipeline per
 * row type and its eager validation, and the two Javadoc statements corrected in this round: {@code list} rejects a document with
 * several non-{@code _id} fields for an object-array or {@link Collection} type too, and a Dataset {@code query} that matches
 * nothing has no columns. Uses a {@link Proxy}-based collection fake (no Mockito).
 */
public class MongoCollectionMapperDeepReview1216bTest {

    private static final Bson FILTER = Filters.eq("k", 1);

    public static class Item {
        private String id;
        private String name;
        private int qty;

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

        public int getQty() {
            return qty;
        }

        public void setQty(final int qty) {
            this.qty = qty;
        }
    }

    /** Records what the executor sends to the collection and serves fixed rows to find and aggregate. */
    static final class Fake {
        final List<Document> rows;
        final AtomicReference<List<? extends Bson>> pipeline = new AtomicReference<>();
        final List<String> calls = new ArrayList<>();

        Fake(final List<Document> rows) {
            this.rows = rows;
        }

        @SuppressWarnings("unchecked")
        private <T> T iterable(final Class<T> type) {
            return (T) Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] { type }, (proxy, method, args) -> {
                switch (method.getName()) {
                    case "projection", "sort", "skip", "limit":
                        return proxy;
                    case "iterator", "cursor":
                        return new MongoIterableStubs.ListCursor<>(rows);
                    case "first":
                        return rows.isEmpty() ? null : rows.get(0);
                    case "into":
                        ((Collection<Object>) args[0]).addAll(rows);
                        return args[0];
                    default:
                        throw new UnsupportedOperationException(method.getName());
                }
            });
        }

        @SuppressWarnings("unchecked")
        <T> MongoCollectionMapper<T> mapper(final Class<T> type) {
            final MongoCollection<Document> collection = (MongoCollection<Document>) Proxy.newProxyInstance(MongoCollection.class.getClassLoader(),
                    new Class<?>[] { MongoCollection.class }, (proxy, method, args) -> {
                        calls.add(method.getName());
                        switch (method.getName()) {
                            case "aggregate":
                                pipeline.set((List<? extends Bson>) args[0]);
                                return iterable(AggregateIterable.class);
                            case "find":
                                return iterable(FindIterable.class);
                            case "getNamespace":
                                return null;
                            default:
                                throw new UnsupportedOperationException(method.getName());
                        }
                    });

            return new MongoCollectionMapper<>(new MongoCollectionExecutor(collection, MongoDBBase.DEFAULT_ASYNC_EXECUTOR), type);
        }
    }

    private static final Document GROUP_A_B = new Document("$group", new Document("_id", "$a.b"));
    private static final Document PROJECT_A_B = new Document("$project", new Document("_id", 0).append("a.b", "$_id"));
    private static final Document NON_NULL_KEY = new Document("$match",
            new Document("$expr", new Document("$ne", java.util.Arrays.asList(new Document("$ifNull", java.util.Arrays.asList("$_id", null)), null))));

    /**
     * Pins the corrected {@code list} {@code @throws}: like a scalar type, an object-array or {@link Collection} mapped type is read
     * from the document's sole non-{@code _id} field, so a document with two such fields is rejected with
     * {@link IllegalArgumentException} (the Javadoc named only "a scalar result type"), while {@code findFirst} reads the same
     * document positionally.
     */
    @Test
    public void testListRejectsSeveralFieldsForObjectArrayAndCollectionTypes() {
        final Fake fake = new Fake(List.of(new Document("_id", 1).append("a", 1).append("b", 2)));
        final MongoCollectionMapper<Object[]> arrays = fake.mapper(Object[].class);
        final MongoCollectionMapper<List> lists = fake.mapper(List.class);

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> arrays.list(FILTER)),
                () -> assertThrows(IllegalArgumentException.class, () -> arrays.list(FILTER, 0, 10)),
                () -> assertThrows(IllegalArgumentException.class, () -> arrays.list(new Document("a", 1).append("b", 1), FILTER, null)),
                () -> assertThrows(IllegalArgumentException.class, () -> lists.list(FILTER)),
                () -> assertArrayEquals(new Object[] { 1, 1, 2 }, arrays.findFirst(FILTER).get()));

        final Fake single = new Fake(List.of(new Document("_id", 1).append("a", List.of(1, 2))));
        assertArrayEquals(new Object[] { 1, 2 }, single.mapper(Object[].class).list(FILTER).get(0));
    }

    /** Pins the corrected {@code query} {@code @return}: no match yields an empty Dataset without columns, even for a bean type. */
    @Test
    public void testQueryWithoutMatchHasNoColumns() {
        final MongoCollectionMapper<Item> empty = new Fake(List.of()).mapper(Item.class);
        final MongoCollectionMapper<Item> one = new Fake(List.of(new Document("_id", "x").append("name", "n"))).mapper(Item.class);

        assertAll(() -> assertEquals(List.of(), empty.query(FILTER).columnNames()), () -> assertEquals(List.of(), empty.query(FILTER, 0, 5).columnNames()),
                () -> assertEquals(List.of(), empty.query(new Document("name", 1), FILTER, null).columnNames()),
                () -> assertEquals(List.of(), empty.query(new Document("name", 1), FILTER, null, 0, 5).columnNames()),
                // with returned documents a bean type has every property as a column, also with a Bson projection (class example)
                () -> assertEquals(List.of("id", "name", "qty"), one.query(new Document("name", 1), FILTER, null).columnNames()),
                // the Collection overloads keep the selected names
                () -> assertEquals(List.of("name"), empty.query(List.of("name"), FILTER).columnNames()));
    }

    /** A bean whose fields are initialized: an unfetched property keeps that value, see {@link #testQueryUnfetchedColumnsHoldNewBeanValues()}. */
    public static class InitializedItem {
        private String name;
        private String status = "active";
        private int qty = 7;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public String getStatus() {
            return status;
        }

        public void setStatus(final String status) {
            this.status = status;
        }

        public int getQty() {
            return qty;
        }

        public void setQty(final int qty) {
            this.qty = qty;
        }
    }

    /**
     * Pins the corrected class example of {@code query(Bson, Bson, Bson)} (review 2026-12-16c, finding 11): it promised that
     * the unfetched properties of a bean row type are {@code null} columns, but an unfetched property holds the value a new
     * bean has: {@code 0} for an unfetched primitive, the field's initializer for an initialized field, {@code null} only for
     * an uninitialized reference.
     */
    @Test
    public void testQueryUnfetchedColumnsHoldNewBeanValues() {
        final com.landawn.abacus.util.Dataset items = new Fake(List.of(new Document("_id", "x").append("name", "n"))).mapper(Item.class)
                .query(new Document("name", 1), FILTER, null);
        final com.landawn.abacus.util.Dataset initialized = new Fake(List.of(new Document("_id", "x").append("name", "n"))).mapper(InitializedItem.class)
                .query(new Document("name", 1), FILTER, null);

        assertAll(() -> assertEquals(List.of("id", "name", "qty"), items.columnNames()), () -> assertEquals(1, items.size()),
                () -> assertEquals("x", items.getColumn("id").get(0)), () -> assertEquals("n", items.getColumn("name").get(0)),
                // unfetched primitive: 0, not null
                () -> assertEquals(Integer.valueOf(0), items.getColumn("qty").get(0)),
                () -> assertEquals(List.of("name", "qty", "status"), initialized.columnNames().stream().sorted().toList()),
                () -> assertEquals("n", initialized.getColumn("name").get(0)),
                // unfetched initialized fields keep their initializers
                () -> assertEquals("active", initialized.getColumn("status").get(0)),
                () -> assertEquals(Integer.valueOf(7), initialized.getColumn("qty").get(0)));
    }

    /** The mapper's own distinct pipeline: single-value types read the group key directly, others get a $project of the field. */
    @Test
    public void testDistinctPipelinePerRowType() {
        final Fake fake = new Fake(List.of());

        for (final Class<?> type : new Class<?>[] { String.class, Binary.class, Integer.class }) {
            fake.mapper(type).distinct("a.b").close();
            assertEquals(List.of(GROUP_A_B), fake.pipeline.get(), type.getName());
        }

        // a single-value type whose default is not null skips the null group instead of converting it to that default
        for (final Class<?> type : new Class<?>[] { int.class, Optional.class }) {
            fake.mapper(type).distinct("a.b").close();
            assertEquals(List.of(GROUP_A_B, NON_NULL_KEY), fake.pipeline.get(), type.getName());
        }

        for (final Class<?> type : new Class<?>[] { Item.class, Document.class, Object[].class, Map.class, Object.class }) {
            fake.mapper(type).distinct("a.b").close();
            assertEquals(List.of(GROUP_A_B, PROJECT_A_B), fake.pipeline.get(), type.getName());
        }

        fake.mapper(String.class).distinct("a.b", FILTER).close();
        assertEquals(List.of(Aggregates.match(FILTER).toBsonDocument(), GROUP_A_B.toBsonDocument()),
                fake.pipeline.get().stream().map(Bson::toBsonDocument).toList());
    }

    /** distinct validates its arguments before any collection call, like the executor's native distinct. */
    @Test
    public void testDistinctValidatesEagerly() {
        final Fake fake = new Fake(List.of());
        final MongoCollectionMapper<String> mapper = fake.mapper(String.class);

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> mapper.distinct(null)),
                () -> assertThrows(IllegalArgumentException.class, () -> mapper.distinct("")),
                () -> assertThrows(IllegalArgumentException.class, () -> mapper.distinct("a..b")),
                () -> assertThrows(IllegalArgumentException.class, () -> mapper.distinct("$a")),
                () -> assertThrows(IllegalArgumentException.class, () -> mapper.distinct("a", null)),
                () -> assertThrows(IllegalArgumentException.class, () -> mapper.distinct(null, FILTER)));
        assertEquals(List.of(), fake.calls);
    }

    /** Every read path converts with the mapped type (the String id property receives {@code _id}). */
    @Test
    public void testReadPathsUseMappedType() {
        final ObjectId oid = new ObjectId("507f1f77bcf86cd799439011");
        final Fake fake = new Fake(List.of(new Document("_id", oid).append("name", "n").append("qty", 3)));
        final MongoCollectionMapper<Item> mapper = fake.mapper(Item.class);

        final List<Item> items = new ArrayList<>();
        items.add(mapper.get(oid).get());
        items.add(mapper.get(oid.toHexString(), List.of("name", "qty")).get());
        items.add(mapper.gett(oid));
        items.add(mapper.findFirst(FILTER).get());
        items.add(mapper.findFirst((Collection<String>) null, FILTER, null).get());
        items.addAll(mapper.list(FILTER));
        items.addAll(mapper.list(List.of("name", "qty"), FILTER, null, 0, 5));

        try (Stream<Item> s = mapper.stream(FILTER)) {
            items.addAll(s.toList());
        }

        try (Stream<Item> s = mapper.aggregate(List.of(Aggregates.match(FILTER)))) {
            items.addAll(s.toList());
        }

        items.add(mapper.query(FILTER).getRow(0, Item.class));

        assertEquals(10, items.size());
        for (final Item item : items) {
            assertAll(() -> assertEquals(oid.toHexString(), item.getId()), () -> assertEquals("n", item.getName()), () -> assertEquals(3, item.getQty()));
        }

        // distinct on a bean type surfaces the projected key on the matching property
        final Fake grouped = new Fake(List.of(new Document("name", "x"), new Document("name", null)));
        try (Stream<Item> s = grouped.mapper(Item.class).distinct("name")) {
            final List<Item> distinct = s.toList();
            assertEquals(2, distinct.size());
            assertEquals("x", distinct.get(0).getName());
            assertEquals(null, distinct.get(1).getName());
        }
    }

    /** A Document mapper's aggregate and distinct return the raw driver documents unchanged. */
    @Test
    public void testDocumentMapperReturnsDocumentsAsIs() {
        final Document row = new Document("a", new Document("b", 1));
        final Fake fake = new Fake(List.of(row));

        try (Stream<Document> s = fake.mapper(Document.class).distinct("a.b")) {
            assertSame(row, s.first().get());
        }

        try (Stream<Object> s = fake.mapper(Object.class).aggregate(List.of())) {
            assertSame(row, s.first().get());
        }

        assertTrue(fake.calls.stream().allMatch("aggregate"::equals));
    }
}
