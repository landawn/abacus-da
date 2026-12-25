package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Collection;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.Binary;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.ContinuableFuture;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.stream.Stream;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Projections;

public class AsyncMongoCollectionMappingTest extends AsyncMongoCollectionExecutorTestSupport {

    private static final Bson FILTER = Filters.eq("k", 1);
    private static final Date UTC_MIDNIGHT = new Date(LocalDate.of(2024, 3, 5).atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli());

    @Test
    public void testDecodedValueConversionsOnAsyncReadPaths() throws Exception {
        final AsyncExecutor realExecutor = new AsyncExecutor(1, 1, 0L, TimeUnit.SECONDS);

        try {
            final AsyncMongoCollectionExecutor entityAsync = new MongoCollectionExecutor(
                    MongoMappingFixtures.mockCollectionReturning(MongoMappingFixtures.entityDoc()), realExecutor).async();
            final AsyncMongoCollectionExecutor recordAsync = new MongoCollectionExecutor(
                    MongoMappingFixtures.mockCollectionReturning(MongoMappingFixtures.recordDoc()), realExecutor).async();
            final AsyncMongoCollectionExecutor boxAsync = new MongoCollectionExecutor(
                    MongoMappingFixtures.mockCollectionReturning(MongoMappingFixtures.longBoxDoc()), realExecutor).async();
            final AsyncMongoCollectionExecutor dayAsync = new MongoCollectionExecutor(
                    MongoMappingFixtures.mockCollectionReturning(MongoMappingFixtures.dayDoc()), realExecutor).async();
            final Bson filter = new Document();
            final Bson update = new Document("$set", new Document("x", 1));
            final Class<MongoMappingFixtures.MappedEntity> type = MongoMappingFixtures.MappedEntity.class;
            final Class<MongoMappingFixtures.MappedRecord> recordType = MongoMappingFixtures.MappedRecord.class;
            final Class<MongoMappingFixtures.LongBox> boxType = MongoMappingFixtures.LongBox.class;
            final LocalDate day = MongoMappingFixtures.LOCAL_DAY;

            assertAll(() -> MongoMappingFixtures.assertEntity("list", entityAsync.list(filter, type).get().get(0)),
                    () -> MongoMappingFixtures.assertEntity("findFirst", entityAsync.findFirst(filter, type).get().get()),
                    () -> MongoMappingFixtures.assertEntity("get(ObjectId)", entityAsync.get(new ObjectId(MongoMappingFixtures.OID_HEX), type).get().get()),
                    () -> {
                        try (Stream<MongoMappingFixtures.MappedEntity> stream = entityAsync.stream(filter, type).get()) {
                            MongoMappingFixtures.assertEntity("stream", stream.toList().get(0));
                        }
                    }, () -> MongoMappingFixtures.assertEntity("findOneAndUpdate", entityAsync.findOneAndUpdate(filter, update, type).get()),
                    () -> MongoMappingFixtures.assertEntityDataset("query(Bson, Class)", entityAsync.query(filter, type).get()),
                    () -> assertEquals(MongoMappingFixtures.expectedRecord(), recordAsync.list(filter, recordType).get().get(0), "record list"),
                    () -> assertEquals(MongoMappingFixtures.expectedRecord(), recordAsync.findFirst(filter, recordType).get().get(), "record findFirst"),
                    () -> assertEquals((Object) 9L, boxAsync.list(filter, boxType).get().get(0).getValue(), "LongBox list"),
                    () -> assertEquals((Object) 9L, boxAsync.findFirst(filter, boxType).get().get().getValue(), "LongBox findFirst"),
                    () -> assertEquals(day, entityAsync.queryForSingleValue("day", filter, LocalDate.class).get().get(), "queryForSingleValue LocalDate"),
                    () -> assertEquals(MongoMappingFixtures.LOCAL_TIME, entityAsync.queryForSingleValue("time", filter, LocalTime.class).get().get(),
                            "queryForSingleValue LocalTime"),
                    () -> assertEquals(day, entityAsync.queryForSingleNonNull("day", filter, LocalDate.class).get().get(), "queryForSingleNonNull LocalDate"),
                    () -> assertEquals(Arrays.asList(day), dayAsync.list(filter, LocalDate.class).get(), "single-field row list"));
        } finally {
            realExecutor.shutdown();
        }
    }

    @Test
    public void testSixArgListReadsArrayRowTypeFromSoleFieldWhileFindFirstIsPositional() throws Exception {
        final Document row = new Document("_id", 7).append("a", 1);
        final AsyncMongoCollectionExecutor async = asyncOverRows(Arrays.asList(row));

        assertAll(() -> assertArrayEquals(new Object[] { 1 }, async.list(List.of("a"), FILTER, null, 0, 10, Object[].class).get().get(0)),
                () -> assertArrayEquals(new Object[] { 1 }, async.list(Projections.include("a"), FILTER, null, 0, 10, Object[].class).get().get(0)),
                () -> assertArrayEquals(new Object[] { 7, 1 }, async.findFirst(List.of("a"), FILTER, null, Object[].class).get().get()));
    }

    @Test
    public void testSixArgListArrayRowTypeIdOnlyDocuments() throws Exception {
        final ObjectId id1 = new ObjectId();
        final ObjectId id2 = new ObjectId();

        final List<Object[]> mixed = asyncOverRows(Arrays.asList(new Document("_id", id1), new Document("_id", id2).append("a", 5)))
                .list(List.of("a"), FILTER, null, 0, 10, Object[].class)
                .get();
        final List<Object[]> idOnly = asyncOverRows(Arrays.asList(new Document("_id", id1), new Document("_id", id2)))
                .list(List.of("a"), FILTER, null, 0, 10, Object[].class)
                .get();

        assertAll(() -> assertNull(mixed.get(0)), () -> assertArrayEquals(new Object[] { 5 }, mixed.get(1)),
                () -> assertArrayEquals(new Object[] { id1 }, idOnly.get(0)), () -> assertArrayEquals(new Object[] { id2 }, idOnly.get(1)));
    }

    @Test
    public void testDelegatingListOverloadsFollowSixArgRowRules() throws Exception {
        final AsyncMongoCollectionExecutor singleField = asyncOverRows(Arrays.asList(new Document("_id", 1).append("a", 7)));

        assertAll(() -> assertArrayEquals(new Object[] { 7 }, singleField.list(FILTER, Object[].class).get().get(0)),
                () -> assertArrayEquals(new Object[] { 7 }, singleField.list(FILTER, 0, 10, Object[].class).get().get(0)),
                () -> assertArrayEquals(new Object[] { 7 }, singleField.list(List.of("a"), FILTER, Object[].class).get().get(0)),
                () -> assertArrayEquals(new Object[] { 7 }, singleField.list(List.of("a"), FILTER, 0, 10, Object[].class).get().get(0)),
                () -> assertArrayEquals(new Object[] { 7 }, singleField.list(List.of("a"), FILTER, null, Object[].class).get().get(0)),
                () -> assertArrayEquals(new Object[] { 7 }, singleField.list(Projections.include("a"), FILTER, null, Object[].class).get().get(0)),
                () -> assertEquals(List.of(7), singleField.list(FILTER, List.class).get().get(0)));

        final AsyncMongoCollectionExecutor twoFields = asyncOverRows(Arrays.asList(new Document("_id", 1).append("a", 7).append("b", 8)));
        final ExecutionException multiField = assertThrows(ExecutionException.class, () -> twoFields.list(FILTER, Object[].class).get());
        assertTrue(multiField.getCause() instanceof IllegalArgumentException, String.valueOf(multiField.getCause()));

        final AsyncMongoCollectionExecutor missingField = asyncOverRows(Arrays.asList(new Document("_id", 1), new Document("_id", 2).append("a", 5)));
        assertAll(() -> assertEquals(Arrays.asList(null, 5), missingField.list(List.of("a"), FILTER, Integer.class).get()),
                () -> assertEquals(Arrays.asList(null, 5), missingField.list(List.of("a"), FILTER, 0, 10, Integer.class).get()),
                () -> assertEquals(Arrays.asList(null, 5), missingField.list(List.of("a"), FILTER, null, Integer.class).get()));
    }

    @Test
    public void testQueryForSingleValueReadsEmbeddedDocumentAsBean() throws Exception {
        final Document meta = new Document("nums", Arrays.asList(1, 2)).append("day", UTC_MIDNIGHT).append("data", new Binary(new byte[] { 1, 2 }));
        final AsyncMongoCollectionExecutor async = asyncOverRows(
                Arrays.asList(new Document("_id", new ObjectId()).append("meta", meta).append("outer", new Document("meta", meta))));

        assertAll(() -> assertMeta("queryForSingleValue", async.queryForSingleValue("meta", FILTER, Meta.class).get().get()),
                () -> assertMeta("queryForSingleNonNull", async.queryForSingleNonNull("meta", FILTER, Meta.class).get().get()),
                () -> assertMeta("dotted path", async.queryForSingleValue("outer.meta", FILTER, Meta.class).get().get()));
    }

    @Test
    public void testQueryForSingleValueReadsArrayOfEmbeddedDocumentsAsBeanArray() throws Exception {
        final Document meta = new Document("nums", Arrays.asList(1, 2)).append("day", UTC_MIDNIGHT).append("data", new Binary(new byte[] { 1, 2 }));
        final AsyncMongoCollectionExecutor async = asyncOverRows(Arrays.asList(new Document("_id", new ObjectId()).append("metas", Arrays.asList(meta, meta))));

        final Meta[] single = async.queryForSingleValue("metas", FILTER, Meta[].class).get().get();
        final Meta[] nonNull = async.queryForSingleNonNull("metas", FILTER, Meta[].class).get().get();

        assertAll(() -> assertEquals(2, single.length), () -> assertMeta("queryForSingleValue element 0", single[0]),
                () -> assertMeta("queryForSingleValue element 1", single[1]), () -> assertEquals(2, nonNull.length),
                () -> assertMeta("queryForSingleNonNull element 0", nonNull[0]));
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testQueryDottedSelectNameThroughAsyncFillsNestedColumn() throws Exception {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final FindIterable<Document> findIterable = mock(FindIterable.class);
        when(collection.find(any(Bson.class))).thenReturn(findIterable);
        when(findIterable.projection(any())).thenReturn(findIterable);
        when(findIterable.sort(any())).thenReturn(findIterable);
        when(findIterable.skip(anyInt())).thenReturn(findIterable);
        when(findIterable.limit(anyInt())).thenReturn(findIterable);
        final List<Document> rows = new CopyOnWriteArrayList<>(Arrays.asList(
                new Document("_id", 1).append("name", "n1").append("address", new Document("city", "Paris")), new Document("_id", 2).append("name", "n2")));
        doAnswer(invocation -> {
            final Collection<Object> target = invocation.getArgument(0);
            target.addAll(rows);
            return target;
        }).when(findIterable).into(any());
        MongoIterableStubs.stubRows(findIterable, rows);

        final AsyncExecutor realExecutor = new AsyncExecutor(1, 1, 0L, TimeUnit.SECONDS);

        try {
            final AsyncMongoCollectionExecutor async = new MongoCollectionExecutor(collection, realExecutor).async();
            final List<String> names = Arrays.asList("name", "address.city");
            final Bson filter = new Document();
            final Bson sort = new Document("_id", 1);

            for (final ContinuableFuture<Dataset> future : Arrays.asList(async.query(names, filter, Map.class),
                    async.query(names, filter, 1, 5, Document.class), async.query(names, filter, sort, Map.class),
                    async.query(names, filter, sort, 1, 5, Map.class))) {
                final Dataset ds = future.get();
                assertEquals(names, ds.columnNames());
                assertEquals(Arrays.asList("n1", "n2"), ds.getColumn("name"));
                assertEquals(Arrays.asList("Paris", null), ds.getColumn("address.city"));
            }

            rows.add(new Document("_id", 3).append("name", "n3").append("address", Arrays.asList(new Document("city", "Rome"))));
            final ExecutionException e = assertThrows(ExecutionException.class, () -> async.query(names, filter, sort, 0, 5, Map.class).get());
            assertInstanceOf(ClassCastException.class, e.getCause());
        } finally {
            realExecutor.shutdown();
        }
    }

    // ---- Helpers and fixtures ----

    @SuppressWarnings("unchecked")
    private AsyncMongoCollectionExecutor asyncOverRows(final List<Document> rows) {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final FindIterable<Document> findIterable = mock(FindIterable.class);
        when(collection.find(any(Bson.class))).thenReturn(findIterable);
        when(findIterable.projection(any())).thenReturn(findIterable);
        when(findIterable.sort(any())).thenReturn(findIterable);
        when(findIterable.skip(anyInt())).thenReturn(findIterable);
        when(findIterable.limit(anyInt())).thenReturn(findIterable);
        when(findIterable.first()).thenReturn(rows.isEmpty() ? null : rows.get(0));
        MongoIterableStubs.stubRows(findIterable, rows);
        return new AsyncMongoCollectionExecutor(new MongoCollectionExecutor(collection, directExecutor), directExecutor);
    }

    private static void assertMeta(final String label, final Meta meta) {
        assertAll(label, () -> assertEquals(Long.class, ((List<?>) meta.getNums()).get(0).getClass()),
                () -> assertEquals(Arrays.asList(1L, 2L), meta.getNums()), () -> assertEquals(LocalDate.of(2024, 3, 5), meta.getDay()),
                () -> assertArrayEquals(new byte[] { 1, 2 }, meta.getData()));
    }

    public static class Meta {
        private List<Long> nums;
        private LocalDate day;
        private byte[] data;

        public List<Long> getNums() {
            return nums;
        }

        public void setNums(final List<Long> nums) {
            this.nums = nums;
        }

        public LocalDate getDay() {
            return day;
        }

        public void setDay(final LocalDate day) {
            this.day = day;
        }

        public byte[] getData() {
            return data;
        }

        public void setData(final byte[] data) {
            this.data = data;
        }
    }
}
