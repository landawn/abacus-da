package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import java.util.AbstractList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.PriorityQueue;
import java.util.SequencedCollection;
import java.util.SequencedMap;
import java.util.SequencedSet;
import java.util.concurrent.PriorityBlockingQueue;
import java.util.concurrent.TimeUnit;

import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.ImmutableBiMap;
import com.mongodb.MongoException;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.MongoIterable;
import com.mongodb.client.model.Projections;

class MongoDocumentBoundaryTest {

    @Test
    @SuppressWarnings({ "unchecked", "deprecation" }) // The iterator retained after close is the behavior under test.
    void closingAStreamAlsoDetachesItsIteratorFromTheCursor() {
        final MongoCursor<Document> cursor = mock(MongoCursor.class);
        final var stream = MongoDBBase.stream(cursor);
        final var iterator = stream.iterator();

        stream.close();
        assertFalse(iterator.hasNext());
        assertThrows(NoSuchElementException.class, iterator::next);
        verify(cursor).close();
        verifyNoMoreInteractions(cursor);
    }

    @Test
    @SuppressWarnings("unchecked")
    void repeatedCursorFailureOnCloseDoesNotMaskTheReadFailure() {
        final MongoException failure = new MongoException("cursor failed");
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final FindIterable<Document> found = mock(FindIterable.class, RETURNS_SELF);
        final MongoCursor<Document> cursor = mock(MongoCursor.class);
        when(collection.find(any(Bson.class))).thenReturn(found);
        when(found.iterator()).thenReturn(cursor);
        when(cursor.hasNext()).thenReturn(true);
        when(cursor.next()).thenThrow(failure);
        doThrow(failure).when(cursor).close();

        final var executor = new MongoCollectionExecutor(collection, new AsyncExecutor(Runnable::run));
        assertSame(failure, assertThrows(MongoException.class, () -> MongoDBBase.toList(found, Document.class)));
        assertSame(failure, assertThrows(MongoException.class, () -> MongoDBBase.extractData(found)));
        assertSame(failure, assertThrows(MongoException.class, () -> executor.query(new Document())));
        assertEquals(0, failure.getSuppressed().length);
        verify(cursor, times(3)).close();
    }

    @Test
    void aSingleBooleanPairUsesTheSameOverloadAsOtherFieldValues() {
        assertEquals(new Document("enabled", true), MongoDBBase.toDocument("enabled", true));
        assertEquals(new Document("enabled", false), MongoDBBase.toDocument("enabled", false));
    }

    @Test
    void allDocumentFormatsRejectInvalidMapKeysBeforeEncoding() {
        final Map<String, Integer> duplicate = new IdentityHashMap<>();
        duplicate.put(new String("x"), 1);
        duplicate.put(new String("x"), 2);
        for (final Map<?, ?> fields : List.of(Map.of(17, "a"), new Document(null, "b"), duplicate)) {
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDocument(fields));
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toBSONObject(fields));
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDBObject(fields));
        }
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    void malformedDocumentKeysAndMixedUpdatesAreRejectedBeforeSendingWrites() {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final MongoCollectionExecutor executor = new MongoCollectionExecutor(collection, new AsyncExecutor(Runnable::run));
        final Document filter = new Document("key", 1);
        final Document invalid = new Document((Map) Map.of(17, "v"));
        final Document set = new Document("enabled", true);
        final Map<String, Object> mixed = new LinkedHashMap<>();
        mixed.put("_id", null);
        mixed.put("$set", set);

        for (final Object update : List.of(invalid, mixed, new Object[] { "$set", set, "_id", null })) {
            assertThrows(IllegalArgumentException.class, () -> executor.updateOne(filter, update));
            assertThrows(IllegalArgumentException.class, () -> executor.updateMany(filter, List.of(update)));
        }

        verifyNoInteractions(collection);
        assertEquals(2, mixed.size());
        assertEquals(new Document("$set", set), MongoDBBase.toDocument(mixed));
    }

    @Test
    void directColumnExtractionKeepsNestedValuesAndMissingCellsInPlace() {
        final Document nested = new Document("x", 7);
        final List<Document> rows = Arrays.asList(new Document("v", nested), null, new Document(), new Document("v", List.of(1, 2)));
        final List<Object> expected = Arrays.asList(nested, null, null, List.of(1, 2));
        assertEquals(expected, MongoDBBase.extractData(List.of("v"), rows, Object.class).getColumn("v"));
        assertEquals(expected, MongoDBBase.extractData(rows, Object.class).getColumn("v"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void rawQueriesReadEachDocumentBeforeAdvancingAndPadSparseColumns() throws Exception {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final FindIterable<Document> found = mock(FindIterable.class, RETURNS_SELF);
        when(collection.find(any(Bson.class))).thenReturn(found);
        final var executor = new MongoCollectionExecutor(collection, new AsyncExecutor(Runnable::run));
        final var cursors = MongoIterableStubs.stubRows(found, new AbstractList<Document>() {
            // Reusing one instance exposes collectors that hold documents until the cursor has advanced.
            private final Document row = new Document();

            @Override
            public Document get(final int index) {
                row.clear();
                return switch (index) {
                    case 0 -> row.append("first", 1);
                    case 1 -> row;
                    case 2 -> row.append("nested", new Document("value", 3));
                    case 3 -> row.append("first", 4).append("last", 5);
                    default -> throw new IndexOutOfBoundsException();
                };
            }

            @Override
            public int size() {
                return 4;
            }
        });

        final Document filter = new Document();
        final Dataset inferred = executor.query(filter);
        assertEquals(List.of("first", "nested", "last"), inferred.columnNames());
        assertEquals(Arrays.asList(1, null, null, 4), inferred.getColumn("first"));
        assertEquals(Arrays.asList(null, null, new Document("value", 3), null), inferred.getColumn("nested"));
        assertEquals(Arrays.asList(null, null, null, 5), inferred.getColumn("last"));

        final List<String> names = List.of("nested.value", "first");
        final Dataset selected = executor.async().query(names, filter, Map.class).get(5, TimeUnit.SECONDS);
        assertEquals(names, selected.columnNames());
        assertEquals(Arrays.asList(null, null, 3, null), selected.getColumn("nested.value"));
        assertEquals(inferred.getColumn("first"), selected.getColumn("first"));
        assertEquals(2, cursors.size());
        assertTrue(cursors.stream().allMatch(MongoIterableStubs.ListCursor::isClosed));
    }

    @Test
    @SuppressWarnings("unchecked")
    void rawQueriesPreferCursorFailuresAndRetainTheMapDatasetValidationRules() {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final FindIterable<Document> found = mock(FindIterable.class, RETURNS_SELF);
        when(collection.find(any(Bson.class))).thenReturn(found);
        final var executor = new MongoCollectionExecutor(collection, new AsyncExecutor(Runnable::run));
        final Document filter = new Document();

        final Document malformed = new Document("a", 1);
        final Document valid = new Document("a", new Document("b", 2));
        final var cursors = MongoIterableStubs.stubRows(found, List.of(malformed, valid, MongoIterableStubs.CURSOR_FAILURE));
        assertThrows(MongoException.class, () -> executor.query(List.of("a.b"), filter, Map.class));
        assertTrue(cursors.get(0).isClosed());

        final var completed = MongoIterableStubs.stubRows(found, List.of(malformed, valid));
        assertThrows(ClassCastException.class, () -> executor.query(List.of("a.b"), filter, Map.class));
        assertEquals(2, completed.getFirst().rowsRead());
        assertTrue(completed.getFirst().isClosed());

        MongoIterableStubs.stubRows(found, List.of(new Document()));
        assertThrows(IllegalArgumentException.class, () -> executor.query(filter));
        MongoIterableStubs.stubRows(found, Arrays.asList(null, new Document("x", 1)));
        assertThrows(IllegalArgumentException.class, () -> executor.query(filter));
        assertEquals(Arrays.asList(null, 1), executor.query(List.of("x"), filter, Document.class).getColumn("x"));
        MongoIterableStubs.stubRows(found, Arrays.asList((Document) null));
        assertEquals(0, executor.query(filter).size());
    }

    @Test
    @SuppressWarnings("unchecked")
    void scalarProjectionsDistinguishRepeatedAndDistinctFieldsAndEmptyQueriesRetainTheirSchema() {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final FindIterable<Document> found = mock(FindIterable.class, RETURNS_SELF);
        when(collection.find(any(Bson.class))).thenReturn(found);
        final var executor = new MongoCollectionExecutor(collection, new AsyncExecutor(Runnable::run));
        final Document filter = new Document();
        final Document nested = new Document("a", new Document("b", 7));

        MongoIterableStubs.stubRows(found, List.of(nested));
        assertEquals(List.of(7), executor.list(List.of("a.b", "a.b"), filter, Integer.class));
        final List<String> columns = List.of("a.b", "value");
        MongoIterableStubs.stubRows(found, List.of(nested.append("value", 8)));
        assertThrows(IllegalArgumentException.class, () -> executor.list(columns, filter, Integer.class));

        MongoIterableStubs.stubRows(found, List.of());
        final Dataset empty = executor.query(columns, filter, LinkedHashMap.class);
        assertEquals(columns, empty.columnNames());
        assertEquals(0, empty.size());
    }

    @Test
    @SuppressWarnings("unchecked")
    void beanColumnsUseTheConvertedIdentifierAndExactColumnNames() throws Exception {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final FindIterable<Document> found = mock(FindIterable.class, RETURNS_SELF);
        when(collection.find(any(Bson.class))).thenReturn(found);
        final var executor = new MongoCollectionExecutor(collection, new AsyncExecutor(Runnable::run));
        final Document filter = new Document();
        final ObjectId id = new ObjectId();
        final List<Document> rows = List.of(new Document("_id", id).append("UPC", "5").append("upc", "6"), new Document("upc", "7"));
        final var cursors = MongoIterableStubs.stubRows(found, rows);
        final List<String> names = List.of("upc", "_id", "UPC");

        for (final Dataset result : List.of(executor.query(names, filter, Item.class),
                executor.async().query(names, filter, Item.class).get(5, TimeUnit.SECONDS))) {
            assertEquals(names, result.columnNames());
            assertEquals(Arrays.asList(id.toHexString(), null), result.getColumn("_id"));
            assertEquals(Arrays.asList(5, null), result.getColumn("UPC"));
            assertEquals(List.of(6, 7), result.getColumn("upc"));
        }
        assertEquals(2, cursors.size());
        assertTrue(cursors.stream().allMatch(MongoIterableStubs.ListCursor::isClosed));
    }

    @Test
    @SuppressWarnings("unchecked")
    void aDottedColumnUsesTheRawDocumentValueAfterValidatingTheBean() {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final FindIterable<Document> found = mock(FindIterable.class, RETURNS_SELF);
        when(collection.find(any(Bson.class))).thenReturn(found);
        final var executor = new MongoCollectionExecutor(collection, new AsyncExecutor(Runnable::run));
        final List<String> names = List.of("item.upc", "count");
        MongoIterableStubs.stubRows(found, List.of(new Document("item", new Document("upc", "7")).append("count", "12")));
        final Dataset dataset = executor.query(names, new Document(), Stock.class);
        assertEquals(List.of("7"), dataset.getColumn("item.upc"));
        assertEquals(List.of(12), dataset.getColumn("count"));

        MongoIterableStubs.stubRows(found, List.of(new Document("item", new Document("upc", "not a number"))));
        assertThrows(IllegalArgumentException.class, () -> executor.query(names, new Document(), Stock.class));
    }

    public record Stock(Item item, Integer count) {
    }

    public static class Item {
        @Id
        private String itemId;
        @Column(name = "UPC")
        public Integer primaryCode;
        @Column(name = "upc")
        public Integer secondaryCode;

        public String getItemId() {
            return itemId;
        }

        public void setItemId(final String itemId) {
            this.itemId = itemId;
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void singleValueProjectionsUseTheSameContainerFactoriesAsRowReads() throws Exception {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final FindIterable<Document> found = mock(FindIterable.class, RETURNS_SELF);
        when(collection.find(any(Bson.class))).thenReturn(found);
        final var executor = new MongoCollectionExecutor(collection, new AsyncExecutor(Runnable::run));
        final Document filter = new Document();
        final Document fields = new Document("second", 2).append("first", 1);
        when(found.first()).thenReturn(new Document("v", List.of(3, 1, 3)), new Document("v", fields), new Document("v", fields));

        final SequencedSet<?> set = executor.queryForSingleValue("v", filter, SequencedSet.class).get();
        assertEquals(List.of(3, 1), List.copyOf(set));
        final SequencedMap<?, ?> result = executor.async().queryForSingleValue("v", filter, SequencedMap.class).get(5, TimeUnit.SECONDS).get();
        assertEquals(List.of("second", "first"), List.copyOf(result.keySet()));
        assertEquals(Map.of("first", 1, "second", 2), result);
        assertEquals(result, executor.queryForSingleValue("v", filter, ImmutableBiMap.class).get());

        final List<Integer> list = List.of(1, 2);
        assertSame(list, MongoDBBase.convertBsonValue(list, SequencedCollection.class));
        final SequencedSet<?> fromArray = MongoDBBase.convertBsonValue(new Object[] { 3, 1, 3 }, SequencedSet.class);
        assertEquals(List.of(3, 1), List.copyOf(fromArray));
        assertSame(result, MongoDBBase.convertBsonValue(result, SequencedMap.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(new Document("a", 1).append("b", 1), ImmutableBiMap.class));
    }

    @Test
    @SuppressWarnings("unchecked")
    void blockingPrimitiveReadsDistinguishMissingValuesFromMissingRows() {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final FindIterable<Document> found = mock(FindIterable.class, RETURNS_SELF);
        when(collection.find(any(Bson.class))).thenReturn(found);
        final var mapper = new MongoCollectionMapper<>(new MongoCollectionExecutor(collection, new AsyncExecutor(Runnable::run)), Item.class);
        final Document filter = new Document();

        for (final Document row : List.of(new Document("_id", 1), new Document("v", null))) {
            when(found.first()).thenReturn(row);
            assertEquals(false, mapper.queryForBoolean("v", filter).orElse(true));
            assertEquals('\0', mapper.queryForChar("v", filter).orElse('x'));
            assertEquals((byte) 0, mapper.queryForByte("v", filter).orElse((byte) 1));
            assertEquals((short) 0, mapper.queryForShort("v", filter).orElse((short) 1));
            assertEquals(0, mapper.queryForInt("v", filter).orElse(1));
            assertEquals(0L, mapper.queryForLong("v", filter).orElse(1L));
            assertEquals(0f, mapper.queryForFloat("v", filter).orElse(1f));
            assertEquals(0d, mapper.queryForDouble("v", filter).orElse(1d));
            assertNull(mapper.queryForSingleValue("v", filter, Integer.class).get());
        }

        when(found.first()).thenReturn(new Document(), (Document) null);
        assertFalse(mapper.queryForInt("v", filter).isPresent());
        assertFalse(mapper.queryForInt("v", filter).isPresent());
    }

    @Test
    void scalarProjectionLeavesTheSourceFieldOrderAlone() {
        final var row = new LinkedHashMap<String, Object>(8, 0.75f, true);
        row.put("v", 42);
        row.put("_id", 1);
        final List<String> originalNames = List.copyOf(row.keySet());
        for (final Map<String, Object> fields : List.of(row, Collections.unmodifiableMap(row))) {
            assertEquals(List.of(42L), MongoDBBase.toList(iterable(List.of(fields)), Long.class));
            assertEquals(originalNames, List.copyOf(row.keySet()));
        }
    }

    @Test
    void aPriorityQueueCannotPreserveSelectedColumnOrder() {
        final List<Document> rows = List.of(new Document("x", 2).append("y", 1));
        for (final Class<?> type : List.of(PriorityQueue.class, PriorityBlockingQueue.class)) {
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of("x", "y"), rows, type));
            assertEquals(List.of(2), MongoDBBase.extractData(List.of("x"), rows, type).getColumn("x"));
        }
    }

    @Test
    void rowConversionPreservesFieldOrderAndRequestedContainerTypes() {
        final Document row = new Document("first", "Ada").append("last", "Lovelace");
        final Object[] expected = { "Ada", "Lovelace" };
        assertArrayEquals(expected, MongoDBBase.readRow(row, null));
        assertArrayEquals(expected, MongoDBBase.readRow(row, Object[].class));
        assertArrayEquals(expected, MongoDBBase.readRow(row, String[].class));
        assertEquals(List.of("Ada", "Lovelace"), MongoDBBase.readRow(row, List.class));
        final LinkedHashMap<?, ?> copy = MongoDBBase.readRow(row, LinkedHashMap.class);
        assertEquals(new LinkedHashMap<>(row), copy);
        assertNotSame(row, copy);
        assertEquals(List.of("first", "last"), List.copyOf(copy.keySet()));
        // A positional value that is not of the component type is converted to it (it failed with ArrayStoreException before).
        assertArrayEquals(new String[] { "7" }, MongoDBBase.readRow(new Document("value", 7), String[].class));
    }

    @Test
    void nullRowsUsePrimitiveDefaultsOrNullReferences() {
        assertNull(MongoDBBase.readRow(null, null));
        assertNull(MongoDBBase.readRow(null, String.class));
        assertEquals(0, MongoDBBase.readRow(null, int.class));
    }

    @Test
    @SuppressWarnings("unchecked")
    void aProjectedFieldFailureStillDrainsAndClosesTheCursor() {
        final MongoIterable<Object> source = mock(MongoIterable.class);
        final var failed = new FailingField("value");
        final var completed = MongoIterableStubs.stubRows(source, List.of(failed, Map.of("value", 2)));
        assertSame(failed.failure, assertThrows(IllegalStateException.class, () -> MongoDBBase.toList(source, Long.class)));
        assertEquals(2, completed.getFirst().rowsRead());
        assertTrue(completed.getFirst().isClosed());

        final var invalid = MongoIterableStubs.stubRows(source, List.of(failed, Map.of("other", 3)));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(source, Long.class));
        assertTrue(invalid.getFirst().isClosed());

        final var broken = MongoIterableStubs.stubRows(source, List.of(failed, MongoIterableStubs.CURSOR_FAILURE));
        assertThrows(MongoException.class, () -> MongoDBBase.toList(source, Long.class));
        assertTrue(broken.getFirst().isClosed());
    }

    @Test
    void anUnusedIdCannotRejectTheProjectionSelectedByALaterRow() {
        final FailingField id = new FailingField("_id");
        final Document value = new Document("value", 2);
        assertEquals(List.of(0, 2), MongoDBBase.toList(iterable(List.of(id, value)), int.class));
        assertEquals(List.of(2, 0), MongoDBBase.toList(iterable(List.of(value, id)), int.class));
        assertSame(id.failure, assertThrows(IllegalStateException.class, () -> MongoDBBase.toList(iterable(List.of(id)), int.class)));
        assertThrows(NumberFormatException.class, () -> MongoDBBase.toList(iterable(List.of(new Document("_id", "bad"), id)), int.class));
    }

    // A lazy row can expose a valid field name before decoding the corresponding value.
    private static final class FailingField extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
        final IllegalStateException failure = new IllegalStateException("field unavailable");

        FailingField(final String field) {
            put(field, 1);
        }

        @Override
        public Object get(final Object key) {
            throw failure;
        }

        @Override
        public Collection<Object> values() {
            throw failure;
        }
    }

    @Test
    void scalarListsUseIdsWhenNoProjectedValueExistsAndPreserveNullRows() {
        final List<?> rows = Arrays.asList(null, new Document("_id", 1), new Document("_id", 2L));
        assertEquals(Arrays.asList(null, 1L, 2L), MongoDBBase.toList(iterable(rows), Long.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable(List.of(new Document("value", 1), 2)), Long.class));
    }

    @SuppressWarnings("unchecked")
    @Test
    void bsonProjectionConvertsTheFirstValueAndDistinguishesAbsentResults() {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final FindIterable<Document> found = mock(FindIterable.class, RETURNS_SELF);
        when(collection.find(any(Bson.class))).thenReturn(found);
        when(found.first()).thenReturn(new Document("_id", "key").append("value", 7), null, new Document());
        final MongoCollectionExecutor executor = new MongoCollectionExecutor(collection, new AsyncExecutor(Runnable::run));
        final Bson projection = Projections.include("value");
        final Bson filter = new Document("active", true);
        assertEquals(7L, executor.findFirst(projection, filter, null, Long.class).get());
        assertFalse(executor.findFirst(projection, filter, null, Long.class).isPresent());
        assertFalse(executor.findFirst(projection, filter, null, Long.class).isPresent());
        // the stub keeps returning its last answer, the empty document
        assertFalse(executor.findFirst(List.of("value"), filter, null, Long.class).isPresent());
    }

    @SuppressWarnings("unchecked")
    private static MongoIterable<?> iterable(final List<?> rows) {
        final MongoIterable<Object> result = mock(MongoIterable.class);
        MongoIterableStubs.stubRows(result, rows);
        return result;
    }
}
