package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.SequencedCollection;
import java.util.SequencedMap;
import java.util.SequencedSet;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CopyOnWriteArraySet;

import org.bson.Document;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.util.ImmutableBiMap;
import com.landawn.abacus.util.ImmutableCollection;
import com.mongodb.client.MongoIterable;

class MongoRowContainersTest {
    @Test
    void sequencedRowsKeepFieldOrderAndSetsRetainTheFirstOccurrence() {
        final Document row = new Document("z", 3).append("a", null).append("m", 3).append("b", 1);
        final SequencedMap<?, ?> map = MongoDBBase.readRow(row, SequencedMap.class);
        final SequencedCollection<?> collection = MongoDBBase.readRow(row, SequencedCollection.class);
        final SequencedSet<?> set = MongoDBBase.readRow(row, SequencedSet.class);

        assertEquals(List.of("z", "a", "m", "b"), List.copyOf(map.sequencedKeySet()));
        assertEquals(Arrays.asList(3, null, 3, 1), new ArrayList<>(collection));
        assertEquals(Arrays.asList(3, null, 1), new ArrayList<>(set));

        final var mixed = MongoDBBase.toList(rows(new LinkedHashMap<>(row), row), SequencedMap.class);
        for (final SequencedMap<?, ?> result : mixed) {
            assertEquals(List.of("b", "m", "a", "z"), List.copyOf(result.reversed().keySet()));
            assertEquals(new LinkedHashMap<>(row), result);
        }
    }

    @Test
    void immutableBiMapsRejectDuplicateValuesAcrossRowPaths() {
        final Document valid = new Document("z", 3).append("a", 1);
        final var mixed = MongoDBBase.toList(rows(new LinkedHashMap<>(valid), valid), ImmutableBiMap.class);

        assertEquals(List.of(Map.copyOf(valid), Map.copyOf(valid)), mixed);
        for (final Map<?, ?> result : mixed) {
            assertInstanceOf(ImmutableBiMap.class, result);
            assertThrows(UnsupportedOperationException.class, result::clear);
        }

        final Document duplicate = new Document("z", 3).append("a", 3);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(duplicate, ImmutableBiMap.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(rows(valid, duplicate), ImmutableBiMap.class));
        final var cursor = new MongoIterableStubs.ListCursor<Document>(List.of(duplicate));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.stream(cursor, ImmutableBiMap.class).toList());
        assertTrue(cursor.isClosed());
    }

    @Test
    void streamUsesPositionalValuesAndToListReadsOneArrayField() {
        final List<Integer> source = Arrays.asList(3, null, 3, 1);
        final Document projected = new Document("_id", 42).append("items", source);
        final var cursor = new MongoIterableStubs.ListCursor<Document>(List.of(projected));
        final Collection<?> positional = MongoDBBase.stream(cursor, ImmutableCollection.class).first().orElseThrow();

        assertEquals(List.of(42, source), List.copyOf(positional));
        assertThrows(UnsupportedOperationException.class, positional::clear);
        assertTrue(cursor.isClosed());

        for (final Class<?> target : List.of(ImmutableCollection.class, SequencedSet.class, SequencedCollection.class, CopyOnWriteArrayList.class,
                CopyOnWriteArraySet.class)) {
            final List<?> projectedRows = MongoDBBase.toList(rows(projected, new Document("items", source.toArray()), new Document("items", null)), target);
            final List<?> expected = target == SequencedSet.class || target == CopyOnWriteArraySet.class ? Arrays.asList(3, null, 1) : source;

            for (final Object value : projectedRows.subList(0, 2)) {
                assertInstanceOf(target, value);
                assertEquals(expected, new ArrayList<>((Collection<?>) value));
            }

            assertNull(projectedRows.get(2));
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(rows(new Document("first", 1).append("second", 2)), target));
        }
    }

    @Test
    void copyOnWriteRowsKeepSnapshotIterationAndCanBeModifiedIndependently() {
        final Document row = new Document("x", 7).append("y", null).append("z", 7);
        final CopyOnWriteArrayList<?> list = MongoDBBase.readRow(row, CopyOnWriteArrayList.class);
        final CopyOnWriteArraySet<?> set = MongoDBBase.readRow(row, CopyOnWriteArraySet.class);
        final var iterator = list.iterator();
        final List<Object> snapshot = new ArrayList<>();

        list.clear();
        iterator.forEachRemaining(snapshot::add);

        assertEquals(Arrays.asList(7, null, 7), snapshot);
        assertEquals(Arrays.asList(7, null), new ArrayList<>(set));
        assertTrue(list.isEmpty());
        assertEquals(3, row.size());
    }

    @Test
    void projectedBlockingQueuesAreSizedToTheArrayAndIdentifyRejectedValues() {
        final var queues = MongoDBBase.toList(rows(new Document("v", List.of()), new Document("v", List.of(4, 2))), ArrayBlockingQueue.class);
        final ArrayBlockingQueue<?> filled = queues.getLast();
        assertEquals(1, queues.getFirst().remainingCapacity());
        assertEquals(List.of(4, 2), List.copyOf(filled));
        assertEquals(0, filled.remainingCapacity());

        final var error = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.toList(rows(new Document("v", Arrays.asList(1, null))), ArrayBlockingQueue.class));
        assertTrue(error.getMessage().contains("v, null"));
    }

    @Test
    void sequencedFieldsUseTheSameOrderWithOrWithoutElementConversions() {
        for (final Object first : List.of(3, "3")) {
            final Document values = new Document("z", first).append("a", 1);
            final Document row = new Document("byName", values).append("numbers", List.of(first, 2, first, 1));
            final SequencedFields fields = MongoDBBase.readRow(row, SequencedFields.class);

            assertEquals(List.of("z", "a"), List.copyOf(fields.byName.sequencedKeySet()));
            assertEquals(List.of(3, 1), List.copyOf(fields.byName.sequencedValues()));
            assertEquals(List.of(3, 2, 1), List.copyOf(fields.numbers));
        }
    }

    public record SequencedFields(SequencedMap<String, Integer> byName, SequencedSet<Integer> numbers) {
    }

    @Test
    void unusedAbstractFactoriesAreNeverResolvedForEmptyOrNullRows() {
        assertTrue(MongoDBBase.toList(rows(), AbstractRow.class).isEmpty());
        assertNull(MongoDBBase.toList(rows((Object) null), AbstractRow.class).getFirst());
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(rows(new Document("x", 1)), AbstractRow.class));
    }

    private static MongoIterable<?> rows(final Object... rows) {
        final MongoIterable<?> iterable = mock(MongoIterable.class);
        MongoIterableStubs.stubRows(iterable, Arrays.asList(rows));
        return iterable;
    }

    abstract static class AbstractRow<K, V> implements Map<K, V> {
    }
}
