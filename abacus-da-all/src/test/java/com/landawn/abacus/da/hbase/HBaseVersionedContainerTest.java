package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.SequencedCollection;
import java.util.SequencedMap;
import java.util.SequencedSet;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CopyOnWriteArraySet;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellComparator;
import org.apache.hadoop.hbase.CellScanner;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.da.hbase.annotation.ColumnFamily;
import com.landawn.abacus.util.HBaseColumn;
import com.landawn.abacus.util.ImmutableBiMap;
import com.landawn.abacus.util.ImmutableCollection;
import com.landawn.abacus.util.ImmutableSortedMap;

class HBaseVersionedContainerTest {
    private static final List<HBaseColumn<Integer>> EXPECTED = List.of(HBaseColumn.valueOf(70, 70), HBaseColumn.valueOf(9, 9));

    @Test
    void sequencedTypesRoundTripCellsInVersionOrder() {
        final Versions row = read(history("sequence", "orderedSet", "orderedMap"));
        assertEquals(EXPECTED, List.copyOf(row.sequence));
        assertEquals(EXPECTED, List.copyOf(row.orderedSet));
        assertEquals(EXPECTED, List.copyOf(row.orderedMap.values()));
        assertEquals(List.of("70", "9"), List.copyOf(row.orderedMap.keySet()));

        final Versions again = roundTrip(row);
        assertEquals(EXPECTED, List.copyOf(again.sequence));
        assertEquals(EXPECTED, List.copyOf(again.orderedSet));
        assertEquals(row.orderedMap, again.orderedMap);
    }

    @Test
    void immutableVersionContainersKeepEveryValueAndTheNumericComparator() {
        final Versions row = read(history("immutable", "byVersion", "sorted"));
        assertEquals(EXPECTED, List.copyOf(row.immutable));
        assertEquals(Map.of(70L, EXPECTED.getFirst(), 9L, EXPECTED.getLast()), row.byVersion);
        assertEquals(List.of("9", "70"), List.copyOf(row.sorted.keySet()));

        final Versions again = roundTrip(row);
        assertEquals(EXPECTED, List.copyOf(again.immutable));
        assertEquals(row.byVersion, again.byVersion);
        assertEquals(List.of("9", "70"), List.copyOf(again.sorted.keySet()));
    }

    @Test
    void aliasesAreResolvedBeforeDecodingAndBeforeInsertionIntoACustomCollection() {
        final Versions row = read(cell("valueHistory", 70, "bad"), cell("valueHistory", 9, "9"), cell("value_history", 70, "70"), cell("valueMap", 70, "bad"),
                cell("value_map", 70, "70"));
        assertEquals(EXPECTED, row.valueHistory);
        assertEquals(2, row.valueHistory.additions);
        assertEquals(Map.of(70L, EXPECTED.getFirst()), row.valueMap);

        assertThrows(NumberFormatException.class, () -> read(cell("valueMap", 70, "70"), cell("value_map", 70, "bad")));
        assertThrows(NumberFormatException.class, () -> read(cell("valueHistory", 70, "bad"), cell("value_history", 9, "9")));
    }

    @Test
    void aMapWithIdentityKeysCannotReturnTwoAliasesForOneTimestamp() {
        // The same timestamp creates distinct boxed Longs outside the valueOf cache.
        final Versions row = read(cell("identityMap", 1000, "1"), cell("identity_map", 1000, "2"));
        assertEquals(List.of(HBaseColumn.valueOf(2, 1000)), List.copyOf(row.identityMap.values()));
        assertEquals(1, AnyPut.create(row).get("f", "identityMap").size());
    }

    @Test
    void repeatedTimestampsInOnePhysicalColumnYieldOneWritableVersion() {
        // A synthetic Result can contain the same coordinate twice even without a naming alias.
        final Versions row = read(cell("valueHistory", 70, "bad"), cell("valueHistory", 70, "70"), cell("valueHistory", 9, "9"), cell("identityMap", 1000, "1"),
                cell("identityMap", 1000, "2"), cell("copySet", 70, "1"), cell("copySet", 70, "70"));
        assertEquals(EXPECTED, row.valueHistory);
        assertEquals(2, row.valueHistory.additions);
        assertEquals(List.of(HBaseColumn.valueOf(2, 1000)), List.copyOf(row.identityMap.values()));
        assertEquals(List.of(EXPECTED.getFirst()), List.copyOf(row.copySet));
        assertEquals(EXPECTED, roundTrip(row).valueHistory);
    }

    @Test
    void nonAdjacentTimestampsAreMergedBeforeBuildingAnOrderedContainer() {
        final Result input = Result.create(new Cell[] { cell("sequence", 9, "1"), cell("sequence", 70, "70"), cell("sequence", 9, "9") });
        final Versions row = HBaseExecutor.toEntity(input, Versions.class);
        assertEquals(EXPECTED, List.copyOf(row.sequence));
        assertEquals(EXPECTED, List.copyOf(roundTrip(row).sequence));

        final Result nested = Result.create(new Cell[] { cell("savedValues", 9, "1"), cell("savedValues", 70, "70"), cell("savedValues", 9, "9") });
        final var queue = HBaseExecutor.toEntity(nested, LegacyQueueRow.class).detail.savedValues;
        assertEquals(EXPECTED, List.copyOf(queue));
        assertEquals(0, queue.remainingCapacity());
    }

    @Test
    void interleavedVersionsPreserveThePrefixAndResolveAliasesBeforeDecoding() {
        final Cell[] cells = { cell("valueHistory", 4000, "bad"), cell("valueHistory", 3000, "3"), cell("identityMap", 9000, "8"),
                cell("valueHistory", 2000, "2"), cell("identityMap", 9000, "9"), cell("value_history", 4000, "4"), cell("value_history", 1000, "1") };
        final Cell[] original = cells.clone();
        final Result input = Result.create(cells);
        assertTrue(input.advance()); // Mapping resets even a partially consumed scanner.

        // A custom Result can expose a different view through its scanner.
        final Result projected = new Result() {
            @Override
            public CellScanner cellScanner() {
                return input.cellScanner();
            }
        };
        projected.copyFrom(Result.create(new Cell[] { cell("valueHistory", 11000, "11") }));

        for (final Result source : List.of(input, projected)) {
            final Versions row = HBaseExecutor.toEntity(source, Versions.class);
            assertEquals(List.of(HBaseColumn.valueOf(4, 4000), HBaseColumn.valueOf(3, 3000), HBaseColumn.valueOf(2, 2000), HBaseColumn.valueOf(1, 1000)),
                    row.valueHistory);
            assertEquals(4, row.valueHistory.additions);
            assertEquals(List.of(HBaseColumn.valueOf(9, 9000)), List.copyOf(row.identityMap.values()));
            assertEquals(row.valueHistory, roundTrip(row).valueHistory);
            for (int i = 0; i < original.length; i++) {
                assertSame(original[i], cells[i]);
            }
        }
    }

    @Test
    void aMapComparatorCannotDiscardDifferentVersions() {
        final IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> read(history("collapsed")));
        assertTrue(error.getMessage().contains("collapsed"));
    }

    @Test
    void aSetComparatorCannotDiscardDifferentVersions() {
        final IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> read(history("collapsedSet")));
        assertTrue(error.getMessage().contains("collapsedSet"));
    }

    @Test
    void aLegacySetComparatorCannotDiscardVersionsBeforeTheyReachTheMapper() {
        // The old representation stores two logical versions in a single physical cell.
        final Cell serialized = cell("savedValues", 2000, "[\"70:70\", \"9:9\"]");
        final Result single = Result.create(new Cell[] { serialized });
        final Result mixed = Result.create(new Cell[] { serialized, cell("saved_values", 3000, "3") });
        for (final Result row : List.of(single, mixed)) {
            final IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toEntity(row, LegacySetRow.class));
            assertTrue(error.getMessage().contains("savedValues"));
        }
    }

    public static class LegacyPlainSet {
        @ColumnFamily("f")
        public History<Set<HBaseColumn<Integer>>> detail;
    }

    @Test
    void oneLegacyCollectionCellDoesNotProduceAnUnwritableDuplicateVersion() {
        final Result repeated = Result.create(new Cell[] { cell("savedValues", 2000, "[\"70:70\",\"9:9\",\"70:70\"]") });
        final var list = HBaseExecutor.toEntity(repeated, LegacyRow.class);
        assertEquals(EXPECTED, list.detail.savedValues);
        assertEquals(2, AnyPut.create(list).get("f", "savedValues").size());
        assertEquals(Set.copyOf(EXPECTED), HBaseExecutor.toEntity(repeated, LegacyPlainSet.class).detail.savedValues);
    }

    @Test
    void theLastPayloadWinsWhetherOrNotAnotherCellContributesVersions() {
        final Cell conflict = cell("savedValues", 2000, "[\"70:1\",\"9:9\",\"70:70\"]");
        final Result single = Result.create(new Cell[] { conflict });
        final Result split = Result.create(new Cell[] { cell("savedValues", 2000, "[\"70:1\",\"9:9\"]"), cell("savedValues", 1000, "[\"70:70\"]") });
        final Result mixed = Result.create(new Cell[] { conflict, cell("savedValues", 5, "5") });
        for (final Result row : List.of(single, split, mixed)) {
            final var expected = row == mixed ? List.of(EXPECTED.getFirst(), EXPECTED.getLast(), HBaseColumn.valueOf(5, 5)) : EXPECTED;
            final LegacyRow read = HBaseExecutor.toEntity(row, LegacyRow.class);
            assertEquals(expected, read.detail.savedValues);
            assertEquals(Set.copyOf(expected), HBaseExecutor.toEntity(row, LegacyPlainSet.class).detail.savedValues);
            assertEquals(expected.size(), AnyPut.create(read).get("f", "savedValues").size());
        }
    }

    @Test
    void aLegacySetResolvesDuplicateTimestampsBeforeApplyingItsComparator() {
        // Legacy cells were written as a single sequence, so even a Set target can encounter duplicates.
        final Result equal = Result.create(new Cell[] { cell("savedValues", 2000, "[\"70:70\", \"70:70\"]") });
        final var values = HBaseExecutor.toEntity(equal, LegacySetRow.class).detail.savedValues;
        assertEquals(List.of(EXPECTED.getFirst()), List.copyOf(values));

        final Result conflict = Result.create(new Cell[] { cell("savedValues", 2000, "[\"70:70\", \"70:71\"]") });
        assertEquals(List.of(HBaseColumn.valueOf(71, 70)), List.copyOf(HBaseExecutor.toEntity(conflict, LegacySetRow.class).detail.savedValues));
    }

    @Test
    void legacyAliasesMergeTheTimestampsInsideEachCell() {
        // Both physical cells have timestamp 1000. Their payloads carry the actual versions.
        final Result row = Result.create(new Cell[] { cell("savedValues", 1000, "[\"70:1\", \"9:9\"]"), cell("saved_values", 1000, "[\"70:70\"]") });
        final LegacyRow read = HBaseExecutor.toEntity(row, LegacyRow.class);
        assertEquals(EXPECTED, read.detail.savedValues);

        // The first cell may contain additional versions despite its matching physical timestamp.
        // Unlike a known one-version cell, an unreadable payload cannot safely be ignored here.
        final Result invalid = Result.create(new Cell[] { cell("savedValues", 70, "bad"), cell("saved_values", 70, "70") });
        assertThrows(NumberFormatException.class, () -> HBaseExecutor.toEntity(invalid, LegacyRow.class));
    }

    @Test
    void aLegacyMapMergesLogicalVersionsBeforeBoxingIdentityKeys() {
        final Result row = Result
                .create(new Cell[] { cell("savedValues", 2000, "{\"1100\": \"1100:1\", \"900\": \"900:9\"}"), cell("savedValues", 1100, "7") });
        final var versions = HBaseExecutor.toEntity(row, LegacyMapRow.class).detail.savedValues;
        assertEquals(2, versions.size());
        assertEquals(Set.of(HBaseColumn.valueOf(7, 1100), HBaseColumn.valueOf(9, 900)), Set.copyOf(versions.values()));
    }

    @Test
    void oneLegacyMapCanStoreTheSameVersionUnderDifferentKeys() {
        // Legacy map keys were independent of the embedded HBaseColumn timestamps. The
        // duplicate is outside the boxed Long cache and is separated by another version.
        final Cell cell = cell("savedValues", 2000, "{\"1\": \"1100:1\", \"2\": \"900:9\", \"3\": \"1100:7\"}");
        final var row = HBaseExecutor.toEntity(Result.create(new Cell[] { cell }), LegacyMapRow.class);
        final var expected = Set.of(HBaseColumn.valueOf(7, 1100), HBaseColumn.valueOf(9, 900));
        assertEquals(2, row.detail.savedValues.size());
        assertEquals(expected, Set.copyOf(row.detail.savedValues.values()));

        final List<Cell> rewritten = AnyPut.create(row).get("f", "savedValues");
        assertEquals(2, rewritten.size());
        final var again = HBaseExecutor.toEntity(Result.create(rewritten), LegacyMapRow.class);
        assertEquals(expected, Set.copyOf(again.detail.savedValues.values()));
    }

    @Test
    void oldAndNewCellsInOneQualifierMergeByTheirPayloadVersions() {
        final Result row = Result
                .create(new Cell[] { cell("savedValues", 1000, "[\"70:1\", \"9:9\"]"), cell("savedValues", 70, "70"), cell("savedValues", 60, "60") });
        final LegacyRow read = HBaseExecutor.toEntity(row, LegacyRow.class);
        final List<HBaseColumn<Integer>> expected = List.of(EXPECTED.getFirst(), HBaseColumn.valueOf(60, 60), EXPECTED.getLast());
        assertEquals(expected, read.detail.savedValues);

        // The old representation of version 70 must not generate a second write to the same cell.
        final List<Cell> cells = AnyPut.create(read).get("f", "savedValues");
        assertEquals(3, cells.size());
        assertEquals(expected, HBaseExecutor.toEntity(Result.create(cells), LegacyRow.class).detail.savedValues);
        final var queue = HBaseExecutor.toEntity(row, LegacyQueueRow.class).detail.savedValues;
        assertEquals(expected, List.copyOf(queue));
        assertEquals(0, queue.remainingCapacity());
    }

    @Test
    void aLegacyCellAfterCurrentVersionsIsMergedBeforeAnyVersionIsAdded() {
        final Result row = Result.create(new Cell[] { cell("savedValues", 70, "70"), cell("savedValues", 60, "[\"9:9\", \"65:65\"]") });
        final LegacyRow read = HBaseExecutor.toEntity(row, LegacyRow.class);
        assertEquals(List.of(EXPECTED.getFirst(), HBaseColumn.valueOf(65, 65), EXPECTED.getLast()), read.detail.savedValues);

        // A single old cell keeps first occurrence order, with one entry per timestamp.
        final Result single = Result.create(new Cell[] { cell("savedValues", 60, "[\"9:9\", \"70:70\", \"9:9\"]") });
        assertEquals(List.of(EXPECTED.getLast(), EXPECTED.getFirst()), HBaseExecutor.toEntity(single, LegacyRow.class).detail.savedValues);
    }

    @Test
    void aBoundedQueueUsesTheDecodedVersionCountAfterMergingAliases() {
        // A single old cell contains three versions. A current cell replaces just one of those versions.
        final Result row = Result.create(new Cell[] { cell("savedValues", 1000, "[\"70:1\", \"9:9\", \"3:3\"]"), cell("saved_values", 70, "70") });
        final ArrayBlockingQueue<HBaseColumn<Integer>> queue = HBaseExecutor.toEntity(row, LegacyQueueRow.class).detail.savedValues;
        assertEquals(List.of(EXPECTED.getFirst(), EXPECTED.getLast(), HBaseColumn.valueOf(3, 3)), List.copyOf(queue));
        assertEquals(0, queue.remainingCapacity());

        final Result empty = Result.create(new Cell[] { cell("savedValues", 1000, "[]") });
        final var emptyQueue = HBaseExecutor.toEntity(empty, LegacyQueueRow.class).detail.savedValues;
        assertTrue(emptyQueue.isEmpty());
        assertEquals(1, emptyQueue.remainingCapacity());
    }

    @Test
    void copyOnWriteSetsKeepTheMostRecentAliasAndNullPayloads() {
        final Versions row = read(cell("copySet", 70, "1"), cell("copy_set", 70, "70"), cell("copy_set", 9, ""));
        assertInstanceOf(CopyOnWriteArraySet.class, row.copySet);
        assertEquals(List.of(EXPECTED.getFirst(), HBaseColumn.<Integer> valueOf(null, 9)), List.copyOf(row.copySet));
    }

    private static Versions roundTrip(final Versions row) {
        final List<Cell> cells = new ArrayList<>();
        AnyPut.create(row).getFamilyCellMap().values().forEach(cells::addAll);
        return read(cells.toArray(Cell[]::new));
    }

    private static Cell[] history(final String... qualifiers) {
        final List<Cell> cells = new ArrayList<>();
        for (final String qualifier : qualifiers) {
            cells.add(cell(qualifier, 70, "70"));
            cells.add(cell(qualifier, 9, "9"));
        }
        return cells.toArray(Cell[]::new);
    }

    private static Cell cell(final String qualifier, final long timestamp, final String value) {
        return new KeyValue(Bytes.toBytes("row"), Bytes.toBytes("f"), Bytes.toBytes(qualifier), timestamp, Bytes.toBytes(value));
    }

    private static Versions read(final Cell... cells) {
        final List<Cell> ordered = new ArrayList<>(List.of(cells));
        ordered.sort(CellComparator.getInstance());
        return HBaseExecutor.toEntity(Result.create(ordered), Versions.class);
    }

    @ColumnFamily("f")
    public static class Versions {
        private String id;
        public SequencedCollection<HBaseColumn<Integer>> sequence;
        public SequencedSet<HBaseColumn<Integer>> orderedSet;
        public SequencedMap<String, HBaseColumn<Integer>> orderedMap;
        public ImmutableCollection<HBaseColumn<Integer>> immutable;
        public ImmutableBiMap<Long, HBaseColumn<Integer>> byVersion;
        public ImmutableSortedMap<String, HBaseColumn<Integer>> sorted;
        public ObservedHistory<HBaseColumn<Integer>> valueHistory;
        public Map<Long, HBaseColumn<Integer>> valueMap;
        public IdentityHashMap<Long, HBaseColumn<Integer>> identityMap;
        public CollapsedMap<Long, HBaseColumn<Integer>> collapsed;
        public CollapsedSet<HBaseColumn<Integer>> collapsedSet;
        public CopyOnWriteArraySet<HBaseColumn<Integer>> copySet;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }
    }

    public static class ObservedHistory<E> extends ArrayList<E> {
        private static final long serialVersionUID = 1L;
        private int additions;

        @Override
        public boolean add(final E value) {
            additions++;
            return super.add(value);
        }
    }

    public static class LegacyRow {
        private String id;
        @ColumnFamily("f")
        public History<List<HBaseColumn<Integer>>> detail;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }
    }

    public static class LegacyQueueRow {
        @ColumnFamily("f")
        public History<ArrayBlockingQueue<HBaseColumn<Integer>>> detail;
    }

    public static class LegacyMapRow {
        private String id;
        @ColumnFamily("f")
        public History<IdentityHashMap<Long, HBaseColumn<Integer>>> detail;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }
    }

    public static class LegacySetRow {
        @ColumnFamily("f")
        public History<CollapsedSet<HBaseColumn<Integer>>> detail;
    }

    public static class History<T> {
        public T savedValues;
    }

    public static class CollapsedSet<E extends HBaseColumn<?>> extends TreeSet<E> {
        private static final long serialVersionUID = 1L;

        public CollapsedSet() {
            super((left, right) -> Long.compare(left.version() / 1000, right.version() / 1000));
        }
    }

    public static class CollapsedMap<K extends Number, V> extends TreeMap<K, V> {
        private static final long serialVersionUID = 1L;

        public CollapsedMap() {
            super((left, right) -> Long.compare(left.longValue() / 1000, right.longValue() / 1000));
        }
    }
}
