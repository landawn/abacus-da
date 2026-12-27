/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.CharBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.Year;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collection;
import java.util.Comparator;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.SequencedCollection;
import java.util.SequencedMap;
import java.util.SequencedSet;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.TimeUnit;
import java.util.function.LongFunction;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellComparator;
import org.apache.hadoop.hbase.CellScanner;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.da.AllocationAssertions;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.da.hbase.annotation.ColumnFamily;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.parser.ParserUtil.PropInfo;
import com.landawn.abacus.util.Beans;
import com.landawn.abacus.util.HBaseColumn;
import com.landawn.abacus.util.ImmutableBiMap;
import com.landawn.abacus.util.ImmutableCollection;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.ImmutableMap;
import com.landawn.abacus.util.ImmutableNavigableMap;
import com.landawn.abacus.util.ImmutableNavigableSet;
import com.landawn.abacus.util.ImmutableSet;
import com.landawn.abacus.util.ImmutableSortedMap;
import com.landawn.abacus.util.ImmutableSortedSet;
import com.landawn.abacus.util.N;

import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Unit tests for versioned column/collection/map mapping, version-key conversion and ordering,
 * immutable/bounded/copy-on-write versioned containers, and linear allocation contracts.
 */
public class HBaseVersionedMappingTest extends TestBase {

    private static final List<HBaseColumn<Integer>> EXPECTED = List.of(HBaseColumn.valueOf(70, 70), HBaseColumn.valueOf(9, 9));
    private static final byte[] ROW_R1 = Bytes.toBytes("r1");
    private static final long[] KEY_VERSIONS = { 9L, 10L, 100L };

    // --- Sequenced, immutable, custom & comparator versioned containers ---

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
    void immutableVersionContainersKeepEveryValueAndNumericComparator() {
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
    void aliasesAreResolvedBeforeDecodingAndBeforeInsertionIntoCustomCollection() {
        final Versions row = read(cell("valueHistory", 70, "bad"), cell("valueHistory", 9, "9"), cell("value_history", 70, "70"), cell("valueMap", 70, "bad"),
                cell("value_map", 70, "70"));
        assertEquals(EXPECTED, row.valueHistory);
        assertEquals(2, row.valueHistory.additions);
        assertEquals(Map.of(70L, EXPECTED.getFirst()), row.valueMap);

        assertThrows(NumberFormatException.class, () -> read(cell("valueMap", 70, "70"), cell("value_map", 70, "bad")));
        assertThrows(NumberFormatException.class, () -> read(cell("valueHistory", 70, "bad"), cell("value_history", 9, "9")));
    }

    @Test
    void identityKeyMapAndRepeatedTimestampsYieldSingleWritableVersion() {
        final Versions identity = read(cell("identityMap", 1000, "1"), cell("identity_map", 1000, "2"));
        assertEquals(List.of(HBaseColumn.valueOf(2, 1000)), List.copyOf(identity.identityMap.values()));
        assertEquals(1, AnyPut.create(identity).get("f", "identityMap").size());

        final Versions repeated = read(cell("valueHistory", 70, "bad"), cell("valueHistory", 70, "70"), cell("valueHistory", 9, "9"),
                cell("identityMap", 1000, "1"), cell("identityMap", 1000, "2"), cell("copySet", 70, "1"), cell("copySet", 70, "70"));
        assertEquals(EXPECTED, repeated.valueHistory);
        assertEquals(2, repeated.valueHistory.additions);
        assertEquals(List.of(HBaseColumn.valueOf(2, 1000)), List.copyOf(repeated.identityMap.values()));
        assertEquals(List.of(EXPECTED.getFirst()), List.copyOf(repeated.copySet));
        assertEquals(EXPECTED, roundTrip(repeated).valueHistory);
    }

    @Test
    void nonAdjacentAndInterleavedVersionsMergeBeforeBuildingOrderedContainer() {
        final Result input = Result.create(new Cell[] { cell("sequence", 9, "1"), cell("sequence", 70, "70"), cell("sequence", 9, "9") });
        final Versions row = HBaseExecutor.toEntity(input, Versions.class);
        assertEquals(EXPECTED, List.copyOf(row.sequence));
        assertEquals(EXPECTED, List.copyOf(roundTrip(row).sequence));

        final Result nested = Result.create(new Cell[] { cell("savedValues", 9, "1"), cell("savedValues", 70, "70"), cell("savedValues", 9, "9") });
        final var queue = HBaseExecutor.toEntity(nested, LegacyQueueRow.class).detail.savedValues;
        assertEquals(EXPECTED, List.copyOf(queue));
        assertEquals(0, queue.remainingCapacity());

        final Cell[] cells = { cell("valueHistory", 4000, "bad"), cell("valueHistory", 3000, "3"), cell("identityMap", 9000, "8"),
                cell("valueHistory", 2000, "2"), cell("identityMap", 9000, "9"), cell("value_history", 4000, "4"), cell("value_history", 1000, "1") };
        final Cell[] original = cells.clone();
        final Result interleaved = Result.create(cells);
        assertTrue(interleaved.advance());

        final Result projected = new Result() {
            @Override
            public CellScanner cellScanner() {
                return interleaved.cellScanner();
            }
        };
        projected.copyFrom(Result.create(new Cell[] { cell("valueHistory", 11000, "11") }));

        for (final Result source : List.of(interleaved, projected)) {
            final Versions read = HBaseExecutor.toEntity(source, Versions.class);
            assertEquals(List.of(HBaseColumn.valueOf(4, 4000), HBaseColumn.valueOf(3, 3000), HBaseColumn.valueOf(2, 2000), HBaseColumn.valueOf(1, 1000)),
                    read.valueHistory);
            assertEquals(4, read.valueHistory.additions);
            assertEquals(List.of(HBaseColumn.valueOf(9, 9000)), List.copyOf(read.identityMap.values()));
            assertEquals(read.valueHistory, roundTrip(read).valueHistory);
            for (int i = 0; i < original.length; i++) {
                assertSame(original[i], cells[i]);
            }
        }
    }

    @Test
    void customComparatorsCannotDiscardDifferentVersions() {
        assertTrue(assertThrows(IllegalArgumentException.class, () -> read(history("collapsed"))).getMessage().contains("collapsed"));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> read(history("collapsedSet"))).getMessage().contains("collapsedSet"));

        final Cell serialized = cell("savedValues", 2000, "[\"70:70\", \"9:9\"]");
        final Result single = Result.create(new Cell[] { serialized });
        final Result mixed = Result.create(new Cell[] { serialized, cell("saved_values", 3000, "3") });
        for (final Result row : List.of(single, mixed)) {
            assertTrue(
                    assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toEntity(row, LegacySetRow.class)).getMessage().contains("savedValues"));
        }
    }

    @Test
    void legacyCellDeduplicationAndMergeWithCurrentCells() {
        final Result repeated = Result.create(new Cell[] { cell("savedValues", 2000, "[\"70:70\",\"9:9\",\"70:70\"]") });
        final var list = HBaseExecutor.toEntity(repeated, LegacyRow.class);
        assertEquals(EXPECTED, list.detail.savedValues);
        assertEquals(2, AnyPut.create(list).get("f", "savedValues").size());
        assertEquals(Set.copyOf(EXPECTED), HBaseExecutor.toEntity(repeated, LegacyPlainSet.class).detail.savedValues);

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

        final Result equalSet = Result.create(new Cell[] { cell("savedValues", 2000, "[\"70:70\", \"70:70\"]") });
        assertEquals(List.of(EXPECTED.getFirst()), List.copyOf(HBaseExecutor.toEntity(equalSet, LegacySetRow.class).detail.savedValues));
        final Result conflictSet = Result.create(new Cell[] { cell("savedValues", 2000, "[\"70:70\", \"70:71\"]") });
        assertEquals(List.of(HBaseColumn.valueOf(71, 70)), List.copyOf(HBaseExecutor.toEntity(conflictSet, LegacySetRow.class).detail.savedValues));

        final Result aliasRow = Result.create(new Cell[] { cell("savedValues", 1000, "[\"70:1\", \"9:9\"]"), cell("saved_values", 1000, "[\"70:70\"]") });
        assertEquals(EXPECTED, HBaseExecutor.toEntity(aliasRow, LegacyRow.class).detail.savedValues);
        final Result invalidAlias = Result.create(new Cell[] { cell("savedValues", 70, "bad"), cell("saved_values", 70, "70") });
        assertThrows(NumberFormatException.class, () -> HBaseExecutor.toEntity(invalidAlias, LegacyRow.class));

        final Result mapMerge = Result
                .create(new Cell[] { cell("savedValues", 2000, "{\"1100\": \"1100:1\", \"900\": \"900:9\"}"), cell("savedValues", 1100, "7") });
        final var versions = HBaseExecutor.toEntity(mapMerge, LegacyMapRow.class).detail.savedValues;
        assertEquals(Set.of(HBaseColumn.valueOf(7, 1100), HBaseColumn.valueOf(9, 900)), Set.copyOf(versions.values()));

        final Cell dupMapCell = cell("savedValues", 2000, "{\"1\": \"1100:1\", \"2\": \"900:9\", \"3\": \"1100:7\"}");
        final var dupMapRow = HBaseExecutor.toEntity(Result.create(new Cell[] { dupMapCell }), LegacyMapRow.class);
        final var expectedSet = Set.of(HBaseColumn.valueOf(7, 1100), HBaseColumn.valueOf(9, 900));
        assertEquals(expectedSet, Set.copyOf(dupMapRow.detail.savedValues.values()));
        final List<Cell> rewritten = AnyPut.create(dupMapRow).get("f", "savedValues");
        assertEquals(2, rewritten.size());
        assertEquals(expectedSet, Set.copyOf(HBaseExecutor.toEntity(Result.create(rewritten), LegacyMapRow.class).detail.savedValues.values()));

        final Result oldAndNew = Result
                .create(new Cell[] { cell("savedValues", 1000, "[\"70:1\", \"9:9\"]"), cell("savedValues", 70, "70"), cell("savedValues", 60, "60") });
        final LegacyRow oldAndNewRead = HBaseExecutor.toEntity(oldAndNew, LegacyRow.class);
        final List<HBaseColumn<Integer>> oldAndNewExpected = List.of(EXPECTED.getFirst(), HBaseColumn.valueOf(60, 60), EXPECTED.getLast());
        assertEquals(oldAndNewExpected, oldAndNewRead.detail.savedValues);
        final List<Cell> oldAndNewCells = AnyPut.create(oldAndNewRead).get("f", "savedValues");
        assertEquals(3, oldAndNewCells.size());
        assertEquals(oldAndNewExpected, HBaseExecutor.toEntity(Result.create(oldAndNewCells), LegacyRow.class).detail.savedValues);
        final var mergedQueue = HBaseExecutor.toEntity(oldAndNew, LegacyQueueRow.class).detail.savedValues;
        assertEquals(oldAndNewExpected, List.copyOf(mergedQueue));
        assertEquals(0, mergedQueue.remainingCapacity());

        final Result afterCurrent = Result.create(new Cell[] { cell("savedValues", 70, "70"), cell("savedValues", 60, "[\"9:9\", \"65:65\"]") });
        assertEquals(List.of(EXPECTED.getFirst(), HBaseColumn.valueOf(65, 65), EXPECTED.getLast()),
                HBaseExecutor.toEntity(afterCurrent, LegacyRow.class).detail.savedValues);
        final Result singleLegacy = Result.create(new Cell[] { cell("savedValues", 60, "[\"9:9\", \"70:70\", \"9:9\"]") });
        assertEquals(List.of(EXPECTED.getLast(), EXPECTED.getFirst()), HBaseExecutor.toEntity(singleLegacy, LegacyRow.class).detail.savedValues);

        final Result boundedMerge = Result.create(new Cell[] { cell("savedValues", 1000, "[\"70:1\", \"9:9\", \"3:3\"]"), cell("saved_values", 70, "70") });
        final ArrayBlockingQueue<HBaseColumn<Integer>> boundedQueue = HBaseExecutor.toEntity(boundedMerge, LegacyQueueRow.class).detail.savedValues;
        assertEquals(List.of(EXPECTED.getFirst(), EXPECTED.getLast(), HBaseColumn.valueOf(3, 3)), List.copyOf(boundedQueue));
        assertEquals(0, boundedQueue.remainingCapacity());

        final Result emptyLegacy = Result.create(new Cell[] { cell("savedValues", 1000, "[]") });
        final var emptyQueue = HBaseExecutor.toEntity(emptyLegacy, LegacyQueueRow.class).detail.savedValues;
        assertTrue(emptyQueue.isEmpty());
        assertEquals(1, emptyQueue.remainingCapacity());
    }

    @Test
    void allSevenImmutableVersionContainersAndCharSequenceOrder() {
        final List<Cell> cells = new ArrayList<>();
        for (final String q : List.of("imList", "imSet", "imSortedSet", "imNavSet", "imMap", "imSortedMap", "imNavMap")) {
            cells.add(cell(q, 10, "10"));
            cells.add(cell(q, 2, "2"));
        }
        cells.sort(CellComparator.getInstance());
        final Result result = Result.create(cells);

        final AllImmutableRecord rec = HBaseExecutor.toEntity(result, AllImmutableRecord.class);
        assertInstanceOf(ImmutableList.class, rec.imList());
        assertInstanceOf(ImmutableSet.class, rec.imSet());
        assertInstanceOf(ImmutableSortedSet.class, rec.imSortedSet());
        assertInstanceOf(ImmutableNavigableSet.class, rec.imNavSet());
        assertInstanceOf(ImmutableMap.class, rec.imMap());
        assertInstanceOf(ImmutableSortedMap.class, rec.imSortedMap());
        assertInstanceOf(ImmutableNavigableMap.class, rec.imNavMap());
        assertEquals(List.of(HBaseColumn.valueOf(10, 10), HBaseColumn.valueOf(2, 2)), List.copyOf(rec.imList()));
        assertEquals(2, rec.imSet().size());
        assertEquals(2, rec.imSortedSet().size());
        assertEquals(2, rec.imNavSet().size());
        assertEquals(Map.of(2L, HBaseColumn.valueOf(2, 2), 10L, HBaseColumn.valueOf(10, 10)), rec.imMap());
        assertEquals(List.of("2", "10"), List.copyOf(rec.imSortedMap().keySet()));
        assertEquals(List.of("2", "10"), List.copyOf(rec.imNavMap().keySet()));

        final AllImmutableBean bean = HBaseExecutor.toEntity(result, AllImmutableBean.class);
        assertEquals("row", bean.getId());
        assertInstanceOf(ImmutableList.class, bean.imList);
        assertInstanceOf(ImmutableSet.class, bean.imSet);
        assertInstanceOf(ImmutableSortedSet.class, bean.imSortedSet);
        assertInstanceOf(ImmutableNavigableSet.class, bean.imNavSet);
        assertInstanceOf(ImmutableMap.class, bean.imMap);
        assertInstanceOf(ImmutableSortedMap.class, bean.imSortedMap);
        assertInstanceOf(ImmutableNavigableMap.class, bean.imNavMap);
        assertEquals(List.of("2", "10"), List.copyOf(bean.imSortedMap.keySet()));
        assertEquals(List.of("2", "10"), List.copyOf(bean.imNavMap.keySet()));

        final List<Cell> csCells = new ArrayList<>(List.of(cell("sortedCs", 10, "10"), cell("sortedCs", 2, "2"), cell("navCs", 10, "10"), cell("navCs", 2, "2"),
                cell("concCs", 10, "10"), cell("concCs", 2, "2"), cell("cowList", 10, "10"), cell("cowList", 2, "2"), cell("cow_list", 10, "100")));
        csCells.sort(CellComparator.getInstance());

        final CharSequenceVersions csRow = HBaseExecutor.toEntity(Result.create(csCells), CharSequenceVersions.class);
        assertEquals(List.of("2", "10"), List.copyOf(csRow.sortedCs.keySet()));
        assertEquals(List.of("2", "10"), List.copyOf(csRow.navCs.keySet()));
        assertEquals(List.of("2", "10"), List.copyOf(csRow.concCs.keySet()));
        assertEquals(HBaseColumn.valueOf(10, 10), csRow.sortedCs.get(new StringBuilder("10")));
        assertEquals(HBaseColumn.valueOf(2, 2), csRow.sortedCs.get(CharBuffer.wrap("2")));
        assertEquals(HBaseColumn.valueOf(10, 10), csRow.navCs.get(new StringBuilder("10")));
        assertEquals(HBaseColumn.valueOf(2, 2), csRow.concCs.get(new StringBuilder("2")));
        assertTrue(csRow.sortedCs.containsKey(new StringBuilder("10")));
        assertEquals(List.of(HBaseColumn.valueOf(100, 10), HBaseColumn.valueOf(2, 2)), csRow.cowList);
    }

    // --- Bounded queues, nested/top-level containers & immutable owners ---

    @Test
    void arrayBlockingQueueVersionedPropertiesRoundTripOnBeansAndRecords() {
        final List<Cell> cells = new ArrayList<>();
        addDescendingVersions(cells, "cf", "history", "3", "2", "1");
        addDescendingVersions(cells, "nested", "history", "c", "b");
        cells.sort(CellComparator.getInstance());

        final QueueVersions mapped = HBaseExecutor.toEntity(Result.create(cells), QueueVersions.class);
        assertInstanceOf(ArrayBlockingQueue.class, mapped.getHistory());
        assertEquals(List.of(HBaseColumn.valueOf(3, 3L), HBaseColumn.valueOf(2, 2L), HBaseColumn.valueOf(1, 1L)), new ArrayList<>(mapped.getHistory()));
        assertEquals(0, mapped.getHistory().remainingCapacity());
        assertInstanceOf(ArrayBlockingQueue.class, mapped.getNested().getHistory());
        assertEquals(List.of(HBaseColumn.valueOf("c", 2L), HBaseColumn.valueOf("b", 1L)), new ArrayList<>(mapped.getNested().getHistory()));

        final QueueVersions source = new QueueVersions();
        source.setId("r1");
        source.setHistory(new ArrayBlockingQueue<>(8, false, List.of(HBaseColumn.valueOf(10, 5L), HBaseColumn.valueOf(20, 6L))));
        final QueueVersions back = HBaseExecutor.toEntity(Result.create(cellsOf(AnyPut.create(source))), QueueVersions.class);
        assertEquals("r1", back.getId());
        assertEquals(List.of(HBaseColumn.valueOf(20, 6L), HBaseColumn.valueOf(10, 5L)), new ArrayList<>(back.getHistory()));

        final QueueRecord rec = HBaseExecutor.toEntity(Result.create(sortedCells(rowCell("r1", "history", "", 3, "c"), rowCell("r1", "history", "", 2, "b"),
                rowCell("r1", "history", "", 1, "a"), rowCell("r1", "label", "", 1, "L"))), QueueRecord.class);
        final QueueRecordHolder holder = HBaseExecutor.toEntity(Result.create(
                sortedCells(rowCell("r1", "queue", "history", 2, "y"), rowCell("r1", "queue", "history", 1, "x"), rowCell("r1", "queue", "label", 1, "Q"))),
                QueueRecordHolder.class);
        final QueueRecord noVersions = HBaseExecutor.toEntity(Result.create(List.of(rowCell("r1", "label", "", 1, "only"))), QueueRecord.class);

        assertAll(() -> assertEquals("only", noVersions.label()), () -> assertNull(noVersions.history()),
                () -> assertInstanceOf(ArrayBlockingQueue.class, rec.history()),
                () -> assertEquals(List.of(HBaseColumn.valueOf("c", 3L), HBaseColumn.valueOf("b", 2L), HBaseColumn.valueOf("a", 1L)),
                        new ArrayList<>(rec.history())),
                () -> assertEquals(0, rec.history().remainingCapacity()), () -> assertEquals("L", rec.label()),
                () -> assertEquals("Q", holder.getQueue().label()),
                () -> assertEquals(List.of(HBaseColumn.valueOf("y", 2L), HBaseColumn.valueOf("x", 1L)), new ArrayList<>(holder.getQueue().history())),
                () -> assertEquals(0, holder.getQueue().history().remainingCapacity()));
    }

    @Test
    void versionedContainersReadAndWriteAcrossMutableImmutableRecordAndBuilderOwners() {
        final Result recordRes = Result.create(sortedCells(rowCell("row-x", "versions", "one", 2, "o2"), rowCell("row-x", "versions", "one", 1, "o1"),
                rowCell("row-x", "versions", "list", 4, "l4"), rowCell("row-x", "versions", "list", 3, "l3"), rowCell("row-x", "versions", "map", 8, "m8"),
                rowCell("row-x", "versions", "map", 7, "m7")));
        final VersionedRecord vr = HBaseExecutor.toEntity(recordRes, VersionedRecordHolder.class).getVersions();
        assertAll(() -> assertEquals("o2", vr.one().value()), () -> assertEquals(2L, vr.one().version()),
                () -> assertEquals(List.of("l4@4", "l3@3"), formatVersions(vr.list())),
                () -> assertEquals(List.of(7L, 8L), vr.map().keySet().stream().sorted().toList()), () -> assertEquals("m8", vr.map().get(8L).value()),
                () -> assertEquals("m7", vr.map().get(7L).value()));

        final Result immRes = Result
                .create(sortedCells(rowCell("row-x", "hist", "", 3, "h3"), rowCell("row-x", "hist", "", 2, "h2"), rowCell("row-x", "set", "", 2, "s2"),
                        rowCell("row-x", "set", "", 1, "s1"), rowCell("row-x", "ver", "", 5, "v5"), rowCell("row-x", "ver", "", 4, "v4"),
                        rowCell("row-x", "nested", "hist", 7, "n7"), rowCell("row-x", "nested", "hist", 6, "n6"), rowCell("row-x", "nested", "name", 1, "nm")));
        final ImmutableVersionedEntity imm = HBaseExecutor.toEntity(immRes, ImmutableVersionedEntity.class);
        final MutableVersionedEntity mut = HBaseExecutor.toEntity(immRes, MutableVersionedEntity.class);
        assertAll(() -> assertEquals(List.of("h3@3", "h2@2"), formatVersions(imm.getHist())),
                () -> assertEquals(List.of("s1@1", "s2@2"), formatVersions(imm.getSet()).stream().sorted().toList()),
                () -> assertEquals(List.of("v4@4", "v5@5"), formatVersions(imm.getVer().values()).stream().sorted().toList()),
                () -> assertEquals(List.of("n7@7", "n6@6"), formatVersions(imm.getNested().hist())), () -> assertEquals("nm", imm.getNested().name()),
                () -> assertEquals(List.of("h3@3", "h2@2"), formatVersions(mut.getHist())));

        final Result top = Result
                .create(sortedCells(rowCell("row-x", "name", "", 1, "n"), rowCell("row-x", "hist", "", 2, "h2"), rowCell("row-x", "hist", "", 1, "h1"),
                        rowCell("row-x", "ihist", "", 4, "i4"), rowCell("row-x", "ihist", "", 3, "i3"), rowCell("row-x", "iver", "", 8, "w8"),
                        rowCell("row-x", "iver", "", 7, "w7"), rowCell("row-x", "one", "", 10, "o10"), rowCell("row-x", "one", "", 9, "o9")));
        final Result nested = Result.create(sortedCells(rowCell("row-x", "nested", "name", 1, "n"), rowCell("row-x", "nested", "ihist", 4, "i4"),
                rowCell("row-x", "nested", "ihist", 3, "i3"), rowCell("row-x", "nested", "hist", 2, "h2"), rowCell("row-x", "nested", "hist", 1, "h1")));
        assertAll(() -> {
            final ImmutableVersionedTarget t = HBaseExecutor.toEntity(top, ImmutableVersionedTarget.class);
            assertEquals("n", t.name());
            assertEquals(List.of("h2@2", "h1@1"), formatVersions(t.hist()));
            assertEquals(List.of("i4@4", "i3@3"), formatVersions(t.ihist()));
            assertEquals("o10@10", t.one().value() + "@" + t.one().version());
        }, () -> {
            final BuiltVersioned bv = HBaseExecutor.toEntity(top, BuiltVersioned.class);
            assertEquals(List.of("i4@4", "i3@3"), formatVersions(bv.getIhist()));
            assertEquals(List.of("h2@2", "h1@1"), formatVersions(bv.getHist()));
        }, () -> {
            final BuiltVersioned bv = HBaseExecutor.toEntity(nested, BuiltVersionedHolder.class).getNested();
            assertEquals(List.of("i4@4", "i3@3"), formatVersions(bv.getIhist()));
            assertEquals(List.of("h2@2", "h1@1"), formatVersions(bv.getHist()));
        }, () -> {
            final ImmutableListValue ilv = HBaseExecutor.toEntity(nested, ImmutableListValueHolder.class).getNested();
            assertEquals(List.of("i4@4", "i3@3"), formatVersions(ilv.getIhist()));
        });
    }

    @Test
    void nestedAndTopLevelVersionedContainersRoundTripAndAllocateBeforeOtherColumns() {
        final Result nestedRes = Result.create(sortedCells(rowCell("r", "cfv", "single", 10, "sv"), rowCell("r", "cfv", "counters", 5, "1"),
                rowCell("r", "cfv", "counters", 6, "2"), rowCell("r", "cfv", "events", 7, "9"), rowCell("r", "cfv", "simple", 100, "a"),
                rowCell("r", "cfv", "simple", 90, "b"), rowCell("r", "cfv", "qn", 1, "lab")));
        final VersionedNestedHolder restored = HBaseExecutor.toEntity(nestedRes, VersionedNestedHolder.class);
        assertEquals(HBaseColumn.valueOf("sv", 10L), restored.getInner().getSingle());
        assertEquals(Map.of(5L, HBaseColumn.valueOf(1, 5L), 6L, HBaseColumn.valueOf(2, 6L)), restored.getInner().getCounters());
        assertEquals(List.of(HBaseColumn.valueOf(9, 7L)), restored.getInner().getEvents());
        assertEquals("a", restored.getInner().getSimple());
        assertEquals("lab", restored.getInner().getLabeled());

        final VersionedNestedHolder source = new VersionedNestedHolder();
        source.setId("rq5");
        final InnerVersions inner = new InnerVersions();
        inner.setLabeled("lab");
        inner.setSingle(HBaseColumn.valueOf("sv", 10L));
        inner.setCounters(new HashMap<>(Map.of(5L, HBaseColumn.valueOf(1, 5L), 6L, HBaseColumn.valueOf(2, 6L))));
        inner.setEvents(new ArrayList<>(List.of(HBaseColumn.valueOf(9, 7L))));
        inner.setSimple("s");
        source.setInner(inner);
        final AnyPut put = AnyPut.create(source);
        assertEquals(2, put.get("cfv", "counters").size());
        assertEquals(1, put.get("cfv", "events").size());
        assertEquals(10L, put.get("cfv", "single").getFirst().getTimestamp());

        final VersionedTopEntity top = HBaseExecutor.toEntity(Result.create(sortedCells(rowCell("r", "cft", "name", 1, "nm"),
                rowCell("r", "cft", "counters", 5, "1"), rowCell("r", "cft", "counters", 6, "2"), rowCell("r", "cft", "events", 7, "9"))),
                VersionedTopEntity.class);
        assertEquals("nm", top.getName());
        assertEquals(Map.of(5L, HBaseColumn.valueOf(1, 5L), 6L, HBaseColumn.valueOf(2, 6L)), top.getCounters());
        assertEquals(List.of(HBaseColumn.valueOf(9, 7L)), top.getEvents());

        final NestedMapHolder mapOnly = HBaseExecutor.toEntity(Result.create(List.of(rowCell("row-map", "nested", "labels", 9, "hello"))),
                NestedMapHolder.class);
        assertEquals(Map.of(9L, HBaseColumn.valueOf("hello", 9L)), mapOnly.getNested().getLabels());

        final NestedFlagHolder flagOnly = HBaseExecutor.toEntity(Result.create(List.of(rowCell("row-flag", "nested", "flag", 4, "on"))),
                NestedFlagHolder.class);
        assertEquals(HBaseColumn.valueOf("on", 4L), flagOnly.getNested().getFlag());

        final NestedCityHolder city = HBaseExecutor.toEntity(
                Result.create(sortedCells(rowCell("row-city", "nested", "city", 1, "older"), rowCell("row-city", "nested", "city", 5, "newer"))),
                NestedCityHolder.class);
        assertEquals("newer", city.getNested().getCity());
    }

    // --- CopyOnWrite versioned collections & linear allocation contracts ---

    @Test
    void copyOnWriteVersionedCollectionsAndSetsKeepOrderAliasesAndNulls() {
        final List<Cell> cells = new ArrayList<>();
        addDescendingVersions(cells, "cf", "history", "7", "", "7");
        addDescendingVersions(cells, "nested", "history", "7", "", "7");
        cells.sort(CellComparator.getInstance());

        final CowVersionedRow mapped = HBaseExecutor.toEntity(Result.create(cells), CowVersionedRow.class);
        final List<HBaseColumn<Integer>> expected = List.of(HBaseColumn.valueOf(7, 3L), HBaseColumn.<Integer> valueOf(null, 2L), HBaseColumn.valueOf(7, 1L));
        assertInstanceOf(CopyOnWriteArrayList.class, mapped.getHistory());
        assertEquals(expected, mapped.getHistory());
        assertInstanceOf(CopyOnWriteArrayList.class, mapped.getNested().getHistory());
        assertEquals(expected, mapped.getNested().getHistory());

        final List<Cell> recCells = new ArrayList<>();
        addDescendingVersions(recCells, "cf", "history", "3", "2", "1");
        final CowVersionedRecord rec = HBaseExecutor.toEntity(Result.create(recCells), CowVersionedRecord.class);
        assertInstanceOf(CopyOnWriteArrayList.class, rec.history());
        assertEquals(List.of(HBaseColumn.valueOf(3, 3L), HBaseColumn.valueOf(2, 2L), HBaseColumn.valueOf(1, 1L)), rec.history());

        final SubclassCowVersions sub = HBaseExecutor.toEntity(Result.create(recCells), SubclassCowVersions.class);
        assertEquals(3, sub.getHistory().addCalls);
        assertEquals(List.of(HBaseColumn.valueOf(3, 3L), HBaseColumn.valueOf(2, 2L), HBaseColumn.valueOf(1, 1L)), sub.getHistory());

        final Versions cowSetRow = read(cell("copySet", 70, "1"), cell("copy_set", 70, "70"), cell("copy_set", 9, ""));
        assertInstanceOf(CopyOnWriteArraySet.class, cowSetRow.copySet);
        assertEquals(List.of(EXPECTED.getFirst(), HBaseColumn.<Integer> valueOf(null, 9)), List.copyOf(cowSetRow.copySet));
    }

    @Test
    void copyOnWriteVersionListAndSetAllocationGrowLinearly() {
        final Result small = versionedResult(256);
        final Result large = versionedResult(1024);

        assertEquals(256, HBaseExecutor.toEntity(small, CowVersionedRow.class).getHistory().size());
        assertEquals(1024, HBaseExecutor.toEntity(large, CowVersionedRow.class).getHistory().size());
        AllocationAssertions.assertLinearAllocation("HBase copy-on-write versioned columns", () -> HBaseExecutor.toEntity(small, CowVersionedRow.class),
                () -> HBaseExecutor.toEntity(large, CowVersionedRow.class));

        assertEquals(256, HBaseExecutor.toEntity(small, CowVersionSetRecord.class).history().size());
        assertEquals(1024, HBaseExecutor.toEntity(large, CowVersionSetRecord.class).history().size());
        AllocationAssertions.assertLinearAllocation("HBase copy-on-write versioned set", () -> HBaseExecutor.toEntity(small, CowVersionSetRecord.class),
                () -> HBaseExecutor.toEntity(large, CowVersionSetRecord.class));
    }

    // --- Versioned map key conversion, ordering, serialization & validation ---

    @Test
    void versionedMapKeysConvertToDeclaredKeyTypeAndPreserveVersionOrder() throws Exception {
        final List<Cell> cells = new ArrayList<>();
        for (final PropInfo propInfo : ParserUtil.getBeanInfo(VersionKeys.class).propInfoList) {
            if (propInfo.jsonXmlType.isMap()) {
                addKeyCells(cells, "f", propInfo.name, KEY_VERSIONS);
            }
        }
        addKeyCells(cells, "n", "texts", KEY_VERSIONS);
        addKeyCells(cells, "g", "value", KEY_VERSIONS);

        final VersionKeys read = HBaseExecutor.toEntity(Result.create(sortedCells(cells.toArray(new Cell[0]))), VersionKeys.class);
        assertKeys(read.getStrings(), String::valueOf, "strings");
        assertKeys(read.getCharSequences(), String::valueOf, "charSequences");
        assertKeys(read.getObjects(), v -> v, "objects");
        assertKeys(read.getNumbers(), v -> v, "numbers");
        assertKeys(read.getLongs(), v -> v, "longs");
        assertKeys(read.getInts(), v -> (int) v, "ints");
        assertKeys(read.getShorts(), v -> (short) v, "shorts");
        assertKeys(read.getBytes(), v -> (byte) v, "bytes");
        assertKeys(read.getDoubles(), v -> (double) v, "doubles");
        assertKeys(read.getFloats(), v -> (float) v, "floats");
        assertKeys(read.getBigIntegers(), BigInteger::valueOf, "bigIntegers");
        assertKeys(read.getBigDecimals(), BigDecimal::valueOf, "bigDecimals");
        assertKeys(read.getDates(), Date::new, "dates");
        assertKeys(read.getSqlDates(), java.sql.Date::new, "sqlDates");
        assertKeys(read.getSqlTimes(), java.sql.Time::new, "sqlTimes");
        assertKeys(read.getTimestamps(), java.sql.Timestamp::new, "timestamps");
        assertKeys(read.getInstants(), Instant::ofEpochMilli, "instants");
        assertKeys(read.getZoned(), v -> Instant.ofEpochMilli(v).atZone(ZoneOffset.UTC), "zoned");
        assertKeys(read.getOffsets(), v -> Instant.ofEpochMilli(v).atOffset(ZoneOffset.UTC), "offsets");
        assertKeys(read.getLocalDateTimes(), v -> LocalDateTime.ofInstant(Instant.ofEpochMilli(v), ZoneOffset.UTC), "localDateTimes");
        assertKeys(read.getInner().getTexts(), String::valueOf, "inner.texts");
        assertKeys(read.getGeneric().getValue(), v -> (int) v, "generic");

        assertEquals(KEY_VERSIONS.length, read.getCalendars().size());
        for (final Map.Entry<Calendar, HBaseColumn<String>> entry : read.getCalendars().entrySet()) {
            final GregorianCalendar cal = assertInstanceOf(GregorianCalendar.class, entry.getKey());
            assertEquals(entry.getValue().version(), cal.getTimeInMillis());
            assertEquals(0, cal.getTimeZone().getRawOffset());
        }

        final List<String> versionOrder = List.of("9", "10", "100");
        for (final SortedMap<String, HBaseColumn<String>> sorted : List.of(read.getTreeStrings(), read.getSortedStrings(), read.getNavigableStrings(),
                read.getSkipListStrings(), read.getConcurrentNavigableStrings())) {
            assertEquals(versionOrder, new ArrayList<>(sorted.keySet()));
            assertKeys(sorted, String::valueOf, "sorted");
        }
        assertEquals(List.of(9, 10, 100), new ArrayList<>(read.getTreeInts().keySet()));

        final TreeMap<String, HBaseColumn<String>> treeStrings = read.getTreeStrings();
        final var order = treeStrings.comparator();
        treeStrings.put("x", HBaseColumn.valueOf("x", 1L));
        treeStrings.put("-5", HBaseColumn.valueOf("y", 1L));
        treeStrings.put("010", HBaseColumn.valueOf("z", 1L));
        treeStrings.put("99999999999999999999", HBaseColumn.valueOf("w", 1L));
        assertEquals(List.of("-5", "9", "10", "100", "010", "99999999999999999999", "x"), new ArrayList<>(treeStrings.keySet()));

        final ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(baos)) {
            out.writeObject(order);
        }
        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(baos.toByteArray()))) {
            assertSame(order, in.readObject());
        }
        final TreeSet<String> keys = new TreeSet<>(order);
        keys.addAll(List.of("10", "9", "0", "-0", "-", "", "+1", "-9223372036854775809", "9223372036854775808", "-9223372036854775808", "9223372036854775807"));
        assertEquals(List.of("-9223372036854775808", "0", "9", "10", "9223372036854775807", "", "+1", "-", "-0", "-9223372036854775809", "9223372036854775808"),
                new ArrayList<>(keys));

        final VersionKeys writeEntity = new VersionKeys();
        writeEntity.setId("r1");
        final Map<String, HBaseColumn<String>> strings = new LinkedHashMap<>();
        strings.put("x", HBaseColumn.valueOf("a", 5L));
        strings.put("y", HBaseColumn.valueOf("b", 6L));
        writeEntity.setStrings(strings);
        final List<Cell> writtenCells = cellsOf(AnyPut.create(writeEntity));
        assertEquals(List.of("strings@6=b", "strings@5=a"),
                writtenCells.stream()
                        .map(c -> Bytes.toString(CellUtil.cloneQualifier(c)) + "@" + c.getTimestamp() + "=" + Bytes.toString(CellUtil.cloneValue(c)))
                        .toList());
        final VersionKeys readBack = HBaseExecutor.toEntity(Result.create(writtenCells), VersionKeys.class);
        assertEquals("a", readBack.getStrings().get("5").value());
        assertEquals("b", readBack.getStrings().get("6").value());
    }

    @Test
    void versionedMapKeyRangeLimitsUnsupportedKeyTypesAndWriteValidation() {
        final long maxExactDouble = 1L << 53;
        final BadVersionKeys doubleEntity = new BadVersionKeys();
        doubleEntity.setId("r");
        doubleEntity.setDoubles(Map.of(0d, HBaseColumn.valueOf("value", maxExactDouble)));
        final BadVersionKeys doubleRead = HBaseExecutor.toEntity(Result.create(cellsOf(AnyPut.create(doubleEntity))), BadVersionKeys.class);
        assertEquals(Set.of((double) maxExactDouble), doubleRead.getDoubles().keySet());
        assertEquals("value", doubleRead.getDoubles().get((double) maxExactDouble).value());

        assertBadKeyReadFails("f", "ints", 3_000_000_000L, "'ints'", "Integer", "does not fit");
        assertBadKeyReadFails("f", "bytes", 200L, "'bytes'", "Byte", "does not fit");
        assertBadKeyReadFails("f", "floats", 1_700_000_000_001L, "'floats'", "Float", "does not fit");
        assertBadKeyReadFails("f", "doubles", (1L << 53) + 1, "'doubles'", "Double", "does not fit");
        assertBadKeyReadFails("f", "doubles", Long.MAX_VALUE - 1, "'doubles'", "Double", "does not fit");
        assertBadKeyReadFails("f", "booleans", 5L, "'booleans'", "Boolean", "Unsupported key type");
        assertBadKeyReadFails("f", "uuids", 5L, "'uuids'", "UUID", "Unsupported key type");
        assertBadKeyReadFails("f", "localDates", 0L, "'localDates'", "LocalDate", "Unsupported key type");
        assertBadKeyReadFails("g", "value", 40_000L, "'value'", "Short", "does not fit");
        assertBadKeyReadFails("f", "units", 5L, "'units'", "java.util.concurrent.TimeUnit", "Unsupported key type", "Map<Long, ...>");

        final List<Cell> edgeCells = new ArrayList<>();
        addKeyCells(edgeCells, "f", "ints", Integer.MAX_VALUE, Integer.MIN_VALUE & 0xFFFFFFFFL, 5L);
        addKeyCells(edgeCells, "f", "bytes", 127L);
        addKeyCells(edgeCells, "f", "floats", 1L << 40);
        addKeyCells(edgeCells, "f", "doubles", 1_700_000_000_001L);
        addKeyCells(edgeCells, "g", "value", 32_767L);
        assertThrows(IllegalArgumentException.class,
                () -> HBaseExecutor.toEntity(Result.create(sortedCells(edgeCells.toArray(new Cell[0]))), BadVersionKeys.class));
        edgeCells.remove(1);
        final BadVersionKeys fitRead = HBaseExecutor.toEntity(Result.create(sortedCells(edgeCells.toArray(new Cell[0]))), BadVersionKeys.class);
        assertEquals(List.of(5, Integer.MAX_VALUE), new ArrayList<>(new TreeMap<>(fitRead.getInts()).keySet()));
        assertEquals(Byte.valueOf((byte) 127), fitRead.getBytes().keySet().iterator().next());
        assertEquals(Float.valueOf(1L << 40), fitRead.getFloats().keySet().iterator().next());
        assertEquals(Double.valueOf(1_700_000_000_001L), fitRead.getDoubles().keySet().iterator().next());
        assertEquals(Short.valueOf((short) 32_767), fitRead.getGeneric().getValue().keySet().iterator().next());

        assertBadKeyWriteFails(withMap("ints", 3_000_000_000L), "'ints'", "java.lang.Integer", "does not fit");
        assertBadKeyWriteFails(withMap("ints", 5L, (Long) null), "'ints'", "java.lang.Integer", "left to the server", "Map<Long, ...>");
        assertBadKeyWriteFails(withMap("shorts", (Long) null), "'shorts'", "java.lang.Short", "left to the server");
        assertBadKeyWriteFails(withMap("bytes", 200L), "'bytes'", "java.lang.Byte", "does not fit");
        assertBadKeyWriteFails(withMap("bytes", (Long) null), "'bytes'", "left to the server");
        assertBadKeyWriteFails(withMap("floats", (Long) null), "'floats'", "java.lang.Float", "left to the server");
        assertBadKeyWriteFails(withMap("floats", 1_700_000_000_001L), "'floats'", "does not fit");
        assertBadKeyWriteFails(withMap("doubles", (1L << 53) + 1), "'doubles'", "java.lang.Double", "does not fit");
        assertBadKeyWriteFails(withMap("booleans", 5L), "'booleans'", "java.lang.Boolean", "Unsupported key type", "Map<Long, ...>");
        assertBadKeyWriteFails(withMap("units", (Long) null), "'units'", "java.util.concurrent.TimeUnit", "Unsupported key type");
        assertBadKeyWriteFails(withMap("uuids", 1L), "'uuids'", "java.util.UUID", "Unsupported key type");
        assertBadKeyWriteFails(withMap("localDates", 1L), "'localDates'", "java.time.LocalDate", "Unsupported key type");
        assertBadKeyWriteFails(withMap("generic", 40_000L), "'value'", "java.lang.Short", "does not fit");

        final BadVersionKeys fits = withMap("ints", 5L, 6L);
        fits.setBytes(withMap("bytes", 127L).getBytes());
        fits.setFloats(withMap("floats", 1L << 40).getFloats());
        fits.setGeneric(withMap("generic", 32_767L).getGeneric());
        final BadVersionKeys fitsRead = HBaseExecutor.toEntity(Result.create(cellsOf(AnyPut.create(fits))), BadVersionKeys.class);
        assertEquals("v0", fitsRead.getInts().get(5).value());
        assertEquals("v1", fitsRead.getInts().get(6).value());
        assertEquals("v0", fitsRead.getBytes().get((byte) 127).value());
        assertEquals("v0", fitsRead.getFloats().get((float) (1L << 40)).value());
        assertEquals("v0", fitsRead.getGeneric().getValue().get((short) 32_767).value());

        final BadVersionKeys serverVersions = withMap("longs", (Long) null);
        serverVersions.setObjects(withMap("objects", (Long) null).getObjects());
        serverVersions.setStrings(withMap("strings", (Long) null).getStrings());
        serverVersions.setDoubles(withMap("doubles", (Long) null).getDoubles());
        final List<Cell> serverCells = cellsOf(AnyPut.create(serverVersions));
        assertEquals(4, serverCells.size());
        final List<Cell> stored = new ArrayList<>();
        for (final Cell c : serverCells) {
            assertEquals(Long.MAX_VALUE, c.getTimestamp());
            stored.add(new KeyValue(ROW_R1, CellUtil.cloneFamily(c), CellUtil.cloneQualifier(c), 1_700_000_000_001L, CellUtil.cloneValue(c)));
        }
        final BadVersionKeys serverRead = HBaseExecutor.toEntity(Result.create(sortedCells(stored.toArray(new Cell[0]))), BadVersionKeys.class);
        assertEquals("v0", serverRead.getLongs().get(1_700_000_000_001L).value());
        assertEquals("v0", serverRead.getObjects().get(1_700_000_000_001L).value());
        assertEquals("v0", serverRead.getStrings().get("1700000000001").value());
        assertEquals("v0", serverRead.getDoubles().get(1_700_000_000_001d).value());
    }

    @Test
    @SuppressWarnings("unchecked")
    void versionedValueTypeRawContainersDuplicateCellsGregorianCalendarFloatOverflowAndCharSequenceCompare() throws Exception {
        assertNull(HBaseExecutor.versionedValueType(N.typeOf(List.class)));
        assertNull(HBaseExecutor.versionedValueType(N.typeOf(Map.class)));

        final Result duplicateMapAndSet = Result.create(new Cell[] { rowCell("r1", "f", "map", 5L, "first"), rowCell("r1", "f", "map", 5L, "second"),
                rowCell("r1", "f", "set", 7L, "42"), rowCell("r1", "f", "set", 7L, "42") });
        final DuplicateVersionRow dupRead = HBaseExecutor.toEntity(duplicateMapAndSet, DuplicateVersionRow.class);
        assertEquals(Map.of(5L, HBaseColumn.valueOf("second", 5L)), dupRead.getMap());
        assertEquals(Set.of(HBaseColumn.valueOf(42, 7L)), dupRead.getSet());

        final GregorianVersionKeys calRead = HBaseExecutor.toEntity(Result.create(List.of(rowCell("r1", "f", "calendars", 10L, "ten"))),
                GregorianVersionKeys.class);
        assertEquals(1, calRead.getCalendars().size());
        final GregorianCalendar calKey = calRead.getCalendars().keySet().iterator().next();
        assertEquals(10L, calKey.getTimeInMillis());
        assertEquals("ten", calRead.getCalendars().get(calKey).value());

        assertBadKeyReadFails("f", "floats", Long.MAX_VALUE, "'floats'", "Float", "does not fit");

        final VersionKeys sorted = HBaseExecutor.toEntity(Result.create(List.of(rowCell("r1", "f", "treeStrings", 10L, "ten"))), VersionKeys.class);
        final Comparator<Object> versionOrder = (Comparator<Object>) (Comparator<?>) sorted.getTreeStrings().comparator();
        assertTrue(versionOrder.compare("10", new StringBuilder("9")) > 0);
        assertTrue(versionOrder.compare(new StringBuilder("9"), "10") < 0);
        assertEquals(0, versionOrder.compare(new StringBuilder("10"), CharBuffer.wrap("10")));

        final Method keyKindOf = HBaseExecutor.class.getDeclaredMethod("versionKeyKindOf", Class.class);
        keyKindOf.setAccessible(true);
        assertEquals("LONG", keyKindOf.invoke(null, long.class).toString());
        assertEquals("INTEGER", keyKindOf.invoke(null, int.class).toString());
        assertEquals("SHORT", keyKindOf.invoke(null, short.class).toString());
        assertEquals("BYTE", keyKindOf.invoke(null, byte.class).toString());
        assertEquals("DOUBLE", keyKindOf.invoke(null, double.class).toString());
        assertEquals("FLOAT", keyKindOf.invoke(null, float.class).toString());
    }

    // --- Value classes without a text codec ---

    @Test
    void valueClassWithoutATextCodecFailsInsteadOfHoldingAString() {
        for (final String column : List.of("wrapped", "latest", "history", "byVersion")) {
            final Result result = Result.create(List.of(rowCell("r1", "f", column, 5L, "2020")));
            final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toEntity(result, YearRow.class), column);
            assertEquals("Conversion returned java.lang.String for java.time.Year", failure.getMessage(), column);
        }

        final YearRow row = HBaseExecutor.toEntity(Result.create(List.of(rowCell("r1", "f", "untyped", 5L, "2020"))), YearRow.class);
        assertEquals(HBaseColumn.valueOf("2020", 5L), row.untyped);
    }

    // --- Helpers ---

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

    private static Cell rowCell(final String row, final String family, final String qualifier, final long ts, final String value) {
        return new KeyValue(Bytes.toBytes(row), Bytes.toBytes(family), Bytes.toBytes(qualifier), ts, Bytes.toBytes(value));
    }

    private static Versions read(final Cell... cells) {
        return HBaseExecutor.toEntity(Result.create(sortedCells(cells)), Versions.class);
    }

    private static List<Cell> sortedCells(final Cell... cells) {
        final List<Cell> ordered = new ArrayList<>(Arrays.asList(cells));
        ordered.sort(CellComparator.getInstance());
        return ordered;
    }

    private static List<Cell> cellsOf(final AnyPut put) {
        final List<Cell> cells = new ArrayList<>();
        put.val().getFamilyCellMap().values().forEach(cells::addAll);
        cells.sort(CellComparator.getInstance());
        return cells;
    }

    private static void addDescendingVersions(final List<Cell> cells, final String family, final String qualifier, final String... values) {
        for (int i = 0; i < values.length; i++) {
            cells.add(new KeyValue(Bytes.toBytes("row"), Bytes.toBytes(family), Bytes.toBytes(qualifier), values.length - i, Bytes.toBytes(values[i])));
        }
    }

    private static Result versionedResult(final int size) {
        final List<Cell> cells = new ArrayList<>(size);
        final byte[] row = Bytes.toBytes("row");
        final byte[] family = Bytes.toBytes("cf");
        final byte[] qualifier = Bytes.toBytes("history");
        final byte[] value = Bytes.toBytes("7");
        for (int i = size; i > 0; i--) {
            cells.add(new KeyValue(row, family, qualifier, i, value));
        }
        return Result.create(cells);
    }

    private static List<String> formatVersions(final Collection<HBaseColumn<String>> columns) {
        return columns.stream().map(c -> c.value() + "@" + c.version()).toList();
    }

    private static void addKeyCells(final List<Cell> cells, final String family, final String qualifier, final long... versions) {
        for (final long version : versions) {
            cells.add(new KeyValue(ROW_R1, Bytes.toBytes(family), Bytes.toBytes(qualifier), version, Bytes.toBytes("v" + version)));
        }
    }

    private static void assertKeys(final Map<?, ? extends HBaseColumn<?>> map, final LongFunction<Object> key, final String label) {
        assertEquals(KEY_VERSIONS.length, map.size(), label);
        for (final Map.Entry<?, ? extends HBaseColumn<?>> entry : map.entrySet()) {
            final long version = entry.getValue().version();
            final Object expectedKey = key.apply(version);
            assertEquals(expectedKey, entry.getKey(), label);
            assertSame(expectedKey.getClass(), entry.getKey().getClass(), label);
            assertEquals("v" + version, entry.getValue().value(), label);
        }
    }

    private static void assertBadKeyReadFails(final String family, final String qualifier, final long version, final String... messageParts) {
        final List<Cell> cells = new ArrayList<>();
        addKeyCells(cells, family, qualifier, version);
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> HBaseExecutor.toEntity(Result.create(sortedCells(cells.toArray(new Cell[0]))), BadVersionKeys.class));
        for (final String part : messageParts) {
            assertTrue(e.getMessage().contains(part), e.getMessage());
        }
    }

    private static BadVersionKeys withMap(final String prop, final Long... versions) {
        final BadVersionKeys entity = new BadVersionKeys();
        entity.setId("r1");
        final Map<Object, HBaseColumn<String>> map = new LinkedHashMap<>();
        int i = 0;
        for (final Long version : versions) {
            map.put(i, version == null ? HBaseColumn.valueOf("v" + i) : HBaseColumn.valueOf("v" + i, version));
            i++;
        }
        if (prop.equals("generic")) {
            Beans.setPropValue(entity, prop, ValueBox.of(map));
        } else {
            Beans.setPropValue(entity, prop, map);
        }
        return entity;
    }

    private static void assertBadKeyWriteFails(final BadVersionKeys entity, final String... messageParts) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> AnyPut.create(entity));
        for (final String part : messageParts) {
            assertTrue(e.getMessage().contains(part), e.getMessage());
        }
        final BadVersionKeys good = new BadVersionKeys();
        good.setId("r0");
        good.setLongs(Map.of(1L, HBaseColumn.valueOf("x", 1L)));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.create(List.of(good, entity)));
    }

    // --- Fixtures ---

    @ColumnFamily("f")
    public static class YearRow {
        public Optional<Year> wrapped;
        public HBaseColumn<Year> latest;
        public List<HBaseColumn<Year>> history;
        public Map<Long, HBaseColumn<Year>> byVersion;
        public HBaseColumn<Object> untyped;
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

    public static class LegacyPlainSet {
        @ColumnFamily("f")
        public History<Set<HBaseColumn<Integer>>> detail;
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

    @ColumnFamily("f")
    public record AllImmutableRecord(ImmutableList<HBaseColumn<Integer>> imList, ImmutableSet<HBaseColumn<Integer>> imSet,
            ImmutableSortedSet<HBaseColumn<Integer>> imSortedSet, ImmutableNavigableSet<HBaseColumn<Integer>> imNavSet,
            ImmutableMap<Long, HBaseColumn<Integer>> imMap, ImmutableSortedMap<String, HBaseColumn<Integer>> imSortedMap,
            ImmutableNavigableMap<String, HBaseColumn<Integer>> imNavMap) {
    }

    @ColumnFamily("f")
    public static class AllImmutableBean {
        private String id;
        public ImmutableList<HBaseColumn<Integer>> imList;
        public ImmutableSet<HBaseColumn<Integer>> imSet;
        public ImmutableSortedSet<HBaseColumn<Integer>> imSortedSet;
        public ImmutableNavigableSet<HBaseColumn<Integer>> imNavSet;
        public ImmutableMap<Long, HBaseColumn<Integer>> imMap;
        public ImmutableSortedMap<String, HBaseColumn<Integer>> imSortedMap;
        public ImmutableNavigableMap<String, HBaseColumn<Integer>> imNavMap;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }
    }

    @ColumnFamily("f")
    public static class CharSequenceVersions {
        private String id;
        public SortedMap<CharSequence, HBaseColumn<Integer>> sortedCs;
        public NavigableMap<CharSequence, HBaseColumn<Integer>> navCs;
        public ConcurrentNavigableMap<CharSequence, HBaseColumn<Integer>> concCs;
        public CopyOnWriteArrayList<HBaseColumn<Integer>> cowList;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }
    }

    @Data
    @ColumnFamily("cf")
    public static class QueueVersions {
        @Id
        private String id;
        private ArrayBlockingQueue<HBaseColumn<Integer>> history;
        @ColumnFamily("nested")
        private NestedQueueVersions nested;
    }

    @Data
    public static class NestedQueueVersions {
        private ArrayBlockingQueue<HBaseColumn<String>> history;
    }

    public record QueueRecord(ArrayBlockingQueue<HBaseColumn<String>> history, String label) {
    }

    @Data
    public static class QueueRecordHolder {
        @Id
        private String id;
        private QueueRecord queue;
    }

    public record VersionedRecord(HBaseColumn<String> one, List<HBaseColumn<String>> list, Map<Long, HBaseColumn<String>> map) {
    }

    @Data
    public static class VersionedRecordHolder {
        @Id
        private String id;
        private VersionedRecord versions;
    }

    public record ImmutableVersionedRecord(ImmutableList<HBaseColumn<String>> hist, String name) {
    }

    @Data
    public static class ImmutableVersionedEntity {
        @Id
        private String id;
        private ImmutableList<HBaseColumn<String>> hist;
        private ImmutableSet<HBaseColumn<String>> set;
        private ImmutableMap<Long, HBaseColumn<String>> ver;
        private ImmutableVersionedRecord nested;
    }

    @Data
    public static class MutableVersionedEntity {
        @Id
        private String id;
        private List<HBaseColumn<String>> hist;
        private Map<Long, HBaseColumn<String>> ver;
    }

    public record ImmutableVersionedTarget(String name, List<HBaseColumn<String>> hist, ImmutableList<HBaseColumn<String>> ihist,
            ImmutableMap<Long, HBaseColumn<String>> iver, HBaseColumn<String> one) {
    }

    public static final class BuiltVersioned {
        private final String name;
        private final ImmutableList<HBaseColumn<String>> ihist;
        private final List<HBaseColumn<String>> hist;

        private BuiltVersioned(final String name, final ImmutableList<HBaseColumn<String>> ihist, final List<HBaseColumn<String>> hist) {
            this.name = name;
            this.ihist = ihist;
            this.hist = hist;
        }

        public String getName() {
            return name;
        }

        public ImmutableList<HBaseColumn<String>> getIhist() {
            return ihist;
        }

        public List<HBaseColumn<String>> getHist() {
            return hist;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private String name;
            private ImmutableList<HBaseColumn<String>> ihist;
            private List<HBaseColumn<String>> hist;

            public Builder name(final String name) {
                this.name = name;
                return this;
            }

            public Builder ihist(final ImmutableList<HBaseColumn<String>> ihist) {
                this.ihist = ihist;
                return this;
            }

            public Builder hist(final List<HBaseColumn<String>> hist) {
                this.hist = hist;
                return this;
            }

            public BuiltVersioned build() {
                return new BuiltVersioned(name, ihist, hist);
            }
        }
    }

    @Data
    public static class BuiltVersionedHolder {
        @Id
        private String id;
        private BuiltVersioned nested;
    }

    @Data
    public static class ImmutableListValue {
        private String name;
        private ImmutableList<HBaseColumn<String>> ihist;
    }

    @Data
    public static class ImmutableListValueHolder {
        @Id
        private String id;
        private ImmutableListValue nested;
    }

    @Data
    public static class InnerVersions {
        @Column("qn")
        private String labeled;
        private HBaseColumn<String> single;
        private Map<Long, HBaseColumn<Integer>> counters;
        private List<HBaseColumn<Integer>> events;
        private String simple;
    }

    @Data
    @ColumnFamily("cfv")
    public static class VersionedNestedHolder {
        private String id;
        private InnerVersions inner;
    }

    @Data
    @ColumnFamily("cft")
    public static class VersionedTopEntity {
        private String name;
        private Map<Long, HBaseColumn<Integer>> counters;
        private List<HBaseColumn<Integer>> events;
    }

    @Data
    @NoArgsConstructor
    public static class NestedLabels {
        private Map<Long, HBaseColumn<String>> labels;
    }

    @Data
    @NoArgsConstructor
    public static class NestedMapHolder {
        @Id
        private String id;
        private NestedLabels nested;
    }

    @Data
    @NoArgsConstructor
    public static class NestedFlag {
        private HBaseColumn<String> flag;
    }

    @Data
    @NoArgsConstructor
    public static class NestedFlagHolder {
        @Id
        private String id;
        private NestedFlag nested;
    }

    @Data
    @NoArgsConstructor
    public static class NestedCity {
        private String city;
    }

    @Data
    @NoArgsConstructor
    public static class NestedCityHolder {
        @Id
        private String id;
        private NestedCity nested;
    }

    @Data
    @ColumnFamily("cf")
    public static class CowVersionedRow {
        private CopyOnWriteArrayList<HBaseColumn<Integer>> history;
        @ColumnFamily("nested")
        private CowNestedVersions nested;
    }

    @Data
    public static class CowNestedVersions {
        private CopyOnWriteArrayList<HBaseColumn<Integer>> history;
    }

    @ColumnFamily("cf")
    public record CowVersionedRecord(CopyOnWriteArrayList<HBaseColumn<Integer>> history) {
    }

    @ColumnFamily("cf")
    public record CowVersionSetRecord(CopyOnWriteArraySet<HBaseColumn<Integer>> history) {
    }

    @Data
    @ColumnFamily("cf")
    public static class SubclassCowVersions {
        private ObservedCowHistory<HBaseColumn<Integer>> history;
    }

    public static class ObservedCowHistory<E> extends CopyOnWriteArrayList<E> {
        private static final long serialVersionUID = 1L;
        private int addCalls;

        @Override
        public boolean add(final E value) {
            addCalls++;
            return super.add(value);
        }
    }

    @Data
    @NoArgsConstructor
    public static class ValueBox<T> {
        private T value;

        static <T> ValueBox<T> of(final T value) {
            final ValueBox<T> box = new ValueBox<>();
            box.setValue(value);
            return box;
        }
    }

    @Data
    @NoArgsConstructor
    public static class KeyInner {
        private Map<String, HBaseColumn<String>> texts;
    }

    @Data
    @NoArgsConstructor
    public static class VersionKeys {
        @Id
        private String id;
        @ColumnFamily("f")
        private Map<String, HBaseColumn<String>> strings;
        @ColumnFamily("f")
        private Map<CharSequence, HBaseColumn<String>> charSequences;
        @ColumnFamily("f")
        private Map<Object, HBaseColumn<String>> objects;
        @ColumnFamily("f")
        private Map<Number, HBaseColumn<String>> numbers;
        @ColumnFamily("f")
        private Map<Long, HBaseColumn<String>> longs;
        @ColumnFamily("f")
        private Map<Integer, HBaseColumn<String>> ints;
        @ColumnFamily("f")
        private Map<Short, HBaseColumn<String>> shorts;
        @ColumnFamily("f")
        private Map<Byte, HBaseColumn<String>> bytes;
        @ColumnFamily("f")
        private Map<Double, HBaseColumn<String>> doubles;
        @ColumnFamily("f")
        private Map<Float, HBaseColumn<String>> floats;
        @ColumnFamily("f")
        private Map<BigInteger, HBaseColumn<String>> bigIntegers;
        @ColumnFamily("f")
        private Map<BigDecimal, HBaseColumn<String>> bigDecimals;
        @ColumnFamily("f")
        private Map<Date, HBaseColumn<String>> dates;
        @ColumnFamily("f")
        private Map<java.sql.Date, HBaseColumn<String>> sqlDates;
        @ColumnFamily("f")
        private Map<java.sql.Time, HBaseColumn<String>> sqlTimes;
        @ColumnFamily("f")
        private Map<java.sql.Timestamp, HBaseColumn<String>> timestamps;
        @ColumnFamily("f")
        private Map<Instant, HBaseColumn<String>> instants;
        @ColumnFamily("f")
        private Map<Calendar, HBaseColumn<String>> calendars;
        @ColumnFamily("f")
        private Map<ZonedDateTime, HBaseColumn<String>> zoned;
        @ColumnFamily("f")
        private Map<OffsetDateTime, HBaseColumn<String>> offsets;
        @ColumnFamily("f")
        private Map<LocalDateTime, HBaseColumn<String>> localDateTimes;
        @ColumnFamily("f")
        private TreeMap<String, HBaseColumn<String>> treeStrings;
        @ColumnFamily("f")
        private SortedMap<String, HBaseColumn<String>> sortedStrings;
        @ColumnFamily("f")
        private NavigableMap<String, HBaseColumn<String>> navigableStrings;
        @ColumnFamily("f")
        private ConcurrentSkipListMap<String, HBaseColumn<String>> skipListStrings;
        @ColumnFamily("f")
        private ConcurrentNavigableMap<String, HBaseColumn<String>> concurrentNavigableStrings;
        @ColumnFamily("f")
        private TreeMap<Integer, HBaseColumn<String>> treeInts;
        @ColumnFamily("n")
        private KeyInner inner;
        @ColumnFamily("g")
        private ValueBox<Map<Integer, HBaseColumn<String>>> generic;
    }

    @Data
    @NoArgsConstructor
    public static class BadVersionKeys {
        @Id
        private String id;
        @ColumnFamily("f")
        private Map<Integer, HBaseColumn<String>> ints;
        @ColumnFamily("f")
        private Map<Byte, HBaseColumn<String>> bytes;
        @ColumnFamily("f")
        private Map<Float, HBaseColumn<String>> floats;
        @ColumnFamily("f")
        private Map<Double, HBaseColumn<String>> doubles;
        @ColumnFamily("f")
        private Map<Boolean, HBaseColumn<String>> booleans;
        @ColumnFamily("f")
        private Map<UUID, HBaseColumn<String>> uuids;
        @ColumnFamily("f")
        private Map<LocalDate, HBaseColumn<String>> localDates;
        @ColumnFamily("f")
        private Map<TimeUnit, HBaseColumn<String>> units;
        @ColumnFamily("f")
        private Map<Short, HBaseColumn<String>> shorts;
        @ColumnFamily("f")
        private Map<Long, HBaseColumn<String>> longs;
        @ColumnFamily("f")
        private Map<Object, HBaseColumn<String>> objects;
        @ColumnFamily("f")
        private Map<String, HBaseColumn<String>> strings;
        @ColumnFamily("g")
        private ValueBox<Map<Short, HBaseColumn<String>>> generic;
    }

    @Data
    @NoArgsConstructor
    public static class DuplicateVersionRow {
        @Id
        private String id;
        @ColumnFamily("f")
        private Map<Long, HBaseColumn<String>> map;
        @ColumnFamily("f")
        private Set<HBaseColumn<Integer>> set;
    }

    @Data
    @NoArgsConstructor
    public static class GregorianVersionKeys {
        @Id
        private String id;
        @ColumnFamily("f")
        private Map<GregorianCalendar, HBaseColumn<String>> calendars;
    }
}
