/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellComparator;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.Mockito;

import com.landawn.abacus.annotation.AccessFieldByMethod;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.annotation.Type;
import com.landawn.abacus.da.BoundedBeanFixtures.Box;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.da.hbase.HBaseTestFixtures.HexLongType;
import com.landawn.abacus.da.hbase.annotation.ColumnFamily;
import com.landawn.abacus.type.AbstractType;
import com.landawn.abacus.type.TypeFactory;
import com.landawn.abacus.util.EnumType;
import com.landawn.abacus.util.HBaseColumn;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.ListMultimap;
import com.landawn.abacus.util.Multiset;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.SetMultimap;
import com.landawn.abacus.util.Triple;
import com.landawn.abacus.util.Tuple;
import com.landawn.abacus.util.Tuple.Tuple2;
import com.landawn.abacus.util.u.Nullable;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Unit tests for HBase entity, bean, record, builder, generic, bounded-bean, container,
 * and nested-column row mapping in {@link HBaseExecutor}.
 */
public class HBaseRowMappingTest extends TestBase {

    private static final BigDecimal AMOUNT = new BigDecimal("9007199254740993.123456789");

    // --- Bounded generic beans & superclasses ---

    @Test
    void boundedBoxCellsConvertOpenBoundedPositionAndRoundTrip() {
        final byte[] row = Bytes.toBytes("r1");
        final List<Cell> cells = new ArrayList<>(List.of(new KeyValue(row, Bytes.toBytes("box"), Bytes.toBytes("key"), Bytes.toBytes("[\"11\"]")),
                new KeyValue(row, Bytes.toBytes("box"), Bytes.toBytes("value"), Bytes.toBytes("[\"12\"]"))));
        cells.sort(CellComparator.getInstance());

        assertLongLists(HBaseExecutor.toEntity(Result.create(cells), BoundedBoxHolder.class).getBox());

        final BoundedBoxHolder holder = new BoundedBoxHolder();
        holder.setId("r1");
        final Box<List<Long>, List<Long>> box = new Box<>();
        box.key = List.of(11L);
        box.value = List.of(12L);
        holder.setBox(box);

        final List<Cell> written = cellsOf(AnyPut.create(holder));
        assertEquals(List.of("[11]", "[12]"), written.stream().map(cell -> Bytes.toString(CellUtil.cloneValue(cell))).toList());
        assertLongLists(HBaseExecutor.toEntity(Result.create(written), BoundedBoxHolder.class).getBox());
    }

    @Test
    void rawBoundedSuperclassRecoversRowKeyBoundAndRejectsHBaseColumnRowKey() {
        final Result result = Result.create(List.of(new KeyValue(Bytes.toBytes("42"), Bytes.toBytes("cf"), Bytes.toBytes("label"), Bytes.toBytes("ok"))));

        final RawLongKeyChild entity = HBaseExecutor.toEntity(result, RawLongKeyChild.class);
        assertInstanceOf(Long.class, entity.getId());
        assertEquals(42L, entity.getId());
        assertEquals("ok", entity.getLabel());

        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toEntity(result, RawVersionedKeyChild.class));
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.getRowKeySetMethod(RawVersionedKeyChild.class));
    }

    @Test
    void nestedEmptyWrappersOverAbstractNumberAreNotSkippedAndRoundTrip() {
        final NestedNumberWrapperEntity source = new NestedNumberWrapperEntity();
        source.setId("r-num");
        source.setOptNum(Optional.of(Optional.empty()));
        source.setHolderNum(Holder.of(Holder.of(null)));

        final AnyPut put = AnyPut.create(source);
        assertTrue(put.has("cf", "optNum"));
        assertTrue(put.has("cf", "holderNum"));

        final NestedNumberWrapperEntity restored = HBaseExecutor.toEntity(Result.create(cellsOf(put)), NestedNumberWrapperEntity.class);
        assertEquals(Optional.of(Optional.empty()), restored.getOptNum());
        assertEquals(Holder.of(Holder.of(null)), restored.getHolderNum());
    }

    // --- Inherited, swapped & fixed container types ---

    @Test
    @SuppressWarnings("deprecation")
    void containerSubtypesSwappedTypeArgsAndFixedVersionContainers() {
        assertEquals(List.of(AMOUNT), HBaseExecutor.toValue(containerCell("series", "[" + AMOUNT + "]"), Series.class));

        final ContainerRow row = new ContainerRow();
        row.series = new Series();
        row.series.add(AMOUNT);
        row.labels = new Labels();
        row.labels.put(12L, "007");
        row.reordered = new Reordered<>();
        row.reordered.put(42L, AMOUNT);
        final ContainerRow result = HBaseExecutor.toEntity(Result.create(cellsOf(AnyPut.create(row))), ContainerRow.class);
        assertEquals(row.series, result.series);
        assertEquals(row.labels, result.labels);
        assertEquals(row.reordered, result.reordered);
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toEntity(containerCell("labels", "{\"1\":null,\"01\":\"two\"}"), ContainerRow.class));

        final ContainerRow versionedMapRow = new ContainerRow();
        versionedMapRow.history = new TextKeys<>();
        versionedMapRow.history.put("5", HBaseColumn.valueOf(8, 5));
        versionedMapRow.history.put("3", HBaseColumn.valueOf(7, 3));
        final AnyPut mapPut = AnyPut.create(versionedMapRow);
        assertEquals(2, mapPut.size());
        assertEquals(versionedMapRow.history, HBaseExecutor.toEntity(Result.create(cellsOf(mapPut)), ContainerRow.class).history);

        final ContainerRow fixedRow = new ContainerRow();
        fixedRow.fixedHistory = new History();
        fixedRow.fixedHistory.add(HBaseColumn.valueOf(9, 5));
        fixedRow.fixedHistory.add(HBaseColumn.valueOf(8, 3));
        final AnyPut fixedPut = AnyPut.create(fixedRow);
        assertEquals(1, fixedPut.size());
        assertEquals(fixedRow.fixedHistory, HBaseExecutor.toEntity(Result.create(cellsOf(fixedPut)), ContainerRow.class).fixedHistory);
        assertEquals(fixedRow.fixedHistory, HBaseExecutor.toEntity(containerCell("fixedHistory", "[\"5:9\", \"3:8\"]"), ContainerRow.class).fixedHistory);

        // A map that inherits both type arguments also uses a single JSON cell. Its keys are data, not timestamps.
        final ContainerRow fixedMapRow = new ContainerRow();
        fixedMapRow.fixedMap = new HistoryMap();
        fixedMapRow.fixedMap.put("new", HBaseColumn.valueOf(9, 5));
        fixedMapRow.fixedMap.put("old", HBaseColumn.valueOf(8, 3));
        final List<Cell> fixedMapCells = cellsOf(AnyPut.create(fixedMapRow));
        assertEquals(List.of("f:fixedMap={\"new\": \"5:9\", \"old\": \"3:8\"}"), cellTexts(fixedMapCells));
        assertEquals(fixedMapRow.fixedMap, HBaseExecutor.toEntity(Result.create(fixedMapCells), ContainerRow.class).fixedMap);

        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.registerRowKeyProperty(InvalidHistoryKey.class, "history"));

        final ContainerRow groupedRow = new ContainerRow();
        groupedRow.grouped = new Groups<>();
        groupedRow.grouped.add(List.of(HBaseColumn.valueOf(1, 5), HBaseColumn.valueOf(2, 3)));
        final AnyPut groupedPut = AnyPut.create(groupedRow);
        assertEquals(1, groupedPut.size());
        assertEquals(groupedRow.grouped, HBaseExecutor.toEntity(Result.create(cellsOf(groupedPut)), ContainerRow.class).grouped);
    }

    // --- Nested column routing & self-referencing beans ---

    @Test
    void nestedColumnRoutingHandlesSpellingsAliasesSeparateBeansSelfReferencesAndRowReuse() {
        final RoutingRow newestIsAlias = readRouting(keyCell("home", "STREET_NAME", 4, "variant"), keyCell("home", "st", 6, "alias"),
                keyCell("home", "streetName", 5, "name"));
        assertEquals("alias", newestIsAlias.home.streetName);

        final RoutingRow newestIsName = readRouting(keyCell("home", "STREET_NAME", 4, "variant"), keyCell("home", "st", 6, "alias"),
                keyCell("home", "streetName", 7, "name"));
        assertEquals("name", newestIsName.home.streetName);

        final RoutingRow merged = readRouting(keyCell("home", "history", 9, "3"), keyCell("home", "history", 7, "1"), keyCell("home", "HISTORY", 8, "2"),
                keyCell("home", "hist", 6, "0"));
        assertEquals(List.of(HBaseColumn.valueOf(3, 9), HBaseColumn.valueOf(2, 8), HBaseColumn.valueOf(1, 7), HBaseColumn.valueOf(0, 6)), merged.home.history);

        final RoutingRow twoBeans = readRouting(keyCell("home", "streetName", 1, "h"), keyCell("home", "byTime", 1, "10"),
                keyCell("work", "streetName", 1, "w"), keyCell("work", "byTime", 2, "20"), keyCell("work", "unknown", 1, "ignored"));
        assertEquals("h", twoBeans.home.streetName);
        assertEquals("w", twoBeans.work.streetName);
        assertEquals(Map.of(1L, HBaseColumn.valueOf(10, 1)), twoBeans.home.byTime);
        assertEquals(Map.of(2L, HBaseColumn.valueOf(20, 2)), twoBeans.work.byTime);
        assertNull(twoBeans.home.history);

        final RoutingRow unknownOnly = readRouting(keyCell("home", "unknown", 1, "x"));
        assertEquals("key", unknownOnly.getId());
        assertNull(unknownOnly.home);

        final Node node = HBaseExecutor.toEntity(Result.create(
                Arrays.asList(keyCell("name", "", 1, "root"), keyCell("next", "name", 1, "child"), keyCell("next", "next", 1, "{\"name\": \"grandchild\"}"))),
                Node.class);
        assertEquals("root", node.name);
        assertEquals("child", node.next.name);
        assertEquals("grandchild", node.next.next.name);
        assertNull(node.next.next.next);

        final Result first = Result.create(List.of(keyCell("home", "st", 1, "a")));
        final Result second = Result.create(List.of(keyCell("home", "streetName", 1, "b")));
        final List<RoutingRow> rows = HBaseExecutor.toList(List.of(first, second, first), RoutingRow.class);
        assertEquals(List.of("a", "b", "a"), rows.stream().map(r -> r.home.streetName).toList());
    }

    // --- Row-key cell precedence, single-version, unsorted & interleaved rows ---

    @Test
    void rowKeyCellDoesNotOverrideResultRowKeyAndNullDecodedRowKeyInitializedOnce() {
        final byte[] row = Bytes.toBytes("actual-row");
        final RowKeyEntity entity = HBaseExecutor
                .toEntity(Result.create(List.of(new KeyValue(row, Bytes.toBytes("cf"), Bytes.toBytes("id"), Bytes.toBytes("cell-row")),
                        new KeyValue(row, Bytes.toBytes("cf"), Bytes.toBytes("value"), Bytes.toBytes("stored")))), RowKeyEntity.class);
        assertEquals("actual-row", entity.getId());
        assertEquals("stored", entity.getValue());

        final List<Cell> emptyRowCells = new ArrayList<>();
        emptyRowCells.add(new KeyValue(new byte[0], Bytes.toBytes("cf"), Bytes.toBytes("email"), 10L, Bytes.toBytes("a@b.com")));
        emptyRowCells.add(new KeyValue(new byte[0], Bytes.toBytes("cf"), Bytes.toBytes("name"), 10L, Bytes.toBytes("Alice")));
        emptyRowCells.sort(CellComparator.getInstance());
        final CountingIntKeyEntity counting = HBaseExecutor.toEntity(Result.create(emptyRowCells), CountingIntKeyEntity.class);
        assertNull(counting.getId());
        assertEquals("Alice", counting.getName());
        assertEquals("a@b.com", counting.getEmail());
        assertEquals(1, counting.setIdCalls);
    }

    @Test
    void scalarBeforeNestedBeanSingleVersionUnsortedAndInterleavedRows() {
        final ScalarFirstEntity scalarFirst = new ScalarFirstEntity("row-1", "nick", new FullName("John"));
        final ScalarFirstEntity restoredScalarFirst = HBaseExecutor.toEntity(Result.create(cellsOf(AnyPut.create(scalarFirst))), ScalarFirstEntity.class);
        assertEquals("row-1", restoredScalarFirst.getId());
        assertEquals("nick", restoredScalarFirst.getName());
        assertEquals("John", restoredScalarFirst.getPrimary().getFirstName());

        final PlainRow sortedPlain = HBaseExecutor.toEntity(Result.create(List.of(rowCell("age", "", 3, "30"), rowCell("age", "", 2, "20"),
                rowCell("name", "", 5, "new"), rowCell("name", "", 4, "old"), rowCell("other", "", 1, "o"))), PlainRow.class);
        assertEquals("row", sortedPlain.getId());
        assertEquals(30, sortedPlain.getAge());
        assertEquals("new", sortedPlain.getName());
        assertEquals("o", sortedPlain.getOther());

        final PlainRow unsortedPlain = HBaseExecutor.toEntity(Result.create(List.of(rowCell("name", "", 1, "first"), rowCell("age", "", 1, "7"),
                rowCell("name", "", 2, "second"), rowCell("other", "", 1, "x"), rowCell("age", "", 2, "8"))), PlainRow.class);
        assertEquals("first", unsortedPlain.getName());
        assertEquals(7, unsortedPlain.getAge());
        assertEquals("x", unsortedPlain.getOther());

        final TwoAddresses twoAddr = HBaseExecutor.toEntity(
                Result.create(List.of(rowCell("home", "city", 2, "Paris"), rowCell("home", "city", 1, "Lyon"), rowCell("work", "city", 1, "Berlin"))),
                TwoAddresses.class);
        assertEquals("Paris", twoAddr.getHome().getCity());
        assertEquals("Berlin", twoAddr.getWork().getCity());

        final InterleavedProfile profile = new InterleavedProfile("r1", new InterleavedAddress("NY", 10001), new InterleavedJob("Acme", 7L));
        final Put put = AnyPut.create(profile).val();
        final List<Cell> sorted = new ArrayList<>();
        put.getFamilyCellMap().values().forEach(sorted::addAll);
        sorted.sort(CellComparator.getInstance());
        assertEquals(List.of("city", "company", "title", "zip"), sorted.stream().map(c -> Bytes.toString(CellUtil.cloneQualifier(c))).toList());
        assertEquals(profile, HBaseExecutor.toEntity(Result.create(sorted), InterleavedProfile.class));

        final List<Cell> handBuilt = List.of(new KeyValue(Bytes.toBytes("r2"), Bytes.toBytes("cf"), Bytes.toBytes("city"), Bytes.toBytes("LA")),
                new KeyValue(Bytes.toBytes("r2"), Bytes.toBytes("cf"), Bytes.toBytes("title"), Bytes.toBytes("9")),
                new KeyValue(Bytes.toBytes("r2"), Bytes.toBytes("cf"), Bytes.toBytes("zip"), Bytes.toBytes("90001")));
        final InterleavedProfile read2 = HBaseExecutor.toEntity(Result.create(handBuilt), InterleavedProfile.class);
        assertEquals(new InterleavedAddress("LA", 90001), read2.getHome());
        assertEquals(new InterleavedJob(null, 9L), read2.getJob());

        final List<Cell> interleavedCells = List.of(keyCell("cf", "values", 7, "70"), keyCell("other", "values", 8, "80"), keyCell("cf", "name", 7, "new"),
                keyCell("cf", "history", 5, "A"), keyCell("cf", "history", 3, "B"), keyCell("unknown", "name", 3, "unknown"),
                keyCell("other", "values", 6, "60"), keyCell("cf", "values", 4, "40"), keyCell("cf", "name", 2, "old"), keyCell("other", "latest", 6, "C"),
                keyCell("other", "latest", 3, "D"));
        final InterleavedVersionedRow vRow = HBaseExecutor.toEntity(Result.create(interleavedCells), InterleavedVersionedRow.class);
        assertEquals("key", vRow.getId());
        assertEquals("new", vRow.name);
        assertEquals(List.of(HBaseColumn.valueOf(70, 7), HBaseColumn.valueOf(40, 4)), vRow.values);
        assertEquals(Map.of("5", HBaseColumn.valueOf("A", 5), "3", HBaseColumn.valueOf("B", 3)), vRow.history);
        assertEquals(List.of(HBaseColumn.valueOf(80, 8), HBaseColumn.valueOf(60, 6)), vRow.other.values);
        assertEquals(HBaseColumn.valueOf("C", 6), vRow.other.latest);

        final List<Put> vPuts = AnyPut.toPut(List.of(vRow, vRow));
        assertNotSame(vPuts.get(0).getFamilyCellMap().firstKey(), vPuts.get(1).getFamilyCellMap().firstKey());
        final List<Cell> stored = new ArrayList<>();
        vPuts.get(0).getFamilyCellMap().values().forEach(stored::addAll);
        stored.sort(CellComparator.getInstance());
        final InterleavedVersionedRow reread = HBaseExecutor.toEntity(Result.create(stored), InterleavedVersionedRow.class);
        assertEquals(vRow.values, reread.values);
        assertEquals(vRow.history, reread.history);
        assertEquals(vRow.other.values, reread.other.values);
        assertEquals(vRow.other.latest, reread.other.latest);
    }

    // --- Read-only directions & record helper getters ---

    @Test
    void serializeOnlyDeserializeOnlyColumnMappedReadOnlyAndRecordHelperGetters() {
        final SerializeOnlyEntity serOnly = HBaseExecutor.toEntity(rowOf("r1", "cf", "nick", "n1", "name", "k"), SerializeOnlyEntity.class);
        assertAll(() -> assertEquals("r1", serOnly.getId()), () -> assertEquals("n1", serOnly.getNick()), () -> assertEquals("k", serOnly.getName()));

        final DeserializeOnlyReadOnlyEntity deserOnly = HBaseExecutor.toEntity(rowOf("r2", "cf", "code", "stored", "name", "k"),
                DeserializeOnlyReadOnlyEntity.class);
        assertAll(() -> assertEquals("r2", deserOnly.getId()), () -> assertEquals("c0", deserOnly.getCode()), () -> assertEquals("k", deserOnly.getName()));

        final ColumnMappedReadOnlyNestedHolder colMapped = HBaseExecutor.toEntity(rowOf("r3", "cf", "n", "{\"firstName\":\"Bob\"}", "name", "k"),
                ColumnMappedReadOnlyNestedHolder.class);
        assertAll(() -> assertEquals("r3", colMapped.getId()), () -> assertEquals("k", colMapped.getName()), () -> assertNotNull(colMapped.getNested()),
                () -> assertNull(colMapped.getNested().getFirstName()));

        final byte[] r1 = Bytes.toBytes("r1");
        final Label topLevel = HBaseExecutor.toEntity(Result.create(List.of(new KeyValue(r1, Bytes.toBytes("age"), Bytes.toBytes(""), 1L, Bytes.toBytes("3")),
                new KeyValue(r1, Bytes.toBytes("display"), Bytes.toBytes(""), 1L, Bytes.toBytes("stale")),
                new KeyValue(r1, Bytes.toBytes("name"), Bytes.toBytes(""), 1L, Bytes.toBytes("n")))), Label.class);
        assertEquals(new Label("n", 3), topLevel);

        final LabelOwner owner = new LabelOwner("r1", new Label("n", 3));
        final AnyPut put = AnyPut.create(owner);
        assertTrue(put.has("label", "display", "n:3"));
        assertEquals(owner, HBaseExecutor.toEntity(Result.create(cellsOf(put)), LabelOwner.class));
    }

    // --- Copying getters, setters, field access & nested bean completion ---

    @Test
    void copyingGettersPlainGettersReadOnlyCopyingGettersAndFieldAccess() {
        final Result row = addressRow();

        final ViewHolder viewRead = HBaseExecutor.toEntity(row, ViewHolder.class);
        final ViewHolder viewSource = new ViewHolder();
        viewSource.setId("r9");
        viewSource.setName("Bob");
        viewSource.setHome(new MutableAddress("Lyon", "69001"));
        final ViewHolder viewRoundTrip = HBaseExecutor.toEntity(Result.create(cellsOf(AnyPut.create(viewSource))), ViewHolder.class);
        assertAll(() -> assertEquals("r1", viewRead.getId()), () -> assertEquals("Ann", viewRead.getName()),
                () -> assertEquals("Paris", viewRead.getHome().getCity()), () -> assertEquals("75001", viewRead.getHome().getZip()),
                () -> assertEquals(List.of(HBaseColumn.valueOf("n2", 2L), HBaseColumn.valueOf("n1", 1L)), viewRead.getHome().getNotes()),
                () -> assertEquals("r9", viewRoundTrip.getId()), () -> assertEquals("Lyon", viewRoundTrip.getHome().getCity()),
                () -> assertEquals("69001", viewRoundTrip.getHome().getZip()));

        final CopyingHolder copyRead = HBaseExecutor.toEntity(row, CopyingHolder.class);
        assertAll(() -> assertEquals("Ann", copyRead.getName()), () -> assertEquals("Paris", copyRead.getHome().getCity()),
                () -> assertEquals("75001", copyRead.getHome().getZip()),
                () -> assertEquals(List.of(HBaseColumn.valueOf("n2", 2L), HBaseColumn.valueOf("n1", 1L)), copyRead.getHome().getNotes()));

        final HeldHolder heldRead = HBaseExecutor.toEntity(row, HeldHolder.class);
        assertAll(() -> assertSame(heldRead.initialHome, heldRead.getHome()), () -> assertEquals(0, heldRead.homeSetterCalls),
                () -> assertEquals("Paris", heldRead.getHome().getCity()), () -> assertEquals("75001", heldRead.getHome().getZip()),
                () -> assertEquals(List.of(HBaseColumn.valueOf("n2", 2L), HBaseColumn.valueOf("n1", 1L)), heldRead.getHome().getNotes()));

        final ReadOnlyCopyingHolder roCopyRead = HBaseExecutor.toEntity(row, ReadOnlyCopyingHolder.class);
        final ReadOnlyCopyingHolder roCopySource = HBaseExecutor.toEntity(row, ReadOnlyCopyingHolder.class);
        roCopySource.setId("r9");
        final ReadOnlyCopyingHolder roCopyRt = HBaseExecutor.toEntity(Result.create(cellsOf(AnyPut.create(roCopySource))), ReadOnlyCopyingHolder.class);
        assertAll(() -> assertEquals("r1", roCopyRead.getId()), () -> assertEquals("Ann", roCopyRead.getName()),
                () -> assertEquals("Paris", roCopyRead.getHome().getCity()), () -> assertEquals("75001", roCopyRead.getHome().getZip()),
                () -> assertEquals(List.of(HBaseColumn.valueOf("n2", 2L), HBaseColumn.valueOf("n1", 1L)), roCopyRead.getHome().getNotes()),
                () -> assertEquals("r9", roCopyRt.getId()), () -> assertEquals("Paris", roCopyRt.getHome().getCity()),
                () -> assertEquals("75001", roCopyRt.getHome().getZip()));

        final ReadOnlyNullHolder roNull = HBaseExecutor.toEntity(row, ReadOnlyNullHolder.class);
        assertAll(() -> assertEquals("r1", roNull.getId()), () -> assertEquals("Ann", roNull.getName()), () -> assertNull(roNull.getHome()));

        final FieldAccessCopyingHolder fieldAccess = HBaseExecutor.toEntity(row, FieldAccessCopyingHolder.class);
        assertAll(() -> assertSame(fieldAccess.initialHome, fieldAccess.home), () -> assertEquals("r1", fieldAccess.getId()),
                () -> assertEquals("Ann", fieldAccess.getName()), () -> assertEquals("Paris", fieldAccess.home.getCity()),
                () -> assertEquals("75001", fieldAccess.home.getZip()),
                () -> assertEquals(List.of(HBaseColumn.valueOf("n2", 2L), HBaseColumn.valueOf("n1", 1L)), fieldAccess.home.getNotes()),
                () -> assertEquals("Paris", fieldAccess.getHome().getCity()));
    }

    @Test
    void nestedBeanReachesCopyingSetterOrBuilderCompleteAndSeparateOnSecondRead() {
        final Result row = nestedCopyRow();

        assertAll(() -> {
            final CopyingSetterHolder read = HBaseExecutor.toEntity(row, CopyingSetterHolder.class);
            assertEquals("s1:9", String.valueOf(read.getHomeValue()));
            assertEquals("vn", read.getVersioned().getName());
            assertEquals(List.of("i4@4", "i3@3"), formatVersions(read.getVersioned().getIhist()));
            assertEquals("init:4", read.getHeld().toString());
        }, () -> {
            final CopyingBuiltEntity read = HBaseExecutor.toEntity(row, CopyingBuiltEntity.class);
            assertEquals("n", read.getName());
            assertEquals("s1:9", String.valueOf(read.getHomeValue()));
            assertEquals("vn", read.getVersioned().getName());
            assertEquals(List.of("i4@4", "i3@3"), formatVersions(read.getVersioned().getIhist()));
        }, () -> {
            final PlainSetterHolder read = HBaseExecutor.toEntity(row, PlainSetterHolder.class);
            assertEquals("s1:9", String.valueOf(read.getHomeValue()));
            assertEquals("vn", read.getVersioned().getName());
            assertEquals(List.of("i4@4", "i3@3"), formatVersions(read.getVersioned().getIhist()));
            assertEquals("init:4", read.getHeld().toString());
        }, () -> {
            final PlainBuiltEntity read = HBaseExecutor.toEntity(row, PlainBuiltEntity.class);
            assertEquals("n", read.getName());
            assertEquals("s1:9", String.valueOf(read.getHomeValue()));
            assertEquals("vn", read.getVersioned().getName());
            assertEquals(List.of("i4@4", "i3@3"), formatVersions(read.getVersioned().getIhist()));
        });

        final CopyingSetterHolder first = HBaseExecutor.toEntity(row, CopyingSetterHolder.class);
        final CopyingSetterHolder second = HBaseExecutor.toEntity(row, CopyingSetterHolder.class);
        final CopyingBuiltEntity built1 = HBaseExecutor.toEntity(row, CopyingBuiltEntity.class);
        final CopyingBuiltEntity built2 = HBaseExecutor.toEntity(row, CopyingBuiltEntity.class);
        assertAll(() -> assertNotSame(first.getHomeValue(), second.getHomeValue()), () -> assertEquals("s1:9", String.valueOf(second.getHomeValue())),
                () -> assertEquals(List.of("i4@4", "i3@3"), formatVersions(second.getVersioned().getIhist())),
                () -> assertNotSame(built1.getHomeValue(), built2.getHomeValue()), () -> assertEquals("s1:9", String.valueOf(built2.getHomeValue())),
                () -> assertEquals(List.of("i4@4", "i3@3"), formatVersions(built2.getVersioned().getIhist())));
    }

    // --- Generic superclasses & nested bean type resolution ---

    @Test
    void genericSuperclassRowKeyAndNestedBeanTypeArgumentsAreDecodedAsBoundTypes() {
        final List<Cell> boxCells = sortedCells(r1Cell("box", "value", 1, "12"), r1Cell("box", "label", 1, "L"));
        final LongBoxEntity boxRead = HBaseExecutor.toEntity(Result.create(boxCells), LongBoxEntity.class);
        final LongBoxEntity boxSource = new LongBoxEntity();
        boxSource.setId("r2");
        boxSource.setBox(new LabeledBox<>(34L, "M"));
        final LongBoxEntity boxRt = HBaseExecutor.toEntity(Result.create(cellsOf(AnyPut.create(boxSource))), LongBoxEntity.class);
        assertAll(() -> assertEquals(Long.valueOf(12L), (Object) boxRead.getBox().getValue()), () -> assertEquals("L", boxRead.getBox().getLabel()),
                () -> assertEquals("r2", boxRt.getId()), () -> assertEquals(Long.valueOf(34L), (Object) boxRt.getBox().getValue()),
                () -> assertEquals("M", boxRt.getBox().getLabel()));

        final Result keyResult = Result
                .create(sortedCells(new KeyValue(Bytes.toBytes("123"), Bytes.toBytes("count"), Bytes.toBytes(""), 1L, Bytes.toBytes("7")),
                        new KeyValue(Bytes.toBytes("123"), Bytes.toBytes("name"), Bytes.toBytes(""), 1L, Bytes.toBytes("n1"))));
        final LongKeyEntity keyRead = HBaseExecutor.toEntity(keyResult, LongKeyEntity.class);
        final List<LongKeyEntity> keyListed = HBaseExecutor.toList(List.of(keyResult), LongKeyEntity.class);
        final LongKeyEntity keySource = new LongKeyEntity();
        keySource.setId(5L);
        keySource.setName("n5");
        final LongKeyEntity keyRt = HBaseExecutor.toEntity(Result.create(cellsOf(AnyPut.create(keySource))), LongKeyEntity.class);
        assertAll(() -> assertEquals(Long.valueOf(123L), ((GenericKeyBase<?>) keyRead).getId()),
                () -> assertEquals(Long.valueOf(7L), ((GenericKeyBase<?>) keyRead).getCount()), () -> assertEquals("n1", keyRead.getName()),
                () -> assertEquals(Long.valueOf(123L), ((GenericKeyBase<?>) keyListed.get(0)).getId()),
                () -> assertEquals(Long.valueOf(5L), ((GenericKeyBase<?>) keyRt).getId()), () -> assertEquals("n5", keyRt.getName()));

        final PrimitiveKeyEntity primRead = HBaseExecutor.toEntity(
                Result.create(List.of(new KeyValue(Bytes.toBytes("42"), Bytes.toBytes("name"), Bytes.toBytes(""), 1L, Bytes.toBytes("n")))),
                PrimitiveKeyEntity.class);
        assertAll(() -> assertEquals(42L, primRead.getId()), () -> assertEquals("n", primRead.getName()));

        final GenericNestedEntity nestedRead = HBaseExecutor.toEntity(Result.create(sortedCells(r1Cell("range", "left", 1, "a"),
                r1Cell("range", "right", 1, "16"), r1Cell("range", "versions", 2, "18"), r1Cell("range", "versions", 1, "17"))), GenericNestedEntity.class);
        final GenericNestedEntity nestedSource = new GenericNestedEntity("r2", new Pair<>("x", 19));
        final GenericNestedEntity nestedRt = HBaseExecutor.toEntity(Result.create(cellsOf(AnyPut.create(nestedSource))), GenericNestedEntity.class);
        assertAll(() -> assertEquals("a", nestedRead.getRange().getLeft()), () -> assertEquals(Integer.valueOf(16), (Object) nestedRead.getRange().getRight()),
                () -> assertEquals(List.of(HBaseColumn.valueOf(18, 2L), HBaseColumn.valueOf(17, 1L)), nestedRead.getRange().getVersions()),
                () -> assertEquals(Integer.valueOf(19), (Object) nestedRt.getRange().getRight()));

        final BoundedNestedEntity boundedRead = HBaseExecutor.toEntity(Result.create(List.of(r1Cell("amount", "value", 1, "12"))), BoundedNestedEntity.class);
        assertEquals(Long.valueOf(12L), (Object) boundedRead.getAmount().getValue());

        final WildcardNestedEntity wildcardRead = HBaseExecutor
                .toEntity(Result.create(sortedCells(r1Cell("amount", "right", 1, "12"), r1Cell("label", "", 1, "L"))), WildcardNestedEntity.class);
        assertAll(() -> assertEquals("L", wildcardRead.getLabel()), () -> assertNotNull(wildcardRead.getAmount()));
    }

    // --- Immutable entities, records, all-args & builder beans ---

    @Test
    void immutableNestedBeansAndImmutableEntitiesRoundTrip() {
        final ImmutableNestedHolder source = new ImmutableNestedHolder("row-1", new NestedRecord("first", 3), new AllArgsBean("second", 4),
                BuiltBean.builder().firstName("third").count(5).build());

        assertAll(Arrays.stream(NamingPolicy.values()).map(policy -> (Executable) () -> {
            final ImmutableNestedHolder read = HBaseExecutor.toEntity(Result.create(cellsOf(AnyPut.create(source, policy))), ImmutableNestedHolder.class);
            assertEquals("row-1", read.getId(), policy.name());
            assertEquals(new NestedRecord("first", 3), read.getRecord(), policy.name());
            assertEquals("second", read.getAllArgs().getFirstName(), policy.name());
            assertEquals(4, read.getAllArgs().getCount(), policy.name());
            assertEquals("third", read.getBuilt().getFirstName(), policy.name());
            assertEquals(5, read.getBuilt().getCount(), policy.name());
        }));

        final Result entityRow = Result.create(sortedCells(rowXCell("name", "", 1, "n1"), rowXCell("mutable", "value", 1, "m1"),
                rowXCell("record", "firstName", 1, "r1"), rowXCell("record", "count", 1, "7")));
        final BuiltEntity built = HBaseExecutor.toEntity(entityRow, BuiltEntity.class);
        final RecordEntity rec = HBaseExecutor.toEntity(entityRow, RecordEntity.class);
        assertAll(() -> assertEquals("n1", built.getName()), () -> assertEquals("m1", built.getMutable().getValue()),
                () -> assertEquals(new NestedRecord("r1", 7), built.getRecord()), () -> assertEquals("n1", rec.name()),
                () -> assertEquals("m1", rec.mutable().getValue()), () -> assertEquals(new NestedRecord("r1", 7), rec.record()));
    }

    @Test
    void heldImmutableNestedBeansSeedUnsetPropertiesReadOnlySkippedNameVariantsAndBuilderDefaults() {
        final Result result = Result
                .create(sortedCells(rowXCell("record", "count", 1, "9"), rowXCell("fixed", "firstName", 1, "changed"), rowXCell("name", "", 1, "k")));
        assertEquals(new NestedRecord("default", 9), HBaseExecutor.toEntity(result, DefaultedRecordHolder.class).getRecord());
        final ReadOnlyRecordHolder roRecord = HBaseExecutor.toEntity(result, ReadOnlyRecordHolder.class);
        assertEquals(new NestedRecord("fixed", 2), roRecord.getFixed());
        assertEquals("k", roRecord.getName());

        assertAll(() -> {
            final BuiltBean read = HBaseExecutor.toEntity(Result.create(List.of(rowXCell("built", "count", 1, "5"))), SeededBuiltHolder.class).getBuilt();
            assertEquals("dflt", read.getFirstName());
            assertEquals(5, read.getCount());
        }, () -> {
            final AllArgsBean read = HBaseExecutor.toEntity(Result.create(List.of(rowXCell("allArgs", "count", 1, "5"))), SeededAllArgsHolder.class)
                    .getAllArgs();
            assertEquals("dflt", read.getFirstName());
            assertEquals(5, read.getCount());
        }, () -> {
            final ImmutableVersionedRecord read = HBaseExecutor
                    .toEntity(Result.create(sortedCells(rowXCell("nested", "hist", 4, "h4"), rowXCell("nested", "hist", 3, "h3"))), SeededVersionedHolder.class)
                    .getNested();
            assertEquals("dflt", read.name());
            assertEquals(List.of("h4@4", "h3@3"), formatVersions(read.hist()));
        }, () -> {
            final ImmutableVersionedRecord read = HBaseExecutor
                    .toEntity(Result.create(List.of(rowXCell("nested", "name", 1, "x"))), SeededVersionedHolder.class)
                    .getNested();
            assertEquals("x", read.name());
            assertEquals(List.of("old@1"), formatVersions(read.hist()));
        }, () -> assertEquals(new NestedRecord("default", 1),
                HBaseExecutor.toEntity(Result.create(List.of(rowXCell("unmapped", "", 1, "x"))), DefaultedRecordHolder.class).getRecord()));

        final Result families = Result.create(sortedCells(rowXCell("homeAddress", "firstName", 1, "s1"), rowXCell("home_address", "count", 1, "9")));
        final Result qualifiers = Result.create(sortedCells(rowXCell("homeAddress", "firstName", 1, "s1"), rowXCell("homeAddress", "first_name", 1, "s2"),
                rowXCell("homeAddress", "count", 1, "3")));
        assertAll(() -> assertEquals(new NestedRecord("s1", 9), HBaseExecutor.toEntity(families, HomeRecordHolder.class).getHomeAddress()),
                () -> assertEquals("s1:9", HBaseExecutor.toEntity(families, HomeMutableHolder.class).getHomeAddress().toString()),
                () -> assertEquals(new NestedRecord("s2", 3), HBaseExecutor.toEntity(qualifiers, HomeRecordHolder.class).getHomeAddress()),
                () -> assertEquals("s2:3", HBaseExecutor.toEntity(qualifiers, HomeMutableHolder.class).getHomeAddress().toString()));

        final BuilderDefaultsEntity withCells = HBaseExecutor.toEntity(
                Result.create(sortedCells(rowXCell("homeValue", "count", 1, "5"), rowXCell("name", "", 1, "n"), rowXCell("record", "count", 1, "5"))),
                BuilderDefaultsEntity.class);
        final BuilderDefaultsEntity withoutCells = HBaseExecutor.toEntity(Result.create(List.of(rowXCell("name", "", 1, "n"))), BuilderDefaultsEntity.class);
        assertAll(() -> assertEquals("n", withCells.getName()), () -> assertEquals(new NestedRecord(null, 5), withCells.getRecord()),
                () -> assertEquals("null:5", String.valueOf(withCells.getHomeValue())),
                () -> assertEquals(new NestedRecord("builderDefault", 9), withoutCells.getRecord()),
                () -> assertEquals("builderDefault:9", String.valueOf(withoutCells.getHomeValue())));
    }

    @Test
    void entityAnnotatedMapRejectedForValueConversionAndRowMapper() {
        final Result result = Result.create(List.of(rowCell("name", "", 1, "v")));
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toValue(result, EntityAnnotatedMap.class));
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toList(List.of(result), EntityAnnotatedMap.class));
    }

    @Test
    void customResultSubclassAndSeparateCellScannerMapEntities() {
        final Cell[] cells = new Cell[] { rowCell("name", "", 2, "Alice"), rowCell("age", "", 2, "30") };
        final Result nativeResult = Result.create(cells);
        final Result subclassSameScanner = Mockito.spy(nativeResult);
        final PlainRow fromSpy = HBaseExecutor.toEntity(subclassSameScanner, PlainRow.class);
        assertEquals("row", fromSpy.getId());
        assertEquals("Alice", fromSpy.getName());
        assertEquals(30, fromSpy.getAge());

        final Result customScannerResult = Mockito.spy(nativeResult);
        Mockito.doAnswer(inv -> CellUtil.createCellScanner(cells)).when(customScannerResult).cellScanner();
        final PlainRow fromCustomScanner = HBaseExecutor.toEntity(customScannerResult, PlainRow.class);
        assertEquals("row", fromCustomScanner.getId());
        assertEquals("Alice", fromCustomScanner.getName());
        assertEquals(30, fromCustomScanner.getAge());
    }

    @Test
    void readOnlyHeldNestedBeansResolvePublicAndPrivateFields() {
        final Result result = Result.create(sortedCells(rowXCell("publicAddr", "city", 1, "Paris"), rowXCell("privateAddr", "city", 1, "Rome")));

        final HeldNestedBeanVariants entity = HBaseExecutor.toEntity(result, HeldNestedBeanVariants.class);
        assertEquals("Paris", entity.publicAddr.getCity());
        assertEquals("Rome", entity.getPrivateAddr().getCity());
    }

    // --- Property codecs ---

    private static final String NAMED_CODEC = "HBaseRowMappingTestHexLong";

    private static final String NAMED_ARRAY_CODEC = "HBaseRowMappingTestHexArray";

    private static final String NAMED_NUMBER_CODEC = "HBaseRowMappingTestHexNumber";

    @BeforeAll
    static void registerNamedCodecs() {
        TypeFactory.registerType(new HexLongType(NAMED_CODEC));
        TypeFactory.registerType(new HexArrayType());
        TypeFactory.registerType(new HexNumberType());
    }

    @Test
    void propertyCodecWritesTheTextThatItReads() {
        final CodecRow row = new CodecRow();
        row.setId("row");
        row.setCount(255L);
        row.setPrimitive(16L);
        row.setWrapped(Optional.of(255L));
        row.setElements(Arrays.asList(255L, null));
        row.setXml(Map.of("a", 1L));
        row.setNested(new CodecNested());
        row.getNested().setCount(255L);

        final List<Cell> cells = cellsOf(AnyPut.create(row));
        assertEquals(List.of("f:count=ff", "f:elements=[\"ff\", null]", "f:primitive=10", "f:wrapped=ff", "f:xml=<map><a>1</a></map>", "nested:count=ff"),
                cellTexts(cells));
        assertEquals(row, HBaseExecutor.toEntity(Result.create(cells), CodecRow.class));
    }

    @Test
    void booleanCodecsWriteTheirTextAndStillReadTheDefaultText() {
        final BooleanCodecRow row = new BooleanCodecRow();
        row.setId("row");
        row.setNumber(true);
        row.setLetter(false);
        row.setElements(Arrays.asList(true, null));
        row.setWrapped(Optional.of(true));
        row.setVersion(HBaseColumn.valueOf(true, 7L));

        final List<Cell> cells = cellsOf(AnyPut.create(row));
        assertEquals("f:letter=N", cellTexts(cells).get(1));
        assertEquals(List.of("f:number=1", "f:version=Y", "f:wrapped=1"), cellTexts(cells).subList(2, 5));
        assertEquals(row, HBaseExecutor.toEntity(Result.create(cells), BooleanCodecRow.class));

        // Cells written before the codec was used.
        final var put = new org.apache.hadoop.hbase.client.Put(Bytes.toBytes("row"))
                .addColumn(Bytes.toBytes("f"), Bytes.toBytes("elements"), 7L, Bytes.toBytes("[true, null]"))
                .addColumn(Bytes.toBytes("f"), Bytes.toBytes("letter"), 7L, Bytes.toBytes("false"))
                .addColumn(Bytes.toBytes("f"), Bytes.toBytes("number"), 7L, Bytes.toBytes("true"))
                .addColumn(Bytes.toBytes("f"), Bytes.toBytes("version"), 7L, Bytes.toBytes("true"))
                .addColumn(Bytes.toBytes("f"), Bytes.toBytes("wrapped"), 7L, Bytes.toBytes("true"));
        final List<Cell> old = new ArrayList<>(put.getFamilyCellMap().firstEntry().getValue());
        assertEquals(row, HBaseExecutor.toEntity(Result.create(old), BooleanCodecRow.class));
    }

    @Test
    void aNullBesideABooleanCodecIsNotStoredAsFalse() {
        final BooleanPartsRow row = new BooleanPartsRow();
        row.setId("row");
        row.setPair(com.landawn.abacus.util.Pair.of(null, "s"));
        row.setTriple(Triple.of(null, null, "s"));
        row.setLetters(List.of(Optional.empty(), Optional.of(true)));
        row.setNumbers(List.of(Nullable.empty(), Nullable.of(false)));

        final List<Cell> cells = cellsOf(AnyPut.create(row));
        assertEquals(List.of("f:letters=[null, true]", "f:numbers=[null, false]", "f:pair=[null, \"s\"]", "f:triple=[null, null, \"s\"]"), cellTexts(cells));
        assertEquals(row, HBaseExecutor.toEntity(Result.create(cells), BooleanPartsRow.class));

        row.setPair(com.landawn.abacus.util.Pair.of(true, "s"));
        assertEquals(row, HBaseExecutor.toEntity(Result.create(cellsOf(AnyPut.create(row))), BooleanPartsRow.class));
    }

    @Data
    @ColumnFamily("f")
    public static class BooleanCodecRow {
        @Id
        private String id;
        @Type(name = "BooleanInt")
        private Boolean number;
        @Type(name = "BooleanChar")
        private Boolean letter;
        @Type(name = "List<BooleanInt>")
        private List<Boolean> elements;
        @Type(name = "java.util.Optional<BooleanInt>")
        private Optional<Boolean> wrapped;
        @Type(name = "HBaseColumn<BooleanChar>")
        private HBaseColumn<Boolean> version;
    }

    @Test
    void nullSensitiveBooleansKeepSiblingCodecs() {
        final MixedCodecRow row = new MixedCodecRow();
        row.setId("row");
        row.setPair(com.landawn.abacus.util.Pair.of(true, 16L));
        row.setTriples(List.of(Triple.of(16L, null, 255L), Triple.of(255L, false, null)));
        final List<Cell> cells = cellsOf(AnyPut.create(row));
        assertEquals(List.of("f:pair=[true, \"10\"]", "f:triples=[[\"10\", null, \"ff\"], [\"ff\", false, null]]"), cellTexts(cells));
        assertEquals(row, HBaseExecutor.toEntity(Result.create(cells), MixedCodecRow.class));

        row.setPair(com.landawn.abacus.util.Pair.of(null, 255L));
        assertEquals(row, HBaseExecutor.toEntity(Result.create(cellsOf(AnyPut.create(row))), MixedCodecRow.class));
    }

    @Test
    void iterableUsesElementCodecsForScalarsAndNestedMaps() {
        final MixedCodecRow row = new MixedCodecRow();
        row.setId("row");
        final List<Long> expected = Arrays.asList(16L, null, 255L);
        // Exercise an Iterable without size() or a repeatable iterator.
        final var iterator = expected.iterator();
        row.setElements(() -> iterator);
        row.setMaps(List.of(Map.of("a", 16L)));
        final List<Cell> cells = cellsOf(AnyPut.create(row));
        assertEquals(List.of("f:elements=[\"10\", null, \"ff\"]", "f:maps=[{\"a\": \"10\"}]"), cellTexts(cells));
        final MixedCodecRow read = HBaseExecutor.toEntity(Result.create(cells), MixedCodecRow.class);
        assertEquals(expected, read.getElements());
        assertEquals(row.getMaps(), read.getMaps());
    }

    @Data
    @ColumnFamily("f")
    public static class MixedCodecRow {
        @Id
        private String id;
        @Type(name = "com.landawn.abacus.util.Pair<BooleanInt, " + NAMED_CODEC + ">")
        private com.landawn.abacus.util.Pair<Boolean, Long> pair;
        @Type(name = "List<com.landawn.abacus.util.Triple<" + NAMED_CODEC + ", BooleanChar, " + NAMED_CODEC + ">>")
        private List<Triple<Long, Boolean, Long>> triples;
        @Type(name = "java.lang.Iterable<" + NAMED_CODEC + ">")
        private Iterable<Long> elements;
        @Type(name = "java.lang.Iterable<Map<String, " + NAMED_CODEC + ">>")
        private Iterable<Map<String, Long>> maps;
    }

    @Test
    void mapCodecRejectsKeysThatWouldOverwriteEachOther() {
        final EncodedKeysRow row = new EncodedKeysRow();
        row.setId("row");
        row.setKeys(new LinkedHashMap<>());
        row.getKeys().put(new byte[] { 1 }, null);
        row.getKeys().put(new byte[] { 1 }, "second");
        assertThrows(IllegalArgumentException.class, () -> AnyPut.create(row));

        row.getKeys().clear();
        row.getKeys().put(new byte[] { 1 }, "first");
        row.getKeys().put(new byte[] { 2 }, "second");
        assertEquals(List.of("f:keys={\"AQ==\": \"first\", \"Ag==\": \"second\"}"), cellTexts(cellsOf(AnyPut.create(row))));
        row.getKeys().put(new byte[] { 1 }, "third");
        assertThrows(IllegalArgumentException.class, () -> AnyPut.create(row));

        // Even when only the values have codecs, conversion to a regular map can collapse identity keys.
        final MapPartsRow identity = new MapPartsRow();
        identity.setId("row");
        identity.setEmpty(new IdentityHashMap<>());
        identity.getEmpty().put(new String("a"), 16L);
        identity.getEmpty().put(new String("a"), 255L);
        assertThrows(IllegalArgumentException.class, () -> AnyPut.create(identity));
    }

    @Data
    @ColumnFamily("f")
    public static class EncodedKeysRow {
        @Id
        private String id;
        @Type(name = "Map<Base64Encoded, String>")
        private Map<byte[], String> keys;
    }

    /** The library writes maps, multimaps, multisets and entries without the codecs of their contents, but reads them with these. */
    @Test
    void codecsOfMapContentsWriteTheTextThatTheyRead() {
        final MapCodecRow row = new MapCodecRow();
        row.setId("row");
        row.setBoth(Map.of(16L, 255L));
        row.setElements(Map.of("a", List.of(16L, 255L)));
        row.setEntry(Map.entry(16L, 255L));
        row.setListed(List.of(Map.of("a", 16L)));
        row.setMultimap(N.newListMultimap());
        row.getMultimap().put(16L, 255L);
        row.getMultimap().put(16L, 17L);
        row.setMultiset(Multiset.of(16L, 16L));
        row.setPair(com.landawn.abacus.util.Pair.of("a", Map.of("b", 16L)));
        row.setSetMultimap(N.newSetMultimap());
        row.getSetMultimap().put("a", 16L);
        row.setSorted(new TreeMap<>(Map.of(255L, "x", 16L, "y\"z")));
        row.setTuple(Tuple.of(Map.of("a", 16L), 16L));
        row.setVersion(HBaseColumn.valueOf(Map.of("a", 16L), 5));
        row.setWrapped(Optional.of(Map.of("a", 16L)));

        final List<Cell> cells = cellsOf(AnyPut.create(row));
        assertEquals(List.of("f:both={\"10\": \"ff\"}", "f:elements={\"a\": [\"10\", \"ff\"]}", "f:entry={\"10\": \"ff\"}", "f:listed=[{\"a\": \"10\"}]",
                "f:multimap={\"10\": [\"ff\", \"11\"]}", "f:multiset={\"10\": 2}", "f:pair=[\"a\", {\"b\": \"10\"}]", "f:setMultimap={\"a\": [\"10\"]}",
                "f:sorted={\"10\": \"y\\\"z\", \"ff\": \"x\"}", "f:tuple=[{\"a\": \"10\"}, \"10\"]", "f:version={\"a\": \"10\"}", "f:wrapped={\"a\": \"10\"}"),
                cellTexts(cells));
        assertEquals(row, HBaseExecutor.toEntity(Result.create(cells), MapCodecRow.class));
    }

    @Test
    void nullsAndOtherContentsBesideACodecInAMapAreKept() {
        final MapPartsRow row = new MapPartsRow();
        row.setId("row");
        row.setBooleans(new LinkedHashMap<>());
        row.getBooleans().put(16L, null);
        row.getBooleans().put(255L, true);
        row.setBinary(Map.of("a", new byte[] { 1, 2 }));
        row.setEmpty(Map.of());
        row.setPairs(Map.of("a", com.landawn.abacus.util.Pair.of(null, 16L)));
        row.setUnits(Map.of(16L, TimeUnit.DAYS));
        row.setWrappers(new LinkedHashMap<>());
        row.getWrappers().put("a", Optional.of(16L));
        row.getWrappers().put("b", Optional.empty());
        row.setArrays(Map.of("a", new Long[] { 16L, null }));

        final List<Cell> cells = cellsOf(AnyPut.create(row));
        assertEquals(List.of("f:arrays={\"a\": [\"10\", null]}", "f:binary={\"a\": \"AQI=\"}", "f:booleans={\"10\": null, \"ff\": \"1\"}", "f:empty={}",
                "f:pairs={\"a\": [null, \"10\"]}", "f:units={\"10\": \"DAYS\"}", "f:wrappers={\"a\": \"10\", \"b\": null}"), cellTexts(cells));

        final MapPartsRow read = HBaseExecutor.toEntity(Result.create(cells), MapPartsRow.class);
        assertEquals(row.getBooleans(), read.getBooleans());
        assertArrayEquals(row.getBinary().get("a"), read.getBinary().get("a"));
        assertEquals(row.getEmpty(), read.getEmpty());
        assertEquals(row.getPairs(), read.getPairs());
        assertEquals(row.getUnits(), read.getUnits());
        assertEquals(row.getWrappers(), read.getWrappers());
        assertArrayEquals(row.getArrays().get("a"), read.getArrays().get("a"));
    }

    @Data
    @ColumnFamily("f")
    public static class MapCodecRow {
        @Id
        private String id;
        @Type(name = "Map<" + NAMED_CODEC + ", " + NAMED_CODEC + ">")
        private Map<Long, Long> both;
        @Type(name = "Map<String, List<" + NAMED_CODEC + ">>")
        private Map<String, List<Long>> elements;
        @Type(name = "Map.Entry<" + NAMED_CODEC + ", " + NAMED_CODEC + ">")
        private Map.Entry<Long, Long> entry;
        @Type(name = "List<Map<String, " + NAMED_CODEC + ">>")
        private List<Map<String, Long>> listed;
        @Type(name = "ListMultimap<" + NAMED_CODEC + ", " + NAMED_CODEC + ">")
        private ListMultimap<Long, Long> multimap;
        @Type(name = "Multiset<" + NAMED_CODEC + ">")
        private Multiset<Long> multiset;
        @Type(name = "com.landawn.abacus.util.Pair<String, Map<String, " + NAMED_CODEC + ">>")
        private com.landawn.abacus.util.Pair<String, Map<String, Long>> pair;
        @Type(name = "SetMultimap<String, " + NAMED_CODEC + ">")
        private SetMultimap<String, Long> setMultimap;
        @Type(name = "SortedMap<" + NAMED_CODEC + ", String>")
        private SortedMap<Long, String> sorted;
        @Type(name = "com.landawn.abacus.util.Tuple.Tuple2<Map<String, " + NAMED_CODEC + ">, " + NAMED_CODEC + ">")
        private Tuple2<Map<String, Long>, Long> tuple;
        @Type(name = "HBaseColumn<Map<String, " + NAMED_CODEC + ">>")
        private HBaseColumn<Map<String, Long>> version;
        @Type(name = "java.util.Optional<Map<String, " + NAMED_CODEC + ">>")
        private Optional<Map<String, Long>> wrapped;
    }

    @Data
    @ColumnFamily("f")
    public static class MapPartsRow {
        @Id
        private String id;
        @Type(name = "Map<" + NAMED_CODEC + ", BooleanInt>")
        private Map<Long, Boolean> booleans;
        @Type(name = "Map<String, Base64Encoded>")
        private Map<String, byte[]> binary;
        @Type(name = "Map<String, " + NAMED_CODEC + ">")
        private Map<String, Long> empty;
        @Type(name = "Map<String, com.landawn.abacus.util.Pair<BooleanInt, " + NAMED_CODEC + ">>")
        private Map<String, com.landawn.abacus.util.Pair<Boolean, Long>> pairs;
        @Type(name = "Map<" + NAMED_CODEC + ", java.util.concurrent.TimeUnit>")
        private Map<Long, TimeUnit> units;
        @Type(name = "Map<String, java.util.Optional<" + NAMED_CODEC + ">>")
        private Map<String, Optional<Long>> wrappers;
        @Type(name = "Map<String, " + NAMED_CODEC + "[]>")
        private Map<String, Long[]> arrays;
    }

    @Data
    @ColumnFamily("f")
    public static class BooleanPartsRow {
        @Id
        private String id;
        @Type(name = "com.landawn.abacus.util.Pair<BooleanInt, String>")
        private com.landawn.abacus.util.Pair<Boolean, String> pair;
        @Type(name = "com.landawn.abacus.util.Triple<BooleanInt, BooleanChar, String>")
        private Triple<Boolean, Boolean, String> triple;
        @Type(name = "List<java.util.Optional<BooleanChar>>")
        private List<Optional<Boolean>> letters;
        @Type(name = "List<com.landawn.abacus.util.u.Nullable<BooleanInt>>")
        private List<Nullable<Boolean>> numbers;
    }

    @Test
    void propertyCodecAppliesToEachVersion() {
        final CodecVersions row = new CodecVersions();
        row.setId("row");
        row.setLatest(HBaseColumn.valueOf(255L, 7L));
        row.setHistory(List.of(HBaseColumn.valueOf(255L, 8L), HBaseColumn.valueOf(16L, 6L), HBaseColumn.<Long> valueOf(null, 5L)));

        final List<Cell> cells = cellsOf(AnyPut.create(row));
        assertEquals(List.of("f:history=ff", "f:history=10", "f:history=", "f:latest=ff"), cellTexts(cells));
        assertEquals(List.of(8L, 6L, 5L, 7L), cells.stream().map(Cell::getTimestamp).toList());
        assertEquals(row, HBaseExecutor.toEntity(Result.create(cells), CodecVersions.class));
    }

    @Test
    void jsonTypeKeepsTheDefaultTextThatItReads() {
        final JsonTypeRow row = new JsonTypeRow();
        row.setId("row");
        row.setElements(List.of(TimeUnit.MINUTES));
        row.setLists(List.of(List.of(1L)));
        row.setRenamed(Renamed.ONE);
        row.setUnit(TimeUnit.MINUTES);
        row.setVersion(HBaseColumn.valueOf(TimeUnit.MINUTES, 7L));
        row.setWithCodec(Tuple.of(TimeUnit.MINUTES, 255L));
        row.setWrapped(Optional.of(TimeUnit.MINUTES));

        final List<Cell> cells = cellsOf(AnyPut.create(row));
        assertEquals(List.of("f:elements=[\"MINUTES\"]", "f:lists=[[1]]", "f:renamed=ONE", "f:unit=MINUTES", "f:version=MINUTES",
                "f:withCodec=[\"MINUTES\", \"ff\"]", "f:wrapped=MINUTES"), cellTexts(cells));
        assertEquals(row, HBaseExecutor.toEntity(Result.create(cells), JsonTypeRow.class));
    }

    @Test
    void codecOfAPrimitiveArrayWritesTheTextThatItReads() {
        final VectorRow row = new VectorRow();
        row.setId("row");
        row.setCounts(new int[] { 255, 16 });
        row.setWeights(new float[] { 1.5f, 2f });
        row.setVersion(HBaseColumn.valueOf(new int[] { 16 }, 7L));

        final List<Cell> cells = cellsOf(AnyPut.create(row));
        assertEquals(List.of("f:counts=ff;10", "f:version=10", "f:weights=1.5;2.0"), cellTexts(cells));

        final VectorRow read = HBaseExecutor.toEntity(Result.create(cells), VectorRow.class);
        assertArrayEquals(row.getCounts(), read.getCounts());
        assertArrayEquals(row.getWeights(), read.getWeights());
        assertArrayEquals(new int[] { 16 }, read.getVersion().value());
        assertEquals(7L, read.getVersion().version());
    }

    @Test
    void xmlTypeOfElementsWithACodecIsNotReadAsOtherValues() {
        final XmlCodecRow row = new XmlCodecRow();
        row.setId("row");
        row.setElements(List.of(255L));

        // As XML, <list>[255]</list> would be read as 0x255.
        final List<Cell> cells = cellsOf(AnyPut.create(row));
        assertEquals(List.of("f:elements=[255]"), cellTexts(cells));
        assertThrows(RuntimeException.class, () -> HBaseExecutor.toEntity(Result.create(cells), XmlCodecRow.class));
    }

    @Test
    void numberCodecInAContainerKeepsTheDefaultTextThatItsReadExpects() {
        final NumberCodecRow row = new NumberCodecRow();
        row.setId("row");
        row.setElements(List.of(16, 255));
        row.setWithCodec(Tuple.of(16, 255L));
        row.setWrapped(Optional.of(16));

        final List<Cell> cells = cellsOf(AnyPut.create(row));
        assertEquals(List.of("f:elements=[16, 255]", "f:withCodec=[16, \"ff\"]", "f:wrapped=16"), cellTexts(cells));
        assertEquals(row, HBaseExecutor.toEntity(Result.create(cells), NumberCodecRow.class));
    }

    @Test
    void xmlTypeOfElementsWithACodecNextToAnotherCodecIsNotReadAsOtherValues() {
        final XmlNextToCodecRow row = new XmlNextToCodecRow();
        row.setId("row");
        row.setPair(Tuple.of(List.of(255L, 16L), 255L));

        final List<Cell> cells = cellsOf(AnyPut.create(row));
        assertEquals(List.of("f:pair=[[255, 16], \"ff\"]"), cellTexts(cells));
        assertThrows(RuntimeException.class, () -> HBaseExecutor.toEntity(Result.create(cells), XmlNextToCodecRow.class));
    }

    @Test
    void propertyWithoutItsOwnCodecKeepsTheStoredText() {
        final PlainTextRow row = new PlainTextRow();
        row.setId("row");
        row.setBase64(new byte[] { 0, (byte) 0xFF });
        row.setElements(List.of(1L, 2L));
        row.setOrdinal(TimeUnit.MINUTES);
        row.setTime(Instant.ofEpochMilli(5123L));
        row.setVersion(HBaseColumn.valueOf(255L, 7L));

        final List<Cell> cells = cellsOf(AnyPut.create(row));
        assertEquals(List.of("f:elements=[1, 2]", "f:ordinal=MINUTES", "f:time=1970-01-01T00:00:05.123Z", "f:version=255"),
                cellTexts(cells.subList(1, cells.size())));
        assertEquals("base64", Bytes.toString(CellUtil.cloneQualifier(cells.get(0))));
        assertArrayEquals(row.getBase64(), CellUtil.cloneValue(cells.get(0)));
        assertEquals(row, HBaseExecutor.toEntity(Result.create(cells), PlainTextRow.class));
    }

    // --- Helpers ---

    private static List<String> cellTexts(final List<Cell> cells) {
        return cells.stream()
                .map(cell -> Bytes.toString(CellUtil.cloneFamily(cell)) + ':' + Bytes.toString(CellUtil.cloneQualifier(cell)) + '='
                        + Bytes.toString(CellUtil.cloneValue(cell)))
                .toList();
    }

    private static void assertLongLists(final Box<?, ?> box) {
        assertAll(() -> assertEquals(List.of(11L), box.key), () -> assertEquals(List.of(12L), box.value));
    }

    private static List<Cell> cellsOf(final AnyPut put) {
        final List<Cell> cells = new ArrayList<>();
        put.val().getFamilyCellMap().values().forEach(cells::addAll);
        cells.sort(CellComparator.getInstance());
        return cells;
    }

    private static List<Cell> sortedCells(final Cell... cells) {
        final List<Cell> list = new ArrayList<>(Arrays.asList(cells));
        list.sort(CellComparator.getInstance());
        return list;
    }

    private static Result containerCell(final String name, final String value) {
        return Result.create(new Cell[] { new KeyValue(Bytes.toBytes("r"), Bytes.toBytes("f"), Bytes.toBytes(name), Bytes.toBytes(value)) });
    }

    private static Cell keyCell(final String family, final String qualifier, final long ts, final String value) {
        return new KeyValue(Bytes.toBytes("key"), Bytes.toBytes(family), Bytes.toBytes(qualifier), ts, Bytes.toBytes(value));
    }

    private static Cell rowCell(final String family, final String qualifier, final long ts, final String value) {
        return new KeyValue(Bytes.toBytes("row"), Bytes.toBytes(family), Bytes.toBytes(qualifier), ts, Bytes.toBytes(value));
    }

    private static Cell r1Cell(final String family, final String qualifier, final long ts, final String value) {
        return new KeyValue(Bytes.toBytes("r1"), Bytes.toBytes(family), Bytes.toBytes(qualifier), ts, Bytes.toBytes(value));
    }

    private static Cell rowXCell(final String family, final String qualifier, final long ts, final String value) {
        return new KeyValue(Bytes.toBytes("row-x"), Bytes.toBytes(family), Bytes.toBytes(qualifier), ts, Bytes.toBytes(value));
    }

    private static RoutingRow readRouting(final Cell... cells) {
        return HBaseExecutor.toEntity(Result.create(Arrays.asList(cells)), RoutingRow.class);
    }

    private static Result rowOf(final String row, final String family, final String... qualifierValuePairs) {
        final byte[] rowBytes = Bytes.toBytes(row);
        final List<Cell> cells = new ArrayList<>();
        for (int i = 0; i < qualifierValuePairs.length; i += 2) {
            cells.add(new KeyValue(rowBytes, Bytes.toBytes(family), Bytes.toBytes(qualifierValuePairs[i]), Bytes.toBytes(qualifierValuePairs[i + 1])));
        }
        cells.sort(CellComparator.getInstance());
        return Result.create(cells);
    }

    private static Result addressRow() {
        return Result.create(sortedCells(r1Cell("home", "city", 1, "Paris"), r1Cell("home", "zip", 1, "75001"), r1Cell("home", "notes", 2, "n2"),
                r1Cell("home", "notes", 1, "n1"), r1Cell("name", "", 1, "Ann")));
    }

    private static Result nestedCopyRow() {
        return Result.create(sortedCells(rowXCell("held", "count", 1, "4"), rowXCell("homeValue", "firstName", 1, "s1"),
                rowXCell("home_value", "count", 1, "9"), rowXCell("name", "", 1, "n"), rowXCell("versioned", "ihist", 4, "i4"),
                rowXCell("versioned", "ihist", 3, "i3"), rowXCell("versioned", "name", 1, "vn")));
    }

    private static List<String> formatVersions(final Collection<HBaseColumn<String>> columns) {
        return columns.stream().map(c -> c.value() + "@" + c.version()).toList();
    }

    // --- Fixtures ---

    @Data
    @ColumnFamily("f")
    public static class CodecRow {
        @Id
        private String id;
        @Type(clazz = HexLongType.class)
        private Long count;
        @Type(clazz = HexLongType.class)
        private long primitive;
        @Type(name = "java.util.Optional<" + NAMED_CODEC + ">")
        private Optional<Long> wrapped;
        @Type(name = "List<" + NAMED_CODEC + ">")
        private List<Long> elements;
        @Type(name = "XML<Map<String, Long>>")
        private Map<String, Long> xml;
        @ColumnFamily("nested")
        private CodecNested nested;
    }

    public enum Renamed {
        @JsonXmlField(name = "one")
        ONE
    }

    @Data
    @ColumnFamily("f")
    public static class JsonTypeRow {
        @Id
        private String id;
        @Type(name = "JSON<java.util.concurrent.TimeUnit>")
        private TimeUnit unit;
        @Type(name = "JSON<com.landawn.abacus.da.hbase.HBaseRowMappingTest.Renamed>")
        private Renamed renamed;
        @Type(name = "java.util.Optional<JSON<java.util.concurrent.TimeUnit>>")
        private Optional<TimeUnit> wrapped;
        @Type(name = "List<JSON<java.util.concurrent.TimeUnit>>")
        private List<TimeUnit> elements;
        @Type(name = "List<JSON<List<Long>>>")
        private List<List<Long>> lists;
        @Type(name = "HBaseColumn<JSON<java.util.concurrent.TimeUnit>>")
        private HBaseColumn<TimeUnit> version;
        @Type(name = "Tuple2<JSON<java.util.concurrent.TimeUnit>, " + NAMED_CODEC + ">")
        private Tuple2<TimeUnit, Long> withCodec;
    }

    @Data
    @ColumnFamily("f")
    public static class XmlCodecRow {
        @Id
        private String id;
        @Type(name = "XML<List<" + NAMED_CODEC + ">>")
        private List<Long> elements;
    }

    @Data
    @ColumnFamily("f")
    public static class XmlNextToCodecRow {
        @Id
        private String id;
        @Type(name = "Tuple2<XML<List<" + NAMED_CODEC + ">>, " + NAMED_CODEC + ">")
        private Tuple2<List<Long>, Long> pair;
    }

    @Data
    @ColumnFamily("f")
    public static class NumberCodecRow {
        @Id
        private String id;
        @Type(name = "List<" + NAMED_NUMBER_CODEC + ">")
        private List<Number> elements;
        @Type(name = "Tuple2<" + NAMED_NUMBER_CODEC + ", " + NAMED_CODEC + ">")
        private Tuple2<Number, Long> withCodec;
        @Type(name = "java.util.Optional<" + NAMED_NUMBER_CODEC + ">")
        private Optional<Number> wrapped;
    }

    @Data
    @ColumnFamily("f")
    public static class VectorRow {
        @Id
        private String id;
        @Type(name = NAMED_ARRAY_CODEC)
        private int[] counts;
        @Type(clazz = FloatArrayType.class)
        private float[] weights;
        @Type(name = "HBaseColumn<" + NAMED_ARRAY_CODEC + ">")
        private HBaseColumn<int[]> version;
    }

    static class HexNumberType extends AbstractType<Number> {
        HexNumberType() {
            super(NAMED_NUMBER_CODEC);
        }

        @Override
        public Class<Number> javaType() {
            return Number.class;
        }

        @Override
        public String stringOf(final Number value) {
            return value == null ? null : Long.toHexString(value.longValue());
        }

        @Override
        public Number valueOf(final String text) {
            return text == null ? null : Long.valueOf(text, 16);
        }
    }

    static class HexArrayType extends AbstractType<int[]> {
        HexArrayType() {
            super(NAMED_ARRAY_CODEC);
        }

        @Override
        public Class<int[]> javaType() {
            return int[].class;
        }

        @Override
        public String stringOf(final int[] value) {
            return value == null ? null : Arrays.stream(value).mapToObj(Integer::toHexString).collect(Collectors.joining(";"));
        }

        @Override
        public int[] valueOf(final String text) {
            return text == null ? null : Arrays.stream(text.split(";")).mapToInt(hex -> Integer.parseInt(hex, 16)).toArray();
        }
    }

    public static class FloatArrayType extends AbstractType<float[]> {
        public FloatArrayType() {
            super("HBaseRowMappingTestFloatArray");
        }

        @Override
        public Class<float[]> javaType() {
            return float[].class;
        }

        @Override
        public String stringOf(final float[] value) {
            return value == null ? null : value[0] + ";" + value[1];
        }

        @Override
        public float[] valueOf(final String text) {
            return text == null ? null : new float[] { Float.parseFloat(text.split(";")[0]), Float.parseFloat(text.split(";")[1]) };
        }
    }

    @Data
    public static class CodecNested {
        @Type(clazz = HexLongType.class)
        private Long count;
    }

    @Data
    @ColumnFamily("f")
    public static class CodecVersions {
        @Id
        private String id;
        @Type(name = "HBaseColumn<" + NAMED_CODEC + ">")
        private HBaseColumn<Long> latest;
        @Type(name = "List<HBaseColumn<" + NAMED_CODEC + ">>")
        private List<HBaseColumn<Long>> history;
    }

    @Data
    @ColumnFamily("f")
    public static class PlainTextRow {
        @Id
        private String id;
        @Type(name = "Base64Encoded")
        private byte[] base64;
        private List<Long> elements;
        @Type(enumerated = EnumType.ORDINAL)
        private TimeUnit ordinal;
        private Instant time;
        private HBaseColumn<Long> version;
    }

    @Data
    public static class BoundedBoxHolder {
        private String id;
        private Box<List<Long>, ?> box;
    }

    public static class BoundedLongKeyBase<K extends Long> {
        @Id
        private K id;

        public K getId() {
            return id;
        }

        public void setId(final K id) {
            this.id = id;
        }
    }

    @SuppressWarnings("rawtypes")
    @ColumnFamily("cf")
    public static class RawLongKeyChild extends BoundedLongKeyBase {
        private String label;

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    public static class BoundedVersionedKeyBase<K extends HBaseColumn<String>> {
        @Id
        private K id;

        public K getId() {
            return id;
        }

        public void setId(final K id) {
            this.id = id;
        }
    }

    @SuppressWarnings("rawtypes")
    @ColumnFamily("cf")
    public static class RawVersionedKeyChild extends BoundedVersionedKeyBase {
        private String label;

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    @Data
    @ColumnFamily("cf")
    public static class NestedNumberWrapperEntity {
        @Id
        private String id;
        private Optional<Optional<Number>> optNum;
        private Holder<Holder<Number>> holderNum;
    }

    @ColumnFamily("f")
    public static class ContainerRow {
        private String id = "r";
        public Series series;
        public Labels labels;
        public Reordered<Number, Long> reordered;
        public TextKeys<Long, HBaseColumn<Integer>> history;
        public History fixedHistory;
        public HistoryMap fixedMap;
        public Groups<HBaseColumn<Integer>> grouped;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }
    }

    @Data
    public static class InvalidHistoryKey {
        private History history;
    }

    public static class Series extends ArrayList<Number> {
        private static final long serialVersionUID = 1L;
    }

    public static class Labels extends LinkedHashMap<Long, String> {
        private static final long serialVersionUID = 1L;
    }

    public static class Reordered<V, K> extends LinkedHashMap<K, V> {
        private static final long serialVersionUID = 1L;
    }

    public static class TextKeys<K, V> extends LinkedHashMap<String, V> {
        private static final long serialVersionUID = 1L;
    }

    public static class History extends ArrayList<HBaseColumn<Integer>> {
        private static final long serialVersionUID = 1L;
    }

    public static class HistoryMap extends LinkedHashMap<String, HBaseColumn<Integer>> {
        private static final long serialVersionUID = 1L;
    }

    public static class Groups<T> extends ArrayList<List<T>> {
        private static final long serialVersionUID = 1L;
    }

    public static class RoutingRow {
        @Id
        private String id;
        public RoutingAddress home;
        public RoutingAddress work;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }
    }

    public static class RoutingAddress {
        @JsonXmlField(aliases = "st")
        public String streetName;
        @JsonXmlField(aliases = "hist")
        public List<HBaseColumn<Integer>> history;
        public Map<Long, HBaseColumn<Integer>> byTime;
    }

    public static class Node {
        public String name;
        public Node next;
    }

    @Data
    @ColumnFamily("cf")
    public static class RowKeyEntity {
        @Id
        private String id;
        private String value;
    }

    public static class CountingIntKeyEntity {
        @Id
        private Integer id;
        @ColumnFamily("cf")
        private String name;
        @ColumnFamily("cf")
        private String email;
        int setIdCalls;

        public Integer getId() {
            return id;
        }

        public void setId(final Integer id) {
            this.setIdCalls++;
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public String getEmail() {
            return email;
        }

        public void setEmail(final String email) {
            this.email = email;
        }
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class FullName {
        private String firstName;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class ScalarFirstEntity {
        @Id
        private String id;
        private String name;
        @ColumnFamily("name")
        private FullName primary;
    }

    @Data
    public static class PlainRow {
        @Id
        private String id;
        private String name;
        private int age;
        private String other;
    }

    @Data
    public static class SimpleAddress {
        private String city;
    }

    @Data
    public static class TwoAddresses {
        @Id
        private String id;
        private SimpleAddress home;
        private SimpleAddress work;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class InterleavedAddress {
        private String city;
        private Integer zip;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class InterleavedJob {
        private String company;
        private Long title;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class InterleavedProfile {
        @Id
        private String id;
        @ColumnFamily("cf")
        private InterleavedAddress home;
        @ColumnFamily("cf")
        private InterleavedJob job;
    }

    @ColumnFamily("cf")
    public static class InterleavedVersionedRow {
        private String id;
        public String name;
        public List<HBaseColumn<Integer>> values;
        public Map<String, HBaseColumn<String>> history;
        @ColumnFamily("other")
        public InterleavedNested other;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }
    }

    public static class InterleavedNested {
        public List<HBaseColumn<Integer>> values;
        public HBaseColumn<String> latest;
    }

    @Entity
    @AccessFieldByMethod
    @ColumnFamily("cf")
    @Data
    public static class SerializeOnlyEntity {
        @Id
        private String id;
        @JsonXmlField(direction = JsonXmlField.Direction.SERIALIZE_ONLY)
        private String nick;
        private String name;
    }

    @Entity
    @AccessFieldByMethod
    @ColumnFamily("cf")
    public static class DeserializeOnlyReadOnlyEntity {
        @Id
        private String id;
        @JsonXmlField(direction = JsonXmlField.Direction.DESERIALIZE_ONLY)
        private final String code = "c0";
        private String name;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getCode() {
            return code;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    @Entity
    @AccessFieldByMethod
    @ColumnFamily("cf")
    public static class ColumnMappedReadOnlyNestedHolder {
        @Id
        private String id;
        @Column("n")
        private final FullName nested = new FullName();
        private String name;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public FullName getNested() {
            return nested;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public record Label(String name, int age) {
        public String getDisplay() {
            return name + ":" + age;
        }
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class LabelOwner {
        @Id
        private String id;
        private Label label;
    }

    public static class MutableAddress {
        private String city;
        private String zip;
        private List<HBaseColumn<String>> notes;

        public MutableAddress() {
        }

        public MutableAddress(final String city, final String zip) {
            this.city = city;
            this.zip = zip;
        }

        MutableAddress(final MutableAddress other) {
            this(other.city, other.zip);
            notes = other.notes;
        }

        public String getCity() {
            return city;
        }

        public void setCity(final String city) {
            this.city = city;
        }

        public String getZip() {
            return zip;
        }

        public void setZip(final String zip) {
            this.zip = zip;
        }

        public List<HBaseColumn<String>> getNotes() {
            return notes;
        }

        public void setNotes(final List<HBaseColumn<String>> notes) {
            this.notes = notes;
        }
    }

    public static class ViewHolder {
        @Id
        private String id;
        private String name;
        private String homeCity;
        private String homeZip;
        private List<HBaseColumn<String>> homeNotes;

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

        public MutableAddress getHome() {
            final MutableAddress view = new MutableAddress(homeCity, homeZip);
            view.setNotes(homeNotes);
            return view;
        }

        public void setHome(final MutableAddress home) {
            homeCity = home == null ? null : home.getCity();
            homeZip = home == null ? null : home.getZip();
            homeNotes = home == null ? null : home.getNotes();
        }
    }

    @AccessFieldByMethod
    public static class CopyingHolder {
        @Id
        private String id;
        private String name;
        private MutableAddress home = new MutableAddress();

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

        public MutableAddress getHome() {
            return home == null ? null : new MutableAddress(home);
        }

        public void setHome(final MutableAddress home) {
            this.home = home == null ? null : new MutableAddress(home);
        }
    }

    @AccessFieldByMethod
    public static class HeldHolder {
        @Id
        private String id;
        private String name;
        private MutableAddress home = new MutableAddress();
        final MutableAddress initialHome = home;
        int homeSetterCalls;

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

        public MutableAddress getHome() {
            return home;
        }

        public void setHome(final MutableAddress home) {
            homeSetterCalls++;
            this.home = home;
        }
    }

    @Entity
    @AccessFieldByMethod
    public static class ReadOnlyCopyingHolder {
        @Id
        private String id;
        private String name;
        private final MutableAddress home = new MutableAddress();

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

        public MutableAddress getHome() {
            return new MutableAddress(home);
        }
    }

    @Entity
    @AccessFieldByMethod
    public static class ReadOnlyNullHolder {
        @Id
        private String id;
        private String name;
        private MutableAddress home;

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

        public MutableAddress getHome() {
            return home == null ? null : new MutableAddress(home);
        }
    }

    @Entity
    public static class FieldAccessCopyingHolder {
        @Id
        private String id;
        private String name;
        private final MutableAddress home = new MutableAddress();
        final MutableAddress initialHome = home;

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

        public MutableAddress getHome() {
            return new MutableAddress(home);
        }
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class LabeledBox<T> {
        private T value;
        private String label;
    }

    public static class GenericBoxBase<T> {
        @Id
        private String id;
        private LabeledBox<T> box;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public LabeledBox<T> getBox() {
            return box;
        }

        public void setBox(final LabeledBox<T> box) {
            this.box = box;
        }
    }

    public static class LongBoxEntity extends GenericBoxBase<Long> {
    }

    public static class GenericKeyBase<K> {
        @Id
        private K id;
        private K count;

        public K getId() {
            return id;
        }

        public void setId(final K id) {
            this.id = id;
        }

        public K getCount() {
            return count;
        }

        public void setCount(final K count) {
            this.count = count;
        }
    }

    public static class LongKeyEntity extends GenericKeyBase<Long> {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    @Data
    public static class PrimitiveKeyEntity {
        @Id
        private long id;
        private String name;
    }

    @Data
    @NoArgsConstructor
    public static class Pair<L, R> {
        private L left;
        private R right;
        private List<HBaseColumn<R>> versions;

        public Pair(final L left, final R right) {
            this.left = left;
            this.right = right;
        }
    }

    @Data
    public static class NumberBox<N extends Number> {
        private N value;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class GenericNestedEntity {
        @Id
        private String id;
        private Pair<String, Integer> range;
    }

    @Data
    public static class BoundedNestedEntity {
        @Id
        private String id;
        private NumberBox<Long> amount;
    }

    @Data
    public static class WildcardNestedEntity {
        @Id
        private String id;
        private String label;
        private Pair<String, ? extends Number> amount;
    }

    public record NestedRecord(String firstName, int count) {
    }

    public record RecordEntity(String name, MutableValue mutable, NestedRecord record) {
    }

    public record ImmutableVersionedRecord(ImmutableList<HBaseColumn<String>> hist, String name) {
    }

    public static final class AllArgsBean {
        private final String firstName;
        private final int count;

        public AllArgsBean(final String firstName, final int count) {
            this.firstName = firstName;
            this.count = count;
        }

        public String getFirstName() {
            return firstName;
        }

        public int getCount() {
            return count;
        }
    }

    public static final class BuiltBean {
        private final String firstName;
        private final int count;

        private BuiltBean(final String firstName, final int count) {
            this.firstName = firstName;
            this.count = count;
        }

        public String getFirstName() {
            return firstName;
        }

        public int getCount() {
            return count;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private String firstName;
            private int count;

            public Builder firstName(final String firstName) {
                this.firstName = firstName;
                return this;
            }

            public Builder count(final int count) {
                this.count = count;
                return this;
            }

            public BuiltBean build() {
                return new BuiltBean(firstName, count);
            }
        }
    }

    @Data
    public static class MutableValue {
        private String value;
    }

    public static final class BuiltEntity {
        private final String name;
        private final MutableValue mutable;
        private final NestedRecord record;

        private BuiltEntity(final String name, final MutableValue mutable, final NestedRecord record) {
            this.name = name;
            this.mutable = mutable;
            this.record = record;
        }

        public String getName() {
            return name;
        }

        public MutableValue getMutable() {
            return mutable;
        }

        public NestedRecord getRecord() {
            return record;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private String name;
            private MutableValue mutable;
            private NestedRecord record;

            public Builder name(final String name) {
                this.name = name;
                return this;
            }

            public Builder mutable(final MutableValue mutable) {
                this.mutable = mutable;
                return this;
            }

            public Builder record(final NestedRecord record) {
                this.record = record;
                return this;
            }

            public BuiltEntity build() {
                return new BuiltEntity(name, mutable, record);
            }
        }
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class ImmutableNestedHolder {
        @Id
        private String id;
        private NestedRecord record;
        private AllArgsBean allArgs;
        private BuiltBean built;
    }

    @Data
    public static class DefaultedRecordHolder {
        @Id
        private String id;
        private NestedRecord record = new NestedRecord("default", 1);
    }

    @Entity
    @AccessFieldByMethod
    public static class ReadOnlyRecordHolder {
        @Id
        private String id;
        private final NestedRecord fixed = new NestedRecord("fixed", 2);
        private String name;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public NestedRecord getFixed() {
            return fixed;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    @Data
    public static class SeededBuiltHolder {
        @Id
        private String id;
        private BuiltBean built = BuiltBean.builder().firstName("dflt").count(11).build();
    }

    @Data
    public static class SeededAllArgsHolder {
        @Id
        private String id;
        private AllArgsBean allArgs = new AllArgsBean("dflt", 11);
    }

    @Data
    public static class SeededVersionedHolder {
        @Id
        private String id;
        private ImmutableVersionedRecord nested = new ImmutableVersionedRecord(ImmutableList.of(HBaseColumn.valueOf("old", 1L)), "dflt");
    }

    public static class MutableNameCount {
        private String firstName;
        private int count;

        public String getFirstName() {
            return firstName;
        }

        public void setFirstName(final String firstName) {
            this.firstName = firstName;
        }

        public int getCount() {
            return count;
        }

        public void setCount(final int count) {
            this.count = count;
        }

        @Override
        public String toString() {
            return firstName + ":" + count;
        }
    }

    @Data
    public static class HomeRecordHolder {
        @Id
        private String id;
        private NestedRecord homeAddress;
    }

    @Data
    public static class HomeMutableHolder {
        @Id
        private String id;
        private MutableNameCount homeAddress;
    }

    public static class CopiedValue {
        private String firstName;
        private int count;

        public CopiedValue() {
        }

        public CopiedValue(final String firstName, final int count) {
            this.firstName = firstName;
            this.count = count;
        }

        static CopiedValue copyOf(final CopiedValue source) {
            return source == null ? null : new CopiedValue(source.firstName, source.count);
        }

        public String getFirstName() {
            return firstName;
        }

        public void setFirstName(final String firstName) {
            this.firstName = firstName;
        }

        public int getCount() {
            return count;
        }

        public void setCount(final int count) {
            this.count = count;
        }

        @Override
        public String toString() {
            return firstName + ":" + count;
        }
    }

    public static class CopiedVersioned {
        private String name;
        private ImmutableList<HBaseColumn<String>> ihist;

        static CopiedVersioned copyOf(final CopiedVersioned source) {
            if (source == null) {
                return null;
            }
            final CopiedVersioned copy = new CopiedVersioned();
            copy.name = source.name;
            copy.ihist = source.ihist;
            return copy;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public ImmutableList<HBaseColumn<String>> getIhist() {
            return ihist;
        }

        public void setIhist(final ImmutableList<HBaseColumn<String>> ihist) {
            this.ihist = ihist;
        }
    }

    @AccessFieldByMethod
    public static class CopyingSetterHolder {
        @Id
        private String id;
        private CopiedValue homeValue;
        private CopiedVersioned versioned;
        private CopiedValue held = new CopiedValue("init", 1);

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public CopiedValue getHomeValue() {
            return homeValue;
        }

        public void setHomeValue(final CopiedValue homeValue) {
            this.homeValue = CopiedValue.copyOf(homeValue);
        }

        public CopiedVersioned getVersioned() {
            return versioned;
        }

        public void setVersioned(final CopiedVersioned versioned) {
            this.versioned = CopiedVersioned.copyOf(versioned);
        }

        public CopiedValue getHeld() {
            return held;
        }

        public void setHeld(final CopiedValue held) {
            this.held = CopiedValue.copyOf(held);
        }
    }

    @AccessFieldByMethod
    @Data
    public static class PlainSetterHolder {
        @Id
        private String id;
        private CopiedValue homeValue;
        private CopiedVersioned versioned;
        private CopiedValue held = new CopiedValue("init", 1);
    }

    public static final class CopyingBuiltEntity {
        private final String name;
        private final CopiedValue homeValue;
        private final CopiedVersioned versioned;

        private CopyingBuiltEntity(final String name, final CopiedValue homeValue, final CopiedVersioned versioned) {
            this.name = name;
            this.homeValue = homeValue;
            this.versioned = versioned;
        }

        public String getName() {
            return name;
        }

        public CopiedValue getHomeValue() {
            return homeValue;
        }

        public CopiedVersioned getVersioned() {
            return versioned;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private String name;
            private CopiedValue homeValue;
            private CopiedVersioned versioned;

            public Builder name(final String name) {
                this.name = name;
                return this;
            }

            public Builder homeValue(final CopiedValue homeValue) {
                this.homeValue = CopiedValue.copyOf(homeValue);
                return this;
            }

            public Builder versioned(final CopiedVersioned versioned) {
                this.versioned = CopiedVersioned.copyOf(versioned);
                return this;
            }

            public CopyingBuiltEntity build() {
                return new CopyingBuiltEntity(name, homeValue, versioned);
            }
        }
    }

    public static final class PlainBuiltEntity {
        private final String name;
        private final CopiedValue homeValue;
        private final CopiedVersioned versioned;

        private PlainBuiltEntity(final String name, final CopiedValue homeValue, final CopiedVersioned versioned) {
            this.name = name;
            this.homeValue = homeValue;
            this.versioned = versioned;
        }

        public String getName() {
            return name;
        }

        public CopiedValue getHomeValue() {
            return homeValue;
        }

        public CopiedVersioned getVersioned() {
            return versioned;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private String name;
            private CopiedValue homeValue;
            private CopiedVersioned versioned;

            public Builder name(final String name) {
                this.name = name;
                return this;
            }

            public Builder homeValue(final CopiedValue homeValue) {
                this.homeValue = homeValue;
                return this;
            }

            public Builder versioned(final CopiedVersioned versioned) {
                this.versioned = versioned;
                return this;
            }

            public PlainBuiltEntity build() {
                return new PlainBuiltEntity(name, homeValue, versioned);
            }
        }
    }

    public static final class BuilderDefaultsEntity {
        private final String name;
        private final NestedRecord record;
        private final CopiedValue homeValue;

        private BuilderDefaultsEntity(final String name, final NestedRecord record, final CopiedValue homeValue) {
            this.name = name;
            this.record = record;
            this.homeValue = homeValue;
        }

        public String getName() {
            return name;
        }

        public NestedRecord getRecord() {
            return record;
        }

        public CopiedValue getHomeValue() {
            return homeValue;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private String name;
            private NestedRecord record = new NestedRecord("builderDefault", 9);
            private CopiedValue homeValue = new CopiedValue("builderDefault", 9);

            public Builder name(final String name) {
                this.name = name;
                return this;
            }

            public Builder record(final NestedRecord record) {
                this.record = record;
                return this;
            }

            public Builder homeValue(final CopiedValue homeValue) {
                this.homeValue = homeValue;
                return this;
            }

            public BuilderDefaultsEntity build() {
                return new BuilderDefaultsEntity(name, record, homeValue);
            }
        }
    }

    @Entity
    public static class EntityAnnotatedMap extends HashMap<String, Object> {
        private static final long serialVersionUID = 1L;
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    @Entity
    @AccessFieldByMethod
    public static class HeldNestedBeanVariants {
        private String id;
        public final SimpleAddress publicAddr = new SimpleAddress();
        private final SimpleAddress privateAddr = new SimpleAddress();

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public SimpleAddress getPublicAddr() {
            return new SimpleAddress();
        }

        public SimpleAddress getPrivateAddr() {
            return privateAddr;
        }
    }
}
