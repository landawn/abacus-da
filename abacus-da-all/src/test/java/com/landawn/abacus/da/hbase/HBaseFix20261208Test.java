/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Function;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellComparator;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.da.hbase.annotation.ColumnFamily;
import com.landawn.abacus.util.Beans;
import com.landawn.abacus.util.HBaseColumn;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.u;

import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Regression tests for:
 * <ul>
 * <li>the one text cell earlier versions wrote for a versioned property of a generic nested bean
 *     ({@code Box<List<HBaseColumn<Optional<byte[]>>>>}) whose value type wraps {@code byte[]}: it is read as the versions it
 *     holds again, and every array the current code writes for such a property still round-trips (an array that is itself
 *     such text is written escaped);</li>
 * <li>{@code AnyAppend.addColumn(family, qualifier, Object)} appending the raw bytes of a wrapped {@code byte[]}, and
 *     {@code has(...)} on a mutation other than a put comparing them raw;</li>
 * <li>a record with a helper getter being a readable target on abacus-common 8.3.5.</li>
 * </ul>
 */
class HBaseFix20261208Test extends TestBase {

    private static final byte[] ROW = Bytes.toBytes("r1");
    private static final String QUALIFIER = "value"; // the T value of Box<T>

    private static final byte[] EMPTY = {};
    private static final byte[] ONE_TWO = { 1, 2 };
    private static final byte[] THREE = { 3 };
    private static final byte[] ORDINARY = { (byte) 0xFE, 0x00, 0x41 };
    private static final byte[] BRACKETS = Bytes.toBytes("[]");
    private static final byte[] TEXT_1_2 = Bytes.toBytes("[1, 2]");
    // the legacy text of a whole versioned property, per form
    private static final byte[] SINGLE_TEXT = Bytes.toBytes("5:[1, 2]");
    private static final byte[] SINGLE_TEXT_NEGATIVE_EMPTY = Bytes.toBytes("-7:[]");
    private static final byte[] LIST_TEXT = Bytes.toBytes("[\"5:[1, 2]\", \"3:[3]\"]");
    private static final byte[] LIST_TEXT_NULL = Bytes.toBytes("[null]");
    private static final byte[] MAP_TEXT = Bytes.toBytes("{\"5\": \"5:[1, 2]\", \"3\": \"3:[3]\"}");
    private static final byte[] MAP_TEXT_EMPTY = Bytes.toBytes("{}");
    // A version without a value (an empty wrapper or a null value), as abacus-common up to 7.8.7 wrote it ...
    private static final byte[] SINGLE_OLD_NULL = Bytes.toBytes("3:null");
    private static final byte[] LIST_OLD_NULL = Bytes.toBytes("[\"5:[1, 2]\", \"3:null\"]");
    private static final byte[] MAP_OLD_NULL = Bytes.toBytes("{\"5\": \"5:[1, 2]\", \"3\": \"3:null\"}");
    // ... and as abacus-common writes it since 7.8.8: a reserved marker, R for an empty wrapper and N for a null value.
    private static final String MARKER = "\\~abacus-hbase-column:v1~";
    private static final String MARKER_IN_JSON = "\\\\~abacus-hbase-column:v1~";
    private static final byte[] SINGLE_MARKER_EMPTY = Bytes.toBytes("3:" + MARKER + "R");
    private static final byte[] SINGLE_MARKER_NULL = Bytes.toBytes("3:" + MARKER + "N");
    private static final byte[] LIST_MARKER = Bytes.toBytes("[\"5:[1, 2]\", \"3:" + MARKER_IN_JSON + "R\"]");
    private static final byte[] LIST_MARKER_NULL = Bytes.toBytes("[\"5:[1, 2]\", \"3:" + MARKER_IN_JSON + "N\"]");
    private static final byte[] MAP_MARKER = Bytes.toBytes("{\"5\": \"5:[1, 2]\", \"3\": \"3:" + MARKER_IN_JSON + "R\"}");
    // text the lenient parsers accept, but which is not what was ever written for such a property
    private static final byte[] LENIENT_SINGLE = Bytes.toBytes("12:34");
    private static final byte[] LENIENT_SINGLE_2 = Bytes.toBytes("5:[1,2]");
    private static final byte[] LENIENT_LIST = Bytes.toBytes("[\"5:[1, 2]\",\"3:[3]\"]");

    // the texts that are the legacy text of a property of each form
    private static final byte[][] SINGLE_LEGACY = { SINGLE_TEXT, SINGLE_TEXT_NEGATIVE_EMPTY, SINGLE_OLD_NULL, SINGLE_MARKER_EMPTY, SINGLE_MARKER_NULL };
    private static final byte[][] LIST_LEGACY = { LIST_TEXT, LIST_TEXT_NULL, LIST_OLD_NULL, LIST_MARKER, LIST_MARKER_NULL };
    private static final byte[][] MAP_LEGACY = { MAP_TEXT, MAP_TEXT_EMPTY, MAP_OLD_NULL, MAP_MARKER };

    private static final List<byte[]> MATRIX_VALUES = List.of(EMPTY, ONE_TWO, ORDINARY, BRACKETS, TEXT_1_2, SINGLE_TEXT, SINGLE_TEXT_NEGATIVE_EMPTY, LIST_TEXT,
            LIST_TEXT_NULL, MAP_TEXT, MAP_TEXT_EMPTY, SINGLE_OLD_NULL, LIST_OLD_NULL, MAP_OLD_NULL, SINGLE_MARKER_EMPTY, SINGLE_MARKER_NULL, LIST_MARKER,
            LIST_MARKER_NULL, MAP_MARKER, LENIENT_SINGLE, LENIENT_SINGLE_2, LENIENT_LIST, new byte[] { '[' }, new byte[] { '5', ':' }, Bytes.toBytes("null"),
            Bytes.toBytes("3:nul"), Bytes.toBytes("3:null "), Bytes.toBytes("03:null"), Bytes.toBytes("[\"3:null\", ]"), Bytes.toBytes("{\"3\":\"3:null\"}"),
            Bytes.toBytes("[\"3:" + MARKER + "R\"]"), Bytes.toBytes("3:" + MARKER + "X"));

    // what the read-back helpers report for a version holding an empty wrapper, or a null value
    private static final byte[] NO_VALUE = Bytes.toBytes("<empty wrapper>");
    private static final byte[] NULL_VALUE = Bytes.toBytes("<null value>");

    @Data
    @NoArgsConstructor
    public static class Box<T> {
        private T value;

        static <T> Box<T> of(final T value) {
            final Box<T> box = new Box<>();
            box.setValue(value);
            return box;
        }
    }

    @Data
    @NoArgsConstructor
    public static class OptionalBytesBoxes {
        @Id
        private String id;
        @ColumnFamily("s")
        private Box<HBaseColumn<Optional<byte[]>>> single;
        @ColumnFamily("l")
        private Box<List<HBaseColumn<Optional<byte[]>>>> list;
        @ColumnFamily("m")
        private Box<Map<Long, HBaseColumn<Optional<byte[]>>>> map;
    }

    @Data
    @NoArgsConstructor
    public static class HolderBytesBoxes {
        @Id
        private String id;
        @ColumnFamily("s")
        private Box<HBaseColumn<Holder<byte[]>>> single;
        @ColumnFamily("l")
        private Box<List<HBaseColumn<Holder<byte[]>>>> list;
        @ColumnFamily("m")
        private Box<Map<Long, HBaseColumn<Holder<byte[]>>>> map;
    }

    @Data
    @NoArgsConstructor
    public static class NullableBytesBoxes {
        @Id
        private String id;
        @ColumnFamily("s")
        private Box<HBaseColumn<u.Nullable<byte[]>>> single;
        @ColumnFamily("l")
        private Box<List<HBaseColumn<u.Nullable<byte[]>>>> list;
        @ColumnFamily("m")
        private Box<Map<Long, HBaseColumn<u.Nullable<byte[]>>>> map;
    }

    @Data
    @NoArgsConstructor
    public static class OptionalBufferBoxes {
        @Id
        private String id;
        @ColumnFamily("s")
        private Box<HBaseColumn<Optional<ByteBuffer>>> single;
        @ColumnFamily("l")
        private Box<List<HBaseColumn<Optional<ByteBuffer>>>> list;
        @ColumnFamily("m")
        private Box<Map<Long, HBaseColumn<Optional<ByteBuffer>>>> map;
    }

    @Data
    @NoArgsConstructor
    public static class BareBytesBoxes {
        @Id
        private String id;
        @ColumnFamily("s")
        private Box<HBaseColumn<byte[]>> single;
        @ColumnFamily("l")
        private Box<List<HBaseColumn<byte[]>>> list;
        @ColumnFamily("m")
        private Box<Map<Long, HBaseColumn<byte[]>>> map;
    }

    @Data
    @NoArgsConstructor
    public static class BareBufferBoxes {
        @Id
        private String id;
        @ColumnFamily("s")
        private Box<HBaseColumn<ByteBuffer>> single;
        @ColumnFamily("l")
        private Box<List<HBaseColumn<ByteBuffer>>> list;
        @ColumnFamily("m")
        private Box<Map<Long, HBaseColumn<ByteBuffer>>> map;
    }

    // Other container and wrapper shapes of the legacy cell, and a non-binary control.
    @Data
    @NoArgsConstructor
    public static class OtherBoxes {
        @Id
        private String id;
        @ColumnFamily("n")
        private Box<List<HBaseColumn<u.Nullable<byte[]>>>> nullableList;
        @ColumnFamily("o")
        private Box<HBaseColumn<Optional<Optional<byte[]>>>> nestedSingle;
        @ColumnFamily("t")
        private Box<Set<HBaseColumn<Optional<byte[]>>>> set;
        @ColumnFamily("u")
        private Box<TreeMap<Long, HBaseColumn<u.Optional<byte[]>>>> sortedMap;
        @ColumnFamily("i")
        private Box<List<HBaseColumn<Integer>>> ints;
    }

    private static Cell cell(final String family, final long ts, final byte[] value) {
        return new KeyValue(ROW, Bytes.toBytes(family), Bytes.toBytes(QUALIFIER), ts, value);
    }

    private static Result result(final Cell... cells) {
        final List<Cell> sorted = new ArrayList<>(Arrays.asList(cells));
        sorted.sort(CellComparator.getInstance());
        return Result.create(sorted);
    }

    private static List<Cell> cellsOf(final AnyPut put) {
        final List<Cell> cells = new ArrayList<>();
        put.val().getFamilyCellMap().values().forEach(cells::addAll);
        cells.sort(CellComparator.getInstance());
        return cells;
    }

    // version -> value bytes of the cells of one family
    private static Map<Long, byte[]> cellValues(final List<Cell> cells, final String family) {
        final Map<Long, byte[]> values = new TreeMap<>();

        for (final Cell cell : cells) {
            if (CellUtil.matchingFamily(cell, Bytes.toBytes(family))) {
                assertTrue(CellUtil.matchingQualifier(cell, Bytes.toBytes(QUALIFIER)));
                assertNull(values.put(cell.getTimestamp(), CellUtil.cloneValue(cell)));
            }
        }

        return values;
    }

    // version -> unwrapped value bytes of an HBaseColumn, or of a Collection or Map of them
    @SuppressWarnings("unchecked")
    private static Map<Long, byte[]> versions(final Object versioned, final Function<Object, byte[]> unwrap) {
        final Map<Long, byte[]> values = new TreeMap<>();
        final Collection<HBaseColumn<?>> columns = versioned instanceof HBaseColumn ? List.of((HBaseColumn<?>) versioned)
                : versioned instanceof Map ? ((Map<Long, HBaseColumn<?>>) versioned).values() : (Collection<HBaseColumn<?>>) versioned;

        for (final HBaseColumn<?> column : columns) {
            assertNull(values.put(column.version(), unwrap.apply(column.value())), "duplicate version " + column.version());
        }

        if (versioned instanceof Map) {
            for (final Map.Entry<Long, HBaseColumn<?>> entry : ((Map<Long, HBaseColumn<?>>) versioned).entrySet()) {
                assertEquals(entry.getKey().longValue(), entry.getValue().version());
            }
        }

        return values;
    }

    private static void assertVersions(final Map<Long, byte[]> expected, final Map<Long, byte[]> actual, final String label) {
        assertEquals(expected.keySet(), actual.keySet(), label);

        for (final Map.Entry<Long, byte[]> entry : expected.entrySet()) {
            assertArrayEquals(entry.getValue(), actual.get(entry.getKey()), label + " @" + entry.getKey());
        }
    }

    private static byte[] bytesOf(final Object value) {
        if (value instanceof final Optional<?> optional) {
            return bytesOf(optional.orElseThrow());
        } else if (value instanceof final u.Optional<?> optional) {
            return bytesOf(optional.orElseThrow());
        } else if (value instanceof final u.Nullable<?> nullable) {
            return bytesOf(nullable.orElseThrow());
        } else if (value instanceof final Holder<?> holder) {
            return bytesOf(holder.value());
        } else if (value instanceof final ByteBuffer buffer) {
            final byte[] bytes = new byte[buffer.remaining()];
            buffer.duplicate().get(bytes);
            return bytes;
        }

        return (byte[]) value;
    }

    // like bytesOf, and NO_VALUE for an empty wrapper (an empty Optional, a Holder or Nullable of null), NULL_VALUE for null
    private static byte[] bytesOrMarkerOf(final Object value) {
        return value == null ? NULL_VALUE : HBaseExecutor.isEmptyValueWrapper(value) ? NO_VALUE : bytesOf(value);
    }

    private static Object boxed(final Object entity, final String propName) {
        return ((Box<?>) Beans.getPropValue(entity, propName)).getValue();
    }

    private static Map<Long, byte[]> expectedVersions(final Object... versionAndBytes) {
        final Map<Long, byte[]> expected = new TreeMap<>();

        for (int i = 0; i < versionAndBytes.length; i += 2) {
            expected.put(((Number) versionAndBytes[i]).longValue(), (byte[]) versionAndBytes[i + 1]);
        }

        return expected;
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Reading the one text cell earlier versions wrote for the whole property

    @Test
    void legacyTextCellOfWrappedByteArrayVersionsIsReadAsItsVersions() {
        // What earlier versions wrote: N.stringOf of the whole value of T, at the put's timestamp.
        final List<HBaseColumn<Optional<byte[]>>> legacyList = List.of(HBaseColumn.valueOf(Optional.of(ONE_TWO), 5L),
                HBaseColumn.valueOf(Optional.of(THREE), 3L));
        final Map<Long, HBaseColumn<Optional<byte[]>>> legacyMap = new LinkedHashMap<>();
        legacyMap.put(5L, legacyList.get(0));
        legacyMap.put(3L, legacyList.get(1));

        assertArrayEquals(SINGLE_TEXT, Bytes.toBytes(N.stringOf(legacyList.get(0))));
        assertArrayEquals(LIST_TEXT, Bytes.toBytes(N.stringOf(legacyList)));
        assertArrayEquals(MAP_TEXT, Bytes.toBytes(N.stringOf(legacyMap)));

        final OptionalBytesBoxes optional = HBaseExecutor.toEntity(result(cell("s", 100L, SINGLE_TEXT), cell("l", 100L, LIST_TEXT), cell("m", 100L, MAP_TEXT)),
                OptionalBytesBoxes.class);

        assertEquals("r1", optional.getId());
        assertVersions(expectedVersions(5, ONE_TWO), versions(optional.getSingle().getValue(), HBaseFix20261208Test::bytesOf), "single");
        assertVersions(expectedVersions(5, ONE_TWO, 3, THREE), versions(optional.getList().getValue(), HBaseFix20261208Test::bytesOf), "list");
        assertVersions(expectedVersions(5, ONE_TWO, 3, THREE), versions(optional.getMap().getValue(), HBaseFix20261208Test::bytesOf), "map");
        assertEquals(2, optional.getList().getValue().size());
        assertEquals(2, optional.getMap().getValue().size());

        // The same cells for a Holder value type: the text does not depend on the wrapper.
        final HolderBytesBoxes holder = HBaseExecutor.toEntity(result(cell("s", 100L, SINGLE_TEXT), cell("l", 100L, LIST_TEXT), cell("m", 100L, MAP_TEXT)),
                HolderBytesBoxes.class);

        assertVersions(expectedVersions(5, ONE_TWO), versions(holder.getSingle().getValue(), HBaseFix20261208Test::bytesOf), "holder single");
        assertVersions(expectedVersions(5, ONE_TWO, 3, THREE), versions(holder.getList().getValue(), HBaseFix20261208Test::bytesOf), "holder list");
        assertVersions(expectedVersions(5, ONE_TWO, 3, THREE), versions(holder.getMap().getValue(), HBaseFix20261208Test::bytesOf), "holder map");
        assertTrue(holder.getSingle().getValue().value() instanceof Holder);
    }

    @Test
    void legacyTextCellIsReadForOtherContainersAndWrappers() {
        // A map written from a HashMap (or any map) keeps the order it was rendered in; the entries 5 then 3 are not the
        // order a HashMap or TreeMap of the same entries renders, so the text must be recognized in its own order.
        final OtherBoxes entity = HBaseExecutor.toEntity(result(cell("n", 100L, LIST_TEXT), cell("o", 100L, SINGLE_TEXT), cell("t", 100L, LIST_TEXT),
                cell("u", 100L, MAP_TEXT), cell("i", 100L, Bytes.toBytes("[\"5:7\", \"3:6\"]"))), OtherBoxes.class);

        assertVersions(expectedVersions(5, ONE_TWO, 3, THREE), versions(entity.getNullableList().getValue(), HBaseFix20261208Test::bytesOf), "nullable");
        assertVersions(expectedVersions(5, ONE_TWO), versions(entity.getNestedSingle().getValue(), HBaseFix20261208Test::bytesOf), "nested");
        assertTrue(entity.getNestedSingle().getValue().value().orElseThrow().isPresent());
        assertVersions(expectedVersions(5, ONE_TWO, 3, THREE), versions(entity.getSet().getValue(), HBaseFix20261208Test::bytesOf), "set");
        assertVersions(expectedVersions(5, ONE_TWO, 3, THREE), versions(entity.getSortedMap().getValue(), HBaseFix20261208Test::bytesOf), "sorted map");
        assertTrue(entity.getSortedMap().getValue() instanceof TreeMap);

        // non-binary control: unchanged
        final List<HBaseColumn<Integer>> ints = entity.getInts().getValue();
        assertEquals(2, ints.size());
        assertEquals(Integer.valueOf(7), ints.get(0).value());
        assertEquals(5L, ints.get(0).version());
        assertEquals(Integer.valueOf(6), ints.get(1).value());
        assertEquals(3L, ints.get(1).version());
    }

    @Test
    void legacyTextCellWithAVersionWithoutAValueIsReadInBothSpellings() {
        // What abacus-common renders today for a version holding an empty wrapper, and for one holding null.
        final List<HBaseColumn<Optional<byte[]>>> withEmpty = List.of(HBaseColumn.valueOf(Optional.of(ONE_TWO), 5L),
                HBaseColumn.valueOf(Optional.<byte[]> empty(), 3L));
        final Map<Long, HBaseColumn<Optional<byte[]>>> mapWithEmpty = new LinkedHashMap<>();
        mapWithEmpty.put(5L, withEmpty.get(0));
        mapWithEmpty.put(3L, withEmpty.get(1));

        assertArrayEquals(SINGLE_MARKER_EMPTY, Bytes.toBytes(N.stringOf(withEmpty.get(1))));
        assertArrayEquals(SINGLE_MARKER_EMPTY, Bytes.toBytes(N.stringOf(HBaseColumn.valueOf(Holder.of(null), 3L))));
        assertArrayEquals(SINGLE_MARKER_EMPTY, Bytes.toBytes(N.stringOf(HBaseColumn.valueOf(u.Nullable.of(null), 3L))));
        assertArrayEquals(SINGLE_MARKER_NULL, Bytes.toBytes(N.stringOf(HBaseColumn.valueOf(null, 3L))));
        assertArrayEquals(LIST_MARKER, Bytes.toBytes(N.stringOf(withEmpty)));
        assertArrayEquals(MAP_MARKER, Bytes.toBytes(N.stringOf(mapWithEmpty)));

        for (final Class<?> entityClass : List.of(OptionalBytesBoxes.class, HolderBytesBoxes.class, NullableBytesBoxes.class)) {
            final String label = entityClass.getSimpleName();

            // "3:null" is what abacus-common up to 7.8.7 rendered for an empty wrapper AND for a null value: it reads as an
            // empty wrapper, and the other versions of the cell are read too.
            final Object old = HBaseExecutor.toEntity(result(cell("s", 100L, SINGLE_OLD_NULL), cell("l", 100L, LIST_OLD_NULL), cell("m", 100L, MAP_OLD_NULL)),
                    entityClass);

            assertVersions(expectedVersions(3, NO_VALUE), versions(boxed(old, "single"), HBaseFix20261208Test::bytesOrMarkerOf), "old single " + label);
            assertVersions(expectedVersions(5, ONE_TWO, 3, NO_VALUE), versions(boxed(old, "list"), HBaseFix20261208Test::bytesOrMarkerOf), "old list " + label);
            assertVersions(expectedVersions(5, ONE_TWO, 3, NO_VALUE), versions(boxed(old, "map"), HBaseFix20261208Test::bytesOrMarkerOf), "old map " + label);

            // The marker later versions render reads the same, ...
            final Object marker = HBaseExecutor
                    .toEntity(result(cell("s", 100L, SINGLE_MARKER_EMPTY), cell("l", 100L, LIST_MARKER), cell("m", 100L, MAP_MARKER)), entityClass);

            assertVersions(expectedVersions(3, NO_VALUE), versions(boxed(marker, "single"), HBaseFix20261208Test::bytesOrMarkerOf), "marker single " + label);
            assertVersions(expectedVersions(5, ONE_TWO, 3, NO_VALUE), versions(boxed(marker, "list"), HBaseFix20261208Test::bytesOrMarkerOf),
                    "marker list " + label);
            assertVersions(expectedVersions(5, ONE_TWO, 3, NO_VALUE), versions(boxed(marker, "map"), HBaseFix20261208Test::bytesOrMarkerOf),
                    "marker map " + label);

            // ... and its null-value form as a version holding null.
            final Object nullValue = HBaseExecutor.toEntity(result(cell("s", 100L, SINGLE_MARKER_NULL), cell("l", 100L, LIST_MARKER_NULL)), entityClass);

            assertVersions(expectedVersions(3, NULL_VALUE), versions(boxed(nullValue, "single"), HBaseFix20261208Test::bytesOrMarkerOf),
                    "null single " + label);
            assertVersions(expectedVersions(5, ONE_TWO, 3, NULL_VALUE), versions(boxed(nullValue, "list"), HBaseFix20261208Test::bytesOrMarkerOf),
                    "null list " + label);
        }

        // typed as declared: no value of another class in the wrapper's place
        final HolderBytesBoxes holder = HBaseExecutor.toEntity(result(cell("l", 100L, LIST_OLD_NULL)), HolderBytesBoxes.class);

        for (final HBaseColumn<Holder<byte[]>> column : holder.getList().getValue()) {
            final Holder<byte[]> value = column.value();
            assertEquals(column.version() == 5L, value.value() != null);
        }

        final OptionalBytesBoxes optional = HBaseExecutor.toEntity(result(cell("l", 100L, LIST_OLD_NULL)), OptionalBytesBoxes.class);

        for (final HBaseColumn<Optional<byte[]>> column : optional.getList().getValue()) {
            final Optional<byte[]> value = column.value();
            assertEquals(column.version() == 5L, value.isPresent());
        }
    }

    @Test
    void legacyTextCellAndCurrentCellsOfTheSameColumnAreMerged() {
        // An entity written by an earlier version (one text cell at the put's timestamp) and updated by this one (one cell
        // per version, here the escaped empty array and an ordinary one).
        final OptionalBytesBoxes entity = HBaseExecutor.toEntity(
                result(cell("l", 100L, LIST_TEXT), cell("l", 300L, ORDINARY), cell("l", 200L, BRACKETS), cell("m", 300L, ORDINARY), cell("m", 100L, MAP_TEXT)),
                OptionalBytesBoxes.class);

        assertVersions(expectedVersions(300, ORDINARY, 200, EMPTY, 5, ONE_TWO, 3, THREE), versions(entity.getList().getValue(), HBaseFix20261208Test::bytesOf),
                "list");
        assertVersions(expectedVersions(300, ORDINARY, 5, ONE_TWO, 3, THREE), versions(entity.getMap().getValue(), HBaseFix20261208Test::bytesOf), "map");
    }

    @Test
    void onlyExactLegacyTextIsReadAsVersions() {
        // Text the parsers would accept but no earlier version wrote, canonical byte[] text and the legacy text of another
        // form are each ONE version holding the cell's bytes (decoded once if they are canonical byte[] text).
        for (final byte[] value : MATRIX_VALUES) {
            final String label = Bytes.toStringBinary(value);
            final boolean canonical = HBaseExecutor.isLegacyByteArrayText(value);
            final byte[] expected = canonical ? HBaseExecutor.parseLegacyByteArrayText(value) : value;
            final OptionalBytesBoxes entity = HBaseExecutor.toEntity(result(cell("s", 100L, value), cell("l", 100L, value), cell("m", 100L, value)),
                    OptionalBytesBoxes.class);

            if (value.length == 0) {
                // an empty cell is an empty wrapper, as for every wrapper-of-byte[] cell
                assertTrue(entity.getSingle().getValue().value().isEmpty(), label);
                assertTrue(entity.getList().getValue().get(0).value().isEmpty(), label);
                assertTrue(entity.getMap().getValue().get(100L).value().isEmpty(), label);
                continue;
            }

            if (!isAnyOf(value, SINGLE_LEGACY)) {
                assertVersions(expectedVersions(100, expected), versions(entity.getSingle().getValue(), HBaseFix20261208Test::bytesOf), "single " + label);
            }

            if (Arrays.equals(value, LIST_TEXT_NULL)) {
                assertTrue(entity.getList().getValue().isEmpty(), label); // a legacy collection holding one null: no version
            } else if (!isAnyOf(value, LIST_LEGACY)) {
                assertVersions(expectedVersions(100, expected), versions(entity.getList().getValue(), HBaseFix20261208Test::bytesOf), "list " + label);
            }

            if (Arrays.equals(value, MAP_TEXT_EMPTY)) {
                assertTrue(entity.getMap().getValue().isEmpty(), label); // a legacy empty map
            } else if (!isAnyOf(value, MAP_LEGACY)) {
                assertVersions(expectedVersions(100, expected), versions(entity.getMap().getValue(), HBaseFix20261208Test::bytesOf), "map " + label);
            }
        }

        final OptionalBytesBoxes negative = HBaseExecutor.toEntity(result(cell("s", 100L, SINGLE_TEXT_NEGATIVE_EMPTY)), OptionalBytesBoxes.class);
        assertVersions(expectedVersions(-7, EMPTY), versions(negative.getSingle().getValue(), HBaseFix20261208Test::bytesOf), "negative version");
    }

    @Test
    void binaryCellsShapedLikeLegacyTextAreOneVersionOfTheirBytes() {
        // not UTF-8, a version that is no long, deeply nested JSON, a large binary value shaped like an array or an object
        final byte[] largeArray = new byte[1 << 20];
        Arrays.fill(largeArray, (byte) 0x80);
        largeArray[0] = '[';
        largeArray[largeArray.length - 1] = ']';

        final byte[] largeObject = largeArray.clone();
        largeObject[0] = '{';
        largeObject[largeObject.length - 1] = '}';

        // large values that are text, and legacy text up to their last item
        final String items = "\"5:[1, 2]\", ".repeat((1 << 20) / 12);
        final byte[] nearLegacyList = Bytes.toBytes("[" + items + "\"x\"]");
        final byte[] nearLegacyMap = Bytes.toBytes("{" + "\"5\": \"5:[1, 2]\", ".repeat((1 << 20) / 17) + "\"5\": 1}");
        final byte[] largeSingle = Bytes.toBytes("5:" + "a".repeat(1 << 20));
        final byte[] largeNestedSingle = Bytes.toBytes("5:" + "[".repeat(1 << 19) + "]".repeat(1 << 19));
        final byte[] largeJsonStrings = Bytes.toBytes("[" + "\"abcdefgh\", ".repeat((1 << 20) / 12) + "\"x\"]");

        final List<byte[]> values = List.of(new byte[] { '5', ':', (byte) 0xFF }, Bytes.toBytes("99999999999999999999:[1]"),
                Bytes.toBytes("9223372036854775808:[1]"), Bytes.toBytes("-:[1]"), Bytes.toBytes("5:[1, 2] "), Bytes.toBytes("5:[1, 200]"),
                Bytes.toBytes("[".repeat(5000) + "]".repeat(5000)), Bytes.toBytes("{\"a\":".repeat(5000) + "1" + "}".repeat(5000)),
                Bytes.toBytes("[\"5:[1, 2]\", \"x\"]"), Bytes.toBytes("{\"5\": \"6:[1, 2]\"} "), Bytes.toBytes("[\"5:[1, 2]\", [\"3:[3]\"]]"),
                Bytes.toBytes("[\"5:[1, 2]é\"]"), Bytes.toBytes("{\"é\": \"5:[1, 2]\"}"), Bytes.toBytes("[\"5:[1, 2]\", \t\"3:[3]\"]"), largeArray, largeObject,
                nearLegacyList, nearLegacyMap, largeSingle, largeNestedSingle, largeJsonStrings);

        for (final byte[] value : values) {
            final String label = Bytes.toStringBinary(value, 0, Math.min(value.length, 40));
            final OptionalBytesBoxes entity = HBaseExecutor.toEntity(result(cell("s", 100L, value), cell("l", 100L, value), cell("m", 100L, value)),
                    OptionalBytesBoxes.class);

            assertVersions(expectedVersions(100, value), versions(entity.getSingle().getValue(), HBaseFix20261208Test::bytesOf), "single " + label);
            assertVersions(expectedVersions(100, value), versions(entity.getList().getValue(), HBaseFix20261208Test::bytesOf), "list " + label);
            assertVersions(expectedVersions(100, value), versions(entity.getMap().getValue(), HBaseFix20261208Test::bytesOf), "map " + label);

            // and the writer stores each of them as it is
            final OptionalBytesBoxes written = new OptionalBytesBoxes();
            written.setId("r1");
            written.setSingle(Box.of(HBaseColumn.valueOf(Optional.of(value), 7L)));
            written.setList(Box.of(List.of(HBaseColumn.valueOf(Optional.of(value), 8L))));
            written.setMap(Box.of(Map.of(9L, HBaseColumn.valueOf(Optional.of(value), 9L))));

            final List<Cell> cells = cellsOf(AnyPut.create(written));

            assertArrayEquals(value, cellValues(cells, "s").get(7L), "single cell " + label);
            assertArrayEquals(value, cellValues(cells, "l").get(8L), "list cell " + label);
            assertArrayEquals(value, cellValues(cells, "m").get(9L), "map cell " + label);
        }

        // A large legacy cell is read as its distinct versions even when one appears many times.
        final byte[] largeLegacyList = Bytes.toBytes("[" + items + "\"3:[3]\"]");
        final OptionalBytesBoxes legacy = HBaseExecutor.toEntity(result(cell("l", 100L, largeLegacyList)), OptionalBytesBoxes.class);

        // The repeated wrapped arrays have different identities but identical stored bytes.
        assertEquals(2, legacy.getList().getValue().size());
        assertEquals(5L, legacy.getList().getValue().getFirst().version());
        assertEquals(3L, legacy.getList().getValue().getLast().version());
        assertArrayEquals(new byte[] { 3 }, legacy.getList().getValue().getLast().value().orElseThrow());
        assertArrayEquals(ONE_TWO, legacy.getList().getValue().get(0).value().orElseThrow());
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Round trip of what this version writes

    // Writes `value` as the single version (7) and every matrix value as its own version (1..n) of the list and map forms,
    // reads the cells back and compares; returns the written cells.
    private static <E> List<Cell> roundTrip(final Class<E> entityClass, final Function<byte[], Object> wrap, final byte[] value) {
        final E entity = N.newInstance(entityClass);
        final List<HBaseColumn<Object>> list = new ArrayList<>();
        final Map<Long, HBaseColumn<Object>> map = new LinkedHashMap<>();
        final Map<Long, byte[]> expected = new TreeMap<>();

        for (int i = 0; i < MATRIX_VALUES.size(); i++) {
            final long version = i + 1L;
            list.add(HBaseColumn.valueOf(wrap.apply(MATRIX_VALUES.get(i).clone()), version));
            map.put(version, HBaseColumn.valueOf(wrap.apply(MATRIX_VALUES.get(i).clone()), version));
            expected.put(version, MATRIX_VALUES.get(i));
        }

        Beans.setPropValue(entity, "id", "r1");
        Beans.setPropValue(entity, "single", Box.of(HBaseColumn.valueOf(wrap.apply(value.clone()), 7L)));
        Beans.setPropValue(entity, "list", Box.of(list));
        Beans.setPropValue(entity, "map", Box.of(map));

        final List<Cell> cells = cellsOf(AnyPut.create(entity));
        final String label = entityClass.getSimpleName() + " " + Bytes.toStringBinary(value);

        assertEquals(1 + 2 * MATRIX_VALUES.size(), cells.size(), label);

        final E read = HBaseExecutor.toEntity(Result.create(cells), entityClass);

        assertVersions(expectedVersions(7, value), versions(((Box<?>) Beans.getPropValue(read, "single")).getValue(), HBaseFix20261208Test::bytesOf),
                "single " + label);
        assertVersions(expected, versions(((Box<?>) Beans.getPropValue(read, "list")).getValue(), HBaseFix20261208Test::bytesOf), "list " + label);
        assertVersions(expected, versions(((Box<?>) Beans.getPropValue(read, "map")).getValue(), HBaseFix20261208Test::bytesOf), "map " + label);

        return cells;
    }

    private static byte[] escaped(final byte[] value) {
        return Bytes.toBytes(N.stringOf(value));
    }

    private static boolean isAnyOf(final byte[] value, final byte[]... candidates) {
        for (final byte[] candidate : candidates) {
            if (Arrays.equals(value, candidate)) {
                return true;
            }
        }

        return false;
    }

    // A wrapper of byte[]: every array round-trips, and exactly the arrays the reader would take for something else are
    // stored escaped (the empty array, canonical byte[] text, and the legacy text of the property's own form).
    private static <E> void assertWrappedByteArrayRoundTrip(final Class<E> entityClass, final Function<byte[], Object> wrap) {
        for (final byte[] value : MATRIX_VALUES) {
            final List<Cell> cells = roundTrip(entityClass, wrap, value);
            final String label = entityClass.getSimpleName() + " " + Bytes.toStringBinary(value);
            final boolean alwaysEscaped = isAnyOf(value, EMPTY, BRACKETS, TEXT_1_2);

            assertArrayEquals(alwaysEscaped || isAnyOf(value, SINGLE_LEGACY) ? escaped(value) : value, cellValues(cells, "s").get(7L), "single cell " + label);

            final Map<Long, byte[]> listCells = cellValues(cells, "l");
            final Map<Long, byte[]> mapCells = cellValues(cells, "m");

            for (int i = 0; i < MATRIX_VALUES.size(); i++) {
                final byte[] v = MATRIX_VALUES.get(i);
                final boolean always = isAnyOf(v, EMPTY, BRACKETS, TEXT_1_2);
                final String vLabel = entityClass.getSimpleName() + " " + Bytes.toStringBinary(v);

                assertArrayEquals(always || isAnyOf(v, LIST_LEGACY) ? escaped(v) : v, listCells.get(i + 1L), "list cell " + vLabel);
                assertArrayEquals(always || isAnyOf(v, MAP_LEGACY) ? escaped(v) : v, mapCells.get(i + 1L), "map cell " + vLabel);
            }
        }
    }

    // A value type without an escaped form: every cell is the raw bytes, and reads back as them.
    private static <E> void assertRawRoundTrip(final Class<E> entityClass, final Function<byte[], Object> wrap) {
        for (final byte[] value : MATRIX_VALUES) {
            final List<Cell> cells = roundTrip(entityClass, wrap, value);
            final String label = entityClass.getSimpleName() + " " + Bytes.toStringBinary(value);

            assertArrayEquals(value, cellValues(cells, "s").get(7L), "single cell " + label);

            for (int i = 0; i < MATRIX_VALUES.size(); i++) {
                assertArrayEquals(MATRIX_VALUES.get(i), cellValues(cells, "l").get(i + 1L), "list cell " + label);
                assertArrayEquals(MATRIX_VALUES.get(i), cellValues(cells, "m").get(i + 1L), "map cell " + label);
            }
        }
    }

    @Test
    void wrappedByteArrayVersionsRoundTripAndLegacyTextIsEscaped() {
        assertWrappedByteArrayRoundTrip(OptionalBytesBoxes.class, Optional::of);
        assertWrappedByteArrayRoundTrip(HolderBytesBoxes.class, Holder::of);
        assertWrappedByteArrayRoundTrip(NullableBytesBoxes.class, u.Nullable::of);
    }

    @Test
    void valueTypesWithoutEscapeRoundTripRaw() {
        assertRawRoundTrip(OptionalBufferBoxes.class, bytes -> Optional.of(ByteBuffer.wrap(bytes)));
        assertRawRoundTrip(BareBytesBoxes.class, bytes -> bytes);
        assertRawRoundTrip(BareBufferBoxes.class, ByteBuffer::wrap);
    }

    @Test
    void legacyTextCellOfAValueTypeWithoutEscapeIsOneVersionOfItsBytes() {
        // The documented limit: such a cell cannot be told from the same bytes stored as a value.
        final BareBytesBoxes bare = HBaseExecutor.toEntity(result(cell("s", 100L, SINGLE_TEXT), cell("l", 100L, LIST_TEXT), cell("m", 100L, MAP_TEXT)),
                BareBytesBoxes.class);

        assertVersions(expectedVersions(100, SINGLE_TEXT), versions(bare.getSingle().getValue(), HBaseFix20261208Test::bytesOf), "single");
        assertVersions(expectedVersions(100, LIST_TEXT), versions(bare.getList().getValue(), HBaseFix20261208Test::bytesOf), "list");
        assertVersions(expectedVersions(100, MAP_TEXT), versions(bare.getMap().getValue(), HBaseFix20261208Test::bytesOf), "map");

        final OptionalBufferBoxes buffer = HBaseExecutor.toEntity(result(cell("s", 100L, SINGLE_TEXT), cell("l", 100L, LIST_TEXT)), OptionalBufferBoxes.class);

        assertVersions(expectedVersions(100, SINGLE_TEXT), versions(buffer.getSingle().getValue(), HBaseFix20261208Test::bytesOf), "single");
        assertVersions(expectedVersions(100, LIST_TEXT), versions(buffer.getList().getValue(), HBaseFix20261208Test::bytesOf), "list");
    }

    @Test
    void emptyCellOfAWrappedByteBufferIsAPresentEmptyBuffer() {
        // unlike a wrapper of byte[], whose empty cell is an empty wrapper
        final OptionalBufferBoxes buffer = HBaseExecutor.toEntity(result(cell("s", 100L, EMPTY)), OptionalBufferBoxes.class);
        assertEquals(0, buffer.getSingle().getValue().value().orElseThrow().remaining());

        final OptionalBytesBoxes bytes = HBaseExecutor.toEntity(result(cell("s", 100L, EMPTY)), OptionalBytesBoxes.class);
        assertTrue(bytes.getSingle().getValue().value().isEmpty());
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // A record with a helper getter

    public record Label(String name, int age) {
        public String getDisplay() {
            return name + ":" + age;
        }
    }

    @Data
    @NoArgsConstructor
    public static class LabelOwner {
        @Id
        private String id;
        private Label label;
    }

    // abacus-common 8.3.5 builds a record through its canonical constructor and leaves a helper getter's value out (8.3.4
    // failed with UnsupportedOperationException "No all arguments constructor found"): the record is a readable target, and
    // the cell AnyPut.create writes for the helper is ignored on read.
    @Test
    void recordWithAHelperGetterIsReadAndTheHelperCellIsIgnored() {
        final Label topLevel = HBaseExecutor.toEntity(Result.create(List.of(new KeyValue(ROW, Bytes.toBytes("age"), Bytes.toBytes(""), 1L, Bytes.toBytes("3")),
                new KeyValue(ROW, Bytes.toBytes("display"), Bytes.toBytes(""), 1L, Bytes.toBytes("stale")),
                new KeyValue(ROW, Bytes.toBytes("name"), Bytes.toBytes(""), 1L, Bytes.toBytes("n")))), Label.class);

        assertEquals(new Label("n", 3), topLevel);

        final LabelOwner owner = new LabelOwner();
        owner.setId("r1");
        owner.setLabel(new Label("n", 3));

        final AnyPut put = AnyPut.create(owner);

        assertTrue(put.has("label", "display", "n:3")); // the helper's value is written
        assertEquals(owner, HBaseExecutor.toEntity(Result.create(cellsOf(put)), LabelOwner.class));
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Fragments and other values that are not whole cells

    private static byte[] queuedValue(final AnyMutation<?> mutation, final String family, final String qualifier) {
        final List<Cell> cells = mutation.get(family, qualifier);
        assertEquals(1, cells.size());
        return CellUtil.cloneValue(cells.get(0));
    }

    @Test
    void appendOfAWrappedByteArrayAppendsItsRawBytes() {
        for (final byte[] value : MATRIX_VALUES) {
            final String label = Bytes.toStringBinary(value);

            for (final Object wrapped : new Object[] { Optional.of(value.clone()), u.Optional.of(value.clone()), u.Nullable.of(value.clone()),
                    Holder.of(value.clone()), Optional.of(Holder.of(value.clone())), Optional.of(ByteBuffer.wrap(value.clone())), value.clone(),
                    ByteBuffer.wrap(value.clone()) }) {
                final AnyAppend append = AnyAppend.of("r1").addColumn("f", "q", wrapped);

                assertArrayEquals(value, queuedValue(append, "f", "q"), label + " " + wrapped.getClass().getSimpleName());
                assertTrue(append.has("f", "q", wrapped), label);
                assertTrue(append.has("f", "q", value), label);
                assertTrue(append.has("f", "q", Optional.of(value.clone())), label);
                assertTrue(append.has("f", "q", append.get("f", "q").get(0).getTimestamp(), Holder.of(value.clone())), label);
            }
        }

        // An empty wrapper is queued like null: an empty fragment.
        assertEquals(0, queuedValue(AnyAppend.of("r1").addColumn("f", "q", Optional.empty()), "f", "q").length);
        assertEquals(0, queuedValue(AnyAppend.of("r1").addColumn("f", "q", (Object) null), "f", "q").length);
        // Other values keep their text form.
        assertArrayEquals(Bytes.toBytes("12345"), queuedValue(AnyAppend.of("r1").addColumn("f", "q", 12345), "f", "q"));
        assertArrayEquals(Bytes.toBytes("v;"), queuedValue(AnyAppend.of("r1").addColumn("f", "q", Optional.of("v;")), "f", "q"));
    }

    @Test
    void hasComparesAWrappedByteArrayAsThisMutationQueuesIt() {
        // An increment queues 8-byte amounts: these eight bytes are canonical byte[] text.
        final byte[] amountBytes = Bytes.toBytes("[11, 22]");
        final long amount = Bytes.toLong(amountBytes);
        final AnyIncrement increment = AnyIncrement.of("r1").addColumn("f", "q", amount);

        assertTrue(increment.has("f", "q", amountBytes));
        assertTrue(increment.has("f", "q", Optional.of(amountBytes.clone())));
        assertFalse(increment.has("f", "q", Optional.of(Bytes.toBytes(amount + 1))));

        // A delete marker has no value.
        final AnyDelete delete = AnyDelete.of("r1").addColumn("f", "q");

        assertTrue(delete.has("f", "q", EMPTY));
        assertTrue(delete.has("f", "q", Optional.of(new byte[0])));
        assertFalse(delete.has("f", "q", Optional.of(BRACKETS.clone())));

        // A put queues whole cells: has(...) keeps looking for the cell form addColumn stores.
        final AnyPut put = AnyPut.of("r1").addColumn("f", "empty", Optional.of(new byte[0])).addColumn("f", "text", Holder.of(TEXT_1_2.clone()));

        assertArrayEquals(BRACKETS, queuedValue(put, "f", "empty"));
        assertArrayEquals(escaped(TEXT_1_2), queuedValue(put, "f", "text"));
        assertTrue(put.has("f", "empty", Optional.of(new byte[0])));
        assertTrue(put.has("f", "text", Optional.of(TEXT_1_2.clone())));
        assertFalse(put.has("f", "empty", EMPTY));
        assertFalse(put.has("f", "text", TEXT_1_2));
    }
}
