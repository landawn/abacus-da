/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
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
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.parser.ParserUtil.PropInfo;
import com.landawn.abacus.util.Beans;
import com.landawn.abacus.util.HBaseColumn;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.u;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Unit tests for legacy single-cell text versioned properties, wrapped {@code byte[]} versioned
 * escaping, non-Long legacy versioned map keys, and nested-empty-wrapper write/read rules.
 */
public class HBaseLegacyVersionedMappingTest extends TestBase {

    private static final byte[] ROW = Bytes.toBytes("r1");
    private static final String QUALIFIER = "value";

    private static final byte[] EMPTY = {};
    private static final byte[] ONE_TWO = { 1, 2 };
    private static final byte[] THREE = { 3 };
    private static final byte[] ORDINARY = { (byte) 0xFE, 0x00, 0x41 };
    private static final byte[] BRACKETS = Bytes.toBytes("[]");
    private static final byte[] TEXT_1_2 = Bytes.toBytes("[1, 2]");

    private static final byte[] SINGLE_TEXT = Bytes.toBytes("5:[1, 2]");
    private static final byte[] SINGLE_TEXT_NEGATIVE_EMPTY = Bytes.toBytes("-7:[]");
    private static final byte[] LIST_TEXT = Bytes.toBytes("[\"5:[1, 2]\", \"3:[3]\"]");
    private static final byte[] LIST_TEXT_NULL = Bytes.toBytes("[null]");
    private static final byte[] MAP_TEXT = Bytes.toBytes("{\"5\": \"5:[1, 2]\", \"3\": \"3:[3]\"}");
    private static final byte[] MAP_TEXT_EMPTY = Bytes.toBytes("{}");
    private static final byte[] SINGLE_OLD_NULL = Bytes.toBytes("3:null");
    private static final byte[] LIST_OLD_NULL = Bytes.toBytes("[\"5:[1, 2]\", \"3:null\"]");
    private static final byte[] MAP_OLD_NULL = Bytes.toBytes("{\"5\": \"5:[1, 2]\", \"3\": \"3:null\"}");

    private static final String MARKER = "\\~abacus-hbase-column:v1~";
    private static final String MARKER_IN_JSON = "\\\\~abacus-hbase-column:v1~";
    private static final byte[] SINGLE_MARKER_EMPTY = Bytes.toBytes("3:" + MARKER + "R");
    private static final byte[] SINGLE_MARKER_NULL = Bytes.toBytes("3:" + MARKER + "N");
    private static final byte[] LIST_MARKER = Bytes.toBytes("[\"5:[1, 2]\", \"3:" + MARKER_IN_JSON + "R\"]");
    private static final byte[] LIST_MARKER_NULL = Bytes.toBytes("[\"5:[1, 2]\", \"3:" + MARKER_IN_JSON + "N\"]");
    private static final byte[] MAP_MARKER = Bytes.toBytes("{\"5\": \"5:[1, 2]\", \"3\": \"3:" + MARKER_IN_JSON + "R\"}");
    private static final byte[] LENIENT_SINGLE = Bytes.toBytes("12:34");
    private static final byte[] LENIENT_SINGLE_2 = Bytes.toBytes("5:[1,2]");
    private static final byte[] LENIENT_LIST = Bytes.toBytes("[\"5:[1, 2]\",\"3:[3]\"]");

    private static final byte[][] SINGLE_LEGACY = { SINGLE_TEXT, SINGLE_TEXT_NEGATIVE_EMPTY, SINGLE_OLD_NULL, SINGLE_MARKER_EMPTY, SINGLE_MARKER_NULL };
    private static final byte[][] LIST_LEGACY = { LIST_TEXT, LIST_TEXT_NULL, LIST_OLD_NULL, LIST_MARKER, LIST_MARKER_NULL };
    private static final byte[][] MAP_LEGACY = { MAP_TEXT, MAP_TEXT_EMPTY, MAP_OLD_NULL, MAP_MARKER };

    private static final List<byte[]> MATRIX_VALUES = List.of(EMPTY, ONE_TWO, ORDINARY, BRACKETS, TEXT_1_2, SINGLE_TEXT, SINGLE_TEXT_NEGATIVE_EMPTY, LIST_TEXT,
            LIST_TEXT_NULL, MAP_TEXT, MAP_TEXT_EMPTY, SINGLE_OLD_NULL, LIST_OLD_NULL, MAP_OLD_NULL, SINGLE_MARKER_EMPTY, SINGLE_MARKER_NULL, LIST_MARKER,
            LIST_MARKER_NULL, MAP_MARKER, LENIENT_SINGLE, LENIENT_SINGLE_2, LENIENT_LIST, new byte[] { '[' }, new byte[] { '5', ':' }, Bytes.toBytes("null"),
            Bytes.toBytes("3:nul"), Bytes.toBytes("3:null "), Bytes.toBytes("03:null"), Bytes.toBytes("[\"3:null\", ]"), Bytes.toBytes("{\"3\":\"3:null\"}"),
            Bytes.toBytes("[\"3:" + MARKER + "R\"]"), Bytes.toBytes("3:" + MARKER + "X"));

    private static final byte[] NO_VALUE = Bytes.toBytes("<empty wrapper>");
    private static final byte[] NULL_VALUE = Bytes.toBytes("<null value>");
    private static final String OLD_NULL = "null";
    private static final String MARKER_EMPTY = "\\\\~abacus-hbase-column:v1~R";

    private static final List<String> SKIPPED_EMPTY_WRAPPERS = List.of("optOptString", "optHolderString", "nullableOptString", "holderOptString",
            "uoptNullableString", "optOptOptString", "optOptBuffer", "optOptOptBytesMiddle", "object", "optObject");

    // --- Legacy text version expansion vs String/Object preservation ---

    @Test
    void legacyTextCellPreservedForStringAndObjectAndExpandedForTypedValues() {
        final String text = "[\"321:v\", \"300:n\"]";
        final Result strResult = Result.create(List.of(new KeyValue(ROW, Bytes.toBytes("value"), new byte[0], 900, Bytes.toBytes(text))));

        final VersionedString<?> strings = HBaseExecutor.toEntity(strResult, VersionedString.class);
        assertEquals(1, strings.getValue().size());
        assertEquals(900L, strings.getValue().get(0).version());
        assertEquals(text, strings.getValue().get(0).value());

        final VersionedObject<?> objects = HBaseExecutor.toEntity(strResult, VersionedObject.class);
        assertEquals(1, objects.getValue().size());
        assertEquals(900L, objects.getValue().get(0).version());
        assertEquals(text, objects.getValue().get(0).value());

        final Result longResult = Result.create(List.of(new KeyValue(ROW, Bytes.toBytes("value"), new byte[0], 900, Bytes.toBytes("[\"321:12\", \"300:7\"]"))));
        final VersionedLong<?> decoded = HBaseExecutor.toEntity(longResult, VersionedLong.class);
        assertEquals(List.of(HBaseColumn.valueOf(12L, 321), HBaseColumn.valueOf(7L, 300)), decoded.getValue());
    }

    @Test
    void legacyGenericNestedVersionedBoxReadsMergesRoundTripsAndRejectsInvalidText() {
        final Map<Long, HBaseColumn<Integer>> vMap = new LinkedHashMap<>();
        vMap.put(5L, HBaseColumn.valueOf(7, 5L));
        vMap.put(3L, HBaseColumn.valueOf(6, 3L));

        final Result legacyRow = result(textCell("byVersion", "value", 100, N.stringOf(vMap)), textCell("byVersion", "label", 100, "M"),
                textCell("versions", "value", 100, N.stringOf(new ArrayList<>(vMap.values()))),
                textCell("single", "value", 100, N.stringOf(HBaseColumn.valueOf(7, 5L))),
                textCell("text", "value", 100, N.stringOf(HBaseColumn.valueOf("t", 5L))));
        final VersionedBoxEntity read = HBaseExecutor.toEntity(legacyRow, VersionedBoxEntity.class);
        assertAll(() -> assertEquals(Map.of(5L, HBaseColumn.valueOf(7, 5L), 3L, HBaseColumn.valueOf(6, 3L)), read.getByVersion().getValue()),
                () -> assertEquals("M", read.getByVersion().getLabel()),
                () -> assertEquals(List.of(HBaseColumn.valueOf(7, 5L), HBaseColumn.valueOf(6, 3L)), read.getVersions().getValue()),
                () -> assertEquals(HBaseColumn.valueOf(7, 5L), read.getSingle().getValue()),
                () -> assertEquals(HBaseColumn.valueOf("5:t", 100L), read.getText().getValue()));

        final Result mixedRow = result(textCell("byVersion", "value", 100, N.stringOf(vMap)), textCell("byVersion", "value", 9, "8"),
                textCell("versions", "value", 9, "8"), textCell("versions", "value", 100, N.stringOf(new ArrayList<>(vMap.values()))));
        final VersionedBoxEntity mixed = HBaseExecutor.toEntity(mixedRow, VersionedBoxEntity.class);
        assertAll(
                () -> assertEquals(Map.of(9L, HBaseColumn.valueOf(8, 9L), 5L, HBaseColumn.valueOf(7, 5L), 3L, HBaseColumn.valueOf(6, 3L)),
                        mixed.getByVersion().getValue()),
                () -> assertEquals(List.of(HBaseColumn.valueOf(8, 9L), HBaseColumn.valueOf(7, 5L), HBaseColumn.valueOf(6, 3L)),
                        mixed.getVersions().getValue()));

        final VersionedBoxEntity source = new VersionedBoxEntity();
        source.setId("r3");
        source.setByVersion(new LabeledBox<>(vMap, "M"));
        source.setVersions(new LabeledBox<>(new ArrayList<>(vMap.values()), null));
        source.setSingle(new LabeledBox<>(HBaseColumn.valueOf(7, 5L), null));
        final VersionedBoxEntity rt = HBaseExecutor.toEntity(Result.create(cellsOf(AnyPut.create(source))), VersionedBoxEntity.class);
        final NumberFormatException nfe = assertThrows(NumberFormatException.class,
                () -> HBaseExecutor.toEntity(result(textCell("single", "value", 1, "abc")), VersionedBoxEntity.class));
        assertAll(() -> assertEquals(Map.of(5L, HBaseColumn.valueOf(7, 5L), 3L, HBaseColumn.valueOf(6, 3L)), rt.getByVersion().getValue()),
                () -> assertEquals("M", rt.getByVersion().getLabel()),
                () -> assertEquals(List.of(HBaseColumn.valueOf(7, 5L), HBaseColumn.valueOf(6, 3L)), rt.getVersions().getValue()),
                () -> assertEquals(HBaseColumn.valueOf(7, 5L), rt.getSingle().getValue()), () -> assertEquals(1, nfe.getSuppressed().length));

        final Result emptyLegacyWithOlder = result(textCell("cf", "historyList", 200L, "[]"), textCell("cf", "historyList", 100L, "42"),
                textCell("cf", "historyMap", 200L, "{}"), textCell("cf", "historyMap", 100L, "99"));
        final EmptyLegacyGuardEntity guard = HBaseExecutor.toEntity(emptyLegacyWithOlder, EmptyLegacyGuardEntity.class);
        assertEquals("r1", guard.getId());
        assertEquals(List.of(HBaseColumn.valueOf(42, 100L)), guard.getNested().getHistoryList());
        assertEquals(Map.of(100L, HBaseColumn.valueOf(99, 100L)), guard.getNested().getHistoryMap());
    }

    // --- Legacy text cells of wrapped byte[] versioned properties ---

    @Test
    void legacyTextCellOfWrappedByteArrayVersionsReadAcrossContainersAndWrappers() {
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
        assertVersions(expectedVersions(5, ONE_TWO), versions(optional.getSingle().getValue(), HBaseLegacyVersionedMappingTest::bytesOf), "single");
        assertVersions(expectedVersions(5, ONE_TWO, 3, THREE), versions(optional.getList().getValue(), HBaseLegacyVersionedMappingTest::bytesOf), "list");
        assertVersions(expectedVersions(5, ONE_TWO, 3, THREE), versions(optional.getMap().getValue(), HBaseLegacyVersionedMappingTest::bytesOf), "map");

        final HolderBytesBoxes holder = HBaseExecutor.toEntity(result(cell("s", 100L, SINGLE_TEXT), cell("l", 100L, LIST_TEXT), cell("m", 100L, MAP_TEXT)),
                HolderBytesBoxes.class);
        assertVersions(expectedVersions(5, ONE_TWO), versions(holder.getSingle().getValue(), HBaseLegacyVersionedMappingTest::bytesOf), "holder single");
        assertVersions(expectedVersions(5, ONE_TWO, 3, THREE), versions(holder.getList().getValue(), HBaseLegacyVersionedMappingTest::bytesOf), "holder list");
        assertVersions(expectedVersions(5, ONE_TWO, 3, THREE), versions(holder.getMap().getValue(), HBaseLegacyVersionedMappingTest::bytesOf), "holder map");
        assertTrue(holder.getSingle().getValue().value() instanceof Holder);

        final OtherBoxes other = HBaseExecutor.toEntity(result(cell("n", 100L, LIST_TEXT), cell("o", 100L, SINGLE_TEXT), cell("t", 100L, LIST_TEXT),
                cell("u", 100L, MAP_TEXT), cell("i", 100L, Bytes.toBytes("[\"5:7\", \"3:6\"]"))), OtherBoxes.class);
        assertVersions(expectedVersions(5, ONE_TWO, 3, THREE), versions(other.getNullableList().getValue(), HBaseLegacyVersionedMappingTest::bytesOf),
                "nullable");
        assertVersions(expectedVersions(5, ONE_TWO), versions(other.getNestedSingle().getValue(), HBaseLegacyVersionedMappingTest::bytesOf), "nested");
        assertTrue(other.getNestedSingle().getValue().value().orElseThrow().isPresent());
        assertVersions(expectedVersions(5, ONE_TWO, 3, THREE), versions(other.getSet().getValue(), HBaseLegacyVersionedMappingTest::bytesOf), "set");
        assertVersions(expectedVersions(5, ONE_TWO, 3, THREE), versions(other.getSortedMap().getValue(), HBaseLegacyVersionedMappingTest::bytesOf),
                "sorted map");
        assertTrue(other.getSortedMap().getValue() instanceof TreeMap);
        assertEquals(List.of(HBaseColumn.valueOf(7, 5L), HBaseColumn.valueOf(6, 3L)), other.getInts().getValue());
    }

    @Test
    void legacyTextCellWithVersionWithoutValueReadInBothSpellingsAndMergedWithCurrentCells() {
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
            final Object old = HBaseExecutor.toEntity(result(cell("s", 100L, SINGLE_OLD_NULL), cell("l", 100L, LIST_OLD_NULL), cell("m", 100L, MAP_OLD_NULL)),
                    entityClass);
            assertVersions(expectedVersions(3, NO_VALUE), versions(boxed(old, "single"), HBaseLegacyVersionedMappingTest::bytesOrMarkerOf),
                    "old single " + label);
            assertVersions(expectedVersions(5, ONE_TWO, 3, NO_VALUE), versions(boxed(old, "list"), HBaseLegacyVersionedMappingTest::bytesOrMarkerOf),
                    "old list " + label);
            assertVersions(expectedVersions(5, ONE_TWO, 3, NO_VALUE), versions(boxed(old, "map"), HBaseLegacyVersionedMappingTest::bytesOrMarkerOf),
                    "old map " + label);

            final Object marker = HBaseExecutor
                    .toEntity(result(cell("s", 100L, SINGLE_MARKER_EMPTY), cell("l", 100L, LIST_MARKER), cell("m", 100L, MAP_MARKER)), entityClass);
            assertVersions(expectedVersions(3, NO_VALUE), versions(boxed(marker, "single"), HBaseLegacyVersionedMappingTest::bytesOrMarkerOf),
                    "marker single " + label);
            assertVersions(expectedVersions(5, ONE_TWO, 3, NO_VALUE), versions(boxed(marker, "list"), HBaseLegacyVersionedMappingTest::bytesOrMarkerOf),
                    "marker list " + label);
            assertVersions(expectedVersions(5, ONE_TWO, 3, NO_VALUE), versions(boxed(marker, "map"), HBaseLegacyVersionedMappingTest::bytesOrMarkerOf),
                    "marker map " + label);

            final Object nullValue = HBaseExecutor.toEntity(result(cell("s", 100L, SINGLE_MARKER_NULL), cell("l", 100L, LIST_MARKER_NULL)), entityClass);
            assertVersions(expectedVersions(3, NULL_VALUE), versions(boxed(nullValue, "single"), HBaseLegacyVersionedMappingTest::bytesOrMarkerOf),
                    "null single " + label);
            assertVersions(expectedVersions(5, ONE_TWO, 3, NULL_VALUE), versions(boxed(nullValue, "list"), HBaseLegacyVersionedMappingTest::bytesOrMarkerOf),
                    "null list " + label);
        }

        final HolderBytesBoxes holder = HBaseExecutor.toEntity(result(cell("l", 100L, LIST_OLD_NULL)), HolderBytesBoxes.class);
        for (final HBaseColumn<Holder<byte[]>> column : holder.getList().getValue()) {
            assertEquals(column.version() == 5L, column.value().value() != null);
        }
        final OptionalBytesBoxes optional = HBaseExecutor.toEntity(result(cell("l", 100L, LIST_OLD_NULL)), OptionalBytesBoxes.class);
        for (final HBaseColumn<Optional<byte[]>> column : optional.getList().getValue()) {
            assertEquals(column.version() == 5L, column.value().isPresent());
        }

        final OptionalBytesBoxes merged = HBaseExecutor.toEntity(
                result(cell("l", 100L, LIST_TEXT), cell("l", 300L, ORDINARY), cell("l", 200L, BRACKETS), cell("m", 300L, ORDINARY), cell("m", 100L, MAP_TEXT)),
                OptionalBytesBoxes.class);
        assertVersions(expectedVersions(300, ORDINARY, 200, EMPTY, 5, ONE_TWO, 3, THREE),
                versions(merged.getList().getValue(), HBaseLegacyVersionedMappingTest::bytesOf), "merged list");
        assertVersions(expectedVersions(300, ORDINARY, 5, ONE_TWO, 3, THREE), versions(merged.getMap().getValue(), HBaseLegacyVersionedMappingTest::bytesOf),
                "merged map");
    }

    @Test
    void onlyExactLegacyTextIsReadAsVersionsAndBinaryShapedCellsStaySingleVersion() {
        for (final byte[] value : MATRIX_VALUES) {
            final String label = Bytes.toStringBinary(value);
            final boolean canonical = HBaseExecutor.isLegacyByteArrayText(value);
            final byte[] expected = canonical ? HBaseExecutor.parseLegacyByteArrayText(value) : value;
            final OptionalBytesBoxes entity = HBaseExecutor.toEntity(result(cell("s", 100L, value), cell("l", 100L, value), cell("m", 100L, value)),
                    OptionalBytesBoxes.class);

            if (value.length == 0) {
                assertTrue(entity.getSingle().getValue().value().isEmpty(), label);
                assertTrue(entity.getList().getValue().get(0).value().isEmpty(), label);
                assertTrue(entity.getMap().getValue().get(100L).value().isEmpty(), label);
                continue;
            }
            if (!isAnyOf(value, SINGLE_LEGACY)) {
                assertVersions(expectedVersions(100, expected), versions(entity.getSingle().getValue(), HBaseLegacyVersionedMappingTest::bytesOf),
                        "single " + label);
            }
            if (Arrays.equals(value, LIST_TEXT_NULL)) {
                assertTrue(entity.getList().getValue().isEmpty(), label);
            } else if (!isAnyOf(value, LIST_LEGACY)) {
                assertVersions(expectedVersions(100, expected), versions(entity.getList().getValue(), HBaseLegacyVersionedMappingTest::bytesOf),
                        "list " + label);
            }
            if (Arrays.equals(value, MAP_TEXT_EMPTY)) {
                assertTrue(entity.getMap().getValue().isEmpty(), label);
            } else if (!isAnyOf(value, MAP_LEGACY)) {
                assertVersions(expectedVersions(100, expected), versions(entity.getMap().getValue(), HBaseLegacyVersionedMappingTest::bytesOf), "map " + label);
            }
        }

        final OptionalBytesBoxes negative = HBaseExecutor.toEntity(result(cell("s", 100L, SINGLE_TEXT_NEGATIVE_EMPTY)), OptionalBytesBoxes.class);
        assertVersions(expectedVersions(-7, EMPTY), versions(negative.getSingle().getValue(), HBaseLegacyVersionedMappingTest::bytesOf), "negative version");

        final byte[] largeArray = new byte[1 << 20];
        Arrays.fill(largeArray, (byte) 0x80);
        largeArray[0] = '[';
        largeArray[largeArray.length - 1] = ']';
        final byte[] largeObject = largeArray.clone();
        largeObject[0] = '{';
        largeObject[largeObject.length - 1] = '}';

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
            assertVersions(expectedVersions(100, value), versions(entity.getSingle().getValue(), HBaseLegacyVersionedMappingTest::bytesOf), "single " + label);
            assertVersions(expectedVersions(100, value), versions(entity.getList().getValue(), HBaseLegacyVersionedMappingTest::bytesOf), "list " + label);
            assertVersions(expectedVersions(100, value), versions(entity.getMap().getValue(), HBaseLegacyVersionedMappingTest::bytesOf), "map " + label);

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

        final byte[] largeLegacyList = Bytes.toBytes("[" + items + "\"3:[3]\"]");
        final OptionalBytesBoxes legacy = HBaseExecutor.toEntity(result(cell("l", 100L, largeLegacyList)), OptionalBytesBoxes.class);
        assertEquals(2, legacy.getList().getValue().size());
        assertEquals(5L, legacy.getList().getValue().getFirst().version());
        assertEquals(3L, legacy.getList().getValue().getLast().version());
        assertArrayEquals(new byte[] { 3 }, legacy.getList().getValue().getLast().value().orElseThrow());
        assertArrayEquals(ONE_TWO, legacy.getList().getValue().get(0).value().orElseThrow());
    }

    @Test
    void wrappedByteArrayVersionsEscapeLegacyTextWhileUnescapedTypesRoundTripRaw() {
        assertWrappedByteArrayRoundTrip(OptionalBytesBoxes.class, Optional::of);
        assertWrappedByteArrayRoundTrip(HolderBytesBoxes.class, Holder::of);
        assertWrappedByteArrayRoundTrip(NullableBytesBoxes.class, u.Nullable::of);

        assertRawRoundTrip(OptionalBufferBoxes.class, bytes -> Optional.of(ByteBuffer.wrap(bytes)));
        assertRawRoundTrip(BareBytesBoxes.class, bytes -> bytes);
        assertRawRoundTrip(BareBufferBoxes.class, ByteBuffer::wrap);

        final BareBytesBoxes bare = HBaseExecutor.toEntity(result(cell("s", 100L, SINGLE_TEXT), cell("l", 100L, LIST_TEXT), cell("m", 100L, MAP_TEXT)),
                BareBytesBoxes.class);
        assertVersions(expectedVersions(100, SINGLE_TEXT), versions(bare.getSingle().getValue(), HBaseLegacyVersionedMappingTest::bytesOf), "bare single");
        assertVersions(expectedVersions(100, LIST_TEXT), versions(bare.getList().getValue(), HBaseLegacyVersionedMappingTest::bytesOf), "bare list");
        assertVersions(expectedVersions(100, MAP_TEXT), versions(bare.getMap().getValue(), HBaseLegacyVersionedMappingTest::bytesOf), "bare map");

        final OptionalBufferBoxes buffer = HBaseExecutor.toEntity(result(cell("s", 100L, SINGLE_TEXT), cell("l", 100L, LIST_TEXT)), OptionalBufferBoxes.class);
        assertVersions(expectedVersions(100, SINGLE_TEXT), versions(buffer.getSingle().getValue(), HBaseLegacyVersionedMappingTest::bytesOf), "buf single");
        assertVersions(expectedVersions(100, LIST_TEXT), versions(buffer.getList().getValue(), HBaseLegacyVersionedMappingTest::bytesOf), "buf list");

        final OptionalBufferBoxes emptyBuf = HBaseExecutor.toEntity(result(cell("s", 100L, EMPTY)), OptionalBufferBoxes.class);
        assertEquals(0, emptyBuf.getSingle().getValue().value().orElseThrow().remaining());
        final OptionalBytesBoxes emptyBytes = HBaseExecutor.toEntity(result(cell("s", 100L, EMPTY)), OptionalBytesBoxes.class);
        assertTrue(emptyBytes.getSingle().getValue().value().isEmpty());

        final SingleBytesBox hasEntity = new SingleBytesBox();
        hasEntity.setId("r1");
        hasEntity.setSingle(Box.of(HBaseColumn.valueOf(Optional.of(SINGLE_TEXT), 7L)));
        final AnyPut hasPut = AnyPut.create(hasEntity);
        assertFalse(hasPut.has("s", QUALIFIER, 7L, Optional.of(SINGLE_TEXT)));
        assertFalse(hasPut.has("s", QUALIFIER, 7L, SINGLE_TEXT));
        assertTrue(hasPut.has("s", QUALIFIER, 7L, Bytes.toBytes(N.stringOf(SINGLE_TEXT))));
    }

    // --- Legacy versioned maps with non-Long keys ---

    @Test
    void legacyMapCellWithNonLongKeysReadsAsVersionsAndEscapesOnWrite() {
        final String[][] keys = { { "s", "\"a\"", "\"b\"" }, { "s", "\"x:null\"", "\"b:null\"" }, { "s", "\"q\\\"x\"", "\"b\\\\s\"" },
                { "s", "\"é\"", "\"中\"" }, { "s", "\"\"", "\"b\"" }, { "s", "\"{\\\"5\\\": \\\"5:[1]\\\"}\"", "\"]\"" }, { "s", "\"t\\tn\\n\"", "\"b\"" },
                { "h", "\"a\"", "\"b\"" }, { "d", "\"1.5\"", "\"2.0\"" }, { "t", "\"2023-11-14T22:13:20Z\"", "\"1970-01-01T00:00:00Z\"" },
                { "l", "\"5\"", "\"3\"" } };

        for (final String[] k : keys) {
            for (final String noValue : List.of(OLD_NULL, MARKER_EMPTY)) {
                final byte[] text = legacyMapText(k[1], k[2], noValue);
                assertEquals(expectedKeyed(5, "\\x01\\x02", 3, "<empty>"), readKeyed(k[0], text), Bytes.toString(text));
            }
        }

        for (final String[] k : new String[][] { { "l", "\"a\"", "\"b\"" }, { "d", "\"1.50\"", "\"2.0\"" },
                { "t", "\"2023-11-14 22:13:20\"", "\"1970-01-01T00:00:00Z\"" } }) {
            final byte[] text = legacyMapText(k[1], k[2], MARKER_EMPTY);
            assertEquals(expectedKeyed(100, Bytes.toStringBinary(text)), readKeyed(k[0], text), Bytes.toString(text));
        }

        for (final String[] k : new String[][] { { "b", "\"true\"", "\"false\"" }, { "e", "\"SECONDS\"", "\"DAYS\"" },
                { "ld", "\"2024-01-02\"", "\"1999-12-31\"" }, { "c", "\"c\"", "\"\\\"\"" } }) {
            final byte[] text = legacyMapText(k[1], k[2], MARKER_EMPTY);
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> readKeyed(k[0], text));
            assertTrue(e.getMessage().contains("'value'") && e.getMessage().contains("Unsupported key type"), e.getMessage());
        }

        final List<byte[]> legacyTexts = List.of(legacyMapText("\"a\"", "\"b\"", OLD_NULL), legacyMapText("\"x:null\"", "\"b\"", MARKER_EMPTY),
                Bytes.toBytes("{\"é\": \"5:[1, 2]\"}"));
        for (final byte[] array : legacyTexts) {
            final KeyedBoxes entity = new KeyedBoxes();
            entity.setId("r1");
            entity.setStrings(Box.of(new LinkedHashMap<>(Map.of("k", HBaseColumn.valueOf(Optional.of(array), 9L)))));
            final List<Cell> cells = cellsOf(AnyPut.create(entity));
            assertEquals(1, cells.size());
            assertArrayEquals(Bytes.toBytes(N.stringOf(array)), CellUtil.cloneValue(cells.get(0)), Bytes.toString(array));
            assertEquals(expectedKeyed(9, Bytes.toStringBinary(array)), readKeyed("s", Result.create(cells)), Bytes.toString(array));
        }

        for (final byte[] array : List.of(Bytes.toBytes("{\"a\": 1}"), Bytes.toBytes("{\"a\": \"5:[1, 2]\""), Bytes.toBytes("{\"a\":\"5:[1, 2]\"}"))) {
            final KeyedBoxes entity = new KeyedBoxes();
            entity.setId("r1");
            entity.setStrings(Box.of(Map.of("k", HBaseColumn.valueOf(Optional.of(array), 9L))));
            assertArrayEquals(array, CellUtil.cloneValue(cellsOf(AnyPut.create(entity)).get(0)), Bytes.toString(array));
        }
    }

    @Test
    void legacyVersionedScannerRejectsMalformedSpellingsNullJsonAndAcceptsZeroVersionAndConcreteGenericSubclass() {
        final ConcreteLongVersionSub concrete = HBaseExecutor.toEntity(result(textCell("value", "", 5L, "42")), ConcreteLongVersionSub.class);
        assertEquals(List.of(HBaseColumn.valueOf(42L, 5L)), concrete.getValue());

        assertThrows(NumberFormatException.class, () -> HBaseExecutor.toEntity(result(textCell("l", QUALIFIER, 5L, "null")), LongListBoxEntity.class));

        final OptionalBytesBoxes zeroVersion = HBaseExecutor.toEntity(result(cell("s", 100L, Bytes.toBytes("0:[1]"))), OptionalBytesBoxes.class);
        assertVersions(expectedVersions(0, new byte[] { 1 }), versions(zeroVersion.getSingle().getValue(), HBaseLegacyVersionedMappingTest::bytesOf),
                "zero version");

        final List<byte[]> malformed = List.of(Bytes.toBytes("{\"abc}"), Bytes.toBytes("{\"a\":}"), Bytes.toBytes("{\"a\"x \"5:[1]\"}"),
                Bytes.toBytes("{\"a\":\"5:[1]\"}"), Bytes.toBytes("[\"5:[1]]"), Bytes.toBytes("[\"5:[1]x\"]"), Bytes.toBytes("[\"5:[1]\"x]"),
                Bytes.toBytes("[\"5:[1]\",]"), Bytes.toBytes("[\"5:[1]\",\"3:[2]\"]"), Bytes.toBytes("5:[1, 2"), Bytes.toBytes("5:[+1]"),
                Bytes.toBytes("5:[a]"), Bytes.toBytes("5:\\~abacus-hbase-column:v1~"), Bytes.toBytes("5:\\~abacus-hbase-column:v1~X"), Bytes.toBytes(":[1]"),
                Bytes.toBytes("01:[1]"), Bytes.toBytes("-0:[1]"));

        for (final byte[] payload : malformed) {
            final String label = Bytes.toStringBinary(payload);
            final OptionalBytesBoxes entity = HBaseExecutor.toEntity(result(cell("s", 100L, payload), cell("l", 100L, payload), cell("m", 100L, payload)),
                    OptionalBytesBoxes.class);
            assertVersions(expectedVersions(100, payload), versions(entity.getSingle().getValue(), HBaseLegacyVersionedMappingTest::bytesOf),
                    "malformed single " + label);
            assertVersions(expectedVersions(100, payload), versions(entity.getList().getValue(), HBaseLegacyVersionedMappingTest::bytesOf),
                    "malformed list " + label);
            assertVersions(expectedVersions(100, payload), versions(entity.getMap().getValue(), HBaseLegacyVersionedMappingTest::bytesOf),
                    "malformed map " + label);
        }
    }

    // --- Nested empty wrapper write/read skip rules ---

    @Test
    void presentWrapperHoldingEmptyOneSkippedUnlessEmptyCellReadsBackAsIt() {
        final NestedEmpties entity = new NestedEmpties();
        entity.setId("r1");
        entity.setOptOptString(Optional.of(Optional.empty()));
        entity.setOptHolderString(Optional.of(Holder.of(null)));
        entity.setNullableOptString(u.Nullable.of(Optional.empty()));
        entity.setHolderOptString(Holder.of(Optional.empty()));
        entity.setUoptNullableString(u.Optional.of(u.Nullable.empty()));
        entity.setOptOptOptString(Optional.of(Optional.of(Optional.empty())));
        entity.setOptOptBuffer(Optional.of(Optional.empty()));
        entity.setOptOptOptBytesMiddle(Optional.of(Optional.empty()));
        entity.setObject(Optional.of(Optional.empty()));
        entity.setOptObject(Optional.of(Optional.empty()));
        entity.setOptOptBytes(Optional.of(Optional.empty()));
        entity.setHolderOptBytes(Holder.of(Optional.empty()));
        entity.setOptHolderBytes(Optional.of(Holder.of(null)));
        entity.setNullableOptBytes(u.Nullable.of(Optional.empty()));
        entity.setOptOptOptBytesInnermost(Optional.of(Optional.of(Optional.empty())));
        entity.setOptOptInteger(Optional.of(Optional.empty()));
        entity.setOptOptionalInt(Optional.of(OptionalInt.empty()));
        entity.setOptOptEmptyString(Optional.of(Optional.of("")));

        final List<Cell> cells = cellsOf(AnyPut.create(entity));
        final TreeSet<String> written = new TreeSet<>();
        for (final Cell c : cells) {
            assertEquals(0, c.getValueLength());
            written.add(Bytes.toString(CellUtil.cloneQualifier(c)));
        }

        final TreeSet<String> expectedWritten = new TreeSet<>();
        for (final PropInfo propInfo : ParserUtil.getBeanInfo(NestedEmpties.class).propInfoList) {
            if (!propInfo.name.equals("id") && !SKIPPED_EMPTY_WRAPPERS.contains(propInfo.name)) {
                expectedWritten.add(propInfo.name);
            }
        }
        assertEquals(expectedWritten, written);

        final NestedEmpties read = HBaseExecutor.toEntity(stored(cells), NestedEmpties.class);
        for (final PropInfo propInfo : ParserUtil.getBeanInfo(NestedEmpties.class).propInfoList) {
            if (propInfo.name.equals("id")) {
                continue;
            }
            final Object readValue = propInfo.getPropValue(read);
            if (SKIPPED_EMPTY_WRAPPERS.contains(propInfo.name)) {
                assertNull(readValue, propInfo.name);
            } else {
                assertEquals(shape(propInfo.getPropValue(entity)), shape(readValue), propInfo.name);
            }
        }

        final VersionedEmpties ve = new VersionedEmpties();
        ve.setId("r1");
        ve.setStringColumn(HBaseColumn.valueOf(Optional.of(Optional.empty()), 5L));
        ve.setBytesColumn(HBaseColumn.valueOf(Optional.of(Optional.empty()), 5L));
        ve.setBytesColumnMiddle(HBaseColumn.valueOf(Optional.of(Optional.empty()), 5L));
        ve.setStringList(List.of(HBaseColumn.valueOf(Optional.of(Holder.of(null)), 5L), HBaseColumn.valueOf(Optional.of(Holder.of("x")), 6L)));
        ve.setStringMap(
                new TreeMap<>(Map.of(5L, HBaseColumn.valueOf(Optional.of(Optional.empty()), 5L), 6L, HBaseColumn.valueOf(Optional.of(Optional.of("y")), 6L))));
        ve.setBytesMap(new TreeMap<>(
                Map.of(5L, HBaseColumn.valueOf(Optional.of(Optional.empty()), 5L), 6L, HBaseColumn.valueOf(Optional.of(Optional.of(ONE_TWO)), 6L))));
        ve.setNullValue(HBaseColumn.valueOf(null, 5L));
        final Inner inner = new Inner();
        inner.setText(Optional.of(Optional.empty()));
        inner.setBytes(Optional.of(Optional.empty()));
        ve.setInner(inner);
        ve.setGenericString(Box.of(HBaseColumn.valueOf(Optional.of(Optional.empty()), 7L)));
        ve.setGenericBytes(Box.of(HBaseColumn.valueOf(Optional.of(Optional.empty()), 7L)));
        ve.setGenericDirect(Box.of(Optional.of(Optional.empty())));

        final List<Cell> veCells = cellsOf(AnyPut.create(ve));
        assertEquals(
                List.of("b:bytesColumn@5=", "d:stringList@6=x", "e:stringMap@6=y", "f:bytesMap@6=\\x01\\x02", "f:bytesMap@5=", "g:nullValue@5=",
                        "n:bytes@" + Long.MAX_VALUE + "=", "y:value@7="),
                veCells.stream()
                        .map(c -> Bytes.toString(CellUtil.cloneFamily(c)) + ":" + Bytes.toString(CellUtil.cloneQualifier(c)) + "@" + c.getTimestamp() + "="
                                + Bytes.toStringBinary(CellUtil.cloneValue(c)))
                        .toList());

        final VersionedEmpties veRead = HBaseExecutor.toEntity(stored(veCells), VersionedEmpties.class);
        assertNull(veRead.getStringColumn());
        assertEquals("5=Optional(Optional())", shape(veRead.getBytesColumn()));
        assertNull(veRead.getBytesColumnMiddle());
        assertEquals("[6=Optional(Holder(String'x'))]", shape(veRead.getStringList()));
        assertEquals("[6=Optional(Optional(String'y'))]", shape(veRead.getStringMap()));
        assertEquals("[5=Optional(Optional()), 6=Optional(Optional(bytes'\\x01\\x02'))]", shape(veRead.getBytesMap()));
        assertEquals(5L, veRead.getNullValue().version());
        assertEquals("Inner(null, Optional(Optional()))", shape(veRead.getInner()));
        assertNull(veRead.getGenericString());
        assertEquals("Box(7=Optional(Optional()))", shape(veRead.getGenericBytes()));
        assertNull(veRead.getGenericDirect());
    }

    // --- Helpers ---

    private static Cell cell(final String family, final long ts, final byte[] value) {
        return new KeyValue(ROW, Bytes.toBytes(family), Bytes.toBytes(QUALIFIER), ts, value);
    }

    private static Cell textCell(final String family, final String qualifier, final long ts, final String value) {
        return new KeyValue(ROW, Bytes.toBytes(family), Bytes.toBytes(qualifier), ts, Bytes.toBytes(value));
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

    private static Result stored(final List<Cell> cells) {
        final List<Cell> out = new ArrayList<>();
        for (final Cell c : cells) {
            out.add(new KeyValue(ROW, CellUtil.cloneFamily(c), CellUtil.cloneQualifier(c), c.getTimestamp() == Long.MAX_VALUE ? 1L : c.getTimestamp(),
                    CellUtil.cloneValue(c)));
        }
        out.sort(CellComparator.getInstance());
        return Result.create(out);
    }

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

    @SuppressWarnings("unchecked")
    private static Map<Long, byte[]> versions(final Object versioned, final Function<Object, byte[]> unwrap) {
        final Map<Long, byte[]> values = new TreeMap<>();
        final Collection<HBaseColumn<?>> columns = versioned instanceof HBaseColumn ? List.of((HBaseColumn<?>) versioned)
                : versioned instanceof Map ? ((Map<Long, HBaseColumn<?>>) versioned).values() : (Collection<HBaseColumn<?>>) versioned;
        for (final HBaseColumn<?> column : columns) {
            assertNull(values.put(column.version(), unwrap.apply(column.value())));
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

    private static <E> List<Cell> roundTripMatrix(final Class<E> entityClass, final Function<byte[], Object> wrap, final byte[] value) {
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
        assertVersions(expectedVersions(7, value), versions(((Box<?>) Beans.getPropValue(read, "single")).getValue(), HBaseLegacyVersionedMappingTest::bytesOf),
                "single " + label);
        assertVersions(expected, versions(((Box<?>) Beans.getPropValue(read, "list")).getValue(), HBaseLegacyVersionedMappingTest::bytesOf), "list " + label);
        assertVersions(expected, versions(((Box<?>) Beans.getPropValue(read, "map")).getValue(), HBaseLegacyVersionedMappingTest::bytesOf), "map " + label);
        return cells;
    }

    private static <E> void assertWrappedByteArrayRoundTrip(final Class<E> entityClass, final Function<byte[], Object> wrap) {
        for (final byte[] value : MATRIX_VALUES) {
            final List<Cell> cells = roundTripMatrix(entityClass, wrap, value);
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

    private static <E> void assertRawRoundTrip(final Class<E> entityClass, final Function<byte[], Object> wrap) {
        for (final byte[] value : MATRIX_VALUES) {
            final List<Cell> cells = roundTripMatrix(entityClass, wrap, value);
            final String label = entityClass.getSimpleName() + " " + Bytes.toStringBinary(value);
            assertArrayEquals(value, cellValues(cells, "s").get(7L), "single cell " + label);
            for (int i = 0; i < MATRIX_VALUES.size(); i++) {
                assertArrayEquals(MATRIX_VALUES.get(i), cellValues(cells, "l").get(i + 1L), "list cell " + label);
                assertArrayEquals(MATRIX_VALUES.get(i), cellValues(cells, "m").get(i + 1L), "map cell " + label);
            }
        }
    }

    private static String keyedProp(final String family) {
        return switch (family) {
            case "s" -> "strings";
            case "h" -> "holders";
            case "d" -> "doubles";
            case "b" -> "booleans";
            case "t" -> "dates";
            case "e" -> "units";
            case "ld" -> "localDates";
            case "c" -> "chars";
            default -> "longs";
        };
    }

    private static Object expectedKey(final String family, final long version) {
        return switch (family) {
            case "s", "h" -> String.valueOf(version);
            case "d" -> (double) version;
            case "t" -> new Date(version);
            default -> version;
        };
    }

    private static Map<Long, String> readKeyed(final String family, final byte[] cellValue) {
        return readKeyed(family, result(cell(family, 100L, cellValue)));
    }

    private static Map<Long, String> readKeyed(final String family, final Result row) {
        final KeyedBoxes entity = HBaseExecutor.toEntity(row, KeyedBoxes.class);
        final Map<?, ?> map = (Map<?, ?>) ((Box<?>) Beans.getPropValue(entity, keyedProp(family))).getValue();
        final Map<Long, String> versions = new TreeMap<>();
        for (final Map.Entry<?, ?> entry : map.entrySet()) {
            final HBaseColumn<?> column = (HBaseColumn<?>) entry.getValue();
            assertEquals(expectedKey(family, column.version()), entry.getKey());
            final Object value = column.value();
            final byte[] bytes = value instanceof final Optional<?> optional ? (byte[]) optional.orElse(null) : (byte[]) ((Holder<?>) value).value();
            assertNull(versions.put(column.version(), bytes == null ? "<empty>" : Bytes.toStringBinary(bytes)));
        }
        return versions;
    }

    private static Map<Long, String> expectedKeyed(final Object... versionAndText) {
        final Map<Long, String> map = new TreeMap<>();
        for (int i = 0; i < versionAndText.length; i += 2) {
            map.put(((Number) versionAndText[i]).longValue(), (String) versionAndText[i + 1]);
        }
        return map;
    }

    private static byte[] legacyMapText(final String jsonKey1, final String jsonKey2, final String noValue) {
        return Bytes.toBytes("{" + jsonKey1 + ": \"5:[1, 2]\", " + jsonKey2 + ": \"3:" + noValue + "\"}");
    }

    private static String shape(final Object value) {
        if (value == null) {
            return "null";
        } else if (value instanceof final Optional<?> optional) {
            return "Optional(" + (optional.isPresent() ? shape(optional.get()) : "") + ")";
        } else if (value instanceof final u.Optional<?> optional) {
            return "u.Optional(" + (optional.isPresent() ? shape(optional.get()) : "") + ")";
        } else if (value instanceof final u.Nullable<?> nullable) {
            return "Nullable(" + (nullable.isNotNull() ? shape(nullable.get()) : "") + ")";
        } else if (value instanceof final Holder<?> holder) {
            return "Holder(" + (holder.isNotNull() ? shape(holder.value()) : "") + ")";
        } else if (value instanceof final OptionalInt optional) {
            return "OptionalInt(" + (optional.isPresent() ? optional.getAsInt() : "") + ")";
        } else if (value instanceof final HBaseColumn<?> column) {
            return column.version() + "=" + shape(column.value());
        } else if (value instanceof final Map<?, ?> map) {
            return shape(map.values());
        } else if (value instanceof final Collection<?> coll) {
            final List<String> shapes = new ArrayList<>();
            coll.forEach(e -> shapes.add(shape(e)));
            shapes.sort(null);
            return shapes.toString();
        } else if (value instanceof final byte[] bytes) {
            return "bytes'" + Bytes.toStringBinary(bytes) + "'";
        } else if (value instanceof final ByteBuffer buffer) {
            return "buffer" + buffer.remaining();
        } else if (value instanceof final Box<?> box) {
            return "Box(" + shape(box.getValue()) + ")";
        } else if (value instanceof final Inner inner) {
            return "Inner(" + shape(inner.getText()) + ", " + shape(inner.getBytes()) + ")";
        }
        return value.getClass().getSimpleName() + "'" + value + "'";
    }

    // --- Fixtures ---

    public static class VersionedString<T extends List<HBaseColumn<String>>> {
        private String id;
        private T value;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public T getValue() {
            return value;
        }

        public void setValue(final T value) {
            this.value = value;
        }
    }

    public static class VersionedObject<T extends List<HBaseColumn<Object>>> {
        private String id;
        private T value;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public T getValue() {
            return value;
        }

        public void setValue(final T value) {
            this.value = value;
        }
    }

    public static class VersionedLong<T extends List<HBaseColumn<Long>>> {
        private String id;
        private T value;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public T getValue() {
            return value;
        }

        public void setValue(final T value) {
            this.value = value;
        }
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class LabeledBox<T> {
        private T value;
        private String label;
    }

    @Data
    public static class VersionedBoxEntity {
        @Id
        private String id;
        private LabeledBox<Map<Long, HBaseColumn<Integer>>> byVersion;
        private LabeledBox<List<HBaseColumn<Integer>>> versions;
        private LabeledBox<HBaseColumn<Integer>> single;
        private LabeledBox<HBaseColumn<String>> text;
    }

    @Data
    @NoArgsConstructor
    public static class NestedHistory<L, M> {
        private L historyList;
        private M historyMap;
    }

    @Data
    @NoArgsConstructor
    public static class EmptyLegacyGuardEntity {
        @Id
        private String id;
        @ColumnFamily("cf")
        private NestedHistory<List<HBaseColumn<Integer>>, Map<Long, HBaseColumn<Integer>>> nested;
    }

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

    @Data
    @NoArgsConstructor
    public static class SingleBytesBox {
        @Id
        private String id;
        @ColumnFamily("s")
        private Box<HBaseColumn<Optional<byte[]>>> single;
    }

    @Data
    @NoArgsConstructor
    public static class KeyedBoxes {
        @Id
        private String id;
        @ColumnFamily("s")
        private Box<Map<String, HBaseColumn<Optional<byte[]>>>> strings;
        @ColumnFamily("h")
        private Box<Map<String, HBaseColumn<Holder<byte[]>>>> holders;
        @ColumnFamily("d")
        private Box<Map<Double, HBaseColumn<Optional<byte[]>>>> doubles;
        @ColumnFamily("b")
        private Box<Map<Boolean, HBaseColumn<Optional<byte[]>>>> booleans;
        @ColumnFamily("t")
        private Box<Map<Date, HBaseColumn<Optional<byte[]>>>> dates;
        @ColumnFamily("e")
        private Box<Map<TimeUnit, HBaseColumn<Optional<byte[]>>>> units;
        @ColumnFamily("ld")
        private Box<Map<LocalDate, HBaseColumn<Optional<byte[]>>>> localDates;
        @ColumnFamily("c")
        private Box<Map<Character, HBaseColumn<Optional<byte[]>>>> chars;
        @ColumnFamily("l")
        private Box<Map<Long, HBaseColumn<Optional<byte[]>>>> longs;
    }

    @Data
    @NoArgsConstructor
    public static class Inner {
        private Optional<Optional<String>> text;
        private Optional<Optional<byte[]>> bytes;
    }

    @Data
    @NoArgsConstructor
    @ColumnFamily("f")
    public static class NestedEmpties {
        @Id
        private String id;
        private Optional<Optional<String>> optOptString;
        private Optional<Holder<String>> optHolderString;
        private u.Nullable<Optional<String>> nullableOptString;
        private Holder<Optional<String>> holderOptString;
        private u.Optional<u.Nullable<String>> uoptNullableString;
        private Optional<Optional<Optional<String>>> optOptOptString;
        private Optional<Optional<ByteBuffer>> optOptBuffer;
        private Optional<Optional<Optional<byte[]>>> optOptOptBytesMiddle;
        private Object object;
        private Optional<Object> optObject;
        private Optional<Optional<byte[]>> optOptBytes;
        private Holder<Optional<byte[]>> holderOptBytes;
        private Optional<Holder<byte[]>> optHolderBytes;
        private u.Nullable<Optional<byte[]>> nullableOptBytes;
        private Optional<Optional<Optional<byte[]>>> optOptOptBytesInnermost;
        private Optional<Optional<Integer>> optOptInteger;
        private Optional<OptionalInt> optOptionalInt;
        private Optional<Optional<String>> optOptEmptyString;
    }

    @Data
    @NoArgsConstructor
    public static class VersionedEmpties {
        @Id
        private String id;
        @ColumnFamily("a")
        private HBaseColumn<Optional<Optional<String>>> stringColumn;
        @ColumnFamily("b")
        private HBaseColumn<Optional<Optional<byte[]>>> bytesColumn;
        @ColumnFamily("c")
        private HBaseColumn<Optional<Optional<Optional<byte[]>>>> bytesColumnMiddle;
        @ColumnFamily("d")
        private List<HBaseColumn<Optional<Holder<String>>>> stringList;
        @ColumnFamily("e")
        private Map<Long, HBaseColumn<Optional<Optional<String>>>> stringMap;
        @ColumnFamily("f")
        private Map<Long, HBaseColumn<Optional<Optional<byte[]>>>> bytesMap;
        @ColumnFamily("g")
        private HBaseColumn<Optional<Optional<String>>> nullValue;
        @ColumnFamily("n")
        private Inner inner;
        @ColumnFamily("x")
        private Box<HBaseColumn<Optional<Optional<String>>>> genericString;
        @ColumnFamily("y")
        private Box<HBaseColumn<Optional<Optional<byte[]>>>> genericBytes;
        @ColumnFamily("z")
        private Box<Optional<Optional<String>>> genericDirect;
    }

    public static class ConcreteLongVersionSub extends Box<List<HBaseColumn<Long>>> {
    }

    @Data
    @NoArgsConstructor
    public static class LongListBoxEntity {
        @Id
        private String id;
        @ColumnFamily("l")
        private Box<List<HBaseColumn<Long>>> l;
    }
}
