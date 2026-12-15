/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collection;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.TimeUnit;
import java.util.function.LongFunction;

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

import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Regression tests for:
 * <ul>
 * <li>the one text cell earlier versions wrote for a versioned MAP property of a generic nested bean whose value type wraps
 *     {@code byte[]} ({@code Box<Map<K, HBaseColumn<Optional<byte[]>>>>}) when the map's keys are not {@code Long}
 *     ({@code {"a": "5:[1, 2]", "b": "3:null"}}): it is read as the versions it holds again, and an array that is itself
 *     such text is written escaped so that it still round-trips;</li>
 * <li>a present value wrapper holding an empty one ({@code Optional.of(Optional.empty())}): the entity writer skips it like an
 *     empty wrapper, instead of writing an empty cell that reads back as a value that was never written, unless that empty
 *     cell reads back as exactly the written value;</li>
 * <li>the documented behaviour of a {@code byte[]} row key held by a value wrapper, and of {@code has(...)} for an escaped
 *     legacy-text version.</li>
 * </ul>
 */
class HBaseFix20261214Test extends TestBase {

    private static final byte[] ROW = Bytes.toBytes("r1");
    private static final String QUALIFIER = "value"; // the T value of Box<T>
    private static final byte[] ONE_TWO = { 1, 2 };
    // a version without a value, as abacus-common up to 7.8.7 and since 7.8.8 wrote it inside a JSON string
    private static final String OLD_NULL = "null";
    private static final String MARKER_EMPTY = "\\\\~abacus-hbase-column:v1~R";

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

    // a cell with the default (latest) timestamp of a Put gets a real one, as the server would give it
    private static Result stored(final List<Cell> cells) {
        final List<Cell> result = new ArrayList<>();

        for (final Cell c : cells) {
            result.add(new KeyValue(ROW, CellUtil.cloneFamily(c), CellUtil.cloneQualifier(c), c.getTimestamp() == Long.MAX_VALUE ? 1L : c.getTimestamp(),
                    CellUtil.cloneValue(c)));
        }

        result.sort(CellComparator.getInstance());
        return Result.create(result);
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

    // the key a version is held under in the versioned map of `family` (its declared key type made of the version)
    private static Object expectedKey(final String family, final long version) {
        return switch (family) {
            case "s", "h" -> String.valueOf(version);
            case "d" -> (double) version;
            case "t" -> new Date(version);
            default -> version;
        };
    }

    // version -> held bytes ("<empty>" for an empty wrapper) of the versioned map read from one legacy cell of `family`; checks
    // that each version is held under its key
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

    private static Map<Long, String> expected(final Object... versionAndText) {
        final Map<Long, String> map = new TreeMap<>();

        for (int i = 0; i < versionAndText.length; i += 2) {
            map.put(((Number) versionAndText[i]).longValue(), (String) versionAndText[i + 1]);
        }

        return map;
    }

    // {k1: "5:[1, 2]", k2: "3:<no value>"}, with the keys given as JSON strings
    private static byte[] legacyMapText(final String jsonKey1, final String jsonKey2, final String noValue) {
        return Bytes.toBytes("{" + jsonKey1 + ": \"5:[1, 2]\", " + jsonKey2 + ": \"3:" + noValue + "\"}");
    }

    /**
     * The legacy one-text cell of a versioned map property whose keys are not {@code Long} (as earlier versions wrote it with
     * any abacus-common from 7.8.7 to 8.3.5, which all render these keys the same way) is read as the versions it holds, in both
     * spellings of a version without a value, each under its version converted to the declared key type. Earlier code accepted
     * only keys that are the text of a long, so each of these cells was read as ONE made-up version at the cell's timestamp
     * holding the bytes of the text.
     */
    @Test
    void legacyMapCellWithKeysOfAnyTypeReadsAsItsVersions() {
        final String[][] keys = { //
                { "s", "\"a\"", "\"b\"" }, //
                { "s", "\"x:null\"", "\"b:null\"" }, // keys ending like a version without a value
                { "s", "\"q\\\"x\"", "\"b\\\\s\"" }, // escaped quote and backslash
                { "s", "\"é\"", "\"中\"" }, // not ASCII
                { "s", "\"\"", "\"b\"" }, //
                { "s", "\"{\\\"5\\\": \\\"5:[1]\\\"}\"", "\"]\"" }, // a key that looks like legacy text itself
                { "s", "\"t\\tn\\n\"", "\"b\"" }, // escaped control characters
                { "h", "\"a\"", "\"b\"" }, //
                { "d", "\"1.5\"", "\"2.0\"" }, //
                { "t", "\"2023-11-14T22:13:20Z\"", "\"1970-01-01T00:00:00Z\"" }, //
                { "l", "\"5\"", "\"3\"" } };

        for (final String[] k : keys) {
            for (final String noValue : List.of(OLD_NULL, MARKER_EMPTY)) {
                final byte[] text = legacyMapText(k[1], k[2], noValue);

                assertEquals(expected(5, "\\x01\\x02", 3, "<empty>"), readKeyed(k[0], text), Bytes.toString(text));
            }
        }

        // The declared key type still decides: a key that is no text of it, or not as abacus-common renders it, is no such
        // cell, and the cell is one version of its bytes.
        for (final String[] k : new String[][] { { "l", "\"a\"", "\"b\"" }, { "d", "\"1.50\"", "\"2.0\"" },
                { "t", "\"2023-11-14 22:13:20\"", "\"1970-01-01T00:00:00Z\"" } }) {
            final byte[] text = legacyMapText(k[1], k[2], MARKER_EMPTY);

            assertEquals(expected(100, Bytes.toStringBinary(text)), readKeyed(k[0], text), Bytes.toString(text));
        }

        // A key type no version converts to fails the read, legacy cell or not.
        for (final String[] k : new String[][] { { "b", "\"true\"", "\"false\"" }, { "e", "\"SECONDS\"", "\"DAYS\"" },
                { "ld", "\"2024-01-02\"", "\"1999-12-31\"" }, { "c", "\"c\"", "\"\\\"\"" } }) {
            final byte[] text = legacyMapText(k[1], k[2], MARKER_EMPTY);
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> readKeyed(k[0], text));

            assertTrue(e.getMessage().contains("'value'") && e.getMessage().contains("Unsupported key type"), e.getMessage());
        }
    }

    /**
     * An array whose bytes are exactly such legacy map text is written escaped (as the text of its bytes), so that it reads back as
     * that one array at its own version and not as the versions the text names; any other array is written raw.
     */
    @Test
    void arrayEqualToLegacyMapTextWithNonLongKeysIsWrittenEscapedAndRoundTrips() {
        final List<byte[]> legacyTexts = List.of(legacyMapText("\"a\"", "\"b\"", OLD_NULL), legacyMapText("\"x:null\"", "\"b\"", MARKER_EMPTY),
                Bytes.toBytes("{\"é\": \"5:[1, 2]\"}"));
        final List<byte[]> ordinary = List.of(Bytes.toBytes("{\"a\": 1}"), Bytes.toBytes("{\"a\": \"5:[1, 2]\""), Bytes.toBytes("{\"a\":\"5:[1, 2]\"}"));

        for (final byte[] array : legacyTexts) {
            final KeyedBoxes entity = new KeyedBoxes();
            entity.setId("r1");
            final Map<String, HBaseColumn<Optional<byte[]>>> map = new LinkedHashMap<>();
            map.put("k", HBaseColumn.valueOf(Optional.of(array), 9L));
            entity.setStrings(Box.of(map));

            final List<Cell> cells = cellsOf(AnyPut.create(entity));

            assertEquals(1, cells.size());
            assertArrayEquals(Bytes.toBytes(N.stringOf(array)), CellUtil.cloneValue(cells.get(0)), Bytes.toString(array));
            assertEquals(expected(9, Bytes.toStringBinary(array)), readKeyed("s", Result.create(cells)), Bytes.toString(array));
        }

        for (final byte[] array : ordinary) {
            final KeyedBoxes entity = new KeyedBoxes();
            entity.setId("r1");
            entity.setStrings(Box.of(Map.of("k", HBaseColumn.valueOf(Optional.of(array), 9L))));

            final List<Cell> cells = cellsOf(AnyPut.create(entity));

            assertArrayEquals(array, CellUtil.cloneValue(cells.get(0)), Bytes.toString(array));
        }
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // A present wrapper holding an empty one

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
        // the empty cell would read back as something else: skipped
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
        // the empty cell reads back as the written value: written
        private Optional<Optional<byte[]>> optOptBytes;
        private Holder<Optional<byte[]>> holderOptBytes;
        private Optional<Holder<byte[]>> optHolderBytes;
        private u.Nullable<Optional<byte[]>> nullableOptBytes;
        private Optional<Optional<Optional<byte[]>>> optOptOptBytesInnermost;
        private Optional<Optional<Integer>> optOptInteger;
        private Optional<OptionalInt> optOptionalInt;
        // a value at the innermost level: written as before
        private Optional<Optional<String>> optOptEmptyString;
    }

    private static final List<String> SKIPPED = List.of("optOptString", "optHolderString", "nullableOptString", "holderOptString", "uoptNullableString",
            "optOptOptString", "optOptBuffer", "optOptOptBytesMiddle", "object", "optObject");

    // nested wrappers rendered with their classes and presence at every level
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

    /**
     * A present wrapper holding an empty one is skipped like an empty wrapper when its empty cell would read back as a value that
     * was never written (a present empty {@code String} or {@code ByteBuffer}, or a present wrapper where an empty one was
     * written). Earlier code skipped only an OUTERMOST empty wrapper and wrote all of these as empty cells. Where the empty cell
     * reads back as exactly the written value (the empty wrapper is the innermost one, over {@code byte[]} or a type that reads an
     * empty cell as no value), the cell is still written.
     */
    @Test
    void presentWrapperHoldingAnEmptyOneIsSkippedUnlessItsEmptyCellReadsBackAsIt() {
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
            if (!propInfo.name.equals("id") && !SKIPPED.contains(propInfo.name)) {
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

            if (SKIPPED.contains(propInfo.name)) {
                assertNull(readValue, propInfo.name);
            } else {
                assertEquals(shape(propInfo.getPropValue(entity)), shape(readValue), propInfo.name);
            }
        }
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

    /**
     * The same rule for a version of a versioned property (alone, in a collection or map, or bound to a generic nested bean's
     * {@code T}) and for a property of a nested bean. A version whose value is {@code null} is still written as an empty cell.
     */
    @Test
    void versionsAndNestedPropertiesHoldingAnEmptyWrapperFollowTheSameRule() {
        final VersionedEmpties entity = new VersionedEmpties();
        entity.setId("r1");
        entity.setStringColumn(HBaseColumn.valueOf(Optional.of(Optional.empty()), 5L));
        entity.setBytesColumn(HBaseColumn.valueOf(Optional.of(Optional.empty()), 5L));
        entity.setBytesColumnMiddle(HBaseColumn.valueOf(Optional.of(Optional.empty()), 5L));
        entity.setStringList(List.of(HBaseColumn.valueOf(Optional.of(Holder.of(null)), 5L), HBaseColumn.valueOf(Optional.of(Holder.of("x")), 6L)));
        final Map<Long, HBaseColumn<Optional<Optional<String>>>> stringMap = new TreeMap<>();
        stringMap.put(5L, HBaseColumn.valueOf(Optional.of(Optional.empty()), 5L));
        stringMap.put(6L, HBaseColumn.valueOf(Optional.of(Optional.of("y")), 6L));
        entity.setStringMap(stringMap);
        final Map<Long, HBaseColumn<Optional<Optional<byte[]>>>> bytesMap = new TreeMap<>();
        bytesMap.put(5L, HBaseColumn.valueOf(Optional.of(Optional.empty()), 5L));
        bytesMap.put(6L, HBaseColumn.valueOf(Optional.of(Optional.of(ONE_TWO)), 6L));
        entity.setBytesMap(bytesMap);
        entity.setNullValue(HBaseColumn.valueOf(null, 5L));
        final Inner inner = new Inner();
        inner.setText(Optional.of(Optional.empty()));
        inner.setBytes(Optional.of(Optional.empty()));
        entity.setInner(inner);
        entity.setGenericString(Box.of(HBaseColumn.valueOf(Optional.of(Optional.empty()), 7L)));
        entity.setGenericBytes(Box.of(HBaseColumn.valueOf(Optional.of(Optional.empty()), 7L)));
        entity.setGenericDirect(Box.of(Optional.of(Optional.empty())));

        final List<Cell> cells = cellsOf(AnyPut.create(entity));
        final List<String> written = new ArrayList<>();

        for (final Cell c : cells) {
            written.add(Bytes.toString(CellUtil.cloneFamily(c)) + ":" + Bytes.toString(CellUtil.cloneQualifier(c)) + "@" + c.getTimestamp() + "="
                    + Bytes.toStringBinary(CellUtil.cloneValue(c)));
        }

        assertEquals(List.of("b:bytesColumn@5=", "d:stringList@6=x", "e:stringMap@6=y", "f:bytesMap@6=\\x01\\x02", "f:bytesMap@5=", "g:nullValue@5=",
                "n:bytes@" + Long.MAX_VALUE + "=", "y:value@7="), written);

        final VersionedEmpties read = HBaseExecutor.toEntity(stored(cells), VersionedEmpties.class);

        assertNull(read.getStringColumn());
        assertEquals("5=Optional(Optional())", shape(read.getBytesColumn()));
        assertNull(read.getBytesColumnMiddle());
        assertEquals("[6=Optional(Holder(String'x'))]", shape(read.getStringList()));
        assertEquals("[6=Optional(Optional(String'y'))]", shape(read.getStringMap()));
        assertEquals("[5=Optional(Optional()), 6=Optional(Optional(bytes'\\x01\\x02'))]", shape(read.getBytesMap()));
        assertEquals(5L, read.getNullValue().version());
        assertEquals("Inner(null, Optional(Optional()))", shape(read.getInner()));
        assertNull(read.getGenericString());
        assertEquals("Box(7=Optional(Optional()))", shape(read.getGenericBytes()));
        assertNull(read.getGenericDirect());
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Documented behaviour

    /**
     * A {@code byte[]} row key held by a present value wrapper is passed through like a bare one: the operation references the
     * caller's array (as the {@code AnyPut.of(Object, boolean)} and {@code AnyGet.of(Object)} documentation says).
     */
    @Test
    void wrappedByteArrayRowKeyIsTheCallersArray() {
        final byte[] key = Bytes.toBytes("row1");

        assertSame(key, AnyPut.of(Optional.of(key), true).getRow());
        assertSame(key, AnyPut.of(Holder.of(u.Nullable.of(key)), 5L, true).getRow());
        assertSame(key, AnyGet.of(Optional.of(key)).getRow());
    }

    @Data
    @NoArgsConstructor
    public static class SingleBytesBox {
        @Id
        private String id;
        @ColumnFamily("s")
        private Box<HBaseColumn<Optional<byte[]>>> single;
    }

    /**
     * A version whose array is exactly the property's legacy one-cell text is queued escaped, so {@code has} finds it by the
     * escaped bytes only (as the {@code AnyMutation.has(String, String, Object)} documentation says).
     */
    @Test
    void hasFindsAnEscapedLegacyTextVersionByItsEscapedBytes() {
        final byte[] array = Bytes.toBytes("5:[1, 2]");
        final SingleBytesBox entity = new SingleBytesBox();
        entity.setId("r1");
        entity.setSingle(Box.of(HBaseColumn.valueOf(Optional.of(array), 7L)));

        final AnyPut put = AnyPut.create(entity);

        assertFalse(put.has("s", QUALIFIER, 7L, Optional.of(array)));
        assertFalse(put.has("s", QUALIFIER, 7L, (Object) array));
        assertTrue(put.has("s", QUALIFIER, 7L, (Object) Bytes.toBytes(N.stringOf(array))));
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Keys of a versioned map property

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
        private Box<Map<Integer, HBaseColumn<String>>> generic;
    }

    private static final long[] VERSIONS = { 9L, 10L, 100L };

    private static void addCells(final List<Cell> cells, final String family, final String qualifier, final long... versions) {
        for (final long version : versions) {
            cells.add(new KeyValue(ROW, Bytes.toBytes(family), Bytes.toBytes(qualifier), version, Bytes.toBytes("v" + version)));
        }
    }

    // every version held under the key `key` makes of it (equal, and of the same class), with its own value
    private static void assertKeys(final Map<?, ? extends HBaseColumn<?>> map, final LongFunction<Object> key, final String label) {
        assertEquals(VERSIONS.length, map.size(), label);

        for (final Map.Entry<?, ? extends HBaseColumn<?>> entry : map.entrySet()) {
            final long version = entry.getValue().version();
            final Object expectedKey = key.apply(version);

            assertEquals(expectedKey, entry.getKey(), label);
            assertSame(expectedKey.getClass(), entry.getKey().getClass(), label);
            assertEquals("v" + version, entry.getValue().value(), label);
        }
    }

    /**
     * Each version of a versioned map property is held under its version converted to the declared key type, in every read path
     * (top-level property, nested bean, generic nested bean), and a sorted map keeps its entries in version order, also with
     * {@code String} keys. Earlier code put every version under a {@code Long} key whatever the declared key type (heap
     * pollution).
     */
    @Test
    void versionedMapKeysAreTheVersionsConvertedToTheDeclaredKeyType() {
        final List<Cell> cells = new ArrayList<>();

        for (final PropInfo propInfo : ParserUtil.getBeanInfo(VersionKeys.class).propInfoList) {
            if (propInfo.jsonXmlType.isMap()) {
                addCells(cells, "f", propInfo.name, VERSIONS);
            }
        }

        addCells(cells, "n", "texts", VERSIONS);
        addCells(cells, "g", QUALIFIER, VERSIONS);

        final VersionKeys read = HBaseExecutor.toEntity(result(cells.toArray(new Cell[0])), VersionKeys.class);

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

        assertEquals(VERSIONS.length, read.getCalendars().size());

        for (final Map.Entry<Calendar, HBaseColumn<String>> entry : read.getCalendars().entrySet()) {
            final GregorianCalendar calendar = assertInstanceOf(GregorianCalendar.class, entry.getKey());

            assertEquals(entry.getValue().version(), calendar.getTimeInMillis());
            assertEquals(0, calendar.getTimeZone().getRawOffset());
        }

        // sorted maps keep version order, also with String keys ("10" sorts before "9" as text)
        final List<String> versionOrder = List.of("9", "10", "100");

        for (final SortedMap<String, HBaseColumn<String>> sorted : List.of(read.getTreeStrings(), read.getSortedStrings(), read.getNavigableStrings(),
                read.getSkipListStrings(), read.getConcurrentNavigableStrings())) {
            assertEquals(versionOrder, new ArrayList<>(sorted.keySet()));
            assertKeys(sorted, String::valueOf, "sorted");
        }

        assertEquals(List.of(9, 10, 100), new ArrayList<>(read.getTreeInts().keySet()));

        // the String order puts other text after the version texts and keeps it consistent with equals
        final TreeMap<String, HBaseColumn<String>> treeStrings = read.getTreeStrings();
        treeStrings.put("x", HBaseColumn.valueOf("x", 1L));
        treeStrings.put("-5", HBaseColumn.valueOf("y", 1L));
        treeStrings.put("010", HBaseColumn.valueOf("z", 1L));
        treeStrings.put("99999999999999999999", HBaseColumn.valueOf("w", 1L));

        assertEquals(List.of("-5", "9", "10", "100", "010", "99999999999999999999", "x"), new ArrayList<>(treeStrings.keySet()));
    }

    @Test
    void versionOrderSurvivesSerializationAndDistinguishesNonCanonicalNumbers() throws Exception {
        final List<Cell> cells = new ArrayList<>();
        addCells(cells, "f", "treeStrings", VERSIONS);
        final var order = HBaseExecutor.toEntity(result(cells.toArray(new Cell[0])), VersionKeys.class).getTreeStrings().comparator();

        final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(order);
        }
        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            assertSame(order, in.readObject());
        }

        final TreeSet<String> keys = new TreeSet<>(order);
        keys.addAll(List.of("10", "9", "0", "-0", "-", "", "+1", "-9223372036854775809", "9223372036854775808", "-9223372036854775808", "9223372036854775807"));
        assertEquals(List.of("-9223372036854775808", "0", "9", "10", "9223372036854775807", "", "+1", "-", "-0", "-9223372036854775809", "9223372036854775808"),
                new ArrayList<>(keys));
    }

    /**
     * The keys of a versioned map are not written: each value is written at its own version, and reading the row back holds each
     * version under the key its declared key type makes of it.
     */
    @Test
    void writerIgnoresTheKeysOfAVersionedMap() {
        final VersionKeys entity = new VersionKeys();
        entity.setId("r1");
        final Map<String, HBaseColumn<String>> strings = new LinkedHashMap<>();
        strings.put("x", HBaseColumn.valueOf("a", 5L));
        strings.put("y", HBaseColumn.valueOf("b", 6L));
        entity.setStrings(strings);

        final List<Cell> cells = cellsOf(AnyPut.create(entity));
        final List<String> written = new ArrayList<>();

        for (final Cell c : cells) {
            written.add(Bytes.toString(CellUtil.cloneQualifier(c)) + "@" + c.getTimestamp() + "=" + Bytes.toString(CellUtil.cloneValue(c)));
        }

        assertEquals(List.of("strings@6=b", "strings@5=a"), written);

        final VersionKeys read = HBaseExecutor.toEntity(Result.create(cells), VersionKeys.class);

        assertEquals("a", read.getStrings().get("5").value());
        assertEquals("b", read.getStrings().get("6").value());
        assertEquals(2, read.getStrings().size());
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
        private Box<Map<Short, HBaseColumn<String>>> generic;
    }

    @Test
    void explicitVersionAtDoubleIntegerPrecisionLimitRoundTrips() {
        final long version = 1L << 53;
        final BadVersionKeys entity = new BadVersionKeys();
        entity.setId("r");
        entity.setDoubles(Map.of(0d, HBaseColumn.valueOf("value", version)));
        final BadVersionKeys read = HBaseExecutor.toEntity(Result.create(cellsOf(AnyPut.create(entity))), BadVersionKeys.class);

        assertEquals(java.util.Set.of((double) version), read.getDoubles().keySet());
        assertEquals("value", read.getDoubles().get((double) version).value());
    }

    private static void assertReadFails(final String family, final String qualifier, final long version, final String... messageParts) {
        final List<Cell> cells = new ArrayList<>();
        addCells(cells, family, qualifier, version);

        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> HBaseExecutor.toEntity(result(cells.toArray(new Cell[0])), BadVersionKeys.class));

        for (final String part : messageParts) {
            assertTrue(e.getMessage().contains(part), e.getMessage());
        }
    }

    /**
     * A version that the declared key type cannot hold exactly, or a key type no version converts to, fails the read with
     * {@link IllegalArgumentException} naming the property and the key type, instead of storing a key of the wrong class (or
     * letting two versions share a key). A version that fits reads as usual.
     */
    @Test
    void versionThatDoesNotFitTheKeyTypeOrUnsupportedKeyTypeFailsTheRead() {
        assertReadFails("f", "ints", 3_000_000_000L, "'ints'", "Integer", "does not fit");
        assertReadFails("f", "bytes", 200L, "'bytes'", "Byte", "does not fit");
        assertReadFails("f", "floats", 1_700_000_000_001L, "'floats'", "Float", "does not fit");
        assertReadFails("f", "doubles", (1L << 53) + 1, "'doubles'", "Double", "does not fit");
        assertReadFails("f", "doubles", Long.MAX_VALUE - 1, "'doubles'", "Double", "does not fit");
        assertReadFails("f", "booleans", 5L, "'booleans'", "Boolean", "Unsupported key type");
        assertReadFails("f", "uuids", 5L, "'uuids'", "UUID", "Unsupported key type");
        assertReadFails("f", "localDates", 0L, "'localDates'", "LocalDate", "Unsupported key type");
        assertReadFails("g", QUALIFIER, 40_000L, "'value'", "Short", "does not fit");

        final List<Cell> cells = new ArrayList<>();
        addCells(cells, "f", "ints", Integer.MAX_VALUE, Integer.MIN_VALUE & 0xFFFFFFFFL, 5L);
        addCells(cells, "f", "bytes", 127L);
        addCells(cells, "f", "floats", 1L << 40);
        addCells(cells, "f", "doubles", 1_700_000_000_001L);
        addCells(cells, "g", QUALIFIER, 32_767L);

        // Integer.MIN_VALUE & 0xFFFFFFFFL is 2^31, one past Integer.MAX_VALUE: it does not fit
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toEntity(result(cells.toArray(new Cell[0])), BadVersionKeys.class));

        cells.remove(1);

        final BadVersionKeys read = HBaseExecutor.toEntity(result(cells.toArray(new Cell[0])), BadVersionKeys.class);

        assertEquals(List.of(5, Integer.MAX_VALUE), new ArrayList<>(new TreeMap<>(read.getInts()).keySet()));
        assertEquals(Byte.valueOf((byte) 127), read.getBytes().keySet().iterator().next());
        assertEquals(Float.valueOf(1L << 40), read.getFloats().keySet().iterator().next());
        assertEquals(Double.valueOf(1_700_000_000_001L), read.getDoubles().keySet().iterator().next());
        assertEquals(Short.valueOf((short) 32_767), read.getGeneric().getValue().keySet().iterator().next());
        // an enum key type is named by its class
        assertReadFails("f", "units", 5L, "'units'", "java.util.concurrent.TimeUnit", "Unsupported key type", "Map<Long, ...>");
    }

    // An entity whose property `prop` holds one value "v<i>" per given version (HBaseColumn.valueOf(value), left to the server,
    // where the version is null). The map's keys are not written, so they are placeholders (0, 1, ...) of any class.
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
            Beans.setPropValue(entity, prop, Box.of(map));
        } else {
            Beans.setPropValue(entity, prop, map);
        }

        return entity;
    }

    private static void assertWriteFails(final BadVersionKeys entity, final String... messageParts) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> AnyPut.create(entity));

        for (final String part : messageParts) {
            assertTrue(e.getMessage().contains(part), e.getMessage());
        }

        // a batch with that entity is refused as a whole too
        final BadVersionKeys good = new BadVersionKeys();
        good.setId("r0");
        good.setLongs(Map.of(1L, HBaseColumn.valueOf("x", 1L)));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.create(List.of(good, entity)));
    }

    /**
     * The writer applies the reader's key rule, so it never writes a row that then fails to read: a versioned map value whose
     * version the declared key type cannot hold, every value of an unsupported key type, and a value left to the server (no
     * explicit version, stored at the current time) under an {@code Integer}, {@code Short}, {@code Byte} or {@code Float} key are
     * rejected before anything is written. Earlier code wrote all of them, and every later read of the row failed (the whole
     * entity lost). Explicit versions that fit, and {@code Long}, {@code Object}, {@code String} and {@code Double} keys with
     * server-assigned versions, are written and read back as before.
     */
    @Test
    void writerRejectsAVersionedMapValueItsKeyTypeCannotReadBack() {
        assertWriteFails(withMap("ints", 3_000_000_000L), "'ints'", "java.lang.Integer", "does not fit");
        assertWriteFails(withMap("ints", 5L, (Long) null), "'ints'", "java.lang.Integer", "left to the server", "Map<Long, ...>");
        assertWriteFails(withMap("shorts", (Long) null), "'shorts'", "java.lang.Short", "left to the server");
        assertWriteFails(withMap("bytes", 200L), "'bytes'", "java.lang.Byte", "does not fit");
        assertWriteFails(withMap("bytes", (Long) null), "'bytes'", "left to the server");
        assertWriteFails(withMap("floats", (Long) null), "'floats'", "java.lang.Float", "left to the server");
        assertWriteFails(withMap("floats", 1_700_000_000_001L), "'floats'", "does not fit");
        assertWriteFails(withMap("doubles", (1L << 53) + 1), "'doubles'", "java.lang.Double", "does not fit");
        assertWriteFails(withMap("booleans", 5L), "'booleans'", "java.lang.Boolean", "Unsupported key type", "Map<Long, ...>");
        assertWriteFails(withMap("units", (Long) null), "'units'", "java.util.concurrent.TimeUnit", "Unsupported key type");
        assertWriteFails(withMap("uuids", 1L), "'uuids'", "java.util.UUID", "Unsupported key type");
        assertWriteFails(withMap("localDates", 1L), "'localDates'", "java.time.LocalDate", "Unsupported key type");
        assertWriteFails(withMap("generic", 40_000L), "'value'", "java.lang.Short", "does not fit");

        // explicit versions that fit round-trip under their declared keys
        final BadVersionKeys fits = withMap("ints", 5L, 6L);
        fits.setBytes(withMap("bytes", 127L).getBytes());
        fits.setFloats(withMap("floats", 1L << 40).getFloats());
        fits.setGeneric(withMap("generic", 32_767L).getGeneric());

        final BadVersionKeys read = HBaseExecutor.toEntity(Result.create(cellsOf(AnyPut.create(fits))), BadVersionKeys.class);

        assertEquals("v0", read.getInts().get(5).value());
        assertEquals("v1", read.getInts().get(6).value());
        assertEquals("v0", read.getBytes().get((byte) 127).value());
        assertEquals("v0", read.getFloats().get((float) (1L << 40)).value());
        assertEquals("v0", read.getGeneric().getValue().get((short) 32_767).value());

        // keys that hold a current timestamp take a version left to the server
        final BadVersionKeys serverVersions = withMap("longs", (Long) null);
        serverVersions.setObjects(withMap("objects", (Long) null).getObjects());
        serverVersions.setStrings(withMap("strings", (Long) null).getStrings());
        serverVersions.setDoubles(withMap("doubles", (Long) null).getDoubles());

        final List<Cell> cells = cellsOf(AnyPut.create(serverVersions));

        assertEquals(4, cells.size());

        for (final Cell c : cells) {
            assertEquals(Long.MAX_VALUE, c.getTimestamp());
        }

        // as the server stores them (here at 1,700,000,000,001), they read back under their declared keys
        final List<Cell> stored = new ArrayList<>();

        for (final Cell c : cells) {
            stored.add(new KeyValue(ROW, CellUtil.cloneFamily(c), CellUtil.cloneQualifier(c), 1_700_000_000_001L, CellUtil.cloneValue(c)));
        }

        final BadVersionKeys readBack = HBaseExecutor.toEntity(result(stored.toArray(new Cell[0])), BadVersionKeys.class);

        assertEquals("v0", readBack.getLongs().get(1_700_000_000_001L).value());
        assertEquals("v0", readBack.getObjects().get(1_700_000_000_001L).value());
        assertEquals("v0", readBack.getStrings().get("1700000000001").value());
        assertEquals("v0", readBack.getDoubles().get(1_700_000_000_001d).value());
    }
}
