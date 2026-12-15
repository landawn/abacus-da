/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellComparator;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.da.hbase.HBaseExecutor.HBaseMapper;
import com.landawn.abacus.da.hbase.annotation.ColumnFamily;
import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.HBaseColumn;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.u;

import lombok.Data;
import lombok.NoArgsConstructor;

class HBaseReview20261120Test extends TestBase {

    private static final byte[] BIN = { (byte) 0xFE, 0x00, 0x41 };

    /**
     * A present {@code java.util.Optional}, {@code u.Optional}, {@code u.Nullable} or {@code Holder} (also nested) of a
     * {@code byte[]} or {@code ByteBuffer} converts as the bytes it holds, wherever a value becomes bytes: a row key, an attribute,
     * a cell value and a {@code has(...)} value. Before, {@code Optional.of(bytes)} became the text {@code "[-2, 0, 65]"} and
     * {@code Optional.of(buffer)} an empty array (an empty row key: "Row length is 0").
     */
    @Test
    public void testPresentWrappersOfBinaryConvertAsTheHeldBytes() {
        final List<Supplier<Object>> wrappers = List.of( //
                () -> Optional.of(BIN.clone()), //
                () -> Optional.of(ByteBuffer.wrap(BIN.clone())), //
                () -> u.Optional.of(BIN.clone()), //
                () -> u.Nullable.of(ByteBuffer.wrap(BIN.clone())), //
                () -> Holder.of(BIN.clone()), //
                () -> Optional.of(Holder.of(u.Optional.of(ByteBuffer.wrap(BIN.clone())))));

        for (final Supplier<Object> wrapper : wrappers) {
            final String label = String.valueOf(wrapper.get());

            assertArrayEquals(BIN, HBaseExecutor.toValueBytes(wrapper.get()), label);
            assertArrayEquals(BIN, HBaseExecutor.toRowKeyBytes(wrapper.get()), label);
            assertArrayEquals(BIN, AnyPut.of(wrapper.get()).getRow(), label);
            assertArrayEquals(BIN, AnyGet.of(wrapper.get()).getRow(), label);
            assertArrayEquals(BIN, AnyDelete.of(wrapper.get()).getRow(), label);
            assertArrayEquals(BIN, AnyScan.create().withStartRow(wrapper.get()).getStartRow(), label);
            assertArrayEquals(BIN, AnyGet.of("r").setAttribute("k", wrapper.get()).getAttribute("k"), label);

            final AnyPut put = AnyPut.of("r").addColumn("cf", "q", wrapper.get());
            assertArrayEquals(BIN, CellUtil.cloneValue(put.get("cf", "q").get(0)), label);
            assertTrue(put.has("cf", "q", wrapper.get()), label);
            assertTrue(put.has("cf", "q", BIN), label);

            final AnyAppend append = AnyAppend.of("r").addColumn("cf", "q", wrapper.get());
            assertArrayEquals(BIN, CellUtil.cloneValue(append.get("cf", "q").get(0)), label);
        }

        // the buffer's position is left alone, as for a bare ByteBuffer
        final ByteBuffer buffer = ByteBuffer.wrap(BIN.clone());
        HBaseExecutor.toValueBytes(Optional.of(buffer));
        assertEquals(0, buffer.position());

        // other held values convert as before (their string form), and an empty wrapper still has no bytes
        assertEquals("12", Bytes.toString(HBaseExecutor.toValueBytes(Optional.of(12))));
        assertEquals("abc", Bytes.toString(HBaseExecutor.toValueBytes(Holder.of(Optional.of("abc")))));
        assertEquals("[1, 2]", Bytes.toString(HBaseExecutor.toValueBytes(u.Nullable.of(List.of(1, 2)))));
        assertEquals("3", Bytes.toString(HBaseExecutor.toValueBytes(u.OptionalInt.of(3))));
        assertNull(HBaseExecutor.toValueBytes(Optional.empty()));
        assertNull(HBaseExecutor.toValueBytes(Optional.of(Optional.empty())));
        assertNull(HBaseExecutor.toValueBytes(u.Nullable.of((Object) null)));
        assertNull(HBaseExecutor.toValueBytes(Holder.of(null)));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.of(Optional.of(Optional.empty())));

        // an operation held by a wrapper is still rejected as a row key
        assertThrows(IllegalArgumentException.class, () -> AnyGet.of(Optional.of(new Get(BIN.clone()))));
    }

    @Data
    @NoArgsConstructor
    public static class R20Blob {
        @Id
        private Optional<byte[]> id;

        @ColumnFamily("f")
        private Optional<byte[]> optBytes;

        @ColumnFamily("f")
        private Optional<ByteBuffer> optBuffer;

        @ColumnFamily("f")
        private u.Optional<byte[]> wrappedBytes;

        @ColumnFamily("f")
        private u.Nullable<ByteBuffer> nullableBuffer;

        @ColumnFamily("f")
        private Holder<byte[]> holderBytes;

        @ColumnFamily("f")
        private Optional<Optional<byte[]>> nested;

        @ColumnFamily("f")
        private Optional<byte[]> emptyBytes;

        @ColumnFamily("f")
        private Optional<byte[]> absent;

        @ColumnFamily("f")
        private Optional<String> text;

        @ColumnFamily("f")
        private List<HBaseColumn<Holder<byte[]>>> versions;
    }

    /**
     * An entity's {@code Optional<byte[]>}, {@code Optional<ByteBuffer>}, {@code u.Optional}, {@code u.Nullable}, {@code Holder}
     * and nested-wrapper binary properties (and a versioned {@code HBaseColumn<Holder<byte[]>>} one, and an {@code Optional<byte[]>}
     * row key) are written as the held raw bytes and read back as them. Before, the byte[] ones were written as their text
     * ({@code "[-2, 0, 65]"}), the ByteBuffer ones as an EMPTY cell (read back as an empty buffer), and the row key read back as an
     * {@code Optional<String>} of that text.
     */
    @Test
    public void testEntityBinaryWrapperPropertiesRoundTripAsRawBytes() throws Exception {
        final R20Blob blob = new R20Blob();
        blob.setId(Optional.of(BIN.clone()));
        blob.setOptBytes(Optional.of(BIN.clone()));
        blob.setOptBuffer(Optional.of(ByteBuffer.wrap(BIN.clone())));
        blob.setWrappedBytes(u.Optional.of(BIN.clone()));
        blob.setNullableBuffer(u.Nullable.of(ByteBuffer.wrap(BIN.clone())));
        blob.setHolderBytes(Holder.of(BIN.clone()));
        blob.setNested(Optional.of(Optional.of(BIN.clone())));
        blob.setEmptyBytes(Optional.of(new byte[0]));
        blob.setAbsent(Optional.empty());
        blob.setText(Optional.of("t"));
        blob.setVersions(List.of(HBaseColumn.valueOf(Holder.of(BIN.clone()), 3L), HBaseColumn.valueOf(Holder.of(new byte[] { 9 }), 4L)));

        final Put put = AnyPut.create(blob).val();
        assertArrayEquals(BIN, put.getRow());

        final List<Cell> cells = new ArrayList<>();
        put.getFamilyCellMap().values().forEach(cells::addAll);
        cells.sort(CellComparator.getInstance());

        final List<String> written = new ArrayList<>();

        for (final Cell cell : cells) {
            written.add(Bytes.toString(CellUtil.cloneQualifier(cell)) + "=" + Bytes.toStringBinary(CellUtil.cloneValue(cell)));
        }

        // absent (an empty Optional) writes no cell; a wrapped empty array keeps its old text form "[]"
        assertEquals(List.of("emptyBytes=[]", "holderBytes=\\xFE\\x00A", "nested=\\xFE\\x00A", "nullableBuffer=\\xFE\\x00A", "optBuffer=\\xFE\\x00A",
                "optBytes=\\xFE\\x00A", "text=t", "versions=\\x09", "versions=\\xFE\\x00A", "wrappedBytes=\\xFE\\x00A"), written);

        final R20Blob read = HBaseExecutor.toEntity(Result.create(cells), R20Blob.class);

        assertArrayEquals(BIN, read.getId().get());
        assertArrayEquals(BIN, read.getOptBytes().get());
        assertEquals(ByteBuffer.wrap(BIN), read.getOptBuffer().get());
        assertArrayEquals(BIN, read.getWrappedBytes().get());
        assertEquals(ByteBuffer.wrap(BIN), read.getNullableBuffer().get());
        assertArrayEquals(BIN, read.getHolderBytes().value());
        assertArrayEquals(BIN, read.getNested().get().get());
        assertArrayEquals(new byte[0], read.getEmptyBytes().get());
        assertNull(read.getAbsent());
        assertEquals(Optional.of("t"), read.getText());
        assertEquals(2, read.getVersions().size());
        assertEquals(4L, read.getVersions().get(0).version());
        assertArrayEquals(new byte[] { 9 }, read.getVersions().get(0).value().value());
        assertEquals(3L, read.getVersions().get(1).version());
        assertArrayEquals(BIN, read.getVersions().get(1).value().value());
    }

    @Data
    @NoArgsConstructor
    public static class R20Legacy {
        @Id
        private String id;

        @ColumnFamily("f")
        private Optional<byte[]> optBytes;

        @ColumnFamily("f")
        private Holder<byte[]> holderBytes;

        @ColumnFamily("f")
        private Optional<Optional<byte[]>> nested;

        @ColumnFamily("f")
        private HBaseColumn<u.Nullable<byte[]>> versioned;

        @ColumnFamily("f")
        private Optional<ByteBuffer> optBuffer;

        @ColumnFamily("f")
        private byte[] raw;

        @ColumnFamily("n")
        private R20Inner inner;
    }

    @Data
    @NoArgsConstructor
    public static class R20Inner {
        private Optional<byte[]> payload;
    }

    private static R20Legacy readLegacy(final String... qualifierAndText) throws Exception {
        final List<Cell> cells = new ArrayList<>();

        for (int i = 0; i < qualifierAndText.length; i += 2) {
            final String family = "payload".equals(qualifierAndText[i]) ? "n" : "f";
            cells.add(new KeyValue(Bytes.toBytes("r"), Bytes.toBytes(family), Bytes.toBytes(qualifierAndText[i]), 7L, Bytes.toBytes(qualifierAndText[i + 1])));
        }

        cells.sort(CellComparator.getInstance());

        return HBaseExecutor.toEntity(Result.create(cells), R20Legacy.class);
    }

    /**
     * Cells that earlier versions wrote for a value-wrapped {@code byte[]} property (the array's {@code N.stringOf} text) still
     * read back as that array, for plain, nested, versioned and nested-bean properties. Without the fallback, the raw-bytes read
     * returned the text's bytes. (Earlier versions, which wrote and read the text form, reads these legacy cells the same way; only the last
     * part, a raw cell this version writes, fails there.)
     */
    @Test
    public void testLegacyTextCellsOfWrappedByteArraysStillReadBack() throws Exception {
        final R20Legacy read = readLegacy("optBytes", "[-2, 0, 65]", "holderBytes", "[127, -128]", "nested", "[1]", "versioned", "[5, 6]", "payload", "[3, 4]",
                "raw", "[1, 2]");

        assertArrayEquals(BIN, read.getOptBytes().get());
        assertArrayEquals(new byte[] { 127, -128 }, read.getHolderBytes().value());
        assertArrayEquals(new byte[] { 1 }, read.getNested().get().get());
        assertArrayEquals(new byte[] { 5, 6 }, read.getVersioned().value().get());
        assertEquals(7L, read.getVersioned().version());
        assertArrayEquals(new byte[] { 3, 4 }, read.getInner().getPayload().get());
        // a bare byte[] property was always stored raw: its cell is never decoded as text
        assertArrayEquals(Bytes.toBytes("[1, 2]"), read.getRaw());

        // the old text of an empty array
        assertArrayEquals(new byte[0], readLegacy("optBytes", "[]").getOptBytes().get());

        // what this version writes for the same values reads back too
        final R20Legacy written = new R20Legacy();
        written.setId("r");
        written.setOptBytes(Optional.of(new byte[] { 1, 2 }));
        final List<Cell> cells = new ArrayList<>();
        AnyPut.create(written).val().getFamilyCellMap().values().forEach(cells::addAll);
        assertArrayEquals(new byte[] { 1, 2 }, CellUtil.cloneValue(cells.get(0)));
        assertArrayEquals(new byte[] { 1, 2 }, HBaseExecutor.toEntity(Result.create(cells), R20Legacy.class).getOptBytes().get());
    }

    /**
     * The legacy-text fallback is strict: a cell that is not exactly the {@code N.stringOf} text of a {@code byte[]} is read as raw
     * bytes, and a wrapper of {@code ByteBuffer} never decodes text (earlier versions never wrote text for one). (Earlier versions parsed every
     * cell as text, so {@code "[1,2]"} read back as {@code {1, 2}} there.)
     */
    @Test
    public void testNonLegacyAsciiCellsOfWrappedByteArraysReadAsRawBytes() throws Exception {
        for (final String text : List.of("[1,2]", "[999]", "[128]", "[-129]", "[007]", "[-0]", "[ 1]", "[1, 2", "1, 2]", "[1, 2] ", "[a]", "[1,  2]", "[1, 2,]",
                "[+1]", "[1234]", "[-]", "[, 1]", "[1, , 2]", "[]]", "[[]", "[0x1]", "[10, 01]")) {
            assertArrayEquals(Bytes.toBytes(text), readLegacy("optBytes", text).getOptBytes().get(), text);
        }

        assertEquals(ByteBuffer.wrap(Bytes.toBytes("[1, 2]")), readLegacy("optBuffer", "[1, 2]").getOptBuffer().get());

        assertArrayEquals(new byte[] { -128, 0, 127, -1, 10 }, readLegacy("optBytes", "[-128, 0, 127, -1, 10]").getOptBytes().get());

        // non-ASCII bytes between brackets
        final byte[] binary = { '[', (byte) 0xB9, ']' };
        final List<Cell> cells = List.of(new KeyValue(Bytes.toBytes("r"), Bytes.toBytes("f"), Bytes.toBytes("optBytes"), binary));
        assertArrayEquals(binary, HBaseExecutor.toEntity(Result.create(cells), R20Legacy.class).getOptBytes().get());
    }

    @Data
    @NoArgsConstructor
    public static class R20EmptyInner {
        @Id
        private String id;

        @ColumnFamily("f")
        private Optional<Optional<byte[]>> optOfEmpty;

        @ColumnFamily("f")
        private Holder<Optional<byte[]>> holderOfEmpty;

        @ColumnFamily("f")
        private HBaseColumn<Holder<byte[]>> nullVersion;

        @ColumnFamily("f")
        private Optional<byte[]> emptyArray;

        @ColumnFamily("f")
        private Holder<byte[]> holderOfEmptyArray;
    }

    /**
     * An empty INNER wrapper round-trips as in earlier versions: {@code Optional.of(Optional.empty())}, {@code Holder.of(Optional.empty())} and
     * a {@code HBaseColumn<Holder<byte[]>>} with a null value are written as an empty cell, which reads back as the empty inner
     * wrapper (not as a present empty array), while a wrapped empty array is written as {@code "[]"}, as before, and reads back as
     * itself. (Passes on earlier versions, which behaved the same; it failed on the first raw-bytes version of this change, which read those
     * empty cells as present empty arrays.)
     */
    @Test
    public void testEmptyInnerWrappersAndWrappedEmptyArraysRoundTrip() throws Exception {
        final R20EmptyInner entity = new R20EmptyInner();
        entity.setId("r");
        entity.setOptOfEmpty(Optional.of(Optional.empty()));
        entity.setHolderOfEmpty(Holder.of(Optional.empty()));
        entity.setNullVersion(HBaseColumn.valueOf(null, 5L));
        entity.setEmptyArray(Optional.of(new byte[0]));
        entity.setHolderOfEmptyArray(Holder.of(new byte[0]));

        final List<Cell> cells = new ArrayList<>();
        AnyPut.create(entity).val().getFamilyCellMap().values().forEach(cells::addAll);
        cells.sort(CellComparator.getInstance());

        final List<String> written = new ArrayList<>();

        for (final Cell cell : cells) {
            written.add(Bytes.toString(CellUtil.cloneQualifier(cell)) + "=" + Bytes.toString(CellUtil.cloneValue(cell)));
        }

        assertEquals(List.of("emptyArray=[]", "holderOfEmpty=", "holderOfEmptyArray=[]", "nullVersion=", "optOfEmpty="), written);

        final R20EmptyInner read = HBaseExecutor.toEntity(Result.create(cells), R20EmptyInner.class);

        assertEquals(Optional.of(Optional.empty()), read.getOptOfEmpty());
        assertTrue(read.getHolderOfEmpty().value().isEmpty());
        assertEquals(5L, read.getNullVersion().version());
        assertNull(read.getNullVersion().value().value());
        assertArrayEquals(new byte[0], read.getEmptyArray().get());
        assertArrayEquals(new byte[0], read.getHolderOfEmptyArray().value());

        // the same conversion everywhere: a wrapped empty array is "[]", a bare one stays empty
        assertEquals("[]", Bytes.toString(HBaseExecutor.toValueBytes(Optional.of(new byte[0]))));
        assertEquals(0, HBaseExecutor.toValueBytes(new byte[0]).length);
        assertEquals(0, HBaseExecutor.toValueBytes(Optional.of(ByteBuffer.allocate(0))).length);
        assertNull(HBaseExecutor.toRowKeyBytes(Optional.of(Optional.empty())));
    }

    /**
     * A legacy text cell of a large wrapped array (100,000 elements) reads back. A regex-based parser of that text recursed once per
     * element and threw StackOverflowError from a few thousand elements on (earlier versions, which parsed the text with abacus-common, reads it
     * too, but also parsed the non-canonical text below leniently, so that part fails there). A large ASCII cell that differs
     * from the canonical text in one separator is read as raw bytes.
     */
    @Test
    public void testLargeLegacyTextCellReadsBackAndLargeNonCanonicalTextStaysRaw() throws Exception {
        final byte[] large = new byte[100_000];

        for (int i = 0; i < large.length; i++) {
            large[i] = (byte) (i * 7);
        }

        final String text = com.landawn.abacus.util.N.stringOf(large);
        assertArrayEquals(large, readLegacy("optBytes", text).getOptBytes().get());
        assertArrayEquals(new byte[100_000], readLegacy("optBytes", com.landawn.abacus.util.N.stringOf(new byte[100_000])).getOptBytes().get());

        final int separator = text.indexOf(", ", text.length() / 2);
        final String nonCanonical = text.substring(0, separator) + "," + text.substring(separator + 2);
        assertArrayEquals(Bytes.toBytes(nonCanonical), readLegacy("optBytes", nonCanonical).getOptBytes().get());
    }

    @Data
    @NoArgsConstructor
    public static class R20LongKey {
        @Id
        private Optional<Long> key;

        @ColumnFamily("f")
        private String name;
    }

    @Data
    @NoArgsConstructor
    public static class R20HolderKey {
        @Id
        private Holder<Optional<Integer>> key;

        @ColumnFamily("f")
        private String name;
    }

    @Data
    @NoArgsConstructor
    public static class R20UOptionalKey {
        @Id
        private u.Optional<Long> key;

        @ColumnFamily("f")
        private String name;
    }

    @SuppressWarnings("rawtypes")
    @Data
    @NoArgsConstructor
    public static class R20RawOptionalKey {
        @Id
        private Optional key;

        @ColumnFamily("f")
        private String name;
    }

    private static <T> T roundTrip(final T entity, final Class<T> cls) throws Exception {
        final List<Cell> cells = new ArrayList<>();
        AnyPut.create(entity).val().getFamilyCellMap().values().forEach(cells::addAll);

        return HBaseExecutor.toEntity(Result.create(cells), cls);
    }

    /**
     * A value-wrapper row key reads back with its declared element type: an {@code Optional<Long>} key as {@code Optional<Long>},
     * not as an {@code Optional<String>} (heap pollution: ClassCastException where it is read, as in earlier versions), also nested and for
     * {@code u.Optional}. A raw {@code Optional} key, whose element type is unknown, still reads as an {@code Optional<String>}.
     */
    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void testWrapperRowKeysReadBackWithTheirElementType() throws Exception {
        final R20LongKey longKey = new R20LongKey();
        longKey.setKey(Optional.of(42L));
        longKey.setName("n");
        final Object longValue = ((Optional) roundTrip(longKey, R20LongKey.class).getKey()).get();
        assertEquals(Long.valueOf(42L), longValue);

        final R20HolderKey holderKey = new R20HolderKey();
        holderKey.setKey(Holder.of(Optional.of(7)));
        holderKey.setName("n");
        final Object holderValue = ((Holder) roundTrip(holderKey, R20HolderKey.class).getKey()).value();
        assertEquals(Optional.of(7), holderValue);

        final R20UOptionalKey uOptionalKey = new R20UOptionalKey();
        uOptionalKey.setKey(u.Optional.of(5L));
        uOptionalKey.setName("n");
        final Object uOptionalValue = ((u.Optional) roundTrip(uOptionalKey, R20UOptionalKey.class).getKey()).get();
        assertEquals(Long.valueOf(5L), uOptionalValue);

        final R20RawOptionalKey rawKey = new R20RawOptionalKey();
        rawKey.setKey(Optional.of(5L));
        rawKey.setName("n");
        assertEquals(Optional.of("5"), roundTrip(rawKey, R20RawOptionalKey.class).getKey());
    }

    /**
     * The family-map factories reject a row longer than {@link HConstants#MAX_ROW_LENGTH}, as every other factory does. Before,
     * HBase's {@code Mutation(byte[], long, NavigableMap)} constructor accepted it, and on such a delete {@code addFamily} of an
     * existing family cleared that family's cells before failing: a phantom whole-row delete (isEmpty() false, size() 0).
     */
    @Test
    public void testFamilyMapFactoriesRejectRowLongerThanMaxRowLength() {
        final byte[] tooLong = new byte[HConstants.MAX_ROW_LENGTH + 1];
        Arrays.fill(tooLong, (byte) 'r');
        final byte[] longest = Arrays.copyOf(tooLong, HConstants.MAX_ROW_LENGTH);

        final IllegalArgumentException deleteEx = assertThrows(IllegalArgumentException.class, () -> AnyDelete.of(tooLong, 1L, familyMap()));
        assertEquals("Row length 32768 is > 32767", deleteEx.getMessage());
        assertThrows(IllegalArgumentException.class, () -> AnyDelete.of(Optional.of(tooLong), 1L, familyMap()));
        assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of(tooLong, 1L, familyMap()));
        assertThrows(IllegalArgumentException.class, () -> AnyAppend.of(tooLong, 1L, familyMap()));

        // the same limit as the other factories
        assertThrows(IllegalArgumentException.class, () -> AnyDelete.of(tooLong));
        assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of(tooLong));
        assertThrows(IllegalArgumentException.class, () -> AnyAppend.of(tooLong));

        // the longest allowed row and the other argument checks are unchanged
        assertEquals(HConstants.MAX_ROW_LENGTH, AnyDelete.of(longest, 1L, familyMap()).getRow().length);
        assertEquals(HConstants.MAX_ROW_LENGTH, AnyIncrement.of(longest, 1L, familyMap()).getRow().length);
        assertEquals(HConstants.MAX_ROW_LENGTH, AnyAppend.of(longest, 1L, familyMap()).getRow().length);
        assertThrows(IllegalArgumentException.class, () -> AnyDelete.of(new byte[0], 1L, familyMap()));
        assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of((byte[]) null, 1L, familyMap()));
        assertThrows(IllegalArgumentException.class, () -> AnyAppend.of(Bytes.toBytes("r"), 1L, null));
    }

    private static NavigableMap<byte[], List<Cell>> familyMap() {
        return new TreeMap<>(Bytes.BYTES_COMPARATOR);
    }

    /**
     * Regression guard (correct before this change too): the {@code byte[]} overloads {@code addFamilyVersion(byte[], long)},
     * {@code addColumn(byte[], byte[])} and {@code addColumns(byte[], byte[])} remove the empty family entry a failed call (a family
     * over 127 bytes) added, and never touch a family that existed before the call.
     */
    @Test
    public void testDeleteByteArrayAddersLeaveNoEmptyFamilyAfterFailure() {
        final byte[] longFamily = new byte[Byte.MAX_VALUE + 1];
        Arrays.fill(longFamily, (byte) 'f');
        final byte[] q = Bytes.toBytes("q");

        final AnyDelete delete = AnyDelete.of("r");
        assertThrows(IllegalArgumentException.class, () -> delete.addFamilyVersion(longFamily, 5L));
        assertThrows(IllegalArgumentException.class, () -> delete.addColumn(longFamily, q));
        assertThrows(IllegalArgumentException.class, () -> delete.addColumns(longFamily, q));
        assertTrue(delete.isEmpty());
        assertEquals(0, delete.numFamilies());
        assertEquals(0, delete.size());

        // a family added before keeps its cells; a later failing call on another family leaves it alone
        delete.addColumn(Bytes.toBytes("cf"), q);
        assertThrows(IllegalArgumentException.class, () -> delete.addColumns(longFamily, q));
        assertEquals(1, delete.numFamilies());
        assertEquals(1, delete.size());
        assertTrue(delete.has("cf", "q"));
    }

    @Data
    @NoArgsConstructor
    public static class R20User {
        @Id
        private String id;

        @ColumnFamily("info")
        private String name;
    }

    /**
     * A {@code Table.exists(List)} that returns {@code null} (a mock's default, or a custom {@code Table}) is read as no results by
     * every list {@code exists} overload (executor, mapper, async), as before this change's rewrite of the conversion; it threw a
     * {@code NullPointerException} in between.
     */
    @Test
    public void testListExistsReadsNullFlagsAsNoResults() throws Exception {
        final Connection conn = mock(Connection.class);
        final Table table = mock(Table.class);
        when(conn.getTable(TableName.valueOf("users"))).thenReturn(table);
        when(table.exists(anyList())).thenReturn(null);

        final HBaseExecutor executor = new HBaseExecutor(conn);
        final List<Get> gets = List.of(new Get(Bytes.toBytes("u1")));

        assertEquals(List.of(), executor.exists("users", gets));
        assertEquals(List.of(), executor.exists("users", List.of(AnyGet.of("u1"))));

        final HBaseMapper<R20User, String> mapper = executor.mapper(R20User.class, "users", NamingPolicy.CAMEL_CASE);
        assertEquals(List.of(), mapper.exists(List.of("u1")));
        assertEquals(List.of(), mapper.exists(List.of(AnyGet.of("u1"))));

        final AsyncExecutor pool = new AsyncExecutor(1, 1, 30L, TimeUnit.SECONDS);
        final AsyncHBaseExecutor async = new AsyncHBaseExecutor(executor, pool);
        assertEquals(List.of(), async.exists("users", gets).get());

        // a real answer is still converted in order
        when(table.exists(anyList())).thenReturn(new boolean[] { true, false });
        assertEquals(List.of(true, false), executor.exists("users", List.of(new Get(Bytes.toBytes("u1")), new Get(Bytes.toBytes("u2")))));
    }

    @Data
    @NoArgsConstructor
    public static class R20OptBinKey {
        @Id
        private Optional<byte[]> id;

        @ColumnFamily("f")
        private Optional<byte[]> payload;
    }

    @Data
    @NoArgsConstructor
    public static class R20HolderBinKey {
        @Id
        private Holder<byte[]> id;

        @ColumnFamily("f")
        private Optional<byte[]> payload;
    }

    @Data
    @NoArgsConstructor
    public static class R20UOptionalBinKey {
        @Id
        private u.Optional<byte[]> id;

        @ColumnFamily("f")
        private Optional<byte[]> payload;
    }

    @Data
    @NoArgsConstructor
    public static class R20NullableBinKey {
        @Id
        private u.Nullable<byte[]> id;

        @ColumnFamily("f")
        private Optional<byte[]> payload;
    }

    @Data
    @NoArgsConstructor
    public static class R20NestedBinKey {
        @Id
        private Optional<Holder<u.Optional<byte[]>>> id;

        @ColumnFamily("f")
        private Optional<byte[]> payload;
    }

    // The byte[] a (possibly nested) value wrapper holds.
    private static byte[] heldBytes(final Object value) {
        Object held = value;

        while (!(held instanceof byte[])) {
            if (held instanceof Optional<?> optional) {
                held = optional.get();
            } else if (held instanceof u.Optional<?> optional) {
                held = optional.get();
            } else if (held instanceof u.Nullable<?> nullable) {
                held = nullable.get();
            } else if (held instanceof Holder<?> holder) {
                held = holder.value();
            } else {
                throw new AssertionError("not a wrapper of byte[]: " + held);
            }
        }

        return (byte[]) held;
    }

    /**
     * A row key typed as a wrapper of {@code byte[]} (any nesting: {@code Optional}, {@code Holder}, {@code u.Optional},
     * {@code u.Nullable}, {@code Optional<Holder<u.Optional<byte[]>>>}) reads the row's RAW bytes, never decoded from the legacy
     * {@code "[1, -2]"} text form, so writing the entity back ({@code AnyPut.create(entity)}, and the row a get or delete by that
     * key targets) addresses the row it was read from. In an intermediate version of this change the legacy-text fallback also ran on row keys: row
     * {@code "[1, -2]"} read as {@code {1, -2}}, and the write-back targeted row {@code \x01\xFE}, a second row (an update created
     * a new row, a delete deleted nothing). A CELL of such a property still decodes the legacy text (the {@code payload} column).
     */
    @Test
    public void testWrappedByteArrayRowKeysReadRawRowBytesAndWriteBackToTheSameRow() throws Exception {
        final List<Class<?>> classes = List.of(R20OptBinKey.class, R20HolderBinKey.class, R20UOptionalBinKey.class, R20NullableBinKey.class,
                R20NestedBinKey.class);
        final List<byte[]> rows = List.of(Bytes.toBytes("[1, -2]"), Bytes.toBytes("[1, 2]"), Bytes.toBytes("[]"), Bytes.toBytes("[-128, 0, 127]"),
                Bytes.toBytes("abc"), BIN.clone());

        for (final Class<?> cls : classes) {
            for (final byte[] row : rows) {
                final String label = cls.getSimpleName() + " row=" + Bytes.toStringBinary(row);
                final List<Cell> cells = List.of(new KeyValue(row, Bytes.toBytes("f"), Bytes.toBytes("payload"), 1L, Bytes.toBytes("[1, -2]")));

                final Object entity = HBaseExecutor.toEntity(Result.create(cells), cls);
                final Object id = com.landawn.abacus.util.Beans.getPropValue(entity, "id");

                assertArrayEquals(row, heldBytes(id), label);
                assertArrayEquals(row, AnyPut.create(entity).getRow(), label);
                assertArrayEquals(row, HBaseExecutor.toRowKeyBytes(id), label);
                assertArrayEquals(row, AnyDelete.of(id).getRow(), label);
                assertArrayEquals(row, AnyGet.of(id).getRow(), label);

                // the cell of the same entity keeps the legacy-text read
                assertArrayEquals(new byte[] { 1, -2 }, heldBytes(com.landawn.abacus.util.Beans.getPropValue(entity, "payload")), label);
            }
        }

        // the key's declared wrapper shape is kept
        final List<Cell> cells = List.of(new KeyValue(BIN.clone(), Bytes.toBytes("f"), Bytes.toBytes("payload"), 1L, BIN.clone()));
        final R20NestedBinKey nested = HBaseExecutor.toEntity(Result.create(cells), R20NestedBinKey.class);
        assertArrayEquals(BIN, nested.getId().get().value().get());
        assertTrue(HBaseExecutor.toEntity(Result.create(cells), R20HolderBinKey.class).getId() instanceof Holder);
        assertTrue(HBaseExecutor.toEntity(Result.create(cells), R20NullableBinKey.class).getId() instanceof u.Nullable);

        // a wrapped EMPTY array is no row key (it was the row "[]", colliding with a key holding the two bytes "[]"): it is
        // rejected like a bare empty byte[]; see HBaseExecutorFix20261121Test. The key holding the two bytes "[]" is that row.
        final R20OptBinKey emptyKey = new R20OptBinKey();
        emptyKey.setId(Optional.of(new byte[0]));
        emptyKey.setPayload(Optional.of(BIN.clone()));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.create(emptyKey));

        final R20OptBinKey bracketKey = new R20OptBinKey();
        bracketKey.setId(Optional.of(Bytes.toBytes("[]")));
        bracketKey.setPayload(Optional.of(BIN.clone()));
        final Put put = AnyPut.create(bracketKey).val();
        assertArrayEquals(Bytes.toBytes("[]"), put.getRow());
        final List<Cell> written = new ArrayList<>();
        put.getFamilyCellMap().values().forEach(written::addAll);
        final R20OptBinKey readBack = HBaseExecutor.toEntity(Result.create(written), R20OptBinKey.class);
        assertArrayEquals(Bytes.toBytes("[]"), readBack.getId().get());
        assertArrayEquals(put.getRow(), AnyPut.create(readBack).getRow());
    }
}
