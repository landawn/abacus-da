/*
 * Copyright (c) 2025, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellScanner;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.codec.Codec;
import org.apache.hadoop.hbase.codec.KeyValueCodec;
import org.apache.hadoop.hbase.shaded.protobuf.ProtobufUtil;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.MutationProto;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.MutationProto.MutationType;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.MockedConstruction;

import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.u.Nullable;

/**
 * Unit tests for {@link AnyDelete} (no live HBase), ordered to mirror {@code AnyDelete.java}.
 */
public class AnyDeleteTest extends TestBase {

    // Factory methods: of(...)

    @Test
    public void testOf_stringAndByteArrayRowKeys() {
        AnyDelete fromString = AnyDelete.of("row-1");
        assertNotNull(fromString);
        assertArrayEquals(Bytes.toBytes("row-1"), fromString.getRow());

        byte[] row = Bytes.toBytes("row-bytes");
        AnyDelete fromBytes = AnyDelete.of(row);
        assertArrayEquals(row, fromBytes.getRow());
    }

    @Test
    public void testOf_withTimestamp() {
        long ts = 1_700_000_000_000L;
        AnyDelete delete = AnyDelete.of("row-ts", ts);
        assertEquals(ts, delete.getTimestamp());
        assertArrayEquals(Bytes.toBytes("row-ts"), delete.getRow());
    }

    @Test
    public void testOf_withOffsetAndLength_andWithTimestamp() {
        AnyDelete sliced = AnyDelete.of("abcdefgh", 1, 3);
        assertArrayEquals(Bytes.toBytes("bcd"), sliced.getRow());

        long ts = 12345L;
        AnyDelete slicedTs = AnyDelete.of("abcdefgh", 0, 3, ts);
        assertArrayEquals(Bytes.toBytes("abc"), slicedTs.getRow());
        assertEquals(ts, slicedTs.getTimestamp());
    }

    @Test
    public void testOf_withTimestampAndFamilyMap_retainsMapAndChecksTimestamp() {
        final NavigableMap<byte[], List<Cell>> familyMap = new TreeMap<>(Bytes.BYTES_COMPARATOR);
        final AnyDelete delete = AnyDelete.of("row-fam", 99999L, familyMap);

        assertArrayEquals(Bytes.toBytes("row-fam"), delete.getRow());
        assertSame(familyMap, delete.getFamilyCellMap());
        assertEquals(99999L, delete.getTimestamp());
        assertEquals(0L, AnyDelete.of("row", 0L, familyMap).getTimestamp());
        assertThrows(IllegalArgumentException.class, () -> AnyDelete.of("row", -1L, familyMap));
        assertThrows(IllegalArgumentException.class, () -> AnyDelete.of("row", -1L));
        assertThrows(IllegalArgumentException.class, () -> AnyDelete.of("row", 0, 3, -1L));
    }

    @Test
    public void testOf_familyMapWithEmptyCellList_sentAsWholeRowDelete() throws Exception {
        final NavigableMap<byte[], List<Cell>> familyMap = new TreeMap<>(Bytes.BYTES_COMPARATOR);
        familyMap.put(Bytes.toBytes("cf"), new ArrayList<>());
        final AnyDelete delete = AnyDelete.of("row1", 5L, familyMap);

        assertFalse(delete.isEmpty());

        final Delete received = ProtobufUtil.toDelete(ProtobufUtil.toMutationNoData(MutationType.DELETE, delete.val()), null);
        assertTrue(received.isEmpty());
    }

    @Test
    public void testOf_naturallyOrderedFamilyMap_laterAddsHasAndGetThrowClassCast() {
        final List<Consumer<AnyDelete>> calls = new ArrayList<>(addersFor("cf"));
        calls.add(d -> {
            try {
                d.add(new KeyValue(Bytes.toBytes("row"), Bytes.toBytes("cf"), null, 5L, KeyValue.Type.DeleteFamily));
            } catch (final IOException e) {
                throw new UncheckedIOException(e);
            }
        });
        calls.add(d -> d.has("cf", "q"));
        calls.add(d -> d.get("cf", "q"));

        assertAll(IntStream.range(0, calls.size()).mapToObj(i -> (Executable) () -> {
            final AnyDelete natural = AnyDelete.of("row", 5L, new TreeMap<>());
            assertThrows(ClassCastException.class, () -> calls.get(i).accept(natural), "call #" + i);
            assertTrue(natural.isEmpty());

            final AnyDelete ordered = AnyDelete.of("row", 5L, new TreeMap<>(Bytes.BYTES_COMPARATOR));
            calls.get(i).accept(ordered);
        }));
    }

    @Test
    public void testOf_copyExistingDelete_isIndependentAndPreservesSettings() {
        Delete orig = new Delete(Bytes.toBytes("orig"));
        orig.addFamily(Bytes.toBytes("cf"));
        orig.setAttribute("trace", Bytes.toBytes("t1"));
        orig.setPriority(7);
        orig.setDurability(Durability.SKIP_WAL);

        AnyDelete copy = AnyDelete.of(orig);

        assertNotNull(copy);
        assertNotSame(orig, copy.val(), "Copy should be a different Delete instance");
        assertArrayEquals(Bytes.toBytes("orig"), copy.getRow());
        assertArrayEquals(Bytes.toBytes("t1"), copy.getAttribute("trace"));
        assertEquals(7, copy.getPriority());
        assertEquals(Durability.SKIP_WAL, copy.getDurability());

        copy.setDurability(Durability.SYNC_WAL);
        copy.setAttribute("trace", (byte[]) null);
        copy.addFamily("cf2");
        assertEquals(Durability.SYNC_WAL, copy.getDurability());
        assertEquals(Durability.SKIP_WAL, orig.getDurability());
        assertArrayEquals(Bytes.toBytes("t1"), orig.getAttribute("trace"));
        assertEquals(2, copy.numFamilies());
        assertEquals(1, orig.getFamilyCellMap().size());
    }

    @Test
    public void testOf_nullArguments_throwIae() {
        final NavigableMap<byte[], List<Cell>> familyMap = new TreeMap<>(Bytes.BYTES_COMPARATOR);
        assertThrows(IllegalArgumentException.class, () -> AnyDelete.of((Object) null));
        assertThrows(IllegalArgumentException.class, () -> AnyDelete.of((Object) null, 1L));
        assertThrows(IllegalArgumentException.class, () -> AnyDelete.of((Object) null, 0, 1));
        assertThrows(IllegalArgumentException.class, () -> AnyDelete.of((Object) null, 0, 1, 1L));
        assertThrows(IllegalArgumentException.class, () -> AnyDelete.of((Object) null, 1L, familyMap));
        assertThrows(IllegalArgumentException.class, () -> AnyDelete.of("rk", 1L, null));
        assertThrows(IllegalArgumentException.class, () -> AnyDelete.of((Delete) null));
    }

    @Test
    public void testOf_emptyValueWrapperRowKey_throwsIae() {
        final List<Object> emptyWrappers = Arrays.asList(Optional.empty(), OptionalInt.empty(), com.landawn.abacus.util.u.Optional.empty(), Nullable.empty(),
                Nullable.of(null), Holder.of(null));

        assertAll(emptyWrappers.stream()
                .flatMap(rowKey -> Stream.<Executable> of(
                        () -> assertTrue(assertThrows(IllegalArgumentException.class, () -> AnyDelete.of(rowKey)).getMessage().contains("empty value wrapper")),
                        () -> assertTrue(
                                assertThrows(IllegalArgumentException.class, () -> AnyDelete.of(rowKey, 5L)).getMessage().contains("empty value wrapper")),
                        () -> assertTrue(
                                assertThrows(IllegalArgumentException.class, () -> AnyDelete.of(rowKey, 5L, new TreeMap<>(Bytes.BYTES_COMPARATOR))).getMessage()
                                        .contains("empty value wrapper")),
                        () -> assertThrows(IllegalArgumentException.class, () -> AnyDelete.of(rowKey, 0, 1)),
                        () -> assertThrows(IllegalArgumentException.class, () -> AnyDelete.of(rowKey, 0, 1, 5L)))));

        assertArrayEquals(Bytes.toBytes("row"), AnyDelete.of(Optional.of("row")).getRow());
        assertArrayEquals(Bytes.toBytes("row"), AnyDelete.of(Optional.of("row"), 5L).getRow());
    }

    @Test
    public void testOf_operationAsRowKey_throwsIae() {
        final Object delete = new Delete(Bytes.toBytes("r"));
        final Object anyDelete = AnyDelete.of("r");
        final NavigableMap<byte[], List<Cell>> familyMap = new TreeMap<>(Bytes.BYTES_COMPARATOR);

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> AnyDelete.of(delete)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyDelete.of(anyDelete, 1L)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyDelete.of(delete, 0, 1)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyDelete.of(anyDelete, 0, 1, 1L)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyDelete.of(anyDelete, 1L, familyMap)));
    }

    // val()

    @Test
    public void testVal_returnsConsistentUnderlyingDelete() {
        AnyDelete delete = AnyDelete.of("row");
        Delete underlying = delete.val();
        assertNotNull(underlying);
        assertArrayEquals(Bytes.toBytes("row"), underlying.getRow());
        assertSame(underlying, delete.val());
    }

    // Inherited setters: setDurability / setTimestamp / setTTL

    @Test
    public void testSetDurability_andSetTimestamp_returnSelfAndPersist() {
        AnyDelete delete = AnyDelete.of("row");
        assertSame(delete, delete.setDurability(Durability.SKIP_WAL));
        assertEquals(Durability.SKIP_WAL, delete.getDurability());

        assertSame(delete, delete.setTimestamp(12345L));
        assertEquals(12345L, delete.getTimestamp());
    }

    @Test
    public void testSetTTL_unsupportedForDelete_throws() {
        AnyDelete delete = AnyDelete.of("row");
        assertThrows(UnsupportedOperationException.class, () -> delete.setTTL(86_400_000L));
    }

    @Test
    public void testSetTTL_forwardsToDriverAndAddFamilyValidatesDriverRow() {
        try (MockedConstruction<Delete> deletes = mockConstruction(Delete.class)) {
            final AnyDelete request = AnyDelete.of("row");
            final Delete driver = deletes.constructed().getFirst();
            assertSame(request, request.setTTL(500));
            verify(driver).setTTL(500);

            when(driver.getFamilyCellMap()).thenReturn(new TreeMap<>());
            when(driver.getRow()).thenReturn(null);
            final byte[] family = { 1 };
            assertEquals("Row is null", assertThrows(IllegalArgumentException.class, () -> request.addFamily(family, 10)).getMessage());
            verify(driver, never()).addFamily(family, 10);
        }
    }

    // add(Cell)

    @Test
    public void testAdd_deleteMarkerCell_returnsSelf() throws Exception {
        byte[] row = Bytes.toBytes("rk");
        Cell deleteMarker = new KeyValue(row, Bytes.toBytes("cf"), null, HConstants.LATEST_TIMESTAMP, KeyValue.Type.DeleteFamily);

        AnyDelete delete = AnyDelete.of("rk");
        AnyDelete returned = delete.add(deleteMarker);
        assertSame(delete, returned);
        assertEquals(1, delete.numFamilies());
    }

    @Test
    public void testAdd_nullCell_throwsIae() {
        AnyDelete delete = AnyDelete.of("rk");
        assertThrows(IllegalArgumentException.class, () -> delete.add((Cell) null));
        assertEquals(0, delete.size());
    }

    @Test
    public void testAdd_rejectingOrdinaryPutCell_keepsExistingMarkersSerializable() throws Exception {
        final byte[] key = Bytes.toBytes("r");
        final Cell put = new KeyValue(key, Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("new"));
        final Delete nativeDelete = new Delete(key).add(put);
        assertThrows(IOException.class, () -> ProtobufUtil.toMutation(MutationType.DELETE, nativeDelete));

        final AnyDelete delete = AnyDelete.of(key).addColumns("cf", "q", 13L);
        assertThrows(IllegalArgumentException.class, () -> delete.add(put));
        assertEquals(1, delete.size());
        final Delete decoded = ProtobufUtil.toDelete(ProtobufUtil.toMutation(MutationType.DELETE, delete.val()));
        assertEquals(1, decoded.size());
        assertEquals(Cell.Type.DeleteColumn, decoded.getFamilyCellMap().firstEntry().getValue().getFirst().getType());
    }

    // addFamily / addFamilyVersion / addColumn / addColumns

    @Test
    public void testAddFamily_stringAndByteArrayVariants() {
        AnyDelete d1 = AnyDelete.of("row");
        assertSame(d1, d1.addFamily("cf1"));
        d1.addFamily("cf2");
        assertEquals(2, d1.numFamilies());
        assertEquals(2, d1.size());

        assertEquals(1, AnyDelete.of("row").addFamily("cf", 100L).numFamilies());
        assertEquals(1, AnyDelete.of("row").addFamily(Bytes.toBytes("cf")).numFamilies());
        assertEquals(1, AnyDelete.of("row").addFamily(Bytes.toBytes("cf"), 200L).numFamilies());
    }

    @Test
    public void testAddFamilyVersion_stringAndByteArrayVariants() {
        assertEquals(1, AnyDelete.of("row").addFamilyVersion("cf", 12345L).numFamilies());
        assertEquals(1, AnyDelete.of("row").addFamilyVersion(Bytes.toBytes("cf"), 12345L).numFamilies());
    }

    @Test
    public void testAddColumn_andAddColumns_stringAndByteArrayVariants() {
        assertEquals(1, AnyDelete.of("row").addColumn("cf", "q").numFamilies());
        assertEquals(1, AnyDelete.of("row").addColumn("cf", "q", 100L).numFamilies());
        assertEquals(1, AnyDelete.of("row").addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q")).numFamilies());
        assertEquals(1, AnyDelete.of("row").addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), 100L).numFamilies());

        assertEquals(1, AnyDelete.of("row").addColumns("cf", "q").numFamilies());
        assertEquals(1, AnyDelete.of("row").addColumns("cf", "q", 100L).numFamilies());
        assertEquals(1, AnyDelete.of("row").addColumns(Bytes.toBytes("cf"), Bytes.toBytes("q")).numFamilies());
        assertEquals(1, AnyDelete.of("row").addColumns(Bytes.toBytes("cf"), Bytes.toBytes("q"), 100L).numFamilies());

        AnyDelete chained = AnyDelete.of("row").addFamily("cf1").addColumn("cf2", "q1").addColumns("cf3", "q2");
        assertEquals(3, chained.numFamilies());
    }

    @Test
    public void testNoTimestampMarkers_useDefaultTimestampFromSetTimestamp() {
        AnyDelete delete = AnyDelete.of("row").addColumn("early", "q").setTimestamp(500L);
        delete.addColumn("f", "q").addColumns("f", "q2").addFamily("g");
        delete.addColumn(Bytes.toBytes("h"), Bytes.toBytes("q")).addColumns(Bytes.toBytes("h"), Bytes.toBytes("q2")).addFamily(Bytes.toBytes("k"));

        assertEquals(HConstants.LATEST_TIMESTAMP, delete.get("early", "q").get(0).getTimestamp());

        assertEquals(500L, delete.get("f", "q").get(0).getTimestamp());
        assertEquals(Cell.Type.Delete, delete.get("f", "q").get(0).getType());
        assertEquals(500L, delete.get("f", "q2").get(0).getTimestamp());
        assertEquals(Cell.Type.DeleteColumn, delete.get("f", "q2").get(0).getType());
        final Cell family = delete.getFamilyCellMap().get(Bytes.toBytes("g")).get(0);
        assertEquals(500L, family.getTimestamp());
        assertEquals(Cell.Type.DeleteFamily, family.getType());

        assertEquals(500L, delete.get("h", "q").get(0).getTimestamp());
        assertEquals(Cell.Type.Delete, delete.get("h", "q").get(0).getType());
        assertEquals(500L, delete.get("h", "q2").get(0).getTimestamp());
        assertEquals(Cell.Type.DeleteColumn, delete.get("h", "q2").get(0).getType());
        final Cell byteFamily = delete.getFamilyCellMap().get(Bytes.toBytes("k")).get(0);
        assertEquals(500L, byteFamily.getTimestamp());
        assertEquals(Cell.Type.DeleteFamily, byteFamily.getType());
    }

    @Test
    public void testInvalidTimestamp_rejectedBeforeConsultingFamilyComparator() {
        final byte[] family = { 1 };
        final byte[] qualifier = { 2 };
        final List<Consumer<AnyDelete>> invalidAdds = List.of(delete -> delete.addFamily("family", -1), delete -> delete.addFamily(family, -1),
                delete -> delete.addFamilyVersion("family", -1), delete -> delete.addFamilyVersion(family, -1),
                delete -> delete.addColumn("family", "qualifier", -1), delete -> delete.addColumn(family, qualifier, -1),
                delete -> delete.addColumns("family", "qualifier", -1), delete -> delete.addColumns(family, qualifier, -1));

        for (final Consumer<AnyDelete> add : invalidAdds) {
            final AnyDelete delete = AnyDelete.of("row", 1, new TreeMap<>());
            final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> add.accept(delete));
            assertEquals("Timestamp cannot be negative. ts=-1", failure.getMessage());
            assertTrue(delete.isEmpty());
        }
    }

    @Test
    public void testNegativeDefaultTimestampFromNativeCopy_rejectedByAllNoTimestampMarkers() {
        final byte[] f = Bytes.toBytes("f");
        final byte[] q = Bytes.toBytes("q");
        final Delete source = new Delete(Bytes.toBytes("row"), -1L, new TreeMap<>(Bytes.BYTES_COMPARATOR));

        final List<Consumer<AnyDelete>> noTimestampAdders = List.of(d -> d.addFamily("f"), d -> d.addFamily(f), d -> d.addColumn("f", "q"),
                d -> d.addColumn(f, q), d -> d.addColumns("f", "q"), d -> d.addColumns(f, q));

        final List<Executable> checks = new ArrayList<>();
        checks.add(() -> assertEquals(-1L, AnyDelete.of(source).getTimestamp()));

        for (int i = 0; i < noTimestampAdders.size(); i++) {
            final Consumer<AnyDelete> adder = noTimestampAdders.get(i);
            final String msg = "adder " + i;

            checks.add(() -> {
                final AnyDelete delete = AnyDelete.of(source);
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> adder.accept(delete), msg);

                assertTrue(e.getMessage().contains("Timestamp cannot be negative"), msg + ": " + e.getMessage());
                assertEquals(0, delete.numFamilies(), msg);
            });
        }

        checks.add(() -> assertEquals(1, AnyDelete.of(source).addFamily("f", 5L).size()));
        checks.add(() -> assertEquals(1, AnyDelete.of(source).addColumn("f", "q", 5L).size()));
        checks.add(() -> assertEquals(1, AnyDelete.of(source).addColumn(f, q, 5L).size()));
        checks.add(() -> assertEquals(1, AnyDelete.of(source).addColumns("f", "q", 5L).size()));
        checks.add(() -> assertEquals(1, AnyDelete.of(source).addColumns(f, q, 5L).size()));
        checks.add(() -> assertEquals(1, AnyDelete.of(source).addFamilyVersion("f", 5L).size()));
        checks.add(() -> assertEquals(1, AnyDelete.of(source).addFamilyVersion(f, 5L).size()));
        checks.add(() -> assertEquals(0, source.numFamilies()));

        assertAll(checks);
    }

    @Test
    public void testInvalidFamilies_leaveQueuedDeleteMarkersIntactForSingleAndBatchRequests() throws Exception {
        final AnyDelete delete = AnyDelete.of("row").addColumn("cf", "q");
        final List<Consumer<AnyDelete>> overloads = new ArrayList<>(nullFamilyAdders());
        overloads.addAll(addersFor(""));
        for (final Consumer<AnyDelete> add : overloads) {
            assertThrows(IllegalArgumentException.class, () -> add.accept(delete));
            assertEquals(1, delete.numFamilies());
            assertEquals(1, delete.size());
        }

        final Cell sent = encodeAsBatchCellBlock(delete.val());
        assertArrayEquals(Bytes.toBytes("cf"), CellUtil.cloneFamily(sent));
        assertArrayEquals(Bytes.toBytes("q"), CellUtil.cloneQualifier(sent));
        assertArrayEquals(Bytes.toBytes("row"), CellUtil.cloneRow(sent));

        final MutationProto request = ProtobufUtil.toMutation(MutationType.DELETE, delete.val());
        assertEquals(1, request.getColumnValueCount());
        assertArrayEquals(Bytes.toBytes("cf"), request.getColumnValue(0).getFamily().toByteArray());
    }

    @Test
    public void testAddMarker_rejectsUnsupportedMarkerType() throws Exception {
        final AnyDelete delete = AnyDelete.of("row");
        final Method addMarker = AnyDelete.class.getDeclaredMethod("addMarker", byte[].class, byte[].class, long.class, KeyValue.Type.class);
        addMarker.setAccessible(true);

        final InvocationTargetException thrown = assertThrows(InvocationTargetException.class,
                () -> addMarker.invoke(delete, Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L, KeyValue.Type.Put));
        assertTrue(thrown.getCause() instanceof IllegalArgumentException);
        assertTrue(thrown.getCause().getMessage().contains("Unsupported delete marker"));
        assertTrue(delete.isEmpty());
    }

    @Test
    public void testFailedAdd_removesEmptyFamilyEntryItCreated() {
        final String tooLong = "f".repeat(128);
        final byte[] tooLongBytes = Bytes.toBytes(tooLong);

        assertAll(addersFor(tooLong).stream().flatMap(adder -> Stream.<Executable> of(() -> {
            final AnyDelete empty = AnyDelete.of("row");
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> adder.accept(empty));

            assertTrue(e.getMessage().contains("Family"), e.getMessage());
            assertTrue(empty.isEmpty());
            assertEquals(0, empty.numFamilies());
            assertFalse(empty.getFamilyCellMap().containsKey(tooLongBytes));
        }, () -> {
            final AnyDelete delete = AnyDelete.of("row").addColumn("cf", "q");

            assertThrows(IllegalArgumentException.class, () -> adder.accept(delete));
            assertEquals(1, delete.numFamilies());
            assertEquals(1, delete.size());
            assertFalse(delete.getFamilyCellMap().containsKey(tooLongBytes));

            final Delete decoded = ProtobufUtil.toDelete(ProtobufUtil.toMutation(MutationType.DELETE, delete.val()));
            assertEquals(1, decoded.size());
        })));
    }

    @Test
    public void testFailedAdd_keepsPreExistingEntriesAndAllowsLaterAdds() {
        final String tooLong = "f".repeat(128);
        final byte[] tooLongBytes = Bytes.toBytes(tooLong);

        assertAll(addersFor(tooLong).stream().map(adder -> (Executable) () -> {
            final NavigableMap<byte[], List<Cell>> familyMap = new TreeMap<>(Bytes.BYTES_COMPARATOR);
            final List<Cell> preExisting = new ArrayList<>();
            familyMap.put(tooLongBytes, preExisting);
            assertThrows(IllegalArgumentException.class, () -> AnyDelete.of("row", 7L, familyMap));
            familyMap.clear();
            final AnyDelete delete = AnyDelete.of("row", 7L, familyMap);
            familyMap.put(tooLongBytes, preExisting);

            assertThrows(IllegalArgumentException.class, () -> adder.accept(delete));
            assertSame(preExisting, delete.getFamilyCellMap().get(tooLongBytes));
        }));

        assertAll(addersFor("cf").stream().map(adder -> (Executable) () -> {
            final AnyDelete delete = AnyDelete.of("row");

            assertThrows(IllegalArgumentException.class, () -> addersFor(tooLong).get(0).accept(delete));
            adder.accept(delete);
            assertEquals(1, delete.numFamilies());
            assertEquals(1, delete.size());
            assertTrue(delete.getFamilyCellMap().containsKey(Bytes.toBytes("cf")));
        }));
    }

    @Test
    public void testFailedAdd_oversizedRowFromNativeFamilyMap_removesNewEntry() {
        final byte[] longRow = new byte[Short.MAX_VALUE + 1];
        Arrays.fill(longRow, (byte) 'r');

        assertThrows(IllegalArgumentException.class, () -> AnyDelete.of(longRow, 7L, new TreeMap<>(Bytes.BYTES_COMPARATOR)));

        final List<Consumer<AnyDelete>> adders = addersFor("cf");

        assertAll(adders.stream().map(adder -> (Executable) () -> {
            final AnyDelete delete = AnyDelete.of(new Delete(longRow, 7L, new TreeMap<>(Bytes.BYTES_COMPARATOR)));
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> adder.accept(delete));

            assertEquals("Row > " + Short.MAX_VALUE, e.getMessage());
            assertTrue(delete.isEmpty());
            assertEquals(0, delete.numFamilies());

            final NavigableMap<byte[], List<Cell>> familyMap = new TreeMap<>(Bytes.BYTES_COMPARATOR);
            final List<Cell> queued = new ArrayList<>();
            queued.add(new KeyValue(Bytes.toBytes("row"), Bytes.toBytes("cf"), Bytes.toBytes("x"), 3L, KeyValue.Type.DeleteColumn));
            familyMap.put(Bytes.toBytes("cf"), queued);
            final AnyDelete withQueued = AnyDelete.of(new Delete(longRow, 7L, familyMap));

            final IllegalArgumentException e2 = assertThrows(IllegalArgumentException.class, () -> adder.accept(withQueued));
            assertEquals("Row > " + Short.MAX_VALUE, e2.getMessage());
            assertEquals(1, withQueued.numFamilies(), "adder #" + adders.indexOf(adder));
            assertEquals(1, withQueued.size(), "adder #" + adders.indexOf(adder));
            assertEquals(queued, withQueued.getFamilyCellMap().get(Bytes.toBytes("cf")), "adder #" + adders.indexOf(adder));
        }));
    }

    @Test
    public void testFailedAddFamily_onFamilyWithQueuedCells_keepsThem() {
        final byte[] longRow = new byte[Short.MAX_VALUE + 1];
        Arrays.fill(longRow, (byte) 'r');
        final List<Consumer<AnyDelete>> adders = addersFor("cf");

        assertAll(IntStream.range(0, adders.size()).mapToObj(i -> (Executable) () -> {
            final NavigableMap<byte[], List<Cell>> familyMap = new TreeMap<>(Bytes.BYTES_COMPARATOR);
            final List<Cell> queued = new ArrayList<>();
            queued.add(new KeyValue(Bytes.toBytes("row"), Bytes.toBytes("cf"), Bytes.toBytes("x"), 3L, KeyValue.Type.DeleteColumn));
            familyMap.put(Bytes.toBytes("cf"), queued);
            final AnyDelete delete = AnyDelete.of(new Delete(longRow, 7L, familyMap));
            final List<Cell> copiedQueued = delete.getFamilyCellMap().get(Bytes.toBytes("cf"));
            assertEquals(queued, copiedQueued);

            assertThrows(IllegalArgumentException.class, () -> adders.get(i).accept(delete));
            assertSame(copiedQueued, delete.getFamilyCellMap().get(Bytes.toBytes("cf")));
            assertEquals(1, delete.numFamilies());
            assertEquals(1, delete.size(), "adder #" + i);
            assertEquals(queued, delete.getFamilyCellMap().get(Bytes.toBytes("cf")), "adder #" + i);
        }));

        final String longFamily = "f".repeat(Byte.MAX_VALUE + 1);
        final List<Consumer<AnyDelete>> familyAdders = addersFor(longFamily).subList(0, 4);

        assertAll(IntStream.range(0, familyAdders.size()).mapToObj(i -> (Executable) () -> {
            final NavigableMap<byte[], List<Cell>> familyMap = new TreeMap<>(Bytes.BYTES_COMPARATOR);
            final List<Cell> queued = new ArrayList<>();
            queued.add(new KeyValue(Bytes.toBytes("row"), Bytes.toBytes("cf"), Bytes.toBytes("x"), 3L, KeyValue.Type.DeleteColumn));
            final AnyDelete delete = AnyDelete.of("row", 7L, familyMap);
            familyMap.put(Bytes.toBytes(longFamily), queued);

            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> familyAdders.get(i).accept(delete));
            assertEquals("Family > " + Byte.MAX_VALUE, e.getMessage());
            assertSame(queued, delete.getFamilyCellMap().get(Bytes.toBytes(longFamily)), "adder #" + i);
            assertEquals(1, delete.size(), "adder #" + i);
        }));

        final AnyDelete delete = AnyDelete.of("row").addColumn("cf", "x");
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> delete.addFamily(Bytes.toBytes("f".repeat(200)), -1L));
        assertTrue(e.getMessage().startsWith("Timestamp cannot be negative"), e.getMessage());
        assertEquals(1, delete.size());

        delete.addFamily(Bytes.toBytes("cf"));
        assertEquals(1, delete.size());
        assertEquals(KeyValue.Type.DeleteFamily.getCode(), delete.getFamilyCellMap().get(Bytes.toBytes("cf")).get(0).getTypeByte());
        assertEquals(1, AnyDelete.of(new byte[HConstants.MAX_ROW_LENGTH]).addFamily("f".repeat(Byte.MAX_VALUE)).size());
    }

    // Inherited mutation accessors

    @Test
    public void testInheritedMutationAccessors() {
        AnyDelete delete = AnyDelete.of("the-row-key").addFamily("cf");
        assertArrayEquals(Bytes.toBytes("the-row-key"), delete.getRow());
        assertNotNull(delete.getFamilyCellMap());
        assertEquals(1, delete.getFamilyCellMap().size());
        assertNotNull(delete.getFingerprint());
        assertTrue(delete.heapSize() > 0L);
    }

    // hashCode / equals / toString

    @Test
    public void testHashCode_equals_andToString() {
        AnyDelete d1 = AnyDelete.of("row").addFamily("cf");
        AnyDelete d2 = AnyDelete.of("row");
        assertEquals(d1.val().hashCode(), d1.hashCode());
        assertEquals(d1, d1);
        assertEquals(d1.val().equals(d2.val()), d1.equals(d2));
        assertFalse(d1.equals("not an AnyDelete"));
        assertFalse(d1.equals(null));
        assertNotNull(d1.toString());
    }

    // toDelete(Collection)

    @Test
    public void testToDelete_collection() {
        AnyDelete d1 = AnyDelete.of("r1").addFamily("cf");
        AnyDelete d2 = AnyDelete.of("r2").addColumn("cf", "q");

        List<Delete> deletes = AnyDelete.toDelete(Arrays.asList(d1, d2));

        assertEquals(2, deletes.size());
        assertSame(d1.val(), deletes.get(0));
        assertSame(d2.val(), deletes.get(1));
    }

    @Test
    public void testToDelete_emptyNullAndNullElement() {
        assertEquals(0, AnyDelete.toDelete(Collections.emptyList()).size());
        assertThrows(IllegalArgumentException.class, () -> AnyDelete.toDelete(null));
        assertThrows(IllegalArgumentException.class, () -> AnyDelete.toDelete(Arrays.asList(AnyDelete.of("r1"), null)));
    }

    // Helpers

    private static Cell encodeAsBatchCellBlock(final Delete delete) throws IOException {
        final MutationProto proto = ProtobufUtil.toMutationNoData(MutationType.DELETE, delete);
        assertEquals(1, proto.getAssociatedCellCount());
        assertEquals(0, proto.getColumnValueCount());

        final Codec codec = new KeyValueCodec();
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final Codec.Encoder encoder = codec.getEncoder(out);
        final CellScanner cells = delete.cellScanner();
        while (cells.advance()) {
            encoder.write(cells.current());
        }
        encoder.flush();

        final Codec.Decoder decoder = codec.getDecoder(new ByteArrayInputStream(out.toByteArray()));
        assertTrue(decoder.advance());
        final Cell decoded = decoder.current();
        assertFalse(decoder.advance());
        return decoded;
    }

    private static List<Consumer<AnyDelete>> addersFor(final String family) {
        final byte[] f = Bytes.toBytes(family);
        final byte[] q = Bytes.toBytes("q");

        return Arrays.asList(d -> d.addFamily(family), d -> d.addFamily(family, 5L), d -> d.addFamily(f), d -> d.addFamily(f, 5L),
                d -> d.addFamilyVersion(family, 5L), d -> d.addFamilyVersion(f, 5L), d -> d.addColumn(family, "q"), d -> d.addColumn(family, "q", 5L),
                d -> d.addColumn(f, q), d -> d.addColumn(f, q, 5L), d -> d.addColumns(family, "q"), d -> d.addColumns(family, "q", 5L), d -> d.addColumns(f, q),
                d -> d.addColumns(f, q, 5L));
    }

    private static List<Consumer<AnyDelete>> nullFamilyAdders() {
        final byte[] q = Bytes.toBytes("q");

        return Arrays.asList(d -> d.addFamily((String) null), d -> d.addFamily((String) null, 5L), d -> d.addFamily((byte[]) null),
                d -> d.addFamily((byte[]) null, 5L), d -> d.addFamilyVersion((String) null, 5L), d -> d.addFamilyVersion((byte[]) null, 5L),
                d -> d.addColumn((String) null, "q"), d -> d.addColumn((String) null, "q", 5L), d -> d.addColumn((byte[]) null, q),
                d -> d.addColumn((byte[]) null, q, 5L), d -> d.addColumns((String) null, "q"), d -> d.addColumns((String) null, "q", 5L),
                d -> d.addColumns((byte[]) null, q), d -> d.addColumns((byte[]) null, q, 5L));
    }
}
