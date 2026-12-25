/*
 * Copyright (c) 2025, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static com.landawn.abacus.da.hbase.HBaseTestFixtures.cell;
import static com.landawn.abacus.da.hbase.HBaseTestFixtures.oneCell;
import static com.landawn.abacus.da.hbase.HBaseTestFixtures.resultOf;
import static com.landawn.abacus.da.hbase.HBaseTestFixtures.resultWhoseScannerFails;
import static com.landawn.abacus.da.hbase.HBaseTestFixtures.resultWithExhaustedScanner;
import static com.landawn.abacus.da.hbase.HBaseTestFixtures.versionedCell;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.AbstractCollection;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.ClientUtil;
import org.apache.hadoop.hbase.client.Cursor;
import org.apache.hadoop.hbase.client.Operation;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.WrongRowIOException;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.da.hbase.HBaseTestFixtures.VersionedEntity;
import com.landawn.abacus.da.hbase.annotation.ColumnFamily;
import com.landawn.abacus.exception.UncheckedIOException;
import com.landawn.abacus.query.QueryUtil;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.HBaseColumn;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.u;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.NoArgsConstructor;

/**
 * Unit tests for {@link HBaseExecutor} static metadata, batch conversion, byte/string encoding,
 * wrapper inspection, and {@code Any*} factory helpers, ordered to mirror {@link HBaseExecutor}.
 */
public class HBaseExecutorStaticTest extends TestBase {

    // --- registerRowKeyProperty() & row-key metadata ---

    @Test
    @SuppressWarnings("deprecation")
    public void testRegisterRowKeyProperty_validInvalidNullAndRestrictedTypes() {
        assertDoesNotThrow(() -> HBaseExecutor.registerRowKeyProperty(Bean.class, "id"));
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.registerRowKeyProperty(Bean.class, "missing"));
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.registerRowKeyProperty(null, "id"));
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.registerRowKeyProperty(PlainBean.class, null));
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.registerRowKeyProperty(GetterOnlyIdEntity.class, "id"));
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.registerRowKeyProperty(SetterOnlyIdEntity.class, "id"));
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.registerRowKeyProperty(SingleColumnRowKeyEntity.class, "col"));
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.registerRowKeyProperty(ColumnListRowKeyEntity.class, "cols"));
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.registerRowKeyProperty(ColumnMapRowKeyEntity.class, "cols"));
    }

    @Test
    public void testMultipleIdsAndMissingRowKeyAndNonBeanRejected() {
        final IllegalArgumentException rowKeyEx = assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.getRowKeySetMethod(TwoIdEntity.class));
        assertEquals("Multiple ids: " + List.of("leftId", "rightId") + " defined/annotated in class: " + ClassUtil.getCanonicalClassName(TwoIdEntity.class),
                rowKeyEx.getMessage());

        final IllegalArgumentException putTwoIdEx = assertThrows(IllegalArgumentException.class, () -> AnyPut.create(new TwoIdEntity()));
        assertTrue(putTwoIdEx.getMessage().contains("Multiple ids"));

        final IllegalArgumentException noIdEx = assertThrows(IllegalArgumentException.class, () -> AnyPut.create(new PlainNoIdBean()));
        assertTrue(noIdEx.getMessage().contains("Row key property is required"));

        final IllegalArgumentException nonBeanEx = assertThrows(IllegalArgumentException.class, () -> AnyPut.create(new Object()));
        assertTrue(nonBeanEx.getMessage().contains("Unsupported type"));
    }

    @Test
    @SuppressWarnings("deprecation")
    public void testExplicitRegistrationWinsIfAutomaticDiscoveryWasAlreadyInProgress() throws ReflectiveOperationException {
        try {
            try (var query = mockStatic(QueryUtil.class)) {
                query.when(() -> QueryUtil.idPropNames(RegisteredRow.class)).thenAnswer(call -> {
                    HBaseExecutor.registerRowKeyProperty(RegisteredRow.class, "externalKey");
                    return call.callRealMethod();
                });

                assertEquals("setExternalKey", HBaseExecutor.getRowKeySetMethod(RegisteredRow.class).getName());
                query.verify(() -> QueryUtil.idPropNames(RegisteredRow.class));
            }

            final RegisteredRow row = HBaseExecutor.toEntity(Result.create(List.of(versionedCell("key", "cf", "id", 7, "old-id"))), RegisteredRow.class);
            assertEquals("key", row.getExternalKey());
            assertEquals("old-id", row.getId());
            assertEquals("key", Bytes.toString(AnyPut.create(row).getRow()));

            HBaseExecutor.registerRowKeyProperty(RegisteredRow.class, "id");
            assertEquals("old-id", Bytes.toString(AnyPut.create(row).getRow()));
            final RegisteredRow remapped = HBaseExecutor.toEntity(Result.create(List.of(versionedCell("key", "cf", "externalKey", 7, "external"))),
                    RegisteredRow.class);
            assertEquals("key", remapped.getId());
            assertEquals("external", remapped.getExternalKey());
        } finally {
            final var mappings = HBaseExecutor.class.getDeclaredField("MAPPINGS");
            mappings.setAccessible(true);
            ((ClassValue<?>) mappings.get(null)).remove(RegisteredRow.class);
        }
    }

    @Test
    public void testMappingCaches_concurrentFirstUseConvertConsistently() throws Exception {
        final byte[] row = Bytes.toBytes("row-1");
        final Supplier<Result> newResult = () -> Result
                .create(Arrays.<Cell> asList(new KeyValue(row, Bytes.toBytes("cf"), Bytes.toBytes("n"), Bytes.toBytes("Ann")),
                        new KeyValue(row, Bytes.toBytes("cf"), Bytes.toBytes("street"), Bytes.toBytes("Main St"))));
        final ConcurrencyBean expected = new ConcurrencyBean("row-1", "Ann", new ConcurrencyNested("Main St"));

        final int threads = 8;
        final ExecutorService pool = Executors.newFixedThreadPool(threads);
        final CountDownLatch start = new CountDownLatch(1);
        final List<Future<ConcurrencyBean>> futures = new ArrayList<>();

        try {
            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    final Result result = newResult.get();
                    start.await(10, TimeUnit.SECONDS);
                    ConcurrencyBean last = null;
                    for (int j = 0; j < 50; j++) {
                        last = HBaseExecutor.toEntity(result, ConcurrencyBean.class);
                    }
                    return last;
                }));
            }

            start.countDown();
            for (final Future<ConcurrencyBean> f : futures) {
                assertEquals(expected, f.get(30, TimeUnit.SECONDS));
            }
        } finally {
            pool.shutdownNow();
        }

        assertNotNull(HBaseExecutor.getRowKeySetMethod(ConcurrencyBean.class));
    }

    // --- toList(ResultScanner, ...) & toList(List<Result>, ...) ---

    @Test
    public void testToList_resultScannerFullOffsetCountAndCursorSkipping() throws Exception {
        final Result r1 = oneCell("r1", "info", "user_name", "A");
        final Result r2 = oneCell("r2", "info", "user_name", "B");
        final Result r3 = oneCell("r3", "info", "user_name", "C");
        final Result cursor = Result.createCursorResult(mock(Cursor.class));

        final ResultScanner fullScanner = mock(ResultScanner.class);
        when(fullScanner.next()).thenReturn(r1, r2, null);
        final List<Bean> full = HBaseExecutor.toList(fullScanner, Bean.class);
        assertEquals(List.of("r1", "r2"), List.of(full.get(0).getId(), full.get(1).getId()));
        verify(fullScanner).close();

        final ResultScanner windowedScanner = mock(ResultScanner.class);
        when(windowedScanner.next()).thenReturn(r1, r2, r3, null);
        final List<Bean> windowed = HBaseExecutor.toList(windowedScanner, 1, 1, Bean.class);
        assertEquals(1, windowed.size());
        assertEquals("r2", windowed.get(0).getId());
        verify(windowedScanner).close();

        final ResultScanner cursorScanner = mock(ResultScanner.class);
        when(cursorScanner.next()).thenReturn(cursor, r1, cursor, r2, null);
        final List<Bean> afterCursor = HBaseExecutor.toList(cursorScanner, 1, 1, Bean.class);
        assertEquals(1, afterCursor.size());
        assertEquals("r2", afterCursor.get(0).getId());
        verify(cursorScanner).close();
    }

    @Test
    public void testToList_resultScannerClosesOnValidationFailureNextFailureExhaustionAndEmptyWindow() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toList((ResultScanner) null, (Class<PlainBean>) null));

        final ResultScanner negCount = mock(ResultScanner.class);
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toList(negCount, 0, -1, Bean.class));
        verify(negCount).close();

        final ResultScanner negOffset = mock(ResultScanner.class);
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toList(negOffset, -1, 5, Bean.class));
        verify(negOffset).close();

        final ResultScanner failingNext = mock(ResultScanner.class);
        final IOException failure = new IOException("region unavailable");
        when(failingNext.next()).thenThrow(failure);
        assertSame(failure, assertThrows(UncheckedIOException.class, () -> HBaseExecutor.toList(failingNext, Bean.class)).getCause());
        verify(failingNext).close();

        final ResultScanner conversionFail = mock(ResultScanner.class);
        when(conversionFail.next()).thenReturn(resultOf(cell("r1", "info", "a", "A"), cell("r1", "info", "b", "B")), (Result) null);
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toList(conversionFail, String.class));
        verify(conversionFail).close();

        final ResultScanner beyondOffset = mock(ResultScanner.class);
        when(beyondOffset.next()).thenReturn(oneCell("r1", "info", "user_name", "A"), (Result) null);
        assertTrue(HBaseExecutor.toList(beyondOffset, 5, 10, Bean.class).isEmpty());
        verify(beyondOffset).close();

        final ResultScanner exhaustedInOffset = mock(ResultScanner.class);
        when(exhaustedInOffset.next()).thenReturn(Result.EMPTY_RESULT, oneCell("key", "cf", "name", "v"), null)
                .thenThrow(new AssertionError("Scanner already exhausted"));
        assertTrue(HBaseExecutor.toList(exhaustedInOffset, 2, 1, String.class).isEmpty());
        verify(exhaustedInOffset, times(3)).next();
        verify(exhaustedInOffset).close();

        final ResultScanner emptyWindow = mock(ResultScanner.class);
        assertTrue(HBaseExecutor.toList(emptyWindow, Integer.MAX_VALUE, 0, String.class).isEmpty());
        verify(emptyWindow, never()).next();
        verify(emptyWindow).close();
    }

    @Test
    public void testToList_resultsMapsBeansScalarsPrimitivesAndHandlesEdgeCases() throws Exception {
        final Result beanRow = oneCell("r1", "name", "", "Ada");
        final List<IdName> beans = HBaseExecutor.toList(Arrays.asList(beanRow, resultOf()), IdName.class);
        assertEquals(1, beans.size());
        assertEquals("r1", beans.get(0).getId());
        assertEquals("Ada", beans.get(0).getName());

        final List<PlainNoIdBean> noIdBeans = HBaseExecutor.toList(List.of(oneCell("r2", "name", "", "Grace")), PlainNoIdBean.class);
        assertEquals(1, noIdBeans.size());
        assertEquals("Grace", noIdBeans.get(0).getName());

        assertEquals(List.of("Ada"), HBaseExecutor.toList(List.of(oneCell("r1", "cf", "v", "Ada")), String.class));

        final Result intRow = oneCell("key", "cf", "value", "42");
        assertEquals(List.of(42, 42), HBaseExecutor.toList(List.of(intRow, Result.EMPTY_RESULT, intRow), int.class));

        final Result twoCells = resultOf(cell("r", "cf", "a", "1"), cell("r", "cf", "b", "2"));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toList(List.of(twoCells), String.class)).getMessage()
                .contains("more than one cell"));

        assertEquals("Map type is not supported for HBase result conversion",
                assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toList(List.of(oneCell("r", "cf", "a", "1")), Map.class)).getMessage());

        final List<String> exhaustedValues = HBaseExecutor.toList(List.of(resultWithExhaustedScanner()), String.class);
        assertEquals(1, exhaustedValues.size());
        assertNull(exhaustedValues.get(0));

        final Result flipBean = mock(Result.class);
        when(flipBean.isEmpty()).thenReturn(false, true);
        final List<IdName> flipBeans = HBaseExecutor.toList(List.of(flipBean), IdName.class);
        assertEquals(1, flipBeans.size());
        assertNull(flipBeans.get(0));

        final Result flipScalar = mock(Result.class);
        when(flipScalar.isEmpty()).thenReturn(false, true);
        final List<String> flipScalars = HBaseExecutor.toList(List.of(flipScalar), String.class);
        assertEquals(1, flipScalars.size());
        assertNull(flipScalars.get(0));

        final IOException ioFailure = new IOException("list advance failed");
        final Result failing = resultWhoseScannerFails(ioFailure);
        assertSame(ioFailure, assertThrows(UncheckedIOException.class, () -> HBaseExecutor.toList(List.of(failing), String.class)).getCause());
    }

    // --- Static byte/string encoding & decoding ---

    @Test
    public void testToFamilyQualifierBytesAndStringRoundTripWithIndependentArrays() {
        assertNull(HBaseExecutor.toFamilyQualifierBytes(null));
        assertArrayEquals(Bytes.toBytes("cf"), HBaseExecutor.toFamilyQualifierBytes("cf"));

        final byte[] first = HBaseExecutor.toFamilyQualifierBytes("qualifier");
        final byte[] second = HBaseExecutor.toFamilyQualifierBytes("qualifier");
        assertArrayEquals(first, second);
        assertNotSame(first, second);
        first[0] = (byte) 'X';
        assertArrayEquals(Bytes.toBytes("qualifier"), second);

        final byte[] b = Bytes.toBytes("cf");
        assertEquals("cf", HBaseExecutor.toFamilyQualifierString(b, 0, b.length));
    }

    @Test
    public void testToRowKeyBytesAndStringRoundTrip() {
        assertNull(HBaseExecutor.toRowKeyBytes(null));
        final byte[] data = new byte[] { 1, 2, 3 };
        assertSame(data, HBaseExecutor.toRowKeyBytes(data));
        assertArrayEquals(Bytes.toBytes("buf"), HBaseExecutor.toRowKeyBytes(ByteBuffer.wrap(Bytes.toBytes("buf"))));
        assertArrayEquals(Bytes.toBytes("hello"), HBaseExecutor.toRowKeyBytes("hello"));
        assertArrayEquals(Bytes.toBytes("12345"), HBaseExecutor.toRowKeyBytes(12345));

        final byte[] b = Bytes.toBytes("hello");
        assertEquals("hello", HBaseExecutor.toRowKeyString(b, 0, b.length));
    }

    @Test
    public void testToValueBytesAndStringRoundTrip() {
        assertNull(HBaseExecutor.toValueBytes(null));
        assertArrayEquals(Bytes.toBytes("abc"), HBaseExecutor.toValueBytes("abc"));

        final byte[] b = Bytes.toBytes("value");
        assertEquals("value", HBaseExecutor.toValueString(b, 0, b.length));
    }

    @Test
    public void testCellStringAccessorsDecodeRowFamilyQualifierAndValue() {
        final Cell cell = new KeyValue(Bytes.toBytes("rk"), Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v"));
        assertEquals("rk", HBaseExecutor.getRowKeyString(cell));
        assertEquals("cf", HBaseExecutor.getFamilyString(cell));
        assertEquals("q", HBaseExecutor.getQualifierString(cell));
        assertEquals("v", HBaseExecutor.getValueString(cell));
    }

    @Test
    public void testEmptyAndPresentValueWrappersAndIsEmptyValueWrapper() {
        final Object[] emptyWrappers = { Optional.empty(), OptionalInt.empty(), OptionalLong.empty(), OptionalDouble.empty(), u.Optional.empty(),
                u.Nullable.empty(), u.Nullable.of(null), u.OptionalInt.empty(), u.OptionalLong.empty(), u.OptionalDouble.empty(), u.OptionalBoolean.empty(),
                u.OptionalChar.empty(), u.OptionalByte.empty(), u.OptionalShort.empty(), u.OptionalFloat.empty(), Holder.of(null) };

        assertAll(Arrays.stream(emptyWrappers).map(value -> (Executable) () -> {
            final String label = value.getClass().getName() + " " + value;
            assertTrue(HBaseExecutor.isEmptyValueWrapper(value), label);
            assertNull(HBaseExecutor.toValueBytes(value), label);
            assertNull(HBaseExecutor.toRowKeyBytes(value), label);

            final AnyPut put = AnyPut.of("r").addColumn("f", "q", value);
            assertEquals(1, put.val().get(Bytes.toBytes("f"), Bytes.toBytes("q")).size(), label);
            assertEquals(0, put.val().get(Bytes.toBytes("f"), Bytes.toBytes("q")).get(0).getValueLength(), label);
        }));

        assertAll(Arrays
                .stream(new Object[] { Optional.of("a"), OptionalInt.of(0), u.Optional.of("a"), u.Nullable.of("b"), u.OptionalBoolean.of(false), Holder.of("c"),
                        "", 0, new AtomicReference<>(), new ArrayList<>() })
                .map(value -> (Executable) () -> assertFalse(HBaseExecutor.isEmptyValueWrapper(value), value.getClass().getName() + " " + value)));
        assertFalse(HBaseExecutor.isEmptyValueWrapper(null));

        assertAll(() -> assertEquals("a", Bytes.toString(HBaseExecutor.toValueBytes(Optional.of("a")))),
                () -> assertEquals("3", Bytes.toString(HBaseExecutor.toValueBytes(OptionalInt.of(3)))),
                () -> assertEquals("b", Bytes.toString(HBaseExecutor.toValueBytes(u.Nullable.of("b")))),
                () -> assertEquals("c", Bytes.toString(HBaseExecutor.toValueBytes(Holder.of("c")))),
                () -> assertEquals("", Bytes.toString(HBaseExecutor.toValueBytes(""))));
    }

    @Test
    public void testCyclicHoldersRejectedAndDeepRowKeysUnwrapWithoutRecursion() {
        final Holder<Object> cyclic = new Holder<>();
        cyclic.setValue(Optional.of(u.Nullable.of(cyclic)));
        final AnyPut put = AnyPut.of("row");

        assertTimeoutPreemptively(Duration.ofSeconds(10), () -> {
            assertThrows(IllegalArgumentException.class, () -> AnyGet.of(cyclic));
            assertThrows(IllegalArgumentException.class, () -> AnyDelete.of(cyclic, 0, 1));
            assertThrows(IllegalArgumentException.class, () -> put.addColumn("f", "q", cyclic));
            assertThrows(IllegalArgumentException.class, () -> put.setAttribute("key", cyclic));
            assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.isSkippedValue(cyclic, null));
        });
        assertEquals(0, put.size());
        assertEquals(Map.of(), put.getAttributesMap());

        final Holder<Object> root = Holder.of("row");
        Object wrapper = root;
        for (int i = 0; i < 20_000; i++) {
            wrapper = Optional.of(wrapper);
        }
        final Object key = wrapper;
        assertArrayEquals("row".getBytes(StandardCharsets.UTF_8), AnyGet.of(key).getRow());
        root.setValue(AnyGet.of("other"));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.of(key));
        root.setValue(null);
        assertThrows(IllegalArgumentException.class, () -> AnyPut.of(key));
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void testWrapperRowKeysReadBackWithDeclaredElementType() {
        final LongKeyEntity longKey = new LongKeyEntity();
        longKey.setKey(Optional.of(42L));
        longKey.setName("n");
        assertEquals(Long.valueOf(42L), roundTripEntity(longKey, LongKeyEntity.class).getKey().get());

        final HolderKeyEntity holderKey = new HolderKeyEntity();
        holderKey.setKey(Holder.of(Optional.of(7)));
        holderKey.setName("n");
        assertEquals(Optional.of(7), roundTripEntity(holderKey, HolderKeyEntity.class).getKey().value());

        final UOptionalKeyEntity uOptionalKey = new UOptionalKeyEntity();
        uOptionalKey.setKey(u.Optional.of(5L));
        uOptionalKey.setName("n");
        assertEquals(Long.valueOf(5L), roundTripEntity(uOptionalKey, UOptionalKeyEntity.class).getKey().get());

        final RawOptionalKeyEntity rawKey = new RawOptionalKeyEntity();
        rawKey.setKey(Optional.of(5L));
        rawKey.setName("n");
        assertEquals(Optional.of("5"), roundTripEntity(rawKey, RawOptionalKeyEntity.class).getKey());
    }

    // --- Any* factory, slice, cursor, mutation & batch helpers ---

    @Test
    public void testAnyGetAndAnyScanByteBufferSliceCursorAndTimeRangeBounds() {
        final ByteBuffer heap = ByteBuffer.wrap("__user42__".getBytes(StandardCharsets.UTF_8));
        heap.position(2);
        heap.limit(10);
        assertArrayEquals("user42".getBytes(StandardCharsets.UTF_8), AnyGet.of(heap, 0, 6).val().getRow());
        assertEquals(2, heap.position());

        final ByteBuffer direct = ByteBuffer.allocateDirect(10);
        direct.put("__user99__".getBytes(StandardCharsets.UTF_8));
        direct.position(2);
        direct.limit(10);
        assertArrayEquals("user99".getBytes(StandardCharsets.UTF_8), AnyGet.of(direct, 0, 6).val().getRow());
        assertEquals(2, direct.position());

        final byte[] bytes = Bytes.toBytes("0123456789");
        final ByteBuffer readOnly = ByteBuffer.wrap(bytes).asReadOnlyBuffer();
        readOnly.position(2);
        assertFalse(readOnly.hasArray());
        assertArrayEquals(Bytes.toBytes("345"), AnyGet.of(readOnly, 1, 3).getRow());
        assertEquals(2, readOnly.position());

        final ByteBuffer direct2 = ByteBuffer.allocateDirect(bytes.length).put(bytes);
        direct2.position(4);
        assertArrayEquals(Bytes.toBytes("56"), AnyGet.of(direct2, 1, 2).getRow());
        assertEquals(4, direct2.position());

        final ByteBuffer sliced = ByteBuffer.wrap(bytes, 3, 7).slice();
        assertEquals(3, sliced.arrayOffset());
        sliced.position(1);
        assertArrayEquals(Bytes.toBytes("567"), AnyGet.of(sliced, 1, 3).getRow());
        assertEquals(1, sliced.position());
        assertArrayEquals(Bytes.toBytes("456789"), AnyGet.of(sliced, 0, 6).getRow());

        assertThrows(IllegalArgumentException.class, () -> AnyGet.of("k").setTimeRange(20L, 10L));
        assertThrows(IllegalArgumentException.class, () -> AnyGet.of("k").setTimeRange(-1L, 10L));
        assertThrows(IllegalArgumentException.class, () -> AnyGet.of("k").setTimestamp(-1L));

        final List<org.apache.hadoop.hbase.client.Get> empty = AnyGet.toGet(Collections.emptyList());
        assertTrue(empty.isEmpty());
        empty.add(new org.apache.hadoop.hbase.client.Get(Bytes.toBytes("k")));
        assertEquals(1, empty.size());

        final ByteBuffer scanBuf = ByteBuffer.wrap("xxrowAyy".getBytes(StandardCharsets.UTF_8));
        scanBuf.position(2);
        scanBuf.limit(6);
        final AnyScan scan = AnyScan.create().withStartRow(scanBuf).withStopRow(scanBuf, false).setRowPrefixFilter(scanBuf);
        assertArrayEquals("rowA".getBytes(StandardCharsets.UTF_8), scan.val().getStartRow());
        assertEquals(2, scanBuf.position());

        assertThrows(IllegalArgumentException.class, () -> AnyScan.create().setTimeRange(100L, 50L));
        assertThrows(IllegalArgumentException.class, () -> AnyScan.create().setTimeRange(-5L, 50L));
        assertThrows(IllegalArgumentException.class, () -> AnyScan.create().setTimestamp(-1L));

        final AnyScan unbounded = AnyScan.createScanFromCursor(ClientUtil.createCursor(null));
        assertNotNull(unbounded.getStartRow());
        assertEquals(0, unbounded.getStartRow().length);
        assertTrue(unbounded.includeStartRow());

        final byte[] row = Bytes.toBytes("r5");
        final AnyScan resumed = AnyScan.createScanFromCursor(ClientUtil.createCursor(row));
        assertArrayEquals(row, resumed.getStartRow());
        assertTrue(resumed.includeStartRow());

        final Cursor mockCursor = mock(Cursor.class);
        when(mockCursor.getRow()).thenReturn(new byte[] { 1, 2, 3 });
        assertArrayEquals(new byte[] { 1, 2, 3 }, AnyScan.createScanFromCursor(mockCursor).getStartRow());
        assertThrows(IllegalArgumentException.class, () -> AnyScan.createScanFromCursor(null));
    }

    @Test
    public void testObjectRowKeySliceFactoriesAndJsonSerializationFailures() throws Exception {
        final byte[] expected = "row".getBytes(StandardCharsets.UTF_8);
        assertArrayEquals(expected, AnyAppend.of("xxrowyy", 2, 3).getRow());
        assertArrayEquals(expected, AnyIncrement.of("xxrowyy", 2, 3).getRow());
        assertFalse(AnyAppend.of("row").equals(AnyAppend.of("another")));
        assertFalse(AnyIncrement.of("row").equals(AnyIncrement.of("another")));

        final Operation operation = mock(Operation.class);
        final IOException failure = new IOException("serialization failure");
        when(operation.toJSON()).thenThrow(failure);
        when(operation.toJSON(7)).thenThrow(failure);
        final TestOperation wrapper = new TestOperation(operation);
        assertSame(failure, assertThrows(UncheckedIOException.class, wrapper::toJson).getCause());
        assertSame(failure, assertThrows(UncheckedIOException.class, () -> wrapper.toJson(7)).getCause());
    }

    @Test
    public void testPrebuiltCellsCannotQueueNegativeTimestamps() throws Exception {
        final byte[] row = Bytes.toBytes("row");
        final byte[] family = Bytes.toBytes("payload");
        final byte[] value = Bytes.toBytes(42L);
        final Cell invalid = new KeyValue(row, family, null, -1L, value);
        final Cell invalidDelete = new KeyValue(row, family, null, -1L, KeyValue.Type.DeleteFamily);
        final AnyPut put = AnyPut.of(row);
        final AnyDelete delete = AnyDelete.of(row).addFamily("existing");
        final AnyIncrement increment = AnyIncrement.of(row);
        final AnyAppend append = AnyAppend.of(row);

        assertThrows(IllegalArgumentException.class, () -> put.add(invalid));
        assertThrows(IllegalArgumentException.class, () -> delete.add(invalidDelete));
        assertThrows(IllegalArgumentException.class, () -> increment.add(invalid));
        assertThrows(IllegalArgumentException.class, () -> append.add(invalid));
        assertTrue(put.isEmpty());
        assertEquals(1, delete.size());
        assertTrue(increment.isEmpty());
        assertTrue(append.isEmpty());

        assertEquals(1, put.add(new KeyValue(row, family, null, 0L, value)).size());
        assertThrows(WrongRowIOException.class, () -> AnyPut.of("other").add(invalid));
        assertThrows(WrongRowIOException.class, () -> AnyDelete.of("other").add(invalidDelete));
        assertThrows(WrongRowIOException.class, () -> AnyIncrement.of("other").add(invalid));
    }

    @Test
    @SuppressWarnings("deprecation")
    public void testMutationGetAndHasPreserveNullFamilyEntrySupportUnmodifiableMapAndCheckTimestamps() {
        final AnyPut put = AnyPut.of("r").addColumn("cf", "q", 5L, "v");
        final byte[] nf = Bytes.toBytes("nf");
        put.getFamilyCellMap().put(nf, null);

        assertFalse(put.has("nf", "q"));
        assertTrue(put.getFamilyCellMap().containsKey(nf));
        assertNull(put.getFamilyCellMap().get(nf));
        for (final Predicate<AnyPut> has : allHasOverloads("nf")) {
            assertFalse(has.test(put));
            assertTrue(put.getFamilyCellMap().containsKey(nf));
            assertNull(put.getFamilyCellMap().get(nf));
        }

        assertTrue(put.get("nf", "q").isEmpty());
        assertTrue(put.get(nf, Bytes.toBytes("q")).isEmpty());
        assertNull(put.getFamilyCellMap().get(nf));

        assertTrue(put.has("cf", "q"));
        assertEquals(1, put.get("cf", "q").size());
        for (final Predicate<AnyPut> has : allHasOverloads("cf")) {
            assertTrue(has.test(put));
        }

        final AnyPut latestTsPut = AnyPut.of("row").addColumn("cf", "q", "v");
        assertTrue(latestTsPut.has(Bytes.toBytes("cf"), Bytes.toBytes("q"), HConstants.LATEST_TIMESTAMP));
        assertFalse(latestTsPut.has(Bytes.toBytes("cf"), Bytes.toBytes("q"), 42L));
        assertFalse(latestTsPut.has(Bytes.toBytes("missing"), Bytes.toBytes("q"), HConstants.LATEST_TIMESTAMP));

        final byte[] cf = Bytes.toBytes("cf");
        final byte[] q = Bytes.toBytes("q");
        final NavigableMap<byte[], List<Cell>> familyMap = new TreeMap<>(Bytes.BYTES_COMPARATOR);
        familyMap.put(cf, null);

        final Put nativePut = new Put(Bytes.toBytes("r2"));
        nativePut.setFamilyCellMap(Collections.unmodifiableNavigableMap(familyMap));
        final AnyPut wrapped = AnyPut.create(List.of(nativePut)).get(0);

        for (final Predicate<AnyPut> has : allHasOverloads("cf")) {
            assertFalse(has.test(wrapped));
        }
        for (final Predicate<AnyPut> has : allHasOverloads("other")) {
            assertFalse(has.test(wrapped));
        }
        assertTrue(wrapped.get("cf", "q").isEmpty());
        assertTrue(wrapped.get(cf, q).isEmpty());
        assertTrue(wrapped.get("other", "q").isEmpty());
        assertNull(wrapped.getFamilyCellMap().get(cf));
    }

    @Test
    public void testBatchPutFactoriesReResolveMetadataPreserveFamilyKeysAndTraverseOnce() {
        assertTrue(AnyPut.toPut(Collections.emptyList()).isEmpty());

        final AnyPut existingPut = AnyPut.of("row").addColumn("family", "name", "Ada");
        assertSame(existingPut, AnyPut.create(List.of(existingPut), NamingPolicy.SNAKE_CASE).getFirst());
        assertSame(existingPut, AnyPut.create(List.of(existingPut), List.of("name")).getFirst());
        assertSame(existingPut, AnyPut.create(List.of(existingPut), List.of("name"), NamingPolicy.SNAKE_CASE).getFirst());
        assertSame(existingPut.val(), AnyPut.toPut(List.of(existingPut), NamingPolicy.SNAKE_CASE).getFirst());
        final VersionedEntity entityWithMissing = new VersionedEntity();
        entityWithMissing.setId(7);
        assertThrows(IllegalArgumentException.class, () -> AnyPut.create(entityWithMissing, List.of("missing")));

        final BaseUser u1 = new BaseUser("u1", "Alice");
        final AdminUser u2 = new AdminUser("u2", "Bob", "ADMIN");
        final List<Put> subclassPuts = AnyPut.toPut(Arrays.asList(u1, u2));
        assertEquals(2, subclassPuts.size());
        assertArrayEquals(Bytes.toBytes("Alice"), CellUtil.cloneValue(subclassPuts.get(0).get(Bytes.toBytes("info"), Bytes.toBytes("name")).get(0)));
        assertFalse(subclassPuts.get(1).get(Bytes.toBytes("info"), Bytes.toBytes("role")).isEmpty());

        final List<Object> entities = Arrays.asList(new PersonRow("u1", "Ann"), new DeviceRow("s1", "X1"), new PersonRow("u2", "Bob"));
        final List<Function<List<Object>, List<Put>>> factories = List.of(es -> AnyPut.create(es).stream().map(AnyPut::val).toList(),
                es -> AnyPut.create(es, NamingPolicy.CAMEL_CASE).stream().map(AnyPut::val).toList(), AnyPut::toPut);

        for (final Function<List<Object>, List<Put>> factory : factories) {
            final List<Put> puts = factory.apply(entities);
            assertEquals(3, puts.size());
            assertEquals("u1", Bytes.toString(puts.get(0).getRow()));
            assertEquals(List.of("p:nm=Ann"), describeCells(puts.get(0)));
            assertEquals("s1", Bytes.toString(puts.get(1).getRow()));
            assertEquals(List.of("d:mdl=X1"), describeCells(puts.get(1)));
            assertEquals("u2", Bytes.toString(puts.get(2).getRow()));
            assertEquals(List.of("p:nm=Bob"), describeCells(puts.get(2)));
        }

        final List<Object> selectable = Arrays.asList(new TagRow("t1", "red", "n1"), new BadgeRow("b1", "gold"), new TagRow("t2", "blue", "n2"));
        final List<Function<List<Object>, List<AnyPut>>> selectingFactories = List.of(es -> AnyPut.create(es, List.of("label")),
                es -> AnyPut.create(es, List.of("label"), NamingPolicy.CAMEL_CASE));
        for (final Function<List<Object>, List<AnyPut>> factory : selectingFactories) {
            final List<AnyPut> puts = factory.apply(selectable);
            assertEquals(List.of("t:lb=red"), describeCells(puts.get(0).val()));
            assertEquals(List.of("b:bl=gold"), describeCells(puts.get(1).val()));
            assertEquals(List.of("t:lb=blue"), describeCells(puts.get(2).val()));
        }

        final List<Function<List<Object>, List<AnyPut>>> tagOnlyFactories = List.of(es -> AnyPut.create(es, List.of("note")),
                es -> AnyPut.create(es, List.of("note"), NamingPolicy.CAMEL_CASE));
        for (final Function<List<Object>, List<AnyPut>> factory : tagOnlyFactories) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> factory.apply(selectable));
            assertTrue(e.getMessage().contains(BadgeRow.class.getSimpleName()), e.getMessage());
            assertTrue(e.getMessage().contains("doesn't have the specified property: note"), e.getMessage());
            assertEquals(List.of("t:note=n1"), describeCells(factory.apply(List.of(selectable.get(0))).get(0).val()));
        }

        final List<Object> tags = Arrays.asList(new TagRow("t1", "red", "n1"), new TagRow("t2", "blue", "n2"));
        final List<Function<List<Object>, List<Put>>> allPutFactories = List.of(es -> AnyPut.create(es).stream().map(AnyPut::val).toList(),
                es -> AnyPut.create(es, NamingPolicy.CAMEL_CASE).stream().map(AnyPut::val).toList(),
                es -> AnyPut.create(es, List.of("label", "note")).stream().map(AnyPut::val).toList(),
                es -> AnyPut.create(es, List.of("label", "note"), NamingPolicy.CAMEL_CASE).stream().map(AnyPut::val).toList(), AnyPut::toPut);

        for (final Function<List<Object>, List<Put>> factory : allPutFactories) {
            final List<Put> puts = factory.apply(tags);
            final byte[] firstKey = puts.get(0).getFamilyCellMap().firstKey();
            final byte[] secondKey = puts.get(1).getFamilyCellMap().firstKey();
            assertEquals("t", Bytes.toString(firstKey));
            assertNotSame(firstKey, secondKey);
            firstKey[0] = 'x';
            assertEquals("t", Bytes.toString(puts.get(1).getFamilyCellMap().firstKey()));
            assertEquals(List.of("t:lb=blue", "t:note=n2"), describeCells(puts.get(1)));
        }

        final TagRow onePassRow = new TagRow("key", "Ada", "n");
        final List<Put> onePassPuts = AnyPut.toPut(new OnePassBatch(List.of(onePassRow, onePassRow)));
        final Cell firstCell = onePassPuts.get(0).getFamilyCellMap().firstEntry().getValue().get(0);
        firstCell.getQualifierArray()[firstCell.getQualifierOffset()] = 'X';
        assertTrue(onePassPuts.get(1).has(Bytes.toBytes("t"), Bytes.toBytes("lb")));

        final List<AnyPut> converted = AnyPut.create(new OnePassBatch(List.of(onePassRow, onePassPuts.get(1))));
        assertTrue(converted.get(0).has("t", "lb", "Ada"));
        assertTrue(converted.get(1).has("t", "lb", "Ada"));
    }

    // --- Helpers & Fixtures ---

    private static List<Predicate<AnyPut>> allHasOverloads(final String family) {
        final byte[] f = Bytes.toBytes(family);
        final byte[] q = Bytes.toBytes("q");
        final byte[] v = Bytes.toBytes("v");
        return List.of(p -> p.has(family, "q"), p -> p.has(family, "q", 5L), p -> p.has(family, "q", "v"), p -> p.has(family, "q", 5L, "v"), p -> p.has(f, q),
                p -> p.has(f, q, 5L), p -> p.has(f, q, v), p -> p.has(f, q, 5L, v));
    }

    private static <T> T roundTripEntity(final T entity, final Class<T> cls) {
        final List<Cell> cells = new ArrayList<>();
        AnyPut.create(entity).val().getFamilyCellMap().values().forEach(cells::addAll);
        return HBaseExecutor.toEntity(Result.create(cells), cls);
    }

    private static List<String> describeCells(final Put put) {
        final List<String> result = new ArrayList<>();
        for (final List<Cell> familyCells : put.getFamilyCellMap().values()) {
            for (final Cell c : familyCells) {
                result.add(Bytes.toString(CellUtil.cloneFamily(c)) + ":" + Bytes.toString(CellUtil.cloneQualifier(c)) + "="
                        + Bytes.toString(CellUtil.cloneValue(c)));
            }
        }
        return result;
    }

    private static final class TestOperation extends AnyOperation<TestOperation> {
        TestOperation(final Operation operation) {
            super(operation);
        }
    }

    private static final class OnePassBatch extends AbstractCollection<Object> {
        private final List<Object> rows;
        private boolean consumed;

        OnePassBatch(final List<Object> rows) {
            this.rows = rows;
        }

        @Override
        public Iterator<Object> iterator() {
            if (consumed) {
                throw new AssertionError("Input was read twice");
            }
            consumed = true;
            return rows.iterator();
        }

        @Override
        public int size() {
            return rows.size();
        }
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    @com.landawn.abacus.annotation.Table("test_table")
    @ColumnFamily("info")
    public static class Bean {
        @Id
        private String id;
        @Column("user_name")
        private String name;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class PlainBean {
        @Id
        private String id;
        private String guid;
    }

    @Data
    @NoArgsConstructor
    public static class IdName {
        private String id;
        private String name;
    }

    @Data
    @NoArgsConstructor
    public static class PlainNoIdBean {
        private String name;
    }

    public static class GetterOnlyIdEntity {
        private String id;
        private String name;

        public String getId() {
            return id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class SetterOnlyIdEntity {
        private String id;
        private String name;

        public void setId(final String id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    @Data
    public static class SingleColumnRowKeyEntity {
        private HBaseColumn<String> col;
        private String name;
    }

    @Data
    public static class ColumnListRowKeyEntity {
        private List<HBaseColumn<String>> cols;
        private String name;
    }

    @Data
    public static class ColumnMapRowKeyEntity {
        private Map<String, HBaseColumn<String>> cols;
        private String name;
    }

    @Data
    public static class TwoIdEntity {
        @Id
        private String leftId;
        @Id
        private String rightId;
    }

    @ColumnFamily("cf")
    public static class RegisteredRow {
        private String id;
        private String externalKey;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getExternalKey() {
            return externalKey;
        }

        public void setExternalKey(final String externalKey) {
            this.externalKey = externalKey;
        }
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class ConcurrencyNested {
        private String street;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    @ColumnFamily("cf")
    public static class ConcurrencyBean {
        @Id
        private String id;
        @Column("n")
        private String name;
        private ConcurrencyNested address;
    }

    @Data
    @NoArgsConstructor
    public static class LongKeyEntity {
        @Id
        private Optional<Long> key;
        @ColumnFamily("f")
        private String name;
    }

    @Data
    @NoArgsConstructor
    public static class HolderKeyEntity {
        @Id
        private Holder<Optional<Integer>> key;
        @ColumnFamily("f")
        private String name;
    }

    @Data
    @NoArgsConstructor
    public static class UOptionalKeyEntity {
        @Id
        private u.Optional<Long> key;
        @ColumnFamily("f")
        private String name;
    }

    @SuppressWarnings("rawtypes")
    @Data
    @NoArgsConstructor
    public static class RawOptionalKeyEntity {
        @Id
        private Optional key;
        @ColumnFamily("f")
        private String name;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class BaseUser {
        @Id
        private String id;
        @ColumnFamily("info")
        @Column("name")
        private String name;
    }

    @Data
    @NoArgsConstructor
    @EqualsAndHashCode(callSuper = true)
    public static class AdminUser extends BaseUser {
        @ColumnFamily("info")
        @Column("role")
        private String role;

        AdminUser(final String id, final String name, final String role) {
            super(id, name);
            this.role = role;
        }
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class PersonRow {
        @Id
        private String id;
        @ColumnFamily("p")
        @Column("nm")
        private String name;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class DeviceRow {
        @Id
        private String serial;
        @ColumnFamily("d")
        @Column("mdl")
        private String model;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class TagRow {
        @Id
        private String tagId;
        @ColumnFamily("t")
        @Column("lb")
        private String label;
        @ColumnFamily("t")
        private String note;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class BadgeRow {
        @Id
        private String code;
        @ColumnFamily("b")
        @Column("bl")
        private String label;
    }
}
