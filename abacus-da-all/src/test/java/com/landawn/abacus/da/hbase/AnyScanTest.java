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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.DoNotRetryIOException;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.ClientAsyncPrefetchScanner;
import org.apache.hadoop.hbase.client.ClientScanner;
import org.apache.hadoop.hbase.client.ClientSimpleScanner;
import org.apache.hadoop.hbase.client.ClusterConnection;
import org.apache.hadoop.hbase.client.ConnectionConfiguration;
import org.apache.hadoop.hbase.client.ConnectionImplementation;
import org.apache.hadoop.hbase.client.ConnectionRegistry;
import org.apache.hadoop.hbase.client.Consistency;
import org.apache.hadoop.hbase.client.Cursor;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.IsolationLevel;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.client.RegionInfoBuilder;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.ReversedClientScanner;
import org.apache.hadoop.hbase.client.RpcRetryingCaller;
import org.apache.hadoop.hbase.client.RpcRetryingCallerFactory;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Scan.ReadType;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.filter.Filter;
import org.apache.hadoop.hbase.filter.IncompatibleFilterException;
import org.apache.hadoop.hbase.filter.PageFilter;
import org.apache.hadoop.hbase.filter.PrefixFilter;
import org.apache.hadoop.hbase.io.TimeRange;
import org.apache.hadoop.hbase.ipc.HBaseRpcController;
import org.apache.hadoop.hbase.ipc.RpcControllerFactory;
import org.apache.hadoop.hbase.shaded.protobuf.ProtobufUtil;
import org.apache.hadoop.hbase.shaded.protobuf.RequestConverter;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.u.Nullable;

/**
 * Unit tests for {@link AnyScan} (no live HBase), ordered to mirror {@code AnyScan.java}.
 */
public class AnyScanTest extends TestBase {

    private static final String CACHING_KEY = "hbase.client.scanner.caching";
    private static final String MAX_RESULT_SIZE_KEY = "hbase.client.scanner.max.result.size";
    private static final String ASYNC_PREFETCH_KEY = "hbase.client.scanner.async.prefetch";

    // Factory methods: create(), createScanFromCursor(...), of(...)

    @Test
    public void testCreate_defaultConfiguration() {
        AnyScan scan = AnyScan.create();
        assertNotNull(scan);
        assertNotNull(scan.val());
        assertFalse(scan.hasFamilies());
        assertEquals(0, scan.numFamilies());
    }

    @Test
    public void testCreateScanFromCursor_nullCursor_throwsIae() {
        assertThrows(IllegalArgumentException.class, () -> AnyScan.createScanFromCursor((Cursor) null));
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testOf_startRow_stopRow_andFilter() {
        AnyScan startOnly = AnyScan.of("start-row");
        assertNotNull(startOnly);
        assertArrayEquals(Bytes.toBytes("start-row"), startOnly.getStartRow());

        AnyScan range = AnyScan.of("a", "z");
        assertArrayEquals(Bytes.toBytes("a"), range.getStartRow());
        assertArrayEquals(Bytes.toBytes("z"), range.getStopRow());

        Filter filter = new PrefixFilter(Bytes.toBytes("user_"));
        AnyScan filtered = AnyScan.of("user_001", filter);
        assertArrayEquals(Bytes.toBytes("user_001"), filtered.getStartRow());
        assertSame(filter, filtered.getFilter());
        assertTrue(filtered.hasFilter());
    }

    @Test
    public void testOf_wrappingExistingScan_sharesBackingInstance() {
        Scan raw = new Scan();
        raw.setCaching(50);
        AnyScan scan = AnyScan.of(raw);
        assertSame(raw, scan.val());
        assertEquals(50, scan.getCaching());

        scan.setCaching(75);
        assertEquals(75, raw.getCaching());
        assertNotSame(scan.val(), new Scan());
    }

    @Test
    public void testOf_fromGet_andNullGetThrowsIae() {
        Get get = new Get(Bytes.toBytes("row-from-get"));
        AnyScan scan = AnyScan.of(get);
        assertNotNull(scan);
        assertNotNull(scan.val());
        assertArrayEquals(Bytes.toBytes("row-from-get"), scan.getStartRow());

        assertThrows(IllegalArgumentException.class, () -> AnyScan.of((Get) null));
    }

    @Test
    public void testOf_anyGet_preservesRowFamiliesAndRejectsNull() {
        final AnyGet get = AnyGet.of("row-get").addColumn("cf", "q").readVersions(4);
        final AnyScan scan = AnyScan.of(get);

        assertTrue(scan.isGetScan());
        assertArrayEquals(Bytes.toBytes("row-get"), scan.getStartRow());
        assertArrayEquals(Bytes.toBytes("row-get"), scan.getStopRow());
        assertEquals(4, scan.getMaxVersions());
        assertEquals(1, scan.numFamilies());
        assertThrows(IllegalArgumentException.class, () -> AnyScan.of((AnyGet) null));
    }

    @Test
    public void testOf_anyGetFromExistenceCheck_stillReturnsCells() throws Exception {
        final AnyScan scan = AnyScan.of(AnyGet.of("row").addFamily("cf").setCheckExistenceOnly(true));

        assertTrue(scan.isGetScan());
        assertFalse(scan.hasFilter());
        assertFalse(toProto(scan).getColumnList().isEmpty());
    }

    // val()

    @Test
    public void testVal_returnsConsistentUnderlyingScan() {
        AnyScan scan = AnyScan.create();
        assertNotNull(scan.val());
        assertSame(scan.val(), scan.val());
    }

    // Inherited covariant setters

    @Test
    public void testSetAttribute_byteArrayAndNullNameValidation() {
        final AnyScan scan = AnyScan.create();
        final byte[] raw = Bytes.toBytes("raw-val");
        assertSame(scan, scan.setAttribute("trace", raw));
        assertSame(raw, scan.getAttribute("trace"));
        assertSame(scan, scan.setAttribute("trace", (byte[]) null));
        assertNull(scan.getAttribute("trace"));
        assertSame(scan, scan.setAttribute("trace", "value"));
        assertArrayEquals("value".getBytes(StandardCharsets.UTF_8), scan.getAttribute("trace"));

        assertThrows(IllegalArgumentException.class, () -> scan.setAttribute(null, raw));
        assertThrows(IllegalArgumentException.class, () -> scan.setAttribute(null, "v"));
    }

    @Test
    public void testInheritedQuerySetters_returnSelfAndPersist() {
        AnyScan scan = AnyScan.create();
        assertNull(scan.getACL());

        Filter filter = new PrefixFilter(Bytes.toBytes("foo"));
        assertSame(scan, scan.setFilter(filter));
        assertTrue(scan.hasFilter());
        assertSame(filter, scan.getFilter());

        assertSame(scan, scan.setConsistency(Consistency.TIMELINE));
        assertEquals(Consistency.TIMELINE, scan.getConsistency());

        assertSame(scan, scan.setReplicaId(1));
        assertEquals(1, scan.getReplicaId());

        assertSame(scan, scan.setIsolationLevel(IsolationLevel.READ_UNCOMMITTED));
        assertEquals(IsolationLevel.READ_UNCOMMITTED, scan.getIsolationLevel());

        assertSame(scan, scan.setLoadColumnFamiliesOnDemand(true));
        assertEquals(Boolean.TRUE, scan.getLoadColumnFamiliesOnDemandValue());
        assertTrue(scan.doLoadColumnFamiliesOnDemand());
    }

    // isGetScan / hasFamilies / numFamilies / getFamilies / addFamily / getFamilyMap / setFamilyMap / setColumnFamilyTimeRange / addColumn

    @Test
    public void testIsGetScan_defaultFalse() {
        assertFalse(AnyScan.create().isGetScan());
    }

    @Test
    public void testAddFamily_andGetFamilies_andHasFamilies() {
        AnyScan scan = AnyScan.create();
        assertFalse(scan.hasFamilies());
        assertSame(scan, scan.addFamily("cf1"));
        scan.addFamily(Bytes.toBytes("cf2"));

        assertTrue(scan.hasFamilies());
        assertEquals(2, scan.numFamilies());
        byte[][] families = scan.getFamilies();
        assertNotNull(families);
        assertEquals(2, families.length);
    }

    @Test
    public void testAddColumn_stringAndByteArray_andGetFamilyMap() {
        AnyScan byString = AnyScan.create().addColumn("cf", "q");
        assertEquals(1, byString.numFamilies());
        Map<byte[], NavigableSet<byte[]>> map = byString.getFamilyMap();
        assertNotNull(map);
        assertEquals(1, map.size());

        AnyScan byBytes = AnyScan.create().addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"));
        assertEquals(1, byBytes.numFamilies());
    }

    @Test
    public void testAddColumn_limitsEarlierFamilyAndAddFamilyResetsEarlierColumns() {
        final byte[] cf = Bytes.toBytes("cf");
        final byte[] q = Bytes.toBytes("q");

        final AnyScan columnAfterFamily = AnyScan.create().addFamily("cf").addColumn("cf", "q");
        final AnyScan columnAfterFamilyBytes = AnyScan.create().addFamily(cf).addColumn(cf, q);
        final AnyScan familyAfterColumnBytes = AnyScan.create().addColumn(cf, q).addColumn(cf, Bytes.toBytes("q2")).addFamily(cf);

        assertAll(() -> {
            final NavigableSet<byte[]> qualifiers = columnAfterFamily.getFamilyMap().get(cf);
            assertNotNull(qualifiers);
            assertEquals(1, qualifiers.size());
            assertArrayEquals(q, qualifiers.first());
        }, () -> {
            final NavigableSet<byte[]> qualifiers = columnAfterFamilyBytes.getFamilyMap().get(cf);
            assertNotNull(qualifiers);
            assertEquals(1, qualifiers.size());
            assertArrayEquals(q, qualifiers.first());
        }, () -> {
            assertTrue(familyAfterColumnBytes.getFamilyMap().containsKey(cf));
            assertNull(familyAfterColumnBytes.getFamilyMap().get(cf));
        });
    }

    @Test
    public void testSetFamilyMap_returnsSelfAndRequiresBytesComparator() {
        final Map<byte[], NavigableSet<byte[]>> comparatorMap = new TreeMap<>(Bytes.BYTES_COMPARATOR);
        NavigableSet<byte[]> qualifiers = new TreeSet<>(Bytes.BYTES_COMPARATOR);
        qualifiers.add(Bytes.toBytes("q"));
        comparatorMap.put(Bytes.toBytes("cf"), qualifiers);

        AnyScan scan = AnyScan.create();
        assertSame(scan, scan.setFamilyMap(comparatorMap));
        assertSame(comparatorMap, scan.getFamilyMap());
        assertEquals(1, scan.numFamilies());

        final Map<byte[], NavigableSet<byte[]>> allQualifiersMap = new TreeMap<>(Bytes.BYTES_COMPARATOR);
        allQualifiersMap.put(Bytes.toBytes("cf"), null);
        final Map<byte[], NavigableSet<byte[]>> hashMap = new HashMap<>();
        hashMap.put(Bytes.toBytes("cf"), null);

        assertAll(() -> assertSame(allQualifiersMap, AnyScan.create().setFamilyMap(allQualifiersMap).getFamilyMap()),
                () -> assertEquals(1, AnyScan.create().setFamilyMap(allQualifiersMap).addFamily("cf").addColumn("cf", "q").numFamilies()),
                () -> assertEquals(2, AnyScan.create().setFamilyMap(hashMap).addFamily("cf").numFamilies()),
                () -> assertThrows(ClassCastException.class, () -> AnyScan.create().setFamilyMap(new TreeMap<>()).addFamily("cf")),
                () -> assertThrows(ClassCastException.class, () -> AnyScan.create().setFamilyMap(new TreeMap<>()).addColumn("cf", "q")));
    }

    @Test
    public void testSetColumnFamilyTimeRange_stringAndByteArray() {
        AnyScan byString = AnyScan.create();
        assertSame(byString, byString.setColumnFamilyTimeRange("cf", 100L, 200L));
        Map<byte[], TimeRange> tr = byString.getColumnFamilyTimeRange();
        assertNotNull(tr);
        assertEquals(1, tr.size());

        AnyScan byBytes = AnyScan.create();
        assertSame(byBytes, byBytes.setColumnFamilyTimeRange(Bytes.toBytes("cf"), 100L, 200L));
        assertEquals(1, byBytes.getColumnFamilyTimeRange().size());
    }

    @Test
    public void testInvalidFamilies_rejectedBeforeChangingQuery() {
        final AnyScan query = AnyScan.create();
        for (final String name : new String[] { null, "", "f".repeat(128), "\u00e9".repeat(64) }) {
            final byte[] family = name == null ? null : Bytes.toBytes(name);
            assertThrows(IllegalArgumentException.class, () -> query.addFamily(name));
            assertThrows(IllegalArgumentException.class, () -> query.addFamily(family));
            assertThrows(IllegalArgumentException.class, () -> query.addColumn(name, "q"));
            assertThrows(IllegalArgumentException.class, () -> query.addColumn(family, Bytes.toBytes("q")));
            assertThrows(IllegalArgumentException.class, () -> query.setColumnFamilyTimeRange(name, 1L, 2L));
            assertThrows(IllegalArgumentException.class, () -> query.setColumnFamilyTimeRange(family, 1L, 2L));
        }

        assertEquals(0, query.numFamilies());
        assertTrue(query.getColumnFamilyTimeRange().isEmpty());
    }

    @Test
    public void testMaximumFamilyLengthAndEmptyQualifier_canBeSerialized() throws Exception {
        final String name = "\u00e9".repeat(63) + "x";
        final ClientProtos.Scan wholeFamily = toProto(AnyScan.create().addFamily(name));
        assertEquals(127, wholeFamily.getColumn(0).getFamily().size());
        assertEquals(0, wholeFamily.getColumn(0).getQualifierCount());

        final ClientProtos.Scan column = toProto(AnyScan.create().addColumn(Bytes.toBytes(name), null).setColumnFamilyTimeRange(name, 1L, 2L));
        assertEquals(1, column.getColumnCount());
        assertEquals(127, column.getColumn(0).getFamily().size());
        assertTrue(column.getColumn(0).getQualifier(0).isEmpty());
        assertEquals(1, column.getCfTimeRangeCount());
        assertEquals(127, column.getCfTimeRange(0).getColumnFamily().size());
    }

    // getTimeRange / setTimeRange / setTimestamp

    @Test
    public void testTimeRange_defaultValidAndInvalid() {
        AnyScan scan = AnyScan.create();
        assertNotNull(scan.getTimeRange());

        assertSame(scan, scan.setTimeRange(100L, 200L));
        TimeRange tr = scan.getTimeRange();
        assertNotNull(tr);
        assertEquals(100L, tr.getMin());
        assertEquals(200L, tr.getMax());

        assertThrows(IllegalArgumentException.class, () -> scan.setTimeRange(200L, 100L));
    }

    @Test
    public void testSetTimeRange_preservesDriverIOExceptionCause() throws IOException {
        final Scan driverScan = mock(Scan.class);
        final IOException failure = new IOException("scan range");
        when(driverScan.setTimeRange(10, 20)).thenThrow(failure);

        final AnyScan request = AnyScan.of(driverScan);
        assertSame(failure, assertThrows(IllegalArgumentException.class, () -> request.setTimeRange(10, 20)).getCause());
    }

    @Test
    public void testSetTimestamp_returnsSelfAndPersists() {
        AnyScan scan = AnyScan.create();
        assertSame(scan, scan.setTimestamp(12345L));
        assertEquals(12345L, scan.getTimeRange().getMin());
    }

    // Start/stop rows & prefix bounds

    @Test
    public void testStartAndStopRows_defaultsAndInclusiveExclusive() {
        AnyScan scan = AnyScan.create();
        assertTrue(scan.includeStartRow());
        assertFalse(scan.includeStopRow());
        assertNotNull(scan.getStartRow());
        assertEquals(0, scan.getStartRow().length);
        assertNotNull(scan.getStopRow());
        assertEquals(0, scan.getStopRow().length);

        assertSame(scan, scan.withStartRow("start"));
        assertArrayEquals(Bytes.toBytes("start"), scan.getStartRow());
        assertSame(scan, scan.withStopRow("stop"));
        assertArrayEquals(Bytes.toBytes("stop"), scan.getStopRow());

        AnyScan exclusiveStart = AnyScan.create().withStartRow("start", false);
        assertFalse(exclusiveStart.includeStartRow());
        assertArrayEquals(Bytes.toBytes("start"), exclusiveStart.getStartRow());

        AnyScan inclusiveStop = AnyScan.create().withStopRow("stop", true);
        assertTrue(inclusiveStop.includeStopRow());
        assertArrayEquals(Bytes.toBytes("stop"), inclusiveStop.getStopRow());
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testNullRowBound_storedAsEmptyUnboundedRow() {
        final Filter filter = new PrefixFilter(Bytes.toBytes("u"));

        assertAll(() -> assertUnboundedStart(AnyScan.create().withStartRow((Object) null), true),
                () -> assertUnboundedStart(AnyScan.create().withStartRow((Object) null, false), false),
                () -> assertUnboundedStop(AnyScan.create().withStopRow((Object) null), false),
                () -> assertUnboundedStop(AnyScan.create().withStopRow((Object) null, true), true), () -> assertUnboundedStart(AnyScan.of((Object) null), true),
                () -> assertUnboundedStart(AnyScan.of((Object) null, "z"), true),
                () -> assertArrayEquals(Bytes.toBytes("z"), AnyScan.of((Object) null, "z").getStopRow()),
                () -> assertUnboundedStop(AnyScan.of("a", (Object) null), false),
                () -> assertArrayEquals(Bytes.toBytes("a"), AnyScan.of("a", (Object) null).getStartRow()),
                () -> assertFalse(AnyScan.of((Object) null, (Object) null).isGetScan()), () -> assertUnboundedStart(AnyScan.of((Object) null, filter), true),
                () -> assertSame(filter, AnyScan.of((Object) null, filter).getFilter()),
                () -> assertUnboundedStart(AnyScan.create().withStartRow("a").withStartRow((Object) null), true),
                () -> assertUnboundedStop(AnyScan.create().withStopRow("z", true).withStopRow((Object) null), false));
    }

    @Test
    public void testNullRowBound_scansWholeTableInHBaseScannerDecisions() throws Exception {
        final Class<?> connectionUtils = Class.forName("org.apache.hadoop.hbase.client.ConnectionUtils");
        final Method noMoreResultsForScan = connectionUtils.getDeclaredMethod("noMoreResultsForScan", Scan.class, RegionInfo.class);
        final Method isEmptyStartRow = connectionUtils.getDeclaredMethod("isEmptyStartRow", byte[].class);
        noMoreResultsForScan.setAccessible(true);
        isEmptyStartRow.setAccessible(true);

        final RegionInfo firstRegion = RegionInfoBuilder.newBuilder(TableName.valueOf("t")).setStartKey(new byte[0]).setEndKey(Bytes.toBytes("m")).build();

        assertAll(() -> assertEquals(Boolean.FALSE, noMoreResultsForScan.invoke(null, AnyScan.create().val(), firstRegion)),
                () -> assertEquals(Boolean.FALSE, noMoreResultsForScan.invoke(null, AnyScan.create().withStopRow((Object) null).val(), firstRegion)),
                () -> assertEquals(Boolean.TRUE, isEmptyStartRow.invoke(null, AnyScan.create().withStartRow((Object) null).setReversed(true).getStartRow())),
                () -> assertEquals(Boolean.TRUE, isEmptyStartRow.invoke(null, AnyScan.create().withStartRow((Object) null, false).getStartRow())));
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testEmptyValueWrapperRowBound_storedAsEmptyUnboundedRow() {
        final Filter filter = new PrefixFilter(Bytes.toBytes("u"));

        assertAll(() -> assertUnboundedStart(AnyScan.create().withStartRow(Optional.empty()), true),
                () -> assertUnboundedStart(AnyScan.create().withStartRow(Nullable.empty(), false), false),
                () -> assertUnboundedStop(AnyScan.create().withStopRow(OptionalInt.empty()), false),
                () -> assertUnboundedStop(AnyScan.create().withStopRow(Holder.of(null), true), true),
                () -> assertUnboundedStart(AnyScan.of(Optional.empty()), true),
                () -> assertUnboundedStart(AnyScan.of(Optional.empty(), Optional.empty()), true),
                () -> assertUnboundedStop(AnyScan.of(Optional.empty(), Optional.empty()), false),
                () -> assertUnboundedStart(AnyScan.of(com.landawn.abacus.util.u.Optional.empty(), filter), true),
                () -> assertArrayEquals(Bytes.toBytes("a"), AnyScan.create().withStartRow(Optional.of("a")).getStartRow()));
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testRowBounds_operationAsRowKey_throwsIae() {
        final Object anyGet = AnyGet.of("r");
        final Object scan = new Scan();
        final Filter filter = null;

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> AnyScan.of(anyGet)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyScan.of("a", scan)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyScan.of(anyGet, filter)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyScan.create().withStartRow(anyGet)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyScan.create().withStartRow(scan, false)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyScan.create().withStopRow(anyGet)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyScan.create().withStopRow(anyGet, true)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyScan.create().setRowPrefixFilter(scan)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyScan.create().setStartStopRowForPrefixScan(anyGet)),
                () -> assertEquals(0, AnyScan.create().withStopRow((Object) null, true).getStopRow().length));
    }

    // setRowPrefixFilter / setStartStopRowForPrefixScan

    @Test
    public void testSetStartStopRowForPrefixScan_replacesEarlierBounds() {
        final AnyScan scan = AnyScan.create().withStartRow("a", false).withStopRow("z", true);
        assertFalse(scan.includeStartRow());
        assertTrue(scan.includeStopRow());

        assertSame(scan, scan.setStartStopRowForPrefixScan("user_"));

        assertArrayEquals(Bytes.toBytes("user_"), scan.getStartRow());
        assertTrue(scan.includeStartRow());
        assertArrayEquals(Bytes.toBytes("user`"), scan.getStopRow());
        assertFalse(scan.includeStopRow());

        scan.setStartStopRowForPrefixScan(new byte[] { 'a', (byte) 0xFF });
        assertArrayEquals(new byte[] { 'b' }, scan.getStopRow());
        scan.setStartStopRowForPrefixScan(new byte[] { (byte) 0xFF });
        assertArrayEquals(new byte[] { (byte) 0xFF }, scan.getStartRow());
        assertEquals(0, scan.getStopRow().length);

        scan.setStartStopRowForPrefixScan((Object) null);
        assertEquals(0, scan.getStartRow().length);
        assertEquals(0, scan.getStopRow().length);
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testSetRowPrefixFilter_sameBoundRulesAsPrefixScan() {
        final AnyScan scan = AnyScan.create().withStartRow("a", false).withStopRow("z", true);

        assertSame(scan, scan.setRowPrefixFilter("user_"));

        assertArrayEquals(Bytes.toBytes("user_"), scan.getStartRow());
        assertTrue(scan.includeStartRow());
        assertArrayEquals(Bytes.toBytes("user`"), scan.getStopRow());
        assertFalse(scan.includeStopRow());
        assertNull(scan.getFilter());

        scan.setRowPrefixFilter((Object) null);
        assertEquals(0, scan.getStartRow().length);
        assertEquals(0, scan.getStopRow().length);
    }

    @Test
    public void testPrefixScanBounds_followScanDirection() {
        final AnyScan scan = AnyScan.create().setStartStopRowForPrefixScan("user_");
        assertArrayEquals(Bytes.toBytes("user_"), scan.getStartRow());
        assertArrayEquals(Bytes.toBytes("user`"), scan.getStopRow());
        assertTrue(scan.includeStartRow());
        assertFalse(scan.includeStopRow());

        scan.setReversed(true);
        assertArrayEquals(Bytes.toBytes("user`"), scan.getStartRow());
        assertArrayEquals(Bytes.toBytes("user_"), scan.getStopRow());
        assertFalse(scan.includeStartRow());
        assertTrue(scan.includeStopRow());

        scan.setReversed(false);
        assertArrayEquals(Bytes.toBytes("user_"), scan.getStartRow());
        assertTrue(scan.includeStartRow());
        assertFalse(scan.includeStopRow());

        final AnyScan ff = AnyScan.create().setReversed(true).setStartStopRowForPrefixScan(new byte[] { (byte) 0xFF });
        assertSame(HConstants.EMPTY_END_ROW, ff.getStartRow());
        assertTrue(ff.includeStartRow());
        assertArrayEquals(new byte[] { (byte) 0xFF }, ff.getStopRow());
        assertTrue(ff.includeStopRow());

        final AnyScan explicit = AnyScan.create().setStartStopRowForPrefixScan("p").withStopRow("q");
        explicit.setReversed(true);
        assertArrayEquals(Bytes.toBytes("p"), explicit.getStartRow());
        assertArrayEquals(Bytes.toBytes("q"), explicit.getStopRow());
    }

    @Test
    public void testSetReversed_clearsPrefixTrackingWhenWrappedScanRangeOrInclusivityMutated() {
        final AnyScan mutatedForwardStopInclusive = AnyScan.create().setStartStopRowForPrefixScan("user_");
        final byte[] fwdStart = mutatedForwardStopInclusive.getStartRow();
        final byte[] fwdStop = mutatedForwardStopInclusive.getStopRow();
        mutatedForwardStopInclusive.val().withStopRow(fwdStop, true);
        mutatedForwardStopInclusive.setReversed(true);
        assertArrayEquals(fwdStart, mutatedForwardStopInclusive.getStartRow());
        assertArrayEquals(fwdStop, mutatedForwardStopInclusive.getStopRow());
        assertTrue(mutatedForwardStopInclusive.includeStopRow());

        final AnyScan mutatedReverseStopRow = AnyScan.create().setStartStopRowForPrefixScan("user_").setReversed(true);
        final byte[] revStart = mutatedReverseStopRow.getStartRow();
        mutatedReverseStopRow.val().withStopRow(Bytes.toBytes("other"), true);
        mutatedReverseStopRow.setReversed(false);
        assertArrayEquals(revStart, mutatedReverseStopRow.getStartRow());
        assertArrayEquals(Bytes.toBytes("other"), mutatedReverseStopRow.getStopRow());

        final AnyScan mutatedReverseStartInclusive = AnyScan.create().setStartStopRowForPrefixScan("user_").setReversed(true);
        final byte[] revStart2 = mutatedReverseStartInclusive.getStartRow();
        final byte[] revStop2 = mutatedReverseStartInclusive.getStopRow();
        mutatedReverseStartInclusive.val().withStartRow(revStart2, true);
        mutatedReverseStartInclusive.setReversed(false);
        assertArrayEquals(revStart2, mutatedReverseStartInclusive.getStartRow());
        assertArrayEquals(revStop2, mutatedReverseStartInclusive.getStopRow());

        final AnyScan mutatedReverseStopExclusive = AnyScan.create().setStartStopRowForPrefixScan("user_").setReversed(true);
        final byte[] revStart3 = mutatedReverseStopExclusive.getStartRow();
        final byte[] revStop3 = mutatedReverseStopExclusive.getStopRow();
        mutatedReverseStopExclusive.val().withStopRow(revStop3, false);
        mutatedReverseStopExclusive.setReversed(false);
        assertArrayEquals(revStart3, mutatedReverseStopExclusive.getStartRow());
        assertArrayEquals(revStop3, mutatedReverseStopExclusive.getStopRow());

        final AnyScan reversedFf = AnyScan.create().setStartStopRowForPrefixScan(new byte[] { (byte) 0xFF }).setReversed(true);
        assertSame(HConstants.EMPTY_END_ROW, reversedFf.getStartRow());
        assertTrue(reversedFf.includeStartRow());
        reversedFf.setReversed(false);
        assertArrayEquals(new byte[] { (byte) 0xFF }, reversedFf.getStartRow());
        assertEquals(0, reversedFf.getStopRow().length);
        assertTrue(reversedFf.includeStartRow());
        assertFalse(reversedFf.includeStopRow());
    }

    @Test
    public void testReversedPrefixScans_preserveRangeInEitherCallOrder() throws IOException {
        final byte[] lower = Bytes.toBytes("user_");
        final byte[] upper = Bytes.toBytes("user`");

        for (final AnyScan scan : new AnyScan[] { AnyScan.create().setStartStopRowForPrefixScan(lower).setReversed(true),
                AnyScan.create().setReversed(true).setStartStopRowForPrefixScan(lower) }) {
            final ClientProtos.Scan request = toProto(scan);
            assertTrue(request.getReversed());
            assertArrayEquals(upper, request.getStartRow().toByteArray());
            assertFalse(request.getIncludeStartRow());
            assertArrayEquals(lower, request.getStopRow().toByteArray());
            assertTrue(request.getIncludeStopRow());
            assertFalse(request.hasFilter());

            final byte[] successor = scan.getStartRow();
            assertSame(scan, scan.setReversed(true));
            assertSame(successor, scan.getStartRow());
            scan.setReversed(false);
            assertSame(lower, scan.getStartRow());
            assertTrue(scan.includeStartRow());
            assertSame(successor, scan.getStopRow());
            assertFalse(scan.includeStopRow());
        }
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testReversedPrefixScans_handleOverflowAndEmptyPrefixes() {
        final byte[] prefix = { 'a', (byte) 0xff };
        final AnyScan scan = AnyScan.create().setReversed(true).setRowPrefixFilter(prefix);
        assertArrayEquals(Bytes.toBytes("b"), scan.getStartRow());
        assertFalse(scan.includeStartRow());
        assertSame(prefix, scan.getStopRow());
        assertTrue(scan.includeStopRow());

        final byte[] lastPrefix = { (byte) 0xff, (byte) 0xff };
        scan.setStartStopRowForPrefixScan(lastPrefix);
        assertUnboundedStart(scan, true);
        assertSame(lastPrefix, scan.getStopRow());
        assertTrue(scan.includeStopRow());
        scan.setReversed(false);
        assertSame(lastPrefix, scan.getStartRow());
        assertUnboundedStop(scan, false);

        for (final Object empty : new Object[] { null, "", Optional.empty() }) {
            scan.setReversed(true).setStartStopRowForPrefixScan(prefix).setStartStopRowForPrefixScan(empty);
            assertUnboundedStart(scan, true);
            assertUnboundedStop(scan.setReversed(false), false);
        }
    }

    @Test
    public void testReversing_preservesExplicitAndExternallyModifiedBounds() {
        final AnyScan explicit = AnyScan.create().setStartStopRowForPrefixScan("a").withStartRow("z").setReversed(true);
        assertArrayEquals(Bytes.toBytes("z"), explicit.getStartRow());
        assertArrayEquals(Bytes.toBytes("b"), explicit.getStopRow());

        final AnyScan external = AnyScan.create().setStartStopRowForPrefixScan("a");
        external.val().withStopRow(Bytes.toBytes("0"));
        external.setReversed(true);
        assertArrayEquals(Bytes.toBytes("a"), external.getStartRow());
        assertArrayEquals(Bytes.toBytes("0"), external.getStopRow());

        final AnyScan flags = AnyScan.create().setStartStopRowForPrefixScan("a");
        flags.val().withStartRow(flags.getStartRow(), false);
        flags.setReversed(true);
        assertArrayEquals(Bytes.toBytes("a"), flags.getStartRow());
        assertFalse(flags.includeStartRow());
        assertFalse(flags.includeStopRow());

        final AnyScan unchanged = AnyScan.create().setStartStopRowForPrefixScan("a");
        assertThrows(IllegalArgumentException.class, () -> unchanged.withStopRow(new byte[32768]));
        assertArrayEquals(Bytes.toBytes("b"), unchanged.setReversed(true).getStartRow());
    }

    // getMaxVersions / readVersions / readAllVersions

    @Test
    public void testReadVersions_andReadAllVersions() {
        AnyScan scan = AnyScan.create();
        assertSame(scan, scan.readVersions(5));
        assertEquals(5, scan.getMaxVersions());

        assertThrows(IllegalArgumentException.class, () -> scan.readVersions(0));
        assertThrows(IllegalArgumentException.class, () -> scan.readVersions(-1));
        assertEquals(5, scan.getMaxVersions());

        assertSame(scan, scan.readAllVersions());
        assertEquals(Integer.MAX_VALUE, scan.getMaxVersions());
    }

    // getBatch / setBatch

    @Test
    public void testSetBatch_returnsSelfAndConflictsWithFilterRowInBothDirections() {
        AnyScan scan = AnyScan.create();
        assertSame(scan, scan.setBatch(100));
        assertEquals(100, scan.getBatch());

        assertAll(() -> assertThrows(IncompatibleFilterException.class, () -> AnyScan.create().setBatch(10).setFilter(new PageFilter(5))),
                () -> assertThrows(IncompatibleFilterException.class, () -> AnyScan.create().setFilter(new PageFilter(5)).setBatch(-1)),
                () -> assertNotNull(AnyScan.create().setBatch(-1).setFilter(new PageFilter(5)).getFilter()),
                () -> assertNotNull(AnyScan.create().setBatch(10).setFilter(new PrefixFilter(Bytes.toBytes("u"))).getFilter()));
    }

    // getMaxResultsPerColumnFamily / setMaxResultsPerColumnFamily / getRowOffsetPerColumnFamily / setRowOffsetPerColumnFamily

    @Test
    public void testPerColumnFamilyResultLimitAndOffset() {
        AnyScan scan = AnyScan.create();
        assertSame(scan, scan.setMaxResultsPerColumnFamily(10));
        assertEquals(10, scan.getMaxResultsPerColumnFamily());

        assertSame(scan, scan.setRowOffsetPerColumnFamily(5));
        assertEquals(5, scan.getRowOffsetPerColumnFamily());
    }

    // getCaching / setCaching / getCacheBlocks / setCacheBlocks / getMaxResultSize / setMaxResultSize

    @Test
    public void testCaching_cacheBlocks_andMaxResultSize() {
        AnyScan scan = AnyScan.create();
        assertSame(scan, scan.setCaching(50));
        assertEquals(50, scan.getCaching());

        assertSame(scan, scan.setCacheBlocks(false));
        assertFalse(scan.getCacheBlocks());

        assertSame(scan, scan.setMaxResultSize(1024L * 1024L));
        assertEquals(1024L * 1024L, scan.getMaxResultSize());
    }

    @Test
    public void testNonPositiveCachingAndMaxResultSize_useClientsConfiguredDefault() throws Exception {
        final Configuration conf = HBaseConfiguration.create();
        conf.setInt(CACHING_KEY, 77);
        conf.setLong(MAX_RESULT_SIZE_KEY, 4242L);
        final Table table = offlineTable(conf);

        final AnyScan unset = AnyScan.create();
        final AnyScan zero = AnyScan.create().setCaching(0).setMaxResultSize(0);
        final AnyScan negative = AnyScan.create().setCaching(-5).setMaxResultSize(-5);
        final AnyScan positive = AnyScan.create().setCaching(5).setMaxResultSize(9);

        try {
            assertAll(() -> assertEquals("ClientSimpleScanner caching=77 maxResultSize=4242", openedScanner(table, unset)),
                    () -> assertEquals("ClientSimpleScanner caching=77 maxResultSize=4242", openedScanner(table, zero)),
                    () -> assertEquals("ClientSimpleScanner caching=77 maxResultSize=4242", openedScanner(table, negative)),
                    () -> assertEquals("ClientSimpleScanner caching=5 maxResultSize=9", openedScanner(table, positive)),
                    () -> assertEquals(-1, unset.getCaching()), () -> assertEquals(-1L, unset.getMaxResultSize()), () -> assertEquals(0, zero.getCaching()),
                    () -> assertEquals(0L, zero.getMaxResultSize()), () -> assertEquals(-5, negative.getCaching()),
                    () -> assertEquals(-5L, negative.getMaxResultSize()));
        } finally {
            table.close();
        }
    }

    // getLimit / setLimit / setOneRowLimit

    @Test
    public void testSetLimit_andSetOneRowLimit() {
        AnyScan scan = AnyScan.create();
        assertSame(scan, scan.setLimit(100));
        assertEquals(100, scan.getLimit());

        assertSame(scan, scan.setOneRowLimit());
        assertEquals(1, scan.getLimit());
    }

    @Test
    public void testSetLimit_onlyPositiveLimitSentToServer() {
        final byte[] region = Bytes.toBytes("region");

        assertAll(() -> assertEquals(5, buildOpenScanRequest(region, AnyScan.create().setLimit(5)).getLimitOfRows()),
                () -> assertFalse(buildOpenScanRequest(region, AnyScan.create().setLimit(0)).hasLimitOfRows()),
                () -> assertFalse(buildOpenScanRequest(region, AnyScan.create()).hasLimitOfRows()),
                () -> assertFalse(buildOpenScanRequest(region, AnyScan.create().setLimit(-5)).hasLimitOfRows()));
    }

    @Test
    public void testSetLimitZero_syncScannerReturnsOnlyFirstServerResponse() throws Exception {
        final Configuration conf = HBaseConfiguration.create();
        final ClusterConnection conn = mock(ClusterConnection.class);
        when(conn.getConfiguration()).thenReturn(conf);

        final RpcControllerFactory controllerFactory = mock(RpcControllerFactory.class);
        when(controllerFactory.newController()).thenReturn(mock(HBaseRpcController.class));

        final AtomicInteger calls = new AtomicInteger();
        @SuppressWarnings("unchecked")
        final RpcRetryingCaller<Result[]> caller = mock(RpcRetryingCaller.class);
        when(caller.callWithoutRetries(any(), anyInt())).thenAnswer(inv -> {
            final int call = calls.incrementAndGet();
            final Result[] rows = new Result[3];

            for (int i = 0; i < rows.length; i++) {
                rows[i] = Result.create(new Cell[] { new KeyValue(Bytes.toBytes("r" + call + i), Bytes.toBytes("f"), Bytes.toBytes("q"), Bytes.toBytes("v")) });
            }

            return rows;
        });

        final RpcRetryingCallerFactory callerFactory = mock(RpcRetryingCallerFactory.class);
        when(callerFactory.<Result[]> newCaller()).thenReturn(caller);

        final Constructor<ConnectionConfiguration> connConfigCtor = ConnectionConfiguration.class.getDeclaredConstructor(Configuration.class);
        connConfigCtor.setAccessible(true);

        final AnyScan anyScan = AnyScan.create().setLimit(0).setCaching(3);
        final Scan scan = new Scan(anyScan.val());

        try (ResultScanner scanner = new ClientSimpleScanner(conf, scan, anyScan.val(), TableName.valueOf("t"), conn, callerFactory, controllerFactory,
                mock(ExecutorService.class), 1000, 1000, 1000, connConfigCtor.newInstance(conf), Collections.emptyMap())) {
            int rows = 0;

            while (scanner.next() != null && rows < 20) {
                rows++;
            }

            assertEquals(3, rows, "a limit of 0 must return the first server response's rows, then end the scan");
        }
    }

    // hasFilter / isReversed / setReversed / getAllowPartialResults / setAllowPartialResults / isRaw / setRaw

    @Test
    public void testFlags_filterReversedPartialRaw_defaultsAndSetters() {
        AnyScan scan = AnyScan.create();
        assertFalse(scan.hasFilter());
        assertFalse(scan.isReversed());
        assertFalse(scan.getAllowPartialResults());
        assertFalse(scan.isRaw());

        assertSame(scan, scan.setReversed(true));
        assertTrue(scan.isReversed());

        assertSame(scan, scan.setAllowPartialResults(true));
        assertTrue(scan.getAllowPartialResults());

        assertSame(scan, scan.setRaw(true));
        assertTrue(scan.isRaw());
    }

    // isScanMetricsEnabled / setScanMetricsEnabled / isScanMetricsByRegionEnabled / setEnableScanMetricsByRegion

    @Test
    public void testScanMetrics_defaultsToggleAndByRegionInteraction() {
        final AnyScan scan = AnyScan.create();
        assertFalse(scan.isScanMetricsEnabled());
        assertFalse(scan.isScanMetricsByRegionEnabled());

        assertSame(scan, scan.setScanMetricsEnabled(true));
        assertTrue(scan.isScanMetricsEnabled());

        assertSame(scan, scan.setEnableScanMetricsByRegion(true));
        assertTrue(scan.isScanMetricsByRegionEnabled());
        assertTrue(scan.val().isScanMetricsByRegionEnabled());

        assertSame(scan, scan.setScanMetricsEnabled(false));
        assertFalse(scan.isScanMetricsEnabled());
        assertFalse(scan.val().isScanMetricsByRegionEnabled());

        scan.setScanMetricsEnabled(true);
        assertTrue(scan.isScanMetricsEnabled());
        assertFalse(scan.val().isScanMetricsByRegionEnabled());

        scan.setEnableScanMetricsByRegion(true);
        assertTrue(scan.isScanMetricsByRegionEnabled());
        scan.setEnableScanMetricsByRegion(false);
        assertFalse(scan.isScanMetricsByRegionEnabled());
        assertTrue(scan.isScanMetricsEnabled());
    }

    // isAsyncPrefetch / setAsyncPrefetch

    @Test
    public void testAsyncPrefetch_setterAndConnectionDefaults() throws Exception {
        AnyScan scan = AnyScan.create();
        assertNull(scan.isAsyncPrefetch());
        assertSame(scan, scan.setAsyncPrefetch(true));
        assertEquals(Boolean.TRUE, scan.isAsyncPrefetch());

        final Table defaultConf = offlineTable(HBaseConfiguration.create());
        final Configuration prefetchConf = HBaseConfiguration.create();
        prefetchConf.setBoolean(ASYNC_PREFETCH_KEY, true);
        final Table prefetchOn = offlineTable(prefetchConf);

        try {
            assertAll(() -> assertEquals(ClientSimpleScanner.class.getSimpleName(), openedScanner(defaultConf, AnyScan.create()).split(" ")[0]),
                    () -> assertEquals(ClientAsyncPrefetchScanner.class.getSimpleName(),
                            openedScanner(defaultConf, AnyScan.create().setAsyncPrefetch(true)).split(" ")[0]),
                    () -> assertEquals(ReversedClientScanner.class.getSimpleName(),
                            openedScanner(defaultConf, AnyScan.create().setAsyncPrefetch(true).setReversed(true)).split(" ")[0]),
                    () -> assertEquals(ClientAsyncPrefetchScanner.class.getSimpleName(), openedScanner(prefetchOn, AnyScan.create()).split(" ")[0]),
                    () -> assertEquals(ClientSimpleScanner.class.getSimpleName(),
                            openedScanner(prefetchOn, AnyScan.create().setAsyncPrefetch(false)).split(" ")[0]),
                    () -> assertEquals(ReversedClientScanner.class.getSimpleName(),
                            openedScanner(prefetchOn, AnyScan.create().setReversed(true)).split(" ")[0]));
        } finally {
            defaultConf.close();
            prefetchOn.close();
        }
    }

    // getReadType / setReadType

    @Test
    public void testGetReadType_defaultAndNullRejected() {
        AnyScan scan = AnyScan.create();
        assertEquals(ReadType.DEFAULT, scan.getReadType());
        assertThrows(IllegalArgumentException.class, () -> scan.setReadType(null));
        assertEquals(ReadType.DEFAULT, scan.getReadType(), "A rejected value must not have been applied");
    }

    @ParameterizedTest
    @EnumSource(ReadType.class)
    public void testSetReadType_returnsSelfAndPersists(final ReadType readType) {
        AnyScan scan = AnyScan.create();
        assertSame(scan, scan.setReadType(readType));
        assertEquals(readType, scan.getReadType());
    }

    // isNeedCursorResult / setNeedCursorResult

    @Test
    public void testSetNeedCursorResult_defaultFalseAndPersists() {
        AnyScan scan = AnyScan.create();
        assertFalse(scan.isNeedCursorResult());
        assertSame(scan, scan.setNeedCursorResult(true));
        assertTrue(scan.isNeedCursorResult());
    }

    // Chaining

    @Test
    public void testChaining_multipleConfigurations() {
        AnyScan scan = AnyScan.create()
                .withStartRow("a")
                .withStopRow("z")
                .addFamily("cf")
                .setLimit(100)
                .setCaching(10)
                .setReversed(true)
                .setReadType(ReadType.STREAM);

        assertArrayEquals(Bytes.toBytes("a"), scan.getStartRow());
        assertArrayEquals(Bytes.toBytes("z"), scan.getStopRow());
        assertEquals(1, scan.numFamilies());
        assertEquals(100, scan.getLimit());
        assertEquals(10, scan.getCaching());
        assertTrue(scan.isReversed());
        assertEquals(ReadType.STREAM, scan.getReadType());
    }

    // hashCode / equals / toString

    @Test
    public void testHashCode_equals_andToString() {
        AnyScan s1 = AnyScan.create().addFamily("cf");
        AnyScan s2 = AnyScan.create();
        assertEquals(s1.val().hashCode(), s1.hashCode());
        assertEquals(s1, s1);
        assertEquals(s1.val().equals(s2.val()), s1.equals(s2));
        assertFalse(s1.equals("not an AnyScan"));
        assertFalse(s1.equals(null));
        assertNotNull(s1.toString());
    }

    // Helpers

    private static ClientProtos.Scan toProto(final AnyScan scan) throws IOException {
        return ProtobufUtil.toScan(scan.val());
    }

    private static void assertUnboundedStart(final AnyScan scan, final boolean inclusive) {
        assertTrue(Bytes.equals(HConstants.EMPTY_START_ROW, scan.getStartRow()), "start row must be the empty row");
        assertEquals(inclusive, scan.includeStartRow());
    }

    private static void assertUnboundedStop(final AnyScan scan, final boolean inclusive) {
        assertTrue(Bytes.equals(HConstants.EMPTY_END_ROW, scan.getStopRow()), "stop row must be the empty row");
        assertEquals(inclusive, scan.includeStopRow());
    }

    private static ClientProtos.ScanRequest buildOpenScanRequest(final byte[] region, final AnyScan scan) throws IOException {
        return RequestConverter.buildScanRequest(region, scan.val(), 100, false);
    }

    private static Table offlineTable(final Configuration conf) throws Exception {
        final Constructor<ConnectionConfiguration> ctor = ConnectionConfiguration.class.getDeclaredConstructor(Configuration.class);
        ctor.setAccessible(true);
        final ConnectionConfiguration connConf = ctor.newInstance(conf);

        final ConnectionImplementation conn = mock(ConnectionImplementation.class);
        final ConnectionRegistry registry = mock(ConnectionRegistry.class);
        when(registry.getConnectionString()).thenReturn("offline");
        when(conn.getConfiguration()).thenReturn(conf);
        when(conn.getConnectionConfiguration()).thenReturn(connConf);
        when(conn.getConnectionRegistry()).thenReturn(registry);
        final RpcRetryingCallerFactory callerFactory = mock(RpcRetryingCallerFactory.class);
        @SuppressWarnings("unchecked")
        final RpcRetryingCaller<Object> caller = mock(RpcRetryingCaller.class);
        when(caller.callWithoutRetries(any(), anyInt())).thenThrow(new DoNotRetryIOException("offline test table"));
        when(callerFactory.newCaller()).thenReturn(caller);
        when(conn.getNewRpcRetryingCallerFactory(any())).thenReturn(callerFactory);
        when(conn.getTableBuilder(any(), any())).thenCallRealMethod();

        final Field connConfField = ConnectionImplementation.class.getDeclaredField("connectionConfig");
        connConfField.setAccessible(true);
        connConfField.set(conn, connConf);

        return conn.getTableBuilder(TableName.valueOf("t"), mock(ExecutorService.class)).build();
    }

    private static Object scannerField(final ResultScanner scanner, final String name) throws Exception {
        final Field field = ClientScanner.class.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(scanner);
    }

    private static String openedScanner(final Table table, final AnyScan anyScan) throws Exception {
        try (ResultScanner scanner = table.getScanner(anyScan.val())) {
            return scanner.getClass().getSimpleName() + " caching=" + scannerField(scanner, "caching") + " maxResultSize="
                    + scannerField(scanner, "maxScannerResultSize");
        }
    }
}
