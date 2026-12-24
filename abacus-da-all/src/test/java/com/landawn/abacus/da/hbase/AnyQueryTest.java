/*
 * Copyright (c) 2025, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.hbase.client.Consistency;
import org.apache.hadoop.hbase.client.IsolationLevel;
import org.apache.hadoop.hbase.exceptions.DeserializationException;
import org.apache.hadoop.hbase.filter.FilterList;
import org.apache.hadoop.hbase.filter.FirstKeyOnlyFilter;
import org.apache.hadoop.hbase.io.TimeRange;
import org.apache.hadoop.hbase.security.access.Permission;
import org.apache.hadoop.hbase.security.visibility.Authorizations;
import org.apache.hadoop.hbase.shaded.protobuf.ProtobufUtil;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.da.TestBase;

/**
 * Pure unit tests for the abstract {@link AnyQuery} base class. Exercised
 * through its concrete subclass {@link AnyGet} (and {@code AnyScan} where
 * applicable). Tests cover filter, consistency, isolation, authorization,
 * ACL, replica id, on-demand column family loading, and column-family time ranges.
 */
public class AnyQueryTest extends TestBase {

    // Updates and deletes

    /** A null filter clears the filter, while a null consistency is rejected with IAE and preserves prior consistency. */
    @Test
    public void testNullTolerantSetters_preserved() {
        AnyGet get = AnyGet.of("row").setFilter(new FirstKeyOnlyFilter()).setFilter(null);
        assertNull(get.getFilter());

        get.setConsistency(Consistency.TIMELINE);
        assertThrows(IllegalArgumentException.class, () -> get.setConsistency(null));
        assertEquals(Consistency.TIMELINE, get.getConsistency());

        AnyScan scan = AnyScan.create().setConsistency(Consistency.TIMELINE);
        assertThrows(IllegalArgumentException.class, () -> scan.setConsistency(null));
        assertEquals(Consistency.TIMELINE, scan.getConsistency());
    }

    @Test
    public void testGetLoadColumnFamiliesOnDemandValue_unsetReturnsNull() {
        AnyGet get = AnyGet.of("row");
        assertNull(get.getLoadColumnFamiliesOnDemandValue());
    }

    /**
     * Null direct arguments of both {@code setACL} overloads are rejected with
     * {@code IllegalArgumentException}; a null key or value inside the map is still reported by the
     * wrapped HBase {@code Query} with {@code NullPointerException}.
     */
    @Test
    public void testSetACL_nullArguments_throwIae() {
        AnyGet get = AnyGet.of("row");
        assertThrows(IllegalArgumentException.class, () -> get.setACL(null, new Permission(Permission.Action.READ)));
        assertThrows(IllegalArgumentException.class, () -> get.setACL("alice", (Permission) null));
        assertThrows(IllegalArgumentException.class, () -> get.setACL((Map<String, Permission>) null));
        assertThrows(IllegalArgumentException.class, () -> AnyScan.create().setACL((Map<String, Permission>) null));
        assertNull(get.getACL());

        Map<String, Permission> nullValue = new HashMap<>();
        nullValue.put("alice", null);
        assertThrows(NullPointerException.class, () -> get.setACL(nullValue));
    }

    @Test
    public void testSetACL_singleUser() {
        AnyGet get = AnyGet.of("row").setACL("alice", new Permission(Permission.Action.READ));
        // ACL is serialized to a byte array internally
        assertNotNull(get.getACL());
    }

    @Test
    public void testSetACL_userMap() {
        Map<String, Permission> acl = new HashMap<>();
        acl.put("alice", new Permission(Permission.Action.READ));
        acl.put("bob", new Permission(Permission.Action.READ));
        AnyGet get = AnyGet.of("row").setACL(acl);
        assertNotNull(get.getACL());
    }

    // Authorizations

    @Test
    public void testSetAuthorizations_andGetter() throws DeserializationException {
        Authorizations auths = new Authorizations("PUBLIC", "INTERNAL");
        AnyGet get = AnyGet.of("row");
        AnyGet returned = get.setAuthorizations(auths);
        assertSame(get, returned);
        Authorizations retrieved = get.getAuthorizations();
        assertNotNull(retrieved);
        assertEquals(2, retrieved.getLabels().size());
    }

    /**
     * A null {@code authorizations} is rejected with {@code IllegalArgumentException} before it
     * reaches the wrapped HBase {@code Query}.
     */
    @Test
    public void testSetAuthorizations_null_throwsIae() {
        AnyGet get = AnyGet.of("row");
        assertThrows(IllegalArgumentException.class, () -> get.setAuthorizations(null));
        assertThrows(IllegalArgumentException.class, () -> AnyScan.create().setAuthorizations(null));
    }

    @Test
    public void testSetColumnFamilyTimeRange_byteArray() {
        AnyGet get = AnyGet.of("row").setColumnFamilyTimeRange(Bytes.toBytes("cf"), 100L, 200L);
        Map<byte[], TimeRange> map = get.getColumnFamilyTimeRange();
        assertEquals(1, map.size());
        final TimeRange range = map.get(Bytes.toBytes("cf"));
        assertNotNull(range);
        assertEquals(100L, range.getMin());
        assertEquals(200L, range.getMax());
    }

    @Test
    public void testSetColumnFamilyTimeRange_multipleFamilies() {
        AnyGet get = AnyGet.of("row").setColumnFamilyTimeRange("cf1", 100L, 200L).setColumnFamilyTimeRange("cf2", 300L, 400L);
        Map<byte[], TimeRange> map = get.getColumnFamilyTimeRange();
        assertEquals(2, map.size());
    }

    // Column-family time range

    @Test
    public void testSetColumnFamilyTimeRange_string() {
        AnyGet get = AnyGet.of("row").setColumnFamilyTimeRange("cf", 100L, 200L);
        Map<byte[], TimeRange> map = get.getColumnFamilyTimeRange();
        assertEquals(1, map.size());
        final TimeRange range = map.get(Bytes.toBytes("cf"));
        assertNotNull(range);
        assertEquals(100L, range.getMin());
        assertEquals(200L, range.getMax());
    }

    // Consistency

    @Test
    public void testSetConsistency_strong() {
        AnyGet get = AnyGet.of("row").setConsistency(Consistency.STRONG);
        assertEquals(Consistency.STRONG, get.getConsistency());
    }

    @Test
    public void testSetConsistency_timeline() {
        AnyGet get = AnyGet.of("row").setConsistency(Consistency.TIMELINE);
        assertEquals(Consistency.TIMELINE, get.getConsistency());
    }

    // Same behavior via AnyScan (different concrete subclass)

    @Test
    public void testSetConsistency_viaAnyScan() {
        AnyScan scan = AnyScan.create().setConsistency(Consistency.TIMELINE);
        assertEquals(Consistency.TIMELINE, scan.getConsistency());
    }

    // Filter

    @Test
    public void testSetFilter_andGetter() {
        FirstKeyOnlyFilter filter = new FirstKeyOnlyFilter();
        AnyGet get = AnyGet.of("row");
        AnyGet returned = get.setFilter(filter);
        assertSame(get, returned);
        assertSame(filter, get.getFilter());
    }

    @Test
    public void testSetFilter_filterList() {
        FilterList list = new FilterList(FilterList.Operator.MUST_PASS_ALL);
        list.addFilter(new FirstKeyOnlyFilter());
        AnyGet get = AnyGet.of("row").setFilter(list);
        assertSame(list, get.getFilter());
    }

    @Test
    public void testSetFilter_nullClearsFilter() {
        AnyGet get = AnyGet.of("row").setFilter(new FirstKeyOnlyFilter());
        get.setFilter(null);
        assertNull(get.getFilter());
    }

    @Test
    public void testSetFilter_viaAnyScan() {
        FirstKeyOnlyFilter filter = new FirstKeyOnlyFilter();
        AnyScan scan = AnyScan.create().setFilter(filter);
        assertSame(filter, scan.getFilter());
    }

    /**
     * A null {@code level} is rejected with {@code IllegalArgumentException} before it reaches the
     * wrapped HBase {@code Query}.
     */
    @Test
    public void testSetIsolationLevel_null_throwsIae() {
        AnyGet get = AnyGet.of("row");
        assertThrows(IllegalArgumentException.class, () -> get.setIsolationLevel(null));
        assertThrows(IllegalArgumentException.class, () -> AnyScan.create().setIsolationLevel(null));
        assertEquals(IsolationLevel.READ_COMMITTED, get.getIsolationLevel());
    }

    // Isolation level

    @Test
    public void testSetIsolationLevel_readCommitted() {
        AnyGet get = AnyGet.of("row").setIsolationLevel(IsolationLevel.READ_COMMITTED);
        assertEquals(IsolationLevel.READ_COMMITTED, get.getIsolationLevel());
    }

    @Test
    public void testSetIsolationLevel_readUncommitted() {
        AnyGet get = AnyGet.of("row").setIsolationLevel(IsolationLevel.READ_UNCOMMITTED);
        assertEquals(IsolationLevel.READ_UNCOMMITTED, get.getIsolationLevel());
    }

    @Test
    public void testSetLoadColumnFamiliesOnDemand_false() {
        AnyGet get = AnyGet.of("row").setLoadColumnFamiliesOnDemand(false);
        assertEquals(Boolean.FALSE, get.getLoadColumnFamiliesOnDemandValue());
    }

    // Load column families on demand

    @Test
    public void testSetLoadColumnFamiliesOnDemand_true() {
        AnyGet get = AnyGet.of("row").setLoadColumnFamiliesOnDemand(true);
        assertEquals(Boolean.TRUE, get.getLoadColumnFamiliesOnDemandValue());
        assertTrue(get.doLoadColumnFamiliesOnDemand());
    }

    // Replica ID

    @Test
    public void testSetReplicaId_andGetter() {
        AnyGet get = AnyGet.of("row").setReplicaId(3);
        assertEquals(3, get.getReplicaId());
    }

    // Queries and results

    // ACL

    @Test
    public void testGetACL_initiallyNull() {
        AnyGet get = AnyGet.of("row");
        assertNull(get.getACL());
    }

    @Test
    public void testGetColumnFamilyTimeRange_emptyByDefault() {
        AnyGet get = AnyGet.of("row");
        Map<byte[], TimeRange> map = get.getColumnFamilyTimeRange();
        assertNotNull(map);
        assertEquals(0, map.size());
    }

    @Test
    public void testGetReplicaId_default() {
        AnyGet get = AnyGet.of("row");
        // Default replica id is -1 (no specific replica)
        assertEquals(-1, get.getReplicaId());
    }

    // ---- 2026-10-19 sliceP ----

    /** Pins the setAuthorizations doc: a null label (or null label list) fails with NPE while HBase serializes it. */
    @Test
    public void testSetAuthorizations_nullLabel_throwsNpe_sliceP() {
        AnyGet get = AnyGet.of("row");
        org.junit.jupiter.api.Assertions.assertAll(
                () -> assertThrows(NullPointerException.class, () -> get.setAuthorizations(new Authorizations((String) null))),
                () -> assertThrows(NullPointerException.class, () -> get.setAuthorizations(new Authorizations((java.util.List<String>) null))));
    }

    /** Pins the getColumnFamilyTimeRange doc: the returned map is the live map held by the wrapped query. */
    @Test
    public void testGetColumnFamilyTimeRange_isLiveMap_sliceP() {
        AnyGet get = AnyGet.of("row").setColumnFamilyTimeRange("cf", 1L, 2L);
        assertSame(get.val().getColumnFamilyTimeRange(), get.getColumnFamilyTimeRange());
        get.getColumnFamilyTimeRange().clear();
        assertEquals(0, get.val().getColumnFamilyTimeRange().size());
    }

    @Test
    public void invalidColumnFamilyTimeRangesLeavePreviousSettingsIntact() {
        final AnyGet get = AnyGet.of("row").setColumnFamilyTimeRange("cf", 1L, 2L);
        assertThrows(IllegalArgumentException.class, () -> get.setColumnFamilyTimeRange((String) null, 3L, 4L));
        assertThrows(IllegalArgumentException.class, () -> get.setColumnFamilyTimeRange((byte[]) null, 3L, 4L));
        assertEquals(1, get.getColumnFamilyTimeRange().size());
        assertEquals(1L, get.getColumnFamilyTimeRange().get(Bytes.toBytes("cf")).getMin());
    }

    // ---- 2026-10-27 sliceP ----

    /**
     * Pins the setFilter {@code @throws}: on a scan with a positive batch, a filter whose hasFilterRow() is true is rejected
     * with IncompatibleFilterException and the previous filter is kept; a get, or a scan without a batch, accepts it.
     */
    @Test
    public void testSetFilter_scanWithBatch_rejectsFilterRowFilter_keepsPreviousFilter_sliceP() {
        final org.apache.hadoop.hbase.filter.PrefixFilter previous = new org.apache.hadoop.hbase.filter.PrefixFilter(Bytes.toBytes("a"));
        final AnyScan batched = AnyScan.create().setFilter(previous).setBatch(10);
        final org.apache.hadoop.hbase.filter.PageFilter pageFilter = new org.apache.hadoop.hbase.filter.PageFilter(1);

        org.junit.jupiter.api.Assertions.assertAll(() -> assertTrue(pageFilter.hasFilterRow()),
                () -> assertThrows(org.apache.hadoop.hbase.filter.IncompatibleFilterException.class, () -> batched.setFilter(pageFilter)),
                () -> assertSame(previous, batched.getFilter()), () -> assertSame(batched, batched.setFilter(null)),
                () -> assertSame(pageFilter, AnyScan.create().setFilter(pageFilter).getFilter()),
                () -> assertSame(pageFilter, AnyGet.of("row").setFilter(pageFilter).getFilter()));
    }

    @Test
    public void queryMetricsSettingReachesTheRequestAndSurvivesConversionToAScan() throws Exception {
        final AnyGet get = AnyGet.of("row");
        final AnyScan scan = AnyScan.create();
        assertFalse(get.isQueryMetricsEnabled());
        assertFalse(scan.isQueryMetricsEnabled());

        assertSame(get, get.setQueryMetricsEnabled(true));
        assertSame(scan, scan.setQueryMetricsEnabled(true));

        assertTrue(ProtobufUtil.toGet(get.val()).getQueryMetricsEnabled());
        assertTrue(ProtobufUtil.toScan(scan.val()).getQueryMetricsEnabled());
        assertTrue(AnyScan.of(get).isQueryMetricsEnabled());

        assertFalse(get.setQueryMetricsEnabled(false).val().isQueryMetricsEnabled());
        assertFalse(scan.setQueryMetricsEnabled(false).val().isQueryMetricsEnabled());
    }

    // An unset value must stay distinguishable from false: only then does the region server apply its own default.
    @Test
    public void unsetOnDemandLoadingIsNotSentWithTheRequest() throws Exception {
        final AnyScan scan = AnyScan.create();
        assertNull(scan.getLoadColumnFamiliesOnDemandValue());
        assertFalse(scan.doLoadColumnFamiliesOnDemand());
        assertFalse(ProtobufUtil.toScan(scan.val()).hasLoadColumnFamiliesOnDemand());
        assertFalse(ProtobufUtil.toGet(AnyGet.of("row").val()).hasLoadColumnFamiliesOnDemand());

        scan.setLoadColumnFamiliesOnDemand(false);
        assertTrue(ProtobufUtil.toScan(scan.val()).hasLoadColumnFamiliesOnDemand());
        assertFalse(scan.doLoadColumnFamiliesOnDemand());
    }
}
