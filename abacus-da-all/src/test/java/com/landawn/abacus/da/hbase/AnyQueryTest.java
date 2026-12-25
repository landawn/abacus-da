/*
 * Copyright (c) 2025, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.hadoop.hbase.client.Consistency;
import org.apache.hadoop.hbase.client.IsolationLevel;
import org.apache.hadoop.hbase.exceptions.DeserializationException;
import org.apache.hadoop.hbase.filter.FilterList;
import org.apache.hadoop.hbase.filter.FirstKeyOnlyFilter;
import org.apache.hadoop.hbase.filter.IncompatibleFilterException;
import org.apache.hadoop.hbase.filter.PageFilter;
import org.apache.hadoop.hbase.filter.PrefixFilter;
import org.apache.hadoop.hbase.io.TimeRange;
import org.apache.hadoop.hbase.security.access.Permission;
import org.apache.hadoop.hbase.security.visibility.Authorizations;
import org.apache.hadoop.hbase.shaded.protobuf.ProtobufUtil;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import com.landawn.abacus.da.TestBase;

/**
 * Unit tests for the abstract {@link AnyQuery} base class.
 * Exercised through {@link AnyGet} and {@link AnyScan} in production-source order:
 * filter, authorizations, ACL, consistency, replica id, isolation level, query metrics,
 * on-demand column family loading, and per-family time ranges.
 */
public class AnyQueryTest extends TestBase {

    // getFilter / setFilter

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

    @Test
    public void testSetFilter_scanWithBatch_rejectsFilterRowFilter_keepsPreviousFilter() {
        final PrefixFilter previous = new PrefixFilter(Bytes.toBytes("a"));
        final AnyScan batched = AnyScan.create().setFilter(previous).setBatch(10);
        final PageFilter pageFilter = new PageFilter(1);

        assertAll(() -> assertTrue(pageFilter.hasFilterRow()), () -> assertThrows(IncompatibleFilterException.class, () -> batched.setFilter(pageFilter)),
                () -> assertSame(previous, batched.getFilter()), () -> assertSame(batched, batched.setFilter(null)),
                () -> assertSame(pageFilter, AnyScan.create().setFilter(pageFilter).getFilter()),
                () -> assertSame(pageFilter, AnyGet.of("row").setFilter(pageFilter).getFilter()));
    }

    // getAuthorizations / setAuthorizations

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

    @Test
    public void testSetAuthorizations_null_throwsIae() {
        AnyGet get = AnyGet.of("row");
        assertThrows(IllegalArgumentException.class, () -> get.setAuthorizations(null));
        assertThrows(IllegalArgumentException.class, () -> AnyScan.create().setAuthorizations(null));
    }

    @Test
    public void testSetAuthorizations_nullLabel_throwsNpe() {
        AnyGet get = AnyGet.of("row");
        assertAll(() -> assertThrows(NullPointerException.class, () -> get.setAuthorizations(new Authorizations((String) null))),
                () -> assertThrows(NullPointerException.class, () -> get.setAuthorizations(new Authorizations((List<String>) null))));
    }

    // getACL / setACL

    @Test
    public void testGetACL_initiallyNull() {
        AnyGet get = AnyGet.of("row");
        assertNull(get.getACL());
    }

    @Test
    public void testSetACL_singleUser() {
        AnyGet get = AnyGet.of("row").setACL("alice", new Permission(Permission.Action.READ));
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

    // getConsistency / setConsistency

    @ParameterizedTest
    @EnumSource(Consistency.class)
    public void testSetConsistency_onAnyGet(final Consistency consistency) {
        AnyGet get = AnyGet.of("row").setConsistency(consistency);
        assertEquals(consistency, get.getConsistency());
    }

    @Test
    public void testSetConsistency_viaAnyScan() {
        AnyScan scan = AnyScan.create().setConsistency(Consistency.TIMELINE);
        assertEquals(Consistency.TIMELINE, scan.getConsistency());
    }

    @Test
    public void testSetConsistency_null_throwsIaeAndPreservesPrevious() {
        AnyGet get = AnyGet.of("row").setConsistency(Consistency.TIMELINE);
        assertThrows(IllegalArgumentException.class, () -> get.setConsistency(null));
        assertEquals(Consistency.TIMELINE, get.getConsistency());

        AnyScan scan = AnyScan.create().setConsistency(Consistency.TIMELINE);
        assertThrows(IllegalArgumentException.class, () -> scan.setConsistency(null));
        assertEquals(Consistency.TIMELINE, scan.getConsistency());
    }

    // getReplicaId / setReplicaId

    @Test
    public void testGetReplicaId_default() {
        AnyGet get = AnyGet.of("row");
        assertEquals(-1, get.getReplicaId());
    }

    @Test
    public void testSetReplicaId_andGetter() {
        AnyGet get = AnyGet.of("row").setReplicaId(3);
        assertEquals(3, get.getReplicaId());
    }

    // getIsolationLevel / setIsolationLevel

    @ParameterizedTest
    @EnumSource(IsolationLevel.class)
    public void testSetIsolationLevel_andGetter(final IsolationLevel level) {
        AnyGet get = AnyGet.of("row").setIsolationLevel(level);
        assertEquals(level, get.getIsolationLevel());
    }

    @Test
    public void testSetIsolationLevel_null_throwsIae() {
        AnyGet get = AnyGet.of("row");
        assertThrows(IllegalArgumentException.class, () -> get.setIsolationLevel(null));
        assertThrows(IllegalArgumentException.class, () -> AnyScan.create().setIsolationLevel(null));
        assertEquals(IsolationLevel.READ_COMMITTED, get.getIsolationLevel());
    }

    // isQueryMetricsEnabled / setQueryMetricsEnabled

    @Test
    public void testQueryMetricsEnabled_reachesRequestAndSurvivesScanConversion() throws Exception {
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

    // getLoadColumnFamiliesOnDemandValue / setLoadColumnFamiliesOnDemand / doLoadColumnFamiliesOnDemand

    @Test
    public void testGetLoadColumnFamiliesOnDemandValue_unsetReturnsNull() {
        AnyGet get = AnyGet.of("row");
        assertNull(get.getLoadColumnFamiliesOnDemandValue());
    }

    @Test
    public void testSetLoadColumnFamiliesOnDemand_trueAndFalse() {
        AnyGet enabled = AnyGet.of("row").setLoadColumnFamiliesOnDemand(true);
        assertEquals(Boolean.TRUE, enabled.getLoadColumnFamiliesOnDemandValue());
        assertTrue(enabled.doLoadColumnFamiliesOnDemand());

        AnyGet disabled = AnyGet.of("row").setLoadColumnFamiliesOnDemand(false);
        assertEquals(Boolean.FALSE, disabled.getLoadColumnFamiliesOnDemandValue());
        assertFalse(disabled.doLoadColumnFamiliesOnDemand());
    }

    @Test
    public void testUnsetOnDemandLoading_isNotSentWithRequest() throws Exception {
        final AnyScan scan = AnyScan.create();
        assertNull(scan.getLoadColumnFamiliesOnDemandValue());
        assertFalse(scan.doLoadColumnFamiliesOnDemand());
        assertFalse(ProtobufUtil.toScan(scan.val()).hasLoadColumnFamiliesOnDemand());
        assertFalse(ProtobufUtil.toGet(AnyGet.of("row").val()).hasLoadColumnFamiliesOnDemand());

        scan.setLoadColumnFamiliesOnDemand(false);
        assertTrue(ProtobufUtil.toScan(scan.val()).hasLoadColumnFamiliesOnDemand());
        assertFalse(scan.doLoadColumnFamiliesOnDemand());
    }

    // getColumnFamilyTimeRange / setColumnFamilyTimeRange

    @Test
    public void testGetColumnFamilyTimeRange_emptyByDefault() {
        AnyGet get = AnyGet.of("row");
        Map<byte[], TimeRange> map = get.getColumnFamilyTimeRange();
        assertNotNull(map);
        assertEquals(0, map.size());
    }

    @Test
    public void testGetColumnFamilyTimeRange_isLiveMap() {
        AnyGet get = AnyGet.of("row").setColumnFamilyTimeRange("cf", 1L, 2L);
        assertSame(get.val().getColumnFamilyTimeRange(), get.getColumnFamilyTimeRange());
        get.getColumnFamilyTimeRange().clear();
        assertEquals(0, get.val().getColumnFamilyTimeRange().size());
    }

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

    @Test
    public void testSetColumnFamilyTimeRange_invalidFamilyLeavesPreviousSettingsIntact() {
        final AnyGet get = AnyGet.of("row").setColumnFamilyTimeRange("cf", 1L, 2L);
        assertThrows(IllegalArgumentException.class, () -> get.setColumnFamilyTimeRange((String) null, 3L, 4L));
        assertThrows(IllegalArgumentException.class, () -> get.setColumnFamilyTimeRange((byte[]) null, 3L, 4L));
        assertEquals(1, get.getColumnFamilyTimeRange().size());
        assertEquals(1L, get.getColumnFamilyTimeRange().get(Bytes.toBytes("cf")).getMin());
    }
}
