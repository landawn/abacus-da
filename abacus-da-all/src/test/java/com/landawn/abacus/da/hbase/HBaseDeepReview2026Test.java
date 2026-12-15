/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Append;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Increment;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.RowMutations;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.coprocessor.Batch;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;
import com.google.protobuf.Service;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.da.hbase.HBaseExecutor.HBaseMapper;
import com.landawn.abacus.da.hbase.annotation.ColumnFamily;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.HBaseColumn;
import com.landawn.abacus.util.stream.Stream;

import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.NoArgsConstructor;

/**
 * Unit tests covering fixes and optimizations from the 2026 deep line-by-line review of the HBase package.
 */
public class HBaseDeepReview2026Test extends MockitoTestBase {

    @Data
    @NoArgsConstructor
    public static class NestedHistory<L, M> {
        private L historyList;
        private M historyMap;
    }

    @Data
    @NoArgsConstructor
    public static class VersionedContainerEntity {
        @Id
        private String id;

        @ColumnFamily("cf")
        private NestedHistory<List<HBaseColumn<Integer>>, Map<Long, HBaseColumn<Integer>>> nested;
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

    @Entity
    @SuppressWarnings("serial")
    public static class EntityAnnotatedMap extends HashMap<String, Object> {
    }

    @Entity
    @com.landawn.abacus.annotation.Table("mapped_map")
    @SuppressWarnings("serial")
    public static class EntityTableAnnotatedMap extends HashMap<String, Object> {
    }

    @Data
    @NoArgsConstructor
    @com.landawn.abacus.annotation.Table("users")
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
    @com.landawn.abacus.annotation.Table("users")
    public static class AdminUser extends BaseUser {
        @ColumnFamily("info")
        @Column("role")
        private String role;
    }

    @Test
    public void testAnyGetByteBufferSliceAndTimeRangeBounds() {
        final ByteBuffer heap = ByteBuffer.wrap("__user42__".getBytes(StandardCharsets.UTF_8));
        heap.position(2);
        heap.limit(10);
        final AnyGet fromHeap = AnyGet.of(heap, 0, 6);
        assertArrayEquals("user42".getBytes(StandardCharsets.UTF_8), fromHeap.val().getRow());
        assertEquals(2, heap.position());

        final ByteBuffer direct = ByteBuffer.allocateDirect(10);
        direct.put("__user99__".getBytes(StandardCharsets.UTF_8));
        direct.position(2);
        direct.limit(10);
        final AnyGet fromDirect = AnyGet.of(direct, 0, 6);
        assertArrayEquals("user99".getBytes(StandardCharsets.UTF_8), fromDirect.val().getRow());
        assertEquals(2, direct.position());

        assertThrows(IllegalArgumentException.class, () -> AnyGet.of("k").setTimeRange(20L, 10L));
        assertThrows(IllegalArgumentException.class, () -> AnyGet.of("k").setTimeRange(-1L, 10L));
        assertThrows(IllegalArgumentException.class, () -> AnyGet.of("k").setTimestamp(-1L));

        final List<Get> empty = AnyGet.toGet(Collections.emptyList());
        assertTrue(empty.isEmpty());
        empty.add(new Get(Bytes.toBytes("k")));
        assertEquals(1, empty.size());
    }

    @Test
    public void testAnyScanByteBufferSliceAndTimeRangeBounds() {
        final ByteBuffer buf = ByteBuffer.wrap("xxrowAyy".getBytes(StandardCharsets.UTF_8));
        buf.position(2);
        buf.limit(6);

        final AnyScan scan = AnyScan.create().withStartRow(buf).withStopRow(buf, false).setRowPrefixFilter(buf);
        assertArrayEquals("rowA".getBytes(StandardCharsets.UTF_8), scan.val().getStartRow());
        assertEquals(2, buf.position());

        assertThrows(IllegalArgumentException.class, () -> AnyScan.create().setTimeRange(100L, 50L));
        assertThrows(IllegalArgumentException.class, () -> AnyScan.create().setTimeRange(-5L, 50L));
        assertThrows(IllegalArgumentException.class, () -> AnyScan.create().setTimestamp(-1L));
    }

    @Test
    public void testAnyPutEmptyMapBatchCachingAndEmptyFamilyCleanup() {
        assertThrows(IllegalArgumentException.class, () -> AnyPut.create(Collections.emptyMap()));

        final List<Put> emptyPuts = AnyPut.toPut(Collections.emptyList());
        assertTrue(emptyPuts.isEmpty());

        final BaseUser u1 = new BaseUser();
        u1.setId("u1");
        u1.setName("Alice");

        final AdminUser u2 = new AdminUser();
        u2.setId("u2");
        u2.setName("Bob");
        u2.setRole("ADMIN");

        final List<Put> puts = AnyPut.toPut(Arrays.asList(u1, u2));
        assertEquals(2, puts.size());
        assertArrayEquals(Bytes.toBytes("Alice"), CellUtil.cloneValue(puts.get(0).get(Bytes.toBytes("info"), Bytes.toBytes("name")).get(0)));
        assertFalse(puts.get(1).get(Bytes.toBytes("info"), Bytes.toBytes("role")).isEmpty());

        // A negative version is rejected before HBase registers the family, so it never left an empty family behind.
        final AnyPut freshPut = AnyPut.of("row1");
        assertThrows(IllegalArgumentException.class, () -> freshPut.addColumn("cf1", "q1", -5L, "v1"));
        assertFalse(freshPut.getFamilyCellMap().containsKey(Bytes.toBytes("cf1")));

        // A family longer than 127 bytes fails while HBase builds the KeyValue, i.e. after Put.addColumn has already
        // registered an empty cell list for the family: that empty family must be removed again.
        final String longFamily = "f".repeat(128);
        final AnyPut longFamilyPut = AnyPut.of("row1");
        assertThrows(IllegalArgumentException.class, () -> longFamilyPut.addColumn(longFamily, "q1", 5L, "v1"));
        assertFalse(longFamilyPut.getFamilyCellMap().containsKey(Bytes.toBytes(longFamily)));
        assertTrue(longFamilyPut.isEmpty());
        assertEquals(0, longFamilyPut.numFamilies());

        final AnyPut populatedPut = AnyPut.of("row1").addColumn("cf1", "q0", 10L, "v0");
        assertThrows(IllegalArgumentException.class, () -> populatedPut.addColumn("cf1", "q1", -5L, "v1"));
        assertTrue(populatedPut.getFamilyCellMap().containsKey(Bytes.toBytes("cf1")));
        assertEquals(1, populatedPut.getFamilyCellMap().get(Bytes.toBytes("cf1")).size());
        assertThrows(IllegalArgumentException.class, () -> populatedPut.addColumn(longFamily, "q1", 5L, "v1"));
        assertEquals(1, populatedPut.numFamilies());
    }

    @Test
    public void testAnyDeleteAndAnyIncrementEmptyFamilyCleanup() {
        // A negative timestamp is rejected before HBase registers the family; a family longer than 127 bytes fails
        // while building the KeyValue, after Delete has already registered an empty cell list that must be removed again.
        final String longFamily = "f".repeat(128);
        final AnyDelete longFamilyDel = AnyDelete.of("row1");
        assertThrows(IllegalArgumentException.class, () -> longFamilyDel.addColumn(longFamily, "q1", 5L));
        assertThrows(IllegalArgumentException.class, () -> longFamilyDel.addColumns(longFamily, "q1", 5L));
        assertThrows(IllegalArgumentException.class, () -> longFamilyDel.addFamily(longFamily, 5L));
        assertThrows(IllegalArgumentException.class, () -> longFamilyDel.addFamily(longFamily));
        assertFalse(longFamilyDel.getFamilyCellMap().containsKey(Bytes.toBytes(longFamily)));
        assertTrue(longFamilyDel.isEmpty());
        assertEquals(0, longFamilyDel.numFamilies());

        final AnyIncrement longFamilyInc = AnyIncrement.of("row1");
        assertThrows(IllegalArgumentException.class, () -> longFamilyInc.addColumn(longFamily, "counter", 1L));
        assertFalse(longFamilyInc.getFamilyCellMap().containsKey(Bytes.toBytes(longFamily)));
        assertEquals(0, longFamilyInc.numFamilies());

        final AnyDelete del = AnyDelete.of("row1");
        assertThrows(IllegalArgumentException.class, () -> del.addColumn("cf1", "q1", -10L));
        assertFalse(del.getFamilyCellMap().containsKey(Bytes.toBytes("cf1")));

        assertThrows(IllegalArgumentException.class, () -> del.addColumns("cf2", "q1", -10L));
        assertFalse(del.getFamilyCellMap().containsKey(Bytes.toBytes("cf2")));

        assertThrows(IllegalArgumentException.class, () -> del.addFamily("cf3", -10L));
        assertFalse(del.getFamilyCellMap().containsKey(Bytes.toBytes("cf3")));

        del.addColumn("cf1", "q0", 5L);
        assertThrows(IllegalArgumentException.class, () -> del.addColumn("cf1", "q1", -10L));
        assertEquals(1, del.getFamilyCellMap().get(Bytes.toBytes("cf1")).size());

        final AnyIncrement inc = AnyIncrement.of("row1");
        inc.setTimeRange(0L, 100L);
        assertEquals(0L, inc.getTimeRange().getMin());
        assertEquals(100L, inc.getTimeRange().getMax());
    }

    @Test
    public void testToEntityEmptyLegacyVersionedContainerGuardOlderVersionsAccumulated() {
        // Guard test, not a regression test: HBaseExecutor.toEntity now reuses a registered versioned container even while
        // it is still empty (`!= null` instead of `N.notEmpty(...)`). The older N.notEmpty variant produced the same entity
        // (it just fell through and registered a fresh container for the same property), so this passes either way and
        // only pins the observable result of the allocation cleanup.
        final byte[] row = Bytes.toBytes("r1");
        final byte[] cf = Bytes.toBytes("cf");
        final byte[] listQ = Bytes.toBytes("historyList");
        final byte[] mapQ = Bytes.toBytes("historyMap");

        // Cells sorted newest timestamp first within each qualifier as returned by HBase Result:
        // newest cell on a flattened nested bean is an empty legacy container literal ("[]" / "{}"),
        // followed by an older cell version.
        final List<Cell> cells = new ArrayList<>();
        cells.add(new KeyValue(row, cf, listQ, 200L, Bytes.toBytes("[]")));
        cells.add(new KeyValue(row, cf, listQ, 100L, Bytes.toBytes("42")));
        cells.add(new KeyValue(row, cf, mapQ, 200L, Bytes.toBytes("{}")));
        cells.add(new KeyValue(row, cf, mapQ, 100L, Bytes.toBytes("99")));
        cells.sort(org.apache.hadoop.hbase.CellComparator.getInstance());

        final VersionedContainerEntity entity = HBaseExecutor.toEntity(Result.create(cells), VersionedContainerEntity.class);
        assertNotNull(entity);
        assertEquals("r1", entity.getId());
        assertNotNull(entity.getNested());
        assertNotNull(entity.getNested().getHistoryList());
        assertEquals(1, entity.getNested().getHistoryList().size());
        assertEquals(42, entity.getNested().getHistoryList().get(0).value());
        assertEquals(100L, entity.getNested().getHistoryList().get(0).version());

        assertNotNull(entity.getNested().getHistoryMap());
        assertEquals(1, entity.getNested().getHistoryMap().size());
        assertTrue(entity.getNested().getHistoryMap().containsKey(100L));
        assertEquals(99, entity.getNested().getHistoryMap().get(100L).value());
    }

    @Test
    public void testToEntityNullDecodedRowKeyInitializedOnlyOncePerRow() {
        // Empty row bytes decode to null for Integer via Type<Integer>.valueOf("").
        final byte[] row = new byte[0];
        final byte[] cf = Bytes.toBytes("cf");
        final List<Cell> cells = new ArrayList<>();
        cells.add(new KeyValue(row, cf, Bytes.toBytes("email"), 10L, Bytes.toBytes("a@b.com")));
        cells.add(new KeyValue(row, cf, Bytes.toBytes("name"), 10L, Bytes.toBytes("Alice")));
        cells.sort(org.apache.hadoop.hbase.CellComparator.getInstance());

        final CountingIntKeyEntity entity = HBaseExecutor.toEntity(Result.create(cells), CountingIntKeyEntity.class);
        assertNotNull(entity);
        assertNull(entity.getId());
        assertEquals("Alice", entity.getName());
        assertEquals("a@b.com", entity.getEmail());
        assertEquals(1, entity.setIdCalls);
    }

    /**
     * The {@code toList} part is a guard only (it passed before this change too: {@code N.typeOf} already types an
     * {@code @Entity} Map subclass as a Map, so the conversions' extra {@code Map.class.isAssignableFrom} clause is defensive).
     * {@code checkEntityClass} is tested directly because its Map clause is unreachable through {@code AnyPut.create}, which
     * rejects a Map entity first.
     */
    @Test
    public void testEntityAnnotatedMapAndNonBeanClassRejectedCleanly() throws Exception {
        final Cell cell = new KeyValue(Bytes.toBytes("r1"), Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v"));
        final Result nonEmpty = Result.create(List.of(cell));

        final IllegalArgumentException listEx = assertThrows(IllegalArgumentException.class,
                () -> HBaseExecutor.toList(List.of(nonEmpty), EntityAnnotatedMap.class));
        assertEquals("Map type is not supported for HBase result conversion", listEx.getMessage());

        final IllegalArgumentException checkMapEx = assertThrows(IllegalArgumentException.class,
                () -> HBaseExecutor.checkEntityClass(EntityAnnotatedMap.class));
        assertTrue(checkMapEx.getMessage().contains("Only bean classes with getter/setter methods are supported"));

        final Connection conn = mock(Connection.class);
        final HBaseExecutor executor = new HBaseExecutor(conn);

        final IllegalArgumentException mapperStringEx = assertThrows(IllegalArgumentException.class, () -> executor.mapper(String.class));
        assertTrue(mapperStringEx.getMessage().contains("is not an entity class with getter/setter method"));

        final IllegalArgumentException mapperMapEx = assertThrows(IllegalArgumentException.class, () -> executor.mapper(EntityAnnotatedMap.class));
        assertTrue(mapperMapEx.getMessage().contains("is a Map, not an entity class with getter/setter method"));

        final IllegalArgumentException mapperTableMapEx = assertThrows(IllegalArgumentException.class, () -> executor.mapper(EntityTableAnnotatedMap.class));
        assertTrue(mapperTableMapEx.getMessage().contains("is a Map, not an entity class with getter/setter method"));
    }

    @Test
    public void testScanStreamClosedBeforeConsumptionDoesNotOpenTableEvenViaObtainedIterator() throws Exception {
        final Connection conn = mock(Connection.class);
        final HBaseExecutor executor = new HBaseExecutor(conn);

        final Stream<Result> stream = executor.scan("users", new Scan());
        final Iterator<Result> it = stream.iterator();
        stream.close();

        assertFalse(it.hasNext());
        verify(conn, never()).getTable(any(TableName.class));
    }

    /**
     * scan(..., Class) resolves the target's bean metadata once per stream, not once per row: the number of
     * {@code ParserUtil.getBeanInfo(BaseUser.class)} lookups made while mapping a 3-row scan equals that of a 1-row scan
     * (in earlier versions, whose row mapper called {@code toValue(result, targetType)} per row, the 3-row scan made 2 more). Caches are
     * warmed by a first scan so only the per-row lookups are counted.
     */
    @Test
    public void testScanMultiRowEntityMappingReusesRowMapper() throws Exception {
        final AtomicInteger beanInfoLookups = new AtomicInteger();

        try (MockedStatic<ParserUtil> ignored = mockStatic(ParserUtil.class, invocation -> {
            if ("getBeanInfo".equals(invocation.getMethod().getName()) && invocation.getArguments().length == 1
                    && invocation.getArgument(0) == BaseUser.class) {
                beanInfoLookups.incrementAndGet();
            }

            return invocation.callRealMethod();
        })) {
            assertEquals(List.of("u1:Alice"), scanBaseUsers("Alice"));

            beanInfoLookups.set(0);
            assertEquals(List.of("u1:Alice"), scanBaseUsers("Alice"));
            final int oneRowLookups = beanInfoLookups.get();

            beanInfoLookups.set(0);
            assertEquals(List.of("u1:Alice", "u2:Bob", "u3:Carol"), scanBaseUsers("Alice", "Bob", "Carol"));
            final int threeRowLookups = beanInfoLookups.get();

            assertTrue(oneRowLookups >= 1, "the row mapper resolves the bean metadata at least once");
            assertEquals(oneRowLookups, threeRowLookups, "bean metadata must be resolved once per scan, not once per row");
        }
    }

    // Scans BaseUser rows u1, u2, ... named `names` through scan("users", Scan, BaseUser.class); returns "id:name" per entity.
    private static List<String> scanBaseUsers(final String... names) throws Exception {
        final Connection conn = mock(Connection.class);
        final Table table = mock(Table.class);
        final AtomicInteger idx = new AtomicInteger();
        final Result[] rows = new Result[names.length];

        for (int i = 0; i < names.length; i++) {
            rows[i] = Result.create(List.of(new KeyValue(Bytes.toBytes("u" + (i + 1)), Bytes.toBytes("info"), Bytes.toBytes("name"), Bytes.toBytes(names[i]))));
        }

        final ResultScanner scanner = new ResultScanner() {
            @Override
            public Result next() {
                final int i = idx.getAndIncrement();
                return i < rows.length ? rows[i] : null;
            }

            @Override
            public void close() {
            }

            @Override
            public boolean renewLease() {
                return false;
            }

            @Override
            public org.apache.hadoop.hbase.client.metrics.ScanMetrics getScanMetrics() {
                return null;
            }
        };

        when(conn.getTable(TableName.valueOf("users"))).thenReturn(table);
        when(table.getScanner(any(Scan.class))).thenReturn(scanner);

        final HBaseExecutor executor = new HBaseExecutor(conn);
        final List<String> users;

        try (Stream<BaseUser> s = executor.scan("users", new Scan(), BaseUser.class)) {
            users = s.map(u -> u.getId() + ":" + u.getName()).toList();
        }

        verify(table, times(1)).close();
        return users;
    }

    /**
     * Regression guard (correct before this change too): the mapper's direct exists/get/put/delete operations and an entity
     * subclass of the mapper's class.
     */
    @Test
    public void testHBaseMapperDirectOperationsAndSubclassEntitySupport() throws Exception {
        final Connection conn = mock(Connection.class);
        final Table table = mock(Table.class);
        when(conn.getTable(TableName.valueOf("users"))).thenReturn(table);
        when(table.exists(any(Get.class))).thenReturn(true);
        when(table.exists(anyList())).thenReturn(new boolean[] { true, false });
        final Result r1 = Result.create(List.of(new KeyValue(Bytes.toBytes("u1"), Bytes.toBytes("info"), Bytes.toBytes("name"), Bytes.toBytes("Alice"))));
        when(table.get(any(Get.class))).thenReturn(r1);
        when(table.get(anyList())).thenReturn(new Result[] { r1, Result.EMPTY_RESULT });

        final HBaseExecutor executor = new HBaseExecutor(conn);
        final HBaseMapper<BaseUser, String> mapper = executor.mapper(BaseUser.class);

        assertTrue(mapper.exists("u1"));
        assertEquals(Arrays.asList(true, false), mapper.exists(Arrays.asList("u1", "u2")));

        final BaseUser single = mapper.get("u1");
        assertNotNull(single);
        assertEquals("u1", single.getId());
        assertEquals("Alice", single.getName());

        final List<BaseUser> batch = mapper.get(Arrays.asList("u1", "u2"));
        assertEquals(1, batch.size());

        final AdminUser admin = new AdminUser();
        admin.setId("u2");
        admin.setName("Bob");
        admin.setRole("ADMIN");
        mapper.put(admin);
        mapper.put(Arrays.asList(single, admin));

        mapper.delete(admin);
        mapper.delete(Arrays.asList(single, admin));
        mapper.deleteByRowKey("u1");
        mapper.deleteByRowKey(Arrays.asList("u1", "u2"));

        verify(table, times(1)).put(anyList());
        verify(table, times(1)).put(any(Put.class));
        verify(table, times(2)).delete(any(Delete.class));
        verify(table, times(2)).delete(anyList());
    }

    @Test
    public void testAsyncHBaseExecutorRejectsAllNullMandatoryArgsOnCallingThread() {
        final HBaseExecutor sync = mock(HBaseExecutor.class);
        final AsyncExecutor pool = new AsyncExecutor(1, 1, 30L, TimeUnit.SECONDS);
        final AsyncHBaseExecutor async = new AsyncHBaseExecutor(sync, pool);

        final Get get = new Get(Bytes.toBytes("k"));
        final List<Get> gets = List.of(get);
        final AnyGet anyGet = AnyGet.of("k");
        final Collection<AnyGet> anyGets = List.of(anyGet);
        final Put put = new Put(Bytes.toBytes("k"));
        final List<Put> puts = List.of(put);
        final AnyPut anyPut = AnyPut.of("k");
        final Collection<AnyPut> anyPuts = List.of(anyPut);
        final Delete del = new Delete(Bytes.toBytes("k"));
        final List<Delete> dels = new ArrayList<>(List.of(del));
        final AnyDelete anyDel = AnyDelete.of("k");
        final Collection<AnyDelete> anyDels = List.of(anyDel);
        final RowMutations rawRm = new RowMutations(Bytes.toBytes("k"));
        final AnyRowMutations anyRm = AnyRowMutations.of("k");
        final Append rawAppend = new Append(Bytes.toBytes("k"));
        final AnyAppend anyAppend = AnyAppend.of("k");
        final Increment rawInc = new Increment(Bytes.toBytes("k"));
        final AnyIncrement anyInc = AnyIncrement.of("k");
        final Batch.Call<Service, Long> call = s -> 1L;
        final Batch.Callback<Long> callback = (r, row, v) -> {
        };
        final Batch.Callback<Message> msgCallback = (r, row, v) -> {
        };
        final Descriptors.MethodDescriptor md = mock(Descriptors.MethodDescriptor.class);
        final Message msg = mock(Message.class);

        // exists
        assertThrows(IllegalArgumentException.class, () -> async.exists(null, get));
        assertThrows(IllegalArgumentException.class, () -> async.exists("tbl", (Get) null));
        assertThrows(IllegalArgumentException.class, () -> async.exists(null, gets));
        assertThrows(IllegalArgumentException.class, () -> async.exists("tbl", (List<Get>) null));
        assertThrows(IllegalArgumentException.class, () -> async.exists(null, anyGet));
        assertThrows(IllegalArgumentException.class, () -> async.exists(null, anyGets));

        // get
        assertThrows(IllegalArgumentException.class, () -> async.get(null, get));
        assertThrows(IllegalArgumentException.class, () -> async.get("tbl", (Get) null));
        assertThrows(IllegalArgumentException.class, () -> async.get(null, gets));
        assertThrows(IllegalArgumentException.class, () -> async.get("tbl", (List<Get>) null));
        assertThrows(IllegalArgumentException.class, () -> async.get(null, anyGet));
        assertThrows(IllegalArgumentException.class, () -> async.get(null, anyGets));
        assertThrows(IllegalArgumentException.class, () -> async.get(null, get, String.class));
        assertThrows(IllegalArgumentException.class, () -> async.get("tbl", (Get) null, String.class));
        assertThrows(IllegalArgumentException.class, () -> async.get(null, gets, String.class));
        assertThrows(IllegalArgumentException.class, () -> async.get("tbl", (List<Get>) null, String.class));
        assertThrows(IllegalArgumentException.class, () -> async.get(null, anyGet, String.class));
        assertThrows(IllegalArgumentException.class, () -> async.get(null, anyGets, String.class));

        // put
        assertThrows(IllegalArgumentException.class, () -> async.put(null, put));
        assertThrows(IllegalArgumentException.class, () -> async.put("tbl", (Put) null));
        assertThrows(IllegalArgumentException.class, () -> async.put(null, puts));
        assertThrows(IllegalArgumentException.class, () -> async.put("tbl", (List<Put>) null));
        assertThrows(IllegalArgumentException.class, () -> async.put(null, anyPut));
        assertThrows(IllegalArgumentException.class, () -> async.put(null, anyPuts));

        // delete
        assertThrows(IllegalArgumentException.class, () -> async.delete(null, del));
        assertThrows(IllegalArgumentException.class, () -> async.delete("tbl", (Delete) null));
        assertThrows(IllegalArgumentException.class, () -> async.delete(null, dels));
        assertThrows(IllegalArgumentException.class, () -> async.delete("tbl", (List<Delete>) null));
        assertThrows(IllegalArgumentException.class, () -> async.delete(null, anyDel));
        assertThrows(IllegalArgumentException.class, () -> async.delete(null, anyDels));

        // mutateRow, append, increment
        assertThrows(IllegalArgumentException.class, () -> async.mutateRow(null, anyRm));
        assertThrows(IllegalArgumentException.class, () -> async.mutateRow(null, rawRm));
        assertThrows(IllegalArgumentException.class, () -> async.mutateRow("tbl", (RowMutations) null));
        assertThrows(IllegalArgumentException.class, () -> async.append(null, anyAppend));
        assertThrows(IllegalArgumentException.class, () -> async.append(null, rawAppend));
        assertThrows(IllegalArgumentException.class, () -> async.append("tbl", (Append) null));
        assertThrows(IllegalArgumentException.class, () -> async.increment(null, anyInc));
        assertThrows(IllegalArgumentException.class, () -> async.increment(null, rawInc));
        assertThrows(IllegalArgumentException.class, () -> async.increment("tbl", (Increment) null));

        // incrementColumnValue & coprocessorService & batchCoprocessorService
        assertThrows(IllegalArgumentException.class, () -> async.incrementColumnValue(null, "k", "cf", "q", 1L));
        assertThrows(IllegalArgumentException.class, () -> async.incrementColumnValue(null, "k", "cf", "q", 1L, Durability.SYNC_WAL));
        assertThrows(IllegalArgumentException.class, () -> async.incrementColumnValue(null, "k", Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L));
        assertThrows(IllegalArgumentException.class,
                () -> async.incrementColumnValue(null, "k", Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L, Durability.SYNC_WAL));
        assertThrows(IllegalArgumentException.class, () -> async.coprocessorService(null, "k"));
        assertThrows(IllegalArgumentException.class, () -> async.coprocessorService(null, Service.class, "a", "b", call));
        assertThrows(IllegalArgumentException.class, () -> async.coprocessorService(null, Service.class, "a", "b", call, callback));
        assertThrows(IllegalArgumentException.class, () -> async.batchCoprocessorService(null, md, msg, "a", "b", msg));
        assertThrows(IllegalArgumentException.class, () -> async.batchCoprocessorService(null, md, msg, "a", "b", msg, msgCallback));

        verifyNoInteractions(sync);
        pool.shutdown();
    }
}
