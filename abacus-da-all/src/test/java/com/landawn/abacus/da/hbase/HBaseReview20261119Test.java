/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.function.Function;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.da.hbase.HBaseExecutor.HBaseMapper;
import com.landawn.abacus.da.hbase.annotation.ColumnFamily;
import com.landawn.abacus.util.stream.Stream;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.NoArgsConstructor;

class HBaseReview20261119Test extends TestBase {

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class R19Person {
        @Id
        private String id;

        @ColumnFamily("p")
        @Column("nm")
        private String name;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class R19Device {
        @Id
        private String serial;

        @ColumnFamily("d")
        @Column("mdl")
        private String model;
    }

    /**
     * Regression guard (correct before this change too): the batch factories cache the resolved entity metadata per class and
     * re-resolve it when the element class changes, so an A, B, A sequence must use A's row key / families again for the third
     * element, not B's.
     */
    @Test
    public void testBatchPutFactoriesReResolveMetadataOnClassSwitch() {
        final List<Object> entities = Arrays.asList(new R19Person("u1", "Ann"), new R19Device("s1", "X1"), new R19Person("u2", "Bob"));

        final List<Function<List<Object>, List<Put>>> factories = List.of( //
                es -> AnyPut.create(es).stream().map(AnyPut::val).toList(), //
                es -> AnyPut.create(es, com.landawn.abacus.util.NamingPolicy.CAMEL_CASE).stream().map(AnyPut::val).toList(), //
                AnyPut::toPut);

        for (final Function<List<Object>, List<Put>> factory : factories) {
            final List<Put> puts = factory.apply(entities);
            assertEquals(3, puts.size());

            assertEquals("u1", Bytes.toString(puts.get(0).getRow()));
            assertEquals(List.of("p:nm=Ann"), cells(puts.get(0)));

            assertEquals("s1", Bytes.toString(puts.get(1).getRow()));
            assertEquals(List.of("d:mdl=X1"), cells(puts.get(1)));

            assertEquals("u2", Bytes.toString(puts.get(2).getRow()));
            assertEquals(List.of("p:nm=Bob"), cells(puts.get(2)));
        }

        // The same A, B, A switch through the factories with a (non-null) property selection: the selection is resolved
        // against each class again, so the third element uses R19Tag's row key, family and column again, and its unselected
        // property stays out.
        final List<Object> selectable = Arrays.asList(new R19Tag("t1", "red", "n1"), new R19Badge("b1", "gold"), new R19Tag("t2", "blue", "n2"));
        final List<String> selectPropNames = List.of("label");

        final List<Function<List<Object>, List<AnyPut>>> selectingFactories = List.of( //
                es -> AnyPut.create(es, selectPropNames), //
                es -> AnyPut.create(es, selectPropNames, com.landawn.abacus.util.NamingPolicy.CAMEL_CASE));

        for (final Function<List<Object>, List<AnyPut>> factory : selectingFactories) {
            final List<AnyPut> puts = factory.apply(selectable);
            assertEquals(3, puts.size());

            assertEquals("t1", Bytes.toString(puts.get(0).getRow()));
            assertEquals(List.of("t:lb=red"), cells(puts.get(0).val()));

            assertEquals("b1", Bytes.toString(puts.get(1).getRow()));
            assertEquals(List.of("b:bl=gold"), cells(puts.get(1).val()));

            assertEquals("t2", Bytes.toString(puts.get(2).getRow()));
            assertEquals(List.of("t:lb=blue"), cells(puts.get(2).val()));
        }

        // The selection is validated against each class too: "note" is an R19Tag property that R19Badge lacks, so the switch to
        // R19Badge fails with the missing-property IllegalArgumentException naming R19Badge, not with R19Tag's metadata reused.
        final List<String> tagOnlyPropNames = List.of("note");
        final List<Function<List<Object>, List<AnyPut>>> tagOnlyFactories = List.of( //
                es -> AnyPut.create(es, tagOnlyPropNames), //
                es -> AnyPut.create(es, tagOnlyPropNames, com.landawn.abacus.util.NamingPolicy.CAMEL_CASE));

        for (final Function<List<Object>, List<AnyPut>> factory : tagOnlyFactories) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> factory.apply(selectable));
            assertTrue(e.getMessage().contains(R19Badge.class.getSimpleName()), e.getMessage());
            assertTrue(e.getMessage().contains("doesn't have the specified property: note"), e.getMessage());

            // the property exists on the first class alone: a homogeneous batch of it is fine
            assertEquals(List.of("t:note=n1"), cells(factory.apply(List.of(selectable.get(0))).get(0).val()));
        }
    }

    /**
     * Regression guard (correct before this change too; pins the WHY of AnyPut's PutEntityMeta, which caches no encoded byte[]):
     * HBase keeps the family byte[] passed to {@code Put.addColumn} by reference as the key of each Put's live family map, so the
     * Puts of one batch must not share a family key array; a shared one would be a single mutable key of every Put's map.
     */
    @Test
    public void testBatchPutFactoriesDoNotShareFamilyKeyArraysAcrossPuts() {
        final List<Object> tags = Arrays.asList(new R19Tag("t1", "red", "n1"), new R19Tag("t2", "blue", "n2"));

        final List<Function<List<Object>, List<Put>>> factories = List.of( //
                es -> AnyPut.create(es).stream().map(AnyPut::val).toList(), //
                es -> AnyPut.create(es, com.landawn.abacus.util.NamingPolicy.CAMEL_CASE).stream().map(AnyPut::val).toList(), //
                es -> AnyPut.create(es, List.of("label", "note")).stream().map(AnyPut::val).toList(), //
                es -> AnyPut.create(es, List.of("label", "note"), com.landawn.abacus.util.NamingPolicy.CAMEL_CASE).stream().map(AnyPut::val).toList(), //
                AnyPut::toPut);

        for (final Function<List<Object>, List<Put>> factory : factories) {
            final List<Put> puts = factory.apply(tags);
            assertEquals(2, puts.size());

            final byte[] firstKey = puts.get(0).getFamilyCellMap().firstKey();
            final byte[] secondKey = puts.get(1).getFamilyCellMap().firstKey();
            assertEquals("t", Bytes.toString(firstKey));
            assertEquals("t", Bytes.toString(secondKey));
            assertNotSame(firstKey, secondKey);

            // mutating one Put's family key leaves the other Put's map as it was
            firstKey[0] = 'x';
            assertEquals("t", Bytes.toString(puts.get(1).getFamilyCellMap().firstKey()));
            assertEquals(List.of("t:lb=blue", "t:note=n2"), cells(puts.get(1)));
        }
    }

    // Two classes with a property of the same name ("label") in different families/columns, and different row keys.
    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class R19Tag {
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
    public static class R19Badge {
        @Id
        private String code;

        @ColumnFamily("b")
        @Column("bl")
        private String label;
    }

    private static List<String> cells(final Put put) {
        final List<String> result = new ArrayList<>();

        for (final List<Cell> familyCells : put.getFamilyCellMap().values()) {
            for (final Cell c : familyCells) {
                result.add(Bytes.toString(CellUtil.cloneFamily(c)) + ":" + Bytes.toString(CellUtil.cloneQualifier(c)) + "="
                        + Bytes.toString(CellUtil.cloneValue(c)));
            }
        }

        return result;
    }

    // The mapper's own class: no @Id, so the conventionally named "id" property is its row key.
    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class R19Item {
        private String id;

        @ColumnFamily("i")
        private String label;
    }

    // A subclass that declares its own row key.
    @Data
    @NoArgsConstructor
    @EqualsAndHashCode(callSuper = true)
    public static class R19CodedItem extends R19Item {
        @Id
        private String code;

        R19CodedItem(final String id, final String code) {
            super(id, null);
            this.code = code;
        }
    }

    // A subclass without its own row key.
    @Data
    @NoArgsConstructor
    @EqualsAndHashCode(callSuper = true)
    public static class R19PlainSubItem extends R19Item {
        @ColumnFamily("i")
        private String extra;

        R19PlainSubItem(final String id) {
            super(id, null);
        }
    }

    /**
     * Regression guard (correct before this change too): {@code HBaseMapper.delete(Collection)} caches the row-key property per
     * element class; a mixed collection (base, subclass with its own {@code @Id}, base, subclass without one, subclass with its
     * own {@code @Id}) must delete the row each element's own row-key property names, the same row {@code delete(entity)} and
     * {@code put(entity)} use.
     */
    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void testMapperDeleteCollectionUsesEachElementClassRowKey() throws Exception {
        final Connection conn = mock(Connection.class);
        final Table table = mock(Table.class);
        when(conn.getTable(TableName.valueOf("items"))).thenReturn(table);

        final HBaseExecutor executor = new HBaseExecutor(conn);
        final HBaseMapper<R19Item, String> mapper = executor.mapper(R19Item.class, "items", null);

        final R19CodedItem coded1 = new R19CodedItem("x1", "c1");
        mapper.delete(Arrays.asList(new R19Item("u1", "a"), coded1, new R19Item("u2", "b"), new R19PlainSubItem("p1"), new R19CodedItem("x2", "c2")));

        final ArgumentCaptor<List> deletesCaptor = ArgumentCaptor.forClass(List.class);
        verify(table).delete(deletesCaptor.capture());

        final List<String> rows = new ArrayList<>();

        for (final Object d : deletesCaptor.getValue()) {
            rows.add(Bytes.toString(((Delete) d).getRow()));
        }

        assertEquals(List.of("u1", "c1", "u2", "p1", "c2"), rows);

        // the single-entity paths agree on the subclass's row key
        mapper.delete(coded1);
        final ArgumentCaptor<Delete> deleteCaptor = ArgumentCaptor.forClass(Delete.class);
        verify(table).delete(deleteCaptor.capture());
        assertEquals("c1", Bytes.toString(deleteCaptor.getValue().getRow()));
        assertEquals("c1", Bytes.toString(AnyPut.create(coded1).getRow()));
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class R19Address {
        private String city;
        private Integer zip;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class R19Job {
        private String company;
        private Long title;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class R19Profile {
        @Id
        private String id;

        @ColumnFamily("cf")
        private R19Address home;

        @ColumnFamily("cf")
        private R19Job job;
    }

    /**
     * Regression guard (correct before this change too) for the per-row nested-bean metadata cache in {@code toEntity}
     * ({@code prevNestedFamilyPropInfo}): two nested beans flattened into ONE family interleave in the sorted cells (city: home,
     * company/title: job, zip: home), so the cache switches home, job, home. A cache that did not switch back would look up
     * {@code zip} in R19Job's metadata and drop it (or mistype it).
     */
    @Test
    public void testToEntityWithInterleavedNestedBeansInOneFamily() throws Exception {
        final R19Profile profile = new R19Profile("r1", new R19Address("NY", 10001), new R19Job("Acme", 7L));

        final Put put = AnyPut.create(profile).val();
        assertEquals(List.of("cf:city=NY", "cf:zip=10001", "cf:company=Acme", "cf:title=7"), cells(put));

        // A Result holds its cells sorted, which interleaves the two nested beans: home, job, job, home.
        final List<Cell> sorted = new ArrayList<>();
        put.getFamilyCellMap().values().forEach(sorted::addAll);
        sorted.sort(org.apache.hadoop.hbase.CellComparator.getInstance());
        assertEquals(List.of("city", "company", "title", "zip"), sorted.stream().map(c -> Bytes.toString(CellUtil.cloneQualifier(c))).toList());

        final R19Profile read = HBaseExecutor.toEntity(Result.create(sorted), R19Profile.class);

        assertEquals(profile, read);
        assertEquals(Integer.valueOf(10001), read.getHome().getZip());
        assertEquals(Long.valueOf(7L), read.getJob().getTitle());

        // a separate toEntity call on a hand-built row r2 (city, title, zip: home, job, home) routes each cell to its own bean
        final List<Cell> second = new ArrayList<>();
        second.add(new KeyValue(Bytes.toBytes("r2"), Bytes.toBytes("cf"), Bytes.toBytes("city"), Bytes.toBytes("LA")));
        second.add(new KeyValue(Bytes.toBytes("r2"), Bytes.toBytes("cf"), Bytes.toBytes("title"), Bytes.toBytes("9")));
        second.add(new KeyValue(Bytes.toBytes("r2"), Bytes.toBytes("cf"), Bytes.toBytes("zip"), Bytes.toBytes("90001")));

        final R19Profile read2 = HBaseExecutor.toEntity(Result.create(second), R19Profile.class);
        assertEquals(new R19Address("LA", 90001), read2.getHome());
        assertEquals(new R19Job(null, 9L), read2.getJob());
    }

    @Data
    @NoArgsConstructor
    public static class R19ScanUser {
        @Id
        private String id;

        @ColumnFamily("info")
        @Column("name")
        private String name;
    }

    /**
     * Functional guard only: a {@code scan(..., Class)} stream run in parallel maps every row completely, on fresh mappers (one
     * per scan) so each round starts with unresolved metadata. It does not test thread safety: the row mapper's metadata holder
     * (one volatile field) is defensive, since abacus-common calls the upstream map of a parallel stream one at a time under the
     * stream's lock, so the mapper is never applied concurrently through this API.
     */
    @Test
    public void testParallelScanToEntityMapsEveryRow() throws Exception {
        final int rowCount = 2_000;
        final List<Result> rows = new ArrayList<>(rowCount);

        for (int i = 0; i < rowCount; i++) {
            rows.add(Result.create(List.of(new KeyValue(Bytes.toBytes("u" + i), Bytes.toBytes("info"), Bytes.toBytes("name"), Bytes.toBytes("n" + i)))));
        }

        final Connection conn = mock(Connection.class);
        final Table table = mock(Table.class);
        when(conn.getTable(TableName.valueOf("users"))).thenReturn(table);
        when(table.getScanner(any(Scan.class))).thenAnswer(inv -> {
            final Iterator<Result> it = rows.iterator();

            return new ResultScanner() {
                @Override
                public synchronized Result next() {
                    return it.hasNext() ? it.next() : null;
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
        });

        final HBaseExecutor executor = new HBaseExecutor(conn);

        for (int round = 0; round < 10; round++) {
            try (Stream<R19ScanUser> s = executor.scan("users", new Scan(), R19ScanUser.class)) {
                final List<R19ScanUser> users = s.parallel(8).toList();
                assertEquals(rowCount, users.size());

                final Set<String> ids = new HashSet<>();

                for (final R19ScanUser u : users) {
                    assertNotNull(u.getId());
                    assertEquals("n" + u.getId().substring(1), u.getName());
                    assertTrue(ids.add(u.getId()));
                }
            }
        }

        assertFalse(rows.isEmpty());
    }
}
