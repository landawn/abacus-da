/*
 * Copyright (c) 2026, Haiyang Li.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.util.HBaseColumn;

/**
 * Routing of the cells of flattened nested beans: every spelling of a property has to reach the one column of that
 * property, and two properties of the same bean class have to keep separate columns.
 */
class HBaseNestedColumnRoutingTest {

    @Test
    void everySpellingOfANestedPropertyReachesTheSameColumn() {
        // "streetName" is the name, "STREET_NAME" a naming variant and "st" an alias only the bean metadata knows.
        final Row newestIsAlias = read(cell("home", "STREET_NAME", 4, "variant"), cell("home", "st", 6, "alias"), cell("home", "streetName", 5, "name"));
        assertEquals("alias", newestIsAlias.home.streetName);

        final Row newestIsName = read(cell("home", "STREET_NAME", 4, "variant"), cell("home", "st", 6, "alias"), cell("home", "streetName", 7, "name"));
        assertEquals("name", newestIsName.home.streetName);
    }

    @Test
    void versionsOfANestedPropertyMergeAcrossItsSpellings() {
        final Row row = read(cell("home", "history", 9, "3"), cell("home", "history", 7, "1"), cell("home", "HISTORY", 8, "2"), cell("home", "hist", 6, "0"));

        assertEquals(List.of(HBaseColumn.valueOf(3, 9), HBaseColumn.valueOf(2, 8), HBaseColumn.valueOf(1, 7), HBaseColumn.valueOf(0, 6)), row.home.history);
    }

    @Test
    void twoNestedBeansOfOneClassKeepSeparateColumns() {
        final Row row = read(cell("home", "streetName", 1, "h"), cell("home", "byTime", 1, "10"), cell("work", "streetName", 1, "w"),
                cell("work", "byTime", 2, "20"), cell("work", "unknown", 1, "ignored"));

        assertEquals("h", row.home.streetName);
        assertEquals("w", row.work.streetName);
        assertEquals(Map.of(1L, HBaseColumn.valueOf(10, 1)), row.home.byTime);
        assertEquals(Map.of(2L, HBaseColumn.valueOf(20, 2)), row.work.byTime);
        assertNull(row.home.history);
    }

    @Test
    void anUnknownQualifierDoesNotCreateTheNestedBean() {
        final Row row = read(cell("home", "unknown", 1, "x"));

        assertEquals("key", row.id);
        assertNull(row.home);
    }

    @Test
    void aSelfReferencingBeanFlattensOnlyItsFirstLevel() {
        final Node node = HBaseExecutor.toEntity(
                result(cell("name", "", 1, "root"), cell("next", "name", 1, "child"), cell("next", "next", 1, "{\"name\": \"grandchild\"}")), Node.class);

        assertEquals("root", node.name);
        assertEquals("child", node.next.name);
        assertEquals("grandchild", node.next.next.name);
        assertNull(node.next.next.next);
    }

    @Test
    void theMappingOfOneRowIsReusedForTheNext() {
        final Result first = result(cell("home", "st", 1, "a"));
        final Result second = result(cell("home", "streetName", 1, "b"));
        final List<Row> rows = HBaseExecutor.toList(List.of(first, second, first), Row.class);

        assertEquals(List.of("a", "b", "a"), rows.stream().map(row -> row.home.streetName).toList());
    }

    private static Row read(final Cell... cells) {
        return HBaseExecutor.toEntity(result(cells), Row.class);
    }

    // Keeps the encounter order of the caller: a client-built Result need not be sorted.
    private static Result result(final Cell... cells) {
        return Result.create(Arrays.asList(cells));
    }

    private static Cell cell(final String family, final String qualifier, final long timestamp, final String value) {
        return new KeyValue(Bytes.toBytes("key"), Bytes.toBytes(family), Bytes.toBytes(qualifier), timestamp, Bytes.toBytes(value));
    }

    public static class Row {
        @Id
        private String id;
        public Address home;
        public Address work;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }
    }

    public static class Address {
        @JsonXmlField(aliases = "st")
        public String streetName;
        @JsonXmlField(aliases = "hist")
        public List<HBaseColumn<Integer>> history;
        public Map<Long, HBaseColumn<Integer>> byTime;
    }

    public static class Node {
        public String name;
        public Node next;
    }
}
