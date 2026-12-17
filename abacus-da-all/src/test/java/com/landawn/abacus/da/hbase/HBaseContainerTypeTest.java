package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellComparator;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.da.hbase.annotation.ColumnFamily;
import com.landawn.abacus.util.HBaseColumn;

class HBaseContainerTypeTest {
    private static final BigDecimal AMOUNT = new BigDecimal("9007199254740993.123456789");

    @Test
    void scalarListAndBeanCellsHonorInheritedAndSwappedTypes() {
        assertEquals(List.of(AMOUNT), HBaseExecutor.toValue(cell("series", "[" + AMOUNT + "]"), Series.class));

        final Row row = new Row();
        row.series = new Series();
        row.series.add(AMOUNT);
        row.labels = new Labels();
        row.labels.put(12L, "007");
        row.reordered = new Reordered<>();
        row.reordered.put(42L, AMOUNT);
        final Row result = roundTrip(AnyPut.create(row));

        assertEquals(row.series, result.series);
        assertEquals(row.labels, result.labels);
        assertEquals(row.reordered, result.reordered);
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toEntity(cell("labels", "{\"1\":null,\"01\":\"two\"}"), Row.class));
    }

    @Test
    void versionMapsUseTheBoundKeyClassOnBothReadAndWrite() {
        final Row row = new Row();
        row.history = new TextKeys<>();
        row.history.put("5", HBaseColumn.valueOf(8, 5));
        row.history.put("3", HBaseColumn.valueOf(7, 3));
        final AnyPut put = AnyPut.create(row);

        assertEquals(2, put.size());
        assertEquals(row.history, roundTrip(put).history);
    }

    @Test
    void fixedVersionContainersKeepTheirExistingOneCellRepresentation() {
        final Row row = new Row();
        row.fixedHistory = new History();
        row.fixedHistory.add(HBaseColumn.valueOf(9, 5));
        row.fixedHistory.add(HBaseColumn.valueOf(8, 3));

        final AnyPut put = AnyPut.create(row);
        assertEquals(1, put.size());
        assertEquals(row.fixedHistory, roundTrip(put).fixedHistory);
        assertEquals(row.fixedHistory, HBaseExecutor.toEntity(cell("fixedHistory", "[\"5:9\", \"3:8\"]"), Row.class).fixedHistory);
    }

    @Test
    @SuppressWarnings("deprecation")
    void aClassBindingItsElementsToVersionsCannotBeRegisteredAsTheRowKey() {
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.registerRowKeyProperty(InvalidKey.class, "history"));
    }

    @Test
    void anArgumentNestedInsideAnotherListDoesNotTurnTheOuterListIntoCellVersions() {
        final Row row = new Row();
        row.grouped = new Groups<>();
        row.grouped.add(List.of(HBaseColumn.valueOf(1, 5), HBaseColumn.valueOf(2, 3)));
        final AnyPut put = AnyPut.create(row);
        assertEquals(1, put.size());
        assertEquals(row.grouped, roundTrip(put).grouped);
    }

    private static Result cell(final String name, final String value) {
        return Result.create(new Cell[] { new KeyValue(Bytes.toBytes("r"), Bytes.toBytes("f"), Bytes.toBytes(name), Bytes.toBytes(value)) });
    }

    private static Row roundTrip(final AnyPut put) {
        final List<Cell> cells = new ArrayList<>();
        put.getFamilyCellMap().values().forEach(cells::addAll);
        cells.sort(CellComparator.getInstance());
        return HBaseExecutor.toEntity(Result.create(cells), Row.class);
    }

    @ColumnFamily("f")
    public static class Row {
        private String id = "r";
        public Series series;
        public Labels labels;
        public Reordered<Number, Long> reordered;
        public TextKeys<Long, HBaseColumn<Integer>> history;
        public History fixedHistory;
        public Groups<HBaseColumn<Integer>> grouped;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }
    }

    public static class InvalidKey {
        private History history;

        public History getHistory() {
            return history;
        }

        public void setHistory(final History history) {
            this.history = history;
        }
    }

    public static class Series extends ArrayList<Number> {
        private static final long serialVersionUID = 1L;
    }

    public static class Labels extends LinkedHashMap<Long, String> {
        private static final long serialVersionUID = 1L;
    }

    public static class Reordered<V, K> extends LinkedHashMap<K, V> {
        private static final long serialVersionUID = 1L;
    }

    public static class TextKeys<K, V> extends LinkedHashMap<String, V> {
        private static final long serialVersionUID = 1L;
    }

    public static class History extends ArrayList<HBaseColumn<Integer>> {
        private static final long serialVersionUID = 1L;
    }

    public static class Groups<T> extends ArrayList<List<T>> {
        private static final long serialVersionUID = 1L;
    }
}
