package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellComparator;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.da.hbase.annotation.ColumnFamily;
import com.landawn.abacus.util.Fraction;
import com.landawn.abacus.util.HBaseColumn;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.u.Nullable;

class HBaseNumberTest {
    private static final BigDecimal DECIMAL = new BigDecimal("12345678901234567890.9876543210123456789");
    private static final BigInteger BIG_INTEGER = new BigInteger("123456789012345678901234567890");

    @Test
    void abstractNumberTargetsReadExactIntegersAndDecimals() {
        assertEquals(42, HBaseExecutor.toValue(row("42"), Number.class));
        assertEquals(Long.MAX_VALUE, HBaseExecutor.toValue(row(Long.toString(Long.MAX_VALUE)), Number.class));
        assertEquals(BIG_INTEGER, HBaseExecutor.toValue(row(BIG_INTEGER.toString()), Number.class));
        assertEquals(DECIMAL, HBaseExecutor.toValue(row(DECIMAL.toString()), Number.class));
        assertNull(HBaseExecutor.toValue(row(""), Number.class));
        assertThrows(NumberFormatException.class, () -> HBaseExecutor.toValue(row("12x"), Number.class));
    }

    @Test
    void numberKeysAndWrappedAndVersionedValuesSurviveWritingThemBack() {
        final Amounts row = new Amounts();
        row.id = DECIMAL;
        row.amount = DECIMAL;
        row.alternate = Optional.of(Holder.of(BIG_INTEGER));
        row.history = List.of(HBaseColumn.valueOf(Nullable.of(DECIMAL), 5L), HBaseColumn.valueOf(Nullable.of(5), 1L));

        final AnyPut put = AnyPut.create(row);
        final Amounts restored = readAmounts(put);
        assertEquals(DECIMAL, restored.getId());
        assertEquals(DECIMAL, restored.amount);
        assertEquals(BIG_INTEGER, restored.alternate.orElseThrow().value());
        assertEquals(row.history, restored.history);
        assertArrayEquals(put.getRow(), AnyPut.create(restored).getRow());
    }

    @Test
    void numbersWithCanonicalNonDecimalSpellingsSurvivePlainWrappedAndVersionedCells() {
        for (final Number value : List.of(Fraction.of(1, 3), Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY)) {
            final Amounts row = new Amounts();
            row.id = 7;
            row.amount = value;
            row.alternate = Optional.of(Holder.of(value));
            row.history = List.of(HBaseColumn.valueOf(Nullable.of(value), 14L));

            final AnyPut put = AnyPut.create(row);
            final Amounts read = readAmounts(put);
            assertEquals(value, read.amount);
            assertEquals(value, read.alternate.orElseThrow().value());
            assertEquals(row.history, read.history);
            assertEquals(value, HBaseExecutor.toValue(Result.create(put.get("f", "amount")), Number.class));
        }
    }

    @Test
    void numbersWithCanonicalNonDecimalSpellingsKeepTheSameRowKey() {
        for (final Number value : List.of(Fraction.of(1, 3), Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY)) {
            final Amounts row = new Amounts();
            row.id = value;
            row.amount = 1;
            final AnyPut put = AnyPut.create(row);
            final Result result = Result.create(put.get("f", "amount"));
            final Amounts read = HBaseExecutor.toEntity(result, Amounts.class);
            final WrappedAmountKey wrapped = HBaseExecutor.toEntity(result, WrappedAmountKey.class);
            assertEquals(value, read.getId());
            assertEquals(value, wrapped.getId().orElseThrow());
            assertArrayEquals(put.getRow(), AnyPut.create(read).getRow());
            assertArrayEquals(put.getRow(), AnyPut.create(wrapped).getRow());
        }
    }

    @ColumnFamily("f")
    public static class WrappedAmountKey {
        @Id
        private Optional<Number> id;
        public Integer amount;

        public Optional<Number> getId() {
            return id;
        }

        public void setId(final Optional<Number> id) {
            this.id = id;
        }
    }

    @Test
    void writingADecimalRowKeyAgainPreservesItsScale() {
        final Amounts input = new Amounts();
        input.id = new BigDecimal("1.00");
        input.amount = 1;
        final AnyPut written = AnyPut.create(input);
        final Amounts restored = HBaseExecutor.toEntity(Result.create(written.getFamilyCellMap().values().iterator().next()), Amounts.class);
        assertArrayEquals(written.getRow(), AnyPut.create(restored).getRow());
        assertEquals(input.id, restored.getId());
    }

    @Test
    void concreteNumericTypesKeepTheirExistingConversions() {
        assertInstanceOf(Double.class, HBaseExecutor.toValue(row("3.125"), Double.class));
        assertEquals(DECIMAL, HBaseExecutor.toValue(row(DECIMAL.toString()), BigDecimal.class));
        assertEquals(12, HBaseExecutor.toValue(row("12"), int.class));
    }

    @Test
    void nonCanonicalNumberKeysCannotBeSilentlyRedirectedToADifferentRow() {
        for (final String key : List.of("0012", "0123", "1e8", "-0.00", "0x80", "123L")) {
            final Result row = Result.create(new Cell[] { new KeyValue(Bytes.toBytes(key), Bytes.toBytes("f"), Bytes.toBytes("amount"), Bytes.toBytes("1")) });
            assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toEntity(row, Amounts.class), key);
        }
    }

    @Test
    void jsonCellsKeepTheOriginalDigitsInContainersAndNestedRecords() {
        final Amounts input = new Amounts();
        input.id = 1;
        input.list = List.of(DECIMAL, 4, 3.25, BIG_INTEGER);
        input.map = Map.of("exact", DECIMAL);
        input.numbers = new Number[] { DECIMAL, null, BIG_INTEGER };
        input.detail = new Detail(DECIMAL, Optional.of(List.of(DECIMAL)));
        input.wrappedList = Optional.of(List.of(DECIMAL));

        final Amounts restored = roundTrip(input);

        assertEquals(input.list, restored.list);
        assertEquals(input.map, restored.map);
        assertArrayEquals(input.numbers, restored.numbers);
        assertEquals(input.detail, restored.detail);
        assertEquals(input.wrappedList, restored.wrappedList);
    }

    @Test
    void jsonCellsRestoreSpecialNumbersInNestedValuesAndPhysicalVersions() {
        final Amounts input = new Amounts();
        input.id = 1;
        input.list = List.of(DECIMAL, Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, Fraction.of(1, 3));
        input.numbers = input.list.toArray(Number[]::new);
        input.wrappedList = Optional.of(input.list);
        input.detail = new Detail(Double.NaN, input.wrappedList);
        input.batches = List.of(HBaseColumn.valueOf(input.list, 14L));

        final Amounts restored = roundTrip(input);
        assertEquals(input.list, restored.list);
        assertArrayEquals(input.numbers, restored.numbers);
        assertEquals(input.wrappedList, restored.wrappedList);
        assertEquals(input.detail, restored.detail);
        assertEquals(input.batches, restored.batches);
    }

    @Test
    void serializedColumnsKeepTheirTimestampAndTypedNumberPayload() {
        final Amounts input = new Amounts();
        input.id = 1;
        final HBaseColumn<Number> decimal = HBaseColumn.valueOf(DECIMAL, 70);
        final HBaseColumn<Number> special = HBaseColumn.valueOf(Double.POSITIVE_INFINITY, 9);
        input.serialized = new SerializedHistory();
        input.serialized.add(decimal);
        input.serialized.add(special);
        input.wrappedColumn = Optional.of(decimal);
        input.archive = new Archive(special, List.of(decimal, HBaseColumn.valueOf(Fraction.of(1, 3), 3)));

        // A subclass with a fixed element type stores one JSON cell, unlike an explicit version list.
        final AnyPut put = AnyPut.create(input);
        assertEquals(1, put.get("f", "serialized").size());
        final Amounts read = readAmounts(put);
        assertEquals(input.serialized, read.serialized);
        assertEquals(input.wrappedColumn, read.wrappedColumn);
        assertEquals(input.archive, read.archive);
    }

    @Test
    void versionedPayloadsCanBeSerializedNumberColumnsThemselves() {
        final Amounts input = new Amounts();
        input.id = 1;
        input.nestedColumn = HBaseColumn.valueOf(HBaseColumn.valueOf(DECIMAL, 70), 1000);
        assertEquals(input.nestedColumn, roundTrip(input).nestedColumn);
    }

    @Test
    void legacyNumberColumnsMergeByLogicalTimestampWithPhysicalVersions() {
        final List<Cell> cells = List.of(legacyCell("list", 1000, "[\"70:" + DECIMAL + "\", \"9:NaN\"]"), legacyCell("list", 8, "8"),
                legacyCell("map", 1000, "{\"3\": \"3:" + BIG_INTEGER + "\"}"), legacyCell("single", 1000, "7:1/3"));
        final LegacyNumbers read = HBaseExecutor.toEntity(Result.create(cells), LegacyNumbers.class);
        assertEquals(List.of(HBaseColumn.valueOf(DECIMAL, 70), HBaseColumn.valueOf(Double.NaN, 9), HBaseColumn.valueOf(8, 8)), read.list.value);
        assertEquals(Map.of(3L, HBaseColumn.valueOf(BIG_INTEGER, 3)), read.map.value);
        assertEquals(HBaseColumn.valueOf(Fraction.of(1, 3), 7), read.single.value);
    }

    private static Cell legacyCell(final String family, final long version, final String value) {
        return new KeyValue(Bytes.toBytes("1"), Bytes.toBytes(family), Bytes.toBytes("value"), version, Bytes.toBytes(value));
    }

    @Test
    void jsonCellKeysAndSetMembersRetainScaleWithoutChangingValueInference() {
        final Amounts input = new Amounts();
        input.id = 1;
        final BigDecimal scaled = new BigDecimal("1.00");
        input.byNumber = Map.of(1.0, "double", scaled, "decimal");
        input.unique = Set.of(1.0, scaled);
        input.nested = Set.of(new Price(1.0), new Price(scaled));
        input.map = Map.of("value", scaled);

        final Amounts restored = roundTrip(input);
        assertEquals(input.byNumber, restored.byNumber);
        assertEquals(input.unique, restored.unique);
        assertEquals(input.nested, restored.nested);
        assertEquals(Map.of("value", 1.0), restored.map);
    }

    @Test
    void iterableBindingsApplyToCellsVersionsMapsAndInheritedContainers() {
        final Amounts input = new Amounts();
        input.id = 1;
        input.iterable = List.of(DECIMAL, Double.POSITIVE_INFINITY);
        input.series = Map.of(73L, List.of(DECIMAL));
        input.groups = new Groups();
        input.groups.add(input.iterable);
        input.seriesVersions = List.of(HBaseColumn.valueOf(input.iterable, 8L));

        final Amounts restored = roundTrip(input);
        assertEquals(input.iterable, restored.iterable);
        assertEquals(input.series, restored.series);
        assertEquals(input.groups, restored.groups);
        assertEquals(input.seriesVersions, restored.seriesVersions);
    }

    @Test
    void structuredMapKeysInJsonCellsKeepTheDeclaredClassAndSignificantDigits() {
        final Amounts input = new Amounts();
        input.id = 1;
        final Price price = new Price(DECIMAL);
        input.bySequence = Map.of(List.of(DECIMAL, new BigDecimal("1.00")), "sequence");
        input.byPrice = Map.of(price, "record");
        input.byWrappedPrice = Map.of(Optional.of(price), "wrapped");

        final Amounts restored = roundTrip(input);
        assertEquals(input.bySequence, restored.bySequence);
        assertEquals(input.byPrice, restored.byPrice);
        assertEquals(input.byWrappedPrice, restored.byWrappedPrice);
    }

    @Test
    void exactColumnNamesInAJsonCellDistinguishCase() {
        final String json = "{\"UPC\": 2, \"upc\": 3}";
        final Result result = Result.create(new Cell[] { new KeyValue(Bytes.toBytes("1"), Bytes.toBytes("f"), Bytes.toBytes("pair"), Bytes.toBytes(json)) });
        assertEquals(new Pair(2, 3), HBaseExecutor.toEntity(result, Amounts.class).pair);
    }

    private static Amounts roundTrip(final Amounts input) {
        return readAmounts(AnyPut.create(input));
    }

    private static Amounts readAmounts(final AnyPut put) {
        final List<Cell> cells = new ArrayList<>();
        put.getFamilyCellMap().values().forEach(cells::addAll);
        cells.sort(CellComparator.getInstance());
        return HBaseExecutor.toEntity(Result.create(cells), Amounts.class);
    }

    @Test
    void conflictingTypedJsonKeysCannotOverwriteAnEarlierEntry() {
        final Result result = Result.create(
                new Cell[] { new KeyValue(Bytes.toBytes("1"), Bytes.toBytes("f"), Bytes.toBytes("byId"), Bytes.toBytes("{\"1\":null,\"01\":\"two\"}")) });
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toEntity(result, Amounts.class));
    }

    @Test
    void cellsReadAsRecordsHonorNumberFormatsAndRetainPrecision() {
        final String json = "{\"total\":\"9,007,199,254,740,993.12\"}";
        final Result result = Result.create(new Cell[] { new KeyValue(Bytes.toBytes("1"), Bytes.toBytes("f"), Bytes.toBytes("bill"), Bytes.toBytes(json)) });
        assertEquals(new BigDecimal("9007199254740993.12"), HBaseExecutor.toEntity(result, Amounts.class).bill.total());
    }

    public record Bill(@JsonXmlField(numberFormat = "#,##0.00") Number total) {
    }

    public record Detail(Number amount, Optional<List<Number>> amounts) {
    }

    public record Pair(@Column(name = "UPC") Number upper, @Column(name = "upc") Number lower) {
    }

    public record Price(Number amount) {
    }

    public record Archive(HBaseColumn<Number> latest, List<HBaseColumn<Number>> values) {
    }

    public static class SerializedHistory extends ArrayList<HBaseColumn<Number>> {
        private static final long serialVersionUID = 1L;
    }

    public static class LegacyNumbers {
        public Box<List<HBaseColumn<Number>>> list;
        public Box<Map<Long, HBaseColumn<Number>>> map;
        public Box<HBaseColumn<Number>> single;
    }

    public static class Box<T> {
        public T value;
    }

    public static class Groups extends ArrayList<Iterable<Number>> {
        private static final long serialVersionUID = 1L;
    }

    private static Result row(final String text) {
        return Result.create(new Cell[] { new KeyValue(Bytes.toBytes("r"), Bytes.toBytes("f"), Bytes.toBytes("x"), Bytes.toBytes(text)) });
    }

    @ColumnFamily("f")
    public static class Amounts {
        @Id
        private Number id;
        public Number amount;
        public List<Number> list;
        public Map<String, Number> map;
        public Map<Long, String> byId;
        public Map<Number, String> byNumber;
        public Set<Number> unique;
        public Set<Price> nested;
        public Map<List<Number>, String> bySequence;
        public Map<Price, String> byPrice;
        public Map<Optional<Price>, String> byWrappedPrice;
        public Number[] numbers;
        public List<HBaseColumn<List<Number>>> batches;
        public SerializedHistory serialized;
        public Optional<HBaseColumn<Number>> wrappedColumn;
        public HBaseColumn<HBaseColumn<Number>> nestedColumn;
        @Column(name = "archive")
        public Archive archive;
        public Iterable<Number> iterable;
        public Map<Long, Iterable<BigDecimal>> series;
        public Groups groups;
        public List<HBaseColumn<Iterable<Number>>> seriesVersions;
        public Optional<List<Number>> wrappedList;
        @Column(name = "pair")
        public Pair pair;
        @Column(name = "detail")
        public Detail detail;
        @Column(name = "bill")
        public Bill bill;
        public Optional<Holder<Number>> alternate;
        public List<HBaseColumn<Nullable<Number>>> history;

        public Number getId() {
            return id;
        }

        public void setId(final Number id) {
            this.id = id;
        }
    }
}
