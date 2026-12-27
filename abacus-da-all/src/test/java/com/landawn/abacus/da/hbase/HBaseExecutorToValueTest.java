/*
 * Copyright (c) 2015, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static com.landawn.abacus.da.hbase.HBaseTestFixtures.oneCell;
import static com.landawn.abacus.da.hbase.HBaseTestFixtures.resultWhoseScannerFails;
import static com.landawn.abacus.da.hbase.HBaseTestFixtures.resultWithExhaustedScanner;
import static com.landawn.abacus.da.hbase.HBaseTestFixtures.toResult;
import static com.landawn.abacus.da.hbase.HBaseTestFixtures.versionedCell;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.Year;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellComparator;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import com.landawn.abacus.annotation.AccessFieldByMethod;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.JsonXmlCreator;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.annotation.JsonXmlValue;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.da.hbase.HBaseTestFixtures.VersionedEntity;
import com.landawn.abacus.da.hbase.HBaseTestFixtures.VersionedNested;
import com.landawn.abacus.da.hbase.annotation.ColumnFamily;
import com.landawn.abacus.exception.UncheckedIOException;
import com.landawn.abacus.util.Fraction;
import com.landawn.abacus.util.HBaseColumn;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.u.Nullable;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Unit tests for {@link HBaseExecutor#toEntity(Result, Class)} and {@link HBaseExecutor#toValue(Result, Class)}:
 * scalar decoding, primitive/number/boolean/HBaseColumn targets, cell-cursor invariants,
 * binary/wrapper boundaries, and core entity conversion.
 */
public class HBaseExecutorToValueTest extends TestBase {

    private static final BigDecimal DECIMAL = new BigDecimal("12345678901234567890.9876543210123456789");
    private static final BigInteger BIG_INTEGER = new BigInteger("123456789012345678901234567890");

    // --- Scalar targets, empty results, scanner edge cases & cursor reuse ---

    @Test
    public void testToEntity_nullEmptyMapAndScannerEdgeCases() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toEntity(null, SingleColumnEntity.class));
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toEntity(null, String.class));
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toEntity(Result.create(Collections.emptyList()), HashMap.class));

        assertNull(HBaseExecutor.toEntity(Result.create(List.of()), SingleColumnEntity.class));
        assertNull(HBaseExecutor.toEntity(Result.create(List.of()), String.class));
        assertNull(HBaseExecutor.toEntity(resultWithExhaustedScanner(), String.class));
        assertNull(HBaseExecutor.toValue(resultWithExhaustedScanner(), String.class));

        final IOException failure = new IOException("cell advance failed");
        assertSame(failure, assertThrows(UncheckedIOException.class, () -> HBaseExecutor.toEntity(resultWhoseScannerFails(failure), String.class)).getCause());
        assertSame(failure, assertThrows(UncheckedIOException.class, () -> HBaseExecutor.toValue(resultWhoseScannerFails(failure), String.class)).getCause());
    }

    @Test
    public void testToEntity_singleCellScalarPrimitiveRawBytesAndByteBuffer() {
        assertEquals("scalar-value", HBaseExecutor.toEntity(oneCell("row-3", "cf", "v", "scalar-value"), String.class));

        final Result intRow = oneCell("key", "cf", "value", "42");
        assertEquals(42, HBaseExecutor.toEntity(intRow, int.class));
        assertEquals(42L, HBaseExecutor.toEntity(intRow, long.class));
        assertTrue(HBaseExecutor.toEntity(oneCell("key", "cf", "flag", "true"), boolean.class));

        final byte[] binary = new byte[] { 0, 1, (byte) 0xFE, (byte) 0xFF, 42 };
        final Result binaryResult = Result.create(List.of(new KeyValue(Bytes.toBytes("rk"), Bytes.toBytes("cf"), Bytes.toBytes("q"), binary)));
        assertArrayEquals(binary, HBaseExecutor.toEntity(binaryResult, byte[].class));
        assertArrayEquals(binary, Bytes.toBytes(HBaseExecutor.toEntity(binaryResult, ByteBuffer.class)));
    }

    @Test
    public void testScalarTargetWithoutATextCodecFailsInsteadOfReturningAString() {
        final Result result = oneCell("key", "cf", "value", "2020");

        assertEquals("Conversion returned java.lang.String for java.time.Year",
                assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toEntity(result, Year.class)).getMessage());
        assertEquals("Conversion returned java.lang.String for java.time.Year",
                assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toValue(result, Year.class)).getMessage());
        assertEquals("2020", HBaseExecutor.toValue(result, Object.class));
        assertEquals(2020, HBaseExecutor.toValue(result, Integer.class));
        assertEquals(2020, HBaseExecutor.toValue(result, int.class));
    }

    @Test
    public void testToEntity_multiCellResultToScalarNamesExtraColumn() {
        final byte[] row = Bytes.toBytes("row-extra");
        final Cell c1 = new KeyValue(row, Bytes.toBytes("cf"), Bytes.toBytes("q1"), Bytes.toBytes("v1"));
        final Cell c2 = new KeyValue(row, Bytes.toBytes("cf"), Bytes.toBytes("q2"), Bytes.toBytes("v2"));
        final Result result = Result.create(N.asList(c1, c2));

        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toEntity(result, String.class));
        assertNotNull(ex.getMessage());
        assertTrue(ex.getMessage().contains("cf:q2"), ex.getMessage());
    }

    @Test
    public void testToEntity_sameResultConvertedTwiceAndAfterCallerDrainsCellScanner() throws Exception {
        final Result beanResult = oneCell("row-twice", "cf", "v", "hello");
        final SingleColumnEntity first = HBaseExecutor.toEntity(beanResult, SingleColumnEntity.class);
        final SingleColumnEntity second = HBaseExecutor.toEntity(beanResult, SingleColumnEntity.class);
        assertEquals(first, second);
        assertEquals("row-twice", second.getId());
        assertEquals("hello", second.getValue());

        final Result scalarResult = oneCell("row-twice-scalar", "cf", "v", "scalar");
        assertEquals("scalar", HBaseExecutor.toEntity(scalarResult, String.class));
        assertEquals("scalar", HBaseExecutor.toEntity(scalarResult, String.class));

        final byte[] row = Bytes.toBytes("row-drained");
        final Result drained = Result.create(N.asList(new KeyValue(row, Bytes.toBytes("cf"), Bytes.toBytes("v"), Bytes.toBytes("drained-value")),
                new KeyValue(row, Bytes.toBytes("cf"), Bytes.toBytes("v2"), Bytes.toBytes("ignored"))));
        while (drained.advance()) {
            // drain internal cursor
        }
        final SingleColumnEntity entity = HBaseExecutor.toEntity(drained, SingleColumnEntity.class);
        assertNotNull(entity);
        assertEquals("row-drained", entity.getId());
        assertEquals("drained-value", entity.getValue());
    }

    // --- Scalar HBaseColumn target ---

    @Test
    public void testScalarHBaseColumnTarget_readsVersionValueTextIgnoresCellTimestampAndRejectsBareText() {
        final Put put = AnyPut.of("r1").addColumn("f", "q", HBaseColumn.valueOf("abc", 5L)).val();
        final Cell written = put.get(Bytes.toBytes("f"), Bytes.toBytes("q")).get(0);
        assertEquals("5:abc", Bytes.toString(written.getValueArray(), written.getValueOffset(), written.getValueLength()));

        final HBaseColumn<?> read = HBaseExecutor.toEntity(Result.create(new Cell[] { written }), HBaseColumn.class);
        assertEquals("abc", read.value());
        assertEquals(5L, read.version());

        final HBaseColumn<?> ignoredTs = HBaseExecutor.toEntity(Result.create(new Cell[] { versionedCell("r1", "f", "q", 99L, "7:abc") }), HBaseColumn.class);
        assertEquals("abc", ignoredTs.value());
        assertEquals(7L, ignoredTs.version());

        final Result bare = Result.create(new Cell[] { versionedCell("r1", "f", "q", 5L, "abc") });
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toEntity(bare, HBaseColumn.class));

        assertNull(HBaseExecutor.toEntity(Result.create(new Cell[] { versionedCell("r1", "f", "q", 5L, "") }), HBaseColumn.class));
        final HBaseColumn<?> versionLike = HBaseExecutor.toEntity(Result.create(new Cell[] { versionedCell("r1", "f", "q", 5L, "7:abc") }), HBaseColumn.class);
        assertEquals(7L, versionLike.version());
        assertEquals("abc", versionLike.value());
    }

    // --- Strict boolean cell decoding ---

    @ParameterizedTest
    @CsvSource({ "true,TRUE,true,true", "1,y,true,true", "0,N,false,false", "-1,false,false,false", "' TRUE ',' y ',true,true" })
    public void testBooleanCells_strictTextRuleAndTrimming(final String flagText, final String boxedText, final boolean expectedFlag,
            final boolean expectedBoxed) {
        final FlagEntity back = readFlags(flagText, boxedText);
        assertEquals(expectedFlag, back.isFlag());
        assertEquals(Boolean.valueOf(expectedBoxed), back.getBoxed());
    }

    @Test
    public void testBooleanCells_blankAndUnrecognizedText() {
        final FlagEntity empty = readFlags("", "");
        final FlagEntity blank = readFlags("  ", " ");
        assertAll(() -> assertEquals("r", empty.getId()), () -> assertFalse(empty.isFlag()), () -> assertNull(empty.getBoxed()),
                () -> assertFalse(blank.isFlag()), () -> assertNull(blank.getBoxed()));

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> readFlags("yes", "true")),
                () -> assertThrows(IllegalArgumentException.class, () -> readFlags("true", "yes")),
                () -> assertThrows(IllegalArgumentException.class, () -> readFlags("2", "true")));
    }

    // --- Abstract Number, BigDecimal, BigInteger, Fraction & JSON numeric precision ---

    @Test
    public void testAbstractNumberTargets_readExactIntegersDecimalsAndConcreteTypes() {
        assertEquals(42, HBaseExecutor.toValue(numberRow("42"), Number.class));
        assertEquals(Long.MAX_VALUE, HBaseExecutor.toValue(numberRow(Long.toString(Long.MAX_VALUE)), Number.class));
        assertEquals(BIG_INTEGER, HBaseExecutor.toValue(numberRow(BIG_INTEGER.toString()), Number.class));
        assertEquals(DECIMAL, HBaseExecutor.toValue(numberRow(DECIMAL.toString()), Number.class));
        assertNull(HBaseExecutor.toValue(numberRow(""), Number.class));
        assertThrows(NumberFormatException.class, () -> HBaseExecutor.toValue(numberRow("12x"), Number.class));

        assertInstanceOf(Double.class, HBaseExecutor.toValue(numberRow("3.125"), Double.class));
        assertEquals(DECIMAL, HBaseExecutor.toValue(numberRow(DECIMAL.toString()), BigDecimal.class));
        assertEquals(12, HBaseExecutor.toValue(numberRow("12"), int.class));
    }

    @Test
    public void testNumberKeysWrappedAndVersionedValuesSurviveRoundTrip() {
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
    public void testNumbersWithCanonicalNonDecimalSpellingsSurviveCellsAndRowKeys() {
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

            final Amounts keyed = new Amounts();
            keyed.id = value;
            keyed.amount = 1;
            final AnyPut keyPut = AnyPut.create(keyed);
            final Result keyResult = Result.create(keyPut.get("f", "amount"));
            final Amounts readKeyed = HBaseExecutor.toEntity(keyResult, Amounts.class);
            final WrappedAmountKey wrapped = HBaseExecutor.toEntity(keyResult, WrappedAmountKey.class);
            assertEquals(value, readKeyed.getId());
            assertEquals(value, wrapped.getId().orElseThrow());
            assertArrayEquals(keyPut.getRow(), AnyPut.create(readKeyed).getRow());
            assertArrayEquals(keyPut.getRow(), AnyPut.create(wrapped).getRow());
        }
    }

    @Test
    public void testDecimalRowKeyPreservesScaleAndRejectsNonCanonicalNumberKeys() {
        final Amounts input = new Amounts();
        input.id = new BigDecimal("1.00");
        input.amount = 1;
        final AnyPut written = AnyPut.create(input);
        final Amounts restored = HBaseExecutor.toEntity(Result.create(written.getFamilyCellMap().values().iterator().next()), Amounts.class);
        assertArrayEquals(written.getRow(), AnyPut.create(restored).getRow());
        assertEquals(input.id, restored.getId());

        for (final String key : List.of("0012", "0123", "1e8", "-0.00", "0x80", "123L")) {
            final Result row = Result.create(new Cell[] { new KeyValue(Bytes.toBytes(key), Bytes.toBytes("f"), Bytes.toBytes("amount"), Bytes.toBytes("1")) });
            assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toEntity(row, Amounts.class), key);
        }
    }

    @Test
    public void testJsonCellsPreserveNumberDigitsSpecialNumbersContainersAndSerializedColumns() {
        final Amounts input = new Amounts();
        input.id = 1;
        input.list = List.of(DECIMAL, 4, 3.25, BIG_INTEGER);
        input.map = Map.of("exact", DECIMAL);
        input.numbers = new Number[] { DECIMAL, null, BIG_INTEGER };
        input.detail = new Detail(DECIMAL, Optional.of(List.of(DECIMAL)));
        input.wrappedList = Optional.of(List.of(DECIMAL));

        final Amounts restored = roundTripAmounts(input);
        assertEquals(input.list, restored.list);
        assertEquals(input.map, restored.map);
        assertArrayEquals(input.numbers, restored.numbers);
        assertEquals(input.detail, restored.detail);
        assertEquals(input.wrappedList, restored.wrappedList);

        final Amounts special = new Amounts();
        special.id = 1;
        special.list = List.of(DECIMAL, Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, Fraction.of(1, 3));
        special.numbers = special.list.toArray(Number[]::new);
        special.wrappedList = Optional.of(special.list);
        special.detail = new Detail(Double.NaN, special.wrappedList);
        special.batches = List.of(HBaseColumn.valueOf(special.list, 14L));

        final Amounts restoredSpecial = roundTripAmounts(special);
        assertEquals(special.list, restoredSpecial.list);
        assertArrayEquals(special.numbers, restoredSpecial.numbers);
        assertEquals(special.wrappedList, restoredSpecial.wrappedList);
        assertEquals(special.detail, restoredSpecial.detail);
        assertEquals(special.batches, restoredSpecial.batches);

        final Amounts serialized = new Amounts();
        serialized.id = 1;
        final HBaseColumn<Number> decimal = HBaseColumn.valueOf(DECIMAL, 70);
        final HBaseColumn<Number> inf = HBaseColumn.valueOf(Double.POSITIVE_INFINITY, 9);
        serialized.serialized = new SerializedHistory();
        serialized.serialized.add(decimal);
        serialized.serialized.add(inf);
        serialized.wrappedColumn = Optional.of(decimal);
        serialized.archive = new Archive(inf, List.of(decimal, HBaseColumn.valueOf(Fraction.of(1, 3), 3)));
        serialized.nestedColumn = HBaseColumn.valueOf(HBaseColumn.valueOf(DECIMAL, 70), 1000);

        final AnyPut put = AnyPut.create(serialized);
        assertEquals(1, put.get("f", "serialized").size());
        final Amounts readSerialized = readAmounts(put);
        assertEquals(serialized.serialized, readSerialized.serialized);
        assertEquals(serialized.wrappedColumn, readSerialized.wrappedColumn);
        assertEquals(serialized.archive, readSerialized.archive);
        assertEquals(serialized.nestedColumn, readSerialized.nestedColumn);
    }

    @Test
    public void testLegacyNumberColumnsAndJsonKeysIterablesCaseAndFormats() {
        final List<Cell> cells = List.of(versionedCell("1", "list", "value", 1000, "[\"70:" + DECIMAL + "\", \"9:NaN\"]"),
                versionedCell("1", "list", "value", 8, "8"), versionedCell("1", "map", "value", 1000, "{\"3\": \"3:" + BIG_INTEGER + "\"}"),
                versionedCell("1", "single", "value", 1000, "7:1/3"));
        final LegacyNumbers legacyRead = HBaseExecutor.toEntity(Result.create(cells), LegacyNumbers.class);
        assertEquals(List.of(HBaseColumn.valueOf(DECIMAL, 70), HBaseColumn.valueOf(Double.NaN, 9), HBaseColumn.valueOf(8, 8)), legacyRead.list.value);
        assertEquals(Map.of(3L, HBaseColumn.valueOf(BIG_INTEGER, 3)), legacyRead.map.value);
        assertEquals(HBaseColumn.valueOf(Fraction.of(1, 3), 7), legacyRead.single.value);

        final Amounts scaleInput = new Amounts();
        scaleInput.id = 1;
        final BigDecimal scaled = new BigDecimal("1.00");
        scaleInput.byNumber = Map.of(1.0, "double", scaled, "decimal");
        scaleInput.unique = Set.of(1.0, scaled);
        scaleInput.nested = Set.of(new Price(1.0), new Price(scaled));
        scaleInput.map = Map.of("value", scaled);
        final Amounts scaleRestored = roundTripAmounts(scaleInput);
        assertEquals(scaleInput.byNumber, scaleRestored.byNumber);
        assertEquals(scaleInput.unique, scaleRestored.unique);
        assertEquals(scaleInput.nested, scaleRestored.nested);
        assertEquals(Map.of("value", 1.0), scaleRestored.map);

        final Amounts iterInput = new Amounts();
        iterInput.id = 1;
        iterInput.iterable = List.of(DECIMAL, Double.POSITIVE_INFINITY);
        iterInput.series = Map.of(73L, List.of(DECIMAL));
        iterInput.groups = new Groups();
        iterInput.groups.add(iterInput.iterable);
        iterInput.seriesVersions = List.of(HBaseColumn.valueOf(iterInput.iterable, 8L));
        final Amounts iterRestored = roundTripAmounts(iterInput);
        assertEquals(iterInput.iterable, iterRestored.iterable);
        assertEquals(iterInput.series, iterRestored.series);
        assertEquals(iterInput.groups, iterRestored.groups);
        assertEquals(iterInput.seriesVersions, iterRestored.seriesVersions);

        final Amounts structInput = new Amounts();
        structInput.id = 1;
        final Price price = new Price(DECIMAL);
        structInput.bySequence = Map.of(List.of(DECIMAL, new BigDecimal("1.00")), "sequence");
        structInput.byPrice = Map.of(price, "record");
        structInput.byWrappedPrice = Map.of(Optional.of(price), "wrapped");
        final Amounts structRestored = roundTripAmounts(structInput);
        assertEquals(structInput.bySequence, structRestored.bySequence);
        assertEquals(structInput.byPrice, structRestored.byPrice);
        assertEquals(structInput.byWrappedPrice, structRestored.byWrappedPrice);

        final Result pairResult = oneCell("1", "f", "pair", "{\"UPC\": 2, \"upc\": 3}");
        assertEquals(new Pair(2, 3), HBaseExecutor.toEntity(pairResult, Amounts.class).pair);

        final Result conflictingKeys = oneCell("1", "f", "byId", "{\"1\":null,\"01\":\"two\"}");
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toEntity(conflictingKeys, Amounts.class));

        final Result billResult = oneCell("1", "f", "bill", "{\"total\":\"9,007,199,254,740,993.12\"}");
        assertEquals(new BigDecimal("9007199254740993.12"), HBaseExecutor.toEntity(billResult, Amounts.class).bill.total());
    }

    // --- Core entity conversion, binary/raw/generic/wrapper properties & read-only properties ---

    @Test
    public void testToEntity_singleAndMultiCellBeanAndForeignQualifierIgnored() {
        final SingleColumnEntity single = HBaseExecutor.toEntity(oneCell("row-1", "cf", "v", "hello"), SingleColumnEntity.class);
        assertEquals("row-1", single.getId());
        assertEquals("hello", single.getValue());

        final byte[] row = Bytes.toBytes("row-2");
        final Result multi = Result.create(N.asList(new KeyValue(row, Bytes.toBytes("cf"), Bytes.toBytes("v"), Bytes.toBytes("world")),
                new KeyValue(row, Bytes.toBytes("cf"), Bytes.toBytes("v2"), Bytes.toBytes("ignored"))));
        final SingleColumnEntity multiEntity = HBaseExecutor.toEntity(multi, SingleColumnEntity.class);
        assertEquals("row-2", multiEntity.getId());
        assertEquals("world", multiEntity.getValue());

        final Result multiVersion = Result
                .create(N.asList(new KeyValue(Bytes.toBytes("row-versions"), Bytes.toBytes("cf"), Bytes.toBytes("v"), 200L, Bytes.toBytes("new")),
                        new KeyValue(Bytes.toBytes("row-versions"), Bytes.toBytes("cf"), Bytes.toBytes("v"), 100L, Bytes.toBytes("old"))));
        assertEquals("new", HBaseExecutor.toEntity(multiVersion, SingleColumnEntity.class).getValue());

        final Result foreign = Result
                .create(Arrays.asList(new KeyValue(Bytes.toBytes("rk1"), Bytes.toBytes("guid"), Bytes.toBytes(""), Bytes.toBytes("real-guid")),
                        new KeyValue(Bytes.toBytes("rk1"), Bytes.toBytes("guid"), Bytes.toBytes("junk"), Bytes.toBytes("bogus"))));
        final PlainBean plain = HBaseExecutor.toEntity(foreign, PlainBean.class);
        assertEquals("rk1", plain.getId());
        assertEquals("real-guid", plain.getGuid());
    }

    @Test
    public void testToEntity_byteArrayAndByteBufferRowKeysAndPropertiesWrapRawBytes() {
        final byte[] raw = new byte[] { 0, (byte) 0xff, 7, (byte) 0x80, 65 };
        final Cell propCell = new KeyValue(Bytes.toBytes("row-bb"), Bytes.toBytes("cf"), Bytes.toBytes("data"), raw);
        final EntityWithByteBufferProperty propEntity = HBaseExecutor.toEntity(Result.create(List.of(propCell)), EntityWithByteBufferProperty.class);
        assertEquals("row-bb", propEntity.getId());
        assertEquals(ByteBuffer.wrap(raw), propEntity.getData());

        final byte[] rawRow = new byte[] { 1, (byte) 0xc3, 0, (byte) 0xfe, 42 };
        final Cell rowCell = new KeyValue(rawRow, Bytes.toBytes("cf"), Bytes.toBytes("v"), Bytes.toBytes("hello"));
        final EntityWithByteBufferRowKey rowEntity = HBaseExecutor.toEntity(Result.create(List.of(rowCell)), EntityWithByteBufferRowKey.class);
        assertEquals(ByteBuffer.wrap(rawRow), rowEntity.getId());
        assertEquals("hello", rowEntity.getValue());

        final ByteArrayIdEntity source = new ByteArrayIdEntity(new byte[] { 1, 2, 3, 4, (byte) 0xff }, "Ada");
        final AnyPut put = AnyPut.create(source);
        assertArrayEquals(source.getId(), put.val().getRow());
        final ByteArrayIdEntity restored = HBaseExecutor.toEntity(toResult(put.val()), ByteArrayIdEntity.class);
        assertArrayEquals(source.getId(), restored.getId());
        assertEquals("Ada", restored.getName());
    }

    @Test
    public void testToEntity_emptyColumnFamilyAnnotationAndNamingPolicies() {
        final Result defaultCf = Result.create(List.of(
                new KeyValue(Bytes.toBytes("row-default-cf"), Bytes.toBytes("value"), Bytes.toBytes(HBaseExecutor.EMPTY_QUALIFIER), Bytes.toBytes("hello"))));
        final EntityWithDefaultColumnFamilyAnnotation defEntity = HBaseExecutor.toEntity(defaultCf, EntityWithDefaultColumnFamilyAnnotation.class);
        assertEquals("row-default-cf", defEntity.getId());
        assertEquals("hello", defEntity.getValue());

        final UnannotatedCustomer customer = new UnannotatedCustomer("r1", "a@b.c",
                new VersionedNested("Jo", HBaseColumn.valueOf("hv", 5L), N.asList(HBaseColumn.valueOf(1.5d, 2L)), null));

        for (final NamingPolicy policy : N.asList(NamingPolicy.SNAKE_CASE, NamingPolicy.SCREAMING_SNAKE_CASE, NamingPolicy.CAMEL_CASE)) {
            final Put put = AnyPut.create(customer, policy).val();
            final String expectedFamily = policy == NamingPolicy.CAMEL_CASE ? "emailAddress" : policy.convert("emailAddress");
            assertTrue(put.has(Bytes.toBytes(expectedFamily), Bytes.toBytes("")), policy.name());

            final UnannotatedCustomer back = HBaseExecutor.toEntity(toResult(put), UnannotatedCustomer.class);
            assertEquals("r1", back.getId(), policy.name());
            assertEquals("a@b.c", back.getEmailAddress(), policy.name());
            assertEquals("Jo", back.getNestedBean().getFirstName(), policy.name());
            assertEquals(HBaseColumn.valueOf("hv", 5L), back.getNestedBean().getSingle(), policy.name());
            assertEquals(N.asList(HBaseColumn.valueOf(1.5d, 2L)), back.getNestedBean().getHistory(), policy.name());
        }
    }

    @Test
    public void testToEntity_sharedFamilyNestedBeanAndUnknownQualifierHandling() {
        final byte[] rowZip = Bytes.toBytes("row-zip");
        final ZipDeclaredBeforeAddress zipEntity = HBaseExecutor
                .toEntity(Result.create(N.asList(new KeyValue(rowZip, Bytes.toBytes("addr"), Bytes.toBytes("street"), Bytes.toBytes("Main St")),
                        new KeyValue(rowZip, Bytes.toBytes("addr"), Bytes.toBytes("zip"), Bytes.toBytes("12345")))), ZipDeclaredBeforeAddress.class);
        assertEquals("12345", zipEntity.getZip());
        assertEquals("Main St", zipEntity.getAddr().getStreet());

        final byte[] rowEmail = Bytes.toBytes("row-email");
        final ColumnNameClaimedInOtherFamily emailEntity = HBaseExecutor
                .toEntity(
                        Result.create(N.asList(new KeyValue(rowEmail, Bytes.toBytes("cf"), Bytes.toBytes("email"), Bytes.toBytes("e@x")),
                                new KeyValue(rowEmail, Bytes.toBytes("f1"), Bytes.toBytes("email"), Bytes.toBytes("b@x")))),
                        ColumnNameClaimedInOtherFamily.class);
        assertEquals("b@x", emailEntity.getBackup());
        assertEquals("e@x", emailEntity.getEmail());

        final byte[] rowShared = Bytes.toBytes("row-shared");
        final NestedBeanAndScalarSharingFamily sharedEntity = HBaseExecutor.toEntity(
                Result.create(N.asList(new KeyValue(rowShared, Bytes.toBytes("name"), Bytes.toBytes(HBaseExecutor.EMPTY_QUALIFIER), Bytes.toBytes("nick")),
                        new KeyValue(rowShared, Bytes.toBytes("name"), Bytes.toBytes("firstName"), Bytes.toBytes("John")))),
                NestedBeanAndScalarSharingFamily.class);
        assertEquals("nick", sharedEntity.getName());
        assertEquals("John", sharedEntity.getPrimary().getFirstName());

        final ZipDeclaredBeforeAddress zipSource = new ZipDeclaredBeforeAddress();
        zipSource.setId("r1");
        zipSource.setZip("12345");
        zipSource.setAddr(new PostalAddress("Main St"));
        assertEquals(zipSource, HBaseExecutor.toEntity(toResult(AnyPut.create(zipSource).val()), ZipDeclaredBeforeAddress.class));

        final ColumnNameClaimedInOtherFamily emailSource = new ColumnNameClaimedInOtherFamily();
        emailSource.setId("r2");
        emailSource.setBackup("b@x");
        emailSource.setEmail("e@x");
        assertEquals(emailSource, HBaseExecutor.toEntity(toResult(AnyPut.create(emailSource).val()), ColumnNameClaimedInOtherFamily.class));

        final NestedBeanAndScalarSharingFamily sharedSource = new NestedBeanAndScalarSharingFamily();
        sharedSource.setId("r3");
        sharedSource.setPrimary(new FullName("John"));
        sharedSource.setName("nick");
        assertEquals(sharedSource, HBaseExecutor.toEntity(toResult(AnyPut.create(sharedSource).val()), NestedBeanAndScalarSharingFamily.class));

        final byte[] rowMulti = Bytes.toBytes("row-multi");
        final CustomerWithTwoNestedBeans twoNested = HBaseExecutor
                .toEntity(
                        Result.create(N.asList(new KeyValue(rowMulti, Bytes.toBytes("cf"), Bytes.toBytes("firstName"), Bytes.toBytes("John")),
                                new KeyValue(rowMulti, Bytes.toBytes("cf"), Bytes.toBytes("street"), Bytes.toBytes("Main St")))),
                        CustomerWithTwoNestedBeans.class);
        assertEquals("row-multi", twoNested.getId());
        assertEquals("John", twoNested.getName().getFirstName());
        assertEquals("Main St", twoNested.getAddr().getStreet());

        final CustomerWithTwoNestedBeans emptyQual = HBaseExecutor.toEntity(
                Result.create(List.of(new KeyValue(Bytes.toBytes("row-empty-qualifier"), Bytes.toBytes("cf"), new byte[0], Bytes.toBytes("unexpected")))),
                CustomerWithTwoNestedBeans.class);
        assertEquals("row-empty-qualifier", emptyQual.getId());
        assertNull(emptyQual.getName());
        assertNull(emptyQual.getAddr());

        final byte[] rowUnknown = Bytes.toBytes("row-unknown-qualifier");
        final CustomerWithTwoNestedBeans unknownQual = HBaseExecutor.toEntity(
                Result.create(List.of(new KeyValue(rowUnknown, Bytes.toBytes("cf"), Bytes.toBytes("firstName"), Bytes.toBytes("John")),
                        new KeyValue(rowUnknown, Bytes.toBytes("cf"), Bytes.toBytes("unknownFutureColumn"), Bytes.toBytes("ignored")))),
                CustomerWithTwoNestedBeans.class);
        assertEquals("John", unknownQual.getName().getFirstName());
        assertNull(unknownQual.getAddr());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testToEntity_rawGenericPropertiesAndNestedEmptyWrapperCodecBoundary() {
        final RawGenericEntity entity = new RawGenericEntity("r", N.asMap("a", 1), N.asList("z"), HBaseColumn.valueOf("hv", 3L), N.asMap("k", "v"));
        final RawGenericEntity back = HBaseExecutor.toEntity(toResult(AnyPut.create(entity).val()), RawGenericEntity.class);
        assertEquals("r", back.getId());
        assertEquals(N.asMap("a", 1), back.getRawMap());
        assertEquals(N.asList("z"), back.getRawList());
        assertEquals("hv", back.getRawColumn().value());
        assertEquals(3L, back.getRawColumn().version());
        assertEquals(N.asMap("k", "v"), back.getTypedMap());

        final Product product = new Product();
        product.code = Optional.of(Optional.empty());
        product.count = Optional.of(Optional.empty());
        final AnyPut put = AnyPut.create(product);
        assertEquals(1, put.size());
        assertEquals(1, put.get("f", "count").size());

        product.code = Optional.of(Optional.of(ProductCode.parse("ABC")));
        final Product restored = HBaseExecutor.toEntity(toResult(AnyPut.create(product).val()), Product.class);
        assertEquals("ABC", restored.code.orElseThrow().orElseThrow().text);
        assertEquals(product.count, restored.count);
    }

    @Test
    public void testToEntity_readOnlyAndFieldBackedReadOnlyNestedBeanProperties() {
        final EntityWithComputedProperty computed = new EntityWithComputedProperty("r1", "n", new NestedWithComputedProperty("Ann"));
        final Put computedPut = AnyPut.create(computed).val();
        assertTrue(computedPut.has(Bytes.toBytes("display"), Bytes.toBytes("")));
        assertTrue(computedPut.has(Bytes.toBytes("nested"), Bytes.toBytes("initial")));
        final EntityWithComputedProperty backComputed = HBaseExecutor.toEntity(toResult(computedPut), EntityWithComputedProperty.class);
        assertEquals("r1", backComputed.getId());
        assertEquals("n", backComputed.getName());
        assertEquals("Ann", backComputed.getNested().getFirstName());

        final SubclassOfEntityWithComputedProperty sub = new SubclassOfEntityWithComputedProperty();
        sub.setId("r2");
        sub.setName("m");
        final SubclassOfEntityWithComputedProperty backSub = HBaseExecutor.toEntity(toResult(AnyPut.create(sub).val()),
                SubclassOfEntityWithComputedProperty.class);
        assertEquals("r2", backSub.getId());
        assertEquals("m", backSub.getName());

        final MethodAccessNested methodNested = new MethodAccessNested();
        methodNested.setFirstName("Bob");
        final MethodAccessEntity methodEntity = new MethodAccessEntity();
        methodEntity.setId("r3");
        methodEntity.setName("k");
        methodEntity.setNested(methodNested);
        final Put methodPut = AnyPut.create(methodEntity).val();
        assertTrue(methodPut.has(Bytes.toBytes("code"), Bytes.toBytes("")));
        assertTrue(methodPut.has(Bytes.toBytes("nested"), Bytes.toBytes("tag")));
        final MethodAccessEntity backMethod = HBaseExecutor.toEntity(toResult(methodPut), MethodAccessEntity.class);
        assertAll(() -> assertEquals("r3", backMethod.getId()), () -> assertEquals("k", backMethod.getName()), () -> assertEquals("c0", backMethod.getCode()),
                () -> assertEquals("Bob", backMethod.getNested().getFirstName()), () -> assertEquals("t0", backMethod.getNested().getTag()));

        final ReadOnlyNestedHolder holder = new ReadOnlyNestedHolder();
        holder.setId("r4");
        holder.getNested().setFirstName("Bob");
        final Put holderPut = AnyPut.create(holder).val();
        assertTrue(holderPut.has(Bytes.toBytes("nested"), Bytes.toBytes("firstName")));
        final ReadOnlyNestedHolder backHolder = HBaseExecutor.toEntity(toResult(holderPut), ReadOnlyNestedHolder.class);
        assertAll(() -> assertEquals("r4", backHolder.getId()), () -> assertEquals("Bob", backHolder.getNested().getFirstName()),
                () -> assertEquals("t0", backHolder.getNested().getTag()));

        final ReadOnlyNestedHolder sourceWithName = new ReadOnlyNestedHolder();
        sourceWithName.setId("r5");
        sourceWithName.setName("k");
        sourceWithName.getNested().setFirstName("Bob");
        final Put nullHolderPut = AnyPut.create(sourceWithName).val();
        final ReadOnlyNullNestedHolder backNullHolder = HBaseExecutor.toEntity(toResult(nullHolderPut), ReadOnlyNullNestedHolder.class);
        assertAll(() -> assertEquals("r5", backNullHolder.getId()), () -> assertNull(backNullHolder.getNested()),
                () -> assertEquals("k", backNullHolder.getName()));
    }

    @Test
    public void testToEntity_versionedColumnsTopLevelAndNestedCollectAndRoundTrip() {
        final List<Cell> cells = N.asList(versionedCell("7", "cf", "scalar", 5, "s5"), versionedCell("7", "cf", "scalar", 3, "s3"),
                versionedCell("7", "cf", "single", 9, "a9"), versionedCell("7", "cf", "single", 8, "a8"), versionedCell("7", "cf", "history", 3, "1.5"),
                versionedCell("7", "cf", "history", 2, "2.5"), versionedCell("7", "cf", "history", 1, "3.5"), versionedCell("7", "cf", "byVersion", 30, "m30"),
                versionedCell("7", "cf", "byVersion", 20, "m20"), versionedCell("7", "nf", "firstName", 1, "John"), versionedCell("7", "nf", "single", 2, "x2"),
                versionedCell("7", "nf", "single", 1, "x1"), versionedCell("7", "nf", "history", 2, "0.5"), versionedCell("7", "nf", "history", 1, "0.25"),
                versionedCell("7", "nf", "byVersion", 2, "y2"), versionedCell("7", "nf", "byVersion", 1, "y1"));

        final VersionedEntity entity = HBaseExecutor.toEntity(Result.create(cells), VersionedEntity.class);
        assertEquals(7L, entity.getId());
        assertEquals("s5", entity.getScalar());
        assertEquals("a9", entity.getSingle().value());
        assertEquals(9L, entity.getSingle().version());
        assertEquals(N.asList(3L, 2L, 1L), N.map(entity.getHistory(), HBaseColumn::version));
        assertEquals(N.asList(1.5d, 2.5d, 3.5d), N.map(entity.getHistory(), HBaseColumn::value));
        assertEquals(Map.of(30L, HBaseColumn.valueOf("m30", 30L), 20L, HBaseColumn.valueOf("m20", 20L)), entity.getByVersion());

        final VersionedNested nested = entity.getNested();
        assertEquals("John", nested.getFirstName());
        assertEquals(HBaseColumn.valueOf("x2", 2L), nested.getSingle());
        assertEquals(N.asList(0.5d, 0.25d), N.map(nested.getHistory(), HBaseColumn::value));
        assertEquals(Map.of(1L, HBaseColumn.valueOf("y1", 1L), 2L, HBaseColumn.valueOf("y2", 2L)), nested.getByVersion());

        final VersionedNested rtNested = new VersionedNested("Ada", HBaseColumn.valueOf("single", 7L),
                List.of(HBaseColumn.valueOf(1.5d, 8L), HBaseColumn.valueOf(2.5d, 6L)), Map.of(9L, HBaseColumn.valueOf("nested", 9L)));
        final VersionedEntity rtEntity = new VersionedEntity(7L, "plain", HBaseColumn.valueOf("one", 5L),
                List.of(HBaseColumn.valueOf(3.5d, 4L), HBaseColumn.valueOf(4.5d, 2L)), Map.of(3L, HBaseColumn.valueOf("top", 3L)), rtNested);
        final AnyPut put = AnyPut.create(rtEntity);
        assertEquals(rtEntity, HBaseExecutor.toValue(toResult(put.val()), VersionedEntity.class));
        assertEquals(3L, put.get("cf", "byVersion").getFirst().getTimestamp());
        assertEquals(9L, put.get("nf", "byVersion").getFirst().getTimestamp());
    }

    // --- Helpers & Fixtures ---

    private static FlagEntity readFlags(final String flagText, final String boxedText) {
        final byte[] row = Bytes.toBytes("r");
        final List<Cell> cells = new ArrayList<>();
        cells.add(new KeyValue(row, Bytes.toBytes("cf"), Bytes.toBytes("flag"), Bytes.toBytes(flagText)));
        cells.add(new KeyValue(row, Bytes.toBytes("cf"), Bytes.toBytes("boxed"), Bytes.toBytes(boxedText)));
        cells.sort(CellComparator.getInstance());
        return HBaseExecutor.toEntity(Result.create(cells), FlagEntity.class);
    }

    private static Result numberRow(final String text) {
        return Result.create(new Cell[] { new KeyValue(Bytes.toBytes("r"), Bytes.toBytes("f"), Bytes.toBytes("x"), Bytes.toBytes(text)) });
    }

    private static Amounts roundTripAmounts(final Amounts input) {
        return readAmounts(AnyPut.create(input));
    }

    private static Amounts readAmounts(final AnyPut put) {
        return HBaseExecutor.toEntity(toResult(put.val()), Amounts.class);
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    @ColumnFamily("cf")
    public static class SingleColumnEntity {
        @Id
        private String id;
        @Column("v")
        private String value;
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
    @AllArgsConstructor
    public static class ByteArrayIdEntity {
        @Id
        private byte[] id;
        private String name;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    @ColumnFamily
    public static class EntityWithDefaultColumnFamilyAnnotation {
        @Id
        private String id;
        private String value;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    @ColumnFamily("cf")
    public static class EntityWithByteBufferProperty {
        @Id
        private String id;
        @Column("data")
        private ByteBuffer data;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    @ColumnFamily("cf")
    public static class EntityWithByteBufferRowKey {
        @Id
        private ByteBuffer id;
        @Column("v")
        private String value;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class FullName {
        private String firstName;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class PostalAddress {
        private String street;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    @ColumnFamily("cf")
    public static class CustomerWithTwoNestedBeans {
        @Id
        private String id;
        private FullName name;
        private PostalAddress addr;
    }

    @Data
    @NoArgsConstructor
    public static class ZipDeclaredBeforeAddress {
        @Id
        private String id;
        @ColumnFamily("addr")
        private String zip;
        private PostalAddress addr;
    }

    @Data
    @NoArgsConstructor
    @ColumnFamily("cf")
    public static class ColumnNameClaimedInOtherFamily {
        @Id
        private String id;
        @ColumnFamily("f1")
        @Column("email")
        private String backup;
        private String email;
    }

    @Data
    @NoArgsConstructor
    public static class NestedBeanAndScalarSharingFamily {
        @Id
        private String id;
        @ColumnFamily("name")
        private FullName primary;
        private String name;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class UnannotatedCustomer {
        @Id
        private String id;
        private String emailAddress;
        private VersionedNested nestedBean;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    @SuppressWarnings("rawtypes")
    public static class RawGenericEntity {
        @Id
        private String id;
        private Map rawMap;
        private List rawList;
        private HBaseColumn rawColumn;
        private Map<String, String> typedMap;
    }

    @ColumnFamily("f")
    public static class Product {
        private String id = "product";
        public Optional<Optional<ProductCode>> code;
        public Optional<Optional<Integer>> count;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }
    }

    public static final class ProductCode {
        @JsonXmlValue
        private final String text;

        private ProductCode(final String text) {
            this.text = text;
        }

        @JsonXmlCreator
        public static ProductCode parse(final String text) {
            if (text.isEmpty()) {
                throw new IllegalArgumentException("Product code cannot be empty");
            }
            return new ProductCode(text);
        }
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    @Entity
    public static class NestedWithComputedProperty {
        private String firstName;

        public String getInitial() {
            return firstName == null ? null : firstName.substring(0, 1);
        }
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    @Entity
    public static class EntityWithComputedProperty {
        @Id
        private String id;
        private String name;
        private NestedWithComputedProperty nested;

        public String getDisplay() {
            return "display-" + name;
        }
    }

    public static class SubclassOfEntityWithComputedProperty extends EntityWithComputedProperty {
    }

    @Entity
    @AccessFieldByMethod
    public static class ReadOnlyNullNestedHolder {
        @Id
        private String id;
        private final MethodAccessNested nested = null;
        private String name;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public MethodAccessNested getNested() {
            return nested;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    @Entity
    @AccessFieldByMethod
    public static class ReadOnlyNestedHolder {
        @Id
        private String id;
        private final MethodAccessNested nested = new MethodAccessNested();
        private String name;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public MethodAccessNested getNested() {
            return nested;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    @Entity
    @AccessFieldByMethod
    public static class MethodAccessNested {
        private String firstName;
        private final String tag = "t0";

        public String getFirstName() {
            return firstName;
        }

        public void setFirstName(final String firstName) {
            this.firstName = firstName;
        }

        public String getTag() {
            return tag;
        }
    }

    @Entity
    @AccessFieldByMethod
    public static class MethodAccessEntity {
        @Id
        private String id;
        private String name;
        private final String code = "c0";
        private MethodAccessNested nested;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public String getCode() {
            return code;
        }

        public MethodAccessNested getNested() {
            return nested;
        }

        public void setNested(final MethodAccessNested nested) {
            this.nested = nested;
        }
    }

    @ColumnFamily("cf")
    public static class FlagEntity {
        @Id
        private String id;
        private boolean flag;
        private Boolean boxed;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public boolean isFlag() {
            return flag;
        }

        public void setFlag(final boolean flag) {
            this.flag = flag;
        }

        public Boolean getBoxed() {
            return boxed;
        }

        public void setBoxed(final Boolean boxed) {
            this.boxed = boxed;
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
