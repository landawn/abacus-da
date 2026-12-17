package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellComparator;
import org.apache.hadoop.hbase.client.Cursor;
import org.apache.hadoop.hbase.client.Operation;
import org.apache.hadoop.hbase.client.Result;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.JsonXmlCreator;
import com.landawn.abacus.annotation.JsonXmlValue;
import com.landawn.abacus.da.hbase.annotation.ColumnFamily;
import com.landawn.abacus.exception.UncheckedIOException;
import com.landawn.abacus.util.HBaseColumn;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.u.Nullable;

class HBaseWrapperBoundaryTest {

    @Test
    void nestedEmptyWrappersAreSkippedWhenTheValueCodecRejectsAnEmptyCell() {
        final Product row = new Product();
        row.code = Optional.of(Optional.empty());
        row.count = Optional.of(Optional.empty());
        final AnyPut put = AnyPut.create(row);
        assertEquals(1, put.size());
        assertEquals(1, put.get("f", "count").size());

        row.code = Optional.of(Optional.of(ProductCode.parse("ABC")));
        final List<Cell> cells = new ArrayList<>();
        AnyPut.create(row).getFamilyCellMap().values().forEach(cells::addAll);
        cells.sort(CellComparator.getInstance());
        final Product restored = HBaseExecutor.toEntity(Result.create(cells), Product.class);
        assertEquals("ABC", restored.code.orElseThrow().orElseThrow().text);
        assertEquals(row.count, restored.count);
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

    @Test
    void cyclicHoldersAreRejectedBeforeConvertingKeysCellsAndAttributes() {
        final Holder<Object> holder = new Holder<>();
        holder.setValue(Optional.of(Nullable.of(holder)));
        final AnyPut put = AnyPut.of("row");

        assertTimeoutPreemptively(Duration.ofSeconds(10), () -> {
            assertThrows(IllegalArgumentException.class, () -> AnyGet.of(holder));
            assertThrows(IllegalArgumentException.class, () -> AnyDelete.of(holder, 0, 1));
            assertThrows(IllegalArgumentException.class, () -> put.addColumn("f", "q", holder));
            assertThrows(IllegalArgumentException.class, () -> put.setAttribute("key", holder));
            assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.isSkippedValue(holder, null));
        });
        assertEquals(0, put.size());
        assertEquals(Map.of(), put.getAttributesMap());
    }

    @Test
    void deepRowKeysUnwrapWithoutRecursionAndStillRejectOperationsAndEmptyKeys() {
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
    void objectRowKeySliceFactoriesUseOnlyTheSelectedBytes() {
        final byte[] expected = "row".getBytes(StandardCharsets.UTF_8);
        assertArrayEquals(expected, AnyAppend.of("xxrowyy", 2, 3).getRow());
        assertArrayEquals(expected, AnyIncrement.of("xxrowyy", 2, 3).getRow());
        assertFalse(AnyAppend.of("row").equals(AnyAppend.of("another")));
        assertFalse(AnyIncrement.of("row").equals(AnyIncrement.of("another")));
    }

    @Test
    void cursorScanStartsAtTheCursorRowAndRejectsMissingCursor() {
        final Cursor cursor = mock(Cursor.class);
        final byte[] row = { 1, 2, 3 };
        when(cursor.getRow()).thenReturn(row);
        assertArrayEquals(row, AnyScan.createScanFromCursor(cursor).getStartRow());
        assertThrows(IllegalArgumentException.class, () -> AnyScan.createScanFromCursor(null));
    }

    @Test
    void jsonSerializationFailuresKeepTheDriverCauseForBothOverloads() throws Exception {
        final Operation operation = mock(Operation.class);
        final IOException failure = new IOException("serialization failure");
        when(operation.toJSON()).thenThrow(failure);
        when(operation.toJSON(7)).thenThrow(failure);
        final TestOperation wrapper = new TestOperation(operation);
        assertSame(failure, assertThrows(UncheckedIOException.class, wrapper::toJson).getCause());
        assertSame(failure, assertThrows(UncheckedIOException.class, () -> wrapper.toJson(7)).getCause());
    }

    @Test
    void collectionFactoriesRetainExistingPutsAndValidateSelectedBeanProperties() {
        final AnyPut put = AnyPut.of("row").addColumn("family", "name", "Ada");
        assertSame(put, AnyPut.create(List.of(put), NamingPolicy.SNAKE_CASE).getFirst());
        assertSame(put, AnyPut.create(List.of(put), List.of("name")).getFirst());
        assertSame(put, AnyPut.create(List.of(put), List.of("name"), NamingPolicy.SNAKE_CASE).getFirst());
        assertSame(put.val(), AnyPut.toPut(List.of(put), NamingPolicy.SNAKE_CASE).getFirst());
        final HBaseExecutorToValueTest.VersionedEntity entity = new HBaseExecutorToValueTest.VersionedEntity();
        entity.setId(7);
        assertThrows(IllegalArgumentException.class, () -> AnyPut.create(entity, List.of("missing")));
    }

    @Test
    void versionedCollectionsAndMapsRoundTripAtBothBeanLevels() {
        final HBaseExecutorToValueTest.VersionedNested nested = new HBaseExecutorToValueTest.VersionedNested("Ada", HBaseColumn.valueOf("single", 7L),
                List.of(HBaseColumn.valueOf(1.5d, 8L), HBaseColumn.valueOf(2.5d, 6L)), Map.of(9L, HBaseColumn.valueOf("nested", 9L)));
        final HBaseExecutorToValueTest.VersionedEntity entity = new HBaseExecutorToValueTest.VersionedEntity(7L, "plain", HBaseColumn.valueOf("one", 5L),
                List.of(HBaseColumn.valueOf(3.5d, 4L), HBaseColumn.valueOf(4.5d, 2L)), Map.of(3L, HBaseColumn.valueOf("top", 3L)), nested);
        final AnyPut put = AnyPut.create(entity);
        final List<Cell> cells = new ArrayList<>();
        put.val().getFamilyCellMap().values().forEach(cells::addAll);
        cells.sort(CellComparator.getInstance());
        final var restored = HBaseExecutor.toValue(Result.create(cells), HBaseExecutorToValueTest.VersionedEntity.class);
        assertEquals(entity, restored);
        assertEquals(3L, put.get("cf", "byVersion").getFirst().getTimestamp());
        assertEquals(9L, put.get("nf", "byVersion").getFirst().getTimestamp());
    }

    private static final class TestOperation extends AnyOperation<TestOperation> {
        TestOperation(final Operation operation) {
            super(operation);
        }
    }
}
