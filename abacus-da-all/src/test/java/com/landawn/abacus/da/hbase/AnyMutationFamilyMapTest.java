/*
 * Copyright (C) 2026 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.TreeMap;
import java.util.function.BiFunction;
import java.util.function.Consumer;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.shaded.protobuf.ProtobufUtil;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.MutationProto.MutationType;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** Tests the family-map factories, and the family map after a rejected cell. */
class AnyMutationFamilyMapTest {

    private static final byte[] ROW = Bytes.toBytes("row1");
    private static final byte[] CF = Bytes.toBytes("cf");
    private static final byte[] Q = Bytes.toBytes("q");

    private static NavigableMap<byte[], List<Cell>> emptyFamilyMap() {
        return new TreeMap<>(Bytes.BYTES_COMPARATOR);
    }

    @Test
    void familyMapFactoriesCopyTheRowKey() {
        final List<BiFunction<byte[], NavigableMap<byte[], List<Cell>>, AnyMutation<?>>> factories = List.of((row, map) -> AnyPut.of(row, 5L, map),
                (row, map) -> AnyPut.of(Optional.of(row), 5L, map), (row, map) -> AnyDelete.of(row, 5L, map),
                (row, map) -> AnyDelete.of(Optional.of(row), 5L, map), (row, map) -> AnyIncrement.of(row, 5L, map), (row, map) -> AnyAppend.of(row, 5L, map));

        for (final BiFunction<byte[], NavigableMap<byte[], List<Cell>>, AnyMutation<?>> factory : factories) {
            final byte[] row = ROW.clone();
            final AnyMutation<?> mutation = factory.apply(row, emptyFamilyMap());

            row[3] = '2'; // a caller reusing its key buffer

            assertArrayEquals(ROW, mutation.getRow(), mutation.getClass().getSimpleName());
        }
    }

    @Test
    void putFromFamilyMapRetainsTheMapAndStampsNewCells() {
        final NavigableMap<byte[], List<Cell>> familyMap = emptyFamilyMap();
        familyMap.put(CF, new ArrayList<>(List.of(new KeyValue(ROW, CF, Q, 3L, Bytes.toBytes("v")))));

        final AnyPut put = AnyPut.of("row1", 7L, familyMap).addColumn("cf", "q2", "v2");

        assertSame(familyMap, put.getFamilyCellMap());
        assertEquals(7L, put.getTimestamp());
        assertEquals(2, put.size());
        assertTrue(put.has("cf", "q", 3L, "v"));
        assertTrue(put.has("cf", "q2", 7L, "v2"));
    }

    @Test
    void putFromFamilyMapRejectsInvalidArguments() {
        final NavigableMap<byte[], List<Cell>> familyMap = emptyFamilyMap();
        final NavigableMap<byte[], List<Cell>> emptyFamily = emptyFamilyMap();
        emptyFamily.put(new byte[0], new ArrayList<>());

        assertThrows(IllegalArgumentException.class, () -> AnyPut.of("row1", 1L, null));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.of((Object) null, 1L, familyMap));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.of(Optional.empty(), 1L, familyMap));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.of("", 1L, familyMap));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.of(new byte[HConstants.MAX_ROW_LENGTH + 1], 1L, familyMap));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.of("row1", -1L, familyMap));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.of("row1", 1L, emptyFamily));
    }

    @Test
    void putFromNaturallyOrderedFamilyMapFailsOnFirstUse() {
        final List<Consumer<AnyPut>> calls = List.of(put -> put.addColumn("cf", "q", "v"), put -> put.addColumn("cf", "q", 5L, "v"),
                put -> put.addColumn(CF, Q, 5L, Bytes.toBytes("v")), put -> put.has("cf", "q"), put -> put.get("cf", "q"));

        for (int i = 0; i < calls.size(); i++) {
            final AnyPut put = AnyPut.of("row1", 1L, new TreeMap<>());
            final Consumer<AnyPut> call = calls.get(i);

            assertThrows(ClassCastException.class, () -> call.accept(put), "call #" + i);
        }
    }

    // Pins the caution on AnyDelete.of(Object, long, NavigableMap): a family entry without cells is lost in the request.
    @Test
    void deleteWhoseFamilyMapHoldsNoCellIsSentAsAWholeRowDelete() throws Exception {
        final NavigableMap<byte[], List<Cell>> familyMap = emptyFamilyMap();
        familyMap.put(CF, new ArrayList<>());
        final AnyDelete delete = AnyDelete.of("row1", 5L, familyMap);

        assertFalse(delete.isEmpty());

        final Delete received = ProtobufUtil.toDelete(ProtobufUtil.toMutationNoData(MutationType.DELETE, delete.val()), null);
        assertTrue(received.isEmpty());
    }

    // HBase registers the family before it builds the cell. A native family-map Put can hold a row that every cell rejects.
    @Test
    void failedAddColumnLeavesNoEmptyFamily() {
        final List<Consumer<AnyPut>> adders = List.of(put -> put.addColumn("cf", "q", "v"), put -> put.addColumn("cf", "q", 5L, "v"),
                put -> put.addColumn(CF, Q, Bytes.toBytes("v")), put -> put.addColumn(CF, Q, 5L, Bytes.toBytes("v")));

        for (int i = 0; i < adders.size(); i++) {
            final AnyPut put = AnyPut.of(new Put(new byte[HConstants.MAX_ROW_LENGTH + 1], 1L, emptyFamilyMap()));
            final Consumer<AnyPut> adder = adders.get(i);

            assertThrows(IllegalArgumentException.class, () -> adder.accept(put));
            assertTrue(put.isEmpty(), "adder #" + i);
        }
    }

    // Cell.getType() throws UnsupportedOperationException for the Minimum and Maximum key markers.
    @ParameterizedTest
    @EnumSource(value = KeyValue.Type.class, mode = EnumSource.Mode.EXCLUDE, names = "Put")
    void addRejectsEveryCellTypeOtherThanPut(final KeyValue.Type type) {
        final Cell cell = new KeyValue(ROW, CF, Q, 1L, type, Bytes.toBytes(1L));

        assertThrows(IllegalArgumentException.class, () -> AnyPut.of("row1").add(cell));
        assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of("row1").add(cell));
        assertThrows(IllegalArgumentException.class, () -> AnyAppend.of("row1").add(cell));
    }
}
