package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.beans.ConstructorProperties;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.AbstractCollection;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.stream.Collectors;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.RowMutations;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.coprocessor.Batch;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.ArgumentCaptor;

import com.google.common.collect.HashMultiset;
import com.google.common.collect.Multiset;
import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;
import com.google.protobuf.Service;
import com.google.protobuf.StringValue;

import com.landawn.abacus.annotation.AccessFieldByMethod;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.annotation.Type;
import com.landawn.abacus.da.hbase.HBaseTestFixtures.HexLongType;
import com.landawn.abacus.da.hbase.annotation.ColumnFamily;
import com.landawn.abacus.type.AbstractType;
import com.landawn.abacus.type.TypeFactory;
import com.landawn.abacus.util.BiMap;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.ImmutableBiMap;
import com.landawn.abacus.util.ImmutableMap;
import com.landawn.abacus.util.ImmutableSet;
import com.landawn.abacus.util.u;

class HBaseRowKeyIdentityTest {
    private static final BigDecimal EXACT = new BigDecimal("99999999999999999999.99999999");
    private static final BigDecimal SCALED = new BigDecimal("1.00");
    private static final List<Object> SPECIAL_VALUES = List.of(Double.NaN, "NaN", Double.POSITIVE_INFINITY, "Infinity", Double.NEGATIVE_INFINITY, "-Infinity");

    private static final class SinglePassKey extends AbstractCollection<Object> {
        private final Iterator<Object> iterator;

        SinglePassKey(final Object last) {
            iterator = List.<Object> of(1, 2, last).iterator();
        }

        @Override
        public int size() {
            return 3;
        }

        @Override
        public Iterator<Object> iterator() {
            return iterator;
        }
    }

    @Test
    void singlePassKeysAreValidatedAndSerializedTogether() {
        final byte[] expected = Bytes.toBytes("[1, 2, 3]");
        assertArrayEquals(expected, AnyGet.of(new SinglePassKey(3)).getRow());
        assertArrayEquals(expected, AnyPut.of(Optional.of(new SinglePassKey(3))).getRow());
        assertArrayEquals(expected, AnyDelete.of(new SinglePassKey(3)).getRow());
        assertThrows(IllegalArgumentException.class, () -> AnyDelete.of(new SinglePassKey(Optional.of(AnyPut.of("r")))));
    }

    @Test
    void aBatchOfOperationsIsNotARowKey() {
        // of(Object) also accepts a collection meant for a batch call. Its text would address an unrelated row.
        final Delete delete = new Delete(Bytes.toBytes("r"));
        final List<Object> batches = List.of(List.of(AnyPut.of("r")), Set.of(delete), new Object[] { "a", delete }, new Delete[] { delete },
                List.of(Optional.of(delete)), Optional.of(List.of(delete)));
        for (final Object batch : batches) {
            final String message = assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toRowKeyBytes(batch)).getMessage();
            assertTrue(message.contains("as a row key") && message.contains("held by"), message);
        }
        assertThrows(IllegalArgumentException.class, () -> AnyRowMutations.of((Object) List.of(AnyPut.of("r"))));
        assertThrows(IllegalArgumentException.class, () -> AnyDelete.of(List.of(AnyPut.of("r"))));

        assertEquals("[\"a\", 1]", Bytes.toString(HBaseExecutor.toRowKeyBytes(List.of("a", 1))));
        assertEquals("[]", Bytes.toString(HBaseExecutor.toRowKeyBytes(new String[0])));
        assertEquals("[1, 2]", Bytes.toString(HBaseExecutor.toRowKeyBytes(new int[] { 1, 2 })));
    }

    @Test
    void hbaseOperationPassedAsRowKeyIsRejected() {
        final Object anyGet = AnyGet.of("r1");
        final Object anyDelete = AnyDelete.of("r1");
        final Object anyPut = AnyPut.of("r1").addColumn("cf", "q", "v");
        final Object get = new Get(Bytes.toBytes("r1"));

        final List<Executable> rejected = new ArrayList<>();
        for (final Object op : Arrays.asList(anyGet, anyDelete, anyPut, AnyScan.create(), AnyRowMutations.of("r1"), get, new Delete(Bytes.toBytes("r1")),
                new Scan(), new RowMutations(Bytes.toBytes("r1")))) {
            rejected.add(() -> assertTrue(
                    assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toRowKeyBytes(op)).getMessage().contains(op.getClass().getSimpleName()),
                    op.getClass().getName()));
        }

        rejected.add(() -> assertThrows(IllegalArgumentException.class, () -> AnyGet.of(anyGet)));
        rejected.add(() -> assertThrows(IllegalArgumentException.class, () -> AnyDelete.of(anyDelete)));
        rejected.add(() -> assertThrows(IllegalArgumentException.class, () -> AnyPut.of(anyPut)));
        rejected.add(() -> assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of(get)));
        rejected.add(() -> assertThrows(IllegalArgumentException.class, () -> AnyAppend.of(anyGet)));
        rejected.add(() -> assertThrows(IllegalArgumentException.class, () -> AnyScan.create().withStartRow(anyGet)));
        rejected.add(() -> assertThrows(IllegalArgumentException.class, () -> AnyScan.create().withStopRow(get)));
        rejected.add(() -> assertThrows(IllegalArgumentException.class, () -> AnyScan.create().setRowPrefixFilter(anyPut)));
        rejected.add(() -> assertEquals("r1", Bytes.toString(HBaseExecutor.toRowKeyBytes("r1"))));
        rejected.add(() -> assertEquals("12", Bytes.toString(HBaseExecutor.toRowKeyBytes(12))));
        assertAll(rejected);
    }

    @Test
    void everyObjectRowKeyEntryPointRejectsAnOperation() throws Exception {
        final Connection conn = mock(Connection.class);
        final Table table = mock(Table.class);
        when(conn.getTable(any(TableName.class))).thenReturn(table);

        final HBaseExecutor executor = new HBaseExecutor(conn);
        final HBaseExecutor.HBaseMapper<TextRow, Object> mapper = executor.mapper(TextRow.class, "t", null);
        final Object op = AnyGet.of("r1");
        final Object get = new Get(Bytes.toBytes("r1"));
        final byte[] cf = Bytes.toBytes("cf");
        final Durability durability = Durability.SYNC_WAL;
        final Batch.Call<Service, Object> call = s -> null;
        final Batch.Callback<Object> callback = (region, row, value) -> {
        };
        final Batch.Callback<Message> messageCallback = (region, row, value) -> {
        };
        final Descriptors.MethodDescriptor method = mock(Descriptors.MethodDescriptor.class);
        final Message request = StringValue.of("req");
        final Message prototype = StringValue.of("resp");

        final List<Executable> entryPoints = Arrays.asList(() -> executor.exists("t", op), () -> executor.get("t", op),
                () -> executor.get("t", get, TextRow.class), () -> executor.delete("t", get), () -> executor.incrementColumnValue("t", op, "cf", "q", 1L),
                () -> executor.incrementColumnValue("t", get, "cf", "q", 1L, durability), () -> executor.incrementColumnValue("t", op, cf, cf, 1L),
                () -> executor.incrementColumnValue("t", get, cf, cf, 1L, durability), () -> executor.coprocessorService("t", op),
                () -> executor.coprocessorService("t", Service.class, op, "z", call),
                () -> executor.coprocessorService("t", Service.class, "a", get, call, callback),
                () -> executor.batchCoprocessorService("t", method, request, op, "z", prototype),
                () -> executor.batchCoprocessorService("t", method, request, "a", get, prototype, messageCallback), () -> mapper.exists(op),
                () -> mapper.exists(Arrays.asList("r0", get)), () -> mapper.get(op), () -> mapper.get(Arrays.asList("r0", get)),
                () -> mapper.deleteByRowKey(op), () -> mapper.deleteByRowKey(Arrays.asList("r0", get)), () -> mapper.incrementColumnValue(op, "cf", "q", 1L),
                () -> mapper.incrementColumnValue(get, "cf", "q", 1L, durability), () -> mapper.incrementColumnValue(op, cf, cf, 1L),
                () -> mapper.incrementColumnValue(get, cf, cf, 1L, durability), () -> mapper.coprocessorService(op),
                () -> mapper.coprocessorService(Service.class, op, "z", call), () -> mapper.coprocessorService(Service.class, "a", get, call, callback),
                () -> mapper.batchCoprocessorService(method, request, op, "z", prototype),
                () -> mapper.batchCoprocessorService(method, request, "a", get, prototype, messageCallback));

        final byte[] raw = Bytes.toBytes("r1");
        final List<Executable> checks = new ArrayList<>();
        for (int i = 0; i < entryPoints.size(); i++) {
            final Executable entryPoint = entryPoints.get(i);
            final String name = "entry point #" + i;
            checks.add(() -> assertTrue(assertThrows(IllegalArgumentException.class, entryPoint, name).getMessage().contains("as a row key"), name));
        }
        checks.add(() -> assertSame(raw, HBaseExecutor.toRowKeyBytes(raw)));
        checks.add(() -> assertEquals("r1", Bytes.toString(HBaseExecutor.toRowKeyBytes(ByteBuffer.wrap(raw)))));
        checks.add(() -> assertEquals("r1", Bytes.toString(HBaseExecutor.toRowKeyBytes(u.Optional.of("r1")))));
        checks.add(() -> assertEquals("7", Bytes.toString(HBaseExecutor.toRowKeyBytes(7L))));
        checks.add(() -> assertNull(HBaseExecutor.toRowKeyBytes(null)));
        checks.add(() -> assertNull(HBaseExecutor.toRowKeyBytes(Optional.empty())));
        assertAll(checks);
    }

    @Test
    void presentValueWrapperHoldingOperationIsRejectedAsRowKey() {
        final Object get = new Get(Bytes.toBytes("r1"));
        final Object put = new Put(Bytes.toBytes("r1"));
        final List<Object> wrapped = Arrays.asList(Optional.of(AnyGet.of("r1")), Optional.of(get), u.Optional.of(AnyPut.of("r1")), u.Nullable.of(put),
                Holder.of(AnyDelete.of("r1")), Optional.of(u.Optional.of(AnyScan.create())), u.Nullable.of(Holder.of(new RowMutations(Bytes.toBytes("r1")))));

        final List<Executable> checks = new ArrayList<>();
        for (final Object key : wrapped) {
            checks.add(() -> {
                final String message = assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toRowKeyBytes(key), key.toString()).getMessage();
                assertTrue(message.contains("as a row key") && message.contains(key.getClass().getSimpleName()), message);
            });
        }
        checks.add(() -> assertThrows(IllegalArgumentException.class, () -> AnyGet.of(Optional.of(AnyGet.of("r1")))));
        checks.add(() -> assertThrows(IllegalArgumentException.class, () -> AnyPut.of(u.Nullable.of(put))));
        checks.add(() -> assertThrows(IllegalArgumentException.class, () -> AnyDelete.of(Holder.of(AnyDelete.of("r1")))));
        checks.add(() -> assertThrows(IllegalArgumentException.class, () -> AnyScan.create().withStartRow(u.Optional.of(get))));
        checks.add(() -> assertEquals("r1", Bytes.toString(HBaseExecutor.toRowKeyBytes(Optional.of("r1")))));
        checks.add(() -> assertEquals("r1", Bytes.toString(HBaseExecutor.toRowKeyBytes(u.Nullable.of("r1")))));
        checks.add(() -> assertEquals("r1", Bytes.toString(HBaseExecutor.toRowKeyBytes(Holder.of(Optional.of("r1"))))));
        checks.add(() -> assertEquals("7", Bytes.toString(HBaseExecutor.toRowKeyBytes(u.Optional.of(7L)))));
        checks.add(() -> assertEquals("r1", Bytes.toString(AnyGet.of(Optional.of("r1")).val().getRow())));
        checks.add(() -> assertNull(HBaseExecutor.toRowKeyBytes(u.Nullable.of((Object) null))));
        checks.add(() -> assertNull(HBaseExecutor.toRowKeyBytes(Holder.of(null))));
        checks.add(() -> assertNull(HBaseExecutor.toRowKeyBytes(u.Optional.empty())));
        assertAll(checks);
    }

    @Test
    void wrappedByteArrayRowKeyIsCallersArray() {
        final byte[] key = Bytes.toBytes("row1");
        assertSame(key, AnyPut.of(Optional.of(key), true).getRow());
        assertSame(key, AnyPut.of(Holder.of(u.Nullable.of(key)), 5L, true).getRow());
        assertSame(key, AnyGet.of(Optional.of(key)).getRow());
    }

    @Test
    void aParameterizedSetterKeepsEveryDigitOfAListKey() {
        final NumberListRow input = new NumberListRow();
        input.setId(List.of(EXACT, SCALED, 7));

        final AnyPut put = AnyPut.create(input);
        final NumberListRow read = HBaseExecutor.toEntity(result(put), NumberListRow.class);
        assertEquals(input.getId(), read.getId());
        assertArrayEquals(put.getRow(), AnyPut.create(read).getRow());
    }

    @Test
    void scanAndMapperDeleteUseTheSamePhysicalRowEvenWithTypedMapKeys() throws IOException {
        final NumberMapRow input = new NumberMapRow();
        final Map<Long, Number> id = new LinkedHashMap<>();
        id.put(7L, EXACT);
        id.put(3L, SCALED);
        input.setId(id);
        final AnyPut put = AnyPut.create(input);
        final ResultScanner scanner = mock(ResultScanner.class);
        when(scanner.next()).thenReturn(result(put)).thenReturn(null);

        final NumberMapRow read = HBaseExecutor.toList(scanner, NumberMapRow.class).getFirst();
        verify(scanner).close();
        assertEquals(List.of(7L, 3L), List.copyOf(read.getId().keySet()));
        assertEquals(id, read.getId());
        assertArrayEquals(put.getRow(), AnyPut.create(read).getRow());

        final Connection connection = mock(Connection.class);
        final Table table = mock(Table.class);
        when(connection.getAdmin()).thenReturn(mock(Admin.class));
        when(connection.getTable(any(TableName.class))).thenReturn(table);
        try (HBaseExecutor executor = new HBaseExecutor(connection)) {
            executor.mapper(NumberMapRow.class, "rows", null).delete(read);
        }
        final ArgumentCaptor<Delete> delete = ArgumentCaptor.forClass(Delete.class);
        verify(table).delete(delete.capture());
        assertArrayEquals(put.getRow(), delete.getValue().getRow());
    }

    @Test
    void inheritedKeysPreserveOrderAndScaleInsideWrappersAndBeans() {
        final SetRow set = new SetRow();
        set.setId(new LinkedHashSet<>(List.of(7L, 3L)));
        assertEquals(List.of(7L, 3L), List.copyOf(roundTrip(set, SetRow.class).getId()));

        final WrappedRow wrapped = new WrappedRow();
        wrapped.setId(Optional.of(List.of(EXACT, SCALED)));
        assertEquals(wrapped.getId(), roundTrip(wrapped, WrappedRow.class).getId());

        final BeanRow bean = new BeanRow();
        bean.setId(new Composite("A", SCALED));
        assertEquals(bean.getId(), roundTrip(bean, BeanRow.class).getId());
    }

    @Test
    void immutableMapKeysRetainTheBackingMapsEncounterOrder() {
        final Map<String, Integer> entries = new LinkedHashMap<>();
        entries.put("z", 1);
        entries.put("a", 2);
        entries.put("q", 3);
        final ImmutableMapRow input = new ImmutableMapRow();
        input.setId(ImmutableMap.wrap(entries));

        final ImmutableMapRow read = roundTrip(input, ImmutableMapRow.class);
        // Map equality alone would miss a different serialization and hence a different physical row.
        assertEquals(List.of("z", "a", "q"), List.copyOf(read.getId().keySet()));
        assertEquals(entries, read.getId());
    }

    @Test
    void bidirectionalKeysKeepTheirPhysicalOrderAndValueScale() {
        final var key = new BiMap<String, Number>(LinkedHashMap.class, LinkedHashMap.class);
        key.put("z", 1.0d);
        key.put("a", SCALED);
        key.put("q", 3);
        final var ordinary = new BiMapRow();
        ordinary.setId(key);
        final var immutable = new ImmutableBiMapRow();
        immutable.setId(ImmutableBiMap.wrap(key));
        final var nested = new NestedBiMapRow();
        nested.setId(List.of(Optional.of(key)));
        // The forward iteration order determines row bytes. Both decimal values must
        // also remain independently addressable through the inverse map.
        for (final var decoded : List.of(roundTrip(ordinary, BiMapRow.class).getId(), roundTrip(immutable, ImmutableBiMapRow.class).getId(),
                roundTrip(nested, NestedBiMapRow.class).getId().getFirst().orElseThrow())) {
            assertEquals(List.of("z", "a", "q"), List.copyOf(decoded.keySet()));
            assertEquals(List.of(1.0d, SCALED, 3), List.copyOf(decoded.values()));
        }
    }

    @Test
    void untypedCellValuesPreserveBareNonfiniteNumbersNextToQuotedText() {
        final DynamicCells input = new DynamicCells();
        input.setId("values");
        input.boxes = SPECIAL_VALUES.stream().map(Box::new).toList();
        input.data = Map.of(1, Double.NaN, 2, "NaN", 3, Double.NEGATIVE_INFINITY, 4, "-Infinity");
        input.values = SPECIAL_VALUES;
        input.wrapped = SPECIAL_VALUES.stream().map(Optional::of).toList();
        final AnyPut put = AnyPut.create(input);
        final DynamicCells read = HBaseExecutor.toEntity(Result.create(put.getFamilyCellMap().get(Bytes.toBytes("f"))), DynamicCells.class);
        assertAll(() -> assertEquals(input.boxes, read.boxes), () -> assertEquals(input.data, read.data), () -> assertEquals(input.values, read.values),
                () -> assertEquals(input.wrapped, read.wrapped));
    }

    public static class BiMapRow extends Keyed<BiMap<String, Number>> {
    }

    public static class ImmutableBiMapRow extends Keyed<ImmutableBiMap<String, Number>> {
    }

    public static class NestedBiMapRow extends Keyed<List<Optional<BiMap<String, Number>>>> {
    }

    @Test
    void immutableSetKeysRetainTheBackingSetsEncounterOrder() {
        final List<Integer> order = List.of(15, 11, 2, 4);
        final ImmutableSetRow input = new ImmutableSetRow();
        input.setId(ImmutableSet.wrap(new LinkedHashSet<>(order)));

        final ImmutableSetRow read = roundTrip(input, ImmutableSetRow.class);
        assertEquals(order, List.copyOf(read.getId()));
    }

    @Test
    void untypedSetKeysKeepNonFiniteNumbersDistinctFromTheirText() {
        final UntypedSetRow input = new UntypedSetRow();
        input.setId(new LinkedHashSet<>(SPECIAL_VALUES));

        final UntypedSetRow read = roundTrip(input, UntypedSetRow.class);
        assertEquals(SPECIAL_VALUES, List.copyOf(read.getId()));
    }

    @Test
    void untypedSetCellsKeepNonFiniteNumbersDistinctFromTheirText() {
        final UntypedSetCell input = new UntypedSetCell();
        input.setId("row");
        input.values = new LinkedHashSet<>(SPECIAL_VALUES);
        final AnyPut put = AnyPut.create(input);

        final UntypedSetCell read = HBaseExecutor.toEntity(Result.create(put.get("f", "values")), UntypedSetCell.class);
        assertEquals(input.values, read.values);
    }

    @Test
    void dynamicallyTypedCellsKeepTheKeysOfNestedMapsDistinct() {
        final Map<Object, Integer> entries = new LinkedHashMap<>();
        entries.put(List.of(SCALED), 2);
        entries.put(List.of(new BigDecimal("1.000")), 3);
        entries.put("[1.00]", 4);
        final DynamicCells input = new DynamicCells();
        input.setId("row");
        input.boxes = List.of(new Box<>(entries));
        input.data = Map.of(7, entries);
        input.values = List.of(entries);
        input.wrapped = List.of(Optional.of(entries));

        final AnyPut put = AnyPut.create(input);
        final DynamicCells read = HBaseExecutor.toEntity(Result.create(put.getFamilyCellMap().get(Bytes.toBytes("f"))), DynamicCells.class);
        assertAll(() -> assertEquals(input.boxes, read.boxes), () -> assertEquals(input.data, read.data), () -> assertEquals(input.values, read.values),
                () -> assertEquals(input.wrapped, read.wrapped));
    }

    @Test
    void distinctNumberKeysWithTheSameDoubleValueRemainDistinct() {
        final MultipleScales input = new MultipleScales();
        final Map<Number, String> key = new LinkedHashMap<>();
        key.put(1.0, "double");
        key.put(SCALED, "decimal");
        input.setId(key);

        final MultipleScales read = roundTrip(input, MultipleScales.class);
        assertEquals(List.of("double", "decimal"), List.copyOf(read.getId().values()));
        assertInstanceOf(BigDecimal.class, List.copyOf(read.getId().keySet()).getLast());
    }

    @Test
    void structuredMapKeysRemainWritableToTheSameRow() {
        final SequenceMap sequence = new SequenceMap();
        sequence.setId(Map.of(List.of(EXACT, SCALED), "sequence"));
        assertEquals(sequence.getId(), roundTrip(sequence, SequenceMap.class).getId());

        final WrappedMap wrapped = new WrappedMap();
        wrapped.setId(Map.of(Optional.of(new Composite("A", EXACT)), "record"));
        assertEquals(wrapped.getId(), roundTrip(wrapped, WrappedMap.class).getId());
    }

    @Test
    void iterableKeysRemainWritableToTheSameRow() {
        final IterableRow iterable = new IterableRow();
        iterable.setId(List.of(EXACT, SCALED));
        assertEquals(iterable.getId(), roundTrip(iterable, IterableRow.class).getId());
    }

    @Test
    void aKeyThatWouldChangeOnWriteIsRejectedBeforeTheRowIsReturned() {
        assertThrows(IllegalArgumentException.class, () -> read("0012", LongRow.class));
        assertThrows(IllegalArgumentException.class, () -> read("[1,2]", NumberListRow.class));
        assertThrows(IllegalArgumentException.class, () -> read("{\"01\": 5}", NumberMapRow.class));
        assertThrows(IllegalArgumentException.class, () -> read("{\"sortKey\": \"A\", \"count\": 1}", BeanRow.class));
        assertThrows(IllegalArgumentException.class, () -> read("0F3AD276-7D1E-4763-B152-38E763287ACA", UuidRow.class));

        assertEquals("0012", read("0012", TextRow.class).getId());
        assertEquals(12L, read("12", LongRow.class).getId());
        final UUID key = UUID.fromString("0f3ad276-7d1e-4763-b152-38e763287aca");
        assertEquals(key, read(key.toString(), UuidRow.class).getId());
    }

    @Test
    void malformedUtf8CannotQuietlyTurnIntoAReplacementCharacterKey() {
        final byte[] bytes = { (byte) 0xc3, 0x28 };
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toEntity(result(bytes), TextRow.class));
        assertArrayEquals(bytes, HBaseExecutor.toEntity(result(bytes), BinaryRow.class).getId());
        assertEquals("\ufffd(", read("\ufffd(", TextRow.class).getId());
    }

    @Test
    void constructorBackedRowsReceiveTheKeyAsAConstructorArgument() {
        final ConstructorRow input = new ConstructorRow(List.of(EXACT, SCALED), "marker");
        final ConstructorRow read = roundTrip(input, ConstructorRow.class);
        assertEquals(input.getId(), read.getId());
        assertEquals(input.getMarker(), read.getMarker());
    }

    @Test
    void aSetterOnTheFinishedBeanDoesNotMakeAMissingBuilderKeyWritable() {
        final IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> read("row", MissingBuilderKey.class));
        assertTrue(error.getMessage().contains("No writable row key property 'id'"));
    }

    @Test
    void aSetterCannotRedirectTheRowOrDiscardItsKey() {
        assertThrows(IllegalArgumentException.class, () -> read(" padded ", TrimmedRow.class));
        assertThrows(IllegalArgumentException.class, () -> read("{\"7\": 2, \"3\": 1}", SortedKeyRow.class));
        assertThrows(IllegalArgumentException.class, () -> read("clear", ClearedRow.class));

        assertEquals("plain", read("plain", TrimmedRow.class).getId());
        // Synthetic results can still have an empty key, which HBase itself would never store.
        assertEquals("", read("", TrimmedRow.class).getId());
    }

    @Test
    void theCompletedRowIsCheckedAfterItsOtherSettersWithoutReadingNonKeyGetters() {
        assertEquals("stable", read("stable", LateChange.class).getId());
        assertThrows(IllegalArgumentException.class, () -> read("alter", LateChange.class));
    }

    @Test
    @SuppressWarnings("deprecation")
    void theConstructorAndBuilderMustReturnThePhysicalKeyUsedByTheActualClass() {
        assertThrows(IllegalArgumentException.class, () -> read(" padded ", TrimmedConstructor.class));
        assertThrows(IllegalArgumentException.class, () -> read(" padded ", Built.class));
        assertEquals("plain", read("plain", Built.class).getId());

        // The declared type's getter would still return "subclass". AnyPut reads the
        // subclass's registered property instead, whose value here would be "present".
        HBaseExecutor.registerRowKeyProperty(AlternateKey.class, "alternate");
        assertThrows(IllegalArgumentException.class, () -> read("subclass", Built.class));
    }

    @Test
    void mutatingTheDecodedBinaryKeyInPlaceCannotBypassTheCheck() {
        final byte[] key = { 1, 2, 3 };
        final Result row = result(key);
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toEntity(row, MutatedArray.class));
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toEntity(row, AdvancedBuffer.class));
        assertArrayEquals(key, HBaseExecutor.toEntity(row, BinaryRow.class).getId());
    }

    @Test
    void readPutAndBothDeletesUseTheKeyGetterEvenWhenTheFieldAndColumnAliasDiffer() throws IOException {
        assertThrows(IllegalArgumentException.class, () -> read("abc", AliasedRow.class));
        final byte[] key = Bytes.toBytes("ABC");
        final Result row = Result.create(new Cell[] { new KeyValue(key, Bytes.toBytes("f"), Bytes.toBytes("id"), Bytes.toBytes("cell")) });
        final AliasedRow read = HBaseExecutor.toEntity(row, AliasedRow.class);
        assertEquals("abc", read.id);
        assertEquals("cell", read.alias);
        assertArrayEquals(key, AnyPut.create(read).getRow());

        final Connection connection = mock(Connection.class);
        final Table table = mock(Table.class);
        when(connection.getAdmin()).thenReturn(mock(Admin.class));
        when(connection.getTable(any(TableName.class))).thenReturn(table);
        try (HBaseExecutor executor = new HBaseExecutor(connection)) {
            final HBaseExecutor.HBaseMapper<AliasedRow, String> mapper = executor.mapper(AliasedRow.class, "rows", null);
            mapper.delete(read);
            mapper.delete(List.of(read));
        }
        final ArgumentCaptor<Delete> single = ArgumentCaptor.forClass(Delete.class);
        final ArgumentCaptor<List<Delete>> batch = ArgumentCaptor.captor();
        verify(table).delete(single.capture());
        verify(table).delete(batch.capture());
        assertArrayEquals(key, single.getValue().getRow());
        assertArrayEquals(key, batch.getValue().getFirst().getRow());
    }

    @Test
    @SuppressWarnings("deprecation")
    void rowKeyRegistrationRejectsMissingGetterMissingSetterAndSkippedRecordProperty() {
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.registerRowKeyProperty(GetterOnlyRowKey.class, "id"));
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.registerRowKeyProperty(SetterOnlyRowKey.class, "id"));
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.registerRowKeyProperty(RecordWithExtraRowKey.class, "id"));
    }

    @Test
    void builderReturningNullFailsRowKeyVerification() {
        assertThrows(IllegalArgumentException.class, () -> read("row", NullReturningBuilt.class));
    }

    @Test
    void primitiveBuilderSetterWithBoxedGetterUsesSetterParameterTypeToDecodeRowKey() {
        final PrimitiveBuilderSetterRowKey read = read("42", PrimitiveBuilderSetterRowKey.class);
        assertEquals(Long.valueOf(42L), read.getId());
        assertEquals("present", read.getMarker());
    }

    @Test
    void multisetCollectionRowKeyValidatesElementsAndKeepsMultisetCodec() {
        final Multiset<Object> valid = HashMultiset.create(List.of("a", "a", "b"));
        final byte[] encoded = HBaseExecutor.toRowKeyBytes(valid);
        assertTrue(encoded.length > 0);
        assertTrue(Bytes.toString(encoded).contains("\"a\": 2") || Bytes.toString(encoded).contains("\"a\":2"));

        final Multiset<Object> invalid = HashMultiset.create(List.of(AnyGet.of("r")));
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toRowKeyBytes(invalid));
    }

    @Test
    void rowKeyOfAPropertyWithItsOwnCodecIsThePlainValue() {
        final CodecKeyRow row = new CodecKeyRow();
        row.setId(255L);
        assertArrayEquals(AnyGet.of(255L).val().getRow(), AnyPut.create(row).getRow());
        assertEquals(255L, roundTrip(row, CodecKeyRow.class).getId());

        final CodecListKeyRow listRow = new CodecListKeyRow();
        listRow.setId(List.of(255L, 16L));
        assertArrayEquals(AnyGet.of(List.of(255L, 16L)).val().getRow(), AnyPut.create(listRow).getRow());
        assertEquals(List.of(255L, 16L), roundTrip(listRow, CodecListKeyRow.class).getId());
    }

    @Test
    void rowKeyOfAContainerWithACodecKeepsTheDeclaredElementTypes() {
        TypeFactory.registerType(new HexListType(NESTED_CODEC));

        final WrappedCodecKeyRow wrapped = new WrappedCodecKeyRow();
        wrapped.setId(Optional.of(List.of(255L, 16L)));
        assertArrayEquals(Bytes.toBytes("[255, 16]"), AnyPut.create(wrapped).getRow());
        assertEquals(wrapped.getId(), roundTrip(wrapped, WrappedCodecKeyRow.class).getId());

        final MappedCodecKeyRow mapped = new MappedCodecKeyRow();
        mapped.setId(Map.of("a", List.of(255L)));
        assertArrayEquals(Bytes.toBytes("{\"a\": [255]}"), AnyPut.create(mapped).getRow());
        assertEquals(mapped.getId(), roundTrip(mapped, MappedCodecKeyRow.class).getId());

        final CodecCollectionKeyRow collection = new CodecCollectionKeyRow();
        collection.setId(List.of(255L));
        assertArrayEquals(Bytes.toBytes("[255]"), AnyPut.create(collection).getRow());
        assertEquals(collection.getId(), roundTrip(collection, CodecCollectionKeyRow.class).getId());
    }

    @Test
    void rowKeyOfAnUntypedJsonValueIsReadAsAMap() {
        final JsonKeyRow row = new JsonKeyRow();
        row.setId(Map.of("a", 1));
        assertArrayEquals(Bytes.toBytes("{\"a\": 1}"), AnyPut.create(row).getRow());
        assertEquals(row.getId(), roundTrip(row, JsonKeyRow.class).getId());
    }

    @Test
    void rowKeyOfAClassThatOnlyItsCodecCanCreateIsReadWithThatCodec() {
        final CodecOnlyKeyRow row = new CodecOnlyKeyRow();
        row.setId(new Token(new StringBuilder("abc")));
        assertArrayEquals(Bytes.toBytes("abc"), AnyPut.create(row).getRow());
        assertEquals("abc", roundTrip(row, CodecOnlyKeyRow.class).getId().toString());
    }

    private static <T> T roundTrip(final T input, final Class<T> type) {
        final AnyPut put = AnyPut.create(input);
        final T read = HBaseExecutor.toEntity(result(put), type);
        assertArrayEquals(put.getRow(), AnyPut.create(read).getRow());
        return read;
    }

    private static <T> T read(final String key, final Class<T> type) {
        return HBaseExecutor.toEntity(result(Bytes.toBytes(key)), type);
    }

    private static Result result(final byte[] key) {
        return Result.create(new Cell[] { new KeyValue(key, Bytes.toBytes("f"), Bytes.toBytes("marker"), Bytes.toBytes("present")) });
    }

    private static Result result(final AnyPut put) {
        return Result.create(put.get("f", "marker"));
    }

    @ColumnFamily("f")
    public static class ConstructorRow {
        @Id
        private List<Number> id;
        private final String marker;

        @ConstructorProperties({ "id", "marker" })
        public ConstructorRow(final List<Number> id, final String marker) {
            this.id = id;
            this.marker = marker;
        }

        public List<Number> getId() {
            return id;
        }

        public void setId(final List<Number> id) {
            this.id = id;
        }

        public String getMarker() {
            return marker;
        }
    }

    @ColumnFamily("f")
    public static class MissingBuilderKey {
        @Id
        private String id;
        private final String marker;

        private MissingBuilderKey(final String marker) {
            this.marker = marker;
        }

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getMarker() {
            return marker;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static class Builder {
            private String marker;

            public Builder marker(final String marker) {
                this.marker = marker;
                return this;
            }

            public MissingBuilderKey build() {
                return new MissingBuilderKey(marker);
            }
        }
    }

    public static class Marked {
        @ColumnFamily("f")
        public String marker = "present";
    }

    private static final String NESTED_CODEC = "HBaseRowKeyIdentityTestHexList";

    public static class CodecKeyRow extends Marked {
        @Id
        @Type(clazz = HexLongType.class)
        private Long id;

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }
    }

    public static class CodecListKeyRow extends Marked {
        @Id
        @Type(clazz = HexListType.class)
        private List<Long> id;

        public List<Long> getId() {
            return id;
        }

        public void setId(final List<Long> id) {
            this.id = id;
        }
    }

    public static class CodecCollectionKeyRow extends Marked {
        @Id
        @Type(clazz = HexListType.class)
        private Collection<Long> id;

        public Collection<Long> getId() {
            return id;
        }

        public void setId(final Collection<Long> id) {
            this.id = id;
        }
    }

    public static class WrappedCodecKeyRow extends Marked {
        @Id
        @Type(name = "java.util.Optional<" + NESTED_CODEC + ">")
        private Optional<List<Long>> id;

        public Optional<List<Long>> getId() {
            return id;
        }

        public void setId(final Optional<List<Long>> id) {
            this.id = id;
        }
    }

    public static class MappedCodecKeyRow extends Marked {
        @Id
        @Type(name = "Map<String, " + NESTED_CODEC + ">")
        private Map<String, List<Long>> id;

        public Map<String, List<Long>> getId() {
            return id;
        }

        public void setId(final Map<String, List<Long>> id) {
            this.id = id;
        }
    }

    public static class JsonKeyRow extends Marked {
        @Id
        @Type(name = "JSON<Object>")
        private Object id;

        public Object getId() {
            return id;
        }

        public void setId(final Object id) {
            this.id = id;
        }
    }

    public static class CodecOnlyKeyRow extends Marked {
        @Id
        @Type(clazz = TokenType.class)
        private Token id;

        public Token getId() {
            return id;
        }

        public void setId(final Token id) {
            this.id = id;
        }
    }

    /** Has no constructor or factory that a default codec could use. */
    public static class Token {
        private final String text;

        public Token(final StringBuilder text) {
            this.text = text.toString();
        }

        @Override
        public String toString() {
            return text;
        }
    }

    public static class TokenType extends AbstractType<Token> {
        public TokenType() {
            super("HBaseTestToken");
        }

        @Override
        public Class<Token> javaType() {
            return Token.class;
        }

        @Override
        public String stringOf(final Token value) {
            return value == null ? null : value.toString();
        }

        @Override
        public Token valueOf(final String text) {
            return text == null ? null : new Token(new StringBuilder(text));
        }
    }

    public static class HexListType extends AbstractType<List<Long>> {
        public HexListType() {
            this("HBaseTestHexList");
        }

        HexListType(final String name) {
            super(name);
        }

        @Override
        @SuppressWarnings({ "unchecked", "rawtypes" })
        public Class<List<Long>> javaType() {
            return (Class) List.class;
        }

        @Override
        public String stringOf(final List<Long> value) {
            return value == null ? null : value.stream().map(Long::toHexString).collect(Collectors.joining(","));
        }

        @Override
        public List<Long> valueOf(final String text) {
            return text == null ? null : Arrays.stream(text.split(",")).map(hex -> Long.valueOf(hex, 16)).toList();
        }
    }

    public static class NumberListRow extends Marked {
        @Id
        private List<Number> id;

        public List<Number> getId() {
            return id;
        }

        public void setId(final List<Number> id) {
            this.id = id;
        }
    }

    public static class NumberMapRow extends Marked {
        @Id
        private Map<Long, Number> id;

        public Map<Long, Number> getId() {
            return id;
        }

        public void setId(final Map<Long, Number> id) {
            this.id = id;
        }
    }

    public static class Keyed<K> extends Marked {
        @Id
        private K id;

        public K getId() {
            return id;
        }

        public void setId(final K id) {
            this.id = id;
        }
    }

    public record Composite(@JsonXmlField(name = "sort_key") String sortKey, Number count) {
    }

    public static class SetRow extends Keyed<Set<Long>> {
    }

    public static class ImmutableMapRow extends Keyed<ImmutableMap<String, Integer>> {
    }

    public static class ImmutableSetRow extends Keyed<ImmutableSet<Integer>> {
    }

    public static class UntypedSetRow extends Keyed<Set<Object>> {
    }

    public static class UntypedSetCell extends TextRow {
        @ColumnFamily("f")
        public Set<Object> values;
    }

    public record Box<T>(T value) {
    }

    public static class DynamicCells extends TextRow {
        @ColumnFamily("f")
        public List<Box<Object>> boxes;
        @ColumnFamily("f")
        public Map<Integer, Object> data;
        @ColumnFamily("f")
        public List<Object> values;
        @ColumnFamily("f")
        public List<Optional<Object>> wrapped;
    }

    public static class WrappedRow extends Keyed<Optional<List<Number>>> {
    }

    public static class BeanRow extends Keyed<Composite> {
    }

    public static class MultipleScales extends Keyed<Map<Number, String>> {
    }

    public static class SequenceMap extends Keyed<Map<List<Number>, String>> {
    }

    public static class WrappedMap extends Keyed<Map<Optional<Composite>, String>> {
    }

    public static class IterableRow extends Keyed<Iterable<Number>> {
    }

    public static class LongRow extends Keyed<Long> {
    }

    public static class UuidRow extends Keyed<UUID> {
    }

    public static class TextRow extends Keyed<String> {
    }

    public static class BinaryRow extends Keyed<byte[]> {
    }

    public static class TrimmedRow extends TextRow {
        @Override
        public void setId(final String id) {
            super.setId(id.strip());
        }
    }

    public static class SortedKeyRow extends NumberMapRow {
        @Override
        public void setId(final Map<Long, Number> id) {
            super.setId(new TreeMap<>(id));
        }
    }

    public static class ClearedRow extends Keyed<Optional<String>> {
        @Override
        public void setId(final Optional<String> id) {
            super.setId(Optional.empty());
        }
    }

    public static class MutatedArray extends BinaryRow {
        @Override
        public void setId(final byte[] id) {
            id[0]++;
            super.setId(id);
        }
    }

    public static class AdvancedBuffer extends Keyed<Optional<ByteBuffer>> {
        @Override
        public void setId(final Optional<ByteBuffer> id) {
            id.orElseThrow().get();
            super.setId(id);
        }
    }

    @AccessFieldByMethod
    @ColumnFamily("f")
    public static class LateChange {
        @Id
        private String id;
        private String marker;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getMarker() {
            throw new AssertionError("Key validation must not read unrelated getters");
        }

        public void setMarker(final String marker) {
            this.marker = marker;
            if ("alter".equals(id)) {
                id = marker;
            }
        }
    }

    @ColumnFamily("f")
    public static class AliasedRow {
        @Id
        @Column(name = "alias")
        private String id;
        @Column(name = "id")
        public String alias;

        public String getId() {
            return id.toUpperCase(Locale.ROOT);
        }

        public void setId(final String id) {
            this.id = id.toLowerCase(Locale.ROOT);
        }
    }

    @ColumnFamily("f")
    public static class TrimmedConstructor {
        @Id
        private String id;
        private final String marker;

        @ConstructorProperties({ "id", "marker" })
        public TrimmedConstructor(final String id, final String marker) {
            this.id = id.strip();
            this.marker = marker;
        }

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getMarker() {
            return marker;
        }
    }

    @ColumnFamily("f")
    public static class Built extends TrimmedConstructor {
        private Built(final String id, final String marker) {
            super(id, marker);
        }

        public static Builder builder() {
            return new Builder();
        }

        public static class Builder {
            private String id;
            private String marker;

            public Builder id(final String id) {
                this.id = id;
                return this;
            }

            public Builder marker(final String marker) {
                this.marker = marker;
                return this;
            }

            public Built build() {
                return "subclass".equals(id) ? new AlternateKey(id, marker) : new Built(id, marker);
            }
        }
    }

    public static class AlternateKey extends Built {
        private String alternate;

        public AlternateKey(final String id, final String marker) {
            super(id, marker);
            alternate = marker;
        }

        public String getAlternate() {
            return alternate;
        }

        public void setAlternate(final String alternate) {
            this.alternate = alternate;
        }
    }

    public static class GetterOnlyRowKey {
        private String id;

        public String getId() {
            return id;
        }
    }

    public static class SetterOnlyRowKey {
        @SuppressWarnings("unused")
        private String id;

        public void setId(final String id) {
            this.id = id;
        }
    }

    public record RecordWithExtraRowKey(String marker) {
        public String getId() {
            return "x";
        }

        public void setId(final String id) {
        }
    }

    @ColumnFamily("f")
    public static class NullReturningBuilt {
        @Id
        private String id;
        private String marker;

        private NullReturningBuilt(final String id, final String marker) {
            this.id = id;
            this.marker = marker;
        }

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getMarker() {
            return marker;
        }

        public void setMarker(final String marker) {
            this.marker = marker;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static class Builder {
            @SuppressWarnings("unused")
            private String id;
            @SuppressWarnings("unused")
            private String marker;

            public Builder id(final String id) {
                this.id = id;
                return this;
            }

            public Builder marker(final String marker) {
                this.marker = marker;
                return this;
            }

            public NullReturningBuilt build() {
                return null;
            }
        }
    }

    @ColumnFamily("f")
    public static class PrimitiveBuilderSetterRowKey {
        @Id
        private Long id;
        private final String marker;

        private PrimitiveBuilderSetterRowKey(final Long id, final String marker) {
            this.id = id;
            this.marker = marker;
        }

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }

        public String getMarker() {
            return marker;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static class Builder {
            private Long id;
            private String marker;

            public Builder id(final long id) {
                this.id = id;
                return this;
            }

            public Builder marker(final String marker) {
                this.marker = marker;
                return this;
            }

            public PrimitiveBuilderSetterRowKey build() {
                return new PrimitiveBuilderSetterRowKey(id, marker);
            }
        }
    }
}
