package com.landawn.abacus.da.gcp;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.SequencedCollection;
import java.util.SequencedMap;
import java.util.SequencedSet;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValue.Attribute;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.LegacySQLTypeName;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.TableResult;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.da.AllocationAssertions;
import com.landawn.abacus.util.ImmutableBiMap;
import com.landawn.abacus.util.ImmutableCollection;
import com.landawn.abacus.util.ImmutableMap;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.u.Optional;

/**
 * Collection construction, plain text element decoding, sequenced/immutable container preservation, queue sizing,
 * and field-naming error diagnostics for container properties in {@link BigQueryExecutor}.
 */
public class BigQueryCollectionMappingTest extends BigQueryExecutorTestSupport {

    // ---------------------------------------------------------------------------------------------------------------------
    // Sequenced, immutable, bidirectional, and copy-on-write row & property construction
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    public void sequencedAndImmutableRowsRetainOrderAndRespectDuplicatePolicies() {
        final TableResult table = result(stringRow("c", "a", "c", null));
        final List<String> values = Arrays.asList("c", "a", "c", null);
        final List<String> unique = Arrays.asList("c", "a", null);

        final SequencedMap<?, ?> map = BigQueryExecutor.toList(table, SequencedMap.class).getFirst();
        final SequencedCollection<?> collection = BigQueryExecutor.toList(table, SequencedCollection.class).getFirst();
        final SequencedSet<?> set = BigQueryExecutor.toList(table, SequencedSet.class).getFirst();
        final ImmutableCollection<?> immutable = BigQueryExecutor.toList(table, ImmutableCollection.class).getFirst();
        final CopyOnWriteArraySet<?> copyOnWrite = BigQueryExecutor.toList(table, CopyOnWriteArraySet.class).getFirst();

        assertEquals(List.of("c0", "c1", "c2", "c3"), List.copyOf(map.sequencedKeySet()));
        assertEquals(values, new ArrayList<>(map.sequencedValues()));
        assertEquals(values, new ArrayList<>(collection));
        assertEquals(values, new ArrayList<>(immutable));
        assertEquals(unique, new ArrayList<>(set));
        assertEquals(unique, new ArrayList<>(copyOnWrite));
        assertThrows(UnsupportedOperationException.class, immutable::clear);
    }

    @Test
    public void nestedStructAndRepeatedStructMapsAreFinishedAtEveryLevel() {
        final FieldList subFields = FieldList.of(Field.of("z", StandardSQLTypeName.STRING), Field.of("a", StandardSQLTypeName.STRING));
        final FieldList fields = FieldList.of(Field.of("one", StandardSQLTypeName.STRUCT, subFields),
                Field.newBuilder("many", StandardSQLTypeName.STRUCT, subFields).setMode(Field.Mode.REPEATED).build());
        final FieldValue struct = FieldValue.of(Attribute.RECORD, FieldValueList.of(List.of(verifyCell("z"), verifyCell("a"))));
        final FieldValueList row = FieldValueList.of(List.of(struct, FieldValue.of(Attribute.REPEATED, List.of(struct))), fields);
        final TableResult table = result(row);

        final ImmutableMap<?, ?> immutable = BigQueryExecutor.toList(table, ImmutableMap.class).getFirst();
        assertInstanceOf(ImmutableMap.class, immutable.get("one"));
        assertInstanceOf(ImmutableMap.class, ((List<?>) immutable.get("many")).getFirst());

        final SequencedMap<?, ?> sequenced = BigQueryExecutor.toList(table, SequencedMap.class).getFirst();
        assertEquals(List.of("z", "a"), List.copyOf(((SequencedMap<?, ?>) sequenced.get("one")).sequencedKeySet()));

        final Map<String, Object> supplied = BigQueryExecutor.toMap(fields, row, LinkedHashMap::new);
        assertInstanceOf(LinkedHashMap.class, supplied.get("one"));
        assertInstanceOf(LinkedHashMap.class, ((List<?>) supplied.get("many")).getFirst());
    }

    @Test
    public void bidirectionalRowsRejectDuplicatesAtTheOffendingColumn() {
        final ImmutableBiMap<?, ?> map = BigQueryExecutor.toList(result(stringRow("a", "b")), ImmutableBiMap.class).getFirst();
        assertEquals(Map.of("c0", "a", "c1", "b"), map);

        final IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> BigQueryExecutor.toList(result(stringRow("a", "a")), ImmutableBiMap.class));
        assertTrue(error.getMessage().contains("Field (c1, a)"), error.getMessage());
        assertInstanceOf(IllegalArgumentException.class, error.getCause());
    }

    @Test
    public void repeatedPropertiesPreserveSequencedAndImmutableCollectionTypes() {
        final FieldList fields = repeatedFields(StandardSQLTypeName.INT64);
        final FieldValueList row = repeatedRow(fields, verifyCell("3"), verifyCell("1"), verifyCell("3"));

        final SequencedValues ordered = BigQueryExecutor.toEntity(fields, row, SequencedValues.class);
        final ImmutableValues immutable = BigQueryExecutor.toEntity(fields, row, ImmutableValues.class);
        assertEquals(List.of(3L, 1L), List.copyOf(ordered.values()));
        assertEquals(List.of(3L, 1L, 3L), List.copyOf(immutable.values()));
    }

    @Test
    public void typedSequencedStructsRetainSchemaOrderBeforeAndAfterRepetition() {
        final FieldList subFields = FieldList.of(Field.of("z", StandardSQLTypeName.INT64), Field.of("a", StandardSQLTypeName.INT64));
        final FieldList fields = FieldList.of(Field.of("one", StandardSQLTypeName.STRUCT, subFields),
                Field.newBuilder("many", StandardSQLTypeName.STRUCT, subFields).setMode(Field.Mode.REPEATED).build());
        final FieldValue struct = FieldValue.of(Attribute.RECORD, FieldValueList.of(List.of(verifyCell("3"), verifyCell("1"))));
        final FieldValueList row = FieldValueList.of(List.of(struct, FieldValue.of(Attribute.REPEATED, List.of(struct))), fields);

        final SequencedStructs result = BigQueryExecutor.toEntity(fields, row, SequencedStructs.class);
        for (final SequencedMap<String, Long> map : List.of(result.one(), result.many().getFirst())) {
            assertEquals(List.of("z", "a"), List.copyOf(map.sequencedKeySet()));
            assertEquals(List.of(3L, 1L), List.copyOf(map.sequencedValues()));
        }
    }

    @Test
    public void boundedQueueRowsWorkForListStreamAndRegisteredConversion() throws Exception {
        final FieldValueList row = stringRow("alpha", "beta");
        final TableResult result = result(row);
        final BigQuery client = mock(BigQuery.class);
        when(client.query(any(QueryJobConfiguration.class))).thenReturn(result);
        final BigQueryExecutor exec = new BigQueryExecutor(client);

        final ArrayBlockingQueue<?> eager = BigQueryExecutor.toList(result, ArrayBlockingQueue.class).get(0);
        final ArrayBlockingQueue<?> streamed = exec.stream(ArrayBlockingQueue.class, "SELECT a, b FROM dataset.t").toList().get(0);
        final ArrayBlockingQueue<?> converted = N.convert(row, ArrayBlockingQueue.class);

        for (final ArrayBlockingQueue<?> queue : List.of(eager, streamed, converted)) {
            assertEquals(List.of("alpha", "beta"), new ArrayList<>(queue));
            assertEquals(0, queue.remainingCapacity());
        }
    }

    @Test
    public void emptyQueueRowHasUsableCapacity() {
        final ArrayBlockingQueue<?> queue = BigQueryExecutor.toList(result(stringRow()), ArrayBlockingQueue.class).get(0);

        assertTrue(queue.isEmpty());
        assertEquals(1, queue.remainingCapacity());
    }

    @Test
    public void collectionNullRulesArePreserved() {
        final FieldValueList row = stringRow("alpha", null, "alpha");

        final CopyOnWriteArrayList<?> values = BigQueryExecutor.toList(result(row), CopyOnWriteArrayList.class).get(0);

        assertEquals(Arrays.asList("alpha", null, "alpha"), values);
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toList(result(row), ArrayBlockingQueue.class));
        assertInstanceOf(NullPointerException.class, e.getCause());
    }

    @Test
    public void repeatedNativeValuesKeepRequestedCollectionTypeAndPrecision() {
        final Field field = Field.newBuilder("values", StandardSQLTypeName.TIMESTAMP).setMode(Field.Mode.REPEATED).build();
        final FieldList fields = FieldList.of(field);
        final FieldValue repeated = FieldValue.of(Attribute.REPEATED, FieldValueList.of(List.of(verifyCell("1.123456"), verifyCell("2.654321"))));
        final FieldValueList row = FieldValueList.of(List.of(repeated), fields);
        final List<Instant> expected = List.of(Instant.ofEpochSecond(1, 123456000), Instant.ofEpochSecond(2, 654321000));

        final QueueValues queue = BigQueryExecutor.toEntity(fields, row, QueueValues.class);
        final CopyOnWriteValues copyOnWrite = BigQueryExecutor.toEntity(fields, row, CopyOnWriteValues.class);

        assertInstanceOf(ArrayBlockingQueue.class, queue.values());
        assertEquals(expected, new ArrayList<>(queue.values()));
        assertInstanceOf(CopyOnWriteArrayList.class, copyOnWrite.values());
        assertEquals(expected, copyOnWrite.values());
    }

    @Test
    public void emptyRepeatedNativeValuesProduceAnEmptyQueue() {
        final FieldList fields = FieldList.of(Field.newBuilder("values", StandardSQLTypeName.TIMESTAMP).setMode(Field.Mode.REPEATED).build());
        final FieldValueList row = FieldValueList.of(List.of(FieldValue.of(Attribute.REPEATED, FieldValueList.of(List.of()))), fields);

        final QueueValues result = BigQueryExecutor.toEntity(fields, row, QueueValues.class);

        assertTrue(result.values().isEmpty());
        assertEquals(1, result.values().remainingCapacity());
    }

    @Test
    public void repeatedCodecValuesIntoQueuePropertiesAreSizedForEveryElement() {
        final FieldList longs = repeatedFields(StandardSQLTypeName.INT64);
        final FieldValueList longRow = repeatedRow(longs, verifyCell("1"), verifyCell("2"));
        final FieldList strings = repeatedFields(StandardSQLTypeName.STRING);
        final FieldValueList stringRow = repeatedRow(strings, verifyCell("a"), verifyCell("b"), verifyCell("a"));

        final ArrayBlockingQueue<Long> recordQueue = BigQueryExecutor.toEntity(longs, longRow, LongQueueRecord.class).values();
        final ArrayBlockingQueue<Long> beanQueue = BigQueryExecutor.toEntity(longs, longRow, LongQueueBean.class).getValues();
        final ArrayBlockingQueue<String> stringQueue = BigQueryExecutor.toEntity(strings, stringRow, StringQueueRecord.class).values();

        for (final ArrayBlockingQueue<Long> queue : List.of(recordQueue, beanQueue)) {
            assertEquals(List.of(1L, 2L), new ArrayList<>(queue));
            assertEquals(0, queue.remainingCapacity());
        }

        assertEquals(List.of("a", "b", "a"), new ArrayList<>(stringQueue));
        assertEquals(0, stringQueue.remainingCapacity());
    }

    @Test
    public void emptyRepeatedCodecValuesProduceUsableQueues() {
        final FieldList fields = repeatedFields(StandardSQLTypeName.INT64);
        final FieldValueList row = repeatedRow(fields);

        for (final ArrayBlockingQueue<?> queue : List.of(BigQueryExecutor.toEntity(fields, row, LongQueueRecord.class).values(),
                BigQueryExecutor.toEntity(fields, row, LongQueueBean.class).getValues(),
                BigQueryExecutor.toEntity(fields, row, RawQueueRecord.class).values())) {
            assertTrue(queue.isEmpty());
            assertEquals(1, queue.remainingCapacity());
        }
    }

    @Test
    public void rawQueuePropertyKeepsTheRawCellValues() {
        final FieldList fields = repeatedFields(StandardSQLTypeName.INT64);

        final ArrayBlockingQueue<?> queue = BigQueryExecutor.toEntity(fields, repeatedRow(fields, verifyCell("1"), verifyCell("2")), RawQueueRecord.class)
                .values();

        assertEquals(List.of("1", "2"), new ArrayList<>(queue));
        assertEquals(0, queue.remainingCapacity());
    }

    @Test
    public void structIntoTypedQueuePropertyConvertsItsFieldValues() {
        final FieldList subFields = FieldList.of(Field.of("a", StandardSQLTypeName.INT64), Field.of("b", StandardSQLTypeName.INT64));
        final FieldList fields = FieldList.of(Field.newBuilder("values", StandardSQLTypeName.STRUCT, subFields).build());
        final FieldValueList row = FieldValueList
                .of(List.of(FieldValue.of(Attribute.RECORD, FieldValueList.of(List.of(verifyCell("1"), verifyCell("2")), subFields))), fields);

        final ArrayBlockingQueue<Long> queue = BigQueryExecutor.toEntity(fields, row, LongQueueRecord.class).values();

        assertEquals(List.of(1L, 2L), new ArrayList<>(queue));
        assertEquals(0, queue.remainingCapacity());
    }

    @Test
    public void repeatedStructsIntoQueueOfListsKeepTheNestedElementType() {
        final FieldList subFields = FieldList.of(Field.of("a", StandardSQLTypeName.INT64), Field.of("b", StandardSQLTypeName.INT64));
        final FieldList fields = FieldList.of(Field.newBuilder("values", StandardSQLTypeName.STRUCT, subFields).setMode(Field.Mode.REPEATED).build());
        final FieldValueList row = repeatedRow(fields, FieldValue.of(Attribute.RECORD, FieldValueList.of(List.of(verifyCell("1"), verifyCell("2")), subFields)),
                FieldValue.of(Attribute.RECORD, FieldValueList.of(List.of(verifyCell("3"), verifyCell("4")), subFields)));

        final ArrayBlockingQueue<List<Long>> queue = BigQueryExecutor.toEntity(fields, row, NestedQueueRecord.class).values();

        assertEquals(List.of(List.of(1L, 2L), List.of(3L, 4L)), new ArrayList<>(queue));
    }

    @Test
    public void queuePropertiesRejectNullRepeatedElements() {
        final FieldList fields = repeatedFields(StandardSQLTypeName.INT64);

        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> BigQueryExecutor.toEntity(fields, repeatedRow(fields, verifyCell("1"), verifyCell(null)), LongQueueRecord.class));

        assertInstanceOf(NullPointerException.class, e.getCause());
        assertTrue(e.getMessage().startsWith("Field (values, null)"), e.getMessage());
    }

    @Test
    public void recordWithCodecDecodedRepeatedValuesKeepsTypedElements() {
        final FieldList longs = repeatedFields(StandardSQLTypeName.INT64);
        final FieldValueList row = repeatedRow(longs, verifyCell("1"), verifyCell("2"));

        assertEquals(List.of(1L, 2L), BigQueryExecutor.toEntity(longs, row, LongListRecord.class).values());
        assertEquals(List.of("1", "2"), BigQueryExecutor.toEntity(longs, row, RawListRecord.class).values());
    }

    @Test
    public void scalarRecordStillHonorsConfiguredPropertyType() {
        final FieldList fields = FieldList.of(Field.of("value", StandardSQLTypeName.STRING));
        final FieldValueList row = FieldValueList.of(List.of(verifyCell("7")), fields);

        assertEquals(7L, BigQueryExecutor.toEntity(fields, row, TypedValue.class).value());
    }

    @Test
    public void copyOnWriteRowAllocationGrowsLinearly() {
        final FieldValueList small = wideRow(128);
        final FieldValueList large = wideRow(512);
        BigQueryExecutor.toMap(small);

        AllocationAssertions.assertLinearAllocation("BigQuery copy-on-write rows", () -> N.convert(small, CopyOnWriteArrayList.class),
                () -> N.convert(large, CopyOnWriteArrayList.class));
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Field-naming diagnostics when container properties reject NULL or uncomparable elements
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    public void nullStructFieldIntoQueuePropertyNamesTheField() {
        final FieldList subFields = FieldList.of(Field.of("a", StandardSQLTypeName.INT64), Field.of("b", StandardSQLTypeName.INT64));
        final FieldList fields = FieldList.of(Field.newBuilder("values", StandardSQLTypeName.STRUCT, subFields).build());

        assertAll(
                () -> assertRejectsField(NullPointerException.class, "b",
                        () -> BigQueryExecutor.toEntity(fields, structRow(fields, subFields, "1", null), LongQueueRecord.class)),
                () -> assertRejectsField(NullPointerException.class, "a",
                        () -> BigQueryExecutor.toEntity(fields, structRow(fields, subFields, null, "2"), RawQueueRecord.class)),
                () -> assertRejectsField(NullPointerException.class, "b",
                        () -> BigQueryExecutor.toEntity(fields, structRow(fields, subFields, "1", null), LongQueueBean.class)));

        assertEquals(List.of(1L, 2L),
                new ArrayList<>(BigQueryExecutor.toEntity(fields, structRow(fields, subFields, "1", "2"), LongQueueRecord.class).values()));
    }

    @Test
    public void nullDecodedRepeatedElementIntoQueuePropertyNamesTheField() {
        final FieldList fields = FieldList.of(Field.newBuilder("values", StandardSQLTypeName.TIMESTAMP).setMode(Field.Mode.REPEATED).build());
        final FieldValueList row = FieldValueList
                .of(List.of(FieldValue.of(Attribute.REPEATED, FieldValueList.of(Arrays.asList(verifyCell("1.5"), verifyCell(null))))), fields);

        assertRejectsField(NullPointerException.class, "values", () -> BigQueryExecutor.toEntity(fields, row, QueueValues.class));
    }

    @Test
    public void decodedRepeatedElementRejectedByAnyPropertyCollectionNamesTheField() {
        final FieldList sub = FieldList.of(Field.of("city", StandardSQLTypeName.STRING), Field.of("zip", StandardSQLTypeName.INT64));
        final FieldList fields = FieldList.of(Field.newBuilder("addresses", StandardSQLTypeName.STRUCT, sub).setMode(Field.Mode.REPEATED).build());
        final FieldValueList row = FieldValueList.of(
                List.of(FieldValue.of(Attribute.REPEATED,
                        FieldValueList.of(List.of(FieldValue.of(Attribute.RECORD, FieldValueList.of(List.of(verifyCell("Paris"), verifyCell("1")), sub)))))),
                fields);

        final FieldList tsFields = FieldList.of(Field.newBuilder("values", StandardSQLTypeName.TIMESTAMP).setMode(Field.Mode.REPEATED).build());
        final FieldValueList tsRow = FieldValueList
                .of(List.of(FieldValue.of(Attribute.REPEATED, FieldValueList.of(Arrays.asList(verifyCell("1.5"), verifyCell(null))))), tsFields);

        assertAll(() -> assertRejectsField(ClassCastException.class, "addresses", () -> BigQueryExecutor.toEntity(fields, row, CityZipTreeSet.class)),
                () -> assertRejectsField(NullPointerException.class, "values", () -> BigQueryExecutor.toEntity(tsFields, tsRow, InstantDeque.class)),
                () -> assertEquals("Paris", BigQueryExecutor.toEntity(fields, row, CityZipList.class).addresses().get(0).getCity()));
    }

    @Test
    public void nullStructFieldIntoAnyTypedContainerPropertyNamesTheField() throws Exception {
        final FieldList subFields = FieldList.of(Field.of("a", StandardSQLTypeName.INT64), Field.of("b", StandardSQLTypeName.INT64));
        final FieldList fields = FieldList.of(Field.newBuilder("values", StandardSQLTypeName.STRUCT, subFields).build());
        final List<Class<?>> targets = List.of(LongDeque.class, LongTreeSet.class, LongLinkedQueue.class, LongConcurrentMap.class, LongDequeBean.class);
        final List<Executable> checks = new ArrayList<>();

        for (final Class<?> target : targets) {
            checks.add(() -> assertRejectsField(NullPointerException.class, "b",
                    () -> BigQueryExecutor.toEntity(fields, structRow(fields, subFields, "1", null), target)));
            checks.add(() -> assertRejectsField(NullPointerException.class, "a",
                    () -> BigQueryExecutor.toEntity(fields, structRow(fields, subFields, null, "2"), target)));
        }

        fixBqStubResult(fields, structRow(fields, subFields, "1", null));
        checks.add(() -> assertRejectsField(NullPointerException.class, "b", () -> BigQueryExecutor.extractData(mockTableResult, LongDequeBean.class)));

        final FieldValueList okRow = structRow(fields, subFields, "2", "1");
        checks.add(() -> assertEquals(List.of(2L, 1L), new ArrayList<>(BigQueryExecutor.toEntity(fields, okRow, LongDeque.class).values())));
        checks.add(() -> assertEquals(List.of(1L, 2L), new ArrayList<>(BigQueryExecutor.toEntity(fields, okRow, LongTreeSet.class).values())));
        checks.add(() -> assertEquals(List.of(2L, 1L), new ArrayList<>(BigQueryExecutor.toEntity(fields, okRow, LongLinkedQueue.class).values())));
        checks.add(() -> assertEquals(Map.of("a", 2L, "b", 1L), BigQueryExecutor.toEntity(fields, okRow, LongConcurrentMap.class).values()));
        checks.add(() -> assertEquals(List.of(2L, 1L), new ArrayList<>(BigQueryExecutor.toEntity(fields, okRow, LongDequeBean.class).getValues())));

        assertAll(checks);
    }

    @Test
    public void uncomparableElementIntoTypedTreeSetPropertyNamesTheField() {
        final FieldList listSub = FieldList.of(fixBqRepeatedField("x", StandardSQLTypeName.INT64), fixBqRepeatedField("y", StandardSQLTypeName.INT64));
        final FieldList listFields = FieldList.of(Field.newBuilder("values", StandardSQLTypeName.STRUCT, listSub).build());
        final FieldValueList listRow = FieldValueList.of(
                List.of(FieldValue.of(Attribute.RECORD, FieldValueList.of(List.of(fixBqRepeated(verifyCell("1")), fixBqRepeated(verifyCell("2"))), listSub))),
                listFields);

        final FieldList mapSub = FieldList.of(Field.of("a", StandardSQLTypeName.INT64), Field.of("b", StandardSQLTypeName.INT64));
        final FieldList mapFields = FieldList.of(verifyRepeatedStruct("values", mapSub));
        final FieldValueList mapRow = FieldValueList.of(List.of(fixBqRepeated(fixBqRecord(verifyCell("1"), verifyCell("2")))), mapFields);

        assertAll(() -> assertRejectsField(ClassCastException.class, "x", () -> BigQueryExecutor.toEntity(listFields, listRow, ListTreeSet.class)),
                () -> assertRejectsField(ClassCastException.class, "values", () -> BigQueryExecutor.toEntity(mapFields, mapRow, MapTreeSet.class)),
                () -> assertRejectsField(ClassCastException.class, "values", () -> BigQueryExecutor.toEntity(mapFields, mapRow, RawTreeSet.class)));
    }

    @Test
    public void undiagnosableRejectionPropagatesTheCodecException() {
        final FieldList abSub = FieldList.of(Field.of("a", StandardSQLTypeName.INT64), Field.of("b", StandardSQLTypeName.INT64));
        final FieldList abFields = FieldList.of(Field.newBuilder("values", StandardSQLTypeName.STRUCT, abSub).build());

        final FieldList inner = FieldList.of(Field.of("c", StandardSQLTypeName.INT64), Field.of("d", StandardSQLTypeName.INT64));
        final FieldList subFields = FieldList.of(Field.of("a", StandardSQLTypeName.INT64), Field.newBuilder("n", StandardSQLTypeName.STRUCT, inner).build());
        final FieldList fields = FieldList.of(Field.newBuilder("values", StandardSQLTypeName.STRUCT, subFields).build());
        final FieldValue innerRecord = FieldValue.of(Attribute.RECORD, FieldValueList.of(Arrays.asList(verifyCell("1"), verifyCell(null)), inner));
        final FieldValueList row = FieldValueList
                .of(List.of(FieldValue.of(Attribute.RECORD, FieldValueList.of(Arrays.asList(verifyCell("1"), innerRecord), subFields))), fields);

        assertAll(() -> {
            final NullPointerException e = assertThrows(NullPointerException.class,
                    () -> BigQueryExecutor.toEntity(abFields, structRow(abFields, abSub, null, "2"), MapDeque.class));
            assertTrue(e.getSuppressed().length > 0, e.toString());
        }, () -> {
            final RuntimeException e = assertThrows(RuntimeException.class, () -> BigQueryExecutor.toEntity(fields, row, NestedConcurrentMap.class));
            assertFalse(String.valueOf(e.getMessage()).startsWith("Field ("), e.toString());
        });
    }

    @Test
    public void nullRepeatedElementIntoTypedContainerPropertyNamesTheField() {
        final FieldList fields = FieldList.of(fixBqRepeatedField("values", StandardSQLTypeName.INT64));
        final FieldValueList row = FieldValueList.of(List.of(fixBqRepeated(verifyCell("1"), verifyCell(null))), fields);
        final FieldValueList okRow = FieldValueList.of(List.of(fixBqRepeated(verifyCell("2"), verifyCell("1"))), fields);

        assertAll(() -> assertRejectsField(NullPointerException.class, "values", () -> BigQueryExecutor.toEntity(fields, row, LongDeque.class)),
                () -> assertRejectsField(NullPointerException.class, "values", () -> BigQueryExecutor.toEntity(fields, row, LongTreeSet.class)),
                () -> assertRejectsField(NullPointerException.class, "values", () -> BigQueryExecutor.toEntity(fields, row, LongDequeBean.class)),
                () -> assertEquals(List.of(1L, 2L), new ArrayList<>(BigQueryExecutor.toEntity(fields, okRow, LongTreeSet.class).values())));
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Plain-element fast paths (lists, arrays, maps, and records without a JSON round trip)
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    public void repeatedCellsFillListsAndKeepNulls() {
        assertEquals(Arrays.asList(1L, null, Long.MIN_VALUE),
                repeated("longs", StandardSQLTypeName.INT64, ListValues.class, "1", null, "-9223372036854775808").longs);
        assertEquals(List.of(7, -8), repeated("integers", StandardSQLTypeName.INT64, ListValues.class, "7", "-8").integers);
        assertEquals(List.of(1.5, -2.0E10, 0.1), repeated("doubles", StandardSQLTypeName.FLOAT64, ListValues.class, "1.5", "-2.0E10", "0.1").doubles);
        assertEquals(List.of(3L, 4L), repeated("iterable", StandardSQLTypeName.INT64, ListValues.class, "3", "4").iterable);
        assertEquals(List.of(3L, 4L), repeated("optional", StandardSQLTypeName.INT64, ListValues.class, "3", "4").optional.get());
        assertEquals(Set.of(3L, 4L), repeated("set", StandardSQLTypeName.INT64, ListValues.class, "3", "4", "3").set);

        final ArrayList<String> strings = repeated("strings", StandardSQLTypeName.STRING, ListValues.class, "a\"\\\n", "", "null", null, "[1]").strings;
        assertEquals(Arrays.asList("a\"\\\n", "", "null", null, "[1]"), strings);
        strings.add("the property's own mutable list");
    }

    @Test
    public void repeatedCellsFillArrays() {
        assertArrayEquals(new long[] { 1, 0, 3 }, repeated("longs", StandardSQLTypeName.INT64, ArrayValues.class, "1", null, "3").longs);
        assertArrayEquals(new Integer[] { 1, null, 3 }, repeated("integers", StandardSQLTypeName.INT64, ArrayValues.class, "1", null, "3").integers);
        assertArrayEquals(new double[] { 0.25, -1e-7 }, repeated("doubles", StandardSQLTypeName.FLOAT64, ArrayValues.class, "0.25", "-1e-7").doubles);
        assertArrayEquals(new float[] { 0.1f, 16777216f }, repeated("floats", StandardSQLTypeName.FLOAT64, ArrayValues.class, "0.1", "16777217").floats);
        assertArrayEquals(new String[] { "x", null }, repeated("strings", StandardSQLTypeName.STRING, ArrayValues.class, "x", null).strings);
        assertEquals(0, repeated("doubles", StandardSQLTypeName.FLOAT64, ArrayValues.class).doubles.length);
    }

    @Test
    public void unusualNumberTextIsLeftToTheTypeCodec() {
        assertEquals(List.of(Double.NaN, Double.NEGATIVE_INFINITY, 1.0),
                repeated("doubles", StandardSQLTypeName.FLOAT64, ListValues.class, "NaN", "-Infinity", "1.0").doubles);
        assertEquals(Arrays.asList(null, 2L), repeated("longs", StandardSQLTypeName.INT64, ListValues.class, "", "2").longs);
        assertThrows(NumberFormatException.class, () -> repeated("longs", StandardSQLTypeName.INT64, ListValues.class, "1", "1.5"));
        assertThrows(NumberFormatException.class, () -> repeated("longs", StandardSQLTypeName.INT64, ListValues.class, "\u0661"));
        assertThrows(ArithmeticException.class, () -> repeated("longs", StandardSQLTypeName.INT64, ListValues.class, "9223372036854775808"));
        assertThrows(ArithmeticException.class, () -> repeated("integers", StandardSQLTypeName.INT64, ListValues.class, "3000000000"));
    }

    @Test
    public void structMapsOfPlainValuesKeepTheSchemaOrder() {
        final MapValues longs = read(structField("longs", StandardSQLTypeName.INT64, Field.Mode.NULLABLE), cells(Attribute.RECORD, "1", null, "3"),
                MapValues.class);
        assertEquals("{zeta=1, beta=null, alpha=3}", longs.longs.toString());
        final MapValues strings = read(structField("strings", StandardSQLTypeName.STRING, Field.Mode.NULLABLE), cells(Attribute.RECORD, "x", "\"", "[]"),
                MapValues.class);
        assertEquals("{zeta=x, beta=\", alpha=[]}", strings.strings.toString());
        final MapValues doubles = read(structField("doubles", StandardSQLTypeName.FLOAT64, Field.Mode.NULLABLE), cells(Attribute.RECORD, "1.5", "NaN", ""),
                MapValues.class);
        assertEquals("{zeta=1.5, beta=NaN, alpha=null}", doubles.doubles.toString());
    }

    @Test
    public void emptyIntegerTextIsNullInEveryStructMap() {
        final FieldValue record = cells(Attribute.RECORD, "", "2", "3");
        assertEquals("{zeta=null, beta=2, alpha=3}",
                read(structField("longs", StandardSQLTypeName.INT64, Field.Mode.NULLABLE), record, MapValues.class).longs.toString());
        assertEquals("[{zeta=null, beta=2, alpha=3}]", read(structField("rows", StandardSQLTypeName.INT64, Field.Mode.REPEATED),
                FieldValue.of(Attribute.REPEATED, FieldValueList.of(List.of(record))), MapValues.class).rows.toString());
    }

    @Test
    public void recordComponentsKeepTheirDecodedValues() {
        final FieldList fields = FieldList.of(Field.of("id", StandardSQLTypeName.INT64), Field.of("count", StandardSQLTypeName.INT64),
                Field.of("name", StandardSQLTypeName.STRING), Field.of("active", StandardSQLTypeName.BOOL), Field.of("at", StandardSQLTypeName.TIMESTAMP),
                Field.of("raw", StandardSQLTypeName.INT64), Field.newBuilder("longs", StandardSQLTypeName.INT64).setMode(Field.Mode.REPEATED).build());
        final FieldValueList row = FieldValueList.of(List.of(verifyCell("1"), verifyCell("2"), verifyCell("n"), verifyCell("true"), verifyCell("1.5"),
                verifyCell("5"), cells(Attribute.REPEATED, "6", "7")));
        assertEquals(new Scalars(1L, 2, "n", true, new Timestamp(1500), "5", List.of(6L, 7L)), BigQueryExecutor.toEntity(fields, row, Scalars.class));

        final FieldValueList nulls = FieldValueList
                .of(List.of(verifyCell(null), verifyCell(null), verifyCell(null), verifyCell(null), verifyCell(null), verifyCell(null), verifyCell(null)));
        assertEquals(new Scalars(null, 0, null, null, null, null, null), BigQueryExecutor.toEntity(fields, nulls, Scalars.class));
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Helpers & fixture types
    // ---------------------------------------------------------------------------------------------------------------------

    private static void assertRejectsField(final Class<? extends Throwable> cause, final String field, final Executable call) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, call);
        assertInstanceOf(cause, e.getCause(), e.toString());
        assertTrue(e.getMessage().startsWith("Field (" + field + ", "), e.getMessage());
    }

    private static FieldValueList structRow(final FieldList fields, final FieldList subFields, final String a, final String b) {
        return FieldValueList.of(List.of(FieldValue.of(Attribute.RECORD, FieldValueList.of(Arrays.asList(verifyCell(a), verifyCell(b)), subFields))), fields);
    }

    private static FieldValueList wideRow(final int size) {
        final String[] values = new String[size];
        Arrays.fill(values, "value");
        return stringRow(values);
    }

    private static FieldValueList stringRow(final String... values) {
        final List<Field> fields = new ArrayList<>();
        final List<FieldValue> cells = new ArrayList<>();
        for (int i = 0; i < values.length; i++) {
            fields.add(Field.of("c" + i, StandardSQLTypeName.STRING));
            cells.add(verifyCell(values[i]));
        }
        return FieldValueList.of(cells, FieldList.of(fields));
    }

    private static FieldList repeatedFields(final StandardSQLTypeName type) {
        return FieldList.of(Field.newBuilder("values", type).setMode(Field.Mode.REPEATED).build());
    }

    private static FieldValueList repeatedRow(final FieldList fields, final FieldValue... elements) {
        return FieldValueList.of(List.of(FieldValue.of(Attribute.REPEATED, FieldValueList.of(Arrays.asList(elements)))), fields);
    }

    private static FieldValue cells(final Attribute attribute, final String... values) {
        return FieldValue.of(attribute, FieldValueList.of(Stream.of(values).map(BigQueryExecutorTestSupport::verifyCell).toList()));
    }

    private static <T> T read(final Field field, final FieldValue cell, final Class<T> cls) {
        return BigQueryExecutor.toEntity(FieldList.of(field), FieldValueList.of(List.of(cell)), cls);
    }

    private static <T> T repeated(final String name, final StandardSQLTypeName type, final Class<T> cls, final String... values) {
        return read(Field.newBuilder(name, type).setMode(Field.Mode.REPEATED).build(), cells(Attribute.REPEATED, values), cls);
    }

    private static Field structField(final String name, final StandardSQLTypeName type, final Field.Mode mode) {
        return Field.newBuilder(name, LegacySQLTypeName.RECORD, FieldList.of(Field.of("zeta", type), Field.of("beta", type), Field.of("alpha", type)))
                .setMode(mode)
                .build();
    }

    private static TableResult result(final FieldValueList row) {
        final TableResult result = mock(TableResult.class);
        when(result.getSchema()).thenReturn(Schema.of(BigQueryExecutor.getSchema(row)));
        when(result.getTotalRows()).thenReturn(1L);
        when(result.getNumDmlAffectedRows()).thenReturn(null);
        when(result.iterateAll()).thenReturn(List.of(row));
        return result;
    }

    public record SequencedValues(SequencedSet<Long> values) {
    }

    public record ImmutableValues(ImmutableCollection<Long> values) {
    }

    public record SequencedStructs(SequencedMap<String, Long> one, List<SequencedMap<String, Long>> many) {
    }

    public record QueueValues(ArrayBlockingQueue<Instant> values) {
    }

    public record CopyOnWriteValues(CopyOnWriteArrayList<Instant> values) {
    }

    public record LongQueueRecord(ArrayBlockingQueue<Long> values) {
    }

    public record StringQueueRecord(ArrayBlockingQueue<String> values) {
    }

    public record NestedQueueRecord(ArrayBlockingQueue<List<Long>> values) {
    }

    @SuppressWarnings("rawtypes")
    public record RawQueueRecord(ArrayBlockingQueue values) {
    }

    public record LongListRecord(List<Long> values) {
    }

    @SuppressWarnings("rawtypes")
    public record RawListRecord(List values) {
    }

    public static class LongQueueBean {
        private ArrayBlockingQueue<Long> values;

        public ArrayBlockingQueue<Long> getValues() {
            return values;
        }

        public void setValues(final ArrayBlockingQueue<Long> values) {
            this.values = values;
        }
    }

    public record TypedValue(@JsonXmlField(type = "java.lang.Long") Object value) {
    }

    public static class CityZip {
        private String city;
        private Long zip;

        public String getCity() {
            return city;
        }

        public void setCity(final String city) {
            this.city = city;
        }

        public Long getZip() {
            return zip;
        }

        public void setZip(final Long zip) {
            this.zip = zip;
        }
    }

    public record CityZipTreeSet(TreeSet<CityZip> addresses) {
    }

    public record CityZipList(List<CityZip> addresses) {
    }

    public record InstantDeque(ArrayDeque<Instant> values) {
    }

    public record LongDeque(ArrayDeque<Long> values) {
    }

    public record LongTreeSet(TreeSet<Long> values) {
    }

    public record LongLinkedQueue(ConcurrentLinkedQueue<Long> values) {
    }

    public record LongConcurrentMap(ConcurrentHashMap<String, Long> values) {
    }

    public record ListTreeSet(TreeSet<List<Long>> values) {
    }

    public record MapTreeSet(TreeSet<Map<String, Long>> values) {
    }

    @SuppressWarnings("rawtypes")
    public record RawTreeSet(TreeSet values) {
    }

    public static class LongDequeBean {
        private ArrayDeque<Long> values;

        public ArrayDeque<Long> getValues() {
            return values;
        }

        public void setValues(final ArrayDeque<Long> values) {
            this.values = values;
        }
    }

    public record MapDeque(ArrayDeque<Map<String, Long>> values) {
    }

    public record NestedConcurrentMap(ConcurrentHashMap<String, ConcurrentHashMap<String, Long>> values) {
    }

    public static class ListValues {
        public List<Long> longs;
        public Collection<Integer> integers;
        public List<Double> doubles;
        public ArrayList<String> strings;
        public Iterable<Long> iterable;
        public Optional<List<Long>> optional;
        public Set<Long> set;
    }

    public static class ArrayValues {
        public long[] longs;
        public Integer[] integers;
        public double[] doubles;
        public float[] floats;
        public String[] strings;
    }

    public static class MapValues {
        public Map<String, Long> longs;
        public Map<String, String> strings;
        public SequencedMap<String, Double> doubles;
        public List<Map<String, Long>> rows;
    }

    public record Scalars(Long id, int count, String name, Boolean active, Timestamp at, Object raw, List<Long> longs) {
    }
}
