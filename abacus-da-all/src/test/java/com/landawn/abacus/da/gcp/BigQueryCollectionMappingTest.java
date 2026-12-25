package com.landawn.abacus.da.gcp;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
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

    @Test
    public void nameRejectedElementHandlesNonContainerMapAndCollectionCleanDiagnosis() throws Exception {
        // Non-collection, non-map target throwing NPE during decodeJson -> nameRejectedElement returns e directly (L3663)
        final FieldList jsonField = FieldList.of(Field.of("payload", StandardSQLTypeName.JSON));
        final FieldValueList beanRow = FieldValueList.of(List.of(verifyCell("{\"x\":\"boom\"}")), jsonField);
        fixBqStubResult(jsonField, beanRow);
        assertThrows(NullPointerException.class, () -> executor.queryForSingleValue(ExplodingRecord.class, "SELECT payload FROM t"));

        // Map diagnosis via readStructValue -> valueOfJson -> decodeJson where second instance accepts every entry so map loop finishes cleanly (L3674, L3684)
        RejectFirstInstanceMap.armed = true;
        final FieldList structMapField = FieldList.of(fixBq2Struct("values", FieldList.of(Field.of("a", StandardSQLTypeName.STRING))));
        final FieldValueList structMapRow = FieldValueList.of(List.of(fixBqRecord(verifyCell("ok"))), structMapField);
        try {
            assertThrows(NullPointerException.class, () -> BigQueryExecutor.toEntity(structMapField, structMapRow, RejectFirstMapHolder.class));
        } finally {
            RejectFirstInstanceMap.armed = false;
        }

        // Collection diagnosis via decodeClassValue -> decodeJson where second instance accepts every element so collection loop finishes cleanly (L3689, L3702)
        RejectFirstInstanceList.armed = true;
        final FieldValueList listRow = FieldValueList.of(List.of(verifyCell("[\"a\",\"b\"]")), jsonField);
        fixBqStubResult(jsonField, listRow);
        try {
            assertThrows(NullPointerException.class, () -> executor.queryForSingleValue(RejectFirstInstanceList.class, "SELECT payload FROM t"));
        } finally {
            RejectFirstInstanceList.armed = false;
        }
    }

    @Test
    public void rowMapAndCollectionEdgeCasesCoverNullMapCustomIaeAndSingleElementCopyOnWriteSet() {
        // Empty row with null mapSupplier -> map == null at L4317
        assertNull(BigQueryExecutor.toMap(FieldList.of(), FieldValueList.of(List.of()), n -> null));

        // Non-empty row with null mapSupplier -> map == null at L4345
        final FieldList oneField = FieldList.of(Field.of("a", StandardSQLTypeName.STRING));
        final FieldValueList oneRow = FieldValueList.of(List.of(verifyCell("v")), oneField);
        assertThrows(NullPointerException.class, () -> BigQueryExecutor.toMap(oneField, oneRow, n -> null));

        // Non-BiMap throwing IllegalArgumentException preserves the original exception (L4345)
        final IllegalArgumentException customIae = new IllegalArgumentException("custom-reject");
        final IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> BigQueryExecutor.toMap(oneField, oneRow, n -> new LinkedHashMap<>() {
                    private static final long serialVersionUID = 1L;

                    @Override
                    public Object put(final String key, final Object value) {
                        throw customIae;
                    }
                }));
        assertTrue(thrown == customIae);

        // CopyOnWriteArraySet with 1 element (values.size() <= 1 at L4358)
        final CopyOnWriteArraySet<?> singleSet = BigQueryExecutor.toList(result(stringRow("only")), CopyOnWriteArraySet.class).getFirst();
        assertEquals(Set.of("only"), singleSet);
    }

    @Test
    public void repeatedCollectionEdgePathsCoverRecordCellsBareNumbersNullsAndSchemalessReads() throws Exception {
        // REPEATED STRUCT mapped to List<Iterable<Long>> with a RECORD cell (L2338)
        final Field repStruct = verifyRepeatedStruct("values", FieldList.of(Field.of("n", StandardSQLTypeName.INT64)));
        assertThrows(IllegalArgumentException.class, () -> read(repStruct, fixBqRepeated(fixBqRecord(verifyCell("1"))), IterableListHolder.class));

        // REPEATED TIMESTAMP with a 1-field RECORD cell carrying attached schema -> decodeRepeatedElement isRecordCell (L3744)
        final FieldList tsSchema = FieldList.of(Field.of("t", StandardSQLTypeName.TIMESTAMP));
        final FieldValueList tsRecord = FieldValueList.of(List.of(verifyCell("1700000000")), tsSchema);
        final Field repTs = fixBqRepeatedField("values", StandardSQLTypeName.TIMESTAMP);
        final InstantListHolder tsHolder = read(repTs, FieldValue.of(Attribute.REPEATED, List.of(FieldValue.of(Attribute.RECORD, tsRecord))),
                InstantListHolder.class);
        assertEquals(List.of(Instant.ofEpochSecond(1_700_000_000L)), tsHolder.values());

        // REPEATED FLOAT64 and INT64 into List<Number> with bare Strings ("NaN", "1.5", "42") and null (L2354, L2363)
        final Field repFloat = fixBqRepeatedField("values", StandardSQLTypeName.FLOAT64);
        final NumberListHolder floats = read(repFloat, FieldValue.of(Attribute.REPEATED, Arrays.asList("NaN", "1.5", null)), NumberListHolder.class);
        assertTrue(Double.isNaN(floats.values().get(0).doubleValue()));
        assertEquals(1.5, floats.values().get(1).doubleValue());
        assertNull(floats.values().get(2));

        final Field repInt = fixBqRepeatedField("values", StandardSQLTypeName.INT64);
        final NumberListHolder ints = read(repInt, FieldValue.of(Attribute.REPEATED, Arrays.asList("42", null)), NumberListHolder.class);
        assertEquals(42L, ints.values().get(0).longValue());
        assertNull(ints.values().get(1));

        // REPEATED STRUCT into List<Visit> starting with null element before a Visit (L2320)
        final Field repVisit = verifyRepeatedStruct("values", FieldList.of(Field.of("city", StandardSQLTypeName.STRING)));
        final Visit readyVisit = new Visit();
        readyVisit.setCity("LA");
        final VisitListHolder visits = read(repVisit, FieldValue.of(Attribute.REPEATED, Arrays.asList(null, readyVisit)), VisitListHolder.class);
        assertNull(visits.values().get(0));
        assertEquals("LA", visits.values().get(1).getCity());

        // List<FieldValueList> on RECORD with null element, on STRING field, and schema-less with invalid element (L2289, L2345-L2346)
        final FieldValueList oneRec = FieldValueList.of(List.of(verifyCell("7")), FieldList.of(Field.of("n", StandardSQLTypeName.INT64)));
        final RawRecordListHolder rawRecs = read(repStruct, FieldValue.of(Attribute.REPEATED, Arrays.asList(FieldValue.of(Attribute.RECORD, oneRec), null)),
                RawRecordListHolder.class);
        assertEquals(oneRec, rawRecs.values().get(0));
        assertNull(rawRecs.values().get(1));

        final Field repStr = fixBqRepeatedField("values", StandardSQLTypeName.STRING);
        assertThrows(RuntimeException.class, () -> read(repStr, fixBqRepeated(verifyCell("x")), RawRecordListHolder.class));

        // REPEATED without subFields into List<Map<String, Object>> (L2154, L2162, L2407), List<List<String>> (L2161, L2394), empty REPEATED STRUCT (L2502), Holder<List<Long>> with null (L2533, L2535)
        final FieldValueList attachedRec = FieldValueList.of(List.of(verifyCell("hello")), FieldList.of(Field.of("k", StandardSQLTypeName.STRING)));
        assertThrows(RuntimeException.class,
                () -> read(repStr, FieldValue.of(Attribute.REPEATED, List.of(FieldValue.of(Attribute.RECORD, attachedRec))), MapListHolder.class));

        final NestedStringListHolder nestedLists = read(repStr, FieldValue.of(Attribute.REPEATED, List.of(FieldValue.of(Attribute.RECORD, attachedRec))),
                NestedStringListHolder.class);
        assertEquals(List.of(List.of("hello")), nestedLists.values());

        assertEquals(List.of(), read(repStruct, FieldValue.of(Attribute.REPEATED, List.of()), NestedLongListHolder.class).values());
        final HolderListHolder holderLists = read(repStruct, FieldValue.of(Attribute.REPEATED, Arrays.asList(null, verifyCell(null))), HolderListHolder.class);
        assertEquals(Arrays.asList(null, null), holderLists.values());

        // Schema-less REPEATED (field == null) -> List<byte[]> (L2373), List<Long> (L3729), List<FieldValueList> invalid (L2346), ArrayDeque with null (L2417), RECORD cell (L2162)
        when(mockTableResult.getSchema()).thenReturn(null);
        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        final FieldValueList schemalessBytes = FieldValueList.of(List.of(FieldValue.of(Attribute.REPEATED, List.of(new byte[] { 1, 2 }))));
        when(mockTableResult.getValues()).thenReturn(List.of(schemalessBytes));
        assertArrayEquals(new byte[] { 1, 2 }, executor.queryForSingleValue(byte[][].class, "SELECT x FROM t").orElseThrow()[0]);

        final FieldValueList schemalessLongs = FieldValueList.of(List.of(fixBqRepeated(verifyCell("5"), verifyCell("6"))));
        when(mockTableResult.getValues()).thenReturn(List.of(schemalessLongs));
        assertEquals(List.of("5", "6"), executor.queryForSingleValue(List.class, "SELECT x FROM t").orElseThrow());

        final FieldValueList schemalessDequeNull = FieldValueList.of(List.of(fixBqRepeated(verifyCell("a"), verifyCell(null))));
        when(mockTableResult.getValues()).thenReturn(List.of(schemalessDequeNull));
        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleValue(ArrayDeque.class, "SELECT x FROM t"));

        final FieldValueList schemalessInvalidRec = FieldValueList.of(List.of(FieldValue.of(Attribute.REPEATED, List.of("not-a-record"))));
        when(mockTableResult.getValues()).thenReturn(List.of(schemalessInvalidRec));
        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleValue(FieldValueList[].class, "SELECT x FROM t"));

        // Schema-less REPEATED -> List<byte[]> via ByteBufferList (L2373), String[] with RECORD (L2154), IterableLongList error (L2849)
        final FieldValueList schemalessWithRecord = FieldValueList
                .of(List.of(FieldValue.of(Attribute.REPEATED, List.of(FieldValue.of(Attribute.RECORD, attachedRec)))));
        when(mockTableResult.getValues()).thenReturn(List.of(schemalessWithRecord));
        assertArrayEquals(new Object[] { "hello" }, (Object[]) executor.queryForSingleValue(List.class, "SELECT x FROM t").orElseThrow().getFirst());
        assertArrayEquals(new String[] { "{\"k\": \"hello\"}" }, executor.queryForSingleValue(String[].class, "SELECT x FROM t").orElseThrow());

        when(mockTableResult.getValues()).thenReturn(List.of(schemalessBytes));
        final ByteBufferList bbList = executor.queryForSingleValue(ByteBufferList.class, "SELECT x FROM t").orElseThrow();
        assertEquals(1, bbList.size());
        assertEquals(2, bbList.getFirst().remaining());

        final FieldValueList schemalessBadIter = FieldValueList.of(List.of(FieldValue.of(Attribute.REPEATED, List.of("not-an-iterable"))));
        when(mockTableResult.getValues()).thenReturn(List.of(schemalessBadIter));
        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleValue(IterableLongList.class, "SELECT x FROM t"));

        // REPEATED STRING into BufferBean[], NumberBean[], LinkedList-backed String[] (L2415-L2416), and REPEATED RECORD without subFields (L2502)
        final BufferBeanArrayHolder bba = read(repStr, fixBqRepeated(verifyCell("{\"buf\":\"AQI=\"}")), BufferBeanArrayHolder.class);
        assertEquals(1, bba.values().length);
        assertEquals(2, bba.values()[0].buf().remaining());

        final NumberBeanArrayHolder nba = read(repStr, fixBqRepeated(verifyCell("{\"n\":123}")), NumberBeanArrayHolder.class);
        assertEquals(1, nba.values().length);
        assertEquals(123, nba.values()[0].n().intValue());

        final java.util.LinkedList<FieldValue> linked = new java.util.LinkedList<>(List.of(verifyCell("x"), verifyCell("y")));
        assertArrayEquals(new String[] { "x", "y" }, read(repStr, FieldValue.of(Attribute.REPEATED, linked), StringArrayHolder.class).values());

        // isDecodedElementClass false arms on TIME/DATE/RANGE (L3729) and toMap on REPEATED JSON -> isTypedJsonTarget(null) (L3926)
        assertEquals(List.of("12:00:00"), repeated("values", StandardSQLTypeName.TIME, StringListHolder.class, "12:00:00").values());
        assertEquals(List.of("2024-01-02"), repeated("values", StandardSQLTypeName.DATE, StringListHolder.class, "2024-01-02").values());
        assertEquals(List.of("[1, 2)"), repeated("values", StandardSQLTypeName.RANGE, ObjectListHolder.class, "[1, 2)").values());

        final FieldList repJsonFields = FieldList.of(fixBqRepeatedField("j", StandardSQLTypeName.JSON));
        final FieldValueList repJsonRow = FieldValueList.of(List.of(fixBqRepeated(verifyCell("null"), verifyCell("1"))), repJsonFields);
        assertEquals(List.of("null", "1"), BigQueryExecutor.toMap(repJsonFields, repJsonRow).get("j"));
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

    public record ExplodingRecord(String x, java.nio.ByteBuffer buf) {
        public ExplodingRecord {
            if ("boom".equals(x)) {
                throw new NullPointerException("ctor-npe");
            }
        }
    }

    public record StringConcurrentMap(ConcurrentHashMap<String, String> values) {
    }

    public static class RejectFirstInstanceList<E> extends ArrayList<E> {
        private static final long serialVersionUID = 1L;
        static boolean armed;
        private final boolean reject;

        public RejectFirstInstanceList() {
            if (armed) {
                armed = false;
                reject = true;
            } else {
                reject = false;
            }
        }

        @Override
        public boolean add(final E e) {
            if (reject) {
                throw new NullPointerException("first-instance-reject");
            }
            return super.add(e);
        }
    }

    public record RejectFirstListHolder(RejectFirstInstanceList<String> values) {
    }

    public record IterableListHolder(List<Iterable<Long>> values) {
    }

    public record InstantListHolder(List<Instant> values) {
    }

    public record NumberListHolder(List<Number> values) {
    }

    public record VisitListHolder(List<Visit> values) {
    }

    public record RawRecordListHolder(List<FieldValueList> values) {
    }

    public record MapListHolder(List<Map<String, Object>> values) {
    }

    public record NestedStringListHolder(List<List<String>> values) {
    }

    public record NestedLongListHolder(List<List<Long>> values) {
    }

    public record HolderListHolder(List<com.landawn.abacus.util.Holder<List<Long>>> values) {
    }

    public static class RejectFirstInstanceMap<K, V> extends LinkedHashMap<K, V> {
        private static final long serialVersionUID = 1L;
        static boolean armed;
        private final boolean reject;

        public RejectFirstInstanceMap() {
            if (armed) {
                armed = false;
                reject = true;
            } else {
                reject = false;
            }
        }

        @Override
        public V put(final K key, final V value) {
            if (reject) {
                throw new NullPointerException("first-map-instance-reject");
            }
            return super.put(key, value);
        }
    }

    public record RejectFirstMapHolder(RejectFirstInstanceMap<String, String> values) {
    }

    public static class ByteBufferList extends ArrayList<java.nio.ByteBuffer> {
        private static final long serialVersionUID = 1L;
    }

    public static class IterableLongList extends ArrayList<Iterable<Long>> {
        private static final long serialVersionUID = 1L;
    }

    public record BufferBean(java.nio.ByteBuffer buf) {
    }

    public record BufferBeanArrayHolder(BufferBean[] values) {
    }

    public record NumberBean(Number n) {
    }

    public record NumberBeanArrayHolder(NumberBean[] values) {
    }

    public record StringArrayHolder(String[] values) {
    }

    public record StringListHolder(List<String> values) {
    }

    public record ObjectListHolder(List<Object> values) {
    }
}
