package com.landawn.abacus.da.gcp;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.util.AbstractMap;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.GregorianCalendar;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import org.junit.jupiter.api.Test;

import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.TableResult;
import com.landawn.abacus.da.TestBase;

public class BigQueryScalarMappingRegressionTest extends TestBase {

    @Test
    void binaryScalarWithBeanAccessorsIsDecodedForListsAndStreams() throws Exception {
        final TableResult result = scalarResult(StandardSQLTypeName.BYTES, "AQID");
        final BigQuery client = mock(BigQuery.class);
        when(client.query(any(QueryJobConfiguration.class))).thenReturn(result);
        final BigQueryExecutor executor = new BigQueryExecutor(client);
        final ByteBuffer expected = ByteBuffer.wrap(new byte[] { 1, 2, 3 });

        assertEquals(expected, BigQueryExecutor.toList(result, ByteBuffer.class).get(0));
        assertEquals(expected, executor.stream(ByteBuffer.class, "SELECT payload FROM t").toList().get(0));
        assertEquals(expected, executor.stream(ByteBuffer.class, QueryJobConfiguration.of("SELECT payload FROM t")).toList().get(0));
    }

    @Test
    void calendarScalarWithBeanAccessorsUsesReturnedTimestamp() {
        final TableResult result = scalarResult(StandardSQLTypeName.TIMESTAMP, "1718900000.123456");

        assertEquals(1_718_900_000_123L, BigQueryExecutor.toList(result, GregorianCalendar.class).get(0).getTimeInMillis());
    }

    private static TableResult scalarResult(final StandardSQLTypeName type, final String value) {
        return scalarResult("payload", type, value);
    }

    @Test
    void datasetScalarHintsKeepValuesRawEvenWhenColumnNamesMatchAccessors() throws Exception {
        final BigQuery client = mock(BigQuery.class);
        final BigQueryExecutor executor = new BigQueryExecutor(client);

        for (final String column : List.of("position", "limit", "time", "timeInMillis")) {
            final TableResult result = scalarResult(column, StandardSQLTypeName.INT64, "5");
            when(client.query(any(QueryJobConfiguration.class))).thenReturn(result);

            for (final Class<?> target : Arrays.asList(ByteBuffer.class, GregorianCalendar.class, Map.class, null)) {
                assertEquals(List.of("5"), BigQueryExecutor.extractData(result, target).getColumn(column), column + ": " + target);
                assertEquals(List.of("5"), executor.query(target, "SELECT " + column + " FROM t").getColumn(column), column + ": " + target);
            }
        }
    }

    @Test
    void datasetBeanHintStillConvertsMatchingProperties() {
        final TableResult result = scalarResult("position", StandardSQLTypeName.INT64, "5");

        assertEquals(List.of(5), BigQueryExecutor.extractData(result, Position.class).getColumn("position"));
    }

    @Test
    void streamScalarMapperUsesRowAttachedSchemaWhenTableSchemaIsNullAndValidatesEveryRow() throws Exception {
        final FieldList oneField = FieldList.of(Field.of("payload", StandardSQLTypeName.BYTES));
        final FieldValueList row1 = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, "AQID")), oneField);
        final FieldValueList rowNull = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, null)), oneField);
        final TableResult schemaLessResult = mock(TableResult.class);
        when(schemaLessResult.getSchema()).thenReturn(null);
        when(schemaLessResult.iterateAll()).thenReturn(List.of(rowNull, row1));

        final BigQuery client = mock(BigQuery.class);
        when(client.query(any(QueryJobConfiguration.class))).thenReturn(schemaLessResult);
        final BigQueryExecutor executor = new BigQueryExecutor(client);

        final List<ByteBuffer> buffers = executor.stream(ByteBuffer.class, "SELECT payload FROM t").toList();
        assertEquals(Arrays.asList(null, ByteBuffer.wrap(new byte[] { 1, 2, 3 })), buffers);

        // Second row having multiple columns must still fail even after a valid single-column first row
        final FieldValueList wideRow = FieldValueList
                .of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, "1"), FieldValue.of(FieldValue.Attribute.PRIMITIVE, "2")));
        final TableResult ragged = mock(TableResult.class);
        when(ragged.getSchema()).thenReturn(null);
        when(ragged.iterateAll()).thenReturn(List.of(FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, "1"))), wideRow));
        when(client.query(any(QueryJobConfiguration.class))).thenReturn(ragged);

        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class, () -> executor.stream(Long.class, "SELECT id FROM t").toList());

        // Primitive scalar mapper converts null to primitive default after non-null row
        final FieldList intField = FieldList.of(Field.of("n", StandardSQLTypeName.INT64));
        final TableResult primResult = mock(TableResult.class);
        when(primResult.getSchema()).thenReturn(Schema.of(intField));
        when(primResult.getTotalRows()).thenReturn(2L);
        when(primResult.getNumDmlAffectedRows()).thenReturn(null);
        when(primResult.iterateAll()).thenReturn(List.of(FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, "7")), intField),
                FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, null)), intField)));
        assertEquals(List.of(7, 0), BigQueryExecutor.toList(primResult, int.class));
    }

    /**
     * An abstract {@code Map} row class cannot be instantiated, but that is a row-conversion failure: stream() raises it during
     * traversal (its Javadoc), so an empty result streams no rows and does not fail at all. A guard: the earlier code already resolved the
     * map factory per row, and the current mapper caches it from the first row; this pins that the cache is not resolved when
     * the row mapper is built.
     */
    @Test
    void abstractMapRowClassFailsOnFirstRowNotWhenTheMapperIsBuilt() throws Exception {
        final FieldList fields = FieldList.of(Field.of("a", StandardSQLTypeName.STRING));
        final TableResult empty = mock(TableResult.class);
        when(empty.getSchema()).thenReturn(Schema.of(fields));
        when(empty.getTotalRows()).thenReturn(0L);
        when(empty.getNumDmlAffectedRows()).thenReturn(null);
        when(empty.iterateAll()).thenReturn(List.of());

        final BigQuery client = mock(BigQuery.class);
        when(client.query(any(QueryJobConfiguration.class))).thenReturn(empty);
        final BigQueryExecutor executor = new BigQueryExecutor(client);

        assertEquals(0, executor.stream(AbstractRowMap.class, "SELECT a FROM t").count());
        assertEquals(0, executor.stream(AbstractRowMap.class, QueryJobConfiguration.of("SELECT a FROM t")).count());
        assertEquals(List.of(), executor.list(AbstractRowMap.class, "SELECT a FROM t"));
        assertEquals(List.of(), BigQueryExecutor.toList(empty, AbstractRowMap.class));
        assertEquals(0, executor.query(AbstractRowMap.class, "SELECT a FROM t").size());

        // With rows, building the stream still succeeds and the failure surfaces on the first row, every time it is read.
        final TableResult twoRows = mock(TableResult.class);
        when(twoRows.getSchema()).thenReturn(Schema.of(fields));
        when(twoRows.getTotalRows()).thenReturn(2L);
        when(twoRows.getNumDmlAffectedRows()).thenReturn(null);
        when(twoRows.iterateAll()).thenReturn(List.of(FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, "x")), fields),
                FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, "y")), fields)));
        when(client.query(any(QueryJobConfiguration.class))).thenReturn(twoRows);

        final com.landawn.abacus.util.stream.Stream<AbstractRowMap> stream = executor.stream(AbstractRowMap.class, "SELECT a FROM t");
        assertThrows(IllegalArgumentException.class, stream::toList);
        assertThrows(IllegalArgumentException.class, () -> executor.list(AbstractRowMap.class, "SELECT a FROM t"));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toList(twoRows, AbstractRowMap.class));
        // query(...) takes the class only as a type hint and builds no Map rows
        assertEquals(List.of("x", "y"), executor.query(AbstractRowMap.class, "SELECT a FROM t").getColumn("a"));

        // A concrete Map row class still gets its own type for every row.
        final List<TreeMap> treeMaps = executor.stream(TreeMap.class, "SELECT a FROM t").toList();
        assertEquals(List.of(new TreeMap<>(Map.of("a", "x")), new TreeMap<>(Map.of("a", "y"))), treeMaps);
        assertTrue(treeMaps.stream().allMatch(TreeMap.class::isInstance));
    }

    public abstract static class AbstractRowMap extends AbstractMap<String, Object> {
    }

    /**
     * The single-value mapper tests each decoded value on its own: a value of another class than an earlier row's is still
     * converted, and an already-assignable one after a converted one is returned as is. Fails on the earlier code, whose mapper cached the
     * first non-null value's assignability and then returned later values unconverted (an Integer as a CharSequence row).
     */
    @Test
    void singleValueMapperChecksAssignabilityPerValueNotFromTheFirstRow() throws Exception {
        final FieldList fields = FieldList.of(Field.of("v", StandardSQLTypeName.STRING));
        final TableResult result = mock(TableResult.class);
        when(result.getSchema()).thenReturn(Schema.of(fields));
        when(result.getTotalRows()).thenReturn(4L);
        when(result.getNumDmlAffectedRows()).thenReturn(null);
        // Cell values of different classes across rows (the client hands over whatever the cell holds).
        when(result.iterateAll()).thenReturn(List.of(FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, "abc")), fields),
                FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, 42)), fields),
                FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, null)), fields),
                FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, new StringBuilder("sb"))), fields)));

        final BigQuery client = mock(BigQuery.class);
        when(client.query(any(QueryJobConfiguration.class))).thenReturn(result);
        final BigQueryExecutor executor = new BigQueryExecutor(client);

        for (final List<CharSequence> rows : List.of(BigQueryExecutor.toList(result, CharSequence.class),
                executor.stream(CharSequence.class, "SELECT v FROM t").toList())) {
            assertEquals(4, rows.size());
            assertEquals("abc", rows.get(0));
            // converted although the first row's String was assignable
            assertTrue(rows.get(1) instanceof CharSequence, String.valueOf(rows.get(1)));
            assertEquals("42", rows.get(1).toString());
            assertNull(rows.get(2));
            // already a CharSequence: kept as a StringBuilder, not converted to a String
            assertTrue(rows.get(3) instanceof StringBuilder, String.valueOf(rows.get(3)));
        }

        // Reverse order: a converted first value must not make a later assignable one go through conversion either.
        when(result.iterateAll()).thenReturn(List.of(FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, 7)), fields),
                FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, new StringBuilder("sb"))), fields)));
        final List<CharSequence> reversed = BigQueryExecutor.toList(result, CharSequence.class);
        assertEquals("7", reversed.get(0).toString());
        assertTrue(reversed.get(1) instanceof StringBuilder, String.valueOf(reversed.get(1)));
    }

    public record Position(int position) {
    }

    private static TableResult scalarResult(final String name, final StandardSQLTypeName type, final String value) {
        final FieldList fields = FieldList.of(Field.of(name, type));
        final FieldValueList row = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, value)), fields);
        final TableResult result = mock(TableResult.class);
        when(result.getSchema()).thenReturn(Schema.of(fields));
        when(result.getTotalRows()).thenReturn(1L);
        when(result.getNumDmlAffectedRows()).thenReturn(null); // a SELECT result (Mockito would answer 0L)
        when(result.iterateAll()).thenReturn(List.of(row));
        return result;
    }

    /**
     * A JSON array read into a List or object-array value class was a single element holding the whole text, while a Set, an
     * Iterable, an int[] and a List bean property read its elements.
     */
    @Test
    void jsonArrayIsReadAsItsElementsIntoSequenceClasses() throws Exception {
        final BigQuery client = mock(BigQuery.class);
        final BigQueryExecutor executor = new BigQueryExecutor(client);
        final TableResult array = pagedResult(StandardSQLTypeName.JSON, " [1, \"x\", {\"b\": 2}]");
        when(client.query(any(QueryJobConfiguration.class))).thenReturn(array);
        final List<Object> expected = List.of(1, "x", Map.of("b", 2));

        assertEquals(expected, executor.queryForSingleValue(List.class, "SELECT payload FROM t").get());
        assertEquals(expected, executor.queryForSingleNonNull(Collection.class, "SELECT payload FROM t").get());
        assertEquals(Set.copyOf(expected), executor.queryForSingleValue(Set.class, "SELECT payload FROM t").get());
        assertEquals(expected, List.copyOf(executor.queryForSingleValue(ArrayDeque.class, "SELECT payload FROM t").get()));
        assertArrayEquals(expected.toArray(), executor.queryForSingleValue(Object[].class, "SELECT payload FROM t").get());
        assertArrayEquals(new Object[] { expected }, BigQueryExecutor.toList(array, List[].class).get(0));
        // Text and Object targets keep the document itself.
        assertEquals(" [1, \"x\", {\"b\": 2}]", executor.queryForSingleValue(Object.class, "SELECT payload FROM t").get());

        doReturn(pagedResult(StandardSQLTypeName.JSON, "[1, 2]")).when(client).query(any(QueryJobConfiguration.class));
        assertArrayEquals(new String[] { "1", "2" }, executor.queryForSingleValue(String[].class, "SELECT payload FROM t").get());

        doReturn(pagedResult(StandardSQLTypeName.JSON, "[]")).when(client).query(any(QueryJobConfiguration.class));
        assertEquals(List.of(), executor.queryForSingleValue(List.class, "SELECT payload FROM t").get());

        // The collection's own rejection names the column.
        doReturn(pagedResult(StandardSQLTypeName.JSON, "[1, null]")).when(client).query(any(QueryJobConfiguration.class));
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> executor.queryForSingleValue(ArrayDeque.class, "SELECT payload FROM t"));
        assertTrue(e.getMessage().contains("payload"), e.getMessage());
    }

    public static class LongList extends ArrayList<Long> {
    }

    public static class ObjectListRow {
        public List<Object> payload;
        public Object[] array;
        public LongList longs;
        public List<ByteBuffer> buffers;
    }

    /**
     * A JSON value that is no array is the only element, decoded as for a bean property. Its raw text put a String into a
     * LongList, kept the quotes of a JSON string, and left a ByteBuffer[] element with no remaining bytes.
     */
    @Test
    void otherJsonValueIsTheOnlyDecodedElement() throws Exception {
        final BigQuery client = mock(BigQuery.class);
        final BigQueryExecutor executor = new BigQueryExecutor(client);

        for (final String json : List.of("7", "\"q\"", "\"[1]\"", "true", "1.5", "{\"b\": 2}", "[]", " [1, null]", "null")) {
            doReturn(pagedResult(StandardSQLTypeName.JSON, json)).when(client).query(any(QueryJobConfiguration.class));
            final ObjectListRow row = rowOf("payload", json);

            assertEquals(row.payload, executor.queryForSingleValue(List.class, "SELECT payload FROM t").orElse(null), json);
            assertArrayEquals(rowOf("array", json).array, executor.queryForSingleValue(Object[].class, "SELECT payload FROM t").orElse(null), json);
        }

        assertEquals(List.of("q"), rowOf("payload", "\"q\"").payload);

        doReturn(pagedResult(StandardSQLTypeName.JSON, "7")).when(client).query(any(QueryJobConfiguration.class));
        assertEquals(List.of(7L), executor.queryForSingleValue(LongList.class, "SELECT payload FROM t").get());

        doReturn(pagedResult(StandardSQLTypeName.JSON, "\"AQI=\"")).when(client).query(any(QueryJobConfiguration.class));
        assertEquals(ByteBuffer.wrap(new byte[] { 1, 2 }), executor.queryForSingleValue(ByteBuffer[].class, "SELECT payload FROM t").get()[0]);
    }

    private static ObjectListRow rowOf(final String name, final String json) {
        final FieldList fields = FieldList.of(Field.of(name, StandardSQLTypeName.JSON));
        return BigQueryExecutor.toEntity(fields, FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, json)), fields), ObjectListRow.class);
    }

    /** STRING text that merely starts with a bracket is not a document. It stays the only element. */
    @Test
    void bracketedStringTextStaysOneElement() throws Exception {
        final BigQuery client = mock(BigQuery.class);
        final BigQueryExecutor executor = new BigQueryExecutor(client);

        for (final String text : List.of("[draft] note", "[1, 2]")) {
            doReturn(pagedResult(StandardSQLTypeName.STRING, text)).when(client).query(any(QueryJobConfiguration.class));

            assertEquals(List.of(text), executor.queryForSingleValue(List.class, "SELECT payload FROM t").get());
            assertArrayEquals(new String[] { text }, executor.queryForSingleValue(String[].class, "SELECT payload FROM t").get());
        }
    }

    // A single-value query reads the first page, not the row iterator that toList uses.
    private static TableResult pagedResult(final StandardSQLTypeName type, final String value) {
        final TableResult result = scalarResult(type, value);
        final Iterable<FieldValueList> rows = result.iterateAll();
        when(result.getValues()).thenReturn(rows);
        return result;
    }
}
