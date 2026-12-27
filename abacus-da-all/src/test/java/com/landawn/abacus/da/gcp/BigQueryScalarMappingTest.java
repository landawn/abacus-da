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

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.AbstractMap;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.GregorianCalendar;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ArrayBlockingQueue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.TableResult;
import com.landawn.abacus.annotation.JsonXmlConfig;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.type.TypeFactory;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.stream.Stream;

/**
 * Scalar, numeric ({@code BIGNUMERIC}/{@code Number}), binary/calendar scalar, single-value mapper, and JSON scalar/sequence
 * mapping contracts for {@link BigQueryExecutor}.
 */
public class BigQueryScalarMappingTest extends BigQueryExecutorTestSupport {

    private static final String LITERAL = "9007199254740993.12345678901234567890";
    private static final BigDecimal AMOUNT = new BigDecimal(LITERAL);

    // ---------------------------------------------------------------------------------------------------------------------
    // BIGNUMERIC / Number precision and formatting
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    public void bigNumericRetainsPrecisionForRowsPropertiesAndSingleValueQueries() throws Exception {
        final FieldList fields = FieldList.of(Field.of("amount", StandardSQLTypeName.BIGNUMERIC));
        final FieldValueList row = FieldValueList.of(List.of(verifyCell(LITERAL)), fields);
        fixBqStubResult(fields, row);

        assertEquals(AMOUNT, BigQueryExecutor.toEntity(fields, row, Amount.class).amount());
        assertEquals(Optional.of(AMOUNT), BigQueryExecutor.toEntity(fields, row, OptionalAmount.class).amount());
        assertEquals(List.of(AMOUNT), BigQueryExecutor.extractData(mockTableResult, Amount.class).getColumn("amount"));
        assertEquals(AMOUNT, BigQueryExecutor.toList(mockTableResult, Number.class).getFirst());
        assertArrayEquals(new Number[] { AMOUNT }, BigQueryExecutor.toList(mockTableResult, Number[].class).getFirst());
        assertEquals(AMOUNT, executor.queryForSingleValue(Number.class, "SELECT amount FROM t").get());
        assertEquals(AMOUNT, N.convert(row, Number.class));
        assertEquals(LITERAL, BigQueryExecutor.toMap(fields, row).get("amount"));
    }

    @ParameterizedTest(name = "REPEATED numeric elements wrapped in FieldValue = {0}")
    @ValueSource(booleans = { true, false })
    public void repeatedNumbersUseTheSameRulesForArraysCollectionsAndWrappedElements(final boolean wrapped) {
        final FieldList fields = FieldList.of(fixBqRepeatedField("values", StandardSQLTypeName.BIGNUMERIC),
                fixBqRepeatedField("wrapped", StandardSQLTypeName.BIGNUMERIC), fixBqRepeatedField("array", StandardSQLTypeName.BIGNUMERIC));
        final FieldValue values = wrapped ? fixBqRepeated(verifyCell(LITERAL), verifyCell(null))
                : FieldValue.of(FieldValue.Attribute.REPEATED, Arrays.asList(LITERAL, null));
        final FieldValueList row = FieldValueList.of(List.of(values, values, values), fields);
        final Repeated result = BigQueryExecutor.toEntity(fields, row, Repeated.class);

        assertEquals(Arrays.asList(AMOUNT, null), result.values());
        assertEquals(List.of(Optional.of(AMOUNT), Optional.empty()), result.wrapped());
        assertArrayEquals(new Number[] { AMOUNT, null }, result.array());
    }

    @ParameterizedTest
    @EnumSource(value = StandardSQLTypeName.class, names = { "JSON", "STRING" })
    public void jsonTextRetainsNumberPropertiesElementsAndKeys(final StandardSQLTypeName type) throws Exception {
        final FieldList fields = FieldList.of(Field.of("data", type));
        final String json = "{\"detail\":{\"amount\":" + LITERAL + "},\"values\":[" + LITERAL + "],\"keys\":{\"" + LITERAL + "\":\"first\"}}";
        final FieldValueList row = FieldValueList.of(List.of(verifyCell(json)), fields);
        final Portfolio expected = new Portfolio(new Amount(AMOUNT), List.of(Optional.of(AMOUNT)), Map.of(AMOUNT, "first"));
        fixBqStubResult(fields, row);

        assertEquals(expected, BigQueryExecutor.toEntity(fields, row, Envelope.class).data());
        assertEquals(List.of(expected), BigQueryExecutor.extractData(mockTableResult, Envelope.class).getColumn("data"));
        assertEquals(expected, executor.queryForSingleValue(Portfolio.class, "SELECT data FROM t").get());
        assertEquals(json, executor.queryForSingleValue(String.class, "SELECT data FROM t").get());
    }

    @Test
    public void repeatedJsonBeanArraysAndListsPreserveNumericProperties() {
        final FieldList fields = FieldList.of(fixBqRepeatedField("values", StandardSQLTypeName.JSON), fixBqRepeatedField("array", StandardSQLTypeName.JSON));
        final FieldValue values = fixBqRepeated(verifyCell("{\"amount\":" + LITERAL + "}"));
        final FieldValueList row = FieldValueList.of(List.of(values, values), fields);
        final Amounts result = BigQueryExecutor.toEntity(fields, row, Amounts.class);

        assertEquals(List.of(new Amount(AMOUNT)), result.values());
        assertArrayEquals(new Amount[] { new Amount(AMOUNT) }, result.array());
    }

    @Test
    public void structNumbersPreservePrecisionInMapsAndQueues() {
        final Field amount = Field.of("amount", StandardSQLTypeName.BIGNUMERIC);
        final FieldList fields = FieldList.of(Field.of("values", StandardSQLTypeName.STRUCT, amount), Field.of("queue", StandardSQLTypeName.STRUCT, amount));
        final FieldValue record = fixBqRecord(verifyCell(LITERAL));
        final Structured result = BigQueryExecutor.toEntity(fields, FieldValueList.of(List.of(record, record), fields), Structured.class);

        assertEquals(Map.of("amount", AMOUNT), result.values());
        assertEquals(List.of(AMOUNT), List.copyOf(result.queue()));
    }

    @Test
    public void jsonAndStructKeysThatConvertToTheSameNumberCannotOverwriteOneAnother() {
        final FieldList jsonFields = FieldList.of(Field.of("data", StandardSQLTypeName.JSON));
        final FieldValueList jsonRow = FieldValueList.of(List.of(verifyCell("{\"1\":\"a\",\"01\":\"b\"}")), jsonFields);
        final FieldList structFields = FieldList
                .of(Field.of("data", StandardSQLTypeName.STRUCT, Field.of("1", StandardSQLTypeName.STRING), Field.of("01", StandardSQLTypeName.STRING)));
        final FieldValueList structRow = FieldValueList.of(List.of(fixBqRecord(verifyCell("a"), verifyCell("b"))), structFields);

        for (final Class<?> target : List.of(IntegralKeys.class, NumberKeys.class)) {
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(jsonFields, jsonRow, target));
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(structFields, structRow, target));
        }
    }

    @Test
    public void groupedNumbersUseTheFieldFormatOrTheDottedLeafOwnersClassFormat() {
        final String grouped = "9,007,199,254,740,993.12";
        final BigDecimal expected = new BigDecimal("9007199254740993.12");
        final FieldList fields = FieldList.of(Field.of("detail.amount", StandardSQLTypeName.STRING), Field.of("wrapped", StandardSQLTypeName.STRING));
        final FieldValueList row = FieldValueList.of(List.of(verifyCell(grouped), verifyCell(grouped)), fields);
        final Formatted result = BigQueryExecutor.toEntity(fields, row, Formatted.class);

        assertEquals(expected, result.detail().getAmount());
        assertEquals(Optional.of(expected), result.wrapped());
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Binary/calendar scalar targets, schema-less streams, and single-value mapper contracts
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    public void binaryScalarWithBeanAccessorsIsDecodedForListsAndStreams() throws Exception {
        final TableResult result = scalarResult(StandardSQLTypeName.BYTES, "AQID");
        final BigQuery client = mock(BigQuery.class);
        when(client.query(any(QueryJobConfiguration.class))).thenReturn(result);
        final BigQueryExecutor exec = new BigQueryExecutor(client);
        final ByteBuffer expected = ByteBuffer.wrap(new byte[] { 1, 2, 3 });

        assertEquals(expected, BigQueryExecutor.toList(result, ByteBuffer.class).get(0));
        assertEquals(expected, exec.stream(ByteBuffer.class, "SELECT payload FROM t").toList().get(0));
        assertEquals(expected, exec.stream(ByteBuffer.class, QueryJobConfiguration.of("SELECT payload FROM t")).toList().get(0));
    }

    @Test
    public void calendarScalarWithBeanAccessorsUsesReturnedTimestamp() {
        final TableResult result = scalarResult(StandardSQLTypeName.TIMESTAMP, "1718900000.123456");

        assertEquals(1_718_900_000_123L, BigQueryExecutor.toList(result, GregorianCalendar.class).get(0).getTimeInMillis());
    }

    @Test
    public void toEntityRejectsValueTypesThatOnlyLookLikeBeans() {
        final FieldList fields = FieldList.of(Field.of("timeInMillis", StandardSQLTypeName.INT64));
        final FieldValueList row = FieldValueList.of(List.of(verifyCell("1")), fields);

        for (final Class<?> target : List.of(GregorianCalendar.class, ByteBuffer.class, Holder.class)) {
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, row, target));
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(Schema.of(fields), row, target));
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(row, target));
        }
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, row, (Class<?>) null));

        // An entity class keeps mapping even if it also has a registered text form.
        TypeFactory.registerType(RegisteredEntity.class, (entity, parser) -> Long.toString(entity.timeInMillis), (text, parser) -> new RegisteredEntity());
        assertEquals(1L, BigQueryExecutor.toEntity(fields, row, RegisteredEntity.class).getTimeInMillis());
    }

    public static class RegisteredEntity {
        private long timeInMillis;

        public long getTimeInMillis() {
            return timeInMillis;
        }

        public void setTimeInMillis(final long timeInMillis) {
            this.timeInMillis = timeInMillis;
        }
    }

    @Test
    public void datasetScalarHintsKeepValuesRawEvenWhenColumnNamesMatchAccessors() throws Exception {
        final BigQuery client = mock(BigQuery.class);
        final BigQueryExecutor exec = new BigQueryExecutor(client);

        for (final String column : List.of("position", "limit", "time", "timeInMillis")) {
            final TableResult result = scalarResult(column, StandardSQLTypeName.INT64, "5");
            when(client.query(any(QueryJobConfiguration.class))).thenReturn(result);

            for (final Class<?> target : Arrays.asList(ByteBuffer.class, GregorianCalendar.class, Map.class, null)) {
                assertEquals(List.of("5"), BigQueryExecutor.extractData(result, target).getColumn(column), column + ": " + target);
                assertEquals(List.of("5"), exec.query(target, "SELECT " + column + " FROM t").getColumn(column), column + ": " + target);
            }
        }
    }

    @Test
    public void datasetBeanHintStillConvertsMatchingProperties() {
        final TableResult result = scalarResult("position", StandardSQLTypeName.INT64, "5");

        assertEquals(List.of(5), BigQueryExecutor.extractData(result, Position.class).getColumn("position"));
    }

    @Test
    public void streamScalarMapperUsesRowAttachedSchemaWhenTableSchemaIsNullAndValidatesEveryRow() throws Exception {
        final FieldList oneField = FieldList.of(Field.of("payload", StandardSQLTypeName.BYTES));
        final FieldValueList row1 = FieldValueList.of(List.of(verifyCell("AQID")), oneField);
        final FieldValueList rowNull = FieldValueList.of(List.of(verifyCell(null)), oneField);
        final TableResult schemaLessResult = mock(TableResult.class);
        when(schemaLessResult.getSchema()).thenReturn(null);
        when(schemaLessResult.iterateAll()).thenReturn(List.of(rowNull, row1));

        final BigQuery client = mock(BigQuery.class);
        when(client.query(any(QueryJobConfiguration.class))).thenReturn(schemaLessResult);
        final BigQueryExecutor exec = new BigQueryExecutor(client);

        final List<ByteBuffer> buffers = exec.stream(ByteBuffer.class, "SELECT payload FROM t").toList();
        assertEquals(Arrays.asList(null, ByteBuffer.wrap(new byte[] { 1, 2, 3 })), buffers);

        final FieldValueList wideRow = FieldValueList.of(List.of(verifyCell("1"), verifyCell("2")));
        final TableResult ragged = mock(TableResult.class);
        when(ragged.getSchema()).thenReturn(null);
        when(ragged.iterateAll()).thenReturn(List.of(FieldValueList.of(List.of(verifyCell("1"))), wideRow));
        when(client.query(any(QueryJobConfiguration.class))).thenReturn(ragged);

        assertThrows(IllegalArgumentException.class, () -> exec.stream(Long.class, "SELECT id FROM t").toList());

        final FieldList intField = FieldList.of(Field.of("n", StandardSQLTypeName.INT64));
        final TableResult primResult = mock(TableResult.class);
        when(primResult.getSchema()).thenReturn(Schema.of(intField));
        when(primResult.getTotalRows()).thenReturn(2L);
        when(primResult.getNumDmlAffectedRows()).thenReturn(null);
        when(primResult.iterateAll())
                .thenReturn(List.of(FieldValueList.of(List.of(verifyCell("7")), intField), FieldValueList.of(List.of(verifyCell(null)), intField)));
        assertEquals(List.of(7, 0), BigQueryExecutor.toList(primResult, int.class));
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void abstractMapRowClassFailsOnFirstRowNotWhenTheMapperIsBuilt() throws Exception {
        final FieldList fields = FieldList.of(Field.of("a", StandardSQLTypeName.STRING));
        final TableResult empty = mock(TableResult.class);
        when(empty.getSchema()).thenReturn(Schema.of(fields));
        when(empty.getTotalRows()).thenReturn(0L);
        when(empty.getNumDmlAffectedRows()).thenReturn(null);
        when(empty.iterateAll()).thenReturn(List.of());

        final BigQuery client = mock(BigQuery.class);
        when(client.query(any(QueryJobConfiguration.class))).thenReturn(empty);
        final BigQueryExecutor exec = new BigQueryExecutor(client);

        assertEquals(0, exec.stream(AbstractRowMap.class, "SELECT a FROM t").count());
        assertEquals(0, exec.stream(AbstractRowMap.class, QueryJobConfiguration.of("SELECT a FROM t")).count());
        assertEquals(List.of(), exec.list(AbstractRowMap.class, "SELECT a FROM t"));
        assertEquals(List.of(), BigQueryExecutor.toList(empty, AbstractRowMap.class));
        assertEquals(0, exec.query(AbstractRowMap.class, "SELECT a FROM t").size());

        final TableResult twoRows = mock(TableResult.class);
        when(twoRows.getSchema()).thenReturn(Schema.of(fields));
        when(twoRows.getTotalRows()).thenReturn(2L);
        when(twoRows.getNumDmlAffectedRows()).thenReturn(null);
        when(twoRows.iterateAll())
                .thenReturn(List.of(FieldValueList.of(List.of(verifyCell("x")), fields), FieldValueList.of(List.of(verifyCell("y")), fields)));
        when(client.query(any(QueryJobConfiguration.class))).thenReturn(twoRows);

        final Stream<AbstractRowMap> stream = exec.stream(AbstractRowMap.class, "SELECT a FROM t");
        assertThrows(IllegalArgumentException.class, stream::toList);
        assertThrows(IllegalArgumentException.class, () -> exec.list(AbstractRowMap.class, "SELECT a FROM t"));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toList(twoRows, AbstractRowMap.class));
        assertEquals(List.of("x", "y"), exec.query(AbstractRowMap.class, "SELECT a FROM t").getColumn("a"));

        final List<TreeMap> treeMaps = exec.stream(TreeMap.class, "SELECT a FROM t").toList();
        assertEquals(List.of(new TreeMap<>(Map.of("a", "x")), new TreeMap<>(Map.of("a", "y"))), treeMaps);
        assertTrue(treeMaps.stream().allMatch(TreeMap.class::isInstance));
    }

    @Test
    public void singleValueMapperChecksAssignabilityPerValueNotFromTheFirstRow() throws Exception {
        final FieldList fields = FieldList.of(Field.of("v", StandardSQLTypeName.STRING));
        final TableResult result = mock(TableResult.class);
        when(result.getSchema()).thenReturn(Schema.of(fields));
        when(result.getTotalRows()).thenReturn(4L);
        when(result.getNumDmlAffectedRows()).thenReturn(null);
        when(result.iterateAll()).thenReturn(List.of(FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, "abc")), fields),
                FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, 42)), fields),
                FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, null)), fields),
                FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, new StringBuilder("sb"))), fields)));

        final BigQuery client = mock(BigQuery.class);
        when(client.query(any(QueryJobConfiguration.class))).thenReturn(result);
        final BigQueryExecutor exec = new BigQueryExecutor(client);

        for (final List<CharSequence> rows : List.of(BigQueryExecutor.toList(result, CharSequence.class),
                exec.stream(CharSequence.class, "SELECT v FROM t").toList())) {
            assertEquals(4, rows.size());
            assertEquals("abc", rows.get(0));
            assertTrue(rows.get(1) instanceof CharSequence, String.valueOf(rows.get(1)));
            assertEquals("42", rows.get(1).toString());
            assertNull(rows.get(2));
            assertTrue(rows.get(3) instanceof StringBuilder, String.valueOf(rows.get(3)));
        }

        when(result.iterateAll()).thenReturn(List.of(FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, 7)), fields),
                FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, new StringBuilder("sb"))), fields)));
        final List<CharSequence> reversed = BigQueryExecutor.toList(result, CharSequence.class);
        assertEquals("7", reversed.get(0).toString());
        assertTrue(reversed.get(1) instanceof StringBuilder, String.valueOf(reversed.get(1)));
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // JSON array and scalar document single-value reads
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    public void jsonArrayIsReadAsItsElementsIntoSequenceClasses() throws Exception {
        final BigQuery client = mock(BigQuery.class);
        final BigQueryExecutor exec = new BigQueryExecutor(client);
        final TableResult array = pagedResult(StandardSQLTypeName.JSON, " [1, \"x\", {\"b\": 2}]");
        when(client.query(any(QueryJobConfiguration.class))).thenReturn(array);
        final List<Object> expected = List.of(1, "x", Map.of("b", 2));

        assertEquals(expected, exec.queryForSingleValue(List.class, "SELECT payload FROM t").get());
        assertEquals(expected, exec.queryForSingleNonNull(Collection.class, "SELECT payload FROM t").get());
        assertEquals(Set.copyOf(expected), exec.queryForSingleValue(Set.class, "SELECT payload FROM t").get());
        assertEquals(expected, List.copyOf(exec.queryForSingleValue(ArrayDeque.class, "SELECT payload FROM t").get()));
        assertArrayEquals(expected.toArray(), exec.queryForSingleValue(Object[].class, "SELECT payload FROM t").get());
        assertArrayEquals(new Object[] { expected }, BigQueryExecutor.toList(array, List[].class).get(0));
        assertEquals(" [1, \"x\", {\"b\": 2}]", exec.queryForSingleValue(Object.class, "SELECT payload FROM t").get());

        doReturn(pagedResult(StandardSQLTypeName.JSON, "[1, 2]")).when(client).query(any(QueryJobConfiguration.class));
        assertArrayEquals(new String[] { "1", "2" }, exec.queryForSingleValue(String[].class, "SELECT payload FROM t").get());

        doReturn(pagedResult(StandardSQLTypeName.JSON, "[]")).when(client).query(any(QueryJobConfiguration.class));
        assertEquals(List.of(), exec.queryForSingleValue(List.class, "SELECT payload FROM t").get());

        doReturn(pagedResult(StandardSQLTypeName.JSON, "[1, null]")).when(client).query(any(QueryJobConfiguration.class));
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> exec.queryForSingleValue(ArrayDeque.class, "SELECT payload FROM t"));
        assertTrue(e.getMessage().contains("payload"), e.getMessage());
    }

    @Test
    public void otherJsonValueIsTheOnlyDecodedElement() throws Exception {
        final BigQuery client = mock(BigQuery.class);
        final BigQueryExecutor exec = new BigQueryExecutor(client);

        for (final String json : List.of("7", "\"q\"", "\"[1]\"", "true", "1.5", "{\"b\": 2}", "[]", " [1, null]", "null")) {
            doReturn(pagedResult(StandardSQLTypeName.JSON, json)).when(client).query(any(QueryJobConfiguration.class));
            final ObjectListRow row = rowOf("payload", json);

            assertEquals(row.payload, exec.queryForSingleValue(List.class, "SELECT payload FROM t").orElse(null), json);
            assertArrayEquals(rowOf("array", json).array, exec.queryForSingleValue(Object[].class, "SELECT payload FROM t").orElse(null), json);
        }

        assertEquals(List.of("q"), rowOf("payload", "\"q\"").payload);

        doReturn(pagedResult(StandardSQLTypeName.JSON, "7")).when(client).query(any(QueryJobConfiguration.class));
        assertEquals(List.of(7L), exec.queryForSingleValue(LongList.class, "SELECT payload FROM t").get());

        doReturn(pagedResult(StandardSQLTypeName.JSON, "\"AQI=\"")).when(client).query(any(QueryJobConfiguration.class));
        assertEquals(ByteBuffer.wrap(new byte[] { 1, 2 }), exec.queryForSingleValue(ByteBuffer[].class, "SELECT payload FROM t").get()[0]);
    }

    @Test
    public void bracketedStringTextStaysOneElement() throws Exception {
        final BigQuery client = mock(BigQuery.class);
        final BigQueryExecutor exec = new BigQueryExecutor(client);

        for (final String text : List.of("[draft] note", "[1, 2]")) {
            doReturn(pagedResult(StandardSQLTypeName.STRING, text)).when(client).query(any(QueryJobConfiguration.class));

            assertEquals(List.of(text), exec.queryForSingleValue(List.class, "SELECT payload FROM t").get());
            assertArrayEquals(new String[] { text }, exec.queryForSingleValue(String[].class, "SELECT payload FROM t").get());
        }
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Helpers & fixture types
    // ---------------------------------------------------------------------------------------------------------------------

    private static TableResult scalarResult(final StandardSQLTypeName type, final String value) {
        return scalarResult("payload", type, value);
    }

    private static TableResult scalarResult(final String name, final StandardSQLTypeName type, final String value) {
        final FieldList fields = FieldList.of(Field.of(name, type));
        final FieldValueList row = FieldValueList.of(List.of(verifyCell(value)), fields);
        final TableResult result = mock(TableResult.class);
        when(result.getSchema()).thenReturn(Schema.of(fields));
        when(result.getTotalRows()).thenReturn(1L);
        when(result.getNumDmlAffectedRows()).thenReturn(null);
        when(result.iterateAll()).thenReturn(List.of(row));
        return result;
    }

    private static TableResult pagedResult(final StandardSQLTypeName type, final String value) {
        final TableResult result = scalarResult(type, value);
        final Iterable<FieldValueList> rows = result.iterateAll();
        when(result.getValues()).thenReturn(rows);
        return result;
    }

    @Test
    public void scalarJsonByteBufferAndRawRecordReadsCoverClassLevelAndFallbackBranches() throws Exception {
        // checkBufferSource with declaredType == null (INT64 -> ByteBuffer[] rejects non-BYTES/STRING/JSON source at L1502)
        final FieldList intField = FieldList.of(Field.of("n", StandardSQLTypeName.INT64));
        fixBqStubResult(intField, FieldValueList.of(List.of(verifyCell("123")), intField));
        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleValue(ByteBuffer[].class, "SELECT n FROM t"));

        // decodeClassValue: JSON -> Object[] (L3778), STRING -> BufferHolder (holdsByteBufferType at L3779), schema-less -> ArrayDeque with null (L3780)
        final FieldList jsonField = FieldList.of(Field.of("payload", StandardSQLTypeName.JSON));
        fixBqStubResult(jsonField, FieldValueList.of(List.of(verifyCell("[1,2]")), jsonField));
        final Object[] jsonArr = executor.queryForSingleValue(Object[].class, "SELECT payload FROM t").orElseThrow();
        assertEquals(2, jsonArr.length);

        final FieldList strField = FieldList.of(Field.of("payload", StandardSQLTypeName.STRING));
        fixBqStubResult(strField, FieldValueList.of(List.of(verifyCell("{\"buf\":\"AQI=\"}")), strField));
        final BufferHolder holder = executor.queryForSingleValue(BufferHolder.class, "SELECT payload FROM t").orElseThrow();
        assertArrayEquals(new byte[] { 1, 2 }, new byte[] { holder.buf().get(), holder.buf().get() });

        // REPEATED JSON -> BufferHolder[] (L2416 holdsByteBufferType on ObjectArray)
        final FieldList repJson = FieldList.of(fixBqRepeatedField("arr", StandardSQLTypeName.JSON));
        final BufferHolderArray bha = BigQueryExecutor.toEntity(repJson, FieldValueList.of(List.of(fixBqRepeated(verifyCell("{\"buf\":\"AQI=\"}"))), repJson),
                BufferHolderArray.class);
        assertEquals(1, bha.arr().length);
        assertEquals(2, bha.arr()[0].buf().remaining());

        // Schema-less queryForSingleValue(BufferDeque.class) with "[null]" -> decodeJson field == null (L3780)
        when(mockTableResult.getSchema()).thenReturn(null);
        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockTableResult.getValues()).thenReturn(List.of(FieldValueList.of(List.of(verifyCell("[null]")))));
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);
        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleValue(BufferDeque.class, "SELECT payload FROM t"));

        // JSON "null" read into StringBuilder (CharSequence != String, L3926) and Optional (wrapper, L3927), plus unquoted JSON Base64 -> ByteBuffer (L3878)
        fixBqStubResult(jsonField, FieldValueList.of(List.of(verifyCell("null")), jsonField));
        assertEquals("null", executor.queryForSingleValue(StringBuilder.class, "SELECT payload FROM t").orElseThrow().toString());
        assertEquals(Optional.of("null"), executor.queryForSingleValue(Optional.class, "SELECT payload FROM t").orElseThrow());

        fixBqStubResult(jsonField, FieldValueList.of(List.of(verifyCell("AQI=")), jsonField));
        final ByteBuffer unquoted = executor.queryForSingleValue(ByteBuffer.class, "SELECT payload FROM t").orElseThrow();
        assertArrayEquals(new byte[] { 1, 2 }, new byte[] { unquoted.get(), unquoted.get() });

        // Single-column row holding a RECORD read into Serializable via readRow keeps raw FieldValueList (keepsRawRecord true at L4564)
        final FieldList recCol = FieldList.of(fixBq2Struct("s", FieldList.of(Field.of("k", StandardSQLTypeName.STRING))));
        final FieldValueList inner = FieldValueList.of(List.of(verifyCell("v")), FieldList.of(Field.of("k", StandardSQLTypeName.STRING)));
        final FieldValueList outerRow = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.RECORD, inner)), recCol);
        final java.lang.reflect.Method readRow = BigQueryExecutor.class.getDeclaredMethod("readRow", FieldList.class, FieldValueList.class, Class.class);
        readRow.setAccessible(true);
        assertEquals(inner, readRow.invoke(null, recCol, outerRow, java.io.Serializable.class));
    }

    private static ObjectListRow rowOf(final String name, final String json) {
        final FieldList fields = FieldList.of(Field.of(name, StandardSQLTypeName.JSON));
        return BigQueryExecutor.toEntity(fields, FieldValueList.of(List.of(verifyCell(json)), fields), ObjectListRow.class);
    }

    public record Amount(Number amount) {
    }

    public record OptionalAmount(Optional<Number> amount) {
    }

    public record Amounts(List<Amount> values, Amount[] array) {
    }

    public record Repeated(List<Number> values, List<Optional<Number>> wrapped, Number[] array) {
    }

    public record Portfolio(Amount detail, List<Optional<Number>> values, Map<Number, String> keys) {
    }

    public record Envelope(Portfolio data) {
    }

    public record Structured(Map<String, Number> values, ArrayBlockingQueue<Number> queue) {
    }

    public record IntegralKeys(Map<Long, String> data) {
    }

    public record NumberKeys(Map<Number, String> data) {
    }

    public record Formatted(Price detail, @JsonXmlField(numberFormat = "#,##0.00") Optional<Number> wrapped) {
    }

    @JsonXmlConfig(numberFormat = "#,##0.00")
    public static class Price {
        private Number amount;

        public Number getAmount() {
            return amount;
        }

        public void setAmount(final Number amount) {
            this.amount = amount;
        }
    }

    public abstract static class AbstractRowMap extends AbstractMap<String, Object> {
    }

    public record Position(int position) {
    }

    public static class LongList extends ArrayList<Long> {
        private static final long serialVersionUID = 1L;
    }

    public static class ObjectListRow {
        public List<Object> payload;
        public Object[] array;
        public LongList longs;
        public List<ByteBuffer> buffers;
    }

    public record BufferHolder(ByteBuffer buf) {
    }

    public record BufferHolderArray(BufferHolder[] arr) {
    }

    public static class BufferDeque extends ArrayDeque<ByteBuffer> {
        private static final long serialVersionUID = 1L;
    }
}
