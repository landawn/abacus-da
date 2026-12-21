package com.landawn.abacus.da.gcp;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;

import com.google.cloud.Date;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldElementType;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.QueryParameterValue;
import com.google.cloud.bigquery.Range;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.TableResult;
import com.landawn.abacus.annotation.AccessFieldByMethod;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.annotation.ReadOnly;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.u.Nullable;

class BigQueryExecutorConsistencyTest extends BigQueryExecutorTestSupport {

    public record CaseColumns(@ReadOnly @Column(name = "UPC") Long legacy, @Column(name = "upc") String code, String label) {
    }

    public record Mirrored(@Id @Column(name = "label") String id, @Column(name = "id") String label) {
    }

    @Test
    void exactColumnNamesTakePrecedenceOverCaseFoldedAliases() throws Exception {
        final FieldList fields = FieldList.of(Field.of("upc", StandardSQLTypeName.STRING));
        final FieldValueList row = FieldValueList.of(List.of(verifyCell("sku")), fields);
        fixBqStubResult(fields, row);
        final CaseColumns expected = new CaseColumns(null, "sku", null);

        assertEquals(expected, BigQueryExecutor.toEntity(fields, row, CaseColumns.class));
        assertEquals(List.of(expected), BigQueryExecutor.toList(mockTableResult, CaseColumns.class));
        assertEquals("sku", BigQueryExecutor.extractData(mockTableResult, CaseColumns.class).get(0, 0));
    }

    @Test
    void anExplicitKeyColumnUsesItsExactSpellingBeforeAnEarlierReadOnlyAlias() throws Exception {
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);
        executor.update(new CaseColumns(null, "sku", "text"), Set.of("upc"));
        assertLabelUpdate("upc", "text", "sku");
    }

    private void assertLabelUpdate(final String keyColumn, final String label, final String key) throws Exception {
        final ArgumentCaptor<QueryJobConfiguration> request = ArgumentCaptor.forClass(QueryJobConfiguration.class);
        verify(mockBigQuery).query(request.capture());
        final QueryJobConfiguration update = request.getValue();
        assertTrue(update.getQuery().endsWith(" SET label = ? WHERE " + keyColumn + " = ?"), update::getQuery);
        assertEquals(List.of(label, key), update.getPositionalParameters().stream().map(QueryParameterValue::getValue).toList());
    }

    @Test
    void generatedAliasesStillReferToJavaPropertiesWhenColumnNamesAreSwapped() throws Exception {
        final FieldList fields = FieldList.of(Field.of("id", StandardSQLTypeName.STRING), Field.of("label", StandardSQLTypeName.STRING));
        fixBqStubResult(fields, FieldValueList.of(List.of(verifyCell("key"), verifyCell("text")), fields));
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        assertEquals(List.of(new Mirrored("key", "text")), executor.list(Mirrored.class, List.of("id", "label"), null));
        assertTrue(captureGeneratedSql().contains("SELECT label AS `id`, id AS `label`"));
    }

    public record View(String id) {
        public LocalDate getDay() {
            return LocalDate.EPOCH;
        }

        public Visit getVisit() {
            return new Visit();
        }
    }

    @Test
    void computedRecordPropertiesAreNotDecodedEvenThroughDottedPaths() throws Exception {
        for (final String name : List.of("day", "visit.zip")) {
            final FieldList fields = FieldList.of(Field.of("id", StandardSQLTypeName.STRING), Field.of(name, StandardSQLTypeName.STRING));
            final FieldValueList row = FieldValueList.of(List.of(verifyCell("1"), verifyCell("invalid")), fields);
            fixBqStubResult(fields, row);

            assertEquals(new View("1"), BigQueryExecutor.toEntity(fields, row, View.class));
            assertEquals(List.of(new View("1")), BigQueryExecutor.toList(mockTableResult, View.class));
            assertEquals("invalid", BigQueryExecutor.extractData(mockTableResult, View.class).get(0, 1));
        }
    }

    public static class Box<T> {
        private T value;

        public T getValue() {
            return value;
        }

        public void setValue(final T value) {
            this.value = value;
        }
    }

    public static class TextBox extends Box<StringBuilder> {
    }

    public record Message(TextBox text) {
    }

    @Test
    void dottedTypeVariableIsConvertedBeforeTheErasedSetter() throws Exception {
        final FieldList fields = FieldList.of(Field.of("text.value", StandardSQLTypeName.STRING));
        final FieldValueList row = FieldValueList.of(List.of(verifyCell("message")), fields);
        fixBqStubResult(fields, row);

        final Message message = BigQueryExecutor.toEntity(fields, row, Message.class);
        assertEquals("message", message.text().getValue().toString());
        assertInstanceOf(StringBuilder.class, BigQueryExecutor.extractData(mockTableResult, Message.class).get(0, 0));
    }

    public record Schedule(List<Optional<Map<String, List<Date>>>> weeks) {
    }

    public record CalendarView(Map<String, Optional<Date>> days, List<List<Date>> periods, List<Map<String, Date>> weeks) {
    }

    @Test
    void datesInNestedContainersUseTheFieldSchemaForEachElement() throws Exception {
        final Field day = Field.of("day", StandardSQLTypeName.DATE);
        final FieldList fields = FieldList.of(Field.of("days", StandardSQLTypeName.STRUCT, day, Field.of("other", StandardSQLTypeName.DATE)),
                Field.of("periods", StandardSQLTypeName.STRUCT, fixBqRepeatedField("period", StandardSQLTypeName.DATE)),
                verifyRepeatedStruct("weeks", FieldList.of(day)));
        final String date = "2026-01-15";
        final FieldValueList row = FieldValueList.of(List.of(fixBqRecord(verifyCell(date), verifyCell(null)), fixBqRecord(fixBqRepeated(verifyCell(date))),
                fixBqRepeated(fixBqRecord(verifyCell(date)))), fields);
        fixBqStubResult(fields, row);

        final Date expected = Date.parseDate(date);
        final CalendarView view = new CalendarView(Map.of("day", Optional.of(expected), "other", Optional.empty()), List.of(List.of(expected)),
                List.of(Map.of("day", expected)));
        assertEquals(view, BigQueryExecutor.toEntity(fields, row, CalendarView.class));
        final var data = BigQueryExecutor.extractData(mockTableResult, CalendarView.class);
        assertEquals(view.days(), data.get(0, 0));
        assertEquals(view.periods(), data.get(0, 1));
        assertEquals(view.weeks(), data.get(0, 2));
        assertEquals(List.of(Map.of("day", date)), BigQueryExecutor.toMap(fields, row).get("weeks"));
    }

    public record Attachments(Map<String, Map<String, ByteBuffer>> files) {
    }

    public record Document(Instant created, ByteBuffer contents) {
    }

    public record Documents(Map<String, Document> named, List<Optional<Document>> documents) {
    }

    @Test
    void beanElementsOfStructContainersKeepTheirNativeFieldSchema() throws Exception {
        final Field entry = Field.of("entry", StandardSQLTypeName.STRUCT, Field.of("created", StandardSQLTypeName.TIMESTAMP),
                Field.of("contents", StandardSQLTypeName.BYTES));
        final FieldList fields = FieldList.of(Field.of("named", StandardSQLTypeName.STRUCT, entry),
                Field.of("documents", StandardSQLTypeName.STRUCT, entry, Field.of("missing", StandardSQLTypeName.STRUCT, entry)));
        final FieldValue cell = fixBqRecord(verifyCell("1718900000.5"), verifyCell("AQID"));
        final FieldValueList row = FieldValueList.of(List.of(fixBqRecord(cell), fixBqRecord(cell, verifyCell(null))), fields);
        fixBqStubResult(fields, row);

        final Document document = new Document(Instant.ofEpochSecond(1718900000L, 500_000_000L), ByteBuffer.wrap(new byte[] { 1, 2, 3 }));
        final Documents expected = new Documents(Map.of("entry", document), List.of(Optional.of(document), Optional.empty()));
        assertEquals(expected, BigQueryExecutor.toEntity(fields, row, Documents.class));
        final var dataset = BigQueryExecutor.extractData(mockTableResult, Documents.class);
        assertEquals(expected.named(), dataset.get(0, 0));
        assertEquals(expected.documents(), dataset.get(0, 1));
        assertEquals(Map.of("entry", Map.of("created", "1718900000.5", "contents", "AQID")), BigQueryExecutor.toMap(fields, row).get("named"));
    }

    public record DateArrays(List<Optional<Date[]>> periods, ByteBuffer[][] files) {
    }

    @Test
    void eachRepeatedStructCanSupplyAnArrayOfDecodedFields() throws Exception {
        final FieldList fields = FieldList.of(verifyRepeatedStruct("periods", FieldList.of(Field.of("day", StandardSQLTypeName.DATE))),
                verifyRepeatedStruct("files", FieldList.of(Field.of("contents", StandardSQLTypeName.BYTES))));
        final FieldValueList row = FieldValueList
                .of(List.of(fixBqRepeated(fixBqRecord(verifyCell("2026-01-15")), verifyCell(null)), fixBqRepeated(fixBqRecord(verifyCell("AQID")))), fields);
        final DateArrays view = BigQueryExecutor.toEntity(fields, row, DateArrays.class);

        assertEquals(Date.parseDate("2026-01-15"), view.periods().getFirst().orElseThrow()[0]);
        assertEquals(Optional.empty(), view.periods().getLast());
        assertEquals(ByteBuffer.wrap(new byte[] { 1, 2, 3 }), view.files()[0][0]);
    }

    public record Periods(Map<String, Range> named, List<Map<String, Range>> groups, Map<String, String> labels) {
    }

    @Test
    void rangeObjectsAndLiteralsInTypedMapsUseTheSameBoundsAndPreserveOtherStructuredText() throws Exception {
        final FieldElementType date = FieldElementType.newBuilder().setType("DATE").build();
        final Field span = Field.newBuilder("span", StandardSQLTypeName.RANGE).setRangeElementType(date).build();
        final Field details = Field.of("details", StandardSQLTypeName.STRUCT, Field.of("code", StandardSQLTypeName.STRING));
        final FieldList fields = FieldList.of(Field.of("named", StandardSQLTypeName.STRUCT, span), verifyRepeatedStruct("groups", FieldList.of(span)),
                Field.of("labels", StandardSQLTypeName.STRUCT, span, details));
        final String literal = "[2026-01-15, NULL)";
        final Range value = Range.of(literal, date);
        final FieldValue cell = FieldValue.of(FieldValue.Attribute.RANGE, value);
        final FieldValueList row = FieldValueList
                .of(List.of(fixBqRecord(cell), fixBqRepeated(fixBqRecord(verifyCell(literal))), fixBqRecord(cell, fixBqRecord(verifyCell("A")))), fields);
        final Periods periods = BigQueryExecutor.toEntity(fields, row, Periods.class);

        assertEquals(Map.of("span", value), periods.named());
        assertEquals(List.of(periods.named()), periods.groups());
        assertEquals("[2026-01-15, UNBOUNDED)", periods.labels().get("span"));
        assertEquals(com.landawn.abacus.util.N.toJson(Map.of("code", "A")), periods.labels().get("details"));
    }

    public record UntypedAttachments(Map<String, Object> files) {
    }

    @Test
    void bytesInNestedStructMapsAreReadableAndUntypedMapsRetainTheEncodedText() throws Exception {
        final Field inner = Field.of("entry", StandardSQLTypeName.STRUCT, Field.of("contents", StandardSQLTypeName.BYTES));
        final FieldList fields = FieldList.of(Field.of("files", StandardSQLTypeName.STRUCT, inner));
        final FieldValueList row = FieldValueList.of(List.of(fixBqRecord(fixBqRecord(verifyCell("AQID")))), fields);
        fixBqStubResult(fields, row);

        final Map<?, ?> expected = Map.of("entry", Map.of("contents", ByteBuffer.wrap(new byte[] { 1, 2, 3 })));
        assertEquals(expected, BigQueryExecutor.toEntity(fields, row, Attachments.class).files());
        assertEquals(expected, BigQueryExecutor.extractData(mockTableResult, Attachments.class).get(0, 0));
        assertEquals(Map.of("entry", Map.of("contents", "AQID")), BigQueryExecutor.toEntity(fields, row, UntypedAttachments.class).files());

        final FieldValueList invalid = FieldValueList.of(List.of(fixBqRecord(fixBqRecord(verifyCell("***")))), fields);
        final var failure = assertThrows(IllegalStateException.class, () -> BigQueryExecutor.toEntity(fields, invalid, Attachments.class));
        assertInstanceOf(IllegalArgumentException.class, failure.getCause());
    }

    @Test
    void wrappedMapsInRepeatedRecordsRetainNativeDateElements() throws Exception {
        final FieldList days = FieldList.of(fixBqRepeatedField("days", StandardSQLTypeName.DATE));
        final FieldList fields = FieldList.of(verifyRepeatedStruct("weeks", days));
        final FieldValueList row = FieldValueList.of(List.of(fixBqRepeated(fixBqRecord(fixBqRepeated(verifyCell("2026-01-15"))))), fields);
        fixBqStubResult(fields, row);

        final List<?> expected = List.of(Optional.of(Map.of("days", List.of(Date.parseDate("2026-01-15")))));
        assertEquals(expected, BigQueryExecutor.toEntity(fields, row, Schedule.class).weeks());
        assertEquals(expected, BigQueryExecutor.extractData(mockTableResult, Schedule.class).get(0, 0));
    }

    public record WrappedSchedule(List<Map<CharSequence, Optional<List<Date>>>> weeks) {
    }

    public record ArraySchedule(List<Map<String, Date[]>> weeks) {
    }

    @Test
    void aShortRepeatedRecordCannotSilentlyDropAMapEntry() throws Exception {
        final FieldList days = FieldList.of(fixBqRepeatedField("days", StandardSQLTypeName.DATE));
        final FieldList fields = FieldList.of(verifyRepeatedStruct("weeks", days));
        final FieldValueList row = FieldValueList.of(List.of(fixBqRepeated(fixBqRecord(fixBqRepeated(verifyCell("2026-01-15"))), fixBqRecord())), fields);
        fixBqStubResult(fields, row);

        final String message = "Schema field count (1) does not match row value count (0)";
        assertEquals(message, assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, row, Schedule.class)).getMessage());
        assertEquals(message, assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.extractData(mockTableResult, Schedule.class)).getMessage());
    }

    @Test
    void repeatedStructMapsDecodeWrappedCollectionsAlongsideNullElements() throws Exception {
        final FieldList days = FieldList.of(fixBqRepeatedField("days", StandardSQLTypeName.DATE));
        final FieldList fields = FieldList.of(verifyRepeatedStruct("weeks", days));
        final FieldValueList row = FieldValueList.of(List.of(fixBqRepeated(fixBqRecord(fixBqRepeated(verifyCell("2026-01-15"))), verifyCell(null))), fields);
        fixBqStubResult(fields, row);

        final Date day = Date.parseDate("2026-01-15");
        final List<?> expected = Arrays.asList(Map.of("days", Optional.of(List.of(day))), null);
        assertEquals(expected, BigQueryExecutor.toEntity(fields, row, WrappedSchedule.class).weeks());
        assertEquals(expected, BigQueryExecutor.extractData(mockTableResult, WrappedSchedule.class).get(0, 0));
        assertEquals(List.of(Optional.of(Map.of("days", List.of(day))), Optional.empty()), BigQueryExecutor.toEntity(fields, row, Schedule.class).weeks());
        assertEquals(day, BigQueryExecutor.toEntity(fields, row, ArraySchedule.class).weeks().get(0).get("days")[0]);
    }

    @AccessFieldByMethod
    public static class ChangingBean {
        @Id
        @Column(name = "bean_id")
        private Long id;
        private String label;
        int reads;

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }

        public String getLabel() {
            if (++reads > 1) {
                throw new AssertionError("Value read again after validation");
            }

            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    @Test
    void updateBindsTheSameValueThatPassedTheNullCheck() throws Exception {
        final ChangingBean entity = new ChangingBean();
        entity.setId(12L);
        entity.setLabel("first");
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        executor.update(entity);
        assertLabelUpdate("bean_id", "first", "12");
        assertEquals(1, entity.reads);
    }

    @Test
    void emptyInsertDoesNotReadTheEntityAgain() {
        final ChangingBean entity = new ChangingBean();
        assertThrows(IllegalArgumentException.class, () -> executor.insert(entity));
        assertEquals(1, entity.reads);
        verifyNoInteractions(mockBigQuery);
    }

    @Test
    void missingIdsAndDuplicateKeyAliasesFailBeforeSubmission() {
        final ChangingBean entity = new ChangingBean();
        entity.setId(12L);
        entity.setLabel("first");

        assertThrows(IllegalArgumentException.class, () -> executor.delete(TestEntity.class, (Object) null));
        assertThrows(IllegalArgumentException.class, () -> executor.exists(TestEntity.class, ""));
        assertThrows(IllegalArgumentException.class, () -> executor.update(entity, Set.of("id", "bean_id")));
        verifyNoInteractions(mockBigQuery);
    }

    @Test
    void updatesCannotChangeKeysThroughAliasesOrNamingPolicy() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> executor.update(new Overlap("before", "after", "value")));
        assertThrows(IllegalArgumentException.class, () -> executor.update(new SameColumn("before", "after", "value")));
        assertThrows(IllegalArgumentException.class, () -> executor.update(new Overlap("before", "after", "value"), Set.of("id", "userId")));
        verifyNoInteractions(mockBigQuery);

        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);
        executor.update(new Overlap("before", null, "value"));
        assertLabelUpdate("user_id", "value", "before");
    }

    public record Overlap(@Id @Column(name = "user_id") String id, String userId, String label) {
    }

    public record SameColumn(@Id @Column(name = "uid") String id, @Column(name = "uid") String alias, String label) {
    }

    public record QuotedKey(@Id @Column(name = "`user_id`") String id, String userId, String label) {
    }

    public record QuotedAssignment(@Id String id, @Column(name = "`ID`") String alias, String label) {
    }

    public record QuotedPath(@Id @Column(name = "user.`id`") String id, @Column(name = "`user`.id") String alias, String label) {
    }

    @Test
    void backticksOnEitherSideOfAnUpdateDoNotHideAKeyCollision() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> executor.update(new QuotedKey("old", "new", "test")));
        assertThrows(IllegalArgumentException.class, () -> executor.update(new QuotedAssignment("old", "new", "test")));
        assertThrows(IllegalArgumentException.class, () -> executor.update(new QuotedPath("old", "new", "test")));
        verifyNoInteractions(mockBigQuery);

        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);
        executor.update(new QuotedKey("old", null, "test"));
        assertLabelUpdate("`user_id`", "test", "old");
    }

    public record WrappedKey(@Id Optional<String> id, String label) {
    }

    @Test
    void emptyWrappedKeysFailBeforeSubmission() {
        assertThrows(IllegalArgumentException.class, () -> executor.update(new WrappedKey(Optional.empty(), "value")));
        assertThrows(IllegalArgumentException.class, () -> executor.delete(new WrappedKey(Optional.of(""), "value")));
        assertThrows(IllegalArgumentException.class, () -> executor.exists(WrappedKey.class, Optional.of(Optional.empty())));
        verifyNoInteractions(mockBigQuery);
    }

    @Test
    void emptyPrimitiveOptionalsAndTypedSqlNullCannotMatchAKey() {
        assertThrows(IllegalArgumentException.class, () -> executor.exists(TestEntity.class, java.util.OptionalLong.empty()));
        assertThrows(IllegalArgumentException.class, () -> executor.delete(TestEntity.class, Optional.of(com.landawn.abacus.util.u.OptionalInt.empty())));
        assertThrows(IllegalArgumentException.class, () -> executor.delete(TestEntity.class, QueryParameterValue.int64((Long) null)));
        assertThrows(IllegalArgumentException.class, () -> executor.exists(TestEntity.class, QueryParameterValue.string("")));
        verifyNoInteractions(mockBigQuery);

        BigQueryExecutor.idsToCondition(TestEntity.class, java.util.OptionalLong.of(0L));
        BigQueryExecutor.idsToCondition(TestEntity.class, com.landawn.abacus.util.u.OptionalInt.of(0));
        BigQueryExecutor.idsToCondition(TestEntity.class, QueryParameterValue.int64(0L));
        BigQueryExecutor.idsToCondition(TestEntity.class, QueryParameterValue.struct(Map.of("id", QueryParameterValue.int64(0L))));
    }

    @Test
    void compositeValuesUseTheirOwnPayloadWhenValidatingKeys() throws Exception {
        final var date = com.google.cloud.bigquery.FieldElementType.newBuilder().setType("DATE").build();
        final QueryParameterValue range = QueryParameterValue.range(com.google.cloud.bigquery.Range.of("[2026-01-01, UNBOUNDED)", date));
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        executor.exists(TestEntity.class, range);

        final ArgumentCaptor<QueryJobConfiguration> request = ArgumentCaptor.forClass(QueryJobConfiguration.class);
        verify(mockBigQuery).query(request.capture());
        assertEquals(List.of(range), request.getValue().getPositionalParameters());
    }

    @ParameterizedTest
    @EnumSource(value = StandardSQLTypeName.class, names = { "ARRAY", "STRUCT", "RANGE" })
    void typedSqlNullCompositeKeysFailBeforeSubmission(final StandardSQLTypeName type) {
        final QueryParameterValue missing = QueryParameterValue.newBuilder().setType(type).build();

        assertThrows(IllegalArgumentException.class, () -> executor.delete(TestEntity.class, missing));
        assertThrows(IllegalArgumentException.class, () -> executor.exists(TestEntity.class, Optional.of(missing)));
        verifyNoInteractions(mockBigQuery);
    }

    @Test
    void existenceChecksReadPagesWhenTheRowCountIsUnknown() throws Exception {
        final TableResult next = mock(TableResult.class);
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);
        when(mockTableResult.getTotalRows()).thenReturn(-1L);
        when(mockTableResult.getValues()).thenReturn(List.of());
        when(mockTableResult.hasNextPage()).thenReturn(true);
        when(mockTableResult.getNextPage()).thenReturn(next);
        when(next.getValues()).thenReturn(List.of(FieldValueList.of(List.of(verifyCell("42"))))).thenReturn(List.of());

        assertTrue(executor.exists(TestEntity.class, 42L));
        assertFalse(executor.exists(TestEntity.class, 42L));
    }

    @Test
    void singleValueQueriesRejectRowsWithoutColumns() throws Exception {
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);
        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockTableResult.getValues()).thenReturn(List.of(FieldValueList.of(List.of())));

        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleValue(Long.class, "SELECT n FROM t"));
        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleNonNull(Long.class, "SELECT n FROM t"));
    }

    @Test
    void singleValueReadsFollowEmptyPagesAndDoNotFetchBeyondTheFirstRow() throws Exception {
        final TableResult next = mock(TableResult.class);
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);
        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockTableResult.getValues()).thenReturn(List.of());
        when(mockTableResult.hasNextPage()).thenReturn(true);
        when(mockTableResult.getNextPage()).thenReturn(next);
        when(next.getValues()).thenReturn(List.of(FieldValueList.of(List.of(verifyCell("42")))));

        assertEquals(42L, executor.queryForSingleValue(Long.class, "SELECT n FROM t").orElseThrow());
        assertEquals(42L, executor.queryForSingleNonNull(Long.class, "SELECT n FROM t").orElseThrow());
        verify(next, org.mockito.Mockito.never()).getNextPage();
    }

    @Entity
    public static class CustomerEntityMap extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
        private String label;

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    @Entity
    public static class TypedEntityMap<K, V> extends LinkedHashMap<K, V> {
        private static final long serialVersionUID = 1L;
        private String label;

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    public record EntityMapHolder(CustomerEntityMap raw, TypedEntityMap<String, Long> counts, TypedEntityMap<String, Instant> times,
            TypedEntityMap<String, Boolean> flags, List<CustomerEntityMap> rawList, List<TypedEntityMap<String, Long>> countList,
            List<TypedEntityMap<String, Boolean>> flagList, CustomerEntityMap jsonRaw, TypedEntityMap<String, Long> jsonCounts) {
    }

    @Test
    void annotatedMapSubclassesPopulateAsMapsInNestedStructsRepeatedSuppliedAndJsonPaths() throws Exception {
        final FieldList rawSub = FieldList.of(Field.of("label", StandardSQLTypeName.STRING), Field.of("code", StandardSQLTypeName.INT64));
        final FieldList countSub = FieldList.of(Field.of("a", StandardSQLTypeName.INT64), Field.of("b", StandardSQLTypeName.INT64));
        final FieldList timeSub = FieldList.of(Field.of("at", StandardSQLTypeName.TIMESTAMP));
        final FieldList flagSub = FieldList.of(Field.of("ok", StandardSQLTypeName.BOOL));
        final FieldList fields = FieldList.of(Field.of("raw", StandardSQLTypeName.STRUCT, rawSub), Field.of("counts", StandardSQLTypeName.STRUCT, countSub),
                Field.of("times", StandardSQLTypeName.STRUCT, timeSub), Field.of("flags", StandardSQLTypeName.STRUCT, flagSub),
                verifyRepeatedStruct("rawList", rawSub), verifyRepeatedStruct("countList", countSub), verifyRepeatedStruct("flagList", flagSub),
                Field.of("jsonRaw", StandardSQLTypeName.JSON), Field.of("jsonCounts", StandardSQLTypeName.JSON));

        final Instant instant = Instant.ofEpochSecond(1_718_900_000L, 500_000_000L);
        final FieldValue rawCell = fixBqRecord(verifyCell("v"), verifyCell("7"));
        final FieldValue countCell = fixBqRecord(verifyCell("1"), verifyCell("2"));
        final FieldValue timeCell = fixBqRecord(verifyCell("1718900000.5"));
        final FieldValue flagCell = fixBqRecord(verifyCell("true"));
        final FieldValue rawListCell = FieldValue.of(FieldValue.Attribute.REPEATED,
                List.of(rawCell, Map.of("label", "m", "code", "8"), "{\"label\":\"j\",\"code\":9}"));
        final FieldValue countListCell = FieldValue.of(FieldValue.Attribute.REPEATED, List.of(countCell, Map.of("a", "3", "b", "4"), "{\"a\":5,\"b\":6}"));
        final FieldValue flagListCell = FieldValue.of(FieldValue.Attribute.REPEATED, List.of(flagCell, Map.of("ok", "false"), "{\"ok\":true}"));
        final FieldValue jsonRawCell = FieldValue.of(FieldValue.Attribute.PRIMITIVE, Map.of("label", "s", "k", 1));
        final FieldValue jsonCountsCell = verifyCell("{\"a\":10,\"b\":20}");

        final FieldValueList row = FieldValueList
                .of(List.of(rawCell, countCell, timeCell, flagCell, rawListCell, countListCell, flagListCell, jsonRawCell, jsonCountsCell), fields);
        final EntityMapHolder holder = BigQueryExecutor.toEntity(fields, row, EntityMapHolder.class);

        assertEquals(Map.of("label", "v", "code", "7"), holder.raw());
        assertNull(holder.raw().getLabel(), "bean property must not be populated instead of map entries");
        assertEquals(Map.of("a", 1L, "b", 2L), holder.counts());
        assertEquals(Map.of("at", instant), holder.times());
        assertEquals(Map.of("ok", Boolean.TRUE), holder.flags());
        assertEquals(List.of(Map.of("label", "v", "code", "7"), Map.of("label", "m", "code", "8"), Map.of("label", "j", "code", 9)), holder.rawList());
        assertEquals(List.of(Map.of("a", 1L, "b", 2L), Map.of("a", 3L, "b", 4L), Map.of("a", 5L, "b", 6L)), holder.countList());
        assertEquals(List.of(Map.of("ok", Boolean.TRUE), Map.of("ok", Boolean.FALSE), Map.of("ok", Boolean.TRUE)), holder.flagList());
        assertEquals(Map.of("label", "s", "k", 1), holder.jsonRaw());
        assertEquals(Map.of("a", 10L, "b", 20L), holder.jsonCounts());

        fixBqStubResult(fields, row);
        assertEquals(holder.counts(), BigQueryExecutor.extractData(mockTableResult, EntityMapHolder.class).get(0, 1));
    }

    public record StructBigIntegers(Map<String, BigInteger> byName, List<BigInteger> ordered, Map<String, List<BigInteger>> grouped) {
    }

    @Test
    void nonRepeatedStructEnforcesSignedInt64RangeForBigIntegerContainers() {
        final Field n = Field.of("n", StandardSQLTypeName.INT64);
        final FieldList fields = FieldList.of(Field.of("byName", StandardSQLTypeName.STRUCT, n), Field.of("ordered", StandardSQLTypeName.STRUCT, n),
                Field.of("grouped", StandardSQLTypeName.STRUCT, n));
        final String max = String.valueOf(Long.MAX_VALUE);
        final FieldValueList valid = FieldValueList.of(List.of(fixBqRecord(verifyCell(max)), fixBqRecord(verifyCell(max)), fixBqRecord(verifyCell(max))),
                fields);
        final StructBigIntegers decoded = BigQueryExecutor.toEntity(fields, valid, StructBigIntegers.class);
        assertEquals(Map.of("n", BigInteger.valueOf(Long.MAX_VALUE)), decoded.byName());
        assertEquals(List.of(BigInteger.valueOf(Long.MAX_VALUE)), decoded.ordered());
        assertEquals(Map.of("n", List.of(BigInteger.valueOf(Long.MAX_VALUE))), decoded.grouped());

        final String overflow = BigInteger.valueOf(Long.MAX_VALUE).add(BigInteger.ONE).toString();
        assertThrows(ArithmeticException.class,
                () -> BigQueryExecutor.toEntity(fields,
                        FieldValueList.of(List.of(fixBqRecord(verifyCell(overflow)), fixBqRecord(verifyCell("1")), fixBqRecord(verifyCell("1"))), fields),
                        StructBigIntegers.class));
        assertThrows(ArithmeticException.class,
                () -> BigQueryExecutor.toEntity(fields,
                        FieldValueList.of(List.of(fixBqRecord(verifyCell("1")), fixBqRecord(verifyCell(overflow)), fixBqRecord(verifyCell("1"))), fields),
                        StructBigIntegers.class));
        assertThrows(ArithmeticException.class,
                () -> BigQueryExecutor.toEntity(
                        fields, FieldValueList
                                .of(List.of(fixBqRecord(verifyCell("1")), fixBqRecord(verifyCell("1")), fixBqRecord(verifyCell("[" + overflow + "]"))), fields),
                        StructBigIntegers.class));
    }

    public record NormalizedNestedText(Map<String, String> asMap, List<String> asList) {
    }

    @Test
    void nestedRangeAndBinaryCellsNormalizeWhenSerializedToJsonForStringContainers() {
        final FieldElementType date = FieldElementType.newBuilder().setType("DATE").build();
        final Field span = Field.newBuilder("span", StandardSQLTypeName.RANGE).setRangeElementType(date).build();
        final Field data = Field.of("data", StandardSQLTypeName.BYTES);
        final Field raw = Field.of("raw", StandardSQLTypeName.BYTES);
        final Field nestedStruct = Field.of("nested", StandardSQLTypeName.STRUCT, span, data, raw);
        final Field repeatedRanges = Field.newBuilder("ranges", StandardSQLTypeName.RANGE).setRangeElementType(date).setMode(Field.Mode.REPEATED).build();
        final Field repeatedBytes = fixBqRepeatedField("blobs", StandardSQLTypeName.BYTES);
        final FieldList fields = FieldList.of(Field.of("asMap", StandardSQLTypeName.STRUCT, nestedStruct, repeatedRanges, repeatedBytes),
                Field.of("asList", StandardSQLTypeName.STRUCT, nestedStruct, repeatedRanges, repeatedBytes));

        final Range openRange = Range.of("[2026-01-15, NULL)", date);
        final ByteBuffer buf = ByteBuffer.wrap(new byte[] { 9, 1, 2, 3 });
        buf.get(); // position 1 -> remaining bytes {1, 2, 3} -> Base64 "AQID"
        final byte[] bytes = new byte[] { 1, 2, 3 };

        final FieldValue nestedCell = fixBqRecord(FieldValue.of(FieldValue.Attribute.RANGE, openRange), FieldValue.of(FieldValue.Attribute.PRIMITIVE, buf),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, bytes));
        final FieldValue rangesCell = fixBqRepeated(verifyCell("[2026-01-15, NULL)"), FieldValue.of(FieldValue.Attribute.RANGE, openRange));
        final FieldValue blobsCell = FieldValue.of(FieldValue.Attribute.REPEATED, List.of(buf, bytes));
        final FieldValue outerCell = fixBqRecord(nestedCell, rangesCell, blobsCell);

        final NormalizedNestedText result = BigQueryExecutor.toEntity(fields, FieldValueList.of(List.of(outerCell, outerCell), fields),
                NormalizedNestedText.class);

        final Map<String, Object> expectedNestedMap = new LinkedHashMap<>();
        expectedNestedMap.put("span", "[2026-01-15, UNBOUNDED)");
        expectedNestedMap.put("data", "AQID");
        expectedNestedMap.put("raw", "AQID");
        assertEquals(N.toJson(expectedNestedMap), result.asMap().get("nested"));
        assertEquals(N.toJson(List.of("[2026-01-15, UNBOUNDED)", "[2026-01-15, UNBOUNDED)")), result.asMap().get("ranges"));
        assertEquals(N.toJson(List.of("AQID", "AQID")), result.asMap().get("blobs"));

        assertEquals(N.toJson(List.of("[2026-01-15, UNBOUNDED)", "AQID", "AQID")), result.asList().get(0));
        assertEquals(N.toJson(List.of("[2026-01-15, UNBOUNDED)", "[2026-01-15, UNBOUNDED)")), result.asList().get(1));
        assertEquals(N.toJson(List.of("AQID", "AQID")), result.asList().get(2));
        assertEquals(1, buf.position(), "ByteBuffer position must remain unchanged");
    }

    public record StructPrimitiveArrays(long[] longs, int[] ints, double[] doubles, boolean[] flags, byte[] numericBytes, byte[] binaryBytes) {
    }

    @Test
    void nonRepeatedStructSupportsPositionalPrimitiveArraysWhilePreservingSingleBytesFieldBase64() {
        final FieldList twoInts = FieldList.of(Field.of("a", StandardSQLTypeName.INT64), Field.of("b", StandardSQLTypeName.INT64));
        final FieldList twoFloats = FieldList.of(Field.of("a", StandardSQLTypeName.FLOAT64), Field.of("b", StandardSQLTypeName.FLOAT64));
        final FieldList twoBools = FieldList.of(Field.of("a", StandardSQLTypeName.BOOL), Field.of("b", StandardSQLTypeName.BOOL));
        final FieldList oneBytes = FieldList.of(Field.of("payload", StandardSQLTypeName.BYTES));
        final FieldList fields = FieldList.of(Field.of("longs", StandardSQLTypeName.STRUCT, twoInts), Field.of("ints", StandardSQLTypeName.STRUCT, twoInts),
                Field.of("doubles", StandardSQLTypeName.STRUCT, twoFloats), Field.of("flags", StandardSQLTypeName.STRUCT, twoBools),
                Field.of("numericBytes", StandardSQLTypeName.STRUCT, twoInts), Field.of("binaryBytes", StandardSQLTypeName.STRUCT, oneBytes));

        final FieldValueList row = FieldValueList.of(List.of(fixBqRecord(verifyCell("10"), verifyCell("20")), fixBqRecord(verifyCell("3"), verifyCell("4")),
                fixBqRecord(verifyCell("1.5"), verifyCell("2.5")), fixBqRecord(verifyCell("true"), verifyCell("false")),
                fixBqRecord(verifyCell("1"), verifyCell("127")), fixBqRecord(verifyCell("AQID"))), fields);
        final StructPrimitiveArrays result = BigQueryExecutor.toEntity(fields, row, StructPrimitiveArrays.class);

        assertArrayEquals(new long[] { 10L, 20L }, result.longs());
        assertArrayEquals(new int[] { 3, 4 }, result.ints());
        assertArrayEquals(new double[] { 1.5, 2.5 }, result.doubles());
        assertArrayEquals(new boolean[] { true, false }, result.flags());
        assertArrayEquals(new byte[] { 1, 127 }, result.numericBytes());
        assertArrayEquals(new byte[] { 1, 2, 3 }, result.binaryBytes());

        final FieldList singleLongField = FieldList.of(Field.of("longs", StandardSQLTypeName.STRUCT, twoInts));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(singleLongField,
                FieldValueList.of(List.of(fixBqRecord(verifyCell("10"))), singleLongField), StructPrimitiveArrays.class));
        final FieldList byteRangeField = FieldList.of(Field.of("numericBytes", StandardSQLTypeName.STRUCT, twoInts));
        assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(byteRangeField,
                FieldValueList.of(List.of(fixBqRecord(verifyCell("1"), verifyCell("128"))), byteRangeField), StructPrimitiveArrays.class));
    }

    @Test
    void untypedQueryParameterValueRejectedAsMissingKeyAndWrappedQueryParameterValueUnwrapsCleanly() throws Exception {
        final QueryParameterValue untyped = mock(QueryParameterValue.class);
        assertThrows(IllegalArgumentException.class, () -> executor.delete(TestEntity.class, untyped));
        assertThrows(IllegalArgumentException.class, () -> executor.exists(TestEntity.class, Optional.of(untyped)));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.idsToCondition(TestEntity.class, untyped));
        assertThrows(IllegalArgumentException.class,
                () -> BigQueryExecutor.idsToCondition(TestEntity.class, QueryParameterValue.of((String) null, StandardSQLTypeName.STRING)));
        verifyNoInteractions(mockBigQuery);

        final QueryParameterValue typedId = QueryParameterValue.int64(42L);
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);
        when(mockTableResult.getTotalRows()).thenReturn(1L);

        assertTrue(executor.exists(TestEntity.class, Optional.of(typedId)));
        final ArgumentCaptor<QueryJobConfiguration> captor = ArgumentCaptor.forClass(QueryJobConfiguration.class);
        verify(mockBigQuery).query(captor.capture());
        assertEquals(List.of(typedId), captor.getValue().getPositionalParameters());

        final QueryParameterValue textParam = QueryParameterValue.string("abc");
        assertEquals(List.of(typedId, textParam), BigQueryExecutor.buildQueryParameterValue(Optional.of(typedId), Nullable.of(Holder.of(textParam))));
    }

    public record ParallelBean(long id, Visit primary, List<Visit> history) {
    }

    @Test
    void parallelStreamReadsNestedStructAndRepeatedStructPlansSafely() throws Exception {
        final FieldList visitFields = verifyVisitFields();
        final FieldList fields = FieldList.of(Field.of("id", StandardSQLTypeName.INT64), Field.of("primary", StandardSQLTypeName.STRUCT, visitFields),
                verifyRepeatedStruct("history", visitFields));
        final List<FieldValueList> rows = new ArrayList<>();
        for (int i = 0; i < 64; i++) {
            final FieldValue v1 = fixBqRecord(verifyCell("city-" + i), verifyCell(String.valueOf(1000 + i)), verifyCell("1718900000.0"));
            final FieldValue v2 = fixBqRecord(verifyCell("hist-" + i), verifyCell(String.valueOf(2000 + i)), verifyCell("1718900001.0"));
            rows.add(FieldValueList.of(List.of(verifyCell(String.valueOf(i)), v1, fixBqRepeated(v1, v2)), fields));
        }

        when(mockTableResult.getSchema()).thenReturn(Schema.of(fields));
        when(mockTableResult.getTotalRows()).thenReturn((long) rows.size());
        when(mockTableResult.iterateAll()).thenReturn(rows);
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        final List<ParallelBean> result = executor.stream(ParallelBean.class, "SELECT id, primary, history FROM t").parallel().toList();
        assertEquals(64, result.size());
        final List<Long> ids = result.stream().map(ParallelBean::id).sorted().toList();
        for (int i = 0; i < 64; i++) {
            assertEquals(Long.valueOf(i), ids.get(i));
        }
        for (final ParallelBean bean : result) {
            assertEquals("city-" + bean.id(), bean.primary().getCity());
            assertEquals(1000L + bean.id(), bean.primary().getZip());
            assertEquals(2, bean.history().size());
            assertEquals("hist-" + bean.id(), bean.history().get(1).getCity());
        }
    }

    public record MixedFormatRow(long plainId, Long boxedId, BigInteger bigId, Optional<Long> optionalId, @JsonXmlField(numberFormat = "#,##0") long groupedId,
            @JsonXmlField(numberFormat = "#,##0") BigInteger groupedBig, @JsonXmlField(numberFormat = "0%") long pctId, Number dynamicNumber) {
    }

    @Test
    void precomputedFormatAndPlainReadFlagsMatchFormattedAndUnformattedInt64Properties() throws Exception {
        final FieldList fields = FieldList.of(Field.of("plainId", StandardSQLTypeName.INT64), Field.of("boxedId", StandardSQLTypeName.INT64),
                Field.of("bigId", StandardSQLTypeName.INT64), Field.of("optionalId", StandardSQLTypeName.INT64),
                Field.of("groupedId", StandardSQLTypeName.INT64), Field.of("groupedBig", StandardSQLTypeName.INT64),
                Field.of("pctId", StandardSQLTypeName.INT64), Field.of("dynamicNumber", StandardSQLTypeName.NUMERIC));
        final FieldValueList row1 = FieldValueList.of(List.of(verifyCell("42"), verifyCell("43"), verifyCell("44"), verifyCell("45"), verifyCell("1,234"),
                verifyCell("5,678"), verifyCell("100%"), verifyCell("0.12345678901234567890")), fields);
        final FieldValueList row2 = FieldValueList.of(List.of(verifyCell("100"), verifyCell(null), verifyCell(""), verifyCell(null), verifyCell("9,000"),
                verifyCell("10,000"), verifyCell("200%"), verifyCell("7")), fields);
        when(mockTableResult.getSchema()).thenReturn(Schema.of(fields));
        when(mockTableResult.getTotalRows()).thenReturn(2L);
        when(mockTableResult.iterateAll()).thenReturn(List.of(row1, row2));

        final List<MixedFormatRow> rows = BigQueryExecutor.toList(mockTableResult, MixedFormatRow.class);
        assertEquals(2, rows.size());
        assertEquals(42L, rows.get(0).plainId());
        assertEquals(43L, rows.get(0).boxedId());
        assertEquals(BigInteger.valueOf(44L), rows.get(0).bigId());
        assertEquals(Optional.of(45L), rows.get(0).optionalId());
        assertEquals(1234L, rows.get(0).groupedId());
        assertEquals(BigInteger.valueOf(5678L), rows.get(0).groupedBig());
        assertEquals(1L, rows.get(0).pctId());
        assertEquals(new java.math.BigDecimal("0.12345678901234567890"), rows.get(0).dynamicNumber());

        assertEquals(100L, rows.get(1).plainId());
        assertNull(rows.get(1).boxedId());
        assertNull(rows.get(1).bigId());
        assertEquals(Optional.empty(), rows.get(1).optionalId());
        assertEquals(9000L, rows.get(1).groupedId());
        assertEquals(BigInteger.valueOf(10000L), rows.get(1).groupedBig());
        assertEquals(2L, rows.get(1).pctId());

        final FieldValueList fractionalPct = FieldValueList.of(List.of(verifyCell("1"), verifyCell("2"), verifyCell("3"), verifyCell("4"), verifyCell("5"),
                verifyCell("6"), verifyCell("25%"), verifyCell("7")), fields);
        assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(fields, fractionalPct, MixedFormatRow.class));
    }

    @Test
    void publicInstanceMethodsAreConsistentlyNonFinal() {
        for (final Method method : BigQueryExecutor.class.getDeclaredMethods()) {
            final int modifiers = method.getModifiers();
            if (Modifier.isPublic(modifiers) && !Modifier.isStatic(modifiers)) {
                assertFalse(Modifier.isFinal(modifiers), () -> "Public instance method should not be final: " + method);
            }
        }
    }
}
