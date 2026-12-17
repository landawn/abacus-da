package com.landawn.abacus.da.gcp;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.time.LocalDate;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.MockedStatic;

import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldElementType;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.LegacySQLTypeName;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.Range;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.TableResult;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.query.QueryUtil;
import com.landawn.abacus.util.stream.Stream;

/**
 * Review 2026-11-20 regressions for {@link BigQueryExecutor}.
 */
public class BigQueryExecutorReview20261120R10Test extends BigQueryExecutorTestSupport {

    /** A bean whose metadata the dependency rejects: a {@code long} date format is not supported for a {@code LocalDate}. */
    public static class LongDateBean {
        @JsonXmlField(dateFormat = "long")
        private LocalDate day;
        private String name;

        public LocalDate getDay() {
            return day;
        }

        public void setDay(final LocalDate day) {
            this.day = day;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class RangeHolder {
        private List<Range> periods;
        private Range[] array;
        private List<String> texts;
        private Object raw;

        public List<Range> getPeriods() {
            return periods;
        }

        public void setPeriods(final List<Range> periods) {
            this.periods = periods;
        }

        public Range[] getArray() {
            return array;
        }

        public void setArray(final Range[] array) {
            this.array = array;
        }

        public List<String> getTexts() {
            return texts;
        }

        public void setTexts(final List<String> texts) {
            this.texts = texts;
        }

        public Object getRaw() {
            return raw;
        }

        public void setRaw(final Object raw) {
            this.raw = raw;
        }
    }

    public static class RangeElement {
        private Range span;
        private String text;

        public Range getSpan() {
            return span;
        }

        public void setSpan(final Range span) {
            this.span = span;
        }

        public String getText() {
            return text;
        }

        public void setText(final String text) {
            this.text = text;
        }
    }

    public static class RangeElementHolder {
        private List<RangeElement> spans;

        public List<RangeElement> getSpans() {
            return spans;
        }

        public void setSpans(final List<RangeElement> spans) {
            this.spans = spans;
        }
    }

    public static class IterableHolder {
        private Iterable<Object> point;

        public Iterable<Object> getPoint() {
            return point;
        }

        public void setPoint(final Iterable<Object> point) {
            this.point = point;
        }
    }

    public static class ListHolder {
        private List<Object> point;

        public List<Object> getPoint() {
            return point;
        }

        public void setPoint(final List<Object> point) {
            this.point = point;
        }
    }

    /** A bean that is also an {@code Iterable}: mapped as a bean. */
    public static class IterablePoint implements Iterable<Object> {
        private String x;
        private Long y;

        public String getX() {
            return x;
        }

        public void setX(final String x) {
            this.x = x;
        }

        public Long getY() {
            return y;
        }

        public void setY(final Long y) {
            this.y = y;
        }

        @Override
        public Iterator<Object> iterator() {
            return List.<Object> of(x, y).iterator();
        }
    }

    public static class IterablePointHolder {
        private IterablePoint point;

        public IterablePoint getPoint() {
            return point;
        }

        public void setPoint(final IterablePoint point) {
            this.point = point;
        }
    }

    public static class RowBean {
        private String name;
        private Long score;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public Long getScore() {
            return score;
        }

        public void setScore(final Long score) {
            this.score = score;
        }
    }

    public static class Item {
        private String name;
        private Long qty;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public Long getQty() {
            return qty;
        }

        public void setQty(final Long qty) {
            this.qty = qty;
        }
    }

    public static class Order {
        private String id;
        private List<Item> items;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public List<Item> getItems() {
            return items;
        }

        public void setItems(final List<Item> items) {
            this.items = items;
        }
    }

    private static TableResult result(final FieldList fields, final List<FieldValueList> rows) {
        final TableResult result = mock(TableResult.class);
        when(result.getSchema()).thenReturn(Schema.of(fields));
        when(result.getTotalRows()).thenReturn((long) rows.size());
        when(result.getNumDmlAffectedRows()).thenReturn(null);
        when(result.iterateAll()).thenReturn(rows);
        when(result.getValues()).thenReturn(rows);
        return result;
    }

    private static BigQueryExecutor executorReturning(final TableResult result) throws Exception {
        final BigQuery client = mock(BigQuery.class);
        when(client.query(any(QueryJobConfiguration.class))).thenReturn(result);
        return new BigQueryExecutor(client);
    }

    // ---- 1. bean row metadata resolved on the first row ----

    /**
     * Invalid bean metadata (a {@code long} date format on a {@code LocalDate} property, which {@code ParserUtil.getBeanInfo}
     * rejects with {@link UnsupportedOperationException}) is a row-conversion failure: stream() raises it during traversal (its
     * Javadoc), so an empty result streams no rows and does not fail at all, as for an abstract Map row class
     * (BigQueryScalarMappingRegressionTest#abstractMapRowClassFailsOnFirstRowNotWhenTheMapperIsBuilt). Fails without this fix, whose bean
     * row mapper resolved the BeanInfo (and built the plan) when it was created, so stream(...) itself threw.
     */
    @Test
    public void beanWithInvalidMetadataFailsOnFirstRowNotWhenTheMapperIsBuilt() throws Exception {
        final FieldList fields = FieldList.of(Field.of("day", StandardSQLTypeName.STRING), Field.of("name", StandardSQLTypeName.STRING));
        final TableResult empty = result(fields, List.of());
        final BigQueryExecutor emptyExecutor = executorReturning(empty);

        assertEquals(0, emptyExecutor.stream(LongDateBean.class, "SELECT day, name FROM t").count());
        assertEquals(0, emptyExecutor.stream(LongDateBean.class, QueryJobConfiguration.of("SELECT day, name FROM t")).count());
        assertEquals(List.of(), emptyExecutor.list(LongDateBean.class, "SELECT day, name FROM t"));
        assertEquals(List.of(), BigQueryExecutor.toList(empty, LongDateBean.class));

        // A DML-shaped result (no trusted row count) with no rows builds the mapper too: still no failure.
        final TableResult dml = result(fields, List.of());
        when(dml.getNumDmlAffectedRows()).thenReturn(0L);
        assertEquals(List.of(), BigQueryExecutor.toList(dml, LongDateBean.class));

        // Schema-less (no table schema): the plan is built from the row's schema, also on the first row.
        final TableResult schemaLess = mock(TableResult.class);
        when(schemaLess.getSchema()).thenReturn(null);
        when(schemaLess.iterateAll()).thenReturn(List.of());
        assertEquals(0, executorReturning(schemaLess).stream(LongDateBean.class, "SELECT day, name FROM t").count());

        // With rows, building the stream still succeeds; the failure surfaces on the first row, every time it is read.
        final FieldValueList row = FieldValueList.of(List.of(verifyCell("1"), verifyCell("n")), fields);
        final TableResult twoRows = result(fields, List.of(row, row));
        final BigQueryExecutor executor = executorReturning(twoRows);

        final Stream<LongDateBean> stream = executor.stream(LongDateBean.class, "SELECT day, name FROM t");
        assertThrows(UnsupportedOperationException.class, stream::toList);
        final Stream<LongDateBean> configStream = executor.stream(LongDateBean.class, QueryJobConfiguration.of("SELECT day, name FROM t"));
        assertThrows(UnsupportedOperationException.class, configStream::toList);
        assertThrows(UnsupportedOperationException.class, () -> executor.list(LongDateBean.class, "SELECT day, name FROM t"));
        assertThrows(UnsupportedOperationException.class, () -> BigQueryExecutor.toList(twoRows, LongDateBean.class));
        // One mapper, both rows: the failed build is not kept, so the second row fails the same way as the first.
        try (Stream<LongDateBean> rows = executor.stream(LongDateBean.class, "SELECT day, name FROM t")) {
            final Iterator<LongDateBean> rowIterator = rows.iterator();
            assertThrows(UnsupportedOperationException.class, rowIterator::next);
            assertThrows(UnsupportedOperationException.class, rowIterator::next);
        }

        // A valid bean is unaffected, with and without a table schema.
        final FieldList beanFields = FieldList.of(Field.of("name", StandardSQLTypeName.STRING), Field.of("score", StandardSQLTypeName.INT64));
        final FieldValueList beanRow = FieldValueList.of(List.of(verifyCell("a"), verifyCell("7")), beanFields);
        final List<RowBean> beans = BigQueryExecutor.toList(result(beanFields, List.of(beanRow, beanRow)), RowBean.class);
        assertEquals(2, beans.size());
        assertEquals("a", beans.get(1).getName());
        assertEquals(7L, beans.get(1).getScore());

        final TableResult beanSchemaLess = mock(TableResult.class);
        when(beanSchemaLess.getSchema()).thenReturn(null);
        when(beanSchemaLess.iterateAll()).thenReturn(List.of(beanRow, beanRow));
        final List<RowBean> schemaLessBeans = executorReturning(beanSchemaLess).stream(RowBean.class, "SELECT name, score FROM t").toList();
        assertEquals(2, schemaLessBeans.size());
        assertEquals(7L, schemaLessBeans.get(0).getScore());
    }

    // ---- 2. RANGE literal parsed whether or not the field declares its element type ----

    private static Field repeatedRange(final String name, final boolean withElementType) {
        final Field.Builder builder = Field.newBuilder(name, LegacySQLTypeName.RANGE).setMode(Field.Mode.REPEATED);

        if (withElementType) {
            builder.setRangeElementType(FieldElementType.newBuilder().setType("DATE").build());
        }

        return builder.build();
    }

    private static FieldValue rangeLiterals() {
        // As the client hands over the elements of a REPEATED RANGE column: literal text, NULL for an open bound.
        return fixBqRepeated(verifyCell("[2021-01-01, NULL)"), verifyCell("[UNBOUNDED, 2022-01-01)"));
    }

    private static void assertRanges(final List<Range> ranges, final boolean withElementType, final String label) {
        assertEquals(2, ranges.size(), label);
        assertEquals("2021-01-01", ranges.get(0).getStart().getStringValue(), label);
        assertTrue(ranges.get(0).getEnd().isNull(), label);
        assertTrue(ranges.get(1).getStart().isNull(), label);
        assertEquals("2022-01-01", ranges.get(1).getEnd().getStringValue(), label);

        if (withElementType) {
            assertEquals("DATE", ranges.get(0).getType().getType(), label);
        } else {
            assertNull(ranges.get(0).getType(), label);
        }
    }

    /**
     * The elements of a {@code REPEATED RANGE} column arrive as literal text. A {@code Range} or text element type parses the
     * literal also when the schema does not declare the range element type ({@code Range.of(text, null)}): fails without this fix, where
     * a {@code List<Range>} / {@code Range[]} target then failed with "Conversion returned java.lang.String" and a
     * {@code String} element kept the {@code NULL} bound instead of {@code UNBOUNDED}. With the element type, unchanged.
     */
    @Test
    public void repeatedRangeLiteralIsParsedWithoutTheRangeElementType() throws Exception {
        for (final boolean withElementType : new boolean[] { false, true }) {
            final String label = "withElementType=" + withElementType;
            final FieldList fields = FieldList.of(repeatedRange("periods", withElementType), repeatedRange("array", withElementType),
                    repeatedRange("texts", withElementType), repeatedRange("raw", withElementType));
            final FieldValueList row = FieldValueList.of(List.of(rangeLiterals(), rangeLiterals(), rangeLiterals(), rangeLiterals()), fields);

            final RangeHolder holder = BigQueryExecutor.toEntity(fields, row, RangeHolder.class);
            assertRanges(holder.getPeriods(), withElementType, label);
            assertRanges(List.of(holder.getArray()), withElementType, label);
            assertEquals(List.of("[2021-01-01, UNBOUNDED)", "[UNBOUNDED, 2022-01-01)"), holder.getTexts(), label);
            // An Object property keeps the client's text, as documented
            assertEquals(List.of("[2021-01-01, NULL)", "[UNBOUNDED, 2022-01-01)"), holder.getRaw(), label);

            // The same for toList / extractData and a single-value read
            final TableResult result = result(fields, List.of(row));
            assertRanges(BigQueryExecutor.toList(result, RangeHolder.class).get(0).getPeriods(), withElementType, label);
            assertRanges((List<Range>) BigQueryExecutor.extractData(result, RangeHolder.class).getColumn("periods").get(0), withElementType, label);

            final FieldList one = FieldList.of(repeatedRange("periods", withElementType));
            final TableResult single = result(one, List.of(FieldValueList.of(List.of(rangeLiterals()), one)));
            final BigQueryExecutor executor = executorReturning(single);
            assertRanges(List.of(executor.queryForSingleValue(Range[].class, "SELECT periods FROM t").orElseThrow()), withElementType, label);
            assertArrayEquals(new String[] { "[2021-01-01, UNBOUNDED)", "[UNBOUNDED, 2022-01-01)" },
                    executor.queryForSingleValue(String[].class, "SELECT periods FROM t").orElseThrow(), label);
            // Map rows keep the client's text
            assertEquals(List.of("[2021-01-01, NULL)", "[UNBOUNDED, 2022-01-01)"), BigQueryExecutor.toList(single, Map.class).get(0).get("periods"), label);
        }
    }

    /**
     * A {@code RANGE} field of a {@code REPEATED STRUCT} bean element (whose value arrives as literal text) is parsed whether or
     * not the field declares its element type. Fails without this fix when the field does not declare its element type.
     */
    @Test
    public void rangeFieldOfRepeatedStructElementIsParsedWithoutTheRangeElementType() throws Exception {
        for (final boolean withElementType : new boolean[] { false, true }) {
            final String label = "withElementType=" + withElementType;
            final Field.Builder span = Field.newBuilder("span", LegacySQLTypeName.RANGE);
            final Field.Builder text = Field.newBuilder("text", LegacySQLTypeName.RANGE);

            if (withElementType) {
                span.setRangeElementType(FieldElementType.newBuilder().setType("DATE").build());
                text.setRangeElementType(FieldElementType.newBuilder().setType("DATE").build());
            }

            final FieldList fields = FieldList.of(verifyRepeatedStruct("spans", FieldList.of(span.build(), text.build())));
            final FieldValueList row = FieldValueList
                    .of(List.of(fixBqRepeated(fixBqRecord(verifyCell("[2021-01-01, NULL)"), verifyCell("[UNBOUNDED, 2022-01-01)")))), fields);

            final RangeElement element = BigQueryExecutor.toEntity(fields, row, RangeElementHolder.class).getSpans().get(0);
            assertEquals("2021-01-01", element.getSpan().getStart().getStringValue(), label);
            assertTrue(element.getSpan().getEnd().isNull(), label);
            assertEquals("[UNBOUNDED, 2022-01-01)", element.getText(), label);
        }
    }

    // ---- 3. explicit IllegalArgumentException for a non-Collection Iterable target of a STRUCT ----

    private static final FieldList POINT_FIELDS = FieldList.of(Field.of("x", StandardSQLTypeName.STRING), Field.of("y", StandardSQLTypeName.INT64));

    private static void assertIterableRejected(final Executable executable, final String label) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, executable, label);
        assertEquals("A STRUCT value of field 'point' cannot be read into the Iterable type java.lang.Iterable; use a Collection (e.g. List), Map, "
                + "array, bean, Object or FieldValueList type instead", e.getMessage(), label);
    }

    /**
     * A {@code STRUCT} cell read into {@code Iterable} (a single-value read, a one-column row of that class, or an
     * {@code Iterable} bean property) fails with an {@link IllegalArgumentException} that says so. Fails without this fix, where the
     * message was "Field count must be 1 to map a row to the single-value type: java.lang.Iterable" for a two-field STRUCT and
     * "Conversion returned java.lang.String for java.lang.Iterable" for a one-field STRUCT. Collection, Object and Iterable bean
     * targets keep working.
     */
    @Test
    public void structIntoNonCollectionIterableIsRejectedExplicitly() throws Exception {
        for (final FieldList subFields : List.of(POINT_FIELDS, FieldList.of(Field.of("x", StandardSQLTypeName.STRING)))) {
            final String label = subFields.size() + " field(s)";
            final FieldList fields = FieldList.of(Field.of("point", StandardSQLTypeName.STRUCT, subFields));
            final FieldValue struct = subFields.size() == 2 ? fixBqRecord(verifyCell("a"), verifyCell("1")) : fixBqRecord(verifyCell("a"));
            final FieldValueList row = FieldValueList.of(List.of(struct), fields);
            final TableResult result = result(fields, List.of(row));
            final BigQueryExecutor executor = executorReturning(result);

            assertIterableRejected(() -> executor.queryForSingleValue(Iterable.class, "SELECT point FROM t"), label);
            assertIterableRejected(() -> BigQueryExecutor.toList(result, Iterable.class), label);
            assertIterableRejected(() -> executor.stream(Iterable.class, "SELECT point FROM t").toList(), label);
            assertIterableRejected(() -> BigQueryExecutor.toEntity(fields, row, IterableHolder.class), label);

            // Neighbours unchanged
            final List<Object> expected = subFields.size() == 2 ? List.of("a", "1") : List.of("a");
            assertEquals(expected, executor.queryForSingleValue(List.class, "SELECT point FROM t").orElseThrow(), label);
            assertEquals(expected, BigQueryExecutor.toEntity(fields, row, ListHolder.class).getPoint(), label);
            assertSame(struct.getValue(), executor.queryForSingleValue(Object.class, "SELECT point FROM t").orElseThrow(), label);
            final IterablePoint point = executor.queryForSingleValue(IterablePoint.class, "SELECT point FROM t").orElseThrow();
            assertEquals("a", point.getX(), label);
            assertInstanceOf(IterablePoint.class, BigQueryExecutor.toEntity(fields, row, IterablePointHolder.class).getPoint(), label);
        }
    }

    /**
     * A {@code STRUCT} column of an array row whose component type is an {@code Iterable} that is neither a {@code Collection}
     * nor a bean ({@code Iterable[]}, {@code Path[]}, {@code ListMultimap[]}) is rejected like a {@code STRUCT} cell of that type.
     * Fails without this fix ("Field count must be 1 ..." / "Conversion returned java.lang.String"). {@code Object[]}, {@code List[]}
     * and {@code FieldValueList[]} rows are unchanged.
     */
    @Test
    public void structColumnOfIterableArrayRowIsRejectedExplicitly() throws Exception {
        for (final FieldList subFields : List.of(POINT_FIELDS, FieldList.of(Field.of("x", StandardSQLTypeName.STRING)))) {
            final String label = subFields.size() + " field(s)";
            final FieldList fields = FieldList.of(Field.of("point", StandardSQLTypeName.STRUCT, subFields));
            final FieldValue struct = subFields.size() == 2 ? fixBqRecord(verifyCell("a"), verifyCell("1")) : fixBqRecord(verifyCell("a"));
            final TableResult result = result(fields, List.of(FieldValueList.of(List.of(struct), fields)));
            final BigQueryExecutor executor = executorReturning(result);

            assertIterableRejected(() -> BigQueryExecutor.toList(result, Iterable[].class), label);
            assertIterableRejected(() -> executor.stream(Iterable[].class, "SELECT point FROM t").toList(), label);

            for (final Class<?> component : List.of(java.nio.file.Path.class, com.landawn.abacus.util.ListMultimap.class)) {
                final Class<?> arrayClass = java.lang.reflect.Array.newInstance(component, 0).getClass();
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toList(result, arrayClass), label);
                assertEquals("A STRUCT value of field 'point' cannot be read into the Iterable type " + component.getCanonicalName()
                        + "; use a Collection (e.g. List), Map, array, bean, Object or FieldValueList type instead", e.getMessage(), label);
            }

            // Neighbours unchanged
            final List<Object> expected = subFields.size() == 2 ? List.of("a", "1") : List.of("a");
            assertEquals(expected, List.of((Object[]) BigQueryExecutor.toList(result, Object[].class).get(0)[0]), label);
            assertEquals(expected, BigQueryExecutor.toList(result, List[].class).get(0)[0], label);
            assertSame(struct.getValue(), BigQueryExecutor.toList(result, FieldValueList[].class).get(0)[0], label);
        }
    }

    public static class IterableElements {
        private List<Iterable<Object>> point;
        private List<List<Object>> lists;
        private List<Map<String, Object>> maps;
        private List<Object> objects;

        public List<Iterable<Object>> getPoint() {
            return point;
        }

        public void setPoint(final List<Iterable<Object>> point) {
            this.point = point;
        }

        public List<List<Object>> getLists() {
            return lists;
        }

        public void setLists(final List<List<Object>> lists) {
            this.lists = lists;
        }

        public List<Map<String, Object>> getMaps() {
            return maps;
        }

        public void setMaps(final List<Map<String, Object>> maps) {
            this.maps = maps;
        }

        public List<Object> getObjects() {
            return objects;
        }

        public void setObjects(final List<Object> objects) {
            this.objects = objects;
        }
    }

    /**
     * A {@code REPEATED STRUCT} element read into an {@code Iterable} element type ({@code List<Iterable<Object>>}) is rejected
     * like a {@code STRUCT} cell of that type. Fails without this fix, which stored each element as a {@code HashMap} in the
     * {@code List<Iterable<Object>>} (failing with ClassCastException only when an element was read). An empty value, and
     * {@code List}, {@code Map} and {@code Object} element types, are unchanged.
     */
    @Test
    public void repeatedStructIntoIterableElementTypeIsRejectedExplicitly() throws Exception {
        final FieldList fields = FieldList.of(verifyRepeatedStruct("point", POINT_FIELDS), verifyRepeatedStruct("lists", POINT_FIELDS),
                verifyRepeatedStruct("maps", POINT_FIELDS), verifyRepeatedStruct("objects", POINT_FIELDS));
        final FieldValue value = fixBqRepeated(fixBqRecord(verifyCell("a"), verifyCell("1")));
        final FieldValueList row = FieldValueList.of(List.of(value, value, value, value), fields);

        assertIterableRejected(() -> BigQueryExecutor.toEntity(fields, row, IterableElements.class), "List<Iterable<Object>>");
        assertIterableRejected(() -> BigQueryExecutor.toList(result(fields, List.of(row)), IterableElements.class), "toList");

        final FieldValueList emptyPoint = FieldValueList.of(List.of(fixBqRepeated(), value, value, value), fields);
        final IterableElements elements = BigQueryExecutor.toEntity(fields, emptyPoint, IterableElements.class);
        assertEquals(List.of(), elements.getPoint());
        assertEquals(1, elements.getLists().size());
        assertEquals("a", elements.getLists().get(0).get(0));
        assertEquals("1", String.valueOf(elements.getLists().get(0).get(1)));
        assertEquals("a", elements.getMaps().get(0).get("x"));
        assertInstanceOf(Map.class, elements.getObjects().get(0));
    }

    // ---- 5./6. per-result plan reuse ----

    /**
     * A bean row mapper resolves the column-to-property names once per result, not once per row: a guard (the code before this fix already reused
     * the plan for the rows of one result), counted through {@code QueryUtil.columnToPropNameMap}, for toList and both stream
     * overloads, with and without a table schema.
     */
    @Test
    public void beanRowPlanIsBuiltOncePerResult() throws Exception {
        final FieldList fields = FieldList.of(Field.of("name", StandardSQLTypeName.STRING), Field.of("score", StandardSQLTypeName.INT64));
        final List<FieldValueList> rows = List.of(FieldValueList.of(List.of(verifyCell("a"), verifyCell("1")), fields),
                FieldValueList.of(List.of(verifyCell("b"), verifyCell("2")), fields), FieldValueList.of(List.of(verifyCell("c"), verifyCell("3")), fields));
        final TableResult result = result(fields, rows);
        final BigQueryExecutor executor = executorReturning(result);
        final TableResult schemaLess = mock(TableResult.class);
        when(schemaLess.getSchema()).thenReturn(null);
        when(schemaLess.iterateAll()).thenReturn(rows);
        final BigQueryExecutor schemaLessExecutor = executorReturning(schemaLess);

        final List<java.util.concurrent.Callable<List<RowBean>>> reads = List.of(() -> BigQueryExecutor.toList(result, RowBean.class),
                () -> executor.list(RowBean.class, "SELECT name, score FROM t"), () -> executor.stream(RowBean.class, "SELECT name, score FROM t").toList(),
                () -> executor.stream(RowBean.class, QueryJobConfiguration.of("SELECT name, score FROM t")).toList(),
                () -> schemaLessExecutor.stream(RowBean.class, "SELECT name, score FROM t").toList());

        for (int i = 0; i < reads.size(); i++) {
            final AtomicInteger plans = new AtomicInteger();
            final List<RowBean> beans;

            try (MockedStatic<QueryUtil> ignored = mockStatic(QueryUtil.class, invocation -> {
                if ("columnToPropNameMap".equals(invocation.getMethod().getName()) && invocation.getArgument(0) == RowBean.class) {
                    plans.incrementAndGet();
                }

                return invocation.callRealMethod();
            })) {
                beans = reads.get(i).call();
            }

            assertEquals(1, plans.get(), "read " + i);
            assertEquals(List.of("a", "b", "c"), beans.stream().map(RowBean::getName).toList(), "read " + i);
            assertEquals(List.of(1L, 2L, 3L), beans.stream().map(RowBean::getScore).toList(), "read " + i);
        }
    }

    /**
     * The plan of a {@code REPEATED STRUCT} column's bean elements is built once per result (kept in the row plan per column),
     * not once per row. Fails without this fix, which built it once per {@code REPEATED} value that holds a STRUCT element (2 for these 3 rows, whose second value is empty). The elements of every
     * row, an empty value, and a too-narrow element after a good row are still handled as before.
     */
    @Test
    public void repeatedStructElementPlanIsBuiltOncePerResult() throws Exception {
        final FieldList itemFields = FieldList.of(Field.of("name", StandardSQLTypeName.STRING), Field.of("qty", StandardSQLTypeName.INT64));
        final FieldList fields = FieldList.of(Field.of("id", StandardSQLTypeName.STRING), verifyRepeatedStruct("items", itemFields));
        final List<FieldValueList> rows = List.of(
                FieldValueList.of(
                        List.of(verifyCell("o1"), fixBqRepeated(fixBqRecord(verifyCell("a"), verifyCell("1")), fixBqRecord(verifyCell("b"), verifyCell(null)))),
                        fields),
                FieldValueList.of(List.of(verifyCell("o2"), fixBqRepeated()), fields),
                FieldValueList.of(List.of(verifyCell("o3"), fixBqRepeated(fixBqRecord(verifyCell("c"), verifyCell("3")))), fields));
        final TableResult result = result(fields, rows);
        final BigQueryExecutor executor = executorReturning(result);

        final List<java.util.concurrent.Callable<List<Order>>> reads = List.of(() -> BigQueryExecutor.toList(result, Order.class),
                () -> executor.stream(Order.class, "SELECT id, items FROM t").toList());

        for (int i = 0; i < reads.size(); i++) {
            final AtomicInteger itemPlans = new AtomicInteger();
            final List<Order> orders;

            try (MockedStatic<QueryUtil> ignored = mockStatic(QueryUtil.class, invocation -> {
                if ("columnToPropNameMap".equals(invocation.getMethod().getName()) && invocation.getArgument(0) == Item.class) {
                    itemPlans.incrementAndGet();
                }

                return invocation.callRealMethod();
            })) {
                orders = reads.get(i).call();
            }

            assertEquals(1, itemPlans.get(), "read " + i);
            assertEquals(List.of("o1", "o2", "o3"), orders.stream().map(Order::getId).toList(), "read " + i);
            assertEquals(List.of("a", "b"), orders.get(0).getItems().stream().map(Item::getName).toList(), "read " + i);
            assertEquals(1L, orders.get(0).getItems().get(0).getQty(), "read " + i);
            assertNull(orders.get(0).getItems().get(1).getQty(), "read " + i);
            assertEquals(List.of(), orders.get(1).getItems(), "read " + i);
            assertEquals("c", orders.get(2).getItems().get(0).getName(), "read " + i);
            assertEquals(3L, orders.get(2).getItems().get(0).getQty(), "read " + i);
        }

        // Unchanged: an element narrower than the element schema still fails, also after a good row reused the cached plan.
        final List<FieldValueList> narrowRows = List.of(rows.get(0),
                FieldValueList.of(List.of(verifyCell("o4"), fixBqRepeated(fixBqRecord(verifyCell("n")))), fields));
        assertEquals("Schema field count (2) does not match row value count (1)",
                assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toList(result(fields, narrowRows), Order.class)).getMessage());
    }
}
