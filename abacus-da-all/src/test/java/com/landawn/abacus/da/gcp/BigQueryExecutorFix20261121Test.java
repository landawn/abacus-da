package com.landawn.abacus.da.gcp;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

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
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.util.Dataset;

/**
 * Regression tests for the 2026-11-21 fix of {@link BigQueryExecutor}: the bean-class Dataset of extractData resolves a
 * column to a property with the plan the bean read (toList, list, stream, toEntity) uses, so a dotted column
 * ({@code address.zip}) is typed by the nested property it is written to, and every Dataset cell is the value (same class,
 * same value) the bean read sets on the bean.
 */
public class BigQueryExecutorFix20261121Test extends BigQueryExecutorTestSupport {

    public static class Fx21Inner {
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

        @Override
        public boolean equals(final Object obj) {
            return obj instanceof final Fx21Inner other && Objects.equals(name, other.name) && Objects.equals(qty, other.qty);
        }

        @Override
        public int hashCode() {
            return Objects.hash(name, qty);
        }

        @Override
        public String toString() {
            return "Fx21Inner(" + name + ", " + qty + ")";
        }
    }

    public static class Fx21Box<T> {
        private T value;

        public T getValue() {
            return value;
        }

        public void setValue(final T value) {
            this.value = value;
        }
    }

    public static class Fx21LongBox extends Fx21Box<Long> {
    }

    public static class Fx21Leaf {
        private String city;
        private Long zip;
        private Integer num;
        private long prim;
        private BigDecimal amount;
        private Boolean flag;
        private Instant seenAt;
        private java.sql.Timestamp ts;
        private LocalDate day;
        private byte[] blob;
        private List<Long> nums;
        private Fx21Inner inner;
        private Map<String, Long> counts;
        /** A field-only property (no accessors). */
        public Long code;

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

        public Integer getNum() {
            return num;
        }

        public void setNum(final Integer num) {
            this.num = num;
        }

        public long getPrim() {
            return prim;
        }

        public void setPrim(final long prim) {
            this.prim = prim;
        }

        public BigDecimal getAmount() {
            return amount;
        }

        public void setAmount(final BigDecimal amount) {
            this.amount = amount;
        }

        public Boolean getFlag() {
            return flag;
        }

        public void setFlag(final Boolean flag) {
            this.flag = flag;
        }

        public Instant getSeenAt() {
            return seenAt;
        }

        public void setSeenAt(final Instant seenAt) {
            this.seenAt = seenAt;
        }

        public java.sql.Timestamp getTs() {
            return ts;
        }

        public void setTs(final java.sql.Timestamp ts) {
            this.ts = ts;
        }

        public LocalDate getDay() {
            return day;
        }

        public void setDay(final LocalDate day) {
            this.day = day;
        }

        public byte[] getBlob() {
            return blob;
        }

        public void setBlob(final byte[] blob) {
            this.blob = blob;
        }

        public List<Long> getNums() {
            return nums;
        }

        public void setNums(final List<Long> nums) {
            this.nums = nums;
        }

        public Fx21Inner getInner() {
            return inner;
        }

        public void setInner(final Fx21Inner inner) {
            this.inner = inner;
        }

        public Map<String, Long> getCounts() {
            return counts;
        }

        public void setCounts(final Map<String, Long> counts) {
            this.counts = counts;
        }

        /** A getter-only (read-only) property. */
        public Long getComputed() {
            return 7L;
        }
    }

    public static class Fx21Wrapper {
        private Fx21Leaf address;

        public Fx21Leaf getAddress() {
            return address;
        }

        public void setAddress(final Fx21Leaf address) {
            this.address = address;
        }
    }

    public static class Fx21Person {
        private String id;
        private Long age;
        @Column("full_name")
        private String fullName;
        @Column("visit_count")
        private Long visits;
        private Fx21Leaf address;
        private Fx21Wrapper deep;
        private Map<String, Object> attrs;
        private List<Fx21Leaf> addresses;
        private Fx21LongBox box;
        private Fx21Box<Long> gbox;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public Long getAge() {
            return age;
        }

        public void setAge(final Long age) {
            this.age = age;
        }

        public String getFullName() {
            return fullName;
        }

        public void setFullName(final String fullName) {
            this.fullName = fullName;
        }

        public Long getVisits() {
            return visits;
        }

        public void setVisits(final Long visits) {
            this.visits = visits;
        }

        public Fx21Leaf getAddress() {
            return address;
        }

        public void setAddress(final Fx21Leaf address) {
            this.address = address;
        }

        public Fx21Wrapper getDeep() {
            return deep;
        }

        public void setDeep(final Fx21Wrapper deep) {
            this.deep = deep;
        }

        public Map<String, Object> getAttrs() {
            return attrs;
        }

        public void setAttrs(final Map<String, Object> attrs) {
            this.attrs = attrs;
        }

        public List<Fx21Leaf> getAddresses() {
            return addresses;
        }

        public void setAddresses(final List<Fx21Leaf> addresses) {
            this.addresses = addresses;
        }

        public Fx21LongBox getBox() {
            return box;
        }

        public void setBox(final Fx21LongBox box) {
            this.box = box;
        }

        public Fx21Box<Long> getGbox() {
            return gbox;
        }

        public void setGbox(final Fx21Box<Long> gbox) {
            this.gbox = gbox;
        }
    }

    private static final FieldList INNER_FIELDS = FieldList.of(Field.of("name", StandardSQLTypeName.STRING), Field.of("qty", StandardSQLTypeName.INT64));
    private static final FieldList COUNT_FIELDS = FieldList.of(Field.of("a", StandardSQLTypeName.INT64), Field.of("b", StandardSQLTypeName.INT64));

    /** One column of a comparison: its field, the cells of the rows, and how to read the property the bean read assigns. */
    private record Col(Field field, Function<Fx21Person, Object> property, FieldValue... cells) {
    }

    private static Col col(final String name, final StandardSQLTypeName type, final Function<Fx21Person, Object> property, final String... texts) {
        return new Col(Field.of(name, type), property, Arrays.stream(texts).map(BigQueryExecutorTestSupport::verifyCell).toArray(FieldValue[]::new));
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

    private static TableResult result(final List<Col> cols) {
        final List<Field> fieldList = new ArrayList<>();
        cols.forEach(c -> fieldList.add(c.field()));
        final FieldList fields = FieldList.of(fieldList);
        final int rowCount = cols.get(0).cells().length;
        final List<FieldValueList> rows = new ArrayList<>();

        for (int r = 0; r < rowCount; r++) {
            final List<FieldValue> cells = new ArrayList<>();

            for (final Col c : cols) {
                cells.add(c.cells()[r]);
            }

            rows.add(FieldValueList.of(cells, fields));
        }

        return result(fields, rows);
    }

    private static <A> A nav(final Fx21Person p, final Function<Fx21Person, A> f) {
        try {
            return f.apply(p);
        } catch (final NullPointerException e) {
            return null;
        }
    }

    private static Fx21Leaf addr(final Fx21Person p) {
        return p.getAddress() == null ? new Fx21Leaf() : p.getAddress();
    }

    /** Every Dataset cell must be the value, of the same class, the bean read set on the bean. */
    private static void assertDatasetAgreesWithBeans(final List<Col> cols) {
        final List<Fx21Person> beans = BigQueryExecutor.toList(result(cols), Fx21Person.class);
        final Dataset dataset = BigQueryExecutor.extractData(result(cols), Fx21Person.class);
        final List<String> failures = new ArrayList<>();

        assertEquals(beans.size(), dataset.size());

        for (final Col c : cols) {
            final String name = c.field().getName();
            final List<Object> column = dataset.getColumn(name);

            for (int r = 0; r < beans.size(); r++) {
                final Object expected = nav(beans.get(r), c.property());
                final Object actual = column.get(r);
                final boolean same = expected instanceof byte[] && actual instanceof byte[] ? Arrays.equals((byte[]) expected, (byte[]) actual)
                        : Objects.equals(expected, actual) && (expected == null || expected.getClass() == actual.getClass());

                if (!same) {
                    failures.add(name + "[" + r + "]: bean " + describe(expected) + ", dataset " + describe(actual));
                }
            }
        }

        assertEquals(List.of(), failures);
    }

    private static String describe(final Object value) {
        return value == null ? "null" : value.getClass().getName() + " " + (value instanceof byte[] ? Arrays.toString((byte[]) value) : String.valueOf(value));
    }

    /** The reported reproduction: an INT64 column {@code address.zip} under a nested {@code Long zip}. */
    @Test
    public void dottedInt64ColumnIsTypedByTheNestedProperty() {
        final List<Col> cols = List.of(col("id", StandardSQLTypeName.STRING, Fx21Person::getId, "p1"),
                col("address.zip", StandardSQLTypeName.INT64, p -> p.getAddress().getZip(), "42"));

        final List<Fx21Person> beans = BigQueryExecutor.toList(result(cols), Fx21Person.class);
        final Dataset dataset = BigQueryExecutor.extractData(result(cols), Fx21Person.class);

        assertEquals(Long.valueOf(42), beans.get(0).getAddress().getZip());
        assertEquals(Long.valueOf(42), dataset.getColumn("address.zip").get(0));
        assertEquals("p1", dataset.getColumn("id").get(0));
    }

    @Test
    public void plainAndDottedScalarColumnsAgreeWithTheBeanRead() {
        assertDatasetAgreesWithBeans(List.of(col("id", StandardSQLTypeName.STRING, Fx21Person::getId, "p1", "p2", null),
                col("age", StandardSQLTypeName.INT64, Fx21Person::getAge, "30", null, "31"),
                col("full_name", StandardSQLTypeName.STRING, Fx21Person::getFullName, "Ann Lee", null, "Bo"),
                col("visit_count", StandardSQLTypeName.INT64, Fx21Person::getVisits, "3", "4", null),
                col("address.city", StandardSQLTypeName.STRING, p -> p.getAddress().getCity(), "Oslo", null, "Rome"),
                col("address.zip", StandardSQLTypeName.INT64, p -> p.getAddress().getZip(), "42", null, "43"),
                col("address.num", StandardSQLTypeName.INT64, p -> p.getAddress().getNum(), "7", "8", null),
                col("address.amount", StandardSQLTypeName.NUMERIC, p -> p.getAddress().getAmount(), "12.50", null, "0.1"),
                col("address.flag", StandardSQLTypeName.BOOL, p -> p.getAddress().getFlag(), "true", "false", null),
                col("address.seenAt", StandardSQLTypeName.TIMESTAMP, p -> p.getAddress().getSeenAt(), "1700000000.123456", null, "1.0"),
                col("address.ts", StandardSQLTypeName.TIMESTAMP, p -> p.getAddress().getTs(), "1700000000.123456", null, "1.0"),
                col("address.day", StandardSQLTypeName.DATE, p -> p.getAddress().getDay(), "2026-11-21", null, "2020-02-29"),
                col("address.blob", StandardSQLTypeName.BYTES, p -> p.getAddress().getBlob(), "AQID", null, "/w=="),
                col("address.code", StandardSQLTypeName.INT64, p -> p.getAddress().code, "5", null, "6"),
                col("deep.address.zip", StandardSQLTypeName.INT64, p -> p.getDeep().getAddress().getZip(), "77", null, "78"),
                col("deep.address.amount", StandardSQLTypeName.NUMERIC, p -> p.getDeep().getAddress().getAmount(), "1.5", "2.5", null)));
    }

    /** A primitive nested leaf: the Dataset holds the boxed value the bean read stores (NULL cells aside). */
    @Test
    public void dottedPrimitiveLeafAgrees() {
        assertDatasetAgreesWithBeans(List.of(col("address.prim", StandardSQLTypeName.INT64, p -> p.getAddress().getPrim(), "9", "10")));
    }

    /**
     * Pins the documented difference for a SQL {@code NULL} under a primitive leaf: the bean keeps the primitive's default
     * ({@code 0}), the Dataset cell is {@code null}, as for every {@code NULL} cell of every column, so that {@code NULL} and
     * {@code 0} stay distinguishable in a Dataset.
     */
    @Test
    public void nullCellOfPrimitiveLeafIsNullInTheDatasetAndTheDefaultInTheBean() {
        final List<Col> cols = List.of(col("address.zip", StandardSQLTypeName.INT64, p -> p.getAddress().getZip(), "1", "2"),
                col("address.prim", StandardSQLTypeName.INT64, p -> p.getAddress().getPrim(), "9", null));

        final List<Fx21Person> beans = BigQueryExecutor.toList(result(cols), Fx21Person.class);
        final Dataset dataset = BigQueryExecutor.extractData(result(cols), Fx21Person.class);

        assertEquals(9L, ((Number) beans.get(0).getAddress().getPrim()).longValue());
        assertEquals(0L, ((Number) beans.get(1).getAddress().getPrim()).longValue());
        assertEquals(9L, ((Number) dataset.getColumn("address.prim").get(0)).longValue());
        assertNull(dataset.getColumn("address.prim").get(1));
    }

    /** Name normalisation of the bean read (snake case, upper case) also applies to the segments of a dotted name. */
    @Test
    public void dottedNamesAreNormalisedAsInTheBeanRead() {
        assertDatasetAgreesWithBeans(List.of(col("address.seen_at", StandardSQLTypeName.TIMESTAMP, p -> addr(p).getSeenAt(), "1700000000.5"),
                col("ADDRESS.ZIP", StandardSQLTypeName.INT64, p -> addr(p).getZip(), "42"),
                col("deep.address.NUM", StandardSQLTypeName.INT64, p -> p.getDeep().getAddress().getNum(), "3")));
    }

    /** A type-variable leaf bound by a generic superclass ({@code box.value}) or by the property's type arguments. */
    @Test
    public void dottedGenericLeafAgrees() {
        final List<Col> cols = List.of(col("box.value", StandardSQLTypeName.INT64, p -> ((Fx21Box<?>) p.getBox()).getValue(), "42", null),
                col("gbox.value", StandardSQLTypeName.INT64, p -> ((Fx21Box<?>) p.getGbox()).getValue(), "43", null));

        assertDatasetAgreesWithBeans(cols);

        final List<Fx21Person> beans = BigQueryExecutor.toList(result(cols), Fx21Person.class);
        final Long boxed = beans.get(0).getBox().getValue(); // ClassCastException if the erased field holds the cell text
        assertEquals(Long.valueOf(42), boxed);
    }

    /** REPEATED and STRUCT fields under a dotted name are converted to the nested property's type. */
    @Test
    public void dottedRepeatedAndStructColumnsAgree() {
        final Field nums = fixBqRepeatedField("address.nums", StandardSQLTypeName.INT64);
        final Field inner = fixBq2Struct("address.inner", INNER_FIELDS);
        final Field counts = fixBq2Struct("address.counts", COUNT_FIELDS);
        final Field deepInner = fixBq2Struct("deep.address.inner", INNER_FIELDS);

        final List<Col> cols = List.of(
                new Col(nums, p -> p.getAddress().getNums(), fixBqRepeated(verifyCell("1"), verifyCell("2")), fixBqRepeated(), fixBqRepeated(verifyCell("3"))),
                new Col(inner, p -> p.getAddress().getInner(), fixBqRecord(verifyCell("a"), verifyCell("5")), verifyCell(null),
                        fixBqRecord(verifyCell(null), verifyCell("6"))),
                new Col(counts, p -> p.getAddress().getCounts(), fixBqRecord(verifyCell("1"), verifyCell("2")), verifyCell(null),
                        fixBqRecord(verifyCell("3"), verifyCell(null))),
                new Col(deepInner, p -> p.getDeep().getAddress().getInner(), fixBqRecord(verifyCell("d"), verifyCell("8")), verifyCell(null),
                        verifyCell(null)));

        assertDatasetAgreesWithBeans(cols);

        final Dataset dataset = BigQueryExecutor.extractData(result(cols), Fx21Person.class);
        assertEquals(List.of(1L, 2L), dataset.getColumn("address.nums").get(0));
        assertEquals(Fx21Inner.class, dataset.getColumn("address.inner").get(0).getClass());
        final Map<String, Long> expectedCounts = new LinkedHashMap<>();
        expectedCounts.put("a", 1L);
        expectedCounts.put("b", 2L);
        assertEquals(expectedCounts, dataset.getColumn("address.counts").get(0));
        assertEquals(Long.valueOf(8), ((Fx21Inner) dataset.getColumn("deep.address.inner").get(0)).getQty());
    }

    /**
     * Columns the bean read ignores keep their raw cell values and never fail: a dotted name whose prefix is not a property, one
     * through a {@code Map} property, a leaf that does not exist, and a getter-only leaf.
     */
    @Test
    public void dottedColumnsTheBeanReadIgnoresStayRaw() {
        final List<Col> cols = List.of(col("id", StandardSQLTypeName.STRING, Fx21Person::getId, "p1", "p2"),
                col("nope.zip", StandardSQLTypeName.INT64, p -> null, "42", null), col("attrs.zip", StandardSQLTypeName.INT64, p -> null, "43", null),
                col("address.nope", StandardSQLTypeName.INT64, p -> null, "44", null),
                col("address.computed", StandardSQLTypeName.STRING, p -> null, "abc", null));

        final List<Fx21Person> beans = BigQueryExecutor.toList(result(cols), Fx21Person.class);
        final Dataset dataset = BigQueryExecutor.extractData(result(cols), Fx21Person.class);

        assertEquals("p1", beans.get(0).getId());
        assertNull(beans.get(0).getAttrs());
        assertNull(beans.get(0).getAddress());

        assertEquals(Arrays.asList("42", null), dataset.getColumn("nope.zip"));
        assertEquals(Arrays.asList("43", null), dataset.getColumn("attrs.zip"));
        assertEquals(Arrays.asList("44", null), dataset.getColumn("address.nope"));
        assertEquals(Arrays.asList("abc", null), dataset.getColumn("address.computed"));
    }

    /** A dotted name through a collection property: the Dataset cell is the value the bean read writes into the first element. */
    @Test
    public void dottedColumnThroughCollectionPropertyAgrees() {
        assertDatasetAgreesWithBeans(List.of(col("addresses.zip", StandardSQLTypeName.INT64, p -> p.getAddresses().get(0).getZip(), "42", "43"),
                col("addresses.amount", StandardSQLTypeName.NUMERIC, p -> p.getAddresses().get(0).getAmount(), "1.25", "2.5")));
    }

    /** The executor's query(Class, ...) Dataset and its list/stream beans agree as the static readers do. */
    @Test
    public void executorQueryDatasetAgreesWithListAndStream() throws Exception {
        final List<Col> cols = List.of(col("id", StandardSQLTypeName.STRING, Fx21Person::getId, "p1"),
                col("address.zip", StandardSQLTypeName.INT64, p -> p.getAddress().getZip(), "42"),
                col("address.amount", StandardSQLTypeName.NUMERIC, p -> p.getAddress().getAmount(), "12.50"));
        final BigQuery client = mock(BigQuery.class);
        when(client.query(any(QueryJobConfiguration.class))).thenAnswer(inv -> result(cols));
        final BigQueryExecutor executor = new BigQueryExecutor(client);

        final Dataset dataset = executor.query(Fx21Person.class, "SELECT 1");
        final Fx21Person listed = executor.list(Fx21Person.class, "SELECT 1").get(0);
        final Fx21Person streamed = executor.stream(Fx21Person.class, "SELECT 1").toList().get(0);

        assertNotNull(listed.getAddress());
        assertEquals(listed.getAddress().getZip(), dataset.getColumn("address.zip").get(0));
        assertEquals(streamed.getAddress().getZip(), dataset.getColumn("address.zip").get(0));
        assertEquals(new BigDecimal("12.50"), dataset.getColumn("address.amount").get(0));
        assertEquals(listed.getAddress().getAmount(), dataset.getColumn("address.amount").get(0));
        assertSame(Long.class, dataset.getColumn("address.zip").get(0).getClass());
        assertArrayEquals(new Object[] { "p1" }, dataset.getColumn("id").toArray());
    }
}
