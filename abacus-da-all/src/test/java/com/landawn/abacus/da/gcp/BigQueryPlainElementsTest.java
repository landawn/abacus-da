package com.landawn.abacus.da.gcp;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.SequencedMap;
import java.util.Set;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;

import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValue.Attribute;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.LegacySQLTypeName;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.landawn.abacus.util.u.Optional;

/**
 * Columns of plain text cells, whose lists, arrays and maps are filled without a JSON round trip.
 */
class BigQueryPlainElementsTest {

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

    record Scalars(Long id, int count, String name, Boolean active, Timestamp at, Object raw, List<Long> longs) {
    }

    private static FieldValue text(final String value) {
        return FieldValue.of(Attribute.PRIMITIVE, value);
    }

    private static FieldValue cells(final Attribute attribute, final String... values) {
        return FieldValue.of(attribute, FieldValueList.of(Stream.of(values).map(BigQueryPlainElementsTest::text).toList()));
    }

    private static <T> T read(final Field field, final FieldValue cell, final Class<T> cls) {
        return BigQueryExecutor.toEntity(FieldList.of(field), FieldValueList.of(List.of(cell)), cls);
    }

    private static <T> T repeated(final String name, final StandardSQLTypeName type, final Class<T> cls, final String... values) {
        return read(Field.newBuilder(name, type).setMode(Field.Mode.REPEATED).build(), cells(Attribute.REPEATED, values), cls);
    }

    private static Field struct(final String name, final StandardSQLTypeName type, final Field.Mode mode) {
        return Field.newBuilder(name, LegacySQLTypeName.RECORD, FieldList.of(Field.of("zeta", type), Field.of("beta", type), Field.of("alpha", type)))
                .setMode(mode)
                .build();
    }

    @Test
    void repeatedCellsFillListsAndKeepNulls() {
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
    void repeatedCellsFillArrays() {
        assertArrayEquals(new long[] { 1, 0, 3 }, repeated("longs", StandardSQLTypeName.INT64, ArrayValues.class, "1", null, "3").longs);
        assertArrayEquals(new Integer[] { 1, null, 3 }, repeated("integers", StandardSQLTypeName.INT64, ArrayValues.class, "1", null, "3").integers);
        assertArrayEquals(new double[] { 0.25, -1e-7 }, repeated("doubles", StandardSQLTypeName.FLOAT64, ArrayValues.class, "0.25", "-1e-7").doubles);
        assertArrayEquals(new float[] { 0.1f, 16777216f }, repeated("floats", StandardSQLTypeName.FLOAT64, ArrayValues.class, "0.1", "16777217").floats);
        assertArrayEquals(new String[] { "x", null }, repeated("strings", StandardSQLTypeName.STRING, ArrayValues.class, "x", null).strings);
        assertEquals(0, repeated("doubles", StandardSQLTypeName.FLOAT64, ArrayValues.class).doubles.length);
    }

    @Test
    void unusualNumberTextIsLeftToTheTypeCodec() {
        assertEquals(List.of(Double.NaN, Double.NEGATIVE_INFINITY, 1.0),
                repeated("doubles", StandardSQLTypeName.FLOAT64, ListValues.class, "NaN", "-Infinity", "1.0").doubles);
        assertEquals(Arrays.asList(null, 2L), repeated("longs", StandardSQLTypeName.INT64, ListValues.class, "", "2").longs);
        assertThrows(NumberFormatException.class, () -> repeated("longs", StandardSQLTypeName.INT64, ListValues.class, "1", "1.5"));
        assertThrows(NumberFormatException.class, () -> repeated("longs", StandardSQLTypeName.INT64, ListValues.class, "\u0661"));
        assertThrows(ArithmeticException.class, () -> repeated("longs", StandardSQLTypeName.INT64, ListValues.class, "9223372036854775808"));
        assertThrows(ArithmeticException.class, () -> repeated("integers", StandardSQLTypeName.INT64, ListValues.class, "3000000000"));
    }

    @Test
    void structMapsOfPlainValuesKeepTheSchemaOrder() {
        // The names hash into another order. A natively decoded map, such as Map<String, Instant>, already kept it.
        final MapValues longs = read(struct("longs", StandardSQLTypeName.INT64, Field.Mode.NULLABLE), cells(Attribute.RECORD, "1", null, "3"), MapValues.class);
        assertEquals("{zeta=1, beta=null, alpha=3}", longs.longs.toString());
        final MapValues strings = read(struct("strings", StandardSQLTypeName.STRING, Field.Mode.NULLABLE), cells(Attribute.RECORD, "x", "\"", "[]"),
                MapValues.class);
        assertEquals("{zeta=x, beta=\", alpha=[]}", strings.strings.toString());
        final MapValues doubles = read(struct("doubles", StandardSQLTypeName.FLOAT64, Field.Mode.NULLABLE), cells(Attribute.RECORD, "1.5", "NaN", ""),
                MapValues.class);
        assertEquals("{zeta=1.5, beta=NaN, alpha=null}", doubles.doubles.toString());
    }

    @Test
    void emptyIntegerTextIsNullInEveryStructMap() {
        final FieldValue record = cells(Attribute.RECORD, "", "2", "3");
        assertEquals("{zeta=null, beta=2, alpha=3}",
                read(struct("longs", StandardSQLTypeName.INT64, Field.Mode.NULLABLE), record, MapValues.class).longs.toString());
        assertEquals("[{zeta=null, beta=2, alpha=3}]", read(struct("rows", StandardSQLTypeName.INT64, Field.Mode.REPEATED),
                FieldValue.of(Attribute.REPEATED, FieldValueList.of(List.of(record))), MapValues.class).rows.toString());
    }

    @Test
    void recordComponentsKeepTheirDecodedValues() {
        final FieldList fields = FieldList.of(Field.of("id", StandardSQLTypeName.INT64), Field.of("count", StandardSQLTypeName.INT64),
                Field.of("name", StandardSQLTypeName.STRING), Field.of("active", StandardSQLTypeName.BOOL), Field.of("at", StandardSQLTypeName.TIMESTAMP),
                Field.of("raw", StandardSQLTypeName.INT64), Field.newBuilder("longs", StandardSQLTypeName.INT64).setMode(Field.Mode.REPEATED).build());
        final FieldValueList row = FieldValueList
                .of(List.of(text("1"), text("2"), text("n"), text("true"), text("1.5"), text("5"), cells(Attribute.REPEATED, "6", "7")));
        assertEquals(new Scalars(1L, 2, "n", true, new Timestamp(1500), "5", List.of(6L, 7L)), BigQueryExecutor.toEntity(fields, row, Scalars.class));

        final FieldValueList nulls = FieldValueList.of(List.of(text(null), text(null), text(null), text(null), text(null), text(null), text(null)));
        assertEquals(new Scalars(null, 0, null, null, null, null, null), BigQueryExecutor.toEntity(fields, nulls, Scalars.class));
    }
}
