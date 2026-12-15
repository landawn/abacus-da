package com.landawn.abacus.da.gcp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;

import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.ImmutableMap;
import com.landawn.abacus.util.ImmutableSet;

import lombok.Data;

/**
 * An immutable container of {@code Iterable<E>} values, and a map of typed lists, read from a {@code STRUCT} whose field
 * holds a {@code REPEATED} value: the elements are of the declared element type.
 */
public class BigQueryExecutorFindings20261214Test extends BigQueryExecutorTestSupport {

    @Data
    public static class ImmutableIterableHolders {
        private ImmutableList<Iterable<Long>> longList;
        private ImmutableSet<Iterable<Long>> longSet;
        private ImmutableMap<String, Iterable<Long>> longMap;
    }

    @Data
    public static class TypedListMapLists {
        private List<Map<String, List<com.google.cloud.Date>>> dateMaps;
        private Map<String, List<Long>>[] longMaps;
    }

    @Data
    public static class TypedListMaps {
        private Map<String, List<com.google.cloud.Date>> dateMap;
        private Map<String, List<Long>> longMap;
    }

    private static FieldValue struct(final FieldList subFields, final FieldValue... values) {
        return FieldValue.of(FieldValue.Attribute.RECORD, FieldValueList.of(List.of(values), subFields));
    }

    /**
     * An {@code ImmutableList}, {@code ImmutableSet} or {@code ImmutableMap} of {@code Iterable<Long>} read from a STRUCT
     * holding a REPEATED INT64 value holds Longs. The typed elements were written back into the immutable container the
     * conversion had already created, which failed the read with an UnsupportedOperationException.
     */
    @Test
    public void immutableContainerOfIterablesHoldsTypedElements() {
        final FieldList repeatedFields = FieldList.of(fixBqRepeatedField("r", StandardSQLTypeName.INT64));
        final FieldValue repeatedStruct = struct(repeatedFields, fixBqRepeated(verifyCell("1"), verifyCell("2")));
        final FieldList fields = FieldList.of(Field.newBuilder("longList", StandardSQLTypeName.STRUCT, repeatedFields).build(),
                Field.newBuilder("longSet", StandardSQLTypeName.STRUCT, repeatedFields).build(),
                Field.newBuilder("longMap", StandardSQLTypeName.STRUCT, repeatedFields).build());
        final FieldValueList row = FieldValueList.of(List.of(repeatedStruct, repeatedStruct, repeatedStruct), fields);

        final ImmutableIterableHolders bean = BigQueryExecutor.toEntity(fields, row, ImmutableIterableHolders.class);

        assertInstanceOf(ImmutableList.class, bean.getLongList());
        assertEquals(List.of(List.of(1L, 2L)), List.copyOf(bean.getLongList()));
        assertInstanceOf(ImmutableSet.class, bean.getLongSet());
        assertEquals(Set.of(List.of(1L, 2L)), Set.copyOf(bean.getLongSet()));
        assertInstanceOf(ImmutableMap.class, bean.getLongMap());
        assertEquals(Map.of("r", List.of(1L, 2L)), Map.copyOf(bean.getLongMap()));
    }

    /**
     * A {@code Map<String, List<com.google.cloud.Date>>} read from a STRUCT holding a REPEATED DATE value holds Dates: its
     * lists held the DATE text (a ClassCastException where the caller read an element).
     */
    @Test
    public void mapOfTypedListsFromStructHoldsTheElementType() {
        final FieldList dateFields = FieldList.of(fixBqRepeatedField("d", StandardSQLTypeName.DATE));
        final FieldList longFields = FieldList.of(fixBqRepeatedField("n", StandardSQLTypeName.INT64));
        final FieldList fields = FieldList.of(Field.newBuilder("dateMap", StandardSQLTypeName.STRUCT, dateFields).build(),
                Field.newBuilder("longMap", StandardSQLTypeName.STRUCT, longFields).build());
        final FieldValueList row = FieldValueList.of(List.of(struct(dateFields, fixBqRepeated(verifyCell("2024-06-21"), verifyCell("2024-06-22"))),
                struct(longFields, fixBqRepeated(verifyCell("1"), verifyCell("2")))), fields);

        final TypedListMaps bean = BigQueryExecutor.toEntity(fields, row, TypedListMaps.class);

        assertEquals(Map.of("d", List.of(com.google.cloud.Date.fromYearMonthDay(2024, 6, 21), com.google.cloud.Date.fromYearMonthDay(2024, 6, 22))),
                bean.getDateMap());
        assertInstanceOf(com.google.cloud.Date.class, bean.getDateMap().get("d").get(0));
        assertEquals(Map.of("n", List.of(1L, 2L)), bean.getLongMap());
        assertInstanceOf(Long.class, bean.getLongMap().get("n").get(0));
    }

    /**
     * The elements of a REPEATED STRUCT column read into {@code List<Map<String, List<com.google.cloud.Date>>>} or
     * {@code Map<String, List<Long>>[]} hold the declared element type, as a {@code Map<String, List<E>>} read from a STRUCT
     * does, in both payload shapes (as the client decodes them, schema-less, and with the sub-schema attached): the date lists
     * held the DATE text.
     */
    @Test
    public void repeatedStructIntoMapsOfTypedListsHoldsTheElementType() {
        final FieldList dateFields = FieldList.of(fixBqRepeatedField("d", StandardSQLTypeName.DATE));
        final FieldList longFields = FieldList.of(fixBqRepeatedField("n", StandardSQLTypeName.INT64));
        final FieldList fields = FieldList.of(verifyRepeatedStruct("dateMaps", dateFields), verifyRepeatedStruct("longMaps", longFields));
        final com.google.cloud.Date day = com.google.cloud.Date.fromYearMonthDay(2024, 6, 21);

        for (final boolean sdk : new boolean[] { true, false }) {
            final FieldValue dates = mxRecord(sdk, dateFields, mxRepeated(sdk, verifyCell("2024-06-21")));
            final FieldValue longs = mxRecord(sdk, longFields, mxRepeated(sdk, verifyCell("1"), verifyCell("2")));
            final FieldValueList row = FieldValueList.of(List.of(mxRepeated(sdk, dates, dates), mxRepeated(sdk, longs)), fields);

            final TypedListMapLists bean = BigQueryExecutor.toEntity(fields, row, TypedListMapLists.class);

            assertEquals(List.of(Map.of("d", List.of(day)), Map.of("d", List.of(day))), bean.getDateMaps(), "sdk=" + sdk);
            assertInstanceOf(com.google.cloud.Date.class, bean.getDateMaps().get(1).get("d").get(0), "sdk=" + sdk);
            assertEquals(1, bean.getLongMaps().length, "sdk=" + sdk);
            assertEquals(Map.of("n", List.of(1L, 2L)), bean.getLongMaps()[0], "sdk=" + sdk);
            assertInstanceOf(Long.class, bean.getLongMaps()[0].get("n").get(0), "sdk=" + sdk);
        }
    }
}
