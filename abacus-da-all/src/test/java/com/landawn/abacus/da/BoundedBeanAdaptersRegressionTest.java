/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.util.Bytes;
import org.bson.Document;
import org.junit.jupiter.api.Test;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.TableResult;
import com.landawn.abacus.da.cassandra.CassandraExecutor;
import com.landawn.abacus.da.gcp.BigQueryExecutor;
import com.landawn.abacus.da.hbase.AnyPut;
import com.landawn.abacus.da.hbase.HBaseExecutor;
import com.landawn.abacus.da.mongodb.MongoDBBase;
import com.landawn.abacus.util.HBaseColumn;
import com.landawn.abacus.util.N;

public class BoundedBeanAdaptersRegressionTest {

    // The raw class still declares the list element type. Reading "12" as String or 12 as Integer loses that bound.
    public static class Root<T extends List<Long>> {
        private String id;
        private T value;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public T getValue() {
            return value;
        }

        public void setValue(final T value) {
            this.value = value;
        }
    }

    public static class Holder {
        @SuppressWarnings("rawtypes")
        public Root raw;
    }

    @SuppressWarnings("rawtypes")
    public static class Child extends Root {
        public String label;
    }

    public static class Grandchild extends Child {
    }

    public static class EnumRow<E extends Enum<E>, T extends List<Long>> {
        public String name;
        public List<E> flags;
        public T numbers;
    }

    public static class Attributes<V> extends LinkedHashMap<String, V> {
    }

    public static class MapRow<T extends Attributes<Long>> {
        public String name;
        public T attrs;
    }

    @Test
    void unavailableArgumentsLeaveOtherPropertiesReadable() {
        final String json = "{\"name\":\"ok\",\"numbers\":[\"42\"]}";
        final var enumType = N.typeOf(EnumRow.class);
        final var mapType = N.typeOf(MapRow.class);
        for (final Object result : List.of(TypedJson.read(json, enumType), TypedJson.readStored(json, enumType), TypedJson.readExact(json, enumType),
                MongoDBBase.toEntity(Document.parse(json), EnumRow.class))) {
            final EnumRow<?, ?> row = (EnumRow<?, ?>) result;
            assertEquals("ok", row.name);
            assertEquals(List.of(42L), row.numbers);
        }
        for (final Object result : List.of(TypedJson.read(json, mapType), TypedJson.readStored(json, mapType), TypedJson.readExact(json, mapType),
                MongoDBBase.toEntity(Document.parse(json), MapRow.class))) {
            assertEquals("ok", ((MapRow<?>) result).name);
        }
    }

    @Test
    void inheritedRawBoundsApplyThroughMultipleLevels() {
        final String json = "{\"label\":\"ok\",\"value\":[\"42\"]}";
        for (final Class<? extends Child> cls : List.of(Child.class, Grandchild.class)) {
            final var type = N.typeOf(cls);
            for (final Object result : List.of(TypedJson.read(json, type), TypedJson.readStored(json, type), TypedJson.readExact(json, type),
                    MongoDBBase.toEntity(Document.parse(json), cls))) {
                assertEquals("ok", ((Child) result).label);
                assertEquals(List.of(42L), ((Child) result).getValue());
            }
        }
    }

    public static class Versioned<T extends List<HBaseColumn<Long>>> {
        public String id;
        public T value;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public T getValue() {
            return value;
        }

        public void setValue(final T value) {
            this.value = value;
        }
    }

    @Test
    void bigQueryResolvesTheBoundForRootAndNestedRows() {
        final Field repeated = Field.newBuilder("value", StandardSQLTypeName.STRING).setMode(Field.Mode.REPEATED).build();
        final FieldValue array = FieldValue.of(FieldValue.Attribute.REPEATED, FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, "12"))));
        final FieldList flat = FieldList.of(repeated);
        final FieldValueList row = FieldValueList.of(List.of(array), flat);
        final FieldList nested = FieldList.of(Field.newBuilder("raw", StandardSQLTypeName.STRUCT, repeated).build());
        final FieldValueList outer = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.RECORD, row)), nested);

        assertEquals(List.of(12L), BigQueryExecutor.toEntity(flat, row, Root.class).getValue());
        assertEquals(List.of(12L), BigQueryExecutor.toEntity(flat, row, Child.class).getValue());
        assertEquals(List.of(12L), BigQueryExecutor.toEntity(row, Root.class).getValue());
        assertEquals(List.of(12L), BigQueryExecutor.toEntity(nested, outer, Holder.class).raw.getValue());

        final TableResult table = mock(TableResult.class);
        when(table.getSchema()).thenReturn(Schema.of(flat));
        when(table.getTotalRows()).thenReturn(1L);
        when(table.iterateAll()).thenReturn(List.of(row));
        assertEquals(List.of(12L), BigQueryExecutor.toList(table, Root.class).getFirst().getValue());
        assertEquals(List.of(List.of(12L)), BigQueryExecutor.extractData(table, Root.class).getColumn("value"));
    }

    @Test
    void cassandraResolvesTheBoundForRootRows() {
        final Row row = mock(Row.class);
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);
        final ColumnDefinition column = mock(ColumnDefinition.class);
        when(row.getColumnDefinitions()).thenReturn(columns);
        when(columns.size()).thenReturn(1);
        when(columns.get(0)).thenReturn(column);
        when(column.getName()).thenReturn(CqlIdentifier.fromInternal("value"));
        when(column.getType()).thenReturn(DataTypes.listOf(DataTypes.TEXT));
        when(row.getObject(0)).thenReturn(List.of("12"));

        assertEquals(List.of(12L), CassandraExecutor.toEntity(row, Root.class).getValue());
        assertEquals(List.of(12L), CassandraExecutor.toEntity(row, Child.class).getValue());

        final ResultSet rows = mock(ResultSet.class);
        when(rows.getColumnDefinitions()).thenReturn(columns);
        when(rows.iterator()).thenAnswer(invocation -> List.of(row).iterator());
        assertEquals(List.of(12L), CassandraExecutor.toList(rows, Root.class).getFirst().getValue());
        assertEquals(List.of(List.of(12L)), CassandraExecutor.extractData(rows, Root.class).getColumn("value"));
    }

    @Test
    void cassandraV3ResolvesTheBoundForRootRows() {
        final com.datastax.driver.core.Row row = mock(com.datastax.driver.core.Row.class);
        final com.datastax.driver.core.ColumnDefinitions columns = mock(com.datastax.driver.core.ColumnDefinitions.class);
        when(row.getColumnDefinitions()).thenReturn(columns);
        when(columns.size()).thenReturn(1);
        when(columns.getName(0)).thenReturn("value");
        when(columns.getType(0)).thenReturn(com.datastax.driver.core.DataType.list(com.datastax.driver.core.DataType.text()));
        when(row.getObject(0)).thenReturn(List.of("12"));

        assertEquals(List.of(12L), com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toEntity(row, Root.class).getValue());
        assertEquals(List.of(12L), com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toEntity(row, Child.class).getValue());

        final com.datastax.driver.core.ResultSet rows = mock(com.datastax.driver.core.ResultSet.class);
        when(rows.getColumnDefinitions()).thenReturn(columns);
        when(rows.iterator()).thenAnswer(invocation -> List.of(row).iterator());
        assertEquals(List.of(12L), com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(rows, Root.class).getFirst().getValue());
        assertEquals(List.of(List.of(12L)), com.landawn.abacus.da.cassandra.v3.CassandraExecutor.extractData(rows, Root.class).getColumn("value"));
    }

    @Test
    void hbaseRestoresLongElementsFromTheCellsWrittenByAnyPut() {
        final Root<List<Long>> original = new Root<>();
        original.setId("r1");
        original.setValue(List.of(12L));
        final List<Cell> cells = new ArrayList<>();
        AnyPut.create(original).val().getFamilyCellMap().values().forEach(cells::addAll);

        final Root<?> decoded = HBaseExecutor.toEntity(Result.create(cells), Root.class);
        assertEquals(original.getId(), decoded.getId());
        assertEquals(original.getValue(), decoded.getValue());
        assertEquals(original.getValue(), HBaseExecutor.toEntity(Result.create(cells), Child.class).getValue());
    }

    @Test
    void hbaseWritesTheBoundedVersionsSeparatelyAndReadsEarlierSingleCellRows() {
        final Versioned<List<HBaseColumn<Long>>> row = new Versioned<>();
        row.id = "r1";
        row.value = List.of(HBaseColumn.valueOf(12L, 321), HBaseColumn.valueOf(7L, 300));
        final List<Cell> cells = new ArrayList<>();
        AnyPut.create(row).val().getFamilyCellMap().values().forEach(cells::addAll);

        assertEquals(List.of(321L, 300L), cells.stream().map(Cell::getTimestamp).toList());
        assertEquals(row.value, HBaseExecutor.toEntity(Result.create(cells), Versioned.class).value);

        // The erased property type used to store the entire list at the put's timestamp.
        final Cell legacy = new KeyValue(Bytes.toBytes("r1"), Bytes.toBytes("value"), new byte[0], 900, Bytes.toBytes("[\"321:12\", \"300:7\"]"));
        assertEquals(row.value, HBaseExecutor.toEntity(Result.create(List.of(legacy)), Versioned.class).value);
    }
}
