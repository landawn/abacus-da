/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.util.Bytes;
import org.bson.BSONObject;
import org.bson.Document;
import org.junit.jupiter.api.Test;

import com.datastax.driver.core.CodecRegistry;
import com.datastax.driver.core.DataType;
import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.UDTValue;
import com.datastax.driver.core.UserType;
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
import com.landawn.abacus.da.BoundedBeanFixtures.Address;
import com.landawn.abacus.da.BoundedBeanFixtures.Holder;
import com.landawn.abacus.da.BoundedBeanFixtures.Root;
import com.landawn.abacus.da.cassandra.CassandraExecutor;
import com.landawn.abacus.da.gcp.BigQueryExecutor;
import com.landawn.abacus.da.hbase.AnyPut;
import com.landawn.abacus.da.hbase.HBaseExecutor;
import com.landawn.abacus.da.mongodb.MongoDBBase;
import com.landawn.abacus.util.HBaseColumn;
import com.landawn.abacus.util.N;

/**
 * Cross-adapter contract tests verifying that bounded generic bean declarations preserve their
 * declared upper bounds across JSON readers, DynamoDB, MongoDB, BigQuery, Cassandra (drivers v4 and v3),
 * and HBase.
 */
public class BoundedBeanAdaptersContractTest {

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
    void rawEnumMetadataLookupDoesNotHideOtherBindingsOrEraseConcreteEnumTypes() throws Exception {
        final var raw = N.typeOf(EnumRow.class);
        final var rawInfo = ContainerTypes.beanInfo(raw);
        assertEquals("numbers", DottedPaths.property(rawInfo, "numbers").name);
        final EnumRow<?, ?> row = (EnumRow<?, ?>) TypedJson.readStored("{\"flags\":null,\"numbers\":[\"42\"]}", raw);
        assertEquals(List.of(42L), row.numbers);

        final var typed = com.landawn.abacus.type.Type.of(ConcreteEnumRow.class.getDeclaredField("value").getGenericType());
        final EnumRow<?, ?> concrete = (EnumRow<?, ?>) TypedJson.readStored("{\"flags\":[\"READY\"],\"numbers\":[\"7\"]}", typed);
        assertEquals(List.of(Flag.READY), concrete.flags);
        assertEquals(List.of(7L), concrete.numbers);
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

    @Test
    void mongoStoredJsonOfARawBoundedBeanKeepsItsValues() {
        final RawHolder holder = MongoDBBase
                .toEntity(new Document("raw", "{\"nums\":[1,2],\"num\":3}").append("node", "{\"name\":\"a\",\"kids\":[{\"name\":\"b\"}]}"), RawHolder.class);

        assertEquals(List.of(1, 2), holder.raw.nums);
        assertEquals(3, holder.raw.num);
        assertFalse(holder.node.kids.get(0) instanceof BSONObject, String.valueOf(holder.node.kids.get(0).getClass()));
    }

    @Test
    void bigQueryResolvesTheBoundForRootAndNestedRows() {
        final Field repeated = Field.newBuilder("value", StandardSQLTypeName.STRING).setMode(Field.Mode.REPEATED).build();
        final FieldValue array = FieldValue.of(FieldValue.Attribute.REPEATED, FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, "12"))));
        final FieldList flat = FieldList.of(repeated);
        final FieldValueList row = FieldValueList.of(List.of(array), flat);
        final FieldList nested = FieldList.of(Field.newBuilder("raw", StandardSQLTypeName.STRUCT, repeated).build());
        final FieldValueList outer = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.RECORD, row)), nested);

        assertEquals(List.of(12L), BigQueryExecutor.toEntity(flat, row, BoundedRoot.class).getValue());
        assertEquals(List.of(12L), BigQueryExecutor.toEntity(flat, row, Child.class).getValue());
        assertEquals(List.of(12L), BigQueryExecutor.toEntity(row, BoundedRoot.class).getValue());
        assertEquals(List.of(12L), BigQueryExecutor.toEntity(nested, outer, RawRootHolder.class).raw.getValue());

        final TableResult table = mock(TableResult.class);
        when(table.getSchema()).thenReturn(Schema.of(flat));
        when(table.getTotalRows()).thenReturn(1L);
        when(table.iterateAll()).thenReturn(List.of(row));
        assertEquals(List.of(12L), BigQueryExecutor.toList(table, BoundedRoot.class).getFirst().getValue());
        assertEquals(List.of(List.of(12L)), BigQueryExecutor.extractData(table, BoundedRoot.class).getColumn("value"));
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

        assertEquals(List.of(12L), CassandraExecutor.toEntity(row, BoundedRoot.class).getValue());
        assertEquals(List.of(12L), CassandraExecutor.toEntity(row, Child.class).getValue());

        final ResultSet rows = mock(ResultSet.class);
        when(rows.getColumnDefinitions()).thenReturn(columns);
        when(rows.iterator()).thenAnswer(invocation -> List.of(row).iterator());
        assertEquals(List.of(12L), CassandraExecutor.toList(rows, BoundedRoot.class).getFirst().getValue());
        assertEquals(List.of(List.of(12L)), CassandraExecutor.extractData(rows, BoundedRoot.class).getColumn("value"));
    }

    @Test
    @SuppressWarnings("deprecation")
    void cassandraV3ResolvesTheBoundForRootRows() {
        final com.datastax.driver.core.Row row = mock(com.datastax.driver.core.Row.class);
        final com.datastax.driver.core.ColumnDefinitions columns = mock(com.datastax.driver.core.ColumnDefinitions.class);
        when(row.getColumnDefinitions()).thenReturn(columns);
        when(columns.size()).thenReturn(1);
        when(columns.getName(0)).thenReturn("value");
        when(columns.getType(0)).thenReturn(DataType.list(DataType.text()));
        when(row.getObject(0)).thenReturn(List.of("12"));

        assertEquals(List.of(12L), com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toEntity(row, BoundedRoot.class).getValue());
        assertEquals(List.of(12L), com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toEntity(row, Child.class).getValue());

        final com.datastax.driver.core.ResultSet rows = mock(com.datastax.driver.core.ResultSet.class);
        when(rows.getColumnDefinitions()).thenReturn(columns);
        when(rows.iterator()).thenAnswer(invocation -> List.of(row).iterator());
        assertEquals(List.of(12L), com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(rows, BoundedRoot.class).getFirst().getValue());
        assertEquals(List.of(List.of(12L)), com.landawn.abacus.da.cassandra.v3.CassandraExecutor.extractData(rows, BoundedRoot.class).getColumn("value"));
    }

    @Test
    @SuppressWarnings("deprecation")
    void cassandraV3UdtConvertsOpenBoundedPositions() throws Exception {
        final UserType box = userType("box", "key", DataType.list(DataType.text()), "value", DataType.list(DataType.text()));
        final UDTValue boxValue = box.newValue().setList("key", List.of("11"), String.class).setList("value", List.of("12"), String.class);

        final Holder holder = com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toEntity(v3Row("box", box, boxValue), Holder.class);

        assertAll(() -> assertEquals(List.of(11L), holder.box.key), () -> assertEquals(List.of(12L), holder.box.value));

        final UserType address = userType("address", "zipCodeSaved", DataType.text());
        final UserType inner = userType("inner", "child", address);
        // Driver 3 folds unquoted CQL identifiers to lowercase. Keep the mixed case of the mapped field.
        final UDTValue innerValue = inner.newValue().setUDTValue("child", address.newValue().setString("\"zipCodeSaved\"", "02134"));

        final Root root = com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toEntity(v3Row("inner", inner, innerValue), Root.class);

        assertEquals("02134", assertInstanceOf(Address.class, root.inner.child).zip);
    }

    @Test
    @SuppressWarnings({ "deprecation", "rawtypes" })
    void dottedColumnsFillTheSameMemberOfASetBoundedByARawSuperclass() {
        final Map<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue> item = new LinkedHashMap<>();
        item.put("value.text", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("a"));
        item.put("value.name", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("b"));
        final Map<String, com.amazonaws.services.dynamodbv2.model.AttributeValue> v1Item = new LinkedHashMap<>();
        v1Item.put("value.text", new com.amazonaws.services.dynamodbv2.model.AttributeValue("a"));
        v1Item.put("value.name", new com.amazonaws.services.dynamodbv2.model.AttributeValue("b"));

        final Document document = new Document("value.text", "a").append("value.name", "b");
        final FieldList fields = FieldList.of(Field.of("value.text", StandardSQLTypeName.STRING), Field.of("value.name", StandardSQLTypeName.STRING));
        final FieldValueList record = FieldValueList
                .of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, "a"), FieldValue.of(FieldValue.Attribute.PRIMITIVE, "b")), fields);

        final Row row = mock(Row.class);
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);
        final com.datastax.driver.core.Row v3Row = mock(com.datastax.driver.core.Row.class);
        final com.datastax.driver.core.ColumnDefinitions v3Columns = mock(com.datastax.driver.core.ColumnDefinitions.class);
        when(row.getColumnDefinitions()).thenReturn(columns);
        when(columns.size()).thenReturn(2);
        when(v3Row.getColumnDefinitions()).thenReturn(v3Columns);
        when(v3Columns.size()).thenReturn(2);
        for (int i = 0; i < 2; i++) {
            final String name = i == 0 ? "value.text" : "value.name";
            final String value = i == 0 ? "a" : "b";
            final ColumnDefinition column = mock(ColumnDefinition.class);
            when(column.getName()).thenReturn(CqlIdentifier.fromInternal(name));
            when(column.getType()).thenReturn(DataTypes.TEXT);
            when(columns.get(i)).thenReturn(column);
            when(row.getObject(i)).thenReturn(value);
            when(v3Columns.getName(i)).thenReturn(name);
            when(v3Columns.getType(i)).thenReturn(DataType.text());
            when(v3Row.getObject(i)).thenReturn(value);
        }

        final Set<Tag> expected = Set.of(new Tag("a", "b"));
        for (final Class<? extends Tags> cls : List.<Class<? extends Tags>> of(RawTags.class, TypedTags.class)) {
            assertAll(cls.getSimpleName(),
                    () -> assertEquals(expected, com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(item, cls).value, "DynamoDB v2"),
                    () -> assertEquals(expected, com.landawn.abacus.da.aws.dynamodb.DynamoDBExecutor.toEntity(v1Item, cls).value, "DynamoDB v1"),
                    () -> assertEquals(expected, MongoDBBase.toEntity(document, cls).value, "MongoDB"),
                    () -> assertEquals(expected, BigQueryExecutor.toEntity(fields, record, cls).value, "BigQuery"),
                    () -> assertEquals(expected, CassandraExecutor.toEntity(row, cls).value, "Cassandra v4"),
                    () -> assertEquals(expected, com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toEntity(v3Row, cls).value, "Cassandra v3"));
        }
    }

    @Test
    void hbaseRestoresLongElementsFromTheCellsWrittenByAnyPut() {
        final BoundedRoot<List<Long>> original = new BoundedRoot<>();
        original.setId("r1");
        original.setValue(List.of(12L));
        final List<Cell> cells = new ArrayList<>();
        AnyPut.create(original).val().getFamilyCellMap().values().forEach(cells::addAll);

        final BoundedRoot<?> decoded = HBaseExecutor.toEntity(Result.create(cells), BoundedRoot.class);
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

    @SuppressWarnings("deprecation")
    private static UserType userType(final String name, final Object... namesAndTypes) throws ReflectiveOperationException {
        final var fieldConstructor = UserType.Field.class.getDeclaredConstructor(String.class, DataType.class);
        fieldConstructor.setAccessible(true);
        final List<UserType.Field> fields = new ArrayList<>();
        for (int i = 0; i < namesAndTypes.length; i += 2) {
            fields.add(fieldConstructor.newInstance(namesAndTypes[i], namesAndTypes[i + 1]));
        }
        final var typeConstructor = UserType.class.getDeclaredConstructor(String.class, String.class, boolean.class, Collection.class, ProtocolVersion.class,
                CodecRegistry.class);
        typeConstructor.setAccessible(true);
        return typeConstructor.newInstance("ks", name, false, fields, ProtocolVersion.V4, new CodecRegistry());
    }

    @SuppressWarnings("deprecation")
    private static com.datastax.driver.core.Row v3Row(final String column, final UserType type, final UDTValue value) {
        final com.datastax.driver.core.Row row = mock(com.datastax.driver.core.Row.class);
        final com.datastax.driver.core.ColumnDefinitions columns = mock(com.datastax.driver.core.ColumnDefinitions.class);
        when(row.getColumnDefinitions()).thenReturn(columns);
        when(columns.size()).thenReturn(1);
        when(columns.getName(0)).thenReturn(column);
        when(columns.getType(0)).thenReturn(type);
        when(row.getObject(0)).thenReturn(value);
        return row;
    }

    // The raw class still declares the list element type. Reading "12" as String or 12 as Integer loses that bound.
    public static class BoundedRoot<T extends List<Long>> {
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

    public static class RawRootHolder {
        @SuppressWarnings("rawtypes")
        public BoundedRoot raw;
    }

    @SuppressWarnings("rawtypes")
    public static class Child extends BoundedRoot {
        public String label;
    }

    public static class Grandchild extends Child {
    }

    public static class Tag {
        public String text;
        public String name;

        public Tag() {
        }

        Tag(final String text, final String name) {
            this.text = text;
            this.name = name;
        }

        @Override
        public int hashCode() {
            return Objects.hash(text, name);
        }

        @Override
        public boolean equals(final Object obj) {
            return obj instanceof final Tag other && Objects.equals(text, other.text) && Objects.equals(name, other.name);
        }

        @Override
        public String toString() {
            return "Tag(" + text + ", " + name + ")";
        }
    }

    public static class Tags<T extends Set<Tag>> {
        public T value;
    }

    @SuppressWarnings("rawtypes")
    public static class RawTags extends Tags {
    }

    public static class TypedTags extends Tags<Set<Tag>> {
    }

    public enum Flag {
        READY
    }

    private static class ConcreteEnumRow {
        EnumRow<Flag, List<Long>> value;
    }

    public static class EnumRow<E extends Enum<E>, T extends List<Long>> {
        public String name;
        public List<E> flags;
        public T numbers;
    }

    public static class Attributes<V> extends LinkedHashMap<String, V> {
        private static final long serialVersionUID = 1L;
    }

    public static class MapRow<T extends Attributes<Long>> {
        public String name;
        public T attrs;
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

    public static class RawNum<T extends Number> {
        public List<T> nums;
        public T num;
    }

    public static class RawNode<T extends RawNode<T>> {
        public String name;
        public List<T> kids;
    }

    public static class RawHolder {
        @SuppressWarnings("rawtypes")
        public RawNum raw;
        @SuppressWarnings("rawtypes")
        public RawNode node;
    }
}
