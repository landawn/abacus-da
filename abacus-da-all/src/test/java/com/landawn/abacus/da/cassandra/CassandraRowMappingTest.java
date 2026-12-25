/*
 * Copyright (C) 2026 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 */

package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.util.AbstractMap;
import java.util.AbstractQueue;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.Hashtable;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.SequencedCollection;
import java.util.SequencedMap;
import java.util.SequencedSet;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.function.IntFunction;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.cql.AsyncResultSet;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.detach.AttachmentPoint;
import com.datastax.oss.driver.api.core.type.DataType;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.UserDefinedType;
import com.datastax.oss.driver.api.core.type.codec.TypeCodecs;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.internal.core.cql.DefaultColumnDefinition;
import com.datastax.oss.driver.internal.core.cql.DefaultColumnDefinitions;
import com.datastax.oss.driver.internal.core.cql.DefaultRow;
import com.datastax.oss.driver.internal.core.type.DefaultUserDefinedType;
import com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry;
import com.datastax.oss.protocol.internal.ProtocolConstants;
import com.datastax.oss.protocol.internal.response.result.ColumnSpec;
import com.datastax.oss.protocol.internal.response.result.RawType;
import com.landawn.abacus.annotation.AccessFieldByMethod;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.Fixture;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.ImmutableBiMap;
import com.landawn.abacus.util.ImmutableCollection;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.ImmutableMap;
import com.landawn.abacus.util.ImmutableSet;
import com.landawn.abacus.util.ImmutableSortedMap;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.function.Function;
import com.landawn.abacus.util.stream.Stream;

class CassandraRowMappingTest {

    private static final byte[] BYTES = { 1, 2, 3 };
    private static final String BYTES_BASE64 = "AQID";
    private static final String QUERY = "SELECT v FROM t";

    @BeforeAll
    static void initializeExecutorClass() throws ClassNotFoundException {
        Class.forName(CassandraExecutor.class.getName(), true, CassandraExecutor.class.getClassLoader());
    }

    // ---- N.convert row converter registration ----

    @Test
    void nConvertMapsDriverRowAsToListDoes() {
        final Row row = realDriverRow(new String[] { "name", "age" }, new int[] { ProtocolConstants.DataType.VARCHAR, ProtocolConstants.DataType.INT },
                TypeCodecs.TEXT.encode("Ada", ProtocolVersion.DEFAULT), TypeCodecs.INT.encode(36, ProtocolVersion.DEFAULT));
        final Row oneColumn = realDriverRow(new String[] { "age" }, new int[] { ProtocolConstants.DataType.INT },
                TypeCodecs.INT.encode(36, ProtocolVersion.DEFAULT));

        assertAll(() -> assertInstanceOf(DefaultRow.class, row), () -> {
            final Person person = N.convert(row, Person.class);
            assertEquals("Ada", person.getName());
            assertEquals(36, person.getAge());
        }, () -> assertEquals(Map.of("name", "Ada", "age", 36), N.convert(row, Map.class)),
                () -> assertArrayEquals(new Object[] { "Ada", 36 }, N.convert(row, Object[].class)),
                () -> assertArrayEquals(new String[] { "Ada", "36" }, N.convert(row, String[].class)),
                () -> assertEquals(List.of("Ada", 36), N.convert(row, List.class)), () -> assertEquals(36L, N.convert(oneColumn, Long.class)),
                () -> assertEquals(36, (int) N.convert(oneColumn, int.class)), () -> assertEquals("36", N.convert(oneColumn, String.class)), () -> assertTrue(
                        assertThrows(IllegalArgumentException.class, () -> N.convert(row, String.class)).getMessage().contains("Column count must be 1")));
    }

    @Test
    void nConvertToRowSupertypeAndExecutorsRowMappingAreUnaffected() {
        final Row row = realDriverRow(new String[] { "name", "age" }, new int[] { ProtocolConstants.DataType.VARCHAR, ProtocolConstants.DataType.INT },
                TypeCodecs.TEXT.encode("Ada", ProtocolVersion.DEFAULT), TypeCodecs.INT.encode(36, ProtocolVersion.DEFAULT));

        assertAll(() -> assertSame(row, N.convert(row, Object.class)), () -> assertSame(row, N.convert(row, Row.class)),
                () -> assertSame(row, N.convert(row, DefaultRow.class)), () -> {
                    final Person person = CassandraExecutor.toEntity(row, Person.class);
                    assertEquals("Ada", person.getName());
                    assertEquals(36, person.getAge());
                }, () -> assertEquals(Map.of("name", "Ada", "age", 36), CassandraExecutor.toMap(row)));
    }

    @Test
    void rowConverterRegistrationAppliesToSingleColumnDriverRows() {
        final Row row = realDriverRow(new String[] { "name" }, new int[] { ProtocolConstants.DataType.VARCHAR },
                TypeCodecs.TEXT.encode("Ada", ProtocolVersion.DEFAULT));

        assertArrayEquals(new Object[] { "Ada" }, N.convert(row, Object[].class));
    }

    // ---- extractData ----

    @Test
    void extractDataWithAndWithoutTargetClass() {
        final Row r = row(new String[] { "id", "name" }, 1L, "Ada");
        final ResultSet rs = result(r);

        final Dataset dataset1 = CassandraExecutor.extractData(rs);
        assertNotNull(dataset1);
        assertEquals(List.of(1L), dataset1.getColumn("id"));
        assertEquals(List.of("Ada"), dataset1.getColumn("name"));

        final Dataset dataset2 = CassandraExecutor.extractData(rs, TestEntity.class);
        assertNotNull(dataset2);
        assertEquals(List.of(1L), dataset2.getColumn("id"));
        assertEquals(List.of("Ada"), dataset2.getColumn("name"));
    }

    @Test
    void extractDataWithNonBeanTargetClassKeepsScalarValuesRaw() {
        final ResultSet rs = result(row(new String[] { "title" }, "abc"));
        final Dataset ds = CassandraExecutor.extractData(rs, String.class);

        assertEquals(1, ds.size());
        assertEquals("abc", ds.get("title"));
    }

    @Test
    void extractDataUsesColumnToPropertyMappingForTypeConversion() {
        final ResultSet rs = result(row(new String[] { "order_count" }, 7L));
        final Dataset dataset = CassandraExecutor.extractData(rs, TestEntity.class);

        assertEquals(Integer.valueOf(7), dataset.getColumn("order_count").get(0));
    }

    @Test
    void snakeCaseAndColumnAnnotatedNamesResolveThroughColumnToPropertyNameMap() {
        final ResultSet rs = result(row(new String[] { "uname", "ghost_col" }, "Ada", "x"));
        final Dataset dataset = CassandraExecutor.extractData(rs, UnamePerson.class);
        assertEquals("Ada", dataset.getColumn("uname").get(0));

        final UnamePerson person = CassandraExecutor.toEntity(row(new String[] { "uname", "ghost_col" }, "Grace", "y"), UnamePerson.class);
        assertEquals("Grace", person.getUserName());
    }

    @Test
    void extractDataRowLoopConvertsNestedRowsNullsAndBlobs() {
        final Row nested = row(new String[] { "name" }, "Ada");
        final ResultSet rs = result(typedRow(new String[] { "inner", "blobOpt", "blobBytes", "extra" },
                new DataType[] { DataTypes.TEXT, DataTypes.BLOB, DataTypes.BLOB, DataTypes.TEXT }, nested, ByteBuffer.wrap(BYTES), ByteBuffer.wrap(BYTES),
                null));
        final Dataset dataset = CassandraExecutor.extractData(rs, DatasetBean.class);

        assertAll(() -> assertEquals("Ada", ((Child) dataset.getColumn("inner").get(0)).getName()),
                () -> assertEquals(Optional.of(BYTES_BASE64), dataset.getColumn("blobOpt").get(0)),
                () -> assertArrayEquals(BYTES, (byte[]) dataset.getColumn("blobBytes").get(0)), () -> assertNull(dataset.getColumn("extra").get(0)));

        final Dataset mapDataset = CassandraExecutor.extractData(result(row(new String[] { "nested", "plain" }, nested, "x")), Map.class);
        assertEquals(Map.of("name", "Ada"), mapDataset.getColumn("nested").get(0));
    }

    @Test
    void wrapperPropTypeOfGenericSuperclassResolvesDeclaredElementType() {
        final ResultSet rs = result(typedRow(new String[] { "v" }, new DataType[] { DataTypes.BLOB }, ByteBuffer.wrap(BYTES)));
        final Dataset dataset = CassandraExecutor.extractData(rs, DerivedWrapperBean.class);

        assertEquals(Optional.of(BYTES_BASE64), dataset.getColumn("v").get(0));
    }

    @Test
    void dataExtractionConvertsNestedRowsAndAllowsEmptySchema() {
        final Row outer = row(new String[] { "nested", "empty" }, row(new String[] { "value" }, "Ada"), null);
        final Dataset untyped = CassandraExecutor.extractData(result(outer));
        assertArrayEquals(new Object[] { "Ada" }, (Object[]) untyped.getColumn("nested").get(0));
        assertNull(untyped.getColumn("empty").get(0));

        final Dataset mapped = CassandraExecutor.extractData(result(outer), Map.class);
        assertEquals(Map.of("value", "Ada"), mapped.getColumn("nested").get(0));
        assertEquals(0, CassandraExecutor.extractData(result(row(new String[0]))).columnCount());
    }

    @Test
    void untypedNestedRowsKeepArrayShapeAndNullColumns() {
        final Row child = row(new String[] { "id", "name" }, 11L, null);
        final Row outer = row(new String[] { "child" }, child);

        final Object value = CassandraExecutor.extractData(result(outer), null).getColumn("child").getFirst();
        assertArrayEquals(new Object[] { 11L, null }, assertInstanceOf(Object[].class, value));
    }

    @Test
    void extractDataTreatsEntityAnnotatedMapAsMapTarget() {
        final Row ada = row(new String[] { "value" }, "Ada");
        final Row grace = row(new String[] { "value" }, "Grace");
        final String[] names = { "nested", "empty", "name" };

        assertAll(() -> {
            final Dataset dataset = CassandraExecutor.extractData(result(row(names, ada, grace, "x")), EntityMap.class);
            assertEquals(Map.of("value", "Ada"), dataset.getColumn("nested").get(0));
            assertEquals(Map.of("value", "Grace"), dataset.getColumn("empty").get(0));
            assertEquals("x", dataset.getColumn("name").get(0));
        }, () -> assertEquals(Map.of("value", "Ada"),
                CassandraExecutor.extractData(result(row(names, ada, grace, "x")), LinkedHashMap.class).getColumn("nested").get(0)),
                () -> assertEquals(Map.of("value", "Grace"),
                        CassandraExecutor.toList(result(row(names, ada, grace, "x")), EntityMap.class).get(0).get("empty")));
    }

    @Test
    void laterPageReusesColumnOrderForEveryRow() {
        final Row first = row(new String[] { "id", "name" }, 1, "Ada");
        final Row second = row(new String[] { "name", "id" }, "Grace", 2);
        final Row third = row(new String[] { "name", "id" }, "Linus", 3);
        final ColumnDefinitions pageMetadata = second.getColumnDefinitions();
        when(third.getColumnDefinitions()).thenReturn(pageMetadata);
        final Dataset data = CassandraExecutor.extractData(result(first, second, third));
        assertEquals(List.of(1, 2, 3), data.getColumn("id"));
        assertEquals(List.of("Ada", "Grace", "Linus"), data.getColumn("name"));
    }

    @Test
    void extractDataReadsRowWithOtherDefinitionsByName() {
        final ColumnDefinitions first = defs("id", "name");
        final Row same = rowForDefs(defs("id", "name"), 1, "a");
        final Row reordered = rowForDefs(defs("name", "id"), "b", 2);
        final Row narrower = rowForDefs(defs("id"), 3);
        final Row wider = rowForDefs(defs("extra", "id", "name"), "x", 4, "d");
        final Row withoutDefs = mock(Row.class);
        when(withoutDefs.getColumnDefinitions()).thenReturn(null);
        when(withoutDefs.getObject(0)).thenReturn(5);
        when(withoutDefs.getObject(1)).thenReturn("e");

        final Dataset raw = CassandraExecutor.extractData(resultForDefs(first, same, reordered, narrower, wider, withoutDefs), null);
        assertEquals(List.of("id", "name"), raw.columnNames());
        assertEquals(Arrays.asList(1, 2, 3, 4, 5), raw.getColumn("id"));
        assertEquals(Arrays.asList("a", "b", null, "d", "e"), raw.getColumn("name"));

        final Dataset beans = CassandraExecutor.extractData(resultForDefs(first, same, reordered, narrower, wider, withoutDefs), IdNameBean.class);
        assertEquals(Arrays.asList(1, 2, 3, 4, 5), beans.getColumn("id"));
        assertEquals(Arrays.asList("a", "b", null, "d", "e"), beans.getColumn("name"));
    }

    @Test
    void extractedDatasetIsMutableAndOwnsItsColumns() {
        final Row first = row(new String[] { "id", "name" }, 1L, "Ada");
        final Row second = row(new String[] { "id", "name" }, 2L, "Grace");
        final Dataset dataset = CassandraExecutor.extractData(result(first, second));
        final Dataset other = CassandraExecutor.extractData(result(first, second));

        when(first.getObject(1)).thenReturn("changed after extraction");

        assertAll(() -> assertFalse(dataset.isFrozen()), () -> assertEquals(List.of("Ada", "Grace"), dataset.getColumn("name")),
                () -> assertNotSame(dataset.getColumn("id"), other.getColumn("id")));

        dataset.addRow(new Object[] { 3L, "Linus" });
        dataset.set(0, 1, "Ada L.");
        dataset.removeRow(1);
        dataset.addColumn("upper", "name", (final String name) -> name.toUpperCase(Locale.ROOT));

        assertAll(() -> assertEquals(2, dataset.size()), () -> assertEquals(List.of(1L, 3L), dataset.getColumn("id")),
                () -> assertEquals(List.of("Ada L.", "Linus"), dataset.getColumn("name")),
                () -> assertEquals(List.of("ADA L.", "LINUS"), dataset.getColumn("upper")), () -> assertEquals(2, other.size()),
                () -> assertEquals(List.of(1L, 2L), other.getColumn("id")), () -> assertEquals(List.of("Ada", "Grace"), other.getColumn("name")),
                () -> assertEquals(List.of("id", "name"), other.columnNames()));
    }

    @Test
    void excessivePageSizeIsOnlyAnAllocationHint() {
        final Row r = row(new String[] { "name" }, "kept");
        final ResultSet rs = result(r);
        when(rs.getAvailableWithoutFetching()).thenReturn(Integer.MAX_VALUE);

        assertEquals("kept", CassandraExecutor.extractData(rs, Child.class).getColumn("name").getFirst());
        assertEquals("kept", CassandraExecutor.toList(rs, Child.class).getFirst().getName());
    }

    @Test
    void sameColumnsNullDefinitionsColumnIndexesAndRowClassTargetsCoverEdgeBranches() {
        // Second row with null ColumnDefinitions hits SameColumns.test(null) (L2588)
        final Row first = row(new String[] { "name" }, "Ada");
        final Row nullDefsRow = mock(Row.class);
        when(nullDefsRow.getColumnDefinitions()).thenReturn(null);
        final ColumnDefinitions secondDiffName = defs("other");
        final Row diffNameRow = rowForDefs(secondDiffName, "Ignored");
        final ColumnDefinitions secondDiffType = DefaultColumnDefinitions
                .valueOf(List.of(new DefaultColumnDefinition(
                        new com.datastax.oss.protocol.internal.response.result.ColumnSpec("ks", "t", "name", 0,
                                com.datastax.oss.protocol.internal.response.result.RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT)),
                        AttachmentPoint.NONE)));
        final Row diffTypeRow = rowForDefs(secondDiffType, 7);

        final List<Child> listDiff = CassandraExecutor.toList(result(first, diffNameRow, diffTypeRow), Child.class);
        assertEquals(3, listDiff.size());
        assertEquals("Ada", listDiff.get(0).getName());

        // Trigger SameColumns.test(null) (L2588) AFTER lastEquivalent is set to a non-null equivalent ColumnDefinitions
        final ColumnDefinitions firstDefs = first.getColumnDefinitions();
        final Row equivRow = row(new String[] { "name" }, "Grace");
        final ResultSet rsWithNullDefs = mock(ResultSet.class);
        when(rsWithNullDefs.getColumnDefinitions()).thenReturn(firstDefs);
        when(rsWithNullDefs.iterator()).thenReturn(List.of(first, equivRow, nullDefsRow).iterator());
        assertThrows(NullPointerException.class, () -> CassandraExecutor.toList(rsWithNullDefs, Child.class));

        // SameColumns with a null ColumnDefinition entry (L2601)
        final ColumnDefinitions colsWithNullDef = mock(ColumnDefinitions.class);
        when(colsWithNullDef.size()).thenReturn(1);
        when(colsWithNullDef.get(0)).thenReturn(null);
        final Row rowWithNullColDef = mock(Row.class);
        when(rowWithNullColDef.getColumnDefinitions()).thenReturn(colsWithNullDef);
        final ResultSet rsNullColDef = mock(ResultSet.class);
        when(rsNullColDef.getColumnDefinitions()).thenReturn(firstDefs);
        when(rsNullColDef.iterator()).thenReturn(List.of(first, rowWithNullColDef).iterator());
        assertThrows(NullPointerException.class, () -> CassandraExecutor.toList(rsNullColDef, Child.class));

        // extractData columnIndexes with null ColumnDefinition / null ColumnDefinition.getName() (L914)
        final ColumnDefinitions expectedNullName = mock(ColumnDefinitions.class);
        final ColumnDefinition unnamedCol = mock(ColumnDefinition.class);
        when(unnamedCol.getName()).thenReturn(null);
        when(expectedNullName.size()).thenReturn(2);
        when(expectedNullName.get(0)).thenReturn(null);
        when(expectedNullName.get(1)).thenReturn(unnamedCol);
        final Row secondRowForIndexes = row(new String[] { "a", "b" }, "x", "y");
        final ResultSet rsExtract = mock(ResultSet.class);
        when(rsExtract.getColumnDefinitions()).thenReturn(firstDefs);
        when(rsExtract.iterator()).thenReturn(List.of(first, secondRowForIndexes).iterator());
        assertEquals(2, CassandraExecutor.extractData(rsExtract).size());

        // Nested Row with Row.class / Object.class / null rowClass in extractData and toList (L437, L879, L1156, L2617, L5075)
        final Row inner = row(new String[] { "name" }, "Inner");
        final Row outer = row(new String[] { "rawRow", "child" }, inner, inner);
        assertSame(outer, CassandraExecutor.toList(result(outer), Row.class).getFirst());
        assertSame(outer, CassandraExecutor.toList(result(outer), Object.class).getFirst());
        final RowHolderBean holder = CassandraExecutor.toEntity(outer, RowHolderBean.class);
        assertSame(inner, holder.getRawRow());
        assertEquals("Inner", holder.getChild().getName());
        final Dataset extracted = CassandraExecutor.extractData(result(outer), RowHolderBean.class);
        assertSame(inner, extracted.getColumn("rawRow").getFirst());
        assertEquals("Inner", ((Child) extracted.getColumn("child").getFirst()).getName());
        assertArrayEquals(new Object[] { "Inner" }, (Object[]) CassandraExecutor.extractData(result(outer), Row.class).getColumn("rawRow").getFirst());
    }

    public static class RowHolderBean {
        private Row rawRow;
        private Child child;

        public Row getRawRow() {
            return rawRow;
        }

        public void setRawRow(final Row rawRow) {
            this.rawRow = rawRow;
        }

        public Child getChild() {
            return child;
        }

        public void setChild(final Child child) {
            this.child = child;
        }
    }

    // ---- toEntity ----

    @Test
    void toEntityPopulatesBean() {
        final TestEntity entity = CassandraExecutor.toEntity(row(new String[] { "id", "name" }, 1L, "test"), TestEntity.class);
        assertNotNull(entity);
        assertEquals(1L, entity.getId());
        assertEquals("test", entity.getName());
    }

    @Test
    void toEntityRejectsEveryMapType() {
        final Row first = row(new String[] { "name" }, "Ada");
        final Row second = row(new String[] { "name" }, "Ada");

        assertAll(() -> {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(first, EntityMap.class));
            assertTrue(e.getMessage().contains("Not a bean class"), e.getMessage());
            assertTrue(e.getMessage().contains("toMap"), e.getMessage());
        }, () -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(first, LinkedHashMap.class)),
                () -> assertEquals("Ada", CassandraExecutor.toList(result(second), EntityMap.class).get(0).get("name")));
    }

    @Test
    void nestedBeansUseDeclaredPropertyTypesAndIgnoreUnknownColumns() {
        final Row row = row(new String[] { "child", "values", "mapping", "array", "number", "unknown" }, row(new String[] { "name" }, "Ada"),
                row(new String[] { "a", "b" }, 1L, 2L), row(new String[] { "name" }, "Grace"), row(new String[] { "a", "b" }, "x", "y"),
                row(new String[] { "value" }, "42"), "ignored");
        final Nested value = CassandraExecutor.toEntity(row, Nested.class);
        assertEquals("Ada", value.getChild().getName());
        assertEquals(List.of(1L, 2L), value.getValues());
        assertEquals(Map.of("name", "Grace"), value.getMapping());
        assertArrayEquals(new Object[] { "x", "y" }, value.getArray());
        assertEquals(42, value.getNumber());
        assertEquals("Ada", CassandraExecutor.toList(result(row), Nested.class).getFirst().getChild().getName());
        assertEquals("Ada", ((Child) CassandraExecutor.extractData(result(row), Nested.class).getColumn("child").get(0)).getName());
    }

    @Test
    void primitivePropertiesKeepBoxedValuesAndConvertOtherTypes() {
        final String[] names = { "count", "ratio", "active" };
        final ResultSet rows = result(row(names, 7L, 1.5, true), row(names, 5, 2, "true"), row(names, "9", "0.5", 0), row(names, null, null, null));
        final Dataset data = CassandraExecutor.extractData(rows, Primitives.class);
        assertEquals(Arrays.asList(7L, 5L, 9L, null), data.getColumn("count"));
        assertEquals(Arrays.asList(1.5, 2.0, 0.5, null), data.getColumn("ratio"));
        assertEquals(Arrays.asList(true, true, false, null), data.getColumn("active"));

        final List<Primitives> beans = CassandraExecutor.toList(rows, Primitives.class);
        assertEquals(List.of(7L, 5L, 9L, 0L), beans.stream().map(Primitives::getCount).toList());
        assertEquals(List.of(1.5, 2.0, 0.5, 0.0), beans.stream().map(Primitives::getRatio).toList());
        assertEquals(List.of(true, true, false, false), beans.stream().map(Primitives::isActive).toList());
    }

    @Test
    void readOnlyPropertyInheritedFromEntitySuperclassIsSkippedOnRead() {
        final Row r = row(new String[] { "name", "display" }, "n1", "ignored");
        final ReadOnlyChild entity = CassandraExecutor.toEntity(r, ReadOnlyChild.class);
        assertEquals("n1", entity.getName());
        assertEquals("computed", entity.getDisplay());
        verify(r, never()).getObject(1);

        final UserDefinedType userType = new DefaultUserDefinedType(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("ro_type"), false,
                List.of(CqlIdentifier.fromInternal("name"), CqlIdentifier.fromInternal("display")), List.of(DataTypes.TEXT, DataTypes.TEXT));
        final CassandraExecutor.UDTCodec<ReadOnlyChild> beanCodec = CassandraExecutor.UDTCodec.create(userType, ReadOnlyChild.class);
        final ReadOnlyChild source = new ReadOnlyChild();
        source.setName("n2");

        final ReadOnlyChild decoded = beanCodec.decode(beanCodec.encode(source, ProtocolVersion.V4), ProtocolVersion.V4);
        assertEquals("n2", decoded.getName());
    }

    @Test
    void fieldBackedReadOnlyPropertyIsSkippedOnRead() {
        final UserDefinedType userType = new DefaultUserDefinedType(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("accessor_type"), false,
                List.of(CqlIdentifier.fromInternal("id"), CqlIdentifier.fromInternal("total")), List.of(DataTypes.TEXT, DataTypes.TEXT));
        final CassandraExecutor.UDTCodec<AccessorEntity> codec = CassandraExecutor.UDTCodec.create(userType, AccessorEntity.class);
        final AccessorEntity source = new AccessorEntity();
        source.setId("u1");

        assertAll(() -> {
            final AccessorEntity entity = CassandraExecutor.toEntity(row(new String[] { "id", "total" }, "a", "stored"), AccessorEntity.class);
            assertEquals("a", entity.getId());
            assertEquals("computed", entity.getTotal());
        }, () -> {
            final List<AccessorEntity> list = CassandraExecutor.toList(result(row(new String[] { "id", "total" }, "b", "stored")), AccessorEntity.class);
            assertEquals("b", list.getFirst().getId());
            assertEquals("computed", list.getFirst().getTotal());
        }, () -> {
            final AccessorEntity decoded = codec.decode(codec.encode(source, ProtocolVersion.V4), ProtocolVersion.V4);
            assertEquals("u1", decoded.getId());
            assertEquals("computed", decoded.getTotal());
        }, () -> {
            final AccessorEntity entity = CassandraExecutor.toEntity(row(new String[] { "other", "id" }, "stored", "c"), AccessorEntity.class);
            assertEquals("c", entity.getId());
            assertEquals("other", entity.getOther());
        }, () -> {
            final List<AccessorEntity> list = CassandraExecutor.toList(result(row(new String[] { "other", "id" }, "stored", "d")), AccessorEntity.class);
            assertEquals("d", list.getFirst().getId());
            assertEquals("other", list.getFirst().getOther());
        });
    }

    @Test
    void readOnlyNestedLeafColumnKeepsItsValueWithoutFailingRow() {
        final Row r = row(new String[] { "inner.name", "inner.computed" }, "Ada", "computed-value");
        final ReadOnlyHolder holder = CassandraExecutor.toEntity(r, ReadOnlyHolder.class);

        assertAll(() -> assertEquals("Ada", holder.getInner().getName()), () -> assertEquals("computed-value", holder.getInner().getComputed()));
    }

    @Test
    void computedRecordGettersNeverDecodeUnassignableColumns() {
        final ColumnDefinitions columns = defs("street", "zip", "district.name");
        final Row row = rowForDefs(columns, "Oak");
        when(row.getObject(1)).thenThrow(new IllegalStateException("computed property"));
        when(row.getObject(2)).thenThrow(new IllegalStateException("computed intermediate"));

        final AddressProjection expected = new AddressProjection("Oak");
        assertEquals(expected, CassandraExecutor.toEntity(row, AddressProjection.class));
        assertEquals(expected, CassandraExecutor.toList(resultForDefs(columns, row), AddressProjection.class).getFirst());

        final com.datastax.oss.driver.api.core.data.UdtValue value = mock(com.datastax.oss.driver.api.core.data.UdtValue.class);
        when(value.getObject(0)).thenReturn("Oak");
        when(value.getObject(1)).thenThrow(new IllegalStateException("computed field"));
        assertEquals(expected, CassandraExecutor.UDTCodec.create(CassandraBindingTestSupport.ADDR, AddressProjection.class).deserialize(value));
    }

    @Test
    void ignoredColumnsNeverInvokeTheirCodecs() {
        final ColumnDefinitions columns = defs("name", "other", "other.value");
        final Row row = rowForDefs(columns, "kept");
        when(row.getObject(1)).thenThrow(new IllegalStateException("unmapped"));
        when(row.getObject(2)).thenThrow(new IllegalStateException("unmapped path"));

        assertEquals("kept", CassandraExecutor.toEntity(row, Child.class).getName());
        assertEquals("kept", CassandraExecutor.toList(resultForDefs(columns, row), Child.class).getFirst().getName());
    }

    @Test
    void toEntityCopiesEarlierElementsWhenLaterOneConvertsAndReadsNestedRow() {
        final List<Object> labels = List.of("keep", 2);
        final Map<String, Object> attributes = new LinkedHashMap<>();
        attributes.put("a", "keep");
        attributes.put("b", 2);
        final List<String> payload = List.of("same");
        final List<String> notes = new ArrayList<>();
        notes.add(null);
        final Row inner = row(new String[] { "value" }, "Ada");
        final Row nested = row(new String[] { "child" }, inner);
        final Row source = row(new String[] { "labels", "attributes", "payload", "notes", "nested" }, labels, attributes, payload, notes, nested);

        final ContainerCopyBean entity = CassandraExecutor.toEntity(source, ContainerCopyBean.class);

        assertEquals(List.of("keep", "2"), entity.getLabels());
        assertEquals(Map.of("a", "keep", "b", "2"), entity.getAttributes());
        assertSame(payload, entity.getPayload());
        assertSame(notes, entity.getNotes());
        assertEquals(List.of(List.of("Ada")), entity.getNested());
    }

    @Test
    void caseFoldedColumnFillsAnnotatedProperty() {
        final SharpFoldAlias entity = CassandraExecutor.toEntity(row(new String[] { "STRASSE" }, "Ada"), SharpFoldAlias.class);

        assertEquals("Ada", entity.getCode());
        assertNull(entity.getStraße());
    }

    // ---- toList & row mappers ----

    @Test
    void toListMapsRowsEntitiesAndObjectPassThrough() {
        final Row r = row(new String[] { "id" }, 1L);
        final ResultSet rs = result(r);

        assertEquals(1, CassandraExecutor.toList(rs, Row.class).size());
        assertEquals(1, CassandraExecutor.toList(rs, TestEntity.class).size());

        final ResultSet passthrough = mock(ResultSet.class);
        when(passthrough.iterator()).thenReturn(List.of(r).iterator());
        final List<Object> objects = CassandraExecutor.toList(passthrough, Object.class);
        assertEquals(1, objects.size());
        assertSame(r, objects.get(0));
    }

    @Test
    void widerRowTargetKeepsRowsWithoutExposingDriversTypedList() {
        final ResultSet rs = mock(ResultSet.class);
        final Row r = mock(Row.class);
        final List<Row> rows = new ArrayList<>(List.of(r));
        when(rs.all()).thenReturn(rows);
        when(rs.iterator()).thenAnswer(invocation -> rows.iterator());

        final List<Object> result = CassandraExecutor.toList(rs, Object.class);
        assertSame(r, result.getFirst());
        result.set(0, "a caller may write any object");
        assertEquals(List.of(r), rows);
        verify(rs, never()).all();
        verify(rs, never()).getColumnDefinitions();
    }

    @Test
    void rawRowTargetReturnsDriverAllListEvenWhenEmpty() {
        final ResultSet empty = mock(ResultSet.class);
        when(empty.getColumnDefinitions()).thenReturn(mock(ColumnDefinitions.class));
        when(empty.all()).thenReturn(Collections.emptyList());
        when(empty.iterator()).thenAnswer(invocation -> Collections.emptyIterator());

        final Row r = row(new String[] { "a" }, "x");
        final List<Row> all = new ArrayList<>(List.of(r));
        final ResultSet nonEmpty = result(r);
        when(nonEmpty.all()).thenReturn(all);

        assertAll(() -> assertSame(Collections.emptyList(), CassandraExecutor.toList(empty, Row.class)),
                () -> assertSame(all, CassandraExecutor.toList(nonEmpty, Row.class)), () -> {
                    final List<Map> maps = CassandraExecutor.toList(empty, Map.class);
                    maps.add(Map.of());
                    assertEquals(1, maps.size());
                });
    }

    @Test
    void rawRowTargetShortCircuitsOnMultiColumnRowsSyncAndAsync() throws Exception {
        final String[] colNames = { "id", "name" };
        final DataType[] colTypes = { DataTypes.INT, DataTypes.TEXT };

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "id" }, DataTypes.INT)) {
            when(fixture.executor.session().execute(any(Statement.class))).thenAnswer(inv -> result(typedRow(colNames, colTypes, 1, "Ada")));

            final Row onlyOne = fixture.executor.findFirst(Row.class, "SELECT id, name FROM users WHERE id = ?", 1).orElseThrow();
            assertEquals(1, onlyOne.getObject(0));
            assertEquals("Ada", onlyOne.getObject(1));

            try (Stream<Row> rowStream = fixture.executor.stream(Row.class, "SELECT id, name FROM users WHERE id = ?", 1)) {
                final List<Row> streamed = rowStream.toList();
                assertEquals(1, streamed.size());
                assertEquals("Ada", streamed.get(0).getObject(1));
            }

            final List<Row> listed = CassandraExecutor.toList(result(typedRow(colNames, colTypes, 2, "Grace")), Row.class);
            assertEquals(1, listed.size());
            assertEquals(2, listed.get(0).getObject(0));

            final AsyncResultSet asyncRs = mock(AsyncResultSet.class);
            final Row asyncRow = typedRow(colNames, colTypes, 3, "Linus");
            when(asyncRs.currentPage()).thenReturn(List.of(asyncRow));
            when(fixture.executor.session().executeAsync(any(Statement.class))).thenReturn(CompletableFuture.completedFuture(asyncRs));

            final Row foundAsync = fixture.executor.async().findFirst(Row.class, "SELECT id, name FROM users WHERE id = ?", 3).get().orElseThrow();
            assertSame(asyncRow, foundAsync);
        }
    }

    @Test
    void objectRowClassMapsSingleColumnRowToTheRowOnEveryPath() {
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[0])) {
            when(fixture.executor.session().execute(any(Statement.class))).thenAnswer(inv -> result(row(new String[] { "name" }, "Ada")));

            final Object first = fixture.executor.findFirst(Object.class, "SELECT name FROM users").orElseThrow();
            assertInstanceOf(Row.class, first);
            assertEquals("Ada", ((Row) first).getObject(0));

            try (Stream<Object> stream = fixture.executor.stream(Object.class, "SELECT name FROM users")) {
                assertInstanceOf(Row.class, stream.first().orElseThrow());
            }

            assertInstanceOf(Row.class, fixture.executor.list(Object.class, "SELECT name FROM users").get(0));
        }
    }

    @Test
    void rawRowMapperReturnsDriverRowWithoutReadingAnyColumns() throws Exception {
        final Method factory = CassandraExecutor.class.getDeclaredMethod("createRowMapper", Class.class, ColumnDefinitions.class);
        factory.setAccessible(true);
        final Row r = mock(Row.class);
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);

        for (final Class<?> target : List.of(Row.class, Object.class)) {
            @SuppressWarnings("unchecked")
            final Function<Row, ?> mapper = (Function<Row, ?>) factory.invoke(null, target, columns);
            assertSame(r, mapper.apply(r));
        }
        verifyNoInteractions(r, columns);
    }

    @Test
    void precomputedBeanRowMapperMapsRowWithOtherColumnDefinitionsByName() {
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "id" }, DataTypes.INT)) {
            final Function<Row, IdNameBean> mapper = fixture.executor.createRowMapper(IdNameBean.class);
            final Row first = typedRow(new String[] { "id", "name" }, new DataType[] { DataTypes.INT, DataTypes.TEXT }, 1, "Ada");
            final Row second = typedRow(new String[] { "name", "id" }, new DataType[] { DataTypes.TEXT, DataTypes.INT }, "Grace", 2);

            final IdNameBean firstBean = mapper.apply(first);
            assertEquals(1, firstBean.getId());
            assertEquals("Ada", firstBean.getName());

            final IdNameBean secondBean = mapper.apply(second);
            assertEquals(2, secondBean.getId());
            assertEquals("Grace", secondBean.getName());
        }
    }

    @Test
    void biFunctionRowMapperGetsEachRowsOwnDefinitions() {
        final Row first = rowForDefs(defs("id", "name"), 1, "a");
        final Row second = rowForDefs(defs("name", "id"), "b", 2);
        when(first.getString(1)).thenReturn("a");
        when(second.getString(0)).thenReturn("b");

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[0])) {
            final Function<Row, String> mapper = fixture.executor.createRowMapper((definitions, row) -> row.getString(definitions.firstIndexOf("name")));

            assertEquals("a", mapper.apply(first));
            assertEquals("b", mapper.apply(second));
            assertSame(second.getColumnDefinitions(), fixture.executor.createRowMapper((definitions, row) -> definitions).apply(second));
        }
    }

    @Test
    @SuppressWarnings("rawtypes")
    void rowMappersReadRowWithOtherColumnDefinitionsByItsOwnColumns() {
        final ColumnDefinitions idName = defs("id", "name");
        final Row first = rowForDefs(idName, 1, "Ada");
        final Row reordered = rowForDefs(defs("name", "id"), "Grace", 2);
        final Row narrower = rowForDefs(defs("id"), 3);

        final ResultSet rs = resultForDefs(idName, first, reordered, narrower);

        final List<Map> maps = CassandraExecutor.toList(rs, Map.class);
        assertEquals(List.of(Map.of("id", 1, "name", "Ada"), Map.of("id", 2, "name", "Grace"), Map.of("id", 3)), maps);

        final List<Object[]> arrays = CassandraExecutor.toList(rs, Object[].class);
        assertEquals(3, arrays.size());
        assertArrayEquals(new Object[] { 1, "Ada" }, arrays.get(0));
        assertArrayEquals(new Object[] { "Grace", 2 }, arrays.get(1));
        assertArrayEquals(new Object[] { 3 }, arrays.get(2));

        assertEquals(List.of(List.of(1, "Ada"), List.of("Grace", 2), List.of(3)), CassandraExecutor.toList(rs, List.class));

        final ColumnDefinitions nameOnly = defs("name");
        final Row single = rowForDefs(nameOnly, "Ada");
        final Row otherSingle = rowForDefs(defs("name"), "Grace");
        assertEquals(List.of("Ada", "Grace"), CassandraExecutor.toList(resultForDefs(nameOnly, single, otherSingle), String.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(resultForDefs(nameOnly, single, reordered), String.class));
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    void rowMappersKeepFastPathForPageWithEqualButDistinctColumnDefinitions() {
        final String[] names = { "id", "name" };
        final List<Object> expectedMaps = List.of(Map.of("id", 1, "name", "Ada"), Map.of("id", 2, "name", "Bo"), Map.of("id", 3, "name", "Cy"),
                Map.of("id", 4, "name", "Di"), Map.of("id", 5, "name", "Grace"));

        for (final Class<?> target : List.of(Map.class, Object[].class, List.class, IdNameBean.class)) {
            final ColumnDefinitions page1 = defs(names);
            final ColumnDefinitions page2 = defs(names);
            final List<Row> rowList = new ArrayList<>();

            for (final Object[] values : new Object[][] { { 1, "Ada" }, { 2, "Bo" }, { 3, "Cy" }, { 4, "Di" } }) {
                rowList.add(rowForDefs((Integer) values[0] == 1 ? page1 : page2, values));
            }
            rowList.add(rowForDefs(defs("name", "id"), "Grace", 5));

            final ResultSet rs = resultForDefs(page1, rowList.toArray(new Row[0]));
            clearInvocations(page2);

            final List<?> result = CassandraExecutor.toList(rs, target);

            verify(page2, times(2)).get(anyInt());
            verify(page2, times(1)).size();
            assertEquals(5, result.size(), target.getSimpleName());

            for (int i = 0; i < 5; i++) {
                final Map<?, ?> expected = (Map<?, ?>) expectedMaps.get(i);
                final Object actual = result.get(i);

                if (target == IdNameBean.class) {
                    assertEquals(expected.get("id"), ((IdNameBean) actual).getId(), target.getSimpleName() + " " + i);
                    assertEquals(expected.get("name"), ((IdNameBean) actual).getName(), target.getSimpleName() + " " + i);
                } else if (target == Map.class) {
                    assertEquals(expected, actual, target.getSimpleName() + " " + i);
                } else {
                    final List<Object> values = target == List.class ? (List<Object>) actual : Arrays.asList((Object[]) actual);
                    final List<Object> expectedValues = i == 4 ? List.of("Grace", 5) : List.of(expected.get("id"), expected.get("name"));
                    assertEquals(expectedValues, values, target.getSimpleName() + " " + i);
                }
            }
        }
    }

    @Test
    void scalarMappingConvertsValuesAndRejectsMultipleColumns() {
        assertEquals(Arrays.asList(null, "7", "8"), CassandraExecutor.toList(
                result(row(new String[] { "value" }, (Object) null), row(new String[] { "value" }, 7L), row(new String[] { "value" }, 8L)), String.class));
        assertEquals(List.of(7L, 8L), CassandraExecutor.toList(result(row(new String[] { "value" }, 7L), row(new String[] { "value" }, 8L)), Long.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(result(row(new String[] { "a", "b" }, 1L, 2L)), Long.class));
        assertArrayEquals(new String[] { "7", "8" }, CassandraExecutor.toList(result(row(new String[] { "a", "b" }, 7L, 8L)), String[].class).getFirst());
    }

    @Test
    void scalarMappingChecksEachDecodedValueRatherThanCachingFirstRuntimeType() {
        assertEquals(Arrays.asList("7", "8", null, "9"), CassandraExecutor.toList(result(row(new String[] { "value" }, "7"), row(new String[] { "value" }, 8L),
                row(new String[] { "value" }, (Object) null), row(new String[] { "value" }, "9")), String.class));
    }

    @Test
    void primitiveRowsUseBoxedValuesAndNullDefaultsAcrossMetadataChanges() {
        final Row first = row(new String[] { "count" }, 7);
        final Row otherPage = row(new String[] { "renamed" }, 9);
        final Row missing = row(new String[] { "renamed" }, (Object) null);

        assertEquals(List.of(7, 9, 0), CassandraExecutor.toList(result(first, otherPage, missing), int.class));
        assertEquals(Arrays.asList(7, 9, null), CassandraExecutor.toList(result(first, otherPage, missing), Integer.class));
    }

    @Test
    void typedArrayRowTargetConvertsColumnValuesToComponentType() {
        final Row r = row(new String[] { "a", "b" }, 1, null);
        final ResultSet rs = result(r);

        final List<String[]> strings = CassandraExecutor.toList(rs, String[].class);
        assertEquals(1, strings.size());
        assertEquals(Arrays.asList("1", null), Arrays.asList(strings.get(0)));

        final List<Object[]> objects = CassandraExecutor.toList(rs, Object[].class);
        assertEquals(Arrays.asList(1, null), Arrays.asList(objects.get(0)));

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[0])) {
            final Long[] longs = fixture.executor.fetchOnlyOne(Long[].class, result(r));
            assertEquals(Arrays.asList(1L, null), Arrays.asList(longs));
        }
    }

    @Test
    void nestedRowsKeepRequestedMapListAndArrayShapes() {
        final Row nested = row(new String[] { "value" }, "Ada");
        final Row outer = row(new String[] { "id", "nested" }, 7L, nested);
        assertEquals(Map.of("id", 7L, "nested", Map.of("value", "Ada")), CassandraExecutor.toMap(outer));
        final Map<String, Object> ordered = CassandraExecutor.toMap(outer, LinkedHashMap::new);
        assertEquals(List.of("id", "nested"), new ArrayList<>(ordered.keySet()));
        assertEquals(LinkedHashMap.class, ordered.get("nested").getClass());
        assertEquals(List.of(List.of(7L, List.of("Ada"))), CassandraExecutor.toList(result(outer), List.class));
        assertEquals(List.of(Map.of("id", 7L, "nested", Map.of("value", "Ada"))), CassandraExecutor.toList(result(outer), Map.class));
        final Object[] array = CassandraExecutor.toList(result(outer), Object[].class).getFirst();
        assertEquals(7L, array[0]);
        assertArrayEquals(new Object[] { "Ada" }, (Object[]) array[1]);
        assertEquals(List.of(7L, "Ada"), CassandraExecutor.toList(result(row(new String[] { "id", "name" }, 7L, "Ada")), ArrayList.class).getFirst());
    }

    @Test
    void nestedRowsUseTypedArrayComponentTypeInListAndEntityMapping() {
        final Row childRow = row(new String[] { "name" }, "Ada");
        final Row elementRow = row(new String[] { "element" }, childRow);

        final Child[] listed = CassandraExecutor.toList(result(elementRow), Child[].class).get(0);
        assertEquals(1, listed.length);
        assertEquals("Ada", listed[0].getName());

        final ArrayHolder holder = CassandraExecutor.toEntity(row(new String[] { "children" }, elementRow), ArrayHolder.class);
        assertEquals(1, holder.getChildren().length);
        assertEquals("Ada", holder.getChildren()[0].getName());

        assertSame(childRow, CassandraExecutor.toList(result(elementRow), Row[].class).get(0)[0]);
        final Object[] untyped = CassandraExecutor.toList(result(elementRow), Object[].class).get(0);
        assertArrayEquals(new Object[] { "Ada" }, (Object[]) untyped[0]);
    }

    @Test
    void nestedRowInsideCollectionRowBecomesList() {
        final Row nested = row(new String[] { "name" }, "Ada");
        final ResultSet rs = result(row(new String[] { "nested", "plain" }, nested, "x"));

        assertEquals(List.of(Arrays.asList(Arrays.asList("Ada"), "x")), CassandraExecutor.toList(rs, List.class));
    }

    // ---- toMap & map/collection row targets ----

    @Test
    void toMapWithDefaultAndCustomSupplier() {
        final Row r = row(new String[] { "id", "name" }, 1L, "test");

        final Map<String, Object> map1 = CassandraExecutor.toMap(r);
        assertEquals(Map.of("id", 1L, "name", "test"), map1);

        final Map<String, Object> map2 = CassandraExecutor.toMap(r, HashMap::new);
        assertEquals(Map.of("id", 1L, "name", "test"), map2);
    }

    @Test
    void toMapPropagatesColumnDecodingFailure() {
        final Row r = rowForDefs(defs("payload"));
        final IllegalStateException failure = new IllegalStateException("column codec failed");
        when(r.getObject(0)).thenThrow(failure);

        assertSame(failure, assertThrows(IllegalStateException.class, () -> CassandraExecutor.toMap(r)));
        assertSame(failure, assertThrows(IllegalStateException.class, () -> CassandraExecutor.toMap(r, HashMap::new)));
    }

    @Test
    void defaultMapQueriesKeepProjectionOrderAndNulls() {
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[0])) {
            final Row source = row(new String[] { "z", "a" }, 3, null);
            when(fixture.executor.session().execute(any(Statement.class))).thenAnswer(invocation -> {
                final ResultSet rs = result(source);
                when(rs.one()).thenReturn(source);
                return rs;
            });

            final String query = "SELECT z, a FROM t";
            final Map<String, Object> first = fixture.executor.findFirst(query).orElseThrow();
            final Map<String, Object> listed = fixture.executor.list(query).getFirst();
            for (final Map<String, Object> properties : List.of(first, listed)) {
                assertEquals(List.of("z", "a"), List.copyOf(properties.keySet()));
                assertEquals(3, properties.get("z"));
                assertNull(properties.get("a"));
            }
        }
    }

    @Test
    void abstractMapFactoryIsDeferredUntilFirstRow() {
        final ColumnDefinitions columns = defs("id");
        assertEquals(List.of(), CassandraExecutor.toList(resultForDefs(columns), AbstractRowMap.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(resultForDefs(columns, rowForDefs(columns, "1")), AbstractRowMap.class));

        final ResultSet rows = resultForDefs(columns, rowForDefs(columns, "1"), rowForDefs(columns, "2"));
        assertEquals(List.of(Map.of("id", "1"), Map.of("id", "2")), CassandraExecutor.toList(rows, LinkedHashMap.class));
    }

    @Test
    void sequencedAndImmutableRowsRetainColumnOrderAndRejectDuplicateInverseKeys() {
        final ColumnDefinitions columns = defs("z", "a", "m");
        final Row r = rowForDefs(columns, "third", "first", "third");
        final Map<?, ?> ordered = CassandraExecutor.toList(resultForDefs(columns, r), SequencedMap.class).getFirst();
        assertEquals(List.of("z", "a", "m"), List.copyOf(ordered.keySet()));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(resultForDefs(columns, r), ImmutableBiMap.class));

        for (final Class<?> rowClass : List.of(SequencedCollection.class, SequencedSet.class, ImmutableCollection.class, CopyOnWriteArrayList.class,
                CopyOnWriteArraySet.class)) {
            final Object result = CassandraExecutor.toList(resultForDefs(columns, r), rowClass).getFirst();
            assertInstanceOf(rowClass, result);
            final Collection<?> values = (Collection<?>) result;
            assertEquals(Set.class.isAssignableFrom(rowClass) ? List.of("third", "first") : List.of("third", "first", "third"), List.copyOf(values));

            if (rowClass == ImmutableCollection.class) {
                assertThrows(UnsupportedOperationException.class, values::clear);
            }
        }
    }

    @Test
    @SuppressWarnings("rawtypes")
    void immutableRowClassesGetRowsOfThatClass() {
        final String[] names = { "name", "age" };
        final List<Executable> checks = new ArrayList<>();

        for (final Class<?> rowClass : new Class<?>[] { ImmutableMap.class, ImmutableSortedMap.class, ImmutableBiMap.class, SequencedMap.class,
                ImmutableList.class, ImmutableSet.class }) {
            checks.add(() -> {
                final List<?> rows = CassandraExecutor.toList(result(row(names, "Ada", "36"), row(names, "Grace", "45")), rowClass);
                assertEquals(2, rows.size(), rowClass.getSimpleName());
                rows.forEach(r -> assertInstanceOf(rowClass, r, rowClass.getSimpleName()));
                assertEquals(Map.class.isAssignableFrom(rowClass) ? Map.of("name", "Ada", "age", "36")
                        : rowClass == ImmutableSet.class ? Set.of("Ada", "36") : List.of("Ada", "36"), rows.get(0), rowClass.getSimpleName());
            });
            checks.add(() -> {
                try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[0])) {
                    when(fixture.executor.session().execute(any(Statement.class)))
                            .thenAnswer(invocation -> result(row(names, "Ada", "36"), row(names, "Grace", "45")));
                    assertInstanceOf(rowClass, fixture.executor.findFirst(rowClass, QUERY).get(), "findFirst " + rowClass.getSimpleName());
                }
            });
        }

        final UserDefinedType textType = v4UdtType("v");
        final CassandraExecutor.UDTCodec<ImmutableList> listCodec = CassandraExecutor.UDTCodec.create(textType, ImmutableList.class);
        final CassandraExecutor.UDTCodec<ImmutableMap> mapCodec = CassandraExecutor.UDTCodec.create(textType, ImmutableMap.class);
        checks.add(
                () -> assertInstanceOf(ImmutableList.class, listCodec.decode(listCodec.encode(ImmutableList.of("x"), ProtocolVersion.V4), ProtocolVersion.V4)));
        checks.add(() -> {
            final Object decoded = mapCodec.decode(mapCodec.encode(ImmutableMap.of("v", "x"), ProtocolVersion.V4), ProtocolVersion.V4);
            assertInstanceOf(ImmutableMap.class, decoded);
            assertEquals(Map.of("v", "x"), decoded);
        });

        checks.add(() -> assertInstanceOf(LinkedHashMap.class, CassandraExecutor.toList(result(row(names, "Ada", "36")), LinkedHashMap.class).get(0)));
        checks.add(() -> assertInstanceOf(EntityMap.class, CassandraExecutor.toList(result(row(names, "Ada", "36")), EntityMap.class).get(0)));
        assertAll(checks);
    }

    @Test
    void rowClassStandInCannotBecomeFailsWithIllegalArgumentException() {
        final String[] names = { "name", "age" };

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(result(row(names, "Ada", "36")), EnumMap.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(result(row(names, "Ada", "36")), AbstractQueue.class)),
                () -> {
                    try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[0])) {
                        when(fixture.executor.session().execute(any(Statement.class))).thenAnswer(invocation -> result(row(names, "Ada", "36")));
                        assertThrows(IllegalArgumentException.class, () -> fixture.executor.findFirst(EnumMap.class, QUERY));
                        assertThrows(IllegalArgumentException.class, () -> fixture.executor.findFirst(AbstractQueue.class, QUERY));
                    }
                }, () -> assertEquals(LinkedList.class, CassandraExecutor.toList(result(row(names, "Ada", "36")), LinkedList.class).get(0).getClass()));
    }

    @Test
    @SuppressWarnings("rawtypes")
    void arrayBlockingQueueAndOtherCollectionRowTargets() {
        final List<ArrayBlockingQueue> rows = CassandraExecutor.toList(result(row(new String[] { "a", "b" }, "x", 7L)), ArrayBlockingQueue.class);
        assertEquals(1, rows.size());
        assertEquals(ArrayBlockingQueue.class, rows.get(0).getClass());
        assertEquals(List.of("x", 7L), new ArrayList<>(rows.get(0)));

        final ArrayBlockingQueue<?> emptyQueue = CassandraExecutor.toList(result(row(new String[0])), ArrayBlockingQueue.class).get(0);
        assertTrue(emptyQueue.isEmpty());
        assertEquals(1, emptyQueue.remainingCapacity());

        final Row outer = row(new String[] { "nested" }, row(new String[] { "v", "w" }, "Ada", "Grace"));
        final ArrayBlockingQueue[] array = CassandraExecutor.toList(result(outer), ArrayBlockingQueue[].class).get(0);
        assertEquals(List.of("Ada", "Grace"), new ArrayList<>(array[0]));

        final Row r = row(new String[] { "a", "b" }, "x", "y");
        assertEquals(ArrayList.class, CassandraExecutor.toList(result(r), List.class).get(0).getClass());
        assertEquals(LinkedBlockingQueue.class, CassandraExecutor.toList(result(r), LinkedBlockingQueue.class).get(0).getClass());
        assertEquals(Integer.MAX_VALUE - 2, CassandraExecutor.toList(result(r), LinkedBlockingQueue.class).get(0).remainingCapacity());
        assertTrue(CassandraExecutor.toList(result(r), ImmutableList.class).get(0) instanceof ImmutableList);
    }

    @Test
    void nestedRowColumnInSortedRowCollectionFailsNamingColumn() {
        final Row inner = row(new String[] { "v" }, "Ada");

        assertAll(() -> {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> CassandraExecutor.toList(result(row(new String[] { "nested" }, inner)), TreeSet.class));
            assertEquals("Column (nested, java.util.ArrayList) is not accepted by the row collection java.util.TreeSet", e.getMessage());
            assertInstanceOf(ClassCastException.class, e.getCause());
        }, () -> {
            final Row middle = row(new String[] { "nested" }, inner);
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> CassandraExecutor.toList(result(row(new String[] { "outer" }, middle)), TreeSet[].class));
            assertEquals("Column (nested, java.util.ArrayList) is not accepted by the row collection java.util.TreeSet", e.getMessage());
            assertInstanceOf(ClassCastException.class, e.getCause());
        }, () -> {
            final List<?> list = CassandraExecutor.toList(result(row(new String[] { "nested", "w" }, inner, "x")), List.class).get(0);
            assertEquals(Arrays.asList(List.of("Ada"), "x"), list);
        });
    }

    @Test
    @SuppressWarnings("rawtypes")
    void nullValueInArrayBlockingQueueRowAndUdtCodecFailsNamingColumn() {
        assertAll(() -> {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> CassandraExecutor.toList(result(row(new String[] { "a", "b" }, "x", null)), ArrayBlockingQueue.class));
            assertEquals("Column (b, null) is not accepted by the row collection java.util.concurrent.ArrayBlockingQueue", e.getMessage());
            assertInstanceOf(NullPointerException.class, e.getCause());
        }, () -> {
            final Row nested = row(new String[] { "c" }, (Object) null);
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> CassandraExecutor.toList(result(row(new String[] { "outer" }, nested)), ArrayBlockingQueue[].class));
            assertEquals("Column (c, null) is not accepted by the row collection java.util.concurrent.ArrayBlockingQueue", e.getMessage());
        }, () -> {
            final UserDefinedType udt = new DefaultUserDefinedType(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("holder"), false,
                    List.of(CqlIdentifier.fromInternal("v")), List.of(DataTypes.TEXT), AttachmentPoint.NONE);
            final CassandraExecutor.UDTCodec<ArrayBlockingQueue> codec = CassandraExecutor.UDTCodec.create(udt, ArrayBlockingQueue.class);
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> codec.parse("{v:null}"));
            assertEquals("Field (v, null) is not accepted by the row collection java.util.concurrent.ArrayBlockingQueue", e.getMessage());
            assertEquals(List.of("x"), new ArrayList<>(codec.parse("{v:'x'}")));
        });
    }

    // ---- shared v4 & v3 row-map, queue, collision and immutable-map contracts ----

    @Test
    @SuppressWarnings("rawtypes")
    void v4NullRejectingMapsAndQueuesReportColumnOrFieldName() {
        final ResultSet mapRs = result(row(new String[] { "id", "email" }, "1", null));
        assertRejectedByMap(assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(mapRs, ConcurrentHashMap.class)), "Column", "email",
                ConcurrentHashMap.class);

        final Row nestedMapOuter = row(new String[] { "nested" }, row(new String[] { "a" }, (Object) null));
        assertRejectedByMap(assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(result(nestedMapOuter), Hashtable[].class)), "Column",
                "a", Hashtable.class);

        assertRejectedByMap(
                assertThrows(IllegalArgumentException.class,
                        () -> CassandraExecutor.toMap(row(new String[] { "id", "email" }, "1", null), size -> new Hashtable<>())),
                "Column", "email", Hashtable.class);

        final Row acceptedRow = row(new String[] { "id", "nested" }, "1", row(new String[] { "a" }, "x"));
        final Map<String, Object> accepted = CassandraExecutor.toMap(acceptedRow, size -> new ConcurrentHashMap<>());
        assertEquals(ConcurrentHashMap.class, accepted.getClass());
        assertEquals("1", accepted.get("id"));
        assertEquals(Map.of("a", "x"), accepted.get("nested"));
        assertEquals(ConcurrentHashMap.class, accepted.get("nested").getClass());
        assertTrue(CassandraExecutor.toMap(row(new String[] { "a" }, (Object) null), HashMap::new).containsKey("a"));

        assertThrows(NullPointerException.class, () -> CassandraExecutor.toMap(row(new String[] { "a" }, "x"), size -> null));
        assertNull(CassandraExecutor.toMap(row(new String[0]), size -> null));

        final UserDefinedType type = v4UdtType("name");
        final CassandraExecutor.UDTCodec<Map> hashMapCodec = CassandraExecutor.UDTCodec.create(type, Map.class);
        final CassandraExecutor.UDTCodec<ConcurrentHashMap> concurrentCodec = CassandraExecutor.UDTCodec.create(type, ConcurrentHashMap.class);
        final Map<String, Object> nullSource = new HashMap<>();
        nullSource.put("name", null);
        final ByteBuffer encoded = hashMapCodec.encode(nullSource, ProtocolVersion.V4);
        assertRejectedByMap(assertThrows(IllegalArgumentException.class, () -> concurrentCodec.decode(encoded, ProtocolVersion.V4)), "Field", "name",
                ConcurrentHashMap.class);
        assertEquals(Map.of("name", "x"), concurrentCodec.decode(hashMapCodec.encode(Map.of("name", "x"), ProtocolVersion.V4), ProtocolVersion.V4));

        assertRejectedByCollection(assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(mapRs, ArrayBlockingQueue.class)), "Column",
                "email", ArrayBlockingQueue.class);
        assertRejectedByCollection(assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(mapRs, ArrayDeque.class)), "Column", "email",
                ArrayDeque.class);
        assertEquals(Arrays.asList("1", null), CassandraExecutor.toList(mapRs, ArrayList.class).get(0));

        assertRejectedByCollection(
                assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(result(nestedMapOuter), ConcurrentLinkedQueue[].class)), "Column",
                "a", ConcurrentLinkedQueue.class);

        final CassandraExecutor.UDTCodec<ArrayDeque> dequeCodec = CassandraExecutor.UDTCodec.create(type, ArrayDeque.class);
        assertRejectedByCollection(assertThrows(IllegalArgumentException.class, () -> dequeCodec.decode(encoded, ProtocolVersion.V4)), "Field", "name",
                ArrayDeque.class);
        assertEquals(List.of("x"), List.copyOf(dequeCodec.decode(hashMapCodec.encode(Map.of("name", "x"), ProtocolVersion.V4), ProtocolVersion.V4)));
    }

    @Test
    @SuppressWarnings("rawtypes")
    void v3NullRejectingMapsAndQueuesReportColumnOrFieldName() throws ReflectiveOperationException {
        final com.datastax.driver.core.ResultSet rs = v3Result(v3Row(new String[] { "id", "email" }, "1", null));
        assertRejectedByMap(
                assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(rs, ConcurrentHashMap.class)),
                "Column", "email", ConcurrentHashMap.class);

        final com.datastax.driver.core.Row nestedOuter = v3Row(new String[] { "nested" }, v3Row(new String[] { "a" }, (Object) null));
        assertRejectedByMap(
                assertThrows(IllegalArgumentException.class,
                        () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(v3Result(nestedOuter), Hashtable[].class)),
                "Column", "a", Hashtable.class);

        assertRejectedByMap(assertThrows(IllegalArgumentException.class,
                () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toMap(v3Row(new String[] { "id", "email" }, "1", null), size -> new Hashtable<>())),
                "Column", "email", Hashtable.class);

        final com.datastax.driver.core.Row acceptedRow = v3Row(new String[] { "id", "nested" }, "1", v3Row(new String[] { "a" }, "x"));
        final Map<String, Object> accepted = com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toMap(acceptedRow, size -> new ConcurrentHashMap<>());
        assertEquals(ConcurrentHashMap.class, accepted.getClass());
        assertEquals("1", accepted.get("id"));
        assertEquals(Map.of("a", "x"), accepted.get("nested"));
        assertTrue(com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toMap(v3Row(new String[] { "a" }, (Object) null), HashMap::new).containsKey("a"));

        assertThrows(NullPointerException.class,
                () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toMap(v3Row(new String[] { "a" }, "x"), size -> null));
        assertNull(com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toMap(v3Row(new String[0]), size -> null));

        final com.datastax.driver.core.UserType type = v3UdtType("name");
        final com.landawn.abacus.da.cassandra.v3.CassandraExecutor.UDTCodec<Map> hashMapCodec = com.landawn.abacus.da.cassandra.v3.CassandraExecutor.UDTCodec
                .create(type, Map.class);
        final com.landawn.abacus.da.cassandra.v3.CassandraExecutor.UDTCodec<ConcurrentHashMap> concurrentCodec = com.landawn.abacus.da.cassandra.v3.CassandraExecutor.UDTCodec
                .create(type, ConcurrentHashMap.class);
        final Map<String, Object> nullSource = new HashMap<>();
        nullSource.put("name", null);
        final ByteBuffer encoded = hashMapCodec.serialize(nullSource, com.datastax.driver.core.ProtocolVersion.V4);
        assertRejectedByMap(
                assertThrows(IllegalArgumentException.class, () -> concurrentCodec.deserialize(encoded, com.datastax.driver.core.ProtocolVersion.V4)), "Field",
                "name", ConcurrentHashMap.class);
        assertEquals(Map.of("name", "x"), concurrentCodec.deserialize(hashMapCodec.serialize(Map.of("name", "x"), com.datastax.driver.core.ProtocolVersion.V4),
                com.datastax.driver.core.ProtocolVersion.V4));

        assertRejectedByCollection(
                assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(rs, ArrayBlockingQueue.class)),
                "Column", "email", ArrayBlockingQueue.class);
        assertRejectedByCollection(
                assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(rs, ArrayDeque.class)), "Column",
                "email", ArrayDeque.class);
        assertEquals(Arrays.asList("1", null), com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(rs, ArrayList.class).get(0));

        assertRejectedByCollection(
                assertThrows(IllegalArgumentException.class,
                        () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(v3Result(nestedOuter), ConcurrentLinkedQueue[].class)),
                "Column", "a", ConcurrentLinkedQueue.class);

        final com.landawn.abacus.da.cassandra.v3.CassandraExecutor.UDTCodec<ArrayDeque> dequeCodec = com.landawn.abacus.da.cassandra.v3.CassandraExecutor.UDTCodec
                .create(type, ArrayDeque.class);
        assertRejectedByCollection(
                assertThrows(IllegalArgumentException.class, () -> dequeCodec.deserialize(encoded, com.datastax.driver.core.ProtocolVersion.V4)), "Field",
                "name", ArrayDeque.class);
        assertEquals(List.of("x"), List.copyOf(dequeCodec.deserialize(hashMapCodec.serialize(Map.of("name", "x"), com.datastax.driver.core.ProtocolVersion.V4),
                com.datastax.driver.core.ProtocolVersion.V4)));
    }

    @Test
    void rowMapsRejectDistinctColumnsThatMapConsidersEqual() {
        final String[] names = { "UPC", "upc" };
        final Row v4 = row(names, null, "second");
        final com.datastax.driver.core.Row v3 = v3Row(names, null, "second");
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toMap(v4, ignored -> new FoldedMap()));
        assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toMap(v3, ignored -> new FoldedMap()));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(result(v4), FoldedMap.class));
        assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(v3Result(v3), FoldedMap.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toMap(v4, ignored -> {
            final FoldedMap map = new FoldedMap();
            map.put("tag", "preset");
            return map;
        }));

        final String[] repeated = { "upc", "upc" };
        assertEquals(Map.of("upc", "second"), CassandraExecutor.toMap(row(repeated, "first", "second"), ignored -> new FoldedMap()));
        assertEquals(Map.of("upc", "second"),
                com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toMap(v3Row(repeated, "first", "second"), ignored -> new FoldedMap()));
    }

    @Test
    @SuppressWarnings("rawtypes")
    void readingFieldsDoesNotReorderCallersAccessOrderedMap() throws ReflectiveOperationException {
        final LinkedHashMap<String, String> source = new LinkedHashMap<>(4, 0.75f, true);
        source.put("first", "one");
        source.put("second", "two");
        final List<String> initial = List.copyOf(source.keySet());
        final var v4 = CassandraExecutor.UDTCodec.create(v4UdtType("second", "first"), Map.class);
        final var v3 = com.landawn.abacus.da.cassandra.v3.CassandraExecutor.UDTCodec.create(v3UdtType("second", "first"), Map.class);

        final Map<String, String> expected = Map.of("first", "one", "second", "two");
        assertEquals(expected, v4.decode(v4.encode(source, ProtocolVersion.V4), ProtocolVersion.V4));
        assertEquals(initial, List.copyOf(source.keySet()));
        final var protocol = com.datastax.driver.core.ProtocolVersion.V4;
        assertEquals(expected, v3.deserialize(v3.serialize(source, protocol), protocol));
        assertEquals(initial, List.copyOf(source.keySet()));
        assertEquals(List.of("two", "one"), List.of(CassandraExecutorBase.namedParameterValues(source, 2, true, List.of("second", "first")::get)));
        assertEquals(initial, List.copyOf(source.keySet()));
    }

    @Test
    void udtMapCodecsRejectDistinctFieldsThatMapConsidersEqual() throws ReflectiveOperationException {
        final UserDefinedType type4 = v4UdtType("UPC", "upc");
        final ByteBuffer bytes4 = TypeCodecs.udtOf(type4).encode(type4.newValue("same", "same"), ProtocolVersion.V4);
        final CassandraExecutor.UDTCodec<FoldedMap> v4 = CassandraExecutor.UDTCodec.create(type4, FoldedMap.class);
        assertThrows(IllegalArgumentException.class, () -> v4.decode(bytes4, ProtocolVersion.V4));

        final com.datastax.driver.core.UserType type3 = v3UdtType("UPC", "upc");
        final var protocol = com.datastax.driver.core.ProtocolVersion.V4;
        final ByteBuffer bytes3 = com.datastax.driver.core.TypeCodec.userType(type3)
                .serialize(type3.newValue().setString(0, "same").setString(1, "same"), protocol);
        final var v3 = com.landawn.abacus.da.cassandra.v3.CassandraExecutor.UDTCodec.create(type3, FoldedMap.class);
        assertThrows(IllegalArgumentException.class, () -> v3.deserialize(bytes3, protocol));
    }

    @Test
    void immutableMapRowsFinishNestedRowsButLeaveOrdinaryCellsUntouched() throws ReflectiveOperationException {
        final String[] fields = { "nested", "payload", "address" };
        final String[] inner = { "key" };
        final Map<String, String> payload = new HashMap<>(Map.of("data", "raw"));
        final var address4 = v4UdtType("name").newValue("here");
        final var address3 = v3UdtType("name").newValue().setString(0, "here");
        final Row v4 = row(fields, row(inner, "value"), payload, address4);
        final var v3 = v3Row(fields, v3Row(inner, "value"), payload, address3);
        for (final Class<?> rowType : List.of(ImmutableMap.class, ImmutableBiMap.class)) {
            final Map<?, ?> result4 = assertInstanceOf(Map.class, CassandraExecutor.toList(result(v4), rowType).getFirst());
            final Map<?, ?> result3 = assertInstanceOf(Map.class,
                    com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(v3Result(v3), rowType).getFirst());
            assertSame(address4, result4.get("address"));
            assertSame(address3, result3.get("address"));
            for (final Map<?, ?> mapped : List.of(result4, result3)) {
                assertSame(payload, mapped.get("payload"));
                final Map<?, ?> nested = assertInstanceOf(Map.class, mapped.get("nested"));
                assertInstanceOf(rowType, nested);
                assertEquals(Map.of("key", "value"), nested);
                assertThrows(UnsupportedOperationException.class, nested::clear);
            }
        }
    }

    @Test
    void customMapSuppliersKeepTheirOwnMapsAtEveryDepth() {
        final String[] fields = { "nested", "value" };
        final String[] inner = { "key" };
        final List<Integer> sizes = new ArrayList<>();
        final List<Map<String, Object>> maps = new ArrayList<>();
        final IntFunction<Map<String, Object>> supplier = size -> {
            sizes.add(size);
            final Map<String, Object> map = new LinkedHashMap<>(size);
            maps.add(map);
            return map;
        };
        final var v4 = CassandraExecutor.toMap(row(fields, row(inner, "first"), "outer"), supplier);
        final var v3 = com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toMap(v3Row(fields, v3Row(inner, "second"), "outer"), supplier);
        assertEquals(List.of(2, 1, 2, 1), sizes);
        assertSame(maps.get(0), v4);
        assertSame(maps.get(1), v4.get("nested"));
        assertSame(maps.get(2), v3);
        assertSame(maps.get(3), v3.get("nested"));
    }

    // ---- helpers & fixtures ----

    private static void assertRejectedByMap(final IllegalArgumentException e, final String kind, final String name, final Class<?> mapClass) {
        assertTrue(e.getMessage().startsWith(kind + " (" + name + ", null) is not accepted by the row map " + mapClass.getName()), e.getMessage());
        assertInstanceOf(NullPointerException.class, e.getCause());
    }

    private static void assertRejectedByCollection(final IllegalArgumentException e, final String kind, final String name, final Class<?> collectionClass) {
        assertEquals(kind + " (" + name + ", null) is not accepted by the row collection " + collectionClass.getName(), e.getMessage());
        assertInstanceOf(NullPointerException.class, e.getCause());
    }

    private static Row realDriverRow(final String[] names, final int[] protocolTypes, final ByteBuffer... values) {
        final List<ColumnDefinition> definitions = new ArrayList<>();
        for (int i = 0; i < names.length; i++) {
            definitions
                    .add(new DefaultColumnDefinition(new ColumnSpec("ks", "t", names[i], i, RawType.PRIMITIVES.get(protocolTypes[i])), AttachmentPoint.NONE));
        }
        return new DefaultRow(DefaultColumnDefinitions.valueOf(definitions), Arrays.asList(values), AttachmentPoint.NONE);
    }

    private static ColumnDefinitions defs(final String... names) {
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);
        when(columns.size()).thenReturn(names.length);
        when(columns.firstIndexOf(anyString())).thenReturn(-1);
        when(columns.firstIndexOf(any(CqlIdentifier.class))).thenReturn(-1);
        for (int i = 0; i < names.length; i++) {
            final ColumnDefinition col = mock(ColumnDefinition.class);
            when(columns.get(i)).thenReturn(col);
            when(columns.firstIndexOf(names[i])).thenReturn(i);
            when(columns.firstIndexOf(CqlIdentifier.fromInternal(names[i]))).thenReturn(i);
            when(col.getName()).thenReturn(CqlIdentifier.fromInternal(names[i]));
            when(col.getType()).thenReturn(DataTypes.TEXT);
        }
        return columns;
    }

    private static Row rowForDefs(final ColumnDefinitions columns, final Object... values) {
        final Row r = mock(Row.class);
        when(r.getColumnDefinitions()).thenReturn(columns);
        for (int i = 0; i < values.length; i++) {
            when(r.getObject(i)).thenReturn(values[i]);
        }
        return r;
    }

    private static ResultSet resultForDefs(final ColumnDefinitions metadata, final Row... rows) {
        final ResultSet rs = mock(ResultSet.class);
        when(rs.getColumnDefinitions()).thenReturn(metadata);
        when(rs.getAvailableWithoutFetching()).thenReturn(rows.length);
        when(rs.iterator()).thenAnswer(invocation -> Arrays.asList(rows).iterator());
        when(rs.all()).thenReturn(Arrays.asList(rows));
        if (rows.length > 0) {
            when(rs.one()).thenReturn(rows[0]);
        }
        return rs;
    }

    private static Row row(final String[] names, final Object... values) {
        final Row r = mock(Row.class);
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);
        when(r.getColumnDefinitions()).thenReturn(columns);
        when(columns.size()).thenReturn(names.length);
        for (int i = 0; i < names.length; i++) {
            final ColumnDefinition column = mock(ColumnDefinition.class);
            when(columns.get(i)).thenReturn(column);
            when(columns.firstIndexOf(names[i])).thenReturn(i);
            when(columns.firstIndexOf(CqlIdentifier.fromInternal(names[i]))).thenReturn(i);
            when(column.getName()).thenReturn(CqlIdentifier.fromInternal(names[i]));
            when(column.getType()).thenReturn(i < values.length && values[i] instanceof Number ? DataTypes.BIGINT : DataTypes.TEXT);
            if (i < values.length) {
                when(r.getObject(i)).thenReturn(values[i]);
            }
        }
        return r;
    }

    private static Row typedRow(final String[] names, final DataType[] types, final Object... values) {
        final Row r = mock(Row.class);
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);
        when(r.getColumnDefinitions()).thenReturn(columns);
        when(columns.size()).thenReturn(names.length);
        for (int i = 0; i < names.length; i++) {
            final ColumnDefinition column = mock(ColumnDefinition.class);
            when(columns.get(i)).thenReturn(column);
            when(columns.firstIndexOf(names[i])).thenReturn(i);
            when(columns.firstIndexOf(CqlIdentifier.fromInternal(names[i]))).thenReturn(i);
            when(column.getName()).thenReturn(CqlIdentifier.fromInternal(names[i]));
            when(column.getType()).thenReturn(types[i]);
            when(r.getObject(i)).thenReturn(values[i]);
        }
        return r;
    }

    private static ResultSet result(final Row... rows) {
        final ResultSet rs = mock(ResultSet.class);
        final ColumnDefinitions metadata = rows[0].getColumnDefinitions();
        when(rs.getColumnDefinitions()).thenReturn(metadata);
        when(rs.getAvailableWithoutFetching()).thenReturn(-1);
        when(rs.iterator()).thenAnswer(invocation -> Arrays.asList(rows).iterator());
        when(rs.all()).thenReturn(Arrays.asList(rows));
        when(rs.one()).thenReturn(rows[0]);
        return rs;
    }

    private static UserDefinedType v4UdtType(final String... names) {
        final CodecRegistry registry = new DefaultCodecRegistry("row-mapping-udt");
        return new DefaultUserDefinedType(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("named"), false,
                Arrays.stream(names).map(CqlIdentifier::fromInternal).toList(), Collections.nCopies(names.length, DataTypes.TEXT), new AttachmentPoint() {
                    @Override
                    public ProtocolVersion getProtocolVersion() {
                        return ProtocolVersion.V4;
                    }

                    @Override
                    public CodecRegistry getCodecRegistry() {
                        return registry;
                    }
                });
    }

    private static com.datastax.driver.core.Row v3Row(final String[] names, final Object... values) {
        final com.datastax.driver.core.Row row = mock(com.datastax.driver.core.Row.class);
        final com.datastax.driver.core.ColumnDefinitions columns = mock(com.datastax.driver.core.ColumnDefinitions.class);
        when(row.getColumnDefinitions()).thenReturn(columns);
        when(columns.size()).thenReturn(names.length);
        for (int i = 0; i < names.length; i++) {
            when(columns.getName(i)).thenReturn(names[i]);
            when(columns.getType(i)).thenReturn(com.datastax.driver.core.DataType.text());
            when(row.getObject(i)).thenReturn(values[i]);
        }
        return row;
    }

    private static com.datastax.driver.core.ResultSet v3Result(final com.datastax.driver.core.Row... rows) {
        final com.datastax.driver.core.ResultSet rs = mock(com.datastax.driver.core.ResultSet.class);
        final com.datastax.driver.core.ColumnDefinitions metadata = rows[0].getColumnDefinitions();
        when(rs.getColumnDefinitions()).thenReturn(metadata);
        when(rs.getAvailableWithoutFetching()).thenReturn(rows.length);
        when(rs.iterator()).thenAnswer(invocation -> Arrays.asList(rows).iterator());
        when(rs.all()).thenReturn(Arrays.asList(rows));
        when(rs.one()).thenReturn(rows[0]);
        return rs;
    }

    private static com.datastax.driver.core.UserType v3UdtType(final String... names) throws ReflectiveOperationException {
        final var fieldConstructor = com.datastax.driver.core.UserType.Field.class.getDeclaredConstructor(String.class,
                com.datastax.driver.core.DataType.class);
        fieldConstructor.setAccessible(true);
        final var typeConstructor = com.datastax.driver.core.UserType.class.getDeclaredConstructor(String.class, String.class, boolean.class, Collection.class,
                com.datastax.driver.core.ProtocolVersion.class, com.datastax.driver.core.CodecRegistry.class);
        typeConstructor.setAccessible(true);
        final List<com.datastax.driver.core.UserType.Field> fields = new ArrayList<>();
        for (final String name : names) {
            fields.add(fieldConstructor.newInstance(name, com.datastax.driver.core.DataType.text()));
        }
        return typeConstructor.newInstance("ks", "named", false, fields, com.datastax.driver.core.ProtocolVersion.V4,
                new com.datastax.driver.core.CodecRegistry());
    }

    public static class Person {
        private String name;
        private int age;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public int getAge() {
            return age;
        }

        public void setAge(final int age) {
            this.age = age;
        }
    }

    public static class TestEntity {
        private Long id;
        private String name;
        @Column("order_count")
        private Integer orderCount;

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public Integer getOrderCount() {
            return orderCount;
        }

        public void setOrderCount(final Integer orderCount) {
            this.orderCount = orderCount;
        }
    }

    public static class IdNameBean {
        private Integer id;
        private String name;

        public Integer getId() {
            return id;
        }

        public void setId(final Integer id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class UnamePerson {
        @Column("uname")
        private String userName;
        private int id;

        public String getUserName() {
            return userName;
        }

        public void setUserName(final String userName) {
            this.userName = userName;
        }

        public int getId() {
            return id;
        }

        public void setId(final int id) {
            this.id = id;
        }
    }

    public static class Child {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class DatasetBean {
        private Child inner;
        private Optional<String> blobOpt;
        private byte[] blobBytes;
        private String extra;

        public Child getInner() {
            return inner;
        }

        public void setInner(final Child inner) {
            this.inner = inner;
        }

        public Optional<String> getBlobOpt() {
            return blobOpt;
        }

        public void setBlobOpt(final Optional<String> blobOpt) {
            this.blobOpt = blobOpt;
        }

        public byte[] getBlobBytes() {
            return blobBytes;
        }

        public void setBlobBytes(final byte[] blobBytes) {
            this.blobBytes = blobBytes;
        }

        public String getExtra() {
            return extra;
        }

        public void setExtra(final String extra) {
            this.extra = extra;
        }
    }

    public static class GenericWrapperBase<T> {
        private Optional<T> v;

        public Optional<T> getV() {
            return v;
        }

        public void setV(final Optional<T> v) {
            this.v = v;
        }
    }

    public static class DerivedWrapperBean extends GenericWrapperBase<String> {
    }

    public static class Primitives {
        private long count;
        private double ratio;
        private boolean active;

        public long getCount() {
            return count;
        }

        public void setCount(final long count) {
            this.count = count;
        }

        public double getRatio() {
            return ratio;
        }

        public void setRatio(final double ratio) {
            this.ratio = ratio;
        }

        public boolean isActive() {
            return active;
        }

        public void setActive(final boolean active) {
            this.active = active;
        }
    }

    public static class Nested {
        private Child child;
        private List<Object> values;
        private Map<String, Object> mapping;
        private Object[] array;
        private Integer number;

        public Child getChild() {
            return child;
        }

        public void setChild(final Child child) {
            this.child = child;
        }

        public List<Object> getValues() {
            return values;
        }

        public void setValues(final List<Object> values) {
            this.values = values;
        }

        public Map<String, Object> getMapping() {
            return mapping;
        }

        public void setMapping(final Map<String, Object> mapping) {
            this.mapping = mapping;
        }

        public Object[] getArray() {
            return array;
        }

        public void setArray(final Object[] array) {
            this.array = array;
        }

        public Integer getNumber() {
            return number;
        }

        public void setNumber(final Integer number) {
            this.number = number;
        }
    }

    public static class ArrayHolder {
        private Child[] children;

        public Child[] getChildren() {
            return children;
        }

        public void setChildren(final Child[] children) {
            this.children = children;
        }
    }

    @Entity
    public static class ReadOnlyBase {
        public String getDisplay() {
            return "computed";
        }
    }

    public static class ReadOnlyChild extends ReadOnlyBase {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    @Entity
    public static class AccessorEntity {
        private String id;
        @AccessFieldByMethod
        private String total = "computed";
        @AccessFieldByMethod
        @JsonXmlField(direction = JsonXmlField.Direction.DESERIALIZE_ONLY)
        private String other = "other";

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getTotal() {
            return total;
        }

        public String getOther() {
            return other;
        }
    }

    public static class NestedReadOnlyInner {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public String getComputed() {
            return "computed-value";
        }
    }

    public static class ReadOnlyHolder {
        private NestedReadOnlyInner inner;

        public NestedReadOnlyInner getInner() {
            return inner;
        }

        public void setInner(final NestedReadOnlyInner inner) {
            this.inner = inner;
        }
    }

    public static class District {
        public String name;
    }

    public record AddressProjection(String street) {
        public int getZip() {
            return 42;
        }

        public District getDistrict() {
            return new District();
        }
    }

    public static class ContainerCopyBean {
        private List<String> labels;
        private Map<String, String> attributes;
        private List<String> payload;
        private List<String> notes;
        private List<Object> nested;

        public List<String> getLabels() {
            return labels;
        }

        public void setLabels(final List<String> labels) {
            this.labels = labels;
        }

        public Map<String, String> getAttributes() {
            return attributes;
        }

        public void setAttributes(final Map<String, String> attributes) {
            this.attributes = attributes;
        }

        public List<String> getPayload() {
            return payload;
        }

        public void setPayload(final List<String> payload) {
            this.payload = payload;
        }

        public List<String> getNotes() {
            return notes;
        }

        public void setNotes(final List<String> notes) {
            this.notes = notes;
        }

        public List<Object> getNested() {
            return nested;
        }

        public void setNested(final List<Object> nested) {
            this.nested = nested;
        }
    }

    public static class SharpFoldAlias {
        @Column("straße")
        private String code;
        private String straße;

        public String getCode() {
            return code;
        }

        public void setCode(final String code) {
            this.code = code;
        }

        public String getStraße() {
            return straße;
        }

        public void setStraße(final String straße) {
            this.straße = straße;
        }
    }

    @Entity
    public static class EntityMap extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }

    public abstract static class AbstractRowMap extends AbstractMap<String, Object> {
    }

    public static final class FoldedMap extends TreeMap<String, Object> {
        private static final long serialVersionUID = 1L;

        public FoldedMap() {
            super(String.CASE_INSENSITIVE_ORDER);
        }
    }
}
