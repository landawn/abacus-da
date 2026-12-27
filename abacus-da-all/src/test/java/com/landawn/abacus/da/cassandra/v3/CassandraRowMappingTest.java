/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra.v3;

import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.ADDR;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.REGISTRY;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.SINGLE_POSITIONAL;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.addr;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.definitions;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.driverRow;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.resultSet;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.row;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.rows;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.userType;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetTime;
import java.time.ZoneId;
import java.util.AbstractMap;
import java.util.AbstractQueue;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.SequencedCollection;
import java.util.SequencedMap;
import java.util.SequencedSet;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.function.BiFunction;
import java.util.function.Function;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.datastax.driver.core.CodecRegistry;
import com.datastax.driver.core.ColumnDefinitions;
import com.datastax.driver.core.DataType;
import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.ResultSetFuture;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.Statement;
import com.datastax.driver.core.TypeCodec;
import com.datastax.driver.core.UDTValue;
import com.datastax.driver.core.UserType;
import com.landawn.abacus.annotation.AccessFieldByMethod;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.annotation.Type;
import com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.Fixture;
import com.landawn.abacus.da.cassandra.v3.CassandraExecutor.UDTCodec;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.util.BiMap;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.ImmutableBiMap;
import com.landawn.abacus.util.ImmutableCollection;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.ImmutableMap;
import com.landawn.abacus.util.ImmutableSet;
import com.landawn.abacus.util.ImmutableSortedMap;
import com.landawn.abacus.util.Strings;
import com.landawn.abacus.util.u.Nullable;

import lombok.Data;

/**
 * Unit tests for driver 3 row, dataset, entity, record, builder, map, container, and dotted-path mapping.
 */
@SuppressWarnings("deprecation")
class CassandraRowMappingTest {

    private static final String QUERY = "SELECT v FROM t";
    private static final byte[] BYTES = { 1, 2, 3 };
    private static final String BASE64 = "AQID";
    private static final byte[] AB = { 0x41, 0x42 };
    private static final com.datastax.driver.core.LocalDate DATE = com.datastax.driver.core.LocalDate.fromYearMonthDay(2023, 11, 14);
    private static final LocalDate DAY = LocalDate.of(2023, 11, 14);
    private static final Date TIMESTAMP = new Date(1_700_000_000_123L);
    private static final Date SAMPLE_DATE = new Date(1577934245678L);
    private static final long NANOS = LocalTime.of(1, 2, 3).toNanoOfDay();

    // ---- extractData ----

    @Test
    void dataExtractionConvertsNestedRowsAndAllowsAnEmptySchema() {
        final Row outer = row(new String[] { "nested", "empty" }, row(new String[] { "value" }, "Ada"), null);
        final Dataset untyped = CassandraExecutor.extractData(result(outer));
        assertArrayEquals(new Object[] { "Ada" }, (Object[]) untyped.getColumn("nested").get(0));
        assertNull(untyped.getColumn("empty").get(0));
        final Dataset mapped = CassandraExecutor.extractData(result(outer), Map.class);
        assertEquals(Map.of("value", "Ada"), mapped.getColumn("nested").get(0));
        assertEquals(0, CassandraExecutor.extractData(result(row(new String[0]))).columnCount());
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
    void extractDataTreatsAnEntityAnnotatedMapAsAMapTarget() {
        final Row outer = row(new String[] { "nested", "empty", "name" }, row(new String[] { "value" }, "Ada"), row(new String[] { "value" }, "Grace"), "x");

        assertAll(() -> {
            final Dataset dataset = CassandraExecutor.extractData(result(outer), EntityMap.class);
            assertEquals(Map.of("value", "Ada"), dataset.getColumn("nested").get(0));
            assertEquals(Map.of("value", "Grace"), dataset.getColumn("empty").get(0));
            assertEquals("x", dataset.getColumn("name").get(0));
        }, () -> assertEquals(Map.of("value", "Ada"),
                CassandraExecutor.extractData(result(row(new String[] { "nested" }, row(new String[] { "value" }, "Ada"))), EntityMap.class)
                        .getColumn("nested")
                        .get(0)),
                () -> assertEquals(Map.of("value", "Ada"), CassandraExecutor.extractData(result(outer), LinkedHashMap.class).getColumn("nested").get(0)),
                () -> assertEquals(Map.of("value", "Ada"), CassandraExecutor.toList(result(outer), EntityMap.class).get(0).get("nested")));
    }

    @Test
    void untypedNestedRowsKeepTheirArrayShapeAndNullColumns() {
        final Row child = row(new String[] { "id", "name" }, 11L, null);
        final Row outer = row(new String[] { "child" }, child);

        final Object value = CassandraExecutor.extractData(result(outer), null).getColumn("child").getFirst();
        assertArrayEquals(new Object[] { 11L, null }, assertInstanceOf(Object[].class, value));
    }

    @Test
    void extractDataHandlesRawRowContainersAndRawIterableBlobConsistentlyWithToEntity() {
        final ColumnDefinitions defs = definitions(new String[] { "tags", "props", "codes", "blob" }, new DataType[] { DataType.list(DataType.text()),
                DataType.map(DataType.text(), DataType.cint()), DataType.map(DataType.text(), DataType.text()), DataType.blob() });

        final ByteBuffer blob = ByteBuffer.wrap(new byte[] { 1, 2 });
        final Map<String, Integer> propsMap = new LinkedHashMap<>();
        propsMap.put("a", 1);
        propsMap.put("b", 2);
        final Map<String, String> codesMap = new LinkedHashMap<>();
        codesMap.put("k1", "v1");

        final Row row = row(defs, List.of("x", "y"), propsMap, codesMap, blob);
        final ResultSet rs = resultSet(defs, row);

        final Dataset dataset = CassandraExecutor.extractData(rs, RawContainersRowBean.class);
        final RawContainersRowBean entity = CassandraExecutor.toEntity(row, RawContainersRowBean.class);

        assertAll(() -> assertEquals(entity.getTags(), dataset.getColumn("tags").get(0)),
                () -> assertEquals(List.of("x", "y"), new ArrayList<>((SequencedSet<?>) dataset.getColumn("tags").get(0))),
                () -> assertEquals(entity.getProps(), dataset.getColumn("props").get(0)),
                () -> assertEquals(entity.getCodes(), dataset.getColumn("codes").get(0)), () -> assertEquals(List.of(blob), dataset.getColumn("blob").get(0)));
    }

    @Test
    void extractDataReadsARowWithOtherDefinitionsByName() {
        final ColumnDefinitions first = idNameDefinitions("id", "name");
        final Row same = strictRow(first, 1, "a");
        final Row reordered = strictRow(idNameDefinitions("name", "id"), "b", 2);
        final Row narrower = strictRow(idNameDefinitions("id"), 3);
        final Row wider = strictRow(idNameDefinitions("extra", "id", "name"), "x", 4, "d");
        final Row undefined = strictRow(null, 5, "e");

        final Dataset raw = CassandraExecutor.extractData(resultSet(first, same, reordered, narrower, wider, undefined), null);
        assertEquals(List.of("id", "name"), raw.columnNames());
        assertEquals(Arrays.asList(1, 2, 3, 4, 5), raw.getColumn("id"));
        assertEquals(Arrays.asList("a", "b", null, "d", "e"), raw.getColumn("name"));

        final Dataset beans = CassandraExecutor.extractData(resultSet(first, same, reordered, narrower, wider, undefined), IdName.class);
        assertEquals(Arrays.asList(1, 2, 3, 4, 5), beans.getColumn("id"));
        assertEquals(Arrays.asList("a", "b", null, "d", "e"), beans.getColumn("name"));
    }

    @Test
    void extractDataConvertsColumnsOfFieldOnlyProperties() throws Exception {
        final InetAddress address = InetAddress.getByName("127.0.0.1");
        final Row row = row(new String[] { "id", "data", "addr" }, "1", ByteBuffer.wrap(new byte[] { 1, 2 }), address);

        final Dataset dataset = CassandraExecutor.extractData(result(row), FieldOnlyBean.class);
        final FieldOnlyBean entity = CassandraExecutor.toEntity(row, FieldOnlyBean.class);

        assertAll(() -> assertEquals("1", dataset.getColumn("id").get(0)),
                () -> assertArrayEquals(new byte[] { 1, 2 }, (byte[]) dataset.getColumn("data").get(0)),
                () -> assertEquals("127.0.0.1", dataset.getColumn("addr").get(0)), () -> assertArrayEquals(new byte[] { 1, 2 }, entity.data),
                () -> assertEquals("127.0.0.1", entity.addr));
    }

    @Test
    void extractDataTypesColumnNamedFieldAndKeepsUnmatchedColumnRaw() throws Exception {
        final InetAddress address = InetAddress.getByName("127.0.0.1");
        final Row row = row(new String[] { "user_name", "unknown" }, address, address);

        final Dataset dataset = CassandraExecutor.extractData(result(row), ColumnFieldBean.class);

        assertAll(() -> assertEquals("127.0.0.1", dataset.getColumn("user_name").get(0)),
                () -> assertEquals(CassandraExecutor.toEntity(row, ColumnFieldBean.class).name, dataset.getColumn("user_name").get(0)),
                () -> assertSame(address, dataset.getColumn("unknown").get(0)));
    }

    @Test
    void extractDataTypesFieldOnlyPropertyShadowedByPrefixedGetterLikeToEntity() {
        final Row row = row(new String[] { "haschildren", "isactive", "children", "active" }, 5L, 6L, 7L, 8L);

        final Dataset dataset = CassandraExecutor.extractData(result(row), PrefixShadowBean.class);
        final PrefixShadowBean entity = CassandraExecutor.toEntity(row, PrefixShadowBean.class);

        assertAll(() -> assertEquals("5", dataset.getColumn("haschildren").get(0)),
                () -> assertEquals(entity.hasChildren, dataset.getColumn("haschildren").get(0)), () -> assertEquals("6", dataset.getColumn("isactive").get(0)),
                () -> assertEquals(entity.isActive, dataset.getColumn("isactive").get(0)), () -> assertEquals(7L, dataset.getColumn("children").get(0)),
                () -> assertEquals(entity.getChildren(), dataset.getColumn("children").get(0)), () -> assertEquals("8", dataset.getColumn("active").get(0)),
                () -> assertEquals(entity.getActive(), dataset.getColumn("active").get(0)));
    }

    @Test
    void extractDataTypesAliasOfGetterBackedPropertyAndExactCaseFieldOnlyColumnLikeToEntity() {
        final Row aliasRow = row(new String[] { "nm" }, 1);
        final Dataset aliased = CassandraExecutor.extractData(result(aliasRow), LongAliasBean.class);

        final Row row = row(new String[] { "ID", "id" }, 5, 6);
        final Dataset siblings = CassandraExecutor.extractData(result(row), CaseTypeSiblingBean.class);
        final CaseTypeSiblingBean entity = CassandraExecutor.toEntity(row, CaseTypeSiblingBean.class);

        assertAll(() -> assertEquals(1L, aliased.getColumn("nm").get(0)),
                () -> assertEquals(1L, CassandraExecutor.toEntity(aliasRow, LongAliasBean.class).getName()),
                () -> assertEquals("5", siblings.getColumn("ID").get(0)), () -> assertEquals(entity.ID, siblings.getColumn("ID").get(0)),
                () -> assertEquals(6L, siblings.getColumn("id").get(0)), () -> assertEquals(entity.getId(), siblings.getColumn("id").get(0)));
    }

    @Test
    void extractDataResolvesGenericWrapperAndArrayProperties() {
        final Row blobRow = row(new String[] { "key" }, ByteBuffer.wrap(new byte[] { 3, 4 }));
        final Row listRow = row(new String[] { "keys" }, new ArrayList<>(List.of("a", "b")));
        final String base64 = Strings.base64Encode(new byte[] { 3, 4 });

        assertAll(() -> assertEquals(Optional.of(base64), CassandraExecutor.extractData(result(blobRow), OptionalKeyed.class).getColumn("key").get(0)),
                () -> assertEquals(Optional.of(base64), CassandraExecutor.toEntity(blobRow, OptionalKeyed.class).getKey()),
                () -> assertArrayEquals(new String[] { "a", "b" },
                        (String[]) CassandraExecutor.extractData(result(listRow), TextArrayKeyed.class).getColumn("keys").get(0)));
    }

    @Test
    void extractDataConvertsColumnsOfGenericSuperclassProperties() throws Exception {
        final Row blobRow = row(new String[] { "key" }, ByteBuffer.wrap(new byte[] { 3, 4 }));
        final Row inetRow = row(new String[] { "key" }, InetAddress.getByName("10.0.0.2"));

        assertAll(
                () -> assertArrayEquals(new byte[] { 3, 4 }, (byte[]) CassandraExecutor.extractData(result(blobRow), BytesKeyed.class).getColumn("key").get(0)),
                () -> assertArrayEquals(new byte[] { 3, 4 }, CassandraExecutor.toEntity(blobRow, BytesKeyed.class).getKey()),
                () -> assertEquals("10.0.0.2", CassandraExecutor.extractData(result(inetRow), TextKeyed.class).getColumn("key").get(0)),
                () -> assertEquals("10.0.0.2", CassandraExecutor.toEntity(inetRow, TextKeyed.class).getKey()));
    }

    @Test
    void extractDataConvertsABlobForTheWrapperTypeThePropertyDeclares() {
        final ByteBuffer buffer = ByteBuffer.wrap(BYTES);
        final List<Executable> checks = new ArrayList<>();

        for (final Class<?> beanClass : new Class<?>[] { GenericTextWrapper.class, RawGetterWrapper.class }) {
            checks.add(() -> assertEquals(List.of(Optional.of(BASE64)), CassandraExecutor.extractData(rows(DataType.blob(), buffer), beanClass).getColumn("v"),
                    beanClass.getSimpleName()));
        }

        checks.add(() -> assertBlobRejected(() -> CassandraExecutor.extractData(rows(DataType.blob(), buffer), GenericLongWrapper.class),
                "Optional<Long> via Base<Long>"));
        checks.add(() -> assertEquals(Optional.of(BASE64), CassandraExecutor.toEntity(rows(DataType.blob(), buffer).one(), GenericTextWrapper.class).getV()));
        checks.add(() -> assertEquals(List.of(Optional.of(BASE64)),
                CassandraExecutor.extractData(rows(DataType.blob(), buffer), TypedGetterWrapper.class).getColumn("v")));
        assertAll(checks);
    }

    @Test
    void extractDataAndToEntityConvertContainersArraysAndWrappers() throws Exception {
        final Date timestamp = new Date(1_746_094_530_000L);
        final LocalDateTime expectedLdt = LocalDateTime.ofInstant(timestamp.toInstant(), ZoneId.systemDefault());
        final InetAddress expectedInet = InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 });

        final String[] names = { "longList", "longMap", "longArray", "createdAt", "host", "holderList" };
        final DataType[] types = { DataType.list(DataType.cint()), DataType.map(DataType.text(), DataType.cint()), DataType.list(DataType.cint()),
                DataType.timestamp(), DataType.inet(), DataType.list(DataType.cint()) };
        final Object[][] rowValues = { { List.of(10, 20), Map.of("k", 30), List.of(40, 50), timestamp, expectedInet, List.of(60) } };

        final Dataset dataset = CassandraExecutor.extractData(rows(names, types, rowValues), RichTargetBean.class);
        assertEquals(List.of(10L, 20L), dataset.getColumn("longList").get(0));
        assertInstanceOf(Long.class, ((List<?>) dataset.getColumn("longList").get(0)).get(0));
        assertEquals(Map.of("k", 30L), dataset.getColumn("longMap").get(0));
        assertArrayEquals(new Long[] { 40L, 50L }, (Long[]) dataset.getColumn("longArray").get(0));
        assertEquals(Optional.of(expectedLdt), dataset.getColumn("createdAt").get(0));
        assertEquals(Nullable.of("127.0.0.1"), dataset.getColumn("host").get(0));
        assertEquals(Holder.of(List.of(60L)), dataset.getColumn("holderList").get(0));

        final RichTargetBean entity = CassandraExecutor.toEntity(rows(names, types, rowValues).one(), RichTargetBean.class);
        assertEquals(List.of(10L, 20L), entity.getLongList());
        assertEquals(Map.of("k", 30L), entity.getLongMap());
        assertArrayEquals(new Long[] { 40L, 50L }, entity.getLongArray());
        assertEquals(Optional.of(expectedLdt), entity.getCreatedAt());
        assertEquals(Nullable.of("127.0.0.1"), entity.getHost());
        assertEquals(List.of(60L), entity.getHolderList().value());
    }

    @Test
    void extractDataConvertsBlobForParameterizedCollectionPropertyLikeToEntity() {
        final String[] names = { "blobs" };
        final DataType[] types = { DataType.blob() };
        final Object[][] rowValues = { { ByteBuffer.wrap(new byte[] { 1, 2 }) } };

        final List<?> cell = (List<?>) CassandraExecutor.extractData(rows(names, types, rowValues), BlobListBean.class).getColumn("blobs").get(0);
        assertEquals(1, cell.size());
        assertArrayEquals(new byte[] { 1, 2 }, (byte[]) cell.get(0));

        final List<byte[]> entityBlobs = CassandraExecutor.toEntity(rows(names, types, rowValues).one(), BlobListBean.class).getBlobs();
        assertEquals(1, entityBlobs.size());
        assertArrayEquals((byte[]) cell.get(0), entityBlobs.get(0));
    }

    @Test
    void excessivePageSizeIsOnlyAnAllocationHint() {
        final ColumnDefinitions defs = definitions(DataType.text(), "s");
        final ResultSet rows = resultSet(defs, row(defs, "kept"));
        when(rows.getAvailableWithoutFetching()).thenReturn(Integer.MAX_VALUE);

        assertEquals("kept", CassandraExecutor.extractData(rows, SimpleTextBean.class).getColumn("s").getFirst());
        assertEquals("kept", CassandraExecutor.toList(rows, SimpleTextBean.class).getFirst().getS());
    }

    // ---- toList & row-class contracts ----

    @Test
    void nestedRowsKeepTheirRequestedMapListAndArrayShapes() {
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
    void scalarMappingConvertsValuesAndRejectsMultipleColumns() {
        assertEquals(Arrays.asList(null, "7", "8"), CassandraExecutor.toList(
                result(row(new String[] { "value" }, (Object) null), row(new String[] { "value" }, 7L), row(new String[] { "value" }, 8L)), String.class));
        assertEquals(List.of(7L, 8L), CassandraExecutor.toList(result(row(new String[] { "value" }, 7L), row(new String[] { "value" }, 8L)), Long.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(result(row(new String[] { "a", "b" }, 1L, 2L)), Long.class));
        assertArrayEquals(new String[] { "7", "8" }, CassandraExecutor.toList(result(row(new String[] { "a", "b" }, 7L, 8L)), String[].class).getFirst());
    }

    @Test
    void scalarMappingChecksEachDecodedValueRatherThanCachingTheFirstRuntimeType() {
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
    void widerRowTargetKeepsTheRowsWithoutExposingTheDriversTypedList() {
        final ResultSet rs = mock(ResultSet.class);
        final Row row = mock(Row.class);
        final List<Row> rows = new ArrayList<>(List.of(row));
        when(rs.all()).thenReturn(rows);
        when(rs.iterator()).thenAnswer(invocation -> rows.iterator());

        final List<Object> result = CassandraExecutor.toList(rs, Object.class);
        assertSame(row, result.getFirst());
        result.set(0, "a caller may write any object");
        assertEquals(List.of(row), rows);
        verify(rs, never()).all();
        verify(rs, never()).getColumnDefinitions();
    }

    @Test
    @SuppressWarnings("rawtypes")
    void rawRowTargetReturnsTheDriverAllListEvenWhenEmpty() {
        final ResultSet empty = mock(ResultSet.class);
        final ColumnDefinitions metadata = mock(ColumnDefinitions.class);
        when(empty.getColumnDefinitions()).thenReturn(metadata);
        when(empty.all()).thenReturn(Collections.emptyList());
        when(empty.iterator()).thenAnswer(invocation -> Collections.emptyIterator());

        assertSame(Collections.emptyList(), CassandraExecutor.toList(empty, Row.class));

        final List<Map> maps = CassandraExecutor.toList(empty, Map.class);
        maps.add(Map.of());
        assertEquals(1, maps.size());
    }

    @Test
    @SuppressWarnings("rawtypes")
    void arrayBlockingQueueRowClass() {
        final Row row = row(new String[] { "id", "name" }, 7L, "Ada");

        final List<ArrayBlockingQueue> rows = CassandraExecutor.toList(result(row), ArrayBlockingQueue.class);
        assertEquals(List.of(7L, "Ada"), new ArrayList<>(rows.get(0)));
    }

    @Test
    @SuppressWarnings("rawtypes")
    void arrayBlockingQueueNestedRowComponent() {
        final Row outer = row(new String[] { "nested" }, row(new String[] { "a", "b" }, "x", "y"));
        final ArrayBlockingQueue<?>[] array = CassandraExecutor.toList(result(outer), ArrayBlockingQueue[].class).get(0);
        assertEquals(List.of("x", "y"), new ArrayList<>(array[0]));
    }

    @Test
    void arrayBlockingQueueFindFirst() {
        final Row row = row(new String[] { "id", "name" }, 7L, "Ada");

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.bigint());
            final ResultSet resultSet = result(row);
            when(fixture.session.execute(any(Statement.class))).thenReturn(resultSet);

            final ArrayBlockingQueue<?> first = fixture.executor.findFirst(ArrayBlockingQueue.class, "SELECT id, name FROM t").orElseThrow();
            assertEquals(List.of(7L, "Ada"), new ArrayList<>(first));
        }
    }

    @Test
    @SuppressWarnings("rawtypes")
    void nestedRowColumnRejectedBySortedRowCollectionNamesTheColumn() {
        final Row outer = row(new String[] { "nested" }, row(new String[] { "a" }, "x"));
        final String message = "Column (nested, java.util.ArrayList) is not accepted by the row collection java.util.TreeSet";

        assertAll(() -> {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(result(outer), TreeSet.class));
            assertEquals(message, e.getMessage());
            assertInstanceOf(ClassCastException.class, e.getCause());
        }, () -> {
            try (CassandraTestFixture fixture = new CassandraTestFixture()) {
                fixture.columns(DataType.text());
                final ResultSet resultSet = result(outer);
                when(fixture.session.execute(any(Statement.class))).thenReturn(resultSet);

                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                        () -> fixture.executor.findFirst(TreeSet.class, "SELECT nested FROM t"));
                assertEquals(message, e.getMessage());
                assertInstanceOf(ClassCastException.class, e.getCause());
            }
        }, () -> {
            final List<ArrayList> rows = CassandraExecutor.toList(result(outer), ArrayList.class);
            assertEquals(List.of(List.of(List.of("x"))), rows);
        });
    }

    @Test
    void nullColumnIntoArrayBlockingQueueRowNamesTheColumn() {
        final Row row = row(new String[] { "id", "name" }, 7L, null);

        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(result(row), ArrayBlockingQueue.class));

        assertEquals("Column (name, null) is not accepted by the row collection java.util.concurrent.ArrayBlockingQueue", e.getMessage());
        assertInstanceOf(NullPointerException.class, e.getCause());
    }

    @Test
    void abstractMapFactoryIsDeferredUntilTheFirstRow() {
        final ColumnDefinitions columns = definitions(DataType.text(), "id");
        assertEquals(List.of(), CassandraExecutor.toList(resultSet(columns), AbstractRowMap.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(resultSet(columns, row(columns, "1")), AbstractRowMap.class));

        final ResultSet rows = resultSet(columns, row(columns, "1"), row(columns, "2"));
        assertEquals(List.of(Map.of("id", "1"), Map.of("id", "2")), CassandraExecutor.toList(rows, LinkedHashMap.class));
    }

    @Test
    void sequencedAndImmutableRowsRetainColumnOrderAndRejectDuplicateInverseKeys() {
        final ColumnDefinitions columns = definitions(DataType.text(), "z", "a", "m");
        final Row row = row(columns, "third", "first", "third");
        final Map<?, ?> ordered = CassandraExecutor.toList(resultSet(columns, row), SequencedMap.class).getFirst();
        assertEquals(List.of("z", "a", "m"), List.copyOf(ordered.keySet()));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(resultSet(columns, row), ImmutableBiMap.class));

        for (final Class<?> rowClass : List.of(SequencedCollection.class, SequencedSet.class, ImmutableCollection.class, CopyOnWriteArrayList.class,
                CopyOnWriteArraySet.class)) {
            final Object result = CassandraExecutor.toList(resultSet(columns, row), rowClass).getFirst();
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
        final Row row = row(new String[] { "id", "name" }, 7L, "Ada");
        final List<Executable> checks = new ArrayList<>();

        for (final Class<?> rowClass : new Class<?>[] { ImmutableMap.class, ImmutableSortedMap.class, ImmutableBiMap.class, SequencedMap.class,
                ImmutableList.class, ImmutableSet.class }) {
            checks.add(() -> {
                final Object mapped = CassandraExecutor.toList(result(row), rowClass).get(0);
                assertInstanceOf(rowClass, mapped, rowClass.getName());
                assertEquals(Map.class.isAssignableFrom(rowClass) ? Map.of("id", 7L, "name", "Ada")
                        : rowClass == ImmutableSet.class ? Set.of(7L, "Ada") : List.of(7L, "Ada"), mapped);
            });
        }

        checks.add(() -> {
            final Dataset dataset = CassandraExecutor.extractData(result(row(new String[] { "nested" }, row(new String[] { "value" }, "Ada"))),
                    ImmutableHolder.class);
            assertInstanceOf(ImmutableMap.class, dataset.getColumn("nested").get(0));
        });

        final ProtocolVersion v4 = ProtocolVersion.V4;
        checks.add(() -> {
            final UDTCodec<ImmutableList> listCodec = UDTCodec.create(userType(new CodecRegistry(), "text_holder", "v", DataType.text()), ImmutableList.class);
            final Object list = listCodec.deserialize(listCodec.serialize(ImmutableList.of("x"), v4), v4);
            assertInstanceOf(ImmutableList.class, list);
            assertEquals(List.of("x"), list);
        });
        checks.add(() -> {
            final UDTCodec<ImmutableMap> mapCodec = UDTCodec.create(userType(new CodecRegistry(), "text_holder", "v", DataType.text()), ImmutableMap.class);
            final Object map = mapCodec.deserialize(mapCodec.serialize(ImmutableMap.of("v", "x"), v4), v4);
            assertInstanceOf(ImmutableMap.class, map);
            assertEquals(Map.of("v", "x"), map);
        });

        checks.add(() -> assertEquals(LinkedHashMap.class, CassandraExecutor.toList(result(row), LinkedHashMap.class).get(0).getClass()));
        checks.add(() -> assertEquals(ArrayList.class, CassandraExecutor.toList(result(row), List.class).get(0).getClass()));

        assertAll(checks);
    }

    @Test
    void aNestedRowReadIntoAnImmutableCollectionTypeIsOfThatType() {
        final Row nested = row(new String[] { "id", "name" }, 7L, "Ada");

        assertAll(() -> {
            final Dataset dataset = CassandraExecutor.extractData(result(row(new String[] { "list" }, nested)), ImmutableCollectionHolder.class);
            assertInstanceOf(ImmutableList.class, dataset.getColumn("list").get(0));
            assertEquals(List.of(7L, "Ada"), dataset.getColumn("list").get(0));
        }, () -> {
            final ImmutableCollectionHolder holder = CassandraExecutor.toEntity(row(new String[] { "set" }, nested), ImmutableCollectionHolder.class);
            assertInstanceOf(ImmutableSet.class, holder.getSet());
            assertEquals(Set.of(7L, "Ada"), holder.getSet());
        }, () -> assertEquals(ArrayList.class,
                CassandraExecutor.toEntity(row(new String[] { "plain" }, nested), ImmutableCollectionHolder.class).getPlain().getClass()));
    }

    @Test
    void aRowClassTheStandInCannotBecomeFailsWithIllegalArgumentException() {
        final Row row = row(new String[] { "id", "name" }, 7L, "Ada");
        final ResultSet rows = result(row);

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(rows, EnumMap.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(rows, AbstractQueue.class)), () -> {
                    try (CassandraTestFixture fixture = new CassandraTestFixture()) {
                        when(fixture.session.execute(any(Statement.class))).thenReturn(rows);
                        assertThrows(IllegalArgumentException.class, () -> fixture.executor.findFirst(EnumMap.class, "SELECT id, name FROM t"));
                        assertThrows(IllegalArgumentException.class, () -> fixture.executor.findFirst(AbstractQueue.class, "SELECT id, name FROM t"));
                    }
                }, () -> assertEquals(LinkedList.class, CassandraExecutor.toList(rows, LinkedList.class).get(0).getClass()));
    }

    @Test
    void toMapPropagatesColumnDecodingFailure() {
        final Row row = mock(Row.class);
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);
        when(row.getColumnDefinitions()).thenReturn(columns);
        when(columns.size()).thenReturn(1);
        when(columns.getName(0)).thenReturn("payload");
        final IllegalStateException failure = new IllegalStateException("column codec failed");
        when(row.getObject(0)).thenThrow(failure);

        assertSame(failure, assertThrows(IllegalStateException.class, () -> CassandraExecutor.toMap(row)));
        assertSame(failure, assertThrows(IllegalStateException.class, () -> CassandraExecutor.toMap(row, HashMap::new)));
    }

    @Test
    void toEntityRejectsEveryMapTypeWithIllegalArgumentException() {
        final Row row = row(new String[] { "name" }, "Ada");

        assertAll(() -> {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(row, EntityMap.class));
            assertTrue(e.getMessage().contains("toMap"), e.getMessage());
        }, () -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(row, LinkedHashMap.class)),
                () -> assertEquals(Map.of("name", "Ada"), CassandraExecutor.toList(result(row), EntityMap.class).get(0)),
                () -> assertEquals(EntityMap.class, CassandraExecutor.toList(result(row), EntityMap.class).get(0).getClass()));
    }

    // ---- Row mappers & metadata changes ----

    @Test
    void customStreamingMapperReceivesTheResultMetadataAndEachRow() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.bigint());
            final Row first = row(new String[] { "name" }, "Ada");
            final Row second = row(new String[] { "name" }, "Grace");
            final ResultSet rows = result(first, second);
            when(fixture.session.execute(any(Statement.class))).thenReturn(rows);
            final BiFunction<ColumnDefinitions, Row, String> mapper = (metadata, r) -> {
                assertSame(r.getColumnDefinitions(), metadata);
                return (String) r.getObject(0);
            };
            try (var values = fixture.executor.stream(new SimpleStatement("SELECT name FROM items"), mapper)) {
                assertEquals(List.of("Ada", "Grace"), values.toList());
            }
            try (var values = fixture.executor.stream("SELECT name FROM items", mapper)) {
                assertEquals(List.of("Ada", "Grace"), values.toList());
            }
        }
    }

    @Test
    void biFunctionRowMapperGetsEachRowsOwnDefinitions() {
        final Row first = row(idNameDefinitions("id", "name"), 1, "a");
        final Row second = row(idNameDefinitions("name", "id"), "b", 2);

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            final Function<Row, ColumnDefinitions> mapper = fixture.executor.createRowMapper((definitions, r) -> definitions);

            assertSame(first.getColumnDefinitions(), mapper.apply(first));
            assertSame(second.getColumnDefinitions(), mapper.apply(second));
        }
    }

    @Test
    void beanRowMapperReadsARowWithOtherDefinitionsByItsOwn() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            final Function<Row, IdName> mapper = fixture.executor.createRowMapper(IdName.class);
            final ColumnDefinitions idFirst = definitions(new String[] { "id", "name" }, new DataType[] { DataType.cint(), DataType.text() });
            final ColumnDefinitions nameFirst = definitions(new String[] { "name", "id" }, new DataType[] { DataType.text(), DataType.cint() });
            final ColumnDefinitions nameOnly = definitions(new String[] { "name" }, new DataType[] { DataType.text() });

            final IdName first = mapper.apply(row(idFirst, 1, "Ada"));
            assertEquals(1, first.getId());
            assertEquals("Ada", first.getName());

            final IdName reordered = mapper.apply(row(nameFirst, "Grace", 2));
            assertEquals(2, reordered.getId());
            assertEquals("Grace", reordered.getName());

            final IdName fewer = mapper.apply(row(nameOnly, "Linus"));
            assertEquals(0, fewer.getId());
            assertEquals("Linus", fewer.getName());

            final IdName again = mapper.apply(row(idFirst, 3, "Barbara"));
            assertEquals(3, again.getId());
            assertEquals("Barbara", again.getName());
        }
    }

    @Test
    @SuppressWarnings("rawtypes")
    void mapRowMapperReadsARowWithOtherColumnDefinitionsByItsOwnDefinitions() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            final Function<Row, Map> mapper = fixture.executor.createRowMapper(Map.class);
            final Row first = rows(new String[] { "id", "name" }, new DataType[] { DataType.cint(), DataType.text() }, new Object[][] { { 1, "Ada" } }).one();
            final Row reordered = rows(new String[] { "name", "id" }, new DataType[] { DataType.text(), DataType.cint() }, new Object[][] { { "Grace", 2 } })
                    .one();
            final Row fewer = rows(new String[] { "id" }, new DataType[] { DataType.cint() }, new Object[][] { { 3 } }).one();

            assertEquals(Map.of("id", 1, "name", "Ada"), mapper.apply(first));
            assertEquals(Map.of("id", 2, "name", "Grace"), mapper.apply(reordered));
            assertEquals(Map.of("id", 3), mapper.apply(fewer));
            assertEquals(Map.of("id", 1, "name", "Ada"), mapper.apply(first));
        }
    }

    @Test
    @SuppressWarnings("rawtypes")
    void arrayAndCollectionRowMappersReadARowWithOtherColumnDefinitionsByItsOwnDefinitions() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            final Row first = rows(new String[] { "id", "name" }, new DataType[] { DataType.cint(), DataType.text() }, new Object[][] { { 1, "Ada" } }).one();
            final Row fewer = rows(new String[] { "id" }, new DataType[] { DataType.cint() }, new Object[][] { { 3 } }).one();
            final Row more = rows(new String[] { "name", "id", "email" }, new DataType[] { DataType.text(), DataType.cint(), DataType.text() },
                    new Object[][] { { "Grace", 2, "g@x" } }).one();

            final Function<Row, Object[]> arrayMapper = fixture.executor.createRowMapper(Object[].class);
            assertArrayEquals(new Object[] { 1, "Ada" }, arrayMapper.apply(first));
            assertArrayEquals(new Object[] { 3 }, arrayMapper.apply(fewer));
            assertArrayEquals(new Object[] { "Grace", 2, "g@x" }, arrayMapper.apply(more));
            assertArrayEquals(new Object[] { 1, "Ada" }, arrayMapper.apply(first));

            final Function<Row, List> listMapper = fixture.executor.createRowMapper(List.class);
            assertEquals(List.of(1, "Ada"), listMapper.apply(first));
            assertEquals(List.of(3), listMapper.apply(fewer));
            assertEquals(List.of("Grace", 2, "g@x"), listMapper.apply(more));
            assertEquals(List.of(1, "Ada"), listMapper.apply(first));
        }
    }

    @Test
    void singleValueRowMapperReadsARowWithOtherColumnDefinitionsByItsOwnDefinitions() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            final LocalTime time = LocalTime.of(1, 2, 3);
            final Row timeRow = rows(new String[] { "t" }, new DataType[] { DataType.time() }, new Object[][] { { time.toNanoOfDay() } }).one();
            final long millis = 3_723_000L;
            final Row bigintRow = rows(new String[] { "n" }, new DataType[] { DataType.bigint() }, new Object[][] { { millis } }).one();
            final Row twoColumns = rows(new String[] { "t", "n" }, new DataType[] { DataType.time(), DataType.bigint() },
                    new Object[][] { { time.toNanoOfDay(), millis } }).one();

            final Function<Row, LocalTime> mapper = fixture.executor.createRowMapper(LocalTime.class);
            final LocalTime ownDefinitions = fixture.executor.createRowMapper(LocalTime.class).apply(bigintRow);

            assertEquals(time, mapper.apply(timeRow));
            assertTrue(!LocalTime.ofNanoOfDay(millis).equals(ownDefinitions), String.valueOf(ownDefinitions));
            assertEquals(ownDefinitions, mapper.apply(bigintRow));
            assertThrows(IllegalArgumentException.class, () -> mapper.apply(twoColumns));
            assertEquals(time, mapper.apply(timeRow));
        }
    }

    @Test
    void selectedPropertyQueriesMapConsistentlyThroughSyncAndAsyncFacades() throws Exception {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.bigint(), "id");
            final ResultSet rows = result(row(new String[] { "name" }, "Ada"));
            when(fixture.session.execute(any(Statement.class))).thenReturn(rows);
            final ResultSetFuture future = mock(ResultSetFuture.class);
            when(future.get()).thenReturn(rows);
            when(fixture.session.executeAsync(any(Statement.class))).thenReturn(future);
            final var condition = Filters.eq("id", 7L);
            assertEquals("Ada", fixture.executor.gett(Child.class, List.of("name"), condition).getName());
            final var async = fixture.executor.async();
            assertSame(fixture.executor, async.sync());
            assertEquals("Ada", async.gett(Child.class, List.of("name"), condition).get().getName());
            assertEquals(List.of("Ada"), async.query(Child.class, List.of("name"), condition).get().getColumn("name"));
            try (var stream = async.stream(Child.class, List.of("name"), condition).get()) {
                assertEquals(List.of("Ada"), stream.map(Child::getName).toList());
            }
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.mapper(null));
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.mapper(Child.class));
        }
    }

    // ---- Entity, bean, record & read-only property mapping ----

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
    void timeIsNoDate() {
        final Row row = mock(Row.class);
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);
        when(row.getColumnDefinitions()).thenReturn(columns);
        when(columns.size()).thenReturn(1);
        when(columns.getName(0)).thenReturn("day");
        final LocalTime time = LocalTime.of(1, 2, 3, 456);
        final UserType type = userType(REGISTRY, "event", "day", DataType.time());

        when(columns.getType(0)).thenReturn(DataType.time());
        when(row.getObject(0)).thenReturn(time.toNanoOfDay());
        assertThrows(DateTimeException.class, () -> CassandraExecutor.toEntity(row, Day.class));
        assertThrows(DateTimeException.class, () -> CassandraExecutor.toList(result(row), Day.class));
        assertThrows(DateTimeException.class, () -> CassandraExecutor.extractData(result(row), Day.class));
        assertThrows(DateTimeException.class, () -> CassandraExecutor.toList(result(row), LocalDate.class));

        when(columns.getType(0)).thenReturn(type);
        when(row.getObject(0)).thenReturn(type.newValue().setTime(0, time.toNanoOfDay()));
        assertThrows(DateTimeException.class, () -> CassandraExecutor.toList(result(row), Day.class));

        when(columns.getType(0)).thenReturn(DataType.bigint());
        when(row.getObject(0)).thenReturn(time.toNanoOfDay());
        assertEquals(Instant.ofEpochMilli(time.toNanoOfDay()).atZone(ZoneId.systemDefault()).toLocalDate(),
                CassandraExecutor.toEntity(row, Day.class).getDay());
    }

    @Test
    void getterOnlyInheritedPropertyIsSkippedOnRead() {
        final ColumnDefinitions cols = definitions(DataType.text(), "id", "first", "fullName");
        final Row row = row(cols, 7, "x", "full:x");

        final ReadOnlyEntity entity = CassandraExecutor.toEntity(row, ReadOnlyEntity.class);
        assertEquals(7, entity.getId());
        assertEquals("x", entity.getFirst());

        final UserType userType = userType(new CodecRegistry(), "person_ro", "id", DataType.cint(), "first", DataType.text(), "fullName", DataType.text());
        final UDTCodec<ReadOnlyEntity> codec = UDTCodec.create(userType, ReadOnlyEntity.class);
        final ReadOnlyEntity source = new ReadOnlyEntity();
        source.setId(8);
        source.setFirst("y");

        final ReadOnlyEntity decoded = codec.deserialize(codec.serialize(source, ProtocolVersion.V4), ProtocolVersion.V4);
        assertEquals(8, decoded.getId());
        assertEquals("y", decoded.getFirst());
    }

    @Test
    void accessFieldByMethodGetterOnlyPropertyIsSkippedOnRead() {
        final Row row = row(new String[] { "name", "computed" }, "Ada", "stored");
        final UserType userType = userType(new CodecRegistry(), "accessor_only", "name", DataType.text(), "computed", DataType.text());
        final UDTValue udtValue = userType.newValue().setString(0, "Grace").setString(1, "stored");
        final UDTCodec<AccessorOnly> codec = UDTCodec.create(userType, AccessorOnly.class);

        assertAll(() -> {
            final AccessorOnly entity = CassandraExecutor.toEntity(row, AccessorOnly.class);
            assertEquals("Ada", entity.getName());
            assertEquals("computed", entity.getComputed());
        }, () -> assertEquals("Ada", CassandraExecutor.toList(result(row), AccessorOnly.class).getFirst().getName()), () -> {
            final AccessorOnly decoded = codec.deserialize(udtValue);
            assertEquals("Grace", decoded.getName());
            assertEquals("computed", decoded.getComputed());
        });
    }

    @Test
    void deserializeOnlyReadOnlyPropertyIsSkippedAndSiblingsAreRead() {
        final Row row = row(new String[] { "other", "name" }, "stored", "Ada");
        final UserType userType = userType(new CodecRegistry(), "deserialize_only", "name", DataType.text(), "other", DataType.text());
        final UDTValue udtValue = userType.newValue().setString(0, "Grace").setString(1, "stored");
        final UDTCodec<DeserializeOnlyReadOnly> codec = UDTCodec.create(userType, DeserializeOnlyReadOnly.class);

        assertAll(() -> {
            final DeserializeOnlyReadOnly entity = CassandraExecutor.toEntity(row, DeserializeOnlyReadOnly.class);
            assertEquals("Ada", entity.getName());
            assertEquals("init", entity.getOther());
        }, () -> {
            final DeserializeOnlyReadOnly listed = CassandraExecutor.toList(result(row), DeserializeOnlyReadOnly.class).getFirst();
            assertEquals("Ada", listed.getName());
            assertEquals("init", listed.getOther());
        }, () -> {
            final DeserializeOnlyReadOnly decoded = codec.deserialize(udtValue);
            assertEquals("Grace", decoded.getName());
            assertEquals("init", decoded.getOther());
        });
    }

    @Test
    void computedRecordGettersNeverDecodeUnassignableColumns() {
        final ColumnDefinitions columns = definitions(DataType.text(), "street", "zip", "district.name");
        final Row row = row(columns, "Oak");
        when(row.getObject(1)).thenThrow(new IllegalStateException("computed property"));
        when(row.getObject(2)).thenThrow(new IllegalStateException("computed intermediate"));

        final AddressProjection expected = new AddressProjection("Oak");
        assertEquals(expected, CassandraExecutor.toEntity(row, AddressProjection.class));
        assertEquals(expected, CassandraExecutor.toList(resultSet(columns, row), AddressProjection.class).getFirst());

        final UDTValue value = mock(UDTValue.class);
        when(value.getObject(0)).thenReturn("Oak");
        when(value.getObject(1)).thenThrow(new IllegalStateException("computed field"));
        assertEquals(expected, UDTCodec.create(ADDR, AddressProjection.class).deserialize(value));
    }

    @Test
    void ignoredColumnsNeverInvokeTheirCodecs() {
        final ColumnDefinitions defs = definitions(DataType.text(), "s", "other", "other.value");
        final Row row = row(defs, "kept");
        when(row.getObject(1)).thenThrow(new IllegalStateException("unmapped"));
        when(row.getObject(2)).thenThrow(new IllegalStateException("unmapped path"));

        assertEquals("kept", CassandraExecutor.toEntity(row, SimpleTextBean.class).getS());
        assertEquals("kept", CassandraExecutor.toList(resultSet(defs, row), SimpleTextBean.class).getFirst().getS());
    }

    @Test
    void caseFoldedColumnFillsTheAnnotatedProperty() {
        final SharpFoldAlias entity = CassandraExecutor.toEntity(row(definitions((DataType) null, "STRASSE"), "Ada"), SharpFoldAlias.class);

        assertEquals("Ada", entity.getCode());
        assertNull(entity.getStraße());
    }

    // ---- Dotted-path mapping ----

    @Test
    void dottedPathBuilderTargetWritesIntoOneNestedBean() {
        final BuiltPerson person = CassandraExecutor.toEntity(row(new String[] { "id", "address.city", "address.zip" }, "1", "Paris", "75001"),
                BuiltPerson.class);

        assertEquals("1", person.getId());
        assertEquals("Paris", person.getAddress().getCity());
        assertEquals("75001", person.getAddress().getZip());
    }

    @Test
    void dottedPathCopyingGetterKeepsValueOfCreatedBean() {
        final Row row = row(new String[] { "address.city", "address.zip" }, "Paris", "75001");
        final CopyingGetterPerson person = CassandraExecutor.toEntity(row, CopyingGetterPerson.class);

        assertEquals("Paris", person.storedAddress().getCity());
        assertEquals("75001", person.storedAddress().getZip());
    }

    @Test
    void dottedPathCopyingAccessorsKeepEveryValue() {
        final CopyingAccessorsPerson person = CassandraExecutor.toEntity(row(new String[] { "address.city", "address.zip" }, "Paris", "75001"),
                CopyingAccessorsPerson.class);

        assertEquals("Paris", person.storedAddress().getCity());
        assertEquals("75001", person.storedAddress().getZip());
    }

    @Test
    void dottedPathCopyingGettersNestedTwoLevels() {
        final CopyingGetterCompany company = CassandraExecutor.toEntity(row(new String[] { "owner.address.city" }, "Oslo"), CopyingGetterCompany.class);
        assertEquals("Oslo", company.storedOwner().storedAddress().getCity());
    }

    @Test
    void dottedPathCollectionIntermediateLeftWholeToPathSetter() {
        final PlainBookOwner plain = CassandraExecutor.toEntity(row(new String[] { "book.addresses.city" }, "Paris"), PlainBookOwner.class);
        assertEquals(1, plain.getBook().getAddresses().size());
        assertEquals("Paris", plain.getBook().getAddresses().get(0).getCity());

        final List<Address> addresses = CassandraExecutor.toEntity(row(new String[] { "book.addresses.city" }, "Paris"), CopyingGetterBookOwner.class)
                .getBook()
                .getAddresses();
        assertEquals(1, addresses == null ? 0 : addresses.size());
        assertEquals("Paris", addresses.get(0).getCity());
    }

    @Test
    void dottedPathRecordTargetWritesIntoNestedBean() {
        final RecordPerson person = CassandraExecutor.toEntity(row(new String[] { "id", "address.city", "address.zip" }, "1", "Paris", "75001"),
                RecordPerson.class);

        assertEquals("1", person.id());
        assertEquals("Paris", person.address().getCity());
        assertEquals("75001", person.address().getZip());
    }

    @Test
    void dottedPathCopyingSetterKeepsFirstValue() {
        final Row row = row(new String[] { "id", "address.city", "address.zip" }, "1", "Paris", "75001");

        final CopyingPerson person = CassandraExecutor.toEntity(row, CopyingPerson.class);
        assertEquals("1", person.getId());
        assertEquals("Paris", person.getAddress().getCity());
        assertEquals("75001", person.getAddress().getZip());

        final CopyingPerson listed = CassandraExecutor.toList(result(row), CopyingPerson.class).get(0);
        assertEquals("Paris", listed.getAddress().getCity());
        assertEquals("75001", listed.getAddress().getZip());
    }

    @Test
    void dottedPathTwoCopyingLevelsKeepsEveryValue() {
        final Row row = row(new String[] { "owner.id", "owner.address.city", "owner.address.zip" }, "7", "Lyon", "69001");
        final CopyingCompany company = CassandraExecutor.toEntity(row, CopyingCompany.class);

        assertEquals("7", company.getOwner().getId());
        assertEquals("Lyon", company.getOwner().getAddress().getCity());
        assertEquals("69001", company.getOwner().getAddress().getZip());
    }

    @Test
    void dottedPathPlainSetterUnchanged() {
        final Row row = row(new String[] { "address.city", "address.zip", "address.unknown", "unknown.path" }, "Paris", "75001", "x", "y");
        final PlainPerson person = CassandraExecutor.toEntity(row, PlainPerson.class);

        assertEquals("Paris", person.getAddress().getCity());
        assertEquals("75001", person.getAddress().getZip());
    }

    @Test
    void dottedPathUnresolvablePathDoesNotCreateIntermediate() {
        final Row row = row(new String[] { "address.unknown" }, "x");
        assertNull(CassandraExecutor.toEntity(row, PlainPerson.class).getAddress());
    }

    @Test
    void dottedColumnsThroughCollectionPopulateOneElementIncludingBuilders() {
        final Row row = row(new String[] { "towns.city", "towns.country" }, "Paris", "France");

        assertAll(() -> {
            final List<Town> towns = CassandraExecutor.toEntity(row, TownBook.class).getTowns();
            assertEquals(1, towns.size());
            assertEquals("Paris", towns.get(0).getCity());
        }, () -> {
            final List<Town> towns = CassandraExecutor.toEntity(row, PrefilledTownBook.class).getTowns();
            assertEquals(2, towns.size());
            assertEquals("Paris", towns.get(0).getCity());
            assertEquals("Oslo", towns.get(1).getCity());
        }, () -> {
            final List<Town> towns = CassandraExecutor.toEntity(row, EmptyTownBook.class).getTowns();
            assertEquals(1, towns.size());
            assertEquals("Paris", towns.get(0).getCity());
        }, () -> {
            final List<Town> towns = CassandraExecutor.toEntity(row, BuiltTownBook.class).getTowns();
            assertEquals(1, towns.size());
            assertEquals("Paris", towns.getFirst().getCity());
            assertEquals("France", towns.getFirst().getCountry());

            final BuiltTownBook repeated = CassandraExecutor.toList(result(row), BuiltTownBook.class).getFirst();
            assertEquals("Paris", repeated.getTowns().getFirst().getCity());
            assertEquals("France", repeated.getTowns().getFirst().getCountry());
        });
    }

    @Test
    void nestedPathColumnsConvertForTheLastPropertyAsTopLevelColumnsDo() throws UnknownHostException {
        final InetAddress v4 = InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 });
        final LocalTime clock = LocalTime.of(1, 2, 3, 456_789_000);

        assertAll(() -> assertEquals("127.0.0.1", readNestedLeaf("nested.host", DataType.inet(), v4).getNested().getHost()),
                () -> assertEquals(DAY.atStartOfDay(), readNestedLeaf("nested.local", DataType.date(), DATE).getNested().getLocal()),
                () -> assertEquals(OffsetTime.ofInstant(TIMESTAMP.toInstant(), ZoneId.systemDefault()),
                        readNestedLeaf("nested.offsetClock", DataType.timestamp(), TIMESTAMP).getNested().getOffsetClock()),
                () -> assertEquals(clock, readNestedLeaf("nested.clock", DataType.time(), clock.toNanoOfDay()).getNested().getClock()),
                () -> assertArrayEquals(new byte[] { 1, 2, 3 },
                        readNestedLeaf("nested.blob", DataType.blob(), ByteBuffer.wrap(new byte[] { 1, 2, 3 })).getNested().getBlob()),
                () -> assertEquals("127.0.0.1", readNestedLeaf("preset.host", DataType.inet(), v4).getPreset().getHost()));
    }

    @Test
    void nestedPathColumnsKeepTheirOtherBehavior() throws UnknownHostException {
        final InetAddress v4 = InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 });

        assertAll(() -> assertEquals("n", readNestedLeaf("nested.name", DataType.text(), "n").getNested().getName()),
                () -> assertEquals(7, readNestedLeaf("nested.count", DataType.cint(), 7).getNested().getCount()),
                () -> assertEquals(7, readNestedLeaf("nested.count", DataType.bigint(), 7L).getNested().getCount()),
                () -> assertNull(readNestedLeaf("nested.host", DataType.inet(), null).getNested().getHost()),
                () -> assertNull(readNestedLeaf("nested.nope", DataType.text(), "x").getNested()),
                () -> assertNull(readNestedLeaf("nested.computed", DataType.timestamp(), TIMESTAMP).getNested()),
                () -> assertNull(readNestedLeaf("fixed.host", DataType.inet(), v4).getFixed()));
    }

    // ---- Container, array, wrapper & JSON property mapping ----

    @Test
    void alreadyDecodedTimeKeysInUdtFieldsKeepTheirPrecision() {
        final LocalTime time = LocalTime.of(1, 2, 3, 456_789_123);
        final UserType type = userType(REGISTRY, "event", "visits", DataType.map(DataType.time(), ADDR));
        final UDTValue event = mock(UDTValue.class);
        when(event.getType()).thenReturn(type);
        when(event.getObject(0)).thenReturn(Map.of(time, new Street("Main")));
        final String text = CassandraExecutor.toEntity(row(new String[] { "event" }, event), TextFields.class).event().get("visits");
        assertEquals("{\"01:02:03.456789123\": {\"street\": \"Main\"}}", text);
    }

    @Test
    void customCodecBeansInNestedArraysUseTheirOwnFieldsForText() {
        final Row row = row(new String[] { "places" }, List.of((Object) new Street[] { new Street("Main") }));
        when(row.getColumnDefinitions().getType(0)).thenReturn(DataType.list(DataType.list(ADDR)));
        assertEquals("[[{\"street\": \"Main\"}]]", CassandraExecutor.toList(result(row), String.class).getFirst());
    }

    @Test
    void udtListWithAnEmptySlotRetainsItsCqlLiteralInText() {
        final UDTValue address = addr("Main", 123);
        final Row row = row(new String[] { "places" }, Arrays.asList(null, address));
        when(row.getColumnDefinitions().getType(0)).thenReturn(DataType.list(ADDR));
        assertEquals("[NULL," + address + "]", CassandraExecutor.toList(result(row), String.class).getFirst());
    }

    @Test
    void mutableTextReceivesTheSameCqlLiteralAsAString() {
        final UDTValue address = addr("Main", 123);
        final Row row = row(new String[] { "place" }, address);
        when(row.getColumnDefinitions().getType(0)).thenReturn(ADDR);
        assertEquals(address.toString(), CassandraExecutor.toList(result(row), StringBuilder[].class).getFirst()[0].toString());
    }

    @Test
    void timeCollectionsKeepNanosecondsWhenReadAsArrays() {
        final LocalTime time = LocalTime.of(12, 34, 56, 123_456_789);
        final Row row = row(new String[] { "times" }, List.of(0L, time.toNanoOfDay()));
        when(row.getColumnDefinitions().getType(0)).thenReturn(DataType.list(DataType.time()));
        final ResultSet rows = result(row);
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            when(fixture.session.execute(any(Statement.class))).thenReturn(rows);
            assertArrayEquals(new LocalTime[] { LocalTime.MIDNIGHT, time },
                    fixture.executor.queryForSingleValue(LocalTime[].class, "SELECT times FROM t").get());
        }

        assertArrayEquals(new String[] { "00:00", "12:34:56.123456789" }, CassandraExecutor.toList(rows, String[][].class).getFirst()[0]);
        when(row.getObject(0)).thenReturn(new long[] { 0L, time.toNanoOfDay() });
        assertArrayEquals(new LocalTime[] { LocalTime.MIDNIGHT, time }, CassandraExecutor.toList(rows, LocalTime[][].class).getFirst()[0]);
        when(row.getColumnDefinitions().getType(0)).thenReturn(DataType.list(DataType.bigint()));
        assertArrayEquals(new String[] { "0", Long.toString(time.toNanoOfDay()) }, CassandraExecutor.toList(rows, String[][].class).getFirst()[0]);
    }

    @Test
    void singleValueOfAnArrayRowComponentIsConvertedLikeAPropertyOfThatArray() throws Exception {
        final LocalTime time = LocalTime.of(1, 2, 3, 456_789_012);
        final Date timestamp = Date.from(Instant.parse("2020-01-02T03:04:05.678Z"));
        final Object[][] cells = { { DataType.time(), time.toNanoOfDay(), new LocalTime[] { time } },
                { DataType.time(), time.toNanoOfDay(), new String[] { "01:02:03.456789012" } }, { DataType.bigint(), 12L, new Long[] { 12L } },
                { DataType.date(), com.datastax.driver.core.LocalDate.fromYearMonthDay(2020, 1, 2),
                        new LocalDateTime[] { LocalDateTime.of(2020, 1, 2, 0, 0) } },
                { DataType.timestamp(), timestamp, new String[] { "2020-01-02T03:04:05.678Z" } },
                { DataType.inet(), InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 }), new String[] { "127.0.0.1" } },
                { DataType.blob(), new byte[] { 65, 66 }, new ByteBuffer[] { ByteBuffer.wrap(new byte[] { 65, 66 }) } },
                { DataType.blob(), new byte[] { 65, 66 }, new String[] { "QUI=" } }, { DataType.text(), "[1, 2]", new Integer[] { 1, 2 } } };

        for (final Object[] cell : cells) {
            final Row row = row(new String[] { "c" }, cell[1]);
            when(row.getColumnDefinitions().getType(0)).thenReturn((DataType) cell[0]);
            final Object[] expected = (Object[]) cell[2];
            final Object[] read = (Object[]) CassandraExecutor.toList(result(row), expected.getClass().arrayType()).getFirst();
            assertArrayEquals(expected, (Object[]) read[0], () -> cell[0] + " as " + expected.getClass().getSimpleName());
        }
    }

    @Test
    void aCodecSuppliedBlobKeepsItsArrayDimensionEvenWhenEmpty() {
        for (final byte[] bytes : List.of(new byte[] { 65, 66 }, new byte[0])) {
            final Row row = row(new String[] { "blob" }, (Object) bytes);
            assertArrayEquals(new byte[][] { bytes }, CassandraExecutor.toList(result(row), byte[][][].class).getFirst()[0]);
        }
    }

    @Test
    void anArrayThatIsAlreadyAComponentIsTheOnlyElement() {
        final String[] texts = { "1", "2" };
        final Row row = row(new String[] { "a" }, (Object) texts);
        when(row.getColumnDefinitions().getType(0)).thenReturn(DataType.list(DataType.text()));
        final ResultSet rows = result(row);
        assertArrayEquals(new String[][] { texts }, CassandraExecutor.toList(rows, String[][][].class).getFirst()[0]);
        assertArrayEquals(new CharSequence[][] { texts }, CassandraExecutor.toList(rows, CharSequence[][][].class).getFirst()[0]);
        assertArrayEquals(new Integer[][] { { 1 }, { 2 } }, CassandraExecutor.toList(rows, Integer[][][].class).getFirst()[0]);
        when(row.getObject(0)).thenReturn(List.of("1", "2"));
        assertArrayEquals(new String[][] { { "1" }, { "2" } }, CassandraExecutor.toList(rows, String[][][].class).getFirst()[0]);
    }

    @Test
    void blobElementsAreRejectedForNumbersAndDates() {
        final Row row = row(new String[] { "blobs" }, List.of(ByteBuffer.wrap(new byte[] { 65, 66 })));
        when(row.getColumnDefinitions().getType(0)).thenReturn(DataType.list(DataType.blob()));
        final ResultSet rows = result(row);
        assertArrayEquals(new String[] { "QUI=" }, CassandraExecutor.toList(rows, String[][].class).getFirst()[0]);
        for (final Class<?> type : List.of(Integer[][].class, BigDecimal[][].class, Date[][].class, Instant[][].class, int[][].class, long[][].class,
                byte[][].class)) {
            assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(rows, type), type::getSimpleName);
        }
    }

    @Test
    void textColumnDecodesReadableBuffersInNullableAndOptionalLists() {
        final Row source = row(definitions(DataType.text(), "buffers", "wrapped"), "[\"QQ==\", null, \"Qg==\"]", "[\"QQ==\", \"Qg==\"]");
        final BinaryRow binary = CassandraExecutor.toEntity(source, BinaryRow.class);
        final ByteBuffer a = ByteBuffer.wrap(new byte[] { 65 });
        final ByteBuffer b = ByteBuffer.wrap(new byte[] { 66 });

        assertEquals(Arrays.asList(a, null, b), binary.getBuffers());
        assertEquals(List.of(Optional.of(a), Optional.of(b)), binary.getWrapped());
    }

    @Test
    void collectionOfCodecDecodedBytesUsesBase64Text() {
        final Row source = row(definitions(DataType.list(DataType.blob()), "text"), List.of(new byte[] { 65, 66 }, new byte[0]));
        assertEquals("[\"QUI=\", \"\"]", CassandraExecutor.toEntity(source, BinaryRow.class).getText());
    }

    @Test
    void toEntityCopiesEarlierElementsWhenALaterOneConvertsAndReadsANestedRow() {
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

        final ContainerBean entity = CassandraExecutor.toEntity(source, ContainerBean.class);

        assertEquals(List.of("keep", "2"), entity.getLabels());
        assertEquals(Map.of("a", "keep", "b", "2"), entity.getAttributes());
        assertSame(payload, entity.getPayload());
        assertSame(notes, entity.getNotes());
        assertEquals(List.of(List.of("Ada")), entity.getNested());
    }

    @Test
    void typedContainerPropertiesConvertTheirElements() throws Exception {
        final InetAddress v4 = InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 });
        final LocalTime clock = LocalTime.of(1, 2, 3, 456_789_000);
        final LocalDateTime stamp = LocalDateTime.ofInstant(TIMESTAMP.toInstant(), ZoneId.systemDefault());
        final ResultSet result = rows(new String[] { "blobs", "blobTexts", "stamps", "hosts", "days", "clocks", "byName", "nestedBlobs", "hostArray" },
                new DataType[] { DataType.list(DataType.blob()), DataType.list(DataType.blob()), DataType.list(DataType.timestamp()),
                        DataType.set(DataType.inet()), DataType.list(DataType.date()), DataType.list(DataType.time()),
                        DataType.map(DataType.text(), DataType.date()), DataType.list(DataType.list(DataType.blob())), DataType.list(DataType.inet()) },
                new Object[][] { { new ArrayList<>(List.of(ByteBuffer.wrap(new byte[] { 1, 2 }))),
                        new ArrayList<>(List.of(ByteBuffer.wrap(new byte[] { 1, 2 }))), new ArrayList<>(List.of(TIMESTAMP)), new LinkedHashSet<>(List.of(v4)),
                        new ArrayList<>(List.of(DATE)), new ArrayList<>(List.of(clock.toNanoOfDay())), new LinkedHashMap<>(Map.of("a", DATE)),
                        new ArrayList<>(List.of(new ArrayList<>(List.of(ByteBuffer.wrap(new byte[] { 3 }))))), new ArrayList<>(List.of(v4)) } });
        final Bag bag = CassandraExecutor.toEntity(result.one(), Bag.class);
        final ResultSet nested = rows(new String[] { "inner.blobs" }, new DataType[] { DataType.list(DataType.blob()) },
                new Object[][] { { new ArrayList<>(List.of(ByteBuffer.wrap(new byte[] { 4 }))) } });
        final UserType userType = userType(new CodecRegistry(), "bag_udt", "hosts", DataType.set(DataType.inet()), "clocks", DataType.list(DataType.time()));
        final UDTValue raw = userType.newValue().setSet("hosts", Set.of(v4)).setList("clocks", List.of(clock.toNanoOfDay()));
        final Bag decoded = UDTCodec.create(userType, Bag.class)
                .deserialize(TypeCodec.userType(userType).serialize(raw, ProtocolVersion.V4), ProtocolVersion.V4);

        assertAll(() -> assertArrayEquals(new byte[] { 1, 2 }, bag.getBlobs().get(0)), () -> assertEquals(List.of("AQI="), bag.getBlobTexts()),
                () -> assertEquals(List.of(stamp), bag.getStamps()), () -> assertEquals(Set.of("127.0.0.1"), bag.getHosts()),
                () -> assertEquals(LinkedHashSet.class, bag.getHosts().getClass()), () -> assertEquals(List.of(DAY), bag.getDays()),
                () -> assertEquals(List.of(clock), bag.getClocks()), () -> assertEquals(Map.of("a", DAY), bag.getByName()),
                () -> assertArrayEquals(new byte[] { 3 }, bag.getNestedBlobs().get(0).get(0)),
                () -> assertArrayEquals(new String[] { "127.0.0.1" }, bag.getHostArray()),
                () -> assertArrayEquals(new byte[] { 4 }, CassandraExecutor.toEntity(nested.one(), BagHolder.class).getInner().getBlobs().get(0)),
                () -> assertEquals(Set.of("127.0.0.1"), decoded.getHosts()), () -> assertEquals(List.of(clock), decoded.getClocks()));
    }

    @Test
    void containersWhoseElementsFitAreSetUnchangedForMockRows() {
        final List<Object> longs = new ArrayList<>(List.of(1L, 2L));
        final Map<String, Object> raw = new LinkedHashMap<>(Map.of("a", 1L));
        final ResultSet result = rows(new String[] { "longs", "raw", "anyList" },
                new DataType[] { DataType.list(DataType.bigint()), DataType.map(DataType.text(), DataType.bigint()), DataType.list(DataType.blob()) },
                new Object[][] { { longs, raw, new ArrayList<>(List.of(ByteBuffer.wrap(new byte[] { 1 }))) } });
        final SimpleFits fits = CassandraExecutor.toEntity(result.one(), SimpleFits.class);

        assertAll(() -> assertSame(longs, fits.getLongs()), () -> assertSame(raw, fits.getRaw()),
                () -> assertEquals(ByteBuffer.wrap(new byte[] { 1 }), fits.getAnyList().get(0)));
    }

    @Test
    void collectionColumnElementsAreConvertedToTheDeclaredElementType() throws Exception {
        final InetAddress local = InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 });
        final InetAddress other = InetAddress.getByAddress(new byte[] { 10, 0, 0, 2 });
        final Date first = new Date(1_577_934_245_000L);
        final Date second = new Date(1_623_053_350_123L);
        final ProtocolVersion v = ProtocolVersion.V4;
        final ByteBuffer blobs = TypeCodec.list(TypeCodec.blob()).serialize(List.of(ByteBuffer.wrap(BYTES)), v);
        final ByteBuffer hosts = TypeCodec.set(TypeCodec.inet()).serialize(new LinkedHashSet<>(List.of(local, other)), v);
        final ByteBuffer stamps = TypeCodec.list(TypeCodec.timestamp()).serialize(List.of(first, second), v);
        final Map<String, InetAddress> hostMap = new LinkedHashMap<>();
        hostMap.put("a", local);
        hostMap.put("b", other);

        final Containers c = CassandraExecutor.toEntity(driverRow(
                new String[] { "blobs", "blobText", "blobArray", "stamps", "hosts", "sortedHosts", "hostArray", "hostMap", "longs", "nestedStamps" },
                new DataType[] { DataType.list(DataType.blob()), DataType.list(DataType.blob()), DataType.list(DataType.blob()),
                        DataType.list(DataType.timestamp()), DataType.set(DataType.inet()), DataType.set(DataType.inet()), DataType.set(DataType.inet()),
                        DataType.map(DataType.text(), DataType.inet()), DataType.list(DataType.cint()), DataType.list(DataType.list(DataType.timestamp())) },
                blobs, blobs.duplicate(), blobs.duplicate(), stamps, hosts, hosts.duplicate(), hosts.duplicate(),
                TypeCodec.map(TypeCodec.varchar(), TypeCodec.inet()).serialize(hostMap, v), TypeCodec.list(TypeCodec.cint()).serialize(List.of(1, 2), v),
                TypeCodec.list(TypeCodec.list(TypeCodec.timestamp())).serialize(List.of(List.of(first), List.of(second)), v)), Containers.class);
        final LocalDateTime firstLocal = LocalDateTime.ofInstant(first.toInstant(), ZoneId.systemDefault());
        final LocalDateTime secondLocal = LocalDateTime.ofInstant(second.toInstant(), ZoneId.systemDefault());

        assertAll(() -> {
            assertEquals(1, c.blobs.size());
            assertArrayEquals(BYTES, assertInstanceOf(byte[].class, c.blobs.get(0)));
        }, () -> assertEquals(List.of(BASE64), c.blobText), () -> {
            assertEquals(1, c.blobArray.length);
            assertArrayEquals(BYTES, c.blobArray[0]);
        }, () -> assertEquals(List.of(firstLocal, secondLocal), c.stamps), () -> assertEquals(List.of("127.0.0.1", "10.0.0.2"), new ArrayList<>(c.hosts)),
                () -> assertInstanceOf(LinkedHashSet.class, c.hosts), () -> assertEquals(new TreeSet<>(List.of("127.0.0.1", "10.0.0.2")), c.sortedHosts),
                () -> assertInstanceOf(TreeSet.class, c.sortedHosts), () -> assertArrayEquals(new String[] { "127.0.0.1", "10.0.0.2" }, c.hostArray),
                () -> assertEquals(List.of("a", "b"), new ArrayList<>(c.hostMap.keySet())),
                () -> assertEquals(List.of("127.0.0.1", "10.0.0.2"), new ArrayList<>(c.hostMap.values())), () -> assertEquals(List.of(1L, 2L), c.longs),
                () -> assertEquals(List.of(List.of(firstLocal), List.of(secondLocal)), c.nestedStamps));
    }

    @Test
    @SuppressWarnings("rawtypes")
    void nestedPathAndUdtBeanContainerPropertiesConvertTheirElements() throws Exception {
        final InetAddress local = InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 });
        final ContainerHolder holder = CassandraExecutor.toEntity(driverRow(new String[] { "inner.hosts" }, new DataType[] { DataType.set(DataType.inet()) },
                TypeCodec.set(TypeCodec.inet()).serialize(Set.of(local), ProtocolVersion.V4)), ContainerHolder.class);

        final UserType listType = userType(new CodecRegistry(), "blob_list_udt", "v", DataType.list(DataType.blob()));
        final UDTCodec<Map> mapCodec = UDTCodec.create(listType, Map.class);
        final UDTCodec<BlobListField> beanCodec = UDTCodec.create(listType, BlobListField.class);
        final BlobListField decoded = beanCodec.deserialize(mapCodec.serialize(Map.of("v", List.of(ByteBuffer.wrap(BYTES))), ProtocolVersion.V4),
                ProtocolVersion.V4);

        assertAll(() -> assertEquals(Set.of("127.0.0.1"), holder.inner.hosts), () -> {
            assertEquals(1, decoded.v.size());
            assertArrayEquals(BYTES, assertInstanceOf(byte[].class, decoded.v.get(0)));
        });
    }

    @Test
    void containersWhoseElementsFitAreSetUnchangedAndUdtElementsDecode() {
        final List<Object> buffers = new ArrayList<>(List.of(ByteBuffer.wrap(BYTES)));
        final List<Object> dates = new ArrayList<>(List.of(new Date(0)));
        final List<Object> texts = new ArrayList<>(List.of("a"));
        final List<Object> udts = new ArrayList<>(List.of(userType(new CodecRegistry(), "text_elem", "v", DataType.text()).newValue().setString("v", "x")));
        final RichFits fits = CassandraExecutor.toEntity(rows(new String[] { "buffers", "dates", "raw", "objects", "texts", "udts" }, DataType.blob(),
                new Object[][] { { buffers, dates, buffers, dates, texts, udts } }).one(), RichFits.class);

        assertAll(() -> assertSame(buffers, fits.buffers), () -> assertSame(dates, fits.dates), () -> assertSame(buffers, fits.raw),
                () -> assertSame(dates, fits.objects), () -> assertSame(texts, fits.texts),
                () -> assertEquals(List.of("x"), fits.udts.stream().map(TextBean::getV).toList()));
    }

    @Test
    void anElementThatCannotBeConvertedFailsTheRowAsATopLevelValueDoes() {
        final RuntimeException topLevel = assertThrows(RuntimeException.class,
                () -> CassandraExecutor.toEntity(rows(new String[] { "number" }, DataType.text(), new Object[][] { { "abc" } }).one(), NumberHolder.class));
        final RuntimeException element = assertThrows(RuntimeException.class, () -> CassandraExecutor
                .toEntity(rows(new String[] { "numbers" }, DataType.text(), new Object[][] { { new ArrayList<>(List.of("abc")) } }).one(), NumberHolder.class));

        assertEquals(topLevel.getClass(), element.getClass());
    }

    @Test
    void aComparableListFromACustomCodecStillConvertsItsElements() {
        final ComparableList<Integer> source = new ComparableList<>();
        source.add(3);
        final ComparableListRow mapped = CassandraExecutor.toEntity(rows(DataType.list(DataType.cint()), source).one(), ComparableListRow.class);
        assertEquals(Long.valueOf(3), mapped.v.getFirst());
        assertEquals(Integer.valueOf(3), source.getFirst());
    }

    @Test
    void scalarElementsForContainerElementTypesGetTheFullDeclaredType() throws Exception {
        final ProtocolVersion v = ProtocolVersion.V4;
        final Map<String, Integer> counts = new LinkedHashMap<>();
        counts.put("b", 2);
        counts.put("a", 1);

        final NestedElements n = CassandraExecutor.toEntity(driverRow(new String[] { "longLists", "textLists", "longListMap" },
                new DataType[] { DataType.set(DataType.cint()), DataType.set(DataType.bigint()), DataType.map(DataType.text(), DataType.cint()) },
                TypeCodec.set(TypeCodec.cint()).serialize(new LinkedHashSet<>(List.of(3, 1)), v),
                TypeCodec.set(TypeCodec.bigint()).serialize(new LinkedHashSet<>(List.of(3L, 1L)), v),
                TypeCodec.map(TypeCodec.varchar(), TypeCodec.cint()).serialize(counts, v)), NestedElements.class);

        assertAll(() -> assertEquals(List.of(List.of(3L), List.of(1L)), n.longLists), () -> assertInstanceOf(Long.class, n.longLists.get(0).get(0)),
                () -> assertEquals(List.of(List.of("3"), List.of("1")), n.textLists), () -> assertInstanceOf(String.class, n.textLists.get(0).get(0)),
                () -> assertEquals(List.of("b", "a"), new ArrayList<>(n.longListMap.keySet())),
                () -> assertEquals(List.of(List.of(2L), List.of(1L)), new ArrayList<>(n.longListMap.values())),
                () -> assertInstanceOf(Long.class, n.longListMap.get("b").get(0)));
    }

    @Test
    @SuppressWarnings("rawtypes")
    void aBlobReadIntoACollectionPropertyOfAnotherElementTypeHoldsItConverted() {
        final UserType blobType = userType(new CodecRegistry(), "bytes_list_udt", "bytesList", DataType.blob());
        final UDTCodec<Map> mapCodec = UDTCodec.create(blobType, Map.class);
        final UDTCodec<BlobCollections> beanCodec = UDTCodec.create(blobType, BlobCollections.class);

        assertAll(() -> {
            final List<byte[]> bytesList = CassandraExecutor.toEntity(blobRow("bytesList"), BlobCollections.class).getBytesList();
            assertEquals(1, bytesList.size());
            assertArrayEquals(BYTES, bytesList.get(0));
        }, () -> assertEquals(List.of(BASE64), CassandraExecutor.toEntity(blobRow("texts"), BlobCollections.class).texts),
                () -> assertEquals(Set.of(BASE64), CassandraExecutor.toEntity(blobRow("textSet"), BlobCollections.class).textSet),
                () -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(blobRow("longs"), BlobCollections.class)), () -> {
                    final List<byte[]> bytesList = beanCodec.deserialize(mapCodec.serialize(Map.of("bytesList", BYTES), ProtocolVersion.V4), ProtocolVersion.V4)
                            .getBytesList();
                    assertEquals(1, bytesList.size());
                    assertArrayEquals(BYTES, bytesList.get(0));
                }, () -> assertEquals(List.of(BASE64), CassandraExecutor.toEntity(blobRow("nested.texts"), BlobCollectionsHolder.class).nested.texts), () -> {
                    final List<List<byte[]>> nestedBytes = CassandraExecutor.toEntity(rows(new String[] { "nestedBytes" }, DataType.list(DataType.blob()),
                            new Object[][] { { new ArrayList<>(List.of(ByteBuffer.wrap(BYTES))) } }).one(), BlobCollections.class).nestedBytes;
                    assertEquals(1, nestedBytes.size());
                    assertEquals(1, nestedBytes.get(0).size());
                    assertArrayEquals(BYTES, nestedBytes.get(0).get(0));
                }, () -> assertEquals(List.of(ByteBuffer.wrap(BYTES)), CassandraExecutor.toEntity(blobRow("objects"), BlobCollections.class).objects),
                () -> assertEquals(List.of(ByteBuffer.wrap(BYTES)), CassandraExecutor.toEntity(blobRow("buffers"), BlobCollections.class).buffers));
    }

    @Test
    void wrapperElementTypesKeepTheirTypeArguments() throws Exception {
        final ProtocolVersion v = ProtocolVersion.V4;
        final WrapperElements w = CassandraExecutor.toEntity(driverRow(new String[] { "optLongs", "nulStrs", "optMap" },
                new DataType[] { DataType.list(DataType.cint()), DataType.list(DataType.cint()), DataType.map(DataType.text(), DataType.cint()) },
                TypeCodec.list(TypeCodec.cint()).serialize(List.of(7), v), TypeCodec.list(TypeCodec.cint()).serialize(List.of(7), v),
                TypeCodec.map(TypeCodec.varchar(), TypeCodec.cint()).serialize(Map.of("a", 7), v)), WrapperElements.class);

        assertAll(() -> assertInstanceOf(Long.class, w.optLongs.get(0).get()), () -> assertEquals(com.landawn.abacus.util.u.Optional.of(7L), w.optLongs.get(0)),
                () -> assertInstanceOf(Long.class, w.optMap.get("a").get()), () -> assertEquals(Nullable.of("7"), w.nulStrs.get(0)));
    }

    @Test
    void optionalLikePropertiesReadBackTheBlobTheirValueWasBoundFrom() {
        final String[] names = { "id", "data", "bytes", "holder", "text" };
        final Object[] bound;

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.blob(), names);
            final OptionalBlobsEntity entity = new OptionalBlobsEntity();
            entity.setId(1L);
            entity.setData(Optional.of(ByteBuffer.wrap(BYTES)));
            entity.setBytes(Nullable.of(BYTES));
            entity.setHolder(Holder.of(ByteBuffer.wrap(BYTES)));
            entity.setText(com.landawn.abacus.util.u.Optional.of(BASE64));
            fixture.executor.insert(entity);
            bound = fixture.values.get(0);
        }

        final OptionalBlobsEntity read = CassandraExecutor.toEntity(rows(names, DataType.blob(), new Object[][] { bound }).one(), OptionalBlobsEntity.class);
        final OptionalBlobsEntity nulls = CassandraExecutor.toEntity(rows(names, DataType.blob(), new Object[][] { { 1L, null, null, null, null } }).one(),
                OptionalBlobsEntity.class);

        assertAll(() -> assertEquals(1L, bound[0]), () -> assertBuffer(BYTES, bound[1]), () -> assertBuffer(BYTES, bound[2]),
                () -> assertBuffer(BYTES, bound[3]), () -> assertBuffer(BYTES, bound[4]), () -> assertBuffer(BYTES, read.getData().get()),
                () -> assertArrayEquals(BYTES, read.getBytes().get()), () -> assertBuffer(BYTES, read.getHolder().value()),
                () -> assertEquals(com.landawn.abacus.util.u.Optional.of(BASE64), read.getText()), () -> assertEquals(Optional.empty(), nulls.getData()),
                () -> assertEquals(Nullable.empty(), nulls.getBytes()), () -> assertNull(nulls.getHolder().value()),
                () -> assertEquals(com.landawn.abacus.util.u.Optional.empty(), nulls.getText()));
    }

    @Test
    @SuppressWarnings("rawtypes")
    void everyReadPathWrapsTheBlobConvertedToTheDeclaredElementType() {
        final ByteBuffer buffer = ByteBuffer.wrap(BYTES);
        final UserType blobType = userType(new CodecRegistry(), "udt_bytes_opt", "v", DataType.blob());
        final UDTCodec<Map> mapCodec = UDTCodec.create(blobType, Map.class);
        final UDTCodec<UdtOptionalBytes> udtCodec = UDTCodec.create(blobType, UdtOptionalBytes.class);
        final List<Executable> checks = new ArrayList<>();

        checks.add(
                () -> assertBuffer(BYTES, CassandraExecutor.toEntity(rows(new String[] { "nested.data" }, DataType.blob(), new Object[][] { { buffer } }).one(),
                        OptionalBlobsHolder.class).nested.getData().get()));
        checks.add(
                () -> assertArrayEquals(BYTES, udtCodec.deserialize(mapCodec.serialize(Map.of("v", BYTES), ProtocolVersion.V4), ProtocolVersion.V4).v.get()));
        checks.add(() -> {
            final BlobWrapperElements e = CassandraExecutor
                    .toEntity(
                            rows(new String[] { "buffers", "texts" }, DataType.list(DataType.blob()),
                                    new Object[][] { { new ArrayList<>(List.of(buffer)), new ArrayList<>(List.of(buffer)) } }).one(),
                            BlobWrapperElements.class);
            assertSame(buffer, e.buffers.get(0).get());
            assertEquals(Nullable.of(BASE64), e.texts.get(0));
        });
        checks.add(() -> {
            final NestedBlobWrappers n = CassandraExecutor.toEntity(
                    rows(new String[] { "nested", "list", "builder" }, DataType.blob(), new Object[][] { { buffer, buffer, buffer } }).one(),
                    NestedBlobWrappers.class);
            assertArrayEquals(BYTES, n.nested.get().get());
            assertArrayEquals(BYTES, n.list.get().get(0));
            assertInstanceOf(StringBuilder.class, n.builder.get());
            assertEquals(BASE64, n.builder.get().toString());
        });
        checks.add(() -> assertEquals(List.of(Optional.of(BASE64)),
                CassandraExecutor.extractData(rows(DataType.blob(), buffer), OptionalTextBean.class).getColumn("v")));
        checks.add(() -> assertSame(buffer, CassandraExecutor.toList(rows(DataType.blob(), buffer), Optional.class).get(0).get()));
        checks.add(() -> assertSame(buffer, CassandraExecutor.toList(rows(DataType.blob(), buffer), com.landawn.abacus.util.u.Optional.class).get(0).get()));
        checks.add(() -> assertSame(buffer, CassandraExecutor.toList(rows(DataType.blob(), buffer), Nullable.class).get(0).get()));
        checks.add(() -> assertSame(buffer, CassandraExecutor.toList(rows(DataType.blob(), buffer), Holder.class).get(0).value()));
        checks.add(() -> {
            try (CassandraTestFixture fixture = new CassandraTestFixture()) {
                when(fixture.session.execute(any(Statement.class))).thenAnswer(invocation -> rows(DataType.blob(), buffer));
                assertSame(buffer, fixture.executor.queryForSingleValue(Optional.class, QUERY).get().get());
            }
        });

        for (final String property : new String[] { "longs", "optionalInt", "optionalLong" }) {
            checks.add(() -> assertBlobRejected(() -> CassandraExecutor.toEntity(blobRow(property), RejectedBlobWrappers.class), property));
        }

        checks.add(() -> assertBlobRejected(() -> CassandraExecutor.toEntity(
                rows(new String[] { "longList" }, DataType.list(DataType.blob()), new Object[][] { { new ArrayList<>(List.of(buffer)) } }).one(),
                RejectedBlobWrappers.class), "List<Optional<Long>>"));
        checks.add(() -> assertBlobRejected(() -> CassandraExecutor.extractData(rows(DataType.blob(), buffer), OptionalLongBean.class), "Dataset"));
        checks.add(() -> assertBlobRejected(() -> CassandraExecutor.toList(rows(DataType.blob(), buffer), java.util.OptionalInt.class), "OptionalInt.class"));
        assertAll(checks);
    }

    @Test
    @SuppressWarnings("rawtypes")
    void wrapperPropertiesConvertTimeAndTimestampValuesForColumnsAndUdtFields() {
        final LocalTime oneAm = LocalTime.of(1, 0);
        final String[] names = { "nanos" };
        final DataType[] types = { DataType.time() };
        final Object[][] rowValues = { { oneAm.toNanoOfDay() } };

        assertEquals(Optional.of(oneAm), CassandraExecutor.extractData(rows(names, types, rowValues), WrappedTimeBean.class).getColumn("nanos").get(0));
        assertEquals(Optional.of(oneAm), CassandraExecutor.toEntity(rows(names, types, rowValues).one(), WrappedTimeBean.class).getNanos());
        assertEquals(Optional.of(oneAm), CassandraExecutor.toList(rows(names, types, rowValues), WrappedTimeBean.class).get(0).getNanos());

        final CodecRegistry registry = new CodecRegistry();
        final UserType timestampUdt = userType(registry, "ts_opt_udt", "ts", DataType.timestamp());
        final UDTCodec<Map> timestampMapCodec = UDTCodec.create(timestampUdt, Map.class);
        final UDTCodec<UdtTimestampBean> timestampBeanCodec = UDTCodec.create(timestampUdt, UdtTimestampBean.class);
        assertEquals(Optional.of(LocalDateTime.ofInstant(Instant.EPOCH, ZoneId.systemDefault())),
                timestampBeanCodec.deserialize(timestampMapCodec.serialize(Map.of("ts", new Date(0)), ProtocolVersion.V4), ProtocolVersion.V4).getTs());

        final UserType timeUdt = userType(registry, "tm_opt_udt", "ts", DataType.time());
        final UDTCodec<Map> timeMapCodec = UDTCodec.create(timeUdt, Map.class);
        final UDTCodec<UdtTimeBean> timeBeanCodec = UDTCodec.create(timeUdt, UdtTimeBean.class);
        assertEquals(Optional.of(oneAm),
                timeBeanCodec.deserialize(timeMapCodec.serialize(Map.of("ts", oneAm.toNanoOfDay()), ProtocolVersion.V4), ProtocolVersion.V4).getTs());
    }

    @Test
    void intColumnIntoListOfStringPropertyAgreesOnDatasetAndEntityPaths() {
        assertSingleElementColumns("tags", DataType.cint(), 3, List.of("3"));
    }

    @Test
    void timeColumnIntoLocalTimeArrayOrListPropertyIsNanosOfDay() {
        final LocalTime time = LocalTime.of(1, 2, 3, 456_789_000);
        assertSingleElementColumns("times", DataType.time(), time.toNanoOfDay(), new LocalTime[] { time }, "timeList", DataType.time(), time.toNanoOfDay(),
                List.of(time), "time", DataType.time(), time.toNanoOfDay(), time);
    }

    @Test
    void timestampColumnIntoLocalDateTimeOrInstantArrayOrSetPropertyMatchesScalarPath() {
        final Date timestamp = new Date(1_746_094_530_123L);
        final LocalDateTime dateTime = LocalDateTime.ofInstant(timestamp.toInstant(), ZoneId.systemDefault());
        assertSingleElementColumns("stamps", DataType.timestamp(), timestamp, new LocalDateTime[] { dateTime }, "stampSet", DataType.timestamp(), timestamp,
                Set.of(dateTime), "instants", DataType.timestamp(), timestamp, new Instant[] { timestamp.toInstant() }, "stamp", DataType.timestamp(),
                timestamp, dateTime);
    }

    @Test
    void dateInetAndTextColumnsIntoSingleElementContainersMatchScalarPathAndTextIsUnchanged() throws Exception {
        final LocalDate date = LocalDate.of(1, 1, 1);
        final com.datastax.driver.core.LocalDate driverDay = com.datastax.driver.core.LocalDate.fromYearMonthDay(1, 1, 1);
        assertSingleElementColumns("days", DataType.date(), driverDay, new LocalDate[] { date }, "hosts", DataType.inet(),
                InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 }), new String[] { "127.0.0.1" }, "day", DataType.date(), driverDay, date, "texts",
                DataType.text(), "solo", List.of("solo"));
    }

    @Test
    void blobColumnIntoTypedArrayPropertyIsRejectedAsDocumented() {
        final ByteBuffer blob = ByteBuffer.wrap(new byte[] { 1, 2 });
        final Object[] typed = readUdtContainerBothWays("strArr", DataType.blob(), blob);
        final Object[] untyped = readUdtContainerBothWays("objArr", DataType.blob(), blob);

        assertEquals(IllegalArgumentException.class, typed[0]);
        assertEquals(IllegalArgumentException.class, typed[1]);
        assertArrayEquals(new Object[] { blob }, (Object[]) untyped[0]);
        assertArrayEquals(new Object[] { blob }, (Object[]) untyped[1]);
    }

    @Test
    void arrayDriverValueIntoCollectionPropertyConvertsElementWise() {
        final String[] names = { "nums" };
        final DataType[] types = { DataType.list(DataType.cint()) };
        final Object[][] rowValues = { { new int[] { 1, 2 } } };

        assertEquals(List.of(1, 2), CassandraExecutor.extractData(rows(names, types, rowValues), IntListBean.class).getColumn("nums").get(0));
        assertEquals(List.of(1, 2), CassandraExecutor.toEntity(rows(names, types, rowValues).one(), IntListBean.class).getNums());

        final Object[] strings = readUdtContainerBothWays("listStr", DataType.list(DataType.text()), new String[] { "a", "b" });
        assertEquals(List.of("a", "b"), strings[0]);
        assertEquals(List.of("a", "b"), strings[1]);
    }

    @Test
    void arrayDriverValueGetsTheCollectionElementRulesAndByteArrayStaysOneBlob() {
        final long nanos = 3_723_000_000_123L;
        final LocalTime time = LocalTime.ofNanoOfDay(nanos);
        final DataType timeList = DataType.list(DataType.time());

        assertArrayTargetBothWays(List.of(time), "times", timeList, new long[] { nanos });
        assertArrayTargetBothWays(List.of(time), "times", timeList, List.of(nanos));
        assertArrayTargetBothWays(new LinkedHashSet<>(List.of(1, 2)), "intSet", DataType.set(DataType.cint()), new int[] { 1, 2, 1 });
        assertArrayTargetBothWays(new Integer[] { 1, 2 }, "intArr", DataType.list(DataType.cint()), new int[] { 1, 2 });
        assertArrayTargetBothWays(new String[] { "1", "2" }, "strArr", DataType.list(DataType.cint()), new int[] { 1, 2 });
        assertArrayTargetBothWays(new String[] { "a", "b" }, "strArr", DataType.list(DataType.text()), new String[] { "a", "b" });
        assertArrayTargetBothWays(List.of("a", "b"), "strList", DataType.list(DataType.text()), new String[] { "a", "b" });
        assertArrayTargetBothWays(List.of("1", "2"), "strList", DataType.list(DataType.cint()), new int[] { 1, 2 });
        assertArrayTargetBothWays(List.of(1L, 2L), "longList", DataType.list(DataType.bigint()), new long[] { 1, 2 });

        final byte[] bytes = { 1, 2 };

        for (final Object read : readArrayTargetBothWays("blobs", DataType.blob(), bytes)) {
            assertInstanceOf(List.class, read, String.valueOf(read));
            assertEquals(1, ((List<?>) read).size(), String.valueOf(read));
            assertArrayEquals(bytes, (byte[]) ((List<?>) read).get(0));
        }

        for (final Object read : readArrayTargetBothWays("bufs", DataType.blob(), bytes)) {
            assertEquals(List.of(ByteBuffer.wrap(bytes)), read, String.valueOf(read));
        }

        final int[] ints = { 1, 2 };
        final String[] texts = { "a", "b" };

        for (final Object read : readArrayTargetBothWays("intArrays", DataType.list(DataType.cint()), ints)) {
            assertEquals(1, ((List<?>) read).size(), String.valueOf(read));
            assertArrayEquals(ints, (int[]) ((List<?>) read).get(0));
        }

        for (final Object read : readArrayTargetBothWays("strArrays", DataType.list(DataType.text()), texts)) {
            assertEquals(1, ((List<?>) read).size(), String.valueOf(read));
            assertArrayEquals(texts, (String[]) ((List<?>) read).get(0));
        }

        assertArrayTargetBothWays(List.of("a", "b"), "objList", DataType.list(DataType.text()), texts);
    }

    @Test
    void byteArrayIntoByteBufferPropertyIsAReadableBufferOnBothPaths() {
        final byte[] bytes = { 1, 2, 3 };

        for (final Object read : readArrayTargetBothWays("buf", DataType.blob(), bytes)) {
            final ByteBuffer buffer = (ByteBuffer) read;
            assertEquals(0, buffer.position(), String.valueOf(buffer));
            assertEquals(bytes.length, buffer.remaining(), String.valueOf(buffer));
            assertEquals(ByteBuffer.wrap(bytes), buffer);
        }
    }

    @Test
    void jsonNumbersStayExactInColumnsDatasetsAndCodecs() {
        final BigDecimal amount = new BigDecimal("9007199254740993.12345678901234567890");
        final ColumnDefinitions columns = definitions(DataType.text(), "amounts", "wrapped", "array", "by_key", "nested");
        final String array = "[" + amount + "]";
        final String object = "{\"amount\":" + amount + "}";
        final Row row = row(columns, "  " + array, "[\"" + amount + "\"]", array, object, object);
        final JsonNumbers entity = CassandraExecutor.toEntity(row, JsonNumbers.class);
        assertEquals(List.of(amount), entity.amounts());
        assertEquals(List.of(Optional.of(amount)), entity.wrapped());
        assertArrayEquals(new Number[] { amount }, entity.array());
        assertEquals(Map.of("amount", amount), entity.byKey());
        assertEquals(new Amount(amount), entity.nested());

        final Dataset data = CassandraExecutor.extractData(resultSet(columns, row), JsonNumbers.class);
        assertEquals(entity.amounts(), data.getColumn("amounts").getFirst());
        assertEquals(entity.wrapped(), data.getColumn("wrapped").getFirst());
        assertArrayEquals(entity.array(), (Number[]) data.getColumn("array").getFirst());
        assertEquals(entity.byKey(), data.getColumn("by_key").getFirst());
        assertEquals(entity.nested(), data.getColumn("nested").getFirst());

        final CassandraExecutor.StringCodec<JsonNumbers> codec = new CassandraExecutor.StringCodec<>(JsonNumbers.class);
        assertNull(codec.deserialize(null, ProtocolVersion.V4));
        final JsonNumbers decoded = codec.parse(codec.format(entity));
        assertEquals(entity.amounts(), decoded.amounts());
        assertEquals(entity.wrapped(), decoded.wrapped());
        assertArrayEquals(entity.array(), decoded.array());
        assertEquals(entity.byKey(), decoded.byKey());
        assertEquals(entity.nested(), decoded.nested());

        final CassandraExecutor.StringCodec<FormattedAmount> formatted = new CassandraExecutor.StringCodec<>(FormattedAmount.class);
        assertEquals(new FormattedAmount(new BigDecimal("9007199254740993.12")), formatted.deserialize("{\"amount\":\"9,007,199,254,740,993.12\"}"));
    }

    @Test
    void jsonKeyConversionRejectsCollisionsAndPreservesReadableBinaryValues() {
        final ColumnDefinitions columns = definitions(DataType.text(), "data");
        final String keys = "{\"1\":\"a\",\"01\":\"b\"}";
        final Row duplicate = row(columns, keys);
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(duplicate, JsonKeys.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.extractData(resultSet(columns, duplicate), JsonKeys.class));
        final CassandraExecutor.StringCodec<JsonKeys> codec = new CassandraExecutor.StringCodec<>(JsonKeys.class);
        assertThrows(IllegalArgumentException.class, () -> codec.deserialize("{\"data\":" + keys + "}"));

        final BigDecimal key = new BigDecimal("9007199254740993.12345678901234567890");
        final Row binary = row(columns, "{\"" + key + "\":\"AQI=\"}");
        final Map<Number, ByteBuffer> expected = Map.of(key, ByteBuffer.wrap(new byte[] { 1, 2 }));
        assertEquals(expected, CassandraExecutor.toEntity(binary, JsonBinary.class).data());
        assertEquals(expected, CassandraExecutor.extractData(resultSet(columns, binary), JsonBinary.class).getColumn("data").getFirst());
    }

    @Test
    void numericMapKeysRetainDistinctStoredScalesAlongsideBuffers() {
        final String text = "{\"1.00\":\"QQ==\",\"1.000\":\"Qg==\"}";
        final ColumnDefinitions columns = definitions(DataType.text(), "data");
        final var nativeMap = CassandraExecutor.toEntity(row(columns, text), JsonBinary.class).data();
        final var json = new CassandraExecutor.StringCodec<>(JsonBinary.class);
        final var writtenMap = json.deserialize("{\"data\":" + text + "}").data();
        assertEquals(Map.of(new BigDecimal("1.00"), ByteBuffer.wrap(new byte[] { 65 }), new BigDecimal("1.000"), ByteBuffer.wrap(new byte[] { 66 })),
                nativeMap);
        assertEquals(nativeMap.keySet(), writtenMap.keySet());
        writtenMap.forEach((key, buffer) -> assertEquals(nativeMap.get(key), buffer.duplicate().flip()));
    }

    @Test
    void aJsonArrayColumnInAnArrayRowContainsReadableBuffers() {
        final ColumnDefinitions columns = definitions(DataType.text(), "blobs");
        final Row row = row(columns, "[\"AQI=\",\"AwQ=\"]");
        final ByteBuffer[][] decoded = CassandraExecutor.toList(resultSet(columns, row), ByteBuffer[][].class).getFirst();
        assertArrayEquals(new ByteBuffer[] { ByteBuffer.wrap(new byte[] { 1, 2 }), ByteBuffer.wrap(new byte[] { 3, 4 }) }, decoded[0]);
    }

    @Test
    void inheritedTypesPreserveTimeOfDayInCollectionsAndUdtFields() {
        final LocalTime time = LocalTime.of(12, 34, 56, 789);
        final ColumnDefinitions columns = definitions(DataType.list(DataType.time()), "slots", "by_id");
        final UserType udt = userType(REGISTRY, "schedule_inherited", "7", DataType.time());
        when(columns.getType(1)).thenReturn(udt);
        final Row row = row(columns, List.of(time.toNanoOfDay()), udt.newValue().setTime(0, time.toNanoOfDay()));
        final InheritedTypes entity = CassandraExecutor.toEntity(row, InheritedTypes.class);
        assertEquals(List.of(time), entity.slots());
        assertEquals(Map.of(7L, time.toString()), entity.byId());
        final Dataset data = CassandraExecutor.extractData(resultSet(columns, row), InheritedTypes.class);
        assertEquals(entity.slots(), data.getColumn("slots").getFirst());
        assertEquals(entity.byId(), data.getColumn("by_id").getFirst());
    }

    @Test
    void inheritedBlobMapsReadTheSameKeysAndValuesFromJsonAndNativeMaps() {
        final Map<Long, ByteBuffer> expected = Map.of(7L, ByteBuffer.wrap(new byte[] { 1, 2 }));
        final ColumnDefinitions json = definitions(DataType.text(), "blobs");
        final ColumnDefinitions nativeMap = definitions(DataType.map(DataType.text(), DataType.text()), "blobs");
        for (final Row row : List.of(row(json, "{\"7\":\"AQI=\"}"), row(nativeMap, Map.of("7", "AQI=")))) {
            assertEquals(expected, CassandraExecutor.toEntity(row, InheritedTypes.class).blobs());
            final Dataset data = CassandraExecutor.extractData(resultSet(row.getColumnDefinitions(), row), InheritedTypes.class);
            assertEquals(expected, data.getColumn("blobs").getFirst());
            assertEquals(expected, CassandraExecutor.toList(resultSet(row.getColumnDefinitions(), row), BlobMap[].class).getFirst()[0]);
        }
    }

    @Test
    void decimalTextRoundTripsThroughNumberAndWrappedNumber() {
        final BigDecimal amount = new BigDecimal("12345678901234567890.12345678901234567890");
        final String text;
        try (Fixture fixture = Fixture.single(REGISTRY, DataType.text())) {
            text = (String) fixture.bind(SINGLE_POSITIONAL, amount)[0];
            assertEquals(amount.toString(), text);
            assertEquals(text, fixture.bind(SINGLE_POSITIONAL, Holder.of(Optional.of(amount)))[0]);
        }

        final ColumnDefinitions single = definitions(DataType.text(), "amount");
        final Row scalar = row(single, text);
        assertEquals(amount, CassandraExecutor.toList(resultSet(single, scalar), Number.class).getFirst());

        final ColumnDefinitions columns = definitions(DataType.text(), "amount", "maybe", "held", "optional");
        final Row row = row(columns, text, text, text, text);
        final NumberProjection entity = CassandraExecutor.toEntity(row, NumberProjection.class);
        assertEquals(amount, entity.amount());
        assertEquals(amount, entity.maybe().orElseThrow());
        assertEquals(amount, entity.held().value());
        assertEquals(amount, entity.optional().get());

        final Dataset data = CassandraExecutor.extractData(resultSet(columns, row), NumberProjection.class);
        assertEquals(entity.amount(), data.getColumn("amount").getFirst());
        assertEquals(entity.maybe(), data.getColumn("maybe").getFirst());
        assertEquals(entity.optional(), data.getColumn("optional").getFirst());
    }

    @Test
    void aMapReadIntoACollectionOfTextIsTheOneElementOfItsText() throws Exception {
        final List<Object[]> maps = List.of(new Object[] { DataType.map(DataType.text(), DataType.blob()), Map.of("k", ByteBuffer.wrap(AB)) },
                new Object[] { DataType.map(DataType.text(), DataType.time()), Map.of("k", NANOS) },
                new Object[] { DataType.map(DataType.text(), DataType.timestamp()), Map.of("k", SAMPLE_DATE) },
                new Object[] { DataType.map(DataType.text(), DataType.date()), Map.of("k", com.datastax.driver.core.LocalDate.fromYearMonthDay(2020, 1, 2)) },
                new Object[] { DataType.map(DataType.text(), DataType.inet()), Map.of("k", InetAddress.getByName("127.0.0.1")) },
                new Object[] { DataType.map(DataType.text(), ADDR), Map.of("k", ADDR.newValue().setString("street", "s").setInt("zip", 1)) });

        assertEquals("{\"k\": \"QUI=\"}", readMapTexts((DataType) maps.get(0)[0], maps.get(0)[1], "s"));
        assertEquals("{\"k\": \"01:02:03\"}", readMapTexts((DataType) maps.get(1)[0], maps.get(1)[1], "s"));
        assertEquals("{\"k\": \"2020-01-02T03:04:05.678Z\"}", readMapTexts((DataType) maps.get(2)[0], maps.get(2)[1], "s"));

        for (final Object[] typeAndMap : maps) {
            final DataType type = (DataType) typeAndMap[0];
            final String text = (String) readMapTexts(type, typeAndMap[1], "s");

            assertEquals(List.of(text), readMapTexts(type, typeAndMap[1], "ls"), text);
            assertEquals(Set.of(text), readMapTexts(type, typeAndMap[1], "ss"), text);
            assertArrayEquals(new String[] { text }, (String[]) readMapTexts(type, typeAndMap[1], "sa"), text);
            assertEquals(com.landawn.abacus.util.u.Optional.of(List.of(text)), readMapTexts(type, typeAndMap[1], "ols"), text);
        }

        final UserType holder = userType(REGISTRY, "mh", "mt", DataType.map(DataType.text(), DataType.time()), "mts",
                DataType.map(DataType.text(), DataType.timestamp()), "mb", DataType.map(DataType.text(), DataType.blob()));
        final UDTValue udt = holder.newValue()
                .setMap("mt", Map.of("k", NANOS), String.class, Long.class)
                .setMap("mts", Map.of("k", SAMPLE_DATE), String.class, Date.class)
                .setMap("mb", Map.of("k", ByteBuffer.wrap(AB)), String.class, ByteBuffer.class);
        final Map<?, ?> uml = (Map<?, ?>) readMapTexts(holder, udt, "uml");
        final Map<?, ?> ums = (Map<?, ?>) readMapTexts(holder, udt, "ums");

        for (final String field : List.of("mt", "mts", "mb")) {
            assertEquals(List.of(ums.get(field)), uml.get(field), field);
        }

        assertEquals("{\"k\": \"01:02:03\"}", ums.get("mt"));
        assertEquals("{\"k\": \"QUI=\"}", ums.get("mb"));

        final ColumnDefinitions one = definitions((DataType) maps.get(2)[0], "c");
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            assertArrayEquals(new String[] { "{\"k\": \"2020-01-02T03:04:05.678Z\"}" },
                    fixture.executor.readFirstColumn(row(one, maps.get(2)[1]), String[].class));
        }
    }

    @Test
    void aMapReadIntoACollectionOfMapsIsTheOneElementConverted() {
        assertEquals(List.of(Map.of("k", "QUI=")), readMapTexts(DataType.map(DataType.text(), DataType.blob()), Map.of("k", ByteBuffer.wrap(AB)), "lm"));
        assertEquals(List.of(Map.of("k", "2020-01-02T03:04:05.678Z")),
                readMapTexts(DataType.map(DataType.text(), DataType.timestamp()), Map.of("k", SAMPLE_DATE), "lm"));
        assertEquals(List.of(Map.of("k", "01:02:03")), readMapTexts(DataType.map(DataType.text(), DataType.time()), Map.of("k", NANOS), "lm"));
    }

    @Test
    void extractDataReusesAlternateDefinitionsAndPreservesRowAndAlreadyWrappedColumns() {
        final ColumnDefinitions defsA = idNameDefinitions("id", "name");
        final ColumnDefinitions defsB = mock(ColumnDefinitions.class);
        when(defsB.size()).thenReturn(3);
        when(defsB.getName(0)).thenReturn("name");
        when(defsB.getType(0)).thenReturn(DataType.varchar());
        when(defsB.getName(1)).thenReturn(null);
        when(defsB.getType(1)).thenReturn(DataType.varchar());
        when(defsB.getName(2)).thenReturn("id");
        when(defsB.getType(2)).thenReturn(DataType.cint());

        final ResultSet rs = result(row(defsA, 1, "first"), row(defsB, "second", "ignored", 2), row(defsB, "third", "ignored", 3));
        final Dataset ds = CassandraExecutor.extractData(rs, IdName.class);
        assertEquals(3, ds.size());
        assertEquals(List.of(1, 2, 3), ds.getColumn("id"));
        assertEquals(List.of("first", "second", "third"), ds.getColumn("name"));

        final Row nestedRow = row(idNameDefinitions("id"), 99);
        final Optional<String> wrapped = Optional.of("already-wrapped");
        final ColumnDefinitions rwDefs = definitions(new String[] { "nested", "wrapped" }, new DataType[] { DataType.text(), DataType.text() });
        final Row rwRow = row(rwDefs, nestedRow, wrapped);

        final RowAndWrapperBean entity = CassandraExecutor.toEntity(rwRow, RowAndWrapperBean.class);
        assertSame(nestedRow, entity.getNested());
        assertSame(wrapped, entity.getWrapped());

        final Dataset rwDs = CassandraExecutor.extractData(result(rwRow), RowAndWrapperBean.class);
        assertSame(nestedRow, rwDs.get(0, 0));
        assertSame(wrapped, rwDs.get(0, 1));
    }

    @Test
    void toMapWithEmptyRowAndNullSupplierReturnsNull() {
        final ColumnDefinitions emptyDefs = mock(ColumnDefinitions.class);
        when(emptyDefs.size()).thenReturn(0);
        final Row emptyRow = mock(Row.class);
        when(emptyRow.getColumnDefinitions()).thenReturn(emptyDefs);

        assertNull(CassandraExecutor.toMap(emptyRow, n -> null));

        // Prefilled map triggers checkRowMapNames with columnNames == null (toMap path).
        final Row sampleRow = row(idNameDefinitions("id", "name"), 1, "alice");
        final Map<String, Object> prefilledResult = CassandraExecutor.toMap(sampleRow, n -> {
            final Map<String, Object> m = new LinkedHashMap<>();
            m.put("existing", "keep");
            return m;
        });
        assertEquals("keep", prefilledResult.get("existing"));
        assertEquals(1, prefilledResult.get("id"));
        assertEquals("alice", prefilledResult.get("name"));

        // Duplicate column names in toList(ResultSet, Map.class) trigger checkRowMapNames with columnNames != null.
        final ColumnDefinitions dupDefs = idNameDefinitions("id", "id");
        final Row dupRow = row(dupDefs, 1, 2);
        final List<Map> dupList = CassandraExecutor.toList(result(dupRow), Map.class);
        assertEquals(1, dupList.size());
        assertEquals(2, dupList.get(0).get("id"));
    }

    @Test
    void readFirstColumnCoversNullColumnDefinitionsAndUnmatchedTargetKinds() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            final Row nullDefListRow = mock(Row.class);
            when(nullDefListRow.getObject(0)).thenReturn(List.of(1, 2));
            when(nullDefListRow.getColumnDefinitions()).thenReturn(null);

            final BoundLongList longList = fixture.executor.readFirstColumn(nullDefListRow, BoundLongList.class);
            assertEquals(List.of(1L, 2L), longList);
            assertArrayEquals(new String[] { "1", "2" }, fixture.executor.readFirstColumn(nullDefListRow, String[].class));
            assertArrayEquals(new int[] { 1, 2 }, fixture.executor.readFirstColumn(nullDefListRow, int[].class));
            assertThrows(RuntimeException.class, () -> fixture.executor.readFirstColumn(nullDefListRow, BoundStringIntMap.class));
            assertThrows(RuntimeException.class, () -> fixture.executor.readFirstColumn(nullDefListRow, Integer.class));

            final Row nullDefUdtRow = mock(Row.class);
            when(nullDefUdtRow.getObject(0)).thenReturn(addr("Main", 10));
            when(nullDefUdtRow.getColumnDefinitions()).thenReturn(null);
            assertEquals(Map.of("street", "Main", "zip", 10), fixture.executor.readFirstColumn(nullDefUdtRow, Map.class));
            assertThrows(RuntimeException.class, () -> fixture.executor.readFirstColumn(nullDefUdtRow, int[].class));
            assertThrows(RuntimeException.class, () -> fixture.executor.readFirstColumn(nullDefUdtRow, Integer.class));

            final Row mapRow = row(definitions(DataType.map(DataType.text(), DataType.cint()), "m"), Map.of("a", 1));
            assertEquals(Map.of("a", 1), fixture.executor.readFirstColumn(mapRow, HashMap.class));
            assertThrows(RuntimeException.class, () -> fixture.executor.readFirstColumn(mapRow, Integer[].class));
            assertThrows(RuntimeException.class, () -> fixture.executor.readFirstColumn(mapRow, Integer.class));
        }
    }

    @Test
    void toEntityCoversRawContainersBiMapSetElementsAndArrayElementChecks() throws UnknownHostException {
        final Row rawRow = row(definitions(new String[] { "rawList", "rawMap" },
                new DataType[] { DataType.list(DataType.cint()), DataType.map(DataType.text(), DataType.cint()) }), List.of(1, 2), Map.of("k", 3));
        final RawAndSpecializedBean rawBean = CassandraExecutor.toEntity(rawRow, RawAndSpecializedBean.class);
        assertEquals(List.of(1, 2), rawBean.getRawList());
        assertEquals(Map.of("k", 3), rawBean.getRawMap());

        final Row rawBlobRow = row(definitions(DataType.blob(), "rawList"), ByteBuffer.wrap(AB));
        final RawAndSpecializedBean rawBlobBean = CassandraExecutor.toEntity(rawBlobRow, RawAndSpecializedBean.class);
        assertEquals(1, rawBlobBean.getRawList().size());
        assertInstanceOf(ByteBuffer.class, rawBlobBean.getRawList().get(0));

        final Row setBlobRow = row(
                definitions(
                        new String[] { "collStr", "listStr", "biMap", "listOpt", "setStr", "setMapNum", "setListStr", "setTime", "setListNum", "listCompStr",
                                "listIntArr" },
                        new DataType[] { DataType.set(DataType.blob()), DataType.set(DataType.blob()), DataType.map(DataType.text(), DataType.text()),
                                DataType.list(DataType.text()), DataType.blob(), DataType.map(DataType.text(), DataType.text()), DataType.list(DataType.blob()),
                                DataType.time(), DataType.list(DataType.text()), DataType.list(DataType.inet()), DataType.list(DataType.text()) }),
                Set.of(ByteBuffer.wrap(AB)), Set.of(ByteBuffer.wrap(AB)), Map.of("k", "1.00"), List.of(Optional.of("kept")), ByteBuffer.wrap(AB),
                Map.of("a", "2.00"), List.of(ByteBuffer.wrap(AB)), NANOS, List.of("3.00"), List.of(InetAddress.getByName("127.0.0.1")), new String[] { "7" });
        final RawAndSpecializedBean specialized = CassandraExecutor.toEntity(setBlobRow, RawAndSpecializedBean.class);
        assertEquals(Set.of("QUI="), specialized.getCollStr());
        assertEquals(List.of("QUI="), specialized.getListStr());
        assertEquals(new BigDecimal("1.00"), specialized.getBiMap().get("k"));
        assertEquals(List.of(Optional.of("kept")), specialized.getListOpt());
        assertEquals(Set.of("QUI="), specialized.getSetStr());
        assertEquals(Set.of(Map.of("a", new BigDecimal("2.00"))), specialized.getSetMapNum());
        assertEquals(Set.of(List.of("QUI=")), specialized.getSetListStr());
        assertEquals(Set.of(LocalTime.ofNanoOfDay(NANOS)), specialized.getSetTime());
        assertEquals(Set.of(List.of(new BigDecimal("3.00"))), specialized.getSetListNum());
        assertEquals(List.of("127.0.0.1"), specialized.getListCompStr());
        assertEquals(1, specialized.getListIntArr().size());
        assertArrayEquals(new int[] { 7 }, specialized.getListIntArr().get(0));

        // ByteBuffer for String[] hits isSingleElementOf's ByteBuffer exclusion and is rejected by convertBlob.
        assertThrows(IllegalArgumentException.class,
                () -> CassandraExecutor.toEntity(row(definitions(DataType.blob(), "strArr"), ByteBuffer.wrap(AB)), RawAndSpecializedBean.class));

        final Row listToCollAndSameArrayRow = row(
                definitions(new String[] { "collStr", "setStr", "strArr" },
                        new DataType[] { DataType.list(DataType.blob()), DataType.map(DataType.text(), DataType.cint()), DataType.list(DataType.text()) }),
                List.of(ByteBuffer.wrap(AB)), Map.of("x", 1), new String[] { "same" });
        final RawAndSpecializedBean second = CassandraExecutor.toEntity(listToCollAndSameArrayRow, RawAndSpecializedBean.class);
        assertEquals(List.of("QUI="), second.getCollStr());
        assertEquals(1, second.getSetStr().size());
        assertArrayEquals(new String[] { "same" }, second.getStrArr());

        final Row inetNonTextRow = row(definitions(DataType.list(DataType.inet()), "listMapObj"), List.of(InetAddress.getByName("127.0.0.1")));
        assertThrows(RuntimeException.class, () -> CassandraExecutor.toEntity(inetNonTextRow, RawAndSpecializedBean.class));

        // Key-context nested containers cover key == true arms of L1795, L1880, L1930, L1943, L2094 and Object[] subtype array at L2444.
        final Row keyNestedRow = row(
                definitions(new String[] { "setListNum", "setListMapNum", "setListStr", "setListTime", "setListUdtMap", "objArr" },
                        new DataType[] { DataType.set(DataType.list(DataType.text())), DataType.set(DataType.map(DataType.text(), DataType.text())),
                                DataType.set(DataType.blob()), DataType.set(DataType.time()), DataType.set(ADDR), DataType.list(DataType.text()) }),
                Set.of(List.of("1.00")), Set.of(Map.of("k", "2.00")), Set.of(ByteBuffer.wrap(AB)), Set.of(NANOS), Set.of(addr("Main", 1)),
                new String[] { "a", "b" });
        final RawAndSpecializedBean keyNested = CassandraExecutor.toEntity(keyNestedRow, RawAndSpecializedBean.class);
        assertEquals(Set.of(List.of(new BigDecimal("1.00"))), keyNested.getSetListNum());
        assertEquals(Set.of(List.of(Map.of("k", new BigDecimal("2.00")))), keyNested.getSetListMapNum());
        assertEquals(Set.of(List.of("QUI=")), keyNested.getSetListStr());
        assertEquals(Set.of(List.of(LocalTime.ofNanoOfDay(NANOS))), keyNested.getSetListTime());
        assertEquals(Set.of(List.of(Map.of("street", "Main", "zip", 1))), keyNested.getSetListUdtMap());
        assertArrayEquals(new Object[] { "a", "b" }, keyNested.getObjArr());
    }

    // ---- Helpers ----

    private static ResultSet result(final Row... rows) {
        final ResultSet result = mock(ResultSet.class);
        final ColumnDefinitions metadata = rows[0].getColumnDefinitions();
        when(result.getColumnDefinitions()).thenReturn(metadata);
        when(result.getAvailableWithoutFetching()).thenReturn(-1);
        when(result.iterator()).thenAnswer(invocation -> Arrays.asList(rows).iterator());
        when(result.all()).thenReturn(Arrays.asList(rows));
        when(result.one()).thenReturn(rows[0]);
        when(result.isExhausted()).thenReturn(rows.length == 1);
        return result;
    }

    private static ColumnDefinitions idNameDefinitions(final String... names) {
        final ColumnDefinitions defs = mock(ColumnDefinitions.class);
        when(defs.size()).thenReturn(names.length);
        for (int i = 0; i < names.length; i++) {
            when(defs.getName(i)).thenReturn(names[i]);
            when(defs.getType(i)).thenReturn("id".equals(names[i]) ? DataType.cint() : DataType.varchar());
        }
        return defs;
    }

    private static Row strictRow(final ColumnDefinitions definitions, final Object... values) {
        final Row row = row(definitions, values);
        when(row.getObject(values.length)).thenThrow(new IndexOutOfBoundsException(String.valueOf(values.length)));
        return row;
    }

    private static NestedLeafHolder readNestedLeaf(final String column, final DataType type, final Object value) {
        return CassandraExecutor.toEntity(rows(new String[] { column }, type, new Object[][] { { value } }).one(), NestedLeafHolder.class);
    }

    private static Row blobRow(final String column) {
        return rows(new String[] { column }, DataType.blob(), new Object[][] { { ByteBuffer.wrap(BYTES) } }).one();
    }

    private static void assertBuffer(final byte[] expected, final Object actual) {
        final ByteBuffer buffer = assertInstanceOf(ByteBuffer.class, actual);
        assertEquals(0, buffer.position());
        final byte[] bytes = new byte[buffer.remaining()];
        buffer.duplicate().get(bytes);
        assertArrayEquals(expected, bytes);
    }

    private static void assertBlobRejected(final Executable executable, final String message) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, executable, message);
        assertTrue(e.getMessage().contains("Cannot convert a blob"), message + ": " + e.getMessage());
    }

    private static void assertSingleElementColumns(final Object... columns) {
        final int count = columns.length / 4;
        final String[] names = new String[count];
        final DataType[] types = new DataType[count];
        final Object[] values = new Object[count];
        final Object[] expected = new Object[count];

        for (int i = 0; i < count; i++) {
            names[i] = (String) columns[i * 4];
            types[i] = (DataType) columns[i * 4 + 1];
            values[i] = columns[i * 4 + 2];
            expected[i] = columns[i * 4 + 3];
        }

        final Object[][] rowValues = { values, new Object[count] };
        final ParserUtil.BeanInfo beanInfo = ParserUtil.getBeanInfo(SingleElementBean.class);
        final Dataset dataset = CassandraExecutor.extractData(rows(names, types, rowValues), SingleElementBean.class);
        final ResultSet entityRows = rows(names, types, rowValues);
        final SingleElementBean entity = CassandraExecutor.toEntity(entityRows.one(), SingleElementBean.class);
        final SingleElementBean nullEntity = CassandraExecutor.toEntity(entityRows.one(), SingleElementBean.class);
        final List<SingleElementBean> listed = CassandraExecutor.toList(rows(names, types, rowValues), SingleElementBean.class);
        final List<Executable> checks = new ArrayList<>();

        for (int i = 0; i < count; i++) {
            final String name = names[i];
            final Object want = expected[i];
            checks.add(() -> assertSingleElementValue(want, dataset.getColumn(name).get(0), "Dataset " + name));
            checks.add(() -> assertSingleElementValue(want, beanInfo.getPropValue(entity, name), "toEntity " + name));
            checks.add(() -> assertSingleElementValue(want, beanInfo.getPropValue(listed.get(0), name), "toList " + name));
            checks.add(() -> assertNull(dataset.getColumn(name).get(1), "Dataset null " + name));
            checks.add(() -> assertNull(beanInfo.getPropValue(nullEntity, name), "toEntity null " + name));
        }

        assertAll(checks);
    }

    private static void assertSingleElementValue(final Object expected, final Object actual, final String message) {
        if (expected instanceof final Object[] expectedArray) {
            assertInstanceOf(expectedArray.getClass(), actual, message);
            assertArrayEquals(expectedArray, (Object[]) actual, message);
        } else {
            assertEquals(expected, actual, message);
            if (expected instanceof final Collection<?> expectedCollection && !expectedCollection.isEmpty()) {
                assertInstanceOf(expectedCollection.iterator().next().getClass(), ((Collection<?>) actual).iterator().next(), message);
            }
        }
    }

    private static Object[] readUdtContainerBothWays(final String name, final DataType cqlType, final Object value) {
        final Object[] result = new Object[2];
        final String[] names = { name };
        final DataType[] types = { cqlType };
        final Object[][] rowValues = { { value } };

        try {
            result[0] = CassandraExecutor.extractData(rows(names, types, rowValues), ArrayAndContainerBean.class).getColumn(name).get(0);
        } catch (final RuntimeException e) {
            result[0] = e.getClass();
        }

        try {
            final ArrayAndContainerBean entity = CassandraExecutor.toEntity(rows(names, types, rowValues).one(), ArrayAndContainerBean.class);
            result[1] = ParserUtil.getBeanInfo(ArrayAndContainerBean.class).getPropValue(entity, name);
        } catch (final RuntimeException e) {
            result[1] = e.getClass();
        }

        return result;
    }

    private static void assertArrayTargetBothWays(final Object expected, final String name, final DataType cqlType, final Object value) {
        final Object[] read = readArrayTargetBothWays(name, cqlType, value);

        for (int i = 0; i < 2; i++) {
            final String path = (i == 0 ? "Dataset " : "toEntity ") + name;

            if (expected instanceof final Object[] expectedArray) {
                assertInstanceOf(expectedArray.getClass(), read[i], path);
                assertArrayEquals(expectedArray, (Object[]) read[i], path);
            } else {
                assertEquals(expected, read[i], path);
                assertInstanceOf(((Collection<?>) expected).iterator().next().getClass(), ((Collection<?>) read[i]).iterator().next(), path);
            }
        }
    }

    private static Object[] readArrayTargetBothWays(final String name, final DataType cqlType, final Object value) {
        final String[] names = { name };
        final DataType[] types = { cqlType };
        final Object[][] rowValues = { { value } };
        final ArrayTargetBean entity = CassandraExecutor.toEntity(rows(names, types, rowValues).one(), ArrayTargetBean.class);

        return new Object[] { CassandraExecutor.extractData(rows(names, types, rowValues), ArrayTargetBean.class).getColumn(name).get(0),
                ParserUtil.getBeanInfo(ArrayTargetBean.class).getPropValue(entity, name) };
    }

    private static Object readMapTexts(final DataType cqlType, final Object value, final String name) {
        final ColumnDefinitions definitions = definitions(cqlType, name);
        final Object fromEntity = ParserUtil.getBeanInfo(MapTexts.class)
                .getPropValue(CassandraExecutor.toEntity(row(definitions, value), MapTexts.class), name);
        final Dataset dataset = CassandraExecutor.extractData(resultSet(definitions, row(definitions, value)), MapTexts.class);
        final Object fromDataset = dataset.getColumn(name).get(0);

        assertEquals(fromEntity instanceof final Object[] array ? Arrays.asList(array) : fromEntity,
                fromDataset instanceof final Object[] array ? Arrays.asList(array) : fromDataset, "toEntity and extractData differ for " + name);

        return fromEntity;
    }

    // ---- Fixture types ----

    public record Street(String street) {
    }

    public record TextFields(Map<String, String> event) {
    }

    public record RecordPerson(String id, Address address) {
    }

    public record Amount(Number amount) {
    }

    public record FormattedAmount(@JsonXmlField(numberFormat = "#,##0.00") Number amount) {
    }

    public record JsonNumbers(List<Number> amounts, List<Optional<Number>> wrapped, Number[] array, Map<String, Number> byKey, Amount nested) {
    }

    public record JsonKeys(Map<Long, String> data) {
    }

    public record JsonBinary(Map<Number, ByteBuffer> data) {
    }

    public record InheritedTypes(LocalTimes slots, TimeMap<String, Long> byId, BlobMap blobs) {
    }

    public record NumberProjection(Number amount, Optional<Number> maybe, Holder<Number> held, com.landawn.abacus.util.u.Optional<Number> optional) {
    }

    public record AddressProjection(String street) {
        public int getZip() {
            return 42;
        }

        public District getDistrict() {
            return new District();
        }
    }

    public static class District {
        public String name;
    }

    public static class LocalTimes extends ArrayList<LocalTime> {
        private static final long serialVersionUID = 1L;
    }

    public static class TimeMap<V, K> extends LinkedHashMap<K, V> {
        private static final long serialVersionUID = 1L;
    }

    public static class BlobMap extends LinkedHashMap<Long, ByteBuffer> {
        private static final long serialVersionUID = 1L;
    }

    public abstract static class AbstractRowMap extends AbstractMap<String, Object> {
    }

    @Entity
    public static class EntityMap extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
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

    public static class Day {
        private LocalDate day;

        public LocalDate getDay() {
            return day;
        }

        public void setDay(final LocalDate day) {
            this.day = day;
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

    @Entity
    public static class ReadOnlySuper {
        private int id;
        private String first;

        public int getId() {
            return id;
        }

        public void setId(final int id) {
            this.id = id;
        }

        public String getFirst() {
            return first;
        }

        public void setFirst(final String first) {
            this.first = first;
        }

        public String getFullName() {
            return "full:" + first;
        }
    }

    @Entity
    public static class ReadOnlyEntity extends ReadOnlySuper {
    }

    @Entity
    @AccessFieldByMethod
    public static class AccessorOnly {
        private String name;
        private String computed = "computed";

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public String getComputed() {
            return computed;
        }
    }

    @Entity
    public static class DeserializeOnlyReadOnly {
        private String name;
        @AccessFieldByMethod
        @JsonXmlField(direction = JsonXmlField.Direction.DESERIALIZE_ONLY)
        private String other = "init";

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public String getOther() {
            return other;
        }
    }

    public static class ImmutableHolder {
        private ImmutableMap<String, Object> nested;

        public ImmutableMap<String, Object> getNested() {
            return nested;
        }

        public void setNested(final ImmutableMap<String, Object> nested) {
            this.nested = nested;
        }
    }

    public static class ImmutableCollectionHolder {
        private ImmutableList<Object> list;
        private ImmutableSet<Object> set;
        private List<Object> plain;

        public ImmutableList<Object> getList() {
            return list;
        }

        public void setList(final ImmutableList<Object> list) {
            this.list = list;
        }

        public ImmutableSet<Object> getSet() {
            return set;
        }

        public void setSet(final ImmutableSet<Object> set) {
            this.set = set;
        }

        public List<Object> getPlain() {
            return plain;
        }

        public void setPlain(final List<Object> plain) {
            this.plain = plain;
        }
    }

    @SuppressWarnings("rawtypes")
    public static class RawContainersRowBean {
        private SequencedSet tags;
        private SequencedMap props;
        private ImmutableBiMap codes;
        private Iterable blob;

        public SequencedSet getTags() {
            return tags;
        }

        public void setTags(final SequencedSet tags) {
            this.tags = tags;
        }

        public SequencedMap getProps() {
            return props;
        }

        public void setProps(final SequencedMap props) {
            this.props = props;
        }

        public ImmutableBiMap getCodes() {
            return codes;
        }

        public void setCodes(final ImmutableBiMap codes) {
            this.codes = codes;
        }

        public Iterable getBlob() {
            return blob;
        }

        public void setBlob(final Iterable blob) {
            this.blob = blob;
        }
    }

    @Data
    public static class BinaryRow {
        private List<ByteBuffer> buffers;
        private List<Optional<ByteBuffer>> wrapped;
        private String text;
    }

    public static class ContainerBean {
        private List<String> labels;
        private Map<String, String> attributes;
        private Object payload;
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

        public Object getPayload() {
            return payload;
        }

        public void setPayload(final Object payload) {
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
        @JsonXmlField(name = "fixed")
        private String straße;

        @Column("straße")
        private String code;

        public String getStraße() {
            return straße;
        }

        public void setStraße(final String straße) {
            this.straße = straße;
        }

        public String getCode() {
            return code;
        }

        public void setCode(final String code) {
            this.code = code;
        }
    }

    public static class Address {
        private String city;
        private String zip;

        public Address() {
        }

        public Address(final Address other) {
            city = other.city;
            zip = other.zip;
        }

        public String getCity() {
            return city;
        }

        public void setCity(final String city) {
            this.city = city;
        }

        public String getZip() {
            return zip;
        }

        public void setZip(final String zip) {
            this.zip = zip;
        }
    }

    @AccessFieldByMethod
    public static class CopyingPerson {
        private String id;
        private Address address;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public Address getAddress() {
            return address;
        }

        public void setAddress(final Address address) {
            this.address = address == null ? null : new Address(address);
        }
    }

    @AccessFieldByMethod
    public static class CopyingCompany {
        private CopyingPerson owner;

        public CopyingPerson getOwner() {
            return owner;
        }

        public void setOwner(final CopyingPerson owner) {
            if (owner == null) {
                this.owner = null;
            } else {
                this.owner = new CopyingPerson();
                this.owner.setId(owner.getId());
                this.owner.setAddress(owner.getAddress());
            }
        }
    }

    public static class PlainPerson {
        private Address address;

        public Address getAddress() {
            return address;
        }

        public void setAddress(final Address address) {
            this.address = address;
        }
    }

    @AccessFieldByMethod
    public static class CopyingGetterPerson {
        private Address address;

        public Address getAddress() {
            return address == null ? null : new Address(address);
        }

        public void setAddress(final Address address) {
            this.address = address;
        }

        Address storedAddress() {
            return address;
        }
    }

    @AccessFieldByMethod
    public static class CopyingGetterCompany {
        private CopyingGetterPerson owner;

        public CopyingGetterPerson getOwner() {
            if (owner == null) {
                return null;
            }
            final CopyingGetterPerson copy = new CopyingGetterPerson();
            copy.setAddress(owner.storedAddress());
            return copy;
        }

        public void setOwner(final CopyingGetterPerson owner) {
            this.owner = owner;
        }

        CopyingGetterPerson storedOwner() {
            return owner;
        }
    }

    @AccessFieldByMethod
    public static class CopyingAccessorsPerson {
        private Address address;

        public Address getAddress() {
            return address == null ? null : new Address(address);
        }

        public void setAddress(final Address address) {
            this.address = address == null ? null : new Address(address);
        }

        Address storedAddress() {
            return address;
        }
    }

    public static final class BuiltPerson {
        private final String id;
        private final Address address;

        BuiltPerson(final String id, final Address address) {
            this.id = id;
            this.address = address;
        }

        public String getId() {
            return id;
        }

        public Address getAddress() {
            return address;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private String id;
            private Address address;

            public Builder id(final String id) {
                this.id = id;
                return this;
            }

            public Builder address(final Address address) {
                this.address = address;
                return this;
            }

            public BuiltPerson build() {
                return new BuiltPerson(id, address);
            }
        }
    }

    public static class AddressBook {
        private List<Address> addresses;

        public List<Address> getAddresses() {
            return addresses;
        }

        public void setAddresses(final List<Address> addresses) {
            this.addresses = addresses;
        }
    }

    public static class PlainBookOwner {
        private AddressBook book;

        public AddressBook getBook() {
            return book;
        }

        public void setBook(final AddressBook book) {
            this.book = book;
        }
    }

    @AccessFieldByMethod
    public static class CopyingGetterBookOwner {
        private AddressBook book;

        public AddressBook getBook() {
            if (book == null) {
                return null;
            }
            final AddressBook copy = new AddressBook();
            copy.setAddresses(book.getAddresses());
            return copy;
        }

        public void setBook(final AddressBook book) {
            this.book = book;
        }
    }

    public static class Town {
        private String city;
        private String country;

        public String getCountry() {
            return country;
        }

        public void setCountry(final String country) {
            this.country = country;
        }

        public String getCity() {
            return city;
        }

        public void setCity(final String city) {
            this.city = city;
        }
    }

    public static class TownBook {
        private List<Town> towns;

        public List<Town> getTowns() {
            return towns;
        }

        public void setTowns(final List<Town> towns) {
            this.towns = towns;
        }
    }

    public static class PrefilledTownBook extends TownBook {
        public PrefilledTownBook() {
            final Town rome = new Town();
            rome.setCity("Rome");
            final Town oslo = new Town();
            oslo.setCity("Oslo");
            setTowns(new ArrayList<>(List.of(rome, oslo)));
        }
    }

    public static class EmptyTownBook extends TownBook {
        public EmptyTownBook() {
            setTowns(new ArrayList<>());
        }
    }

    public static final class BuiltTownBook {
        private final List<Town> towns;

        BuiltTownBook(final List<Town> towns) {
            this.towns = towns;
        }

        public List<Town> getTowns() {
            return towns;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private List<Town> towns;

            public Builder towns(final List<Town> towns) {
                this.towns = List.copyOf(towns);
                return this;
            }

            public BuiltTownBook build() {
                return new BuiltTownBook(towns);
            }
        }
    }

    public static class FieldOnlyBean {
        public String id;
        public byte[] data;
        public String addr;
    }

    public static class ColumnFieldBean {
        public String addr;
        public Long b;
        @Column("user_name")
        public String name;
    }

    public static class PrefixShadowBean {
        private String active;
        private Long children;
        public String isActive;
        public String hasChildren;

        public String getActive() {
            return active;
        }

        public void setActive(final String active) {
            this.active = active;
        }

        public Long getChildren() {
            return children;
        }

        public void setChildren(final Long children) {
            this.children = children;
        }
    }

    public static class LongAliasBean {
        @JsonXmlField(aliases = "nm")
        private Long name;

        public Long getName() {
            return name;
        }

        public void setName(final Long name) {
            this.name = name;
        }
    }

    public static class CaseTypeSiblingBean {
        public String ID;
        private Long id;

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }
    }

    public static class GenericBase<K> {
        private K key;

        public K getKey() {
            return key;
        }

        public void setKey(final K key) {
            this.key = key;
        }
    }

    public static class BytesKeyed extends GenericBase<byte[]> {
    }

    public static class TextKeyed extends GenericBase<String> {
    }

    public static class OptionalKeyed extends GenericBase<Optional<String>> {
    }

    public static class GenericArrayBase<K> {
        private K[] keys;

        public K[] getKeys() {
            return keys;
        }

        public void setKeys(final K[] keys) {
            this.keys = keys;
        }
    }

    public static class TextArrayKeyed extends GenericArrayBase<String> {
    }

    public static class NestedLeafHolder {
        private NestedLeaves nested;
        private NestedLeaves preset = new NestedLeaves();

        public NestedLeaves getNested() {
            return nested;
        }

        public void setNested(final NestedLeaves nested) {
            this.nested = nested;
        }

        public NestedLeaves getPreset() {
            return preset;
        }

        public void setPreset(final NestedLeaves preset) {
            this.preset = preset;
        }

        public NestedLeaves getFixed() {
            return null;
        }
    }

    public static class NestedLeaves {
        private String host;
        private LocalDateTime local;
        private OffsetTime offsetClock;
        private LocalTime clock;
        private byte[] blob;
        private String name;
        private int count;

        public String getHost() {
            return host;
        }

        public void setHost(final String host) {
            this.host = host;
        }

        public LocalDateTime getLocal() {
            return local;
        }

        public void setLocal(final LocalDateTime local) {
            this.local = local;
        }

        public OffsetTime getOffsetClock() {
            return offsetClock;
        }

        public void setOffsetClock(final OffsetTime offsetClock) {
            this.offsetClock = offsetClock;
        }

        public LocalTime getClock() {
            return clock;
        }

        public void setClock(final LocalTime clock) {
            this.clock = clock;
        }

        public byte[] getBlob() {
            return blob;
        }

        public void setBlob(final byte[] blob) {
            this.blob = blob;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public int getCount() {
            return count;
        }

        public void setCount(final int count) {
            this.count = count;
        }

        public LocalDate getComputed() {
            return LocalDate.EPOCH;
        }
    }

    public static class Bag {
        private List<byte[]> blobs;
        private List<String> blobTexts;
        private List<LocalDateTime> stamps;
        private Set<String> hosts;
        private List<LocalDate> days;
        private List<LocalTime> clocks;
        private Map<String, LocalDate> byName;
        private List<List<byte[]>> nestedBlobs;
        private String[] hostArray;

        public List<byte[]> getBlobs() {
            return blobs;
        }

        public void setBlobs(final List<byte[]> blobs) {
            this.blobs = blobs;
        }

        public List<String> getBlobTexts() {
            return blobTexts;
        }

        public void setBlobTexts(final List<String> blobTexts) {
            this.blobTexts = blobTexts;
        }

        public List<LocalDateTime> getStamps() {
            return stamps;
        }

        public void setStamps(final List<LocalDateTime> stamps) {
            this.stamps = stamps;
        }

        public Set<String> getHosts() {
            return hosts;
        }

        public void setHosts(final Set<String> hosts) {
            this.hosts = hosts;
        }

        public List<LocalDate> getDays() {
            return days;
        }

        public void setDays(final List<LocalDate> days) {
            this.days = days;
        }

        public List<LocalTime> getClocks() {
            return clocks;
        }

        public void setClocks(final List<LocalTime> clocks) {
            this.clocks = clocks;
        }

        public Map<String, LocalDate> getByName() {
            return byName;
        }

        public void setByName(final Map<String, LocalDate> byName) {
            this.byName = byName;
        }

        public List<List<byte[]>> getNestedBlobs() {
            return nestedBlobs;
        }

        public void setNestedBlobs(final List<List<byte[]>> nestedBlobs) {
            this.nestedBlobs = nestedBlobs;
        }

        public String[] getHostArray() {
            return hostArray;
        }

        public void setHostArray(final String[] hostArray) {
            this.hostArray = hostArray;
        }
    }

    public static class BagHolder {
        private Bag inner;

        public Bag getInner() {
            return inner;
        }

        public void setInner(final Bag inner) {
            this.inner = inner;
        }
    }

    public static class SimpleFits {
        private List<Long> longs;
        private Map<String, Object> raw;
        private List<?> anyList;

        public List<Long> getLongs() {
            return longs;
        }

        public void setLongs(final List<Long> longs) {
            this.longs = longs;
        }

        public Map<String, Object> getRaw() {
            return raw;
        }

        public void setRaw(final Map<String, Object> raw) {
            this.raw = raw;
        }

        public List<?> getAnyList() {
            return anyList;
        }

        public void setAnyList(final List<?> anyList) {
            this.anyList = anyList;
        }
    }

    public static class Containers {
        public List<byte[]> blobs;
        public List<String> blobText;
        public byte[][] blobArray;
        public List<LocalDateTime> stamps;
        public Set<String> hosts;
        public SortedSet<String> sortedHosts;
        public String[] hostArray;
        public Map<String, String> hostMap;
        public List<Long> longs;
        public List<List<LocalDateTime>> nestedStamps;
    }

    public static class ContainerHolder {
        public Containers inner;
    }

    public static class BlobListField {
        public List<byte[]> v;
    }

    public static class TextBean {
        private String v;

        public String getV() {
            return v;
        }

        public void setV(final String v) {
            this.v = v;
        }
    }

    @SuppressWarnings("rawtypes")
    public static class RichFits {
        public List<ByteBuffer> buffers;
        public List<Date> dates;
        public List raw;
        public List<Object> objects;
        public List<String> texts;
        public List<TextBean> udts;
    }

    public static class NumberHolder {
        public Integer number;
        public List<Integer> numbers;
    }

    public static class ComparableList<T> extends ArrayList<T> implements Comparable<ComparableList<T>> {
        private static final long serialVersionUID = 1L;

        @Override
        public int compareTo(final ComparableList<T> other) {
            return Integer.compare(size(), other.size());
        }
    }

    public static class ComparableListRow {
        public ComparableList<Long> v;
    }

    public static class NestedElements {
        public List<List<Long>> longLists;
        public List<List<String>> textLists;
        public Map<String, List<Long>> longListMap;
    }

    public static class BlobCollections {
        private List<byte[]> bytesList;
        public List<String> texts;
        public Set<String> textSet;
        public List<Long> longs;
        public List<Object> objects;
        public List<ByteBuffer> buffers;
        public List<List<byte[]>> nestedBytes;

        public List<byte[]> getBytesList() {
            return bytesList;
        }

        public void setBytesList(final List<byte[]> bytesList) {
            this.bytesList = bytesList;
        }
    }

    public static class BlobCollectionsHolder {
        public BlobCollections nested;
    }

    public static class WrapperElements {
        public List<com.landawn.abacus.util.u.Optional<Long>> optLongs;
        public List<Nullable<String>> nulStrs;
        public Map<String, com.landawn.abacus.util.u.Optional<Long>> optMap;
    }

    public static class OptionalBlobsEntity {
        @Id
        private long id;
        private Optional<ByteBuffer> data = Optional.empty();
        private Nullable<byte[]> bytes = Nullable.empty();
        private Holder<ByteBuffer> holder = Holder.of(null);
        private com.landawn.abacus.util.u.Optional<String> text = com.landawn.abacus.util.u.Optional.empty();

        public long getId() {
            return id;
        }

        public void setId(final long id) {
            this.id = id;
        }

        public Optional<ByteBuffer> getData() {
            return data;
        }

        public void setData(final Optional<ByteBuffer> data) {
            this.data = data;
        }

        public Nullable<byte[]> getBytes() {
            return bytes;
        }

        public void setBytes(final Nullable<byte[]> bytes) {
            this.bytes = bytes;
        }

        public Holder<ByteBuffer> getHolder() {
            return holder;
        }

        public void setHolder(final Holder<ByteBuffer> holder) {
            this.holder = holder;
        }

        public com.landawn.abacus.util.u.Optional<String> getText() {
            return text;
        }

        public void setText(final com.landawn.abacus.util.u.Optional<String> text) {
            this.text = text;
        }
    }

    public static class OptionalBlobsHolder {
        public OptionalBlobsEntity nested = new OptionalBlobsEntity();
    }

    public static class UdtOptionalBytes {
        public Optional<byte[]> v;
    }

    public static class BlobWrapperElements {
        public List<Optional<ByteBuffer>> buffers;
        public List<Nullable<String>> texts;
    }

    public static class NestedBlobWrappers {
        public Optional<Optional<byte[]>> nested;
        public Optional<List<byte[]>> list;
        public Optional<StringBuilder> builder;
    }

    public static class OptionalTextBean {
        private Optional<String> v;

        public Optional<String> getV() {
            return v;
        }

        public void setV(final Optional<String> v) {
            this.v = v;
        }
    }

    public static class OptionalLongBean {
        private Optional<Long> v;

        public Optional<Long> getV() {
            return v;
        }

        public void setV(final Optional<Long> v) {
            this.v = v;
        }
    }

    public static class RejectedBlobWrappers {
        public Optional<Long> longs;
        public java.util.OptionalInt optionalInt;
        public com.landawn.abacus.util.u.OptionalLong optionalLong;
        public List<Optional<Long>> longList;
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

    public static class GenericTextWrapper extends GenericWrapperBase<String> {
    }

    public static class GenericLongWrapper extends GenericWrapperBase<Long> {
    }

    public static class RawGetterWrapper {
        private Optional<String> v;

        @SuppressWarnings("rawtypes")
        public Optional getV() {
            return v;
        }

        public void setV(final Optional<String> v) {
            this.v = v;
        }
    }

    public static class TypedGetterWrapper {
        private Optional<String> v;

        @Type("String")
        public Optional<String> getV() {
            return v;
        }

        public void setV(final Optional<String> v) {
            this.v = v;
        }
    }

    public static class RichTargetBean {
        private List<Long> longList;
        private Map<String, Long> longMap;
        private Long[] longArray;
        private Optional<LocalDateTime> createdAt = Optional.empty();
        private Nullable<String> host = Nullable.empty();
        private Holder<List<Long>> holderList = Holder.of(null);

        public List<Long> getLongList() {
            return longList;
        }

        public void setLongList(final List<Long> longList) {
            this.longList = longList;
        }

        public Map<String, Long> getLongMap() {
            return longMap;
        }

        public void setLongMap(final Map<String, Long> longMap) {
            this.longMap = longMap;
        }

        public Long[] getLongArray() {
            return longArray;
        }

        public void setLongArray(final Long[] longArray) {
            this.longArray = longArray;
        }

        public Optional<LocalDateTime> getCreatedAt() {
            return createdAt;
        }

        public void setCreatedAt(final Optional<LocalDateTime> createdAt) {
            this.createdAt = createdAt;
        }

        public Nullable<String> getHost() {
            return host;
        }

        public void setHost(final Nullable<String> host) {
            this.host = host;
        }

        public Holder<List<Long>> getHolderList() {
            return holderList;
        }

        public void setHolderList(final Holder<List<Long>> holderList) {
            this.holderList = holderList;
        }
    }

    public static class BlobListBean {
        private List<byte[]> blobs;

        public List<byte[]> getBlobs() {
            return blobs;
        }

        public void setBlobs(final List<byte[]> blobs) {
            this.blobs = blobs;
        }
    }

    public static class WrappedTimeBean {
        private Optional<LocalTime> nanos = Optional.empty();

        public Optional<LocalTime> getNanos() {
            return nanos;
        }

        public void setNanos(final Optional<LocalTime> nanos) {
            this.nanos = nanos;
        }
    }

    public static class UdtTimestampBean {
        private Optional<LocalDateTime> ts = Optional.empty();

        public Optional<LocalDateTime> getTs() {
            return ts;
        }

        public void setTs(final Optional<LocalDateTime> ts) {
            this.ts = ts;
        }
    }

    public static class UdtTimeBean {
        private Optional<LocalTime> ts = Optional.empty();

        public Optional<LocalTime> getTs() {
            return ts;
        }

        public void setTs(final Optional<LocalTime> ts) {
            this.ts = ts;
        }
    }

    public static class SingleElementBean {
        private List<String> tags;
        private LocalTime[] times;
        private List<LocalTime> timeList;
        private LocalDateTime[] stamps;
        private Set<LocalDateTime> stampSet;
        private LocalDate[] days;
        private Instant[] instants;
        private String[] hosts;
        private LocalTime time;
        private LocalDateTime stamp;
        private LocalDate day;
        private List<String> texts;

        public List<String> getTags() {
            return tags;
        }

        public void setTags(final List<String> tags) {
            this.tags = tags;
        }

        public LocalTime[] getTimes() {
            return times;
        }

        public void setTimes(final LocalTime[] times) {
            this.times = times;
        }

        public List<LocalTime> getTimeList() {
            return timeList;
        }

        public void setTimeList(final List<LocalTime> timeList) {
            this.timeList = timeList;
        }

        public LocalDateTime[] getStamps() {
            return stamps;
        }

        public void setStamps(final LocalDateTime[] stamps) {
            this.stamps = stamps;
        }

        public Set<LocalDateTime> getStampSet() {
            return stampSet;
        }

        public void setStampSet(final Set<LocalDateTime> stampSet) {
            this.stampSet = stampSet;
        }

        public LocalDate[] getDays() {
            return days;
        }

        public void setDays(final LocalDate[] days) {
            this.days = days;
        }

        public Instant[] getInstants() {
            return instants;
        }

        public void setInstants(final Instant[] instants) {
            this.instants = instants;
        }

        public String[] getHosts() {
            return hosts;
        }

        public void setHosts(final String[] hosts) {
            this.hosts = hosts;
        }

        public LocalTime getTime() {
            return time;
        }

        public void setTime(final LocalTime time) {
            this.time = time;
        }

        public LocalDateTime getStamp() {
            return stamp;
        }

        public void setStamp(final LocalDateTime stamp) {
            this.stamp = stamp;
        }

        public LocalDate getDay() {
            return day;
        }

        public void setDay(final LocalDate day) {
            this.day = day;
        }

        public List<String> getTexts() {
            return texts;
        }

        public void setTexts(final List<String> texts) {
            this.texts = texts;
        }
    }

    public static class IntListBean {
        private List<Integer> nums;

        public List<Integer> getNums() {
            return nums;
        }

        public void setNums(final List<Integer> nums) {
            this.nums = nums;
        }
    }

    public static class ArrayAndContainerBean {
        private List<String> listStr;
        private Object[] objArr;
        private String[] strArr;

        public List<String> getListStr() {
            return listStr;
        }

        public void setListStr(final List<String> listStr) {
            this.listStr = listStr;
        }

        public Object[] getObjArr() {
            return objArr;
        }

        public void setObjArr(final Object[] objArr) {
            this.objArr = objArr;
        }

        public String[] getStrArr() {
            return strArr;
        }

        public void setStrArr(final String[] strArr) {
            this.strArr = strArr;
        }
    }

    public static class ArrayTargetBean {
        private List<LocalTime> times;
        private Set<Integer> intSet;
        private Integer[] intArr;
        private String[] strArr;
        private List<String> strList;
        private List<Long> longList;
        private List<byte[]> blobs;
        private List<ByteBuffer> bufs;
        private List<int[]> intArrays;
        private List<String[]> strArrays;
        private List<Object> objList;
        private ByteBuffer buf;

        public List<int[]> getIntArrays() {
            return intArrays;
        }

        public void setIntArrays(final List<int[]> intArrays) {
            this.intArrays = intArrays;
        }

        public List<String[]> getStrArrays() {
            return strArrays;
        }

        public void setStrArrays(final List<String[]> strArrays) {
            this.strArrays = strArrays;
        }

        public List<Object> getObjList() {
            return objList;
        }

        public void setObjList(final List<Object> objList) {
            this.objList = objList;
        }

        public ByteBuffer getBuf() {
            return buf;
        }

        public void setBuf(final ByteBuffer buf) {
            this.buf = buf;
        }

        public List<LocalTime> getTimes() {
            return times;
        }

        public void setTimes(final List<LocalTime> times) {
            this.times = times;
        }

        public Set<Integer> getIntSet() {
            return intSet;
        }

        public void setIntSet(final Set<Integer> intSet) {
            this.intSet = intSet;
        }

        public Integer[] getIntArr() {
            return intArr;
        }

        public void setIntArr(final Integer[] intArr) {
            this.intArr = intArr;
        }

        public String[] getStrArr() {
            return strArr;
        }

        public void setStrArr(final String[] strArr) {
            this.strArr = strArr;
        }

        public List<String> getStrList() {
            return strList;
        }

        public void setStrList(final List<String> strList) {
            this.strList = strList;
        }

        public List<Long> getLongList() {
            return longList;
        }

        public void setLongList(final List<Long> longList) {
            this.longList = longList;
        }

        public List<byte[]> getBlobs() {
            return blobs;
        }

        public void setBlobs(final List<byte[]> blobs) {
            this.blobs = blobs;
        }

        public List<ByteBuffer> getBufs() {
            return bufs;
        }

        public void setBufs(final List<ByteBuffer> bufs) {
            this.bufs = bufs;
        }
    }

    public static class IdName {
        private int id;
        private String name;

        public int getId() {
            return id;
        }

        public void setId(final int id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class SimpleTextBean {
        private String s;

        public String getS() {
            return s;
        }

        public void setS(final String s) {
            this.s = s;
        }
    }

    public static class MapTexts {
        private String s;
        private List<String> ls;
        private Set<String> ss;
        private String[] sa;
        private com.landawn.abacus.util.u.Optional<List<String>> ols;
        private Map<String, List<String>> uml;
        private Map<String, String> ums;
        private List<Map<String, String>> lm;

        public String getS() {
            return s;
        }

        public void setS(final String s) {
            this.s = s;
        }

        public List<String> getLs() {
            return ls;
        }

        public void setLs(final List<String> ls) {
            this.ls = ls;
        }

        public Set<String> getSs() {
            return ss;
        }

        public void setSs(final Set<String> ss) {
            this.ss = ss;
        }

        public String[] getSa() {
            return sa;
        }

        public void setSa(final String[] sa) {
            this.sa = sa;
        }

        public com.landawn.abacus.util.u.Optional<List<String>> getOls() {
            return ols;
        }

        public void setOls(final com.landawn.abacus.util.u.Optional<List<String>> ols) {
            this.ols = ols;
        }

        public Map<String, List<String>> getUml() {
            return uml;
        }

        public void setUml(final Map<String, List<String>> uml) {
            this.uml = uml;
        }

        public Map<String, String> getUms() {
            return ums;
        }

        public void setUms(final Map<String, String> ums) {
            this.ums = ums;
        }

        public List<Map<String, String>> getLm() {
            return lm;
        }

        public void setLm(final List<Map<String, String>> lm) {
            this.lm = lm;
        }
    }

    public static class RowAndWrapperBean {
        private Row nested;
        private Optional<String> wrapped;

        public Row getNested() {
            return nested;
        }

        public void setNested(final Row nested) {
            this.nested = nested;
        }

        public Optional<String> getWrapped() {
            return wrapped;
        }

        public void setWrapped(final Optional<String> wrapped) {
            this.wrapped = wrapped;
        }
    }

    public static class BoundLongList extends ArrayList<Long> {
        private static final long serialVersionUID = 1L;
    }

    public static class BoundStringIntMap extends HashMap<String, Integer> {
        private static final long serialVersionUID = 1L;
    }

    @SuppressWarnings("rawtypes")
    public static class RawAndSpecializedBean {
        private List rawList;
        private Map rawMap;
        private Collection<String> collStr;
        private List<String> listStr;
        private BiMap<String, Number> biMap;
        private List<Optional<String>> listOpt;
        private Set<String> setStr;
        private Set<Map<String, Number>> setMapNum;
        private Set<List<String>> setListStr;
        private Set<LocalTime> setTime;
        private Set<List<Number>> setListNum;
        private List<Comparable<String>> listCompStr;
        private List<Map<String, Object>> listMapObj;
        private String[] strArr;
        private List<int[]> listIntArr;
        private Set<List<Map<String, Number>>> setListMapNum;
        private Set<List<LocalTime>> setListTime;
        private Set<List<Map<String, Object>>> setListUdtMap;
        private Object[] objArr;

        public List getRawList() {
            return rawList;
        }

        public void setRawList(final List rawList) {
            this.rawList = rawList;
        }

        public Map getRawMap() {
            return rawMap;
        }

        public void setRawMap(final Map rawMap) {
            this.rawMap = rawMap;
        }

        public Collection<String> getCollStr() {
            return collStr;
        }

        public void setCollStr(final Collection<String> collStr) {
            this.collStr = collStr;
        }

        public List<String> getListStr() {
            return listStr;
        }

        public void setListStr(final List<String> listStr) {
            this.listStr = listStr;
        }

        public BiMap<String, Number> getBiMap() {
            return biMap;
        }

        public void setBiMap(final BiMap<String, Number> biMap) {
            this.biMap = biMap;
        }

        public List<Optional<String>> getListOpt() {
            return listOpt;
        }

        public void setListOpt(final List<Optional<String>> listOpt) {
            this.listOpt = listOpt;
        }

        public Set<String> getSetStr() {
            return setStr;
        }

        public void setSetStr(final Set<String> setStr) {
            this.setStr = setStr;
        }

        public Set<Map<String, Number>> getSetMapNum() {
            return setMapNum;
        }

        public void setSetMapNum(final Set<Map<String, Number>> setMapNum) {
            this.setMapNum = setMapNum;
        }

        public Set<List<String>> getSetListStr() {
            return setListStr;
        }

        public void setSetListStr(final Set<List<String>> setListStr) {
            this.setListStr = setListStr;
        }

        public Set<LocalTime> getSetTime() {
            return setTime;
        }

        public void setSetTime(final Set<LocalTime> setTime) {
            this.setTime = setTime;
        }

        public Set<List<Number>> getSetListNum() {
            return setListNum;
        }

        public void setSetListNum(final Set<List<Number>> setListNum) {
            this.setListNum = setListNum;
        }

        public List<Comparable<String>> getListCompStr() {
            return listCompStr;
        }

        public void setListCompStr(final List<Comparable<String>> listCompStr) {
            this.listCompStr = listCompStr;
        }

        public List<Map<String, Object>> getListMapObj() {
            return listMapObj;
        }

        public void setListMapObj(final List<Map<String, Object>> listMapObj) {
            this.listMapObj = listMapObj;
        }

        public String[] getStrArr() {
            return strArr;
        }

        public void setStrArr(final String[] strArr) {
            this.strArr = strArr;
        }

        public List<int[]> getListIntArr() {
            return listIntArr;
        }

        public void setListIntArr(final List<int[]> listIntArr) {
            this.listIntArr = listIntArr;
        }

        public Set<List<Map<String, Number>>> getSetListMapNum() {
            return setListMapNum;
        }

        public void setSetListMapNum(final Set<List<Map<String, Number>>> setListMapNum) {
            this.setListMapNum = setListMapNum;
        }

        public Set<List<LocalTime>> getSetListTime() {
            return setListTime;
        }

        public void setSetListTime(final Set<List<LocalTime>> setListTime) {
            this.setListTime = setListTime;
        }

        public Set<List<Map<String, Object>>> getSetListUdtMap() {
            return setListUdtMap;
        }

        public void setSetListUdtMap(final Set<List<Map<String, Object>>> setListUdtMap) {
            this.setListUdtMap = setListUdtMap;
        }

        public Object[] getObjArr() {
            return objArr;
        }

        public void setObjArr(final Object[] objArr) {
            this.objArr = objArr;
        }
    }
}
