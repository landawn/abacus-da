/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra.v3;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.ListIterator;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;

import com.datastax.driver.core.CodecRegistry;
import com.datastax.driver.core.ColumnDefinitions;
import com.datastax.driver.core.DataType;
import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.ResultSetFuture;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Statement;
import com.datastax.driver.core.UserType;
import com.datastax.driver.core.exceptions.CodecNotFoundException;
import com.google.common.util.concurrent.Futures;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.u.Nullable;
import com.landawn.abacus.util.stream.Stream;

public class CassandraV3DeepReview2026Test extends TestBase {

    @Test
    public void testExtractDataAndToEntityConvertContainersArraysAndWrappers() throws Exception {
        final Date timestamp = new Date(1_746_094_530_000L);
        final LocalDateTime expectedLdt = LocalDateTime.ofInstant(timestamp.toInstant(), ZoneId.systemDefault());
        final InetAddress expectedInet = InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 });

        final String[] names = { "longList", "longMap", "longArray", "createdAt", "host", "holderList" };
        final DataType[] types = { DataType.list(DataType.cint()), DataType.map(DataType.text(), DataType.cint()), DataType.list(DataType.cint()),
                DataType.timestamp(), DataType.inet(), DataType.list(DataType.cint()) };
        final Object[][] rowValues = { { List.of(10, 20), Map.of("k", 30), List.of(40, 50), timestamp, expectedInet, List.of(60) } };

        final var dataset = CassandraExecutor.extractData(rows(names, types, rowValues), RichV3TargetBean.class);
        assertEquals(List.of(10L, 20L), dataset.getColumn("longList").get(0));
        assertInstanceOf(Long.class, ((List<?>) dataset.getColumn("longList").get(0)).get(0));
        assertEquals(Map.of("k", 30L), dataset.getColumn("longMap").get(0));
        assertArrayEquals(new Long[] { 40L, 50L }, (Long[]) dataset.getColumn("longArray").get(0));
        assertEquals(java.util.Optional.of(expectedLdt), dataset.getColumn("createdAt").get(0));
        assertEquals(Nullable.of("127.0.0.1"), dataset.getColumn("host").get(0));
        assertEquals(Holder.of(List.of(60L)), dataset.getColumn("holderList").get(0));

        final RichV3TargetBean entity = CassandraExecutor.toEntity(rows(names, types, rowValues).one(), RichV3TargetBean.class);
        assertEquals(List.of(10L, 20L), entity.getLongList());
        assertEquals(Map.of("k", 30L), entity.getLongMap());
        assertArrayEquals(new Long[] { 40L, 50L }, entity.getLongArray());
        assertEquals(java.util.Optional.of(expectedLdt), entity.getCreatedAt());
        assertEquals(Nullable.of("127.0.0.1"), entity.getHost());
        assertEquals(List.of(60L), entity.getHolderList().value());
    }

    @Test
    public void testRawRowTargetShortCircuitsOnMultiColumnRowsSyncAndAsync() throws Exception {
        final String[] colNames = { "id", "name" };
        final DataType[] colTypes = { DataType.cint(), DataType.text() };

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.cint(), "id");
            when(fixture.session.execute(any(Statement.class))).thenAnswer(inv -> rows(colNames, colTypes, new Object[][] { { 1, "Ada" } }));

            final Row onlyOne = fixture.executor.findFirst(Row.class, "SELECT id, name FROM users WHERE id = ?", 1).orElseThrow();
            assertEquals(1, onlyOne.getObject(0));
            assertEquals("Ada", onlyOne.getObject(1));

            try (Stream<Row> rowStream = fixture.executor.stream(Row.class, "SELECT id, name FROM users WHERE id = ?", 1)) {
                final List<Row> streamed = rowStream.toList();
                assertEquals(1, streamed.size());
                assertEquals("Ada", streamed.get(0).getObject(1));
            }

            final ResultSet multiRs = rows(colNames, colTypes, new Object[][] { { 2, "Grace" } });
            final List<Row> listed = CassandraExecutor.toList(multiRs, Row.class);
            assertEquals(1, listed.size());
            assertEquals(2, listed.get(0).getObject(0));

            final ResultSet asyncRs = rows(colNames, colTypes, new Object[][] { { 3, "Linus" } });
            final ResultSetFuture rsFuture = mockResultSetFuture(asyncRs);
            when(fixture.session.executeAsync(any(Statement.class))).thenReturn(rsFuture);

            final Row foundAsync = fixture.executor.async().findFirst(Row.class, "SELECT id, name FROM users WHERE id = ?", 3).get().orElseThrow();
            assertEquals(3, foundAsync.getObject(0));
            assertEquals("Linus", foundAsync.getObject(1));
        }
    }

    @Test
    public void testPositionalSpSingleMapAndCollectionAndSingleMarkerMapDisambiguation() throws Exception {
        final DataType mapType = DataType.map(DataType.text(), DataType.cint());
        final Map<String, Integer> mapValue = Map.of("otherKey", 9);

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(mapType, "longMap");
            when(fixture.session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));
            fixture.executor.delete(RichV3TargetBean.class, Filters.eq("longMap", mapValue));
            assertEquals(1, fixture.values.size());
            assertEquals(mapValue, fixture.values.get(0)[0]);

            fixture.values.clear();
            final ResultSetFuture rsFuture = mockResultSetFuture(mock(ResultSet.class));
            when(fixture.session.executeAsync(any(Statement.class))).thenReturn(rsFuture);
            fixture.executor.async().delete(RichV3TargetBean.class, Filters.eq("longMap", mapValue)).get();
            assertEquals(1, fixture.values.size());
            assertEquals(mapValue, fixture.values.get(0)[0]);

            fixture.values.clear();
            final Map<String, Integer> columnMap = Map.of("longMap", 123);
            fixture.executor.execute("UPDATE items SET longMap = ? WHERE id = 1", columnMap);
            assertEquals(columnMap, fixture.values.get(0)[0]);
        }

        try (CassandraTestFixture scalarFixture = new CassandraTestFixture()) {
            scalarFixture.columns(DataType.cint(), "id");
            when(scalarFixture.session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));

            scalarFixture.executor.execute("DELETE FROM items WHERE id = ?", Map.of("id", 42));
            assertEquals(42, scalarFixture.values.get(0)[0]);

            scalarFixture.values.clear();
            scalarFixture.executor.execute("DELETE FROM items WHERE id = ?", Set.of(77));
            assertEquals(77, scalarFixture.values.get(0)[0]);
        }

        // An SP-generated parameter is one positional column value: a String[] for a list<text> column is bound as that list, not
        // unpacked into two parameters (earlier versions: IllegalArgumentException "Too many parameters ... expected 1 but got 2"). Sync and async.
        try (CassandraTestFixture listFixture = new CassandraTestFixture()) {
            listFixture.columns(DataType.list(DataType.text()), "tags");
            when(listFixture.session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));
            listFixture.executor.delete(TagsBean.class, Filters.eq("tags", new String[] { "a", "b" }));
            assertEquals(1, listFixture.values.size());
            assertEquals(1, listFixture.values.get(0).length);
            assertEquals(List.of("a", "b"), listFixture.values.get(0)[0]);

            listFixture.values.clear();
            final ResultSetFuture rsFuture = mockResultSetFuture(mock(ResultSet.class));
            when(listFixture.session.executeAsync(any(Statement.class))).thenReturn(rsFuture);
            listFixture.executor.async().delete(TagsBean.class, Filters.eq("tags", new String[] { "a", "b" })).get();
            assertEquals(1, listFixture.values.size());
            assertEquals(1, listFixture.values.get(0).length);
            assertEquals(List.of("a", "b"), listFixture.values.get(0)[0]);
        }

        // A Map keyed by a single positional marker's column name, whose value is the map column's value, is the named-parameter
        // container: {a=1} is bound (the earlier code bound the outer map {tags={a=1}}).
        try (CassandraTestFixture mapFixture = new CassandraTestFixture()) {
            mapFixture.columns(DataType.map(DataType.text(), DataType.cint()), "tags");
            when(mapFixture.session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));
            mapFixture.executor.execute("UPDATE t SET tags = ? WHERE id = 1", Map.of("tags", Map.of("a", 1)));
            assertEquals(Map.of("a", 1), mapFixture.values.get(0)[0]);
        }

        // A single-element Collection whose element is the list column's value is unwrapped because the list<int> codec does not
        // accept the outer collection: [1, 2] is bound (the earlier code bound [[1, 2]]); a List the codec accepts is bound as is.
        try (CassandraTestFixture nestedFixture = new CassandraTestFixture()) {
            nestedFixture.columns(DataType.list(DataType.cint()), "nums");
            when(nestedFixture.session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));
            nestedFixture.executor.execute("UPDATE t SET nums = ? WHERE id = 1", List.of(List.of(1, 2)));
            assertEquals(List.of(1, 2), nestedFixture.values.get(0)[0]);

            nestedFixture.values.clear();
            nestedFixture.executor.execute("UPDATE t SET nums = ? WHERE id = 1", List.of(1, 2));
            assertEquals(List.of(1, 2), nestedFixture.values.get(0)[0]);
        }
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testUdtCodecWritesListIntoSetFieldAndSetIntoListField() throws Exception {
        final CodecRegistry registry = new CodecRegistry();
        final UserType setUdt = userType(registry, "nums", DataType.set(DataType.cint()));
        final UserType listUdt = userType(registry, "nums", DataType.list(DataType.cint()));
        final CassandraExecutor.UDTCodec<Map> setCodec = CassandraExecutor.UDTCodec.create(setUdt, Map.class);
        final CassandraExecutor.UDTCodec<Map> listCodec = CassandraExecutor.UDTCodec.create(listUdt, Map.class);

        // A List for a set<int> field, and a Set for a list<int> field, are written as the field's collection kind (the narrowed
        // container guards made both fail with CodecNotFoundException).
        final Map decodedSet = setCodec.deserialize(setCodec.serialize(Map.of("nums", new ArrayList<>(List.of(1, 2, 1))), ProtocolVersion.V4),
                ProtocolVersion.V4);
        assertEquals(Set.of(1, 2), decodedSet.get("nums"));

        final Map decodedList = listCodec.deserialize(listCodec.serialize(Map.of("nums", new java.util.LinkedHashSet<>(List.of(3, 4))), ProtocolVersion.V4),
                ProtocolVersion.V4);
        assertEquals(List.of(3, 4), decodedList.get("nums"));

        // A bean List<Integer> property for a set<int> field, and a Set<Integer> property for a list<int> field.
        final CassandraExecutor.UDTCodec<UdtListBean> listBeanCodec = CassandraExecutor.UDTCodec.create(setUdt, UdtListBean.class);
        final UdtListBean listBean = new UdtListBean();
        listBean.setNums(new ArrayList<>(List.of(5, 6)));
        assertEquals(Set.of(5, 6), Set.copyOf(listBeanCodec.deserialize(listBeanCodec.serialize(listBean, ProtocolVersion.V4), ProtocolVersion.V4).getNums()));
        assertEquals(Set.of(5, 6), setCodec.deserialize(listBeanCodec.serialize(listBean, ProtocolVersion.V4), ProtocolVersion.V4).get("nums"));

        final CassandraExecutor.UDTCodec<UdtSetBean> setBeanCodec = CassandraExecutor.UDTCodec.create(listUdt, UdtSetBean.class);
        final UdtSetBean setBean = new UdtSetBean();
        setBean.setNums(new java.util.LinkedHashSet<>(List.of(7, 8)));
        assertEquals(List.of(7, 8), listCodec.deserialize(setBeanCodec.serialize(setBean, ProtocolVersion.V4), ProtocolVersion.V4).get("nums"));

        // A collection for a non-collection field keeps the codec lookup (no setList/setSet with the field's scalar codec).
        final CassandraExecutor.UDTCodec<Map> intCodec = CassandraExecutor.UDTCodec.create(userType(registry, "nums", DataType.cint()), Map.class);
        assertThrows(CodecNotFoundException.class, () -> intCodec.serialize(Map.of("nums", List.of(1, 2)), ProtocolVersion.V4));
    }

    @Test
    public void testExtractDataConvertsBlobForParameterizedCollectionPropertyLikeToEntity() throws Exception {
        final String[] names = { "blobs" };
        final DataType[] types = { DataType.blob() };
        final Object[][] rowValues = { { ByteBuffer.wrap(new byte[] { 1, 2 }) } };

        // A blob column for a List<byte[]> property is the list of the blob's bytes in the Dataset, as toEntity stores it (the
        // Dataset held a List of the raw ByteBuffer).
        final List<?> cell = (List<?>) CassandraExecutor.extractData(rows(names, types, rowValues), BlobListBean.class).getColumn("blobs").get(0);
        assertEquals(1, cell.size());
        assertArrayEquals(new byte[] { 1, 2 }, (byte[]) cell.get(0));

        final List<byte[]> entityBlobs = CassandraExecutor.toEntity(rows(names, types, rowValues).one(), BlobListBean.class).getBlobs();
        assertEquals(1, entityBlobs.size());
        assertArrayEquals((byte[]) cell.get(0), entityBlobs.get(0));
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testUdtTimestampFieldRejectsLossyNumberDirectAndWrapped() throws Exception {
        final CodecRegistry registry = new CodecRegistry();
        final CassandraExecutor.UDTCodec<Map> codec = CassandraExecutor.UDTCodec.create(userType(registry, "ts", DataType.timestamp()), Map.class);

        // A fractional number has no exact timestamp: rejected with the driver's CodecNotFoundException (the earlier code stored new Date(1)),
        // also when wrapped in an Optional (unwrapped, then rejected the same way).
        assertThrows(CodecNotFoundException.class, () -> codec.serialize(Map.of("ts", 1.5), ProtocolVersion.V4));
        assertThrows(CodecNotFoundException.class, () -> codec.serialize(Map.of("ts", java.util.Optional.of(1.5)), ProtocolVersion.V4));

        // A whole number of milliseconds is still accepted.
        assertEquals(new Date(1000L), codec.deserialize(codec.serialize(Map.of("ts", 1000L), ProtocolVersion.V4), ProtocolVersion.V4).get("ts"));
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testWrapperPropertiesConvertTimeAndTimestampValuesForColumnsAndUdtFields() throws Exception {
        final LocalTime oneAm = LocalTime.of(1, 0);
        final String[] names = { "nanos" };
        final DataType[] types = { DataType.time() };
        final Object[][] rowValues = { { oneAm.toNanoOfDay() } };

        // A time column's Long nanoseconds for an Optional<LocalTime> property: the time of day, in the Dataset (earlier versions: the raw
        // Optional[3600000000000]) and in toEntity/toList (earlier versions: read as epoch milliseconds).
        assertEquals(java.util.Optional.of(oneAm),
                CassandraExecutor.extractData(rows(names, types, rowValues), WrappedTimeBean.class).getColumn("nanos").get(0));
        assertEquals(java.util.Optional.of(oneAm), CassandraExecutor.toEntity(rows(names, types, rowValues).one(), WrappedTimeBean.class).getNanos());
        assertEquals(java.util.Optional.of(oneAm), CassandraExecutor.toList(rows(names, types, rowValues), WrappedTimeBean.class).get(0).getNanos());

        final CodecRegistry registry = new CodecRegistry();

        // A UDT timestamp field for an Optional<LocalDateTime> bean property (earlier versions: DateTimeParseException).
        final UserType timestampUdt = userType(registry, "ts", DataType.timestamp());
        final CassandraExecutor.UDTCodec<Map> timestampMapCodec = CassandraExecutor.UDTCodec.create(timestampUdt, Map.class);
        final CassandraExecutor.UDTCodec<UdtTimestampBean> timestampBeanCodec = CassandraExecutor.UDTCodec.create(timestampUdt, UdtTimestampBean.class);
        assertEquals(java.util.Optional.of(LocalDateTime.ofInstant(java.time.Instant.EPOCH, ZoneId.systemDefault())),
                timestampBeanCodec.deserialize(timestampMapCodec.serialize(Map.of("ts", new Date(0)), ProtocolVersion.V4), ProtocolVersion.V4).getTs());

        // A UDT time field (Long nanoseconds) for an Optional<LocalTime> bean property (earlier versions: read as epoch milliseconds).
        final UserType timeUdt = userType(registry, "ts", DataType.time());
        final CassandraExecutor.UDTCodec<Map> timeMapCodec = CassandraExecutor.UDTCodec.create(timeUdt, Map.class);
        final CassandraExecutor.UDTCodec<UdtTimeBean> timeBeanCodec = CassandraExecutor.UDTCodec.create(timeUdt, UdtTimeBean.class);
        assertEquals(java.util.Optional.of(oneAm),
                timeBeanCodec.deserialize(timeMapCodec.serialize(Map.of("ts", oneAm.toNanoOfDay()), ProtocolVersion.V4), ProtocolVersion.V4).getTs());
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testUdtCodecGuardsMismatchedContainerFieldTypesUnwrapsWrappersAndRejectsObjectClass() throws Exception {
        final CodecRegistry registry = new CodecRegistry();
        final UserType nestedUdt = userType(registry, "k", DataType.text());
        final CassandraExecutor.UDTCodec<Map> nestedMapCodec = CassandraExecutor.UDTCodec.create(nestedUdt, Map.class);
        registry.register(nestedMapCodec);

        final UserType outerUdt = userType(registry, "name", DataType.text(), "count", DataType.cint(), "nested", nestedUdt);

        final CassandraExecutor.UDTCodec<Map> outerCodec = CassandraExecutor.UDTCodec.create(outerUdt, Map.class);

        final Map<String, Object> validInput = new LinkedHashMap<>();
        validInput.put("name", java.util.Optional.of("Ada"));
        validInput.put("count", Nullable.empty());
        validInput.put("nested", Map.of("k", "val"));

        final Map decoded = outerCodec.deserialize(outerCodec.serialize(validInput, ProtocolVersion.V4), ProtocolVersion.V4);
        assertEquals("Ada", decoded.get("name"));
        assertNull(decoded.get("count"));
        assertEquals(Map.of("k", "val"), decoded.get("nested"));

        // Passing a List to an INT field throws the driver's CodecNotFoundException from the codec lookup (the earlier code wrote it through
        // setList with the INT field's own codec, which failed with ClassCastException).
        assertThrows(CodecNotFoundException.class, () -> outerCodec.serialize(Map.of("count", List.of(1, 2)), ProtocolVersion.V4));

        // A UDTCodec for Object.class has no value layout: a plain Object is rejected with IllegalArgumentException (as before), and
        // so are a List and a Map, which the earlier code serialized as if the codec were a Collection or Map codec.
        final CassandraExecutor.UDTCodec<Object> objectCodec = CassandraExecutor.UDTCodec.create(outerUdt, Object.class);
        assertThrows(IllegalArgumentException.class, () -> objectCodec.serialize(new Object(), ProtocolVersion.V4));
        final IllegalArgumentException listFailure = assertThrows(IllegalArgumentException.class,
                () -> objectCodec.serialize(List.of(1, "x"), ProtocolVersion.V4));
        assertTrue(listFailure.getMessage().contains("Invalid Java class type"), listFailure.getMessage());
        final IllegalArgumentException mapFailure = assertThrows(IllegalArgumentException.class,
                () -> objectCodec.serialize(Map.of("count", 1), ProtocolVersion.V4));
        assertTrue(mapFailure.getMessage().contains("Invalid Java class type"), mapFailure.getMessage());
    }

    // g3: a single (non-collection) column read into a parameterized collection or object-array property is its only element,
    // converted as a scalar property of the element type is, on the Dataset, toEntity and toList paths alike; a null column stays null.
    // Columns: name, CQL type, driver value, expected property value.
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
        final com.landawn.abacus.parser.ParserUtil.BeanInfo beanInfo = com.landawn.abacus.parser.ParserUtil.getBeanInfo(SingleElementBean.class);
        final var dataset = CassandraExecutor.extractData(rows(names, types, rowValues), SingleElementBean.class);
        final ResultSet entityRows = rows(names, types, rowValues);
        final SingleElementBean entity = CassandraExecutor.toEntity(entityRows.one(), SingleElementBean.class);
        final SingleElementBean nullEntity = CassandraExecutor.toEntity(entityRows.one(), SingleElementBean.class);
        final List<SingleElementBean> listed = CassandraExecutor.toList(rows(names, types, rowValues), SingleElementBean.class);
        final List<org.junit.jupiter.api.function.Executable> checks = new ArrayList<>();

        for (int i = 0; i < count; i++) {
            final String name = names[i];
            final Object want = expected[i];
            checks.add(() -> assertSingleElementValue(want, dataset.getColumn(name).get(0), "Dataset " + name));
            checks.add(() -> assertSingleElementValue(want, beanInfo.getPropValue(entity, name), "toEntity " + name));
            checks.add(() -> assertSingleElementValue(want, beanInfo.getPropValue(listed.get(0), name), "toList " + name));
            checks.add(() -> assertNull(dataset.getColumn(name).get(1), "Dataset null " + name));
            checks.add(() -> assertNull(beanInfo.getPropValue(nullEntity, name), "toEntity null " + name));
        }

        org.junit.jupiter.api.Assertions.assertAll(checks);
    }

    private static void assertSingleElementValue(final Object expected, final Object actual, final String message) {
        if (expected instanceof final Object[] expectedArray) {
            assertInstanceOf(expectedArray.getClass(), actual, message);
            assertArrayEquals(expectedArray, (Object[]) actual, message);
        } else {
            assertEquals(expected, actual, message);

            if (expected instanceof final Collection<?> expectedCollection && !expectedCollection.isEmpty()) {
                // Element types too: the earlier code's Dataset held an Integer in a List<String> (equal to nothing, but checked explicitly).
                assertInstanceOf(expectedCollection.iterator().next().getClass(), ((Collection<?>) actual).iterator().next(), message);
            }
        }
    }

    @Test
    public void testIntColumnIntoListOfStringPropertyAgreesOnDatasetAndEntityPaths() {
        // Before the fix: the Dataset held [3] (an Integer, via the raw-class N.convert) where toEntity held ["3"].
        assertSingleElementColumns("tags", DataType.cint(), 3, List.of("3"));
    }

    @Test
    public void testTimeColumnIntoLocalTimeArrayOrListPropertyIsNanosOfDay() {
        // Before the fix: the driver's Long nanoseconds since midnight were read as epoch milliseconds on both paths.
        final LocalTime time = LocalTime.of(1, 2, 3, 456_789_000);
        assertSingleElementColumns("times", DataType.time(), time.toNanoOfDay(), new LocalTime[] { time }, "timeList", DataType.time(), time.toNanoOfDay(),
                List.of(time),
                // The scalar property, unchanged.
                "time", DataType.time(), time.toNanoOfDay(), time);
    }

    @Test
    public void testTimestampColumnIntoLocalDateTimeOrInstantArrayOrSetPropertyMatchesScalarPath() {
        // Before the fix: a timestamp's Date into a LocalDateTime[] failed with ParsingException on both paths. The element is converted as the
        // scalar LocalDateTime property is: in the JVM default zone.
        final Date timestamp = new Date(1_746_094_530_123L);
        final LocalDateTime dateTime = LocalDateTime.ofInstant(timestamp.toInstant(), ZoneId.systemDefault());
        assertSingleElementColumns("stamps", DataType.timestamp(), timestamp, new LocalDateTime[] { dateTime }, "stampSet", DataType.timestamp(), timestamp,
                Set.of(dateTime), "instants", DataType.timestamp(), timestamp, new java.time.Instant[] { timestamp.toInstant() },
                // The scalar property, unchanged.
                "stamp", DataType.timestamp(), timestamp, dateTime);
    }

    @Test
    public void testDateInetAndTextColumnsIntoSingleElementContainersMatchScalarPathAndTextIsUnchanged() throws Exception {
        // 0001-01-01, the common sentinel: the driver LocalDate's text ("1-01-01") is no ISO date, so the day comes from its epoch day.
        final java.time.LocalDate date = java.time.LocalDate.of(1, 1, 1);
        final com.datastax.driver.core.LocalDate driverDay = com.datastax.driver.core.LocalDate.fromYearMonthDay(1, 1, 1);
        assertSingleElementColumns("days", DataType.date(), driverDay, new java.time.LocalDate[] { date }, "hosts", DataType.inet(),
                InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 }), new String[] { "127.0.0.1" },
                // The scalar property, unchanged.
                "day", DataType.date(), driverDay, date,
                // Text keeps N.convert's text-form conversion of the whole container.
                "texts", DataType.text(), "solo", List.of("solo"));
    }

    // The value a column reads into on the Dataset path and on the toEntity path, as {dataset, entity}; a failure is its class.
    private static Object[] readBothWays(final String name, final DataType cqlType, final Object value) {
        final Object[] result = new Object[2];
        final String[] names = { name };
        final DataType[] types = { cqlType };
        final Object[][] rowValues = { { value } };

        try {
            result[0] = CassandraExecutor.extractData(rows(names, types, rowValues), UdtContainerBean.class).getColumn(name).get(0);
        } catch (final RuntimeException e) {
            result[0] = e.getClass();
        }

        try {
            final UdtContainerBean entity = CassandraExecutor.toEntity(rows(names, types, rowValues).one(), UdtContainerBean.class);
            result[1] = com.landawn.abacus.parser.ParserUtil.getBeanInfo(UdtContainerBean.class).getPropValue(entity, name);
        } catch (final RuntimeException e) {
            result[1] = e.getClass();
        }

        return result;
    }

    private static void assertReadsBothWays(final Object expected, final String name, final DataType cqlType, final Object value) {
        final Object[] actual = readBothWays(name, cqlType, value);

        for (int i = 0; i < 2; i++) {
            final String message = (i == 0 ? "Dataset " : "toEntity ") + name + " <- " + cqlType;

            if (expected instanceof final Object[] expectedArray) {
                assertInstanceOf(expectedArray.getClass(), actual[i], message);
                assertArrayEquals(expectedArray, (Object[]) actual[i], message);
            } else {
                assertEquals(expected, actual[i], message);
            }
        }
    }

    @Test
    public void testUdtAndTupleValuesIntoContainerPropertiesAgreeOnDatasetAndEntityPaths() throws Exception {
        // g3: extractData converted a UDT or tuple value by the raw class or kept it whole, so the Dataset held the bare UDTValue in a
        // List<String>, List<UdtAddr>, Object[] or Map<String, Object>[] property where toEntity held its CQL text, the mapped bean,
        // an Object[] of it or an array of its field map. Both paths now apply the same struct rules (see toStructValue).
        final CodecRegistry registry = new CodecRegistry();
        final UserType udt = userType(registry, "a", DataType.cint(), "b", DataType.text());
        final com.datastax.driver.core.UDTValue udtValue = udt.newValue().setInt("a", 1).setString("b", "x");
        final com.datastax.driver.core.TupleType tupleType = com.datastax.driver.core.TupleType.of(ProtocolVersion.V4, registry, DataType.cint(),
                DataType.text());
        final com.datastax.driver.core.TupleValue tuple = tupleType.newValue(1, "x");
        final UdtAddr addr = new UdtAddr(1, "x");
        final Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("a", 1);
        fields.put("b", "x");

        org.junit.jupiter.api.Assertions.assertAll(
                // A UDT read into a map is its field map; into a bean, that bean; into text, its CQL literal.
                () -> assertReadsBothWays(fields, "mapObj", udt, udtValue), () -> assertReadsBothWays(Map.of("a", "1", "b", "x"), "mapStr", udt, udtValue),
                () -> assertReadsBothWays(addr, "addr", udt, udtValue), () -> assertReadsBothWays("{a:1,b:'x'}", "str", udt, udtValue),
                () -> assertReadsBothWays(udtValue, "obj", udt, udtValue),
                // A collection or object array holds it as its only element, converted by the same rules.
                () -> assertReadsBothWays(List.of(udtValue), "objList", udt, udtValue),
                () -> assertReadsBothWays(List.of("{a:1,b:'x'}"), "listStr", udt, udtValue),
                () -> assertReadsBothWays(List.of(addr), "beanList", udt, udtValue), () -> assertReadsBothWays(Set.of(addr), "beanSet", udt, udtValue),
                () -> assertReadsBothWays(List.of(addr), "beanColl", udt, udtValue),
                () -> assertReadsBothWays(new Object[] { udtValue }, "objArr", udt, udtValue),
                () -> assertReadsBothWays(new UdtAddr[] { addr }, "beanArr", udt, udtValue),
                () -> assertReadsBothWays(new Map[] { fields }, "mapArr", udt, udtValue),
                // A list<frozen<udt>> column: each element by the same rules.
                () -> assertReadsBothWays(List.of(addr, addr), "beanList", DataType.list(udt, true), List.of(udtValue, udtValue)),
                // A tuple: no field names, so a map or bean rejects it; a list, an array or text holds it.
                () -> assertReadsBothWays(com.landawn.abacus.exception.ParsingException.class, "mapObj", tupleType, tuple),
                () -> assertReadsBothWays(com.landawn.abacus.exception.ParsingException.class, "addr", tupleType, tuple),
                () -> assertReadsBothWays(List.of(tuple), "objList", tupleType, tuple),
                () -> assertReadsBothWays(new Object[] { tuple }, "objArr", tupleType, tuple), () -> assertReadsBothWays("(1,'x')", "str", tupleType, tuple),
                () -> assertReadsBothWays(List.of("(1,'x')"), "listStr", tupleType, tuple),
                // NULL stays null.
                () -> assertReadsBothWays(null, "beanList", udt, null));
    }

    @Test
    public void testNestedUdtAndTimeFieldsInUdtFieldMapMatchTheBeanPathAndTheV4Executor() throws Exception {
        // A nested UDT field of a UDT read into a Map<String, Object> (raw Map, Optional of one) was left a raw UDTValue
        // (the text parsing before gave its field map, and a Map<String, Object> bean property of it is one), and a time field was its
        // Long nanoseconds ("3723000000000" in a Map<String, String>), where the 4.x executor holds a LocalTime.
        final CodecRegistry registry = new CodecRegistry();
        final UserType inner = userType(registry, "a", DataType.cint());
        final UserType outer = userType(registry, "a", DataType.cint(), "nested", inner, "b", DataType.text(), "t", DataType.time());
        final LocalTime time = LocalTime.of(1, 2, 3);
        final com.datastax.driver.core.UDTValue value = outer.newValue()
                .setInt("a", 1)
                .setUDTValue("nested", inner.newValue().setInt("a", 9))
                .setString("b", "x")
                .setTime("t", time.toNanoOfDay());
        final Map<String, Object> nested = new LinkedHashMap<>();
        nested.put("a", 9);
        final Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("a", 1);
        fields.put("nested", nested);
        fields.put("b", "x");
        fields.put("t", time);
        final Map<String, String> texts = new LinkedHashMap<>();
        texts.put("a", "1");
        texts.put("nested", "{a:9}");
        texts.put("b", "x");
        texts.put("t", com.landawn.abacus.util.N.convert(time, String.class));

        org.junit.jupiter.api.Assertions.assertAll(() -> assertReadsBothWays(fields, "mapObj", outer, value),
                () -> assertReadsBothWays(fields, "rawMap", outer, value), () -> assertReadsBothWays(java.util.Optional.of(fields), "optMap", outer, value),
                () -> assertReadsBothWays(texts, "mapStr", outer, value),
                () -> assertInstanceOf(LinkedHashMap.class, ((Map<?, ?>) readBothWays("mapObj", outer, value)[0]).get("nested")),
                // The bean path gives a Map<String, Object> property of the nested UDT the same field map.
                () -> assertReadsBothWays(new UdtOuter(1, nested, "x"), "outer", outer, value));
    }

    @Test
    public void testUdtsInsideCollectionFieldsOfUdtFieldMapAreFieldMaps() throws Exception {
        // Under an Object (or undeclared) map value, no raw UDTValue may remain anywhere in a UDT's field map: the UDT
        // elements, keys and values of a list, set or map field and a UDT nested two levels deep are field maps too (LinkedHashMap),
        // as a nested UDT field is. A collection field without a UDT in its CQL type is not walked.
        final CodecRegistry registry = new CodecRegistry();
        final UserType inner = userType(registry, "a", DataType.cint());
        final UserType mid = userType(registry, "inner", inner);
        final UserType holder = userType(registry, "l", DataType.list(inner), "s", DataType.set(inner), "m", DataType.map(DataType.text(), inner), "deep", mid,
                "nums", DataType.list(DataType.cint()));
        final List<Integer> nums = List.of(1, 2);
        final com.datastax.driver.core.UDTValue value = holder.newValue()
                .setList("l", List.of(inner.newValue().setInt("a", 9), inner.newValue().setInt("a", 8)))
                .setSet("s", Set.of(inner.newValue().setInt("a", 9)))
                .setMap("m", Map.of("k", inner.newValue().setInt("a", 7)))
                .setUDTValue("deep", mid.newValue().setUDTValue("inner", inner.newValue().setInt("a", 6)))
                .setList("nums", nums);
        final Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("l", List.of(Map.of("a", 9), Map.of("a", 8)));
        fields.put("s", Set.of(Map.of("a", 9)));
        fields.put("m", Map.of("k", Map.of("a", 7)));
        fields.put("deep", Map.of("inner", Map.of("a", 6)));
        fields.put("nums", nums);

        org.junit.jupiter.api.Assertions.assertAll(() -> assertReadsBothWays(fields, "mapObj", holder, value),
                () -> assertReadsBothWays(fields, "rawMap", holder, value), () -> assertReadsBothWays(java.util.Optional.of(fields), "optMap", holder, value),
                () -> {
                    final Map<?, ?> map = (Map<?, ?>) readBothWays("mapObj", holder, value)[0];
                    assertInstanceOf(LinkedHashMap.class, ((List<?>) map.get("l")).get(0));
                    assertInstanceOf(java.util.LinkedHashSet.class, map.get("s"));
                    assertInstanceOf(LinkedHashMap.class, ((Map<?, ?>) map.get("m")).get("k"));
                    assertInstanceOf(LinkedHashMap.class, ((Map<?, ?>) map.get("deep")).get("inner"));
                });
    }

    @Test
    public void testTimeCollectionsAndUdtCollectionsInUdtFieldMapsAgreeWithTheV4Executor() throws Exception {
        // (1) A list<time>/set<time>/map<text, time> field of a UDT read into an untyped field map kept its raw Long
        // nanoseconds where a time field (and the 4.x executor) gives a LocalTime; (2) a collection field holding UDTs read into a
        // Map<String, String> failed with ParsingException; it is its CQL literal, as a nested UDT field is.
        final CodecRegistry registry = new CodecRegistry();
        final LocalTime time = LocalTime.of(1, 2, 3);
        final UserType times = userType(registry, "lt", DataType.list(DataType.time()), "st", DataType.set(DataType.time()), "mt",
                DataType.map(DataType.text(), DataType.time()), "t", DataType.time());
        final com.datastax.driver.core.UDTValue timesValue = times.newValue()
                .setList("lt", List.of(time.toNanoOfDay()))
                .setSet("st", Set.of(time.toNanoOfDay()))
                .setMap("mt", Map.of("k", time.toNanoOfDay()))
                .setTime("t", time.toNanoOfDay());
        final Map<String, Object> timeFields = new LinkedHashMap<>();
        timeFields.put("lt", List.of(time));
        timeFields.put("st", Set.of(time));
        timeFields.put("mt", Map.of("k", time));
        timeFields.put("t", time);

        final UserType inner = userType(registry, "a", DataType.cint());
        final UserType holder = userType(registry, "l", DataType.list(inner), "s", DataType.set(inner), "m", DataType.map(DataType.text(), inner), "ll",
                DataType.list(DataType.list(inner)), "n", inner);
        final com.datastax.driver.core.UDTValue holderValue = holder.newValue()
                .setList("l", List.of(inner.newValue().setInt("a", 9), inner.newValue().setInt("a", 8)))
                .setSet("s", Set.of(inner.newValue().setInt("a", 9)))
                .setMap("m", Map.of("k", inner.newValue().setInt("a", 7)))
                .setList("ll", List.of(List.of(inner.newValue().setInt("a", 6))))
                .setUDTValue("n", inner.newValue().setInt("a", 5));

        final Object[] texts = readBothWays("mapStr", holder, holderValue);

        org.junit.jupiter.api.Assertions.assertAll(() -> assertReadsBothWays(timeFields, "mapObj", times, timesValue),
                () -> assertReadsBothWays(timeFields, "rawMap", times, timesValue), () -> assertInstanceOf(Map.class, texts[0], String.valueOf(texts[0])),
                () -> assertEquals(texts[0], texts[1]), () -> assertEquals("[{a:9},{a:8}]", ((Map<?, ?>) texts[0]).get("l")),
                () -> assertEquals("{{a:9}}", ((Map<?, ?>) texts[0]).get("s")), () -> assertEquals("{'k':{a:7}}", ((Map<?, ?>) texts[0]).get("m")),
                () -> assertEquals("[[{a:6}]]", ((Map<?, ?>) texts[0]).get("ll")), () -> assertEquals("{a:5}", ((Map<?, ?>) texts[0]).get("n")));
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testUdtCollectionFieldWhoseElementsARegisteredCodecDecodedKeepsTheTextConversionInAFieldMap() throws Exception {
        // A list<frozen<udt>> (map<text, frozen<udt>>) field of a UDT read into a Map<String, String> was formatted with the
        // default registry's codec, which casts its elements to UDTValue: when a codec registered in the UDT's registry (a
        // UDTCodec<Map>) had decoded them into maps the whole row failed with ClassCastException, on the Dataset and toEntity paths
        // alike. Such elements keep the text conversion of any other collection; a collection field of driver UDT values is
        // still its CQL literal.
        final CodecRegistry registry = new CodecRegistry();
        final UserType inner = userType(registry, "a", DataType.cint());
        registry.register(CassandraExecutor.UDTCodec.create(inner, Map.class));
        final UserType holder = userType(registry, "l", DataType.list(inner, true), "m", DataType.map(DataType.text(), inner, true), "b", DataType.text());
        final Map<String, Object> element = new java.util.HashMap<>();
        element.put("a", 9);
        final com.datastax.driver.core.UDTValue value = holder.newValue().setList("l", List.of(element)).setMap("m", Map.of("k", element)).setString("b", "x");
        assertInstanceOf(Map.class, ((List<?>) value.getObject(0)).get(0), "the registered codec decodes the elements into maps");

        final Map<String, String> texts = new LinkedHashMap<>();
        texts.put("l", com.landawn.abacus.util.N.convert(List.of(element), String.class));
        texts.put("m", com.landawn.abacus.util.N.convert(Map.of("k", element), String.class));
        texts.put("b", "x");

        assertReadsBothWays(texts, "mapStr", holder, value);
    }

    @Test
    public void testTimeKeysOfCodecDecodedUdtCollectionFieldInTextFieldMapAreLocalTimeText() throws Exception {
        // A map<time, frozen<udt>> (list<frozen<map<time, udt>>>) field whose UDT values a registered UDTCodec<Map>
        // decoded into maps kept the text conversion of its raw Long time keys ({"3723000000000": {"a": 9}}); its times are their
        // LocalTimes there, as in a collection field holding only times. The codec-decoded UDT maps are left as decoded.
        final CodecRegistry registry = new CodecRegistry();
        final LocalTime time = LocalTime.of(1, 2, 3);
        final UserType inner = userType(registry, "a", DataType.cint());
        registry.register(CassandraExecutor.UDTCodec.create(inner, Map.class));
        final UserType holder = userType(registry, "mt", DataType.map(DataType.time(), inner, true), "lm",
                DataType.list(DataType.map(DataType.time(), inner, true), true));
        final Map<String, Object> element = new java.util.HashMap<>();
        element.put("a", 9);
        final com.datastax.driver.core.UDTValue value = holder.newValue()
                .setMap("mt", Map.of(time.toNanoOfDay(), element))
                .setList("lm", List.of(Map.of(time.toNanoOfDay(), element)));

        final Map<String, String> texts = new LinkedHashMap<>();
        texts.put("mt", com.landawn.abacus.util.N.convert(Map.of(time, element), String.class));
        texts.put("lm", com.landawn.abacus.util.N.convert(List.of(Map.of(time, element)), String.class));

        assertReadsBothWays(texts, "mapStr", holder, value);
        assertTrue(!texts.get("mt").contains(String.valueOf(time.toNanoOfDay())), texts.get("mt"));
    }

    @Test
    public void testTupleCollectionFieldInUdtFieldMapIsItsCqlLiteral() throws Exception {
        // A list<frozen<tuple>> (map<text, frozen<tuple>>) field of a UDT read into a Map<String, String> reached the String
        // conversion with its raw TupleValue elements; it is its CQL literal, as a list<frozen<udt>> field is.
        final CodecRegistry registry = new CodecRegistry();
        final com.datastax.driver.core.TupleType tuple = com.datastax.driver.core.TupleType.of(ProtocolVersion.V4, registry, DataType.cint(), DataType.text());
        final UserType holder = userType(registry, "l", DataType.list(tuple, true), "m", DataType.map(DataType.text(), tuple, true));
        final com.datastax.driver.core.UDTValue value = holder.newValue()
                .setList("l", List.of(tuple.newValue(1, "x"), tuple.newValue(2, "y")))
                .setMap("m", Map.of("k", tuple.newValue(3, "z")));

        final Map<String, String> texts = new LinkedHashMap<>();
        texts.put("l", "[(1,'x'),(2,'y')]");
        texts.put("m", "{'k':(3,'z')}");

        assertReadsBothWays(texts, "mapStr", holder, value);
    }

    @Test
    public void testTimeCollectionFieldsInTextUdtFieldMapAreLocalTimeText() throws Exception {
        // A list<time> (set<time>, map<text, time>) field of a UDT read into a Map<String, String> was the text of its Long
        // nanoseconds ("[3723000000000]"); it is the text of its LocalTimes, as a time field's is and as in the 4.x executor.
        final CodecRegistry registry = new CodecRegistry();
        final LocalTime time = LocalTime.of(1, 2, 3);
        final UserType times = userType(registry, "lt", DataType.list(DataType.time()), "st", DataType.set(DataType.time()), "mt",
                DataType.map(DataType.text(), DataType.time()), "nums", DataType.list(DataType.bigint()));
        final com.datastax.driver.core.UDTValue value = times.newValue()
                .setList("lt", List.of(time.toNanoOfDay()))
                .setSet("st", Set.of(time.toNanoOfDay()))
                .setMap("mt", Map.of("k", time.toNanoOfDay()))
                .setList("nums", List.of(time.toNanoOfDay()));

        final Map<String, String> texts = new LinkedHashMap<>();
        texts.put("lt", com.landawn.abacus.util.N.convert(List.of(time), String.class));
        texts.put("st", com.landawn.abacus.util.N.convert(Set.of(time), String.class));
        texts.put("mt", com.landawn.abacus.util.N.convert(Map.of("k", time), String.class));
        // A bigint collection is not a time one: its numbers stay numbers.
        texts.put("nums", com.landawn.abacus.util.N.convert(List.of(time.toNanoOfDay()), String.class));

        assertReadsBothWays(texts, "mapStr", times, value);
        assertTrue(!texts.get("lt").contains(String.valueOf(time.toNanoOfDay())), texts.get("lt"));
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testMapRowMapperReadsARowWithOtherColumnDefinitionsByItsOwnDefinitions() throws Exception {
        // The Map branch of createRowMapper read every row positionally under the first row's column names: a row with the
        // columns in another order was mislabelled ({name=2, id=Grace}) and one with fewer columns failed with
        // IndexOutOfBoundsException. As the bean branch does, such a row is read by its own definitions.
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            final java.util.function.Function<Row, Map> mapper = fixture.executor.createRowMapper(Map.class);
            final Row first = rows(new String[] { "id", "name" }, new DataType[] { DataType.cint(), DataType.text() }, new Object[][] { { 1, "Ada" } }).one();
            final Row reordered = rows(new String[] { "name", "id" }, new DataType[] { DataType.text(), DataType.cint() }, new Object[][] { { "Grace", 2 } })
                    .one();
            final Row fewer = rows(new String[] { "id" }, new DataType[] { DataType.cint() }, new Object[][] { { 3 } }).one();

            assertEquals(Map.of("id", 1, "name", "Ada"), mapper.apply(first));
            assertEquals(Map.of("id", 2, "name", "Grace"), mapper.apply(reordered));
            assertEquals(Map.of("id", 3), mapper.apply(fewer));
            // The first row's definitions are still read positionally.
            assertEquals(Map.of("id", 1, "name", "Ada"), mapper.apply(first));
        }
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testArrayAndCollectionRowMappersReadARowWithOtherColumnDefinitionsByItsOwnDefinitions() throws Exception {
        // The object-array and collection branches of createRowMapper read every row positionally under the first row's
        // column count: a row with fewer columns was padded (a driver row throws IndexOutOfBoundsException; this mock row reads
        // null) and one with more was truncated (earlier versions and an intermediate fix alike). As the bean and map branches do, such a row is read by its
        // own definitions (readRow).
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            final Row first = rows(new String[] { "id", "name" }, new DataType[] { DataType.cint(), DataType.text() }, new Object[][] { { 1, "Ada" } }).one();
            final Row fewer = rows(new String[] { "id" }, new DataType[] { DataType.cint() }, new Object[][] { { 3 } }).one();
            final Row more = rows(new String[] { "name", "id", "email" }, new DataType[] { DataType.text(), DataType.cint(), DataType.text() },
                    new Object[][] { { "Grace", 2, "g@x" } }).one();

            final java.util.function.Function<Row, Object[]> arrayMapper = fixture.executor.createRowMapper(Object[].class);
            assertArrayEquals(new Object[] { 1, "Ada" }, arrayMapper.apply(first));
            assertArrayEquals(new Object[] { 3 }, arrayMapper.apply(fewer));
            assertArrayEquals(new Object[] { "Grace", 2, "g@x" }, arrayMapper.apply(more));
            assertArrayEquals(new Object[] { 1, "Ada" }, arrayMapper.apply(first));

            final java.util.function.Function<Row, List> listMapper = fixture.executor.createRowMapper(List.class);
            assertEquals(List.of(1, "Ada"), listMapper.apply(first));
            assertEquals(List.of(3), listMapper.apply(fewer));
            assertEquals(List.of("Grace", 2, "g@x"), listMapper.apply(more));
            assertEquals(List.of(1, "Ada"), listMapper.apply(first));
        }
    }

    @Test
    public void testSingleValueRowMapperReadsARowWithOtherColumnDefinitionsByItsOwnDefinitions() throws Exception {
        // The single-value branch of createRowMapper converted every row by the first row's column type: after a time row, a
        // bigint row's Long was read as a time's nanoseconds; and a later row with two columns was read from its first (earlier versions and
        // an intermediate fix alike). Such a row is read by its own definitions (readRow), as a mapper created from it reads it.
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            final LocalTime time = LocalTime.of(1, 2, 3);
            final Row timeRow = rows(new String[] { "t" }, new DataType[] { DataType.time() }, new Object[][] { { time.toNanoOfDay() } }).one();
            final long millis = 3_723_000L;
            final Row bigintRow = rows(new String[] { "n" }, new DataType[] { DataType.bigint() }, new Object[][] { { millis } }).one();
            final Row twoColumns = rows(new String[] { "t", "n" }, new DataType[] { DataType.time(), DataType.bigint() },
                    new Object[][] { { time.toNanoOfDay(), millis } }).one();

            final java.util.function.Function<Row, LocalTime> mapper = fixture.executor.createRowMapper(LocalTime.class);
            final LocalTime ownDefinitions = fixture.executor.createRowMapper(LocalTime.class).apply(bigintRow);

            assertEquals(time, mapper.apply(timeRow));
            assertTrue(!LocalTime.ofNanoOfDay(millis).equals(ownDefinitions), String.valueOf(ownDefinitions));
            assertEquals(ownDefinitions, mapper.apply(bigintRow));
            assertThrows(IllegalArgumentException.class, () -> mapper.apply(twoColumns));
            assertEquals(time, mapper.apply(timeRow));
        }
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testTimestampColumnAndUdtFieldRejectTheSameLossyNumbers() throws Exception {
        // A number bound to a timestamp column (javaClazz Date) is epoch milliseconds through longValue(): 1.5 was bound as
        // 1 ms, NaN as the epoch, 1e30 (and Infinity) saturated to Long.MAX_VALUE ms and a huge BigInteger wrapped around. The
        // column path now rejects them (IllegalArgumentException), as a timestamp UDT field does (CodecNotFoundException; it
        // accepted the saturating and wrapping ones); a whole number of milliseconds still binds on both. Same rule as the 4.x
        // executor.
        final Object[] lossy = { 1.5d, -2.5f, Double.NaN, Double.POSITIVE_INFINITY, 1e30d, new java.math.BigDecimal("1.5"),
                new java.math.BigInteger("100000000000000000000000"), new java.math.BigDecimal("1e30"),
                // 2^63 is one past Long.MAX_VALUE yet equals (double) Long.MAX_VALUE: saturation must still be caught.
                0x1p63, (double) Long.MAX_VALUE, 0x1p63f };
        final Object[] whole = { 2.0d, 7L, 9, new java.math.BigDecimal("2.000"), new java.math.BigInteger("11") };

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.timestamp(), "ts");

            for (final Object value : lossy) {
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                        () -> fixture.executor.prepareStatement("UPDATE events SET ts = ? WHERE id = 1", value), String.valueOf(value));
                assertTrue(e.getMessage().contains("without changing it"), e.getMessage());
            }

            assertTrue(fixture.values.isEmpty(), String.valueOf(fixture.values.size()));

            for (final Object value : whole) {
                fixture.executor.prepareStatement("UPDATE events SET ts = ? WHERE id = 1", value);
            }

            assertEquals(List.of(new Date(2), new Date(7), new Date(9), new Date(2), new Date(11)), fixture.values.stream().map(bind -> bind[0]).toList());
        }

        final CassandraExecutor.UDTCodec<Map> codec = CassandraExecutor.UDTCodec.create(userType(new CodecRegistry(), "ts", DataType.timestamp()), Map.class);

        for (final Object value : lossy) {
            assertThrows(CodecNotFoundException.class, () -> codec.serialize(Map.of("ts", value), ProtocolVersion.V4), String.valueOf(value));
        }

        for (final Object value : whole) {
            final long millis = ((Number) value).longValue();
            assertEquals(new Date(millis), codec.deserialize(codec.serialize(Map.of("ts", value), ProtocolVersion.V4), ProtocolVersion.V4).get("ts"),
                    String.valueOf(value));
        }
    }

    @Test
    public void testBlobColumnIntoTypedArrayPropertyIsRejectedAsDocumented() throws Exception {
        // Guard for the toEntity documentation (same in earlier versions): a blob read into a typed object-array property (String[]) is not
        // its only element, as for a collection property, but has no blob form and fails the row with IllegalArgumentException on
        // both paths; an Object[] property holds the buffer itself as its only element.
        final ByteBuffer blob = ByteBuffer.wrap(new byte[] { 1, 2 });
        final Object[] typed = readBothWays("strArr", DataType.blob(), blob);
        final Object[] untyped = readBothWays("objArr", DataType.blob(), blob);

        assertEquals(IllegalArgumentException.class, typed[0]);
        assertEquals(IllegalArgumentException.class, typed[1]);
        assertArrayEquals(new Object[] { blob }, (Object[]) untyped[0]);
        assertArrayEquals(new Object[] { blob }, (Object[]) untyped[1]);
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testUdtSingleFieldIntoObjectArrayPropertyConvertsItsElement() throws Exception {
        final CodecRegistry registry = new CodecRegistry();
        final LocalTime time = LocalTime.of(23, 59, 58, 999_000_000);
        final Date timestamp = new Date(1_746_094_530_123L);
        final UserType udt = userType(registry, "times", DataType.time(), "stamps", DataType.timestamp(), "tags", DataType.cint());
        final CassandraExecutor.UDTCodec<Map> mapCodec = CassandraExecutor.UDTCodec.create(udt, Map.class);
        final CassandraExecutor.UDTCodec<SingleElementBean> beanCodec = CassandraExecutor.UDTCodec.create(udt, SingleElementBean.class);

        final Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("times", time.toNanoOfDay());
        fields.put("stamps", timestamp);
        fields.put("tags", 7);

        final SingleElementBean bean = beanCodec.deserialize(mapCodec.serialize(fields, ProtocolVersion.V4), ProtocolVersion.V4);
        assertArrayEquals(new LocalTime[] { time }, bean.getTimes());
        assertArrayEquals(new LocalDateTime[] { LocalDateTime.ofInstant(timestamp.toInstant(), ZoneId.systemDefault()) }, bean.getStamps());
        assertEquals(List.of("7"), bean.getTags());
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testTimestampColumnAndUdtFieldBindExactLongExtremesAndStillRejectFractionalNumberTypes() throws Exception {
        // The lossy-epoch check compared every number through doubleValue(), which rounds Long.MAX_VALUE (and every long within
        // 512 of it) up to 2^63, rejected as saturated: a Long.MAX_VALUE "no expiry" timestamp failed on the column path
        // (IllegalArgumentException) and the UDT-field path (CodecNotFoundException), where the earlier code bound Date(Long.MAX_VALUE). An
        // integral long-ranged number (also atomic / abacus Mutable forms, and a BigInteger or BigDecimal holding an exact long) is
        // now exact; 2^63 as a BigInteger, BigDecimal, double or float, and a fractional MutableDouble, Fraction or DoubleAdder
        // (which N.convert reads through longValue(), 1.5 as 1 ms) are still rejected. Same rule as the 4.x executor.
        final java.util.concurrent.atomic.DoubleAdder adder = new java.util.concurrent.atomic.DoubleAdder();
        adder.add(1.5);
        final java.math.BigInteger twoTo63 = java.math.BigInteger.ONE.shiftLeft(63);
        final Object[] exact = { Long.MAX_VALUE, Long.MIN_VALUE, Long.MAX_VALUE - 100, new java.util.concurrent.atomic.AtomicLong(Long.MAX_VALUE),
                com.landawn.abacus.util.MutableLong.of(Long.MAX_VALUE), java.math.BigInteger.valueOf(Long.MAX_VALUE),
                java.math.BigInteger.valueOf(Long.MIN_VALUE), java.math.BigDecimal.valueOf(Long.MAX_VALUE), new java.math.BigDecimal(Long.MAX_VALUE + ".000") };
        final Object[] lossy = { twoTo63, twoTo63.negate().subtract(java.math.BigInteger.ONE), new java.math.BigDecimal(twoTo63),
                new java.math.BigDecimal("1.5"), com.landawn.abacus.util.MutableDouble.of(1.5), com.landawn.abacus.util.Fraction.of(3, 2), adder, 0x1p63,
                (double) Long.MAX_VALUE, 0x1p63f };

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.timestamp(), "ts");

            for (final Object value : exact) {
                fixture.values.clear();
                fixture.executor.prepareStatement("UPDATE events SET ts = ? WHERE id = 1", value);
                assertEquals(new Date(((Number) value).longValue()), fixture.values.get(0)[0], value.getClass().getSimpleName() + " " + value);
            }

            fixture.values.clear();

            for (final Object value : lossy) {
                assertThrows(IllegalArgumentException.class, () -> fixture.executor.prepareStatement("UPDATE events SET ts = ? WHERE id = 1", value),
                        value.getClass().getSimpleName() + " " + value);
            }

            assertTrue(fixture.values.isEmpty(), String.valueOf(fixture.values.size()));
        }

        final CassandraExecutor.UDTCodec<Map> codec = CassandraExecutor.UDTCodec.create(userType(new CodecRegistry(), "ts", DataType.timestamp()), Map.class);

        for (final Object value : exact) {
            assertEquals(new Date(((Number) value).longValue()),
                    codec.deserialize(codec.serialize(Map.of("ts", value), ProtocolVersion.V4), ProtocolVersion.V4).get("ts"),
                    value.getClass().getSimpleName() + " " + value);
        }

        for (final Object value : lossy) {
            assertThrows(CodecNotFoundException.class, () -> codec.serialize(Map.of("ts", value), ProtocolVersion.V4),
                    value.getClass().getSimpleName() + " " + value);
        }
    }

    @Test
    public void testBatchInsertBindsASingleArrayValueToItsCollectionColumn() throws Exception {
        // The earlier code bound each generated SP through prepareStatement(query, values...), which unpacked the only value (a String[] for a
        // list<text> column) as the parameter container: IllegalArgumentException "Too many parameters". buildPositionalSpBatch
        // binds the generated values positionally (as the 4.x executor does).
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.list(DataType.text()), "tags");

            final com.datastax.driver.core.BatchStatement batch = fixture.executor.prepareBatchInsertStatement(TagsBean.class,
                    List.of(Map.<String, Object> of("tags", new String[] { "a", "b" }), Map.<String, Object> of("tags", new String[] { "c" })),
                    com.datastax.driver.core.BatchStatement.Type.LOGGED);

            assertEquals(2, batch.size());
            assertEquals(2, fixture.values.size());
            assertEquals(List.of("a", "b"), fixture.values.get(0)[0]);
            assertEquals(List.of("c"), fixture.values.get(1)[0]);
        }
    }

    @Test
    public void testObjectTargetIsTheRawRowForFindFirstListAndStream() throws Exception {
        // Object.class is a raw-row class like Row.class: findFirst/list/stream return the row itself, as toList does. The earlier code read
        // Object as a single-value type: a one-column row gave its column value (1), a wider row failed with IllegalArgumentException.
        final String[] oneName = { "id" };
        final DataType[] oneType = { DataType.cint() };
        final String[] twoNames = { "id", "name" };
        final DataType[] twoTypes = { DataType.cint(), DataType.text() };

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.cint(), "id");
            when(fixture.session.execute(any(Statement.class))).thenAnswer(inv -> rows(oneName, oneType, new Object[][] { { 1 } }));

            final Object single = fixture.executor.findFirst(Object.class, "SELECT id FROM users WHERE id = ?", 1).orElseThrow();
            assertInstanceOf(Row.class, single);
            assertEquals(1, ((Row) single).getObject(0));

            when(fixture.session.execute(any(Statement.class))).thenAnswer(inv -> rows(twoNames, twoTypes, new Object[][] { { 2, "Grace" } }));

            final Object wide = fixture.executor.findFirst(Object.class, "SELECT id, name FROM users WHERE id = ?", 2).orElseThrow();
            assertInstanceOf(Row.class, wide);
            assertEquals("Grace", ((Row) wide).getObject(1));

            final List<Object> listed = fixture.executor.list(Object.class, "SELECT id, name FROM users WHERE id = ?", 2);
            assertEquals(1, listed.size());
            assertInstanceOf(Row.class, listed.get(0));

            try (Stream<Object> rowStream = fixture.executor.stream(Object.class, "SELECT id, name FROM users WHERE id = ?", 2)) {
                final List<Object> streamed = rowStream.toList();
                assertEquals(1, streamed.size());
                assertInstanceOf(Row.class, streamed.get(0));
                assertEquals(2, ((Row) streamed.get(0)).getObject(0));
            }
        }
    }

    @Test
    public void testArrayDriverValueIntoCollectionPropertyConvertsElementWise() {
        // An array (a list<int> column read through a registered array codec, here a driver value int[] / String[]) was taken
        // for a single element: an int[] {1, 2} into a List<Integer> became the element "[1, 2]" (NumberFormatException) and a
        // String[] into a List<String> became [[a, b]]. It is converted element-wise again, as in earlier versions (N.convert), on the Dataset
        // and toEntity paths.
        final String[] names = { "nums" };
        final DataType[] types = { DataType.list(DataType.cint()) };
        final Object[][] rowValues = { { new int[] { 1, 2 } } };

        assertEquals(List.of(1, 2), CassandraExecutor.extractData(rows(names, types, rowValues), UdtListBean.class).getColumn("nums").get(0));
        assertEquals(List.of(1, 2), CassandraExecutor.toEntity(rows(names, types, rowValues).one(), UdtListBean.class).getNums());

        final Object[] strings = readBothWays("listStr", DataType.list(DataType.text()), new String[] { "a", "b" });
        assertEquals(List.of("a", "b"), strings[0]);
        assertEquals(List.of("a", "b"), strings[1]);
    }

    @Test
    public void testArrayDriverValueGetsTheCollectionElementRulesAndByteArrayStaysOneBlob() {
        // An array (not byte[]) is converted as the driver collection of its elements, with the CQL element rules a
        // driver List gets: a long[] of time nanoseconds into a List<LocalTime> is the times of day, as List.of(nanos) is (plain
        // N.convert read them as epoch milliseconds); int[] / String[] into Set, Integer[], String[] and List properties convert
        // element-wise, element types matching the property. A byte[] (a blob a registered codec decoded to byte[]) stays the
        // one blob, as a ByteBuffer does: List<byte[]> [[1, 2]] (not [[1], [2]]), List<ByteBuffer> [its buffer] (not a failure).
        final long nanos = 3_723_000_000_123L; // 01:02:03.000000123
        final LocalTime time = LocalTime.ofNanoOfDay(nanos);
        final DataType timeList = DataType.list(DataType.time());

        assertArrayTargetBothWays(List.of(time), "times", timeList, new long[] { nanos });
        assertArrayTargetBothWays(List.of(time), "times", timeList, List.of(nanos));
        assertArrayTargetBothWays(new java.util.LinkedHashSet<>(List.of(1, 2)), "intSet", DataType.set(DataType.cint()), new int[] { 1, 2, 1 });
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

        // An array of the element type, when that is an array type, is the one element ([[1, 2]], as before this change), not split into its
        // elements ([[1], [2]]); an element type that merely accepts the array (Object) still gets its elements ([a, b]).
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
    public void testByteArrayIntoByteBufferPropertyIsAReadableBufferOnBothPaths() {
        // A blob a registered codec decoded to byte[], read into a ByteBuffer property: toEntity stored the buffer N.convert writes
        // (position = limit, nothing remaining), where extractData held ByteBuffer.wrap(bytes). Both now hold the readable bytes.
        final byte[] bytes = { 1, 2, 3 };

        for (final Object read : readArrayTargetBothWays("buf", DataType.blob(), bytes)) {
            final ByteBuffer buffer = (ByteBuffer) read;
            assertEquals(0, buffer.position(), String.valueOf(buffer));
            assertEquals(bytes.length, buffer.remaining(), String.valueOf(buffer));
            assertEquals(ByteBuffer.wrap(bytes), buffer);
        }
    }

    @Test
    public void testUdtIntoBeanCacheDoesNotRetainTheUserTypeOrItsCodecRegistry() throws Exception {
        // The static cache behind toStructValue (a UDT read into a bean property) held a UDTCodec keyed by, and holding, the
        // driver's UserType, which holds its CodecRegistry, so a closed Cluster's (custom) registry stayed reachable for up to 1024
        // entries. The cache now keeps only the bean class and the field names (UdtBeanBinding).
        final java.lang.ref.WeakReference<CodecRegistry>[] registry = readUdtIntoBeanWithFreshRegistry();

        for (int i = 0; i < 100 && (registry[0].get() != null || registry[1].get() != null); i++) {
            System.gc();
            Thread.sleep(10);
        }

        assertNull(registry[0].get(), "CodecRegistry retained");
        assertNull(registry[1].get(), "UserType retained");

        // The cached binding still reads a UDT of another (equal) user type correctly.
        readUdtIntoBeanWithFreshRegistry();
    }

    @SuppressWarnings({ "unchecked", "rawtypes" })
    private static java.lang.ref.WeakReference[] readUdtIntoBeanWithFreshRegistry() throws Exception {
        final CodecRegistry registry = new CodecRegistry();
        final UserType udt = userType(registry, "a", DataType.cint(), "b", DataType.text());
        final com.datastax.driver.core.UDTValue udtValue = udt.newValue().setInt(0, 7).setString(1, "x");
        final java.lang.reflect.Method toElementValue = CassandraExecutor.class.getDeclaredMethod("toElementValue", com.landawn.abacus.type.Type.class,
                Object.class, DataType.class);
        toElementValue.setAccessible(true);

        assertEquals(new UdtAddr(7, "x"), toElementValue.invoke(null, com.landawn.abacus.util.N.typeOf(UdtAddr.class), udtValue, udt));

        return new java.lang.ref.WeakReference[] { new java.lang.ref.WeakReference<>(registry), new java.lang.ref.WeakReference<>(udt) };
    }

    private static void assertArrayTargetBothWays(final Object expected, final String name, final DataType cqlType, final Object value) {
        final Object[] read = readArrayTargetBothWays(name, cqlType, value);

        for (int i = 0; i < 2; i++) {
            final String path = (i == 0 ? "Dataset " : "toEntity ") + name;

            if (expected instanceof final Object[] expectedArray) {
                assertInstanceOf(expectedArray.getClass(), read[i], path);
                assertArrayEquals(expectedArray, (Object[]) read[i], path);
            } else {
                // List and Set equality require the same kind of collection; the element class is checked as well.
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
                com.landawn.abacus.parser.ParserUtil.getBeanInfo(ArrayTargetBean.class).getPropValue(entity, name) };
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

    @SuppressWarnings("deprecation")
    private static ResultSetFuture mockResultSetFuture(final ResultSet rs) {
        final ResultSetFuture future = mock(ResultSetFuture.class);
        final var immediate = Futures.immediateFuture(rs);
        try {
            when(future.get()).thenAnswer(inv -> immediate.get());
        } catch (final Exception ignored) {
        }
        org.mockito.Mockito.doAnswer(inv -> {
            ((Runnable) inv.getArgument(0)).run();
            return null;
        }).when(future).addListener(any(Runnable.class), any());
        return future;
    }

    private static UserType userType(final CodecRegistry registry, final Object... namesAndTypes) throws Exception {
        final var fieldConstructor = UserType.Field.class.getDeclaredConstructor(String.class, DataType.class);
        fieldConstructor.setAccessible(true);
        final List<UserType.Field> fields = new ArrayList<>();

        for (int i = 0; i < namesAndTypes.length; i += 2) {
            fields.add(fieldConstructor.newInstance(namesAndTypes[i], namesAndTypes[i + 1]));
        }

        final var typeConstructor = UserType.class.getDeclaredConstructor(String.class, String.class, boolean.class, Collection.class, ProtocolVersion.class,
                CodecRegistry.class);
        typeConstructor.setAccessible(true);
        return typeConstructor.newInstance("ks", "udt_holder", false, fields, ProtocolVersion.V4, registry);
    }

    private static ResultSet rows(final String[] names, final DataType[] types, final Object[][] values) {
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);
        when(columns.size()).thenReturn(names.length);

        for (int i = 0; i < names.length; i++) {
            when(columns.getName(i)).thenReturn(names[i]);
            when(columns.getType(i)).thenReturn(types[i]);
        }

        final List<Row> rowList = Arrays.stream(values).map(rowValues -> {
            final Row row = mock(Row.class);
            when(row.getColumnDefinitions()).thenReturn(columns);

            for (int i = 0; i < rowValues.length; i++) {
                when(row.getObject(i)).thenReturn(rowValues[i]);
            }

            return row;
        }).toList();

        final ListIterator<Row> iterator = rowList.listIterator();
        final ResultSet result = mock(ResultSet.class);
        when(result.getColumnDefinitions()).thenReturn(columns);
        when(result.getAvailableWithoutFetching()).thenAnswer(inv -> rowList.size() - iterator.nextIndex());
        when(result.iterator()).thenReturn(iterator);
        when(result.one()).thenAnswer(inv -> iterator.hasNext() ? iterator.next() : null);
        when(result.all()).thenAnswer(inv -> {
            final List<Row> remaining = new ArrayList<>();
            while (iterator.hasNext()) {
                remaining.add(iterator.next());
            }
            return remaining;
        });
        when(result.isExhausted()).thenAnswer(inv -> !iterator.hasNext());
        return result;
    }

    public static class RichV3TargetBean {
        private List<Long> longList;
        private Map<String, Long> longMap;
        private Long[] longArray;
        private java.util.Optional<LocalDateTime> createdAt = java.util.Optional.empty();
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

        public java.util.Optional<LocalDateTime> getCreatedAt() {
            return createdAt;
        }

        public void setCreatedAt(final java.util.Optional<LocalDateTime> createdAt) {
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

    public static class TagsBean {
        @com.landawn.abacus.annotation.Id
        private String id;
        private List<String> tags;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public List<String> getTags() {
            return tags;
        }

        public void setTags(final List<String> tags) {
            this.tags = tags;
        }
    }

    public static class UdtListBean {
        private List<Integer> nums;

        public List<Integer> getNums() {
            return nums;
        }

        public void setNums(final List<Integer> nums) {
            this.nums = nums;
        }
    }

    public static class UdtSetBean {
        private Set<Integer> nums;

        public Set<Integer> getNums() {
            return nums;
        }

        public void setNums(final Set<Integer> nums) {
            this.nums = nums;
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
        private java.util.Optional<LocalTime> nanos = java.util.Optional.empty();

        public java.util.Optional<LocalTime> getNanos() {
            return nanos;
        }

        public void setNanos(final java.util.Optional<LocalTime> nanos) {
            this.nanos = nanos;
        }
    }

    public static class UdtTimestampBean {
        private java.util.Optional<LocalDateTime> ts = java.util.Optional.empty();

        public java.util.Optional<LocalDateTime> getTs() {
            return ts;
        }

        public void setTs(final java.util.Optional<LocalDateTime> ts) {
            this.ts = ts;
        }
    }

    public static class UdtAddr {
        private Integer a;
        private String b;

        public UdtAddr() {
        }

        public UdtAddr(final Integer a, final String b) {
            this.a = a;
            this.b = b;
        }

        public Integer getA() {
            return a;
        }

        public void setA(final Integer a) {
            this.a = a;
        }

        public String getB() {
            return b;
        }

        public void setB(final String b) {
            this.b = b;
        }

        @Override
        public boolean equals(final Object obj) {
            return obj instanceof final UdtAddr other && java.util.Objects.equals(a, other.a) && java.util.Objects.equals(b, other.b);
        }

        @Override
        public int hashCode() {
            return java.util.Objects.hash(a, b);
        }

        @Override
        public String toString() {
            return "UdtAddr(" + a + ", " + b + ")";
        }
    }

    public static class UdtOuter {
        private Integer a;
        private Map<String, Object> nested;
        private String b;

        public UdtOuter() {
        }

        public UdtOuter(final Integer a, final Map<String, Object> nested, final String b) {
            this.a = a;
            this.nested = nested;
            this.b = b;
        }

        public Integer getA() {
            return a;
        }

        public void setA(final Integer a) {
            this.a = a;
        }

        public Map<String, Object> getNested() {
            return nested;
        }

        public void setNested(final Map<String, Object> nested) {
            this.nested = nested;
        }

        public String getB() {
            return b;
        }

        public void setB(final String b) {
            this.b = b;
        }

        @Override
        public boolean equals(final Object obj) {
            return obj instanceof final UdtOuter other && java.util.Objects.equals(a, other.a) && java.util.Objects.equals(nested, other.nested)
                    && java.util.Objects.equals(b, other.b);
        }

        @Override
        public int hashCode() {
            return java.util.Objects.hash(a, nested, b);
        }

        @Override
        public String toString() {
            return "UdtOuter(" + a + ", " + nested + ", " + b + ")";
        }
    }

    public static class UdtContainerBean {
        private @SuppressWarnings("rawtypes") Map rawMap;
        private java.util.Optional<Map<String, Object>> optMap;
        private UdtOuter outer;
        private Map<String, Object> mapObj;
        private Map<String, String> mapStr;
        private UdtAddr addr;
        private String str;
        private Object obj;
        private List<Object> objList;
        private List<String> listStr;
        private List<UdtAddr> beanList;
        private Set<UdtAddr> beanSet;
        private Collection<UdtAddr> beanColl;
        private Object[] objArr;
        private String[] strArr;
        private UdtAddr[] beanArr;
        private Map<String, Object>[] mapArr;

        public Map<String, Object> getMapObj() {
            return mapObj;
        }

        public void setMapObj(final Map<String, Object> mapObj) {
            this.mapObj = mapObj;
        }

        public Map<String, String> getMapStr() {
            return mapStr;
        }

        public void setMapStr(final Map<String, String> mapStr) {
            this.mapStr = mapStr;
        }

        public UdtAddr getAddr() {
            return addr;
        }

        public void setAddr(final UdtAddr addr) {
            this.addr = addr;
        }

        public String getStr() {
            return str;
        }

        public void setStr(final String str) {
            this.str = str;
        }

        public Object getObj() {
            return obj;
        }

        public void setObj(final Object obj) {
            this.obj = obj;
        }

        public List<Object> getObjList() {
            return objList;
        }

        public void setObjList(final List<Object> objList) {
            this.objList = objList;
        }

        public List<String> getListStr() {
            return listStr;
        }

        public void setListStr(final List<String> listStr) {
            this.listStr = listStr;
        }

        public List<UdtAddr> getBeanList() {
            return beanList;
        }

        public void setBeanList(final List<UdtAddr> beanList) {
            this.beanList = beanList;
        }

        public Set<UdtAddr> getBeanSet() {
            return beanSet;
        }

        public void setBeanSet(final Set<UdtAddr> beanSet) {
            this.beanSet = beanSet;
        }

        public Collection<UdtAddr> getBeanColl() {
            return beanColl;
        }

        public void setBeanColl(final Collection<UdtAddr> beanColl) {
            this.beanColl = beanColl;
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

        public UdtAddr[] getBeanArr() {
            return beanArr;
        }

        public void setBeanArr(final UdtAddr[] beanArr) {
            this.beanArr = beanArr;
        }

        public Map<String, Object>[] getMapArr() {
            return mapArr;
        }

        public void setMapArr(final Map<String, Object>[] mapArr) {
            this.mapArr = mapArr;
        }

        @SuppressWarnings("rawtypes")
        public Map getRawMap() {
            return rawMap;
        }

        @SuppressWarnings("rawtypes")
        public void setRawMap(final Map rawMap) {
            this.rawMap = rawMap;
        }

        public java.util.Optional<Map<String, Object>> getOptMap() {
            return optMap;
        }

        public void setOptMap(final java.util.Optional<Map<String, Object>> optMap) {
            this.optMap = optMap;
        }

        public UdtOuter getOuter() {
            return outer;
        }

        public void setOuter(final UdtOuter outer) {
            this.outer = outer;
        }
    }

    public static class SingleElementBean {
        private List<String> tags;
        private LocalTime[] times;
        private List<LocalTime> timeList;
        private LocalDateTime[] stamps;
        private Set<LocalDateTime> stampSet;
        private java.time.LocalDate[] days;
        private java.time.Instant[] instants;
        private String[] hosts;
        private LocalTime time;
        private LocalDateTime stamp;
        private java.time.LocalDate day;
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

        public java.time.LocalDate[] getDays() {
            return days;
        }

        public void setDays(final java.time.LocalDate[] days) {
            this.days = days;
        }

        public java.time.Instant[] getInstants() {
            return instants;
        }

        public void setInstants(final java.time.Instant[] instants) {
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

        public java.time.LocalDate getDay() {
            return day;
        }

        public void setDay(final java.time.LocalDate day) {
            this.day = day;
        }

        public List<String> getTexts() {
            return texts;
        }

        public void setTexts(final List<String> texts) {
            this.texts = texts;
        }
    }

    public static class UdtTimeBean {
        private java.util.Optional<LocalTime> ts = java.util.Optional.empty();

        public java.util.Optional<LocalTime> getTs() {
            return ts;
        }

        public void setTs(final java.util.Optional<LocalTime> ts) {
            this.ts = ts;
        }
    }
}
