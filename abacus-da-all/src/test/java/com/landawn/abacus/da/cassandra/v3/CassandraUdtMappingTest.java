/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra.v3;

import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.ADDR;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.INNER;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.INT_TEXT;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.NAMED;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.POSITIONAL;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.REGISTRY;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.SINGLE_NAMED;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.SINGLE_POSITIONAL;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.addr;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.assertEncoded;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.definitions;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.inner;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.mapOf;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.resultSet;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.row;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.rows;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.userType;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.lang.ref.WeakReference;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.Charset;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.SequencedCollection;
import java.util.SequencedMap;
import java.util.SequencedSet;
import java.util.Set;
import java.util.TimeZone;
import java.util.TreeMap;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.function.ThrowingSupplier;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.stubbing.Answer;

import com.datastax.driver.core.BatchStatement;
import com.datastax.driver.core.Cluster;
import com.datastax.driver.core.CodecRegistry;
import com.datastax.driver.core.ColumnDefinitions;
import com.datastax.driver.core.DataType;
import com.datastax.driver.core.KeyspaceMetadata;
import com.datastax.driver.core.Metadata;
import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.TupleType;
import com.datastax.driver.core.TupleValue;
import com.datastax.driver.core.TypeCodec;
import com.datastax.driver.core.UDTValue;
import com.datastax.driver.core.UserType;
import com.datastax.driver.core.exceptions.CodecNotFoundException;
import com.datastax.driver.core.exceptions.InvalidTypeException;
import com.google.common.reflect.TypeToken;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.da.BoundedBeanFixtures.BoundedList;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.Fixture;
import com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.MappedCodec;
import com.landawn.abacus.da.cassandra.v3.CassandraExecutor.UDTCodec;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.type.TypeFactory;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.ImmutableBiMap;
import com.landawn.abacus.util.ImmutableCollection;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.u.Nullable;
import com.landawn.abacus.util.u.Optional;

/**
 * Unit tests for driver 3 UDT metadata traversal, {@link UDTCodec}, UDT field binding,
 * UDT time/timestamp/blob/inet regressions, and UDT/tuple mapping.
 */
@SuppressWarnings("deprecation")
public class CassandraUdtMappingTest extends TestBase {

    private static final byte[] BYTES = { 1, 2, 3 };
    private static final String BASE64 = "AQID";
    private static final byte[] AB = { 0x41, 0x42 };
    private static final LocalTime TIME_OF_DAY = LocalTime.of(1, 2, 3);
    private static final long NANOS = TIME_OF_DAY.toNanoOfDay();
    private static final com.datastax.driver.core.LocalDate DATE = com.datastax.driver.core.LocalDate.fromYearMonthDay(2023, 11, 14);
    private static final LocalDate DAY = LocalDate.of(2023, 11, 14);
    private static final Date TIMESTAMP = new Date(1_700_000_000_123L);
    private static final Date SAMPLE_DATE = new Date(1577934245678L);

    private static final UserType OUTER_N = userType(REGISTRY, "outer_n", "home", ADDR, "items", DataType.list(ADDR, true), "tag", DataType.text());
    private static final UserType TOP_N = userType(REGISTRY, "top_n", "o", OUTER_N);
    private static final UserType OUTER_PATH = userType(REGISTRY, "outer_path", "name", DataType.text(), "inn", ADDR, "items", DataType.list(ADDR, true));
    private static final UserType TOP_PATH = userType(REGISTRY, "top_path", "x", OUTER_PATH);
    private static final UserType BB = userType(REGISTRY, "bb", "b", DataType.blob());
    private static final UserType WRAP = userType(REGISTRY, "wrap_path", "w", BB, "keys", DataType.map(ADDR, DataType.cint(), true), "lt",
            DataType.list(DataType.time()));
    private static final UserType REC = userType(REGISTRY, "rec", "street", DataType.text(), "zip", DataType.cint(), "b", DataType.blob(), "ts",
            DataType.timestamp(), "tm", DataType.time(), "lb", DataType.list(DataType.blob()), "mts", DataType.map(DataType.text(), DataType.timestamp()));

    // ---- UDTCodec creation, metadata traversal, validation & cache retention ----

    @Test
    @SuppressWarnings("rawtypes")
    void udtCodecCreateResolvesTheUserTypeFromClusterMetadata() {
        final UserType userType = userType(new CodecRegistry(), "line_type", "name", DataType.text());
        final Cluster cluster = mock(Cluster.class);
        final Metadata metadata = mock(Metadata.class);
        final KeyspaceMetadata keyspace = mock(KeyspaceMetadata.class);
        when(cluster.getMetadata()).thenReturn(metadata);
        when(metadata.getKeyspace("line_ks")).thenReturn(keyspace);
        when(keyspace.getUserType("line_type")).thenReturn(userType);

        final UDTCodec<Map> codec = UDTCodec.create(cluster, "line_ks", "line_type", Map.class);
        final IllegalArgumentException missingClass = assertThrows(IllegalArgumentException.class,
                () -> UDTCodec.create(cluster, "line_ks", "line_type", null));

        assertSame(userType, codec.getCqlType());
        assertEquals("'javaClazz' cannot be null", missingClass.getMessage());
        assertTrue(
                assertThrows(NoSuchElementException.class, () -> UDTCodec.create(cluster, "absent", "line_type", Map.class)).getMessage().contains("absent"));
        assertTrue(assertThrows(NoSuchElementException.class, () -> UDTCodec.create(cluster, "line_ks", "missing", Map.class)).getMessage()
                .contains("line_ks.missing"));
    }

    @Test
    void udtCodecCreateRejectsPrimitiveClassBeforeClusterMetadataLookup() {
        final Cluster cluster = mock(Cluster.class);
        assertThrows(IllegalArgumentException.class, () -> UDTCodec.create(cluster, "ks", "addr", int.class));
        assertThrows(IllegalArgumentException.class, () -> UDTCodec.create(cluster, "ks", "addr", void.class));
        verify(cluster, never()).getMetadata();
    }

    @Test
    void udtCodecUnsupportedJavaTypeMessageNamesTheClass() {
        final UserType userType = userType(new CodecRegistry(), "named", "v", DataType.text());
        final UDTCodec<String> codec = UDTCodec.create(userType, String.class);

        final IllegalArgumentException onSerialize = assertThrows(IllegalArgumentException.class, () -> codec.serialize("x"));
        assertEquals("Invalid Java class type: java.lang.String. Expected: Collection, Map, or Bean class", onSerialize.getMessage());
        final IllegalArgumentException onDeserialize = assertThrows(IllegalArgumentException.class,
                () -> codec.deserialize(userType.newValue().setString(0, "x")));
        assertEquals("Invalid Java class type: java.lang.String. Expected: Collection, Map, or Bean class", onDeserialize.getMessage());
    }

    @Test
    void codecRejectsValueClassesWithBeanLikeAccessors() {
        final var codec = UDTCodec.create(ADDR, GregorianCalendar.class);
        assertThrows(IllegalArgumentException.class, () -> codec.serialize(new GregorianCalendar(), ProtocolVersion.V4));
    }

    @Test
    void beanDecodingTraversesFieldMetadataOnceAfterResolvingProperties() {
        final UserType userType = spy(userType(new CodecRegistry(), "timed_fields", "ignored", DataType.text(), "start", DataType.time(), "times",
                DataType.list(DataType.time()), "timesByName", DataType.map(DataType.text(), DataType.time()), "raw", DataType.time()));
        final UDTCodec<TimedFields> codec = UDTCodec.create(userType, TimedFields.class);
        final UDTValue value = mock(UDTValue.class);
        final LocalTime time = LocalTime.of(12, 34, 56, 123);
        final long nanos = time.toNanoOfDay();
        when(value.getObject(0)).thenReturn("ignored");
        when(value.getObject(1)).thenReturn(nanos);
        when(value.getObject(2)).thenReturn(List.of(nanos));
        when(value.getObject(3)).thenReturn(Map.of("first", nanos));
        when(value.getObject(4)).thenReturn(nanos);
        final TimedFields expected = new TimedFields(time, List.of(time), Map.of("first", time), nanos);

        assertEquals(expected, codec.deserialize(value));
        clearInvocations(userType);
        assertEquals(expected, codec.deserialize(value));
        verify(userType, times(1)).iterator();
    }

    @Test
    @SuppressWarnings("rawtypes")
    void udtCodecReusedAcrossValuesKeepsFieldBindings() {
        final UserType userType = userType(new CodecRegistry(), "counted", "name", DataType.text(), "order_count", DataType.cint());
        final UDTCodec<Counted> beanCodec = UDTCodec.create(userType, Counted.class);
        final UDTCodec<Map> mapCodec = UDTCodec.create(userType, Map.class);
        final ProtocolVersion v4 = ProtocolVersion.V4;
        final List<Executable> checks = new ArrayList<>();

        for (int i = 1; i <= 3; i++) {
            final int n = i;
            final Counted source = new Counted("n" + n, n);

            checks.add(() -> {
                final UDTValue udtValue = beanCodec.serialize(source);
                assertEquals("n" + n, udtValue.getString(0));
                assertEquals(n, udtValue.getInt(1));
                final Counted decoded = beanCodec.deserialize(beanCodec.serialize(source, v4), v4);
                assertEquals("n" + n, decoded.getName());
                assertEquals(n, decoded.getOrderCount());
            });
            checks.add(() -> {
                final Map<String, Object> map = new LinkedHashMap<>();
                map.put("name", "m" + n);
                map.put("order_count", n == 2 ? null : n);
                assertEquals(map, mapCodec.deserialize(mapCodec.serialize(map, v4), v4));
                assertEquals(map, mapCodec.deserialize(beanCodec.serialize(new Counted("m" + n, n == 2 ? null : n), v4), v4));
            });
        }

        assertAll(checks);
    }

    @Test
    @SuppressWarnings("rawtypes")
    void udtCodecDeserializeReadsCaseSensitiveFieldsByPosition() {
        final UserType userType = userType(new CodecRegistry(), "full_name", "firstName", DataType.text(), "lastName", DataType.text());
        final UDTCodec<NameEntity> beanCodec = UDTCodec.create(userType, NameEntity.class);
        final UDTCodec<Map> mapCodec = UDTCodec.create(userType, Map.class);

        final NameEntity bean = new NameEntity();
        bean.setFirstName("Ada");
        bean.setLastName("Lovelace");

        final NameEntity decodedBean = beanCodec.deserialize(beanCodec.serialize(bean, ProtocolVersion.V4), ProtocolVersion.V4);
        assertEquals("Ada", decodedBean.getFirstName());
        assertEquals("Lovelace", decodedBean.getLastName());

        final Map<String, Object> source = new HashMap<>();
        source.put("firstName", "Grace");
        source.put("lastName", "Hopper");
        final Map<?, ?> decodedMap = mapCodec.deserialize(mapCodec.serialize(source, ProtocolVersion.V4), ProtocolVersion.V4);
        assertEquals("Grace", decodedMap.get("firstName"));
        assertEquals("Hopper", decodedMap.get("lastName"));
        assertEquals(2, decodedMap.size());
    }

    @Test
    @SuppressWarnings("rawtypes")
    void udtCodecBindsFieldsByPositionalNames() {
        final UserType positional = userType(new CodecRegistry(), "udtpos", "a", DataType.text(), "b", DataType.text());
        final UserType userType = mock(UserType.class);
        when(userType.getName()).thenReturn(DataType.Name.UDT);
        when(userType.size()).thenReturn(2);
        when(userType.iterator()).thenAnswer(invocation -> positional.iterator());
        when(userType.getFieldNames()).thenReturn(Arrays.asList("b", "a"));
        when(userType.newValue()).thenAnswer(invocation -> positional.newValue());

        final UDTValue stored = positional.newValue().setString(0, "A").setString(1, "B");
        final UDTCodec<PosEntity> beanCodec = UDTCodec.create(userType, PosEntity.class);
        final UDTCodec<Map> mapCodec = UDTCodec.create(userType, Map.class);
        final PosEntity bean = new PosEntity();
        bean.setA("A");
        bean.setB("B");

        final PosEntity decoded = beanCodec.deserialize(stored);
        final Map<?, ?> decodedMap = mapCodec.deserialize(stored);
        final UDTValue encoded = beanCodec.serialize(bean);

        assertAll(() -> assertEquals("A", decoded.getA()), () -> assertEquals("B", decoded.getB()), () -> assertEquals("A", decodedMap.get("a")),
                () -> assertEquals("B", decodedMap.get("b")), () -> assertEquals("A", encoded.getString(0)), () -> assertEquals("B", encoded.getString(1)));
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    void udtValueToStringWithRegisteredUdtCodec() {
        final CodecRegistry registry = new CodecRegistry();
        final UserType userType = userType(registry, "addr_to_string", "street", DataType.text(), "city", DataType.text());
        final UDTCodec<StreetCity> codec = UDTCodec.create(userType, StreetCity.class);
        registry.register(codec);

        final UDTValue udtValue = userType.newValue().setString(0, "Main St").setString(1, "Springfield");
        final String literal = TypeCodec.userType(userType).format(udtValue);
        final StreetCity bean = new StreetCity();
        bean.setStreet("Main St");
        bean.setCity("Springfield");
        final ThrowingSupplier<String> rawFormat = () -> ((TypeCodec) codec).format(udtValue);

        assertAll(() -> assertSame(codec, registry.codecFor(userType)), () -> assertEquals(literal, udtValue.toString()),
                () -> assertEquals(literal, rawFormat.get()), () -> assertEquals(literal, codec.format(bean)), () -> assertEquals("NULL", codec.format(null)));
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    void serializeOfDriverUdtValueThroughRegistryLookup() {
        final CodecRegistry registry = new CodecRegistry();
        final UserType userType = userType(registry, "addr_serialize", "street", DataType.text(), "city", DataType.text());
        final UDTCodec<StreetCity> codec = UDTCodec.create(userType, StreetCity.class);
        registry.register(codec);

        final ProtocolVersion version = ProtocolVersion.V4;
        final UDTValue udtValue = userType.newValue().setString(0, "Main St").setString(1, "Springfield");
        final ByteBuffer expected = TypeCodec.userType(userType).serialize(udtValue, version);
        final StreetCity bean = new StreetCity();
        bean.setStreet("Main St");
        bean.setCity("Springfield");
        final TypeCodec lookedUp = registry.codecFor(userType);

        assertAll(() -> assertSame(codec, lookedUp), () -> assertEquals(expected, lookedUp.serialize(udtValue, version)),
                () -> assertEquals(expected, codec.serialize(bean, version)),
                () -> assertEquals("Springfield", codec.deserialize(((TypeCodec) codec).serialize(udtValue, version), version).getCity()),
                () -> assertNull(codec.serialize(null, version)));
    }

    @Test
    @SuppressWarnings("rawtypes")
    void serializeRejectsACollectionLongerThanTheUdt() {
        final UserType userType = userType(new CodecRegistry(), "line_one", "name", DataType.text());
        final UDTCodec<List> codec = UDTCodec.create(userType, List.class);

        final IllegalArgumentException exception = assertThrows(IllegalArgumentException.class, () -> codec.serialize(List.of("a", "b")));

        assertEquals("Collection size cannot exceed UDT field count: expected at most " + userType.size() + " but got 2", exception.getMessage());
    }

    @Test
    void udtFieldDescriptionNamesAnIndexPastTheLastField() throws Exception {
        final UserType userType = userType(new CodecRegistry(), "line_one", "name", DataType.text());
        final Method describe = CassandraExecutor.class.getDeclaredMethod("udtFieldDescription", UDTValue.class, int.class);
        describe.setAccessible(true);

        assertEquals("at index 3", describe.invoke(null, userType.newValue(), 3));
    }

    @Test
    @SuppressWarnings("rawtypes")
    void udtNullFieldIntoArrayBlockingQueueNamesTheField() {
        final UserType userType = userType(new CodecRegistry(), "pair", "a", DataType.text(), "b", DataType.text());
        final UDTCodec<ArrayBlockingQueue> codec = UDTCodec.create(userType, ArrayBlockingQueue.class);
        final UDTValue value = mock(UDTValue.class);
        when(value.getObject(0)).thenReturn("x");
        when(value.getObject(1)).thenReturn(null);

        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> codec.deserialize(value));

        assertEquals("Field (b, null) is not accepted by the row collection java.util.concurrent.ArrayBlockingQueue", e.getMessage());
        assertInstanceOf(NullPointerException.class, e.getCause());
    }

    @Test
    void udtCodecsReturnTheRequestedMapAndCollectionClasses() {
        final UDTValue address = addr("Main", 7);
        final Map<?, ?> ordered = UDTCodec.create(ADDR, SequencedMap.class).deserialize(address);
        assertEquals(List.of("street", "zip"), List.copyOf(ordered.keySet()));
        final Map<?, ?> immutable = UDTCodec.create(ADDR, ImmutableBiMap.class).deserialize(address);
        assertInstanceOf(ImmutableBiMap.class, immutable);
        assertEquals(Map.of("street", "Main", "zip", 7), immutable);
        assertThrows(UnsupportedOperationException.class, immutable::clear);
        final NamedAddress projection = CassandraExecutor.toEntity(row(definitions(ADDR, "address"), address), NamedAddress.class);
        assertEquals(immutable, projection.address());

        for (final Class<?> rowClass : List.of(SequencedCollection.class, SequencedSet.class, ImmutableCollection.class, CopyOnWriteArrayList.class,
                CopyOnWriteArraySet.class)) {
            final Object result = UDTCodec.create(ADDR, rowClass).deserialize(address);
            assertInstanceOf(rowClass, result);
            assertEquals(List.of("Main", 7), List.copyOf((Collection<?>) result));
        }
    }

    @Test
    void standaloneCodecRetainsTheBoundOnARawClass() {
        final UserType udt = userType(REGISTRY, "bounded", "value", DataType.list(DataType.text()));
        final UDTValue value = udt.newValue().setList(0, List.of("12"), String.class);

        assertEquals(List.of(12L), UDTCodec.create(udt, BoundedList.class).deserialize(value).value);
    }

    @Test
    void udtIntoBeanCacheDoesNotRetainTheUserTypeOrItsCodecRegistry() throws Exception {
        final WeakReference<CodecRegistry>[] registry = readUdtIntoBeanWithFreshRegistry();

        for (int i = 0; i < 100 && (registry[0].get() != null || registry[1].get() != null); i++) {
            System.gc();
            Thread.sleep(10);
        }

        assertNull(registry[0].get(), "CodecRegistry retained");
        assertNull(registry[1].get(), "UserType retained");

        readUdtIntoBeanWithFreshRegistry();
    }

    // ---- UDT field writing, fallback, collections, inet, blobs & field-path errors ----

    @Test
    @SuppressWarnings("rawtypes")
    void setUdtFieldWritesASetAMapANestedUdtAndATuple() {
        final CodecRegistry registry = new CodecRegistry();
        final UserType nestedType = userType(registry, "line_nested", "name", DataType.text());
        final UDTValue nested = nestedType.newValue();
        nested.setString(0, "ada");
        final TupleType tupleType = TupleType.of(ProtocolVersion.V4, registry, DataType.text());
        final TupleValue tuple = tupleType.newValue("ada");
        final UserType userType = userType(registry, "line_composite", "tags", DataType.set(DataType.text()), "attrs",
                DataType.map(DataType.text(), DataType.text()), "nested", nestedType, "pair", tupleType);
        final Set<String> tags = Set.of("a");
        final Map<String, String> attrs = Map.of("k", "v");
        final UDTCodec<List> codec = UDTCodec.create(userType, List.class);

        final UDTValue value = codec.serialize(List.of(tags, attrs, nested, tuple));

        assertEquals(tags, value.getSet(0, String.class));
        assertEquals(attrs, value.getMap(1, String.class, String.class));
        assertEquals("ada", value.getUDTValue(2).getString(0));
        assertEquals("ada", value.getTupleValue(3).getString(0));
    }

    @Test
    void missingRegistryUsesTheNativeUdtCollectionSetters() throws Exception {
        final UDTValue value = mock(UDTValue.class);
        final Method set = CassandraExecutor.class.getDeclaredMethod("setUdtField", UDTValue.class, int.class, DataType.class, Object.class, boolean.class);
        set.setAccessible(true);
        final List<String> labels = List.of("b", "a", "b");
        final Map<String, Integer> counts = Map.of("b", 2, "a", 1);

        set.invoke(null, value, 0, DataType.list(DataType.text()), labels, false);
        set.invoke(null, value, 1, DataType.set(DataType.text()), labels, false);
        set.invoke(null, value, 2, DataType.map(DataType.text(), DataType.cint()), counts, false);

        verify(value).setList(0, labels);
        verify(value).setSet(1, Set.of("a", "b"));
        verify(value).setMap(2, counts);
    }

    @Test
    void exactClassCodecMissFallsBackToNativeAddressTimeAndNestedFields() throws Exception {
        final CodecRegistry registry = new CodecRegistry();
        final UserType nested = userType(registry, "contact", "name", DataType.text());
        final UserType type = userType(registry, "profile", "host", DataType.inet(), "start", DataType.time(), "contact", nested);
        final UDTValue value = type.newValue();
        final InetAddress address = InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 });
        final Method fallback = CassandraExecutor.class.getDeclaredMethod("setUdtFieldFallback", UDTValue.class, int.class, DataType.class, Object.class,
                CodecNotFoundException.class, DataType.class, boolean.class);
        fallback.setAccessible(true);

        assertEquals(false, fallback.invoke(null, value, 0, DataType.inet(), address, null, null, false));
        assertTrue(value.isNull(0));
        assertEquals(true, fallback.invoke(null, value, 0, DataType.inet(), address, null, DataType.inet(), false));
        assertEquals(true, fallback.invoke(null, value, 1, DataType.time(), TIME_OF_DAY, null, DataType.time(), false));
        assertEquals(true, fallback.invoke(null, value, 2, nested, Map.of("name", "Ada"), null, nested, false));
        assertEquals(address, value.getInet(0));
        assertEquals(TIME_OF_DAY.toNanoOfDay(), value.getTime(1));
        assertEquals("Ada", value.getUDTValue(2).getString("name"));
    }

    @Test
    @SuppressWarnings("rawtypes")
    void udtCodecWritesListIntoSetFieldAndSetIntoListField() {
        final CodecRegistry registry = new CodecRegistry();
        final UserType setUdt = userType(registry, "nums_set", "nums", DataType.set(DataType.cint()));
        final UserType listUdt = userType(registry, "nums_list", "nums", DataType.list(DataType.cint()));
        final UDTCodec<Map> setCodec = UDTCodec.create(setUdt, Map.class);
        final UDTCodec<Map> listCodec = UDTCodec.create(listUdt, Map.class);

        final Map decodedSet = setCodec.deserialize(setCodec.serialize(Map.of("nums", new ArrayList<>(List.of(1, 2, 1))), ProtocolVersion.V4),
                ProtocolVersion.V4);
        assertEquals(Set.of(1, 2), decodedSet.get("nums"));

        final Map decodedList = listCodec.deserialize(listCodec.serialize(Map.of("nums", new LinkedHashSet<>(List.of(3, 4))), ProtocolVersion.V4),
                ProtocolVersion.V4);
        assertEquals(List.of(3, 4), decodedList.get("nums"));

        final UDTCodec<UdtListBean> listBeanCodec = UDTCodec.create(setUdt, UdtListBean.class);
        final UdtListBean listBean = new UdtListBean();
        listBean.setNums(new ArrayList<>(List.of(5, 6)));
        assertEquals(Set.of(5, 6), Set.copyOf(listBeanCodec.deserialize(listBeanCodec.serialize(listBean, ProtocolVersion.V4), ProtocolVersion.V4).getNums()));
        assertEquals(Set.of(5, 6), setCodec.deserialize(listBeanCodec.serialize(listBean, ProtocolVersion.V4), ProtocolVersion.V4).get("nums"));

        final UDTCodec<UdtSetBean> setBeanCodec = UDTCodec.create(listUdt, UdtSetBean.class);
        final UdtSetBean setBean = new UdtSetBean();
        setBean.setNums(new LinkedHashSet<>(List.of(7, 8)));
        assertEquals(List.of(7, 8), listCodec.deserialize(setBeanCodec.serialize(setBean, ProtocolVersion.V4), ProtocolVersion.V4).get("nums"));

        final UDTCodec<Map> intCodec = UDTCodec.create(userType(registry, "nums_int", "nums", DataType.cint()), Map.class);
        assertThrows(CodecNotFoundException.class, () -> intCodec.serialize(Map.of("nums", List.of(1, 2)), ProtocolVersion.V4));
    }

    @Test
    @SuppressWarnings("rawtypes")
    void udtCodecGuardsMismatchedContainerFieldTypesUnwrapsWrappersAndRejectsObjectClass() {
        final CodecRegistry registry = new CodecRegistry();
        final UserType nestedUdt = userType(registry, "nested_k", "k", DataType.text());
        final UDTCodec<Map> nestedMapCodec = UDTCodec.create(nestedUdt, Map.class);
        registry.register(nestedMapCodec);

        final UserType outerUdt = userType(registry, "outer_guard", "name", DataType.text(), "count", DataType.cint(), "nested", nestedUdt);
        final UDTCodec<Map> outerCodec = UDTCodec.create(outerUdt, Map.class);

        final Map<String, Object> validInput = new LinkedHashMap<>();
        validInput.put("name", java.util.Optional.of("Ada"));
        validInput.put("count", Nullable.empty());
        validInput.put("nested", Map.of("k", "val"));

        final Map decoded = outerCodec.deserialize(outerCodec.serialize(validInput, ProtocolVersion.V4), ProtocolVersion.V4);
        assertEquals("Ada", decoded.get("name"));
        assertNull(decoded.get("count"));
        assertEquals(Map.of("k", "val"), decoded.get("nested"));

        assertThrows(CodecNotFoundException.class, () -> outerCodec.serialize(Map.of("count", List.of(1, 2)), ProtocolVersion.V4));

        final UDTCodec<Object> objectCodec = UDTCodec.create(outerUdt, Object.class);
        assertThrows(IllegalArgumentException.class, () -> objectCodec.serialize(new Object(), ProtocolVersion.V4));
        final IllegalArgumentException listFailure = assertThrows(IllegalArgumentException.class,
                () -> objectCodec.serialize(List.of(1, "x"), ProtocolVersion.V4));
        assertTrue(listFailure.getMessage().contains("Invalid Java class type"), listFailure.getMessage());
        final IllegalArgumentException mapFailure = assertThrows(IllegalArgumentException.class,
                () -> objectCodec.serialize(Map.of("count", 1), ProtocolVersion.V4));
        assertTrue(mapFailure.getMessage().contains("Invalid Java class type"), mapFailure.getMessage());
    }

    @Test
    void aContainerNoCodecAcceptsForAUdtFieldFailsWithCodecNotFound() throws Exception {
        final UserType udt = userType(new CodecRegistry(), "u_container", "t", DataType.text(), "ts", DataType.timestamp());
        final Method method = CassandraExecutor.class.getDeclaredMethod("setUdtField", UDTValue.class, int.class, DataType.class, Object.class, boolean.class);
        method.setAccessible(true);

        for (final Object value : new Object[] { java.util.Optional.of(List.of(1)), List.of(1), Map.of(1, 2) }) {
            final Throwable thrown = assertThrows(InvocationTargetException.class, () -> method.invoke(null, udt.newValue(), 0, DataType.text(), value, false));
            assertInstanceOf(CodecNotFoundException.class, thrown.getCause());
        }
    }

    @Test
    void aRegisteredMapCodecEncodesUdtElementsOfCollectionFields() throws Exception {
        final CodecRegistry registry = new CodecRegistry();
        final UserType inner = userType(registry, "inner_reg", "a", DataType.cint());
        registry.register(new InnerMapCodec(inner));
        final UserType outer = userType(registry, "outer_reg", "lst", DataType.list(inner, true), "mv", DataType.map(DataType.text(), inner, true), "st",
                DataType.set(inner, true));
        final Method method = CassandraExecutor.class.getDeclaredMethod("setUdtField", UDTValue.class, int.class, DataType.class, Object.class, boolean.class);
        method.setAccessible(true);

        final UDTValue value = outer.newValue();
        method.invoke(null, value, 0, outer.getFieldType("lst"), List.of(Map.of("A", 5)), false);
        method.invoke(null, value, 1, outer.getFieldType("mv"), Map.of("k", Map.of("A", 6)), false);
        method.invoke(null, value, 2, outer.getFieldType("st"), Set.of(Map.of("A", 7)), false);

        assertEquals(1005, value.getList(0, UDTValue.class).get(0).getInt(0));
        assertEquals(1006, value.getMap(1, String.class, UDTValue.class).get("k").getInt(0));
        assertEquals(1007, value.getSet(2, UDTValue.class).iterator().next().getInt(0));

        final UserType plainInner = userType(new CodecRegistry(), "plain_inner", "a", DataType.cint());
        final UserType plainOuter = userType(new CodecRegistry(), "plain_outer", "lst", DataType.list(plainInner, true));
        final UDTValue plain = plainOuter.newValue();
        method.invoke(null, plain, 0, plainOuter.getFieldType("lst"), List.of(Map.of("a", 5)), false);
        assertEquals(5, plain.getList(0, UDTValue.class).get(0).getInt(0));
    }

    @Test
    void anEmptyMapForANestedUdtIsRejectedAsAMapNamingNoFieldIs() throws Throwable {
        final CodecRegistry registry = new CodecRegistry();
        final UserType inner = userType(registry, "inner_empty", "a", DataType.cint());
        final UserType outer = userType(registry, "outer_empty", "n", inner, "l", DataType.list(inner, true), "s", DataType.set(inner, true), "m",
                DataType.map(DataType.text(), inner, true));

        for (final Map<?, ?> noField : List.of(Map.of(), new HashMap<>(), Map.of("A", 1))) {
            assertThrows(CodecNotFoundException.class, () -> setUdtField(outer, outer.newValue(), "n", noField));
            assertThrows(CodecNotFoundException.class, () -> setUdtField(outer, outer.newValue(), "l", List.of(noField, Map.of("a", 1))));
            assertThrows(CodecNotFoundException.class, () -> setUdtField(outer, outer.newValue(), "l", List.of(Map.of("a", 1), noField)));
            assertThrows(CodecNotFoundException.class, () -> setUdtField(outer, outer.newValue(), "s", new LinkedHashSet<>(List.of(noField))));
            assertThrows(CodecNotFoundException.class, () -> setUdtField(outer, outer.newValue(), "m", Map.of("k", noField)));
        }

        final Map<String, Object> nullField = new HashMap<>();
        nullField.put("a", null);
        final UDTValue value = outer.newValue();
        setUdtField(outer, value, "n", nullField);
        assertTrue(value.getUDTValue("n").isNull("a"));

        setUdtField(outer, value, "l", List.of(nullField, Map.of("a", 1)));
        assertTrue(value.getList("l", UDTValue.class).get(0).isNull("a"));
        assertEquals(1, value.getList("l", UDTValue.class).get(1).getInt("a"));

        setUdtField(outer, value, "s", new LinkedHashSet<>(List.of(nullField)));
        assertTrue(value.getSet("s", UDTValue.class).iterator().next().isNull("a"));

        setUdtField(outer, value, "m", Map.of("k", nullField));
        assertTrue(value.getMap("m", String.class, UDTValue.class).get("k").isNull("a"));
    }

    @Test
    void anEmptyContainerOfTheWrongKindForACollectionField() throws Throwable {
        final UserType udt = userType(new CodecRegistry(), "u_empty_kind", "lt", DataType.list(DataType.text()), "si", DataType.set(DataType.cint()), "mt",
                DataType.map(DataType.text(), DataType.text()));

        final UDTValue value = udt.newValue();
        setUdtField(udt, value, "lt", new LinkedHashSet<>());
        setUdtField(udt, value, "si", new ArrayList<>());
        assertTrue(value.getList("lt", String.class).isEmpty());
        assertTrue(value.getSet("si", Integer.class).isEmpty());

        setUdtField(udt, value, "lt", new LinkedHashSet<>(List.of("x")));
        assertEquals(List.of("x"), value.getList("lt", String.class));

        assertThrows(CodecNotFoundException.class, () -> setUdtField(udt, udt.newValue(), "lt", new HashMap<>()));
        assertThrows(CodecNotFoundException.class, () -> setUdtField(udt, udt.newValue(), "si", new HashMap<>()));
        assertThrows(CodecNotFoundException.class, () -> setUdtField(udt, udt.newValue(), "mt", new ArrayList<>()));
        assertThrows(CodecNotFoundException.class, () -> setUdtField(udt, udt.newValue(), "mt", new ArrayList<>(List.of("x"))));
    }

    @Test
    void udtFieldsUseExactNamesEvenWhenTheInputMapDoesNot() {
        final UserType type = userType(REGISTRY, "case_sensitive", "upc", DataType.text(), "UPC", DataType.text());
        final UserType outer = userType(REGISTRY, "outer_case", "payload", type);
        final var codec = UDTCodec.create(type, Map.class);
        final var nested = UDTCodec.create(outer, Map.class);
        final Map<String, String> folded = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        folded.put("upc", "lower");
        final var expected = type.newValue().setString(0, "lower");
        assertEquals(expected, codec.serialize(folded));
        assertEquals(expected, nested.serialize(Map.of("payload", folded)).getUDTValue(0));
        folded.clear();
        folded.put("UpC", "neither");
        assertThrows(CodecNotFoundException.class, () -> codec.serialize(folded));
        assertThrows(CodecNotFoundException.class, () -> nested.serialize(Map.of("payload", folded)));

        final Map<String, String> identity = new IdentityHashMap<>();
        identity.put(new String("upc"), "lower");
        assertEquals(expected, codec.serialize(identity));
        identity.put(new String("upc"), "other");
        assertThrows(IllegalArgumentException.class, () -> codec.serialize(identity));
    }

    @Test
    void udtAndPositionalColumnsUsePhysicalNamesWhileExplicitMarkersUsePropertyNames() {
        final SwappedAddress source = new SwappedAddress(7, "Oak");
        final var codec = UDTCodec.create(ADDR, SwappedAddress.class);
        assertEquals(source, codec.deserialize(addr("Oak", 7)));
        assertEquals(addr("Oak", 7), codec.serialize(source));

        try (Fixture fixture = new Fixture(REGISTRY, new String[] { "street", "zip" }, DataType.text(), DataType.cint())) {
            final Object[] expected = { "Oak", 7 };
            assertArrayEquals(expected, fixture.bind("INSERT INTO t(street,zip) VALUES (?,?)", source));
            assertArrayEquals(expected, fixture.bind("INSERT INTO t(street,zip) VALUES (:zip,:street)", source));
        }
    }

    @Test
    @SuppressWarnings("rawtypes")
    void udtBlobFieldsAcceptByteArraysInBeansMapsAndLists() {
        final CodecRegistry registry = new CodecRegistry();
        final UserType userType = userType(registry, "blob_type", "data", DataType.blob());
        final UDTCodec<BlobEntity> beanCodec = UDTCodec.create(userType, BlobEntity.class);
        final UDTCodec<Map> mapCodec = UDTCodec.create(userType, Map.class);
        final UDTCodec<List> listCodec = UDTCodec.create(userType, List.class);

        for (final byte[] bytes : new byte[][] { new byte[0], { 1, 2, 3 } }) {
            final BlobEntity bean = new BlobEntity();
            bean.setData(bytes);
            assertArrayEquals(bytes, beanCodec.deserialize(beanCodec.serialize(bean, ProtocolVersion.V4), ProtocolVersion.V4).getData());
            assertEquals(ByteBuffer.wrap(bytes),
                    mapCodec.deserialize(mapCodec.serialize(Map.of("data", bytes), ProtocolVersion.V4), ProtocolVersion.V4).get("data"));
            assertEquals(ByteBuffer.wrap(bytes), listCodec.deserialize(listCodec.serialize(List.of(bytes), ProtocolVersion.V4), ProtocolVersion.V4).get(0));
            assertArrayEquals(bytes, beanCodec.parse(beanCodec.format(bean)).getData());
        }

        final ByteBuffer buffer = ByteBuffer.wrap(new byte[] { 9, 4, 5 });
        buffer.position(1);
        assertEquals(ByteBuffer.wrap(new byte[] { 4, 5 }),
                mapCodec.deserialize(mapCodec.serialize(Map.of("data", buffer), ProtocolVersion.V4), ProtocolVersion.V4).get("data"));
        assertEquals(1, buffer.position());
        assertNull(beanCodec.deserialize(beanCodec.serialize(new BlobEntity(), ProtocolVersion.V4), ProtocolVersion.V4).getData());

        final AtomicReference<RuntimeException> codecFailure = new AtomicReference<>();
        registry.register(new TypeCodec<>(DataType.blob(), byte[].class) {
            @Override
            public ByteBuffer serialize(final byte[] value, final ProtocolVersion version) {
                if (codecFailure.get() != null) {
                    throw codecFailure.get();
                }
                return ByteBuffer.wrap(new byte[] { 42 });
            }

            @Override
            public byte[] deserialize(final ByteBuffer bytes, final ProtocolVersion version) {
                return new byte[] { 42 };
            }

            @Override
            public byte[] parse(final String value) {
                return new byte[] { 42 };
            }

            @Override
            public String format(final byte[] value) {
                return "0x2a";
            }
        });
        final BlobEntity customValue = new BlobEntity();
        customValue.setData(new byte[] { 1, 2, 3 });
        assertEquals(ByteBuffer.wrap(new byte[] { 42 }), beanCodec.serialize(customValue).getBytes("data"));
        final IllegalStateException failure = new IllegalStateException("custom serializer failed");
        codecFailure.set(failure);
        assertSame(failure, assertThrows(IllegalStateException.class, () -> beanCodec.serialize(customValue)));
        final CodecNotFoundException unspecifiedType = new CodecNotFoundException("custom lookup failed", DataType.blob(), null);
        codecFailure.set(unspecifiedType);
        assertSame(unspecifiedType, assertThrows(CodecNotFoundException.class, () -> beanCodec.serialize(customValue)));
    }

    @Test
    void udtCodecBeanDeserializeKeepsBlobBytes() {
        final UserType userType = userType(new CodecRegistry(), "blobbed", "data", DataType.blob());
        final UDTValue udtValue = mock(UDTValue.class);
        when(udtValue.getObject(0)).thenAnswer(invocation -> ByteBuffer.wrap(new byte[] { 6, 7 }));

        final UDTCodec<BlobEntity> codec = UDTCodec.create(userType, BlobEntity.class);

        assertArrayEquals(new byte[] { 6, 7 }, codec.deserialize(udtValue).getData());
    }

    @Test
    @SuppressWarnings("rawtypes")
    void udtBlobFieldsUseTheSameBase64Rule() {
        final UserType blobType = userType(new CodecRegistry(), "blob_v", "v", DataType.blob());
        final UDTCodec<Map> mapCodec = UDTCodec.create(blobType, Map.class);
        final UDTCodec<Text> textCodec = UDTCodec.create(blobType, Text.class);

        assertAll(
                () -> assertEquals(ByteBuffer.wrap(BYTES),
                        mapCodec.deserialize(mapCodec.serialize(Map.of("v", BASE64), ProtocolVersion.V4), ProtocolVersion.V4).get("v")),
                () -> assertEquals(ByteBuffer.wrap(BYTES),
                        mapCodec.deserialize(textCodec.serialize(new Text(BASE64), ProtocolVersion.V4), ProtocolVersion.V4).get("v")),
                () -> {
                    final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                            () -> mapCodec.serialize(Map.of("v", "not base64!"), ProtocolVersion.V4));
                    assertTrue(e.getMessage().contains("UDT field 'v' (index 0)"), e.getMessage());
                    assertTrue(e.getMessage().contains("not valid base64"), e.getMessage());
                }, () -> assertEquals(BASE64, textCodec.deserialize(mapCodec.serialize(Map.of("v", BYTES), ProtocolVersion.V4), ProtocolVersion.V4).getV()),
                () -> assertEquals(ByteBuffer.wrap(BYTES),
                        mapCodec.deserialize(mapCodec.serialize(Map.of("v", BYTES), ProtocolVersion.V4), ProtocolVersion.V4).get("v")));
    }

    @Test
    @SuppressWarnings("rawtypes")
    void aStringBuilderOrStringBufferWrittenToABlobUdtFieldIsDecoded() {
        final UserType blobType = userType(new CodecRegistry(), "sb_blob", "v", DataType.blob());
        final UDTCodec<Map> mapCodec = UDTCodec.create(blobType, Map.class);
        final UDTCodec<BuilderField> beanCodec = UDTCodec.create(blobType, BuilderField.class);

        assertAll(
                () -> assertEquals(ByteBuffer.wrap(BYTES),
                        mapCodec.deserialize(mapCodec.serialize(Map.of("v", new StringBuilder(BASE64)), ProtocolVersion.V4), ProtocolVersion.V4).get("v")),
                () -> assertEquals(ByteBuffer.wrap(BYTES),
                        mapCodec.deserialize(mapCodec.serialize(Map.of("v", new StringBuffer(BASE64)), ProtocolVersion.V4), ProtocolVersion.V4).get("v")),
                () -> {
                    final BuilderField bean = new BuilderField();
                    bean.setV(new StringBuilder(BASE64));
                    assertEquals(ByteBuffer.wrap(BYTES), mapCodec.deserialize(beanCodec.serialize(bean, ProtocolVersion.V4), ProtocolVersion.V4).get("v"));
                    assertEquals(BASE64, beanCodec.deserialize(beanCodec.serialize(bean, ProtocolVersion.V4), ProtocolVersion.V4).getV().toString());
                }, () -> {
                    final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                            () -> mapCodec.serialize(Map.of("v", new StringBuffer("not base64!")), ProtocolVersion.V4));
                    assertTrue(e.getMessage().contains("UDT field 'v' (index 0)"), e.getMessage());
                    assertTrue(e.getMessage().contains("not valid base64"), e.getMessage());
                }, () -> assertThrows(CodecNotFoundException.class, () -> mapCodec.serialize(Map.of("v", CharBuffer.wrap(BASE64)), ProtocolVersion.V4)));
    }

    @Test
    @SuppressWarnings("rawtypes")
    void aBufferForATimestampUdtFieldKeepsTheLookupFailure() {
        final UDTCodec<Map> mapCodec = UDTCodec.create(userType(new CodecRegistry(), "ts_buf", "ts", DataType.timestamp()), Map.class);

        final CodecNotFoundException rejected = assertThrows(CodecNotFoundException.class,
                () -> mapCodec.serialize(Map.of("ts", ByteBuffer.wrap(BYTES)), ProtocolVersion.V4));

        assertAll(() -> assertEquals(DataType.timestamp(), rejected.getCqlType()), () -> assertEquals(1, rejected.getSuppressed().length),
                () -> assertInstanceOf(IllegalArgumentException.class, rejected.getSuppressed()[0]),
                () -> assertTrue(rejected.getSuppressed()[0].getMessage().contains("Cannot convert a blob"), rejected.getSuppressed()[0].getMessage()));
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    void aUdtCodecWritesAnInetField() throws Exception {
        final CodecRegistry registry = new CodecRegistry();
        final UserType udt = userType(registry, "host_inet", "name", DataType.text(), "ip", DataType.inet(), "alt", DataType.inet());
        final InetAddress v4 = InetAddress.getByAddress(new byte[] { 10, 1, 2, 3 });
        final InetAddress v6 = InetAddress.getByName("::1");

        final UDTCodec<Map> mapCodec = UDTCodec.create(udt, Map.class);
        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("name", "a");
        map.put("ip", v4);
        map.put("alt", v6);
        final Map decoded = mapCodec.deserialize(mapCodec.serialize(map, ProtocolVersion.V4), ProtocolVersion.V4);
        assertEquals(map, new LinkedHashMap<>(decoded));
        assertEquals(map, new LinkedHashMap<>(mapCodec.deserialize(mapCodec.serialize(decoded, ProtocolVersion.V4), ProtocolVersion.V4)));

        final UDTCodec<HostBean> beanCodec = UDTCodec.create(udt, HostBean.class);
        final HostBean host = new HostBean();
        host.setName("b");
        host.setIp(v4);
        host.setAlt(Optional.of(v6));
        final HostBean read = beanCodec.deserialize(beanCodec.serialize(host, ProtocolVersion.V4), ProtocolVersion.V4);
        assertEquals("b", read.getName());
        assertEquals(v4, read.getIp());
        assertEquals(Optional.of(v6), read.getAlt());
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    void aCollectionUdtFieldIsWrittenWithTheCodecSelectedByValue() {
        final CodecRegistry registry = new CodecRegistry();
        registry.register(intArrayCodec());
        final UserType udt = userType(registry, "nums_holder", "nums", DataType.list(DataType.cint()));
        final UDTCodec<Map> mapCodec = UDTCodec.create(udt, Map.class);
        final TypeCodec<List<Integer>> listCodec = TypeCodec.list(TypeCodec.cint());

        for (final Object value : new Object[] { new ArrayList<>(List.of(1, 2)), new LinkedHashSet<>(List.of(1, 2)), new int[] { 1, 2 } }) {
            final UDTValue written = decode(udt, mapCodec.serialize(Map.of("nums", value), ProtocolVersion.V4));
            assertEquals(List.of(1, 2), written.get("nums", listCodec), value.getClass().getName());
        }

        final UDTCodec<UdtListBean> beanCodec = UDTCodec.create(udt, UdtListBean.class);
        final UdtListBean nums = new UdtListBean();
        nums.setNums(new ArrayList<>(List.of(3, 4)));
        final ByteBuffer bytes = beanCodec.serialize(nums, ProtocolVersion.V4);
        assertEquals(List.of(3, 4), decode(udt, bytes).get("nums", listCodec));
        assertEquals(List.of(3, 4), beanCodec.deserialize(bytes, ProtocolVersion.V4).getNums());

        final CodecRegistry mapRegistry = new CodecRegistry();
        final TypeCodec<Map<String, String>> textMapCodec = TypeCodec.map(TypeCodec.varchar(), TypeCodec.varchar());
        mapRegistry.register(new MappedCodec<>(StringBuilder.class, textMapCodec, sb -> Map.of("sb", sb.toString()), m -> new StringBuilder(m.toString())));
        final UserType mapUdt = userType(mapRegistry, "map_holder", "m", DataType.map(DataType.text(), DataType.text()));
        final UDTCodec<Map> mapUdtCodec = UDTCodec.create(mapUdt, Map.class);
        final UDTValue written = decode(mapUdt, mapUdtCodec.serialize(Map.of("m", new LinkedHashMap<>(Map.of("a", "b"))), ProtocolVersion.V4));
        assertEquals(Map.of("a", "b"), written.get("m", textMapCodec));
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    void aCodecRegisteredForTheGivenCollectionValueWins() {
        final CodecRegistry registry = new CodecRegistry();
        final TypeCodec<List<Integer>> listCodec = TypeCodec.list(TypeCodec.cint());
        registry.register(new MappedCodec<>(Set.class, listCodec, set -> {
            final List<Integer> list = new ArrayList<>();
            for (final Object element : set) {
                list.add((Integer) element + 100);
            }
            return list;
        }, LinkedHashSet::new));
        final UserType udt = userType(registry, "set_holder", "nums", DataType.list(DataType.cint()));
        final UDTCodec<Map> mapCodec = UDTCodec.create(udt, Map.class);

        final UDTValue fromSet = decode(udt, mapCodec.serialize(Map.of("nums", new LinkedHashSet<>(List.of(1, 2))), ProtocolVersion.V4));
        assertEquals(List.of(101, 102), fromSet.get("nums", listCodec));
        assertEncoded(registry, listCodec, new LinkedHashSet<>(List.of(1, 2)), List.of(101, 102));

        final UDTValue fromList = decode(udt, mapCodec.serialize(Map.of("nums", new ArrayList<>(List.of(1, 2))), ProtocolVersion.V4));
        assertEquals(List.of(1, 2), fromList.get("nums", listCodec));
    }

    @Test
    void aMapBoundToAUdtColumnIsWrittenAsTheUdt() {
        final UDTValue expected = addr("x", 5);

        try (Fixture fixture = Fixture.of(REGISTRY, ADDR)) {
            assertEquals(expected, fixture.bind(POSITIONAL, fieldMap("x", 5), 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, List.of(fieldMap("x", 5), 1))[0]);
            assertEquals(expected, fixture.bind(NAMED, Map.of("c", fieldMap("x", 5), "id", 1))[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, java.util.Optional.of(fieldMap("x", 5)), 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, Holder.of(fieldMap("x", 5)), 1)[0]);

            assertEquals(ADDR.newValue().setString("street", "x"), fixture.bind(POSITIONAL, Map.of("street", "x", "other", 1), 1)[0]);
            assertEquals(ADDR.newValue(), fixture.bind(POSITIONAL, fieldMap(null, null), 1)[0]);

            final ColumnDefinitions definitions = definitions(new String[] { "c", "id" }, new DataType[] { ADDR, DataType.cint() });
            final MapBean bean = CassandraExecutor.toEntity(row(definitions, expected, 7), MapBean.class);
            assertEquals(fieldMap("x", 5), bean.getC());
            final Object[] bound = fixture.bind(NAMED, bean);
            assertEquals(expected, bound[0]);
            assertEquals(7, bound[1]);

            fixture.binds.clear();
            fixture.executor.prepareBatchUpdateStatement(POSITIONAL, List.of(List.of(fieldMap("x", 5), 1), List.of(fieldMap("y", 6), 2)),
                    BatchStatement.Type.UNLOGGED);
            assertEquals(2, fixture.binds.size());
            assertEquals(expected, fixture.binds.get(0)[0]);
            assertEquals(addr("y", 6), fixture.binds.get(1)[0]);

            assertSame(expected, fixture.bind(POSITIONAL, expected, 1)[0]);

            final CodecNotFoundException e = assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, Map.of("street", 5), 1));
            assertEquals(DataType.text(), e.getCqlType());
            assertEquals(TypeToken.of(Integer.class), e.getJavaType());
            assertTrue(e.getMessage().contains("parameter 'c'") && e.getMessage().contains("'street'"), e.getMessage());
            assertInstanceOf(CodecNotFoundException.class, e.getCause());
            assertTrue(assertThrows(CodecNotFoundException.class, () -> fixture.bind(NAMED, Map.of("c", Map.of("zip", 5L), "id", 1))).getMessage()
                    .contains("'zip'"));

            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, new ArrayList<>(List.of("x", 5)), 1));
        }
    }

    @Test
    void aSingleMapParameterForAUdtColumn() {
        final UDTValue expected = addr("x", 5);

        try (Fixture fixture = Fixture.single(REGISTRY, ADDR)) {
            assertEquals(expected, fixture.bind(SINGLE_POSITIONAL, fieldMap("x", 5))[0]);
            assertEquals(expected, fixture.bind(SINGLE_NAMED, fieldMap("x", 5))[0]);
            assertEquals(ADDR.newValue().setInt("zip", 5), fixture.bind(SINGLE_POSITIONAL, Map.of("zip", 5))[0]);

            assertEquals(expected, fixture.bind(SINGLE_POSITIONAL, Map.of("c", fieldMap("x", 5)))[0]);
            assertEquals(expected, fixture.bind(SINGLE_NAMED, Map.of("c", fieldMap("x", 5)))[0]);
            assertEquals(expected, fixture.bind(SINGLE_POSITIONAL, List.of(fieldMap("x", 5)))[0]);

            for (final Map<String, Object> map : List.<Map<String, Object>> of(Map.of("id", 7), new LinkedHashMap<>())) {
                assertTrue(assertThrows(IllegalArgumentException.class, () -> fixture.bind(SINGLE_POSITIONAL, map)).getMessage().contains("Missing required"));
                assertTrue(assertThrows(IllegalArgumentException.class, () -> fixture.bind(SINGLE_NAMED, map)).getMessage().contains("Missing required"));
            }
        }
    }

    @Test
    @SuppressWarnings("rawtypes")
    void aRegisteredMapCodecForTheUdtStillEncodesTheMap() {
        final CodecRegistry registry = new CodecRegistry();
        final UserType udt = userType(registry, "addr_reg_map", "street", DataType.text(), "zip", DataType.cint());
        registry.register(UDTCodec.create(udt, Map.class));
        final Map<String, Object> map = fieldMap("x", 5);

        try (Fixture fixture = Fixture.of(registry, udt)) {
            assertSame(map, fixture.bind(POSITIONAL, map, 1)[0]);
        }

        try (Fixture fixture = Fixture.single(registry, udt)) {
            assertSame(map, fixture.bind(SINGLE_POSITIONAL, map)[0]);
        }

        final List<Map<String, Object>> maps = List.of(map);

        try (Fixture fixture = Fixture.of(registry, DataType.list(udt, true))) {
            fixture.bind(POSITIONAL, maps, 1);
            final var decoded = TypeCodec.list(TypeCodec.userType(udt)).deserialize(fixture.encoded[0], ProtocolVersion.V4);
            assertEquals(List.of(udt.newValue().setString("street", "x").setInt("zip", 5)), decoded);
        }
    }

    @Test
    void aMapNamingNoFieldOfTheUdtIsNotWrittenAsAUdt() {
        final TreeMap<Integer, String> intKeys = new TreeMap<>(Map.of(1, "x"));
        final List<Map<?, ?>> noFieldMaps = List.of(new LinkedHashMap<>(), Map.of("Street", "s"), Map.of("bogus", 1), intKeys);

        try (Fixture fixture = Fixture.of(REGISTRY, ADDR)) {
            for (final Map<?, ?> map : noFieldMaps) {
                assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, map, 1), map.toString());
                assertThrows(CodecNotFoundException.class, () -> fixture.bind(NAMED, Map.of("c", map, "id", 1)), map.toString());
                assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, java.util.Optional.of(map), 1), map.toString());
                assertThrows(CodecNotFoundException.class,
                        () -> fixture.executor.prepareBatchUpdateStatement(POSITIONAL, List.of(List.of(map, 1)), BatchStatement.Type.UNLOGGED), map.toString());
            }

            assertEquals(0, fixture.binds.size());
        }

        try (Fixture fixture = Fixture.single(REGISTRY, ADDR)) {
            for (final Map<?, ?> map : noFieldMaps) {
                assertTrue(assertThrows(IllegalArgumentException.class, () -> fixture.bind(SINGLE_POSITIONAL, map), map.toString()).getMessage()
                        .contains("Missing required parameter: 'c'"), map.toString());
                assertTrue(assertThrows(IllegalArgumentException.class, () -> fixture.bind(SINGLE_NAMED, map), map.toString()).getMessage()
                        .contains("Missing required parameter: 'c'"), map.toString());
            }

            for (final Map<?, ?> map : noFieldMaps) {
                assertThrows(CodecNotFoundException.class, () -> fixture.executor.update(MapBean.class, Map.of("c", map), Filters.expr("id = 1")),
                        map.toString());
            }

            assertEquals(0, fixture.binds.size());
        }

        try (Fixture fixture = Fixture.of(REGISTRY, DataType.list(ADDR, true))) {
            for (final Map<?, ?> map : noFieldMaps) {
                assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, List.of(map), 1), map.toString());
                assertThrows(InvalidTypeException.class, () -> fixture.bind(POSITIONAL, List.of(fieldMap("x", 5), map), 1), map.toString());
            }

            assertEquals(0, fixture.binds.size());
        }

        try (Fixture fixture = Fixture.of(REGISTRY, DataType.map(DataType.text(), ADDR, true))) {
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, Map.of("k", Map.of("bogus", 1)), 1));
        }
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    void aMapNamingNoFieldOfANestedUdtIsRejectedAtEveryDepth() {
        final UDTCodec<Map> codec = UDTCodec.create(OUTER_N, Map.class);

        for (final Map<?, ?> noField : List.of(new LinkedHashMap<>(), Map.of("Street", "x"), Map.of("bogus", 1))) {
            try (Fixture fixture = Fixture.of(REGISTRY, OUTER_N)) {
                final CodecNotFoundException e = assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, mapOf("home", noField), 1));
                assertNamesNoField(e, "home");
                assertTrue(e.getMessage().contains("parameter 'c'"), e.getMessage());

                assertNamesNoField(
                        assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, mapOf("items", List.of(fieldMap("x", 5), noField)), 1)),
                        "items");
                assertNamesNoField(assertThrows(CodecNotFoundException.class, () -> fixture.bind(NAMED, Map.of("c", mapOf("home", noField), "id", 1))), "home");
                assertNamesNoField(assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, java.util.Optional.of(mapOf("home", noField)), 1)),
                        "home");
                assertNamesNoField(assertThrows(CodecNotFoundException.class, () -> fixture.executor.prepareBatchUpdateStatement(POSITIONAL,
                        List.of(List.of(mapOf("home", noField), 1)), BatchStatement.Type.UNLOGGED)), "home");
                assertEquals(0, fixture.binds.size());
            }

            try (Fixture fixture = Fixture.single(REGISTRY, OUTER_N)) {
                assertNamesNoField(assertThrows(CodecNotFoundException.class, () -> fixture.bind(SINGLE_POSITIONAL, mapOf("home", noField))), "home");
                assertNamesNoField(assertThrows(CodecNotFoundException.class,
                        () -> fixture.executor.update(MapBean.class, Map.of("c", mapOf("home", noField)), Filters.expr("id = 1"))), "home");
                assertEquals(0, fixture.binds.size());
            }

            try (Fixture fixture = Fixture.of(REGISTRY, TOP_N)) {
                assertNamesNoField(assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, mapOf("o", mapOf("home", noField)), 1)), "o.home");
            }

            try (Fixture fixture = Fixture.of(REGISTRY, DataType.list(OUTER_N, true))) {
                assertNamesNoField(assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, List.of(mapOf("home", noField)), 1)), "home");
            }

            assertNamesNoField(assertThrows(CodecNotFoundException.class, () -> codec.serialize(mapOf("home", noField), ProtocolVersion.V4)), "home");
            final CodecNotFoundException root = assertThrows(CodecNotFoundException.class, () -> codec.serialize(noField, ProtocolVersion.V4));
            assertTrue(root.getMessage().contains("names no field of ks.outer_n"), root.getMessage());
            assertEquals(OUTER_N, root.getCqlType());
        }

        try (Fixture fixture = Fixture.of(REGISTRY, OUTER_N)) {
            assertEquals(OUTER_N.newValue().setUDTValue("home", ADDR.newValue()), fixture.bind(POSITIONAL, mapOf("home", mapOf("street", null)), 1)[0]);
            assertEquals(OUTER_N.newValue().setString("tag", "t"), fixture.bind(POSITIONAL, mapOf("home", null, "tag", "t"), 1)[0]);
        }

        final List<UDTValue> stored = List.of(OUTER_N.newValue().setUDTValue("home", ADDR.newValue()).setList("items", List.of()),
                OUTER_N.newValue().setList("items", List.of(ADDR.newValue(), addr("x", 5))).setString("tag", "t"), OUTER_N.newValue());

        try (Fixture fixture = Fixture.of(REGISTRY, OUTER_N)) {
            for (final UDTValue value : stored) {
                final ColumnDefinitions definitions = definitions(new String[] { "c", "id" }, new DataType[] { OUTER_N, DataType.cint() });
                final MapBean bean = CassandraExecutor.toEntity(row(definitions, value, 7), MapBean.class);
                assertEquals(value, fixture.bind(NAMED, bean)[0], value.toString());

                final Map<?, ?> decoded = codec.deserialize(TypeCodec.userType(OUTER_N).serialize(value, ProtocolVersion.V4), ProtocolVersion.V4);
                assertEquals(value, decode(OUTER_N, codec.serialize(decoded, ProtocolVersion.V4)), value.toString());
            }
        }
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    void aFailureBelowTheColumnUdtNamesTheFieldPathAndTheParameter() {
        try (Fixture fixture = Fixture.of(REGISTRY, OUTER_PATH)) {
            final CodecNotFoundException e = assertThrows(CodecNotFoundException.class,
                    () -> fixture.bind(POSITIONAL, mapOf("name", "n", "inn", mapOf("zip", 5L)), 1));
            assertFieldPathNamed(e, "inn.zip");
            assertEquals(DataType.cint(), e.getCqlType());

            assertFieldPathNamed(assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, mapOf("items", List.of(mapOf("zip", 5L))), 1)),
                    "items.zip");
            assertFieldPathNamed(assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, mapOf("name", 5), 1)), "name");
        }

        try (Fixture fixture = Fixture.of(REGISTRY, TOP_PATH)) {
            assertFieldPathNamed(assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, mapOf("x", mapOf("inn", mapOf("street", 5))), 1)),
                    "x.inn.street");
        }

        try (Fixture fixture = Fixture.of(REGISTRY, DataType.list(OUTER_PATH, true))) {
            assertFieldPathNamed(assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, List.of(mapOf("inn", mapOf("zip", 5L))), 1)),
                    "inn.zip");
        }

        try (Fixture fixture = Fixture.of(REGISTRY, WRAP)) {
            final IllegalArgumentException base64 = assertThrows(IllegalArgumentException.class,
                    () -> fixture.bind(POSITIONAL, mapOf("w", mapOf("b", "!!")), 1));
            assertFieldPathNamed(base64, "w.b");
            assertTrue(base64.getMessage().contains("not valid base64"), base64.getMessage());
        }

        final UDTCodec<Map> codec = UDTCodec.create(WRAP, Map.class);
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> codec.serialize(mapOf("w", mapOf("b", "!!")), ProtocolVersion.V4));
        assertTrue(e.getMessage().contains("UDT field 'w.b'"), e.getMessage());
    }

    @Test
    void aWrongFirstMemberOfACollectionFieldNamesTheFieldAndTheParameter() {
        final CodecRegistry registry = new CodecRegistry();
        final UserType holder = userType(registry, "holder", "lst", DataType.list(DataType.cint(), true), "mp",
                DataType.map(DataType.text(), DataType.cint(), true), "st", DataType.set(DataType.text(), true), "maps",
                DataType.list(DataType.map(DataType.text(), DataType.cint(), true), true));

        try (Fixture fixture = Fixture.of(registry, holder)) {
            for (final Map<String, ?> value : List.of(Map.of("lst", List.of(1L)), Map.of("mp", Map.of("a", 1L)), Map.of("st", Set.of(1)),
                    Map.of("maps", List.of(Map.of("a", 1L))))) {
                assertFieldPathNamed(assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, value, 1)), value.keySet().iterator().next());
            }

            // Members that fit are written, and a null member keeps the driver's own error.
            fixture.bind(POSITIONAL, mapOf("lst", List.of(1, 2), "mp", Map.of("a", 1), "st", Set.of("x")), 1);
            final UDTValue written = (UDTValue) registry.codecFor(holder).deserialize(fixture.encoded[0], ProtocolVersion.V4);
            assertEquals(List.of(1, 2), written.getList("lst", Integer.class));
            assertEquals(Map.of("a", 1), written.getMap("mp", String.class, Integer.class));
            assertEquals(Set.of("x"), written.getSet("st", String.class));
            assertEquals("Collection elements cannot be null",
                    assertThrows(NullPointerException.class, () -> fixture.bind(POSITIONAL, mapOf("lst", Arrays.asList((Object) null)), 1)).getMessage());
            assertEquals("Map keys cannot be null",
                    assertThrows(NullPointerException.class, () -> fixture.bind(POSITIONAL, mapOf("mp", java.util.Collections.singletonMap(null, 1)), 1))
                            .getMessage());
            assertEquals("Map values cannot be null",
                    assertThrows(NullPointerException.class, () -> fixture.bind(POSITIONAL, mapOf("mp", java.util.Collections.singletonMap("a", null)), 1))
                            .getMessage());
            assertEquals("Map keys cannot be null", assertThrows(NullPointerException.class,
                    () -> fixture.bind(POSITIONAL, mapOf("maps", List.of(java.util.Collections.singletonMap(null, 1))), 1)).getMessage());
        }
    }

    @Test
    void nestedUdtFieldsRejectCyclesAndAcceptWrappedValues() {
        final Holder<Object> cycle = new Holder<>();
        cycle.setValue(cycle);
        try (Fixture fixture = Fixture.of(REGISTRY, ADDR)) {
            final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, Map.of("zip", cycle), 1));
            assertTrue(ex.getMessage().contains("Cyclic") && ex.getMessage().contains("zip"), ex.getMessage());

            assertEquals(addr("Main", 9), fixture.bind(POSITIONAL, Map.of("street", "Main", "zip", Holder.of(Optional.of(9))), 1)[0]);
        }
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    void aMapForATimeFieldFailsWithCodecNotFound() {
        final UserType timed = userType(REGISTRY, "timed2", "t", DataType.time());

        try (Fixture fixture = Fixture.of(REGISTRY, timed)) {
            final CodecNotFoundException e = assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, mapOf("t", mapOf("a", 1)), 1));
            assertFieldPathNamed(e, "t");
        }

        final UDTCodec<Map> codec = UDTCodec.create(timed, Map.class);
        assertThrows(CodecNotFoundException.class, () -> codec.serialize(mapOf("t", mapOf("a", 1)), ProtocolVersion.V4));
    }

    // ---- UDT time, timestamp & temporal/inet regressions ----

    @Test
    @SuppressWarnings("rawtypes")
    void registeredDateCodecFailuresRemainUnchangedForSqlSubclasses() {
        final AtomicReference<RuntimeException> serializerFailure = new AtomicReference<>();
        final CodecRegistry registry = new CodecRegistry().register(dateCodec(987_654_321L, serializerFailure));
        final UDTCodec<Map> codec = UDTCodec.create(timeType(registry), Map.class);

        for (final Date value : List.of(new Date(0), new java.sql.Time(0), java.sql.Timestamp.from(Instant.EPOCH))) {
            for (final RuntimeException failure : List.of(new IllegalStateException("serializer failed"),
                    new CodecNotFoundException("matching field type", DataType.time(), TypeToken.of(value.getClass())))) {
                serializerFailure.set(failure);
                assertSame(failure, assertThrows(RuntimeException.class, () -> codec.serialize(Map.of("time", value))));
                assertSame(failure, assertThrows(RuntimeException.class, () -> codec.format(Map.of("time", value))));
            }
        }
    }

    @Test
    @SuppressWarnings("rawtypes")
    void registeredDateCodecAcceptsSqlSubclassesInEveryUdtInputShape() {
        final long marker = 987_654_321L;
        final CodecRegistry registry = new CodecRegistry();
        final UserType userType = timeType(registry);
        final UDTCodec<Map> mapCodec = UDTCodec.create(userType, Map.class);
        final UDTCodec<List> listCodec = UDTCodec.create(userType, List.class);
        final UDTCodec<LegacyTimedValue> beanCodec = UDTCodec.create(userType, LegacyTimedValue.class);
        registry.register(dateCodec(marker, new AtomicReference<>()));

        for (final Date value : List.of(new Date(0), new java.sql.Time(0), java.sql.Timestamp.from(Instant.EPOCH))) {
            final LegacyTimedValue bean = new LegacyTimedValue();
            bean.setTime(value);
            assertEquals(marker, mapCodec.serialize(Map.of("time", value)).getTime(0), value.getClass().getName());
            assertEquals(marker, listCodec.serialize(List.of(value)).getTime(0), value.getClass().getName());
            assertEquals(marker, beanCodec.serialize(bean).getTime(0), value.getClass().getName());
            assertEquals(LocalTime.ofNanoOfDay(marker), mapCodec.parse(mapCodec.format(Map.of("time", value))).get("time"));
        }
    }

    @Test
    @SuppressWarnings("rawtypes")
    void registeredTimeFieldCodecTakesPrecedenceOverFallback() {
        final LocalTime time = LocalTime.of(12, 34, 56, 123);
        final AtomicReference<RuntimeException> serializerFailure = new AtomicReference<>();
        final CodecRegistry registry = new CodecRegistry().register(new TypeCodec<>(DataType.time(), LocalTime.class) {
            @Override
            public ByteBuffer serialize(final LocalTime value, final ProtocolVersion protocolVersion) {
                if (serializerFailure.get() != null) {
                    throw serializerFailure.get();
                }
                return TypeCodec.time().serialize(value == null ? null : value.toNanoOfDay() + 1, protocolVersion);
            }

            @Override
            public LocalTime deserialize(final ByteBuffer bytes, final ProtocolVersion protocolVersion) {
                final Long value = TypeCodec.time().deserialize(bytes, protocolVersion);
                return value == null ? null : LocalTime.ofNanoOfDay(value - 1);
            }

            @Override
            public LocalTime parse(final String value) {
                final Long parsed = TypeCodec.time().parse(value);
                return parsed == null ? null : LocalTime.ofNanoOfDay(parsed - 1);
            }

            @Override
            public String format(final LocalTime value) {
                return TypeCodec.time().format(value == null ? null : value.toNanoOfDay() + 1);
            }
        });

        final UDTCodec<Map> codec = UDTCodec.create(timeType(registry), Map.class);
        assertEquals(time.toNanoOfDay() + 1, codec.serialize(Map.of("time", time)).getTime(0));

        for (final RuntimeException failure : List.of(new IllegalStateException("serializer failed"),
                new CodecNotFoundException("unspecified type", DataType.time(), null),
                new CodecNotFoundException("different CQL type", DataType.text(), TypeToken.of(LocalTime.class)),
                new CodecNotFoundException("different Java type", DataType.time(), TypeToken.of(String.class)),
                new CodecNotFoundException("matching field type", DataType.time(), TypeToken.of(LocalTime.class)))) {
            serializerFailure.set(failure);
            assertSame(failure, assertThrows(RuntimeException.class, () -> codec.serialize(Map.of("time", time))));
            assertSame(failure, assertThrows(RuntimeException.class, () -> codec.format(Map.of("time", time))));
        }
    }

    @Test
    @SuppressWarnings("rawtypes")
    void timeFallbackDoesNotChangeNonTimeFieldFailures() {
        final CodecRegistry registry = new CodecRegistry().register(dateCodec(987_654_321L, new AtomicReference<>()));
        final UDTCodec<Map> codec = UDTCodec.create(fieldType(registry, DataType.text()), Map.class);

        for (final Date value : List.of(new Date(0), new java.sql.Time(0), java.sql.Timestamp.from(Instant.EPOCH))) {
            final CodecNotFoundException failure = assertThrows(CodecNotFoundException.class, () -> codec.serialize(Map.of("time", value)));
            assertEquals(DataType.text(), failure.getCqlType());
            assertEquals(TypeToken.of(value.getClass()), failure.getJavaType());
        }
    }

    @Test
    void unsupportedIntegerTimeFieldPreservesOriginalLookupFailure() {
        assertUnsupportedTimeValue(123, Integer.class);
    }

    @Test
    void unsupportedStringTimeFieldPreservesOriginalLookupFailure() {
        assertUnsupportedTimeValue("12:34:56", String.class);
    }

    @Test
    void changedDefaultZoneKeepsCapturedDateZoneAndCurrentInstantZone(@TempDir final Path tempDir) throws Exception {
        final Path output = tempDir.resolve("zone-probe.txt");
        final Path arguments = tempDir.resolve("zone-probe.args");
        final String executable = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        final String classPath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        Files.writeString(arguments, "-cp\n\"" + classPath.replace("\\", "\\\\") + "\"\n", Charset.forName(System.getProperty("native.encoding")));
        final Process process = new ProcessBuilder(executable, "-Xmx256m", "-XX:+UseSerialGC", "-Duser.timezone=UTC", "@" + arguments,
                ZoneChangeProbe.class.getName()).redirectErrorStream(true).redirectOutput(output.toFile()).start();

        try {
            assertTrue(process.waitFor(30, TimeUnit.SECONDS), "Forked time-zone probe timed out");
            assertEquals(0, process.exitValue(), () -> {
                try {
                    return Files.readString(output);
                } catch (final IOException e) {
                    return e.toString();
                }
            });
        } finally {
            process.destroyForcibly();
        }
    }

    @Test
    void dateCalendarAndJavaTimeBeanPropertiesReadBackTheirTimeOfDay() {
        final UserType userType = timeType(new CodecRegistry());
        final Instant instant = Instant.parse("2026-10-13T12:34:56.123456789Z");
        final LocalTime local = LocalTime.ofInstant(instant, ZoneId.systemDefault());

        final LegacyTimedValue legacy = new LegacyTimedValue();
        legacy.setTime(Date.from(instant));
        final Date date = roundTrip(userType, LegacyTimedValue.class, legacy).getTime();
        assertEquals(LocalDate.EPOCH.atTime(local.truncatedTo(ChronoUnit.MILLIS)), LocalDateTime.ofInstant(date.toInstant(), ZoneId.systemDefault()));

        final TimestampTimedValue timestamp = new TimestampTimedValue();
        timestamp.setTime(java.sql.Timestamp.from(instant));
        assertEquals(LocalDate.EPOCH.atTime(local), roundTrip(userType, TimestampTimedValue.class, timestamp).getTime().toLocalDateTime());

        final CalendarTimedValue calendar = new CalendarTimedValue();
        final Calendar east = Calendar.getInstance(TimeZone.getTimeZone("GMT+05:30"));
        east.setTimeInMillis(instant.toEpochMilli());
        calendar.setTime(east);
        final Calendar decoded = roundTrip(userType, CalendarTimedValue.class, calendar).getTime();
        assertEquals(LocalDate.EPOCH.atTime(18, 4, 56, 123_000_000), LocalDateTime.ofInstant(decoded.toInstant(), decoded.getTimeZone().toZoneId()));

        final InstantTimedValue instantBean = new InstantTimedValue();
        instantBean.setTime(instant);
        assertEquals(LocalDate.EPOCH.atTime(local).atZone(ZoneId.systemDefault()).toInstant(),
                roundTrip(userType, InstantTimedValue.class, instantBean).getTime());

        final LocalDateTimeTimedValue dateTime = new LocalDateTimeTimedValue();
        dateTime.setTime(LocalDateTime.of(2026, 10, 13, 12, 34, 56, 789));
        assertEquals(LocalDateTime.of(1970, 1, 1, 12, 34, 56, 789), roundTrip(userType, LocalDateTimeTimedValue.class, dateTime).getTime());
    }

    @Test
    void legacySqlTimeUdtFieldUsesNanosecondsSinceMidnight() {
        final UserType userType = timeType(new CodecRegistry());
        final java.sql.Time time = java.sql.Time.valueOf("12:34:56");
        time.setTime(time.getTime() + 123);

        assertEquals(LocalTime.of(12, 34, 56, 123_000_000).toNanoOfDay(), UDTCodec.create(userType, Map.class).serialize(Map.of("time", time)).getTime(0));
    }

    @Test
    void localTimeUdtFieldsRoundTripForBeansMapsAndCollections() {
        final UserType userType = timeType(new CodecRegistry());
        final LocalTime time = LocalTime.of(12, 34, 56, 123_456_789);
        final UDTCodec<TimedValue> beanCodec = UDTCodec.create(userType, TimedValue.class);
        final TimedValue bean = new TimedValue();
        bean.setTime(time);

        assertEquals(time.toNanoOfDay(), beanCodec.serialize(bean).getTime(0));
        assertEquals(time, beanCodec.deserialize(beanCodec.serialize(bean)).getTime());
        assertEquals(time.toNanoOfDay(), UDTCodec.create(userType, Map.class).serialize(Map.of("time", time)).getTime(0));
        assertEquals(time.toNanoOfDay(), UDTCodec.create(userType, List.class).serialize(List.of(time)).getTime(0));
    }

    @Test
    @SuppressWarnings("rawtypes")
    void nativeLongTimeValuesRemainNanosecondsAndTimestampFallbackKeepsNanos() {
        final UDTCodec<Map> codec = UDTCodec.create(timeType(new CodecRegistry()), Map.class);

        for (final long nanos : new long[] { 0, 123, LocalTime.MAX.toNanoOfDay() }) {
            assertEquals(nanos, codec.serialize(Map.of("time", nanos)).getTime(0));
        }

        final LocalTime localTime = LocalTime.of(12, 34, 56, 123_456_789);
        final java.sql.Timestamp timestamp = java.sql.Timestamp.from(LocalDate.of(2026, 10, 14).atTime(localTime).atZone(ZoneId.systemDefault()).toInstant());
        assertEquals(localTime.toNanoOfDay(), codec.serialize(Map.of("time", timestamp)).getTime(0));
    }

    @Test
    @SuppressWarnings("rawtypes")
    void timeCodecLookupUsesTheUdtsCurrentRegistry() throws Exception {
        final CodecRegistry firstRegistry = new CodecRegistry().register(dateCodec(1, new AtomicReference<>()));
        final CodecRegistry secondRegistry = new CodecRegistry().register(dateCodec(2, new AtomicReference<>()));
        final UserType firstType = timeType(firstRegistry);
        final UDTCodec<Map> firstCodec = UDTCodec.create(firstType, Map.class);
        final UDTCodec<Map> secondCodec = UDTCodec.create(timeType(secondRegistry), Map.class);
        final Map<String, java.sql.Time> value = Map.of("time", new java.sql.Time(0));

        assertEquals(1, firstCodec.serialize(value).getTime(0));
        assertEquals(2, secondCodec.serialize(value).getTime(0));
        assertEquals(1, firstCodec.serialize(value).getTime(0));

        final var setter = UserType.class.getDeclaredMethod("setCodecRegistry", CodecRegistry.class);
        setter.setAccessible(true);
        setter.invoke(firstType, secondRegistry);
        assertEquals(2, firstCodec.serialize(value).getTime(0));
    }

    @Test
    void timeColumnsReadIntoDateAndJavaTimeTypesKeepTheirTimeOfDay() {
        final LocalTime time = LocalTime.of(12, 34, 56, 123_456_789);
        final LocalDateTime expected = LocalDate.EPOCH.atTime(time);

        assertEquals(expected, CassandraExecutor.toList(timeRows(time), LocalDateTime.class).get(0));
        assertEquals(expected.atZone(ZoneId.systemDefault()).toInstant(), CassandraExecutor.toList(timeRows(time), Instant.class).get(0));
        assertEquals(expected, CassandraExecutor.toList(timeRows(time), java.sql.Timestamp.class).get(0).toLocalDateTime());
        assertEquals(expected.truncatedTo(ChronoUnit.MILLIS),
                LocalDateTime.ofInstant(CassandraExecutor.toList(timeRows(time), Date.class).get(0).toInstant(), ZoneId.systemDefault()));
        assertEquals(time, CassandraExecutor.toList(timeRows(time), LocalTime.class).get(0));

        final ResultSet bigint = timeRows(time);
        when(bigint.getColumnDefinitions().getType(0)).thenReturn(DataType.bigint());
        assertEquals(new Date(time.toNanoOfDay()), CassandraExecutor.toList(bigint, Date.class).get(0));
    }

    @Test
    @SuppressWarnings("rawtypes")
    void timeRegistryLookupDoesNotMakeTheSharedReflectionCacheAccessible() {
        final UDTCodec<Map> codec = UDTCodec.create(timeType(new CodecRegistry()), Map.class);
        final UDTValue encoded = codec.serialize(Map.of("time", new java.sql.Time(0)));

        assertFalse(ClassUtil.getDeclaredMethod(UDTValue.class, "getCodecRegistry").canAccess(encoded));
    }

    @Test
    @SuppressWarnings("rawtypes")
    void timeUdtBoundariesAndNullsRetainDriverAndBeanRepresentations() {
        final UserType userType = timeType(new CodecRegistry());
        final UDTCodec<TimedValue> beanCodec = UDTCodec.create(userType, TimedValue.class);
        final UDTCodec<Map> mapCodec = UDTCodec.create(userType, Map.class);
        final UDTCodec<List> listCodec = UDTCodec.create(userType, List.class);

        for (final LocalTime time : List.of(LocalTime.MIN, LocalTime.MAX)) {
            final TimedValue bean = new TimedValue();
            bean.setTime(time);
            final UDTValue encoded = beanCodec.serialize(bean);
            assertEquals(time.toNanoOfDay(), encoded.getTime(0));
            assertEquals(time, beanCodec.deserialize(encoded).getTime());
            assertEquals(time, mapCodec.deserialize(encoded).get("time"));
            assertEquals(time.toNanoOfDay(), listCodec.deserialize(encoded).get(0));
        }

        final UDTValue nullField = mapCodec.serialize(Collections.singletonMap("time", null));
        assertTrue(nullField.isNull(0));
        assertNull(beanCodec.deserialize(nullField).getTime());
        assertNull(beanCodec.serialize(null));
        assertNull(beanCodec.deserialize(null));
    }

    @Test
    @SuppressWarnings("rawtypes")
    void timeUdtFallbackUsesEachValueLocalTimeAndZone() {
        final UserType userType = timeType(new CodecRegistry());
        final UDTCodec<Map> codec = UDTCodec.create(userType, Map.class);
        final LocalTime time = LocalTime.of(12, 34, 56, 123_000_000);
        final LocalDate date = LocalDate.of(2026, 10, 12);
        final ZoneOffset offset = ZoneOffset.ofHoursMinutes(5, 30);
        final Instant instant = date.atTime(time).atZone(ZoneId.systemDefault()).toInstant();
        final Calendar calendar = Calendar.getInstance(TimeZone.getTimeZone(offset));
        calendar.clear();
        calendar.set(2026, Calendar.OCTOBER, 12, 12, 34, 56);
        calendar.set(Calendar.MILLISECOND, 123);

        for (final Object value : List.of(date.atTime(time), time.atOffset(offset), date.atTime(time).atOffset(offset), date.atTime(time).atZone(offset),
                instant, Date.from(instant), calendar)) {
            assertEquals(time.toNanoOfDay(), codec.serialize(Map.of("time", value)).getTime(0), value.getClass().getName());
        }
    }

    @Test
    @SuppressWarnings("rawtypes")
    void timestampUdtFieldsAcceptJavaTimeValuesAndReadIntoLocalDateTime() {
        final UserType type = fieldType(new CodecRegistry(), DataType.timestamp());
        final UDTCodec<Map> mapCodec = UDTCodec.create(type, Map.class);
        final UDTCodec<List> listCodec = UDTCodec.create(type, List.class);
        final UDTCodec<LocalDateTimeTimedValue> beanCodec = UDTCodec.create(type, LocalDateTimeTimedValue.class);
        final UDTCodec<ZonedDateTimedValue> zonedBeanCodec = UDTCodec.create(type, ZonedDateTimedValue.class);
        final LocalDateTime local = LocalDateTime.of(2026, 10, 13, 12, 34, 56, 123_000_000);
        final Instant localInstant = local.atZone(ZoneId.systemDefault()).toInstant();
        final Instant instant = Instant.parse("2026-10-13T12:34:56.123Z");
        final ZonedDateTime tokyo = instant.atZone(ZoneId.of("Asia/Tokyo"));
        final OffsetDateTime offset = instant.atOffset(ZoneOffset.ofHours(5));

        for (final Map.Entry<Object, Instant> example : List.<Map.Entry<Object, Instant>> of(Map.entry(local, localInstant), Map.entry(tokyo, instant),
                Map.entry(offset, instant), Map.entry(instant, instant))) {
            final Object value = example.getKey();
            final Instant expected = example.getValue();
            final ByteBuffer encoded = mapCodec.serialize(Map.of("time", value), ProtocolVersion.V4);

            assertEquals(Date.from(expected), mapCodec.deserialize(encoded, ProtocolVersion.V4).get("time"), value.getClass().getName());
            assertEquals(Date.from(expected), listCodec.deserialize(listCodec.serialize(List.of(value), ProtocolVersion.V4), ProtocolVersion.V4).get(0));
            final LocalDateTime decodedLocal = beanCodec.deserialize(encoded, ProtocolVersion.V4).getTime();
            final ZonedDateTime decodedZoned = zonedBeanCodec.deserialize(encoded, ProtocolVersion.V4).getTime();
            assertEquals(LocalDateTime.ofInstant(expected, ZoneId.systemDefault()), decodedLocal);
            assertEquals(expected, decodedZoned.toInstant());
            assertEquals(ZoneId.systemDefault(), decodedZoned.getZone());
            assertEquals(decodedLocal, decodedZoned.toLocalDateTime());
        }

        final LocalDateTimeTimedValue bean = new LocalDateTimeTimedValue();
        bean.setTime(local);
        assertEquals(Date.from(localInstant), beanCodec.serialize(bean).getTimestamp(0));
        assertEquals(local, roundTrip(type, LocalDateTimeTimedValue.class, bean).getTime());
        final ZonedDateTimedValue zonedBean = new ZonedDateTimedValue();
        zonedBean.setTime(tokyo);
        assertEquals(Date.from(instant), zonedBeanCodec.serialize(zonedBean).getTimestamp(0));
        assertEquals(tokyo.withZoneSameInstant(ZoneId.systemDefault()), roundTrip(type, ZonedDateTimedValue.class, zonedBean).getTime());

        final CodecNotFoundException rejected = assertThrows(CodecNotFoundException.class, () -> mapCodec.serialize(Map.of("time", "not a timestamp")));
        assertEquals(DataType.timestamp(), rejected.getCqlType());
        assertEquals(TypeToken.of(String.class), rejected.getJavaType());
        assertEquals(1, rejected.getSuppressed().length);
        assertTrue(rejected.getSuppressed()[0] instanceof IllegalArgumentException);
    }

    @Test
    @SuppressWarnings("rawtypes")
    void udtTimestampFieldRejectsLossyNumberDirectAndWrapped() {
        final UDTCodec<Map> codec = UDTCodec.create(userType(new CodecRegistry(), "ts_lossy", "ts", DataType.timestamp()), Map.class);

        assertThrows(CodecNotFoundException.class, () -> codec.serialize(Map.of("ts", 1.5), ProtocolVersion.V4));
        assertThrows(CodecNotFoundException.class, () -> codec.serialize(Map.of("ts", java.util.Optional.of(1.5)), ProtocolVersion.V4));
        assertEquals(new Date(1000L), codec.deserialize(codec.serialize(Map.of("ts", 1000L), ProtocolVersion.V4), ProtocolVersion.V4).get("ts"));
    }

    @Test
    void emptyTextSetsATimestampUdtFieldToNull() throws Throwable {
        assertTrue(setTimestampField("").isNull(0));
        assertTrue(setTimestampField(java.util.Optional.of("")).isNull(0));
        assertEquals(new Date(1000L), setTimestampField(1000L).getTimestamp(0));
        assertThrows(CodecNotFoundException.class, () -> setTimestampField("  "));
        assertThrows(CodecNotFoundException.class, () -> setTimestampField("abc"));
        assertThrows(CodecNotFoundException.class, () -> setTimestampField(1.5));

        try (Fixture fixture = new Fixture(new CodecRegistry(), new String[] { "ts", "id" }, DataType.timestamp(), DataType.cint())) {
            assertNull(fixture.bind("UPDATE t SET ts = ? WHERE id = ?", "", 1)[0]);
        }
    }

    @Test
    void udtBeanPropertiesUseTheSameDateTimestampAndInetRules() throws Exception {
        final InetAddress v4 = InetAddress.getByAddress(new byte[] { 10, 1, 2, 3 });
        final ZonedDateTime startOfDay = DAY.atStartOfDay(ZoneId.systemDefault());
        final UserType userType = userType(new CodecRegistry(), "parts", "local", DataType.date(), "instant", DataType.date(), "zoned", DataType.date(),
                "offset", DataType.date(), "host", DataType.inet(), "clock", DataType.timestamp());
        final UDTValue raw = userType.newValue()
                .setDate("local", DATE)
                .setDate("instant", DATE)
                .setDate("zoned", DATE)
                .setDate("offset", DATE)
                .setInet("host", v4)
                .setTimestamp("clock", TIMESTAMP);
        final ByteBuffer encoded = TypeCodec.userType(userType).serialize(raw, ProtocolVersion.V4);

        final UdtParts parts = UDTCodec.create(userType, UdtParts.class).deserialize(encoded, ProtocolVersion.V4);

        assertAll(() -> assertEquals(DAY.atStartOfDay(), parts.getLocal()), () -> assertEquals(startOfDay.toInstant(), parts.getInstant()),
                () -> assertEquals(startOfDay, parts.getZoned()), () -> assertEquals(startOfDay.toOffsetDateTime(), parts.getOffset()),
                () -> assertEquals("10.1.2.3", parts.getHost()),
                () -> assertEquals(OffsetTime.ofInstant(TIMESTAMP.toInstant(), ZoneId.systemDefault()), parts.getClock()));
    }

    // ---- UDT & tuple reading into beans, maps, collections, single-value & text ----

    @Test
    void udtIntoAValueTypeWithGettersIsNotReadAsABean() throws Throwable {
        final UDTValue udtValue = userType(new CodecRegistry(), "u_cal", "timeInMillis", DataType.bigint(), "lenient", DataType.cboolean()).newValue()
                .setLong(0, 86_400_000L)
                .setBool(1, true);

        assertThrows(RuntimeException.class, () -> toStructValue(GregorianCalendar.class.getName(), udtValue));

        final CalBean bean = (CalBean) toStructValue(CalBean.class.getName(), udtValue);
        assertEquals(86_400_000L, bean.getTimeInMillis());
        assertTrue(bean.isLenient());

        final TupleValue tuple = TupleType.of(ProtocolVersion.V4, new CodecRegistry(), DataType.cint(), DataType.text()).newValue(1, "x");
        final ParsingException e = assertThrows(ParsingException.class, () -> toStructValue(CalBean.class.getName(), tuple));
        assertTrue(e.getMessage().contains("TupleValue"), e.getMessage());
    }

    @Test
    void stringBuilderFieldMapReadsTimeAndUdtCollectionFieldsAsText() throws Throwable {
        final UserType inner = userType(new CodecRegistry(), "u_sb_in", "a", DataType.cint());
        final UserType outer = userType(new CodecRegistry(), "u_sb_out", "tl", DataType.list(DataType.time()), "items", DataType.list(inner, true));
        final UDTValue value = outer.newValue().setList(0, List.of(3_723_000_000_000L)).setList(1, List.of(inner.newValue().setInt(0, 9)));

        final Map<?, ?> builders = (Map<?, ?>) toStructValue("Map<String, StringBuilder>", value);
        final Map<?, ?> strings = (Map<?, ?>) toStructValue("Map<String, String>", value);

        assertInstanceOf(StringBuilder.class, builders.get("tl"));
        assertEquals(strings.get("tl"), builders.get("tl").toString());
        assertTrue(builders.get("tl").toString().contains(LocalTime.ofNanoOfDay(3_723_000_000_000L).toString()), builders.get("tl").toString());
        assertEquals(strings.get("items"), builders.get("items").toString());
    }

    @Test
    @SuppressWarnings("rawtypes")
    void udtCodecMapReadsLikeTheUnregisteredPathAndWritesItBack() throws Throwable {
        final UserType inner = userType(new CodecRegistry(), "inner_map", "a", DataType.cint());
        final UserType outer = userType(new CodecRegistry(), "outer_map", "n", DataType.cint(), "t", DataType.time(), "in", inner, "tl",
                DataType.list(DataType.time()), "items", DataType.list(inner, true));
        final UDTValue value = outer.newValue()
                .setInt(0, 1)
                .setTime(1, NANOS)
                .setUDTValue(2, inner.newValue().setInt(0, 9))
                .setList(3, List.of(NANOS))
                .setList(4, List.of(inner.newValue().setInt(0, 7)));

        final UDTCodec<Map> codec = UDTCodec.create(outer, Map.class);
        final Map<?, ?> map = codec.deserialize(value);

        assertEquals(1, map.get("n"));
        assertEquals(TIME_OF_DAY, map.get("t"));
        assertInstanceOf(LinkedHashMap.class, map.get("in"));
        assertEquals(Map.of("a", 9), map.get("in"));
        assertEquals(List.of(TIME_OF_DAY), map.get("tl"));
        assertEquals(List.of(Map.of("a", 7)), map.get("items"));
        assertEquals(toStructValue("Map<String, Object>", value), map);

        final UDTValue written = codec.serialize(map);
        assertEquals(1, written.getInt(0));
        assertEquals(NANOS, written.getTime(1));
        assertEquals(9, written.getUDTValue(2).getInt(0));
        assertEquals(List.of(NANOS), written.getList(3, Long.class));
        assertEquals(7, written.getList(4, UDTValue.class).get(0).getInt(0));

        final Map<String, Object> raw = new LinkedHashMap<>();
        raw.put("t", NANOS);
        raw.put("in", inner.newValue().setInt(0, 3));
        raw.put("tl", List.of(NANOS));
        raw.put("items", List.of(inner.newValue().setInt(0, 4)));
        final UDTValue rawWritten = codec.serialize(raw);
        assertEquals(NANOS, rawWritten.getTime(1));
        assertEquals(3, rawWritten.getUDTValue(2).getInt(0));
        assertEquals(List.of(NANOS), rawWritten.getList(3, Long.class));
        assertEquals(4, rawWritten.getList(4, UDTValue.class).get(0).getInt(0));
        assertTrue(rawWritten.isNull(0));
    }

    @Test
    void udtAndTupleValuesIntoContainerPropertiesAgreeOnDatasetAndEntityPaths() {
        final CodecRegistry registry = new CodecRegistry();
        final UserType udt = userType(registry, "udt_ab", "a", DataType.cint(), "b", DataType.text());
        final UDTValue udtValue = udt.newValue().setInt("a", 1).setString("b", "x");
        final TupleType tupleType = TupleType.of(ProtocolVersion.V4, registry, DataType.cint(), DataType.text());
        final TupleValue tuple = tupleType.newValue(1, "x");
        final UdtAddr addr = new UdtAddr(1, "x");
        final Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("a", 1);
        fields.put("b", "x");

        assertAll(() -> assertReadsBothWays(fields, "mapObj", udt, udtValue), () -> assertReadsBothWays(Map.of("a", "1", "b", "x"), "mapStr", udt, udtValue),
                () -> assertReadsBothWays(addr, "addr", udt, udtValue), () -> assertReadsBothWays("{a:1,b:'x'}", "str", udt, udtValue),
                () -> assertReadsBothWays(udtValue, "obj", udt, udtValue), () -> assertReadsBothWays(List.of(udtValue), "objList", udt, udtValue),
                () -> assertReadsBothWays(List.of("{a:1,b:'x'}"), "listStr", udt, udtValue),
                () -> assertReadsBothWays(List.of(addr), "beanList", udt, udtValue), () -> assertReadsBothWays(Set.of(addr), "beanSet", udt, udtValue),
                () -> assertReadsBothWays(List.of(addr), "beanColl", udt, udtValue),
                () -> assertReadsBothWays(new Object[] { udtValue }, "objArr", udt, udtValue),
                () -> assertReadsBothWays(new UdtAddr[] { addr }, "beanArr", udt, udtValue),
                () -> assertReadsBothWays(new Map[] { fields }, "mapArr", udt, udtValue),
                () -> assertReadsBothWays(List.of(addr, addr), "beanList", DataType.list(udt, true), List.of(udtValue, udtValue)),
                () -> assertReadsBothWays(ParsingException.class, "mapObj", tupleType, tuple),
                () -> assertReadsBothWays(ParsingException.class, "addr", tupleType, tuple),
                () -> assertReadsBothWays(List.of(tuple), "objList", tupleType, tuple),
                () -> assertReadsBothWays(new Object[] { tuple }, "objArr", tupleType, tuple), () -> assertReadsBothWays("(1,'x')", "str", tupleType, tuple),
                () -> assertReadsBothWays(List.of("(1,'x')"), "listStr", tupleType, tuple), () -> assertReadsBothWays(null, "beanList", udt, null));
    }

    @Test
    void nestedUdtAndTimeFieldsInUdtFieldMapMatchTheBeanPath() {
        final CodecRegistry registry = new CodecRegistry();
        final UserType inner = userType(registry, "inner_a", "a", DataType.cint());
        final UserType outer = userType(registry, "outer_nested", "a", DataType.cint(), "nested", inner, "b", DataType.text(), "t", DataType.time());
        final UDTValue value = outer.newValue().setInt("a", 1).setUDTValue("nested", inner.newValue().setInt("a", 9)).setString("b", "x").setTime("t", NANOS);
        final Map<String, Object> nested = new LinkedHashMap<>();
        nested.put("a", 9);
        final Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("a", 1);
        fields.put("nested", nested);
        fields.put("b", "x");
        fields.put("t", TIME_OF_DAY);
        final Map<String, String> texts = new LinkedHashMap<>();
        texts.put("a", "1");
        texts.put("nested", "{a:9}");
        texts.put("b", "x");
        texts.put("t", N.convert(TIME_OF_DAY, String.class));

        assertAll(() -> assertReadsBothWays(fields, "mapObj", outer, value), () -> assertReadsBothWays(fields, "rawMap", outer, value),
                () -> assertReadsBothWays(java.util.Optional.of(fields), "optMap", outer, value), () -> assertReadsBothWays(texts, "mapStr", outer, value),
                () -> assertInstanceOf(LinkedHashMap.class, ((Map<?, ?>) readBothWays("mapObj", outer, value)[0]).get("nested")),
                () -> assertReadsBothWays(new UdtOuter(1, nested, "x"), "outer", outer, value));
    }

    @Test
    void udtsInsideCollectionFieldsOfUdtFieldMapAreFieldMaps() {
        final CodecRegistry registry = new CodecRegistry();
        final UserType inner = userType(registry, "inner_coll", "a", DataType.cint());
        final UserType mid = userType(registry, "mid_coll", "inner", inner);
        final UserType holder = userType(registry, "holder_coll", "l", DataType.list(inner), "s", DataType.set(inner), "m",
                DataType.map(DataType.text(), inner), "deep", mid, "nums", DataType.list(DataType.cint()));
        final List<Integer> nums = List.of(1, 2);
        final UDTValue value = holder.newValue()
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

        assertAll(() -> assertReadsBothWays(fields, "mapObj", holder, value), () -> assertReadsBothWays(fields, "rawMap", holder, value),
                () -> assertReadsBothWays(java.util.Optional.of(fields), "optMap", holder, value), () -> {
                    final Map<?, ?> map = (Map<?, ?>) readBothWays("mapObj", holder, value)[0];
                    assertInstanceOf(LinkedHashMap.class, ((List<?>) map.get("l")).get(0));
                    assertInstanceOf(LinkedHashSet.class, map.get("s"));
                    assertInstanceOf(LinkedHashMap.class, ((Map<?, ?>) map.get("m")).get("k"));
                    assertInstanceOf(LinkedHashMap.class, ((Map<?, ?>) map.get("deep")).get("inner"));
                });
    }

    @Test
    void timeCollectionsAndUdtCollectionsInUdtFieldMapsUseLocalTimesAndCqlLiterals() {
        final CodecRegistry registry = new CodecRegistry();
        final UserType times = userType(registry, "times_coll", "lt", DataType.list(DataType.time()), "st", DataType.set(DataType.time()), "mt",
                DataType.map(DataType.text(), DataType.time()), "t", DataType.time());
        final UDTValue timesValue = times.newValue()
                .setList("lt", List.of(NANOS))
                .setSet("st", Set.of(NANOS))
                .setMap("mt", Map.of("k", NANOS))
                .setTime("t", NANOS);
        final Map<String, Object> timeFields = new LinkedHashMap<>();
        timeFields.put("lt", List.of(TIME_OF_DAY));
        timeFields.put("st", Set.of(TIME_OF_DAY));
        timeFields.put("mt", Map.of("k", TIME_OF_DAY));
        timeFields.put("t", TIME_OF_DAY);

        final UserType inner = userType(registry, "inner_lit", "a", DataType.cint());
        final UserType holder = userType(registry, "holder_lit", "l", DataType.list(inner), "s", DataType.set(inner), "m", DataType.map(DataType.text(), inner),
                "ll", DataType.list(DataType.list(inner)), "n", inner);
        final UDTValue holderValue = holder.newValue()
                .setList("l", List.of(inner.newValue().setInt("a", 9), inner.newValue().setInt("a", 8)))
                .setSet("s", Set.of(inner.newValue().setInt("a", 9)))
                .setMap("m", Map.of("k", inner.newValue().setInt("a", 7)))
                .setList("ll", List.of(List.of(inner.newValue().setInt("a", 6))))
                .setUDTValue("n", inner.newValue().setInt("a", 5));

        final Object[] texts = readBothWays("mapStr", holder, holderValue);

        assertAll(() -> assertReadsBothWays(timeFields, "mapObj", times, timesValue), () -> assertReadsBothWays(timeFields, "rawMap", times, timesValue),
                () -> assertInstanceOf(Map.class, texts[0], String.valueOf(texts[0])), () -> assertEquals(texts[0], texts[1]),
                () -> assertEquals("[{a:9},{a:8}]", ((Map<?, ?>) texts[0]).get("l")), () -> assertEquals("{{a:9}}", ((Map<?, ?>) texts[0]).get("s")),
                () -> assertEquals("{'k':{a:7}}", ((Map<?, ?>) texts[0]).get("m")), () -> assertEquals("[[{a:6}]]", ((Map<?, ?>) texts[0]).get("ll")),
                () -> assertEquals("{a:5}", ((Map<?, ?>) texts[0]).get("n")));
    }

    @Test
    @SuppressWarnings("rawtypes")
    void udtCollectionFieldWhoseElementsARegisteredCodecDecodedKeepsTheTextConversionInAFieldMap() {
        final CodecRegistry registry = new CodecRegistry();
        final UserType inner = userType(registry, "inner_codec_dec", "a", DataType.cint());
        registry.register(UDTCodec.create(inner, Map.class));
        final UserType holder = userType(registry, "holder_codec_dec", "l", DataType.list(inner, true), "m", DataType.map(DataType.text(), inner, true), "b",
                DataType.text());
        final Map<String, Object> element = new HashMap<>();
        element.put("a", 9);
        final UDTValue value = holder.newValue().setList("l", List.of(element)).setMap("m", Map.of("k", element)).setString("b", "x");
        assertInstanceOf(Map.class, ((List<?>) value.getObject(0)).get(0));

        final Map<String, String> texts = new LinkedHashMap<>();
        texts.put("l", N.convert(List.of(element), String.class));
        texts.put("m", N.convert(Map.of("k", element), String.class));
        texts.put("b", "x");

        assertReadsBothWays(texts, "mapStr", holder, value);
    }

    @Test
    @SuppressWarnings("rawtypes")
    void timeKeysOfCodecDecodedUdtCollectionFieldInTextFieldMapAreLocalTimeText() {
        final CodecRegistry registry = new CodecRegistry();
        final UserType inner = userType(registry, "inner_time_key", "a", DataType.cint());
        registry.register(UDTCodec.create(inner, Map.class));
        final UserType holder = userType(registry, "holder_time_key", "mt", DataType.map(DataType.time(), inner, true), "lm",
                DataType.list(DataType.map(DataType.time(), inner, true), true));
        final Map<String, Object> element = new HashMap<>();
        element.put("a", 9);
        final UDTValue value = holder.newValue().setMap("mt", Map.of(NANOS, element)).setList("lm", List.of(Map.of(NANOS, element)));

        final Map<String, String> texts = new LinkedHashMap<>();
        texts.put("mt", N.convert(Map.of(TIME_OF_DAY, element), String.class));
        texts.put("lm", N.convert(List.of(Map.of(TIME_OF_DAY, element)), String.class));

        assertReadsBothWays(texts, "mapStr", holder, value);
        assertFalse(texts.get("mt").contains(String.valueOf(NANOS)), texts.get("mt"));
    }

    @Test
    void tupleCollectionFieldInUdtFieldMapIsItsCqlLiteral() {
        final CodecRegistry registry = new CodecRegistry();
        final TupleType tuple = TupleType.of(ProtocolVersion.V4, registry, DataType.cint(), DataType.text());
        final UserType holder = userType(registry, "holder_tuple", "l", DataType.list(tuple, true), "m", DataType.map(DataType.text(), tuple, true));
        final UDTValue value = holder.newValue()
                .setList("l", List.of(tuple.newValue(1, "x"), tuple.newValue(2, "y")))
                .setMap("m", Map.of("k", tuple.newValue(3, "z")));

        final Map<String, String> texts = new LinkedHashMap<>();
        texts.put("l", "[(1,'x'),(2,'y')]");
        texts.put("m", "{'k':(3,'z')}");

        assertReadsBothWays(texts, "mapStr", holder, value);
    }

    @Test
    void timeCollectionFieldsInTextUdtFieldMapAreLocalTimeText() {
        final CodecRegistry registry = new CodecRegistry();
        final UserType times = userType(registry, "times_text_map", "lt", DataType.list(DataType.time()), "st", DataType.set(DataType.time()), "mt",
                DataType.map(DataType.text(), DataType.time()), "nums", DataType.list(DataType.bigint()));
        final UDTValue value = times.newValue()
                .setList("lt", List.of(NANOS))
                .setSet("st", Set.of(NANOS))
                .setMap("mt", Map.of("k", NANOS))
                .setList("nums", List.of(NANOS));

        final Map<String, String> texts = new LinkedHashMap<>();
        texts.put("lt", N.convert(List.of(TIME_OF_DAY), String.class));
        texts.put("st", N.convert(Set.of(TIME_OF_DAY), String.class));
        texts.put("mt", N.convert(Map.of("k", TIME_OF_DAY), String.class));
        texts.put("nums", N.convert(List.of(NANOS), String.class));

        assertReadsBothWays(texts, "mapStr", times, value);
        assertFalse(texts.get("lt").contains(String.valueOf(NANOS)), texts.get("lt"));
    }

    @Test
    @SuppressWarnings("rawtypes")
    void udtSingleFieldIntoObjectArrayPropertyConvertsItsElement() {
        final CodecRegistry registry = new CodecRegistry();
        final LocalTime time = LocalTime.of(23, 59, 58, 999_000_000);
        final Date timestamp = new Date(1_746_094_530_123L);
        final UserType udt = userType(registry, "single_elem", "times", DataType.time(), "stamps", DataType.timestamp(), "tags", DataType.cint());
        final UDTCodec<Map> mapCodec = UDTCodec.create(udt, Map.class);
        final UDTCodec<SingleFieldArrayBean> beanCodec = UDTCodec.create(udt, SingleFieldArrayBean.class);

        final Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("times", time.toNanoOfDay());
        fields.put("stamps", timestamp);
        fields.put("tags", 7);

        final SingleFieldArrayBean bean = beanCodec.deserialize(mapCodec.serialize(fields, ProtocolVersion.V4), ProtocolVersion.V4);
        assertArrayEquals(new LocalTime[] { time }, bean.getTimes());
        assertArrayEquals(new LocalDateTime[] { LocalDateTime.ofInstant(timestamp.toInstant(), ZoneId.systemDefault()) }, bean.getStamps());
        assertEquals(List.of("7"), bean.getTags());
    }

    @Test
    void distinctFieldNamesMustNotMergeWhenDecodedAsMapKeys() {
        final UserType udt = userType(REGISTRY, "encoded", "QQ==", DataType.text(), "QR==", DataType.text());
        final Row value = row(definitions(udt, "mbb"), udt.newValue().setString(1, "other"));
        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(value, UdtTextTargets.class));
        assertTrue(failure.getMessage().contains("distinct keys"), failure.getMessage());
    }

    @Test
    void udtFieldsUseTheGenericBindingOfEachProperty() {
        final BigDecimal exact = new BigDecimal("9007199254740993.12345678901234567890");
        final ColumnDefinitions columns = definitions(ADDR, "amount", "encoded", "label");
        final Row row = row(columns, addr(exact.toString(), 1), addr("AQI=", 2), addr("Oak", 3));
        final AddressViews expected = new AddressViews(new TypedAddress<>(exact, 1), new TypedAddress<>(ByteBuffer.wrap(new byte[] { 1, 2 }), 2),
                new TypedAddress<>("Oak", 3));

        assertEquals(expected, CassandraExecutor.toEntity(row, AddressViews.class));
        assertEquals(expected, CassandraExecutor.toList(resultSet(columns, row), AddressViews.class).getFirst());
        final Dataset data = CassandraExecutor.extractData(resultSet(columns, row), AddressViews.class);
        assertEquals(expected.amount(), data.getColumn("amount").getFirst());
        assertEquals(expected.encoded(), data.getColumn("encoded").getFirst());
        assertEquals(expected.label(), data.getColumn("label").getFirst());
    }

    @Test
    void nestedSingletonUdtFieldsPreserveEveryLevelOfKeyIdentity() {
        final var columns = definitions(DataType.list(ADDR), "addresses");
        final var first = new TypedAddress<>(List.of(List.of(new BigDecimal("1.00"))), 3);
        final var second = new TypedAddress<>(List.of(List.of(new BigDecimal("1.000"))), 3);
        for (int depth = 0; depth <= 2; depth++) {
            final String open = "[".repeat(depth);
            final String close = "]".repeat(depth);
            final var pair = List.of(addr(open + "1.00" + close, 3), addr(open + "1.000" + close, 3));
            assertEquals(Set.of(first, second), CassandraExecutor.toEntity(row(columns, pair), NestedAddresses.class).addresses());
        }
    }

    @Test
    void udtMembersPreserveDecimalScaleAcrossBeanWrapperMapAndJsonFields() {
        final var columns = definitions(DataType.list(ADDR), "beans", "wrapped", "maps", "amounts", "ordinary");
        final var pair = List.of(addr("1.00", 3), addr("1.000", 3));
        final var arrays = List.of(addr("[1.00]", 3), addr("[1.000]", 3));
        final var input = row(columns, pair, pair, pair, arrays, pair);
        final var first = new BigDecimal("1.00");
        final var second = new BigDecimal("1.000");
        final var expected = new AddressMembers(Set.of(new TypedAddress<>(first, 3), new TypedAddress<>(second, 3)),
                Set.of(new TypedAddress<>(java.util.Optional.of(first), 3), new TypedAddress<>(java.util.Optional.of(second), 3)),
                Set.of(Map.of("street", first, "zip", 3), Map.of("street", second, "zip", 3)),
                Set.of(new TypedAddress<>(List.of(first), 3), new TypedAddress<>(List.of(second), 3)),
                List.of(new TypedAddress<>(1.0d, 3), new TypedAddress<>(1.0d, 3)));

        assertEquals(expected, CassandraExecutor.toEntity(input, AddressMembers.class));
        assertEquals(expected, CassandraExecutor.toList(resultSet(columns, input), AddressMembers.class).getFirst());
        assertEquals(expected.beans(), CassandraExecutor.extractData(resultSet(columns, input), AddressMembers.class).getColumn("beans").getFirst());
    }

    @Test
    void udtMapKeysKeepTheirScaleIndependentlyOfOrdinaryValues() {
        final var columns = definitions(DataType.map(ADDR, ADDR), "indexes");
        final var first = addr("1.00", 7);
        final var second = addr("1.000", 7);
        final var indexes = CassandraExecutor.toEntity(row(columns, Map.of(first, second, second, first)), AddressIndexes.class).indexes();
        assertEquals(2, indexes.size());
        for (final var amount : List.of("1.00", "1.000")) {
            assertEquals(new TypedAddress<>(1.0d, 7), indexes.get(new TypedAddress<>(new BigDecimal(amount), 7)));
        }
    }

    @Test
    void singleUdtUsesTheSameNumericPolicyAsASetOfUdts() {
        final var member = CassandraExecutor.toEntity(row(definitions(ADDR, "single"), addr("1.000", 3)), AddressMember.class);
        assertEquals(Set.of(new TypedAddress<>(new BigDecimal("1.000"), 3)), member.single());
    }

    @Test
    void collectionOfUdtOrTupleValuesReadIntoTextIsItsCqlLiteral() {
        final List<UDTValue> list = new ArrayList<>(List.of(addr("x", 9), addr("y", 8)));
        final Set<UDTValue> set = new LinkedHashSet<>(List.of(addr("y", 8)));
        final Map<String, UDTValue> map = new LinkedHashMap<>(Map.of("k", addr("z", 7)));
        final List<TupleValue> tuples = new ArrayList<>(List.of(INT_TEXT.newValue(1, "a")));
        final Map<Long, UDTValue> timeKeyed = new LinkedHashMap<>(Map.of(LocalTime.of(7, 8, 9).toNanoOfDay(), inner(3)));

        assertTextTargets("[{street:'x',zip:9},{street:'y',zip:8}]", list, DataType.list(ADDR, true));
        assertTextTargets("{{street:'y',zip:8}}", set, DataType.set(ADDR, true));
        assertTextTargets("{'k':{street:'z',zip:7}}", map, DataType.map(DataType.text(), ADDR, true));
        assertTextTargets("[(1,'a')]", tuples, DataType.list(INT_TEXT, true));
        assertTextTargets("{'07:08:09.000000000':{a:3}}", timeKeyed, DataType.map(DataType.time(), INNER, true));

        assertTextTargets("[{street:'x',zip:9},{street:'y',zip:8}]", list, null);
        assertTextTargets("{'k':{street:'z',zip:7}}", map, null);
        assertTextTargets("[(1,'a')]", tuples, null);

        final List<List<UDTValue>> emptyFirst = new ArrayList<>(List.of(List.of(), List.of(inner(2))));
        final Map<String, List<UDTValue>> emptyFirstValue = new LinkedHashMap<>();
        emptyFirstValue.put("a", List.of());
        emptyFirstValue.put("b", List.of(inner(1)));

        for (final boolean typed : new boolean[] { true, false }) {
            assertTextTargets("[[],[{a:2}]]", emptyFirst, typed ? DataType.list(DataType.list(INNER, true)) : null);
            assertTextTargets("{'a':[],'b':[{a:1}]}", emptyFirstValue, typed ? DataType.map(DataType.text(), DataType.list(INNER, true)) : null);
            assertTextTargets("[{},{{a:3}}]", new ArrayList<>(List.of(Set.of(), Set.of(inner(3)))), typed ? DataType.list(DataType.set(INNER, true)) : null);
        }

        assertEquals(List.of("[]", "[{a:2}]"), readTextTargets(emptyFirst, DataType.list(DataType.list(INNER, true)), "ls").get("ls"));
        assertEquals(Map.of("a", "[]", "b", "[{a:1}]"),
                readTextTargets(emptyFirstValue, DataType.map(DataType.text(), DataType.list(INNER, true)), "ms").get("ms"));
        assertEquals(List.of("{street:'x',zip:9}", "{street:'y',zip:8}"), readTextTargets(list, DataType.list(ADDR, true), "ls").get("ls"));
        assertEquals("[1, 2]", readTextTargets(new ArrayList<>(List.of(1, 2)), DataType.list(DataType.cint()), "s").get("s"));
    }

    @Test
    void udtFieldMapTextRulesReachWrappersAndContainersOfText() {
        final UserType outer = userType(REGISTRY, "outer_text_rules", "tm", DataType.time(), "lst", DataType.list(INNER, true), "lt",
                DataType.list(DataType.time()), "n", DataType.cint());
        final UDTValue value = outer.newValue()
                .setTime("tm", NANOS)
                .setList("lst", List.of(inner(1), inner(2)))
                .setList("lt", List.of(LocalTime.of(4, 5, 6).toNanoOfDay()))
                .setInt("n", 5);
        final Map<String, Object> values = readTextTargets(value, outer, "ms", "mo", "mh", "ml", "ma", "mobj");

        @SuppressWarnings("unchecked")
        final Map<String, String> texts = (Map<String, String>) values.get("ms");
        assertEquals("01:02:03", texts.get("tm"));
        assertEquals("[{a:1},{a:2}]", texts.get("lst"));
        assertEquals(N.convert(List.of(LocalTime.of(4, 5, 6)), String.class), texts.get("lt"));
        assertEquals("5", texts.get("n"));

        final Map<?, ?> optionals = (Map<?, ?>) values.get("mo");
        final Map<?, ?> holders = (Map<?, ?>) values.get("mh");

        for (final Map.Entry<String, String> entry : texts.entrySet()) {
            assertEquals(Optional.of(entry.getValue()), optionals.get(entry.getKey()), entry.getKey());
            assertEquals(entry.getValue(), ((Holder<?>) holders.get(entry.getKey())).value(), entry.getKey());
        }

        final Map<?, ?> lists = (Map<?, ?>) values.get("ml");
        assertEquals(List.of("01:02:03"), lists.get("tm"));
        assertEquals(List.of("{a:1}", "{a:2}"), lists.get("lst"));
        assertEquals(List.of("04:05:06"), lists.get("lt"));
        assertEquals(List.of("5"), lists.get("n"));

        final Map<?, ?> arrays = (Map<?, ?>) values.get("ma");
        assertArrayEquals(new String[] { "01:02:03" }, (String[]) arrays.get("tm"));
        assertArrayEquals(new String[] { "{a:1}", "{a:2}" }, (String[]) arrays.get("lst"));
        assertArrayEquals(new String[] { "04:05:06" }, (String[]) arrays.get("lt"));

        final Map<?, ?> objects = (Map<?, ?>) values.get("mobj");
        assertEquals(TIME_OF_DAY, objects.get("tm"));
        assertEquals(List.of(Map.of("a", 1), Map.of("a", 2)), objects.get("lst"));
        assertEquals(List.of(LocalTime.of(4, 5, 6)), objects.get("lt"));
        assertEquals(5, objects.get("n"));
    }

    @Test
    void udtJsonFieldsUseTheDeclaredTypeAndPreserveBufferPositions() {
        final BigDecimal key = new BigDecimal("9007199254740993.12345678901234567890");
        final UserType udt = userType(REGISTRY, "binary_json", "data", DataType.text());
        final UDTValue value = udt.newValue().setString(0, "{\"" + key + "\":\"AQI=\"}");
        final JsonBinary decoded = UDTCodec.create(udt, JsonBinary.class).deserialize(value);
        assertEquals(Map.of(key, ByteBuffer.wrap(new byte[] { 1, 2 })), decoded.data());
    }

    @Test
    @SuppressWarnings("rawtypes")
    void aUdtOrTupleReadAsASingleValueOfAMapOrBeanClass() {
        final ColumnDefinitions one = definitions(REC, "c");

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            for (final Class<? extends Map> mapClass : List.of(Map.class, LinkedHashMap.class)) {
                final Map<?, ?> map = fixture.executor.readFirstColumn(row(one, rec()), mapClass);
                assertInstanceOf(mapClass, map);
                assertRecMap(map);
            }

            final Rec bean = fixture.executor.readFirstColumn(row(one, rec()), Rec.class);
            assertEquals("s1", bean.getStreet());
            assertEquals(7, bean.getZip());
            assertEquals("QUI=", bean.getB());
            assertEquals(LocalDateTime.ofInstant(SAMPLE_DATE.toInstant(), ZoneId.systemDefault()), bean.getTs());
            assertEquals(TIME_OF_DAY, bean.getTm());
            assertEquals(List.of("QUI="), bean.getLb());
            assertEquals(Map.of("k", "2020-01-02T03:04:05.678Z"), bean.getMts());

            assertEquals(rec().toString(), fixture.executor.readFirstColumn(row(one, rec()), String.class));

            final TupleValue tuple = TupleType.of(ProtocolVersion.V4, REGISTRY, DataType.cint(), DataType.text()).newValue(5, "x");
            final ParsingException e = assertThrows(ParsingException.class, () -> fixture.executor.readFirstColumn(row(one, tuple), Map.class));
            assertTrue(e.getMessage().contains("a tuple has no field names"), e.getMessage());
        }

        assertRecMap(CassandraExecutor.toList(resultSet(one, row(one, rec())), Map[].class).get(0)[0]);
        assertEquals("QUI=", CassandraExecutor.toList(resultSet(one, row(one, rec())), Rec[].class).get(0)[0].getB());
    }

    @Test
    @SuppressWarnings("rawtypes")
    void aUdtReadAsASingleValueOfAnArrayOfMapsOrBeans() {
        final ColumnDefinitions one = definitions(REC, "c");

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            final Map[] maps = fixture.executor.readFirstColumn(row(one, rec()), Map[].class);
            assertEquals(1, maps.length);
            assertRecMap(maps[0]);

            final Rec[] beans = fixture.executor.readFirstColumn(row(one, rec()), Rec[].class);
            assertEquals("QUI=", beans[0].getB());
            assertEquals(Map.of("k", "2020-01-02T03:04:05.678Z"), beans[0].getMts());
        }
    }

    @Test
    void timeKeysAndValuesInUdtMapsUseLocalTimeTextInsteadOfNanosecondCounts() {
        final UserType schedule = userType(REGISTRY, "schedule_time_map", "starts", DataType.map(DataType.time(), DataType.text()), "ends",
                DataType.map(DataType.text(), DataType.time()), "empty", DataType.map(DataType.text(), DataType.time()));
        final UDTValue rowVal = schedule.newValue()
                .setMap("starts", Map.of(NANOS, "open"), Long.class, String.class)
                .setMap("ends", Map.of("close", NANOS + 1), String.class, Long.class)
                .setMap("empty", Map.of(), String.class, Long.class);

        final ColumnDefinitions defs = definitions(schedule, "fields");
        final Object fromEntity = ParserUtil.getBeanInfo(ScheduleFieldsBean.class)
                .getPropValue(CassandraExecutor.toEntity(row(defs, rowVal), ScheduleFieldsBean.class), "fields");
        final Object fromDataset = CassandraExecutor.extractData(resultSet(defs, row(defs, rowVal)), ScheduleFieldsBean.class).getColumn("fields").get(0);
        assertEquals(fromEntity, fromDataset);
        assertEquals(Map.of("starts", Map.of("01:02:03", "open"), "ends", Map.of("close", "01:02:03.000000001"), "empty", Map.of()), fromEntity);
    }

    @Test
    void setByRuntimeClassSetsUdtFieldDirectly() throws Exception {
        final UDTValue value = ADDR.newValue();
        final Method setByRuntimeClass = CassandraExecutor.class.getDeclaredMethod("setByRuntimeClass", UDTValue.class, int.class, Object.class, Class.class);
        setByRuntimeClass.setAccessible(true);
        setByRuntimeClass.invoke(null, value, 0, "Main", String.class);
        assertEquals("Main", value.getString(0));
    }

    @Test
    void frozenUdtFieldCodecNotFoundExceptionStripsFrozenWrapper() {
        final UserType frozenAddr = (UserType) ADDR.copy(true);
        try (Fixture fixture = Fixture.of(REGISTRY, DataType.list(frozenAddr))) {
            final CodecNotFoundException e = assertThrows(CodecNotFoundException.class,
                    () -> fixture.bind(POSITIONAL, List.of(mapOf("street", new Object())), 1));
            assertTrue(e.getMessage().contains("of ks.addr has no codec"), e.getMessage());
        }
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    void udtStructLiteralMapKeysRawMapCharSequenceAndTextFieldEdgeCases() {
        // holdsDriverStruct / firstUdtValue with null ColumnDefinitions: Map keyed by UDTValue, empty Map, and TupleValue-only Map.
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            final Row udtKeyRow = mock(Row.class);
            when(udtKeyRow.getColumnDefinitions()).thenReturn(null);
            when(udtKeyRow.getObject(0)).thenReturn(Map.of(addr("Main", 1), "home"));
            final String udtKeyLiteral = fixture.executor.readFirstColumn(udtKeyRow, String.class);
            assertTrue(udtKeyLiteral.contains("Main"), udtKeyLiteral);

            final Row tupleOnlyRow = mock(Row.class);
            when(tupleOnlyRow.getColumnDefinitions()).thenReturn(null);
            when(tupleOnlyRow.getObject(0)).thenReturn(List.of(Map.of(), Map.of("t", INT_TEXT.newValue(1, "x"))));
            final String tupleOnlyLiteral = fixture.executor.readFirstColumn(tupleOnlyRow, String.class);
            assertTrue(tupleOnlyLiteral.contains("(1,'x')"), tupleOnlyLiteral);
        }

        // toStructValue into Set<Map<String, Object>>, raw Map, and CharSequence.
        final UDTValue sample = addr("Elm", 42);
        final Row structRow = row(definitions(new String[] { "setOfMaps", "rawMap", "cs" }, new DataType[] { ADDR, ADDR, ADDR }), sample, sample, sample);
        final UdtEdgeTargetsBean targets = CassandraExecutor.toEntity(structRow, UdtEdgeTargetsBean.class);
        assertEquals(Set.of(Map.of("street", "Elm", "zip", 42)), targets.getSetOfMaps());
        assertEquals(Map.of("street", "Elm", "zip", 42), targets.getRawMap());
        assertEquals("{street:'Elm',zip:42}", targets.getCs().toString());

        // textFieldValue edge cases: null field, bigint field, list<time> -> Map<String, Map<String, String>>,
        // map<text, time> -> Map<String, List<String>>, time -> Map<String, Integer> and Map<String, List<String>>.
        final UserType mixed = userType(REGISTRY, "mixed_text_field", "empty", DataType.text(), "big", DataType.bigint(), "t", DataType.time(), "lt",
                DataType.list(DataType.time()), "mt", DataType.map(DataType.text(), DataType.time()), "li", DataType.list(DataType.cint()), "mbt",
                DataType.map(DataType.bigint(), DataType.time()));
        final UDTValue mixedVal = mixed.newValue()
                .setToNull("empty")
                .setLong("big", 99L)
                .setTime("t", NANOS)
                .setList("lt", List.of(NANOS))
                .setMap("mt", Map.of("k", NANOS))
                .setList("li", List.of(1, 2))
                .setMap("mbt", Map.of(7L, NANOS));

        final Row strMapRow = row(definitions(mixed, "strMap"), mixedVal);
        final Map<String, String> asStrMap = CassandraExecutor.toEntity(strMapRow, UdtEdgeTargetsBean.class).getStrMap();
        assertNull(asStrMap.get("empty"));
        assertEquals("99", asStrMap.get("big"));
        assertEquals("01:02:03", asStrMap.get("t"));

        // untypedStructValue with map<bigint, time> and list<int>.
        final Row objMapRow = row(definitions(mixed, "objMap"), mixedVal);
        final Map<String, Object> asObjMap = CassandraExecutor.toEntity(objMapRow, UdtEdgeTargetsBean.class).getObjMap();
        assertEquals(Map.of(7L, LocalTime.ofNanoOfDay(NANOS)), asObjMap.get("mbt"));
        assertEquals(List.of(1, 2), asObjMap.get("li"));

        // textFieldValue with non-matching container targets (list<time> -> Map<String, Map<String, String>>, map<text, time> -> Map<String, List<String>>).
        final UserType ltOnly = userType(REGISTRY, "lt_only", "lt", DataType.list(DataType.time()));
        assertThrows(RuntimeException.class, () -> CassandraExecutor
                .toEntity(row(definitions(ltOnly, "mapOfMaps"), ltOnly.newValue().setList("lt", List.of(NANOS))), UdtEdgeTargetsBean.class));

        final UserType mtOnly = userType(REGISTRY, "mt_only", "mt", DataType.map(DataType.text(), DataType.time()));
        final Map<String, List<String>> mtToList = CassandraExecutor
                .toEntity(row(definitions(mtOnly, "mapOfLists"), mtOnly.newValue().setMap("mt", Map.of("k", NANOS))), UdtEdgeTargetsBean.class)
                .getMapOfLists();
        assertEquals(1, mtToList.get("mt").size());

        final UserType timeOnly = userType(REGISTRY, "time_only", "t", DataType.time());
        final Map<String, List<String>> timeToList = CassandraExecutor
                .toEntity(row(definitions(timeOnly, "mapOfLists"), timeOnly.newValue().setTime("t", NANOS)), UdtEdgeTargetsBean.class)
                .getMapOfLists();
        assertEquals(List.of("01:02:03"), timeToList.get("t"));

        // textFieldValue L2203, L2208, L2215 mismatched cqlType / container combinations.
        final UDTValue mockCollForTime = mock(UDTValue.class);
        when(mockCollForTime.getType()).thenReturn(timeOnly);
        when(mockCollForTime.getObject(0)).thenReturn(List.of("a"));
        assertEquals(Map.of("t", List.of("a")),
                CassandraExecutor.toEntity(row(definitions(timeOnly, "mapOfLists"), mockCollForTime), UdtEdgeTargetsBean.class).getMapOfLists());

        final UDTValue mockMapForTime = mock(UDTValue.class);
        when(mockMapForTime.getType()).thenReturn(timeOnly);
        when(mockMapForTime.getObject(0)).thenReturn(Map.of("k", "v"));
        assertEquals(Map.of("t", Map.of("k", "v")),
                CassandraExecutor.toEntity(row(definitions(timeOnly, "mapOfMaps"), mockMapForTime), UdtEdgeTargetsBean.class).getMapOfMaps());

        final UDTValue mockLongForListTime = mock(UDTValue.class);
        when(mockLongForListTime.getType()).thenReturn(ltOnly);
        when(mockLongForListTime.getObject(0)).thenReturn(NANOS);
        assertEquals(Map.of("lt", List.of(String.valueOf(NANOS))),
                CassandraExecutor.toEntity(row(definitions(ltOnly, "mapOfLists"), mockLongForListTime), UdtEdgeTargetsBean.class).getMapOfLists());

        assertThrows(RuntimeException.class,
                () -> CassandraExecutor.toEntity(row(definitions(timeOnly, "mapOfMaps"), timeOnly.newValue().setTime("t", NANOS)), UdtEdgeTargetsBean.class));

        // Mocked UDTValue with non-Long decoded value for a time field (e.g. from a custom LocalTime codec) and null getCodecRegistry().
        final UDTValue mockTimeUdt = mock(UDTValue.class);
        when(mockTimeUdt.getType()).thenReturn(timeOnly);
        when(mockTimeUdt.getObject(0)).thenReturn(LocalTime.of(1, 2, 3));
        assertEquals(Map.of("t", "01:02:03"),
                CassandraExecutor.toEntity(row(definitions(timeOnly, "strMap"), mockTimeUdt), UdtEdgeTargetsBean.class).getStrMap());
        assertEquals(Map.of("t", List.of("01:02:03")),
                CassandraExecutor.toEntity(row(definitions(timeOnly, "mapOfLists"), mockTimeUdt), UdtEdgeTargetsBean.class).getMapOfLists());

        final UDTValue mockListUdt = mock(UDTValue.class);
        final UserType listAddrType = userType(REGISTRY, "list_addr_null_reg", "items", DataType.list(ADDR, true));
        when(mockListUdt.getType()).thenReturn(listAddrType);
        when(mockListUdt.getObject(0)).thenReturn(Arrays.asList(sample, null));
        final Map<String, String> cqlLitMap = CassandraExecutor.toEntity(row(definitions(listAddrType, "strMap"), mockListUdt), UdtEdgeTargetsBean.class)
                .getStrMap();
        assertTrue(cqlLitMap.get("items").contains("Elm"));

        // timeOfDayElements and holdsDriverStructValues with a registered UDTCodec (non-driver UDT values in maps).
        final CodecRegistry codecReg = new CodecRegistry();
        final UserType regAddr = userType(codecReg, "addr_codec", "a", DataType.cint(), "b", DataType.text());
        codecReg.register(UDTCodec.create(regAddr, UdtAddr.class));
        final UserType nestedMapUdt = userType(codecReg, "nested_map_udt", "m1", DataType.map(DataType.bigint(), DataType.map(DataType.time(), regAddr, true)),
                "m2", DataType.map(DataType.text(), regAddr, true), "m3", DataType.map(regAddr, DataType.text(), true));
        final UDTValue mockNested = mock(UDTValue.class);
        when(mockNested.getType()).thenReturn(nestedMapUdt);
        when(mockNested.getObject(0)).thenReturn(Map.of(5L, Map.of(NANOS, new UdtAddr(1, "x"))));
        when(mockNested.getObject(1)).thenReturn(Map.of("k", new UdtAddr(2, "y")));
        when(mockNested.getObject(2)).thenReturn(Map.of(new UdtAddr(3, "z"), "v"));
        final Map<String, String> codecStrMap = CassandraExecutor.toEntity(row(definitions(nestedMapUdt, "strMap"), mockNested), UdtEdgeTargetsBean.class)
                .getStrMap();
        assertTrue(codecStrMap.get("m1").contains("01:02:03"), codecStrMap.get("m1"));
        assertTrue(codecStrMap.get("m2").contains("y"), codecStrMap.get("m2"));
        assertTrue(codecStrMap.get("m3").contains("z"), codecStrMap.get("m3"));
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    void setUdtFieldNativeFallbackTupleAndCodecParseEdgeCases() throws Throwable {
        // Setting a text field with a UDTValue or TupleValue hits L5299 false arms.
        final UserType textUdt = userType(REGISTRY, "text_only_udt", "s", DataType.text());
        assertThrows(CodecNotFoundException.class, () -> setUdtField(textUdt, textUdt.newValue(), "s", addr("Main", 1)));
        assertThrows(CodecNotFoundException.class, () -> setUdtField(textUdt, textUdt.newValue(), "s", INT_TEXT.newValue(1, "a")));

        // setNativeField with mocked UDTValue (udtRegistry == null) hits L5368 false.
        final UserType nestedType = userType(REGISTRY, "nested_native", "a", ADDR);
        final UDTValue mockTarget = mock(UDTValue.class);
        setUdtField(nestedType, mockTarget, "a", addr("Main", 1));
        verify(mockTarget).setUDTValue(0, addr("Main", 1));

        // setNativeField and setUdtFieldFallback with mocked CodecRegistry throwing CodecNotFoundException.
        final CodecRegistry missingReg = mock(CodecRegistry.class);
        final UserType mockRegNested = userType(missingReg, "mock_reg_nested", "a", ADDR, "b", DataType.blob(), "i", DataType.inet(), "s", DataType.text());
        when(missingReg.codecFor(org.mockito.ArgumentMatchers.any(DataType.class), org.mockito.ArgumentMatchers.any(Object.class)))
                .thenThrow(new CodecNotFoundException("missing", DataType.blob(), null));
        when(missingReg.codecFor(ADDR, UDTValue.class)).thenReturn(TypeCodec.userType(ADDR));
        when(missingReg.codecFor(DataType.blob(), ByteBuffer.class)).thenReturn(TypeCodec.blob());
        when(missingReg.codecFor(DataType.inet(), InetAddress.class)).thenReturn(TypeCodec.inet());

        final UDTValue regVal = mockRegNested.newValue();
        setUdtField(mockRegNested, regVal, "a", addr("Main", 1));
        assertEquals(addr("Main", 1), regVal.getUDTValue("a"));

        setUdtField(mockRegNested, regVal, "b", ByteBuffer.wrap(new byte[] { 1, 2 }));
        assertEquals(ByteBuffer.wrap(new byte[] { 1, 2 }), regVal.getBytes("b"));

        final InetAddress loopback = InetAddress.getByName("127.0.0.1");
        setUdtField(mockRegNested, regVal, "i", loopback);
        assertEquals(loopback, regVal.getInet("i"));

        assertThrows(CodecNotFoundException.class, () -> setUdtField(mockRegNested, regVal, "s", loopback));

        // udtFieldCodec rethrows NullPointerException when value is neither Collection nor Map, and wraps it for Collection/Map (L5574).
        final CodecRegistry npeReg = mock(CodecRegistry.class);
        when(npeReg.codecFor(org.mockito.ArgumentMatchers.any(DataType.class), org.mockito.ArgumentMatchers.any(Object.class)))
                .thenThrow(new NullPointerException("boom"));
        final UserType npeUdt = userType(npeReg, "npe_udt", "s", DataType.text());
        assertThrows(NullPointerException.class, () -> setUdtField(npeUdt, npeUdt.newValue(), "s", "scalar"));
        assertThrows(CodecNotFoundException.class, () -> setUdtField(npeUdt, npeUdt.newValue(), "s", List.of(1)));
        assertThrows(CodecNotFoundException.class, () -> setUdtField(npeUdt, npeUdt.newValue(), "s", Map.of("k", 1)));

        // toDriverStructValue with null element in list<frozen<addr>>, non-TupleValue in list<tuple>, and shorter tuple with codec.
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.list(ADDR, true), "addrs", "id");
            final List<Object> withNull = Arrays.asList(mapOf("street", "s", "zip", 1), null);
            fixture.executor.prepareStatement(POSITIONAL, withNull, 1);
            assertEquals(2, ((List<?>) fixture.values.get(fixture.values.size() - 1)[0]).size());

            fixture.columns(DataType.list(INT_TEXT), "tuples", "id");
            fixture.executor.prepareStatement(POSITIONAL, List.of("not-a-tuple"), 1);
            assertEquals(List.of("not-a-tuple"), fixture.values.get(fixture.values.size() - 1)[0]);
        }

        // Shorter tuple accepted by a registered tuple codec hits L5621 acceptsRegistration == true.
        final CodecRegistry tupleReg = new CodecRegistry();
        final TupleType expectedTuple = TupleType.of(ProtocolVersion.V4, tupleReg, DataType.cint(), DataType.text());
        final TupleType shortTuple = TupleType.of(ProtocolVersion.V4, tupleReg, DataType.cint());
        tupleReg.register(new TypeCodec<TupleValue>(expectedTuple, TupleValue.class) {
            @Override
            public ByteBuffer serialize(final TupleValue value, final ProtocolVersion protocolVersion) {
                return TypeCodec.tuple(expectedTuple).serialize(expectedTuple.newValue(value.getInt(0), "reg"), protocolVersion);
            }

            @Override
            public TupleValue deserialize(final ByteBuffer bytes, final ProtocolVersion protocolVersion) {
                return TypeCodec.tuple(expectedTuple).deserialize(bytes, protocolVersion);
            }

            @Override
            public TupleValue parse(final String value) {
                return TypeCodec.tuple(expectedTuple).parse(value);
            }

            @Override
            public String format(final TupleValue value) {
                return TypeCodec.tuple(expectedTuple).format(value);
            }
        });
        try (CassandraTestFixture fixture = new CassandraTestFixture(tupleReg)) {
            fixture.columns(DataType.list(expectedTuple), "tuples", "id");
            final TupleValue shortVal = shortTuple.newValue(7);
            fixture.executor.prepareStatement(POSITIONAL, List.of(shortVal), 1);
            verify(fixture.statements.get(fixture.statements.size() - 1)).set(org.mockito.ArgumentMatchers.eq(0),
                    org.mockito.ArgumentMatchers.eq(List.of(shortVal)), org.mockito.ArgumentMatchers.any(TypeCodec.class));
        }

        // UDTCodec bean with missing field (property == null at L6084) and UDTCodec.parse null/empty/"NULL"/valid (L6246).
        final UDTCodec<PartialStreetBean> partialCodec = UDTCodec.create(ADDR, PartialStreetBean.class);
        final PartialStreetBean partial = new PartialStreetBean();
        partial.setStreet("OnlyStreet");
        final UDTValue serialized = partialCodec.serialize(partial);
        assertEquals("OnlyStreet", serialized.getString("street"));
        assertTrue(serialized.isNull("zip"));

        assertNull(partialCodec.parse(null));
        assertNull(partialCodec.parse(""));
        assertNull(partialCodec.parse("NULL"));
        assertNull(partialCodec.parse("null"));
        assertEquals("Parsed", partialCodec.parse("{street:'Parsed',zip:9}").getStreet());
    }

    // ---- Forked JVM probe for time-zone changes ----

    public static final class ZoneChangeProbe {
        public static void main(final String[] args) throws Exception {
            Class.forName("com.landawn.abacus.type.AbstractTemporalType");
            TimeZone.setDefault(TimeZone.getTimeZone("GMT+09:00"));
            @SuppressWarnings("rawtypes")
            final UDTCodec<Map> codec = UDTCodec.create(timeType(new CodecRegistry()), Map.class);

            for (final Date value : List.of(new Date(0), new java.sql.Time(0), java.sql.Timestamp.from(Instant.EPOCH))) {
                assertEquals(0, codec.serialize(Map.of("time", value)).getTime(0));
            }
            assertEquals(LocalTime.of(9, 0).toNanoOfDay(), codec.serialize(Map.of("time", Instant.EPOCH)).getTime(0));
        }
    }

    // ---- Helpers ----

    @SuppressWarnings({ "unchecked", "rawtypes" })
    private static WeakReference[] readUdtIntoBeanWithFreshRegistry() throws Exception {
        final CodecRegistry registry = new CodecRegistry();
        final UserType udt = userType(registry, "udt_gc", "a", DataType.cint(), "b", DataType.text());
        final UDTValue udtValue = udt.newValue().setInt(0, 7).setString(1, "x");
        final Method toElementValue = CassandraExecutor.class.getDeclaredMethod("toElementValue", Type.class, Object.class, DataType.class);
        toElementValue.setAccessible(true);

        assertEquals(new UdtAddr(7, "x"), toElementValue.invoke(null, N.typeOf(UdtAddr.class), udtValue, udt));

        return new WeakReference[] { new WeakReference<>(registry), new WeakReference<>(udt) };
    }

    private static void setUdtField(final UserType udt, final UDTValue value, final String field, final Object fieldValue) throws Throwable {
        final Method method = CassandraExecutor.class.getDeclaredMethod("setUdtField", UDTValue.class, int.class, DataType.class, Object.class, boolean.class);
        method.setAccessible(true);
        try {
            method.invoke(null, value, udt.getFieldNames().stream().toList().indexOf(field), udt.getFieldType(field), fieldValue, false);
        } catch (final InvocationTargetException e) {
            throw e.getCause();
        }
    }

    private static UDTValue setTimestampField(final Object value) throws Throwable {
        final UserType udt = userType(new CodecRegistry(), "u_ts", "ts", DataType.timestamp(), "n", DataType.cint());
        final UDTValue udtValue = udt.newValue();
        setUdtField(udt, udtValue, "ts", value);
        return udtValue;
    }

    private static Object toStructValue(final String type, final Object value) throws Throwable {
        final Method method = CassandraExecutor.class.getDeclaredMethod("toStructValue", Type.class, Object.class);
        method.setAccessible(true);
        try {
            return method.invoke(null, TypeFactory.getType(type), value);
        } catch (final InvocationTargetException e) {
            throw e.getCause();
        }
    }

    private static UDTValue decode(final UserType udt, final ByteBuffer bytes) {
        return TypeCodec.userType(udt).deserialize(bytes, ProtocolVersion.V4);
    }

    private static Map<String, Object> fieldMap(final String street, final Integer zip) {
        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("street", street);
        map.put("zip", zip);
        return map;
    }

    private static void assertNamesNoField(final CodecNotFoundException e, final String fieldPath) {
        assertTrue(e.getMessage().contains("'" + fieldPath + "'") && e.getMessage().contains("names no field of ks.addr"), e.getMessage());
        assertEquals(ADDR, e.getCqlType(), e.getMessage());
    }

    private static void assertFieldPathNamed(final RuntimeException e, final String fieldPath) {
        assertTrue(e.getMessage().contains("UDT field '" + fieldPath + "'") && e.getMessage().contains("parameter 'c'"), e.getMessage());
    }

    private static TypeCodec<int[]> intArrayCodec() {
        return new MappedCodec<>(int[].class, TypeCodec.list(TypeCodec.cint()), array -> {
            final List<Integer> list = new ArrayList<>();
            for (final int i : array) {
                list.add(i);
            }
            return list;
        }, list -> list.stream().mapToInt(Integer::intValue).toArray());
    }

    private static UserType timeType(final CodecRegistry registry) {
        return fieldType(registry, DataType.time());
    }

    private static UserType fieldType(final CodecRegistry registry, final DataType fieldType) {
        return userType(registry, "timed_value", "time", fieldType);
    }

    private static TypeCodec<Date> dateCodec(final long marker, final AtomicReference<RuntimeException> serializerFailure) {
        return new TypeCodec<>(DataType.time(), Date.class) {
            @Override
            public ByteBuffer serialize(final Date value, final ProtocolVersion protocolVersion) {
                if (serializerFailure.get() != null) {
                    throw serializerFailure.get();
                }
                return TypeCodec.time().serialize(value == null ? null : marker, protocolVersion);
            }

            @Override
            public Date deserialize(final ByteBuffer bytes, final ProtocolVersion protocolVersion) {
                final Long nanos = TypeCodec.time().deserialize(bytes, protocolVersion);
                return nanos == null ? null : new Date(nanos);
            }

            @Override
            public Date parse(final String value) {
                final Long nanos = TypeCodec.time().parse(value);
                return nanos == null ? null : new Date(nanos);
            }

            @Override
            public String format(final Date value) {
                return TypeCodec.time().format(value == null ? null : marker);
            }
        };
    }

    @SuppressWarnings("rawtypes")
    private static <T> void assertUnsupportedTimeValue(final T value, final Class<T> javaType) {
        final CodecRegistry registry = spy(new CodecRegistry());
        final AtomicReference<CodecNotFoundException> lookupFailure = new AtomicReference<>();
        final Answer<Object> recordFailure = invocation -> {
            try {
                return invocation.callRealMethod();
            } catch (final CodecNotFoundException e) {
                lookupFailure.set(e);
                throw e;
            }
        };
        doAnswer(recordFailure).when(registry).codecFor(DataType.time(), value);
        doAnswer(recordFailure).when(registry).codecFor(DataType.time(), javaType);

        final UDTCodec<Map> codec = UDTCodec.create(timeType(registry), Map.class);
        final Map<String, T> fields = Map.of("time", value);
        final CodecNotFoundException serializeFailure = assertThrows(CodecNotFoundException.class, () -> codec.serialize(fields, ProtocolVersion.V4));
        assertSame(lookupFailure.get(), serializeFailure);
        assertEquals(DataType.time(), serializeFailure.getCqlType());
        assertEquals(TypeToken.of(javaType), serializeFailure.getJavaType());

        lookupFailure.set(null);
        final CodecNotFoundException formatFailure = assertThrows(CodecNotFoundException.class, () -> codec.format(fields));
        assertSame(lookupFailure.get(), formatFailure);
        assertEquals(DataType.time(), formatFailure.getCqlType());
        assertEquals(TypeToken.of(javaType), formatFailure.getJavaType());
    }

    private static <T> T roundTrip(final UserType userType, final Class<T> beanClass, final T bean) {
        final UDTCodec<T> codec = UDTCodec.create(userType, beanClass);
        return codec.deserialize(codec.serialize(bean));
    }

    private static ResultSet timeRows(final LocalTime time) {
        final ColumnDefinitions columns = definitions(DataType.time(), "time");
        final Row row = row(columns, time.toNanoOfDay());
        final ResultSet resultSet = resultSet(columns, row);
        when(resultSet.all()).thenReturn(List.of(row));
        return resultSet;
    }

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
            result[1] = ParserUtil.getBeanInfo(UdtContainerBean.class).getPropValue(entity, name);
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

    private static Map<String, Object> readTextTargets(final Object value, final DataType cqlType, final String... names) {
        final ColumnDefinitions definitions = definitions(cqlType, names);
        final Object[] values = new Object[names.length];
        Arrays.fill(values, value);

        final UdtTextTargets entity = CassandraExecutor.toEntity(row(definitions, values), UdtTextTargets.class);
        final Dataset dataset = CassandraExecutor.extractData(resultSet(definitions, row(definitions, values)), UdtTextTargets.class);
        final Map<String, Object> result = new LinkedHashMap<>();

        for (final String name : names) {
            final Object fromEntity = ParserUtil.getBeanInfo(UdtTextTargets.class).getPropValue(entity, name);
            final Object fromDataset = dataset.getColumn(name).get(0);
            assertEquals(describe(fromEntity), describe(fromDataset), "toEntity and extractData differ for " + name);
            result.put(name, fromEntity);
        }

        return result;
    }

    private static void assertTextTargets(final String expected, final Object driverValue, final DataType cqlType) {
        final Map<String, Object> values = readTextTargets(driverValue, cqlType, "s", "os", "sb", "cs", "hs");

        assertEquals(expected, values.get("s"));
        assertEquals(Optional.of(expected), values.get("os"));
        assertInstanceOf(StringBuilder.class, values.get("sb"));
        assertEquals(expected, values.get("sb").toString());
        assertEquals(expected, values.get("cs"));
        assertEquals(expected, ((Holder<?>) values.get("hs")).value());

        final ColumnDefinitions one = definitions(cqlType, "c");
        assertEquals(List.of(expected), CassandraExecutor.toList(resultSet(one, row(one, driverValue)), String.class));
        assertEquals(expected, CassandraExecutor.toList(resultSet(one, row(one, driverValue)), StringBuilder.class).get(0).toString());
        assertEquals(expected, CassandraExecutor.toList(resultSet(one, row(one, driverValue)), CharSequence.class).get(0));
        assertEquals(expected, CassandraExecutor.toList(resultSet(one, row(one, driverValue)), StringBuffer.class).get(0).toString());
        assertEquals(expected, CassandraExecutor.toList(resultSet(one, row(one, driverValue)), String[].class).get(0)[0]);
    }

    private static String describe(final Object value) {
        if (value instanceof final Optional<?> optional) {
            return "Optional[" + (optional.isPresent() ? describe(optional.get()) : "") + "]";
        } else if (value instanceof final Holder<?> holder) {
            return "Holder[" + describe(holder.value()) + "]";
        } else if (value instanceof final ByteBuffer buffer) {
            final byte[] bytes = new byte[buffer.remaining()];
            buffer.duplicate().get(bytes);
            return "ByteBuffer(pos=" + buffer.position() + ", " + Arrays.toString(bytes) + ")";
        } else if (value instanceof final Object[] array) {
            return "Array" + describe(Arrays.asList(array));
        } else if (value instanceof final List<?> list) {
            final List<String> elements = new ArrayList<>();
            list.forEach(element -> elements.add(describe(element)));
            return elements.toString();
        } else if (value instanceof final Set<?> set) {
            final List<String> elements = new ArrayList<>();
            set.forEach(element -> elements.add(describe(element)));
            elements.sort(null);
            return "Set" + elements;
        } else if (value instanceof final Map<?, ?> map) {
            final Map<String, String> entries = new LinkedHashMap<>();
            map.forEach((key, entryValue) -> entries.put(key instanceof ByteBuffer ? describe(key) : String.valueOf(key), describe(entryValue)));
            return entries.toString();
        }

        return value == null ? "null" : value.getClass().getSimpleName() + ":" + value;
    }

    private static UDTValue rec() {
        return REC.newValue()
                .setString("street", "s1")
                .setInt("zip", 7)
                .setBytes("b", ByteBuffer.wrap(AB))
                .setTimestamp("ts", SAMPLE_DATE)
                .setTime("tm", NANOS)
                .setList("lb", List.of(ByteBuffer.wrap(AB)), ByteBuffer.class)
                .setMap("mts", Map.of("k", SAMPLE_DATE), String.class, Date.class);
    }

    private static void assertRecMap(final Map<?, ?> map) {
        assertEquals(List.of("street", "zip", "b", "ts", "tm", "lb", "mts"), new ArrayList<>(map.keySet()));
        assertEquals("s1", map.get("street"));
        assertEquals(7, map.get("zip"));
        assertEquals(ByteBuffer.wrap(AB), map.get("b"));
        assertEquals(SAMPLE_DATE, map.get("ts"));
        assertEquals(TIME_OF_DAY, map.get("tm"));
        assertEquals(List.of(ByteBuffer.wrap(AB)), map.get("lb"));
        assertEquals(Map.of("k", SAMPLE_DATE), map.get("mts"));
    }

    // ---- Fixture types ----

    @SuppressWarnings("rawtypes")
    private static final class InnerMapCodec extends TypeCodec<Map> {
        private final UserType inner;

        InnerMapCodec(final UserType inner) {
            super(inner, Map.class);
            this.inner = inner;
        }

        @Override
        public ByteBuffer serialize(final Map value, final ProtocolVersion protocolVersion) {
            return value == null ? null : TypeCodec.userType(inner).serialize(inner.newValue().setInt(0, ((Integer) value.get("A")) + 1000), protocolVersion);
        }

        @Override
        public Map deserialize(final ByteBuffer bytes, final ProtocolVersion protocolVersion) {
            final UDTValue value = TypeCodec.userType(inner).deserialize(bytes, protocolVersion);
            return value == null ? null : new LinkedHashMap<>(Map.of("A", value.getInt(0)));
        }

        @Override
        public Map parse(final String value) {
            return null;
        }

        @Override
        public String format(final Map value) {
            return String.valueOf(value);
        }
    }

    public record TimedFields(LocalTime start, List<LocalTime> times, Map<String, LocalTime> timesByName, Long raw) {
    }

    public record NamedAddress(ImmutableBiMap<String, Object> address) {
    }

    public record SwappedAddress(@Column("zip") int street, @Column("street") String zip) {
    }

    public record TypedAddress<T>(T street, int zip) {
    }

    public record AddressViews(TypedAddress<Number> amount, TypedAddress<ByteBuffer> encoded, TypedAddress<String> label) {
    }

    public record NestedAddresses(Set<TypedAddress<List<List<Number>>>> addresses) {
    }

    public record AddressMembers(Set<TypedAddress<Number>> beans, Set<TypedAddress<java.util.Optional<Number>>> wrapped, Set<Map<String, Number>> maps,
            Set<TypedAddress<List<Number>>> amounts, List<TypedAddress<Number>> ordinary) {
    }

    public record AddressIndexes(Map<TypedAddress<Number>, TypedAddress<Number>> indexes) {
    }

    public record AddressMember(Set<TypedAddress<Number>> single) {
    }

    public record JsonBinary(Map<Number, ByteBuffer> data) {
    }

    public static class Counted {
        private String name;
        @Column("order_count")
        private Integer orderCount;

        public Counted() {
        }

        Counted(final String name, final Integer orderCount) {
            this.name = name;
            this.orderCount = orderCount;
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

    public static class NameEntity {
        private String firstName;
        private String lastName;

        public String getFirstName() {
            return firstName;
        }

        public void setFirstName(final String firstName) {
            this.firstName = firstName;
        }

        public String getLastName() {
            return lastName;
        }

        public void setLastName(final String lastName) {
            this.lastName = lastName;
        }
    }

    public static class PosEntity {
        private String a;
        private String b;

        public String getA() {
            return a;
        }

        public void setA(final String a) {
            this.a = a;
        }

        public String getB() {
            return b;
        }

        public void setB(final String b) {
            this.b = b;
        }
    }

    public static class StreetCity {
        private String street;
        private String city;

        public String getStreet() {
            return street;
        }

        public void setStreet(final String street) {
            this.street = street;
        }

        public String getCity() {
            return city;
        }

        public void setCity(final String city) {
            this.city = city;
        }
    }

    public static class BlobEntity {
        private byte[] data;

        public byte[] getData() {
            return data;
        }

        public void setData(final byte[] data) {
            this.data = data;
        }
    }

    public static class Text {
        private String v;

        public Text() {
        }

        public Text(final String v) {
            this.v = v;
        }

        public String getV() {
            return v;
        }

        public void setV(final String v) {
            this.v = v;
        }
    }

    public static class BuilderField {
        private StringBuilder v;

        public StringBuilder getV() {
            return v;
        }

        public void setV(final StringBuilder v) {
            this.v = v;
        }
    }

    public static class HostBean {
        private String name;
        private InetAddress ip;
        private Optional<InetAddress> alt;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public InetAddress getIp() {
            return ip;
        }

        public void setIp(final InetAddress ip) {
            this.ip = ip;
        }

        public Optional<InetAddress> getAlt() {
            return alt;
        }

        public void setAlt(final Optional<InetAddress> alt) {
            this.alt = alt;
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

    public static class MapBean {
        private Map<String, Object> c;
        private int id;

        public Map<String, Object> getC() {
            return c;
        }

        public void setC(final Map<String, Object> c) {
            this.c = c;
        }

        public int getId() {
            return id;
        }

        public void setId(final int id) {
            this.id = id;
        }
    }

    public static final class TimedValue {
        private LocalTime time;

        public LocalTime getTime() {
            return time;
        }

        public void setTime(final LocalTime time) {
            this.time = time;
        }
    }

    public static final class TimestampTimedValue {
        private java.sql.Timestamp time;

        public java.sql.Timestamp getTime() {
            return time;
        }

        public void setTime(final java.sql.Timestamp value) {
            time = value;
        }
    }

    public static final class CalendarTimedValue {
        private Calendar time;

        public Calendar getTime() {
            return time;
        }

        public void setTime(final Calendar value) {
            time = value;
        }
    }

    public static final class InstantTimedValue {
        private Instant time;

        public Instant getTime() {
            return time;
        }

        public void setTime(final Instant value) {
            time = value;
        }
    }

    public static final class LocalDateTimeTimedValue {
        private LocalDateTime time;

        public LocalDateTime getTime() {
            return time;
        }

        public void setTime(final LocalDateTime value) {
            time = value;
        }
    }

    public static final class LegacyTimedValue {
        private Date time;

        public Date getTime() {
            return time;
        }

        public void setTime(final Date value) {
            time = value;
        }
    }

    public static final class ZonedDateTimedValue {
        private ZonedDateTime time;

        public ZonedDateTime getTime() {
            return time;
        }

        public void setTime(final ZonedDateTime value) {
            time = value;
        }
    }

    public static class UdtParts {
        private LocalDateTime local;
        private Instant instant;
        private ZonedDateTime zoned;
        private OffsetDateTime offset;
        private String host;
        private OffsetTime clock;

        public LocalDateTime getLocal() {
            return local;
        }

        public void setLocal(final LocalDateTime local) {
            this.local = local;
        }

        public Instant getInstant() {
            return instant;
        }

        public void setInstant(final Instant instant) {
            this.instant = instant;
        }

        public ZonedDateTime getZoned() {
            return zoned;
        }

        public void setZoned(final ZonedDateTime zoned) {
            this.zoned = zoned;
        }

        public OffsetDateTime getOffset() {
            return offset;
        }

        public void setOffset(final OffsetDateTime offset) {
            this.offset = offset;
        }

        public String getHost() {
            return host;
        }

        public void setHost(final String host) {
            this.host = host;
        }

        public OffsetTime getClock() {
            return clock;
        }

        public void setClock(final OffsetTime clock) {
            this.clock = clock;
        }
    }

    public static class CalBean {
        private long timeInMillis;
        private boolean lenient;

        public long getTimeInMillis() {
            return timeInMillis;
        }

        public void setTimeInMillis(final long timeInMillis) {
            this.timeInMillis = timeInMillis;
        }

        public boolean isLenient() {
            return lenient;
        }

        public void setLenient(final boolean lenient) {
            this.lenient = lenient;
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
            return obj instanceof final UdtAddr other && Objects.equals(a, other.a) && Objects.equals(b, other.b);
        }

        @Override
        public int hashCode() {
            return Objects.hash(a, b);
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
            return obj instanceof final UdtOuter other && Objects.equals(a, other.a) && Objects.equals(nested, other.nested) && Objects.equals(b, other.b);
        }

        @Override
        public int hashCode() {
            return Objects.hash(a, nested, b);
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

    public static class SingleFieldArrayBean {
        private List<String> tags;
        private LocalTime[] times;
        private LocalDateTime[] stamps;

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

        public LocalDateTime[] getStamps() {
            return stamps;
        }

        public void setStamps(final LocalDateTime[] stamps) {
            this.stamps = stamps;
        }
    }

    public static class UdtTextTargets {
        private String s;
        private Optional<String> os;
        private StringBuilder sb;
        private CharSequence cs;
        private Holder<String> hs;
        private List<String> ls;
        private Map<String, String> ms;
        private Map<String, Optional<String>> mo;
        private Map<String, Holder<String>> mh;
        private Map<String, List<String>> ml;
        private Map<String, String[]> ma;
        private Map<String, Object> mobj;
        private Map<ByteBuffer, String> mbb;

        public String getS() {
            return s;
        }

        public void setS(final String s) {
            this.s = s;
        }

        public Optional<String> getOs() {
            return os;
        }

        public void setOs(final Optional<String> os) {
            this.os = os;
        }

        public StringBuilder getSb() {
            return sb;
        }

        public void setSb(final StringBuilder sb) {
            this.sb = sb;
        }

        public CharSequence getCs() {
            return cs;
        }

        public void setCs(final CharSequence cs) {
            this.cs = cs;
        }

        public Holder<String> getHs() {
            return hs;
        }

        public void setHs(final Holder<String> hs) {
            this.hs = hs;
        }

        public List<String> getLs() {
            return ls;
        }

        public void setLs(final List<String> ls) {
            this.ls = ls;
        }

        public Map<String, String> getMs() {
            return ms;
        }

        public void setMs(final Map<String, String> ms) {
            this.ms = ms;
        }

        public Map<String, Optional<String>> getMo() {
            return mo;
        }

        public void setMo(final Map<String, Optional<String>> mo) {
            this.mo = mo;
        }

        public Map<String, Holder<String>> getMh() {
            return mh;
        }

        public void setMh(final Map<String, Holder<String>> mh) {
            this.mh = mh;
        }

        public Map<String, List<String>> getMl() {
            return ml;
        }

        public void setMl(final Map<String, List<String>> ml) {
            this.ml = ml;
        }

        public Map<String, String[]> getMa() {
            return ma;
        }

        public void setMa(final Map<String, String[]> ma) {
            this.ma = ma;
        }

        public Map<String, Object> getMobj() {
            return mobj;
        }

        public void setMobj(final Map<String, Object> mobj) {
            this.mobj = mobj;
        }

        public Map<ByteBuffer, String> getMbb() {
            return mbb;
        }

        public void setMbb(final Map<ByteBuffer, String> mbb) {
            this.mbb = mbb;
        }
    }

    public static class Rec {
        private String street;
        private int zip;
        private String b;
        private LocalDateTime ts;
        private LocalTime tm;
        private List<String> lb;
        private Map<String, String> mts;

        public String getStreet() {
            return street;
        }

        public void setStreet(final String street) {
            this.street = street;
        }

        public int getZip() {
            return zip;
        }

        public void setZip(final int zip) {
            this.zip = zip;
        }

        public String getB() {
            return b;
        }

        public void setB(final String b) {
            this.b = b;
        }

        public LocalDateTime getTs() {
            return ts;
        }

        public void setTs(final LocalDateTime ts) {
            this.ts = ts;
        }

        public LocalTime getTm() {
            return tm;
        }

        public void setTm(final LocalTime tm) {
            this.tm = tm;
        }

        public List<String> getLb() {
            return lb;
        }

        public void setLb(final List<String> lb) {
            this.lb = lb;
        }

        public Map<String, String> getMts() {
            return mts;
        }

        public void setMts(final Map<String, String> mts) {
            this.mts = mts;
        }
    }

    public static class ScheduleFieldsBean {
        private Map<String, Map<String, String>> fields;

        public Map<String, Map<String, String>> getFields() {
            return fields;
        }

        public void setFields(final Map<String, Map<String, String>> fields) {
            this.fields = fields;
        }
    }

    @SuppressWarnings("rawtypes")
    public static class UdtEdgeTargetsBean {
        private Set<Map<String, Object>> setOfMaps;
        private Map rawMap;
        private CharSequence cs;
        private Map<String, String> strMap;
        private Map<String, Object> objMap;
        private Map<String, Map<String, String>> mapOfMaps;
        private Map<String, List<String>> mapOfLists;

        public Set<Map<String, Object>> getSetOfMaps() {
            return setOfMaps;
        }

        public void setSetOfMaps(final Set<Map<String, Object>> setOfMaps) {
            this.setOfMaps = setOfMaps;
        }

        public Map getRawMap() {
            return rawMap;
        }

        public void setRawMap(final Map rawMap) {
            this.rawMap = rawMap;
        }

        public CharSequence getCs() {
            return cs;
        }

        public void setCs(final CharSequence cs) {
            this.cs = cs;
        }

        public Map<String, String> getStrMap() {
            return strMap;
        }

        public void setStrMap(final Map<String, String> strMap) {
            this.strMap = strMap;
        }

        public Map<String, Object> getObjMap() {
            return objMap;
        }

        public void setObjMap(final Map<String, Object> objMap) {
            this.objMap = objMap;
        }

        public Map<String, Map<String, String>> getMapOfMaps() {
            return mapOfMaps;
        }

        public void setMapOfMaps(final Map<String, Map<String, String>> mapOfMaps) {
            this.mapOfMaps = mapOfMaps;
        }

        public Map<String, List<String>> getMapOfLists() {
            return mapOfLists;
        }

        public void setMapOfLists(final Map<String, List<String>> mapOfLists) {
            this.mapOfLists = mapOfLists;
        }
    }

    public static class PartialStreetBean {
        private String street;

        public String getStreet() {
            return street;
        }

        public void setStreet(final String street) {
            this.street = street;
        }
    }
}
