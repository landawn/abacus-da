/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra.v3;

import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.POSITIONAL;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.REGISTRY;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.SINGLE_POSITIONAL;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.definitions;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.immediateFuture;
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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.Serializable;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.math.BigInteger;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.sql.Time;
import java.sql.Timestamp;
import java.text.SimpleDateFormat;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collection;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.ListIterator;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import com.datastax.driver.core.CodecRegistry;
import com.datastax.driver.core.ColumnDefinitions;
import com.datastax.driver.core.DataType;
import com.datastax.driver.core.Duration;
import com.datastax.driver.core.LocalDate;
import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.ResultSetFuture;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Statement;
import com.datastax.driver.core.TypeCodec;
import com.datastax.driver.core.UDTValue;
import com.datastax.driver.core.UserType;
import com.datastax.driver.core.exceptions.CodecNotFoundException;
import com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.Fixture;
import com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.MappedCodec;
import com.landawn.abacus.da.cassandra.v3.CassandraExecutor.UDTCodec;
import com.landawn.abacus.exception.DuplicateResultException;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Fraction;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.u.Nullable;
import com.landawn.abacus.util.u.Optional;
import com.landawn.abacus.util.u.OptionalBoolean;
import com.landawn.abacus.util.u.OptionalInt;
import com.landawn.abacus.util.u.OptionalLong;

/**
 * Unit tests for driver 3 scalar null mapping, strict boolean reads, temporal/inet/blob/byte[]
 * scalar conversions, and {@code readFirstColumn}/{@code decodeValue}.
 */
@SuppressWarnings("deprecation")
class CassandraScalarMappingTest {

    private static final String QUERY = "SELECT value FROM nullable_values";
    private static final String EVENTS_QUERY = "SELECT v FROM events";
    private static final byte[] BYTES = { 1, 2, 3 };
    private static final String BASE64 = "AQID";
    private static final LocalDate DATE = LocalDate.fromYearMonthDay(2023, 11, 14);
    private static final java.time.LocalDate DAY = java.time.LocalDate.of(2023, 11, 14);
    private static final Date TIMESTAMP = new Date(1_700_000_000_123L);
    private static final LocalDate FIRST = LocalDate.fromYearMonthDay(1, 1, 1);
    private static final LocalDate EARLY = LocalDate.fromYearMonthDay(999, 3, 1);
    private static final LocalDate LATE = LocalDate.fromYearMonthDay(10000, 1, 1);

    // ---- Scalar null mapping, primitive defaults & Optional-like targets ----

    @ParameterizedTest(name = "{0} and {1}")
    @MethodSource("scalarTypes")
    void listsAndStreamsDistinguishPrimitiveDefaultsFromWrapperNulls(final Class<?> primitiveType, final Class<?> boxedType, final Object value,
            final Object defaultValue) throws Exception {
        final List<Object> values = Arrays.asList(null, value, null, defaultValue, null);
        final Object[] textValues = values.stream().map(element -> element == null ? null : element.toString()).toArray();

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            for (final Class<?> target : List.of(primitiveType, boxedType)) {
                final List<Object> expected = target.isPrimitive() ? List.of(defaultValue, value, defaultValue, defaultValue, defaultValue) : values;
                assertEquals(target.isPrimitive() ? List.of(defaultValue, defaultValue) : Arrays.asList(null, null),
                        CassandraExecutor.toList(result(null, null), target));

                for (final Object[] input : List.of(values.toArray(), textValues)) {
                    assertEquals(expected, CassandraExecutor.toList(result(input), target));
                    stubQuery(fixture, input);

                    try (var stream = fixture.executor.stream(target, QUERY)) {
                        assertEquals(expected, stream.toList());
                    }
                    try (var stream = fixture.executor.async().stream(target, QUERY).get(5, TimeUnit.SECONDS)) {
                        assertEquals(expected, stream.toList());
                    }
                }
            }
        }
    }

    @ParameterizedTest(name = "{0} and {1}")
    @MethodSource("scalarTypes")
    void singleValueQueriesDistinguishPrimitiveDefaultsFromWrapperNulls(final Class<?> primitiveType, final Class<?> boxedType, final Object value,
            final Object defaultValue) throws Exception {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            stubQuery(fixture, (Object) null);

            assertEquals(defaultValue, fixture.executor.queryForSingleValue(primitiveType, QUERY).get());
            assertEquals(defaultValue, fixture.executor.queryForSingleNonNull(primitiveType, QUERY).get());
            assertEquals(defaultValue, fixture.executor.async().queryForSingleValue(primitiveType, QUERY).get(5, TimeUnit.SECONDS).get());
            assertEquals(defaultValue, fixture.executor.async().queryForSingleNonNull(primitiveType, QUERY).get(5, TimeUnit.SECONDS).get());

            final var nullable = fixture.executor.queryForSingleValue(boxedType, QUERY);
            assertTrue(nullable.isPresent());
            assertNull(nullable.get());
            assertThrows(NullPointerException.class, () -> fixture.executor.queryForSingleNonNull(boxedType, QUERY));

            final var asyncNullable = fixture.executor.async().queryForSingleValue(boxedType, QUERY).get(5, TimeUnit.SECONDS);
            assertTrue(asyncNullable.isPresent());
            assertNull(asyncNullable.get());
            final ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> fixture.executor.async().queryForSingleNonNull(boxedType, QUERY).get(5, TimeUnit.SECONDS));
            assertInstanceOf(NullPointerException.class, failure.getCause());
        }
    }

    @ParameterizedTest(name = "{0} and {1}")
    @MethodSource("scalarTypes")
    void conditionQueriesDistinguishPrimitiveDefaultsFromWrapperNulls(final Class<?> primitiveType, final Class<?> boxedType, final Object value,
            final Object defaultValue) throws Exception {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            stubQuery(fixture, (Object) null);

            assertEquals(defaultValue, fixture.executor.queryForSingleValue(ScalarValue.class, primitiveType, "value", null).get());
            assertEquals(defaultValue, fixture.executor.queryForSingleNonNull(ScalarValue.class, primitiveType, "value", null).get());
            assertEquals(defaultValue,
                    fixture.executor.async().queryForSingleValue(ScalarValue.class, primitiveType, "value", null).get(5, TimeUnit.SECONDS).get());
            assertEquals(defaultValue,
                    fixture.executor.async().queryForSingleNonNull(ScalarValue.class, primitiveType, "value", null).get(5, TimeUnit.SECONDS).get());

            final var nullable = fixture.executor.queryForSingleValue(ScalarValue.class, boxedType, "value", null);
            assertTrue(nullable.isPresent());
            assertNull(nullable.get());
            assertThrows(NullPointerException.class, () -> fixture.executor.queryForSingleNonNull(ScalarValue.class, boxedType, "value", null));

            final var asyncNullable = fixture.executor.async().queryForSingleValue(ScalarValue.class, boxedType, "value", null).get(5, TimeUnit.SECONDS);
            assertTrue(asyncNullable.isPresent());
            assertNull(asyncNullable.get());
            final ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> fixture.executor.async().queryForSingleNonNull(ScalarValue.class, boxedType, "value", null).get(5, TimeUnit.SECONDS));
            assertInstanceOf(NullPointerException.class, failure.getCause());
        }
    }

    @ParameterizedTest(name = "{0} and {1}")
    @MethodSource("scalarTypes")
    void nonNullValuesIncludingPrimitiveDefaultsRemainPresent(final Class<?> primitiveType, final Class<?> boxedType, final Object value,
            final Object defaultValue) throws Exception {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            for (final Object expected : List.of(value, defaultValue)) {
                stubQuery(fixture, expected);

                for (final Class<?> target : List.of(primitiveType, boxedType)) {
                    assertEquals(expected, fixture.executor.queryForSingleValue(target, QUERY).get());
                    assertEquals(expected, fixture.executor.queryForSingleNonNull(target, QUERY).get());
                    assertEquals(expected, fixture.executor.async().queryForSingleValue(target, QUERY).get(5, TimeUnit.SECONDS).get());
                    assertEquals(expected, fixture.executor.async().queryForSingleNonNull(target, QUERY).get(5, TimeUnit.SECONDS).get());
                    assertEquals(expected, fixture.executor.queryForSingleValue(ScalarValue.class, target, "value", null).get());
                    assertEquals(expected, fixture.executor.queryForSingleNonNull(ScalarValue.class, target, "value", null).get());
                    assertEquals(expected,
                            fixture.executor.async().queryForSingleValue(ScalarValue.class, target, "value", null).get(5, TimeUnit.SECONDS).get());
                    assertEquals(expected,
                            fixture.executor.async().queryForSingleNonNull(ScalarValue.class, target, "value", null).get(5, TimeUnit.SECONDS).get());
                }
            }
        }
    }

    @ParameterizedTest(name = "{0} and {1}")
    @MethodSource("scalarTypes")
    void noRowsRemainDistinctFromNullColumnsAndPrimitiveDefaults(final Class<?> primitiveType, final Class<?> boxedType, final Object value,
            final Object defaultValue) throws Exception {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            stubQuery(fixture);

            for (final Class<?> target : List.of(primitiveType, boxedType)) {
                assertTrue(CassandraExecutor.toList(result(), target).isEmpty());
                assertTrue(fixture.executor.queryForSingleValue(target, QUERY).isEmpty());
                assertTrue(fixture.executor.queryForSingleNonNull(target, QUERY).isEmpty());
                assertTrue(fixture.executor.async().queryForSingleValue(target, QUERY).get(5, TimeUnit.SECONDS).isEmpty());
                assertTrue(fixture.executor.async().queryForSingleNonNull(target, QUERY).get(5, TimeUnit.SECONDS).isEmpty());
                assertTrue(fixture.executor.queryForSingleValue(ScalarValue.class, target, "value", null).isEmpty());
                assertTrue(fixture.executor.queryForSingleNonNull(ScalarValue.class, target, "value", null).isEmpty());
                assertTrue(fixture.executor.async().queryForSingleValue(ScalarValue.class, target, "value", null).get(5, TimeUnit.SECONDS).isEmpty());
                assertTrue(fixture.executor.async().queryForSingleNonNull(ScalarValue.class, target, "value", null).get(5, TimeUnit.SECONDS).isEmpty());

                try (var stream = fixture.executor.stream(target, QUERY)) {
                    assertTrue(stream.toList().isEmpty());
                }
                try (var stream = fixture.executor.async().stream(target, QUERY).get(5, TimeUnit.SECONDS)) {
                    assertTrue(stream.toList().isEmpty());
                }
            }
        }
    }

    @ParameterizedTest(name = "{0} and {1}")
    @MethodSource("scalarTypes")
    void findFirstDistinguishesPrimitiveDefaultsFromWrapperNulls(final Class<?> primitiveType, final Class<?> boxedType, final Object value,
            final Object defaultValue) throws Exception {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            stubQuery(fixture, (Object) null);

            assertAll(() -> assertEquals(defaultValue, fixture.executor.findFirst(primitiveType, QUERY).get()),
                    () -> assertEquals(defaultValue, fixture.executor.async().findFirst(primitiveType, QUERY).get(5, TimeUnit.SECONDS).get()),
                    () -> assertThrows(NullPointerException.class, () -> fixture.executor.findFirst(boxedType, QUERY)),
                    () -> assertInstanceOf(NullPointerException.class,
                            assertThrows(ExecutionException.class, () -> fixture.executor.async().findFirst(boxedType, QUERY).get(5, TimeUnit.SECONDS))
                                    .getCause()));

            stubQuery(fixture, value);

            assertAll(() -> assertEquals(value, fixture.executor.findFirst(primitiveType, QUERY).get()),
                    () -> assertEquals(value, fixture.executor.findFirst(boxedType, QUERY).get()));
        }
    }

    @ParameterizedTest(name = "{0} and {1}")
    @MethodSource("scalarTypes")
    void fetchOnlyOneAndAsyncGetReachTheSameNullDefaults(final Class<?> primitiveType, final Class<?> boxedType, final Object value,
            final Object defaultValue) {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            assertAll(() -> assertEquals(defaultValue, fixture.executor.fetchOnlyOne(primitiveType, singleRow((Object) null))),
                    () -> assertNull(fixture.executor.fetchOnlyOne(boxedType, singleRow((Object) null))),
                    () -> assertNull(fixture.executor.fetchOnlyOne(primitiveType, singleRow())),
                    () -> assertEquals(value, fixture.executor.fetchOnlyOne(primitiveType, singleRow(value))),
                    () -> assertEquals(value, fixture.executor.fetchOnlyOne(boxedType, singleRow(value))),
                    () -> assertThrows(DuplicateResultException.class, () -> fixture.executor.fetchOnlyOne(boxedType, singleRow(value, value))));
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("optionalLikeTypes")
    void optionalLikeTargetsReadNullAsEmptyOnEveryEntryPoint(final Class<?> optionalType, final Object empty) throws Exception {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            stubQuery(fixture, null, null);

            assertAll(() -> assertEquals(empty, fixture.executor.findFirst(optionalType, QUERY).get()),
                    () -> assertEquals(empty, fixture.executor.async().findFirst(optionalType, QUERY).get(5, TimeUnit.SECONDS).get()),
                    () -> assertEquals(empty, fixture.executor.queryForSingleValue(optionalType, QUERY).get()),
                    () -> assertEquals(empty, fixture.executor.queryForSingleNonNull(optionalType, QUERY).get()),
                    () -> assertEquals(List.of(empty, empty), fixture.executor.list(optionalType, QUERY)),
                    () -> assertEquals(List.of(empty, empty), fixture.executor.async().list(optionalType, QUERY).get(5, TimeUnit.SECONDS)),
                    () -> assertEquals(List.of(empty, empty), CassandraExecutor.toList(result(null, null), optionalType)),
                    () -> assertEquals(empty, fixture.executor.fetchOnlyOne(optionalType, singleRow((Object) null))), () -> {
                        try (var stream = fixture.executor.stream(optionalType, QUERY)) {
                            assertEquals(List.of(empty, empty), stream.toList());
                        }
                    }, () -> {
                        try (var stream = fixture.executor.async().stream(optionalType, QUERY).get(5, TimeUnit.SECONDS)) {
                            assertEquals(List.of(empty, empty), stream.toList());
                        }
                    });
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("optionalLikeTypes")
    void optionalLikeDefaultsStillApplyAfterAnAssignableValue(final Class<?> optionalType, final Object empty) throws Exception {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            stubQuery(fixture, empty, null, empty, null);
            final List<Object> expected = List.of(empty, empty, empty, empty);

            assertEquals(expected, fixture.executor.list(optionalType, QUERY));
            assertEquals(expected, fixture.executor.async().list(optionalType, QUERY).get(5, TimeUnit.SECONDS));
            try (var stream = fixture.executor.stream(optionalType, QUERY)) {
                assertEquals(expected, stream.toList());
            }
            try (var stream = fixture.executor.async().stream(optionalType, QUERY).get(5, TimeUnit.SECONDS)) {
                assertEquals(expected, stream.toList());
            }
        }
    }

    @Test
    void beanPropertiesReadNullAsDefaultsOnEveryEntryPoint() throws Exception {
        final String[] names = { "intValue", "longValue", "booleanValue", "boxedValue", "optionalValue", "nullableValue", "optionalIntValue" };

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            stubResult(fixture, () -> nullRow(names));

            final List<NullDefaultsBean> read = new ArrayList<>();
            read.add(fixture.executor.findFirst(NullDefaultsBean.class, QUERY).get());
            read.add(fixture.executor.async().findFirst(NullDefaultsBean.class, QUERY).get(5, TimeUnit.SECONDS).get());
            read.add(fixture.executor.async().gett(NullDefaultsBean.class, List.of("intValue"), Filters.expr("id = 1")).get(5, TimeUnit.SECONDS));
            read.add(fixture.executor.async().get(NullDefaultsBean.class, List.of("intValue"), Filters.expr("id = 1")).get(5, TimeUnit.SECONDS).get());
            read.add(fixture.executor.list(NullDefaultsBean.class, QUERY).getFirst());
            read.add(fixture.executor.async().list(NullDefaultsBean.class, QUERY).get(5, TimeUnit.SECONDS).getFirst());
            read.add(fixture.executor.query(NullDefaultsBean.class, QUERY).getRow(0, NullDefaultsBean.class));
            read.add(fixture.executor.fetchOnlyOne(NullDefaultsBean.class, nullRow(names)));
            read.add(CassandraExecutor.toEntity(nullRow(names).one(), NullDefaultsBean.class));
            try (var stream = fixture.executor.stream(NullDefaultsBean.class, QUERY)) {
                read.add(stream.first().get());
            }
            try (var stream = fixture.executor.async().stream(NullDefaultsBean.class, QUERY).get(5, TimeUnit.SECONDS)) {
                read.add(stream.first().get());
            }

            assertEquals(11, read.size());

            for (final NullDefaultsBean bean : read) {
                assertAll(() -> assertEquals(0, bean.getIntValue()), () -> assertEquals(0L, bean.getLongValue()),
                        () -> assertEquals(false, bean.isBooleanValue()), () -> assertNull(bean.getBoxedValue()),
                        () -> assertEquals(Optional.empty(), bean.getOptionalValue()), () -> assertEquals(Nullable.empty(), bean.getNullableValue()),
                        () -> assertEquals(OptionalInt.empty(), bean.getOptionalIntValue()));
            }
        }
    }

    @Test
    void booleanReadsFollowTheStrictConversionRuleOnEverySyncEntryPoint() throws Exception {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            for (final Object[] accepted : new Object[][] { { -1, false }, { 0, false }, { 1, true }, { (short) 1, true }, { (byte) 1, true }, { " Y ", true },
                    { " true", true }, { "", false }, { "  ", false }, { Boolean.TRUE, true } }) {
                final Object value = accepted[0];
                final Boolean expected = (Boolean) accepted[1];
                stubQuery(fixture, value);

                assertAll(String.valueOf(value), () -> assertEquals(expected, fixture.executor.findFirst(Boolean.class, QUERY).get()),
                        () -> assertEquals(expected, fixture.executor.findFirst(boolean.class, QUERY).get()),
                        () -> assertEquals(expected, fixture.executor.queryForBoolean(QUERY).get()),
                        () -> assertEquals(expected, fixture.executor.queryForSingleValue(Boolean.class, QUERY).get()),
                        () -> assertEquals(List.of(expected), fixture.executor.list(boolean.class, QUERY)),
                        () -> assertEquals(List.of(expected), fixture.executor.list(Boolean.class, QUERY)),
                        () -> assertEquals(List.of(expected), CassandraExecutor.toList(result(value), boolean.class)),
                        () -> assertEquals(List.of(expected), CassandraExecutor.toList(result(value), Boolean.class)),
                        () -> assertEquals(expected, CassandraExecutor.toEntity(result(value).one(), BoxedFlag.class).getValue()),
                        () -> assertEquals(expected, CassandraExecutor.toEntity(result(value).one(), PrimitiveFlag.class).isValue()));
            }

            for (final Object rejected : new Object[] { 2, 1L, 1.0d, "yes" }) {
                stubQuery(fixture, rejected);

                assertAll(String.valueOf(rejected), () -> assertThrows(IllegalArgumentException.class, () -> fixture.executor.findFirst(Boolean.class, QUERY)),
                        () -> assertThrows(IllegalArgumentException.class, () -> fixture.executor.findFirst(boolean.class, QUERY)),
                        () -> assertThrows(IllegalArgumentException.class, () -> fixture.executor.queryForBoolean(QUERY)),
                        () -> assertThrows(IllegalArgumentException.class, () -> fixture.executor.queryForSingleValue(Boolean.class, QUERY)),
                        () -> assertThrows(IllegalArgumentException.class, () -> fixture.executor.list(boolean.class, QUERY)),
                        () -> assertThrows(IllegalArgumentException.class, () -> fixture.executor.list(Boolean.class, QUERY)),
                        () -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(result(rejected), boolean.class)),
                        () -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(result(rejected), Boolean.class)),
                        () -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(result(rejected).one(), BoxedFlag.class)),
                        () -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(result(rejected).one(), PrimitiveFlag.class)));
            }

            stubQuery(fixture, (Object) null);

            assertAll("NULL", () -> assertEquals(Boolean.FALSE, fixture.executor.findFirst(boolean.class, QUERY).get()),
                    () -> assertEquals(false, fixture.executor.queryForBoolean(QUERY).get()),
                    () -> assertTrue(fixture.executor.queryForSingleValue(Boolean.class, QUERY).isNull()),
                    () -> assertEquals(Arrays.asList((Object) null), fixture.executor.list(Boolean.class, QUERY)),
                    () -> assertEquals(List.of(false), fixture.executor.list(boolean.class, QUERY)),
                    () -> assertEquals(Arrays.asList((Object) null), CassandraExecutor.toList(result((Object) null), Boolean.class)),
                    () -> assertEquals(List.of(false), CassandraExecutor.toList(result((Object) null), boolean.class)),
                    () -> assertNull(CassandraExecutor.toEntity(result((Object) null).one(), BoxedFlag.class).getValue()),
                    () -> assertEquals(false, CassandraExecutor.toEntity(result((Object) null).one(), PrimitiveFlag.class).isValue()));
        }
    }

    // ---- readFirstColumn & decodeValue ----

    @Test
    void readFirstColumnHandlesNullColumnDefinitionsSafely() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            final Row mapRow = mock(Row.class);
            when(mapRow.getColumnDefinitions()).thenReturn(null);
            when(mapRow.getObject(0)).thenReturn(Map.of("k", "v"));
            assertEquals(1, fixture.executor.readFirstColumn(mapRow, String[].class).length);

            final Row listRow = mock(Row.class);
            when(listRow.getColumnDefinitions()).thenReturn(null);
            when(listRow.getObject(0)).thenReturn(List.of("a", "b"));
            assertEquals(N.convert(List.of("a", "b"), String.class), fixture.executor.readFirstColumn(listRow, String.class));

            final Row longRow = mock(Row.class);
            when(longRow.getColumnDefinitions()).thenReturn(null);
            when(longRow.getObject(0)).thenReturn(1_000L);
            assertEquals("1000", fixture.executor.readFirstColumn(longRow, String.class));
            assertEquals(N.convert(1_000L, LocalTime.class), fixture.executor.readFirstColumn(longRow, LocalTime.class));
        }
    }

    @Test
    void jsonContainerTextIntoAPrimitiveIsAConversionErrorNotClassCast() throws Exception {
        Method decode = null;
        for (final Method mm : CassandraExecutor.class.getDeclaredMethods()) {
            if (mm.getName().equals("decodeValue") && mm.getParameterCount() == 4) {
                decode = mm;
            }
        }
        decode.setAccessible(true);
        for (final Object[] c : new Object[][] { { "[1]", int.class }, { "[1]", long.class }, { "[1.5]", double.class }, { "[true]", boolean.class },
                { "{\"a\":1}", int.class }, { "[1]", Integer.class }, { "[\"a\"]", char.class }, { "[1]", byte.class }, { "[1]", String.class },
                { "[1,2]", int[].class } }) {
            try {
                final Object v = decode.invoke(null, c[0], c[1], null, 0);
                assertTrue(c[1] == String.class || c[1] == int[].class, c[0] + " -> " + c[1] + " = " + v);
            } catch (final InvocationTargetException e) {
                assertFalse(e.getCause() instanceof ClassCastException, String.valueOf(e.getCause()));
                assertTrue(c[1] != String.class && c[1] != int[].class, String.valueOf(e.getCause()));
            }
        }
    }

    // ---- Temporal & inet scalar conversions ----

    @Test
    void toEntityReadsATimeColumnIntoOffsetTimeZonedDateTimeAndOffsetDateTime() {
        final LocalTime timeOfDay = LocalTime.of(1, 2, 3);
        final long nanos = timeOfDay.toNanoOfDay();
        final LocalDateTime onEpoch = java.time.LocalDate.EPOCH.atTime(timeOfDay);
        final Row source = row(definitions(DataType.time(), "offsetTime", "zonedDateTime", "offsetDateTime"), nanos, nanos, nanos);

        final TimeBean entity = CassandraExecutor.toEntity(source, TimeBean.class);

        assertEquals(timeOfDay.atOffset(ZoneId.systemDefault().getRules().getOffset(onEpoch)), entity.getOffsetTime());
        assertEquals(onEpoch.atZone(ZoneId.systemDefault()), entity.getZonedDateTime());
        assertEquals(onEpoch.atZone(ZoneId.systemDefault()).toOffsetDateTime(), entity.getOffsetDateTime());
    }

    @Test
    void offsetTimeReadsADateAndATimestamp() {
        final long millis = 1_700_000_000_000L;
        final Date date = new Date(millis);
        final Timestamp timestamp = new Timestamp(millis + 5);

        final TimeBean fromDate = CassandraExecutor.toEntity(row(definitions(DataType.timestamp(), "offsetTime"), date), TimeBean.class);
        final TimeBean fromTimestamp = CassandraExecutor.toEntity(row(definitions(DataType.timestamp(), "offsetTime"), timestamp), TimeBean.class);

        assertEquals(OffsetTime.ofInstant(Instant.ofEpochMilli(date.getTime()), ZoneId.systemDefault()), fromDate.getOffsetTime());
        assertEquals(OffsetTime.ofInstant(timestamp.toInstant(), ZoneId.systemDefault()), fromTimestamp.getOffsetTime());
    }

    @Test
    void timeColumnRowMapperConvertsEveryRowNotOnlyTheFirst() throws Exception {
        final LocalTime first = LocalTime.of(1, 2, 3, 4_000_000);
        final LocalTime second = LocalTime.of(23, 59, 59, 999_999_999);
        final LocalTime third = LocalTime.NOON;
        final ResultSet resultSet = timeResultSet(null, first.toNanoOfDay(), second.toNanoOfDay(), third.toNanoOfDay());
        final List<LocalTime> expected = Arrays.asList(null, first, second, third);
        final SimpleDateFormat timeFormat = new SimpleDateFormat("HH:mm:ss.SSS");

        assertEquals(expected, CassandraExecutor.toList(resultSet, LocalTime.class));
        assertEquals(Arrays.asList(first, second, third),
                CassandraExecutor.toList(timeResultSet(first.toNanoOfDay(), second.toNanoOfDay(), third.toNanoOfDay()), LocalTime.class));
        assertEquals(Arrays.asList(null, "01:02:03.004", "23:59:59.999", "12:00:00.000"),
                CassandraExecutor.toList(resultSet, Time.class).stream().map(t -> t == null ? null : timeFormat.format(t)).toList());

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            when(fixture.session.execute(any(Statement.class))).thenReturn(resultSet);
            final ResultSetFuture future = immediateFuture(resultSet);
            when(fixture.session.executeAsync(any(Statement.class))).thenReturn(future);
            final String query = "SELECT t FROM times";

            assertEquals(expected, fixture.executor.list(LocalTime.class, query));
            assertEquals(expected, fixture.executor.stream(LocalTime.class, query).toList());
            assertEquals(expected, fixture.executor.async().list(LocalTime.class, query).get());
            assertEquals(expected, fixture.executor.async().stream(LocalTime.class, query).get().toList());
        }
    }

    @Test
    void timeColumnReadIntoLocalTimeTargetsUsesNanosOfDay() {
        final LocalTime time = LocalTime.of(10, 15, 30, 123_456_789);
        final long nanos = time.toNanoOfDay();
        final ColumnDefinitions cols = definitions(DataType.time(), "t");
        final Row row = row(cols, nanos);
        final ResultSet resultSet = resultSet(cols, row);
        when(resultSet.one()).thenReturn(row);
        when(resultSet.isExhausted()).thenReturn(true);

        assertEquals(time, CassandraExecutor.toEntity(row, TimeEntity.class).getT());
        assertEquals(time, CassandraExecutor.toList(resultSet, LocalTime.class).get(0));
        assertEquals(time, CassandraExecutor.toList(resultSet, LocalTime[].class).get(0)[0]);
        assertEquals(time, CassandraExecutor.extractData(resultSet, TimeEntity.class).getColumn("t").get(0));

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            assertEquals(time, fixture.executor.readFirstColumn(row, LocalTime.class));
            assertEquals(time, fixture.executor.fetchOnlyOne(LocalTime.class, resultSet));
            assertEquals(time, fixture.executor.fetchOnlyOne(LocalTime[].class, resultSet)[0]);

            when(fixture.session.execute(any(Statement.class))).thenReturn(resultSet);
            final String query = "SELECT t FROM times";
            assertEquals(time, fixture.executor.queryForSingleValue(LocalTime.class, query).get());
            assertEquals(time, fixture.executor.queryForSingleNonNull(LocalTime.class, query).get());
            assertEquals(time, fixture.executor.findFirst(LocalTime.class, query).get());

            final SimpleDateFormat timeFormat = new SimpleDateFormat("HH:mm:ss.SSS");
            assertEquals("10:15:30.123", timeFormat.format(CassandraExecutor.toEntity(row, SqlTimeEntity.class).getT()));
            assertEquals("10:15:30.123", timeFormat.format(CassandraExecutor.toList(resultSet, Time.class).get(0)));
            assertEquals("10:15:30.123", timeFormat.format(fixture.executor.readFirstColumn(row, Time.class)));
        }

        assertEquals(nanos, CassandraExecutor.toList(resultSet, Object[].class).get(0)[0]);
        when(cols.getType(0)).thenReturn(DataType.bigint());
        assertEquals(N.convert(nanos, LocalTime.class), CassandraExecutor.toList(resultSet, LocalTime.class).get(0));

        final UserType userType = userType(new CodecRegistry(), "timed", "id", DataType.cint(), "t", DataType.time());
        final UDTCodec<TimeEntity> codec = UDTCodec.create(userType, TimeEntity.class);
        final TimeEntity decoded = codec.deserialize(userType.newValue().setInt(0, 7).setTime(1, nanos));
        assertEquals(7, decoded.getId());
        assertEquals(time, decoded.getT());
    }

    @Test
    @SuppressWarnings("rawtypes")
    void timeColumnEdgeValuesUdtStreamAndAsyncReadPaths() throws Exception {
        final ColumnDefinitions cols = definitions(DataType.time(), "t");
        final SimpleDateFormat timeFormat = new SimpleDateFormat("HH:mm:ss.SSS");
        final String query = "SELECT t FROM times";

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            for (final LocalTime time : List.of(LocalTime.MIDNIGHT, LocalTime.MAX, LocalTime.NOON, LocalTime.of(10, 15, 30, 123_456_789))) {
                final long nanos = time.toNanoOfDay();
                final String sqlTimeText = String.format("%02d:%02d:%02d.%03d", time.getHour(), time.getMinute(), time.getSecond(), time.getNano() / 1_000_000);
                final Row row = row(cols, nanos);
                final ResultSet resultSet = resultSet(cols, row);
                when(resultSet.one()).thenReturn(row);
                when(resultSet.isExhausted()).thenReturn(true);
                final ResultSetFuture future = immediateFuture(resultSet);
                when(fixture.session.execute(any(Statement.class))).thenReturn(resultSet);
                when(fixture.session.executeAsync(any(Statement.class))).thenReturn(future);

                assertEquals(time, CassandraExecutor.toEntity(row, TimeEntity.class).getT());
                assertEquals(sqlTimeText, timeFormat.format(CassandraExecutor.toEntity(row, SqlTimeEntity.class).getT()));
                assertEquals(time, CassandraExecutor.toList(resultSet, LocalTime.class).get(0));
                assertEquals(sqlTimeText, timeFormat.format(CassandraExecutor.toList(resultSet, Time[].class).get(0)[0]));
                assertEquals(sqlTimeText, timeFormat.format(fixture.executor.fetchOnlyOne(Time.class, resultSet)));
                assertEquals(sqlTimeText, timeFormat.format((Date) CassandraExecutor.extractData(resultSet, SqlTimeEntity.class).getColumn("t").get(0)));
                assertEquals(Arrays.asList(time), fixture.executor.stream(LocalTime.class, query).toList());
                assertEquals(time, fixture.executor.async().queryForSingleValue(LocalTime.class, query).get().get());
                assertEquals(sqlTimeText, timeFormat.format(fixture.executor.async().queryForSingleNonNull(Time.class, query).get().get()));
                assertEquals(Arrays.asList(time), fixture.executor.async().list(LocalTime.class, query).get());
            }

            final UserType userType = userType(new CodecRegistry(), "edge_times", "a", DataType.bigint(), "b", DataType.time(), "c", DataType.time());
            final LocalTime time = LocalTime.of(10, 15, 30, 123_456_789);
            final long nanos = time.toNanoOfDay();
            final UDTValue udtValue = userType.newValue().setLong(0, nanos).setTime(1, nanos).setTime(2, nanos);
            final EdgeTimes decoded = UDTCodec.create(userType, EdgeTimes.class).deserialize(udtValue);
            assertEquals(N.convert(nanos, LocalTime.class), decoded.getA());
            assertEquals(time, decoded.getB());
            assertEquals("10:15:30.123", timeFormat.format(decoded.getC()));
            assertEquals(Map.of("a", nanos, "b", time, "c", time), UDTCodec.create(userType, Map.class).deserialize(udtValue));

            final ColumnDefinitions untyped = mock(ColumnDefinitions.class);
            when(untyped.size()).thenReturn(1);
            when(untyped.getName(0)).thenReturn("t");
            final Row rawRow = row(untyped, nanos);
            final ResultSet rawResultSet = resultSet(untyped, rawRow);
            assertEquals(nanos, CassandraExecutor.toList(rawResultSet, Long.class).get(0));
            assertEquals(nanos, fixture.executor.readFirstColumn(rawRow, long.class));
            assertEquals(BigInteger.valueOf(nanos), fixture.executor.readFirstColumn(rawRow, BigInteger.class));
            verify(untyped, never()).getType(anyInt());

            for (final DataType type : new DataType[] { DataType.time(), DataType.bigint() }) {
                final ColumnDefinitions typed = definitions(type, "t");
                final Row typedRow = row(typed, nanos);
                final ResultSet typedResultSet = resultSet(typed, typedRow);
                final String expected = type.equals(DataType.time()) ? "10:15:30.123456789" : String.valueOf(nanos);

                assertEquals(expected, CassandraExecutor.toList(typedResultSet, String.class).get(0), type.toString());
                assertEquals(expected, fixture.executor.readFirstColumn(typedRow, StringBuilder.class).toString(), type.toString());
                assertEquals(expected, fixture.executor.readFirstColumn(typedRow, CharSequence.class), type.toString());
            }

            final ColumnDefinitions textDefinitions = mock(ColumnDefinitions.class);
            when(textDefinitions.size()).thenReturn(1);
            when(textDefinitions.getName(0)).thenReturn("t");
            final Row textRow = row(textDefinitions, "abc");
            assertEquals("abc", fixture.executor.readFirstColumn(textRow, String.class));
            assertEquals("abc", fixture.executor.readFirstColumn(textRow, StringBuilder.class).toString());
            verify(textDefinitions, never()).getType(anyInt());
        }
    }

    @Test
    void inetColumnsReadIntoStringTargetsAsTheAddressText() throws UnknownHostException {
        final InetAddress v4 = InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 });
        final InetAddress v6 = InetAddress.getByAddress(new byte[] { 0x20, 0x01, 0x0d, (byte) 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1 });
        assertEquals("/127.0.0.1", v4.toString());

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            when(fixture.session.execute(any(Statement.class))).thenAnswer(invocation -> rows(DataType.inet(), v4, v6));
            when(fixture.session.executeAsync(any(Statement.class))).thenAnswer(invocation -> immediateFuture(rows(DataType.inet(), v4, v6)));

            assertAll(() -> assertEquals("127.0.0.1", fixture.executor.findFirst(String.class, EVENTS_QUERY).get()),
                    () -> assertEquals("127.0.0.1", fixture.executor.queryForSingleValue(String.class, EVENTS_QUERY).get()),
                    () -> assertEquals("127.0.0.1", fixture.executor.queryForString(EVENTS_QUERY).get()),
                    () -> assertEquals(List.of("127.0.0.1", v6.getHostAddress()), fixture.executor.list(String.class, EVENTS_QUERY)),
                    () -> assertEquals("127.0.0.1", fixture.executor.findFirst(String[].class, EVENTS_QUERY).get()[0]),
                    () -> assertEquals("127.0.0.1", fixture.executor.async().findFirst(String.class, EVENTS_QUERY).get().get()),
                    () -> assertEquals(List.of("127.0.0.1"), CassandraExecutor.toList(rows(DataType.inet(), v4), String.class)),
                    () -> assertEquals("127.0.0.1", CassandraExecutor.toEntity(rows(DataType.inet(), v4).one(), Host.class).getV()),
                    () -> assertEquals(List.of("127.0.0.1", v6.getHostAddress()),
                            CassandraExecutor.extractData(rows(DataType.inet(), v4, v6), Host.class).getColumn("v")),
                    () -> assertSame(v4, fixture.executor.findFirst(InetAddress.class, EVENTS_QUERY).get()));
        }
    }

    @Test
    void dateColumnsReadIntoJavaTimeDateTimeTargetsAsTheStartOfThatDay() {
        final ZonedDateTime startOfDay = DAY.atStartOfDay(ZoneId.systemDefault());

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            when(fixture.session.execute(any(Statement.class))).thenAnswer(invocation -> rows(DataType.date(), DATE, DATE));
            when(fixture.session.executeAsync(any(Statement.class))).thenAnswer(invocation -> immediateFuture(rows(DataType.date(), DATE, DATE)));

            assertAll(() -> assertEquals(DAY.atStartOfDay(), fixture.executor.findFirst(LocalDateTime.class, EVENTS_QUERY).get()),
                    () -> assertEquals(startOfDay.toInstant(), fixture.executor.findFirst(Instant.class, EVENTS_QUERY).get()),
                    () -> assertEquals(startOfDay, fixture.executor.queryForSingleValue(ZonedDateTime.class, EVENTS_QUERY).get()),
                    () -> assertEquals(startOfDay.toOffsetDateTime(), fixture.executor.queryForSingleNonNull(OffsetDateTime.class, EVENTS_QUERY).get()),
                    () -> assertEquals(List.of(DAY.atStartOfDay(), DAY.atStartOfDay()), fixture.executor.list(LocalDateTime.class, EVENTS_QUERY)),
                    () -> assertEquals(startOfDay.toInstant(), fixture.executor.findFirst(Instant[].class, EVENTS_QUERY).get()[0]),
                    () -> assertEquals(startOfDay.toInstant(), fixture.executor.async().queryForSingleValue(Instant.class, EVENTS_QUERY).get().get()),
                    () -> assertEquals(List.of(startOfDay.toInstant(), startOfDay.toInstant()),
                            CassandraExecutor.toList(rows(DataType.date(), DATE, DATE), Instant.class)),
                    () -> assertEquals(startOfDay.toInstant(), fixture.executor.findFirst(Date.class, EVENTS_QUERY).get().toInstant()),
                    () -> assertEquals(DAY, fixture.executor.findFirst(java.time.LocalDate.class, EVENTS_QUERY).get()), () -> {
                        final DateParts bean = CassandraExecutor.toEntity(dateParts(DATE).one(), DateParts.class);
                        assertEquals(DAY.atStartOfDay(), bean.getLocal());
                        assertEquals(startOfDay.toInstant(), bean.getInstant());
                        assertEquals(startOfDay, bean.getZoned());
                        assertEquals(startOfDay.toOffsetDateTime(), bean.getOffset());
                    },
                    () -> assertEquals(List.of(startOfDay.toInstant()), CassandraExecutor.extractData(dateParts(DATE), DateParts.class).getColumn("instant")),
                    () -> assertEquals(List.of(DAY.atStartOfDay()), CassandraExecutor.extractData(dateParts(DATE), DateParts.class).getColumn("local")),
                    () -> assertEquals(DAY.atStartOfDay(), CassandraExecutor.toList(dateParts(DATE), DateParts.class).get(0).getLocal()));
        }
    }

    @Test
    void dateBeforeTheGregorianCutoverUsesTheDriversProlepticDay() {
        final LocalDate early = LocalDate.fromYearMonthDay(1000, 3, 1);
        final java.time.LocalDate expected = java.time.LocalDate.of(1000, 3, 1);

        assertAll(() -> assertEquals(expected.toEpochDay(), early.getDaysSinceEpoch()),
                () -> assertEquals(expected.atStartOfDay(), CassandraExecutor.toList(rows(DataType.date(), early), LocalDateTime.class).get(0)));
    }

    @Test
    void timestampColumnsReadIntoOffsetTimeTargetsInTheDefaultZone() {
        final OffsetTime expected = OffsetTime.ofInstant(TIMESTAMP.toInstant(), ZoneId.systemDefault());

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            when(fixture.session.execute(any(Statement.class))).thenAnswer(invocation -> rows(DataType.timestamp(), TIMESTAMP, TIMESTAMP));

            assertAll(() -> assertEquals(expected, fixture.executor.findFirst(OffsetTime.class, EVENTS_QUERY).get()),
                    () -> assertEquals(expected, fixture.executor.queryForSingleValue(OffsetTime.class, EVENTS_QUERY).get()),
                    () -> assertEquals(List.of(expected, expected), fixture.executor.list(OffsetTime.class, EVENTS_QUERY)), () -> {
                        try (var stream = fixture.executor.stream(OffsetTime.class, EVENTS_QUERY)) {
                            assertEquals(List.of(expected, expected), stream.toList());
                        }
                    }, () -> assertEquals(expected, CassandraExecutor.toEntity(rows(DataType.timestamp(), TIMESTAMP).one(), Clock.class).getV()),
                    () -> assertEquals(List.of(expected), CassandraExecutor.extractData(rows(DataType.timestamp(), TIMESTAMP), Clock.class).getColumn("v")),
                    () -> assertEquals(expected.toLocalTime(), fixture.executor.findFirst(LocalTime.class, EVENTS_QUERY).get()));
        }
    }

    @Test
    void dateColumnsOutsideTheFourDigitYearsReadIntoDateTargets() {
        final java.time.LocalDate firstDay = java.time.LocalDate.of(1, 1, 1);
        final java.time.LocalDate earlyDay = java.time.LocalDate.of(999, 3, 1);
        final long firstMillis = firstDay.atStartOfDay(ZoneId.systemDefault()).toInstant().toEpochMilli();
        final long earlyMillis = earlyDay.atStartOfDay(ZoneId.systemDefault()).toInstant().toEpochMilli();

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            when(fixture.session.execute(any(Statement.class))).thenAnswer(invocation -> rows(DataType.date(), FIRST, EARLY, LATE));
            when(fixture.session.executeAsync(any(Statement.class))).thenAnswer(invocation -> immediateFuture(rows(DataType.date(), FIRST, EARLY, LATE)));

            assertAll(() -> assertEquals(firstDay, fixture.executor.findFirst(java.time.LocalDate.class, EVENTS_QUERY).get()),
                    () -> assertEquals(List.of(firstDay, earlyDay, java.time.LocalDate.of(10000, 1, 1)),
                            fixture.executor.list(java.time.LocalDate.class, EVENTS_QUERY)),
                    () -> assertEquals(firstDay, fixture.executor.queryForSingleValue(java.time.LocalDate.class, EVENTS_QUERY).get()),
                    () -> assertEquals(firstDay, fixture.executor.findFirst(java.time.LocalDate[].class, EVENTS_QUERY).get()[0]),
                    () -> assertEquals(firstDay, fixture.executor.async().findFirst(java.time.LocalDate.class, EVENTS_QUERY).get().get()),
                    () -> assertEquals(firstMillis, fixture.executor.findFirst(Date.class, EVENTS_QUERY).get().getTime()),
                    () -> assertEquals(firstMillis, fixture.executor.findFirst(Timestamp.class, EVENTS_QUERY).get().getTime()),
                    () -> assertEquals(firstMillis, fixture.executor.findFirst(java.sql.Date.class, EVENTS_QUERY).get().getTime()),
                    () -> assertEquals(firstMillis, fixture.executor.findFirst(Calendar.class, EVENTS_QUERY).get().getTimeInMillis()),
                    () -> assertEquals(List.of(earlyDay), CassandraExecutor.toList(rows(DataType.date(), EARLY), java.time.LocalDate.class)), () -> {
                        final DayParts bean = CassandraExecutor.toEntity(dayParts(EARLY).one(), DayParts.class);
                        assertEquals(earlyDay, bean.getDay());
                        assertEquals(earlyMillis, bean.getDate().getTime());
                    }, () -> assertEquals(List.of(earlyDay), CassandraExecutor.extractData(dayParts(EARLY), DayParts.class).getColumn("day")),
                    () -> assertEquals(earlyDay,
                            CassandraExecutor
                                    .toEntity(rows(new String[] { "nested.day" }, DataType.date(), new Object[][] { { EARLY } }).one(), DayHolder.class)
                                    .getNested()
                                    .getDay()),
                    () -> {
                        final UserType userType = userType(new CodecRegistry(), "day_parts", "day", DataType.date(), "date", DataType.date());
                        final UDTValue raw = userType.newValue().setDate("day", FIRST).setDate("date", FIRST);
                        final DayParts parts = UDTCodec.create(userType, DayParts.class)
                                .deserialize(TypeCodec.userType(userType).serialize(raw, ProtocolVersion.V4), ProtocolVersion.V4);
                        assertEquals(firstDay, parts.getDay());
                        assertEquals(firstMillis, parts.getDate().getTime());
                    });
        }
    }

    @Test
    void dateColumnConversionsKeepTheirOtherBehavior() {
        final long startOfDay = DAY.atStartOfDay(ZoneId.systemDefault()).toInstant().toEpochMilli();

        assertAll(() -> assertEquals(List.of(DAY), CassandraExecutor.toList(rows(DataType.date(), DATE), java.time.LocalDate.class)),
                () -> assertEquals(startOfDay, CassandraExecutor.toList(rows(DataType.date(), DATE), Date.class).get(0).getTime()),
                () -> assertEquals(startOfDay, CassandraExecutor.toList(rows(DataType.date(), DATE), Calendar.class).get(0).getTimeInMillis()),
                () -> assertEquals(List.of("2023-11-14", "1-01-01"), CassandraExecutor.toList(rows(DataType.date(), DATE, FIRST), String.class)),
                () -> assertSame(FIRST, CassandraExecutor.toList(rows(DataType.date(), FIRST), LocalDate.class).get(0)),
                () -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(rows(DataType.date(), LATE), Date.class)));
    }

    @Test
    void timeReadIntoTextIsItsTimeOfDayText() {
        final LocalTime time = LocalTime.of(1, 2, 3, 123_456_789);
        final long nanos = time.toNanoOfDay();
        final String text = "01:02:03.123456789";
        final Map<String, Object> values = readTexts(nanos, DataType.time(), "s", "os", "sb", "sbuf", "cs", "hs", "ls", "obj", "ser");

        assertEquals(text, values.get("s"));
        assertEquals(Optional.of(text), values.get("os"));
        assertInstanceOf(StringBuilder.class, values.get("sb"));
        assertEquals(text, values.get("sb").toString());
        assertInstanceOf(StringBuffer.class, values.get("sbuf"));
        assertEquals(text, values.get("sbuf").toString());
        assertEquals(text, values.get("cs"));
        assertEquals(text, ((Holder<?>) values.get("hs")).value());
        assertEquals(List.of(text), values.get("ls"));
        assertEquals(nanos, values.get("obj"));
        assertEquals(nanos, values.get("ser"));

        final ColumnDefinitions one = definitions(DataType.time(), "c");
        assertEquals(List.of(text), CassandraExecutor.toList(resultSet(one, row(one, nanos)), String.class));
        assertEquals(text, CassandraExecutor.toList(resultSet(one, row(one, nanos)), String[].class).get(0)[0]);
        assertEquals(nanos, CassandraExecutor.toList(resultSet(one, row(one, nanos)), Long.class).get(0));

        final List<Long> times = new ArrayList<>(List.of(LocalTime.of(1, 0).toNanoOfDay(), LocalTime.of(2, 0).toNanoOfDay()));
        final Map<String, Object> listValues = readTexts(times, DataType.list(DataType.time()), "s", "ls", "os");
        final String listText = N.convert(List.of(LocalTime.of(1, 0), LocalTime.of(2, 0)), String.class);
        assertEquals(listText, listValues.get("s"));
        assertEquals(Optional.of(listText), listValues.get("os"));
        assertEquals(List.of("01:00", "02:00"), listValues.get("ls"));

        final Map<String, Long> byName = new LinkedHashMap<>(Map.of("k", LocalTime.of(7, 8, 9).toNanoOfDay()));
        final Map<String, Object> mapValues = readTexts(byName, DataType.map(DataType.text(), DataType.time()), "s", "ms");
        assertEquals(N.convert(Map.of("k", LocalTime.of(7, 8, 9)), String.class), mapValues.get("s"));
        assertEquals(Map.of("k", "07:08:09"), mapValues.get("ms"));

        assertEquals(String.valueOf(nanos), readTexts(nanos, DataType.bigint(), "s").get("s"));

        try (Fixture fixture = Fixture.of(REGISTRY, DataType.time())) {
            assertEquals(nanos, fixture.bind(POSITIONAL, text, 1)[0]);
            assertEquals(nanos, fixture.bind(POSITIONAL, new StringBuilder(text), 1)[0]);
            assertEquals(nanos, fixture.bind(POSITIONAL, java.util.Optional.of(text), 1)[0]);
            assertEquals(LocalTime.of(1, 2, 3).toNanoOfDay(), fixture.bind(POSITIONAL, "01:02:03", 1)[0]);
            assertEquals(nanos, fixture.bind(POSITIONAL, String.valueOf(nanos), 1)[0]);
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, "noon", 1));
        }
    }

    @Test
    void timestampReadIntoTextKeepsItsMilliseconds() {
        final Date timestamp = new Date(1577934245678L);
        final String text = "2020-01-02T03:04:05.678Z";
        final Map<String, Object> values = readTexts(timestamp, DataType.timestamp(), "s", "os", "sb", "sbuf", "cs", "hs", "ls", "cmp", "ser", "obj");

        assertEquals(text, values.get("s"));
        assertEquals(Optional.of(text), values.get("os"));
        assertInstanceOf(StringBuilder.class, values.get("sb"));
        assertEquals(text, values.get("sb").toString());
        assertInstanceOf(StringBuffer.class, values.get("sbuf"));
        assertEquals(text, values.get("sbuf").toString());
        assertEquals(text, values.get("cs"));
        assertEquals(text, ((Holder<?>) values.get("hs")).value());
        assertEquals(List.of(text), values.get("ls"));
        assertSame(timestamp, values.get("cmp"));
        assertSame(timestamp, values.get("ser"));
        assertSame(timestamp, values.get("obj"));

        final ColumnDefinitions one = definitions(DataType.timestamp(), "c");
        assertEquals(List.of(text), CassandraExecutor.toList(resultSet(one, row(one, timestamp)), String.class));
        assertEquals(text, CassandraExecutor.toList(resultSet(one, row(one, timestamp)), String[].class).get(0)[0]);

        assertEquals("2020-01-02T03:04:05Z", readTexts(new Date(1577934245000L), DataType.timestamp(), "s").get("s"));
        assertEquals(timestamp, N.convert(text, Date.class));

        final UserType udt = userType(REGISTRY, "stamped", "ts", DataType.timestamp());
        assertEquals(Map.of("ts", text), readTexts(udt.newValue().setTimestamp("ts", timestamp), udt, "ms").get("ms"));

        try (Fixture fixture = Fixture.of(REGISTRY, DataType.text())) {
            assertEquals("2020-01-02T03:04:05Z", fixture.bind(POSITIONAL, timestamp, 1)[0]);
        }

        try (Fixture fixture = Fixture.of(REGISTRY, DataType.timestamp())) {
            assertEquals(timestamp, fixture.bind(POSITIONAL, text, 1)[0]);
        }
    }

    @Test
    void inetReadIntoAnyTextTargetIsTheAddressText() throws Exception {
        final InetAddress address = InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 });
        final Map<String, Object> values = readTexts(address, DataType.inet(), "s", "os", "sb", "sbuf", "cs", "cmp", "ls", "ser", "obj");

        assertEquals("127.0.0.1", values.get("s"));
        assertEquals(Optional.of("127.0.0.1"), values.get("os"));
        assertInstanceOf(StringBuilder.class, values.get("sb"));
        assertEquals("127.0.0.1", values.get("sb").toString());
        assertInstanceOf(StringBuffer.class, values.get("sbuf"));
        assertEquals("127.0.0.1", values.get("sbuf").toString());
        assertEquals("127.0.0.1", values.get("cs"));
        assertEquals("127.0.0.1", values.get("cmp"));
        assertEquals(List.of("127.0.0.1"), values.get("ls"));
        assertSame(address, values.get("ser"));
        assertSame(address, values.get("obj"));

        final ColumnDefinitions one = definitions(DataType.inet(), "c");
        assertEquals("127.0.0.1", CassandraExecutor.toList(resultSet(one, row(one, address)), CharSequence.class).get(0));
        assertEquals("127.0.0.1", CassandraExecutor.toList(resultSet(one, row(one, address)), StringBuffer.class).get(0).toString());
        assertEquals("127.0.0.1", CassandraExecutor.toList(resultSet(one, row(one, address)), Comparable.class).get(0));
        assertSame(address, CassandraExecutor.toList(resultSet(one, row(one, address)), Serializable.class).get(0));
    }

    // ---- Blob, byte[], base64 & collection-to-text scalar conversions ----

    @Test
    void blobColumnReadIntoByteArrayTargetsKeepsBytes() {
        final ColumnDefinitions cols = definitions(DataType.blob(), "data");
        final Row row = mock(Row.class);
        when(row.getColumnDefinitions()).thenReturn(cols);
        when(row.getObject(0)).thenAnswer(invocation -> ByteBuffer.wrap(new byte[] { 4, 5 }));
        final ResultSet resultSet = resultSet(cols, row);

        assertArrayEquals(new byte[] { 4, 5 }, CassandraExecutor.toEntity(row, BlobEntity.class).getData());
        assertArrayEquals(new byte[] { 4, 5 }, CassandraExecutor.toList(resultSet, byte[].class).get(0));
        assertArrayEquals(new byte[] { 4, 5 }, (byte[]) CassandraExecutor.extractData(resultSet, BlobEntity.class).getColumn("data").get(0));

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            assertArrayEquals(new byte[] { 4, 5 }, fixture.executor.readFirstColumn(row, byte[].class));
            when(fixture.session.execute(any(Statement.class))).thenAnswer(invocation -> {
                final ResultSet rs = mock(ResultSet.class);
                when(rs.one()).thenReturn(row);
                return rs;
            });

            final String query = "SELECT data FROM blobs";
            assertArrayEquals(new byte[] { 4, 5 }, fixture.executor.queryForSingleValue(byte[].class, query).get());
            assertArrayEquals(new byte[] { 4, 5 }, fixture.executor.queryForSingleNonNull(byte[].class, query).get());
            assertArrayEquals(new byte[] { 4, 5 }, fixture.executor.findFirst(byte[].class, query).get());
        }
    }

    @Test
    void blobReadIntoStringTargetsIsTheBase64OfTheRemainingBytes() {
        final ByteBuffer positioned = ByteBuffer.wrap(new byte[] { 9, 2, 3 });
        positioned.get();

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            when(fixture.session.execute(any(Statement.class))).thenAnswer(invocation -> rows(DataType.blob(), ByteBuffer.wrap(BYTES), ByteBuffer.wrap(BYTES)));

            assertAll(() -> assertEquals(BASE64, fixture.executor.findFirst(String.class, EVENTS_QUERY).get()),
                    () -> assertEquals(BASE64, fixture.executor.queryForSingleValue(String.class, EVENTS_QUERY).get()),
                    () -> assertEquals(BASE64, fixture.executor.queryForString(EVENTS_QUERY).get()),
                    () -> assertEquals(List.of(BASE64, BASE64), fixture.executor.list(String.class, EVENTS_QUERY)),
                    () -> assertEquals(BASE64, fixture.executor.findFirst(String[].class,
                            EVENTS_QUERY).get()[0]),
                    () -> assertEquals(List.of(BASE64), CassandraExecutor.toList(rows(DataType.blob(), ByteBuffer.wrap(BYTES)), String.class)),
                    () -> assertEquals(BASE64, CassandraExecutor.toEntity(rows(DataType.blob(), ByteBuffer.wrap(BYTES)).one(), Text.class).getV()),
                    () -> assertEquals(List.of(BASE64),
                            CassandraExecutor.extractData(rows(DataType.blob(), ByteBuffer.wrap(BYTES)), Text.class).getColumn("v")),
                    () -> assertEquals(BASE64, CassandraExecutor
                            .toEntity(rows(new String[] { "nested.v" }, DataType.blob(), new Object[][] { { ByteBuffer.wrap(BYTES) } }).one(), TextHolder.class)
                            .getNested()
                            .getV()),
                    () -> {
                        assertEquals("AgM=", CassandraExecutor.toList(rows(DataType.blob(), positioned), String.class).get(0));
                        assertEquals(1, positioned.position());
                    });
        }
    }

    @Test
    void blobReadIntoBytesAndBufferTargetsIsUnchanged() {
        final ByteBuffer buffer = ByteBuffer.wrap(BYTES);

        assertAll(() -> assertArrayEquals(BYTES, CassandraExecutor.toList(rows(DataType.blob(), buffer), byte[].class).get(0)),
                () -> assertSame(buffer, CassandraExecutor.toList(rows(DataType.blob(), buffer), ByteBuffer.class).get(0)),
                () -> assertEquals(0, buffer.position()));
    }

    @Test
    @SuppressWarnings("rawtypes")
    void aBlobReadIntoATypeWithoutABlobFormIsRejectedNotLost() {
        final List<Executable> checks = new ArrayList<>();

        for (final String property : new String[] { "l", "i", "u", "d", "m", "sa" }) {
            checks.add(() -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(blobRow(property), BlobTargets.class), property));
        }

        checks.add(() -> assertEquals(java.util.Optional.of(BASE64), CassandraExecutor.toEntity(blobRow("os"), BlobTargets.class).os));

        for (final Class<?> target : new Class<?>[] { Long.class, long.class, UUID.class, Date.class, int[].class }) {
            checks.add(() -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(rows(DataType.blob(), ByteBuffer.wrap(BYTES)), target),
                    target.getName()));
        }

        checks.add(() -> assertEquals(BASE64, CassandraExecutor.toEntity(blobRow("cs"), BlobTargets.class).cs.toString()));
        checks.add(() -> assertEquals(BASE64, CassandraExecutor.toList(rows(DataType.blob(), ByteBuffer.wrap(BYTES)), CharSequence.class).get(0).toString()));
        checks.add(() -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutor
                .extractData(rows(new String[] { "value" }, DataType.blob(), new Object[][] { { ByteBuffer.wrap(BYTES) } }), LongHolder.class)));

        final UserType blobType = userType(new CodecRegistry(), "value_blob", "value", DataType.blob());
        final UDTCodec<Map> mapCodec = UDTCodec.create(blobType, Map.class);
        final UDTCodec<LongHolder> longCodec = UDTCodec.create(blobType, LongHolder.class);
        checks.add(() -> assertThrows(IllegalArgumentException.class,
                () -> longCodec.deserialize(mapCodec.serialize(Map.of("value", BYTES), ProtocolVersion.V4), ProtocolVersion.V4)));

        checks.add(() -> assertEquals(ByteBuffer.wrap(BYTES), CassandraExecutor.toEntity(blobRow("o"), BlobTargets.class).o));
        checks.add(() -> assertEquals(List.of(ByteBuffer.wrap(BYTES)), CassandraExecutor.toEntity(blobRow("lo"), BlobTargets.class).lo));
        checks.add(() -> assertArrayEquals(BYTES, CassandraExecutor.toEntity(blobRow("b"), BlobTargets.class).b));
        checks.add(() -> assertEquals(BASE64, CassandraExecutor.toEntity(blobRow("s"), BlobTargets.class).s));

        assertAll(checks);
    }

    @Test
    void aBlobReadIntoAnApplicationTypeUsesItsRegisteredType() {
        example.cassandra.BlobFixtures.register();

        assertAll(
                () -> assertArrayEquals(BYTES,
                        CassandraExecutor.toList(rows(DataType.blob(), ByteBuffer.wrap(BYTES)), example.cassandra.BlobFixtures.TypedBox.class).get(0).bytes()),
                () -> assertArrayEquals(BYTES, CassandraExecutor.toEntity(blobRow("box"), TypedBoxHolder.class).box.bytes()), () -> {
                    final List<example.cassandra.BlobFixtures.TypedBox> boxes = CassandraExecutor.toEntity(rows(new String[] { "boxes" },
                            DataType.list(DataType.blob()), new Object[][] { { new ArrayList<>(List.of(ByteBuffer.wrap(BYTES))) } }).one(),
                            TypedBoxHolder.class).boxes;
                    assertEquals(1, boxes.size());
                    assertArrayEquals(BYTES, boxes.get(0).bytes());
                }, () -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(blobRow("l"), BlobTargets.class)));
    }

    @Test
    void blobReadTargetsFollowTheFinalRules() {
        assertAll(
                () -> assertArrayEquals(new Object[] { ByteBuffer.wrap(BYTES) },
                        CassandraExecutor.toEntity(blobRow("objects"), ExtendedBlobTargets.class).objects),
                () -> assertEquals(ByteBuffer.wrap(BYTES), CassandraExecutor.toEntity(blobRow("comparable"), ExtendedBlobTargets.class).comparable),
                () -> assertEquals(BASE64, CassandraExecutor.toEntity(blobRow("serializable"), ExtendedBlobTargets.class).serializable),
                () -> assertEquals(BASE64, CassandraExecutor.toList(rows(DataType.blob(), ByteBuffer.wrap(BYTES)), Serializable.class).get(0)),
                () -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(blobRow("boxedBytes"), ExtendedBlobTargets.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(blobRow("state"), ExtendedBlobTargets.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(blobRow("person"), ExtendedBlobTargets.class)));
    }

    @Test
    void aBlobReadIntoAClassWithAFunctionBuiltTypeIsRejected() {
        example.cassandra.BlobFixtures.register();

        assertAll(
                () -> assertTrue(N.typeOf(example.cassandra.BlobFixtures.TextBox.class).getClass().getName().startsWith("com.landawn.abacus.type."),
                        N.typeOf(example.cassandra.BlobFixtures.TextBox.class).getClass().getName()),
                () -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(blobRow("box"), TextBoxHolder.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> CassandraExecutor.toList(rows(DataType.blob(), ByteBuffer.wrap(BYTES)), example.cassandra.BlobFixtures.TextBox.class)));
    }

    @Test
    void aBlobReadIntoAStringBuilderOrStringBufferIsItsBase64Text() {
        final ByteBuffer buffer = ByteBuffer.wrap(BYTES);
        final List<Executable> checks = new ArrayList<>();

        checks.add(() -> {
            final StringBuilder builder = CassandraExecutor.toList(rows(DataType.blob(), buffer), StringBuilder.class).get(0);
            assertEquals(BASE64, builder.toString());
            assertEquals(0, buffer.position());
        });
        checks.add(() -> assertEquals(BASE64, CassandraExecutor.toList(rows(DataType.blob(), buffer), StringBuffer.class).get(0).toString()));
        checks.add(() -> {
            final TextBuilders b = CassandraExecutor
                    .toEntity(rows(new String[] { "builder", "buffer" }, DataType.blob(), new Object[][] { { buffer, buffer } }).one(), TextBuilders.class);
            assertEquals(BASE64, b.builder.toString());
            assertEquals(BASE64, b.buffer.toString());
        });
        checks.add(() -> {
            try (CassandraTestFixture fixture = new CassandraTestFixture()) {
                when(fixture.session.execute(any(Statement.class))).thenAnswer(invocation -> rows(DataType.blob(), buffer));
                assertEquals(BASE64, fixture.executor.queryForSingleValue(StringBuilder.class, EVENTS_QUERY).get().toString());
            }
        });
        checks.add(() -> assertEquals(BASE64, CassandraExecutor.toList(rows(DataType.blob(), buffer), Serializable.class).get(0)));
        checks.add(() -> assertEquals(BASE64, CassandraExecutor.toList(rows(DataType.blob(), buffer), CharSequence.class).get(0)));
        checks.add(() -> assertSame(buffer, CassandraExecutor.toList(rows(DataType.blob(), buffer), Comparable.class).get(0)));
        checks.add(() -> assertBlobRejected(() -> CassandraExecutor.toList(rows(DataType.blob(), buffer), CharBuffer.class), "CharBuffer"));
        assertAll(checks);
    }

    @Test
    void theBlobRejectionMessageNamesTheTypeAndGivesExamples() {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> CassandraExecutor.toList(rows(DataType.blob(), ByteBuffer.wrap(BYTES)), Long.class));

        assertAll(
                () -> assertTrue(e.getMessage().contains("Cannot convert a blob (ByteBuffer of 3 bytes) to java.lang.Long: that type has no blob form"),
                        e.getMessage()),
                () -> assertTrue(
                        e.getMessage()
                                .contains("for example, as byte[], ByteBuffer or its base64 text, alone or in a collection or an Optional, Nullable or Holder"),
                        e.getMessage()),
                () -> assertFalse(e.getMessage().contains("only"), e.getMessage()));
    }

    @Test
    void aByteArrayReadIntoTextIsItsBase64() {
        final ColumnDefinitions definitions = definitions(DataType.custom("x.Bytes"), "s", "o", "l", "b", "buffer");
        final Row row = bytesRow(definitions);

        final BlobText entity = CassandraExecutor.toEntity(row, BlobText.class);
        assertEquals("QUI=", entity.getS());
        assertEquals(java.util.Optional.of("QUI="), entity.getO());
        assertEquals(List.of("QUI="), entity.getL());
        assertArrayEquals(new byte[] { 65, 66 }, entity.getB());
        assertEquals(ByteBuffer.wrap(new byte[] { 65, 66 }), entity.getBuffer());

        final Dataset dataset = CassandraExecutor.extractData(resultSet(definitions, row), BlobText.class);
        assertEquals("QUI=", dataset.getColumn("s").get(0));
        assertEquals(java.util.Optional.of("QUI="), dataset.getColumn("o").get(0));
        assertEquals(List.of("QUI="), dataset.getColumn("l").get(0));
        assertArrayEquals(new byte[] { 65, 66 }, (byte[]) dataset.getColumn("b").get(0));

        final ColumnDefinitions one = definitions(DataType.custom("x.Bytes"), "s");
        assertEquals("QUI=", CassandraExecutor.toList(resultSet(one, bytesRow(one)), String.class).get(0));
        assertEquals("QUI=", CassandraExecutor.toList(resultSet(one, bytesRow(one)), StringBuilder.class).get(0).toString());
        assertArrayEquals(new byte[] { 65, 66 }, CassandraExecutor.toList(resultSet(one, bytesRow(one)), byte[].class).get(0));
    }

    @Test
    void base64TextReadIntoAByteBufferIsPositionedAtZero() {
        final String readable = "ByteBuffer(pos=0, [65, 66])";
        final Map<String, Object> values = readTexts("QUI=", DataType.text(), "bb", "obb");

        assertEquals(readable, describe(values.get("bb")));
        assertEquals("Optional[" + readable + "]", describe(values.get("obb")));

        final Map<String, Object> containers = readTexts("[\"QUI=\", \"QUM=\"]", DataType.text(), "lbb", "abb");
        assertEquals("[" + readable + ", ByteBuffer(pos=0, [65, 67])]", describe(containers.get("lbb")));
        assertEquals("Array[" + readable + ", ByteBuffer(pos=0, [65, 67])]", describe(containers.get("abb")));

        final ColumnDefinitions one = definitions(DataType.text(), "c");
        assertEquals(readable, describe(CassandraExecutor.toList(resultSet(one, row(one, "QUI=")), ByteBuffer.class).get(0)));

        assertEquals("ByteBuffer(pos=0, [])", describe(readTexts("", DataType.text(), "bb").get("bb")));
        assertThrows(IllegalArgumentException.class, () -> readTexts("not base64!", DataType.text(), "bb"));
    }

    @Test
    void base64TextReadIntoASetOrMapOfByteBuffers() {
        final ByteBuffer ab = ByteBuffer.wrap(new byte[] { 65, 66 });
        final ByteBuffer c = ByteBuffer.wrap(new byte[] { 67 });
        final Set<?> set = (Set<?>) readTexts("[\"QUI=\", \"Qw==\"]", DataType.text(), "sbb").get("sbb");

        assertEquals(2, set.size());
        assertTrue(set.contains(ab) && set.contains(c), set.toString());
        set.forEach(buffer -> assertEquals(0, ((ByteBuffer) buffer).position()));
        assertEquals(Set.of(ab), readTexts("QUI=", DataType.text(), "sbb").get("sbb"));

        final Map<?, ?> map = (Map<?, ?>) readTexts("{\"QUI=\": \"x\", \"Qw==\": \"y\"}", DataType.text(), "mbb").get("mbb");
        assertEquals(2, map.size());
        assertEquals("x", map.get(ab));
        assertEquals("y", map.get(c));

        final List<?> nested = (List<?>) readTexts("[[\"QUI=\", \"Qw==\"], [\"Qw==\"]]", DataType.text(), "lsbb").get("lsbb");
        assertEquals(List.of(Set.of(ab, c), Set.of(c)), nested);

        final ByteBuffer b = ByteBuffer.wrap(new byte[] { 66 });
        final ByteBuffer d = ByteBuffer.wrap(new byte[] { 68 });
        final String fourTexts = "[\"QUI=\", \"Qw==\", \"Qg==\", \"RA==\"]";
        final String fourKeys = "{\"QUI=\": \"x\", \"Qw==\": \"y\", \"Qg==\": \"z\", \"RA==\": \"w\"}";
        final List<?> firstKeys = new ArrayList<>(((Map<?, ?>) readTexts(fourKeys, DataType.text(), "mbb").get("mbb")).keySet());

        for (int i = 0; i < 4; i++) {
            assertEquals(List.of(ab, c, b, d), new ArrayList<>((Set<?>) readTexts(fourTexts, DataType.text(), "sbb").get("sbb")));
            assertEquals(firstKeys, new ArrayList<>(((Map<?, ?>) readTexts(fourKeys, DataType.text(), "mbb").get("mbb")).keySet()));
        }
    }

    @Test
    void mapKeysThatDecodeToTheSameBytesCannotSilentlyDiscardAnEntry() {
        final Map<String, String> keys = Map.of("QQ==", "first", "QR==", "second");
        final IllegalArgumentException fromMap = assertThrows(IllegalArgumentException.class,
                () -> readTexts(keys, DataType.map(DataType.text(), DataType.text()), "mbb"));
        final IllegalArgumentException fromText = assertThrows(IllegalArgumentException.class,
                () -> readTexts("{\"QQ==\": \"first\", \"QR==\": \"second\"}", DataType.text(), "mbb"));
        assertTrue(fromMap.getMessage().contains("distinct keys"));
        assertTrue(fromText.getMessage().contains("distinct keys"));
        assertEquals(2, keys.size());
    }

    @Test
    void textThatIsNoContainerOfByteBuffersFailsNamingTheDeclaredType() {
        final IllegalArgumentException array = assertThrows(IllegalArgumentException.class, () -> readTexts("[\"QUI=\"]", DataType.text(), "mbb"));
        assertTrue(array.getMessage().contains("Map<ByteBuffer, String>") && array.getMessage().contains("base64"), array.getMessage());

        final RuntimeException object = assertThrows(RuntimeException.class, () -> readTexts("[{\"a\": \"QUI=\"}]", DataType.text(), "lsbb"));
        assertTrue(object.getMessage().contains("Set<ByteBuffer>") && !object.getMessage().contains("StringBuilder"), object.getMessage());

        final IllegalArgumentException notBase64 = assertThrows(IllegalArgumentException.class, () -> readTexts("[\"not base64!\"]", DataType.text(), "sbb"));
        assertTrue(notBase64.getMessage().contains("Set<ByteBuffer>") && !notBase64.getMessage().contains("StringBuilder"), notBase64.getMessage());
    }

    @Test
    void collectionOfOtherValuesReadIntoTextIsTheTextOfEachElement() throws Exception {
        final InetAddress a = InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 });
        final InetAddress b = InetAddress.getByAddress(new byte[] { 10, 1, 2, 3 });
        final UUID uuid = UUID.fromString("3f2504e0-4f89-11d3-9a0c-0305e82c3301");
        final Date timestamp = new Date(1577934245678L);

        assertTextOfElements(new ArrayList<>(List.of(a, b)), DataType.list(DataType.inet()), List.of("127.0.0.1", "10.1.2.3"));
        assertTextOfElements(new LinkedHashSet<>(List.of(a, b)), DataType.set(DataType.inet()), List.of("127.0.0.1", "10.1.2.3"));
        assertTextOfElements(new ArrayList<>(List.of(Duration.from("1h30m"))), DataType.list(DataType.duration()), List.of("1h30m"));
        assertTextOfElements(new ArrayList<>(List.of(timestamp)), DataType.list(DataType.timestamp()), List.of("2020-01-02T03:04:05.678Z"));
        assertTextOfElements(new ArrayList<>(List.of(LocalDate.fromYearMonthDay(2020, 1, 2))), DataType.list(DataType.date()), List.of("2020-01-02"));
        assertTextOfElements(new ArrayList<>(List.of(uuid)), DataType.list(DataType.uuid()), List.of(uuid.toString()));

        final Map<String, Object> byName = new LinkedHashMap<>();
        byName.put("k", timestamp);
        assertEquals(N.convert(Map.of("k", "2020-01-02T03:04:05.678Z"), String.class),
                readTexts(byName, DataType.map(DataType.text(), DataType.timestamp()), "s").get("s"));
        assertEquals(Map.of("k", "2020-01-02T03:04:05.678Z"), readTexts(byName, DataType.map(DataType.text(), DataType.timestamp()), "ms").get("ms"));
        final Map<String, Object> dates = new LinkedHashMap<>();
        dates.put("k", LocalDate.fromYearMonthDay(2020, 1, 2));
        assertEquals(Map.of("k", "2020-01-02"), readTexts(dates, DataType.map(DataType.text(), DataType.date()), "ms").get("ms"));
        assertEquals(N.convert(Map.of("k", "2020-01-02"), String.class), readTexts(dates, DataType.map(DataType.text(), DataType.date()), "s").get("s"));
        final Map<InetAddress, String> byAddress = new LinkedHashMap<>(Map.of(a, "x"));
        assertEquals(N.convert(Map.of("127.0.0.1", "x"), String.class), readTexts(byAddress, DataType.map(DataType.inet(), DataType.text()), "s").get("s"));
        assertEquals(N.convert(List.of(List.of("127.0.0.1"), List.of("10.1.2.3")), String.class),
                readTexts(new ArrayList<>(List.of(List.of(a), List.of(b))), DataType.list(DataType.list(DataType.inet(), true)), "s").get("s"));

        assertEquals("[1, 2]", readTexts(new ArrayList<>(List.of(1, 2)), DataType.list(DataType.cint()), "s").get("s"));
        assertEquals("[true]", readTexts(new ArrayList<>(List.of(true)), DataType.list(DataType.cboolean()), "s").get("s"));

        final UserType stamped = userType(REGISTRY, "stamped_l", "ts", DataType.list(DataType.timestamp()));
        final UDTValue value = stamped.newValue().setList("ts", List.of(timestamp));
        assertEquals(Map.of("ts", N.convert(List.of("2020-01-02T03:04:05.678Z"), String.class)), readTexts(value, stamped, "ms").get("ms"));
    }

    @Test
    void collectionOfArraysOfARegisteredCodecReadIntoTextIsAsWithoutTheCodec() {
        final TypeCodec<int[]> intArrayCodec = new MappedCodec<>(int[].class, TypeCodec.list(TypeCodec.cint()), array -> {
            final List<Integer> list = new ArrayList<>();
            for (final int i : array) {
                list.add(i);
            }
            return list;
        }, list -> list.stream().mapToInt(Integer::intValue).toArray());

        final List<List<Integer>> ints = List.of(List.of(1, 2), List.of(3));
        final List<int[]> intArrays = TypeCodec.list(intArrayCodec)
                .deserialize(TypeCodec.list(TypeCodec.list(TypeCodec.cint())).serialize(ints, ProtocolVersion.V4), ProtocolVersion.V4);
        assertSameText("[[1, 2], [3]]", DataType.list(DataType.list(DataType.cint(), true)), new ArrayList<>(ints), intArrays);

        final List<List<Double>> doubles = List.of(List.of(1.5));
        final TypeCodec<double[]> doubleArrayCodec = new MappedCodec<>(double[].class, TypeCodec.list(TypeCodec.cdouble()),
                array -> Arrays.stream(array).boxed().toList(), list -> list.stream().mapToDouble(Double::doubleValue).toArray());
        final List<double[]> doubleArrays = TypeCodec.list(doubleArrayCodec)
                .deserialize(TypeCodec.list(TypeCodec.list(TypeCodec.cdouble())).serialize(doubles, ProtocolVersion.V4), ProtocolVersion.V4);
        assertSameText("[[1.5]]", DataType.list(DataType.list(DataType.cdouble(), true)), new ArrayList<>(doubles), doubleArrays);

        final Map<String, List<String>> texts = new LinkedHashMap<>(Map.of("k", List.of("a", "b")));
        final TypeCodec<String[]> stringArrayCodec = new MappedCodec<>(String[].class, TypeCodec.list(TypeCodec.varchar()), Arrays::asList,
                list -> list.toArray(new String[0]));
        final Map<String, String[]> textArrays = TypeCodec.map(TypeCodec.varchar(), stringArrayCodec)
                .deserialize(TypeCodec.map(TypeCodec.varchar(), TypeCodec.list(TypeCodec.varchar())).serialize(texts, ProtocolVersion.V4), ProtocolVersion.V4);
        assertSameText("{\"k\": [\"a\", \"b\"]}", DataType.map(DataType.text(), DataType.list(DataType.text(), true)), texts, textArrays);

        final List<List<Date>> dates = List.of(List.of(new Date(1577934245678L)));
        final TypeCodec<Date[]> dateArrayCodec = new MappedCodec<>(Date[].class, TypeCodec.list(TypeCodec.timestamp()), Arrays::asList,
                list -> list.toArray(new Date[0]));
        final List<Date[]> dateArrays = TypeCodec.list(dateArrayCodec)
                .deserialize(TypeCodec.list(TypeCodec.list(TypeCodec.timestamp())).serialize(dates, ProtocolVersion.V4), ProtocolVersion.V4);
        assertSameText("[[\"2020-01-02T03:04:05.678Z\"]]", DataType.list(DataType.list(DataType.timestamp(), true)), new ArrayList<>(dates), dateArrays);
    }

    @Test
    void collectionOfBlobsReadIntoTextIsTheTextOfEachBlobsBase64() {
        final byte[] frame = { 9, 9, 1, 2, 3, 4 };
        final List<ByteBuffer> blobs = new ArrayList<>(List.of(ByteBuffer.wrap(frame, 2, 2), ByteBuffer.wrap(frame, 4, 2)));
        final List<String> texts = List.of("AQI=", "AwQ=");
        final String expected = N.convert(texts, String.class);
        final DataType listOfBlobs = DataType.list(DataType.blob());
        final Map<String, Object> values = readTexts(blobs, listOfBlobs, "s", "os", "sb", "cs", "ls");

        assertEquals(expected, values.get("s"));
        assertEquals(Optional.of(expected), values.get("os"));
        assertEquals(expected, values.get("sb").toString());
        assertEquals(expected, values.get("cs"));
        assertEquals(texts, values.get("ls"));

        final ColumnDefinitions one = definitions(listOfBlobs, "c");
        assertEquals(List.of(expected), CassandraExecutor.toList(resultSet(one, row(one, blobs)), String.class));
        assertEquals(expected, CassandraExecutor.toList(resultSet(one, row(one, blobs)), String[].class).get(0)[0]);

        final Map<String, ByteBuffer> byName = new LinkedHashMap<>(Map.of("k", ByteBuffer.wrap(frame, 2, 2)));
        assertEquals(N.convert(Map.of("k", "AQI="), String.class), readTexts(byName, DataType.map(DataType.text(), DataType.blob()), "s").get("s"));

        blobs.forEach(blob -> assertEquals(2, blob.remaining()));
    }

    @Test
    void storedNumberSpellingsRoundTripThroughTextAndJson() {
        final var scalar = new CassandraExecutor.StringCodec<>(Number.class);
        final var bean = new CassandraExecutor.StringCodec<>(Amount.class);
        final ColumnDefinitions columns = definitions(DataType.text(), "amount");
        try (Fixture fixture = Fixture.single(REGISTRY, DataType.text())) {
            for (final Number value : List.<Number> of(Fraction.of(2, 3), Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY)) {
                final String text = (String) fixture.bind(SINGLE_POSITIONAL, value)[0];
                assertEquals(value.toString(), text);
                assertEquals(new Amount(value), CassandraExecutor.toEntity(row(columns, text), Amount.class));
                assertEquals(value, scalar.parse(scalar.format(value)));
                assertEquals(new Amount(value), bean.parse(bean.format(new Amount(value))));
            }
        }
    }

    @Test
    void convertValueAndMisconvertedDriverValueEdgeCases() throws UnknownHostException {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            assertThrows(RuntimeException.class,
                    () -> fixture.executor.readFirstColumn(row(definitions(DataType.cboolean(), "v"), Boolean.TRUE), Number.class));
            assertThrows(RuntimeException.class,
                    () -> fixture.executor.readFirstColumn(row(definitions(DataType.blob(), "v"), new byte[] { 1, 2 }), Integer.class));
            assertThrows(RuntimeException.class,
                    () -> fixture.executor.readFirstColumn(row(definitions(DataType.inet(), "v"), InetAddress.getByName("127.0.0.1")), Integer.class));
            assertThrows(RuntimeException.class,
                    () -> fixture.executor.readFirstColumn(row(definitions(DataType.text(), "v"), "10:15:30+01:00"), OffsetTime.class));

            // CharBuffer is a CharSequence that is not a blob-text class (String/StringBuilder/StringBuffer).
            final Row charBufRow = row(definitions(DataType.text(), "bb"), CharBuffer.wrap("QUI="));
            CassandraExecutor.toEntity(charBufRow, EdgeScalarBean.class);
            fixture.executor.readFirstColumn(charBufRow, ByteBuffer.class);

            // Driver LocalDate to String property is neither start-of-day nor date-value target.
            final Row dateToTextRow = row(definitions(DataType.date(), "text"), LocalDate.fromYearMonthDay(2025, 1, 2));
            assertEquals("2025-01-02", CassandraExecutor.toEntity(dateToTextRow, EdgeScalarBean.class).getText());

            // byte[] to non-blob-text bean property hits isMisconvertedDriverValue false branch.
            final Row bytesToIntRow = row(definitions(DataType.blob(), "intVal"), new byte[] { 1, 2 });
            assertThrows(RuntimeException.class, () -> CassandraExecutor.toEntity(bytesToIntRow, EdgeScalarBean.class));

            // Raw Optional wrapper property hits toWrapperValue with elementType == null.
            final Row rawOptRow = row(definitions(DataType.text(), "rawOpt"), "raw-value");
            assertEquals(java.util.Optional.of("raw-value"), CassandraExecutor.toEntity(rawOptRow, EdgeScalarBean.class).getRawOpt());

            // Key-context bean with Number property receiving non-CharSequence non-Number value hits L1712 false arm.
            final UserType keyNumType = userType(REGISTRY, "key_num", "num", DataType.cboolean());
            final UDTValue keyNumVal = keyNumType.newValue().setBool("num", true);
            final Row keySetRow = row(definitions(DataType.set(keyNumType), "keyNumBeans"), Set.of(keyNumVal));
            assertThrows(RuntimeException.class, () -> CassandraExecutor.toEntity(keySetRow, EdgeScalarBean.class));

            // textElements with null, Boolean, Integer, and Long (both null cqlType and bigint cqlType).
            final Row nullDefListRow = mock(Row.class);
            when(nullDefListRow.getColumnDefinitions()).thenReturn(null);
            when(nullDefListRow.getObject(0)).thenReturn(Arrays.asList(null, Boolean.TRUE, 5, 123L));
            final String textWithNullType = fixture.executor.readFirstColumn(nullDefListRow, String.class);
            assertTrue(textWithNullType.contains("true"));
            assertTrue(textWithNullType.contains("123"));

            final Row bigintListRow = row(definitions(DataType.list(DataType.bigint()), "v"), List.of(123L, 456L));
            assertEquals("[123, 456]", fixture.executor.readFirstColumn(bigintListRow, String.class));
        }
    }

    @Test
    void toBindValueCoversCollectionMapMismatchCustomBlobConverterAndCharBufferTime() {
        N.registerConverter(org.opentest4j.TestSkippedException.class, (v, target) -> {
            if (target != ByteBuffer.class) {
                return null;
            }
            return switch (v.getMessage()) {
                case "zero" -> ByteBuffer.wrap(new byte[] { 1, 2 });
                case "partial" -> ByteBuffer.wrap(new byte[] { 1, 2, 3 }).position(1);
                case "exhausted" -> ByteBuffer.wrap(new byte[] { 1, 2 }).position(2);
                default -> null;
            };
        });

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            // Map bound to list/set and Collection bound to map are left unchanged by toBindValue.
            fixture.columns(DataType.list(DataType.cint()), "a", "id");
            final Map<String, Integer> sampleMap = Map.of("k", 1);
            fixture.executor.prepareStatement(POSITIONAL, sampleMap, 1);
            assertSame(sampleMap, fixture.values.get(fixture.values.size() - 1)[0]);

            fixture.columns(DataType.set(DataType.cint()), "a", "id");
            fixture.executor.prepareStatement(POSITIONAL, sampleMap, 1);
            assertSame(sampleMap, fixture.values.get(fixture.values.size() - 1)[0]);

            fixture.columns(DataType.map(DataType.text(), DataType.cint()), "a", "id");
            final List<Integer> sampleList = List.of(1, 2);
            fixture.executor.prepareStatement(POSITIONAL, sampleList, 1);
            assertSame(sampleList, fixture.values.get(fixture.values.size() - 1)[0]);

            // Custom application class converted to ByteBuffer covers every branch of L1569.
            fixture.columns(DataType.blob(), "b", "id");
            fixture.executor.prepareStatement(POSITIONAL, new org.opentest4j.TestSkippedException("zero"), 1);
            assertEquals(ByteBuffer.wrap(new byte[] { 1, 2 }), fixture.values.get(fixture.values.size() - 1)[0]);

            fixture.executor.prepareStatement(POSITIONAL, new org.opentest4j.TestSkippedException("partial"), 1);
            final ByteBuffer partial = assertInstanceOf(ByteBuffer.class, fixture.values.get(fixture.values.size() - 1)[0]);
            assertEquals(1, partial.position());
            assertEquals(2, partial.remaining());

            final var exhausted = new org.opentest4j.TestSkippedException("exhausted");
            fixture.executor.prepareStatement(POSITIONAL, exhausted, 1);
            assertSame(exhausted, fixture.values.get(fixture.values.size() - 1)[0]);

            fixture.executor.prepareStatement(POSITIONAL, new org.opentest4j.TestSkippedException("null"), 1);
            assertNull(fixture.values.get(fixture.values.size() - 1)[0]);

            // CharBuffer bound to TIME column bypasses timeOfDayOfText (not a blob-text class) and hits L4743.
            fixture.columns(DataType.time(), "t", "id");
            final CharBuffer timeChars = CharBuffer.wrap("01:02:03");
            fixture.executor.prepareStatement(POSITIONAL, timeChars, 1);
            assertSame(timeChars, fixture.values.get(fixture.values.size() - 1)[0]);
        }
    }

    // ---- Parameter providers & helpers ----

    static Stream<Arguments> scalarTypes() {
        return Stream.of(Arguments.of(boolean.class, Boolean.class, true, false), Arguments.of(char.class, Character.class, 'X', '\0'),
                Arguments.of(byte.class, Byte.class, (byte) 7, (byte) 0), Arguments.of(short.class, Short.class, (short) 7, (short) 0),
                Arguments.of(int.class, Integer.class, 7, 0), Arguments.of(long.class, Long.class, 7L, 0L), Arguments.of(float.class, Float.class, 7.5f, 0.0f),
                Arguments.of(double.class, Double.class, 7.5d, 0.0d));
    }

    static Stream<Arguments> optionalLikeTypes() {
        return Stream.of(Arguments.of(Optional.class, Optional.empty()), Arguments.of(Nullable.class, Nullable.empty()),
                Arguments.of(OptionalInt.class, OptionalInt.empty()), Arguments.of(OptionalLong.class, OptionalLong.empty()),
                Arguments.of(OptionalBoolean.class, OptionalBoolean.empty()), Arguments.of(java.util.Optional.class, java.util.Optional.empty()));
    }

    private static void stubQuery(final CassandraTestFixture fixture, final Object... values) throws Exception {
        final ResultSet rows = result(values);
        when(fixture.session.execute(any(Statement.class))).thenReturn(rows);
        final ResultSetFuture future = mock(ResultSetFuture.class);
        when(future.get()).thenReturn(rows);
        when(future.get(anyLong(), any(TimeUnit.class))).thenReturn(rows);
        when(future.isDone()).thenReturn(true);
        when(fixture.session.executeAsync(any(Statement.class))).thenReturn(future);
    }

    private static void stubResult(final CassandraTestFixture fixture, final Supplier<ResultSet> results) throws Exception {
        when(fixture.session.execute(any(Statement.class))).thenAnswer(invocation -> results.get());
        when(fixture.session.executeAsync(any(Statement.class))).thenAnswer(invocation -> {
            final ResultSet rows = results.get();
            final ResultSetFuture future = mock(ResultSetFuture.class);
            when(future.get()).thenReturn(rows);
            when(future.get(anyLong(), any(TimeUnit.class))).thenReturn(rows);
            when(future.isDone()).thenReturn(true);
            return future;
        });
    }

    private static ResultSet result(final Object... values) {
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);
        when(columns.size()).thenReturn(1);
        when(columns.getName(0)).thenReturn("value");
        final List<Row> rows = Arrays.stream(values).map(value -> {
            final Row row = mock(Row.class);
            when(row.getColumnDefinitions()).thenReturn(columns);
            when(row.getObject(0)).thenReturn(value);
            return row;
        }).toList();
        final ResultSet result = mock(ResultSet.class);
        when(result.getColumnDefinitions()).thenReturn(columns);
        when(result.getAvailableWithoutFetching()).thenReturn(rows.size());
        when(result.iterator()).thenAnswer(invocation -> rows.iterator());
        when(result.one()).thenReturn(rows.isEmpty() ? null : rows.getFirst());
        return result;
    }

    private static ResultSet singleRow(final Object... values) {
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);
        when(columns.size()).thenReturn(1);
        when(columns.getName(0)).thenReturn("value");
        return consumable(columns, Arrays.stream(values).map(value -> row(columns, value)).toList());
    }

    private static ResultSet nullRow(final String... names) {
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);
        when(columns.size()).thenReturn(names.length);
        for (int i = 0; i < names.length; i++) {
            when(columns.getName(i)).thenReturn(names[i]);
        }
        final Row row = mock(Row.class);
        when(row.getColumnDefinitions()).thenReturn(columns);
        return consumable(columns, List.of(row));
    }

    private static ResultSet consumable(final ColumnDefinitions columns, final List<Row> rows) {
        final ListIterator<Row> iterator = rows.listIterator();
        final ResultSet result = mock(ResultSet.class);
        when(result.getColumnDefinitions()).thenReturn(columns);
        when(result.getAvailableWithoutFetching()).thenAnswer(invocation -> rows.size() - iterator.nextIndex());
        when(result.isExhausted()).thenAnswer(invocation -> !iterator.hasNext());
        when(result.iterator()).thenReturn(iterator);
        when(result.one()).thenAnswer(invocation -> iterator.hasNext() ? iterator.next() : null);
        when(result.all()).thenAnswer(invocation -> {
            final List<Row> remaining = new ArrayList<>();
            while (iterator.hasNext()) {
                remaining.add(iterator.next());
            }
            return remaining;
        });
        return result;
    }

    private static ResultSet timeResultSet(final Long... nanosOfDay) {
        final ColumnDefinitions cols = definitions(DataType.time(), "t");
        final List<Row> rows = new ArrayList<>();
        for (final Long nanos : nanosOfDay) {
            rows.add(row(cols, nanos));
        }
        final ResultSet resultSet = mock(ResultSet.class);
        when(resultSet.getColumnDefinitions()).thenReturn(cols);
        when(resultSet.iterator()).thenAnswer(invocation -> rows.iterator());
        when(resultSet.isExhausted()).thenReturn(true);
        return resultSet;
    }

    private static ResultSet dateParts(final LocalDate... values) {
        return rows(new String[] { "local", "instant", "zoned", "offset" }, DataType.date(),
                Arrays.stream(values).map(value -> new Object[] { value, value, value, value }).toArray(Object[][]::new));
    }

    private static ResultSet dayParts(final LocalDate value) {
        return rows(new String[] { "day", "date" }, DataType.date(), new Object[][] { { value, value } });
    }

    private static Row blobRow(final String column) {
        return rows(new String[] { column }, DataType.blob(), new Object[][] { { ByteBuffer.wrap(BYTES) } }).one();
    }

    private static Row bytesRow(final ColumnDefinitions definitions) {
        final Row row = mock(Row.class);
        when(row.getColumnDefinitions()).thenReturn(definitions);
        when(row.getObject(anyInt())).thenAnswer(inv -> new byte[] { 65, 66 });
        return row;
    }

    private static void assertBlobRejected(final Executable executable, final String message) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, executable, message);
        assertTrue(e.getMessage().contains("Cannot convert a blob"), message + ": " + e.getMessage());
    }

    private static Map<String, Object> readTexts(final Object value, final DataType cqlType, final String... names) {
        final ColumnDefinitions definitions = definitions(cqlType, names);
        final Object[] values = new Object[names.length];
        Arrays.fill(values, value);

        final Texts entity = CassandraExecutor.toEntity(row(definitions, values), Texts.class);
        final Dataset dataset = CassandraExecutor.extractData(resultSet(definitions, row(definitions, values)), Texts.class);
        final Map<String, Object> result = new LinkedHashMap<>();

        for (final String name : names) {
            final Object fromEntity = ParserUtil.getBeanInfo(Texts.class).getPropValue(entity, name);
            final Object fromDataset = dataset.getColumn(name).get(0);
            assertEquals(describe(fromEntity), describe(fromDataset), "toEntity and extractData differ for " + name);
            result.put(name, fromEntity);
        }

        return result;
    }

    private static void assertSameText(final String expected, final DataType cqlType, final Object withoutCodec, final Object withCodec) {
        for (final Object value : new Object[] { withoutCodec, withCodec }) {
            final Map<String, Object> values = readTexts(value, cqlType, "s", "os", "sb", "cs");

            assertEquals(expected, values.get("s"));
            assertEquals(Optional.of(expected), values.get("os"));
            assertEquals(expected, values.get("sb").toString());
            assertEquals(expected, values.get("cs"));

            final ColumnDefinitions one = definitions(cqlType, "c");
            assertEquals(List.of(expected), CassandraExecutor.toList(resultSet(one, row(one, value)), String.class));
        }
    }

    private static void assertTextOfElements(final Collection<?> value, final DataType cqlType, final List<String> elementTexts) {
        final String expected = N.convert(value instanceof Set ? new LinkedHashSet<>(elementTexts) : elementTexts, String.class);
        final Map<String, Object> values = readTexts(value, cqlType, "s", "os", "sb", "cs", "ls");

        assertEquals(expected, values.get("s"));
        assertEquals(Optional.of(expected), values.get("os"));
        assertEquals(expected, values.get("sb").toString());
        assertEquals(expected, values.get("cs"));
        assertEquals(elementTexts, values.get("ls"));

        final ColumnDefinitions one = definitions(cqlType, "c");
        assertEquals(List.of(expected), CassandraExecutor.toList(resultSet(one, row(one, value)), String.class));
        assertEquals(expected, CassandraExecutor.toList(resultSet(one, row(one, value)), String[].class).get(0)[0]);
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

    // ---- Fixture types ----

    public record ScalarValue(int value) {
    }

    public record Amount(Number amount) {
    }

    public static class NullDefaultsBean {
        private int intValue = 7;
        private long longValue = 7L;
        private boolean booleanValue = true;
        private Integer boxedValue = 7;
        private Optional<String> optionalValue = Optional.of("x");
        private Nullable<String> nullableValue = Nullable.of("x");
        private OptionalInt optionalIntValue = OptionalInt.of(7);

        public int getIntValue() {
            return intValue;
        }

        public void setIntValue(final int intValue) {
            this.intValue = intValue;
        }

        public long getLongValue() {
            return longValue;
        }

        public void setLongValue(final long longValue) {
            this.longValue = longValue;
        }

        public boolean isBooleanValue() {
            return booleanValue;
        }

        public void setBooleanValue(final boolean booleanValue) {
            this.booleanValue = booleanValue;
        }

        public Integer getBoxedValue() {
            return boxedValue;
        }

        public void setBoxedValue(final Integer boxedValue) {
            this.boxedValue = boxedValue;
        }

        public Optional<String> getOptionalValue() {
            return optionalValue;
        }

        public void setOptionalValue(final Optional<String> optionalValue) {
            this.optionalValue = optionalValue;
        }

        public Nullable<String> getNullableValue() {
            return nullableValue;
        }

        public void setNullableValue(final Nullable<String> nullableValue) {
            this.nullableValue = nullableValue;
        }

        public OptionalInt getOptionalIntValue() {
            return optionalIntValue;
        }

        public void setOptionalIntValue(final OptionalInt optionalIntValue) {
            this.optionalIntValue = optionalIntValue;
        }
    }

    public static class BoxedFlag {
        private Boolean value;

        public Boolean getValue() {
            return value;
        }

        public void setValue(final Boolean value) {
            this.value = value;
        }
    }

    public static class PrimitiveFlag {
        private boolean value = true;

        public boolean isValue() {
            return value;
        }

        public void setValue(final boolean value) {
            this.value = value;
        }
    }

    public static class TimeBean {
        private OffsetTime offsetTime;
        private ZonedDateTime zonedDateTime;
        private OffsetDateTime offsetDateTime;

        public OffsetTime getOffsetTime() {
            return offsetTime;
        }

        public void setOffsetTime(final OffsetTime offsetTime) {
            this.offsetTime = offsetTime;
        }

        public ZonedDateTime getZonedDateTime() {
            return zonedDateTime;
        }

        public void setZonedDateTime(final ZonedDateTime zonedDateTime) {
            this.zonedDateTime = zonedDateTime;
        }

        public OffsetDateTime getOffsetDateTime() {
            return offsetDateTime;
        }

        public void setOffsetDateTime(final OffsetDateTime offsetDateTime) {
            this.offsetDateTime = offsetDateTime;
        }
    }

    public static class TimeEntity {
        private int id;
        private LocalTime t;

        public int getId() {
            return id;
        }

        public void setId(final int id) {
            this.id = id;
        }

        public LocalTime getT() {
            return t;
        }

        public void setT(final LocalTime t) {
            this.t = t;
        }
    }

    public static class SqlTimeEntity {
        private Time t;

        public Time getT() {
            return t;
        }

        public void setT(final Time t) {
            this.t = t;
        }
    }

    public static class EdgeTimes {
        private LocalTime a;
        private LocalTime b;
        private Time c;

        public LocalTime getA() {
            return a;
        }

        public void setA(final LocalTime a) {
            this.a = a;
        }

        public LocalTime getB() {
            return b;
        }

        public void setB(final LocalTime b) {
            this.b = b;
        }

        public Time getC() {
            return c;
        }

        public void setC(final Time c) {
            this.c = c;
        }
    }

    public static class Host {
        private String v;

        public String getV() {
            return v;
        }

        public void setV(final String v) {
            this.v = v;
        }
    }

    public static class Clock {
        private OffsetTime v;

        public OffsetTime getV() {
            return v;
        }

        public void setV(final OffsetTime v) {
            this.v = v;
        }
    }

    public static class DateParts {
        private LocalDateTime local;
        private Instant instant;
        private ZonedDateTime zoned;
        private OffsetDateTime offset;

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
    }

    public static class DayParts {
        private java.time.LocalDate day;
        private Date date;

        public java.time.LocalDate getDay() {
            return day;
        }

        public void setDay(final java.time.LocalDate day) {
            this.day = day;
        }

        public Date getDate() {
            return date;
        }

        public void setDate(final Date date) {
            this.date = date;
        }
    }

    public static class DayHolder {
        private DayParts nested;

        public DayParts getNested() {
            return nested;
        }

        public void setNested(final DayParts nested) {
            this.nested = nested;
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

        public String getV() {
            return v;
        }

        public void setV(final String v) {
            this.v = v;
        }
    }

    public static class TextHolder {
        private Text nested;

        public Text getNested() {
            return nested;
        }

        public void setNested(final Text nested) {
            this.nested = nested;
        }
    }

    public static class BlobTargets {
        public Long l;
        public int i;
        public UUID u;
        public Date d;
        public Map<String, Object> m;
        public String[] sa;
        public java.util.Optional<String> os;
        public CharSequence cs;
        public Object o;
        public List<Object> lo;
        public byte[] b;
        public String s;
    }

    public static class LongHolder {
        private Long value;

        public Long getValue() {
            return value;
        }

        public void setValue(final Long value) {
            this.value = value;
        }
    }

    public static class TypedBoxHolder {
        public example.cassandra.BlobFixtures.TypedBox box;
        public List<example.cassandra.BlobFixtures.TypedBox> boxes;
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

    public static class ExtendedBlobTargets {
        public Object[] objects;
        public Comparable<?> comparable;
        public Serializable serializable;
        public Byte[] boxedBytes;
        public Thread.State state;
        public Person person;
    }

    public static class TextBoxHolder {
        public example.cassandra.BlobFixtures.TextBox box;
    }

    public static class TextBuilders {
        public StringBuilder builder;
        public StringBuffer buffer;
    }

    public static class BlobText {
        private String s;
        private java.util.Optional<String> o;
        private List<String> l;
        private byte[] b;
        private ByteBuffer buffer;

        public String getS() {
            return s;
        }

        public void setS(final String s) {
            this.s = s;
        }

        public java.util.Optional<String> getO() {
            return o;
        }

        public void setO(final java.util.Optional<String> o) {
            this.o = o;
        }

        public List<String> getL() {
            return l;
        }

        public void setL(final List<String> l) {
            this.l = l;
        }

        public byte[] getB() {
            return b;
        }

        public void setB(final byte[] b) {
            this.b = b;
        }

        public ByteBuffer getBuffer() {
            return buffer;
        }

        public void setBuffer(final ByteBuffer buffer) {
            this.buffer = buffer;
        }
    }

    public static class Texts {
        private String s;
        private Optional<String> os;
        private StringBuilder sb;
        private StringBuffer sbuf;
        private CharSequence cs;
        private Holder<String> hs;
        private List<String> ls;
        private Comparable<String> cmp;
        private Serializable ser;
        private Object obj;
        private Map<String, String> ms;
        private ByteBuffer bb;
        private List<ByteBuffer> lbb;
        private Optional<ByteBuffer> obb;
        private ByteBuffer[] abb;
        private Set<ByteBuffer> sbb;
        private Map<ByteBuffer, String> mbb;
        private List<Set<ByteBuffer>> lsbb;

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

        public StringBuffer getSbuf() {
            return sbuf;
        }

        public void setSbuf(final StringBuffer sbuf) {
            this.sbuf = sbuf;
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

        public Comparable<String> getCmp() {
            return cmp;
        }

        public void setCmp(final Comparable<String> cmp) {
            this.cmp = cmp;
        }

        public Serializable getSer() {
            return ser;
        }

        public void setSer(final Serializable ser) {
            this.ser = ser;
        }

        public Object getObj() {
            return obj;
        }

        public void setObj(final Object obj) {
            this.obj = obj;
        }

        public Map<String, String> getMs() {
            return ms;
        }

        public void setMs(final Map<String, String> ms) {
            this.ms = ms;
        }

        public ByteBuffer getBb() {
            return bb;
        }

        public void setBb(final ByteBuffer bb) {
            this.bb = bb;
        }

        public List<ByteBuffer> getLbb() {
            return lbb;
        }

        public void setLbb(final List<ByteBuffer> lbb) {
            this.lbb = lbb;
        }

        public Optional<ByteBuffer> getObb() {
            return obb;
        }

        public void setObb(final Optional<ByteBuffer> obb) {
            this.obb = obb;
        }

        public ByteBuffer[] getAbb() {
            return abb;
        }

        public void setAbb(final ByteBuffer[] abb) {
            this.abb = abb;
        }

        public Set<ByteBuffer> getSbb() {
            return sbb;
        }

        public void setSbb(final Set<ByteBuffer> sbb) {
            this.sbb = sbb;
        }

        public Map<ByteBuffer, String> getMbb() {
            return mbb;
        }

        public void setMbb(final Map<ByteBuffer, String> mbb) {
            this.mbb = mbb;
        }

        public List<Set<ByteBuffer>> getLsbb() {
            return lsbb;
        }

        public void setLsbb(final List<Set<ByteBuffer>> lsbb) {
            this.lsbb = lsbb;
        }
    }

    @SuppressWarnings("rawtypes")
    public static class EdgeScalarBean {
        private ByteBuffer bb;
        private String text;
        private Integer intVal;
        private java.util.Optional rawOpt;
        private Set<KeyNumBean> keyNumBeans;

        public ByteBuffer getBb() {
            return bb;
        }

        public void setBb(final ByteBuffer bb) {
            this.bb = bb;
        }

        public String getText() {
            return text;
        }

        public void setText(final String text) {
            this.text = text;
        }

        public Integer getIntVal() {
            return intVal;
        }

        public void setIntVal(final Integer intVal) {
            this.intVal = intVal;
        }

        public java.util.Optional getRawOpt() {
            return rawOpt;
        }

        public void setRawOpt(final java.util.Optional rawOpt) {
            this.rawOpt = rawOpt;
        }

        public Set<KeyNumBean> getKeyNumBeans() {
            return keyNumBeans;
        }

        public void setKeyNumBeans(final Set<KeyNumBean> keyNumBeans) {
            this.keyNumBeans = keyNumBeans;
        }
    }

    public static class KeyNumBean {
        private Number num;

        public Number getNum() {
            return num;
        }

        public void setNum(final Number num) {
            this.num = num;
        }
    }
}
