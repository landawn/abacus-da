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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.Serializable;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.sql.Time;
import java.text.SimpleDateFormat;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Date;
import java.util.List;
import java.util.ListIterator;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.context.DriverContext;
import com.datastax.oss.driver.api.core.cql.AsyncResultSet;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.detach.AttachmentPoint;
import com.datastax.oss.driver.api.core.type.DataType;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.UserDefinedType;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.internal.core.type.DefaultUserDefinedType;
import com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry;
import com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.Fixture;
import com.landawn.abacus.exception.DuplicateResultException;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.u.Nullable;
import com.landawn.abacus.util.u.Optional;
import com.landawn.abacus.util.u.OptionalBoolean;
import com.landawn.abacus.util.u.OptionalInt;
import com.landawn.abacus.util.u.OptionalLong;

/**
 * Unit tests for driver 4 scalar value mapping: primitive defaults vs. wrapper nulls,
 * Optional-like empty defaults, strict boolean reads, temporal (date/time/timestamp/sql.Time)
 * conversions, inet-to-text conversions, and nested-path scalar property conversion.
 */
class CassandraScalarMappingTest {

    private static final String QUERY = "SELECT value FROM nullable_values";
    private static final String UPDATE = "UPDATE events SET v = ? WHERE id = 1";
    private static final Instant INSTANT = Instant.parse("2023-11-14T22:13:20.123Z");
    private static final LocalDate DATE = LocalDate.of(2023, 11, 14);
    private static final byte[] BYTES = { 1, 2, 3 };

    // ---- Primitive defaults, wrapper nulls, and Optional-like empty defaults ----

    @ParameterizedTest(name = "{0} and {1}")
    @MethodSource("scalarTypes")
    void listsAndStreamsDistinguishPrimitiveDefaultsFromWrapperNulls(final Class<?> primitiveType, final Class<?> boxedType, final Object value,
            final Object defaultValue) throws Exception {
        final List<Object> values = Arrays.asList(null, value, null, defaultValue, null);
        final Object[] textValues = values.stream().map(element -> element == null ? null : element.toString()).toArray();

        try (ScalarFixture fixture = new ScalarFixture()) {
            for (final Class<?> target : List.of(primitiveType, boxedType)) {
                final List<Object> expected = target.isPrimitive() ? List.of(defaultValue, value, defaultValue, defaultValue, defaultValue) : values;
                assertEquals(target.isPrimitive() ? List.of(defaultValue, defaultValue) : Arrays.asList(null, null),
                        CassandraExecutor.toList(result(null, null), target));

                for (final Object[] input : List.of(values.toArray(), textValues)) {
                    assertEquals(expected, CassandraExecutor.toList(result(input), target));
                    stubQuery(fixture, input);

                    assertEquals(expected, fixture.executor.list(target, QUERY));
                    assertEquals(expected, fixture.executor.async().list(target, QUERY).get(5, TimeUnit.SECONDS));
                    try (var stream = fixture.executor.stream(target, QUERY)) {
                        assertEquals(expected, stream.toList());
                    }
                    try (var stream = fixture.executor.stream(target, fixture.bound)) {
                        assertEquals(expected, stream.toList());
                    }
                    try (var stream = fixture.executor.async().stream(target, QUERY).get(5, TimeUnit.SECONDS)) {
                        assertEquals(expected, stream.toList());
                    }
                    try (var stream = fixture.executor.async().stream(target, fixture.bound).get(5, TimeUnit.SECONDS)) {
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
        try (ScalarFixture fixture = new ScalarFixture()) {
            stubQuery(fixture, (Object) null);

            final Row nullRow = singleColumnRows(valueColumns(), (Object) null).getFirst();
            assertEquals(defaultValue, fixture.executor.readFirstColumn(nullRow, primitiveType));
            assertNull(fixture.executor.readFirstColumn(nullRow, boxedType));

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
        try (ScalarFixture fixture = new ScalarFixture()) {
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
        try (ScalarFixture fixture = new ScalarFixture()) {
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
        try (ScalarFixture fixture = new ScalarFixture()) {
            stubQuery(fixture);

            for (final Class<?> target : List.of(primitiveType, boxedType)) {
                assertTrue(CassandraExecutor.toList(result(), target).isEmpty());
                assertTrue(fixture.executor.list(target, QUERY).isEmpty());
                assertTrue(fixture.executor.async().list(target, QUERY).get(5, TimeUnit.SECONDS).isEmpty());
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
                try (var stream = fixture.executor.stream(target, fixture.bound)) {
                    assertTrue(stream.toList().isEmpty());
                }
                try (var stream = fixture.executor.async().stream(target, QUERY).get(5, TimeUnit.SECONDS)) {
                    assertTrue(stream.toList().isEmpty());
                }
                try (var stream = fixture.executor.async().stream(target, fixture.bound).get(5, TimeUnit.SECONDS)) {
                    assertTrue(stream.toList().isEmpty());
                }
            }
        }
    }

    @ParameterizedTest(name = "{0} and {1}")
    @MethodSource("scalarTypes")
    void findFirstDistinguishesPrimitiveDefaultsFromWrapperNulls(final Class<?> primitiveType, final Class<?> boxedType, final Object value,
            final Object defaultValue) throws Exception {
        try (ScalarFixture fixture = new ScalarFixture()) {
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
    void fetchOnlyOneAndAsyncGetReachSameNullDefaults(final Class<?> primitiveType, final Class<?> boxedType, final Object value, final Object defaultValue) {
        try (ScalarFixture fixture = new ScalarFixture()) {
            assertAll(() -> assertEquals(defaultValue, fixture.executor.fetchOnlyOne(primitiveType, result((Object) null))),
                    () -> assertNull(fixture.executor.fetchOnlyOne(boxedType, result((Object) null))),
                    () -> assertNull(fixture.executor.fetchOnlyOne(primitiveType, result())),
                    () -> assertEquals(value, fixture.executor.fetchOnlyOne(primitiveType, result(value))),
                    () -> assertEquals(value, fixture.executor.fetchOnlyOne(boxedType, result(value))),
                    () -> assertThrows(DuplicateResultException.class, () -> fixture.executor.fetchOnlyOne(boxedType, result(value, value))));
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("optionalLikeTypes")
    void optionalLikeTargetsReadNullAsEmptyOnEveryEntryPoint(final Class<?> optionalType, final Object empty) throws Exception {
        try (ScalarFixture fixture = new ScalarFixture()) {
            stubQuery(fixture, null, null);

            assertAll(() -> assertEquals(empty, fixture.executor.findFirst(optionalType, QUERY).get()),
                    () -> assertEquals(empty, fixture.executor.async().findFirst(optionalType, QUERY).get(5, TimeUnit.SECONDS).get()),
                    () -> assertEquals(empty, fixture.executor.queryForSingleValue(optionalType, QUERY).get()),
                    () -> assertEquals(empty, fixture.executor.queryForSingleNonNull(optionalType, QUERY).get()),
                    () -> assertEquals(List.of(empty, empty), fixture.executor.list(optionalType, QUERY)),
                    () -> assertEquals(List.of(empty, empty), fixture.executor.async().list(optionalType, QUERY).get(5, TimeUnit.SECONDS)),
                    () -> assertEquals(List.of(empty, empty), CassandraExecutor.toList(result(null, null), optionalType)),
                    () -> assertEquals(empty, fixture.executor.fetchOnlyOne(optionalType, result((Object) null))), () -> {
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
    void optionalLikeDefaultsStillApplyAfterAssignableValue(final Class<?> optionalType, final Object empty) throws Exception {
        try (ScalarFixture fixture = new ScalarFixture()) {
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

        try (ScalarFixture fixture = new ScalarFixture()) {
            when(fixture.session.execute(any(Statement.class))).thenAnswer(inv -> nullRowResultSet(names));
            when(fixture.session.executeAsync(any(Statement.class))).thenAnswer(inv -> CompletableFuture.completedFuture(nullRowPage(names)));

            final List<NullDefaultsBean> read = new ArrayList<>();
            read.add(fixture.executor.findFirst(NullDefaultsBean.class, QUERY).get());
            read.add(fixture.executor.async().findFirst(NullDefaultsBean.class, QUERY).get(5, TimeUnit.SECONDS).get());
            read.add(fixture.executor.async().gett(NullDefaultsBean.class, List.of("intValue"), Filters.expr("id = 1")).get(5, TimeUnit.SECONDS));
            read.add(fixture.executor.async().get(NullDefaultsBean.class, List.of("intValue"), Filters.expr("id = 1")).get(5, TimeUnit.SECONDS).get());
            read.add(fixture.executor.list(NullDefaultsBean.class, QUERY).getFirst());
            read.add(fixture.executor.async().list(NullDefaultsBean.class, QUERY).get(5, TimeUnit.SECONDS).getFirst());
            read.add(fixture.executor.query(NullDefaultsBean.class, QUERY).getRow(0, NullDefaultsBean.class));
            read.add(fixture.executor.fetchOnlyOne(NullDefaultsBean.class, nullRowResultSet(names)));
            read.add(CassandraExecutor.toEntity(nullRowResultSet(names).one(), NullDefaultsBean.class));
            try (var stream = fixture.executor.stream(NullDefaultsBean.class, QUERY)) {
                read.add(stream.first().get());
            }
            try (var stream = fixture.executor.async().stream(NullDefaultsBean.class, QUERY).get(5, TimeUnit.SECONDS)) {
                read.add(stream.first().get());
            }

            assertEquals(11, read.size());
            for (final NullDefaultsBean bean : read) {
                assertAll(() -> assertEquals(0, bean.getIntValue()), () -> assertEquals(0L, bean.getLongValue()), () -> assertFalse(bean.isBooleanValue()),
                        () -> assertNull(bean.getBoxedValue()), () -> assertEquals(Optional.empty(), bean.getOptionalValue()),
                        () -> assertEquals(Nullable.empty(), bean.getNullableValue()), () -> assertEquals(OptionalInt.empty(), bean.getOptionalIntValue()));
            }
        }
    }

    @Test
    void nullSingleColumnReadsFallThroughConvertValueToNullDefaults() {
        assertAll(() -> assertEquals(Arrays.asList((byte[]) null), CassandraExecutor.toList(rows(DataTypes.INT, (Object) null), byte[].class)),
                () -> assertEquals(Arrays.asList((LocalDateTime) null), CassandraExecutor.toList(rows(DataTypes.INT, (Object) null), LocalDateTime.class)),
                () -> assertEquals(Arrays.asList((ZonedDateTime) null), CassandraExecutor.toList(rows(DataTypes.INT, (Object) null), ZonedDateTime.class)),
                () -> assertEquals(Arrays.asList((OffsetDateTime) null), CassandraExecutor.toList(rows(DataTypes.INT, (Object) null), OffsetDateTime.class)),
                () -> assertArrayEquals(BYTES, CassandraExecutor.toList(rows(DataTypes.BLOB, ByteBuffer.wrap(BYTES)), byte[].class).get(0)),
                () -> assertEquals(LocalDateTime.ofInstant(Instant.EPOCH, ZoneId.systemDefault()),
                        CassandraExecutor.toList(rows(DataTypes.TIMESTAMP, Instant.EPOCH), LocalDateTime.class).get(0)),
                () -> assertEquals(Instant.EPOCH.atZone(ZoneId.systemDefault()),
                        CassandraExecutor.toList(rows(DataTypes.TIMESTAMP, Instant.EPOCH), ZonedDateTime.class).get(0)),
                () -> assertEquals(Instant.EPOCH.atOffset(ZoneId.systemDefault().getRules().getOffset(Instant.EPOCH)),
                        CassandraExecutor.toList(rows(DataTypes.TIMESTAMP, Instant.EPOCH), OffsetDateTime.class).get(0)));
    }

    // ---- Strict boolean reads & primitive decodeValue error handling ----

    @Test
    void booleanReadsFollowStrictConversionRuleOnEverySyncEntryPoint() {
        try (ScalarFixture fixture = new ScalarFixture()) {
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
                    () -> assertFalse(CassandraExecutor.toEntity(result((Object) null).one(), PrimitiveFlag.class).isValue()));
        }
    }

    @Test
    void jsonContainerTextIntoPrimitiveIsConversionErrorNotClassCast() throws Exception {
        final Method decode = CassandraExecutor.class.getDeclaredMethod("decodeValue", Object.class, Class.class);
        decode.setAccessible(true);
        for (final Object[] c : new Object[][] { { "[1]", int.class }, { "[1]", long.class }, { "[1.5]", double.class }, { "[true]", boolean.class },
                { "{\"a\":1}", int.class }, { "[1]", Integer.class }, { "[\"a\"]", char.class }, { "[1]", byte.class }, { "[1]", String.class },
                { "[1,2]", int[].class } }) {
            try {
                final Object v = decode.invoke(null, c[0], c[1]);
                assertTrue(c[1] == String.class || c[1] == int[].class, c[0] + " -> " + c[1] + " = " + v);
            } catch (final InvocationTargetException e) {
                assertFalse(e.getCause() instanceof ClassCastException, String.valueOf(e.getCause()));
                assertTrue(c[1] != String.class && c[1] != int[].class, String.valueOf(e.getCause()));
            }
        }
    }

    // ---- Temporal (time, date, timestamp, sql.Time) conversions ----

    @Test
    void timeColumnReadsIntoEverySupportedTargetAndSqlTimeWithMilliseconds() {
        final LocalTime time = LocalTime.of(1, 2, 3);
        final LocalDateTime onEpoch = LocalDate.EPOCH.atTime(time);
        final ZonedDateTime zoned = onEpoch.atZone(ZoneId.systemDefault());
        final OffsetTime expectedOffsetTime = time.atOffset(ZoneId.systemDefault().getRules().getOffset(onEpoch));

        assertAll(() -> assertSame(time, CassandraExecutor.toList(rows(DataTypes.TIME, time), LocalTime.class).get(0)),
                () -> assertEquals(Time.valueOf(time), CassandraExecutor.toList(rows(DataTypes.TIME, time), Time.class).get(0)),
                () -> assertEquals(onEpoch, CassandraExecutor.toList(rows(DataTypes.TIME, time), LocalDateTime.class).get(0)),
                () -> assertEquals(expectedOffsetTime, CassandraExecutor.toList(rows(DataTypes.TIME, time), OffsetTime.class).get(0)),
                () -> assertEquals(zoned, CassandraExecutor.toList(rows(DataTypes.TIME, time), ZonedDateTime.class).get(0)),
                () -> assertEquals(zoned.toOffsetDateTime(), CassandraExecutor.toList(rows(DataTypes.TIME, time), OffsetDateTime.class).get(0)),
                () -> assertEquals(zoned.toInstant(), CassandraExecutor.toList(rows(DataTypes.TIME, time), Instant.class).get(0)),
                () -> assertEquals(zoned.toInstant(), CassandraExecutor.toList(rows(DataTypes.TIME, time), Date.class).get(0).toInstant()),
                () -> assertEquals(zoned.toInstant(), CassandraExecutor.toList(rows(DataTypes.TIME, time), Calendar.class).get(0).toInstant()),
                () -> assertEquals("01:02:03", CassandraExecutor.toList(rows(DataTypes.TIME, time), String.class).get(0)));

        final LocalTime withMillis = LocalTime.of(1, 2, 3, 456_000_000);
        final Time expectedSqlTime = Time.valueOf(withMillis);
        expectedSqlTime.setTime(expectedSqlTime.getTime() + 456);
        final Time actualSqlTime = CassandraExecutor.convertValue(withMillis, Time.class);
        assertEquals(expectedSqlTime.getTime(), actualSqlTime.getTime());
        assertEquals(expectedSqlTime, actualSqlTime);

        try (ScalarFixture fixture = new ScalarFixture()) {
            when(fixture.session.execute(any(Statement.class))).thenAnswer(inv -> rows(DataTypes.TIME, time));
            assertSame(time, fixture.executor.queryForSingleNonNull(LocalTime.class, "SELECT v FROM line_rows").get());
            assertEquals(expectedOffsetTime, fixture.executor.queryForSingleNonNull(OffsetTime.class, "SELECT v FROM line_rows").get());
            assertEquals(zoned.toOffsetDateTime(), fixture.executor.queryForSingleNonNull(OffsetDateTime.class, "SELECT v FROM line_rows").get());
        }
    }

    @Test
    void timeColumnWithFractionalSecondsAndWholeMinutesReadsIntoSqlTimeOnEveryPath() {
        final UserDefinedType timeUdt = fieldType("t", DataTypes.TIME);
        @SuppressWarnings("rawtypes")
        final CassandraExecutor.UDTCodec<Map> mapCodec = CassandraExecutor.UDTCodec.create(timeUdt, Map.class);
        final CassandraExecutor.UDTCodec<SqlTimeBean> beanCodec = CassandraExecutor.UDTCodec.create(timeUdt, SqlTimeBean.class);

        try (ScalarFixture fixture = new ScalarFixture()) {
            for (final LocalTime localTime : List.of(LocalTime.of(1, 2, 3, 456_789_000), LocalTime.MIDNIGHT, LocalTime.NOON, LocalTime.MAX,
                    LocalTime.of(1, 2, 3))) {
                final long expected = Time.valueOf(localTime.withNano(0)).getTime() + localTime.getNano() / 1_000_000;
                final ResultSet rs = rows(new String[] { "t" }, DataTypes.TIME, new Object[][] { { localTime } });
                final Row row = rs.one();
                when(fixture.session.execute(any(Statement.class)))
                        .thenAnswer(inv -> rows(new String[] { "t" }, DataTypes.TIME, new Object[][] { { localTime } }));

                assertEquals(expected, CassandraExecutor.toEntity(row, SqlTimeBean.class).getT().getTime(), localTime::toString);
                assertEquals(expected,
                        CassandraExecutor.toList(rows(new String[] { "t" }, DataTypes.TIME, new Object[][] { { localTime } }), Time.class).get(0).getTime(),
                        localTime::toString);
                assertEquals(expected,
                        CassandraExecutor.toList(rows(new String[] { "t" }, DataTypes.TIME, new Object[][] { { localTime } }), Time[].class).get(0)[0]
                                .getTime(),
                        localTime::toString);
                assertEquals(expected,
                        fixture.executor.fetchOnlyOne(Time.class, rows(new String[] { "t" }, DataTypes.TIME, new Object[][] { { localTime } })).getTime(),
                        localTime::toString);
                assertEquals(expected,
                        fixture.executor.fetchOnlyOne(Time[].class, rows(new String[] { "t" }, DataTypes.TIME, new Object[][] { { localTime } }))[0].getTime(),
                        localTime::toString);
                assertEquals(expected,
                        ((Time) CassandraExecutor.extractData(rows(new String[] { "t" }, DataTypes.TIME, new Object[][] { { localTime } }), SqlTimeBean.class)
                                .getColumn("t")
                                .get(0)).getTime(),
                        localTime::toString);
                assertEquals(expected, fixture.executor.readFirstColumn(row, Time.class).getTime(), localTime::toString);
                assertEquals(expected, fixture.executor.queryForSingleValue(Time.class, "SELECT t FROM times").get().getTime(), localTime::toString);
                assertEquals(expected, beanCodec.decode(mapCodec.encode(Map.of("t", localTime), ProtocolVersion.V4), ProtocolVersion.V4).getT().getTime(),
                        localTime::toString);
                assertSame(localTime,
                        CassandraExecutor.toList(rows(new String[] { "t" }, DataTypes.TIME, new Object[][] { { localTime } }), LocalTime.class).get(0));
            }

            final LocalTime fractional = LocalTime.of(1, 2, 3, 456_789_000);
            final LocalTime wholeMinute = LocalTime.of(12, 30);
            final SimpleDateFormat fmt = new SimpleDateFormat("HH:mm:ss.SSS");
            final List<String> expectedWithNull = Arrays.asList(null, "01:02:03.456", "00:00:00.000", "12:30:00.000");

            when(fixture.session.execute(any(Statement.class))).thenAnswer(inv -> rows(DataTypes.TIME, null, fractional, LocalTime.MIDNIGHT, wholeMinute));
            assertEquals(expectedWithNull,
                    CassandraExecutor.toList(rows(DataTypes.TIME, null, fractional, LocalTime.MIDNIGHT, wholeMinute), Time.class)
                            .stream()
                            .map(t -> t == null ? null : fmt.format(t))
                            .toList());
            assertEquals(expectedWithNull,
                    fixture.executor.list(Time.class, "SELECT t FROM times").stream().map(t -> t == null ? null : fmt.format(t)).toList());
            assertEquals(expectedWithNull, fixture.executor.stream(Time.class, "SELECT t FROM times").map(t -> t == null ? null : fmt.format(t)).toList());

            when(fixture.session.execute(any(Statement.class))).thenAnswer(inv -> rows(DataTypes.TIME, fractional, wholeMinute));
            assertEquals("01:02:03.456", fmt.format(fixture.executor.findFirst(Time.class, "SELECT t FROM times").get()));
            assertEquals("01:02:03.456", fmt.format(fixture.executor.queryForSingleNonNull(Time.class, "SELECT t FROM times").get()));
            assertEquals(List.of("01:02:03.456", "12:30:00.000"), fixture.executor.list(Time.class, "SELECT t FROM times").stream().map(fmt::format).toList());
        }
    }

    @Test
    void timestampColumnsReadIntoLocalDateTimeZonedAndOffsetTargetsInJvmDefaultZone() {
        final ZoneId zone = ZoneId.systemDefault();
        final LocalDateTime expectedLocal = LocalDateTime.ofInstant(INSTANT, zone);
        final ZonedDateTime expectedZoned = INSTANT.atZone(zone);
        final OffsetDateTime expectedOffset = OffsetDateTime.ofInstant(INSTANT, zone);
        final LocalDate expectedDate = LocalDate.ofInstant(INSTANT, zone);
        final LocalTime expectedTime = LocalTime.ofInstant(INSTANT, zone);
        final OffsetTime expectedOffsetTime = OffsetTime.ofInstant(INSTANT, zone);

        try (ScalarFixture fixture = new ScalarFixture()) {
            when(fixture.session.execute(any(Statement.class)))
                    .thenAnswer(inv -> rows(new String[] { "ts" }, DataTypes.TIMESTAMP, new Object[][] { { INSTANT }, { INSTANT } }));

            assertAll(() -> assertEquals(expectedLocal, fixture.executor.findFirst(LocalDateTime.class, QUERY).get()),
                    () -> assertEquals(expectedLocal, fixture.executor.queryForSingleValue(LocalDateTime.class, QUERY).get()),
                    () -> assertEquals(expectedLocal, fixture.executor.queryForSingleNonNull(LocalDateTime.class, QUERY).get()),
                    () -> assertEquals(List.of(expectedLocal, expectedLocal), fixture.executor.list(LocalDateTime.class, QUERY)),
                    () -> assertEquals(List.of(expectedLocal, expectedLocal),
                            CassandraExecutor.toList(rows(DataTypes.TIMESTAMP, INSTANT, INSTANT), LocalDateTime.class)),
                    () -> {
                        try (var stream = fixture.executor.stream(LocalDateTime.class, QUERY)) {
                            assertEquals(List.of(expectedLocal, expectedLocal), stream.toList());
                        }
                    }, () -> assertEquals(expectedLocal, fixture.executor.findFirst(EventBean.class, QUERY).get().getTs()),
                    () -> assertEquals(expectedLocal,
                            CassandraExecutor.toEntity(rows(new String[] { "ts" }, DataTypes.TIMESTAMP, new Object[][] { { INSTANT } }).one(), EventBean.class)
                                    .getTs()),
                    () -> assertEquals(List.of(expectedLocal, expectedLocal),
                            CassandraExecutor
                                    .extractData(rows(new String[] { "ts" }, DataTypes.TIMESTAMP, new Object[][] { { INSTANT }, { INSTANT } }), EventBean.class)
                                    .getColumn("ts")),
                    () -> assertEquals(expectedLocal, fixture.executor.query(EventBean.class, QUERY).getRow(0, EventBean.class).getTs()),
                    () -> assertEquals(Date.from(INSTANT), fixture.executor.findFirst(Date.class, QUERY).get()),
                    () -> assertEquals(INSTANT.toEpochMilli(), fixture.executor.findFirst(Long.class, QUERY).get()),
                    () -> assertEquals(expectedZoned, fixture.executor.findFirst(ZonedDateTime.class, QUERY).get()),
                    () -> assertEquals(expectedOffset, fixture.executor.findFirst(OffsetDateTime.class, QUERY).get()),
                    () -> assertEquals(List.of(expectedZoned, expectedZoned), fixture.executor.list(ZonedDateTime.class, QUERY)),
                    () -> assertEquals(List.of(expectedOffset, expectedOffset), fixture.executor.list(OffsetDateTime.class, QUERY)),
                    () -> assertEquals(List.of(expectedZoned, expectedZoned),
                            CassandraExecutor.toList(rows(DataTypes.TIMESTAMP, INSTANT, INSTANT), ZonedDateTime.class)),
                    () -> assertEquals(expectedDate, fixture.executor.findFirst(LocalDate.class, QUERY).get()),
                    () -> assertEquals(expectedTime, fixture.executor.findFirst(LocalTime.class, QUERY).get()),
                    () -> assertEquals(expectedOffsetTime, fixture.executor.findFirst(OffsetTime.class, QUERY).get()),
                    () -> assertEquals(expectedDate, fixture.executor.queryForSingleValue(LocalDate.class, QUERY).get()),
                    () -> assertEquals(expectedTime, fixture.executor.queryForSingleNonNull(LocalTime.class, QUERY).get()),
                    () -> assertEquals(List.of(expectedDate, expectedDate), fixture.executor.list(LocalDate.class, QUERY)),
                    () -> assertEquals(List.of(expectedTime, expectedTime),
                            CassandraExecutor.toList(rows(DataTypes.TIMESTAMP, INSTANT, INSTANT), LocalTime.class)),
                    () -> {
                        try (var stream = fixture.executor.stream(OffsetTime.class, QUERY)) {
                            assertEquals(List.of(expectedOffsetTime, expectedOffsetTime), stream.toList());
                        }
                    }, () -> assertEquals(expectedDate, fixture.executor.findFirst(LocalDate[].class, QUERY).get()[0]),
                    () -> assertEquals(N.convert(Date.from(INSTANT), LocalDate.class), expectedDate),
                    () -> assertEquals(N.convert(Date.from(INSTANT), LocalTime.class), expectedTime));

            final ResultSet zonedRows = rows(new String[] { "zoned", "offset" }, DataTypes.TIMESTAMP,
                    new Object[][] { { INSTANT, INSTANT }, { INSTANT, INSTANT } });
            final ZonedEventBean zonedBean = CassandraExecutor.toEntity(zonedRows.one(), ZonedEventBean.class);
            assertAll(() -> assertEquals(expectedZoned, zonedBean.getZoned()), () -> assertEquals(expectedOffset, zonedBean.getOffset()),
                    () -> assertEquals(List.of(expectedZoned, expectedZoned),
                            CassandraExecutor
                                    .extractData(rows(new String[] { "zoned", "offset" }, DataTypes.TIMESTAMP,
                                            new Object[][] { { INSTANT, INSTANT }, { INSTANT, INSTANT } }), ZonedEventBean.class)
                                    .getColumn("zoned")),
                    () -> assertEquals(List.of(expectedOffset, expectedOffset), CassandraExecutor.extractData(
                            rows(new String[] { "zoned", "offset" }, DataTypes.TIMESTAMP, new Object[][] { { INSTANT, INSTANT }, { INSTANT, INSTANT } }),
                            ZonedEventBean.class).getColumn("offset")));

            final ResultSet timePartsRs = rows(new String[] { "day", "clock", "offset_clock" }, DataTypes.TIMESTAMP,
                    new Object[][] { { INSTANT, INSTANT, INSTANT }, { INSTANT, INSTANT, INSTANT } });
            final TimePartsBean parts = CassandraExecutor.toEntity(timePartsRs.one(), TimePartsBean.class);
            assertAll(() -> assertEquals(expectedDate, parts.getDay()), () -> assertEquals(expectedTime, parts.getClock()),
                    () -> assertEquals(expectedOffsetTime, parts.getOffsetClock()),
                    () -> assertEquals(List.of(expectedDate, expectedDate),
                            CassandraExecutor
                                    .extractData(rows(new String[] { "day", "clock", "offset_clock" }, DataTypes.TIMESTAMP,
                                            new Object[][] { { INSTANT, INSTANT, INSTANT }, { INSTANT, INSTANT, INSTANT } }), TimePartsBean.class)
                                    .getColumn("day")),
                    () -> assertEquals(List.of(expectedOffsetTime),
                            CassandraExecutor.extractData(rows(new String[] { "day", "clock", "offset_clock" }, DataTypes.TIMESTAMP,
                                    new Object[][] { { INSTANT, INSTANT, INSTANT } }), TimePartsBean.class).getColumn("offset_clock")),
                    () -> assertEquals(expectedTime, CassandraExecutor.toList(
                            rows(new String[] { "day", "clock", "offset_clock" }, DataTypes.TIMESTAMP, new Object[][] { { INSTANT, INSTANT, INSTANT } }),
                            TimePartsBean.class).get(0).getClock()));
        }
    }

    @Test
    void dateColumnsReadAsStartOfDayAndLocalDateBindsToTimestampAsStartOfDay() {
        final ZonedDateTime startOfDay = DATE.atStartOfDay(ZoneId.systemDefault());

        try (ScalarFixture fixture = new ScalarFixture()) {
            when(fixture.session.execute(any(Statement.class))).thenAnswer(inv -> rows(DataTypes.DATE, DATE, DATE));

            assertAll(() -> assertEquals(DATE.atStartOfDay(), fixture.executor.findFirst(LocalDateTime.class, QUERY).get()),
                    () -> assertEquals(startOfDay.toInstant(), fixture.executor.findFirst(Instant.class, QUERY).get()),
                    () -> assertEquals(startOfDay, fixture.executor.queryForSingleValue(ZonedDateTime.class, QUERY).get()),
                    () -> assertEquals(startOfDay.toOffsetDateTime(), fixture.executor.queryForSingleNonNull(OffsetDateTime.class, QUERY).get()),
                    () -> assertEquals(List.of(DATE.atStartOfDay(), DATE.atStartOfDay()), fixture.executor.list(LocalDateTime.class, QUERY)),
                    () -> assertEquals(List.of(startOfDay.toInstant(), startOfDay.toInstant()),
                            CassandraExecutor.toList(rows(DataTypes.DATE, DATE, DATE), Instant.class)),
                    () -> assertEquals(startOfDay.toInstant(), fixture.executor.findFirst(Date.class, QUERY).get().toInstant()), () -> {
                        final DatePartsBean bean = CassandraExecutor.toEntity(
                                rows(new String[] { "local", "instant", "zoned", "offset" }, DataTypes.DATE, new Object[][] { { DATE, DATE, DATE, DATE } })
                                        .one(),
                                DatePartsBean.class);
                        assertEquals(DATE.atStartOfDay(), bean.getLocal());
                        assertEquals(startOfDay.toInstant(), bean.getInstant());
                        assertEquals(startOfDay, bean.getZoned());
                        assertEquals(startOfDay.toOffsetDateTime(), bean.getOffset());
                    },
                    () -> assertEquals(List.of(startOfDay.toInstant()),
                            CassandraExecutor
                                    .extractData(rows(new String[] { "local", "instant", "zoned", "offset" }, DataTypes.DATE,
                                            new Object[][] { { DATE, DATE, DATE, DATE } }), DatePartsBean.class)
                                    .getColumn("instant")),
                    () -> assertEquals(List.of(startOfDay),
                            CassandraExecutor
                                    .extractData(rows(new String[] { "local", "instant", "zoned", "offset" }, DataTypes.DATE,
                                            new Object[][] { { DATE, DATE, DATE, DATE } }), DatePartsBean.class)
                                    .getColumn("zoned")));
        }

        final Instant expected = startOfDay.toInstant();
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "v" }, DataTypes.TIMESTAMP)) {
            assertAll(() -> assertEquals(expected, assertInstanceOf(Instant.class, fixture.bind(UPDATE, DATE)[0])),
                    () -> assertEquals(expected, fixture.bind(UPDATE, List.of(DATE))[0]),
                    () -> assertEquals(expected, fixture.bind(UPDATE, N.asMap("v", DATE))[0]),
                    () -> assertEquals(N.convert(DATE, Date.class).toInstant(), expected));
        }
    }

    @Test
    void jdbcDatesKeepTheDriversEpochDayAcrossTheGregorianCutover() {
        for (final LocalDate day : List.of(LocalDate.of(1, 1, 1), LocalDate.of(1582, 10, 10), LocalDate.of(1582, 10, 15), DATE)) {
            final long expected = day.atStartOfDay(ZoneId.systemDefault()).toInstant().toEpochMilli();
            assertEquals(expected, CassandraExecutor.toList(rows(DataTypes.DATE, day), java.sql.Date.class).getFirst().getTime());
            assertEquals(expected, CassandraExecutor.toList(rows(DataTypes.DATE, day), java.sql.Timestamp.class).getFirst().getTime());
            final JdbcDates row = CassandraExecutor.toEntity(rows(new String[] { "day", "stamp" }, DataTypes.DATE, new Object[][] { { day, day } }).one(),
                    JdbcDates.class);
            assertEquals(expected, row.day().getTime());
            assertEquals(expected, row.stamp().getTime());
        }
    }

    public record JdbcDates(java.sql.Date day, java.sql.Timestamp stamp) {
    }

    // ---- Inet conversions, UDT temporal/inet rules, and nested-path property conversions ----

    @Test
    void inetColumnsReadIntoAnyTextTargetAndBindToTextAsAddressText() throws UnknownHostException {
        final InetAddress v4 = InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 });
        final InetAddress v6 = InetAddress.getByAddress(new byte[] { 0x20, 0x01, 0x0d, (byte) 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1 });
        assertEquals("/127.0.0.1", v4.toString());

        try (ScalarFixture fixture = new ScalarFixture()) {
            when(fixture.session.execute(any(Statement.class))).thenAnswer(inv -> rows(DataTypes.INET, v4, v6));

            assertAll(() -> assertEquals("127.0.0.1", fixture.executor.findFirst(String.class, QUERY).get()),
                    () -> assertEquals("127.0.0.1", fixture.executor.queryForSingleValue(String.class, QUERY).get()),
                    () -> assertEquals("127.0.0.1", fixture.executor.queryForString(QUERY).get()),
                    () -> assertEquals(List.of("127.0.0.1", v6.getHostAddress()), fixture.executor.list(String.class, QUERY)),
                    () -> assertEquals("127.0.0.1", fixture.executor.findFirst(String[].class, QUERY).get()[0]),
                    () -> assertEquals(List.of("127.0.0.1"), CassandraExecutor.toList(rows(DataTypes.INET, v4), String.class)),
                    () -> assertEquals("127.0.0.1", CassandraExecutor.toEntity(rows(DataTypes.INET, v4).one(), HostBean.class).getV()),
                    () -> assertEquals(List.of("127.0.0.1", v6.getHostAddress()),
                            CassandraExecutor.extractData(rows(DataTypes.INET, v4, v6), HostBean.class).getColumn("v")),
                    () -> assertEquals(v4, fixture.executor.findFirst(InetAddress.class, QUERY).get()),
                    () -> assertEquals("127.0.0.1", CassandraExecutor.toList(rows(DataTypes.INET, v4), CharSequence.class).get(0)),
                    () -> assertEquals("127.0.0.1", CassandraExecutor.toList(rows(DataTypes.INET, v4), StringBuffer.class).get(0).toString()),
                    () -> assertEquals("127.0.0.1", CassandraExecutor.toList(rows(DataTypes.INET, v4), Comparable.class).get(0)),
                    () -> assertSame(v4, CassandraExecutor.toList(rows(DataTypes.INET, v4), Serializable.class).get(0)));
        }

        final InetTextTargetsBean targets = CassandraExecutor.toEntity(rows(new String[] { "s", "os", "sb", "sbuf", "cs", "cmp", "ls", "ser", "obj" },
                DataTypes.INET, new Object[][] { { v4, v4, v4, v4, v4, v4, v4, v4, v4 } }).one(), InetTextTargetsBean.class);
        assertAll(() -> assertEquals("127.0.0.1", targets.s), () -> assertEquals(Optional.of("127.0.0.1"), targets.os),
                () -> assertEquals("127.0.0.1", targets.sb.toString()), () -> assertEquals("127.0.0.1", targets.sbuf.toString()),
                () -> assertEquals("127.0.0.1", targets.cs), () -> assertEquals("127.0.0.1", targets.cmp), () -> assertEquals(List.of("127.0.0.1"), targets.ls),
                () -> assertSame(v4, targets.ser), () -> assertSame(v4, targets.obj));

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "v" }, DataTypes.TEXT)) {
            assertEquals("127.0.0.1", fixture.bind(UPDATE, v4)[0]);
            assertEquals("127.0.0.1", fixture.bind(UPDATE, List.of(v4))[0]);
        }
    }

    @Test
    @SuppressWarnings("rawtypes")
    void udtFieldsUseSameTemporalAndInetRules() throws UnknownHostException {
        final ZoneId zone = ZoneId.systemDefault();
        final UserDefinedType timestampType = fieldType("v", DataTypes.TIMESTAMP);
        final UserDefinedType dateType = fieldType("v", DataTypes.DATE);
        final UserDefinedType inetType = fieldType("v", DataTypes.INET);
        final CassandraExecutor.UDTCodec<Map> timestampMapCodec = CassandraExecutor.UDTCodec.create(timestampType, Map.class);
        final InetAddress v4 = InetAddress.getByAddress(new byte[] { 10, 1, 2, 3 });

        final ByteBuffer encodedInstant = timestampMapCodec.encode(Map.of("v", INSTANT), ProtocolVersion.V4);
        final CassandraExecutor.UDTCodec<DayValueBean> dayCodec = CassandraExecutor.UDTCodec.create(timestampType, DayValueBean.class);
        final CassandraExecutor.UDTCodec<ClockValueBean> clockCodec = CassandraExecutor.UDTCodec.create(timestampType, ClockValueBean.class);
        final CassandraExecutor.UDTCodec<LocalDateTimeValueBean> dateTimeCodec = CassandraExecutor.UDTCodec.create(dateType, LocalDateTimeValueBean.class);
        final CassandraExecutor.UDTCodec<Map> dateMapCodec = CassandraExecutor.UDTCodec.create(dateType, Map.class);
        final CassandraExecutor.UDTCodec<HostBean> textCodec = CassandraExecutor.UDTCodec.create(inetType, HostBean.class);
        final CassandraExecutor.UDTCodec<Map> inetMapCodec = CassandraExecutor.UDTCodec.create(inetType, Map.class);

        assertAll(
                () -> assertEquals(DATE.atStartOfDay(zone).toInstant(),
                        timestampMapCodec.decode(timestampMapCodec.encode(Map.of("v", DATE), ProtocolVersion.V4), ProtocolVersion.V4).get("v")),
                () -> assertEquals(LocalDate.ofInstant(INSTANT, zone), dayCodec.decode(encodedInstant, ProtocolVersion.V4).getV()),
                () -> assertEquals(LocalTime.ofInstant(INSTANT, zone), clockCodec.decode(encodedInstant, ProtocolVersion.V4).getV()),
                () -> assertEquals(DATE.atStartOfDay(),
                        dateTimeCodec.decode(dateMapCodec.encode(Map.of("v", DATE), ProtocolVersion.V4), ProtocolVersion.V4).getV()),
                () -> assertEquals("10.1.2.3", textCodec.decode(inetMapCodec.encode(Map.of("v", v4), ProtocolVersion.V4), ProtocolVersion.V4).getV()));
    }

    @Test
    void entityPropertyRoutingAndNestedPathColumnsConvertLastPropertyLikeTopLevel() throws UnknownHostException {
        final LocalTime time = LocalTime.of(1, 2, 3);
        final LocalDate date = LocalDate.of(2020, 1, 2);
        final Instant instant = Instant.parse("2021-06-07T08:09:10Z");
        final Row routingRow = rows(new String[] { "timeAsTime", "timeAsLocal", "timeAsText", "blobAsBytes", "blobAsBuffer", "dateAsInstant", "stampAsDate" },
                DataTypes.TEXT, new Object[][] { { time, time, time, ByteBuffer.wrap(BYTES), ByteBuffer.wrap(BYTES), date, instant } }).one();

        final TemporalRoutingBean routed = CassandraExecutor.toEntity(routingRow, TemporalRoutingBean.class);
        assertAll(() -> assertEquals(Time.valueOf(time), routed.getTimeAsTime()), () -> assertEquals(time, routed.getTimeAsLocal()),
                () -> assertEquals("01:02:03", routed.getTimeAsText()), () -> assertArrayEquals(BYTES, routed.getBlobAsBytes()),
                () -> assertEquals(ByteBuffer.wrap(BYTES), routed.getBlobAsBuffer()),
                () -> assertEquals(date.atStartOfDay(ZoneId.systemDefault()).toInstant(), routed.getDateAsInstant()),
                () -> assertEquals(instant.atZone(ZoneId.systemDefault()).toLocalDate(), routed.getStampAsDate()));

        final InetAddress v4 = InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 });
        assertAll(() -> assertEquals("127.0.0.1", readNestedPath("nested.host", v4).getNested().getHost()),
                () -> assertEquals(LocalDate.ofInstant(INSTANT, ZoneId.systemDefault()), readNestedPath("nested.day", INSTANT).getNested().getDay()),
                () -> assertEquals(DATE.atStartOfDay(), readNestedPath("nested.local", DATE).getNested().getLocal()),
                () -> assertArrayEquals(BYTES, readNestedPath("nested.blob", ByteBuffer.wrap(BYTES)).getNested().getBlob()),
                () -> assertEquals("127.0.0.1", readNestedPath("preset.host", v4).getPreset().getHost()),
                () -> assertEquals("n", readNestedPath("nested.name", "n").getNested().getName()),
                () -> assertEquals(7, readNestedPath("nested.count", 7).getNested().getCount()),
                () -> assertEquals(7, readNestedPath("nested.count", 7L).getNested().getCount()),
                () -> assertNull(readNestedPath("nested.host", null).getNested().getHost()), () -> assertNull(readNestedPath("nested.nope", "x").getNested()),
                () -> assertNull(readNestedPath("nested.computed", INSTANT).getNested()), () -> assertNull(readNestedPath("fixed.host", v4).getFixed()));
    }

    // ---- helpers and fixtures ----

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

    private static void stubQuery(final ScalarFixture fixture, final Object... values) {
        when(fixture.session.execute(any(Statement.class))).thenAnswer(inv -> result(values));
        when(fixture.session.executeAsync(any(Statement.class))).thenAnswer(inv -> CompletableFuture.completedFuture(asyncResult(values)));
    }

    private static ColumnDefinitions valueColumns() {
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);
        final ColumnDefinition column = mock(ColumnDefinition.class);
        when(columns.size()).thenReturn(1);
        when(columns.get(0)).thenReturn(column);
        when(column.getName()).thenReturn(CqlIdentifier.fromInternal("value"));
        return columns;
    }

    private static List<Row> singleColumnRows(final ColumnDefinitions columns, final Object... values) {
        return Arrays.stream(values).map(value -> {
            final Row row = mock(Row.class);
            when(row.getColumnDefinitions()).thenReturn(columns);
            when(row.getObject(0)).thenReturn(value);
            return row;
        }).toList();
    }

    private static ResultSet result(final Object... values) {
        final ColumnDefinitions columns = valueColumns();
        final List<Row> rows = singleColumnRows(columns, values);
        final ListIterator<Row> iterator = rows.listIterator();
        final ResultSet result = mock(ResultSet.class);
        when(result.getColumnDefinitions()).thenReturn(columns);
        when(result.getAvailableWithoutFetching()).thenAnswer(inv -> rows.size() - iterator.nextIndex());
        when(result.iterator()).thenReturn(iterator);
        when(result.one()).thenAnswer(inv -> iterator.hasNext() ? iterator.next() : null);
        return result;
    }

    private static AsyncResultSet asyncResult(final Object... values) {
        final ColumnDefinitions columns = valueColumns();
        final List<Row> rows = singleColumnRows(columns, values);
        final int firstPageSize = Math.min(1, rows.size());
        final AsyncResultSet nextPage = rows.size() <= firstPageSize ? null : page(columns, rows.subList(firstPageSize, rows.size()), null);
        return page(columns, rows.subList(0, firstPageSize), nextPage);
    }

    private static AsyncResultSet page(final ColumnDefinitions columns, final List<Row> rows, final AsyncResultSet nextPage) {
        final ListIterator<Row> iterator = rows.listIterator();
        final AsyncResultSet page = mock(AsyncResultSet.class);
        when(page.getColumnDefinitions()).thenReturn(columns);
        when(page.currentPage()).thenReturn(() -> iterator);
        when(page.remaining()).thenAnswer(inv -> rows.size() - iterator.nextIndex());
        when(page.hasMorePages()).thenReturn(nextPage != null);
        if (nextPage != null) {
            when(page.fetchNextPage()).thenReturn(CompletableFuture.completedFuture(nextPage));
        }
        return page;
    }

    private static ResultSet nullRowResultSet(final String... names) {
        final ColumnDefinitions columns = nullColumns(names);
        final List<Row> rows = singleColumnRows(columns, (Object) null);
        final ListIterator<Row> iterator = rows.listIterator();
        final ResultSet result = mock(ResultSet.class);
        when(result.getColumnDefinitions()).thenReturn(columns);
        when(result.getAvailableWithoutFetching()).thenAnswer(inv -> rows.size() - iterator.nextIndex());
        when(result.iterator()).thenReturn(iterator);
        when(result.one()).thenAnswer(inv -> iterator.hasNext() ? iterator.next() : null);
        return result;
    }

    private static AsyncResultSet nullRowPage(final String... names) {
        final ColumnDefinitions columns = nullColumns(names);
        return page(columns, singleColumnRows(columns, (Object) null), null);
    }

    private static ColumnDefinitions nullColumns(final String... names) {
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);
        when(columns.size()).thenReturn(names.length);
        for (int i = 0; i < names.length; i++) {
            final ColumnDefinition column = mock(ColumnDefinition.class);
            when(columns.get(i)).thenReturn(column);
            when(column.getName()).thenReturn(CqlIdentifier.fromInternal(names[i]));
        }
        return columns;
    }

    private static ResultSet rows(final DataType type, final Object... values) {
        return rows(new String[] { "v" }, type, Arrays.stream(values).map(value -> new Object[] { value }).toArray(Object[][]::new));
    }

    private static ResultSet rows(final String[] names, final DataType type, final Object[][] values) {
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);
        when(columns.size()).thenReturn(names.length);
        for (int i = 0; i < names.length; i++) {
            final ColumnDefinition column = mock(ColumnDefinition.class);
            when(columns.get(i)).thenReturn(column);
            when(column.getName()).thenReturn(CqlIdentifier.fromInternal(names[i]));
            when(column.getType()).thenReturn(type);
        }
        final List<Row> rows = Arrays.stream(values).map(rowValues -> {
            final Row row = mock(Row.class);
            when(row.getColumnDefinitions()).thenReturn(columns);
            for (int i = 0; i < rowValues.length; i++) {
                when(row.getObject(i)).thenReturn(rowValues[i]);
            }
            return row;
        }).toList();
        final ListIterator<Row> iterator = rows.listIterator();
        final ResultSet result = mock(ResultSet.class);
        when(result.getColumnDefinitions()).thenReturn(columns);
        when(result.getAvailableWithoutFetching()).thenAnswer(inv -> rows.size() - iterator.nextIndex());
        when(result.iterator()).thenReturn(iterator);
        when(result.one()).thenAnswer(inv -> iterator.hasNext() ? iterator.next() : null);
        return result;
    }

    private static UserDefinedType fieldType(final String fieldName, final DataType fieldType) {
        final CodecRegistry registry = new DefaultCodecRegistry("scalar-udt");
        return new DefaultUserDefinedType(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("value_holder"), false,
                List.of(CqlIdentifier.fromInternal(fieldName)), List.of(fieldType), new AttachmentPoint() {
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

    private static NestedPathHolder readNestedPath(final String column, final Object value) {
        return CassandraExecutor.toEntity(rows(new String[] { column }, DataTypes.TEXT, new Object[][] { { value } }).one(), NestedPathHolder.class);
    }

    private static final class ScalarFixture implements AutoCloseable {
        final CqlSession session = mock(CqlSession.class);
        final BoundStatement bound = mock(BoundStatement.class);
        final CassandraExecutor executor;

        ScalarFixture() {
            final DriverContext context = mock(DriverContext.class);
            when(session.getContext()).thenReturn(context);
            when(context.getCodecRegistry()).thenReturn(CodecRegistry.DEFAULT);
            final PreparedStatement prepared = mock(PreparedStatement.class);
            final ColumnDefinitions noVariables = mock(ColumnDefinitions.class);
            when(noVariables.size()).thenReturn(0);
            when(prepared.getVariableDefinitions()).thenReturn(noVariables);
            when(prepared.bind(any(Object[].class))).thenReturn(bound);
            when(session.prepare(anyString())).thenReturn(prepared);
            executor = new CassandraExecutor(session);
        }

        @Override
        public void close() {
            executor.close();
        }
    }

    public record ScalarValue(int value) {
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

    public static class SqlTimeBean {
        private Time t;

        public Time getT() {
            return t;
        }

        public void setT(final Time t) {
            this.t = t;
        }
    }

    public static class EventBean {
        private LocalDateTime ts;

        public LocalDateTime getTs() {
            return ts;
        }

        public void setTs(final LocalDateTime ts) {
            this.ts = ts;
        }
    }

    public static class ZonedEventBean {
        private ZonedDateTime zoned;
        private OffsetDateTime offset;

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

    public static class TimePartsBean {
        private LocalDate day;
        private LocalTime clock;
        private OffsetTime offsetClock;

        public LocalDate getDay() {
            return day;
        }

        public void setDay(final LocalDate day) {
            this.day = day;
        }

        public LocalTime getClock() {
            return clock;
        }

        public void setClock(final LocalTime clock) {
            this.clock = clock;
        }

        public OffsetTime getOffsetClock() {
            return offsetClock;
        }

        public void setOffsetClock(final OffsetTime offsetClock) {
            this.offsetClock = offsetClock;
        }
    }

    public static class DatePartsBean {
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

    public static class HostBean {
        private String v;

        public String getV() {
            return v;
        }

        public void setV(final String v) {
            this.v = v;
        }
    }

    public static class InetTextTargetsBean {
        public String s;
        public Optional<String> os;
        public StringBuilder sb;
        public StringBuffer sbuf;
        public CharSequence cs;
        public Comparable<?> cmp;
        public List<String> ls;
        public Serializable ser;
        public Object obj;
    }

    public static class DayValueBean {
        private LocalDate v;

        public LocalDate getV() {
            return v;
        }

        public void setV(final LocalDate v) {
            this.v = v;
        }
    }

    public static class ClockValueBean {
        private LocalTime v;

        public LocalTime getV() {
            return v;
        }

        public void setV(final LocalTime v) {
            this.v = v;
        }
    }

    public static class LocalDateTimeValueBean {
        private LocalDateTime v;

        public LocalDateTime getV() {
            return v;
        }

        public void setV(final LocalDateTime v) {
            this.v = v;
        }
    }

    public static class TemporalRoutingBean {
        private Time timeAsTime;
        private LocalTime timeAsLocal;
        private String timeAsText;
        private byte[] blobAsBytes;
        private ByteBuffer blobAsBuffer;
        private Instant dateAsInstant;
        private LocalDate stampAsDate;

        public Time getTimeAsTime() {
            return timeAsTime;
        }

        public void setTimeAsTime(final Time timeAsTime) {
            this.timeAsTime = timeAsTime;
        }

        public LocalTime getTimeAsLocal() {
            return timeAsLocal;
        }

        public void setTimeAsLocal(final LocalTime timeAsLocal) {
            this.timeAsLocal = timeAsLocal;
        }

        public String getTimeAsText() {
            return timeAsText;
        }

        public void setTimeAsText(final String timeAsText) {
            this.timeAsText = timeAsText;
        }

        public byte[] getBlobAsBytes() {
            return blobAsBytes;
        }

        public void setBlobAsBytes(final byte[] blobAsBytes) {
            this.blobAsBytes = blobAsBytes;
        }

        public ByteBuffer getBlobAsBuffer() {
            return blobAsBuffer;
        }

        public void setBlobAsBuffer(final ByteBuffer blobAsBuffer) {
            this.blobAsBuffer = blobAsBuffer;
        }

        public Instant getDateAsInstant() {
            return dateAsInstant;
        }

        public void setDateAsInstant(final Instant dateAsInstant) {
            this.dateAsInstant = dateAsInstant;
        }

        public LocalDate getStampAsDate() {
            return stampAsDate;
        }

        public void setStampAsDate(final LocalDate stampAsDate) {
            this.stampAsDate = stampAsDate;
        }
    }

    public static class NestedPathHolder {
        private NestedPathLeaves nested;
        private NestedPathLeaves preset = new NestedPathLeaves();

        public NestedPathLeaves getNested() {
            return nested;
        }

        public void setNested(final NestedPathLeaves nested) {
            this.nested = nested;
        }

        public NestedPathLeaves getPreset() {
            return preset;
        }

        public void setPreset(final NestedPathLeaves preset) {
            this.preset = preset;
        }

        public NestedPathLeaves getFixed() {
            return null;
        }
    }

    public static class NestedPathLeaves {
        private String host;
        private LocalDate day;
        private LocalDateTime local;
        private byte[] blob;
        private String name;
        private int count;

        public String getHost() {
            return host;
        }

        public void setHost(final String host) {
            this.host = host;
        }

        public LocalDate getDay() {
            return day;
        }

        public void setDay(final LocalDate day) {
            this.day = day;
        }

        public LocalDateTime getLocal() {
            return local;
        }

        public void setLocal(final LocalDateTime local) {
            this.local = local;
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
}
