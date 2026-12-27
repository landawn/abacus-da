/*
 * Copyright (C) 2026 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 */

package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.ADDR;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.NAMED;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.POSITIONAL;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.SINGLE_POSITIONAL;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.addr;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.definitions;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.mappedCodec;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.sessionFor;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.variableDefinitions;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.time.DayOfWeek;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.DoubleAdder;
import java.util.function.Supplier;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.context.DriverContext;
import com.datastax.oss.driver.api.core.cql.BatchType;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.data.CqlDuration;
import com.datastax.oss.driver.api.core.data.CqlVector;
import com.datastax.oss.driver.api.core.data.UdtValue;
import com.datastax.oss.driver.api.core.detach.AttachmentPoint;
import com.datastax.oss.driver.api.core.metadata.Metadata;
import com.datastax.oss.driver.api.core.metadata.schema.KeyspaceMetadata;
import com.datastax.oss.driver.api.core.metadata.token.Token;
import com.datastax.oss.driver.api.core.type.DataType;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.UserDefinedType;
import com.datastax.oss.driver.api.core.type.codec.CodecNotFoundException;
import com.datastax.oss.driver.api.core.type.codec.ExtraTypeCodecs;
import com.datastax.oss.driver.api.core.type.codec.MappingCodec;
import com.datastax.oss.driver.api.core.type.codec.TypeCodec;
import com.datastax.oss.driver.api.core.type.codec.TypeCodecs;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.api.core.type.codec.registry.MutableCodecRegistry;
import com.datastax.oss.driver.api.core.type.reflect.GenericType;
import com.datastax.oss.driver.internal.core.cql.DefaultPreparedStatement;
import com.datastax.oss.driver.internal.core.metadata.token.ByteOrderedToken;
import com.datastax.oss.driver.internal.core.metadata.token.Murmur3Token;
import com.datastax.oss.driver.internal.core.metadata.token.RandomToken;
import com.datastax.oss.driver.internal.core.type.DefaultUserDefinedType;
import com.datastax.oss.driver.internal.core.type.UserDefinedTypeBuilder;
import com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.da.TestLogging;
import com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.Fixture;
import com.landawn.abacus.da.cassandra.CassandraExecutor.UDTCodec;
import com.landawn.abacus.util.Fraction;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.MutableDouble;
import com.landawn.abacus.util.MutableFloat;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.u.Nullable;

/**
 * Unit tests for driver 4 codec registration, codec fallback and scalar selection,
 * parameter binding (tokens, wrappers, named/positional markers, beans/records),
 * and scalar/boolean/date/time/timestamp/numeric bind conversions.
 */
public class CassandraCodecAndBindingTest {

    private static final LocalDate MIN_DAY = LocalDate.ofEpochDay(Integer.MIN_VALUE);
    private static final LocalDate MAX_DAY = LocalDate.ofEpochDay(Integer.MAX_VALUE);
    private static final LocalDate BELOW_MIN = MIN_DAY.minusDays(1);
    private static final LocalDate ABOVE_MAX = MAX_DAY.plusDays(1);
    private static final Instant SAMPLE_INSTANT = Instant.parse("2023-11-14T22:13:20.123Z");

    // ---- Codec boundary and registration ----

    @SuppressWarnings({ "deprecation", "rawtypes" })
    @Test
    void legacyUdtBinaryMethodsRemainCompatibleWithDriverCodec() {
        final UserDefinedType type = contactUserType();
        final UDTCodec<Map> codec = UDTCodec.create(type, Map.class);
        final Map<String, String> value = Map.of("name", "O'Brien");
        final ByteBuffer encoded = codec.serialize(value, ProtocolVersion.V4);
        assertEquals(value, codec.decode(encoded.duplicate(), ProtocolVersion.V4));
        assertEquals(value, codec.deserialize(codec.encode(value, ProtocolVersion.V4), ProtocolVersion.V4));
        assertNull(codec.serialize(null, ProtocolVersion.V4));
        assertNull(codec.deserialize(null, ProtocolVersion.V4));
        assertEquals(GenericType.of(Map.class), codec.getJavaType());
        assertSame(type, codec.getCqlType());
        assertEquals(value, codec.parse(codec.format(value)));
        assertNull(codec.parse(""));
        assertNull(codec.parse("null"));
        assertNull(codec.parse(null));
        assertThrows(IllegalArgumentException.class, () -> UDTCodec.create(type, List.class).serialize(List.of("one", "two")));
    }

    @Test
    void sessionMetadataResolvesRequestedUdtAndReportsMissingTypes() {
        final CqlSession session = mock(CqlSession.class);
        final Metadata metadata = mock(Metadata.class);
        final KeyspaceMetadata keyspace = mock(KeyspaceMetadata.class);
        final UserDefinedType type = contactUserType();
        when(session.getMetadata()).thenReturn(metadata);
        when(metadata.getKeyspace("ks")).thenReturn(Optional.of(keyspace));
        when(keyspace.getUserDefinedType("contact")).thenReturn(Optional.of(type));
        assertSame(type, UDTCodec.create(session, "ks", "contact", Map.class).getCqlType());
        assertThrows(IllegalArgumentException.class, () -> UDTCodec.create(session, "ks", "contact", null));
        when(keyspace.getUserDefinedType("contact")).thenReturn(Optional.empty());
        assertThrows(NoSuchElementException.class, () -> UDTCodec.create(session, "ks", "contact", Map.class));
        when(metadata.getKeyspace("ks")).thenReturn(Optional.empty());
        assertThrows(NoSuchElementException.class, () -> UDTCodec.create(session, "ks", "contact", Map.class));
    }

    @Test
    void registeredBeanCodecRoundTripsThroughSessionRegistry() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("coverage-bean");
        final CqlSession session = mock(CqlSession.class);
        final DriverContext context = mock(DriverContext.class);
        when(session.getContext()).thenReturn(context);
        when(context.getCodecRegistry()).thenReturn(registry);
        try (CassandraExecutor executor = new CassandraExecutor(session)) {
            assertThrows(IllegalArgumentException.class, () -> executor.registerTypeCodec(null));
            executor.registerTypeCodec(Contact.class);
            final var codec = registry.codecFor(DataTypes.TEXT, Contact.class);
            final Contact value = new Contact();
            value.setName("Ada");
            assertEquals("Ada", codec.decode(codec.encode(value, ProtocolVersion.V4), ProtocolVersion.V4).getName());
            final var batch = executor.prepareBatchStatement(null);
            assertEquals(BatchType.LOGGED, batch.getBatchType());
            assertEquals(0, batch.size());
            assertEquals(BatchType.UNLOGGED, executor.prepareBatchStatement(BatchType.UNLOGGED).getBatchType());
        }
    }

    // ---- Codec fallback & registry error propagation ----

    @Test
    void unknownTypesAndUnconvertibleVectorsAreLeftToDriver() {
        final DataType extension = mock(DataType.class);
        when(extension.getProtocolCode()).thenReturn(10000);
        final Object value = new Object();
        try (var fixture = capture(null, extension)) {
            assertSame(value, fixture.bind(SINGLE_POSITIONAL, value)[0]);
        }
        final List<Float> incomplete = Arrays.asList(1f, null);
        try (var fixture = capture(null, DataTypes.vectorOf(DataTypes.FLOAT, 2))) {
            assertSame(incomplete, fixture.bind(SINGLE_POSITIONAL, incomplete)[0]);
        }
        final List<List<Integer>> nested = List.of(List.of(1), List.of(2));
        try (var fixture = capture(null, DataTypes.vectorOf(DataTypes.listOf(DataTypes.INT), 2))) {
            assertSame(nested, fixture.bind(SINGLE_POSITIONAL, nested)[0]);
        }
    }

    @Test
    void absentRegistryStillUnpacksPositionalListsAndConvertsScalars() {
        final List<Integer> values = List.of(2, 3);
        try (var fixture = capture(null, DataTypes.listOf(DataTypes.INT))) {
            assertSame(values, fixture.bind(SINGLE_POSITIONAL, List.of(values))[0]);
        }
        try (var fixture = capture(null, DataTypes.INT)) {
            assertEquals(42, fixture.bind(SINGLE_POSITIONAL, "42")[0]);
        }
    }

    @Test
    void mapCannotSilentlyBecomeSingleElementList() {
        final Map<String, Integer> map = Map.of("a", 1);
        try (var fixture = new Fixture(null, false, new String[] { "c", "id" }, DataTypes.listOf(DataTypes.INT), DataTypes.INT)) {
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, map, 1));
            assertTrue(fixture.binds.isEmpty());
        }
    }

    @Test
    void bindWithNoVariableMetadataDefersValidationToDriver() {
        final PreparedStatement prepared = mock(PreparedStatement.class);
        final BoundStatement result = mock(BoundStatement.class);
        when(prepared.bind(any(Object[].class))).thenReturn(result);
        try (var executor = new CassandraExecutor(sessionFor(CodecRegistry.DEFAULT, prepared))) {
            final LocalDate day = LocalDate.of(2026, 1, 1);
            assertSame(result, executor.bind(prepared, day));
            verify(prepared).bind(day);
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void customDefaultCodecCanAcceptAlternateScalarButItsFailuresPropagate() {
        final CodecRegistry registry = mock(CodecRegistry.class);
        final TypeCodec<Object> codec = mock(TypeCodec.class);
        when(registry.codecFor(DataTypes.INT)).thenReturn(codec);
        final Object alternate = new StringBuilder("41");
        when(codec.accepts(alternate)).thenReturn(true);
        final NullPointerException failure = new NullPointerException("broken scalar codec");
        when(codec.accepts((Object) "42")).thenThrow(failure);
        try (var fixture = capture(registry, DataTypes.INT)) {
            assertSame(alternate, fixture.bind(SINGLE_POSITIONAL, alternate)[0]);
            assertSame(failure, assertThrows(NullPointerException.class, () -> fixture.bind(SINGLE_POSITIONAL, "42")));
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void collectionProbeFailureDoesNotPreventUnpackingSinglePositionalValue() {
        final CodecRegistry registry = mock(CodecRegistry.class);
        final TypeCodec<Object> codec = mock(TypeCodec.class);
        when(registry.codecFor(DataTypes.INT)).thenReturn(codec);
        final List<Integer> wrapped = List.of(8);
        when(codec.accepts(wrapped)).thenThrow(new NullPointerException("unsupported container"));
        try (var fixture = capture(registry, DataTypes.INT)) {
            assertEquals(8, fixture.bind(SINGLE_POSITIONAL, wrapped)[0]);
        }
    }

    @Test
    void byValueLookupFailureIsNotSilentlyTreatedAsMissingCodec() {
        final CodecRegistry registry = mock(CodecRegistry.class);
        final IllegalArgumentException failure = new IllegalArgumentException("bad registration");
        when(registry.codecFor(DataTypes.INT, (Object) "3")).thenThrow(failure);
        try (var fixture = capture(registry, DataTypes.INT)) {
            assertSame(failure, assertThrows(IllegalArgumentException.class, () -> fixture.bind(SINGLE_POSITIONAL, "3")));
        }
    }

    @Test
    void scalarFieldLookupFailureKeepsRegistryOriginalException() {
        final CodecRegistry registry = mock(CodecRegistry.class);
        final AttachmentPoint point = mock(AttachmentPoint.class);
        when(point.getCodecRegistry()).thenReturn(registry);
        when(point.getProtocolVersion()).thenReturn(ProtocolVersion.V4);
        final var type = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("event"))
                .withField(CqlIdentifier.fromInternal("name"), DataTypes.TEXT)
                .withAttachmentPoint(point)
                .build();
        final var codec = UDTCodec.create(type, Map.class);
        final IllegalArgumentException failure = new IllegalArgumentException("broken field lookup");
        when(registry.codecFor(DataTypes.TEXT, (Object) "Ada")).thenThrow(failure);
        assertSame(failure, assertThrows(IllegalArgumentException.class, () -> codec.serialize(Map.of("name", "Ada"))));
    }

    // ---- Scalar & bean codec selection ----

    @Test
    void scalarCodecRegisteredAfterConversionIsUsedAtOnce() {
        final DefaultCodecRegistry intRegistry = new DefaultCodecRegistry("late-scalar-int");
        try (Fixture fixture = bigintFixture(intRegistry)) {
            assertEquals(5L, fixture.bind(POSITIONAL, 5, 1)[0]);
            intRegistry.register(integerAsBigint());
            assertEquals(5, fixture.bind(POSITIONAL, 5, 1)[0]);
            assertEquals(5L, fixture.bind(POSITIONAL, (short) 5, 1)[0]);
        }

        final DefaultCodecRegistry enumRegistry = new DefaultCodecRegistry("late-scalar-enum");
        try (Fixture fixture = new Fixture(enumRegistry, false, new String[] { "s", "id" }, DataTypes.TEXT, DataTypes.INT)) {
            final DayOfWeek day = DayOfWeek.MONDAY;
            assertEquals("MONDAY", fixture.bind("UPDATE t SET s = ? WHERE id = ?", day, 1)[0]);
            enumRegistry.register(new CassandraExecutor.StringCodec<>(DayOfWeek.class) {
            });
            assertSame(day, fixture.bind("UPDATE t SET s = ? WHERE id = ?", day, 1)[0]);
        }
    }

    @Test
    void scalarCodecIsAskedForEveryValue() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("selective-scalar");
        registry.register(new MappingCodec<>(TypeCodecs.BIGINT, GenericType.INTEGER) {
            @Override
            public boolean accepts(final Object value) {
                return value instanceof final Integer number && number % 2 == 0;
            }

            @Override
            protected Integer innerToOuter(final Long value) {
                return value.intValue();
            }

            @Override
            protected Long outerToInner(final Integer value) {
                return value.longValue();
            }
        });

        try (Fixture fixture = bigintFixture(registry)) {
            assertEquals(3L, fixture.bind(POSITIONAL, 3, 1)[0]);
            assertEquals(4, fixture.bind(POSITIONAL, 4, 1)[0]);
            assertEquals(5L, fixture.bind(POSITIONAL, 5, 1)[0]);
        }
    }

    @Test
    void registryThatCreatesItsOwnScalarCodecsIsAsked() {
        final CodecRegistry registry = new DefaultCodecRegistry("creating-scalar") {
            @Override
            protected TypeCodec<?> createCodec(final DataType cqlType, final GenericType<?> javaType, final boolean isJavaCovariant) {
                return DataTypes.BIGINT.equals(cqlType) && GenericType.INTEGER.equals(javaType) ? integerAsBigint()
                        : super.createCodec(cqlType, javaType, isJavaCovariant);
            }
        };

        try (Fixture fixture = bigintFixture(registry)) {
            assertEquals(5, fixture.bind(POSITIONAL, 5, 1)[0]);
        }
    }

    @Test
    void registeredBeanAndEnumCodecsTakePrecedenceOverExpansionAndConversion() {
        final DefaultCodecRegistry beanRegistry = new DefaultCodecRegistry("bean-precedence");
        CassandraExecutor.registerTypeCodec(beanRegistry, Contact.class);
        final String query = "INSERT INTO custom_values (payload) VALUES (?)";

        try (Fixture fixture = new Fixture(beanRegistry, false, new String[] { "payload" }, DataTypes.TEXT)) {
            final Contact value = new Contact();
            value.setName("original");
            assertSame(value, fixture.bind(query, value)[0]);
            assertSame(value, fixture.bind(query, List.of(value))[0]);
            assertSame(value, fixture.bind(query, Map.of("payload", value))[0]);
        }

        final DefaultCodecRegistry enumRegistry = new DefaultCodecRegistry("enum-precedence");
        final DayOfWeek value = DayOfWeek.MONDAY;
        try (Fixture fixture = new Fixture(enumRegistry, false, new String[] { "payload" }, DataTypes.TEXT)) {
            assertEquals("MONDAY", fixture.bind(query, value)[0]);
            assertEquals("MONDAY", fixture.bind(query, List.of(value))[0]);
            assertEquals("MONDAY", fixture.bind(query, Map.of("payload", value))[0]);

            final AtomicReference<RuntimeException> acceptanceFailure = new AtomicReference<>();
            enumRegistry.register(new CassandraExecutor.StringCodec<>(DayOfWeek.class) {
                @Override
                public boolean accepts(final Object candidate) {
                    if (candidate instanceof DayOfWeek && acceptanceFailure.get() != null) {
                        throw acceptanceFailure.get();
                    }
                    return super.accepts(candidate);
                }
            });

            assertSame(value, fixture.bind(query, value)[0]);
            assertSame(value, fixture.bind(query, List.of(value))[0]);
            assertSame(value, fixture.bind(query, Map.of("payload", value))[0]);

            final IllegalStateException failure = new IllegalStateException("codec acceptance failed");
            acceptanceFailure.set(failure);
            assertSame(failure, assertThrows(IllegalStateException.class, () -> fixture.bind(query, value)));
            assertSame(failure, assertThrows(IllegalStateException.class, () -> fixture.bind(query, List.of(value))));
            assertSame(failure, assertThrows(IllegalStateException.class, () -> fixture.bind(query, Map.of("payload", value))));
        }
    }

    @Test
    void vectorForTextColumnIsBoundAsTextAndUnsupportedCqlTypesFailWithCodecNotFound() {
        final CqlVector<Float> vector = CqlVector.newInstance(1f, 2f);

        try (Fixture fixture = Fixture.of(DataTypes.TEXT)) {
            assertEquals("[1.0, 2.0]", fixture.bind(POSITIONAL, vector, 1)[0]);
        }
        try (Fixture fixture = Fixture.single(DataTypes.TEXT)) {
            assertEquals("[1.0, 2.0]", fixture.bind(SINGLE_POSITIONAL, vector)[0]);
        }

        for (final DataType type : List.of(DataTypes.INT, DataTypes.BLOB, DataTypes.listOf(DataTypes.FLOAT), DataTypes.mapOf(DataTypes.TEXT, DataTypes.INT),
                ADDR, DataTypes.tupleOf(DataTypes.FLOAT, DataTypes.FLOAT))) {
            try (Fixture fixture = Fixture.of(type)) {
                final CodecNotFoundException e = assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, vector, 1), type.toString());
                assertEquals(type, e.getCqlType());
            }

            final UserDefinedType holder = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("vector_holder"))
                    .withField(CqlIdentifier.fromInternal("f"), type)
                    .build();
            assertThrows(CodecNotFoundException.class, () -> UDTCodec.create(holder, Map.class).encode(Map.of("f", vector), ProtocolVersion.DEFAULT),
                    type.toString());
        }

        try (Fixture fixture = Fixture.of(DataTypes.vectorOf(DataTypes.FLOAT, 2))) {
            assertInstanceOf(CqlVector.class, fixture.bind(POSITIONAL, vector, 1)[0]);
        }
    }

    @Test
    void mapCollectionMismatchCustomPrimitiveRegistryVectorElementsAndDateArraysCoverBindingBranches() {
        // L1451-1454: Map bound to List/Set and List bound to Map stay unchanged (driver rejects with CodecNotFoundException)
        try (Fixture fList = Fixture.of(DataTypes.listOf(DataTypes.TEXT));
             Fixture fSet = Fixture.of(DataTypes.setOf(DataTypes.TEXT));
             Fixture fMap = Fixture.of(DataTypes.mapOf(DataTypes.TEXT, DataTypes.TEXT))) {
            final Map<String, String> m = Map.of("k", "v");
            final List<String> l = List.of("a", "b");
            assertThrows(CodecNotFoundException.class, () -> fList.bind(POSITIONAL, m, 1));
            assertThrows(CodecNotFoundException.class, () -> fSet.bind(POSITIONAL, m, 1));
            assertThrows(CodecNotFoundException.class, () -> fMap.bind(POSITIONAL, l, 1));
        }

        // L1473: custom app object without converter bound to BLOB leaves buffer at limit -> kept unchanged -> CodecNotFoundException
        try (Fixture fBlob = Fixture.of(DataTypes.BLOB)) {
            assertThrows(CodecNotFoundException.class, () -> fBlob.bind(POSITIONAL, new PlainAppObject("QUI="), 1));
        }

        // L1520: vector of List/Set/Map/UDT/Tuple returns null from toVectorBindValue -> CodecNotFoundException
        for (final DataType elemType : List.of(DataTypes.listOf(DataTypes.INT), DataTypes.setOf(DataTypes.INT), DataTypes.mapOf(DataTypes.TEXT, DataTypes.INT),
                ADDR, DataTypes.tupleOf(DataTypes.INT))) {
            try (Fixture fVec = Fixture.of(DataTypes.vectorOf(elemType, 1))) {
                assertThrows(CodecNotFoundException.class, () -> fVec.bind(POSITIONAL, List.of("x"), 1), elemType.toString());
            }
        }

        // L1617, L1638, L1641: checkDateRange with Object[] of LocalDate (empty & out-of-range) and Map<LocalDate, Text> / Map<Text, LocalDate>
        final LocalDate outOfRange = LocalDate.ofEpochDay((long) Integer.MAX_VALUE + 1L);
        final DefaultCodecRegistry arrayDateRegistry = new DefaultCodecRegistry("date-array");
        arrayDateRegistry.register(com.datastax.oss.driver.api.core.type.codec.ExtraTypeCodecs.listToArrayOf(TypeCodecs.DATE));
        try (Fixture fListDate = new Fixture(arrayDateRegistry, false, new String[] { "v", "id" }, DataTypes.listOf(DataTypes.DATE), DataTypes.INT);
             Fixture fMapKeyDate = Fixture.of(DataTypes.mapOf(DataTypes.DATE, DataTypes.TEXT));
             Fixture fMapValDate = Fixture.of(DataTypes.mapOf(DataTypes.TEXT, DataTypes.DATE))) {
            org.junit.jupiter.api.Assertions.assertNotNull(fListDate.bind(POSITIONAL, new LocalDate[0], 1));
            assertThrows(IllegalArgumentException.class, () -> fListDate.bind(POSITIONAL, new LocalDate[] { outOfRange }, 1));
            assertThrows(IllegalArgumentException.class, () -> fMapKeyDate.bind(POSITIONAL, Map.of(outOfRange, "x"), 1));
            assertThrows(IllegalArgumentException.class, () -> fMapValDate.bind(POSITIONAL, Map.of("x", outOfRange), 1));
        }

        // L4593, L4673: custom CodecRegistry not extending DefaultCodecRegistry and DefaultCodecRegistry with custom primitive codecs
        final DefaultCodecRegistry customPrims = new DefaultCodecRegistry("custom-prims", TypeCodecs.INT);
        try (Fixture fCustom = new Fixture(customPrims, false, new String[] { "v", "id" }, DataTypes.INT, DataTypes.INT)) {
            assertEquals(7, fCustom.bind(POSITIONAL, 7, 1)[0]);
        }
        final CodecRegistry nonDefaultRegistry = mock(CodecRegistry.class);
        when(nonDefaultRegistry.codecFor(DataTypes.INT)).thenReturn((TypeCodec) TypeCodecs.INT);
        when(nonDefaultRegistry.codecFor(org.mockito.ArgumentMatchers.eq(DataTypes.INT), (Object) any())).thenReturn((TypeCodec) TypeCodecs.INT);
        try (Fixture fNonDefault = new Fixture(nonDefaultRegistry, false, new String[] { "v", "id" }, DataTypes.INT, DataTypes.INT)) {
            assertEquals(9, fNonDefault.bind(POSITIONAL, 9, 1)[0]);
        }

        // L3830, L3797-3813: single-param VectorType with singleton Collection/Object[] holding null/CqlVector/Collection/int[]/Optional
        try (Fixture fVec1 = Fixture.single(DataTypes.vectorOf(DataTypes.FLOAT, 2))) {
            final CqlVector<Float> vec = CqlVector.newInstance(1f, 2f);
            assertEquals(vec, fVec1.bind(SINGLE_POSITIONAL, List.of(vec))[0]);
            assertEquals(vec, fVec1.bind(SINGLE_POSITIONAL, (Object) new Object[] { vec })[0]);
            assertEquals(vec, fVec1.bind(SINGLE_POSITIONAL, List.of(List.of(1f, 2f)))[0]);
            assertEquals(vec, fVec1.bind(SINGLE_POSITIONAL, List.of(new float[] { 1f, 2f }))[0]);
            assertEquals(vec, fVec1.bind(SINGLE_POSITIONAL, List.of(Optional.of(vec)))[0]);
            assertNull(fVec1.bind(SINGLE_POSITIONAL, java.util.Collections.singletonList(null))[0]);
        }

        // Round 2: codecRegistry == null single-param Map & Collection branches (L3797, L3808-3809, L3813, L3864-3865, L3880)
        try (Fixture fNullMap = new Fixture(null, false, new String[] { "v" }, DataTypes.mapOf(DataTypes.TEXT, DataTypes.TEXT));
             Fixture fNullInt = new Fixture(null, false, new String[] { "v" }, DataTypes.INT)) {
            final Map<String, String> innerMap = Map.of("k", "val");
            assertEquals(innerMap, fNullMap.bind(SINGLE_POSITIONAL, Map.of("v", innerMap))[0]);
            assertEquals(innerMap, fNullMap.bind(SINGLE_POSITIONAL, innerMap)[0]);
            assertEquals(Map.of("v", "scalar"), fNullMap.bind(SINGLE_POSITIONAL, Map.of("v", "scalar"))[0]);
            assertEquals(42, fNullInt.bind(SINGLE_POSITIONAL, Map.of("v", 42))[0]);
            assertEquals(42, fNullInt.bind(SINGLE_POSITIONAL, List.of(42))[0]);
        }

        // L3968-3970: collectionDepth with list<vector<float, 2>> containing nested collections / CqlVector / float[] / empty list
        try (Fixture fListVec = Fixture.single(DataTypes.listOf(DataTypes.vectorOf(DataTypes.FLOAT, 2)))) {
            final CqlVector<Float> vec = CqlVector.newInstance(1f, 2f);
            assertEquals(List.of(vec), fListVec.bind(SINGLE_POSITIONAL, List.of(List.of(vec)))[0]);
            assertEquals(List.of(vec), fListVec.bind(SINGLE_POSITIONAL, List.of(List.of(List.of(1f, 2f))))[0]);
            assertEquals(List.of(vec), fListVec.bind(SINGLE_POSITIONAL, List.of(List.of(new float[] { 1f, 2f })))[0]);
        }

        // L1520, L4543, L3790: unknown protocol code DataType (javaTypeOf == null)
        final DataType unknownType = mock(DataType.class);
        when(unknownType.getProtocolCode()).thenReturn(999);
        when(unknownType.asCql(false, true)).thenReturn("unknown_cql");
        try (Fixture fUnknownVec = Fixture.of(DataTypes.vectorOf(unknownType, 1));
             Fixture fUnknownNamed = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "v" }, unknownType)) {
            assertThrows(CodecNotFoundException.class, () -> fUnknownVec.bind(POSITIONAL, List.of("x"), 1));
            assertEquals(Map.of("other", 1), fUnknownNamed.bind("SELECT * FROM t WHERE v = :v", Map.of("other", 1))[0]);
        }
    }

    public static final class PlainAppObject {
        private final String text;

        PlainAppObject(final String text) {
            this.text = text;
        }

        @Override
        public String toString() {
            return text;
        }
    }

    // ---- Token binding ----

    @Test
    void tokensBindDriverEncodingInEveryParameterShapeAndRejectCountMismatch() {
        final String one = "SELECT * FROM t WHERE token(k) > ?";
        final String named = "SELECT * FROM t WHERE token(k) > :t";
        final String two = "SELECT * FROM t WHERE token(k) > ? AND token(k) <= ?";
        final String[] n1 = { "partition key token" };
        final String[] n2 = { "partition key token", "partition key token" };
        final Murmur3Token m = new Murmur3Token(42L);
        final RandomToken r = new RandomToken(BigInteger.valueOf(123456789L));
        final ByteOrderedToken b = new ByteOrderedToken(ByteBuffer.wrap(new byte[] { 0x0a, 0x0b, 0x0c }));

        try (CassandraExecutor executor = realPreparedExecutor(one, n1, DataTypes.BIGINT)) {
            assertEquals(42L, executor.prepareStatement(one, m).getLong(0));
        }
        try (CassandraExecutor executor = realPreparedExecutor(named, new String[] { "t" }, DataTypes.BIGINT)) {
            assertEquals(-7L, executor.prepareStatement(named, new Murmur3Token(-7L)).getLong(0));
        }
        try (CassandraExecutor executor = realPreparedExecutor(one, n1, DataTypes.VARINT)) {
            assertEquals(BigInteger.TEN, executor.prepareStatement(one, new RandomToken(BigInteger.TEN)).getBigInteger(0));
        }
        try (CassandraExecutor executor = realPreparedExecutor(two, n2, DataTypes.BIGINT, DataTypes.BIGINT)) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> executor.prepareStatement(two, new Murmur3Token(1L)));
            assertTrue(e.getMessage().contains("Not enough parameters"), e.getMessage());
        }

        for (final Object[] c : new Object[][] { { "m3", m, DataTypes.BIGINT, "000000000000002a" }, { "rp", r, DataTypes.VARINT, "075bcd15" },
                { "bo", b, DataTypes.BLOB, "0a0b0c" } }) {
            final String k = (String) c[0];
            final String x = (String) c[3];
            final Token tok = (Token) c[1];
            final DataType dt = (DataType) c[2];
            assertEquals(x, probeToken(one, n1, new DataType[] { dt }, () -> new Object[] { tok }), k + " single");
            assertEquals(x, probeToken(named, new String[] { "t" }, new DataType[] { dt }, () -> new Object[] { tok }), k + " single named");
            assertEquals(x + " " + x, probeToken(two, n2, new DataType[] { dt, dt }, () -> new Object[] { tok, tok }), k + " two");
            assertEquals(x, probeToken(one, n1, new DataType[] { dt }, () -> new Object[] { List.of(tok) }), k + " list");
            assertEquals(x, probeToken(one, n1, new DataType[] { dt }, () -> new Object[] { new Object[] { tok } }), k + " array");
            assertEquals(x, probeToken(named, new String[] { "t" }, new DataType[] { dt }, () -> new Object[] { Map.of("t", tok) }), k + " map");
            final TokenHolder h = new TokenHolder();
            h.setT(tok);
            assertEquals(x, probeToken(named, new String[] { "t" }, new DataType[] { dt }, () -> new Object[] { h }), k + " bean");
        }
    }

    // ---- Single-marker, named-map, bean/record, value-type, and wrapper binding ----

    @Test
    void singleParameterShortcutsAndContainerExpansion() {
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "v" }, DataTypes.INT)) {
            fixture.executor.execute("UPDATE t SET v = ? WHERE id = 1", (Object) null);
            fixture.executor.execute("UPDATE t SET v = ? WHERE id = 1", List.of(5));
            fixture.executor.execute("UPDATE t SET v = ? WHERE id = 1", Arrays.asList((Object) null));

            assertAll(() -> assertNull(fixture.binds.get(0)[0]), () -> assertEquals(5, fixture.binds.get(1)[0]), () -> assertNull(fixture.binds.get(2)[0]));
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "id", "name" }, DataTypes.INT, DataTypes.TEXT)) {
            fixture.executor.execute("INSERT INTO t (id, name) VALUES (?, ?)", (Object) new Object[] { 1, "Ada" });
            fixture.executor.execute("INSERT INTO t (id, name) VALUES (?, ?)", (Object) Arrays.asList(2, "Grace"));

            final IllegalArgumentException notEnough = assertThrows(IllegalArgumentException.class,
                    () -> fixture.executor.execute("INSERT INTO t (id, name) VALUES (?, ?)", (Object) "only"));

            assertTrue(notEnough.getMessage().contains("Not enough parameters"), notEnough.getMessage());
            assertAll(() -> assertArrayEquals(new Object[] { 1, "Ada" }, fixture.binds.get(0)),
                    () -> assertArrayEquals(new Object[] { 2, "Grace" }, fixture.binds.get(1)));
        }
    }

    @Test
    void mapAndBeanParametersResolveColumnAnnotationsAndKeepMultiParameterNulls() {
        try (Fixture namedFixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "v", "id" }, DataTypes.INT, DataTypes.INT);
             Fixture beanFixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "id", "cnt" }, DataTypes.BIGINT, DataTypes.INT)) {
            final IllegalArgumentException missing = assertThrows(IllegalArgumentException.class,
                    () -> namedFixture.executor.execute("UPDATE t SET v = :v WHERE id = :id", N.asMap("v", 1)));
            assertTrue(missing.getMessage().contains("Missing required parameter: 'id'"), missing.getMessage());

            final RenamedColumnEntity entity = new RenamedColumnEntity();
            entity.setId(7L);
            entity.setOrderCount(3);
            final Object[] bound = beanFixture.bind("INSERT INTO renamed_columns (id, cnt) VALUES (?, ?)", entity);
            assertArrayEquals(new Object[] { 7L, 3 }, bound);
        }

        try (Fixture missingCol = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "id", "no_such_column" }, DataTypes.BIGINT, DataTypes.INT)) {
            final RenamedColumnEntity entity = new RenamedColumnEntity();
            entity.setId(7L);
            entity.setOrderCount(3);
            final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                    () -> missingCol.bind("INSERT INTO renamed_columns (id, no_such_column) VALUES (?, ?)", entity));
            assertTrue(ex.getMessage().contains("no_such_column"), ex.getMessage());
        }

        final DefaultCodecRegistry zdtRegistry = new DefaultCodecRegistry("zdt-multi");
        zdtRegistry.register(new ZonedDateTimeCodec());
        final ZonedDateTime zdt = ZonedDateTime.parse("2021-06-07T08:09:10+02:00");

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "id", "name" }, DataTypes.INT, DataTypes.TEXT);
             Fixture codecFixture = new Fixture(zdtRegistry, false, new String[] { "v", "id" }, DataTypes.TIMESTAMP, DataTypes.INT);
             Fixture plainTs = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "v" }, DataTypes.TIMESTAMP)) {
            fixture.executor.execute("INSERT INTO t (id, name) VALUES (?, ?)", 1, null);
            codecFixture.executor.execute("UPDATE t SET v = ?, id = ?", zdt, 1);
            plainTs.executor.execute("UPDATE t SET v = ? WHERE id = 1", zdt);

            assertAll(() -> assertEquals(1, fixture.binds.get(0)[0]), () -> assertNull(fixture.binds.get(0)[1]),
                    () -> assertSame(zdt, codecFixture.binds.get(0)[0]), () -> assertEquals(1, codecFixture.binds.get(0)[1]),
                    () -> assertEquals(zdt.toInstant(), plainTs.binds.get(0)[0]));
        }
    }

    @Test
    void singleMarkerMapDisambiguationAndSortedMapAndSetBundle() {
        try (Fixture scalarFixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "id" }, DataTypes.INT)) {
            assertEquals(42, scalarFixture.bind("DELETE FROM users WHERE id = ?", Map.of("id", 42))[0]);
            assertEquals(77, scalarFixture.bind("DELETE FROM users WHERE id = ?", Set.of(77))[0]);
        }

        final DataType textIntMap = DataTypes.mapOf(DataTypes.TEXT, DataTypes.INT);
        try (Fixture mapColumnFixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "m" }, textIntMap)) {
            final Map<String, Integer> columnValue = Map.of("a", 1);
            assertEquals(columnValue, mapColumnFixture.bind("UPDATE t SET m = :m WHERE id = 1", Map.of("m", columnValue))[0]);
            assertSame(columnValue, mapColumnFixture.bind("UPDATE t SET m = :m WHERE id = 1", columnValue)[0]);

            final Map<String, Integer> positionalValue = Map.of("m", 5);
            assertSame(positionalValue, mapColumnFixture.bind("UPDATE t SET m = ? WHERE id = 1", positionalValue)[0]);
            assertEquals(Map.of("a", 1), mapColumnFixture.bind("UPDATE t SET m = ? WHERE id = 1", Map.of("m", Map.of("a", 1)))[0]);
        }

        final DataType intTextMap = DataTypes.mapOf(DataTypes.INT, DataTypes.TEXT);
        try (Fixture sortedMapFixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "m" }, intTextMap)) {
            final TreeMap<Integer, String> columnValue = new TreeMap<>(Map.of(1, "a"));
            assertSame(columnValue, sortedMapFixture.bind("UPDATE t SET m = :m WHERE id = 1", columnValue)[0]);
        }

        try (Fixture listColumnFixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "nums" }, DataTypes.listOf(DataTypes.INT))) {
            assertEquals(List.of(1, 2), listColumnFixture.bind("UPDATE users SET nums = ? WHERE id = 1", List.of(List.of(1, 2)))[0]);
        }
    }

    @Test
    void valueTypeParametersWithGettersAreBoundAsValuesWhileBeansAndRecordsSupplyNamedValues() {
        try (Fixture tsFixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "ts" }, DataTypes.TIMESTAMP)) {
            final Calendar calendar = Calendar.getInstance();
            calendar.setTimeInMillis(1_600_000_000_000L);
            assertEquals(Instant.ofEpochMilli(1_600_000_000_000L), tsFixture.bind("SELECT * FROM ev WHERE ts = ?", calendar)[0]);

            final GregorianCalendar calendarSubclass = new GregorianCalendar() {
                private static final long serialVersionUID = 1L;
            };
            calendarSubclass.setTimeInMillis(1_600_000_000_000L);
            assertEquals(Instant.ofEpochMilli(1_600_000_000_000L), tsFixture.bind("SELECT * FROM ev WHERE ts = ?", calendarSubclass)[0]);
        }

        try (Fixture blobFixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "a", "b" }, DataTypes.BLOB, DataTypes.BLOB)) {
            for (final ByteBuffer buffer : List.of(ByteBuffer.wrap(new byte[] { 1 }), ByteBuffer.allocateDirect(1))) {
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                        () -> blobFixture.bind("SELECT * FROM blobs WHERE a = ? AND b = ?", buffer));
                assertTrue(e.getMessage().startsWith("Not enough parameters for parameterized query: expected 2 but got 1"), e.getMessage());
            }
        }

        try (Fixture keyFixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "id", "name" }, DataTypes.BIGINT, DataTypes.TEXT)) {
            final Contact entity = new Contact();
            entity.setId(7L);
            entity.setName("n");
            assertArrayEquals(new Object[] { 7L, "n" }, keyFixture.bind("SELECT * FROM t WHERE id = ? AND name = ?", entity));
            assertArrayEquals(new Object[] { 8L, "r" }, keyFixture.bind("SELECT * FROM t WHERE id = ? AND name = ?", new KeyRecord(8L, "r")));
        }
    }

    @Test
    void wrappersBindInnerCodecPreserveNativeTypesAndRejectCycles() {
        try (Fixture intFixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "v" }, DataTypes.INT)) {
            intFixture.executor.execute("UPDATE t SET v = ? WHERE id = 1", com.landawn.abacus.util.u.OptionalInt.of(3));
            intFixture.executor.execute("UPDATE t SET v = ? WHERE id = 1", com.landawn.abacus.util.u.OptionalInt.empty());
            assertEquals(3, intFixture.binds.get(0)[0]);
            assertNull(intFixture.binds.get(1)[0]);
        }

        final DefaultCodecRegistry registry = new DefaultCodecRegistry("nested-wrapper");
        final List<String> encoded = new ArrayList<>();
        registry.register(mappedCodec(TypeCodecs.TEXT, Holder.class, holder -> {
            final String text = "custom:" + holder.value();
            encoded.add(text);
            return text;
        }, Holder::of));
        final Holder<String> inner = Holder.of("x");
        final Object wrapped = Optional.of(inner);
        final UserDefinedType udt = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("item"))
                .withField(CqlIdentifier.fromInternal("label"), DataTypes.TEXT)
                .withAttachmentPoint(attachmentPoint(registry))
                .build();

        try (Fixture fixture = new Fixture(registry, true, new String[] { "c", "item" }, DataTypes.TEXT, udt)) {
            final Object[] bound = fixture.bind("INSERT INTO t(c,item) VALUES (?,?)", wrapped, Map.of("label", wrapped));
            assertSame(inner, bound[0]);
            assertEquals("custom:x", ((UdtValue) bound[1]).getString(0));
            assertEquals(List.of("custom:x", "custom:x"), encoded);
        }

        final InetAddress host = InetAddress.getLoopbackAddress();
        final CqlDuration duration = CqlDuration.from("1h30m");
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, true, new String[] { "host", "d" }, DataTypes.INET, DataTypes.DURATION)) {
            final Object[] bound = fixture.bind("INSERT INTO t(host,d) VALUES (?,?)", Holder.of(host), Optional.of(duration));
            assertSame(host, bound[0]);
            assertSame(duration, bound[1]);
        }

        final Holder<Object> cycle = new Holder<>();
        cycle.setValue(Optional.of(cycle));
        try (Fixture fixture = Fixture.of(DataTypes.INT)) {
            final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, cycle, 1));
            assertTrue(ex.getMessage().contains("Cyclic"));
            assertTrue(fixture.binds.isEmpty());
            assertEquals(7, fixture.bind(POSITIONAL, Holder.of(com.landawn.abacus.util.u.Optional.of(OptionalInt.of(7))), 1)[0]);
            assertNull(fixture.bind(POSITIONAL, Holder.of(com.landawn.abacus.util.u.Optional.empty()), 1)[0]);
        }

        final Holder<Object> udtCycle = new Holder<>();
        udtCycle.setValue(udtCycle);
        try (Fixture fixture = Fixture.of(ADDR)) {
            final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, Map.of("zip", udtCycle), 1));
            assertTrue(ex.getMessage().contains("Cyclic") && ex.getMessage().contains("zip"), ex.getMessage());
            assertEquals(addr("Main", 9), fixture.bind(POSITIONAL, Map.of("street", "Main", "zip", Holder.of(com.landawn.abacus.util.u.Optional.of(9))), 1)[0]);
        }
    }

    @Test
    void cyclicWrapperAcceptedByCustomCodecOnNonDateColumnDoesNotFailDateRangeCheck() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("cyclic-holder");
        registry.register(mappedCodec(TypeCodecs.TEXT, Holder.class, h -> "cyclic-ok", Holder::of));
        final Holder<Object> cyclic = new Holder<>();
        cyclic.setValue(cyclic);

        try (CassandraExecutor executor = realPreparedExecutor(registry, POSITIONAL, new String[] { "c", "id" }, DataTypes.TEXT, DataTypes.INT)) {
            final BoundStatement bound = executor.prepareStatement(POSITIONAL, cyclic, 1);
            assertEquals("cyclic-ok", TypeCodecs.TEXT.decode(bound.getBytesUnsafe(0), ProtocolVersion.DEFAULT));
        }

        final DefaultCodecRegistry dateRegistry = new DefaultCodecRegistry("date-optional-cyclic");
        dateRegistry.register(ExtraTypeCodecs.optionalOf(TypeCodecs.DATE));
        try (CassandraExecutor executor = realPreparedExecutor(dateRegistry, POSITIONAL, new String[] { "c", "id" }, DataTypes.DATE, DataTypes.INT)) {
            assertThrows(IllegalArgumentException.class, () -> executor.prepareStatement(POSITIONAL, Optional.of(ABOVE_MAX), 1));
        }
    }

    // ---- Boolean, text, numeric, date, time, and timestamp bind conversions ----

    @Test
    void booleanBindAcceptsStrictValuesAndLeavesRejectedValuesForDriver() {
        final String update = "UPDATE flags SET flag = ? WHERE id = 1";
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "flag" }, DataTypes.BOOLEAN)) {
            fixture.executor.execute(update, 1);
            fixture.executor.execute(update, (short) 0);
            fixture.executor.execute(update, -1);
            fixture.executor.execute(update, " Y ");
            fixture.executor.execute(update, "FALSE");
            fixture.executor.execute(update, "");
            fixture.executor.execute(update, "   ");
            fixture.executor.execute(update, Boolean.TRUE);
            fixture.executor.execute(update, 1L);
            fixture.executor.execute(update, "yes");
            fixture.executor.execute(update, 2);
            fixture.executor.execute(update, 1.0d);

            assertAll(() -> assertEquals(12, fixture.binds.size()), () -> assertEquals(Boolean.TRUE, fixture.binds.get(0)[0]),
                    () -> assertEquals(Boolean.FALSE, fixture.binds.get(1)[0]), () -> assertEquals(Boolean.FALSE, fixture.binds.get(2)[0]),
                    () -> assertEquals(Boolean.TRUE, fixture.binds.get(3)[0]), () -> assertEquals(Boolean.FALSE, fixture.binds.get(4)[0]),
                    () -> assertEquals(Boolean.FALSE, fixture.binds.get(5)[0]), () -> assertEquals(Boolean.FALSE, fixture.binds.get(6)[0]),
                    () -> assertEquals(Boolean.TRUE, fixture.binds.get(7)[0]), () -> assertEquals(1L, fixture.binds.get(8)[0]),
                    () -> assertEquals("yes", fixture.binds.get(9)[0]), () -> assertEquals(2, fixture.binds.get(10)[0]),
                    () -> assertEquals(1.0d, fixture.binds.get(11)[0]));
        }

        final ColumnDefinitions flagVars = variableDefinitions(new String[] { "flag" }, DataTypes.BOOLEAN);
        final PreparedStatement prepared = mock(PreparedStatement.class);
        when(prepared.getVariableDefinitions()).thenReturn(flagVars);
        final CodecNotFoundException failure = new CodecNotFoundException(DataTypes.BOOLEAN, GenericType.of(Long.class));
        when(prepared.bind(any(Object[].class))).thenThrow(failure);
        try (CassandraExecutor executor = new CassandraExecutor(sessionFor(CodecRegistry.DEFAULT, prepared))) {
            assertAll(() -> assertSame(failure, assertThrows(CodecNotFoundException.class, () -> executor.execute(update, 1L))),
                    () -> assertSame(failure, assertThrows(CodecNotFoundException.class, () -> executor.execute(update, "yes"))),
                    () -> assertSame(failure, assertThrows(CodecNotFoundException.class, () -> executor.async().execute(update, 1L))));
        }
    }

    @Test
    void byteArrayToTextKeepsArrayTextAndNonJsonTextForMapIsKeptWithDebugLogging() throws Exception {
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "s", "id" }, DataTypes.TEXT, DataTypes.INT)) {
            assertEquals("[65, 66]", fixture.bind("UPDATE t SET s = ? WHERE id = ?", new byte[] { 65, 66 }, 1)[0]);
        }

        try (var ignored = TestLogging.enableDebug(CassandraExecutor.class);
             Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "v" }, DataTypes.mapOf(DataTypes.TEXT, DataTypes.INT))) {
            assertSame("abc", fixture.bind("INSERT INTO line_rows (v) VALUES (?)", "abc")[0]);
        }
    }

    @Test
    void bigDecimalLossyRuleAndUnnamedVariableDiagnostics() {
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "v", "id" }, DataTypes.INT, DataTypes.INT)) {
            fixture.executor.execute("UPDATE t SET v = ?, id = ?", new BigDecimal("1.00"), 1);
            fixture.executor.execute("UPDATE t SET v = ?, id = ?", new BigDecimal("0.00"), 1);

            final IllegalArgumentException lossy = assertThrows(IllegalArgumentException.class,
                    () -> fixture.executor.execute("UPDATE t SET v = ?, id = ?", new BigDecimal("1.5"), 1));
            assertTrue(lossy.getMessage().contains("without changing it"), lossy.getMessage());
            assertAll(() -> assertEquals(1, fixture.binds.get(0)[0]), () -> assertEquals(0, fixture.binds.get(1)[0]),
                    () -> assertEquals(2, fixture.binds.size()));
        }

        final PreparedStatement prepared = mock(PreparedStatement.class);
        final ColumnDefinitions vars = variableDefinitions(new String[] { "v" }, DataTypes.INT);
        when(vars.get(0).getName()).thenReturn(null);
        when(prepared.getVariableDefinitions()).thenReturn(vars);
        try (CassandraExecutor executor = new CassandraExecutor(sessionFor(CodecRegistry.DEFAULT, prepared))) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> executor.execute("UPDATE t SET v = ? WHERE id = 1", 1.5d));
            assertTrue(e.getMessage().contains("parameter at index 0"), e.getMessage());
        }
    }

    @Test
    void javaTimeAndExtremeLocalDateTimeValuesBoundToTimestampColumnReachBindAsInstants() {
        final LocalDateTime local = LocalDateTime.of(2023, 11, 14, 14, 13, 20, 123_000_000);
        final Instant localInstant = local.atZone(ZoneId.systemDefault()).toInstant();
        final ZonedDateTime tokyo = SAMPLE_INSTANT.atZone(ZoneId.of("Asia/Tokyo"));
        final OffsetDateTime offset = SAMPLE_INSTANT.atOffset(ZoneOffset.ofHours(5));

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "ts" }, DataTypes.TIMESTAMP)) {
            final String update = "UPDATE events SET ts = ? WHERE id = 1";
            fixture.executor.execute(update, local);
            fixture.executor.execute(update, tokyo);
            fixture.executor.execute(update, offset);
            fixture.executor.execute(update, SAMPLE_INSTANT);
            fixture.executor.execute(update, Date.from(SAMPLE_INSTANT));
            fixture.executor.execute(update, SAMPLE_INSTANT.toEpochMilli());
            fixture.executor.execute(update, LocalDateTime.of(300_000_000, 1, 1, 0, 0));

            assertAll(() -> assertEquals(7, fixture.binds.size()), () -> assertEquals(localInstant, assertInstanceOf(Instant.class, fixture.binds.get(0)[0])),
                    () -> assertEquals(localInstant.toEpochMilli(), ((Instant) fixture.binds.get(0)[0]).toEpochMilli()),
                    () -> assertEquals(SAMPLE_INSTANT, assertInstanceOf(Instant.class, fixture.binds.get(1)[0])),
                    () -> assertEquals(SAMPLE_INSTANT, assertInstanceOf(Instant.class, fixture.binds.get(2)[0])),
                    () -> assertEquals(SAMPLE_INSTANT, fixture.binds.get(3)[0]),
                    () -> assertEquals(SAMPLE_INSTANT, assertInstanceOf(Instant.class, fixture.binds.get(4)[0])),
                    () -> assertEquals(SAMPLE_INSTANT, assertInstanceOf(Instant.class, fixture.binds.get(5)[0])),
                    () -> assertInstanceOf(Instant.class, fixture.binds.get(6)[0]));
        }
    }

    @Test
    void dateTimeTextRejectedByConversionIsBoundUnchangedWhileEmptyTextBindsNull() {
        for (final DataType type : new DataType[] { DataTypes.TIMESTAMP, DataTypes.DATE, DataTypes.TIME }) {
            try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "v", "id" }, type, DataTypes.INT)) {
                assertEquals("abc", fixture.bind("UPDATE t SET v = ? WHERE id = ?", "abc", 1)[0], type.toString());
                assertEquals("  ", fixture.bind("UPDATE t SET v = ? WHERE id = ?", "  ", 1)[0], type.toString());
                assertNull(fixture.bind("UPDATE t SET v = ? WHERE id = ?", "", 1)[0], type.toString());
            }
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "ts" }, DataTypes.TIMESTAMP)) {
            assertEquals("abc", fixture.bind("UPDATE t SET ts = ?", "abc")[0]);
            assertEquals(Instant.parse("2020-01-01T00:00:00Z"), fixture.bind("UPDATE t SET ts = ?", "2020-01-01T00:00:00Z")[0]);
            assertThrows(IllegalArgumentException.class, () -> fixture.bind("UPDATE t SET ts = ?", 1.5));
        }
    }

    @Test
    void timestampColumnAndUdtFieldRejectSameLossyNumbers() {
        final Object[] lossy = { 1.5d, -2.5f, Double.NaN, Double.POSITIVE_INFINITY, 1e30d, new BigDecimal("1.5"), new BigInteger("100000000000000000000000"),
                new BigDecimal("1e30"), 0x1p63, (double) Long.MAX_VALUE, 0x1p63f, BigInteger.ONE.shiftLeft(63), MutableDouble.of(1.5) };
        final Object[] whole = { 2.0d, 7L, 9, new BigDecimal("2.000"), new BigInteger("11"), Long.MAX_VALUE, Long.MIN_VALUE, BigInteger.valueOf(Long.MAX_VALUE),
                BigDecimal.valueOf(Long.MAX_VALUE), BigInteger.valueOf(Long.MIN_VALUE) };

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "ts" }, DataTypes.TIMESTAMP)) {
            for (final Object value : lossy) {
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                        () -> fixture.executor.execute("UPDATE events SET ts = ? WHERE id = 1", value), String.valueOf(value));
                assertTrue(e.getMessage().contains("without changing it"), e.getMessage());
            }
            assertTrue(fixture.binds.isEmpty());

            for (final Object value : whole) {
                fixture.executor.execute("UPDATE events SET ts = ? WHERE id = 1", value);
            }
            assertEquals(Arrays.stream(whole).map(value -> Instant.ofEpochMilli(((Number) value).longValue())).toList(),
                    fixture.binds.stream().map(bind -> bind[0]).toList());
        }

        final CodecRegistry registry = new DefaultCodecRegistry("udt-ts");
        final UserDefinedType udt = new DefaultUserDefinedType(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("ts_udt"), false,
                List.of(CqlIdentifier.fromInternal("ts")), List.of(DataTypes.TIMESTAMP), attachmentPoint(registry));
        @SuppressWarnings("rawtypes")
        final UDTCodec<Map> codec = UDTCodec.create(udt, Map.class);

        for (final Object value : lossy) {
            assertThrows(CodecNotFoundException.class, () -> codec.encode(Map.of("ts", value), ProtocolVersion.V4), String.valueOf(value));
        }
        for (final Object value : whole) {
            final Object decoded = codec.decode(codec.encode(Map.of("ts", value), ProtocolVersion.V4), ProtocolVersion.V4).get("ts");
            assertEquals(Instant.ofEpochMilli(((Number) value).longValue()), decoded, String.valueOf(value));
        }

        assertNull(codec.decode(codec.encode(Map.of("ts", ""), ProtocolVersion.V4), ProtocolVersion.V4).get("ts"));
        assertThrows(CodecNotFoundException.class, () -> codec.encode(Map.of("ts", "   "), ProtocolVersion.V4));
    }

    @Test
    void lossyNumbersForDateOrTimeColumnsAreRejected() throws Throwable {
        final Object[] lossy = { 1.5, -1.5, 1.5f, new BigDecimal("1.5"), Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, 1e300, 0x1p63,
                new BigInteger("18446744073709551617"), new BigDecimal("1e30"), BigInteger.valueOf(Long.MIN_VALUE).subtract(BigInteger.ONE) };

        for (final Object number : lossy) {
            final IllegalArgumentException dateFailure = assertThrows(IllegalArgumentException.class,
                    () -> invokeToBindValue(number, LocalDate.class, DataTypes.DATE), String.valueOf(number));
            assertTrue(dateFailure.getMessage().contains("of CQL type date without changing it"), dateFailure.getMessage());

            final IllegalArgumentException timeFailure = assertThrows(IllegalArgumentException.class,
                    () -> invokeToBindValue(number, LocalTime.class, DataTypes.TIME), String.valueOf(number));
            assertTrue(timeFailure.getMessage().contains("of CQL type time without changing it"), timeFailure.getMessage());
        }

        final long millis = 3L * 86_400_000L + 5;
        final ZonedDateTime zoned = Instant.ofEpochMilli(millis).atZone(ZoneId.systemDefault());
        for (final Object number : new Object[] { millis, (double) millis, new BigDecimal(millis + ".0"), BigInteger.valueOf(millis) }) {
            assertEquals(zoned.toLocalDate(), invokeToBindValue(number, LocalDate.class, DataTypes.DATE), String.valueOf(number));
            assertEquals(zoned.toLocalTime(), invokeToBindValue(number, LocalTime.class, DataTypes.TIME), String.valueOf(number));
        }

        assertThrows(IllegalArgumentException.class, () -> invokeToBindValue(1.5, Instant.class, DataTypes.TIMESTAMP));
        assertNull(invokeToBindValue("", LocalDate.class, DataTypes.DATE));
        assertNull(invokeToBindValue("", LocalTime.class, DataTypes.TIME));

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "d", "t" }, DataTypes.DATE, DataTypes.TIME)) {
            final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                    () -> fixture.bind("UPDATE t SET d = ?, t = ? WHERE id = 1", 1.5, 5L));
            assertTrue(failure.getMessage().contains("CQL type date"), failure.getMessage());
            assertThrows(IllegalArgumentException.class, () -> fixture.bind("UPDATE t SET d = ?, t = ? WHERE id = 1", LocalDate.EPOCH, 0.25));
            assertThrows(IllegalArgumentException.class,
                    () -> fixture.bind("UPDATE t SET d = ?, t = ? WHERE id = 1", LocalDate.EPOCH, Optional.of(Double.NaN)));
            assertTrue(fixture.binds.isEmpty());

            final Object[] bound = fixture.bind("UPDATE t SET d = ?, t = ? WHERE id = 1", LocalDate.EPOCH, LocalTime.NOON);
            assertEquals(LocalDate.EPOCH, bound[0]);
            assertEquals(LocalTime.NOON, bound[1]);
        }
    }

    @Test
    void convertedDayOutsideCqlDateRangeIsRejected() throws Throwable {
        final ZoneId zone = ZoneId.systemDefault();
        final long firstMillisAfterMax = MAX_DAY.plusDays(1).atStartOfDay(zone).toInstant().toEpochMilli();
        final long firstMillisOfMin = MIN_DAY.atStartOfDay(zone).toInstant().toEpochMilli();

        assertEquals(MAX_DAY, invokeToBindValue(firstMillisAfterMax - 1, LocalDate.class, DataTypes.DATE));
        assertEquals(MIN_DAY, invokeToBindValue(firstMillisOfMin, LocalDate.class, DataTypes.DATE));
        assertEquals(MAX_DAY, invokeToBindValue(BigInteger.valueOf(firstMillisAfterMax - 1), LocalDate.class, DataTypes.DATE));

        for (final Object number : new Object[] { firstMillisAfterMax, firstMillisOfMin - 1, Long.MAX_VALUE, -Long.MAX_VALUE, Long.MIN_VALUE,
                200_000_000_000_000_000L, BigInteger.valueOf(firstMillisAfterMax), (double) (firstMillisAfterMax + 86_400_000L) }) {
            final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                    () -> invokeToBindValue(number, LocalDate.class, DataTypes.DATE), String.valueOf(number));
            assertTrue(failure.getMessage().contains("of CQL type date without changing it"), failure.getMessage());
            assertTrue(failure.getMessage().contains("outside the range of a CQL date (" + MIN_DAY + " to " + MAX_DAY + ")"), failure.getMessage());
        }

        for (final Object source : new Object[] { "+9999999-01-01", Instant.ofEpochMilli(Long.MAX_VALUE), new Date(Long.MAX_VALUE),
                MAX_DAY.plusDays(1).toString(), MIN_DAY.minusDays(1).toString() }) {
            assertThrows(IllegalArgumentException.class, () -> invokeToBindValue(source, LocalDate.class, DataTypes.DATE), String.valueOf(source));
        }

        assertEquals(MAX_DAY, invokeToBindValue(MAX_DAY.toString(), LocalDate.class, DataTypes.DATE));
        assertEquals(MIN_DAY, invokeToBindValue(MIN_DAY.toString(), LocalDate.class, DataTypes.DATE));
        assertEquals(Instant.ofEpochMilli(Long.MAX_VALUE).atZone(zone).toLocalTime(), invokeToBindValue(Long.MAX_VALUE, LocalTime.class, DataTypes.TIME));
        assertEquals(Instant.ofEpochMilli(Long.MAX_VALUE), invokeToBindValue(Long.MAX_VALUE, Instant.class, DataTypes.TIMESTAMP));
    }

    @Test
    void nativeLocalDateOutsideCqlDateRangeIsRejectedOnEveryBindPath() {
        assertEquals(MIN_DAY, storedDate(ABOVE_MAX));
        assertEquals(MAX_DAY, storedDate(BELOW_MIN));

        final String positional = "UPDATE t SET day = ? WHERE id = ?";
        final String named = "UPDATE t SET day = :day WHERE id = :id";

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "day", "id" }, DataTypes.DATE, DataTypes.INT)) {
            for (final LocalDate day : List.of(MIN_DAY, MAX_DAY, LocalDate.EPOCH, LocalDate.of(2026, 11, 21))) {
                assertEquals(day, storedDate(fixture.bind(positional, day, 1)[0]));
                assertEquals(day, storedDate(fixture.bind(positional, List.of(day, 1))[0]));
                assertEquals(day, storedDate(fixture.bind(positional, (Object) new Object[] { day, 1 })[0]));
                assertEquals(day, storedDate(fixture.bind(named, day, 1)[0]));
                assertEquals(day, storedDate(fixture.bind(named, dayParams(day))[0]));
                assertEquals(day, storedDate(fixture.bind(positional, dayParams(day))[0]));
                assertEquals(day, storedDate(fixture.bind(named, new DayBean(day, 1))[0]));
            }

            for (final LocalDate day : List.of(ABOVE_MAX, BELOW_MIN, LocalDate.MAX, LocalDate.MIN)) {
                assertDateOutOfRange("date", () -> fixture.bind(positional, day, 1));
                assertDateOutOfRange("date", () -> fixture.bind(positional, List.of(day, 1)));
                assertDateOutOfRange("date", () -> fixture.bind(positional, (Object) new Object[] { day, 1 }));
                assertDateOutOfRange("date", () -> fixture.bind(named, day, 1));
                assertDateOutOfRange("date", () -> fixture.bind(named, dayParams(day)));
                assertDateOutOfRange("date", () -> fixture.bind(positional, dayParams(day)));
                assertDateOutOfRange("date", () -> fixture.bind(named, new DayBean(day, 1)));
                assertDateOutOfRange("date", () -> fixture.executor.prepareBatchUpdateStatement(positional,
                        List.of(List.of(LocalDate.EPOCH, 1), List.of(day, 2)), BatchType.UNLOGGED));
            }

            final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> fixture.bind(positional, ABOVE_MAX, 1));
            assertTrue(failure.getMessage().startsWith("Cannot bind LocalDate value " + ABOVE_MAX + " to parameter 'day' (index 0) of CQL type date"),
                    failure.getMessage());
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "day" }, DataTypes.DATE)) {
            assertEquals(MAX_DAY, storedDate(fixture.bind("SELECT * FROM t WHERE day = ?", MAX_DAY)[0]));
            assertEquals(MIN_DAY, storedDate(fixture.bind("SELECT * FROM t WHERE day = ?", List.of(MIN_DAY))[0]));
            assertDateOutOfRange("date", () -> fixture.bind("SELECT * FROM t WHERE day = ?", ABOVE_MAX));
            assertDateOutOfRange("date", () -> fixture.bind("SELECT * FROM t WHERE day = :day", BELOW_MIN));
            assertDateOutOfRange("date", () -> fixture.bind("SELECT * FROM t WHERE day = ?", List.of(ABOVE_MAX)));
            assertDateOutOfRange("date", () -> fixture.bind("SELECT * FROM t WHERE day = ?", Map.of("day", ABOVE_MAX)));
            assertDateOutOfRange("date", () -> fixture.bind("SELECT * FROM t WHERE day = ?", Optional.of(ABOVE_MAX)));
        }
    }

    @Test
    void wrappedAndCollectionAndUdtLocalDatesOutsideCqlDateRangeAreRejected() throws Throwable {
        final String query = "UPDATE t SET day = ? WHERE id = ?";

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "day", "id" }, DataTypes.DATE, DataTypes.INT)) {
            assertEquals(MAX_DAY, storedDate(fixture.bind(query, Optional.of(MAX_DAY), 1)[0]));
            assertEquals(MIN_DAY, storedDate(fixture.bind(query, Nullable.of(MIN_DAY), 1)[0]));
            assertEquals(MIN_DAY, storedDate(fixture.bind(query, Holder.of(MIN_DAY), 1)[0]));
            assertEquals(MAX_DAY, storedDate(fixture.bind(query, Optional.of(Optional.of(MAX_DAY)), 1)[0]));
            assertEquals(MAX_DAY, storedDate(fixture.bind("UPDATE t SET day = :day WHERE id = :id", new OptionalDayBean(Optional.of(MAX_DAY), 1))[0]));

            assertDateOutOfRange("date", () -> fixture.bind(query, Optional.of(ABOVE_MAX), 1));
            assertDateOutOfRange("date", () -> fixture.bind(query, Nullable.of(BELOW_MIN), 1));
            assertDateOutOfRange("date", () -> fixture.bind(query, Holder.of(ABOVE_MAX), 1));
            assertDateOutOfRange("date", () -> fixture.bind(query, Optional.of(Optional.of(ABOVE_MAX)), 1));
            assertDateOutOfRange("date", () -> fixture.bind("UPDATE t SET day = :day WHERE id = :id", dayParams(Optional.of(ABOVE_MAX))));
            assertDateOutOfRange("date", () -> fixture.bind("UPDATE t SET day = :day WHERE id = :id", new OptionalDayBean(Optional.of(ABOVE_MAX), 1)));
        }

        final DefaultCodecRegistry optionalRegistry = new DefaultCodecRegistry("optional-date");
        optionalRegistry.register(ExtraTypeCodecs.optionalOf(TypeCodecs.DATE));
        try (Fixture fixture = new Fixture(optionalRegistry, false, new String[] { "day", "id" }, DataTypes.DATE, DataTypes.INT)) {
            assertEquals(Optional.of(MAX_DAY), fixture.bind(query, Optional.of(MAX_DAY), 1)[0]);
            assertEquals(Optional.empty(), fixture.bind(query, Optional.empty(), 1)[0]);
            assertDateOutOfRange("date", () -> fixture.bind(query, Optional.of(ABOVE_MAX), 1));
            assertDateOutOfRange("date", () -> fixture.bind(query, Optional.of(BELOW_MIN), 1));
            assertDateOutOfRange("date", () -> fixture.bind("UPDATE t SET day = :day WHERE id = :id", dayParams(Optional.of(ABOVE_MAX))));
        }

        final String daysQuery = "UPDATE t SET days = ? WHERE id = ?";
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "days", "id" }, DataTypes.listOf(DataTypes.DATE), DataTypes.INT)) {
            assertEquals(List.of(MIN_DAY, MAX_DAY), fixture.bind(daysQuery, List.of(MIN_DAY, MAX_DAY), 1)[0]);
            assertEquals(List.of(), fixture.bind(daysQuery, List.of(), 1)[0]);
            assertDateOutOfRange("list<date>", () -> fixture.bind(daysQuery, List.of(LocalDate.EPOCH, ABOVE_MAX), 1));
            assertDateOutOfRange("list<date>", () -> fixture.bind(daysQuery, Optional.of(List.of(BELOW_MIN)), 1));
            assertDateOutOfRange("list<date>", () -> fixture.bind(daysQuery, new LocalDate[] { ABOVE_MAX }, 1));
            assertDateOutOfRange("list<date>", () -> fixture.bind(daysQuery, Set.of(ABOVE_MAX), 1));
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "days", "id" }, DataTypes.setOf(DataTypes.DATE), DataTypes.INT)) {
            assertEquals(Set.of(MIN_DAY, MAX_DAY), fixture.bind(daysQuery, Set.of(MIN_DAY, MAX_DAY), 1)[0]);
            assertDateOutOfRange("set<date>", () -> fixture.bind(daysQuery, Set.of(LocalDate.EPOCH, BELOW_MIN), 1));
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "days", "id" }, DataTypes.mapOf(DataTypes.TEXT, DataTypes.DATE),
                DataTypes.INT)) {
            assertEquals(Map.of("a", MAX_DAY), fixture.bind(daysQuery, Map.of("a", MAX_DAY), 1)[0]);
            assertDateOutOfRange("map<text, date>", () -> fixture.bind(daysQuery, Map.of("a", LocalDate.EPOCH, "b", ABOVE_MAX), 1));
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "days", "id" },
                DataTypes.mapOf(DataTypes.DATE, DataTypes.frozenListOf(DataTypes.DATE)), DataTypes.INT)) {
            assertEquals(Map.of(MIN_DAY, List.of(MAX_DAY)), fixture.bind(daysQuery, Map.of(MIN_DAY, List.of(MAX_DAY)), 1)[0]);
            assertDateOutOfRange("map<date, list<date>>", () -> fixture.bind(daysQuery, Map.of(ABOVE_MAX, List.of(MAX_DAY)), 1));
            assertDateOutOfRange("map<date, list<date>>", () -> fixture.bind(daysQuery, Map.of(MIN_DAY, List.of(MAX_DAY, BELOW_MIN)), 1));
        }

        final DefaultCodecRegistry arrayRegistry = new DefaultCodecRegistry("array-date");
        arrayRegistry.register(ExtraTypeCodecs.listToArrayOf(TypeCodecs.DATE));
        try (Fixture fixture = new Fixture(arrayRegistry, false, new String[] { "days" }, DataTypes.listOf(DataTypes.DATE))) {
            final PreparedStatement prepared = fixture.executor.prepare("UPDATE t SET days = ?");
            fixture.executor.bind(prepared, (Object) new LocalDate[] { MIN_DAY, MAX_DAY });
            assertDateOutOfRange("list<date>", () -> fixture.executor.bind(prepared, (Object) new LocalDate[] { MIN_DAY, ABOVE_MAX }));
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "days", "id" }, DataTypes.listOf(DataTypes.TEXT), DataTypes.INT)) {
            final PreparedStatement prepared = fixture.executor.prepare(daysQuery);
            fixture.executor.bind(prepared, List.of(ABOVE_MAX), 1);
            fixture.executor.bind(prepared, ABOVE_MAX, ABOVE_MAX);
        }

        final UserDefinedType udt = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("u"))
                .withField(CqlIdentifier.fromInternal("day"), DataTypes.DATE)
                .withField(CqlIdentifier.fromInternal("days"), DataTypes.frozenListOf(DataTypes.DATE))
                .withField(CqlIdentifier.fromInternal("by_day"), DataTypes.frozenMapOf(DataTypes.DATE, DataTypes.INT))
                .build();

        assertEquals(MAX_DAY, invokeSetUdtField(udt, 0, MAX_DAY).getLocalDate(0));
        assertEquals(MIN_DAY, invokeSetUdtField(udt, 0, MIN_DAY).getLocalDate(0));
        assertEquals(MIN_DAY, invokeSetUdtField(udt, 0, Optional.of(MIN_DAY)).getLocalDate(0));
        assertEquals(List.of(MIN_DAY, MAX_DAY), invokeSetUdtField(udt, 1, List.of(MIN_DAY, MAX_DAY)).getList(1, LocalDate.class));
        assertEquals(Map.of(MAX_DAY, 1), invokeSetUdtField(udt, 2, Map.of(MAX_DAY, 1)).getMap(2, LocalDate.class, Integer.class));

        assertDateOutOfRange("date", () -> invokeSetUdtField(udt, 0, ABOVE_MAX));
        assertDateOutOfRange("date", () -> invokeSetUdtField(udt, 0, BELOW_MIN));
        assertDateOutOfRange("date", () -> invokeSetUdtField(udt, 0, Optional.of(ABOVE_MAX)));
        assertDateOutOfRange("list<date>", () -> invokeSetUdtField(udt, 1, List.of(MAX_DAY, ABOVE_MAX)));
        assertDateOutOfRange("map<date, int>", () -> invokeSetUdtField(udt, 2, Map.of(BELOW_MIN, 1)));

        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> invokeSetUdtField(udt, 0, ABOVE_MAX));
        assertTrue(failure.getMessage().startsWith("Cannot set LocalDate value " + ABOVE_MAX + " to UDT field 'day' (index 0) of CQL type date"),
                failure.getMessage());

        final DefaultCodecRegistry nestedOptReg = new DefaultCodecRegistry("nested-optional-date");
        nestedOptReg.register(ExtraTypeCodecs.optionalOf(TypeCodecs.DATE));
        final UserDefinedType attachedType = new UserDefinedTypeBuilder("ks", "dates").withField("day", DataTypes.DATE)
                .withAttachmentPoint(attachmentPoint(nestedOptReg))
                .build();
        final var udtCodec = UDTCodec.create(attachedType, Map.class);
        final var valid = udtCodec.encode(Map.of("day", Holder.of(Optional.of(MAX_DAY))), ProtocolVersion.V4);
        assertEquals(MAX_DAY, udtCodec.decode(valid, ProtocolVersion.V4).get("day"));
        final IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> udtCodec.encode(Map.of("day", Holder.of(Optional.of(ABOVE_MAX))), ProtocolVersion.V4));
        assertTrue(error.getMessage().contains("UDT field 'day' (index 0)") && error.getMessage().contains(ABOVE_MAX.toString()), error.getMessage());
    }

    @Test
    @SuppressWarnings("rawtypes")
    void containerCodecAcceptanceDoesNotDependOnEarlierBindsAndLateRegistrationApplies() {
        final String query = "UPDATE t SET data = ? WHERE id = ?";
        final List<Object> mixed = List.of("a", 1);
        final List<Object> strings = List.of("a", "b");
        assertSame(mixed.getClass(), strings.getClass());

        for (final boolean mixedFirst : new boolean[] { true, false }) {
            final DefaultCodecRegistry registry = new DefaultCodecRegistry("all-strings-" + mixedFirst);
            registry.register(allStringsListCodec());

            try (Fixture fixture = new Fixture(registry, false, new String[] { "data", "id" }, DataTypes.TEXT, DataTypes.INT)) {
                if (mixedFirst) {
                    assertEquals("[\"a\", 1]", fixture.bind(query, mixed, 1)[0]);
                }
                for (int i = 0; i < 2; i++) {
                    assertSame(strings, fixture.bind(query, strings, 1)[0], "mixedFirst=" + mixedFirst);
                    assertEquals("[\"a\", 1]", fixture.bind(query, mixed, 1)[0], "mixedFirst=" + mixedFirst);
                    assertSame(strings, fixture.bind(query, Optional.of(strings), 1)[0], "mixedFirst=" + mixedFirst);
                }
            }
        }

        final DefaultCodecRegistry lateRegistry = new DefaultCodecRegistry("late-container");
        try (Fixture fixture = new Fixture(lateRegistry, false, new String[] { "data", "id" }, DataTypes.TEXT, DataTypes.INT)) {
            final List<String> list = List.of("k");
            final Map<String, String> map = Map.of("k", "v");
            final String[] array = { "k" };

            assertEquals("[\"k\"]", fixture.bind(query, list, 1)[0]);
            assertEquals("{\"k\": \"v\"}", fixture.bind(query, map, 1)[0]);
            assertInstanceOf(String.class, fixture.bind(query, array, 1)[0]);

            lateRegistry.register(allStringsListCodec());
            lateRegistry.register(new MappingCodec<>(TypeCodecs.TEXT, GenericType.of(Map.class)) {
                @Override
                protected Map innerToOuter(final String value) {
                    return Map.of("raw", value);
                }

                @Override
                protected String outerToInner(final Map value) {
                    return "MAP:" + value;
                }
            });
            lateRegistry.register(new MappingCodec<>(TypeCodecs.TEXT, GenericType.of(String[].class)) {
                @Override
                protected String[] innerToOuter(final String value) {
                    return new String[] { value };
                }

                @Override
                protected String outerToInner(final String[] value) {
                    return "ARRAY:" + List.of(value);
                }
            });

            assertSame(list, fixture.bind(query, list, 1)[0]);
            assertSame(map, fixture.bind(query, map, 1)[0]);
            assertSame(array, fixture.bind(query, array, 1)[0]);
        }
    }

    @Test
    void fractionalAndOtherFractionalNumbersBoundToIntegerColumnsAreRejected() {
        final String update = "UPDATE t SET v = ? WHERE id = 1";
        final DataType[] integerTypes = { DataTypes.TINYINT, DataTypes.SMALLINT, DataTypes.INT, DataTypes.BIGINT, DataTypes.VARINT, DataTypes.COUNTER };
        final Object[] fractions = { 1.5d, -0.5d, 1.5f, new BigDecimal("1.5"), new BigDecimal("-2.25") };
        final List<Executable> checks = new ArrayList<>();

        for (final DataType type : integerTypes) {
            for (final Object value : fractions) {
                checks.add(() -> {
                    try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "v" }, type)) {
                        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> fixture.executor.execute(update, value),
                                value + " -> " + type);
                        assertTrue(e.getMessage().contains("parameter 'v' (index 0)"), e.getMessage());
                        assertTrue(e.getMessage().contains("value " + value + " "), e.getMessage());
                        assertTrue(e.getMessage().contains("CQL type " + type.asCql(false, true)), e.getMessage());
                        assertEquals(0, fixture.binds.size());
                    }
                });
            }
        }

        final DoubleAdder adder = new DoubleAdder();
        adder.add(1.5);
        for (final Object value : new Object[] { Fraction.of(3, 2), MutableDouble.of(1.5), MutableFloat.of(-2.5f), adder }) {
            for (final DataType type : new DataType[] { DataTypes.SMALLINT, DataTypes.INT, DataTypes.BIGINT, DataTypes.VARINT }) {
                checks.add(() -> {
                    try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "v" }, type)) {
                        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> fixture.executor.execute(update, value),
                                value + " -> " + type);
                        assertTrue(e.getMessage().contains("parameter 'v' (index 0)"), e.getMessage());
                        assertTrue(e.getMessage().contains("CQL type " + type.asCql(false, true) + " without changing it"), e.getMessage());
                        assertEquals(0, fixture.binds.size());
                    }
                });
            }
        }

        checks.add(() -> {
            try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "v" }, DataTypes.INT)) {
                assertThrows(IllegalArgumentException.class, () -> fixture.executor.execute(update, List.of(1.5d)));
                assertThrows(IllegalArgumentException.class, () -> fixture.executor.execute(update, (Object) new Object[] { 1.5d }));
                assertThrows(IllegalArgumentException.class, () -> fixture.executor.execute("UPDATE t SET v = :v WHERE id = 1", N.asMap("v", 1.5d)));
                assertThrows(IllegalArgumentException.class, () -> fixture.executor.execute("UPDATE t SET v = :v WHERE id = 1", new DoubleHolder(1.5d)));
                final IllegalArgumentException named = assertThrows(IllegalArgumentException.class,
                        () -> fixture.executor.execute("UPDATE t SET v = #{amount} WHERE id = 1", N.asMap("amount", 1.5d)));
                assertTrue(named.getMessage().contains("parameter 'amount' (index 0)"), named.getMessage());
                assertEquals(0, fixture.binds.size());
            }
        });
        checks.add(() -> {
            try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "a", "b" }, DataTypes.TEXT, DataTypes.BIGINT)) {
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                        () -> fixture.executor.execute("UPDATE t SET a = ?, b = ? WHERE id = 1", "x", 2.5d));
                assertTrue(e.getMessage().contains("parameter 'b' (index 1)"), e.getMessage());
                assertTrue(e.getMessage().contains("it would be bound as 2"), e.getMessage());
            }
        });

        assertAll(checks);
    }

    @Test
    void finiteNumbersBeyondFloatOrDoubleRangeAreRejectedAndExactOrInfiniteNumbersBind() {
        final BigInteger huge = BigInteger.TEN.pow(400);
        final DoubleAdder negativeInfinity = new DoubleAdder();
        negativeInfinity.add(Double.NEGATIVE_INFINITY);
        final List<Executable> checks = new ArrayList<>();

        for (final Object value : new Object[] { 1e300d, -1e39d, new BigDecimal("1e300"), huge, MutableDouble.of(1e300) }) {
            checks.add(() -> assertFloatOverflowRejected(DataTypes.FLOAT, value, "float"));
        }
        for (final Object value : new Object[] { new BigDecimal("1e400"), new BigDecimal("-1e400"), huge }) {
            checks.add(() -> assertFloatOverflowRejected(DataTypes.DOUBLE, value, "double"));
        }

        checks.add(() -> assertEquals(2, singleBound(DataTypes.INT, 2.0d)));
        checks.add(() -> assertEquals(3L, singleBound(DataTypes.BIGINT, new BigDecimal("3"))));
        checks.add(() -> assertEquals(3, singleBound(DataTypes.INT, new BigDecimal("3.000"))));
        checks.add(() -> assertEquals(300, singleBound(DataTypes.INT, new BigDecimal("3E+2"))));
        checks.add(() -> assertEquals(BigInteger.valueOf(-4), singleBound(DataTypes.VARINT, -4.0f)));
        checks.add(() -> assertEquals(0, singleBound(DataTypes.INT, -0.0d)));
        checks.add(() -> assertEquals((short) 7, singleBound(DataTypes.SMALLINT, 7L)));
        checks.add(() -> assertEquals(7L, singleBound(DataTypes.COUNTER, 7)));
        checks.add(() -> assertEquals(1.5d, singleBound(DataTypes.DOUBLE, 1.5f)));
        checks.add(() -> assertEquals(0.1f, singleBound(DataTypes.FLOAT, 0.1d)));
        checks.add(() -> assertEquals(Float.POSITIVE_INFINITY, singleBound(DataTypes.FLOAT, Double.POSITIVE_INFINITY)));
        checks.add(() -> assertEquals(Float.NaN, singleBound(DataTypes.FLOAT, Double.NaN)));
        checks.add(() -> assertEquals(new BigDecimal("1.5"), singleBound(DataTypes.DECIMAL, 1.5d)));
        checks.add(() -> assertEquals(Float.POSITIVE_INFINITY, singleBound(DataTypes.FLOAT, MutableDouble.of(Double.POSITIVE_INFINITY))));
        checks.add(() -> assertEquals(Double.NEGATIVE_INFINITY, singleBound(DataTypes.DOUBLE, MutableDouble.of(Double.NEGATIVE_INFINITY))));
        checks.add(() -> assertEquals(Double.POSITIVE_INFINITY, singleBound(DataTypes.DOUBLE, MutableFloat.of(Float.POSITIVE_INFINITY))));
        checks.add(() -> assertEquals(Float.NEGATIVE_INFINITY, singleBound(DataTypes.FLOAT, negativeInfinity)));
        checks.add(() -> assertEquals(2, singleBound(DataTypes.INT, Fraction.of(4, 2))));
        checks.add(() -> assertEquals(-3L, singleBound(DataTypes.BIGINT, MutableDouble.of(-3.0))));
        checks.add(() -> assertEquals(1L << 40, singleBound(DataTypes.BIGINT, new AtomicLong(1L << 40))));
        checks.add(() -> assertEquals(1.5f, singleBound(DataTypes.FLOAT, Fraction.of(3, 2))));
        checks.add(() -> assertThrows(ArithmeticException.class, () -> singleBound(DataTypes.INT, 1L << 40)));
        checks.add(() -> assertThrows(ArithmeticException.class, () -> singleBound(DataTypes.TINYINT, 128)));
        checks.add(() -> assertThrows(ArithmeticException.class, () -> singleBound(DataTypes.INT, Double.NaN)));
        checks.add(() -> assertEquals("abc", singleBound(DataTypes.INT, "abc")));
        checks.add(() -> assertEquals("1.5", singleBound(DataTypes.INT, "1.5")));

        final DataType mapType = DataTypes.mapOf(DataTypes.TEXT, DataTypes.INT);
        checks.add(() -> assertSame("abc", singleBound(mapType, "abc")));
        checks.add(() -> assertSame(Instant.EPOCH, singleBound(mapType, Instant.EPOCH)));
        checks.add(() -> assertEquals(Map.of("a", 1), singleBound(mapType, "{\"a\": 1}")));

        assertAll(checks);
    }

    @Test
    void wrappedValuesBindThroughContentCodecWrapperCodecOrBareValueRules() {
        final DataType custom = DataTypes.custom("com.example.PayloadType");
        final MutableCodecRegistry registry = payloadRegistry(custom);
        final WrapPayload payload = new WrapPayload(7);
        final List<Executable> checks = new ArrayList<>();

        for (final DataType type : new DataType[] { DataTypes.BLOB, custom, DataTypes.TEXT }) {
            final String name = type.asCql(false, true);
            checks.add(() -> assertSame(payload, boundWithKey(registry, type, payload), "bare -> " + name));
            for (final Object wrapped : new Object[] { Optional.of(payload), com.landawn.abacus.util.u.Optional.of(payload), Nullable.of(payload),
                    Holder.of(payload), Optional.of(Nullable.of(payload)) }) {
                checks.add(() -> assertSame(payload, boundWithKey(registry, type, wrapped), wrapped + " -> " + name));
            }
        }

        checks.add(() -> assertEquals("P:7",
                TypeCodecs.TEXT.decode(registry.codecFor(DataTypes.TEXT, payload).encode(payload, ProtocolVersion.V4), ProtocolVersion.V4)));
        checks.add(() -> assertEquals("{\"n\": 7}", N.convert(payload, String.class)));
        checks.add(() -> {
            try (Fixture fixture = new Fixture(registry, false, new String[] { "id", "payload" }, DataTypes.INT, custom)) {
                final WrapPayloadEntity entity = new WrapPayloadEntity();
                entity.setId(1);
                entity.setPayload(Optional.of(payload));
                fixture.executor.insert(entity);
                assertEquals(1, fixture.binds.get(0)[0]);
                assertSame(payload, fixture.binds.get(0)[1]);
            }
        });
        checks.add(() -> {
            final Optional<WrapPayload> wrapped = Optional.of(payload);
            assertSame(wrapped, boundWithKey(CodecRegistry.DEFAULT, DataTypes.BLOB, wrapped));
        });
        checks.add(() -> assertEquals("{\"n\": 7}", boundWithKey(CodecRegistry.DEFAULT, DataTypes.TEXT, Optional.of(payload))));
        checks.add(() -> assertNull(boundWithKey(registry, custom, Optional.empty())));
        checks.add(() -> assertNull(boundWithKey(registry, DataTypes.TEXT, Optional.empty())));

        // A codec registered for the wrapper class itself still takes precedence.
        final MutableCodecRegistry wrapperRegistry = payloadRegistry(custom);
        wrapperRegistry.register(new MappingCodec<>(TypeCodecs.TEXT, new GenericType<Optional<WrapPayload>>() {
        }) {
            @Override
            protected Optional<WrapPayload> innerToOuter(final String value) {
                return Optional.ofNullable(value == null ? null : new WrapPayload(Integer.parseInt(value.substring(4))));
            }

            @Override
            protected String outerToInner(final Optional<WrapPayload> value) {
                return value == null ? null : value.map(p -> "OPT:" + p.n()).orElse(null);
            }
        });
        final Optional<WrapPayload> wrappedForOuter = Optional.of(new WrapPayload(7));
        checks.add(() -> assertSame(wrappedForOuter, boundWithKey(wrapperRegistry, DataTypes.TEXT, wrappedForOuter)));

        // Present wrapper contents follow the bare value conversion rules.
        for (final Object[] lossy : new Object[][] { { DataTypes.INT, Optional.of(1.5), "Double value 1.5" },
                { DataTypes.INT, Nullable.of(Fraction.of(3, 2)), "Fraction value 3/2" },
                { DataTypes.BIGINT, Optional.of(Optional.of(2.5)), "Double value 2.5" }, { DataTypes.FLOAT, Holder.of(1e300), "Double value 1.0E300" } }) {
            checks.add(() -> {
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                        () -> boundWithKey(CodecRegistry.DEFAULT, (DataType) lossy[0], lossy[1]), lossy[1].toString());
                assertTrue(e.getMessage().contains("Cannot bind " + lossy[2]) && e.getMessage().contains("parameter 'v' (index 0)"), e.getMessage());
            });
        }

        checks.add(() -> assertEquals(1.5, boundWithKey(CodecRegistry.DEFAULT, DataTypes.DOUBLE, Optional.of(1.5))));
        checks.add(() -> assertEquals(5L, boundWithKey(CodecRegistry.DEFAULT, DataTypes.BIGINT, Optional.of(5))));
        checks.add(() -> assertEquals(5, boundWithKey(CodecRegistry.DEFAULT, DataTypes.INT, OptionalInt.of(5))));
        checks.add(() -> assertEquals("x", boundWithKey(CodecRegistry.DEFAULT, DataTypes.TEXT, Holder.of("x"))));
        checks.add(() -> {
            final Optional<String> text = Optional.of("abc");
            assertSame(text, boundWithKey(CodecRegistry.DEFAULT, DataTypes.INT, text));
        });
        checks.add(() -> assertNull(boundWithKey(CodecRegistry.DEFAULT, DataTypes.INT, Optional.empty())));
        checks.add(() -> assertNull(boundWithKey(CodecRegistry.DEFAULT, DataTypes.TEXT, Nullable.empty())));

        assertAll(checks);
    }

    @Test
    void defaultCodecRegistrySubclassWithExtraHelperMethodKeepsStockLookup() {
        final DefaultCodecRegistry subclass = new DefaultCodecRegistry("helper-subclass") {
            @SuppressWarnings("unused")
            public String helperTag() {
                return "ok";
            }
        };

        assertEquals(7L, boundWithKey(subclass, DataTypes.BIGINT, 7));
    }

    @Test
    void codecRegistryReturningNullCodecFallsBackToConversion() {
        final CodecRegistry nullCodecRegistry = mock(CodecRegistry.class);
        when(nullCodecRegistry.codecFor(any(DataType.class), any(Object.class))).thenReturn(null);

        assertEquals(7L, boundWithKey(nullCodecRegistry, DataTypes.BIGINT, 7));
    }

    @Test
    void containerCodecNotFoundFallsBackToDefaultProtocolVersionWhenContextVersionIsNull() {
        final PreparedStatement prepared = mock(PreparedStatement.class);
        final ColumnDefinitions vars = variableDefinitions(new String[] { "tags" }, DataTypes.listOf(DataTypes.INT));
        final ClassCastException cause = new ClassCastException("cannot encode element");
        when(prepared.getVariableDefinitions()).thenReturn(vars);
        when(prepared.bind(any(Object[].class))).thenThrow(cause);

        final CqlSession session = sessionFor(CodecRegistry.DEFAULT, prepared);
        when(session.getContext().getProtocolVersion()).thenReturn(null);

        try (CassandraExecutor executor = new CassandraExecutor(session)) {
            assertSame(cause, assertThrows(ClassCastException.class, () -> executor.execute("UPDATE t SET tags = ? WHERE id = 1", List.of(1))));
        }
        verify(session.getContext()).getProtocolVersion();
    }

    @Test
    void inetAddressElementInParameterizedComparableTargetFormatsAsHostAddress() throws Exception {
        final Row row = mock(Row.class);
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);
        final ColumnDefinition column = mock(ColumnDefinition.class);
        when(row.getColumnDefinitions()).thenReturn(columns);
        when(columns.size()).thenReturn(1);
        when(columns.get(0)).thenReturn(column);
        when(column.getName()).thenReturn(CqlIdentifier.fromInternal("hosts"));
        when(column.getType()).thenReturn(DataTypes.listOf(DataTypes.INET));
        when(row.getObject(0)).thenReturn(List.of(InetAddress.getByName("127.0.0.1")));

        final ComparableHostsBean bean = CassandraExecutor.toEntity(row, ComparableHostsBean.class);
        assertEquals(List.of("127.0.0.1"), bean.getHosts());
    }

    public static class ComparableHostsBean {
        private List<Comparable<String>> hosts;

        public List<Comparable<String>> getHosts() {
            return hosts;
        }

        public void setHosts(final List<Comparable<String>> hosts) {
            this.hosts = hosts;
        }
    }

    // ---- helpers and fixtures ----

    private static Object singleBound(final DataType type, final Object value) {
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "v" }, type)) {
            return fixture.bind("UPDATE t SET v = ? WHERE id = 1", value)[0];
        }
    }

    private static Object boundWithKey(final CodecRegistry registry, final DataType type, final Object value) {
        try (Fixture fixture = new Fixture(registry, false, new String[] { "v", "id" }, type, DataTypes.INT)) {
            return fixture.bind("UPDATE t SET v = ? WHERE id = ?", value, 1)[0];
        }
    }

    private static void assertFloatOverflowRejected(final DataType type, final Object value, final String cqlType) {
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "v" }, type)) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> fixture.executor.execute("UPDATE t SET v = ? WHERE id = 1", value), value + " -> " + type);
            assertTrue(
                    e.getMessage().contains("parameter 'v' (index 0)") && e.getMessage().contains("CQL type " + cqlType) && e.getMessage().contains("Infinity"),
                    e.getMessage());
            assertEquals(0, fixture.binds.size());
        }
    }

    private static MutableCodecRegistry payloadRegistry(final DataType custom) {
        final MutableCodecRegistry registry = new DefaultCodecRegistry("wrapper-codec");
        registry.register(new MappingCodec<>(TypeCodecs.TEXT, GenericType.of(WrapPayload.class)) {
            @Override
            protected WrapPayload innerToOuter(final String value) {
                return value == null ? null : new WrapPayload(Integer.parseInt(value.substring(2)));
            }

            @Override
            protected String outerToInner(final WrapPayload value) {
                return value == null ? null : "P:" + value.n();
            }
        }, payloadBlobCodec(TypeCodecs.BLOB), payloadBlobCodec(TypeCodecs.custom(custom)));
        return registry;
    }

    private static TypeCodec<WrapPayload> payloadBlobCodec(final TypeCodec<ByteBuffer> inner) {
        return new MappingCodec<>(inner, GenericType.of(WrapPayload.class)) {
            @Override
            protected WrapPayload innerToOuter(final ByteBuffer value) {
                return value == null ? null : new WrapPayload(value.duplicate().get());
            }

            @Override
            protected ByteBuffer outerToInner(final WrapPayload value) {
                return value == null ? null : ByteBuffer.wrap(new byte[] { (byte) value.n() });
            }
        };
    }

    public static class DoubleHolder {
        private double v;

        public DoubleHolder() {
        }

        public DoubleHolder(final double v) {
            this.v = v;
        }

        public double getV() {
            return v;
        }

        public void setV(final double v) {
            this.v = v;
        }
    }

    public static final class WrapPayload {
        private final int n;

        public WrapPayload(final int n) {
            this.n = n;
        }

        public int n() {
            return n;
        }

        @Override
        public String toString() {
            return "WrapPayload(" + n + ")";
        }
    }

    public static class WrapPayloadEntity {
        private int id;
        private Optional<WrapPayload> payload = Optional.empty();

        public int getId() {
            return id;
        }

        public void setId(final int id) {
            this.id = id;
        }

        public Optional<WrapPayload> getPayload() {
            return payload;
        }

        public void setPayload(final Optional<WrapPayload> payload) {
            this.payload = payload;
        }
    }

    private static Fixture capture(final CodecRegistry registry, final DataType type) {
        return new Fixture(registry, false, new String[] { "c" }, type);
    }

    private static Fixture bigintFixture(final CodecRegistry registry) {
        return new Fixture(registry, true, new String[] { "c", "id" }, DataTypes.BIGINT, DataTypes.INT);
    }

    private static TypeCodec<Integer> integerAsBigint() {
        return mappedCodec(TypeCodecs.BIGINT, Integer.class, Integer::longValue, Long::intValue);
    }

    private static AttachmentPoint attachmentPoint(final CodecRegistry registry) {
        return new AttachmentPoint() {
            @Override
            public ProtocolVersion getProtocolVersion() {
                return ProtocolVersion.V4;
            }

            @Override
            public CodecRegistry getCodecRegistry() {
                return registry;
            }
        };
    }

    private static UserDefinedType contactUserType() {
        final CodecRegistry registry = new DefaultCodecRegistry("contact-udt");
        return new DefaultUserDefinedType(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("contact"), false,
                List.of(CqlIdentifier.fromInternal("name")), List.of(DataTypes.TEXT), attachmentPoint(registry));
    }

    private static CassandraExecutor realPreparedExecutor(final String query, final String[] names, final DataType... types) {
        return realPreparedExecutor(CodecRegistry.DEFAULT, query, names, types);
    }

    private static CassandraExecutor realPreparedExecutor(final CodecRegistry registry, final String query, final String[] names, final DataType... types) {
        final ColumnDefinitions variables = variableDefinitions(names, types);
        final PreparedStatement prepared = new DefaultPreparedStatement(ByteBuffer.wrap(new byte[] { 1 }), query, variables, List.of(), null, definitions(),
                null, Map.of(), null, null, null, null, null, Map.of(), null, null, null, 0, null, null, false, registry, ProtocolVersion.DEFAULT);
        return new CassandraExecutor(sessionFor(registry, prepared));
    }

    private static String hex(final ByteBuffer b) {
        if (b == null) {
            return "null";
        }
        final StringBuilder sb = new StringBuilder();
        final ByteBuffer d = b.duplicate();
        while (d.hasRemaining()) {
            sb.append(String.format("%02x", d.get()));
        }
        return sb.toString();
    }

    private static String probeToken(final String query, final String[] names, final DataType[] types, final Supplier<Object[]> params) {
        try (CassandraExecutor executor = realPreparedExecutor(query, names, types)) {
            final BoundStatement bound = executor.prepareStatement(query, params.get());
            final StringBuilder sb = new StringBuilder();
            for (int i = 0; i < names.length; i++) {
                sb.append(hex(bound.getBytesUnsafe(i))).append(' ');
            }
            return sb.toString().trim();
        }
    }

    private static Object invokeToBindValue(final Object value, final Class<?> javaClass, final DataType colType) throws Throwable {
        final Method method = CassandraExecutor.class.getDeclaredMethod("toBindValue", Object.class, Class.class, DataType.class, ColumnDefinitions.class,
                Map.class, int.class);
        method.setAccessible(true);
        try {
            return method.invoke(null, value, javaClass, colType, mock(ColumnDefinitions.class), null, 0);
        } catch (final InvocationTargetException e) {
            throw e.getCause();
        }
    }

    private static UdtValue invokeSetUdtField(final UserDefinedType udt, final int index, final Object value) throws Throwable {
        final UdtValue udtValue = udt.newValue();
        final Method method = CassandraExecutor.class.getDeclaredMethod("setUdtField", UserDefinedType.class, UdtValue.class, int.class, Object.class,
                boolean.class);
        method.setAccessible(true);
        try {
            method.invoke(null, udt, udtValue, index, value, false);
        } catch (final InvocationTargetException e) {
            throw e.getCause();
        }
        return udtValue;
    }

    private static void assertDateOutOfRange(final String cqlType, final Executable executable) {
        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, executable);
        assertTrue(failure.getMessage().contains("of CQL type " + cqlType + " without changing it"), failure.getMessage());
        assertTrue(failure.getMessage().contains("outside the range of a CQL date (" + MIN_DAY + " to " + MAX_DAY + ")"), failure.getMessage());
    }

    private static LocalDate storedDate(final Object bound) {
        return TypeCodecs.DATE.decode(TypeCodecs.DATE.encode(assertInstanceOf(LocalDate.class, bound), ProtocolVersion.DEFAULT), ProtocolVersion.DEFAULT);
    }

    private static Map<String, Object> dayParams(final Object day) {
        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("day", day);
        map.put("id", 1);
        return map;
    }

    @SuppressWarnings("rawtypes")
    private static MappingCodec<String, List> allStringsListCodec() {
        return new MappingCodec<>(TypeCodecs.TEXT, GenericType.of(List.class)) {
            @Override
            public boolean accepts(final Object value) {
                return value instanceof final List<?> list && list.stream().allMatch(e -> e instanceof String);
            }

            @Override
            protected List innerToOuter(final String value) {
                return List.of(value);
            }

            @Override
            protected String outerToInner(final List value) {
                return "LIST:" + value;
            }
        };
    }

    private static final class ZonedDateTimeCodec extends MappingCodec<Instant, ZonedDateTime> {
        ZonedDateTimeCodec() {
            super(TypeCodecs.TIMESTAMP, GenericType.of(ZonedDateTime.class));
        }

        @Override
        protected ZonedDateTime innerToOuter(final Instant value) {
            return value == null ? null : value.atZone(ZoneOffset.UTC);
        }

        @Override
        protected Instant outerToInner(final ZonedDateTime value) {
            return value == null ? null : value.toInstant();
        }
    }

    public static class Contact {
        private Long id;
        private String name;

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
    }

    public record KeyRecord(Long id, String name) {
    }

    public static class RenamedColumnEntity {
        private Long id;
        @Column("cnt")
        private Integer orderCount;

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }

        public Integer getOrderCount() {
            return orderCount;
        }

        public void setOrderCount(final Integer orderCount) {
            this.orderCount = orderCount;
        }
    }

    public static class TokenHolder {
        private Token t;

        public Token getT() {
            return t;
        }

        public void setT(final Token t) {
            this.t = t;
        }
    }

    public static class DayBean {
        private LocalDate day;
        private int id;

        public DayBean() {
        }

        public DayBean(final LocalDate day, final int id) {
            this.day = day;
            this.id = id;
        }

        public LocalDate getDay() {
            return day;
        }

        public void setDay(final LocalDate day) {
            this.day = day;
        }

        public int getId() {
            return id;
        }

        public void setId(final int id) {
            this.id = id;
        }
    }

    public static class OptionalDayBean {
        private Optional<LocalDate> day;
        private int id;

        public OptionalDayBean() {
        }

        public OptionalDayBean(final Optional<LocalDate> day, final int id) {
            this.day = day;
            this.id = id;
        }

        public Optional<LocalDate> getDay() {
            return day;
        }

        public void setDay(final Optional<LocalDate> day) {
            this.day = day;
        }

        public int getId() {
            return id;
        }

        public void setId(final int id) {
            this.id = id;
        }
    }
}
