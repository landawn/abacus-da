/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra.v3;

import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.ADDR;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.INT_TEXT;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.POSITIONAL;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.REGISTRY;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.SINGLE_POSITIONAL;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.assertEncoded;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.immediateFuture;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.mapOf;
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
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.sql.Timestamp;
import java.time.DayOfWeek;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collections;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.DoubleAdder;

import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.ArgumentCaptor;
import org.opentest4j.ValueWrapper;

import com.datastax.driver.core.CodecRegistry;
import com.datastax.driver.core.ColumnDefinitions;
import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.DataType;
import com.datastax.driver.core.Duration;
import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Statement;
import com.datastax.driver.core.Token;
import com.datastax.driver.core.TypeCodec;
import com.datastax.driver.core.UDTValue;
import com.datastax.driver.core.UserType;
import com.datastax.driver.core.exceptions.CodecNotFoundException;
import com.google.common.primitives.UnsignedLong;
import com.google.common.reflect.TypeToken;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.Fixture;
import com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.MappedCodec;
import com.landawn.abacus.da.cassandra.v3.CassandraExecutor.UDTCodec;
import com.landawn.abacus.util.Fraction;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.MutableDouble;
import com.landawn.abacus.util.MutableFloat;
import com.landawn.abacus.util.MutableInt;
import com.landawn.abacus.util.MutableLong;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.u.Nullable;
import com.landawn.abacus.util.u.OptionalBoolean;
import com.landawn.abacus.util.u.OptionalByte;
import com.landawn.abacus.util.u.OptionalChar;
import com.landawn.abacus.util.u.OptionalFloat;
import com.landawn.abacus.util.u.OptionalShort;

/**
 * Unit tests for driver 3 codec selection, codec fallback, and scalar/date/time/boolean/blob/inet/token/wrapper
 * parameter binding.
 */
@SuppressWarnings("deprecation")
class CassandraCodecAndBindingTest {

    private static final String UPDATE = "UPDATE t SET v = ? WHERE id = 1";
    private static final byte[] BYTES = { 1, 2, 3 };
    private static final String BASE64 = "AQID";
    private static final LocalDate DAY = LocalDate.of(2020, 1, 2);
    private static final LocalDate OUT_OF_RANGE = LocalDate.ofEpochDay(Integer.MAX_VALUE + 1L);
    private static final com.datastax.driver.core.LocalDate DRIVER_DAY = com.datastax.driver.core.LocalDate.fromYearMonthDay(2020, 1, 2);

    // ---- Codec fallback & selection ----

    @Test
    void missingScalarCodecIsPropagatedWithoutTryingToInferACollection() {
        final CodecRegistry registry = mock(CodecRegistry.class);
        final CodecNotFoundException failure = new CodecNotFoundException("missing", DataType.cint(), null);
        when(registry.codecFor(DataType.cint())).thenThrow(failure);
        try (CassandraTestFixture driver = new CassandraTestFixture(registry)) {
            driver.columns(DataType.cint(), "c");
            assertSame(failure, assertThrows(CodecNotFoundException.class, () -> driver.executor.prepareStatement(SINGLE_POSITIONAL, "3")));
            assertTrue(driver.values.isEmpty());
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void customDefaultCodecCanAcceptAnAlternateScalarButItsFailuresPropagate() {
        final CodecRegistry registry = mock(CodecRegistry.class);
        final TypeCodec<Object> codec = mock(TypeCodec.class);
        when(registry.codecFor(DataType.cint())).thenReturn(codec);
        final Object alternate = new StringBuilder("41");
        when(codec.accepts(alternate)).thenReturn(true);
        final NullPointerException failure = new NullPointerException("broken scalar codec");
        when(codec.accepts((Object) "42")).thenThrow(failure);
        try (CassandraTestFixture driver = new CassandraTestFixture(registry)) {
            driver.columns(DataType.cint(), "c");
            driver.executor.prepareStatement(SINGLE_POSITIONAL, alternate);
            assertSame(alternate, driver.values.getFirst()[0]);
            assertSame(failure, assertThrows(NullPointerException.class, () -> driver.executor.prepareStatement(SINGLE_POSITIONAL, "42")));
        }
    }

    @Test
    void byValueLookupFailureIsNotSilentlyTreatedAsAMissingCodec() {
        final CodecRegistry registry = mock(CodecRegistry.class);
        final IllegalArgumentException failure = new IllegalArgumentException("bad registration");
        when(registry.codecFor(DataType.cint(), (Object) "3")).thenThrow(failure);
        try (CassandraTestFixture driver = new CassandraTestFixture(registry)) {
            driver.columns(DataType.cint(), "c");
            assertSame(failure, assertThrows(IllegalArgumentException.class, () -> driver.executor.prepareStatement(SINGLE_POSITIONAL, "3")));
        }
    }

    @Test
    void missingRegistryStillAllowsStandardScalarConversion() {
        try (CassandraTestFixture driver = new CassandraTestFixture((CodecRegistry) null)) {
            driver.columns(DataType.cint(), "c");
            driver.executor.prepareStatement(SINGLE_POSITIONAL, "42");
            assertEquals(42, driver.values.getFirst()[0]);
        }
    }

    @Test
    void aFailedFieldLookupDistinguishesContainersFromScalars() {
        final CodecRegistry registry = mock(CodecRegistry.class);
        final UserType type = userType(registry, "event", "name", DataType.text());
        final var codec = UDTCodec.create(type, Map.class);
        final IllegalArgumentException failure = new IllegalArgumentException("lookup failed");
        final List<String> unexpectedList = List.of("a", "b");
        when(registry.codecFor(DataType.text(), (Object) unexpectedList)).thenThrow(failure);
        when(registry.codecFor(DataType.text(), (Object) "name")).thenThrow(failure);
        assertSame(failure, assertThrows(IllegalArgumentException.class, () -> codec.serialize(Map.of("name", "name"))));
        final CodecNotFoundException missing = assertThrows(CodecNotFoundException.class, () -> codec.serialize(Map.of("name", unexpectedList)));
        assertSame(failure, missing.getCause());
        assertEquals(DataType.text(), missing.getCqlType());
    }

    @Test
    void mixedTimeValuesUseAWriteOnlyCodec() {
        final CodecRegistry registry = new CodecRegistry();
        registry.register(new MappedCodec<>(LocalTime.class, TypeCodec.time(), LocalTime::toNanoOfDay, LocalTime::ofNanoOfDay));
        final List<Object> values = List.of(1L, LocalTime.ofNanoOfDay(42));
        try (CassandraTestFixture driver = new CassandraTestFixture(registry)) {
            driver.columns(DataType.list(DataType.time()), "c");
            driver.executor.prepareStatement(SINGLE_POSITIONAL, values);
            final ArgumentCaptor<TypeCodec<Object>> captured = ArgumentCaptor.captor();
            verify(driver.statements.getFirst()).set(eq(0), eq(values), captured.capture());
            final TypeCodec<Object> codec = captured.getValue();
            final ByteBuffer bytes = codec.serialize(values, ProtocolVersion.V4);
            assertEquals(List.of(1L, 42L), TypeCodec.list(TypeCodec.time()).deserialize(bytes.duplicate(), ProtocolVersion.V4));
            assertThrows(UnsupportedOperationException.class, () -> codec.deserialize(bytes, ProtocolVersion.V4));
            assertThrows(UnsupportedOperationException.class, () -> codec.parse("[1,42]"));
            assertThrows(UnsupportedOperationException.class, () -> codec.format(values));
        }
    }

    @Test
    void aScalarCodecRegisteredAfterAConversionIsUsed() {
        final CodecRegistry registry = new CodecRegistry();

        try (Fixture fixture = Fixture.of(registry, DataType.bigint())) {
            assertEquals(5L, fixture.bind(POSITIONAL, 5, 1)[0]);
            registry.register(integerAsBigint());
            assertEquals(5, fixture.bind(POSITIONAL, 5, 1)[0]);
            assertEquals(5L, fixture.bind(POSITIONAL, (short) 5, 1)[0]);
        }
    }

    @Test
    void aScalarCodecIsAskedForEveryValue() {
        final CodecRegistry registry = new CodecRegistry();
        registry.register(new MappedCodec<>(Integer.class, TypeCodec.bigint(), Integer::longValue, Long::intValue) {
            @Override
            public boolean accepts(final Object value) {
                return value instanceof final Integer number && number % 2 == 0;
            }
        });

        try (Fixture fixture = Fixture.of(registry, DataType.bigint())) {
            assertEquals(3L, fixture.bind(POSITIONAL, 3, 1)[0]);
            assertEquals(4, fixture.bind(POSITIONAL, 4, 1)[0]);
            assertEquals(5L, fixture.bind(POSITIONAL, 5, 1)[0]);
        }
    }

    @Test
    void aCollectionOfNonNativeScalarsNeedsACodecForItsMembers() {
        final CodecRegistry registry = new CodecRegistry();
        final List<Integer> members = List.of(1, 2);

        try (Fixture fixture = Fixture.of(registry, DataType.list(DataType.bigint()))) {
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, members, 1));
            registry.register(integerAsBigint());
            fixture.bind(POSITIONAL, members, 1);
            assertEquals(List.of(1L, 2L), TypeCodec.list(TypeCodec.bigint()).deserialize(fixture.encoded[0], ProtocolVersion.V4));
        }
    }

    @Test
    void registeredBeanCodecTakesPrecedenceOverParameterExpansion() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.executor.registerTypeCodec(BlobEntity.class);
            fixture.columns(DataType.varchar(), "payload");
            final String query = "INSERT INTO custom_values (payload) VALUES (?)";
            final BlobEntity value = new BlobEntity();
            value.setData(new byte[] { 1, 2, 3 });

            fixture.executor.prepareStatement(query, value);
            assertSame(value, fixture.values.getLast()[0]);
            fixture.executor.prepareStatement(query, List.of(value));
            assertSame(value, fixture.values.getLast()[0]);
            fixture.executor.prepareStatement(query, Map.of("payload", value));
            assertSame(value, fixture.values.getLast()[0]);
        }
    }

    @Test
    void registeredEnumCodecTakesPrecedenceOverScalarConversion() {
        final CodecRegistry registry = new CodecRegistry();
        try (CassandraTestFixture fixture = new CassandraTestFixture(registry)) {
            fixture.columns(DataType.varchar(), "payload");
            final String query = "INSERT INTO custom_values (payload) VALUES (?)";
            final DayOfWeek value = DayOfWeek.MONDAY;

            fixture.executor.prepareStatement(query, value);
            assertEquals("MONDAY", fixture.values.getLast()[0]);
            fixture.executor.prepareStatement(query, List.of(value));
            assertEquals("MONDAY", fixture.values.getLast()[0]);
            fixture.executor.prepareStatement(query, Map.of("payload", value));
            assertEquals("MONDAY", fixture.values.getLast()[0]);

            final AtomicReference<RuntimeException> acceptanceFailure = new AtomicReference<>();
            registry.register(new CassandraExecutor.StringCodec<>(DayOfWeek.class) {
                @Override
                public boolean accepts(final Object candidate) {
                    if (candidate instanceof DayOfWeek && acceptanceFailure.get() != null) {
                        throw acceptanceFailure.get();
                    }
                    return super.accepts(candidate);
                }
            });

            fixture.executor.prepareStatement(query, value);
            assertSame(value, fixture.values.getLast()[0]);
            fixture.executor.prepareStatement(query, List.of(value));
            assertSame(value, fixture.values.getLast()[0]);
            fixture.executor.prepareStatement(query, Map.of("payload", value));
            assertSame(value, fixture.values.getLast()[0]);

            final IllegalStateException failure = new IllegalStateException("codec acceptance failed");
            acceptanceFailure.set(failure);
            assertSame(failure, assertThrows(IllegalStateException.class, () -> fixture.executor.prepareStatement(query, value)));
            assertSame(failure, assertThrows(IllegalStateException.class, () -> fixture.executor.prepareStatement(query, List.of(value))));
            assertSame(failure, assertThrows(IllegalStateException.class, () -> fixture.executor.prepareStatement(query, Map.of("payload", value))));
        }
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    void aFieldMapOrTimeWithoutARegisteredCodecIsDecidedWithoutTheRegistryLookup() throws Exception {
        final Map<String, Object> map = mapOf("street", "s");

        assertTrue(hasNoCodec(REGISTRY, ADDR, map));
        assertTrue(hasNoCodec(REGISTRY, DataType.time(), LocalTime.of(1, 0)));
        assertTrue(hasNoCodec(REGISTRY, DataType.list(ADDR, true), List.of(map)));
        assertTrue(hasNoCodec(REGISTRY, DataType.list(DataType.time()), List.of(LocalTime.of(1, 0))));
        assertTrue(hasNoCodec(REGISTRY, DataType.list(ADDR, true), new LinkedHashSet<>(List.of(ADDR.newValue()))));

        assertTrue(hasNoCodec(REGISTRY, DataType.text(), map));
        assertTrue(hasNoCodec(REGISTRY, DataType.bigint(), 5));

        assertFalse(hasNoCodec(REGISTRY, DataType.time(), 5L));
        assertFalse(hasNoCodec(REGISTRY, ADDR, ADDR.newValue()));
        assertFalse(hasNoCodec(REGISTRY, DataType.list(ADDR, true), List.of()));
        assertFalse(hasNoCodec(REGISTRY, DataType.list(ADDR, true), List.of(ADDR.newValue(), map)));
        assertFalse(hasNoCodec(REGISTRY, DataType.list(DataType.time()), List.of(5L)));
        assertFalse(hasNoCodec(REGISTRY, DataType.text(), "s"));
        assertFalse(hasNoCodec(REGISTRY, INT_TEXT, map));
        assertFalse(hasNoCodec(null, ADDR, map));

        final CodecRegistry registry = new CodecRegistry();
        registry.register(new LateTimeCodec());
        assertFalse(hasNoCodec(registry, DataType.time(), LocalTime.of(1, 0)));
        assertFalse(hasNoCodec(registry, DataType.list(DataType.time()), List.of(LocalTime.of(1, 0))));

        final UserType timed = userType(registry, "timed", "t", DataType.time(), "lt", DataType.list(DataType.time()));
        final UDTCodec<Map> codec = UDTCodec.create(timed, Map.class);
        final Map decoded = codec.deserialize(codec.serialize(mapOf("t", LocalTime.of(1, 0), "lt", List.of(LocalTime.of(2, 0))), ProtocolVersion.V4),
                ProtocolVersion.V4);
        assertEquals(LocalTime.of(1, 0, 1), decoded.get("t"));
        assertEquals(List.of(LocalTime.of(2, 0, 1)), decoded.get("lt"));

        final UDTCodec<Map> plain = UDTCodec.create(userType(REGISTRY, "timed", "t", DataType.time()), Map.class);
        assertEquals(LocalTime.of(1, 0), plain.deserialize(plain.serialize(mapOf("t", LocalTime.of(1, 0)), ProtocolVersion.V4), ProtocolVersion.V4).get("t"));
    }

    @Test
    void theDecisionWithoutTheRegistryLookupForMaps() throws Exception {
        final Map<String, Object> map = mapOf("street", "s");

        assertTrue(hasNoCodec(REGISTRY, DataType.map(DataType.text(), ADDR), Map.of("k", map)));
        assertTrue(hasNoCodec(REGISTRY, DataType.map(ADDR, DataType.cint()), Map.of(map, 1)));
        assertTrue(hasNoCodec(REGISTRY, DataType.map(DataType.text(), DataType.time()), Map.of("k", LocalTime.of(1, 0))));
        assertFalse(hasNoCodec(REGISTRY, DataType.map(DataType.text(), DataType.time()), Map.of("k", 5L)));
        assertFalse(hasNoCodec(REGISTRY, DataType.map(DataType.text(), ADDR), Map.of("k", ADDR.newValue())));
        assertFalse(hasNoCodec(REGISTRY, DataType.map(DataType.text(), DataType.cint()), Map.of("k", 1)));
        assertFalse(hasNoCodec(REGISTRY, DataType.map(DataType.text(), ADDR), Map.of()));

        final CodecRegistry registry = new CodecRegistry();
        registry.register(new LateTimeCodec());
        assertFalse(hasNoCodec(registry, DataType.map(DataType.text(), DataType.time()), Map.of("k", LocalTime.of(1, 0))));
    }

    // ---- Token binding ----

    @Test
    void tokensBindAsIsWithDriversOwnEncodingInEveryParameterShape() throws Exception {
        final String one = "SELECT * FROM t WHERE token(k) > ?";
        final String named = "SELECT * FROM t WHERE token(k) > :t";
        final String two = "SELECT * FROM t WHERE token(k) > ? AND token(k) <= ?";
        final String[] n1 = { "partition key token" };
        final String[] n2 = { "partition key token", "partition key token" };
        final Token m = token("M3PToken", long.class, -42L);
        final Token r = token("RPToken", BigInteger.class, BigInteger.valueOf(123456789L));
        final Token b = token("OPPToken", ByteBuffer.class, ByteBuffer.wrap(new byte[] { 0x0a, 0x0b, 0x0c }));

        for (final Object[] c : new Object[][] { { "m3", m, DataType.bigint(), "T:ffffffffffffffd6" }, { "rp", r, DataType.varint(), "T:075bcd15" },
                { "bo", b, DataType.blob(), "T:0a0b0c" } }) {
            final String k = (String) c[0];
            final Token tok = (Token) c[1];
            final DataType dt = (DataType) c[2];
            final String expectedHex = (String) c[3];

            assertTokenBound(k + " single", dt, one, n1, tok, expectedHex, tok);
            assertTokenBound(k + " single named", dt, named, new String[] { "t" }, tok, expectedHex, tok);
            assertTokenBound(k + " two", dt, two, n2, tok, expectedHex + " " + expectedHex, tok, tok);
            assertTokenBound(k + " list", dt, one, n1, tok, expectedHex, List.of(tok));
            assertTokenBound(k + " array", dt, one, n1, tok, expectedHex, (Object) new Object[] { tok });
            assertTokenBound(k + " map", dt, named, new String[] { "t" }, tok, expectedHex, Map.of("t", tok));
            final TokenHolder holder = new TokenHolder();
            holder.setT(tok);
            assertTokenBound(k + " bean", dt, named, new String[] { "t" }, tok, expectedHex, holder);
        }
    }

    // ---- Boolean binding ----

    @Test
    void booleanBindConvertsAcceptedValuesAndKeepsRejectedValuesUnchanged() {
        final String updateFlag = "UPDATE flags SET flag = ? WHERE id = 1";
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.cboolean(), "flag");

            fixture.executor.execute(updateFlag, 1);
            fixture.executor.execute(updateFlag, (short) 0);
            fixture.executor.execute(updateFlag, -1);
            fixture.executor.execute(updateFlag, " Y ");
            fixture.executor.execute(updateFlag, "FALSE");
            fixture.executor.execute(updateFlag, "");
            fixture.executor.execute(updateFlag, "   ");
            fixture.executor.execute(updateFlag, Boolean.TRUE);
            fixture.executor.execute(updateFlag, 1L);
            fixture.executor.execute(updateFlag, "yes");
            fixture.executor.execute(updateFlag, 2);
            fixture.executor.execute(updateFlag, 1.0d);

            final List<Object> bound = new ArrayList<>(fixture.values.size());
            for (final Object[] bind : fixture.values) {
                assertEquals(1, bind.length);
                bound.add(bind[0]);
            }

            assertAll(() -> assertEquals(12, bound.size()), () -> assertEquals(Boolean.TRUE, bound.get(0)), () -> assertEquals(Boolean.FALSE, bound.get(1)),
                    () -> assertEquals(Boolean.FALSE, bound.get(2)), () -> assertEquals(Boolean.TRUE, bound.get(3)),
                    () -> assertEquals(Boolean.FALSE, bound.get(4)), () -> assertEquals(Boolean.FALSE, bound.get(5)),
                    () -> assertEquals(Boolean.FALSE, bound.get(6)), () -> assertEquals(Boolean.TRUE, bound.get(7)), () -> assertEquals(1L, bound.get(8)),
                    () -> assertEquals("yes", bound.get(9)), () -> assertEquals(2, bound.get(10)), () -> assertEquals(1.0d, bound.get(11)));
        }
    }

    @Test
    void driverCodecFailureForARejectedBooleanValuePropagates() {
        final String updateFlag = "UPDATE flags SET flag = ? WHERE id = 1";
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.cboolean(), "flag");
            final CodecNotFoundException failure = new CodecNotFoundException("no codec", DataType.cboolean(), TypeToken.of(Long.class));
            when(fixture.prepared.bind(any(Object[].class))).thenThrow(failure);

            assertAll(() -> assertSame(failure, assertThrows(CodecNotFoundException.class, () -> fixture.executor.execute(updateFlag, 1L))),
                    () -> assertSame(failure, assertThrows(CodecNotFoundException.class, () -> fixture.executor.execute(updateFlag, "yes"))),
                    () -> assertSame(failure, assertThrows(CodecNotFoundException.class, () -> fixture.executor.async().execute(updateFlag, 1L))));
        }
    }

    // ---- Numeric & timestamp/date/time lossy-conversion binding ----

    @Test
    void fractionalValuesBoundToIntegerColumnsAreRejected() {
        final DataType[] integerTypes = { DataType.tinyint(), DataType.smallint(), DataType.cint(), DataType.bigint(), DataType.varint(), DataType.counter() };
        final Object[] fractions = { 1.5d, -0.5d, 1.5f, new BigDecimal("1.5"), new BigDecimal("-2.25") };
        final List<Executable> checks = new ArrayList<>();

        for (final DataType type : integerTypes) {
            for (final Object value : fractions) {
                checks.add(() -> {
                    try (CassandraTestFixture fixture = new CassandraTestFixture()) {
                        fixture.columns(type, "v");
                        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> fixture.executor.execute(UPDATE, value),
                                value + " -> " + type);
                        assertTrue(e.getMessage().contains("parameter 'v' (index 0)"), e.getMessage());
                        assertTrue(e.getMessage().contains("value " + value + " "), e.getMessage());
                        assertTrue(e.getMessage().contains("CQL type " + type), e.getMessage());
                        assertEquals(0, fixture.values.size());
                    }
                });
            }
        }

        checks.add(() -> {
            try (CassandraTestFixture fixture = new CassandraTestFixture()) {
                fixture.columns(DataType.cint(), "v");
                assertThrows(IllegalArgumentException.class, () -> fixture.executor.execute(UPDATE, List.of(1.5d)));
                assertThrows(IllegalArgumentException.class, () -> fixture.executor.execute(UPDATE, (Object) new Object[] { 1.5d }));
                assertThrows(IllegalArgumentException.class, () -> fixture.executor.execute("UPDATE t SET v = :v WHERE id = 1", N.asMap("v", 1.5d)));
                assertThrows(IllegalArgumentException.class, () -> fixture.executor.execute("UPDATE t SET v = :v WHERE id = 1", new DoubleHolder(1.5d)));
                final IllegalArgumentException named = assertThrows(IllegalArgumentException.class,
                        () -> fixture.executor.execute("UPDATE t SET v = #{amount} WHERE id = 1", N.asMap("amount", 1.5d)));
                assertTrue(named.getMessage().contains("parameter 'amount' (index 0)"), named.getMessage());
                assertEquals(0, fixture.values.size());
            }
        });
        checks.add(() -> {
            try (CassandraTestFixture fixture = new CassandraTestFixture()) {
                when(fixture.columns.size()).thenReturn(2);
                when(fixture.columns.getName(0)).thenReturn("a");
                when(fixture.columns.getName(1)).thenReturn("b");
                when(fixture.columns.getType(0)).thenReturn(DataType.text());
                when(fixture.columns.getType(1)).thenReturn(DataType.bigint());
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                        () -> fixture.executor.execute("UPDATE t SET a = ?, b = ? WHERE id = 1", "x", 2.5d));
                assertTrue(e.getMessage().contains("parameter 'b' (index 1)"), e.getMessage());
                assertTrue(e.getMessage().contains("it would be bound as 2"), e.getMessage());
            }
        });
        checks.add(() -> {
            try (CassandraTestFixture fixture = new CassandraTestFixture()) {
                fixture.columns(DataType.time(), "v");
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> fixture.executor.execute(UPDATE, 1.5d));
                assertTrue(e.getMessage().contains("CQL type time"), e.getMessage());
            }
        });
        checks.add(() -> assertEquals(2L, boundValue(DataType.time(), 2.0d)));

        assertAll(checks);
    }

    @Test
    void fractionalNumbersOfEveryTypeAreRejectedForIntegerColumns() {
        final DataType[] integerTypes = { DataType.tinyint(), DataType.smallint(), DataType.cint(), DataType.bigint(), DataType.varint(), DataType.counter(),
                DataType.time() };
        final DoubleAdder adder = new DoubleAdder();
        adder.add(1.5);
        final Object[] fractions = { Fraction.of(3, 2), MutableDouble.of(1.5), MutableFloat.of(-1.5f), adder };
        final List<Executable> checks = new ArrayList<>();

        for (final DataType type : integerTypes) {
            for (final Object value : fractions) {
                checks.add(() -> {
                    try (CassandraTestFixture fixture = new CassandraTestFixture()) {
                        fixture.columns(type, "v");
                        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> fixture.executor.execute(UPDATE, value),
                                value + " -> " + type);
                        assertTrue(e.getMessage().contains("parameter 'v' (index 0)"), e.getMessage());
                        assertTrue(e.getMessage().contains("CQL type " + type), e.getMessage());
                        assertTrue(e.getMessage().contains("it would be bound as"), e.getMessage());
                        assertEquals(0, fixture.values.size());
                    }
                });
            }
        }

        assertAll(checks);
    }

    @Test
    void finiteNumbersBeyondTheFloatOrDoubleRangeAreRejected() {
        final BigInteger huge = BigInteger.TEN.pow(400);
        final List<Executable> checks = new ArrayList<>();

        for (final Object value : new Object[] { 1e300d, -1e39d, new BigDecimal("1e300"), huge }) {
            checks.add(() -> assertInfinityRejected(DataType.cfloat(), value, "float"));
        }

        for (final Object value : new Object[] { new BigDecimal("1e400"), new BigDecimal("-1e400"), huge }) {
            checks.add(() -> assertInfinityRejected(DataType.cdouble(), value, "double"));
        }

        assertAll(checks);
    }

    @Test
    void infiniteNumbersOfEveryTypeBindToFloatingColumns() {
        final DoubleAdder infinite = new DoubleAdder();
        infinite.add(Double.POSITIVE_INFINITY);

        assertAll(() -> assertEquals(Double.POSITIVE_INFINITY, boundValue(DataType.cdouble(), MutableDouble.of(Double.POSITIVE_INFINITY))),
                () -> assertEquals(Float.POSITIVE_INFINITY, boundValue(DataType.cfloat(), MutableDouble.of(Double.POSITIVE_INFINITY))),
                () -> assertEquals(Float.NEGATIVE_INFINITY, boundValue(DataType.cfloat(), MutableFloat.of(Float.NEGATIVE_INFINITY))),
                () -> assertEquals(Double.POSITIVE_INFINITY, boundValue(DataType.cdouble(), infinite)),
                () -> assertEquals(Float.NaN, boundValue(DataType.cfloat(), MutableDouble.of(Double.NaN))));
    }

    @Test
    void exactNumberConversionsAndOtherBindRulesAreUnchanged() {
        assertAll(() -> assertEquals(2, boundValue(DataType.cint(), 2.0d)), () -> assertEquals(3L, boundValue(DataType.bigint(), new BigDecimal("3"))),
                () -> assertEquals(3, boundValue(DataType.cint(), new BigDecimal("3.000"))),
                () -> assertEquals(300, boundValue(DataType.cint(), new BigDecimal("3E+2"))),
                () -> assertEquals(BigInteger.valueOf(-4), boundValue(DataType.varint(), -4.0f)), () -> assertEquals(0, boundValue(DataType.cint(), -0.0d)),
                () -> assertEquals((short) 7, boundValue(DataType.smallint(), 7L)), () -> assertEquals(7L, boundValue(DataType.counter(), 7)),
                () -> assertEquals(1.5d, boundValue(DataType.cdouble(), 1.5f)), () -> assertEquals(0.1f, boundValue(DataType.cfloat(), 0.1d)),
                () -> assertEquals(Float.POSITIVE_INFINITY, boundValue(DataType.cfloat(), Double.POSITIVE_INFINITY)),
                () -> assertEquals(Float.NaN, boundValue(DataType.cfloat(), Double.NaN)),
                () -> assertEquals(new BigDecimal("1.5"), boundValue(DataType.decimal(), 1.5d)),
                () -> assertThrows(ArithmeticException.class, () -> boundValue(DataType.cint(), 1L << 40)),
                () -> assertThrows(ArithmeticException.class, () -> boundValue(DataType.tinyint(), 128)),
                () -> assertThrows(ArithmeticException.class, () -> boundValue(DataType.cint(), Double.NaN)),
                () -> assertEquals("abc", boundValue(DataType.cint(), "abc")), () -> assertEquals("1.5", boundValue(DataType.cint(), "1.5")));
    }

    @Test
    void otherNumberTypesKeepTheirExactAndFailingConversions() {
        assertAll(() -> assertEquals(2, boundValue(DataType.cint(), Fraction.of(4, 2))),
                () -> assertEquals(2, boundValue(DataType.cint(), MutableDouble.of(2.0))),
                () -> assertEquals(7L, boundValue(DataType.bigint(), new AtomicLong(7))),
                () -> assertEquals(BigInteger.valueOf(7), boundValue(DataType.varint(), MutableInt.of(7))),
                () -> assertEquals(3L, boundValue(DataType.time(), Fraction.of(6, 2))),
                () -> assertEquals(1.5d, boundValue(DataType.cdouble(), Fraction.of(3, 2))),
                () -> assertInfinityRejected(DataType.cfloat(), MutableDouble.of(1e300), "float"),
                () -> assertThrows(ArithmeticException.class, () -> boundValue(DataType.cint(), MutableDouble.of(Double.NaN))),
                () -> assertThrows(ArithmeticException.class, () -> boundValue(DataType.bigint(), MutableDouble.of(1e300))));
    }

    @Test
    void nanAndInfiniteValuesForADecimalColumnFailWithArithmeticException() {
        assertAll(() -> assertThrows(ArithmeticException.class, () -> boundValue(DataType.decimal(), Double.NaN)),
                () -> assertThrows(ArithmeticException.class, () -> boundValue(DataType.decimal(), Float.NEGATIVE_INFINITY)),
                () -> assertThrows(ArithmeticException.class, () -> boundValue(DataType.varint(), Double.POSITIVE_INFINITY)),
                () -> assertEquals(new BigDecimal("1.5"), boundValue(DataType.decimal(), 1.5d)));
    }

    @Test
    void aValueThatIsNotAJsonObjectIsKeptForAMapColumn() {
        final DataType mapType = DataType.map(DataType.text(), DataType.cint());

        assertAll(() -> assertEquals("abc", boundValue(mapType, "abc")), () -> assertEquals(5, boundValue(mapType, 5)),
                () -> assertEquals("[1,2]", boundValue(mapType, "[1,2]")), () -> assertEquals(Map.of("a", 1), boundValue(mapType, "{\"a\": 1}")));
    }

    @Test
    @SuppressWarnings("rawtypes")
    void timestampColumnAndUdtFieldRejectTheSameLossyNumbers() {
        final Object[] lossy = { 1.5d, -2.5f, Double.NaN, Double.POSITIVE_INFINITY, 1e30d, new BigDecimal("1.5"), new BigInteger("100000000000000000000000"),
                new BigDecimal("1e30"), 0x1p63, (double) Long.MAX_VALUE, 0x1p63f };
        final Object[] whole = { 2.0d, 7L, 9, new BigDecimal("2.000"), new BigInteger("11") };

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

        final UDTCodec<Map> codec = UDTCodec.create(userType(new CodecRegistry(), "ts_holder", "ts", DataType.timestamp()), Map.class);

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
    @SuppressWarnings("rawtypes")
    void timestampColumnAndUdtFieldBindExactLongExtremesAndStillRejectFractionalNumberTypes() {
        final DoubleAdder adder = new DoubleAdder();
        adder.add(1.5);
        final BigInteger twoTo63 = BigInteger.ONE.shiftLeft(63);
        final Object[] exact = { Long.MAX_VALUE, Long.MIN_VALUE, Long.MAX_VALUE - 100, new AtomicLong(Long.MAX_VALUE), MutableLong.of(Long.MAX_VALUE),
                BigInteger.valueOf(Long.MAX_VALUE), BigInteger.valueOf(Long.MIN_VALUE), BigDecimal.valueOf(Long.MAX_VALUE),
                new BigDecimal(Long.MAX_VALUE + ".000") };
        final Object[] lossy = { twoTo63, twoTo63.negate().subtract(BigInteger.ONE), new BigDecimal(twoTo63), new BigDecimal("1.5"), MutableDouble.of(1.5),
                Fraction.of(3, 2), adder, 0x1p63, (double) Long.MAX_VALUE, 0x1p63f };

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

        final UDTCodec<Map> codec = UDTCodec.create(userType(new CodecRegistry(), "ts_extreme", "ts", DataType.timestamp()), Map.class);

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
    void aNumberForADateOrTimeColumnIsNeverBoundChanged() throws Throwable {
        final Class<?> dateClass = com.datastax.driver.core.LocalDate.class;

        for (final Object number : new Object[] { 1.5, Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY,
                BigInteger.valueOf(Long.MIN_VALUE).subtract(BigInteger.ONE), BigInteger.ONE.shiftLeft(63) }) {
            assertThrows(IllegalArgumentException.class, () -> toBindValue(number, dateClass, DataType.date()), String.valueOf(number));
        }

        final LocalDate day = Instant.ofEpochMilli(86_400_000L).atZone(ZoneId.systemDefault()).toLocalDate();
        assertEquals(com.datastax.driver.core.LocalDate.fromDaysSinceEpoch((int) day.toEpochDay()), toBindValue(86_400_000L, dateClass, DataType.date()));

        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> toBindValue(1.5, Long.class, DataType.time()));
        assertTrue(failure.getMessage().contains("of CQL type time without changing it"), failure.getMessage());
        assertEquals(5L, toBindValue(5, Long.class, DataType.time()));
    }

    // ---- Date, time & inet binding ----

    @Test
    void aDateColumnTakesTheDayOfEveryDateValue() {
        final ZonedDateTime start = DAY.atStartOfDay(ZoneId.systemDefault());
        final Date date = Date.from(start.toInstant());

        try (Fixture fixture = Fixture.of(new CodecRegistry(), DataType.date());
             Fixture single = Fixture.single(new CodecRegistry(), DataType.date())) {
            for (final Object value : List.of(DAY, DRIVER_DAY, date, new java.sql.Date(date.getTime()), new Timestamp(date.getTime()), start.toInstant(), start,
                    start.toOffsetDateTime(), GregorianCalendar.from(start), date.getTime(), "2020-01-02", new StringBuilder("2020-01-02"), Optional.of(DAY))) {
                assertEquals(DRIVER_DAY, fixture.bind(POSITIONAL, value, 1)[0], value.getClass().getName());
                assertEquals(DRIVER_DAY, single.bind(SINGLE_POSITIONAL, value)[0], value.getClass().getName());
            }

            assertNull(fixture.bind(POSITIONAL, "", 1)[0]);
        }
    }

    @Test
    void datesInCollectionsAreWrittenAsTheDriversDates() {
        final CodecRegistry registry = new CodecRegistry();
        final TypeCodec<com.datastax.driver.core.LocalDate> date = TypeCodec.date();
        final com.datastax.driver.core.LocalDate next = com.datastax.driver.core.LocalDate.fromYearMonthDay(2020, 1, 3);

        assertEncoded(registry, TypeCodec.list(date), List.of(DAY, DAY), List.of(DRIVER_DAY, DRIVER_DAY));
        assertEncoded(registry, TypeCodec.list(date), List.of(next, DAY), List.of(next, DRIVER_DAY));
        assertEncoded(registry, TypeCodec.list(date), List.of(DRIVER_DAY), List.of(DRIVER_DAY));
        assertEncoded(registry, TypeCodec.set(date), List.of(DAY, DRIVER_DAY), Set.of(DRIVER_DAY));
        assertEncoded(registry, TypeCodec.map(TypeCodec.varchar(), date), Map.of("a", DAY), Map.of("a", DRIVER_DAY));
        assertEncoded(registry, TypeCodec.map(date, TypeCodec.cint()), Map.of(DAY, 1), Map.of(DRIVER_DAY, 1));
        assertEncoded(registry, TypeCodec.list(TypeCodec.list(date)), List.of(List.of(DAY)), List.of(List.of(DRIVER_DAY)));

        try (Fixture fixture = Fixture.of(registry, DataType.list(DataType.date()))) {
            assertEquals(List.of(DRIVER_DAY), fixture.bind(POSITIONAL, DAY, 1)[0]);
            assertEquals(List.of(DRIVER_DAY), fixture.bind(POSITIONAL, new LocalDate[] { DAY }, 1)[0]);
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, List.of(new Date(0)), 1));
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, List.of("2020-01-02"), 1));
            assertThrows(RuntimeException.class, () -> fixture.bind(POSITIONAL, Arrays.asList(DAY, null), 1));
        }
    }

    @Test
    void datesInUdtFieldsAreWrittenAsTheDriversDates() {
        final CodecRegistry registry = new CodecRegistry();
        final UserType udt = userType(registry, "u", "d", DataType.date(), "l", DataType.list(DataType.date()));
        final UDTValue stored = UDTCodec.create(udt, Map.class).serialize(Map.of("d", DAY, "l", List.of(DAY)));

        assertEquals(DRIVER_DAY, stored.getDate("d"));
        assertEquals(List.of(DRIVER_DAY), stored.getList("l", com.datastax.driver.core.LocalDate.class));

        final UDTValue wrapped = UDTCodec.create(udt, Map.class).serialize(Map.of("d", Optional.of(DAY)));
        assertEquals(DRIVER_DAY, wrapped.getDate("d"));

        try (Fixture fixture = Fixture.of(registry, udt)) {
            final UDTValue bound = (UDTValue) fixture.bind(POSITIONAL, Map.of("d", DAY), 1)[0];
            assertEquals(DRIVER_DAY, bound.getDate("d"));
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, Map.of("d", "2020-01-02"), 1));
        }
    }

    @Test
    void aDayOutsideTheRangeIsRejectedAtEveryPosition() {
        final CodecRegistry registry = new CodecRegistry();
        final UserType udt = userType(registry, "u", "d", DataType.date(), "l", DataType.list(DataType.date()));

        try (Fixture list = Fixture.of(registry, DataType.list(DataType.date()));
             Fixture field = Fixture.of(registry, udt)) {
            assertDateOutOfRange("parameter 'c' (index 0)", () -> list.bind(POSITIONAL, List.of(DAY, OUT_OF_RANGE), 1));
            assertDateOutOfRange("UDT field 'd'", () -> field.bind(POSITIONAL, Map.of("d", OUT_OF_RANGE), 1));
            assertDateOutOfRange("UDT field 'l'", () -> field.bind(POSITIONAL, Map.of("l", List.of(OUT_OF_RANGE)), 1));
        }
    }

    @Test
    void aRegisteredDateCodecForTheValueTakesPrecedence() {
        final CodecRegistry registry = new CodecRegistry();
        registry.register(
                new MappedCodec<>(LocalDate.class, TypeCodec.date(), day -> com.datastax.driver.core.LocalDate.fromDaysSinceEpoch((int) day.toEpochDay() + 1),
                        day -> LocalDate.ofEpochDay(day.getDaysSinceEpoch() - 1)));
        final com.datastax.driver.core.LocalDate next = com.datastax.driver.core.LocalDate.fromYearMonthDay(2020, 1, 3);
        final UserType udt = userType(registry, "u", "d", DataType.date());

        try (Fixture fixture = Fixture.of(registry, DataType.date())) {
            assertSame(DAY, fixture.bind(POSITIONAL, DAY, 1)[0]);
            assertEquals(next, TypeCodec.date().deserialize(fixture.encoded[0], ProtocolVersion.V4));
        }

        assertEncoded(registry, TypeCodec.list(TypeCodec.date()), List.of(DAY, DAY), List.of(next, next));
        assertEquals(next, UDTCodec.create(udt, Map.class).serialize(Map.of("d", DAY)).getDate("d"));
    }

    @Test
    void anApplicationClassIsConvertedByItsConverter() {
        N.registerConverter(ValueWrapper.class, (day, targetClass) -> targetClass == com.datastax.driver.core.LocalDate.class ? DRIVER_DAY : null);

        try (Fixture fixture = Fixture.of(new CodecRegistry(), DataType.date())) {
            assertSame(DRIVER_DAY, fixture.bind(POSITIONAL, ValueWrapper.create("x"), 1)[0]);
        }
    }

    @Test
    void noValueBoundToADateColumnIsSilentlyChanged() {
        final com.datastax.driver.core.LocalDate maxDay = com.datastax.driver.core.LocalDate.fromDaysSinceEpoch(Integer.MAX_VALUE);
        final com.datastax.driver.core.LocalDate minDay = com.datastax.driver.core.LocalDate.fromDaysSinceEpoch(Integer.MIN_VALUE);
        final long dayMillis = 86_400_000L;

        assertThrows(IllegalArgumentException.class, () -> com.datastax.driver.core.LocalDate.fromMillisSinceEpoch((Integer.MAX_VALUE + 1L) * dayMillis));
        assertThrows(IllegalArgumentException.class, () -> com.datastax.driver.core.LocalDate.fromMillisSinceEpoch((Integer.MIN_VALUE - 1L) * dayMillis));
        assertThrows(IllegalArgumentException.class, () -> com.datastax.driver.core.LocalDate.fromYearMonthDay(5881580, 7, 12));
        assertThrows(IllegalArgumentException.class, () -> com.datastax.driver.core.LocalDate.fromYearMonthDay(-5877641, 6, 22));
        assertEquals(maxDay, com.datastax.driver.core.LocalDate.fromYearMonthDay(5881580, 7, 11));
        assertEquals(minDay, com.datastax.driver.core.LocalDate.fromYearMonthDay(-5877641, 6, 23));

        final String query = "UPDATE t SET day = ? WHERE id = ?";

        try (CassandraTestFixture fixture = new CassandraTestFixture(CodecRegistry.DEFAULT_INSTANCE)) {
            when(fixture.columns.size()).thenReturn(2);
            when(fixture.columns.getType(0)).thenReturn(DataType.date());
            when(fixture.columns.getName(0)).thenReturn("day");
            when(fixture.columns.getType(1)).thenReturn(DataType.cint());
            when(fixture.columns.getName(1)).thenReturn("id");

            for (final com.datastax.driver.core.LocalDate day : List.of(minDay, maxDay, com.datastax.driver.core.LocalDate.fromDaysSinceEpoch(0))) {
                fixture.executor.prepareStatement(query, day, 1);
                final Object bound = fixture.values.getLast()[0];

                assertSame(day, bound);
                assertEquals(day, TypeCodec.date()
                        .deserialize(TypeCodec.date().serialize((com.datastax.driver.core.LocalDate) bound, ProtocolVersion.V4), ProtocolVersion.V4));
                fixture.executor.prepareStatement(query, Optional.of(day), 1);
                assertSame(day, fixture.values.getLast()[0]);
            }

            fixture.executor.prepareStatement(query, LocalDate.ofEpochDay(Integer.MAX_VALUE), 1);
            assertEquals(maxDay, fixture.values.getLast()[0]);
            fixture.executor.prepareStatement(query, "-5877641-06-23", 1);
            assertEquals(minDay, fixture.values.getLast()[0]);

            for (final Object value : List.of(LocalDate.ofEpochDay(Integer.MAX_VALUE + 1L), LocalDate.ofEpochDay(Integer.MIN_VALUE - 1L), LocalDate.MAX,
                    new Date(Long.MAX_VALUE), new java.sql.Date(Long.MIN_VALUE), Long.MAX_VALUE, (Integer.MAX_VALUE + 2L) * dayMillis, "+9999999-01-01")) {
                final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> fixture.executor.prepareStatement(query, value, 1),
                        String.valueOf(value));
                assertTrue(failure.getMessage().contains("parameter 'day' (index 0) of CQL type date"), failure.getMessage());
                assertTrue(failure.getMessage().contains("outside the range of a CQL date (-5877641-06-23 to +5881580-07-11)"), failure.getMessage());
            }

            for (final Object value : List.of("5881580-07-12", "not a date", Instant.MAX, LocalDateTime.MAX, LocalTime.NOON)) {
                fixture.executor.prepareStatement(query, value, 1);
                assertSame(value, fixture.values.getLast()[0], String.valueOf(value));
            }
        }
    }

    @Test
    void dateTimeValueBoundToTimeColumnBindsTheTimeOfDayInNanos() {
        final LocalTime timeOfDay = LocalTime.of(10, 15, 30, 123_000_000);
        final java.sql.Time sqlTime = new java.sql.Time(java.sql.Time.valueOf(LocalTime.of(10, 15, 30)).getTime() + 123);
        final Calendar calendar = Calendar.getInstance();
        calendar.setTime(sqlTime);

        final LocalTime nanoTime = LocalTime.of(10, 15, 30, 123_456_789);
        final LocalDate date = LocalDate.of(2020, 1, 2);
        final ZoneOffset offset = ZoneOffset.ofHours(5);

        try (Fixture fixture = new Fixture(new CodecRegistry(), new String[] { "at", "id" }, DataType.time(), DataType.cint())) {
            final String update = "UPDATE times SET at = ? WHERE id = ?";
            for (final Object value : List.of(sqlTime, new Date(sqlTime.getTime()), new Timestamp(sqlTime.getTime()), calendar)) {
                assertArrayEquals(new Object[] { timeOfDay.toNanoOfDay(), 1 }, fixture.bind(update, value, 1), value.getClass().getName());
            }

            for (final Object value : List.of(nanoTime, LocalDateTime.of(date, nanoTime), OffsetDateTime.of(date, nanoTime, offset),
                    ZonedDateTime.of(date, nanoTime, ZoneId.of("Asia/Tokyo")), OffsetTime.of(nanoTime, offset),
                    ZonedDateTime.of(date, nanoTime, ZoneId.systemDefault()).toInstant())) {
                assertArrayEquals(new Object[] { nanoTime.toNanoOfDay(), 1 }, fixture.bind(update, value, 1), value.getClass().getName());
            }
        }

        try (Fixture fixture = new Fixture(new CodecRegistry(), new String[] { "at" }, DataType.time())) {
            final String select = "SELECT * FROM times WHERE at = ?";
            assertArrayEquals(new Object[] { timeOfDay.toNanoOfDay() }, fixture.bind(select, calendar));
            assertArrayEquals(new Object[] { nanoTime.toNanoOfDay() }, fixture.bind(select, nanoTime));
            assertArrayEquals(new Object[] { 42L }, fixture.bind(select, 42L));
        }

        try (Fixture fixture = new Fixture(new CodecRegistry(), new String[] { "ts", "n", "id" }, DataType.timestamp(), DataType.bigint(), DataType.cint())) {
            final String other = "UPDATE times SET ts = ?, n = ? WHERE id = ?";
            final Object[] bound = fixture.bind(other, sqlTime, sqlTime, 1);
            assertSame(sqlTime, bound[0]);
            assertEquals(sqlTime.getTime(), bound[1]);
            final LocalDateTime localDateTime = LocalDateTime.of(date, nanoTime);
            assertEquals(N.convert(localDateTime, Long.class), fixture.bind(other, sqlTime, localDateTime, 1)[1]);
        }

        final CodecRegistry registry = new CodecRegistry()
                .register(new MappedCodec<>(LocalTime.class, TypeCodec.time(), LocalTime::toNanoOfDay, LocalTime::ofNanoOfDay));
        try (Fixture fixture = new Fixture(registry, new String[] { "at", "id" }, DataType.time(), DataType.cint())) {
            assertSame(nanoTime, fixture.bind("UPDATE times SET at = ? WHERE id = ?", nanoTime, 1)[0]);
        }
    }

    @Test
    void inetAddressBoundToATextColumnIsTheAddressText() throws Exception {
        final InetAddress v4 = InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 });

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.text(), "v");
            when(fixture.session.executeAsync(any(Statement.class))).thenAnswer(invocation -> immediateFuture(mock(ResultSet.class)));

            fixture.executor.execute(UPDATE, v4);
            fixture.executor.execute(UPDATE, List.of(v4));
            fixture.executor.execute(UPDATE, N.asMap("v", v4));
            fixture.executor.async().execute(UPDATE, v4);

            assertAll(() -> assertEquals(4, fixture.values.size()), () -> assertEquals(List.of("127.0.0.1"), Arrays.asList(fixture.values.get(0))),
                    () -> assertEquals(List.of("127.0.0.1"), Arrays.asList(fixture.values.get(1))),
                    () -> assertEquals(List.of("127.0.0.1"), Arrays.asList(fixture.values.get(2))),
                    () -> assertEquals(List.of("127.0.0.1"), Arrays.asList(fixture.values.get(3))));
        }

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.inet(), "v");
            fixture.executor.execute(UPDATE, v4);
            assertSame(v4, fixture.values.get(0)[0]);
        }
    }

    // ---- Blob & text binding ----

    @Test
    void bindByteArrayToBlobMarkerKeepsAllBytes() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.blob(), "data");
            fixture.executor.prepareStatement("SELECT * FROM blobs WHERE data = ?", new byte[] { 1, 2, 3 });

            assertEquals(1, fixture.values.getFirst().length);
            assertEquals(ByteBuffer.wrap(new byte[] { 1, 2, 3 }), fixture.values.getFirst()[0]);
            assertEquals(3, ((ByteBuffer) fixture.values.getFirst()[0]).remaining());
        }
    }

    @Test
    void base64TextBoundToABlobColumnIsDecodedIntoAReadableBuffer() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.blob(), "v");
            fixture.executor.execute(UPDATE, BASE64);
            fixture.executor.execute(UPDATE, List.of(BASE64));
            fixture.executor.execute("UPDATE t SET v = :v WHERE id = 1", N.asMap("v", BASE64));
            fixture.executor.execute(UPDATE, "");

            assertAll(() -> assertEquals(4, fixture.values.size()), () -> assertBuffer(BYTES, fixture.values.get(0)[0]),
                    () -> assertBuffer(BYTES, fixture.values.get(1)[0]), () -> assertBuffer(BYTES, fixture.values.get(2)[0]),
                    () -> assertBuffer(new byte[0], fixture.values.get(3)[0]));
        }
    }

    @Test
    void textThatIsNotBase64IsRejectedForABlobColumn() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.blob(), "v");
            final List<Executable> checks = new ArrayList<>();

            for (final Object parameter : new Object[] { "not base64!", List.of("AQ=D"), N.asMap("v", "#") }) {
                checks.add(() -> {
                    final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                            () -> fixture.executor.execute(parameter instanceof Map ? "UPDATE t SET v = :v WHERE id = 1" : UPDATE, parameter));
                    assertTrue(e.getMessage().contains("parameter 'v' (index 0)"), e.getMessage());
                    assertTrue(e.getMessage().contains("CQL type blob"), e.getMessage());
                    assertTrue(e.getMessage().contains("not valid base64"), e.getMessage());
                });
            }

            assertAll(checks);
            assertEquals(0, fixture.values.size());
        }
    }

    @Test
    void bytesAndBuffersBoundToABlobColumnAreUnchanged() {
        final ByteBuffer buffer = ByteBuffer.wrap(BYTES);

        assertAll(() -> assertSame(buffer, boundValue(DataType.blob(), buffer)), () -> assertBuffer(BYTES, boundValue(DataType.blob(), BYTES)));
    }

    @Test
    void aBufferBoundToATextColumnIsItsBase64Text() {
        assertEquals(BASE64, boundValue(DataType.text(), ByteBuffer.wrap(BYTES)));
    }

    @Test
    void aByteArrayBoundToATextColumnKeepsItsArrayText() {
        try (Fixture fixture = new Fixture(new CodecRegistry(), new String[] { "s", "id" }, DataType.varchar(), DataType.cint())) {
            assertEquals("[65, 66]", fixture.bind("UPDATE t SET s = ? WHERE id = ?", new byte[] { 65, 66 }, 1)[0]);
        }
    }

    @Test
    void nonTextValuesBoundToABlobColumnAreKeptNotBoundAsAnEmptyBlob() {
        final List<Executable> checks = new ArrayList<>();

        for (final DataType type : new DataType[] { DataType.blob(), DataType.custom("com.example.BlobType") }) {
            for (final Object value : new Object[] { true, 1234, 12345678L, CharBuffer.wrap(BASE64), false, 5 }) {
                checks.add(() -> assertSame(value, boundValue(type, value), value + " -> " + type));
            }

            checks.add(() -> assertBuffer(BYTES, boundValue(type, BASE64)));
            checks.add(() -> assertBuffer(BYTES, boundValue(type, BYTES)));
            checks.add(() -> {
                final ByteBuffer buffer = ByteBuffer.wrap(BYTES);
                assertSame(buffer, boundValue(type, buffer));
            });
        }

        assertAll(checks);
    }

    @Test
    void aBufferBoundToAColumnWithoutABlobFormIsKeptNotBoundAsNull() {
        final ByteBuffer buffer = ByteBuffer.wrap(BYTES);
        final List<Executable> checks = new ArrayList<>();

        for (final DataType type : new DataType[] { DataType.cint(), DataType.bigint(), DataType.timestamp(), DataType.uuid(), DataType.time(),
                DataType.map(DataType.text(), DataType.cint()), DataType.cboolean(), DataType.date() }) {
            checks.add(() -> assertSame(buffer, boundValue(type, buffer), type.toString()));
        }

        checks.add(() -> assertEquals(BASE64, boundValue(DataType.text(), buffer)));
        checks.add(() -> assertEquals(List.of(buffer), boundValue(DataType.list(DataType.blob()), buffer)));

        assertAll(checks);
    }

    @Test
    void anApplicationValueWithAConverterToByteBufferIsBoundByIt() {
        example.cassandra.BlobFixtures.register();

        assertAll(() -> assertBuffer(BYTES, boundValue(DataType.blob(), List.of(new example.cassandra.BlobFixtures.BlobBox(BYTES)))),
                () -> assertBuffer(BYTES, boundValue(DataType.custom("com.example.BlobType"), List.of(new example.cassandra.BlobFixtures.BlobBox(BYTES)))),
                () -> assertSame(Boolean.TRUE, boundValue(DataType.blob(), Boolean.TRUE)), () -> assertEquals(1234, boundValue(DataType.blob(), 1234)));
    }

    @Test
    void emptyOptionalLikeValuesBindNullForBlobColumns() {
        final List<Executable> checks = new ArrayList<>();

        for (final DataType type : new DataType[] { DataType.blob(), DataType.custom("com.example.BlobType") }) {
            for (final Object empty : new Object[] { Optional.empty(), com.landawn.abacus.util.u.Optional.empty(), Nullable.empty(), Nullable.of((Object) null),
                    Holder.of(null), OptionalInt.empty(), com.landawn.abacus.util.u.OptionalInt.empty() }) {
                checks.add(() -> assertNull(boundValue(type, empty), empty + " -> " + type));
            }

            checks.add(() -> assertBuffer(BYTES, boundValue(type, Optional.of(ByteBuffer.wrap(BYTES)))));
            checks.add(() -> assertBuffer(BYTES, boundValue(type, Nullable.of(BYTES))));
            checks.add(() -> assertBuffer(BYTES, boundValue(type, Optional.of(BASE64))));
            checks.add(() -> {
                final Optional<Boolean> present = Optional.of(true);
                assertSame(present, boundValue(type, present));
            });
        }

        checks.add(() -> {
            try (CassandraTestFixture fixture = new CassandraTestFixture()) {
                fixture.columns(DataType.blob(), "id", "data", "raw");
                final OptionalBlobDoc doc = new OptionalBlobDoc();
                doc.setId(1L);
                doc.setData(Optional.empty());
                doc.setRaw(Nullable.empty());
                fixture.executor.insert(doc);
                assertArrayEquals(new Object[] { 1L, null, null }, fixture.values.get(0));
            }
        });

        assertAll(checks);
    }

    @Test
    void presentPrimitiveOptionalsBindTheirContentOnABlobColumn() {
        final OptionalChar character = OptionalChar.of('A');
        final OptionalByte bite = OptionalByte.of((byte) 2);
        final OptionalShort small = OptionalShort.of((short) 3);
        final com.landawn.abacus.util.u.OptionalInt number = com.landawn.abacus.util.u.OptionalInt.of(4);
        final OptionalFloat fraction = OptionalFloat.of(1.5f);
        final com.landawn.abacus.util.u.OptionalDouble wide = com.landawn.abacus.util.u.OptionalDouble.of(2.5d);

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.blob(), "v");

            fixture.executor.execute(UPDATE, List.of(character));
            fixture.executor.execute(UPDATE, List.of(bite));
            fixture.executor.execute(UPDATE, List.of(small));
            fixture.executor.execute(UPDATE, List.of(number));
            fixture.executor.execute(UPDATE, List.of(fraction));
            fixture.executor.execute(UPDATE, List.of(wide));
            fixture.executor.execute(UPDATE, List.of(com.landawn.abacus.util.u.OptionalInt.empty()));

            assertEquals(7, fixture.values.size());
            assertSame(character, fixture.values.get(0)[0]);
            assertSame(bite, fixture.values.get(1)[0]);
            assertSame(small, fixture.values.get(2)[0]);
            assertSame(number, fixture.values.get(3)[0]);
            assertSame(fraction, fixture.values.get(4)[0]);
            assertSame(wide, fixture.values.get(5)[0]);
            assertNull(fixture.values.get(6)[0]);
        }
    }

    @Test
    void applicationValuesWithoutABlobFormAreBoundUnchanged() {
        example.cassandra.BlobFixtures.register();
        final List<Executable> checks = new ArrayList<>();

        for (final DataType type : new DataType[] { DataType.blob(), DataType.custom("com.example.BlobType") }) {
            for (final Object value : new Object[] { Duration.newInstance(1, 2, 3), UnsignedLong.valueOf(1234), new ObjectId("0123456789abcdef01234567") }) {
                checks.add(() -> assertSame(value, boundValue(type, List.of(value)), value + " -> " + type));
            }

            checks.add(() -> assertBuffer(BYTES, boundValue(type, List.of(new example.cassandra.BlobFixtures.BlobBox(BYTES)))));
            checks.add(() -> assertBuffer(new byte[0], boundValue(type, List.of(new example.cassandra.BlobFixtures.BlobBox(new byte[0])))));
        }

        assertAll(checks);
    }

    @Test
    void everyValueWrapperAndBuiltInClassFollowsTheBlobBindRules() {
        example.cassandra.BlobFixtures.register();
        final List<Executable> checks = new ArrayList<>();

        for (final DataType type : new DataType[] { DataType.blob(), DataType.custom("com.example.BlobType") }) {
            for (final Object empty : new Object[] { OptionalLong.empty(), OptionalDouble.empty(), OptionalBoolean.empty(), OptionalChar.empty(),
                    OptionalByte.empty(), OptionalShort.empty(), com.landawn.abacus.util.u.OptionalLong.empty(), OptionalFloat.empty(),
                    com.landawn.abacus.util.u.OptionalDouble.empty(), Optional.of(Optional.empty()) }) {
                checks.add(() -> assertNull(boundValue(type, Collections.singletonList(empty)), empty + " -> " + type));
            }

            for (final Object present : new Object[] { OptionalLong.of(1234), OptionalDouble.of(1.5), OptionalBoolean.of(true),
                    com.landawn.abacus.util.u.OptionalLong.of(1234), Optional.of(UnsignedLong.valueOf(1234)) }) {
                checks.add(() -> assertSame(present, boundValue(type, Collections.singletonList(present)), present + " -> " + type));
            }

            checks.add(() -> assertBuffer(BYTES, boundValue(type, Collections.singletonList(Optional.of(Optional.of(ByteBuffer.wrap(BYTES)))))));
            checks.add(() -> assertBuffer(BYTES, boundValue(type, Collections.singletonList(Optional.of(new example.cassandra.BlobFixtures.BlobBox(BYTES))))));
            checks.add(() -> assertBuffer(BYTES, boundValue(type, Collections.singletonList(Holder.of(BYTES)))));
            checks.add(() -> {
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                        () -> boundValue(type, Collections.singletonList(Nullable.of("not base64!"))));
                assertTrue(e.getMessage().contains("parameter 'v' (index 0)") && e.getMessage().contains("not valid base64"), e.getMessage());
            });

            for (final Object value : new Object[] { new BigDecimal("1234"), new AtomicLong(1234), MutableInt.of(1234), Thread.State.NEW, new int[] { 1 },
                    new Integer[] { 1 }, ConsistencyLevel.ANY }) {
                checks.add(() -> assertSame(value, boundValue(type, Collections.singletonList(value)), value + " -> " + type));
            }
        }

        assertAll(checks);
    }

    @Test
    void aStringBuilderOrStringBufferBoundToABlobIsDecodedLikeAString() {
        final List<Executable> checks = new ArrayList<>();

        for (final DataType type : new DataType[] { DataType.blob(), DataType.custom("com.example.BlobType") }) {
            checks.add(() -> assertBuffer(BYTES, boundValue(type, new StringBuilder(BASE64))));
            checks.add(() -> assertBuffer(BYTES, boundValue(type, new StringBuffer(BASE64))));
            checks.add(() -> assertBuffer(new byte[0], boundValue(type, new StringBuilder())));
            checks.add(() -> assertBuffer(BYTES, boundValue(type, Collections.singletonList(Optional.of(new StringBuilder(BASE64))))));
            checks.add(() -> assertBuffer(BYTES, boundValue(type, Collections.singletonList(Nullable.of(new StringBuffer(BASE64))))));
            checks.add(() -> assertBuffer(BYTES, boundValue(type, Collections.singletonList(Holder.of(new StringBuilder(BASE64))))));
            checks.add(() -> assertBuffer(BYTES, boundValue(type, Collections.singletonList(com.landawn.abacus.util.u.Optional.of(new StringBuffer(BASE64))))));
            checks.add(() -> {
                final CharBuffer chars = CharBuffer.wrap(BASE64);
                assertSame(chars, boundValue(type, chars), type.toString());
            });
            checks.add(() -> {
                final Optional<CharBuffer> wrapped = Optional.of(CharBuffer.wrap(BASE64));
                assertSame(wrapped, boundValue(type, Collections.singletonList(wrapped)), type.toString());
            });

            for (final Object invalid : new Object[] { new StringBuilder("not base64!"), new StringBuffer("AQ=D"), Optional.of(new StringBuilder("#")),
                    Holder.of(new StringBuffer("#")) }) {
                checks.add(() -> {
                    final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> boundValue(type, Collections.singletonList(invalid)),
                            invalid + " -> " + type);
                    assertTrue(e.getMessage().contains("parameter 'v' (index 0)"), e.getMessage());
                    assertTrue(e.getMessage().contains("not valid base64"), e.getMessage());
                });
            }
        }

        checks.add(() -> {
            final StringBuilder builder = new StringBuilder(BASE64);

            try (CassandraTestFixture fixture = new CassandraTestFixture()) {
                fixture.columns(DataType.blob(), "v");
                fixture.executor.execute(UPDATE, builder);
                fixture.executor.execute(UPDATE, List.of(new StringBuffer(BASE64)));
                fixture.executor.execute("UPDATE t SET v = :v WHERE id = 1", N.asMap("v", new StringBuilder(BASE64)));

                assertEquals(3, fixture.values.size());
                fixture.values.forEach(bind -> assertBuffer(BYTES, bind[0]));
            }

            assertEquals(BASE64, builder.toString());
        });

        checks.add(() -> {
            final ByteBuffer buffer = ByteBuffer.wrap(BYTES);
            final TextBlobs entity = CassandraExecutor
                    .toEntity(rows(new String[] { "builder", "buffer" }, DataType.blob(), new Object[][] { { buffer, buffer } }).one(), TextBlobs.class);
            assertEquals(BASE64, entity.getBuilder().toString());
            assertEquals(BASE64, entity.getBuffer().toString());
            entity.setId(1L);

            try (CassandraTestFixture fixture = new CassandraTestFixture()) {
                fixture.columns(DataType.blob(), "id", "builder", "buffer");
                fixture.executor.insert(entity);

                final Object[] bind = fixture.values.get(0);
                assertEquals(1L, bind[0]);
                assertBuffer(BYTES, bind[1]);
                assertBuffer(BYTES, bind[2]);
            }
        });
        assertAll(checks);
    }

    // ---- Wrapper codec precedence & cycle detection ----

    @Test
    void aWrappedValueBindsThroughTheCodecRegisteredForItsContent() {
        final DataType custom = DataType.custom("com.example.PayloadType");
        final CodecRegistry registry = payloadRegistry(custom);
        final WrapPayload payload = new WrapPayload(7);
        final List<Executable> checks = new ArrayList<>();

        for (final DataType type : new DataType[] { DataType.blob(), custom, DataType.text() }) {
            checks.add(() -> assertSame(payload, boundValue(registry, type, payload), "bare -> " + type));

            for (final Object wrapped : new Object[] { Optional.of(payload), com.landawn.abacus.util.u.Optional.of(payload), Nullable.of(payload),
                    Holder.of(payload), Optional.of(Nullable.of(payload)) }) {
                checks.add(() -> assertSame(payload, boundValue(registry, type, wrapped), wrapped + " -> " + type));
            }
        }

        checks.add(() -> assertEquals("P:7",
                TypeCodec.varchar().deserialize(registry.codecFor(DataType.text(), payload).serialize(payload, ProtocolVersion.V4), ProtocolVersion.V4)));
        checks.add(() -> assertEquals("{\"n\": 7}", N.convert(payload, String.class)));
        checks.add(() -> {
            try (CassandraTestFixture fixture = new CassandraTestFixture(registry)) {
                fixture.columns(custom, "id", "payload");
                final WrapPayloadEntity entity = new WrapPayloadEntity();
                entity.setId(1L);
                entity.setPayload(Optional.of(payload));
                fixture.executor.insert(entity);

                assertEquals(1L, fixture.values.get(0)[0]);
                assertSame(payload, fixture.values.get(0)[1]);
            }
        });
        checks.add(() -> {
            final Optional<WrapPayload> wrapped = Optional.of(payload);
            assertSame(wrapped, boundValue(DataType.blob(), Collections.singletonList(wrapped)));
        });
        checks.add(() -> assertEquals("{\"n\": 7}", boundValue(DataType.text(), Collections.singletonList(Optional.of(payload)))));
        checks.add(() -> assertNull(boundValue(registry, custom, Optional.empty())));
        checks.add(() -> assertNull(boundValue(registry, DataType.text(), Optional.empty())));
        assertAll(checks);
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    void aCodecRegisteredForTheWrapperItselfStillTakesPrecedence() {
        final CodecRegistry registry = payloadRegistry(DataType.custom("com.example.PayloadType"));
        registry.register(new TypeCodec<>(DataType.text(), Optional.class) {
            @Override
            public ByteBuffer serialize(final Optional value, final ProtocolVersion protocolVersion) {
                return value == null ? null : TypeCodec.varchar().serialize("OPT:" + value.orElse(null), protocolVersion);
            }

            @Override
            public Optional deserialize(final ByteBuffer bytes, final ProtocolVersion protocolVersion) {
                return Optional.ofNullable(TypeCodec.varchar().deserialize(bytes, protocolVersion));
            }

            @Override
            public Optional parse(final String value) {
                return Optional.ofNullable(value);
            }

            @Override
            public String format(final Optional value) {
                return String.valueOf(value);
            }
        });
        final Optional<WrapPayload> wrapped = Optional.of(new WrapPayload(7));

        assertSame(wrapped, boundValue(registry, DataType.text(), wrapped));
    }

    @Test
    void aWrappedValueIsConvertedByTheBareValueRules() {
        final List<Executable> checks = new ArrayList<>();

        for (final Object[] lossy : new Object[][] { { DataType.cint(), Optional.of(1.5), "Double value 1.5" },
                { DataType.cint(), Nullable.of(Fraction.of(3, 2)), "Fraction value 3/2" },
                { DataType.bigint(), Optional.of(Optional.of(2.5)), "Double value 2.5" }, { DataType.cfloat(), Holder.of(1e300), "Double value 1.0E300" } }) {
            checks.add(() -> {
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                        () -> boundValue((DataType) lossy[0], Collections.singletonList(lossy[1])), lossy[1].toString());
                assertTrue(e.getMessage().contains("Cannot bind " + lossy[2]), e.getMessage());
                assertTrue(e.getMessage().contains("parameter 'v' (index 0)"), e.getMessage());
            });
        }

        final long nanos = LocalTime.of(1, 2, 3).toNanoOfDay();
        checks.add(() -> assertEquals(nanos, boundValue(DataType.time(), Collections.singletonList(Optional.of(LocalTime.of(1, 2, 3))))));
        checks.add(() -> assertEquals(nanos, boundValue(DataType.time(), Collections.singletonList(Holder.of(LocalDateTime.of(2020, 1, 1, 1, 2, 3))))));
        checks.add(() -> assertEquals(1.5, boundValue(DataType.cdouble(), Collections.singletonList(Optional.of(1.5)))));
        checks.add(() -> assertEquals(5L, boundValue(DataType.bigint(), Collections.singletonList(Optional.of(5)))));
        checks.add(() -> assertEquals(5, boundValue(DataType.cint(), Collections.singletonList(OptionalInt.of(5)))));
        checks.add(() -> assertEquals("x", boundValue(DataType.text(), Collections.singletonList(Holder.of("x")))));
        checks.add(() -> {
            final Optional<String> text = Optional.of("abc");
            assertSame(text, boundValue(DataType.cint(), Collections.singletonList(text)));
        });
        checks.add(() -> assertNull(boundValue(DataType.cint(), Collections.singletonList(Optional.empty()))));
        assertAll(checks);
    }

    @Test
    void nestedWrappersUseTheInnerCodecForParametersAndUdtFields() {
        final CodecRegistry registry = new CodecRegistry();
        final List<String> encoded = new ArrayList<>();
        registry.register(new MappedCodec<>(Holder.class, TypeCodec.varchar(), holder -> {
            final String text = "custom:" + holder.value();
            encoded.add(text);
            return text;
        }, Holder::of));
        final Holder<String> inner = Holder.of("x");
        final Object wrapped = Optional.of(inner);
        final UserType udt = userType(registry, "item", "label", DataType.text());

        try (Fixture fixture = new Fixture(registry, new String[] { "c", "item" }, DataType.text(), udt)) {
            final Object[] bound = fixture.bind("INSERT INTO t(c,item) VALUES (?,?)", wrapped, Map.of("label", wrapped));
            assertSame(inner, bound[0]);
            assertEquals("custom:x", ((UDTValue) bound[1]).getString(0));
            assertEquals(List.of("custom:x", "custom:x"), encoded);
        }
    }

    @Test
    void wrappedParametersRejectCyclesAndPreservePrimitiveOptionals() {
        final Holder<Object> cycle = new Holder<>();
        cycle.setValue(Optional.of(cycle));

        try (Fixture fixture = Fixture.of(REGISTRY, DataType.cint())) {
            final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, cycle, 1));
            assertTrue(ex.getMessage().contains("Cyclic"));
            assertTrue(fixture.binds.isEmpty());

            assertEquals(7, fixture.bind(POSITIONAL, Holder.of(com.landawn.abacus.util.u.Optional.of(OptionalInt.of(7))), 1)[0]);
            assertNull(fixture.bind(POSITIONAL, Holder.of(com.landawn.abacus.util.u.Optional.empty()), 1)[0]);
        }
    }

    @Test
    void singleMapParameterWithNullRegistryAndNullColumnNameDisambiguatesContainerAndValue() {
        try (CassandraTestFixture fixture = new CassandraTestFixture((CodecRegistry) null)) {
            fixture.columns(DataType.map(DataType.text(), DataType.cint()), "m");

            final Map<String, Integer> inner = Map.of("k", 1);
            fixture.executor.prepareStatement(SINGLE_POSITIONAL, Map.of("m", inner));
            assertEquals(inner, fixture.values.get(fixture.values.size() - 1)[0]);

            final Map<String, Integer> direct = Map.of("m", 1);
            fixture.executor.prepareStatement(SINGLE_POSITIONAL, direct);
            assertEquals(direct, fixture.values.get(fixture.values.size() - 1)[0]);

            fixture.columns(DataType.cint(), "id");
            fixture.executor.prepareStatement(SINGLE_POSITIONAL, Map.of("id", 7));
            assertEquals(7, fixture.values.get(fixture.values.size() - 1)[0]);

            when(fixture.columns.size()).thenReturn(1);
            when(fixture.columns.getType(0)).thenReturn(DataType.map(DataType.text(), DataType.cint()));
            when(fixture.columns.getName(0)).thenReturn(null);
            fixture.executor.prepareStatement(SINGLE_POSITIONAL, inner);
            assertEquals(inner, fixture.values.get(fixture.values.size() - 1)[0]);
        }
    }

    @Test
    void defaultBindingCodecHandlesNonCollectionCauseAndJavaTypeMissingCodecs() {
        final CodecRegistry nonColMiss = mock(CodecRegistry.class);
        when(nonColMiss.codecFor(DataType.cint())).thenThrow(new CodecNotFoundException("missing", DataType.cint(), null));
        try (CassandraTestFixture fixture = new CassandraTestFixture(nonColMiss)) {
            fixture.columns(DataType.cint(), "a");
            assertThrows(CodecNotFoundException.class, () -> fixture.executor.prepareStatement(SINGLE_POSITIONAL, "1"));
        }

        final DataType listInt = DataType.list(DataType.cint());
        final CodecRegistry causeMiss = mock(CodecRegistry.class);
        when(causeMiss.codecFor(listInt)).thenThrow(new CodecNotFoundException(new RuntimeException("cause"), listInt, null));
        try (CassandraTestFixture fixture = new CassandraTestFixture(causeMiss)) {
            fixture.columns(listInt, "a");
            assertThrows(CodecNotFoundException.class, () -> fixture.executor.prepareStatement(SINGLE_POSITIONAL, List.of(1)));
        }

        final CodecRegistry javaTypeMiss = mock(CodecRegistry.class);
        when(javaTypeMiss.codecFor(listInt)).thenThrow(new CodecNotFoundException("missing", listInt, TypeToken.of(List.class)));
        try (CassandraTestFixture fixture = new CassandraTestFixture(javaTypeMiss)) {
            fixture.columns(listInt, "a");
            assertThrows(CodecNotFoundException.class, () -> fixture.executor.prepareStatement(SINGLE_POSITIONAL, List.of(1)));
        }

        final CodecRegistry plainCollectionMiss = mock(CodecRegistry.class);
        when(plainCollectionMiss.codecFor(listInt)).thenThrow(new CodecNotFoundException("missing", listInt, null));
        try (CassandraTestFixture fixture = new CassandraTestFixture(plainCollectionMiss)) {
            fixture.columns(listInt, "a");
            fixture.executor.prepareStatement(SINGLE_POSITIONAL, List.of(List.of(1)));
            verify(fixture.statements.get(0)).set(eq(0), eq(List.of(1)), any(TypeCodec.class));
        }
    }

    @Test
    void acceptsScalarCodecAndHasNoCodecHandleNullsAndNullMapEntries() throws Exception {
        assertFalse(hasNoCodec(null, DataType.cint(), "x"));
        assertFalse(hasNoCodec(REGISTRY, null, "x"));
        assertFalse(hasNoCodec(REGISTRY, DataType.cint(), null));

        final Map<String, Integer> nullKeyMap = new HashMap<>();
        nullKeyMap.put(null, 1);
        assertFalse(hasNoCodec(REGISTRY, DataType.map(DataType.text(), DataType.cint()), nullKeyMap));

        final Map<String, Integer> nullValMap = new HashMap<>();
        nullValMap.put("k", null);
        assertFalse(hasNoCodec(REGISTRY, DataType.map(DataType.text(), DataType.cint()), nullValMap));

        final CodecRegistry nullCodecRegistry = mock(CodecRegistry.class);
        when(nullCodecRegistry.codecFor(DataType.cint())).thenReturn((TypeCodec) TypeCodec.cint());
        when(nullCodecRegistry.codecFor(eq(DataType.cint()), any(Object.class))).thenReturn(null);
        try (CassandraTestFixture fixture = new CassandraTestFixture(nullCodecRegistry)) {
            fixture.columns(DataType.cint(), "a");
            fixture.executor.prepareStatement(SINGLE_POSITIONAL, "42");
            assertEquals(42, fixture.values.get(0)[0]);
        }
    }

    @Test
    @SuppressWarnings("rawtypes")
    void singleCollectionParameterCoversNonSequenceNullRegistryAndElementCodecBranches() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.map(DataType.text(), DataType.cint()), "m");
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.prepareStatement(SINGLE_POSITIONAL, List.of(1, 2)));

            fixture.executor.prepareStatement(SINGLE_POSITIONAL, List.of(Map.of("k", 1)));
            assertEquals(Map.of("k", 1), fixture.values.get(fixture.values.size() - 1)[0]);

            fixture.executor.prepareStatement(SINGLE_POSITIONAL, List.of(List.of(1)));
            assertEquals(List.of(1), fixture.values.get(fixture.values.size() - 1)[0]);

            fixture.columns(DataType.cint(), "a");
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.prepareStatement(SINGLE_POSITIONAL, List.of(1, 2)));
        }

        try (CassandraTestFixture fixture = new CassandraTestFixture((CodecRegistry) null)) {
            fixture.columns(DataType.list(DataType.cint()), "xs");
            fixture.executor.prepareStatement(SINGLE_POSITIONAL, List.of(List.of(1)));
            assertEquals(List.of(1), fixture.values.get(fixture.values.size() - 1)[0]);

            fixture.executor.prepareStatement(SINGLE_POSITIONAL, List.of("1"));
            assertEquals(List.of("1"), fixture.values.get(fixture.values.size() - 1)[0]);

            fixture.columns(DataType.list(ADDR, true), "addrs");
            fixture.executor.prepareStatement(SINGLE_POSITIONAL, List.of(Map.of("street", "s", "zip", 1)));
            assertEquals(1, ((List<?>) fixture.values.get(fixture.values.size() - 1)[0]).size());
        }

        final CodecRegistry scalarRegistry = new CodecRegistry();
        scalarRegistry.register(new MappedCodec<>(WrapPayload.class, TypeCodec.cint(), WrapPayload::n, WrapPayload::new));
        scalarRegistry
                .register(new MappedCodec<>(Optional.class, TypeCodec.cint(), opt -> opt.isPresent() ? ((Number) opt.get()).intValue() : 0, Optional::of));

        try (CassandraTestFixture fixture = new CassandraTestFixture(scalarRegistry)) {
            fixture.columns(DataType.cint(), "a");
            final WrapPayload payload = new WrapPayload(5);
            fixture.executor.prepareStatement(SINGLE_POSITIONAL, List.of(payload));
            assertSame(payload, fixture.values.get(fixture.values.size() - 1)[0]);

            fixture.columns(DataType.list(DataType.cint()), "xs");
            final Optional<Integer> elem = Optional.of(5);
            fixture.executor.prepareStatement(SINGLE_POSITIONAL, List.of(elem));
            verify(fixture.statements.get(fixture.statements.size() - 1)).set(eq(0), eq(List.of(elem)), any(TypeCodec.class));

            // Singleton Set holding an Optional accepted by the element codec reaches L3969 with !acceptsBindValue == false.
            fixture.executor.prepareStatement(SINGLE_POSITIONAL, Set.of(elem));
            verify(fixture.statements.get(fixture.statements.size() - 1)).set(eq(0), eq(List.of(elem)), any(TypeCodec.class));
        }
    }

    // ---- Helpers & fixtures ----

    private static TypeCodec<Integer> integerAsBigint() {
        return new MappedCodec<>(Integer.class, TypeCodec.bigint(), Integer::longValue, Long::intValue);
    }

    private static boolean hasNoCodec(final CodecRegistry registry, final DataType type, final Object value) throws Exception {
        final Method method = CassandraExecutor.class.getDeclaredMethod("hasNoCodec", CodecRegistry.class, DataType.class, Object.class);
        method.setAccessible(true);
        try {
            return (Boolean) method.invoke(null, registry, type, value);
        } catch (final InvocationTargetException e) {
            throw (Exception) e.getCause();
        }
    }

    private static Object toBindValue(final Object value, final Class<?> javaClass, final DataType colType) throws Throwable {
        final Method method = CassandraExecutor.class.getDeclaredMethod("toBindValue", Object.class, Class.class, DataType.class, ColumnDefinitions.class,
                Map.class, int.class);
        method.setAccessible(true);
        try {
            return method.invoke(null, value, javaClass, colType, mock(ColumnDefinitions.class), null, 0);
        } catch (final InvocationTargetException e) {
            throw e.getCause();
        }
    }

    private static Token token(final String cls, final Class<?> argType, final Object arg) throws ReflectiveOperationException {
        final Constructor<?> constructor = Class.forName("com.datastax.driver.core.Token$" + cls).getDeclaredConstructor(argType);
        constructor.setAccessible(true);
        return (Token) constructor.newInstance(arg);
    }

    private static void assertTokenBound(final String label, final DataType type, final String query, final String[] names, final Token expectedToken,
            final String expectedHex, final Object... params) {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(type, names);
            fixture.executor.prepareStatement(query, params);
            assertEquals(1, fixture.values.size(), label);
            assertSame(expectedToken, fixture.values.get(0)[0], label);
            final StringBuilder sb = new StringBuilder();
            for (final Object v : fixture.values.get(0)) {
                sb.append(tokenBytes(v, type)).append(' ');
            }
            assertEquals(expectedHex, sb.toString().trim(), label);
        }
    }

    private static String tokenBytes(final Object v, final DataType type) {
        if (v == null) {
            return "null";
        }
        if (v instanceof final Token t) {
            return "T:" + hex(t.serialize(ProtocolVersion.V4));
        }
        return v.getClass().getSimpleName() + ":" + hex(CodecRegistry.DEFAULT_INSTANCE.codecFor(type, v).serialize(v, ProtocolVersion.V4));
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

    private static void assertInfinityRejected(final DataType type, final Object value, final String cqlType) {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(type, "v");
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> fixture.executor.execute(UPDATE, value),
                    value + " -> " + type);
            assertTrue(e.getMessage().contains("parameter 'v' (index 0)"), e.getMessage());
            assertTrue(e.getMessage().contains("CQL type " + cqlType), e.getMessage());
            assertTrue(e.getMessage().contains("Infinity"), e.getMessage());
            assertEquals(0, fixture.values.size());
        }
    }

    private static void assertDateOutOfRange(final String target, final Executable write) {
        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, write);
        assertTrue(failure.getMessage().contains(target), failure.getMessage());
        assertTrue(failure.getMessage().contains("its day " + OUT_OF_RANGE + " is outside the range of a CQL date"), failure.getMessage());
    }

    private static Object boundValue(final DataType type, final Object value) {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(type, "v");
            fixture.executor.execute(UPDATE, value);
            final Object[] bind = fixture.values.get(0);
            assertEquals(1, bind.length);
            return bind[0];
        }
    }

    private static Object boundValue(final CodecRegistry registry, final DataType type, final Object value) {
        try (CassandraTestFixture fixture = new CassandraTestFixture(registry)) {
            fixture.columns(type, "v");
            fixture.executor.execute(UPDATE, Collections.singletonList(value));
            final Object[] bind = fixture.values.get(0);
            assertEquals(1, bind.length);
            return bind[0];
        }
    }

    private static void assertBuffer(final byte[] expected, final Object actual) {
        final ByteBuffer buffer = assertInstanceOf(ByteBuffer.class, actual);
        assertEquals(0, buffer.position());
        final byte[] bytes = new byte[buffer.remaining()];
        buffer.duplicate().get(bytes);
        assertArrayEquals(expected, bytes);
    }

    private static CodecRegistry payloadRegistry(final DataType custom) {
        return new CodecRegistry().register(payloadCodec(DataType.text()), payloadCodec(DataType.blob()), payloadCodec(custom));
    }

    private static TypeCodec<WrapPayload> payloadCodec(final DataType cqlType) {
        final boolean text = cqlType.equals(DataType.text());

        return new TypeCodec<>(cqlType, WrapPayload.class) {
            @Override
            public ByteBuffer serialize(final WrapPayload value, final ProtocolVersion protocolVersion) {
                if (value == null) {
                    return null;
                }
                return text ? TypeCodec.varchar().serialize("P:" + value.n(), protocolVersion) : ByteBuffer.wrap(new byte[] { (byte) value.n() });
            }

            @Override
            public WrapPayload deserialize(final ByteBuffer bytes, final ProtocolVersion protocolVersion) {
                if (bytes == null) {
                    return null;
                }
                return new WrapPayload(text ? Integer.parseInt(TypeCodec.varchar().deserialize(bytes, protocolVersion).substring(2)) : bytes.duplicate().get());
            }

            @Override
            public WrapPayload parse(final String value) {
                return value == null ? null : new WrapPayload(Integer.parseInt(value));
            }

            @Override
            public String format(final WrapPayload value) {
                return value == null ? "NULL" : String.valueOf(value.n());
            }
        };
    }

    private static final class LateTimeCodec extends TypeCodec<LocalTime> {
        LateTimeCodec() {
            super(DataType.time(), LocalTime.class);
        }

        @Override
        public ByteBuffer serialize(final LocalTime value, final ProtocolVersion protocolVersion) {
            return value == null ? null : TypeCodec.time().serialize(value.plusSeconds(1).toNanoOfDay(), protocolVersion);
        }

        @Override
        public LocalTime deserialize(final ByteBuffer bytes, final ProtocolVersion protocolVersion) {
            final Long nanos = TypeCodec.time().deserialize(bytes, protocolVersion);
            return nanos == null ? null : LocalTime.ofNanoOfDay(nanos);
        }

        @Override
        public LocalTime parse(final String value) {
            throw new UnsupportedOperationException();
        }

        @Override
        public String format(final LocalTime value) {
            return String.valueOf(value);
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

    public static class BlobEntity {
        private byte[] data;

        public byte[] getData() {
            return data;
        }

        public void setData(final byte[] data) {
            this.data = data;
        }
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

    public static class OptionalBlobDoc {
        @Id
        private long id;
        private Optional<ByteBuffer> data;
        private Nullable<byte[]> raw;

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

        public Nullable<byte[]> getRaw() {
            return raw;
        }

        public void setRaw(final Nullable<byte[]> raw) {
            this.raw = raw;
        }
    }

    public static class TextBlobs {
        private long id;
        private StringBuilder builder;
        private StringBuffer buffer;

        public long getId() {
            return id;
        }

        public void setId(final long id) {
            this.id = id;
        }

        public StringBuilder getBuilder() {
            return builder;
        }

        public void setBuilder(final StringBuilder builder) {
            this.builder = builder;
        }

        public StringBuffer getBuffer() {
            return buffer;
        }

        public void setBuffer(final StringBuffer buffer) {
            this.buffer = buffer;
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
        private long id;
        private Optional<WrapPayload> payload = Optional.empty();

        public long getId() {
            return id;
        }

        public void setId(final long id) {
            this.id = id;
        }

        public Optional<WrapPayload> getPayload() {
            return payload;
        }

        public void setPayload(final Optional<WrapPayload> payload) {
            this.payload = payload;
        }
    }
}
