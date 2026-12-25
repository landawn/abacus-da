package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.POSITIONAL;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.SINGLE_POSITIONAL;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.sessionFor;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.LocalDate;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.detach.AttachmentPoint;
import com.datastax.oss.driver.api.core.type.DataType;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.codec.CodecNotFoundException;
import com.datastax.oss.driver.api.core.type.codec.TypeCodec;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.internal.core.type.UserDefinedTypeBuilder;
import com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.Fixture;

class CassandraCodecFallbackTest {
    private static Fixture capture(final CodecRegistry registry, final DataType type) {
        return new Fixture(registry, false, new String[] { "c" }, type);
    }

    @Test
    void unknownTypesAndUnconvertibleVectorsAreLeftToTheDriver() {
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
    void aMapCannotSilentlyBecomeASingleElementList() {
        final Map<String, Integer> map = Map.of("a", 1);
        try (var fixture = new Fixture(null, false, new String[] { "c", "id" }, DataTypes.listOf(DataTypes.INT), DataTypes.INT)) {
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, map, 1));
            assertTrue(fixture.binds.isEmpty());
        }
    }

    @Test
    void bindWithNoVariableMetadataDefersValidationToTheDriver() {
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
    void customDefaultCodecCanAcceptAnAlternateScalarButItsFailuresPropagate() {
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
    void collectionProbeFailureDoesNotPreventUnpackingASinglePositionalValue() {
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
    void byValueLookupFailureIsNotSilentlyTreatedAsAMissingCodec() {
        final CodecRegistry registry = mock(CodecRegistry.class);
        final IllegalArgumentException failure = new IllegalArgumentException("bad registration");
        when(registry.codecFor(DataTypes.INT, (Object) "3")).thenThrow(failure);
        try (var fixture = capture(registry, DataTypes.INT)) {
            assertSame(failure, assertThrows(IllegalArgumentException.class, () -> fixture.bind(SINGLE_POSITIONAL, "3")));
        }
    }

    @Test
    void scalarFieldLookupFailureKeepsTheRegistrysOriginalException() {
        final CodecRegistry registry = mock(CodecRegistry.class);
        final AttachmentPoint point = mock(AttachmentPoint.class);
        when(point.getCodecRegistry()).thenReturn(registry);
        when(point.getProtocolVersion()).thenReturn(ProtocolVersion.V4);
        final var type = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("event"))
                .withField(CqlIdentifier.fromInternal("name"), DataTypes.TEXT)
                .withAttachmentPoint(point)
                .build();
        final var codec = CassandraExecutor.UDTCodec.create(type, Map.class);
        final IllegalArgumentException failure = new IllegalArgumentException("broken field lookup");
        when(registry.codecFor(DataTypes.TEXT, (Object) "Ada")).thenThrow(failure);
        assertSame(failure, assertThrows(IllegalArgumentException.class, () -> codec.serialize(Map.of("name", "Ada"))));
    }
}
