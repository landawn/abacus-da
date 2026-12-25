package com.landawn.abacus.da.cassandra.v3;

import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.SINGLE_POSITIONAL;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.userType;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.LocalTime;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.datastax.driver.core.CodecRegistry;
import com.datastax.driver.core.DataType;
import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.TypeCodec;
import com.datastax.driver.core.exceptions.CodecNotFoundException;
import com.datastax.driver.mapping.Mapper;
import com.datastax.driver.mapping.MappingManager;
import com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.MappedCodec;

@SuppressWarnings("deprecation")
class CassandraCodecFallbackTest {
    @Test
    @SuppressWarnings("unchecked")
    void returnsTheManagersMapperForTheRequestedType() {
        final Mapper<Item> mapper = mock(Mapper.class);
        try (var managers = mockConstruction(MappingManager.class, (manager, context) -> when(manager.mapper(Item.class)).thenReturn(mapper));
             var driver = new CassandraTestFixture()) {
            assertSame(mapper, driver.executor.mapper(Item.class));
            assertEquals(1, managers.constructed().size());
        }
    }

    public record Item(String name) {
    }

    @Test
    void missingScalarCodecIsPropagatedWithoutTryingToInferACollection() {
        final CodecRegistry registry = mock(CodecRegistry.class);
        final CodecNotFoundException failure = new CodecNotFoundException("missing", DataType.cint(), null);
        when(registry.codecFor(DataType.cint())).thenThrow(failure);
        try (var driver = new CassandraTestFixture(registry)) {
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
        try (var driver = new CassandraTestFixture(registry)) {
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
        try (var driver = new CassandraTestFixture(registry)) {
            driver.columns(DataType.cint(), "c");
            assertSame(failure, assertThrows(IllegalArgumentException.class, () -> driver.executor.prepareStatement(SINGLE_POSITIONAL, "3")));
        }
    }

    @Test
    void missingRegistryStillAllowsStandardScalarConversion() {
        try (var driver = new CassandraTestFixture((CodecRegistry) null)) {
            driver.columns(DataType.cint(), "c");
            driver.executor.prepareStatement(SINGLE_POSITIONAL, "42");
            assertEquals(42, driver.values.getFirst()[0]);
        }
    }

    @Test
    void aFailedFieldLookupDistinguishesContainersFromScalars() {
        final CodecRegistry registry = mock(CodecRegistry.class);
        final var type = userType(registry, "event", "name", DataType.text());
        final var codec = CassandraExecutor.UDTCodec.create(type, Map.class);
        final IllegalArgumentException failure = new IllegalArgumentException("lookup failed");
        final var unexpectedList = List.of("a", "b");
        when(registry.codecFor(DataType.text(), (Object) unexpectedList)).thenThrow(failure);
        when(registry.codecFor(DataType.text(), (Object) "name")).thenThrow(failure);
        assertSame(failure, assertThrows(IllegalArgumentException.class, () -> codec.serialize(Map.of("name", "name"))));
        final var missing = assertThrows(CodecNotFoundException.class, () -> codec.serialize(Map.of("name", unexpectedList)));
        assertSame(failure, missing.getCause());
        assertEquals(DataType.text(), missing.getCqlType());
    }

    @Test
    void mixedTimeValuesUseAWriteOnlyCodec() {
        final CodecRegistry registry = new CodecRegistry();
        registry.register(new MappedCodec<>(LocalTime.class, TypeCodec.time(), LocalTime::toNanoOfDay, LocalTime::ofNanoOfDay));
        final List<Object> values = List.of(1L, LocalTime.ofNanoOfDay(42));
        try (var driver = new CassandraTestFixture(registry)) {
            driver.columns(DataType.list(DataType.time()), "c");
            driver.executor.prepareStatement(SINGLE_POSITIONAL, values);
            final ArgumentCaptor<TypeCodec<Object>> captured = ArgumentCaptor.captor();
            verify(driver.statements.getFirst()).set(eq(0), eq(values), captured.capture());
            final TypeCodec<Object> codec = captured.getValue();
            final var bytes = codec.serialize(values, ProtocolVersion.V4);
            assertEquals(List.of(1L, 42L), TypeCodec.list(TypeCodec.time()).deserialize(bytes.duplicate(), ProtocolVersion.V4));
            assertThrows(UnsupportedOperationException.class, () -> codec.deserialize(bytes, ProtocolVersion.V4));
            assertThrows(UnsupportedOperationException.class, () -> codec.parse("[1,42]"));
            assertThrows(UnsupportedOperationException.class, () -> codec.format(values));
        }
    }
}
