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
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.HOLDER;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.INNER;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.POSITIONAL;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.SINGLE_NAMED;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.SINGLE_POSITIONAL;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.addr;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.definitions;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.fieldMap;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.mappedCodec;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.sessionFor;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.variableDefinitions;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.mockito.AdditionalAnswers;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.data.CqlVector;
import com.datastax.oss.driver.api.core.data.TupleValue;
import com.datastax.oss.driver.api.core.data.UdtValue;
import com.datastax.oss.driver.api.core.detach.AttachmentPoint;
import com.datastax.oss.driver.api.core.type.DataType;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.TupleType;
import com.datastax.oss.driver.api.core.type.UserDefinedType;
import com.datastax.oss.driver.api.core.type.codec.CodecNotFoundException;
import com.datastax.oss.driver.api.core.type.codec.ExtraTypeCodecs;
import com.datastax.oss.driver.api.core.type.codec.MappingCodec;
import com.datastax.oss.driver.api.core.type.codec.TypeCodec;
import com.datastax.oss.driver.api.core.type.codec.TypeCodecs;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.api.core.type.reflect.GenericType;
import com.datastax.oss.driver.internal.core.cql.DefaultPreparedStatement;
import com.datastax.oss.driver.internal.core.metadata.token.Murmur3Token;
import com.datastax.oss.driver.internal.core.type.UserDefinedTypeBuilder;
import com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry;
import com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.AddrMapCodec;
import com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.Fixture;

/**
 * Driver 4 collection binding at prepared markers and inside UDT fields.
 * The tests use real codecs and local statement metadata to check encoded values, key collisions,
 * and the distinction between a collection column and a single positional parameter bundle.
 */
public class CassandraCollectionBindingTest {

    public static final class AddressGroups extends LinkedHashSet<List<Map<String, String>>> {
        private static final long serialVersionUID = 1L;
    }

    @Test
    public void aWholeContainerCodecTakesPrecedenceEvenWhenTheFirstGroupIsEmpty() {
        final List<AddressGroups> writes = new ArrayList<>();
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("whole-container");
        final var raw = TypeCodecs.listOf(TypeCodecs.listOf(TypeCodecs.udtOf(ADDR)));
        final var codec = mappedCodec(raw, AddressGroups.class, groups -> {
            writes.add(groups);
            return List.of(List.of(addr("custom", 123)));
        }, ignored -> new AddressGroups());
        registry.register(codec);
        final DataType type = raw.getCqlType();
        final var point = mock(AttachmentPoint.class);
        when(point.getProtocolVersion()).thenReturn(ProtocolVersion.V4);
        when(point.getCodecRegistry()).thenReturn(registry);
        final UserDefinedType holder = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("grouped"))
                .withField(CqlIdentifier.fromInternal("addresses"), type)
                .withAttachmentPoint(point)
                .build();
        final var fields = CassandraExecutor.UDTCodec.create(holder, Map.class);

        try (Fixture fixture = new Fixture(registry, true, new String[] { "c", "id" }, type, DataTypes.INT)) {
            for (final boolean leading : List.of(true, false)) {
                final AddressGroups input = new AddressGroups();
                final List<Map<String, String>> addresses = List.of(Map.of("street", "raw"));
                input.add(leading ? List.of() : addresses);
                input.add(leading ? addresses : List.of());
                assertSame(codec, registry.codecFor(type, input));
                writes.clear();
                assertSame(input, fixture.bind(POSITIONAL, input, 1)[0]);
                fields.serialize(Map.of("addresses", input));
                assertEquals(List.of(input, input), writes);
            }
        }
    }

    @Test
    public void emptyFirstNestedListDoesNotPreventLaterFieldMapConversion() {
        final DataType type = DataTypes.listOf(DataTypes.listOf(ADDR, true));
        final List<?> input = List.of(List.of(), List.of(Map.of("street", "Oak", "zip", 1)));
        final List<?> expected = List.of(List.of(), List.of(addr("Oak", 1)));
        try (Fixture fixture = Fixture.single(type)) {
            assertEquals(expected, fixture.bind(SINGLE_POSITIONAL, input)[0]);
        }

        final UserDefinedType holder = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("grouped"))
                .withField(CqlIdentifier.fromInternal("addresses"), type)
                .build();
        final var encoded = CassandraExecutor.UDTCodec.create(holder, Map.class).serialize(Map.of("addresses", input));
        assertEquals(expected, encoded.getObject(0));
    }

    @Test
    public void emptyFirstNestedListDoesNotPreventLaterVectorConversion() {
        final DataType type = DataTypes.listOf(DataTypes.listOf(DataTypes.vectorOf(DataTypes.FLOAT, 2), true));
        final List<?> input = List.of(List.of(), List.of(List.of(1f, 2f)));
        final List<?> expected = List.of(List.of(), List.of(CqlVector.newInstance(List.of(1f, 2f))));
        try (Fixture fixture = Fixture.single(type)) {
            assertEquals(expected, fixture.bind(SINGLE_POSITIONAL, input)[0]);
        }

        final UserDefinedType holder = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("grouped"))
                .withField(CqlIdentifier.fromInternal("vectors"), type)
                .build();
        final var encoded = CassandraExecutor.UDTCodec.create(holder, Map.class).serialize(Map.of("vectors", input));
        assertEquals(expected, encoded.getObject(0));
    }

    @Test
    public void trailingEmptyListDoesNotOverrideACustomVectorCodec() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("nested-vectors");
        registry.register(ExtraTypeCodecs.floatVectorToArray(2));
        final DataType type = DataTypes.listOf(DataTypes.listOf(DataTypes.vectorOf(DataTypes.FLOAT, 2), true));
        final List<?> input = List.of(List.of(new float[] { 1.25f, 2.5f }), List.of());
        try (Fixture fixture = new Fixture(registry, true, new String[] { "c" }, type)) {
            assertSame(input, fixture.bind(SINGLE_POSITIONAL, input)[0]);
        }
    }

    private record Street(String name) {
    }

    private record Point(float x, float y) {
    }

    private static final DataType FLOAT_PAIR = DataTypes.vectorOf(DataTypes.FLOAT, 2);

    private static CqlVector<Float> vector(final float x, final float y) {
        return CqlVector.newInstance(List.of(x, y));
    }

    private static DefaultCodecRegistry mixedRegistry() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("mixed-structures");
        final TypeCodec<CqlVector<Float>> vectors = CodecRegistry.DEFAULT.codecFor(FLOAT_PAIR);
        // Distinct transformations make silently bypassed codecs observable in the encoded bytes.
        registry.register(
                mappedCodec(vectors, float[].class, pair -> vector(pair[0] + 10, pair[1] + 10), pair -> new float[] { pair.get(0) - 10, pair.get(1) - 10 }));
        registry.register(
                mappedCodec(vectors, Point.class, point -> vector(point.x() + 20, point.y() + 20), pair -> new Point(pair.get(0) - 20, pair.get(1) - 20)));
        registry.register(new AddrMapCodec(ADDR));
        registry.register(mappedCodec(TypeCodecs.udtOf(ADDR), Street.class, street -> addr(street.name().strip(), 7), value -> new Street(value.getString(0))));
        return registry;
    }

    private static UserDefinedType attachedHolder(final CodecRegistry registry, final DataType type) {
        final var point = mock(AttachmentPoint.class);
        when(point.getProtocolVersion()).thenReturn(ProtocolVersion.DEFAULT);
        when(point.getCodecRegistry()).thenReturn(registry);
        return new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("enclosing"))
                .withField(CqlIdentifier.fromInternal("items"), type)
                .withAttachmentPoint(point)
                .build();
    }

    // Exercise both real 4.x binding paths offline. In particular, bind(null) still calls the column's
    // default codec, and a statement builder has its own variable definitions and immutable result.
    private static CassandraExecutor preparedExecutor(final CodecRegistry registry, final DataType first, final DataType second) {
        final ColumnDefinitions variables = second == null ? variableDefinitions(new String[] { "c" }, first)
                : variableDefinitions(new String[] { "c", "id" }, first, second);
        final String query = second == null ? SINGLE_POSITIONAL : POSITIONAL;
        final PreparedStatement prepared = new DefaultPreparedStatement(ByteBuffer.wrap(new byte[] { 1 }), query, variables, List.of(), null, definitions(),
                null, Map.of(), null, null, null, null, null, Map.of(), null, null, null, 0, null, null, false, registry, ProtocolVersion.DEFAULT);
        return new CassandraExecutor(sessionFor(registry, prepared), CassandraExecutor.StatementSettings.builder().fetchSize(17).build());
    }

    // Decode independently of the application codecs. Check the same input at a prepared marker and in a UDT.
    private static void assertStoredValues(final CodecRegistry registry, final DataType type, final Object input, final Object expected) {
        final TypeCodec<Object> nativeCodec = CodecRegistry.DEFAULT.codecFor(type);
        try (CassandraExecutor executor = preparedExecutor(registry, type, DataTypes.INT)) {
            final BoundStatement bound = executor.prepareStatement(POSITIONAL, input, 1);
            assertEquals(expected, nativeCodec.decode(bound.getBytesUnsafe(0), ProtocolVersion.DEFAULT));
            assertEquals(1, bound.getInt(1));
            assertEquals(17, bound.getPageSize());
        }
        final var holder = CassandraExecutor.UDTCodec.create(attachedHolder(registry, type), Map.class).serialize(Map.of("items", input));
        assertEquals(expected, nativeCodec.decode(holder.getBytesUnsafe(0), ProtocolVersion.DEFAULT));
    }

    @Test
    public void mixedVectorsHonorTheCodecOfEachElementInEitherOrder() {
        final var registry = mixedRegistry();
        final DataType type = DataTypes.listOf(FLOAT_PAIR);
        final float[] pair = { 1, 2 };
        final Point point = new Point(3, 4);
        final CqlVector<Float> nativeValue = vector(5, 6);
        final List<Float> plain = List.of(7f, 8f);
        assertStoredValues(registry, type, List.of(pair, nativeValue), List.of(vector(11, 12), nativeValue));
        assertStoredValues(registry, type, List.of(nativeValue, pair), List.of(nativeValue, vector(11, 12)));
        assertStoredValues(registry, type, List.of(pair, plain), List.of(vector(11, 12), vector(7, 8)));
        assertStoredValues(registry, type, List.of(plain, pair), List.of(vector(7, 8), vector(11, 12)));
        assertStoredValues(registry, type, List.of(point, pair, nativeValue), List.of(vector(23, 24), vector(11, 12), nativeValue));
        assertStoredValues(registry, DataTypes.listOf(type), List.of(List.of(), List.of(point)), List.of(List.of(), List.of(vector(23, 24))));
    }

    @Test
    public void registeredUdtValuesCanFollowEmptyGroupsOrNativeValues() {
        final var registry = mixedRegistry();
        final Street street = new Street("Oak");
        final UdtValue oak = addr("Oak", 7);
        final UdtValue elm = addr("Elm", 4);
        final DataType addresses = DataTypes.listOf(ADDR, true);
        assertStoredValues(registry, addresses, List.of(elm, street), List.of(elm, oak));
        assertStoredValues(registry, addresses, List.of(street, elm), List.of(oak, elm));
        final DataType groups = DataTypes.listOf(addresses);
        assertStoredValues(registry, groups, List.of(List.of(), List.of(street)), List.of(List.of(), List.of(oak)));
        try (Fixture fixture = new Fixture(registry, true, new String[] { "c", "id" }, groups, DataTypes.INT)) {
            final var homogeneous = List.of(List.of(street), List.of());
            assertSame(homogeneous, fixture.bind(POSITIONAL, homogeneous, 1)[0]);
        }
    }

    @Test
    public void detachedUdtsUseTheSessionOrEnclosingRegistryAlsoForMapKeysAndNestedFields() {
        final var registry = mixedRegistry();
        final UdtValue nativeValue = addr("Elm", 4);
        final Map<String, String> fields = Map.of("street", "Oak");
        final UdtValue encoded = ADDR.newValue().setString(0, "codec:Oak");
        final Map<Object, Object> mixed = new LinkedHashMap<>();
        mixed.put(nativeValue, vector(3, 4));
        mixed.put(fields, new float[] { 1, 2 });
        assertStoredValues(registry, DataTypes.mapOf(ADDR, FLOAT_PAIR), mixed, Map.of(nativeValue, vector(3, 4), encoded, vector(11, 12)));

        final UserDefinedType detached = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("detached"))
                .withField(CqlIdentifier.fromInternal("addresses"), DataTypes.listOf(ADDR, true))
                .build();
        final UdtValue expected = detached.newValue().setList(0, List.of(nativeValue, encoded), UdtValue.class);
        assertStoredValues(registry, detached, Map.of("addresses", List.of(nativeValue, fields)), expected);
    }

    @Test
    public void mixedMapsAreCheckedAgainstValueSpecificUdtCodecs() {
        final var registry = new DefaultCodecRegistry("conditional-maps");
        registry.register(new AddrMapCodec(ADDR) {
            @Override
            public boolean accepts(final Object value) {
                return value instanceof final Map<?, ?> fields && fields.containsKey("custom");
            }
        });
        final var custom = Map.of("street", "Oak", "custom", true);
        final var regular = Map.of("street", "Elm", "zip", 4);
        final UdtValue encoded = ADDR.newValue().setString(0, "codec:Oak");
        assertStoredValues(registry, DataTypes.listOf(ADDR), List.of(custom, regular), List.of(encoded, addr("Elm", 4)));
        assertStoredValues(registry, DataTypes.listOf(ADDR), List.of(regular, custom), List.of(addr("Elm", 4), encoded));
    }

    @Test
    public void laterNativeUdtElementsMustHaveTheCompleteExpectedSchema() {
        final var registry = mixedRegistry();
        final UserDefinedType other = new UserDefinedTypeBuilder(ADDR.getKeyspace(), ADDR.getName())
                .withField(CqlIdentifier.fromInternal("street"), DataTypes.BLOB)
                .withField(CqlIdentifier.fromInternal("zip"), DataTypes.INT)
                .build();
        final var input = List.of(addr("Elm", 4), other.newValue().setByteBuffer(0, ByteBuffer.wrap(new byte[] { 65 })));
        final DataType type = DataTypes.listOf(ADDR);
        try (Fixture fixture = new Fixture(registry, true, new String[] { "c", "id" }, type, DataTypes.INT)) {
            assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, input, 1));
            assertTrue(fixture.binds.isEmpty());
        }
        final var codec = CassandraExecutor.UDTCodec.create(attachedHolder(registry, type), Map.class);
        assertThrows(IllegalArgumentException.class, () -> codec.serialize(Map.of("items", input)));
    }

    private static void assertKeyCollision(final CodecRegistry registry, final DataType keyType, final Object first, final Object second) {
        final DataType type = DataTypes.mapOf(keyType, DataTypes.TEXT);
        final Map<Object, String> input = new LinkedHashMap<>();
        input.put(first, "first");
        input.put(second, "second");
        assertEquals(2, input.size());
        try (Fixture fixture = new Fixture(registry, true, new String[] { "c", "id" }, type, DataTypes.INT)) {
            final var failure = assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, input, 1));
            assertTrue(failure.getMessage().contains("parameter 'c'") && failure.getMessage().contains("both written"), failure.getMessage());
            assertTrue(fixture.binds.isEmpty());
        }
        final var codec = CassandraExecutor.UDTCodec.create(attachedHolder(registry, type), Map.class);
        final var failure = assertThrows(IllegalArgumentException.class, () -> codec.serialize(Map.of("items", input)));
        assertTrue(failure.getMessage().contains("items") && failure.getMessage().contains("both written"), failure.getMessage());
    }

    @Test
    public void mapKeysAreCheckedAfterEncodingEvenForHomogeneousOrNestedKeys() {
        final var registry = mixedRegistry();
        assertKeyCollision(registry, FLOAT_PAIR, new float[] { 1, 2 }, vector(11, 12));
        assertKeyCollision(registry, FLOAT_PAIR, new float[] { 1, 2 }, new float[] { 1, 2 });
        final Street first = new Street("Oak");
        final Street second = new Street("Oak ");
        assertKeyCollision(registry, ADDR, first, second);
        assertKeyCollision(registry, DataTypes.listOf(ADDR, true), List.of(first), List.of(second));
        assertKeyCollision(registry, DataTypes.mapOf(DataTypes.INT, ADDR, true), Map.of(1, first), Map.of(1, second));
        assertStoredValues(registry, DataTypes.mapOf(ADDR, DataTypes.TEXT), Map.of(first, "a", new Street("Elm"), "b"),
                Map.of(addr("Oak", 7), "a", addr("Elm", 7), "b"));
    }

    @Test
    public void applicationKeysEncodedAsWholeFrozenListsMustRemainDistinctFromNativeKeys() {
        record Block(String street) {
        }
        final var registry = new DefaultCodecRegistry("block-keys");
        registry.register(mappedCodec(TypeCodecs.listOf(TypeCodecs.udtOf(ADDR)), Block.class, block -> List.of(addr(block.street(), 3)),
                rows -> new Block(rows.getFirst().getString(0))));
        final DataType key = DataTypes.listOf(ADDR, true);
        final var nativeKey = List.of(addr("Oak", 3));
        final Map<Object, Integer> input = new LinkedHashMap<>();
        input.put(new Block("Elm"), 1);
        input.put(nativeKey, 2);
        assertStoredValues(registry, DataTypes.mapOf(key, DataTypes.INT), input, Map.of(List.of(addr("Elm", 3)), 1, nativeKey, 2));
        assertKeyCollision(registry, key, new Block("Oak"), nativeKey);
    }

    @Test
    public void duplicateKeyDiagnosticsDoNotFormatApplicationValues() {
        record Key(String street, int revision) {
            @Override
            public String toString() {
                throw new IllegalStateException("A key need not be printable");
            }
        }

        final var registry = new DefaultCodecRegistry("key-diagnostics");
        registry.register(mappedCodec(TypeCodecs.udtOf(ADDR), Key.class, key -> addr(key.street(), 7), value -> new Key(value.getString(0), 1)));
        assertKeyCollision(registry, ADDR, new Key("Oak", 1), new Key("Oak", 2));
    }

    @Test
    public void directAndNestedNativeUdtValuesRequireTheExpectedSchema() {
        final UserDefinedType other = new UserDefinedTypeBuilder(ADDR.getKeyspace(), CqlIdentifier.fromInternal("other"))
                .withField(CqlIdentifier.fromInternal("street"), DataTypes.TEXT)
                .withField(CqlIdentifier.fromInternal("zip"), DataTypes.INT)
                .build();
        final UdtValue input = other.newValue().setString(0, "street");
        final var registry = mixedRegistry();
        try (Fixture fixture = new Fixture(registry, true, new String[] { "c", "id" }, ADDR, DataTypes.INT)) {
            assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, input, 1));
            assertTrue(fixture.binds.isEmpty());
        }
        final var codec = CassandraExecutor.UDTCodec.create(attachedHolder(registry, ADDR), Map.class);
        assertThrows(IllegalArgumentException.class, () -> codec.serialize(Map.of("items", input)));
        assertStoredValues(registry, ADDR, addr("Elm", 4), addr("Elm", 4));
    }

    @Test
    public void wholeMapCodecsOwnTheKeyRepresentation() {
        final var registry = new DefaultCodecRegistry("whole-map");
        final var input = Map.of(new Street("Oak"), "a", new Street("Oak "), "b");
        final var expected = Map.of(addr("Oak", 1), "a", addr("Oak", 2), "b");
        final var codec = mappedCodec(TypeCodecs.mapOf(TypeCodecs.udtOf(ADDR), TypeCodecs.TEXT), GenericType.mapOf(Street.class, String.class), values -> {
            assertSame(input, values);
            return expected;
        }, ignored -> input);
        // Register the complete mapping first. Otherwise the driver can already infer a map codec from Street.
        registry.register(codec);
        registry.register(mappedCodec(TypeCodecs.udtOf(ADDR), Street.class, street -> addr(street.name().strip(), 7), value -> new Street(value.getString(0))));
        assertSame(codec, registry.codecFor(codec.getCqlType(), input));
        assertStoredValues(registry, codec.getCqlType(), input, expected);
    }

    @Test
    public void normalizingOneMemberDoesNotBypassARegisteredNestedCollectionCodec() {
        final var registry = new DefaultCodecRegistry("nested-lists");
        final var groups = new MappingCodec<>(TypeCodecs.listOf(TypeCodecs.udtOf(ADDR)), GenericType.listOf(Street.class)) {
            @Override
            public boolean accepts(final Object value) {
                return value instanceof final List<?> list && !list.isEmpty() && list.getFirst() instanceof Street;
            }

            @Override
            protected List<UdtValue> outerToInner(final List<Street> group) {
                return List.of(addr(group.getFirst().name(), 99));
            }

            @Override
            protected List<Street> innerToOuter(final List<UdtValue> encoded) {
                return List.of(new Street(encoded.getFirst().getString(0)));
            }
        };
        registry.register(groups);
        registry.register(mappedCodec(TypeCodecs.udtOf(ADDR), Street.class, street -> addr(street.name(), 7), value -> new Street(value.getString(0))));
        final Street oak = new Street("Oak");
        final Street elm = new Street("Elm");
        final var expected = List.of(addr("Oak", 99));
        final DataType nested = DataTypes.listOf(groups.getCqlType());
        assertStoredValues(registry, nested, List.of(List.of(), List.of(oak)), List.of(List.of(), expected));
        assertStoredValues(registry, nested, List.of(List.of(oak), List.of()), List.of(expected, List.of()));
        assertStoredValues(registry, nested, List.of(List.of(oak), List.of(addr("Elm", 3))), List.of(expected, List.of(addr("Elm", 3))));
        assertStoredValues(registry, DataTypes.mapOf(ADDR, groups.getCqlType()), Map.of(oak, List.of(oak), elm, List.of(elm)),
                Map.of(addr("Oak", 7), expected, addr("Elm", 7), List.of(addr("Elm", 99))));
    }

    @Test
    public void genericGroupCodecsCannotClaimNativeMembersByRawClassAlone() {
        final var registry = new DefaultCodecRegistry("generic-groups");
        // MappingCodec.accepts(Object) only sees List.class. Its List<Street> conversion must not receive native UdtValues.
        final var codec = mappedCodec(TypeCodecs.listOf(TypeCodecs.udtOf(ADDR)), GenericType.listOf(Street.class),
                group -> group.stream().map(street -> addr(street.name(), 99)).toList(),
                group -> group.stream().map(value -> new Street(value.getString(0))).toList());
        registry.register(codec);
        final DataType type = DataTypes.listOf(codec.getCqlType());
        final var custom = List.of(new Street("Oak"));
        final var ordinary = List.of(addr("Elm", 3));
        assertStoredValues(registry, type, List.of(custom, ordinary), List.of(List.of(addr("Oak", 99)), ordinary));
        assertStoredValues(registry, type, List.of(ordinary, custom), List.of(ordinary, List.of(addr("Oak", 99))));
    }

    private static DefaultCodecRegistry streetListRegistry() {
        final var registry = new DefaultCodecRegistry("street-lists");
        registry.register(mappedCodec(TypeCodecs.listOf(TypeCodecs.udtOf(ADDR)), GenericType.listOf(Street.class),
                streets -> streets.stream().map(street -> addr(street.name(), 99)).toList(),
                rows -> rows.stream().map(row -> new Street(row.getString(0))).toList()));
        return registry;
    }

    @Test
    public void registeredStreetListAcceptsItsMembersAndLeavesNativeListsAlone() {
        final var registry = streetListRegistry();
        final DataType type = DataTypes.listOf(ADDR);
        final var nativeList = List.of(addr("Oak", 6));
        assertStoredValues(registry, type, nativeList, nativeList);
        assertStoredValues(registry, type, List.of(new Street("Elm")), List.of(addr("Elm", 99)));
        final var numbers = List.of(1, 2, 3);
        assertStoredValues(registry, DataTypes.listOf(DataTypes.INT), numbers, numbers);

        registry.register(mappedCodec(TypeCodecs.udtOf(ADDR), Street.class, street -> addr(street.name(), 7), value -> new Street(value.getString(0))));
        assertStoredValues(registry, type, List.of(addr("Oak", 6), new Street("Elm")), List.of(addr("Oak", 6), addr("Elm", 7)));
        assertStoredValues(registry, type, List.of(new Street("Elm"), addr("Oak", 6)), List.of(addr("Elm", 7), addr("Oak", 6)));
    }

    @Test
    public void anExplicitListCodecPreservesTokenBindingAndStatementSettings() {
        final var registry = streetListRegistry();
        final var type = DataTypes.listOf(ADDR);
        final var input = List.of(addr("Oak", 3));
        // The List<Street> codec matches the raw list. The executor must select a native list codec
        // explicitly while leaving token encoding to the driver's specialized setter.
        try (CassandraExecutor executor = preparedExecutor(registry, type, DataTypes.BIGINT)) {
            final BoundStatement bound = executor.prepareStatement(POSITIONAL, input, new Murmur3Token(42L));
            assertEquals(input, CodecRegistry.DEFAULT.codecFor(type).decode(bound.getBytesUnsafe(0), ProtocolVersion.DEFAULT));
            assertEquals(42L, bound.getLong(1));
            assertEquals(17, bound.getPageSize());
        }
    }

    @Test
    public void laterCompatibleGroupCodecAndExplicitNativeCodecApplyToTheSameStatement() {
        record Building(String street) {
        }
        final var registry = streetListRegistry();
        final var buildings = mappedCodec(TypeCodecs.listOf(TypeCodecs.udtOf(ADDR)), GenericType.listOf(Building.class),
                group -> group.stream().map(building -> addr(building.street(), 52)).toList(),
                rows -> rows.stream().map(row -> new Building(row.getString(0))).toList());
        registry.register(buildings);
        final DataType type = buildings.getCqlType();
        assertSame(buildings, registry.codecFor(type, buildings.getJavaType()));
        final var custom = List.of(new Building("Elm"));
        final var encoded = List.of(addr("Elm", 52));
        assertStoredValues(registry, type, custom, encoded);
        try (CassandraExecutor executor = preparedExecutor(registry, type, type)) {
            final var nativeList = List.of(addr("Oak", 6));
            final BoundStatement bound = executor.prepareStatement(POSITIONAL, nativeList, custom);
            final TypeCodec<Object> decoder = CodecRegistry.DEFAULT.codecFor(type);
            assertEquals(nativeList, decoder.decode(bound.getBytesUnsafe(0), ProtocolVersion.DEFAULT));
            assertEquals(encoded, decoder.decode(bound.getBytesUnsafe(1), ProtocolVersion.DEFAULT));
            assertEquals(17, bound.getPageSize());
        }
    }

    @Test
    public void delegatingRegistriesStillResolveWholeAndNestedGroupCodecs() {
        final CodecRegistry facade = mock(CodecRegistry.class, AdditionalAnswers.delegatesTo(streetListRegistry()));
        final var custom = List.of(new Street("Oak"));
        final var encoded = List.of(addr("Oak", 99));
        final var nativeList = List.of(addr("Elm", 2));
        final DataType type = DataTypes.listOf(ADDR);
        assertStoredValues(facade, type, custom, encoded);
        assertStoredValues(facade, type, nativeList, nativeList);
        assertStoredValues(facade, DataTypes.listOf(type), List.of(custom, nativeList), List.of(encoded, nativeList));
    }

    @Test
    public void emptyContainersStillNeedTheRightKind() {
        final var registry = new DefaultCodecRegistry("no-crossing");
        final var map = DataTypes.mapOf(DataTypes.TEXT, DataTypes.TEXT);
        assertMissingCodec(registry, DataTypes.listOf(DataTypes.TEXT), Map.of());
        assertMissingCodec(registry, DataTypes.setOf(DataTypes.TEXT), Map.of());
        assertMissingCodec(registry, map, List.of());
        assertMissingCodec(registry, DataTypes.listOf(map), List.of(List.of()));
    }

    @Test
    public void crossContainerMappingsNeedACompatibleCodecAtEveryLevel() {
        final var registry = new DefaultCodecRegistry("cross-container");
        final var map = TypeCodecs.mapOf(TypeCodecs.TEXT, TypeCodecs.TEXT);
        final var list = TypeCodecs.listOf(TypeCodecs.TEXT);
        final var addresses = GenericType.mapOf(String.class, Street.class);
        registry.register(mappedCodec(map, GenericType.listOf(Street.class), rows -> Map.of("street", rows.getFirst().name()),
                entry -> List.of(new Street(entry.get("street")))));
        registry.register(mappedCodec(list, addresses, entry -> List.of(entry.get("street").name()), rows -> Map.of("street", new Street(rows.getFirst()))));
        final var street = new Street("Oak");
        final var names = List.of("Elm");
        final var row = Map.of("street", "Elm");
        assertStoredValues(registry, map.getCqlType(), List.of(street), Map.of("street", "Oak"));
        assertStoredValues(registry, list.getCqlType(), Map.of("street", street), List.of("Oak"));

        // The raw List and Map both match the registrations. The default driver codecs cannot
        // stand in for them because the Java container is a different kind from the CQL type.
        assertMissingCodec(registry, map.getCqlType(), names);
        try (CassandraExecutor executor = preparedExecutor(registry, map.getCqlType(), DataTypes.INT)) {
            // The raw bind hook skips conversion but still has to select a codec for the entire value.
            assertThrows(CodecNotFoundException.class, () -> executor.bind(executor.prepare(POSITIONAL), names, 1));
        }
        assertMissingCodec(registry, list.getCqlType(), row);
        final var nested = DataTypes.listOf(map.getCqlType());
        assertMissingCodec(registry, nested, List.of(names));
        assertMissingCodec(registry, DataTypes.listOf(list.getCqlType()), List.of(row));
        registry.register(mappedCodec(map, GenericType.listOf(String.class), rows -> Map.of("street", rows.getFirst()), entry -> List.of(entry.get("street"))));
        assertStoredValues(registry, map.getCqlType(), names, row);
        assertStoredValues(registry, nested, List.of(names, List.of(street)), List.of(row, Map.of("street", "Oak")));
    }

    @Test
    public void opaqueRegistryCanSupplyCustomTypeCodecsForWholeContainers() {
        final var registry = new DefaultCodecRegistry("indirect");
        final var map = TypeCodecs.mapOf(TypeCodecs.TEXT, TypeCodecs.TEXT);
        final var list = TypeCodecs.listOf(TypeCodecs.TEXT);
        final var mapCodec = mappedCodec(map, GenericType.listOf(Street.class), rows -> Map.of("street", rows.getFirst().name()),
                row -> List.of(new Street(row.get("street"))));
        final var listCodec = mappedCodec(list, GenericType.listOf(Street.class), rows -> List.of(rows.getFirst().name()),
                row -> List.of(new Street(row.getFirst())));
        // A registry and a custom TypeCodec can both be supplied by the application.
        registry.register(mock(TypeCodec.class, AdditionalAnswers.delegatesTo(mapCodec)));
        registry.register(mock(TypeCodec.class, AdditionalAnswers.delegatesTo(listCodec)));
        final CodecRegistry facade = mock(CodecRegistry.class, AdditionalAnswers.delegatesTo(registry));
        final var street = List.of(new Street("Oak"));
        assertStoredValues(facade, map.getCqlType(), street, Map.of("street", "Oak"));
        assertStoredValues(facade, list.getCqlType(), street, List.of("Oak"));
        assertStoredValues(facade, DataTypes.listOf(list.getCqlType()), List.of(street, List.of("Elm")), List.of(List.of("Oak"), List.of("Elm")));
        assertMissingCodec(facade, map.getCqlType(), List.of("Elm"));
    }

    @Test
    public void opaqueRegistryCanUseAParameterizedScalarCodecAlongsideNativeValues() {
        final var registry = new DefaultCodecRegistry("optional-scalars");
        registry.register(ExtraTypeCodecs.optionalOf(TypeCodecs.BIGINT));
        final CodecRegistry facade = mock(CodecRegistry.class, AdditionalAnswers.delegatesTo(registry));
        final var list = DataTypes.listOf(DataTypes.BIGINT);
        assertMissingCodec(facade, list, Map.of("key", 1L));
        assertMissingCodec(facade, DataTypes.mapOf(DataTypes.TEXT, DataTypes.TEXT), List.of("a"));
        assertStoredValues(facade, list, List.of(Optional.of(1L), 2L), List.of(1L, 2L));
        assertNullMemberRejected(facade, list, List.of(Optional.empty(), Optional.of(2L)));
    }

    @Test
    public void aCodecMayEncodeANullCollectionButNotANullMember() {
        record Group(List<Long> items) {
        }

        final var registry = new DefaultCodecRegistry("null-collection");
        registry.register(mappedCodec(TypeCodecs.listOf(TypeCodecs.BIGINT), Group.class, Group::items, Group::new));
        final DataType group = DataTypes.listOf(DataTypes.BIGINT, true);
        final DataType groups = DataTypes.listOf(group);
        final Group absent = new Group(null);
        final Group empty = new Group(List.of());
        // Check bytes. Decoding a CQL null with the driver's list codec gives the same result as decoding an empty list.
        try (CassandraExecutor executor = preparedExecutor(registry, group, DataTypes.INT)) {
            assertNull(executor.prepareStatement(POSITIONAL, absent, 1).getBytesUnsafe(0));
        }
        final var holder = CassandraExecutor.UDTCodec.create(attachedHolder(registry, group), Map.class);
        assertNull(holder.serialize(Map.of("items", absent)).getBytesUnsafe(0));
        assertStoredValues(registry, groups, List.of(empty, List.of(1L)), List.of(List.of(), List.of(1L)));
        assertMissingCodec(new DefaultCodecRegistry("no-group-codec"), groups, List.of(empty));

        assertNullMemberRejected(registry, groups, List.of(absent));
        assertNullMemberRejected(registry, groups, List.of(List.of(1L), absent));
        assertNullMemberRejected(registry, DataTypes.setOf(group), Set.of(absent, empty));
        assertNullMemberRejected(registry, DataTypes.mapOf(group, DataTypes.INT), Map.of(absent, 1));
        assertNullMemberRejected(registry, DataTypes.mapOf(DataTypes.INT, group), Map.of(1, absent));
        assertNullMemberRejected(registry, DataTypes.listOf(groups), List.of(List.of(empty, absent)));
    }

    @Test
    public void mixedCollectionsCannotContainScalarsEncodedAsNull() {
        final var registry = new DefaultCodecRegistry("null-member");
        registry.register(mappedCodec(TypeCodecs.BIGINT, OptionalLong.class, value -> value.isPresent() ? value.getAsLong() : null, OptionalLong::of));
        final var list = DataTypes.listOf(DataTypes.BIGINT);
        assertStoredValues(registry, list, List.of(1L, OptionalLong.of(2L)), List.of(1L, 2L));
        assertNullMemberRejected(registry, list, List.of(1L, OptionalLong.empty()));
        assertNullMemberRejected(registry, list, List.of(OptionalLong.empty(), 1L));

        // For a homogeneous list the driver's collection codec owns the write and rejects the
        // null bytes itself. Preserve that diagnostic without encoding each scalar twice.
        final var homogeneous = List.of(OptionalLong.of(1L), OptionalLong.empty());
        try (CassandraExecutor executor = preparedExecutor(registry, list, DataTypes.INT)) {
            final var failure = assertThrows(NullPointerException.class, () -> executor.prepareStatement(POSITIONAL, homogeneous, 1));
            assertTrue(failure.getMessage().contains("CQL NULL"), failure.getMessage());
            final var holder = CassandraExecutor.UDTCodec.create(attachedHolder(registry, list), Map.class);
            final var field = assertThrows(NullPointerException.class, () -> holder.serialize(Map.of("items", homogeneous)));
            assertEquals(failure.getMessage(), field.getMessage());
        }
    }

    private static void assertNullMemberRejected(final CodecRegistry registry, final DataType type, final Object input) {
        try (CassandraExecutor executor = preparedExecutor(registry, type, DataTypes.INT)) {
            final var failure = assertThrows(IllegalArgumentException.class, () -> executor.prepareStatement(POSITIONAL, input, 1));
            assertTrue(failure.getMessage().contains("CQL NULL"), failure.getMessage());
            assertTrue(failure.getMessage().contains("parameter"), failure.getMessage());
        }
        final var holder = CassandraExecutor.UDTCodec.create(attachedHolder(registry, type), Map.class);
        final var failure = assertThrows(IllegalArgumentException.class, () -> holder.serialize(Map.of("items", input)));
        assertTrue(failure.getMessage().contains("CQL NULL"), failure.getMessage());
        assertTrue(failure.getMessage().contains("items"), failure.getMessage());
    }

    @Test
    public void normalizationDoesNotDropInvalidMembersAfterAValidFieldMap() {
        final var registry = new DefaultCodecRegistry("invalid-members");
        final var field = fieldMap("Oak", 1);
        final var values = DataTypes.listOf(ADDR);
        try (CassandraExecutor executor = preparedExecutor(registry, values, DataTypes.INT)) {
            final var codec = CassandraExecutor.UDTCodec.create(attachedHolder(registry, values), Map.class);
            for (final Object first : List.of(addr("Oak", 1), field)) {
                final var input = Arrays.asList(first, null);
                final var statementFailure = assertThrows(NullPointerException.class, () -> executor.prepareStatement(POSITIONAL, input, 1));
                final var fieldFailure = assertThrows(NullPointerException.class, () -> codec.serialize(Map.of("items", input)));
                assertTrue(statementFailure.getMessage().contains("elements cannot be null"), statementFailure.getMessage());
                assertEquals(statementFailure.getMessage(), fieldFailure.getMessage());
            }
        }

        final var maps = DataTypes.listOf(DataTypes.mapOf(ADDR, DataTypes.INT, true));
        final var wrongKind = List.of(Map.of(field, 1), List.of());
        assertMissingCodec(registry, maps, wrongKind);
    }

    @Test
    public void nestedCollectionsUseTheDeclaredCqlKindEvenWithOnlyNativeMembers() {
        final var set = new LinkedHashSet<>(List.of(addr("Oak", 7), addr("Elm", 4)));
        final var list = new ArrayList<>(set);
        assertStoredValues(CodecRegistry.DEFAULT, DataTypes.listOf(DataTypes.listOf(ADDR, true)), List.of(set), List.of(list));
        assertStoredValues(CodecRegistry.DEFAULT, DataTypes.listOf(DataTypes.setOf(ADDR, true)), List.of(list), List.of(set));
        assertStoredValues(CodecRegistry.DEFAULT, DataTypes.mapOf(DataTypes.INT, DataTypes.listOf(DataTypes.TEXT, true)), Map.of(1, Set.of("a")),
                Map.of(1, List.of("a")));
    }

    @Test
    void aSetFieldRejectsCyclicInputsBeforeHashingThem() {
        for (final CodecRegistry registry : List.of(CodecRegistry.DEFAULT, textRegistry())) {
            final var codec = CassandraExecutor.UDTCodec.create(attachedHolder(registry, DataTypes.setOf(DataTypes.TEXT)), Map.class);
            final List<Object> items = new ArrayList<>();
            items.add(items);
            assertThrows(IllegalArgumentException.class, () -> codec.serialize(Map.of("items", items)));

            items.set(0, Map.of("value", Optional.of(items)));
            final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> codec.serialize(Map.of("items", items)));
            assertTrue(failure.getMessage().contains("items"));
            assertEquals(Set.of("a", "b"), codec.serialize(Map.of("items", List.of("a", "b", "a"))).getSet(0, String.class));
        }
    }

    @Test
    void aSetFieldAcceptsRepeatedReferencesToAnAcyclicList() {
        final var type = DataTypes.setOf(DataTypes.listOf(DataTypes.TEXT, true));
        final var codec = CassandraExecutor.UDTCodec.create(attachedHolder(CodecRegistry.DEFAULT, type), Map.class);
        final List<String> child = List.of("a", "b");
        final UdtValue result = codec.serialize(Map.of("items", List.of(child, child)));
        assertEquals(Set.of(child), result.get(0, GenericType.setOf(GenericType.listOf(String.class))));
    }

    // The kind of a field's collection is adapted alike whether or not a registered codec makes the binder look at the elements.
    @Test
    public void registeredCodecsDoNotChangeHowTheOtherCollectionKindIsBound() {
        final var registry = new DefaultCodecRegistry("set-as-list");
        // Accepts any Set for a list<int>, but declares members that an Integer is not.
        registry.register(
                mappedCodec(TypeCodecs.listOf(TypeCodecs.INT), GenericType.setOf(Street.class), streets -> List.of(streets.size()), numbers -> Set.of()));
        registry.register(
                mappedCodec(TypeCodecs.setOf(TypeCodecs.INT), GenericType.listOf(Street.class), streets -> Set.of(streets.size()), numbers -> List.of()));

        for (final CodecRegistry each : List.of(CodecRegistry.DEFAULT, textRegistry(), registry)) {
            assertStoredValues(each, DataTypes.listOf(DataTypes.TEXT), new LinkedHashSet<>(List.of("b", "a")), List.of("b", "a"));
            assertStoredValues(each, DataTypes.setOf(DataTypes.TEXT), List.of("b", "a", "b"), Set.of("a", "b"));
        }

        final UserDefinedType holder = attachedHolder(registry, DataTypes.listOf(DataTypes.INT));
        final UdtValue numbers = CassandraExecutor.UDTCodec.create(holder, Map.class).serialize(Map.of("items", new LinkedHashSet<>(List.of(2, 1))));
        assertEquals(List.of(2, 1), numbers.getList(0, Integer.class));
        final UserDefinedType setHolder = attachedHolder(registry, DataTypes.setOf(DataTypes.INT));
        final UdtValue distinct = CassandraExecutor.UDTCodec.create(setHolder, Map.class).serialize(Map.of("items", List.of(2, 1, 2)));
        assertEquals(Set.of(1, 2), distinct.getSet(0, Integer.class));
    }

    private static DefaultCodecRegistry textRegistry() {
        final var registry = new DefaultCodecRegistry("mixed-text");
        registry.register(mappedCodec(TypeCodecs.TEXT, StringBuilder.class, text -> text.toString().strip(), StringBuilder::new));
        registry.register(mappedCodec(TypeCodecs.udtOf(ADDR), Street.class, street -> addr(street.name(), 7), value -> new Street(value.getString(0))));
        return registry;
    }

    @Test
    public void aBroadScalarCodecCannotOverrideLaterBuiltInValues() {
        final var registry = new DefaultCodecRegistry("broad-scalars");
        registry.register(mappedCodec(TypeCodecs.BIGINT, Number.class, value -> value.longValue() + 100, value -> value));
        registry.register(mappedCodec(TypeCodecs.TEXT, CharSequence.class, value -> value + "#", value -> value));
        final DataType list = DataTypes.listOf(DataTypes.BIGINT);
        assertStoredValues(registry, list, List.of(2, 3L), List.of(102L, 3L));
        assertStoredValues(registry, list, List.of(3L, 2), List.of(3L, 102L));
        assertStoredValues(registry, DataTypes.listOf(list), List.of(List.of(2), List.of(3L)), List.of(List.of(102L), List.of(3L)));
        assertStoredValues(registry, DataTypes.listOf(DataTypes.TEXT), List.of(new StringBuilder("a"), "b"), List.of("a#", "b"));

        final var map = DataTypes.mapOf(DataTypes.TEXT, DataTypes.BIGINT);
        final Map<String, Number> input = new LinkedHashMap<>();
        input.put("a", 2);
        input.put("b", 3L);
        assertStoredValues(registry, map, input, Map.of("a", 102L, "b", 3L));
    }

    @Test
    public void aValueSpecificNumberCodecCannotEncodeRejectedCollectionMembers() {
        final var registry = new DefaultCodecRegistry("even-only");
        registry.register(new MappingCodec<>(TypeCodecs.BIGINT, GenericType.of(Number.class)) {
            @Override
            public boolean accepts(final Object value) {
                return value instanceof final Integer number && number % 2 == 0;
            }

            @Override
            protected Long outerToInner(final Number value) {
                assertTrue(accepts(value));
                return value.longValue() + 100;
            }

            @Override
            protected Number innerToOuter(final Long value) {
                return value;
            }
        });
        final var list = DataTypes.listOf(DataTypes.BIGINT);
        final var set = DataTypes.setOf(DataTypes.BIGINT);
        final var map = DataTypes.mapOf(DataTypes.BIGINT, DataTypes.BIGINT);
        assertStoredValues(registry, list, List.of(2, 4), List.of(102L, 104L));
        assertStoredValues(registry, set, Set.of(2, 4), Set.of(102L, 104L));
        assertStoredValues(registry, map, Map.of(2, 4, 6, 8), Map.of(102L, 104L, 106L, 108L));
        for (final var input : List.of(List.of(1, 2), List.of(2, 1))) {
            assertMissingCodec(registry, list, input);
            assertMissingCodec(registry, set, new LinkedHashSet<>(input));
            final var entries = new LinkedHashMap<Integer, Integer>();
            entries.put(4, 6);
            entries.put(input.getFirst(), input.getLast());
            assertMissingCodec(registry, map, entries);
            assertMissingCodec(registry, map, entries.reversed());
        }
    }

    private static void assertMissingCodec(final CodecRegistry registry, final DataType type, final Object input) {
        try (CassandraExecutor executor = preparedExecutor(registry, type, DataTypes.INT)) {
            assertThrows(CodecNotFoundException.class, () -> executor.prepareStatement(POSITIONAL, input, 1));
        }
        final var codec = CassandraExecutor.UDTCodec.create(attachedHolder(registry, type), Map.class);
        assertThrows(CodecNotFoundException.class, () -> codec.serialize(Map.of("items", input)));
    }

    @Test
    public void rejectedUdtValuesCannotUseAnInferredApplicationCodec() {
        final var registry = new DefaultCodecRegistry("conditional-streets");
        final var accepted = new Street("Elm");
        final var rejected = new Street("Oak");
        registry.register(new MappingCodec<>(TypeCodecs.udtOf(ADDR), GenericType.of(Street.class)) {
            @Override
            public boolean accepts(final Object value) {
                return value == accepted;
            }

            @Override
            protected UdtValue outerToInner(final Street value) {
                assertSame(accepted, value);
                return addr(value.name(), 1);
            }

            @Override
            protected Street innerToOuter(final UdtValue value) {
                return new Street(value.getString(0));
            }
        });
        final DataType list = DataTypes.listOf(ADDR);
        assertStoredValues(registry, list, List.of(accepted), List.of(addr("Elm", 1)));
        assertMissingCodec(registry, list, List.of(rejected));
        assertMissingCodec(registry, list, List.of(accepted, rejected));
    }

    @Test
    public void replacementPrimitiveCodecsApplyOnceInFlatAndNestedCollections() {
        final var shifted = mappedCodec(TypeCodecs.BIGINT, Long.class, number -> number + 10, value -> value);
        final var registry = new DefaultCodecRegistry("replacement-primitives", TypeCodecs.INT, shifted);
        registry.register(mappedCodec(TypeCodecs.BIGINT, Integer.class, number -> number + 100L, Long::intValue));
        final DataType list = DataTypes.listOf(DataTypes.BIGINT);
        assertStoredValues(registry, list, List.of(1L, 2), List.of(11L, 102L));
        assertStoredValues(registry, DataTypes.listOf(list), List.of(List.of(1L, 2)), List.of(List.of(11L, 102L)));
        // bind() also accepts raw parameters. They have not been converted to the native driver representation.
        try (CassandraExecutor executor = preparedExecutor(registry, list, DataTypes.INT)) {
            final var bound = executor.bind(executor.prepare(POSITIONAL), List.of(1L, 2L), 1);
            assertEquals(List.of(11L, 12L), TypeCodecs.listOf(TypeCodecs.BIGINT).decode(bound.getBytesUnsafe(0), ProtocolVersion.DEFAULT));

            final var wrapped = Optional.of(List.of(1L, 2));
            final Object[] arguments = { wrapped, 1 };
            final var converted = executor.prepareStatement(POSITIONAL, arguments);
            assertEquals(List.of(11L, 102L), TypeCodecs.listOf(TypeCodecs.BIGINT).decode(converted.getBytesUnsafe(0), ProtocolVersion.DEFAULT));
            assertSame(wrapped, arguments[0]);
        }
    }

    @Test
    public void aSetOfCustomMembersWritesEachConvertedValueOnce() {
        final var registry = textRegistry();
        final var codec = TypeCodecs.setOf(TypeCodecs.TEXT);
        final Set<StringBuilder> input = Set.of(new StringBuilder(" a"), new StringBuilder("a"));
        // Decoding into a set would conceal duplicate entries in the encoded data.
        final ByteBuffer expected = codec.encode(Set.of("a"), ProtocolVersion.DEFAULT);
        try (CassandraExecutor executor = preparedExecutor(registry, codec.getCqlType(), DataTypes.INT)) {
            assertEquals(expected, executor.prepareStatement(POSITIONAL, input, 1).getBytesUnsafe(0));
        }
        final var holder = CassandraExecutor.UDTCodec.create(attachedHolder(registry, codec.getCqlType()), Map.class);
        assertEquals(expected, holder.serialize(Map.of("items", input)).getBytesUnsafe(0));
    }

    @Test
    public void mixedRegisteredScalarsWorkOnBothSidesOfUdtAndOrdinaryMaps() {
        final var registry = textRegistry();
        final var input = new LinkedHashMap<>();
        input.put(new StringBuilder(" a"), new Street("Oak"));
        input.put("b", addr("Elm", 3));
        assertStoredValues(registry, DataTypes.mapOf(DataTypes.TEXT, ADDR), input, Map.of("a", addr("Oak", 7), "b", addr("Elm", 3)));
        input.clear();
        input.put(new Street("Oak"), new StringBuilder("a "));
        input.put(addr("Elm", 3), "b");
        assertStoredValues(registry, DataTypes.mapOf(ADDR, DataTypes.TEXT), input, Map.of(addr("Oak", 7), "a", addr("Elm", 3), "b"));
        input.clear();
        input.put(new StringBuilder(" a"), 2);
        input.put("b", 3);
        assertStoredValues(registry, DataTypes.mapOf(DataTypes.TEXT, DataTypes.INT), input, Map.of("a", 2, "b", 3));
        assertStoredValues(registry, DataTypes.listOf(DataTypes.TEXT), List.of("a", new StringBuilder("b ")), List.of("a", "b"));
        assertStoredValues(registry, DataTypes.setOf(DataTypes.TEXT), new LinkedHashSet<>(List.of(new StringBuilder(" a"), "b")), Set.of("a", "b"));
        assertStoredValues(registry, DataTypes.listOf(DataTypes.listOf(DataTypes.TEXT, true)), List.of(List.of(), List.of(new StringBuilder("b "))),
                List.of(List.of(), List.of("b")));
    }

    @Test
    public void registeredScalarMapKeysCannotCollideWithOrWithoutAUdt() {
        final var registry = textRegistry();
        assertKeyCollision(registry, DataTypes.TEXT, new StringBuilder("a"), new StringBuilder(" a"));
        assertKeyCollision(registry, DataTypes.TEXT, new StringBuilder("a"), "a");
        assertKeyCollision(registry, DataTypes.listOf(DataTypes.TEXT, true), List.of("a"), List.of(new StringBuilder(" a")));
        final var input = new LinkedHashMap<>();
        input.put(new StringBuilder("a"), new Street("Oak"));
        input.put(new StringBuilder(" a"), new Street("Elm"));
        final DataType type = DataTypes.mapOf(DataTypes.TEXT, ADDR);
        try (CassandraExecutor executor = preparedExecutor(registry, type, DataTypes.INT)) {
            final var failure = assertThrows(IllegalArgumentException.class, () -> executor.prepareStatement(POSITIONAL, input, 1));
            assertTrue(failure.getMessage().contains("entry 1"), failure.getMessage());
        }
        final var codec = CassandraExecutor.UDTCodec.create(attachedHolder(registry, type), Map.class);
        assertThrows(IllegalArgumentException.class, () -> codec.serialize(Map.of("items", input)));
    }

    @Test
    public void dateChecksRunBeforeCustomMembersCanWrapAnOutOfRangeDate() {
        final var registry = new DefaultCodecRegistry("mixed-dates");
        registry.register(ExtraTypeCodecs.optionalOf(TypeCodecs.DATE));
        final DataType type = DataTypes.listOf(DataTypes.DATE);
        final var input = List.of(LocalDate.EPOCH, Optional.of(LocalDate.ofEpochDay(1L + Integer.MAX_VALUE)));
        try (CassandraExecutor executor = preparedExecutor(registry, type, DataTypes.INT)) {
            final var failure = assertThrows(IllegalArgumentException.class, () -> executor.prepareStatement(POSITIONAL, input, 1));
            assertTrue(failure.getMessage().contains("parameter 'c'") && failure.getMessage().contains("outside the range"), failure.getMessage());
        }
        final var codec = CassandraExecutor.UDTCodec.create(attachedHolder(registry, type), Map.class);
        final var failure = assertThrows(IllegalArgumentException.class, () -> codec.serialize(Map.of("items", input)));
        assertTrue(failure.getMessage().contains("items") && failure.getMessage().contains("outside the range"), failure.getMessage());
    }

    @Test
    public void genericContainerCodecsLeaveOneMarkerBundlesUnpacked() {
        final var registry = streetListRegistry();
        final DataType lists = DataTypes.listOf(ADDR);
        final var address = new Street("Oak");
        final var nativeAddress = addr("Elm", 3);
        final var list = List.of(address);
        final var nativeList = List.of(nativeAddress);
        final TypeCodec<Object> listDecoder = CodecRegistry.DEFAULT.codecFor(lists);
        try (CassandraExecutor executor = preparedExecutor(registry, lists, null)) {
            for (final Object input : List.of(list, List.of(list))) {
                final BoundStatement bound = executor.prepareStatement(SINGLE_POSITIONAL, input);
                assertEquals(List.of(addr("Oak", 99)), listDecoder.decode(bound.getBytesUnsafe(0), ProtocolVersion.DEFAULT));
            }
            for (final Object input : List.of(nativeList, List.of(nativeList))) {
                final BoundStatement bound = executor.prepareStatement(SINGLE_POSITIONAL, input);
                assertEquals(nativeList, listDecoder.decode(bound.getBytesUnsafe(0), ProtocolVersion.DEFAULT));
            }
        }

        final var codec = mappedCodec(TypeCodecs.mapOf(TypeCodecs.TEXT, TypeCodecs.udtOf(ADDR)), GenericType.mapOf(String.class, Street.class),
                addresses -> Map.of("c", addr(addresses.get("c").name(), 88)), rows -> Map.of("c", new Street(rows.get("c").getString(0))));
        registry.register(codec);
        final var map = Map.of("c", address);
        final var nativeMap = Map.of("c", nativeAddress);
        final TypeCodec<Object> mapDecoder = CodecRegistry.DEFAULT.codecFor(codec.getCqlType());
        try (CassandraExecutor executor = preparedExecutor(registry, codec.getCqlType(), null)) {
            for (final Object input : List.of(map, Map.of("c", map))) {
                final BoundStatement bound = executor.prepareStatement(SINGLE_POSITIONAL, input);
                assertEquals(Map.of("c", addr("Oak", 88)), mapDecoder.decode(bound.getBytesUnsafe(0), ProtocolVersion.DEFAULT));
            }
            for (final Object input : List.of(nativeMap, Map.of("c", nativeMap))) {
                final BoundStatement bound = executor.prepareStatement(SINGLE_POSITIONAL, input);
                assertEquals(nativeMap, mapDecoder.decode(bound.getBytesUnsafe(0), ProtocolVersion.DEFAULT));
            }
        }
    }

    private static void assertSingleCollection(final DataType type, final Object value, final Object expected) {
        assertSingleCollection(CodecRegistry.DEFAULT, type, value, expected);
    }

    private static void assertSingleCollection(final CodecRegistry registry, final DataType type, final Object value, final Object expected) {
        final TypeCodec<Object> decoder = CodecRegistry.DEFAULT.codecFor(type);
        try (CassandraExecutor executor = preparedExecutor(registry, type, null)) {
            for (final Object input : List.of(value, List.of(value), Set.of(value))) {
                final BoundStatement bound = executor.prepareStatement(SINGLE_POSITIONAL, input);
                assertEquals(expected, decoder.decode(bound.getBytesUnsafe(0), ProtocolVersion.DEFAULT), () -> type + " from " + input);
            }
        }
    }

    @Test
    public void singleCollectionMarkerUnpacksOnlyTheExtraLayerAroundFieldMaps() {
        final var oak = fieldMap("Oak", 2);
        final var expected = addr("Oak", 2);
        assertSingleCollection(DataTypes.listOf(ADDR), List.of(oak), List.of(expected));
        assertSingleCollection(DataTypes.listOf(ADDR), Set.of(oak), List.of(expected));
        assertSingleCollection(DataTypes.setOf(ADDR), List.of(oak), Set.of(expected));
        assertSingleCollection(DataTypes.listOf(DataTypes.listOf(ADDR, true)), List.of(List.of(oak)), List.of(List.of(expected)));
        assertSingleCollection(DataTypes.setOf(DataTypes.listOf(ADDR, true)), List.of(Set.of(oak)), Set.of(List.of(expected)));
        assertSingleCollection(DataTypes.listOf(DataTypes.mapOf(ADDR, DataTypes.TEXT, true)), List.of(Map.of(oak, "x")), List.of(Map.of(expected, "x")));
        assertSingleCollection(DataTypes.listOf(DataTypes.setOf(DataTypes.INT, true)), Set.of(List.of(2)), List.of(Set.of(2)));
    }

    @Test
    public void singleCollectionMarkerKeepsTheElementsOfEachVectorTogether() {
        final var pairs = DataTypes.listOf(FLOAT_PAIR);
        final var expected = List.of(vector(1, 2));
        assertSingleCollection(pairs, List.of(List.of(1f, 2f)), expected);
        assertSingleCollection(pairs, Set.of(new float[] { 1f, 2f }), expected);
        assertSingleCollection(pairs, List.of(vector(1, 2)), expected);
        assertSingleCollection(pairs, Set.of(vector(1, 2)), expected);
        assertSingleCollection(DataTypes.listOf(DataTypes.vectorOf(DataTypes.FLOAT, 1)), Set.of(List.of(1f)), List.of(CqlVector.newInstance(List.of(1f))));
        assertSingleCollection(DataTypes.setOf(pairs), List.of(Set.of(List.of(1f, 2f))), Set.of(expected));
    }

    @Test
    public void singleCollectionMarkerRecognizesRegisteredVectorLeavesAcrossCollectionKinds() {
        assertSingleCollection(mixedRegistry(), DataTypes.listOf(FLOAT_PAIR), Set.of(new Point(1, 2)), List.of(vector(21, 22)));
    }

    @Test
    public void anEmptyFirstChildCannotCauseTheLossOfOneCollectionLevel() {
        final var type = DataTypes.listOf(DataTypes.listOf(DataTypes.listOf(ADDR, true), true));
        final var nativeValue = addr("Oak", 2);
        final var expected = List.of(List.of(List.of(), List.of(nativeValue)));
        // The outer Set is the column value. The inner List only looks like the whole column
        // because the driver's inferred codec checks its empty first child.
        assertSingleCollection(type, Set.of(List.of(List.of(), List.of(fieldMap("Oak", 2)))), expected);
        assertSingleCollection(type, Set.of(List.of(List.of(), List.of(nativeValue))), expected);
    }

    @Test
    public void anEmptyFirstChildCannotAddAnExtraCollectionLevelEither() {
        final var type = DataTypes.listOf(DataTypes.listOf(DataTypes.listOf(ADDR, true), true));
        final var expected = List.of(List.of(), List.of(List.of(addr("Oak", 2))));
        assertSingleCollection(type, List.of(List.of(), List.of(List.of(fieldMap("Oak", 2)))), expected);
        assertSingleCollection(type, expected, expected);

        final var vectors = DataTypes.listOf(DataTypes.listOf(DataTypes.listOf(FLOAT_PAIR, true), true));
        assertSingleCollection(vectors, List.of(List.of(), List.of(List.of(List.of(1f, 2f)))), List.of(List.of(), List.of(List.of(vector(1, 2)))));
    }

    @Test
    public void onlyAnEmptyGroupAtTheColumnDepthIsAPositionalValue() {
        for (final DataType leaf : List.of(DataTypes.INT, ADDR)) {
            final DataType flat = DataTypes.listOf(leaf);
            final DataType nested = DataTypes.listOf(DataTypes.listOf(leaf, true));
            final var value = List.of(Set.of());
            try (CassandraExecutor executor = preparedExecutor(CodecRegistry.DEFAULT, flat, null)) {
                final BoundStatement bound = executor.prepareStatement(SINGLE_POSITIONAL, value);
                assertEquals(List.of(), CodecRegistry.DEFAULT.codecFor(flat).decode(bound.getBytesUnsafe(0), ProtocolVersion.DEFAULT));
            }
            try (CassandraExecutor executor = preparedExecutor(CodecRegistry.DEFAULT, nested, null)) {
                final BoundStatement bound = executor.prepareStatement(SINGLE_POSITIONAL, value);
                assertEquals(List.of(List.of()), CodecRegistry.DEFAULT.codecFor(nested).decode(bound.getBytesUnsafe(0), ProtocolVersion.DEFAULT));
            }
        }
    }

    @Test
    public void registeredGroupsAndGenuinelyAmbiguousEmptyGroupsKeepTheirPriority() {
        final var codec = TypeCodecs.listOf(TypeCodecs.listOf(TypeCodecs.listOf(TypeCodecs.udtOf(ADDR))));
        final var registry = new DefaultCodecRegistry("shallow-address-groups");
        final List<List<Street>> groups = List.of(List.of(), List.of(new Street("Oak")));
        final var expected = List.of(List.of(List.of(addr("Oak", 99))));
        registry.register(mappedCodec(codec, GenericType.listOf(GenericType.listOf(Street.class)), rows -> expected, stored -> groups));
        try (CassandraExecutor executor = preparedExecutor(registry, codec.getCqlType(), null)) {
            for (final Object input : List.of(groups, Set.of(groups), List.of(groups))) {
                final BoundStatement bound = executor.prepareStatement(SINGLE_POSITIONAL, input);
                assertEquals(expected, codec.decode(bound.getBytesUnsafe(0), ProtocolVersion.DEFAULT));
            }
        }
        try (CassandraExecutor executor = preparedExecutor(CodecRegistry.DEFAULT, codec.getCqlType(), null)) {
            final var emptyGroups = List.of(List.of(), List.of());
            final BoundStatement direct = executor.prepareStatement(SINGLE_POSITIONAL, List.of(emptyGroups));
            assertEquals(List.of(emptyGroups), codec.decode(direct.getBytesUnsafe(0), ProtocolVersion.DEFAULT));
            final BoundStatement bundled = executor.prepareStatement(SINGLE_POSITIONAL, Set.of(emptyGroups));
            assertEquals(emptyGroups, codec.decode(bundled.getBytesUnsafe(0), ProtocolVersion.DEFAULT));
        }
    }

    @Test
    public void anInferredOuterCodecCannotClaimANestedGroupByRawListAlone() {
        final var pairs = TypeCodecs.listOf(TypeCodecs.listOf(TypeCodecs.udtOf(ADDR)));
        final var triples = TypeCodecs.listOf(pairs);
        final var groups = GenericType.listOf(GenericType.listOf(String.class));
        final var registry = new DefaultCodecRegistry("nested-raw-lists");
        registry.register(
                mappedCodec(pairs, groups, rows -> rows.stream().map(row -> row.stream().map(name -> addr(name, 99)).toList()).toList(), stored -> List.of()));
        final var type = triples.getCqlType();
        final var oak = addr("Oak", 2);
        final var direct = List.of(List.of(List.of(), List.of(oak)));
        final var bundled = List.of(List.of(), List.of(List.of(oak)));

        // The driver's outer list codec delegates accepts(Object) to the registered pair codec.
        // The latter only sees a raw List whether the caller supplied two, three or four levels.
        assertSingleCollection(registry, type, direct, direct);
        assertSingleCollection(registry, type, Set.of(List.of(List.of(), List.of(oak))), direct);
        assertSingleCollection(registry, type, List.of(List.of(), List.of(List.of(fieldMap("Oak", 2)))), bundled);
        assertSingleCollection(registry, type, List.of(List.of(List.of("Oak"))), List.of(List.of(List.of(addr("Oak", 99)))));

        registry.register(mappedCodec(triples, groups, rows -> List.of(List.of(List.of(addr("Elm", 98)))), stored -> List.of()));
        assertSingleCollection(registry, type, Set.of(List.of(List.of(), List.of(oak))), direct);
        assertSingleCollection(registry, type, bundled, bundled);
    }

    @Test
    public void aValidNativeOuterListStillWinsOverAnAcceptedInnerGroup() {
        final var codec = TypeCodecs.listOf(TypeCodecs.listOf(TypeCodecs.listOf(TypeCodecs.udtOf(ADDR))));
        final var registry = new DefaultCodecRegistry("ambiguous-native-groups");
        final List<List<UdtValue>> groups = List.of(List.of(), List.of(addr("Oak", 2)));
        final var encoded = List.of(List.of(List.of(addr("Elm", 99))));
        registry.register(mappedCodec(codec, GenericType.listOf(GenericType.listOf(UdtValue.class)), rows -> encoded, stored -> groups));
        try (CassandraExecutor executor = preparedExecutor(registry, codec.getCqlType(), null)) {
            final BoundStatement direct = executor.prepareStatement(SINGLE_POSITIONAL, List.of(groups));
            assertEquals(List.of(groups), codec.decode(direct.getBytesUnsafe(0), ProtocolVersion.DEFAULT));
            final BoundStatement bundled = executor.prepareStatement(SINGLE_POSITIONAL, Set.of(groups));
            assertEquals(encoded, codec.decode(bundled.getBytesUnsafe(0), ProtocolVersion.DEFAULT));
        }
    }

    private static <T> void assertConditionalNativeCodec(final TypeCodec<T> driverCodec, final T ordinary, final T claimed, final T converted) {
        final var registry = new DefaultCodecRegistry("conditional-native");
        final List<Object> writes = new ArrayList<>();
        registry.register(new MappingCodec<>(driverCodec, GenericType.of(Object.class)) {
            @Override
            public boolean accepts(final Object value) {
                return value == claimed;
            }

            @Override
            protected T outerToInner(final Object value) {
                assertSame(claimed, value);
                writes.add(value);
                return converted;
            }

            @Override
            protected Object innerToOuter(final T value) {
                return value;
            }
        });
        final DataType type = driverCodec.getCqlType();
        final DataType list = DataTypes.listOf(type);
        assertStoredValues(registry, list, List.of(ordinary, claimed), List.of(ordinary, converted));
        assertStoredValues(registry, list, List.of(claimed, ordinary), List.of(converted, ordinary));
        assertStoredValues(registry, list, List.of(ordinary), List.of(ordinary));
        assertStoredValues(registry, DataTypes.listOf(list), List.of(List.of(), List.of(claimed)), List.of(List.of(), List.of(converted)));
        assertEquals(6, writes.size()); // Three claimed values, bound once each at a marker and as a field.
        assertKeyCollision(registry, type, converted, claimed);

        final CodecRegistry facade = mock(CodecRegistry.class, AdditionalAnswers.delegatesTo(registry));
        assertStoredValues(facade, list, List.of(ordinary, claimed), List.of(ordinary, converted));
    }

    @Test
    public void broadCodecsOnlyEncodeTheSpecificNativeMembersTheyAccept() {
        assertConditionalNativeCodec(TypeCodecs.udtOf(ADDR), addr("Oak", 1), addr("Elm", 2), addr("Cedar", 3));
        final TupleType tuple = DataTypes.tupleOf(DataTypes.INT);
        assertConditionalNativeCodec(TypeCodecs.tupleOf(tuple), tuple.newValue(1), tuple.newValue(2), tuple.newValue(3));
        final TypeCodec<CqlVector<Float>> vectors = CodecRegistry.DEFAULT.codecFor(FLOAT_PAIR);
        assertConditionalNativeCodec(vectors, vector(1, 2), vector(3, 4), vector(5, 6));
        assertConditionalNativeCodec(TypeCodecs.custom(DataTypes.custom("test.binary")), ByteBuffer.wrap(new byte[] { 1 }), ByteBuffer.wrap(new byte[] { 2 }),
                ByteBuffer.wrap(new byte[] { 3 }));
        assertConditionalNativeCodec(TypeCodecs.mapOf(TypeCodecs.TEXT, TypeCodecs.INT), Map.of("native", 1), Map.of("convert", 2), Map.of("converted", 3));
    }

    @Test
    public void udtSetFieldsAcceptNativeValuesInAList() {
        final UserDefinedType udt = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("addresses"))
                .withField(CqlIdentifier.fromInternal("items"), DataTypes.setOf(ADDR, true))
                .build();
        final UdtValue first = addr("Main", 1);
        final UdtValue second = addr("Elm", 2);
        try (Fixture fixture = Fixture.single(udt)) {
            final UdtValue bound = (UdtValue) fixture.bind(SINGLE_POSITIONAL, Map.of("items", List.of(first, second, first)))[0];
            assertEquals(Set.of(first, second), bound.getObject(0));
        }
    }

    @Test
    public void aSingleUdtOrTupleArgumentIsTheOnlyElementOfAListOrSetColumn() {
        final UdtValue home = addr("Main", 1);
        final TupleType pair = DataTypes.tupleOf(DataTypes.INT, DataTypes.TEXT);
        final TupleValue tuple = pair.newValue(1, "x");

        for (final String cql : List.of(SINGLE_POSITIONAL, SINGLE_NAMED)) {
            assertSingleBind(DataTypes.listOf(ADDR), cql, home, List.of(home));
            assertSingleBind(DataTypes.setOf(ADDR), cql, home, Set.of(home));
            assertSingleBind(DataTypes.listOf(pair), cql, tuple, List.of(tuple));
            assertSingleBind(DataTypes.setOf(pair), cql, tuple, Set.of(tuple));
            // For a column of its own type the argument is the column value.
            assertSingleBind(ADDR, cql, home, home);
            assertSingleBind(pair, cql, tuple, tuple);
        }
    }

    private static void assertSingleBind(final DataType type, final String cql, final Object argument, final Object expected) {
        try (Fixture fixture = Fixture.single(type)) {
            assertEquals(expected, fixture.bind(cql, argument)[0], () -> type + " " + cql);
        }
    }

    @Test
    public void duplicateVectorKeysInAUdtNameTheParameterAndField() {
        final DataType vector = DataTypes.vectorOf(DataTypes.INT, 1);
        final UserDefinedType udt = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("labels"))
                .withField(CqlIdentifier.fromInternal("vectors"), DataTypes.mapOf(vector, DataTypes.TEXT, true))
                .build();
        final Map<Object, String> keys = new LinkedHashMap<>();
        keys.put(List.of(1), "a");
        keys.put(new int[] { 1 }, "b");
        try (Fixture fixture = Fixture.single(udt)) {
            final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                    () -> fixture.bind(SINGLE_POSITIONAL, Map.of("vectors", keys)));
            assertTrue(failure.getMessage().contains("parameter 'c'") && failure.getMessage().contains("vectors"), failure.getMessage());
            assertTrue(fixture.binds.isEmpty());
        }
    }

    @Test
    public void singleVectorMarkerPrefersARegisteredCodecForAnArrayOrBundledScalar() {
        final DataType type = DataTypes.vectorOf(DataTypes.FLOAT, 2);
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("custom-vector");
        final CqlVector<Float> vector = CqlVector.newInstance(List.of(1f, 2f));
        final TypeCodec<CqlVector<Float>> driver = CodecRegistry.DEFAULT.codecFor(type);
        registry.register(
                mappedCodec(driver, Float[].class, value -> CqlVector.newInstance(Arrays.asList(value)), value -> new Float[] { value.get(0), value.get(1) }));
        registry.register(mappedCodec(driver, String.class, value -> vector, CqlVector::toString));

        try (Fixture fixture = new Fixture(registry, true, new String[] { "c" }, type)) {
            final Float[] array = { 1f, 2f };
            assertSame(array, fixture.bind(SINGLE_POSITIONAL, (Object) array)[0]);
            assertEquals("unit", fixture.bind(SINGLE_POSITIONAL, List.of("unit"))[0]);
        }
    }

    @Test
    public void aSingleVectorMarkerAcceptsFlatValuesAndNestedParameterBundles() {
        for (final int dimension : List.of(1, 3)) {
            final List<Float> values = List.of(1f, 2f, 3f).subList(0, dimension);
            final CqlVector<Float> expected = CqlVector.newInstance(values);
            try (Fixture fixture = Fixture.single(DataTypes.vectorOf(DataTypes.FLOAT, dimension))) {
                assertEquals(expected, fixture.bind(SINGLE_POSITIONAL, List.of(values))[0]);
                assertEquals(expected, fixture.bind(SINGLE_POSITIONAL, (Object) new Object[] { values })[0]);
                assertSame(expected, fixture.bind(SINGLE_POSITIONAL, List.of(expected))[0]);
                assertEquals(expected, fixture.bind(SINGLE_NAMED, Map.of("c", values))[0]);
                assertEquals(expected, fixture.bind(SINGLE_POSITIONAL, Optional.of(values))[0]);

                assertEquals(expected, fixture.bind(SINGLE_POSITIONAL, values)[0]);
                assertEquals(expected, fixture.bind(SINGLE_NAMED, new LinkedHashSet<>(values))[0]);
                assertEquals(expected, fixture.bind(SINGLE_POSITIONAL, (Object) values.toArray(Float[]::new))[0]);
            }
        }
    }

    @Test
    public void aSingleVectorMarkerStillUsesARegisteredElementCodec() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("single-vector");
        registry.register(ExtraTypeCodecs.floatVectorToArray(2));
        final float[] array = { 1.5f, 2.5f };
        try (Fixture fixture = new Fixture(registry, true, new String[] { "c" }, DataTypes.vectorOf(DataTypes.FLOAT, 2))) {
            assertSame(array, fixture.bind(SINGLE_POSITIONAL, List.of(array))[0]);
            assertSame(array, fixture.bind(SINGLE_POSITIONAL, (Object) new Object[] { array })[0]);
        }
    }

    @Test
    public void udtCollectionFieldsConvertMapsFollowingDriverValues() {
        try (Fixture fixture = Fixture.of(HOLDER)) {
            final UdtValue first = INNER.newValue().setInt(0, 1);
            final UdtValue second = INNER.newValue().setInt(0, 2);
            final Object bound = fixture.bind(POSITIONAL, Map.of("lst", List.of(first, Map.of("a", 2))), 1)[0];
            assertEquals(List.of(first, second), ((UdtValue) bound).getObject(0));
        }
    }

    @Test
    public void nestedVectorBindsCleanlyAndNonCollectionStringOrBytesToVectorDoNotBase64Decode() {
        final DataType nestedVector = DataTypes.vectorOf(FLOAT_PAIR, 2);
        final CqlVector<Float> v1 = vector(1f, 2f);
        final CqlVector<Float> v2 = vector(3f, 4f);
        final CqlVector<CqlVector<Float>> expected = CqlVector.newInstance(List.of(v1, v2));

        try (Fixture fixture = Fixture.of(nestedVector)) {
            assertEquals(expected, fixture.bind(POSITIONAL, List.of(List.of(1f, 2f), List.of(3f, 4f)), 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, List.of(v1, v2), 1)[0]);
        }

        try (Fixture fixture = Fixture.of(FLOAT_PAIR)) {
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, "not-base64!!!", 1));
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, "AAAA", 1));
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, new byte[] { 1, 2, 3, 4 }, 1));
        }
    }

    @Test
    public void crossKindContainerGuardRejectsMapForListOrSetOfMaps() {
        final DataType listOfMap = DataTypes.listOf(DataTypes.mapOf(DataTypes.TEXT, DataTypes.INT, true));
        final DataType setOfMap = DataTypes.setOf(DataTypes.mapOf(DataTypes.TEXT, DataTypes.INT, true));
        final Map<String, Integer> mapValue = Map.of("k", 1);

        try (Fixture fixture = Fixture.of(listOfMap)) {
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, mapValue, 1));
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, Optional.of(mapValue), 1));
        }
        try (Fixture fixture = Fixture.of(setOfMap)) {
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, mapValue, 1));
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, Optional.of(mapValue), 1));
        }
    }

    @Test
    public void nonFirstInvalidUdtOrVectorMembersThrowCodecNotFoundExceptionInsteadOfClassCastException() {
        final Map<String, Object> badMap = Map.of("unknown_field", 1);

        try (CassandraExecutor executor = preparedExecutor(CodecRegistry.DEFAULT, DataTypes.mapOf(DataTypes.TEXT, ADDR, true), DataTypes.INT)) {
            final Map<String, Object> mixed = new LinkedHashMap<>();
            mixed.put("first", addr("Oak", 1));
            mixed.put("second", badMap);
            assertThrows(CodecNotFoundException.class, () -> executor.prepareStatement(POSITIONAL, mixed, 1));
        }

        try (CassandraExecutor executor = preparedExecutor(CodecRegistry.DEFAULT, DataTypes.listOf(ADDR, true), DataTypes.INT)) {
            assertThrows(CodecNotFoundException.class, () -> executor.prepareStatement(POSITIONAL, List.of(addr("Oak", 1), badMap), 1));
        }

        try (CassandraExecutor executor = preparedExecutor(CodecRegistry.DEFAULT, DataTypes.listOf(FLOAT_PAIR, true), DataTypes.INT)) {
            assertThrows(CodecNotFoundException.class, () -> executor.prepareStatement(POSITIONAL, List.of(vector(1f, 2f), List.of("bad")), 1));
        }

        final UserDefinedType vectorHolder = attachedHolder(CodecRegistry.DEFAULT, DataTypes.listOf(FLOAT_PAIR, true));
        final var codec = CassandraExecutor.UDTCodec.create(vectorHolder, Map.class);
        final CodecNotFoundException fieldError = assertThrows(CodecNotFoundException.class,
                () -> codec.serialize(Map.of("items", List.of(List.of(1f, 2f), List.of("bad")))));
        assertEquals(FLOAT_PAIR, fieldError.getCqlType());

        try (CassandraExecutor executor = preparedExecutor(CodecRegistry.DEFAULT, vectorHolder, DataTypes.INT)) {
            final CodecNotFoundException columnFieldError = assertThrows(CodecNotFoundException.class,
                    () -> executor.prepareStatement(POSITIONAL, Map.of("items", List.of(List.of(1f, 2f), List.of("bad"))), 1));
            assertTrue(columnFieldError.getMessage().contains("items"), columnFieldError.getMessage());
        }
    }

    @Test
    public void unrelatedStringCodecOrOpaqueRegistryDoesNotChangeCopyOfSetOrListForScalarUdtField() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("unrelated-string-codec");
        CassandraExecutor.registerTypeCodec(registry, DummyPayload.class);
        final CodecRegistry opaque = mock(CodecRegistry.class, AdditionalAnswers.delegatesTo(registry));

        for (final CodecRegistry active : List.of(registry, opaque)) {
            final UserDefinedType listTextUdt = attachedHolder(active, DataTypes.listOf(DataTypes.TEXT));
            final var listCodec = CassandraExecutor.UDTCodec.create(listTextUdt, Map.class);
            assertEquals(List.of("x"), listCodec.serialize(Map.of("items", Set.of("x"))).getObject(0));
            assertEquals(List.of(), listCodec.serialize(Map.of("items", Set.of())).getObject(0));
            assertThrows(CodecNotFoundException.class, () -> listCodec.serialize(Map.of("items", Map.of())));

            final UserDefinedType setIntUdt = attachedHolder(active, DataTypes.setOf(DataTypes.INT));
            final var setCodec = CassandraExecutor.UDTCodec.create(setIntUdt, Map.class);
            assertEquals(Set.of(1), setCodec.serialize(Map.of("items", List.of(1, 1))).getObject(0));
            assertEquals(Set.of(), setCodec.serialize(Map.of("items", List.of())).getObject(0));

            final UserDefinedType nestedMapUdt = attachedHolder(active, DataTypes.mapOf(DataTypes.INT, DataTypes.listOf(DataTypes.TEXT, true)));
            final var nestedCodec = CassandraExecutor.UDTCodec.create(nestedMapUdt, Map.class);
            final UdtValue encoded = nestedCodec.serialize(Map.of("items", Map.of(1, Set.of("a"))));
            assertEquals(Map.of(1, List.of("a")), encoded.getObject(0));
        }
    }

    @Test
    public void singleCollectionMarkerUnpacksSingletonBundleHoldingWrapperOrNonByteArray() {
        try (CassandraExecutor executor = preparedExecutor(CodecRegistry.DEFAULT, DataTypes.listOf(DataTypes.INT), null)) {
            final var listCodec = TypeCodecs.listOf(TypeCodecs.INT);

            final BoundStatement wrapped = executor.prepareStatement(SINGLE_POSITIONAL, List.of(Optional.of(List.of(1, 2))));
            assertEquals(List.of(1, 2), listCodec.decode(wrapped.getBytesUnsafe(0), ProtocolVersion.DEFAULT));

            final BoundStatement emptyWrapped = executor.prepareStatement(SINGLE_POSITIONAL, List.of(Optional.empty()));
            assertNull(emptyWrapped.getBytesUnsafe(0));

            final BoundStatement intArray = executor.prepareStatement(SINGLE_POSITIONAL, List.of(new int[] { 3, 4 }));
            assertEquals(List.of(3, 4), listCodec.decode(intArray.getBytesUnsafe(0), ProtocolVersion.DEFAULT));
        }

        try (CassandraExecutor executor = preparedExecutor(CodecRegistry.DEFAULT, DataTypes.listOf(FLOAT_PAIR), null)) {
            final BoundStatement bound = executor.prepareStatement(SINGLE_POSITIONAL, Set.of(new float[] { 1f, 2f }));
            assertEquals(List.of(vector(1f, 2f)),
                    CodecRegistry.DEFAULT.codecFor(DataTypes.listOf(FLOAT_PAIR)).decode(bound.getBytesUnsafe(0), ProtocolVersion.DEFAULT));
        }
    }

    @Test
    public void nestedDateParametersAreCheckedBeforeDriverCanTruncateThem() {
        final DataType nested = DataTypes.listOf(DataTypes.mapOf(DataTypes.TEXT, DataTypes.setOf(DataTypes.listOf(DataTypes.DATE))));
        final ColumnDefinitions nestedVars = variableDefinitions(new String[] { "c" }, nested);
        final PreparedStatement prepared = mock(PreparedStatement.class);
        when(prepared.getVariableDefinitions()).thenReturn(nestedVars);
        final List<Object[]> binds = new ArrayList<>();
        when(prepared.bind(any(Object[].class))).thenAnswer(inv -> {
            binds.add(((Object[]) inv.getRawArguments()[0]).clone());
            return mock(BoundStatement.class);
        });
        try (CassandraExecutor executor = new CassandraExecutor(sessionFor(CodecRegistry.DEFAULT, prepared))) {
            final var outside = LocalDate.ofEpochDay((long) Integer.MAX_VALUE + 1);
            final var error = assertThrows(IllegalArgumentException.class, () -> executor.bind(prepared, List.of(Map.of("a", Set.of(List.of(outside))))));
            assertTrue(error.getMessage().contains(outside.toString()), error::getMessage);
            assertTrue(binds.isEmpty());

            final var inside = List.of(Map.of("b", Set.of(List.of(LocalDate.ofEpochDay(Integer.MAX_VALUE)))));
            executor.bind(prepared, inside);
            assertSame(inside, binds.getFirst()[0]);
        }
    }

    @Test
    public void bindKeepsOriginalCastFailureWhenMetadataIsMissingOrDoesNotExplainIt() {
        final PreparedStatement prepared = mock(PreparedStatement.class);
        final ColumnDefinitions vars = variableDefinitions(new String[] { "c" }, DataTypes.TEXT);
        when(prepared.getVariableDefinitions()).thenReturn(vars);
        final ClassCastException failure = new ClassCastException("driver");
        doThrow(failure).when(prepared).bind(any(Object[].class));
        try (CassandraExecutor executor = new CassandraExecutor(sessionFor(CodecRegistry.DEFAULT, prepared))) {
            assertSame(failure, assertThrows(ClassCastException.class, () -> executor.bind(prepared, "valid")));
            assertSame(failure, assertThrows(ClassCastException.class, () -> executor.bind(prepared, new Object())));
            assertSame(failure, assertThrows(ClassCastException.class, () -> executor.bind(prepared, (Object) null)));
            when(vars.get(0)).thenReturn(null);
            assertSame(failure, assertThrows(ClassCastException.class, () -> executor.bind(prepared, List.of(1))));
            when(prepared.getVariableDefinitions()).thenReturn(null);
            assertSame(failure, assertThrows(ClassCastException.class, () -> executor.bind(prepared, LocalDate.EPOCH)));
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void bindDistinguishesCodecFailureFromIncompatibleContainer() {
        final CodecRegistry registry = mock(CodecRegistry.class);
        final TypeCodec<Object> codec = mock(TypeCodec.class);
        final DataType type = DataTypes.listOf(DataTypes.INT);
        final Object value = List.of("wrong");
        final ColumnDefinitions typeVars = variableDefinitions(new String[] { "c" }, type);
        final PreparedStatement prepared = mock(PreparedStatement.class);
        when(prepared.getVariableDefinitions()).thenReturn(typeVars);
        final ClassCastException failure = new ClassCastException("driver");
        doThrow(failure).when(prepared).bind(any(Object[].class));
        when(registry.codecFor(type, value)).thenReturn(codec);
        when(codec.encode(value, ProtocolVersion.DEFAULT)).thenThrow(new IllegalStateException("encode")).thenThrow(new ClassCastException());
        when(codec.accepts(value)).thenThrow(new IllegalArgumentException("element"));

        try (CassandraExecutor executor = new CassandraExecutor(sessionFor(registry, prepared))) {
            assertSame(failure, assertThrows(ClassCastException.class, () -> executor.bind(prepared, value)));
            final var error = assertThrows(CodecNotFoundException.class, () -> executor.bind(prepared, value));
            assertSame(failure, error.getCause());
            assertEquals(type, error.getCqlType());
        }
    }

    public static final class DummyPayload {
        public String label;
    }
}
