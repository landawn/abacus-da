/*
 * Copyright (C) 2026 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 */

package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.POSITIONAL;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.SINGLE_POSITIONAL;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.mappedCodec;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.data.CqlVector;
import com.datastax.oss.driver.api.core.type.DataType;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.UserDefinedType;
import com.datastax.oss.driver.api.core.type.codec.CodecNotFoundException;
import com.datastax.oss.driver.api.core.type.codec.MappingCodec;
import com.datastax.oss.driver.api.core.type.codec.TypeCodec;
import com.datastax.oss.driver.api.core.type.codec.TypeCodecs;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.api.core.type.reflect.GenericType;
import com.datastax.oss.driver.internal.core.type.UserDefinedTypeBuilder;
import com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry;
import com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.Fixture;
import com.landawn.abacus.da.cassandra.CassandraExecutor.UDTCodec;

/** Which values of a column are bound as they are, by a codec that accepts them, and which are converted first. */
class CassandraScalarCodecSelectionTest {

    private static Fixture bigintFixture(final CodecRegistry registry) {
        return new Fixture(registry, true, new String[] { "c", "id" }, DataTypes.BIGINT, DataTypes.INT);
    }

    private static TypeCodec<Integer> integerAsBigint() {
        return mappedCodec(TypeCodecs.BIGINT, Integer.class, Integer::longValue, Long::intValue);
    }

    @Test
    void aScalarCodecRegisteredAfterAConversionIsUsed() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("late-scalar");

        try (Fixture fixture = bigintFixture(registry)) {
            assertEquals(5L, fixture.bind(POSITIONAL, 5, 1)[0]);
            registry.register(integerAsBigint());
            assertEquals(5, fixture.bind(POSITIONAL, 5, 1)[0]);
            assertEquals(5L, fixture.bind(POSITIONAL, (short) 5, 1)[0]);
        }
    }

    @Test
    void aScalarCodecIsAskedForEveryValue() {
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
    void aRegistryThatCreatesItsOwnScalarCodecsIsAsked() {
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

    // The driver's lookup fails with a bare ClassCastException for a CqlVector and any type but a vector.
    @Test
    void aVectorForATextColumnIsBoundAsItsText() {
        final CqlVector<Float> vector = CqlVector.newInstance(1f, 2f);

        try (Fixture fixture = Fixture.of(DataTypes.TEXT)) {
            assertEquals("[1.0, 2.0]", fixture.bind(POSITIONAL, vector, 1)[0]);
        }
        try (Fixture fixture = Fixture.single(DataTypes.TEXT)) {
            assertEquals("[1.0, 2.0]", fixture.bind(SINGLE_POSITIONAL, vector)[0]);
        }
    }

    @Test
    void aVectorNoCodecSupportsFailsWithCodecNotFound() {
        final CqlVector<Float> vector = CqlVector.newInstance(1f, 2f);

        for (final DataType type : List.of(DataTypes.INT, DataTypes.BLOB, DataTypes.listOf(DataTypes.FLOAT), DataTypes.mapOf(DataTypes.TEXT, DataTypes.INT),
                CassandraBindingTestSupport.ADDR, DataTypes.tupleOf(DataTypes.FLOAT, DataTypes.FLOAT))) {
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
}
