/*
 * Copyright (C) 2026 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 */

package com.landawn.abacus.da.cassandra.v3;

import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.POSITIONAL;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;

import org.junit.jupiter.api.Test;

import com.datastax.driver.core.CodecRegistry;
import com.datastax.driver.core.DataType;
import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.TypeCodec;
import com.datastax.driver.core.exceptions.CodecNotFoundException;
import com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.Fixture;
import com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.MappedCodec;

/** Which values of a column are bound as they are, by a codec that accepts them, and which are converted first. */
class CassandraScalarCodecSelectionTest {

    private static TypeCodec<Integer> integerAsBigint() {
        return new MappedCodec<>(Integer.class, TypeCodec.bigint(), Integer::longValue, Long::intValue);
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
}
