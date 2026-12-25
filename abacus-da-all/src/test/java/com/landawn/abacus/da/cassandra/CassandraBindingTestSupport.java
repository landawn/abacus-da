/*
 * Copyright (C) 2026 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 */

package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.context.DriverContext;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.data.UdtValue;
import com.datastax.oss.driver.api.core.metadata.token.Token;
import com.datastax.oss.driver.api.core.type.DataType;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.UserDefinedType;
import com.datastax.oss.driver.api.core.type.codec.MappingCodec;
import com.datastax.oss.driver.api.core.type.codec.TypeCodec;
import com.datastax.oss.driver.api.core.type.codec.TypeCodecs;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.api.core.type.reflect.GenericType;
import com.datastax.oss.driver.internal.core.type.UserDefinedTypeBuilder;
import com.landawn.abacus.annotation.Id;

/**
 * Shared offline schema, codecs and driver 4 statement fixtures for the executor regression tests.
 * Each fixture owns its mock session and its binding history.
 */
final class CassandraBindingTestSupport {
    static final String POSITIONAL = "UPDATE t SET c = ? WHERE id = ?";
    static final String NAMED = "UPDATE t SET c = :c WHERE id = :id";
    static final String SINGLE_POSITIONAL = "UPDATE t SET c = ? WHERE id = 1";
    static final String SINGLE_NAMED = "UPDATE t SET c = :c WHERE id = 1";

    static final UserDefinedType ADDR = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("addr"))
            .withField(CqlIdentifier.fromInternal("street"), DataTypes.TEXT)
            .withField(CqlIdentifier.fromInternal("zip"), DataTypes.INT)
            .build();

    static final UserDefinedType INNER = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("inner"))
            .withField(CqlIdentifier.fromInternal("a"), DataTypes.INT)
            .build();

    static final UserDefinedType HOLDER = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("holder"))
            .withField(CqlIdentifier.fromInternal("lst"), DataTypes.listOf(INNER, true))
            .withField(CqlIdentifier.fromInternal("n"), DataTypes.INT)
            .build();

    private CassandraBindingTestSupport() {
    }

    static UdtValue addr(final String street, final int zip) {
        return ADDR.newValue().setString(0, street).setInt(1, zip);
    }

    static Map<String, Object> fieldMap(final String street, final Integer zip) {
        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("street", street);
        map.put("zip", zip);
        return map;
    }

    /** Returns text columns for mock result rows. */
    static ColumnDefinitions definitions(final String... names) {
        return variableDefinitions(names);
    }

    /** Uses the supplied bind types when constructing prepared-statement metadata. */
    static ColumnDefinitions variableDefinitions(final String[] names, final DataType... types) {
        final ColumnDefinitions definitions = mock(ColumnDefinitions.class);
        when(definitions.size()).thenReturn(names.length);

        for (int i = 0; i < names.length; i++) {
            final ColumnDefinition column = mock(ColumnDefinition.class);
            when(definitions.get(i)).thenReturn(column);
            when(column.getName()).thenReturn(CqlIdentifier.fromInternal(names[i]));
            when(column.getType()).thenReturn(types.length == 0 ? DataTypes.TEXT : types[i]);
        }

        return definitions;
    }

    /**
     * Supplies prepared statements and a codec registry offline. The statement may capture arguments
     * or be a real driver statement whose bytes the test inspects.
     */
    static CqlSession sessionFor(final CodecRegistry registry, final PreparedStatement prepared) {
        final CqlSession session = mock(CqlSession.class);
        final DriverContext context = mock(DriverContext.class);
        when(session.getContext()).thenReturn(context);
        when(context.getCodecRegistry()).thenReturn(registry);
        when(context.getProtocolVersion()).thenReturn(ProtocolVersion.DEFAULT);
        when(session.prepare(anyString())).thenReturn(prepared);
        return session;
    }

    static <I, O> MappingCodec<I, O> mappedCodec(final TypeCodec<I> codec, final Class<O> outer, final Function<O, I> encode, final Function<I, O> decode) {
        return mappedCodec(codec, GenericType.of(outer), encode, decode);
    }

    static <I, O> MappingCodec<I, O> mappedCodec(final TypeCodec<I> codec, final GenericType<O> outer, final Function<O, I> encode,
            final Function<I, O> decode) {
        return new MappingCodec<>(codec, outer) {
            @Override
            protected O innerToOuter(final I value) {
                return decode.apply(value);
            }

            @Override
            protected I outerToInner(final O value) {
                return encode.apply(value);
            }
        };
    }

    /** A map codec whose street prefix distinguishes it from ordinary field-map conversion. */
    @SuppressWarnings("rawtypes")
    static class AddrMapCodec extends MappingCodec<UdtValue, Map> {
        AddrMapCodec(final UserDefinedType udt) {
            super(TypeCodecs.udtOf(udt), GenericType.of(Map.class));
        }

        @Override
        protected Map innerToOuter(final UdtValue value) {
            return value == null ? null : new LinkedHashMap<>(Map.of("street", value.getString(0)));
        }

        @Override
        protected UdtValue outerToInner(final Map value) {
            return value == null ? null : ((UserDefinedType) getCqlType()).newValue().setString(0, "codec:" + value.get("street"));
        }
    }

    /**
     * Captures the Java values handed to a driver 4 prepared statement. When lookup is enabled,
     * each value must also encode successfully with the codec the driver selects for that value.
     */
    static final class Fixture implements AutoCloseable {
        final List<Object[]> binds = new ArrayList<>();
        final CassandraExecutor executor;

        Fixture(final CodecRegistry registry, final boolean driverLookup, final String[] names, final DataType... types) {
            final PreparedStatement prepared = mock(PreparedStatement.class);
            final ColumnDefinitions variables = variableDefinitions(names, types);
            when(prepared.getVariableDefinitions()).thenReturn(variables);
            when(prepared.bind(any(Object[].class))).thenAnswer(inv -> {
                final Object[] values = ((Object[]) inv.getRawArguments()[0]).clone();

                if (driverLookup) {
                    for (int i = 0; i < values.length; i++) {
                        // The driver encodes a token without a codec lookup.
                        if (values[i] != null && !(values[i] instanceof Token)) {
                            registry.codecFor(types[i], values[i]).encode(values[i], ProtocolVersion.DEFAULT);
                        }
                    }
                }

                binds.add(values);
                return mock(BoundStatement.class);
            });
            final CqlSession session = sessionFor(registry, prepared);
            when(session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));
            executor = new CassandraExecutor(session);
        }

        static Fixture of(final DataType type) {
            return new Fixture(CodecRegistry.DEFAULT, true, new String[] { "c", "id" }, type, DataTypes.INT);
        }

        static Fixture single(final DataType type) {
            return new Fixture(CodecRegistry.DEFAULT, true, new String[] { "c" }, type);
        }

        Object[] bind(final String query, final Object... parameters) {
            binds.clear();
            executor.prepareStatement(query, parameters);
            assertEquals(1, binds.size());
            return binds.get(0);
        }

        @Override
        public void close() {
            executor.close();
        }
    }

    public static final class BatchItem {
        @Id
        private long id;
        private long value;

        public BatchItem() {
        }

        BatchItem(final long id, final long value) {
            this.id = id;
            this.value = value;
        }

        public long getId() {
            return id;
        }

        public void setId(final long id) {
            this.id = id;
        }

        public long getValue() {
            return value;
        }

        public void setValue(final long value) {
            this.value = value;
        }
    }
}
