/*
 * Copyright (C) 2026 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 */

package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.definitions;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.sessionFor;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.variableDefinitions;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.type.DataType;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.internal.core.cql.DefaultPreparedStatement;
import com.datastax.oss.driver.internal.core.metadata.token.Murmur3Token;
import com.datastax.oss.driver.internal.core.metadata.token.RandomToken;

/**
 * Regression tests for the 2026-12-16b deep review of the driver 4 {@link CassandraExecutor}.
 */
public class CassandraExecutorDeepReview1216bTest {

    // A real driver statement (no session round trip), so the bound bytes can be inspected.
    private static CassandraExecutor executor(final String query, final String[] names, final DataType... types) {
        final ColumnDefinitions variables = variableDefinitions(names, types);
        final PreparedStatement prepared = new DefaultPreparedStatement(ByteBuffer.wrap(new byte[] { 1 }), query, variables, List.of(), null, definitions(),
                null, Map.of(), null, null, null, null, null, Map.of(), null, null, null, 0, null, null, false, CodecRegistry.DEFAULT, ProtocolVersion.DEFAULT);
        return new CassandraExecutor(sessionFor(CodecRegistry.DEFAULT, prepared));
    }

    /**
     * A driver {@code Token} is the value of a {@code token(...)} marker, which the driver encodes itself. As the only parameter
     * of a one-marker query it was taken for a bean (a driver token has a getter and a constructor taking it) and its
     * properties were looked up as the named parameters, so the bind failed with "missing parameter", while the same token
     * bound beside another parameter worked.
     */
    @Test
    public void aSingleTokenParameterIsBoundAsTheTokenMarkersValue() {
        final String positional = "SELECT * FROM t WHERE token(k) > ?";

        try (CassandraExecutor executor = executor(positional, new String[] { "partition key token" }, DataTypes.BIGINT)) {
            final BoundStatement bound = executor.prepareStatement(positional, new Murmur3Token(42L));
            assertEquals(42L, bound.getLong(0));
        }

        final String named = "SELECT * FROM t WHERE token(k) > :t";

        try (CassandraExecutor executor = executor(named, new String[] { "t" }, DataTypes.BIGINT)) {
            final BoundStatement bound = executor.prepareStatement(named, new Murmur3Token(-7L));
            assertEquals(-7L, bound.getLong(0));
        }

        try (CassandraExecutor executor = executor(positional, new String[] { "partition key token" }, DataTypes.VARINT)) {
            final BoundStatement bound = executor.prepareStatement(positional, new RandomToken(java.math.BigInteger.TEN));
            assertEquals(java.math.BigInteger.TEN, bound.getBigInteger(0));
        }
    }

    /** A lone token for a two-marker query is one value too few, not a bean holding the two named values. */
    @Test
    public void aSingleTokenForTwoMarkersIsACountMismatch() {
        final String query = "SELECT * FROM t WHERE token(k) > ? AND token(k) < ?";

        try (CassandraExecutor executor = executor(query, new String[] { "partition key token", "partition key token" }, DataTypes.BIGINT, DataTypes.BIGINT)) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> executor.prepareStatement(query, new Murmur3Token(1L)));
            assertTrue(e.getMessage().contains("Not enough parameters"), e.getMessage());
        }
    }
}
