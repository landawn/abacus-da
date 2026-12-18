/*
 * Copyright (C) 2026 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 */

package com.landawn.abacus.da.cassandra.v3;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.lang.reflect.Constructor;
import java.nio.ByteBuffer;

import org.junit.jupiter.api.Test;

import com.datastax.driver.core.DataType;
import com.datastax.driver.core.Token;

/**
 * Regression tests of the 2026-12-16b deep review of the driver 3 {@link CassandraExecutor}.
 */
@SuppressWarnings("deprecation") // Exercises the legacy driver 3 API.
public class CassandraExecutorDeepReview1216bTest {

    private static Token murmur3Token(final long value) throws ReflectiveOperationException {
        final Constructor<?> constructor = Class.forName("com.datastax.driver.core.Token$M3PToken").getDeclaredConstructor(long.class);
        constructor.setAccessible(true);
        return (Token) constructor.newInstance(value);
    }

    @Test
    public void singleTokenParameterIsOnePositionalValue() throws Exception {
        final Token token = murmur3Token(42L);

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.bigint(), "partition key token");
            fixture.executor.prepareStatement("SELECT * FROM t WHERE token(id) > ?", token);

            assertEquals(1, fixture.values.size());
            assertSame(token, fixture.values.get(0)[0]);
        }
    }

    @Test
    public void byteOrderedTokenIsBoundAsIs() throws Exception {
        final Constructor<?> constructor = Class.forName("com.datastax.driver.core.Token$OPPToken").getDeclaredConstructor(ByteBuffer.class);
        constructor.setAccessible(true);
        final Token token = (Token) constructor.newInstance(ByteBuffer.wrap(new byte[] { 0x0a, 0x0b, 0x0c, 0x0d }));

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.blob(), "partition key token");
            fixture.executor.prepareStatement("SELECT * FROM t WHERE token(id) > ?", token);

            assertEquals(1, fixture.values.size());
            assertSame(token, fixture.values.get(0)[0]);
        }
    }

    @Test
    public void tokenBesideAnotherParameterIsBoundAsIs() throws Exception {
        final Token token = murmur3Token(-7L);

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.bigint(), "partition key token", "partition key token");
            fixture.executor.prepareStatement("SELECT * FROM t WHERE token(id) > ? AND token(id) <= ?", token, murmur3Token(9L));

            assertEquals(1, fixture.values.size());
            assertSame(token, fixture.values.get(0)[0]);
        }
    }
}
