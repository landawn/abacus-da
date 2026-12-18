package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.definitions;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.sessionFor;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.variableDefinitions;

import java.lang.reflect.Method;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.metadata.token.Token;
import com.datastax.oss.driver.api.core.type.DataType;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.internal.core.cql.DefaultPreparedStatement;
import com.datastax.oss.driver.internal.core.metadata.token.ByteOrderedToken;
import com.datastax.oss.driver.internal.core.metadata.token.Murmur3Token;
import com.datastax.oss.driver.internal.core.metadata.token.RandomToken;

/** Verifier V3 probes (2026-12-16b): driver 4 token binding and decodeValue with primitive targets. */
public class CassandraExecutorVerify1216bTest {

    private static CassandraExecutor executor(final String query, final String[] names, final DataType... types) {
        final ColumnDefinitions variables = variableDefinitions(names, types);
        final PreparedStatement prepared = new DefaultPreparedStatement(ByteBuffer.wrap(new byte[] { 1 }), query, variables, List.of(), null, definitions(),
                null, Map.of(), null, null, null, null, null, Map.of(), null, null, null, 0, null, null, false, CodecRegistry.DEFAULT, ProtocolVersion.DEFAULT);
        return new CassandraExecutor(sessionFor(CodecRegistry.DEFAULT, prepared));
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

    private static String probe(final String label, final String query, final String[] names, final DataType[] types, final Supplier<Object[]> params) {
        try (CassandraExecutor executor = executor(query, names, types)) {
            final BoundStatement bound = executor.prepareStatement(query, params.get());
            final StringBuilder sb = new StringBuilder();
            for (int i = 0; i < names.length; i++) {
                sb.append(hex(bound.getBytesUnsafe(i))).append(' ');
            }
            return sb.toString().trim();
        } catch (final Throwable e) {
            return "THROWS " + e.getClass().getName() + ": " + e.getMessage();
        }
    }

    @Test
    public void tokensBindTheDriversOwnEncodingInEveryParameterShape() {
        final String one = "SELECT * FROM t WHERE token(k) > ?";
        final String named = "SELECT * FROM t WHERE token(k) > :t";
        final String two = "SELECT * FROM t WHERE token(k) > ? AND token(k) <= ?";
        final String[] n1 = { "partition key token" };
        final String[] n2 = { "partition key token", "partition key token" };
        final Murmur3Token m = new Murmur3Token(42L);
        final RandomToken r = new RandomToken(BigInteger.valueOf(123456789L));
        final ByteOrderedToken b = new ByteOrderedToken(ByteBuffer.wrap(new byte[] { 0x0a, 0x0b, 0x0c }));

        for (final Object[] c : new Object[][] { { "m3", m, DataTypes.BIGINT, "000000000000002a" }, { "rp", r, DataTypes.VARINT, "075bcd15" },
                { "bo", b, DataTypes.BLOB, "0a0b0c" } }) {
            final String k = (String) c[0];
            final String x = (String) c[3];
            final Token tok = (Token) c[1];
            final DataType dt = (DataType) c[2];
            assertEquals(x, probe(k + " single", one, n1, new DataType[] { dt }, () -> new Object[] { tok }), k + " single");
            assertEquals(x, probe(k + " single named", named, new String[] { "t" }, new DataType[] { dt }, () -> new Object[] { tok }), k + " single named");
            assertEquals(x + " " + x, probe(k + " two", two, n2, new DataType[] { dt, dt }, () -> new Object[] { tok, tok }), k + " two");
            assertEquals(x, probe(k + " list", one, n1, new DataType[] { dt }, () -> new Object[] { List.of(tok) }), k + " list");
            assertEquals(x, probe(k + " array", one, n1, new DataType[] { dt }, () -> new Object[] { new Object[] { tok } }), k + " array");
            assertEquals(x, probe(k + " map", named, new String[] { "t" }, new DataType[] { dt }, () -> new Object[] { Map.of("t", tok) }), k + " map");
            final TokenHolder h = new TokenHolder();
            h.setT(tok);
            assertEquals(x, probe(k + " bean", named, new String[] { "t" }, new DataType[] { dt }, () -> new Object[] { h }), k + " bean");
        }
    }

    @Test
    public void jsonContainerTextIntoAPrimitiveIsAConversionErrorNotClassCast() throws Exception {
        Method decode = null;
        for (final Method mm : CassandraExecutor.class.getDeclaredMethods()) {
            if (mm.getName().equals("decodeValue") && mm.getParameterCount() == 2) {
                decode = mm;
            }
        }
        decode.setAccessible(true);
        for (final Object[] c : new Object[][] { { "[1]", int.class }, { "[1]", long.class }, { "[1.5]", double.class }, { "[true]", boolean.class },
                { "{\"a\":1}", int.class }, { "[1]", Integer.class }, { "[\"a\"]", char.class }, { "[1]", byte.class }, { "[1]", String.class },
                { "[1,2]", int[].class } }) {
            try {
                final Object v = decode.invoke(null, c[0], c[1]);
                assertTrue(c[1] == String.class || c[1] == int[].class, c[0] + " -> " + c[1] + " = " + v);
            } catch (final java.lang.reflect.InvocationTargetException e) {
                // A JSON container text read into a primitive is a conversion failure, never the ClassCastException of Class.cast
                // (readDeclaredText answers NOT_A_WRAPPER for every scalar target, so targetClass.cast is not reached).
                assertFalse(e.getCause() instanceof ClassCastException, String.valueOf(e.getCause()));
                assertTrue(c[1] != String.class && c[1] != int[].class, String.valueOf(e.getCause()));
            }
        }
    }
}
