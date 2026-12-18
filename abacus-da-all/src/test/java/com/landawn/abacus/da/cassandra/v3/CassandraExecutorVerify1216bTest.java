package com.landawn.abacus.da.cassandra.v3;

import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import com.datastax.driver.core.CodecRegistry;
import com.datastax.driver.core.DataType;
import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.Token;

/** Verifier V3 probes (2026-12-16b): driver 3 token binding bytes and decodeValue with primitive targets. */
@SuppressWarnings("deprecation")
public class CassandraExecutorVerify1216bTest {

    private static Token token(final String cls, final Class<?> argType, final Object arg) throws ReflectiveOperationException {
        final Constructor<?> constructor = Class.forName("com.datastax.driver.core.Token$" + cls).getDeclaredConstructor(argType);
        constructor.setAccessible(true);
        return (Token) constructor.newInstance(arg);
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

    private static String bytes(final Object v, final DataType type) {
        if (v == null) {
            return "null";
        }
        if (v instanceof final Token t) {
            return "T:" + hex(t.serialize(ProtocolVersion.V4));
        }
        return v.getClass().getSimpleName() + ":" + hex(CodecRegistry.DEFAULT_INSTANCE.codecFor(type, v).serialize(v, ProtocolVersion.V4));
    }

    private static String probe(final String label, final DataType type, final String query, final String[] names, final Object... params) {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(type, names);
            fixture.executor.prepareStatement(query, params);
            final StringBuilder sb = new StringBuilder();
            for (final Object v : fixture.values.get(0)) {
                sb.append(bytes(v, type)).append(' ');
            }
            return sb.toString().trim();
        } catch (final Throwable e) {
            return "THROWS " + e.getClass().getName() + ": " + e.getMessage();
        }
    }

    @Test
    public void tokensBindTheDriversOwnEncodingInEveryParameterShape() throws Exception {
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
            final String x = (String) c[3];
            final Token tok = (Token) c[1];
            final DataType dt = (DataType) c[2];
            assertEquals(x, probe(k + " single", dt, one, n1, tok), k + " single");
            assertEquals(x, probe(k + " single named", dt, named, new String[] { "t" }, tok), k + " single named");
            assertEquals(x + " " + x, probe(k + " two", dt, two, n2, tok, tok), k + " two");
            assertEquals(x, probe(k + " list", dt, one, n1, List.of(tok)), k + " list");
            assertEquals(x, probe(k + " array", dt, one, n1, (Object) new Object[] { tok }), k + " array");
            assertEquals(x, probe(k + " map", dt, named, new String[] { "t" }, Map.of("t", tok)), k + " map");
            final TokenHolder h = new TokenHolder();
            h.setT(tok);
            assertEquals(x, probe(k + " bean", dt, named, new String[] { "t" }, h), k + " bean");
        }
    }

    @Test
    public void jsonContainerTextIntoAPrimitiveIsAConversionErrorNotClassCast() throws Exception {
        Method decode = null;
        for (final Method mm : CassandraExecutor.class.getDeclaredMethods()) {
            if (mm.getName().equals("decodeValue") && mm.getParameterCount() == 4) {
                decode = mm;
            }
        }
        decode.setAccessible(true);
        for (final Object[] c : new Object[][] { { "[1]", int.class }, { "[1]", long.class }, { "[1.5]", double.class }, { "[true]", boolean.class },
                { "{\"a\":1}", int.class }, { "[1]", Integer.class }, { "[\"a\"]", char.class }, { "[1]", byte.class }, { "[1]", String.class },
                { "[1,2]", int[].class } }) {
            try {
                final Object v = decode.invoke(null, c[0], c[1], null, 0);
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
