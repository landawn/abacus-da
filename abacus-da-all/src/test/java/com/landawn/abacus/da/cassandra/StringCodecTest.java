package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Method;
import java.nio.ByteBuffer;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.codec.TypeCodec;
import com.datastax.oss.driver.api.core.type.codec.registry.MutableCodecRegistry;
import com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.da.entity.Song;

public class StringCodecTest extends TestBase {

    @Test
    public void constructorRejectsNullAndPrimitiveTypes() {
        assertThrows(IllegalArgumentException.class, () -> new CassandraExecutor.StringCodec<>(null));
        assertThrows(IllegalArgumentException.class, () -> new CassandraExecutor.StringCodec<>(int.class));
        assertThrows(IllegalArgumentException.class, () -> new CassandraExecutor.StringCodec<>(void.class));
    }

    @Test
    public void honorsCqlLiteralAndNullContracts() {
        final CassandraExecutor.StringCodec<Song> codec = new CassandraExecutor.StringCodec<>(Song.class);
        final Song song = new Song();
        song.setTitle("O'Brien");

        final String literal = codec.format(song);
        assertTrue(literal.startsWith("'") && literal.endsWith("'"), literal);
        assertEquals(song.getTitle(), codec.parse(literal).getTitle());

        assertEquals("NULL", codec.format(null));
        assertNull(codec.encode(null, ProtocolVersion.DEFAULT));
        assertNull(codec.encode(null, null));
        assertNull(codec.decode(null, ProtocolVersion.DEFAULT));
        assertNull(codec.parse("nUlL"));
    }

    @Test
    public void test_StringCodec_deprecated_serializeDeserialize_roundtrip() throws Exception {
        final TypeCodec<Song> codec = newStringCodec(Song.class);
        final Song s = new Song();
        s.setTitle("dep");
        final Method ser = codec.getClass().getMethod("serialize", Object.class, ProtocolVersion.class);
        final Method des = codec.getClass().getMethod("deserialize", ByteBuffer.class, ProtocolVersion.class);
        final ByteBuffer bb = (ByteBuffer) ser.invoke(codec, s, ProtocolVersion.DEFAULT);
        assertNotNull(bb);
        final Song back = (Song) des.invoke(codec, bb, ProtocolVersion.DEFAULT);
        assertNotNull(back);
        assertEquals("dep", back.getTitle());
    }

    @Test
    public void encode_null_returnsNullBuffer() {
        assertNull(newStringCodec(String.class).encode(null, ProtocolVersion.DEFAULT));
    }

    @Test
    public void test_StringCodec_encodeDecode_roundtrip() {
        final TypeCodec<Song> codec = newStringCodec(Song.class);
        final Song s = new Song();
        s.setTitle("rt");
        s.setAlbum("alb");
        final ByteBuffer encoded = codec.encode(s, ProtocolVersion.DEFAULT);
        assertNotNull(encoded);
        final Song decoded = codec.decode(encoded, ProtocolVersion.DEFAULT);
        assertNotNull(decoded);
        assertEquals("rt", decoded.getTitle());
        assertEquals("alb", decoded.getAlbum());
    }

    @ParameterizedTest
    @ValueSource(strings = { "", "NULL" })
    void parse_emptyOrNullLiteral_returnsNull(final String literal) {
        assertNull(newStringCodec(Song.class).parse(literal));
    }

    @Test
    public void test_StringCodec_parse_json_returnsObject() {
        final TypeCodec<Song> codec = newStringCodec(Song.class);
        final Song s = new Song();
        s.setTitle("hello");
        final String json = codec.format(s);
        final Song parsed = codec.parse(json);
        assertNotNull(parsed);
        assertEquals("hello", parsed.getTitle());
    }

    @Test
    public void test_StringCodec_format_null_returnsNULL() {
        final TypeCodec<String> codec = newStringCodec(String.class);
        assertEquals("NULL", codec.format(null));
    }

    @Test
    public void test_StringCodec_format_value_returnsJson() {
        final TypeCodec<Song> codec = newStringCodec(Song.class);
        final Song s = new Song();
        s.setTitle("t1");
        final String json = codec.format(s);
        assertNotNull(json);
        assertTrue(json.contains("t1"));
    }

    @Test
    public void test_StringCodec_getJavaType() {
        final TypeCodec<Song> codec = newStringCodec(Song.class);
        assertNotNull(codec.getJavaType());
        assertEquals(Song.class, codec.getJavaType().getRawType());
    }

    @Test
    public void test_StringCodec_getCqlType_isText() {
        final TypeCodec<Song> codec = newStringCodec(Song.class);
        assertEquals(DataTypes.TEXT, codec.getCqlType());
    }

    @SuppressWarnings("unchecked")
    private static <T> TypeCodec<T> newStringCodec(final Class<T> cls) {
        final MutableCodecRegistry reg = new DefaultCodecRegistry("test-" + cls.getSimpleName());
        CassandraExecutor.registerTypeCodec(reg, cls);
        return (TypeCodec<T>) reg.codecFor(DataTypes.TEXT, cls);
    }
}
