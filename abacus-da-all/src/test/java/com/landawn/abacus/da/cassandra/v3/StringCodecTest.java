/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra.v3;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.datastax.driver.core.CodecRegistry;
import com.datastax.driver.core.DataType;
import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.TypeCodec;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.da.entity.Song;

/**
 * Unit tests for driver 3 {@link CassandraExecutor.StringCodec}.
 */
@SuppressWarnings("deprecation")
public class StringCodecTest extends TestBase {

    @Test
    public void constructorRejectsNullJavaClassAndRetainsNullableValues() {
        assertThrows(IllegalArgumentException.class, () -> new CassandraExecutor.StringCodec<>(null));

        final CassandraExecutor.StringCodec<String> codec = new CassandraExecutor.StringCodec<>(String.class);
        assertEquals("NULL", codec.format(null));
        assertNull(codec.serialize(null, null));
    }

    @Test
    public void serializeAndDeserializeRoundTripBean() {
        final TypeCodec<Song> codec = newStringCodec(Song.class);
        final Song song = new Song();
        song.setTitle("rt3");
        song.setAlbum("alb3");

        final ByteBuffer encoded = codec.serialize(song, ProtocolVersion.V4);
        assertNotNull(encoded);
        final Song decoded = codec.deserialize(encoded, ProtocolVersion.V4);
        assertNotNull(decoded);
        assertEquals("rt3", decoded.getTitle());
        assertEquals("alb3", decoded.getAlbum());
    }

    @Test
    public void parseJsonReturnsObject() {
        final TypeCodec<Song> codec = newStringCodec(Song.class);
        final Song song = new Song();
        song.setTitle("p3");
        final String json = codec.format(song);

        final Song parsed = codec.parse(json);
        assertNotNull(parsed);
        assertEquals("p3", parsed.getTitle());
    }

    @Test
    public void deserializeNonDeclaredScalarUsesFromJsonFallback() {
        final CassandraExecutor.StringCodec<String> stringCodec = new CassandraExecutor.StringCodec<>(String.class);
        assertEquals("hello", stringCodec.deserialize("hello"));
        assertEquals("hello", stringCodec.parse("'hello'"));

        final CassandraExecutor.StringCodec<Integer> intCodec = new CassandraExecutor.StringCodec<>(Integer.class);
        assertEquals(42, intCodec.deserialize("42"));
        assertEquals(42, intCodec.parse("'42'"));
    }

    @ParameterizedTest
    @ValueSource(strings = { "", "NULL", "nUlL" })
    void parseEmptyOrNullLiteralReturnsNull(final String literal) {
        assertNull(newStringCodec(Song.class).parse(literal));
        assertNull(new CassandraExecutor.StringCodec<>(String.class).parse(literal));
    }

    @Test
    public void formatNullReturnsNullLiteral() {
        assertEquals("NULL", newStringCodec(Song.class).format(null));
    }

    @Test
    public void formatValueReturnsJson() {
        final TypeCodec<Song> codec = newStringCodec(Song.class);
        final Song song = new Song();
        song.setTitle("v3t");
        final String json = codec.format(song);

        assertNotNull(json);
        assertTrue(json.contains("v3t"));
    }

    @Test
    public void jsonCodecDoesNotSilentlyMergeDifferentWrittenBuffers() {
        final var codec = new CassandraExecutor.StringCodec<>(BinaryCollections.class);
        final var distinct = assertThrows(IllegalArgumentException.class, () -> codec.parse("'{\"unique\":[\"QQ==\",\"Qg==\"]}'"));
        assertTrue(distinct.getMessage().contains("ByteBuffer"));
        assertThrows(IllegalArgumentException.class, () -> codec.parse("'{\"nested\":[{\"bytes\":\"QQ==\"},{\"bytes\":\"Qg==\"}]}'"));

        // The JSON codec leaves the position after the written bytes. Lists can hold two such
        // buffers and an exact repeated set element is a legitimate duplicate.
        final var decoded = codec.parse("'{\"ordered\":[\"QQ==\",\"Qg==\"],\"unique\":[\"QQ==\",\"QQ==\"]}'");
        assertEquals(1, decoded.unique().size());
        assertEquals(1, decoded.unique().iterator().next().position());
        assertEquals(2, decoded.ordered().size());
        final var roundTrip = codec.parse(codec.format(decoded));
        assertEquals(ByteBuffer.wrap(new byte[] { 65 }), roundTrip.ordered().getFirst().duplicate().flip());
        assertEquals(ByteBuffer.wrap(new byte[] { 66 }), roundTrip.ordered().getLast().duplicate().flip());
    }

    @Test
    public void scalarNumberCodecPreservesSignificantDigitsOnTheWireAndInLiterals() {
        final BigDecimal amount = new BigDecimal("9007199254740993.12345678901234567890");
        final CassandraExecutor.StringCodec<Number> codec = new CassandraExecutor.StringCodec<>(Number.class);
        final ProtocolVersion protocol = ProtocolVersion.V4;

        assertEquals(amount, codec.deserialize(codec.serialize(amount, protocol), protocol));
        assertEquals(amount, codec.parse(codec.format(amount)));
        assertEquals(42, codec.parse(codec.format(42)));
        assertEquals(0.5d, codec.parse(codec.format(0.5d)));
        assertNull(codec.parse("NULL"));
    }

    @Test
    public void jsonCodecRoundTripsWrittenBufferBytesAndDecimalKeys() {
        final BigDecimal key = new BigDecimal("9007199254740993.12345678901234567890");
        final ByteBuffer written = ByteBuffer.allocate(8).put(new byte[] { 1, 2 });
        final CassandraExecutor.StringCodec<JsonBinary> codec = new CassandraExecutor.StringCodec<>(JsonBinary.class);

        final JsonBinary decoded = codec.parse(codec.format(new JsonBinary(Map.of(key, written))));
        assertEquals(2, written.position());
        final ByteBuffer buffer = decoded.data().get(key);
        assertEquals(2, buffer.position());
        assertEquals(ByteBuffer.wrap(new byte[] { 1, 2 }), buffer.flip());
    }

    @SuppressWarnings("unchecked")
    private static <T> TypeCodec<T> newStringCodec(final Class<T> cls) {
        final CodecRegistry reg = new CodecRegistry();
        CassandraExecutor.registerTypeCodec(reg, cls);
        return (TypeCodec<T>) reg.codecFor(DataType.varchar(), cls);
    }

    public record Blob(ByteBuffer bytes) {
    }

    public record BinaryCollections(List<ByteBuffer> ordered, Set<ByteBuffer> unique, Set<Blob> nested) {
    }

    public record JsonBinary(Map<Number, ByteBuffer> data) {
    }
}
