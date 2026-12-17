/*
 * Copyright (c) 2015, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import com.landawn.abacus.da.entity.Song;

/** Shared fixture for the driver 3 and 4 integration tests. See TESTING.md for the disposable schema. */
public final class CassandraIntegrationFixture {
    public static final String PORT_PROPERTY = "abacus.test.cassandra.port";

    // A malformed override must fail the test before it can write to the default instance.
    public static final InetSocketAddress CONTACT_POINT = new InetSocketAddress("127.0.0.1", Integer.parseInt(System.getProperty(PORT_PROPERTY, "9042")));

    private static final String PAYLOAD = """
            {"bytes":"AQI=","chunks":["AQI=","AwQ="],"sizes":{"AQI=":10,"AwQ=":20},"total":9007199254740993.123456789}""";

    // One real driver row exercises both binary and text decoding independently of the mapper used to write values.
    public static final String SELECT_ROW = """
            SELECT (blob) 0x1a2b AS packet, (text) '%s' AS payload, (text) '[%s]' AS items,
                   (text) '{"value":"BQY="}' AS box, (text) 'literal ? :id' AS note
            FROM system.local LIMIT 1
            """.formatted(PAYLOAD, PAYLOAD);

    private CassandraIntegrationFixture() {
    }

    public static Song newSong() {
        final Song song = new Song();
        song.setId(UUID.randomUUID());
        song.setTitle("La Petite Tonkinoise");
        song.setAlbum("Bye Bye Blackbird");
        song.setArtist("Joséphine Baker");
        song.setTags(Set.of("jazz", "2013"));
        return song;
    }

    public static void assertBinaryRow(final BinaryRow row) {
        assertEquals(ByteBuffer.wrap(new byte[] { 0x1a, 0x2b }), row.packet);
        assertEquals(ByteBuffer.wrap(new byte[] { 5, 6 }), row.box.value);
        assertEquals("literal ? :id", row.note);
        assertEquals(1, row.items.size());

        final ByteBuffer first = ByteBuffer.wrap(new byte[] { 1, 2 });
        final ByteBuffer second = ByteBuffer.wrap(new byte[] { 3, 4 });

        for (final Payload payload : List.of(row.payload, row.items.getFirst())) {
            assertEquals(first, payload.bytes);
            assertEquals(Set.of(first, second), payload.chunks);
            assertEquals(Map.of(first, 10L, second, 20L), payload.sizes);
            assertEquals(new BigDecimal("9007199254740993.123456789"), payload.total);
        }
    }

    public static final class BinaryRow {
        public ByteBuffer packet;
        public Payload payload;
        public List<Payload> items;
        public Box<ByteBuffer> box;
        public String note;
    }

    public static final class Box<T> {
        public T value;
    }

    public static final class Payload {
        public ByteBuffer bytes;
        public Set<ByteBuffer> chunks;
        public Map<ByteBuffer, Long> sizes;
        public Number total;
    }
}
