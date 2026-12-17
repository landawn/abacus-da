package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.AllocationAssertions.assertLinearAllocation;
import static com.landawn.abacus.da.AllocationAssertions.assumeAllocationCountersAvailable;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.ByteBuffer;
import java.util.List;

import org.junit.jupiter.api.Test;

class CassandraBinaryAllocationTest {
    public record Attachment(ByteBuffer chunk, List<Attachment> parts) {
    }

    @Test
    void nativeReadsDecodeEachNestedBufferOnce() {
        check(false);
    }

    @Test
    void registeredCodecsDecodeEachNestedBufferOnce() {
        check(true);
    }

    private static void check(final boolean written) {
        assumeAllocationCountersAvailable();
        final String small = nested(12);
        final String large = nested(48);
        checkValues(read(small, written), written, 12);
        checkValues(read(large, written), written, 48);
        // A fresh parse of each child would also read every grandchild again.
        assertLinearAllocation(written ? "Cassandra written buffers" : "Cassandra readable buffers", () -> read(small, written), () -> read(large, written));
    }

    private static Attachment read(final String text, final boolean written) {
        return (Attachment) (written ? CassandraContainers.readDeclaredJson(Attachment.class, text)
                : CassandraContainers.readDeclaredText(Attachment.class, text));
    }

    private static String nested(final int depth) {
        return "{\"chunk\":\"AQI=\",\"parts\":[".repeat(depth) + "]}".repeat(depth);
    }

    private static void checkValues(Attachment value, final boolean written, final int depth) {
        for (int i = 0; i < depth; i++) {
            final ByteBuffer bytes = value.chunk();
            assertEquals(written ? 2 : 0, bytes.position());
            assertEquals(ByteBuffer.wrap(new byte[] { 1, 2 }), bytes.duplicate().rewind());
            assertEquals(i + 1 == depth ? 0 : 1, value.parts().size());
            if (!value.parts().isEmpty()) {
                value = value.parts().getFirst();
            }
        }
    }
}
