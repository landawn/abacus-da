/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.TreeMap;

import org.apache.hadoop.hbase.client.Append;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

class AnyAppendReview20261103Test {

    @Test
    void negativeDefaultTimestampCannotBeQueuedEvenThroughANativeCopy() {
        final byte[] row = Bytes.toBytes("r");
        assertThrows(IllegalArgumentException.class, () -> AnyAppend.of(row, -1L, new TreeMap<>(Bytes.BYTES_COMPARATOR)));

        // The native family-map constructor can bypass the normal timestamp checks.
        final AnyAppend copied = AnyAppend.of(new Append(row, -1L, new TreeMap<>(Bytes.BYTES_COMPARATOR)));
        assertThrows(IllegalArgumentException.class, () -> copied.addColumn("cf", "q", "v"));
        assertThrows(IllegalArgumentException.class, () -> copied.addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v")));
        assertEquals(0, copied.numFamilies());
        copied.setTimestamp(5L).addColumn("cf", "q", "v");
        assertEquals(5L, copied.get("cf", "q").get(0).getTimestamp());
    }
}
