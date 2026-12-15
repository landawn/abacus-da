/*
 * Copyright (C) 2026 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.management.ManagementFactory;
import java.util.Arrays;
import java.util.Random;

import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.util.N;

/**
 * Regression tests for the second pass of the 2026-11-21 fix round: deciding whether a wrapped {@code byte[]} needs the
 * legacy-text escape must not allocate a decode buffer.
 */
public class HBaseExecutorFix20261121R2Test {

    /**
     * Regression: {@code escapeLegacyByteArrayText} decoded the value just to learn whether it is canonical legacy text, and the
     * decoder allocated its output (a third of the input) before looking at the first element. A 6 MiB payload that merely starts
     * with {@code '['} and ends with {@code ']'} allocated about 2 MiB on every write, although its second byte already rules the
     * text form out. The check allocates nothing now, and returns the array itself.
     */
    @Test
    public void testEscapeCheckOfLargeNonTextValueAllocatesNoBuffer() {
        final byte[] payload = new byte[6 * 1024 * 1024];
        Arrays.fill(payload, (byte) 'x');
        payload[0] = '[';
        payload[payload.length - 1] = ']';

        // a long valid prefix, invalid only at the very end: still no buffer
        final byte[] late = Bytes.toBytes("[" + "1, ".repeat(1024 * 1024) + "x]");

        final com.sun.management.ThreadMXBean threads = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
        final long threadId = Thread.currentThread().getId();

        // warm up, so class loading and JIT allocations are not counted
        for (int i = 0; i < 20; i++) {
            assertSame(payload, HBaseExecutor.escapeLegacyByteArrayText(payload));
            assertSame(late, HBaseExecutor.escapeLegacyByteArrayText(late));
            assertFalse(HBaseExecutor.isLegacyByteArrayText(payload));
        }

        final long before = threads.getThreadAllocatedBytes(threadId);

        for (int i = 0; i < 10; i++) {
            HBaseExecutor.escapeLegacyByteArrayText(payload);
            HBaseExecutor.escapeLegacyByteArrayText(late);
        }

        final long allocated = threads.getThreadAllocatedBytes(threadId) - before;

        // the old code allocated about 30 MiB here (10 x (2 MiB + 1 MiB))
        assertTrue(allocated < 256 * 1024, "allocated " + allocated + " bytes");
    }

    /** The validating scan and the decoding scan agree: every array's text decodes to it, and non-canonical text is not decoded. */
    @Test
    public void testParseAndCheckAgree() {
        final Random random = new Random(20261121);

        for (int n = 0; n < 300; n++) {
            final byte[] array = new byte[random.nextInt(40)];
            random.nextBytes(array);
            final byte[] text = Bytes.toBytes(N.stringOf(array));

            assertTrue(HBaseExecutor.isLegacyByteArrayText(text));
            assertArrayEquals(array, HBaseExecutor.parseLegacyByteArrayText(text));
            assertEquals(N.stringOf(text), Bytes.toString(HBaseExecutor.escapeLegacyByteArrayText(text)));

            if (text.length > 2) {
                // break the canonical form at a random place
                final byte[] broken = text.clone();
                broken[1 + random.nextInt(text.length - 2)] = 'x';

                assertFalse(HBaseExecutor.isLegacyByteArrayText(broken));
                assertNull(HBaseExecutor.parseLegacyByteArrayText(broken));
                assertSame(broken, HBaseExecutor.escapeLegacyByteArrayText(broken));
            }
        }

        for (final String text : new String[] { "", "[", "]", "[ ]", "[007]", "[-0]", "[1,2]", "[1,  2]", "[999]", "[1, ]", "[, 1]", "[+1]", "[128]", "[-129]",
                "[1, 2] ", " [1, 2]", "[1, 2, ]" }) {
            assertFalse(HBaseExecutor.isLegacyByteArrayText(Bytes.toBytes(text)), text);
            assertNull(HBaseExecutor.parseLegacyByteArrayText(Bytes.toBytes(text)), text);
        }

        for (final String text : new String[] { "[]", "[0]", "[-128, 127]", "[1, -2, 127]" }) {
            assertTrue(HBaseExecutor.isLegacyByteArrayText(Bytes.toBytes(text)), text);
            assertEquals(text, N.stringOf(HBaseExecutor.parseLegacyByteArrayText(Bytes.toBytes(text))), text);
        }
    }
}
