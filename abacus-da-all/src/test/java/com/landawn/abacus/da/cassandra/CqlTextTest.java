/*
 * Copyright (C) 2026 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 */

package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.da.TestBase;

class CqlTextTest extends TestBase {

    @Test
    void boundedSkipRespectsToIndex() {
        final String quoted = "'abc'def";
        assertEquals(2, CqlText.skipQuoted(quoted, 0, 3, '\''));
        assertEquals(4, CqlText.skipQuoted(quoted, 0, 5, '\''));

        final String dollar = "$$abc$$def";
        assertEquals(4, CqlText.skipDollarQuoted(dollar, 0, 5));
        assertEquals(6, CqlText.skipDollarQuoted(dollar, 0, 7));
    }

    @Test
    void skipQuotedOrCommentHandlesBoundaryAndTrailingDelimiters() {
        assertEquals(-1, CqlText.skipQuotedOrComment("$", 0, 1));
        assertEquals(-1, CqlText.skipQuotedOrComment("-", 0, 1));
        assertEquals(-1, CqlText.skipQuotedOrComment("/", 0, 1));
        assertEquals(-1, CqlText.skipQuotedOrComment("x", 0, 1));
        assertEquals(-1, CqlText.skipQuotedOrComment("$x", 0, 2));
        assertEquals(-1, CqlText.skipQuotedOrComment("-x", 0, 2));
        assertEquals(-1, CqlText.skipQuotedOrComment("/x", 0, 2));
        assertEquals(3, CqlText.skipQuotedOrComment("'ab'", 0, 4));
        assertEquals(3, CqlText.skipQuotedOrComment("\"ab\"", 0, 4));
        assertEquals(5, CqlText.skipQuotedOrComment("$$ab$$", 0, 6));
        assertEquals(4, CqlText.skipQuotedOrComment("--ab\nc", 0, 6));
        assertEquals(4, CqlText.skipQuotedOrComment("//ab\nc", 0, 6));
        assertEquals(5, CqlText.skipQuotedOrComment("/*ab*/c", 0, 7));
    }
}
