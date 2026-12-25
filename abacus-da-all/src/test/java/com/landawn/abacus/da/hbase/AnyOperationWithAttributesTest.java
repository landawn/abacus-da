/*
 * Copyright (c) 2025, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.OperationWithAttributes;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.u.Nullable;

/**
 * Unit tests for the abstract base class {@link AnyOperationWithAttributes}.
 * Covers constructor validation and inherited attribute, id, and priority contracts.
 */
public class AnyOperationWithAttributesTest extends TestBase {

    // Constructor

    @Test
    public void testConstructor_nonNull_succeeds() {
        Get g = new Get(Bytes.toBytes("row"));
        TestOwa op = new TestOwa(g);
        assertNotNull(op);
        op.setId("x");
        assertEquals("x", op.getId());
    }

    @Test
    public void testConstructor_nullOwa_throws() {
        assertThrows(IllegalArgumentException.class, () -> new TestOwa(null));
    }

    // getAttribute

    @Test
    public void testGetAttribute_missingKey_returnsNull() {
        AnyGet get = AnyGet.of("row");
        assertNull(get.getAttribute("missing"));
    }

    @Test
    public void testGetAttribute_nullKey_returnsNull() {
        AnyGet get = AnyGet.of("row");
        assertNull(get.getAttribute(null));
    }

    // getAttributesMap

    @Test
    public void testGetAttributesMap_initiallyEmpty() {
        AnyGet get = AnyGet.of("row");
        Map<String, byte[]> map = get.getAttributesMap();
        assertNotNull(map);
        assertEquals(0, map.size());
    }

    @Test
    public void testGetAttributesMap_afterSet_containsKeys() {
        AnyGet get = AnyGet.of("row").setAttribute("a", "1").setAttribute("b", "2");
        Map<String, byte[]> map = get.getAttributesMap();
        assertEquals(2, map.size());
        assertTrue(map.containsKey("a"));
        assertTrue(map.containsKey("b"));
    }

    // setAttribute(String, byte[]) and setAttribute(String, Object)

    @Test
    public void testSetAttribute_byteArrayOverloadAndNullNameValidation() {
        final AnyGet get = AnyGet.of("row");
        final byte[] raw = Bytes.toBytes("payload");
        assertSame(get, get.setAttribute("bin", raw));
        assertSame(raw, get.getAttribute("bin"));
        assertSame(get, get.setAttribute("bin", (byte[]) null));
        assertNull(get.getAttribute("bin"));

        assertThrows(IllegalArgumentException.class, () -> get.setAttribute(null, raw));
        assertThrows(IllegalArgumentException.class, () -> get.setAttribute(null, "value"));
        assertThrows(IllegalArgumentException.class, () -> AnyScan.create().setAttribute(null, raw));
        assertThrows(IllegalArgumentException.class, () -> AnyDelete.of("row").setAttribute(null, raw));
        assertThrows(IllegalArgumentException.class, () -> AnyAppend.of("row").setAttribute(null, raw));
        assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of("row").setAttribute(null, raw));
    }

    @Test
    public void testSetAttribute_stringValue_andGetAttribute() {
        AnyGet get = AnyGet.of("row");
        AnyGet returned = get.setAttribute("k1", "hello");
        assertSame(get, returned, "setAttribute must return this for chaining");

        byte[] v = get.getAttribute("k1");
        assertArrayEquals(Bytes.toBytes("hello"), v);
    }

    @Test
    public void testSetAttribute_intValue_storedAsBytes() {
        AnyGet get = AnyGet.of("row").setAttribute("count", 42);
        byte[] stored = get.getAttribute("count");
        assertNotNull(stored);
        assertArrayEquals(Bytes.toBytes("42"), stored);
    }

    @Test
    public void testSetAttribute_overwriteSameKey() {
        AnyGet get = AnyGet.of("row");
        get.setAttribute("k", "v1");
        get.setAttribute("k", "v2");
        assertArrayEquals(Bytes.toBytes("v2"), get.getAttribute("k"));
    }

    @Test
    public void testSetAttribute_nullValue_clearsAttribute() {
        AnyGet get = AnyGet.of("row").setAttribute("k", "v");
        assertNotNull(get.getAttribute("k"));
        get.setAttribute("k", null);
        assertNull(get.getAttribute("k"));
    }

    @Test
    public void testSetAttribute_emptyValueWrapper_removesAttribute() {
        final List<Object> emptyWrappers = Arrays.asList(Optional.empty(), OptionalLong.empty(), com.landawn.abacus.util.u.Optional.empty(), Nullable.empty(),
                Holder.of(null));

        assertAll(emptyWrappers.stream().map(w -> (Executable) () -> {
            final AnyGet get = AnyGet.of("row").setAttribute("k", "v").setAttribute("other", "x");
            assertSame(get, get.setAttribute("k", w));
            assertNull(get.getAttribute("k"), String.valueOf(w));
            assertArrayEquals(Bytes.toBytes("x"), get.getAttribute("other"));
        }));
    }

    // getId / setId

    @Test
    public void testGetId_initiallyNull() {
        AnyGet get = AnyGet.of("row");
        assertNull(get.getId());
    }

    @Test
    public void testSetId_andGetId() {
        AnyGet get = AnyGet.of("row");
        AnyGet returned = get.setId("my-op-id");
        assertSame(get, returned);
        assertEquals("my-op-id", get.getId());
    }

    @Test
    public void testSetId_emptyString_isAllowed() {
        AnyGet get = AnyGet.of("row").setId("");
        assertEquals("", get.getId());
    }

    @Test
    public void testSetId_nullId_throwsIae() {
        AnyGet get = AnyGet.of("row");
        assertThrows(IllegalArgumentException.class, () -> get.setId(null));
        assertNull(get.getId());
    }

    @Test
    public void testSetId_clearedOnlyThroughIdAttribute() {
        final AnyGet get = AnyGet.of("row").setId("trace-1");

        assertThrows(IllegalArgumentException.class, () -> get.setId(null));
        assertEquals("trace-1", get.getId());
        get.setAttribute(OperationWithAttributes.ID_ATRIBUTE, null);
        assertNull(get.getId());
    }

    // getPriority / setPriority

    @ParameterizedTest
    @ValueSource(ints = { -1, 0, 50, 1000 })
    public void testSetPriority_andGetPriority(final int priority) {
        AnyGet get = AnyGet.of("row");
        AnyGet returned = get.setPriority(priority);
        assertSame(get, returned);
        assertEquals(priority, get.getPriority());
    }

    // Fluent chaining

    @Test
    public void testFluentChaining_attributesIdPriority() {
        AnyGet get = AnyGet.of("row").setAttribute("k1", "v1").setAttribute("k2", "v2").setId("trace-id").setPriority(10);

        assertEquals("trace-id", get.getId());
        assertEquals(10, get.getPriority());
        assertArrayEquals(Bytes.toBytes("v1"), get.getAttribute("k1"));
        assertArrayEquals(Bytes.toBytes("v2"), get.getAttribute("k2"));
        assertTrue(get.getAttributesMap().containsKey("k1"));
        assertTrue(get.getAttributesMap().containsKey("k2"));
    }

    // Fixtures

    private static final class TestOwa extends AnyOperationWithAttributes<TestOwa> {
        protected TestOwa(final OperationWithAttributes owa) {
            super(owa);
        }
    }
}
