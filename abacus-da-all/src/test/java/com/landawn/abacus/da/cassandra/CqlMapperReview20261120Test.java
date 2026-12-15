/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.lang.reflect.Field;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.junit.jupiter.api.Test;
import org.w3c.dom.DOMException;

/**
 * Review 2026-11-20: attributes given to {@link CqlMapper#add(String, String, Map)} and
 * {@link CqlMapper#add(String, ParsedCql, Map)} must survive a save/reload round trip unchanged.
 */
class CqlMapperReview20261120Test {

    private static CqlMapper roundTrip(final CqlMapper mapper) {
        final ByteArrayOutputStream os = new ByteArrayOutputStream();
        mapper.saveTo(os);

        return CqlMapper.loadFrom(new ByteArrayInputStream(os.toByteArray()));
    }

    /**
     * Before the fix: a stray {@code id} attribute was kept by {@code add(...)} although {@code saveTo} skips it and the XML loader
     * drops it, so the reloaded mapper differed ({@code {id=other}} vs {@code {}}). Both overloads now drop it.
     */
    @Test
    void strayIdAttributeIsDroppedByBothAddOverloads() {
        final Map<String, String> attrs = new LinkedHashMap<>();
        attrs.put("timeout", "5000");
        attrs.put(CqlMapper.ID, "other");
        attrs.put("consistency", "QUORUM");

        final CqlMapper mapper = new CqlMapper();
        mapper.add("s", "SELECT * FROM t WHERE a = ?", attrs);
        mapper.add("p", ParsedCql.parse("SELECT * FROM t WHERE b = ?"), attrs);

        assertEquals(Map.of("timeout", "5000", "consistency", "QUORUM"), mapper.getAttributes("s"));
        assertEquals(Map.of("timeout", "5000", "consistency", "QUORUM"), mapper.getAttributes("p"));
        // the caller's map is not modified, and the remaining order is kept
        assertEquals(List.of("timeout", CqlMapper.ID, "consistency"), List.copyOf(attrs.keySet()));
        assertEquals(List.of("timeout", "consistency"), List.copyOf(mapper.getAttributes("s").keySet()));

        final CqlMapper reloaded = roundTrip(mapper);
        assertEquals(mapper, reloaded);
        assertEquals(mapper.hashCode(), reloaded.hashCode());
    }

    /** Before the fix: an attributes map holding only {@code id} was stored as {@code {id=other}}; it now stores nothing, like XML. */
    @Test
    void idOnlyAttributesStoreNothing() {
        final CqlMapper mapper = new CqlMapper();
        mapper.add("s", "SELECT * FROM t WHERE a = ?", Map.of(CqlMapper.ID, "other"));
        mapper.add("p", ParsedCql.parse("SELECT * FROM t WHERE b = ?"), new TreeMap<>(Map.of(CqlMapper.ID, "x")));

        assertTrue(mapper.getAttributes("s").isEmpty());
        assertTrue(mapper.getAttributes("p").isEmpty());
        assertEquals(mapper, roundTrip(mapper));
        // equal to a mapper given no attributes at all
        final CqlMapper plain = new CqlMapper();
        plain.add("s", "SELECT * FROM t WHERE a = ?");
        plain.add("p", ParsedCql.parse("SELECT * FROM t WHERE b = ?"));
        assertEquals(plain, mapper);
    }

    /**
     * Before the fix: a {@code null} attribute value was stored, written as {@code timeout=""} and reloaded as {@code ""}, so the
     * reloaded mapper differed. Both overloads now reject it, leaving the mapper unchanged.
     */
    @Test
    void nullAttributeValueIsRejectedByBothAddOverloads() {
        final Map<String, String> attrs = new HashMap<>();
        attrs.put("timeout", null);
        attrs.put("consistency", "QUORUM");

        final CqlMapper mapper = new CqlMapper();
        final IllegalArgumentException s = assertThrows(IllegalArgumentException.class, () -> mapper.add("s", "SELECT * FROM t WHERE a = ?", attrs));
        final IllegalArgumentException p = assertThrows(IllegalArgumentException.class,
                () -> mapper.add("p", ParsedCql.parse("SELECT * FROM t WHERE b = ?"), attrs));

        assertTrue(s.getMessage().contains("'timeout'") && s.getMessage().contains("'s'"), s.getMessage());
        assertTrue(p.getMessage().contains("'timeout'") && p.getMessage().contains("'p'"), p.getMessage());
        assertTrue(mapper.isEmpty());
        assertFalse(mapper.containsId("s"));
        assertFalse(mapper.containsId("p"));

        // the id can be added once the value is fixed
        attrs.put("timeout", "");
        mapper.add("s", "SELECT * FROM t WHERE a = ?", attrs);
        assertEquals(mapper, roundTrip(mapper));
    }

    /** A {@code null} value on the dropped {@code id} entry is not an error: the entry is ignored as a whole. */
    @Test
    void nullIdAttributeValueIsIgnored() {
        final Map<String, String> attrs = new HashMap<>();
        attrs.put(CqlMapper.ID, null);
        attrs.put("timeout", "1");

        final CqlMapper mapper = new CqlMapper();
        mapper.add("s", "SELECT * FROM t WHERE a = ?", attrs);

        assertEquals(Map.of("timeout", "1"), mapper.getAttributes("s"));
        assertEquals(mapper, roundTrip(mapper));
    }

    /**
     * Before the fix: a {@code null} attribute name was stored by {@code add(...)} and failed only later, at {@code saveTo}, with a
     * {@code DOMException}. Both overloads now reject it up front (also next to real attributes and with a {@code null}
     * value), leaving the mapper unchanged.
     */
    @Test
    void nullAttributeNameIsRejectedByBothAddOverloads() {
        final Map<String, String> onlyNull = new HashMap<>();
        onlyNull.put(null, "bad");

        final Map<String, String> afterRealAttribute = new LinkedHashMap<>();
        afterRealAttribute.put("timeout", "1");
        afterRealAttribute.put(null, "bad");

        final Map<String, String> nullNameAndValue = new HashMap<>();
        nullNameAndValue.put(null, null);
        nullNameAndValue.put("timeout", "1");

        final CqlMapper mapper = new CqlMapper();

        for (final Map<String, String> attrs : List.of(onlyNull, afterRealAttribute, nullNameAndValue)) {
            final IllegalArgumentException s = assertThrows(IllegalArgumentException.class, () -> mapper.add("s", "SELECT * FROM t WHERE a = ?", attrs));
            final IllegalArgumentException p = assertThrows(IllegalArgumentException.class,
                    () -> mapper.add("p", ParsedCql.parse("SELECT * FROM t WHERE b = ?"), attrs));

            assertTrue(s.getMessage().contains("attribute name") && s.getMessage().contains("'s'"), s.getMessage());
            assertTrue(p.getMessage().contains("attribute name") && p.getMessage().contains("'p'"), p.getMessage());
        }

        assertTrue(mapper.isEmpty());

        // the id can be added once the null name is removed
        afterRealAttribute.remove(null);
        mapper.add("s", "SELECT * FROM t WHERE a = ?", afterRealAttribute);
        assertEquals(Map.of("timeout", "1"), mapper.getAttributes("s"));
        assertEquals(mapper, roundTrip(mapper));
    }

    /**
     * Guard for the defensive check in {@code saveTo}: a {@code null} attribute name that reaches the stored attributes
     * anyway (here injected by reflection, since {@code add(...)} rejects it) after a real attribute fails with the same
     * {@code DOMException} as a lone {@code null} name, naming the statement. Fails on the code before this change, where the JDK's DOM threw a
     * bare {@code NullPointerException} for it.
     */
    @Test
    @SuppressWarnings({ "unchecked", "rawtypes" })
    void saveToRejectsAStoredNullAttributeNameAfterARealAttribute() throws ReflectiveOperationException {
        final CqlMapper mapper = new CqlMapper();
        mapper.add("q", "SELECT * FROM t WHERE id = ?", Map.of("timeout", "1"));

        final Map<String, String> corrupt = new LinkedHashMap<>();
        corrupt.put("timeout", "1");
        corrupt.put(null, "bad");

        final Field attrsMapField = CqlMapper.class.getDeclaredField("attrsMap");
        attrsMapField.setAccessible(true);
        ((Map) attrsMapField.get(mapper)).put("q", corrupt);

        final DOMException e = assertThrows(DOMException.class, () -> mapper.saveTo(new ByteArrayOutputStream()));
        assertEquals(DOMException.INVALID_CHARACTER_ERR, e.code);
        assertTrue(e.getMessage().contains("'q'"), e.getMessage());
    }
}
