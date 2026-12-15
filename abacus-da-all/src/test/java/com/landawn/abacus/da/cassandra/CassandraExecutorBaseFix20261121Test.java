/*
 * Copyright (C) 2026 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 */

package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.parser.ParserUtil.BeanInfo;
import com.landawn.abacus.parser.ParserUtil.PropInfo;
import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.util.N;

/**
 * Guard of the 2026-11-21 change of {@code CassandraExecutorBase.canonicalSetOrder}: the place of each property is now looked up
 * in a per-class map instead of {@code propInfoList.indexOf} per assignment (quadratic per batch row), and a row already in
 * canonical order is returned as is. The order must be exactly the one the scan produced: entity properties in {@code BeanInfo}
 * order, then the remaining names in natural order, names sharing a place ordered by name.
 */
public class CassandraExecutorBaseFix20261121Test extends CassandraExecutorBaseTestSupport {

    public static class WideEntity {
        @Id
        private Long id;
        private String zeta;
        private String alpha;
        @Column("first_nm")
        private String firstName;
        private String mid;
        private int count;
        private String URL; //NOSONAR
        private boolean active;
        private String beta;

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }

        public String getZeta() {
            return zeta;
        }

        public void setZeta(final String zeta) {
            this.zeta = zeta;
        }

        public String getAlpha() {
            return alpha;
        }

        public void setAlpha(final String alpha) {
            this.alpha = alpha;
        }

        public String getFirstName() {
            return firstName;
        }

        public void setFirstName(final String firstName) {
            this.firstName = firstName;
        }

        public String getMid() {
            return mid;
        }

        public void setMid(final String mid) {
            this.mid = mid;
        }

        public int getCount() {
            return count;
        }

        public void setCount(final int count) {
            this.count = count;
        }

        public String getURL() {
            return URL;
        }

        public void setURL(final String url) {
            URL = url;
        }

        public boolean isActive() {
            return active;
        }

        public void setActive(final boolean active) {
            this.active = active;
        }

        public String getBeta() {
            return beta;
        }

        public void setBeta(final String beta) {
            this.beta = beta;
        }
    }

    /** The same property names in another declaration order: the cached places are per class. */
    public static class OtherOrderEntity {
        @Id
        private Long id;
        private String alpha;
        private String mid;
        private String zeta;

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }

        public String getAlpha() {
            return alpha;
        }

        public void setAlpha(final String alpha) {
            this.alpha = alpha;
        }

        public String getMid() {
            return mid;
        }

        public void setMid(final String mid) {
            this.mid = mid;
        }

        public String getZeta() {
            return zeta;
        }

        public void setZeta(final String zeta) {
            this.zeta = zeta;
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> canonicalSetOrder(final Class<?> targetClass, final Map<String, Object> updateProps) throws Throwable {
        Method method;
        boolean withClass = true;

        try {
            method = CassandraExecutorBase.class.getDeclaredMethod("canonicalSetOrder", Class.class, Map.class, BeanInfo.class);
        } catch (final NoSuchMethodException e) {
            // The signature before the change, so that this guard also runs (and passes) against the earlier implementation.
            method = CassandraExecutorBase.class.getDeclaredMethod("canonicalSetOrder", Map.class, BeanInfo.class);
            withClass = false;
        }

        method.setAccessible(true);

        try {
            final BeanInfo beanInfo = ParserUtil.getBeanInfo(targetClass);

            return (Map<String, Object>) (withClass ? method.invoke(null, targetClass, updateProps, beanInfo) : method.invoke(null, updateProps, beanInfo));
        } catch (final InvocationTargetException e) {
            throw e.getCause();
        }
    }

    // The order as it was computed before the change: the place of a name is propInfoList.indexOf of the property it resolves to.
    private static List<String> referenceOrder(final Class<?> targetClass, final Map<String, Object> updateProps) {
        final BeanInfo beanInfo = ParserUtil.getBeanInfo(targetClass);
        final List<String> names = new ArrayList<>(updateProps.keySet());
        final Map<String, Integer> ranks = new HashMap<>();

        for (final String name : names) {
            final PropInfo propInfo = name == null ? null : beanInfo.getPropInfo(name);
            final int index = propInfo == null ? -1 : beanInfo.propInfoList.indexOf(propInfo);

            ranks.put(name, index < 0 ? Integer.MAX_VALUE : index);
        }

        names.sort((a, b) -> {
            final int c = Integer.compare(ranks.get(a), ranks.get(b));

            return c != 0 ? c : N.compare(a, b);
        });

        return names;
    }

    private static Map<String, Object> rowOf(final List<String> names) {
        final Map<String, Object> row = new LinkedHashMap<>();

        for (final String name : names) {
            row.put(name, "v:" + name);
        }

        return row;
    }

    private static void assertOrderUnchanged(final Class<?> targetClass, final List<String> names) throws Throwable {
        final Map<String, Object> row = rowOf(names);
        final Map<String, Object> copy = new LinkedHashMap<>(row);
        final Map<String, Object> result = canonicalSetOrder(targetClass, row);

        assertEquals(referenceOrder(targetClass, copy), new ArrayList<>(result.keySet()), String.valueOf(names));
        // Same entries, each name with its own value.
        assertEquals(copy, result, String.valueOf(names));
    }

    @Test
    public void testCanonicalSetOrderIsUnchanged() throws Throwable {
        final BeanInfo beanInfo = ParserUtil.getBeanInfo(WideEntity.class);
        final List<String> propNames = new ArrayList<>();

        for (final PropInfo propInfo : beanInfo.propInfoList) {
            if (!"id".equals(propInfo.name)) {
                propNames.add(propInfo.name);
            }
        }

        assertEquals(8, propNames.size());

        // All properties: in BeanInfo order (already canonical), and reversed.
        assertEquals(propNames, new ArrayList<>(canonicalSetOrder(WideEntity.class, rowOf(propNames)).keySet()));
        final List<String> reversed = new ArrayList<>(propNames);
        Collections.reverse(reversed);
        assertNotEquals(propNames, reversed);
        assertEquals(propNames, new ArrayList<>(canonicalSetOrder(WideEntity.class, rowOf(reversed)).keySet()));
        assertOrderUnchanged(WideEntity.class, propNames);
        assertOrderUnchanged(WideEntity.class, reversed);

        // Names BeanInfo resolves to a property (the @Column name, case and separator variants) take that property's place.
        final List<String> aliases = List.of("zzz", "MID", "first_nm", "url", "ALPHA", "is_active", "Zeta", "count", "first_name", "beta");
        assertTrue(beanInfo.getPropInfo("MID") != null && beanInfo.getPropInfo("ALPHA") != null, "case variants resolve to properties");
        assertOrderUnchanged(WideEntity.class, aliases);

        // Unknown names follow the properties in natural order; a null name is ordered by N.compare among them.
        final List<String> unknown = new ArrayList<>(List.of("zzz", "beta", "unknown_b", "Unknown", "unknown_a", "zeta", "_x"));
        assertOrderUnchanged(WideEntity.class, unknown);
        assertEquals(List.of("zeta", "beta", "Unknown", "_x", "unknown_a", "unknown_b", "zzz"),
                new ArrayList<>(canonicalSetOrder(WideEntity.class, rowOf(unknown)).keySet()));
        unknown.add(2, null);
        assertOrderUnchanged(WideEntity.class, unknown);
        assertOrderUnchanged(WideEntity.class, new ArrayList<>(java.util.Arrays.asList(null, "mid")));
        assertOrderUnchanged(WideEntity.class, new ArrayList<>(java.util.Arrays.asList("unknown", null)));

        // Names that resolve to the same property share its place and are ordered by name.
        final List<String> duplicates = List.of("mid", "alpha", "MID", "ALPHA", "Alpha", "first_nm", "firstName", "FIRSTNAME", "Mid", "zeta");
        assertOrderUnchanged(WideEntity.class, duplicates);
        final List<String> duplicateOrder = new ArrayList<>(canonicalSetOrder(WideEntity.class, rowOf(duplicates)).keySet());
        assertEquals(List.of("zeta", "ALPHA", "Alpha", "alpha"), duplicateOrder.subList(0, 4));

        // One or no assignment is returned as is.
        assertEquals(List.of("zzz"), new ArrayList<>(canonicalSetOrder(WideEntity.class, rowOf(List.of("zzz"))).keySet()));
        assertTrue(canonicalSetOrder(WideEntity.class, new LinkedHashMap<>()).isEmpty());

        // Every order of a mixed name set gives the reference order (fixed seed).
        final List<String> mixed = new ArrayList<>(
                List.of("beta", "ALPHA", "alpha", "zzz", "first_nm", "URL", "active", "count", "mid", "aaa", "Zeta", "zeta", "firstName"));
        final Random random = new Random(20261121L);

        for (int i = 0; i < 200; i++) {
            Collections.shuffle(mixed, random);
            assertOrderUnchanged(WideEntity.class, mixed);
        }

        // The places are those of the row's class: the same names for a class declaring them in another order.
        assertEquals(List.of("alpha", "mid", "zeta"),
                new ArrayList<>(canonicalSetOrder(OtherOrderEntity.class, rowOf(List.of("zeta", "mid", "alpha"))).keySet()));
        assertEquals(List.of("zeta", "alpha", "mid"), new ArrayList<>(canonicalSetOrder(WideEntity.class, rowOf(List.of("mid", "alpha", "zeta"))).keySet()));
        assertOrderUnchanged(OtherOrderEntity.class, List.of("zeta", "MID", "mid", "x", "alpha"));
    }

    /**
     * End to end: batch-update rows listing every property in reverse, and in property order, render the same CQL text.
     */
    @Test
    public void testBatchMapUpdateRowsRenderTheSameCqlInEveryOrder() {
        final List<String> names = List.of("zeta", "alpha", "firstName", "mid", "count", "URL", "active", "beta");
        final List<String> reversed = new ArrayList<>(names);
        Collections.reverse(reversed);

        final Map<String, Object> inOrder = rowOf(names);
        inOrder.put("id", 1L);
        final Map<String, Object> inReverse = new LinkedHashMap<>();
        inReverse.put("id", 2L);
        inReverse.putAll(rowOf(reversed));

        final SP first = executor.prepareBatchMapUpdateForTest(WideEntity.class, inOrder);
        final SP second = executor.prepareBatchMapUpdateForTest(WideEntity.class, inReverse);

        assertEquals(first.query(), second.query());
        assertEquals(List.of("v:zeta", "v:alpha", "v:firstName", "v:mid", "v:count", "v:URL", "v:active", "v:beta", 1L), first.parameters());
        assertEquals(List.of("v:zeta", "v:alpha", "v:firstName", "v:mid", "v:count", "v:URL", "v:active", "v:beta", 2L), second.parameters());
        assertTrue(
                first.query().indexOf("zeta") < first.query().indexOf("alpha") && first.query().indexOf("alpha") < first.query().indexOf("first_nm")
                        && first.query().indexOf("first_nm") < first.query().indexOf("mid") && first.query().indexOf("active") < first.query().indexOf("beta"),
                first.query());
    }
}
