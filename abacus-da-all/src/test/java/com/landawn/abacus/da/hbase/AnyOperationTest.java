/*
 * Copyright (c) 2025, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;

import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Operation;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.da.TestBase;

/**
 * Unit tests for the abstract base class {@link AnyOperation}.
 * Covers constructor validation and inherited metadata-introspection methods
 * ({@code getFingerprint}, {@code toMap}, {@code toJson}, {@code toString}).
 */
public class AnyOperationTest extends TestBase {

    // Constructor

    @Test
    public void testConstructor_nonNullOperation_succeeds() {
        Get g = new Get(Bytes.toBytes("row"));
        TestOperation op = new TestOperation(g);
        assertNotNull(op);
        assertNotNull(op.toMap());
    }

    @Test
    public void testConstructor_nullOperation_throws() {
        assertThrows(IllegalArgumentException.class, () -> new TestOperation(null));
    }

    // getFingerprint

    @Test
    public void testGetFingerprint_emptyOperation_returnsNonNullMap() {
        AnyGet get = AnyGet.of("row");
        Map<String, Object> fp = get.getFingerprint();
        assertNotNull(fp);
    }

    @Test
    public void testGetFingerprint_withFamily_containsEntries() {
        AnyGet get = AnyGet.of("row").addFamily("cf");
        Map<String, Object> fp = get.getFingerprint();
        assertNotNull(fp);
        assertTrue(fp.size() > 0);
    }

    // toMap

    @Test
    public void testToMap_containsRowKey() {
        AnyGet get = AnyGet.of("the-row");
        Map<String, Object> map = get.toMap();
        assertNotNull(map);
        assertTrue(map.containsKey("row"));
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, 1, Integer.MAX_VALUE })
    public void testToMap_withMaxCols_returnsNonNullMap(final int maxCols) {
        AnyGet get = AnyGet.of("row").addColumn("cf", "q1").addColumn("cf", "q2");
        Map<String, Object> map = get.toMap(maxCols);
        assertNotNull(map);
    }

    // toJson

    @Test
    public void testToJson_emptyOperation_returnsNonEmptyString() {
        AnyGet get = AnyGet.of("row");
        String json = get.toJson();
        assertNotNull(json);
        assertTrue(json.length() > 0);
    }

    @Test
    public void testToJson_withColumn_isValidJsonShape() {
        AnyGet get = AnyGet.of("row").addColumn("cf", "q");
        String json = get.toJson();
        assertNotNull(json);
        assertTrue(json.trim().startsWith("{"));
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, 1, Integer.MAX_VALUE })
    public void testToJson_withMaxCols_returnsNonEmptyString(final int maxCols) {
        AnyGet get = AnyGet.of("row").addColumn("cf", "q1").addColumn("cf", "q2");
        String json = get.toJson(maxCols);
        assertNotNull(json);
        assertTrue(json.length() > 0);
    }

    // toString

    @Test
    public void testToString_returnsNonEmpty() {
        AnyGet get = AnyGet.of("row");
        String s = get.toString();
        assertNotNull(s);
        assertTrue(s.length() > 0);
    }

    @Test
    public void testToString_matchesUnderlyingOperationToString() {
        Get g = new Get(Bytes.toBytes("row"));
        TestOperation op = new TestOperation(g);
        assertEquals(g.toString(), op.toString());
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, 1, Integer.MAX_VALUE })
    public void testToString_withMaxCols_returnsNonEmpty(final int maxCols) {
        AnyGet get = AnyGet.of("row").addColumn("cf", "q1").addColumn("cf", "q2");
        String s = get.toString(maxCols);
        assertNotNull(s);
        assertTrue(s.length() > 0);
    }

    // Fixtures

    private static final class TestOperation extends AnyOperation<TestOperation> {
        protected TestOperation(final Operation op) {
            super(op);
        }
    }
}
