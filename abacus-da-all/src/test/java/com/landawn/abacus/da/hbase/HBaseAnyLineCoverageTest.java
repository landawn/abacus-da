/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.TreeMap;

import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Increment;
import org.apache.hadoop.hbase.client.Scan;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;

import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.util.ClassUtil;

import lombok.AllArgsConstructor;
import lombok.Data;

public class HBaseAnyLineCoverageTest extends MockitoTestBase {

    // HBase 2.6 rejects invalid bounds directly. Simulate the checked failure allowed by the driver API.
    @Test
    public void getPreservesTimeRangeFailure() throws IOException {
        final Get get = mock(Get.class);
        final IOException failure = new IOException("get range");
        when(get.setTimeRange(10, 20)).thenThrow(failure);

        final AnyGet request = AnyGet.of(get);
        assertSame(failure, assertThrows(IllegalArgumentException.class, () -> request.setTimeRange(10, 20)).getCause());
    }

    @Test
    public void scanPreservesTimeRangeFailure() throws IOException {
        final Scan scan = mock(Scan.class);
        final IOException failure = new IOException("scan range");
        when(scan.setTimeRange(10, 20)).thenThrow(failure);

        final AnyScan request = AnyScan.of(scan);
        assertSame(failure, assertThrows(IllegalArgumentException.class, () -> request.setTimeRange(10, 20)).getCause());
    }

    @Test
    public void incrementPreservesTimeRangeFailure() {
        final IOException failure = new IOException("increment range");
        // AnyIncrement always constructs its own Increment, even when the caller supplies one.
        try (MockedConstruction<Increment> ignored = mockConstruction(Increment.class,
                (increment, context) -> when(increment.setTimeRange(10, 20)).thenThrow(failure))) {
            final AnyIncrement request = AnyIncrement.of("row");
            assertSame(failure, assertThrows(IllegalArgumentException.class, () -> request.setTimeRange(10, 20)).getCause());
        }
    }

    @Test
    public void deleteForwardsTtlAndValidatesTheDriverRowBeforeAddingAFamily() {
        // The real Delete rejects every TTL. Check the argument forwarded by the fluent override independently.
        try (MockedConstruction<Delete> deletes = mockConstruction(Delete.class)) {
            final AnyDelete request = AnyDelete.of("row");
            final Delete driver = deletes.constructed().getFirst();
            assertSame(request, request.setTTL(500));
            verify(driver).setTTL(500);

            when(driver.getFamilyCellMap()).thenReturn(new TreeMap<>());
            when(driver.getRow()).thenReturn(null);
            final byte[] family = { 1 };
            assertEquals("Row is null", assertThrows(IllegalArgumentException.class, () -> request.addFamily(family, 10)).getMessage());
            verify(driver, never()).addFamily(family, 10);
        }
    }

    @Test
    public void createRejectsEntityWithoutRowKey() {
        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> AnyPut.create(new NoRowKeyEntity("label")));

        assertEquals("Row key property is required to create AnyPut instance. But no row key property found in class: "
                + ClassUtil.getCanonicalClassName(NoRowKeyEntity.class), ex.getMessage());
    }

    @Data
    @AllArgsConstructor
    public static class NoRowKeyEntity {
        private String label;
    }
}
