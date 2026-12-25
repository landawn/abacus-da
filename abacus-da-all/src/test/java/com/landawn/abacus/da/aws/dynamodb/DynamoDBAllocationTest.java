/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.aws.dynamodb;

import static com.landawn.abacus.da.AllocationAssertions.assertAllocationOverhead;
import static com.landawn.abacus.da.AllocationAssertions.assertLinearAllocation;
import static com.landawn.abacus.da.AllocationAssertions.assumeAllocationCountersAvailable;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Supplier;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.amazonaws.services.dynamodbv2.model.AttributeValue;
import com.landawn.abacus.util.N;

/**
 * Allocation contracts for DynamoDB CopyOnWriteArrayList conversions and unformatted recursive JSON decoding.
 */
public class DynamoDBAllocationTest {

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void topLevelCopyOnWriteListAvoidsQuadraticCopies(final boolean sdkV2) {
        final Supplier<Holder> small = copyOnWriteInput(512, sdkV2);
        final Supplier<Holder> large = copyOnWriteInput(2048, sdkV2);
        assertEquals(Collections.nCopies(512, "value"), small.get().getValues());
        assertEquals(Collections.nCopies(2048, "value"), large.get().getValues());
        assertLinearAllocation("DynamoDB " + (sdkV2 ? "v2" : "v1") + " CopyOnWriteArrayList<Object>", small, large);
    }

    @Test
    void copyOnWriteRowAllocationGrowsLinearlyWithAttributeCount() {
        final List<Map<String, AttributeValue>> small = List.of(row(512));
        final List<Map<String, AttributeValue>> large = List.of(row(2048));
        assertEquals(Collections.nCopies(2048, "value"), DynamoDBExecutor.toList(large, CopyOnWriteArrayList.class).getFirst());
        assertLinearAllocation("DynamoDB v1 CopyOnWriteArrayList rows", () -> DynamoDBExecutor.toList(small, CopyOnWriteArrayList.class),
                () -> DynamoDBExecutor.toList(large, CopyOnWriteArrayList.class));
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void unformattedGrowingGenericCyclesDoNotReparseSubtrees(final boolean sdkV2) {
        assumeAllocationCountersAvailable();
        for (final int depth : new int[] { 12, 48 }) {
            final String json = recursiveJson(depth);
            final String rootJson = "{\"leaves\":" + json + "}";
            final Supplier<Root> baseline = () -> N.fromJson(rootJson, Root.class);
            final Supplier<Root> mapped = reader(json, sdkV2);
            assertDepth(baseline.get(), depth);
            assertDepth(mapped.get(), depth);

            // Class initialization order can make these growing generic types collide in the shared JSON
            // metadata cache. Type comparisons then allocate even without repeated subtree parsing, so an
            // absolute linear-growth assertion is unreliable in a full suite. Compare the same typed payload
            // with direct JSON parsing; allow only a fixed 1 KiB for the outer DynamoDB item mapping.
            assertAllocationOverhead("DynamoDB " + (sdkV2 ? "v2" : "v1") + " unformatted recursive JSON at depth " + depth, baseline, mapped, 1024);
        }
    }

    private static Supplier<Holder> copyOnWriteInput(final int size, final boolean sdkV2) {
        if (sdkV2) {
            final var item = Map.of("values", software.amazon.awssdk.services.dynamodb.model.AttributeValue
                    .fromL(Collections.nCopies(size, software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("value"))));
            return () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(item, Holder.class);
        }
        final Map<String, AttributeValue> item = Map.of("values", new AttributeValue().withL(Collections.nCopies(size, new AttributeValue().withS("value"))));
        return () -> DynamoDBExecutor.toEntity(item, Holder.class);
    }

    private static Map<String, AttributeValue> row(final int size) {
        final Map<String, AttributeValue> item = new LinkedHashMap<>();
        for (int i = 0; i < size; i++) {
            item.put("column" + i, new AttributeValue().withS("value"));
        }
        return item;
    }

    private static String recursiveJson(final int depth) {
        String node = "null";
        for (int i = depth - 1; i >= 0; i--) {
            node = "{\"index\":" + i + ",\"child\":" + node + "}";
        }
        return "[" + node + "]";
    }

    private static Supplier<Root> reader(final String json, final boolean sdkV2) {
        if (sdkV2) {
            final var item = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(Map.of("leaves", json));
            return () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(item, Root.class);
        }
        final var item = DynamoDBExecutor.toItem(Map.of("leaves", json));
        return () -> DynamoDBExecutor.toEntity(item, Root.class);
    }

    private static void assertDepth(final Root root, final int expected) {
        int count = 0;
        for (Growing<?> node = root.leaves.get(0); node != null; node = node.child) {
            assertEquals(count++, node.index);
        }
        assertEquals(expected, count);
    }

    public static class Holder {
        private CopyOnWriteArrayList<Object> values;

        public CopyOnWriteArrayList<Object> getValues() {
            return values;
        }

        public void setValues(final CopyOnWriteArrayList<Object> value) {
            values = value;
        }
    }

    public static class Root {
        public List<Growing<Long>> leaves;
    }

    public static class Growing<T> {
        public int index;
        public T value;
        public Growing<List<T>> child;
    }
}
