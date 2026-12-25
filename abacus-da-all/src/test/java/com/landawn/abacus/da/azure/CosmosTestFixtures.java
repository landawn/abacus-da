/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.azure;

import java.util.List;
import java.util.Map;

import com.landawn.abacus.annotation.Column;

/**
 * Shared fixture types used across multiple Cosmos DB unit test suites.
 */
final class CosmosTestFixtures {

    private CosmosTestFixtures() {
    }

    public static class Item {
        public String id;
    }

    public static class Shipment {
        public String id;
        @Column("m")
        public Map<String, Object> meta;
        public List<Item> items;
    }
}
