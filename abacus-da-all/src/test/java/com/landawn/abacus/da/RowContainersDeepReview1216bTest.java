/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da;

import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

/** Review round 2026-12-16b: the documented exception for a class without a matching factory. */
class RowContainersDeepReview1216bTest {

    @Test
    void aClassOfTheWrongKindIsAnIllegalArgumentAsDocumented() {
        // asSubclass threw a ClassCastException; the Javadoc promises IllegalArgumentException
        for (final Class<?> type : List.of(String.class, Map.class)) {
            assertThrows(IllegalArgumentException.class, () -> RowContainers.newCollection(type, 2), type.getName());
            assertThrows(IllegalArgumentException.class, () -> RowContainers.newSizedCollection(type, 2), type.getName());
        }
        for (final Class<?> type : List.of(String.class, List.class)) {
            assertThrows(IllegalArgumentException.class, () -> RowContainers.mapFactory(type), type.getName());
        }
    }
}
