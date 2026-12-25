/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.azure;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.azure.cosmos.CosmosContainer;
import com.azure.cosmos.CosmosException;
import com.azure.cosmos.models.CosmosItemRequestOptions;
import com.azure.cosmos.models.CosmosItemResponse;
import com.azure.cosmos.models.CosmosPatchItemRequestOptions;
import com.azure.cosmos.models.CosmosPatchOperations;
import com.azure.cosmos.models.PartitionKey;
import com.landawn.abacus.util.u.Optional;

/**
 * Point-read absence handling ({@code get}, {@code gett}), HTTP status/substatus propagation,
 * conditional read (HTTP 304) handling, and empty vs. blank item-ID validation.
 */
class CosmosReadResultTest {

    @Test
    @SuppressWarnings("unchecked")
    void getReturnsPresentOptionalForBothRequestOptionOverloads() {
        final CosmosContainer container = mock(CosmosContainer.class);
        final CosmosContainerExecutor executor = new CosmosContainerExecutor(container);
        final PartitionKey key = new PartitionKey("partition");
        final CosmosItemRequestOptions options = new CosmosItemRequestOptions();
        final CosmosItemResponse<String> response = mock(CosmosItemResponse.class);
        final String value = new String("body");
        when(response.getItem()).thenReturn(value);
        when(container.readItem("id", key, String.class)).thenReturn(response);
        when(container.readItem("id", key, options, String.class)).thenReturn(response);

        final Optional<String> withoutOptions = executor.get("id", key, String.class);
        final Optional<String> withOptions = executor.get("id", key, options, String.class);

        assertTrue(withoutOptions.isPresent());
        assertEquals(value, withoutOptions.get());
        assertSame(value, withoutOptions.get());
        assertTrue(withOptions.isPresent());
        assertSame(value, withOptions.get());
    }

    @Test
    @SuppressWarnings("unchecked")
    void gettReturnsBodyForBothRequestOptionOverloads() {
        final CosmosContainer container = mock(CosmosContainer.class);
        final CosmosContainerExecutor executor = new CosmosContainerExecutor(container);
        final PartitionKey key = new PartitionKey("partition");
        final CosmosItemRequestOptions options = new CosmosItemRequestOptions();
        final CosmosItemResponse<String> response = mock(CosmosItemResponse.class);
        final String value = new String("body");
        when(response.getItem()).thenReturn(value);
        when(container.readItem("id", key, String.class)).thenReturn(response);
        when(container.readItem("id", key, options, String.class)).thenReturn(response);

        assertSame(value, executor.gett("id", key, String.class));
        assertSame(value, executor.gett("id", key, options, String.class));
    }

    @ParameterizedTest
    @ValueSource(ints = { 404, 429, 500 })
    void onlyNotFoundIsConvertedToAbsentValue(final int status) {
        final CosmosContainer container = mock(CosmosContainer.class);
        final CosmosContainerExecutor executor = new CosmosContainerExecutor(container);
        final PartitionKey key = new PartitionKey("partition");
        final CosmosItemRequestOptions options = new CosmosItemRequestOptions();
        final CosmosException failure = mock(CosmosException.class);
        when(failure.getStatusCode()).thenReturn(status);
        when(container.readItem("id", key, String.class)).thenThrow(failure);
        when(container.readItem("id", key, options, String.class)).thenThrow(failure);

        if (status == 404) {
            assertTrue(executor.get("id", key, String.class).isEmpty());
            assertTrue(executor.get("id", key, options, String.class).isEmpty());
            assertNull(executor.gett("id", key, String.class));
            assertNull(executor.gett("id", key, options, String.class));
        } else {
            assertSame(failure, assertThrows(CosmosException.class, () -> executor.get("id", key, String.class)));
            assertSame(failure, assertThrows(CosmosException.class, () -> executor.get("id", key, options, String.class)));
            assertSame(failure, assertThrows(CosmosException.class, () -> executor.gett("id", key, String.class)));
            assertSame(failure, assertThrows(CosmosException.class, () -> executor.gett("id", key, options, String.class)));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = { 1002, 1003 })
    void notFoundWithNonZeroSubStatusPropagatesInsteadOfReturningAbsent(final int subStatus) {
        final CosmosContainer container = mock(CosmosContainer.class);
        final CosmosContainerExecutor executor = new CosmosContainerExecutor(container);
        final PartitionKey key = new PartitionKey("partition");
        final CosmosItemRequestOptions options = new CosmosItemRequestOptions();
        final CosmosException failure = mock(CosmosException.class);
        when(failure.getStatusCode()).thenReturn(404);
        when(failure.getSubStatusCode()).thenReturn(subStatus);
        when(container.readItem("id", key, String.class)).thenThrow(failure);
        when(container.readItem("id", key, options, String.class)).thenThrow(failure);

        assertSame(failure, assertThrows(CosmosException.class, () -> executor.gett("id", key, String.class)));
        assertSame(failure, assertThrows(CosmosException.class, () -> executor.get("id", key, String.class)));
        assertSame(failure, assertThrows(CosmosException.class, () -> executor.gett("id", key, options, String.class)));
        assertSame(failure, assertThrows(CosmosException.class, () -> executor.get("id", key, options, String.class)));
    }

    @Test
    @SuppressWarnings("unchecked")
    void conditionalReadNotModifiedWithNullBodyReturnsAbsent() {
        final CosmosContainer container = mock(CosmosContainer.class);
        final CosmosContainerExecutor executor = new CosmosContainerExecutor(container);
        final PartitionKey key = new PartitionKey("partition");
        final CosmosItemRequestOptions options = new CosmosItemRequestOptions().setIfNoneMatchETag("\"etag-1\"");
        final CosmosItemResponse<String> notModified = mock(CosmosItemResponse.class);
        when(notModified.getItem()).thenReturn(null);
        when(container.readItem("id", key, options, String.class)).thenReturn(notModified);

        assertNull(executor.gett("id", key, options, String.class));
        assertTrue(executor.get("id", key, options, String.class).isEmpty());
    }

    // An empty id addresses the item collection itself (.../colls/c/docs): reject before any SDK request is issued.
    @Test
    void emptyItemIdIsRejectedBeforeAnyRequestIsSent() {
        final CosmosContainer container = mock(CosmosContainer.class);
        final CosmosContainerExecutor executor = new CosmosContainerExecutor(container);
        final PartitionKey key = new PartitionKey("partition");
        final CosmosItemRequestOptions options = new CosmosItemRequestOptions();
        final CosmosPatchOperations patch = CosmosPatchOperations.create().set("/name", "x");

        assertThrows(IllegalArgumentException.class, () -> executor.get("", key, String.class));
        assertThrows(IllegalArgumentException.class, () -> executor.get("", key, options, String.class));
        assertThrows(IllegalArgumentException.class, () -> executor.gett("", key, String.class));
        assertThrows(IllegalArgumentException.class, () -> executor.gett("", key, options, String.class));
        assertThrows(IllegalArgumentException.class, () -> executor.readItem("", key, String.class));
        assertThrows(IllegalArgumentException.class, () -> executor.readItem("", key, options, String.class));
        assertThrows(IllegalArgumentException.class, () -> executor.replaceItem("", key, "item"));
        assertThrows(IllegalArgumentException.class, () -> executor.replaceItem("", key, "item", options));
        assertThrows(IllegalArgumentException.class, () -> executor.patchItem("", key, patch, String.class));
        assertThrows(IllegalArgumentException.class, () -> executor.patchItem("", key, patch, new CosmosPatchItemRequestOptions(), String.class));
        assertThrows(IllegalArgumentException.class, () -> executor.deleteItem("", key));
        assertThrows(IllegalArgumentException.class, () -> executor.deleteItem("", key, options));
        verifyNoInteractions(container);
    }

    // Only an empty id is rejected: a blank id is accepted by Cosmos DB and addresses that item.
    @Test
    @SuppressWarnings("unchecked")
    void blankItemIdIsPassedOn() {
        final CosmosContainer container = mock(CosmosContainer.class);
        final CosmosContainerExecutor executor = new CosmosContainerExecutor(container);
        final PartitionKey key = new PartitionKey("partition");
        final CosmosItemResponse<String> response = mock(CosmosItemResponse.class);
        final CosmosItemResponse<Object> deleted = mock(CosmosItemResponse.class);
        when(response.getItem()).thenReturn("body");
        when(container.readItem(" ", key, String.class)).thenReturn(response);
        when(container.deleteItem(" ", key, null)).thenReturn(deleted);

        assertSame("body", executor.get(" ", key, String.class).orElseNull());
        assertSame(deleted, executor.deleteItem(" ", key));
    }
}
