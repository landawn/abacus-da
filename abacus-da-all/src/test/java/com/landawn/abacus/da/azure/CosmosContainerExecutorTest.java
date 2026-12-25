/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.azure;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;

import com.azure.cosmos.CosmosContainer;
import com.azure.cosmos.CosmosException;
import com.azure.cosmos.models.CosmosItemIdentity;
import com.azure.cosmos.models.CosmosItemRequestOptions;
import com.azure.cosmos.models.CosmosItemResponse;
import com.azure.cosmos.models.CosmosPatchItemRequestOptions;
import com.azure.cosmos.models.CosmosPatchOperations;
import com.azure.cosmos.models.CosmosQueryRequestOptions;
import com.azure.cosmos.models.FeedResponse;
import com.azure.cosmos.models.ModelBridgeInternal;
import com.azure.cosmos.models.PartitionKey;
import com.azure.cosmos.models.SqlQuerySpec;
import com.azure.cosmos.util.CosmosPagedIterable;
import com.azure.cosmos.util.UtilBridgeInternal;
import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.da.QueryBuilderLeakAssertions;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.stream.Stream;

import reactor.core.publisher.Flux;

/**
 * Core unit tests for {@link CosmosContainerExecutor}: construction, mutations, point and partition
 * reads, query and streaming execution, demand-driven pagination lifecycle, and SQL builder leak guards.
 */
public class CosmosContainerExecutorTest extends MockitoTestBase {

    private static final List<NamingPolicy> POLICIES = List.of(NamingPolicy.CAMEL_CASE, NamingPolicy.SNAKE_CASE, NamingPolicy.SCREAMING_SNAKE_CASE);

    @Mock
    private CosmosContainer mockCosmosContainer;

    @Mock
    private CosmosItemResponse<TestItem> mockItemResponse;

    @Mock
    private CosmosItemResponse<Object> mockObjectItemResponse;

    @Mock
    private CosmosPagedIterable<TestItem> mockPagedIterable;

    @Mock
    private FeedResponse<TestItem> mockFeedResponse;

    private CosmosContainerExecutor executor;
    private TestItem testItem;
    private PartitionKey partitionKey;
    private CosmosItemRequestOptions itemRequestOptions;
    private CosmosPatchItemRequestOptions patchRequestOptions;
    private CosmosQueryRequestOptions queryRequestOptions;

    private final AtomicInteger fetchedPages = new AtomicInteger();
    private final AtomicInteger cancellations = new AtomicInteger();

    @BeforeEach
    public void setUp() {
        executor = new CosmosContainerExecutor(mockCosmosContainer);
        testItem = new TestItem("id1", "name1");
        partitionKey = new PartitionKey("partitionKey1");
        itemRequestOptions = new CosmosItemRequestOptions();
        patchRequestOptions = new CosmosPatchItemRequestOptions();
        queryRequestOptions = new CosmosQueryRequestOptions();
        fetchedPages.set(0);
        cancellations.set(0);
    }

    // ---- Construction and configuration ----

    @Test
    public void constructorWithContainerUsesDefaultSnakeCasePolicy() {
        final CosmosContainerExecutor created = new CosmosContainerExecutor(mockCosmosContainer);
        assertNotNull(created);
        assertSame(mockCosmosContainer, created.cosmosContainer());
        assertEquals(NamingPolicy.SNAKE_CASE, created.namingPolicy());
    }

    @ParameterizedTest
    @EnumSource(value = NamingPolicy.class, names = { "SNAKE_CASE", "SCREAMING_SNAKE_CASE", "CAMEL_CASE" })
    public void constructorWithContainerAndNamingPolicy(final NamingPolicy policy) {
        final CosmosContainerExecutor created = new CosmosContainerExecutor(mockCosmosContainer, policy);
        assertNotNull(created);
        assertSame(mockCosmosContainer, created.cosmosContainer());
        assertEquals(policy, created.namingPolicy());
    }

    @Test
    public void constructorRejectsNullOrUnsupportedArguments() {
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> new CosmosContainerExecutor(null)),
                () -> assertThrows(IllegalArgumentException.class, () -> new CosmosContainerExecutor(null, NamingPolicy.SNAKE_CASE)),
                () -> assertThrows(IllegalArgumentException.class, () -> new CosmosContainerExecutor(mockCosmosContainer, null)),
                () -> assertThrows(IllegalArgumentException.class, () -> new CosmosContainerExecutor(mockCosmosContainer, NamingPolicy.NO_CHANGE)));
    }

    // ---- Write and mutation operations ----

    @Test
    public void createItemDelegatesAcrossAllOverloads() {
        when(mockCosmosContainer.createItem(testItem)).thenReturn(mockItemResponse);
        when(mockCosmosContainer.createItem(testItem, itemRequestOptions)).thenReturn(mockItemResponse);
        when(mockCosmosContainer.createItem(testItem, partitionKey, itemRequestOptions)).thenReturn(mockItemResponse);

        assertSame(mockItemResponse, executor.createItem(testItem));
        assertSame(mockItemResponse, executor.createItem(testItem, itemRequestOptions));
        assertSame(mockItemResponse, executor.createItem(testItem, partitionKey, itemRequestOptions));

        verify(mockCosmosContainer).createItem(testItem);
        verify(mockCosmosContainer).createItem(testItem, itemRequestOptions);
        verify(mockCosmosContainer).createItem(testItem, partitionKey, itemRequestOptions);
    }

    @Test
    public void upsertItemDelegatesAcrossAllOverloads() {
        when(mockCosmosContainer.upsertItem(testItem)).thenReturn(mockItemResponse);
        when(mockCosmosContainer.upsertItem(testItem, itemRequestOptions)).thenReturn(mockItemResponse);
        when(mockCosmosContainer.upsertItem(testItem, partitionKey, itemRequestOptions)).thenReturn(mockItemResponse);

        assertSame(mockItemResponse, executor.upsertItem(testItem));
        assertSame(mockItemResponse, executor.upsertItem(testItem, itemRequestOptions));
        assertSame(mockItemResponse, executor.upsertItem(testItem, partitionKey, itemRequestOptions));

        verify(mockCosmosContainer).upsertItem(testItem);
        verify(mockCosmosContainer).upsertItem(testItem, itemRequestOptions);
        verify(mockCosmosContainer).upsertItem(testItem, partitionKey, itemRequestOptions);
    }

    @Test
    public void createAndUpsertRejectNullItem() {
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> executor.createItem(null)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.createItem(null, partitionKey, itemRequestOptions)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.createItem(null, itemRequestOptions)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.upsertItem(null)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.upsertItem(null, partitionKey, itemRequestOptions)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.upsertItem(null, itemRequestOptions)));
        verifyNoInteractions(mockCosmosContainer);
    }

    @Test
    public void replaceItemDelegatesWithAndWithoutOptions() {
        final String oldItemId = "oldId";
        when(mockCosmosContainer.replaceItem(testItem, oldItemId, partitionKey, null)).thenReturn(mockItemResponse);
        when(mockCosmosContainer.replaceItem(testItem, oldItemId, partitionKey, itemRequestOptions)).thenReturn(mockItemResponse);

        assertSame(mockItemResponse, executor.replaceItem(oldItemId, partitionKey, testItem));
        assertSame(mockItemResponse, executor.replaceItem(oldItemId, partitionKey, testItem, itemRequestOptions));

        verify(mockCosmosContainer).replaceItem(testItem, oldItemId, partitionKey, null);
        verify(mockCosmosContainer).replaceItem(testItem, oldItemId, partitionKey, itemRequestOptions);
    }

    @Test
    public void patchItemDelegatesWithAndWithoutOptions() {
        final String itemId = "itemId";
        final CosmosPatchOperations patchOperations = CosmosPatchOperations.create();
        when(mockCosmosContainer.patchItem(itemId, partitionKey, patchOperations, TestItem.class)).thenReturn(mockItemResponse);
        when(mockCosmosContainer.patchItem(itemId, partitionKey, patchOperations, patchRequestOptions, TestItem.class)).thenReturn(mockItemResponse);

        assertSame(mockItemResponse, executor.patchItem(itemId, partitionKey, patchOperations, TestItem.class));
        assertSame(mockItemResponse, executor.patchItem(itemId, partitionKey, patchOperations, patchRequestOptions, TestItem.class));

        verify(mockCosmosContainer).patchItem(itemId, partitionKey, patchOperations, TestItem.class);
        verify(mockCosmosContainer).patchItem(itemId, partitionKey, patchOperations, patchRequestOptions, TestItem.class);
    }

    @Test
    public void replaceAndPatchRejectNullArguments() {
        final CosmosPatchOperations patchOperations = CosmosPatchOperations.create();

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> executor.replaceItem(null, partitionKey, testItem)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.replaceItem("id1", partitionKey, null)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.replaceItem(null, partitionKey, testItem, itemRequestOptions)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.replaceItem("id1", partitionKey, null, itemRequestOptions)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.patchItem(null, partitionKey, patchOperations, TestItem.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.patchItem("id1", null, patchOperations, TestItem.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.patchItem("id1", partitionKey, null, TestItem.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.patchItem("id1", partitionKey, patchOperations, (Class<TestItem>) null)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> executor.patchItem(null, partitionKey, patchOperations, patchRequestOptions, TestItem.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.patchItem("id1", null, patchOperations, patchRequestOptions, TestItem.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.patchItem("id1", partitionKey, null, patchRequestOptions, TestItem.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> executor.patchItem("id1", partitionKey, patchOperations, patchRequestOptions, (Class<TestItem>) null)));
        verifyNoInteractions(mockCosmosContainer);
    }

    @Test
    public void deleteItemDelegatesAcrossAllOverloads() {
        final String itemId = "itemId";
        when(mockCosmosContainer.deleteItem(testItem, null)).thenReturn(mockObjectItemResponse);
        when(mockCosmosContainer.deleteItem(testItem, itemRequestOptions)).thenReturn(mockObjectItemResponse);
        when(mockCosmosContainer.deleteItem(itemId, partitionKey, null)).thenReturn(mockObjectItemResponse);
        when(mockCosmosContainer.deleteItem(itemId, partitionKey, itemRequestOptions)).thenReturn(mockObjectItemResponse);

        assertSame(mockObjectItemResponse, executor.deleteItem(testItem));
        assertSame(mockObjectItemResponse, executor.deleteItem(testItem, itemRequestOptions));
        assertSame(mockObjectItemResponse, executor.deleteItem(itemId, partitionKey));
        assertSame(mockObjectItemResponse, executor.deleteItem(itemId, partitionKey, itemRequestOptions));

        verify(mockCosmosContainer).deleteItem(testItem, null);
        verify(mockCosmosContainer).deleteItem(testItem, itemRequestOptions);
        verify(mockCosmosContainer).deleteItem(itemId, partitionKey, null);
        verify(mockCosmosContainer).deleteItem(itemId, partitionKey, itemRequestOptions);
    }

    @Test
    public void deleteAllItemsByPartitionKeyDelegatesWithAndWithoutOptions() {
        when(mockCosmosContainer.deleteAllItemsByPartitionKey(partitionKey, null)).thenReturn(mockObjectItemResponse);
        when(mockCosmosContainer.deleteAllItemsByPartitionKey(partitionKey, itemRequestOptions)).thenReturn(mockObjectItemResponse);

        assertSame(mockObjectItemResponse, executor.deleteAllItemsByPartitionKey(partitionKey));
        assertSame(mockObjectItemResponse, executor.deleteAllItemsByPartitionKey(partitionKey, itemRequestOptions));

        verify(mockCosmosContainer).deleteAllItemsByPartitionKey(partitionKey, null);
        verify(mockCosmosContainer).deleteAllItemsByPartitionKey(partitionKey, itemRequestOptions);
    }

    @Test
    public void deleteRejectsNullArguments() {
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> executor.deleteItem((Object) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.deleteItem((Object) null, itemRequestOptions)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.deleteItem(null, partitionKey)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.deleteItem("id1", (PartitionKey) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.deleteItem(null, partitionKey, itemRequestOptions)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.deleteItem("id1", null, itemRequestOptions)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.deleteAllItemsByPartitionKey(null)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.deleteAllItemsByPartitionKey(null, itemRequestOptions)));
        verifyNoInteractions(mockCosmosContainer);
    }

    // ---- Point reads and partition reads ----

    @Test
    public void getAndGettRejectNullItemId() {
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> executor.get(null, partitionKey, TestItem.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.get(null, partitionKey, itemRequestOptions, TestItem.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.gett(null, partitionKey, TestItem.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.gett(null, partitionKey, itemRequestOptions, TestItem.class)));
        verifyNoInteractions(mockCosmosContainer);
    }

    @Test
    public void readItemDelegatesWithAndWithoutOptions() {
        final String itemId = "itemId";
        when(mockCosmosContainer.readItem(itemId, partitionKey, TestItem.class)).thenReturn(mockItemResponse);
        when(mockCosmosContainer.readItem(itemId, partitionKey, itemRequestOptions, TestItem.class)).thenReturn(mockItemResponse);

        assertSame(mockItemResponse, executor.readItem(itemId, partitionKey, TestItem.class));
        assertSame(mockItemResponse, executor.readItem(itemId, partitionKey, itemRequestOptions, TestItem.class));

        verify(mockCosmosContainer).readItem(itemId, partitionKey, TestItem.class);
        verify(mockCosmosContainer).readItem(itemId, partitionKey, itemRequestOptions, TestItem.class);
    }

    @Test
    public void readItemRejectsNullArguments() {
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> executor.readItem(null, partitionKey, TestItem.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.readItem("id1", null, TestItem.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.readItem("id1", partitionKey, (Class<TestItem>) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.readItem(null, partitionKey, itemRequestOptions, TestItem.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.readItem("id1", null, itemRequestOptions, TestItem.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.readItem("id1", partitionKey, itemRequestOptions, (Class<TestItem>) null)));
        verifyNoInteractions(mockCosmosContainer);
    }

    @Test
    public void readManyDelegatesWithAndWithoutSessionToken() {
        final List<CosmosItemIdentity> itemIdentityList = Arrays.asList(new CosmosItemIdentity(partitionKey, "id1"),
                new CosmosItemIdentity(partitionKey, "id2"));
        final String sessionToken = "sessionToken";
        when(mockCosmosContainer.readMany(itemIdentityList, TestItem.class)).thenReturn(mockFeedResponse);
        when(mockCosmosContainer.readMany(itemIdentityList, sessionToken, TestItem.class)).thenReturn(mockFeedResponse);

        assertSame(mockFeedResponse, executor.readMany(itemIdentityList, TestItem.class));
        assertSame(mockFeedResponse, executor.readMany(itemIdentityList, sessionToken, TestItem.class));

        verify(mockCosmosContainer).readMany(itemIdentityList, TestItem.class);
        verify(mockCosmosContainer).readMany(itemIdentityList, sessionToken, TestItem.class);
    }

    @Test
    public void readManyRejectsNullArgumentsAndNullIdentityElement() {
        final List<CosmosItemIdentity> withNull = Arrays.asList(new CosmosItemIdentity(partitionKey, "id1"), null);

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> executor.readMany(null, TestItem.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.readMany(List.<CosmosItemIdentity> of(), (Class<TestItem>) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.readMany(null, "sessionToken", TestItem.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> executor.readMany(List.<CosmosItemIdentity> of(), "sessionToken", (Class<TestItem>) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.readMany(withNull, TestItem.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.readMany(withNull, "session-1", TestItem.class)));
        verifyNoInteractions(mockCosmosContainer);
    }

    @Test
    public void readAllItemsDelegatesWithAndWithoutOptions() {
        when(mockCosmosContainer.readAllItems(partitionKey, TestItem.class)).thenReturn(mockPagedIterable);
        when(mockCosmosContainer.readAllItems(partitionKey, queryRequestOptions, TestItem.class)).thenReturn(mockPagedIterable);

        assertSame(mockPagedIterable, executor.readAllItems(partitionKey, TestItem.class));
        assertSame(mockPagedIterable, executor.readAllItems(partitionKey, queryRequestOptions, TestItem.class));

        verify(mockCosmosContainer).readAllItems(partitionKey, TestItem.class);
        verify(mockCosmosContainer).readAllItems(partitionKey, queryRequestOptions, TestItem.class);
    }

    @Test
    public void streamAllItemsStreamsItemsWithAndWithoutOptions() {
        final List<TestItem> items = Arrays.asList(new TestItem("1", "Item1"), new TestItem("2", "Item2"));
        when(mockCosmosContainer.readAllItems(partitionKey, TestItem.class)).thenReturn(mockPagedIterable);
        when(mockCosmosContainer.readAllItems(partitionKey, queryRequestOptions, TestItem.class)).thenReturn(mockPagedIterable);
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.onePage(items));

        final List<TestItem> withoutOptions = executor.streamAllItems(partitionKey, TestItem.class).toList();
        final List<TestItem> withOptions = executor.streamAllItems(partitionKey, queryRequestOptions, TestItem.class).toList();

        assertEquals(2, withoutOptions.size());
        assertEquals("1", withoutOptions.get(0).id);
        assertEquals(2, withOptions.size());
        assertEquals("1", withOptions.get(0).id);
        verify(mockCosmosContainer).readAllItems(partitionKey, TestItem.class);
        verify(mockCosmosContainer).readAllItems(partitionKey, queryRequestOptions, TestItem.class);
    }

    @Test
    public void readAllAndStreamAllItemsRejectNullArguments() {
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> executor.readAllItems(null, TestItem.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.readAllItems(partitionKey, (Class<TestItem>) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.readAllItems(null, queryRequestOptions, TestItem.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.readAllItems(partitionKey, queryRequestOptions, (Class<TestItem>) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.streamAllItems(null, TestItem.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.streamAllItems(partitionKey, (Class<TestItem>) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.streamAllItems(null, queryRequestOptions, TestItem.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.streamAllItems(partitionKey, queryRequestOptions, (Class<TestItem>) null)));
        verifyNoInteractions(mockCosmosContainer);
    }

    // ---- Query and streaming execution ----

    @Test
    public void queryItemsDelegatesAcrossStringAndSqlQuerySpecOverloads() {
        final String query = "SELECT * FROM c WHERE c.id = 'id1'";
        final SqlQuerySpec querySpec = new SqlQuerySpec("SELECT * FROM c WHERE c.id = @id");
        when(mockCosmosContainer.queryItems(query, null, TestItem.class)).thenReturn(mockPagedIterable);
        when(mockCosmosContainer.queryItems(query, queryRequestOptions, TestItem.class)).thenReturn(mockPagedIterable);
        when(mockCosmosContainer.queryItems(querySpec, null, TestItem.class)).thenReturn(mockPagedIterable);
        when(mockCosmosContainer.queryItems(querySpec, queryRequestOptions, TestItem.class)).thenReturn(mockPagedIterable);

        assertSame(mockPagedIterable, executor.queryItems(query, TestItem.class));
        assertSame(mockPagedIterable, executor.queryItems(query, queryRequestOptions, TestItem.class));
        assertSame(mockPagedIterable, executor.queryItems(querySpec, TestItem.class));
        assertSame(mockPagedIterable, executor.queryItems(querySpec, queryRequestOptions, TestItem.class));

        verify(mockCosmosContainer).queryItems(query, null, TestItem.class);
        verify(mockCosmosContainer).queryItems(query, queryRequestOptions, TestItem.class);
        verify(mockCosmosContainer).queryItems(querySpec, null, TestItem.class);
        verify(mockCosmosContainer).queryItems(querySpec, queryRequestOptions, TestItem.class);
    }

    @Test
    public void streamItemsDelegatesAcrossStringAndSqlQuerySpecOverloads() {
        final String query = "SELECT * FROM c";
        final SqlQuerySpec querySpec = new SqlQuerySpec("SELECT * FROM c");
        final List<TestItem> items = Arrays.asList(new TestItem("1", "Item1"), new TestItem("2", "Item2"));
        when(mockCosmosContainer.queryItems(query, null, TestItem.class)).thenReturn(mockPagedIterable);
        when(mockCosmosContainer.queryItems(query, queryRequestOptions, TestItem.class)).thenReturn(mockPagedIterable);
        when(mockCosmosContainer.queryItems(querySpec, null, TestItem.class)).thenReturn(mockPagedIterable);
        when(mockCosmosContainer.queryItems(querySpec, queryRequestOptions, TestItem.class)).thenReturn(mockPagedIterable);
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.onePage(items));

        assertEquals(2, executor.streamItems(query, TestItem.class).toList().size());
        assertEquals(2, executor.streamItems(query, queryRequestOptions, TestItem.class).toList().size());
        assertEquals(2, executor.streamItems(querySpec, TestItem.class).toList().size());
        assertEquals(2, executor.streamItems(querySpec, queryRequestOptions, TestItem.class).toList().size());

        verify(mockCosmosContainer).queryItems(query, null, TestItem.class);
        verify(mockCosmosContainer).queryItems(query, queryRequestOptions, TestItem.class);
        verify(mockCosmosContainer).queryItems(querySpec, null, TestItem.class);
        verify(mockCosmosContainer).queryItems(querySpec, queryRequestOptions, TestItem.class);
    }

    @Test
    public void queryAndStreamItemsRejectNullAndBlankArguments() {
        final SqlQuerySpec spec = new SqlQuerySpec("SELECT * FROM c");

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> executor.queryItems((String) null, TestItem.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.queryItems("SELECT * FROM c", (Class<TestItem>) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.queryItems((SqlQuerySpec) null, TestItem.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.queryItems(spec, (Class<TestItem>) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.streamItems((String) null, TestItem.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.streamItems("SELECT * FROM c", (Class<TestItem>) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.streamItems((SqlQuerySpec) null, TestItem.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.streamItems(spec, (Class<TestItem>) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.queryItems(" \t", TestItem.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.streamItems("\n", TestItem.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.queryItems(new SqlQuerySpec("  "), TestItem.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.streamItems(new SqlQuerySpec("\t"), TestItem.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.streamItems(List.of("id"), null, (Class<TestItem>) null)));
        verifyNoInteractions(mockCosmosContainer);
    }

    @ParameterizedTest
    @EnumSource(value = NamingPolicy.class, names = { "SNAKE_CASE", "SCREAMING_SNAKE_CASE", "CAMEL_CASE" })
    public void streamItemsWithConditionAndSelectSupportsEveryNamingPolicy(final NamingPolicy policy) {
        final CosmosContainerExecutor executorWithPolicy = new CosmosContainerExecutor(mockCosmosContainer, policy);
        final List<TestItem> items = Arrays.asList(new TestItem("1", "Item1"), new TestItem("2", "Item2"));
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.onePage(items));
        when(mockCosmosContainer.queryItems(any(SqlQuerySpec.class), any(), eq(TestItem.class))).thenReturn(mockPagedIterable);

        assertEquals(2, executorWithPolicy.streamItems(Filters.eq("id", "1"), TestItem.class).toList().size());
        assertEquals(2, executorWithPolicy.streamItems(List.of("id"), Filters.eq("id", "1"), TestItem.class).toList().size());
    }

    @Test
    public void streamItemsWithConditionAndSelectOptionsOverloads() {
        final List<TestItem> items = Arrays.asList(new TestItem("1", "Item1"), new TestItem("2", "Item2"));
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.onePage(items));
        when(mockCosmosContainer.queryItems(any(SqlQuerySpec.class), eq(queryRequestOptions), eq(TestItem.class))).thenReturn(mockPagedIterable);

        assertEquals(2, executor.streamItems(Filters.eq("id", "1"), queryRequestOptions, TestItem.class).toList().size());
        assertEquals(2, executor.streamItems(List.of("id", "name"), Filters.eq("id", "1"), queryRequestOptions, TestItem.class).toList().size());
    }

    @Test
    public void streamItemsWithEmptySelectPropsOrNullCondition() {
        final List<TestItem> items = Arrays.asList(new TestItem("1", "Item1"), new TestItem("2", "Item2"));
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.onePage(items));
        when(mockCosmosContainer.queryItems(any(SqlQuerySpec.class), any(), eq(TestItem.class))).thenReturn(mockPagedIterable);

        assertEquals(2, executor.streamItems(List.of(), Filters.eq("id", "1"), TestItem.class).toList().size());
        assertEquals(2, executor.streamItems((Collection<String>) null, null, TestItem.class).toList().size());
    }

    @Test
    public void streamItemsWithConditionAndSelectGeneratesAliasQualifiedCosmosSql() {
        final List<TestItem> items = List.of(new TestItem("1", "Item1"));
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.onePage(items));
        final ArgumentCaptor<SqlQuerySpec> specCaptor = ArgumentCaptor.forClass(SqlQuerySpec.class);
        when(mockCosmosContainer.queryItems(specCaptor.capture(), any(), eq(TestItem.class))).thenReturn(mockPagedIterable);

        executor.streamItems(Filters.and(Filters.eq("id", "1"), Filters.eq("name", "a")), TestItem.class).toList();
        executor.streamItems(List.of("id", "name"), Filters.eq("id", "1"), TestItem.class).toList();

        final SqlQuerySpec whereSpec = specCaptor.getAllValues().get(0);
        assertEquals("SELECT * FROM test_item c WHERE (c.id = @p0) AND (c.name = @p1)", whereSpec.getQueryText());
        assertEquals(2, whereSpec.getParameters().size());
        assertEquals("@p0", whereSpec.getParameters().get(0).getName());
        assertEquals("1", whereSpec.getParameters().get(0).getValue(String.class));
        assertEquals("@p1", whereSpec.getParameters().get(1).getName());
        assertEquals("a", whereSpec.getParameters().get(1).getValue(String.class));

        final SqlQuerySpec selectSpec = specCaptor.getAllValues().get(1);
        assertEquals("SELECT VALUE { \"id\": c.id, \"name\": c.name } FROM test_item c WHERE c.id = @p0", selectSpec.getQueryText());
    }

    @Test
    public void streamItemsWithSetRangeAndPatternConditionsUseNumberedCosmosParameters() {
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.noPages());
        final ArgumentCaptor<SqlQuerySpec> specCaptor = ArgumentCaptor.forClass(SqlQuerySpec.class);
        when(mockCosmosContainer.queryItems(specCaptor.capture(), any(), eq(TestItem.class))).thenReturn(mockPagedIterable);

        executor.streamItems(Filters.or(Filters.in("name", List.of("a", "b")), Filters.between("id", "1", "5")), TestItem.class).toList();
        executor.streamItems(Filters.and(Filters.notIn("name", List.of("a", "b")), Filters.notLike("id", "x%")), TestItem.class).toList();
        executor.streamItems(Filters.not(Filters.like("name", "a%")), TestItem.class).toList();
        executor.streamItems(List.of("id"), Filters.and(Filters.isNull("name"), Filters.ne("id", "1")), TestItem.class).toList();

        final List<SqlQuerySpec> specs = specCaptor.getAllValues();
        assertEquals(4, specs.size());

        assertEquals("SELECT * FROM test_item c WHERE (c.name IN (@p0, @p1)) OR (c.id BETWEEN @p2 AND @p3)", specs.get(0).getQueryText());
        assertEquals(List.of("@p0", "@p1", "@p2", "@p3"), specs.get(0).getParameters().stream().map(p -> p.getName()).toList());
        assertEquals(List.of("a", "b", "1", "5"), specs.get(0).getParameters().stream().map(p -> p.getValue(String.class)).toList());

        assertEquals("SELECT * FROM test_item c WHERE (c.name NOT IN (@p0, @p1)) AND (c.id NOT LIKE @p2)", specs.get(1).getQueryText());
        assertEquals(List.of("a", "b", "x%"), specs.get(1).getParameters().stream().map(p -> p.getValue(String.class)).toList());

        assertEquals("SELECT * FROM test_item c WHERE NOT (c.name LIKE @p0)", specs.get(2).getQueryText());
        assertEquals("a%", specs.get(2).getParameters().get(0).getValue(String.class));

        assertEquals("SELECT VALUE { \"id\": c.id } FROM test_item c WHERE (IS_NULL(c.name)) AND (c.id != @p0)", specs.get(3).getQueryText());
        assertEquals(1, specs.get(3).getParameters().size());
        assertEquals("1", specs.get(3).getParameters().get(0).getValue(String.class));
    }

    @Test
    public void streamItemsOverloadsAreNonFinal() {
        for (final Method m : CosmosContainerExecutor.class.getDeclaredMethods()) {
            if ("streamItems".equals(m.getName()) && Modifier.isPublic(m.getModifiers())) {
                assertFalse(Modifier.isFinal(m.getModifiers()), () -> "streamItems should not be final: " + m);
            }
        }
    }

    // ---- Demand-driven page-by-page streaming lifecycle ----

    @Test
    public void streamsReadNoPageBeforeConsumptionAndOnlyNeededPagesForLimit() {
        for (final Function<CosmosContainerExecutor, Stream<String>> method : streamMethods()) {
            fetchedPages.set(0);
            cancellations.set(0);

            final Stream<String> stream = method.apply(executor);
            assertEquals(0, fetchedPages.get(), "pages read when the stream is created");

            assertEquals(List.of("a0", "b0", "a1"), stream.limit(3).toList());
            assertEquals(3, fetchedPages.get(), "pages read for limit(3)");
            assertEquals(1, cancellations.get(), "subscription cancelled by the terminal operation");

            fetchedPages.set(0);
            cancellations.set(0);
            assertEquals("a0", method.apply(executor).first().orElseThrow());
            assertEquals(2, fetchedPages.get(), "pages read for first()");
            assertEquals(1, cancellations.get());
        }
    }

    @Test
    @SuppressWarnings({ "unchecked", "rawtypes" })
    public void conditionStreamReadsNoPageBeforeConsumptionAndAllPagesWhenCounted() {
        when(mockCosmosContainer.queryItems(any(SqlQuerySpec.class), any(), eq(TestItem.class))).thenReturn((CosmosPagedIterable) pagedIterable());

        final Stream<TestItem> stream = executor.streamItems(Filters.eq("id", "x"), TestItem.class);
        assertEquals(0, fetchedPages.get());
        assertEquals(2000, stream.count());
        assertEquals(1000, fetchedPages.get());
    }

    @Test
    public void closingIteratedStreamCancelsRemainingReads() {
        final PartitionKey key = new PartitionKey("p");
        when(mockCosmosContainer.readAllItems(key, String.class)).thenReturn(pagedIterable());

        final Stream<String> stream = executor.streamAllItems(key, String.class);
        final Iterator<String> iterator = stream.iterator();
        assertEquals("a0", iterator.next());
        assertEquals(2, fetchedPages.get());
        assertEquals(0, cancellations.get());

        stream.close();
        assertEquals(1, cancellations.get());
        assertEquals(2, fetchedPages.get());
    }

    @Test
    public void closingUnconsumedStreamReadsNoPage() {
        for (final Function<CosmosContainerExecutor, Stream<String>> method : streamMethods()) {
            fetchedPages.set(0);
            method.apply(executor).filter(item -> true).close();
            assertEquals(0, fetchedPages.get());
        }
    }

    @Test
    public void pageFailureIsThrownOnConsumption() {
        final CosmosException failure = mock(CosmosException.class);
        final PartitionKey key = new PartitionKey("p");
        when(mockCosmosContainer.readAllItems(key, String.class))
                .thenReturn(UtilBridgeInternal.createCosmosPagedIterable(UtilBridgeInternal.<String> createCosmosPagedFlux(options -> Flux.error(failure))));

        final Stream<String> stream = executor.streamAllItems(key, String.class);

        assertSame(failure, assertThrows(CosmosException.class, stream::count));
    }

    @Test
    public void queryCreationFailureIsThrownEagerlyByStreamMethod() {
        final IllegalArgumentException failure = new IllegalArgumentException("Setting partitionKey and feedRange at the same time is not allowed");
        when(mockCosmosContainer.queryItems("SELECT * FROM c", queryRequestOptions, String.class)).thenThrow(failure);

        assertSame(failure, assertThrows(IllegalArgumentException.class, () -> executor.streamItems("SELECT * FROM c", queryRequestOptions, String.class)));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void emptyAndNullPageResultsAreSkipped() {
        final CosmosPagedIterable<String> pages = mock(CosmosPagedIterable.class);
        final FeedResponse<String> nullResults = mock(FeedResponse.class);
        when(nullResults.getResults()).thenReturn(null);
        when(pages.streamByPage()).thenAnswer(invocation -> java.util.stream.Stream.of(CosmosPagedTestSupport.page(List.of()), nullResults,
                CosmosPagedTestSupport.page(List.of("x")), CosmosPagedTestSupport.page(List.of())));
        final PartitionKey key = new PartitionKey("p");
        when(mockCosmosContainer.readAllItems(key, String.class)).thenReturn(pages);

        assertEquals(List.of("x"), executor.streamAllItems(key, String.class).toList());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void pageStreamIsClosedIfIteratorThrowsAndIdempotentOnRepeatedClose() {
        final CosmosPagedIterable<String> pages = mock(CosmosPagedIterable.class);
        final java.util.stream.Stream<FeedResponse<String>> failingPageStream = mock(java.util.stream.Stream.class);
        final IllegalStateException boom = new IllegalStateException("iterator boom");
        final AtomicInteger closeCalls = new AtomicInteger();
        when(failingPageStream.iterator()).thenThrow(boom);
        doAnswer(invocation -> {
            closeCalls.incrementAndGet();
            return null;
        }).when(failingPageStream).close();
        when(pages.streamByPage()).thenReturn(failingPageStream);
        final PartitionKey key = new PartitionKey("p");
        when(mockCosmosContainer.readAllItems(key, String.class)).thenReturn(pages);

        final Stream<String> stream = executor.streamAllItems(key, String.class);
        assertSame(boom, assertThrows(IllegalStateException.class, () -> stream.iterator().hasNext()));
        assertEquals(1, closeCalls.get(), "pageStream must be closed immediately when iterator() fails");

        stream.close();
        assertEquals(1, closeCalls.get(), "closing the outer stream afterward must not double-close");
    }

    @Test
    @SuppressWarnings("unchecked")
    public void failedPageIteratorClosesStreamAndPreservesDistinctCloseErrorAsSuppressed() {
        final java.util.stream.Stream<FeedResponse<TestItem>> pages = mock(java.util.stream.Stream.class);
        final IllegalStateException readFailure = new IllegalStateException("iterator");
        final IllegalStateException closeFailure = new IllegalStateException("close");
        when(mockCosmosContainer.queryItems(any(SqlQuerySpec.class), any(), eq(TestItem.class))).thenReturn(mockPagedIterable);
        when(mockPagedIterable.streamByPage()).thenReturn(pages);
        when(pages.iterator()).thenThrow(readFailure);
        doThrow(closeFailure).when(pages).close();

        final Stream<TestItem> stream = executor.streamItems(Filters.eq("id", "1"), TestItem.class);
        assertSame(readFailure, assertThrows(IllegalStateException.class, stream::toList));
        assertArrayEquals(new Throwable[] { closeFailure }, readFailure.getSuppressed());
        verify(pages).close();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void sameIteratorAndCloseFailureDoesNotHideOriginalException() {
        final java.util.stream.Stream<FeedResponse<TestItem>> pages = mock(java.util.stream.Stream.class);
        final RuntimeException failure = new IllegalStateException("closed");
        when(mockCosmosContainer.queryItems("SELECT * FROM c", null, TestItem.class)).thenReturn(mockPagedIterable);
        when(mockPagedIterable.streamByPage()).thenReturn(pages);
        when(pages.iterator()).thenThrow(failure);
        doThrow(failure).when(pages).close();

        final Stream<TestItem> result = executor.streamItems("SELECT * FROM c", TestItem.class);
        assertSame(failure, assertThrows(RuntimeException.class, result::toList));
        verify(pages).close();
    }

    // ---- SQL builder leak guards ----

    @Test
    public void rejectedDslFactoryCallDoesNotLeakSqlBuilder() {
        for (final NamingPolicy policy : POLICIES) {
            final CosmosContainerExecutor current = new CosmosContainerExecutor(mockCosmosContainer, policy);
            assertRejectedWithoutBuilderLeak(() -> current.streamItems(List.of(""), null, TestItem.class));
            assertRejectedWithoutBuilderLeak(() -> current.streamItems(List.of("id", " "), null, TestItem.class));
        }
        verifyNoInteractions(mockCosmosContainer);
    }

    @Test
    public void rejectedConditionReleasesInternalSqlBuilder() {
        final Condition invalidCondition = Filters.expr("/* only a comment */");
        for (final NamingPolicy policy : POLICIES) {
            final CosmosContainerExecutor current = new CosmosContainerExecutor(mockCosmosContainer, policy);
            for (final Collection<String> properties : Arrays.asList(null, List.of("id"))) {
                assertRejectedWithoutBuilderLeak(() -> current.streamItems(properties, invalidCondition, TestItem.class));
            }
        }
        verifyNoInteractions(mockCosmosContainer);
    }

    @Test
    public void rejectedProjectionReleasesInternalSqlBuilder() {
        for (final NamingPolicy policy : POLICIES) {
            final CosmosContainerExecutor current = new CosmosContainerExecutor(mockCosmosContainer, policy);
            assertRejectedWithoutBuilderLeak(() -> current.streamItems(List.of("id /* invalid column */"), null, TestItem.class));
        }
        verifyNoInteractions(mockCosmosContainer);
    }

    @Test
    @SuppressWarnings({ "unchecked", "rawtypes" })
    public void rejectedArrayPathReleasesSqlBuilderAndDoesNotPolluteCache() {
        for (final NamingPolicy policy : POLICIES) {
            final CosmosContainerExecutor current = new CosmosContainerExecutor(mockCosmosContainer, policy);

            for (final Condition condition : List.of(Filters.eq("homes.city", "x"), Filters.expr("UPPER(c.homes.city) = 'X'"),
                    Filters.and(Filters.eq("id", "1"), Filters.or(Filters.eq("main.zipCode", 1), Filters.in("main.phoneArr.areaCode", List.of(1, 2)))))) {
                QueryBuilderLeakAssertions.assertRejectedWithoutBuilderLeak(IllegalArgumentException.class,
                        () -> current.streamItems(List.of("id"), condition, LeakArrayItem.class), "A rejected array path must release the builder");
            }
        }

        final CosmosPagedIterable<Object> rows = mock(CosmosPagedIterable.class);
        final ArgumentCaptor<SqlQuerySpec> specCaptor = ArgumentCaptor.forClass(SqlQuerySpec.class);
        when(rows.streamByPage()).thenAnswer(CosmosPagedTestSupport.noPages());
        when(mockCosmosContainer.queryItems(specCaptor.capture(), any(), any())).thenReturn(rows);

        final CosmosContainerExecutor camel = new CosmosContainerExecutor(mockCosmosContainer, NamingPolicy.CAMEL_CASE);
        camel.streamItems(Filters.eq("main.city", "x"), LeakArrayItem.class).toList();
        assertEquals("SELECT * FROM leakArrayItem c WHERE c.main.city = @p0", specCaptor.getValue().getQueryText());

        assertThrows(IllegalArgumentException.class, () -> camel.streamItems(Filters.eq("homes.city", "x"), LeakArrayItem.class));

        camel.streamItems(Filters.eq("id", "1"), LeakArrayItem.class).toList();
        assertEquals("SELECT * FROM leakArrayItem c WHERE c.id = @p0", specCaptor.getValue().getQueryText());
    }

    @Test
    @SuppressWarnings({ "unchecked", "rawtypes" })
    public void mappingCopiedNamesLeavesNoSqlBuilderBehind() {
        final CosmosPagedIterable<Object> rows = mock(CosmosPagedIterable.class);
        final ArgumentCaptor<SqlQuerySpec> specCaptor = ArgumentCaptor.forClass(SqlQuerySpec.class);
        when(rows.streamByPage()).thenAnswer(CosmosPagedTestSupport.noPages());
        when(mockCosmosContainer.queryItems(specCaptor.capture(), any(), any())).thenReturn(rows);

        final int before = QueryBuilderLeakAssertions.activeStringBuilderCounter().get();
        new CosmosContainerExecutor(mockCosmosContainer, NamingPolicy.SNAKE_CASE)
                .streamItems(List.of("[firstName]"), Filters.expr("{a:firstName} = meta"), LeakCopiedItem.class)
                .toList();
        assertEquals("SELECT VALUE { \"[firstName]\": [c.first_name] } FROM leak_copied_item c WHERE {a:c.first_name} = c.meta",
                specCaptor.getValue().getQueryText());
        assertEquals(before, QueryBuilderLeakAssertions.activeStringBuilderCounter().get());

        QueryBuilderLeakAssertions
                .assertRejectedWithoutBuilderLeak(
                        IllegalArgumentException.class, () -> new CosmosContainerExecutor(mockCosmosContainer, NamingPolicy.CAMEL_CASE)
                                .streamItems(Filters.expr("[homes.city] = tags"), LeakArrayItem.class),
                        "the rejection of a copied path must release its SQL builders");
    }

    // ---- Helpers and fixtures ----

    private CosmosPagedIterable<String> pagedIterable() {
        return UtilBridgeInternal.createCosmosPagedIterable(
                UtilBridgeInternal.createCosmosPagedFlux(options -> Flux.<FeedResponse<String>, Integer> generate(() -> 0, (page, sink) -> {
                    if (page >= 1000) {
                        sink.complete();
                    } else {
                        fetchedPages.incrementAndGet();
                        sink.next(ModelBridgeInternal.createFeedResponse(new ArrayList<>(List.of("a" + page, "b" + page)), new HashMap<>()));
                    }
                    return page + 1;
                }).doOnCancel(cancellations::incrementAndGet)));
    }

    private List<Function<CosmosContainerExecutor, Stream<String>>> streamMethods() {
        final CosmosPagedIterable<String> pages = pagedIterable();
        final SqlQuerySpec spec = new SqlQuerySpec("SELECT * FROM c");
        final PartitionKey key = new PartitionKey("p");
        when(mockCosmosContainer.readAllItems(key, String.class)).thenReturn(pages);
        when(mockCosmosContainer.readAllItems(key, queryRequestOptions, String.class)).thenReturn(pages);
        when(mockCosmosContainer.queryItems("SELECT * FROM c", null, String.class)).thenReturn(pages);
        when(mockCosmosContainer.queryItems(spec, null, String.class)).thenReturn(pages);

        return List.of(exec -> exec.streamAllItems(key, String.class), exec -> exec.streamAllItems(key, queryRequestOptions, String.class),
                exec -> exec.streamItems("SELECT * FROM c", String.class), exec -> exec.streamItems(spec, String.class));
    }

    private static void assertRejectedWithoutBuilderLeak(final Runnable action) {
        QueryBuilderLeakAssertions.assertRejectedWithoutBuilderLeak(IllegalArgumentException.class, action::run,
                "A rejected query must release the executor-owned builder");
    }

    public static class TestItem {
        public String id;
        public String name;

        public TestItem() {
        }

        public TestItem(final String id, final String name) {
            this.id = id;
            this.name = name;
        }
    }

    public static class LeakPhone {
        public int areaCode;
    }

    public static class LeakHome {
        public String city;
        public int zipCode;
        public LeakPhone[] phoneArr;
    }

    public static class LeakArrayItem {
        public String id;
        public LeakHome main;
        public LeakHome[] homes;
        public List<String> tags;
    }

    public static class LeakCopiedItem {
        public String id;
        public String firstName;
        public Map<String, Object> meta;
    }
}
