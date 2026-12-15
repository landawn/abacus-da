package com.landawn.abacus.da.azure;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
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
import com.azure.cosmos.models.PartitionKey;
import com.azure.cosmos.models.SqlQuerySpec;
import com.azure.cosmos.util.CosmosPagedIterable;
import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.da.QueryBuilderLeakAssertions;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.u.Optional;
import com.landawn.abacus.util.stream.Stream;

public class CosmosContainerExecutorTest extends MockitoTestBase {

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

    @BeforeEach
    public void setUp() {
        executor = new CosmosContainerExecutor(mockCosmosContainer);
        testItem = new TestItem("id1", "name1");
        partitionKey = new PartitionKey("partitionKey1");
        itemRequestOptions = new CosmosItemRequestOptions();
        patchRequestOptions = new CosmosPatchItemRequestOptions();
        queryRequestOptions = new CosmosQueryRequestOptions();
    }

    // Construction and configuration

    @Test
    public void testConstructorRejectsNullContainer() {
        assertThrows(IllegalArgumentException.class, () -> new CosmosContainerExecutor(null));
    }

    @Test
    public void testConstructorWithContainer() {
        CosmosContainerExecutor executor = new CosmosContainerExecutor(mockCosmosContainer);
        assertNotNull(executor);
        assertEquals(mockCosmosContainer, executor.cosmosContainer());
    }

    @Test
    public void testConstructorWithContainerAndNamingPolicy() {
        CosmosContainerExecutor executor = new CosmosContainerExecutor(mockCosmosContainer, NamingPolicy.SCREAMING_SNAKE_CASE);
        assertNotNull(executor);
        assertEquals(mockCosmosContainer, executor.cosmosContainer());
    }

    @Test
    public void testConstructorWithPolicyRejectsNullContainer() {
        assertThrows(IllegalArgumentException.class, () -> new CosmosContainerExecutor(null, NamingPolicy.SNAKE_CASE));
    }

    @Test
    public void testConstructorWithPolicyRejectsNullPolicy() {
        assertThrows(IllegalArgumentException.class, () -> new CosmosContainerExecutor(mockCosmosContainer, (NamingPolicy) null));
    }

    @Test
    public void testCosmosContainer() {
        assertEquals(mockCosmosContainer, executor.cosmosContainer());
    }

    /** Property spelling follows the selected naming policy while logical operators retain their role. */
    @Test
    public void testKeywordBooleanPropertiesUnderEveryNamingPolicy() {
        for (final NamingPolicy policy : List.of(NamingPolicy.SNAKE_CASE, NamingPolicy.SCREAMING_SNAKE_CASE, NamingPolicy.CAMEL_CASE)) {
            final CosmosContainerExecutor current = new CosmosContainerExecutor(mockCosmosContainer, policy);
            final List<String> queries = captureConditionQueries(current, Filters.expr("active AND order OR NOT group"));
            final String table = policy == NamingPolicy.SCREAMING_SNAKE_CASE ? "TEST_ITEM" : policy == NamingPolicy.CAMEL_CASE ? "testItem" : "test_item";
            final String predicate = policy == NamingPolicy.SCREAMING_SNAKE_CASE ? "c.ACTIVE AND c[\"ORDER\"] OR NOT c[\"GROUP\"]"
                    : "c.active AND c[\"order\"] OR NOT c[\"group\"]";

            assertEquals("SELECT * FROM " + table + " c WHERE " + predicate, queries.get(0), policy.toString());
        }
    }

    @Test
    public void testStreamItemsWithSelectAndConditionAndNamingPolicy_CamelCase() {
        // Exercise CAMEL_CASE branch in prepareQuery.
        CosmosContainerExecutor executorWithPolicy = new CosmosContainerExecutor(mockCosmosContainer, NamingPolicy.CAMEL_CASE);
        List<TestItem> items = Arrays.asList(new TestItem("1", "Item1"));
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.onePage(items));
        when(mockCosmosContainer.queryItems(any(SqlQuerySpec.class), any(), eq(TestItem.class))).thenReturn(mockPagedIterable);

        Stream<TestItem> stream = executorWithPolicy.streamItems(Arrays.asList("id"), Filters.eq("id", "1"), TestItem.class);

        assertNotNull(stream);
        assertEquals(1, stream.toList().size());
    }

    // Additional rewritePositionalParameters branch coverage: in-quote skipping, escaped quotes, multi-placeholder.

    @Test
    public void testStreamItemsWithSelectAndConditionAndNamingPolicy_ScreamingSnake() {
        // Exercise SCREAMING_SNAKE_CASE branch in prepareQuery.
        CosmosContainerExecutor executorWithPolicy = new CosmosContainerExecutor(mockCosmosContainer, NamingPolicy.SCREAMING_SNAKE_CASE);
        List<TestItem> items = Arrays.asList(new TestItem("1", "Item1"));
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.onePage(items));
        when(mockCosmosContainer.queryItems(any(SqlQuerySpec.class), any(), eq(TestItem.class))).thenReturn(mockPagedIterable);

        Stream<TestItem> stream = executorWithPolicy.streamItems(Arrays.asList("id"), Filters.eq("id", "1"), TestItem.class);

        assertNotNull(stream);
        assertEquals(1, stream.toList().size());
    }

    @Test
    public void testUnsupportedNamingPolicy() {
        // The constructor now fails fast on an unsupported policy (was a deferred ISE on the
        // first Condition-based query).
        assertThrows(IllegalArgumentException.class, () -> new CosmosContainerExecutor(mockCosmosContainer, NamingPolicy.NO_CHANGE));
    }

    // Factories and insert operations

    /** The SDK would reject a null item with a NullPointerException; the executor rejects it up front with an IllegalArgumentException. */
    @Test
    public void testCreateAndUpsertRejectNullItem() {
        assertThrows(IllegalArgumentException.class, () -> executor.createItem(null));
        assertThrows(IllegalArgumentException.class, () -> executor.createItem(null, partitionKey, itemRequestOptions));
        assertThrows(IllegalArgumentException.class, () -> executor.createItem(null, itemRequestOptions));
        assertThrows(IllegalArgumentException.class, () -> executor.upsertItem(null));
        assertThrows(IllegalArgumentException.class, () -> executor.upsertItem(null, partitionKey, itemRequestOptions));
        assertThrows(IllegalArgumentException.class, () -> executor.upsertItem(null, itemRequestOptions));
        verifyNoInteractions(mockCosmosContainer);
    }

    @Test
    public void testCreateItemWithItem() {
        when(mockCosmosContainer.createItem(testItem)).thenReturn(mockItemResponse);

        CosmosItemResponse<TestItem> response = executor.createItem(testItem);

        assertEquals(mockItemResponse, response);
        verify(mockCosmosContainer).createItem(testItem);
    }

    @Test
    public void testCreateItemWithItemAndOptions() {
        when(mockCosmosContainer.createItem(testItem, itemRequestOptions)).thenReturn(mockItemResponse);

        CosmosItemResponse<TestItem> response = executor.createItem(testItem, itemRequestOptions);

        assertEquals(mockItemResponse, response);
        verify(mockCosmosContainer).createItem(testItem, itemRequestOptions);
    }

    @Test
    public void testCreateItemWithItemPartitionKeyAndOptions() {
        when(mockCosmosContainer.createItem(testItem, partitionKey, itemRequestOptions)).thenReturn(mockItemResponse);

        CosmosItemResponse<TestItem> response = executor.createItem(testItem, partitionKey, itemRequestOptions);

        assertEquals(mockItemResponse, response);
        verify(mockCosmosContainer).createItem(testItem, partitionKey, itemRequestOptions);
    }

    @Test
    public void testRejectedDslFactoryCallDoesNotLeakSqlBuilder() throws Exception {
        // Creation-time failures: prepareQuery calls PSC/PAC/PLC.select(...) outside its release-guarding try/catch,
        // relying on the Dsl factory validating its arguments before allocating a pooled builder. A blank selected
        // property is rejected inside select(...), so this pins that factory contract for every naming policy.
        for (final NamingPolicy policy : List.of(NamingPolicy.SNAKE_CASE, NamingPolicy.SCREAMING_SNAKE_CASE, NamingPolicy.CAMEL_CASE)) {
            final CosmosContainerExecutor current = new CosmosContainerExecutor(mockCosmosContainer, policy);
            assertRejectedWithoutBuilderLeak(() -> current.streamItems(List.of(""), null, TestItem.class));
            assertRejectedWithoutBuilderLeak(() -> current.streamItems(List.of("id", " "), null, TestItem.class));
        }
        verifyNoInteractions(mockCosmosContainer);
    }

    @Test
    public void testUpsertItemWithItem() {
        when(mockCosmosContainer.upsertItem(testItem)).thenReturn(mockItemResponse);

        CosmosItemResponse<TestItem> response = executor.upsertItem(testItem);

        assertEquals(mockItemResponse, response);
        verify(mockCosmosContainer).upsertItem(testItem);
    }

    @Test
    public void testUpsertItemWithItemAndOptions() {
        when(mockCosmosContainer.upsertItem(testItem, itemRequestOptions)).thenReturn(mockItemResponse);

        CosmosItemResponse<TestItem> response = executor.upsertItem(testItem, itemRequestOptions);

        assertEquals(mockItemResponse, response);
        verify(mockCosmosContainer).upsertItem(testItem, itemRequestOptions);
    }

    @Test
    public void testUpsertItemWithItemPartitionKeyAndOptions() {
        when(mockCosmosContainer.upsertItem(testItem, partitionKey, itemRequestOptions)).thenReturn(mockItemResponse);

        CosmosItemResponse<TestItem> response = executor.upsertItem(testItem, partitionKey, itemRequestOptions);

        assertEquals(mockItemResponse, response);
        verify(mockCosmosContainer).upsertItem(testItem, partitionKey, itemRequestOptions);
    }

    // Updates and deletes

    @Test
    public void testDeleteRejectsNullArguments() {
        assertThrows(IllegalArgumentException.class, () -> executor.deleteItem((Object) null, itemRequestOptions));
        assertThrows(IllegalArgumentException.class, () -> executor.deleteItem(null, partitionKey, itemRequestOptions));
        assertThrows(IllegalArgumentException.class, () -> executor.deleteItem("id1", null, itemRequestOptions));
        assertThrows(IllegalArgumentException.class, () -> executor.deleteAllItemsByPartitionKey(null, itemRequestOptions));
    }

    @Test
    public void testDeleteAllItemsByPartitionKey() {
        when(mockCosmosContainer.deleteAllItemsByPartitionKey(partitionKey, itemRequestOptions)).thenReturn(mockObjectItemResponse);

        CosmosItemResponse<Object> response = executor.deleteAllItemsByPartitionKey(partitionKey, itemRequestOptions);

        assertEquals(mockObjectItemResponse, response);
        verify(mockCosmosContainer).deleteAllItemsByPartitionKey(partitionKey, itemRequestOptions);
    }

    @Test
    public void testDeleteItemWithId() {
        String itemId = "itemId";
        when(mockCosmosContainer.deleteItem(itemId, partitionKey, itemRequestOptions)).thenReturn(mockObjectItemResponse);

        CosmosItemResponse<Object> response = executor.deleteItem(itemId, partitionKey, itemRequestOptions);

        assertEquals(mockObjectItemResponse, response);
        verify(mockCosmosContainer).deleteItem(itemId, partitionKey, itemRequestOptions);
    }

    @Test
    public void testDeleteItemWithItem() {
        when(mockCosmosContainer.deleteItem(testItem, itemRequestOptions)).thenReturn(mockObjectItemResponse);

        CosmosItemResponse<Object> response = executor.deleteItem(testItem, itemRequestOptions);

        assertEquals(mockObjectItemResponse, response);
        verify(mockCosmosContainer).deleteItem(testItem, itemRequestOptions);
    }

    @Test
    public void testPatchItemWithOptions() {
        String itemId = "itemId";
        CosmosPatchOperations patchOperations = CosmosPatchOperations.create();
        when(mockCosmosContainer.patchItem(itemId, partitionKey, patchOperations, patchRequestOptions, TestItem.class)).thenReturn(mockItemResponse);

        CosmosItemResponse<TestItem> response = executor.patchItem(itemId, partitionKey, patchOperations, patchRequestOptions, TestItem.class);

        assertEquals(mockItemResponse, response);
        verify(mockCosmosContainer).patchItem(itemId, partitionKey, patchOperations, patchRequestOptions, TestItem.class);
    }

    @Test
    public void testPatchItemWithoutOptions() {
        String itemId = "itemId";
        CosmosPatchOperations patchOperations = CosmosPatchOperations.create();
        when(mockCosmosContainer.patchItem(itemId, partitionKey, patchOperations, TestItem.class)).thenReturn(mockItemResponse);

        CosmosItemResponse<TestItem> response = executor.patchItem(itemId, partitionKey, patchOperations, TestItem.class);

        assertEquals(mockItemResponse, response);
        verify(mockCosmosContainer).patchItem(itemId, partitionKey, patchOperations, TestItem.class);
    }

    @Test
    public void testReplaceAndPatchRejectNullArguments() {
        final CosmosPatchOperations patchOperations = CosmosPatchOperations.create();

        assertThrows(IllegalArgumentException.class, () -> executor.replaceItem(null, partitionKey, testItem, itemRequestOptions));
        assertThrows(IllegalArgumentException.class, () -> executor.replaceItem("id1", partitionKey, null, itemRequestOptions));
        assertThrows(IllegalArgumentException.class, () -> executor.patchItem(null, partitionKey, patchOperations, TestItem.class));
        assertThrows(IllegalArgumentException.class, () -> executor.patchItem("id1", null, patchOperations, TestItem.class));
        assertThrows(IllegalArgumentException.class, () -> executor.patchItem("id1", partitionKey, null, TestItem.class));
        assertThrows(IllegalArgumentException.class, () -> executor.patchItem("id1", partitionKey, patchOperations, (Class<TestItem>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.patchItem(null, partitionKey, patchOperations, patchRequestOptions, TestItem.class));
        assertThrows(IllegalArgumentException.class, () -> executor.patchItem("id1", null, patchOperations, patchRequestOptions, TestItem.class));
        assertThrows(IllegalArgumentException.class, () -> executor.patchItem("id1", partitionKey, null, patchRequestOptions, TestItem.class));
        assertThrows(IllegalArgumentException.class,
                () -> executor.patchItem("id1", partitionKey, patchOperations, patchRequestOptions, (Class<TestItem>) null));
        verifyNoInteractions(mockCosmosContainer);
    }

    @Test
    public void testStreamItemsWithSetRangeAndPatternConditionsUseNumberedCosmosParameters() {
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.noPages());
        final org.mockito.ArgumentCaptor<SqlQuerySpec> specCaptor = org.mockito.ArgumentCaptor.forClass(SqlQuerySpec.class);
        when(mockCosmosContainer.queryItems(specCaptor.capture(), any(), eq(TestItem.class))).thenReturn(mockPagedIterable);

        executor.streamItems(Filters.or(Filters.in("name", Arrays.asList("a", "b")), Filters.between("id", "1", "5")), TestItem.class).toList();
        executor.streamItems(Filters.and(Filters.notIn("name", Arrays.asList("a", "b")), Filters.notLike("id", "x%")), TestItem.class).toList();
        executor.streamItems(Filters.not(Filters.like("name", "a%")), TestItem.class).toList();
        executor.streamItems(Arrays.asList("id"), Filters.and(Filters.isNull("name"), Filters.ne("id", "1")), TestItem.class).toList();

        final List<SqlQuerySpec> specs = specCaptor.getAllValues();
        assertEquals(4, specs.size());

        // Every positional placeholder is renamed to @p<index> in order, including those inside IN (...) and BETWEEN ... AND ...
        assertEquals("SELECT * FROM test_item c WHERE (c.name IN (@p0, @p1)) OR (c.id BETWEEN @p2 AND @p3)", specs.get(0).getQueryText());
        assertEquals(Arrays.asList("@p0", "@p1", "@p2", "@p3"), specs.get(0).getParameters().stream().map(p -> p.getName()).toList());
        assertEquals(Arrays.asList("a", "b", "1", "5"), specs.get(0).getParameters().stream().map(p -> p.getValue(String.class)).toList());

        assertEquals("SELECT * FROM test_item c WHERE (c.name NOT IN (@p0, @p1)) AND (c.id NOT LIKE @p2)", specs.get(1).getQueryText());
        assertEquals(Arrays.asList("a", "b", "x%"), specs.get(1).getParameters().stream().map(p -> p.getValue(String.class)).toList());

        assertEquals("SELECT * FROM test_item c WHERE NOT (c.name LIKE @p0)", specs.get(2).getQueryText());
        assertEquals("a%", specs.get(2).getParameters().get(0).getValue(String.class));

        // A projection keeps the Cosmos VALUE form while the WHERE clause is still rewritten and parameterised.
        assertEquals("SELECT VALUE { \"id\": c.id } FROM test_item c WHERE (IS_NULL(c.name)) AND (c.id != @p0)", specs.get(3).getQueryText());
        assertEquals(1, specs.get(3).getParameters().size());
        assertEquals("1", specs.get(3).getParameters().get(0).getValue(String.class));
    }

    // Queries and results

    /**
     * Pins the documented {@code @throws IllegalArgumentException} for a blank or comment-only raw expression (abacus-query 4.9.4 rejects
     * comment-only expressions as blank predicates): the call fails eagerly, before any Cosmos request is issued.
     */
    @Test
    public void testBlankOrCommentOnlyExpressionConditionIsRejectedBeforeQuerying() {
        assertThrows(IllegalArgumentException.class, () -> executor.streamItems(Filters.expr("  "), TestItem.class));
        assertThrows(IllegalArgumentException.class, () -> executor.streamItems(Filters.expr("/* only a comment */"), TestItem.class));
        assertThrows(IllegalArgumentException.class, () -> executor.streamItems(List.of("id"), Filters.expr("/* only a comment */"), TestItem.class));
        verifyNoInteractions(mockCosmosContainer);
    }

    /**
     * A raw sub-query whose user-written bindings sit next to a coalesce ({@code ???}) is counted the same way abacus-query counts its
     * bindings, so the parameters line up; a raw {@code ?} that is not a binding (a ternary) is not counted either (it was rejected as a
     * count mismatch before 2026-11-20).
     */
    @Test
    public void testCoalesceNextToRawSubQueryBindingAndRawQuestionMarkMismatch_verifyCN() {
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.noPages());
        final org.mockito.ArgumentCaptor<SqlQuerySpec> specCaptor = org.mockito.ArgumentCaptor.forClass(SqlQuerySpec.class);
        when(mockCosmosContainer.queryItems(specCaptor.capture(), any(), eq(TestItem.class))).thenReturn(mockPagedIterable);

        executor.streamItems(Filters.and(Filters.eq("id", "1"),
                Filters.in("name", Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE (t ???) = 1", Arrays.asList("a")))), TestItem.class).toList();

        final SqlQuerySpec spec = specCaptor.getValue();
        assertTrue(spec.getQueryText().startsWith("SELECT * FROM test_item c WHERE (c.id = @p0) AND "), spec.getQueryText());
        assertTrue(spec.getQueryText().contains("??@p1) = 1"), spec.getQueryText());
        assertEquals(Arrays.asList("@p0", "@p1"), spec.getParameters().stream().map(p -> p.getName()).toList());
        assertEquals(Arrays.asList("1", "a"), spec.getParameters().stream().map(p -> p.getValue(String.class)).toList());

        executor.streamItems(Filters.and(Filters.eq("id", "1"), Filters.expr("(score > 0 ? score ?? 0 : 1) > 0")), TestItem.class).toList();

        final SqlQuerySpec ternary = specCaptor.getValue();
        assertEquals("SELECT * FROM test_item c WHERE (c.id = @p0) AND ((c.score > 0 ? c.score ?? 0 : 1) > 0)", ternary.getQueryText());
        assertEquals(Arrays.asList("1"), ternary.getParameters().stream().map(p -> p.getValue(String.class)).toList());
    }

    /**
     * Regression: the Cosmos coalesce operator {@code ??} in a raw expression was counted as two positional placeholders, so combining it
     * with any parameterized condition failed with "Query parameter count mismatch: expected 1 placeholders but found 3".
     */
    @Test
    public void testCoalesceOperatorIsNotCountedAsPlaceholders_sliceT() throws Exception {
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.noPages());
        final org.mockito.ArgumentCaptor<SqlQuerySpec> specCaptor = org.mockito.ArgumentCaptor.forClass(SqlQuerySpec.class);
        when(mockCosmosContainer.queryItems(specCaptor.capture(), any(), eq(TestItem.class))).thenReturn(mockPagedIterable);

        executor.streamItems(Filters.and(Filters.eq("id", "1"), Filters.expr("(score ?? 0) > 1")), TestItem.class).toList();
        executor.streamItems(Filters.and(Filters.expr("(score ?? 0) > 1"), Filters.in("name", Arrays.asList("a", "b"))), TestItem.class).toList();

        final List<SqlQuerySpec> specs = specCaptor.getAllValues();
        assertEquals("SELECT * FROM test_item c WHERE (c.id = @p0) AND ((c.score ?? 0) > 1)", specs.get(0).getQueryText());
        assertEquals("1", specs.get(0).getParameters().get(0).getValue(String.class));
        assertEquals("SELECT * FROM test_item c WHERE ((c.score ?? 0) > 1) AND (c.name IN (@p0, @p1))", specs.get(1).getQueryText());
        assertEquals(Arrays.asList("a", "b"), specs.get(1).getParameters().stream().map(p -> p.getValue(String.class)).toList());

        final Method method = CosmosContainerExecutor.class.getDeclaredMethod("rewritePositionalParameters", String.class, int.class);
        method.setAccessible(true);
        assertEquals("SELECT * FROM c WHERE c.a = @p0 AND (c.b??c.d) > @p1", method.invoke(null, "SELECT * FROM c WHERE c.a = ? AND (c.b??c.d) > ?", 2));
    }

    /**
     * Edge cases of the coalesce rule: adjacent question marks pair left to right ({@code ???} is {@code ??} plus one placeholder,
     * {@code ????} is two coalesce operators), spaced or comma-joined placeholders are still counted, a quoted {@code ??} is ignored,
     * and a lone {@code ??} never satisfies a parameter.
     */
    @Test
    public void testCoalescePairingAndPlaceholderCountingEdgeCases_verifyCN() throws Exception {
        final Method method = CosmosContainerExecutor.class.getDeclaredMethod("rewritePositionalParameters", String.class, int.class);
        method.setAccessible(true);

        assertEquals("(c.t ??@p0) = 1", method.invoke(null, "(c.t ???) = 1", 1));
        assertEquals("(c.t ????) = @p0", method.invoke(null, "(c.t ????) = ?", 1));
        assertEquals("c.a ?? @p0 ?? c.b", method.invoke(null, "c.a ?? ? ?? c.b", 1));
        assertEquals("@p0 @p1", method.invoke(null, "? ?", 2));
        assertEquals("(@p0,@p1)", method.invoke(null, "(?,?)", 2));
        assertEquals("c.n = 'a''??' AND c.d = \"x\\\"??\" AND c.a = @p0", method.invoke(null, "c.n = 'a''??' AND c.d = \"x\\\"??\" AND c.a = ?", 1));

        final InvocationTargetException e = assertThrows(InvocationTargetException.class, () -> method.invoke(null, "c.a = ??", 1));
        assertTrue(e.getCause() instanceof IllegalArgumentException);
        assertEquals("Query parameter count mismatch: expected 1 placeholders but found 0", e.getCause().getMessage());
    }

    /** A null id must not be swallowed by the 404 handling and reported as an absent item. */
    @Test
    public void testGetAndGettRejectNullItemId() {
        assertThrows(IllegalArgumentException.class, () -> executor.get(null, partitionKey, TestItem.class));
        assertThrows(IllegalArgumentException.class, () -> executor.get(null, partitionKey, itemRequestOptions, TestItem.class));
        assertThrows(IllegalArgumentException.class, () -> executor.gett(null, partitionKey, TestItem.class));
        assertThrows(IllegalArgumentException.class, () -> executor.gett(null, partitionKey, itemRequestOptions, TestItem.class));
    }

    @Test
    public void testGetWithOptions_Found() {
        String itemId = "itemId";
        when(mockItemResponse.getItem()).thenReturn(testItem);
        when(mockCosmosContainer.readItem(itemId, partitionKey, itemRequestOptions, TestItem.class)).thenReturn(mockItemResponse);

        Optional<TestItem> result = executor.get(itemId, partitionKey, itemRequestOptions, TestItem.class);

        assertTrue(result.isPresent());
        assertEquals(testItem, result.get());
    }

    @Test
    public void testGetWithOptions_NotFoundReturnsEmpty() {
        String itemId = "missing";
        CosmosException notFound = mock(CosmosException.class);
        when(notFound.getStatusCode()).thenReturn(404);
        when(mockCosmosContainer.readItem(itemId, partitionKey, itemRequestOptions, TestItem.class)).thenThrow(notFound);

        Optional<TestItem> result = executor.get(itemId, partitionKey, itemRequestOptions, TestItem.class);

        assertFalse(result.isPresent());
    }

    @Test
    public void testGetWithoutOptions_Found() {
        String itemId = "itemId";
        when(mockItemResponse.getItem()).thenReturn(testItem);
        when(mockCosmosContainer.readItem(itemId, partitionKey, TestItem.class)).thenReturn(mockItemResponse);

        Optional<TestItem> result = executor.get(itemId, partitionKey, TestItem.class);

        assertTrue(result.isPresent());
        assertEquals(testItem, result.get());
    }

    @Test
    public void testGetWithoutOptions_Non404Propagates() {
        String itemId = "itemId";
        CosmosException throttled = mock(CosmosException.class);
        when(throttled.getStatusCode()).thenReturn(429); // Too Many Requests -> not absence, must propagate
        when(mockCosmosContainer.readItem(itemId, partitionKey, TestItem.class)).thenThrow(throttled);

        assertThrows(CosmosException.class, () -> executor.get(itemId, partitionKey, TestItem.class));
    }

    @Test
    public void testGetWithoutOptions_NotFoundReturnsEmpty() {
        String itemId = "missing";
        CosmosException notFound = mock(CosmosException.class);
        when(notFound.getStatusCode()).thenReturn(404);
        when(mockCosmosContainer.readItem(itemId, partitionKey, TestItem.class)).thenThrow(notFound);

        Optional<TestItem> result = executor.get(itemId, partitionKey, TestItem.class);

        assertFalse(result.isPresent());
    }

    @Test
    public void testIsNullOperandScanHonoursLowercaseKeywordsAndNot() {
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.noPages());
        final org.mockito.ArgumentCaptor<SqlQuerySpec> specCaptor = org.mockito.ArgumentCaptor.forClass(SqlQuerySpec.class);
        when(mockCosmosContainer.queryItems(specCaptor.capture(), any(), eq(TestItem.class))).thenReturn(mockPagedIterable);

        // Clause boundaries must be recognized case-insensitively: a lower/mixed-case "and"/"or" in a
        // caller-supplied raw expression must not let the operand scan swallow the preceding predicate.
        executor.streamItems(Filters.expr("score = 1 or group IS NULL"), TestItem.class).toList();
        executor.streamItems(Filters.expr("score is null or group is null"), TestItem.class).toList();
        executor.streamItems(Filters.expr("score is null And group is null"), TestItem.class).toList();
        // "NOT" is a boundary too, so the negation stays outside IS_NULL(...).
        executor.streamItems(Filters.expr("NOT group IS NULL"), TestItem.class).toList();
        executor.streamItems(Filters.expr("score > 1 AND NOT group IS NULL"), TestItem.class).toList();
        // The whole-token "IS NOT NULL" form is unaffected.
        executor.streamItems(Filters.expr("group IS NOT NULL"), TestItem.class).toList();

        assertEquals("SELECT * FROM test_item c WHERE c.score = 1 or IS_NULL(c[\"group\"])", specCaptor.getAllValues().get(0).getQueryText());
        assertEquals("SELECT * FROM test_item c WHERE IS_NULL(c.score) or IS_NULL(c[\"group\"])", specCaptor.getAllValues().get(1).getQueryText());
        // The query builder normalizes the identifier-like "And" token to lower case before the Cosmos
        // rewrite runs; the point of the assertion is that the boundary is still recognized.
        assertEquals("SELECT * FROM test_item c WHERE IS_NULL(c.score) and IS_NULL(c[\"group\"])", specCaptor.getAllValues().get(2).getQueryText());
        assertEquals("SELECT * FROM test_item c WHERE NOT IS_NULL(c[\"group\"])", specCaptor.getAllValues().get(3).getQueryText());
        assertEquals("SELECT * FROM test_item c WHERE c.score > 1 AND NOT IS_NULL(c[\"group\"])", specCaptor.getAllValues().get(4).getQueryText());
        assertEquals("SELECT * FROM test_item c WHERE NOT IS_NULL(c[\"group\"])", specCaptor.getAllValues().get(5).getQueryText());
    }

    /** queryItems/streamItems hand back a lazy iterable/stream, so a null query must fail at the call site. */
    @Test
    public void testQueryAndStreamItemsRejectNullArguments() {
        final SqlQuerySpec spec = new SqlQuerySpec("SELECT * FROM c");

        assertThrows(IllegalArgumentException.class, () -> executor.queryItems((String) null, TestItem.class));
        assertThrows(IllegalArgumentException.class, () -> executor.queryItems("SELECT * FROM c", (Class<TestItem>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.queryItems((SqlQuerySpec) null, TestItem.class));
        assertThrows(IllegalArgumentException.class, () -> executor.queryItems(spec, (Class<TestItem>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.streamItems((String) null, TestItem.class));
        assertThrows(IllegalArgumentException.class, () -> executor.streamItems("SELECT * FROM c", (Class<TestItem>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.streamItems((SqlQuerySpec) null, TestItem.class));
        assertThrows(IllegalArgumentException.class, () -> executor.streamItems(spec, (Class<TestItem>) null));
    }

    @Test
    public void testQueryItemsWithSqlQuerySpec() {
        SqlQuerySpec querySpec = new SqlQuerySpec("SELECT * FROM c WHERE c.id = @id");
        when(mockCosmosContainer.queryItems(querySpec, null, TestItem.class)).thenReturn(mockPagedIterable);

        CosmosPagedIterable<TestItem> response = executor.queryItems(querySpec, TestItem.class);

        assertEquals(mockPagedIterable, response);
        verify(mockCosmosContainer).queryItems(querySpec, null, TestItem.class);
    }

    @Test
    public void testQueryItemsWithSqlQuerySpecAndOptions() {
        SqlQuerySpec querySpec = new SqlQuerySpec("SELECT * FROM c WHERE c.id = @id");
        when(mockCosmosContainer.queryItems(querySpec, queryRequestOptions, TestItem.class)).thenReturn(mockPagedIterable);

        CosmosPagedIterable<TestItem> response = executor.queryItems(querySpec, queryRequestOptions, TestItem.class);

        assertEquals(mockPagedIterable, response);
        verify(mockCosmosContainer).queryItems(querySpec, queryRequestOptions, TestItem.class);
    }

    @Test
    public void testQueryItemsWithStringQuery() {
        String query = "SELECT * FROM c WHERE c.id = 'id1'";
        when(mockCosmosContainer.queryItems(query, null, TestItem.class)).thenReturn(mockPagedIterable);

        CosmosPagedIterable<TestItem> response = executor.queryItems(query, TestItem.class);

        assertEquals(mockPagedIterable, response);
        verify(mockCosmosContainer).queryItems(query, null, TestItem.class);
    }

    @Test
    public void testQueryItemsWithStringQueryAndOptions() {
        String query = "SELECT * FROM c WHERE c.id = 'id1'";
        when(mockCosmosContainer.queryItems(query, queryRequestOptions, TestItem.class)).thenReturn(mockPagedIterable);

        CosmosPagedIterable<TestItem> response = executor.queryItems(query, queryRequestOptions, TestItem.class);

        assertEquals(mockPagedIterable, response);
        verify(mockCosmosContainer).queryItems(query, queryRequestOptions, TestItem.class);
    }

    @Test
    public void testReadAllAndStreamAllItemsRejectNullArguments() {
        assertThrows(IllegalArgumentException.class, () -> executor.readAllItems(null, TestItem.class));
        assertThrows(IllegalArgumentException.class, () -> executor.readAllItems(partitionKey, (Class<TestItem>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.readAllItems(null, queryRequestOptions, TestItem.class));
        assertThrows(IllegalArgumentException.class, () -> executor.readAllItems(partitionKey, queryRequestOptions, (Class<TestItem>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.streamAllItems(null, TestItem.class));
        assertThrows(IllegalArgumentException.class, () -> executor.streamAllItems(partitionKey, (Class<TestItem>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.streamAllItems(null, queryRequestOptions, TestItem.class));
        assertThrows(IllegalArgumentException.class, () -> executor.streamAllItems(partitionKey, queryRequestOptions, (Class<TestItem>) null));
    }

    @Test
    public void testRejectedConditionReleasesInternalSqlBuilder() throws Exception {
        final com.landawn.abacus.query.condition.Condition invalidCondition = Filters.expr("/* only a comment */");
        for (final NamingPolicy policy : List.of(NamingPolicy.SNAKE_CASE, NamingPolicy.SCREAMING_SNAKE_CASE, NamingPolicy.CAMEL_CASE)) {
            final CosmosContainerExecutor current = new CosmosContainerExecutor(mockCosmosContainer, policy);
            for (final Collection<String> properties : Arrays.asList(null, List.of("id"))) {
                assertRejectedWithoutBuilderLeak(() -> current.streamItems(properties, invalidCondition, TestItem.class));
            }
        }
        verifyNoInteractions(mockCosmosContainer);
    }

    @Test
    public void testRejectedProjectionReleasesInternalSqlBuilder() throws Exception {
        for (final NamingPolicy policy : List.of(NamingPolicy.SNAKE_CASE, NamingPolicy.SCREAMING_SNAKE_CASE, NamingPolicy.CAMEL_CASE)) {
            final CosmosContainerExecutor current = new CosmosContainerExecutor(mockCosmosContainer, policy);
            assertRejectedWithoutBuilderLeak(() -> current.streamItems(List.of("id /* invalid column */"), null, TestItem.class));
        }
        verifyNoInteractions(mockCosmosContainer);
    }

    @Test
    public void testStreamAllItemsWithOptions() {
        List<TestItem> items = Arrays.asList(new TestItem("1", "Item1"), new TestItem("2", "Item2"));
        when(mockCosmosContainer.readAllItems(partitionKey, queryRequestOptions, TestItem.class)).thenReturn(mockPagedIterable);
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.onePage(items));

        Stream<TestItem> stream = executor.streamAllItems(partitionKey, queryRequestOptions, TestItem.class);

        assertNotNull(stream);
        List<TestItem> result = stream.toList();
        assertEquals(2, result.size());
        assertEquals("1", result.get(0).id);
        verify(mockCosmosContainer).readAllItems(partitionKey, queryRequestOptions, TestItem.class);
    }

    @Test
    public void testStreamAllItemsWithoutOptions() {
        List<TestItem> items = Arrays.asList(new TestItem("1", "Item1"), new TestItem("2", "Item2"));
        when(mockCosmosContainer.readAllItems(partitionKey, TestItem.class)).thenReturn(mockPagedIterable);
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.onePage(items));

        Stream<TestItem> stream = executor.streamAllItems(partitionKey, TestItem.class);

        assertNotNull(stream);
        List<TestItem> result = stream.toList();
        assertEquals(2, result.size());
        assertEquals("1", result.get(0).id);
        verify(mockCosmosContainer).readAllItems(partitionKey, TestItem.class);
    }

    @Test
    public void testStreamItemsWithEmptySelectProps() {
        Collection<String> emptySelectProps = Arrays.asList();
        List<TestItem> items = Arrays.asList(new TestItem("1", "Item1"), new TestItem("2", "Item2"));
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.onePage(items));
        when(mockCosmosContainer.queryItems(any(SqlQuerySpec.class), any(), eq(TestItem.class))).thenReturn(mockPagedIterable);

        Stream<TestItem> stream = executor.streamItems(emptySelectProps, Filters.eq("id", "1"), TestItem.class);

        assertNotNull(stream);
        List<TestItem> result = stream.toList();
        assertEquals(2, result.size());
    }

    @Test
    public void testStreamItemsWithNullCondition() {
        List<TestItem> items = Arrays.asList(new TestItem("1", "Item1"), new TestItem("2", "Item2"));
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.onePage(items));
        when(mockCosmosContainer.queryItems(any(SqlQuerySpec.class), any(), eq(TestItem.class))).thenReturn(mockPagedIterable);

        Stream<TestItem> stream = executor.streamItems((Collection<String>) null, null, TestItem.class);

        assertNotNull(stream);
        List<TestItem> result = stream.toList();
        assertEquals(2, result.size());
    }

    @Test
    public void testStreamItemsWithNullExpressionAsFunctionArgumentUsesCosmosSyntax() {
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.noPages());
        final org.mockito.ArgumentCaptor<SqlQuerySpec> specCaptor = org.mockito.ArgumentCaptor.forClass(SqlQuerySpec.class);
        when(mockCosmosContainer.queryItems(specCaptor.capture(), any(), eq(TestItem.class))).thenReturn(mockPagedIterable);

        executor.streamItems(Filters.expr("IIF(flag, value IS NULL, false)"), TestItem.class).toList();

        assertEquals("SELECT * FROM test_item c WHERE IIF(c.flag, IS_NULL(c[\"value\"]), false)", specCaptor.getValue().getQueryText());
    }

    @Test
    public void testStreamItemsWithArithmeticNullExpressionsUsesCosmosSyntax() {
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.noPages());
        final org.mockito.ArgumentCaptor<SqlQuerySpec> specCaptor = org.mockito.ArgumentCaptor.forClass(SqlQuerySpec.class);
        when(mockCosmosContainer.queryItems(specCaptor.capture(), any(), eq(TestItem.class))).thenReturn(mockPagedIterable);

        executor.streamItems(Filters.expr("price + tax IS NULL"), TestItem.class).toList();
        executor.streamItems(Filters.expr("price + tax IS NOT NULL"), TestItem.class).toList();

        assertEquals("SELECT * FROM test_item c WHERE IS_NULL(c.price + c.tax)", specCaptor.getAllValues().get(0).getQueryText());
        assertEquals("SELECT * FROM test_item c WHERE NOT IS_NULL(c.price + c.tax)", specCaptor.getAllValues().get(1).getQueryText());
    }

    @Test
    public void testStreamItemsWithCondition() {
        // Test with different naming policies
        testStreamItemsWithConditionAndNamingPolicy(NamingPolicy.SNAKE_CASE);
        testStreamItemsWithConditionAndNamingPolicy(NamingPolicy.SCREAMING_SNAKE_CASE);
        testStreamItemsWithConditionAndNamingPolicy(NamingPolicy.CAMEL_CASE);
    }

    @Test
    public void testStreamItemsWithConditionAndOptions() {
        List<TestItem> items = Arrays.asList(new TestItem("1", "Item1"), new TestItem("2", "Item2"));
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.onePage(items));
        when(mockCosmosContainer.queryItems(any(SqlQuerySpec.class), eq(queryRequestOptions), eq(TestItem.class))).thenReturn(mockPagedIterable);

        Stream<TestItem> stream = executor.streamItems(Filters.eq("id", "1"), queryRequestOptions, TestItem.class);

        assertNotNull(stream);
        List<TestItem> result = stream.toList();
        assertEquals(2, result.size());
    }

    @Test
    public void testStreamItemsWithConditionGeneratesAliasQualifiedCosmosSql() {
        // Regression: Cosmos DB SQL requires every property reference to be bound to the FROM
        // source/alias. prepareQuery used to emit bare identifiers (e.g. "FROM test_item WHERE
        // id = '1'"), which Cosmos rejects at query enumeration. It must now qualify them via "c".
        List<TestItem> items = Arrays.asList(new TestItem("1", "Item1"));
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.onePage(items));
        final org.mockito.ArgumentCaptor<SqlQuerySpec> specCaptor = org.mockito.ArgumentCaptor.forClass(SqlQuerySpec.class);
        when(mockCosmosContainer.queryItems(specCaptor.capture(), any(), eq(TestItem.class))).thenReturn(mockPagedIterable);

        // default executor uses NamingPolicy.SNAKE_CASE -> table name "test_item"
        executor.streamItems(Filters.and(Filters.eq("id", "1"), Filters.eq("name", "a")), TestItem.class).toList();

        final String sql = specCaptor.getValue().getQueryText();
        assertEquals("SELECT * FROM test_item c WHERE (c.id = @p0) AND (c.name = @p1)", sql);
        assertTrue(sql.contains("FROM test_item c"), "FROM clause must declare the alias 'c': " + sql);
        assertTrue(sql.contains("c.id"), "id must be alias-qualified: " + sql);
        assertTrue(sql.contains("c.name"), "name must be alias-qualified: " + sql);
        // Old broken form had the table immediately followed by WHERE with unqualified columns.
        assertTrue(!sql.contains("FROM test_item WHERE"), "WHERE columns must be alias-qualified: " + sql);

        assertEquals(2, specCaptor.getValue().getParameters().size());
        assertEquals("@p0", specCaptor.getValue().getParameters().get(0).getName());
        assertEquals("1", specCaptor.getValue().getParameters().get(0).getValue(String.class));
        assertEquals("@p1", specCaptor.getValue().getParameters().get(1).getName());
        assertEquals("a", specCaptor.getValue().getParameters().get(1).getValue(String.class));
    }

    @Test
    public void testStreamItemsWithFunctionExpressionNullConditionUsesCosmosSyntax() {
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.noPages());
        final org.mockito.ArgumentCaptor<SqlQuerySpec> specCaptor = org.mockito.ArgumentCaptor.forClass(SqlQuerySpec.class);
        when(mockCosmosContainer.queryItems(specCaptor.capture(), any(), eq(TestItem.class))).thenReturn(mockPagedIterable);

        executor.streamItems(Filters.isNull("ARRAY_LENGTH(tags)"), TestItem.class).toList();

        assertEquals("SELECT * FROM test_item c WHERE IS_NULL(ARRAY_LENGTH(c.tags))", specCaptor.getValue().getQueryText());
    }

    /** Projection and non-projection overloads must reject a null result type consistently. */
    @Test
    public void testStreamItemsWithProjectionRejectsNullTargetClass() {
        assertThrows(IllegalArgumentException.class, () -> executor.streamItems(List.of("id"), null, (Class<TestItem>) null));
    }

    @Test
    public void testStreamItemsWithSelectAndCondition() {
        Collection<String> selectProps = Arrays.asList("id", "name");
        List<TestItem> items = Arrays.asList(new TestItem("1", "Item1"), new TestItem("2", "Item2"));
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.onePage(items));
        final org.mockito.ArgumentCaptor<SqlQuerySpec> specCaptor = org.mockito.ArgumentCaptor.forClass(SqlQuerySpec.class);
        when(mockCosmosContainer.queryItems(specCaptor.capture(), any(), eq(TestItem.class))).thenReturn(mockPagedIterable);

        Stream<TestItem> stream = executor.streamItems(selectProps, Filters.eq("id", "1"), TestItem.class);

        assertNotNull(stream);
        List<TestItem> result = stream.toList();
        assertEquals(2, result.size());
        assertEquals("SELECT VALUE { " + '"' + "id" + '"' + ": c.id, " + '"' + "name" + '"' + ": c.name } FROM test_item c WHERE c.id = @p0",
                specCaptor.getValue().getQueryText());
    }

    @Test
    public void testStreamItemsWithSelectConditionAndOptions() {
        Collection<String> selectProps = Arrays.asList("id", "name");
        List<TestItem> items = Arrays.asList(new TestItem("1", "Item1"), new TestItem("2", "Item2"));
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.onePage(items));
        when(mockCosmosContainer.queryItems(any(SqlQuerySpec.class), eq(queryRequestOptions), eq(TestItem.class))).thenReturn(mockPagedIterable);

        Stream<TestItem> stream = executor.streamItems(selectProps, Filters.eq("id", "1"), queryRequestOptions, TestItem.class);

        assertNotNull(stream);
        List<TestItem> result = stream.toList();
        assertEquals(2, result.size());
    }

    @Test
    public void testStreamItemsWithSqlQuerySpec() {
        SqlQuerySpec querySpec = new SqlQuerySpec("SELECT * FROM c");
        List<TestItem> items = Arrays.asList(new TestItem("1", "Item1"), new TestItem("2", "Item2"));
        when(mockCosmosContainer.queryItems(querySpec, null, TestItem.class)).thenReturn(mockPagedIterable);
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.onePage(items));

        Stream<TestItem> stream = executor.streamItems(querySpec, TestItem.class);

        assertNotNull(stream);
        List<TestItem> result = stream.toList();
        assertEquals(2, result.size());
        verify(mockCosmosContainer).queryItems(querySpec, null, TestItem.class);
    }

    @Test
    public void testStreamItemsWithSqlQuerySpecAndOptions() {
        SqlQuerySpec querySpec = new SqlQuerySpec("SELECT * FROM c");
        List<TestItem> items = Arrays.asList(new TestItem("1", "Item1"), new TestItem("2", "Item2"));
        when(mockCosmosContainer.queryItems(querySpec, queryRequestOptions, TestItem.class)).thenReturn(mockPagedIterable);
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.onePage(items));

        Stream<TestItem> stream = executor.streamItems(querySpec, queryRequestOptions, TestItem.class);

        assertNotNull(stream);
        List<TestItem> result = stream.toList();
        assertEquals(2, result.size());
        verify(mockCosmosContainer).queryItems(querySpec, queryRequestOptions, TestItem.class);
    }

    @Test
    public void testStreamItemsWithStringQuery() {
        String query = "SELECT * FROM c";
        List<TestItem> items = Arrays.asList(new TestItem("1", "Item1"), new TestItem("2", "Item2"));
        when(mockCosmosContainer.queryItems(query, null, TestItem.class)).thenReturn(mockPagedIterable);
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.onePage(items));

        Stream<TestItem> stream = executor.streamItems(query, TestItem.class);

        assertNotNull(stream);
        List<TestItem> result = stream.toList();
        assertEquals(2, result.size());
        verify(mockCosmosContainer).queryItems(query, null, TestItem.class);
    }

    @Test
    public void testStreamItemsWithStringQueryAndOptions() {
        String query = "SELECT * FROM c";
        List<TestItem> items = Arrays.asList(new TestItem("1", "Item1"), new TestItem("2", "Item2"));
        when(mockCosmosContainer.queryItems(query, queryRequestOptions, TestItem.class)).thenReturn(mockPagedIterable);
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.onePage(items));

        Stream<TestItem> stream = executor.streamItems(query, queryRequestOptions, TestItem.class);

        assertNotNull(stream);
        List<TestItem> result = stream.toList();
        assertEquals(2, result.size());
        verify(mockCosmosContainer).queryItems(query, queryRequestOptions, TestItem.class);
    }

    // Additional contracts

    /**
     * Regression: abacus-query 4.9.x renders Boolean IS/IS NOT conditions as inline truth-value keywords
     * ({@code x IS TRUE}) instead of binding a parameter ({@code x IS ?}). Cosmos DB has no IS TRUE/IS FALSE
     * syntax (400 Bad Request when the stream is consumed), so they must be rewritten to comparisons.
     */
    @Test
    public void testBooleanIsPredicatesUseCosmosComparisonSyntax() {
        final List<String> queries = captureConditionQueries(executor, Filters.isTrue("active"), Filters.isFalse("active"), Filters.is("active", true),
                Filters.isNot("active", true), Filters.isNot("active", false), Filters.and(Filters.isTrue("active"), Filters.eq("id", "1")));

        assertEquals("SELECT * FROM test_item c WHERE c.active = true", queries.get(0));
        assertEquals("SELECT * FROM test_item c WHERE c.active = false", queries.get(1));
        assertEquals("SELECT * FROM test_item c WHERE c.active = true", queries.get(2));
        assertEquals("SELECT * FROM test_item c WHERE c.active != true", queries.get(3));
        assertEquals("SELECT * FROM test_item c WHERE c.active != false", queries.get(4));
        assertEquals("SELECT * FROM test_item c WHERE (c.active = true) AND (c.id = @p0)", queries.get(5));
    }

    /**
     * Every coalesce shape that is combined with a bound parameter, rendered one by one so that each is proven on its own (the earlier code
     * counted each {@code ??} as two placeholders and rejected every one of them with "Query parameter count mismatch"): a coalesce
     * before or after the bound condition, a chained coalesce, no spaces around {@code ??}, and several bound values. The last entry
     * pins that a coalesce without any bound parameter was, and still is, passed through unchanged.
     */
    @Test
    public void testCoalesceWithBoundParametersEveryShape_coverageDC() {
        final List<String> rendered = new java.util.ArrayList<>();

        for (final com.landawn.abacus.query.condition.Condition condition : List.of(Filters.and(Filters.eq("id", "1"), Filters.expr("(score ?? 0) > 1")),
                Filters.and(Filters.expr("(score ?? 0) > 1"), Filters.eq("id", "1")),
                Filters.and(Filters.eq("id", "1"), Filters.expr("(score ?? bonus ?? 0) > 1")),
                Filters.and(Filters.eq("id", "1"), Filters.expr("(score??0) > 1")),
                Filters.and(Filters.between("id", "a", "b"), Filters.expr("(name ?? '') != ''"), Filters.in("name", Arrays.asList("x", "y"))),
                Filters.expr("(score ?? 0) > 1"))) {
            rendered.add(renderQueryOrFailure_coverageDC(condition));
        }

        assertEquals(List.of("SELECT * FROM test_item c WHERE (c.id = @p0) AND ((c.score ?? 0) > 1) [1]", //
                "SELECT * FROM test_item c WHERE ((c.score ?? 0) > 1) AND (c.id = @p0) [1]", //
                "SELECT * FROM test_item c WHERE (c.id = @p0) AND ((c.score ?? c.bonus ?? 0) > 1) [1]", //
                "SELECT * FROM test_item c WHERE (c.id = @p0) AND ((c.score??0) > 1) [1]", //
                "SELECT * FROM test_item c WHERE (c.id BETWEEN @p0 AND @p1) AND ((c.name ?? '') != '') AND (c.name IN (@p2, @p3)) [a, b, x, y]", //
                "SELECT * FROM test_item c WHERE (c.score ?? 0) > 1 []"), rendered);
    }

    /** Regression: a keyword-named Boolean property also needs its alias after a logical operator. */
    @Test
    public void testKeywordBooleanPropertiesAfterLogicalOperators() {
        final List<String> queries = captureConditionQueries(executor, Filters.expr("active AND order"), Filters.expr("active OR group"),
                Filters.expr("NOT having"));

        assertEquals("SELECT * FROM test_item c WHERE c.active AND c[\"order\"]", queries.get(0));
        assertEquals("SELECT * FROM test_item c WHERE c.active OR c[\"group\"]", queries.get(1));
        assertEquals("SELECT * FROM test_item c WHERE NOT c.having", queries.get(2));
    }

    /** Logical token recognition is case-insensitive and applies at each operand in a compound expression. */
    @Test
    public void testKeywordBooleanPropertiesInMixedCaseAndNestedExpressions() {
        final List<String> queries = captureConditionQueries(executor, Filters.expr("active And order"), Filters.expr("Not group"),
                Filters.expr("order AND group OR NOT having"), Filters.expr("active AND NOT (order OR group)"));

        assertEquals("SELECT * FROM test_item c WHERE c.active and c[\"order\"]", queries.get(0));
        assertEquals("SELECT * FROM test_item c WHERE not c[\"group\"]", queries.get(1));
        assertEquals("SELECT * FROM test_item c WHERE c[\"order\"] AND c[\"group\"] OR NOT c.having", queries.get(2));
        assertEquals("SELECT * FROM test_item c WHERE c.active AND NOT (c[\"order\"] OR c[\"group\"])", queries.get(3));
    }

    @Test
    public void testKeywordNamedPropertiesAreStillAliasQualified() {
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.noPages());
        final org.mockito.ArgumentCaptor<SqlQuerySpec> specCaptor = org.mockito.ArgumentCaptor.forClass(SqlQuerySpec.class);
        when(mockCosmosContainer.queryItems(specCaptor.capture(), any(), eq(TestItem.class))).thenReturn(mockPagedIterable);

        executor.streamItems(Filters.eq("order", 1), TestItem.class).toList();
        executor.streamItems(Filters.isNull("group"), TestItem.class).toList();
        executor.streamItems(Filters.expr("score > order"), TestItem.class).toList();
        executor.streamItems(Filters.expr("order NOT IN (1, 2)"), TestItem.class).toList();
        executor.streamItems(Filters.eq("c", 1), TestItem.class).toList();
        executor.streamItems(Filters.expr("score = in"), TestItem.class).toList();
        executor.streamItems(Filters.expr("score = null"), TestItem.class).toList();
        executor.streamItems(Filters.expr("IS_DEFINED(order)"), TestItem.class).toList();
        executor.streamItems(Filters.expr("order AND active"), TestItem.class).toList();
        executor.streamItems(Filters.expr("value is null"), TestItem.class).toList();

        // Reserved-word property names use the bracket accessor (c.order is a Cosmos DB syntax error).
        assertEquals("SELECT * FROM test_item c WHERE c[\"order\"] = @p0", specCaptor.getAllValues().get(0).getQueryText());
        assertEquals("SELECT * FROM test_item c WHERE IS_NULL(c[\"group\"])", specCaptor.getAllValues().get(1).getQueryText());
        assertEquals("SELECT * FROM test_item c WHERE c.score > c[\"order\"]", specCaptor.getAllValues().get(2).getQueryText());
        assertEquals("SELECT * FROM test_item c WHERE c[\"order\"] NOT IN (1, 2)", specCaptor.getAllValues().get(3).getQueryText());
        assertEquals("SELECT * FROM test_item c WHERE c.c = @p0", specCaptor.getAllValues().get(4).getQueryText());
        assertEquals("SELECT * FROM test_item c WHERE c.score = c[\"in\"]", specCaptor.getAllValues().get(5).getQueryText());
        assertEquals("SELECT * FROM test_item c WHERE c.score = null", specCaptor.getAllValues().get(6).getQueryText());
        assertEquals("SELECT * FROM test_item c WHERE IS_DEFINED(c[\"order\"])", specCaptor.getAllValues().get(7).getQueryText());
        assertEquals("SELECT * FROM test_item c WHERE c[\"order\"] AND c.active", specCaptor.getAllValues().get(8).getQueryText());
        assertEquals("SELECT * FROM test_item c WHERE IS_NULL(c[\"value\"])", specCaptor.getAllValues().get(9).getQueryText());
    }

    /** Regression: the coalesce operator creates operand positions on both sides without changing literal semantics. */
    @Test
    public void testKeywordPropertiesAroundCoalesceOperators() {
        final List<String> queries = captureConditionQueries(executor, Filters.expr("order ?? false"), Filters.expr("active ?? group"),
                Filters.expr("(order ?? group) ?? having"), Filters.expr("active AND (order ?? false) OR (group ?? having)"),
                Filters.expr("null ?? undefined ?? true ?? false"));

        assertEquals("SELECT * FROM test_item c WHERE c[\"order\"] ?? false", queries.get(0));
        assertEquals("SELECT * FROM test_item c WHERE c.active ?? c[\"group\"]", queries.get(1));
        assertEquals("SELECT * FROM test_item c WHERE (c[\"order\"] ?? c[\"group\"]) ?? c.having", queries.get(2));
        assertEquals("SELECT * FROM test_item c WHERE c.active AND (c[\"order\"] ?? false) OR (c[\"group\"] ?? c.having)", queries.get(3));
        assertEquals("SELECT * FROM test_item c WHERE null ?? undefined ?? true ?? false", queries.get(4));
    }

    /** Regression: BETWEEN accepts property expressions for both bounds, including keyword-named properties. */
    @Test
    public void testKeywordPropertiesAsBetweenBounds() {
        final List<String> queries = captureConditionQueries(executor, Filters.expr("score BETWEEN order AND group"),
                Filters.expr("score NOT BETWEEN order AND group"), Filters.expr("score Between order And group"), Filters.expr("score BETWEEN 1 AND 10"));

        assertEquals("SELECT * FROM test_item c WHERE c.score BETWEEN c[\"order\"] AND c[\"group\"]", queries.get(0));
        assertEquals("SELECT * FROM test_item c WHERE c.score NOT BETWEEN c[\"order\"] AND c[\"group\"]", queries.get(1));
        assertEquals("SELECT * FROM test_item c WHERE c.score between c[\"order\"] and c[\"group\"]", queries.get(2));
        assertEquals("SELECT * FROM test_item c WHERE c.score BETWEEN 1 AND 10", queries.get(3));
    }

    /**
     * Every ESCAPE shape compared as one list, so each is proven on its own (the sliceT/verifyCN tests stop at their first assertion
     * in earlier versions, which qualified every keyword below as {@code c.escape}): single- and double-quoted escape literal, mixed keyword case,
     * NOT LIKE, two LIKE ... ESCAPE predicates in one expression, and next to a bound parameter. The last two entries pin that a
     * property named {@code escape} that is not followed by a string literal is still qualified.
     */
    @Test
    public void testLikeEscapeKeywordEveryShapeIsNotAliasQualified_coverageDC() {
        final List<String> queries = captureConditionQueries(executor, Filters.expr("name LIKE 'a!%' ESCAPE '!'"), Filters.expr("name LIKE 'a!%' ESCAPE \"!\""),
                Filters.expr("name LIKE 'a!%' Escape '!'"), Filters.expr("name NOT LIKE 'a!_' escape '!'"),
                Filters.expr("(name LIKE 'a!%' ESCAPE '!') OR (id LIKE 'b!_%' ESCAPE '!')"),
                Filters.and(Filters.eq("id", "1"), Filters.expr("name LIKE 'a!%' ESCAPE '!'")), Filters.expr("name = escape"),
                Filters.expr("escape LIKE 'a%'"));

        assertEquals(List.of("SELECT * FROM test_item c WHERE c.name LIKE 'a!%' escape '!'", //
                "SELECT * FROM test_item c WHERE c.name LIKE 'a!%' escape \"!\"", //
                "SELECT * FROM test_item c WHERE c.name LIKE 'a!%' escape '!'", //
                "SELECT * FROM test_item c WHERE c.name NOT LIKE 'a!_' escape '!'", //
                "SELECT * FROM test_item c WHERE (c.name LIKE 'a!%' escape '!') OR (c.id LIKE 'b!_%' escape '!')", //
                "SELECT * FROM test_item c WHERE (c.id = @p0) AND (c.name LIKE 'a!%' escape '!')", //
                "SELECT * FROM test_item c WHERE c.name = c[\"escape\"]", //
                "SELECT * FROM test_item c WHERE c[\"escape\"] LIKE 'a%'"), queries);
    }

    /** Regression: the {@code ESCAPE} keyword of a raw Cosmos {@code LIKE ... ESCAPE '!'} predicate was alias-qualified as {@code c.escape}. */
    @Test
    public void testLikeEscapeKeywordIsNotAliasQualified_sliceT() {
        final List<String> queries = captureConditionQueries(executor, Filters.expr("name LIKE 'a!%' ESCAPE '!'"),
                Filters.expr("name NOT LIKE 'a!_' escape '!' AND id = '1'"), Filters.eq("escape", 1), Filters.isNull("escape"),
                Filters.expr("IS_DEFINED(escape) AND id = escape"), Filters.expr("id = '1' AND NOT escape"));

        // SNAKE_CASE lower-cases the keyword token; Cosmos DB keywords are case-insensitive.
        assertEquals("SELECT * FROM test_item c WHERE c.name LIKE 'a!%' escape '!'", queries.get(0));
        assertEquals("SELECT * FROM test_item c WHERE c.name NOT LIKE 'a!_' escape '!' AND c.id = '1'", queries.get(1));
        // A property that is merely named "escape" is still qualified (with the bracket accessor, as ESCAPE is a reserved word).
        assertEquals("SELECT * FROM test_item c WHERE c[\"escape\"] = @p0", queries.get(2));
        assertEquals("SELECT * FROM test_item c WHERE IS_NULL(c[\"escape\"])", queries.get(3));
        assertEquals("SELECT * FROM test_item c WHERE IS_DEFINED(c[\"escape\"]) AND c.id = c[\"escape\"]", queries.get(4));
        assertEquals("SELECT * FROM test_item c WHERE c.id = '1' AND NOT c[\"escape\"]", queries.get(5));
    }

    /** The ESCAPE keyword rule with extra whitespace or a double-quoted escape literal, next to a bound parameter, and under every naming policy. */
    @Test
    public void testLikeEscapeKeywordSpacingAndNamingPolicies_verifyCN() {
        final List<String> queries = captureConditionQueries(executor, Filters.expr("name LIKE 'a!%' ESCAPE    '!'"),
                Filters.expr("name LIKE 'a!%' ESCAPE\"!\""), Filters.and(Filters.eq("id", "1"), Filters.expr("name LIKE '%!_x' ESCAPE '!'")));

        assertEquals("SELECT * FROM test_item c WHERE c.name LIKE 'a!%' escape '!'", queries.get(0));
        assertEquals("SELECT * FROM test_item c WHERE c.name LIKE 'a!%' escape\"!\"", queries.get(1));
        assertEquals("SELECT * FROM test_item c WHERE (c.id = @p0) AND (c.name LIKE '%!_x' escape '!')", queries.get(2));

        final List<String> screaming = captureConditionQueries(new CosmosContainerExecutor(mockCosmosContainer, NamingPolicy.SCREAMING_SNAKE_CASE),
                Filters.expr("name LIKE 'a!%' ESCAPE '!'"), Filters.expr("name like 'a!%' escape '!'"), Filters.eq("escape", 1));

        assertEquals("SELECT * FROM TEST_ITEM c WHERE c.NAME LIKE 'a!%' ESCAPE '!'", screaming.get(0));
        assertEquals("SELECT * FROM TEST_ITEM c WHERE c.NAME LIKE 'a!%' ESCAPE '!'", screaming.get(1));
        assertEquals("SELECT * FROM TEST_ITEM c WHERE c[\"ESCAPE\"] = @p0", screaming.get(2));

        final List<String> camel = captureConditionQueries(new CosmosContainerExecutor(mockCosmosContainer, NamingPolicy.CAMEL_CASE),
                Filters.expr("name LIKE 'a!%' ESCAPE '!'"), Filters.expr("escape = 'x'"));

        assertEquals("SELECT * FROM testItem c WHERE c.name LIKE 'a!%' escape '!'", camel.get(0));
        assertEquals("SELECT * FROM testItem c WHERE c[\"escape\"] = 'x'", camel.get(1));
    }

    /**
     * Regression: Cosmos DB literals ({@code true}, {@code false}, {@code null}, {@code undefined}) are case-sensitive
     * and must be lower case, but SCREAMING_SNAKE_CASE upper-cases every token of a raw expression. A keyword-named
     * property path ({@code null.x}) is still alias-qualified and keeps its spelling; a bare literal spelling that is not a property of
     * the entity is the literal, also from a value condition ({@code Filters.eq("null", 1)} renders {@code null = @p0}, as of the
     * 2026-11-20 change).
     */
    @Test
    public void testLiteralKeywordsAreLowerCasedForCosmos() {
        final CosmosContainerExecutor screamingExecutor = new CosmosContainerExecutor(mockCosmosContainer, NamingPolicy.SCREAMING_SNAKE_CASE);

        final List<String> queries = captureConditionQueries(screamingExecutor, Filters.expr("active = true AND deleted = false"),
                Filters.expr("score = null OR score = undefined"), Filters.isTrue("active"), Filters.isNull("score"), Filters.eq("null.x", 1),
                Filters.eq("null", 1));

        assertEquals("SELECT * FROM TEST_ITEM c WHERE c.ACTIVE = true AND c.DELETED = false", queries.get(0));
        assertEquals("SELECT * FROM TEST_ITEM c WHERE c.SCORE = null OR c.SCORE = undefined", queries.get(1));
        assertEquals("SELECT * FROM TEST_ITEM c WHERE c.ACTIVE = true", queries.get(2));
        assertEquals("SELECT * FROM TEST_ITEM c WHERE IS_NULL(c.SCORE)", queries.get(3));
        assertEquals("SELECT * FROM TEST_ITEM c WHERE c.NULL.X = @p0", queries.get(4));
        assertEquals("SELECT * FROM TEST_ITEM c WHERE null = @p0", queries.get(5));
    }

    /** Adding logical operand positions must preserve literals, real operators, existing aliases, and quoted text. */
    @Test
    public void testLogicalOperandQualificationPreservesOtherExpressionTokens() {
        final List<String> queries = captureConditionQueries(executor, Filters.expr("active AND true OR NOT false"),
                Filters.expr("active AND null OR undefined"), Filters.expr("order NOT IN (1, 2) AND group IS NOT NULL"), Filters.expr("active AND c.order"),
                Filters.expr("name = 'AND order OR group NOT having' AND active"));

        assertEquals("SELECT * FROM test_item c WHERE c.active AND true OR NOT false", queries.get(0));
        assertEquals("SELECT * FROM test_item c WHERE c.active AND null OR undefined", queries.get(1));
        assertEquals("SELECT * FROM test_item c WHERE c[\"order\"] NOT IN (1, 2) AND NOT IS_NULL(c[\"group\"])", queries.get(2));
        assertEquals("SELECT * FROM test_item c WHERE c.active AND c[\"order\"]", queries.get(3));
        assertEquals("SELECT * FROM test_item c WHERE c.name = 'AND order OR group NOT having' AND c.active", queries.get(4));
    }

    @Test
    public void testRawExpressionQualifiesFieldsAfterLogicalKeywordsAndPreservesExponent() {
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.noPages());
        final org.mockito.ArgumentCaptor<SqlQuerySpec> specCaptor = org.mockito.ArgumentCaptor.forClass(SqlQuerySpec.class);
        when(mockCosmosContainer.queryItems(specCaptor.capture(), any(), eq(TestItem.class))).thenReturn(mockPagedIterable);

        executor.streamItems(Filters.expr("active AND score > 1e2"), TestItem.class).toList();

        assertEquals("SELECT * FROM test_item c WHERE c.active AND c.score > 1e2", specCaptor.getValue().getQueryText());
    }

    @Test
    public void testReadAllItemsWithOptions() {
        when(mockCosmosContainer.readAllItems(partitionKey, queryRequestOptions, TestItem.class)).thenReturn(mockPagedIterable);

        CosmosPagedIterable<TestItem> response = executor.readAllItems(partitionKey, queryRequestOptions, TestItem.class);

        assertEquals(mockPagedIterable, response);
        verify(mockCosmosContainer).readAllItems(partitionKey, queryRequestOptions, TestItem.class);
    }

    @Test
    public void testReadAllItemsWithoutOptions() {
        when(mockCosmosContainer.readAllItems(partitionKey, TestItem.class)).thenReturn(mockPagedIterable);

        CosmosPagedIterable<TestItem> response = executor.readAllItems(partitionKey, TestItem.class);

        assertEquals(mockPagedIterable, response);
        verify(mockCosmosContainer).readAllItems(partitionKey, TestItem.class);
    }

    // Null-argument guards. The Cosmos SDK does not reject these eagerly: a null id is reported as a
    // 404, a null partition key as an UnsupportedOperationException, a null result type only fails on
    // getItem(), and the query/read-all methods return a lazy iterable/stream. They are checked here.

    @Test
    public void testReadItemRejectsNullArguments() {
        assertThrows(IllegalArgumentException.class, () -> executor.readItem(null, partitionKey, TestItem.class));
        assertThrows(IllegalArgumentException.class, () -> executor.readItem("id1", null, TestItem.class));
        assertThrows(IllegalArgumentException.class, () -> executor.readItem("id1", partitionKey, (Class<TestItem>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.readItem(null, partitionKey, itemRequestOptions, TestItem.class));
        assertThrows(IllegalArgumentException.class, () -> executor.readItem("id1", null, itemRequestOptions, TestItem.class));
        assertThrows(IllegalArgumentException.class, () -> executor.readItem("id1", partitionKey, itemRequestOptions, (Class<TestItem>) null));
    }

    @Test
    public void testReadItemWithOptions() {
        String itemId = "itemId";
        when(mockCosmosContainer.readItem(itemId, partitionKey, itemRequestOptions, TestItem.class)).thenReturn(mockItemResponse);

        CosmosItemResponse<TestItem> response = executor.readItem(itemId, partitionKey, itemRequestOptions, TestItem.class);

        assertEquals(mockItemResponse, response);
        verify(mockCosmosContainer).readItem(itemId, partitionKey, itemRequestOptions, TestItem.class);
    }

    @Test
    public void testReadItemWithoutOptions() {
        String itemId = "itemId";
        when(mockCosmosContainer.readItem(itemId, partitionKey, TestItem.class)).thenReturn(mockItemResponse);

        CosmosItemResponse<TestItem> response = executor.readItem(itemId, partitionKey, TestItem.class);

        assertEquals(mockItemResponse, response);
        verify(mockCosmosContainer).readItem(itemId, partitionKey, TestItem.class);
    }

    @Test
    public void testReadManyRejectsNullArguments() {
        assertThrows(IllegalArgumentException.class, () -> executor.readMany(null, TestItem.class));
        assertThrows(IllegalArgumentException.class, () -> executor.readMany(List.<CosmosItemIdentity> of(), (Class<TestItem>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.readMany(null, "sessionToken", TestItem.class));
        assertThrows(IllegalArgumentException.class, () -> executor.readMany(List.<CosmosItemIdentity> of(), "sessionToken", (Class<TestItem>) null));
    }

    @Test
    public void testReadManyWithoutSessionToken() {
        List<CosmosItemIdentity> itemIdentityList = Arrays.asList(new CosmosItemIdentity(partitionKey, "id1"), new CosmosItemIdentity(partitionKey, "id2"));
        when(mockCosmosContainer.readMany(itemIdentityList, TestItem.class)).thenReturn(mockFeedResponse);

        FeedResponse<TestItem> response = executor.readMany(itemIdentityList, TestItem.class);

        assertEquals(mockFeedResponse, response);
        verify(mockCosmosContainer).readMany(itemIdentityList, TestItem.class);
    }

    @Test
    public void testReadManyWithSessionToken() {
        List<CosmosItemIdentity> itemIdentityList = Arrays.asList(new CosmosItemIdentity(partitionKey, "id1"), new CosmosItemIdentity(partitionKey, "id2"));
        String sessionToken = "sessionToken";
        when(mockCosmosContainer.readMany(itemIdentityList, sessionToken, TestItem.class)).thenReturn(mockFeedResponse);

        FeedResponse<TestItem> response = executor.readMany(itemIdentityList, sessionToken, TestItem.class);

        assertEquals(mockFeedResponse, response);
        verify(mockCosmosContainer).readMany(itemIdentityList, sessionToken, TestItem.class);
    }

    @Test
    public void testReplaceItem() {
        String oldItemId = "oldId";
        when(mockCosmosContainer.replaceItem(testItem, oldItemId, partitionKey, itemRequestOptions)).thenReturn(mockItemResponse);

        CosmosItemResponse<TestItem> response = executor.replaceItem(oldItemId, partitionKey, testItem, itemRequestOptions);

        assertEquals(mockItemResponse, response);
        verify(mockCosmosContainer).replaceItem(testItem, oldItemId, partitionKey, itemRequestOptions);
    }

    /** Regression: a Cosmos user-defined-function call ({@code udf.name(...)}) must not be alias-qualified as a property path. */
    @Test
    public void testUdfCallsAreNotAliasQualified() {
        final List<String> queries = captureConditionQueries(executor, Filters.expr("udf.tax(price) > 1"), Filters.expr("udf.x IS NULL"));

        assertEquals("SELECT * FROM test_item c WHERE udf.tax(c.price) > 1", queries.get(0));
        // Without a call, "udf" is an ordinary property path (written with the bracket accessor, as udf is a reserved word).
        assertEquals("SELECT * FROM test_item c WHERE IS_NULL(c[\"udf\"].x)", queries.get(1));
    }

    // ---- 2026-10-24 sliceE ----

    /**
     * Regression: a property named like a Cosmos DB reserved word was rendered in dot notation ({@code c.value}, {@code c.desc}),
     * which the Cosmos DB grammar rejects (its identifier token excludes keywords and non-ASCII characters; the query reference
     * requires bracket notation for such a name), so the query failed with a syntax error. Covers mapped properties in conditions
     * and projections under every naming policy, unmapped names and nested path segments in raw expressions, and what stays in dot
     * notation: a function name after {@code udf.}, quoted text, names that merely contain a keyword, and the upper-case spelling
     * of a case-sensitive literal.
     */
    @Test
    public void testReservedWordPropertyNamesUseBracketAccessor_sliceE() {
        final CosmosContainerExecutor screaming = new CosmosContainerExecutor(mockCosmosContainer, NamingPolicy.SCREAMING_SNAKE_CASE);
        final CosmosContainerExecutor camel = new CosmosContainerExecutor(mockCosmosContainer, NamingPolicy.CAMEL_CASE);

        org.junit.jupiter.api.Assertions.assertAll(
                () -> assertEquals("SELECT * FROM reserved_word_item c WHERE (c[\"value\"] = @p0) AND (IS_NULL(c[\"desc\"])) AND (c.label = @p1)",
                        captureQuery_sliceE(executor, null, Filters.and(Filters.eq("value", 1), Filters.isNull("desc"), Filters.eq("label", "x")),
                                ReservedWordItem.class)),
                () -> assertEquals(
                        "SELECT VALUE { \"id\": c.id, \"value\": c[\"value\"], \"desc\": c[\"desc\"] } FROM reserved_word_item c WHERE c[\"value\"] > @p0",
                        captureQuery_sliceE(executor, List.of("id", "value", "desc"), Filters.gt("value", 1), ReservedWordItem.class)),
                () -> assertEquals("SELECT VALUE { \"value\": c[\"VALUE\"] } FROM RESERVED_WORD_ITEM c WHERE NOT IS_NULL(c[\"DESC\"])",
                        captureQuery_sliceE(screaming, List.of("value"), Filters.isNotNull("desc"), ReservedWordItem.class)),
                () -> assertEquals("SELECT * FROM reservedWordItem c WHERE c[\"value\"] BETWEEN @p0 AND @p1",
                        captureQuery_sliceE(camel, null, Filters.between("value", 1, 2), ReservedWordItem.class)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.tags[0][\"order\"] = 1 AND c.meta[\"top\"] > 2 AND c[\"rank\"] < 3",
                        captureQuery_sliceE(executor, null, Filters.expr("tags[0].order = 1 AND meta.top > 2 AND rank < 3"), TestItem.class)),
                // A name outside the grammar's ASCII identifier token needs the bracket accessor too.
                () -> assertEquals("SELECT * FROM test_item c WHERE c.meta[\"prénom\"] = 'x' AND c.tags[0][\"a$b\"] = 1",
                        captureQuery_sliceE(executor, null, Filters.expr("meta.prénom = 'x' AND tags[0].a$b = 1"), TestItem.class)),
                () -> assertEquals("SELECT * FROM test_item c WHERE udf.like(c.name) AND c.name = 'c.value' AND c.values = 1 AND c.topic = 2",
                        captureQuery_sliceE(executor, null, Filters.expr("udf.like(name) AND name = 'c.value' AND values = 1 AND topic = 2"), TestItem.class)),
                () -> assertEquals("SELECT * FROM TEST_ITEM c WHERE c.NULL.X = @p0",
                        captureQuery_sliceE(screaming, null, Filters.eq("null.x", 1), TestItem.class)));
    }

    /**
     * Regression: the FROM source was the entity's table name, which Cosmos DB ignores but parses as an identifier path. A
     * reserved-word name ({@code FROM order c} for an entity {@code Order}) was a syntax error for every Condition-based query, and a
     * dotted {@code @Table} name ({@code FROM sales.orders c}) iterated the {@code orders} property of each item instead of the items.
     * Such a source is dropped ({@code FROM c}); a plain, non-reserved name is kept.
     */
    @Test
    public void testReservedOrNonIdentifierTableNamesAreDroppedFromTheFromClause_sliceE() {
        final CosmosContainerExecutor screaming = new CosmosContainerExecutor(mockCosmosContainer, NamingPolicy.SCREAMING_SNAKE_CASE);

        org.junit.jupiter.api.Assertions.assertAll(
                () -> assertEquals("SELECT * FROM c WHERE c.id = @p0", captureQuery_sliceE(executor, null, Filters.eq("id", "1"), Order.class)),
                () -> assertEquals("SELECT * FROM c", captureQuery_sliceE(executor, null, null, Order.class)),
                () -> assertEquals("SELECT * FROM c WHERE c.ID = @p0", captureQuery_sliceE(screaming, null, Filters.eq("id", "1"), Order.class)),
                () -> assertEquals("SELECT VALUE { \"id\": c.id } FROM c WHERE c.id = @p0",
                        captureQuery_sliceE(executor, List.of("id"), Filters.eq("id", "1"), Value.class)),
                () -> assertEquals("SELECT * FROM c WHERE c.id = @p0", captureQuery_sliceE(executor, null, Filters.eq("id", "1"), DottedTableItem.class)),
                () -> assertEquals("SELECT * FROM c WHERE c.id = @p0", captureQuery_sliceE(executor, null, Filters.eq("id", "1"), DashedTableItem.class)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.id = @p0", captureQuery_sliceE(executor, null, Filters.eq("id", "1"), TestItem.class)),
                () -> assertEquals("SELECT * FROM TEST_ITEM c", captureQuery_sliceE(screaming, null, null, TestItem.class)));
    }

    /**
     * Regression: the IS NULL operand scan recognized AND/OR/NOT only between spaces, so a keyword glued to a closing parenthesis or
     * literal, or to the opening parenthesis of its operand, let the scan run on to WHERE: {@code (score = 1)AND name IS NULL} became
     * {@code IS_NULL((c.score = 1)AND c.name)}, which Cosmos DB evaluates as false for every item (no rows, no error). Identifiers that
     * merely start or end with those letters remain part of the operand.
     */
    @Test
    public void testIsNullOperandScanStopsAtGluedLogicalKeywords_sliceE() {
        final List<String> queries = captureConditionQueries(executor, Filters.expr("(score = 1)AND name IS NULL"),
                Filters.expr("(score = 1)or name IS NOT NULL"), Filters.expr("score = 'a'AND name IS NULL"), Filters.expr("IS_DEFINED(score)AND name IS NULL"),
                Filters.expr("NOT(name) IS NULL"), Filters.expr("score = 1 AND NOT(name) IS NOT NULL"), Filters.expr("band IS NULL AND notes IS NULL"));

        org.junit.jupiter.api.Assertions.assertAll(() -> assertEquals("SELECT * FROM test_item c WHERE (c.score = 1)AND IS_NULL(c.name)", queries.get(0)),
                () -> assertEquals("SELECT * FROM test_item c WHERE (c.score = 1)or NOT IS_NULL(c.name)", queries.get(1)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = 'a'AND IS_NULL(c.name)", queries.get(2)),
                () -> assertEquals("SELECT * FROM test_item c WHERE IS_DEFINED(c.score)AND IS_NULL(c.name)", queries.get(3)),
                () -> assertEquals("SELECT * FROM test_item c WHERE NOT IS_NULL((c.name))", queries.get(4)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = 1 AND NOT NOT IS_NULL((c.name))", queries.get(5)),
                () -> assertEquals("SELECT * FROM test_item c WHERE IS_NULL(c.band) AND IS_NULL(c.notes)", queries.get(6)));
    }

    @SuppressWarnings("unchecked")
    private <T> String captureQuery_sliceE(final CosmosContainerExecutor cosmosExecutor, final Collection<String> selectPropNames,
            final com.landawn.abacus.query.condition.Condition condition, final Class<T> targetClass) {
        final CosmosPagedIterable<T> rows = mock(CosmosPagedIterable.class);
        when(rows.streamByPage()).thenAnswer(CosmosPagedTestSupport.noPages());
        final org.mockito.ArgumentCaptor<SqlQuerySpec> specCaptor = org.mockito.ArgumentCaptor.forClass(SqlQuerySpec.class);
        when(mockCosmosContainer.queryItems(specCaptor.capture(), any(), eq(targetClass))).thenReturn(rows);

        cosmosExecutor.streamItems(selectPropNames, condition, targetClass).toList();

        return specCaptor.getValue().getQueryText();
    }

    // ---- 2026-10-24 verify6 ----

    /**
     * Regression: the bracket-accessor rewrite skipped a property name that starts with {@code $} (as in the common JSON
     * {@code $type}), so {@code c.$type} stayed in dot notation although {@code $} is not part of the Cosmos DB grammar's identifier
     * token (no {@code $} token exists at all), and the query failed with a syntax error. A {@code $} inside a name was already
     * bracketed.
     */
    @Test
    public void testDollarLeadingPropertyNamesUseBracketAccessor_verify6() {
        final List<String> queries = captureConditionQueries(executor, Filters.expr("c.$type = 'x'"), Filters.expr("tags[0].$type IS NULL"),
                Filters.expr("name = 'c.$type' AND c.$ = 1"));

        org.junit.jupiter.api.Assertions.assertAll(() -> assertEquals("SELECT * FROM test_item c WHERE c[\"$type\"] = 'x'", queries.get(0)),
                () -> assertEquals("SELECT * FROM test_item c WHERE IS_NULL(c.tags[0][\"$type\"])", queries.get(1)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.name = 'c.$type' AND c[\"$\"] = 1", queries.get(2)));
    }

    // ---- 2026-10-24 r2 sliceE ----

    /**
     * Regression: AND, OR and BETWEEN followed by a sign, a decimal point or a bracket were read as arithmetic on a property named
     * like the keyword, so {@code score BETWEEN -1 AND 1} became {@code c.score c["BETWEEN"] -1 AND 1} and
     * {@code score > 1 AND -score < 0} became {@code c.score > 1 c["AND"] -c.score < 0}, which Cosmos DB rejects; an IS NULL operand
     * after such an AND swallowed the whole preceding predicate. After a complete operand those words are the keyword; a property
     * named like one is still qualified where an operand is expected.
     */
    @Test
    public void testLogicalKeywordBeforeSignedOrLiteralOperandIsNotQualified_r2sliceE() {
        final List<String> queries = captureConditionQueries(executor, Filters.expr("score BETWEEN -1 AND 1"), Filters.expr("score NOT BETWEEN -1 AND +1"),
                Filters.expr("score > 1 AND -score < 0"), Filters.expr("score = 1 or .5 < score"), Filters.expr("score = 1 AND [1, 2] = tags"),
                Filters.expr("score = 1 AND -score IS NULL"), Filters.expr("score = order AND -score < 0"), Filters.expr("(score)OR -1 > score"),
                Filters.expr("order - 1 > 0 AND between - 1 > 0"), Filters.expr("score = value AND -score < 0 OR score = in OR -1 > score"));
        final List<String> screaming = captureConditionQueries(new CosmosContainerExecutor(mockCosmosContainer, NamingPolicy.SCREAMING_SNAKE_CASE),
                Filters.expr("score BETWEEN -1 AND 1"), Filters.expr("score > 1 and -score < 0"));

        org.junit.jupiter.api.Assertions.assertAll(() -> assertEquals("SELECT * FROM test_item c WHERE c.score BETWEEN -1 AND 1", queries.get(0)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score NOT BETWEEN -1 AND +1", queries.get(1)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score > 1 AND -c.score < 0", queries.get(2)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = 1 or .5 < c.score", queries.get(3)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = 1 AND [1, 2] = c.tags", queries.get(4)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = 1 AND IS_NULL(-c.score)", queries.get(5)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = c[\"order\"] AND -c.score < 0", queries.get(6)),
                () -> assertEquals("SELECT * FROM test_item c WHERE (c.score)OR -1 > c.score", queries.get(7)),
                // Where an operand is expected, a keyword-named property followed by arithmetic is still a property.
                () -> assertEquals("SELECT * FROM test_item c WHERE c[\"order\"] - 1 > 0 AND c[\"between\"] - 1 > 0", queries.get(8)),
                // A keyword-named property (value, in) also completes the operand before AND/OR.
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = c[\"value\"] AND -c.score < 0 OR c.score = c[\"in\"] OR -1 > c.score",
                        queries.get(9)),
                () -> assertEquals("SELECT * FROM TEST_ITEM c WHERE c.SCORE BETWEEN -1 AND 1", screaming.get(0)),
                () -> assertEquals("SELECT * FROM TEST_ITEM c WHERE c.SCORE > 1 AND -c.SCORE < 0", screaming.get(1)));
    }

    /**
     * Regression: NOT before a sign or decimal literal was read as a property named NOT ({@code NOT -score > 0} became
     * {@code c["NOT"] -c.score > 0}), valid arithmetic on a missing property that silently matches nothing. A path or comparison on a
     * property named {@code not} is still qualified.
     */
    @Test
    public void testUnaryNotBeforeSignedOperandIsNotQualified_r2sliceE() {
        final List<String> queries = captureConditionQueries(executor, Filters.expr("NOT -score > 0"), Filters.expr("score > 1 AND not +score > 5"),
                Filters.expr("NOT .5 > score"), Filters.expr("NOT -score IS NULL"), Filters.expr("not.x = 1 AND not = 2"));

        org.junit.jupiter.api.Assertions.assertAll(() -> assertEquals("SELECT * FROM test_item c WHERE NOT -c.score > 0", queries.get(0)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score > 1 AND not +c.score > 5", queries.get(1)),
                () -> assertEquals("SELECT * FROM test_item c WHERE NOT .5 > c.score", queries.get(2)),
                () -> assertEquals("SELECT * FROM test_item c WHERE NOT IS_NULL(-c.score)", queries.get(3)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c[\"not\"].x = 1 AND c[\"not\"] = 2", queries.get(4)));
    }

    /** Pins the subquery-as-SQL-text form the Condition-based streamItems Javadoc recommends: its {@code ?} is bound as a parameter. */
    @Test
    public void testSubqueryTextWithParametersIsBound_r2sliceE() {
        assertEquals("SELECT * FROM test_item c WHERE EXISTS (SELECT VALUE 1 FROM t IN c.tags WHERE t = @p0) [x]",
                renderQueryOrFailure_coverageDC(Filters.exists(Filters.subQuery("SELECT VALUE 1 FROM t IN c.tags WHERE t = ?", List.of("x")))));
    }

    // ---- 2026-10-24 r2verify2 ----

    /**
     * Regression of the NOT-before-sign rule above: right after an operator, a property named {@code not} followed by a sign
     * ({@code score = not - 1}) was read as the logical keyword ({@code c.score = not - 1}, NOT of a number: always undefined, so the
     * query silently matched nothing) instead of {@code c.score = c["not"] - 1}. At the start of an operand NOT stays the keyword.
     */
    @Test
    public void testPropertyNamedNotAfterOperatorBeforeSignIsQualified_r2verify2() {
        final List<String> queries = captureConditionQueries(executor, Filters.expr("score = not - 1"), Filters.expr("score > not + .5"),
                Filters.expr("score * not - 1 > 0 AND NOT -score > 0"), Filters.expr("-not - 1 > 0"), Filters.expr("score || not - 1 = 'x'"),
                Filters.expr("(score ?? not - 1) > 0"));

        org.junit.jupiter.api.Assertions.assertAll(() -> assertEquals("SELECT * FROM test_item c WHERE c.score = c[\"not\"] - 1", queries.get(0)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score > c[\"not\"] + .5", queries.get(1)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score * c[\"not\"] - 1 > 0 AND NOT -c.score > 0", queries.get(2)),
                () -> assertEquals("SELECT * FROM test_item c WHERE -c[\"not\"] - 1 > 0", queries.get(3)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score || c[\"not\"] - 1 = 'x'", queries.get(4)),
                () -> assertEquals("SELECT * FROM test_item c WHERE (c.score ?? c[\"not\"] - 1) > 0", queries.get(5)));
    }

    // ---- 2026-10-27 sliceE ----

    /**
     * Regression: right after an operator, NOT followed by the start of another operand was read as a property named NOT, so
     * {@code active = NOT deleted} became {@code c.active = c["NOT"] c.deleted} and {@code score != NOT EXISTS(...)} became
     * {@code c.score != c["NOT"] EXISTS(...)}: two juxtaposed operands, which Cosmos DB rejects as a syntax error. There NOT is the unary
     * keyword. Where a property named {@code not} completes the operand (before AND, NOT IN, a sign or a subscript) it is still qualified.
     */
    @Test
    public void testUnaryNotAfterOperatorBeforeOperandIsNotQualified_sliceE() {
        final List<String> queries = captureConditionQueries(executor, Filters.expr("active = NOT deleted"),
                Filters.expr("score != NOT EXISTS(SELECT VALUE t FROM t IN c.tags WHERE t = 1)"), Filters.expr("flag = NOT true"),
                Filters.expr("name = not 'x' OR score > NOT 1"), Filters.expr("active = NOT NOT deleted"), Filters.expr("active = NOT deleted IS NULL"),
                Filters.expr("active = NOT IS_DEFINED(score) AND flag = NOT udf.fn(score)"), Filters.expr("score = not AND active"),
                Filters.expr("score = not NOT IN (1, 2)"), Filters.expr("score = not - 1 OR score = not[0]"));
        final List<String> screaming = captureConditionQueries(new CosmosContainerExecutor(mockCosmosContainer, NamingPolicy.SCREAMING_SNAKE_CASE),
                Filters.expr("active = NOT deleted"));

        org.junit.jupiter.api.Assertions.assertAll(() -> assertEquals("SELECT * FROM test_item c WHERE c.active = NOT c.deleted", queries.get(0)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score != NOT EXISTS(SELECT value t FROM t IN c.tags WHERE t = 1)", queries.get(1)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.flag = NOT true", queries.get(2)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.name = not 'x' OR c.score > NOT 1", queries.get(3)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active = NOT NOT c.deleted", queries.get(4)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active = NOT IS_NULL(c.deleted)", queries.get(5)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active = NOT IS_DEFINED(c.score) AND c.flag = NOT udf.fn(c.score)", queries.get(6)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = c[\"not\"] AND c.active", queries.get(7)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = c[\"not\"] NOT IN (1, 2)", queries.get(8)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = c[\"not\"] - 1 OR c.score = c[\"not\"][0]", queries.get(9)),
                () -> assertEquals("SELECT * FROM TEST_ITEM c WHERE c.ACTIVE = NOT c.DELETED", screaming.get(0)));
    }

    /**
     * Covers the remaining follower classes of the unary-NOT rule (review 2026-10-27 r2E): after an operator, NOT before an object,
     * a parameter, a bitwise NOT, a double-quoted string or a name merely starting like a keyword is the keyword (each was a syntax
     * error, c["NOT"] juxtaposed with the operand), also after other comparison and arithmetic operators; a property named
     * {@code not} is kept before IN, LIKE, BETWEEN, NOT LIKE, NOT BETWEEN, a conditional {@code ?} and a bitwise operator.
     */
    @Test
    public void testUnaryNotFollowerClassesAfterAnOperator_r2E() {
        final List<String> queries = captureConditionQueries(executor, Filters.expr("active = NOT {\"a\": 1}"), Filters.expr("active = NOT @x"),
                Filters.expr("score = NOT ~score"), Filters.expr("name = NOT \"x\""), Filters.expr("score * NOT 1 > 0 OR score % NOT 2 > 0 OR score <= NOT 3"),
                Filters.expr("active = NOT inside"), Filters.expr("score = not IN (1, 2)"), Filters.expr("name = not LIKE 'a%'"),
                Filters.expr("score = not BETWEEN 1 AND 2"), Filters.expr("name = not NOT LIKE 'a%' OR score = not NOT BETWEEN 1 AND 2"),
                Filters.expr("score = not ? 1 : 2"), Filters.expr("score = not | 1"));

        org.junit.jupiter.api.Assertions.assertAll(() -> assertEquals("SELECT * FROM test_item c WHERE c.active = NOT {\"a\": 1}", queries.get(0)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active = NOT @x", queries.get(1)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = NOT ~c.score", queries.get(2)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.name = NOT \"x\"", queries.get(3)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score * NOT 1 > 0 OR c.score % NOT 2 > 0 OR c.score <= NOT 3", queries.get(4)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active = NOT c.inside", queries.get(5)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = c[\"not\"] IN (1, 2)", queries.get(6)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.name = c[\"not\"] LIKE 'a%'", queries.get(7)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = c[\"not\"] BETWEEN 1 AND 2", queries.get(8)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.name = c[\"not\"] NOT LIKE 'a%' OR c.score = c[\"not\"] NOT BETWEEN 1 AND 2",
                        queries.get(9)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = c[\"not\"] ? 1 : 2", queries.get(10)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = c[\"not\"] | 1", queries.get(11)));
    }

    /**
     * Regression: the unary-NOT rule took every ESCAPE after NOT as the keyword that continues a predicate, but
     * ESCAPE is a keyword only before a string literal ({@code LIKE 'a!%' ESCAPE '!'}); anywhere else it is a property name. So
     * after an operator {@code active = NOT escape} read NOT as a property and juxtaposed two operands
     * ({@code c.active = c["NOT"] c["escape"]}), which Cosmos DB rejects. NOT is now the keyword there, and an ESCAPE followed by a
     * string literal still keeps a property named {@code not} before it.
     */
    @Test
    public void testUnaryNotBeforeAPropertyNamedEscape() {
        final List<String> queries = captureConditionQueries(executor, Filters.expr("active = NOT escape"), Filters.expr("active = NOT escape.city"),
                Filters.expr("active = NOT escape AND x = 1"), Filters.expr("active = NOT escape['k']"), Filters.expr("active = NOT ESCAPE"),
                Filters.expr("score = not ESCAPE '!'"), Filters.expr("score = not escape \"!\""), Filters.expr("name LIKE 'a!%' ESCAPE '!'"),
                Filters.expr("id = '1' AND NOT escape"));

        org.junit.jupiter.api.Assertions.assertAll(() -> assertEquals("SELECT * FROM test_item c WHERE c.active = NOT c[\"escape\"]", queries.get(0)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active = NOT c[\"escape\"].city", queries.get(1)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active = NOT c[\"escape\"] AND c.x = 1", queries.get(2)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active = NOT c[\"escape\"]['k']", queries.get(3)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active = NOT c[\"escape\"]", queries.get(4)),
                // Pins: ESCAPE before a string literal is the keyword, so a property named not before it is still qualified.
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = c[\"not\"] escape '!'", queries.get(5)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = c[\"not\"] escape \"!\"", queries.get(6)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.name LIKE 'a!%' escape '!'", queries.get(7)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.id = '1' AND NOT c[\"escape\"]", queries.get(8)));
    }

    /**
     * Pins the two followers the unary-NOT rule leaves to the identifier scan, which keeps a name before {@code (} (a
     * function call) or before {@code :} right after {@code &#123;} or a comma (an object key) as written. NOT before {@code (} is
     * therefore always the keyword: after an operator, after AND/OR, nested, glued to the parenthesis or as a conditional's branch;
     * every output parses with the Cosmos DB grammar. Before a ternary's {@code :} a property named {@code not} (the conditional's
     * true branch) is qualified like any other operand; it used to stay bare, which Cosmos DB rejects as a syntax error.
     */
    @Test
    public void testUnaryNotBeforeParenthesisOrColonIsLeftAsWritten_fixC() {
        final List<String> queries = captureConditionQueries(executor, Filters.expr("active = NOT (deleted = true)"),
                Filters.expr("active = NOT(deleted = true)"), Filters.expr("active AND NOT (deleted = true)"), Filters.expr("active OR NOT(deleted = true)"),
                Filters.expr("active = NOT (NOT (deleted))"), Filters.expr("NOT(NOT(deleted)) OR score >= NOT (1)"),
                Filters.expr("NOT (deleted = true) AND active"), Filters.expr("flag ? NOT (deleted = true) : active"),
                Filters.expr("{\"a\": NOT deleted} = {\"a\": true}"), Filters.expr("active = flag ? not : deleted"), Filters.expr("(flag ? not : score) = 1"));
        final List<String> screaming = captureConditionQueries(new CosmosContainerExecutor(mockCosmosContainer, NamingPolicy.SCREAMING_SNAKE_CASE),
                Filters.expr("active = NOT (deleted = true)"), Filters.expr("active AND NOT(NOT(deleted))"));

        org.junit.jupiter.api.Assertions.assertAll(() -> assertEquals("SELECT * FROM test_item c WHERE c.active = NOT (c.deleted = true)", queries.get(0)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active = NOT(c.deleted = true)", queries.get(1)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active AND NOT (c.deleted = true)", queries.get(2)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active OR NOT(c.deleted = true)", queries.get(3)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active = NOT (NOT (c.deleted))", queries.get(4)),
                () -> assertEquals("SELECT * FROM test_item c WHERE NOT(NOT(c.deleted)) OR c.score >= NOT (1)", queries.get(5)),
                () -> assertEquals("SELECT * FROM test_item c WHERE NOT (c.deleted = true) AND c.active", queries.get(6)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.flag ? NOT (c.deleted = true) : c.active", queries.get(7)),
                // NOT after an object key's colon is the keyword as well.
                () -> assertEquals("SELECT * FROM test_item c WHERE {\"a\": NOT c.deleted} = {\"a\": true}", queries.get(8)),
                // A name before ':' is an object key only right after '{' or ','; a conditional's true branch named not is a property.
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active = c.flag ? c[\"not\"] : c.deleted", queries.get(9)),
                () -> assertEquals("SELECT * FROM test_item c WHERE (c.flag ? c[\"not\"] : c.score) = 1", queries.get(10)),
                () -> assertEquals("SELECT * FROM TEST_ITEM c WHERE c.ACTIVE = NOT (c.DELETED = true)", screaming.get(0)),
                () -> assertEquals("SELECT * FROM TEST_ITEM c WHERE c.ACTIVE AND NOT(NOT(c.DELETED))", screaming.get(1)));
    }

    /**
     * Pins the conditional-operator and sub-entity rules documented on
     * {@link CosmosContainerExecutor#streamItems(com.landawn.abacus.query.condition.Condition, Class)}: a {@code ?} conditional operator
     * is not a placeholder, also when the condition carries parameter values (it counted as one before 2026-11-20, so this failed with a
     * count mismatch), {@code IIF} works too, and a condition on a path through a bean-typed property addresses the document path
     * ({@code c.home_address.city} for {@code homeAddress.city}; before 2026-11-21 it was rendered with the sub-entity class's table
     * name, {@code c.sub_entity_address.city}) while selecting through it is rejected; a {@code @Column}-annotated bean property is an
     * ordinary path and the bracket accessor is sent as written.
     */
    @Test
    public void testDocumentedConditionalOperatorAndSubEntityPathLimitations_sliceE() {
        org.junit.jupiter.api.Assertions
                .assertAll(
                        () -> assertEquals("SELECT * FROM test_item c WHERE (c.id = @p0) AND ((c.flag ? c.name : c.id) = 'a')",
                                captureQuery_sliceE(executor, null, Filters.and(Filters.eq("id", "x"), Filters.expr("(flag ? name : id) = 'a'")),
                                        TestItem.class)),
                        () -> assertEquals("SELECT * FROM test_item c WHERE (c.id = @p0) AND (IIF(c.flag, c.name, c.id) = 'a')",
                                captureQuery_sliceE(executor, null, Filters.and(Filters.eq("id", "x"), Filters.expr("IIF(flag, name, id) = 'a'")),
                                        TestItem.class)),
                        () -> assertEquals("SELECT * FROM test_item c WHERE (c.flag ? c.name : c.id) = 'a'",
                                captureQuery_sliceE(executor, null, Filters.expr("(flag ? name : id) = 'a'"), TestItem.class)),
                        () -> assertEquals("SELECT * FROM sub_entity_owner c WHERE c.home_address.city = @p0",
                                captureQuery_sliceE(executor, null, Filters.eq("homeAddress.city", "x"), SubEntityOwner.class)),
                        () -> assertEquals("SELECT * FROM sub_entity_owner c WHERE c[\"homeAddress\"][\"city\"] = 'x'",
                                captureQuery_sliceE(executor, null, Filters.expr("c[\"homeAddress\"][\"city\"] = 'x'"), SubEntityOwner.class)),
                        () -> assertEquals("SELECT * FROM column_address_owner c WHERE c.home_address.city = @p0",
                                captureQuery_sliceE(executor, null, Filters.eq("homeAddress.city", "x"), ColumnAddressOwner.class)),
                        () -> assertEquals("SELECT VALUE { \"id\": c.id, \"homeAddress\": c.home_address } FROM column_address_owner c",
                                captureQuery_sliceE(executor, List.of("id", "homeAddress"), null, ColumnAddressOwner.class)),
                        // selecting through a sub-entity property is rejected (the value could not be read back into the entity)
                        () -> assertTrue(assertThrows(IllegalArgumentException.class,
                                () -> executor.streamItems(List.of("id", "homeAddress.city"), null, SubEntityOwner.class)).getMessage().contains("@Column")),
                        () -> assertTrue(
                                assertThrows(IllegalArgumentException.class, () -> executor.streamItems(List.of("homeAddress"), null, SubEntityOwner.class))
                                        .getMessage()
                                        .contains("bracket accessor")));
    }

    @Test
    public void testReadManyRejectsNullIdentityElement() {
        final List<CosmosItemIdentity> withNull = Arrays.asList(new CosmosItemIdentity(partitionKey, "id1"), null);

        assertThrows(IllegalArgumentException.class, () -> executor.readMany(withNull, TestItem.class));
        assertThrows(IllegalArgumentException.class, () -> executor.readMany(withNull, "session-1", TestItem.class));
        verifyNoInteractions(mockCosmosContainer);
    }

    @Test
    public void testProjectionAndClauseBoundariesIgnoreQuotedKeywordsCommasAndQuotes() {
        org.junit.jupiter.api.Assertions.assertAll(() -> assertEquals(
                "SELECT VALUE { \"whereNote\": c[\"ship WHERE available\"], \"fromStore\": c[\"ship FROM store\"], \"fullName\": c[\"last, first\"], \"asProp\": c[\"a AS b\"] } FROM quoted_column_item c WHERE c.score > 1",
                captureQuery_sliceE(executor, List.of("whereNote", "fromStore", "fullName", "asProp"), Filters.expr("score > 1"), QuotedColumnItem.class)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.id = @p0",
                        captureQuery_sliceE(executor, List.of("*"), Filters.eq("id", "1"), TestItem.class)));
    }

    @Test
    public void testKeywordPropertiesWithBitwiseConcatBracketObjectTernaryAndSpacedDots() {
        final List<String> queries = captureConditionQueries(executor, Filters.expr("desc || '-v2' = 'fast-v2'"), Filters.expr("('v-' || desc) = 'v-1'"),
                Filters.expr("(order | 1) = 3 AND (order & 1) = 1 AND (order ^ 1) = 0"), Filters.expr("flags = ~order AND flags = (1 | order)"),
                Filters.expr("[order, group] = tags"), Filters.expr("{\"k\": order} = meta"), Filters.expr("flag ? name : order"),
                Filters.expr("c. value = 1 AND c .order = 2 AND tags[0]. group = 3 AND order .value = 4"), Filters.expr("x = 1. OR active"));

        assertEquals("SELECT * FROM test_item c WHERE c[\"desc\"] || '-v2' = 'fast-v2'", queries.get(0));
        assertEquals("SELECT * FROM test_item c WHERE ('v-' || c[\"desc\"]) = 'v-1'", queries.get(1));
        assertEquals("SELECT * FROM test_item c WHERE (c[\"order\"] | 1) = 3 AND (c[\"order\"] & 1) = 1 AND (c[\"order\"] ^ 1) = 0", queries.get(2));
        assertEquals("SELECT * FROM test_item c WHERE c.flags = ~c[\"order\"] AND c.flags = (1 | c[\"order\"])", queries.get(3));
        assertEquals("SELECT * FROM test_item c WHERE [c[\"order\"], c[\"group\"]] = c.tags", queries.get(4));
        assertEquals("SELECT * FROM test_item c WHERE {\"k\": c[\"order\"]} = c.meta", queries.get(5));
        assertEquals("SELECT * FROM test_item c WHERE c.flag ? c.name : c[\"order\"]", queries.get(6));
        assertEquals("SELECT * FROM test_item c WHERE c[\"value\"] = 1 AND c[\"order\"] = 2 AND c.tags[0][\"group\"] = 3 AND c[\"order\"][\"value\"] = 4",
                queries.get(7));
        assertEquals("SELECT * FROM test_item c WHERE c.x = 1. OR c.active", queries.get(8));
    }

    @Test
    public void testIsNullAndIsPlaceholderBoundariesInComplexExpressions() {
        final List<String> queries = captureConditionQueries(executor, Filters.expr("x IS nullIf(y)"),
                Filters.exists(Filters.subQuery("SELECT VALUE is ?? 'none' FROM is IN c.tags")), Filters.expr("flag ? x IS NULL : false"),
                Filters.expr("{\"missing\": x IS NULL} = meta"), Filters.expr("{\"a\": 1} IS NULL"), Filters.expr("flag = x IS NULL"),
                Filters.expr("x ?? y IS NULL"));

        assertEquals("SELECT * FROM test_item c WHERE c.x IS nullIf(c.y)", queries.get(0));
        assertEquals("SELECT * FROM test_item c WHERE EXISTS (SELECT VALUE is ?? 'none' FROM is IN c.tags)", queries.get(1));
        assertEquals("SELECT * FROM test_item c WHERE c.flag ? IS_NULL(c.x) : false", queries.get(2));
        assertEquals("SELECT * FROM test_item c WHERE {\"missing\": IS_NULL(c.x)} = c.meta", queries.get(3));
        assertEquals("SELECT * FROM test_item c WHERE IS_NULL({\"a\": 1})", queries.get(4));
        assertEquals("SELECT * FROM test_item c WHERE c.flag = IS_NULL(c.x)", queries.get(5));
        assertEquals("SELECT * FROM test_item c WHERE IS_NULL(c.x ?? c.y)", queries.get(6));
    }

    /**
     * Regression guard: the IS NULL operand scan must tell a positional placeholder in operand position from a ternary conditional
     * delimiter. A scan that stopped at every standalone {@code ?} (an intermediate state of the ternary fix, never released) left
     * {@code (? IS NULL OR t = ?)} unrewritten as {@code (@p0 IS null OR ...)}, which Cosmos DB rejects. A placeholder stays inside the
     * operand, while a ternary conditional delimiter (after a complete operand and followed by text) ends it; the ternary cases are the
     * ones 70399ed got wrong.
     */
    @Test
    public void testIsNullOperandKeepsPlaceholderButStopsAtTernaryDelimiter() {
        final List<String> queries = captureConditionQueries(executor,
                Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE ? IS NULL", Arrays.asList("a"))),
                Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE (? IS NULL OR t = ?)", Arrays.asList("a", "a"))),
                Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE t.a + ? IS NULL", Arrays.asList("a"))),
                Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE t.a ?? ? IS NOT NULL", Arrays.asList("a"))),
                Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE t.b = 1 AND ? + t.a IS NULL", Arrays.asList("a"))),
                Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE t.a ??? IS NULL", Arrays.asList("a"))),
                Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE (t.flag ? t.a IS NULL : false)")),
                Filters.expr("flag ? x ?? y IS NULL : false"), Filters.expr("(flag) ? x IS NOT NULL : false"),
                Filters.expr("flag ?? other ? x IS NULL : false"));

        assertEquals("SELECT * FROM test_item c WHERE EXISTS (SELECT VALUE t FROM t IN c.tags WHERE IS_NULL(@p0))", queries.get(0));
        assertEquals("SELECT * FROM test_item c WHERE EXISTS (SELECT VALUE t FROM t IN c.tags WHERE (IS_NULL(@p0) OR t = @p1))", queries.get(1));
        assertEquals("SELECT * FROM test_item c WHERE EXISTS (SELECT VALUE t FROM t IN c.tags WHERE IS_NULL(t.a + @p0))", queries.get(2));
        assertEquals("SELECT * FROM test_item c WHERE EXISTS (SELECT VALUE t FROM t IN c.tags WHERE NOT IS_NULL(t.a ?? @p0))", queries.get(3));
        assertEquals("SELECT * FROM test_item c WHERE EXISTS (SELECT VALUE t FROM t IN c.tags WHERE t.b = 1 AND IS_NULL(@p0 + t.a))", queries.get(4));
        assertEquals("SELECT * FROM test_item c WHERE EXISTS (SELECT VALUE t FROM t IN c.tags WHERE IS_NULL(t.a ??@p0))", queries.get(5));
        assertEquals("SELECT * FROM test_item c WHERE EXISTS (SELECT VALUE t FROM t IN c.tags WHERE (t.flag ? IS_NULL(t.a) : false))", queries.get(6));
        assertEquals("SELECT * FROM test_item c WHERE c.flag ? IS_NULL(c.x ?? c.y) : false", queries.get(7));
        assertEquals("SELECT * FROM test_item c WHERE (c.flag) ? NOT IS_NULL(c.x) : false", queries.get(8));
        assertEquals("SELECT * FROM test_item c WHERE c.flag ?? c.other ? IS_NULL(c.x) : false", queries.get(9));
    }

    /**
     * Regression: an unmatched {@code [} (or {@code &#123;}) before the IS NULL operand ended the operand scan with an empty operand, so
     * {@code [x IS NULL]} stayed {@code [c.x IS null]}, which Cosmos DB rejects. It now bounds the operand like an unmatched {@code (}.
     */
    @Test
    public void testIsNullOperandStopsAtEnclosingArrayBracket() {
        final List<String> queries = captureConditionQueries(executor, Filters.expr("[x IS NULL]"), Filters.expr("ARRAY_CONTAINS([x IS NULL], true)"),
                Filters.expr("[1, x IS NOT NULL] = tags"), Filters.expr("{\"a\": [x IS NULL]} = meta"), Filters.expr("(x IS NULL)"));

        assertEquals("SELECT * FROM test_item c WHERE [IS_NULL(c.x)]", queries.get(0));
        assertEquals("SELECT * FROM test_item c WHERE ARRAY_CONTAINS([IS_NULL(c.x)], true)", queries.get(1));
        assertEquals("SELECT * FROM test_item c WHERE [1, NOT IS_NULL(c.x)] = c.tags", queries.get(2));
        assertEquals("SELECT * FROM test_item c WHERE {\"a\": [IS_NULL(c.x)]} = c.meta", queries.get(3));
        assertEquals("SELECT * FROM test_item c WHERE (IS_NULL(c.x))", queries.get(4));
    }

    /**
     * Regression: every name directly before {@code :} was treated as an object-literal key and left unqualified, so the true branch of
     * a ternary stayed bare ({@code flag ? b : d} rendered {@code c.flag ? b : c.d}). Only a name right after {@code &#123;} or a
     * comma is an object member key; real keys of an object literal stay unqualified.
     */
    @Test
    public void testTernaryTrueBranchIsQualifiedButObjectLiteralKeysAreNot() {
        final List<String> queries = captureConditionQueries(executor, Filters.expr("flag ? b : d"), Filters.expr("flag?b:d"),
                Filters.expr("flag ? a ?? b : d"), Filters.expr("flag ? order : d"), Filters.expr("{a: x} = meta"), Filters.expr("{\"k\": 1, b: x} = meta"),
                Filters.expr("{a: flag ? b : d, e: f} = meta"), Filters.expr("flag ? a ?? order : d"), Filters.expr("flag ? true : false"));

        assertEquals("SELECT * FROM test_item c WHERE c.flag ? c.b : c.d", queries.get(0));
        assertEquals("SELECT * FROM test_item c WHERE c.flag?c.b:c.d", queries.get(1));
        assertEquals("SELECT * FROM test_item c WHERE c.flag ? c.a ?? c.b : c.d", queries.get(2));
        assertEquals("SELECT * FROM test_item c WHERE c.flag ? c[\"order\"] : c.d", queries.get(3));
        assertEquals("SELECT * FROM test_item c WHERE {a: c.x} = c.meta", queries.get(4));
        assertEquals("SELECT * FROM test_item c WHERE {\"k\": 1, b: c.x} = c.meta", queries.get(5));
        assertEquals("SELECT * FROM test_item c WHERE {a: c.flag ? c.b : c.d, e: c.f} = c.meta", queries.get(6));
        assertEquals("SELECT * FROM test_item c WHERE c.flag ? c.a ?? c[\"order\"] : c.d", queries.get(7));
        assertEquals("SELECT * FROM test_item c WHERE c.flag ? true : false", queries.get(8));
    }

    /**
     * Regression: the VALUE-object projection split the select list at every comma, so a function call or subquery projection with
     * a comma inside parentheses ({@code concat(name, id)}) was cut apart and rejected with IllegalStateException. Commas now split
     * only at parenthesis/bracket/brace depth 0.
     */
    @Test
    public void testProjectionSplitsOnlyAtTopLevelCommas() {
        assertEquals("SELECT VALUE { \"concat(name, id)\": concat(c.name, c.id), \"id\": c.id } FROM test_item c",
                captureQuery_sliceE(executor, List.of("concat(name, id)", "id"), null, TestItem.class));
        assertEquals(
                "SELECT VALUE { \"name\": c.name, \"(SELECT VALUE COUNT(1) FROM t IN c.tags WHERE t > 1)\": "
                        + "(SELECT value COUNT(1) FROM t IN c.tags WHERE t > 1) } FROM test_item c",
                captureQuery_sliceE(executor, List.of("name", "(SELECT VALUE COUNT(1) FROM t IN c.tags WHERE t > 1)"), null, TestItem.class));
    }

    /**
     * Regression: a projection alias that contains a double quote or backslash (the expression text of an object-literal projection)
     * was copied into the VALUE-object key with SqlBuilder's doubled SQL quotes ({@code "{""a"": name}"}), which is not a valid JSON
     * string. The key is now JSON-escaped.
     */
    @Test
    public void testProjectionAliasIsJsonEscaped() {
        assertEquals("SELECT VALUE { \"{\\\"a\\\": name}\": {\"a\": c.name} } FROM test_item c",
                captureQuery_sliceE(executor, List.of("{\"a\": name}"), null, TestItem.class));
        assertEquals("SELECT VALUE { \"{\\\"a\\\\b\\\": name}\": {\"a\\b\": c.name} } FROM test_item c",
                captureQuery_sliceE(executor, List.of("{\"a\\b\": name}"), null, TestItem.class));
    }

    @Test
    public void testIsNullOperandKeepsShiftOperatorsButStopsAtComparisons() {
        final List<String> queries = captureConditionQueries(executor, Filters.expr("x >> 1 IS NULL"), Filters.expr("x << 2 IS NOT NULL"),
                Filters.expr("x >>> 3 IS NULL"), Filters.expr("x >> 1 IS NOT NULL"), Filters.expr("a > b IS NULL"), Filters.expr("a <= b IS NOT NULL"),
                Filters.expr("a <> b >> 1 IS NULL"), Filters.expr("(a > b) IS NULL"));

        assertEquals("SELECT * FROM test_item c WHERE IS_NULL(c.x >> 1)", queries.get(0));
        assertEquals("SELECT * FROM test_item c WHERE NOT IS_NULL(c.x << 2)", queries.get(1));
        assertEquals("SELECT * FROM test_item c WHERE IS_NULL(c.x >>> 3)", queries.get(2));
        assertEquals("SELECT * FROM test_item c WHERE NOT IS_NULL(c.x >> 1)", queries.get(3));
        assertEquals("SELECT * FROM test_item c WHERE c.a > IS_NULL(c.b)", queries.get(4));
        assertEquals("SELECT * FROM test_item c WHERE c.a <= NOT IS_NULL(c.b)", queries.get(5));
        assertEquals("SELECT * FROM test_item c WHERE c.a <> IS_NULL(c.b >> 1)", queries.get(6));
        assertEquals("SELECT * FROM test_item c WHERE IS_NULL((c.a > c.b))", queries.get(7));
    }

    public static class QuotedColumnItem {
        @com.landawn.abacus.annotation.Column("c[\"ship WHERE available\"]")
        private String whereNote;
        @com.landawn.abacus.annotation.Column("c[\"ship FROM store\"]")
        private String fromStore;
        @com.landawn.abacus.annotation.Column("c[\"last, first\"]")
        private String fullName;
        @com.landawn.abacus.annotation.Column("c[\"a AS b\"]")
        private String asProp;
        private int score;

        public String getAsProp() {
            return asProp;
        }

        public void setAsProp(final String asProp) {
            this.asProp = asProp;
        }

        public String getWhereNote() {
            return whereNote;
        }

        public void setWhereNote(final String whereNote) {
            this.whereNote = whereNote;
        }

        public String getFromStore() {
            return fromStore;
        }

        public void setFromStore(final String fromStore) {
            this.fromStore = fromStore;
        }

        public String getFullName() {
            return fullName;
        }

        public void setFullName(final String fullName) {
            this.fullName = fullName;
        }

        public int getScore() {
            return score;
        }

        public void setScore(final int score) {
            this.score = score;
        }
    }

    public static class ColumnAddressOwner {
        private String id;
        @com.landawn.abacus.annotation.Column
        private SubEntityAddress homeAddress;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public SubEntityAddress getHomeAddress() {
            return homeAddress;
        }

        public void setHomeAddress(final SubEntityAddress homeAddress) {
            this.homeAddress = homeAddress;
        }
    }

    public static class SubEntityAddress {
        private String city;

        public String getCity() {
            return city;
        }

        public void setCity(final String city) {
            this.city = city;
        }
    }

    public static class SubEntityOwner {
        private String id;
        private SubEntityAddress homeAddress;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public SubEntityAddress getHomeAddress() {
            return homeAddress;
        }

        public void setHomeAddress(final SubEntityAddress homeAddress) {
            this.homeAddress = homeAddress;
        }
    }

    public static class ReservedWordItem {
        private String id;
        private int value;
        private String desc;
        private String label;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public int getValue() {
            return value;
        }

        public void setValue(final int value) {
            this.value = value;
        }

        public String getDesc() {
            return desc;
        }

        public void setDesc(final String desc) {
            this.desc = desc;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    public static class Order {
        private String id;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }
    }

    public static class Value {
        private String id;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }
    }

    @com.landawn.abacus.annotation.Table("sales.orders")
    public static class DottedTableItem {
        private String id;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }
    }

    @com.landawn.abacus.annotation.Table("my-orders")
    public static class DashedTableItem {
        private String id;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }
    }

    private void testStreamItemsWithConditionAndNamingPolicy(NamingPolicy namingPolicy) {
        CosmosContainerExecutor executorWithPolicy = new CosmosContainerExecutor(mockCosmosContainer, namingPolicy);
        List<TestItem> items = Arrays.asList(new TestItem("1", "Item1"), new TestItem("2", "Item2"));
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.onePage(items));
        when(mockCosmosContainer.queryItems(any(SqlQuerySpec.class), any(), eq(TestItem.class))).thenReturn(mockPagedIterable);

        Stream<TestItem> stream = executorWithPolicy.streamItems(Filters.eq("id", "1"), TestItem.class);

        assertNotNull(stream);
        List<TestItem> result = stream.toList();
        assertEquals(2, result.size());
    }

    private List<String> captureConditionQueries(final CosmosContainerExecutor cosmosExecutor,
            final com.landawn.abacus.query.condition.Condition... conditions) {
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.noPages());
        final org.mockito.ArgumentCaptor<SqlQuerySpec> specCaptor = org.mockito.ArgumentCaptor.forClass(SqlQuerySpec.class);
        when(mockCosmosContainer.queryItems(specCaptor.capture(), any(), eq(TestItem.class))).thenReturn(mockPagedIterable);

        for (final com.landawn.abacus.query.condition.Condition condition : conditions) {
            cosmosExecutor.streamItems(condition, TestItem.class).toList();
        }

        return specCaptor.getAllValues().stream().map(SqlQuerySpec::getQueryText).toList();
    }

    private String renderQueryOrFailure_coverageDC(final com.landawn.abacus.query.condition.Condition condition) {
        when(mockPagedIterable.streamByPage()).thenAnswer(CosmosPagedTestSupport.noPages());
        final org.mockito.ArgumentCaptor<SqlQuerySpec> specCaptor = org.mockito.ArgumentCaptor.forClass(SqlQuerySpec.class);
        when(mockCosmosContainer.queryItems(specCaptor.capture(), any(), eq(TestItem.class))).thenReturn(mockPagedIterable);

        try {
            executor.streamItems(condition, TestItem.class).toList();
        } catch (final IllegalArgumentException e) {
            return "IllegalArgumentException: " + e.getMessage();
        }

        final SqlQuerySpec spec = specCaptor.getValue();
        return spec.getQueryText() + " " + spec.getParameters().stream().map(p -> p.getValue(Object.class)).toList();
    }

    private static void assertRejectedWithoutBuilderLeak(final Runnable action) {
        QueryBuilderLeakAssertions.assertRejectedWithoutBuilderLeak(IllegalArgumentException.class, action::run,
                "A rejected query must release the executor-owned builder");
    }

    // Test data class
    public static class TestItem {
        public String id;
        public String name;

        public TestItem() {
        }

        public TestItem(String id, String name) {
            this.id = id;
            this.name = name;
        }
    }
}
