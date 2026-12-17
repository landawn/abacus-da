package com.landawn.abacus.da.aws.dynamodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Arrays;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;

import com.amazonaws.services.dynamodbv2.AmazonDynamoDBClient;
import com.amazonaws.services.dynamodbv2.model.QueryResult;
import com.landawn.abacus.da.aws.dynamodb.v2.AsyncDynamoDBExecutor;
import com.landawn.abacus.util.Dataset;

import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.QueryRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;

class DynamoDBQueryWindowTest {
    // Repeated get(i) on a linked list is quadratic. Count accesses structurally, independent of timing.
    private static <V> List<Map<String, V>> sequentialPage(final V first, final V second) {
        final List<Map<String, V>> items = new LinkedList<>() {
            @Override
            public Map<String, V> get(final int index) {
                throw new AssertionError("Indexed access at row " + index);
            }
        };
        items.add(Map.of("outside", first));
        items.add(Map.of("id", first));
        items.add(Map.of("id", second));
        items.add(Map.of("after", second));
        return items;
    }

    @Test
    void listAndDatasetVisitOnlyTheRequestedSequentialWindow() {
        final var legacy = sequentialPage(new com.amazonaws.services.dynamodbv2.model.AttributeValue("A"),
                new com.amazonaws.services.dynamodbv2.model.AttributeValue("B"));
        assertEquals(List.of("A", "B"), DynamoDBExecutor.toList(legacy, 1, 2, String.class));
        assertEquals(List.of("id"), DynamoDBExecutor.extractData(legacy, 1, 2).columnNames());

        final QueryResponse page = mock(QueryResponse.class);
        when(page.hasItems()).thenReturn(true);
        when(page.items()).thenReturn(sequentialPage(AttributeValue.fromS("A"), AttributeValue.fromS("B")));
        assertEquals(List.of("A", "B"), com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toList(page, 1, 2, String.class));
        assertEquals(List.of("id"), com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.extractData(page, 1, 2).columnNames());
    }

    @Test
    void legacyQueryDecodesAResponseBeforeTheNextRequestAndPadsSparseRows() {
        final AmazonDynamoDBClient client = mock(AmazonDynamoDBClient.class);
        final var request = new com.amazonaws.services.dynamodbv2.model.QueryRequest().withTableName("users");
        final var first = new com.amazonaws.services.dynamodbv2.model.AttributeValue("first");
        final var last = new com.amazonaws.services.dynamodbv2.model.AttributeValue("last");
        final QueryResult page = new QueryResult().withItems(List.of(Map.of(), Map.of("id", first))).withLastEvaluatedKey(Map.of("id", last));
        when(client.query(any(com.amazonaws.services.dynamodbv2.model.QueryRequest.class))).thenReturn(page).thenAnswer(call -> {
            first.setS("reused");
            return new QueryResult().withItems(List.of(Map.of("note", last), Map.of(), Map.of("id", last), Map.of()));
        });

        try (DynamoDBExecutor executor = new DynamoDBExecutor(client)) {
            assertSparseRows(executor.query(request));
        }
    }

    @Test
    void sparsePagesMaintainFirstSeenColumnOrderAndNullGapsAcrossBothV2Clients() throws Exception {
        final QueryRequest request = QueryRequest.builder().tableName("users").build();
        final AttributeValue first = AttributeValue.fromS("first");
        final AttributeValue last = AttributeValue.fromS("last");
        final QueryResponse page = QueryResponse.builder().items(List.of(Map.of(), Map.of("id", first))).lastEvaluatedKey(Map.of("id", first)).build();
        final QueryResponse filtered = QueryResponse.builder().lastEvaluatedKey(Map.of("id", last)).build();
        final QueryResponse end = QueryResponse.builder().items(List.of(Map.of("note", last), Map.of(), Map.of("id", last), Map.of())).build();
        final DynamoDbClient sync = mock(DynamoDbClient.class);
        final DynamoDbAsyncClient async = mock(DynamoDbAsyncClient.class);
        when(sync.query(any(QueryRequest.class))).thenReturn(page, filtered, end);
        when(async.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(page))
                .thenReturn(CompletableFuture.completedFuture(filtered))
                .thenReturn(CompletableFuture.completedFuture(end));

        try (var client = new com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor(sync);
             AsyncDynamoDBExecutor asyncClient = client.async(async)) {
            assertSparseRows(client.query(request));
            assertSparseRows(asyncClient.query(request).get(5, TimeUnit.SECONDS));
        }
    }

    private static void assertSparseRows(final Dataset data) {
        assertEquals(List.of("id", "note"), data.columnNames());
        assertEquals(Arrays.asList(null, "first", null, null, "last", null), data.getColumn("id"));
        assertEquals(Arrays.asList(null, null, "last", null, null, null), data.getColumn("note"));
    }

    @Test
    void malformedAttributeFailsBeforeRequestingMorePages() {
        final QueryRequest request = QueryRequest.builder().tableName("users").build();
        final QueryResponse bad = QueryResponse.builder()
                .items(List.of(Map.of("id", AttributeValue.builder().build())))
                .lastEvaluatedKey(Map.of("id", AttributeValue.fromS("more")))
                .build();
        final QueryResponse end = QueryResponse.builder().build();
        final DynamoDbClient sync = mock(DynamoDbClient.class);
        final DynamoDbAsyncClient async = mock(DynamoDbAsyncClient.class);
        when(sync.query(any(QueryRequest.class))).thenReturn(bad, end);
        when(async.query(any(QueryRequest.class))).thenReturn(CompletableFuture.completedFuture(bad)).thenReturn(CompletableFuture.completedFuture(end));

        try (var client = new com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor(sync);
             AsyncDynamoDBExecutor asyncClient = client.async(async)) {
            assertThrows(IllegalArgumentException.class, () -> client.query(request));
            final CompletableFuture<Dataset> response = asyncClient.query(request);
            assertInstanceOf(IllegalArgumentException.class, assertThrows(ExecutionException.class, () -> response.get(5, TimeUnit.SECONDS)).getCause());
            verify(sync).query(any(QueryRequest.class));
            verify(async).query(any(QueryRequest.class));
        }
    }
}
