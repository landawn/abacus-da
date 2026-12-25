/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.concurrent.Callable;

import org.bson.BsonDocument;
import org.bson.Document;
import org.bson.RawBsonDocument;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.landawn.abacus.util.ContinuableFuture;
import com.landawn.abacus.util.stream.Stream;
import com.mongodb.BasicDBObject;
import com.mongodb.client.MapReduceIterable;

class MongoDriverBoundaryTest extends MongoCollectionExecutorTestSupport {
    @Test
    void aNonListProjectionUsesTheFieldsInEncounterOrder() {
        final Document filter = new Document("active", true);
        final Document result = new Document("name", "Pat").append("age", 30);
        when(mockFindIterable.first()).thenReturn(result);
        assertSame(result, executor.findFirst(new LinkedHashSet<>(List.of("name", "age")), filter, Document.class).get());

        final ArgumentCaptor<Bson> projection = ArgumentCaptor.forClass(Bson.class);
        verify(mockFindIterable).projection(projection.capture());
        final BsonDocument fields = projection.getValue().toBsonDocument();
        assertEquals(List.of("name", "age"), List.copyOf(fields.keySet()));
        assertEquals(BsonDocument.parse("{name:1,age:1}"), fields);
    }

    @Test
    void anEmptyProjectionHasNoScalarButIsAValidZeroColumnRow() {
        when(mockFindIterable.first()).thenReturn(new Document());
        assertTrue(executor.findFirst(new Document(), String.class).isEmpty());
        assertEquals(0, executor.findFirst(new Document(), String[].class).get().length);
    }

    @Test
    void aPipelinePreservesFieldExpressionsInDriverDocumentsWithoutIds() {
        final BasicDBObject legacy = new BasicDBObject("cost", "$price");
        final RawBsonDocument raw = RawBsonDocument.parse("{total:'$cost'}");
        final List<Bson> stages = MongoCollectionSupport.updatePipeline(List.of(legacy, raw));
        assertEquals(2, stages.size());
        assertSame(legacy, ((Document) stages.getFirst()).get("$set"));
        assertSame(raw, ((Document) stages.getLast()).get("$set"));
        assertEquals(BsonDocument.parse("{'$set':{cost:'$price'}}"), stages.getFirst().toBsonDocument());
        assertEquals(BsonDocument.parse("{'$set':{total:'$cost'}}"), stages.getLast().toBsonDocument());
    }

    @Test
    void dottedColumnsRetainThePositionOfANullRow() {
        final var rows = Arrays.asList(new Document("a", new Document("city", "Paris")), null);
        final var data = MongoCollectionSupport.extractDottedColumns(List.of("a.city"), rows, Document.class);
        assertEquals(Arrays.asList("Paris", null), data.getColumn("a.city"));
    }

    @Test
    @SuppressWarnings({ "deprecation", "unchecked" })
    void documentMapReduceKeepsTheOriginalDriverRows() {
        final MapReduceIterable<Document> result = mock(MapReduceIterable.class);
        when(mockCollection.mapReduce("map", "reduce", Document.class)).thenReturn(result);
        when(result.iterator()).thenReturn(mockCursor);
        when(mockCursor.hasNext()).thenReturn(true, false);
        final Document row = new Document("_id", "Paris").append("value", 7);
        when(mockCursor.next()).thenReturn(row);
        try (var rows = executor.mapReduce("map", "reduce", Bson.class)) {
            assertSame(row, rows.toList().getFirst());
        }
        verify(mockCursor).close();
    }

    @Test
    @SuppressWarnings({ "deprecation", "unchecked" })
    void typedMapReduceConvertsTheValueColumnAndIgnoresTheGroupKey() {
        final MapReduceIterable<Document> result = mock(MapReduceIterable.class);
        when(mockCollection.mapReduce("map", "reduce", Document.class)).thenReturn(result);
        when(result.iterator()).thenReturn(mockCursor);
        when(mockCursor.hasNext()).thenReturn(true, false);
        when(mockCursor.next()).thenReturn(new Document("_id", "Paris").append("value", 7));
        try (var rows = executor.mapReduce("map", "reduce", Long.class)) {
            assertEquals(List.of(7L), rows.toList());
        }
        verify(mockCursor).close();
    }

    @Test
    @SuppressWarnings("unchecked")
    void failureWhileAttachingTheStreamClosesTheCursorEvenIfCancellationFails() {
        final ContinuableFuture<Stream<Document>> task = mock(ContinuableFuture.class);
        final IllegalStateException failure = new IllegalStateException("cannot observe submitted task");
        when(task.isDone()).thenThrow(failure);
        when(task.cancel(true)).thenThrow(new UnsupportedOperationException("cannot cancel"));
        when(mockAsyncExecutor.getExecutor()).thenReturn(Runnable::run);
        when(mockAsyncExecutor.execute(any(Callable.class))).thenAnswer(invocation -> {
            // The worker has published the stream, but thenUse still needs to inspect the delegate.
            invocation.getArgument(0, Callable.class).call();
            return task;
        });

        assertSame(failure, assertThrows(IllegalStateException.class, () -> executor.async().stream(new Document())));
        verify(task).cancel(true);
        verify(mockCursor).close();
    }
}
