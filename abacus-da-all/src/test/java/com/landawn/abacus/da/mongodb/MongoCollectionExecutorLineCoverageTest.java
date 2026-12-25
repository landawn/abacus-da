/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Method;
import java.util.Collections;
import java.util.List;
import java.util.logging.Level;
import java.util.logging.Logger;

import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.da.aws.dynamodb.DynamoDBExecutorLineCoverageTest;
import com.landawn.abacus.logging.LoggerFactory;
import com.landawn.abacus.util.u.Optional;
import com.landawn.abacus.util.function.Function;
import com.landawn.abacus.util.stream.Stream;
import com.mongodb.MongoNamespace;

class MongoCollectionExecutorLineCoverageTest extends MongoCollectionExecutorTestSupport {

    @Test
    void scalarMapperDefersNullPropertyValidationUntilARealRowArrives() throws Exception {
        final Method factory = MongoCollectionExecutor.class.getDeclaredMethod("singleFieldScalarMapper", String.class, Class.class);
        factory.setAccessible(true);
        @SuppressWarnings("unchecked")
        final Function<Document, String> mapper = (Function<Document, String>) factory.invoke(null, null, String.class);

        assertNull(mapper.apply(null));
        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> mapper.apply(new Document("name", "Ada")));
        assertTrue(failure.getMessage().contains("propName"));
    }

    @Test
    void singleFieldStreamMapsANullDocumentToNull() {
        when(mockCollection.getNamespace()).thenReturn(new MongoNamespace("demo", "people"));
        when(mockCursor.hasNext()).thenReturn(true, false);
        when(mockCursor.next()).thenReturn(null);

        final List<String> names;
        try (Stream<String> rows = executor.stream(List.of("name"), new Document("id", "1"), null, String.class)) {
            names = rows.toList();
        }

        assertEquals(Collections.singletonList(null), names);
    }

    @Test
    void executeQueryLogsWhenDebugIsEnabled() {
        final Level previous = DynamoDBExecutorLineCoverageTest.enableDebug(MongoCollectionExecutor.class);
        when(mockCollection.getNamespace()).thenReturn(new MongoNamespace("demo", "people")).thenReturn(null);
        when(mockFindIterable.first()).thenReturn(new Document("name", "Ada"), new Document("name", "Lin"));

        try {
            assertTrue(LoggerFactory.getLogger(MongoCollectionExecutor.class).isDebugEnabled());
            final Optional<String> found = executor.findFirst((Bson) null, new Document("id", "1"), (Bson) null, String.class);
            assertEquals("Ada", found.orElse(null));
            // A collection wrapper without a namespace must also work with debug logging enabled.
            assertEquals("Lin", executor.findFirst((Bson) null, new Document("id", "2"), (Bson) null, String.class).get());
        } finally {
            Logger.getLogger(MongoCollectionExecutor.class.getName()).setLevel(previous);
        }

        verify(mockCollection, times(2)).find(any(Bson.class));
        verify(mockCollection, times(2)).getNamespace();
    }
}
