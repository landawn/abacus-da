/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.mongodb.reactivestreams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Method;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

import org.bson.Document;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.util.function.Function;

class ReactiveMongoCollectionExecutorLineCoverageTest extends MockitoTestBase {

    @Test
    @SuppressWarnings("unchecked")
    void projectionMappersDistinguishMissingRowsFromInvalidPropertyNames() throws Exception {
        final Method selected = MongoCollectionExecutor.class.getDeclaredMethod("toEntity", Class.class, Collection.class);
        selected.setAccessible(true);
        final Function<Document, String> invalid = (Function<Document, String>) selected.invoke(null, String.class, Collections.singletonList(null));
        final Function<Document, String> nested = (Function<Document, String>) selected.invoke(null, String.class, List.of("person.name"));
        final Document row = new Document("person", new Document("name", "Ada"));

        assertNull(invalid.apply(null));
        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> invalid.apply(row));
        assertTrue(failure.getMessage().contains("propName"));
        assertNull(nested.apply(null));
        assertNull(nested.apply(new Document()));
        assertEquals("Ada", nested.apply(row));
    }

    @Test
    void objectTargetPreservesTheEntireDocumentEvenForASingleField() throws Exception {
        final Method plain = MongoCollectionExecutor.class.getDeclaredMethod("toEntity", Class.class);
        plain.setAccessible(true);
        @SuppressWarnings("unchecked")
        final Function<Document, Object> mapper = (Function<Document, Object>) plain.invoke(null, Object.class);
        final Document row = new Document("name", "Ada");

        assertSame(row, mapper.apply(row));
        row.append("age", 35);
        assertSame(row, mapper.apply(row));
    }

    @Test
    void nullDocumentMappersReturnNull() throws Exception {
        final Method selected = MongoCollectionExecutor.class.getDeclaredMethod("toEntity", Class.class, Collection.class);
        final Method plain = MongoCollectionExecutor.class.getDeclaredMethod("toEntity", Class.class);
        selected.setAccessible(true);
        plain.setAccessible(true);

        @SuppressWarnings("unchecked")
        final Function<Document, String> selectedMapper = (Function<Document, String>) selected.invoke(null, String.class, List.of("name"));
        @SuppressWarnings("unchecked")
        final Function<Document, String> plainMapper = (Function<Document, String>) plain.invoke(null, String.class);

        assertNull(selectedMapper.apply(null));
        assertNull(plainMapper.apply(null));
        assertNull(plainMapper.apply(new Document()));
    }
}
