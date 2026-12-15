/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.Serializable;
import java.lang.reflect.Method;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.bson.BSONObject;
import org.bson.BasicBSONObject;
import org.bson.Document;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.TypeReference;
import com.mongodb.BasicDBObject;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.MongoIterable;

class MongoDBBaseLineCoverageTest extends MockitoTestBase {

    @Test
    void substitutedGenericArrayAndInnerClassHaveTheSameTypeNamesAsJavaDeclarations() throws Exception {
        final Method substitute = MongoDBBase.class.getDeclaredMethod("substituteTypeVariables", java.lang.reflect.Type.class, Map.class, boolean.class);
        substitute.setAccessible(true);
        final var bindings = Map.of(GenericFields.class.getTypeParameters()[0], Long.class);

        for (final String field : List.of("entries", "rows", "keys", "lower")) {
            final var template = GenericFields.class.getDeclaredField(field).getGenericType();
            final var expected = ConcreteFields.class.getDeclaredField(field).getGenericType();
            final var resolved = (java.lang.reflect.Type) substitute.invoke(null, template, bindings, true);
            assertEquals(expected.getTypeName(), resolved.getTypeName(), field);
        }
    }

    @Test
    void recursiveTypeBoundsStopAtTheRawClassAndIndependentBoundsRetainTheirArguments() throws Exception {
        final Method substitute = MongoDBBase.class.getDeclaredMethod("substituteTypeVariables", java.lang.reflect.Type.class, Map.class, boolean.class);
        substitute.setAccessible(true);
        final var bounds = Bounds.class.getTypeParameters();
        for (int i = 0; i < 3; i++) {
            assertEquals(Comparable.class, substitute.invoke(null, bounds[i], Map.of(), true));
        }
        final var independent = (java.lang.reflect.Type) substitute.invoke(null, bounds[3], Map.of(), true);
        assertEquals("java.util.List<java.lang.Number>", independent.getTypeName());
    }

    @Test
    void toDocumentRejectsABeanThatHasNoGetters() {
        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDocument(new PublicFieldOnlyBean()));

        assertEquals("No property getter/setter method found in the specified entity: " + PublicFieldOnlyBean.class.getCanonicalName(), ex.getMessage());
    }

    @Test
    void parameterizedNonBeanHasNoPropertyConversions() throws Exception {
        final Method propConversions = MongoDBBase.class.getDeclaredMethod("propConversions", Type.class);
        propConversions.setAccessible(true);

        final Object conversions = propConversions.invoke(null, createType(new TypeReference<List<String>>() {
        }));

        assertNull(conversions);
    }

    // A computed getter-only property (no field, no setter) is read-only: abacus-common 8.3.5 builds such an entity through its
    // no-argument constructor, so the stored value is skipped like that of any other read-only property (abacus-common up to
    // 8.3.4 rejected the class: "No all arguments constructor found"). The property is still resolved while the row is read.
    @Test
    void getterOnlyComputedPropertyIsSkippedWhileReadingTheEntity() {
        final GetterOnlyEntity entity = MongoDBBase.toEntity(new Document("code", 7L).append("_id", "x"), GetterOnlyEntity.class);

        assertNotNull(entity);
        assertEquals(1L, entity.getCode());
        // written back, the computed value is the one stored
        assertEquals(new Document("code", 1L), MongoDBBase.toDocument(entity));
    }

    // A getter-only property backed by a field makes the entity immutable, and without a constructor taking that property it
    // cannot be built at all (the same with abacus-common 8.3.4 and 8.3.5).
    @Test
    void fieldBackedGetterOnlyEntityWithoutAMatchingConstructorIsRejected() {
        final UnsupportedOperationException ex = assertThrows(UnsupportedOperationException.class,
                () -> MongoDBBase.toEntity(new Document("code", 7L), GetterOnlyFieldEntity.class));

        assertEquals("No all arguments constructor found in class: " + GetterOnlyFieldEntity.class.getCanonicalName(), ex.getMessage());
    }

    @Test
    void abstractMapTargetKeepsTheFactoryFailure() {
        final MongoIterable<?> iterable = iterableOf(new Document("a", 1));

        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable, AbstractCustomMap.class));

        assertEquals("Not able to create instance for abstract Map: " + AbstractCustomMap.class, ex.getMessage());
    }

    @Test
    void scalarMapValidationStopsAfterTheFirstNonMapRow() {
        final MongoIterable<?> iterable = iterableOf(new Document("n", 1), "text", new Object());

        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable, Serializable.class));

        assertEquals("Cannot convert document: text to class: " + ClassUtil.getCanonicalClassName(Serializable.class), ex.getMessage());
    }

    @Test
    void nullIdIsRemovedFromTheDocument() {
        final Map<String, Object> source = new HashMap<>();
        source.put("_id", null);
        source.put("name", "Ada");

        final Document document = MongoDBBase.toDocument(source);

        assertFalse(document.containsKey("_id"));
        assertEquals("Ada", document.get("name"));
    }

    @Test
    void oneElementVarargsDelegatesToTheSingleValueOverload() throws Exception {
        final Map<String, Object> row = Map.of("name", "Ada");
        final Object[] one = { row };
        final Method toDocument = MongoDBBase.class.getMethod("toDocument", Object[].class);
        final Method toBson = MongoDBBase.class.getMethod("toBSONObject", Object[].class);
        final Method toDb = MongoDBBase.class.getMethod("toDBObject", Object[].class);

        final Document document = (Document) toDocument.invoke(null, new Object[] { one });
        final BasicBSONObject bson = (BasicBSONObject) toBson.invoke(null, new Object[] { one });
        final BasicDBObject db = (BasicDBObject) toDb.invoke(null, new Object[] { one });

        assertEquals("Ada", document.get("name"));
        assertEquals(1, document.size());
        assertEquals("Ada", bson.get("name"));
        assertEquals(1, bson.size());
        assertEquals("Ada", db.get("name"));
        assertEquals(1, db.size());
    }

    @Test
    void pairedVarargsBuildDocumentsAndRejectNamesThatAreNotStrings() {
        final Document document = MongoDBBase.toDocument("name", "Ada", "age", 30);
        final BasicBSONObject bson = MongoDBBase.toBSONObject("name", "Ada", "age", 30);
        final BasicDBObject db = MongoDBBase.toDBObject("name", "Ada", "age", 30);

        assertEquals("Ada", document.get("name"));
        assertEquals(30, document.get("age"));
        assertEquals(2, document.size());
        assertEquals("Ada", bson.get("name"));
        assertEquals(30, bson.get("age"));
        assertEquals("Ada", db.get("name"));
        assertEquals(30, db.get("age"));

        final IllegalArgumentException nullDocument = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDocument(null, "Ada"));
        final IllegalArgumentException intDocument = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDocument(1, "Ada"));
        final IllegalArgumentException nullBson = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toBSONObject(null, "Ada"));
        final IllegalArgumentException intBson = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toBSONObject(1, "Ada"));
        final IllegalArgumentException nullDb = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDBObject(null, "Ada"));
        final IllegalArgumentException intDb = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDBObject(1, "Ada"));

        assertEquals("Parameters must be property name-value pairs whose names are Strings, but found null at index 0", nullDocument.getMessage());
        assertEquals("Parameters must be property name-value pairs whose names are Strings, but found java.lang.Integer at index 0", intDocument.getMessage());
        assertEquals("Parameters must be property name-value pairs whose names are Strings, but found null at index 0", nullBson.getMessage());
        assertEquals("Parameters must be property name-value pairs whose names are Strings, but found java.lang.Integer at index 0", intBson.getMessage());
        assertEquals("Parameters must be property name-value pairs whose names are Strings, but found null at index 0", nullDb.getMessage());
        assertEquals("Parameters must be property name-value pairs whose names are Strings, but found java.lang.Integer at index 0", intDb.getMessage());
    }

    @Test
    void bsonObjectJsonUsesTheMapItselfOrTheMapItReturns() {
        final BasicBSONObject mapObject = new BasicBSONObject("name", "Ada");
        final BSONObject custom = mock(BSONObject.class);
        final Map<String, Object> asMap = Map.of("name", "Ada");
        when(custom.toMap()).thenReturn(asMap);

        assertEquals(N.toJson(mapObject), MongoDBBase.toJson(mapObject));
        assertEquals(N.toJson(asMap), MongoDBBase.toJson(custom));
    }

    private static class GenericFields<T> {
        Map<String, List<T>>[] entries;
        GenericFields<T>.Rows rows;
        T[] keys;
        List<? super T> lower;

        class Rows {
        }
    }

    private static class ConcreteFields {
        Map<String, List<Long>>[] entries;
        GenericFields<Long>.Rows rows;
        Long[] keys;
        List<Object> lower;
    }

    private static class Bounds<A extends Comparable<A[]>, B extends Comparable<? extends B>, C extends Comparable<? super C>, D extends List<? extends Number>> {
    }

    @SuppressWarnings("unchecked")
    private static MongoIterable<?> iterableOf(final Object... rows) {
        final MongoIterable<Object> iterable = mock(MongoIterable.class);
        final MongoCursor<Object> cursor = mock(MongoCursor.class);
        final int[] index = { 0 };
        when(iterable.iterator()).thenReturn(cursor);
        when(cursor.hasNext()).thenAnswer(invocation -> index[0] < rows.length);
        when(cursor.next()).thenAnswer(invocation -> rows[index[0]++]);
        return iterable;
    }

    public static class PublicFieldOnlyBean {
        public String name;
    }

    @Entity
    public static class GetterOnlyEntity {
        public Long getCode() {
            return 1L;
        }
    }

    @Entity
    public static class GetterOnlyFieldEntity {
        private Long code = 1L;

        public Long getCode() {
            return code;
        }
    }

    public abstract static class AbstractCustomMap<K, V> implements Map<K, V> {
    }
}
