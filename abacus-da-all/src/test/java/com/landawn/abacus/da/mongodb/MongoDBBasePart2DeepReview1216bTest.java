package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Proxy;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.bson.BsonDocument;
import org.bson.BsonJavaScript;
import org.bson.BsonString;
import org.bson.Document;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.Symbol;
import org.junit.jupiter.api.Test;

import com.mongodb.client.MongoIterable;

/**
 * Deep review 2026-12-16b of the second half of {@link MongoDBBase} (row conversion, Dataset extraction, streams, id
 * handling and {@code GeneralCodec}).
 */
class MongoDBBasePart2DeepReview1216bTest {

    public static class NameRow {
        private String name;
        private int age;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public int getAge() {
            return age;
        }

        public void setAge(final int age) {
            this.age = age;
        }
    }

    /** A bean whose property is named like the accessor of {@link Code}. */
    public static class CodeRow {
        private String code;

        public String getCode() {
            return code;
        }

        public void setCode(final String code) {
            this.code = code;
        }
    }

    /** A MongoIterable over {@code rows} (a Proxy, not a Mockito mock: no per-call stubbing overhead). */
    @SuppressWarnings("unchecked")
    static <T> MongoIterable<T> iterable(final List<?> rows) {
        return (MongoIterable<T>) Proxy.newProxyInstance(MongoIterable.class.getClassLoader(), new Class<?>[] { MongoIterable.class },
                (proxy, method, args) -> {
                    if ("iterator".equals(method.getName()) || "cursor".equals(method.getName())) {
                        return new MongoIterableStubs.ListCursor<>(rows);
                    }

                    throw new UnsupportedOperationException(method.getName());
                });
    }

    private static <T> List<T> toList(final List<?> rows, final Class<T> rowType) {
        return MongoDBBase.toList(iterable(rows), rowType);
    }

    /**
     * toList read a BSON value row (Binary, Code, Symbol, BsonString, ...) requested as a map or an entity as a bean of its own
     * accessors: a Binary became {type, data}, a BsonString {value: "x"}, and an entity an empty bean (or one a same-named
     * property filled), although toList documents that conversions treating a scalar's getters as a bean are rejected.
     */
    @Test
    void toList_bsonValueRowRequestedAsMapOrBeanIsRejected() {
        final List<Object> values = List.of(new Binary(new byte[] { 1 }), new BsonString("x"), new Code("f()"), new Symbol("s"), new BsonJavaScript("g()"));
        final List<Class<?>> targets = List.of(Map.class, LinkedHashMap.class, BsonDocument.class, NameRow.class, CodeRow.class);

        for (final Object value : values) {
            for (final Class<?> target : targets) {
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> toList(List.of(value), target),
                        value + " as " + target.getSimpleName());
                assertTrue(e.getMessage().startsWith("Cannot convert document"), e.getMessage());
            }

            // also after a document row, which picked the map/bean conversion
            assertThrows(IllegalArgumentException.class, () -> toList(List.of(new Document("name", "a"), value), NameRow.class));
            assertThrows(IllegalArgumentException.class, () -> toList(List.of(new Document("name", "a"), value), Map.class));
        }

        // a scalar row keeps being rejected with IllegalArgumentException (now naming the row's class, not "Not a bean class";
        // the class, not the row's toString, since review 2026-12-16c: see MongoDBBaseFix1216cTest)
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> toList(List.of(5), NameRow.class));
        assertTrue(e.getMessage().startsWith("Cannot convert document of class java.lang.Integer"), e.getMessage());
    }

    /** Map and bean rows keep their conversions: documents, other maps and beans of another class. */
    @Test
    void toList_mapAndBeanRowsStillConvert() {
        final NameRow bean = new NameRow();
        bean.setName("b");
        bean.setAge(3);

        final List<NameRow> rows = toList(Arrays.asList(new Document("name", "a"), null, Map.of("name", "m", "age", 2), bean), NameRow.class);
        assertEquals(4, rows.size());
        assertEquals("a", rows.get(0).getName());
        assertEquals(null, rows.get(1));
        assertEquals(2, rows.get(2).getAge());
        assertEquals("b", rows.get(3).getName());

        final List<LinkedHashMap> maps = toList(List.of(new Document("a", 1), bean), LinkedHashMap.class);
        assertEquals(Map.of("a", 1), maps.get(0));
        assertEquals(Map.of("name", "b", "age", 3), maps.get(1));
    }
}
