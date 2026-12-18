/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import java.util.LinkedHashMap;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.type.TypeFactory;
import com.landawn.abacus.util.N;

/** Review round 2026-12-16b: generic arguments that the Type alone does not carry. */
@SuppressWarnings("serial")
class ContainerTypesDeepReview1216bTest {

    /**
     * Box<A, B extends A> through a Box<List<Long>, ?> property: restoring the bound of B must not turn the supplied
     * List<Long> into a raw List (a collection Type reports only its class as reflectType()), neither for A nor for B.
     */
    @Test
    void boundedBeanTypeKeepsTheTypeArgumentsOfSuppliedPositions() throws Exception {
        final Type<?> declared = TypeFactory.getType(Declarations.class.getDeclaredField("box").getGenericType());
        assertListOfLong(declared);

        // A Type built from its name: the TypeFactory gives it a declaration parsed from the name too. The fallback for a Type
        // without one is covered by ContainerTypesDecodeFix1216cTest.boundedBeanTypeRebuildsTheDeclarationOfATypeThatReportsOnlyItsClass.
        assertListOfLong(N.typeOf(Box.class.getName() + "<List<Long>, Object>"));
    }

    private static void assertListOfLong(final Type<?> boxType) {
        final var beanInfo = ParserUtil.getBeanInfo(ContainerTypes.boundedBeanType(boxType));

        for (final String property : List.of("key", "value")) {
            final Type<?> type = beanInfo.getPropInfo(property).type;
            assertEquals(List.class, type.javaType(), property);
            assertEquals(Long.class, type.parameterTypes().getFirst().javaType(), property);
        }
    }

    /**
     * The element of an Iterable<Outer<Long>.In> is read as the element of a List: rebuilding the element's reflection type
     * from its Type alone dropped the enclosing Outer<Long>, so the List<T> property of each In kept the decoded Strings.
     */
    @Test
    void iterableAsListKeepsTheEnclosingArgumentsOfAnInnerBeanElement() throws Exception {
        final Type<?> iterable = TypeFactory.getType(Declarations.class.getDeclaredField("inners").getGenericType());
        final Type<?> list = ContainerTypes.iterableAsList(iterable);

        assertEquals(List.class, list.javaType());
        assertEquals(TypeFactory.getType(Declarations.class.getDeclaredField("innerList").getGenericType()), list);
        assertLongValues(ContainerTypes.element(list));

        final List<?> rows = (List<?>) N.convert("[{\"values\":[\"5\"]}]", list);
        final Outer<?>.In row = assertInstanceOf(Outer.In.class, rows.getFirst());
        assertEquals(List.of(5L), row.getValues());
    }

    /** The value type of Flip<V, K> extends LinkedHashMap<K, V> is substituted from its Type arguments. */
    @Test
    void substitutedArgumentsKeepTheEnclosingArgumentsOfAnInnerBean() throws Exception {
        final Type<?> flip = TypeFactory.getType(Declarations.class.getDeclaredField("flip").getGenericType());
        final List<Type<?>> arguments = ContainerTypes.arguments(flip);

        assertEquals(String.class, arguments.getFirst().javaType());
        assertLongValues(arguments.getLast());
    }

    private static void assertLongValues(final Type<?> inner) {
        assertEquals(Outer.In.class, inner.javaType());
        final Type<?> values = ParserUtil.getBeanInfo(inner.reflectType()).getPropInfo("values").type;
        assertEquals(Long.class, values.parameterTypes().getFirst().javaType());
    }

    public static class Box<A, B extends A> {
        private A key;
        private B value;

        public A getKey() {
            return key;
        }

        public void setKey(final A key) {
            this.key = key;
        }

        public B getValue() {
            return value;
        }

        public void setValue(final B value) {
            this.value = value;
        }
    }

    public static class Outer<T> {
        public class In {
            private List<T> values;

            public List<T> getValues() {
                return values;
            }

            public void setValues(final List<T> values) {
                this.values = values;
            }
        }
    }

    public static class Flip<V, K> extends LinkedHashMap<K, V> {
    }

    @SuppressWarnings("unused")
    private static class Declarations {
        Box<List<Long>, ?> box;
        Iterable<Outer<Long>.In> inners;
        List<Outer<Long>.In> innerList;
        Flip<Outer<Long>.In, String> flip;
    }
}
