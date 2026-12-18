/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.type.TypeFactory;
import com.landawn.abacus.util.N;

/**
 * Fix round 2026-12-16c: a bean with an open bounded position ({@code Box<A, B extends A>} declared as
 * {@code Box<List<Long>, ?>}, {@code Outer<T>.In<B extends T>} declared as {@code Outer<Address>.In<?>}) decodes the value of
 * the open position as its bound with the supplied arguments, including those of the enclosing type, in scope: through every
 * reader, not only in its metadata. Before the fix the {@code value} of the Box kept the text {@code "12"} through
 * {@code read}/{@code readStored} (and {@code readExact} before its bean metadata was bounded), and the {@code child} of the
 * inner bean was a Map (or a bean whose bound fell back to {@code Object}).
 */
public class ContainerTypesDecodeFix1216cTest {

    private static final Map<String, BiFunction<String, Type<?>, Object>> READERS = Map.of("read", TypedJson::read, "readStored", TypedJson::readStored,
            "readExact", TypedJson::readExact);

    public static class BoundedOuter<T extends List<Long>> {
        public class Inner {
            public T nums;
        }

        public class Pair<V> {
            public T nums;
            public V value;
        }
    }

    @Test
    void rawInnerClassesRetainBoundsFromTheirEnclosingClass() {
        // Neither class declares the variable used by nums. Both must inherit its element type from the raw owner.
        READERS.forEach((name, reader) -> {
            final String json = "{\"nums\":[\"42\"]}";
            final BoundedOuter<?>.Inner inner = (BoundedOuter<?>.Inner) reader.apply(json, N.typeOf(BoundedOuter.Inner.class));
            final BoundedOuter<?>.Pair<?> pair = (BoundedOuter<?>.Pair<?>) reader.apply(json, N.typeOf(BoundedOuter.Pair.class));

            assertEquals(List.of(42L), inner.nums, name);
            assertEquals(List.of(42L), pair.nums, name);
        });
    }

    static final String BOX_JSON = "{\"key\":[\"11\"],\"value\":[\"12\"]}";
    static final String ROOT_JSON = "{\"id\":\"r1\",\"inner\":{\"child\":{\"zipCodeSaved\":\"02134\"}}}";

    // ---- #3 Box<A, B extends A> as Box<List<Long>, ?> -------------------------------------------------------------------

    @Test
    void boxDecodesTheOpenBoundedPositionAsTheSuppliedArgumentThroughEveryReader() throws Exception {
        final Type<?> boxType = TypeFactory.getType(Holder.class.getDeclaredField("box").getGenericType());

        READERS.forEach((name, reader) -> {
            assertLongLists(name + " Box", (Box<?, ?>) reader.apply(BOX_JSON, boxType));
            assertLongLists(name + " Holder.box", ((Holder) reader.apply("{\"box\":" + BOX_JSON + "}", N.typeOf(Holder.class))).box);
        });
    }

    static void assertLongLists(final String message, final Box<?, ?> box) {
        assertAll(message, () -> assertEquals(List.of(11L), box.key, message + " key"), () -> assertEquals(List.of(12L), box.value, message + " value"));
    }

    @Test
    void boundedBeanTypeResolvesTheOpenPositionWithTheSuppliedArgument() throws Exception {
        final Type<?> boxType = TypeFactory.getType(Holder.class.getDeclaredField("box").getGenericType());
        final ParameterizedType bounded = assertInstanceOf(ParameterizedType.class, ContainerTypes.boundedBeanType(boxType));

        assertEquals(Box.class, bounded.getRawType());
        assertEquals(TypeFactory.getType(Holder.class.getDeclaredField("longs").getGenericType()).name(),
                TypeFactory.getType(bounded.getActualTypeArguments()[1]).name());
        assertEquals(Long.class, ContainerTypes.beanInfo(boxType).getPropInfo("value").type.parameterTypes().getFirst().javaType());
    }

    // ---- #7 Outer<T>.In<B extends T> as Outer<Address>.In<?> -----------------------------------------------------------

    @Test
    void innerBeanResolvesItsOpenPositionWithTheEnclosingArgumentThroughEveryReader() {
        READERS.forEach((name, reader) -> {
            final Root root = (Root) reader.apply(ROOT_JSON, N.typeOf(Root.class));
            final Address child = assertInstanceOf(Address.class, root.inner.child, name);
            assertEquals("02134", child.zip, name);
        });
    }

    @Test
    void boundedBeanTypeBindsTheEnclosingArgumentsInDependentBounds() throws Exception {
        final Type<?> innerType = TypeFactory.getType(Root.class.getDeclaredField("inner").getGenericType());
        final ParameterizedType bounded = assertInstanceOf(ParameterizedType.class, ContainerTypes.boundedBeanType(innerType));

        assertEquals(List.of(Address.class), List.of(bounded.getActualTypeArguments()));
        assertEquals(Address.class, assertInstanceOf(ParameterizedType.class, bounded.getOwnerType()).getActualTypeArguments()[0]);
        assertEquals(Address.class, ContainerTypes.beanInfo(innerType).getPropInfo("child").type.javaType());
    }

    // ---- #13 the fallback for a bean Type that does not carry its declaration -----------------------------------------------

    /**
     * The TypeFactory makes no bean Type whose arguments do not come from its declaration, so the fallback that rebuilds the
     * declaration from the Type's arguments runs only for another Type of a bean class (one an application registers). This one
     * reports only the raw class as its reflection type: without the fallback the B of the Box would be bound to Object (the
     * bound of A), as for the raw class.
     */
    @Test
    void boundedBeanTypeRebuildsTheDeclarationOfATypeThatReportsOnlyItsClass() throws Exception {
        final Type<?> declared = TypeFactory.getType(Holder.class.getDeclaredField("box").getGenericType());
        final Type<?> rawReflect = (Type<?>) Proxy.newProxyInstance(Type.class.getClassLoader(), new Class<?>[] { Type.class }, (proxy, method, args) -> {
            switch (method.getName()) {
                case "reflectType":
                    return Box.class;
                case "equals":
                    return proxy == args[0];
                case "hashCode":
                    return System.identityHashCode(proxy);
                default:
                    try {
                        return method.invoke(declared, args);
                    } catch (final InvocationTargetException e) {
                        throw e.getCause();
                    }
            }
        });

        assertSame(Box.class, rawReflect.reflectType());
        assertEquals(2, rawReflect.parameterTypes().size());

        final ParameterizedType bounded = assertInstanceOf(ParameterizedType.class, ContainerTypes.boundedBeanType(rawReflect));
        final List<java.lang.reflect.Type> arguments = List.of(bounded.getActualTypeArguments());

        assertEquals(List.class, assertInstanceOf(ParameterizedType.class, arguments.get(0)).getRawType());
        assertEquals(arguments.get(0), arguments.get(1));
        assertEquals(Long.class, ContainerTypes.beanInfo(rawReflect).getPropInfo("value").type.parameterTypes().getFirst().javaType());

        // A correct BeanInfo alone did not help when read and readStored selected the ordinary codec by reflectType().
        READERS.forEach((name, reader) -> assertLongLists(name + " raw reflection type", (Box<?, ?>) reader.apply(BOX_JSON, rawReflect)));
    }

    public static class BoundedList<T extends List<Long>> {
        public T value;
    }

    @Test
    void rawClassUsesItsDeclaredGenericBoundThroughEveryReader() {
        final Type<?> raw = N.typeOf(BoundedList.class);

        READERS.forEach((name, reader) -> {
            final BoundedList<?> result = (BoundedList<?>) reader.apply("{\"value\":[\"12\"]}", raw);
            assertEquals(List.of(12L), result.value, name);
        });
    }

    // ---- the declaration itself whenever nothing is open --------------------------------------------------------------------

    @Test
    void boundedBeanTypeKeepsTheDeclarationWhenNoBoundedPositionIsOpen() throws Exception {
        final Type<?> supplied = TypeFactory.getType(Holder.class.getDeclaredField("suppliedBox").getGenericType());
        final Type<?> plain = N.typeOf(Address.class);
        final Type<?> unbounded = TypeFactory.getType(Holder.class.getDeclaredField("pair").getGenericType());

        assertSame(supplied.reflectType(), ContainerTypes.boundedBeanType(supplied));
        assertSame(plain.reflectType(), ContainerTypes.boundedBeanType(plain));
        assertSame(unbounded.reflectType(), ContainerTypes.boundedBeanType(unbounded));
    }

    public static class Box<A, B extends A> {
        public A key;
        public B value;
    }

    public static class Pair<L, R> {
        public L left;
        public R right;
    }

    public static class Holder {
        public String id;
        public Box<List<Long>, ?> box;
        public Box<List<Long>, List<Long>> suppliedBox;
        public Pair<String, ?> pair;
        public List<Long> longs;
    }

    public static class Address {
        @Column("zipCodeSaved")
        public String zip;
    }

    public static class Outer<T> {
        public class In<B extends T> {
            public B child;
        }
    }

    public static class Root {
        public String id;
        public Outer<Address>.In<?> inner;
    }
}
