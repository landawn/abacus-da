/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da;

import java.util.List;

import com.landawn.abacus.annotation.Column;

/**
 * Shared generic-bound bean fixtures used by core type/JSON tests and adapter decoding tests
 * to verify bounded type-variable resolution across enclosing and nested types.
 */
public final class BoundedBeanFixtures {

    private BoundedBeanFixtures() {
    }

    public static class BoundedOuter<T extends List<Long>> {
        public class Inner {
            public T nums;
        }

        public class Pair<V> {
            public T nums;
            public V value;
        }
    }

    public static class BoundedList<T extends List<Long>> {
        public T value;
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
