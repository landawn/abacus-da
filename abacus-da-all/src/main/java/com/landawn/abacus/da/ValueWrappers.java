/*
 * Copyright (c) 2026, Haiyang Li.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.landawn.abacus.da;

import java.util.function.Predicate;

import com.landawn.abacus.annotation.Internal;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.u;

/** Shared conversion of nested object wrappers for the database adapters. */
@Internal
public final class ValueWrappers {

    /** Answers that a value is no wrapper, where {@code null} means an empty one. */
    public static final Object NOT_A_WRAPPER = new Object();

    private ValueWrappers() {
    }

    /** Lets adapters attach property context to a wrapper cycle without intercepting a user codec's own errors. */
    @Internal
    public static final class CyclicWrapperException extends IllegalArgumentException {
        private static final long serialVersionUID = 1L;

        private CyclicWrapperException() {
            super("Cyclic value wrapper chain");
        }
    }

    /**
     * Tests whether a class is a supported object wrapper. Primitive optionals are adapter-specific scalars.
     *
     * @param cls a declared or runtime class, possibly {@code null}
     * @return whether the class is {@link java.util.Optional}, {@link u.Optional}, {@link u.Nullable} or {@link Holder}
     */
    public static boolean isObjectWrapperClass(final Class<?> cls) {
        return cls == java.util.Optional.class || cls == u.Optional.class || cls == u.Nullable.class || cls == Holder.class;
    }

    /**
     * Tests a value without accessing its content.
     *
     * @param value a possible wrapper
     * @return whether the value is an instance of a {@linkplain #isObjectWrapperClass supported wrapper}
     */
    public static boolean isObjectWrapper(final Object value) {
        return value != null && isObjectWrapperClass(value.getClass());
    }

    /**
     * Extracts the boxed value of a JDK or Abacus primitive optional.
     *
     * @param value candidate wrapper
     * @return the content, {@code null} for an empty primitive optional or {@link #NOT_A_WRAPPER} for any other input
     */
    public static Object primitiveOptionalValue(final Object value) {
        if (value instanceof final java.util.OptionalInt optional) {
            return optional.isPresent() ? optional.getAsInt() : null;
        } else if (value instanceof final java.util.OptionalLong optional) {
            return optional.isPresent() ? optional.getAsLong() : null;
        } else if (value instanceof final java.util.OptionalDouble optional) {
            return optional.isPresent() ? optional.getAsDouble() : null;
        } else if (value instanceof final u.OptionalBoolean optional) {
            return optional.isPresent() ? optional.get() : null;
        } else if (value instanceof final u.OptionalChar optional) {
            return optional.isPresent() ? optional.get() : null;
        } else if (value instanceof final u.OptionalByte optional) {
            return optional.isPresent() ? optional.get() : null;
        } else if (value instanceof final u.OptionalShort optional) {
            return optional.isPresent() ? optional.get() : null;
        } else if (value instanceof final u.OptionalInt optional) {
            return optional.isPresent() ? optional.get() : null;
        } else if (value instanceof final u.OptionalLong optional) {
            return optional.isPresent() ? optional.get() : null;
        } else if (value instanceof final u.OptionalFloat optional) {
            return optional.isPresent() ? optional.get() : null;
        } else if (value instanceof final u.OptionalDouble optional) {
            return optional.isPresent() ? optional.get() : null;
        }

        return NOT_A_WRAPPER;
    }

    /**
     * Reads one wrapper level. A nested empty wrapper remains an object, so the caller can
     * distinguish an absent outer value from a present outer value containing an empty one.
     *
     * @param wrapper the value to inspect
     * @return the immediate content, or {@code null} for an empty wrapper, a null content or a non-wrapper
     */
    public static Object contentOf(final Object wrapper) {
        if (wrapper instanceof final java.util.Optional<?> optional) {
            return optional.orElse(null);
        } else if (wrapper instanceof final u.Optional<?> optional) {
            return optional.orElseNull();
        } else if (wrapper instanceof final u.Nullable<?> nullable) {
            return nullable.orElseNull();
        } else if (wrapper instanceof final Holder<?> holder) {
            return holder.value();
        }
        return null;
    }

    /**
     * Wraps an already converted element once. A null element makes either kind of Optional empty.
     * A Nullable is present even when its value is null, and a Holder retains the null.
     *
     * @param wrapperClass the requested object wrapper
     * @param element the converted content
     * @return the wrapper containing the element
     * @throws IllegalArgumentException if the requested class is not a supported object wrapper
     */
    public static Object wrapElement(final Class<?> wrapperClass, final Object element) {
        if (wrapperClass == java.util.Optional.class) {
            return java.util.Optional.ofNullable(element);
        } else if (wrapperClass == u.Optional.class) {
            return u.Optional.ofNullable(element);
        } else if (wrapperClass == u.Nullable.class) {
            return u.Nullable.of(element);
        } else if (wrapperClass == Holder.class) {
            return Holder.of(element);
        }
        throw new IllegalArgumentException("Unsupported object wrapper " + wrapperClass);
    }

    /**
     * Follows nested {@link java.util.Optional}, {@link u.Optional}, {@link u.Nullable} and {@link Holder} values.
     * Primitive optionals are left intact for the adapter's scalar conversion.
     *
     * @param value a possibly wrapped value
     * @return the innermost value, the original object if unwrapped, or {@code null} for null or an empty wrapper
     * @throws CyclicWrapperException if the wrapper chain contains a cycle
     */
    public static Object unwrap(final Object value) {
        return unwrap(value, null);
    }

    /**
     * Unwraps as in {@link #unwrap(Object)}, stopping early when an adapter can handle an intermediate value.
     * The caller has already had the opportunity to handle the outermost object.
     *
     * @param value the original value
     * @param stopWhen tested on each non-null value extracted from a wrapper, including the leaf, or {@code null} to unwrap fully
     * @return the first extracted value accepted by the predicate, otherwise the result of {@link #unwrap(Object)}
     * @throws CyclicWrapperException if a cycle is detected before conversion stops
     */
    public static Object unwrap(final Object value, final Predicate<Object> stopWhen) {
        Object current = value;
        Object checkpoint = value;
        long interval = 1;
        long remaining = interval;

        while (isObjectWrapper(current)) {
            current = contentOf(current);
            if (current == null || (stopWhen != null && stopWhen.test(current))) {
                return current;
            }

            // A mutable Holder can point back into the chain. Brent's cycle detection reads each wrapper once
            // on an acyclic path and uses constant space. Calling equals or toString here could itself recurse.
            if (current == checkpoint) {
                throw new CyclicWrapperException();
            }

            if (--remaining == 0) {
                checkpoint = current;
                interval *= 2;
                remaining = interval;
            }
        }
        return current;
    }
}
