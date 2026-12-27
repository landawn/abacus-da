/*
 * Copyright (C) 2026 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 */

package com.landawn.abacus.da;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collection;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.NavigableSet;
import java.util.Queue;
import java.util.SequencedCollection;
import java.util.SequencedMap;
import java.util.SequencedSet;
import java.util.Set;
import java.util.SortedMap;
import java.util.SortedSet;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingDeque;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.function.Consumer;
import java.util.function.IntFunction;

import com.landawn.abacus.annotation.Internal;
import com.landawn.abacus.util.BiMap;
import com.landawn.abacus.util.ImmutableBiMap;
import com.landawn.abacus.util.ImmutableCollection;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.ImmutableMap;
import com.landawn.abacus.util.ImmutableNavigableMap;
import com.landawn.abacus.util.ImmutableNavigableSet;
import com.landawn.abacus.util.ImmutableSet;
import com.landawn.abacus.util.ImmutableSortedMap;
import com.landawn.abacus.util.ImmutableSortedSet;
import com.landawn.abacus.util.IntFunctions;
import com.landawn.abacus.util.N;

/**
 * Creates mutable row containers and finishes them as the requested result class.
 * Adapters supply the column values and report rejections with the column name.
 */
@Internal
public final class RowContainers {
    private RowContainers() {
    }

    /**
     * Checks a prospective map key or set member before hashing can recurse through its contents.
     * Identity comparisons distinguish a cycle from a value shared by independent branches.
     * Each path may contain at most 256 containers and object wrappers combined.
     *
     * @param value the key or member, possibly wrapped
     * @throws IllegalArgumentException if a path contains a cycle or exceeds 256 levels
     */
    public static void checkHashable(final Object value) {
        visit(value, null, 0, null);
    }

    /**
     * Inspects leaves in collection elements, map keys and values, object arrays and object wrappers.
     * Shared containers and wrappers are traversed once by identity. A leaf can be null, including
     * the content of an empty wrapper. Primitive arrays are leaves.
     *
     * @param value the value to inspect
     * @param action receives each leaf and must not mutate the graph
     * @throws IllegalArgumentException if the action is null, a path contains a cycle or it exceeds 256 containers and wrappers
     */
    public static void forEachLeaf(final Object value, final Consumer<Object> action) {
        N.checkArgNotNull(action, "action");
        visit(value, null, 0, action);
    }

    private static int visit(final Object value, final IdentityHashMap<Object, Integer> seen, final int depth, final Consumer<Object> action) {
        if (!(value instanceof Collection || value instanceof Map || value instanceof Object[] || ValueWrappers.isObjectWrapper(value))) {
            if (action != null) {
                action.accept(value);
            }
            return 0;
        }

        // Zero marks an active visit. Cache the height of completed branches because the same
        // object may occur again deeper in the graph, with less of the nesting budget left.
        final IdentityHashMap<Object, Integer> visited = seen == null ? new IdentityHashMap<>() : seen;
        final Integer height = visited.putIfAbsent(value, 0);
        if (height != null) {
            N.checkArgument(height > 0, action == null ? "Cyclic container or wrapper in map key or set member" : "Cyclic container or wrapper in row value");
            N.checkArgument(depth + height <= 256,
                    action == null ? "Map key or set member exceeds 256 levels of nesting" : "Row value exceeds 256 levels of nesting");
            return height;
        }
        N.checkArgument(depth < 256, action == null ? "Map key or set member exceeds 256 levels of nesting" : "Row value exceeds 256 levels of nesting");

        int tallest = 0;
        if (value instanceof final Map<?, ?> map) {
            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                tallest = Math.max(tallest, visit(entry.getKey(), visited, depth + 1, action));
                tallest = Math.max(tallest, visit(entry.getValue(), visited, depth + 1, action));
            }
        } else if (value instanceof final Collection<?> collection) {
            for (final Object member : collection) {
                tallest = Math.max(tallest, visit(member, visited, depth + 1, action));
            }
        } else if (value instanceof final Object[] array) {
            for (final Object member : array) {
                tallest = Math.max(tallest, visit(member, visited, depth + 1, action));
            }
        } else {
            // Optional and similar wrappers call their content's hashCode recursively.
            tallest = visit(ValueWrappers.contentOf(value), visited, depth + 1, action);
        }
        visited.put(value, tallest + 1);
        return tallest + 1;
    }

    /**
     * Describes a rejected value without traversing a container or invoking application code.
     * A recursive or throwing {@code toString()} would hide the original insertion failure.
     *
     * @param value rejected key, value or element
     * @return {@code "null"} for null, the text of a string, boxed primitive, {@link BigInteger} or
     *         {@link BigDecimal}, or the type name of any other value
     */
    public static String describeRejected(final Object value) {
        if (value == null) {
            return "null";
        }
        final Class<?> cls = value.getClass();
        if (cls == String.class || cls == Boolean.class || cls == Character.class || cls == Byte.class || cls == Short.class || cls == Integer.class
                || cls == Long.class || cls == Float.class || cls == Double.class || cls == BigInteger.class || cls == BigDecimal.class) {
            return value.toString();
        }
        return cls.getTypeName();
    }

    /**
     * Creates a buffer for one positional row. Fill it in column order and pass it to {@link #finish}.
     *
     * @param rowClass requested collection class
     * @param size number of columns
     * @return a mutable collection with room for the row
     * @throws IllegalArgumentException if the class has no suitable collection factory
     */
    public static Collection<Object> newCollection(final Class<?> rowClass, final int size) {
        // A custom int constructor may have an unrelated meaning. Keep the ordinary no-argument factory.
        return newCollection(rowClass, size, rowClass == List.class || rowClass == ArrayList.class || rowClass == Collection.class || rowClass == Set.class);
    }

    /**
     * Creates a buffer for a codec that also passes the size to custom collection factories. The linked blocking
     * queues stay unbounded, since a capacity of exactly {@code size} would leave no room once they are filled.
     *
     * @param rowClass requested collection class
     * @param size number of values
     * @return a mutable collection for {@link #finish}
     * @throws IllegalArgumentException if the class has no suitable collection factory
     */
    public static Collection<Object> newSizedCollection(final Class<?> rowClass, final int size) {
        return newCollection(rowClass, size, true);
    }

    /**
     * Identifies collection types that require a buffer, ordering guarantee or explicit capacity.
     *
     * @param rowClass requested result class
     * @return whether the collection requires the adapter's factory
     */
    public static boolean needsCollectionFactory(final Class<?> rowClass) {
        return rowClass == ArrayBlockingQueue.class || rowClass == SequencedSet.class || needsListBuffer(rowClass);
    }

    private static boolean needsListBuffer(final Class<?> rowClass) {
        return rowClass == CopyOnWriteArrayList.class || rowClass == CopyOnWriteArraySet.class || rowClass == ImmutableCollection.class
                || rowClass == SequencedCollection.class;
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    private static Collection<Object> newCollection(final Class<?> rowClass, final int size, final boolean sized) {
        if (rowClass == ArrayBlockingQueue.class) {
            return new ArrayBlockingQueue<>(Math.max(1, size));
        }
        if (needsListBuffer(rowClass)) {
            // Adding one column at a time to a copy-on-write container would copy every earlier column.
            return new ArrayList<>(size);
        }
        if (rowClass == SequencedSet.class) {
            return LinkedHashSet.newLinkedHashSet(size);
        }
        // Unchecked, not asSubclass: the factory rejects a non-collection class with the documented
        // IllegalArgumentException rather than a ClassCastException.
        final Class<? extends Collection> collectionClass = (Class<? extends Collection>) rowClass;
        // PriorityQueue and PriorityBlockingQueue reject an initial capacity of 0.
        if (!sized || size == 0 && Queue.class.isAssignableFrom(rowClass) || isOptionallyBounded(rowClass)) {
            return N.newCollection(collectionClass);
        }
        return N.newCollection(collectionClass, size);
    }

    /** Whether the size argument of the class (or of the class created for the interface) is a limit instead of a hint. */
    private static boolean isOptionallyBounded(final Class<?> rowClass) {
        return rowClass == LinkedBlockingQueue.class || rowClass == LinkedBlockingDeque.class || rowClass == BlockingQueue.class
                || rowClass == BlockingDeque.class;
    }

    /**
     * Whether a map also indexes its values as keys. Conversion must preserve the identity
     * of each value, including the decimal scale of an abstract number.
     *
     * @param type the requested map class
     * @return {@code true} for mutable and immutable Abacus bidirectional maps
     */
    public static boolean isBiMap(final Class<?> type) {
        return type == ImmutableBiMap.class || BiMap.class.isAssignableFrom(type);
    }

    /**
     * Identifies the map types that require special handling even when reading a row without a size-aware factory.
     *
     * @param rowClass requested result class
     * @return whether the row must use the adapter's map factory
     */
    public static boolean needsMapFactory(final Class<?> rowClass) {
        return rowClass == SequencedMap.class || rowClass == ImmutableBiMap.class;
    }

    /**
     * Creates a reusable factory for mutable row maps. A sequenced map preserves column order and a bidirectional
     * map rejects duplicate values during insertion. Other map types keep their registered factories.
     *
     * @param <K> column key type
     * @param <V> column value type
     * @param rowClass requested map class
     * @return the size-aware factory for buffers to pass to {@link #finish}
     * @throws IllegalArgumentException if the class has no suitable map factory
     */
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public static <K, V> IntFunction<? extends Map<K, V>> mapFactory(final Class<?> rowClass) {
        if (rowClass == SequencedMap.class) {
            return LinkedHashMap::newLinkedHashMap;
        }
        if (rowClass == ImmutableBiMap.class) {
            return BiMap::new;
        }
        // see newCollection: the factory reports a non-map class with the documented IllegalArgumentException
        return IntFunctions.ofMap((Class<? extends Map>) rowClass);
    }

    /**
     * Completes a row exactly once. The caller must relinquish the buffer because an immutable result can wrap it.
     *
     * @param <T> result type
     * @param filled mutable row populated by the adapter
     * @param rowClass requested collection or map class
     * @return the row, converted only if its class requires a finishing step
     * @throws RuntimeException if the row cannot be represented by the requested class
     */
    @SuppressWarnings("unchecked")
    public static <T> T finish(final Object filled, final Class<T> rowClass) {
        if (rowClass.isInstance(filled)) {
            return (T) filled;
        }
        if (rowClass == CopyOnWriteArrayList.class) {
            return (T) new CopyOnWriteArrayList<>((Collection<?>) filled);
        }
        if (rowClass == CopyOnWriteArraySet.class) {
            return (T) new CopyOnWriteArraySet<>((Collection<?>) filled);
        }
        if (rowClass == ImmutableCollection.class) {
            return (T) ImmutableCollection.wrap((Collection<?>) filled);
        }
        if (rowClass == ImmutableList.class && filled instanceof final List<?> list) {
            return (T) ImmutableList.wrap(list);
        }
        // Keep the buffer's iteration order and comparator. Rebuilding a sorted set with natural order
        // can even reject all of its elements if they only implement the original comparator's contract.
        if (rowClass == ImmutableSet.class && filled instanceof final Set<?> set) {
            return (T) ImmutableSet.wrap(set);
        }
        if (rowClass == ImmutableSortedSet.class && filled instanceof final SortedSet<?> sorted) {
            return (T) ImmutableSortedSet.wrap(sorted);
        }
        if (rowClass == ImmutableNavigableSet.class && filled instanceof final NavigableSet<?> navigable) {
            return (T) ImmutableNavigableSet.wrap(navigable);
        }
        if (rowClass == ImmutableMap.class && filled instanceof final Map<?, ?> map) {
            return (T) ImmutableMap.wrap(map);
        }
        if (rowClass == ImmutableSortedMap.class && filled instanceof final SortedMap<?, ?> sorted) {
            return (T) ImmutableSortedMap.wrap(sorted);
        }
        if (rowClass == ImmutableNavigableMap.class && filled instanceof final NavigableMap<?, ?> navigable) {
            return (T) ImmutableNavigableMap.wrap(navigable);
        }
        if (rowClass == ImmutableBiMap.class && filled instanceof final BiMap<?, ?> map) {
            return (T) ImmutableBiMap.wrap(map);
        }
        return N.convert(filled, rowClass);
    }
}
