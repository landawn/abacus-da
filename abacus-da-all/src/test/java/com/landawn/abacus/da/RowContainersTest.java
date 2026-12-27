package com.landawn.abacus.da;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.SequencedCollection;
import java.util.SequencedMap;
import java.util.SequencedSet;
import java.util.SortedMap;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingDeque;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.PriorityBlockingQueue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.util.ImmutableBiMap;
import com.landawn.abacus.util.ImmutableCollection;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.ImmutableMap;
import com.landawn.abacus.util.ImmutableNavigableMap;
import com.landawn.abacus.util.ImmutableNavigableSet;
import com.landawn.abacus.util.ImmutableSet;
import com.landawn.abacus.util.ImmutableSortedMap;
import com.landawn.abacus.util.ImmutableSortedSet;

class RowContainersTest {

    // ---- checkHashable ----------------------------------------------------------------------------------------------

    @Test
    void leafInspectionVisitsSharedContainersOnceAndKeepsPrimitiveArraysWhole() {
        final byte[] bytes = { 7 };
        final Object[] shared = { bytes, java.util.Optional.empty() };
        final List<Object> leaves = new ArrayList<>();
        RowContainers.forEachLeaf(Map.of("key", List.of(shared, shared)), leaves::add);
        assertEquals(Arrays.asList("key", bytes, null), leaves);
        assertThrows(IllegalArgumentException.class, () -> RowContainers.forEachLeaf(shared, null));
    }

    @Test
    void hashChecksDistinguishCyclesFromSharedValues() {
        final Object[] branch = new Object[1];
        final Map<String, Object> row = new LinkedHashMap<>();
        row.put("children", List.of(branch, branch));
        branch[0] = List.of("leaf");
        RowContainers.checkHashable(row);

        branch[0] = java.util.Optional.of(row);
        assertThrows(IllegalArgumentException.class, () -> RowContainers.checkHashable(row));
        final Map<Object, Object> keys = new java.util.IdentityHashMap<>();
        keys.put(keys, null);
        assertThrows(IllegalArgumentException.class, () -> RowContainers.checkHashable(keys));
    }

    @Test
    void hashChecksBoundNestedContainersBeforeRecursionOverflows() {
        Object key = "leaf";
        for (int i = 0; i < 256; i++) {
            key = List.of(key);
        }
        RowContainers.checkHashable(key);
        final Object tooDeep = List.of(key);
        assertThrows(IllegalArgumentException.class, () -> RowContainers.checkHashable(tooDeep));
    }

    @Test
    void hashChecksCountTheEntireSharedBranchAtEveryDepth() {
        Object branch = "leaf";
        for (int i = 0; i < 254; i++) {
            branch = List.of(branch);
        }
        final Object shared = branch;
        RowContainers.checkHashable(List.of(shared, List.of(shared)));
        final Object longer = List.of(List.of(shared));
        assertThrows(IllegalArgumentException.class, () -> RowContainers.checkHashable(List.of(shared, longer)));
        assertThrows(IllegalArgumentException.class, () -> RowContainers.checkHashable(List.of(longer, shared)));
    }

    @Test
    void hashChecksIncludeWrappersThatDelegateHashCodeToTheirContents() {
        Object wrapped = "leaf";
        for (int i = 0; i < 256; i++) {
            wrapped = java.util.Optional.of(wrapped);
        }
        final Object key = wrapped;
        RowContainers.checkHashable(key);
        assertThrows(IllegalArgumentException.class, () -> RowContainers.checkHashable(java.util.Optional.of(key)));
        assertThrows(IllegalArgumentException.class, () -> RowContainers.checkHashable(List.of(key)));
    }

    // ---- describeRejected -------------------------------------------------------------------------------------------

    @Test
    void rejectedValuesShowScalarTextWithoutWalkingObjectGraphs() {
        assertEquals("null", RowContainers.describeRejected(null));
        for (final Object value : List.of("field", true, 'a', (byte) 5, (short) 3, 1, 2L, 1.25f, 9.5d, BigInteger.TEN, new BigDecimal("1.20"))) {
            assertEquals(value.toString(), RowContainers.describeRejected(value));
        }

        final List<Object> loop = new ArrayList<>();
        loop.add(List.of(loop));
        assertEquals(ArrayList.class.getName(), RowContainers.describeRejected(loop));
        assertEquals("java.lang.Object[]", RowContainers.describeRejected(loop.toArray()));
    }

    // ---- newCollection / newSizedCollection / mapFactory ------------------------------------------------------------

    @Test
    void collectionAndMapFactoriesRejectIncompatibleClasses() {
        for (final Class<?> type : List.of(String.class, Map.class)) {
            assertThrows(IllegalArgumentException.class, () -> RowContainers.newCollection(type, 2), type.getName());
            assertThrows(IllegalArgumentException.class, () -> RowContainers.newSizedCollection(type, 2), type.getName());
        }
        for (final Class<?> type : List.of(String.class, List.class)) {
            assertThrows(IllegalArgumentException.class, () -> RowContainers.mapFactory(type), type.getName());
        }
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, 1, 21 })
    void boundedQueuesHaveSpaceForTheWholeRowIncludingEmptyProjections(final int size) {
        final Collection<Object> result = RowContainers.newCollection(ArrayBlockingQueue.class, size);
        final var queue = assertInstanceOf(ArrayBlockingQueue.class, result);
        assertEquals(Math.max(1, size), queue.remainingCapacity());
    }

    @Test
    void customSizeConstructorsAreUsedOnlyForSizeAwareCodecs() {
        final CapacityList plain = assertInstanceOf(CapacityList.class, RowContainers.newCollection(CapacityList.class, 11));
        final CapacityList sized = assertInstanceOf(CapacityList.class, RowContainers.newSizedCollection(CapacityList.class, 11));
        assertEquals(-1, plain.argument);
        assertEquals(11, sized.argument);
    }

    @ParameterizedTest
    @ValueSource(classes = { PriorityQueue.class, PriorityBlockingQueue.class, LinkedBlockingQueue.class, LinkedBlockingDeque.class })
    void newSizedCollectionHandlesZeroCapacityQueues(final Class<?> cls) {
        final Collection<Object> empty = RowContainers.newSizedCollection(cls, 0);
        assertInstanceOf(cls, empty);
        assertTrue(empty.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(classes = { LinkedBlockingQueue.class, LinkedBlockingDeque.class, BlockingQueue.class, BlockingDeque.class })
    void linkedBlockingQueuesAcceptMoreElementsOnceTheRowIsRead(final Class<?> cls) {
        for (final Collection<Object> row : List.of(RowContainers.newCollection(cls, 1), RowContainers.newSizedCollection(cls, 1))) {
            assertInstanceOf(cls, row);
            row.add("a");
            assertTrue(((BlockingQueue<Object>) row).offer("b"));
        }
    }

    // ---- finish -----------------------------------------------------------------------------------------------------

    @Test
    void sequencedRowsPreserveColumnOrderAndSetSemantics() {
        final var factory = RowContainers.<String, Integer> mapFactory(SequencedMap.class);
        final var buffer = factory.apply(2);
        buffer.put("z", 1);
        buffer.put("a", 2);
        final SequencedMap<?, ?> map = RowContainers.finish(buffer, SequencedMap.class);
        assertEquals("z", map.firstEntry().getKey());
        assertEquals("a", map.lastEntry().getKey());
        assertTrue(factory.apply(1).isEmpty());

        final List<String> values = List.of("z", "z", "a");
        final Collection<Object> list = RowContainers.newCollection(SequencedCollection.class, values.size());
        list.addAll(values);
        assertSame(list, RowContainers.finish(list, SequencedCollection.class));
        assertEquals(values, List.copyOf(list));

        final Collection<Object> set = RowContainers.newCollection(SequencedSet.class, values.size());
        set.addAll(values);
        final SequencedSet<?> orderedSet = RowContainers.finish(set, SequencedSet.class);
        assertEquals(List.of("a", "z"), List.copyOf(orderedSet.reversed()));
    }

    @ParameterizedTest
    @ValueSource(classes = { CopyOnWriteArrayList.class, CopyOnWriteArraySet.class })
    void copyOnWriteRowsAreBuiltOnceAndCanBeModifiedIndependently(final Class<?> type) {
        final Collection<Object> buffer = RowContainers.newCollection(type, 3);
        assertFalse(type.isInstance(buffer));
        buffer.addAll(List.of(3, 1, 3));
        final Object row = RowContainers.finish(buffer, type);
        assertInstanceOf(type, row);
        assertSame(row, RowContainers.finish(row, type));
        buffer.clear();
        assertEquals(type == CopyOnWriteArrayList.class ? List.of(3, 1, 3) : List.of(3, 1), List.copyOf((Collection<?>) row));
    }

    @Test
    void immutableResultsHoldTheDecodedValuesAndRejectMutation() {
        final Collection<Object> values = RowContainers.newCollection(ImmutableCollection.class, 2);
        values.addAll(List.of("second", "first"));
        final Collection<?> immutable = RowContainers.finish(values, ImmutableCollection.class);
        assertEquals(List.of("second", "first"), List.copyOf(immutable));
        assertThrows(UnsupportedOperationException.class, immutable::clear);

        final Map<String, Integer> bimap = RowContainers.<String, Integer> mapFactory(ImmutableBiMap.class).apply(2);
        bimap.put("a", 1);
        assertThrows(IllegalArgumentException.class, () -> bimap.put("b", 1));
        bimap.put("b", 2);
        final Map<?, ?> result = RowContainers.finish(bimap, ImmutableBiMap.class);
        assertEquals(Map.of("a", 1, "b", 2), result);
        assertThrows(UnsupportedOperationException.class, result::clear);

        final var standard = RowContainers.mapFactory(ImmutableMap.class).apply(1);
        standard.put("a", 1);
        final Map<?, ?> map = RowContainers.finish(standard, ImmutableMap.class);
        assertNotSame(standard, map);
        assertEquals(Map.of("a", 1), map);
    }

    @Test
    void immutableMapsRetainTheBufferOrderAndComparator() {
        final Map<String, Integer> ordered = new LinkedHashMap<>();
        ordered.put("z", 1);
        ordered.put("b", 2);
        ordered.put("a", 3);
        final Map<?, ?> map = RowContainers.finish(ordered, ImmutableMap.class);
        assertEquals(List.of("z", "b", "a"), List.copyOf(map.keySet()));
        assertThrows(UnsupportedOperationException.class, map::clear);

        final var comparator = Comparator.comparingInt(String::length);
        for (final Class<?> type : List.of(ImmutableSortedMap.class, ImmutableNavigableMap.class)) {
            final var sorted = new TreeMap<String, Integer>(comparator);
            sorted.put("abc", 1);
            sorted.put("z", 2);
            sorted.put("be", 3);
            final var result = (SortedMap<?, ?>) RowContainers.finish(sorted, type);
            assertSame(comparator, result.comparator());
            assertEquals(List.of("z", "be", "abc"), List.copyOf(result.keySet()));
            assertThrows(UnsupportedOperationException.class, result::clear);
        }
    }

    @Test
    void immutableSetsUseTheFilledOrderAndComparator() {
        final var ordered = new LinkedHashSet<>(List.of("z", "b", "a"));
        final var set = RowContainers.finish(ordered, ImmutableSet.class);
        assertEquals(List.of("z", "b", "a"), List.copyOf((Collection<?>) set));

        final var comparator = Comparator.comparingInt(String::length);
        for (final Class<?> type : List.of(ImmutableSortedSet.class, ImmutableNavigableSet.class)) {
            final var sorted = new TreeSet<>(comparator);
            sorted.addAll(List.of("abc", "z", "be"));
            final var result = (SortedSet<?>) RowContainers.finish(sorted, type);
            assertSame(comparator, result.comparator());
            assertEquals(List.of("z", "be", "abc"), List.copyOf(result));
            assertThrows(UnsupportedOperationException.class, result::clear);
        }
    }

    @Test
    void immutableListsAndMapsWrapTheBufferWithItsNulls() {
        final List<Object> values = new ArrayList<>(Arrays.asList("a", null, 1));
        final ImmutableList<?> list = RowContainers.finish(values, ImmutableList.class);
        assertEquals(values, list);
        values.set(0, "b");
        assertEquals("b", list.get(0));
        assertThrows(UnsupportedOperationException.class, list::clear);

        final Map<Object, Object> fields = new LinkedHashMap<>();
        fields.put("a", null);
        final ImmutableMap<?, ?> map = RowContainers.finish(fields, ImmutableMap.class);
        fields.put("b", 1);
        assertEquals(fields, map);
        assertThrows(UnsupportedOperationException.class, map::clear);
    }

    @Test
    void finishConvertsAListToTheRequestedConcreteCollection() {
        final List<Integer> filled = List.of(3, 1, 3);
        final java.util.LinkedList<?> result = RowContainers.finish(filled, java.util.LinkedList.class);
        assertEquals(filled, result);
        result.clear();
        assertEquals(3, filled.size());
    }

    @Test
    void finishFallsBackToConversionWhenBufferDoesNotMatchImmutableTargetShape() {
        assertEquals(List.of("a"), RowContainers.finish(java.util.Set.of("a"), ImmutableList.class));
        assertEquals(java.util.Set.of("a", "b"), RowContainers.finish(List.of("a", "b"), ImmutableSet.class));
        assertEquals(List.of("a", "b"), List.copyOf(RowContainers.finish(List.of("b", "a"), ImmutableSortedSet.class)));
        assertEquals(List.of("a", "b"), List.copyOf(RowContainers.finish(List.of("b", "a"), ImmutableNavigableSet.class)));
        assertNull(RowContainers.finish(null, ImmutableMap.class));
        assertEquals(Map.of("a", 1, "b", 2), RowContainers.finish(Map.of("b", 2, "a", 1), ImmutableSortedMap.class));
        assertEquals(Map.of("a", 1, "b", 2), RowContainers.finish(Map.of("b", 2, "a", 1), ImmutableNavigableMap.class));
        assertEquals(Map.of("a", 1), RowContainers.finish(Map.of("a", 1), ImmutableBiMap.class));
    }

    public static class CapacityList extends ArrayList<Object> {
        private static final long serialVersionUID = 1L;
        private final int argument;

        public CapacityList() {
            argument = -1;
        }

        public CapacityList(final int argument) {
            this.argument = argument;
        }
    }
}
