package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.bson.Document;
import org.junit.jupiter.api.Test;

class MongoRecursiveConversionTest {
    @Test
    void iterableAndOptionalCannotHideAnEndlessElementDeclaration() {
        for (final Class<?> type : List.of(IterableBranch.class, WrappedBranch.class)) {
            final var failure = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(7, type));
            assertTrue(failure.getMessage().contains("without end"), failure::getMessage);
        }
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("values", 7), WrappedRoot.class));
    }

    @Test
    void finiteDataTerminatesAtAnEmptyContainerEvenWhenItsDeclaredTypeRepeats() {
        final var root = MongoDBBase.toEntity(new Document("values", List.of(List.of(List.of()))), WrappedRoot.class);
        final var child = root.values().getFirst().orElseThrow().iterator().next();
        assertTrue(child.isEmpty());
        assertEquals(List.of(List.of(List.of())), MongoDBBase.convertBsonValue(List.of(List.of(List.of())), IterableBranch.class));
    }

    @Test
    void cyclicDocumentIsRejectedWithoutCallingItsToString() {
        final Document first = new Document("name", "a");
        final Document second = new Document("name", "b").append("child", first);
        first.put("child", second);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(first, Node.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(first, MutableNode.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(first, Node.class));

        first.remove("child");
        assertEquals("a", MongoDBBase.toEntity(second, Node.class).child().name());
        assertNull(MongoDBBase.toEntity(first, MutableNode.class).getChild());
    }

    @Test
    void cyclicContainersAreRejectedAtTheRevisitedInput() {
        final Document map = new Document();
        map.put("self", map);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(map, RecursiveMap.class));

        final List<Object> list = new ArrayList<>();
        list.add(list);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(list, RecursiveList.class));
        final Object[] array = new Object[1];
        array[0] = array;
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("values", array), ListRoot.class));

        final Document node = new Document();
        node.put("byName", Map.of("loop", List.of(node)));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(node, Index.class));
    }

    @Test
    void aChildCanBeSharedAcrossSiblingsAndWrappedAsASingleElement() {
        final Document child = new Document("name", "item");
        final Document fields = new Document("left", child).append("right", child).append("children", List.of(child, child)).append("one", child);
        final Pair pair = MongoDBBase.toEntity(fields, Pair.class);
        final Node expected = new Node("item", null);
        assertEquals(expected, pair.left());
        assertEquals(expected, pair.right());
        assertEquals(List.of(expected, expected), pair.children());
        assertEquals(List.of(expected), pair.one());
    }

    @Test
    void aSingleDocumentWrappedIntoAnArrayCannotRestartACycle() {
        final Document row = new Document();
        row.put("children", row);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(row, ArrayNode.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(row, ArrayNode[].class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(row, OptionalNode.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(row, CollectionNode.class));

        row.put("children", new Document("name", "child"));
        assertEquals("child", MongoDBBase.toEntity(row, ArrayNode.class).children()[0].name());
        assertEquals("child", MongoDBBase.toEntity(row, CollectionNode.class).children().getFirst().name());
    }

    public record ArrayNode(String name, ArrayNode[] children) {
    }

    public record CollectionNode(String name, Children children) {
    }

    public static class Children extends ArrayList<CollectionNode> {
        private static final long serialVersionUID = 1L;
    }

    public record OptionalNode(Optional<OptionalNode> children) {
    }

    // Each level grows the type argument, but no collection class repeats. The former 16-growth
    // cutoff incorrectly rejected this finite chain just before its terminal Long.
    @Test
    void growingArgumentsOnDistinctCollectionClassesTerminateAtTheDeclaredLeaf() {
        Object level = MongoDBBase.toEntity(new Document("chain", 7), Finite.class).chain();
        for (int i = 0; i < 17; i++) {
            level = ((List<?>) level).getFirst();
        }
        assertEquals(7L, level);
    }

    public record Finite(C0<String> chain) {
    }

    public static class C0<T> extends ArrayList<C1<List<T>>> {
        private static final long serialVersionUID = 1L;
    }

    public static class C1<T> extends ArrayList<C2<List<T>>> {
        private static final long serialVersionUID = 1L;
    }

    public static class C2<T> extends ArrayList<C3<List<T>>> {
        private static final long serialVersionUID = 1L;
    }

    public static class C3<T> extends ArrayList<C4<List<T>>> {
        private static final long serialVersionUID = 1L;
    }

    public static class C4<T> extends ArrayList<C5<List<T>>> {
        private static final long serialVersionUID = 1L;
    }

    public static class C5<T> extends ArrayList<C6<List<T>>> {
        private static final long serialVersionUID = 1L;
    }

    public static class C6<T> extends ArrayList<C7<List<T>>> {
        private static final long serialVersionUID = 1L;
    }

    public static class C7<T> extends ArrayList<C8<List<T>>> {
        private static final long serialVersionUID = 1L;
    }

    public static class C8<T> extends ArrayList<C9<List<T>>> {
        private static final long serialVersionUID = 1L;
    }

    public static class C9<T> extends ArrayList<C10<List<T>>> {
        private static final long serialVersionUID = 1L;
    }

    public static class C10<T> extends ArrayList<C11<List<T>>> {
        private static final long serialVersionUID = 1L;
    }

    public static class C11<T> extends ArrayList<C12<List<T>>> {
        private static final long serialVersionUID = 1L;
    }

    public static class C12<T> extends ArrayList<C13<List<T>>> {
        private static final long serialVersionUID = 1L;
    }

    public static class C13<T> extends ArrayList<C14<List<T>>> {
        private static final long serialVersionUID = 1L;
    }

    public static class C14<T> extends ArrayList<C15<List<T>>> {
        private static final long serialVersionUID = 1L;
    }

    public static class C15<T> extends ArrayList<C16<List<T>>> {
        private static final long serialVersionUID = 1L;
    }

    public static class C16<T> extends ArrayList<Long> {
        private static final long serialVersionUID = 1L;
    }

    public static class IterableBranch extends ArrayList<Iterable<IterableBranch>> {
        private static final long serialVersionUID = 1L;
    }

    public static class WrappedBranch extends ArrayList<Optional<Iterable<WrappedBranch>>> {
        private static final long serialVersionUID = 1L;
    }

    public record WrappedRoot(WrappedBranch values) {
    }

    public static class RecursiveMap extends LinkedHashMap<String, RecursiveMap> {
        private static final long serialVersionUID = 1L;
    }

    public static class RecursiveList extends ArrayList<RecursiveList> {
        private static final long serialVersionUID = 1L;
    }

    public record ListRoot(RecursiveList values) {
    }

    public record Index(Map<String, List<Index>> byName) {
    }

    public record Node(String name, Node child) {
    }

    public record Pair(Node left, Node right, List<Node> children, List<Node> one) {
    }

    public static class MutableNode {
        private MutableNode child;

        public MutableNode getChild() {
            return child;
        }

        public void setChild(final MutableNode child) {
            this.child = child;
        }
    }
}
