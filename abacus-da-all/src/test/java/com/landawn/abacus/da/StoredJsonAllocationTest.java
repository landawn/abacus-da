package com.landawn.abacus.da;

import static com.landawn.abacus.da.AllocationAssertions.assertLinearAllocation;
import static com.landawn.abacus.da.AllocationAssertions.assumeAllocationCountersAvailable;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import org.bson.Document;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.da.mongodb.MongoDBBase;
import com.landawn.abacus.type.Type;

class StoredJsonAllocationTest {
    private static final BigDecimal AMOUNT = new BigDecimal("9007199254740993.1234567890");

    @Test
    void typedJsonDoesNotReparseNestedBeans() {
        final Type<?> type = Type.of(Batch.class);
        final String small = "{\"nodes\":" + values(12) + "}";
        final String large = "{\"nodes\":" + values(48) + "}";
        assertGrowth("Typed JSON", () -> (Batch) TypedJson.readStored(small, type), () -> (Batch) TypedJson.readStored(large, type));
    }

    @Test
    void mongoDoesNotReparseNestedBeans() {
        final Document small = new Document("nodes", values(12));
        final Document large = new Document("nodes", values(48));
        assertGrowth("MongoDB embedded JSON", () -> MongoDBBase.toEntity(small, Batch.class), () -> MongoDBBase.toEntity(large, Batch.class));
    }

    @Test
    void typedJsonDoesNotReparseCompositeMapKeys() {
        final Type<?> type = Type.of(Key.class);
        final String small = key(12);
        final String large = key(48);
        assertKeyGrowth("Typed JSON keys", () -> (Key) TypedJson.readStored(small, type), () -> (Key) TypedJson.readStored(large, type));
    }

    @Test
    void mongoDoesNotReparseCompositeMapKeys() {
        final Document small = new Document("children", children(12));
        final Document large = new Document("children", children(48));
        assertKeyGrowth("MongoDB embedded JSON keys", () -> MongoDBBase.toEntity(small, Key.class), () -> MongoDBBase.toEntity(large, Key.class));
    }

    private static String key(final int depth) {
        return "{\"children\":" + children(depth) + "}";
    }

    private static String children(final int depth) {
        return "{" + "{\"amount\":1.00,\"children\":{".repeat(depth - 1) + "{\"amount\":1.00}" + ":1}}".repeat(depth - 1) + ":1}";
    }

    private static void assertKeyGrowth(final String label, final Supplier<Key> small, final Supplier<Key> large) {
        assumeAllocationCountersAvailable();
        checkKeys(12, small.get());
        checkKeys(48, large.get());
        assertLinearAllocation(label, small, large);
    }

    private static void checkKeys(final int expected, final Key root) {
        int depth = 0;
        for (Key node = root; node.children != null;) {
            node = node.children.keySet().iterator().next();
            assertEquals(new BigDecimal("1.00"), node.amount);
            depth++;
        }
        assertEquals(expected, depth);
    }

    private static void assertGrowth(final String label, final Supplier<Batch> small, final Supplier<Batch> large) {
        assumeAllocationCountersAvailable();
        checkDepth(12, small.get());
        checkDepth(48, large.get());
        // A new parse of each child also reads all its descendants. Quadrupling the
        // depth should therefore reveal the repeated work without depending on timing.
        assertLinearAllocation(label, small, large);
    }

    private static String values(final int depth) {
        return "[" + ("{\"amount\":" + AMOUNT + ",\"child\":").repeat(depth) + "null" + "}".repeat(depth) + "]";
    }

    private static void checkDepth(final int expected, final Batch batch) {
        int depth = 0;
        for (Node node = batch.nodes().getFirst(); node != null; node = node.child()) {
            assertEquals(AMOUNT, node.amount());
            depth++;
        }
        assertEquals(expected, depth);
    }

    public record Node(Number amount, Node child) {
    }

    public record Batch(List<Node> nodes) {
    }

    public static class Key {
        public Number amount;
        public Map<Key, Number> children;
    }
}
