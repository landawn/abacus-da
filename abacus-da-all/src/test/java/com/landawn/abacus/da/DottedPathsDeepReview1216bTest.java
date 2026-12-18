package com.landawn.abacus.da;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Random;
import java.util.Set;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.parser.ParserUtil;

/**
 * Deep review 2026-12-16b: pins the dotted-path writer against the regular bean mapper for plain mutable beans
 * and the name precedence of {@link DottedPaths#property}.
 */
class DottedPathsDeepReview1216bTest {

    /** A plain mutable bean: no copying accessors, so both writers must produce the same tree. */
    public static class Item {
        public Item child;
        public List<Item> children;
        public LinkedHashSet<Item> members;
        public ArrayDeque<Item> queue;
        public String text;
        public Integer num;

        // Value-based hash with identity equality: a changed member must be reindexed in its set.
        @Override
        public int hashCode() {
            return Objects.hashCode(text) * 31 + Objects.hashCode(num);
        }

        @Override
        public boolean equals(final Object other) {
            return this == other;
        }
    }

    @Test
    void plainBeanPathsMatchTheRegularBeanMapperAndKeepSetsIndexed() {
        final var info = ParserUtil.getBeanInfo(Item.class);
        final String[] segments = { "child", "children", "members", "queue" };
        final Random random = new Random(1216);
        int delegated = 0;

        for (int i = 0; i < 3000; i++) {
            final long seed = random.nextLong();
            final Item viaDottedPaths = generate(new Random(seed), 0);
            final Item viaBeanInfo = generate(new Random(seed), 0);

            final StringBuilder path = new StringBuilder();
            for (int depth = 1 + random.nextInt(4); depth > 0; depth--) {
                path.append(segments[random.nextInt(segments.length)]).append('.');
            }
            final boolean number = random.nextBoolean();
            path.append(number ? "num" : "text");
            final String name = path.toString();
            final Object value = number ? (Object) random.nextInt(100) : "v" + i;

            if (!DottedPaths.set(viaDottedPaths, DottedPaths.resolve(info, name), value, null)) {
                delegated++;
                info.setPropValue(viaDottedPaths, name, value, true);
            }
            info.setPropValue(viaBeanInfo, name, value, true);

            final String actual = dump(viaDottedPaths, 0);
            assertEquals(dump(viaBeanInfo, 0), actual, name);
            assertFalse(actual.contains("STALE"), name);
        }

        // The hand-off to the regular path setter is exercised as well.
        assertTrue(delegated > 0);
    }

    private static Item generate(final Random random, final int depth) {
        final Item item = new Item();
        if (random.nextInt(3) == 0) {
            item.text = "t" + random.nextInt(9);
        }
        if (depth < 3) {
            if (random.nextInt(3) == 0) {
                item.child = generate(random, depth + 1);
            }
            switch (random.nextInt(5)) {
                case 1 -> item.children = new ArrayList<>();
                case 2 -> {
                    item.children = new ArrayList<>();
                    item.children.add(null);
                    if (random.nextBoolean()) {
                        item.children.add(generate(random, depth + 1));
                    }
                }
                case 3 -> item.children = new ArrayList<>(List.of(generate(random, depth + 1)));
                case 4 -> item.children = new ArrayList<>(List.of(generate(random, depth + 1), generate(random, depth + 1)));
                default -> {
                }
            }
            if (random.nextBoolean()) {
                item.queue = new ArrayDeque<>();
                if (random.nextBoolean()) {
                    item.queue.add(generate(random, depth + 1));
                }
            }
            switch (random.nextInt(4)) {
                case 1 -> item.members = new LinkedHashSet<>();
                case 2 -> item.members = new LinkedHashSet<>(List.of(generate(random, depth + 1)));
                case 3 -> {
                    item.members = new LinkedHashSet<>();
                    item.members.add(generate(random, depth + 1));
                    item.members.add(generate(random, depth + 1));
                }
                default -> {
                }
            }
        }
        return item;
    }

    private static String dump(final Object value, final int depth) {
        if (value == null) {
            return "null";
        }
        if (value instanceof final Item item) {
            return "Item(" + item.text + "," + item.num + ",child=" + dump(item.child, depth + 1) + ",children=" + dump(item.children, depth + 1) + ",members="
                    + dump(item.members, depth + 1) + ",queue=" + dump(item.queue, depth + 1) + ")";
        }
        final Collection<?> values = (Collection<?>) value;
        final StringBuilder result = new StringBuilder(values.getClass().getSimpleName());
        if (values instanceof final Set<?> set && !values.stream().allMatch(set::contains)) {
            result.append("!STALE");
        }
        result.append('[');
        for (final Object element : values) {
            result.append(dump(element, depth + 1)).append(';');
        }
        return result.append(']').toString();
    }

    public static class Mixed {
        public String upc;
        @Column(name = "UPC")
        public String code;
        public String a;
        @Column(name = "a")
        public String b;
    }

    @Test
    void exactNamesWinOverColumnsAndExactColumnsWinOverCaseVariants() {
        final var info = ParserUtil.getBeanInfo(Mixed.class);
        assertFalse(DottedPaths.hasColumnOverrides(Mixed.class));
        assertSame(info.getPropInfo("upc"), DottedPaths.property(info, "upc"));
        assertEquals("code", DottedPaths.property(info, "UPC").name);
        // A Java property name takes precedence over an equal column name of another property.
        assertEquals("a", DottedPaths.property(info, "a").name);
        assertEquals("b", DottedPaths.property(info, "b").name);
    }
}
