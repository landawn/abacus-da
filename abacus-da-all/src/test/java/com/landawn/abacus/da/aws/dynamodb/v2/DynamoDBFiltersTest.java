/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.aws.dynamodb.v2;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.AbstractCollection;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.ConditionBuilder;
import com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.Filters;

import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.ComparisonOperator;
import software.amazon.awssdk.services.dynamodb.model.Condition;

public class DynamoDBFiltersTest {

    // ---- Filters ----

    @Test
    public void testFiltersEq() {
        final Map<String, Condition> result = Filters.eq("name", "abc");

        assertNotNull(result);
        assertEquals(1, result.size());
        assertEquals(ComparisonOperator.EQ, result.get("name").comparisonOperator());
        assertEquals(1, result.get("name").attributeValueList().size());
        assertEquals("abc", result.get("name").attributeValueList().get(0).s());
        assertEquals(List.of(AttributeValue.fromNul(true)), Filters.eq("a", null).get("a").attributeValueList());
    }

    @Test
    public void testFiltersNe() {
        final Map<String, Condition> result = Filters.ne("name", "test");

        assertNotNull(result);
        assertEquals(ComparisonOperator.NE, result.get("name").comparisonOperator());
    }

    @Test
    public void testFiltersGt() {
        final Map<String, Condition> result = Filters.gt("age", 18);

        assertNotNull(result);
        assertEquals(ComparisonOperator.GT, result.get("age").comparisonOperator());
    }

    @Test
    public void testFiltersGe() {
        final Map<String, Condition> result = Filters.ge("age", 18);

        assertNotNull(result);
        assertEquals(ComparisonOperator.GE, result.get("age").comparisonOperator());
    }

    @Test
    public void testFiltersLt() {
        final Map<String, Condition> result = Filters.lt("age", 65);

        assertNotNull(result);
        assertEquals(ComparisonOperator.LT, result.get("age").comparisonOperator());
    }

    @Test
    public void testFiltersLe() {
        final Map<String, Condition> result = Filters.le("age", 65);

        assertNotNull(result);
        assertEquals(ComparisonOperator.LE, result.get("age").comparisonOperator());
    }

    @Test
    public void testFiltersBt() {
        final Map<String, Condition> result = Filters.bt("age", 18, 65);

        assertNotNull(result);
        assertEquals(ComparisonOperator.BETWEEN, result.get("age").comparisonOperator());
        assertEquals(2, result.get("age").attributeValueList().size());
        assertEquals("18", result.get("age").attributeValueList().get(0).n());
        assertEquals("65", result.get("age").attributeValueList().get(1).n());
    }

    @Test
    public void testFiltersIsNull() {
        final Map<String, Condition> result = Filters.isNull("optional");

        assertNotNull(result);
        assertEquals(ComparisonOperator.NULL, result.get("optional").comparisonOperator());
        assertFalse(result.get("optional").hasAttributeValueList());
    }

    @Test
    public void testFiltersNotNull() {
        final Map<String, Condition> result = Filters.notNull("required");

        assertNotNull(result);
        assertEquals(ComparisonOperator.NOT_NULL, result.get("required").comparisonOperator());
        assertFalse(result.get("required").hasAttributeValueList());
    }

    @Test
    public void testFiltersContains() {
        final Map<String, Condition> result = Filters.contains("tags", "java");

        assertNotNull(result);
        assertEquals(ComparisonOperator.CONTAINS, result.get("tags").comparisonOperator());
    }

    @Test
    public void testFiltersNotContains() {
        final Map<String, Condition> result = Filters.notContains("tags", "python");

        assertNotNull(result);
        assertEquals(ComparisonOperator.NOT_CONTAINS, result.get("tags").comparisonOperator());
    }

    @Test
    public void testFiltersBeginsWith() {
        final Map<String, Condition> result = Filters.beginsWith("name", "John");

        assertNotNull(result);
        assertEquals(ComparisonOperator.BEGINS_WITH, result.get("name").comparisonOperator());
    }

    @Test
    public void testFiltersInVarargs() {
        final Map<String, Condition> result = Filters.in("status", "active", "pending", "approved");

        assertNotNull(result);
        assertEquals(ComparisonOperator.IN, result.get("status").comparisonOperator());
        assertEquals(3, result.get("status").attributeValueList().size());
    }

    @Test
    public void testFiltersInCollection() {
        final Map<String, Condition> result = Filters.in("status", List.of("active", "pending", "approved"));

        assertNotNull(result);
        assertEquals(ComparisonOperator.IN, result.get("status").comparisonOperator());
        assertEquals(3, result.get("status").attributeValueList().size());
    }

    @Test
    public void testFiltersInRejectsInvalidArguments() {
        assertThrows(IllegalArgumentException.class, () -> Filters.in("status", new Object[0]));
        assertThrows(IllegalArgumentException.class, () -> Filters.in("status", (Object[]) null));
        assertThrows(IllegalArgumentException.class, () -> Filters.in((String) null, "active"));
        assertThrows(IllegalArgumentException.class, () -> Filters.in("", "active"));
        assertThrows(IllegalArgumentException.class, () -> Filters.in("status", (java.util.Collection<?>) null));
        assertThrows(IllegalArgumentException.class, () -> Filters.in("status", List.of()));
    }

    @Test
    public void testFiltersInCollectionHandlesConcurrentSizeMismatchAndEmptyDrain() {
        // Under-reporting size (simulates concurrent growth between size() and iteration).
        final AbstractCollection<String> growing = new AbstractCollection<>() {
            private final List<String> backing = List.of("a", "b", "c");

            @Override
            public Iterator<String> iterator() {
                return backing.iterator();
            }

            @Override
            public int size() {
                return 1;
            }
        };
        final Map<String, Condition> grown = Filters.in("status", growing);
        assertEquals(3, grown.get("status").attributeValueList().size());
        assertEquals("c", grown.get("status").attributeValueList().get(2).s());

        // Over-reporting size (simulates concurrent shrink between size() and iteration).
        final AbstractCollection<String> shrinking = new AbstractCollection<>() {
            private final List<String> backing = List.of("a", "b");

            @Override
            public Iterator<String> iterator() {
                return backing.iterator();
            }

            @Override
            public int size() {
                return 5;
            }
        };
        final Map<String, Condition> shrunk = Filters.in("status", shrinking);
        assertEquals(2, shrunk.get("status").attributeValueList().size());
        assertEquals("b", shrunk.get("status").attributeValueList().get(1).s());

        // Reports non-empty size but iterator yields nothing -> rejected instead of emitting an empty IN list.
        final AbstractCollection<String> drained = new AbstractCollection<>() {
            @Override
            public Iterator<String> iterator() {
                return List.<String> of().iterator();
            }

            @Override
            public int size() {
                return 2;
            }
        };
        assertThrows(IllegalArgumentException.class, () -> Filters.in("status", drained));
    }

    @Test
    public void testFiltersRejectNullOrEmptyAttributeName() {
        assertThrows(IllegalArgumentException.class, () -> Filters.eq(null, "v"));
        assertThrows(IllegalArgumentException.class, () -> Filters.eq("", "v"));
        assertThrows(IllegalArgumentException.class, () -> Filters.ne(null, "v"));
        assertThrows(IllegalArgumentException.class, () -> Filters.gt(null, 1));
        assertThrows(IllegalArgumentException.class, () -> Filters.ge(null, 1));
        assertThrows(IllegalArgumentException.class, () -> Filters.lt(null, 1));
        assertThrows(IllegalArgumentException.class, () -> Filters.le(null, 1));
        assertThrows(IllegalArgumentException.class, () -> Filters.bt(null, 1, 2));
        assertThrows(IllegalArgumentException.class, () -> Filters.isNull(null));
        assertThrows(IllegalArgumentException.class, () -> Filters.notNull(null));
        assertThrows(IllegalArgumentException.class, () -> Filters.contains(null, "v"));
        assertThrows(IllegalArgumentException.class, () -> Filters.notContains(null, "v"));
        assertThrows(IllegalArgumentException.class, () -> Filters.beginsWith(null, "v"));
    }

    @Test
    public void testFiltersBuilder() {
        assertNotNull(Filters.builder());
    }

    // ---- ConditionBuilder ----

    @Test
    public void testConditionBuilderEq() {
        final Map<String, Condition> result = ConditionBuilder.create().eq("name", "test").build();

        assertNotNull(result);
        assertEquals(1, result.size());
        assertEquals(ComparisonOperator.EQ, result.get("name").comparisonOperator());
    }

    @Test
    public void testConditionBuilderNeAndArrayOperand() {
        final Map<String, Condition> result = Filters.builder().ne("name", "test").build();
        assertEquals(ComparisonOperator.NE, result.get("name").comparisonOperator());

        // An array operand is encoded as a single value, not spread into multiple operand entries.
        final Condition array = Filters.builder().ne("a", new Object[] { 1, 2 }).build().get("a");
        assertEquals(ComparisonOperator.NE, array.comparisonOperator());
        assertEquals(List.of(AttributeValue.fromS("[1, 2]")), array.attributeValueList());
    }

    @Test
    public void testConditionBuilderGtAndGe() {
        assertEquals(ComparisonOperator.GT, Filters.builder().gt("age", 18).build().get("age").comparisonOperator());
        assertEquals(ComparisonOperator.GE, Filters.builder().ge("age", 18).build().get("age").comparisonOperator());
    }

    @Test
    public void testConditionBuilderLtAndLe() {
        assertEquals(ComparisonOperator.LT, Filters.builder().lt("age", 65).build().get("age").comparisonOperator());
        assertEquals(ComparisonOperator.LE, Filters.builder().le("age", 65).build().get("age").comparisonOperator());
    }

    @Test
    public void testConditionBuilderBt() {
        final Map<String, Condition> result = Filters.builder().bt("age", 18, 65).build();

        assertEquals(ComparisonOperator.BETWEEN, result.get("age").comparisonOperator());
        assertEquals(2, result.get("age").attributeValueList().size());
    }

    @Test
    public void testConditionBuilderIsNullAndNotNullSendNoValueList() {
        final Map<String, Condition> isNullResult = Filters.builder().isNull("optional").build();
        final Map<String, Condition> notNullResult = Filters.builder().notNull("required").build();

        assertEquals(ComparisonOperator.NULL, isNullResult.get("optional").comparisonOperator());
        assertFalse(isNullResult.get("optional").hasAttributeValueList());
        assertEquals(ComparisonOperator.NOT_NULL, notNullResult.get("required").comparisonOperator());
        assertFalse(notNullResult.get("required").hasAttributeValueList());
    }

    @Test
    public void testConditionBuilderContainsNotContainsAndBeginsWith() {
        assertEquals(ComparisonOperator.CONTAINS, Filters.builder().contains("tags", "java").build().get("tags").comparisonOperator());
        assertEquals(ComparisonOperator.NOT_CONTAINS, Filters.builder().notContains("tags", "python").build().get("tags").comparisonOperator());
        assertEquals(ComparisonOperator.BEGINS_WITH, Filters.builder().beginsWith("name", "John").build().get("name").comparisonOperator());
    }

    @Test
    public void testConditionBuilderInVarargsAndCollection() {
        final Map<String, Condition> single = Filters.builder().in("status", "active").build();
        assertEquals(ComparisonOperator.IN, single.get("status").comparisonOperator());
        assertEquals(1, single.get("status").attributeValueList().size());

        final Map<String, Condition> fromCollection = Filters.builder().in("numbers", List.of(1, 2, 3, 4, 5)).build();
        assertNotNull(fromCollection);
        assertEquals(1, fromCollection.size());
        assertEquals(ComparisonOperator.IN, fromCollection.get("numbers").comparisonOperator());
        assertEquals(5, fromCollection.get("numbers").attributeValueList().size());
    }

    @Test
    public void testConditionBuilderAllOperations() {
        final Map<String, Condition> result = Filters.builder()
                .eq("field1", "value1")
                .ne("field2", "value2")
                .gt("field3", 10)
                .ge("field4", 20)
                .lt("field5", 30)
                .le("field6", 40)
                .bt("field7", 1, 100)
                .isNull("field8")
                .notNull("field9")
                .contains("field10", "substring")
                .notContains("field11", "excluded")
                .beginsWith("field12", "prefix")
                .in("field13", "a", "b", "c")
                .build();

        assertNotNull(result);
        assertEquals(13, result.size());
        assertEquals(ComparisonOperator.EQ, result.get("field1").comparisonOperator());
        assertEquals(ComparisonOperator.NE, result.get("field2").comparisonOperator());
        assertEquals(ComparisonOperator.GT, result.get("field3").comparisonOperator());
        assertEquals(ComparisonOperator.GE, result.get("field4").comparisonOperator());
        assertEquals(ComparisonOperator.LT, result.get("field5").comparisonOperator());
        assertEquals(ComparisonOperator.LE, result.get("field6").comparisonOperator());
        assertEquals(ComparisonOperator.BETWEEN, result.get("field7").comparisonOperator());
        assertEquals(ComparisonOperator.NULL, result.get("field8").comparisonOperator());
        assertEquals(ComparisonOperator.NOT_NULL, result.get("field9").comparisonOperator());
        assertEquals(ComparisonOperator.CONTAINS, result.get("field10").comparisonOperator());
        assertEquals(ComparisonOperator.NOT_CONTAINS, result.get("field11").comparisonOperator());
        assertEquals(ComparisonOperator.BEGINS_WITH, result.get("field12").comparisonOperator());
        assertEquals(ComparisonOperator.IN, result.get("field13").comparisonOperator());
    }

    @Test
    public void testConditionBuilderRejectsReuseAfterBuild() {
        final ConditionBuilder builder = Filters.builder().eq("x", 1);
        final Map<String, Condition> first = builder.build();

        assertNotNull(first);
        assertEquals(1, first.size());
        assertThrows(IllegalStateException.class, builder::build);
        assertThrows(IllegalStateException.class, () -> builder.eq("y", 2));
        assertThrows(IllegalStateException.class, () -> builder.in("z", "a", "b"));
        assertThrows(IllegalStateException.class, () -> builder.isNull("w"));
    }

    @Test
    public void testConditionBuilderRejectsNullOrEmptyAttributeName() {
        assertThrows(IllegalArgumentException.class, () -> Filters.builder().eq(null, "v"));
        assertThrows(IllegalArgumentException.class, () -> Filters.builder().eq("", "v"));
        assertThrows(IllegalArgumentException.class, () -> Filters.builder().ne(null, "v"));
        assertThrows(IllegalArgumentException.class, () -> Filters.builder().gt(null, 1));
        assertThrows(IllegalArgumentException.class, () -> Filters.builder().ge(null, 1));
        assertThrows(IllegalArgumentException.class, () -> Filters.builder().lt(null, 1));
        assertThrows(IllegalArgumentException.class, () -> Filters.builder().le(null, 1));
        assertThrows(IllegalArgumentException.class, () -> Filters.builder().bt(null, 1, 2));
        assertThrows(IllegalArgumentException.class, () -> Filters.builder().isNull(null));
        assertThrows(IllegalArgumentException.class, () -> Filters.builder().notNull(null));
        assertThrows(IllegalArgumentException.class, () -> Filters.builder().contains(null, "v"));
        assertThrows(IllegalArgumentException.class, () -> Filters.builder().notContains(null, "v"));
        assertThrows(IllegalArgumentException.class, () -> Filters.builder().beginsWith(null, "v"));
    }
}
