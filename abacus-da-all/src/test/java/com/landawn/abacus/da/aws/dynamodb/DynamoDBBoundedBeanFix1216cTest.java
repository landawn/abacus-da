/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.aws.dynamodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.da.ContainerTypesDecodeFix1216cTest.Address;
import com.landawn.abacus.da.ContainerTypesDecodeFix1216cTest.Box;
import com.landawn.abacus.da.ContainerTypesDecodeFix1216cTest.Holder;
import com.landawn.abacus.da.ContainerTypesDecodeFix1216cTest.Root;

import software.amazon.awssdk.services.dynamodb.model.AttributeValue;

/**
 * Fix round 2026-12-16c: DynamoDB item conversion of a bean with an open bounded position ({@code Box<List<Long>, ?>} of
 * {@code Box<A, B extends A>}; {@code Outer<Address>.In<?>} of {@code In<B extends T>}) converts its value to the bound.
 */
class DynamoDBBoundedBeanFix1216cTest {

    @Test
    void v2ItemConvertsTheOpenBoundedPositionToTheSuppliedArgument() {
        final Map<String, AttributeValue> box = Map.of("key", AttributeValue.fromL(List.of(AttributeValue.fromS("11"))), "value",
                AttributeValue.fromL(List.of(AttributeValue.fromS("12"))));

        assertLongLists(com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(Map.of("box", AttributeValue.fromM(box)), Holder.class).box);
    }

    @Test
    void v2ItemResolvesTheOpenPositionOfAnInnerBeanWithTheEnclosingArgument() {
        final AttributeValue child = AttributeValue.fromM(Map.of("zipCodeSaved", AttributeValue.fromS("02134")));
        final Root root = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(Map.of("inner", AttributeValue.fromM(Map.of("child", child))),
                Root.class);

        assertEquals("02134", assertInstanceOf(Address.class, root.inner.child).zip);
    }

    @Test
    void v1ItemConvertsTheOpenBoundedPositionToTheSuppliedArgument() {
        final Map<String, com.amazonaws.services.dynamodbv2.model.AttributeValue> box = Map.of("key",
                new com.amazonaws.services.dynamodbv2.model.AttributeValue().withL(new com.amazonaws.services.dynamodbv2.model.AttributeValue("11")), "value",
                new com.amazonaws.services.dynamodbv2.model.AttributeValue().withL(new com.amazonaws.services.dynamodbv2.model.AttributeValue("12")));

        assertLongLists(DynamoDBExecutor.toEntity(Map.of("box", new com.amazonaws.services.dynamodbv2.model.AttributeValue().withM(box)), Holder.class).box);
    }

    private static void assertLongLists(final Box<?, ?> box) {
        assertAll(() -> assertEquals(List.of(11L), box.key), () -> assertEquals(List.of(12L), box.value));
    }
}
