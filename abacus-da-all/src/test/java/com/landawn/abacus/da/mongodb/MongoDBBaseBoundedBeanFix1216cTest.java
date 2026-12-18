/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import java.util.List;

import org.bson.Document;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.da.ContainerTypesDecodeFix1216cTest.Address;
import com.landawn.abacus.da.ContainerTypesDecodeFix1216cTest.BoundedList;
import com.landawn.abacus.da.ContainerTypesDecodeFix1216cTest.Box;
import com.landawn.abacus.da.ContainerTypesDecodeFix1216cTest.Holder;
import com.landawn.abacus.da.ContainerTypesDecodeFix1216cTest.Root;

/**
 * Fix round 2026-12-16c: MongoDB entity conversion of a bean with an open bounded position. The {@code value} of a
 * {@code Box<List<Long>, ?>} ({@code Box<A, B extends A>}) kept the decoded Strings, and the {@code child} of an
 * {@code Outer<Address>.In<?>} ({@code In<B extends T>}) stayed a Document.
 */
class MongoDBBaseBoundedBeanFix1216cTest {

    public static class RawHolder {
        @SuppressWarnings("rawtypes")
        public BoundedList raw;
    }

    @Test
    void rawBeanKeepsItsDeclaredElementBoundAtTheRootAndInBothEmbeddedForms() {
        final Document doc = new Document("value", List.of("12"));
        assertEquals(List.of(12L), MongoDBBase.toEntity(doc, BoundedList.class).value);

        for (final Object value : List.of(doc, "{\"value\":[\"12\"]}")) {
            final RawHolder holder = MongoDBBase.toEntity(new Document("raw", value), RawHolder.class);
            assertEquals(List.of(12L), holder.raw.value);
        }
    }

    @Test
    void toEntityConvertsTheOpenBoundedPositionToTheSuppliedArgument() {
        final Holder holder = MongoDBBase.toEntity(new Document("box", new Document("key", List.of("11")).append("value", List.of("12"))), Holder.class);

        assertLongLists(holder.box);
    }

    @Test
    void storedJsonTextConvertsTheOpenBoundedPositionToTheSuppliedArgument() {
        // A bean stored as JSON text is read by the stored-JSON reader of the adapter.
        assertLongLists(MongoDBBase.toEntity(new Document("box", "{\"key\":[\"11\"],\"value\":[\"12\"]}"), Holder.class).box);
    }

    @Test
    void toEntityResolvesTheOpenPositionOfAnInnerBeanWithTheEnclosingArgument() {
        final Root root = MongoDBBase.toEntity(new Document("inner", new Document("child", new Document("zipCodeSaved", "02134"))), Root.class);

        assertEquals("02134", assertInstanceOf(Address.class, root.inner.child).zip);
    }

    @Test
    void storedJsonTextResolvesTheOpenPositionOfAnInnerBeanWithTheEnclosingArgument() {
        final Root root = MongoDBBase.toEntity(new Document("inner", "{\"child\":{\"zipCodeSaved\":\"02134\"}}"), Root.class);

        assertEquals("02134", assertInstanceOf(Address.class, root.inner.child).zip);
    }

    private static void assertLongLists(final Box<?, ?> box) {
        assertAll(() -> assertEquals(List.of(11L), box.key), () -> assertEquals(List.of(12L), box.value));
    }
}
