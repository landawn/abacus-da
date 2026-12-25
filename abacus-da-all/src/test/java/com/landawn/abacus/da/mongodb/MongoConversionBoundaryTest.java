/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.Document;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.util.N;
import com.mongodb.client.MongoIterable;

class MongoConversionBoundaryTest {
    public static final class Event {
        public LocalDateTime start;
        public Integer[] numbers;
        public Map<String, Object> metadata;
    }

    @Test
    void decimalEpochMillisecondsAreTruncatedInUtcAndOutOfRangeValuesAreRejected() {
        final BigDecimal millis = new BigDecimal("-9007199254740993.875");
        final LocalDateTime expected = LocalDateTime.ofInstant(Instant.ofEpochMilli(-9007199254740993L), ZoneOffset.UTC);
        assertEquals(expected, MongoDBBase.convertBsonValue(millis, LocalDateTime.class));
        assertEquals(expected, MongoDBBase.toEntity(new Document("start", millis), Event.class).start);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("start", new BigDecimal("1e40")), Event.class));
    }

    @Test
    void nativeMapAndStoredNullableArrayKeepTheirElements() {
        final Map<String, Object> metadata = Map.of("code", List.of(1, "x"));
        final Event event = MongoDBBase.toEntity(new Document("numbers", "[-2, null, 5]").append("metadata", metadata), Event.class);
        assertArrayEquals(new Integer[] { -2, null, 5 }, event.numbers);
        assertSame(metadata, event.metadata);
    }

    public static final class Node {
        private Node child;

        public Node getChild() {
            return child;
        }

        public void setChild(final Node child) {
            this.child = child;
        }
    }

    @Test
    void cyclicBeanPropertiesAndObjectArraysAreRejectedWithoutChangingTheSource() {
        final Node node = new Node();
        node.setChild(node);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDBObject(node));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toBSONObject(node));
        assertSame(node, node.getChild());

        final Object[] cycle = { null };
        cycle[0] = cycle;
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(cycle, BsonArray.class));
        assertSame(cycle, cycle[0]);
    }

    @Test
    void diagnosticFormattingDoesNotHideAConversionFailure() {
        final Object badValue = new Object() {
            @Override
            public String toString() {
                throw new IllegalStateException("not printable");
            }
        };
        final IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(badValue, Number.class));
        assertTrue(error.getMessage().contains("java.lang.Number"));
    }

    public record View(String name) {
    }

    public static final class Source {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    @Test
    void mapsAnExistingBeanAndADocumentIntoTheSameRowType() {
        final Source bean = new Source();
        bean.setName("Ada");
        @SuppressWarnings("unchecked")
        final MongoIterable<Object> rows = mock(MongoIterable.class);
        MongoIterableStubs.stubRows(rows, List.of(bean, new Document("name", "Bob")));
        assertEquals(List.of(new View("Ada"), new View("Bob")), MongoDBBase.toList(rows, View.class));
    }

    @Test
    void aNullScalarCannotMaskAnAdditionalProjectedColumn() {
        final Document row = new Document("_id", 7).append("value", null);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of("_id", "value"), List.of(row), Integer.class));
        assertEquals(Arrays.asList((Integer) null), MongoDBBase.extractData(List.of("value"), List.of(row), Integer.class).getColumn("value"));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of(row), Integer.class));
    }

    public record Leaf<T>(T data) {
    }

    public record Group<T>(String label, T[] array, Leaf<List<T>> values) {
    }

    public record Root(Group<String> group) {
    }

    @Test
    void nestedGenericRecordsPreserveArrayAndParameterizedComponents() {
        final var group = new Group<>("g", new String[] { "A", "B" }, new Leaf<>(List.of("first", "second")));
        final Root source = new Root(group);
        final var expected = new Document("group",
                new Document("label", "g").append("array", List.of("A", "B")).append("values", new Document("data", List.of("first", "second"))));
        assertEquals(expected.toBsonDocument(), new Document(MongoDBBase.toDBObject(source)).toBsonDocument(Document.class, MongoDBBase.codecRegistry));
        assertEquals(expected.toBsonDocument(), new Document(MongoDBBase.toBSONObject(source)).toBsonDocument(Document.class, MongoDBBase.codecRegistry));
    }

    public record Raw(@SuppressWarnings("rawtypes") Leaf value) {
    }

    @Test
    void rawRecordDeclarationReadsTheBoundOfTheComponent() {
        final Raw source = new Raw(new Leaf<>("abc"));
        assertEquals(Map.of("value", Map.of("data", "abc")), MongoDBBase.toDBObject(source));
    }

    @Test
    void anUnsupportedScalarAndAnAbstractBeanAreRejectedAsEntityTypes() {
        final Document row = new Document("name", "Ada");
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(row, String.class));
        assertThrows(UnsupportedOperationException.class, () -> MongoDBBase.toEntity(row, AbstractEntity.class));
    }

    public abstract static class AbstractEntity {
        public abstract String getName();

        public abstract void setName(String name);
    }

    @Test
    void aNativeDocumentUsedAsADeclaredElementRetainsItsBsonFields() {
        final BsonDocument nativeRow = BsonDocument.parse("{code: 4}");
        assertSame(nativeRow, MongoDBBase.toDeclaredElement(nativeRow, N.typeOf(BsonDocument.class), null));
    }

    @Test
    void blankTextCannotSupplyAnIntegerArrayAndWhitespaceIsValidJsonPadding() {
        assertNull(MongoDBBase.toDeclaredElement("  ", N.typeOf(Integer[].class), null));
        assertArrayEquals(new Integer[] { -2, null, 5 }, MongoDBBase.convertBsonValue("  [-2, null, 5]  ", Integer[].class));
    }

    @Test
    void anUnopenedCursorNeedsNoCleanup() {
        assertDoesNotThrow(() -> MongoDBBase.closeCursor(null));
    }

    public static final class NonNullBatch extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;

        @Override
        public void putAll(final Map<? extends String, ?> fields) {
            if (fields.containsValue(null)) {
                throw new NullPointerException("Null value in bulk copy");
            }
            super.putAll(fields);
        }
    }

    @Test
    void theOriginalBulkMapFailureIsPropagatedWhenIndividualFieldsAreAccepted() {
        final Document source = new Document("name", "Ada").append("city", null);
        final NullPointerException failure = assertThrows(NullPointerException.class, () -> MongoDBBase.readRow(source, NonNullBatch.class));
        assertEquals("Null value in bulk copy", failure.getMessage());
        assertTrue(source.containsKey("city"));
    }

    @Test
    void integralAndAtomicNumbersUseTheSameEpochMillisecondUnit() {
        final LocalDateTime expected = LocalDateTime.ofInstant(Instant.ofEpochMilli(7), ZoneOffset.UTC);
        for (final Number n : List.of((byte) 7, (short) 7, 7, 7L, BigInteger.valueOf(7), new AtomicInteger(7), new AtomicLong(7))) {
            assertEquals(expected, MongoDBBase.convertBsonValue(n, LocalDateTime.class), n.getClass().getName());
        }
        final BigInteger overflow = BigInteger.valueOf(Long.MAX_VALUE).add(BigInteger.ONE);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(overflow, LocalDateTime.class));
    }
}
