package com.landawn.abacus.da.aws.dynamodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.BiFunction;

import org.junit.jupiter.api.Test;

import com.amazonaws.services.dynamodbv2.model.AttributeValue;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBEnumMapRegressionTest.RawEnumMapBean;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBExecutorBaseLineCoverageTest.SharpFoldAlias;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBInheritedContainerTest.Amounts;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBInheritedContainerTest.Labels;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBTypedMappingRegressionTest.Sdk;
import com.landawn.abacus.exception.ParsingException;

class DynamoDBDecoderContractTest {
    public static class Location {
        @Column(name = "name")
        public String code;
        @Column(name = "code")
        public String name;
        public SharpFoldAlias street;
    }

    public record Shipment(Location origin, Location destination) {
    }

    @Test
    void dottedNamesRespectTheChildsOwnColumnOverrides() {
        // Upper-casing a sharp s changes the length of the name. This tests the column-name
        // lookup even when ordinary case-insensitive property matching cannot see the alias.
        final Map<String, Object> row = Map.of("origin.name", "ATL", "origin.code", "Atlanta", "origin.street.STRASSE", "Main", "destination..name", "bad",
                "destination.", "bad");
        for (final Sdk sdk : Sdk.values()) {
            final Shipment result = sdk.read(row, Shipment.class);
            assertEquals("ATL", result.origin().code);
            assertEquals("Atlanta", result.origin().name);
            assertEquals("Main", result.origin().street.getCode());
            assertNull(result.origin().street.getStraße());
            assertNull(result.destination());
        }
    }

    public record Count(int total) {
    }

    @Test
    void classBasedDecoderUsesObjectForPropertiesAndTheRequestedTypeForScalars() {
        final BiFunction<String, Class<?>, Object> decoder = (value, target) -> {
            assertSame(Object.class, target);
            return value.substring(1);
        };
        final var item = Map.of("total", "#23");
        assertEquals(new Count(23), DynamoDBExecutorBase.readItem(item, Count.class, value -> value, decoder));
        final var mapper = DynamoDBExecutorBase.rowMapper(Count.class, value -> value, decoder);
        assertEquals(new Count(17), mapper.apply(Map.of("total", "#17")));
        assertEquals(23, DynamoDBExecutorBase.readItem(item, int.class, value -> value, (value, target) -> {
            assertSame(int.class, target);
            return Integer.valueOf(value.substring(1));
        }));
        assertNull(DynamoDBExecutorBase.attributeTarget(null));
    }

    @Test
    void boundRowMappersDistinguishMissingItemsFromEmptyItems() {
        final var amounts = DynamoDBExecutorBase.rowMapper(Amounts.class, (String value) -> value, (value, type) -> value);
        final var labels = DynamoDBExecutorBase.rowMapper(Labels.class, (String value) -> value, (value, type) -> value);
        assertNull(amounts.apply(null));
        assertNull(labels.apply(null));
        assertEquals(List.of(), amounts.apply(Map.of()));
        assertEquals(Map.of(), labels.apply(Map.of()));
    }

    @Test
    void aSingleMapAttributeCanPopulateAnEntireScalarBean() {
        final var value = new AttributeValue().withM(Map.of("total", new AttributeValue().withN("23")));
        assertEquals(new Count(23), DynamoDBExecutor.toValue(value, Count.class));
    }

    @Test
    void aPredecodedMapStillAppliesTheNestedBeansColumnAliases() {
        final var item = Map.of("origin", Map.of("name", "ATL", "code", "Atlanta"));
        final Shipment shipment = DynamoDBExecutorBase.readItem(item, Shipment.class, value -> value, (value, type) -> value);
        assertEquals("ATL", shipment.origin().code);
        assertEquals("Atlanta", shipment.origin().name);
        assertNull(shipment.destination());
    }

    public record Attributes(List<AttributeValue> values, Map<String, AttributeValue> named) {
    }

    @Test
    void malformedArrayTextStaysASingleAttributeButMalformedTaggedValuesAreRejected() {
        final var text = new AttributeValue("[not an array]");
        assertSame(text, DynamoDBExecutor.toEntity(Map.of("values", text), Attributes.class).values().getFirst());
        final var unknown = new AttributeValue("[{\"BAD\":\"text\"}]");
        final var badTag = assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(Map.of("values", unknown), Attributes.class));
        assertTrue(badTag.getMessage().contains("Unknown DynamoDB attribute kind"));
        final var wrongShape = assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutor.toEntity(Map.of("named", new AttributeValue("[]")), Attributes.class));
        assertTrue(wrongShape.getMessage().contains("Expected a JSON object"));
    }

    @Test
    void duplicateNativeMapNamesAreRejectedBeforeBeanConversion() {
        final var fields = new IdentityHashMap<String, AttributeValue>();
        fields.put(new String("name"), new AttributeValue("first"));
        fields.put(new String("name"), new AttributeValue("second"));
        // AttributeValue.withM copies into an ordinary map, which would discard one of the two names.
        final var attribute = spy(new AttributeValue());
        when(attribute.getM()).thenReturn(fields);
        final var error = assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(Map.of("origin", attribute), Shipment.class));
        assertTrue(error.getMessage().contains("Duplicate DynamoDB attribute name"));
    }

    @Test
    void aRejectedLookupInAPopulatedRowReportsTheAttributeAndPreservesExistingValues() {
        final Map<String, Object> row = new TreeMap<>();
        row.put("original", 42);
        final Map<String, AttributeValue> invalid = java.util.Collections.singletonMap(null, new AttributeValue("bad"));
        final var error = assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toMap(invalid, size -> row));
        assertInstanceOf(NullPointerException.class, error.getCause());
        assertTrue(error.getMessage().contains("Attribute (null"));
        assertEquals(Map.of("original", 42), row);
    }

    @Test
    void aNestedMapSnapshotRetainsDistinctIdentityKeysAndItsSize() {
        final var fields = new IdentityHashMap<String, Integer>();
        fields.put(new String("field"), 1);
        fields.put(new String("field"), 2);
        final var attribute = new AttributeValue("marker");
        final String json = DynamoDBExecutorBase.storedContainerText(List.of(attribute), AttributeValue.class::isInstance, (value, encode) -> {
            assertSame(attribute, value);
            final Map<?, ?> snapshot = assertInstanceOf(Map.class, encode.apply(fields));
            assertEquals(2, snapshot.size());
            assertEquals(List.of(1, 2), snapshot.values().stream().map(Integer.class::cast).sorted().toList());
            return snapshot.size();
        });
        assertEquals("[2]", json);
    }

    public record Parent(RawEnumMapBean child) {
    }

    @Test
    void directlyMappedNestedBeansAlsoRequireEnumMapKeyMetadata() {
        for (final Sdk sdk : Sdk.values()) {
            final var error = assertThrows(ParsingException.class, () -> sdk.read(Map.of("child", Map.of("values", Map.of("MONDAY", "a"))), Parent.class));
            assertTrue(error.getMessage().contains("EnumMap requires a declared enum key type"));
        }
    }
}
