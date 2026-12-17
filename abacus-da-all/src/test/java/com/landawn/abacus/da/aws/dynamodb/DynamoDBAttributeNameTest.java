package com.landawn.abacus.da.aws.dynamodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.amazonaws.services.dynamodbv2.AmazonDynamoDBClient;
import com.amazonaws.services.dynamodbv2.model.AttributeAction;
import com.amazonaws.services.dynamodbv2.model.AttributeValue;
import com.amazonaws.services.dynamodbv2.model.AttributeValueUpdate;
import com.landawn.abacus.annotation.AccessFieldByMethod;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.annotation.ReadOnly;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBTypedMappingRegressionTest.Sdk;
import com.landawn.abacus.da.aws.dynamodb.v2.AsyncDynamoDBExecutor;
import com.landawn.abacus.util.NamingPolicy;

import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemResponse;

class DynamoDBAttributeNameTest {
    @Test
    void storedColumnNamesTakePrecedenceOverDirectAndCaseFoldedPropertyMatches() {
        assertRoundTrip(new Mirrored("key", "label"), NamingPolicy.CAMEL_CASE);
        assertRoundTrip(new CaseColumns("first", "second"), NamingPolicy.CAMEL_CASE);
        assertRoundTrip(new Alias("key", "name", "label"), NamingPolicy.SCREAMING_SNAKE_CASE);
        assertRoundTrip(new Renamed("key", "label"), NamingPolicy.SNAKE_CASE);
    }

    private static void assertRoundTrip(final Object entity, final NamingPolicy policy) {
        final var legacy = DynamoDBExecutor.toItem(entity, policy);
        final var modern = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(entity, policy);
        assertEquals(entity, DynamoDBExecutor.toEntity(legacy, entity.getClass()));
        assertEquals(entity, com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(modern, entity.getClass()));
    }

    @Test
    void nativeMapAttributesUseColumnNamesWhileJsonElementsUsePropertyNames() {
        final Map<String, String> names = Map.of("id", "key", "label", "text");
        for (final Sdk sdk : Sdk.values()) {
            final Nested result = sdk.read(Map.of("direct", names, "elements", List.of(names)), Nested.class);
            assertEquals(new Mirrored("text", "key"), result.direct());
            assertEquals(List.of(new Mirrored("key", "text")), result.elements());
        }
    }

    @Test
    void nestedNativeBeansResolveCaseSensitiveColumnsBeforeFoldedMatches() {
        final Map<String, String> names = Map.of("UPC", "first", "upc", "second");
        final CaseColumns pair = new CaseColumns("first", "second");
        final CaseGroups expected = new CaseGroups(pair, List.of(pair), Optional.of(pair), Map.of("a", pair));
        for (final Sdk sdk : Sdk.values()) {
            assertEquals(expected,
                    sdk.read(Map.of("direct", names, "entries", List.of(names), "wrapped", names, "indexed", Map.of("a", names)), CaseGroups.class));
        }
    }

    public record Shadowed(@Id String id, @Column(name = "id") String label) {
    }

    @Test
    void aNullPropertyCannotHideAnAmbiguousAttributeFromTheItemWriter() {
        for (final Object entity : List.of(new Shadowed("key", null), new Alias("key", "name", null), new Alias("key", null, "label"))) {
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toItem(entity, NamingPolicy.SNAKE_CASE));
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toUpdateItem(entity, NamingPolicy.SNAKE_CASE));
            assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(entity, NamingPolicy.SNAKE_CASE));
            assertThrows(IllegalArgumentException.class,
                    () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toUpdateItem(entity, NamingPolicy.SNAKE_CASE));
        }
        assertRoundTrip(new Alias("key", "name", null), NamingPolicy.CAMEL_CASE);
    }

    @Test
    void aReadOnlyColumnMustNotBeDecodedAsTheSameNamedWritableProperty() {
        for (final Sdk sdk : Sdk.values()) {
            final ReadOnlyAlias result = sdk.read(Map.of("id", "not a number", "key", "7"), ReadOnlyAlias.class);
            assertEquals(7L, result.getId());
            assertEquals("computed", result.getLabel());
        }
    }

    @Test
    void distinctNamesMustNotOverwriteTheSameAttributeOnPutOrUpdate() {
        final NamingPolicy policy = NamingPolicy.SNAKE_CASE;
        for (final Object entity : List.of(Map.of("userName", "first", "user_name", "second"), new Object[] { "userName", "first", "user_name", "second" },
                new Alias("id", "first", "second"))) {
            assertTrue(assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toItem(entity, policy)).getMessage().contains("user_name"));
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toUpdateItem(entity, policy));
            assertTrue(assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(entity, policy))
                    .getMessage()
                    .contains("user_name"));
            assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toUpdateItem(entity, policy));
        }
    }

    @Test
    void literalDuplicatesInPropertyPairsRetainTheLastValueAndOriginalOrder() {
        final Object[] entity = { "userName", "first", "age", 10, "userName", "second" };
        final var legacy = DynamoDBExecutor.toItem(entity, NamingPolicy.SNAKE_CASE);
        final var modern = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(entity, NamingPolicy.SNAKE_CASE);
        assertEquals(List.of("user_name", "age"), List.copyOf(legacy.keySet()));
        assertEquals(List.of("user_name", "age"), List.copyOf(modern.keySet()));
        assertEquals("second", legacy.get("user_name").getS());
        assertEquals("second", modern.get("user_name").s());
    }

    @Test
    void mappersRejectAmbiguousNonKeyColumnsBeforeAnyItemIsWritten() {
        final AmazonDynamoDBClient legacy = mock(AmazonDynamoDBClient.class);
        final DynamoDbClient sync = mock(DynamoDbClient.class);
        final DynamoDbAsyncClient async = mock(DynamoDbAsyncClient.class);

        try (DynamoDBExecutor first = new DynamoDBExecutor(legacy);
             com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor second = new com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor(sync);
             AsyncDynamoDBExecutor third = second.async(async)) {
            assertThrows(IllegalArgumentException.class, () -> first.mapper(Alias.class, "users", NamingPolicy.SNAKE_CASE));
            assertThrows(IllegalArgumentException.class, () -> second.mapper(Alias.class, "users", NamingPolicy.SNAKE_CASE));
            assertThrows(IllegalArgumentException.class, () -> third.mapper(Alias.class, "users", NamingPolicy.SNAKE_CASE));
            first.mapper(Alias.class, "users", NamingPolicy.CAMEL_CASE);
            second.mapper(Alias.class, "users", NamingPolicy.CAMEL_CASE);
            third.mapper(Alias.class, "users", NamingPolicy.CAMEL_CASE);
        }

        verify(legacy).shutdown();
        verify(sync).close();
        verify(async).close();
    }

    @Test
    void aRenamedIdOnAnImplementationReusesTheValidatedKeyInEveryUpdate() {
        final AmazonDynamoDBClient legacy = mock(AmazonDynamoDBClient.class);
        final DynamoDbClient sync = mock(DynamoDbClient.class);
        final DynamoDbAsyncClient async = mock(DynamoDbAsyncClient.class);
        when(async.updateItem(any(UpdateItemRequest.class))).thenReturn(CompletableFuture.completedFuture(UpdateItemResponse.builder().build()));
        try (DynamoDBExecutor first = new DynamoDBExecutor(legacy);
             var second = new com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor(sync);
             AsyncDynamoDBExecutor third = second.async(async)) {
            first.mapper(Key.class, "users", NamingPolicy.CAMEL_CASE).updateItem(new AliasedKey());
            second.mapper(Key.class, "users", NamingPolicy.CAMEL_CASE).updateItem(new AliasedKey());
            third.mapper(Key.class, "users", NamingPolicy.CAMEL_CASE).updateItem(new AliasedKey()).join();
        }

        final AttributeValue key = new AttributeValue("first");
        verify(legacy).updateItem("users", Map.of("id", key), Map.of("external_id", new AttributeValueUpdate(key, AttributeAction.PUT)));
        final ArgumentCaptor<UpdateItemRequest> updates = ArgumentCaptor.forClass(UpdateItemRequest.class);
        verify(sync).updateItem(updates.capture());
        verify(async).updateItem(updates.capture());
        for (final UpdateItemRequest request : updates.getAllValues()) {
            assertEquals(List.of("id"), List.copyOf(request.key().keySet()));
            assertEquals("first", request.key().get("id").s());
            assertEquals(List.of("external_id"), List.copyOf(request.attributeUpdates().keySet()));
            assertEquals("PUT", request.attributeUpdates().get("external_id").actionAsString());
            assertEquals(request.key().get("id"), request.attributeUpdates().get("external_id").value());
        }
    }

    @Id("id")
    public interface Key {
        String getId();

        void setId(String id);
    }

    @AccessFieldByMethod
    public static class AliasedKey implements Key {
        @Column(name = "external_id")
        private String id = "first";

        @Override
        public String getId() {
            final String result = id;
            id = "second";
            return result;
        }

        @Override
        public void setId(final String id) {
            this.id = id;
        }
    }

    public record Alias(@Id String id, String userName, @Column(name = "user_name") String alias) {
    }

    public record Mirrored(@Id @Column(name = "label") String id, @ReadOnly @Column(name = "id") String label) {
    }

    public record CaseColumns(@Column(name = "UPC") String first, @Column(name = "upc") String second) {
    }

    public record CaseGroups(CaseColumns direct, List<CaseColumns> entries, Optional<CaseColumns> wrapped, Map<String, CaseColumns> indexed) {
    }

    public record Renamed(@Id String userId, @Column(name = "other") String user_id) {
    }

    public record Nested(Mirrored direct, List<Mirrored> elements) {
    }

    @Entity
    @AccessFieldByMethod
    public static class ReadOnlyAlias {
        @Column(name = "key")
        @JsonXmlField(direction = JsonXmlField.Direction.SERIALIZE_ONLY)
        private long id;

        @Column(name = "id")
        private String label = "computed";

        public long getId() {
            return id;
        }

        public void setId(final long id) {
            this.id = id;
        }

        public String getLabel() {
            return label;
        }
    }
}
