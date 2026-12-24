package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.bson.BsonDocument;
import org.bson.BsonDocumentReader;
import org.bson.BsonDocumentWriter;
import org.bson.Document;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.EncoderContext;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;

import lombok.Data;

class MongoGenericIdTest {
    private static final ObjectId ID = new ObjectId("507f1f77bcf86cd799439011");
    private static final String HEX = ID.toHexString();

    public record Product<T>(@Id @Column(name = "sku") T code, String label) {
    }

    public record Implicit<T>(T id) {
    }

    @Data
    public static class Member<T> {
        @Id
        private T key;
    }

    public record Catalog(Product<String> string, Product<ObjectId> bson, Member<String> member, Member<ObjectId> owner, List<Product<String>> products,
            Map<String, Member<ObjectId>> members, Optional<Product<ObjectId>> optional) {
    }

    @Test
    void embeddedIdsUseTheDeclaredBindingAcrossBeansContainersAndStoredJson() {
        for (final Object id : List.of(ID, HEX)) {
            final var child = new Document("_id", id).append("label", "child");
            final var row = new Document("string", child).append("bson", child)
                    .append("member", child)
                    .append("owner", child)
                    .append("products", List.of(child))
                    .append("members", Map.of("a", child))
                    .append("optional", child);
            final var result = MongoDBBase.toEntity(row, Catalog.class);
            assertEquals(new Product<>(HEX, "child"), result.string());
            assertEquals(new Product<>(ID, "child"), result.bson());
            assertEquals(HEX, result.member().getKey());
            assertEquals(ID, result.owner().getKey());
            assertEquals(List.of(result.string()), result.products());
            assertEquals(ID, result.members().get("a").getKey());
            assertEquals(Optional.of(result.bson()), result.optional());
            assertSame(id, child.get("_id"));
            assertEquals(2, child.size());
        }
        final String json = new Document("_id", HEX).toJson();
        final var result = MongoDBBase.toEntity(new Document("member", json).append("bson", json), Catalog.class);
        assertEquals(HEX, result.member().getKey());
        assertEquals(new Product<>(ID, null), result.bson());
    }

    public record References(Implicit<String> text, Implicit<ObjectId> object, Implicit<Long> number, Product<Object> any) {
    }

    @Test
    void explicitIdentifiersAndAliasesWinInEitherOrderEvenWhenNull() {
        for (final boolean first : List.of(false, true)) {
            for (final String name : List.of("sku", "code", "key", "id")) {
                for (final String value : new String[] { "preferred", null }) {
                    final var child = first ? new Document("_id", ID).append(name, value) : new Document(name, value).append("_id", ID);
                    if ("id".equals(name)) {
                        final var text = MongoDBBase.toEntity(new Document("text", child), References.class).text();
                        assertEquals(value, text.id());
                    } else if ("key".equals(name)) {
                        final var member = MongoDBBase.toEntity(new Document("member", child), Catalog.class).member();
                        assertEquals(value, member.getKey());
                    } else {
                        final var product = MongoDBBase.toEntity(new Document("string", child), Catalog.class).string();
                        assertEquals(value, product.code());
                    }
                }
            }
        }
    }

    @Test
    void numericAndUnknownBindingsKeepOrdinaryPropertyMapping() {
        final var row = new Document("text", new Document("_id", ID)).append("object", new Document("_id", HEX))
                .append("number", new Document("_id", 8))
                .append("any", new Document("_id", ID));
        final var result = MongoDBBase.toEntity(row, References.class);
        assertEquals(HEX, result.text().id());
        assertEquals(ID, result.object().id());
        assertEquals(8L, result.number().id());
        assertNull(result.any().code());
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("owner", new Document("_id", "invalid")), Catalog.class));
    }

    @Data
    public static class Multiple<T> {
        @Id
        private T key;
        private String id;
    }

    @Data
    public static class Registered<T> {
        @Id
        private T key;
        private String other;
    }

    public record IdChoices(Multiple<String> annotated, Multiple<Long> fallback, Registered<String> registered) {
    }

    @Test
    @SuppressWarnings("deprecation")
    void genericBindingIsAFallbackAfterWriterAndRegisteredSetters() {
        MongoDBBase.registerIdProperty(Registered.class, "other");
        final var row = new Document("_id", ID);
        final var data = MongoDBBase.toEntity(new Document("annotated", row).append("fallback", row).append("registered", row), IdChoices.class);
        assertNull(data.annotated().getKey());
        assertEquals(HEX, data.annotated().getId());
        assertNull(data.fallback().getKey());
        assertEquals(HEX, data.fallback().getId());
        assertEquals(HEX, data.registered().getOther());
        assertNull(data.registered().getKey());
    }

    @Test
    void codecKeepsTheConventionalWriterIdentifierSeparateFromTheErasedKey() {
        final var codec = new MongoDBBase.GeneralCodec<>(IdChoices.class);
        for (final String key : new String[] { "separate", null }) {
            for (final String id : new String[] { "identity", null }) {
                final var child = new Multiple<String>();
                child.setKey(key);
                child.setId(id);
                final var input = new IdChoices(child, null, null);
                final var bson = new BsonDocument();
                codec.encode(new BsonDocumentWriter(bson), input, EncoderContext.builder().build());
                final var document = bson.getDocument("annotated");
                assertEquals(id != null, document.containsKey("_id"));
                assertEquals(key != null, document.containsKey("key"));
                assertEquals(input, codec.decode(new BsonDocumentReader(bson), DecoderContext.builder().build()));
            }
        }
    }
}
