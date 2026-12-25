package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.bson.BsonArray;
import org.bson.BsonInt32;
import org.bson.BsonNull;
import org.bson.BsonString;
import org.bson.Document;
import org.bson.types.Binary;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.util.Holder;

class MongoScalarIdentifierTest {
    private static final ObjectId ID = new ObjectId("507f1f77bcf86cd799439011");

    public record Named<T>(@Id @Column(name = "external_key") T key) {
    }

    public record Item(String id, @Column(name = "_id") List<Long> values) {
    }

    public record Reference(ObjectId id, @Column(name = "_id") @JsonXmlField(direction = JsonXmlField.Direction.SERIALIZE_ONLY) String label) {
    }

    public record Hidden(@Id @Column(name = "external_key") @JsonXmlField(direction = JsonXmlField.Direction.SERIALIZE_ONLY) String key) {
    }

    public record Renamed(@Id @Column(name = "_id") String key) {
    }

    public record Details(@Column(name = "_id") Map<String, Long> data) {
    }

    public static class Mutable {
        @Id
        @Column(name = "external_key")
        private String key;

        public String getKey() {
            return key;
        }

        public void setKey(final String key) {
            this.key = key;
        }
    }

    public record Row(Item item, Reference reference, Hidden hidden, Named<String> named, Named<Long> number, Mutable mutable, Details details) {
    }

    public record Batch(Renamed renamed, Row row) {
    }

    @Test
    void theIdentifierDeterminesHowAStoredIdIsReadEvenWithACompetingAlias() {
        final String json = "{\"_id\":\"" + ID.toHexString() + "\"}";
        final Row row = MongoDBBase.toEntity(new Document("item", "{\"_id\":42}").append("reference", json).append("hidden", json), Row.class);

        assertAll(() -> assertEquals(new Item("42", null), row.item()), () -> assertEquals(new Reference(ID, null), row.reference()),
                () -> assertNull(row.hidden().key()));
    }

    @Test
    void bareNumericIdentifiersRetainTheirTextInTheFallbackAndTheDeclaredField() {
        for (final String digits : List.of("9007199254740993.125", "1.00", "1e3", "0012")) {
            for (final String field : List.of("_id", "key", "external_key")) {
                final String json = "{\"" + field + "\":" + digits + "}";
                final Row row = MongoDBBase.toEntity(new Document("named", json).append("mutable", json), Row.class);

                assertEquals(digits, row.named().key(), json);
                assertEquals(digits, row.mutable().getKey(), json);
            }
        }
        // A non-String generic binding still uses ordinary column and numeric conversion.
        final Row row = MongoDBBase.toEntity(new Document("number", "{\"external_key\":9007199254740993.125}"), Row.class);
        assertEquals(9007199254740993L, row.number().key());
    }

    @Test
    void anIdentifierCanUseTheReservedColumnNameOrADottedAlias() {
        final Batch batch = MongoDBBase.toEntity(new Document("renamed", "{\"_id\":1.00}").append("row", "{\"mutable.external_key\":9007199254740993.125}"),
                Batch.class);
        assertEquals("1.00", batch.renamed().key());
        assertEquals("9007199254740993.125", batch.row().mutable().getKey());
    }

    @Test
    void structuredIdsAreRejectedOnlyWhenSelectedForScalarAssignment() {
        final String json = "{\"_id\":{\"part\":7}}";
        final Document nativeRow = new Document("_id", new Document("part", 7));

        for (final Object value : List.of(json, nativeRow)) {
            for (final String field : List.of("named", "mutable", "reference", "item")) {
                assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document(field, value), Row.class), field);
            }
            assertEquals(Map.of("part", 7L), MongoDBBase.toEntity(new Document("details", value), Row.class).details().data());
        }

        final Row row = MongoDBBase
                .toEntity(new Document("named", "{\"_id\":[1],\"external_key\":\"own\"}").append("mutable", "{\"external_key\":null,\"_id\":{\"part\":7}}")
                        .append("item", "{\"_id\":{\"part\":7},\"_id\":42}"), Row.class);
        assertEquals("own", row.named().key());
        assertNull(row.mutable().getKey());
        assertEquals("42", row.item().id());
    }

    @Test
    void cyclicIdsAreNeverFormattedForAssignmentOrDiagnostics() {
        final Document cyclic = new Document();
        cyclic.put("back", cyclic);
        final List<Object> list = new ArrayList<>();
        list.add(List.of(list));

        for (final Object value : List.of(cyclic, list, Optional.of(cyclic))) {
            final Document doc = new Document("_id", value);
            assertAll(() -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(doc, Mutable.class)),
                    () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(doc, Item.class)),
                    () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(doc, Reference.class)));
            assertSame(value, doc.get("_id"));
            doc.put("external_key", "own");
            assertEquals("own", MongoDBBase.toEntity(new Document("named", doc), Row.class).named().key());
        }
    }

    @Test
    void nativeScalarsKeepTheirConversions() {
        assertEquals("1.00", MongoDBBase.toEntity(new Document("_id", new BigDecimal("1.00")), Mutable.class).getKey());
        assertEquals("42", MongoDBBase.toEntity(new Document("_id", 42), Item.class).id());
        assertEquals(ID.toHexString(), MongoDBBase.toEntity(new Document("_id", ID), Mutable.class).getKey());
        assertSame(ID, MongoDBBase.toEntity(new Document("_id", ID), Reference.class).id());
        assertEquals(ID, MongoDBBase.toEntity(MongoDBBase.toDocument(Map.of("_id", ID.toByteArray())), Reference.class).id());
        assertNull(MongoDBBase.toEntity(new Document("_id", null), Mutable.class).getKey());
    }

    @Test
    void nativeIdentifiersUseTheStoredValueAcrossMutableAndImmutableTargets() {
        final BsonString hex = new BsonString(ID.toHexString());
        final Document source = new Document("_id", hex);
        assertEquals(ID.toHexString(), MongoDBBase.toEntity(source, Mutable.class).getKey());
        assertEquals(ID, MongoDBBase.toEntity(source, Reference.class).id());
        assertSame(hex, source.get("_id"));
        assertEquals("17", MongoDBBase.toEntity(new Document("_id", Optional.of(new BsonInt32(17))), Item.class).id());
        assertNull(MongoDBBase.toEntity(new Document("_id", BsonNull.VALUE), Mutable.class).getKey());
        assertNull(MongoDBBase.toEntity(new Document("_id", BsonNull.VALUE), Reference.class).id());
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("_id", new BsonArray()), Item.class));
    }

    public static class Label {
        private String text;

        public String getText() {
            return text;
        }

        public void setText(final String text) {
            this.text = text;
        }
    }

    public static class OidBean {
        private ObjectId id;
        private Reference reference;

        public ObjectId getId() {
            return id;
        }

        public void setId(final ObjectId id) {
            this.id = id;
        }

        public Reference getReference() {
            return reference;
        }

        public void setReference(final Reference reference) {
            this.reference = reference;
        }
    }

    @Test
    void aTwelveByteArrayIsReadAsTheObjectIdTheWriterStoresForIt() {
        final Document row = new Document("_id", ID.toByteArray()).append("reference", new Document("_id", ID.toByteArray()));

        assertEquals(ID, MongoDBBase.toEntity(row, OidBean.class).getId());
        assertEquals(ID, MongoDBBase.toEntity(row, OidBean.class).getReference().id());
        assertEquals(ID, MongoDBBase.toEntity(row, Reference.class).id());
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("_id", new byte[3]), OidBean.class));
        // The setter's conversion reads a buffer as null, which would lose the identifier.
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("_id", ByteBuffer.wrap(ID.toByteArray())), OidBean.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("_id", ByteBuffer.wrap(ID.toByteArray())), Mutable.class));
    }

    @Test
    void aBinaryIdIsReadWithTheTextOfAStringPropertyAndNotItsHashCode() {
        // Arrays.hashCode is equal for these two contents, and so is Binary.toString().
        final Binary first = new Binary(new byte[] { 0, 31 });
        final Binary second = new Binary(new byte[] { 1, 0 });
        assertEquals(first.toString(), second.toString());

        final String text = MongoDBBase.toEntity(new Document("text", first), Label.class).getText();
        assertEquals(text, MongoDBBase.toEntity(new Document("_id", first), Mutable.class).getKey());
        assertEquals(text, MongoDBBase.toEntity(new Document("_id", first), Item.class).id());
        assertNotEquals(text, MongoDBBase.toEntity(new Document("_id", second), Mutable.class).getKey());
    }

    @Test
    void idAssignmentUsesTheScalarInsideAWrapper() {
        final var nested = Optional.of(Holder.of(ID));
        final var row = new Document("_id", nested);
        assertEquals(ID.toHexString(), MongoDBBase.toEntity(row, Mutable.class).getKey());
        assertEquals(ID.toHexString(), MongoDBBase.toEntity(row, Item.class).id());
        assertSame(ID, MongoDBBase.toEntity(row, Reference.class).id());
        assertSame(nested, row.get("_id"));

        final var absent = new Document("_id", Optional.empty());
        assertNull(MongoDBBase.toEntity(absent, Mutable.class).getKey());
        assertNull(MongoDBBase.toEntity(absent, Item.class).id());
        final Holder<Object> cycle = Holder.of(null);
        cycle.setValue(cycle);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("_id", cycle), Mutable.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("_id", ID.toByteArray()), Item.class));
    }
}
