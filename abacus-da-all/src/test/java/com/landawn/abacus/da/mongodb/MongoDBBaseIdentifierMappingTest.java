/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonDocumentReader;
import org.bson.BsonDocumentWriter;
import org.bson.BsonInt32;
import org.bson.BsonNull;
import org.bson.BsonObjectId;
import org.bson.BsonString;
import org.bson.Document;
import org.bson.codecs.Codec;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.EncoderContext;
import org.bson.types.Binary;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.AccessFieldByMethod;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.util.Holder;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Filters;

import lombok.Data;

/**
 * Unit tests for MongoDB {@code _id} and {@link MongoDBBase#registerIdProperty} mapping across
 * top-level entities, records, nested beans/containers, generic superclasses, overridden bridge
 * accessors, acronym IDs, scalar/native IDs, and {@code @Entity} Map subclasses.
 */
class MongoDBBaseIdentifierMappingTest {

    private static final ObjectId OID = new ObjectId(MongoDBBaseTestFixtures.SAMPLE_OID_HEX);
    private static final String HEX = OID.toHexString();

    // ---- registerIdProperty ----

    @Test
    @SuppressWarnings("deprecation")
    void registerIdPropertyValidatesArgumentsAndTypes() {
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.registerIdProperty(null, "id"));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.registerIdProperty(ObjectIdEntity.class, null));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.registerIdProperty(SimpleEntity.class, "nonExistentProperty"));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.registerIdProperty(IntIdEntity.class, "id"));

        MongoDBBase.registerIdProperty(SimpleEntity.class, "id");
        MongoDBBase.registerIdProperty(ObjectIdEntity.class, "id");
    }

    @Test
    @SuppressWarnings("deprecation")
    void registerIdPropertySupportsGenericSuperclassesAndOverriddenBridgeAccessors() {
        final ObjectId oid = new ObjectId();
        MongoDBBase.registerIdProperty(RegStringIdEntity.class, "id");
        MongoDBBase.registerIdProperty(RegObjectIdEntity.class, "id");

        final RegStringIdEntity entity = new RegStringIdEntity();
        entity.setId(oid.toHexString());
        final Object stringId = MongoDBBase.toEntity(new Document("_id", oid), RegStringIdEntity.class).getId();
        final RegObjectIdEntity objectIdBack = MongoDBBase.toEntity(new Document("_id", oid), RegObjectIdEntity.class);
        assertAll(() -> assertEquals(new Document("_id", oid), MongoDBBase.toDocument(entity)), () -> assertEquals(oid.toHexString(), stringId),
                () -> assertEquals(oid, objectIdBack.getId()),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.registerIdProperty(RegLongIdEntity.class, "id")));

        MongoDBBase.registerIdProperty(RegisteredObjectIdEntity.class, "id");
        final Object fromHex = MongoDBBase.toEntity(new Document("_id", oid.toHexString()), RegisteredObjectIdEntity.class).getId();
        final Object embedded = MongoDBBase.toEntity(new Document("child", new Document("_id", oid.toHexString())), RegisteredIdHolder.class)
                .getChild()
                .getId();
        assertAll(() -> assertEquals(oid, fromHex), () -> assertEquals(oid, embedded),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("_id", 5), RegisteredObjectIdEntity.class)));

        MongoDBBase.registerIdProperty(RegisteredBridgeStringIdEntity.class, "id");
        MongoDBBase.registerIdProperty(RegisteredBridgeObjectIdEntity.class, "id");
        final RegisteredBridgeStringIdEntity bridgeEntity = conventionEntity(new RegisteredBridgeStringIdEntity(), oid.toHexString());
        assertAll(() -> assertEquals(new Document("name", "n").append("_id", oid), MongoDBBase.toDocument(bridgeEntity)),
                () -> assertEquals(oid.toHexString(), MongoDBBase.toEntity(new Document("_id", oid), RegisteredBridgeStringIdEntity.class).getId()),
                () -> assertEquals(oid, MongoDBBase.toEntity(new Document("_id", oid), RegisteredBridgeObjectIdEntity.class).getId()));
    }

    // ---- Top-level _id mapping, preservation & write ordering ----

    @Test
    void toEntityPreservesSourceDocumentIdPresenceAndConvertsStringAndObjectId() {
        final Document withoutId = new Document("name", "test");
        final SimpleEntity noIdResult = MongoDBBase.toEntity(withoutId, SimpleEntity.class);
        assertNotNull(noIdResult);
        assertEquals("test", noIdResult.getName());
        assertFalse(withoutId.containsKey("_id"), "Document must not contain a spurious _id key after conversion");
        assertEquals(1, withoutId.size());

        final ObjectId oid = new ObjectId();
        final Document withOid = new Document("_id", oid).append("name", "test");
        final SimpleEntity stringIdEntity = MongoDBBase.toEntity(withOid, SimpleEntity.class);
        assertEquals("test", stringIdEntity.getName());
        assertEquals(oid.toHexString(), stringIdEntity.getId());
        assertTrue(withOid.containsKey("_id"));
        assertEquals(oid, withOid.get("_id"));

        final Document withNullOid = new Document("_id", null).append("name", "test");
        final SimpleEntity nullOidResult = MongoDBBase.toEntity(withNullOid, SimpleEntity.class);
        assertEquals("test", nullOidResult.getName());
        assertTrue(withNullOid.containsKey("_id"));
        assertNull(withNullOid.get("_id"));

        final ObjectIdEntity oidResult = MongoDBBase.toEntity(new Document("_id", oid).append("name", "alpha"), ObjectIdEntity.class);
        assertEquals(oid, oidResult.getId());
        assertEquals("alpha", oidResult.getName());

        final NoIdEntity noIdBean = MongoDBBase.toEntity(new Document("value", "x"), NoIdEntity.class);
        assertEquals("x", noIdBean.getValue());
    }

    @Test
    void topLevelMongoIdPrecedenceWriteOrderAndNullHandling() {
        final ObjectId generatedId = OID;
        for (final Object ownId : Arrays.asList(new ObjectId("507f1f77bcf86cd799439012"), null)) {
            final Document child = new Document("_id", generatedId).append("id", ownId);
            assertEquals(generatedId.toHexString(), MongoDBBase.toEntity(child, StringIdChild.class).getId());
            assertEquals(generatedId, MongoDBBase.toEntity(child, ObjectIdChild.class).getId());
            assertEquals(new Document("_id", generatedId).append("id", ownId), child);
        }
        for (final String field : List.of("itemId", "item_id")) {
            assertEquals(generatedId.toHexString(),
                    MongoDBBase.toEntity(new Document("_id", generatedId).append(field, "sku-1"), AliasedIdChild.class).getItemId());
        }

        for (final Document row : List.of(new Document("_id", generatedId).append("name", "Ada"), new Document("name", "Ada").append("_id", generatedId))) {
            final Document original = new Document(row);
            final TrackedEntity result = MongoDBBase.toEntity(row, TrackedEntity.class);
            assertEquals(List.of("name", "id"), result.writes);
            assertEquals(generatedId.toHexString(), result.getId());
            assertEquals("Ada", result.getName());
            assertEquals(original, row);
            assertEquals(List.copyOf(original.keySet()), List.copyOf(row.keySet()));
        }

        final Binary bytes = new Binary(new byte[] { 1, 2, 3 });
        final Document rowWithPayload = new Document("_id", "mongo").append("payload", bytes).append("id", "stored");
        final TrackedEntity tracked = MongoDBBase.toEntity(rowWithPayload, TrackedEntity.class);
        assertEquals(List.of("payload", "id", "id"), tracked.writes);
        assertEquals("mongo", tracked.getId());
        assertArrayEquals(bytes.getData(), tracked.getPayload());
        assertSame(bytes, rowWithPayload.get("payload"));
        assertEquals("stored", rowWithPayload.get("id"));
        assertEquals("mongo", rowWithPayload.get("_id"));

        final Document nullIdRow = new Document("_id", null).append("name", "Lin");
        final TrackedEntity preserved = MongoDBBase.toEntity(nullIdRow, TrackedEntity.class);
        assertEquals(List.of("name"), preserved.writes);
        assertEquals("default", preserved.getId());
        assertEquals(List.of("_id", "name"), List.copyOf(nullIdRow.keySet()));

        for (final Object id : List.of(5L, OID)) {
            final Document source = new Document("_id", id);
            assertNull(MongoDBBase.toEntity(source, NumericChild.class).getId());
            assertNull(MongoDBBase.toEntity(source, NumericRecord.class).id());
            assertSame(id, source.get("_id"));
        }
    }

    @Test
    void recordIdComponentFollowsAnnotationsColumnNamesAndTypes() {
        final Document row = new Document("_id", OID).append("name", "n");
        assertEquals(HEX, MongoDBBase.toEntity(row, IdRecord.class).id());
        assertEquals("abc", MongoDBBase.toEntity(new Document("_id", "abc").append("name", "n"), IdRecord.class).id());
        assertSame(OID, MongoDBBase.toEntity(row, ObjectIdRecord.class).key());
        assertEquals(new Document("_id", OID).append("name", "n"), row);

        final Document written = MongoDBBase.toDocument(new IdRecord("own", "n"));
        assertEquals("own", written.get("id"));
        written.put("_id", new ObjectId());
        assertEquals("own", MongoDBBase.toEntity(written, IdRecord.class).id());

        assertAll(() -> assertEquals(HEX, MongoDBBase.toEntity(new Document("_id", OID).append("name", "n"), KeyRecord.class).key()),
                () -> assertEquals("5", MongoDBBase.toEntity(new Document("_id", 5).append("name", "n"), IdRecord.class).id()),
                () -> assertEquals("5", MongoDBBase.toEntity(new Document("_id", 5).append("name", "n"), SimpleEntity.class).getId()),
                () -> assertEquals(HEX, MongoDBBase.toEntity(new Document("_id", OID).append("name", "n"), ColumnIdRecord.class).id()),
                () -> assertEquals("own", MongoDBBase.toEntity(new Document("_id", OID).append("doc_id", "own"), ColumnIdRecord.class).id()), () -> {
                    final LongIdRecord record = MongoDBBase.toEntity(new Document("_id", OID).append("name", "n"), LongIdRecord.class);
                    assertEquals(0L, record.id());
                    assertEquals("n", record.name());
                }, () -> assertNull(MongoDBBase.toEntity(new Document("_id", null).append("name", "n"), IdRecord.class).id()));
    }

    // ---- Nested beans, containers, records & builders ----

    @Test
    void nestedBeansContainersRecordsAndCodecsPreserveExplicitAndFallbackIds() {
        final Document child = new Document("_id", OID).append("name", "child");
        final Document source = new Document("child", child);
        final Parent single = MongoDBBase.toEntity(source, Parent.class);
        assertEquals(HEX, single.getChild().getKey());
        assertEquals("child", single.getChild().getName());
        assertSame(OID, child.get("_id"));
        assertSame(child, source.get("child"));

        final Document containersSource = new Document("children", List.of(child)).append("byName", Map.of("first", child)).append("array", List.of(child));
        final Parent containers = MongoDBBase.toEntity(containersSource, Parent.class);
        assertEquals(HEX, containers.getChildren().get(0).getKey());
        assertEquals(HEX, containers.getByName().get("first").getKey());
        assertEquals(HEX, containers.getArray()[0].getKey());
        assertSame(OID, child.get("_id"));

        final Document genericChild = new Document("_id", OID).append("value", 7);
        final GenericParent generic = MongoDBBase.toEntity(new Document("child", genericChild).append("children", List.of(genericChild)), GenericParent.class);
        assertEquals(HEX, generic.child().getKey());
        assertEquals(Long.valueOf(7), generic.child().getValue());
        assertEquals(HEX, generic.children().get(0).getKey());
        assertEquals(Long.valueOf(7), generic.children().get(0).getValue());
        assertSame(OID, genericChild.get("_id"));
        assertEquals(Integer.valueOf(7), genericChild.get("value"));

        final RecordParent recParent = MongoDBBase.toEntity(new Document("child", child).append("children", List.of(child)), RecordParent.class);
        assertEquals(HEX, recParent.child().key());
        assertEquals(HEX, recParent.children().get(0).key());

        final Child codecChild = new Child();
        codecChild.setKey(HEX);
        codecChild.setName("child");
        final Parent codecParent = new Parent();
        codecParent.setChild(codecChild);
        final Codec<Parent> codec = MongoDBBase.codecRegistry.get(Parent.class);
        final BsonDocument stored = new BsonDocument();
        codec.encode(new BsonDocumentWriter(stored), codecParent, EncoderContext.builder().build());
        assertEquals(OID, stored.getDocument("child").getObjectId("_id").getValue());
        final Parent decoded = codec.decode(new BsonDocumentReader(stored), DecoderContext.builder().build());
        assertEquals(HEX, decoded.getChild().getKey());
        assertEquals("child", decoded.getChild().getName());
    }

    @Test
    void nestedOwnIdsNullIdsMissingIdsNumericAndUuidIdsFollowPrecedenceRules() {
        final ObjectId ownOid = new ObjectId("507f1f77bcf86cd799439012");

        for (final String field : List.of("itemId", "item_id")) {
            for (final String ownId : Arrays.asList("sku-1", null)) {
                final Document child = new Document("_id", OID).append(field, ownId);
                final AliasedIdParent result = MongoDBBase.toEntity(withContainers(child), AliasedIdParent.class);
                assertEquals(ownId, result.child().getItemId(), field);
                assertEquals(ownId, result.children().get(0).getItemId(), field);
                assertEquals(new Document("_id", OID).append(field, ownId), child);
            }
        }

        final Document nullOwnId = new Document("_id", OID).append("id", null);
        final StringIdParent stringsNull = MongoDBBase.toEntity(withContainers(nullOwnId), StringIdParent.class);
        final ObjectIdParent objectsNull = MongoDBBase.toEntity(withContainers(nullOwnId), ObjectIdParent.class);
        assertNull(stringsNull.child().getId());
        assertNull(stringsNull.children().get(0).getId());
        assertNull(stringsNull.byName().get("first").getId());
        assertNull(stringsNull.array()[0].getId());
        assertNull(objectsNull.child().getId());
        assertNull(objectsNull.children().get(0).getId());
        assertNull(objectsNull.byName().get("first").getId());
        assertNull(objectsNull.array()[0].getId());

        final Document missingOwnId = new Document("_id", OID);
        final StringIdParent stringsMissing = MongoDBBase.toEntity(withContainers(missingOwnId), StringIdParent.class);
        final ObjectIdParent objectsMissing = MongoDBBase.toEntity(withContainers(missingOwnId), ObjectIdParent.class);
        final AliasedIdParent annotatedMissing = MongoDBBase.toEntity(withContainers(missingOwnId), AliasedIdParent.class);
        assertEquals(HEX, stringsMissing.child().getId());
        assertEquals(HEX, stringsMissing.children().get(0).getId());
        assertEquals(HEX, stringsMissing.byName().get("first").getId());
        assertEquals(HEX, stringsMissing.array()[0].getId());
        assertEquals(OID, objectsMissing.child().getId());
        assertEquals(OID, objectsMissing.children().get(0).getId());
        assertEquals(OID, objectsMissing.byName().get("first").getId());
        assertEquals(OID, objectsMissing.array()[0].getId());
        assertEquals(HEX, annotatedMissing.child().getItemId());
        assertEquals(HEX, annotatedMissing.children().get(0).getItemId());

        for (final Document child : List.of(new Document("_id", OID).append("id", "sku-1"), new Document("id", "sku-1").append("_id", OID))) {
            final Document original = new Document(child);
            final StringIdParent result = MongoDBBase.toEntity(withContainers(child), StringIdParent.class);
            assertEquals("sku-1", result.child().getId());
            assertEquals("sku-1", result.children().get(0).getId());
            assertEquals("sku-1", result.byName().get("first").getId());
            assertEquals("sku-1", result.array()[0].getId());
            assertEquals(original, child);
        }

        for (final Document child : List.of(new Document("_id", OID).append("id", ownOid), new Document("id", ownOid).append("_id", OID))) {
            final Document original = new Document(child);
            final ObjectIdParent result = MongoDBBase.toEntity(withContainers(child), ObjectIdParent.class);
            assertEquals(ownOid, result.child().getId());
            assertEquals(ownOid, result.children().get(0).getId());
            assertEquals(ownOid, result.byName().get("first").getId());
            assertEquals(ownOid, result.array()[0].getId());
            assertEquals(original, child);
        }

        final Document mixedRecordSource = new Document("child", new Document("_id", OID).append("key", "own-key").append("name", "child"))
                .append("objectIdChild", new Document("_id", ownOid).append("name", "object-id-child"));
        final MixedRecordParent mixedRec = MongoDBBase.toEntity(mixedRecordSource, MixedRecordParent.class);
        assertEquals("own-key", mixedRec.child().key());
        assertSame(ownOid, mixedRec.objectIdChild().key());
        assertSame(OID, ((Document) mixedRecordSource.get("child")).get("_id"));

        final Document numChild = new Document("_id", 5);
        final NumericParent numParent = MongoDBBase.toEntity(withContainers(numChild), NumericParent.class);
        assertEquals(Long.valueOf(5), numParent.child().getId());
        assertEquals(Long.valueOf(5), numParent.children().get(0).getId());
        assertEquals(Long.valueOf(5), numParent.byName().get("first").getId());
        assertEquals(Long.valueOf(5), numParent.array()[0].getId());

        final Document numRecChild = new Document("_id", 5).append("name", "child");
        final NumericRecordParent numRecParent = MongoDBBase.toEntity(new Document("child", numRecChild).append("children", List.of(numRecChild)),
                NumericRecordParent.class);
        assertEquals(new NumericRecord(5L, "child"), numRecParent.child());
        assertEquals(List.of(new NumericRecord(5L, "child")), numRecParent.children());

        final UUID uuid = UUID.fromString("b6b6b6b6-1111-2222-3333-444444444444");
        final Document uuidChild = new Document("_id", uuid);
        final UuidParent uuidParent = MongoDBBase.toEntity(new Document("child", uuidChild).append("children", List.of(uuidChild)), UuidParent.class);
        assertEquals(uuid, uuidParent.child().getId());
        assertEquals(uuid, uuidParent.children().get(0).getId());
    }

    @Test
    void abstractBuilderPropertiesPreserveBindingsAndReceiveEmbeddedIds() {
        final Document child = new Document("value", new Document("name", "Ada"));
        final Document number = new Document("value", 17);
        final Document source = new Document("child", child).append("number", number).append("nested", new Document("value", child));

        for (final Document row : List.of(source, new Document(source).append("_id", null),
                new Document("_id", "outer").append("child", child).append("number", number).append("nested", source.get("nested")))) {
            final BuilderParent parent = MongoDBBase.toEntity(row, BuilderParent.class);
            assertEquals("Ada", parent.child.getValue().getName());
            assertEquals(Long.valueOf(17), parent.number.getValue());
            assertEquals("Ada", parent.nested.getValue().getValue().getName());
            assertSame(child, row.get("child"));
        }

        final Document stored = new Document("_id", OID).append("value", 12);
        for (final Object raw : List.of(stored, List.of(stored))) {
            final BuilderParent parent = MongoDBBase.toEntity(new Document("numbers", raw), BuilderParent.class);
            assertEquals(1, parent.numbers.size());
            final BuilderBox<Long> box = parent.numbers.getFirst();
            assertEquals(Long.valueOf(12), box.getValue());
            assertEquals(HEX, box.getId());
        }
        assertEquals(HEX, MongoDBBase.convertBsonValue(stored, BuilderBox.class).getId());
        assertSame(OID, stored.get("_id"));
        assertEquals(12, stored.get("value"));
    }

    // ---- Generic embedded & superclass IDs ----

    @Test
    @SuppressWarnings("deprecation")
    void genericEmbeddedIdsUseDeclaredBindingsAndFallbackPrecedence() {
        for (final Object id : List.of(OID, HEX)) {
            final var child = new Document("_id", id).append("label", "child");
            final var row = new Document("string", child).append("bson", child)
                    .append("member", child)
                    .append("owner", child)
                    .append("products", List.of(child))
                    .append("members", Map.of("a", child))
                    .append("optional", child);
            final var result = MongoDBBase.toEntity(row, Catalog.class);
            assertEquals(new Product<>(HEX, "child"), result.string());
            assertEquals(new Product<>(OID, "child"), result.bson());
            assertEquals(HEX, result.member().getKey());
            assertEquals(OID, result.owner().getKey());
            assertEquals(List.of(result.string()), result.products());
            assertEquals(OID, result.members().get("a").getKey());
            assertEquals(Optional.of(result.bson()), result.optional());
            assertSame(id, child.get("_id"));
            assertEquals(2, child.size());
        }
        final String json = new Document("_id", HEX).toJson();
        final var fromJson = MongoDBBase.toEntity(new Document("member", json).append("bson", json), Catalog.class);
        assertEquals(HEX, fromJson.member().getKey());
        assertEquals(new Product<>(OID, null), fromJson.bson());

        for (final boolean first : List.of(false, true)) {
            for (final String name : List.of("sku", "code", "key", "id")) {
                for (final String value : new String[] { "preferred", null }) {
                    final var child = first ? new Document("_id", OID).append(name, value) : new Document(name, value).append("_id", OID);
                    if ("id".equals(name)) {
                        assertEquals(value, MongoDBBase.toEntity(new Document("text", child), References.class).text().id());
                    } else if ("key".equals(name)) {
                        assertEquals(value, MongoDBBase.toEntity(new Document("member", child), Catalog.class).member().getKey());
                    } else {
                        assertEquals(value, MongoDBBase.toEntity(new Document("string", child), Catalog.class).string().code());
                    }
                }
            }
        }

        final var refs = MongoDBBase.toEntity(new Document("text", new Document("_id", OID)).append("object", new Document("_id", HEX))
                .append("number", new Document("_id", 8))
                .append("any", new Document("_id", OID)), References.class);
        assertEquals(HEX, refs.text().id());
        assertEquals(OID, refs.object().id());
        assertEquals(8L, refs.number().id());
        assertNull(refs.any().code());
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("owner", new Document("_id", "invalid")), Catalog.class));

        MongoDBBase.registerIdProperty(RegisteredGeneric.class, "other");
        final var idRow = new Document("_id", OID);
        final var choices = MongoDBBase.toEntity(new Document("annotated", idRow).append("fallback", idRow).append("registered", idRow), IdChoices.class);
        assertNull(choices.annotated().getKey());
        assertEquals(HEX, choices.annotated().getId());
        assertNull(choices.fallback().getKey());
        assertEquals(HEX, choices.fallback().getId());
        assertEquals(HEX, choices.registered().getOther());
        assertNull(choices.registered().getKey());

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

    @Test
    @SuppressWarnings("deprecation")
    void genericSuperclassIdsOverriddenAccessorsAndLegacyDocuments() {
        final ObjectId oid = new ObjectId();
        final ObjectId ownOid = new ObjectId();
        final Document stored = new Document("_id", oid).append("name", "n");

        final Document stringDoc = MongoDBBase.toDocument(conventionEntity(new ConventionStringIdEntity(), oid.toHexString()));
        final Document objectIdDoc = MongoDBBase.toDocument(conventionEntity(new ConventionObjectIdEntity(), oid));
        final ConventionStringIdEntity roundTripped = MongoDBBase.toEntity(MongoDBBaseTestFixtures.roundTripDocument(stringDoc),
                ConventionStringIdEntity.class);
        assertAll(
                () -> assertEquals("own",
                        MongoDBBase.toEntity(new Document("_id", oid).append("id", "own").append("name", "n"), ConventionStringIdEntity.class).getId()),
                () -> assertEquals(new Document("name", "n").append("_id", oid), stringDoc),
                () -> assertEquals(new Document("name", "n").append("_id", oid), objectIdDoc),
                () -> assertEquals(oid.toHexString(), MongoDBBase.toEntity(stored, ConventionStringIdEntity.class).getId()),
                () -> assertEquals(oid, MongoDBBase.toEntity(stored, ConventionObjectIdEntity.class).getId()),
                () -> assertEquals(oid.toHexString(), roundTripped.getId()), () -> assertEquals("n", roundTripped.getName()));

        final AnnotatedStringKeyEntity annotated = new AnnotatedStringKeyEntity();
        annotated.setKey(oid.toHexString());
        annotated.setName("n");
        assertAll(() -> assertEquals(new Document("name", "n").append("_id", oid), MongoDBBase.toDocument(annotated)),
                () -> assertEquals(oid.toHexString(), MongoDBBase.toEntity(stored, AnnotatedStringKeyEntity.class).getKey()));

        assertAll(() -> {
            final ConventionStringIdEntity legacy = MongoDBBase.toEntity(new Document("_id", oid).append("id", "customer-42").append("name", "n"),
                    ConventionStringIdEntity.class);
            assertEquals("customer-42", legacy.getId());
            assertEquals("n", legacy.getName());
        }, () -> assertEquals(ownOid, MongoDBBase.toEntity(new Document("_id", oid).append("id", ownOid), ConventionObjectIdEntity.class).getId()),
                () -> assertEquals("customer-42",
                        MongoDBBase.toEntity(new Document("_id", oid).append("id", "customer-42"), BridgeStringIdEntity.class).getId()),
                () -> assertEquals(ownOid, MongoDBBase.toEntity(new Document("_id", oid).append("id", ownOid), BridgeObjectIdEntity.class).getId()),
                () -> assertEquals("k-1", MongoDBBase.toEntity(new Document("_id", oid).append("key", "k-1"), AnnotatedStringKeyEntity.class).getKey()),
                () -> assertEquals(oid.toHexString(),
                        MongoDBBase.toEntity(new Document("_id", oid).append("id", null), ConventionStringIdEntity.class).getId()),
                () -> assertEquals(oid.toHexString(), MongoDBBase.toEntity(new Document("_id", oid).append("id", "own"), PlainIdBean.class).getId()),
                () -> assertEquals("customer-42",
                        MongoDBBase
                                .toEntity(MongoDBBaseTestFixtures.roundTripDocument(new Document("_id", oid).append("id", "customer-42").append("name", "n")),
                                        ConventionStringIdEntity.class)
                                .getId()));

        final AnnotatedLongKeyEntity longAnnotated = new AnnotatedLongKeyEntity();
        longAnnotated.setKey(5L);
        assertAll(() -> assertEquals(new Document("id", 5L).append("name", "n"), MongoDBBase.toDocument(conventionEntity(new ConventionLongIdEntity(), 5L))),
                () -> assertEquals(new Document("key", 5L), MongoDBBase.toDocument(longAnnotated)),
                () -> assertNull(MongoDBBase.toEntity(stored, ConventionLongIdEntity.class).getId()),
                () -> assertEquals(7L, MongoDBBase.toEntity(new Document("_id", oid).append("id", 7L), ConventionLongIdEntity.class).getId()));

        final Document bridgeStringDoc = MongoDBBase.toDocument(conventionEntity(new BridgeStringIdEntity(), oid.toHexString()));
        final Document bridgeOidDoc = MongoDBBase.toDocument(conventionEntity(new BridgeObjectIdEntity(), oid));
        assertAll(() -> assertEquals(new Document("name", "n").append("_id", oid), bridgeStringDoc),
                () -> assertEquals(new Document("name", "n").append("_id", oid), bridgeOidDoc),
                () -> assertEquals(oid.toHexString(), MongoDBBase.toEntity(stored, BridgeStringIdEntity.class).getId()),
                () -> assertEquals(oid, MongoDBBase.toEntity(stored, BridgeObjectIdEntity.class).getId()),
                () -> assertEquals(oid.toHexString(),
                        MongoDBBase.toEntity(MongoDBBaseTestFixtures.roundTripDocument(bridgeStringDoc), BridgeStringIdEntity.class).getId()),
                () -> assertEquals(oid, MongoDBBase.toEntity(new Document("_id", oid.toHexString()), BridgeObjectIdEntity.class).getId()));

        final PlainObjectIdHolder plainObj = new PlainObjectIdHolder();
        plainObj.setId(5);
        plainObj.setName("n");
        assertAll(() -> assertEquals(new Document("id", 5).append("name", "n"), MongoDBBase.toDocument(plainObj)),
                () -> assertNull(MongoDBBase.toEntity(stored, PlainObjectIdHolder.class).getId()),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.registerIdProperty(PlainObjectIdHolder.class, "id")));
    }

    // ---- Identifier accessors, acronym IDs & BeanInfo rebuild ----

    @Test
    @SuppressWarnings("deprecation")
    void accessorFieldNamesAndAcronymIdsHandleWritesReadsAndLegacyRecovery() {
        for (final AccessorBase bean : new AccessorBase[] { new MethodNamedField(), new PrefixedMethodNamedField(), new PrefixedField() }) {
            bean.setId("caller-id");
            final Document result = MongoDBBase.toDocument(bean);
            assertEquals(new Document("_id", "caller-id"), result, bean.getClass().getName());
            assertEquals("caller-id", MongoDBBase.toEntity(result, bean.getClass()).getId());
        }

        final ObjectId id = new ObjectId();
        final Document fields = new Document("_id", id);
        assertEquals(id.toHexString(), MongoDBBase.toEntity(fields, AcronymOverLowerField.class).getID());
        assertEquals(id.toHexString(), MongoDBBase.toEntity(fields, PrefixedAcronym.class).getID());
        assertTrue(fields.containsKey("_id"));

        final AcronymIdBean bean = new AcronymIdBean();
        bean.setID("abc");
        bean.setName("n");
        final Document doc = MongoDBBase.toDocument(bean);
        final AcronymIdBean back = MongoDBBase.toEntity(doc, AcronymIdBean.class);
        assertAll(() -> assertEquals("abc", doc.get("_id")), () -> assertFalse(doc.containsKey("ID")), () -> assertFalse(doc.containsKey("id")),
                () -> assertEquals("abc", back.getID()), () -> assertEquals("n", back.getName()));

        final Document legacy = new Document("ID", "abc").append("_id", OID).append("name", "n");
        final Document reordered = new Document("_id", OID).append("ID", "abc");
        final BsonDocument legacyBson = new BsonDocument("ID", new BsonString("abc")).append("_id", new BsonObjectId(OID));
        assertAll(() -> assertEquals("abc", MongoDBBase.toEntity(legacy, AcronymIdBean.class).getID()),
                () -> assertEquals("n", MongoDBBase.toEntity(legacy, AcronymIdBean.class).getName()),
                () -> assertEquals("abc", MongoDBBase.toEntity(reordered, AcronymIdBean.class).getID()),
                () -> assertEquals("abc", MongoDBBase.readRow(legacy, AcronymIdBean.class).getID()),
                () -> assertEquals("abc",
                        new MongoDBBase.GeneralCodec<>(AcronymIdBean.class).decode(new BsonDocumentReader(legacyBson), DecoderContext.builder().build())
                                .getID()),
                () -> assertSame(legacy.get("_id"), OID));

        final ObjectId storedOid = new ObjectId("507f1f77bcf86cd799439011");
        MongoDBBase.registerIdProperty(UrlIdBean.class, "URLId");
        final UrlIdBean url = new UrlIdBean();
        url.setURLId("u1");
        assertAll(() -> assertEquals(storedOid, MongoDBBase.toEntity(new Document("ID", storedOid).append("_id", OID), AcronymObjectIdBean.class).getID()),
                () -> assertEquals(new Document("_id", "u1"), MongoDBBase.toDocument(url)),
                () -> assertEquals("u1", MongoDBBase.toEntity(new Document("URLId", "u1").append("_id", OID), UrlIdBean.class).getURLId()));

        assertAll(() -> assertEquals(HEX, MongoDBBase.toEntity(new Document("ID", null).append("_id", OID), AcronymIdBean.class).getID()),
                () -> assertEquals(HEX, MongoDBBase.toEntity(new Document("_id", OID), AcronymIdBean.class).getID()),
                () -> assertEquals(HEX, MongoDBBase.toEntity(new Document("_id", OID).append("id", "stored"), PlainIdBean.class).getId()),
                () -> assertEquals("abc",
                        MongoDBBase.toEntity(new Document("inner", new Document("ID", "abc").append("_id", OID)), AcronymOuter.class).getInner().getID()),
                () -> assertEquals("zzz", MongoDBBase.toEntity(new Document("_id", "zzz").append("ID", "abc"), AcronymIdBean.class).getID()),
                () -> assertEquals(HEX, MongoDBBase.toEntity(new Document("_id", OID).append("id", "low"), AcronymIdBean.class).getID()),
                () -> assertEquals(HEX, MongoDBBase.toEntity(new Document("_id", OID).append("iD", "low"), AcronymIdBean.class).getID()),
                () -> assertEquals("abc", MongoDBBase.toEntity(new Document("_id", OID).append("ID", "abc"), AcronymIdBean.class).getID()));

        final ObjectFieldId objectField = MongoDBBase.toEntity(new Document("_id", OID).append("ID", "other"), ObjectFieldId.class);
        final StringFieldId stringField = MongoDBBase.toEntity(new Document("_id", OID).append("ID", "legacy-id"), StringFieldId.class);
        assertAll(() -> assertEquals(HEX, objectField.getID()), () -> assertEquals("legacy-id", stringField.getID()));
    }

    @Test
    void idRulesHoldAfterBeanInfoIsRebuilt() {
        final Document recordDoc = new Document("_id", "fromId").append("id", "own").append("name", "n");
        final Document embeddingDoc = new Document("inner", new Document("_id", "fromId").append("id", "own").append("name", "n"));
        final Document legacyDoc = new Document("_id", OID).append("id", "stored");

        assertAll(() -> assertEquals("own", MongoDBBase.toEntity(recordDoc, IdRecord.class).id()),
                () -> assertEquals("own", MongoDBBase.toEntity(embeddingDoc, EmbeddingEntity.class).getInner().getId()),
                () -> assertEquals("stored", MongoDBBase.toEntity(legacyDoc, RebuildStringIdEntity.class).getId()));

        ParserUtil.refreshBeanPropInfo(IdRecord.class);
        ParserUtil.refreshBeanPropInfo(PlainIdBean.class);
        ParserUtil.refreshBeanPropInfo(RebuildStringIdEntity.class);

        assertAll(() -> assertEquals("own", MongoDBBase.toEntity(recordDoc, IdRecord.class).id()),
                () -> assertEquals("fromId", MongoDBBase.toEntity(new Document("_id", "fromId").append("name", "n"), IdRecord.class).id()),
                () -> assertEquals("own", MongoDBBase.toEntity(embeddingDoc, EmbeddingEntity.class).getInner().getId()),
                () -> assertEquals("stored", MongoDBBase.toEntity(legacyDoc, RebuildStringIdEntity.class).getId()),
                () -> assertEquals(HEX, MongoDBBase.toEntity(new Document("_id", OID), RebuildStringIdEntity.class).getId()));
    }

    // ---- Scalar, binary, wrapped & cyclic identifiers ----

    @Test
    void scalarIdentifiersHandleAliasesBareNumbersStructuredCyclicAndNativeValues() {
        final String json = "{\"_id\":\"" + HEX + "\"}";
        final ScalarRow row = MongoDBBase.toEntity(new Document("item", "{\"_id\":42}").append("reference", json).append("hidden", json), ScalarRow.class);
        assertAll(() -> assertEquals(new ScalarItem("42", null), row.item()), () -> assertEquals(new ScalarReference(OID, null), row.reference()),
                () -> assertNull(row.hidden().key()));

        for (final String digits : List.of("9007199254740993.125", "1.00", "1e3", "0012")) {
            for (final String field : List.of("_id", "key", "external_key")) {
                final String fieldJson = "{\"" + field + "\":" + digits + "}";
                final ScalarRow numRow = MongoDBBase.toEntity(new Document("named", fieldJson).append("mutable", fieldJson), ScalarRow.class);
                assertEquals(digits, numRow.named().key(), fieldJson);
                assertEquals(digits, numRow.mutable().getKey(), fieldJson);
            }
        }
        assertEquals(9007199254740993L,
                MongoDBBase.toEntity(new Document("number", "{\"external_key\":9007199254740993.125}"), ScalarRow.class).number().key());

        final ScalarBatch batch = MongoDBBase
                .toEntity(new Document("renamed", "{\"_id\":1.00}").append("row", "{\"mutable.external_key\":9007199254740993.125}"), ScalarBatch.class);
        assertEquals("1.00", batch.renamed().key());
        assertEquals("9007199254740993.125", batch.row().mutable().getKey());

        final String structJson = "{\"_id\":{\"part\":7}}";
        final Document nativeRow = new Document("_id", new Document("part", 7));
        for (final Object value : List.of(structJson, nativeRow)) {
            for (final String field : List.of("named", "mutable", "reference", "item")) {
                assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document(field, value), ScalarRow.class), field);
            }
            assertEquals(Map.of("part", 7L), MongoDBBase.toEntity(new Document("details", value), ScalarRow.class).details().data());
        }

        final ScalarRow overridden = MongoDBBase
                .toEntity(new Document("named", "{\"_id\":[1],\"external_key\":\"own\"}").append("mutable", "{\"external_key\":null,\"_id\":{\"part\":7}}")
                        .append("item", "{\"_id\":{\"part\":7},\"_id\":42}"), ScalarRow.class);
        assertEquals("own", overridden.named().key());
        assertNull(overridden.mutable().getKey());
        assertEquals("42", overridden.item().id());

        final Document cyclic = new Document();
        cyclic.put("back", cyclic);
        final List<Object> cyclicList = new ArrayList<>();
        cyclicList.add(List.of(cyclicList));
        for (final Object value : List.of(cyclic, cyclicList, Optional.of(cyclic))) {
            final Document doc = new Document("_id", value);
            assertAll(() -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(doc, ScalarMutable.class)),
                    () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(doc, ScalarItem.class)),
                    () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(doc, ScalarReference.class)));
            assertSame(value, doc.get("_id"));
            doc.put("external_key", "own");
            assertEquals("own", MongoDBBase.toEntity(new Document("named", doc), ScalarRow.class).named().key());
        }
    }

    @Test
    void scalarIdentifiersConvertNativeScalarsBinariesAndWrappers() {
        assertEquals("1.00", MongoDBBase.toEntity(new Document("_id", new BigDecimal("1.00")), ScalarMutable.class).getKey());
        assertEquals("42", MongoDBBase.toEntity(new Document("_id", 42), ScalarItem.class).id());
        assertEquals(HEX, MongoDBBase.toEntity(new Document("_id", OID), ScalarMutable.class).getKey());
        assertSame(OID, MongoDBBase.toEntity(new Document("_id", OID), ScalarReference.class).id());
        assertEquals(OID, MongoDBBase.toEntity(MongoDBBase.toDocument(Map.of("_id", OID.toByteArray())), ScalarReference.class).id());
        assertNull(MongoDBBase.toEntity(new Document("_id", null), ScalarMutable.class).getKey());

        final BsonString hex = new BsonString(HEX);
        final Document source = new Document("_id", hex);
        assertEquals(HEX, MongoDBBase.toEntity(source, ScalarMutable.class).getKey());
        assertEquals(OID, MongoDBBase.toEntity(source, ScalarReference.class).id());
        assertSame(hex, source.get("_id"));
        assertEquals("17", MongoDBBase.toEntity(new Document("_id", Optional.of(new BsonInt32(17))), ScalarItem.class).id());
        assertNull(MongoDBBase.toEntity(new Document("_id", BsonNull.VALUE), ScalarMutable.class).getKey());
        assertNull(MongoDBBase.toEntity(new Document("_id", BsonNull.VALUE), ScalarReference.class).id());
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("_id", new BsonArray()), ScalarItem.class));

        final Document bytesRow = new Document("_id", OID.toByteArray()).append("reference", new Document("_id", OID.toByteArray()));
        assertEquals(OID, MongoDBBase.toEntity(bytesRow, OidBean.class).getId());
        assertEquals(OID, MongoDBBase.toEntity(bytesRow, OidBean.class).getReference().id());
        assertEquals(OID, MongoDBBase.toEntity(bytesRow, ScalarReference.class).id());
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("_id", new byte[3]), OidBean.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("_id", ByteBuffer.wrap(OID.toByteArray())), OidBean.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("_id", ByteBuffer.wrap(OID.toByteArray())), ScalarMutable.class));

        final Binary first = new Binary(new byte[] { 0, 31 });
        final Binary second = new Binary(new byte[] { 1, 0 });
        assertEquals(first.toString(), second.toString());
        final String text = MongoDBBase.toEntity(new Document("text", first), Label.class).getText();
        assertEquals(text, MongoDBBase.toEntity(new Document("_id", first), ScalarMutable.class).getKey());
        assertEquals(text, MongoDBBase.toEntity(new Document("_id", first), ScalarItem.class).id());
        assertNotEquals(text, MongoDBBase.toEntity(new Document("_id", second), ScalarMutable.class).getKey());

        final var nested = Optional.of(Holder.of(OID));
        final var wrappedRow = new Document("_id", nested);
        assertEquals(HEX, MongoDBBase.toEntity(wrappedRow, ScalarMutable.class).getKey());
        assertEquals(HEX, MongoDBBase.toEntity(wrappedRow, ScalarItem.class).id());
        assertSame(OID, MongoDBBase.toEntity(wrappedRow, ScalarReference.class).id());
        assertSame(nested, wrappedRow.get("_id"));

        final var absent = new Document("_id", Optional.empty());
        assertNull(MongoDBBase.toEntity(absent, ScalarMutable.class).getKey());
        assertNull(MongoDBBase.toEntity(absent, ScalarItem.class).id());
        final Holder<Object> cycle = Holder.of(null);
        cycle.setValue(cycle);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("_id", cycle), ScalarMutable.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("_id", OID.toByteArray()), ScalarItem.class));
        assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.toEntity(new Document("_id", new BsonArray(List.of(new BsonInt32(1)))), ScalarMutable.class));
        assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.toEntity(new Document("_id", new BsonDocument("k", new BsonInt32(1))), ScalarMutable.class));
    }

    @Test
    @SuppressWarnings("deprecation")
    void idSetterDiscoveryHandlesSetterOnlyUnderscoreLegacyFieldsAndSuperclassShadowing() throws Exception {
        // Setter-only id property (no getter): hits buildObjectIdSetter fallback & legacyWrittenKey(getter == null)
        final var buildSetter = MongoDBBase.class.getDeclaredMethod("buildObjectIdSetter", Class.class, String.class, java.lang.reflect.Method.class);
        buildSetter.setAccessible(true);
        assertNotNull(buildSetter.invoke(null, SetterOnlyIdEntity.class, "id", SetterOnlyIdEntity.class.getMethod("setId", String.class)));
        assertNotNull(buildSetter.invoke(null, SetterOnlyIdEntity.class, "missing", SetterOnlyIdEntity.class.getMethod("setId", String.class)));

        // Legacy field name resolution: _urlId (_ + normalized), _uRLId (_ + uncapitalized), get_id/set_id (prefixable == false)
        final UnderscoreNormalizedIdEntity normId = new UnderscoreNormalizedIdEntity();
        normId.setURLId(HEX);
        assertEquals(OID, MongoDBBase.toDocument(normId).get("_id"));
        assertEquals(HEX, MongoDBBase.toEntity(new Document("_id", OID), UnderscoreNormalizedIdEntity.class).getURLId());

        final UnderscoreUncapIdEntity uncapId = new UnderscoreUncapIdEntity();
        uncapId.setURLId(HEX);
        assertEquals(OID, MongoDBBase.toDocument(uncapId).get("_id"));
        assertEquals(HEX, MongoDBBase.toEntity(new Document("_id", OID), UnderscoreUncapIdEntity.class).getURLId());

        final LeadingUnderscoreAccessorIdEntity underId = new LeadingUnderscoreAccessorIdEntity();
        underId.set_id(HEX);
        assertEquals(OID, MongoDBBase.toDocument(underId).get("_id"));
        assertEquals(HEX, MongoDBBase.toEntity(new Document("_id", OID), LeadingUnderscoreAccessorIdEntity.class).get_id());

        // Superclass field walk: NoSuchFieldException on subclass & static field shadowing superclass instance field
        final SubInheritedAcronymIdEntity subInherited = new SubInheritedAcronymIdEntity();
        subInherited.setID(HEX);
        assertEquals(OID, MongoDBBase.toDocument(subInherited).get("_id"));
        assertEquals(HEX, MongoDBBase.toEntity(new Document("_id", OID), SubInheritedAcronymIdEntity.class).getID());

        final SubStaticShadowAcronymIdEntity subStatic = new SubStaticShadowAcronymIdEntity();
        subStatic.setID(HEX);
        assertEquals(OID, MongoDBBase.toDocument(subStatic).get("_id"));
        assertEquals(HEX, MongoDBBase.toEntity(new Document("_id", OID), SubStaticShadowAcronymIdEntity.class).getID());

        MongoDBBase.registerIdProperty(NoFieldAcronymIdEntity.class, "ID");
        final NoFieldAcronymIdEntity noField = new NoFieldAcronymIdEntity();
        noField.setID(HEX);
        assertEquals(OID, MongoDBBase.toDocument(noField).get("_id"));
        assertEquals(HEX, MongoDBBase.toEntity(new Document("_id", OID), NoFieldAcronymIdEntity.class).getID());

        // Non-ObjectId _id, null keys in document, CharSequence & BsonObjectId _id targets, @Column("other")
        assertEquals(OID, MongoDBBase.toEntity(new Document("_id", HEX), ObjectIdEntity.class).getId());
        final CharSeqIdEntity csEntity = MongoDBBase.toEntity(new Document("_id", OID), CharSeqIdEntity.class);
        assertEquals(HEX, csEntity.get_id());
        final BsonOidIdEntity boidEntity = MongoDBBase.toEntity(new Document("_id", OID), BsonOidIdEntity.class);
        assertEquals(new BsonObjectId(OID), boidEntity.get_id());

        final OtherColumnIdEntity otherCol = MongoDBBase.toEntity(new Document("_id", OID).append("other_col", "val"), OtherColumnIdEntity.class);
        assertEquals("val", otherCol.getCode());

        // @Column("_id") when doc also contains the Java property name (L3007), numeric _id rejecting ObjectId (L3019),
        // non-ObjectId _id in legacyStoredId (L3062), and LeadingUnderscoreNoFieldIdEntity (L8565, L8569)
        final ExplicitColumnIdEntity explicitCol = MongoDBBase.toEntity(new Document("_id", OID).append("key", "explicit"), ExplicitColumnIdEntity.class);
        assertEquals("explicit", explicitCol.getKey());
        final IntUnderscoreIdEntity intId = MongoDBBase.toEntity(new Document("_id", OID), IntUnderscoreIdEntity.class);
        assertNull(intId.get_id());
        assertEquals("str-id", MongoDBBase.toEntity(new Document("_id", "str-id").append("ID", "ignored-legacy"), SubInheritedAcronymIdEntity.class).getID());

        MongoDBBase.registerIdProperty(LeadingUnderscoreNoFieldIdEntity.class, "_id");
        assertEquals(HEX, MongoDBBase.toEntity(new Document("_id", OID), LeadingUnderscoreNoFieldIdEntity.class).get_id());

        // @JsonXmlField(ignore = true) id bean hits buildObjectIdSetter L8482-8483 and L8488-8490
        MongoDBBase.registerIdProperty(IgnoredIdBean.class, "id");
        final java.lang.reflect.Method ignoredSetId = IgnoredIdBean.class.getMethod("setId", String.class);
        assertNotNull(buildSetter.invoke(null, IgnoredIdBean.class, "aliasForIgnored", ignoredSetId));

        final Document withNullKey = new Document();
        withNullKey.put(null, "ignored");
        withNullKey.put("_id", OID);
        withNullKey.put("ID", "legacy-val");
        assertEquals("legacy-val", MongoDBBase.toEntity(withNullKey, SubInheritedAcronymIdEntity.class).getID());

        final Map<String, Object> embeddedWithNullKey = new HashMap<>();
        embeddedWithNullKey.put(null, "ignored");
        embeddedWithNullKey.put("_id", OID);
        embeddedWithNullKey.put("name", "child");
        final SimpleChildHolder holder = MongoDBBase.toEntity(new Document("child", embeddedWithNullKey), SimpleChildHolder.class);
        assertEquals(HEX, holder.getChild().getId());

        // Direct legacyIdLookupName / legacyWrittenKey edge cases (non-prefixed, short prefix, is/has getters)
        final var legacyLookup = MongoDBBase.class.getDeclaredMethod("legacyIdLookupName", java.lang.reflect.Method.class);
        legacyLookup.setAccessible(true);
        assertEquals("plain", legacyLookup.invoke(null, LegacyMethodSamples.class.getMethod("plain", String.class)));
        assertEquals("set", legacyLookup.invoke(null, LegacyMethodSamples.class.getMethod("set", String.class)));
        assertEquals("flag", legacyLookup.invoke(null, LegacyMethodSamples.class.getMethod("isFlag")));
        assertEquals("tag", legacyLookup.invoke(null, LegacyMethodSamples.class.getMethod("hasTag")));

        final var legacyWritten = MongoDBBase.class.getDeclaredMethod("legacyWrittenKey", Class.class, String.class, java.lang.reflect.Method.class);
        legacyWritten.setAccessible(true);
        assertEquals("flag", legacyWritten.invoke(null, LegacyMethodSamples.class, "flag", LegacyMethodSamples.class.getMethod("isFlag")));
        assertEquals("tag", legacyWritten.invoke(null, LegacyMethodSamples.class, "tag", LegacyMethodSamples.class.getMethod("hasTag")));
        assertEquals("plain", legacyWritten.invoke(null, LegacyMethodSamples.class, "plain", LegacyMethodSamples.class.getMethod("plain")));
        assertEquals("tag", legacyWritten.invoke(null, LegacyMethodSamples.class, "unrelated", LegacyMethodSamples.class.getMethod("hasTag")));
        assertEquals("flag", legacyWritten.invoke(null, LegacyMethodSamples.class, "_flag", LegacyMethodSamples.class.getMethod("isFlag")));
        assertEquals("flag", legacyWritten.invoke(null, LegacyMethodSamples.class, "_other", LegacyMethodSamples.class.getMethod("isFlag")));
        assertEquals("id", legacyWritten.invoke(null, InterfaceIdSample.class, "id", InterfaceIdSample.class.getMethod("getId")));

        // buildObjectIdSetter fallback branches when propName is absent from BeanInfo or getters
        final java.lang.reflect.Method setIdMethod = SimpleEntity.class.getMethod("setId", String.class);
        assertNotNull(buildSetter.invoke(null, SimpleEntity.class, "nonExistentAlias", setIdMethod));
        assertNotNull(buildSetter.invoke(null, GetterSetterMismatchEntity.class, "id", GetterSetterMismatchEntity.class.getMethod("setId", String.class)));
    }

    // ---- @Entity Map subclass with ID accessor ----

    @Test
    void entityMapWithIdAccessorWritesIdEntryAsUnderscoreId() {
        final EntityMapWithId entity = new EntityMapWithId();
        entity.setId(HEX);
        entity.put("name", "n");

        final Document document = MongoDBBase.toDocument(entity);
        final Map<String, Object> bson = MongoDBBase.toBSONObject(entity);
        final Map<String, Object> dbObject = MongoDBBase.toDBObject(entity);
        final EntityMapWithId read = MongoDBBase.readRow(new Document("_id", OID).append("name", "n"), EntityMapWithId.class);

        assertAll(() -> assertEquals(OID, document.get("_id")), () -> assertFalse(document.containsKey("id")), () -> assertEquals("n", document.get("name")),
                () -> assertEquals(OID, bson.get("_id")), () -> assertFalse(bson.containsKey("id")), () -> assertEquals(OID, dbObject.get("_id")),
                () -> assertEquals(Map.of("_id", OID, "name", "n"), new HashMap<>(read)), () -> assertEquals(HEX, entity.get("id")));
    }

    @Test
    void entityMapWithIdAccessorLiveInsertKeepsIdentity() {
        try (MongoClient client = MongoLiveTestSupport.documentsClient()) {
            final MongoCollection<Document> coll = client.getDatabase("test")
                    .getCollection("MongoDBBaseIdentifierMappingTest_" + new ObjectId().toHexString())
                    .withCodecRegistry(MongoDBBase.codecRegistry);
            try {
                final EntityMapWithId entity = new EntityMapWithId();
                entity.setId(HEX);
                entity.put("name", "n");
                coll.insertOne(MongoDBBase.toDocument(entity));

                final Document stored = coll.find(Filters.eq("_id", OID)).first();
                assertAll(() -> assertEquals(Map.of("_id", OID, "name", "n"), new HashMap<>(stored)),
                        () -> assertEquals(Map.of("_id", OID, "name", "n"), new HashMap<>(MongoDBBase.readRow(stored, EntityMapWithId.class))));
            } finally {
                coll.drop();
            }
        }
    }

    // ---- Helpers & Fixtures ----

    private static Document withContainers(final Document child) {
        return new Document("child", child).append("children", List.of(child)).append("byName", Map.of("first", child)).append("array", List.of(child));
    }

    private static <E extends ConventionIdBase<K>, K> E conventionEntity(final E entity, final K id) {
        entity.setId(id);
        entity.setName("n");
        return entity;
    }

    public static class SimpleEntity {
        private String id;
        private String name;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class ObjectIdEntity {
        private ObjectId id;
        private String name;

        public ObjectId getId() {
            return id;
        }

        public void setId(final ObjectId id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class IntIdEntity {
        private int id;

        public int getId() {
            return id;
        }

        public void setId(final int id) {
            this.id = id;
        }
    }

    public static class NoIdEntity {
        private String value;

        public String getValue() {
            return value;
        }

        public void setValue(final String value) {
            this.value = value;
        }
    }

    public static class GenericIdBase<K> {
        private K id;

        public K getId() {
            return id;
        }

        public void setId(final K id) {
            this.id = id;
        }
    }

    public static class RegStringIdEntity extends GenericIdBase<String> {
    }

    public static class RegObjectIdEntity extends GenericIdBase<ObjectId> {
    }

    public static class RegLongIdEntity extends GenericIdBase<Long> {
    }

    public static class RegisteredObjectIdEntity extends GenericIdBase<ObjectId> {
    }

    public static class RebuildStringIdEntity extends GenericIdBase<String> {
    }

    public static class RegisteredIdHolder {
        private RegisteredObjectIdEntity child;

        public RegisteredObjectIdEntity getChild() {
            return child;
        }

        public void setChild(final RegisteredObjectIdEntity child) {
            this.child = child;
        }
    }

    public static class ConventionIdBase<K> {
        private K id;
        private String name;

        public K getId() {
            return id;
        }

        public void setId(final K id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class ConventionStringIdEntity extends ConventionIdBase<String> {
    }

    public static class ConventionObjectIdEntity extends ConventionIdBase<ObjectId> {
    }

    public static class ConventionLongIdEntity extends ConventionIdBase<Long> {
    }

    public static class AnnotatedKeyBase<K> {
        @Id
        private K key;
        private String name;

        public K getKey() {
            return key;
        }

        public void setKey(final K key) {
            this.key = key;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class AnnotatedStringKeyEntity extends AnnotatedKeyBase<String> {
    }

    public static class AnnotatedLongKeyEntity extends AnnotatedKeyBase<Long> {
    }

    public static class BridgeStringIdEntity extends ConventionIdBase<String> {
        private String ownId;

        @Override
        public String getId() {
            return ownId;
        }

        @Override
        public void setId(final String id) {
            ownId = id;
        }
    }

    public static class BridgeObjectIdEntity extends ConventionIdBase<ObjectId> {
        private ObjectId ownId;

        @Override
        public ObjectId getId() {
            return ownId;
        }

        @Override
        public void setId(final ObjectId id) {
            ownId = id;
        }
    }

    public static class RegisteredBridgeStringIdEntity extends BridgeStringIdEntity {
    }

    public static class RegisteredBridgeObjectIdEntity extends BridgeObjectIdEntity {
    }

    public static class PlainObjectIdHolder {
        private Object id;
        private String name;

        public Object getId() {
            return id;
        }

        public void setId(final Object id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class PlainIdBean {
        private String id;
        private String name;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class EmbeddingEntity {
        private PlainIdBean inner;

        public PlainIdBean getInner() {
            return inner;
        }

        public void setInner(final PlainIdBean inner) {
            this.inner = inner;
        }
    }

    public record IdRecord(String id, String name) {
    }

    public record KeyRecord(@Id String key, String name) {
    }

    public record ColumnIdRecord(@Column("doc_id") String id, String name) {
    }

    public record LongIdRecord(long id, String name) {
    }

    @AccessFieldByMethod
    public static class TrackedEntity {
        private final List<String> writes = new ArrayList<>();
        private String id = "default";
        private String name;
        private byte[] payload;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            writes.add("id");
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            writes.add("name");
            this.name = name;
        }

        public byte[] getPayload() {
            return payload;
        }

        public void setPayload(final byte[] payload) {
            writes.add("payload");
            this.payload = payload;
        }
    }

    public static class BuilderParent {
        public BuilderBox<Child> child;
        public BuilderBox<Long> number;
        public BuilderBox<BuilderBox<Child>> nested;
        public List<BuilderBox<Long>> numbers;
    }

    @Entity
    public abstract static class BuilderBox<T> {
        private final String id;
        private final T value;

        protected BuilderBox(final String id, final T value) {
            this.id = id;
            this.value = value;
        }

        public String getId() {
            return id;
        }

        public T getValue() {
            return value;
        }

        public static <T> Builder<T> builder() {
            return new Builder<>();
        }

        public static class Builder<T> {
            private String id;
            private T value;

            public Builder<T> id(final String id) {
                this.id = id;
                return this;
            }

            public Builder<T> value(final T value) {
                this.value = value;
                return this;
            }

            public BuilderBox<T> build() {
                return new BuilderBox<>(id, value) {
                };
            }
        }
    }

    public static class StringIdChild {
        private String id;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }
    }

    public static class ObjectIdChild {
        private ObjectId id;

        public ObjectId getId() {
            return id;
        }

        public void setId(final ObjectId id) {
            this.id = id;
        }
    }

    public static class AliasedIdChild {
        @Id
        private String itemId;

        public String getItemId() {
            return itemId;
        }

        public void setItemId(final String itemId) {
            this.itemId = itemId;
        }
    }

    public record StringIdParent(StringIdChild child, List<StringIdChild> children, Map<String, StringIdChild> byName, StringIdChild[] array) {
    }

    public record ObjectIdParent(ObjectIdChild child, List<ObjectIdChild> children, Map<String, ObjectIdChild> byName, ObjectIdChild[] array) {
    }

    public record AliasedIdParent(AliasedIdChild child, List<AliasedIdChild> children) {
    }

    public static class NumericChild {
        private Long id;

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }
    }

    public static class UuidChild {
        private UUID id;

        public UUID getId() {
            return id;
        }

        public void setId(final UUID id) {
            this.id = id;
        }
    }

    public record NumericParent(NumericChild child, List<NumericChild> children, Map<String, NumericChild> byName, NumericChild[] array) {
    }

    public record UuidParent(UuidChild child, List<UuidChild> children) {
    }

    public record NumericRecord(Long id, String name) {
    }

    public record NumericRecordParent(NumericRecord child, List<NumericRecord> children) {
    }

    public static class Child {
        @Id
        private String key;
        private String name;

        public String getKey() {
            return key;
        }

        public void setKey(final String key) {
            this.key = key;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class Parent {
        private Child child;
        private List<Child> children;
        private Map<String, Child> byName;
        private Child[] array;

        public Child getChild() {
            return child;
        }

        public void setChild(final Child child) {
            this.child = child;
        }

        public List<Child> getChildren() {
            return children;
        }

        public void setChildren(final List<Child> children) {
            this.children = children;
        }

        public Map<String, Child> getByName() {
            return byName;
        }

        public void setByName(final Map<String, Child> byName) {
            this.byName = byName;
        }

        public Child[] getArray() {
            return array;
        }

        public void setArray(final Child[] array) {
            this.array = array;
        }
    }

    public static class GenericChild<V> {
        @Id
        private String key;
        private V value;

        public String getKey() {
            return key;
        }

        public void setKey(final String key) {
            this.key = key;
        }

        public V getValue() {
            return value;
        }

        public void setValue(final V value) {
            this.value = value;
        }
    }

    public record KeyIdRecord(@Id String key, String name) {
    }

    public record RecordParent(KeyIdRecord child, List<KeyIdRecord> children) {
    }

    public record GenericParent(GenericChild<Long> child, List<GenericChild<Long>> children) {
    }

    public record ObjectIdRecord(@Id ObjectId key, String name) {
    }

    public record MixedRecordParent(KeyIdRecord child, ObjectIdRecord objectIdChild) {
    }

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

    public record References(Implicit<String> text, Implicit<ObjectId> object, Implicit<Long> number, Product<Object> any) {
    }

    @Data
    public static class Multiple<T> {
        @Id
        private T key;
        private String id;
    }

    @Data
    public static class RegisteredGeneric<T> {
        @Id
        private T key;
        private String other;
    }

    public record IdChoices(Multiple<String> annotated, Multiple<Long> fallback, RegisteredGeneric<String> registered) {
    }

    public abstract static class AccessorBase {
        public abstract String getId();

        public abstract void setId(String id);
    }

    public static final class MethodNamedField extends AccessorBase {
        private String setId;

        @Override
        public String getId() {
            return setId;
        }

        @Override
        public void setId(final String id) {
            setId = id;
        }
    }

    public static final class PrefixedMethodNamedField extends AccessorBase {
        private String _setId;

        @Override
        public String getId() {
            return _setId;
        }

        @Override
        public void setId(final String id) {
            _setId = id;
        }
    }

    public static final class PrefixedField extends AccessorBase {
        private String _id;

        @Override
        public String getId() {
            return _id;
        }

        @Override
        public void setId(final String id) {
            _id = id;
        }
    }

    public static final class AcronymOverLowerField {
        private String id;

        public String getID() {
            return id;
        }

        public void setID(final String value) {
            id = value;
        }
    }

    public static final class PrefixedAcronym {
        private String _id;

        public String getID() {
            return _id;
        }

        public void setID(final String value) {
            _id = value;
        }
    }

    public static class AcronymIdBean {
        private String ID;
        private String name;

        public String getID() {
            return ID;
        }

        public void setID(final String ID) {
            this.ID = ID;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class AcronymObjectIdBean {
        private ObjectId ID;

        public ObjectId getID() {
            return ID;
        }

        public void setID(final ObjectId ID) {
            this.ID = ID;
        }
    }

    public static class UrlIdBean {
        private String URLId;

        public String getURLId() {
            return URLId;
        }

        public void setURLId(final String v) {
            URLId = v;
        }
    }

    public static class AcronymOuter {
        private AcronymIdBean inner;

        public AcronymIdBean getInner() {
            return inner;
        }

        public void setInner(final AcronymIdBean v) {
            inner = v;
        }
    }

    public static class ObjectFieldId {
        private Object ID;

        public String getID() {
            return (String) ID;
        }

        public void setID(final String id) {
            this.ID = id;
        }
    }

    public static class StringFieldId {
        private String ID;

        public String getID() {
            return ID;
        }

        public void setID(final String id) {
            this.ID = id;
        }
    }

    @Entity
    public static class EntityMapWithId extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;

        public String getId() {
            return (String) get("id");
        }

        public void setId(final String id) {
            put("id", id);
        }
    }

    public record Named<T>(@Id @Column(name = "external_key") T key) {
    }

    public record ScalarItem(String id, @Column(name = "_id") List<Long> values) {
    }

    public record ScalarReference(ObjectId id, @Column(name = "_id") @JsonXmlField(direction = JsonXmlField.Direction.SERIALIZE_ONLY) String label) {
    }

    public record Hidden(@Id @Column(name = "external_key") @JsonXmlField(direction = JsonXmlField.Direction.SERIALIZE_ONLY) String key) {
    }

    public record Renamed(@Id @Column(name = "_id") String key) {
    }

    public record Details(@Column(name = "_id") Map<String, Long> data) {
    }

    public static class ScalarMutable {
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

    public record ScalarRow(ScalarItem item, ScalarReference reference, Hidden hidden, Named<String> named, Named<Long> number, ScalarMutable mutable,
            Details details) {
    }

    public record ScalarBatch(Renamed renamed, ScalarRow row) {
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
        private ScalarReference reference;

        public ObjectId getId() {
            return id;
        }

        public void setId(final ObjectId id) {
            this.id = id;
        }

        public ScalarReference getReference() {
            return reference;
        }

        public void setReference(final ScalarReference reference) {
            this.reference = reference;
        }
    }

    public static class SetterOnlyIdEntity {
        private String id;
        private String name;

        public void setId(final String id) {
            this.id = id;
        }

        public String readId() {
            return id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class UnderscoreNormalizedIdEntity {
        @Id
        private String _urlId;

        public String getURLId() {
            return _urlId;
        }

        public void setURLId(final String urlId) {
            this._urlId = urlId;
        }
    }

    public static class UnderscoreUncapIdEntity {
        @Id
        private String _uRLId;

        public String getURLId() {
            return _uRLId;
        }

        public void setURLId(final String urlId) {
            this._uRLId = urlId;
        }
    }

    public static class LeadingUnderscoreAccessorIdEntity {
        @Id
        private String _id;

        public String get_id() {
            return _id;
        }

        public void set_id(final String id) {
            this._id = id;
        }
    }

    public static class SuperAcronymIdEntity {
        @Id
        protected String ID;

        public String getID() {
            return ID;
        }

        public void setID(final String id) {
            this.ID = id;
        }
    }

    public static class SubInheritedAcronymIdEntity extends SuperAcronymIdEntity {
    }

    public static class SubStaticShadowAcronymIdEntity extends SuperAcronymIdEntity {
        public static String ID = "static-shadow";
    }

    public static class NoFieldAcronymIdEntity {
        private String backing;

        public String getID() {
            return backing;
        }

        public void setID(final String id) {
            this.backing = id;
        }
    }

    public static class CharSeqIdEntity {
        private CharSequence _id;

        public CharSequence get_id() {
            return _id;
        }

        public void set_id(final CharSequence id) {
            this._id = id;
        }
    }

    public static class BsonOidIdEntity {
        private BsonObjectId _id;

        public BsonObjectId get_id() {
            return _id;
        }

        public void set_id(final BsonObjectId id) {
            this._id = id;
        }
    }

    public static class OtherColumnIdEntity {
        @Column("other_col")
        private String code;

        public String getCode() {
            return code;
        }

        public void setCode(final String code) {
            this.code = code;
        }
    }

    public static class LegacyMethodSamples {
        public void plain(final String v) {
        }

        public String plain() {
            return "";
        }

        public void set(final String v) {
        }

        public boolean isFlag() {
            return false;
        }

        public boolean hasTag() {
            return false;
        }
    }

    public static class GetterSetterMismatchEntity {
        private String value;

        public String getId() {
            return value;
        }

        public void setId(final String v) {
            this.value = v;
        }
    }

    public static class SimpleChildHolder {
        private SimpleEntity child;

        public SimpleEntity getChild() {
            return child;
        }

        public void setChild(final SimpleEntity child) {
            this.child = child;
        }
    }

    public static class ExplicitColumnIdEntity {
        @Column("_id")
        private String key;

        public String getKey() {
            return key;
        }

        public void setKey(final String key) {
            this.key = key;
        }
    }

    public static class IntUnderscoreIdEntity {
        private Integer _id;

        public Integer get_id() {
            return _id;
        }

        public void set_id(final Integer id) {
            this._id = id;
        }
    }

    public static class LeadingUnderscoreNoFieldIdEntity {
        private String backing;

        public String get_id() {
            return backing;
        }

        public void set_id(final String id) {
            this.backing = id;
        }
    }

    public static class IgnoredIdBean {
        @JsonXmlField(ignore = true)
        private String id;
        private String name;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public interface InterfaceIdSample {
        String getId();
    }
}
