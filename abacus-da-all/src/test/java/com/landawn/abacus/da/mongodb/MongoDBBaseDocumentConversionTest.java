/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

import java.lang.reflect.GenericArrayType;
import java.lang.reflect.Method;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TimeZone;

import org.bson.BasicBSONObject;
import org.bson.BsonDocument;
import org.bson.BsonDocumentWriter;
import org.bson.BsonString;
import org.bson.BsonType;
import org.bson.Document;
import org.bson.codecs.DocumentCodec;
import org.bson.codecs.EncoderContext;
import org.bson.codecs.configuration.CodecConfigurationException;
import org.bson.codecs.pojo.annotations.BsonId;
import org.bson.codecs.pojo.annotations.BsonIgnore;
import org.bson.codecs.pojo.annotations.BsonProperty;
import org.bson.codecs.pojo.annotations.BsonRepresentation;
import org.bson.conversions.Bson;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.util.AsyncExecutor;
import com.mongodb.BasicDBObject;
import com.mongodb.client.MongoCollection;

/**
 * Unit tests for {@link MongoDBBase#toBson}, {@link MongoDBBase#toDocument}, {@link MongoDBBase#toBSONObject},
 * and {@link MongoDBBase#toDBObject}, covering varargs validation, map key validation, {@code _id} normalization
 * and key ordering, nested beans/records, record codec annotations, and cycle/getter-less rejection.
 */
class MongoDBBaseDocumentConversionTest {

    private static final String HEX = MongoDBBaseTestFixtures.SAMPLE_OID_HEX;
    private static final String HEX_ALT = "5f1d7a8b9c0d1e2f3a4b5c6e";

    // ---- toBson(Object) & toBson(Object...) ----

    @Test
    void toBsonConvertsEntityAndVarargsAndRejectsNull() {
        final SimpleEntity entity = new SimpleEntity();
        entity.setId(HEX);
        entity.setName("test");

        final Bson fromEntity = MongoDBBase.toBson(entity);
        assertNotNull(fromEntity);
        assertEquals(new ObjectId(HEX), ((Document) fromEntity).get("_id"));
        assertEquals("test", ((Document) fromEntity).getString("name"));

        final Document empty = (Document) MongoDBBase.toBson();
        assertTrue(empty.isEmpty());

        final Document pairs = (Document) MongoDBBase.toBson("name", "test", "value", 123);
        assertEquals("test", pairs.getString("name"));
        assertEquals(123, pairs.getInteger("value"));

        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toBson((Object) null));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toBson(new Object[] { null }));
    }

    // ---- toDocument(Object) & toDocument(Object...) ----

    @Test
    void toDocumentConvertsEntitiesMapsAndVarargs() {
        final SimpleEntity entity = new SimpleEntity();
        entity.setId(HEX);
        entity.setName("test");

        final Document fromEntity = MongoDBBase.toDocument(entity);
        assertEquals("test", fromEntity.getString("name"));
        assertEquals(new ObjectId(HEX), fromEntity.get("_id"));

        final SimpleEntity nullIdEntity = new SimpleEntity();
        nullIdEntity.setId(null);
        nullIdEntity.setName("test");
        assertFalse(MongoDBBase.toDocument(nullIdEntity).containsKey("_id"));

        final Map<String, Object> map = new HashMap<>();
        map.put("name", "test");
        map.put("value", 123);
        final Document fromMap = MongoDBBase.toDocument(map);
        assertEquals("test", fromMap.getString("name"));
        assertEquals(123, fromMap.getInteger("value"));

        assertTrue(MongoDBBase.toDocument().isEmpty());
        assertTrue(MongoDBBase.toDocument((Object[]) null).isEmpty());

        assertEquals(new Document("enabled", true), MongoDBBase.toDocument("enabled", true));
        assertEquals(new Document("enabled", false), MongoDBBase.toDocument("enabled", false));

        final IllegalArgumentException nullObj = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDocument((Object) null));
        assertTrue(nullObj.getMessage().contains("obj"), nullObj.getMessage());
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDocument(new Object[] { null }));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDocument(null, false));
    }

    @Test
    void toDocumentNormalizesObjectIdValuesAndOmitsNullIdInMaps() {
        final Map<String, Object> nullIdMap = new HashMap<>();
        nullIdMap.put("_id", null);
        nullIdMap.put("name", "Ada");
        final Document withoutId = MongoDBBase.toDocument(nullIdMap);
        assertFalse(withoutId.containsKey("_id"));
        assertEquals("Ada", withoutId.get("name"));

        final ObjectId expectedOid = new ObjectId();
        final Map<String, Object> hexMap = new HashMap<>();
        hexMap.put("_id", expectedOid.toHexString());
        hexMap.put("name", "n");
        assertEquals(expectedOid, MongoDBBase.toDocument(hexMap).get("_id"));

        final byte[] id12 = new byte[12];
        for (int i = 0; i < 12; i++) {
            id12[i] = (byte) i;
        }
        final Map<String, Object> bytes12Map = new HashMap<>();
        bytes12Map.put("_id", id12);
        bytes12Map.put("name", "b");
        assertTrue(MongoDBBase.toDocument(bytes12Map).get("_id") instanceof ObjectId);

        final Date when = new Date();
        final Map<String, Object> dateMap = new HashMap<>();
        dateMap.put("_id", when);
        dateMap.put("name", "d");
        assertEquals(when, MongoDBBase.toDocument(dateMap).get("_id"));

        final byte[] shortBytes = new byte[] { 1, 2, 3 };
        final Map<String, Object> shortBytesMap = new HashMap<>();
        shortBytesMap.put("_id", shortBytes);
        shortBytesMap.put("name", "b");
        assertSame(shortBytes, MongoDBBase.toDocument(shortBytesMap).get("_id"));

        final Map<String, Object> nonHexMap = new HashMap<>();
        nonHexMap.put("_id", "user-123");
        nonHexMap.put("name", "s");
        assertEquals("user-123", MongoDBBase.toDocument(nonHexMap).get("_id"));
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    void malformedDocumentKeysAndMixedUpdatesAreRejectedBeforeSendingWrites() {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final MongoCollectionExecutor executor = new MongoCollectionExecutor(collection, new AsyncExecutor(Runnable::run));
        final Document filter = new Document("key", 1);
        final Document invalid = new Document((Map) Map.of(17, "v"));
        final Document set = new Document("enabled", true);
        final Map<String, Object> mixed = new LinkedHashMap<>();
        mixed.put("_id", null);
        mixed.put("$set", set);

        for (final Object update : List.of(invalid, mixed, new Object[] { "$set", set, "_id", null })) {
            assertThrows(IllegalArgumentException.class, () -> executor.updateOne(filter, update));
            assertThrows(IllegalArgumentException.class, () -> executor.updateMany(filter, List.of(update)));
        }

        verifyNoInteractions(collection);
        assertEquals(2, mixed.size());
        assertEquals(new Document("$set", set), MongoDBBase.toDocument(mixed));
    }

    // ---- Shared toDocument / toBSONObject / toDBObject validation & key ordering ----

    @Test
    void allBuildersAcceptEmptyAndSingleElementVarargsAndValidatePairNamesAndLength() throws Exception {
        assertTrue(MongoDBBase.toDocument().isEmpty());
        assertTrue(MongoDBBase.toBSONObject().isEmpty());
        assertTrue(MongoDBBase.toDBObject().isEmpty());

        final Map<String, Object> row = Map.of("name", "Ada");
        final Object[] one = { row };
        final Method toDocument = MongoDBBase.class.getMethod("toDocument", Object[].class);
        final Method toBson = MongoDBBase.class.getMethod("toBSONObject", Object[].class);
        final Method toDb = MongoDBBase.class.getMethod("toDBObject", Object[].class);

        final Document document = (Document) toDocument.invoke(null, new Object[] { one });
        final BasicBSONObject bson = (BasicBSONObject) toBson.invoke(null, new Object[] { one });
        final BasicDBObject db = (BasicDBObject) toDb.invoke(null, new Object[] { one });
        assertEquals("Ada", document.get("name"));
        assertEquals(1, document.size());
        assertEquals("Ada", bson.get("name"));
        assertEquals(1, bson.size());
        assertEquals("Ada", db.get("name"));
        assertEquals(1, db.size());

        final Document pairedDoc = MongoDBBase.toDocument("name", "Ada", "age", 30);
        final BasicBSONObject pairedBson = MongoDBBase.toBSONObject("name", "Ada", "age", 30);
        final BasicDBObject pairedDb = MongoDBBase.toDBObject("name", "Ada", "age", 30);
        assertEquals("Ada", pairedDoc.get("name"));
        assertEquals(30, pairedDoc.get("age"));
        assertEquals("Ada", pairedBson.get("name"));
        assertEquals(30, pairedBson.get("age"));
        assertEquals("Ada", pairedDb.get("name"));
        assertEquals(30, pairedDb.get("age"));

        final IllegalArgumentException nullDoc = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDocument(null, "Ada"));
        final IllegalArgumentException intDoc = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDocument(1, "Ada"));
        final IllegalArgumentException nullBson = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toBSONObject(null, "Ada"));
        final IllegalArgumentException intBson = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toBSONObject(1, "Ada"));
        final IllegalArgumentException nullDb = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDBObject(null, "Ada"));
        final IllegalArgumentException intDb = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDBObject(1, "Ada"));

        assertEquals("Parameters must be property name-value pairs whose names are Strings, but found null at index 0", nullDoc.getMessage());
        assertEquals("Parameters must be property name-value pairs whose names are Strings, but found java.lang.Integer at index 0", intDoc.getMessage());
        assertEquals("Parameters must be property name-value pairs whose names are Strings, but found null at index 0", nullBson.getMessage());
        assertEquals("Parameters must be property name-value pairs whose names are Strings, but found java.lang.Integer at index 0", intBson.getMessage());
        assertEquals("Parameters must be property name-value pairs whose names are Strings, but found null at index 0", nullDb.getMessage());
        assertEquals("Parameters must be property name-value pairs whose names are Strings, but found java.lang.Integer at index 0", intDb.getMessage());

        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDocument("name", "test", "value"));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toBSONObject("only-name", 1, "extra"));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDBObject("only-name", 1, "extra"));

        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDocument(new Object()));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toBSONObject(new Object()));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDBObject(new Object()));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toBSONObject((Object) null));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toBSONObject(new Object[] { null }));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDBObject((Object) null));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDBObject(new Object[] { null }));
    }

    @Test
    void allBuildersRejectGetterlessEntitiesAndInvalidMapKeys() {
        final String expectedMessage = "No property getter/setter method found in the specified entity: " + PublicFieldOnlyBean.class.getCanonicalName();
        assertEquals(expectedMessage, assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDocument(new PublicFieldOnlyBean())).getMessage());
        assertEquals(expectedMessage, assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toBSONObject(new PublicFieldOnlyBean())).getMessage());
        assertEquals(expectedMessage, assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDBObject(new PublicFieldOnlyBean())).getMessage());

        final Map<String, Integer> duplicate = new IdentityHashMap<>();
        duplicate.put(new String("x"), 1);
        duplicate.put(new String("x"), 2);
        for (final Map<?, ?> fields : List.of(Map.of(17, "a"), new Document(null, "b"), duplicate)) {
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDocument(fields));
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toBSONObject(fields));
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDBObject(fields));
        }
    }

    @Test
    void idNormalizationPreservesKeyOrderInEveryBsonOutputType() {
        final ObjectId expectedId = new ObjectId(HEX);
        final LinkedHashMap<String, Object> source = new LinkedHashMap<>();
        source.put(MongoDBBase._ID, expectedId.toHexString());
        source.put("secondary", 2);
        source.put("tertiary", 3);
        final List<String> expectedKeys = List.of(MongoDBBase._ID, "secondary", "tertiary");

        final Document document = MongoDBBase.toDocument(source);
        final BasicBSONObject bsonObject = MongoDBBase.toBSONObject(source);
        final BasicDBObject dbObject = MongoDBBase.toDBObject(source);

        assertEquals(expectedKeys, List.copyOf(document.keySet()));
        assertEquals(expectedKeys, List.copyOf(bsonObject.keySet()));
        assertEquals(expectedKeys, List.copyOf(dbObject.keySet()));
        assertEquals(expectedId, document.get(MongoDBBase._ID));
        assertEquals(expectedId, bsonObject.get(MongoDBBase._ID));
        assertEquals(expectedId, dbObject.get(MongoDBBase._ID));
    }

    // ---- toBSONObject & toDBObject: nested beans, value classes, cycles & records ----

    @Test
    @SuppressWarnings("unchecked")
    void toBsonObjectAndToDbObjectKeepValueClassesAndFlattenBeans() {
        final SimpleEntity entity = new SimpleEntity();
        entity.setName("test");
        assertEquals("test", MongoDBBase.toBSONObject(entity).getString("name"));
        assertEquals("test", MongoDBBase.toDBObject(entity).getString("name"));
        assertEquals("test", MongoDBBase.toBSONObject(Map.of("name", "test")).getString("name"));
        assertEquals("test", MongoDBBase.toDBObject(Map.of("name", "test")).getString("name"));

        final ValueBean bean = new ValueBean();
        bean.setBin(new Binary(new byte[] { 1, 2 }));
        bean.setBs(new BsonString("x"));
        bean.setCode(new Code("f()"));
        bean.setTz(TimeZone.getTimeZone("Europe/Paris"));
        final Pojo pojo = new Pojo();
        pojo.setA(1L);
        pojo.setTz(TimeZone.getTimeZone("Asia/Tokyo"));
        bean.setPojo(pojo);
        bean.setPoint(new Point(1L, 2L));

        for (final Map<String, Object> map : List.<Map<String, Object>> of(MongoDBBase.toBSONObject(bean), MongoDBBase.toDBObject(bean))) {
            final Map<String, Object> nested = (Map<String, Object>) map.get("pojo");
            assertAll(map.getClass().getSimpleName(), () -> assertSame(bean.getBin(), map.get("bin")), () -> assertSame(bean.getBs(), map.get("bs")),
                    () -> assertSame(bean.getCode(), map.get("code")), () -> assertSame(bean.getTz(), map.get("tz")), () -> assertEquals(1L, nested.get("a")),
                    () -> assertSame(pojo.getTz(), nested.get("tz")),
                    () -> assertEquals(Map.of("x", 1L, "y", 2L), new HashMap<>((Map<String, Object>) map.get("point"))));
        }

        final CyclicNode node = new CyclicNode();
        node.setChild(node);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDBObject(node));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toBSONObject(node));
        assertSame(node, node.getChild());
    }

    @Test
    @SuppressWarnings("unchecked")
    void nestedBeanIdsInLegacyBuildersMatchToDocumentAcrossShapes() {
        final Inner inner = new Inner();
        inner.setId(HEX);
        inner.setName("n");
        final Outer outer = new Outer();
        outer.setInner(inner);

        final Document expected = (Document) MongoDBBaseTestFixtures.roundTripDocument(MongoDBBase.toDocument(outer)).get("inner");
        final Map<?, ?> bson = (Map<?, ?>) MongoDBBase.toBSONObject(outer).get("inner");
        final Map<?, ?> db = (Map<?, ?>) MongoDBBase.toDBObject(outer).get("inner");

        assertAll(() -> assertEquals(new ObjectId(HEX), expected.get("_id")), () -> assertEquals(List.of("name", "_id"), new ArrayList<>(expected.keySet())),
                () -> assertEquals(new HashMap<>(expected), new HashMap<>(bson)),
                () -> assertEquals(List.copyOf(expected.keySet()), new ArrayList<>(bson.keySet())), () -> assertFalse(bson.containsKey("id")),
                () -> assertEquals(new HashMap<>(expected), new HashMap<>(db)), () -> assertFalse(db.containsKey("id")));
        assertEquals(HEX, MongoDBBase.toEntity(new Document(MongoDBBase.toBSONObject(outer).toMap()), Outer.class).getInner().getId());

        final Inner plainInner = new Inner();
        plainInner.setId("plain");
        final Outer plainOuter = new Outer();
        plainOuter.setInner(plainInner);
        assertEquals(Map.of("_id", "plain"), MongoDBBase.toDBObject(plainOuter).get("inner"));

        final Outer recOuter = new Outer();
        recOuter.setRec(new InnerRecord(HEX, "r"));
        final Document expectedRec = (Document) MongoDBBaseTestFixtures.roundTripDocument(MongoDBBase.toDocument(recOuter)).get("rec");
        final Map<?, ?> bsonRec = (Map<?, ?>) MongoDBBase.toBSONObject(recOuter).get("rec");
        assertAll(() -> assertEquals(HEX, expectedRec.get("id")), () -> assertEquals(HEX, bsonRec.get("id")), () -> assertFalse(bsonRec.containsKey("_id")));

        final LongInner longInner = new LongInner();
        longInner.setId(7L);
        longInner.setName("l");
        final AcronymInner acronymInner = new AcronymInner();
        acronymInner.setID(HEX_ALT);
        final Mid mid = new Mid();
        mid.setId(HEX);
        mid.setInner(acronymInner);
        final DeepOuter deepOuter = new DeepOuter();
        deepOuter.setL(longInner);
        deepOuter.setMid(mid);

        final String expectedJson = writtenJson(MongoDBBase.toDocument(deepOuter));
        assertAll(() -> assertEquals(expectedJson, writtenJson(MongoDBBase.toBSONObject(deepOuter).toMap())),
                () -> assertEquals(expectedJson, writtenJson(MongoDBBase.toDBObject(deepOuter))),
                () -> assertEquals(Map.of("id", 7L, "name", "l"), MongoDBBase.toDBObject(deepOuter).get("l")));

        final DeepOuter back = MongoDBBase.toEntity(new Document(MongoDBBase.toBSONObject(deepOuter).toMap()), DeepOuter.class);
        assertAll(() -> assertEquals(7L, back.getL().getId()), () -> assertEquals(HEX, back.getMid().getId()),
                () -> assertEquals(HEX_ALT, back.getMid().getInner().getID()));
    }

    @Test
    @SuppressWarnings("unchecked")
    void nestedRecordsFollowRecordCodecAnnotationsOrderAndValidation() {
        final Holding holding = new Holding();
        holding.setIdRec(new IdRec("k1", "n1"));
        holding.setPropRec(new PropRec("n2", "k2"));
        holding.setOidRec(new OidRec("n3", HEX));
        holding.setAliasRec(new AliasRec("n4", 4));
        holding.setPlainRec(new PlainRec("k5", "n5"));

        final BsonDocument expected = MongoDBBaseTestFixtures.encodeMap(MongoDBBase.toDocument(holding));
        for (final Map<String, Object> map : List.<Map<String, Object>> of(MongoDBBase.toBSONObject(holding), MongoDBBase.toDBObject(holding))) {
            assertEquals(expected, MongoDBBaseTestFixtures.encodeMap(map), map.getClass().getSimpleName());
            for (final String prop : List.of("idRec", "propRec", "oidRec", "aliasRec", "plainRec")) {
                assertEquals(new ArrayList<>(expected.getDocument(prop).keySet()), new ArrayList<>(((Map<String, Object>) map.get(prop)).keySet()), prop);
            }
            assertEquals(List.of("_id", "name"), new ArrayList<>(((Map<String, Object>) map.get("oidRec")).keySet()));
            assertEquals(new ObjectId(HEX), ((Map<String, Object>) map.get("oidRec")).get("_id"));
            assertEquals(Map.of("n", "n4", "qty", 4), map.get("aliasRec"));
            assertEquals(Map.of("id", "k5", "name", "n5"), map.get("plainRec"));
        }

        final Holding bad = new Holding();
        bad.setOidRec(new OidRec("n", "not-hex"));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toBSONObject(bad));

        final Nest nest = new Nest();
        final BeanWithRec beanWithRec = new BeanWithRec();
        beanWithRec.setId(HEX);
        beanWithRec.setRec(new Rec("r", 1));
        nest.setBean(beanWithRec);
        final LongInner longIdBean = new LongInner();
        longIdBean.setId(5L);
        longIdBean.setName("l");
        nest.setLongIdBean(longIdBean);
        nest.setIdLast(new IdLast("n", "k"));
        nest.setUnderscoreId(new UnderscoreId("n", "u"));
        nest.setIdAndProperty(new IdAndProperty("k", "n"));
        nest.setOuter(new OuterRec(new Rec("r", 1), new IdLast("n2", HEX)));
        nest.setContainers(new Containers(List.of(new IdLast("a", "b")), Map.of("m", new IdLast("c", "d"))));
        nest.setMissingId(new IdLast("only", null));

        final BsonDocument expectedNest = MongoDBBaseTestFixtures.encodeMap(MongoDBBase.toDocument(nest));
        assertAll(() -> assertEquals(expectedNest, MongoDBBaseTestFixtures.encodeMap(MongoDBBase.toBSONObject(nest))),
                () -> assertEquals(expectedNest, MongoDBBaseTestFixtures.encodeMap(MongoDBBase.toDBObject(nest))),
                () -> assertEquals(List.of("_id", "name"), new ArrayList<>(expectedNest.getDocument("idLast").keySet())),
                () -> assertEquals(List.of("_id", "name"), new ArrayList<>(expectedNest.getDocument("underscoreId").keySet())),
                () -> assertEquals(List.of("_id", "name"), new ArrayList<>(expectedNest.getDocument("idAndProperty").keySet())),
                () -> assertEquals(List.of("inner", "io"), new ArrayList<>(expectedNest.getDocument("outer").keySet())),
                () -> assertEquals(List.of("name"), new ArrayList<>(expectedNest.getDocument("missingId").keySet())));
    }

    @Test
    void legacyBuildersHandleGenericAndRawRecordsComponentAccessorsAndInvalidAnnotations() {
        final GenericRoot root = new GenericRoot(new GenericInner(new GenericBox<>("value")));
        final BsonDocument expected = Document.parse("{\"nested\": {\"box\": {\"value\": \"value\"}}}")
                .toBsonDocument(Document.class, MongoDBBase.codecRegistry);
        assertEquals(expected, MongoDBBaseTestFixtures.encodeMap(MongoDBBase.toDBObject(root)));
        assertEquals(expected, MongoDBBaseTestFixtures.encodeMap(MongoDBBase.toBSONObject(root)));
        assertEquals("{\"nested\": {\"box\": {\"value\": \"value\"}}}", MongoDBBase.toJson(MongoDBBase.toDBObject(root)));
        assertEquals("{\"nested\": {\"box\": {\"value\": \"value\"}}}", MongoDBBase.toJson(MongoDBBase.toBSONObject(root)));

        final GenericWrap wrap = new GenericWrap(new GenericOuter<>(new GenericBox<>("value")));
        final BsonDocument expectedWrap = Document.parse("{\"outer\": {\"box\": {\"value\": \"value\"}}}")
                .toBsonDocument(Document.class, MongoDBBase.codecRegistry);
        assertEquals(expectedWrap, MongoDBBaseTestFixtures.encodeMap(MongoDBBase.toDBObject(wrap)));
        assertEquals(expectedWrap, MongoDBBaseTestFixtures.encodeMap(MongoDBBase.toBSONObject(wrap)));

        final var group = new RecordGroup<>("g", new String[] { "A", "B" }, new RecordLeaf<>(List.of("first", "second")));
        final RecordRoot arrayRoot = new RecordRoot(group);
        final var expectedGroup = new Document("group",
                new Document("label", "g").append("array", List.of("A", "B")).append("values", new Document("data", List.of("first", "second"))));
        assertEquals(expectedGroup.toBsonDocument(), MongoDBBaseTestFixtures.encodeMap(MongoDBBase.toDBObject(arrayRoot)));
        assertEquals(expectedGroup.toBsonDocument(), MongoDBBaseTestFixtures.encodeMap(MongoDBBase.toBSONObject(arrayRoot)));

        assertEquals(Map.of("value", Map.of("data", "abc")), MongoDBBase.toDBObject(new RawRecord(new RecordLeaf<>("abc"))));

        final ValidAccessors accessors = new ValidAccessors(new Collision("original"), new Accessor("key", "alice"),
                new IdAccessor("507f1f77-bcf86cd799439011"));
        final BsonDocument expectedAccessors = MongoDBBaseTestFixtures.encodeMap(MongoDBBase.toDocument(accessors));
        for (final Map<String, Object> map : List.<Map<String, Object>> of(MongoDBBase.toBSONObject(accessors), MongoDBBase.toDBObject(accessors))) {
            assertEquals(Map.of("alias", "original"), map.get("collision"));
            assertEquals(Map.of("_id", "new-key", "label", "ALICE"), map.get("accessor"));
            assertEquals(Map.of("_id", new ObjectId(HEX)), map.get("converted"));
            assertEquals(expectedAccessors, MongoDBBaseTestFixtures.encodeMap(map));
        }

        for (final Conflicts bean : List.of(new Conflicts(new DuplicateAlias("one", "two"), null, null),
                new Conflicts(null, new AliasAndName(null, "two"), null), new Conflicts(null, null, new DuplicateId("one", "two")))) {
            final String duplicate = bean.aliases() != null ? "'a'" : bean.name() != null ? "'second'" : "'_id'";
            assertTrue(assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toBSONObject(bean)).getMessage().contains(duplicate));
            assertTrue(assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDBObject(bean)).getMessage().contains(duplicate));
        }

        for (final InvalidAnnotations bean : List.of(new InvalidAnnotations(new Ignored("key", "secret"), null, null),
                new InvalidAnnotations(new Ignored("key", null), null, null), new InvalidAnnotations(null, new BadRepresentation("1", "name"), null),
                new InvalidAnnotations(null, new BadRepresentation(null, "name"), null), new InvalidAnnotations(null, null, new BadType(1, "name")),
                new InvalidAnnotations(null, null, new BadType(null, "name")))) {
            assertThrows(CodecConfigurationException.class,
                    () -> MongoDBBase.toDocument(bean).toBsonDocument(Document.class, MongoDBBase.codecRegistry).size());
            assertThrows(CodecConfigurationException.class, () -> MongoDBBase.toBSONObject(bean));
            assertThrows(CodecConfigurationException.class, () -> MongoDBBase.toDBObject(bean));
            assertThrows(CodecConfigurationException.class, () -> MongoDBBase.toBSONObject(bean));
        }
    }

    @Test
    void toUpdateDocumentNormalizesNonUnderscoreIdAndPreservesMissingOrUnderscoreId() {
        final SimpleEntity withId = new SimpleEntity();
        withId.setId("raw-id");
        withId.setName("alice");
        final Document withIdDoc = MongoDBBase.toUpdateDocument(withId);
        assertEquals("raw-id", withIdDoc.get("_id"));
        assertFalse(withIdDoc.containsKey("id"));
        assertEquals("alice", withIdDoc.get("name"));

        final SimpleEntity withoutId = new SimpleEntity();
        withoutId.setName("bob");
        final Document withoutIdDoc = MongoDBBase.toUpdateDocument(withoutId);
        assertFalse(withoutIdDoc.containsKey("_id"));
        assertEquals("bob", withoutIdDoc.get("name"));

        final Document fromMap = MongoDBBase.toUpdateDocument(Map.of("_id", "k1", "name", "carol"));
        assertEquals("k1", fromMap.get("_id"));
        assertEquals("carol", fromMap.get("name"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void legacyBuildersCoverGenericRecordTypeSubstitutionAndDriverCodecEntities() {
        final ObjectId oid = new ObjectId(HEX);
        final GenericRichRecord<String> rich = new GenericRichRecord<>(HEX, List.of("fixed"), Map.of("k", "v"), Map.of("a", "b"), new List[] { List.of("a") });
        final GenericRichHolder holder = new GenericRichHolder(rich, new MarkerRecord<>("marked"), new org.bson.json.JsonObject("{\"x\":1}"));
        final GenericRichOuter outer = new GenericRichOuter(holder);

        final BasicBSONObject bson = MongoDBBase.toBSONObject(outer);
        final Map<?, ?> holderMap = (Map<?, ?>) bson.get("holder");
        final Map<?, ?> richMap = (Map<?, ?>) holderMap.get("rich");
        assertEquals(oid, richMap.get("_id"));
        assertEquals(List.of("fixed"), richMap.get("fixedList"));
        assertEquals(Map.of("k", "v"), richMap.get("mixedMap"));
        assertEquals(Map.of("a", "b"), richMap.get("bothVarsMap"));
        assertInstanceOf(org.bson.json.JsonObject.class, holderMap.get("jsonObj"));
        assertEquals(Map.of("value", "marked"), holderMap.get("marker"));
    }

    @Test
    void recordTypeWrappersHonorParameterizedAndGenericArrayTypeContracts() throws Exception {
        final Method substitute = MongoDBBase.class.getDeclaredMethod("substituteRecordTypeVariables", Type.class, Map.class);
        substitute.setAccessible(true);
        final Method rawClassOf = MongoDBBase.class.getDeclaredMethod("rawClassOf", Type.class);
        rawClassOf.setAccessible(true);

        final TypeVariable<?> typeVar = RecordGroup.class.getTypeParameters()[0];
        final Map<TypeVariable<?>, Type> stringBindings = Map.of(typeVar, String.class);
        final Map<TypeVariable<?>, Type> longBindings = Map.of(typeVar, Long.class);

        final Type arrayGenericType = RecordGroup.class.getRecordComponents()[1].getGenericType();
        final Type resolvedArray = (Type) substitute.invoke(null, arrayGenericType, stringBindings);
        final GenericArrayType genericArray = assertInstanceOf(GenericArrayType.class, resolvedArray);
        assertEquals(String.class, genericArray.getGenericComponentType());
        assertNull(rawClassOf.invoke(null, genericArray));

        final Type valuesGenericType = RecordGroup.class.getRecordComponents()[2].getGenericType();
        final ParameterizedType resolvedString = assertInstanceOf(ParameterizedType.class, substitute.invoke(null, valuesGenericType, stringBindings));
        final ParameterizedType resolvedStringAgain = assertInstanceOf(ParameterizedType.class, substitute.invoke(null, valuesGenericType, stringBindings));
        final ParameterizedType resolvedLong = assertInstanceOf(ParameterizedType.class, substitute.invoke(null, valuesGenericType, longBindings));

        assertEquals(RecordLeaf.class, resolvedString.getRawType());
        assertEquals(MongoDBBaseDocumentConversionTest.class, resolvedString.getOwnerType());
        assertEquals(resolvedString, resolvedStringAgain);
        assertEquals(resolvedString.hashCode(), resolvedStringAgain.hashCode());
        assertNotEquals(resolvedString, "not-a-parameterized-type");
        assertNotEquals(resolvedString, resolvedLong);
        assertEquals(RecordLeaf.class, rawClassOf.invoke(null, resolvedString));

        // Compare against ParameterizedType instances with different rawType and different ownerType
        final ParameterizedType differentRaw = new ParameterizedType() {
            @Override
            public Type[] getActualTypeArguments() {
                return resolvedString.getActualTypeArguments();
            }

            @Override
            public Type getRawType() {
                return List.class;
            }

            @Override
            public Type getOwnerType() {
                return resolvedString.getOwnerType();
            }
        };
        final ParameterizedType differentOwner = new ParameterizedType() {
            @Override
            public Type[] getActualTypeArguments() {
                return resolvedString.getActualTypeArguments();
            }

            @Override
            public Type getRawType() {
                return resolvedString.getRawType();
            }

            @Override
            public Type getOwnerType() {
                return null;
            }
        };

        assertNotEquals(resolvedString, differentRaw);
        assertNotEquals(resolvedString, differentOwner);

        // ParameterizedType with null ownerType
        final Type listOfT = GenericRichRecord.class.getRecordComponents()[2].getGenericType();
        final TypeVariable<?> richVar = GenericRichRecord.class.getTypeParameters()[0];
        final ParameterizedType resolvedMap = assertInstanceOf(ParameterizedType.class, substitute.invoke(null, listOfT, Map.of(richVar, String.class)));
        assertNull(resolvedMap.getOwnerType());
        assertArrayEquals(new Type[] { String.class, String.class }, resolvedMap.getActualTypeArguments());
    }

    // ---- Helpers & Fixtures ----

    private static String writtenJson(final Map<String, Object> map) {
        final BsonDocument holder = new BsonDocument();
        new DocumentCodec(MongoDBBase.codecRegistry).encode(new BsonDocumentWriter(holder), new Document(map), EncoderContext.builder().build());
        return holder.toJson();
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

    public static class PublicFieldOnlyBean {
        public String name;
    }

    public static final class CyclicNode {
        private CyclicNode child;

        public CyclicNode getChild() {
            return child;
        }

        public void setChild(final CyclicNode child) {
            this.child = child;
        }
    }

    public record Point(Long x, Long y) {
    }

    public static class Pojo {
        private Long a;
        private TimeZone tz;

        public Long getA() {
            return a;
        }

        public void setA(final Long a) {
            this.a = a;
        }

        public TimeZone getTz() {
            return tz;
        }

        public void setTz(final TimeZone tz) {
            this.tz = tz;
        }
    }

    public static class ValueBean {
        private Binary bin;
        private BsonString bs;
        private Code code;
        private TimeZone tz;
        private Pojo pojo;
        private Point point;

        public Binary getBin() {
            return bin;
        }

        public void setBin(final Binary bin) {
            this.bin = bin;
        }

        public BsonString getBs() {
            return bs;
        }

        public void setBs(final BsonString bs) {
            this.bs = bs;
        }

        public Code getCode() {
            return code;
        }

        public void setCode(final Code code) {
            this.code = code;
        }

        public TimeZone getTz() {
            return tz;
        }

        public void setTz(final TimeZone tz) {
            this.tz = tz;
        }

        public Pojo getPojo() {
            return pojo;
        }

        public void setPojo(final Pojo pojo) {
            this.pojo = pojo;
        }

        public Point getPoint() {
            return point;
        }

        public void setPoint(final Point point) {
            this.point = point;
        }
    }

    public static class Inner {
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

    public record InnerRecord(String id, String name) {
    }

    public static class Outer {
        private Inner inner;
        private InnerRecord rec;

        public Inner getInner() {
            return inner;
        }

        public void setInner(final Inner inner) {
            this.inner = inner;
        }

        public InnerRecord getRec() {
            return rec;
        }

        public void setRec(final InnerRecord rec) {
            this.rec = rec;
        }
    }

    public static class LongInner {
        private Long id;
        private String name;

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class AcronymInner {
        private String ID;

        public String getID() {
            return ID;
        }

        public void setID(final String id) {
            ID = id;
        }
    }

    public static class Mid {
        private String id;
        private AcronymInner inner;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public AcronymInner getInner() {
            return inner;
        }

        public void setInner(final AcronymInner inner) {
            this.inner = inner;
        }
    }

    public static class DeepOuter {
        private LongInner l;
        private Mid mid;

        public LongInner getL() {
            return l;
        }

        public void setL(final LongInner l) {
            this.l = l;
        }

        public Mid getMid() {
            return mid;
        }

        public void setMid(final Mid mid) {
            this.mid = mid;
        }
    }

    public record IdRec(@BsonId String key, String name) {
    }

    public record PropRec(String name, @BsonProperty("_id") String key) {
    }

    public record OidRec(String name, @BsonId @BsonRepresentation(BsonType.OBJECT_ID) String key) {
    }

    public record AliasRec(@BsonProperty("n") String name, int qty) {
    }

    public record PlainRec(String id, String name) {
    }

    public static class Holding {
        private IdRec idRec;
        private PropRec propRec;
        private OidRec oidRec;
        private AliasRec aliasRec;
        private PlainRec plainRec;

        public IdRec getIdRec() {
            return idRec;
        }

        public void setIdRec(final IdRec idRec) {
            this.idRec = idRec;
        }

        public PropRec getPropRec() {
            return propRec;
        }

        public void setPropRec(final PropRec propRec) {
            this.propRec = propRec;
        }

        public OidRec getOidRec() {
            return oidRec;
        }

        public void setOidRec(final OidRec oidRec) {
            this.oidRec = oidRec;
        }

        public AliasRec getAliasRec() {
            return aliasRec;
        }

        public void setAliasRec(final AliasRec aliasRec) {
            this.aliasRec = aliasRec;
        }

        public PlainRec getPlainRec() {
            return plainRec;
        }

        public void setPlainRec(final PlainRec plainRec) {
            this.plainRec = plainRec;
        }
    }

    public record Rec(String name, int qty) {
    }

    public static class BeanWithRec {
        private String id;
        private Rec rec;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public Rec getRec() {
            return rec;
        }

        public void setRec(final Rec rec) {
            this.rec = rec;
        }
    }

    public record IdLast(String name, @BsonId String key) {
    }

    public record UnderscoreId(String name, String _id) {
    }

    public record IdAndProperty(@BsonId @BsonProperty("x") String key, String name) {
    }

    public record OuterRec(Rec inner, @BsonProperty("io") IdLast idLast) {
    }

    public record Containers(List<IdLast> list, Map<String, IdLast> map) {
    }

    public static class Nest {
        private BeanWithRec bean;
        private LongInner longIdBean;
        private IdLast idLast;
        private UnderscoreId underscoreId;
        private IdAndProperty idAndProperty;
        private OuterRec outer;
        private Containers containers;
        private IdLast missingId;

        public BeanWithRec getBean() {
            return bean;
        }

        public void setBean(final BeanWithRec bean) {
            this.bean = bean;
        }

        public LongInner getLongIdBean() {
            return longIdBean;
        }

        public void setLongIdBean(final LongInner longIdBean) {
            this.longIdBean = longIdBean;
        }

        public IdLast getIdLast() {
            return idLast;
        }

        public void setIdLast(final IdLast idLast) {
            this.idLast = idLast;
        }

        public UnderscoreId getUnderscoreId() {
            return underscoreId;
        }

        public void setUnderscoreId(final UnderscoreId underscoreId) {
            this.underscoreId = underscoreId;
        }

        public IdAndProperty getIdAndProperty() {
            return idAndProperty;
        }

        public void setIdAndProperty(final IdAndProperty idAndProperty) {
            this.idAndProperty = idAndProperty;
        }

        public OuterRec getOuter() {
            return outer;
        }

        public void setOuter(final OuterRec outer) {
            this.outer = outer;
        }

        public Containers getContainers() {
            return containers;
        }

        public void setContainers(final Containers containers) {
            this.containers = containers;
        }

        public IdLast getMissingId() {
            return missingId;
        }

        public void setMissingId(final IdLast missingId) {
            this.missingId = missingId;
        }
    }

    public record GenericBox<T>(T value) {
    }

    public record GenericInner(GenericBox<String> box) {
    }

    public record GenericRoot(GenericInner nested) {
    }

    public record GenericOuter<T>(GenericBox<T> box) {
    }

    public record GenericWrap(GenericOuter<String> outer) {
    }

    public record RecordLeaf<T>(T data) {
    }

    public record RecordGroup<T>(String label, T[] array, RecordLeaf<List<T>> values) {
    }

    public record RecordRoot(RecordGroup<String> group) {
    }

    public record RawRecord(@SuppressWarnings("rawtypes") RecordLeaf value) {
    }

    public record Collision(@BsonProperty("alias") String name) {
        public String getAlias() {
            return "other";
        }

        public String getExtra() {
            return "unmapped";
        }
    }

    public record Accessor(@BsonId String key, @BsonProperty("label") String name) {
        public String key() {
            return "new-" + key;
        }

        public String name() {
            return name.toUpperCase(Locale.ROOT);
        }
    }

    public record IdAccessor(@BsonId @BsonRepresentation(BsonType.OBJECT_ID) String id) {
        public String id() {
            return id.replace("-", "");
        }
    }

    public record ValidAccessors(Collision collision, Accessor accessor, IdAccessor converted) {
    }

    public record DuplicateAlias(@BsonProperty("a") String first, @BsonProperty("a") String second) {
    }

    public record AliasAndName(@BsonProperty("second") String first, String second) {
    }

    public record DuplicateId(@BsonId String key, @BsonProperty("_id") String other) {
    }

    public record Conflicts(DuplicateAlias aliases, AliasAndName name, DuplicateId ids) {
    }

    public record Ignored(@BsonId String id, @BsonIgnore String secret) {
    }

    public record BadRepresentation(@BsonId @BsonRepresentation(BsonType.INT32) String id, String name) {
    }

    public record BadType(@BsonId @BsonRepresentation(BsonType.OBJECT_ID) Integer id, String name) {
    }

    public record InvalidAnnotations(Ignored ignored, BadRepresentation representation, BadType type) {
    }

    public interface GenericMarker<T> {
        T value();
    }

    public record MarkerRecord<T>(T value) implements GenericMarker<T> {
    }

    public record GenericRichRecord<T>(@BsonId @BsonRepresentation(BsonType.OBJECT_ID) T id, List<String> fixedList, Map<String, T> mixedMap,
            Map<T, T> bothVarsMap, List<String>[] fixedGenericArray) {
    }

    public record GenericRichHolder(GenericRichRecord<String> rich, GenericMarker<String> marker, org.bson.json.JsonObject jsonObj) {
    }

    public record GenericRichOuter(GenericRichHolder holder) {
    }
}
