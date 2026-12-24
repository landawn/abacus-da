package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.bson.BsonDocument;
import org.bson.BsonDocumentReader;
import org.bson.BsonInt32;
import org.bson.BsonType;
import org.bson.Document;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.DocumentCodec;
import org.bson.codecs.pojo.annotations.BsonId;
import org.bson.codecs.pojo.annotations.BsonProperty;
import org.bson.codecs.pojo.annotations.BsonRepresentation;
import org.bson.conversions.Bson;
import org.bson.types.Binary;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.util.Multiset;
import com.landawn.abacus.util.N;
import com.mongodb.BasicDBObject;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Projections;
import com.mongodb.client.model.Sorts;
import com.mongodb.client.model.Updates;

/**
 * Independent verification of the 2026-12-16c MongoDBBase fixes (toJson single traversal and depth guard, nested record codec
 * fields, single-value rows): the regressions found (a Multiset rendered as its elements, a nested toJson call sharing the
 * outer call's depth state) and the behaviors that must not change.
 */
class MongoDBBaseVerify1216cTest {
    private static final String HEX = "507f1f77bcf86cd799439011";

    // ---------------------------------------------------------------- toJson: collections N.toJson does not write as arrays

    /** A Multiset is a Collection whose Type writes the text of its counts: the traversal turned it into ["a", "a", "b"]. */
    @Test
    void toJson_multisetIsRenderedAsNToJsonRendersIt() {
        final Document plain = new Document("ms", Multiset.of("a", "a", "b"));

        assertAll(() -> assertEquals(N.toJson(plain), MongoDBBase.toJson(plain)),
                () -> assertEquals("{\"ms\": \"{\\\"a\\\": 2, \\\"b\\\": 1}\"}", MongoDBBase.toJson(new BasicDBObject("ms", Multiset.of("a", "a", "b")))),
                // also when the map is copied for a driver value next to it
                () -> assertEquals("{\"ms\": \"{\\\"a\\\": 2}\", \"f\": {\"x\": 1}}",
                        MongoDBBase.toJson(new Document("ms", Multiset.of("a", "a")).append("f", Filters.eq("x", 1)))),
                () -> assertEquals("{\"l\": [\"{\\\"a\\\": 1}\", 2]}", MongoDBBase.toJson(new Document("l", List.of(Multiset.of("a"), new BsonInt32(2))))));
    }

    // ---------------------------------------------------------------- toJson: thread-local depth state

    /** A record whose accessor calls toJson while the outer toJson encodes it. */
    public record Reentrant(Object a, String b) {
        @Override
        public String b() {
            try {
                return MongoDBBase.toJson(new Document("inner", Filters.eq("z", 1)));
            } catch (final RuntimeException e) {
                return "inner failed: " + e.getClass().getSimpleName();
            }
        }
    }

    /**
     * A toJson call made from inside another toJson's encoding shared its depth state: made after the outer encoding was cut (a
     * cycle in an earlier component), it failed although its document is plain, and cleared the cut, so the outer call returned
     * the truncated document ({"k": {}, "f": {}}) instead of throwing.
     */
    @Test
    void toJson_reentrantCallHasItsOwnDepthState() {
        final Document cyclic = new Document("k", 1);
        cyclic.append("f", Filters.eq("w", cyclic));

        assertAll(() -> assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new Document("f", Filters.eq("r", new Reentrant(cyclic, "x"))))),
                () -> assertThrows(ParsingException.class, () -> MongoDBBase.toJson(Filters.eq("r", new Reentrant(cyclic, "x")))),
                () -> assertEquals("{\"f\": {\"r\": {\"a\": 1, \"b\": \"{\\\"inner\\\": {\\\"z\\\": 1}}\"}}}",
                        MongoDBBase.toJson(new Document("f", Filters.eq("r", new Reentrant(1, "x"))))));

        // nothing is left behind on the thread
        assertEquals("{\"x\": 1}", MongoDBBase.toJson(Filters.eq("x", 1)));
    }

    public static class Throwing {
        public String getName() {
            throw new IllegalStateException("getter failed");
        }

        public void setName(final String name) {
            // not used
        }
    }

    /** A codec failing mid-encode leaves the depth state as it was, and threads do not see one another's state. */
    @Test
    void toJson_depthStateSurvivesFailuresAndThreads() throws Exception {
        assertThrows(RuntimeException.class, () -> MongoDBBase.toJson(new Document("f", Filters.eq("t", List.of(List.of(new Throwing()))))));
        assertThrows(RuntimeException.class, () -> MongoDBBase.toJson(Filters.eq("t", new Throwing())));
        assertEquals("{\"f\": {\"x\": 1}}", MongoDBBase.toJson(new Document("f", Filters.eq("x", 1))));

        final Document cyclic = new Document("k", 1);
        cyclic.append("f", Filters.eq("w", cyclic));
        final ExecutorService pool = Executors.newFixedThreadPool(4);

        try {
            final List<Future<Boolean>> results = new ArrayList<>();

            for (int i = 0; i < 16; i++) {
                final boolean cut = i % 2 == 0;
                results.add(pool.submit((Callable<Boolean>) () -> {
                    for (int j = 0; j < 5; j++) {
                        if (cut) {
                            assertThrows(ParsingException.class, () -> MongoDBBase.toJson(cyclic));
                        } else {
                            assertEquals("{\"f\": {\"x\": [1, 2]}}", MongoDBBase.toJson(new Document("f", Filters.eq("x", List.of(1, 2)))));
                        }
                    }

                    return true;
                }));
            }

            for (final Future<Boolean> result : results) {
                assertTrue(result.get());
            }
        } finally {
            pool.shutdownNow();
        }
    }

    // ---------------------------------------------------------------- toJson: the guarded registry writes what the registry writes

    public enum Color {
        RED
    }

    public record Rec(String name, int qty) {
    }

    public record OidRec(@BsonId @BsonRepresentation(BsonType.OBJECT_ID) String key, String name) {
    }

    public static class Bean {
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

    /** toJson of a driver-built value renders what encoding it through codecRegistry itself gives, decoded. */
    @Test
    void toJson_guardedRegistryMatchesTheCodecRegistry() {
        final Bean bean = new Bean();
        bean.setId("abc");
        bean.setRec(new Rec("r", 1));

        final List<Bson> values = List.of(Filters.eq("d", new Date(5)), Filters.eq("e", Color.RED), Filters.eq("r", new Rec("n", 2)),
                Filters.eq("oid", new OidRec(HEX, "n")), Filters.eq("b", bean), Filters.in("l", List.of(1, new Rec("a", 1))),
                Filters.eq("ld", LocalDate.of(2020, 1, 2)), Filters.eq("bin", new Binary(new byte[] { 1 })),
                Filters.eq("s", new LinkedHashSet<>(List.of(2, 1))), Filters.and(Filters.eq("a", 1), Filters.or(Filters.gt("b", 2), Filters.exists("c"))),
                Updates.combine(Updates.set("a", new Rec("q", 3))), Sorts.orderBy(Sorts.ascending("a"), Sorts.descending("b")),
                Projections.fields(Projections.include("a"), Projections.excludeId()),
                Filters.eq("doc", new Document("k", List.of(new Document("z", new ObjectId(HEX))))));
        final DocumentCodec codec = new DocumentCodec(MongoDBBase.codecRegistry);

        for (final Bson value : values) {
            final BsonDocument direct = value.toBsonDocument(Document.class, MongoDBBase.codecRegistry);
            final String expected = N.toJson(codec.decode(new BsonDocumentReader(direct), DecoderContext.builder().build()));

            assertEquals(expected, MongoDBBase.toJson(value), value.toString());
            assertEquals("{\"v\": " + expected + "}", MongoDBBase.toJson(new Document("v", value)), value.toString());
        }
    }

    // ---------------------------------------------------------------- nested records: the map matches what the codec writes

    public record IdLast(String name, @BsonId String key) {
    }

    public record UnderscoreId(String name, String _id) {
    }

    public record IdAndProperty(@BsonId @BsonProperty("x") String key, String name) {
    }

    public record Outer(Rec inner, @BsonProperty("io") IdLast idLast) {
    }

    public record Containers(List<IdLast> list, Map<String, IdLast> map) {
    }

    public static class LongIdBean {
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

    public static class Nest {
        private Bean bean;
        private LongIdBean longIdBean;
        private IdLast idLast;
        private UnderscoreId underscoreId;
        private IdAndProperty idAndProperty;
        private Outer outer;
        private Containers containers;
        private IdLast missingId;

        public Bean getBean() {
            return bean;
        }

        public void setBean(final Bean bean) {
            this.bean = bean;
        }

        public LongIdBean getLongIdBean() {
            return longIdBean;
        }

        public void setLongIdBean(final LongIdBean longIdBean) {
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

        public Outer getOuter() {
            return outer;
        }

        public void setOuter(final Outer outer) {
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

    /** Edge components (id last, a component named _id, @BsonId with @BsonProperty, a null id, records in records and containers). */
    @Test
    void toBSONObjectAndToDBObject_edgeRecordsEncodeAsToDocument() {
        final Nest nest = new Nest();
        final Bean bean = new Bean();
        bean.setId(HEX);
        bean.setRec(new Rec("r", 1));
        nest.setBean(bean);
        final LongIdBean longIdBean = new LongIdBean();
        longIdBean.setId(5L);
        longIdBean.setName("l");
        nest.setLongIdBean(longIdBean);
        nest.setIdLast(new IdLast("n", "k"));
        nest.setUnderscoreId(new UnderscoreId("n", "u"));
        nest.setIdAndProperty(new IdAndProperty("k", "n"));
        nest.setOuter(new Outer(new Rec("r", 1), new IdLast("n2", HEX)));
        nest.setContainers(new Containers(List.of(new IdLast("a", "b")), Map.of("m", new IdLast("c", "d"))));
        nest.setMissingId(new IdLast("only", null));

        final BsonDocument expected = new Document(MongoDBBase.toDocument(nest)).toBsonDocument(Document.class, MongoDBBase.codecRegistry);

        assertAll(() -> assertEquals(expected, new Document(MongoDBBase.toBSONObject(nest)).toBsonDocument(Document.class, MongoDBBase.codecRegistry)),
                () -> assertEquals(expected, new Document(MongoDBBase.toDBObject(nest)).toBsonDocument(Document.class, MongoDBBase.codecRegistry)),
                () -> assertEquals(List.of("_id", "name"), new ArrayList<>(expected.getDocument("idLast").keySet())),
                () -> assertEquals(List.of("_id", "name"), new ArrayList<>(expected.getDocument("underscoreId").keySet())),
                () -> assertEquals(List.of("_id", "name"), new ArrayList<>(expected.getDocument("idAndProperty").keySet())),
                () -> assertEquals(List.of("inner", "io"), new ArrayList<>(expected.getDocument("outer").keySet())),
                () -> assertEquals(List.of("name"), new ArrayList<>(expected.getDocument("missingId").keySet())));
    }

    // ---------------------------------------------------------------- single-value rows: beans and records still convert

    @Test
    void toList_beanAndRecordRowsStillConvert() {
        final Bean bean = new Bean();
        bean.setId("abc");
        final java.util.concurrent.atomic.AtomicBoolean flag = new java.util.concurrent.atomic.AtomicBoolean(true);

        assertAll(
                () -> assertEquals(List.of(Map.of("name", "r", "qty", 1)),
                        MongoDBBase.toList(MongoDBBaseFix1216cTest.iterable(List.of(new Rec("r", 1))), Map.class)),
                () -> assertEquals("abc", ((Map<?, ?>) MongoDBBase.toList(MongoDBBaseFix1216cTest.iterable(List.of(bean)), Map.class).get(0)).get("id")),
                // a single value with getters is the selected column's cell (it was read as a bean of its accessors)
                () -> assertEquals(flag,
                        MongoDBBase.extractData(List.of("v"), MongoDBBaseFix1216cTest.iterable(List.of(flag)), Map.class).getColumn("v").get(0)));
    }

    // ---------------------------------------------------------------- projection Javadoc: unfetched properties keep the new bean's values

    public static class Initialized {
        private String name;
        private String status = "active";
        private int count;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public String getStatus() {
            return status;
        }

        public void setStatus(final String status) {
            this.status = status;
        }

        public int getCount() {
            return count;
        }

        public void setCount(final int count) {
            this.count = count;
        }
    }

    @Test
    void toEntity_unfetchedPropertiesKeepTheNewEntitysValues() {
        final Initialized entity = MongoDBBase.toEntity(new Document("_id", new ObjectId(HEX)).append("name", "n"), Initialized.class);

        assertAll(() -> assertEquals("n", entity.getName()), () -> assertEquals("active", entity.getStatus()), () -> assertEquals(0, entity.getCount()));
    }
}
