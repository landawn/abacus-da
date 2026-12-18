package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import java.util.Map;

import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonDocumentWriter;
import org.bson.BsonDouble;
import org.bson.BsonInt32;
import org.bson.BsonNull;
import org.bson.Document;
import org.bson.codecs.DocumentCodec;
import org.bson.codecs.EncoderContext;
import org.junit.jupiter.api.Test;

import com.mongodb.client.model.Filters;

/** Independent verification of the 2026-12-16b MongoDBBase changes: nested-bean ids in toBSONObject/toDBObject and nested driver values in toJson. */
class MongoDBBaseVerify1216bTest {
    private static final String HEX = "5f1d7a8b9c0d1e2f3a4b5c6d";
    private static final String HEX2 = "5f1d7a8b9c0d1e2f3a4b5c6e";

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

    public static class Outer {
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

    private static String written(final Map<String, Object> map) {
        final BsonDocument holder = new BsonDocument();
        new DocumentCodec(MongoDBBase.codecRegistry).encode(new BsonDocumentWriter(holder), new Document(map), EncoderContext.builder().build());
        return holder.toJson();
    }

    /** A Long id stays "id"; ids two levels deep and an acronym (getID) id are written as _id, exactly (key order too) as toDocument is. */
    @Test
    void nestedIdsOfEveryShapeMatchToDocument() {
        final LongInner l = new LongInner();
        l.setId(7L);
        l.setName("l");
        final AcronymInner inner = new AcronymInner();
        inner.setID(HEX2);
        final Mid mid = new Mid();
        mid.setId(HEX);
        mid.setInner(inner);
        final Outer outer = new Outer();
        outer.setL(l);
        outer.setMid(mid);

        final String expected = written(MongoDBBase.toDocument(outer));

        assertAll(() -> assertEquals(expected, written(MongoDBBase.toBSONObject(outer).toMap())),
                () -> assertEquals(expected, written(MongoDBBase.toDBObject(outer))),
                () -> assertEquals(Map.of("id", 7L, "name", "l"), MongoDBBase.toDBObject(outer).get("l")));

        final Outer back = MongoDBBase.toEntity(new Document(MongoDBBase.toBSONObject(outer).toMap()), Outer.class);
        assertAll(() -> assertEquals(7L, back.getL().getId()), () -> assertEquals(HEX, back.getMid().getId()),
                () -> assertEquals(HEX2, back.getMid().getInner().getID()));
    }

    /** Driver values nested in lists and arrays inside a plain Document render as in a BsonDocument. */
    @Test
    void toJsonRendersDriverValuesInNestedContainers() {
        final Document doc = new Document("x", List.of(List.of(Filters.eq("a", 1)), new Object[] { new BsonInt32(5) }))
                .append("arr", new BsonArray(List.of(new BsonInt32(1), new BsonDouble(2.5))))
                .append("n", BsonNull.VALUE)
                .append("d", new Document("f", Filters.in("a", 1, 2)));

        assertEquals("{\"x\": [[{\"a\": 1}], [5]], \"arr\": [1, 2.5], \"n\": null, \"d\": {\"f\": {\"a\": {\"$in\": [1, 2]}}}}", MongoDBBase.toJson(doc));
    }
}
