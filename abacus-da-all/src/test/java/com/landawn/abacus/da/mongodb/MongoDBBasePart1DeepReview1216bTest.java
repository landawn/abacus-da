package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TimeZone;

import org.bson.BasicBSONObject;
import org.bson.BsonDocument;
import org.bson.BsonDocumentReader;
import org.bson.BsonDocumentWriter;
import org.bson.BsonInt32;
import org.bson.Document;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.DocumentCodec;
import org.bson.codecs.EncoderContext;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.util.Holder;
import com.mongodb.BasicDBObject;
import com.mongodb.client.model.Filters;

/**
 * Deep review 2026-12-16b, MongoDBBase lines 1-4500: nested bean ids of {@code toBSONObject}/{@code toDBObject}, driver BSON
 * values nested in a map rendered by {@code toJson}, and a single embedded document stored for a collection of wrapped beans.
 */
public class MongoDBBasePart1DeepReview1216bTest {

    private static final String HEX = "507f1f77bcf86cd799439011";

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

    public static class Dated {
        private LocalDate day;

        public LocalDate getDay() {
            return day;
        }

        public void setDay(final LocalDate day) {
            this.day = day;
        }
    }

    public static class WrappedBeans {
        private List<Optional<Dated>> optionals;
        private List<Holder<Dated>> holders;

        public List<Optional<Dated>> getOptionals() {
            return optionals;
        }

        public void setOptionals(final List<Optional<Dated>> optionals) {
            this.optionals = optionals;
        }

        public List<Holder<Dated>> getHolders() {
            return holders;
        }

        public void setHolders(final List<Holder<Dated>> holders) {
            this.holders = holders;
        }
    }

    /** The document the codec registry writes for {@code value}, decoded back into plain Java values. */
    private static Document written(final Document value) {
        final BsonDocument holder = new BsonDocument();
        MongoDBBase.codecRegistry.get(Document.class).encode(new BsonDocumentWriter(holder), value, EncoderContext.builder().build());

        return new DocumentCodec(MongoDBBase.codecRegistry).decode(new BsonDocumentReader(holder), DecoderContext.builder().build());
    }

    // ---- toBSONObject / toDBObject: a nested bean's id is written as _id, as toDocument (through the codec) writes it

    @Test
    public void testNestedBeanIdWrittenAsObjectIdLikeToDocument() {
        final Inner inner = new Inner();
        inner.setId(HEX);
        inner.setName("n");
        final Outer outer = new Outer();
        outer.setInner(inner);

        final Document expected = (Document) written(MongoDBBase.toDocument(outer)).get("inner");
        final Map<?, ?> bson = (Map<?, ?>) MongoDBBase.toBSONObject(outer).get("inner");
        final Map<?, ?> db = (Map<?, ?>) MongoDBBase.toDBObject(outer).get("inner");

        assertAll(() -> assertEquals(new ObjectId(HEX), expected.get("_id")), () -> assertEquals(List.of("name", "_id"), new ArrayList<>(expected.keySet())),
                () -> assertEquals(new HashMap<>(expected), new HashMap<>(bson)),
                () -> assertEquals(List.copyOf(expected.keySet()), new ArrayList<>(bson.keySet())), () -> assertFalse(bson.containsKey("id")),
                () -> assertEquals(new HashMap<>(expected), new HashMap<>(db)), () -> assertFalse(db.containsKey("id")));

        // and the map still reads back as the bean
        assertEquals(HEX, MongoDBBase.toEntity(new Document(MongoDBBase.toBSONObject(outer).toMap()), Outer.class).getInner().getId());
    }

    @Test
    public void testNestedBeanNonHexIdKeptAsStringUnderId() {
        final Inner inner = new Inner();
        inner.setId("plain");
        final Outer outer = new Outer();
        outer.setInner(inner);

        assertEquals(Map.of("_id", "plain"), MongoDBBase.toDBObject(outer).get("inner"));
    }

    @Test
    public void testNestedRecordKeepsItsIdComponentName() {
        final Outer outer = new Outer();
        outer.setRec(new InnerRecord(HEX, "r"));

        final Document expected = (Document) written(MongoDBBase.toDocument(outer)).get("rec");
        final Map<?, ?> bson = (Map<?, ?>) MongoDBBase.toBSONObject(outer).get("rec");

        assertAll(() -> assertEquals(HEX, expected.get("id")), () -> assertEquals(HEX, bson.get("id")), () -> assertFalse(bson.containsKey("_id")));
    }

    // ---- toJson: a driver BSON value nested in a Map

    @Test
    public void testToJsonRendersDriverFilterNestedInDocument() {
        final Document doc = new Document("$or", List.of(Filters.eq("a", 1), Filters.gt("b", 2)));

        assertEquals("{\"$or\": [{\"a\": 1}, {\"b\": {\"$gt\": 2}}]}", MongoDBBase.toJson(doc));
        assertEquals(MongoDBBase.toJson(Filters.or(Filters.eq("a", 1), Filters.gt("b", 2))), MongoDBBase.toJson(doc));
    }

    @Test
    public void testToJsonRendersBsonValueNestedInDocumentAsInBsonDocument() {
        final Document doc = new Document("x", new BsonDocument("a", new BsonInt32(1))).append("n", new BsonInt32(2));

        assertAll(() -> assertEquals("{\"x\": {\"a\": 1}, \"n\": 2}", MongoDBBase.toJson(doc)),
                () -> assertEquals(MongoDBBase.toJson(new BsonDocument("x", new BsonDocument("a", new BsonInt32(1))).append("n", new BsonInt32(2))),
                        MongoDBBase.toJson(doc)));
    }

    @Test
    public void testToJsonOfLegacyObjectsRendersNestedDriverValues() {
        final BasicDBObject db = new BasicDBObject("f", Filters.eq("a", 1)).append("v", new BsonInt32(3));
        final BasicBSONObject bson = new BasicBSONObject("f", List.of(Filters.eq("a", 1)));

        assertAll(() -> assertEquals("{\"f\": {\"a\": 1}, \"v\": 3}", MongoDBBase.toJson(db)),
                () -> assertEquals("{\"f\": [{\"a\": 1}]}", MongoDBBase.toJson((org.bson.BSONObject) bson)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toJson((BasicDBObject) null)));
    }

    @Test
    public void testToJsonOfPlainDocumentUnchanged() {
        final Document doc = new Document("b", new byte[] { 1, 2 }).append("_id", new ObjectId(HEX)).append("d", new Date(0)).append("l", List.of(1, "x"));

        assertEquals("{\"b\": [1, 2], \"_id\": \"" + HEX + "\", \"d\": 0, \"l\": [1, \"x\"]}", MongoDBBase.toJson(doc));
    }

    @Test
    public void testToJsonOfCyclicDocumentWithNestedFilterStillRejected() {
        final Document doc = new Document("f", Filters.eq("a", 1));
        doc.put("self", doc);

        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(doc));
    }

    // ---- a single embedded document stored for a collection of wrapped beans is its one element, read in UTC

    @Test
    public void testSingleDocumentForListOfWrappedBeansReadAsElement() {
        final TimeZone saved = TimeZone.getDefault();

        try {
            TimeZone.setDefault(TimeZone.getTimeZone("America/Los_Angeles"));

            final Document dated = new Document("day", new Date(0));
            final WrappedBeans single = MongoDBBase.toEntity(new Document("optionals", dated).append("holders", dated), WrappedBeans.class);
            final WrappedBeans array = MongoDBBase.toEntity(new Document("optionals", List.of(dated)).append("holders", List.of(dated)), WrappedBeans.class);
            final LocalDate epochDay = LocalDate.of(1970, 1, 1);

            assertAll(() -> assertEquals(epochDay, array.getOptionals().get(0).orElseThrow().getDay()),
                    () -> assertEquals(epochDay, single.getOptionals().get(0).orElseThrow().getDay()), () -> assertEquals(1, single.getOptionals().size()),
                    () -> assertEquals(epochDay, array.getHolders().get(0).value().getDay()),
                    () -> assertEquals(epochDay, single.getHolders().get(0).value().getDay()), () -> assertTrue(single.getHolders().size() == 1));
        } finally {
            TimeZone.setDefault(saved);
        }
    }
}
