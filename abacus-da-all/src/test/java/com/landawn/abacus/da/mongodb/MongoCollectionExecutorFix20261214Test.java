package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SimpleTimeZone;
import java.util.TimeZone;
import java.util.UUID;

import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.RawBsonDocument;
import org.bson.conversions.Bson;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.bson.types.Symbol;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.MutableBoolean;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.Triple;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Sorts;

/**
 * A {@link TimeZone} row type (and a subclass of it) is a single value read from the stored zone id, as {@code MongoDBBase.readRow}
 * reads it, in every routing helper of {@link MongoCollectionExecutor} (so of {@link AsyncMongoCollectionExecutor} as well) and of
 * {@link MongoCollectionMapper}: one selected field missing from a document gives no value (never the document's {@code _id} read as
 * a zone), a dotted selected field, group key or distinct field gives the zone (not its parent document converted), and the Dataset
 * column of a dotted field holds {@code TimeZone} cells (not the stored {@code String}).
 */
public class MongoCollectionExecutorFix20261214Test {

    private static final Bson K1 = Filters.eq("k", 1);
    private static final Bson HAS_A = Filters.exists("a");

    /** A bean row type, read field by field. */
    public static class Item {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    private static final List<Class<?>> TYPES = Arrays.asList(String.class, int.class, Integer.class, boolean.class, Date.class, byte[].class, ObjectId.class,
            Decimal128.class, Binary.class, Code.class, Symbol.class, BsonString.class, BsonInt32.class, BsonValue.class, BsonArray.class, BsonDocument.class,
            RawBsonDocument.class, Document.class, Map.class, Object.class, Bson.class, Object[].class, String[].class, List.class, Holder.class,
            MutableBoolean.class, Triple.class, GregorianCalendar.class, ByteBuffer.class, TimeZone.class, SimpleTimeZone.class, Item.class);

    /**
     * The row types {@code MongoDBBase.readRow} reads as one value: neither an object array, a collection, a map nor a bean row type
     * (its {@code isBeanRowType} excludes the BSON value classes and {@code TimeZone} with its subclasses).
     */
    static boolean readAsOneValue(final Class<?> type) throws Exception {
        final Method isBeanRowType = MongoDBBase.class.getDeclaredMethod("isBeanRowType", Class.class);
        isBeanRowType.setAccessible(true);
        final Type<?> t = N.typeOf(type);

        return !(t.isObjectArray() || t.isCollection() || t.isMap() || (Boolean) isBeanRowType.invoke(null, type));
    }

    private static boolean invokeRule(final Class<?> owner, final String name, final Class<?> type) throws Exception {
        final Method rule = owner.getDeclaredMethod(name, Class.class);
        rule.setAccessible(true);

        return (Boolean) rule.invoke(null, type);
    }

    /**
     * The executor's and the mapper's single-value routing must classify every row type as {@code readRow} does (the mapper also
     * excludes types that can hold a {@code Document}). Earlier both classified {@code TimeZone} and {@code SimpleTimeZone} as beans.
     */
    @Test
    public void singleValueRoutingMatchesTheReadRowRule() throws Exception {
        for (final Class<?> type : TYPES) {
            final boolean oneValue = readAsOneValue(type);

            assertEquals(oneValue, invokeRule(MongoCollectionExecutor.class, "isSingleValueType", type), type::getName);
            assertEquals(!type.isAssignableFrom(Document.class) && oneValue, invokeRule(MongoCollectionMapper.class, "isSingleValueRowType", type),
                    type::getName);
        }

        assertTrue(invokeRule(MongoCollectionExecutor.class, "isSingleValueType", TimeZone.class));
        assertTrue(invokeRule(MongoCollectionExecutor.class, "isSingleValueType", SimpleTimeZone.class));
        assertTrue(invokeRule(MongoCollectionMapper.class, "isSingleValueRowType", TimeZone.class));
        assertTrue(invokeRule(MongoCollectionMapper.class, "isSingleValueRowType", SimpleTimeZone.class));
        assertFalse(invokeRule(MongoCollectionExecutor.class, "isSingleValueType", Item.class));
    }

    private static List<String> ids(final Collection<? extends TimeZone> zones) {
        final List<String> result = new ArrayList<>(zones.size());

        for (final TimeZone zone : zones) {
            result.add(zone == null ? null : zone.getID());
        }

        return result;
    }

    private static Set<String> idSet(final Collection<? extends TimeZone> zones) {
        return new HashSet<>(ids(zones));
    }

    private static void assertZoneColumn(final Dataset dataset, final String... expectedIds) {
        assertEquals(List.of("a.tz"), dataset.columnNames());
        assertEquals(expectedIds.length, dataset.size());

        for (int i = 0; i < expectedIds.length; i++) {
            final Object cell = dataset.get(i, 0);
            assertInstanceOf(TimeZone.class, cell, String.valueOf(cell));
            assertEquals(expectedIds[i], ((TimeZone) cell).getID());
        }
    }

    /** The executor, its async twin and a {@code TimeZone} mapper over one live collection. */
    private interface LiveCheck {
        void run(MongoCollectionExecutor executor, AsyncMongoCollectionExecutor async, MongoCollectionMapper<TimeZone> mapper) throws Exception;
    }

    /**
     * Runs {@code check} against a live MongoDB (skipped when none is reachable) over a fresh collection holding
     * {@code {_id: "Europe/Paris", k: 1}} (lacks {@code tz}, and its {@code _id} names a zone),
     * {@code {_id: "x2", a: {tz: "Asia/Tokyo", b: "UTC"}, k: 2}} and
     * {@code {_id: "x3", tz: "America/New_York", a: {tz: "Europe/Berlin", b: "Asia/Tokyo"}, k: 3}}; the collection is dropped afterwards.
     */
    private static void withLiveCollection(final LiveCheck check) throws Exception {
        try (MongoClient client = MongoLiveTestSupport.documentsClient()) {
            final MongoCollection<Document> coll = client.getDatabase("test")
                    .getCollection("abacus_da_time_zone_row_" + UUID.randomUUID().toString().replace("-", ""));

            try {
                coll.insertMany(List.of(new Document("_id", "Europe/Paris").append("k", 1),
                        new Document("_id", "x2").append("a", new Document("tz", "Asia/Tokyo").append("b", "UTC")).append("k", 2),
                        new Document("_id", "x3").append("tz", "America/New_York")
                                .append("a", new Document("tz", "Europe/Berlin").append("b", "Asia/Tokyo"))
                                .append("k", 3)));

                // Through MongoDB, so the collection carries the framework codec registry (distinct decodes with it).
                final MongoCollectionExecutor executor = new MongoDB(client.getDatabase("test")).collectionExecutor(coll.getNamespace().getCollectionName());

                check.run(executor, executor.async(), new MongoCollectionMapper<>(executor, TimeZone.class));
            } finally {
                coll.drop();
            }
        }
    }

    /**
     * One selected field missing from the document gives no value. Earlier {@code findFirst(["tz"])} returned the zone the
     * {@code _id} names, {@code list(["tz"])} / {@code stream(["tz"])} a list holding it, and a {@code SimpleTimeZone} target failed.
     */
    @Test
    public void timeZoneRowType_missingSelectedField_isNoValue_notTheId_live() throws Exception {
        withLiveCollection((executor, async, mapper) -> {
            assertFalse(executor.findFirst(List.of("tz"), K1, TimeZone.class).isPresent());
            assertFalse(async.findFirst(List.of("tz"), K1, TimeZone.class).get().isPresent());
            assertFalse(mapper.findFirst(List.of("tz"), K1).isPresent());
            assertFalse(executor.findFirst(List.of("tz"), K1, SimpleTimeZone.class).isPresent());
            // A null element, as for String.
            assertEquals(Arrays.asList((String) null), ids(executor.list(List.of("tz"), K1, TimeZone.class)));
            assertEquals(Arrays.asList((String) null), ids(async.list(List.of("tz"), K1, TimeZone.class).get()));
            assertEquals(Arrays.asList((String) null), ids(mapper.list(List.of("tz"), K1)));
            assertEquals(Arrays.asList((String) null), ids(executor.stream(List.of("tz"), K1, TimeZone.class).toList()));

            // A present field is still read, and a SimpleTimeZone target still rejects a stored zone.
            assertEquals("America/New_York", executor.findFirst(List.of("tz"), Filters.eq("k", 3), TimeZone.class).get().getID());
            assertThrows(IllegalArgumentException.class, () -> executor.findFirst(List.of("tz"), Filters.eq("k", 3), SimpleTimeZone.class));
        });
    }

    /** A dotted selected field gives the zone. Earlier its parent document was converted ("Cannot convert an embedded document"). */
    @Test
    public void timeZoneRowType_dottedSelectedField_isTheZone_live() throws Exception {
        withLiveCollection((executor, async, mapper) -> {
            final Set<String> nested = Set.of("Asia/Tokyo", "Europe/Berlin");

            assertEquals(nested, idSet(executor.list(List.of("a.tz"), HAS_A, TimeZone.class)));
            assertEquals(nested, idSet(async.list(List.of("a.tz"), HAS_A, TimeZone.class).get()));
            assertEquals(nested, idSet(mapper.list(List.of("a.tz"), HAS_A)));
            assertEquals(nested, idSet(executor.stream(List.of("a.tz"), HAS_A, TimeZone.class).toList()));
        });
    }

    /**
     * A dotted group key or distinct field gives the zones (the document without {@code a} forms the null group, a {@code null}
     * element as for String). Earlier the key was re-projected under {@code {a: {tz: key}}} and that document was converted.
     */
    @Test
    public void timeZoneRowType_dottedGroupKeyAndDistinctField_areTheZones_live() throws Exception {
        withLiveCollection((executor, async, mapper) -> {
            final Set<String> groups = new HashSet<>(Arrays.asList("Asia/Tokyo", "Europe/Berlin", null));

            assertEquals(groups, idSet(executor.groupBy("a.tz", TimeZone.class).toList()));
            assertEquals(groups, idSet(executor.groupBy(List.of("a.tz"), TimeZone.class).toList()));
            assertEquals(groups, idSet(async.groupBy("a.tz", TimeZone.class).get().toList()));
            assertEquals(groups, idSet(mapper.groupBy("a.tz").toList()));
            assertEquals(groups, idSet(mapper.groupBy(List.of("a.tz")).toList()));

            assertEquals(new HashSet<>(Arrays.asList("UTC", "Asia/Tokyo", null)), idSet(mapper.distinct("a.b").toList()));
            // The executor's distinct decodes through the codec registry (unchanged).
            assertEquals(Set.of("UTC", "Asia/Tokyo"), idSet(executor.distinct("a.b", TimeZone.class).toList()));
        });
    }

    /** The Dataset column of a dotted field holds {@code TimeZone} cells. Earlier it held the stored {@code String}. */
    @Test
    public void timeZoneRowType_datasetColumnOfDottedField_holdsTimeZones_live() throws Exception {
        withLiveCollection((executor, async, mapper) -> {
            final Bson byId = Sorts.ascending("_id");

            assertZoneColumn(executor.query(List.of("a.tz"), HAS_A, byId, TimeZone.class), "Asia/Tokyo", "Europe/Berlin");
            assertZoneColumn(async.query(List.of("a.tz"), HAS_A, byId, TimeZone.class).get(), "Asia/Tokyo", "Europe/Berlin");
            assertZoneColumn(mapper.query(List.of("a.tz"), HAS_A, byId), "Asia/Tokyo", "Europe/Berlin");
            assertZoneColumn(executor.query(List.of("a.tz"), Filters.eq("k", 2), TimeZone.class), "Asia/Tokyo");
        });
    }
}
