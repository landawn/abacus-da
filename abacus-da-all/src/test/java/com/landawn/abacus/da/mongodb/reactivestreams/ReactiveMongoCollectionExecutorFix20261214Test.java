package com.landawn.abacus.da.mongodb.reactivestreams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.time.Duration;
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

import com.landawn.abacus.da.mongodb.MongoDBBase;
import com.landawn.abacus.da.mongodb.MongoLiveTestSupport;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.MutableBoolean;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.Triple;
import com.mongodb.client.MongoClient;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Sorts;
import com.mongodb.reactivestreams.client.MongoClients;

/**
 * A {@link TimeZone} row type (and a subclass of it) is a single value read from the stored zone id, as {@code MongoDBBase.readRow}
 * reads it, in the routing helpers of the reactive {@link MongoCollectionExecutor} and {@link MongoCollectionMapper}: one selected
 * field missing from a document emits nothing (never the document's {@code _id} read as a zone), a dotted selected field, group key
 * or distinct field emits the zone (not its parent document converted), and the Dataset column of a dotted field holds
 * {@code TimeZone} cells (not the stored {@code String}).
 */
public class ReactiveMongoCollectionExecutorFix20261214Test {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);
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
    private static boolean readAsOneValue(final Class<?> type) throws Exception {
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
     * The reactive executor's and mapper's single-value routing must classify every row type as {@code readRow} does (the mapper also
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
    }

    private static Set<String> idSet(final Collection<? extends TimeZone> zones) {
        final Set<String> result = new HashSet<>();

        for (final TimeZone zone : zones) {
            result.add(zone.getID());
        }

        return result;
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

    /** The reactive executor and a {@code TimeZone} mapper over one live collection. */
    private interface LiveCheck {
        void run(MongoCollectionExecutor executor, MongoCollectionMapper<TimeZone> mapper);
    }

    /**
     * Runs {@code check} against a live MongoDB (skipped when none is reachable) over a fresh collection holding
     * {@code {_id: "Europe/Paris", k: 1}} (lacks {@code tz}, and its {@code _id} names a zone),
     * {@code {_id: "x2", a: {tz: "Asia/Tokyo", b: "UTC"}, k: 2}} and
     * {@code {_id: "x3", tz: "America/New_York", a: {tz: "Europe/Berlin", b: "Asia/Tokyo"}, k: 3}}; the collection is dropped afterwards.
     */
    private static void withLiveCollection(final LiveCheck check) {
        try (MongoClient syncClient = MongoLiveTestSupport.documentsClient();
             com.mongodb.reactivestreams.client.MongoClient reactiveClient = MongoClients.create(MongoLiveTestSupport.clientSettings())) {
            final String name = "abacus_da_reactive_time_zone_row_" + UUID.randomUUID().toString().replace("-", "");
            final com.mongodb.client.MongoCollection<Document> syncColl = syncClient.getDatabase("test").getCollection(name);

            try {
                syncColl.insertMany(List.of(new Document("_id", "Europe/Paris").append("k", 1),
                        new Document("_id", "x2").append("a", new Document("tz", "Asia/Tokyo").append("b", "UTC")).append("k", 2),
                        new Document("_id", "x3").append("tz", "America/New_York")
                                .append("a", new Document("tz", "Europe/Berlin").append("b", "Asia/Tokyo"))
                                .append("k", 3)));

                // Through MongoDB, so the collection carries the framework codec registry (distinct decodes with it).
                final MongoCollectionExecutor executor = new MongoDB(reactiveClient.getDatabase("test")).collectionExecutor(name);

                check.run(executor, new MongoCollectionMapper<>(executor, TimeZone.class));
            } finally {
                syncColl.drop();
            }
        }
    }

    /**
     * One selected field missing from the document emits nothing. Earlier {@code findFirst(["tz"])} emitted the zone the {@code _id}
     * names, {@code list(["tz"])} failed on the next {@code _id} that names no zone, and a {@code SimpleTimeZone} target failed.
     */
    @Test
    public void timeZoneRowType_missingSelectedField_emitsNothing_notTheId_live() {
        withLiveCollection((executor, mapper) -> {
            assertNull(executor.findFirst(List.of("tz"), K1, TimeZone.class).block(TIMEOUT));
            assertNull(mapper.findFirst(List.of("tz"), K1).block(TIMEOUT));
            assertNull(executor.findFirst(List.of("tz"), K1, SimpleTimeZone.class).block(TIMEOUT));
            assertEquals(List.of(), executor.list(List.of("tz"), K1, TimeZone.class).collectList().block(TIMEOUT));
            assertEquals(List.of(), mapper.list(List.of("tz"), K1).collectList().block(TIMEOUT));
            assertEquals(Set.of("America/New_York"), idSet(executor.list(List.of("tz"), new Document(), TimeZone.class).collectList().block(TIMEOUT)));
            assertEquals(Set.of("America/New_York"), idSet(mapper.list(List.of("tz"), new Document()).collectList().block(TIMEOUT)));

            // A SimpleTimeZone target still rejects a stored zone.
            assertThrows(IllegalArgumentException.class, () -> executor.findFirst(List.of("tz"), Filters.eq("k", 3), SimpleTimeZone.class).block(TIMEOUT));
        });
    }

    /** A dotted selected field emits the zone. Earlier its parent document was converted ("Cannot convert an embedded document"). */
    @Test
    public void timeZoneRowType_dottedSelectedField_isTheZone_live() {
        withLiveCollection((executor, mapper) -> {
            final Set<String> nested = Set.of("Asia/Tokyo", "Europe/Berlin");

            assertEquals(nested, idSet(executor.list(List.of("a.tz"), HAS_A, TimeZone.class).collectList().block(TIMEOUT)));
            assertEquals(nested, idSet(mapper.list(List.of("a.tz"), HAS_A).collectList().block(TIMEOUT)));
        });
    }

    /**
     * A dotted group key or distinct field emits the zones (the null group of the document without {@code a} is not emitted).
     * Earlier the key was re-projected under {@code {a: {tz: key}}} and that document was converted.
     */
    @Test
    public void timeZoneRowType_dottedGroupKeyAndDistinctField_areTheZones_live() {
        withLiveCollection((executor, mapper) -> {
            final Set<String> nested = Set.of("Asia/Tokyo", "Europe/Berlin");

            assertEquals(nested, idSet(executor.groupBy("a.tz", TimeZone.class).collectList().block(TIMEOUT)));
            assertEquals(nested, idSet(executor.groupBy(List.of("a.tz"), TimeZone.class).collectList().block(TIMEOUT)));
            assertEquals(nested, idSet(mapper.groupBy("a.tz").collectList().block(TIMEOUT)));
            assertEquals(nested, idSet(mapper.groupBy(List.of("a.tz")).collectList().block(TIMEOUT)));

            assertEquals(Set.of("UTC", "Asia/Tokyo"), idSet(mapper.distinct("a.b").collectList().block(TIMEOUT)));
            // The executor's distinct decodes through the codec registry (unchanged).
            assertEquals(Set.of("UTC", "Asia/Tokyo"), idSet(executor.distinct("a.b", TimeZone.class).collectList().block(TIMEOUT)));
        });
    }

    /** The Dataset column of a dotted field holds {@code TimeZone} cells. Earlier it held the stored {@code String}. */
    @Test
    public void timeZoneRowType_datasetColumnOfDottedField_holdsTimeZones_live() {
        withLiveCollection((executor, mapper) -> {
            final Bson byId = Sorts.ascending("_id");

            assertZoneColumn(executor.query(List.of("a.tz"), HAS_A, byId, TimeZone.class).block(TIMEOUT), "Asia/Tokyo", "Europe/Berlin");
            assertZoneColumn(mapper.query(List.of("a.tz"), HAS_A, byId).block(TIMEOUT), "Asia/Tokyo", "Europe/Berlin");
            assertZoneColumn(executor.query(List.of("a.tz"), Filters.eq("k", 2), TimeZone.class).block(TIMEOUT), "Asia/Tokyo");
        });
    }
}
