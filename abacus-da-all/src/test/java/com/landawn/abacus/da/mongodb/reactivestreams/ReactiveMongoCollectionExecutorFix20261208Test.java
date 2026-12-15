package com.landawn.abacus.da.mongodb.reactivestreams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;
import java.util.UUID;
import java.util.function.Consumer;

import org.bson.BsonString;
import org.bson.Document;
import org.bson.codecs.configuration.CodecConfigurationException;
import org.bson.conversions.Bson;
import org.bson.types.Binary;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.reactivestreams.Subscriber;

import com.landawn.abacus.da.mongodb.MongoLiveTestSupport;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.MutableBoolean;
import com.landawn.abacus.util.MutableInt;
import com.landawn.abacus.util.Pair;
import com.landawn.abacus.util.Triple;
import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;
import com.mongodb.reactivestreams.client.FindPublisher;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import com.mongodb.reactivestreams.client.MongoCollection;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Pins the reactive Dataset {@code query} overloads (and the reactive mapper) for a single-value row type, the per-subscriber
 * error of a duplicated selected name, which {@code groupByAndCount(Collection, Class)} validation wins, and when a value with
 * no BSON codec fails (at call time for a driver-built expression, through the publisher for a {@link Document}).
 */
public class ReactiveMongoCollectionExecutorFix20261208Test {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final Document FILTER = new Document();
    private static final Bson PROJECTION = new Document("v", 1).append("_id", 0);

    private static final class Fixture {
        final MongoCollection<Document> collection;
        final MongoCollectionExecutor executor;

        @SuppressWarnings("unchecked")
        Fixture(final List<Document> rows) {
            final org.mockito.MockSettings lenient = org.mockito.Mockito.withSettings().strictness(org.mockito.quality.Strictness.LENIENT);
            collection = mock(MongoCollection.class, lenient);
            final FindPublisher<Document> find = mock(FindPublisher.class, lenient);
            when(collection.find(any(Bson.class))).thenReturn(find);
            when(find.projection(any())).thenReturn(find);
            when(find.sort(any())).thenReturn(find);
            when(find.skip(anyInt())).thenReturn(find);
            when(find.limit(anyInt())).thenReturn(find);
            doAnswer(invocation -> {
                Flux.fromIterable(rows).subscribe((Subscriber<? super Document>) invocation.getArgument(0));
                return null;
            }).when(find).subscribe(any());
            executor = new MongoCollectionExecutor(collection);
        }
    }

    private record Case(Class<?> rowType, Object stored, Consumer<Object> cellCheck) {
    }

    private static List<Case> cases() {
        final Binary binary = new Binary(new byte[] { 1, 2 });

        return List.of(new Case(Holder.class, "x", cell -> assertEquals("x", ((Holder<?>) cell).value())),
                new Case(MutableBoolean.class, true, cell -> assertTrue(((MutableBoolean) cell).value())),
                new Case(Triple.class, List.of(1, 2, 3), cell -> assertEquals(Triple.of(1, 2, 3), cell)),
                new Case(Binary.class, binary, cell -> assertEquals(binary, cell)),
                new Case(BsonString.class, "s", cell -> assertEquals(new BsonString("s"), cell)),
                new Case(GregorianCalendar.class, new Date(86_400_000L), cell -> {
                    final GregorianCalendar calendar = (GregorianCalendar) cell;
                    assertEquals(86_400_000L, calendar.getTimeInMillis());
                    assertEquals("UTC", calendar.getTimeZone().getID());
                }), new Case(ByteBuffer.class, new Binary(new byte[] { 1, 2, 3 }), cell -> assertEquals(ByteBuffer.wrap(new byte[] { 1, 2, 3 }), cell)),
                new Case(TimeZone.class, "Asia/Tokyo", cell -> assertEquals("Asia/Tokyo", ((TimeZone) cell).getID())));
    }

    private static void assertSingleColumn(final Case c, final String column, final Dataset dataset) {
        assertEquals(List.of(column), dataset.columnNames(), c.rowType().getName());
        assertEquals(1, dataset.size(), c.rowType().getName());
        assertInstanceOf(c.rowType(), dataset.get(0, 0), c.rowType().getName());
        c.cellCheck().accept(dataset.get(0, 0));
    }

    private static void assertIae(final String expectedPart, final Executable call) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, call);
        assertTrue(e.getMessage().contains(expectedPart), e.getMessage());
    }

    /**
     * The {@code Bson}-projection overloads (and the mapper) fill the column named after the one projected field; on
     * abacus-common 8.3.5 before the fix Holder/MutableBoolean/Triple signalled "Unsupported row type" and GregorianCalendar /
     * ByteBuffer were rejected. One selected field reads that field the same way.
     */
    @Test
    public void query_singleValueRowType_namesTheColumnAfterTheField() {
        for (final Case c : cases()) {
            final List<Document> projected = List.of(new Document("v", c.stored()));
            final List<Document> stored = List.of(new Document("_id", 1).append("v", c.stored()));

            assertSingleColumn(c, "v", new Fixture(projected).executor.query(PROJECTION, FILTER, null, c.rowType()).block(TIMEOUT));
            assertSingleColumn(c, "v", new Fixture(projected).executor.query(PROJECTION, FILTER, null, 0, 10, c.rowType()).block(TIMEOUT));
            assertSingleColumn(c, "v",
                    new MongoCollectionMapper<>(new Fixture(projected).executor, c.rowType()).query(PROJECTION, FILTER, null).block(TIMEOUT));
            assertSingleColumn(c, "v", new Fixture(stored).executor.query(List.of("v"), FILTER, c.rowType()).block(TIMEOUT));
            assertSingleColumn(c, "v", new Fixture(stored).executor.query(List.of("v"), FILTER, null, 0, 10, c.rowType()).block(TIMEOUT));
        }
    }

    /**
     * Without a projection or selected names a stored document carries {@code _id}, so the publisher signals the documented
     * "a scalar row needs exactly one column"; two selected fields signal "multiple non-_id fields". An {@code _id}-only
     * document is read through the column {@code _id}.
     */
    @Test
    public void query_singleValueRowType_rejectsDocumentsWithMoreThanOneField() {
        for (final Case c : cases()) {
            final List<Document> stored = List.of(new Document("_id", 1).append("v", c.stored()));

            assertIae("against the columns [_id, v]: a scalar row needs exactly one column",
                    () -> new Fixture(stored).executor.query(FILTER, c.rowType()).block(TIMEOUT));
            assertIae("against the columns [_id, v]: a scalar row needs exactly one column",
                    () -> new Fixture(stored).executor.query(FILTER, 0, 10, c.rowType()).block(TIMEOUT));
            assertIae("against the columns [_id, v]: a scalar row needs exactly one column",
                    () -> new Fixture(stored).executor.query(List.of(), FILTER, c.rowType()).block(TIMEOUT));
            assertIae("against the columns [_id, v]: a scalar row needs exactly one column",
                    () -> new MongoCollectionMapper<>(new Fixture(stored).executor, c.rowType()).query(FILTER).block(TIMEOUT));
            assertIae("Cannot convert document with multiple non-_id fields to single-value type",
                    () -> new Fixture(stored).executor.query(List.of("v", "w"), FILTER, c.rowType()).block(TIMEOUT));
            assertIae("Cannot convert document with multiple non-_id fields to single-value type",
                    () -> new Fixture(List.of(new Document("v", c.stored()).append("w", c.stored()))).executor
                            .query(new Document("_id", 0), FILTER, null, c.rowType())
                            .block(TIMEOUT));
        }

        final Dataset idOnly = new Fixture(List.of(new Document("_id", 7))).executor.query(FILTER, Holder.class).block(TIMEOUT);
        assertEquals(List.of("_id"), idOnly.columnNames());
        assertEquals(7, ((Holder<?>) idOnly.get(0, 0)).value());
    }

    /** {@code MutableInt} and {@code Pair} are rejected at call time, before any publisher is built. */
    @Test
    public void query_unsupportedRowType_rejectedAtCallTime() {
        for (final Class<?> rowType : List.<Class<?>> of(MutableInt.class, Pair.class)) {
            final Fixture fixture = new Fixture(List.of(new Document("_id", 1).append("v", 5)));

            assertIae("The target class must be an entity class", () -> fixture.executor.query(FILTER, rowType));
            assertIae("The target class must be an entity class", () -> fixture.executor.query(PROJECTION, FILTER, null, rowType));
            assertIae("The target class must be an entity class", () -> fixture.executor.query(List.of("v"), FILTER, rowType));
            verify(fixture.collection, never()).find(any(Bson.class));
        }
    }

    /**
     * A duplicated selected name signals a NEW exception to every subscription. Before the fix one instance, created when the
     * Mono was assembled, was shared, so each {@code block()} added another suppressed "#block terminated with an error" to it.
     */
    @Test
    public void query_duplicatedNames_signalsAFreshExceptionPerSubscription() {
        final Mono<Dataset> mono = new Fixture(List.of(new Document("a", 1))).executor.query(List.of("a", "a"), FILTER, Map.class);

        final IllegalArgumentException first = assertThrows(IllegalArgumentException.class, () -> mono.block(TIMEOUT));
        final IllegalArgumentException second = assertThrows(IllegalArgumentException.class, () -> mono.block(TIMEOUT));

        assertNotSame(first, second);
        assertTrue(second.getMessage().contains("Duplicated column names found in: [a, a]"), second.getMessage());
        assertTrue(second.getSuppressed().length <= 1, "suppressed: " + List.of(second.getSuppressed()));
        assertEquals(first.getSuppressed().length, second.getSuppressed().length);
    }

    /**
     * {@code groupByAndCount(Collection, Class)} validates each name in order, its path syntax first: for {@code ["a..b", "count"]}
     * and {@code ["count..x"]} the path error wins over the count-column conflict; for {@code ["count", "a..b"]} the earlier
     * name's conflict wins. Thrown at call time; no aggregate is built.
     */
    @Test
    public void groupByAndCount_pathSyntaxIsCheckedBeforeTheCountColumn() {
        final Fixture fixture = new Fixture(List.of());

        for (final List<String> names : List.of(List.of("a..b", "count"), List.of("count..x"))) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> fixture.executor.groupByAndCount(names, Map.class));
            assertFalse(e.getMessage().contains("conflicts with the count column"), e.getMessage());
            assertThrows(IllegalArgumentException.class, () -> new MongoCollectionMapper<>(fixture.executor, Map.class).groupByAndCount(names));
        }

        assertIae("Group field name 'count' conflicts with the count column", () -> fixture.executor.groupByAndCount(List.of("count", "a..b"), Map.class));
        verify(fixture.collection, never()).aggregate(anyList());
    }

    /**
     * A driver-built expression ({@code Filters.eq}, {@code Updates.set}) holding a value with no codec (a UUID, since no UUID
     * representation is configured) is encoded while the driver builds the operation, so the call throws; the same value in a
     * {@link Document} is encoded only after subscription, so the call returns a publisher. No server is needed for this.
     */
    @Test
    public void codecFailure_driverBuiltExpressionThrowsAtCallTime_documentDoesNot() {
        final MongoClientSettings settings = MongoClientSettings.builder()
                .applyConnectionString(new ConnectionString("mongodb://localhost:1/?serverSelectionTimeoutMS=200&connectTimeoutMS=200"))
                .build();

        try (MongoClient client = MongoClients.create(settings)) {
            final MongoCollectionExecutor ex = new MongoDB(client.getDatabase("test")).collectionExecutor("codec_timing");
            final UUID uuid = UUID.randomUUID();

            assertThrows(CodecConfigurationException.class, () -> ex.count(Filters.eq("u", uuid)));
            assertThrows(CodecConfigurationException.class, () -> ex.exists(Filters.eq("u", uuid)));
            assertThrows(CodecConfigurationException.class, () -> ex.deleteMany(Filters.eq("u", uuid)));
            assertThrows(CodecConfigurationException.class, () -> ex.updateOne(Filters.eq("a", 1), Updates.set("u", uuid)));

            assertNotNull(ex.count(new Document("u", uuid)));
            assertNotNull(ex.exists(new Document("u", uuid)));
            assertNotNull(ex.insertOne(new Document("u", uuid)));
            assertNotNull(ex.updateOne(Filters.eq("a", 1), new Document("u", uuid)));
            assertNotNull(ex.bulkInsert(List.of(new Document("u", uuid))));
        }
    }

    /**
     * Against a live MongoDB (skipped when none is reachable): a value with no codec inside a {@link Document} argument is
     * signalled through the publisher as a {@link CodecConfigurationException} once subscribed.
     */
    @Test
    public void codecFailure_documentValueIsSignalledThroughThePublisher() {
        try (com.mongodb.client.MongoClient syncClient = MongoLiveTestSupport.documentsClient();
             MongoClient client = MongoClients.create(MongoLiveTestSupport.clientSettings())) {
            final String name = "abacus_da_reactive_codec_timing_" + UUID.randomUUID().toString().replace("-", "");
            final MongoCollectionExecutor ex = new MongoDB(client.getDatabase("test")).collectionExecutor(name);
            final UUID uuid = UUID.randomUUID();

            try {
                assertThrows(CodecConfigurationException.class, () -> ex.count(new Document("u", uuid)).block(TIMEOUT));
                assertThrows(CodecConfigurationException.class, () -> ex.insertOne(new Document("u", uuid)).block(TIMEOUT));
                assertThrows(CodecConfigurationException.class, () -> ex.updateOne(Filters.eq("a", 1), new Document("u", uuid)).block(TIMEOUT));
                assertThrows(CodecConfigurationException.class, () -> ex.bulkInsert(List.of(new Document("u", uuid))).block(TIMEOUT));
                assertThrows(CodecConfigurationException.class, () -> ex.list(new Document("u", uuid)).collectList().block(TIMEOUT));
            } finally {
                syncClient.getDatabase("test").getCollection(name).drop();
            }
        }
    }
}
