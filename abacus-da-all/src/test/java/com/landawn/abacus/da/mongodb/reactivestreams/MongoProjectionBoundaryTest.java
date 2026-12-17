package com.landawn.abacus.da.mongodb.reactivestreams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.Binary;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Subscriber;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.util.Dataset;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

class MongoProjectionBoundaryTest extends MongoCollectionExecutorTestSupport {
    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    @Test
    void eachSubscriptionReadsCellsAsRowsArriveAndOwnsItsResult() {
        final Binary first = new Binary(new byte[] { 1 });
        final Binary last = new Binary(new byte[] { 2 });
        // Reuse one document to ensure the previous row's value has already been extracted before the next signal.
        final Flux<Document> rows = Flux.defer(() -> {
            final Document row = new Document("_id", 17);
            return Flux.range(0, 3).map(index -> {
                row.put("a", index == 1 ? null : new Document("b", index == 0 ? first : last));
                return row;
            });
        });

        final Mono<Dataset> result = projectedColumn(rows);
        final Dataset one = result.block(TIMEOUT);
        assertEquals(Arrays.asList(first, null, last), one.getColumn("a.b"));
        one.set(0, 0, null);
        assertEquals(Arrays.asList(first, null, last), result.block(TIMEOUT).getColumn("a.b"));
    }

    @Test
    void driverFailuresStillTakePrecedenceOverConversionErrors() {
        final Document invalid = new Document("a", new Document("b", new ObjectId()));
        final IllegalStateException failure = new IllegalStateException("fetch failed");
        final Mono<Dataset> result = projectedColumn(Flux.concat(Flux.just(invalid), Flux.error(failure)));

        StepVerifier.create(result).expectErrorMatches(error -> error == failure).verify(TIMEOUT);
    }

    @Test
    void retryStartsWithFreshColumnsAfterAnEmbeddedPathFails() {
        final Document filter = new Document();
        final AtomicInteger subscriptions = new AtomicInteger();
        final Binary binary = new Binary(new byte[] { 7 });
        final Document valid = new Document("a", new Document("b", binary));
        // The first read has already accumulated one row when the malformed parent arrives.
        stubRows(filter, Flux.defer(() -> subscriptions.getAndIncrement() % 2 == 0 ? Flux.just(valid, new Document("a", 42)) : Flux.just(valid)));
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);

        for (final Class<?> type : List.of(Document.class, Map.class, Binary.class)) {
            final Mono<Dataset> result = executor.query(List.of("a.b"), filter, type);
            final Dataset recovered = result.retry(1).block(TIMEOUT);
            assertEquals(List.of(binary), recovered.getColumn("a.b"));
        }
        assertEquals(6, subscriptions.get());
    }

    // The public constructor belongs to a class that the codec in the parent package cannot access.
    private static final class InternalBinary extends Binary {
        private static final long serialVersionUID = 1L;

        public InternalBinary(final byte[] data) {
            super(data);
        }
    }

    @Test
    void anInaccessibleSubtypeReportsTheRequestedTypeInsteadOfEmittingItsSuperclass() {
        final Document filter = new Document();
        stubRows(filter, Flux.just(new Document("data", new Binary(new byte[] { 1 }))));
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);

        final Flux<InternalBinary> rows = executor.list(List.of("data"), filter, InternalBinary.class);
        StepVerifier.create(rows)
                .expectErrorMatches(error -> error instanceof IllegalArgumentException && error.getMessage().contains(InternalBinary.class.getSimpleName()))
                .verify(TIMEOUT);
    }

    @Test
    void rawColumnsUseEachSignalOnceAndEverySubscriberGetsFreshStorage() {
        final Document filter = new Document("active", true);
        final Flux<Document> rows = Flux.defer(() -> {
            final Document row = new Document();
            return Flux.range(0, 3).map(index -> {
                row.clear();
                return index == 1 ? row.append("nested", new Document("v", 8)) : row.append("x", index);
            });
        });
        stubRows(filter, rows);
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);

        final Mono<Dataset> inferred = executor.query(filter);
        final Mono<Dataset> selected = executor.query(List.of("nested.v", "x"), filter, Map.class);
        for (int i = 0; i < 2; i++) {
            final Dataset full = inferred.block(TIMEOUT);
            final Dataset projection = selected.block(TIMEOUT);
            assertEquals(List.of("x", "nested"), full.columnNames());
            assertEquals(Arrays.asList(0, null, 2), full.getColumn("x"));
            assertEquals(Arrays.asList(null, new Document("v", 8), null), full.getColumn("nested"));
            assertEquals(Arrays.asList(null, 8, null), projection.getColumn("nested.v"));
            assertEquals(full.getColumn("x"), projection.getColumn("x"));
            full.set(0, 0, 10);
            projection.set(1, 0, 12);
        }
    }

    @Test
    void projectedRecordColumnsKeepIdentifierPrecedenceAndColumnCaseAcrossSubscriptions() {
        final Document filter = new Document();
        final ObjectId id = new ObjectId();
        final Document row = new Document("_id", id).append("UPC", "5").append("upc", "6");
        stubRows(filter, Flux.just(row, new Document(row).append("productId", "stored"), new Document("productId", null).append("_id", id)));
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);

        final List<String> names = List.of("_id", "UPC", "upc");
        final Mono<Dataset> result = executor.query(names, filter, Product.class);
        for (int i = 0; i < 2; i++) {
            final Dataset dataset = result.block(TIMEOUT);
            assertEquals(names, dataset.columnNames());
            assertEquals(Arrays.asList(id.toHexString(), "stored", null), dataset.getColumn("_id"));
            assertEquals(Arrays.asList(5, 5, null), dataset.getColumn("UPC"));
            assertEquals(Arrays.asList(6, 6, null), dataset.getColumn("upc"));
            dataset.set(0, 0, null);
        }
    }

    public record Product(@Id String productId, @Column(name = "UPC") Integer high, @Column(name = "upc") Integer low) {
    }

    @Test
    void wrapperReadersCompleteEmptyWhileExplicitPrimitiveTargetsEmitTheirDefault() {
        final Document filter = new Document();
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);
        when(mockFindPublisher.limit(1)).thenReturn(mockFindPublisher);
        final var mapper = new MongoCollectionMapper<>(executor, Product.class);
        for (final Document row : List.of(new Document("_id", 1), new Document("v", null))) {
            stubRows(filter, Flux.just(row));
            StepVerifier.create(mapper.queryForBoolean("v", filter)).verifyComplete();
            StepVerifier.create(mapper.queryForChar("v", filter)).verifyComplete();
            StepVerifier.create(mapper.queryForByte("v", filter)).verifyComplete();
            StepVerifier.create(mapper.queryForShort("v", filter)).verifyComplete();
            StepVerifier.create(mapper.queryForInt("v", filter)).verifyComplete();
            StepVerifier.create(mapper.queryForLong("v", filter)).verifyComplete();
            StepVerifier.create(mapper.queryForFloat("v", filter)).verifyComplete();
            StepVerifier.create(mapper.queryForDouble("v", filter)).verifyComplete();
            StepVerifier.create(mapper.queryForSingleValue("v", filter, int.class)).expectNext(0).verifyComplete();
        }
    }

    @Test
    void aNullIdDoesNotHideMixedOperatorAndPlainFields() {
        final Map<String, Object> mixed = new LinkedHashMap<>();
        mixed.put("$set", new Document("active", true));
        mixed.put("_id", null);
        final Document filter = new Document("key", 1);

        assertThrows(IllegalArgumentException.class, () -> executor.updateOne(filter, mixed));
        assertThrows(IllegalArgumentException.class, () -> executor.findOneAndUpdate(filter, List.of(mixed)));
        verifyNoInteractions(mockCollection);
    }

    private Mono<Dataset> projectedColumn(final Flux<Document> rows) {
        final Document filter = new Document();
        stubRows(filter, rows);
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);

        return executor.query(List.of("a.b"), filter, Binary.class);
    }

    @SuppressWarnings("unchecked")
    private void stubRows(final Document filter, final Flux<Document> rows) {
        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        doAnswer(call -> {
            rows.subscribe((Subscriber<? super Document>) call.getArgument(0));
            return null;
        }).when(mockFindPublisher).subscribe(any());
    }
}
