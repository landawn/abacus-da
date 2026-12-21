/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.mongodb.reactivestreams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.Arrays;
import java.util.List;
import java.util.TimeZone;

import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.Binary;
import org.junit.jupiter.api.Test;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import com.landawn.abacus.annotation.Beta;
import com.landawn.abacus.da.mongodb.MongoCollectionSupport;
import com.landawn.abacus.util.Dataset;
import com.mongodb.client.model.CountOptions;
import com.mongodb.client.model.EstimatedDocumentCountOptions;
import com.mongodb.client.model.Filters;
import com.mongodb.reactivestreams.client.ChangeStreamPublisher;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

/**
 * Deterministic unit tests for the 2026-12-20 deep-review fixes in reactive {@link MongoCollectionExecutor}
 * and {@link MongoCollectionMapper}.
 */
@MockitoSettings(strictness = Strictness.LENIENT)
public class ReactiveMongoDeepReview20261220Test extends MongoCollectionExecutorTestSupport {

    @Test
    public void testReadDatasetSingleColumnFastPathWrapsUnconvertibleValuesAsIllegalArgumentException() {
        final Bson filter = Filters.empty();
        stubFindChain(filter);
        stubEmits(mockFindPublisher, new Document("_id", 1).append("payload", "not-binary"));

        StepVerifier.create(executor.query(List.of("payload"), filter, Binary.class)).expectErrorSatisfies(err -> {
            assertTrue(err instanceof IllegalArgumentException, String.valueOf(err));
            assertTrue(err.getMessage().contains("Binary"), err.getMessage());
        }).verify();

        stubFindChain(filter);
        stubEmits(mockFindPublisher, new Document("_id", 1).append("tz", "Not/A_Real_Zone"));

        StepVerifier.create(executor.query(List.of("tz"), filter, TimeZone.class)).expectErrorSatisfies(err -> {
            assertTrue(err instanceof IllegalArgumentException, String.valueOf(err));
            assertTrue(err.getMessage().contains("Not/A_Real_Zone") || err.getMessage().contains("tz"), err.getMessage());
        }).verify();
    }

    @Test
    public void testQueryWithNullColumnNameShortCircuitsBeforeHittingCollection() {
        final Bson filter = Filters.eq("active", true);
        final Mono<Dataset> mono = executor.query(Arrays.asList("a", null), filter, Document.class);
        final Mono<Dataset> singleNullMono = executor.query(Arrays.asList((String) null), filter, Document.class);

        final IllegalArgumentException first = assertThrows(IllegalArgumentException.class, mono::block);
        final IllegalArgumentException second = assertThrows(IllegalArgumentException.class, mono::block);
        final IllegalArgumentException third = assertThrows(IllegalArgumentException.class, singleNullMono::block);

        assertTrue(first.getMessage().contains("column name"), first.getMessage());
        assertTrue(third.getMessage().contains("column name"), third.getMessage());
        assertNotSame(first, second);
        verifyNoInteractions(mockCollection);
    }

    @Test
    public void testExistsUsesIsolatedLimitOneAndZeroCountUsesEmptyResultFilter() {
        final Bson filter = Filters.eq("status", "active");
        when(mockCollection.countDocuments(eq(filter), any(CountOptions.class))).thenAnswer(inv -> {
            final CountOptions options = inv.getArgument(1);
            assertEquals(1, options.getLimit());
            assertEquals(0, options.getSkip());
            options.skip(1); // A decorator changing one request must not affect the next one.
            return Mono.just(1L);
        });
        StepVerifier.create(executor.exists(filter)).expectNext(true).verifyComplete();
        StepVerifier.create(executor.exists(filter)).expectNext(true).verifyComplete();

        when(mockCollection.find(same(MongoCollectionSupport.EMPTY_RESULT_FILTER))).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher);

        StepVerifier.create(executor.list(filter, 0, 0, Document.class)).verifyComplete();
        verify(mockCollection).find(same(MongoCollectionSupport.EMPTY_RESULT_FILTER));
    }

    @Test
    public void testExecutorNoFilterListOverloads() {
        assertThrows(IllegalArgumentException.class, () -> executor.list((Class<Document>) null));
        verifyNoInteractions(mockCollection);

        final Document row1 = new Document("department", "eng").append("count", 5);
        final Document row2 = new Document("department", "ops").append("count", 3);
        when(mockCollection.find()).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, row1, row2);

        StepVerifier.create(executor.list()).expectNext(row1, row2).verifyComplete();
        StepVerifier.create(executor.list(Document.class)).expectNext(row1, row2).verifyComplete();
        StepVerifier.create(executor.list(GroupRow.class)).assertNext(r -> {
            assertEquals("eng", r.getDepartment());
            assertEquals(5, r.getCount());
        }).assertNext(r -> {
            assertEquals("ops", r.getDepartment());
            assertEquals(3, r.getCount());
        }).verifyComplete();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testReactiveMapperNewDelegationsAndBetaAnnotations() throws Exception {
        final MongoCollectionExecutor mockExec = mock(MongoCollectionExecutor.class);
        final MongoCollectionMapper<GroupRow> mapper = new MongoCollectionMapper<>(mockExec, GroupRow.class);
        final Flux<GroupRow> expectedList = Flux.empty();
        final Mono<Long> expectedEst = Mono.just(42L);
        final EstimatedDocumentCountOptions options = new EstimatedDocumentCountOptions();
        final Mono<Long> expectedEstOpts = Mono.just(7L);
        final ChangeStreamPublisher<GroupRow> expectedWatch = mock(ChangeStreamPublisher.class);
        final List<Bson> pipeline = List.of(new Document("$match", new Document()));

        when(mockExec.list(GroupRow.class)).thenReturn(expectedList);
        when(mockExec.estimatedDocumentCount()).thenReturn(expectedEst);
        when(mockExec.estimatedDocumentCount(options)).thenReturn(expectedEstOpts);
        when(mockExec.watch(GroupRow.class)).thenReturn(expectedWatch);
        when(mockExec.watch(pipeline, GroupRow.class)).thenReturn(expectedWatch);

        assertSame(expectedList, mapper.list());
        assertSame(expectedEst, mapper.estimatedDocumentCount());
        assertSame(expectedEstOpts, mapper.estimatedDocumentCount(options));
        assertSame(expectedWatch, mapper.watch());
        assertSame(expectedWatch, mapper.watch(pipeline));

        verify(mockExec).list(GroupRow.class);
        verify(mockExec).estimatedDocumentCount();
        verify(mockExec).estimatedDocumentCount(options);
        verify(mockExec).watch(GroupRow.class);
        verify(mockExec).watch(pipeline, GroupRow.class);

        assertNotNull(MongoCollectionExecutor.class.getMethod("queryForDate", String.class, Bson.class, Class.class));
        assertNotNull(MongoCollectionMapper.class.getMethod("queryForDate", String.class, Bson.class, Class.class));
    }
}
