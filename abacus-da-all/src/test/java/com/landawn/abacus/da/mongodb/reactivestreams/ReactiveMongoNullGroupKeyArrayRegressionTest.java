package com.landawn.abacus.da.mongodb.reactivestreams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.da.mongodb.NullGroupKeyStages;

import reactor.core.publisher.Flux;

/**
 * Reactive twin of {@code com.landawn.abacus.da.mongodb.MongoNullGroupKeyArrayRegressionTest}: the null-group {@code $match} of
 * the reactive {@code groupBy} pipelines and {@link MongoCollectionMapper#distinct(String)} must drop only a {@code null} or
 * missing group key, never an array key holding a {@code null} element (these fail before the fix: the pipeline carried the
 * query-form stage {@code {_id: {$ne: null}}}, which drops such arrays).
 */
public class ReactiveMongoNullGroupKeyArrayRegressionTest extends MongoCollectionExecutorTestSupport {

    private final List<List<? extends Bson>> pipelines = new ArrayList<>();

    private void stubGroupOutputs(final List<Document> groupOutputs) {
        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenAnswer(invocation -> {
            final List<? extends Bson> pipeline = invocation.getArgument(0);
            pipelines.add(pipeline);
            stubEmits(mockAggregatePublisher, NullGroupKeyStages.runAfterGroup(pipeline, groupOutputs).toArray(new Document[0]));
            return mockAggregatePublisher;
        });
    }

    private static List<Document> keyRows(final String... path) {
        final List<Document> rows = new ArrayList<>();

        for (final Object key : Arrays.asList(Arrays.asList(1, null), Arrays.asList((Object) null), null, List.of(2))) {
            Object value = key;

            for (int i = path.length - 1; i >= 0; i--) {
                value = new Document(path[i], value);
            }

            rows.add(new Document("_id", value));
        }

        return rows;
    }

    private static void assertAllPresent(final Flux<?> results) {
        final List<?> list = results.collectList().block();
        assertEquals(3, list.size(), list.toString());

        for (final Object result : list) {
            assertTrue(((Optional<?>) result).isPresent(), list.toString());
        }
    }

    @Test
    public void groupBySingleField_keepsArrayKeysHoldingNull() {
        stubGroupOutputs(keyRows());

        assertAllPresent(executor.groupBy("tags", Optional.class));

        assertEquals(List.of(new Document("$group", new Document("_id", "$tags")), NullGroupKeyStages.nonNullKeyMatch("_id")), pipelines.get(0));
    }

    @Test
    public void groupByCollectionPlainField_keepsArrayKeysHoldingNull() {
        stubGroupOutputs(keyRows("tags"));

        assertAllPresent(executor.groupBy(List.of("tags"), Optional.class));
        assertAllPresent(executor.groupBy(Arrays.asList("tags", "tags"), Optional.class));

        for (final List<? extends Bson> pipeline : pipelines) {
            assertEquals(3, pipeline.size());
            assertEquals(NullGroupKeyStages.nonNullKeyMatch("_id.tags"), pipeline.get(1));
        }
    }

    @Test
    public void groupByCollectionDottedField_keepsArrayKeysHoldingNull() {
        stubGroupOutputs(keyRows("a", "tags"));

        assertAllPresent(executor.groupBy(List.of("a.tags"), Optional.class));

        assertEquals(3, pipelines.get(0).size());
        assertEquals(NullGroupKeyStages.nonNullKeyMatch("_id.a.tags"), pipelines.get(0).get(1));
        assertEquals(new Document("$project", new Document("_id", "$_id.a.tags")), pipelines.get(0).get(2));
    }

    @Test
    public void mapperDistinct_keepsArrayValuesHoldingNull() {
        stubGroupOutputs(keyRows());

        final MongoCollectionMapper<Optional> mapper = new MongoCollectionMapper<>(executor, Optional.class);
        final Document filter = new Document("enabled", true);

        assertAllPresent(mapper.distinct("tags"));
        assertAllPresent(mapper.distinct("tags", filter));

        final Document group = new Document("$group", new Document("_id", "$tags"));
        assertEquals(List.of(group, NullGroupKeyStages.nonNullKeyMatch("_id")), pipelines.get(0));
        assertEquals(3, pipelines.get(1).size());
        assertEquals(List.of(group, NullGroupKeyStages.nonNullKeyMatch("_id")), pipelines.get(1).subList(1, 3));
    }
}
