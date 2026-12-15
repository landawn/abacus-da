package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;

import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.Test;

import com.mongodb.client.AggregateIterable;

/**
 * The null-group {@code $match} of the sync {@code groupBy} pipelines and {@link MongoCollectionMapper#distinct(String)} must
 * drop only a {@code null} or missing group key. The former query form {@code {_id: {$ne: null}}} also dropped an array key
 * holding a {@code null} element ({@code [null]}, {@code [1, null]}), because query equality to {@code null} matches an array
 * that contains {@code null}; the pipelines now use {@code {$expr: {$ne: [{$ifNull: ["$_id", null]}, null]}}}, which compares
 * the key as a whole value. Each test pins the generated stage and runs the group output through a server-like evaluation of
 * it (these fail before the fix: the pipeline carried the query-form stage).
 */
public class MongoNullGroupKeyArrayRegressionTest extends MongoCollectionExecutorTestSupport {

    private final List<List<? extends Bson>> pipelines = new ArrayList<>();

    @SuppressWarnings("unchecked")
    private void stubGroupOutputs(final List<Document> groupOutputs) {
        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenAnswer(invocation -> {
            final List<? extends Bson> pipeline = invocation.getArgument(0);
            pipelines.add(pipeline);

            final AggregateIterable<Document> iterable = mock(AggregateIterable.class);
            MongoIterableStubs.stubRows(iterable, NullGroupKeyStages.runAfterGroup(pipeline, groupOutputs));
            return iterable;
        });
    }

    private static List<Object> keyValues() {
        return Arrays.asList(Arrays.asList(1, null), Arrays.asList((Object) null), null, List.of(2));
    }

    private static List<Document> keyRows(final String... path) {
        final List<Document> rows = new ArrayList<>();

        for (final Object key : keyValues()) {
            Object value = key;

            for (int i = path.length - 1; i >= 0; i--) {
                value = new Document(path[i], value);
            }

            rows.add(new Document("_id", value));
        }

        return rows;
    }

    private static void assertAllPresent(final List<?> results) {
        assertEquals(3, results.size(), results.toString());

        for (final Object result : results) {
            assertTrue(((Optional<?>) result).isPresent(), results.toString());
        }
    }

    @Test
    public void groupBySingleField_keepsArrayKeysHoldingNull() {
        stubGroupOutputs(keyRows());

        assertAllPresent(executor.groupBy("tags", Optional.class).toList());

        assertEquals(List.of(new Document("$group", new Document("_id", "$tags")), NullGroupKeyStages.nonNullKeyMatch("_id")), pipelines.get(0));
    }

    @Test
    public void groupByCollectionPlainField_keepsArrayKeysHoldingNull() {
        stubGroupOutputs(keyRows("tags"));

        assertAllPresent(executor.groupBy(List.of("tags"), Optional.class).toList());
        assertAllPresent(executor.groupBy(Arrays.asList("tags", "tags"), Optional.class).toList());

        for (final List<? extends Bson> pipeline : pipelines) {
            assertEquals(3, pipeline.size());
            assertEquals(NullGroupKeyStages.nonNullKeyMatch("_id.tags"), pipeline.get(1));
        }
    }

    @Test
    public void groupByCollectionDottedField_keepsArrayKeysHoldingNull() {
        stubGroupOutputs(keyRows("a", "tags"));

        assertAllPresent(executor.groupBy(List.of("a.tags"), Optional.class).toList());

        assertEquals(3, pipelines.get(0).size());
        assertEquals(NullGroupKeyStages.nonNullKeyMatch("_id.a.tags"), pipelines.get(0).get(1));
        assertEquals(new Document("$project", new Document("_id", "$_id.a.tags")), pipelines.get(0).get(2));
    }

    @Test
    public void mapperDistinct_keepsArrayValuesHoldingNull() {
        stubGroupOutputs(keyRows());

        final MongoCollectionMapper<Optional> mapper = new MongoCollectionMapper<>(executor, Optional.class);
        final Document filter = new Document("enabled", true);

        assertAllPresent(mapper.distinct("tags").toList());
        assertAllPresent(mapper.distinct("tags", filter).toList());

        final Document group = new Document("$group", new Document("_id", "$tags"));
        assertEquals(List.of(group, NullGroupKeyStages.nonNullKeyMatch("_id")), pipelines.get(0));
        assertEquals(3, pipelines.get(1).size());
        assertEquals(List.of(group, NullGroupKeyStages.nonNullKeyMatch("_id")), pipelines.get(1).subList(1, 3));
    }

    /**
     * Guard (passes before the fix too): a scalar null key is still removed for a primitive and a holder row type, and kept as
     * a {@code null} element for a wrapper row type (no {@code $match} stage at all).
     */
    @Test
    public void nullAndMissingScalarKeysFollowTheDocumentedRule() {
        stubGroupOutputs(Arrays.asList(new Document("_id", null), new Document("_id", 5)));

        assertEquals(List.of(5), executor.groupBy("n", int.class).toList());
        assertEquals(List.of(OptionalInt.of(5)), executor.groupBy("n", OptionalInt.class).toList());
        assertEquals(Arrays.asList(null, 5), executor.groupBy("n", Integer.class).toList());
        assertEquals(List.of(new Document("$group", new Document("_id", "$n"))), pipelines.get(2));
    }
}
