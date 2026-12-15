package com.landawn.abacus.da.mongodb.reactivestreams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;

import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.Binary;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Subscriber;

import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.u.Nullable;
import com.landawn.abacus.util.u.OptionalInt;
import com.mongodb.reactivestreams.client.FindPublisher;
import com.mongodb.reactivestreams.client.MongoCollection;

import reactor.core.publisher.Flux;

/**
 * Tests for a set of 2026-11-20 fixes of the reactive {@link MongoCollectionExecutor} and {@link MongoCollectionMapper}:
 * the single-field {@code Dataset} branch that builds one column, and the holder {@code valueType} of
 * {@code queryForSingleValue}.
 */
public class ReactiveMongoCollectionExecutorFix20261120Test {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final Document FILTER = new Document();
    private static final Binary BIN_1 = new Binary(new byte[] { 1, 2 });
    private static final Binary BIN_4 = new Binary(new byte[] { 4 });

    /** An executor over a mocked collection whose find publisher emits {@code rows} on every subscription. */
    @SuppressWarnings("unchecked")
    private static MongoCollectionExecutor executorOver(final List<Document> rows) {
        final org.mockito.MockSettings lenient = org.mockito.Mockito.withSettings().strictness(org.mockito.quality.Strictness.LENIENT);
        final MongoCollection<Document> collection = mock(MongoCollection.class, lenient);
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

        return new MongoCollectionExecutor(collection);
    }

    private static List<Document> binaryRows() {
        return Arrays.asList(new Document("_id", 1).append("b", BIN_1), new Document("_id", 2), new Document("_id", 3).append("b", null),
                new Document("_id", 4).append("b", BIN_4));
    }

    private static void assertBinaryColumn(final Dataset dataset) {
        assertEquals(List.of("b"), dataset.columnNames());
        assertEquals(Arrays.asList(BIN_1, null, null, BIN_4), dataset.getColumn("b"));
    }

    /**
     * Guard for the single-field branch of the reactive {@code query(Collection, ..., Class)} (it now builds the one column
     * directly instead of a one-entry map per row read back by {@code N.newDataset}): values, null cells, the column name, an
     * empty result, a dotted path and a conversion failure are the same as before (this test also passes without the fix). Covers every
     * Collection overload, a non-List name collection and the mapper.
     */
    @Test
    public void query_singleSelectedField_singleValueRowType_buildsTheSameColumn() {
        final List<String> names = List.of("b");

        assertBinaryColumn(executorOver(binaryRows()).query(names, FILTER, Binary.class).block(TIMEOUT));
        assertBinaryColumn(executorOver(binaryRows()).query(names, FILTER, 0, 10, Binary.class).block(TIMEOUT));
        assertBinaryColumn(executorOver(binaryRows()).query(names, FILTER, null, Binary.class).block(TIMEOUT));
        assertBinaryColumn(executorOver(binaryRows()).query(names, FILTER, null, 0, 10, Binary.class).block(TIMEOUT));
        assertBinaryColumn(executorOver(binaryRows()).query(new LinkedHashSet<>(names), FILTER, Binary.class).block(TIMEOUT));
        assertBinaryColumn(new MongoCollectionMapper<>(executorOver(binaryRows()), Binary.class).query(names, FILTER).block(TIMEOUT));

        // The Dataset owns mutable storage: a column can be added and a cell set.
        final Dataset dataset = executorOver(binaryRows()).query(names, FILTER, Binary.class).block(TIMEOUT);
        dataset.addColumn("c", new ArrayList<>(Arrays.asList(1, 2, 3, 4)));
        dataset.set(1, 0, BIN_4);
        assertEquals(List.of("b", "c"), dataset.columnNames());
        assertEquals(BIN_4, dataset.get(1, 0));

        // No match: the selected column is kept, with no rows.
        final Dataset empty = executorOver(List.of()).query(names, FILTER, Binary.class).block(TIMEOUT);
        assertEquals(List.of("b"), empty.columnNames());
        assertEquals(0, empty.size());

        // Dotted single field: the leaf is read, a missing or null parent is a null cell.
        final List<Document> nested = Arrays.asList(new Document("a", new Document("b", BIN_1)), new Document("a", null), new Document("_id", 3));
        final Dataset dotted = executorOver(nested).query(List.of("a.b"), FILTER, Binary.class).block(TIMEOUT);
        assertEquals(List.of("a.b"), dotted.columnNames());
        assertEquals(Arrays.asList(BIN_1, null, null), dotted.getColumn("a.b"));

        // A value that cannot be converted fails the Mono with the first failure.
        final ObjectId oid = new ObjectId("507f1f77bcf86cd799439011");
        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                () -> executorOver(Arrays.asList(new Document("b", BIN_1), new Document("b", oid), new Document("b", new ObjectId())))
                        .query(names, FILTER, Binary.class)
                        .block(TIMEOUT));
        assertTrue(failure.getMessage().contains(oid.toHexString()), failure.getMessage());
    }

    /**
     * The reactive {@code query(["b", "b"], filter, rowType)} with a single-value row type ({@code Binary}, {@code Holder}) over a
     * matched document signals the duplicated-name failure, as for an empty result.
     */
    @Test
    public void query_duplicatedSelectedNames_singleValueRowType_signalsTheDuplicate() {
        final List<String> names = List.of("b", "b");
        final Document row = new Document("_id", new ObjectId("507f1f77bcf86cd799439011")).append("b", BIN_1);

        for (final Class<?> rowType : List.of(Binary.class, Holder.class)) {
            final IllegalArgumentException matched = assertThrows(IllegalArgumentException.class,
                    () -> executorOver(List.of(row)).query(names, FILTER, rowType).block(TIMEOUT));
            assertTrue(matched.getMessage().contains("Duplicated column names found in: [b, b]"), matched.getMessage());

            final IllegalArgumentException empty = assertThrows(IllegalArgumentException.class,
                    () -> executorOver(List.of()).query(names, FILTER, rowType).block(TIMEOUT));
            assertTrue(empty.getMessage().contains("Duplicated column names found in: [b, b]"), empty.getMessage());
        }
    }

    /**
     * A duplicated selected name is signalled by every reactive Dataset {@code query(Collection, ...)} overload (and the mapper)
     * on subscription, without calling {@code find} or subscribing any publisher, whatever the row type (single-value, Map,
     * Document, a dotted name). Before this change the find publisher was subscribed and every row collected before
     * {@code extractData} rejected the name with the same message.
     */
    @Test
    @SuppressWarnings("unchecked")
    public void query_duplicatedSelectedNames_rejectedWithoutSubscribingTheQuery() {
        for (final List<String> names : List.of(List.of("b", "b"), List.of("a.b", "a.b"), List.of("b", "a.b", "b"))) {
            final String expected = "Duplicated column names found in: " + names;

            for (final Class<?> rowType : List.of(Binary.class, Holder.class, java.util.Map.class, Document.class)) {
                final MongoCollection<Document> collection = mock(MongoCollection.class);
                final MongoCollectionExecutor executor = new MongoCollectionExecutor(collection);
                final List<reactor.core.publisher.Mono<Dataset>> monos = List.of(executor.query(names, FILTER, rowType),
                        executor.query(names, FILTER, 0, 10, rowType), executor.query(names, FILTER, null, rowType),
                        executor.query(names, FILTER, null, 0, 10, rowType), executor.query(names, FILTER, null, 0, 0, rowType));

                for (final reactor.core.publisher.Mono<Dataset> mono : monos) {
                    final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> mono.block(TIMEOUT));
                    assertEquals(expected, e.getMessage());
                }

                org.mockito.Mockito.verifyNoInteractions(collection);
            }

            final MongoCollection<Document> collection = mock(MongoCollection.class);
            final MongoCollectionMapper<Document> mapper = new MongoCollectionMapper<>(new MongoCollectionExecutor(collection), Document.class);
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> mapper.query(names, FILTER).block(TIMEOUT));
            assertEquals(expected, e.getMessage());
            org.mockito.Mockito.verifyNoInteractions(collection);
        }

        // Neighbours: distinct names still run the query, and a Set can hold no duplicate.
        assertEquals(List.of("b", "a.b"),
                executorOver(List.of(new Document("b", 1))).query(List.of("b", "a.b"), FILTER, java.util.Map.class).block(TIMEOUT).columnNames());
        assertEquals(List.of("b"), executorOver(binaryRows()).query(new LinkedHashSet<>(List.of("b", "b")), FILTER, Binary.class).block(TIMEOUT).columnNames());
    }

    /**
     * A holder {@code valueType} whose default value is not {@code null} emits its empty holder for a matched document whose
     * field is missing or BSON null (instead of completing empty, as a wrapper type does). Covers the executor and the mapper.
     */
    @Test
    public void queryForSingleValue_holderValueType_emitsTheEmptyHolderForAMissingOrNullField() {
        for (final Document row : List.of(new Document("_id", 1), new Document("_id", 1).append("x", null))) {
            final MongoCollectionExecutor executor = executorOver(List.of(row));
            final MongoCollectionMapper<Document> mapper = new MongoCollectionMapper<>(executor, Document.class);

            assertEquals(java.util.Optional.empty(), executor.queryForSingleValue("x", FILTER, java.util.Optional.class).block(TIMEOUT));
            assertEquals(com.landawn.abacus.util.u.Optional.empty(),
                    executor.queryForSingleValue("x", FILTER, com.landawn.abacus.util.u.Optional.class).block(TIMEOUT));
            assertEquals(OptionalInt.empty(), executor.queryForSingleValue("x", FILTER, OptionalInt.class).block(TIMEOUT));
            assertEquals(Nullable.empty(), executor.queryForSingleValue("x", FILTER, Nullable.class).block(TIMEOUT));
            assertNull(executor.queryForSingleValue("x", FILTER, Holder.class).block(TIMEOUT).value());

            assertEquals(java.util.Optional.empty(), mapper.queryForSingleValue("x", FILTER, java.util.Optional.class).block(TIMEOUT));
            assertEquals(Nullable.empty(), mapper.queryForSingleValue("x", FILTER, Nullable.class).block(TIMEOUT));

            // Neighbours: a wrapper type completes empty, a primitive type emits its default.
            assertNull(executor.queryForSingleValue("x", FILTER, Integer.class).block(TIMEOUT));
            assertEquals(0, executor.queryForSingleValue("x", FILTER, int.class).block(TIMEOUT));
        }

        // No matched document: completes empty, whatever the holder type.
        assertNull(executorOver(List.of()).queryForSingleValue("x", FILTER, java.util.Optional.class).block(TIMEOUT));
    }
}
