package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.Binary;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.u.Nullable;
import com.landawn.abacus.util.u.OptionalInt;
import com.mongodb.MongoException;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;

/**
 * Tests for a set of 2026-11-20 fixes of {@link MongoCollectionExecutor}, {@link AsyncMongoCollectionExecutor} and
 * {@link MongoCollectionMapper}: the single-field {@code Dataset} branch that streams the cursor into one column, duplicated
 * selected names with a single-value row type, and the holder {@code valueType} of {@code queryForSingleValue} /
 * {@code queryForSingleNonNull}.
 */
public class MongoCollectionExecutorFix20261120Test {

    private static final Document FILTER = new Document();
    private static final Binary BIN_1 = new Binary(new byte[] { 1, 2 });
    private static final Binary BIN_4 = new Binary(new byte[] { 4 });
    private static final ObjectId OID_1 = new ObjectId("507f1f77bcf86cd799439011");
    private static final ObjectId OID_2 = new ObjectId("507f1f77bcf86cd799439022");

    /** A mocked collection whose find chain yields {@code rows} (and {@code first()} their first row), with the opened cursors. */
    private static final class Fixture {
        final MongoCollectionExecutor executor;
        final List<MongoIterableStubs.ListCursor<?>> cursors;
        final MongoCollection<Document> collection;

        @SuppressWarnings("unchecked")
        Fixture(final List<?> rows) {
            collection = mock(MongoCollection.class);
            final FindIterable<Document> find = mock(FindIterable.class);
            when(collection.find(any(Bson.class))).thenReturn(find);
            when(find.projection(any())).thenReturn(find);
            when(find.sort(any())).thenReturn(find);
            when(find.skip(anyInt())).thenReturn(find);
            when(find.limit(anyInt())).thenReturn(find);
            when(find.first()).thenReturn(rows.isEmpty() ? null : (Document) rows.get(0));
            cursors = MongoIterableStubs.stubRows(find, rows);
            executor = new MongoCollectionExecutor(collection, MongoDBBase.DEFAULT_ASYNC_EXECUTOR);
        }

        void assertCursorsClosed() {
            assertTrue(!cursors.isEmpty(), "a cursor was opened");

            for (final MongoIterableStubs.ListCursor<?> cursor : cursors) {
                assertTrue(cursor.isClosed(), "every opened cursor is closed");
            }
        }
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
     * Guard for the streamed single-field branch of {@code query(Collection, ..., Class)} (it now builds the one column straight
     * from the cursor instead of fetching every row and wrapping each value in a one-field Document): the values, the null cells
     * of a missing or null field, the column name and the cursor close are the same as before (this test also passes without the fix,
     * which is the point: the change is internal). Covers every Collection overload, a non-List name collection, the async
     * delegate and the mapper.
     */
    @Test
    public void query_singleSelectedField_singleValueRowType_buildsTheSameColumn() throws Exception {
        final List<String> names = List.of("b");

        Fixture fixture = new Fixture(binaryRows());
        assertBinaryColumn(fixture.executor.query(names, FILTER, Binary.class));
        fixture.assertCursorsClosed();

        assertBinaryColumn(new Fixture(binaryRows()).executor.query(names, FILTER, 0, 10, Binary.class));
        assertBinaryColumn(new Fixture(binaryRows()).executor.query(names, FILTER, null, Binary.class));
        assertBinaryColumn(new Fixture(binaryRows()).executor.query(names, FILTER, null, 0, 10, Binary.class));
        assertBinaryColumn(new Fixture(binaryRows()).executor.query(new LinkedHashSet<>(names), FILTER, Binary.class));
        assertBinaryColumn(new Fixture(binaryRows()).executor.async().query(names, FILTER, Binary.class).get());
        assertBinaryColumn(new MongoCollectionMapper<>(new Fixture(binaryRows()).executor, Binary.class).query(names, FILTER));

        // The Dataset owns mutable storage: a column can be added and a cell set, as with N.newDataset before.
        final Dataset dataset = new Fixture(binaryRows()).executor.query(names, FILTER, Binary.class);
        dataset.addColumn("c", new ArrayList<>(Arrays.asList(1, 2, 3, 4)));
        dataset.set(1, 0, BIN_4);
        assertEquals(List.of("b", "c"), dataset.columnNames());
        assertEquals(BIN_4, dataset.get(1, 0));

        // No match: the selected column is kept, with no rows.
        fixture = new Fixture(List.of());
        final Dataset empty = fixture.executor.query(names, FILTER, Binary.class);
        assertEquals(List.of("b"), empty.columnNames());
        assertEquals(0, empty.size());
        fixture.assertCursorsClosed();

        // Dotted single field: the leaf is read, a missing or null parent is a null cell.
        final List<Document> nested = Arrays.asList(new Document("a", new Document("b", BIN_1)), new Document("a", null), new Document("_id", 3));
        final Dataset dotted = new Fixture(nested).executor.query(List.of("a.b"), FILTER, Binary.class);
        assertEquals(List.of("a.b"), dotted.columnNames());
        assertEquals(Arrays.asList(BIN_1, null, null), dotted.getColumn("a.b"));

        // A dotted path through a non-Document still fails with ClassCastException.
        assertThrows(ClassCastException.class, () -> new Fixture(List.of(new Document("a", List.of(1)))).executor.query(List.of("a.b"), FILTER, Binary.class));

        // Neighbours on other branches: a Document row type and a bean-less Map row type still read whole rows.
        assertEquals(4, new Fixture(binaryRows()).executor.query(names, FILTER, Document.class).size());
    }

    /**
     * Guard: the streamed branch keeps the failures of the former fetch-then-convert order. A conversion failure does not stop
     * the iteration, so a later cursor failure still wins; otherwise the FIRST conversion failure is thrown, after the whole
     * cursor was read and closed (this test also passes without the fix).
     */
    @Test
    public void query_singleSelectedField_keepsFetchThenConvertFailureOrder() {
        // conversion failure at row 0, cursor failure at row 2 -> the cursor failure
        final Fixture cursorFails = new Fixture(Arrays.asList(new Document("b", OID_1), new Document("b", BIN_1), MongoIterableStubs.CURSOR_FAILURE));
        final MongoException cursorFailure = assertThrows(MongoException.class, () -> cursorFails.executor.query(List.of("b"), FILTER, Binary.class));
        assertEquals("cursor failure at row 2", cursorFailure.getMessage());
        cursorFails.assertCursorsClosed();

        // two conversion failures -> the first one, after every row was read
        final Fixture twoFailures = new Fixture(
                Arrays.asList(new Document("b", BIN_1), new Document("b", OID_1), new Document("b", OID_2), new Document("b", BIN_4)));
        final IllegalArgumentException conversionFailure = assertThrows(IllegalArgumentException.class,
                () -> twoFailures.executor.query(List.of("b"), FILTER, Binary.class));
        assertTrue(conversionFailure.getMessage().contains(OID_1.toHexString()), conversionFailure.getMessage());
        twoFailures.assertCursorsClosed();
        assertEquals(4, twoFailures.cursors.get(0).rowsRead(), "the cursor is drained after a conversion failure");
    }

    /**
     * {@code query(["b", "b"], filter, Binary.class)} over a matched document fails up front with the Dataset's duplicated-name
     * message, as it already did for an empty result; so does a {@code Holder} row type. Before this change a matched document
     * reached the per-row read first and failed with an unrelated message: {@code "Cannot read a single org.bson.types.Binary value
     * against the columns [b, b]: a scalar row needs exactly one column"} for {@code Binary}, and {@code "Unsupported row type: ...Holder"}
     * for {@code Holder}.
     */
    @Test
    public void query_duplicatedSelectedNames_singleValueRowType_rejectsTheDuplicate() throws Exception {
        final List<String> names = List.of("b", "b");
        final List<Document> rows = List.of(new Document("_id", OID_1).append("b", BIN_1));

        final IllegalArgumentException matched = assertThrows(IllegalArgumentException.class,
                () -> new Fixture(rows).executor.query(names, FILTER, Binary.class));
        assertTrue(matched.getMessage().contains("Duplicated column names found in: [b, b]"), matched.getMessage());

        final List<Document> holderRows = List.of(new Document("_id", OID_1).append("b", "x"));
        final IllegalArgumentException holder = assertThrows(IllegalArgumentException.class,
                () -> new Fixture(holderRows).executor.query(names, FILTER, Holder.class));
        assertTrue(holder.getMessage().contains("Duplicated column names found in: [b, b]"), holder.getMessage());

        final IllegalArgumentException empty = assertThrows(IllegalArgumentException.class,
                () -> new Fixture(List.of()).executor.query(names, FILTER, Binary.class));
        assertTrue(empty.getMessage().contains("Duplicated column names"), empty.getMessage());

        final ExecutionException async = assertThrows(ExecutionException.class,
                () -> new Fixture(rows).executor.async().query(names, FILTER, Binary.class).get());
        assertTrue(async.getCause() instanceof IllegalArgumentException, String.valueOf(async.getCause()));
        assertTrue(async.getCause().getMessage().contains("Duplicated column names"), async.getCause().getMessage());
    }

    /**
     * A duplicated selected name is rejected by every Dataset {@code query(Collection, ...)} overload (sync, async, mapper) before
     * the query is built: {@code find} is never called and no cursor is opened, whatever the row type (single-value, Map,
     * Document, a dotted name). Before this change the query ran first, and the dotted-name branch fetched every row before
     * {@code extractData} rejected the name with the same message.
     */
    @Test
    public void query_duplicatedSelectedNames_rejectedBeforeTheQueryRuns() throws Exception {
        final List<Document> rows = List.of(new Document("_id", OID_1).append("b", BIN_1).append("a", new Document("b", 1)));

        for (final List<String> names : List.of(List.of("b", "b"), List.of("a.b", "a.b"), List.of("b", "a.b", "b"))) {
            final String expected = "Duplicated column names found in: " + names;

            for (final Class<?> rowType : List.of(Binary.class, Holder.class, Map.class, Document.class)) {
                final List<Fixture> fixtures = new ArrayList<>();
                final List<java.util.concurrent.Callable<?>> calls = new ArrayList<>();
                final java.util.function.Supplier<MongoCollectionExecutor> next = () -> {
                    final Fixture fixture = new Fixture(rows);
                    fixtures.add(fixture);
                    return fixture.executor;
                };

                calls.add(() -> next.get().query(names, FILTER, rowType));
                calls.add(() -> next.get().query(names, FILTER, 0, 10, rowType));
                calls.add(() -> next.get().query(names, FILTER, null, rowType));
                calls.add(() -> next.get().query(names, FILTER, null, 0, 10, rowType));
                calls.add(() -> next.get().query(names, FILTER, null, 0, 0, rowType));

                for (final java.util.concurrent.Callable<?> call : calls) {
                    final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, call::call);
                    assertEquals(expected, e.getMessage());
                }

                final ExecutionException async = assertThrows(ExecutionException.class, () -> next.get().async().query(names, FILTER, rowType).get());
                assertEquals(expected, async.getCause().getMessage());

                for (final Fixture fixture : fixtures) {
                    verify(fixture.collection, never()).find(any(Bson.class));
                    assertTrue(fixture.cursors.isEmpty(), "no cursor is opened");
                }
            }

            final Fixture mapperFixture = new Fixture(rows);
            final IllegalArgumentException mapper = assertThrows(IllegalArgumentException.class,
                    () -> new MongoCollectionMapper<>(mapperFixture.executor, Document.class).query(names, FILTER));
            assertEquals(expected, mapper.getMessage());
            verify(mapperFixture.collection, never()).find(any(Bson.class));
        }

        // Neighbours: distinct names still run the query, and a Set can hold no duplicate.
        final Fixture distinct = new Fixture(rows);
        assertEquals(List.of("b", "a.b"), distinct.executor.query(List.of("b", "a.b"), FILTER, Map.class).columnNames());
        verify(distinct.collection).find(any(Bson.class));
        assertEquals(List.of("b"), new Fixture(rows).executor.query(new LinkedHashSet<>(List.of("b", "b")), FILTER, Binary.class).columnNames());
    }

    /**
     * A holder {@code valueType} whose default value is not {@code null} yields its empty holder for a matched document whose
     * field is missing or BSON null: {@code queryForSingleValue} returns it present in the {@code Nullable}, and
     * {@code queryForSingleNonNull} returns it present in the {@code Optional} (no NullPointerException, unlike a wrapper type).
     * Covers the executor, the async executor and the mapper.
     */
    @Test
    public void queryForSingle_holderValueType_yieldsTheEmptyHolderForAMissingOrNullField() throws Exception {
        for (final Document row : List.of(new Document("_id", 1), new Document("_id", 1).append("x", null))) {
            final MongoCollectionExecutor executor = new Fixture(List.of(row)).executor;
            final AsyncMongoCollectionExecutor async = executor.async();
            final MongoCollectionMapper<Document> mapper = new MongoCollectionMapper<>(executor, Document.class);

            assertEquals(java.util.Optional.empty(), executor.queryForSingleValue("x", FILTER, java.util.Optional.class).get());
            assertEquals(com.landawn.abacus.util.u.Optional.empty(), executor.queryForSingleValue("x", FILTER, com.landawn.abacus.util.u.Optional.class).get());
            assertEquals(OptionalInt.empty(), executor.queryForSingleValue("x", FILTER, OptionalInt.class).get());
            assertEquals(Nullable.empty(), executor.queryForSingleValue("x", FILTER, Nullable.class).get());
            assertNull(executor.queryForSingleValue("x", FILTER, Holder.class).get().value());

            assertEquals(java.util.Optional.empty(), executor.queryForSingleNonNull("x", FILTER, java.util.Optional.class).get());
            assertEquals(OptionalInt.empty(), executor.queryForSingleNonNull("x", FILTER, OptionalInt.class).get());
            assertEquals(Nullable.empty(), executor.queryForSingleNonNull("x", FILTER, Nullable.class).get());
            assertNull(executor.queryForSingleNonNull("x", FILTER, Holder.class).get().value());

            assertEquals(java.util.Optional.empty(), async.queryForSingleValue("x", FILTER, java.util.Optional.class).get().get());
            assertEquals(java.util.Optional.empty(), async.queryForSingleNonNull("x", FILTER, java.util.Optional.class).get().get());
            assertEquals(java.util.Optional.empty(), mapper.queryForSingleValue("x", FILTER, java.util.Optional.class).get());
            assertEquals(java.util.Optional.empty(), mapper.queryForSingleNonNull("x", FILTER, java.util.Optional.class).get());

            // Neighbours: a wrapper type is present-but-null in queryForSingleValue and rejected by queryForSingleNonNull,
            // and a primitive type yields its default.
            assertTrue(executor.queryForSingleValue("x", FILTER, Integer.class).isPresent());
            assertNull(executor.queryForSingleValue("x", FILTER, Integer.class).get());
            assertThrows(NullPointerException.class, () -> executor.queryForSingleNonNull("x", FILTER, Integer.class));
            assertEquals(0, executor.queryForSingleNonNull("x", FILTER, int.class).get());
        }

        // No matched document: both are empty, whatever the holder type.
        final MongoCollectionExecutor none = new Fixture(List.of()).executor;
        assertTrue(none.queryForSingleValue("x", FILTER, java.util.Optional.class).isEmpty());
        assertTrue(none.queryForSingleNonNull("x", FILTER, java.util.Optional.class).isEmpty());
    }
}
