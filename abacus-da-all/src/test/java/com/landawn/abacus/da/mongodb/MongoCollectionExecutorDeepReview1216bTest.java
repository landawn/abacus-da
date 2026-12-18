package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.util.Dataset;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.model.Filters;

/**
 * The 2026-12-16 refactor moved the Dataset reading of raw {@link Document} and {@link Map} rows into a streaming
 * {@link MongoCollectionSupport.DocumentColumns} accumulator instead of {@link MongoDBBase#extractData(java.util.Collection, List, Class)}.
 * Both implementations must keep producing the same Dataset (columns, order, cells and failures) for every row shape, with and
 * without selected (dotted) names, through both the {@code Collection}-selection and the {@code Bson}-projection overloads.
 */
public class MongoCollectionExecutorDeepReview1216bTest {

    private static final Bson FILTER = Filters.eq("k", 1);

    private static final List<List<Document>> ROW_SETS = List.of(List.of(), //
            List.of(new Document("a", 1).append("b", 2), new Document("b", 3).append("c", 4)), // sparse, later-first-seen column
            List.of(new Document()), // a row without fields
            List.of(new Document(), new Document("a", 1)), //
            List.of(new Document("a", 1), new Document()), //
            List.of(new Document("a", new Document("b", 1)), new Document("a", 5)), // dotted path through a scalar
            List.of(new Document("_id", 1).append("a", new Document("x", 1)).append("t", List.of(1, 2))), //
            List.of(new Document("a", null)));

    private static final List<List<String>> NAME_SETS = Arrays.asList(null, List.of(), List.of("a"), List.of("a", "x"), List.of("a.b"), List.of("b", "a"));

    /** A collection whose {@code find} yields {@code rows}, recording the projection sent with it. */
    @SuppressWarnings("unchecked")
    private static MongoCollectionExecutor executor(final List<Document> rows, final AtomicReference<Bson> projection) {
        final FindIterable<Document> iterable = (FindIterable<Document>) Proxy.newProxyInstance(FindIterable.class.getClassLoader(),
                new Class<?>[] { FindIterable.class }, (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "iterator":
                        case "cursor": {
                            final Iterator<Document> it = rows.iterator();

                            return Proxy.newProxyInstance(MongoCursor.class.getClassLoader(), new Class<?>[] { MongoCursor.class },
                                    (cursor, cursorMethod, cursorArgs) -> switch (cursorMethod.getName()) {
                                        case "hasNext" -> it.hasNext();
                                        case "next" -> it.next();
                                        case "close" -> null;
                                        default -> throw new UnsupportedOperationException(cursorMethod.getName());
                                    });
                        }
                        case "projection":
                            projection.set((Bson) args[0]);
                            return proxy;
                        case "sort":
                        case "skip":
                        case "limit":
                            return proxy;
                        default:
                            throw new UnsupportedOperationException(method.getName());
                    }
                });

        final MongoCollection<Document> coll = (MongoCollection<Document>) Proxy.newProxyInstance(MongoCollection.class.getClassLoader(),
                new Class<?>[] { MongoCollection.class }, (proxy, method, args) -> switch (method.getName()) {
                    case "find" -> iterable;
                    case "getNamespace" -> null;
                    default -> throw new UnsupportedOperationException(method.getName());
                });

        return new MongoCollectionExecutor(coll, MongoDBBase.DEFAULT_ASYNC_EXECUTOR);
    }

    /** A comparable rendering of a Dataset, or of the failure that replaced it. */
    private static String render(final java.util.concurrent.Callable<Dataset> read) {
        try {
            final Dataset dataset = read.call();
            final List<List<Object>> rows = new ArrayList<>();

            for (int i = 0; i < dataset.size(); i++) {
                final List<Object> row = new ArrayList<>();

                for (int j = 0; j < dataset.columnCount(); j++) {
                    row.add(dataset.get(i, j));
                }

                rows.add(row);
            }

            return dataset.columnNames() + " " + rows;
        } catch (final Exception e) {
            return e.getClass().getName();
        }
    }

    /** The pre-refactor reading: extractData, with dotted columns patched from the embedded documents. */
    private static Dataset expected(final List<String> names, final List<Document> rows, final Class<?> rowType) {
        return names != null && MongoCollectionSupport.hasDottedName(names) ? MongoCollectionSupport.extractDottedColumns(names, rows, rowType)
                : MongoDBBase.extractData(names, rows, rowType);
    }

    @Test
    public void documentAndMapRows_selectedNames_matchExtractData() {
        for (final Class<?> rowType : List.of(Document.class, Map.class)) {
            for (final List<String> names : NAME_SETS) {
                for (final List<Document> rows : ROW_SETS) {
                    final String expected = render(() -> expected(names, rows, rowType));
                    final String actual = render(() -> executor(rows, new AtomicReference<>()).query(names, FILTER, rowType));

                    assertEquals(expected, actual, () -> rowType.getSimpleName() + " " + names + " " + rows);
                }
            }
        }
    }

    @Test
    public void documentAndMapRows_bsonProjection_matchExtractData() {
        for (final Class<?> rowType : List.of(Document.class, Map.class)) {
            for (final List<Document> rows : ROW_SETS) {
                final AtomicReference<Bson> projection = new AtomicReference<>();
                final Bson include = new Document("a", 1);
                final String expected = render(() -> MongoDBBase.extractData(null, rows, rowType));
                final String actual = render(() -> executor(rows, projection).query(include, FILTER, null, rowType));

                assertEquals(expected, actual, () -> rowType.getSimpleName() + " " + rows);
                assertEquals(include, projection.get());
            }
        }
    }

    /** A {@code Map} subclass keeps going through extractData, so its cells are those of the raw-Map reading here too. */
    @Test
    public void mapSubclassRows_matchRawMapRows() {
        final List<Document> rows = List.of(new Document("a", 1).append("b", "x"), new Document("b", "y"));

        assertEquals(render(() -> executor(rows, new AtomicReference<>()).query(List.of("b", "a"), FILTER, Map.class)),
                render(() -> executor(rows, new AtomicReference<>()).query(List.of("b", "a"), FILTER, LinkedHashMap.class)));
    }

    /** Each name is a column, so a null name fails even when no projection is sent (count 0) and no row is returned. */
    @Test
    public void nullSelectedName_isRejected_evenForZeroCount() {
        for (final Class<?> rowType : List.of(Document.class, Map.class, LinkedHashMap.class)) {
            assertThrows(IllegalArgumentException.class,
                    () -> executor(List.of(), new AtomicReference<>()).query(Arrays.asList("a", null), FILTER, null, 0, 0, rowType), rowType::getName);
        }
    }
}
