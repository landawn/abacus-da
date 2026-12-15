package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;
import java.util.concurrent.ExecutionException;
import java.util.function.Consumer;

import org.bson.BsonString;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.Binary;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.MutableBoolean;
import com.landawn.abacus.util.MutableInt;
import com.landawn.abacus.util.Pair;
import com.landawn.abacus.util.Triple;
import com.mongodb.client.AggregateIterable;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;

/**
 * Pins the Dataset {@code query} overloads of {@link MongoCollectionExecutor}, {@link AsyncMongoCollectionExecutor} and
 * {@link MongoCollectionMapper} for a single-value row type (everything {@code checkResultClass} accepts that is neither a bean
 * nor a Map): the one column is named after the one field of the returned documents (never {@code value}), an unprojected
 * document (which always carries {@code _id}) is rejected once the rows are fetched, two selected fields are rejected per
 * returned document, and {@code MutableInt} / {@code Pair} are rejected before the query runs. Also pins which validation of
 * {@code groupByAndCount(Collection, Class)} wins, and the async {@code groupBy(Collection, Class)} dotted-fields exception.
 */
public class MongoCollectionExecutorFix20261208Test {

    private static final Document FILTER = new Document();
    private static final Bson PROJECTION = new Document("v", 1).append("_id", 0);
    private static final Bson EXCLUDE_ID = new Document("_id", 0);

    /** A mocked collection whose find chain yields {@code rows} on every read. */
    private static final class Fixture {
        final MongoCollection<Document> collection;
        final MongoCollectionExecutor executor;

        @SuppressWarnings("unchecked")
        Fixture(final List<Document> rows) {
            collection = mock(MongoCollection.class);
            final FindIterable<Document> find = mock(FindIterable.class);
            when(collection.find(any(Bson.class))).thenReturn(find);
            when(find.projection(any())).thenReturn(find);
            when(find.sort(any())).thenReturn(find);
            when(find.skip(anyInt())).thenReturn(find);
            when(find.limit(anyInt())).thenReturn(find);
            MongoIterableStubs.stubRows(find, rows);
            executor = new MongoCollectionExecutor(collection, MongoDBBase.DEFAULT_ASYNC_EXECUTOR);
        }
    }

    /** One single-value row type, the value stored in field {@code v}, and a check of the cell read from it. */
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

    private static void assertAsyncIae(final String expectedPart, final Executable call) {
        final ExecutionException e = assertThrows(ExecutionException.class, call);
        assertInstanceOf(IllegalArgumentException.class, e.getCause(), String.valueOf(e.getCause()));
        assertTrue(e.getCause().getMessage().contains(expectedPart), e.getCause().getMessage());
    }

    /**
     * A {@code Bson} projection that leaves one field ({@code {v: ...}}) fills the column {@code v} with the converted value, for
     * every single-value row type, in both {@code Bson}-projection overloads, async and through the mapper. On abacus-common
     * 8.3.5 the projection overloads failed for {@code Holder}, {@code MutableBoolean} and {@code Triple} with "Unsupported row
     * type" (8.3.4 named the column {@code value}), and {@code GregorianCalendar} / {@code ByteBuffer} were rejected.
     */
    @Test
    public void query_bsonProjection_singleValueRowType_namesTheColumnAfterTheField() throws Exception {
        for (final Case c : cases()) {
            final List<Document> rows = List.of(new Document("v", c.stored()));

            assertSingleColumn(c, "v", new Fixture(rows).executor.query(PROJECTION, FILTER, null, c.rowType()));
            assertSingleColumn(c, "v", new Fixture(rows).executor.query(PROJECTION, FILTER, null, 0, 10, c.rowType()));
            assertSingleColumn(c, "v", new Fixture(rows).executor.async().query(PROJECTION, FILTER, null, c.rowType()).get());
            assertSingleColumn(c, "v", new Fixture(rows).executor.async().query(PROJECTION, FILTER, null, 0, 10, c.rowType()).get());
            assertSingleColumn(c, "v", new MongoCollectionMapper<>(new Fixture(rows).executor, c.rowType()).query(PROJECTION, FILTER, null));
        }
    }

    /**
     * One selected field over an unprojected document ({@code {_id, v}}) gives the column {@code v} (guard: unchanged by the
     * abacus-common bump, except that {@code GregorianCalendar}, {@code ByteBuffer} and {@code TimeZone} were not all readable).
     */
    @Test
    public void query_oneSelectedField_singleValueRowType_readsThatField() throws Exception {
        for (final Case c : cases()) {
            final List<Document> rows = List.of(new Document("_id", 1).append("v", c.stored()));
            final List<String> names = List.of("v");

            assertSingleColumn(c, "v", new Fixture(rows).executor.query(names, FILTER, c.rowType()));
            assertSingleColumn(c, "v", new Fixture(rows).executor.query(names, FILTER, 0, 10, c.rowType()));
            assertSingleColumn(c, "v", new Fixture(rows).executor.query(names, FILTER, null, c.rowType()));
            assertSingleColumn(c, "v", new Fixture(rows).executor.query(names, FILTER, null, 0, 10, c.rowType()));
            assertSingleColumn(c, "v", new Fixture(rows).executor.async().query(names, FILTER, c.rowType()).get());
            assertSingleColumn(c, "v", new MongoCollectionMapper<>(new Fixture(rows).executor, c.rowType()).query(names, FILTER));
        }
    }

    /**
     * The overloads without a projection or selected names read a stored document, which always carries {@code _id}: a
     * single-value row type is rejected once the rows are fetched, with the documented message (8.3.5 before the fix:
     * "Unsupported row type" for Holder/MutableBoolean/Triple), also with empty selected names, async and through the mapper.
     */
    @Test
    public void query_filterOnly_singleValueRowType_rejectsTheIdColumn() {
        final String expected = "against the columns [_id, v]: a scalar row needs exactly one column";

        for (final Case c : cases()) {
            final List<Document> rows = List.of(new Document("_id", 1).append("v", c.stored()));

            assertIae(expected, () -> new Fixture(rows).executor.query(FILTER, c.rowType()));
            assertIae(expected, () -> new Fixture(rows).executor.query(FILTER, 0, 10, c.rowType()));
            assertIae(expected, () -> new Fixture(rows).executor.query((Bson) null, FILTER, null, c.rowType()));
            assertIae(expected, () -> new Fixture(rows).executor.query(List.of(), FILTER, c.rowType()));
            assertIae(expected, () -> new Fixture(rows).executor.query((List<String>) null, FILTER, null, 0, 10, c.rowType()));
            assertAsyncIae(expected, () -> new Fixture(rows).executor.async().query(FILTER, c.rowType()).get());
            assertIae(expected, () -> new MongoCollectionMapper<>(new Fixture(rows).executor, c.rowType()).query(FILTER));
        }
    }

    /** A document holding nothing but {@code _id} is read through the column {@code _id} (8.3.5 before the fix: "Unsupported row type"). */
    @Test
    public void query_filterOnly_idOnlyDocument_readsTheIdColumn() throws Exception {
        final List<Document> rows = List.of(new Document("_id", 7));

        final Dataset holder = new Fixture(rows).executor.query(FILTER, Holder.class);
        assertEquals(List.of("_id"), holder.columnNames());
        assertEquals(7, ((Holder<?>) holder.get(0, 0)).value());

        final Dataset flag = new Fixture(List.of(new Document("_id", true))).executor.async().query(FILTER, MutableBoolean.class).get();
        assertEquals(List.of("_id"), flag.columnNames());
        assertTrue(((MutableBoolean) flag.get(0, 0)).value());
    }

    /**
     * Two or more selected fields (or a projection leaving two fields) cannot be read into a single-value row type: a returned
     * document is rejected with "multiple non-_id fields" (also when a selected field is missing from it), or with "a scalar row
     * needs exactly one column" when {@code _id} is selected.
     */
    @Test
    public void query_twoFields_singleValueRowType_rejectsTheDocument() {
        final String multiple = "Cannot convert document with multiple non-_id fields to single-value type";

        for (final Case c : cases()) {
            final List<Document> rows = List.of(new Document("_id", 1).append("v", c.stored()));

            assertIae(multiple, () -> new Fixture(rows).executor.query(List.of("v", "w"), FILTER, c.rowType()));
            assertIae(multiple, () -> new Fixture(rows).executor.query(List.of("v", "w"), FILTER, 0, 10, c.rowType()));
            assertIae(multiple, () -> new Fixture(rows).executor.query(List.of("v", "w"), FILTER, null, c.rowType()));
            assertIae(multiple, () -> new Fixture(rows).executor.query(List.of("v", "w"), FILTER, null, 0, 10, c.rowType()));
            assertAsyncIae(multiple, () -> new Fixture(rows).executor.async().query(List.of("v", "w"), FILTER, c.rowType()).get());
            assertIae(multiple, () -> new MongoCollectionMapper<>(new Fixture(rows).executor, c.rowType()).query(List.of("v", "w"), FILTER));
            assertIae("a scalar row needs exactly one column", () -> new Fixture(rows).executor.query(List.of("v", "_id"), FILTER, c.rowType()));

            final List<Document> twoFields = List.of(new Document("v", c.stored()).append("w", c.stored()));
            assertIae(multiple, () -> new Fixture(twoFields).executor.query(EXCLUDE_ID, FILTER, null, c.rowType()));
        }
    }

    /** {@code MutableInt} and {@code Pair} are no supported row type: rejected before the query is sent. */
    @Test
    public void query_unsupportedRowType_rejectedBeforeTheQuery() {
        for (final Class<?> rowType : List.<Class<?>> of(MutableInt.class, Pair.class)) {
            final Fixture fixture = new Fixture(List.of(new Document("_id", 1).append("v", 5)));

            assertIae("The target class must be an entity class", () -> fixture.executor.query(FILTER, rowType));
            assertIae("The target class must be an entity class", () -> fixture.executor.query(PROJECTION, FILTER, null, rowType));
            assertIae("The target class must be an entity class", () -> fixture.executor.query(List.of("v"), FILTER, rowType));
            verify(fixture.collection, never()).find(any(Bson.class));
        }
    }

    /**
     * {@code groupByAndCount(Collection, Class)} validates each name in order, its path syntax first: for
     * {@code ["a..b", "count"]} and {@code ["count..x"]} the path error wins over the count-column conflict, while for
     * {@code ["count", "a..b"]} the earlier name's conflict wins. Nothing is sent.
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
        verify(fixture.collection, never()).aggregate(anyList(), eq(Document.class));
    }

    /**
     * The async {@code groupBy(Collection, Class)} reads dotted fields under one top-level field as the single nested document,
     * converted as a whole (its JSON text for {@code String}), as the sync twin documents.
     */
    @Test
    @SuppressWarnings("unchecked")
    public void asyncGroupBy_dottedFieldsUnderOneParent_convertTheNestedDocument() throws Exception {
        final Fixture fixture = new Fixture(List.of());
        final AggregateIterable<Document> aggregate = mock(AggregateIterable.class);
        when(fixture.collection.aggregate(anyList(), eq(Document.class))).thenReturn(aggregate);
        when(fixture.collection.aggregate(anyList())).thenReturn(aggregate);
        MongoIterableStubs.stubRows(aggregate, List.of(new Document("a", new Document("b", 1).append("c", 2))));

        final List<String> groups = fixture.executor.async().groupBy(List.of("a.b", "a.c"), String.class).get().toList();
        assertEquals(1, groups.size(), groups.toString());
        assertEquals(new Document("b", 1).append("c", 2), Document.parse(groups.get(0)));
    }
}
