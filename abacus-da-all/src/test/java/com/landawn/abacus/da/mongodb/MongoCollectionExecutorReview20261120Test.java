package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.ref.Reference;
import java.lang.ref.WeakReference;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import com.mongodb.ServerAddress;
import com.mongodb.ServerCursor;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;

/**
 * Regression tests for a set of 2026-11-20 fixes of {@link MongoCollectionExecutor}.
 */
public class MongoCollectionExecutorReview20261120Test {

    /** An empty cursor that counts its {@code close()} calls into a shared counter (so the test need not reference the cursor). */
    private static final class CountingCursor implements MongoCursor<Object> {
        private final AtomicInteger closes;

        CountingCursor(final AtomicInteger closes) {
            this.closes = closes;
        }

        @Override
        public void close() {
            closes.incrementAndGet();
        }

        @Override
        public boolean hasNext() {
            return false;
        }

        @Override
        public Object next() {
            throw new java.util.NoSuchElementException();
        }

        @Override
        public int available() {
            return 0;
        }

        @Override
        public Object tryNext() {
            return null;
        }

        @Override
        public ServerCursor getServerCursor() {
            return null;
        }

        @Override
        public ServerAddress getServerAddress() {
            return null;
        }
    }

    private static Runnable closeHandler(final MongoCursor<?> cursor) throws Exception {
        final Method method = MongoCollectionExecutor.class.getDeclaredMethod("closeHandler", MongoCursor.class);
        method.setAccessible(true);

        return (Runnable) method.invoke(null, cursor);
    }

    /**
     * The close handler of a stream over a cursor closes the cursor exactly once however often it runs, and drops its
     * reference to the cursor on the first run, so a closed stream that is still retained does not keep the closed cursor
     * (and the batch of documents it decoded) reachable. The earlier code's handler ({@code Fn.close} of a cursor scope) also closed once
     * but kept the cursor reachable for the life of the stream (this test fails there on the reachability check).
     */
    @Test
    public void closeHandler_closesTheCursorOnceAndReleasesIt() throws Exception {
        final AtomicInteger closes = new AtomicInteger();
        MongoCursor<?> cursor = new CountingCursor(closes);
        final WeakReference<MongoCursor<?>> cursorRef = new WeakReference<>(cursor);
        final Runnable handler = closeHandler(cursor);
        cursor = null;

        handler.run();
        handler.run();
        handler.run();

        assertEquals(1, closes.get(), "the cursor is closed once");

        for (int i = 0; i < 50 && cursorRef.get() != null; i++) {
            System.gc();
            Thread.sleep(10);
        }

        assertNull(cursorRef.get(), "the run handler must not keep the closed cursor reachable");
        // keep the handler reachable up to here, as a retained closed stream keeps it
        Reference.reachabilityFence(handler);
    }

    @SuppressWarnings("unchecked")
    private static MongoCollectionExecutor executorOver(final List<Document> rows) {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final FindIterable<Document> find = mock(FindIterable.class);
        when(collection.find(any(Bson.class))).thenReturn(find);
        when(find.projection(any())).thenReturn(find);
        when(find.sort(any())).thenReturn(find);
        when(find.skip(anyInt())).thenReturn(find);
        when(find.limit(anyInt())).thenReturn(find);
        MongoIterableStubs.stubRows(find, rows);

        return new MongoCollectionExecutor(collection, MongoDBBase.DEFAULT_ASYNC_EXECUTOR);
    }

    /**
     * {@code stream(Collection, ...)} with a repeated single field name ({@code ["name", "name"]}, projected once) and a
     * single-value row type reads that field, not the document's {@code _id}: a document lacking the field yields a
     * {@code null} element. Covers the sync stream overloads and the async {@code stream} that delegates to them. The earlier code's
     * {@code toEntity(rowType, selectPropNames)} only took the single-field path for a one-element name list, so the
     * repeated name fell back to readRow's {@code _id} fallback and emitted the ObjectId's hex text (this test fails there; the fix
     * predates the 2026-11-20 round, so the test is a guard for it).
     */
    @Test
    public void stream_repeatedSingleFieldName_readsThatFieldNotTheId() throws Exception {
        final ObjectId id = new ObjectId("507f1f77bcf86cd799439011");
        final List<Document> rows = Arrays.asList(new Document("_id", id), new Document("_id", id).append("name", "x"));
        final List<String> names = Arrays.asList("name", "name");
        final Document filter = new Document();
        final List<String> expected = Arrays.asList(null, "x");

        assertEquals(expected, executorOver(rows).stream(names, filter, String.class).toList());
        assertEquals(expected, executorOver(rows).stream(names, filter, 0, 10, String.class).toList());
        assertEquals(expected, executorOver(rows).stream(names, filter, null, String.class).toList());
        assertEquals(expected, executorOver(rows).stream(names, filter, null, 0, 10, String.class).toList());
        assertEquals(expected, executorOver(rows).async().stream(names, filter, String.class).get().toList());

        // Neighbour: a single-element list behaves the same, and a Document row type still receives the whole documents.
        assertEquals(expected, executorOver(rows).stream(List.of("name"), filter, String.class).toList());
        assertEquals(2, executorOver(rows).stream(names, filter, Document.class).toList().size());
    }
}
