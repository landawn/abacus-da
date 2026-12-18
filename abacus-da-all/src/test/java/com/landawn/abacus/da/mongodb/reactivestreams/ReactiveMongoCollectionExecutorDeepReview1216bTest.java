package com.landawn.abacus.da.mongodb.reactivestreams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Publisher;
import org.reactivestreams.Subscriber;

import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.mongodb.client.model.Filters;
import com.mongodb.reactivestreams.client.AggregatePublisher;
import com.mongodb.reactivestreams.client.FindPublisher;
import com.mongodb.reactivestreams.client.MongoCollection;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Deep review 2026-12-16b of the reactive {@link MongoCollectionExecutor}: offline checks against a {@link Proxy}-based fake
 * collection (no Mockito, no live server).
 */
public class ReactiveMongoCollectionExecutorDeepReview1216bTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    /** A bean row type. */
    public static class Item {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    /** Records the find/aggregate calls the executor makes and emits {@code rows} on each subscription. */
    static final class FakeCollection {
        final List<Document> rows;
        final List<String> calls = new ArrayList<>();
        int subscriptions;

        FakeCollection(final Document... rows) {
            this.rows = Arrays.asList(rows);
        }

        @SuppressWarnings("unchecked")
        MongoCollection<Document> collection() {
            final InvocationHandler handler = (proxy, method, args) -> {
                final String name = method.getName();
                calls.add(name);

                switch (name) {
                    case "find":
                        return publisher(FindPublisher.class);
                    case "aggregate":
                        return publisher(AggregatePublisher.class);
                    case "toString":
                        return "FakeCollection";
                    case "hashCode":
                        return System.identityHashCode(proxy);
                    case "equals":
                        return proxy == args[0];
                    default:
                        throw new UnsupportedOperationException(name);
                }
            };

            return (MongoCollection<Document>) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] { MongoCollection.class }, handler);
        }

        @SuppressWarnings("unchecked")
        <P extends Publisher<Document>> P publisher(final Class<P> type) {
            final Object[] self = new Object[1];
            final InvocationHandler handler = (proxy, method, args) -> {
                final String name = method.getName();

                if ("subscribe".equals(name)) {
                    subscriptions++;
                    Flux.fromIterable(rows).subscribe((Subscriber<? super Document>) args[0]);
                    return null;
                } else if ("toString".equals(name)) {
                    return type.getSimpleName();
                } else if ("hashCode".equals(name)) {
                    return System.identityHashCode(proxy);
                } else if ("equals".equals(name)) {
                    return proxy == args[0];
                } else if (method.getReturnType().isInstance(self[0])) {
                    calls.add(type.getSimpleName() + "." + name);
                    return self[0];
                }

                throw new UnsupportedOperationException(name);
            };

            self[0] = Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] { type }, handler);
            return (P) self[0];
        }
    }

    private static final Bson ANY = Filters.exists("_id");

    /** Subscribes twice and returns both results, checking nothing ran before the first subscription. */
    private static <T> List<T> twice(final FakeCollection fake, final Mono<T> mono) {
        assertEquals(0, fake.subscriptions, "nothing may be fetched before subscription");

        final List<T> results = Arrays.asList(mono.block(TIMEOUT), mono.block(TIMEOUT));
        assertEquals(2, fake.subscriptions, "each subscription runs the query again");
        return results;
    }

    /**
     * Each Dataset path collects into a container created per subscription, so subscribing the same cold {@code Mono} twice yields two
     * complete, equal Datasets (a shared container would carry the first subscription's rows or its consumed state into the second).
     */
    @Test
    public void datasetQueriesAreColdAndEachSubscriptionCollectsItsOwnRows() {
        final Document a = new Document("_id", 1).append("name", "a").append("addr", new Document("city", "x"));
        final Document b = new Document("_id", 2).append("name", "b").append("addr", new Document("city", "y"));

        // Document rows without names (inferred columns), with names, a single-value column, bean rows, and dotted bean columns.
        final FakeCollection inferred = new FakeCollection(a, b);
        final List<Dataset> inferredResults = twice(inferred, new MongoCollectionExecutor(inferred.collection()).query(ANY));
        assertEquals(Arrays.asList("_id", "name", "addr"), inferredResults.get(1).columnNames());
        assertEquals(2, inferredResults.get(1).size());
        assertEquals(inferredResults.get(0).getColumn("name"), inferredResults.get(1).getColumn("name"));

        final FakeCollection named = new FakeCollection(a, b);
        final List<Dataset> namedResults = twice(named,
                new MongoCollectionExecutor(named.collection()).query(Arrays.asList("name", "addr.city"), ANY, Document.class));
        assertEquals(Arrays.asList("name", "addr.city"), namedResults.get(1).columnNames());
        assertEquals(Arrays.asList("x", "y"), namedResults.get(1).getColumn("addr.city"));
        assertEquals(namedResults.get(0).getColumn("addr.city"), namedResults.get(1).getColumn("addr.city"));

        final FakeCollection single = new FakeCollection(a, b);
        final List<Dataset> singleResults = twice(single, new MongoCollectionExecutor(single.collection()).query(Arrays.asList("name"), ANY, Holder.class));
        assertEquals(Arrays.asList("name"), singleResults.get(1).columnNames());
        assertEquals(2, singleResults.get(0).size());
        assertEquals(2, singleResults.get(1).size());

        final FakeCollection beans = new FakeCollection(a, b);
        final List<Dataset> beanResults = twice(beans, new MongoCollectionExecutor(beans.collection()).query(Arrays.asList("name"), ANY, Item.class));
        assertEquals(Arrays.asList("a", "b"), beanResults.get(0).getColumn("name"));
        assertEquals(Arrays.asList("a", "b"), beanResults.get(1).getColumn("name"));

        final FakeCollection dotted = new FakeCollection(a, b);
        final List<Dataset> dottedResults = twice(dotted,
                new MongoCollectionExecutor(dotted.collection()).query(Arrays.asList("name", "addr.city"), ANY, Item.class));
        assertEquals(Arrays.asList("x", "y"), dottedResults.get(0).getColumn("addr.city"));
        assertEquals(Arrays.asList("x", "y"), dottedResults.get(1).getColumn("addr.city"));
    }

    /**
     * A null selected name is documented to make the Dataset publisher signal an {@link IllegalArgumentException} on subscription. With
     * {@code count == 0} no projection is sent (so the driver never sees the null name); the Dataset's own column check must still
     * reject it, for Document and bean rows alike, and the call itself must neither throw nor subscribe.
     */
    @Test
    public void nullSelectedNameSignalsOnSubscriptionAlsoForAZeroCount() {
        for (final Class<?> rowType : Arrays.<Class<?>> asList(Document.class, Item.class)) {
            final FakeCollection fake = new FakeCollection();
            final Mono<Dataset> mono = new MongoCollectionExecutor(fake.collection()).query(Arrays.asList((String) null), ANY, null, 0, 0, rowType);

            assertEquals(0, fake.subscriptions);
            final IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> mono.block(TIMEOUT), rowType::getName);
            assertTrue(error.getMessage().contains("column name"), error.getMessage());
        }
    }

    /**
     * A duplicated selected name is signalled on subscription without building (or subscribing) the find publisher: the collection is
     * never asked for a {@code find}.
     */
    @Test
    public void duplicatedSelectedNamesNeverReachTheCollection() {
        final FakeCollection fake = new FakeCollection(new Document("a", 1));
        final Mono<Dataset> mono = new MongoCollectionExecutor(fake.collection()).query(Arrays.asList("a", "a"), ANY, Document.class);

        assertThrows(IllegalArgumentException.class, () -> mono.block(TIMEOUT));
        assertThrows(IllegalArgumentException.class, () -> mono.block(TIMEOUT));
        assertEquals(List.of(), fake.calls);
        assertEquals(0, fake.subscriptions);
    }
}
