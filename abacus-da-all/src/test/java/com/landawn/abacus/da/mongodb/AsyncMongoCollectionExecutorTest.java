package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.bson.Document;
import org.bson.codecs.configuration.CodecConfigurationException;
import org.bson.conversions.Bson;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Answers;

import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.ContinuableFuture;
import com.landawn.abacus.util.stream.Stream;
import com.mongodb.MongoException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Filters;

public class AsyncMongoCollectionExecutorTest extends AsyncMongoCollectionExecutorTestSupport {

    /** Sync-only accessors that intentionally have no async counterpart. */
    private static final List<String> SYNC_ONLY = List.of("coll", "async");

    // ---- Construction and sync() ----

    @SuppressWarnings("unchecked")
    @Test
    public void testConstructorRejectsNullAsyncExecutorEagerly() {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> new AsyncMongoCollectionExecutor(mockCollExecutor, null));
        assertTrue(e.getMessage().contains("asyncExecutor"), e.getMessage());

        final MongoCollection<Document> mockColl = mock(MongoCollection.class);
        assertThrows(IllegalArgumentException.class, () -> new MongoCollectionExecutor(mockColl, null));

        verifyNoInteractions(mockCollExecutor);
        verifyNoInteractions(mockColl);
    }

    @Test
    public void testSync() {
        assertSame(mockCollExecutor, asyncExecutor.sync());
    }

    // ---- Full facade delegation contract ----

    @Test
    public void testEveryPublicSyncOperationHasAnAsyncCounterpartReturningAFuture() throws Exception {
        final List<String> missing = new ArrayList<>();

        for (final Method syncMethod : MongoCollectionExecutor.class.getDeclaredMethods()) {
            if (!Modifier.isPublic(syncMethod.getModifiers()) || Modifier.isStatic(syncMethod.getModifiers()) || syncMethod.isSynthetic()
                    || SYNC_ONLY.contains(syncMethod.getName())) {
                continue;
            }

            try {
                final Method asyncMethod = AsyncMongoCollectionExecutor.class.getMethod(syncMethod.getName(), syncMethod.getParameterTypes());
                assertEquals(ContinuableFuture.class, asyncMethod.getReturnType(), asyncMethod::toGenericString);
                assertEquals(syncMethod.isAnnotationPresent(Deprecated.class), asyncMethod.isAnnotationPresent(Deprecated.class), asyncMethod::toGenericString);
            } catch (final NoSuchMethodException e) {
                missing.add(syncMethod.toGenericString());
            }
        }

        assertEquals(List.of(), missing);
    }

    @Test
    public void testOperationInventoryCoversTheWholeFacade() {
        // 129 public operations besides sync() (= the sync executor's public instance methods minus coll() and async()).
        assertEquals(129, asyncOperations().size(), () -> asyncOperations().toString());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("asyncOperations")
    public void testEveryAsyncOperationDelegatesTheSameOverloadWithTheSameArgumentsInOrder(final Method method) throws Exception {
        final AtomicInteger invocationCount = new AtomicInteger();
        final AtomicReference<Method> delegatedMethod = new AtomicReference<>();
        final AtomicReference<Object[]> delegatedArguments = new AtomicReference<>();
        final AtomicReference<Object> delegatedResult = new AtomicReference<>();

        final MongoCollectionExecutor sync = mock(MongoCollectionExecutor.class, invocation -> {
            invocationCount.incrementAndGet();
            delegatedMethod.set(invocation.getMethod());
            delegatedArguments.set(invocation.getArguments());

            final Class<?> returnType = invocation.getMethod().getReturnType();
            final Object result = returnType == boolean.class ? Boolean.TRUE
                    : returnType == long.class ? Long.valueOf(42L) : Answers.RETURNS_DEFAULTS.answer(invocation);
            delegatedResult.set(result);
            return result;
        });

        final AsyncMongoCollectionExecutor async = new AsyncMongoCollectionExecutor(sync, new AsyncExecutor(Runnable::run));
        final Object[] arguments = argumentsFor(method);

        final ContinuableFuture<?> future = (ContinuableFuture<?>) method.invoke(async, arguments);
        final Object actual = future.get();

        assertEquals(1, invocationCount.get());
        assertEquals(method.getName(), delegatedMethod.get().getName());
        assertArrayEquals(method.getParameterTypes(), delegatedMethod.get().getParameterTypes());
        assertEquals(arguments.length, delegatedArguments.get().length);

        for (int i = 0; i < arguments.length; i++) {
            if (method.getParameterTypes()[i].isPrimitive()) {
                assertEquals(arguments[i], delegatedArguments.get()[i], "argument " + i);
            } else {
                assertSame(arguments[i], delegatedArguments.get()[i], "argument " + i);
            }
        }

        if (delegatedResult.get() instanceof Boolean || delegatedResult.get() instanceof Long) {
            assertEquals(delegatedResult.get(), actual);
        } else {
            assertSame(delegatedResult.get(), actual);
        }
    }

    // ---- Eager argument validation and validation order ----

    @Test
    @SuppressWarnings({ "unchecked", "deprecation" })
    public void testNullArgumentsRejectedEagerlyOnCallingThread() {
        final AsyncExecutor mockAsyncExecutor = mock(AsyncExecutor.class);
        final AsyncMongoCollectionExecutor async = new AsyncMongoCollectionExecutor(mockCollExecutor, mockAsyncExecutor);
        final Bson filter = new Document();
        final String oid = "507f1f77bcf86cd799439011";

        assertThrows(IllegalArgumentException.class, () -> async.exists((Bson) null));
        assertThrows(IllegalArgumentException.class, () -> async.exists((ObjectId) null));
        assertThrows(IllegalArgumentException.class, () -> async.exists((String) null));
        assertThrows(IllegalArgumentException.class, () -> async.count((Bson) null));
        assertThrows(IllegalArgumentException.class, () -> async.get((String) null));
        assertThrows(IllegalArgumentException.class, () -> async.get((ObjectId) null));
        assertThrows(IllegalArgumentException.class, () -> async.get(oid, (Class<Document>) null));
        assertThrows(IllegalArgumentException.class, () -> async.gett((String) null));
        assertThrows(IllegalArgumentException.class, () -> async.findFirst((Bson) null));
        assertThrows(IllegalArgumentException.class, () -> async.findFirst(filter, (Class<Document>) null));
        assertThrows(IllegalArgumentException.class, () -> async.list((Bson) null));
        assertThrows(IllegalArgumentException.class, () -> async.query((Bson) null));
        assertThrows(IllegalArgumentException.class, () -> async.stream((Bson) null));
        assertThrows(IllegalArgumentException.class, () -> async.queryForSingleValue(null, filter, String.class));
        assertThrows(IllegalArgumentException.class, () -> async.queryForSingleValue("p", filter, (Class<String>) null));
        assertThrows(IllegalArgumentException.class, () -> async.watch((Class<Document>) null));
        assertThrows(IllegalArgumentException.class, () -> async.watch((List<Bson>) null));
        assertThrows(IllegalArgumentException.class, () -> async.insertOne(null));
        assertThrows(IllegalArgumentException.class, () -> async.insertMany(null));
        assertThrows(IllegalArgumentException.class, () -> async.insertMany(Collections.emptyList()));
        assertThrows(IllegalArgumentException.class, () -> async.updateOne((Bson) null, (Object) null));
        assertThrows(IllegalArgumentException.class, () -> async.updateOne(filter, (Object) null));
        assertThrows(IllegalArgumentException.class, () -> async.updateOne(filter, (Collection<?>) null));
        assertThrows(IllegalArgumentException.class, () -> async.updateMany(filter, (Object) null));
        assertThrows(IllegalArgumentException.class, () -> async.replaceOne(filter, (Object) null));
        assertThrows(IllegalArgumentException.class, () -> async.deleteOne((Bson) null));
        assertThrows(IllegalArgumentException.class, () -> async.deleteMany((Bson) null));
        assertThrows(IllegalArgumentException.class, () -> async.bulkInsert(null));
        assertThrows(IllegalArgumentException.class, () -> async.bulkWrite(null));
        assertThrows(IllegalArgumentException.class, () -> async.findOneAndUpdate(filter, (Object) null));
        assertThrows(IllegalArgumentException.class, () -> async.findOneAndReplace(filter, (Object) null));
        assertThrows(IllegalArgumentException.class, () -> async.findOneAndDelete((Bson) null));
        assertThrows(IllegalArgumentException.class, () -> async.distinct((String) null, String.class));
        assertThrows(IllegalArgumentException.class, () -> async.distinct("name", (Bson) null, String.class));
        assertThrows(IllegalArgumentException.class, () -> async.aggregate((List<Bson>) null));
        assertThrows(IllegalArgumentException.class, () -> async.groupBy((String) null));
        assertThrows(IllegalArgumentException.class, () -> async.groupBy((Collection<String>) null));
        assertThrows(IllegalArgumentException.class, () -> async.groupByAndCount((String) null));
        assertThrows(IllegalArgumentException.class, () -> async.mapReduce(null, "reduce"));

        verify(mockAsyncExecutor, never()).execute(any(Callable.class));
        verifyNoInteractions(mockCollExecutor);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testReadMethodsRejectNullFilter() {
        final MongoCollection<Document> mockColl = mock(MongoCollection.class);
        final MongoCollectionExecutor syncExec = new MongoCollectionExecutor(mockColl, directExecutor);
        final AsyncMongoCollectionExecutor async = new AsyncMongoCollectionExecutor(syncExec, directExecutor);

        assertThrows(IllegalArgumentException.class, () -> async.findFirst((Bson) null));
        assertThrows(IllegalArgumentException.class, () -> async.findFirst((Bson) null, Document.class));
        assertThrows(IllegalArgumentException.class, () -> async.list((Bson) null));
        assertThrows(IllegalArgumentException.class, () -> async.list((Bson) null, Document.class));
        assertThrows(IllegalArgumentException.class, () -> async.query((Bson) null));
        assertThrows(IllegalArgumentException.class, () -> async.query((Bson) null, Document.class));
        assertThrows(IllegalArgumentException.class, () -> async.stream((Bson) null));
        assertThrows(IllegalArgumentException.class, () -> async.queryForSingleValue("name", (Bson) null, String.class));
        assertThrows(IllegalArgumentException.class, () -> async.count((Bson) null));
        assertThrows(IllegalArgumentException.class, () -> async.exists((Bson) null));
        assertThrows(IllegalArgumentException.class, () -> async.distinct("name", (Bson) null, String.class));

        verify(mockColl, never()).find();
        verify(mockColl, never()).find(any(Bson.class));
        verify(mockColl, never()).countDocuments(any(Bson.class));
    }

    @Test
    public void testValidatesAsyncArgumentsInParameterOrderBeforeSubmittingTask() {
        final AsyncExecutor backingExecutor = mock(AsyncExecutor.class);
        final AsyncMongoCollectionExecutor async = new AsyncMongoCollectionExecutor(mock(MongoCollectionExecutor.class), backingExecutor);

        assertArgument("filter", () -> async.findFirst((Bson) null, null));
        assertArgument("filter", () -> async.queryForSingleValue("name", null, null));
        assertArgument("update", () -> async.findOneAndUpdate(new Document(), (Object) null, (Class<?>) null));
        verifyNoInteractions(backingExecutor);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testPaginatedOverloadsRejectNegativeOffsetAndCountEagerlyBeforeRowTypeAndSubmission() {
        final MongoCollectionExecutor mockSync = mock(MongoCollectionExecutor.class);
        final AsyncExecutor mockAsync = mock(AsyncExecutor.class);
        final AsyncMongoCollectionExecutor async = new AsyncMongoCollectionExecutor(mockSync, mockAsync);
        final Bson filter = Filters.empty();
        final Collection<String> props = List.of("name");
        final Bson projection = new Document("name", 1);
        final Bson sort = new Document("name", 1);

        final List<Executable> negativeOffsetCalls = List.of(() -> async.list(filter, -1, 10, null), () -> async.list(props, filter, -1, 10, null),
                () -> async.list(props, filter, sort, -1, 10, null), () -> async.list(projection, filter, sort, -1, 10, null),
                () -> async.query(filter, -1, 10, null), () -> async.query(props, filter, -1, 10, null), () -> async.query(props, filter, sort, -1, 10, null),
                () -> async.query(projection, filter, sort, -1, 10, null), () -> async.stream(filter, -1, 10, null),
                () -> async.stream(props, filter, -1, 10, null), () -> async.stream(props, filter, sort, -1, 10, null),
                () -> async.stream(projection, filter, sort, -1, 10, null));

        for (final Executable call : negativeOffsetCalls) {
            assertArgument("offset", call);
        }

        final List<Executable> negativeCountCalls = List.of(() -> async.list(filter, 0, -1, null), () -> async.list(props, filter, 0, -1, null),
                () -> async.list(props, filter, sort, 0, -1, null), () -> async.list(projection, filter, sort, 0, -1, null),
                () -> async.query(filter, 0, -1, null), () -> async.query(props, filter, 0, -1, null), () -> async.query(props, filter, sort, 0, -1, null),
                () -> async.query(projection, filter, sort, 0, -1, null), () -> async.stream(filter, 0, -1, null),
                () -> async.stream(props, filter, 0, -1, null), () -> async.stream(props, filter, sort, 0, -1, null),
                () -> async.stream(projection, filter, sort, 0, -1, null));

        for (final Executable call : negativeCountCalls) {
            assertArgument("count", call);
        }

        verify(mockAsync, never()).execute(any(Callable.class));
        verifyNoInteractions(mockSync);
    }

    // ---- Scheduling, deferred argument evaluation, and future failure semantics ----

    @Test
    void submitsWorkWithoutCallingTheSyncExecutorUntilTheTaskRuns() throws Exception {
        final AtomicReference<Runnable> submitted = new AtomicReference<>();
        final AsyncExecutor scheduler = new AsyncExecutor(submitted::set);
        final AsyncMongoCollectionExecutor deferred = new AsyncMongoCollectionExecutor(mockCollExecutor, scheduler);
        final Document filter = new Document("status", "active");
        when(mockCollExecutor.count(filter)).thenReturn(7L);

        final ContinuableFuture<Long> result = deferred.count(filter);

        assertFalse(result.isDone());
        assertNotNull(submitted.get());
        verifyNoInteractions(mockCollExecutor);
        submitted.get().run();
        assertEquals(7L, result.get(1, TimeUnit.SECONDS));
        verify(mockCollExecutor).count(filter);
        verifyNoMoreInteractions(mockCollExecutor);
    }

    @Test
    public void testSyncFailureSurfacesAsFutureCompletionException() throws Exception {
        final AsyncExecutor realExecutor = new AsyncExecutor(1, 1, 0L, TimeUnit.SECONDS);

        try {
            final AsyncMongoCollectionExecutor async = new AsyncMongoCollectionExecutor(mockCollExecutor, realExecutor);
            final MongoException failure = new MongoException("boom");
            final Document filter = new Document("k", "v");
            when(mockCollExecutor.count(filter)).thenThrow(failure);

            final ContinuableFuture<Long> future = async.count(filter);

            final ExecutionException e = assertThrows(ExecutionException.class, () -> future.get(5, TimeUnit.SECONDS));
            assertSame(failure, e.getCause());
            verify(mockCollExecutor).count(filter);
        } finally {
            realExecutor.shutdown();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testArgumentsAreReadOnlyWhenTheSubmittedTaskRuns() throws Exception {
        final AtomicReference<Runnable> submitted = new AtomicReference<>();
        final MongoCollection<Document> mockColl = mock(MongoCollection.class);
        final AsyncMongoCollectionExecutor deferred = new AsyncMongoCollectionExecutor(new MongoCollectionExecutor(mockColl, directExecutor),
                new AsyncExecutor(submitted::set));
        final List<Integer> sizesSeen = new ArrayList<>();
        when(mockColl.insertMany(anyList())).thenAnswer(inv -> {
            sizesSeen.add(((List<?>) inv.getArgument(0)).size());
            return null;
        });

        final List<Document> cleared = new ArrayList<>(List.of(new Document("a", 1)));
        final ContinuableFuture<?> clearedFuture = deferred.insertMany(cleared);
        cleared.clear();
        submitted.get().run();

        final List<Document> grown = new ArrayList<>(List.of(new Document("b", 1)));
        final ContinuableFuture<?> grownFuture = deferred.insertMany(grown);
        grown.add(new Document("b", 2));
        submitted.get().run();

        assertAll(() -> assertInstanceOf(IllegalArgumentException.class, assertThrows(ExecutionException.class, clearedFuture::get).getCause()), () -> {
            grownFuture.get();
            assertEquals(List.of(2), sizesSeen);
        });
    }

    @Test
    public void testMapOverAStreamFutureReappliesTheFunctionOnEveryGet() throws Exception {
        final Document filter = new Document("k", "v");
        when(mockCollExecutor.stream(filter)).thenReturn(Stream.of(new Document("a", 1), new Document("a", 2)));

        final ContinuableFuture<List<Document>> mapped = asyncExecutor.stream(filter).map(Stream::toList);

        assertEquals(2, mapped.get().size());
        assertInstanceOf(IllegalStateException.class, assertThrows(ExecutionException.class, mapped::get).getCause());
        verify(mockCollExecutor).stream(filter);
    }

    @Test
    public void testWatchWithRowTypeDeliversTheDriverCodecLookupFailureThroughTheFuture() {
        try (MongoClient client = MongoClients.create("mongodb://localhost:1/?serverSelectionTimeoutMS=100&connectTimeoutMS=100")) {
            final AsyncMongoCollectionExecutor plainRegistry = new MongoCollectionExecutor(client.getDatabase("test").getCollection("c"), directExecutor)
                    .async();
            final AsyncMongoCollectionExecutor frameworkRegistry = new MongoCollectionExecutor(new MongoDB(client.getDatabase("test")).db().getCollection("c"),
                    directExecutor).async();

            final ContinuableFuture<?> byClass = plainRegistry.watch(TestEntity.class);
            final ContinuableFuture<?> byPipeline = plainRegistry.watch(Collections.<Bson> emptyList(), TestEntity.class);

            assertAll(() -> assertInstanceOf(CodecConfigurationException.class, assertThrows(ExecutionException.class, byClass::get).getCause()),
                    () -> assertInstanceOf(CodecConfigurationException.class, assertThrows(ExecutionException.class, byPipeline::get).getCause()),
                    () -> assertNotNull(frameworkRegistry.watch(TestEntity.class).get()));
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testTypedFindOneAndWriteFailsItsFutureOnlyAfterTheWriteWasSent() {
        final MongoCollection<Document> mockColl = mock(MongoCollection.class);
        final AsyncMongoCollectionExecutor async = new MongoCollectionExecutor(mockColl, directExecutor).async();
        final Document filter = new Document("k", 1);
        final Document update = new Document("$set", new Document("z", 7));
        final Document replacement = new Document("k", 1).append("r", 1);
        final Document twoFields = new Document("_id", 1).append("x", 1).append("y", 2);
        when(mockColl.findOneAndDelete(filter)).thenReturn(twoFields);
        when(mockColl.findOneAndUpdate(filter, update)).thenReturn(twoFields);
        when(mockColl.findOneAndReplace(filter, replacement)).thenReturn(twoFields);

        final ContinuableFuture<Integer> deleted = async.findOneAndDelete(filter, Integer.class);
        final ContinuableFuture<Integer> updated = async.findOneAndUpdate(filter, update, Integer.class);
        final ContinuableFuture<Integer> replaced = async.findOneAndReplace(filter, replacement, Integer.class);

        assertAll(() -> assertInstanceOf(IllegalArgumentException.class, assertThrows(ExecutionException.class, deleted::get).getCause()),
                () -> assertInstanceOf(IllegalArgumentException.class, assertThrows(ExecutionException.class, updated::get).getCause()),
                () -> assertInstanceOf(IllegalArgumentException.class, assertThrows(ExecutionException.class, replaced::get).getCause()),
                () -> verify(mockColl).findOneAndDelete(filter), () -> verify(mockColl).findOneAndUpdate(filter, update),
                () -> verify(mockColl).findOneAndReplace(filter, replacement));
    }

    @Test
    public void testAggregateNullStageFailsTheFutureNotTheCallSite() {
        try (MongoClient client = MongoClients.create("mongodb://localhost:1/?serverSelectionTimeoutMS=100&connectTimeoutMS=100")) {
            final AsyncMongoCollectionExecutor async = new MongoCollectionExecutor(new MongoDB(client.getDatabase("test")).db().getCollection("c"),
                    directExecutor).async();

            final ContinuableFuture<?> lastNull = async.aggregate(Arrays.asList(new Document("$match", new Document()), null));
            final ContinuableFuture<?> firstNull = async.aggregate(Arrays.asList(null, new Document("$match", new Document())), Document.class);

            assertAll(() -> assertInstanceOf(IllegalArgumentException.class, assertThrows(ExecutionException.class, lastNull::get).getCause()),
                    () -> assertInstanceOf(IllegalArgumentException.class, assertThrows(ExecutionException.class, firstNull::get).getCause()),
                    () -> assertThrows(IllegalArgumentException.class, () -> async.aggregate((List<Bson>) null)));
        }
    }

    // ---- Helpers ----

    private static void assertArgument(final String parameter, final Executable action) {
        final IllegalArgumentException exception = assertThrows(IllegalArgumentException.class, action);
        assertTrue(exception.getMessage().contains(parameter), exception.getMessage());
    }

    private static List<Method> asyncOperations() {
        return Arrays.stream(AsyncMongoCollectionExecutor.class.getDeclaredMethods())
                .filter(m -> Modifier.isPublic(m.getModifiers()) && !m.isSynthetic() && !"sync".equals(m.getName()))
                .sorted(Comparator.comparing(Method::toGenericString))
                .toList();
    }

    private static Object[] argumentsFor(final Method method) throws Exception {
        final Class<?>[] types = method.getParameterTypes();
        final Object[] arguments = new Object[types.length];

        for (int i = 0; i < types.length; i++) {
            arguments[i] = argumentFor(types[i], i);
        }

        return arguments;
    }

    private static Object argumentFor(final Class<?> type, final int index) throws Exception {
        if (type == String.class) {
            return new String("507f1f77bcf86cd79943901" + index);
        } else if (type == int.class) {
            return 10 + index;
        } else if (type == ObjectId.class) {
            return new ObjectId();
        } else if (type == Class.class) {
            return Document.class;
        } else if (Bson.class.isAssignableFrom(type) || type == Object.class) {
            return new Document("p" + index, index);
        } else if (Collection.class.isAssignableFrom(type)) {
            final List<Object> list = new ArrayList<>();
            list.add(new Document("p" + index, index));
            return list;
        } else if (type.getName().startsWith("com.mongodb.client.model.")) {
            return type.getDeclaredConstructor().newInstance();
        }

        throw new AssertionError("Unhandled parameter type: " + type);
    }
}
