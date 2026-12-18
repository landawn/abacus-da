package com.landawn.abacus.da.mongodb;

import static org.mockito.Mockito.mock;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Answers;

import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.ContinuableFuture;

/**
 * Pins the async facade's delegation contract for every public method: each async overload exists for every public sync
 * operation and forwards to the sync overload with the same name and parameter types, passing its arguments unchanged and
 * in the same order, and completes with exactly the value that overload returned.
 */
public class AsyncMongoCollectionExecutorDeepReview1216bTest {

    /** Sync-only accessors that intentionally have no async counterpart. */
    private static final List<String> SYNC_ONLY = List.of("coll", "async");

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
                Assertions.assertEquals(ContinuableFuture.class, asyncMethod.getReturnType(), asyncMethod::toGenericString);
                Assertions.assertEquals(syncMethod.isAnnotationPresent(Deprecated.class), asyncMethod.isAnnotationPresent(Deprecated.class),
                        asyncMethod::toGenericString);
            } catch (final NoSuchMethodException e) {
                missing.add(syncMethod.toGenericString());
            }
        }

        Assertions.assertEquals(List.of(), missing);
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
            // Non-default primitives so that a delegation to a different overload (or a hard-coded value) is visible.
            final Object result = returnType == boolean.class ? Boolean.TRUE
                    : returnType == long.class ? Long.valueOf(42L) : Answers.RETURNS_DEFAULTS.answer(invocation);
            delegatedResult.set(result);
            return result;
        });

        final AsyncMongoCollectionExecutor async = new AsyncMongoCollectionExecutor(sync, new AsyncExecutor(Runnable::run));
        final Object[] arguments = argumentsFor(method);

        final ContinuableFuture<?> future = (ContinuableFuture<?>) method.invoke(async, arguments);
        final Object actual = future.get();

        Assertions.assertEquals(1, invocationCount.get());
        Assertions.assertEquals(method.getName(), delegatedMethod.get().getName());
        Assertions.assertArrayEquals(method.getParameterTypes(), delegatedMethod.get().getParameterTypes());
        Assertions.assertEquals(arguments.length, delegatedArguments.get().length);

        for (int i = 0; i < arguments.length; i++) {
            if (method.getParameterTypes()[i].isPrimitive()) {
                Assertions.assertEquals(arguments[i], delegatedArguments.get()[i], "argument " + i);
            } else {
                Assertions.assertSame(arguments[i], delegatedArguments.get()[i], "argument " + i);
            }
        }

        if (delegatedResult.get() instanceof Boolean || delegatedResult.get() instanceof Long) {
            Assertions.assertEquals(delegatedResult.get(), actual);
        } else {
            Assertions.assertSame(delegatedResult.get(), actual);
        }
    }

    @Test
    public void testOperationInventoryCoversTheWholeFacade() {
        // 129 public operations besides sync() (= the sync executor's public instance methods minus coll() and async()).
        Assertions.assertEquals(129, asyncOperations().size(), () -> asyncOperations().toString());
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

    /**
     * A fresh, distinct, valid value per parameter position, so that a swapped or dropped argument is detected by identity
     * (or, for {@code int}, by value).
     */
    private static Object argumentFor(final Class<?> type, final int index) throws Exception {
        if (type == String.class) {
            // A valid ObjectId hex string doubles as a non-empty property name, field name or JavaScript function text.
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
