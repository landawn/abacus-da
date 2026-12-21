package com.landawn.abacus.da.mongodb.reactivestreams;

import static org.mockito.Mockito.mock;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Parameter;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Proxy;
import java.lang.reflect.TypeVariable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.Date;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.reactivestreams.Publisher;
import org.reactivestreams.Subscriber;

import com.landawn.abacus.annotation.Beta;
import com.landawn.abacus.da.mongodb.MongoCollectionSupport;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.InsertOneModel;
import com.mongodb.client.model.WriteModel;
import com.mongodb.reactivestreams.client.ChangeStreamPublisher;
import com.mongodb.reactivestreams.client.MongoCollection;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Pins the reactive mapper's contract for every public operation: each one forwards to the matching reactive executor overload
 * (the one that takes the mapper's row type when it exists) with its arguments unchanged and in order, returns exactly the
 * executor's publisher (so no subscription happens and nothing is added before the caller subscribes), and has the same
 * signature and {@code @Beta}/{@code @Deprecated} markers as its blocking {@code mongodb.MongoCollectionMapper} twin. Also
 * checks, against a real executor over a {@link Proxy} collection, that every operation is cold and that the documented eager
 * {@code filter}/{@code objectId} validation really throws at the call site.
 */
public class MongoCollectionMapperDeepReview1216bTest {

    /** Blocking-only operations: the reactive mapper deliberately has no {@code gett}, {@code stream} or {@code queryForSingleNonNull}. */
    private static final Set<String> BLOCKING_ONLY = Set.of("gett", "stream", "queryForSingleNonNull");

    private static final String HEX_ID = "507f1f77bcf86cd799439011";

    public static class Person {
        private String id;
        private String name;
        private int age;

        public Person() {
        }

        Person(final String name, final int age) {
            this.name = name;
            this.age = age;
        }

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public int getAge() {
            return age;
        }

        public void setAge(final int age) {
            this.age = age;
        }
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Delegation inventory (mock executor)
    // ---------------------------------------------------------------------------------------------------------------------

    @ParameterizedTest(name = "{0}")
    @MethodSource("delegatingOperations")
    public void testEveryOperationDelegatesTheMatchingExecutorOverloadWithTheSameArgumentsInOrder(final Method method) throws Exception {
        final AtomicInteger invocationCount = new AtomicInteger();
        final AtomicReference<Method> delegatedMethod = new AtomicReference<>();
        final AtomicReference<Object[]> delegatedArguments = new AtomicReference<>();
        final AtomicReference<Object> delegatedResult = new AtomicReference<>();

        final MongoCollectionExecutor executor = mock(MongoCollectionExecutor.class, invocation -> {
            invocationCount.incrementAndGet();
            delegatedMethod.set(invocation.getMethod());
            delegatedArguments.set(invocation.getArguments());

            // A distinct, never-subscribed publisher, so that wrapping (or subscribing) it in the mapper is visible.
            final Class<?> returnType = invocation.getMethod().getReturnType();
            final Object result = Flux.class.isAssignableFrom(returnType) ? Flux.error(new AssertionError("subscribed"))
                    : ChangeStreamPublisher.class.isAssignableFrom(returnType) ? mock(ChangeStreamPublisher.class)
                            : Mono.error(new AssertionError("subscribed"));
            delegatedResult.set(result);
            return result;
        });

        final MongoCollectionMapper<Person> mapper = new MongoCollectionMapper<>(executor, Person.class);
        final Object[] arguments = argumentsFor(method, false);

        final Object actual = method.invoke(mapper, arguments);

        final Method expected = expectedExecutorMethod(method);
        final boolean appendsRowType = expected.getParameterCount() == method.getParameterCount() + 1;

        Assertions.assertEquals(1, invocationCount.get());
        Assertions.assertEquals(expected, delegatedMethod.get());
        Assertions.assertEquals(expected.getParameterCount(), delegatedArguments.get().length);

        for (int i = 0; i < arguments.length; i++) {
            if (method.getParameterTypes()[i].isPrimitive()) {
                Assertions.assertEquals(arguments[i], delegatedArguments.get()[i], "argument " + i);
            } else {
                Assertions.assertSame(arguments[i], delegatedArguments.get()[i], "argument " + i);
            }
        }

        if (appendsRowType) {
            Assertions.assertSame(Person.class, delegatedArguments.get()[arguments.length], "row type");
        }

        Assertions.assertSame(delegatedResult.get(), actual);
    }

    @Test
    public void testOperationInventoryCoversTheWholeMapper() {
        // 92 public methods: collectionExecutor() + the 2 distinct overloads (routed through aggregate) + 89 plain delegations.
        Assertions.assertEquals(92, publicMethods(MongoCollectionMapper.class).size());
        Assertions.assertEquals(89, delegatingOperations().size(), () -> delegatingOperations().toString());
    }

    @Test
    public void testEverySignatureAndMarkerMatchesTheBlockingMapper() {
        final Class<?> blocking = com.landawn.abacus.da.mongodb.MongoCollectionMapper.class;
        final List<String> problems = new ArrayList<>();

        for (final Method syncMethod : publicMethods(blocking)) {
            if (BLOCKING_ONLY.contains(syncMethod.getName())) {
                continue;
            }

            try {
                final Method reactiveMethod = MongoCollectionMapper.class.getMethod(syncMethod.getName(), syncMethod.getParameterTypes());

                if (syncMethod.isAnnotationPresent(Beta.class) != reactiveMethod.isAnnotationPresent(Beta.class)
                        || syncMethod.isAnnotationPresent(Deprecated.class) != reactiveMethod.isAnnotationPresent(Deprecated.class)) {
                    problems.add("marker mismatch: " + reactiveMethod.toGenericString());
                }

                if (!"collectionExecutor".equals(syncMethod.getName()) && reactiveMethod.getReturnType() != Mono.class
                        && reactiveMethod.getReturnType() != Flux.class && reactiveMethod.getReturnType() != ChangeStreamPublisher.class) {
                    problems.add("not a Mono/Flux/ChangeStreamPublisher: " + reactiveMethod.toGenericString());
                }
            } catch (final NoSuchMethodException e) {
                problems.add("missing reactive twin: " + syncMethod.toGenericString());
            }
        }

        for (final Method reactiveMethod : publicMethods(MongoCollectionMapper.class)) {
            // Reactive list() is the 0-arg read-all counterpart to blocking-only stream().
            if ("list".equals(reactiveMethod.getName()) && reactiveMethod.getParameterCount() == 0) {
                continue;
            }

            try {
                blocking.getMethod(reactiveMethod.getName(), reactiveMethod.getParameterTypes());
            } catch (final NoSuchMethodException e) {
                problems.add("missing blocking twin: " + reactiveMethod.toGenericString());
            }
        }

        Assertions.assertEquals(List.of(), problems);
    }

    @Test
    public void testDistinctRunsTheGroupPipelineThroughAggregateForEachRowTypeKind() {
        assertDistinctPipeline(Person.class, false, false);
        assertDistinctPipeline(String.class, true, false);
        // A primitive token never emits its default for the null group: the pipeline filters that group out.
        assertDistinctPipeline(int.class, true, true);
        // Document/Map/Object rows keep the $project stage (nested rows for dotted names).
        assertDistinctPipeline(Document.class, false, false);
    }

    private static void assertDistinctPipeline(final Class<?> rowType, final boolean scalar, final boolean excludeNull) {
        for (final Bson filter : Arrays.asList(null, Filters.eq("age", 3))) {
            final AtomicReference<Object[]> args = new AtomicReference<>();
            final Flux<?> flux = Flux.error(new AssertionError("subscribed"));
            final MongoCollectionExecutor executor = mock(MongoCollectionExecutor.class, invocation -> {
                Assertions.assertEquals("aggregate", invocation.getMethod().getName());
                Assertions.assertNull(args.getAndSet(invocation.getArguments()), "one call only");
                return flux;
            });

            final MongoCollectionMapper<?> mapper = new MongoCollectionMapper<>(executor, rowType);
            final Flux<?> actual = filter == null ? mapper.distinct("a.b") : mapper.distinct("a.b", filter);

            Assertions.assertSame(flux, actual);
            Assertions.assertEquals(MongoCollectionSupport.distinctPipeline("a.b", filter, scalar, excludeNull), args.get()[0], rowType::toString);
            Assertions.assertSame(rowType, args.get()[1]);
        }
    }

    @Test
    public void testDistinctValidatesEagerlyWithoutTouchingTheExecutor() {
        final MongoCollectionExecutor executor = mock(MongoCollectionExecutor.class, invocation -> {
            throw new AssertionError("executor called: " + invocation.getMethod());
        });
        final MongoCollectionMapper<Person> mapper = new MongoCollectionMapper<>(executor, Person.class);

        Assertions.assertThrows(IllegalArgumentException.class, () -> mapper.distinct((String) null));
        Assertions.assertThrows(IllegalArgumentException.class, () -> mapper.distinct(""));
        Assertions.assertThrows(IllegalArgumentException.class, () -> mapper.distinct("a..b"));
        Assertions.assertThrows(IllegalArgumentException.class, () -> mapper.distinct("$name"));
        Assertions.assertThrows(IllegalArgumentException.class, () -> mapper.distinct("name", null));
        Assertions.assertThrows(IllegalArgumentException.class, () -> mapper.distinct(null, Filters.empty()));
        Assertions.assertThrows(IllegalArgumentException.class, () -> mapper.distinct("a.$b", Filters.empty()));
    }

    @Test
    public void testConstructorRejectsNullArguments() {
        final MongoCollectionExecutor executor = mock(MongoCollectionExecutor.class);

        Assertions.assertThrows(IllegalArgumentException.class, () -> new MongoCollectionMapper<>(null, Person.class));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new MongoCollectionMapper<>(executor, null));
        Assertions.assertSame(executor, new MongoCollectionMapper<>(executor, Person.class).collectionExecutor());
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Cold publishers + eager validation, against a real executor over a Proxy-backed reactive collection
    // ---------------------------------------------------------------------------------------------------------------------

    @ParameterizedTest(name = "{0}")
    @MethodSource("publisherOperations")
    public void testEveryOperationIsColdAndEachSubscriptionIssuesOneRequest(final Method method) throws Exception {
        final AtomicInteger subscriptions = new AtomicInteger();
        final MongoCollectionMapper<Person> mapper = new MongoCollectionMapper<>(new MongoCollectionExecutor(fakeCollection(subscriptions)), Person.class);

        final Publisher<?> publisher = (Publisher<?>) method.invoke(mapper, argumentsFor(method, true));

        Assertions.assertNotNull(publisher);
        Assertions.assertEquals(0, subscriptions.get(), "subscribed before the caller subscribed");

        Flux.from(publisher).collectList().block();
        Assertions.assertEquals(1, subscriptions.get());

        // Subscribing the same publisher again issues the request again (class Javadoc, "Subscription & lifecycle").
        Flux.from(publisher).collectList().block();
        Assertions.assertEquals(2, subscriptions.get());
    }

    @Test
    public void testEmptyDatasetHasColumnsOnlyForSelectedNames() {
        final MongoCollectionMapper<Person> mapper = new MongoCollectionMapper<>(new MongoCollectionExecutor(fakeCollection(new AtomicInteger())),
                Person.class);
        final Bson filter = Filters.eq("name", "none");
        final Bson projection = new Document("name", 1);

        // Documented on the query(Bson ...) overloads: no matching document -> an empty Dataset without columns.
        Assertions.assertEquals(List.of(), mapper.query(filter).block().columnNames());
        Assertions.assertEquals(List.of(), mapper.query(filter, 0, 5).block().columnNames());
        Assertions.assertEquals(List.of(), mapper.query(projection, filter, null).block().columnNames());
        Assertions.assertEquals(List.of(), mapper.query(projection, filter, null, 0, 5).block().columnNames());

        // ... while the selected-names overloads keep the selected columns.
        Assertions.assertEquals(List.of("name", "age"), mapper.query(List.of("name", "age"), filter).block().columnNames());
        Assertions.assertEquals(List.of("name"), mapper.query(List.of("name"), filter, null, 0, 5).block().columnNames());
        Assertions.assertEquals(0, mapper.query(List.of("name"), filter).block().size());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("filterOrIdOperations")
    public void testNullFilterAndMalformedIdAreRejectedAtTheCallSite(final Method method) throws Exception {
        final AtomicInteger subscriptions = new AtomicInteger();
        final MongoCollectionMapper<Person> mapper = new MongoCollectionMapper<>(new MongoCollectionExecutor(fakeCollection(subscriptions)), Person.class);
        final Parameter[] parameters = method.getParameters();

        for (int i = 0; i < parameters.length; i++) {
            final String name = roleOf(method, i);
            final List<Object> badValues = "filter".equals(name) ? Arrays.asList((Object) null)
                    : "objectId".equals(name) && parameters[i].getType() == String.class ? Arrays.asList(null, "not-a-hex-id", "")
                            : "objectId".equals(name) ? Arrays.asList((Object) null) : List.of();

            for (final Object bad : badValues) {
                final Object[] arguments = argumentsFor(method, true);
                arguments[i] = bad;

                final InvocationTargetException e = Assertions.assertThrows(InvocationTargetException.class, () -> method.invoke(mapper, arguments),
                        () -> name + " = " + bad);
                Assertions.assertInstanceOf(IllegalArgumentException.class, e.getCause(), () -> name + " = " + bad);
            }
        }

        Assertions.assertEquals(0, subscriptions.get());
    }

    /**
     * A reactive {@link MongoCollection} whose every publisher-returning method returns a proxy of that publisher type: its
     * builder methods ({@code projection}, {@code limit}, ...) return the proxy itself, and {@code subscribe} counts the
     * subscription and completes the subscriber without any element.
     */
    @SuppressWarnings("unchecked")
    private static MongoCollection<Document> fakeCollection(final AtomicInteger subscriptions) {
        return (MongoCollection<Document>) Proxy.newProxyInstance(MongoCollection.class.getClassLoader(), new Class<?>[] { MongoCollection.class },
                (proxy, method, args) -> {
                    if (method.getDeclaringClass() == Object.class) {
                        return objectMethod(proxy, method, args);
                    }

                    if (Publisher.class.isAssignableFrom(method.getReturnType())) {
                        return fakePublisher(method.getReturnType(), subscriptions);
                    }

                    throw new UnsupportedOperationException("unexpected collection call: " + method);
                });
    }

    @SuppressWarnings("unchecked")
    private static Object fakePublisher(final Class<?> publisherType, final AtomicInteger subscriptions) {
        final InvocationHandler handler = new InvocationHandler() {
            @Override
            public Object invoke(final Object proxy, final Method method, final Object[] args) {
                if (method.getDeclaringClass() == Object.class) {
                    return objectMethod(proxy, method, args);
                }

                if ("subscribe".equals(method.getName()) && args != null && args.length == 1 && args[0] instanceof Subscriber) {
                    subscriptions.incrementAndGet();
                    Flux.empty().subscribe((Subscriber<Object>) args[0]);
                    return null;
                }

                if (method.getReturnType().isInstance(proxy)) {
                    return proxy;
                }

                throw new UnsupportedOperationException("unexpected publisher call: " + method);
            }
        };

        return Proxy.newProxyInstance(publisherType.getClassLoader(), new Class<?>[] { publisherType }, handler);
    }

    private static Object objectMethod(final Object proxy, final Method method, final Object[] args) {
        switch (method.getName()) {
            case "equals":
                return proxy == args[0];
            case "hashCode":
                return System.identityHashCode(proxy);
            default:
                return proxy.getClass().getSimpleName();
        }
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Inventory helpers
    // ---------------------------------------------------------------------------------------------------------------------

    private static List<Method> publicMethods(final Class<?> cls) {
        return Arrays.stream(cls.getDeclaredMethods())
                .filter(m -> Modifier.isPublic(m.getModifiers()) && !Modifier.isStatic(m.getModifiers()) && !m.isSynthetic())
                .sorted(Comparator.comparing(Method::toGenericString))
                .toList();
    }

    private static List<Method> publisherOperations() {
        return publicMethods(MongoCollectionMapper.class).stream().filter(m -> Publisher.class.isAssignableFrom(m.getReturnType())).toList();
    }

    private static List<Method> delegatingOperations() {
        return publisherOperations().stream().filter(m -> !"distinct".equals(m.getName())).toList();
    }

    private static List<Method> filterOrIdOperations() {
        return publisherOperations().stream().filter(m -> {
            for (int i = 0; i < m.getParameterCount(); i++) {
                final String role = roleOf(m, i);

                if ("filter".equals(role) || "objectId".equals(role)) {
                    return true;
                }
            }

            return false;
        }).toList();
    }

    /**
     * The role of a mapper parameter, derived from its type, position and the method name. Reflected parameter names are
     * deliberately not used: they are {@code arg0, arg1, ...} unless the test classes are compiled with {@code -parameters},
     * which the Maven build does not do.
     */
    private static String roleOf(final Method method, final int index) {
        final Class<?> type = method.getParameterTypes()[index];
        final java.lang.reflect.Type generic = method.getGenericParameterTypes()[index];

        if (type == ObjectId.class) {
            return "objectId";
        } else if (type == String.class) {
            if ("mapReduce".equals(method.getName())) {
                return index == 0 ? "mapFunction" : "reduceFunction";
            }

            // A String first parameter is an object id for the id-based reads and writes; otherwise it names a field.
            return index == 0 && Set.of("get", "gett", "exists", "deleteOne", "replaceOne", "updateOne").contains(method.getName()) ? "objectId" : "fieldName";
        } else if (Bson.class.isAssignableFrom(type)) {
            // With three Bson parameters the order is (projection, filter, sort); otherwise the first Bson is the filter and a
            // later one is a projection or sort.
            int bsonCount = 0;
            int bsonOrdinal = -1;

            for (int i = 0; i < method.getParameterCount(); i++) {
                if (Bson.class.isAssignableFrom(method.getParameterTypes()[i])) {
                    if (i == index) {
                        bsonOrdinal = bsonCount;
                    }

                    bsonCount++;
                }
            }

            return bsonOrdinal == (bsonCount == 3 ? 1 : 0) ? "filter" : "projectionOrSort";
        } else if (List.class.isAssignableFrom(type) && elementClass(generic) != null && WriteModel.class.isAssignableFrom(elementClass(generic))) {
            return "requests";
        } else if (List.class.isAssignableFrom(type) && elementClass(generic) != null && Bson.class.isAssignableFrom(elementClass(generic))) {
            return "pipeline";
        } else if (Collection.class.isAssignableFrom(type)) {
            return elementClass(generic) == String.class ? "selectPropNames" : "entities";
        }

        return type.getSimpleName();
    }

    /** The erased element class of a {@code Collection<E>} / {@code Collection<? extends E>} parameter, or null. */
    private static Class<?> elementClass(final java.lang.reflect.Type generic) {
        if (!(generic instanceof final ParameterizedType parameterized)) {
            return null;
        }

        java.lang.reflect.Type element = parameterized.getActualTypeArguments()[0];

        if (element instanceof final java.lang.reflect.WildcardType wildcard) {
            element = wildcard.getUpperBounds()[0];
        }

        if (element instanceof final ParameterizedType nested) {
            element = nested.getRawType();
        }

        return element instanceof final Class<?> cls ? cls : null;
    }

    /**
     * The executor overload a mapper operation must call: for an operation that emits the mapper's {@code T} (or a Dataset of
     * {@code T} rows), the one taking the mapper's parameter types followed by the row type; otherwise (counts, write results,
     * {@code queryForXxx} values) the one with the mapper's parameter types.
     */
    private static Method expectedExecutorMethod(final Method mapperMethod) throws NoSuchMethodException {
        final Class<?>[] types = mapperMethod.getParameterTypes();

        if (!emitsRows(mapperMethod)) {
            return MongoCollectionExecutor.class.getMethod(mapperMethod.getName(), types);
        }

        final Class<?>[] withRowType = Arrays.copyOf(types, types.length + 1);
        withRowType[types.length] = Class.class;

        return MongoCollectionExecutor.class.getMethod(mapperMethod.getName(), withRowType);
    }

    private static boolean emitsRows(final Method mapperMethod) {
        if ("query".equals(mapperMethod.getName())) {
            return true;
        }

        return mapperMethod.getGenericReturnType() instanceof final ParameterizedType returnType
                && returnType.getActualTypeArguments()[0] instanceof final TypeVariable<?> variable
                && variable.getGenericDeclaration() == MongoCollectionMapper.class;
    }

    /**
     * A fresh, distinct argument per parameter, so that a swapped or dropped argument is detected by identity (or, for an
     * {@code int}, by value). With {@code valid}, the values are also ones the real executor accepts.
     */
    private static Object[] argumentsFor(final Method method, final boolean valid) {
        final Parameter[] parameters = method.getParameters();
        final Object[] arguments = new Object[parameters.length];

        for (int i = 0; i < parameters.length; i++) {
            arguments[i] = argumentFor(method, parameters[i], i, valid);
        }

        return arguments;
    }

    private static Object argumentFor(final Method method, final Parameter parameter, final int index, final boolean valid) {
        final String methodName = method.getName();
        final Class<?> type = parameter.getType();
        final String name = roleOf(method, index);

        if (type == int.class) {
            return 10 + index;
        } else if (type == String.class) {
            if ("objectId".equals(name)) {
                return new String(HEX_ID);
            } else if (name.endsWith("Function")) {
                return new String("function() { emit(this.name, 1); }");
            } else {
                return new String("name");
            }
        } else if (type == ObjectId.class) {
            return new ObjectId();
        } else if (type == Class.class) {
            return Date.class;
        } else if (Bson.class.isAssignableFrom(type)) {
            return "filter".equals(name) ? Filters.eq("name", "n" + index) : new Document("name", 1);
        } else if (type == Object.class) {
            // The update/replacement/insert entity (T erases to Object).
            return valid ? new Person("p" + index, index) : new Object();
        } else if (List.class.isAssignableFrom(type) && "requests".equals(name)) {
            return new ArrayList<>(List.of(new InsertOneModel<>(new Document("name", "x"))));
        } else if (List.class.isAssignableFrom(type) && "pipeline".equals(name)) {
            return new ArrayList<>(List.of(new Document("$match", new Document())));
        } else if (Collection.class.isAssignableFrom(type)) {
            if ("selectPropNames".equals(name) || "fieldNames".equals(name)) {
                return new ArrayList<>(List.of("name"));
            }

            // objList / entities
            return new ArrayList<>(List.of(new Person("q" + index, index)));
        } else {
            // A driver options class (CountOptions, UpdateOptions, ...): all have a public no-argument constructor.
            try {
                return type.getConstructor().newInstance();
            } catch (final ReflectiveOperationException e) {
                throw new AssertionError("no test argument for " + methodName + "(" + type + " " + name + ")", e);
            }
        }
    }
}
