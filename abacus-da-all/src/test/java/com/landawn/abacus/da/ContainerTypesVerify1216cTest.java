/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.lang.reflect.ParameterizedType;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;

import org.bson.BSONObject;
import org.bson.Document;
import org.junit.jupiter.api.Test;

import com.datastax.driver.core.CodecRegistry;
import com.datastax.driver.core.DataType;
import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.UDTValue;
import com.datastax.driver.core.UserType;
import com.landawn.abacus.da.ContainerTypesDecodeFix1216cTest.Address;
import com.landawn.abacus.da.ContainerTypesDecodeFix1216cTest.Holder;
import com.landawn.abacus.da.ContainerTypesDecodeFix1216cTest.Root;
import com.landawn.abacus.da.mongodb.MongoDBBase;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.type.TypeFactory;
import com.landawn.abacus.util.N;

/**
 * Verification of fix round 2026-12-16c (bounded bean declarations, {@link ContainerTypes#boundedBeanType(Type)}): recursive and
 * mutually dependent bounds terminate and decode, concurrent and repeated resolution is stable, plain and fully supplied
 * declarations keep their own reflection type, MongoDB stored JSON of a raw bounded bean keeps its values, and the driver 3
 * Cassandra UDT reader resolves the open bounded positions.
 */
class ContainerTypesVerify1216cTest {

    private static final Map<String, BiFunction<String, Type<?>, Object>> READERS = Map.of("read", TypedJson::read, "readStored", TypedJson::readStored,
            "readExact", TypedJson::readExact);

    public static class SuperCmp<T extends Comparable<? super T>> {
        public T v;
        public List<T> vs;
    }

    public static class Keyed<K extends Comparable<K>, V extends List<K>> {
        public K k;
        public V v;
    }

    public static class Forward<A extends B, B extends Comparable<A>> {
        public A a;
        public B b;
    }

    public static class Intersection<T extends Number & Comparable<T>> {
        public T v;
        public List<T> vs;
    }

    public static class SelfOuter<T extends SelfOuter<T>> {
        public String name;

        public class In<B extends T> {
            public B child;
        }
    }

    public static class Exotic {
        public SuperCmp<?> superCmp;
        public Keyed<String, ?> keyed;
        public Keyed<?, ?> keyedWild;
        public Forward<?, ?> forward;
        public Intersection<?> intersection;
        public SelfOuter<?>.In<?> selfInner;
        public Intersection<Long> suppliedIntersection;
    }

    public static class RawNum<T extends Number> {
        public List<T> nums;
        public T num;
    }

    public static class RawNode<T extends RawNode<T>> {
        public String name;
        public List<T> kids;
    }

    public static class RawHolder {
        @SuppressWarnings("rawtypes")
        public RawNum raw;
        @SuppressWarnings("rawtypes")
        public RawNode node;
    }

    private static Type<?> fieldType(final Class<?> cls, final String name) throws NoSuchFieldException {
        return TypeFactory.getType(cls.getDeclaredField(name).getGenericType());
    }

    // ---- (b) recursive, mutual and intersection bounds terminate and decode ---------------------------------------------

    @Test
    void recursiveAndMutualBoundsTerminateThroughMetadataAndEveryReader() {
        assertTimeoutPreemptively(Duration.ofSeconds(30), () -> {
            for (final Field field : Exotic.class.getDeclaredFields()) {
                final Type<?> type = TypeFactory.getType(field.getGenericType());
                ContainerTypes.boundedBeanType(type);
                ContainerTypes.beanInfo(type);
                TypedJson.requiresTypedRead(type);
            }

            final String json = "{\"keyed\":{\"k\":\"a\",\"v\":[\"1\",2]},\"keyedWild\":{\"k\":\"a\",\"v\":[\"b\"]},\"superCmp\":{\"v\":\"x\",\"vs\":[\"y\"]},"
                    + "\"forward\":{\"a\":\"x\",\"b\":\"y\"},\"intersection\":{\"v\":\"5\",\"vs\":[\"6\",7]},\"selfInner\":{\"child\":{\"name\":\"c\"}},"
                    + "\"suppliedIntersection\":{\"v\":\"8\"}}";

            READERS.forEach((name, reader) -> {
                final Exotic exotic = (Exotic) reader.apply(json, N.typeOf(Exotic.class));
                assertAll(name, () -> assertEquals(List.of("1", "2"), exotic.keyed.v, name + " V extends List<K> with K = String"),
                        () -> assertEquals("x", exotic.superCmp.v, name), () -> assertEquals("x", exotic.forward.a, name),
                        () -> assertEquals(5, ((Number) exotic.intersection.v).intValue(), name + " T extends Number & Comparable<T>"),
                        () -> assertInstanceOf(Number.class, exotic.intersection.vs.get(0), name), () -> assertEquals("c",
                                assertInstanceOf(SelfOuter.class, exotic.selfInner.child, name).name, name + " B extends T extends SelfOuter<T>"),
                        () -> assertEquals(8L, exotic.suppliedIntersection.v, name));
            });

            final Exotic fromMongo = MongoDBBase.toEntity(Document.parse(json), Exotic.class);
            assertEquals(List.of("1", "2"), fromMongo.keyed.v);
            assertEquals("c", assertInstanceOf(SelfOuter.class, fromMongo.selfInner.child).name);
        });
    }

    @Test
    void openBoundsResolveWithTheSuppliedArgumentsAndTheirOwnBounds() throws Exception {
        final ParameterizedType keyed = assertInstanceOf(ParameterizedType.class, ContainerTypes.boundedBeanType(fieldType(Exotic.class, "keyed")));
        assertEquals(String.class, keyed.getActualTypeArguments()[0]);
        assertEquals(TypeFactory.getType("List<String>"), TypeFactory.getType(keyed.getActualTypeArguments()[1]));

        final ParameterizedType intersection = assertInstanceOf(ParameterizedType.class,
                ContainerTypes.boundedBeanType(fieldType(Exotic.class, "intersection")));
        assertEquals(Number.class, intersection.getActualTypeArguments()[0]);

        final ParameterizedType self = assertInstanceOf(ParameterizedType.class, ContainerTypes.boundedBeanType(fieldType(Exotic.class, "selfInner")));
        assertEquals(SelfOuter.class, self.getActualTypeArguments()[0]);
    }

    // ---- (d) the declaration itself for everything that has no open bounded position ------------------------------------

    @Test
    void declarationsWithoutAnOpenBoundedPositionKeepTheirReflectionType() throws Exception {
        for (final Type<?> type : List.of(fieldType(Exotic.class, "suppliedIntersection"), N.typeOf(Address.class), N.typeOf(Exotic.class),
                fieldType(Holder.class, "suppliedBox"), fieldType(Holder.class, "pair"), N.typeOf(String.class), N.typeOf("List<String>"),
                N.typeOf("Map<String, Long>"))) {
            assertSame(type.reflectType(), ContainerTypes.boundedBeanType(type), type.name());
        }
        // a supplied Box<List<Long>, List<Long>> is not sent to the token reader for its bound
        assertFalse(TypedJson.requiresTypedRead(fieldType(Holder.class, "suppliedBox")));
    }

    // ---- (c) concurrent and repeated resolution ------------------------------------------------------------------------

    @Test
    void concurrentAndRepeatedResolutionIsStable() throws Exception {
        final List<Type<?>> types = new ArrayList<>();
        for (final Field field : Exotic.class.getDeclaredFields()) {
            types.add(TypeFactory.getType(field.getGenericType()));
        }
        types.add(fieldType(Holder.class, "box"));
        types.add(fieldType(Root.class, "inner"));

        final Map<Type<?>, String> expected = new LinkedHashMap<>();
        for (final Type<?> type : types) {
            expected.put(type, ContainerTypes.boundedBeanType(type).getTypeName());
        }

        final ExecutorService pool = Executors.newFixedThreadPool(8);
        try {
            final List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < 8; t++) {
                futures.add(pool.submit(() -> {
                    for (int i = 0; i < 2_000; i++) {
                        for (final Type<?> type : types) {
                            final java.lang.reflect.Type bounded = ContainerTypes.boundedBeanType(type);
                            assertEquals(expected.get(type), bounded.getTypeName());
                            assertEquals(ContainerTypes.beanInfo(type).propInfoList.size(), ParserUtil.getBeanInfo(bounded).propInfoList.size());
                        }
                        if (i % 500 == 0) {
                            System.gc(); // the cached resolutions are weakly held: a collected one is resolved again, equal
                        }
                    }
                }));
            }
            for (final Future<?> future : futures) {
                future.get(60, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }

        assertEquals(Long.class, ContainerTypes.beanInfo(fieldType(Holder.class, "box")).getPropInfo("value").type.parameterTypes().getFirst().javaType());
    }

    // ---- (a) MongoDB stored JSON of a raw bounded bean -----------------------------------------------------------------

    /**
     * Regression of the fix, found by verification: the stored-JSON reader typed the fields of a raw bounded bean by its bounded
     * declaration while its values are converted by the class's rules, so the numbers of a raw {@code RawNum} (with a
     * {@code List<T>} of {@code T extends Number}) came back as the text "1", "2", and the elements of a raw {@code RawNode}
     * as the reader's internal BSON objects.
     */
    @Test
    void mongoStoredJsonOfARawBoundedBeanKeepsItsValues() {
        final RawHolder holder = MongoDBBase
                .toEntity(new Document("raw", "{\"nums\":[1,2],\"num\":3}").append("node", "{\"name\":\"a\",\"kids\":[{\"name\":\"b\"}]}"), RawHolder.class);

        assertEquals(List.of(1, 2), holder.raw.nums);
        assertEquals(3, holder.raw.num);
        assertFalse(holder.node.kids.get(0) instanceof BSONObject, String.valueOf(holder.node.kids.get(0).getClass()));
    }

    // ---- (f) Cassandra driver 3 UDT reader -----------------------------------------------------------------------------

    @SuppressWarnings("deprecation")
    private static UserType userType(final String name, final Object... namesAndTypes) throws ReflectiveOperationException {
        final var fieldConstructor = UserType.Field.class.getDeclaredConstructor(String.class, DataType.class);
        fieldConstructor.setAccessible(true);
        final List<UserType.Field> fields = new ArrayList<>();
        for (int i = 0; i < namesAndTypes.length; i += 2) {
            fields.add(fieldConstructor.newInstance(namesAndTypes[i], namesAndTypes[i + 1]));
        }
        final var typeConstructor = UserType.class.getDeclaredConstructor(String.class, String.class, boolean.class, Collection.class, ProtocolVersion.class,
                CodecRegistry.class);
        typeConstructor.setAccessible(true);
        return typeConstructor.newInstance("ks", name, false, fields, ProtocolVersion.V4, new CodecRegistry());
    }

    @SuppressWarnings("deprecation")
    private static com.datastax.driver.core.Row v3Row(final String column, final UserType type, final UDTValue value) {
        final com.datastax.driver.core.Row row = mock(com.datastax.driver.core.Row.class);
        final com.datastax.driver.core.ColumnDefinitions columns = mock(com.datastax.driver.core.ColumnDefinitions.class);
        when(row.getColumnDefinitions()).thenReturn(columns);
        when(columns.size()).thenReturn(1);
        when(columns.getName(0)).thenReturn(column);
        when(columns.getType(0)).thenReturn(type);
        when(row.getObject(0)).thenReturn(value);
        return row;
    }

    @Test
    @SuppressWarnings("deprecation")
    void cassandraV3UdtConvertsTheOpenBoundedPositions() throws Exception {
        final UserType box = userType("box", "key", DataType.list(DataType.text()), "value", DataType.list(DataType.text()));
        final UDTValue boxValue = box.newValue().setList("key", List.of("11"), String.class).setList("value", List.of("12"), String.class);

        final Holder holder = com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toEntity(v3Row("box", box, boxValue), Holder.class);

        assertAll(() -> assertEquals(List.of(11L), holder.box.key), () -> assertEquals(List.of(12L), holder.box.value));

        final UserType address = userType("address", "zipCodeSaved", DataType.text());
        final UserType inner = userType("inner", "child", address);
        // Driver 3 folds unquoted CQL identifiers to lowercase. Keep the mixed case of the mapped field.
        final UDTValue innerValue = inner.newValue().setUDTValue("child", address.newValue().setString("\"zipCodeSaved\"", "02134"));

        final Root root = com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toEntity(v3Row("inner", inner, innerValue), Root.class);

        assertEquals("02134", assertInstanceOf(Address.class, root.inner.child).zip);
    }
}
