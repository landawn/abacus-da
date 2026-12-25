/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Proxy;
import java.lang.reflect.TypeVariable;
import java.net.URL;
import java.net.URLClassLoader;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;

import org.bson.Document;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.da.BoundedBeanFixtures.Address;
import com.landawn.abacus.da.BoundedBeanFixtures.Box;
import com.landawn.abacus.da.BoundedBeanFixtures.Holder;
import com.landawn.abacus.da.BoundedBeanFixtures.Root;
import com.landawn.abacus.da.mongodb.MongoDBBase;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.type.TypeFactory;
import com.landawn.abacus.util.N;

@SuppressWarnings("serial")
class ContainerTypesTest {

    private static final Map<String, BiFunction<String, Type<?>, Object>> READERS = Map.of("read", TypedJson::read, "readStored", TypedJson::readStored,
            "readExact", TypedJson::readExact);

    // ---- arguments / hasAdjustedArguments / element / usesDeclaredArguments / boundArguments ------------------------

    @Test
    void fixedBindingsTakePrecedenceOverSyntheticObjectArguments() {
        assertEquals(Number.class, ContainerTypes.element(N.typeOf(Fixed.class)).javaType());
        assertEquals(List.of(N.typeOf(Long.class), N.typeOf(String.class)), ContainerTypes.arguments(N.typeOf(FixedMap.class)));
        assertEquals(String.class, ContainerTypes.element(N.typeOf(FixedMap.class)).javaType());
        assertFalse(ContainerTypes.usesDeclaredArguments(Fixed.class));
        assertFalse(ContainerTypes.usesDeclaredArguments(FixedMap.class));
        assertTrue(ContainerTypes.usesDeclaredArguments(ArrayList.class));
        assertTrue(ContainerTypes.usesDeclaredArguments(Map.class));
    }

    @Test
    void aCodecSuppliedElementTypeCannotOverrideAFixedSuperclassBinding() {
        // Collection codecs accept an element descriptor even for a class that declares no type parameter.
        final var declared = Type.of(Fixed.class.getName() + "<Integer>");
        assertEquals(Integer.class, declared.parameterTypes().getFirst().javaType());
        assertEquals(Number.class, ContainerTypes.element(declared).javaType());
        assertTrue(ContainerTypes.hasAdjustedArguments(declared));
    }

    @Test
    void aMissingGenericDependencyLeavesTheRawCollectionUsable() throws Exception {
        // Load only the test classes and the JDK. The superclass is available, but its generic argument
        // belongs to a dependency that is absent from this class loader.
        final URL location = OptionalRows.class.getProtectionDomain().getCodeSource().getLocation();
        try (var loader = new URLClassLoader(new URL[] { location }, ClassLoader.getPlatformClassLoader())) {
            final Class<?> rows = loader.loadClass(OptionalRows.class.getName());
            assertEquals(ArrayList.class, rows.getSuperclass());
            final var missing = assertThrows(TypeNotPresentException.class, rows::getGenericSuperclass);
            assertEquals(Type.class.getName(), missing.typeName());
            assertEquals(List.of(), ContainerTypes.boundArguments(rows));
            assertFalse(ContainerTypes.usesDeclaredArguments(rows));
        }
    }

    @Test
    void rawSupertypesAndNonContainersDoNotInventBindings() throws Exception {
        final Type<?> object = N.typeOf(Object.class);
        assertEquals(List.of(object), ContainerTypes.arguments(N.typeOf(List.class)));
        assertEquals(List.of(object, object), ContainerTypes.arguments(N.typeOf(Map.class)));
        assertEquals(List.of(object), ContainerTypes.arguments(field("unbounded")));
        assertEquals(List.of(object, object), ContainerTypes.arguments(field("lower")));
        assertEquals(List.of(object), ContainerTypes.arguments(field("unrelated")));
        assertFalse(ContainerTypes.usesDeclaredArguments(Raw.class));
        assertEquals(List.of(), ContainerTypes.arguments(N.typeOf(Integer.class)));
        assertEquals(object, ContainerTypes.element(N.typeOf(Integer.class)));
        assertEquals(object, ContainerTypes.element(N.typeOf(byte[].class)));
        assertEquals(N.typeOf(Long.class), ContainerTypes.element(N.typeOf(Long[].class)));
    }

    @Test
    void anOpenSlotOnlyRequiresSpecialConversionWhenItsBindingChanges() throws Exception {
        assertFalse(ContainerTypes.hasAdjustedArguments(field("unbounded")));
        assertFalse(ContainerTypes.hasAdjustedArguments(field("lower")));
        assertFalse(ContainerTypes.hasAdjustedArguments(field("longs")));
        assertFalse(ContainerTypes.hasAdjustedArguments(field("integers")));
        assertTrue(ContainerTypes.hasAdjustedArguments(field("openNumbers")));
        assertTrue(ContainerTypes.hasAdjustedArguments(field("flip")));
        assertTrue(ContainerTypes.hasAdjustedArguments(field("dependentString")));
        assertTrue(ContainerTypes.hasAdjustedArguments(N.typeOf(FixedMap.class)));
    }

    @Test
    void substitutionsFollowSupertypesThroughReorderingAndNesting() throws Exception {
        final Type<?> flip = field("flip");
        assertEquals(List.of(N.typeOf(Long.class), N.typeOf(String.class)), ContainerTypes.arguments(flip));
        assertEquals(N.typeOf(String.class), ContainerTypes.element(flip));
        assertFalse(ContainerTypes.usesDeclaredArguments(Flip.class));
        assertFalse(ContainerTypes.usesDeclaredArguments(Nested.class));
        assertEquals(field("longs"), ContainerTypes.element(N.typeOf(LongLists.class)));
        assertEquals(field("strings"), ContainerTypes.element(field("nestedStrings")));
        assertEquals(field("longs"), ContainerTypes.element(field("nested")));
    }

    @Test
    void substitutedArgumentsKeepTheEnclosingArgumentsOfAnInnerBean() throws Exception {
        final Type<?> flip = field("flipInner");
        final List<Type<?>> arguments = ContainerTypes.arguments(flip);

        assertEquals(String.class, arguments.getFirst().javaType());
        assertLongValues(arguments.getLast());
    }

    @Test
    void openPositionsRespectBoundsAndSpecifiedArguments() throws Exception {
        assertTrue(ContainerTypes.usesDeclaredArguments(Numbers.class));
        assertEquals(N.typeOf(Number.class), ContainerTypes.element(N.typeOf(Numbers.class)));
        assertEquals(N.typeOf(Number.class), ContainerTypes.element(field("openNumbers")));
        assertEquals(N.typeOf(Integer.class), ContainerTypes.element(field("integers")));
        assertEquals(List.of(N.typeOf(String.class), field("numbers")), ContainerTypes.arguments(field("partlyBound")));
        assertEquals(List.of(N.typeOf(Object.class), field("numbers")), ContainerTypes.arguments(N.typeOf(Pair.class)));
    }

    @Test
    void openBoundsCanReferToOtherParameters() throws Exception {
        assertTrue(ContainerTypes.usesDeclaredArguments(Dependent.class));
        assertEquals(List.of(N.typeOf(Long.class), N.typeOf(Long.class)), ContainerTypes.arguments(field("dependent")));
        assertEquals(List.of(N.typeOf(String.class), N.typeOf(String.class)), ContainerTypes.arguments(field("dependentString")));
        assertEquals(List.of(N.typeOf(Long.class), field("longs")), ContainerTypes.arguments(field("dependentList")));
        assertEquals(List.of(N.typeOf(Number.class), N.typeOf(Number.class)), ContainerTypes.arguments(N.typeOf(Dependent.class)));
    }

    @Test
    void recursiveAndGrowingContainersResolveOneLevelAtATime() throws Exception {
        final Type<?> recursive = N.typeOf(Children.class);
        assertEquals(recursive, ContainerTypes.element(recursive));
        assertEquals(List.of(N.typeOf(String.class), N.typeOf(Tree.class)), ContainerTypes.arguments(N.typeOf(Tree.class)));
        assertEquals(field("next"), ContainerTypes.element(field("growing")));
    }

    @Test
    void anUnsupportedMapSignatureLeavesTheSurroundingArrayAndListIntact() {
        // The map codec accepts zero or two arguments. It cannot describe ByName<Long>, even
        // though Java can express it. Only that inner position should fall back to Object.
        final Type<?> array = ContainerTypes.element(N.typeOf(ArrayRows.class));
        assertEquals(List[].class, array.javaType());
        assertEquals(List.class, array.elementType().javaType());
        assertEquals(Object.class, ContainerTypes.element(array.elementType()).javaType());
    }

    @Test
    void reorderedArgumentsKeepTheirNamedCodecs() {
        final String flip = Flip.class.getCanonicalName();
        final Type<?> encoded = N.typeOf("Base64Encoded");
        assertEquals(List.of(N.typeOf(String.class), encoded), ContainerTypes.arguments(N.typeOf(flip + "<Base64Encoded, String>")));
        assertEquals(List.of(N.typeOf(String.class), N.typeOf("JSON<List<Long>>")), ContainerTypes.arguments(N.typeOf(flip + "<JSON<List<Long>>, String>")));
        for (final String codec : List.of("JSON<Object>", "XML<Object>")) {
            final Type<?> reversed = N.typeOf(flip + "<" + codec + ", Object>");
            assertEquals(List.of(N.typeOf(Object.class), N.typeOf(codec)), ContainerTypes.arguments(reversed));
            assertTrue(ContainerTypes.hasAdjustedArguments(reversed));
        }
        // the position of the codec is not an argument of its own here, so only the Java class remains
        assertEquals(N.typeOf("List<List<Long>>"), ContainerTypes.element(N.typeOf(Nested.class.getCanonicalName() + "<JSON<List<Long>>>")));
    }

    // ---- Cache ------------------------------------------------------------------------------------------------------

    @Test
    void cacheCollisionsAndReentrantLookupsCannotReturnAnotherTypesMetadata() {
        final ContainerTypes.Cache<Type<?>, Object> cache = new ContainerTypes.Cache<>();
        final Type<?>[] slots = new Type<?>[ContainerTypes.Cache.CAPACITY];
        // At most one more key than slots is needed. A cache lookup must never call user code on the key.
        for (;;) {
            final var type = (Type<?>) Proxy.newProxyInstance(Type.class.getClassLoader(), new Class<?>[] { Type.class }, (proxy, method, args) -> {
                throw new AssertionError("Unexpected call to " + method);
            });
            final int slot = ContainerTypes.Cache.slot(type);
            if (slots[slot] != null) {
                final Type<?> first = slots[slot];
                final Object a = new Object();
                final Object b = new Object();
                assertSame(a, cache.resolve(first, ignored -> {
                    assertSame(b, cache.resolve(type, t -> b));
                    return a;
                }));
                assertNull(cache.get(type));
                assertSame(a, cache.resolve(first, ignored -> b));
                cache.put(type, b);
                assertNull(cache.get(first));
                assertSame(b, cache.get(type));
                return;
            }
            slots[slot] = type;
        }
    }

    @Test
    void aFailedResolutionIsRetried() {
        final ContainerTypes.Cache<Type<?>, Object> cache = new ContainerTypes.Cache<>();
        final Type<?> key = N.typeOf(Integer.class);
        assertThrows(IllegalArgumentException.class, () -> cache.resolve(key, t -> {
            throw new IllegalArgumentException();
        }));
        assertNull(cache.get(key));
        assertSame(Integer.class, cache.resolve(key, Type::javaType));
    }

    // ---- ownerArguments / ownerType / boundOwnerType / boundReflectArgument -----------------------------------------

    @Test
    void substitutionsRetainGenericArrayComponentsAndEnclosingClassBindings() throws Exception {
        assertEquals(field("arrays"), ContainerTypes.element(field("nestedArrays")));
        assertEquals(field("simpleArrays"), ContainerTypes.element(field("nestedSimpleArrays")));

        // The type factory only retains the raw Rows class, so retain its parameterized owner separately.
        final var inner = ContainerTypes.ownerArguments(field("innerRows"), null);
        assertEquals(ConcreteFields.class.getDeclaredField("rows").getGenericType(), inner.declarations().getFirst());
        assertEquals(GenericFields.Rows.class, inner.arguments().getFirst().javaType());
    }

    @Test
    void repeatedOwnerResolutionsDistinguishDeclarationsWithTheSameRawClasses() throws NoSuchFieldException {
        final var numbers = Declarations.class.getDeclaredField("numberItems").getGenericType();
        final var words = Declarations.class.getDeclaredField("wordItems").getGenericType();
        final Type<?> items = N.typeOf(GenericFields.Items.class);

        // Erasure gives both fields the same class. Reusing a resolution keyed only by that class
        // would silently apply the first field's element type to the second field.
        for (int i = 0; i < 3; i++) {
            assertEquals(List.of(N.typeOf(Long.class)), ContainerTypes.ownerArguments(items, numbers).arguments());
            assertEquals(List.of(N.typeOf(String.class)), ContainerTypes.ownerArguments(items, words).arguments());
            assertNull(ContainerTypes.ownerArguments(items, null));
            assertNull(ContainerTypes.ownerArguments(N.typeOf(List.class), numbers));
        }
    }

    @Test
    void ownerArgumentsNormalizeOpenObjectArgumentsAndBoundedOwnerVariables() throws Exception {
        final var openItemsDecl = Declarations.class.getDeclaredField("openItems").getGenericType();
        final var openItemsArgs = ContainerTypes.ownerArguments(N.typeOf(GenericFields.Items.class), openItemsDecl);
        assertEquals(1, openItemsArgs.arguments().size());
        assertEquals(1, openItemsArgs.declarations().size());
        assertEquals(N.typeOf(Object.class), openItemsArgs.arguments().getFirst());

        final var expectedRow = ConcreteFields.class.getDeclaredField("rows").getGenericType();
        final var rawBound = ContainerTypes.ownerArguments(N.typeOf(BoundToInner.class), null);
        assertEquals(List.of(expectedRow), rawBound.declarations());
        assertEquals(expectedRow, ContainerTypes.boundReflectArgument(BoundToInner.class, 0));

        final var openBound = ContainerTypes.ownerArguments(field("openBoundToInner"),
                Declarations.class.getDeclaredField("openBoundToInner").getGenericType());
        assertEquals(List.of(expectedRow), openBound.declarations());
    }

    @Test
    void ownerTypeVerifiesExactArrayComponentClassAndDimensions() throws Exception {
        final var rowsArray = Declarations.class.getDeclaredField("ownerRowsArray").getGenericType();
        assertNull(ContainerTypes.boundOwnerType(rowsArray, GenericFields.Rows[].class, GenericFields.class.getTypeParameters()[0], GenericFields.class));
        assertEquals(rowsArray, ContainerTypes.ownerType(rowsArray, GenericFields.Rows[].class));
        assertNull(ContainerTypes.ownerType(rowsArray, GenericFields.Rows.class));
        assertNull(ContainerTypes.ownerType(rowsArray, String[].class));
        assertNull(ContainerTypes.ownerType(rowsArray, int[].class));
        assertNull(ContainerTypes.ownerType(rowsArray, GenericFields.Rows[][].class));
    }

    @Test
    void inheritedAndParameterizedBeanMembersKeepAnEnclosingClassBinding() throws NoSuchFieldException {
        final var template = GenericFields.class.getDeclaredField("rows").getGenericType();
        final var expected = ConcreteFields.class.getDeclaredField("rows").getGenericType();
        final var use = Declarations.class.getDeclaredField("longFields").getGenericType();
        final Class<?> row = GenericFields.Rows.class;
        for (final var beanType : List.<java.lang.reflect.Type> of(use, LongFields.class)) {
            assertEquals(expected, ContainerTypes.boundOwnerType(template, row, beanType, GenericFields.class));
            assertNull(ContainerTypes.boundOwnerType(template, String.class, beanType, GenericFields.class));
        }
        assertNull(ContainerTypes.boundOwnerType(template, row, GenericFields.class, GenericFields.class));
        assertNull(ContainerTypes.boundOwnerType(template, row, ConcreteFields.class, GenericFields.class));
        assertNull(ContainerTypes.boundOwnerType(null, row, use, GenericFields.class));
        assertNull(ContainerTypes.boundOwnerType(String.class, String.class, use, GenericFields.class));
    }

    @Test
    void openBoundsKeepTheEnclosingBindingsForPropertiesAndContainerArguments() throws Exception {
        final var items = Declarations.class.getDeclaredField("numberItems").getGenericType();
        final var use = Declarations.class.getDeclaredField("part").getGenericType();
        final var member = Dependent.Part.class.getDeclaredField("values").getGenericType();
        // Part has no parameters of its own. V extends K and takes K's value from the enclosing class.
        assertEquals(items, ContainerTypes.boundOwnerType(member, GenericFields.Items.class, use, Dependent.Part.class));

        final var inherited = ContainerTypes.ownerArguments(field("byItems"), null);
        assertEquals(List.of(items, Long.class), inherited.declarations());
        assertEquals(Long.class, inherited.arguments().getLast().javaType());
    }

    // ---- substituteTypeVariables ------------------------------------------------------------------------------------

    @Test
    void substitutedGenericArrayAndInnerClassMatchTheReflectedJavaDeclarations() throws Exception {
        final Map<TypeVariable<?>, java.lang.reflect.Type> bindings = Map.of(GenericFields.class.getTypeParameters()[0], Long.class);

        for (final String field : List.of("entries", "rows", "keys", "lower")) {
            final var template = GenericFields.class.getDeclaredField(field).getGenericType();
            final var expected = ConcreteFields.class.getDeclaredField(field).getGenericType();
            final var resolved = ContainerTypes.substituteTypeVariables(template, bindings, true);
            assertEquals(expected.getTypeName(), resolved.getTypeName(), field);
            assertEquals(expected, resolved, field);
            assertEquals(resolved, expected, field);
            assertEquals(expected.hashCode(), resolved.hashCode(), field);
        }
    }

    @Test
    void recursiveTypeBoundsStopAtTheRawClassAndIndependentBoundsRetainTheirArguments() {
        final var bounds = Bounds.class.getTypeParameters();
        for (int i = 0; i < 3; i++) {
            assertEquals(Comparable.class, ContainerTypes.substituteTypeVariables(bounds[i], Map.of(), true));
        }
        final var independent = ContainerTypes.substituteTypeVariables(bounds[3], Map.of(), true);
        assertEquals("java.util.List<java.lang.Number>", independent.getTypeName());

        // The recursion can be in the enclosing type even if Rows has no type arguments of its own.
        final var innerBound = RecursiveOwner.class.getTypeParameters()[0];
        assertEquals(GenericFields.Rows.class, ContainerTypes.substituteTypeVariables(innerBound, Map.of(), true));
    }

    // ---- boundedBeanType / beanInfo / hasRawBoundedParent -----------------------------------------------------------

    @Test
    void boundedBeanTypeResolvesTheOpenPositionWithTheSuppliedArgument() throws Exception {
        final Type<?> boxType = fieldType(Holder.class, "box");
        final ParameterizedType bounded = assertInstanceOf(ParameterizedType.class, ContainerTypes.boundedBeanType(boxType));

        assertEquals(Box.class, bounded.getRawType());
        assertEquals(fieldType(Holder.class, "longs").name(), TypeFactory.getType(bounded.getActualTypeArguments()[1]).name());
        assertEquals(Long.class, ContainerTypes.beanInfo(boxType).getPropInfo("value").type.parameterTypes().getFirst().javaType());
    }

    @Test
    void boundedBeanTypeKeepsTheTypeArgumentsOfSuppliedPositions() throws Exception {
        final Type<?> declared = fieldType(Holder.class, "box");
        assertListOfLong(declared);

        // A Type built from its name: the TypeFactory gives it a declaration parsed from the name too.
        assertListOfLong(N.typeOf(Box.class.getName() + "<List<Long>, Object>"));
    }

    @Test
    void boundedBeanTypeBindsTheEnclosingArgumentsInDependentBounds() throws Exception {
        final Type<?> innerType = fieldType(Root.class, "inner");
        final ParameterizedType bounded = assertInstanceOf(ParameterizedType.class, ContainerTypes.boundedBeanType(innerType));

        assertEquals(List.of(Address.class), List.of(bounded.getActualTypeArguments()));
        assertEquals(Address.class, assertInstanceOf(ParameterizedType.class, bounded.getOwnerType()).getActualTypeArguments()[0]);
        assertEquals(Address.class, ContainerTypes.beanInfo(innerType).getPropInfo("child").type.javaType());
    }

    @Test
    void boundedBeanTypeRebuildsTheDeclarationOfATypeThatReportsOnlyItsClass() throws Exception {
        final Type<?> declared = fieldType(Holder.class, "box");
        final Type<?> rawReflect = (Type<?>) Proxy.newProxyInstance(Type.class.getClassLoader(), new Class<?>[] { Type.class }, (proxy, method, args) -> {
            switch (method.getName()) {
                case "reflectType":
                    return Box.class;
                case "equals":
                    return proxy == args[0];
                case "hashCode":
                    return System.identityHashCode(proxy);
                default:
                    try {
                        return method.invoke(declared, args);
                    } catch (final InvocationTargetException e) {
                        throw e.getCause();
                    }
            }
        });

        assertSame(Box.class, rawReflect.reflectType());
        assertEquals(2, rawReflect.parameterTypes().size());

        final ParameterizedType bounded = assertInstanceOf(ParameterizedType.class, ContainerTypes.boundedBeanType(rawReflect));
        final List<java.lang.reflect.Type> arguments = List.of(bounded.getActualTypeArguments());

        assertEquals(List.class, assertInstanceOf(ParameterizedType.class, arguments.get(0)).getRawType());
        assertEquals(arguments.get(0), arguments.get(1));
        assertEquals(Long.class, ContainerTypes.beanInfo(rawReflect).getPropInfo("value").type.parameterTypes().getFirst().javaType());

        final String boxJson = "{\"key\":[\"11\"],\"value\":[\"12\"]}";
        READERS.forEach((name, reader) -> {
            final Box<?, ?> box = (Box<?, ?>) reader.apply(boxJson, rawReflect);
            assertAll(name + " raw reflection type", () -> assertEquals(List.of(11L), box.key, name + " key"),
                    () -> assertEquals(List.of(12L), box.value, name + " value"));
        });
    }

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
                        () -> assertEquals(5, exotic.intersection.v.intValue(), name + " T extends Number & Comparable<T>"),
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

    @Test
    void declarationsWithoutAnOpenBoundedPositionKeepTheirReflectionType() throws Exception {
        for (final Type<?> type : List.of(fieldType(Exotic.class, "suppliedIntersection"), N.typeOf(Address.class), N.typeOf(Exotic.class),
                fieldType(Holder.class, "suppliedBox"), fieldType(Holder.class, "pair"), N.typeOf(String.class), N.typeOf("List<String>"),
                N.typeOf("Map<String, Long>"))) {
            assertSame(type.reflectType(), ContainerTypes.boundedBeanType(type), type.name());
        }
        // A supplied Box<List<Long>, List<Long>> is not sent to the token reader for its bound.
        assertFalse(TypedJson.requiresTypedRead(fieldType(Holder.class, "suppliedBox")));
    }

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
                            System.gc(); // Cached resolutions are weakly held: a collected one is resolved again, equal.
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

    @Test
    void hasRawBoundedParentHandlesInterfacesAndPrimitivesSafely() {
        assertFalse(ContainerTypes.hasRawBoundedParent(List.class));
        assertFalse(ContainerTypes.hasRawBoundedParent(int.class));
        assertFalse(ContainerTypes.hasRawBoundedParent(void.class));
    }

    // ---- listOf / iterableAsList ------------------------------------------------------------------------------------

    @Test
    void iterableArraysUseListComponentsEvenWhenTheirTypeArgumentsAreErased() throws Exception {
        // Java represents a raw array as a Class. The type factory also erases the argument in Iterable<Object>[].
        assertEquals(List[].class, ContainerTypes.iterableAsList(Iterable[].class));
        assertEquals(List[][].class, ContainerTypes.iterableAsList(Iterable[][].class));
        assertEquals(List[][].class, ContainerTypes.iterableAsList(N.typeOf(Iterable[][].class)).javaType());
        assertEquals(List[].class, ContainerTypes.iterableAsList(field("openRows")).javaType());
        assertEquals(List[].class, ContainerTypes.element(ContainerTypes.iterableAsList(field("rowGroups"))).javaType());
        assertEquals(field("arrays").elementType(), ContainerTypes.iterableAsList(field("iterableLongArrays")));
        assertEquals(String[][].class, ContainerTypes.iterableAsList(String[][].class));
    }

    @Test
    void listsKeepTheCodecNamedForTheirElement() {
        final String ordinal = Level.class.getName() + "(ORDINAL)";
        for (final String element : List.of("Base64Encoded", "Bytes", ordinal, "JSON<List<Long>>", "JSON<Map<String, Long>>", "XML<List<Long>>", "JSON<Object>",
                "XML<Object>", "Map<String, Base64Encoded>", "Base64Encoded[]")) {
            final Type<?> type = N.typeOf(element);
            final Type<?> list = N.typeOf("List<" + element + ">");
            assertEquals(list, ContainerTypes.listOf(type));
            assertEquals(type, ContainerTypes.element(list));
            assertEquals(list, ContainerTypes.iterableAsList(N.typeOf("Iterable<" + element + ">")));
            assertEquals(N.typeOf("Map<String, List<" + element + ">>"), ContainerTypes.iterableAsList(N.typeOf("Map<String, Iterable<" + element + ">>")));
        }
        // only this level of the element changes
        assertEquals(N.typeOf("List<Iterable<Base64Encoded>>"), ContainerTypes.listOf(N.typeOf("Iterable<Base64Encoded>")));

        assertArrayEquals(new byte[] { 1, 2 }, (byte[]) ((List<?>) TypedJson.read("[\"AQI=\"]", N.typeOf("Iterable<Base64Encoded>"))).getFirst());
        assertEquals(List.of(List.of(1L, 2L)), TypedJson.read("[\"[1,2]\"]", N.typeOf("Iterable<JSON<List<Long>>>")));
        assertEquals(List.of(Map.of("a", 1L)), TypedJson.read("[\"{\\\"a\\\":1}\"]", N.typeOf("Iterable<JSON<Map<String, Long>>>")));

        for (final String codec : List.of("JSON", "XML")) {
            assertEquals(N.typeOf("List<" + codec + "<List<Long>>>"), ContainerTypes.iterableAsList(N.typeOf("Iterable<" + codec + "<Iterable<Long>>>")));
            assertEquals(N.typeOf("List<" + codec + "<List<Long>>>[]"), ContainerTypes.iterableAsList(N.typeOf("Iterable<" + codec + "<Iterable<Long>>>[]")));
        }
        assertEquals(List.of(List.of(1L, 2L)), TypedJson.read("[\"[1,2]\"]", N.typeOf("Iterable<JSON<Iterable<Long>>>")));
        assertEquals(List.of(List.of(1L, 2L)), TypedJson.read("[\"[1,2]\"]", N.typeOf("List<JSON<Iterable<Long>>>")));
        assertEquals(List.of(List.of(1, 2)), TypedJson.read("[\"[1,2]\"]", N.typeOf("Iterable<JSON<Object>>")));
    }

    /** A wildcard Type is not the Type of its class either, but names no codec. */
    @Test
    void aWildcardIsNotANamedCodec() {
        assertEquals("List<Number>", ContainerTypes.iterableAsList(N.typeOf("Iterable<? extends Number>")).name());
        assertEquals("List<Set<Number>>", ContainerTypes.listOf(N.typeOf("Set<? extends Number>")).name());
        assertEquals(List.of(N.typeOf(String.class), N.typeOf(Number.class)),
                ContainerTypes.arguments(N.typeOf(Flip.class.getCanonicalName() + "<? extends Number, String>")));
    }

    @Test
    void aStoredArrayKeepsTheNestingOfAnIterablePropertyWithANamedCodec() {
        final JsonRows entity = MongoDBBase.toEntity(new Document("rows", List.of(List.of(1, 2))), JsonRows.class);
        assertEquals("[[1, 2]]", entity.getRows().toString());
    }

    @Test
    void iterableAsListKeepsTheEnclosingArgumentsOfAnInnerBeanElement() throws Exception {
        final Type<?> iterable = field("innerIterables");
        final Type<?> list = ContainerTypes.iterableAsList(iterable);

        assertEquals(List.class, list.javaType());
        assertEquals(field("innerList"), list);
        assertLongValues(ContainerTypes.element(list));

        final List<?> rows = (List<?>) N.convert("[{\"values\":[\"5\"]}]", list);
        final OuterBean<?>.In row = assertInstanceOf(OuterBean.In.class, rows.getFirst());
        assertEquals(List.of(5L), row.getValues());
    }

    @Test
    void iterableBindingsOfAnEnclosingClassAreNormalizedToo() throws Exception {
        final var actual = Declarations.class.getDeclaredField("iterableOwner").getGenericType();
        final var expected = Declarations.class.getDeclaredField("listOwner").getGenericType();
        assertEquals(expected, ContainerTypes.iterableAsList(actual));

        // A raw array of the inner class has no owner arguments to recover.
        assertEquals(GenericFields.Rows[].class, ContainerTypes.iterableAsList(GenericFields.Rows[].class));
    }

    @Test
    void normalizedWildcardsCompareLikeJavaDeclarationsAndKeepTheirVariance() throws Exception {
        for (final var pair : List.of(List.of("wildcardIterables", "wildcardLists"), List.of("lowerIterableArrays", "lowerListArrays"))) {
            final var declared = Declarations.class.getDeclaredField(pair.getFirst()).getGenericType();
            final var expected = Declarations.class.getDeclaredField(pair.getLast()).getGenericType();
            final var actual = ContainerTypes.iterableAsList(declared);
            assertEquals(actual, expected);
            assertEquals(expected, actual);
            assertEquals(expected.hashCode(), actual.hashCode());
            assertEquals(expected.getTypeName(), actual.getTypeName());
            assertFalse(actual.equals(declared));
            assertSame(actual, ContainerTypes.iterableAsList(actual));
        }

        final var wildcardField = Declarations.class.getDeclaredField("wildcardIterables").getGenericType();
        final Type<?> normalized = TypeFactory.getType(ContainerTypes.iterableAsList(wildcardField));
        assertEquals(List.class, ContainerTypes.element(normalized).javaType());
        assertEquals(Long.class, ContainerTypes.element(ContainerTypes.element(normalized)).javaType());
    }

    @Test
    void enclosingArgumentsAreNormalizedEvenWhenTheNestedClassHasNoParameters() throws Exception {
        for (final String name : List.of("lowerOwner", "upperOwner", "arrayOwner")) {
            final var declaration = Declarations.class.getDeclaredField(name).getGenericType();
            final Type<?> nested = TypeFactory.getType(declaration);
            final Type<?> normalized = ContainerTypes.iterableAsList(nested);
            assertEquals(Envelope.Body.class, normalized.javaType());
            final var expected = ContainerTypes.iterableAsList(declaration);
            assertFalse(expected.getTypeName().contains("java.lang.Iterable"));
            assertEquals(ContainerTypes.ownerType(expected, Envelope.Body.class), normalized.reflectType(), name);
        }
    }

    // ---- Helpers & fixtures -----------------------------------------------------------------------------------------

    private static Type<?> field(final String name) throws NoSuchFieldException {
        return fieldType(Declarations.class, name);
    }

    private static Type<?> fieldType(final Class<?> cls, final String name) throws NoSuchFieldException {
        return TypeFactory.getType(cls.getDeclaredField(name).getGenericType());
    }

    private static void assertListOfLong(final Type<?> boxType) {
        final var beanInfo = ParserUtil.getBeanInfo(ContainerTypes.boundedBeanType(boxType));

        for (final String property : List.of("key", "value")) {
            final Type<?> type = beanInfo.getPropInfo(property).type;
            assertEquals(List.class, type.javaType(), property);
            assertEquals(Long.class, type.parameterTypes().getFirst().javaType(), property);
        }
    }

    private static void assertLongValues(final Type<?> inner) {
        assertEquals(OuterBean.In.class, inner.javaType());
        final Type<?> values = ParserUtil.getBeanInfo(inner.reflectType()).getPropInfo("values").type;
        assertEquals(Long.class, values.parameterTypes().getFirst().javaType());
    }

    public enum Level {
        LOW, HIGH
    }

    public static class JsonRows {
        @com.landawn.abacus.annotation.Type("Iterable<JSON<List<Long>>>")
        private Iterable<List<Long>> rows;

        public Iterable<List<Long>> getRows() {
            return rows;
        }

        public void setRows(final Iterable<List<Long>> rows) {
            this.rows = rows;
        }
    }

    public static class OuterBean<T> {
        public class In {
            private List<T> values;

            public List<T> getValues() {
                return values;
            }

            public void setValues(final List<T> values) {
                this.values = values;
            }
        }
    }

    public static class Envelope<T> {
        public class Body {
            public T contents;
        }
    }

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

    static class Fixed extends ArrayList<Number> {
    }

    static class OptionalRows extends ArrayList<Type<?>> {
    }

    static class ByName<V> extends LinkedHashMap<String, V> {
    }

    static class ArrayRows extends ArrayList<List<ByName<Long>>[]> {
    }

    static class FixedMap extends LinkedHashMap<Long, String> {
    }

    @SuppressWarnings("rawtypes")
    static class Raw<T> extends ArrayList {
    }

    static class Flip<V, K> extends LinkedHashMap<K, V> {
    }

    static class Nested<T> extends ArrayList<List<T>> {
    }

    static class OwnerRows<T> extends ArrayList<GenericFields<T>.Rows> {
    }

    static class LongLists extends Nested<Long> {
    }

    static class Numbers<T extends Number> extends ArrayList<T> {
    }

    static class Pair<K, V extends Number> extends LinkedHashMap<K, List<V>> {
    }

    static class Dependent<K extends Number, V extends K> extends LinkedHashMap<K, V> {
        class Part {
            GenericFields<V>.Items values;
        }
    }

    static class ByItems<K extends Number, V extends K> extends LinkedHashMap<GenericFields<K>.Items, V> {
    }

    static class Same<K, V extends K> extends LinkedHashMap<K, V> {
    }

    static class Values<K, V extends List<K>> extends LinkedHashMap<K, V> {
    }

    static class Children extends ArrayList<Children> {
    }

    static class Tree extends LinkedHashMap<String, Tree> {
    }

    static class Growing<T> extends ArrayList<Growing<List<T>>> {
    }

    static class BoundToInner<R extends GenericFields<Long>.Rows> extends ArrayList<R> {
    }

    private static class GenericFields<T> {
        Map<String, List<T>>[] entries;
        GenericFields<T>.Rows rows;
        T[] keys;
        List<? super T> lower;

        class Rows {
        }

        class Items extends ArrayList<T> {
        }
    }

    private static class LongFields extends GenericFields<Long> {
    }

    private static class ConcreteFields {
        Map<String, List<Long>>[] entries;
        GenericFields<Long>.Rows rows;
        Long[] keys;
        List<Object> lower;
    }

    private static class RecursiveOwner<X extends GenericFields<X>.Rows> {
    }

    private static class Bounds<A extends Comparable<A[]>, B extends Comparable<? extends B>, C extends Comparable<? super C>, D extends List<? extends Number>> {
    }

    @SuppressWarnings("unused")
    private static class Declarations {
        Raw<String> unrelated;
        Flip<String, Long> flip;
        Flip<OuterBean<Long>.In, String> flipInner;
        Nested<Long> nested;
        Nested<String> nestedStrings;
        Nested<List<Long>[]> nestedArrays;
        List<List<Long>[]> arrays;
        Nested<Long[]> nestedSimpleArrays;
        List<Long[]> simpleArrays;
        OwnerRows<Long> innerRows;
        GenericFields<Long> longFields;
        GenericFields<Long>.Items numberItems;
        GenericFields<String>.Items wordItems;
        Iterable<OuterBean<Long>.In> innerIterables;
        List<OuterBean<Long>.In> innerList;
        Iterable<Object>[] openRows;
        List<Iterable<?>[]> rowGroups;
        Iterable<Long>[] iterableLongArrays;
        GenericFields<Iterable<Long>>.Rows iterableOwner;
        GenericFields<List<Long>>.Rows listOwner;
        List<Long> longs;
        List<String> strings;
        List<Number> numbers;
        Numbers<?> openNumbers;
        Numbers<Integer> integers;
        Pair<String, ?> partlyBound;
        List<?> unbounded;
        Map<?, ? super Number> lower;
        Dependent<Long, ?> dependent;
        Dependent<Long, ?>.Part part;
        ByItems<Long, ?> byItems;
        Same<String, ?> dependentString;
        Values<Long, ?> dependentList;
        Growing<Long> growing;
        Growing<List<Long>> next;
        GenericFields<?>.Items openItems;
        BoundToInner<?> openBoundToInner;
        GenericFields<Long>.Rows[] ownerRowsArray;
        List<? extends Iterable<Long>> wildcardIterables;
        List<? extends List<Long>> wildcardLists;
        List<? super Iterable<Long>[]> lowerIterableArrays;
        List<? super List<Long>[]> lowerListArrays;
        Envelope<? super Iterable<Long>[]>.Body lowerOwner;
        Envelope<? extends Iterable<String>>.Body upperOwner;
        Envelope<Iterable[]>.Body arrayOwner;
    }
}
