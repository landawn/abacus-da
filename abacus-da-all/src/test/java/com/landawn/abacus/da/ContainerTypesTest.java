/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Proxy;
import java.lang.reflect.TypeVariable;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.bson.Document;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.da.mongodb.MongoDBBase;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.type.TypeFactory;
import com.landawn.abacus.util.N;

@SuppressWarnings("serial")
class ContainerTypesTest {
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

    @Test
    void iterableBindingsOfAnEnclosingClassAreNormalizedToo() throws Exception {
        final var actual = Declarations.class.getDeclaredField("iterableOwner").getGenericType();
        final var expected = Declarations.class.getDeclaredField("listOwner").getGenericType();
        assertEquals(expected, ContainerTypes.iterableAsList(actual));

        // A raw array of the inner class has no owner arguments to recover.
        assertEquals(GenericFields.Rows[].class, ContainerTypes.iterableAsList(GenericFields.Rows[].class));
    }

    private static Type<?> field(final String name) throws NoSuchFieldException {
        return TypeFactory.getType(Declarations.class.getDeclaredField(name).getGenericType());
    }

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

    private static class Declarations {
        Raw<String> unrelated;
        Flip<String, Long> flip;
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

    static class BoundToInner<R extends GenericFields<Long>.Rows> extends ArrayList<R> {
    }

    static class BadOwnerRows extends ArrayList<ByName<Long>> {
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
    }

    public static class Envelope<T> {
        public class Body {
            public T contents;
        }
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

    @Test
    void iterableAsListNormalizesEnclosingOwnerTypeAndWildcardBounds() throws Exception {
        final var iterableOwnerDecl = Declarations.class.getDeclaredField("iterableOwner").getGenericType();
        final var expectedOwner = Declarations.class.getDeclaredField("listOwner").getGenericType();
        assertEquals(expectedOwner, ContainerTypes.iterableAsList(iterableOwnerDecl));

        final var wildcardField = Declarations.class.getDeclaredField("wildcardIterables").getGenericType();
        final Type<?> normalized = TypeFactory.getType(ContainerTypes.iterableAsList(wildcardField));
        assertEquals(List.class, ContainerTypes.element(normalized).javaType());
        assertEquals(Long.class, ContainerTypes.element(ContainerTypes.element(normalized)).javaType());
    }

    @Test
    void hasRawBoundedParentHandlesInterfacesAndPrimitivesSafely() {
        assertFalse(ContainerTypes.hasRawBoundedParent(List.class));
        assertFalse(ContainerTypes.hasRawBoundedParent(int.class));
        assertFalse(ContainerTypes.hasRawBoundedParent(void.class));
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
}
