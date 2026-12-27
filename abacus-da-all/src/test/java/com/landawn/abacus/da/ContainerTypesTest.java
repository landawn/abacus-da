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

import java.io.Serializable;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Proxy;
import java.lang.reflect.TypeVariable;
import java.lang.reflect.WildcardType;
import java.math.BigDecimal;
import java.net.URL;
import java.net.URLClassLoader;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Collection;
import java.util.Date;
import java.util.HashMap;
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
import org.mockito.Mockito;

import com.landawn.abacus.da.BoundedBeanFixtures.Address;
import com.landawn.abacus.da.BoundedBeanFixtures.Box;
import com.landawn.abacus.da.BoundedBeanFixtures.Holder;
import com.landawn.abacus.da.BoundedBeanFixtures.Root;
import com.landawn.abacus.da.mongodb.MongoDBBase;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.type.AbstractType;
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
            assertFalse(ContainerTypes.hasRawBoundedParent(rows));

            final Class<?> missingBound = loader.loadClass(MissingBoundBean.class.getName());
            final Type<?> missingBoundType = (Type<?>) Proxy.newProxyInstance(Type.class.getClassLoader(), new Class<?>[] { Type.class },
                    (proxy, method, args) -> switch (method.getName()) {
                        case "javaType", "reflectType" -> missingBound;
                        default -> null;
                    });
            assertSame(missingBound, ContainerTypes.boundedBeanType(missingBoundType));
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
    void aWildcardWiderThanTheVariableBoundIsAnOpenPosition() throws Exception {
        final Type<?> decimal = N.typeOf(BigDecimal.class);
        final Type<?> number = N.typeOf(Number.class);
        final Type<?> longType = N.typeOf(Long.class);
        // Amounts<T extends BigDecimal> holds decimals, whatever a wider wildcard at the use site says.
        assertEquals(List.of(decimal), ContainerTypes.arguments(field("numberAmounts")));
        assertEquals(List.of(decimal), ContainerTypes.arguments(field("comparableAmounts")));
        assertTrue(ContainerTypes.hasAdjustedArguments(field("numberAmounts")));
        assertEquals(N.typeOf("List<BigDecimal>"), ContainerTypes.element(field("numberScales")));
        assertEquals(field("longs"), ContainerTypes.element(field("collectionRows")));
        // The bound of V extends K is the argument supplied for K.
        assertEquals(List.of(longType, longType), ContainerTypes.arguments(field("widerDependent")));
        assertEquals(List.of(number, number), ContainerTypes.arguments(field("widerDependents")));

        final var items = Declarations.class.getDeclaredField("numberItems").getGenericType();
        assertEquals(List.of(items, Long.class), ContainerTypes.ownerArguments(field("widerByItems"), null).declarations());
        final var prices = Declarations.class.getDeclaredField("numberPrices").getGenericType();
        assertEquals(List.of(decimal), ContainerTypes.ownerArguments(N.typeOf(Priced.Prices.class), prices).arguments());
    }

    @Test
    void aWildcardThatOnlyNamesTheClassOfTheBoundKeepsTheArgumentsOfTheBound() throws Exception {
        final Type<?> longs = field("longs");
        // LongRows<T extends List<Long>> holds lists of longs. A List<?> at the use site does not say more.
        assertEquals(longs, ContainerTypes.element(field("listRows")));
        assertEquals(longs, ContainerTypes.element(field("rawListRows")));
        assertEquals(List.of(N.typeOf(Long.class), longs), ContainerTypes.arguments(field("listsByNumber")));
        final Type<?> listed = field("listListed");
        READERS.forEach((name, reader) -> assertEquals(List.of(12L, 13L), ((Listed<?>) reader.apply("{\"value\":[\"12\",13]}", listed)).value, name));

        for (final String name : List.of("explicitRows", "narrowerRows", "sameRows", "anyListRows", "recursiveRows")) {
            final Type<?> type = field(name);
            assertSame(type.parameterTypes(), ContainerTypes.arguments(type), name);
        }
    }

    @Test
    void nestedWildcardsRespectTheMoreSpecificElementOfADeclaredOrDependentBound() throws Exception {
        final var longs = field("longs");
        assertEquals(longs, ContainerTypes.element(field("numberListRows")));
        // Even when the element type agrees, the bound can require a concrete collection class.
        assertEquals(N.typeOf("LinkedList<Long>"), ContainerTypes.element(field("linkedRows")));
        assertEquals(List.of(longs, longs), ContainerTypes.arguments(field("dependentRows")));
        assertEquals(List.of(longs, longs), ContainerTypes.arguments(field("dependentNumberRows")));
        final Type<?> listed = field("numberListed");
        READERS.forEach((name, reader) -> assertEquals(List.of(12L, 13L), ((Listed<?>) reader.apply("{\"value\":[\"12\",13]}", listed)).value, name));
    }

    @Test
    void aWildcardThatIsNotWiderThanTheVariableBoundIsKept() throws Exception {
        for (final String name : List.of("integers", "someIntegers", "someNumbers", "comparables", "narrowerDependent", "collectionsOfLongs")) {
            final Type<?> type = field(name);
            assertSame(type.parameterTypes(), ContainerTypes.arguments(type), name);
            assertFalse(ContainerTypes.hasAdjustedArguments(type), name);
        }
        assertEquals(Integer.class, ContainerTypes.element(field("someIntegers")).javaType());
        // Number does not implement Comparable, so the bound does not imply this wildcard.
        assertEquals(Comparable.class, ContainerTypes.element(field("comparables")).javaType());
        // Collection is wider than the List of the bound, but only the wildcard names the element type.
        assertEquals(Long.class, ContainerTypes.element(ContainerTypes.element(field("collectionsOfLongs"))).javaType());
    }

    @Test
    void recursiveContainersRetainTheirShapeWhenAParameterizedHandlerWouldExpandForever() {
        final Type<?> recursive = N.typeOf(Children.class);
        assertEquals(recursive, ContainerTypes.element(recursive));
        assertEquals(List.of(N.typeOf(String.class), N.typeOf(Tree.class)), ContainerTypes.arguments(N.typeOf(Tree.class)));
        // 8.3.7 rejects the infinitely expanding parameterized declaration before handing it to an adapter.
        assertThrows(IllegalArgumentException.class, () -> field("growing"));
        final Type<?> growing = N.typeOf(Growing.class);
        assertEquals(Growing.class, ContainerTypes.element(growing).javaType());
        assertEquals(N.typeOf(Growing.class.getName() + "<List<Long>>"), ContainerTypes.element(N.typeOf(Growing.class.getName() + "<Long>")));
        assertNull(TypedJson.singletonTarget(growing));
        assertEquals(List.of(List.of()), TypedJson.readStored("[[]]", growing));
        assertThrows(IllegalArgumentException.class, () -> TypedJson.readStored("1", growing));
    }

    @Test
    void aMapWithOneTypeParameterRetainsBothSlotsInsideAnArrayAndList() {
        final Type<?> array = ContainerTypes.element(N.typeOf(ArrayRows.class));
        assertEquals(List[].class, array.javaType());
        assertEquals(List.class, array.elementType().javaType());
        final Type<?> map = ContainerTypes.element(array.elementType());
        assertEquals(ByName.class, map.javaType());
        assertEquals(List.of(N.typeOf(String.class), N.typeOf(Long.class)), ContainerTypes.arguments(map));
    }

    @Test
    void reorderedArgumentsKeepTheirNamedCodecs() {
        final String flip = Flip.class.getCanonicalName();
        final Type<?> encoded = N.typeOf("Base64Encoded");
        assertEquals(List.of(N.typeOf(String.class), encoded), ContainerTypes.arguments(N.typeOf(flip + "<Base64Encoded, String>")));
        assertEquals(List.of(encoded, encoded), ContainerTypes.arguments(N.typeOf(flip + "<Base64Encoded, Base64Encoded>")));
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
    void boundedBeanTypeIgnoresAWildcardWiderThanTheVariableBound() throws Exception {
        final Type<?> priced = field("numberPriced");
        final ParameterizedType bounded = assertInstanceOf(ParameterizedType.class, ContainerTypes.boundedBeanType(priced));
        assertEquals(List.of(BigDecimal.class), List.of(bounded.getActualTypeArguments()));
        assertEquals(bounded, ContainerTypes.boundedBeanType(field("openPriced")));
        READERS.forEach((name, reader) -> assertEquals(new BigDecimal("5"), ((Priced<?>) reader.apply("{\"value\":5}", priced)).value, name));

        // A narrower wildcard, or the same bound spelled out, still decides the type.
        final var narrower = assertInstanceOf(ParameterizedType.class, ContainerTypes.boundedBeanType(field("longIntersection")));
        assertEquals(List.of(Long.class), List.of(narrower.getActualTypeArguments()));
        final var same = assertInstanceOf(ParameterizedType.class, ContainerTypes.boundedBeanType(field("numberIntersection")));
        assertEquals(List.of(Number.class), List.of(same.getActualTypeArguments()));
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

    @Test
    void storedNullKeyTypesAndUnexpressibleBoundsAndFallbackResolutionsCoverEdgePaths() throws Exception {
        assertTrue(ContainerTypes.isStoredNullKeyType(N.typeOf(Date.class)));
        assertTrue(ContainerTypes.isStoredNullKeyType(N.typeOf(Calendar.class)));
        assertTrue(ContainerTypes.isStoredNullKeyType(N.typeOf(LocalDate.class)));
        assertTrue(ContainerTypes.isStoredNullKeyType(N.typeOf(Duration.class)));
        assertFalse(ContainerTypes.isStoredNullKeyType(N.typeOf(String.class)));

        // A one-variable map projects onto both key and value slots, including in arrays and bean bounds.
        final Type<?> array = ContainerTypes.element(N.typeOf(DirectMapArray.class));
        assertEquals(ByName[].class, array.javaType());
        assertEquals(Long.class, ContainerTypes.element(array.elementType()).javaType());
        final Type<?> nested = ContainerTypes.element(N.typeOf(NestedMap.class));
        assertEquals(ByName.class, nested.javaType());
        assertEquals(Long.class, ContainerTypes.element(ContainerTypes.element(nested)).javaType());
        final var byNameBound = assertInstanceOf(ParameterizedType.class, ContainerTypes.boundedBeanType(N.typeOf(BeanWithByNameBound.class)));
        assertEquals(BeanWithByNameBound.class.getTypeParameters()[0].getBounds()[0], byNameBound.getActualTypeArguments()[0]);

        // Non-self lower-bounded wildcard in mentionsVariable.
        final var nonSelfLower = ContainerTypes.substituteTypeVariables(NonSelfLower.class.getTypeParameters()[0], Map.of(), true);
        assertEquals(Comparable.class, assertInstanceOf(ParameterizedType.class, nonSelfLower).getRawType());

        // ownerType & boundOwnerType guards (null, Class, WildcardType, non-member, static nested).
        assertNull(ContainerTypes.ownerType(null, String.class));
        assertNull(ContainerTypes.ownerType(String.class, String.class));
        final var wildcardOwner = ((ParameterizedType) Declarations.class.getDeclaredField("wildcardOwnerRows").getGenericType()).getActualTypeArguments()[0];
        assertNull(ContainerTypes.ownerType(wildcardOwner, Object.class));

        final var template = GenericFields.class.getDeclaredField("rows").getGenericType();
        final var use = Declarations.class.getDeclaredField("longFields").getGenericType();
        assertNull(ContainerTypes.boundOwnerType(template, GenericFields.Rows.class, use, Account.class));
        assertNull(ContainerTypes.boundOwnerType(template, GenericFields.Rows.class, use, ConcreteFields.class));

        // Zero-parameter owner-binding collection (variables.length == 0).
        final var fixedOwner = ContainerTypes.ownerArguments(N.typeOf(FixedOwnerList.class), null);
        assertEquals(ConcreteFields.class.getDeclaredField("rows").getGenericType(), fixedOwner.declarations().getFirst());

        // Parameterized inner class with its own type parameter preserves owner in toReflectType.
        final Type<?> innerGeneric = field("innerGeneric");
        final Type<?> innerGenericList = ContainerTypes.listOf(innerGeneric);
        assertEquals(List.class, innerGenericList.javaType());

        // Custom Type with empty/mismatched parameterTypes covers hasAdjustedArguments, containerTypeArguments, specialize, resolveBoundedBeanType.
        final Type<?> emptyMapParams = Mockito.mock(Type.class, Mockito.withSettings().defaultAnswer(Mockito.CALLS_REAL_METHODS));
        final Type<?> fixedMapDelegate = N.typeOf(FixedMap.class);
        final Type<?> emptyFixedMap = (Type<?>) Proxy.newProxyInstance(Type.class.getClassLoader(), new Class<?>[] { Type.class }, (proxy, method, args) -> {
            if ("parameterTypes".equals(method.getName())) {
                return List.of();
            }
            return method.invoke(fixedMapDelegate, args);
        });
        assertTrue(ContainerTypes.hasAdjustedArguments(emptyFixedMap));

        final Type<?> hashMapDelegate = N.typeOf(HashMap.class);
        final Type<?> emptyHashMap = (Type<?>) Proxy.newProxyInstance(Type.class.getClassLoader(), new Class<?>[] { Type.class }, (proxy, method, args) -> {
            if ("parameterTypes".equals(method.getName())) {
                return List.of();
            }
            return method.invoke(hashMapDelegate, args);
        });
        assertEquals(List.of(N.typeOf(Object.class), N.typeOf(Object.class)), ContainerTypes.arguments(emptyHashMap));

        final Type<?> flipDelegate = N.typeOf(Flip.class);
        final Type<?> oneArgFlip = (Type<?>) Proxy.newProxyInstance(Type.class.getClassLoader(), new Class<?>[] { Type.class }, (proxy, method, args) -> {
            if ("parameterTypes".equals(method.getName())) {
                return List.of(N.typeOf(String.class));
            }
            return method.invoke(flipDelegate, args);
        });
        assertEquals(List.of(N.typeOf(Object.class), N.typeOf(Object.class)), ContainerTypes.arguments(oneArgFlip));

        final Type<?> boxDelegate = N.typeOf(Box.class);
        final Type<?> openBoxProxy = (Type<?>) Proxy.newProxyInstance(Type.class.getClassLoader(), new Class<?>[] { Type.class }, (proxy, method, args) -> {
            return switch (method.getName()) {
                case "reflectType" -> Box.class;
                case "parameterTypes" -> List.of(N.typeOf(Object.class), N.typeOf(Object.class));
                case "equals" -> proxy == args[0];
                case "hashCode" -> System.identityHashCode(proxy);
                default -> method.invoke(boxDelegate, args);
            };
        });
        assertInstanceOf(ParameterizedType.class, ContainerTypes.boundedBeanType(openBoxProxy));
        assertNull(emptyMapParams.javaType());
    }

    @Test
    void boundedPropertySkipsImmutableUnchangedAndOverriddenInheritedProperties() {
        final var setterOnlyInfo = ParserUtil.getBeanInfo(RawBoundedSetterOverrideChild.class);
        // Plain inherited property has identical jsonXmlType -> returns original.
        final var plain = setterOnlyInfo.getPropInfo("plain");
        assertSame(plain, ContainerTypes.boundedProperty(setterOnlyInfo, plain));
        // Overridden setter only (same field & getter, different setter) -> returns original.
        final var setterOnly = setterOnlyInfo.getPropInfo("value");
        assertSame(setterOnly, ContainerTypes.boundedProperty(setterOnlyInfo, setterOnly));

        // Child adds getter to parent's public field (same field, different getter) -> returns original.
        final var getterAddedInfo = ParserUtil.getBeanInfo(RawBoundedGetterAddedChild.class);
        final var getterAdded = getterAddedInfo.getPropInfo("value");
        assertSame(getterAdded, ContainerTypes.boundedProperty(getterAddedInfo, getterAdded));

        // Method-only property on raw bounded parent recovers the bounded type when accessors match.
        final var fieldAddedInfo = ParserUtil.getBeanInfo(RawBoundedFieldAddedChild.class);
        final var fieldAdded = fieldAddedInfo.getPropInfo("value");
        assertEquals(N.typeOf("List<Long>"), ContainerTypes.boundedProperty(fieldAddedInfo, fieldAdded).jsonXmlType);

        // Immutable raw bounded parent -> returns original.
        assertTrue(ParserUtil.getBeanInfo(ImmutableBoundedBase.class).isImmutable);
        final var immutableChildInfo = ParserUtil.getBeanInfo(MutableChildOfImmutableBase.class);
        assertFalse(immutableChildInfo.isImmutable);
        final var inherited = immutableChildInfo.getPropInfo("value");
        assertSame(inherited, ContainerTypes.boundedProperty(immutableChildInfo, inherited));
    }

    @Test
    void listOfAndIterableAsListFallbackAndNestedOwnerAndWildcardPaths() throws Exception {
        // Fallback catch in listOf (L1246-1247) and iterableAsList (L1266-1268).
        final Type<?> stringType = N.typeOf(String.class);
        final Type<?> failingReflectString = (Type<?>) Proxy.newProxyInstance(Type.class.getClassLoader(), new Class<?>[] { Type.class },
                (proxy, method, args) -> {
                    if ("reflectType".equals(method.getName())) {
                        throw new IllegalStateException("reflect unavailable");
                    }
                    return method.invoke(stringType, args);
                });
        assertEquals(N.typeOf("List<String>"), ContainerTypes.listOf(failingReflectString));

        final Type<?> iterableString = N.typeOf("Iterable<String>");
        final Type<?> failingReflectIterable = (Type<?>) Proxy.newProxyInstance(Type.class.getClassLoader(), new Class<?>[] { Type.class },
                (proxy, method, args) -> {
                    if ("reflectType".equals(method.getName())) {
                        throw new IllegalStateException("reflect unavailable");
                    }
                    return method.invoke(iterableString, args);
                });
        assertSame(failingReflectIterable, ContainerTypes.iterableAsList(failingReflectIterable));

        // listType name mismatch (L1285 false) and name resolution exception (L1288-1290).
        assertEquals(N.typeOf("List<String>"), ContainerTypes.listOf(new MismatchedNameType("Integer")));
        assertEquals(N.typeOf("List<String>"), ContainerTypes.listOf(new MismatchedNameType("Invalid<Name")));

        // listName with empty arguments: raw Iterable (L1307 true) and non-parameterized inner class with Iterable owner (L1307 false).
        assertEquals(N.typeOf("Map<Base64Encoded, List>"), ContainerTypes.iterableAsList(N.typeOf("Map<Base64Encoded, Iterable>")));
        final Type<?> iterableOwner = field("iterableOwner");
        final Type<?> mapDelegate = N.typeOf("Map<Base64Encoded, Object>");
        final Type<?> codecWithIterableOwner = (Type<?>) Proxy.newProxyInstance(Type.class.getClassLoader(), new Class<?>[] { Type.class },
                (proxy, method, args) -> {
                    if ("parameterTypes".equals(method.getName())) {
                        return List.of(N.typeOf("Base64Encoded"), iterableOwner);
                    }
                    return method.invoke(mapDelegate, args);
                });
        assertEquals(Map.class, ContainerTypes.iterableAsList(codecWithIterableOwner).javaType());

        // Doubly nested parameterized owner (L1349) and lower-bounded non-Iterable wildcard (L1366).
        final Type<?> deepIterableOwner = field("deepIterableOwner");
        assertFalse(ContainerTypes.iterableAsList(deepIterableOwner).reflectType().getTypeName().contains("java.lang.Iterable"));
        final Type<?> deepPlainOwner = field("deepPlainOwner");
        assertSame(deepPlainOwner, ContainerTypes.iterableAsList(deepPlainOwner));
        final Type<?> nonIterableLowerOwner = field("nonIterableLowerOwner");
        assertSame(nonIterableLowerOwner, ContainerTypes.iterableAsList(nonIterableLowerOwner));

        // ResolvedWildcardType.toString() returning "?" (L1122-1123) and equals with mismatched lowerBounds (L1109).
        final WildcardType multiUpper = new WildcardType() {
            @Override
            public java.lang.reflect.Type[] getUpperBounds() {
                return new java.lang.reflect.Type[] { Object.class, Iterable.class };
            }

            @Override
            public java.lang.reflect.Type[] getLowerBounds() {
                return new java.lang.reflect.Type[0];
            }
        };
        final WildcardType resolvedWildcard = assertInstanceOf(WildcardType.class, ContainerTypes.iterableAsList(multiUpper));
        assertEquals("?", resolvedWildcard.toString());
        assertEquals(Object.class, ContainerTypes.substituteTypeVariables(multiUpper, Map.of(), true));

        final var lowerDecl = (ParameterizedType) Declarations.class.getDeclaredField("lowerIterableArrays").getGenericType();
        final var resolvedLower = assertInstanceOf(WildcardType.class,
                ((ParameterizedType) ContainerTypes.iterableAsList(lowerDecl)).getActualTypeArguments()[0]);
        final WildcardType differentLower = new WildcardType() {
            @Override
            public java.lang.reflect.Type[] getUpperBounds() {
                return resolvedLower.getUpperBounds();
            }

            @Override
            public java.lang.reflect.Type[] getLowerBounds() {
                return new java.lang.reflect.Type[] { String.class };
            }
        };
        assertFalse(resolvedLower.equals(differentLower));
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
    void aWildcardIsNotANamedCodec() throws Exception {
        assertEquals("List<Number>", ContainerTypes.iterableAsList(N.typeOf("Iterable<? extends Number>")).name());
        assertEquals("List<Set<Number>>", ContainerTypes.listOf(N.typeOf("Set<? extends Number>")).name());
        assertEquals(List.of(N.typeOf(String.class), N.typeOf(Number.class)), ContainerTypes.arguments(field("wildcardFlip")));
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

        public class InPair<U> {
            public T first;
            public U second;
        }
    }

    public static class DeepOuter<A> {
        public class Middle<B> {
            public class Leaf {
                public A a;
                public B b;
            }
        }
    }

    static class MissingBoundBean<T extends Type<?>> {
    }

    static class DirectMapArray extends ArrayList<ByName<Long>[]> {
    }

    static class NestedMap extends ArrayList<ByName<ByName<Long>>> {
    }

    static class BeanWithByNameBound<T extends ByName<Long>> {
        public T data;
    }

    static class NonSelfLower<T extends Comparable<? super String>> {
    }

    static class FixedOwnerList extends ArrayList<GenericFields<Long>.Rows> {
    }

    public static class BoundedMutableBase<T extends List<Long>> {
        private T value;
        public String plain;

        public T getValue() {
            return value;
        }

        public void setValue(final T value) {
            this.value = value;
        }
    }

    public static class BoundedFieldBase<T extends List<Long>> {
        public T value;

        public void setValue(final T value) {
            this.value = value;
        }
    }

    @SuppressWarnings("rawtypes")
    public static class RawBoundedGetterAddedChild extends BoundedFieldBase {
        public List getValue() {
            return (List) value;
        }
    }

    @SuppressWarnings("rawtypes")
    public static class RawBoundedSetterOverrideChild extends BoundedMutableBase {
        @Override
        @SuppressWarnings("unchecked")
        public void setValue(final List value) {
            super.setValue(value);
        }
    }

    public static class BoundedMethodOnlyBase<T extends List<Long>> {
        private T backing;

        public T getValue() {
            return backing;
        }

        public void setValue(final T value) {
            backing = value;
        }
    }

    @SuppressWarnings("rawtypes")
    public static class RawBoundedFieldAddedChild extends BoundedMethodOnlyBase {
        public List value;
    }

    public static class ImmutableBoundedBase<T extends List<Long>> {
        private final T value;

        public ImmutableBoundedBase(final T value) {
            this.value = value;
        }

        public T getValue() {
            return value;
        }
    }

    @SuppressWarnings("rawtypes")
    public static class MutableChildOfImmutableBase extends ImmutableBoundedBase {
        public String extra;

        public MutableChildOfImmutableBase() {
            super(null);
        }
    }

    static final class MismatchedNameType extends AbstractType<String> {
        MismatchedNameType(final String name) {
            super(name);
        }

        @Override
        public Class<String> javaType() {
            return String.class;
        }

        @Override
        public String stringOf(final String value) {
            return value;
        }

        @Override
        public String valueOf(final String text) {
            return text;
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

    static class Amounts<T extends BigDecimal> extends ArrayList<T> {
    }

    static class Scales<T extends BigDecimal> extends ArrayList<List<T>> {
    }

    static class LongRows<T extends List<Long>> extends ArrayList<T> {
    }

    static class LinkedRows<T extends java.util.LinkedList<Long>> extends ArrayList<T> {
    }

    static class AnyRows<T extends List<?>> extends ArrayList<T> {
    }

    static class DependentRows<K extends List<?>, V extends K> extends LinkedHashMap<K, V> {
    }

    static class NestedRows<T extends List<T>> extends ArrayList<T> {
    }

    static class ListsByNumber<K extends Number, V extends List<K>> extends LinkedHashMap<K, V> {
    }

    public static class Listed<T extends List<Long>> {
        public T value;
    }

    public static class Priced<T extends BigDecimal> {
        public T value;

        class Prices extends ArrayList<T> {
        }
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
        Numbers<? extends Integer> someIntegers;
        Numbers<? extends Number> someNumbers;
        Flip<? extends Number, String> wildcardFlip;
        Numbers<? extends Comparable<?>> comparables;
        Amounts<? extends Number> numberAmounts;
        Amounts<? extends Comparable<?>> comparableAmounts;
        Scales<? extends Number> numberScales;
        LongRows<? extends Collection<?>> collectionRows;
        AnyRows<? extends Collection<Long>> collectionsOfLongs;
        LongRows<? extends List<?>> listRows;
        LongRows<? extends List<? extends Number>> numberListRows;
        LinkedRows<? extends List<Long>> linkedRows;
        Listed<? extends List<? extends Number>> numberListed;
        DependentRows<List<Long>, ? extends List<?>> dependentRows;
        DependentRows<List<Long>, ? extends List<? extends Number>> dependentNumberRows;
        LongRows<? extends List> rawListRows;
        LongRows<List<Long>> explicitRows;
        LongRows<ArrayList<Long>> narrowerRows;
        LongRows<? extends List<Long>> sameRows;
        AnyRows<? extends List<?>> anyListRows;
        NestedRows<? extends List<?>> recursiveRows;
        ListsByNumber<Long, ? extends List<?>> listsByNumber;
        Listed<? extends List<?>> listListed;
        Priced<? extends Number> numberPriced;
        Priced<?> openPriced;
        Priced<? extends Number>.Prices numberPrices;
        Intersection<? extends Long> longIntersection;
        Intersection<? extends Number> numberIntersection;
        Pair<String, ?> partlyBound;
        List<?> unbounded;
        Map<?, ? super Number> lower;
        Dependent<Long, ?> dependent;
        Dependent<Long, ? extends Number> widerDependent;
        Dependent<? extends Serializable, ? extends Serializable> widerDependents;
        Dependent<Number, ? extends Integer> narrowerDependent;
        ByItems<Long, ? extends Number> widerByItems;
        Dependent<Long, ?>.Part part;
        ByItems<Long, ?> byItems;
        Same<String, ?> dependentString;
        Values<Long, ?> dependentList;
        Growing<Long> growing;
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
        Envelope<? super String>.Body nonIterableLowerOwner;
        List<? extends GenericFields<Long>.Rows> wildcardOwnerRows;
        OuterBean<Long>.InPair<String> innerGeneric;
        DeepOuter<Iterable<Long>>.Middle<String>.Leaf deepIterableOwner;
        DeepOuter<Long>.Middle<String>.Leaf deepPlainOwner;
    }
}
