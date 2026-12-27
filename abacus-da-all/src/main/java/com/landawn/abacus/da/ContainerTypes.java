/*
 * Copyright (C) 2015 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 */

package com.landawn.abacus.da;

import java.lang.ref.SoftReference;
import java.lang.ref.WeakReference;
import java.lang.reflect.GenericArrayType;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.TypeVariable;
import java.lang.reflect.WildcardType;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.function.Function;

import com.landawn.abacus.annotation.Internal;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.parser.ParserUtil.BeanInfo;
import com.landawn.abacus.parser.ParserUtil.PropInfo;
import com.landawn.abacus.type.JSONType;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.type.TypeFactory;
import com.landawn.abacus.type.XMLType;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.TypeAttrParser;

/**
 * Resolves the actual arguments a class supplies to {@link Collection} or {@link Map} through its generic hierarchy.
 * Resolution stops at the immediate arguments, including for recursive declarations such as
 * {@code Children extends ArrayList<Children>}. Callers following multiple levels must guard against cycles.
 */
@Internal
public final class ContainerTypes {
    /** Per class: how it gives {@link Collection} its element type or {@link Map} its key and value types, see {@link ContainerArguments}. */
    private static final ClassValue<ContainerArguments> containerArgumentsPool = new ClassValue<>() {
        @Override
        protected ContainerArguments computeValue(final Class<?> cls) {
            try {
                return resolveContainerArguments(cls);
            } catch (final RuntimeException | LinkageError e) {
                // Class metadata must never fail a read (it is computed for every bean with a property of the class): a
                // declaration reflection cannot resolve binds nothing, and its values are kept as decoded.
                return ContainerArguments.EMPTY;
            }
        }
    };

    /** The Type of {@code Object}: a position that is not resolved, whose values are kept as decoded. */
    private static final Type<?> OBJECT_TYPE = N.typeOf(Object.class);
    private static final List<Type<?>> UNKNOWN_ELEMENT = List.of(OBJECT_TYPE);
    private static final List<Type<?>> UNKNOWN_MAPPING = List.of(OBJECT_TYPE, OBJECT_TYPE);

    // A specialization can refer to classes loaded independently of its raw class. Keep neither its key nor
    // its result alive after the application and the type factory release it. Plain List and Map bypass these caches.
    private static final Cache<Type<?>, List<Type<?>>> specializationPool = new Cache<>();
    private static final Cache<Type<?>, Type<?>> iterableListTypePool = new Cache<>();
    private static final Cache<Type<?>, Type<?>> listTypePool = new Cache<>();
    private static final Cache<Object, OwnerArguments> ownerArgumentsPool = new Cache<>();
    private static final Cache<Type<?>, java.lang.reflect.Type> boundedBeanTypePool = new Cache<>();

    /**
     * Per class: whether it or a class enclosing it (an inner class uses the type variables of both) has a type variable
     * with a bound other than {@code Object}, the only beans {@link #boundedBeanType(Type)} resolves.
     */
    private static final ClassValue<Boolean> boundedVariablesPool = new ClassValue<>() {
        @Override
        protected Boolean computeValue(final Class<?> cls) {
            try {
                for (Class<?> c = cls; c != null; c = Modifier.isStatic(c.getModifiers()) ? null : c.getDeclaringClass()) {
                    for (final TypeVariable<?> variable : c.getTypeParameters()) {
                        if (variable.getBounds()[0] != Object.class) {
                            return Boolean.TRUE;
                        }
                    }
                }
            } catch (final RuntimeException | LinkageError e) {
                // a declaration reflection cannot resolve keeps its reflection type
            }

            return Boolean.FALSE;
        }
    };

    // ParserUtil starts a new, empty binding scope at a raw superclass. A parameterized declaration of the
    // child cannot carry arguments across that boundary. Remember only the ancestors that need a second lookup.
    private static final ClassValue<List<Class<?>>> rawBoundedParents = new ClassValue<>() {
        @Override
        protected List<Class<?>> computeValue(final Class<?> cls) {
            final List<Class<?>> parents = new ArrayList<>();
            try {
                for (Class<?> child = cls; child != null && child != Object.class; child = child.getSuperclass()) {
                    if (child.getGenericSuperclass() instanceof final Class<?> parent && boundedVariablesPool.get(parent)) {
                        parents.add(parent);
                    }
                }
            } catch (final RuntimeException | LinkageError e) {
                // a declaration reflection cannot resolve keeps its raw properties, matching boundedVariablesPool
            }
            return List.copyOf(parents);
        }
    };

    private ContainerTypes() {
    }

    /**
     * Looks up a class without requiring the factory to expand an entire inherited container hierarchy.
     * For a fixed container whose inferred layout cannot be materialized, the adapter resolves its slots
     * one level at a time through {@link #arguments(Type)}.
     *
     * @param <T> the requested Java type
     * @param cls the destination class
     * @return the factory descriptor or an open descriptor for the same container class
     */
    public static <T> Type<T> typeOf(final Class<T> cls) {
        try {
            return N.typeOf(cls);
        } catch (final IllegalArgumentException e) {
            if (cls == null || cls.getTypeParameters().length != 0 || !Collection.class.isAssignableFrom(cls) && !Map.class.isAssignableFrom(cls)) {
                throw e;
            }
            // The factory limits a single descent through uncached slots. Resolve a long, finite
            // chain from its leaf so each lookup has its immediate child, even in an isolated loader.
            // Stop at the first repeated class rather than following a recursive declaration forever.
            if (Collection.class.isAssignableFrom(cls)) {
                final LinkedHashSet<Class<?>> chain = new LinkedHashSet<>();
                Class<?> current = cls;
                while (chain.add(current)) {
                    final java.lang.reflect.Type[] slots = resolveTypeArguments(current, Collection.class);
                    if (slots == null || !(slots[0] instanceof final Class<?> next) || !Collection.class.isAssignableFrom(next)
                            || next.getTypeParameters().length != 0) {
                        break;
                    }
                    current = next;
                }
                if (chain.size() > 1) {
                    try {
                        for (final Class<?> level : chain.reversed()) {
                            N.typeOf(level);
                        }
                        return N.typeOf(cls);
                    } catch (final IllegalArgumentException ignored) {
                        // An unsupported leaf, such as Enum, still needs open slots.
                    }
                }
            }
            // Pass the actual Class to preserve identity for containers loaded outside the application loader.
            final List<java.lang.reflect.Type> open = Map.class.isAssignableFrom(cls) ? List.of(Object.class, Object.class) : List.of(Object.class);
            return TypeFactory.getType(new ResolvedParameterizedType(cls, open));
        }
    }

    /**
     * Resolves the element type of a collection or the key and value types of a map. A class may fix, reorder or
     * nest its type arguments in its supertypes. For example, {@code Flip<A, B> extends HashMap<B, A>} with
     * {@code Flip<Long, String>} has string keys and long values. Open positions use their upper bound or {@code Object}.
     *
     * @param type the declared type
     * @return one argument for a collection, two for a map, or an empty list for any other type
     */
    public static List<Type<?>> arguments(final Type<?> type) {
        final Class<?> cls = type.javaType();
        final boolean map = Map.class.isAssignableFrom(cls);

        if (!map && !Collection.class.isAssignableFrom(cls)) {
            return List.of();
        }

        final List<Type<?>> resolved = containerTypeArguments(type);

        return resolved.size() == (map ? 2 : 1) ? resolved : map ? UNKNOWN_MAPPING : UNKNOWN_ELEMENT;
    }

    /**
     * Tests whether a container inherits its layout or requires a more specific key, value or element
     * binding. An inherited layout still needs the adapter's shape and singleton checks even when the
     * standard codec already exposes the resolved slots.
     *
     * @param type declared container type
     * @return whether the adapter should process the resolved arguments
     */
    public static boolean hasAdjustedArguments(final Type<?> type) {
        return hasAdjustedArguments(type, arguments(type));
    }

    static boolean hasAdjustedArguments(final Type<?> type, final List<Type<?>> resolved) {
        final ContainerArguments layout = containerArgumentsPool.get(type.javaType());
        if (!resolved.isEmpty() && layout.layout() == Layout.INHERITED && layout.template() != null) {
            return true;
        }
        final List<Type<?>> declared = type.parameterTypes();
        if (resolved == declared) {
            return false;
        }

        for (int i = 0; i < resolved.size(); i++) {
            final Type<?> actual = resolved.get(i);
            final Type<?> original = i < declared.size() ? declared.get(i) : OBJECT_TYPE;
            // For an open List<T> the factory names the erased slot "T". Resolving it to Object
            // does not change conversion. Treating it as a new binding makes a recursive bean
            // such as Node<List<T>> reparse every subtree just to recover the same values.
            if (!isExplicitBinding(actual) && !isExplicitBinding(original)) {
                continue;
            }
            if (!actual.equals(original)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Resolves the element of an object array or collection, or the value of a map.
     *
     * @param type the declared type
     * @return the element or value type, or {@code Object} if unknown or inapplicable
     */
    public static Type<?> element(final Type<?> type) {
        if (type.isObjectArray()) {
            return type.elementType();
        }

        final List<Type<?>> arguments = arguments(type);

        return arguments.isEmpty() ? OBJECT_TYPE : arguments.getLast();
    }

    /**
     * Whether the Abacus map writer's {@code "null"} spelling denotes an absent key for this leaf type.
     * Text-compatible keys keep that literal and binary codecs can even read it as Base64.
     * For structured keys, a null key must remain distinct from a collection containing one null.
     *
     * @param type the key type after unwrapping any generic value wrappers
     * @return whether to use the leaf type's default value instead of parsing the four letters
     */
    public static boolean isStoredNullKeyType(final Type<?> type) {
        final Class<?> cls = type.javaType();
        return type.isOptionalOrNullable() || Number.class.isAssignableFrom(cls) || cls == Boolean.class || cls == Character.class
                || Enum.class.isAssignableFrom(cls) || cls == java.util.UUID.class || cls == com.landawn.abacus.util.HBaseColumn.class
                || java.util.Date.class.isAssignableFrom(cls) || java.util.Calendar.class.isAssignableFrom(cls)
                || java.time.temporal.TemporalAccessor.class.isAssignableFrom(cls) || java.time.temporal.TemporalAmount.class.isAssignableFrom(cls)
                || type.isArray() || type.isCollection() || cls == Iterable.class || type.isMap() || type.isBean();
    }

    /**
     * Tests whether the class passes its own type parameters unchanged and in order to {@link Collection} or {@link Map}.
     *
     * @param cls the declared class
     * @return {@code false} for fixed, nested, reordered or otherwise unrelated parameters
     */
    public static boolean usesDeclaredArguments(final Class<?> cls) {
        return containerArgumentsPool.get(cls).layout() != Layout.INHERITED;
    }

    /**
     * Resolves the arguments fixed by a class, including bounds on its own type variables.
     *
     * @param cls the raw class
     * @return the element type or key and value types, or an empty list if none is more specific than {@code Object}
     */
    public static List<Type<?>> boundArguments(final Class<?> cls) {
        return containerArgumentsPool.get(cls).bound();
    }

    /**
     * Bounded, concurrent memoization for resolved type metadata. A specialization such as
     * {@code List<PluginBean>} can retain a class loader through either the type or its resolution.
     * Keys are weakly referenced and values are softly referenced so unanchored metadata survives
     * minor collections while remaining reclaimable under memory pressure. Eviction, a slot collision
     * or a concurrent lookup can cause a repeated resolution, so use this only for repeatable metadata
     * computations.
     *
     * @param <K> the type or declaration used as an identity key
     * @param <V> the resolved metadata type
     */
    public static final class Cache<K, V> {
        static final int CAPACITY = 4096;
        private final AtomicReferenceArray<Entry<K, V>> entries = new AtomicReferenceArray<>(CAPACITY);

        private static final class Entry<K, V> extends WeakReference<K> {
            // SoftReference keeps newly computed metadata alive across minor GCs while still
            // allowing reclamation (and breaking V -> K classloader cycles) under memory pressure.
            final SoftReference<V> value;

            Entry(final K key, final V value) {
                super(key);
                this.value = new SoftReference<>(value);
            }
        }

        /** Creates an empty cache. */
        public Cache() {
        }

        /**
         * Looks up the exact type instance. A matching type name alone cannot distinguish class loaders.
         *
         * @param type the declared type
         * @return the resolved metadata, or {@code null} on a miss
         */
        public V get(final K type) {
            final Entry<K, V> entry = entries.get(slot(type));
            return entry != null && entry.refersTo(type) ? entry.value.get() : null;
        }

        /**
         * Publishes a resolution, replacing the previous occupant of its slot.
         *
         * @param type the declared type
         * @param value its resolved metadata
         */
        public void put(final K type, final V value) {
            entries.set(slot(type), new Entry<>(type, Objects.requireNonNull(value)));
        }

        /**
         * Resolves misses without holding a lock. Reflection can reenter the type factory.
         *
         * @param type the declared type
         * @param resolver computes a non-null result
         * @return the cached or newly computed metadata
         */
        public V resolve(final K type, final Function<K, V> resolver) {
            final V existing = get(type);
            if (existing != null) {
                return existing;
            }
            final V value = resolver.apply(type);
            put(type, value);
            return value;
        }

        static int slot(final Object type) {
            final int hash = System.identityHashCode(Objects.requireNonNull(type));
            return (hash ^ hash >>> 16) & (CAPACITY - 1);
        }
    }

    /** A bounded parameter can depend on another parameter, so its bound may need substitution at the use site. */
    private enum Layout {
        DECLARED, BOUNDED, INHERITED
    }

    /**
     * @param template arguments of Collection or Map expressed in this class's variables, or null for an erased supertype
     * @param layout whether the class passes through its variables in order and whether they carry bounds
     * @param bound the arguments with free variables replaced by their bounds, empty when all are Object
     * @param bindsOwner whether a nested type uses an enclosing instance's generic parameters
     * @param erased reflection types corresponding to bound, including Object arguments
     */
    private record ContainerArguments(java.lang.reflect.Type[] template, Layout layout, List<Type<?>> bound, boolean bindsOwner,
            java.lang.reflect.Type[] erased) {
        private static final ContainerArguments EMPTY = new ContainerArguments(null, Layout.INHERITED, List.of(), false, null);
    }

    /** Computes the {@link ContainerArguments} of {@code cls}. */
    private static ContainerArguments resolveContainerArguments(final Class<?> cls) {
        final Class<?> target = Map.class.isAssignableFrom(cls) ? Map.class : Collection.class.isAssignableFrom(cls) ? Collection.class : null;

        if (target == null) {
            return ContainerArguments.EMPTY;
        }

        final TypeVariable<?>[] variables = cls.getTypeParameters();
        // a generic class is resolved as the type of its own parameters (Nested<T>), which the template is expressed in
        final java.lang.reflect.Type[] template = resolveTypeArguments(variables.length == 0 ? cls : new ResolvedParameterizedType(cls, List.of(variables)),
                target);

        if (template == null) {
            return ContainerArguments.EMPTY;
        }

        boolean bindsOwner = false;
        final java.lang.reflect.Type[] erased = new java.lang.reflect.Type[template.length];

        for (int i = 0; i < template.length; i++) {
            // Substitute type-variable bounds first so e.g. R extends Outer<Long>.Rows is recognized as binding an owner.
            erased[i] = substituteTypeVariables(template[i], Map.of(), true);
            bindsOwner |= bindsOwnerArguments(template[i]) || bindsOwnerArguments(erased[i]);
        }

        Layout layout = Layout.INHERITED;

        if (Arrays.equals(template, variables)) {
            layout = Layout.DECLARED;

            for (final TypeVariable<?> variable : variables) {
                final java.lang.reflect.Type[] bounds = variable.getBounds();

                if (bounds.length > 0 && bounds[0] != Object.class) {
                    layout = Layout.BOUNDED;
                    break;
                }
            }
        }

        return new ContainerArguments(template, layout, toContainerTypes(erased, Map.of()), bindsOwner, erased);
    }

    /**
     * Resolved arguments and their reflection types, which preserve the enclosing type of an inner class.
     *
     * @param arguments the arguments as understood by the type factory
     * @param declarations the corresponding reflection types
     */
    public record OwnerArguments(List<Type<?>> arguments, List<java.lang.reflect.Type> declarations) {
    }

    /**
     * Resolves arguments when an enclosing generic class supplies a binding the type factory cannot represent.
     * Open positions retain their upper bounds, including those supplied by other arguments of the enclosing class.
     *
     * @param type the declared type
     * @param declaration the original reflection type if available
     * @return the arguments with their enclosing types, or {@code null} if ordinary type resolution suffices
     */
    public static OwnerArguments ownerArguments(final Type<?> type, final java.lang.reflect.Type declaration) {
        final Class<?> cls = type.javaType();
        final ContainerArguments arguments = containerArgumentsPool.get(cls);
        if (arguments.template() == null || declaration == null && !arguments.bindsOwner()) {
            return null;
        }

        // The same raw Items type represents both Group<Long>.Items and Group<String>.Items.
        // Cache an explicit binding by the declaration that supplies it, never by Items.class.
        if (declaration instanceof final ParameterizedType parameterized && parameterized.getRawType() == cls) {
            final OwnerArguments cached = ownerArgumentsPool.get(declaration);
            if (cached != null) {
                return cached;
            }
            if (bindsOwnerArguments(parameterized)) {
                final java.lang.reflect.Type[] resolved = resolveTypeArguments(parameterized, Map.class.isAssignableFrom(cls) ? Map.class : Collection.class);
                if (resolved != null) {
                    return cacheOwnerArguments(declaration, resolved, Map.of());
                }
            }
        }

        if (!arguments.bindsOwner()) {
            return null;
        }

        // A class can also fix the enclosing arguments in its superclass, e.g. LongRows
        // extends Group<Long>.Items. In that case the declared type supplies every binding.
        final OwnerArguments cached = ownerArgumentsPool.get(type);
        if (cached != null) {
            return cached;
        }

        final TypeVariable<?>[] variables = cls.getTypeParameters();
        final List<Type<?>> actual = declarationArguments(type, arguments, variables);
        if (variables.length == 0 || actual.size() != variables.length) {
            final java.lang.reflect.Type[] erased = arguments.erased();
            final List<Type<?>> boundTypes = normalizeContainerArguments(arguments.bound(), erased.length);
            final OwnerArguments bound = new OwnerArguments(boundTypes, List.of(erased));
            ownerArgumentsPool.put(type, bound);
            return bound;
        }

        return cacheOwnerArguments(type, arguments.template().clone(), explicitBindings(variables, actual));
    }

    private static List<Type<?>> normalizeContainerArguments(final List<Type<?>> types, final int expectedSize) {
        return types.size() == expectedSize ? types : expectedSize == 2 ? UNKNOWN_MAPPING : UNKNOWN_ELEMENT;
    }

    private static OwnerArguments cacheOwnerArguments(final Object source, final java.lang.reflect.Type[] resolved,
            final Map<TypeVariable<?>, java.lang.reflect.Type> bindings) {
        // Erase open slots with the other arguments still in scope. For V extends K,
        // a later erasure without K would fall back to the bound of K instead of its actual value.
        for (int i = 0; i < resolved.length; i++) {
            resolved[i] = substituteTypeVariables(resolved[i], bindings, true);
        }
        final List<Type<?>> types = normalizeContainerArguments(toContainerTypes(resolved, Map.of()), resolved.length);
        final OwnerArguments result = new OwnerArguments(types, List.of(resolved));
        ownerArgumentsPool.put(source, result);
        return result;
    }

    /**
     * Tells whether {@code type} names, at any depth (as a type argument, an array component or a wildcard's upper bound), an
     * inner class of a parameterized enclosing type ({@code Outer<Long>.Rows}): a parameterized type whose owner type is
     * parameterized.
     */
    private static boolean bindsOwnerArguments(final java.lang.reflect.Type type) {
        if (type instanceof final ParameterizedType parameterized) {
            if (parameterized.getOwnerType() instanceof ParameterizedType) {
                return true;
            }

            for (final java.lang.reflect.Type argument : parameterized.getActualTypeArguments()) {
                if (bindsOwnerArguments(argument)) {
                    return true;
                }
            }
        } else if (type instanceof final GenericArrayType array) {
            return bindsOwnerArguments(array.getGenericComponentType());
        } else if (type instanceof final WildcardType wildcard) {
            for (final java.lang.reflect.Type bound : wildcard.getUpperBounds()) {
                if (bindsOwnerArguments(bound)) {
                    return true;
                }
            }
        }

        return false;
    }

    /**
     * Retains a matching declaration only if its enclosing type carries bindings that the type factory erases.
     *
     * @param declared the field or return type, possibly {@code null}
     * @param expected the expected raw class
     * @return the resolved declaration or {@code null}
     */
    public static java.lang.reflect.Type ownerType(final java.lang.reflect.Type declared, final Class<?> expected) {
        if (declared == null || declared instanceof Class || !bindsOwnerArguments(declared)) {
            return null;
        }

        return matchesRawClass(declared, expected) ? substituteTypeVariables(declared, Map.of(), true) : null;
    }

    private static boolean matchesRawClass(java.lang.reflect.Type declared, Class<?> expected) {
        while (declared instanceof final GenericArrayType array) {
            if (!expected.isArray()) {
                return false;
            }
            declared = array.getGenericComponentType();
            expected = expected.getComponentType();
        }
        return declared instanceof final ParameterizedType parameterized ? parameterized.getRawType() == expected : declared == expected;
    }

    /**
     * Resolves the enclosing type of a property whose declaration depends on its bean's type arguments.
     * For example, both {@code Box<Outer<Long>.Rows>} with a {@code T value} property and a subclass
     * that binds {@code T} in an {@code Outer<T>.Rows} property supply the same element type.
     * The property can also belong to an inner bean whose only type variables are those of its enclosing class.
     *
     * @param declared the property's field, accessor or setter type
     * @param expected the property's resolved raw class
     * @param beanType the actual bean declaration
     * @param declaringClass the class that declares the property
     * @return the matching declaration with enclosing arguments, or {@code null} if no bean binding applies
     */
    public static java.lang.reflect.Type boundOwnerType(final java.lang.reflect.Type declared, final Class<?> expected, final java.lang.reflect.Type beanType,
            final Class<?> declaringClass) {
        return ownerType(boundPropertyType(declared, beanType, declaringClass), expected);
    }

    /**
     * Resolves a property declared by a generic superclass or enclosing class in the context of a concrete bean.
     * This retains the actual subclass when a property descriptor only reports the variable's erased bound.
     *
     * @param declared field, getter or setter declaration
     * @param beanType actual bean declaration
     * @param declaringClass class declaring the property
     * @return the substituted declaration, or {@code null} when there is no binding to apply
     */
    public static java.lang.reflect.Type boundPropertyType(final java.lang.reflect.Type declared, final java.lang.reflect.Type beanType,
            final Class<?> declaringClass) {
        if (declared == null || declared instanceof Class || beanType == declaringClass
                || declaringClass.getTypeParameters().length == 0 && (!declaringClass.isMemberClass() || Modifier.isStatic(declaringClass.getModifiers()))) {
            return null;
        }

        final Map<TypeVariable<?>, java.lang.reflect.Type> bindings = resolveBindings(beanType, declaringClass, Map.of());
        return bindings == null ? null : substituteTypeVariables(declared, bindings, true);
    }

    /**
     * Gets the reflection form of a binding when the class template names a parameterized enclosing type.
     *
     * @param cls the raw class
     * @param index the argument position, zero for elements or keys and one for values
     * @return the reflection type or {@code null} if ordinary resolution suffices
     */
    public static java.lang.reflect.Type boundReflectArgument(final Class<?> cls, final int index) {
        final ContainerArguments arguments = containerArgumentsPool.get(cls);

        return arguments.bindsOwner() ? arguments.erased()[index] : null;
    }

    /** Resolves one layer of a declaration without traversing the resolved element type. */
    private static List<Type<?>> containerTypeArguments(final Type<?> type) {
        final Class<?> cls = type.javaType();
        final ContainerArguments arguments = containerArgumentsPool.get(cls);

        if (arguments.template() == null) {
            return List.of();
        }

        final List<Type<?>> actual = type.parameterTypes();
        boolean hasBinding = false;
        // For Map<K, V extends K>, the V of Map<Long, ?> is Long, even though the raw class alone gives Object.
        // Only specialize can tell if a bounded slot is open, as it has all the supplied bindings in scope (see isOpen).
        boolean needsSubstitution = arguments.layout() != Layout.DECLARED;

        for (final Type<?> argument : actual) {
            if (isExplicitBinding(argument)) {
                hasBinding = true;
            } else if (argument != OBJECT_TYPE) {
                // Unbounded wildcards also need normalization to the ordinary Object type.
                needsSubstitution = true;
            }
        }

        if (!needsSubstitution && actual.size() == arguments.template().length) {
            return actual;
        }

        if (!hasBinding) {
            return arguments.bound();
        }

        // Class.getTypeParameters() clones its array. Keep that work off the per-row cache hit path.
        return specializationPool.resolve(type, ContainerTypes::specialize);
    }

    private static List<Type<?>> specialize(final Type<?> type) {
        final Class<?> cls = type.javaType();
        final ContainerArguments arguments = containerArgumentsPool.get(cls);
        final TypeVariable<?>[] variables = cls.getTypeParameters();
        final List<Type<?>> actual = declarationArguments(type, arguments, variables);
        if (variables.length == 0 || actual.size() != variables.length) {
            return arguments.bound();
        }

        final Map<TypeVariable<?>, java.lang.reflect.Type> bindings = explicitBindings(variables, actual);
        if (arguments.layout() == Layout.BOUNDED && bindings.size() == variables.length) {
            // No bound applies. Keep the declared arguments, including their codecs.
            return actual;
        }

        // Reflection sees only Object for JSON<Object> and XML<Object>. Keep the slots even if they all
        // erased to Object, so the declared codecs can be restored in their inherited positions.
        final List<Type<?>> resolved = normalizeContainerArguments(toContainerTypes(arguments.template(), bindings), arguments.template().length);
        List<Type<?>> exact = null;
        for (int i = 0; i < resolved.size(); i++) {
            // The reflection types used for the substitution cannot carry a codec, so take such an argument as it is.
            final int index = Arrays.asList(variables).indexOf(arguments.template()[i]);
            if (index >= 0 && hasNamedCodec(actual.get(index))) {
                if (exact == null) {
                    exact = new ArrayList<>(resolved);
                }
                exact.set(i, actual.get(index));
            }
        }
        return exact == null ? resolved : List.copyOf(exact);
    }

    // abacus-common 8.3.7 projects reflected declarations onto Collection/Map slots. Match those slots
    // against the class template before applying bounds, or Flip<V,K> gets reversed twice and
    // Nested<T> extends ArrayList<List<T>> acquires an extra list. Explicit named codecs are supplied
    // in declaration order and cannot originate from a Java generic signature.
    private static List<Type<?>> declarationArguments(final Type<?> type, final ContainerArguments layout, final TypeVariable<?>[] variables) {
        final List<Type<?>> slots = type.parameterTypes();
        if (layout.layout() != Layout.INHERITED || variables.length == 0 || layout.template() == null || slots.size() != layout.template().length
                || slots.stream().anyMatch(ContainerTypes::hasNamedCodec)) {
            return slots;
        }
        final Map<TypeVariable<?>, Type<?>> found = new HashMap<>();
        for (int i = 0; i < slots.size(); i++) {
            if (!matchSlot(layout.template()[i], slots.get(i), found)) {
                // A raw handler can supply Object placeholders instead of the inherited structure.
                return slots;
            }
        }
        final List<Type<?>> declared = new ArrayList<>(variables.length);
        for (final TypeVariable<?> variable : variables) {
            declared.add(found.getOrDefault(variable, OBJECT_TYPE));
        }
        return declared;
    }

    private static boolean matchSlot(final java.lang.reflect.Type template, final Type<?> slot, final Map<TypeVariable<?>, Type<?>> found) {
        if (template instanceof final TypeVariable<?> variable) {
            found.putIfAbsent(variable, slot);
        } else if (template instanceof final GenericArrayType array) {
            return slot.isObjectArray() && matchSlot(array.getGenericComponentType(), slot.elementType(), found);
        } else if (template instanceof final ParameterizedType parameterized && parameterized.getRawType() instanceof final Class<?> raw) {
            if (slot.javaType() != raw) {
                return false;
            }
            // An inner collection may take its only variable from its owner, e.g. Group<K>.Items.
            final java.lang.reflect.Type[] nested = Map.class.isAssignableFrom(raw) ? resolveTypeArguments(parameterized, Map.class)
                    : Collection.class.isAssignableFrom(raw) ? resolveTypeArguments(parameterized, Collection.class) : parameterized.getActualTypeArguments();
            if (nested == null || nested.length != slot.parameterTypes().size()) {
                return false;
            }
            for (int i = 0; i < nested.length; i++) {
                if (!matchSlot(nested[i], slot.parameterTypes().get(i), found)) {
                    return false;
                }
            }
            if (parameterized.getOwnerType() instanceof final ParameterizedType owner) {
                if (slot.reflectType() instanceof final ParameterizedType actual && actual.getOwnerType() instanceof final ParameterizedType actualOwner) {
                    return matchSlot(owner, TypeFactory.getType(actualOwner), found);
                }
                // ObjectType retains an enclosing declaration only in its name (Group<Long>.Rows).
                final int end = slot.name().lastIndexOf(">.");
                if (end >= 0) {
                    final String[] names = TypeAttrParser.parse(slot.name().substring(0, end + 1)).getTypeParameters();
                    final java.lang.reflect.Type[] args = owner.getActualTypeArguments();
                    for (int i = 0; i < args.length && i < names.length; i++) {
                        if (!matchSlot(args[i], TypeFactory.getType(names[i]), found)) {
                            return false;
                        }
                    }
                }
            }
        }
        return true;
    }

    /**
     * Tells whether {@code type} is or contains, as a type argument or array component, a codec selected by name, such as
     * {@code Base64Encoded}, {@code JSON<List<Long>>} or an enum stored by ordinal. Its reflection type denotes only the
     * Java class, whose default codec reads another format.
     */
    private static boolean hasNamedCodec(final Type<?> type) {
        if (isTextCodec(type)) {
            return true;
        } else if (type.isObjectArray()) {
            return hasNamedCodec(type.elementType());
        }

        final List<Type<?>> arguments = type.parameterTypes();
        if (arguments.isEmpty()) {
            // An open position is an Object type with the name of its variable, a bean Type can keep its enclosing type, and the
            // Type of a wildcard such as "? extends Number" reads like its bound.
            return type.javaType() != Object.class && !type.isBean() && !type.name().startsWith("? ") && !type.name().contains(">.")
                    && !N.typeOf(type.javaType()).equals(type);
        }

        for (final Type<?> argument : arguments) {
            if (hasNamedCodec(argument)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isExplicitBinding(final Type<?> type) {
        return type.javaType() != Object.class || isTextCodec(type);
    }

    /** Leaves open arguments unbound, so that {@code Pair<String, ?>} still honors the bound of {@code B extends Number}. */
    private static Map<TypeVariable<?>, java.lang.reflect.Type> explicitBindings(final TypeVariable<?>[] variables, final List<Type<?>> actual) {
        final Map<TypeVariable<?>, java.lang.reflect.Type> bindings = HashMap.newHashMap(variables.length);
        for (int i = 0; i < variables.length; i++) {
            if (isExplicitBinding(actual.get(i))) {
                bindings.put(variables[i], toReflectType(actual.get(i)));
            }
        }
        // Compare only when all are present: the bound of V extends K is the argument supplied for K.
        for (int i = 0; i < variables.length; i++) {
            if (!isTextCodec(actual.get(i)) && isOpen(variables[i], bindings)) {
                bindings.remove(variables[i]);
            }
        }
        return bindings;
    }

    /**
     * Tells whether the argument bound to {@code variable} says less than the variable's own bound, which then applies:
     * {@code Object}, or the upper bound of a wider wildcard. A {@code Cell<? extends Number>} of {@code Cell<T extends BigDecimal>}
     * can only hold a {@code BigDecimal}, and a {@code Box<? extends List<?>>} of {@code Box<T extends List<Long>>} a {@code List<Long>}.
     * Any other argument has to satisfy the bound, so it is never wider.
     */
    private static boolean isOpen(final TypeVariable<?> variable, final Map<TypeVariable<?>, java.lang.reflect.Type> bindings) {
        final java.lang.reflect.Type argument = bindings.get(variable);
        if (argument == Object.class) {
            return variable.getBounds()[0] != Object.class;
        }

        final Class<?> supplied = rawClass(argument);
        final java.lang.reflect.Type bound = supplied == null ? null : effectiveBound(variable, bindings);
        final Class<?> boundClass = rawClass(bound);
        if (boundClass == null || !supplied.isAssignableFrom(boundClass) || supplied == boundClass && !statesArgument(bound, variable)) {
            return false;
        }

        // List<? extends Number> is wider than List<Long>, but Collection<Long> supplies information
        // absent from a List<?> bound. Compare the nested declarations before discarding either side.
        return boundClass.getTypeParameters().length == 0 || !(argument instanceof ParameterizedType)
                || widerArguments(argument, substituteTypeVariables(bound, bindings, false));
    }

    private static boolean widerArguments(final java.lang.reflect.Type argument, final java.lang.reflect.Type bound) {
        if (!(argument instanceof final ParameterizedType supplied) || !(bound instanceof final ParameterizedType required)) {
            return false;
        }
        final java.lang.reflect.Type[] actual = supplied.getActualTypeArguments();
        final java.lang.reflect.Type[] expected = required.getActualTypeArguments();
        if (actual.length != expected.length) {
            return false;
        }
        boolean wider = supplied.getRawType() != required.getRawType();
        for (int i = 0; i < actual.length; i++) {
            if (actual[i].equals(expected[i])) {
                continue;
            }
            final Class<?> a = rawClass(actual[i]);
            final Class<?> b = rawClass(expected[i]);
            if (a == null || b == null || !a.isAssignableFrom(b) || actual[i] instanceof ParameterizedType && !widerArguments(actual[i], expected[i])) {
                return false;
            }
            wider = true;
        }
        return wider;
    }

    /** Returns the bound of {@code variable}, including a more specific parameterization supplied for {@code K} in {@code V extends K}. */
    private static java.lang.reflect.Type effectiveBound(final TypeVariable<?> variable, final Map<TypeVariable<?>, java.lang.reflect.Type> bindings) {
        final java.lang.reflect.Type bound = variable.getBounds()[0];
        if (!(bound instanceof final TypeVariable<?> other)) {
            return bound;
        }

        final java.lang.reflect.Type inherited = effectiveBound(other, bindings);
        final Class<?> inheritedClass = rawClass(inherited);
        final Class<?> supplied = rawClass(bindings.get(other));
        if (supplied == inheritedClass && bindings.get(other) instanceof ParameterizedType && !isOpen(other, bindings)) {
            return bindings.get(other);
        }
        return supplied == null || inheritedClass == null || supplied.isAssignableFrom(inheritedClass) ? inherited : bindings.get(other);
    }

    /** Tells whether the bound names an argument, as in {@code List<Long>} but not in {@code List<?>} or a recursive {@code T extends List<T>}. */
    private static boolean statesArgument(final java.lang.reflect.Type bound, final TypeVariable<?> variable) {
        return bound instanceof final ParameterizedType parameterized && Arrays.stream(parameterized.getActualTypeArguments())
                .anyMatch(stated -> !stated.equals(variable) && !(stated instanceof final WildcardType open && open.getUpperBounds()[0] == Object.class));
    }

    /** Returns the class of a declaration, or {@code null} for a type variable or generic array. */
    private static Class<?> rawClass(final java.lang.reflect.Type type) {
        return type instanceof final Class<?> cls ? cls
                : type instanceof final ParameterizedType parameterized && parameterized.getRawType() instanceof final Class<?> raw ? raw : null;
    }

    /** {@code JSON<List<Long>>} and {@code XML<List<Long>>} report {@code List} as their class but {@code List<Long>} as their argument. */
    static boolean isTextCodec(final Type<?> type) {
        return type instanceof JSONType || type instanceof XMLType;
    }

    /**
     * Returns {@code template} (see {@link ContainerArguments}) as Types, with its type variables replaced by {@code bindings}
     * and any other one by its bound ({@code Object} without one), or an empty list when all of them are {@code Object}. The
     * part of a type that a Type cannot express is {@code Object} (see {@link #toExpressibleType(java.lang.reflect.Type)}):
     * unresolved, its values are kept as decoded, inside the containers declared around it.
     *
     * <p><b>WHY never an exception:</b> this runs once per class for every bean that has a property of the class, whether a
     * document holds the property or not. An unresolved enum or a recursive declaration must not make unrelated
     * properties unreadable.</p>
     */
    private static List<Type<?>> toContainerTypes(final java.lang.reflect.Type[] template, final Map<TypeVariable<?>, java.lang.reflect.Type> bindings) {
        final List<Type<?>> types = new ArrayList<>(template.length);
        boolean stated = false;

        for (final java.lang.reflect.Type argument : template) {
            final java.lang.reflect.Type substituted = substituteTypeVariables(argument, bindings, true);
            Type<?> type;

            try {
                type = substituted instanceof Class<?> cls ? typeOf(cls) : TypeFactory.getType(substituted);
            } catch (final RuntimeException e) {
                // Only the part no Type expresses is unresolved, and the shape declared around it still holds. The values of a
                // raw Enums<E extends Enum<E>> extends HashMap<String, List<E>> are a List<Object> (no Type is made of the
                // class Enum itself), so a single value stored in place of the list is still wrapped.
                type = recursiveDescriptor(substituted);
                if (type == null) {
                    final java.lang.reflect.Type expressible = toExpressibleType(substituted);
                    type = expressible == Object.class ? OBJECT_TYPE : TypeFactory.getType(expressible);
                }
            }

            stated |= type.javaType() != Object.class;
            types.add(type);
        }

        return stated ? List.copyOf(types) : List.of();
    }

    // A reflected recursive declaration has no finite expanded name. A descriptor with just its
    // current arguments is finite and preserves changing slots such as Shift<K,V> -> Shift<V,ByteBuffer>.
    private static Type<?> recursiveDescriptor(final java.lang.reflect.Type declaration) {
        if (declaration instanceof final ParameterizedType p && p.getRawType() instanceof final Class<?> raw
                && (Map.class.isAssignableFrom(raw) || Collection.class.isAssignableFrom(raw))) {
            try {
                final Type<?> descriptor = TypeFactory.getType(p.getTypeName());
                return descriptor.javaType() == raw ? descriptor : null;
            } catch (final IllegalArgumentException ignored) {
                // Other arities and unresolved leaves still need the shape fallback below.
            }
        }
        return null;
    }

    /**
     * Returns {@code type} with each innermost part that no Type expresses replaced by {@code Object}, so that the result is
     * a type {@link TypeFactory#getType(java.lang.reflect.Type)} accepts: {@code List<Object>} for {@code List<Enum>} (the
     * class {@code Enum} itself is no enum type). An expanding recursive container keeps its raw class so that finite
     * input still determines the number of levels.
     */
    private static java.lang.reflect.Type toExpressibleType(final java.lang.reflect.Type type) {
        if (isExpressibleType(type)) {
            return type;
        }

        java.lang.reflect.Type candidate = Object.class;

        if (type instanceof final ParameterizedType parameterized && parameterized.getRawType() instanceof final Class<?> raw) {
            final java.lang.reflect.Type[] arguments = parameterized.getActualTypeArguments();
            boolean changed = false;

            for (int i = 0; i < arguments.length; i++) {
                final java.lang.reflect.Type argument = toExpressibleType(arguments[i]);

                changed |= argument != arguments[i];
                arguments[i] = argument;
            }

            if (changed) {
                candidate = new ResolvedParameterizedType(raw, List.of(arguments), parameterized.getOwnerType());
            }
            // A descriptor for Growing<T> extends List<Growing<List<T>>> would expand forever.
            // Retain the class at the recursive edge so a scalar cannot silently escape as Object.
            if ((Collection.class.isAssignableFrom(raw) || Map.class.isAssignableFrom(raw)) && (candidate == Object.class || !isExpressibleType(candidate))
                    && isExpressibleType(raw)) {
                return raw;
            }
        } else if (type instanceof final GenericArrayType array) {
            final java.lang.reflect.Type component = toExpressibleType(array.getGenericComponentType());

            candidate = component instanceof final Class<?> componentClass ? componentClass.arrayType() : new ResolvedGenericArrayType(component);
        }

        return candidate == Object.class || isExpressibleType(candidate) ? candidate : Object.class;
    }

    /** Tells whether a Type is made of {@code type}, see {@link #toExpressibleType(java.lang.reflect.Type)}. */
    private static boolean isExpressibleType(final java.lang.reflect.Type type) {
        try {
            return TypeFactory.getType(type) != null;
        } catch (final RuntimeException e) {
            return false;
        }
    }

    /**
     * Returns the reflection type of {@code type}, with its type arguments: a Type reports only its class as
     * {@link Type#reflectType()} when it was made from a declaration such as {@code Nested<Long>}. A bean Type that keeps its
     * declaration also keeps its parameterized enclosing type ({@code Outer<Long>.Rows}), with unbound variables erased.
     */
    private static java.lang.reflect.Type toReflectType(final Type<?> type) {
        if (isTextCodec(type)) {
            return toReflectType(type.parameterTypes().getFirst());
        }

        final Class<?> cls = type.javaType();

        if (type.isObjectArray() && cls.isArray()) {
            final java.lang.reflect.Type component = toReflectType(type.elementType());

            return component instanceof Class ? cls : new ResolvedGenericArrayType(component);
        }

        // WHY the declared owner: a bean Type of an inner class keeps its declaration (Outer<Long>.Rows), but its parameter
        // types lack the enclosing arguments. The List<T> property of the Rows in an Iterable<Outer<Long>.Rows> or a
        // Flip<String, Outer<Long>.Rows> needs that Long.
        final java.lang.reflect.Type declared = type.reflectType();
        final java.lang.reflect.Type owner = declared instanceof final ParameterizedType parameterized && parameterized.getRawType() == cls
                && parameterized.getOwnerType() instanceof ParameterizedType ? substituteTypeVariables(parameterized.getOwnerType(), Map.of(), true) : null;
        final TypeVariable<?>[] variables = cls.getTypeParameters();
        final List<Type<?>> actual = type.isCollection() || type.isMap() ? declarationArguments(type, containerArgumentsPool.get(cls), variables)
                : type.parameterTypes();

        if (actual.isEmpty() || actual.size() != variables.length) {
            return owner == null || variables.length > 0 ? cls : new ResolvedParameterizedType(cls, List.of(), owner);
        }

        final List<java.lang.reflect.Type> arguments = new ArrayList<>(actual.size());
        boolean stated = owner != null;

        for (final Type<?> argument : actual) {
            stated |= isExplicitBinding(argument);
            arguments.add(toReflectType(argument));
        }

        return stated ? new ResolvedParameterizedType(cls, List.copyOf(arguments), owner == null ? cls.getDeclaringClass() : owner) : cls;
    }

    /**
     * Returns {@code type} with each type variable replaced by its type in {@code bindings}, at any depth: as the argument of a
     * parameterized type ({@code List<T>}, {@code Map<String, List<T>>}) or of its owner type ({@code Outer<T>.Rows}), as the
     * component of a generic array ({@code T[]},
     * {@code List<T>[]}) and as the bound of a wildcard. A wildcard is replaced by its upper bound, the type every value read
     * from the container has ({@code Long} for {@code ? extends T} with {@code T} bound to {@code Long}; {@code Object} for
     * {@code ?} and {@code ? super T}). A type variable without a binding stays as it is, or becomes its (first) bound when
     * {@code eraseUnbound}: {@code Number} for {@code T extends Number}, {@code Object} without one (nothing is converted to
     * it), the raw {@code Comparable} for the self-referential {@code T extends Comparable<T>}. Returns {@code type} itself
     * when nothing was replaced.
     */
    static java.lang.reflect.Type substituteTypeVariables(final java.lang.reflect.Type type, final Map<TypeVariable<?>, java.lang.reflect.Type> bindings,
            final boolean eraseUnbound) {
        if (type instanceof final TypeVariable<?> variable) {
            final java.lang.reflect.Type bound = bindings.get(variable);

            if (bound != null || !eraseUnbound) {
                return bound != null ? bound : type;
            }

            // Its bound, not Object: the List<T> elements of a raw GNum<T extends Number> extends ArrayList<List<T>> read the
            // text "7" as a number, just as those of NumGNum extends GNum<Number> do.
            final java.lang.reflect.Type[] bounds = variable.getBounds();
            final java.lang.reflect.Type first = bounds.length == 0 ? Object.class : bounds[0];

            if (first instanceof Class) {
                return first;
            }

            // A bound that mentions the variable itself (T extends Comparable<T>, E extends Enum<E>) is its raw class
            // (Comparable, Enum: no Type expresses an Enum<Object>). Any other one is erased in turn, the variable taken as
            // Object inside it, which ends the recursion: each variable is erased inside a bound at most once.
            if (first instanceof final ParameterizedType parameterizedBound && parameterizedBound.getRawType() instanceof final Class<?> rawBound
                    && mentionsVariable(first, variable)) {
                return rawBound;
            }

            final Map<TypeVariable<?>, java.lang.reflect.Type> inner = new HashMap<>(bindings);
            inner.put(variable, Object.class);

            return substituteTypeVariables(first, inner, true);
        } else if (type instanceof final ParameterizedType parameterized && parameterized.getRawType() instanceof final Class<?> raw) {
            final java.lang.reflect.Type[] arguments = parameterized.getActualTypeArguments();
            boolean changed = false;

            for (int i = 0; i < arguments.length; i++) {
                final java.lang.reflect.Type argument = substituteTypeVariables(arguments[i], bindings, eraseUnbound);

                changed |= argument != arguments[i];
                arguments[i] = argument;
            }

            // The owner type binds the variables an inner class takes from its enclosing classes. The elements of a
            // LongTable extends Outer<Long>.Table, where Table extends ArrayList<Rows>, are Outer<Long>.Rows.
            final java.lang.reflect.Type owner = parameterized.getOwnerType();
            final java.lang.reflect.Type resolvedOwner = owner instanceof ParameterizedType ? substituteTypeVariables(owner, bindings, eraseUnbound) : owner;

            changed |= resolvedOwner != owner;

            return changed ? new ResolvedParameterizedType(raw, List.of(arguments), resolvedOwner) : type;
        } else if (type instanceof final GenericArrayType array) {
            final java.lang.reflect.Type component = substituteTypeVariables(array.getGenericComponentType(), bindings, eraseUnbound);

            return component == array.getGenericComponentType() ? type
                    : component instanceof final Class<?> componentClass ? componentClass.arrayType() : new ResolvedGenericArrayType(component);
        } else if (type instanceof final WildcardType wildcard) {
            final java.lang.reflect.Type[] upperBounds = wildcard.getUpperBounds();

            return wildcard.getLowerBounds().length == 0 && upperBounds.length == 1 ? substituteTypeVariables(upperBounds[0], bindings, eraseUnbound)
                    : Object.class;
        }

        return type;
    }

    /** Checks for a type variable in type arguments, enclosing types, array components and wildcard bounds. */
    private static boolean mentionsVariable(final java.lang.reflect.Type type, final TypeVariable<?> variable) {
        if (type instanceof TypeVariable) {
            return type.equals(variable);
        } else if (type instanceof final ParameterizedType parameterized) {
            // In T extends Outer<T>.Rows the owner carries the recursive reference.
            if (parameterized.getOwnerType() instanceof final ParameterizedType owner && mentionsVariable(owner, variable)) {
                return true;
            }

            for (final java.lang.reflect.Type argument : parameterized.getActualTypeArguments()) {
                if (mentionsVariable(argument, variable)) {
                    return true;
                }
            }
        } else if (type instanceof final GenericArrayType array) {
            return mentionsVariable(array.getGenericComponentType(), variable);
        } else if (type instanceof final WildcardType wildcard) {
            for (final java.lang.reflect.Type bound : wildcard.getUpperBounds()) {
                if (mentionsVariable(bound, variable)) {
                    return true;
                }
            }

            for (final java.lang.reflect.Type bound : wildcard.getLowerBounds()) {
                if (mentionsVariable(bound, variable)) {
                    return true;
                }
            }
        }

        return false;
    }

    /**
     * Restores declared upper bounds lost when an open bean argument is represented by Object.
     * For example, the value of {@code Box<T extends Address>} still has Address members through
     * a {@code Box<?>} property. Concrete arguments, including those of an enclosing type, remain available to dependent
     * bounds: the {@code B} of {@code Box<A, B extends A>} is a {@code List<Long>} through a {@code Box<List<Long>, ?>}, and
     * the {@code B} of {@code Outer<T>.In<B extends T>} an {@code Address} through an {@code Outer<Address>.In<?>}.
     * A wildcard with a wider bound than the variable's own ({@code Cell<? extends Number>} of {@code Cell<T extends BigDecimal>})
     * counts as open.
     * A raw inner class retains the bounds declared by its enclosing classes, even if it has no type parameters of its own.
     * An unsupported bound retains its expressible parts. For example, an unknown enum in a list leaves the element
     * untyped until a concrete enum is supplied. Use {@link #boundedProperty(BeanInfo, PropInfo)} for raw superclasses.
     *
     * <p>Every reader that gets the properties of a bean from its Type must use this declaration (see
     * {@link #beanInfo(Type)}): the declared one types such a {@code B} property {@code Object}, so its values were kept as
     * decoded (the text {@code "12"} in a {@code List<Long>}, a map for an {@code Address}).</p>
     *
     * @param type the bean whose properties will be inspected
     * @return the reflection type to use for bean metadata: {@code type.reflectType()} itself unless an open position
     *         has a bound
     */
    public static java.lang.reflect.Type boundedBeanType(final Type<?> type) {
        // This runs for each bean a reader decodes: a class without a bounded type variable (nearly every bean) costs a
        // ClassValue lookup, and the others are resolved once per Type.
        return boundedVariablesPool.get(type.javaType()) ? boundedBeanTypePool.resolve(type, ContainerTypes::resolveBoundedBeanType) : type.reflectType();
    }

    /**
     * Gets the properties of a bean Type with its open bounded positions resolved, see {@link #boundedBeanType(Type)}.
     *
     * @param type the bean Type
     * @return its bean metadata
     */
    public static BeanInfo beanInfo(final Type<?> type) {
        return ParserUtil.getBeanInfo(boundedBeanType(type));
    }

    static boolean hasRawBoundedParent(final Class<?> cls) {
        final Class<?> superClass = cls.getSuperclass();
        return superClass != null && superClass != Object.class && !rawBoundedParents.get(cls).isEmpty();
    }

    /**
     * Recovers the property declaration inherited through a raw superclass, such as {@code Child extends Base}
     * where {@code Base<T extends List<Long>>} declares a {@code T} property. A concrete superclass argument,
     * a hidden field or a different accessor must keep the child's binding.
     *
     * @param owner the bean being mapped
     * @param property a property resolved on that bean, possibly {@code null}
     * @return the bounded inherited property, or the original property if no substitution applies
     */
    public static PropInfo boundedProperty(final BeanInfo owner, final PropInfo property) {
        if (property == null || property.declaringClass == owner.clazz || owner.isImmutable) {
            return property;
        }

        for (final Class<?> parent : rawBoundedParents.get(owner.clazz)) {
            if (property.declaringClass.isAssignableFrom(parent)) {
                final BeanInfo inherited = beanInfo(N.typeOf(parent));
                final PropInfo bound = inherited.getPropInfo(property.name);
                // Only reuse accessors on the same mutable member. Constructor indexes and builder slots belong to their owner.
                if (!inherited.isImmutable && bound != null && !bound.jsonXmlType.equals(property.jsonXmlType) && Objects.equals(bound.field, property.field)
                        && Objects.equals(bound.getMethod, property.getMethod) && Objects.equals(bound.setMethod, property.setMethod)) {
                    return bound;
                }
            }
        }
        return property;
    }

    private static java.lang.reflect.Type beanArgument(final TypeVariable<?> variable, final Map<TypeVariable<?>, java.lang.reflect.Type> bindings) {
        // An unresolved Enum<E> must not prevent reading unrelated fields. Keep an expressible
        // raw class when the setter still requires an instance of that class.
        final java.lang.reflect.Type resolved = substituteTypeVariables(substituteTypeVariables(variable, bindings, true), Map.of(), true);
        final java.lang.reflect.Type supported = toExpressibleType(resolved);
        return supported == Object.class && resolved instanceof final ParameterizedType p && isExpressibleType(p.getRawType()) ? p.getRawType() : supported;
    }

    /** Computes {@link #boundedBeanType(Type)} for a class that {@link #boundedVariablesPool} accepts. */
    private static java.lang.reflect.Type resolveBoundedBeanType(final Type<?> type) {
        final Class<?> raw = type.javaType();
        final TypeVariable<?>[] variables = raw.getTypeParameters();
        final java.lang.reflect.Type declared = type.reflectType();
        ParameterizedType source = declared instanceof final ParameterizedType p && p.getRawType() == raw
                && p.getActualTypeArguments().length == variables.length ? p : null;

        // WHY the Type's arguments only as a fallback: a collection, map or wrapper Type reports only its raw class as its
        // reflectType(), and toReflectType rebuilds the arguments from the Types, which do not tell a wildcard from Object.
        // The declaration keeps both. The TypeFactory makes no bean Type whose arguments do not come from its declaration;
        // this is for any other Type of a bean class (one registered by an application).
        if (source == null && variables.length > 0 && type.parameterTypes().size() == variables.length
                && toReflectType(type) instanceof final ParameterizedType rebuilt) {
            source = rebuilt;
        }

        // Also bind the enclosing arguments and resolve each open position with all of them in scope: the B of an
        // Outer<Address>.In<?>, declared as Outer<T>.In<B extends T>, is an Address rather than the bound of T.
        final Map<TypeVariable<?>, java.lang.reflect.Type> found = source == null ? null : resolveBindings(source, raw, Map.of());
        final Map<TypeVariable<?>, java.lang.reflect.Type> bindings = found == null ? Map.of() : found;
        final List<java.lang.reflect.Type> arguments = new ArrayList<>(variables.length);

        for (final TypeVariable<?> variable : variables) {
            // A binding can still name a variable of the class declaring the property (Box<T, ?> in a Holder<T>).
            arguments.add(beanArgument(variable, bindings));
        }

        java.lang.reflect.Type owner = source == null ? raw.getDeclaringClass() : source.getOwnerType();
        if (owner instanceof final Class<?> enclosing && !Modifier.isStatic(raw.getModifiers()) && boundedVariablesPool.get(enclosing)) {
            // Outer.In has no supplied owner arguments, but T extends List<Long> still constrains its T properties.
            // Resolve each raw enclosing class up to the nearest static boundary, including non-generic intermediates.
            owner = boundedBeanType(N.typeOf(enclosing));
        } else {
            owner = boundOwnerType(owner, bindings);
        }

        final ResolvedParameterizedType result = new ResolvedParameterizedType(raw, List.copyOf(arguments), owner);

        // the declaration itself when nothing changed, so the bean metadata stays the one other paths look up
        return result.equals(declared) ? declared : result;
    }

    /** Rebuilds a parameterized enclosing type from the bindings of its type variables (open ones resolved to their bounds). */
    private static java.lang.reflect.Type boundOwnerType(final java.lang.reflect.Type owner, final Map<TypeVariable<?>, java.lang.reflect.Type> bindings) {
        if (!(owner instanceof final ParameterizedType parameterized) || !(parameterized.getRawType() instanceof final Class<?> raw)) {
            return owner;
        }

        final TypeVariable<?>[] variables = raw.getTypeParameters();
        final List<java.lang.reflect.Type> arguments = new ArrayList<>(variables.length);

        for (final TypeVariable<?> variable : variables) {
            arguments.add(beanArgument(variable, bindings));
        }

        return new ResolvedParameterizedType(raw, List.copyOf(arguments), boundOwnerType(parameterized.getOwnerType(), bindings));
    }

    /**
     * A parameterized type built by {@link #substituteTypeVariables}: {@code raw<arguments>} of the owner type {@code owner},
     * equal to another one of the same class, arguments and owner type, and named as the JDK names its own
     * ({@code java.util.List<java.lang.Long>}, {@code Outer$Inner<java.lang.Long>}, {@code Outer<java.lang.Long>$Rows}).
     */
    private record ResolvedParameterizedType(Class<?> raw, List<java.lang.reflect.Type> arguments, java.lang.reflect.Type owner) implements ParameterizedType {

        /** A type whose owner type is the class declaring {@code raw}, without type arguments. */
        ResolvedParameterizedType(final Class<?> raw, final List<java.lang.reflect.Type> arguments) {
            this(raw, arguments, raw.getDeclaringClass());
        }

        @Override
        public java.lang.reflect.Type[] getActualTypeArguments() {
            return arguments.toArray(new java.lang.reflect.Type[0]);
        }

        @Override
        public java.lang.reflect.Type getRawType() {
            return raw;
        }

        /** The declaring class of {@code raw}, or its parameterized type ({@code Outer<Long>} of {@code Outer<Long>.Rows}). */
        @Override
        public java.lang.reflect.Type getOwnerType() {
            return owner;
        }

        // A reflected type must also compare equal to an equivalent type returned by the JDK. The record's
        // generated equals method would only accept another instance of this record.
        @Override
        public boolean equals(final Object obj) {
            return obj instanceof final ParameterizedType other && raw.equals(other.getRawType()) && Objects.equals(owner, other.getOwnerType())
                    && arguments.equals(Arrays.asList(other.getActualTypeArguments()));
        }

        @Override
        public int hashCode() {
            return raw.hashCode() ^ Objects.hashCode(owner) ^ arguments.hashCode();
        }

        @Override
        public String toString() {
            final StringBuilder sb = new StringBuilder(owner == null ? raw.getName() : owner.getTypeName() + "$" + raw.getSimpleName());

            // as the JDK: no brackets for an inner class without type parameters of its own (Outer<java.lang.Long>$Rows)
            for (int i = 0; i < arguments.size(); i++) {
                sb.append(i == 0 ? "<" : ", ").append(arguments.get(i).getTypeName());
            }

            return arguments.isEmpty() ? sb.toString() : sb.append('>').toString();
        }
    }

    /** A generic array type built by {@link #substituteTypeVariables}: {@code component[]}, such as {@code List<Long>[]}. */
    private record ResolvedGenericArrayType(java.lang.reflect.Type component) implements GenericArrayType {
        @Override
        public java.lang.reflect.Type getGenericComponentType() {
            return component;
        }

        @Override
        public boolean equals(final Object obj) {
            return obj instanceof final GenericArrayType other && component.equals(other.getGenericComponentType());
        }

        @Override
        public int hashCode() {
            return component.hashCode();
        }

        @Override
        public String toString() {
            return component.getTypeName() + "[]";
        }
    }

    /** A wildcard type built by {@link #iterableAsList(java.lang.reflect.Type)}. */
    private record ResolvedWildcardType(List<java.lang.reflect.Type> upperBounds, List<java.lang.reflect.Type> lowerBounds) implements WildcardType {
        @Override
        public java.lang.reflect.Type[] getUpperBounds() {
            return upperBounds.toArray(new java.lang.reflect.Type[0]);
        }

        @Override
        public java.lang.reflect.Type[] getLowerBounds() {
            return lowerBounds.toArray(new java.lang.reflect.Type[0]);
        }

        @Override
        public boolean equals(final Object obj) {
            return obj instanceof final WildcardType other && upperBounds.equals(Arrays.asList(other.getUpperBounds()))
                    && lowerBounds.equals(Arrays.asList(other.getLowerBounds()));
        }

        @Override
        public int hashCode() {
            return Arrays.hashCode(getLowerBounds()) ^ Arrays.hashCode(getUpperBounds());
        }

        @Override
        public String toString() {
            if (!lowerBounds.isEmpty()) {
                return "? super " + lowerBounds.getFirst().getTypeName();
            }
            if (upperBounds.isEmpty() || upperBounds.getFirst() == Object.class) {
                return "?";
            }
            return "? extends " + upperBounds.getFirst().getTypeName();
        }
    }

    /**
     * Resolves the arguments supplied to {@code target} across the superclass and interface chain,
     * including enclosing types such as {@code A<String>.B<Long>.C}. A raw supertype erases
     * inherited arguments and yields {@code null}.
     */
    private static java.lang.reflect.Type[] resolveTypeArguments(final java.lang.reflect.Type type, final Class<?> target) {
        final Map<TypeVariable<?>, java.lang.reflect.Type> resolved = resolveBindings(type, target, Map.of());
        if (resolved == null) {
            return null;
        }

        final TypeVariable<?>[] variables = target.getTypeParameters();
        final java.lang.reflect.Type[] result = new java.lang.reflect.Type[variables.length];
        for (int i = 0; i < variables.length; i++) {
            result[i] = resolved.get(variables[i]);
        }
        return result;
    }

    /** Walk the same superclass and interface chain for a container's arguments and for a bean's inherited properties. */
    private static Map<TypeVariable<?>, java.lang.reflect.Type> resolveBindings(final java.lang.reflect.Type type, final Class<?> target,
            final Map<TypeVariable<?>, java.lang.reflect.Type> bindings) {
        final Class<?> raw;
        final Map<TypeVariable<?>, java.lang.reflect.Type> own;

        if (type instanceof final Class<?> c) {
            if (c.getTypeParameters().length > 0) {
                return null; // a raw supertype
            }

            raw = c;
            own = Map.of();
        } else if (type instanceof final ParameterizedType parameterized && parameterized.getRawType() instanceof final Class<?> c) {
            raw = c;
            final TypeVariable<?>[] variables = c.getTypeParameters();
            final java.lang.reflect.Type[] actual = parameterized.getActualTypeArguments();
            own = HashMap.newHashMap(variables.length);

            for (int i = 0; i < variables.length && i < actual.length; i++) {
                // At any depth: a LongLists extends Nested<Long>, where Nested<T> extends ArrayList<List<T>>, binds List<Long>.
                own.put(variables[i], substituteTypeVariables(actual[i], bindings, false));
            }

            // An inner class also uses the type variables of its enclosing classes, which a parameterized type binds in its
            // owner types: Long in Outer<Long>.Rows, and both String and Long in A<String>.B<Long>.C.
            for (java.lang.reflect.Type owner = parameterized.getOwnerType(); owner instanceof final ParameterizedType enclosing
                    && enclosing.getRawType() instanceof final Class<?> enclosingClass; owner = enclosing.getOwnerType()) {
                final TypeVariable<?>[] enclosingVariables = enclosingClass.getTypeParameters();
                final java.lang.reflect.Type[] enclosingActual = enclosing.getActualTypeArguments();

                for (int i = 0; i < enclosingVariables.length && i < enclosingActual.length; i++) {
                    own.put(enclosingVariables[i], substituteTypeVariables(enclosingActual[i], bindings, false));
                }
            }

            // Reflection gives ? the upper bound Object even in Numeric<K extends Number, V extends K>.
            // Resolve open slots only after collecting all the arguments, including the enclosing ones.
            // Numeric<Long, ?> binds V to Long while Numeric<?, ?> binds both to Number.
            Map<TypeVariable<?>, java.lang.reflect.Type> supplied = null;
            for (final Map.Entry<TypeVariable<?>, java.lang.reflect.Type> entry : own.entrySet()) {
                if (isOpen(entry.getKey(), own)) {
                    if (supplied == null) {
                        supplied = new HashMap<>(own);
                        supplied.keySet().removeIf(variable -> own.get(variable) == Object.class || isOpen(variable, own));
                    }
                    entry.setValue(substituteTypeVariables(entry.getKey(), supplied, true));
                }
            }
        } else {
            return null;
        }

        if (raw == target) {
            return type instanceof ParameterizedType ? own : null;
        }

        final java.lang.reflect.Type superclass = raw.getGenericSuperclass();
        if (superclass != null) {
            final Map<TypeVariable<?>, java.lang.reflect.Type> result = resolveSupertypeBindings(superclass, target, own);
            if (result != null) {
                return result;
            }
        }

        for (final java.lang.reflect.Type superInterface : raw.getGenericInterfaces()) {
            final Map<TypeVariable<?>, java.lang.reflect.Type> result = resolveSupertypeBindings(superInterface, target, own);
            if (result != null) {
                return result;
            }
        }

        return null;
    }

    private static Map<TypeVariable<?>, java.lang.reflect.Type> resolveSupertypeBindings(final java.lang.reflect.Type supertype, final Class<?> target,
            final Map<TypeVariable<?>, java.lang.reflect.Type> own) {
        final Class<?> supertypeClass = rawClass(supertype);

        return supertypeClass != null && target.isAssignableFrom(supertypeClass) ? resolveBindings(supertype, target, own) : null;
    }

    /**
     * Creates a list declaration for one level of an iterable or collection. The element keeps
     * its own type arguments and codec, including any nested iterables the reader must handle separately.
     *
     * @param elementType type of one list element
     * @return the matching {@code List} type
     */
    public static Type<?> listOf(final Type<?> elementType) {
        return listTypePool.resolve(elementType, type -> {
            try {
                // Build from reflection type so isolated ClassLoaders and enclosing owner bindings are preserved.
                return listType(new ResolvedParameterizedType(List.class, List.of(toReflectType(type)), null),
                        hasNamedCodec(type) ? "java.util.List<" + type.name() + ">" : null);
            } catch (final RuntimeException e) {
                return N.typeOf("java.util.List<" + type.name() + ">");
            }
        });
    }

    /**
     * Replaces {@code Iterable<T>} with {@code List<T>} throughout a declaration, including nested types.
     *
     * @param type the declaration
     * @return a type with the same element bindings and codecs, or the original if no replacement applies
     */
    public static Type<?> iterableAsList(final Type<?> type) {
        if (!namesIterable(type)) {
            return type;
        }

        return iterableListTypePool.resolve(type, k -> {
            try {
                return listType(iterableAsList(toReflectType(k)), hasNamedCodec(k) ? listName(k) : null);
            } catch (final RuntimeException e) {
                // per-type data never fails a read: such a type keeps its own Type
                return k;
            }
        });
    }

    /**
     * Returns the Type of {@code declaration}, or of the {@code name} that adds the codecs of its arguments if it has any.
     *
     * <p>Only a type name can express a codec such as {@code Base64Encoded}. The Type of the declaration alone would read
     * the text of its {@code byte[]} as numbers. A name can also denote a class of another class loader, so the result must
     * match the declaration.</p>
     */
    private static Type<?> listType(final java.lang.reflect.Type declaration, final String name) {
        if (name != null) {
            try {
                final Type<?> named = N.typeOf(name);

                if (toReflectType(named).equals(declaration)) {
                    return named;
                }
            } catch (final RuntimeException e) {
                // a class that is not visible here, use the declaration
            }
        }

        return TypeFactory.getType(declaration);
    }

    /** Returns the name of {@code type} with each {@code Iterable} replaced by {@code List}, and every codec name kept. */
    private static String listName(final Type<?> type) {
        final List<Type<?>> arguments = type.parameterTypes();
        // For JSON<Iterable<T>> the codec owns the outer name. Rewrite only its Iterable<T> argument.
        final boolean iterable = type.javaType() == Iterable.class && !isTextCodec(type);

        if (!namesIterable(type)) {
            return type.name();
        } else if (type.isObjectArray()) {
            return listName(type.elementType()) + "[]";
        } else if (arguments.isEmpty()) {
            return iterable ? "java.util.List" : type.name();
        }

        final StringBuilder sb = new StringBuilder(iterable ? "java.util.List" : type.name().substring(0, type.name().indexOf('<')));

        for (int i = 0; i < arguments.size(); i++) {
            sb.append(i == 0 ? "<" : ", ").append(listName(arguments.get(i)));
        }

        return sb.append('>').toString();
    }

    /** Tells whether {@code type} is or holds, as a type argument, owner argument, or array component at any depth, an {@code Iterable<T>}. */
    private static boolean namesIterable(final Type<?> type) {
        if (type.javaType() == Iterable.class) {
            return true;
        } else if (type.isObjectArray()) {
            return namesIterable(type.elementType());
        }

        // (finite: each step is a type argument of the type before it)
        for (final Type<?> argument : type.parameterTypes()) {
            if (namesIterable(argument)) {
                return true;
            }
        }

        if (type.reflectType() instanceof final ParameterizedType parameterized && parameterized.getOwnerType() instanceof final ParameterizedType owner
                && namesIterableReflect(owner)) {
            return true;
        }

        return false;
    }

    private static boolean namesIterableReflect(final java.lang.reflect.Type type) {
        if (type == Iterable.class) {
            return true;
        } else if (type instanceof final Class<?> cls && cls.isArray()) {
            return namesIterableReflect(cls.getComponentType());
        } else if (type instanceof final ParameterizedType parameterized) {
            if ((parameterized.getRawType() == Iterable.class)
                    || (parameterized.getOwnerType() instanceof final ParameterizedType owner && namesIterableReflect(owner))) {
                return true;
            }
            for (final java.lang.reflect.Type argument : parameterized.getActualTypeArguments()) {
                if (namesIterableReflect(argument)) {
                    return true;
                }
            }
        } else if (type instanceof final GenericArrayType array) {
            return namesIterableReflect(array.getGenericComponentType());
        } else if (type instanceof final WildcardType wildcard) {
            for (final java.lang.reflect.Type bound : wildcard.getUpperBounds()) {
                if (namesIterableReflect(bound)) {
                    return true;
                }
            }
            for (final java.lang.reflect.Type bound : wildcard.getLowerBounds()) {
                if (namesIterableReflect(bound)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Replaces {@code Iterable} with {@code List} in a reflection type, including arrays, wildcards and type
     * arguments supplied by enclosing classes.
     *
     * @param reflectType the declaration, possibly {@code null}
     * @return the resulting reflection type or {@code null} for a null input
     */
    public static java.lang.reflect.Type iterableAsList(final java.lang.reflect.Type reflectType) {
        if (reflectType == Iterable.class) {
            return List.class;
        } else if (reflectType instanceof final Class<?> cls && cls.isArray()) {
            // A raw array, including an erased Iterable<Object>[], is a Class rather than a GenericArrayType.
            final Class<?> component = cls.getComponentType();
            final Class<?> normalized = (Class<?>) iterableAsList(component);

            return normalized == component ? cls : normalized.arrayType();
        } else if (reflectType instanceof final ParameterizedType parameterized && parameterized.getRawType() instanceof final Class<?> raw) {
            // An inner collection can get its only binding from the owner, as in Outer<Iterable<Long>>.Rows.
            final java.lang.reflect.Type owner = parameterized.getOwnerType();
            final java.lang.reflect.Type normalizedOwner = owner instanceof ParameterizedType ? iterableAsList(owner) : owner;
            final java.lang.reflect.Type[] arguments = parameterized.getActualTypeArguments();
            boolean changed = raw == Iterable.class || normalizedOwner != owner;

            for (int i = 0; i < arguments.length; i++) {
                final java.lang.reflect.Type normalized = iterableAsList(arguments[i]);
                changed |= normalized != arguments[i];
                arguments[i] = normalized;
            }

            return changed ? new ResolvedParameterizedType(raw == Iterable.class ? List.class : raw, List.of(arguments), normalizedOwner) : reflectType;
        } else if (reflectType instanceof final GenericArrayType arrayType) {
            final java.lang.reflect.Type component = iterableAsList(arrayType.getGenericComponentType());

            return component == arrayType.getGenericComponentType() ? reflectType : new ResolvedGenericArrayType(component);
        } else if (reflectType instanceof final WildcardType wildcard) {
            final java.lang.reflect.Type[] upper = wildcard.getUpperBounds();
            final java.lang.reflect.Type[] lower = wildcard.getLowerBounds();
            boolean changed = false;

            for (int i = 0; i < upper.length; i++) {
                final java.lang.reflect.Type normalized = iterableAsList(upper[i]);
                changed |= normalized != upper[i];
                upper[i] = normalized;
            }
            for (int i = 0; i < lower.length; i++) {
                final java.lang.reflect.Type normalized = iterableAsList(lower[i]);
                changed |= normalized != lower[i];
                lower[i] = normalized;
            }

            return changed ? new ResolvedWildcardType(List.of(upper), List.of(lower)) : reflectType;
        }

        return reflectType;
    }
}
