/*
 * Copyright (C) 2026 HaiYang Li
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

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.ConcurrentModificationException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Queue;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.DelayQueue;
import java.util.concurrent.PriorityBlockingQueue;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.function.Supplier;

import com.landawn.abacus.annotation.Internal;
import com.landawn.abacus.parser.ParserUtil.BeanInfo;
import com.landawn.abacus.parser.ParserUtil.PropInfo;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.Beans;
import com.landawn.abacus.util.ImmutableCollection;
import com.landawn.abacus.util.N;

/** Populates nested bean properties shared by row and document mappers. */
@Internal
public final class DottedPaths {
    // The bean mapper does not cache unknown leading names, and its cached chains do not contain
    // inherited bindings. Reuse a bounded number of complete lookups per raw bean class. Colliding
    // names replace each other, so caller-supplied columns cannot grow an unbounded name pool.
    private static final ClassValue<AtomicReferenceArray<CachedPath>> paths = new ClassValue<>() {
        @Override
        protected AtomicReferenceArray<CachedPath> computeValue(final Class<?> type) {
            return new AtomicReferenceArray<>(64);
        }
    };

    // The bean mapper registers each column together with its upper and lower case spellings.
    // Store cases where that registration hides a later exact match (e.g. UPC and upc)
    // or misses a spelling whose length changes when folded (straße and STRASSE).
    // Names survive metadata eviction without retaining the old, possibly parameterized descriptors.
    private static final ClassValue<Map<String, String>> columnOverrides = new ClassValue<>() {
        @Override
        protected Map<String, String> computeValue(final Class<?> type) {
            // A raw recursive bound such as E extends Enum<E> has no enum codec. Use the same
            // safe property declarations as the reader even when we only need column names.
            final BeanInfo info = ContainerTypes.beanInfo(N.typeOf(type));
            Map<String, String> overrides = null;
            for (final PropInfo property : info.propInfoList) {
                if (property.columnName.isPresent()) {
                    final String column = property.columnName.get();
                    final PropInfo match = info.getPropInfo(column);
                    if (match != null && !match.name.equals(column) && !match.columnName.orElse("").equals(column)) {
                        if (overrides == null) {
                            overrides = new HashMap<>();
                        }
                        overrides.putIfAbsent(column, property.name);
                    }
                    for (final String alias : List.of(column.toUpperCase(Locale.ROOT), column.toLowerCase(Locale.ROOT))) {
                        if (!column.equalsIgnoreCase(alias) && info.getPropInfo(alias) == null) {
                            if (overrides == null) {
                                overrides = new HashMap<>();
                            }
                            overrides.putIfAbsent(alias, property.name);
                        }
                    }
                }
            }
            return overrides == null ? Map.of() : Map.copyOf(overrides);
        }
    };

    private record CachedPath(BeanInfo owner, String name, List<PropInfo> chain) {
    }

    private DottedPaths() {
    }

    /**
     * Tests whether the regular bean mapper would hide a column name or miss a case variant.
     *
     * @param type the bean class
     * @return whether assignment needs the name matching of {@link #property(BeanInfo, String)}
     */
    public static boolean hasColumnOverrides(final Class<?> type) {
        return !columnOverrides.get(type).isEmpty();
    }

    /**
     * Resolves a stored name to an exact Java property first, then an exact declared column name,
     * then a regular bean alias. Writers that use Java names can round-trip swapped column aliases.
     *
     * @param owner metadata of the bean, including any type arguments
     * @param name the stored name
     * @return the property, or {@code null} when no property matches
     */
    public static PropInfo property(final BeanInfo owner, final String name) {
        final PropInfo match = owner.getPropInfo(name);
        // Do not short-circuit when match has no @Column: an unannotated property (e.g. `upc`) can shadow
        // another property's exact @Column (e.g. `@Column("UPC")`) via BeanInfo's case-folded alias registration.
        if (match == null || match.name.equals(name) || match.columnName.isPresent() && match.columnName.get().equals(name)) {
            return match;
        }

        final String exact = columnOverrides.get(owner.clazz).get(name);
        return exact == null ? match : owner.getPropInfo(exact);
    }

    /** Includes expanded column aliases accepted by stored JSON, such as STRASSE for straße. */
    static PropInfo storedProperty(final BeanInfo owner, final String name) {
        final PropInfo property = property(owner, name);
        if (property != null) {
            return property;
        }
        final String alias = columnOverrides.get(owner.clazz).get(name);
        return alias == null ? null : owner.getPropInfo(alias);
    }

    /**
     * Resolves a dotted column through beans and the first element of a collection. The ordinary path
     * cache uses a collection's declared parameter, which can be unrelated to its inherited element.
     * For example, {@code Rows extends ArrayList<Row>} is reported as {@code Rows<Object>}.
     * Each segment uses the same name precedence as {@link #property(BeanInfo, String)}.
     *
     * @param entityInfo metadata of the root bean
     * @param name dotted column name, after checking direct property aliases
     * @return the resolved property chain, or an empty list for an unknown path
     */
    public static List<PropInfo> resolve(final BeanInfo entityInfo, final String name) {
        // Bindings supplied by another class loader must not live as long as the raw container class.
        // Skip long names as the bean mapper does, and check metadata identity after a bean-info refresh.
        if (entityInfo.javaType != entityInfo.clazz || name.length() > 256) {
            return resolvePath(entityInfo, name);
        }

        final AtomicReferenceArray<CachedPath> cache = paths.get(entityInfo.clazz);
        final int hash = name.hashCode();
        final int slot = (hash ^ hash >>> 16) & (cache.length() - 1);
        final CachedPath cached = cache.get(slot);
        if (cached != null && cached.owner == entityInfo && name.equals(cached.name)) {
            return cached.chain;
        }

        final List<PropInfo> chain = resolvePath(entityInfo, name);
        cache.set(slot, new CachedPath(entityInfo, name, chain));
        return chain;
    }

    private static List<PropInfo> resolvePath(final BeanInfo entityInfo, final String name) {
        final List<PropInfo> ordinary = entityInfo.getPropInfoChain(name);
        if (!ordinary.isEmpty() && !hasColumnOverrides(entityInfo.clazz) && !ContainerTypes.hasRawBoundedParent(entityInfo.clazz)
                && !needsResolvedPath(ordinary)) {
            return ordinary;
        }

        // Only the uncommon path needs to be walked again. In particular, an apparent match through
        // Rows<T> can be wrong when the class extends ArrayList<Row> and T is an unrelated bean.
        BeanInfo owner = entityInfo;
        List<PropInfo> path = null;
        int start = 0;
        for (int end = name.indexOf('.'); end >= 0; end = name.indexOf('.', start)) {
            if (end == start) {
                return List.of();
            }
            final PropInfo property = ContainerTypes.boundedProperty(owner, property(owner, name.substring(start, end)));
            if (property == null) {
                return List.of();
            }
            final Type<?> child = property.type.isCollection() ? ContainerTypes.element(property.type) : property.type;
            if (!Beans.isBeanClass(child.javaType())) {
                return List.of();
            }
            owner = ContainerTypes.beanInfo(child);
            if (path == null) {
                path = new ArrayList<>(4);
            }
            path.add(property);
            start = end + 1;
        }

        final PropInfo leaf = path == null || start == name.length() ? null : ContainerTypes.boundedProperty(owner, property(owner, name.substring(start)));
        if (leaf == null) {
            return List.of();
        }
        path.add(leaf);
        return List.copyOf(path);
    }

    private static boolean needsResolvedPath(final List<PropInfo> chain) {
        // A second lookup by the ordinary path setter could redirect the write to the case-folded
        // column. Use the resolved descriptors for annotated paths, shadowed @Column overrides,
        // inherited element types, and intermediate beans with open bounded type variables.
        for (int i = chain.size() - 1; i >= 0; i--) {
            final PropInfo property = chain.get(i);
            if (property.columnName.isPresent()) {
                return true;
            }
            if (i < chain.size() - 1) {
                final boolean collection = property.type.isCollection();
                if (collection && ContainerTypes.hasAdjustedArguments(property.type)) {
                    return true;
                }
                final Type<?> child = collection ? ContainerTypes.element(property.type) : property.type;
                final Class<?> childClass = child.javaType();
                if (hasColumnOverrides(childClass) || ContainerTypes.hasRawBoundedParent(childClass)
                        || ContainerTypes.boundedBeanType(child) != child.reflectType()) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Checks for a writable destination before decoding a column. An immutable root requires a
     * constructor or builder slot for the first property. A mutable root may expose a stored,
     * writable child through a getter alone.
     *
     * @param entityInfo metadata of the root bean
     * @param chain ordered property descriptors, empty for an unresolved path
     * @return whether the path resolves to a property that can receive the column value
     */
    public static boolean isWritable(final BeanInfo entityInfo, final List<PropInfo> chain) {
        return !chain.isEmpty() && !chain.getLast().isSkippedOnWrite() && !(entityInfo.isImmutable && chain.getFirst().isSkippedOnWrite());
    }

    /**
     * Assigns a directly named property in a row that can also contain dotted names. A builder has no
     * readable bean getters, so a later dotted assignment must start from its last supplied value.
     * A replacement supersedes earlier dotted updates, including when the replacement is null.
     * If the builder constructs a bean from a different input type, a later traversal through that
     * property cannot recover the constructed value and fails explicitly.
     * Mutable intermediate values belong to this row and can be updated by later columns.
     *
     * @param entityInfo metadata of the root bean
     * @param entity the bean, constructor arguments or builder being populated
     * @param property writable first-level property
     * @param value decoded value, possibly awaiting the property's assignment conversion
     * @param builderIntermediates previous result for this row, initially {@code null} or an empty map for a builder
     * @return the per-row map, possibly {@code null} until a builder receives a bean or collection.
     *         If it is still {@code null} at the builder's first dotted assignment, supply a mutable empty map to {@link #set}
     *         or {@link #setLazy} and reuse it for subsequent assignments
     * @throws RuntimeException if the property cannot be converted or assigned
     */
    public static Map<PropInfo, Object> setDirect(final BeanInfo entityInfo, final Object entity, final PropInfo property, final Object value,
            final Map<PropInfo, Object> builderIntermediates) {
        if (!entityInfo.isImmutable || entity instanceof Object[]
                || !(property.type.isBean() || property.type.isCollection() || property.clazz == Object.class)) {
            property.setPropValue(entity, value);
            return builderIntermediates;
        }

        final Object assigned = builderValue(property, value);
        property.setPropValue(entity, assigned);
        if (assigned == null) {
            if (builderIntermediates != null) {
                builderIntermediates.remove(property);
            }
            return builderIntermediates;
        }

        // MongoDB can assign with a raw descriptor and resolve the path through a parameterized owner.
        // PropInfo equality matches the underlying property across both descriptors. A raw T can look like Object.
        final Map<PropInfo, Object> values = builderIntermediates == null ? new HashMap<>(4) : builderIntermediates;
        values.put(property, assigned);
        return values;
    }

    private static Object builderValue(final PropInfo property, final Object value) {
        if (value == null || property.clazz.isInstance(value)) {
            return value;
        }

        // A builder can intentionally accept a different representation, e.g. address(String city).
        // An erased T setter, however, accepts Object only at runtime. Honor its resolved property type.
        if (property.setMethod != null) {
            final Class<?> parameter = property.setMethod.getParameterTypes()[0];
            if (parameter.isPrimitive() || parameter.isInstance(value)) {
                final boolean erased = parameter.isAssignableFrom(property.clazz) && !(property.setMethod.getGenericParameterTypes()[0] instanceof Class<?>);
                if (!erased) {
                    return value;
                }
            }
        }

        // Some drivers leave JSON text for PropInfo's assignment conversion. Convert once so both
        // the setter and later dotted writes receive the same bean.
        return N.convert(value, property.type);
    }

    /**
     * Writes a converted value to a writable leaf, creating intermediate beans as necessary. If a getter returns
     * a defensive copy, that copy must include all other properties so that writing it back preserves earlier columns.
     * A read-only intermediate must expose the stored instance. If it returns null there is no destination
     * for the value and the path is skipped. Each write through a collection selects its current first
     * element. A writable list or set can replace an unmodifiable empty default or leading null. A priority queue selects
     * its head. Changing a member can reorder sets and priority queues. Supply a concurrent map's key set
     * directly so that the original mapped value can be restored after a key changes. If a change
     * collides with another set member, the mapper rolls back the assignment and reindexes the
     * affected members before reporting {@link IllegalArgumentException}.
     * Use a list if several columns must update the same member of a multi-element collection.
     *
     * @param entity the bean, constructor arguments or builder being populated
     * @param chain the non-empty path of property descriptors, in order
     * @param value the converted leaf value
     * @param builderIntermediates per-row storage for a builder's first-level beans and collections, or {@code null} for other targets
     * @return {@code false} when the adapter must update an existing non-list collection with its regular path setter,
     *         {@code true} after writing the path or skipping a read-only null intermediate
     * @throws RuntimeException if constructing, reading or assigning an intermediate or writing the leaf fails
     */
    public static boolean set(final Object entity, final List<PropInfo> chain, final Object value, final Map<PropInfo, Object> builderIntermediates) {
        return write(entity, chain, value, null, builderIntermediates);
    }

    /**
     * Writes a value using the same rules as {@link #set(Object, List, Object, Map)}. Conversion can be expensive or
     * fail on an unreadable stored value, so it is deferred until the destination is known.
     *
     * @param entity the bean, constructor arguments or builder being populated
     * @param chain the non-empty path of property descriptors, in order
     * @param value supplies the converted value once, only if this method writes the path
     * @param builderIntermediates per-row storage for a builder's first-level beans and collections, or {@code null} for other targets
     * @return {@code false} if the caller must update an existing non-list collection, {@code true} if written or skipped
     * @throws RuntimeException if conversion or a property access fails
     */
    public static boolean setLazy(final Object entity, final List<PropInfo> chain, final Supplier<?> value, final Map<PropInfo, Object> builderIntermediates) {
        return write(entity, chain, null, value, builderIntermediates);
    }

    // An eager caller already has the converted value. Keep that path free of a per-column capturing lambda.
    @SuppressWarnings("unchecked")
    private static boolean write(final Object entity, final List<PropInfo> chain, final Object value, final Supplier<?> supplier,
            final Map<PropInfo, Object> builderIntermediates) {
        final int last = chain.size() - 1;
        Object owner = entity;
        WriteBack pending = null;
        StoredMember outermost = null;
        StoredMember innermost = null;
        List<Runnable> undo = null;

        for (int i = 0; i < last; i++) {
            final PropInfo property = chain.get(i);
            final boolean builder = i == 0 && builderIntermediates != null;
            final boolean collection = property.type.isCollection();
            final boolean writable = !property.isSkippedOnWrite();
            Object child;

            if (builder) {
                // Retain the whole collection. A direct column can supply additional members or a sorted
                // collection whose comparator must be preserved when the first member changes.
                child = builderIntermediates.get(property);
                if (child != null && !property.clazz.isInstance(child)) {
                    throw new IllegalArgumentException("Cannot update a nested property of " + property.name + " because the builder received "
                            + child.getClass().getName() + " and does not expose the converted " + property.clazz.getName());
                }
            } else {
                child = property.getPropValue(owner);
                if (child == null && !writable) {
                    return true;
                }
            }

            // Rebuild a writable immutable collection when inserting or reindexing a member. Its
            // mutable buffer is published as the requested immutable type only after assignment.
            final boolean rebuild = writable && collection && child instanceof final ImmutableCollection<?> existing
                    && (existing.isEmpty() || existing instanceof Set<?> || existing.iterator().next() == null);
            final boolean detached = builder || child == null || rebuild || writable && needsWriteBack(owner, property, child);
            if (!collection) {
                if (child == null) {
                    child = N.newInstance(property.clazz);
                }
                if (detached) {
                    // A copying or validating setter must receive the complete child.
                    pending = new Assignment(owner, property, child, pending);
                }
            } else {
                final Collection<Object> values = child == null ? RowContainers.newSizedCollection(property.clazz, 1)
                        : rebuild ? mutableCopy((Collection<Object>) child) : (Collection<Object>) child;

                final boolean priority = values instanceof PriorityQueue<?> || values instanceof PriorityBlockingQueue<?> || values instanceof DelayQueue<?>;
                Iterator<Object> selected = null;
                if (priority) {
                    // A heap iterator has no guaranteed order. Even an unexpired DelayQueue has a head.
                    child = ((Queue<?>) values).peek();
                } else if (values.isEmpty()) {
                    child = null;
                } else if (values instanceof final List<?> list) {
                    child = list.getFirst();
                } else {
                    selected = values.iterator();
                    child = selected.next();
                    if (child != null && values instanceof Set<?> && (values.size() > 1 || values instanceof ConcurrentHashMap.KeySetView<?, ?>
                            || values.getClass() == StoredMember.MAP_BACKED_SET)) {
                        // A later collision can require undoing writes inside several already reindexed
                        // children. Ordinary bean, list and single-member set paths need no history.
                        if (undo == null) {
                            undo = new ArrayList<>(4);
                        }
                    } else if (child != null && i + 1 == last && !detached && pending == null && !needsResolvedPath(chain)
                            && !ContainerTypes.hasRawBoundedParent(entity.getClass())) {
                        // A leading null may require replacing an unmodifiable set on its owner.
                        // Only delegate a direct update when an actual member is already present.
                        // The regular setter sees the T extends Set<Node> of a raw superclass as a Set<Object>
                        // and ignores the column, so such an owner is always updated here.
                        return false;
                    }
                }

                if (child == null) {
                    child = N.newInstance(ContainerTypes.element(property.type).javaType());
                    // Carry the owner in the same deferred operation. A missing list needs only one
                    // allocation to add its populated child and publish the list to a copying setter.
                    pending = new FirstElement(values, child, owner, writable ? property : null, detached, pending);
                } else {
                    if (detached) {
                        pending = new Assignment(owner, property, values, pending);
                    }
                    if (priority || values instanceof Set<?>) {
                        final StoredMember member = new StoredMember(values, child, selected, innermost, pending);
                        if (innermost == null) {
                            outermost = member;
                        } else {
                            innermost.inner = member;
                        }
                        innermost = member;
                        pending = member;
                    }
                }
            }

            owner = child;
        }

        final Object converted = supplier == null ? value : supplier.get();
        try {
            // Walk both directions iteratively. Deep paths can outgrow the stack even when
            // the actual leaf assignment and all hash functions are constant-time.
            for (StoredMember stored = outermost; stored != null; stored = stored.inner) {
                stored.detach(false);
            }
            assign(owner, chain.get(last), converted, undo);
            while (pending != null) {
                final WriteBack current = pending;
                pending = current.apply(builderIntermediates, undo);
                if (current == outermost) {
                    // After the outermost membership is restored, no more collisions are possible.
                    undo = null;
                }
            }
        } catch (final RuntimeException | Error failure) {
            if (failure instanceof MemberCollision) {
                rollback(undo, failure);
                undo = null;
            }
            // Restore every outstanding membership even if one collection rejects reinsertion.
            // A setter that mutates and then throws must remain the primary failure.
            StoredMember stored = innermost;
            while (stored != null) {
                try {
                    stored.restore(undo);
                } catch (final RuntimeException | Error rejected) {
                    if (rejected != failure) {
                        failure.addSuppressed(rejected);
                    }
                    if (rejected instanceof MemberCollision && undo != null) {
                        // The setter itself may have thrown after changing the key. Retry once
                        // with the original values and the inner memberships detached again.
                        rollback(undo, failure);
                        undo = null;
                        stored = innermost;
                        continue;
                    }
                }
                stored = stored.outer;
            }
            throw failure;
        }
        return true;
    }

    private static boolean needsWriteBack(final Object owner, final PropInfo property, final Object child) {
        final Object current = property.getPropValue(owner);
        if (current == child) {
            return false;
        }
        // A fresh read-only list view can expose the very same mutable element. Writing
        // the view back would replace the bean's writable backing list. A copied element,
        // an empty list or a missing first element still needs publication.
        return !(child instanceof final List<?> list && current instanceof final List<?> other && !list.isEmpty() && !other.isEmpty() && list.getFirst() != null
                && list.getFirst() == other.getFirst());
    }

    // Building a fresh unordered set can send the next dotted column to a different child,
    // even before any value changes. A sorted set also needs its original comparator.
    private static Collection<Object> mutableCopy(final Collection<Object> existing) {
        if (existing instanceof final SortedSet<Object> sorted) {
            return new TreeSet<>(sorted);
        }
        return existing instanceof Set<?> ? new LinkedHashSet<>(existing) : new ArrayList<>(existing);
    }

    // A changed leaf can change the hash or priority of every enclosing set or queue member.
    // Defer removal until the destination and value are known, then detach outermost first
    // and restore innermost first. Keep the actual collection so a dotted alias cannot redirect a write.
    private static final class StoredMember implements WriteBack {
        private static final Class<?> KEY_ITERATOR = ConcurrentHashMap.newKeySet().iterator().getClass();
        private static final Class<?> KEY_SPLITERATOR = ConcurrentHashMap.newKeySet().spliterator().getClass();
        private static final Class<?> MAP_BACKED_SET = Collections.newSetFromMap(new HashMap<>()).getClass();

        private final Collection<Object> members;
        private final Iterator<Object> selected;
        private final Object element;
        private final StoredMember outer;
        private StoredMember inner;
        private final WriteBack parent;
        private int detached;
        private Object mappedValue;

        StoredMember(final Collection<Object> members, final Object element, final Iterator<Object> selected, final StoredMember outer,
                final WriteBack parent) {
            this.members = members;
            this.selected = selected;
            this.element = element;
            this.outer = outer;
            this.parent = parent;
        }

        void detach(final boolean reindex) {
            if (members instanceof final ConcurrentHashMap.KeySetView<?, ?> keys) {
                if (keys.getMappedValue() == null) {
                    throw new UnsupportedOperationException("Cannot reinsert a key into a read-only key set");
                }
                // A codec can replace the key between selection and removal. Match by identity in
                // the same bucket operation that captures the value, even if the replacement is equal.
                mappedValue = keys.getMap().remove(new SelectedKey(element));
                detached = mappedValue == null ? 0 : 1;
            } else if (members instanceof Set<?>) {
                detachSetMember(reindex);
            } else {
                // Updating in place would break heap order. Remove every occurrence of this exact
                // object, leaving equal siblings alone. A delayed head may be ineligible for poll().
                for (final Iterator<Object> it = members.iterator(); it.hasNext();) {
                    if (it.next() == element) {
                        it.remove();
                        detached++;
                    }
                }
            }
            if (detached == 0) {
                throw new ConcurrentModificationException("The nested member changed during assignment");
            }
        }

        private void detachSetMember(final boolean reindex) {
            final Class<?> cls = members.getClass();
            if (!reindex && (cls == HashSet.class || cls == LinkedHashSet.class || cls == TreeSet.class)) {
                // The selection iterator fails fast on a structural change during lazy conversion.
                selected.remove();
                detached = 1;
            } else if (members instanceof CopyOnWriteArraySet<?>) {
                detached = members.removeIf(current -> current == element) ? 1 : 0;
            } else {
                // Checked and synchronized views can hide an add-enabled key set. Reinsertion
                // through the view would silently replace the mapped value with its default.
                // A newSetFromMap owns its backing map and always stores Boolean.TRUE.
                if (cls != MAP_BACKED_SET && (selected.getClass() == KEY_ITERATOR || members.spliterator().getClass() == KEY_SPLITERATOR)) {
                    throw new UnsupportedOperationException("Pass the concurrent map's key set directly to preserve the mapped value");
                }

                synchronized (members) {
                    // An add-disabled view can still allow removal. Probe while this exact
                    // member is present so an unsupported update cannot lose the entry.
                    for (final Object current : members) {
                        if (current == element) {
                            detached = !members.add(element) && members.remove(element) ? 1 : 0;
                            break;
                        }
                    }
                }
            }
        }

        /** A lookup-only key for the map's atomic remove operation. */
        private record SelectedKey(Object key) {
            @Override
            public int hashCode() {
                return key.hashCode();
            }

            @Override
            public boolean equals(final Object other) {
                return this == other || key == other;
            }
        }

        @SuppressWarnings("unchecked")
        private void restore(final List<Runnable> undo) {
            if (detached == 0) {
                return;
            }
            if (members instanceof Set<?>) {
                // A collision leaves this member detached until its original hash has been restored.
                if (mappedValue != null) {
                    if (((ConcurrentHashMap.KeySetView<Object, Object>) members).getMap().putIfAbsent(element, mappedValue) != null) {
                        throw new MemberCollision("The updated set member conflicts with an existing map key");
                    }
                } else {
                    addMember(members, element);
                }
                detached = 0;
            }
            while (detached > 0) {
                detached--;
                addMember(members, element);
            }
            if (undo != null && outer != null) {
                // Undo in reverse publication order. Remove this exact member from its new
                // bucket or heap position before any earlier write changes its hash or priority.
                undo.add(() -> detach(true));
            }
        }

        @Override
        public WriteBack apply(final Map<PropInfo, Object> builderIntermediates, final List<Runnable> undo) {
            restore(undo);
            return parent;
        }
    }

    private static final class MemberCollision extends IllegalArgumentException {
        private static final long serialVersionUID = 1L;

        MemberCollision(final String message) {
            super(message);
        }
    }

    private static void addMember(final Collection<Object> values, final Object child) {
        if (values instanceof final LinkedHashSet<Object> ordered) {
            // addFirst has no return value and would move the existing equal member to the front.
            if (!ordered.isEmpty() && ordered.contains(child)) {
                throw new MemberCollision("The updated set member conflicts with an existing member");
            }
            try {
                ordered.addFirst(child);
                return;
            } catch (final UnsupportedOperationException ignored) {
                // A subclass may support ordinary insertion but reject explicit positioning.
            }
        }
        if (!values.add(child)) {
            throw new MemberCollision("The updated set member conflicts with an existing member");
        }
    }

    private static void rollback(final List<Runnable> undo, final Throwable failure) {
        if (undo != null) {
            for (int i = undo.size() - 1; i >= 0; i--) {
                try {
                    undo.get(i).run();
                } catch (final RuntimeException | Error rejected) {
                    if (rejected != failure) {
                        failure.addSuppressed(rejected);
                    }
                }
            }
        }
    }

    private interface WriteBack {
        WriteBack apply(Map<PropInfo, Object> builderIntermediates, List<Runnable> undo);
    }

    private static void assign(final Object owner, final PropInfo property, final Object value, final List<Runnable> undo) {
        if (undo != null) {
            final Object previous = property.getPropValue(owner);
            undo.add(() -> property.setPropValue(owner, previous));
        }
        property.setPropValue(owner, value);
    }

    // Only the outer assignment targets the builder. Cache its finished value after the setter
    // succeeds, including the replacement of a leading null in an unmodifiable collection.
    private static void publish(final Object owner, final PropInfo property, final Object child, final WriteBack parent,
            final Map<PropInfo, Object> builderIntermediates, final List<Runnable> undo) {
        final Object assigned = property.type.isCollection() ? RowContainers.finish(child, property.clazz) : child;
        assign(owner, property, assigned, undo);
        if (parent == null && builderIntermediates != null) {
            builderIntermediates.put(property, assigned);
        }
    }

    private record Assignment(Object owner, PropInfo property, Object child, WriteBack parent) implements WriteBack {
        @Override
        public WriteBack apply(final Map<PropInfo, Object> builderIntermediates, final List<Runnable> undo) {
            // Fill the first element before copying or wrapping its collection.
            publish(owner, property, child, parent, builderIntermediates, undo);
            return parent;
        }
    }

    private record FirstElement(Collection<Object> values, Object child, Object owner, PropInfo property, boolean attach, WriteBack parent)
            implements WriteBack {
        @Override
        public WriteBack apply(final Map<PropInfo, Object> builderIntermediates, final List<Runnable> undo) {
            try {
                putFirst(values, undo);
            } catch (final UnsupportedOperationException failure) {
                // An empty default or a leading null can come from an unmodifiable list or set.
                // Replace it only when the property accepts the copy and is writable.
                if (property == null || !(values instanceof List<?> || values instanceof Set<?>)) {
                    throw failure;
                }
                final Collection<Object> copy = mutableCopy(values);
                if (!property.clazz.isInstance(copy)) {
                    throw failure;
                }
                putFirst(copy, null);
                publish(owner, property, copy, parent, builderIntermediates, undo);
                return parent;
            }
            if (attach && property != null) {
                publish(owner, property, values, parent, builderIntermediates, undo);
            }
            return parent;
        }

        private void putFirst(final Collection<Object> target, final List<Runnable> undo) {
            if (target.isEmpty()) {
                addMember(target, child);
                if (undo != null) {
                    undo.add(() -> target.remove(child));
                }
            } else if (target instanceof final List<Object> list) {
                list.set(0, child);
                if (undo != null) {
                    undo.add(() -> list.set(0, null));
                }
            } else {
                // Keep the null in place if adding the replacement is rejected.
                addMember(target, child);
                target.remove(null);
                if (undo != null) {
                    undo.add(() -> {
                        target.remove(child);
                        addMember(target, null);
                    });
                }
            }
        }
    }
}
