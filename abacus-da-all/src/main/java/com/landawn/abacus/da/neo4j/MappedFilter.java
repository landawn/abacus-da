/*
 * Copyright (C) 2016 HaiYang Li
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

package com.landawn.abacus.da.neo4j;

import java.lang.reflect.Array;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;

import org.neo4j.ogm.annotation.EndNode;
import org.neo4j.ogm.annotation.Relationship.Direction;
import org.neo4j.ogm.annotation.StartNode;
import org.neo4j.ogm.cypher.ComparisonOperator;
import org.neo4j.ogm.cypher.Filter;
import org.neo4j.ogm.cypher.PropertyValueTransformer;
import org.neo4j.ogm.cypher.function.ContainsAnyComparison;
import org.neo4j.ogm.cypher.function.FilterFunction;
import org.neo4j.ogm.cypher.function.PropertyComparison;
import org.neo4j.ogm.metadata.ClassInfo;
import org.neo4j.ogm.metadata.DescriptorMappings;
import org.neo4j.ogm.metadata.FieldInfo;
import org.neo4j.ogm.metadata.MetaData;
import org.neo4j.ogm.metadata.ObjectAnnotations;
import org.neo4j.ogm.support.CollectionUtils;
import org.neo4j.ogm.typeconversion.AttributeConverter;

import com.landawn.abacus.util.N;

/**
 * OGM resolves every property against the root, including nested fields. Resolve on
 * the actual owner of the last step and retain this binding while OGM rearranges paths.
 */
final class MappedFilter extends Filter {

    private final PropertyBinding binding;
    private ClassInfo owner;
    private boolean start;
    private FieldInfo lastField;
    private String endpointLabel;
    private boolean narrowedEndpoint;
    private String leafLabel;
    private boolean relationshipLeaf;

    MappedFilter(final String property, final FilterFunction<?> function) {
        this(property, new PropertyBinding(function));
    }

    private MappedFilter(final String property, final PropertyBinding binding) {
        super(property, binding);
        this.binding = binding;
    }

    boolean atStart() {
        return start;
    }

    String endpointLabel() {
        return endpointLabel;
    }

    /**
     * Whether the first step of a longer path names a type narrower than the declared type of its field, and only the
     * label of that step keeps other types of the field out of the result.
     */
    boolean narrowsEndpoint() {
        return narrowedEndpoint;
    }

    /**
     * Whether requiring the label of the type named by this direct filter keeps other mapped types of the endpoint field out
     * of the result.
     */
    boolean excludesOtherEndpointTypes(final MetaData metadata) {
        return !typesWithoutLabel(metadata.classInfo(getNestedPropertyType().getName()), lastField, metadata).isEmpty();
    }

    boolean hasRelationship() {
        return lastField != null;
    }

    void resolve(final ClassInfo target, final MetaData metadata) {
        if (isNested() && isDeepNested()) {
            throw new IllegalArgumentException("Specify either a nested property or a nested path for a Neo4j filter");
        }

        final Class<?> ownerType = getOwnerEntityType();
        owner = ownerType == null ? target : metadata.classInfo(ownerType.getName());
        if (owner == null) {
            throw new IllegalArgumentException("Unmapped Neo4j filter owner: " + ownerType.getName());
        }

        ClassInfo leaf = owner;
        if (isNested()) {
            lastField = relationshipField(owner, getNestedPropertyName());
            start = direction(lastField) == Direction.OUTGOING;
            leaf = nestedTarget(metadata, getNestedPropertyName(), getNestedPropertyType());
            endpointLabel = entityLabel(leaf, metadata);
            setNestedRelationshipEntity(leaf.isRelationshipEntity());
            if (!target.isRelationshipEntity()) {
                setNestedPropertyName(lastField.getName());
            }
        } else if (isDeepNested()) {
            final List<NestedPathSegment> path = getNestedPath();
            for (int i = 0; i < path.size(); i++) {
                NestedPathSegment step = path.get(i);
                final FieldInfo previous = lastField;
                lastField = relationshipField(leaf, step.getPropertyName());
                if (i > 0 && leaf.isRelationshipEntity()) {
                    validateEndpoint(previous, lastField);
                }
                final ClassInfo source = leaf;
                leaf = nestedTarget(metadata, step.getPropertyName(), step.getPropertyType());
                // OGM writes a missing label of an inner step as (:`null`), which matches nothing. It drops the first step
                // of a path on a relationship entity instead, see Neo4jFilters.checkNarrowedEndpoints.
                if (i < path.size() - 1 && (i > 0 || !target.isRelationshipEntity()) && entityLabel(leaf, metadata) == null) {
                    throw new UnsupportedOperationException("Use explicit Cypher to filter through an unlabelled type: " + leaf.name());
                }
                if (i == 1 && target.isRelationshipEntity()) {
                    narrowedEndpoint = isNarrower(source, previous, lastField, leaf, metadata);
                }
                if (i == 0) {
                    start = direction(lastField) == Direction.OUTGOING;
                    endpointLabel = entityLabel(leaf, metadata);
                }

                // Lookup ignores case, while OGM groups paths using exact field names.
                if (!lastField.getName().equals(step.getPropertyName())) {
                    final NestedPathSegment canonical = new NestedPathSegment(lastField.getName(), step.getPropertyType());
                    canonical.setRelationshipType(step.getRelationshipType());
                    canonical.setRelationshipDirection(step.getRelationshipDirection());
                    canonical.setNestedEntityTypeLabel(step.getNestedEntityTypeLabel());
                    step = canonical;
                    path.set(i, step);
                }
                step.setNestedRelationshipEntity(leaf.isRelationshipEntity());
            }
        }

        if (hasRelationship()) {
            relationshipLeaf = leaf.isRelationshipEntity();
            leafLabel = entityLabel(leaf, metadata);
            // OGM groups nested filters by this label and fails on null with a bare NullPointerException.
            if (leafLabel == null) {
                throw new UnsupportedOperationException("Use explicit Cypher to filter on an unlabelled type: " + leaf.name());
            }
            // A deep path repeats the relationship alias in a second MATCH. Both
            // occurrences must require the same type for any result to be possible.
            if (relationshipLeaf && isDeepNested() && !leafLabel.equals(lastField.relationship())) {
                throw new IllegalArgumentException("Relationship field '" + lastField.getName() + "' does not match the type '" + leafLabel + "'");
            }
        }

        binding.resolve(leaf, getPropertyName(), getPropertyConverter());
    }

    boolean samePath(final MappedFilter other) {
        if (!hasRelationship() || !other.hasRelationship()) {
            return hasRelationship() == other.hasRelationship();
        }

        if (owner != other.owner || isNested() != other.isNested()) {
            return false;
        }
        if (isNested()) {
            return getNestedPropertyType() == other.getNestedPropertyType() && getNestedPropertyName().equals(other.getNestedPropertyName());
        }

        final List<NestedPathSegment> left = getNestedPath();
        final List<NestedPathSegment> right = other.getNestedPath();
        if (left.size() != right.size()) {
            return false;
        }
        for (int i = 0; i < left.size(); i++) {
            final NestedPathSegment a = left.get(i);
            final NestedPathSegment b = right.get(i);
            if (a.getPropertyType() != b.getPropertyType() || !a.getPropertyName().equals(b.getPropertyName())) {
                return false;
            }
        }
        return true;
    }

    /**
     * Retains OGM's case-insensitive comparisons when a custom session modifies the request copy.
     * OGM inspects its private function directly, which here is a property binding. Replace only
     * the comparison inside that binding so the mapped name and converter still apply.
     */
    @Override
    public Filter ignoreCase() {
        if (!(binding.function instanceof final PropertyComparison comparison)) {
            return super.ignoreCase();
        }

        final ComparisonOperator operator = comparison.getOperator();
        if (operator != ComparisonOperator.EQUALS && operator != ComparisonOperator.CONTAINING && operator != ComparisonOperator.STARTING_WITH
                && operator != ComparisonOperator.ENDING_WITH) {
            throw new IllegalStateException("ignoreCase is not supported for the comparison operator " + operator);
        }

        binding.function = new PropertyComparison.CaseInsensitiveEqualsComparison(operator, binding.getValue());
        return this;
    }

    // Some query builders collect parameters before rendering. Set the parameter
    // prefix at both points because SessionDelegate may have overwritten the name.
    @Override
    public String toCypher(final String nodeIdentifier, final boolean addWhereClause) {
        setNameFromProperty(this, binding.parameterPrefix);
        return super.toCypher(nodeIdentifier, addWhereClause);
    }

    @Override
    public Map<String, Object> parameters() {
        setNameFromProperty(this, binding.parameterPrefix);
        setPropertyConverter(binding.converter);
        return super.parameters();
    }

    void registerClause(final Map<ClauseKey, MappedFilter> clauses, final boolean relationship) {
        // Relationship queries build separate sets of clauses for the two endpoints.
        final boolean endpoint = relationship && start;
        final boolean direct = isNested();
        final String field = lastField.getName();
        final String label = relationshipLeaf && direct ? lastField.relationship() : leafLabel;
        final ClauseKey key = new ClauseKey(endpoint, direct, label, relationshipLeaf ? null : field);
        final MappedFilter existing = clauses.putIfAbsent(key, this);
        if (existing != null && !existing.samePath(this)) {
            throw new UnsupportedOperationException("Use explicit Cypher for distinct paths sharing the final label '" + label + "'");
        }

        if (!direct) {
            // OGM stores nodes and relationships in the same deep-clause list.
            // A later relationship searches it by type alone. A later node searches
            // by label and field. Register both lookups, keeping the first match.
            clauses.putIfAbsent(new ClauseKey(endpoint, false, label, relationshipLeaf ? field : null), this);
        }
    }

    record ClauseKey(boolean start, boolean direct, String label, String field) {
    }

    private static FieldInfo relationshipField(final ClassInfo owner, final String name) {
        FieldInfo field = null;
        for (final FieldInfo candidate : owner.relationshipFields()) {
            if (candidate.getName().equalsIgnoreCase(name)) {
                // OGM looks up the name again, ignoring case. Even exact spelling cannot
                // disambiguate two fields that could point to different relationships.
                if (field != null) {
                    throw new UnsupportedOperationException("Use explicit Cypher for ambiguous relationship field '" + name + "' on " + owner.name());
                }
                field = candidate;
            }
        }

        if (field == null) {
            throw new IllegalArgumentException("Unknown relationship field '" + name + "' on " + owner.name());
        }

        return field;
    }

    private static ClassInfo nestedTarget(final MetaData metadata, final String name, final Class<?> type) {
        if (type == null) {
            throw new IllegalArgumentException("Missing Neo4j target type for relationship field: " + name);
        }

        final ClassInfo mapped = metadata.classInfo(type.getName());
        if (mapped == null) {
            throw new IllegalArgumentException("Unmapped Neo4j filter target " + type.getName() + " for relationship field: " + name);
        }

        return mapped;
    }

    /**
     * Whether {@code field} can hold a mapped entity that lacks the label of {@code step} but can have the relationship
     * {@code next}, in its direction, to a node with the label of {@code target}. A step that names a subclass is harmless
     * if every concrete type of the field has the label, such as a subclass sharing the label of its superclass, or if only
     * the subclass is mapped with that relationship.
     */
    private static boolean isNarrower(final ClassInfo step, final FieldInfo field, final FieldInfo next, final ClassInfo target, final MetaData metadata) {
        final List<Class<?>> others = typesWithoutLabel(step, field, metadata);
        if (others.isEmpty()) {
            return false;
        }

        final String targetLabel = entityLabel(target, metadata);
        final List<Class<?>> targets = new ArrayList<>();
        for (final ClassInfo entity : metadata.persistentEntities()) {
            // A field can name a relationship entity instead of the node behind it, and so can the step.
            if (entity.isRelationshipEntity() || target.isRelationshipEntity() || entity.staticLabels().contains(targetLabel)) {
                targets.add(entity.getUnderlyingClass());
            }
        }

        return canJoin(others, targets, next, metadata);
    }

    /** The concrete mapped types that {@code field} can hold and that lack the label of {@code step}, if the step names a narrower type. */
    private static List<Class<?>> typesWithoutLabel(final ClassInfo step, final FieldInfo field, final MetaData metadata) {
        final Class<?> declared = declaredType(field, metadata);
        final Class<?> narrowed = step.getUnderlyingClass();
        // OGM reports Object for a type it cannot determine.
        if (declared == null || declared == Object.class || narrowed.isAssignableFrom(declared)) {
            return List.of();
        }

        final String label = entityLabel(step, metadata);
        final List<Class<?>> others = new ArrayList<>();
        for (final ClassInfo entity : metadata.persistentEntities()) {
            final Class<?> type = entity.getUnderlyingClass();
            // Subclasses of the step belong to it even if it is an abstract class without a label.
            if (!entity.isInterface() && !entity.isAbstract() && declared.isAssignableFrom(type) && !narrowed.isAssignableFrom(type)
                    && !entity.staticLabels().contains(label)) {
                others.add(type);
            }
        }
        return others;
    }

    /** Whether the mapping lets one of {@code sources} have the relationship of {@code step}, in its direction, to one of {@code targets}. */
    private static boolean canJoin(final List<Class<?>> sources, final List<Class<?>> targets, final FieldInfo step, final MetaData metadata) {
        final String relationship = step.relationship();
        final Direction direction = direction(step);
        for (final ClassInfo owner : metadata.persistentEntities()) {
            if (owner.isRelationshipEntity()) {
                // The type of the relationship is that of the class, whose annotated fields are the ends.
                final FieldInfo start = owner.getStartNodeReader();
                final FieldInfo end = owner.getEndNodeReader();
                if (start != null && end != null && relationship.equals(entityLabel(owner, metadata))
                        && canJoin(sources, targets, direction, declaredType(start, metadata), Direction.OUTGOING, declaredType(end, metadata))) {
                    return true;
                }
                continue;
            }

            for (final FieldInfo field : owner.relationshipFields()) {
                if (relationship.equals(field.relationship())
                        && canJoin(sources, targets, direction, owner.getUnderlyingClass(), direction(field), declaredType(field, metadata))) {
                    return true;
                }
            }
        }

        return false;
    }

    /** Whether a relationship mapped from {@code near} to {@code far} allows the step, seen from either end. */
    private static boolean canJoin(final List<Class<?>> sources, final List<Class<?>> targets, final Direction step, final Class<?> near,
            final Direction mapped, final Class<?> far) {
        final boolean either = step == Direction.UNDIRECTED || mapped == Direction.UNDIRECTED;
        // The other end can declare the relationship too, such as the staff of a company.
        return (either || step == mapped) && hasSubtype(far, targets) && hasSubtype(near, sources)
                || (either || step != mapped) && hasSubtype(near, targets) && hasSubtype(far, sources);
    }

    private static boolean hasSubtype(final Class<?> declared, final List<Class<?>> types) {
        if (declared == null) {
            return true;
        }
        for (final Class<?> type : types) {
            if (declared.isAssignableFrom(type)) {
                return true;
            }
        }
        return false;
    }

    private static Class<?> declaredType(final FieldInfo field, final MetaData metadata) {
        // Compare the classes OGM has mapped. It finds them by name, so the class in the filter may have another class loader.
        final ClassInfo mapped = metadata.classInfo(field.getTypeDescriptor());
        return mapped == null ? DescriptorMappings.getType(field.getTypeDescriptor()) : mapped.getUnderlyingClass();
    }

    private static String entityLabel(final ClassInfo info, final MetaData metadata) {
        return info.isRelationshipEntity() ? metadata.entityType(info.name()) : info.neo4jName();
    }

    // SessionDelegate gives @EndNode precedence over @StartNode, then uses the
    // @Relationship direction, defaulting to UNDIRECTED for an unannotated field.
    private static Direction direction(final FieldInfo field) {
        final ObjectAnnotations annotations = field.getAnnotations();
        if (annotations == null) {
            return Direction.UNDIRECTED;
        }
        if (annotations.get(EndNode.class) != null) {
            return Direction.INCOMING;
        }
        if (annotations.get(StartNode.class) != null) {
            return Direction.OUTGOING;
        }
        return field.relationshipDirectionOrDefault(Direction.UNDIRECTED);
    }

    private static void validateEndpoint(final FieldInfo edge, final FieldInfo endpoint) {
        // For a path through a relationship entity, OGM emits just the first
        // step's arrow. The following field cannot redirect it back to the source.
        final Direction direction = direction(edge);
        if (direction == Direction.UNDIRECTED || !endpoint.hasAnnotation(direction == Direction.OUTGOING ? EndNode.class : StartNode.class)) {
            throw new UnsupportedOperationException("Use explicit Cypher to reach '" + endpoint.getName() + "' through '" + edge.getName() + "'");
        }
    }

    /**
     * OGM's default converter splits every array or iterable and unwraps one-element
     * results. A byte[] or converted collection is a single property, whereas IN
     * always takes a sequence of whole property values, even for a single candidate.
     * Keep OGM's own expression, parameter naming and operator-specific transforms.
     */
    private static final class PropertyBinding implements FilterFunction<Object> {
        private FilterFunction<?> function;
        private String graphName;
        private String parameterPrefix;
        private AttributeConverter<Object, ?> converter;
        private Class<?> collectionType;

        PropertyBinding(final FilterFunction<?> function) {
            this.function = function;
        }

        @SuppressWarnings("unchecked")
        void resolve(final ClassInfo leaf, final String property, final AttributeConverter<?, ?> explicit) {
            final FieldInfo field = resolveField(leaf, property);

            // Keep properties that exist only in the graph.
            graphName = field == null ? property : field.property();
            parameterPrefix = parameterPrefix(graphName);

            // The cast stands on its own line: Eclipse's clean-up takes a cast around the conditional for unnecessary, removes it,
            // and the code no longer compiles.
            final AttributeConverter<?, ?> selected = field != null && explicit == null ? field.getPropertyConverter() : explicit;
            converter = (AttributeConverter<Object, ?>) selected;

            if (field != null && !field.isScalar() && converter != null) {
                collectionType = field.getField().getType();
            }
        }

        private static String parameterPrefix(final String name) {
            if (name == null) {
                return null;
            }

            // Some OGM comparisons decode escapes in Cypher but leave the parameter map's
            // keys untouched. Others use literal text. Never let a filter change its target
            // or lose a parameter depending on the comparison operator or OGM version.
            for (int i = name.indexOf('\\'); i >= 0 && i + 1 < name.length(); i = name.indexOf('\\', i + 1)) {
                if ("bfnrtu`\\".indexOf(name.charAt(i + 1)) >= 0) {
                    throw new UnsupportedOperationException("Use explicit Cypher for an ambiguous escape in property name '" + name + "'");
                }
            }

            // OGM passes the prefix to String.format. Escape percent signs only there.
            return name.replace("%", "%%");
        }

        private static FieldInfo resolveField(final ClassInfo leaf, final String property) {
            if (property == null) {
                return null;
            }

            // OGM's propertyFieldByName ignores case and returns the first hash-map entry.
            // Prefer an exact Java field or stored property before using that fallback.
            FieldInfo fallback = null;
            boolean ambiguous = false;
            for (final FieldInfo field : leaf.propertyFields()) {
                if (field.getName().equals(property)) {
                    return field;
                }
                if (field.getName().equalsIgnoreCase(property)) {
                    ambiguous = fallback != null;
                    fallback = field;
                }
            }

            final FieldInfo stored = leaf.propertyField(property);
            if (stored == null && ambiguous) {
                throw new IllegalArgumentException("Use the exact case of property '" + property + "' on " + leaf.name());
            }
            return stored != null ? stored : fallback;
        }

        @Override
        public Object getValue() {
            return function.getValue();
        }

        @Override
        public String expression(final String nodeIdentifier, final String property, final UnaryOperator<String> createUniqueParameterName) {
            if (graphName != null && graphName.indexOf('`') >= 0 && (function.getClass() == PropertyComparison.class
                    || function instanceof PropertyComparison.CaseInsensitiveEqualsComparison || function.getClass() == ContainsAnyComparison.class)) {
                // OGM interpolates some names verbatim and treats adjacent backticks in others
                // as already escaped. Double literal backticks in Cypher only. Parameter keys stay raw.
                return function.expression(nodeIdentifier, graphName.replace("`", "``"), name -> createUniqueParameterName.apply(name).replace("`", "``"));
            }
            return function.expression(nodeIdentifier, graphName, createUniqueParameterName);
        }

        @Override
        public Map<String, Object> parameters(final UnaryOperator<String> createUniqueParameterName, final PropertyValueTransformer transformer) {
            if (converter == null) {
                return function.parameters(createUniqueParameterName, transformer);
            }

            if (function instanceof final PropertyComparison comparison) {
                final PropertyValueTransformer convert = comparison.getOperator() == ComparisonOperator.IN ? this::candidates : converter::toGraphProperty;
                return function.parameters(createUniqueParameterName, convert);
            }

            if (function instanceof ContainsAnyComparison) {
                if (collectionType == null) {
                    return function.parameters(createUniqueParameterName, this::candidates);
                }

                return function.parameters(createUniqueParameterName, this::collectionCandidates);
            }

            if (collectionType != null) {
                // A custom function chooses its own operands. Keep a complete property intact
                // and let OGM handle any other arguments the function asks it to transform.
                return function.parameters(createUniqueParameterName,
                        value -> collectionType.isInstance(value) ? converter.toGraphProperty(value) : transformer.transformPropertyValue(value));
            }

            return function.parameters(createUniqueParameterName, transformer);
        }

        private Object collectionCandidates(final Object values) {
            if (values == null) {
                return null;
            }
            // A collection converter expects the declared container, even if
            // ContainsAnyComparison received an array or a single-use iterable.
            final Object input = collectionType.isInstance(values) ? values : N.convert(CollectionUtils.materializeIterableIf(values), collectionType);
            final Object converted = converter.toGraphProperty(input);
            // ANY ... IN requires a collection. Some converters store a Java
            // collection as a single value, e.g. byte[] as a Base64 string.
            if (!(converted instanceof Iterable<?>) && (converted == null || !converted.getClass().isArray())) {
                throw new IllegalArgumentException("ContainsAny requires a collection-valued graph property: " + graphName);
            }
            return converted;
        }

        private List<Object> candidates(final Object values) {
            // Preserve null for IN / ANY ... IN: turning null into [] would invert negated
            // predicates under Cypher's three-valued logic (NOT (x IN null) vs NOT (x IN [])).
            if (values == null) {
                return null;
            }

            final List<Object> candidates;
            if (values instanceof final Collection<?> collection) {
                candidates = new ArrayList<>(collection.size());
            } else if (values.getClass().isArray()) {
                candidates = new ArrayList<>(Array.getLength(values));
            } else {
                candidates = new ArrayList<>();
            }

            for (final Object value : CollectionUtils.iterableOf(values)) {
                candidates.add(converter.toGraphProperty(value));
            }
            return candidates;
        }
    }
}
