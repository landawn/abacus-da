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

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.UnaryOperator;

import org.neo4j.ogm.cypher.BooleanOperator;
import org.neo4j.ogm.cypher.Filter;
import org.neo4j.ogm.cypher.Filters;
import org.neo4j.ogm.cypher.PropertyValueTransformer;
import org.neo4j.ogm.cypher.function.DistanceComparison;
import org.neo4j.ogm.cypher.function.FilterFunction;
import org.neo4j.ogm.cypher.function.NativeDistanceComparison;
import org.neo4j.ogm.exception.core.MissingOperatorException;
import org.neo4j.ogm.metadata.ClassInfo;
import org.neo4j.ogm.metadata.MetaData;

import com.landawn.abacus.da.neo4j.MappedFilter.ClauseKey;
import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.logging.LoggerFactory;

/**
 * Copies and prepares the filters used by {@link Neo4jExecutor#count(Class, Iterable)}
 * and the filtered {@code loadAll} overloads. Each request gets independent filter
 * indexes, relationship metadata and path segments.
 */
final class Neo4jFilters {

    private static final Logger logger = LoggerFactory.getLogger(Neo4jFilters.class);

    // OGM resolves and reindexes filters in place. Both operations can corrupt later
    // queries that reuse the same filters. Filter has no copy API or comparison-function
    // getter. Check its layout before reading that field so a library upgrade cannot
    // silently lose state that new versions need when rendering a predicate.
    private static final Set<String> FILTER_FIELDS = Set.of("index", "propertyName", "booleanOperator", "negated", "ownerEntityType", "nestedEntityTypeLabel",
            "nestedPropertyName", "nestedPropertyType", "relationshipType", "relationshipDirection", "propertyConverter", "nestedRelationshipEntity",
            "function", "nestedPath");

    private static final Set<String> SEGMENT_FIELDS = Set.of("propertyName", "propertyType", "relationshipType", "relationshipDirection",
            "nestedEntityTypeLabel", "nestedRelationshipEntity");

    /** {@code Filter.function}, or {@code null} when filters cannot be copied faithfully (filters are then passed on as they are). */
    private static final Field FUNCTION_FIELD = functionField();

    private Neo4jFilters() {
    }

    /**
     * Indexes filter copies by position for a count. An unsupported filter forces a fallback
     * to the original filters, preserving the identity of a collection or {@link Filters}.
     */
    static Iterable<Filter> indexedCopiesOf(final Iterable<Filter> filters, final Class<?> targetClass, final MetaData metadata) {
        final Iterable<Filter> replayable;

        if (filters instanceof Collection<?> || filters instanceof Filters) {
            replayable = filters;
        } else {
            // Copying may stop at an unsupported filter. Preserve a single-use iterable before that
            // inspection so the fallback cannot silently drop the prefix or reuse an exhausted iterator.
            final List<Filter> snapshot = new ArrayList<>();
            filters.forEach(snapshot::add);
            replayable = snapshot;
        }

        final Filters copies = copiesOrNull(replayable, targetClass, metadata);

        return copies == null ? replayable : copies;
    }

    /**
     * Copies a non-empty set of filters for a load, retaining the originals on an unsupported filter.
     */
    static Filters copiesOf(final Filters filters, final Class<?> targetClass, final MetaData metadata) {
        final Filters copies = copiesOrNull(filters, targetClass, metadata);

        return copies == null ? filters : copies;
    }

    /**
     * Returns a copy of {@code filter}, or {@code filter} itself when it cannot be copied faithfully (Neo4j-OGM then
     * resolves and re-indexes it in place, as it always has).
     */
    static Filter copyOf(final Filter filter, final Class<?> targetClass, final MetaData metadata) {
        if (FUNCTION_FIELD == null || filter == null || filter.getClass() != Filter.class) {
            return filter;
        }

        final ClassInfo target = targetInfo(metadata, targetClass);
        final Filter copy = copyOf(filter, false, target != null, new DistanceNames());
        if (copy instanceof final MappedFilter mapped) {
            mapped.resolve(target, metadata);
            if (target.isRelationshipEntity()) {
                if (mapped.isNested() && !mapped.atStart()) {
                    bindEndpoint(mapped);
                }
                checkNarrowedEndpoints(List.of(mapped));
            }
        }

        return copy == null ? filter : copy;
    }

    static ClassInfo targetInfo(final MetaData metadata, final Class<?> targetClass) {
        try {
            return metadata == null ? null : metadata.classInfo(targetClass.getName());
        } catch (final RuntimeException e) {
            // A custom session can still handle ordinary filter copies when the factory's
            // metadata cannot classify a target. Let the session report any mapping failure.
            return null;
        }
    }

    private static Filters copiesOrNull(final Iterable<Filter> filters, final Class<?> targetClass, final MetaData metadata) {
        if (FUNCTION_FIELD == null || (filters instanceof final Collection<?> c && c.isEmpty()) || (filters instanceof final Filters f && f.isEmpty())) {
            return null;
        }

        final Filters copies = new Filters();
        final ClassInfo target = targetInfo(metadata, targetClass);
        final DistanceNames distances = new DistanceNames();

        for (final Filter filter : filters) {
            final Filter copy = copyOf(filter, !copies.isEmpty(), target != null, distances);
            // All or nothing: adding an uncopyable original to the new Filters object would re-index it.
            if (copy == null) {
                return null;
            }

            copies.add(copy);
        }

        if (copies.isEmpty()) {
            return null;
        }

        if (target == null) {
            return copies;
        }

        // A later subclass can change how even the first filter is handled. Only resolve
        // properties after establishing that the complete group can be copied.
        int nestedCount = 0;
        for (final Filter copy : copies) {
            final MappedFilter mapped = (MappedFilter) copy;
            mapped.resolve(target, metadata);
            if (mapped.hasRelationship()) {
                nestedCount++;
            }
        }

        if (nestedCount == 0) {
            return copies;
        }

        if (target.isRelationshipEntity()) {
            return normalizeRelationshipFilters(copies, metadata);
        }

        normalizeNodeFilters(copies, nestedCount);
        return copies;
    }

    private static void normalizeNodeFilters(final Filters copies, final int nestedCount) {
        final Map<ClauseKey, MappedFilter> clauses = nestedCount > 1 ? new HashMap<>() : null;
        MappedFilter first = null;
        boolean multiplePaths = false;
        boolean disjunction = false;

        for (final Filter copy : copies) {
            final MappedFilter current = (MappedFilter) copy;
            if (current.hasRelationship() && clauses != null) {
                // A one-step path and its direct form belong in the same WHERE. Direct
                // form also keeps a one-step predicate separate from a longer path with
                // the same last field, which OGM otherwise groups under one alias.
                if (current.isDeepNested() && current.getNestedPath().size() == 1) {
                    makeDirect(current);
                }
                current.registerClause(clauses, false);
            }

            // OGM conjoins separate WHERE clauses. Even an OR between neighbours on
            // one path would change A AND B OR C into A AND (B OR C) across paths.
            if (first == null) {
                first = current;
            } else if (!multiplePaths) {
                multiplePaths = !current.samePath(first);
            }
            disjunction |= current.getBooleanOperator() == BooleanOperator.OR;
            if (multiplePaths && disjunction) {
                throw new UnsupportedOperationException("Use explicit Cypher for OR across different Neo4j node paths");
            }
        }
    }

    private static void makeDirect(final Filter filter) {
        final Filter.NestedPathSegment step = filter.getNestedPath().getFirst();
        filter.setNestedPropertyName(step.getPropertyName());
        filter.setNestedPropertyType(step.getPropertyType());
        filter.setRelationshipType(step.getRelationshipType());
        filter.setRelationshipDirection(step.getRelationshipDirection());
        filter.setNestedEntityTypeLabel(step.getNestedEntityTypeLabel());
        filter.setNestedRelationshipEntity(step.isNestedRelationshipEntity());
        filter.getNestedPath().clear();
    }

    /**
     * OGM groups the two endpoints separately, but decides the direction of the entire MATCH
     * from the first nested filter. Keep the start node bound to n when both ends are present.
     */
    private static Filters normalizeRelationshipFilters(final Filters copies, final MetaData metadata) {
        boolean hasStartPath = false;
        boolean hasEndPath = false;
        int deepCount = 0;

        for (final Filter copy : copies) {
            if (copy.getBooleanOperator() == BooleanOperator.OR) {
                checkEndpointLabels(copies, true, true);
                return orderEndpointAlternatives(copies, metadata);
            }

            if (copy.isDeepNested()) {
                if (((MappedFilter) copy).atStart()) {
                    hasStartPath = true;
                } else {
                    hasEndPath = true;
                }
                if (copy.getNestedPath().size() > 1) {
                    deepCount++;
                }
            }
        }

        final boolean hasPath = hasStartPath || hasEndPath;

        final Map<ClauseKey, MappedFilter> clauses = deepCount > 1 ? new HashMap<>() : null;
        Filter firstStart = null;
        Filter firstEnd = null;
        Filter startJoin = null;
        Filter endJoin = null;
        boolean endFirst = false;

        for (final Filter copy : copies) {
            final MappedFilter nested = (MappedFilter) copy;
            if (!nested.hasRelationship()) {
                continue;
            }

            if (clauses != null && copy.isDeepNested() && copy.getNestedPath().size() > 1) {
                nested.registerClause(clauses, true);
            }

            if (nested.atStart()) {
                if (firstStart == null) {
                    firstStart = copy;
                } else if (hasPath && startJoin == null && firstStart.isDeepNested() != copy.isDeepNested()) {
                    startJoin = copy;
                }
            } else if (firstEnd == null) {
                firstEnd = copy;
                endFirst = firstStart == null;
            } else if (hasPath && endJoin == null && firstEnd.isDeepNested() != copy.isDeepNested()) {
                endJoin = copy;
            }
        }

        // OGM emits a direct group's leading operator verbatim, including an invalid "WHERE ( AND ...".
        resetLeadingAnd(firstStart);
        resetLeadingAnd(firstEnd);

        // OGM joined each endpoint's direct and explicit-path groups implicitly. After merging
        // them, only the first predicate of the other group may inherit that AND. A later
        // missing operator in either original group must still fail validation.
        restoreImplicitAnd(startJoin);
        restoreImplicitAnd(endJoin);
        if (deepCount == 0 && firstStart != null) {
            // Direct predicates use the first label per endpoint. Promoting every predicate
            // to a path makes OGM overwrite it with the last label instead. Demoting a path
            // on an endpoint that also carries another label would silently drop the path's label.
            if (hasPath) {
                checkEndpointLabels(copies, hasStartPath, hasEndPath);
                for (final Filter copy : copies) {
                    if (copy.isDeepNested()) {
                        makeDirect(copy);
                    }
                }
            }
        } else {
            checkEndpointLabels(copies, true, true);
            // A single incoming path binds the end node to n before MATCH (n)<-[r]-(m).
            // With both path directions OGM binds the start to n and the end to m.
            for (final Filter copy : copies) {
                if (copy.isNested()) {
                    bindEndpoint(copy);
                }
            }
            checkNarrowedEndpoints(copies);
        }

        if (!endFirst || firstStart == null) {
            return copies;
        }

        // Filters.add reindexes the copies. Moving just the leading start predicate
        // preserves the relative order of the predicates within each group.
        final Filters ordered = new Filters();
        for (final Filter copy : copies) {
            if (copy == firstEnd) {
                ordered.add(firstStart);
            }
            if (copy != firstStart) {
                ordered.add(copy);
            }
        }

        return ordered;
    }

    /**
     * OGM takes the label of an endpoint from a one-step path and drops the first step of a longer one. An endpoint with
     * longer paths only would match every type of its field that has the relationship of the second step to the same label.
     */
    private static void checkNarrowedEndpoints(final Iterable<? extends Filter> copies) {
        boolean startLabelled = false;
        boolean endLabelled = false;
        MappedFilter start = null;
        MappedFilter end = null;

        for (final Filter copy : copies) {
            if (!copy.isDeepNested()) {
                continue;
            }

            final MappedFilter mapped = (MappedFilter) copy;
            // A longer path supplies the label too if the mapping gives its relationship only to types that have it.
            final boolean labelled = copy.getNestedPath().size() == 1 || !mapped.narrowsEndpoint() && mapped.endpointLabel() != null;
            if (mapped.atStart()) {
                startLabelled |= labelled;
                start = mapped.narrowsEndpoint() ? mapped : start;
            } else {
                endLabelled |= labelled;
                end = mapped.narrowsEndpoint() ? mapped : end;
            }
        }

        final MappedFilter dropped = start != null && !startLabelled ? start : end != null && !endLabelled ? end : null;
        if (dropped != null) {
            final String label = dropped.endpointLabel();
            final String endpoint = dropped.getNestedPath().getFirst().getPropertyName();
            throw new UnsupportedOperationException(label == null
                    ? "Use explicit Cypher to restrict '" + endpoint + "' to an unlabelled type in a multi-hop path"
                    : "Use explicit Cypher, or add a filter on the endpoint itself, to restrict '" + endpoint + "' to '" + label + "' in a multi-hop path");
        }
    }

    private static void checkEndpointLabels(final Filters copies, final boolean checkStart, final boolean checkEnd) {
        // Converting direct filters to paths, demoting paths to direct, or swapping OR terms can
        // change which label OGM selects. An endpoint can have just one anchor in its generated MATCH.
        // An abstract endpoint may have a null label. Keep the filter so it still counts as a
        // previous match when an explicitly labelled filter follows it.
        MappedFilter start = null;
        MappedFilter end = null;

        for (final Filter copy : copies) {
            final MappedFilter mapped = (MappedFilter) copy;
            if (!mapped.hasRelationship()) {
                continue;
            }

            final boolean atStart = mapped.atStart();
            if (atStart ? !checkStart : !checkEnd) {
                continue;
            }

            final MappedFilter previous = atStart ? start : end;
            if (previous != null && !Objects.equals(previous.endpointLabel(), mapped.endpointLabel())) {
                throw new UnsupportedOperationException("Use explicit Cypher for multiple labels on the same relationship endpoint");
            }
            if (atStart) {
                start = mapped;
            } else {
                end = mapped;
            }
        }
    }

    /**
     * AND binds more tightly than OR. Moving one predicate can turn (A AND B) OR C
     * into (A AND C) OR B. Reorder complete conjunctions. OGM writes all start
     * predicates before all end predicates, so at most one conjunction can span that boundary.
     */
    private static Filters orderEndpointAlternatives(final Filters copies, final MetaData metadata) {
        final Filters ordered = new Filters();
        final List<EndpointTerm> terms = new ArrayList<>();
        // Each endpoint has two groups in OGM: direct filters and explicit paths. Only
        // the first predicate of each original group can omit its operator.
        final boolean[] seen = new boolean[4];

        for (final Filter copy : copies) {
            final BooleanOperator operator = copy.getBooleanOperator();
            // This method runs only for a disjunction. OGM would apply any relationship
            // predicate to every alternative, even if it belongs to just one conjunction.
            if (!((MappedFilter) copy).hasRelationship()) {
                throw new UnsupportedOperationException("Use explicit Cypher for OR between relationship and endpoint filters");
            }
            final boolean path = copy.isDeepNested();
            final boolean start = ((MappedFilter) copy).atStart();
            final int group = (start ? 0 : 2) + (path ? 1 : 0);
            if (operator == null || (seen[group] && operator == BooleanOperator.NONE)) {
                throw new MissingOperatorException("BooleanOperator missing for filter with property name " + copy.getPropertyName());
            }

            seen[group] = true;
            if (path) {
                // OGM renders paths as separate MATCH clauses and silently drops an OR
                // between clauses. A one-step path can share the direct endpoint WHERE.
                if (copy.getNestedPath().size() != 1) {
                    throw new UnsupportedOperationException("Use explicit Cypher for OR with a multi-hop relationship filter");
                }

                makeDirect(copy);
            }

            if (terms.isEmpty() || operator == BooleanOperator.OR) {
                terms.add(new EndpointTerm());
            }

            final EndpointTerm term = terms.getLast();
            (start ? term.start : term.end).add(copy);
        }

        checkAlternativesMeetLabels(terms, metadata);

        EndpointTerm mixed = null;
        boolean first = true;
        for (final EndpointTerm term : terms) {
            if (term.end.isEmpty()) {
                term.appendTo(ordered, first, false);
                first = false;
            } else if (!term.start.isEmpty()) {
                if (mixed != null) {
                    throw new UnsupportedOperationException("Use explicit Cypher for alternatives that each require both relationship endpoints");
                }

                mixed = term;
            }
        }

        if (mixed != null) {
            mixed.appendTo(ordered, first, false);
            first = false;
        }

        final boolean endOnly = first;
        for (final EndpointTerm term : terms) {
            if (term.start.isEmpty()) {
                term.appendTo(ordered, first, endOnly);
                first = false;
            }
        }

        return ordered;
    }

    /**
     * OGM puts the labels of both endpoints on the one MATCH that all alternatives share. {@code from<Employee>.name = 'a' OR
     * to<Employee>.name = 'b'} would require an Employee at both ends, so it would match less than either alternative alone
     * where an endpoint can also be another Person. All filters on one endpoint have the same label here.
     */
    private static void checkAlternativesMeetLabels(final List<EndpointTerm> terms, final MetaData metadata) {
        for (final boolean atStart : new boolean[] { true, false }) {
            Filter tested = null;
            boolean untested = false;
            for (final EndpointTerm term : terms) {
                final List<Filter> filters = atStart ? term.start : term.end;
                if (filters.isEmpty()) {
                    untested = true;
                } else {
                    tested = filters.getFirst();
                }
            }

            if (untested && tested != null && ((MappedFilter) tested).excludesOtherEndpointTypes(metadata)) {
                throw new UnsupportedOperationException("Use explicit Cypher for OR between a filter that restricts '" + tested.getNestedPropertyName()
                        + "' to '" + ((MappedFilter) tested).endpointLabel() + "' and an alternative without a filter on it");
            }
        }
    }

    private static final class EndpointTerm {
        private final List<Filter> start = new ArrayList<>(1);
        private final List<Filter> end = new ArrayList<>(1);

        void appendTo(final Filters ordered, final boolean first, final boolean endOnly) {
            BooleanOperator operator = first ? BooleanOperator.NONE : BooleanOperator.OR;

            for (final Filter filter : start) {
                filter.setBooleanOperator(operator);
                ordered.add(filter);
                operator = BooleanOperator.AND;
            }

            for (final Filter filter : end) {
                if (endOnly) {
                    bindEndpoint(filter);
                }
                filter.setBooleanOperator(operator);
                ordered.add(filter);
                operator = BooleanOperator.AND;
            }
        }
    }

    private static void resetLeadingAnd(final Filter filter) {
        if (filter != null && filter.getBooleanOperator() == BooleanOperator.AND) {
            filter.setBooleanOperator(BooleanOperator.NONE);
        }
    }

    private static void restoreImplicitAnd(final Filter filter) {
        if (filter != null && filter.getBooleanOperator() == BooleanOperator.NONE) {
            filter.setBooleanOperator(BooleanOperator.AND);
        }
    }

    private static void bindEndpoint(final Filter filter) {
        final Filter.NestedPathSegment segment = new Filter.NestedPathSegment(filter.getNestedPropertyName(), filter.getNestedPropertyType());
        segment.setRelationshipType(filter.getRelationshipType());
        segment.setRelationshipDirection(filter.getRelationshipDirection());
        segment.setNestedEntityTypeLabel(filter.getNestedEntityTypeLabel());
        segment.setNestedRelationshipEntity(filter.isNestedRelationshipEntity());
        filter.setNestedPath(segment);
        filter.setNestedPropertyName(null);
        filter.setNestedPropertyType(null);
        filter.setRelationshipType(null);
        filter.setRelationshipDirection(null);
        filter.setNestedEntityTypeLabel(null);
        filter.setNestedRelationshipEntity(false);
    }

    /**
     * Copies every field of {@code filter} except its index (and its {@code BooleanOperator} when the copy is a
     * standalone or leading filter, where a leftover {@code AND}/{@code OR} from an earlier {@code Filters} chain
     * would make Neo4j-OGM emit invalid Cypher on nested relationship-entity filters or reject conjunctive nested
     * node filters as {@code OR}), or returns {@code null} for a {@code null} filter (Neo4j-OGM's
     * {@code NullPointerException} is kept) and for a {@code Filter} or {@code NestedPathSegment} subclass, whose
     * additional state or overridden rendering a plain copy would lose.
     */
    private static Filter copyOf(final Filter filter, final boolean keepBooleanOperator, final boolean mapped, final DistanceNames distances) {
        if (filter == null || filter.getClass() != Filter.class) {
            return null;
        }

        final List<Filter.NestedPathSegment> nestedPath = filter.getNestedPath();
        Filter.NestedPathSegment[] nestedPathCopy = null;

        if (nestedPath != null) {
            nestedPathCopy = new Filter.NestedPathSegment[nestedPath.size()];

            for (int i = 0; i < nestedPathCopy.length; i++) {
                final Filter.NestedPathSegment segment = nestedPath.get(i);

                if (segment == null || segment.getClass() != Filter.NestedPathSegment.class) {
                    return null;
                }

                // OGM also writes the resolved relationship type, direction and entity label to each segment.
                final Filter.NestedPathSegment segmentCopy = new Filter.NestedPathSegment(segment.getPropertyName(), segment.getPropertyType());
                segmentCopy.setRelationshipType(segment.getRelationshipType());
                segmentCopy.setRelationshipDirection(segment.getRelationshipDirection());
                segmentCopy.setNestedEntityTypeLabel(segment.getNestedEntityTypeLabel());
                segmentCopy.setNestedRelationshipEntity(segment.isNestedRelationshipEntity());
                nestedPathCopy[i] = segmentCopy;
            }
        }

        FilterFunction<?> function;

        try {
            function = (FilterFunction<?>) FUNCTION_FIELD.get(filter);
        } catch (final IllegalAccessException e) {
            return null;
        }

        if (function != null) {
            function = distances.bind(function);
        }

        final String property = filter.getPropertyName();
        final Filter copy = mapped ? new MappedFilter(property, function) : new Filter(property, function);

        if (keepBooleanOperator) {
            copy.setBooleanOperator(filter.getBooleanOperator());
        }

        copy.setNegated(filter.isNegated());
        copy.setOwnerEntityType(filter.getOwnerEntityType());
        copy.setNestedEntityTypeLabel(filter.getNestedEntityTypeLabel());
        copy.setNestedPropertyName(filter.getNestedPropertyName());
        copy.setNestedPropertyType(filter.getNestedPropertyType());
        copy.setRelationshipType(filter.getRelationshipType());
        copy.setRelationshipDirection(filter.getRelationshipDirection());
        copy.setPropertyConverter(filter.getPropertyConverter());
        copy.setNestedRelationshipEntity(filter.isNestedRelationshipEntity());

        if (nestedPathCopy != null) {
            copy.setNestedPath(nestedPathCopy);
        }

        return copy;
    }

    /**
     * Both built-in point comparisons ignore OGM's parameter namer. Keep the first comparison's names,
     * including on standalone filters, and prefix subsequent ones before OGM merges their parameter maps.
     * Each family has distinct keys and none ends in the numeric suffix OGM uses for ordinary properties.
     */
    private static final class DistanceNames {
        private int geographic;
        private int nativePoint;

        FilterFunction<?> bind(final FilterFunction<?> function) {
            final int index;
            if (function.getClass() == DistanceComparison.class) {
                index = geographic++;
                if (index == 0) {
                    return function;
                }
            } else if (function.getClass() == NativeDistanceComparison.class) {
                index = nativePoint++;
            } else {
                return function;
            }

            return new IndexedDistance(function, index == 0 ? "" : "d" + index + "_");
        }
    }

    private record IndexedDistance(FilterFunction<?> function, String prefix) implements FilterFunction<Object> {
        @Override
        public Object getValue() {
            return function.getValue();
        }

        @Override
        public String expression(final String nodeIdentifier, final String property, final UnaryOperator<String> createUniqueParameterName) {
            // Index the template before inserting either identifier. A custom session can
            // use a quoted node name containing '$lat' or '.point', both literal text.
            final String template = function.expression("node", "point", createUniqueParameterName);
            final String indexed = prefix.isEmpty() ? template : template.replace("$", "$" + prefix);
            if (function instanceof NativeDistanceComparison) {
                if (property == null || property.isEmpty()) {
                    throw new IllegalArgumentException("A native point comparison requires a property name");
                }
                // OGM 5.0.7 leaves the point property bare. Newer versions quote it.
                final String marker = indexed.contains("node.`point`") ? "node.`point`" : "node.point";
                return indexed.replace(marker, nodeIdentifier + ".`" + property.replace("`", "``") + "`");
            }
            return indexed.replace("node.", nodeIdentifier + ".");
        }

        @Override
        public Map<String, Object> parameters(final UnaryOperator<String> createUniqueParameterName, final PropertyValueTransformer transformer) {
            final Map<String, Object> parameters = function.parameters(createUniqueParameterName, transformer);
            if (prefix.isEmpty()) {
                return parameters;
            }
            final Map<String, Object> indexed = HashMap.newHashMap(parameters.size());
            parameters.forEach((key, value) -> indexed.put(prefix + key, value));
            return indexed;
        }
    }

    private static Field functionField() {
        try {
            if (!FILTER_FIELDS.equals(instanceFieldNames(Filter.class)) || !SEGMENT_FIELDS.equals(instanceFieldNames(Filter.NestedPathSegment.class))) {
                if (logger.isWarnEnabled()) {
                    logger.warn("Neo4j-OGM's Filter or Filter.NestedPathSegment class does not have the fields of Neo4j-OGM 5.0.7-5.0.11;"
                            + " loadAll and count pass their filter arguments to Neo4j-OGM as they are, which resolves and re-indexes them in"
                            + " place, and filters on the same property in a plain iterable share one Cypher parameter");
                }

                return null;
            }

            final Field field = Filter.class.getDeclaredField("function");
            field.setAccessible(true);

            return field;
        } catch (final NoSuchFieldException | RuntimeException e) {
            if (logger.isWarnEnabled()) {
                logger.warn("Cannot read the comparison function of a Neo4j-OGM Filter; loadAll and count pass their filter arguments to"
                        + " Neo4j-OGM as they are, which resolves and re-indexes them in place, and filters on the same property in a plain"
                        + " iterable share one Cypher parameter", e);
            }

            return null;
        }
    }

    private static Set<String> instanceFieldNames(final Class<?> cls) {
        final Field[] declaredFields = cls.getDeclaredFields();
        final Set<String> names = HashSet.newHashSet(declaredFields.length);

        for (final Field field : declaredFields) {
            if (!Modifier.isStatic(field.getModifiers()) && !field.isSynthetic()) {
                names.add(field.getName());
            }
        }

        return names;
    }
}
