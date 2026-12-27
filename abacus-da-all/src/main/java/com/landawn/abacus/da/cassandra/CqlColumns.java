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

package com.landawn.abacus.da.cassandra;

import java.lang.reflect.RecordComponent;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.IntFunction;
import java.util.function.Predicate;

import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.parser.ParserUtil.BeanInfo;
import com.landawn.abacus.parser.ParserUtil.PropInfo;
import com.landawn.abacus.query.QueryUtil;
import com.landawn.abacus.query.QueryUtil.ColumnInfo;
import com.landawn.abacus.util.Beans;
import com.landawn.abacus.util.NamingPolicy;

/** Column spellings shared by result rows, UDTs, prepared variables and generated CQL. */
final class CqlColumns {
    private static final ClassValue<CqlColumns> COLUMNS = new ClassValue<>() {
        @Override
        protected CqlColumns computeValue(final Class<?> type) {
            return new CqlColumns(type);
        }
    };

    private final Map<String, String> properties;
    private final Set<String> shadowed;
    private final Set<String> ambiguous;
    private final Map<String, Set<String>> disambiguators;
    private final Map<String, String> companions;

    private CqlColumns(final Class<?> type) {
        final Map<String, String> columns = QueryUtil.columnToPropNameMap(type);
        if (Map.class.isAssignableFrom(type)) {
            properties = Map.of();
            shadowed = Set.of();
            ambiguous = Set.of();
            disambiguators = Map.of();
            companions = Map.of();
            return;
        }

        final BeanInfo bean = ParserUtil.getBeanInfo(type);
        if (type.isRecord()) {
            checkRecordComponents(bean);
        }

        final var props = bean.propInfoList;
        final Map<String, String> names = new HashMap<>(columns);
        final Set<String> renamed = new HashSet<>();
        final Set<String> quoted = new HashSet<>();
        final Set<String> collisions = new HashSet<>();
        final Map<String, Set<String>> conditionalCollisions = new HashMap<>();
        final Map<String, String> alternatives = new HashMap<>();
        // Track included unquoted @Column declarations by their CQL-folded lowercase spelling so
        // distinct-case unquoted aliases (e.g. @Column("UPC") vs @Column("Upc"), or @Column("UPC") vs field upc)
        // are detected as collisions on physical folded column names.
        final Map<String, Set<String>> unquotedByFolded = new HashMap<>();
        final Map<String, String> exactLowerUnquotedOwner = new HashMap<>();
        Map<String, String> declared = null;
        for (final PropInfo prop : props) {
            final String column = prop.columnName.orElseNull();
            if (column == null) {
                // NO_CHANGE still folds unquoted names. Claim this spelling before considering
                // other properties' inferred names (userId and USER_ID can coexist).
                names.putIfAbsent(prop.name.toLowerCase(Locale.ROOT), prop.name);
                continue;
            }

            final String owner = columns.get(column);
            if (!prop.name.equals(owner)) {
                // Excluded properties have no mapping. Two identical declarations have just one reverse entry.
                if (owner != null) {
                    if (declared == null) {
                        declared = QueryUtil.propToColumnNameMap(type, NamingPolicy.SNAKE_CASE);
                    }
                    if (column.equals(declared.get(prop.name))) {
                        collisions.add(column);
                        collisions.add(isQuoted(column) ? unquote(column) : column.toLowerCase(Locale.ROOT));
                    }
                }
            } else {
                if (!column.equals(prop.name)) {
                    renamed.add(prop.name);
                    // Drivers expose internal names without the outer quotes or doubled escape quotes.
                    // A quoted "UPC" is distinct from upc and wins over its inferred upper-case alias.
                    if (isQuoted(column)) {
                        final String internal = unquote(column);
                        quoted.add(internal);
                        names.put(internal, prop.name);
                    }
                }
                if (!isQuoted(column)) {
                    final String folded = column.toLowerCase(Locale.ROOT);
                    unquotedByFolded.computeIfAbsent(folded, ignored -> new HashSet<>()).add(column);
                    if (column.equals(folded)) {
                        exactLowerUnquotedOwner.put(folded, prop.name);
                    } else {
                        names.putIfAbsent(folded, prop.name);
                    }
                }
            }
        }

        // Unquoted @Column spellings with different casing (e.g. "UPC" and "Upc", or "UPC" and "upc") fold to
        // the same physical CQL column. If an exact lowercase @Column exists, allow disambiguation only when
        // every other mixed/upper-case spelling is also explicitly present in the projection (e.g. AS "UPC").
        for (final Map.Entry<String, Set<String>> entry : unquotedByFolded.entrySet()) {
            final Set<String> spellings = entry.getValue();
            if (spellings.size() > 1) {
                final String folded = entry.getKey();
                final String exactOwner = exactLowerUnquotedOwner.get(folded);
                if (exactOwner != null && !collisions.contains(folded)) {
                    names.put(folded, exactOwner);
                    final Set<String> required = new HashSet<>(spellings);
                    required.remove(folded);
                    conditionalCollisions.put(folded, Set.copyOf(required));
                } else {
                    collisions.add(folded);
                }
            }
        }

        // Row and UDT mappers have no executor naming policy. Reserve both conventional
        // spellings without replacing an actual column, even when the Java names also overlap.
        for (final PropInfo prop : props) {
            if (prop.columnName.isEmpty()) {
                final String snake = CqlBuilder.unmappedColumnName(prop.name, NamingPolicy.SNAKE_CASE).toLowerCase(Locale.ROOT);
                final String camel = CqlBuilder.unmappedColumnName(prop.name, NamingPolicy.CAMEL_CASE).toLowerCase(Locale.ROOT);
                if (snake.equals(camel)) {
                    if (columns.containsKey(snake) || quoted.contains(snake) || unquotedByFolded.containsKey(snake)) {
                        // A case-folded lookup alias can still name a distinct field when a caller
                        // supplies the internal spelling. Any quoted exact match or unquoted @Column
                        // whose CQL-folded name matches this property conflicts here.
                        if (declared == null) {
                            declared = QueryUtil.propToColumnNameMap(type, NamingPolicy.SNAKE_CASE);
                        }
                        if (declared.containsKey(prop.name)
                                && (quoted.contains(snake) || unquotedByFolded.containsKey(snake) || snake.equals(declared.get(names.get(snake))))) {
                            collisions.add(snake);
                            conditionalCollisions.remove(snake);
                        }
                    } else {
                        // USERID has only userid. A sibling userId can also use user_id.
                        names.put(snake, prop.name);
                    }
                    continue;
                }

                if (columns.containsKey(prop.name) && prop.name.equals(prop.name.toLowerCase(Locale.ROOT)) && !quoted.contains(prop.name)) {
                    // In a result with first_name and firstname, FIRST_NAME owns the former and
                    // Java first_name the latter. An isolated first_name usually names the Java field.
                    alternatives.put(prop.name, prop.name.equals(snake) ? camel : snake);
                    renamed.add(prop.name);
                }
                names.putIfAbsent(snake, prop.name);
                names.putIfAbsent(camel, prop.name);
            } else if (!quoted.isEmpty()) {
                final String column = prop.columnName.get();
                final String folded = column.toLowerCase(Locale.ROOT);
                if (quoted.contains(folded) && !isQuoted(column) && prop.name.equals(columns.get(column))) {
                    collisions.add(folded);
                    conditionalCollisions.remove(folded);
                }
            }
        }

        for (final PropInfo prop : props) {
            // A quoted "firstName" can coexist with first_name. Keep the quoted column's owner
            // and omit the automatic AS "firstName" on the conventional property.
            if (quoted.contains(prop.name) || collisions.contains(prop.name) || conditionalCollisions.containsKey(prop.name)) {
                renamed.add(prop.name);
            } else if (!renamed.contains(prop.name)) {
                // A genuine Java field still wins over another property's inferred alias.
                names.remove(prop.name);
            }
        }
        renamed.removeIf(name -> !collisions.contains(name) && !conditionalCollisions.containsKey(name) && name.equals(names.getOrDefault(name, name)));
        // If another column already owns the physical owner's Java name, a SELECT of
        // that property alone has no safe AS alias. Its physical name must identify it.
        alternatives.entrySet().removeIf(e -> renamed.contains(names.get(e.getKey())) || !e.getKey().equals(names.get(e.getValue())));
        companions = Map.copyOf(alternatives);
        properties = Map.copyOf(names);
        shadowed = Set.copyOf(renamed);
        ambiguous = Set.copyOf(collisions);
        disambiguators = Map.copyOf(conditionalCollisions);
    }

    private static void checkRecordComponents(final BeanInfo bean) {
        // Some accessors can be paired with the same field, e.g. active and isActive.
        // Counting properties misses the loss when the record also declares helper getters.
        for (final RecordComponent component : bean.clazz.getRecordComponents()) {
            final String name = component.getName();
            final PropInfo prop = bean.getPropInfo(name);
            // A matching accessor alone is insufficient. With FirstName followed by firstName the
            // second property can lose its backing field and therefore its @Column mapping.
            if (prop != null && (!name.equals(prop.name) || prop.field == null || !name.equals(prop.field.getName()))) {
                throw new IllegalArgumentException("Record component '" + name + "' does not have a distinct property in " + bean.clazz.getName());
            }
        }
    }

    static CqlColumns of(final Class<?> type) {
        return COLUMNS.get(type);
    }

    /**
     * Resolves physical names from a single projection. Only beans where an unquoted column
     * competes with a Java field need to inspect other columns before resolving the first.
     */
    IntFunction<String> resolver(final int count, final IntFunction<String> nameAt, final boolean explicitMarkers) {
        if (properties.isEmpty() && ambiguous.isEmpty() && disambiguators.isEmpty()) {
            return nameAt;
        }
        if (explicitMarkers || (companions.isEmpty() && disambiguators.isEmpty()) || count <= 1) {
            return i -> property(nameAt.apply(i), explicitMarkers, Set.of());
        }

        final String[] names = new String[count];
        final Set<String> present = HashSet.newHashSet(count);
        for (int i = 0; i < count; i++) {
            names[i] = nameAt.apply(i);
            present.add(names[i]);
        }

        return i -> property(names[i], false, present);
    }

    private String property(final String name, final boolean explicitMarker, final Set<String> present) {
        // Explicit markers and isolated Java field names keep their original meaning.
        if (name == null || explicitMarker && shadowed.contains(name)) {
            return name;
        }

        if (ambiguous.contains(name)) {
            throw new IllegalArgumentException("Ambiguous Cassandra column '" + name + "' maps to more than one property");
        }
        final Set<String> requiredSiblings = disambiguators.get(name);
        if (requiredSiblings != null && !present.containsAll(requiredSiblings)) {
            throw new IllegalArgumentException("Ambiguous Cassandra column '" + name + "' maps to more than one property");
        }
        final String companion = companions.get(name);
        if (companion != null && !present.contains(companion)) {
            return name;
        }
        return properties.getOrDefault(name, name);
    }

    boolean hasShadowedAliases() {
        return !shadowed.isEmpty();
    }

    boolean isShadowed(final String property) {
        return shadowed.contains(property);
    }

    /**
     * Checks only the columns used by this statement. Two properties can address one physical column
     * under a naming policy, and a quoted name can also equal an unquoted one, e.g. "id" and ID.
     * The SQL builder already rejects identically rendered targets but does not fold CQL identifiers.
     */
    static void checkDistinct(final Class<?> type, final NamingPolicy namingPolicy, final Collection<?> selected, final Set<String> keys) {
        if (selected == null || selected.isEmpty() || selected.size() < 2 && keys.isEmpty()) {
            return;
        }

        assignmentTargets(type, namingPolicy, selected, keys, Set.of());
    }

    /** Resolves one pending SET list without reserving its columns until the builder has rendered it successfully. */
    static Set<String> assignmentTargets(final Class<?> type, final NamingPolicy namingPolicy, final Collection<?> selected, final Set<String> keys,
            final Set<String> previous) {
        final NamingPolicy policy = namingPolicy == null ? NamingPolicy.SNAKE_CASE : namingPolicy;
        final Map<String, ColumnInfo> mapping = type == null || !Beans.isBeanClass(type) ? Map.of() : QueryUtil.propToColumnInfoMap(type, policy);
        final boolean single = selected.size() == 1;
        Set<String> written = single ? Set.of() : HashSet.newHashSet(selected.size());

        for (final Object value : selected) {
            if (value instanceof final String property) {
                final String column = internalName(property, mapping, policy);
                if (column == null) {
                    continue;
                }
                if (previous.contains(column) || !single && !written.add(column)) {
                    throw new IllegalArgumentException("Duplicate CQL column: " + column);
                }
                if (single) {
                    written = Set.of(column);
                }
            }
        }

        checkKeys(mapping, policy, keys, written, previous);
        return written;
    }

    static void checkKeys(final Map<String, ColumnInfo> mapping, final NamingPolicy policy, final Set<String> keys, final Set<String> written,
            final Set<String> previous) {
        // A later set(bean) can introduce primary-key metadata after earlier assignments by name.
        for (final String key : keys) {
            final String column = internalName(key, mapping, policy);
            if (column != null && (written.contains(column) || previous.contains(column))) {
                throw new IllegalArgumentException("Cannot modify a primary-key column: " + column);
            }
        }
    }

    /**
     * Returns a predicate matching any property or column spelling that targets one of {@code keys}' physical CQL
     * columns on {@code type} under {@code namingPolicy} (resolving {@code @Column}, CQL quoting, case folding, and
     * whitespace padding).
     */
    static Predicate<String> targetsKeyColumn(final Class<?> type, final NamingPolicy namingPolicy, final Set<String> keys) {
        if (keys == null || keys.isEmpty()) {
            return ignored -> false;
        }
        final NamingPolicy policy = namingPolicy == null ? NamingPolicy.SNAKE_CASE : namingPolicy;
        final Map<String, ColumnInfo> mapping = type == null || !Beans.isBeanClass(type) ? Map.of() : QueryUtil.propToColumnInfoMap(type, policy);
        final Set<String> keyColumns = HashSet.newHashSet(keys.size());
        for (final String key : keys) {
            final String column = internalName(key, mapping, policy);
            if (column != null) {
                keyColumns.add(column);
            }
        }
        if (keyColumns.isEmpty()) {
            return ignored -> false;
        }
        return property -> {
            if (property == null) {
                return false;
            }
            final String column = internalName(property, mapping, policy);
            return column != null && keyColumns.contains(column);
        };
    }

    private static String internalName(final String property, final Map<String, ColumnInfo> mapping, final NamingPolicy policy) {
        final String requested = stripPadding(property);
        final ColumnInfo mapped = mapping.get(requested);
        final String name = mapped == null ? requested : stripPadding(mapped.columnName());
        if (isQuoted(name)) {
            return unquote(name);
        }
        for (int i = 0; i < name.length(); i++) {
            final char c = name.charAt(i);
            if (c != '_' && !Character.isLetterOrDigit(c)) {
                // A subscript or raw expression can contain case-sensitive data, e.g. tags['Key'].
                return null;
            }
        }
        return (mapped == null ? CqlBuilder.unmappedColumnName(name, policy) : name).toLowerCase(Locale.ROOT);
    }

    // Match AbstractQueryBuilder's lookup before it renders a column. String.strip() leaves
    // no-break spaces in place, allowing a padded property to bypass a key or duplicate check.
    static String stripPadding(final String name) {
        int start = 0;
        int end = name.length();

        while (start < end && isPadding(name.charAt(start))) {
            start++;
        }
        while (end > start && isPadding(name.charAt(end - 1))) {
            end--;
        }

        return name.substring(start, end);
    }

    private static boolean isPadding(final char ch) {
        return Character.isWhitespace(ch) || Character.isSpaceChar(ch);
    }

    private static boolean isQuoted(final String name) {
        return name.startsWith("\"") && CqlText.findClosingCqlQuote(name, 0, name.length(), '"') == name.length() - 1;
    }

    private static String unquote(final String name) {
        return name.substring(1, name.length() - 1).replace("\"\"", "\"");
    }
}
