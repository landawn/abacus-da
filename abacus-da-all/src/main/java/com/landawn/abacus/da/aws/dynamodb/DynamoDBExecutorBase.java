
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

package com.landawn.abacus.da.aws.dynamodb;

import java.lang.reflect.Modifier;
import java.nio.ByteBuffer;
import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Queue;
import java.util.RandomAccess;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiFunction;
import java.util.function.IntFunction;
import java.util.function.Predicate;
import java.util.function.Supplier;

import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.da.ContainerTypes;
import com.landawn.abacus.da.DottedPaths;
import com.landawn.abacus.da.NumberText;
import com.landawn.abacus.da.RowContainers;
import com.landawn.abacus.da.StoredJson;
import com.landawn.abacus.da.TypedJson;
import com.landawn.abacus.da.ValueWrappers;
import com.landawn.abacus.da.cs;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.parser.JsonDeserConfig;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.parser.ParserUtil.BeanInfo;
import com.landawn.abacus.parser.ParserUtil.PropInfo;
import com.landawn.abacus.query.QueryUtil;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.Beans;
import com.landawn.abacus.util.BiMap;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.Clazz;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Fn;
import com.landawn.abacus.util.Fraction;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.InternalUtil;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.ObjIterator;
import com.landawn.abacus.util.RowDataset;
import com.landawn.abacus.util.SK;
import com.landawn.abacus.util.function.Function;
import com.landawn.abacus.util.stream.Stream;

/**
 * Shared mapping rules for the AWS SDK v1 executor and both AWS SDK v2 executors.
 *
 * <p>Each executor supplies its own client, requests and {@code AttributeValue} decoders. They share
 * the following conversions.</p>
 *
 * <ul>
 * <li>item to bean mapping ({@link #toEntity(Map, Type, Function, MappingContext)})</li>
 * <li>row mapping and incremental column construction for paginated results</li>
 * <li>JSON property reads with field/class date and number formats, including formatted numeric wrappers</li>
 * <li>native container conversion that preserves binary leaves and honors generic arguments fixed or reordered by a subclass</li>
 * <li>binary value handling and scalar conversion used by the {@code toValue} methods of the subclasses</li>
 * </ul>
 *
 * <p><b>Boolean targets:</b> a {@code BOOL} attribute maps directly, and a {@code NULL} attribute is {@code null} for a
 * {@code Boolean} and {@code false} for a {@code boolean}. An {@code N} or {@code S} attribute read into a
 * {@code Boolean}/{@code boolean} property, element or map value follows abacus-common's strict text rule: the text, without
 * its leading and trailing whitespace padding, must be {@code 1}, {@code y}, {@code Y} or {@code true} (any ASCII case) for
 * {@code true}, or {@code 0}, {@code -1}, {@code n}, {@code N} or {@code false} (any ASCII case) for {@code false}; so
 * {@code S} {@code " Y"} or {@code " true "} converts, while any other text, such as {@code N} {@code 2} or {@code 1.0}, or
 * {@code S} {@code yes} or {@code T}, throws {@link IllegalArgumentException}. Blank or empty {@code S} text is not an
 * error: item mapping, direct ({@code M}) bean mapping and single-value reads ({@code toValue}/{@code toList} with
 * {@code Boolean.class}) read it as {@code false} for both {@code Boolean} and {@code boolean}, while a bean in JSON
 * context (an element of {@code L}, or an {@code S} attribute holding JSON text) reads it as {@code null} for a
 * {@code Boolean} and {@code false} for a {@code boolean}. The elements and map values of an item's typed collection or map
 * ({@code List<Boolean>}, {@code Map<String, Boolean>}) are in JSON context too; those of a directly mapped bean, and the
 * elements of an item's {@code Boolean[]}, are not. A native Java number (a decoded {@code Map} value converted to a
 * bean) converts only as an {@code Integer}, {@code Short} or {@code Byte} {@code 1} (true), {@code 0} or {@code -1}
 * (false); any other value or {@code Number} class is rejected with {@link IllegalArgumentException}. A JSON number token in
 * the JSON text of an {@code S} attribute follows the same rule: {@code {"flag":1}} reads as {@code true}, {@code {"flag":0}}
 * and {@code {"flag":-1}} as {@code false}, and {@code {"flag":1.0}} or {@code {"flag":2}} throw
 * {@link IllegalArgumentException}.</p>
 *
 * <p>Both SDKs use {@link TypedJson} for JSON property formats and declared container types.</p>
 */
public abstract class DynamoDBExecutorBase {

    /** Default row type for requests without an explicit result class. Attribute names retain their encounter order. */
    @SuppressWarnings("unchecked")
    protected static final Class<Map<String, Object>> PROP_MAP_TYPE = (Class<Map<String, Object>>) (Class<?>) Clazz.PROPS_MAP;

    /**
     * Constructor for SDK-specific subclasses.
     */
    protected DynamoDBExecutorBase() {
    }

    /** Distinguishes outer item mapping, native Map-to-bean conversion, and JSON property-read rules. */
    protected enum MappingContext {
        /** An item whose attributes populate the top-level properties of a result bean. */
        ITEM,
        /** A native {@code M} attribute read directly as a bean, using map-to-bean conversion rules. */
        MAPPED_BEAN,
        /** A nested value read with JSON property formats and exposure rules. */
        JSON
    }

    // BeanInfo prefers Java property names and folds case. An item contains the case-sensitive names
    // written by encodeAttributes, so two properties with swapped @Column names must be swapped back.
    // Cache only deviations from BeanInfo and retain names, not the types of a particular generic bean.
    private static final ClassValue<Map<String, String>> ATTRIBUTE_OVERRIDES = new ClassValue<>() {
        @Override
        protected Map<String, String> computeValue(final Class<?> type) {
            final BeanInfo bean = ParserUtil.getBeanInfo(type);
            if (bean.propInfoList.stream().noneMatch(p -> p.columnName.isPresent())) {
                return Map.of();
            }

            final Map<String, String> overrides = new HashMap<>();
            final NamingPolicy[] policies = NamingPolicy.values();
            for (final PropInfo property : bean.propInfoList) {
                if (property.columnName.isPresent()) {
                    final String column = property.columnName.get();
                    if (bean.getPropInfo(column) != property) {
                        overrides.put(column, property.name);
                    }
                } else {
                    // Reads have no naming-policy argument. For example, USER_ID can name userId
                    // even when a different property explicitly maps to the distinct name user_id.
                    for (final NamingPolicy policy : policies) {
                        if (policy != NamingPolicy.CAMEL_CASE && policy != NamingPolicy.NO_CHANGE) {
                            final String column = policy.convert(property.name);
                            final PropInfo match = bean.getPropInfo(column);
                            if (match != null && match.columnName.isPresent() && !column.equals(match.columnName.get())) {
                                overrides.putIfAbsent(column, property.name);
                            }
                        }
                    }
                }
            }
            return Map.copyOf(overrides);
        }
    };

    /**
     * Maps attributes or already-decoded native values to a bean using its complete generic type.
     * The decoder supplies raw property values; a {@code null} item returns {@code null}.
     *
     * <p>Item and direct bean reads prefer an exact {@code @Column} attribute over a property of that name.
     * A naming-policy spelling of an unaliased property also takes precedence over a non-exact column match.
     * JSON reads prefer exact Java property names, then exact column names, then folded matches.</p>
     *
     * <p>JSON reads apply property formats, skip every SERIALIZE_ONLY property, and ignore unmatched dotted
     * names. Item and direct bean mapping assign SERIALIZE_ONLY properties that have a write path (a writable field or
     * a setter), skip read-only properties ({@code PropInfo.isReadOnlyProperty}, including getter-only properties of an
     * {@code @AccessFieldByMethod} bean), and resolve dotted paths, converting their values as for the last property of the
     * path named directly. A missing intermediate bean is built with its no-argument constructor. Its owner receives
     * the populated child only after the value has been written, so setters can validate or copy it. A null getter-only
     * intermediate leaves the path unset without decoding the value. Existing children are updated in place, or
     * assigned back to their owner if a getter returns a defensive copy. Both mutable beans and builders follow
     * map iteration order. A plain attribute replaces the whole property, including earlier dotted updates.
     * Subsequent dotted attributes update that replacement, creating a new child if the value was {@code null}.
     * For example, assigning {@code address} and then {@code address.zip} preserves the city from {@code address}.
     * A path through a collection updates its current first element, creating one if the collection is missing or empty.
     * The element type can be fixed by a collection subclass. An update can reorder a set or priority queue.
     * Use a list when sibling attributes must update the same member of a multi-element collection.
     * A builder retains the other elements of a collection supplied by a plain attribute.
     * List elements and newly created elements are also populated
     * before insertion. Updates restore set membership and the order of standard priority queues. A path
     * through a nested record or another bean without a no-args constructor fails the item ({@link IllegalArgumentException}
     * when the intermediate value is missing, {@link ClassCastException} when an earlier attribute already set it); such a
     * nested bean is read from an {@code M} attribute instead. A read-only property is skipped in every context,
     * whatever its declared direction: a read-only property can carry an explicit {@code DESERIALIZE_ONLY} only on an
     * {@code @AccessFieldByMethod} field without a setter, and such a property is skipped too, by item and direct mapping and
     * by a JSON-context element of {@code L}, since {@code isReadOnlyProperty} is tested before the direction. Only a bean parsed from the JSON
     * text of an {@code S} attribute is read by abacus-common's JSON parser, which rejects such a property with
     * {@link UnsupportedOperationException}. Direct beans additionally retain the full-Type
     * conversions of the dependency's map-to-bean mapper; those conversions differ from both item scalar conversion and
     * JSON reads.</p>
     *
     * <p>An immutable target bean (a record, a bean built through a constructor over its field-backed properties, or a
     * builder-based bean) is filled through its constructor arguments or its builder. A property it is not built from
     * ({@code PropInfo.isSkippedOnWrite()}): a record's helper getter ({@code getX()}/{@code isX()}/{@code hasX()}) or another
     * computed getter, which has no constructor argument, or a property the builder has no setter for, is skipped in every
     * context like a read-only property. Its attribute is not decoded or converted, so a stored value that cannot be converted
     * to the getter's type does not fail the item. The same holds for a dotted attribute whose path starts at such a property
     * of an immutable target bean, or ends at such a property of a nested immutable bean. Only a bean parsed from the JSON text
     * of an {@code S} attribute is read by abacus-common's JSON parser, which converts such a value before it drops it and so
     * fails on one that cannot be converted.</p>
     *
     * @param <T> the bean type
     * @param <V> the type of the raw attribute values in {@code item}
     * @param item the attributes or decoded native values keyed by attribute or property name; may be {@code null}
     * @param targetType the complete (possibly parameterized) bean type to create
     * @param valueDecoder decodes each raw value of {@code item} into its native Java value
     * @param context the conversion rules used by the enclosing value
     * @return the finished bean, or {@code null} for a {@code null} item
     * @throws IllegalArgumentException if {@code item} is non-null and {@code targetType} is a {@link Map} type (an entity-annotated
     *         {@code Map} subclass included), or a field name is null or is not a string
     * @throws RuntimeException if decoding, conversion, bean construction, or property assignment fails
     */
    protected static <T, V> T toEntity(final Map<String, V> item, final Type<T> targetType, final Function<? super V, ?> valueDecoder,
            final MappingContext context) {
        return readBean(item, targetType, (value, type) -> valueDecoder.apply(value), context);
    }

    // A decoded M value also enters here through Object. Validate its keys during the existing pass.
    private static <T, V> T readBean(final Map<?, V> item, final Type<T> targetType, final BiFunction<? super V, Type<?>, ?> valueDecoder,
            final MappingContext context) {
        if (item == null) {
            return null;
        }

        if (Map.class.isAssignableFrom(targetType.javaType())) {
            // Beans.isBeanClass accepts an @Entity-annotated Map subclass, whose only bean properties are its Map accessors, so
            // reading it as a bean would drop every attribute. Reject it as getBeanInfo rejects a plain Map. The row readers
            // (readRow, list, query) fill a Map row type with the item's attributes instead.
            throw new IllegalArgumentException(
                    "Not a bean class: " + ClassUtil.getCanonicalClassName(targetType.javaType()) + " - Map implementations are never treated as beans");
        }

        final Map<String, String> column2FieldNameMap = QueryUtil.columnToPropNameMap(targetType.javaType());
        // The bounded declaration: the declared one types the B of a Box<List<Long>, ?> (Box<A, B extends A>) Object.
        final BeanInfo entityInfo = ContainerTypes.beanInfo(targetType);
        final Object entity = entityInfo.createBeanResult();
        final boolean usesBuilderIntermediates = needsBuilderIntermediates(entityInfo, entity);
        Map<PropInfo, Object> builderIntermediates = null;
        final boolean jsonRead = context == MappingContext.JSON;
        final Map<String, String> overrides = jsonRead ? Map.of() : ATTRIBUTE_OVERRIDES.get(targetType.javaType());

        for (final Map.Entry<?, V> entry : item.entrySet()) {
            if (!(entry.getKey() instanceof final String name)) {
                throw new IllegalArgumentException("DynamoDB attribute names must be non-null strings");
            }

            String propName = overrides.isEmpty() ? name : overrides.getOrDefault(name, name);
            final V propValue = entry.getValue();
            PropInfo propInfo = jsonRead ? DottedPaths.property(entityInfo, propName) : entityInfo.getPropInfo(propName);

            if (propInfo == null) {
                final String fieldName = column2FieldNameMap.get(propName);
                if (fieldName != null) {
                    propName = fieldName;
                    propInfo = entityInfo.getPropInfo(propName);
                }
            }

            if (propInfo == null) {
                if (!jsonRead && propName.indexOf(SK._PERIOD) > 0) { //NOSONAR
                    // Resolve the path before decoding propValue so unmatched or read-only dotted attributes skip nested
                    // container decoding and match top-level unmatched/read-only behavior.
                    // When the root or any intermediate bean has swapped @Column or naming-policy overrides, resolve each
                    // segment through ATTRIBUTE_OVERRIDES so dotted paths obey the same precedence as top-level attributes.
                    List<PropInfo> chain = overrides.isEmpty() ? DottedPaths.resolve(entityInfo, propName) : List.of();
                    if (!overrides.isEmpty() || chain.isEmpty() || hasIntermediateAttributeOverrides(chain)) {
                        chain = resolveOverriddenDottedPath(entityInfo, propName);
                    }
                    if (DottedPaths.isWritable(entityInfo, chain)) {
                        if (usesBuilderIntermediates && builderIntermediates == null) {
                            builderIntermediates = new HashMap<>();
                        }

                        final PropInfo leaf = chain.getLast();
                        final V rawValue = propValue;
                        // A read-only null intermediate has no destination. Avoid decoding even malformed data there.
                        final Supplier<Object> value = () -> readPropertyValue(leaf, valueDecoder.apply(rawValue, leaf.jsonXmlType), context);

                        if (!DottedPaths.setLazy(entity, chain, value, builderIntermediates)) {
                            entityInfo.setPropValue(entity, canonicalDottedPath(chain), value.get(), true);
                        }
                    }
                }

                continue;
            }

            propInfo = ContainerTypes.boundedProperty(entityInfo, propInfo);
            // JSON reads skip every SERIALIZE_ONLY property; database mapping only skips properties without a write path.
            // isSkippedOnWrite covers getter-only properties and those an immutable bean is not built from (a record's helper
            // getter, or a property without a builder setter). Skip them before decoding, so that a stored value that does not
            // convert cannot fail the whole item for a value that is never used.
            if (propInfo.isSkippedOnWrite() || (jsonRead && propInfo.jsonXmlExpose == JsonXmlField.Direction.SERIALIZE_ONLY)) {
                continue;
            }

            final Type<?> propType = propInfo.jsonXmlType;
            final Object rawValue = valueDecoder.apply(propValue, propType);

            // Convert with the property's full Type: its raw class would put Strings in an Optional<Long> or Pair<Long, Long>
            // and lose enum codes. Native structures are traversed directly, which preserves binary leaves.
            if (jsonRead && rawValue instanceof String) {
                // readPropValue honors field/class date and number formats, enum codes, and explicit
                // property types. Raw-class conversion would lose these when bypassing the JSON codec.
                propInfo.setPropValue(entity, readNestedPropValue(entityInfo, propInfo, (String) rawValue));
            } else if (jsonRead && rawValue instanceof Boolean && (isScalarSlot(propType) || TypedJson.hasFormat(entityInfo, propInfo))) {
                // A BOOL value is JSON's boolean token. Read it with the property's codec even where a Boolean is assignable,
                // because a declared number or date format rejects a boolean. Non-scalar slots can declare a format too.
                propInfo.setPropValue(entity, readNestedBoolean(entityInfo, propInfo, (Boolean) rawValue));
            } else if (jsonRead && rawValue != null) {
                // A JSON bean reads its other native values with the rules of its nested values, so a value of another shape is
                // converted or rejected as the JSON reader did, instead of being stored as the wrong element type.
                propInfo.setPropValue(entity, convertContainerElement(rawValue, propType, context));
            } else if (!jsonRead && usesBuilderIntermediates) {
                // A dotted attribute later in the item must update the last complete value given to the builder.
                final Object value = readPropertyValue(propInfo, rawValue, context);
                builderIntermediates = DottedPaths.setDirect(entityInfo, entity, propInfo, value, builderIntermediates);
            } else {
                propInfo.setPropValue(entity, readPropertyValue(propInfo, rawValue, context));
            }
        }

        return entityInfo.finishBeanResult(entity);
    }

    /**
     * Converts a decoded value to the value assigned to a bean property by item and direct bean mapping (and to a {@code null}
     * value in JSON context), for a property named directly or by a dotted path.
     */
    private static Object readPropertyValue(final PropInfo propInfo, final Object rawValue, final MappingContext context) {
        final Type<?> propType = nativeType(propInfo.jsonXmlType);
        // Use propType.javaType() (the class of jsonXmlType) rather than propInfo.clazz (the class of propInfo.type) so one type
        // drives parameterized JSON text, assignability, enum codes, and scalar conversion. Both already honour
        // @JsonXmlField(type = ...); they differ only when the property also carries a different @Type (scope ALL or
        // SERIALIZATION), which propInfo.type prefers while jsonXmlType prefers the @JsonXmlField type.
        final Class<?> targetClass = propType.javaType();

        if (context == MappingContext.MAPPED_BEAN
                || isGenericWrapper(propType) && (rawValue != null || context == MappingContext.ITEM && targetClass == Holder.class)) {
            final Object converted = convertContainerElement(rawValue, propType, context);

            if (context == MappingContext.ITEM && rawValue instanceof String && wrappedBinary(converted) instanceof final ByteBuffer buffer) {
                // toItem writes an item's wrapped buffer back as binary from its readable bytes. Base64 text decodes to a buffer
                // positioned after its bytes, so flip it as for a bare ByteBuffer; otherwise a read-modify-write stores an empty value.
                buffer.flip();
            }

            return converted;
        } else if ((rawValue instanceof Collection && (propType.isCollection() || propType.isObjectArray())) || (rawValue instanceof Map && propType.isMap())) {
            return convertNativeContainer(rawValue, propType, context);
        } else if (rawValue instanceof String && !targetClass.isInstance(rawValue) && isParameterizedValueType(propType)) {
            // Text for a parameterized type, or for an array of one, is read with the complete type. Raw-class conversion
            // parsed "[1, 2]" into a Pair<Long, Long> or an Optional<Long>[] with Integer contents.
            return readJsonText((String) rawValue, propType);
        } else if (rawValue != null && !(rawValue instanceof String) && isItemShapeMismatch(rawValue, propType)) {
            // A native value of another shape for a typed container, an object array, or another parameterized type (an M
            // attribute for a List<Long>, a BOOL or B attribute for a Long[]): raw-class conversion would store it unconverted.
            return convertMismatchedValue(rawValue, propType, context);
        } else if (rawValue instanceof NativeBean<?> || rawValue instanceof Map && propType.isBean()) {
            return convertContainerElement(rawValue, propType, context);
        } else if (rawValue == null || targetClass.isAssignableFrom(rawValue.getClass())) {
            return rawValue;
        } else if (rawValue instanceof String && targetClass.isEnum()) {
            // Use the property's enum representation: a CODE enum accepts both the constant names that toItem
            // writes and numeric codes, instead of the raw enum class reading a numeric code as an ordinal.
            return propType.valueOf((String) rawValue);
        } else {
            return convertValue(rawValue, targetClass);
        }
    }

    /**
     * Returns whether {@code entity}, the result of {@link BeanInfo#createBeanResult()}, is the builder of an immutable bean
     * that requires a per-row map of first intermediates when {@link DottedPaths#setLazy(Object, List, Supplier, Map)} writes
     * dotted paths (as opposed to a mutable bean or the constructor arguments {@code Object[]} of a record).
     */
    private static boolean needsBuilderIntermediates(final BeanInfo entityInfo, final Object entity) {
        return entityInfo.isImmutable && !(entity instanceof Object[]);
    }

    private static boolean hasIntermediateAttributeOverrides(final List<PropInfo> chain) {
        for (int i = 0, last = chain.size() - 1; i < last; i++) {
            final PropInfo prop = chain.get(i);
            final Type<?> child = prop.type.isCollection() ? ContainerTypes.element(prop.type) : prop.type;
            if (!ATTRIBUTE_OVERRIDES.get(child.javaType()).isEmpty()) {
                return true;
            }
        }
        return false;
    }

    private static List<PropInfo> resolveOverriddenDottedPath(final BeanInfo entityInfo, final String name) {
        BeanInfo owner = entityInfo;
        List<PropInfo> path = null;
        int start = 0;

        for (int end = name.indexOf(SK._PERIOD); end >= 0; end = name.indexOf(SK._PERIOD, start)) {
            if (end == start) {
                return List.of();
            }
            final PropInfo prop = resolveItemSegment(owner, name.substring(start, end));
            if (prop == null) {
                return List.of();
            }
            final Type<?> child = prop.type.isCollection() ? ContainerTypes.element(prop.type) : prop.type;
            if (!Beans.isBeanClass(child.javaType())) {
                return List.of();
            }
            owner = ContainerTypes.beanInfo(child);
            if (path == null) {
                path = new ArrayList<>(4);
            }
            path.add(prop);
            start = end + 1;
        }

        if (path == null || start == name.length()) {
            return List.of();
        }
        final PropInfo leaf = resolveItemSegment(owner, name.substring(start));
        if (leaf == null) {
            return List.of();
        }
        path.add(leaf);
        return path;
    }

    private static String canonicalDottedPath(final List<PropInfo> chain) {
        final StringBuilder sb = new StringBuilder();
        for (int i = 0, len = chain.size(); i < len; i++) {
            if (i > 0) {
                sb.append(SK._PERIOD);
            }
            sb.append(chain.get(i).name);
        }
        return sb.toString();
    }

    private static PropInfo resolveItemSegment(final BeanInfo owner, final String segment) {
        final Map<String, String> segmentOverrides = ATTRIBUTE_OVERRIDES.get(owner.clazz);
        final String mapped = segmentOverrides.isEmpty() ? segment : segmentOverrides.getOrDefault(segment, segment);
        PropInfo prop = owner.getPropInfo(mapped);
        if (prop == null) {
            final String fieldName = QueryUtil.columnToPropNameMap(owner.clazz).get(mapped);
            if (fieldName != null) {
                prop = owner.getPropInfo(fieldName);
            }
        }
        return prop == null ? null : ContainerTypes.boundedProperty(owner, prop);
    }

    /**
     * Reads a nested property with the scalar and wrapper rules shared by the JSON adapters.
     *
     * @param beanInfo metadata for the bean declaring the property
     * @param propInfo the property's type and formatting rules
     * @param value the text to decode, possibly {@code null}
     * @return the value to assign to the property
     */
    protected static Object readNestedPropValue(final BeanInfo beanInfo, final PropInfo propInfo, final String value) {
        final Type<?> type = propInfo.jsonXmlType;
        // Check property formats first so @JsonXmlField date/number formats are not bypassed on non-finite wrappers,
        // and use stored JSON reading for unformatted formatted-JSON types so key precision (1.0 vs 1.00) and [NaN] survive.
        if (value != null && !TypedJson.hasFormat(beanInfo, propInfo) && (isStoredNonFiniteWrapper(value, type) || needsFormattedJsonRead(type))) {
            return readJsonText(value, type);
        }

        return TypedJson.readProperty(beanInfo, propInfo, value);
    }

    /** Checks whether JSON conversion needs the original token text. */
    private static boolean needsFormattedJsonRead(final Type<?> type) {
        return TypedJson.requiresTypedRead(type);
    }

    /**
     * Reads stored JSON using the full declared type, preserving numeric precision in map keys and set members.
     *
     * @param value JSON text from a string attribute
     * @param targetType the requested type, including generic arguments
     * @return the decoded value
     */
    protected static Object readJsonText(final String value, final Type<?> targetType) {
        // The S writer uses the Abacus codec, whose map keys and set members can differ by scale.
        return TypedJson.readStored(value, targetType);
    }

    /**
     * Converts an array of alternating property names and values into an ordered
     * {@link Map} suitable for use as a property bag.
     *
     * <p>The input array is interpreted as alternating key-value pairs in the form
     * {@code [name1, value1, name2, value2, ...]}. Each name element must be a
     * non-empty {@link String}; a non-String, {@code null} or empty name causes an
     * {@link IllegalArgumentException} to be thrown (the names become DynamoDB
     * attribute names, which must not be empty). The corresponding value is
     * stored as-is. The returned map is a {@link LinkedHashMap}, so iteration
     * order matches the order of the pairs in the input array. If a name occurs
     * more than once, the later value overwrites the earlier one (but the original
     * insertion position is retained).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Typical: alternating name/value pairs, iteration order preserved.
     * Map<String, Object> p = DynamoDBExecutorBase.asProps(new Object[] { "name", "Alice", "age", 30 });
     * // returns {name=Alice, age=30} (a LinkedHashMap)
     *
     * // Negative: a non-String name is rejected.
     * DynamoDBExecutorBase.asProps(new Object[] { 100, "hundred" });
     * // throws IllegalArgumentException
     *
     * // Negative: an empty name is rejected.
     * DynamoDBExecutorBase.asProps(new Object[] { "", "blank" });
     * // throws IllegalArgumentException
     *
     * // Duplicate name: later value overwrites, original position retained.
     * Map<String, Object> r = DynamoDBExecutorBase.asProps(new Object[] { "z", 1, "a", 2, "z", 3 });
     * // returns {z=3, a=2}
     *
     * // Edge: null array yields an empty map (not null).
     * Map<String, Object> s = DynamoDBExecutorBase.asProps(null);
     * // returns {} (an empty LinkedHashMap)
     *
     * // Edge: empty array yields an empty map.
     * Map<String, Object> t = DynamoDBExecutorBase.asProps(new Object[0]);
     * // returns {}
     *
     * // Edge: a null value is allowed and preserved.
     * Map<String, Object> u = DynamoDBExecutorBase.asProps(new Object[] { "key", null });
     * // returns {key=null}
     *
     * // Negative: odd-length array is rejected.
     * DynamoDBExecutorBase.asProps(new Object[] { "name", "Alice", "age" });
     * // throws IllegalArgumentException
     * }</pre>
     *
     * @param propNameAndValues an even-length array of alternating property names
     *                          and values; may be {@code null}
     * @return a new {@link LinkedHashMap} containing the supplied pairs in order;
     *         an empty map if {@code propNameAndValues} is {@code null}
     * @throws IllegalArgumentException if {@code propNameAndValues} has an odd length,
     *         or if any property name is not a {@link String} or is empty
     */
    public static Map<String, Object> asProps(final Object[] propNameAndValues) throws IllegalArgumentException {
        if (propNameAndValues == null) {
            return new LinkedHashMap<>(); // NOSONAR
        }

        if ((propNameAndValues.length % 2) != 0) {
            throw new IllegalArgumentException("The length of property name/value array must be even: " + propNameAndValues.length);
        }

        final Map<String, Object> props = LinkedHashMap.newLinkedHashMap(propNameAndValues.length / 2);

        for (int i = 0, len = propNameAndValues.length; i < len; i += 2) {
            if (!(propNameAndValues[i] instanceof final String name)) {
                throw new IllegalArgumentException("Parameters must be property name-value pairs whose names are Strings, but found "
                        + (propNameAndValues[i] == null ? "null" : propNameAndValues[i].getClass().getName()) + " at index " + i);
            }

            // The names become DynamoDB attribute names (toItem/toUpdateItem of an Object[]), which DynamoDB rejects when empty;
            // asItem/asUpdateItem reject an empty name locally too.
            if (name.isEmpty()) {
                throw new IllegalArgumentException("Property name must not be empty, but found an empty name at index " + i);
            }

            props.put(name, propNameAndValues[i + 1]);
        }

        return props;
    }

    /**
     * Reads a BOOL value for a bean in JSON context as the JSON reader reads a boolean token: a property format
     * parses (and rejects) its text, and property types other than {@code Boolean}'s supertypes read that text.
     * Slots declared as a supertype of {@code Boolean}, such as {@code Object}, keep the Boolean value.
     */
    private static Object readNestedBoolean(final BeanInfo beanInfo, final PropInfo propInfo, final Boolean value) {
        final String text = value.toString();
        final Class<?> targetClass = propInfo.jsonXmlType.javaType();

        if (Boolean.class.equals(targetClass) || !targetClass.isAssignableFrom(Boolean.class)) {
            return readNestedPropValue(beanInfo, propInfo, text);
        }

        // Without a format, a supertype slot reads the text back unchanged; any other result or failure comes from a format.
        final Object formatted = propInfo.readPropValue(text);
        return text.equals(formatted) ? value : formatted;
    }

    /**
     * Returns whether the type holds a single value: not a collection, map, array, bean, or supported generic wrapper.
     */
    private static boolean isScalarSlot(final Type<?> type) {
        return !type.isCollection() && !type.isMap() && !type.isArray() && !type.isBean() && !isGenericWrapper(type);
    }

    /**
     * Returns whether text for the type must be read with its complete type: a parameterized type other than an array,
     * or an object array whose element type is parameterized (such as {@code Optional<Long>[]}).
     */
    private static boolean isParameterizedValueType(final Type<?> type) {
        // Abacus reports every array type, including byte[], as parameterized by its element type.
        return type.isObjectArray() ? type.elementType().isParameterizedType() && !type.elementType().isArray() : type.isParameterizedType() && !type.isArray();
    }

    /**
     * Returns whether a non-text native item value has another shape than its declared type: any value for an object array,
     * a typed collection, or a typed map (matching collections and maps were converted before), or a value that is not an
     * instance of another parameterized type. Wrappers, beans, and Object-element containers are converted elsewhere.
     */
    private static boolean isItemShapeMismatch(final Object value, final Type<?> type) {
        if (type.isObjectArray()) {
            return true;
        } else if (type.isCollection() || type.isMap()) {
            return isElementConversionNeeded(type);
        } else if (type.isArray() || !type.isParameterizedType() || isGenericWrapper(type) || type.isBean()) {
            return false;
        }

        return !type.javaType().isInstance(value) && !acceptsBinaryValue(value, type);
    }

    /**
     * Returns whether a non-text native value read with JSON rules does not fit its declared type: a binary value for a
     * container, an object array, a bean, or another parameterized type that a ByteBuffer cannot be, or any other value that
     * is not an instance of the type.
     */
    private static boolean isJsonShapeMismatch(final Object value, final Type<?> type) {
        if (value instanceof ByteBuffer || value instanceof byte[]) {
            return type.isCollection() || type.isMap() || type.isObjectArray() || type.isBean()
                    || type.isParameterizedType() && !type.isArray() && !acceptsBinaryValue(value, type);
        }

        return !type.javaType().isInstance(value);
    }

    /**
     * Returns whether a binary value can be held as-is or as a ByteBuffer by a declared type such as {@code Comparable<?>}:
     * {@code convertValue} keeps or wraps it, as for an untyped slot.
     */
    private static boolean acceptsBinaryValue(final Object value, final Type<?> type) {
        return (value instanceof ByteBuffer || value instanceof byte[])
                && (type.javaType().isInstance(value) || type.javaType().isAssignableFrom(ByteBuffer.class));
    }

    /**
     * Returns whether the type is a parameterized JDK or Abacus {@code Optional}, Abacus {@code Nullable}, or {@link Holder}.
     */
    private static boolean isGenericWrapper(final Type<?> type) {
        return TypedJson.isGenericWrapper(type);
    }

    /**
     * Returns whether the type is exactly {@link Number}, possibly enclosed in supported generic wrappers.
     * Concrete number subclasses retain their own type codecs.
     */
    private static boolean needsNumberInference(final Type<?> type) {
        return TypedJson.needsNumberInference(type);
    }

    /**
     * Reads non-null scalar text as {@link Number}, or a supported wrapper chain ending in {@code Number},
     * using the JSON reader's numeric inference and empty/null-like text handling. The text of an abacus
     * {@code Fraction} ({@code "3/4"}) reads as that {@code Fraction}, inside the wrappers for a wrapper chain.
     */
    private static Object readJsonScalar(final String value, final Type<?> targetType) {
        return TypedJson.read(value, targetType);
    }

    /**
     * Returns the ByteBuffer or byte array held, at any nesting depth, by present JDK or Abacus {@code Optional}, Abacus
     * {@code Nullable}, or {@link Holder} wrappers, or {@code null} if {@code value} is not such a wrapper or holds no binary value.
     *
     * @throws IllegalArgumentException if the wrappers form a cycle
     */
    private static Object wrappedBinary(final Object value) {
        final Object content = ValueWrappers.unwrap(value);
        return content != value && (content instanceof ByteBuffer || content instanceof byte[]) ? content : null;
    }

    /**
     * Returns a decoded SDK value as its requested type. A null class token retains the untyped SDK representation.
     *
     * @param <T> requested type
     * @param value decoded attribute
     * @param targetClass requested class, or null for an untyped read
     * @return the value, converted only when needed
     */
    protected static <T> T attributeValue(final Object value, final Class<T> targetClass) {
        if (targetClass == null) {
            // A null token requests the untyped representation. No runtime class is available for T.
            @SuppressWarnings("unchecked")
            final T raw = (T) value;
            return raw;
        }

        if (value == null) {
            return N.defaultValueOf(targetClass);
        }

        if (value instanceof final NativeBean<?> bean) {
            return targetClass.cast(bean.read(N.typeOf(targetClass), MappingContext.ITEM));
        }

        return targetClass.isInstance(value) ? targetClass.cast(value) : castDecoded(convertValue(value, targetClass), targetClass);
    }

    private static <T> T castDecoded(final Object value, final Class<T> targetClass) {
        // int.class has type Class<Integer> but rejects an Integer in Class.cast. Never wrap an array token.
        @SuppressWarnings("unchecked")
        final Class<T> expected = targetClass.isPrimitive() ? (Class<T>) ClassUtil.wrap(targetClass) : targetClass;
        return expected.cast(value);
    }

    /**
     * Converts a decoded value to the requested Java type.
     *
     * <p>The two AWS SDKs expose binary attributes differently: SDK v1 decodes a {@code B} attribute as a
     * {@link ByteBuffer}, while SDK v2 decodes it as a {@code byte[]}. Both representations are handled here so
     * that the executors share one set of conversion rules: a buffer for a type that cannot hold it converts from its
     * readable bytes, as a {@code byte[]} does (see {@link #readableBytesOfBuffer(Object, Class)}).</p>
     *
     * @throws RuntimeException if the value cannot be converted to the requested Java type, or the target bean or container cannot be constructed or
     *         populated
     */
    static Object convertValue(final Object value, final Class<?> targetClass) throws RuntimeException {
        // A raw collection component of an array row receives the S attribute as one
        // member. Only a declared element binding can call for typed JSON decoding.
        if (value instanceof String && Collection.class.isAssignableFrom(targetClass) && ContainerTypes.boundArguments(targetClass).isEmpty()) {
            final Collection<Object> result = RowContainers.newSizedCollection(targetClass, 1);
            result.add(value);
            return RowContainers.finish(result, targetClass);
        }
        if (value instanceof String && needsFormattedJsonRead(N.typeOf(targetClass))) {
            return readJsonText((String) value, N.typeOf(targetClass));
        }

        // A column in a typed array row may itself be a list. Convert its elements with the same
        // binary rules as bean properties, so read-mode SDK buffers never pass through a text codec.
        if (value instanceof Collection<?> && targetClass.isArray() && !targetClass.getComponentType().isPrimitive()) {
            return convertNativeContainer(value, N.typeOf(targetClass), MappingContext.ITEM);
        }
        if (value != null && !(value instanceof String) && RowContainers.needsCollectionFactory(targetClass)) {
            final Type<?> target = N.typeOf(targetClass);
            return value instanceof Collection<?> ? convertNativeContainer(value, target, MappingContext.ITEM)
                    : convertMismatchedValue(value, target, MappingContext.ITEM);
        }
        if (value instanceof Map<?, ?> && RowContainers.needsMapFactory(targetClass)) {
            return convertNativeContainer(value, N.typeOf(targetClass), MappingContext.ITEM);
        }

        // An array row can request a collection or map as its component class. Such a class may already
        // fix the element type (Amounts extends ArrayList<Number>) without any type arguments at the call site.
        if (value != null && !(value instanceof String) && (Collection.class.isAssignableFrom(targetClass) || Map.class.isAssignableFrom(targetClass))
                && !ContainerTypes.boundArguments(targetClass).isEmpty()) {
            final Type<?> target = N.typeOf(targetClass);
            if (isElementConversionNeeded(target)) {
                return value instanceof Collection && target.isCollection() || value instanceof Map && target.isMap()
                        ? convertNativeContainer(value, target, MappingContext.ITEM)
                        : convertMismatchedValue(value, target, MappingContext.ITEM);
            }
        }

        // A binary value is one element of an untyped collection or array, but N.convert spreads a byte[] into Byte elements
        // (and reads it as Base64 text for a ByteBuffer[]).
        if ((value instanceof ByteBuffer || value instanceof byte[]) && (Collection.class.isAssignableFrom(targetClass) || targetClass == Object[].class
                || targetClass == ByteBuffer[].class || targetClass == byte[][].class)) {
            return convertMismatchedValue(value, N.typeOf(targetClass), MappingContext.ITEM);
        }

        // SDK v2 hands out a byte[] for a B attribute. abacus-common's ByteBufferType uses a write-mode convention
        // (content in [0, position)), so N.convert(byte[], ByteBuffer.class) returns a buffer whose position == limit:
        // it reads as EMPTY under the NIO read convention used by the SDK and by toAttributeValue. Wrap the bytes
        // instead, yielding a read-mode buffer (position 0) like the v1 executor, which hands out getB() as-is.
        if (value instanceof byte[] && !targetClass.isInstance(value) && targetClass.isAssignableFrom(ByteBuffer.class)) {
            return ByteBuffer.wrap((byte[]) value);
        }

        // N.convert(ByteBuffer, byte[].class) returns null (abacus-common has no ByteBuffer -> byte[] conversion),
        // which would silently drop a native B attribute read into a byte[] property or byte[] target. Copy the
        // remaining bytes without changing the attribute's position.
        if (value instanceof ByteBuffer && targetClass == byte[].class) {
            return readableBytesOfBuffer(value, targetClass);
        }

        if (value instanceof String && targetClass == ByteBuffer.class) {
            // ByteBufferType decodes Base64 text into a buffer positioned after the decoded bytes. Flip it so
            // the bytes are readable from position zero, like the buffers decoded from binary attributes.
            final ByteBuffer buffer = N.convert(value, ByteBuffer.class);
            return buffer == null ? null : buffer.flip();
        }

        if (targetClass == Number.class && !(value instanceof Number)) {
            return toNumber(value);
        }

        // toAttributeValue writes an object array as its JSON text (an S attribute), but N.convert(String, X[].class) wraps the
        // whole text as ONE element whenever String is assignable to the component type (String[], CharSequence[], Object[]):
        // ["a", "b"] came back as {"[\"a\", \"b\"]"}. Parse JSON-array text with the array Type's codec (the inverse of stringOf);
        // any other string keeps the N.convert behavior. isJsonArrayText only checks the brackets, so plain text such as
        // "[a] and [b]" fails to parse: it falls back to N.convert instead of failing the whole item.
        if (value instanceof String && targetClass.isArray() && targetClass.getComponentType().isAssignableFrom(String.class)
                && isJsonArrayText((String) value)) {
            try {
                return N.typeOf(targetClass).valueOf((String) value);
            } catch (final ParsingException e) {
                // not JSON-array text after all: fall through to the lenient N.convert below
            }
        }

        return N.convert(readableBytesOfBuffer(value, targetClass), targetClass);
    }

    /**
     * Returns the readable bytes of an SDK v1 {@link ByteBuffer} that is converted to a type which cannot hold the buffer, so it
     * converts as the {@code byte[]} that SDK v2 hands out for the same {@code B} attribute; returns {@code value} unchanged for
     * any other value, and for a target that can hold the buffer: its own type or a supertype, a collection, or an object array
     * whose elements can be the buffer (these receive the buffer as is, or as their single element).
     *
     * <p>abacus-common converts a ByteBuffer to another scalar, bean, map or typed-array type only through its write-mode text
     * form, which is empty for the read-mode buffer of a {@code B} attribute: a String became {@code ""}, and a number, date,
     * UUID, enum, bean, map or typed array {@code null} (a primitive its default), silently losing the attribute that SDK v2
     * converts from its bytes (failing, for example, for a number, and keeping the bytes' text {@code "[1, 2, 3]"} for a
     * String).</p>
     *
     * <p>A raw {@code Optional}, {@code Nullable} or {@code Holder} class (or one with an {@code Object} element) is the
     * exception on the abacus-common side: it is not converted through text but holds the value it is given as is (a
     * {@code Boolean}, a {@code List}, a {@code Map}, a {@code byte[]}). The buffer is still copied to its readable bytes for
     * such a target, although the wrapper could hold the buffer: a raw wrapper row class
     * ({@code toValue}/{@code toList}/{@code getItem} with {@code Optional.class}, for example) then holds a {@code byte[]}
     * for a {@code B} attribute with both SDKs, instead of a {@code ByteBuffer} with SDK v1 and a {@code byte[]} with SDK v2.
     * (A wrapper declared as a bean property does not come through here for a {@code B} attribute of an item: it keeps the
     * SDK's own value, a {@code ByteBuffer} with SDK v1.)</p>
     *
     * <p>A decoded list or map ({@code BS}, {@code L} or {@code M}) that is converted through its text, to a scalar or an array, is
     * copied with every buffer in it, at any depth, replaced by its readable bytes: a {@code String} read from a {@code BS}
     * attribute became {@code ["", ""]}. A target that can hold the list or map, such as {@code Object[]} or a raw wrapper class,
     * receives it as is, with the SDK's buffers.</p>
     *
     * @param value the decoded value
     * @param targetClass the class the value is converted to
     * @return a copy of the buffer's remaining bytes, a copy of the list or map that holds such copies instead of buffers, or
     *         {@code value}; no buffer's position is changed
     */
    protected static Object readableBytesOfBuffer(final Object value, final Class<?> targetClass) {
        if (value instanceof Collection<?> || value instanceof Map<?, ?>) {
            return isConvertedThroughText(value, targetClass) ? readableBytesOfNestedBuffers(value) : value;
        }

        if (!(value instanceof final ByteBuffer buffer) || targetClass.isInstance(value) || Collection.class.isAssignableFrom(targetClass)
                || (targetClass.isArray() && targetClass.getComponentType().isAssignableFrom(ByteBuffer.class))) {
            return value;
        }

        final byte[] bytes = new byte[buffer.remaining()];
        buffer.get(buffer.position(), bytes);
        return bytes;
    }

    /**
     * Returns whether {@code N.convert} reads a decoded list or map as the target class through its text: an array whose elements
     * cannot be the list or map, or a scalar that cannot hold it.
     */
    private static boolean isConvertedThroughText(final Object container, final Class<?> targetClass) {
        if (targetClass.isArray()) {
            return !targetClass.getComponentType().isInstance(container);
        }

        // A raw wrapper such as Optional.class is a scalar type to abacus-common, but it holds the list or map as is.
        return !targetClass.isInstance(container) && !ValueWrappers.isObjectWrapperClass(targetClass) && isScalarSlot(N.typeOf(targetClass));
    }

    /**
     * Copies a decoded list or map, replacing every {@link ByteBuffer} in it by its readable bytes, for a conversion that writes
     * the value as text. Any other value is returned as is.
     */
    private static Object readableBytesOfNestedBuffers(final Object value) {
        if (value instanceof final Collection<?> values) {
            final List<Object> result = new ArrayList<>(values.size());
            for (final Object element : values) {
                result.add(readableBytesOfNestedBuffers(element));
            }
            return result;
        } else if (value instanceof final Map<?, ?> map) {
            final Map<Object, Object> result = N.newLinkedHashMap(map.size());
            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                result.put(entry.getKey(), readableBytesOfNestedBuffers(entry.getValue()));
            }
            return result;
        }

        return readableBytesOfBuffer(value, byte[].class);
    }

    /**
     * Reads a decoded value as {@link Number}. Number is abstract and has no String factory, so {@code N.convert} rejected every
     * value with {@link UnsupportedOperationException}: text uses JSON numeric inference, as nested Number properties do, and
     * other values fail as the JSON reader rejects them. A decimal that the inferred {@code Double} does not represent exactly
     * becomes a {@link java.math.BigDecimal}, so a DynamoDB number of up to 38 digits reads and writes back unchanged. Text in
     * the form an abacus {@link Fraction} is written in ({@code "3/4"}, which {@code toAttributeValue} stores as {@code S}) reads
     * back as that {@code Fraction}.
     *
     * @throws NumberFormatException if the value is not a number
     * @throws IllegalArgumentException if the value is binary
     */
    static Number toNumber(final Object value) {
        if (value instanceof ByteBuffer || value instanceof byte[]) {
            throw new IllegalArgumentException("Cannot convert a binary value to " + Number.class.getName());
        }

        if (!(value instanceof final String text)) {
            return N.fromJson(N.toJson(value), Number.class);
        }

        return (Number) TypedJson.read(text, N.typeOf(Number.class));
    }

    /**
     * Checks only the outer delimiters of a possible JSON array. The caller must still parse its contents.
     *
     * @param text the non-null string attribute
     * @return {@code true} if the stripped text begins with {@code [} and ends with {@code ]}
     */
    protected static boolean isJsonArrayText(final String text) {
        final String trimmed = text.strip();

        return trimmed.length() >= 2 && trimmed.charAt(0) == '[' && trimmed.charAt(trimmed.length() - 1) == ']';
    }

    /**
     * Checks a number's rendered form so mutable and atomic numbers follow the same rule as floating-point values.
     *
     * @param text the rendered number, possibly {@code null}
     * @return {@code true} for exactly {@code NaN}, {@code Infinity} or {@code -Infinity}
     */
    protected static boolean isNonFiniteNumberText(final String text) {
        return NumberText.isNonFiniteLiteral(text);
    }

    /**
     * Exposes a key's scalar for validation, including a primitive optional inside another wrapper.
     * Keep the original value for encoding so existing wrapped numbers retain their string key type.
     *
     * @param value a proposed partition or sort key
     * @return the unwrapped value, or {@code null} for an empty wrapper
     */
    protected static Object unwrapKey(final Object value) {
        final Object content = ValueWrappers.unwrap(value);
        if (content instanceof String || content instanceof Number) {
            return content;
        }
        final Object primitive = ValueWrappers.primitiveOptionalValue(content);
        return primitive == ValueWrappers.NOT_A_WRAPPER ? content : primitive;
    }

    /**
     * Checks an N attribute before the SDK decoder erases the distinction between S and N.
     * Reject signed and whitespace-padded non-finite literals accepted by Java's floating-point
     * parsers, including inside native lists, maps and number sets. Keep S and SS text unchanged.
     *
     * @param text the SDK's decimal text
     * @return the original text, without narrowing or allocating a number
     * @throws NumberFormatException for a non-finite literal
     */
    protected static String nativeNumber(final String text) {
        final String literal = text == null ? "" : text.trim();
        if (isNonFiniteNumberText(literal) || "+Infinity".equals(literal) || "+NaN".equals(literal) || "-NaN".equals(literal)) {
            throw new NumberFormatException("DynamoDB numbers must be finite: " + text);
        }
        return text;
    }

    /**
     * Copies a number set for a typed read, checking each member in the same pass.
     *
     * @param numbers the SDK's {@code NS} payload
     * @return a mutable list of the original strings in encounter order
     * @throws NumberFormatException if a member is a non-finite literal
     */
    protected static List<String> nativeNumberSet(final List<String> numbers) {
        final List<String> result = new ArrayList<>(numbers.size());
        for (final String text : numbers) {
            result.add(nativeNumber(text));
        }
        return result;
    }

    // Typed reads have already excluded N and NS at every SDK level. An S or SS spelling
    // can be the text written by a Number wrapper, including inside another native container.
    private static boolean isStoredNonFiniteWrapper(final String text, final Type<?> type) {
        return isNonFiniteNumberText(text) && isGenericWrapper(type) && needsNumberInference(type);
    }

    /**
     * Returns whether {@code text} is a decimal number literal, the syntax of {@code BigDecimal(String)} with ASCII digits: an
     * optional sign, digits with at most one decimal point (at least one digit in all), and an optional exponent ({@code e} or
     * {@code E}, an optional sign, at least one digit), with nothing before or after it. The {@code toAttributeValue} methods
     * write the text of a number type as a DynamoDB {@code N} value only when it is such a literal; any other text, such as
     * abacus {@code Fraction}'s {@code "3/4"}, is not a DynamoDB number.
     *
     * @param text the text of a number; may be {@code null}
     * @return {@code true} if {@code text} is a decimal number literal, {@code false} otherwise or for {@code null}
     */
    protected static boolean isDecimalNumberText(final String text) {
        return NumberText.isDecimalLiteral(text);
    }

    /**
     * Checks the row type of {@code query(QueryRequest, Class)} before any request is sent. The executors build that Dataset
     * from {@code Map} rows or bean rows only; an array, collection or single-value row type cannot become a Dataset (it has
     * no column names), so it is rejected here instead of after every page has been read and paid for.
     *
     * @param targetClass the requested row type; {@code null} passes (whether {@code null} is allowed is the caller's rule)
     * @throws IllegalArgumentException if {@code targetClass} is not {@code null} and is neither a {@link Map} type nor a bean class
     */
    protected static void checkDatasetRowType(final Class<?> targetClass) throws IllegalArgumentException {
        checkDatasetRowType(targetClass, null);
    }

    // SDK v1's AttributeValue has bean accessors but rowMapper treats it as a single column.
    // Check that exception here without introducing a dependency on SDK v1 for the v2 executors.
    static void checkDatasetRowType(final Class<?> targetClass, final Class<?> attributeType) throws IllegalArgumentException {
        // Map first: an @Entity-annotated Map subclass takes the Map path of query(QueryRequest, Class). Otherwise the rows
        // reach N.newDataset(Collection), which accepts only Map or bean rows; Type.isBean() is the test the row mappers use to
        // produce bean rows, so every other type would fail there once an item is returned (or, for a single-value type, at
        // the first item that does not have exactly one attribute).
        if (targetClass != null && (targetClass == attributeType || !Map.class.isAssignableFrom(targetClass) && !N.typeOf(targetClass).isBean())) {
            throw new IllegalArgumentException("Unsupported row type: " + ClassUtil.getCanonicalClassName(targetClass)
                    + ". query(QueryRequest, Class) builds a Dataset only from a Map type or a bean class; use list(QueryRequest, Class) for other row types");
        }
    }

    /**
     * SDK-specific decoders for raw rows, scalar targets and properties with complete generic declarations.
     * The property decoder preserves native SDK values before the ordinary Java conversions run.
     *
     * @param <V> the SDK's attribute-value type
     * @param attributeType the SDK class treated as a scalar even when it has bean accessors, or {@code null} for no special case
     * @param raw decoder for untyped map and collection rows
     * @param typed decoder for scalar rows and array components
     * @param property decoder for a property's complete declared type, or {@code null} to use {@code typed} with {@code Object.class}
     */
    protected record ItemDecoder<V>(Class<V> attributeType, Function<V, ?> raw, BiFunction<V, Class<?>, Object> typed,
            BiFunction<V, Type<?>, Object> property) {
        /**
         * Supplies a default property decoder when only class-based conversion is available.
         *
         * @param attributeType the native SDK scalar class, if known
         * @param raw decoder for untyped rows
         * @param typed decoder for class-based targets
         * @param property optional decoder for generic targets
         * @throws IllegalArgumentException if {@code typed} is {@code null}
         */
        public ItemDecoder {
            N.checkArgNotNull(typed, "typed");
            if (property == null) {
                property = (value, type) -> typed.apply(value, Object.class);
            }
        }

        /**
         * Maps an item to a bean, decoding only attributes that have a writable destination.
         *
         * @param <T> the bean type
         * @param item the returned attributes, or {@code null} for a missing item
         * @param targetType the bean declaration, including any generic arguments
         * @return the populated bean or {@code null} for a missing item
         */
        public <T> T toEntity(final Map<String, V> item, final Type<T> targetType) {
            return readBean(item, targetType, property, MappingContext.ITEM);
        }
    }

    /**
     * Resolves the type the SDK decoder should supply. The mapping step uses the original
     * declaration to restore optional and holder wrappers after decoding.
     *
     * @param type the declared type, possibly wrapped or unknown
     * @return the unwrapped native target, or {@code null} for an unknown or unconstrained target
     */
    protected static Type<?> attributeTarget(Type<?> type) {
        if (type == null) {
            return null;
        }
        while (isGenericWrapper(type)) {
            type = type.parameterTypes().getFirst();
        }
        return type.javaType() == Object.class ? null : nativeType(type);
    }

    /**
     * Resolves one level of a native container. A collection subclass may itself be its element type.
     *
     * @param target the container declaration, or {@code null} if unknown
     * @param map whether to resolve a map value instead of a collection or object-array element
     * @return the unwrapped element type, or {@code null} for an unconstrained element or a different container shape
     */
    protected static Type<?> attributeElement(final Type<?> target, final boolean map) {
        return target != null && (map ? target.isMap() : target.isCollection() || target.isObjectArray()) ? attributeTarget(ContainerTypes.element(target))
                : null;
    }

    /**
     * Checks whether a single {@code M} attribute needs the same decoding as a member of an explicit {@code L}.
     * This decision must precede conversion to ordinary Java values to preserve the SDK types.
     *
     * @param element the unwrapped element declaration
     * @return {@code true} for a map, bean, collection or object array
     * @throws IllegalArgumentException if singleton conversion would recurse indefinitely
     */
    protected static boolean isSingletonMapTarget(final Type<?> element) {
        if (element.isCollection() || element.isObjectArray()) {
            TypedJson.checkSingletonTarget(element);
            return true;
        }
        return element.isMap() || element.isBean();
    }

    /**
     * Follows the declared elements and map values of nested containers to identify the stored scalar type.
     * A bound subclass may refer back to itself with an expanding type argument.
     *
     * @param type the unwrapped declaration of the stored value, possibly {@code null}
     * @return the innermost value class, or {@code Object.class} for an unknown or recursive declaration
     */
    protected static Class<?> storedElementClass(Type<?> type) {
        Map<Class<?>, Type<?>> expanded = null;
        while (type != null && (type.isCollection() || type.isMap() || type.isObjectArray())) {
            final Type<?> element = attributeTarget(ContainerTypes.element(type));
            // A reordered map can simply forward V, possibly through a wrapper. Descending to
            // that argument is finite even when V's inherited element introduces the same map.
            if (element != null && !type.isObjectArray() && !type.parameterTypes().contains(element) && ContainerTypes.hasAdjustedArguments(type)) {
                if (expanded == null) {
                    expanded = new HashMap<>();
                }
                // An inherited element can introduce a new binding on every step, as in
                // Tree<T> extending List<Tree<List<T>>>. Only allow a repetition that shrinks.
                final Type<?> previous = expanded.put(type.javaType(), type);
                if (previous != null && !TypedJson.containsArgument(previous, type)) {
                    return Object.class;
                }
            }
            type = element;
        }
        return type == null ? Object.class : type.javaType();
    }

    /**
     * Reads a container of SDK attribute values stored as JSON. For a sequence of attributes,
     * an ordinary string such as {@code "[1,2]"} is one attribute. An array of tagged objects
     * or nulls, including an empty array, represents a sequence.
     *
     * @param text the string payload
     * @param original the SDK attribute that carried the text
     * @param type the requested container type
     * @param decode decoder for a tagged attribute
     * @return a list or map containing SDK values for subsequent typed conversion
     */
    protected static Object storedAttributes(final String text, final Object original, final Type<?> type, final Function<StoredJson, ?> decode) {
        if (!type.isMap() && attributeElement(type, false).javaType().isInstance(original)) {
            if (!isJsonArrayText(text)) {
                return singletonList(original);
            }
            final StoredJson array;
            try {
                array = StoredJson.parse(text);
            } catch (final ParsingException e) {
                return singletonList(original);
            }
            for (int i = 0; i < array.size(); i++) {
                final StoredJson entry = array.get(i);
                if (!entry.isNull() && !entry.isObject()) {
                    return singletonList(original);
                }
            }
            return readSdkContainer(array, type, decode);
        }
        return readSdkContainer(StoredJson.parse(text), type, decode);
    }

    /**
     * Decodes SDK values before the generic JSON reader can lose their types. The native
     * reader subsequently builds the declared wrappers and containers.
     *
     * @param token the stored subtree
     * @param target its unwrapped target type
     * @param decode decoder for a leaf token
     * @return a list, a map, a decoded leaf, or {@code null} for a JSON null
     */
    protected static Object readSdkContainer(final StoredJson token, final Type<?> target, final Function<StoredJson, ?> decode) {
        if (token.isNull()) {
            return null;
        }
        if (target.isMap()) {
            final Type<?> valueType = attributeElement(target, true);
            return storedMap(token, value -> readSdkContainer(value, valueType, decode));
        }
        if (target.isCollection() || target.isObjectArray()) {
            final Type<?> element = attributeElement(target, false);
            return storedList(token, value -> readSdkContainer(value, element, decode));
        }
        return decode.apply(token);
    }

    /**
     * Decodes every element of a stored JSON array in order.
     *
     * @param <V> the decoded element type
     * @param token the stored array
     * @param decode decoder for one element
     * @return a mutable list of decoded elements
     * @throws IllegalArgumentException if the token is not an array
     */
    protected static <V> List<V> storedList(final StoredJson token, final Function<StoredJson, V> decode) {
        if (!token.isArray()) {
            throw new IllegalArgumentException("Expected a JSON array for DynamoDB values");
        }
        final List<V> values = new ArrayList<>(token.size());
        for (int i = 0; i < token.size(); i++) {
            values.add(decode.apply(token.get(i)));
        }
        return values;
    }

    /**
     * Decodes a stored JSON object without silently merging duplicate attribute names.
     *
     * @param <V> the decoded value type
     * @param token the stored object
     * @param decode decoder for one value
     * @return a mutable map in member order
     * @throws IllegalArgumentException if the token is not an object or a name is unquoted or repeated
     */
    protected static <V> Map<String, V> storedMap(final StoredJson token, final Function<StoredJson, V> decode) {
        if (!token.isObject()) {
            throw new IllegalArgumentException("Expected a JSON object for DynamoDB values");
        }
        final Map<String, V> values = LinkedHashMap.newLinkedHashMap(token.size());
        for (int i = 0; i < token.size(); i++) {
            final String key = storedText(token.key(i));
            if (values.containsKey(key)) {
                throw new IllegalArgumentException("Duplicate DynamoDB attribute name: " + key);
            }
            values.put(key, decode.apply(token.get(i)));
        }
        return values;
    }

    /**
     * Extracts the attribute tag used by either SDK's stored representation.
     *
     * @param token a JSON object containing a single tagged value
     * @return the tag in upper case, for example {@code BOOL}
     * @throws IllegalArgumentException if the object does not have exactly one quoted name
     */
    protected static String storedKind(final StoredJson token) {
        if (!token.isObject() || token.size() != 1) {
            throw new IllegalArgumentException("Expected a single DynamoDB attribute kind");
        }
        // Accept the v1 bean writer's n, bOOL and null as well as the SDK's N, BOOL and NULL.
        return storedText(token.key(0)).toUpperCase(Locale.ROOT);
    }

    /**
     * Reads a quoted string without coercing other JSON scalars to text.
     *
     * @param token the stored value
     * @return the unescaped string
     * @throws IllegalArgumentException if the token is not quoted
     */
    protected static String storedText(final StoredJson token) {
        if (!token.isQuoted()) {
            throw new IllegalArgumentException("Expected JSON string for DynamoDB value");
        }
        return token.text();
    }

    /**
     * Decodes a stored binary attribute or binary set member.
     *
     * @param token a quoted Base64 string
     * @return the decoded bytes
     * @throws IllegalArgumentException if the token is unquoted or its contents are invalid Base64
     */
    protected static byte[] storedBytes(final StoredJson token) {
        // A number such as 42 can also be syntactically valid Base64.
        return Base64.getDecoder().decode(storedText(token));
    }

    /**
     * Reads a stored number without numeric inference or rounding.
     *
     * @param token the quoted decimal payload of an {@code N} attribute or {@code NS} member
     * @return the original decimal spelling
     * @throws IllegalArgumentException if the token is not a quoted decimal literal
     */
    protected static String storedNumber(final StoredJson token) {
        return checkedStoredNumber(storedText(token));
    }

    /**
     * Checks the decimal syntax shared by the tagged JSON writer and reader.
     *
     * @param text the number or number-set member
     * @return the unchanged decimal text
     * @throws IllegalArgumentException if the text is not a decimal literal
     */
    protected static String checkedStoredNumber(final String text) {
        if (!isDecimalNumberText(text)) {
            throw new IllegalArgumentException("Expected decimal text for DynamoDB number");
        }
        return text;
    }

    /**
     * Encodes a tagged list or set. A DynamoDB null is itself a tagged attribute.
     *
     * @param <E> the SDK member type
     * @param <V> the stored member type
     * @param members the SDK list or set payload
     * @param encode encoder for a non-null member
     * @return the encoded members in encounter order
     * @throws IllegalArgumentException if the input contains a Java null
     */
    protected static <E, V> List<V> storedMembers(final List<E> members, final Function<? super E, V> encode) {
        final List<V> result = new ArrayList<>(members.size());
        for (final E member : members) {
            N.checkArgument(member != null, "Expected a non-null DynamoDB member");
            result.add(encode.apply(member));
        }
        return result;
    }

    /**
     * Reads the flag of a stored {@code BOOL} or {@code NULL} attribute.
     *
     * @param token the stored payload
     * @return the boolean value
     * @throws IllegalArgumentException if the payload is not a JSON boolean
     */
    protected static boolean storedBoolean(final StoredJson token) {
        if (!token.isObject() && !token.isArray() && token.scalar() instanceof final Boolean value) {
            return value;
        }
        throw new IllegalArgumentException("Expected JSON boolean for DynamoDB value");
    }

    /**
     * Restores individual SDK values when a native set stores only the member payloads.
     *
     * @param <E> the payload type
     * @param <V> the requested SDK value type
     * @param values the native set members
     * @param decoder decoder for each non-null payload
     * @return the decoded members in encounter order, preserving nulls
     */
    protected static <E, V> List<V> decodeSetMembers(final List<E> values, final Function<E, V> decoder) {
        final List<V> result = new ArrayList<>(values.size());
        for (final E value : values) {
            result.add(value == null ? null : decoder.apply(value));
        }
        return result;
    }

    /**
     * Defers an M attribute's bean properties until readBean resolves their names, generic types
     * and mapping context. Eagerly decoding the map would lose attribute kinds and native SDK bytes.
     *
     * @param <V> the SDK's attribute-value type
     * @param attributes the native map payload
     * @param decoder decoder for the resolved property type
     */
    protected record NativeBean<V>(Map<String, V> attributes, BiFunction<V, Type<?>, Object> decoder) {
        /**
         * Retains the native attributes until the destination bean type is known.
         *
         * @param attributes the native map payload
         * @param decoder decoder for one property
         * @throws IllegalArgumentException if either argument is {@code null}
         */
        public NativeBean {
            N.checkArgNotNull(attributes, "attributes");
            N.checkArgNotNull(decoder, "decoder");
        }

        private Object read(final Type<?> type, final MappingContext context) {
            return readBean(attributes, type, decoder, context == MappingContext.JSON ? MappingContext.JSON : MappingContext.MAPPED_BEAN);
        }
    }

    /**
     * Reads one item with the same conversion rules as a page of results. A missing item yields the
     * requested type's default, including an empty wrapper or a primitive zero.
     *
     * @param <V> the SDK's attribute-value type
     * @param <T> the requested result type
     * @param item a returned item, or {@code null} when missing
     * @param rowClass the row type, or {@code null} for an {@code Object[]} row
     * @param decoder decodes an untyped attribute
     * @param typedDecoder decodes a scalar, array component or bean property (as Object before property conversion)
     * @return the converted item or its default value
     */
    protected static <V, T> T readItem(final Map<String, V> item, final Class<T> rowClass, final Function<V, ?> decoder,
            final BiFunction<V, Class<?>, Object> typedDecoder) {
        return readItem(item, rowClass, new ItemDecoder<>(null, decoder, typedDecoder, null));
    }

    /**
     * Reads a single item using the same SDK-specific property handling as paged results.
     *
     * @param <V> the SDK's attribute-value type
     * @param <T> the requested row type
     * @param item the returned attributes, or {@code null} for a missing item
     * @param rowClass the row type, or {@code null} for an {@code Object[]} row
     * @param codec the SDK's attribute decoders
     * @return the converted row or its type's default value for a missing item
     */
    protected static <V, T> T readItem(final Map<String, V> item, final Class<T> rowClass, final ItemDecoder<V> codec) {
        if (item == null) {
            return rowClass == null ? null : N.defaultValueOf(rowClass);
        }

        // A null row token requests Object[] by contract, without a runtime class for T.
        @SuppressWarnings("unchecked")
        final Class<T> resultType = rowClass == null ? (Class<T>) Object[].class : rowClass;
        return rowMapper(resultType, codec).apply(item);
    }

    /**
     * Resolves the row type once for a complete result, including every page of a query or scan.
     * Both SDKs supply their own raw and typed attribute decoders. Map and collection rows use the declared
     * key and element types of bound subclasses and otherwise contain raw decoded values. Sequenced targets
     * preserve encounter order. A map must retain distinct attribute names through conversion. A bidirectional map requires
     * distinct, non-null values. Immutable results are finished after all attributes have been accepted.
     *
     * @param <V> the SDK's attribute-value type
     * @param <T> the requested result type
     * @param rowClass the required row type
     * @param decoder decodes an untyped attribute
     * @param typedDecoder decodes a scalar, array component or bean property (as Object before property conversion)
     * @return a mapper reusable across pages
     */
    protected static <V, T> Function<Map<String, V>, T> rowMapper(final Class<T> rowClass, final Function<V, ?> decoder,
            final BiFunction<V, Class<?>, Object> typedDecoder) {
        return rowMapper(rowClass, new ItemDecoder<>(null, decoder, typedDecoder, null));
    }

    /**
     * Builds a mapper that preserves SDK attributes and binary values requested by their exact type.
     *
     * @param <V> the SDK's attribute-value type
     * @param <T> the requested row type
     * @param rowClass the required row class
     * @param codec the SDK's attribute decoders
     * @return an item mapper reusable across pages
     * @throws IllegalArgumentException if {@code rowClass} is {@code null}
     */
    protected static <V, T> Function<Map<String, V>, T> rowMapper(final Class<T> rowClass, final ItemDecoder<V> codec) {
        N.checkArgNotNull(rowClass, cs.rowClass);
        final Type<T> rowType = N.typeOf(rowClass);
        final Function<V, ?> decoder = codec.raw();
        final BiFunction<V, Class<?>, Object> typedDecoder = codec.typed();

        if (rowType.isObjectArray()) {
            final Class<?> componentType = rowClass.getComponentType();
            return row -> {
                final Object[] values = N.newArray(componentType, row.size());
                int index = 0;

                for (final V value : row.values()) {
                    values[index++] = typedDecoder.apply(value, componentType);
                }

                return rowClass.cast(values);
            };
        } else if (rowType.isCollection()) {
            // Bound collection subclasses (e.g. Longs extends ArrayList<Long>) fix their element type without type
            // arguments at the call site; convert each decoded attribute so raw Strings do not cause heap pollution.
            if (!ContainerTypes.boundArguments(rowClass).isEmpty() && isElementConversionNeeded(rowType)) {
                final Type<?> elementType = ContainerTypes.element(rowType);
                return row -> {
                    if (row == null) {
                        return null;
                    }

                    final List<Object> values = new ArrayList<>(row.size());
                    for (final V value : row.values()) {
                        values.add(codec.property().apply(value, elementType));
                    }
                    return rowClass.cast(convertNativeContainer(values, rowType, MappingContext.ITEM));
                };
            }

            final var collectionClass = rowClass.asSubclass(Collection.class);
            return row -> rowClass.cast(readCollectionRow(row, collectionClass, decoder));
        } else if (rowType.isMap()) {
            // Bound map subclasses (e.g. Metrics extends LinkedHashMap<String, Long>) fix their key/value types;
            // convert entries through convertNativeContainer to avoid heap pollution and enforce key conversions.
            if (!ContainerTypes.boundArguments(rowClass).isEmpty() && isElementConversionNeeded(rowType)) {
                final Type<?> elementType = ContainerTypes.element(rowType);
                return row -> {
                    if (row == null) {
                        return null;
                    }

                    // Check the staging map too. Identity-based inputs can supply equal names, even
                    // when the first decoded value is null, before key conversion sees the entries.
                    final Map<String, Object> values = fillMapRow(row, LinkedHashMap.newLinkedHashMap(row.size()),
                            value -> codec.property().apply(value, elementType));
                    return rowClass.cast(convertNativeContainer(values, rowType, MappingContext.ITEM));
                };
            }

            // Delay factory resolution until a row exists. An abstract map class without a factory still
            // accepts an empty result. Parallel readers may resolve the same stateless factory concurrently.
            return new Function<>() {
                private volatile IntFunction<? extends Map<String, Object>> factory;

                @Override
                public T apply(final Map<String, V> row) {
                    IntFunction<? extends Map<String, Object>> supplier = factory;

                    if (supplier == null) {
                        supplier = RowContainers.mapFactory(rowClass);
                        factory = supplier;
                    }

                    if (row == null) {
                        return null;
                    }

                    final Map<String, Object> values = fillMapRow(row, supplier.apply(row.size()), decoder);
                    return RowContainers.finish(values, rowClass);
                }
            };
        } else if (rowClass != codec.attributeType() && rowType.isBean()) {
            // SDK v1's AttributeValue has bean accessors but is one scalar column, even if its payload is a map.
            return row -> codec.toEntity(row, rowType);
        } else {
            return row -> {
                if (row.size() != 1) {
                    throw new IllegalArgumentException("Column count must be 1 to map a row to the single-value type: "
                            + ClassUtil.getCanonicalClassName(rowClass) + ", but the row has " + row.size() + " columns");
                }

                return castDecoded(typedDecoder.apply(row.values().iterator().next(), rowClass), rowClass);
            };
        }
    }

    /**
     * Converts a page directly into the result. A response without an items member adds no rows.
     *
     * @param <A> the source item type
     * @param <T> the result row type
     * @param items the items from one page, possibly {@code null}
     * @param rowMapper converts one item
     * @param output the list to append to
     */
    protected static <A, T> void addRows(final List<A> items, final Function<A, T> rowMapper, final ArrayList<T> output) {
        if (items != null) {
            if (items instanceof RandomAccess) {
                output.ensureCapacity(output.size() + items.size());
            }

            for (final A item : items) {
                output.add(rowMapper.apply(item));
            }
        }
    }

    /**
     * The containers enclosing the current value. They are compared by identity, since a shared value can safely occur in
     * two sibling positions and equals itself traverses a container.
     *
     * @param container the innermost enclosing container
     * @param parent the path to that container, or {@code null} for the outermost one
     */
    protected record ContainerPath(Object container, ContainerPath parent) {
        /**
         * Extends the active path by one container, checking for cycles by identity.
         *
         * @param container the container being entered
         * @param parent the enclosing path, or {@code null} at the root
         * @throws IllegalArgumentException if the container encloses itself
         */
        public ContainerPath {
            for (ContainerPath ancestor = parent; ancestor != null; ancestor = ancestor.parent) {
                if (ancestor.container == container) {
                    throw new IllegalArgumentException("Cyclic DynamoDB value");
                }
            }
        }
    }

    // Match the JSON writer's limit before descending, including through native SDK lists and maps.
    private static final int MAX_JSON_DEPTH = 256;

    /**
     * Writes a collection, map or object array as JSON text, replacing SDK values by their readable stored forms.
     * Each source container is traversed once, including a single-pass collection shared by several fields.
     * SDK values in beans, pairs, tuples, multisets and map keys are left to their own codecs.
     *
     * @param container the unwrapped value to write
     * @param sdkValue tests for a value of the SDK
     * @param storedForm converts an SDK value, using the supplied function for its nested attributes
     * @return the JSON text, or {@code null} when the original type should write the value
     * @throws IllegalArgumentException if a container holds itself, a nested SDK value is malformed or a map containing
     *         SDK values has duplicate JSON names
     * @throws ParsingException if the value is nested too deeply
     */
    protected static String storedContainerText(final Object container, final Predicate<Object> sdkValue,
            final BiFunction<Object, Function<Object, Object>, ?> storedForm) throws IllegalArgumentException, ParsingException {
        if (!isContainer(container)) {
            return null;
        }

        final Object stored = new StoredValues(sdkValue, storedForm).store(container, null);
        return stored == container ? null : N.toJson(stored);
    }

    private static boolean isContainer(final Object value) {
        // A multiset is written as an object keyed by its elements. Only its own codec knows that representation.
        return value instanceof Map || value instanceof Object[] || value instanceof List
                || value instanceof Collection && N.typeOf(value.getClass()).isCollection();
    }

    /** One traversal per write. A path alone would revisit a shared subtree once for every path to it. */
    private static final class StoredValues {
        // Copying a one-shot collection does not mean that any SDK value needed encoding.
        // Remember both facts for aliases, including a map whose child was first encountered elsewhere.
        private static final class Snapshot {
            Object value; // null while visiting this container
            boolean containsSdk;
        }

        private final Predicate<Object> sdkValue;
        private final BiFunction<Object, Function<Object, Object>, ?> storedForm;
        private final IdentityHashMap<Object, Snapshot> snapshots = new IdentityHashMap<>();
        private int depth;

        StoredValues(final Predicate<Object> sdkValue, final BiFunction<Object, Function<Object, Object>, ?> storedForm) {
            this.sdkValue = sdkValue;
            this.storedForm = storedForm;
        }

        private Object store(final Object value, final Snapshot parent) {
            if (value == null || value instanceof String || value instanceof Number) {
                return value;
            }

            final Object content = ValueWrappers.unwrap(value);
            final boolean sdk = sdkValue.test(content);
            if (!sdk && !isContainer(content)) {
                return value;
            }

            Snapshot snapshot = snapshots.get(content);
            if (snapshot == null) {
                if (depth >= MAX_JSON_DEPTH) {
                    throw new ParsingException("JSON nesting depth exceeded " + MAX_JSON_DEPTH);
                }
                snapshot = new Snapshot();
                snapshots.put(content, snapshot);
                depth++;
                snapshot.value = snapshot(content, sdk, snapshot);
                depth--;
            } else if (snapshot.value == null) {
                throw new IllegalArgumentException("Cyclic DynamoDB value");
            }
            if (parent != null) {
                parent.containsSdk |= snapshot.containsSdk;
            }
            return snapshot.value == content ? value : snapshot.value;
        }

        private Object snapshot(final Object content, final boolean sdk, final Snapshot current) {
            if (sdk) {
                current.containsSdk = true;
                return storedForm.apply(content, child -> store(child, current));
            } else if (content instanceof final Map<?, ?> map) {
                return storeMap(map, current);
            } else if (content instanceof final Object[] array) {
                // Preserve the original array codec (notably Character[]'s single quotes) until an element changes.
                Object[] copy = null;
                for (int i = 0; i < array.length; i++) {
                    final Object element = store(array[i], current);
                    if (element != array[i]) {
                        if (copy == null) {
                            copy = Arrays.copyOf(array, array.length, Object[].class);
                        }
                        copy[i] = element;
                    }
                }
                return copy == null ? array : copy;
            }

            // A size-reporting collection can still be iteration-only. Never scan it for SDK members first.
            final Collection<?> members = (Collection<?>) content;
            final List<Object> elements = batchBuffer(members);
            for (final Object member : members) {
                elements.add(store(member, current));
            }
            return elements;
        }

        private Object storeMap(final Map<?, ?> map, final Snapshot current) {
            final StoredMap result = new StoredMap();
            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                final Object key = entry.getKey();
                if (!(key instanceof String)) {
                    RowContainers.checkHashable(key);
                }
                result.entries.add(new AbstractMap.SimpleImmutableEntry<>(key, store(entry.getValue(), current)));
            }

            if (current.containsSdk) {
                // The reader indexes SDK values by JSON field name. Even unequal Java keys (1 and "1") can collide.
                final Map<String, Object> named = LinkedHashMap.newLinkedHashMap(result.entries.size());
                for (final Map.Entry<Object, Object> entry : result.entries) {
                    final String name = storedName(entry.getKey());
                    final int size = named.size();
                    named.put(name, entry.getValue());
                    N.checkArgument(named.size() > size, "Duplicate DynamoDB attribute name: %s", name);
                }
                return named;
            }
            return result;
        }

        private static String storedName(final Object key) {
            if (key instanceof String || key instanceof Integer || key instanceof Long || key instanceof Boolean) {
                return key.toString();
            }
            // Dates, enums and custom types can have a separate map-key codec. Use its actual JSON spelling once.
            return storedText(StoredJson.parse(N.toJson(Collections.singletonMap(key, 0))).key(0));
        }
    }

    // Only the JSON writer consumes this snapshot. Preserve entry order and distinct identity keys without
    // hashing application keys or revisiting the original map and its possibly single-pass values.
    private static final class StoredMap extends AbstractMap<Object, Object> {
        final List<Entry<Object, Object>> entries = new ArrayList<>();

        @Override
        public Set<Entry<Object, Object>> entrySet() {
            return new AbstractSet<>() {
                @Override
                public Iterator<Entry<Object, Object>> iterator() {
                    return entries.iterator();
                }

                @Override
                public int size() {
                    return entries.size();
                }
            };
        }
    }

    /**
     * Creates a destination for a batch without forcing a lazy source to load all its pages.
     * The AWS SDK's iteration-only lists do not support size, isEmpty or listIterator.
     *
     * @param <T> the element type of the encoded batch
     * @param entities the input collection
     * @return a mutable empty buffer
     */
    protected static <T> ArrayList<T> batchBuffer(final Collection<?> entities) {
        return entities instanceof RandomAccess ? new ArrayList<>(entities.size()) : new ArrayList<>();
    }

    /**
     * Prepares an optional scan projection for the SDK request builder. A sequential list may
     * support only one iterator, while the builder can use {@code size()} or {@code toArray()}.
     *
     * @param names the requested attribute names, or {@code null} to retrieve all attributes
     * @return the names in encounter order, or {@code null} for a missing or empty projection
     */
    protected static List<String> scanAttributes(final List<String> names) {
        if (names == null || names instanceof RandomAccess) {
            return N.isEmpty(names) ? null : names;
        }

        final List<String> copy = new ArrayList<>();
        for (final String name : names) {
            copy.add(name);
        }
        return copy.isEmpty() ? null : copy;
    }

    /**
     * A lazy cursor for Query and Scan. Filtering can leave an empty page with a continuation key.
     * Retain only the current item iterator and next key. Even an empty page is traversed just once.
     *
     * @param <R> the SDK's query or scan response
     * @param <V> the SDK's attribute-value type
     */
    protected abstract static class PageIterator<R, V> extends ObjIterator<Map<String, V>> {
        private final Function<R, Map<String, V>> keyOf;
        private final Function<R, List<Map<String, V>>> itemsOf;
        private Map<String, V> startKey;
        private Iterator<Map<String, V>> pending;
        private boolean more = true;

        /**
         * Creates a cursor using the SDK accessors for this response type.
         *
         * @param keyOf extracts the continuation key, possibly null or empty
         * @param itemsOf extracts one page of items, possibly null or empty
         */
        protected PageIterator(final Function<R, Map<String, V>> keyOf, final Function<R, List<Map<String, V>>> itemsOf) {
            this.keyOf = keyOf;
            this.itemsOf = itemsOf;
        }

        /**
         * A null continuation requests the original starting point, including any caller-supplied key.
         *
         * @param continuation the previous page's key, or {@code null} for the first request
         * @return the response, or {@code null} to end iteration
         */
        protected abstract R fetchPage(Map<String, V> continuation);

        @Override
        public final boolean hasNext() {
            while (pending == null || !pending.hasNext()) {
                pending = null;
                if (!more) {
                    return false;
                }

                // Advance only after a successful fetch. Retrying hasNext() must retry the same request.
                final R response = fetchPage(startKey);
                final Map<String, V> next = response == null ? null : keyOf.apply(response);
                final List<Map<String, V>> items = response == null ? null : itemsOf.apply(response);

                pending = items == null ? null : items.iterator();
                startKey = next;
                more = N.notEmpty(next);
            }

            return true;
        }

        @Override
        public final Map<String, V> next() {
            if (!hasNext()) {
                throw new NoSuchElementException(InternalUtil.ERROR_MSG_FOR_NO_SUCH_EX);
            }

            return pending.next();
        }

        /**
         * Maps attributes lazily and only for the rows a terminal operation consumes.
         *
         * @param <T> the result row type
         * @param mapper decodes a single item
         * @return a lazy stream of the remaining rows
         */
        public final <T> Stream<T> rows(final Function<Map<String, V>, T> mapper) {
            return Stream.of(this).onClose(() -> {
                pending = null;
                startKey = null;
                more = false;
            }).map(mapper);
        }
    }

    // A paginated List may only offer a single forward iterator. Do not ask for a size on
    // sequential inputs, or probe hasNext after reaching the requested count (it may load another page).
    private static int windowCapacity(final List<?> items, final int offset, final int count) {
        if (items == null || count == 0) {
            return 0;
        }

        return items instanceof RandomAccess ? Math.min(count, Math.max(0, items.size() - offset)) : Math.min(count, 10);
    }

    private static <A> Iterator<A> windowStart(final List<A> items, final int offset) {
        if (offset > 0 && items instanceof RandomAccess) {
            return items.listIterator(offset);
        }

        final Iterator<A> iter = items.iterator();
        for (int i = 0; i < offset && iter.hasNext(); i++) {
            iter.next();
        }
        return iter;
    }

    /**
     * Maps just the requested window. The caller validates offset and count before resolving the row mapper.
     * Skipped items are never decoded and a zero count leaves a one-pass source untouched.
     *
     * @param <A> the source item type
     * @param <T> the result row type
     * @param items the items from one page, possibly {@code null}
     * @param offset the number of leading rows to skip
     * @param count the maximum number of rows to return
     * @param mapper converts one item
     * @return a mutable list of converted rows in page order
     */
    protected static <A, T> List<T> mapRows(final List<A> items, final int offset, final int count, final Function<A, T> mapper) {
        final int capacity = windowCapacity(items, offset, count);
        final List<T> result = new ArrayList<>(capacity);
        if (capacity == 0) {
            return result;
        }

        final Iterator<A> iter = windowStart(items, offset);
        for (int i = 0; i < count && iter.hasNext(); i++) {
            result.add(mapper.apply(iter.next()));
        }

        return result;
    }

    /**
     * Builds columns in first-appearance order as pages arrive. Only the decoded cells survive the page,
     * including when a later page introduces an attribute absent from all earlier rows.
     *
     * @param <V> the SDK's attribute-value type
     */
    protected static final class ItemColumns<V> {
        private final Map<String, List<Object>> columns = new LinkedHashMap<>();
        private final Function<V, ?> decoder;
        private int rowCount;

        /**
         * Creates a column builder that decodes each attribute with the supplied SDK decoder.
         *
         * @param decoder converts a single attribute into a dataset value
         */
        public ItemColumns(final Function<V, ?> decoder) {
            this.decoder = decoder;
        }

        /**
         * Appends one response page. A count-only response can omit its items.
         *
         * @param items the items in one response, possibly {@code null}
         */
        public void addPage(final List<Map<String, V>> items) {
            addRows(items, 0, Integer.MAX_VALUE);
        }

        /**
         * Appends up to {@code count} rows starting at the zero-based {@code offset}.
         *
         * @param items the items in one response, possibly {@code null}
         * @param offset the number of leading rows to skip
         * @param count the maximum number of rows to append
         * @throws IllegalArgumentException if either bound is negative
         */
        public void addRows(final List<Map<String, V>> items, final int offset, final int count) {
            N.checkArgument(offset >= 0 && count >= 0, "'offset' and 'count' can't be negative: %s, %s", offset, count);
            final int capacity = windowCapacity(items, offset, count);
            if (capacity == 0) {
                return;
            }

            final int end = Math.addExact(rowCount, capacity);
            final Iterator<Map<String, V>> iter = windowStart(items, offset);

            for (int i = 0; i < count && iter.hasNext(); i++, rowCount = Math.incrementExact(rowCount)) {
                for (final Map.Entry<String, V> entry : iter.next().entrySet()) {
                    final String name = entry.getKey();
                    final Object decoded = decoder.apply(entry.getValue());
                    List<Object> column = columns.get(name);

                    if (column == null) {
                        column = new ArrayList<>(Math.max(end, Math.incrementExact(rowCount)));
                        columns.put(name, column);
                    }

                    // Defer filling missing cells until the column reappears. Sparse rows then cost one lookup
                    // per present attribute, even when they introduce new columns or contain no attributes.
                    if (column.size() > rowCount) {
                        // Guard against non-standard item maps (e.g. IdentityHashMap) yielding equal String keys
                        // twice in a single row, which would otherwise append a second cell and desynchronize columns.
                        column.set(rowCount, decoded);
                    } else {
                        pad(column);
                        column.add(decoded);
                    }
                }
            }
        }

        private void pad(final List<Object> column) {
            while (column.size() < rowCount) {
                column.add(null);
            }
        }

        /**
         * Transfers all columns to a dataset and resets the builder. A columnless result is empty.
         *
         * @return the dataset in first-seen column order, with nulls for missing attributes
         */
        public Dataset finish() {
            if (columns.isEmpty()) {
                rowCount = 0;
                return N.newEmptyDataset();
            }

            for (final List<Object> column : columns.values()) {
                pad(column);
            }

            // Transfer ownership without a second copy of every cell. Detach the lists before returning.
            final List<String> names = new ArrayList<>(columns.keySet());
            final List<List<Object>> values = new ArrayList<>(columns.values());
            columns.clear();
            rowCount = 0;

            return RowDataset.fromOwnedColumns(names, values);
        }
    }

    /**
     * Decodes an item's attribute values into a collection row in the item's iteration order.
     * Bounded array queues have capacity for the entire row (at least one for an empty row), and
     * copy-on-write collections are constructed in bulk. Other collection types retain their factory and
     * element-acceptance rules. Immutable factory stand-ins are finalized before they are returned.
     *
     * @param <V> the SDK's attribute-value type
     * @param row the non-null item to decode
     * @param rowClass the requested collection class
     * @param valueDecoder converts an attribute to its native Java value
     * @return a collection of the requested type holding the decoded attribute values
     * @throws IllegalArgumentException if the collection rejects a decoded value (a {@code NULL} attribute for an
     *         {@code ArrayBlockingQueue}, {@code ArrayDeque} or {@code ConcurrentLinkedQueue} row, for example), naming the attribute
     * @throws RuntimeException if conversion or construction of the collection fails
     */
    // Class literals such as ArrayList.class cannot satisfy Class<? extends Collection<?>>.
    @SuppressWarnings("rawtypes")
    static <V> Collection<?> readCollectionRow(final Map<String, V> row, final Class<? extends Collection> rowClass,
            final Function<? super V, ?> valueDecoder) {
        final Collection<Object> values = RowContainers.newCollection(rowClass, row.size());

        for (final Map.Entry<String, V> entry : row.entrySet()) {
            final Object value = valueDecoder.apply(entry.getValue());

            try {
                values.add(value);
            } catch (final NullPointerException | ClassCastException e) {
                // As in fillMapRow, name the attribute: a bare JDK exception from Collection.add does not.
                throw new IllegalArgumentException("Attribute (" + entry.getKey() + ", " + RowContainers.describeRejected(value)
                        + ") is not accepted by the row collection " + ClassUtil.getCanonicalClassName(rowClass), e);
            }
        }

        return RowContainers.finish(values, rowClass);
    }

    /**
     * Decodes an item's attribute values into {@code row}, in the item's iteration order, and returns {@code row}. An attribute
     * that the row map rejects, such as a {@code NULL} attribute for a {@link ConcurrentHashMap} or {@code Hashtable} row, is
     * reported as an {@link IllegalArgumentException} naming the attribute, as for the maps nested in an item.
     * Distinct names must remain distinct under the destination's key comparison. A supplied
     * map may have existing entries, but none may share a key with the item.
     *
     * @param <V> the SDK's attribute-value type
     * @param item the non-null item to decode
     * @param row the map to fill
     * @param valueDecoder converts an attribute to its native Java value
     * @return {@code row}
     * @throws NullPointerException if {@code row} is {@code null} and {@code item} is not empty
     * @throws IllegalArgumentException if {@code row} rejects an attribute name or decoded value or merges two names
     * @throws RuntimeException if an attribute cannot be decoded
     */
    protected static <V> Map<String, Object> fillMapRow(final Map<String, V> item, final Map<String, Object> row, final Function<? super V, ?> valueDecoder) {
        final int initialSize = row == null ? 0 : row.size();
        for (final Map.Entry<String, V> entry : item.entrySet()) {
            final Object value = valueDecoder.apply(entry.getValue());

            final boolean existing;

            try {
                existing = initialSize != 0 && row.containsKey(entry.getKey());
            } catch (final NullPointerException | ClassCastException e) {
                throw new IllegalArgumentException("Attribute (" + entry.getKey() + ", " + RowContainers.describeRejected(value)
                        + ") is not accepted by the row map " + ClassUtil.getCanonicalClassName(row.getClass()), e);
            }

            if (existing) {
                throw new IllegalArgumentException("Row map already contains attribute '" + entry.getKey() + "'");
            }

            try {
                row.put(entry.getKey(), value);
            } catch (final NullPointerException | ClassCastException | IllegalArgumentException e) {
                // BiMap rejects null and duplicate values with IllegalArgumentException. Leave custom map errors intact.
                if (row == null || e instanceof IllegalArgumentException && !(row instanceof BiMap<?, ?>)) {
                    throw e;
                }

                // A bare JDK exception from Map.put does not say which attribute the requested row type rejected.
                throw new IllegalArgumentException("Attribute (" + entry.getKey() + ", " + RowContainers.describeRejected(value)
                        + ") is not accepted by the row map " + ClassUtil.getCanonicalClassName(row.getClass()), e);
            }
        }

        // A custom comparator can make separate DynamoDB names equal. A null previous value
        // makes put's return value ambiguous. Check the number of entries added so an unrelated
        // existing entry cannot mask a collision or an eviction by a size-limited map.
        if (row != null && row.size() - initialSize < item.size()) {
            throw new IllegalArgumentException("Distinct attribute names collide in row map " + ClassUtil.getCanonicalClassName(row.getClass()));
        }
        return row;
    }

    // Normalize at the current depth: a subclass can bind its element to Iterable<T> even
    // when the declared outer type has no parameters. A native list still needs typed elements.
    private static Type<?> nativeType(final Type<?> type) {
        return type.javaType() == Iterable.class ? ContainerTypes.iterableAsList(type) : type;
    }

    /**
     * Converts a native map or collection to its declared map, collection, or object-array type while preserving
     * binary leaves. Unconstrained item containers retain their existing raw conversion where the ordinary factory
     * supports them. Copy-on-write lists and sets use bulk construction. Arrays pass their context to each element.
     *
     * <p>Direct bean containers with ordinary generic arguments use full-Type {@code N.convert} after their nested values
     * are converted. This preserves its size-aware factories, immutable stand-ins, map-key collision checks, and rejected-entry errors.
     * When a subclass fixes or reorders its arguments, the resolved key and element types drive conversion at each level.
     * Their {@code Number} map keys use JSON numeric inference first, with the same collision check.
     * Item containers use JSON rules except for immediate binary elements/values, which retain native factories.
     * JSON containers use no-argument constructors and JSON key parsing. Repeated JSON names keep their last
     * value. Distinct names that become the same typed key, including keys a sorted map's comparator
     * considers equal, are rejected to prevent silent overwrites.
     * In item and JSON containers, a null key or value that the target map rejects is reported as an
     * {@link IllegalArgumentException}, as in direct bean containers. Exact EnumMap construction requires a resolved
     * concrete enum key type.</p>
     *
     * <p>Immutable targets are populated through mutable stand-ins and finalized with {@code N.convert},
     * including nested containers. Copy-on-write targets accumulate in an ordinary list and are constructed
     * once. ArrayBlockingQueue targets are sized to their elements in every context, including untyped item queues. Other
     * empty queues use their no-argument constructors, which accept no elements where a capacity of zero is rejected. Scalar
     * containers are traversed directly too, avoiding repeated JSON serialization inside each bean.</p>
     *
     * @throws ParsingException if an {@code EnumMap} must be constructed and its resolved key type is not a concrete enum
     * @throws IllegalArgumentException if converted map keys collide or a target map rejects a converted entry
     * @throws RuntimeException if a key or element cannot be converted, or the requested container
     *         cannot be constructed or populated
     */
    private static Object convertNativeContainer(final Object value, final Type<?> targetType, final MappingContext context) throws RuntimeException {
        final Class<?> targetClass = targetType.javaType();
        final boolean specialFactory = RowContainers.needsCollectionFactory(targetClass) || RowContainers.needsMapFactory(targetClass);

        if (value instanceof final Collection<?> values && values.isEmpty() && !specialFactory && Queue.class.isAssignableFrom(targetClass)) {
            // Size-aware factories request capacity zero for an empty input, which PriorityQueue and the linked blocking
            // queues and deques reject; their no-argument constructors accept it.
            return N.newCollection(targetClass.asSubclass(Collection.class));
        } else if (context == MappingContext.ITEM && !specialFactory && !targetType.isObjectArray() && !isElementConversionNeeded(targetType)
                && targetClass.isInstance(value)) {
            return value;
        }

        final Type<?> elementType = ContainerTypes.element(targetType);
        final MappingContext elementContext = context == MappingContext.ITEM && !targetType.isObjectArray() && elementType.javaType() != byte[].class
                && elementType.javaType() != ByteBuffer.class ? MappingContext.JSON : context;

        // N.convert traverses even a correctly typed instance again, interpreting the first argument of
        // Reversed<V, K> as a key or trying to instantiate SequencedMap inside a list. Decode these just once.
        if (context == MappingContext.MAPPED_BEAN && needsExplicitContainer(targetType)) {
            return TypedJson.convertContainer(value, targetType, false, (element, type) -> convertContainerElement(element, type, context));
        }

        if (context == MappingContext.MAPPED_BEAN && targetType.isMap()) {
            final Type<?> keyType = ContainerTypes.arguments(targetType).getFirst();
            if (targetClass == EnumMap.class && !keyType.javaType().isEnum()) {
                throw new ParsingException("EnumMap requires a declared enum key type; resolved key type: " + keyType.name());
            }

            // Number has no String factory, so the dependency rejects every Number key text. Infer those keys as
            // JSON does, and keep its collision check for keys inferred to the same value.
            final boolean inferNumberKeys = needsNumberInference(keyType);
            final Map<Object, Object> convertedValues = N.newLinkedHashMap(((Map<?, ?>) value).size());

            for (final Map.Entry<?, ?> entry : ((Map<?, ?>) value).entrySet()) {
                final Object key = inferNumberKeys && entry.getKey() instanceof String ? readJsonScalar((String) entry.getKey(), keyType) : entry.getKey();

                if (inferNumberKeys && convertedValues.containsKey(key)) {
                    throw new IllegalArgumentException("Converted map keys collide for " + targetType.name());
                }

                convertedValues.put(key, convertContainerElement(entry.getValue(), elementType, context));
            }

            return N.convert(convertedValues, targetType);
        }

        if (context == MappingContext.MAPPED_BEAN && !targetType.isObjectArray()) {
            final Collection<?> values = (Collection<?>) value;
            final List<Object> converted = new ArrayList<>(values.size());
            for (final Object element : values) {
                converted.add(convertContainerElement(element, elementType, context));
            }
            return N.convert(converted, targetType);
        }

        return TypedJson.convertContainer(value, targetType, elementContext == MappingContext.JSON,
                (element, type) -> convertContainerElement(element, type, elementContext));
    }

    // Only descend through arguments present in the declaration. A resolved argument can lead back to the
    // same class (Nodes extends ArrayList<Nodes>) and must be followed only while consuming actual data.
    private static boolean needsExplicitContainer(Type<?> type) {
        while (type.isCollection() || type.isMap() || type.isObjectArray() || isGenericWrapper(type)) {
            if (type.isObjectArray()) {
                type = type.elementType();
            } else if (isGenericWrapper(type)) {
                type = type.parameterTypes().getFirst();
            } else {
                if (RowContainers.needsMapFactory(type.javaType()) || RowContainers.needsCollectionFactory(type.javaType())
                        || ContainerTypes.hasAdjustedArguments(type)) {
                    return true;
                }
                final List<Type<?>> arguments = ContainerTypes.arguments(type);
                if (type.isMap() && needsExplicitContainer(arguments.getFirst())) {
                    return true;
                }
                type = arguments.getLast();
            }
        }
        return false;
    }

    /**
     * Converts one decoded native value using its full declared type, preserving {@code Object} values as-is.
     * Native wrappers decode their contents in JSON context. Direct native beans use map-to-bean rules;
     * JSON beans retain JSON rules. Direct bean scalar conversion uses the complete Type, including enum
     * representations and generic wrappers. Parameterized text uses its declared codec except where the direct
     * bean mapper preserves scalar-to-container conversion (for example a literal String in List&lt;String&gt;).
     * In JSON context, a non-text value that does not fit its declared type is handled by {@code convertMismatchedValue},
     * as are an element of an item's array and, in a direct bean, a binary value for a typed container, a map for a collection
     * or array, and any value for a collection or map class that fixes its element type. Base64 text for a ByteBuffer outside
     * JSON context becomes a buffer readable from position zero; JSON reads, including wrapper contents, keep the JSON codec's
     * buffer convention.
     *
     * <p>A null value produces empty Optional/Nullable wrappers. Holder slots remain null in JSON context and
     * otherwise receive a Holder of the null value for their content type, so a Holder of another wrapper holds that
     * wrapper empty; all other null values remain null. Bean property defaults are applied separately by the property setter.</p>
     */
    static Object convertContainerElement(final Object value, final Type<?> declaredType, final MappingContext context) {
        final Type<?> targetType = nativeType(declaredType);
        if (value instanceof final String text && (needsFormattedJsonRead(targetType) || isStoredNonFiniteWrapper(text, targetType))) {
            return readJsonText(text, targetType);
        }

        if (value == null) {
            // A null Holder slot stays null in JSON and becomes Holder(null) in a native container.
            // Optional and Nullable slots use empty wrappers in both contexts.
            if (!isGenericWrapper(targetType) || (context == MappingContext.JSON && targetType.javaType() == Holder.class)) {
                return null;
            }

            // A NULL attribute cannot record which nested wrapper was empty. Keep the declared wrapper inside a Holder,
            // instead of a null where, for example, an Optional is declared.
            return targetType.javaType() == Holder.class ? Holder.of(convertContainerElement(null, targetType.parameterTypes().get(0), context))
                    : targetType.defaultValue();
        } else if (targetType.javaType() == Object.class) {
            return value;
        }

        if (!(value instanceof String) && isGenericWrapper(targetType)) {
            // Decode the wrapped value with its complete type before wrapping. Serializing a native B
            // value first loses buffer slices or turns bytes into JSON arrays that a buffer cannot read.
            final Object converted = convertContainerElement(value, targetType.parameterTypes().get(0), MappingContext.JSON);
            return ValueWrappers.wrapElement(targetType.javaType(), converted);
        }

        if (value instanceof final NativeBean<?> bean) {
            return bean.read(targetType, context);
        }

        if (value instanceof final Map<?, ?> map && targetType.isBean()) {
            return readBean(map, targetType, (element, type) -> element, context == MappingContext.JSON ? MappingContext.JSON : MappingContext.MAPPED_BEAN);
        }

        if ((value instanceof Collection && (targetType.isCollection() || targetType.isObjectArray())) || (value instanceof Map && targetType.isMap())) {
            return convertNativeContainer(value, targetType, context);
        } else if (value instanceof String && needsNumberInference(targetType)) {
            return readJsonScalar((String) value, targetType);
        } else if (context == MappingContext.MAPPED_BEAN && !(value instanceof String)
                && (needsNumberInference(targetType) && !(value instanceof Number) || isJsonShapeMismatch(value, targetType) && (value instanceof ByteBuffer
                        || value instanceof byte[] || value instanceof Map<?, ?> && (targetType.isCollection() || targetType.isObjectArray())
                        || needsExplicitContainer(targetType)))) {
            // N.convert turns a ByteBuffer into null and a byte array into one-byte arrays or Base64 errors. Apply the binary
            // rule of item and JSON values to a direct bean's typed containers too. A map is their single element, whose own
            // conversion keeps the bytes of its buffers. N.convert also misses an element type that a subclass fixes: it stored
            // a Boolean unconverted in a Longs extends ArrayList<Long>. A Number target makes it fail with
            // UnsupportedOperationException, also for a binary value, instead of the IllegalArgumentException of the other contexts.
            return convertMismatchedValue(value, targetType, context);
        } else if (context == MappingContext.MAPPED_BEAN && !isBinaryConversion(value, targetType.javaType())) {
            // An SDK v1 buffer, also one inside a list or map, converts from its readable bytes, as SDK v2's byte[] does,
            // instead of becoming null or "".
            return N.convert(readableBytesOfBuffer(value, targetType.javaType()), targetType);
        } else if (value instanceof String && (targetType.isParameterizedType() || targetType.javaType().isEnum() || context == MappingContext.JSON)) {
            return targetType.valueOf((String) value);
        } else if (context == MappingContext.JSON && isJsonShapeMismatch(value, targetType)
                || context == MappingContext.ITEM && !(value instanceof String) && isItemShapeMismatch(value, targetType)) {
            // A JSON slot holding a native value of another shape (a boolean, a binary value, or a container that does not
            // match the declared type) is converted or rejected as the JSON reader did. Raw-class conversion would store it
            // unconverted, e.g. a Boolean inside a List<Long> or a map inside a List<List<Long>>. The same holds for an
            // element of an item's array, such as a Boolean for a List<Long>[].
            return convertMismatchedValue(value, targetType, context);
        }

        return convertValue(value, targetType.javaType());
    }

    /**
     * Converts a non-text native value whose shape does not match the declared type: a boolean, a binary value, or a
     * container of another kind.
     *
     * <p>A binary value read as a collection or object array becomes its single element when the elements are binary or
     * untyped, and supplies its byte values when they are other scalars, as the JSON reader read a byte array; text
     * conversion would lose a buffer's bytes. A binary value has no map, pair, bean, or nested-container form and is
     * rejected.</p>
     *
     * <p>Any other value for a collection or object array becomes its single element, read as the element type, as the JSON
     * reader reads a value that is not an array; reading the value's JSON text with the container's codec instead left a map
     * unconverted inside a {@code List<List<..>>}. A {@code Number} reads the value's JSON form with numeric inference. A number
     * (such as a byte of a binary value) or a boolean is read as the JSON reader reads that token for the declared type: a
     * number is a {@code Date}'s epoch milliseconds and a {@code Character}'s code point, not their text. A map or collection
     * for any other type is read through the declared type's JSON codec, as the JSON reader did.</p>
     *
     * @throws IllegalArgumentException if a binary value has no form of the declared type
     * @throws RuntimeException if the codec, the JSON reader, or an element conversion rejects the value, for example with a
     *         {@code NumberFormatException}, {@code ParsingException}, or {@code DateTimeParseException}
     */
    static Object convertMismatchedValue(final Object value, final Type<?> targetType, final MappingContext context) {
        final Type<?> elementType = targetType.isObjectArray() || targetType.isCollection() ? ContainerTypes.element(targetType) : null;

        if (value instanceof ByteBuffer || value instanceof byte[]) {
            if (elementType != null && acceptsWholeBinary(elementType)) {
                return convertNativeContainer(singletonList(value), targetType, context);
            } else if (elementType != null) {
                Type<?> leaf = nativeType(elementType);
                while (isGenericWrapper(leaf)) {
                    leaf = nativeType(leaf.parameterTypes().getFirst());
                }
                if (!leaf.isCollection() && !leaf.isMap() && !leaf.isBean() && !leaf.isArray()) {
                    return convertNativeContainer(byteValues(value), targetType, context);
                }
            }

            // N.convert would return null for a ByteBuffer.
            throw new IllegalArgumentException("Cannot convert a binary value to " + targetType.name());
        }

        if (elementType != null) {
            TypedJson.checkSingletonTarget(targetType);
            return convertNativeContainer(singletonList(value), targetType, context);
        } else if (needsNumberInference(targetType)) {
            return readJsonScalar(N.toJson(readableBytesOfNestedBuffers(value)), targetType);
        } else if (value instanceof Number || value instanceof Boolean) {
            // Read the token as JSON does: a type's text codec read 1 as the text "1", an ambiguous date or the character '1'.
            final List<?> result = N.fromJson(N.toJson(singletonList(value)), JsonDeserConfig.create().setElementType(targetType), List.class);
            return result.get(0);
        }

        return targetType.valueOf(N.toJson(readableBytesOfNestedBuffers(value)));
    }

    /**
     * Prepares a single value for conversion as a container element.
     *
     * @param value the only element, possibly {@code null}
     * @return a mutable one-element list
     */
    protected static List<Object> singletonList(final Object value) {
        final List<Object> result = new ArrayList<>(1);
        result.add(value);
        return result;
    }

    /**
     * Returns whether a collection element of this type holds a whole binary value: {@code byte[]}, {@link ByteBuffer}, or
     * {@code Object}, possibly enclosed in supported generic wrappers.
     */
    static boolean acceptsWholeBinary(Type<?> type) {
        while (isGenericWrapper(type)) {
            type = type.parameterTypes().get(0);
        }

        final Class<?> cls = type.javaType();
        return cls == byte[].class || cls == ByteBuffer.class || cls == Object.class;
    }

    /**
     * Returns the bytes of a byte array, or the remaining bytes of a ByteBuffer without consuming it, as a list.
     */
    private static List<Byte> byteValues(final Object binary) {
        if (binary instanceof final byte[] array) {
            final List<Byte> result = new ArrayList<>(array.length);

            for (final byte b : array) {
                result.add(b);
            }

            return result;
        }

        final ByteBuffer buffer = (ByteBuffer) binary;
        final List<Byte> result = new ArrayList<>(buffer.remaining());

        for (int i = buffer.position(), end = buffer.limit(); i < end; i++) {
            result.add(buffer.get(i));
        }

        return result;
    }

    /**
     * Returns whether {@code convertValue} must handle a binary conversion that {@code N.convert} gets wrong:
     * SDK v1's ByteBuffer to byte[] (unsupported), SDK v2's byte[] to ByteBuffer (write-mode buffer), or Base64
     * text to ByteBuffer (positioned after the bytes).
     */
    private static boolean isBinaryConversion(final Object value, final Class<?> targetClass) {
        return targetClass == byte[].class ? value instanceof ByteBuffer
                : value instanceof byte[] ? !targetClass.isInstance(value) && targetClass.isAssignableFrom(ByteBuffer.class)
                        : targetClass == ByteBuffer.class && value instanceof String;
    }

    /**
     * Encodes a bean, a String-keyed map or alternating name/value pairs for a put or update. The SDK-specific
     * encoder returns a non-null attribute even for an explicit null. Null bean properties are omitted.
     *
     * @param <V> the encoded attribute or update type
     * @param entity the bean, map or alternating name/value array
     * @param namingPolicy the transformation for names without an explicit column mapping
     * @param encoder the SDK-specific value encoder
     * @return a mutable map keyed by the resolved attribute names
     * @throws IllegalArgumentException if the source or naming policy is missing, the source is unsupported,
     *         a name is empty, the name/value array is invalid, or distinct names resolve to the same attribute
     * @throws ClassCastException if a non-null map key is not a string
     */
    protected static <V> Map<String, V> encodeAttributes(final Object entity, final NamingPolicy namingPolicy, final Function<Object, V> encoder) {
        N.checkArgNotNull(entity, cs.entity);
        N.checkArgNotNull(namingPolicy, cs.namingPolicy);

        // Collapse repeated literal names before converting values, as documented by asProps. Distinct names
        // that a naming policy or @Column turns into the same attribute must never silently overwrite each other.
        final Object source = entity instanceof final Object[] pairs ? asProps(pairs) : entity;
        if (source instanceof final Map<?, ?> map) {
            // Even an @Entity-annotated Map represents its entries, not the bean properties of the Map itself.
            final boolean keepNames = namingPolicy == NamingPolicy.CAMEL_CASE || namingPolicy == NamingPolicy.NO_CHANGE;
            final Map<String, V> attributes = N.newLinkedHashMap(map.size());

            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                final String name = N.checkArgNotEmpty((String) entry.getKey(), cs.attrName);
                final String attribute = keepNames ? name : N.checkArgNotEmpty(namingPolicy.convert(name), cs.attrName);
                putAttribute(attributes, attribute, encoder.apply(entry.getValue()));
            }

            return attributes;
        }

        final Class<?> cls = source.getClass();
        if (!Beans.isBeanClass(cls)) {
            throw new IllegalArgumentException("Unsupported type: " + ClassUtil.getCanonicalClassName(cls)
                    + ". Only entity classes with getter/setter methods, Map<String, Object>, or Object[] name-value pairs are supported");
        }

        final BeanInfo beanInfo = ParserUtil.getBeanInfo(cls);
        validAttributes.get(namingPolicy).get(cls);
        final Map<String, V> attributes = N.newLinkedHashMap(beanInfo.propInfoList.size());

        for (final PropInfo property : beanInfo.propInfoList) {
            final Object value = property.getPropValue(source);
            if (value != null) {
                attributes.put(getAttrName(property, namingPolicy), encoder.apply(value));
            }
        }

        return attributes;
    }

    private static <V> void putAttribute(final Map<String, V> attributes, final String name, final V value) {
        if (attributes.put(name, value) != null) {
            throw new IllegalArgumentException("Multiple names map to DynamoDB attribute '" + name + "'");
        }
    }

    /**
     * Resolves the DynamoDB attribute name for a bean property.
     *
     * <p>Returns the {@code @Column} name when present; otherwise applies the naming policy to the
     * property name ({@link NamingPolicy#CAMEL_CASE} keeps the name unchanged).</p>
     *
     * @param propInfo the bean property metadata
     * @param namingPolicy the naming policy to apply when no {@code @Column} name is present
     * @return the nonempty attribute name to use for the property
     * @throws IllegalArgumentException if the naming policy produces an empty attribute name
     */
    protected static String getAttrName(final PropInfo propInfo, final NamingPolicy namingPolicy) {
        if (propInfo.columnName.isPresent()) {
            return propInfo.columnName.get();
        } else if (namingPolicy == NamingPolicy.CAMEL_CASE || namingPolicy == NamingPolicy.NO_CHANGE) {
            return propInfo.name;
        } else {
            // Called for every property of every written entity; NamingPolicy.convert is pure but uncached (~100 ns and
            // an allocation per call). Keys are bean property names, so each cache is bounded by the bean metadata.
            return N.checkArgNotEmpty(attrNamePool.get(namingPolicy).computeIfAbsent(propInfo.name, namingPolicy::convert), cs.attrName);
        }
    }

    /**
     * Resolves the table for a cached mapper. A map is always written from its entries, so it cannot
     * supply bean key properties even when the class has an entity annotation.
     *
     * @param entityClass the declared entity class
     * @param executorName the executor to name in the error for a missing table
     * @return the annotated table name
     * @throws IllegalArgumentException if the class is not an entity or has no table
     */
    protected static String entityTable(final Class<?> entityClass, final String executorName) {
        checkEntityClass(entityClass);
        final BeanInfo info = ParserUtil.getBeanInfo(entityClass);

        if (info.tableName.isEmpty()) {
            throw new IllegalArgumentException("Entity class " + ClassUtil.getCanonicalClassName(entityClass)
                    + " must be annotated with @Table (com.landawn.abacus.annotation, javax.persistence, or jakarta.persistence). Alternatively, use "
                    + executorName + ".mapper(Class<T> targetEntityClass, String tableName, NamingPolicy namingPolicy)");
        }

        return info.tableName.get();
    }

    /**
     * Validates the tables in a batch request. Table names are the keys of the map, so this method
     * cannot supply a default table name.
     *
     * @param tableName the mapper's table name
     * @param requestItems items grouped by table, possibly {@code null}
     * @throws IllegalArgumentException if any requested table is different
     */
    protected static void checkBatchTables(final String tableName, final Map<String, ?> requestItems) {
        if (requestItems != null) {
            for (final String name : requestItems.keySet()) {
                checkTableName(tableName, name);
            }
        }
    }

    /**
     * Validates that a request targets the mapper's table.
     *
     * @param tableName the mapper's table name
     * @param requestedName the explicit name from the request
     * @throws IllegalArgumentException if the names differ
     */
    protected static void checkTableName(final String tableName, final String requestedName) {
        if (!tableName.equals(requestedName)) {
            throw new IllegalArgumentException("Table name mismatch: request has '" + requestedName + "' but mapper expects '" + tableName + "'");
        }
    }

    private static void checkEntityClass(final Class<?> entityClass) {
        N.checkArgNotNull(entityClass, cs.targetEntityClass);
        N.checkArgument(Beans.isBeanClass(entityClass) && !Map.class.isAssignableFrom(entityClass), "{} is not an entity class with getter/setter method",
                ClassUtil.getCanonicalClassName(entityClass));
    }

    /**
     * Metadata and write rules shared by all DynamoDB mappers. The SDK supplies its attribute encoders.
     *
     * @param <T> the declared entity type
     */
    protected static final class EntityMapping<T> {
        private final Class<T> entityClass;
        private final BeanInfo entityInfo;
        private final NamingPolicy policy;
        private final List<PropInfo> keys;
        private final List<String> names;
        private final Set<Class<?>> checkedSubclasses;
        private volatile boolean readable;

        /**
         * Resolves key properties and checks the declared class for ambiguous attribute names.
         *
         * @param targetEntityClass a bean class with one or two key properties
         * @param namingPolicy the naming policy, defaulting to {@link NamingPolicy#CAMEL_CASE}
         * @param checkedSubclasses a thread-safe set of previously validated subclasses, initially empty
         * @throws IllegalArgumentException for an invalid entity, key definition or attribute name
         */
        public EntityMapping(final Class<T> targetEntityClass, final NamingPolicy namingPolicy, final Set<Class<?>> checkedSubclasses) {
            checkEntityClass(targetEntityClass);

            final List<String> ids = QueryUtil.idPropNames(targetEntityClass);

            if (ids.isEmpty() || ids.size() > 2) {
                throw new IllegalArgumentException("A DynamoDB primary key requires one partition-key property and may have one sort-key property, but found "
                        + ids.size() + " ID properties " + ids + " in class: " + ClassUtil.getCanonicalClassName(targetEntityClass));
            }

            this.checkedSubclasses = checkedSubclasses;
            entityClass = targetEntityClass;
            entityInfo = ParserUtil.getBeanInfo(targetEntityClass);
            policy = namingPolicy == null ? NamingPolicy.CAMEL_CASE : namingPolicy;

            final PropInfo first = entityInfo.getPropInfo(ids.get(0));
            final String name = getAttrName(first, policy);

            if (ids.size() == 1) {
                keys = List.of(first);
                names = List.of(name);
            } else {
                final PropInfo second = entityInfo.getPropInfo(ids.get(1));
                final String secondName = getAttrName(second, policy);

                if (name.equals(secondName)) {
                    throw new IllegalArgumentException("ID properties " + ids + " in " + ClassUtil.getCanonicalClassName(targetEntityClass)
                            + " both map to DynamoDB key attribute '" + name + "'");
                }

                keys = List.of(first, second);
                names = List.of(name, secondName);
            }

            checkNoKeyAttributeAlias(entityInfo, keys, names, policy);
        }

        /**
         * Checks construction only on the first read. Write-only entities can still be put, updated or deleted.
         *
         * @return the entity class to pass to a read operation
         * @throws IllegalArgumentException if instances cannot be constructed
         */
        public Class<T> readTargetClass() {
            if (!readable) {
                checkReadableEntityClass(entityInfo);
                readable = true;
            }

            return entityClass;
        }

        /**
         * Validates and encodes an entity key in declaration order.
         *
         * @param <V> the SDK's attribute-value type
         * @param entity the source entity
         * @param encoder validates and converts a key name and value
         * @return the primary key attributes, in a map that lists the partition key first and then the sort key, if any
         */
        public <V> Map<String, V> key(final T entity, final BiFunction<String, Object, V> encoder) {
            N.checkArgNotNull(entity, cs.entity);
            // Partition key first, then sort key, as item() writes them: a hash map listed a composite key in hash order.
            final Map<String, V> key = N.newLinkedHashMap(names.size());

            for (int i = 0; i < names.size(); i++) {
                key.put(names.get(i), keyValue(entity, i, encoder));
            }

            return key;
        }

        private <V> V keyValue(final T entity, final int index, final BiFunction<String, Object, V> encoder) {
            return encoder.apply(names.get(index), keys.get(index).getPropValue(entity));
        }

        /**
         * Encodes a put without allocating a separate key map or reading a key getter twice.
         *
         * @param <V> the SDK's attribute-value type
         * @param entity the source entity
         * @param keyEncoder validates and converts a key name and value
         * @param encoder converts non-key values
         * @return all key attributes and non-null properties
         */
        public <V> Map<String, V> item(final T entity, final BiFunction<String, Object, V> keyEncoder, final Function<Object, V> encoder) {
            N.checkArgNotNull(entity, cs.entity);
            final V first = keyValue(entity, 0, keyEncoder);
            final V second = keys.size() == 2 ? keyValue(entity, 1, keyEncoder) : null;
            final Map<String, V> attributes = attributes(entity, first, second, encoder, Fn.identity(), false);

            // A subclass may omit or rename the ID property, or implement Map. The table's key is always authoritative.
            if (entity.getClass() != entityClass) {
                attributes.put(names.get(0), first);
                if (keys.size() == 2) {
                    attributes.put(names.get(1), second);
                }
            }

            return attributes;
        }

        /**
         * Excludes key attributes from updates, reusing validated values for any subclass aliases.
         *
         * @param <V> the SDK's attribute-value type
         * @param <U> the SDK's attribute-update type
         * @param entity the source entity
         * @param key the already validated key attributes
         * @param encoder converts non-key values
         * @param keyUpdate adapts a renamed key property to an update
         * @return updates for non-null, non-key attributes
         */
        public <V, U> Map<String, U> updates(final T entity, final Map<String, V> key, final Function<Object, U> encoder, final Function<V, U> keyUpdate) {
            N.checkArgNotNull(entity, cs.entity);
            return attributes(entity, key.get(names.get(0)), keys.size() == 2 ? key.get(names.get(1)) : null, encoder, keyUpdate, true);
        }

        private <V, R> Map<String, R> attributes(final T entity, final V first, final V second, final Function<Object, R> encoder,
                final Function<V, R> encodeKey, final boolean update) {
            final Class<?> type = entity.getClass();
            final boolean subclass = type != entityClass;

            if (subclass && (entity instanceof Map || !Beans.isBeanClass(type))) {
                final Map<String, R> attributes = encodeAttributes(entity, policy, encoder);
                if (update) {
                    for (final String name : names) {
                        attributes.remove(name);
                    }
                }
                return attributes;
            }

            final BeanInfo info = subclass ? ParserUtil.getBeanInfo(type) : entityInfo;

            if (subclass && !checkedSubclasses.contains(type)) {
                checkNoKeyAttributeAlias(info, keys, names, policy);
                checkedSubclasses.add(type);
            }

            final Map<String, R> attributes = N.newLinkedHashMap(info.propInfoList.size());
            final PropInfo primary = keys.get(0);
            final PropInfo secondary = keys.size() == 2 ? keys.get(1) : null;

            for (final PropInfo property : info.propInfoList) {
                // Subclasses have their own metadata objects. Match those keys by property name to reuse the
                // validated value even when a getter changes on its second call or a subclass renames the column.
                final boolean isFirst = property == primary || (subclass && property.name.equals(primary.name));
                if (isFirst || property == secondary || (subclass && secondary != null && property.name.equals(secondary.name))) {
                    final String name = subclass ? getAttrName(property, policy) : names.get(isFirst ? 0 : 1);
                    if (!update || (subclass && !names.contains(name))) {
                        attributes.put(name, encodeKey.apply(isFirst ? first : second));
                    }
                } else {
                    final Object value = property.getPropValue(entity);
                    if (value != null) {
                        attributes.put(getAttrName(property, policy), encoder.apply(value));
                    }
                }
            }

            return attributes;
        }
    }

    /**
     * Returns the mapper's batch results or a new mutable list when the response omits that table.
     *
     * @param <T> the result row type
     * @param response the converted batch response, possibly {@code null}
     * @param tableName the table selected by the mapper
     * @return the rows for that table
     */
    protected static <T> List<T> tableRows(final Map<String, List<T>> response, final String tableName) {
        final List<T> rows = response == null ? null : response.get(tableName);
        return rows == null ? new ArrayList<>() : rows;
    }

    /**
     * Checks for duplicate attribute names, including aliases of the mapper's primary keys on a subclass.
     *
     * <p>Such a mapping is ambiguous: an item has one attribute per name, so a put would write that property's value over the
     * validated key value, bypassing the key checks, while an update would have to drop the property. The mapper therefore
     * refuses the class instead of picking one meaning.</p>
     *
     * @param beanInfo the metadata of the entity class (the mapper's class, or the runtime subclass of a mapped entity)
     * @param keyPropInfos the mapper's ID properties; matched by property name, so the same-named property of a subclass counts as
     *        the ID property
     * @param keyAttrNames the DynamoDB key attribute names of {@code keyPropInfos}, in the same order
     * @param namingPolicy the mapper's naming policy
     * @throws IllegalArgumentException if two properties map to one attribute, a non-ID property aliases a key, or a name is empty
     */
    protected static void checkNoKeyAttributeAlias(final BeanInfo beanInfo, final List<PropInfo> keyPropInfos, final List<String> keyAttrNames,
            final NamingPolicy namingPolicy) throws IllegalArgumentException {
        // Validate the schema once per mapper and runtime subclass. Checking only non-null values during a write
        // would let the same mapper store two different properties in one column on successive requests.
        final Map<String, String> properties = HashMap.newHashMap(beanInfo.propInfoList.size());
        for (final PropInfo propInfo : beanInfo.propInfoList) {
            final String attribute = getAttrName(propInfo, namingPolicy);
            final boolean key = !keyPropInfos.isEmpty()
                    && (propInfo.name.equals(keyPropInfos.get(0).name) || (keyPropInfos.size() == 2 && propInfo.name.equals(keyPropInfos.get(1).name)));
            final int keyIndex = key ? -1 : keyAttrNames.indexOf(attribute);

            if (keyIndex >= 0) {
                throw new IllegalArgumentException("Property '" + propInfo.name + "' of " + ClassUtil.getCanonicalClassName(beanInfo.clazz)
                        + " maps to DynamoDB key attribute '" + keyAttrNames.get(keyIndex) + "' of ID property '" + keyPropInfos.get(keyIndex).name
                        + "'; a put would write its value over the key. Give it another @Column name");
            }

            final String previous = properties.put(attribute, propInfo.name);
            if (previous != null) {
                throw new IllegalArgumentException("Properties '" + previous + "' and '" + propInfo.name + "' of "
                        + ClassUtil.getCanonicalClassName(beanInfo.clazz) + " both map to DynamoDB attribute '" + attribute + "'");
            }
        }
    }

    /**
     * Rejects a read into a concrete entity class that abacus-common can create no instance of, with an
     * {@link IllegalArgumentException} that names the class and the remedy instead of abacus-common's
     * {@link UnsupportedOperationException}. A mapper calls it before its first read (writes do not need an instance).
     *
     * <p>abacus-common creates a bean through its no-args constructor (a private one included) only when the class also has a
     * setter or a public non-final field, and the constructor can be invoked. Any other class is immutable to it, even with a
     * no-args constructor, and is built through a builder, a record's canonical constructor, or a constructor taking all its
     * properties (or, failing that, if it has computed getter-only properties, its field-backed properties) in declaration
     * order. An immutable class with none of these fails every read with {@link UnsupportedOperationException}, whatever the
     * item holds. An abstract class or an interface is not checked here.</p>
     *
     * @param beanInfo the metadata of the mapper's entity class
     * @throws IllegalArgumentException if the class is concrete and no item can be read into it
     */
    protected static void checkReadableEntityClass(final BeanInfo beanInfo) throws IllegalArgumentException {
        final Class<?> cls = beanInfo.clazz;

        // putItem can write a class that has only getters and a no-args constructor, but every read of it fails. Try the
        // read's own first step: for an immutable class without a builder, createBeanResult() runs no application code and
        // throws exactly when no constructor over the properties exists. A builder factory is application code, so a
        // builder-based class is not checked.
        if (!beanInfo.isImmutable || Modifier.isAbstract(cls.getModifiers()) || Beans.getBuilderInfo(cls) != null) {
            return;
        }

        try {
            beanInfo.createBeanResult();
        } catch (final UnsupportedOperationException e) {
            throw new IllegalArgumentException("No item can be read into entity class " + ClassUtil.getCanonicalClassName(cls)
                    + ": abacus-common treats it as immutable (it has neither a setter nor a public non-final field, or no no-args"
                    + " constructor that can be invoked), and it has neither a builder nor a constructor taking all its properties (or,"
                    + " if it has computed getter-only properties, its field-backed properties) in declaration order. Add setters with a"
                    + " no-args constructor (which may be private) that does not throw, a builder, or such a constructor", e);
        }
    }

    private static final Map<NamingPolicy, Map<String, String>> attrNamePool = new EnumMap<>(NamingPolicy.class);
    private static final Map<NamingPolicy, ClassValue<Boolean>> validAttributes = new EnumMap<>(NamingPolicy.class);

    static {
        for (final NamingPolicy namingPolicy : NamingPolicy.values()) {
            attrNamePool.put(namingPolicy, new ConcurrentHashMap<>());
            // Two properties can share one attribute even when one of them is null today.
            // Validate each static writer's full schema once per class and naming policy.
            validAttributes.put(namingPolicy, new ClassValue<>() {
                @Override
                protected Boolean computeValue(final Class<?> type) {
                    checkNoKeyAttributeAlias(ParserUtil.getBeanInfo(type), List.of(), List.of(), namingPolicy);
                    return Boolean.TRUE;
                }
            });
        }
    }

    /**
     * Returns whether an item container constrains its values or its native String map keys.
     * Unconstrained Object slots retain their decoded values, including binary values, as-is.
     */
    private static boolean isElementConversionNeeded(final Type<?> propType) {
        final List<Type<?>> arguments = ContainerTypes.arguments(propType);
        if (propType.isMap()) {
            final Class<?> keyClass = arguments.getFirst().javaType();
            final Class<?> valueClass = arguments.getLast().javaType();

            return valueClass != Object.class || (keyClass != String.class && keyClass != Object.class);
        }

        return arguments.getFirst().javaType() != Object.class;
    }
}
