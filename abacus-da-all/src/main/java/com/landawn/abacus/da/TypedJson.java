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

import java.lang.reflect.ParameterizedType;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.text.DecimalFormat;
import java.text.DecimalFormatSymbols;
import java.text.ParsePosition;
import java.util.BitSet;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Queue;
import java.util.Set;
import java.util.SortedMap;
import java.util.TimeZone;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.function.BiFunction;
import java.util.function.IntFunction;
import java.util.function.Predicate;

import com.landawn.abacus.annotation.Internal;
import com.landawn.abacus.annotation.JsonXmlConfig;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.parser.JsonDeserConfig;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.parser.ParserUtil.BeanInfo;
import com.landawn.abacus.parser.ParserUtil.PropInfo;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.BiMap;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.HBaseColumn;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.Immutable;
import com.landawn.abacus.util.ImmutableBiMap;
import com.landawn.abacus.util.ImmutableMap;
import com.landawn.abacus.util.ImmutableSet;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.Strings;
import com.landawn.abacus.util.function.TriFunction;

/**
 * Reads JSON stored by the database adapters. Most types use the standard codec. For schemas
 * containing abstract numbers, formatted wrappers, bound container subclasses or typed map keys,
 * keep each token's source until its destination is known. An intermediate double can round a
 * decimal or merge distinct keys. An {@code Iterable<T>} declaration reads as a {@code List<T>},
 * including when it is a nested container element. Each level resolves its own type so a
 * quoted singleton inside an iterable keeps the same meaning as an explicit array element.
 * If a container rejects an element, the error describes complex values by their Java types.
 * This preserves the original insertion error even when formatting a value would fail.
 */
@Internal
public final class TypedJson {
    // Annotation patterns are shared, but exact and floating-point parsing require different formatter settings.
    private static final Map<String, ThreadLocal<DecimalFormat>> exactNumberFormatPool = new ConcurrentHashMap<>();
    private static final Map<String, ThreadLocal<DecimalFormat>> numberFormatPool = new ConcurrentHashMap<>();
    private static final ContainerTypes.Cache<Type<?>, Boolean> formattedJsonTypePool = new ContainerTypes.Cache<>();

    // Store only property names and format choices. A PropInfo or a parameterized key can keep
    // a whole binding's classes alive long after the reader has evicted its metadata.
    private static final ClassValue<Map<String, PropertyFormats>> propertyFormats = new ClassValue<>() {
        @Override
        protected Map<String, PropertyFormats> computeValue(final Class<?> owner) {
            return new ConcurrentHashMap<>();
        }
    };
    // The writer can emit an array or object directly as a map key. Preserve its text too:
    // resolving the key as an untyped List or Map first would already have rounded its numbers.
    private static final JsonDeserConfig STRING_MAP_VALUE_DESER_CONFIG = JsonDeserConfig.create().setMapKeyType(String.class).setMapValueType(String.class);
    private static final JsonDeserConfig STRING_ELEMENT_DESER_CONFIG = JsonDeserConfig.create().setElementType(String.class);
    private static final Type<?> TEXT_TYPE = N.typeOf(String.class);
    private static final Type<?> DATE_TYPE = N.typeOf(java.util.Date.class);
    private static final Type<?> TIMESTAMP_TYPE = N.typeOf(java.sql.Timestamp.class);
    private static final Type<HBaseColumn<String>> TEXT_COLUMN = Type.of("HBaseColumn<String>");
    private static final String JACKSON_FORMAT_ANNOTATION = "com.fasterxml.jackson.annotation.JsonFormat";
    // Jackson's marker for an omitted zone. As a zone ID it would silently select GMT.
    private static final String JACKSON_DEFAULT_TIME_ZONE = "##default";
    private static final String[] OPTIONAL_DATE_FORMAT_ANNOTATIONS = { "com.alibaba.fastjson2.annotation.JSONField", JACKSON_FORMAT_ANNOTATION };

    // Decoding can invoke user code that starts an unrelated read on the same thread.
    // Immutable readers keep the policies independent across nested and concurrent calls.
    private static final TypedJson STANDARD = new TypedJson(false, false, null);
    private static final TypedJson STORED = new TypedJson(true, false, null);
    private static final TypedJson KEY = STORED.keyReader;

    private final boolean storedNumbers;
    private final boolean preserveKeyText;
    private final Adapter adapter;
    private final TypedJson keyReader;
    private final BiFunction<Object, Type<?>, Object> numberDecoder = this::decodeNumber;
    private final BiFunction<Object, Type<?>, Object> tokenDecoder = (token, type) -> readToken((StoredJson) token, type);

    private TypedJson(final boolean storedNumbers, final boolean preserveKeyText, final Adapter adapter) {
        this.storedNumbers = storedNumbers;
        this.preserveKeyText = preserveKeyText;
        this.adapter = adapter;
        // Cell readers also need key precision, but retain their own non-finite number rules.
        keyReader = preserveKeyText || !storedNumbers && adapter == null ? this : new TypedJson(storedNumbers, true, adapter);
    }

    /**
     * Supplies storage-specific conversions during traversal of a single parsed document.
     * Values are converted before they are hashed or passed to a constructor.
     */
    public interface Adapter {
        /**
         * Identifies a type containing storage-specific values, including each enclosing type.
         *
         * @param type a property, element or key type
         * @return whether the reader should visit the tokens of this type
         */
        boolean handles(Type<?> type);

        /**
         * Decodes an adapted scalar or a token whose shape differs from the declared type.
         *
         * @param text unquoted scalar or source text of the unexpected object or array
         * @param type destination type after removing generic wrappers
         * @param key whether the value participates in a key or set member
         * @return the decoded value
         */
        Object readScalar(String text, Type<?> type, boolean key);

        /**
         * Determines whether to record and report duplicate set members. A lossless
         * adapter can skip the bit set and the copy-on-write set reconciliation.
         *
         * @return whether the reader must call {@link #checkSet} for duplicates
         */
        default boolean checksDuplicates() {
            return true;
        }

        /**
         * Checks whether a smaller set results from legitimate repeats or lossy conversion.
         *
         * @param input array whose decoded set contains fewer elements
         * @param omitted indexes of the input elements omitted as duplicates
         * @param type declared set type
         * @throws IllegalArgumentException if the conversion lost distinct values
         */
        void checkSet(StoredJson input, BitSet omitted, Type<?> type);
    }

    /**
     * Creates an immutable reader for stored JSON. Map keys and set members retain numeric
     * scale and entry order throughout their contents. The adapter also applies to nested keys.
     *
     * @param adapter storage-specific scalar and set handling
     * @return a thread-safe reader if the adapter is thread-safe
     */
    public static TypedJson withAdapter(final Adapter adapter) {
        return new TypedJson(true, false, Objects.requireNonNull(adapter, "adapter"));
    }

    /**
     * Creates an immutable reader for cell text and JSON using the standard number conventions.
     * Keys, set members and bidirectional map values retain significant decimal scale.
     * The adapter handles its own types before the default codec can convert an entire container.
     *
     * @param adapter scalar and set handling for this data source
     * @return a thread-safe reader if the adapter is thread-safe
     */
    public static TypedJson forCells(final Adapter adapter) {
        return new TypedJson(false, false, Objects.requireNonNull(adapter, "adapter"));
    }

    /**
     * Decodes a value with this reader's scalar and numeric conversions.
     *
     * @param value source text
     * @param type destination type
     * @return the converted value
     */
    public Object decode(final String value, final Type<?> type) {
        return readValue(value, type, null);
    }

    /**
     * Decodes with source field names for a collection whose elements came from a row.
     *
     * @param value source text
     * @param type destination type
     * @param elementFieldName mapping from index to source field, or {@code null} for ordinary diagnostics
     * @return the converted value
     */
    public Object decode(final String value, final Type<?> type, final IntFunction<String> elementFieldName) {
        return readValue(value, type, elementFieldName);
    }

    /**
     * Decodes a stored value. Readers created with {@link #withAdapter(Adapter)} or
     * {@link #forCells(Adapter)} preserve numeric scale and order throughout a composite key.
     *
     * @param value stored text
     * @param type destination type
     * @param key whether the value is part of a map key or set member
     * @return the decoded value
     */
    public Object decode(final String value, final Type<?> type, final boolean key) {
        return (key ? keyReader : this).readValue(value, type, null);
    }

    /**
     * Checks that treating one value as a singleton collection eventually reaches an element
     * that can consume that value. A recursive collection can accept a finite array but cannot
     * keep wrapping the same scalar or object at every level.
     *
     * @param type the target collection or array
     * @throws IllegalArgumentException if singleton conversion would recurse indefinitely
     */
    public static void checkSingletonTarget(final Type<?> type) {
        if (type != null && singletonTarget(type) == null) {
            throw new IllegalArgumentException("Cannot convert a single value to recursive collection " + type.name());
        }
    }

    /**
     * Resolves the scalar type that would receive a singleton wrapped in collections,
     * arrays and optional values. This includes bounds on raw or wildcard element
     * types such as {@code T extends Tree<T>}. A recursive collection can still hold a finite
     * sequence, so callers inspecting a schema may need to defer that decision.
     *
     * @param type the target type, possibly {@code null}
     * @return the final type, or {@code null} if the target is absent or recursively contains itself
     */
    public static Type<?> singletonTarget(Type<?> type) {
        Map<Class<?>, Type<?>> expanded = null;
        while (type != null) {
            if (type.isCollection()) {
                final List<Type<?>> arguments = ContainerTypes.arguments(type);
                // Even a List<T> can expand when its unbound T resolves back to the list class.
                if (ContainerTypes.hasAdjustedArguments(type, arguments)) {
                    if (expanded == null) {
                        expanded = new HashMap<>();
                    }
                    final Type<?> previous = expanded.put(type.javaType(), type);
                    // Nested<Nested<Long>> shrinks through a declared argument. A recursive
                    // Tree<T> extending List<Tree<List<T>>> never repeats the same binding.
                    if (previous != null && !containsArgument(previous, type)) {
                        return null;
                    }
                }
                type = arguments.getLast();
            } else if (type.isObjectArray()) {
                type = type.elementType();
            } else if (type.javaType().isArray()) {
                return Type.of(type.javaType().componentType());
            } else if (isGenericWrapper(type)) {
                type = type.parameterTypes().getFirst();
            } else if (type.javaType() == Iterable.class) {
                type = type.parameterTypes().isEmpty() ? N.typeOf(Object.class) : type.parameterTypes().getFirst();
            } else {
                break;
            }
        }
        return type;
    }

    /**
     * Checks whether a type occurs inside the declared type arguments or array components of an enclosing type.
     * This lets a decoder distinguish finite nesting such as {@code List<List<Long>>} from a recursive
     * container definition that keeps expanding as its element type is resolved.
     *
     * @param owner the enclosing type to inspect
     * @param type the type to look for
     * @return {@code true} if the type occurs at any depth below the enclosing type
     */
    public static boolean containsArgument(final Type<?> owner, final Type<?> type) {
        if (owner.isObjectArray()) {
            final Type<?> component = owner.elementType();
            return type.equals(component) || containsArgument(component, type);
        }
        for (final Type<?> argument : owner.parameterTypes()) {
            if (argument != owner && (argument.equals(type) || containsArgument(argument, type))) {
                return true;
            }
        }
        return false;
    }

    private boolean adapted(final Type<?> type) {
        return adapter != null && adapter.handles(type);
    }

    /**
     * Reads a structured key whose serialized spelling determines its identity. Retains the encounter order of
     * maps and sets whose declared type accepts a linked implementation, including mutable and immutable
     * bidirectional maps. Preserves trailing zeros in abstract numeric positions
     * when a double would change the spelling. Abstract numbers also accept the Java text for NaN and
     * positive and negative infinity. Null map keys follow the same rules as {@link #readStored(String, Type)}.
     * Sorted types and concrete numbers keep their own policies.
     * Callers must still compare the encoded key with the original bytes to detect noncanonical input.
     *
     * @param value stored key text
     * @param targetType declared key type, including any nested type arguments
     * @return the decoded key
     * @throws IllegalArgumentException if converted keys collide, a destination rejects an entry, or a value has a class without a text codec
     */
    public static Object readExact(final String value, final Type<?> targetType) {
        return KEY.readValue(value, targetType, null);
    }

    /**
     * Reads text produced by the Abacus value codecs, including fractions and non-finite numbers.
     * Abstract numeric map keys, bidirectional map values and set members keep significant scale so entries such as
     * {@code 1.0} and {@code 1.00} can survive a write followed by a read. Other values use ordinary
     * number inference. In an untyped slot, an unquoted {@code NaN} or infinity is a {@link Double} and
     * a quoted spelling remains a string. The same rules apply to a single element without array brackets and
     * to lists of fields without object braces. Maps nested in an untyped value also keep structured keys distinct,
     * including a list key and a string containing its JSON text. An {@link HBaseColumn}
     * carries its payload in the text following the version.
     * The payload follows the same numeric and container rules as an ordinary value of its declared type.
     *
     * <p>The writer spells both a null map key and an empty wrapper as {@code "null"}. Numeric, boolean, character, UUID,
     * date/time and structured keys read that spelling as a null innermost value. For example, an {@code Optional<Long>}
     * key becomes empty and a {@code Nullable<List<Long>>} key becomes a present null. Outer wrappers
     * are retained. String and Object keys keep the literal text, including inside wrappers.</p>
     *
     * <p>Use {@link #readExact(String, Type)} for an entire serialized row key.</p>
     *
     * @param value stored text, possibly {@code null}
     * @param targetType declared type, including any nested type arguments
     * @return the decoded value
     * @throws IllegalArgumentException if converted keys collide, the destination rejects an entry, or a value has a class without a text codec
     */
    public static Object readStored(final String value, final Type<?> targetType) {
        return STORED.readValue(value, targetType, null);
    }

    // Both a set member and the value of a bidirectional map participate in key lookups.
    private static boolean usesKeyIdentity(final Type<?> type) {
        return Set.class.isAssignableFrom(type.javaType()) || type.isMap() && RowContainers.isBiMap(type.javaType());
    }

    private static boolean needsKeyTokens(Type<?> type) {
        // A composite key needs its original order and decimal scale even when its type
        // is hidden by a wrapper. Inspect only this position to stop at recursive beans.
        while (isGenericWrapper(type) || type.javaType() == HBaseColumn.class && !type.parameterTypes().isEmpty()) {
            type = type.parameterTypes().getFirst();
        }
        return type.isMap() || type.isCollection() || type.isObjectArray() || type.isBean() || type.isObject();
    }

    private boolean readsTokens(final Type<?> type) {
        // Pass the declaration to requiresTypedRead. An unwrapped Number can use scalar
        // inference, but a column containing a Number also needs its version decoded.
        return this != keyReader && usesKeyIdentity(type) || preserveKeyText && needsKeyTokens(type) || adapted(type) || requiresTypedRead(type);
    }

    /**
     * Reads a stored token, container or bean with the full generic type supplied by the adapter.
     *
     * <p>A value of a class without a text codec, such as {@code Year}, is rejected. A plain list or string-keyed map of such a
     * class ({@code List<Year>}) is read by the standard JSON codec, which leaves the text in it.</p>
     *
     * @param value stored text, possibly {@code null}
     * @param targetType declared destination type
     * @return the decoded value
     * @throws IllegalArgumentException if different map keys have the same converted value, or a value has a class without a text codec such as {@code Year}
     */
    public static Object read(final String value, final Type<?> targetType) {
        return read(value, targetType, null);
    }

    /**
     * Reads a JSON value with optional source field names for reporting rejected elements.
     * Names apply only to the immediate container. A nested container has its own indexes.
     *
     * @param value stored JSON text
     * @param targetType declared destination type
     * @param elementFieldName resolves a collection index to its source field, or {@code null} for ordinary diagnostics.
     *        Maps use the original field name before key conversion.
     * @return the decoded value
     * @throws IllegalArgumentException if converted keys collide, the destination rejects a decoded entry, or a value has a class without a text codec
     */
    public static Object read(final String value, final Type<?> targetType, final IntFunction<String> elementFieldName) {
        return STANDARD.readValue(value, targetType, elementFieldName);
    }

    // Only replace the current Iterable. Replacing its nested iterables too lets the
    // ordinary List codec reinterpret a quoted singleton, e.g. "1" as a numeric epoch.
    private static Type<?> containerType(final Type<?> type) {
        if (type.javaType() != Iterable.class) {
            return type;
        }
        // JSON<Iterable<T>> has Iterable<T> as its argument, not T. Keep the text codec around the rewritten List<T>.
        if (ContainerTypes.isTextCodec(type)) {
            return ContainerTypes.iterableAsList(type);
        }

        return type.parameterTypes().isEmpty() ? N.typeOf(List.class) : ContainerTypes.listOf(type.parameterTypes().getFirst());
    }

    @SuppressWarnings("unchecked")
    private Object readValue(final String value, final Type<?> declaredType, final IntFunction<String> elementFieldName) {
        final Type<?> targetType = containerType(declaredType);
        if (value == null) {
            return targetType.defaultValue();
        }
        final boolean custom = adapted(targetType);
        if (custom && isGenericWrapper(targetType)) {
            return ValueWrappers.wrapElement(targetType.javaType(), readValue(value, targetType.parameterTypes().getFirst(), elementFieldName));
        }
        final Class<?> scalar = unwrappedClass(targetType);
        if (scalar == HBaseColumn.class && readsTokens(targetType)) {
            return readColumn(value, targetType);
        } else if (custom && !needsKeyTokens(targetType)) {
            // A scalar codec owns its text, even if an invalid value starts with a bracket.
            return adapter.readScalar(value, targetType, preserveKeyText);
        } else if (scalar == Number.class) {
            return readJsonScalar(value, targetType);
        }

        final String text = value.strip();
        if (text.isEmpty() || text.charAt(0) != '[' && text.charAt(0) != '{') {
            if (!custom && "null".equals(text) && (targetType.isCollection() || targetType.isObjectArray() || isGenericWrapper(targetType)
                    && (Collection.class.isAssignableFrom(scalar) || Object[].class.isAssignableFrom(scalar) || scalar == Iterable.class))) {
                // CollectionType.valueOf("null") wraps unbracketed "null" into [null] (and throws NPE on TreeSet).
                // Treat bare "null" consistently with Map/Bean/Number as the target's default empty/null value.
                return targetType.defaultValue();
            }
            // Bare "null" denotes an absent container/wrapper, not a singleton collection containing null.
            if (!text.isEmpty() && !"null".equals(text)
                    && (custom || needsKeyTokens(targetType) && (readsTokens(targetType) || hasDynamicTokens(targetType, text)))) {
                // The general codec also accepts unbracketed elements and unbraced field lists.
                // Index them before that codec can round a number or merge converted keys.
                if (isGenericWrapper(targetType)) {
                    return ValueWrappers.wrapElement(targetType.javaType(), readValue(value, targetType.parameterTypes().getFirst(), elementFieldName));
                }
                if (targetType.isCollection() || targetType.isObjectArray()) {
                    return readStructure(StoredJson.parse("[" + text + "]"), targetType, elementFieldName);
                }
                if ((targetType.isMap() || targetType.isBean()) && text.indexOf(':') >= 0) {
                    return readStructure(StoredJson.parse("{" + text + "}"), targetType, elementFieldName);
                }
            }
            return custom ? adapter.readScalar(value, targetType, preserveKeyText) : checkDecoded(targetType.valueOf(value), targetType);
        }
        if (custom) {
            return readStructure(StoredJson.parse(text), targetType, elementFieldName);
        }
        // Top-level Object (or wrapped Object) does not enter any structured branch in readStructure;
        // delegate directly to avoid throwing on plain bracket-prefixed text or wasting an AST parse.
        if (scalar == Object.class || !readsTokens(targetType)) {
            // List<Object> and generic bean properties can hide map keys and non-finite
            // numbers from the type scan. Inspect before handing off the whole subtree.
            if (scalar != Object.class && hasDynamicTokens(targetType, text)) {
                return readStructure(StoredJson.parse(text), targetType, elementFieldName);
            }
            return checkDecoded(targetType.valueOf(value), targetType);
        }

        if (isGenericWrapper(targetType)) {
            return ValueWrappers.wrapElement(targetType.javaType(), readValue(text, targetType.parameterTypes().getFirst(), elementFieldName));
        }

        if (this != keyReader && usesKeyIdentity(targetType)) {
            return keyReader.readValue(text, targetType, elementFieldName);
        }

        // Keep the typed fast paths for homogeneous containers. These only need one
        // parse, even when the collection is large or the class binds its own arguments.
        if (text.charAt(0) == '{' && targetType.isMap()) {
            final List<Type<?>> arguments = ContainerTypes.arguments(targetType);
            final Type<?> valueType = arguments.getLast();
            // A bare number or a bracketed key must stay distinct from a quoted string
            // with the same text. The string-key decoder would merge them before conversion.
            if (unwrappedClass(arguments.getFirst()) != Object.class && text.indexOf('[', 1) < 0 && text.indexOf('{', 1) < 0) {
                if (needsNumberInference(valueType)) {
                    final Map<String, String> fragments = N.fromJson(text, STRING_MAP_VALUE_DESER_CONFIG, LinkedHashMap.class);
                    return convertMap(fragments, targetType, true, numberDecoder, elementFieldName != null);
                }
                if (!readsTokens(valueType) && !lacksTextCodec(valueType) && !hasDynamicTokens(valueType, text)) {
                    final JsonDeserConfig config = JsonDeserConfig.create().setMapKeyType(String.class).setMapValueType(valueType);
                    final Map<String, Object> values = N.fromJson(text, config, LinkedHashMap.class);
                    return convertMap(values, targetType, true, (item, type) -> item, elementFieldName != null);
                }
            }
        } else if (text.charAt(0) == '[' && (targetType.isCollection() || targetType.isObjectArray())) {
            final Type<?> elementType = ContainerTypes.element(targetType);
            if (needsNumberInference(elementType)) {
                final List<String> fragments = N.fromJson(text, STRING_ELEMENT_DESER_CONFIG, List.class);
                return convertElements(fragments, targetType, true, numberDecoder, elementFieldName, null);
            }
            if (!readsTokens(elementType) && !lacksTextCodec(elementType) && !hasDynamicTokens(elementType, text)) {
                final List<?> values = N.fromJson(text, JsonDeserConfig.create().setElementType(elementType), List.class);
                return convertElements(values, targetType, true, (item, type) -> item, elementFieldName, null);
            }
        }

        return readStructure(StoredJson.parse(text), targetType, elementFieldName);
    }

    private boolean hasDynamicTokens(final Type<?> type, final String text) {
        return this != keyReader && needsKeyTokens(type) && StoredJson.hasDynamicTokens(text);
    }

    private Object readStructure(final StoredJson input, final Type<?> type, final IntFunction<String> elementFieldName) {
        if (isGenericWrapper(type)) {
            return ValueWrappers.wrapElement(type.javaType(), readStructure(input, type.parameterTypes().getFirst(), elementFieldName));
        }
        final Type<?> target = containerType(type);
        if (this != keyReader && usesKeyIdentity(target)) {
            return keyReader.readStructure(input, target, elementFieldName);
        }
        if (input.isObject()) {
            if (target.isBean()) {
                return readObject(input, target, null);
            }
            if (target.isMap()) {
                final Map<Object, StoredJson> entries;
                final boolean untyped = unwrappedClass(ContainerTypes.arguments(target).getFirst()) == Object.class;
                if (input.size() == 1) {
                    // Avoid hashing every descendant at each level of a nested key.
                    entries = Collections.singletonMap(mapName(input.key(0), untyped), input.get(0));
                } else {
                    entries = LinkedHashMap.newLinkedHashMap(input.size());
                    for (int i = 0; i < input.size(); i++) {
                        entries.put(mapName(input.key(i), untyped), input.get(i));
                    }
                }
                return convertMap(entries, target, true, tokenDecoder, elementFieldName != null);
            }
        } else if (input.isArray() && (target.isCollection() || target.isObjectArray())) {
            final boolean checkSet = adapter != null && adapter.checksDuplicates() && Set.class.isAssignableFrom(target.javaType()) && adapter.handles(target);
            return convertElements(input.elements(), target, true, tokenDecoder, elementFieldName, checkSet ? input : null);
        }

        if (target.isCollection() || target.isObjectArray()) {
            checkSingletonTarget(target);
            // Keep this exact token. A quoted "null" must remain text, and a comma within
            // quotes cannot introduce another element. A nested object is already indexed.
            return convertElements(Collections.singletonList(input), target, true, tokenDecoder, elementFieldName, null);
        }

        // A shape mismatch belongs to the type's own codec, including its error handling.
        return adapted(target) ? adapter.readScalar(input.source(), target, preserveKeyText) : checkDecoded(target.valueOf(input.source()), target);
    }

    /**
     * Tells whether a type is, or wraps, a class such as {@code Year} or {@code CharSequence}, whose {@link Type} returns the text or the
     * inferred number itself instead of an instance. {@code Object}, {@code Comparable} and {@code Serializable} can hold either value.
     */
    private static boolean lacksTextCodec(final Type<?> type) {
        return isGenericWrapper(type) ? lacksTextCodec(type.parameterTypes().getFirst()) : type.isObject() && !type.javaType().isAssignableFrom(Integer.class);
    }

    // Unchecked, an Optional<Year> or a Set<Year> would hold the String that its Type returned for Year, and fail with a
    // ClassCastException wherever that value is used.
    private static Object checkDecoded(final Object value, final Type<?> type) {
        final Class<?> expected = type.javaType();
        if (value == null || expected.isPrimitive()) {
            return value;
        } else if (!expected.isInstance(value)) {
            throw new IllegalArgumentException("Conversion returned " + value.getClass().getName() + " for " + expected.getTypeName());
        } else if (isGenericWrapper(type)) {
            checkDecoded(ValueWrappers.contentOf(value), type.parameterTypes().getFirst());
        }
        return value;
    }

    private Object mapName(final StoredJson key, final boolean untyped) {
        if (key.isArray() || key.isObject()) {
            return key;
        }
        if (untyped && !key.isQuoted()) {
            // The codec permits bare names. Both a and "a" denote the same String key,
            // while 1 and "1" must remain distinct until the declared key conversion.
            final Object scalar = storedNumbers ? key.storedScalar(false) : key.scalar();
            return scalar instanceof String ? scalar : key;
        }
        return key.text();
    }

    /**
     * The version is outside the payload's JSON. Let the column codec parse it, including its
     * escaping rules. The declared codec distinguishes an absent payload from an empty wrapper,
     * which would both look like null through a string view. For other values, decoding directly
     * as HBaseColumn&lt;T&gt; would try to instantiate Number or round a number nested inside T.
     */
    private Object readColumn(final String text, final Type<?> type) {
        if (isGenericWrapper(type)) {
            return ValueWrappers.wrapElement(type.javaType(), readColumn(text, type.parameterTypes().getFirst()));
        }

        final HBaseColumn<String> column = TEXT_COLUMN.valueOf(text);
        if (column == null || column.value() == null) {
            return type.valueOf(text);
        }
        return HBaseColumn.valueOf(readValue(column.value(), type.elementType(), null), column.version());
    }

    private Object decodeNumber(final Object text, final Type<?> targetType) {
        if (text == null) {
            // A bare JSON null is an absent Holder. A quoted "null" creates a present Holder of null.
            return targetType.javaType() == Holder.class ? null : targetType.defaultValue();
        }
        return readJsonScalar((String) text, targetType);
    }

    /**
     * Reads an indexed JSON object using the declared bean's aliases and visibility.
     * An adapter can decode each writable member with its own field schema, including
     * any number or date format. Duplicate wire names are visited in order.
     *
     * @param input object token
     * @param targetType destination bean type with its resolved generic arguments
     * @param decode field decoder receiving the wire name, value token and resolved property metadata,
     *        or {@code null} for this reader's ordinary conversion
     * @return the completed bean
     * @throws IllegalArgumentException if {@code input} is not an object
     */
    public Object readObject(final StoredJson input, final Type<?> targetType, final TriFunction<String, StoredJson, PropInfo, Object> decode) {
        if (!input.isObject()) {
            throw new IllegalArgumentException("Expected a JSON object for " + targetType.name());
        }
        // WHY not the declaration itself: it types the B of a Box<List<Long>, ?> (Box<A, B extends A>) Object, see ContainerTypes.
        final BeanInfo info = ContainerTypes.beanInfo(targetType);
        final Object bean = info.createBeanResult();

        // Duplicate wire names and aliases for one property must be applied in source order.
        for (int i = 0; i < input.size(); i++) {
            final StoredJson name = input.key(i);
            if (name.isObject() || name.isArray() || name.isNull()) {
                continue;
            }
            final String key = name.text();
            final PropInfo prop = writableProperty(info, key);
            if (prop == null) {
                continue;
            }

            final StoredJson value = input.get(i);
            if (decode != null) {
                prop.setPropValue(bean, decode.apply(key, value, prop));
                continue;
            }

            final PropertyFormat format = value.isArray() || value.isObject() ? PropertyFormat.NONE : propertyFormat(info, prop);
            // An Object property can hold text that looks like JSON, even an unmatched
            // opening bracket. Once quoted, it must not be interpreted as another container.
            if (format != PropertyFormat.NONE || value.isQuoted() && unwrappedClass(prop.jsonXmlType) != Object.class && !readsTokens(prop.jsonXmlType)) {
                prop.setPropValue(bean, readProperty(prop, value.text(), format));
            } else {
                prop.setPropValue(bean, readToken(value, prop.jsonXmlType));
            }
        }

        return info.finishBeanResult(bean);
    }

    private static PropInfo writableProperty(final BeanInfo info, final String key) {
        // BeanInfo already registers column aliases. A second lookup by raw class would rebuild
        // unresolved properties (including Enum<E>) even for a missing or unrelated field.
        final PropInfo prop = DottedPaths.storedProperty(info, key);
        return prop == null || prop.isSkippedOnWrite() || prop.jsonXmlExpose == JsonXmlField.Direction.SERIALIZE_ONLY ? null
                : ContainerTypes.boundedProperty(info, prop);
    }

    /**
     * Reads a JSON object already supplied as a field map. It uses the same property aliases,
     * visibility and formats as document text. The caller decodes each unformatted value with
     * its full property type, so a native buffer or single-use iterator needs no JSON round trip.
     *
     * @param fields values in source order
     * @param type the declared bean type, including its generic arguments
     * @param decode decoder for unformatted values, including nulls
     * @return the populated bean
     * @throws IllegalArgumentException if a field name is not text
     */
    public Object convertObject(final Map<?, ?> fields, final Type<?> type, final BiFunction<Object, Type<?>, Object> decode) {
        final BeanInfo info = ContainerTypes.beanInfo(type);
        final Object bean = info.createBeanResult();
        for (final var entry : fields.entrySet()) {
            if (!(entry.getKey() instanceof final String name)) {
                throw new IllegalArgumentException("Expected a JSON field name for " + type.name());
            }
            final PropInfo prop = writableProperty(info, name);
            if (prop == null) {
                continue;
            }

            final Object value = entry.getValue();
            final PropertyFormat format = value instanceof String ? propertyFormat(info, prop) : PropertyFormat.NONE;
            if (format != PropertyFormat.NONE) {
                prop.setPropValue(bean, readProperty(prop, (String) value, format));
            } else {
                prop.setPropValue(bean, decode.apply(value, prop.jsonXmlType));
            }
        }
        return info.finishBeanResult(bean);
    }

    private static boolean acceptsShape(final StoredJson token, Type<?> type) {
        while (isGenericWrapper(type)) {
            type = type.parameterTypes().getFirst();
        }
        return token.isObject() ? type.isMap() || type.isBean() : type.isCollection() || type.isObjectArray() || type.javaType() == Iterable.class;
    }

    /**
     * Decodes an indexed JSON element using its declared type. For example, an
     * {@code Object} slot keeps quoted digits as text and a bare number as a number.
     *
     * @param token stored value
     * @param type declared element, property or map value type
     * @return the converted value
     */
    public Object readToken(final StoredJson token, final Type<?> type) {
        final Class<?> target = type.javaType();
        final boolean structured = token.isObject() || token.isArray();
        // Leaf types are never wrappers, containers, beans or untyped slots, and requiresTypedRead is false for them.
        // Unless the adapter claims the type, none of the checks below can apply to the values that fill most properties.
        final boolean leaf = !structured && isLeaf(type);
        if (!leaf || adapted(type)) {
            if (!token.isNull() && isGenericWrapper(type) && (unwrappedClass(type) == Object.class || lacksTextCodec(type))) {
                // Wrapping the token's source string erases the difference between 1 and "1"
                // or a list and text beginning with a bracket.
                return ValueWrappers.wrapElement(type.javaType(), readToken(token, type.parameterTypes().getFirst()));
            }
            if (type.isObject() && target != Iterable.class) {
                // Untyped slots still have a JSON kind. Keys retain the original order and scale
                // even when an untyped array or map occurs inside a key.
                if (structured) {
                    final Type<?> shape = token.isObject() ? N.typeOf(Map.class) : N.typeOf(List.class);
                    final Object decoded = storedNumbers || preserveKeyText ? readStructure(token, shape, null) : shape.valueOf(token.source());
                    // A CharSequence or Comparable holds the JSON text, as it does if the regular codec reads the bean.
                    return !target.isInstance(decoded) && target.isAssignableFrom(String.class) ? N.toJson(decoded) : checkDecoded(decoded, type);
                }
                if (target == CharSequence.class && !token.isNull()) {
                    return token.text();
                }
                return checkDecoded(token.inferScalar(storedNumbers, preserveKeyText), type);
            }

            if (!structured && !token.isNull()) {
                final Class<?> element = unwrappedClass(type);
                // Keep a scalar inside the token reader until the nested element type is known.
                // A quoted serialized array still uses its explicit array shape. A bare stored NaN or
                // infinity in an untyped collection must stay a Double, as it does in an explicit array.
                if ((element == Iterable.class || Collection.class.isAssignableFrom(element) || Object[].class.isAssignableFrom(element))
                        && (readsTokens(type) || !token.isQuoted() && hasDynamicTokens(type, token.text()))
                        && (!token.isQuoted() || !token.text().stripLeading().startsWith("["))) {
                    return readStructure(token, type, null);
                }
            }
            if (!structured && needsNumberInference(type) && !adapted(type)) {
                return decodeNumber(token.text(), type);
            }
            // Walk the indexed tree to find maps in deeper Object slots. On a shape
            // mismatch keep the array-slot decoder below. A top-level List.valueOf
            // could otherwise silently turn an object into a singleton list.
            if (!token.isNull() && (this != keyReader && structured && acceptsShape(token, type) || readsTokens(type))) {
                if (structured) {
                    return readStructure(token, type, null);
                }
                return readValue(token.text(), type, null);
            }
        }
        if (leaf) {
            // These are the results of the array slot below, without a parser call for each value.
            if (token.isNull()) {
                return type.defaultValue();
            }
            if (token.isQuoted()) {
                final String text = token.text();
                if (target == String.class) {
                    return text;
                }
                final char[] chars = text.toCharArray();
                return type.valueOf(chars, 0, chars.length);
            }
            final Object scalar = readBareLeaf(token, type);
            if (scalar != null) {
                return scalar;
            }
        }

        // Array slots preserve JSON semantics. For instance, a bare number can be an
        // epoch or a character code point, whereas its quoted counterpart is text.
        final List<?> result = N.fromJson("[" + token.source() + "]", JsonDeserConfig.create().setElementType(type), List.class);
        return checkDecoded(result.get(0), type);
    }

    private static boolean isLeaf(final Type<?> type) {
        final Class<?> target = type.javaType();
        // Text and unquoted dates are read without their codec. Another codec for the same class, such as an application's
        // epoch seconds declared with @Type, still has to read its own value.
        return type.isPrimitive() || type.isPrimitiveWrapper() || type == TEXT_TYPE || type == DATE_TYPE || type == TIMESTAMP_TYPE || target == BigDecimal.class
                || target == BigInteger.class;
    }

    /**
     * Reads the usual unquoted spellings of a leaf value directly from the token.
     *
     * @param token an unquoted scalar other than null
     * @param type a leaf type
     * @return the value, or {@code null} if the codec has to read the spelling or report its range or format error
     */
    private static Object readBareLeaf(final StoredJson token, final Type<?> type) {
        final Class<?> target = type.isPrimitive() ? ClassUtil.wrap(type.javaType()) : type.javaType();
        final boolean small = token.isSmallInteger();
        if (target == BigDecimal.class || target == Double.class && !small || target == Float.class && !small) {
            // Hexadecimal and suffixed spellings are not decimal literals. The codec has its own rules for them.
            final String text = token.text();
            return small || NumberText.isDecimalLiteral(text) ? type.valueOf(text) : null;
        }
        if (small) {
            final long value = token.smallIntegerValue();
            if (target == Long.class) {
                return value;
            } else if (target == Integer.class) {
                return (int) value == value ? (Object) (int) value : null;
            } else if (target == Double.class) {
                return (double) value;
            } else if (target == Float.class) {
                return (float) value;
            } else if (target == Short.class) {
                return (short) value == value ? (Object) (short) value : null;
            } else if (target == java.util.Date.class) {
                return new java.util.Date(value);
            } else if (target == java.sql.Timestamp.class) {
                return new java.sql.Timestamp(value);
            } else if (target == BigInteger.class) {
                return type.valueOf(token.text());
            }
        } else if (target == Long.class) {
            // Identifiers can have 19 digits.
            return token.scalar() instanceof final Long value ? value : null;
        } else if (target == Boolean.class) {
            // Strict: other spellings such as 1 or True keep the codec's own rules.
            final String text = token.text();
            return "true".equals(text) ? Boolean.TRUE : "false".equals(text) ? Boolean.FALSE : null;
        }
        return null;
    }

    /**
     * Tells adapters with their own scalar conversion when to use the JSON property reader.
     *
     * @param beanInfo metadata for the complete owning bean type
     * @param propInfo destination property
     * @return whether a date or number pattern applies to this property
     */
    public static boolean hasFormat(final BeanInfo beanInfo, final PropInfo propInfo) {
        return propertyFormat(beanInfo, propInfo) != PropertyFormat.NONE;
    }

    /**
     * Returns the date pattern declared on a property's field, for an adapter that formats the elements of a
     * collection or array itself. {@link PropInfo} applies a date pattern only to a single date.
     * The pattern can come from {@link JsonXmlField}, fastjson2's {@code JSONField} or Jackson's {@code JsonFormat},
     * as for a single date. A class-level pattern does not apply to containers and is not returned.
     *
     * @param beanInfo metadata of the bean that declares the property
     * @param propInfo destination property
     * @return the pattern and its time zone, or {@code null} if the field declares no date pattern
     */
    public static DateFormat elementDateFormat(final BeanInfo beanInfo, final PropInfo propInfo) {
        final JsonXmlField field = fieldJsonXmlAnnotation(propInfo);
        final String pattern = Strings.trim(fieldDateFormat(field, propInfo));
        if (Strings.isEmpty(pattern)) {
            return null;
        }

        // Match PropInfo: the field's zone takes precedence over the class default before trimming.
        String zone = field == null ? null : field.timeZone();
        if (Strings.isEmpty(zone)) {
            zone = optionalAttribute(propInfo, JACKSON_FORMAT_ANNOTATION, "timezone");
            if (JACKSON_DEFAULT_TIME_ZONE.equals(zone)) {
                zone = null;
            }
        }
        if (Strings.isEmpty(zone)) {
            final JsonXmlConfig bean = beanInfo.getAnnotation(JsonXmlConfig.class);
            zone = bean == null ? null : bean.timeZone();
        }
        zone = Strings.trim(zone);
        return new DateFormat(pattern, Strings.isEmpty(zone) ? TimeZone.getDefault() : TimeZone.getTimeZone(zone));
    }

    /**
     * A date pattern and the time zone it is read in.
     *
     * @param pattern the pattern, or {@code "long"} for epoch milliseconds
     * @param timeZone the field's or class's time zone, or the JVM default
     */
    public record DateFormat(String pattern, TimeZone timeZone) {
    }

    /**
     * Reads scalar text with the owning bean's format and the property's resolved generic type.
     *
     * @param beanInfo metadata for the complete owning bean type
     * @param propInfo destination property
     * @param value stored text
     * @return the converted property value
     */
    public static Object readProperty(final BeanInfo beanInfo, final PropInfo propInfo, final String value) {
        return STANDARD.decodeProperty(beanInfo, propInfo, value);
    }

    /**
     * Decodes a property with the owning bean's formats and this reader's scalar adapter.
     *
     * @param beanInfo metadata for the complete owning bean type
     * @param propInfo destination property
     * @param value source text
     * @return the converted property value
     */
    public Object decodeProperty(final BeanInfo beanInfo, final PropInfo propInfo, final String value) {
        final Type<?> type = propInfo.jsonXmlType;
        if (value == null || !(adapted(type) || requiresTypedRead(type) || type.javaType() == Number.class || isNumericWrapper(type))) {
            return propInfo.readPropValue(value);
        }

        return readProperty(propInfo, value, propertyFormat(beanInfo, propInfo));
    }

    private Object readProperty(final PropInfo property, final String value, final PropertyFormat format) {
        // PropInfo owns date parsing, including validation for unsupported wrapper types.
        if (value == null || format.date) {
            return property.readPropValue(value);
        }

        final Type<?> type = property.jsonXmlType;
        if (format == PropertyFormat.NONE && readsTokens(type)) {
            return readValue(value, type, null);
        }
        if (format.numberPattern != null && (type.javaType() == Number.class || isNumericWrapper(type))) {
            return parseFormattedNumber(value, format.numberPattern, type);
        }
        return needsNumberInference(type) ? readJsonScalar(value, type) : property.readPropValue(value);
    }

    /**
     * Determines whether the default codec could lose an element type, numeric precision, formats or distinct map keys.
     * This includes bean bounds resolved from the raw class or from arguments supplied separately by a custom {@link Type}.
     * It also includes an {@link HBaseColumn} of a container or bean with an {@code Object} position, whose text can hide a bare {@code NaN}.
     *
     * @param type declared type, including generic arguments
     * @return whether a JSON object or array needs token-preserving conversion
     * @throws NullPointerException if {@code type} is null
     */
    public static boolean requiresTypedRead(final Type<?> type) {
        return formattedJsonTypePool.resolve(type, t -> !needsNumberInference(t) && needsFormattedJsonRead(t, new HashMap<>(), new HashSet<>()));
    }

    /**
     * Checks a stored document for both declared and untyped positions that need the original JSON tokens.
     * A quoted field name or a string containing the word {@code Infinity} alone needs no special handling.
     *
     * @param type declared destination
     * @param text serialized document
     * @return whether to use {@link #readStored(String, Type)} in place of the regular codec
     */
    public static boolean requiresStoredRead(final Type<?> type, final String text) {
        return requiresTypedRead(type) || STORED.hasDynamicTokens(type, text);
    }

    private static boolean needsContainerRead(final Type<?> type) {
        if (type.javaType() == Iterable.class) {
            return true;
        }
        if (!type.isMap() && !type.isCollection()) {
            return false;
        }

        final List<Type<?>> arguments = ContainerTypes.arguments(type);
        // A subclass can fix, rearrange or nest its parameters. Stop at this boundary. Following
        // the resolved argument here could expand Tree extends ArrayList<Tree> forever. A read
        // resolves the next level only when there is a corresponding child in the stored data.
        // Identity-sensitive positions can be hidden in another collection or a bean.
        // The ordinary parser can collapse 1.00 and 1.000 anywhere in an untyped key.
        if (ContainerTypes.hasAdjustedArguments(type, arguments) || (usesKeyIdentity(type) && needsKeyTokens(arguments.getLast()))) {
            return true;
        }

        if (!type.isMap()) {
            return type.javaType() == EnumSet.class || RowContainers.needsCollectionFactory(type.javaType());
        }
        final Class<?> keyClass = arguments.getFirst().javaType();
        // A sorted map implementation can install its own comparator, for example one
        // that regards "key" and "KEY" as the same name even with no key conversion.
        return keyClass != String.class || SortedMap.class.isAssignableFrom(type.javaType()) || RowContainers.needsMapFactory(type.javaType());
    }

    private static boolean needsFormattedJsonRead(final Type<?> type, final Map<Class<?>, Type<?>> visiting, final Set<Type<?>> examined) {
        if (type.javaType() == Number.class || needsContainerRead(type)) {
            return true;
        }

        if (type.isObjectArray()) {
            return needsFormattedJsonRead(type.elementType(), visiting, examined);
        }
        if (type.javaType() == HBaseColumn.class && !type.parameterTypes().isEmpty()) {
            // Inside a document the payload is a quoted string, e.g. ["5:[NaN]"]. The search for dynamic tokens skips it,
            // so the declaration has to request the token reader for the Object positions of the payload.
            final Type<?> payload = type.parameterTypes().getFirst();
            return needsFormattedJsonRead(payload, visiting, examined)
                    || unwrappedClass(payload) != Object.class && holdsUntypedPosition(payload, new HashSet<>());
        }
        if (type.isCollection() || type.isMap() || isGenericWrapper(type)) {
            return !type.parameterTypes().isEmpty() && needsFormattedJsonRead(type.parameterTypes().getLast(), visiting, examined);
        } else if (!type.isBean() || examined.contains(type)) {
            return false;
        }

        if (DottedPaths.hasColumnOverrides(type.javaType())) {
            return true;
        }
        final java.lang.reflect.Type bounded = ContainerTypes.boundedBeanType(type);
        if (bounded != type.reflectType() || ContainerTypes.hasRawBoundedParent(type.javaType())) {
            // The default codec uses the original declaration. Even a raw class can gain a parameterized bound
            // (T extends List<Long>), or a custom Type can supply the arguments of Box<List<Long>, ?> separately.
            // Use readObject in both cases so quoted elements are converted using the resolved bean properties.
            return true;
        }
        final BeanInfo beanInfo = ParserUtil.getBeanInfo(bounded);
        // Check the current instantiation first; its resolved properties may already contain a numeric wrapper.
        for (final PropInfo property : beanInfo.propInfoList) {
            if (property.isSkippedOnWrite() || property.jsonXmlExpose == JsonXmlField.Direction.SERIALIZE_ONLY) {
                continue;
            }
            final JsonXmlField config = fieldJsonXmlAnnotation(property);
            if (isNumericWrapper(property.jsonXmlType) && config != null && Strings.isNotEmpty(Strings.trim(config.numberFormat()))) {
                return true;
            }
        }

        final Type<?> previous = visiting.putIfAbsent(type.javaType(), type);
        if (previous != null) {
            // A repeated class with different type arguments may gain a formatted wrapper several recurrences later.
            // Keep that fallback unless a finite scan of declarations and type arguments proves no field number
            // format is reachable. Eagerly expanding resolved types can be infinite (e.g. Node<List<T>>).
            return !previous.equals(type) && hasReachableJsonNumberFormat(type, new HashSet<>());
        }

        try {
            for (final PropInfo property : beanInfo.propInfoList) {
                if (!property.isSkippedOnWrite() && property.jsonXmlExpose != JsonXmlField.Direction.SERIALIZE_ONLY
                        && needsFormattedJsonRead(property.jsonXmlType, visiting, examined)) {
                    return true;
                }
            }

            // Siblings can share an entire subtree. Remember each completed binding for this scan
            // so a repeated declaration cannot multiply the work at every level. A raw class alone
            // would conflate Box<String> and Box<Number>.
            examined.add(type);
            return false;
        } finally {
            visiting.remove(type.javaType());
        }
    }

    /**
     * Tells whether a type is {@code Object} or has an {@code Object} element, key, value or writable property at any depth.
     * Such a position keeps a bare {@code NaN} or {@code 1} apart from its quoted text. Inspects the properties of a class once
     * and the type arguments of each occurrence, so a recursive generic bean cannot expand forever.
     */
    private static boolean holdsUntypedPosition(final Type<?> type, final Set<Class<?>> visited) {
        if (type.isObject()) {
            return true;
        } else if (type.isObjectArray()) {
            return holdsUntypedPosition(type.elementType(), visited);
        }

        final boolean container = type.isCollection() || type.isMap();
        if (!container && !type.isBean() && !isGenericWrapper(type)) {
            return false;
        }

        final List<Type<?>> arguments = type.parameterTypes();
        if (container && arguments.isEmpty()) {
            return true;
        }
        for (final Type<?> argument : arguments) {
            if (holdsUntypedPosition(argument, visited)) {
                return true;
            }
        }
        if (!type.isBean()) {
            return false;
        }
        if (anyOwnerArgument(type, argument -> holdsUntypedPosition(argument, visited))) {
            return true;
        }

        if (visited.add(type.javaType())) {
            for (final PropInfo property : ContainerTypes.beanInfo(type).propInfoList) {
                if (!property.isSkippedOnWrite() && property.jsonXmlExpose != JsonXmlField.Direction.SERIALIZE_ONLY
                        && holdsUntypedPosition(property.jsonXmlType, visited)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Conservatively finds field number formats that a changing generic cycle could make relevant. Inspect raw bean
     * declarations only once to keep the graph finite, but always inspect type arguments: a formatted bean may be
     * introduced by a recursive declaration or become a property only after several rotations. Any field format
     * keeps the fallback, even when its current raw property type is not a numeric wrapper.
     *
     * @param type the type to inspect
     * @param visited raw classes already visited on this scan
     * @return whether a nested type needs precision or format handling
     */
    public static boolean hasReachableJsonNumberFormat(final Type<?> type, final Set<Class<?>> visited) {
        if (type.javaType() == Number.class || needsContainerRead(type)) {
            return true;
        }

        if (type.isObjectArray()) {
            return hasReachableJsonNumberFormat(type.elementType(), visited);
        }

        for (final Type<?> argument : type.parameterTypes()) {
            if (hasReachableJsonNumberFormat(argument, visited)) {
                return true;
            }
        }

        if (anyOwnerArgument(type, argument -> hasReachableJsonNumberFormat(argument, visited))) {
            return true;
        }

        if (!type.isBean() || !visited.add(type.javaType())) {
            return false;
        }

        if (DottedPaths.hasColumnOverrides(type.javaType())) {
            return true;
        }
        for (final PropInfo property : ContainerTypes.beanInfo(type).propInfoList) {
            if (property.isSkippedOnWrite() || property.jsonXmlExpose == JsonXmlField.Direction.SERIALIZE_ONLY) {
                continue;
            }
            final JsonXmlField config = fieldJsonXmlAnnotation(property);
            if (config != null && Strings.isNotEmpty(Strings.trim(config.numberFormat())) || hasReachableJsonNumberFormat(property.jsonXmlType, visited)) {
                return true;
            }
        }

        return false;
    }

    /**
     * Tests the type arguments of the parameterized classes enclosing a type. A non-static member
     * class can use these arguments although its own declaration does not list them.
     *
     * @param type the possibly nested type
     * @param test check applied to each argument, innermost owner first
     * @return whether an argument passes the check, or cannot be expressed as a {@link Type} and must be assumed to pass
     */
    static boolean anyOwnerArgument(final Type<?> type, final Predicate<Type<?>> test) {
        java.lang.reflect.Type owner = type.reflectType() instanceof final ParameterizedType parameterized ? parameterized.getOwnerType() : null;
        while (owner instanceof final ParameterizedType parameterizedOwner) {
            for (final java.lang.reflect.Type argument : parameterizedOwner.getActualTypeArguments()) {
                final Type<?> argumentType;
                try {
                    argumentType = Type.of(argument);
                } catch (final RuntimeException e) {
                    // An expanding recursive owner argument cannot be represented by a finite handler.
                    return true;
                }
                if (test.test(argumentType)) {
                    return true;
                }
            }
            owner = parameterizedOwner.getOwnerType();
        }
        return false;
    }

    private static JsonXmlField fieldJsonXmlAnnotation(final PropInfo property) {
        return property.field == null ? null : property.field.getAnnotation(JsonXmlField.class);
    }

    private record PropertyFormat(String numberPattern, boolean date) {
        static final PropertyFormat NONE = new PropertyFormat(null, false);
        static final PropertyFormat DATE = new PropertyFormat(null, true);
    }

    // The field annotations are the same for all bindings of a bean. Its class-level pattern
    // applies only when the resolved property is numeric or a supported date type. Keep those
    // choices per name, and select with the current property so Box<Date> cannot affect Box<Long>.
    private record PropertyFormats(PropertyFormat ordinary, PropertyFormat numeric, PropertyFormat temporal) {
        static final PropertyFormats NONE = new PropertyFormats(PropertyFormat.NONE, PropertyFormat.NONE, PropertyFormat.NONE);
        static final PropertyFormats DATE = new PropertyFormats(PropertyFormat.DATE, PropertyFormat.DATE, PropertyFormat.DATE);

        PropertyFormat select(final PropInfo property) {
            // An explicit JSON type can override the storage type in @Type. Match the destination
            // PropInfo actually uses for JSON (class-level formats apply to direct temporal/number types;
            // field-level formats live in ordinary and apply to wrappers as well).
            final Type<?> target = property.jsonXmlType;
            if (temporal != ordinary && supportsDateFormat(target.javaType())) {
                return temporal;
            }
            return numeric != ordinary && target.isNumber() ? numeric : ordinary;
        }
    }

    private static PropertyFormat propertyFormat(final BeanInfo beanInfo, final PropInfo property) {
        final Map<String, PropertyFormats> formats = propertyFormats.get(beanInfo.clazz);
        final PropertyFormats found = formats.get(property.name);
        if (found != null) {
            return found.select(property);
        }
        return formats.computeIfAbsent(property.name, name -> resolveFormats(beanInfo, property)).select(property);
    }

    private static PropertyFormats resolveFormats(final BeanInfo beanInfo, final PropInfo property) {
        // A nonempty field annotation takes precedence before trimming. Whitespace can therefore
        // suppress a class default. This matches PropInfo, including optional date annotations.
        final JsonXmlField field = fieldJsonXmlAnnotation(property);
        final String date = fieldDateFormat(field, property);
        if (Strings.isNotEmpty(Strings.trim(date))) {
            return PropertyFormats.DATE;
        }

        final JsonXmlConfig bean = beanInfo.getAnnotation(JsonXmlConfig.class);
        final boolean classDate = date == null && bean != null && Strings.isNotEmpty(Strings.trim(bean.dateFormat()));
        final boolean fieldNumber = field != null && Strings.isNotEmpty(field.numberFormat());
        final String pattern = Strings.trim(fieldNumber ? field.numberFormat() : bean == null ? null : bean.numberFormat());
        if (!classDate && Strings.isEmpty(pattern)) {
            return PropertyFormats.NONE;
        }

        final PropertyFormat number = Strings.isEmpty(pattern) ? PropertyFormat.NONE : new PropertyFormat(pattern, false);
        final PropertyFormat ordinary = fieldNumber ? number : PropertyFormat.NONE;
        return new PropertyFormats(ordinary, number, classDate ? PropertyFormat.DATE : ordinary);
    }

    private static String fieldDateFormat(final JsonXmlField field, final PropInfo property) {
        if (field != null && Strings.isNotEmpty(field.dateFormat())) {
            return field.dateFormat();
        }

        for (final String name : OPTIONAL_DATE_FORMAT_ANNOTATIONS) {
            final String pattern = optionalAttribute(property, name, name.endsWith(".JSONField") ? "format" : "pattern");
            if (Strings.isNotEmpty(pattern)) {
                return pattern;
            }
        }
        return null;
    }

    // PropInfo also recognizes these optional annotation APIs. Inspect their attributes without
    // making either JSON library a required runtime dependency of the adapters.
    private static String optionalAttribute(final PropInfo property, final String annotationName, final String attribute) {
        if (property.field != null) {
            for (final java.lang.annotation.Annotation annotation : property.field.getAnnotations()) {
                if (annotation.annotationType().getName().equals(annotationName)) {
                    try {
                        return (String) annotation.annotationType().getMethod(attribute).invoke(annotation);
                    } catch (final ReflectiveOperationException e) {
                        throw new IllegalStateException("Cannot read property format: " + property.field, e);
                    }
                }
            }
        }
        return null;
    }

    private static boolean supportsDateFormat(final Class<?> cls) {
        return cls == java.util.Date.class || cls == java.util.Calendar.class || cls == java.sql.Date.class || cls == java.sql.Time.class
                || cls == java.sql.Timestamp.class || cls == java.time.LocalDate.class || cls == java.time.LocalTime.class
                || cls == java.time.LocalDateTime.class || cls == java.time.ZonedDateTime.class || cls.getName().equals("org.joda.time.DateTime")
                || cls.getName().equals("org.joda.time.MutableDateTime");
    }

    /** Returns whether a supported generic wrapper chain ends in a {@link Number} subtype. */
    private static boolean isNumericWrapper(final Type<?> type) {
        return isGenericWrapper(type) && Number.class.isAssignableFrom(unwrappedClass(type));
    }

    /**
     * Parses formatted text before converting to the requested type. Abstract numbers keep the inferred
     * Long or Double when it preserves the value and use BigDecimal when scaling or conversion would round it.
     */
    private static Object parseFormattedNumber(final String value, final String numberFormat, final Type<?> targetType) {
        final Class<?> numberClass = unwrappedClass(targetType);
        final boolean parseBigDecimal = numberClass == BigDecimal.class || numberClass == BigInteger.class || numberClass == int.class
                || numberClass == Integer.class || numberClass == long.class || numberClass == Long.class || numberClass == short.class
                || numberClass == Short.class || numberClass == byte.class || numberClass == Byte.class;
        final DecimalFormat format = formatter(numberFormat, parseBigDecimal);
        final Number inferred = parseNumber(value, numberFormat, format);

        if (numberClass == Number.class && (inferred instanceof Double || format.getMultiplier() != 1)) {
            // DecimalFormat divides percentages and per mille values using floating point. It can then return
            // a Long for an already rounded quotient, even zero for a tiny nonzero value.
            final Number exact = parseNumber(value, numberFormat, formatter(numberFormat, true));
            if (exact instanceof final BigDecimal decimal && losesPrecision(inferred, decimal)) {
                return wrapScalar(decimal, targetType);
            }
        }

        return wrapScalar(inferred, targetType);
    }

    /**
     * Reads a formatted number before narrowing it to the property's type. An adapter
     * can check the result against its storage range, including after percent scaling.
     *
     * @param owner metadata of the declaring bean
     * @param property the destination property
     * @param value complete field text
     * @return the parsed number, or {@code null} for an absent value or number pattern
     * @throws ParsingException if the pattern cannot parse the complete text
     */
    public static Number parseNumberProperty(final BeanInfo owner, final PropInfo property, final String value) {
        final String pattern = propertyFormat(owner, property).numberPattern;
        return value == null || pattern == null ? null : parseNumber(value, pattern, formatter(pattern, true));
    }

    private static DecimalFormat formatter(final String numberFormat, final boolean parseBigDecimal) {
        final Map<String, ThreadLocal<DecimalFormat>> formatPool = parseBigDecimal ? exactNumberFormatPool : numberFormatPool;
        final ThreadLocal<DecimalFormat> cached = formatPool.get(numberFormat);
        if (cached != null) {
            return cached.get();
        }
        return formatPool.computeIfAbsent(numberFormat, pattern -> {
            final DecimalFormat prototype = new DecimalFormat(pattern, DecimalFormatSymbols.getInstance(java.util.Locale.ROOT));
            prototype.setParseBigDecimal(parseBigDecimal);
            return ThreadLocal.withInitial(() -> (DecimalFormat) prototype.clone());
        }).get();
    }

    private static Number parseNumber(final String value, final String numberFormat, final DecimalFormat decimalFormat) {
        final ParsePosition position = new ParsePosition(0);
        final Number number = decimalFormat.parse(value, position);

        if (number == null || position.getIndex() != value.length()) {
            throw new ParsingException(
                    "Failed to parse complete number value: " + value + " with format: " + numberFormat + " at index: " + position.getIndex());
        }

        return number;
    }

    /** Restores wrappers without reinterpreting a decoded scalar as JSON. */
    private static Object wrapScalar(final Object value, final Type<?> targetType) {
        if (!isGenericWrapper(targetType)) {
            return targetType.javaType().isInstance(value) ? value : N.convert(value, targetType.javaType());
        }

        return ValueWrappers.wrapElement(targetType.javaType(), wrapScalar(value, targetType.parameterTypes().getFirst()));
    }

    /**
     * Tests whether JSON conversion can unwrap the given type.
     *
     * @param type the declared type
     * @return whether the type is a parameterized JDK or Abacus {@code Optional}, Abacus {@code Nullable}, or {@link Holder}
     */
    public static boolean isGenericWrapper(final Type<?> type) {
        // Every property read asks this. Compare the class first: listing parameters costs more.
        return ValueWrappers.isObjectWrapperClass(type.javaType()) && type.isParameterizedType();
    }

    /**
     * Returns whether the type is exactly {@link Number}, possibly enclosed in supported generic wrappers.
     * Concrete number subclasses retain their own type codecs.
     *
     * @param type the declared type
     * @return whether inference is needed
     */
    public static boolean needsNumberInference(final Type<?> type) {
        return unwrappedClass(type) == Number.class;
    }

    private static Class<?> unwrappedClass(Type<?> type) {
        while (isGenericWrapper(type)) {
            type = type.parameterTypes().getFirst();
        }
        return type.javaType();
    }

    /**
     * Reads non-null scalar text as {@link Number}, or a supported wrapper chain ending in {@code Number},
     * using the JSON reader's numeric inference and empty/null-like text handling. The text of an abacus
     * {@code Fraction} ({@code "3/4"}) reads as that {@code Fraction}, inside the wrappers for a wrapper chain.
     */
    private Object readJsonScalar(final String value, final Type<?> targetType) {
        if (targetType.javaType() == Number.class) {
            return readNumberText(value);
        }

        // Parse a number once, before wrapping it. Parsing a JSON array of wrappers rounded a high-precision
        // decimal to Double and could collapse distinct map keys into one. Preserve the codec's null handling below.
        if (NumberText.isDecimalLiteral(value) || value.indexOf('/') >= 0 || storedNumbers && NumberText.isNonFiniteLiteral(value)) {
            return wrapScalar(readNumberText(value), targetType);
        }

        // Wrapper Type.valueOf delegates to its element's String factory, which Number lacks. A JSON
        // array slot uses the parser's scalar inference recursively, including Optional<Optional<Number>>.
        final List<?> result = N.fromJson(N.toJson(List.of(value)), JsonDeserConfig.create().setElementType(targetType), List.class);
        return result.get(0);
    }

    private Number readNumberText(final String text) {
        if ("null".equals(text)) {
            return null;
        }
        return preserveKeyText ? NumberText.parseStoredKey(text, storedNumbers) : NumberText.parseStored(text, storedNumbers);
    }

    private static boolean losesPrecision(final Number inferred, final BigDecimal exact) {
        if (inferred instanceof Long) {
            return BigDecimal.valueOf(inferred.longValue()).compareTo(exact) != 0;
        }
        final double approximate = inferred.doubleValue();
        return !Double.isFinite(approximate) || BigDecimal.valueOf(approximate).compareTo(exact) != 0;
    }

    // Report the original insertion failure once. Replaying a codec to rediscover a rejected element
    // can change the failure or re-run a custom constructor or converter with side effects.
    private static IllegalArgumentException rejectedField(final Object container, final Object field, final Object value, final RuntimeException cause) {
        final String kind = container instanceof Map<?, ?> ? "map " : "collection ";
        return new IllegalArgumentException("Field (" + RowContainers.describeRejected(field) + ", " + RowContainers.describeRejected(value)
                + ") is not accepted by the property " + kind + ClassUtil.getCanonicalClassName(container.getClass()), cause);
    }

    /**
     * Builds a map property from decoded field values. Converts only the keys,
     * retaining their original names if the destination rejects an entry.
     *
     * @param fields decoded values keyed by source names or keys already converted to the declared type
     * @param targetType the declared map type
     * @return the original map if compatible, otherwise a map with the declared key type
     * @throws IllegalArgumentException if converted keys collide or the destination rejects an entry
     */
    public Object convertFieldMap(final Map<?, ?> fields, final Type<?> targetType) {
        if (targetType.javaType().isInstance(fields) && ContainerTypes.arguments(targetType).getFirst().javaType().isAssignableFrom(String.class)) {
            return fields;
        }

        return convertMap(fields, targetType, true, (value, type) -> value, true);
    }

    /**
     * Builds a declared collection, map or array with the element decoder supplied by the adapter.
     * JSON keys and native numeric field names are converted before insertion. Reject collisions
     * even when the first value is null.
     *
     * @param value the source map or collection
     * @param targetType the declared container
     * @param json whether other keys and container factories should follow JSON rules
     * @param decode converts an element and its declared type to the stored value
     * @return the finished container
     * @throws IllegalArgumentException if converted keys collide, the target rejects an entry, or {@code decode} returns a value of another class
     */
    public static Object convertContainer(final Object value, final Type<?> targetType, final boolean json, final BiFunction<Object, Type<?>, Object> decode) {
        final Type<?> target = containerType(targetType);
        return target.isMap() ? STANDARD.convertMap((Map<?, ?>) value, target, json, decode, false)
                : STANDARD.convertElements((Collection<?>) value, target, json, decode, null, null);
    }

    private Object readStoredNullKey(final Type<?> type) {
        if (isGenericWrapper(type)) {
            // The key text cannot say which wrapper was empty. Match the quoted-null convention for
            // Number by rebuilding each wrapper around the decoded leaf, including a present Nullable.
            return ValueWrappers.wrapElement(type.javaType(), readStoredNullKey(type.parameterTypes().getFirst()));
        }
        // "null" is valid text or even Base64. Only replace it when the key's type makes its meaning clear.
        if (ContainerTypes.isStoredNullKeyType(type)) {
            return type.defaultValue();
        }
        return adapted(type) ? adapter.readScalar("null", type, true) : type.valueOf("null");
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    private Object convertMap(final Map<?, ?> entries, final Type<?> targetType, final boolean json, final BiFunction<Object, Type<?>, Object> decode,
            final boolean namedFields) {
        final Class<?> targetClass = targetType.javaType();
        final List<Type<?>> arguments = ContainerTypes.arguments(targetType);
        final Type<?> keyType = arguments.getFirst();
        final Type<?> valueType = arguments.getLast();

        if (targetClass == EnumMap.class && !keyType.javaType().isEnum()) {
            throw new ParsingException("EnumMap requires a declared enum key type; resolved key type: " + keyType.name());
        }

        final Map<Object, Object> result;
        if (targetClass == EnumMap.class) {
            result = new EnumMap(keyType.javaType());
        } else if (preserveKeyText && (targetClass == BiMap.class || targetClass == ImmutableBiMap.class)) {
            // Both directions participate in key lookups. A default BiMap can reorder
            // the forward entries, changing the bytes of a decoded HBase row key.
            result = new BiMap<>(LinkedHashMap.class, LinkedHashMap.class);
        } else if (preserveKeyText && (targetClass == ImmutableMap.class || targetClass.isAssignableFrom(LinkedHashMap.class))) {
            // Row keys are serialized again after decoding. Even an immutable view must
            // keep the writer's order, or the same entries produce different row bytes.
            result = LinkedHashMap.newLinkedHashMap(entries.size());
        } else if (RowContainers.needsMapFactory(targetClass)) {
            result = RowContainers.mapFactory(targetClass).apply(entries.size());
        } else {
            result = json && !Immutable.class.isAssignableFrom(targetClass) ? N.newInstance((Class<Map>) targetClass) : N.newMap((Class<Map>) targetClass);
        }

        // Native map names and JSON field names are text in both cases. Route numeric
        // names through the key reader even when the value decoder accepts NaN or infinity.
        final boolean inferNumberKeys = needsNumberInference(keyType);
        final boolean untyped = json && unwrappedClass(keyType) == Object.class;
        final boolean structuredKey = json && !inferNumberKeys && !untyped && !keyType.isCharSequence() && keyReader.readsTokens(keyType);
        int expectedSize = result.size();

        for (final Map.Entry<?, ?> entry : entries.entrySet()) {
            final Object original = entry.getKey();
            final Object key;
            if (!json && !(inferNumberKeys && original instanceof String)) {
                key = decode.apply(original, keyType);
            } else if (original instanceof final String name) {
                if (untyped) {
                    // Escaped and literal spellings of the same quoted name have already
                    // been merged. Wrapping that name must preserve brackets as text.
                    key = wrapScalar(name, keyType);
                } else if (storedNumbers && "null".equals(name)) {
                    key = keyReader.readStoredNullKey(keyType);
                } else if (adapted(keyType)) {
                    key = keyReader.readValue(name, keyType, null);
                } else if (inferNumberKeys) {
                    key = keyReader.readJsonScalar(name, keyType);
                } else {
                    key = structuredKey ? keyReader.readValue(name, keyType, null) : keyType.valueOf(name);
                }
            } else if (original instanceof final StoredJson token) {
                // Apply the key's precision policy even when the value uses ordinary inference.
                key = keyType.isCharSequence() ? keyType.valueOf(token.source()) : keyReader.readToken(token, keyType);
            } else {
                key = original == null ? (json && keyType.isOptionalOrNullable() ? keyType.defaultValue() : null) : decode.apply(original, keyType);
            }
            checkDecoded(key, keyType);
            final Object convertedValue = checkDecoded(decode.apply(entry.getValue(), valueType), valueType);

            try {
                result.put(key, convertedValue);
                expectedSize++;
            } catch (final NullPointerException | ClassCastException | IllegalArgumentException e) {
                // A BiMap rejects duplicates and nulls with an argument error. Keep an unrelated
                // custom map's own argument diagnostics intact.
                if (e instanceof IllegalArgumentException && !(result instanceof BiMap)) {
                    throw e;
                }
                // A key conversion can discard significant parts of a field name, such as leading zeros.
                if (namedFields) {
                    throw rejectedField(result, entry.getKey(), convertedValue, e);
                }
                throw new IllegalArgumentException("Converted map entry (" + RowContainers.describeRejected(key) + ", "
                        + RowContainers.describeRejected(convertedValue) + ") is not accepted by " + targetType.name(), e);
            }
        }

        // Counting also detects keys merged by a custom map, including a previous null value.
        // Avoid a second key lookup for every entry in the usual collision-free case.
        if (result.size() < expectedSize) {
            throw new IllegalArgumentException("Converted map keys collide for " + targetType.name() + ". The destination merged distinct keys.");
        }

        return RowContainers.finish(result, targetClass);
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    private Object convertElements(final Collection<?> values, final Type<?> targetType, final boolean json, final BiFunction<Object, Type<?>, Object> decode,
            final IntFunction<String> elementFieldName, final StoredJson setSource) {
        final Class<?> targetClass = targetType.javaType();
        if (values.isEmpty() && targetClass != ArrayBlockingQueue.class && Queue.class.isAssignableFrom(targetClass)) {
            // Size-aware factories request capacity zero for an empty input, which PriorityQueue and the linked blocking
            // queues and deques reject. Their no-argument constructors accept it.
            return N.newCollection((Class<Collection>) targetClass);
        }

        final Type<?> elementType = ContainerTypes.element(targetType);

        if (targetType.isObjectArray()) {
            final Object[] result = N.newArray(targetClass.getComponentType(), values.size());
            int index = 0;

            for (final Object element : values) {
                result[index++] = checkDecoded(decode.apply(element, elementType), elementType);
            }

            return result;
        }

        // A custom JSON container can have a different no-argument constructor and registered factory.
        final Collection<Object> result;
        if (targetClass == EnumSet.class) {
            // Empty enum sets cannot infer their element class from the stored values.
            if (!elementType.javaType().isEnum()) {
                throw new ParsingException("EnumSet requires a declared enum element type; resolved element type: " + elementType.name());
            }
            result = (Collection) EnumSet.noneOf((Class<Enum>) elementType.javaType());
        } else if (preserveKeyText
                && (targetClass == ImmutableSet.class || Set.class.isAssignableFrom(targetClass) && targetClass.isAssignableFrom(LinkedHashSet.class))) {
            result = LinkedHashSet.newLinkedHashSet(values.size());
        } else if (json && !Immutable.class.isAssignableFrom(targetClass) && !RowContainers.needsCollectionFactory(targetClass)) {
            result = N.newInstance((Class<Collection>) targetClass);
        } else {
            result = RowContainers.newCollection(targetClass, values.size());
        }
        int index = 0;
        BitSet omitted = null;
        for (final Object element : values) {
            final Object converted = checkDecoded(decode.apply(element, elementType), elementType);
            try {
                if (!result.add(converted) && setSource != null) {
                    // Two identical fragments can produce distinct objects. A final size check
                    // cannot tell which other insertions the set actually rejected.
                    if (omitted == null) {
                        omitted = new BitSet(values.size());
                    }
                    omitted.set(index);
                }
            } catch (final NullPointerException | ClassCastException e) {
                if (elementFieldName != null) {
                    throw rejectedField(result, elementFieldName.apply(index), converted, e);
                }
                throw new IllegalArgumentException(
                        "Converted element at index " + index + " (" + RowContainers.describeRejected(converted) + ") is not accepted by " + targetType.name(),
                        e);
            }
            index++;
        }

        final Object finished = RowContainers.finish(result, targetClass);
        if (setSource != null) {
            if (targetClass == CopyOnWriteArraySet.class && result instanceof final List<?> staged && finished instanceof final Set<?> set
                    && set.size() < staged.size()) {
                // The copy-on-write factory deduplicates at finish time. Its iterator retains
                // the first reference for each member in insertion order. No equals call or
                // second execution of a user constructor is needed to identify the omitted slots.
                omitted = new BitSet(staged.size());
                int next = 0;
                for (final Object member : set) {
                    while (staged.get(next) != member) {
                        omitted.set(next++);
                    }
                    next++;
                }
                omitted.set(next, staged.size());
            }
            if (omitted != null) {
                adapter.checkSet(setSource, omitted, targetType);
            }
        }
        return finished;
    }
}
