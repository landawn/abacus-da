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

import static com.landawn.abacus.da.cassandra.CassandraValues.NOT_A_WRAPPER;

import java.lang.reflect.Array;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.WildcardType;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.SequencedCollection;
import java.util.SequencedMap;
import java.util.Set;
import java.util.function.Function;

import com.landawn.abacus.annotation.Internal;
import com.landawn.abacus.da.ContainerTypes;
import com.landawn.abacus.da.JsonBuffers;
import com.landawn.abacus.da.NumberText;
import com.landawn.abacus.da.RowContainers;
import com.landawn.abacus.da.TypedJson;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.N;

/**
 * Shared conversions of collections and maps decoded by the Cassandra drivers.
 *
 * <p>A recursive map class can be read directly even when its value uses different type arguments
 * at each level. For example, a {@code Shift<K,V> extends LinkedHashMap<K,Shift<V,ByteBuffer>>}
 * has binary keys at the third level. For a bean property declared as {@code Shift<String,String>},
 * supply its type name explicitly with {@code @Type(name = "my.package.Shift<String, String>")}.
 * Otherwise abacus-common 8.3.7 rejects the recursive declaration when resolving property metadata.</p>
 */
@Internal
public final class CassandraContainers {
    // Native blob conversions consume the remaining bytes. The registered string codec
    // must retain its written prefix when a caller serializes the result again.
    private static final TypedJson READABLE_JSON = TypedJson.withAdapter(JsonBuffers.READABLE);
    private static final TypedJson WRITTEN_JSON = TypedJson.withAdapter(JsonBuffers.WRITTEN);

    private CassandraContainers() {
    }

    /**
     * Checks whether the declared target accepts a collection of converted values.
     * An {@code Iterable<T>} property accepts a list even though it is not a {@link Collection} type.
     *
     * @param type target type
     * @return whether to apply collection conversion
     */
    public static boolean isCollectionTarget(final Type<?> type) {
        return type.isCollection() || type.javaType() == Iterable.class;
    }

    /**
     * Resolves a collection, iterable or object array element, including inherited bindings.
     *
     * @param type target type
     * @return the element type, or the object type for an open binding
     */
    public static Type<?> containerElementType(final Type<?> type) {
        // The Iterable type descriptor has a parameter but no elementType(). Resolve at each
        // nesting level so a subclass such as ArrayList<Iterable<ByteBuffer>> works as well.
        return type.javaType() == Iterable.class && !type.parameterTypes().isEmpty() ? type.parameterTypes().getFirst() : ContainerTypes.element(type);
    }

    /**
     * Checks whether the target can receive a converted element, including types fixed by a subclass.
     *
     * @param type target type
     * @return whether an array, iterable or collection declares an element type
     */
    public static boolean hasElementType(final Type<?> type) {
        return type != null && (type.isObjectArray() ? type.elementType() != null
                : isCollectionTarget(type) && (!type.parameterTypes().isEmpty() || !ContainerTypes.boundArguments(type.javaType()).isEmpty()));
    }

    /**
     * Resolves the element used when a scalar is treated as a singleton container.
     *
     * @param type target array or collection
     * @return the declared element type
     * @throws IllegalArgumentException if the target would wrap a scalar recursively without consuming any input
     */
    public static Type<?> singleElementType(final Type<?> type) {
        TypedJson.checkSingletonTarget(type);
        return containerElementType(type);
    }

    /**
     * Adapts already converted elements to the requested container class. An assignable result is reused.
     *
     * @param type requested target type
     * @param converted value after conversion of the elements or entries
     * @return the value in its declared container
     * @throws IllegalArgumentException if distinct keys merge in the target map
     */
    public static Object asDeclaredContainer(final Type<?> type, final Object converted) {
        final Class<?> cls = type.javaType();
        if (cls.isInstance(converted)) {
            return converted;
        }

        // Even unchanged elements can need a new container, e.g. a driver's List<ByteBuffer>
        // read as SequencedSet<ByteBuffer>. N.convert cannot construct the sequenced interfaces.
        // It would also swap already converted entries of Flip<V, K> extends LinkedHashMap<K, V>.
        if (converted instanceof final Map<?, ?> map && type.isMap() && (RowContainers.needsMapFactory(cls) || !ContainerTypes.usesDeclaredArguments(cls))) {
            final Map<Object, Object> result = RowContainers.needsMapFactory(cls) ? RowContainers.mapFactory(cls).apply(map.size())
                    : N.newMap(cls.asSubclass(Map.class), map.size());
            result.putAll(map);
            checkMapSize(result, map.size());
            return RowContainers.finish(result, cls);
        } else if (converted instanceof final Collection<?> values && type.isCollection()
                && (RowContainers.needsCollectionFactory(cls) || !ContainerTypes.usesDeclaredArguments(cls))) {
            final Collection<Object> result = RowContainers.newSizedCollection(cls, values.size());
            result.addAll(values);
            return RowContainers.finish(result, cls);
        }

        final Object result = N.convert(converted, type);
        if (converted instanceof final Map<?, ?> map && result instanceof final Map<?, ?> targetMap) {
            // Guard against Map subclasses forwarding <K, V> with a custom comparator (e.g. case-insensitive TreeMap)
            // silently merging distinct entries during N.convert.
            checkMapSize(targetMap, map.size());
        }
        return result;
    }

    /**
     * Rejects a blob among the elements of a collection or array that is about to be converted to a primitive array.
     * Any other target or value is ignored.
     *
     * @param targetClass requested Java class
     * @param value decoded collection or array, or any other value
     * @throws IllegalArgumentException if {@code targetClass} is a primitive array and an element is a blob
     */
    public static void checkPrimitiveArrayElements(final Class<?> targetClass, final Object value) {
        if (!targetClass.isArray() || !targetClass.getComponentType().isPrimitive()) {
            return;
        }

        // N.convert reads the bytes before a buffer's position, usually none, so each blob would silently become 0.
        final Collection<?> elements = value instanceof final Collection<?> collection ? collection
                : value instanceof final Object[] array ? Arrays.asList(array) : List.of();

        for (final Object element : elements) {
            if (CassandraValues.unwrapBlob(element) instanceof final ByteBuffer buffer) {
                CassandraValues.convertBlob(buffer, targetClass.getComponentType()); // throws: no primitive has a blob form
            }
        }
    }

    /**
     * Reads structured text using the full column or element type. Each decoded buffer receives its
     * final position before it becomes a map key or set member. A typed map or bean also accepts
     * field lists without surrounding braces, for example {@code data:QQ==,label:first}.
     * Plain text for an {@code Iterable<String>} supplies one element, even when it contains commas or colons.
     *
     * @param type declared property or element type
     * @param value driver value
     * @return the decoded value, or {@link CassandraValues#NOT_A_WRAPPER} to use ordinary conversion
     * @throws IllegalArgumentException if converted keys collide or a binary value is invalid
     * @throws ParsingException if structured text cannot be parsed for the declared type
     */
    public static Object readDeclaredText(final Type<?> type, final Object value) {
        return readDeclaredText(type, value, false);
    }

    /**
     * Reads a text column or a text fragment in a native container. A JSON fragment used as a
     * map key or set member must preserve decimal scales throughout that fragment.
     *
     * @param type declared property or element type
     * @param value driver value
     * @param key whether the value participates in key or set membership comparisons
     * @return the decoded value, or {@link CassandraValues#NOT_A_WRAPPER} to use ordinary conversion
     * @throws IllegalArgumentException if converted keys collide or a binary value is invalid
     * @throws ParsingException if structured text cannot be parsed for the declared type
     */
    public static Object readDeclaredText(final Type<?> type, final Object value, final boolean key) {
        if (!(value instanceof final CharSequence text) || type.javaType().isInstance(value) || type.javaType() == ByteBuffer.class) {
            return NOT_A_WRAPPER;
        }

        final boolean json = isJsonContainer(text);
        if (type.isBean() && !json && text.toString().indexOf(':') < 0) {
            return NOT_A_WRAPPER;
        }

        if (JsonBuffers.holdsByteBufferType(type)) {
            return byteBuffersFromText(type, text, READABLE_JSON, key);
        }

        if (!json && isPlainTextMember(type, text, key)) {
            return textMember(type, text);
        }

        if (json || hasElementType(type) || (type.isMap() || type.isBean()) && text.toString().indexOf(':') >= 0) {
            final Object converted = key ? TypedJson.readExact(text.toString(), type) : readTypedJson(type, text);
            if (converted != NOT_A_WRAPPER || json) {
                return converted;
            }
        }

        return type.javaType() == Iterable.class ? N.convert(text.toString(), ContainerTypes.iterableAsList(type)) : NOT_A_WRAPPER;
    }

    /**
     * Reads JSON from a column requested by class, including an array in a single column.
     * Beans, arrays, {@code Iterable} and concrete collection and map subclasses follow the same rules as bean properties.
     *
     * @param targetClass requested column class
     * @param value driver value
     * @return the decoded value, or {@link CassandraValues#NOT_A_WRAPPER} for ordinary conversion
     * @throws IllegalArgumentException if converted keys collide or a binary value is invalid
     * @throws ParsingException if structured text cannot be parsed for the declared type
     */
    public static Object readDeclaredText(final Class<?> targetClass, final Object value) {
        if (!(value instanceof final CharSequence text) || targetClass.isInstance(value)) {
            return NOT_A_WRAPPER;
        }

        // An Iterable has no type of its own that builds one: N.convert fails for it. Read plain text by its type too, as for a property.
        return targetClass == Iterable.class || isJsonContainer(text) ? readDeclaredText(N.typeOf(targetClass), text)
                : readShorthand(targetClass, text, READABLE_JSON);
    }

    /**
     * Reads a number, object or array using the registered JSON codec's written-buffer convention.
     * Typed map and bean fields have the same rules with or without surrounding braces.
     * For written-buffer sets, only identical scalar text or an identical serialized composite
     * counts as a repeat. Different spellings of the same bytes can therefore be rejected.
     *
     * @param targetClass requested Java class
     * @param value decoded text or another driver value
     * @return the decoded value, or {@link CassandraValues#NOT_A_WRAPPER} to use the original scalar or raw-class codec
     * @throws IllegalArgumentException if different JSON keys convert to the same key, or a set cannot
     *         represent distinct binary elements with their buffers positioned at the end
     * @throws ParsingException if structured text cannot be parsed for the declared type
     */
    public static Object readDeclaredJson(final Class<?> targetClass, final Object value) {
        if (targetClass == Number.class && value instanceof final CharSequence text) {
            // A top-level Number needs the same original token as a Number nested in an array or bean.
            // Leave quoted strings, nulls and other JSON forms to the regular codec.
            final String token = text.toString().strip();
            return token.isEmpty() || token.startsWith("\"") || token.equals("null") ? NOT_A_WRAPPER : NumberText.parseStored(token);
        }

        if (!(value instanceof final CharSequence text) || targetClass.isInstance(value)) {
            return NOT_A_WRAPPER;
        }
        if (!isJsonContainer(text)) {
            // The JSON codec defines empty input for each raw class. For example, an
            // inherited list decodes to an empty list, while plain column text can be null.
            return text.toString().isBlank() ? NOT_A_WRAPPER : readShorthand(targetClass, text, WRITTEN_JSON);
        }
        final Type<?> type = N.typeOf(targetClass);
        if (JsonBuffers.holdsByteBufferType(type)) {
            return byteBuffersFromText(type, text, WRITTEN_JSON, false);
        }
        return readTypedJson(type, text);
    }

    private static Object readShorthand(final Class<?> targetClass, final CharSequence text, final TypedJson reader) {
        if (!Collection.class.isAssignableFrom(targetClass) && !Object[].class.isAssignableFrom(targetClass) && text.toString().indexOf(':') < 0) {
            return NOT_A_WRAPPER;
        }
        final Type<?> type = N.typeOf(targetClass);
        if (!(type.isBean() || type.isMap() || hasElementType(type))) {
            return NOT_A_WRAPPER;
        }
        if (isPlainTextMember(type, text, false)) {
            return textMember(type, text);
        }
        return JsonBuffers.holdsByteBufferType(type) ? byteBuffersFromText(type, text, reader, false) : readTypedJson(type, text);
    }

    // A plain TEXT value such as a URL or "a,b" is a single member. Both exact key handling
    // and the Iterable decoder can interpret its punctuation as JSON. Keep numeric and bean shorthand.
    private static boolean isPlainTextMember(final Type<?> type, final CharSequence text, final boolean key) {
        if (!(key && (isCollectionTarget(type) || type.isObjectArray()) || Set.class.isAssignableFrom(type.javaType()) || type.javaType() == Iterable.class)) {
            return false;
        }
        final Type<?> leaf = TypedJson.singletonTarget(type);
        return leaf != null && leaf.javaType().isAssignableFrom(String.class) && !text.toString().stripLeading().startsWith("\"");
    }

    private static Object textMember(final Type<?> type, final CharSequence text) {
        // A record constructor would parse a bare String again. Supply a fully typed
        // singleton, including every nested level of a Set<List<String>> or map key.
        final Type<?> element = containerElementType(type);
        if (element.javaType().isAssignableFrom(String.class)) {
            return asDeclaredContainer(type, List.of(text.toString()));
        }
        return TypedJson.readExact(N.toJson(List.of(text.toString())), type);
    }

    private static Object readTypedJson(final Type<?> type, final CharSequence text) {
        final String value = text.toString();
        return TypedJson.requiresStoredRead(type, value) ? TypedJson.readStored(value, type) : NOT_A_WRAPPER;
    }

    private static boolean isJsonContainer(final CharSequence text) {
        for (int i = 0, length = text.length(); i < length; i++) {
            final char ch = text.charAt(i);
            if (!Character.isWhitespace(ch)) {
                return ch == '[' || ch == '{';
            }
        }
        return false;
    }

    /**
     * Checks the runtime classes of a value and the members of a parameterized collection or map.
     * Both Cassandra drivers can select a registered codec by its raw class alone. For example, a codec
     * for {@code List<Address>} cannot safely encode a {@code List<UdtValue>}. A raw type, a reordered
     * generic subclass or an unresolved argument leaves the member check to the codec itself.
     *
     * @param declared the codec's Java type
     * @param value the candidate value
     * @return whether the value is compatible with the known type arguments
     */
    public static boolean membersMatch(final java.lang.reflect.Type declared, final Object value) {
        if (value == null) {
            return true; // null handling belongs to the codec
        } else if (declared instanceof final Class<?> raw) {
            return raw.isInstance(value);
        } else if (declared instanceof final WildcardType wildcard) {
            return membersMatch(wildcard.getUpperBounds()[0], value);
        }

        if (!(declared instanceof final ParameterizedType group && group.getRawType() instanceof final Class<?> raw)) {
            return true;
        } else if (!raw.isInstance(value)) {
            return false;
        }

        // Only interpret parameters that really describe the elements, keys or
        // values, and never consume a one-shot Iterable to inspect it.
        if (value instanceof final Collection<?> elements && (raw == List.class || raw == Set.class || raw == Iterable.class
                || Collection.class.isAssignableFrom(raw) && ContainerTypes.usesDeclaredArguments(raw))) {
            final java.lang.reflect.Type[] arguments = group.getActualTypeArguments();
            if (arguments.length == 1 && arguments[0] != Object.class) {
                for (final Object element : elements) {
                    if (!membersMatch(arguments[0], element)) {
                        return false;
                    }
                }
            }
        } else if (value instanceof final Map<?, ?> map && (raw == Map.class || Map.class.isAssignableFrom(raw) && ContainerTypes.usesDeclaredArguments(raw))) {
            final java.lang.reflect.Type[] arguments = group.getActualTypeArguments();
            if (arguments.length == 2 && (arguments[0] != Object.class || arguments[1] != Object.class)) {
                for (final Map.Entry<?, ?> entry : map.entrySet()) {
                    if (!membersMatch(arguments[0], entry.getKey()) || !membersMatch(arguments[1], entry.getValue())) {
                        return false;
                    }
                }
            }
        }
        return true;
    }

    /**
     * Converts each element once. Reuses the source when no value changes, otherwise preserves iteration order
     * in a new list or set. The caller handles any further conversion to the declared collection class.
     *
     * @param source collection in traversal order
     * @param asSet whether a changed collection should have set semantics
     * @param converter conversion for each element
     * @return the unchanged source or the converted collection
     */
    public static Collection<?> convertElements(final Collection<?> source, final boolean asSet, final Function<Object, Object> converter) {
        final Collection<?> converted = changedElements(source, source.size(), source instanceof SequencedCollection, asSet, converter);
        return converted == null ? source : converted;
    }

    // A driver vector is ordered and repeatable but implements Iterable without implementing
    // Collection. Reuse it when every element is already compatible, without staging a full list.
    static Iterable<?> convertOrderedElements(final Iterable<?> source, final int size, final Function<Object, Object> converter) {
        final Collection<?> converted = changedElements(source, size, true, false, converter);
        return converted == null ? source : converted;
    }

    private static Collection<?> changedElements(final Iterable<?> source, final int size, final boolean ordered, final boolean asSet,
            final Function<Object, Object> converter) {
        Collection<Object> converted = null;
        List<Object> unorderedPrefix = null;
        int index = 0;

        for (final Object element : source) {
            final Object result = converter.apply(element);

            if (converted == null && result == element && !ordered) {
                // An unordered source can return an entirely different prefix on a second traversal.
                // Keep only references until a conversion actually requires building the destination.
                if (unorderedPrefix == null) {
                    unorderedPrefix = new ArrayList<>(Math.min(size, 64));
                }
                unorderedPrefix.add(element);
            } else if (converted == null && result != element) {
                converted = asSet ? LinkedHashSet.newLinkedHashSet(size) : new ArrayList<>(size);
                if (unorderedPrefix != null) {
                    converted.addAll(unorderedPrefix);
                    unorderedPrefix = null;
                } else if (index > 0) {
                    final Iterator<?> prefix = source.iterator();
                    for (int i = 0; i < index; i++) {
                        converted.add(prefix.next());
                    }
                }
            }

            if (converted != null) {
                converted.add(result);
            }

            index++;
        }

        return converted;
    }

    /**
     * Applies the key and value conversions in iteration order. Reuses the source when both conversions are
     * identity operations for every entry.
     *
     * @param source original map
     * @param convertKey conversion for each key
     * @param convertValue conversion for each value
     * @return the unchanged source or the converted map
     * @throws IllegalArgumentException if distinct source keys convert to the same key
     */
    public static Map<?, ?> convertEntries(final Map<?, ?> source, final Function<Object, Object> convertKey, final Function<Object, Object> convertValue) {
        Map<Object, Object> converted = null;
        List<Object> unorderedPrefix = null;
        int index = 0;

        for (final Map.Entry<?, ?> entry : source.entrySet()) {
            final Object sourceKey = entry.getKey();
            final Object sourceValue = entry.getValue();
            final Object key = convertKey.apply(sourceKey);
            final Object value = convertValue.apply(sourceValue);

            if (converted == null && key == sourceKey && value == sourceValue && !(source instanceof SequencedMap)) {
                if (unorderedPrefix == null) {
                    unorderedPrefix = new ArrayList<>(Math.min(source.size(), 32) * 2);
                }
                // Iterators can reuse one mutable Entry, so save the two references independently.
                unorderedPrefix.add(key);
                unorderedPrefix.add(value);
            } else if (converted == null && (key != sourceKey || value != sourceValue)) {
                converted = N.newLinkedHashMap(source.size());
                if (unorderedPrefix != null) {
                    for (int i = 0; i < unorderedPrefix.size(); i += 2) {
                        converted.put(unorderedPrefix.get(i), unorderedPrefix.get(i + 1));
                    }
                    unorderedPrefix = null;
                } else if (index > 0) {
                    final Iterator<? extends Map.Entry<?, ?>> prefix = source.entrySet().iterator();
                    for (int i = 0; i < index; i++) {
                        final Map.Entry<?, ?> previous = prefix.next();
                        converted.put(previous.getKey(), previous.getValue());
                    }
                }
            }

            if (converted != null) {
                converted.put(key, value);
            }

            index++;
        }

        if (converted == null) {
            return source;
        }

        checkMapSize(converted, source.size());
        return converted;
    }

    /**
     * Verifies that converting map keys or UDT field names did not discard an entry.
     *
     * @param converted converted entries
     * @param expectedSize original number of entries
     * @throws IllegalArgumentException if distinct keys merged in the target map
     */
    public static void checkMapSize(final Map<?, ?> converted, final int expectedSize) {
        // Comparing sizes also catches collisions where the previous value was null, without hashing each key twice.
        if (converted.size() != expectedSize) {
            throw new IllegalArgumentException("Cannot convert a Cassandra map without merging distinct keys");
        }
    }

    /**
     * Checks whether a map is read into a collection or object array as its one element: the element type, without its
     * {@code Optional}-like wrappers, is a text class ({@code List<String>}, {@code String[]}, {@code List<Optional<String>>}) or
     * a map type ({@code List<Map<String, String>>}).
     *
     * @param type target type
     * @param value decoded value
     * @return whether {@code value} is a map that becomes the single element of {@code type}
     */
    public static boolean isMapAsOneElementOf(final Type<?> type, final Object value) {
        if (!(value instanceof Map) || !hasElementType(type)) {
            return false;
        }

        final Type<?> elementType = CassandraValues.unwrappedType(containerElementType(type));

        return CassandraValues.isStructTextClass(elementType.javaType()) || elementType.isMap();
    }

    /**
     * Checks for an array that stands for a collection. A {@code byte[]} is a blob.
     *
     * @param value candidate value, possibly {@code null}
     * @return whether the value is an array of any other type
     */
    public static boolean isNonByteArray(final Object value) {
        return value != null && value.getClass().isArray() && !(value instanceof byte[]);
    }

    /**
     * Copies the elements of an array, or of an {@code Iterable} (a driver 4 vector), into a new list.
     *
     * @param source array or {@code Iterable}
     * @return a new mutable list, holding the elements of a primitive array boxed
     */
    public static List<Object> listOfElements(final Object source) {
        if (source instanceof final Iterable<?> elements) {
            return N.toList(elements.iterator());
        }

        final int length = Array.getLength(source);
        final List<Object> result = new ArrayList<>(length);

        for (int i = 0; i < length; i++) {
            result.add(Array.get(source, i));
        }

        return result;
    }

    /**
     * Appends the CQL literal of a decoded value: {@code [a,b]} for a list, {@code {a,b}} for a set and {@code {k:v}} for a map.
     * The syntax follows the kind of the container only. A codec registry would infer a codec from the first element, and guess
     * one for an empty container, so it cannot format {@code [[], [{a:2}]]}.
     *
     * @param sb output
     * @param value decoded value
     * @param scalarLiteral returns the literal of a non-null value that is neither a collection nor a map
     */
    public static void appendCqlLiteral(final StringBuilder sb, final Object value, final Function<Object, String> scalarLiteral) {
        if (value == null) {
            sb.append("NULL");
        } else if (value instanceof final Map<?, ?> map) {
            sb.append('{');
            String separator = "";

            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                sb.append(separator);
                appendCqlLiteral(sb, entry.getKey(), scalarLiteral);
                sb.append(':');
                appendCqlLiteral(sb, entry.getValue(), scalarLiteral);
                separator = ",";
            }

            sb.append('}');
        } else if (value instanceof final Collection<?> collection) {
            final boolean isSet = value instanceof Set;
            sb.append(isSet ? '{' : '[');
            String separator = "";

            for (final Object element : collection) {
                sb.append(separator);
                appendCqlLiteral(sb, element, scalarLiteral);
                separator = ",";
            }

            sb.append(isSet ? '}' : ']');
        } else {
            sb.append(scalarLiteral.apply(value));
        }
    }

    private static Object byteBuffersFromText(final Type<?> type, final CharSequence text, final TypedJson reader, final boolean key) {
        try {
            // Read the token tree once. Going through an intermediate type with text in place of the buffers would
            // reparse every recursive child and could reorder a linked map.
            return reader.decode(text.toString(), type, key);
        } catch (final IllegalArgumentException e) {
            throw new IllegalArgumentException("Cannot convert the text to " + type.name() + ": " + e.getMessage(), e);
        }
    }
}
