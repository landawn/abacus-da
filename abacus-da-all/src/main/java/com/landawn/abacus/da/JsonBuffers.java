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

import java.nio.ByteBuffer;
import java.util.BitSet;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Set;

import com.landawn.abacus.annotation.Internal;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.parser.ParserUtil.PropInfo;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.Strings;

/**
 * Decodes Base64 before inserting a JSON element or key into its destination.
 * A {@link ByteBuffer} compares only its remaining bytes. Inserting buffers at their
 * limits can merge distinct elements. Moving a key after insertion can make it unreachable.
 */
@Internal
public enum JsonBuffers implements TypedJson.Adapter {
    /** Position each result at the beginning so the caller can read all decoded bytes. */
    READABLE,

    /**
     * Position each result at its limit for a codec that serializes the written prefix.
     * Reject distinct set members that become equal in this representation.
     */
    WRITTEN;

    // A cached binding may reference a different class loader than the raw class.
    private static final ContainerTypes.Cache<Type<?>, Boolean> binaryTypes = new ContainerTypes.Cache<>();

    @Override
    public boolean handles(final Type<?> type) {
        return holdsByteBufferType(type);
    }

    @Override
    public Object readScalar(final String text, final Type<?> type, final boolean key) {
        if (type.javaType() == ByteBuffer.class) {
            final ByteBuffer buffer = ByteBuffer.wrap(Strings.base64Decode(text));
            return this == READABLE ? buffer : buffer.position(buffer.limit());
        } else if ((type.isCollection() || type.javaType() == Iterable.class || type.isObjectArray()) && text.isBlank()) {
            return null;
        }

        // Keep the declared type's own error when a stored value has an unexpected shape.
        return type.valueOf(text);
    }

    @Override
    public boolean checksDuplicates() {
        return this == WRITTEN;
    }

    @Override
    public void checkSet(final StoredJson input, final BitSet omitted, final Type<?> type) {
        if (this == READABLE) {
            // Equality already compared the full payload, even for different Base64 spellings.
            return;
        }
        // Written buffers compare only their remaining bytes, so two different payloads
        // can compare equal. Distinguish repeated fragments without running a constructor twice.
        final int end = omitted.length();
        final Set<Object> fragments = HashSet.newHashSet(end - omitted.cardinality());
        for (int i = 0; i < end; i++) {
            final StoredJson token = input.get(i);
            // Scalar escapes do not change the value. A bare null and the valid Base64
            // string "null" are distinct. Composite tokens compare their original slices.
            if (fragments.add(token.isArray() || token.isObject() ? token : token.text()) && omitted.get(i)) {
                throw new IllegalArgumentException("Distinct elements of " + type.name() + " become equal with written ByteBuffer values. Use a List instead.");
            }
        }
    }

    /**
     * Checks for a buffer in a declared container or a writable JSON property.
     *
     * @param type declared Java type, or {@code null} for an unresolved type
     * @return {@code true} if the type or a nested component contains a {@link ByteBuffer}, or {@code false} for {@code null}
     */
    public static boolean holdsByteBufferType(final Type<?> type) {
        if (type == null) {
            return false;
        }
        if (type.javaType() == ByteBuffer.class) {
            return true;
        }
        if (!type.isBean() && !type.isCollection() && !type.isMap() && type.elementType() == null && type.parameterTypes().isEmpty()) {
            return false;
        }

        // Cache only completed searches. A child can encounter a cycle back to a parent
        // whose binary properties have not yet been visited.
        return binaryTypes.resolve(type, root -> containsBuffer(root, new HashSet<>(), Collections.newSetFromMap(new IdentityHashMap<>())));
    }

    private static boolean containsBuffer(final Type<?> type, final Set<Class<?>> active, final Set<Type<?>> examined) {
        if (type == null) {
            return false;
        }
        if (type.javaType() == ByteBuffer.class) {
            return true;
        }
        // Revisiting shared children on every path makes a small, repeated schema exponential.
        // Keep the complete binding here so Box<String> cannot hide a later Box<ByteBuffer>.
        if (!examined.add(type)) {
            return false;
        }

        final Class<?> cls = type.javaType();
        final boolean container = type.isCollection() || type.isMap();
        if (type.isBean() || container) {
            if (active.add(cls)) {
                try {
                    if (type.isBean()) {
                        final var bean = ContainerTypes.beanInfo(type);
                        for (final PropInfo property : bean.propInfoList) {
                            if (!property.isSkippedOnWrite() && property.jsonXmlExpose != JsonXmlField.Direction.SERIALIZE_ONLY
                                    && containsBuffer(ContainerTypes.boundedProperty(bean, property).jsonXmlType, active, examined)) {
                                return true;
                            }
                        }
                    } else {
                        for (final Type<?> argument : ContainerTypes.arguments(type)) {
                            if (containsBuffer(argument, active, examined)) {
                                return true;
                            }
                        }
                    }
                    return false;
                } finally {
                    active.remove(cls);
                }
            }
            // A recursive class can introduce new arguments at each occurrence, for example
            // Shift<K,V> extends Map<K,Shift<V,ByteBuffer>>. Inspect the new arguments without
            // expanding that class's properties or inherited arguments indefinitely.
        } else if (containsBuffer(type.elementType(), active, examined)) {
            return true;
        }

        for (final Type<?> argument : type.parameterTypes()) {
            if (containsBuffer(argument, active, examined)) {
                return true;
            }
        }

        // Non-static inner classes can receive ByteBuffer arguments from their parameterized enclosing type.
        java.lang.reflect.Type owner = type.reflectType() instanceof final java.lang.reflect.ParameterizedType parameterized ? parameterized.getOwnerType()
                : null;
        while (owner instanceof final java.lang.reflect.ParameterizedType parameterizedOwner) {
            for (final java.lang.reflect.Type argument : parameterizedOwner.getActualTypeArguments()) {
                final Type<?> argType;
                try {
                    argType = Type.of(argument);
                } catch (final RuntimeException e) {
                    return true;
                }
                if (containsBuffer(argType, active, examined)) {
                    return true;
                }
            }
            owner = parameterizedOwner.getOwnerType();
        }
        return false;
    }
}
