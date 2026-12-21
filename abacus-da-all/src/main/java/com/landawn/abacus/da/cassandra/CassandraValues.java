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

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.Collection;

import com.landawn.abacus.annotation.Internal;
import com.landawn.abacus.da.RowContainers;
import com.landawn.abacus.da.ValueWrappers;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.Strings;

/** Value conversion rules shared by the two Cassandra driver generations. */
@Internal
public final class CassandraValues {

    /** Distinguishes an unwrapped input from an empty wrapper whose content is null. */
    public static final Object NOT_A_WRAPPER = new Object();

    private CassandraValues() {
    }

    /**
     * Extracts the boxed value of a JDK or Abacus primitive optional.
     *
     * @param value candidate wrapper
     * @return the content, {@code null} for an empty primitive optional or {@link #NOT_A_WRAPPER} for any other input
     */
    public static Object primitiveOptionalValue(final Object value) {
        if (value instanceof final java.util.OptionalInt optional) {
            return optional.isPresent() ? optional.getAsInt() : null;
        } else if (value instanceof final java.util.OptionalLong optional) {
            return optional.isPresent() ? optional.getAsLong() : null;
        } else if (value instanceof final java.util.OptionalDouble optional) {
            return optional.isPresent() ? optional.getAsDouble() : null;
        } else if (value instanceof final com.landawn.abacus.util.u.OptionalBoolean optional) {
            return optional.isPresent() ? optional.get() : null;
        } else if (value instanceof final com.landawn.abacus.util.u.OptionalChar optional) {
            return optional.isPresent() ? optional.get() : null;
        } else if (value instanceof final com.landawn.abacus.util.u.OptionalByte optional) {
            return optional.isPresent() ? optional.get() : null;
        } else if (value instanceof final com.landawn.abacus.util.u.OptionalShort optional) {
            return optional.isPresent() ? optional.get() : null;
        } else if (value instanceof final com.landawn.abacus.util.u.OptionalInt optional) {
            return optional.isPresent() ? optional.get() : null;
        } else if (value instanceof final com.landawn.abacus.util.u.OptionalLong optional) {
            return optional.isPresent() ? optional.get() : null;
        } else if (value instanceof final com.landawn.abacus.util.u.OptionalFloat optional) {
            return optional.isPresent() ? optional.get() : null;
        } else if (value instanceof final com.landawn.abacus.util.u.OptionalDouble optional) {
            return optional.isPresent() ? optional.get() : null;
        }

        return NOT_A_WRAPPER;
    }

    /**
     * Follows optional, nullable and holder arguments until their declared content type is known.
     *
     * @param type declared type, possibly wrapped more than once
     * @return the innermost type, stopping at any wrapper with no known content type
     */
    public static Type<?> unwrappedType(final Type<?> type) {
        Type<?> result = type;

        while (ValueWrappers.isObjectWrapperClass(result.javaType()) && result.elementType() != null && result.elementType() != result) {
            result = result.elementType();
        }

        return result;
    }

    /**
     * Checks support for reading or writing a blob through base64 text.
     *
     * @param cls declared Java class
     * @return whether the type is a supported text representation
     */
    public static boolean isBlobTextClass(final Class<?> cls) {
        return cls == String.class || (CharSequence.class.isAssignableFrom(cls) && N.typeOf(cls).isCharSequence());
    }

    /**
     * Applies blob text rules to a value a codec decoded as bytes.
     *
     * @param targetClass requested Java class
     * @return whether the bytes need conversion to text
     */
    public static boolean isBlobTextTarget(final Class<?> targetClass) {
        return !targetClass.isAssignableFrom(byte[].class) && (targetClass.isAssignableFrom(String.class) || isBlobTextClass(targetClass));
    }

    /**
     * Checks whether a driver value needs its text representation.
     *
     * @param targetClass requested Java class
     * @param value decoded driver value
     * @return whether the value should be converted to text
     */
    public static boolean isTextTarget(final Class<?> targetClass, final Object value) {
        return !targetClass.isInstance(value) && (targetClass.isAssignableFrom(String.class) || isBlobTextClass(targetClass));
    }

    /**
     * Checks for a text target for structured CQL values.
     *
     * @param cls requested Java class
     * @return whether a UDT, tuple or collection should be read as text
     */
    public static boolean isStructTextClass(final Class<?> cls) {
        return cls == CharSequence.class || isBlobTextClass(cls);
    }

    /**
     * Checks whether Abacus reserves a class against application-defined converters.
     *
     * @param cls declared class, possibly an array
     * @return whether the class or its innermost component is built in
     */
    public static boolean isBuiltinClass(final Class<?> cls) {
        Class<?> type = cls;

        while (type.isArray()) {
            type = type.getComponentType();
        }

        if (type.isPrimitive()) {
            return true;
        }

        final Module module = type.getModule();

        if (module.isNamed() && module.getLayer() == ModuleLayer.boot() && (module.getName().startsWith("java.") || module.getName().startsWith("jdk."))) {
            return true;
        }

        final String packageName = type.getPackageName();

        return packageName.startsWith("java.") || packageName.startsWith("javax.") || packageName.startsWith("com.landawn.abacus.");
    }

    /**
     * Encodes the remaining bytes without disturbing the buffer or its mark.
     *
     * @param buffer source buffer
     * @return base64 text of the bytes between the current position and limit
     */
    public static String blobText(final ByteBuffer buffer) {
        // A slice may expose bytes before its offset or after its limit. Only reuse a complete array.
        return Strings.base64Encode(buffer.hasArray() && buffer.array().length == buffer.remaining() ? buffer.array() : remainingBytes(buffer));
    }

    private static byte[] remainingBytes(final ByteBuffer buffer) {
        final byte[] bytes = new byte[buffer.remaining()];
        buffer.get(buffer.position(), bytes);
        return bytes;
    }

    /**
     * Converts the remaining bytes of a driver blob. Built-in conversion would otherwise read bytes
     * before the buffer position and silently turn an unread blob into empty text or a null value.
     *
     * @param <T> requested value type
     * @param buffer blob whose position and limit are preserved
     * @param targetClass requested Java type
     * @return converted value, retaining the buffer when the target accepts it directly
     * @throws IllegalArgumentException if the requested type has no supported blob representation
     */
    public static <T> T convertBlob(final ByteBuffer buffer, final Class<T> targetClass) {
        if (targetClass == byte[].class) {
            return targetClass.cast(remainingBytes(buffer));
        } else if (targetClass == String.class) {
            return targetClass.cast(blobText(buffer));
        } else if (targetClass.isInstance(buffer)) {
            return targetClass.cast(buffer);
        } else if (RowContainers.needsCollectionFactory(targetClass)) {
            final Collection<Object> result = RowContainers.newSizedCollection(targetClass, 1);
            result.add(buffer);
            return RowContainers.finish(result, targetClass);
        } else if (targetClass == Iterable.class) {
            return targetClass.cast(N.asList(buffer));
        }

        // Preserve application-defined Type implementations that can consume the buffer directly.
        if (Collection.class.isAssignableFrom(targetClass) || targetClass.isArray() && targetClass.getComponentType().isInstance(buffer)
                || !N.typeOf(targetClass).getClass().getName().startsWith("com.landawn.abacus.type.")) {
            return N.convert(buffer, targetClass);
        } else if (targetClass.isAssignableFrom(String.class)) {
            return targetClass.cast(blobText(buffer));
        } else if (isBlobTextClass(targetClass)) {
            return N.convert(blobText(buffer), targetClass);
        } else if (ValueWrappers.isObjectWrapperClass(targetClass)) {
            return targetClass.cast(ValueWrappers.wrapElement(targetClass, buffer));
        }

        throw new IllegalArgumentException(
                "Cannot convert a blob (ByteBuffer of " + buffer.remaining() + " bytes) to " + ClassUtil.getCanonicalClassName(targetClass)
                        + ": that type has no blob form (a blob reads, for example, as byte[], ByteBuffer or its base64 text, alone or in a"
                        + " collection or an Optional, Nullable or Holder)");
    }

    /**
     * Checks whether a numeric timestamp can be represented exactly in epoch milliseconds.
     *
     * @param source original timestamp
     * @param epochMilli converted millisecond value
     * @return whether the conversion truncated, wrapped or saturated a numeric source
     */
    public static boolean isLossyEpochMillis(final Object source, final long epochMilli) {
        if (!(source instanceof final Number number)) {
            return false;
        } else if (isExactLongNumber(number)) {
            // WHY: comparing through doubleValue() rounded Long.MAX_VALUE (and every long within 512 of it) to 2^63, which the
            // saturation check below rejects, so a Long.MAX_VALUE sentinel timestamp failed although it is an exact epoch-milli value.
            return number.longValue() != epochMilli;
        } else if (number instanceof final BigInteger integer) {
            return integer.bitLength() > 63 || integer.longValue() != epochMilli;
        } else if (number instanceof final BigDecimal decimal) {
            try {
                return decimal.longValueExact() != epochMilli;
            } catch (final ArithmeticException e) {
                return true; // a fractional part, or beyond the long range
            }
        }

        // A Float, Double or another possibly fractional number (Fraction, MutableDouble, DoubleAdder, an unknown Number type).
        final double d = number.doubleValue();

        // 0x1p63 (2^63) is one past Long.MAX_VALUE but equals (double) Long.MAX_VALUE, so the saturated result would pass the
        // final comparison; reject it (and anything at or above it) explicitly. Only a non-integral number type gets here, so a
        // long rounded up to 2^63 (Long.MAX_VALUE) is no longer rejected by it.
        return !Double.isFinite(d) || d != Math.rint(d) || d >= 0x1p63 || (double) epochMilli != d;
    }

    /**
     * Returns whether {@code number} is of a JDK or abacus integral type no wider than {@code long} ({@code Long}, {@code Integer},
     * {@code Short}, {@code Byte}, their atomic, adder/accumulator and abacus {@code Mutable*} forms), whose {@code longValue()} is
     * its exact value. Any other {@code Number} type may be fractional (an abacus {@code Fraction}, a {@code MutableDouble}).
     */
    private static boolean isExactLongNumber(final Number number) {
        return number instanceof Long || number instanceof Integer || number instanceof Short || number instanceof Byte
                || number instanceof java.util.concurrent.atomic.AtomicLong || number instanceof java.util.concurrent.atomic.AtomicInteger
                || number instanceof java.util.concurrent.atomic.LongAdder || number instanceof java.util.concurrent.atomic.LongAccumulator
                || number instanceof com.landawn.abacus.util.MutableLong || number instanceof com.landawn.abacus.util.MutableInt
                || number instanceof com.landawn.abacus.util.MutableShort || number instanceof com.landawn.abacus.util.MutableByte;
    }

    /**
     * Checks for fractional values truncated to integers and finite values converted to infinity.
     *
     * @param source original value
     * @param converted converted value
     * @return whether the conversion caused either form of loss
     */
    public static boolean isLossyNumberConversion(final Object source, final Object converted) {
        if (!(source instanceof final Number number)) {
            return false;
        }

        // WHY: the first version tested only Double/Float/BigDecimal sources. N.convert truncates any Number through
        // intValue()/longValue(), so a Fraction 3/2 or MutableDouble 1.5 was still bound as 1; and it took every other Number for
        // finite, so an infinite MutableDouble/MutableFloat/DoubleAdder bound to a float or double column (which stays Infinity)
        // was rejected "without changing it: it would be bound as Infinity". Only BigDecimal and BigInteger values are finite
        // whatever their double value (which overflows to Infinity for a huge value); any other number is as finite as its
        // double value, and an integral one (Long, AtomicLong, MutableInt, ...) always has an integral double value.
        if (converted instanceof Float || converted instanceof Double) {
            return Double.isInfinite(((Number) converted).doubleValue())
                    && (number instanceof BigDecimal || number instanceof BigInteger || Double.isFinite(number.doubleValue()));
        } else if (converted instanceof Byte || converted instanceof Short || converted instanceof Integer || converted instanceof Long
                || converted instanceof BigInteger) {
            if (number instanceof final BigDecimal decimal) {
                return decimal.scale() > 0 && decimal.signum() != 0 && decimal.stripTrailingZeros().scale() > 0;
            }

            // A Float widens to double exactly; a huge BigInteger gives Infinity, which rint keeps.
            final double d = number.doubleValue();

            return d != Math.rint(d);
        }

        return false;
    }
}
