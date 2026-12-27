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
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Calendar;
import java.util.Collection;
import java.util.Date;
import java.util.Map;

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

    /** Distinguishes an unwrapped input from an empty wrapper whose content is null. The same object as {@link ValueWrappers#NOT_A_WRAPPER}. */
    public static final Object NOT_A_WRAPPER = ValueWrappers.NOT_A_WRAPPER;

    private CassandraValues() {
    }

    /**
     * Checks for a wrapper type without a declared content type.
     *
     * @param wrapperType an {@code Optional}, {@code Nullable} or {@code Holder} type
     * @return whether a wrapper of any content fits, as for {@code Optional} and {@code Optional<Object>}
     */
    public static boolean acceptsAnyContent(final Type<?> wrapperType) {
        return wrapperType.elementType() == null || wrapperType.elementType().javaType() == Object.class;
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
     * Converts a value that is neither a blob nor text to a buffer, which only a converter registered for its class can do.
     *
     * @param value decoded driver value, not {@code null}
     * @return the converter's buffer
     * @throws IllegalArgumentException if the value, such as a number, a {@code boolean} or a duration, has no blob form
     */
    public static ByteBuffer toBlob(final Object value) {
        final ByteBuffer converted;

        try {
            converted = N.convert(value, ByteBuffer.class);
        } catch (final IllegalArgumentException e) {
            // "Illegal base64 character 5b" does not tell that a list has no blob form.
            throw noBlobForm(value, e);
        }

        // Without a registered converter N.convert base64-decodes the value's text and leaves the buffer at its limit. The text of
        // 1234 or true is valid base64, so such a value would silently become an empty blob.
        if (converted != null && converted.position() > 0 && !converted.hasRemaining()) {
            throw noBlobForm(value, null);
        }

        return converted;
    }

    private static IllegalArgumentException noBlobForm(final Object value, final Exception cause) {
        return new IllegalArgumentException(
                "Cannot convert a " + ClassUtil.getCanonicalClassName(value.getClass()) + " to java.nio.ByteBuffer: the value has no blob form", cause);
    }

    /**
     * Returns what a codec wrapped in an {@code Optional}, {@code Nullable} or {@code Holder}, if that is a blob or a collection, map
     * or array with a blob in it. {@code N.convert} reads a wrapper through its JSON text, which has only the bytes before a buffer's
     * position: an {@code Optional<ByteBuffer>} element of a {@code list<blob>} would silently become an empty blob. A codec can also
     * decode a blob to a {@code byte[]}, whose JSON text is a list of numbers.
     *
     * @param value decoded driver value, possibly {@code null}
     * @return the content of the wrapper, or {@code value} itself if it is no wrapper or there is no blob in it
     * @throws IllegalArgumentException if the inspected graph is cyclic or a path within the unwrapped content
     *         exceeds 256 nested containers and wrappers
     */
    public static Object unwrapBlob(final Object value) {
        if (!ValueWrappers.isObjectWrapper(value)) {
            return value;
        }

        final Object content = ValueWrappers.unwrap(value);
        return holdsBlob(content) ? content : value;
    }

    /**
     * Unwraps as {@link #unwrapBlob(Object)}, but keeps a wrapper that the target can hold.
     *
     * @param value decoded driver value, possibly {@code null}
     * @param targetClass requested Java class
     * @return {@code value} itself also if {@code targetClass} accepts it ({@code Object}) or is a collection class, for which the
     *         wrapper is the one element
     * @throws IllegalArgumentException if inspection fails as described in {@link #unwrapBlob(Object)}
     */
    public static Object unwrapBlob(final Object value, final Class<?> targetClass) {
        return targetClass.isInstance(value) || Collection.class.isAssignableFrom(targetClass) ? value : unwrapBlob(value);
    }

    private static boolean holdsBlob(final Object value) {
        if (!(value instanceof Collection || value instanceof Map || value instanceof Object[])) {
            return value instanceof ByteBuffer || value instanceof byte[];
        }

        // Validate every branch, even after a blob. A cycle later in a codec's result would otherwise
        // reach the recursive conversion that follows this inspection.
        final boolean[] found = { false };
        RowContainers.forEachLeaf(value, leaf -> found[0] |= leaf instanceof ByteBuffer || leaf instanceof byte[]);
        return found[0];
    }

    /**
     * Checks for a value from which {@code N.convert} reads the elements of an object array, although the value is no container
     * itself. Any other single value is the one element of such an array.
     *
     * @param value decoded driver value, neither {@code null} nor a collection
     * @param componentType component type of the requested object array
     * @return whether the value supplies all elements of the array
     */
    public static boolean isConvertedWhole(final Object value, final Class<?> componentType) {
        if (value instanceof byte[]) {
            // ExtraTypeCodecs.BYTE_LIST_TO_ARRAY decodes a list<tinyint> to a byte[]. An Integer[] holds its numbers; a type that
            // can hold a blob or its text takes any byte[] as one blob.
            Class<?> elementClass = componentType;
            while (elementClass.isArray()) {
                elementClass = elementClass.getComponentType();
            }
            return elementClass.isPrimitive() || Number.class.isAssignableFrom(elementClass) || elementClass == Character.class
                    || elementClass == Boolean.class;
        }

        // ExtraTypeCodecs.optionalOf(listOf(INT)) decodes a list<int> to an Optional<List<Integer>>. An Integer[] holds the numbers of
        // that list, and an empty Optional, a null column, is no array. An Object[] or Optional[] holds the wrapper itself.
        if (!ValueWrappers.isObjectWrapper(value) || componentType.isInstance(value)) {
            return false;
        }

        // A wrapped blob is one element, as a bare one is. So is a wrapped scalar for a ByteBuffer[], which N.convert would turn into
        // an empty buffer.
        final Object content = ValueWrappers.unwrap(value);
        return content instanceof byte[] ? isConvertedWhole(content, componentType)
                : !(content instanceof ByteBuffer)
                        && (componentType != ByteBuffer.class || content == null || content instanceof Collection || content instanceof Object[]);
    }

    /**
     * Checks for a value that can be passed to {@code PropInfo.setPropValue} as it is; for a primitive property that method then
     * converts the number. Most cells of a row are such values, and the container checks cost several calls through the
     * {@code Type} interface per cell, so this is checked first.
     *
     * @param propClass declared property class
     * @param value decoded driver value, possibly {@code null}
     * @return whether the value is a comparable scalar of the property's own class, or a number for a primitive property.
     *         A custom codec can return a comparable collection or map. Even when its raw class matches, the declared
     *         element, key and value types still need to be checked.
     */
    public static boolean isPropertyScalar(final Class<?> propClass, final Object value) {
        return value != null && (propClass == value.getClass() ? value instanceof Comparable && !(value instanceof Collection || value instanceof Map)
                : propClass.isPrimitive() && value instanceof Number);
    }

    /**
     * Converts a CQL date to a JDBC date or timestamp at the start of the proleptic Gregorian day
     * in the JVM default zone. Other date targets retain the ordinary date conversion.
     *
     * @param <T> requested date type
     * @param day date obtained from the driver's epoch-day count
     * @param targetClass requested date type
     * @return the converted date
     */
    public static <T> T fromDate(final LocalDate day, final Class<T> targetClass) {
        if (targetClass == java.sql.Date.class || targetClass == java.sql.Timestamp.class) {
            // JDBC's valueOf methods use the historical Gregorian cutover and can shift an early
            // date by several days. Construct both targets from the same instant as a java.util.Date.
            final long millis = day.atStartOfDay(ZoneId.systemDefault()).toInstant().toEpochMilli();
            return targetClass.cast(targetClass == java.sql.Date.class ? new java.sql.Date(millis) : new java.sql.Timestamp(millis));
        }

        return targetClass == LocalDate.class ? targetClass.cast(day) : N.convert(day, targetClass);
    }

    /**
     * Checks for a date/time target that a CQL {@code time} is read into (see {@link #fromTimeOfDay(LocalTime, Class)}).
     *
     * @param targetClass requested Java class
     * @return whether the class has a time of day
     */
    public static boolean isTimeOfDayTarget(final Class<?> targetClass) {
        return targetClass == LocalTime.class || Date.class.isAssignableFrom(targetClass) || Calendar.class.isAssignableFrom(targetClass)
                || targetClass == Instant.class || targetClass == LocalDateTime.class || targetClass == OffsetDateTime.class
                || targetClass == ZonedDateTime.class || targetClass == OffsetTime.class;
    }

    /**
     * Converts a CQL time of day to a date/time target: the time itself for {@code LocalTime}, otherwise that time of day on
     * 1970-01-01 in the current JVM default zone, the date a {@code java.sql.Time} carries. A {@code java.sql.Time} keeps
     * milliseconds and a {@code Timestamp} nanoseconds.
     *
     * @param localTime decoded time of day
     * @param targetClass a {@code java.time} class with a time of day, or a {@code Date} or {@code Calendar} class
     * @return the converted value
     */
    public static Object fromTimeOfDay(final LocalTime localTime, final Class<?> targetClass) {
        if (targetClass == LocalTime.class) {
            return localTime;
        } else if (targetClass == java.sql.Time.class) {
            // N.convert parses the text of a LocalTime and rejects a fractional second ("01:02:03.456") and a whole minute ("01:02").
            final java.sql.Time time = java.sql.Time.valueOf(localTime);
            time.setTime(time.getTime() + localTime.getNano() / 1_000_000);

            return time;
        }

        final LocalDateTime dateTime = LocalDate.EPOCH.atTime(localTime);

        if (targetClass == LocalDateTime.class) {
            return dateTime;
        }

        final ZonedDateTime zonedDateTime = dateTime.atZone(ZoneId.systemDefault());

        if (targetClass == ZonedDateTime.class) {
            return zonedDateTime;
        } else if (targetClass == OffsetDateTime.class) {
            return zonedDateTime.toOffsetDateTime();
        } else if (targetClass == OffsetTime.class) {
            // The time of day as stored: in a zone that skipped this hour on 1970-01-01, zonedDateTime is moved past the gap.
            return localTime.atOffset(ZoneId.systemDefault().getRules().getOffset(dateTime));
        } else if (targetClass == Instant.class) {
            return zonedDateTime.toInstant();
        }

        // Date (including java.sql.Timestamp) and Calendar: N.convert reads a LocalDateTime in the current default zone.
        return N.convert(dateTime, targetClass);
    }

    /**
     * Returns the classes that the cells of entity properties have in a {@code Dataset}: the wrapper of a primitive property class.
     * No boxed value is an instance of {@code long.class}, so a cell can be tested against these classes only.
     *
     * @param propertyClasses property classes; an element is {@code null} for a column without a property
     * @return a new array of the cell classes
     */
    public static Class<?>[] cellClasses(final Class<?>[] propertyClasses) {
        final Class<?>[] cellClasses = propertyClasses.clone();

        for (int i = 0; i < cellClasses.length; i++) {
            if (cellClasses[i] != null && cellClasses[i].isPrimitive()) {
                cellClasses[i] = ClassUtil.wrap(cellClasses[i]);
            }
        }

        return cellClasses;
    }

    /**
     * Checks the range of a CQL {@code date}, an {@code int} count of days since the epoch. A driver codec would wrap the count of
     * any other day and store another one.
     *
     * @param date day to store
     * @return whether the day is outside -5877641-06-23 to +5881580-07-11
     */
    public static boolean isOutOfDateRange(final LocalDate date) {
        final long epochDay = date.toEpochDay();

        return epochDay < Integer.MIN_VALUE || epochDay > Integer.MAX_VALUE;
    }

    /**
     * Describes why a day cannot be stored, for the end of an error message.
     *
     * @param date a day outside the range of a CQL {@code date}
     * @return the reason, naming the day and the range
     */
    public static String dateOutOfRangeReason(final LocalDate date) {
        return "without changing it: its day " + date + " is outside the range of a CQL date (" + LocalDate.ofEpochDay(Integer.MIN_VALUE) + " to "
                + LocalDate.ofEpochDay(Integer.MAX_VALUE) + ")";
    }

    /**
     * Checks whether a numeric timestamp can be represented exactly in epoch milliseconds.
     *
     * @param source original timestamp
     * @param epochMilli converted millisecond value
     * @return whether the numeric source was fractional, non-finite, outside the {@code long} range
     *         or different from the converted millisecond value
     */
    public static boolean isLossyEpochMillis(final Object source, final long epochMilli) {
        if (!(source instanceof final Number number)) {
            return false;
        } else if (isExactLongNumber(number)) {
            // Not through doubleValue(): it rounds Long.MAX_VALUE, a usual sentinel, to 2^63, which the check below rejects.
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

        // Check the range before narrowing (a cast saturates at either end). Compare as longs because promoting
        // epochMilli to double would hide a one-millisecond difference above 2^53.
        return !Double.isFinite(d) || d != Math.rint(d) || d < -0x1p63 || d >= 0x1p63 || epochMilli != (long) d;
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

        // N.convert truncates any Number through intValue()/longValue(), so every Number type is tested, not only the JDK's
        // floating-point ones. BigDecimal and BigInteger are always finite although their double value may overflow to Infinity;
        // any other number is as finite, and as integral, as its double value.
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
