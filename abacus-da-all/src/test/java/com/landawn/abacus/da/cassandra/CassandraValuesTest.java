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

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SequencedCollection;
import java.util.SequencedSet;
import java.util.TimeZone;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAccumulator;
import java.util.concurrent.atomic.LongAdder;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.MutableByte;
import com.landawn.abacus.util.MutableInt;
import com.landawn.abacus.util.MutableLong;
import com.landawn.abacus.util.MutableShort;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.u.Nullable;

class CassandraValuesTest {

    // ---- blobText, convertBlob ----

    @Test
    void blobTextAndByteConversionPreserveSlicesAndMarks() {
        final byte[] bytes = { 0, 65, 66, 0 };
        final ByteBuffer direct = ByteBuffer.allocateDirect(bytes.length).put(bytes).flip();

        for (final ByteBuffer buffer : List.of(direct, ByteBuffer.wrap(bytes), ByteBuffer.wrap(bytes).asReadOnlyBuffer())) {
            buffer.position(1).mark().limit(3);
            assertEquals("QUI=", CassandraValues.blobText(buffer));
            assertEquals("QUI=", CassandraValues.blobText(buffer.slice()));
            assertArrayEquals(new byte[] { 65, 66 }, CassandraValues.convertBlob(buffer, byte[].class));
            assertEquals(1, buffer.position());
            assertEquals(3, buffer.limit());
            assertEquals(1, buffer.reset().position());
        }

        final byte[] full = { 65, 66 };
        assertEquals("QUI=", CassandraValues.blobText(ByteBuffer.wrap(full)));
        final byte[] copy = CassandraValues.convertBlob(ByteBuffer.wrap(full), byte[].class);
        copy[0] = 0;
        assertEquals(65, full[0]);
    }

    @Test
    void convertBlobSupportsRowContainerCollectionFactoryAndRawIterable() {
        final ByteBuffer blob = ByteBuffer.wrap(new byte[] { 1, 2, 3 });

        final SequencedSet<?> sequencedSet = CassandraValues.convertBlob(blob, SequencedSet.class);
        final SequencedCollection<?> sequencedCollection = CassandraValues.convertBlob(blob, SequencedCollection.class);
        final ImmutableList<?> immutableList = CassandraValues.convertBlob(blob, ImmutableList.class);
        final ArrayDeque<?> deque = CassandraValues.convertBlob(blob, ArrayDeque.class);
        final Iterable<?> iterable = CassandraValues.convertBlob(blob, Iterable.class);

        assertAll(() -> assertEquals(List.of(blob), new ArrayList<>(sequencedSet)), () -> assertEquals(List.of(blob), new ArrayList<>(sequencedCollection)),
                () -> assertEquals(List.of(blob), immutableList), () -> assertEquals(List.of(blob), new ArrayList<>(deque)),
                () -> assertEquals(List.of(blob), iterable), () -> assertEquals(3, blob.remaining()));
    }

    @Test
    void blobInspectionRejectsCyclesEvenAfterFindingABlob() {
        final List<Object> list = new ArrayList<>();
        list.add(list);
        assertThrows(IllegalArgumentException.class, () -> CassandraValues.unwrapBlob(Optional.of(list)));
        final Object[] array = { new byte[] { 1 }, null };
        final Map<String, Object> map = Map.of("child", array);
        array[1] = Nullable.of(map);
        final Optional<?> wrapped = Optional.of(map);
        assertThrows(IllegalArgumentException.class, () -> CassandraValues.unwrapBlob(wrapped, String.class));
        assertSame(wrapped, CassandraValues.unwrapBlob(wrapped, Object.class));
        assertSame(wrapped, CassandraValues.unwrapBlob(wrapped, List.class));
    }

    @Test
    void blobInspectionDistinguishesSharedContainersFromCyclesAndBoundsNesting() {
        final Object[] branch = { "text", Optional.empty() };
        final List<Object[]> both = List.of(branch, branch);
        final Optional<?> wrapped = Optional.of(both);
        assertSame(wrapped, CassandraValues.unwrapBlob(wrapped));
        branch[1] = Optional.of(Map.of(ByteBuffer.wrap(new byte[] { 1 }), "key"));
        assertSame(both, CassandraValues.unwrapBlob(wrapped));
        branch[1] = Map.of("value", Nullable.of(new byte[0]));
        assertSame(both, CassandraValues.unwrapBlob(wrapped));

        Object nested = new byte[0];
        for (int i = 0; i < 256; i++) {
            nested = List.of(nested);
        }
        assertSame(nested, CassandraValues.unwrapBlob(Optional.of(nested)));
        final Object tooDeep = Optional.of(List.of(nested));
        assertThrows(IllegalArgumentException.class, () -> CassandraValues.unwrapBlob(tooDeep));
    }

    // ---- isPropertyScalar ----

    @Test
    void aPropertyScalarIsAComparableScalarOfThePropertyClassOrANumberForAPrimitive() {
        assertTrue(CassandraValues.isPropertyScalar(String.class, "a"));
        assertTrue(CassandraValues.isPropertyScalar(int.class, 1));
        assertFalse(CassandraValues.isPropertyScalar(Object.class, "a"));
        assertFalse(CassandraValues.isPropertyScalar(String.class, null));
        assertFalse(CassandraValues.isPropertyScalar(int[].class, new int[0]));
        assertFalse(CassandraValues.isPropertyScalar(int.class, null));
        assertFalse(CassandraValues.isPropertyScalar(int.class, "1"));
        assertFalse(CassandraValues.isPropertyScalar(Integer.class, 1L));
        assertFalse(CassandraValues.isPropertyScalar(ArrayList.class, new ArrayList<>(List.of(1))));
        // The class of a buffer is a subclass of the property's, so a blob keeps its own rules.
        assertFalse(CassandraValues.isPropertyScalar(ByteBuffer.class, ByteBuffer.allocate(1)));
    }

    @Test
    void aComparableContainerStillNeedsItsTypeArgumentsChecked() {
        class ComparableMap extends LinkedHashMap<String, Integer> implements Comparable<ComparableMap> {
            private static final long serialVersionUID = 1L;

            @Override
            public int compareTo(final ComparableMap other) {
                return Integer.compare(size(), other.size());
            }
        }

        assertFalse(CassandraValues.isPropertyScalar(ComparableMap.class, new ComparableMap()));
    }

    // ---- fromTimeOfDay ----

    @Test
    void timeOfDayIsReadOnTheEpochDayInTheDefaultZone() {
        final TimeZone original = TimeZone.getDefault();

        try {
            TimeZone.setDefault(TimeZone.getTimeZone("Asia/Tokyo"));
            final ZoneId zone = ZoneId.of("Asia/Tokyo");

            // A whole minute and a fractional second are the two texts N.convert cannot parse into a java.sql.Time.
            for (final LocalTime time : new LocalTime[] { LocalTime.MIDNIGHT, LocalTime.of(1, 2, 3, 456_789_012) }) {
                final LocalDateTime dateTime = LocalDate.EPOCH.atTime(time);
                final Instant instant = dateTime.atZone(zone).toInstant();

                assertEquals(time, CassandraValues.fromTimeOfDay(time, LocalTime.class));
                assertEquals(dateTime, CassandraValues.fromTimeOfDay(time, LocalDateTime.class));
                assertEquals(dateTime.atZone(zone), CassandraValues.fromTimeOfDay(time, ZonedDateTime.class));
                assertEquals(dateTime.atOffset(ZoneOffset.ofHours(9)), CassandraValues.fromTimeOfDay(time, OffsetDateTime.class));
                assertEquals(time.atOffset(ZoneOffset.ofHours(9)), CassandraValues.fromTimeOfDay(time, OffsetTime.class));
                assertEquals(instant, CassandraValues.fromTimeOfDay(time, Instant.class));
                assertEquals(new Time(instant.toEpochMilli()), CassandraValues.fromTimeOfDay(time, Time.class));
                assertEquals(new Date(instant.toEpochMilli()), CassandraValues.fromTimeOfDay(time, Date.class));
                assertEquals(Timestamp.from(instant), CassandraValues.fromTimeOfDay(time, Timestamp.class));
                assertEquals(instant.toEpochMilli(), ((Calendar) CassandraValues.fromTimeOfDay(time, Calendar.class)).getTimeInMillis());
            }
        } finally {
            TimeZone.setDefault(original);
        }
    }

    // Monrovia skipped no hour on 1970-01-01, but its offset then was not a whole minute (-00:44:30).
    @Test
    void timeOfDayKeepsTheOffsetOfTheEpochDay() {
        final TimeZone original = TimeZone.getDefault();

        try {
            TimeZone.setDefault(TimeZone.getTimeZone("Africa/Monrovia"));

            assertEquals(OffsetTime.of(LocalTime.NOON, ZoneOffset.ofHoursMinutesSeconds(0, -44, -30)),
                    CassandraValues.fromTimeOfDay(LocalTime.NOON, OffsetTime.class));
        } finally {
            TimeZone.setDefault(original);
        }
    }

    // ---- cellClasses ----

    @Test
    void cellClassesWrapPrimitivePropertiesInACopy() {
        final Class<?>[] propertyClasses = { long.class, null, String.class, int[].class };

        final Class<?>[] cellClasses = CassandraValues.cellClasses(propertyClasses);

        assertNotSame(propertyClasses, cellClasses);
        assertArrayEquals(new Class<?>[] { Long.class, null, String.class, int[].class }, cellClasses);
        assertEquals(long.class, propertyClasses[0]);
    }

    // ---- isOutOfDateRange, dateOutOfRangeReason ----

    @Test
    void theRangeOfACqlDateIncludesItsFirstAndLastDay() {
        final LocalDate first = LocalDate.ofEpochDay(Integer.MIN_VALUE);
        final LocalDate last = LocalDate.ofEpochDay(Integer.MAX_VALUE);

        assertFalse(CassandraValues.isOutOfDateRange(first));
        assertFalse(CassandraValues.isOutOfDateRange(last));
        assertTrue(CassandraValues.isOutOfDateRange(first.minusDays(1)));
        assertTrue(CassandraValues.isOutOfDateRange(last.plusDays(1)));
        assertEquals("without changing it: its day +5881580-07-12 is outside the range of a CQL date (-5877641-06-23 to +5881580-07-11)",
                CassandraValues.dateOutOfRangeReason(last.plusDays(1)));
    }

    // ---- unwrappedType, isBuiltinClass, isLossyEpochMillis ----

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    void unwrappedTypeStopsAtRawWrappersAndUnwrapsNestedWrappers() {
        assertEquals(Object.class, CassandraValues.unwrappedType(N.typeOf(Optional.class)).javaType());
        assertEquals(Object.class, CassandraValues.unwrappedType(N.typeOf(Nullable.class)).javaType());
        assertEquals(String.class, CassandraValues.unwrappedType(Type.of("Optional<Nullable<String>>")).javaType());
        assertEquals(String.class, CassandraValues.unwrappedType(N.typeOf(String.class)).javaType());

        final Type nullElementWrapper = org.mockito.Mockito.mock(Type.class);
        org.mockito.Mockito.when(nullElementWrapper.javaType()).thenReturn(Optional.class);
        org.mockito.Mockito.when(nullElementWrapper.elementType()).thenReturn(null);
        assertEquals(Optional.class, CassandraValues.unwrappedType(nullElementWrapper).javaType());

        final Type selfElementWrapper = org.mockito.Mockito.mock(Type.class);
        org.mockito.Mockito.when(selfElementWrapper.javaType()).thenReturn(Optional.class);
        org.mockito.Mockito.when(selfElementWrapper.elementType()).thenReturn(selfElementWrapper);
        assertEquals(Optional.class, CassandraValues.unwrappedType(selfElementWrapper).javaType());
    }

    @Test
    void isBuiltinClassCoversPrimitivesJdkModulesAndPackages() {
        assertAll(() -> assertTrue(CassandraValues.isBuiltinClass(int.class)), () -> assertTrue(CassandraValues.isBuiltinClass(int[][].class)),
                () -> assertTrue(CassandraValues.isBuiltinClass(String.class)), () -> assertTrue(CassandraValues.isBuiltinClass(String[].class)),
                () -> assertTrue(CassandraValues.isBuiltinClass(com.sun.management.OperatingSystemMXBean.class)),
                () -> assertTrue(CassandraValues.isBuiltinClass(CassandraValues.class)),
                () -> assertFalse(CassandraValues.isBuiltinClass(org.junit.jupiter.api.Test.class)));
    }

    @Test
    void floatingEpochMillisComparesTheExactConvertedLongAtThePrecisionAndRangeBoundaries() {
        final long boundary = 1L << 53;
        assertFalse(CassandraValues.isLossyEpochMillis(0x1p53, boundary));
        assertTrue(CassandraValues.isLossyEpochMillis(0x1p53, boundary + 1));
        assertTrue(CassandraValues.isLossyEpochMillis(-0x1p53, -boundary - 1));
        assertFalse(CassandraValues.isLossyEpochMillis(-0x1p63, Long.MIN_VALUE));
        assertTrue(CassandraValues.isLossyEpochMillis(-0x1p63, Long.MIN_VALUE + 1));
        assertTrue(CassandraValues.isLossyEpochMillis(Math.nextDown(-0x1p63), Long.MIN_VALUE));
        assertTrue(CassandraValues.isLossyEpochMillis(0x1p63, Long.MAX_VALUE));
    }

    @Test
    void isLossyEpochMillisCoversAllExactLongTypesBigNumbersAndDoubles() {
        final LongAdder adder = new LongAdder();
        adder.add(42L);
        final LongAccumulator accumulator = new LongAccumulator(Long::sum, 42L);

        final List<Number> exact42 = List.of(42L, 42, (short) 42, (byte) 42, new AtomicLong(42L), new AtomicInteger(42), adder, accumulator,
                MutableLong.of(42L), MutableInt.of(42), MutableShort.of((short) 42), MutableByte.of((byte) 42));

        for (final Number n : exact42) {
            assertFalse(CassandraValues.isLossyEpochMillis(n, 42L), n.getClass().getSimpleName());
            assertTrue(CassandraValues.isLossyEpochMillis(n, 43L), n.getClass().getSimpleName());
        }

        assertAll(() -> assertFalse(CassandraValues.isLossyEpochMillis("not-a-number", 0L)),
                () -> assertFalse(CassandraValues.isLossyEpochMillis(BigInteger.valueOf(100L), 100L)),
                () -> assertTrue(CassandraValues.isLossyEpochMillis(BigInteger.valueOf(100L), 200L)),
                () -> assertTrue(CassandraValues.isLossyEpochMillis(BigInteger.ONE.shiftLeft(64), 0L)),
                () -> assertFalse(CassandraValues.isLossyEpochMillis(BigDecimal.valueOf(100L), 100L)),
                () -> assertTrue(CassandraValues.isLossyEpochMillis(BigDecimal.valueOf(100L), 200L)),
                () -> assertTrue(CassandraValues.isLossyEpochMillis(new BigDecimal("100.5"), 100L)),
                () -> assertFalse(CassandraValues.isLossyEpochMillis(100.0d, 100L)), () -> assertTrue(CassandraValues.isLossyEpochMillis(100.0d, 200L)),
                () -> assertTrue(CassandraValues.isLossyEpochMillis(100.5d, 100L)), () -> assertTrue(CassandraValues.isLossyEpochMillis(Double.NaN, 0L)),
                () -> assertTrue(CassandraValues.isLossyEpochMillis(Double.POSITIVE_INFINITY, Long.MAX_VALUE)),
                () -> assertTrue(CassandraValues.isLossyEpochMillis(0x1p63, Long.MAX_VALUE)));
    }
}
