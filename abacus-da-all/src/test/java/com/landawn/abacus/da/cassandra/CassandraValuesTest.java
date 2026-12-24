package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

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
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.TimeZone;

import org.junit.jupiter.api.Test;

class CassandraValuesTest {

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

    @Test
    void cellClassesWrapPrimitivePropertiesInACopy() {
        final Class<?>[] propertyClasses = { long.class, null, String.class, int[].class };

        final Class<?>[] cellClasses = CassandraValues.cellClasses(propertyClasses);

        assertNotSame(propertyClasses, cellClasses);
        assertArrayEquals(new Class<?>[] { Long.class, null, String.class, int[].class }, cellClasses);
        assertEquals(long.class, propertyClasses[0]);
    }
}
