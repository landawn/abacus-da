/*
 * Copyright (C) 2026 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 */

package com.landawn.abacus.da.cassandra.v3;

import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.POSITIONAL;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.SINGLE_POSITIONAL;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.assertEncoded;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.userType;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Arrays;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.junit.jupiter.api.Test;

import com.datastax.driver.core.CodecRegistry;
import com.datastax.driver.core.DataType;
import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.TypeCodec;
import com.datastax.driver.core.UDTValue;
import com.datastax.driver.core.UserType;
import com.datastax.driver.core.exceptions.CodecNotFoundException;
import com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.Fixture;
import com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.MappedCodec;
import com.landawn.abacus.util.N;

/**
 * Date values written to CQL {@code date} positions. The driver only encodes its own {@code LocalDate}, but a date is read into
 * the JDK's classes.
 */
class CassandraDateBindingTest {
    private static final LocalDate DAY = LocalDate.of(2020, 1, 2);
    private static final LocalDate OUT_OF_RANGE = LocalDate.ofEpochDay(Integer.MAX_VALUE + 1L);
    private static final com.datastax.driver.core.LocalDate DRIVER_DAY = com.datastax.driver.core.LocalDate.fromYearMonthDay(2020, 1, 2);

    @Test
    void aDateColumnTakesTheDayOfEveryDateValue() {
        final ZonedDateTime start = DAY.atStartOfDay(ZoneId.systemDefault());
        final Date date = Date.from(start.toInstant());

        try (Fixture fixture = Fixture.of(new CodecRegistry(), DataType.date());
             Fixture single = Fixture.single(new CodecRegistry(), DataType.date())) {
            for (final Object value : List.of(DAY, DRIVER_DAY, date, new java.sql.Date(date.getTime()), new Timestamp(date.getTime()), start.toInstant(), start,
                    start.toOffsetDateTime(), GregorianCalendar.from(start), date.getTime(), "2020-01-02", new StringBuilder("2020-01-02"), Optional.of(DAY))) {
                assertEquals(DRIVER_DAY, fixture.bind(POSITIONAL, value, 1)[0], value.getClass().getName());
                assertEquals(DRIVER_DAY, single.bind(SINGLE_POSITIONAL, value)[0], value.getClass().getName());
            }

            assertNull(fixture.bind(POSITIONAL, "", 1)[0]);
        }
    }

    @Test
    void datesInCollectionsAreWrittenAsTheDriversDates() {
        final CodecRegistry registry = new CodecRegistry();
        final TypeCodec<com.datastax.driver.core.LocalDate> date = TypeCodec.date();
        final com.datastax.driver.core.LocalDate next = com.datastax.driver.core.LocalDate.fromYearMonthDay(2020, 1, 3);

        assertEncoded(registry, TypeCodec.list(date), List.of(DAY, DAY), List.of(DRIVER_DAY, DRIVER_DAY));
        assertEncoded(registry, TypeCodec.list(date), List.of(next, DAY), List.of(next, DRIVER_DAY));
        assertEncoded(registry, TypeCodec.list(date), List.of(DRIVER_DAY), List.of(DRIVER_DAY));
        assertEncoded(registry, TypeCodec.set(date), List.of(DAY, DRIVER_DAY), Set.of(DRIVER_DAY));
        assertEncoded(registry, TypeCodec.map(TypeCodec.varchar(), date), Map.of("a", DAY), Map.of("a", DRIVER_DAY));
        assertEncoded(registry, TypeCodec.map(date, TypeCodec.cint()), Map.of(DAY, 1), Map.of(DRIVER_DAY, 1));
        assertEncoded(registry, TypeCodec.list(TypeCodec.list(date)), List.of(List.of(DAY)), List.of(List.of(DRIVER_DAY)));

        try (Fixture fixture = Fixture.of(registry, DataType.list(DataType.date()))) {
            assertEquals(List.of(DRIVER_DAY), fixture.bind(POSITIONAL, DAY, 1)[0]);
            assertEquals(List.of(DRIVER_DAY), fixture.bind(POSITIONAL, new LocalDate[] { DAY }, 1)[0]);
            // As in the 4.x executor, the members of a collection are not converted from other date types or text.
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, List.of(new Date(0)), 1));
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, List.of("2020-01-02"), 1));
            assertThrows(RuntimeException.class, () -> fixture.bind(POSITIONAL, Arrays.asList(DAY, null), 1));
        }
    }

    @Test
    void datesInUdtFieldsAreWrittenAsTheDriversDates() {
        final CodecRegistry registry = new CodecRegistry();
        final UserType udt = userType(registry, "u", "d", DataType.date(), "l", DataType.list(DataType.date()));
        final UDTValue stored = CassandraExecutor.UDTCodec.create(udt, Map.class).serialize(Map.of("d", DAY, "l", List.of(DAY)));

        assertEquals(DRIVER_DAY, stored.getDate("d"));
        assertEquals(List.of(DRIVER_DAY), stored.getList("l", com.datastax.driver.core.LocalDate.class));

        final UDTValue wrapped = CassandraExecutor.UDTCodec.create(udt, Map.class).serialize(Map.of("d", Optional.of(DAY)));
        assertEquals(DRIVER_DAY, wrapped.getDate("d"));

        try (Fixture fixture = Fixture.of(registry, udt)) {
            final UDTValue bound = (UDTValue) fixture.bind(POSITIONAL, Map.of("d", DAY), 1)[0];
            assertEquals(DRIVER_DAY, bound.getDate("d"));
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, Map.of("d", "2020-01-02"), 1));
        }
    }

    @Test
    void aDayOutsideTheRangeIsRejectedAtEveryPosition() {
        final CodecRegistry registry = new CodecRegistry();
        final UserType udt = userType(registry, "u", "d", DataType.date(), "l", DataType.list(DataType.date()));

        try (Fixture list = Fixture.of(registry, DataType.list(DataType.date()));
             Fixture field = Fixture.of(registry, udt)) {
            assertRejected("parameter 'c' (index 0)", () -> list.bind(POSITIONAL, List.of(DAY, OUT_OF_RANGE), 1));
            assertRejected("UDT field 'd'", () -> field.bind(POSITIONAL, Map.of("d", OUT_OF_RANGE), 1));
            assertRejected("UDT field 'l'", () -> field.bind(POSITIONAL, Map.of("l", List.of(OUT_OF_RANGE)), 1));
        }
    }

    private static void assertRejected(final String target, final org.junit.jupiter.api.function.Executable write) {
        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, write);
        assertTrue(failure.getMessage().contains(target), failure.getMessage());
        assertTrue(failure.getMessage().contains("its day " + OUT_OF_RANGE + " is outside the range of a CQL date"), failure.getMessage());
    }

    @Test
    void aRegisteredCodecForTheValueTakesPrecedence() {
        final CodecRegistry registry = new CodecRegistry();
        // Stores the next day, to tell its encoding from the built-in conversion.
        registry.register(
                new MappedCodec<>(LocalDate.class, TypeCodec.date(), day -> com.datastax.driver.core.LocalDate.fromDaysSinceEpoch((int) day.toEpochDay() + 1),
                        day -> LocalDate.ofEpochDay(day.getDaysSinceEpoch() - 1)));
        final com.datastax.driver.core.LocalDate next = com.datastax.driver.core.LocalDate.fromYearMonthDay(2020, 1, 3);
        final UserType udt = userType(registry, "u", "d", DataType.date());

        try (Fixture fixture = Fixture.of(registry, DataType.date())) {
            assertSame(DAY, fixture.bind(POSITIONAL, DAY, 1)[0]);
            assertEquals(next, TypeCodec.date().deserialize(fixture.encoded[0], ProtocolVersion.V4));
        }

        assertEncoded(registry, TypeCodec.list(TypeCodec.date()), List.of(DAY, DAY), List.of(next, next));
        assertEquals(next, CassandraExecutor.UDTCodec.create(udt, Map.class).serialize(Map.of("d", DAY)).getDate("d"));
    }

    /** A converter registered for an application class is asked for the column's own Java type. */
    @Test
    void anApplicationClassIsConvertedByItsConverter() {
        // Any class outside the JDK and the abacus packages will do; converters are global, so it is one no other test binds.
        N.registerConverter(org.opentest4j.ValueWrapper.class,
                (day, targetClass) -> targetClass == com.datastax.driver.core.LocalDate.class ? DRIVER_DAY : null);

        try (Fixture fixture = Fixture.of(new CodecRegistry(), DataType.date())) {
            assertSame(DRIVER_DAY, fixture.bind(POSITIONAL, org.opentest4j.ValueWrapper.create("x"), 1)[0]);
        }
    }
}
