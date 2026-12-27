/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.sql.Timestamp;
import java.time.DateTimeException;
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
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collection;
import java.util.Date;
import java.util.EnumMap;
import java.util.GregorianCalendar;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.SimpleTimeZone;
import java.util.SortedSet;
import java.util.TimeZone;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

import javax.xml.datatype.XMLGregorianCalendar;

import org.bson.BsonBinary;
import org.bson.BsonDateTime;
import org.bson.BsonDocument;
import org.bson.BsonDocumentReader;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.Document;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.DocumentCodec;
import org.bson.types.Binary;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.landawn.abacus.annotation.Type;
import com.landawn.abacus.type.AbstractType;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.Multiset;
import com.landawn.abacus.util.MutableLong;
import com.landawn.abacus.util.u;
import com.mongodb.client.MongoIterable;

import lombok.Data;

/**
 * Unit tests for temporal, UTC, epoch-millisecond, {@link Decimal128} precision, {@link TimeZone},
 * {@link Calendar}/{@link XMLGregorianCalendar}, and binary/{@link ByteBuffer} conversion in {@link MongoDBBase}.
 */
@SuppressWarnings("serial")
class MongoDBBaseTemporalAndBufferMappingTest {

    private static final ObjectId OID = new ObjectId(MongoDBBaseTestFixtures.SAMPLE_OID_HEX);
    private static final long MILLIS = 1_700_000_000_000L; // 2023-11-14T22:13:20Z
    private static final OffsetDateTime UTC = Instant.ofEpochMilli(MILLIS).atOffset(ZoneOffset.UTC);
    private static final long XML_MILLIS = 365L * 86_400_000L + 123; // 1971-01-01T00:00:00.123Z

    // ---- Java Time Local/Zoned/Offset/Instant & Calendar UTC conversion ----

    @Test
    void javaTimeLocalZonedOffsetAndInstantTargetsReadInUtc() {
        final LocalDate day = LocalDate.of(2024, 1, 2);
        final LocalDateTime dateTime = LocalDateTime.of(2024, 1, 2, 10, 30);
        final LocalTime time = LocalTime.of(10, 30);
        final Date dayDate = new Date(day.atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli());
        final Date dateTimeDate = new Date(dateTime.toInstant(ZoneOffset.UTC).toEpochMilli());
        final Date timeDate = new Date(time.atDate(LocalDate.ofEpochDay(0)).toInstant(ZoneOffset.UTC).toEpochMilli());

        final TimeEntity timeEntity = MongoDBBase.toEntity(
                new Document("day", dayDate).append("dateTime", dateTimeDate).append("time", timeDate).append("days", new ArrayList<>(List.of(dayDate))),
                TimeEntity.class);
        assertEquals(day, timeEntity.getDay());
        assertEquals(dateTime, timeEntity.getDateTime());
        assertEquals(time, timeEntity.getTime());
        assertEquals(List.of(day), timeEntity.getDays());
        assertEquals(day, MongoDBBase.convertBsonValue(dayDate, LocalDate.class));
        assertEquals(dateTime, MongoDBBase.readRow(new Document("_id", 1).append("dateTime", dateTimeDate), LocalDateTime.class));
        assertEquals(time, MongoDBBase.convertBsonValue(timeDate, LocalTime.class));

        final long instMillis = 1700000000123L;
        final Date instDate = new Date(instMillis);
        final InstantEntity instEntity = MongoDBBase.toEntity(new Document("date", instDate).append("instant", instDate)
                .append("zoned", instDate)
                .append("offset", instDate)
                .append("timestamp", instDate)
                .append("dayByName", new Document("a", dayDate)), InstantEntity.class);
        assertEquals(instMillis, instEntity.getDate().getTime());
        assertEquals(instMillis, instEntity.getInstant().toEpochMilli());
        assertEquals(instMillis, instEntity.getZoned().toInstant().toEpochMilli());
        assertEquals(instMillis, instEntity.getOffset().toInstant().toEpochMilli());
        assertEquals(instMillis, instEntity.getTimestamp().getTime());
        assertEquals(day, instEntity.getDayByName().get("a"));
        assertEquals(Instant.ofEpochMilli(instMillis), MongoDBBase.convertBsonValue(instDate, Instant.class));

        inLosAngeles(() -> {
            final Date date = new Date(MILLIS);
            final Temporals entity = MongoDBBase.toEntity(new Document("zoned", date).append("offset", date)
                    .append("offsetTime", date)
                    .append("instant", date)
                    .append("local", date)
                    .append("date", date), Temporals.class);
            assertAll(() -> assertEquals(UTC.toZonedDateTime(), entity.getZoned()), () -> assertEquals(ZoneOffset.UTC, entity.getZoned().getZone()),
                    () -> assertEquals(UTC, entity.getOffset()), () -> assertEquals(UTC.toOffsetTime(), entity.getOffsetTime()),
                    () -> assertEquals(Instant.ofEpochMilli(MILLIS), entity.getInstant()), () -> assertEquals(UTC.toLocalDateTime(), entity.getLocal()),
                    () -> assertEquals(date, entity.getDate()));

            final Temporals nested = MongoDBBase.toEntity(
                    new Document("zonedList", List.of(date)).append("offsetByName", new Document("a", date)).append("zonedBox", new Document("value", date)),
                    Temporals.class);
            final Temporals dotted = MongoDBBase.toEntity(new Document("zonedBox.value", date), Temporals.class);
            final Temporals optZoned = MongoDBBase.toEntity(new Document("optionalZoned", date), Temporals.class);
            final Temporals optDay = MongoDBBase.toEntity(new Document("optionalDay", new Document("value", date)), Temporals.class);
            assertAll(() -> assertEquals(List.of(UTC.toZonedDateTime()), nested.getZonedList()), () -> assertEquals(Map.of("a", UTC), nested.getOffsetByName()),
                    () -> assertEquals(UTC.toZonedDateTime(), nested.getZonedBox().getValue()),
                    () -> assertEquals(UTC.toZonedDateTime(), dotted.getZonedBox().getValue()),
                    () -> assertEquals(Optional.of(UTC.toZonedDateTime()), optZoned.getOptionalZoned()),
                    () -> assertEquals(Optional.of(LocalDate.of(2023, 11, 14)), optDay.getOptionalDay().getValue()));

            final TemporalRecord rec = MongoDBBase.toEntity(new Document("zoned", date).append("offset", date), TemporalRecord.class);
            assertAll(() -> assertEquals(UTC.toZonedDateTime(), rec.zoned()), () -> assertEquals(UTC, rec.offset()));

            final Dataset ds = MongoDBBase.extractData(List.of(new Document("zoned", date).append("offset", date)), Temporals.class);
            assertAll(() -> assertEquals(UTC.toZonedDateTime(), MongoDBBase.readRow(new Document("t", date), ZonedDateTime.class)),
                    () -> assertEquals(UTC, MongoDBBase.readRow(new Document("t", date), OffsetDateTime.class)),
                    () -> assertEquals(UTC.toOffsetTime(), MongoDBBase.convertBsonValue(date, OffsetTime.class)),
                    () -> assertEquals(List.of(UTC.toZonedDateTime()),
                            MongoDBBase.toList(MongoDBBaseTestFixtures.iterableOf(List.of(new Document("_id", 1).append("t", date))), ZonedDateTime.class)),
                    () -> assertEquals(UTC.toZonedDateTime(), ds.getColumn("zoned").get(0)), () -> assertEquals(UTC, ds.getColumn("offset").get(0)),
                    () -> assertNull(MongoDBBase.convertBsonValue(null, ZonedDateTime.class)));

            final Document inner = new Document("d", new Date(0));
            final InnerD[] array = MongoDBBase.convertBsonValue(inner, InnerD[].class);
            final InnerHolder holder = MongoDBBase.toEntity(new Document("arr", inner).append("list", inner).append("set", inner), InnerHolder.class);
            final LocalDate epochDay = LocalDate.of(1970, 1, 1);
            assertAll(() -> assertEquals(1, array.length), () -> assertEquals(epochDay, array[0].getD()), () -> assertEquals(1, holder.getArr().length),
                    () -> assertEquals(epochDay, holder.getArr()[0].getD()), () -> assertEquals(epochDay, holder.getList().get(0).getD()),
                    () -> assertEquals(epochDay, holder.getSet().iterator().next().getD()));
        });
    }

    @Test
    void calendarAndXmlGregorianCalendarTargetsReadInUtcAcrossPositions() {
        inLosAngeles(() -> {
            final Date date = new Date(MILLIS);
            final Calendars calEntity = MongoDBBase.toEntity(
                    new Document("calendar", date).append("gregorian", date).append("calendars", List.of(date)).append("timestamp", date), Calendars.class);
            assertAll(() -> assertUtcCalendar(calEntity.getCalendar()), () -> assertUtcCalendar(calEntity.getGregorian()),
                    () -> assertUtcCalendar(calEntity.getCalendars().get(0)), () -> assertEquals(MILLIS, calEntity.getTimestamp().getTime()));

            final Calendars nestedCal = MongoDBBase
                    .toEntity(new Document("calendarByName", new Document("a", date)).append("calendarBox", new Document("value", date)), Calendars.class);
            final Calendars dottedCal = MongoDBBase.toEntity(new Document("calendarBox.value", date), Calendars.class);
            assertAll(() -> assertUtcCalendar(nestedCal.getCalendarByName().get("a")), () -> assertUtcCalendar(nestedCal.getCalendarBox().getValue()),
                    () -> assertUtcCalendar(dottedCal.getCalendarBox().getValue()),
                    () -> assertUtcCalendar(MongoDBBase.readRow(new Document("t", date), Calendar.class)),
                    () -> assertUtcCalendar(MongoDBBase.convertBsonValue(date, GregorianCalendar.class)));

            assertAll(Stream.of(new Date(XML_MILLIS), XML_MILLIS).map(stored -> (Executable) () -> {
                final String form = stored.getClass().getSimpleName();
                final XmlCalendarBean bean = MongoDBBase.toEntity(new Document("at", stored).append("ats", List.of(stored))
                        .append("maybe", stored)
                        .append("box", new Document("value", stored).append("items", List.of(stored)))
                        .append("count", 7), XmlCalendarBean.class);
                final XmlCalendarRecord record = MongoDBBase.toEntity(new Document("at", stored).append("ats", List.of(stored)), XmlCalendarRecord.class);

                assertAll(form, () -> assertUtcXmlCalendar(bean.getAt()), () -> assertUtcXmlCalendar(bean.getAts().get(0)),
                        () -> assertUtcXmlCalendar(bean.getMaybe().orElseThrow()), () -> assertUtcXmlCalendar(bean.getBox().getValue()),
                        () -> assertUtcXmlCalendar(bean.getBox().getItems().get(0)), () -> assertEquals(7L, bean.getCount()),
                        () -> assertUtcXmlCalendar(record.at()), () -> assertUtcXmlCalendar(record.ats().get(0)),
                        () -> assertUtcXmlCalendar(MongoDBBase.convertBsonValue(stored, XMLGregorianCalendar.class)),
                        () -> assertUtcXmlCalendar(MongoDBBase.readRow(new Document("_id", OID).append("at", stored), XMLGregorianCalendar.class)),
                        () -> assertUtcXmlCalendar(MongoDBBase.readRow(new Document("_id", stored), XMLGregorianCalendar.class)),
                        () -> assertUtcXmlCalendar(MongoDBBase.readRow(new Document("at", stored), XMLGregorianCalendar[].class)[0]));
            }));

            assertAll(
                    () -> assertEquals("1971-01-01T09:00:00.123+09:00",
                            MongoDBBase.convertBsonValue("1971-01-01T09:00:00.123+09:00", XMLGregorianCalendar.class).toXMLFormat()),
                    () -> assertEquals(-8 * 60, MongoDBBase.convertBsonValue(String.valueOf(XML_MILLIS), XMLGregorianCalendar.class).getTimezone()),
                    () -> assertEquals(XML_MILLIS,
                            MongoDBBase.convertBsonValue(String.valueOf(XML_MILLIS), XMLGregorianCalendar.class).toGregorianCalendar().getTimeInMillis()));

            final String text = "1971-01-01T09:00:00.123+09:00";
            final CalendarElementsBean elBean = MongoDBBase.toEntity(new Document("plain", text).append("calendars", List.of(text))
                    .append("byKey", new Document("k", text))
                    .append("nested", List.of(List.of(text)))
                    .append("maybe", text)
                    .append("box", new Document("value", text).append("items", List.of(text))), CalendarElementsBean.class);
            final CalendarElementsRecord elRec = MongoDBBase.toEntity(new Document("calendars", List.of(text)).append("maybe", text),
                    CalendarElementsRecord.class);
            assertAll(() -> assertTokyoCalendar(elBean.getPlain()), () -> assertTokyoCalendar(elBean.getCalendars().get(0)),
                    () -> assertTokyoXmlCalendar(elBean.getByKey().get("k")), () -> assertTokyoXmlCalendar(elBean.getNested().get(0).get(0)),
                    () -> assertTokyoCalendar(elBean.getMaybe().orElseThrow()), () -> assertTokyoXmlCalendar(elBean.getBox().getValue()),
                    () -> assertTokyoXmlCalendar(elBean.getBox().getItems().get(0)), () -> assertTokyoCalendar(elRec.calendars().get(0)),
                    () -> assertTokyoXmlCalendar(elRec.maybe().orElseThrow()),
                    () -> assertNull(MongoDBBase.toEntity(new Document("calendars", List.of("")), CalendarElementsBean.class).getCalendars().get(0)),
                    () -> assertNull(MongoDBBase.toEntity(new Document("plain", ""), CalendarElementsBean.class).getPlain()));

            for (final Object invalid : new Object[] { "abc", true, new Document("x", 1) }) {
                assertAll(String.valueOf(invalid),
                        () -> assertThrows(IllegalArgumentException.class,
                                () -> MongoDBBase.toEntity(new Document("calendars", List.of(invalid)), CalendarElementsBean.class)),
                        () -> assertThrows(IllegalArgumentException.class,
                                () -> MongoDBBase.toEntity(new Document("byKey", new Document("k", invalid)), CalendarElementsBean.class)),
                        () -> assertThrows(IllegalArgumentException.class,
                                () -> MongoDBBase.toEntity(new Document("box", new Document("value", invalid)), CalendarElementsBean.class)),
                        () -> assertThrows(IllegalArgumentException.class,
                                () -> MongoDBBase.toEntity(new Document("maybe", invalid), CalendarElementsRecord.class)));
            }
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("plain", "abc"), CalendarElementsBean.class));
        });
    }

    // ---- Epoch numbers, Decimal128 64-bit precision, single date/text for collections & date-time parse errors ----

    @Test
    void decimal128AndEpochNumbersPreserve64BitPrecisionAndRejectOutOfRange() {
        final long exact = 9_007_199_254_740_993L;
        final Decimal128 dec = Decimal128.parse("9007199254740993");
        final Decimal128 negZero = Decimal128.parse("-0.0");

        assertEquals(exact, MongoDBBase.convertBsonValue(dec, Long.class));
        assertEquals(exact, MongoDBBase.convertBsonValue(dec, long.class));
        assertEquals(BigInteger.valueOf(exact), MongoDBBase.convertBsonValue(dec, BigInteger.class));
        assertEquals(Instant.ofEpochMilli(exact), MongoDBBase.convertBsonValue(dec, Instant.class));
        assertEquals(new Date(exact), MongoDBBase.convertBsonValue(dec, Date.class));
        assertEquals(new Timestamp(exact), MongoDBBase.convertBsonValue(dec, Timestamp.class));
        assertEquals(LocalDateTime.ofInstant(Instant.ofEpochMilli(exact), ZoneOffset.UTC), MongoDBBase.convertBsonValue(dec, LocalDateTime.class));
        assertEquals(ZonedDateTime.ofInstant(Instant.ofEpochMilli(exact), ZoneOffset.UTC), MongoDBBase.convertBsonValue(dec, ZonedDateTime.class));
        assertEquals(OffsetDateTime.ofInstant(Instant.ofEpochMilli(exact), ZoneOffset.UTC), MongoDBBase.convertBsonValue(dec, OffsetDateTime.class));

        assertEquals(0L, MongoDBBase.convertBsonValue(negZero, Long.class));
        assertEquals(Instant.EPOCH, MongoDBBase.convertBsonValue(negZero, Instant.class));
        assertEquals(new Date(0L), MongoDBBase.convertBsonValue(negZero, Date.class));
        assertEquals(LocalDateTime.ofInstant(Instant.EPOCH, ZoneOffset.UTC), MongoDBBase.convertBsonValue(negZero, LocalDateTime.class));
        assertTrue(Double.isNaN(MongoDBBase.convertBsonValue(Decimal128.parse("NaN"), Double.class)));
        assertTrue(Double.isInfinite(MongoDBBase.convertBsonValue(Decimal128.parse("Infinity"), Double.class)));

        final PrecisionBean bean = MongoDBBase.toEntity(new Document("instant", dec).append("date", dec).append("millis", dec).append("bigInt", dec),
                PrecisionBean.class);
        assertEquals(Instant.ofEpochMilli(exact), bean.getInstant());
        assertEquals(new Date(exact), bean.getDate());
        assertEquals(exact, bean.getMillis());
        assertEquals(BigInteger.valueOf(exact), bean.getBigInt());

        final BigDecimal negMillis = new BigDecimal("-9007199254740993.875");
        final LocalDateTime expectedNeg = LocalDateTime.ofInstant(Instant.ofEpochMilli(-9007199254740993L), ZoneOffset.UTC);
        assertEquals(expectedNeg, MongoDBBase.convertBsonValue(negMillis, LocalDateTime.class));
        assertEquals(expectedNeg, MongoDBBase.toEntity(new Document("start", negMillis), Event.class).start);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("start", new BigDecimal("1e40")), Event.class));

        final LocalDateTime expected7 = LocalDateTime.ofInstant(Instant.ofEpochMilli(7), ZoneOffset.UTC);
        for (final Number n : List.of((byte) 7, (short) 7, 7, 7L, BigInteger.valueOf(7), new AtomicInteger(7), new AtomicLong(7))) {
            assertEquals(expected7, MongoDBBase.convertBsonValue(n, LocalDateTime.class), n.getClass().getName());
        }
        assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.convertBsonValue(BigInteger.valueOf(Long.MAX_VALUE).add(BigInteger.ONE), LocalDateTime.class));

        for (final double value : new double[] { 1e300, -1e300, Double.NaN, Double.POSITIVE_INFINITY }) {
            final FloatingNumber number = new FloatingNumber(value);
            assertIae("epoch milliseconds", () -> MongoDBBase.convertBsonValue(number, Date.class));
            assertIae("epoch milliseconds", () -> MongoDBBase.toEntity(new Document("date", number), DateBean.class));
        }
        assertEquals(1L, MongoDBBase.convertBsonValue(new FloatingNumber(1.5), Date.class).getTime());
        assertEquals(new Date(86400000L), MongoDBBase.toEntity(new Document("date", new FloatingNumber(86400000.0)), DateBean.class).getDate());

        for (final Object number : List.of(1e300, -1e300, Double.NaN, Double.POSITIVE_INFINITY, new BigInteger("99999999999999999999"))) {
            for (final Class<?> target : List.of(GregorianCalendar.class, LocalDate.class, ZonedDateTime.class, Date.class, Instant.class)) {
                assertIae("epoch milliseconds", () -> MongoDBBase.convertBsonValue(number, target));
            }
            for (final String property : List.of("day", "instant", "date")) {
                assertIae("epoch milliseconds", () -> MongoDBBase.toEntity(new Document(property, number), DateBean.class));
            }
        }
        assertAll(() -> assertEquals(Long.MAX_VALUE, MongoDBBase.convertBsonValue(Long.MAX_VALUE, Date.class).getTime()),
                () -> assertEquals(1L, MongoDBBase.convertBsonValue(1.5, Instant.class).toEpochMilli()),
                () -> assertEquals(new Date(86400000L), MongoDBBase.toEntity(new Document("date", 86400000L), DateBean.class).getDate()));

        for (final Object number : List.of(Double.NaN, 1e300, BigInteger.ONE.shiftLeft(70))) {
            for (final String property : List.of("maybeDate", "maybeInstant", "heldDate", "nullableInstant")) {
                assertIae("epoch milliseconds", () -> MongoDBBase.toEntity(new Document(property, number), WrappedDateBean.class));
            }
        }
        final WrappedDateBean wrappedOk = MongoDBBase.toEntity(new Document("maybeDate", 5L).append("heldDate", 5L), WrappedDateBean.class);
        assertAll(() -> assertEquals(Optional.of(new Date(5)), wrappedOk.getMaybeDate()), () -> assertEquals(new Date(5), wrappedOk.getHeldDate().value()),
                () -> assertEquals(Long.MAX_VALUE, MongoDBBase.convertBsonValue(MutableLong.of(Long.MAX_VALUE), Date.class).getTime()));

        for (final double value : new double[] { Double.NaN, 1e300, Double.NEGATIVE_INFINITY }) {
            assertIae("epoch milliseconds", () -> MongoDBBase.toEntity(new Document("at", value), NestedOptionalInstantBean.class));
            assertIae("epoch milliseconds", () -> MongoDBBase.toEntity(new Document("at", value), HolderOptionalInstantBean.class));
        }
        assertAll(
                () -> assertEquals(Instant.ofEpochMilli(86_400_000L),
                        MongoDBBase.toEntity(new Document("at", 86_400_000L), NestedOptionalInstantBean.class).getAt().get().get()),
                () -> assertEquals(Instant.ofEpochMilli(86_400_000L),
                        MongoDBBase.toEntity(new Document("at", 86_400_000.0), HolderOptionalInstantBean.class).getAt().value().get()));
    }

    @Test
    void numbersSingleDatesSingleTextAndJsonArraysForDateTimeCollectionsReadInUtc() {
        final long jan1971 = 365L * 86_400_000L;
        final Instant instant1971 = Instant.ofEpochMilli(jan1971);
        final LocalDate day1971 = LocalDate.of(1971, 1, 1);

        inLosAngeles(() -> {
            for (final Object stored : new Object[] { jan1971, new Date(jan1971) }) {
                final String form = stored.getClass().getSimpleName();
                final DateTimeBean bean = MongoDBBase.toEntity(new Document("calendar", stored).append("gregorian", stored)
                        .append("day", stored)
                        .append("dateTime", stored)
                        .append("zoned", stored)
                        .append("offset", stored)
                        .append("maybe", stored)
                        .append("calendars", List.of(stored))
                        .append("count", 7), DateTimeBean.class);
                final GregorianCalendar single = MongoDBBase.convertBsonValue(stored, GregorianCalendar.class);
                final GregorianCalendar row = MongoDBBase.readRow(new Document("_id", stored), GregorianCalendar.class);

                assertAll(form, () -> assertEquals("UTC", bean.getCalendar().getTimeZone().getID()),
                        () -> assertEquals(jan1971, bean.getCalendar().getTimeInMillis()), () -> assertEquals("UTC", bean.getGregorian().getTimeZone().getID()),
                        () -> assertEquals(jan1971, bean.getGregorian().getTimeInMillis()), () -> assertEquals(day1971, bean.getDay()),
                        () -> assertEquals(LocalDateTime.of(1971, 1, 1, 0, 0), bean.getDateTime()),
                        () -> assertEquals(instant1971.atZone(ZoneOffset.UTC), bean.getZoned()),
                        () -> assertEquals(instant1971.atOffset(ZoneOffset.UTC), bean.getOffset()), () -> assertEquals(Optional.of(day1971), bean.getMaybe()),
                        () -> assertEquals("UTC", bean.getCalendars().get(0).getTimeZone().getID()),
                        () -> assertEquals(jan1971, bean.getCalendars().get(0).getTimeInMillis()), () -> assertEquals(7L, bean.getCount()),
                        () -> assertEquals("UTC", single.getTimeZone().getID()), () -> assertEquals(jan1971, single.getTimeInMillis()),
                        () -> assertEquals("UTC", row.getTimeZone().getID()), () -> assertEquals(jan1971, row.getTimeInMillis()),
                        () -> assertEquals(LocalTime.MIDNIGHT, MongoDBBase.convertBsonValue(stored, LocalTime.class)),
                        () -> assertEquals(day1971, MongoDBBase.convertBsonValue(stored, LocalDate.class)),
                        () -> assertEquals(instant1971.atZone(ZoneOffset.UTC), MongoDBBase.convertBsonValue(stored, ZonedDateTime.class)));
            }

            assertAll(() -> assertEquals(1000L, MongoDBBase.convertBsonValue(1000, Calendar.class).getTimeInMillis()),
                    () -> assertEquals("UTC", MongoDBBase.convertBsonValue(1000, Calendar.class).getTimeZone().getID()),
                    () -> assertEquals(Instant.ofEpochMilli(1).atOffset(ZoneOffset.UTC), MongoDBBase.convertBsonValue(1.5d, OffsetDateTime.class)),
                    () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(jan1971, OffsetTime.class)));

            final Instant xmlInstant = Instant.ofEpochMilli(XML_MILLIS);
            assertAll(Stream.of(new Date(XML_MILLIS), XML_MILLIS).map(stored -> (Executable) () -> {
                final DateTimeListBean listBean = MongoDBBase.toEntity(new Document("days", stored).append("calendars", stored)
                        .append("xmlCalendars", stored)
                        .append("maybeZoned", stored)
                        .append("nested", stored), DateTimeListBean.class);
                assertAll(stored.getClass().getSimpleName(), () -> assertEquals(List.of(day1971), listBean.getDays()),
                        () -> assertEquals(1, listBean.getCalendars().length), () -> assertEquals(XML_MILLIS, listBean.getCalendars()[0].getTimeInMillis()),
                        () -> assertEquals("UTC", listBean.getCalendars()[0].getTimeZone().getID()),
                        () -> assertUtcXmlCalendar(listBean.getXmlCalendars().get(0)),
                        () -> assertEquals(Optional.of(List.of(xmlInstant.atZone(ZoneOffset.UTC))), listBean.getMaybeZoned()),
                        () -> assertEquals(List.of(List.of(LocalDateTime.of(1971, 1, 1, 0, 0, 0, 123_000_000))), listBean.getNested()),
                        () -> assertEquals(List.of(day1971),
                                MongoDBBase.toEntity(new Document("inner.days", stored), DateTimeListHolder.class).getInner().getDays()),
                        () -> assertArrayEquals(new LocalDate[] { day1971 }, MongoDBBase.convertBsonValue(stored, LocalDate[].class)));

                final WrapperBean wBean = MongoDBBase.toEntity(new Document("calendar", stored).append("day", stored).append("xml", stored), WrapperBean.class);
                final Object recCal = MongoDBBase.toEntity(new Document("calendar", stored), WrapperRecord.class).calendar().value();
                assertAll(() -> assertEquals(XML_MILLIS, assertInstanceOf(Calendar.class, wBean.getCalendar().value()).getTimeInMillis()),
                        () -> assertEquals("UTC", wBean.getCalendar().value().getTimeZone().getID()), () -> assertEquals(day1971, wBean.getDay().value()),
                        () -> assertUtcXmlCalendar(wBean.getXml().value()),
                        () -> assertEquals("UTC", assertInstanceOf(Calendar.class, recCal).getTimeZone().getID()));
            }));

            assertAll(() -> assertEquals(List.of(day1971), MongoDBBase.toEntity(new Document("days", "[\"1971-01-01\"]"), DateTimeListBean.class).getDays()),
                    () -> assertArrayEquals(new LocalDate[] { day1971 }, MongoDBBase.convertBsonValue("[\"1971-01-01\"]", LocalDate[].class)),
                    () -> assertEquals(List.of(String.valueOf(XML_MILLIS)),
                            MongoDBBase.toEntity(new Document("names", XML_MILLIS), DateTimeListBean.class).getNames()),
                    () -> assertEquals(List.of(7L), MongoDBBase.toEntity(new Document("counts", 7), DateTimeListBean.class).getCounts()),
                    () -> assertArrayEquals(new Object[] { new Date(XML_MILLIS) },
                            MongoDBBase.toEntity(new Document("objects", new Date(XML_MILLIS)), DateTimeListBean.class).getObjects()),
                    () -> assertEquals(OffsetTime.parse("09:00+09:00"),
                            MongoDBBase.toEntity(new Document("time", "09:00+09:00"), WrapperBean.class).getTime().value()),
                    () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("time", 5L), WrapperBean.class)),
                    () -> assertEquals(5L, MongoDBBase.toEntity(new Document("counts", List.of(5)), WrapperBean.class).getCounts().get(0).value()),
                    () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("numbers", List.of(true)), WrapperBean.class)),
                    () -> assertThrows(IllegalArgumentException.class,
                            () -> MongoDBBase.toEntity(new Document("maybeNumber", new Date(1000)), WrapperBean.class)),
                    () -> assertEquals(List.of(5, 7), MongoDBBase.toEntity(new Document("numbers", List.of(5, "7")), WrapperBean.class).getNumbers()));

            final String json = "[\"1971-01-01\"]";
            final String iso = "1971-01-01T00:00:00Z";
            final Calendar direct = MongoDBBase.toEntity(new Document("calendars", json), DateTimeTextBean.class).getCalendars().get(0);
            final Object typeArg = MongoDBBase.toEntity(new Document("calendarBox", new Document("items", json)), DateTimeTextBean.class)
                    .getCalendarBox()
                    .getItems()
                    .get(0);
            assertAll(() -> assertEquals(direct.getTimeInMillis(), assertInstanceOf(Calendar.class, typeArg).getTimeInMillis()),
                    () -> assertEquals(direct.getTimeZone().getID(), ((Calendar) typeArg).getTimeZone().getID()),
                    () -> assertEquals(List.of(day1971),
                            MongoDBBase.toEntity(new Document("dayListBox", new Document("value", json)), DateTimeTextBean.class).getDayListBox().getValue()),
                    () -> assertEquals(List.of(day1971), MongoDBBase.toEntity(new Document("days", json), DayListRecord.class).days()),
                    () -> assertNull(MongoDBBase.toEntity(new Document("days", ""), DayListRecord.class).days()),
                    () -> assertNull(
                            MongoDBBase.toEntity(new Document("calendarBox", new Document("items", "")), DateTimeTextBean.class).getCalendarBox().getItems()),
                    () -> assertNull(MongoDBBase.toEntity(new Document("calendars", ""), DateTimeTextBean.class).getCalendars()),
                    () -> assertOneUtcCalendar(MongoDBBase.toEntity(new Document("calendars", iso), DateTimeTextBean.class).getCalendars()),
                    () -> assertOneUtcCalendar(
                            MongoDBBase.toEntity(new Document("calendarBox", new Document("items", iso)), DateTimeTextBean.class).getCalendarBox().getItems()),
                    () -> assertOneUtcCalendar(MongoDBBase.toEntity(new Document("calendars", iso), DayListRecord.class).calendars()),
                    () -> assertOneUtcCalendar(MongoDBBase.convertBsonValue(iso, Calendar[].class)),
                    () -> assertEquals(Optional.of(List.of(ZonedDateTime.parse(iso))),
                            MongoDBBase.toEntity(new Document("zoned", iso), DateTimeTextBean.class).getZoned()),
                    () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("calendars", "abc"), DateTimeTextBean.class)),
                    () -> assertThrows(IllegalArgumentException.class,
                            () -> MongoDBBase.toEntity(new Document("calendarBox", new Document("items", "abc")), DateTimeTextBean.class)),
                    () -> assertEquals(List.of(new Date(7)), MongoDBBase.toEntity(new Document("dates", "7"), DateTimeTextBean.class).getDates()));
        });

        final TimeZone original = TimeZone.getDefault();
        try {
            for (final String zone : new String[] { "America/Los_Angeles", "Asia/Tokyo", "UTC" }) {
                TimeZone.setDefault(TimeZone.getTimeZone(zone));
                assertAll(zone,
                        () -> assertEquals(List.of(LocalDate.of(1970, 1, 1), LocalDate.of(1970, 1, 2)),
                                MongoDBBase.toEntity(new Document("dates", "[0, 86400000]"), LocalDateListBean.class).getDates()),
                        () -> assertEquals(List.of(LocalDate.of(1970, 1, 1), LocalDate.of(1970, 1, 2)),
                                MongoDBBase.toEntity(new Document("dates", "[0, 86400000]"), LocalDateSubclassBean.class).getDates()),
                        () -> assertEquals(List.of(LocalDate.of(2024, 1, 2)),
                                MongoDBBase.toEntity(new Document("dates", "[\"2024-01-02\"]"), LocalDateListBean.class).getDates()));
            }
        } finally {
            TimeZone.setDefault(original);
        }

        final LocalDates boundDays = MongoDBBase.convertBsonValue("[\"2020-01-01\", \"2020-01-02\"]", LocalDates.class);
        assertAll(() -> assertEquals(List.of(LocalDate.of(2020, 1, 1), LocalDate.of(2020, 1, 2)), boundDays),
                () -> assertEquals(List.of(LocalDate.of(2020, 1, 3)), MongoDBBase.convertBsonValue("2020-01-03", LocalDates.class)),
                () -> assertNull(MongoDBBase.convertBsonValue(" ", LocalDates.class)), () -> assertNull(MongoDBBase.convertBsonValue("", LocalDates.class)),
                () -> assertEquals(List.of(LocalDate.of(2020, 1, 1)),
                        MongoDBBase.toEntity(new Document("dates", "[\"2020-01-01\"]"), LocalDateSubclassBean.class).getDates()),
                () -> assertInstanceOf(LocalDates.class,
                        MongoDBBase.toEntity(new Document("dates", "[\"2020-01-01\"]"), LocalDateSubclassBean.class).getDates()));

        final OffsetTimeBean otBean = MongoDBBase
                .toEntity(new Document("times", "[\"10:15:30+01:00\"]").append("timeArray", "[\"10:15:30+01:00\", \"11:00+02:00\"]"), OffsetTimeBean.class);
        assertAll(() -> assertEquals(List.of(OffsetTime.parse("10:15:30+01:00")), otBean.getTimes()), () -> assertEquals(2, otBean.getTimeArray().length),
                () -> assertEquals(OffsetTime.parse("11:00+02:00"), otBean.getTimeArray()[1]),
                () -> assertEquals(OffsetTime.parse("10:15:30+01:00"), MongoDBBase.convertBsonValue("[\"10:15:30+01:00\"]", OffsetTime[].class)[0]));

        final IllegalArgumentException rowEx = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.readRow(new Document("a", "abc"), LocalDate.class));
        final IllegalArgumentException zonedEx = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(true, ZonedDateTime.class));
        final IllegalArgumentException arrayEx = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue("abc", LocalDate[].class));
        final IllegalArgumentException dsEx = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.extractData(List.of("a"), List.of(new Document("a", "abc")), LocalDate.class));
        assertAll(() -> assertInstanceOf(DateTimeException.class, rowEx.getCause()), () -> assertInstanceOf(DateTimeException.class, zonedEx.getCause()),
                () -> assertInstanceOf(DateTimeException.class, arrayEx.getCause()), () -> assertInstanceOf(DateTimeException.class, dsEx.getCause()));

        for (final String property : List.of("day", "instant", "maybeDay")) {
            final Document row = new Document(property, "abc");
            final IllegalArgumentException entity = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(row, DateBean.class), property);
            final IllegalArgumentException readRow = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(row, DateBean.class), property);
            final IllegalArgumentException dataset = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of(row), DateBean.class),
                    property);
            assertAll(property, () -> assertInstanceOf(DateTimeException.class, entity.getCause()),
                    () -> assertInstanceOf(DateTimeException.class, readRow.getCause()), () -> assertInstanceOf(DateTimeException.class, dataset.getCause()));
        }
    }

    // ---- TimeZone & TimeZone subclasses ----

    @Test
    void timeZoneAndZoneIdRoundTripValidateIdsAndRejectSubclasses() {
        final ZoneBean bean = new ZoneBean();
        bean.setZone(TimeZone.getTimeZone("Europe/Paris"));
        bean.setZones(List.of(TimeZone.getTimeZone("Asia/Tokyo"), TimeZone.getTimeZone("GMT+05:30")));
        bean.setMaybe(Optional.of(TimeZone.getTimeZone("America/Chicago")));

        final BsonDocument written = MongoDBBaseTestFixtures.encodeDocument(MongoDBBase.toDocument(bean));
        final ZoneBean read = MongoDBBase.toEntity(MongoDBBaseTestFixtures.decodeDocument(written), ZoneBean.class);
        assertAll(() -> assertEquals(new BsonString("Europe/Paris"), written.get("zone")),
                () -> assertEquals(List.of(new BsonString("Asia/Tokyo"), new BsonString("GMT+05:30")), written.getArray("zones")),
                () -> assertEquals("Europe/Paris", read.getZone().getID()), () -> assertEquals(bean.getZone(), read.getZone()),
                () -> assertEquals(bean.getZones(), read.getZones()), () -> assertEquals("America/Chicago", read.getMaybe().get().getID()),
                () -> assertEquals("Asia/Tokyo", MongoDBBaseTestFixtures.generalCodecDecode(TimeZone.class, new BsonString("Asia/Tokyo")).getID()));

        final Document currentForm = new Document("rawOffset", 3600000).append("_id", "Europe/Paris");
        final Document earlierForm = new Document("rawOffset", 3600000).append("ID", "Europe/Paris");
        assertAll(() -> assertEquals("Asia/Tokyo", MongoDBBase.toEntity(new Document("zone", "Asia/Tokyo"), ZoneBean.class).getZone().getID()),
                () -> assertEquals("Europe/Paris", MongoDBBase.toEntity(new Document("zone", currentForm), ZoneBean.class).getZone().getID()),
                () -> assertEquals("Europe/Paris", MongoDBBase.toEntity(new Document("zone", earlierForm), ZoneBean.class).getZone().getID()),
                () -> assertEquals(List.of(TimeZone.getTimeZone("UTC"), TimeZone.getTimeZone("Europe/Paris")),
                        MongoDBBase.toEntity(new Document("zones", List.of("UTC", currentForm)), ZoneBean.class).getZones()),
                () -> assertEquals("GMT+05:30", MongoDBBase.convertBsonValue("+05:30", TimeZone.class).getID()),
                () -> assertEquals("GMT", MongoDBBase.convertBsonValue("GMT", TimeZone.class).getID()),
                () -> assertEquals("Europe/Paris", MongoDBBase.convertBsonValue(earlierForm, TimeZone.class).getID()),
                () -> assertEquals("UTC",
                        MongoDBBaseTestFixtures
                                .generalCodecDecode(TimeZone.class, new BsonDocument("rawOffset", new BsonInt32(0)).append("_id", new BsonString("UTC")))
                                .getID()),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("zone", "Nowhere/Land"), ZoneBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("zone", ""), ZoneBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("zone", 5), ZoneBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("zone", new Document("x", 1)), ZoneBean.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("zone", new Document("rawOffset", 0).append("_id", "Nowhere/Land")), ZoneBean.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBaseTestFixtures.generalCodecDecode(TimeZone.class, new BsonString("Nowhere/Land"))));

        final Dataset tzDs = MongoDBBase.extractData(List.of(new Document("tz", "UTC"), new Document("tz", "Europe/Paris")), TimeZone.class);
        assertAll(() -> assertEquals("Asia/Tokyo", MongoDBBase.readRow(new Document("tz", "Asia/Tokyo"), TimeZone.class).getID()),
                () -> assertEquals("Asia/Tokyo", MongoDBBase.readRow(new Document("_id", 1).append("tz", "Asia/Tokyo"), TimeZone.class).getID()),
                () -> assertEquals(List.of(TimeZone.getTimeZone("UTC"), TimeZone.getTimeZone("Europe/Paris")),
                        MongoDBBase.toList(MongoDBBaseTestFixtures.iterableOf(List.of(new Document("tz", "UTC"), new Document("tz", "Europe/Paris"))),
                                TimeZone.class)),
                () -> assertEquals(List.of("tz"), tzDs.columnNames()), () -> assertEquals(TimeZone.getTimeZone("UTC"), tzDs.get(0, 0)),
                () -> assertEquals(TimeZone.getTimeZone("Europe/Paris"), tzDs.get(1, 0)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(new Document("tz", "Nowhere/Land"), TimeZone.class)));

        final ZoneBean customTzBean = new ZoneBean();
        customTzBean.setZone(new SimpleTimeZone(5 * 3600_000, "Europe/Paris"));
        final SimpleZoneBean simpleBean = new SimpleZoneBean();
        simpleBean.setZone(new SimpleTimeZone(3600_000, "Europe/Paris"));
        final BsonDocument writtenCustom = MongoDBBaseTestFixtures.encodeDocument(MongoDBBase.toDocument(customTzBean));
        final TimeZone readCustom = MongoDBBase.toEntity(MongoDBBaseTestFixtures.decodeDocument(writtenCustom), ZoneBean.class).getZone();
        assertAll(() -> assertEquals(new BsonString("Europe/Paris"), writtenCustom.get("zone")),
                () -> assertEquals(new BsonString("Europe/Paris"), MongoDBBaseTestFixtures.encodeDocument(MongoDBBase.toDocument(simpleBean)).get("zone")),
                () -> assertEquals(TimeZone.getTimeZone("Europe/Paris"), readCustom), () -> assertEquals(3600_000, readCustom.getRawOffset()));

        final MongoIterable<?> untouched = mock(MongoIterable.class);
        final IllegalArgumentException subEx = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.toEntity(new Document("zone", "Europe/Paris"), SimpleZoneBean.class));
        assertAll(() -> assertTrue(subEx.getMessage().contains("only the id of a time zone is stored"), subEx.getMessage()),
                () -> assertTrue(subEx.getMessage().contains("java.util.SimpleTimeZone"), subEx.getMessage()),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("zone", currentForm), SimpleZoneBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("zone", 5), SimpleZoneBean.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("zones", List.of("Europe/Paris")), SimpleZoneBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue("UTC", SimpleTimeZone.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(new Document("tz", "UTC"), SimpleTimeZone.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toList(MongoDBBaseTestFixtures.iterableOf(List.of(new Document("tz", "UTC"))), SimpleTimeZone.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of(new Document("tz", "UTC")), SimpleTimeZone.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.extractData(List.of("tz"), List.of(new Document("tz", "UTC")), SimpleTimeZone.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBaseTestFixtures.generalCodecDecode(SimpleTimeZone.class, new BsonString("UTC"))),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(untouched, SimpleTimeZone.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.checkResultClass(SimpleTimeZone.class)),
                () -> verifyNoInteractions(untouched), () -> MongoDBBase.checkResultClass(TimeZone.class), () -> assertEquals(3600_000,
                        MongoDBBase.toEntity(new Document("zone", new SimpleTimeZone(3600_000, "X")), SimpleZoneBean.class).getZone().getRawOffset()));

        for (final Object stored : new Object[] { true, new Date(1000), OID, List.of("UTC") }) {
            assertAll(String.valueOf(stored),
                    () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("zone", stored), SimpleZoneBean.class)),
                    () -> assertThrows(IllegalArgumentException.class,
                            () -> MongoDBBase.toEntity(new Document("zones", List.of(stored)), SimpleZoneBean.class)),
                    () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(stored, SimpleTimeZone.class)),
                    () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(new Document("tz", stored), SimpleTimeZone.class)));
        }
        assertAll(() -> assertNull(MongoDBBase.toEntity(new Document("zone", null), SimpleZoneBean.class).getZone()),
                () -> assertNull(MongoDBBase.convertBsonValue(null, SimpleTimeZone.class)));

        for (final Object value : List.of(true, new Date(0), List.of(1), OID, new Binary(new byte[] { 1 }))) {
            assertIae("only text is read as TimeZone", () -> MongoDBBase.convertBsonValue(value, TimeZone.class));
            assertIae("only text is read as TimeZone", () -> MongoDBBase.toEntity(new Document("zone", value), ZoneBean.class));
        }

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("zoneIds", List.of(true)), ZoneIdBean.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("zoneIds", List.of(new Document("x", 1))), ZoneIdBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("zoneId", true), ZoneIdBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("tzList", List.of(1)), ZoneIdBean.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("zoneMap", new Document("k", true)), ZoneIdBean.class)),
                () -> assertEquals(List.of(ZoneId.of("Asia/Tokyo")),
                        MongoDBBase.toEntity(new Document("zoneIds", List.of("Asia/Tokyo")), ZoneIdBean.class).getZoneIds()));
    }

    // ---- Binary & ByteBuffer conversion ----

    @Test
    void binaryPropertiesArraysCollectionsMapsAndBuffersDecodeWithoutMutatingSource() {
        final byte[] expected = { 4, 5, 6 };
        final Binary binary = new Binary(expected);
        final Document child = new Document("buffer", binary).append("bytes", binary);
        final Document row = new Document("buffer", expected).append("bytes", binary).append("child", child);

        final BinaryEntity entity = MongoDBBase.toEntity(row, BinaryEntity.class);
        assertEquals(ByteBuffer.wrap(expected), entity.getBuffer());
        assertArrayEquals(expected, entity.getBytes());
        assertEquals(ByteBuffer.wrap(expected), entity.getChild().getBuffer());
        assertArrayEquals(expected, entity.getChild().getBytes());
        assertSame(expected, row.get("buffer"));
        assertSame(binary, row.get("bytes"));
        assertSame(child, row.get("child"));
        assertSame(binary, child.get("buffer"));
        assertEquals(ByteBuffer.wrap(expected), MongoDBBase.toEntity(new Document("child.buffer", binary), BinaryEntity.class).getChild().getBuffer());

        final byte[] payload = { 1, 2, 3 };
        final Document decodedDoc = new DocumentCodec().decode(new BsonDocumentReader(new BsonDocument("value", new BsonBinary(payload))),
                DecoderContext.builder().build());
        assertInstanceOf(Binary.class, decodedDoc.get("value"));
        for (final Document r : List.of(new Document("value", payload), decodedDoc)) {
            assertEquals(ByteBuffer.wrap(payload), MongoDBBase.readRow(r, ByteBuffer.class));
            assertArrayEquals(payload, MongoDBBase.readRow(r, byte[].class));
        }

        final ByteBuffer readOnly = ByteBuffer.wrap(new byte[] { 0, 1, 2, 3, 0 }).asReadOnlyBuffer();
        readOnly.position(1);
        readOnly.limit(4);
        final BinaryEntity fromBuf = MongoDBBase.toEntity(new Document("bytes", readOnly).append("buffer", readOnly), BinaryEntity.class);
        assertArrayEquals(payload, fromBuf.getBytes());
        assertSame(readOnly, fromBuf.getBuffer());
        assertEquals(1, readOnly.position());
        assertEquals(4, readOnly.limit());

        final byte[] bytes = { 7, 8, 9 };
        final Binary bin789 = new Binary(bytes);
        final Object[] arrValues = { bytes, bin789, null };
        for (final Object input : List.of(arrValues, Arrays.asList(arrValues))) {
            final Document arrRow = new Document("bufferArray", input).append("byteArrayArray", input).append("rawArray", arrValues);
            final BinaryEntity arrEntity = MongoDBBase.toEntity(arrRow, BinaryEntity.class);
            assertEquals(ByteBuffer.wrap(bytes), arrEntity.getBufferArray()[0]);
            assertEquals(ByteBuffer.wrap(bytes), arrEntity.getBufferArray()[1]);
            assertNull(arrEntity.getBufferArray()[2]);
            assertArrayEquals(bytes, arrEntity.getByteArrayArray()[0]);
            assertArrayEquals(bytes, arrEntity.getByteArrayArray()[1]);
            assertNull(arrEntity.getByteArrayArray()[2]);
            assertSame(arrValues, arrEntity.getRawArray());
            assertSame(input, arrRow.get("bufferArray"));
            assertSame(bin789, arrValues[1]);
        }

        final ByteBuffer[] typedBufs = { ByteBuffer.wrap(bytes), null };
        final byte[][] typedArrs = { bytes, null };
        final BinaryEntity typed = MongoDBBase.toEntity(new Document("bufferArray", typedBufs).append("byteArrayArray", typedArrs), BinaryEntity.class);
        assertSame(typedBufs, typed.getBufferArray());
        assertSame(typedArrs, typed.getByteArrayArray());

        final List<Object> listValues = Arrays.asList(bytes, bin789, null);
        final Document listRow = new Document("buffers", listValues).append("byteArrays", listValues).append("rawValues", listValues);
        final BinaryEntity listEntity = MongoDBBase.toEntity(listRow, BinaryEntity.class);
        assertEquals(ByteBuffer.wrap(bytes), listEntity.getBuffers().get(0));
        assertEquals(ByteBuffer.wrap(bytes), listEntity.getBuffers().get(1));
        assertNull(listEntity.getBuffers().get(2));
        assertArrayEquals(bytes, listEntity.getByteArrays().get(0));
        assertArrayEquals(bytes, listEntity.getByteArrays().get(1));
        assertNull(listEntity.getByteArrays().get(2));
        assertSame(listValues, listEntity.getRawValues());

        final Map<String, Object> mapValues = new LinkedHashMap<>();
        mapValues.put("array", bytes);
        mapValues.put("binary", bin789);
        mapValues.put("missing", null);
        final Document mapRow = new Document("bufferMap", mapValues).append("byteArrayMap", mapValues).append("rawMap", mapValues);
        final BinaryEntity mapEntity = MongoDBBase.toEntity(mapRow, BinaryEntity.class);
        assertEquals(ByteBuffer.wrap(bytes), mapEntity.getBufferMap().get("array"));
        assertEquals(ByteBuffer.wrap(bytes), mapEntity.getBufferMap().get("binary"));
        assertNull(mapEntity.getBufferMap().get("missing"));
        assertArrayEquals(bytes, mapEntity.getByteArrayMap().get("array"));
        assertArrayEquals(bytes, mapEntity.getByteArrayMap().get("binary"));
        assertNull(mapEntity.getByteArrayMap().get("missing"));
        assertSame(mapValues, mapEntity.getRawMap());

        final ByteBuffer sliced = ByteBuffer.wrap(new byte[] { 0, 7, 8, 9, 0 }).asReadOnlyBuffer();
        sliced.position(1);
        sliced.limit(4);
        for (final Object[] values : Arrays.asList(new Binary[] { bin789, null }, new byte[][] { bytes, null }, new ByteBuffer[] { sliced, null },
                new Object[] { bytes, bin789, sliced, null })) {
            final Document srcRow = new Document("buffers", values).append("byteArrays", values).append("rawArray", values);
            final BinaryEntity srcEntity = MongoDBBase.toEntity(srcRow, BinaryEntity.class);
            for (int i = 0; i < values.length - 1; i++) {
                assertEquals(ByteBuffer.wrap(bytes), srcEntity.getBuffers().get(i));
                assertArrayEquals(bytes, srcEntity.getByteArrays().get(i));
            }
            assertNull(srcEntity.getBuffers().get(values.length - 1));
            assertNull(srcEntity.getByteArrays().get(values.length - 1));
            assertSame(values, srcEntity.getRawArray());
            assertEquals(1, sliced.position());
            assertEquals(4, sliced.limit());
        }
    }

    @Test
    void byteBufferBase64TextBlankCollectionsWrappersAndRejections() {
        for (final Object value : List.of(true, OID, 5, new Date(0), List.of(1, 2))) {
            assertIae("java.nio.ByteBuffer", () -> MongoDBBase.convertBsonValue(value, ByteBuffer.class));
            assertIae("java.nio.ByteBuffer", () -> MongoDBBase.toEntity(new Document("buffer", value), DateBean.class));
        }

        final ByteBuffer expected = ByteBuffer.wrap(new byte[] { 1, 2 });
        final ByteBuffer single = MongoDBBase.convertBsonValue("AQI=", ByteBuffer.class);
        assertAll(() -> assertEquals(0, single.position()), () -> assertEquals(2, single.remaining()), () -> assertEquals(expected, single),
                () -> assertEquals(expected, MongoDBBase.convertBsonValue(new Binary(new byte[] { 1, 2 }), ByteBuffer.class)),
                () -> assertEquals(ByteBuffer.wrap(new byte[] { 3 }),
                        MongoDBBase.toEntity(new Document("buffer", new byte[] { 3 }), DateBean.class).getBuffer()),
                () -> assertEquals(ByteBuffer.wrap(new byte[] { 7 }), MongoDBBase.convertBsonValue("Bw==", ByteBuffer.class)),
                () -> assertEquals(expected, MongoDBBase.toEntity(new Document("buffer", "AQI="), DateBean.class).getBuffer()),
                () -> assertEquals(expected, MongoDBBase.readRow(new Document("a", "AQI="), ByteBuffer.class)),
                () -> assertEquals(expected, MongoDBBase.toEntity(new Document("buffers", List.of("AQI=")), BufferListBean.class).getBuffers().get(0)),
                () -> assertEquals(expected, MongoDBBase.toEntity(new Document("bufferArray", "[\"AQI=\"]"), BufferListBean.class).getBufferArray()[0]),
                () -> assertEquals(expected, MongoDBBaseTestFixtures.generalCodecDecode(ByteBuffer.class, new BsonString("AQI="))));

        final List<ByteBuffer> buffers = MongoDBBase.toEntity(new Document("buffers", "AQI="), BufferListBean.class).getBuffers();
        final Set<ByteBuffer> bufferSet = MongoDBBase.toEntity(new Document("bufferSet", "AQI="), BufferSetBean.class).getBufferSet();
        assertAll(() -> assertEquals(1, buffers.size()), () -> assertEquals(0, buffers.get(0).position()), () -> assertEquals(2, buffers.get(0).remaining()),
                () -> assertEquals(expected, buffers.get(0)), () -> assertEquals(1, bufferSet.size()),
                () -> assertEquals(2, bufferSet.iterator().next().remaining()), () -> assertTrue(bufferSet.contains(expected)));

        for (final String blank : new String[] { "", " ", " \t " }) {
            assertAll(blank, () -> assertNull(MongoDBBase.toEntity(new Document("buffers", blank), BufferListBean.class).getBuffers()),
                    () -> assertNull(MongoDBBase.toEntity(new Document("bufferSet", blank), BufferSetBean.class).getBufferSet()));
        }

        final Optional<List<ByteBuffer>> optionalList = MongoDBBase.toEntity(new Document("buffers", "AQI="), OptionalBufferListBean.class).getBuffers();
        final List<Optional<ByteBuffer>> listOfOptionals = MongoDBBase.toEntity(new Document("buffers", "AQI="), BufferOptionalListBean.class).getBuffers();
        assertAll(() -> assertEquals(1, optionalList.get().size()), () -> assertEquals(0, optionalList.get().get(0).position()),
                () -> assertEquals(expected, optionalList.get().get(0)), () -> assertEquals(1, listOfOptionals.size()),
                () -> assertEquals(0, listOfOptionals.get(0).get().position()), () -> assertEquals(expected, listOfOptionals.get(0).get()));
    }

    // ---- Helpers & Fixtures ----

    private static void inLosAngeles(final Runnable body) {
        final TimeZone saved = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("America/Los_Angeles"));
        try {
            body.run();
        } finally {
            TimeZone.setDefault(saved);
        }
    }

    private static IllegalArgumentException assertIae(final String expectedPart, final Executable executable) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, executable);
        assertTrue(e.getMessage().contains(expectedPart), e.getMessage());
        return e;
    }

    private static void assertUtcCalendar(final Object actual) {
        final GregorianCalendar calendar = assertInstanceOf(GregorianCalendar.class, actual);
        assertAll(() -> assertEquals(MILLIS, calendar.getTimeInMillis()), () -> assertEquals(0, calendar.getTimeZone().getRawOffset()),
                () -> assertEquals(22, calendar.get(Calendar.HOUR_OF_DAY)), () -> assertEquals(14, calendar.get(Calendar.DAY_OF_MONTH)));
    }

    private static void assertUtcXmlCalendar(final Object actual) {
        final XMLGregorianCalendar calendar = assertInstanceOf(XMLGregorianCalendar.class, actual);
        assertAll(() -> assertEquals("1971-01-01T00:00:00.123Z", calendar.toXMLFormat()), () -> assertEquals(0, calendar.getTimezone()),
                () -> assertEquals(XML_MILLIS, calendar.toGregorianCalendar().getTimeInMillis()));
    }

    private static void assertTokyoCalendar(final Object actual) {
        final Calendar calendar = assertInstanceOf(Calendar.class, actual);
        assertAll(() -> assertEquals(XML_MILLIS, calendar.getTimeInMillis()), () -> assertEquals("GMT+09:00", calendar.getTimeZone().getID()));
    }

    private static void assertTokyoXmlCalendar(final Object actual) {
        assertEquals("1971-01-01T09:00:00.123+09:00", assertInstanceOf(XMLGregorianCalendar.class, actual).toXMLFormat());
    }

    @Test
    void aCustomDateSubclassIsCreatedForAPropertyRecordComponentAndArray() {
        final Date date = new Date(MILLIS);
        final EventDate expected = new EventDate(MILLIS);

        for (final Object stored : List.of(date, MILLIS, new BsonDateTime(MILLIS))) {
            final Document source = new Document("at", stored).append("array", List.of(stored)).append("setterDate", stored);
            final EventDates bean = MongoDBBase.toEntity(source, EventDates.class);

            assertAll(stored.toString(), () -> assertEventDate(expected, bean.getAt()), () -> assertEventDate(expected, bean.getArray()[0]),
                    () -> assertEquals(SetterDate.class, bean.getSetterDate().getClass()), () -> assertEquals(MILLIS, bean.getSetterDate().getTime()),
                    () -> assertEventDate(expected, MongoDBBase.toEntity(source, EventDateRecord.class).at()));
        }

        final EventDate held = new EventDate(1);
        final EventDate[] array = MongoDBBase.convertBsonValue(List.of(date), EventDate[].class);
        assertAll(() -> assertEventDate(expected, MongoDBBase.toEntity(new Document("array", date), EventDates.class).getArray()[0]),
                () -> assertEventDate(expected, MongoDBBase.toEntity(new Document("child.at", date), EventDateParent.class).getChild().getAt()),
                () -> assertEventDate(expected, MongoDBBase.readRow(new Document("at", date), EventDate.class)),
                () -> assertEventDate(expected, MongoDBBase.convertBsonValue(date, EventDate.class)), () -> assertEventDate(expected, array[0]),
                () -> assertSame(held, MongoDBBase.toEntity(new Document("at", held), EventDates.class).getAt()),
                () -> assertNull(MongoDBBase.toEntity(new Document("at", null), EventDates.class).getAt()),
                () -> assertNull(MongoDBBase.convertBsonValue(null, EventDate.class)));
    }

    @Test
    void anInheritedTypeVariableBoundToACustomDateKeepsItsConcreteClass() {
        final EventDate expected = new EventDate(MILLIS);
        for (final Object value : List.of(new Date(MILLIS), MILLIS, new BsonDateTime(MILLIS))) {
            final Document source = new Document("value", value);
            assertEventDate(expected, MongoDBBase.toEntity(source, EventDateBox.class).getValue());
            assertEventDate(expected, MongoDBBase.toEntity(new Document("box", source), InheritedDates.class).box().getValue());
        }
        assertSame(expected, MongoDBBase.toEntity(new Document("value", expected), EventDateBox.class).getValue());
        assertNull(MongoDBBase.toEntity(new Document("value", null), EventDateBox.class).getValue());
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("value", new Date()), UnconstructibleDateBox.class));
    }

    @Test
    void aContainerOfACustomDateSubclassHoldsPlainDates() {
        final Date date = new Date(MILLIS);

        for (final Object stored : List.of(date, new BsonDateTime(MILLIS))) {
            final Document source = new Document("list", List.of(stored)).append("byName", new Document("a", stored))
                    .append("maybe", stored)
                    .append("nested", new Document("a", List.of(stored)))
                    .append("sorted", List.of(stored))
                    .append("byUnit", new Document("DAYS", stored))
                    .append("counts", List.of(stored));
            final EventDates bean = MongoDBBase.toEntity(source, EventDates.class);

            assertAll(stored.toString(), () -> assertPlainDates(date, bean.getList()), () -> assertPlainDates(date, bean.getByName().values()),
                    () -> assertPlainDates(date, bean.getMaybe().stream().toList()), () -> assertPlainDates(date, bean.getNested().get("a")),
                    () -> assertPlainDates(date, bean.getSorted()), () -> assertPlainDates(date, bean.getByUnit().values()),
                    () -> assertEquals(Set.of(TimeUnit.DAYS), bean.getByUnit().keySet()), () -> assertPlainDates(date, bean.getCounts().elementSet()),
                    () -> assertPlainDates(date, MongoDBBase.toEntity(source, EventDateRecord.class).list()));
        }

        final EventDates counted = MongoDBBase.toEntity(new Document("counts", new Document(String.valueOf(MILLIS), 2)), EventDates.class);
        final EventDates keyed = MongoDBBase.toEntity(new Document("labels", new Document("1700000000123", "a").append("1700000000124", "b")),
                EventDates.class);
        assertAll(() -> assertPlainDates(date, counted.getCounts().elementSet()), () -> assertEquals(2, counted.getCounts().size()),
                () -> assertEquals(List.of("a", "b"), List.copyOf(keyed.getLabels().values())));
    }

    @Test
    void aCodecOfItsOwnReadsAPropertyOfACustomDateSubclass() {
        final EventDate expected = new EventDate(1_700_000_000_000L);

        for (final Object seconds : List.of(1_700_000_000, 1_700_000_000L, "1700000000", new BsonInt32(1_700_000_000))) {
            final Document source = new Document("at", seconds);

            assertAll(seconds.toString(), () -> assertEventDate(expected, MongoDBBase.toEntity(source, SecondsBean.class).getAt()),
                    () -> assertEventDate(expected, MongoDBBase.toEntity(source, SecondsRecord.class).at()));
        }

        final Document unreadable = new Document("at", new Date(MILLIS));
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(unreadable, SecondsBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(unreadable, SecondsRecord.class)));
    }

    @Test
    void aDateSubclassWithoutAUsableConstructorIsRejected() {
        final Date date = new Date(MILLIS);

        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.convertBsonValue(date, UnconstructibleDate.class));
        assertTrue(failure.getMessage().contains("UnconstructibleDate"), failure.getMessage());
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("date", date), UnconstructibleDates.class));
        assertPlainDates(date, MongoDBBase.toEntity(new Document("dates", List.of(date)), UnconstructibleDates.class).dates());
    }

    @Test
    void sqlDatesAndPlainDatesKeepTheirClasses() {
        final Date date = new Date(MILLIS);
        final PlainDates bean = MongoDBBase
                .toEntity(new Document("date", date).append("timestamp", date).append("sqlDate", date).append("dates", List.of(date)), PlainDates.class);

        assertAll(() -> assertSame(date, bean.getDates().getFirst()), () -> assertEquals(Date.class, bean.getDate().getClass()),
                () -> assertEquals(new Timestamp(MILLIS), bean.getTimestamp()), () -> assertEquals(java.sql.Date.class, bean.getSqlDate().getClass()),
                () -> assertEquals(MILLIS, bean.getSqlDate().getTime()));
    }

    private static void assertEventDate(final EventDate expected, final Date actual) {
        assertAll(() -> assertEquals(EventDate.class, actual.getClass()), () -> assertEquals(expected, actual));
    }

    private static void assertPlainDates(final Date expected, final Collection<?> actual) {
        final List<?> dates = List.copyOf(actual);
        assertAll(() -> assertEquals(List.of(expected), dates), () -> assertEquals(Date.class, dates.getFirst().getClass()));
    }

    private static void assertOneUtcCalendar(final Object actual) {
        final List<?> list = actual instanceof final Object[] array ? Arrays.asList(array) : assertInstanceOf(List.class, actual);
        final Calendar calendar = assertInstanceOf(Calendar.class, list.get(0));
        assertAll(() -> assertEquals(1, list.size()), () -> assertEquals(365L * 86_400_000L, calendar.getTimeInMillis()),
                () -> assertEquals("UTC", calendar.getTimeZone().getID()));
    }

    static final class FloatingNumber extends Number {
        private final double value;

        FloatingNumber(final double value) {
            this.value = value;
        }

        @Override
        public int intValue() {
            return (int) value;
        }

        @Override
        public long longValue() {
            return (long) value;
        }

        @Override
        public float floatValue() {
            return (float) value;
        }

        @Override
        public double doubleValue() {
            return value;
        }

        @Override
        public String toString() {
            return String.valueOf(value);
        }
    }

    public static class Box<T> {
        private List<T> items;
        private T value;

        public List<T> getItems() {
            return items;
        }

        public void setItems(final List<T> items) {
            this.items = items;
        }

        public T getValue() {
            return value;
        }

        public void setValue(final T value) {
            this.value = value;
        }
    }

    @Data
    public static class TimeEntity {
        private LocalDate day;
        private LocalDateTime dateTime;
        private LocalTime time;
        private List<LocalDate> days;
    }

    @Data
    public static class InstantEntity {
        private Date date;
        private Instant instant;
        private ZonedDateTime zoned;
        private OffsetDateTime offset;
        private Timestamp timestamp;
        private Map<String, LocalDate> dayByName;
    }

    @Data
    public static class Temporals {
        private ZonedDateTime zoned;
        private OffsetDateTime offset;
        private OffsetTime offsetTime;
        private Instant instant;
        private LocalDateTime local;
        private Date date;
        private List<ZonedDateTime> zonedList;
        private Map<String, OffsetDateTime> offsetByName;
        private Box<ZonedDateTime> zonedBox;
        private Optional<ZonedDateTime> optionalZoned;
        private Box<Optional<LocalDate>> optionalDay;
    }

    public record TemporalRecord(ZonedDateTime zoned, OffsetDateTime offset) {
    }

    @SuppressWarnings("serial")
    public static class EventDate extends Date {
        public EventDate(final long millis) {
            super(millis);
        }
    }

    @SuppressWarnings("serial")
    public static class SetterDate extends Date {
        public SetterDate() {
            super(0);
        }
    }

    @SuppressWarnings("serial")
    public static class UnconstructibleDate extends Date {
        public UnconstructibleDate(final String text) {
            super(text.length());
        }
    }

    @Data
    public static class EventDateParent {
        private EventDates child;
    }

    public static class EventDateBox extends Box<EventDate> {
    }

    public static class UnconstructibleDateBox extends Box<UnconstructibleDate> {
    }

    public record InheritedDates(EventDateBox box) {
    }

    @Data
    public static class EventDates {
        private EventDate at;
        private List<EventDate> list;
        private EventDate[] array;
        private Map<String, EventDate> byName;
        private Optional<EventDate> maybe;
        private Map<String, List<EventDate>> nested;
        private SortedSet<EventDate> sorted;
        private SetterDate setterDate;
        private EnumMap<TimeUnit, EventDate> byUnit;
        private Multiset<EventDate> counts;
        private Map<DayDate, String> labels;
    }

    @SuppressWarnings("serial")
    public static class DayDate extends Date {
        public DayDate(final long millis) {
            super(millis / 86_400_000 * 86_400_000);
        }
    }

    public static class SecondsType extends AbstractType<EventDate> {
        public SecondsType() {
            super("EventSeconds");
        }

        @Override
        public Class<EventDate> javaType() {
            return EventDate.class;
        }

        @Override
        public String stringOf(final EventDate date) {
            return date == null ? null : String.valueOf(date.getTime() / 1000);
        }

        @Override
        public EventDate valueOf(final String seconds) {
            return seconds == null ? null : new EventDate(Long.parseLong(seconds) * 1000);
        }
    }

    @Data
    public static class SecondsBean {
        @Type(clazz = SecondsType.class)
        private EventDate at;
    }

    public record SecondsRecord(@Type(clazz = SecondsType.class) EventDate at) {
    }

    public record UnconstructibleDates(UnconstructibleDate date, List<UnconstructibleDate> dates) {
    }

    public record EventDateRecord(EventDate at, List<EventDate> list) {
    }

    @Data
    public static class PlainDates {
        private Date date;
        private Timestamp timestamp;
        private java.sql.Date sqlDate;
        private List<Date> dates;
    }

    @Data
    public static class InnerD {
        private LocalDate d;
    }

    @Data
    public static class InnerHolder {
        private InnerD[] arr;
        private List<InnerD> list;
        private Set<InnerD> set;
    }

    @Data
    public static class Calendars {
        private Calendar calendar;
        private GregorianCalendar gregorian;
        private List<Calendar> calendars;
        private Timestamp timestamp;
        private Map<String, Calendar> calendarByName;
        private Box<Calendar> calendarBox;
    }

    @Data
    public static class XmlCalendarBean {
        private XMLGregorianCalendar at;
        private List<XMLGregorianCalendar> ats;
        private Optional<XMLGregorianCalendar> maybe;
        private Box<XMLGregorianCalendar> box;
        private Long count;
    }

    public record XmlCalendarRecord(XMLGregorianCalendar at, List<XMLGregorianCalendar> ats) {
    }

    @Data
    public static class CalendarElementsBean {
        private Calendar plain;
        private List<Calendar> calendars;
        private Map<String, XMLGregorianCalendar> byKey;
        private List<List<XMLGregorianCalendar>> nested;
        private Optional<Calendar> maybe;
        private Box<XMLGregorianCalendar> box;
    }

    public record CalendarElementsRecord(List<Calendar> calendars, Optional<XMLGregorianCalendar> maybe) {
    }

    @Data
    public static class PrecisionBean {
        private Instant instant;
        private Date date;
        private long millis;
        private BigInteger bigInt;
    }

    public static final class Event {
        public LocalDateTime start;
    }

    @Data
    public static class DateBean {
        private LocalDate day;
        private Instant instant;
        private Optional<LocalDate> maybeDay;
        private Date date;
        private ByteBuffer buffer;
    }

    @Data
    public static class WrappedDateBean {
        private Optional<Date> maybeDate;
        private Optional<Instant> maybeInstant;
        private Holder<Date> heldDate;
        private u.Nullable<Instant> nullableInstant;
    }

    @Data
    public static class NestedOptionalInstantBean {
        private Optional<Optional<Instant>> at;
    }

    @Data
    public static class HolderOptionalInstantBean {
        private Holder<Optional<Instant>> at;
    }

    @Data
    public static class DateTimeBean {
        private Calendar calendar;
        private GregorianCalendar gregorian;
        private LocalDate day;
        private LocalDateTime dateTime;
        private ZonedDateTime zoned;
        private OffsetDateTime offset;
        private Optional<LocalDate> maybe;
        private List<Calendar> calendars;
        private Long count;
    }

    @Data
    public static class DateTimeListBean {
        private List<LocalDate> days;
        private Calendar[] calendars;
        private List<XMLGregorianCalendar> xmlCalendars;
        private Optional<List<ZonedDateTime>> maybeZoned;
        private List<List<LocalDateTime>> nested;
        private List<String> names;
        private List<Long> counts;
        private Object[] objects;
    }

    @Data
    public static class DateTimeListHolder {
        private DateTimeListBean inner;
    }

    @Data
    public static class WrapperBean {
        private Holder<Calendar> calendar;
        private Holder<LocalDate> day;
        private Holder<XMLGregorianCalendar> xml;
        private Holder<OffsetTime> time;
        private List<Holder<Long>> counts;
        private List<Number> numbers;
        private Optional<Number> maybeNumber;
    }

    public record WrapperRecord(Holder<Calendar> calendar) {
    }

    @Data
    public static class DateTimeTextBean {
        private List<Calendar> calendars;
        private Box<Calendar> calendarBox;
        private Box<List<LocalDate>> dayListBox;
        private Optional<List<ZonedDateTime>> zoned;
        private List<Date> dates;
    }

    public record DayListRecord(List<LocalDate> days, List<Calendar> calendars) {
    }

    @Data
    public static class LocalDateListBean {
        private List<LocalDate> dates;
    }

    public static class LocalDates extends ArrayList<LocalDate> {
    }

    @Data
    public static class LocalDateSubclassBean {
        private LocalDates dates;
    }

    @Data
    public static class OffsetTimeBean {
        private List<OffsetTime> times;
        private OffsetTime[] timeArray;
    }

    @Data
    public static class ZoneBean {
        private TimeZone zone;
        private List<TimeZone> zones;
        private Optional<TimeZone> maybe;
    }

    @Data
    public static class SimpleZoneBean {
        private SimpleTimeZone zone;
        private List<SimpleTimeZone> zones;
    }

    @Data
    public static class ZoneIdBean {
        private ZoneId zoneId;
        private List<ZoneId> zoneIds;
        private List<TimeZone> tzList;
        private Map<String, ZoneId> zoneMap;
    }

    @Data
    public static class BinaryEntity {
        private ByteBuffer buffer;
        private byte[] bytes;
        private BinaryEntity child;
        private ByteBuffer[] bufferArray;
        private byte[][] byteArrayArray;
        private Object[] rawArray;
        private List<ByteBuffer> buffers;
        private List<byte[]> byteArrays;
        private List<Object> rawValues;
        private Map<String, ByteBuffer> bufferMap;
        private Map<String, byte[]> byteArrayMap;
        private Map<String, Object> rawMap;
    }

    @Data
    public static class BufferListBean {
        private List<ByteBuffer> buffers;
        private ByteBuffer[] bufferArray;
    }

    @Data
    public static class BufferSetBean {
        private Set<ByteBuffer> bufferSet;
    }

    @Data
    public static class OptionalBufferListBean {
        private Optional<List<ByteBuffer>> buffers;
    }

    @Data
    public static class BufferOptionalListBean {
        private List<Optional<ByteBuffer>> buffers;
    }
}
