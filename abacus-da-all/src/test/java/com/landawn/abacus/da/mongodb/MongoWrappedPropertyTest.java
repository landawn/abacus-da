package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.OffsetTime;
import java.time.ZoneId;
import java.util.Date;
import java.util.List;
import java.util.Optional;

import org.bson.BsonDocument;
import org.bson.BsonDocumentReader;
import org.bson.BsonDocumentWriter;
import org.bson.BsonInt32;
import org.bson.BsonTimestamp;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.EncoderContext;
import org.bson.types.BSONTimestamp;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.AccessFieldByMethod;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.JsonXmlConfig;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.u;

import lombok.Data;

class MongoWrappedPropertyTest {
    @Data
    public static class Details {
        private Optional<Optional<OffsetTime>> time;
        private Optional<Holder<ZoneId>> zone;
        private Optional<Optional<BsonValue>> bson;
        private Optional<Optional<ByteBuffer>> buffer;
        private Optional<Optional<Number>> number;
        private Optional<BSONTimestamp> stamp;
        private Optional<Object> untyped;
    }

    @Data
    public static class Parent {
        private Details child;
    }

    @Test
    void mutableDottedAndDirectPropertiesConvertTheInnermostValue() {
        for (final boolean dotted : List.of(true, false)) {
            final var values = new Document("time", "14:39-07:00").append("zone", "America/Los_Angeles")
                    .append("bson", 12)
                    .append("buffer", "AQI=")
                    .append("number", "9007199254740993.123456789");
            final Details details;
            if (dotted) {
                final Document row = new Document();
                values.forEach((k, v) -> row.put("child." + k, v));
                details = MongoDBBase.toEntity(row, Parent.class).getChild();
            } else {
                details = MongoDBBase.toEntity(values, Details.class);
            }
            assertAll(() -> assertEquals(Optional.of(Optional.of(OffsetTime.parse("14:39-07:00"))), details.getTime()),
                    () -> assertEquals(ZoneId.of("America/Los_Angeles"), details.getZone().orElseThrow().value()),
                    () -> assertEquals(Optional.of(Optional.of(new BsonInt32(12))), details.getBson()),
                    () -> assertEquals(Optional.of(Optional.of(ByteBuffer.wrap(new byte[] { 1, 2 }))), details.getBuffer()),
                    () -> assertEquals(Optional.of(Optional.of(new BigDecimal("9007199254740993.123456789"))), details.getNumber()));
        }
    }

    @Test
    void timestampAppliesTheSameTypeChecksAsAScalar() {
        final var timestamp = new BsonTimestamp(100, 23);
        assertEquals(Optional.of(new BSONTimestamp(100, 23)), MongoDBBase.toEntity(new Document("stamp", timestamp), Details.class).getStamp());
        for (final Object invalid : List.of(123, "invalid", false)) {
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("stamp", invalid), Details.class));
        }
    }

    @Test
    void alreadyWrappedValuesNullsAndUnboundTextKeepTheirMeaning() {
        final var alreadyWrapped = Optional.of(Optional.of(OffsetTime.parse("14:39-07:00")));
        final var doc = new Document("time", alreadyWrapped).append("untyped", "[1]").append("number", null);
        final var details = MongoDBBase.toEntity(doc, Details.class);
        assertSame(alreadyWrapped, details.getTime());
        assertEquals(Optional.of("[1]"), details.getUntyped());
        assertEquals(Optional.empty(), details.getNumber());
    }

    @Data
    public static class NumericBean {
        private Optional<Long> jdk;
        private u.Optional<Long> abacus;
        private u.Nullable<Long> nullable;
        private Holder<Long> holder;
    }

    public record NumericRecord(Optional<Long> jdk, u.Optional<Long> abacus, u.Nullable<Long> nullable, Holder<Long> holder) {
    }

    @Test
    void conversionBeforeWrappingAgreesWithRecordComponentsForFractionalNumbers() {
        final var decimal = new BigDecimal("9007199254740993.125");
        for (final Number value : List.of(1.75, decimal, new Decimal128(decimal))) {
            final var row = new Document("jdk", value).append("abacus", value).append("nullable", value).append("holder", value);
            final NumericRecord record = MongoDBBase.toEntity(row, NumericRecord.class);
            final NumericBean bean = MongoDBBase.toEntity(row, NumericBean.class);
            // Decimal128.longValue() goes through double and rounds the last digit up.
            assertEquals(Optional.of(value instanceof Double ? 1L : 9_007_199_254_740_993L), record.jdk());
            assertEquals(record.jdk(), bean.getJdk());
            assertEquals(record.abacus(), bean.getAbacus());
            assertEquals(record.nullable(), bean.getNullable());
            assertEquals(record.holder().value(), bean.getHolder().value());
        }
    }

    @Data
    public static class BaseRow {
        private Date date;
        private Number fraction;
    }

    @JsonXmlConfig(dateFormat = "yyyyMMdd", timeZone = "UTC", numberFormat = "0%")
    public static class DailyRow extends BaseRow {
    }

    public record CalendarRows(DailyRow today, List<DailyRow> days) {
    }

    public record Published(@JsonXmlField(direction = JsonXmlField.Direction.SERIALIZE_ONLY) DailyRow today, String label) {
    }

    @Entity
    @AccessFieldByMethod
    @Data
    public static class Missing {
        private String label;

        public DailyRow getToday() {
            return null;
        }
    }

    public record Calendar(Optional<Published> published, Optional<Missing> missing, Optional<CalendarRows> rows) {
    }

    public record Identified(String id, @Column(name = "_id") @JsonXmlField(numberFormat = "0%") Number fraction) {
    }

    public record Fraction(@Column(name = "_id") @JsonXmlField(numberFormat = "0%") Number fraction) {
    }

    @Test
    void aNumericAliasDoesNotReformatAnEmbeddedStringIdentifier() {
        final String json = """
                {"_id":"25%"}
                """;
        assertEquals(new Identified("25%", null), MongoDBBase.convertBsonValue(json, Identified.class));
        assertEquals(0.25, MongoDBBase.convertBsonValue(json, Fraction.class).fraction().doubleValue());
        assertEquals(new Identified("stored", null), MongoDBBase.convertBsonValue("""
                {"_id":"invalid","id":"stored"}
                """, Identified.class));
    }

    @Test
    void dottedStoredFieldsUseTheFormatOfTheResolvedBeanEvenWhenInherited() {
        final String fields = "\"date\":\"20250101\",\"fraction\":\"25%\"";
        final CalendarRows embedded = MongoDBBase.convertBsonValue("{\"today\":{" + fields + "},\"days\":[{" + fields + "}]}", CalendarRows.class);
        assertEquals(Date.from(Instant.parse("2025-01-01T00:00:00Z")), embedded.today().getDate());
        assertEquals(0.25, embedded.today().getFraction().doubleValue());

        final CalendarRows dotted = MongoDBBase.convertBsonValue("""
                {"today.date":"20250101","today.fraction":"25%","days.date":"20250101","days.fraction":"25%"}
                """, CalendarRows.class);
        assertEquals(embedded, dotted);
    }

    @Test
    void aSerializationOnlyParentAlsoExcludesItsDottedChildrenInStoredJson() {
        for (final String json : List.of("""
                {"today":{"fraction":"25%"},"label":"ok"}
                """, """
                {"today.fraction":"25%","label":"ok"}
                """)) {
            assertEquals(Optional.of(new Published(null, "ok")), MongoDBBase.toEntity(new Document("published", json), Calendar.class).published());
        }
        final var nativeRow = new Document("published", new Document("today.fraction", 0.25));
        assertEquals(0.25, MongoDBBase.toEntity(nativeRow, Calendar.class).published().orElseThrow().today().getFraction());
    }

    @Test
    void aMissingReadOnlyParentSkipsFormattedConversionInStoredJson() {
        final String json = """
                {"today.fraction":"invalid","label":"ok"}
                """;
        assertEquals("ok", MongoDBBase.toEntity(new Document("missing", json), Calendar.class).missing().orElseThrow().getLabel());
        assertThrows(ParsingException.class, () -> MongoDBBase.toEntity(new Document("rows", json), Calendar.class));
    }

    @Test
    void onlyTheFinalOccurrenceOfAFormattedFieldIsConverted() {
        final String amount = """
                {"value":"invalid","value":"9,007,199,254,740,993.12"}
                """;
        assertEquals(new BigDecimal("9007199254740993.12"), MongoDBBase.toEntity(new Document("amount", amount), Report.class).amount().orElseThrow().value());

        final String dates = """
                {"today.date":"invalid","today.date":"20250101"}
                """;
        assertEquals(Date.from(Instant.parse("2025-01-01T00:00:00Z")),
                MongoDBBase.toEntity(new Document("rows", dates), Calendar.class).rows().orElseThrow().today().getDate());

        final String invalid = """
                {"value":"1.23","value":"invalid"}
                """;
        assertThrows(ParsingException.class, () -> MongoDBBase.toEntity(new Document("amount", invalid), Report.class));
    }

    public record Amount(@JsonXmlField(numberFormat = "#,##0.00") Number value) {
    }

    public record Price(@JsonXmlField(numberFormat = "#,##0.00") BigDecimal value) {
    }

    public record Day(@JsonXmlField(dateFormat = "yyyyMMdd", timeZone = "UTC") Date date) {
    }

    public record Label(@JsonXmlField(direction = JsonXmlField.Direction.SERIALIZE_ONLY) String name, @JsonXmlField(name = "x", aliases = {
            "alias", "other" }) Number count){
    }

    public record Report(Optional<Amount> amount, Optional<Price> price, Optional<Day> day, Optional<Label> label) {
    }

    public record SensorData(Optional<List<Object>> readings) {
    }

    @Test
    void storedNonFiniteNumbersStayDistinctFromQuotedText() {
        final var samples = List.<Object> of(Double.NaN, "NaN", Double.POSITIVE_INFINITY, "Infinity", Double.NEGATIVE_INFINITY, "-Infinity");
        final var input = new SensorData(Optional.of(samples));
        assertEquals(input, roundTrip(input, "readings"));
        assertEquals(input, MongoDBBase.toEntity(new Document("readings", samples), SensorData.class));
    }

    // GeneralCodec writes a wrapped bean or list as JSON text. Exercise the actual stored representation.
    @SuppressWarnings("unchecked")
    private static <T> T roundTrip(final T value, final String field) {
        final var codec = new MongoDBBase.GeneralCodec<>((Class<T>) value.getClass());
        final var bson = new BsonDocument();
        codec.encode(new BsonDocumentWriter(bson), value, EncoderContext.builder().build());
        assertTrue(bson.isString(field));
        return codec.decode(new BsonDocumentReader(bson), DecoderContext.builder().build());
    }

    @Test
    void numberFormatsRetainDigitsBeyondDoublePrecision() {
        final var decimal = new BigDecimal("9007199254740993.12");
        final var amount = Optional.of(new Amount(decimal));
        final var price = Optional.of(new Price(decimal));
        assertAll(() -> assertEquals(amount, roundTrip(new Report(amount, null, null, null), "amount").amount()),
                () -> assertEquals(price, roundTrip(new Report(null, price, null, null), "price").price()));
    }

    @Test
    void annotatedDigitsAreACalendarDayWhileANativeDateKeepsItsInstant() {
        final var day = Optional.of(new Day(Date.from(Instant.parse("2025-01-01T00:00:00Z"))));
        assertEquals(day, roundTrip(new Report(null, null, day, null), "day").day());
        final var date = new Date(20250101L);
        final var nativeRow = new Document("day", new Document("date", date));
        assertEquals(Optional.of(new Day(date)), MongoDBBase.toEntity(nativeRow, Report.class).day());
    }

    @Test
    void storedJsonHonorsDirectionAndAliasesWhileNativeFieldsRemainReadable() {
        final var label = Optional.of(new Label("outgoing", 42));
        final var expected = Optional.of(new Label(null, 42));
        assertEquals(expected, roundTrip(new Report(null, null, null, label), "label").label());
        assertEquals(expected, MongoDBBase.toEntity(new Document("label", "{\"name\":\"outgoing\",\"alias\":42}"), Report.class).label());
        final var nativeRow = new Document("label", new Document("name", "outgoing").append("count", 42));
        assertEquals(label, MongoDBBase.toEntity(nativeRow, Report.class).label());
    }
}
