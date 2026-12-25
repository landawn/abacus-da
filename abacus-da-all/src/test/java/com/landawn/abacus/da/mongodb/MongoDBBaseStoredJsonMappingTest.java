/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetTime;
import java.time.Year;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.SortedMap;
import java.util.TimeZone;

import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonDocumentReader;
import org.bson.BsonDocumentWriter;
import org.bson.BsonInt32;
import org.bson.BsonJavaScriptWithScope;
import org.bson.BsonRegularExpression;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.EncoderContext;
import org.bson.types.BSONTimestamp;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

import com.landawn.abacus.annotation.AccessFieldByMethod;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.JsonXmlConfig;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.util.BiMap;
import com.landawn.abacus.util.Fraction;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.ImmutableBiMap;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.u;

import lombok.Data;

/**
 * Unit tests for stored-JSON decoding, formatted properties, and wrapped properties in {@link MongoDBBase},
 * covering exact numeric token preservation, typed/untyped map keys, sets/BiMaps, formatted fields,
 * nested {@code Optional}/{@code Holder} wrappers, and legacy JSON array text.
 */
@SuppressWarnings("serial")
class MongoDBBaseStoredJsonMappingTest {

    // ---- Stored JSON maps, beans, numbers, keys & arrays ----

    @Test
    void stringSlotsInStoredJsonKeepNumericSpelling() {
        final String numbers = "[1.00,1e3,007,0.10000000000000000001,\"1e3\"]";
        final var row = new Document("nested", "{\"code\":1.00,\"tags\":" + numbers + "}").append("values", "{\"a\":1.00,\"b\":1e3}")
                .append("wrapped", numbers);
        final List<String> tags = List.of("1.00", "1e3", "007", "0.10000000000000000001", "1e3");
        assertEquals(new StoredCodes(new Codes("1.00", tags), Map.of("a", "1.00", "b", "1e3"), Optional.of(tags)),
                MongoDBBase.toEntity(row, StoredCodes.class));
    }

    @Test
    void broadInterfacesAndMutablePropertiesRetainCompatibleBsonValuesOnly() {
        final var child = new Document("x", 1);
        final var list = new ArrayList<>(List.of(1));
        final var row = MongoDBBase.toEntity(new Document("saved", List.of(child, list)).append("ordered", List.of(42)), Interfaces.class);
        assertSame(child, row.saved().getFirst());
        assertSame(list, row.saved().getLast());
        assertEquals(42, row.ordered().getFirst());
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("ordered", List.of(child)), Interfaces.class));

        final var timestamp = new BsonTimestamp(1, 2);
        final var fields = new Document("saved", child).append("ordered", timestamp).append("optional", child).append("comparison", timestamp);
        final var mutable = MongoDBBase.toEntity(fields, MutableInterfaces.class);
        assertSame(child, mutable.getSaved());
        assertSame(timestamp, mutable.getOrdered());
        assertSame(child, mutable.getOptional().orElseThrow());
        assertSame(timestamp, mutable.getComparison().orElseThrow());
        assertEquals(new ScalarInterfaces(child, timestamp), MongoDBBase.toEntity(fields, ScalarInterfaces.class));
        assertNull(MongoDBBase.toEntity(new Document("saved", null), MutableInterfaces.class).getSaved());

        for (final String name : List.of("saved", "ordered", "optional", "comparison")) {
            final var invalid = new Document(name, new BsonRegularExpression("pattern"));
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(invalid, MutableInterfaces.class));
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("child." + name, invalid.get(name)), InterfaceOwner.class));
            if (name.equals("saved") || name.equals("ordered")) {
                assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(invalid, ScalarInterfaces.class));
            }
        }
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("saved", timestamp), MutableInterfaces.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("ordered", child), MutableInterfaces.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("saved", new Object()), MutableInterfaces.class));
    }

    @Test
    void jsonObjectTextPreservesValueTokensAndRejectsCollidingKeys() {
        final String json = """
                {"1":"123","2":123,"3":"true","4":true,"5":"null","6":null,"7":"[7]","8":[7]}
                """;
        final Map<Integer, Object> expected = new LinkedHashMap<>();
        expected.put(1, "123");
        expected.put(2, 123);
        expected.put(3, "true");
        expected.put(4, true);
        expected.put(5, "null");
        expected.put(6, null);
        expected.put(7, "[7]");
        expected.put(8, List.of(7));

        for (final Object source : List.of(json, Document.parse(json), MongoDBBase.fromJson(json, Document.class))) {
            final Document document = new Document("data", source);
            assertEquals(expected, MongoDBBase.toEntity(document, Values.class).data());
            assertEquals(expected, MongoDBBase.toEntity(document, MutableValues.class).getData());
            assertEquals(expected, MongoDBBase.toEntity(document, Wrapped.class).data().orElseThrow());
            assertEquals(expected, MongoDBBase.convertBsonValue(source, NumberedValues.class));
            assertSame(source, document.get("data"));
        }

        for (final String colliding : List.of("{\"1\":null,\"01\":7}", "{\"1\":7,\"01\":null}")) {
            final Document doc = new Document("data", colliding);
            for (final Class<?> target : List.of(Values.class, MutableValues.class, Wrapped.class)) {
                final var failure = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(doc, target));
                assertTrue(failure.getMessage().contains("\"1\" and \"01\""), failure::getMessage);
            }
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(colliding, NumberedValues.class));
        }

        final var decimalExpected = Map.of(BigDecimal.ONE, 3L, new BigDecimal("1.0"), 5L);
        for (final Object source : List.of("{1:3,1.0:5}", new Document("1", 3).append("1.0", 5), decimalExpected)) {
            assertEquals(decimalExpected, MongoDBBase.toEntity(new Document("byScale", source), PriceIndex.class).byScale());
            final Document row = new Document("sorted", source);
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(row, PriceIndex.class));
            assertSame(source, row.get("sorted"));
        }
    }

    @Test
    void numericScaleIdentityPreservedAcrossMapsSetsBiMapsAndUntypedContainers() {
        assertArrayEquals(new Amount[] { new Amount(2) }, MongoDBBase.convertBsonValue("[{null:1,amount:2}]", Amount[].class));
        for (final Class<?> type : List.of(Number[].class, BigDecimal[].class, Decimal128[].class)) {
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue("[true,false]", type));
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(List.of(true, false), type));
        }

        final BigDecimal scaled = new BigDecimal("1.00");
        final Document fields = new Document("1.0", 1).append("1.00", 2);
        final Map<Number, Long> expected = Map.of(1d, 1L, scaled, 2L);
        for (final Object source : List.of(fields, fields.toJson())) {
            final KeyValues result = MongoDBBase.toEntity(new Document("keys", source), KeyValues.class);
            assertEquals(Map.of(Optional.of(1d), 1L, Optional.of(scaled), 2L), result.keys());
            assertEquals(expected, MongoDBBase.convertBsonValue(source, NumberFields.class));
        }
        assertEquals(expected, MongoDBBase.readRow(fields, NumberFields.class));
        assertEquals(expected, MongoDBBase.convertBsonValue("{1.0:1,1.00:2}", NumberFields.class));

        final String numbers = "[1.0,1.00,1.0]";
        final Document setRow = new Document("data", numbers).append("wrapped", List.of("1.0", "1.00"))
                .append("normal", numbers)
                .append("nested", "[[1.0],[1.00]]")
                .append("beans", "[{\"amount\":1.0},{\"amount\":1.00}]");
        final KeyValues setResult = MongoDBBase.toEntity(setRow, KeyValues.class);
        assertEquals(Set.of(1d, scaled), setResult.data());
        assertEquals(Set.of(Optional.of(1d), Optional.of(scaled)), setResult.wrapped());
        assertEquals(Set.of(List.of(1d), List.of(scaled)), setResult.nested());
        assertEquals(Set.of(new Amount(1d), new Amount(scaled)), setResult.beans());
        assertEquals(List.of(1d, 1d, 1d), setResult.normal());
        assertEquals(Set.of(1d, scaled), MongoDBBase.readRow(new Document("a", "1.0").append("b", "1.00"), AmountSet.class));

        final Document biValues = new Document("a", "1.0").append("b", "1.00");
        final Document biBeans = new Document("a", new Document("amount", "1.0")).append("b", new Document("amount", "1.00"));
        final Map<String, Number> biExpected = Map.of("a", 1d, "b", scaled);
        for (final boolean json : List.of(false, true)) {
            final Object nums = json ? "{\"a\":1.0,\"b\":1.00}" : biValues;
            final Object items = json ? "{\"a\":{\"amount\":1.0},\"b\":{\"amount\":1.00}}" : biBeans;
            final Lookup result = MongoDBBase.toEntity(new Document("mutable", nums).append("immutable", nums).append("amounts", items), Lookup.class);
            assertEquals(biExpected, result.mutable());
            assertEquals(biExpected, result.immutable());
            assertEquals(Map.of("a", new Amount(1d), "b", new Amount(scaled)), result.amounts());
        }
        for (final String name : List.of("mutable", "immutable")) {
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document(name, "{\"a\":1.00,\"b\":1.00}"), Lookup.class));
        }

        final List<Number> first = List.of(1d);
        final List<Number> second = List.of(scaled);
        final UntypedKeys untypedExpected = new UntypedKeys(Optional.of(Map.of(first, 1, second, 2, "[1.0]", 3)),
                Optional.of(Set.of(first, second, 1d, scaled, "1.0")));
        final var storedUntyped = MongoDBBaseTestFixtures
                .roundTripDocument(new Document("values", untypedExpected.values()).append("members", untypedExpected.members()));
        assertEquals(untypedExpected, MongoDBBase.toEntity(storedUntyped, UntypedKeys.class));
    }

    @Test
    void typedDecimalsNestedArraysBeansAndSpecialNumbersKeepExactPrecision() {
        final BigDecimal first = new BigDecimal("9007199254740993.12345678901234567");
        final BigDecimal second = new BigDecimal("9007199254740993.12345678901234568");
        final String precise = "{\"" + first + "\":" + second + ",\"" + second + "\":\"" + first + "\"}";
        final Prices prices = MongoDBBase.toEntity(
                new Document("precise", precise).append("decimal", "{\"1\":" + first + "}").append("nested", "{\"2\":{\"3\":" + second + "}}"), Prices.class);
        assertEquals(Map.of(first, Optional.of(second), second, Optional.of(first)), prices.precise());
        assertEquals(Map.of(1L, new Decimal128(first)), prices.decimal());
        assertEquals(Map.of(2L, Map.of(3, second)), prices.nested());

        final Document batchSource = new Document("measurements", "{\"1\":[[" + first + "]]}").append("rows", "[{\"2\":3,\"3\":\"3\"}]")
                .append("prices", "{\"4\":[{\"5\":" + first + "}]}");
        final Batches batches = MongoDBBase.toEntity(batchSource, Batches.class);
        assertEquals(Map.of(1, List.of(List.of(Optional.of(first)))), batches.measurements());
        assertEquals(List.of(Map.of(2, 3, 3, "3")), batches.rows());
        assertEquals(Map.of(4, List.of(Map.of(5L, new Decimal128(first)))), batches.prices());
        batchSource.put("rows", "[{\"1\":null,\"01\":2}]");
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(batchSource, Batches.class));

        assertEquals(List.of(first), List.of(MongoDBBaseTestFixtures.generalCodecDecode(Number[].class, new BsonString("[" + first + "]"))));

        final String price = "{\"AMOUNT\":" + first + ",\"tax\":1.2300,\"discount\":0.1500}";
        final Document invoiceDoc = new Document("price", price).append("optional", price).append("envelope", "{\"item\":" + price + "}");
        final MutableInvoice invoice = MongoDBBase.toEntity(invoiceDoc, MutableInvoice.class);
        final Price value = invoice.getPrice();
        assertEquals(first, value.total());
        assertEquals(new BigDecimal("1.2300"), value.tax());
        assertEquals(new Decimal128(new BigDecimal("0.1500")), value.discount());
        assertEquals(Optional.of(value), invoice.getOptional());
        assertEquals(new Envelope<>(value), invoice.getEnvelope());
        assertEquals(value, MongoDBBase.toEntity(new Document("current.price", price), Ledger.class).getCurrent().getPrice());
        assertEquals(value, MongoDBBase.convertBsonValue(price, Price.class));
        assertEquals(price, invoiceDoc.get("price"));

        final BigDecimal exact = new BigDecimal("1.00000000000000000001");
        final String array = "[[" + exact + "]]";
        final Ranges ranges = MongoDBBase.toEntity(
                new Document("measurements", array).append("nested", array).append("mapped", "{\"1\":[" + exact + "]}").append("ranges", "[[0]]"),
                Ranges.class);
        assertEquals(List.of(List.of(exact)), ranges.measurements());
        assertEquals(List.of(List.of(exact)), ranges.nested());
        assertEquals(Map.of(1L, List.of(exact)), ranges.mapped());
        assertEquals(List.of(List.of(LocalDate.EPOCH)), ranges.ranges());

        final NumericValues specialNums = MongoDBBase
                .toEntity(new Document("fraction", "-3/4").append("missing", "NaN").append("extremes", "[Infinity,-Infinity]"), NumericValues.class);
        assertEquals(Fraction.of(-3, 4), specialNums.fraction());
        assertEquals(Optional.of(Double.NaN), specialNums.missing());
        assertEquals(List.of(Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY), specialNums.extremes());
        assertThrows(NumberFormatException.class, () -> MongoDBBase.toEntity(new Document("fraction", "7/0"), NumericValues.class));

        final String body = "{\"AMOUNT\":1,\"total\":2,\"AMOUNT\":3}";
        final Invoices orderInvoices = MongoDBBase.toEntity(new Document("byName", "{\"first\":" + body + "}").append("items", "[" + body + "]"),
                Invoices.class);
        assertEquals(3, orderInvoices.items().getFirst().total());
        assertEquals(3, orderInvoices.byName().get("first").total());

        final String dottedLast = """
                {"current.price":{"AMOUNT":0},
                 "current":{"price":{"AMOUNT":1},"optional":{"total":2}},
                 "current.price":{"AMOUNT":3,"total":4,"AMOUNT":1.00000000000000001}}
                """;
        final MutableInvoice dottedInvoice = MongoDBBase.convertBsonValue(dottedLast, Ledger.class).getCurrent();
        assertEquals(new BigDecimal("1.00000000000000001"), dottedInvoice.getPrice().total());
        assertEquals(2, dottedInvoice.getOptional().orElseThrow().total());

        final String wholeLast = """
                {"current":{"price":{"total":1}},
                 "current.price":{"AMOUNT":2},
                 "current":{"price":{"AMOUNT":3,"total":4,"AMOUNT":null}}}
                """;
        assertNull(MongoDBBase.convertBsonValue(wholeLast, Ledger.class).getCurrent().getPrice().total());
    }

    @Test
    @ResourceLock(Resources.TIME_ZONE)
    void nestedBeanTokensAndNumericEpochsKeepDistinctTimeZoneRules() {
        final TimeZone previous = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("America/Los_Angeles"));
            final BigDecimal exact = new BigDecimal("9007199254740993.12345678901234567");
            final String detail = "{\"tax\":1,\"word\":\"123\",\"list\":[true,7]}";
            final String price = "{\"AMOUNT\":" + exact + ",\"tax\":1.2300,\"discount\":0.1500,\"day\":86400000,\"local\":\"86400000\"," + "\"detail\":"
                    + detail + ",\"rates\":[" + exact + "],\"child\":{\"total\":" + exact + "}}";
            final Document doc = new Document("byName", "{\"a\":" + price + "}").append("items", "[" + price + "]")
                    .append("rows", "[" + detail + "]")
                    .append("generic", "{\"gift\":{\"item\":" + price + "}}");
            final Invoices data = MongoDBBase.toEntity(doc, Invoices.class);
            final Price value = data.byName().get("a");
            assertEquals(exact, value.total());
            assertEquals(new BigDecimal("1.2300"), value.tax());
            assertEquals(new Decimal128(new BigDecimal("0.1500")), value.discount());
            assertEquals(LocalDate.ofEpochDay(1), value.day());
            assertEquals(LocalDate.ofEpochDay(0), value.local());
            assertEquals(Map.of("tax", 1, "word", "123", "list", List.of(true, 7)), value.detail());
            assertEquals(List.of(exact), value.rates());
            assertEquals(exact, value.child().orElseThrow().total());
            assertEquals(List.of(value), data.items());
            assertEquals(List.of(value.detail()), data.rows());
            assertEquals(value, data.generic().get("gift").item());

            final Dates dates = MongoDBBase.toEntity(new Document("days", "{\"1\":86400000,\"2\":\"86400000\"}"), Dates.class);
            assertEquals(Map.of(1L, LocalDate.ofEpochDay(1), 2L, LocalDate.ofEpochDay(0)), dates.days());
        } finally {
            TimeZone.setDefault(previous);
        }
    }

    @Test
    void arrayTextWrappedContainersNullKeysCompositeKeysEscapesAndExponents() {
        final Document batchRow = new Document("amounts", "[1,2]").append("flags", "[true,false]")
                .append("nested", "[[1,2],[3]]")
                .append("buffers", "[\"AQI=\",\"Aw==\"]")
                .append("years", "[2021,\"2025\"]")
                .append("zones", "[\"Asia/Tokyo\"]")
                .append("any", "[true,\"true\",1,\"1\"]")
                .append("totals", "[1,2]");
        final Batch record = MongoDBBase.toEntity(batchRow, Batch.class);
        final MutableBatch bean = MongoDBBase.toEntity(batchRow, MutableBatch.class);
        assertEquals(record, new Batch(bean.amounts, bean.flags, bean.nested, bean.buffers, bean.years, bean.zones, bean.any, bean.totals));
        assertEquals(List.of(Optional.of(1L), Optional.of(2L)), record.amounts());
        assertEquals(List.of(Optional.of(true), Optional.of(false)), record.flags());
        assertEquals(List.of(List.of(1L, 2L), List.of(3L)), record.nested());
        assertEquals(List.of(ByteBuffer.wrap(new byte[] { 1, 2 }), ByteBuffer.wrap(new byte[] { 3 })), record.buffers());
        assertEquals(List.of(Year.of(2021), Year.of(2025)), record.years());
        assertEquals(List.of(TimeZone.getTimeZone("Asia/Tokyo")), record.zones());
        assertEquals(List.of(Optional.of(true), Optional.of("true"), Optional.of(1), Optional.of("1")), record.any());
        assertEquals(List.of(1L, 2L), record.totals());
        assertEquals(record.totals(), MongoDBBase.convertBsonValue("[1,2]", Longs.class));
        assertThrows(NumberFormatException.class, () -> MongoDBBase.toEntity(new Document("amounts", "[1,\"x\"]"), Batch.class));

        final String arrayLikeText = "[\"a\",\"b\"]";
        final TextLists textLists = MongoDBBase
                .toEntity(new Document("strings", arrayLikeText).append("objects", arrayLikeText).append("wrapped", arrayLikeText), TextLists.class);
        assertEquals(List.of(arrayLikeText), textLists.strings());
        assertEquals(List.of(arrayLikeText), textLists.objects());
        assertEquals(List.of(Optional.of("a"), Optional.of("b")), textLists.wrapped());

        final Bundles expectedBundles = new Bundles(Optional.of(List.of("a", "b")), Optional.of(Set.of("a", "b")), Optional.of(List.of("0", 1, true)),
                Optional.of(List.of()));
        final Document storedBundles = MongoDBBaseTestFixtures
                .roundTripDocument(new Document("words", expectedBundles.words()).append("labels", expectedBundles.labels())
                        .append("mixed", expectedBundles.mixed())
                        .append("empty", expectedBundles.empty()));
        assertTrue(storedBundles.get("words") instanceof String);
        assertEquals(expectedBundles, MongoDBBase.toEntity(storedBundles, Bundles.class));
        final MutableBundles mutableBundles = MongoDBBase.toEntity(storedBundles, MutableBundles.class);
        assertEquals(expectedBundles, new Bundles(mutableBundles.words, mutableBundles.labels, mutableBundles.mixed, mutableBundles.empty));

        final Map<Number, String> nullNumbers = new LinkedHashMap<>();
        nullNumbers.put(null, "empty");
        nullNumbers.put(1, "one");
        final Map<Amount, String> nullBeans = new LinkedHashMap<>();
        nullBeans.put(null, "empty");
        nullBeans.put(new Amount(1), "one");
        final Map<List<Number>, String> nullLists = new LinkedHashMap<>();
        nullLists.put(null, "empty");
        nullLists.put(Arrays.asList((Number) null), "one null");
        final var expectedNullKeys = new NullableKeys(Optional.of(nullNumbers), Optional.of(Map.of(Optional.empty(), "empty", Optional.of(1), "one")),
                Optional.of(nullBeans), Optional.of(nullLists), Optional.of(Map.of("null", "literal")));
        final var storedNullKeys = MongoDBBaseTestFixtures
                .roundTripDocument(new Document("numbers", expectedNullKeys.numbers()).append("optional", expectedNullKeys.optional())
                        .append("beans", expectedNullKeys.beans())
                        .append("lists", expectedNullKeys.lists())
                        .append("text", expectedNullKeys.text()));
        assertEquals(expectedNullKeys, MongoDBBase.toEntity(storedNullKeys, NullableKeys.class));

        final BsonDocument bsonDoc = new BsonDocument("x", new BsonInt32(1));
        final BsonArray bsonArr = new BsonArray(List.of(new BsonString("member")));
        final BsonJavaScriptWithScope script = new BsonJavaScriptWithScope("return x", bsonDoc);
        final BsonDocument[] docs = { bsonDoc, null };
        final BsonArray[] arrs = { bsonArr, null };
        final BsonJavaScriptWithScope[] scripts = { script, null };
        assertArrayEquals(docs, MongoDBBase.convertBsonValue(N.stringOf(docs), BsonDocument[].class));
        assertArrayEquals(arrs, MongoDBBase.convertBsonValue(N.stringOf(arrs), BsonArray[].class));
        assertArrayEquals(scripts, MongoDBBase.convertBsonValue(N.stringOf(scripts), BsonJavaScriptWithScope[].class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue("[{\"code\":\"x\"}]", BsonJavaScriptWithScope[].class));
        final BsonDocument embedded = new BsonDocument("x", new BsonDocument("value", new BsonInt32(1)));
        assertEquals(embedded, MongoDBBase.convertBsonValue(List.of(new Document("x", new Document("value", 1))), BsonDocument[].class)[0]);
        assertEquals(embedded, MongoDBBase.convertBsonValue("[{\"x\":{\"value\":1}}]", BsonDocument[].class)[0]);

        final var keyFields = new Document("flags", Optional.of(Collections.singletonMap(null, 1))).append("switches", Optional.of(Map.of(Optional.empty(), 2)))
                .append("letters", Optional.of(Collections.singletonMap(null, 3)));
        final var keyRow = MongoDBBase.toEntity(MongoDBBaseTestFixtures.roundTripDocument(keyFields), Keys.class);
        assertEquals(Collections.singletonMap(null, 1), keyRow.flags().orElseThrow());
        assertEquals(Map.of(Optional.empty(), 2), keyRow.switches().orElseThrow());
        assertEquals(Collections.singletonMap(null, 3), keyRow.letters().orElseThrow());

        final Map<Object, Number> compositeKeys = new LinkedHashMap<>();
        compositeKeys.put(List.of(1.0d), 1);
        compositeKeys.put(List.of(new BigDecimal("1.00")), 2);
        compositeKeys.put("[1.0]", 3);
        compositeKeys.put(Map.of("n", new BigDecimal("1.00")), 4);
        assertEquals(compositeKeys,
                MongoDBBase.toEntity(MongoDBBaseTestFixtures.roundTripDocument(new Document("objects", Optional.of(compositeKeys))), Keys.class)
                        .objects()
                        .orElseThrow());

        final var innerKeyMap = Map.of(List.of(new BigDecimal("1.00")), 1, "[1.00]", 2);
        final var outerKeyMap = Map.of(innerKeyMap, 7);
        assertEquals(outerKeyMap,
                MongoDBBase.toEntity(MongoDBBaseTestFixtures.roundTripDocument(new Document("values", Optional.of(outerKeyMap))), NestedKeys.class)
                        .values()
                        .orElseThrow());

        final var distinctKeys = Map.of(List.of(new BigDecimal("1.00")), 2, "[1.00]", 3, 1, 4, "1", 5, true, 6, "true", 7);
        final String keyJson = "{[1.00]:1,[1.00]:2,\"[1.00]\":3,1:4,\"1\":5,true:6,\"true\":7}";
        final var wrappedKeys = new LinkedHashMap<Optional<Object>, Integer>();
        distinctKeys.forEach((k, v) -> wrappedKeys.put(Optional.of(k), v));
        final var nestedKeyResult = MongoDBBase.toEntity(new Document("values", keyJson).append("names", keyJson), NestedKeys.class);
        assertEquals(distinctKeys, nestedKeyResult.values().orElseThrow());
        assertEquals(wrappedKeys, nestedKeyResult.names().orElseThrow());

        final var listKeyRow = new Document("lists", "{[1]:1,[1]:2}");
        assertEquals(Map.of(List.of(1), 2), MongoDBBase.toEntity(listKeyRow, NestedKeys.class).lists().orElseThrow());
        for (final String input : List.of("{[1]:null,\"[1]\":2}", "{[1]:1,[\"1\"]:2}")) {
            listKeyRow.put("lists", input);
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(listKeyRow, NestedKeys.class), input);
        }

        final var normRow = new Document("values", "{\"a\":1,\"\\u0061\":2,\"b\":3}");
        assertEquals(Map.of("a", 2, "b", 3), MongoDBBase.toEntity(normRow, NestedKeys.class).values().orElseThrow());
        for (final String colliding : List.of("{1:1,01:2}", "{[1]:1,[ 1 ]:2}", "{{a:1}:1,{a: 1}:null}")) {
            normRow.put("values", colliding);
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(normRow, NestedKeys.class), colliding);
        }

        final String escaped = "\"\\\t\r\n[]{} ' snow\u2603";
        final List<String> labels = List.of("", "null", escaped);
        final Bundles escapedRow = MongoDBBase.toEntity(new Document("words", N.stringOf(labels)).append("mixed", "[020,x\\u0031,1.5L,'a\\'b',\"\\u2603\",,]"),
                Bundles.class);
        assertEquals(labels, escapedRow.words().orElseThrow());
        assertEquals(List.of(20, "x1", 1.5d, "a'b", "\u2603", "", ""), escapedRow.mixed().orElseThrow());

        for (final String bad : List.of("[{]", "[1 2]", "[1:2]", "[1\"2\"]", "[\"unfinished]", "[\"\\u123g\"]", "[1] extra [2]", "[1}]", "[{}{}]", "[{a 1}]",
                "[{a:1,}]", "[".repeat(257) + "]".repeat(257))) {
            assertThrows(ParsingException.class, () -> MongoDBBase.toEntity(new Document("mixed", bad), Bundles.class), bad);
        }
        assertEquals(Optional.of(List.of(1)), MongoDBBase.toEntity(new Document("mixed", "[1]"), Bundles.class).mixed());

        final String amountText = "9007199254740993.12345678901234567";
        final long whole = 9007199254740993L;
        final String exactArray = "[" + amountText + "]";
        final String max = "9223372036854775807.0";
        assertEquals(whole, MongoDBBase.convertBsonValue(exactArray, Long[].class)[0]);
        assertEquals(BigInteger.valueOf(Long.MAX_VALUE), MongoDBBase.convertBsonValue("[" + max + "]", BigInteger[].class)[0]);
        assertEquals(new ExactValues(List.of(whole), List.of(Instant.ofEpochMilli(whole)), Map.of(1, BigInteger.valueOf(Long.MAX_VALUE)), Map.of(1, whole)),
                MongoDBBase.toEntity(new Document("amounts", exactArray).append("times", exactArray)
                        .append("counts", "{\"1\":" + max + "}")
                        .append("totals", "{\"1\":" + amountText + "}"), ExactValues.class));

        final String ids = "[null, -9223372036854775808, 0, 9223372036854775807]";
        final String readings = "[-0.0, null, 1.2e-6, 4.9e-324]";
        final String priceArr = "[1.00, null, 1.234567890123456789, 1e+17]";
        final String times = "[0, null, 86400000, -1]";
        final Binned expectedBinned = new Binned(Arrays.asList(null, Long.MIN_VALUE, 0L, Long.MAX_VALUE), Arrays.asList(-0.0d, null, 1.2e-6, Double.MIN_VALUE),
                Arrays.asList(new BigDecimal("1.00"), null, new BigDecimal("1.234567890123456789"), new BigDecimal("1e+17")),
                Arrays.asList(Instant.EPOCH, null, Instant.ofEpochMilli(86400000), Instant.ofEpochMilli(-1)));
        assertEquals(expectedBinned,
                MongoDBBase.toEntity(new Document("ids", ids).append("readings", readings).append("prices", priceArr).append("times", times), Binned.class));
        assertArrayEquals(expectedBinned.ids().toArray(), MongoDBBase.convertBsonValue(ids, Long[].class));
        assertArrayEquals(expectedBinned.readings().toArray(), MongoDBBase.convertBsonValue(readings, Double[].class));
        assertArrayEquals(expectedBinned.prices().toArray(), MongoDBBase.convertBsonValue(priceArr, BigDecimal[].class));
        assertArrayEquals(expectedBinned.times().toArray(), MongoDBBase.convertBsonValue(times, Instant[].class));

        final String expText = "[9.007199254740993123456789e15,-9.007199254740993123456789e15]";
        assertArrayEquals(new Long[] { whole, -whole }, MongoDBBase.convertBsonValue(expText, Long[].class));
        assertArrayEquals(new Instant[] { Instant.ofEpochMilli(whole), Instant.ofEpochMilli(-whole) }, MongoDBBase.convertBsonValue(expText, Instant[].class));
        assertEquals(List.of(whole, -whole), MongoDBBase.toEntity(new Document("ids", expText), Binned.class).ids());
        for (final String invalid : List.of("[9223372036854775808]", "[-9223372036854775809]", "[1.0e40]", "[-1e40]")) {
            assertThrows(RuntimeException.class, () -> MongoDBBase.convertBsonValue(invalid, Long[].class), invalid);
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(invalid, Instant[].class), invalid);
        }

        final String suffixText = "[1f,2D,3L,4.00d,1.234567890123456789f]";
        final var expectedSuffix = List.of(BigDecimal.ONE, BigDecimal.valueOf(2), BigDecimal.valueOf(3), new BigDecimal("4.00"),
                new BigDecimal("1.234567890123456789"));
        assertEquals(expectedSuffix, MongoDBBase.toEntity(new Document("prices", suffixText), Binned.class).prices());
        assertArrayEquals(expectedSuffix.toArray(), MongoDBBase.convertBsonValue(suffixText, BigDecimal[].class));
        assertArrayEquals(expectedSuffix.stream().map(Decimal128::new).toArray(), MongoDBBase.convertBsonValue(suffixText, Decimal128[].class));
        assertThrows(NumberFormatException.class, () -> MongoDBBase.convertBsonValue("[\"1.2F\"]", BigDecimal[].class));
    }

    // ---- Wrapped properties & formatted stored JSON ----

    @Test
    void wrappedPropertiesConvertInnermostValuesTimestampsAndFractionalNumbers() {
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

        final var timestamp = new BsonTimestamp(100, 23);
        assertEquals(Optional.of(new BSONTimestamp(100, 23)), MongoDBBase.toEntity(new Document("stamp", timestamp), Details.class).getStamp());
        for (final Object invalid : List.of(123, "invalid", false)) {
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("stamp", invalid), Details.class));
        }

        final var alreadyWrapped = Optional.of(Optional.of(OffsetTime.parse("14:39-07:00")));
        final var details = MongoDBBase.toEntity(new Document("time", alreadyWrapped).append("untyped", "[1]").append("number", null), Details.class);
        assertSame(alreadyWrapped, details.getTime());
        assertEquals(Optional.of("[1]"), details.getUntyped());
        assertEquals(Optional.empty(), details.getNumber());

        final var decimal = new BigDecimal("9007199254740993.125");
        for (final Number value : List.of(1.75, decimal, new Decimal128(decimal))) {
            final var row = new Document("jdk", value).append("abacus", value).append("nullable", value).append("holder", value);
            final NumericRecord record = MongoDBBase.toEntity(row, NumericRecord.class);
            final NumericBean bean = MongoDBBase.toEntity(row, NumericBean.class);
            assertEquals(Optional.of(value instanceof Double ? 1L : 9_007_199_254_740_993L), record.jdk());
            assertEquals(record.jdk(), bean.getJdk());
            assertEquals(record.abacus(), bean.getAbacus());
            assertEquals(record.nullable(), bean.getNullable());
            assertEquals(record.holder().value(), bean.getHolder().value());
        }
    }

    @Test
    void formattedStoredJsonHonorsFormatsDirectionsAliasesAndFinalOccurrences() {
        final String pctJson = """
                {"_id":"25%"}
                """;
        assertEquals(new Identified("25%", null), MongoDBBase.convertBsonValue(pctJson, Identified.class));
        assertEquals(0.25, MongoDBBase.convertBsonValue(pctJson, PercentFraction.class).fraction().doubleValue());
        assertEquals(new Identified("stored", null), MongoDBBase.convertBsonValue("""
                {"_id":"invalid","id":"stored"}
                """, Identified.class));

        final String fields = "\"date\":\"20250101\",\"fraction\":\"25%\"";
        final CalendarRows embedded = MongoDBBase.convertBsonValue("{\"today\":{" + fields + "},\"days\":[{" + fields + "}]}", CalendarRows.class);
        assertEquals(Date.from(Instant.parse("2025-01-01T00:00:00Z")), embedded.today().getDate());
        assertEquals(0.25, embedded.today().getFraction().doubleValue());
        assertEquals(embedded, MongoDBBase.convertBsonValue("""
                {"today.date":"20250101","today.fraction":"25%","days.date":"20250101","days.fraction":"25%"}
                """, CalendarRows.class));

        for (final String json : List.of("""
                {"today":{"fraction":"25%"},"label":"ok"}
                """, """
                {"today.fraction":"25%","label":"ok"}
                """)) {
            assertEquals(Optional.of(new Published(null, "ok")), MongoDBBase.toEntity(new Document("published", json), Calendar.class).published());
        }
        assertEquals(0.25,
                MongoDBBase.toEntity(new Document("published", new Document("today.fraction", 0.25)), Calendar.class)
                        .published()
                        .orElseThrow()
                        .today()
                        .getFraction());

        final String invalidChildJson = """
                {"today.fraction":"invalid","label":"ok"}
                """;
        assertEquals("ok", MongoDBBase.toEntity(new Document("missing", invalidChildJson), Calendar.class).missing().orElseThrow().getLabel());
        assertThrows(ParsingException.class, () -> MongoDBBase.toEntity(new Document("rows", invalidChildJson), Calendar.class));

        assertEquals(new BigDecimal("9007199254740993.12"),
                MongoDBBase.toEntity(new Document("amount", "{\"value\":\"invalid\",\"value\":\"9,007,199,254,740,993.12\"}"), Report.class)
                        .amount()
                        .orElseThrow()
                        .value());
        assertEquals(Date.from(Instant.parse("2025-01-01T00:00:00Z")),
                MongoDBBase.toEntity(new Document("rows", "{\"today.date\":\"invalid\",\"today.date\":\"20250101\"}"), Calendar.class)
                        .rows()
                        .orElseThrow()
                        .today()
                        .getDate());
        assertThrows(ParsingException.class, () -> MongoDBBase.toEntity(new Document("amount", "{\"value\":\"1.23\",\"value\":\"invalid\"}"), Report.class));

        final var samples = List.<Object> of(Double.NaN, "NaN", Double.POSITIVE_INFINITY, "Infinity", Double.NEGATIVE_INFINITY, "-Infinity");
        final var sensor = new SensorData(Optional.of(samples));
        assertEquals(sensor, roundTripWrapped(sensor, "readings"));
        assertEquals(sensor, MongoDBBase.toEntity(new Document("readings", samples), SensorData.class));

        final var decimal = new BigDecimal("9007199254740993.12");
        final var fmtAmount = Optional.of(new FormattedAmount(decimal));
        final var fmtPrice = Optional.of(new FormattedPrice(decimal));
        assertAll(() -> assertEquals(fmtAmount, roundTripWrapped(new Report(fmtAmount, null, null, null), "amount").amount()),
                () -> assertEquals(fmtPrice, roundTripWrapped(new Report(null, fmtPrice, null, null), "price").price()));

        final var day = Optional.of(new Day(Date.from(Instant.parse("2025-01-01T00:00:00Z"))));
        assertEquals(day, roundTripWrapped(new Report(null, null, day, null), "day").day());
        final var nativeDate = new Date(20250101L);
        assertEquals(Optional.of(new Day(nativeDate)), MongoDBBase.toEntity(new Document("day", new Document("date", nativeDate)), Report.class).day());

        final var label = Optional.of(new Label("outgoing", 42));
        final var expectedLabel = Optional.of(new Label(null, 42));
        assertEquals(expectedLabel, roundTripWrapped(new Report(null, null, null, label), "label").label());
        assertEquals(expectedLabel, MongoDBBase.toEntity(new Document("label", "{\"name\":\"outgoing\",\"alias\":42}"), Report.class).label());
        assertEquals(label, MongoDBBase.toEntity(new Document("label", new Document("name", "outgoing").append("count", 42)), Report.class).label());
    }

    @Test
    void stringElementArraysReadBackBsonArraysAndLegacyJsonText() {
        final TextArrayEntity child = new TextArrayEntity();
        child.setTags(new String[] { "nested" });

        final TextArrayEntity source = new TextArrayEntity();
        source.setTags(new String[] { "a", "b, c" });
        source.setObjs(new Object[] { "x", 1 });
        source.setNames(new CharSequence[] { "n" });
        source.setRows(Arrays.asList(new String[] { "r1" }, new String[] { "r2", "r3" }));
        source.setByKey(new LinkedHashMap<>(Collections.singletonMap("k", new String[] { "v" })));
        source.setChildren(Collections.singletonList(child));
        source.setChild(child);

        final Document stored = MongoDBBaseTestFixtures.roundTripDocument(MongoDBBase.toDocument(source));
        assertEquals(Arrays.asList("a", "b, c"), stored.get("tags"));

        final TextArrayEntity back = MongoDBBase.toEntity(stored, TextArrayEntity.class);
        assertAll(() -> assertArrayEquals(new String[] { "a", "b, c" }, back.getTags()), () -> assertArrayEquals(new Object[] { "x", 1 }, back.getObjs()),
                () -> assertArrayEquals(new CharSequence[] { "n" }, back.getNames()),
                () -> assertArrayEquals(new String[] { "r2", "r3" }, back.getRows().get(1)),
                () -> assertArrayEquals(new String[] { "v" }, back.getByKey().get("k")),
                () -> assertArrayEquals(new String[] { "nested" }, back.getChildren().get(0).getTags()),
                () -> assertArrayEquals(new String[] { "nested" }, back.getChild().getTags()),
                () -> assertArrayEquals(new String[] { "a", "b" },
                        MongoDBBase.toEntity(new Document("name", "r").append("tags", "[\"a\", \"b\"]"), TextArrayRecord.class).tags()),
                () -> assertArrayEquals(new String[] { "a" }, MongoDBBase.convertBsonValue(" [\"a\"] ", String[].class)), () -> {
                    final List<String[]> rows = MongoDBBase.toList(
                            MongoDBBaseTestFixtures.iterableOf(Arrays.asList(new Document("tags", "[\"p\", \"q\"]"), new Document("tags", "plain"))),
                            String[].class);
                    assertArrayEquals(new String[] { "p", "q" }, rows.get(0));
                    assertArrayEquals(new String[] { "plain" }, rows.get(1));
                }, () -> assertArrayEquals(new String[] { "abc" }, MongoDBBase.toEntity(new Document("tags", "abc"), TextArrayEntity.class).getTags()),
                () -> assertArrayEquals(new String[] { "[x]y]" }, MongoDBBase.toEntity(new Document("tags", "[x]y]"), TextArrayEntity.class).getTags()),
                () -> assertArrayEquals(new Long[] { 1L, 2L }, MongoDBBase.toEntity(new Document("longs", "[1, 2]"), TextArrayEntity.class).getLongs()),
                () -> assertEquals("[a]", MongoDBBase.toEntity(new Document("label", "[a]"), TextArrayEntity.class).getLabel()));
    }

    @Test
    void storedJsonCoversNumericSuffixesExponentsIterableBeanSkipAndComplexKeys() {
        // Decimal suffixes f/d/L and non-decimal token with suffix (L3563), exponent E/e on Long & Double (L3572, L3574),
        // Iterable<Long> in stored JSON (L3598), read-only property skipped (L3643), unquoted ObjectId id (L3659)
        final StoredJsonEdgeBean parsed = MongoDBBase.toEntity(
                new Document("child",
                        "{\"bd\": 1.5f, \"dbl\": 2.5e1, \"flt\": 1.25f, \"lng\": 1E2, \"iter\": [1, 2], \"rawIter\": [3], \"rawOpt\": 4, \"readOnly\": 99}"),
                StoredJsonEdgeRoot.class).getChild();
        assertEquals(new java.math.BigDecimal("1.5"), parsed.getBd());
        assertEquals(25.0d, parsed.getDbl());
        assertEquals(1.25f, parsed.getFlt());
        assertEquals(100L, parsed.getLng());
        assertEquals(List.of(1L, 2L), parsed.getIter());

        // Unquoted ObjectId id in stored JSON hits L3659
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("oidChild", "{\"id\": 123}"), StoredJsonEdgeRoot.class));

        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("child", "{\"bd\": abcf}"), StoredJsonEdgeRoot.class));

        // Object literal edge shapes: length < 2 and unclosed '{' (L3411)
        assertThrows(com.landawn.abacus.exception.ParsingException.class, () -> MongoDBBase.toEntity(new Document("child", "{"), StoredJsonEdgeRoot.class));
        assertThrows(com.landawn.abacus.exception.ParsingException.class, () -> MongoDBBase.toEntity(new Document("child", "{a"), StoredJsonEdgeRoot.class));

        // readsJsonStructure with Optional<Iterable<Long>>, Optional<BsonDocument>, Map<Object, Object> (L3417, L3426, L3432, L3439)
        final WrappedJsonTargets wrapped = MongoDBBase.toEntity(new Document("optIter", "[1, 2]").append("optMap", "{\"k\": 1}").append("rawMap", "{\"a\": 1}"),
                WrappedJsonTargets.class);
        assertEquals(java.util.Optional.of(List.of(1L, 2L)), wrapped.getOptIter());
        assertEquals(java.util.Optional.of(Map.of("k", 1)), wrapped.getOptMap());
        assertEquals(Map.of("a", 1), wrapped.getRawMap());

        // Stored JSON map keys of List, int[], Map, Bean (L3945)
        final ComplexKeyMapHolder keyHolder = MongoDBBase.toEntity(new Document("byList", "{\"[1, 2]\": \"a\"}").append("byArr", "{\"[3, 4]\": \"b\"}")
                .append("byMap", "{\"{\\\"k\\\": 1}\": \"c\"}")
                .append("byBean", "{\"{\\\"code\\\": \\\"x\\\"}\": \"d\"}"), ComplexKeyMapHolder.class);
        assertEquals("a", keyHolder.getByList().get(List.of(1L, 2L)));
        assertEquals(1, keyHolder.getByArr().size());
        assertEquals("c", keyHolder.getByMap().get(Map.of("k", 1)));
        assertEquals("d", keyHolder.getByBean().get(new Codes("x", null)));
    }

    // ---- Helpers & Fixtures ----

    @SuppressWarnings("unchecked")
    private static <T> T roundTripWrapped(final T value, final String field) {
        final var codec = new MongoDBBase.GeneralCodec<>((Class<T>) value.getClass());
        final var bson = new BsonDocument();
        codec.encode(new BsonDocumentWriter(bson), value, EncoderContext.builder().build());
        assertTrue(bson.isString(field));
        return codec.decode(new BsonDocumentReader(bson), DecoderContext.builder().build());
    }

    public record Codes(String code, List<String> tags) {
    }

    public record StoredCodes(Codes nested, Map<String, String> values, Optional<List<String>> wrapped) {
    }

    public record Interfaces(List<java.io.Serializable> saved, List<Comparable<?>> ordered) {
    }

    @Data
    public static class MutableInterfaces {
        private java.io.Serializable saved;
        private Comparable<?> ordered;
        private Optional<java.io.Serializable> optional;
        private Optional<Comparable<?>> comparison;
    }

    public record ScalarInterfaces(java.io.Serializable saved, Comparable<?> ordered) {
    }

    @Data
    public static class InterfaceOwner {
        private MutableInterfaces child;
    }

    public record Values(Map<Integer, Object> data) {
    }

    public record Wrapped(Optional<Map<Integer, Object>> data) {
    }

    @Data
    public static class MutableValues {
        private Map<Integer, Object> data;
    }

    public static class NumberedValues extends LinkedHashMap<Integer, Object> {
    }

    public record PriceIndex(Map<BigDecimal, Long> byScale, SortedMap<BigDecimal, Long> sorted) {
    }

    public record KeyValues(Map<Optional<Number>, Long> keys, Set<Number> data, Set<Optional<Number>> wrapped, Set<List<Number>> nested, Set<Amount> beans,
            List<Number> normal) {
    }

    public record Amount(Number amount) {
    }

    public static class NumberFields extends LinkedHashMap<Number, Long> {
    }

    public static class AmountSet extends LinkedHashSet<Number> {
    }

    public record Lookup(BiMap<String, Number> mutable, ImmutableBiMap<String, Number> immutable, BiMap<String, Amount> amounts) {
    }

    public record UntypedKeys(Optional<Map<Object, Object>> values, Optional<Set<Object>> members) {
    }

    public record Prices(Map<Number, Optional<Number>> precise, Map<Long, Decimal128> decimal, Map<Long, Map<Integer, BigDecimal>> nested) {
    }

    public record Batches(Map<Integer, List<List<Optional<Number>>>> measurements, List<Map<Integer, Object>> rows,
            Map<Integer, List<Map<Long, Decimal128>>> prices) {
    }

    public record Price(@Column(name = "AMOUNT") Number total, BigDecimal tax, Decimal128 discount, LocalDate day, LocalDate local, Map<String, Object> detail,
            List<Number> rates, Optional<Price> child) {
    }

    @Data
    public static class MutableInvoice {
        private Price price;
        private Optional<Price> optional;
        private Envelope<Price> envelope;
    }

    @Data
    public static class Ledger {
        private MutableInvoice current;
    }

    public record Envelope<T>(T item) {
    }

    public record Invoices(Map<String, Price> byName, List<Price> items, List<Map<String, Object>> rows, Map<String, Envelope<Price>> generic) {
    }

    public static class Measurements extends ArrayList<Iterable<Number>> {
    }

    public static class DateRanges extends ArrayList<Iterable<LocalDate>> {
    }

    public record Ranges(Measurements measurements, List<Iterable<Number>> nested, Map<Long, Iterable<Number>> mapped, DateRanges ranges) {
    }

    public record NumericValues(Number fraction, Optional<Number> missing, List<Number> extremes) {
    }

    public static class Longs extends ArrayList<Long> {
    }

    public static class MutableBatch {
        public List<Optional<Long>> amounts;
        public List<Optional<Boolean>> flags;
        public List<List<Long>> nested;
        public List<ByteBuffer> buffers;
        public List<Year> years;
        public List<TimeZone> zones;
        public List<Optional<Object>> any;
        public Longs totals;
    }

    public record Batch(List<Optional<Long>> amounts, List<Optional<Boolean>> flags, List<List<Long>> nested, List<ByteBuffer> buffers, List<Year> years,
            List<TimeZone> zones, List<Optional<Object>> any, Longs totals) {
    }

    public record TextLists(List<String> strings, List<Object> objects, List<Optional<String>> wrapped) {
    }

    public record Bundles(Optional<List<String>> words, Optional<Set<String>> labels, Optional<List<Object>> mixed, Optional<List<String>> empty) {
    }

    @Data
    public static class MutableBundles {
        private Optional<List<String>> words;
        private Optional<Set<String>> labels;
        private Optional<List<Object>> mixed;
        private Optional<List<String>> empty;
    }

    public record NullableKeys(Optional<Map<Number, String>> numbers, Optional<Map<Optional<Number>, String>> optional, Optional<Map<Amount, String>> beans,
            Optional<Map<List<Number>, String>> lists, Optional<Map<String, Object>> text) {
    }

    public record Keys(Optional<Map<Boolean, Integer>> flags, Optional<Map<Optional<Boolean>, Integer>> switches, Optional<Map<Character, Integer>> letters,
            Optional<Map<Object, Number>> objects) {
    }

    public record NestedKeys(Optional<Map<Object, Object>> values, Optional<Map<Optional<Object>, Number>> names, Optional<Map<List<Integer>, Number>> lists) {
    }

    public record ExactValues(List<Long> amounts, List<Instant> times, Map<Integer, BigInteger> counts, Map<Integer, Long> totals) {
    }

    public record Binned(List<Long> ids, List<Double> readings, List<BigDecimal> prices, List<Instant> times) {
    }

    public record Dates(Map<Long, LocalDate> days) {
    }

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

    @Data
    public static class NumericBean {
        private Optional<Long> jdk;
        private u.Optional<Long> abacus;
        private u.Nullable<Long> nullable;
        private Holder<Long> holder;
    }

    public record NumericRecord(Optional<Long> jdk, u.Optional<Long> abacus, u.Nullable<Long> nullable, Holder<Long> holder) {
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

    public record PercentFraction(@Column(name = "_id") @JsonXmlField(numberFormat = "0%") Number fraction) {
    }

    public record FormattedAmount(@JsonXmlField(numberFormat = "#,##0.00") Number value) {
    }

    public record FormattedPrice(@JsonXmlField(numberFormat = "#,##0.00") BigDecimal value) {
    }

    public record Day(@JsonXmlField(dateFormat = "yyyyMMdd", timeZone = "UTC") Date date) {
    }

    public record Label(@JsonXmlField(direction = JsonXmlField.Direction.SERIALIZE_ONLY) String name, @JsonXmlField(name = "x", aliases = {
            "alias", "other" }) Number count){
    }

    public record Report(Optional<FormattedAmount> amount, Optional<FormattedPrice> price, Optional<Day> day, Optional<Label> label) {
    }

    public record SensorData(Optional<List<Object>> readings) {
    }

    public static class TextArrayEntity {
        private String label;
        private String[] tags;
        private Object[] objs;
        private CharSequence[] names;
        private Long[] longs;
        private List<String[]> rows;
        private Map<String, String[]> byKey;
        private List<TextArrayEntity> children;
        private TextArrayEntity child;

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }

        public String[] getTags() {
            return tags;
        }

        public void setTags(final String[] tags) {
            this.tags = tags;
        }

        public Object[] getObjs() {
            return objs;
        }

        public void setObjs(final Object[] objs) {
            this.objs = objs;
        }

        public CharSequence[] getNames() {
            return names;
        }

        public void setNames(final CharSequence[] names) {
            this.names = names;
        }

        public Long[] getLongs() {
            return longs;
        }

        public void setLongs(final Long[] longs) {
            this.longs = longs;
        }

        public List<String[]> getRows() {
            return rows;
        }

        public void setRows(final List<String[]> rows) {
            this.rows = rows;
        }

        public Map<String, String[]> getByKey() {
            return byKey;
        }

        public void setByKey(final Map<String, String[]> byKey) {
            this.byKey = byKey;
        }

        public List<TextArrayEntity> getChildren() {
            return children;
        }

        public void setChildren(final List<TextArrayEntity> children) {
            this.children = children;
        }

        public TextArrayEntity getChild() {
            return child;
        }

        public void setChild(final TextArrayEntity child) {
            this.child = child;
        }
    }

    public record TextArrayRecord(String name, String[] tags) {
    }

    public static class StoredJsonEdgeBean {
        private java.math.BigDecimal bd;
        private Double dbl;
        private Float flt;
        private Long lng;
        private Iterable<Long> iter;
        @SuppressWarnings("rawtypes")
        private Iterable rawIter;
        @SuppressWarnings("rawtypes")
        private java.util.Optional rawOpt;

        public java.math.BigDecimal getBd() {
            return bd;
        }

        public void setBd(final java.math.BigDecimal bd) {
            this.bd = bd;
        }

        public Double getDbl() {
            return dbl;
        }

        public void setDbl(final Double dbl) {
            this.dbl = dbl;
        }

        public Float getFlt() {
            return flt;
        }

        public void setFlt(final Float flt) {
            this.flt = flt;
        }

        public Long getLng() {
            return lng;
        }

        public void setLng(final Long lng) {
            this.lng = lng;
        }

        public Iterable<Long> getIter() {
            return iter;
        }

        public void setIter(final Iterable<Long> iter) {
            this.iter = iter;
        }

        @SuppressWarnings("rawtypes")
        public Iterable getRawIter() {
            return rawIter;
        }

        @SuppressWarnings("rawtypes")
        public void setRawIter(final Iterable rawIter) {
            this.rawIter = rawIter;
        }

        @SuppressWarnings("rawtypes")
        public java.util.Optional getRawOpt() {
            return rawOpt;
        }

        @SuppressWarnings("rawtypes")
        public void setRawOpt(final java.util.Optional rawOpt) {
            this.rawOpt = rawOpt;
        }

        public int getReadOnly() {
            return 1;
        }
    }

    public static class OidStoredBean {
        private org.bson.types.ObjectId id;

        public org.bson.types.ObjectId getId() {
            return id;
        }

        public void setId(final org.bson.types.ObjectId id) {
            this.id = id;
        }
    }

    public static class StoredJsonEdgeRoot {
        private StoredJsonEdgeBean child;
        private OidStoredBean oidChild;

        public StoredJsonEdgeBean getChild() {
            return child;
        }

        public void setChild(final StoredJsonEdgeBean child) {
            this.child = child;
        }

        public OidStoredBean getOidChild() {
            return oidChild;
        }

        public void setOidChild(final OidStoredBean oidChild) {
            this.oidChild = oidChild;
        }
    }

    public static class WrappedJsonTargets {
        private java.util.Optional<Iterable<Long>> optIter;
        private java.util.Optional<Map<String, Object>> optMap;
        private java.util.Optional<org.bson.BsonDocument> optBsonDoc;
        private Map<Object, Object> rawMap;

        public java.util.Optional<Iterable<Long>> getOptIter() {
            return optIter;
        }

        public void setOptIter(final java.util.Optional<Iterable<Long>> optIter) {
            this.optIter = optIter;
        }

        public java.util.Optional<Map<String, Object>> getOptMap() {
            return optMap;
        }

        public void setOptMap(final java.util.Optional<Map<String, Object>> optMap) {
            this.optMap = optMap;
        }

        public java.util.Optional<org.bson.BsonDocument> getOptBsonDoc() {
            return optBsonDoc;
        }

        public void setOptBsonDoc(final java.util.Optional<org.bson.BsonDocument> optBsonDoc) {
            this.optBsonDoc = optBsonDoc;
        }

        public Map<Object, Object> getRawMap() {
            return rawMap;
        }

        public void setRawMap(final Map<Object, Object> rawMap) {
            this.rawMap = rawMap;
        }
    }

    public static class ComplexKeyMapHolder {
        private Map<List<Long>, String> byList;
        private Map<int[], String> byArr;
        private Map<Map<String, Integer>, String> byMap;
        private Map<Codes, String> byBean;

        public Map<List<Long>, String> getByList() {
            return byList;
        }

        public void setByList(final Map<List<Long>, String> byList) {
            this.byList = byList;
        }

        public Map<int[], String> getByArr() {
            return byArr;
        }

        public void setByArr(final Map<int[], String> byArr) {
            this.byArr = byArr;
        }

        public Map<Map<String, Integer>, String> getByMap() {
            return byMap;
        }

        public void setByMap(final Map<Map<String, Integer>, String> byMap) {
            this.byMap = byMap;
        }

        public Map<Codes, String> getByBean() {
            return byBean;
        }

        public void setByBean(final Map<Codes, String> byBean) {
            this.byBean = byBean;
        }
    }
}
