package com.landawn.abacus.da.mongodb;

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
import java.time.Year;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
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
import org.bson.Document;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.EncoderContext;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.util.BiMap;
import com.landawn.abacus.util.Fraction;
import com.landawn.abacus.util.ImmutableBiMap;
import com.landawn.abacus.util.N;

import lombok.Data;

class MongoJsonMapTest {
    public record Codes(String code, List<String> tags) {
    }

    public record StoredCodes(Codes nested, Map<String, String> values, Optional<List<String>> wrapped) {
    }

    @Test
    void stringSlotsInStoredJsonKeepNumericSpelling() {
        final String numbers = "[1.00,1e3,007,0.10000000000000000001,\"1e3\"]";
        final var row = new Document("nested", "{\"code\":1.00,\"tags\":" + numbers + "}").append("values", "{\"a\":1.00,\"b\":1e3}")
                .append("wrapped", numbers);
        final List<String> tags = List.of("1.00", "1e3", "007", "0.10000000000000000001", "1e3");
        assertEquals(new StoredCodes(new Codes("1.00", tags), Map.of("a", "1.00", "b", "1e3"), Optional.of(tags)),
                MongoDBBase.toEntity(row, StoredCodes.class));
    }

    public record Interfaces(List<java.io.Serializable> saved, List<Comparable<?>> ordered) {
    }

    @Test
    void broadInterfacesDoNotRequestBsonAsString() {
        final var child = new Document("x", 1);
        final var list = new ArrayList<>(List.of(1));
        final var row = MongoDBBase.toEntity(new Document("saved", List.of(child, list)).append("ordered", List.of(42)), Interfaces.class);
        assertSame(child, row.saved().getFirst());
        assertSame(list, row.saved().getLast());
        assertEquals(42, row.ordered().getFirst());
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("ordered", List.of(child)), Interfaces.class));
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

    @Test
    void mutablePropertiesAndRecordComponentsRetainCompatibleBsonValuesOnly() {
        final var timestamp = new BsonTimestamp(1, 2);
        final var document = new Document("x", 1);
        final var fields = new Document("saved", document).append("ordered", timestamp).append("optional", document).append("comparison", timestamp);
        final var mutable = MongoDBBase.toEntity(fields, MutableInterfaces.class);
        assertSame(document, mutable.getSaved());
        assertSame(timestamp, mutable.getOrdered());
        assertSame(document, mutable.getOptional().orElseThrow());
        assertSame(timestamp, mutable.getComparison().orElseThrow());
        assertEquals(new ScalarInterfaces(document, timestamp), MongoDBBase.toEntity(fields, ScalarInterfaces.class));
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
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("ordered", document), MutableInterfaces.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("saved", new Object()), MutableInterfaces.class));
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
        private static final long serialVersionUID = 1L;
    }

    @Test
    void jsonObjectTextPreservesTheValueTokensAndConvertsOnlyTheKeys() {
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
    }

    @Test
    void differentNamesThatBecomeTheSameKeyAreRejectedEvenWhenOneValueIsNull() {
        for (final String json : List.of("{\"1\":null,\"01\":7}", "{\"1\":7,\"01\":null}")) {
            final Document doc = new Document("data", json);
            for (final Class<?> target : List.of(Values.class, MutableValues.class, Wrapped.class)) {
                final var failure = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(doc, target));
                assertTrue(failure.getMessage().contains("\"1\" and \"01\""), failure::getMessage);
            }
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(json, NumberedValues.class));
        }
    }

    public record PriceIndex(Map<BigDecimal, Long> byScale, SortedMap<BigDecimal, Long> sorted) {
    }

    @Test
    void decimalKeysMustRemainDistinctUnderTheDestinationComparator() {
        final var expected = Map.of(BigDecimal.ONE, 3L, new BigDecimal("1.0"), 5L);
        for (final Object source : List.of("{1:3,1.0:5}", new Document("1", 3).append("1.0", 5), expected)) {
            assertEquals(expected, MongoDBBase.toEntity(new Document("byScale", source), PriceIndex.class).byScale());
            // BigDecimal's natural order ignores scale, including when no individual entry needs conversion.
            final Document row = new Document("sorted", source);
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(row, PriceIndex.class));
            assertSame(source, row.get("sorted"));
        }
    }

    public record KeyValues(Map<Optional<Number>, Long> keys, Set<Number> data, Set<Optional<Number>> wrapped, Set<List<Number>> nested, Set<Amount> beans,
            List<Number> normal) {
    }

    @Test
    void unquotedNullNamesAreIgnoredOnBeansWhileBooleansStayNonNumeric() {
        final String text = "[{null:1,amount:2}]";
        assertArrayEquals(new Amount[] { new Amount(2) }, MongoDBBase.convertBsonValue(text, Amount[].class));
        for (final Class<?> type : List.of(Number[].class, BigDecimal[].class, Decimal128[].class)) {
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue("[true,false]", type));
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(List.of(true, false), type));
        }
    }

    public record Amount(Number amount) {
    }

    public static class NumberFields extends LinkedHashMap<Number, Long> {
        private static final long serialVersionUID = 1L;
    }

    public static class AmountSet extends LinkedHashSet<Number> {
        private static final long serialVersionUID = 1L;
    }

    @Test
    void mapKeysKeepDistinctScalesInNativeDocumentsAndJsonObjects() {
        final BigDecimal scaled = new BigDecimal("1.00");
        final Document fields = new Document("1.0", 1).append("1.00", 2);
        final Map<Number, Long> expected = Map.of(1d, 1L, scaled, 2L);
        for (final Object source : List.of(fields, fields.toJson())) {
            final KeyValues result = MongoDBBase.toEntity(new Document("keys", source), KeyValues.class);
            assertEquals(Map.of(Optional.of(1d), 1L, Optional.of(scaled), 2L), result.keys());
            assertEquals(expected, MongoDBBase.convertBsonValue(source, NumberFields.class));
        }
        assertEquals(expected, MongoDBBase.readRow(fields, NumberFields.class));
    }

    @Test
    void aSetPreservesScaleThroughoutEachMemberWithoutChangingListValues() {
        final BigDecimal scaled = new BigDecimal("1.00");
        final String numbers = "[1.0,1.00,1.0]";
        final Document row = new Document("data", numbers).append("wrapped", List.of("1.0", "1.00"))
                .append("normal", numbers)
                .append("nested", "[[1.0],[1.00]]")
                .append("beans", "[{\"amount\":1.0},{\"amount\":1.00}]");
        final KeyValues result = MongoDBBase.toEntity(row, KeyValues.class);
        assertEquals(Set.of(1d, scaled), result.data());
        assertEquals(Set.of(Optional.of(1d), Optional.of(scaled)), result.wrapped());
        assertEquals(Set.of(List.of(1d), List.of(scaled)), result.nested());
        assertEquals(Set.of(new Amount(1d), new Amount(scaled)), result.beans());
        assertEquals(List.of(1d, 1d, 1d), result.normal());
        assertEquals(Set.of(1d, scaled), MongoDBBase.readRow(new Document("a", "1.0").append("b", "1.00"), AmountSet.class));
    }

    public record Lookup(BiMap<String, Number> mutable, ImmutableBiMap<String, Number> immutable, BiMap<String, Amount> amounts) {
    }

    @Test
    void bothSidesOfABidirectionalMapRetainNumericKeyIdentity() {
        final BigDecimal scaled = new BigDecimal("1.00");
        final Document values = new Document("a", "1.0").append("b", "1.00");
        final Document beans = new Document("a", new Document("amount", "1.0")).append("b", new Document("amount", "1.00"));
        final Map<String, Number> expected = Map.of("a", 1d, "b", scaled);
        for (final boolean json : List.of(false, true)) {
            final Object numbers = json ? "{\"a\":1.0,\"b\":1.00}" : values;
            final Object items = json ? "{\"a\":{\"amount\":1.0},\"b\":{\"amount\":1.00}}" : beans;
            final Lookup result = MongoDBBase.toEntity(new Document("mutable", numbers).append("immutable", numbers).append("amounts", items), Lookup.class);
            assertEquals(expected, result.mutable());
            assertEquals(expected, result.immutable());
            assertEquals(Map.of("a", new Amount(1d), "b", new Amount(scaled)), result.amounts());
        }
        for (final String name : List.of("mutable", "immutable")) {
            final Document row = new Document(name, "{\"a\":1.00,\"b\":1.00}");
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(row, Lookup.class));
        }
    }

    public record UntypedKeys(Optional<Map<Object, Object>> values, Optional<Set<Object>> members) {
    }

    @Test
    void wrappedUntypedContainersKeepStructuredKeysAndScaledSetMembers() {
        final List<Number> first = List.of(1d);
        final List<Number> second = List.of(new BigDecimal("1.00"));
        final Map<Object, Object> values = Map.of(first, 1, second, 2, "[1.0]", 3);
        final Set<Object> members = Set.of(first, second, 1d, new BigDecimal("1.00"), "1.0");
        final UntypedKeys expected = new UntypedKeys(Optional.of(values), Optional.of(members));
        final var row = stored(new Document("values", expected.values()).append("members", expected.members()));
        assertEquals(expected, MongoDBBase.toEntity(row, UntypedKeys.class));
    }

    public record Prices(Map<Number, Optional<Number>> precise, Map<Long, Decimal128> decimal, Map<Long, Map<Integer, BigDecimal>> nested) {
    }

    @Test
    void typedDecimalsAreReadBeforeAnyRoundingToDouble() {
        final BigDecimal first = new BigDecimal("9007199254740993.12345678901234567");
        final BigDecimal second = new BigDecimal("9007199254740993.12345678901234568");
        final String precise = "{\"" + first + "\":" + second + ",\"" + second + "\":\"" + first + "\"}";
        final Document doc = new Document("precise", precise).append("decimal", "{\"1\":" + first + "}").append("nested", "{\"2\":{\"3\":" + second + "}}");
        final Prices prices = MongoDBBase.toEntity(doc, Prices.class);

        assertEquals(Map.of(first, Optional.of(second), second, Optional.of(first)), prices.precise());
        assertEquals(Map.of(1L, new Decimal128(first)), prices.decimal());
        assertEquals(Map.of(2L, Map.of(3, second)), prices.nested());
    }

    public record Batches(Map<Integer, List<List<Optional<Number>>>> measurements, List<Map<Integer, Object>> rows,
            Map<Integer, List<Map<Long, Decimal128>>> prices) {
    }

    @Test
    void nestedArraysPreserveMapKeysAndExactValues() {
        final BigDecimal exact = new BigDecimal("9007199254740993.12345678901234567");
        final Document source = new Document("measurements", "{\"1\":[[" + exact + "]]}").append("rows", "[{\"2\":3,\"3\":\"3\"}]")
                .append("prices", "{\"4\":[{\"5\":" + exact + "}]}");
        final Batches values = MongoDBBase.toEntity(source, Batches.class);
        assertEquals(Map.of(1, List.of(List.of(Optional.of(exact)))), values.measurements());
        assertEquals(List.of(Map.of(2, 3, 3, "3")), values.rows());
        assertEquals(Map.of(4, List.of(Map.of(5L, new Decimal128(exact)))), values.prices());

        source.put("rows", "[{\"1\":null,\"01\":2}]");
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(source, Batches.class));
    }

    @Test
    void arrayCodecKeepsNumericTextAsPreciselyAsMapValues() {
        final BigDecimal exact = new BigDecimal("9007199254740993.12345678901234567");
        final BsonString text = new BsonString("[" + exact + "]");
        try (var reader = new BsonDocumentReader(new BsonDocument("values", text))) {
            reader.readStartDocument();
            reader.readName();
            final var codec = new MongoDBBase.GeneralCodec<>(Number[].class);
            assertEquals(List.of(exact), List.of(codec.decode(reader, DecoderContext.builder().build())));
        }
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

    @Test
    void jsonBeansKeepExactTokensWhenAssignedToSettersOrDottedPaths() {
        final BigDecimal amount = new BigDecimal("9007199254740993.12345678901234567");
        final String price = "{\"AMOUNT\":" + amount + ",\"tax\":1.2300,\"discount\":0.1500}";
        final Document doc = new Document("price", price).append("optional", price).append("envelope", "{\"item\":" + price + "}");
        final MutableInvoice invoice = MongoDBBase.toEntity(doc, MutableInvoice.class);
        final Price value = invoice.getPrice();
        assertEquals(amount, value.total());
        assertEquals(new BigDecimal("1.2300"), value.tax());
        assertEquals(new Decimal128(new BigDecimal("0.1500")), value.discount());
        assertEquals(Optional.of(value), invoice.getOptional());
        assertEquals(new Envelope<>(value), invoice.getEnvelope());
        assertEquals(value, MongoDBBase.toEntity(new Document("current.price", price), Ledger.class).getCurrent().getPrice());
        assertEquals(value, MongoDBBase.convertBsonValue(price, Price.class));
        assertEquals(price, doc.get("price"));
    }

    public record Envelope<T>(T item) {
    }

    public record Invoices(Map<String, Price> byName, List<Price> items, List<Map<String, Object>> rows, Map<String, Envelope<Price>> generic) {
    }

    @Test
    @ResourceLock(Resources.TIME_ZONE)
    void nestedBeanTokensKeepPrecisionWithoutChangingUnrelatedJsonTypesOrZones() {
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
        } finally {
            TimeZone.setDefault(previous);
        }
    }

    public static class Measurements extends ArrayList<Iterable<Number>> {
        private static final long serialVersionUID = 1L;
    }

    public static class DateRanges extends ArrayList<Iterable<LocalDate>> {
        private static final long serialVersionUID = 1L;
    }

    public record Ranges(Measurements measurements, List<Iterable<Number>> nested, Map<Long, Iterable<Number>> mapped, DateRanges ranges) {
    }

    @Test
    void anInheritedIterableArgumentRetainsItsNumberAndDateElementRules() {
        final BigDecimal exact = new BigDecimal("1.00000000000000000001");
        final String array = "[[" + exact + "]]";
        final Document doc = new Document("measurements", array).append("nested", array).append("mapped", "{\"1\":[" + exact + "]}").append("ranges", "[[0]]");
        final Ranges ranges = MongoDBBase.toEntity(doc, Ranges.class);
        assertEquals(List.of(List.of(exact)), ranges.measurements());
        assertEquals(List.of(List.of(exact)), ranges.nested());
        assertEquals(Map.of(1L, List.of(exact)), ranges.mapped());
        assertEquals(List.of(List.of(LocalDate.EPOCH)), ranges.ranges());
    }

    public record NumericValues(Number fraction, Optional<Number> missing, List<Number> extremes) {
    }

    @Test
    void abstractNumbersAcceptTheSpecialTextWrittenByValueCodecs() {
        final Document doc = new Document("fraction", "-3/4").append("missing", "NaN").append("extremes", "[Infinity,-Infinity]");
        final NumericValues result = MongoDBBase.toEntity(doc, NumericValues.class);
        assertEquals(Fraction.of(-3, 4), result.fraction());
        assertEquals(Optional.of(Double.NaN), result.missing());
        assertEquals(List.of(Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY), result.extremes());
        assertThrows(NumberFormatException.class, () -> MongoDBBase.toEntity(new Document("fraction", "7/0"), NumericValues.class));
    }

    @Test
    void legacyBeanTextAppliesTheLastSpellingOfEachPropertyInSourceOrder() {
        final String body = "{\"AMOUNT\":1,\"total\":2,\"AMOUNT\":3}";
        final Document row = new Document("byName", "{\"first\":" + body + "}").append("items", "[" + body + "]");
        final Invoices values = MongoDBBase.toEntity(row, Invoices.class);
        assertEquals(3, values.items().getFirst().total());
        assertEquals(3, values.byName().get("first").total());
    }

    @Test
    void repeatedEmbeddedAndDottedNamesKeepTheirLastPositionRelativeToEachOther() {
        // An ordinary map update keeps the first position, so the whole document would
        // overwrite a later dotted assignment or an alias would win over the final name.
        final String dottedLast = """
                {"current.price":{"AMOUNT":0},
                 "current":{"price":{"AMOUNT":1},"optional":{"total":2}},
                 "current.price":{"AMOUNT":3,"total":4,"AMOUNT":1.00000000000000001}}
                """;
        final MutableInvoice invoice = MongoDBBase.convertBsonValue(dottedLast, Ledger.class).getCurrent();
        assertEquals(new BigDecimal("1.00000000000000001"), invoice.getPrice().total());
        assertEquals(2, invoice.getOptional().orElseThrow().total());

        final String wholeLast = """
                {"current":{"price":{"total":1}},
                 "current.price":{"AMOUNT":2},
                 "current":{"price":{"AMOUNT":3,"total":4,"AMOUNT":null}}}
                """;
        final MutableInvoice replacement = MongoDBBase.convertBsonValue(wholeLast, Ledger.class).getCurrent();
        assertNull(replacement.getPrice().total());
    }

    @Test
    void numericNamesKeepTheirSpellingInLenientMapText() {
        // The same permissive parser that accepts bare names can otherwise merge them as doubles.
        final String text = "{1.0:1,1.00:2}";
        assertEquals(Map.of(1d, 1L, new BigDecimal("1.00"), 2L), MongoDBBase.convertBsonValue(text, NumberFields.class));
    }

    public static class Longs extends ArrayList<Long> {
        private static final long serialVersionUID = 1L;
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

    @Test
    void arrayTextUsesTheSameElementRulesForRecordsMutableBeansAndBoundTargets() {
        final Document row = new Document("amounts", "[1,2]").append("flags", "[true,false]")
                .append("nested", "[[1,2],[3]]")
                .append("buffers", "[\"AQI=\",\"Aw==\"]")
                .append("years", "[2021,\"2025\"]")
                .append("zones", "[\"Asia/Tokyo\"]")
                .append("any", "[true,\"true\",1,\"1\"]")
                .append("totals", "[1,2]");
        final Batch record = MongoDBBase.toEntity(row, Batch.class);
        final MutableBatch bean = MongoDBBase.toEntity(row, MutableBatch.class);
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
    }

    public record TextLists(List<String> strings, List<Object> objects, List<Optional<String>> wrapped) {
    }

    @Test
    void directStringElementsStillAcceptArrayLikeTextAsOneValue() {
        final String text = "[\"a\",\"b\"]";
        final TextLists result = MongoDBBase.toEntity(new Document("strings", text).append("objects", text).append("wrapped", text), TextLists.class);
        assertEquals(List.of(text), result.strings());
        assertEquals(List.of(text), result.objects());
        assertEquals(List.of(Optional.of("a"), Optional.of("b")), result.wrapped());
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

    private static Document stored(final Document value) {
        final var codec = MongoDBBase.codecRegistry.get(Document.class);
        final BsonDocument bson = new BsonDocument();
        codec.encode(new BsonDocumentWriter(bson), value, EncoderContext.builder().build());
        return codec.decode(new BsonDocumentReader(bson), DecoderContext.builder().build());
    }

    @Test
    void wrappedListsAndSetsRecognizeTheJsonWrittenByTheDocumentCodec() {
        final Bundles expected = new Bundles(Optional.of(List.of("a", "b")), Optional.of(Set.of("a", "b")), Optional.of(List.of("0", 1, true)),
                Optional.of(List.of()));
        final Document doc = stored(new Document("words", expected.words()).append("labels", expected.labels())
                .append("mixed", expected.mixed())
                .append("empty", expected.empty()));
        assertTrue(doc.get("words") instanceof String);
        assertEquals(expected, MongoDBBase.toEntity(doc, Bundles.class));
        final MutableBundles mutable = MongoDBBase.toEntity(doc, MutableBundles.class);
        assertEquals(expected, new Bundles(mutable.words, mutable.labels, mutable.mixed, mutable.empty));
    }

    public record NullableKeys(Optional<Map<Number, String>> numbers, Optional<Map<Optional<Number>, String>> optional, Optional<Map<Amount, String>> beans,
            Optional<Map<List<Number>, String>> lists, Optional<Map<String, Object>> text) {
    }

    @Test
    void typedNullKeysRoundTripWhileStringKeysStayLiteral() {
        final Map<Number, String> numbers = new LinkedHashMap<>();
        numbers.put(null, "empty");
        numbers.put(1, "one");
        final Map<Amount, String> beans = new LinkedHashMap<>();
        beans.put(null, "empty");
        beans.put(new Amount(1), "one");
        final Map<List<Number>, String> lists = new LinkedHashMap<>();
        lists.put(null, "empty");
        lists.put(Arrays.asList((Number) null), "one null");
        final var expected = new NullableKeys(Optional.of(numbers), Optional.of(Map.of(Optional.empty(), "empty", Optional.of(1), "one")), Optional.of(beans),
                Optional.of(lists), Optional.of(Map.of("null", "literal")));
        final var doc = stored(new Document("numbers", expected.numbers()).append("optional", expected.optional())
                .append("beans", expected.beans())
                .append("lists", expected.lists())
                .append("text", expected.text()));
        assertEquals(expected, MongoDBBase.toEntity(doc, NullableKeys.class));
    }

    @Test
    void bsonValuesInArraysRecoverTheirStoredWrappersOnlyFromOriginalCodecText() {
        final BsonDocument document = new BsonDocument("x", new BsonInt32(1));
        final BsonArray array = new BsonArray(List.of(new BsonString("member")));
        final BsonJavaScriptWithScope script = new BsonJavaScriptWithScope("return x", document);
        final BsonDocument[] documents = { document, null };
        final BsonArray[] arrays = { array, null };
        final BsonJavaScriptWithScope[] scripts = { script, null };
        assertArrayEquals(documents, MongoDBBase.convertBsonValue(N.stringOf(documents), BsonDocument[].class));
        assertArrayEquals(arrays, MongoDBBase.convertBsonValue(N.stringOf(arrays), BsonArray[].class));
        assertArrayEquals(scripts, MongoDBBase.convertBsonValue(N.stringOf(scripts), BsonJavaScriptWithScope[].class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue("[{\"code\":\"x\"}]", BsonJavaScriptWithScope[].class));

        // A native document or ordinary JSON can legitimately have a field named "value".
        final BsonDocument embedded = new BsonDocument("x", new BsonDocument("value", new BsonInt32(1)));
        assertEquals(embedded, MongoDBBase.convertBsonValue(List.of(new Document("x", new Document("value", 1))), BsonDocument[].class)[0]);
        assertEquals(embedded, MongoDBBase.convertBsonValue("[{\"x\":{\"value\":1}}]", BsonDocument[].class)[0]);
    }

    public record Keys(Optional<Map<Boolean, Integer>> flags, Optional<Map<Optional<Boolean>, Integer>> switches, Optional<Map<Character, Integer>> letters,
            Optional<Map<Object, Number>> objects) {
    }

    @Test
    void storedNullKeysCannotBeDecodedAsABooleanOrACharacter() {
        final var fields = new Document("flags", Optional.of(Collections.singletonMap(null, 1))).append("switches", Optional.of(Map.of(Optional.empty(), 2)))
                .append("letters", Optional.of(Collections.singletonMap(null, 3)));
        final var row = MongoDBBase.toEntity(stored(fields), Keys.class);
        assertEquals(Collections.singletonMap(null, 1), row.flags().orElseThrow());
        assertEquals(Map.of(Optional.empty(), 2), row.switches().orElseThrow());
        assertEquals(Collections.singletonMap(null, 3), row.letters().orElseThrow());
    }

    @Test
    void compositeKeysAndLiteralNamesWithTheSameTextStaySeparate() {
        final Map<Object, Number> values = new LinkedHashMap<>();
        values.put(List.of(1.0d), 1);
        values.put(List.of(new BigDecimal("1.00")), 2);
        values.put("[1.0]", 3);
        values.put(Map.of("n", new BigDecimal("1.00")), 4);
        final var doc = stored(new Document("objects", Optional.of(values)));
        assertEquals(values, MongoDBBase.toEntity(doc, Keys.class).objects().orElseThrow());
    }

    public record NestedKeys(Optional<Map<Object, Object>> values, Optional<Map<Optional<Object>, Number>> names, Optional<Map<List<Integer>, Number>> lists) {
    }

    @Test
    void mapKeysCanContainBothAListAndTheTextOfThatList() {
        final var inner = Map.of(List.of(new BigDecimal("1.00")), 1, "[1.00]", 2);
        final var outer = Map.of(inner, 7);
        final var row = stored(new Document("values", Optional.of(outer)));
        assertEquals(outer, MongoDBBase.toEntity(row, NestedKeys.class).values().orElseThrow());
    }

    @Test
    void repeatedAndBareKeysRemainDistinctFromQuotedTextIncludingInOptionalKeys() {
        final var keys = Map.of(List.of(new BigDecimal("1.00")), 2, "[1.00]", 3, 1, 4, "1", 5, true, 6, "true", 7);
        final String json = "{[1.00]:1,[1.00]:2,\"[1.00]\":3,1:4,\"1\":5,true:6,\"true\":7}";
        final var wrapped = new LinkedHashMap<Optional<Object>, Integer>();
        keys.forEach((key, value) -> wrapped.put(Optional.of(key), value));
        final var result = MongoDBBase.toEntity(new Document("values", json).append("names", json), NestedKeys.class);
        assertEquals(keys, result.values().orElseThrow());
        assertEquals(wrapped, result.names().orElseThrow());
    }

    @Test
    void differentSpellingsOfTheSameTypedListKeyAreRejected() {
        final var row = new Document("lists", "{[1]:1,[1]:2}");
        assertEquals(Map.of(List.of(1), 2), MongoDBBase.toEntity(row, NestedKeys.class).lists().orElseThrow());
        for (final String input : List.of("{[1]:null,\"[1]\":2}", "{[1]:1,[\"1\"]:2}")) {
            row.put("lists", input);
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(row, NestedKeys.class), input);
        }
    }

    @Test
    void storedTextPreservesWriterEscapesAndPermissiveScalarSyntax() {
        final String escaped = "\"\\\t\r\n[]{} ' snow\u2603";
        final List<String> labels = List.of("", "null", escaped);
        final String text = "[020,x\\u0031,1.5L,'a\\'b',\"\\u2603\",,]";
        final var doc = new Document("words", N.stringOf(labels)).append("mixed", text);
        final Bundles row = MongoDBBase.toEntity(doc, Bundles.class);
        assertEquals(labels, row.words().orElseThrow());
        assertEquals(List.of(20, "x1", 1.5d, "a'b", "\u2603", "", ""), row.mixed().orElseThrow());
    }

    @Test
    void malformedOrTooDeepStoredTextFailsAndDoesNotAffectTheNextDocument() {
        for (final String bad : List.of("[{]", "[1 2]", "[1:2]", "[1\"2\"]", "[\"unfinished]", "[\"\\u123g\"]", "[1] extra [2]", "[1}]", "[{}{}]", "[{a 1}]",
                "[{a:1,}]", "[".repeat(257) + "]".repeat(257))) {
            assertThrows(ParsingException.class, () -> MongoDBBase.toEntity(new Document("mixed", bad), Bundles.class), bad);
        }
        assertEquals(Optional.of(List.of(1)), MongoDBBase.toEntity(new Document("mixed", "[1]"), Bundles.class).mixed());
    }

    public record ExactValues(List<Long> amounts, List<Instant> times, Map<Integer, BigInteger> counts, Map<Integer, Long> totals) {
    }

    @Test
    void unquotedJsonNumbersDoNotRoundBeforeIntegralOrEpochConversion() {
        final String amount = "9007199254740993.12345678901234567";
        final long whole = 9007199254740993L;
        final String array = "[" + amount + "]";
        final String max = "9223372036854775807.0";
        assertEquals(whole, MongoDBBase.convertBsonValue(array, Long[].class)[0]);
        assertEquals(BigInteger.valueOf(Long.MAX_VALUE), MongoDBBase.convertBsonValue("[" + max + "]", BigInteger[].class)[0]);
        final var doc = new Document("amounts", array).append("times", array)
                .append("counts", "{\"1\":" + max + "}")
                .append("totals", "{\"1\":" + amount + "}");
        assertEquals(new ExactValues(List.of(whole), List.of(Instant.ofEpochMilli(whole)), Map.of(1, BigInteger.valueOf(Long.MAX_VALUE)), Map.of(1, whole)),
                MongoDBBase.toEntity(doc, ExactValues.class));
    }

    public record Binned(List<Long> ids, List<Double> readings, List<BigDecimal> prices, List<Instant> times) {
    }

    @Test
    void flatNumericArraysAndCollectionsKeepScaleSignedZeroAndNulls() {
        final String ids = "[null, -9223372036854775808, 0, 9223372036854775807]";
        final String readings = "[-0.0, null, 1.2e-6, 4.9e-324]";
        final String prices = "[1.00, null, 1.234567890123456789, 1e+17]";
        final String times = "[0, null, 86400000, -1]";
        final Binned expected = new Binned(Arrays.asList(null, Long.MIN_VALUE, 0L, Long.MAX_VALUE), Arrays.asList(-0.0d, null, 1.2e-6, Double.MIN_VALUE),
                Arrays.asList(new BigDecimal("1.00"), null, new BigDecimal("1.234567890123456789"), new BigDecimal("1e+17")),
                Arrays.asList(Instant.EPOCH, null, Instant.ofEpochMilli(86400000), Instant.ofEpochMilli(-1)));
        final var doc = new Document("ids", ids).append("readings", readings).append("prices", prices).append("times", times);
        assertEquals(expected, MongoDBBase.toEntity(doc, Binned.class));
        assertArrayEquals(expected.ids().toArray(), MongoDBBase.convertBsonValue(ids, Long[].class));
        assertArrayEquals(expected.readings().toArray(), MongoDBBase.convertBsonValue(readings, Double[].class));
        assertArrayEquals(expected.prices().toArray(), MongoDBBase.convertBsonValue(prices, BigDecimal[].class));
        assertArrayEquals(expected.times().toArray(), MongoDBBase.convertBsonValue(times, Instant[].class));
    }

    @Test
    void exponentsKeepAllIntegralDigitsAndRespectTheDestinationRange() {
        final String text = "[9.007199254740993123456789e15,-9.007199254740993123456789e15]";
        final long value = 9007199254740993L;
        assertArrayEquals(new Long[] { value, -value }, MongoDBBase.convertBsonValue(text, Long[].class));
        assertArrayEquals(new Instant[] { Instant.ofEpochMilli(value), Instant.ofEpochMilli(-value) }, MongoDBBase.convertBsonValue(text, Instant[].class));
        assertEquals(List.of(value, -value), MongoDBBase.toEntity(new Document("ids", text), Binned.class).ids());
        for (final String invalid : List.of("[9223372036854775808]", "[-9223372036854775809]", "[1.0e40]", "[-1e40]")) {
            assertThrows(RuntimeException.class, () -> MongoDBBase.convertBsonValue(invalid, Long[].class), invalid);
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(invalid, Instant[].class), invalid);
        }
    }

    @Test
    void decimalArraysRecognizeTheWritersUnquotedNumericSuffixes() {
        final String text = "[1f,2D,3L,4.00d,1.234567890123456789f]";
        final var expected = List.of(BigDecimal.ONE, BigDecimal.valueOf(2), BigDecimal.valueOf(3), new BigDecimal("4.00"),
                new BigDecimal("1.234567890123456789"));
        assertEquals(expected, MongoDBBase.toEntity(new Document("prices", text), Binned.class).prices());
        assertArrayEquals(expected.toArray(), MongoDBBase.convertBsonValue(text, BigDecimal[].class));
        assertArrayEquals(expected.stream().map(Decimal128::new).toArray(), MongoDBBase.convertBsonValue(text, Decimal128[].class));
        assertThrows(NumberFormatException.class, () -> MongoDBBase.convertBsonValue("[\"1.2F\"]", BigDecimal[].class));
    }

    @Test
    void untypedMapKeysThatNormalizeToTheSameValueMustNotLoseAnEntry() {
        final var row = new Document("values", "{\"a\":1,\"\\u0061\":2,\"b\":3}");
        assertEquals(Map.of("a", 2, "b", 3), MongoDBBase.toEntity(row, NestedKeys.class).values().orElseThrow());
        for (final String json : List.of("{1:1,01:2}", "{[1]:1,[ 1 ]:2}", "{{a:1}:1,{a: 1}:null}")) {
            row.put("values", json);
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(row, NestedKeys.class), json);
        }
    }

    public record Dates(Map<Long, LocalDate> days) {
    }

    @Test
    @ResourceLock(Resources.TIME_ZONE)
    void numericEpochsAndQuotedTextRetainTheirDistinctTimeZoneRules() {
        final TimeZone previous = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("America/Los_Angeles"));
            final Document doc = new Document("days", "{\"1\":86400000,\"2\":\"86400000\"}");
            final Dates values = MongoDBBase.toEntity(doc, Dates.class);
            assertEquals(Map.of(1L, LocalDate.ofEpochDay(1), 2L, LocalDate.ofEpochDay(0)), values.days());
        } finally {
            TimeZone.setDefault(previous);
        }
    }
}
