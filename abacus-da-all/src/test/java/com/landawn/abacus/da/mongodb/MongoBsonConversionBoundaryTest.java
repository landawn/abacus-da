package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetTime;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.SimpleTimeZone;
import java.util.TimeZone;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAccumulator;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.Stream;

import org.bson.BsonDocument;
import org.bson.BsonDocumentReader;
import org.bson.BsonDocumentWriter;
import org.bson.BsonJavaScript;
import org.bson.BsonJavaScriptWithScope;
import org.bson.BsonString;
import org.bson.Document;
import org.bson.RawBsonDocument;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.EncoderContext;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.CodeWithScope;
import org.bson.types.Decimal128;
import org.bson.types.Symbol;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import lombok.Data;

class MongoBsonConversionBoundaryTest {

    public record Documents(BsonDocument document, Optional<RawBsonDocument> wrapped, Map<String, Long> counts) {
    }

    @Test
    void aJsonObjectStringIsParsedForTypedMapsButRetainsItsBsonStringTypeForDriverTargets() {
        final String text = "{\"n\":7}";
        final var embedded = new Document("n", 7).append("missing", null);
        final var input = new Document("document", embedded).append("wrapped", embedded).append("counts", text);
        final var result = MongoDBBase.toEntity(input, Documents.class);
        assertEquals(Map.of("n", 7L), result.counts());
        assertEquals(7, result.document().getInt32("n").getValue());
        assertTrue(result.document().isNull("missing"));
        assertEquals(result.document(), result.wrapped().orElseThrow());
        for (final var name : List.of("document", "wrapped")) {
            final var error = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document(name, text), Documents.class));
            assertTrue(error.getMessage().contains("BSON STRING"), error::getMessage);
        }
    }

    @ParameterizedTest
    @MethodSource("validEpochs")
    void exactDecimalEpochsPreserveTheMillisecond(final Number number, final long millis) {
        assertEquals(Instant.ofEpochMilli(millis), MongoDBBase.convertBsonValue(number, Instant.class));
    }

    static Stream<Arguments> validEpochs() {
        return Stream.of(Arguments.of(Decimal128.NEGATIVE_ZERO, 0L), Arguments.of(new Decimal128(123L), 123L),
                Arguments.of(BigDecimal.valueOf(Long.MIN_VALUE), Long.MIN_VALUE), Arguments.of(BigDecimal.valueOf(Long.MAX_VALUE), Long.MAX_VALUE));
    }

    @Test
    void outOfRangeAndNonFiniteEpochsAreRejectedBeforeNarrowing() {
        final BigDecimal below = BigDecimal.valueOf(Long.MIN_VALUE).subtract(BigDecimal.ONE);
        final BigDecimal above = BigDecimal.valueOf(Long.MAX_VALUE).add(BigDecimal.ONE);
        for (final Number number : List.of(below, above, new Decimal128(below), new Decimal128(above), Decimal128.NaN, Decimal128.POSITIVE_INFINITY,
                Decimal128.NEGATIVE_INFINITY)) {
            final var error = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(number, Instant.class), number::toString);
            assertTrue(error.getMessage().contains("not a number of epoch milliseconds a long can hold"), error::getMessage);
            // Mutable properties and wrapped instants must reject overflow before the bean mapper can narrow the value.
            for (final String key : List.of("instant", "wrapped")) {
                assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document(key, number), TemporalFields.class), key);
            }
        }
    }

    public static class TemporalFields {
        public Instant instant;
        public Optional<Instant> wrapped;
        public SimpleTimeZone zone;
    }

    @Test
    void timeZoneSubclassPropertiesOnlyAcceptAnAlreadyCompatibleValue() {
        final var zone = new SimpleTimeZone(0, "local");
        assertSame(zone, MongoDBBase.toEntity(new Document("zone", zone), TemporalFields.class).zone);
        for (final Object input : List.of("UTC", true, new Document("rawOffset", 0).append("_id", "UTC"))) {
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("zone", input), TemporalFields.class));
        }
    }

    @Test
    void integralEpochValuesKeepTheirPrecisionAcrossNumericContainers() {
        final LongAdder counter = new LongAdder();
        counter.add(Long.MAX_VALUE);
        for (final Number number : List.of((byte) -1, (short) 42, new AtomicInteger(7), new AtomicLong(Long.MAX_VALUE),
                new LongAccumulator(Long::sum, Long.MIN_VALUE), counter, java.math.BigInteger.valueOf(Long.MAX_VALUE))) {
            assertEquals(Instant.ofEpochMilli(number.longValue()), MongoDBBase.convertBsonValue(number, Instant.class), number::toString);
        }
    }

    @Test
    void timeZoneRequiresAValidIdOrALegacyDocumentWithBothFields() {
        assertEquals("Asia/Tokyo", MongoDBBase.convertBsonValue("{\"ID\":\"Asia/Tokyo\",\"rawOffset\":32400000}", TimeZone.class).getID());
        for (final String invalid : List.of("{", "{\"ID\":\"Asia/Tokyo\"}", "{\"rawOffset\":0}", "{\"ID\":3,\"rawOffset\":0}")) {
            final var error = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(invalid, TimeZone.class));
            assertTrue(error.getMessage().contains("Not the id or the JSON text of a time zone"), error::getMessage);
        }
    }

    @Test
    void malformedBitSetTextIsRejectedInsteadOfReturningAPartialSet() {
        assertEquals(BitSet.valueOf(new long[] { 5 }), MongoDBBase.convertBsonValue("{0, 2}", BitSet.class));
        assertEquals(new BitSet(), MongoDBBase.convertBsonValue("{  }", BitSet.class));
        assertEquals(BitSet.valueOf(new long[] { 5 }), MongoDBBase.convertBsonValue("{ 0 , 2 \t}", BitSet.class));
        for (final String invalid : List.of("", "[1]", "{1", "{1, -1}", "{1,}", "{,}", "{1, ,2}", "{ 1 , }", "{ 2 3 }")) {
            final var error = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(invalid, BitSet.class));
            assertTrue(error.getMessage().contains("not the text of a BitSet"), error::getMessage);
        }
    }

    @Test
    void temporalArrayTextAcceptsAnArrayOrOneElement() {
        final OffsetTime time = OffsetTime.parse("07:30-05:00");
        assertEquals(List.of(time), List.of(MongoDBBase.convertBsonValue("07:30-05:00", OffsetTime[].class)));
        assertEquals(List.of(time, time), List.of(MongoDBBase.convertBsonValue("[\"07:30-05:00\",\"07:30-05:00\"]", OffsetTime[].class)));
        assertEquals(List.of(Instant.EPOCH), List.of(MongoDBBase.convertBsonValue("[0]", Instant[].class)));
    }

    @Test
    @ResourceLock(Resources.TIME_ZONE)
    void nestedEpochTextUsesUtcLikeDecodedBsonValuesInEveryPosition() {
        final TimeZone previous = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("America/Los_Angeles"));
            final LocalDate epoch = LocalDate.ofEpochDay(0);
            final String text = "[[0]]";
            final Payload bean = MongoDBBase.toEntity(new Document("days", text), Payload.class);
            assertEquals(List.of(List.of(epoch)), bean.getDays());
            assertEquals(epoch, MongoDBBase.convertBsonValue(text, LocalDate[][].class)[0][0]);
            try (var reader = new BsonDocumentReader(new BsonDocument("days", new BsonString(text)))) {
                reader.readStartDocument();
                reader.readName();
                final var codec = new MongoDBBase.GeneralCodec<>(LocalDate[][].class);
                assertEquals(epoch, codec.decode(reader, DecoderContext.builder().build())[0][0]);
            }
        } finally {
            TimeZone.setDefault(previous);
        }
    }

    @Test
    void ignoredNullFieldNamesDoNotBlockEpochConversion() {
        final Document doc = new Document(null, 5).append("date", 0L);
        assertEquals(LocalDate.ofEpochDay(0), MongoDBBase.toEntity(doc, Payload.class).getDate());
    }

    @Test
    void stringKeyedPropertiesConvertInMemoryMapKeysAndRejectCollisions() {
        final Document doc = new Document("raw", Map.of(1, 7));
        assertEquals(Map.of("1", 7), MongoDBBase.toEntity(doc, Payload.class).getRaw());
        doc.put("raw", Map.of(1, 7, "1", 8));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(doc, Payload.class));
    }

    @Test
    void aSingleBinaryIsOneElementWhenAContainerIsRequested() {
        final byte[] bytes = { 1, 2 };
        final ByteBuffer buffer = ByteBuffer.wrap(bytes);
        for (final Object value : List.of(bytes, buffer, new Binary(bytes))) {
            final Document doc = new Document("sequence", value).append("unique", value).append("data", value);
            final Payload bean = MongoDBBase.toEntity(doc, Payload.class);
            assertEquals(List.of(buffer), bean.getSequence());
            assertEquals(Set.of(buffer), bean.getUnique());
            assertArrayEquals(new byte[][] { bytes }, bean.getData());
            assertArrayEquals(new ByteBuffer[] { buffer }, MongoDBBase.convertBsonValue(value, ByteBuffer[].class));
            assertSame(value, doc.get("data"));
        }
        assertEquals(0, buffer.position());
    }

    public record BinaryGroups(List<Optional<byte[]>> bytes, List<List<ByteBuffer>> buffers, Optional<List<Optional<ByteBuffer>>> wrapped) {
    }

    public static class WrappedBuffers extends ArrayList<Optional<ByteBuffer>> {
        private static final long serialVersionUID = 1L;
    }

    @Test
    void aSingleBinaryRemainsWholeInsideWrappersAndNestedContainers() {
        final byte[] bytes = { 1, 2 };
        final ByteBuffer buffer = ByteBuffer.wrap(bytes);

        for (final Object value : List.of(bytes, buffer, new Binary(bytes))) {
            final Document document = new Document("bytes", value).append("buffers", value).append("wrapped", value);
            final BinaryGroups groups = MongoDBBase.toEntity(document, BinaryGroups.class);
            assertEquals(1, groups.bytes().size());
            assertArrayEquals(bytes, groups.bytes().getFirst().orElseThrow());
            assertEquals(List.of(List.of(buffer)), groups.buffers());
            assertEquals(Optional.of(List.of(Optional.of(buffer))), groups.wrapped());
            assertEquals(List.of(Optional.of(buffer)), MongoDBBase.convertBsonValue(value, WrappedBuffers.class));
            assertArrayEquals(new ByteBuffer[][] { { buffer } }, MongoDBBase.convertBsonValue(value, ByteBuffer[][].class));
        }

        assertEquals(0, buffer.position());
    }

    public record Amounts(Optional<Number> total, List<Optional<Number>> values) {
    }

    @Test
    void numberTextRetainsDecimalsThatCannotRoundTripThroughDouble() {
        final BigDecimal exact = new BigDecimal("9007199254740993.123456789012345678");
        final Amounts amounts = new Amounts(Optional.of(exact), List.of(Optional.of(exact)));
        final var codec = MongoDBBase.codecRegistry.get(Document.class);
        final BsonDocument stored = new BsonDocument();
        try (var writer = new BsonDocumentWriter(stored)) {
            codec.encode(writer, MongoDBBase.toDocument(amounts), EncoderContext.builder().build());
        }
        try (var reader = new BsonDocumentReader(stored)) {
            final Document restored = codec.decode(reader, DecoderContext.builder().build());
            assertEquals(amounts, MongoDBBase.toEntity(restored, Amounts.class));
        }

        assertEquals(exact, MongoDBBase.convertBsonValue(exact.toPlainString(), Number.class));
        assertEquals(1.5D, MongoDBBase.convertBsonValue("1.5", Number.class));
        assertEquals(1.25F, MongoDBBase.convertBsonValue("1.25F", Number.class));
        assertEquals(-0.0D, MongoDBBase.convertBsonValue("-0.0", Number.class));
        assertEquals(new BigDecimal("1e-1000"), MongoDBBase.convertBsonValue("1e-1000", Number.class));
    }

    @Test
    void invalidDateTextPreservesTheParseFailureForArraysAndBoundCollections() {
        for (final Class<?> target : List.of(LocalDate[].class, Dates.class)) {
            for (final String text : List.of("2025-02-29", "[\"1970-01-01\"")) {
                final var error = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(text, target));
                assertTrue(error.getMessage().contains(text), error::getMessage);
                assertInstanceOf(DateTimeException.class, error.getCause());
            }
        }
    }

    public static class ReorderedScope extends CodeWithScope {
        private static final long serialVersionUID = 1L;

        public ReorderedScope(final String code, final Document scope) {
            super(code, scope);
            final Document settings = scope.getList("settings", Document.class).getFirst();
            settings.put("first", settings.remove("first"));
        }
    }

    public static class ValidScope extends CodeWithScope {
        private static final long serialVersionUID = 1L;

        public ValidScope(final String code, final Document scope) {
            super(code, scope);
        }
    }

    public static class ExtraScope extends CodeWithScope {
        private static final long serialVersionUID = 1L;

        public ExtraScope(final String code) {
            super(code, new Document("injected", true));
        }
    }

    @Test
    void codeSubclassesCannotAddAScopeOrReorderItsNestedDocuments() {
        final Document settings = new Document("first", 1).append("second", 2);
        final Document scope = new Document("settings", List.of(settings)).append("data", new Binary(new byte[] { 1, 2 }));
        final var code = new CodeWithScope("f()", scope);
        final ValidScope result = MongoDBBase.convertBsonValue(code, ValidScope.class);
        assertEquals("f()", result.getCode());
        assertEquals(scope, result.getScope());
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(code, ReorderedScope.class));
        assertEquals(List.of("first", "second"), List.copyOf(settings.keySet()));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(new Code("f()"), ExtraScope.class));
    }

    public static class EnlargedList extends CodeWithScope {
        private static final long serialVersionUID = 1L;

        public EnlargedList(final String code, final Document scope) {
            super(code, scope);
            scope.getList("flags", String.class).add("added");
        }
    }

    public static class ChangedScript extends CodeWithScope {
        private static final long serialVersionUID = 1L;

        public ChangedScript(final String code, final Document scope) {
            super(code, scope);
            scope.get("nested", CodeWithScope.class).getScope().put("enabled", false);
        }
    }

    @Test
    void scriptConstructorsCannotChangeNestedScopesOrTheLengthOfLists() {
        final var inner = new Document("enabled", true);
        final var scope = new Document("flags", List.of("a")).append("nested", new CodeWithScope("g()", inner));
        final var value = new CodeWithScope("f()", scope);
        final var restored = MongoDBBase.convertBsonValue(value, ValidScope.class);
        assertEquals(scope, restored.getScope());
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(value, EnlargedList.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(value, ChangedScript.class));
        assertEquals(List.of("a"), scope.get("flags"));
        assertEquals(true, inner.get("enabled"));
    }

    public static class ChangingScope extends CodeWithScope {
        private static final long serialVersionUID = 1L;

        public ChangingScope(final String code, final Document scope) {
            super(code, scope);
            scope.get("settings", Document.class).remove("enabled");
        }
    }

    @Test
    void aSubclassCannotSilentlyChangeItsNestedScopeDuringDecoding() {
        final Document scope = new Document("settings", new Document("enabled", true));
        final var value = new CodeWithScope("f()", scope);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(value, ChangingScope.class));
        assertEquals(true, scope.getEmbedded(List.of("settings", "enabled"), Boolean.class));

        final var stored = new BsonJavaScriptWithScope("f()", BsonDocument.parse("{\"settings\":{\"enabled\":true}}"));
        try (var reader = new BsonDocumentReader(new BsonDocument("script", stored))) {
            reader.readStartDocument();
            reader.readName();
            final var codec = new MongoDBBase.GeneralCodec<>(ChangingScope.class);
            final var context = DecoderContext.builder().build();
            assertThrows(IllegalArgumentException.class, () -> codec.decode(reader, context));
        }
    }

    public static class ChangedCode extends Code {
        private static final long serialVersionUID = 1L;

        public ChangedCode(final String code) {
            super(code + "x");
        }
    }

    public static class ChangedSymbol extends Symbol {
        private static final long serialVersionUID = 1L;

        public ChangedSymbol(final String symbol) {
            super(symbol + "x");
        }
    }

    public record Script(ChangingScope value) {
    }

    @Test
    void legacyScriptsAndSymbolsRequireAConstructorThatPreservesTheirText() {
        final var javascript = new Document("code", "f()");
        final var symbol = new Document("symbol", "s");
        for (final Class<?> type : List.of(ChangedCode.class, ExtraScope.class)) {
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(javascript, type));
            assertThrows(IllegalArgumentException.class, () -> decodeLegacy(javascript, type));
        }
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(symbol, ChangedSymbol.class));
        assertThrows(IllegalArgumentException.class, () -> decodeLegacy(symbol, ChangedSymbol.class));
    }

    @Test
    void legacyScopesAreCheckedBeforeAConstructorCanChangeTheSource() {
        final var scope = new Document("settings", new Document("enabled", true));
        final var legacy = new Document("code", "f()").append("scope", scope);
        final var result = MongoDBBase.convertBsonValue(legacy, ValidScope.class);
        assertEquals("f()", result.getCode());
        assertEquals(scope, decodeLegacy(legacy, ValidScope.class).getScope());
        assertEquals(scope, result.getScope());
        result.getScope().get("settings", Document.class).put("enabled", false);
        assertEquals(true, scope.getEmbedded(List.of("settings", "enabled"), Boolean.class));

        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(legacy, ChangingScope.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("value", legacy), Script.class));
        assertThrows(IllegalArgumentException.class, () -> decodeLegacy(legacy, ChangingScope.class));
        assertEquals(true, scope.getEmbedded(List.of("settings", "enabled"), Boolean.class));
    }

    private static <T> T decodeLegacy(final Document value, final Class<T> type) {
        try (var reader = new BsonDocumentReader(new BsonDocument("v", value.toBsonDocument()))) {
            reader.readStartDocument();
            reader.readName();
            return new MongoDBBase.GeneralCodec<>(type).decode(reader, DecoderContext.builder().build());
        }
    }

    @Test
    void binaryPropertiesKeepTheDeclaredContainerAndLeaveTheSourceDocumentAlone() {
        final Binary a = new Binary(new byte[] { 1 });
        final Binary b = new Binary(new byte[] { 2 });
        final List<Binary> source = List.of(b, a, b);
        final Document byKey = new Document("second", b).append("first", a);
        final Document doc = new Document("unique", source).append("sequence", source).append("sorted", byKey);
        final Payload payload = MongoDBBase.toEntity(doc, Payload.class);
        final ByteBuffer first = ByteBuffer.wrap(new byte[] { 1 });
        final ByteBuffer second = ByteBuffer.wrap(new byte[] { 2 });

        assertEquals(List.of(second, first), List.copyOf(payload.getUnique()));
        assertEquals(List.of(second, first, second), payload.getSequence());
        assertEquals(List.of("first", "second"), List.copyOf(payload.getSorted().keySet()));
        assertEquals(Map.of("first", first, "second", second), payload.getSorted());
        assertSame(b, source.getFirst());
        assertSame(a, byKey.get("first"));
        assertSame(source, doc.get("sequence"));
    }

    @Test
    void convertingALaterMapValueRetainsEarlierColumnsAndSourceTypes() {
        final Document doc = new Document("a", 7L).append("b", 8).append("c", 9L);
        final var dataset = MongoDBBase.extractData(List.of(doc), LongValues.class);

        assertEquals(List.of(7L), dataset.getColumn("a"));
        assertEquals(List.of(8L), dataset.getColumn("b"));
        assertEquals(List.of(9L), dataset.getColumn("c"));
        assertEquals(8, doc.get("b"));
    }

    /** An Error is no conversion failure: only an exception of the constructor may surface as an IllegalArgumentException. */
    @Test
    void anErrorThrownByASubclassConstructorIsNotReportedAsAConversionFailure() {
        final var document = new BsonDocument("v", new BsonJavaScript("x"));

        assertThrows(StackOverflowError.class, () -> decodeValue(document, ErrorCode.class));
        assertInstanceOf(IOException.class, assertThrows(IllegalArgumentException.class, () -> decodeValue(document, CheckedCode.class)).getCause());
    }

    private static <T> T decodeValue(final BsonDocument document, final Class<T> type) {
        try (var reader = new BsonDocumentReader(document)) {
            reader.readStartDocument();
            reader.readBsonType();
            reader.readName();
            return new MongoDBBase.GeneralCodec<>(type).decode(reader, DecoderContext.builder().build());
        }
    }

    public static class ErrorCode extends Code {
        private static final long serialVersionUID = 1L;

        public ErrorCode(final String code) {
            super(code);
            throw new StackOverflowError();
        }
    }

    public static class CheckedCode extends Code {
        private static final long serialVersionUID = 1L;

        public CheckedCode(final String code) throws IOException {
            super(code);
            throw new IOException("checked");
        }
    }

    @Test
    void literalFieldNamesAndEmptyDottedSegmentsArePreserved() {
        assertEquals(List.of("name"), MongoDBBase.splitPath("name"));
        assertEquals(List.of("", "a", "", "b", ""), MongoDBBase.splitPath(".a..b."));
    }

    public static class Dates extends ArrayList<LocalDate> {
        private static final long serialVersionUID = 1L;
    }

    public static class LongValues extends LinkedHashMap<String, Long> {
        private static final long serialVersionUID = 1L;
    }

    @Data
    public static class Payload {
        private LocalDate date;
        private List<List<LocalDate>> days;
        private Map<String, Object> raw;
        private byte[][] data;
        private Set<ByteBuffer> unique;
        private LinkedList<ByteBuffer> sequence;
        private TreeMap<String, ByteBuffer> sorted;
    }
}
