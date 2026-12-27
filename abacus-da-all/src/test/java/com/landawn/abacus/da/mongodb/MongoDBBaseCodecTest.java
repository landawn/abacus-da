/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.io.IOException;
import java.io.StringWriter;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.MonthDay;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.Period;
import java.time.Year;
import java.time.YearMonth;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.SimpleTimeZone;
import java.util.TimeZone;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

import org.bson.BasicBSONObject;
import org.bson.BsonArray;
import org.bson.BsonBinary;
import org.bson.BsonBinarySubType;
import org.bson.BsonBoolean;
import org.bson.BsonDateTime;
import org.bson.BsonDbPointer;
import org.bson.BsonDecimal128;
import org.bson.BsonDocument;
import org.bson.BsonDocumentReader;
import org.bson.BsonDocumentWriter;
import org.bson.BsonDouble;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.BsonJavaScript;
import org.bson.BsonJavaScriptWithScope;
import org.bson.BsonMaxKey;
import org.bson.BsonMinKey;
import org.bson.BsonNull;
import org.bson.BsonNumber;
import org.bson.BsonObjectId;
import org.bson.BsonReader;
import org.bson.BsonRegularExpression;
import org.bson.BsonString;
import org.bson.BsonSymbol;
import org.bson.BsonTimestamp;
import org.bson.BsonUndefined;
import org.bson.BsonValue;
import org.bson.BsonWriter;
import org.bson.Document;
import org.bson.RawBsonArray;
import org.bson.RawBsonDocument;
import org.bson.UuidRepresentation;
import org.bson.codecs.BsonDocumentCodec;
import org.bson.codecs.Codec;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.EncoderContext;
import org.bson.codecs.OverridableUuidRepresentationCodec;
import org.bson.codecs.configuration.CodecConfigurationException;
import org.bson.codecs.configuration.CodecRegistries;
import org.bson.codecs.configuration.CodecRegistry;
import org.bson.json.JsonReader;
import org.bson.json.JsonWriter;
import org.bson.types.BSONTimestamp;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.CodeWithScope;
import org.bson.types.Decimal128;
import org.bson.types.MaxKey;
import org.bson.types.MinKey;
import org.bson.types.ObjectId;
import org.bson.types.Symbol;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.u;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoIterable;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;

/**
 * Tests for {@link MongoDBBase.GeneralCodec}, {@link MongoDBBase.GeneralCodecRegistry},
 * and {@link MongoDBBase#codecRegistry}.
 */
class MongoDBBaseCodecTest {

    static volatile boolean initTrapInitialised;

    // ---- GeneralCodec & GeneralCodecRegistry core contracts ----

    @Test
    void generalCodecConstructorsAndGetEncoderClass() {
        final IllegalArgumentException single = assertThrows(IllegalArgumentException.class, () -> new MongoDBBase.GeneralCodec<>((Class<Object>) null));
        final IllegalArgumentException withRegistry = assertThrows(IllegalArgumentException.class,
                () -> new MongoDBBase.GeneralCodec<>((Class<Object>) null, MongoClientSettings.getDefaultCodecRegistry()));

        assertAll(() -> assertTrue(single.getMessage().contains("cls"), single.getMessage()),
                () -> assertTrue(withRegistry.getMessage().contains("cls"), withRegistry.getMessage()));
        assertDoesNotThrow(() -> new MongoDBBase.GeneralCodec<>(Code.class, MongoClientSettings.getDefaultCodecRegistry()));

        assertEquals(NameBean.class, new MongoDBBase.GeneralCodec<>(NameBean.class).getEncoderClass());
        assertEquals(String.class, new MongoDBBase.GeneralCodec<>(String.class).getEncoderClass());

        assertThrows(IllegalArgumentException.class, () -> new MongoDBBase.GeneralCodec<>(Object.class).withUuidRepresentation(null));
    }

    @Test
    void generalCodecRegistryCachesAndDelegates() {
        final MongoDBBase.GeneralCodecRegistry registry = new MongoDBBase.GeneralCodecRegistry();
        final Codec<NameBean> first = registry.get(NameBean.class);
        final Codec<NameBean> second = registry.get(NameBean.class);
        assertNotNull(first);
        assertSame(first, second);
        assertEquals(NameBean.class, first.getEncoderClass());

        final Codec<Long> longCodec = registry.get(Long.class);
        assertNotNull(longCodec);
        assertEquals(Long.class, longCodec.getEncoderClass());

        final Codec<String> strCodec = registry.get(String.class, registry);
        assertNotNull(strCodec);
        assertEquals(String.class, strCodec.getEncoderClass());

        assertSame(registry.get(ColorHolder.class), registry.get(ColorHolder.class, (CodecRegistry) null));
        assertThrows(IllegalArgumentException.class, () -> registry.get(null, registry));
        assertThrows(IllegalArgumentException.class, () -> registry.get(null, (CodecRegistry) null));
    }

    @Test
    void generalCodecEncodeDecodeEntitiesAndScalars() {
        final BsonDocumentWriter nullWriter = new BsonDocumentWriter(new BsonDocument());
        final EncoderContext ctx = EncoderContext.builder().build();
        assertThrows(IllegalArgumentException.class, () -> new MongoDBBase.GeneralCodec<>(NameBean.class).encode(nullWriter, null, ctx));

        final MongoDBBase.GeneralCodec<NameBean> entityCodec = new MongoDBBase.GeneralCodec<>(NameBean.class);
        final NameBean in = new NameBean();
        in.setName("alice");
        final BsonDocument bsonDoc = new BsonDocument();
        entityCodec.encode(new BsonDocumentWriter(bsonDoc), in, ctx);
        final NameBean out = entityCodec.decode(new BsonDocumentReader(bsonDoc), DecoderContext.builder().build());
        assertNotNull(out);
        assertEquals("alice", out.getName());

        assertEquals(42, decode(Integer.class, encode(Integer.class, 42)));
        assertEquals("hello", decode(String.class, encode(String.class, "hello")));

        final Codec<Number> numberCodec = MongoDBBase.codecRegistry.get(Number.class);
        final BsonDocumentReader numReader = new BsonDocumentReader(new BsonDocument("v", new BsonString("123456789012345678901")));
        numReader.readStartDocument();
        numReader.readName();
        assertEquals(new BigInteger("123456789012345678901"), numberCodec.decode(numReader, DecoderContext.builder().build()));
    }

    @Test
    void dateSubclassesDecodeAsTheirOwnClassWithEveryRegistry() {
        final Date date = new Date(1_700_000_000_123L);
        final DateRecord record = new DateRecord(new java.sql.Timestamp(date.getTime()), new java.sql.Date(date.getTime()), date);

        for (final CodecRegistry registry : List.of(MongoDBBase.codecRegistry,
                CodecRegistries.withUuidRepresentation(MongoDBBase.codecRegistry, UuidRepresentation.STANDARD))) {
            for (final Class<? extends Date> type : List.of(java.sql.Timestamp.class, java.sql.Date.class, java.sql.Time.class, Date.class)) {
                final Date decoded = decodeDate(registry.get(type), date);
                assertAll(type.getName(), () -> assertEquals(type, decoded.getClass()), () -> assertEquals(date.getTime(), decoded.getTime()));
            }

            final BsonDocument stored = new BsonDocument();
            registry.get(DateRecord.class).encode(new BsonDocumentWriter(stored), record, EncoderContext.builder().build());
            assertEquals(record, registry.get(DateRecord.class).decode(new BsonDocumentReader(stored), DecoderContext.builder().build()));
        }
    }

    @Test
    void dateSubclassesAreStoredAsBsonDatesAndDecodeInDocumentsAsPlainDates() {
        final Document source = new Document("at", new java.sql.Timestamp(5)).append("day", new java.sql.Date(6)).append("date", new Date(7));
        final BsonDocument stored = source.toBsonDocument(Document.class, MongoDBBase.codecRegistry);
        final Document decoded = MongoDBBase.codecRegistry.get(Document.class).decode(new BsonDocumentReader(stored), DecoderContext.builder().build());

        assertAll(
                () -> assertEquals(new BsonDocument("at", new BsonDateTime(5)).append("day", new BsonDateTime(6)).append("date", new BsonDateTime(7)), stored),
                () -> assertEquals(new Document("at", new Date(5)).append("day", new Date(6)).append("date", new Date(7)), decoded),
                () -> assertEquals(Date.class, decoded.get("at").getClass()));
    }

    @Test
    void generalCodecDecodesNonStringScalarValues() {
        final BsonArray values = new BsonArray(Arrays.asList(new BsonInt32(1), new BsonString("a"), new BsonInt64(2L), new BsonDocument("x", new BsonInt32(3)),
                BsonNull.VALUE, new BsonArray(Arrays.asList(new BsonInt32(4), new BsonInt32(5)))));

        final List<Object> objects = decodeArrayWith(values, Object.class);
        assertEquals(Arrays.asList(1, "a", 2L, new Document("x", 3), null, Arrays.asList(4, 5)), objects);
        assertEquals(Document.class, objects.get(3).getClass());

        final List<Number> numbers = decodeArrayWith(new BsonArray(Arrays.asList(new BsonInt32(7), new BsonDouble(1.5))), Number.class);
        assertEquals(Arrays.asList(7, 1.5), numbers);

        assertEquals(Arrays.asList("s"), decodeArrayWith(new BsonArray(Arrays.asList(new BsonString("s"))), Object.class));
    }

    @Test
    void generalCodecDecodesBsonDocumentAndRawBsonDocumentAtInitialState() {
        final BsonDocument source = new BsonDocument("a", new BsonInt32(1)).append("b", new BsonString("ok"));

        final MongoDBBase.GeneralCodec<BsonDocument> bsonDocCodec = new MongoDBBase.GeneralCodec<>(BsonDocument.class);
        try (BsonDocumentReader reader = new BsonDocumentReader(source)) {
            assertEquals(source, bsonDocCodec.decode(reader, DecoderContext.builder().build()));
        }

        try (BsonDocumentReader reader = new BsonDocumentReader(source)) {
            assertEquals(source, bsonDocCodec.decode(reader, null));
        }

        final MongoDBBase.GeneralCodec<RawBsonDocument> rawCodec = new MongoDBBase.GeneralCodec<>(RawBsonDocument.class);
        try (BsonDocumentReader reader = new BsonDocumentReader(source)) {
            final RawBsonDocument decoded = rawCodec.decode(reader, DecoderContext.builder().build());
            assertInstanceOf(RawBsonDocument.class, decoded);
            assertEquals(source, decoded);
        }
    }

    // ---- Calling registry propagation, UUID representation & custom overrides ----

    @Test
    void generalCodecFollowsRegistryUuidRepresentationAndCachesPerRegistry() {
        final UUID key = UUID.fromString("01234567-89ab-cdef-0123-456789abcdef");

        final CodecRegistry standard = CodecRegistries.withUuidRepresentation(MongoDBBase.codecRegistry, UuidRepresentation.STANDARD);
        final UuidHolder inner = new UuidHolder();
        inner.setKey(key);
        final BsonDocument writtenStd = new BsonDocument();
        standard.get(Document.class).encode(new BsonDocumentWriter(writtenStd), new Document("inner", inner), EncoderContext.builder().build());
        assertEquals(new BsonBinary(key, UuidRepresentation.STANDARD), writtenStd.getDocument("inner").get("key"));
        assertEquals(key,
                standard.get(UuidHolder.class).decode(new BsonDocumentReader(writtenStd.getDocument("inner")), DecoderContext.builder().build()).getKey());

        final CodecRegistry legacy = CodecRegistries.withUuidRepresentation(MongoDBBase.codecRegistry, UuidRepresentation.JAVA_LEGACY);
        final BsonDocument writtenLegacy = new BsonDocument();
        legacy.get(Document.class).encode(new BsonDocumentWriter(writtenLegacy), new Document("inner", inner), EncoderContext.builder().build());
        assertEquals(new BsonBinary(key, UuidRepresentation.JAVA_LEGACY), writtenLegacy.getDocument("inner").get("key"));
        assertEquals(key,
                legacy.get(UuidHolder.class).decode(new BsonDocumentReader(writtenLegacy.getDocument("inner")), DecoderContext.builder().build()).getKey());

        assertSame(legacy.get(UuidHolder.class), legacy.get(UuidHolder.class));
        assertSame(MongoDBBase.codecRegistry.get(UuidHolder.class), MongoDBBase.codecRegistry.get(UuidHolder.class));

        final BsonDocumentReader reader = new BsonDocumentReader(new BsonDocument("v", new BsonBinary(key, UuidRepresentation.STANDARD)));
        reader.readStartDocument();
        reader.readName();
        assertEquals(key, standard.get(Object.class).decode(reader, DecoderContext.builder().build()));

        final OverridableUuidRepresentationCodec<?> codec = (OverridableUuidRepresentationCodec<?>) (Object) new MongoDBBase.GeneralCodec<>(UuidHolder.class);
        assertSame(codec, codec.withUuidRepresentation(UuidRepresentation.UNSPECIFIED));
        final Codec<?> standardCodec = codec.withUuidRepresentation(UuidRepresentation.STANDARD);
        assertTrue(standardCodec != codec);
        assertEquals(UuidHolder.class, standardCodec.getEncoderClass());
    }

    @Test
    void generalCodecWithUuidRepresentationPropagatesToArraysAndObjects() {
        final UUID id = UUID.fromString("12345678-1234-5678-9abc-def012345678");
        final CodecRegistry standardRegistry = CodecRegistries.withUuidRepresentation(MongoDBBase.codecRegistry, UuidRepresentation.STANDARD);

        final Codec<UUID[]> arrayCodec = standardRegistry.get(UUID[].class);
        final BsonDocument encodedArray = MongoDBBaseTestFixtures.encodeField(arrayCodec, new UUID[] { id });
        assertEquals(1, encodedArray.getArray("v").size());
        assertEquals(BsonBinarySubType.UUID_STANDARD.getValue(), encodedArray.getArray("v").get(0).asBinary().getType());
        assertArrayEquals(new UUID[] { id }, MongoDBBaseTestFixtures.decodeField(arrayCodec, encodedArray));

        final Codec<Object> objectCodec = new MongoDBBase.GeneralCodec<>(Object.class).withUuidRepresentation(UuidRepresentation.STANDARD);
        final BsonDocument encodedObj = MongoDBBaseTestFixtures.encodeField(objectCodec, id);
        assertEquals(BsonBinarySubType.UUID_STANDARD.getValue(), encodedObj.getBinary("v").getType());
    }

    @Test
    void generalCodecUsesCallingRegistryForNestedValues() {
        final Codec<Color> lowerCase = new Codec<>() {
            @Override
            public void encode(final BsonWriter writer, final Color value, final EncoderContext encoderContext) {
                writer.writeString(value.name().toLowerCase());
            }

            @Override
            public Color decode(final BsonReader reader, final DecoderContext decoderContext) {
                return Color.valueOf(reader.readString().toUpperCase());
            }

            @Override
            public Class<Color> getEncoderClass() {
                return Color.class;
            }
        };
        final CodecRegistry registry = CodecRegistries.fromRegistries(CodecRegistries.fromCodecs(lowerCase), MongoDBBase.codecRegistry);
        final ColorHolder holder = new ColorHolder();
        holder.setColor(Color.GREEN);
        final BsonDocument written = new BsonDocument();

        registry.get(Document.class).encode(new BsonDocumentWriter(written), new Document("holder", holder), EncoderContext.builder().build());

        assertEquals(new BsonString("green"), written.getDocument("holder").get("color"));
    }

    @Test
    void codeWithScopeSubclassScopeUsesTheCodecsRegistry() {
        final Codec<Document> documentCodec = MongoDBBase.codecRegistry.get(Document.class);
        final BsonDocument written = new BsonDocument();
        documentCodec.encode(new BsonDocumentWriter(written),
                new Document("f", new MyCodeWithScope("f()", new Document("n", new BigInteger("12345678901234567890")))), EncoderContext.builder().build());

        final CodecRegistry standard = CodecRegistries.withUuidRepresentation(MongoDBBase.codecRegistry, UuidRepresentation.STANDARD);
        final UUID uuid = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");
        final Codec<MyCodeWithScope> cwsCodec = standard.get(MyCodeWithScope.class);
        final BsonDocument withUuid = new BsonDocument();
        final BsonDocumentWriter writer = new BsonDocumentWriter(withUuid);
        writer.writeStartDocument();
        writer.writeName("f");
        cwsCodec.encode(writer, new MyCodeWithScope("g()", new Document("u", uuid)), EncoderContext.builder().build());
        writer.writeEndDocument();

        final BsonDocumentReader reader = new BsonDocumentReader(withUuid);
        reader.readStartDocument();
        reader.readName();
        final MyCodeWithScope read = cwsCodec.decode(reader, DecoderContext.builder().build());

        assertAll(() -> assertEquals(new BsonString("12345678901234567890"), written.get("f").asJavaScriptWithScope().getScope().get("n")),
                () -> assertEquals(BsonBinarySubType.UUID_STANDARD.getValue(),
                        ((BsonBinary) withUuid.get("f").asJavaScriptWithScope().getScope().get("u")).getType()),
                () -> assertInstanceOf(MyCodeWithScope.class, read), () -> assertEquals(uuid, read.getScope().get("u")));
    }

    // ---- Empty wrappers, abstract record components, Pattern, ByteBuffer & GregorianCalendar ----

    @Test
    void emptyValueWrappersAreStoredAsBsonNullAndReadBackEmpty() {
        final WrapperEntity entity = new WrapperEntity();
        entity.setOpt(u.Optional.empty());
        entity.setJdkOpt(Optional.empty());
        entity.setNullable(u.Nullable.empty());
        entity.setOptInt(u.OptionalInt.empty());
        entity.setJdkOptLong(OptionalLong.empty());
        entity.setHolder(Holder.of(null));
        entity.setPresent(u.Optional.of("p"));

        assertAll(() -> assertEquals(BsonNull.VALUE, encodeDoc(new Document("v", u.Optional.empty())).get("v")),
                () -> assertEquals(BsonNull.VALUE, encodeDoc(new Document("v", Optional.empty())).get("v")),
                () -> assertEquals(BsonNull.VALUE, encodeDoc(new Document("v", u.Nullable.empty())).get("v")),
                () -> assertEquals(BsonNull.VALUE, encodeDoc(new Document("v", u.OptionalInt.empty())).get("v")),
                () -> assertEquals(BsonNull.VALUE, encodeDoc(new Document("v", OptionalLong.empty())).get("v")),
                () -> assertEquals(BsonNull.VALUE, encodeDoc(new Document("v", Holder.of(null))).get("v")),
                () -> assertEquals(BsonNull.VALUE, encodeDoc(new Document("m", new Document("e", u.Optional.empty()))).getDocument("m").get("e")),
                () -> assertEquals(new BsonArray(Arrays.asList(new BsonString("x"), BsonNull.VALUE)),
                        encodeDoc(new Document("l", Arrays.asList("x", u.Optional.empty()))).get("l")),
                () -> assertEquals(new BsonString("p"), encodeDoc(new Document("v", u.Optional.of("p"))).get("v")), () -> {
                    final BsonDocument stored = encodeDoc(MongoDBBase.toDocument(entity));
                    final WrapperEntity read = MongoDBBase.toEntity(decodeDoc(stored), WrapperEntity.class);

                    assertAll(() -> assertEquals(BsonNull.VALUE, stored.get("opt")), () -> assertEquals(BsonNull.VALUE, stored.get("holder")),
                            () -> assertFalse(read.getOpt().isPresent()), () -> assertFalse(read.getJdkOpt().isPresent()),
                            () -> assertFalse(read.getNullable().isPresent()), () -> assertFalse(read.getOptInt().isPresent()),
                            () -> assertFalse(read.getJdkOptLong().isPresent()), () -> assertNull(read.getHolder().value()),
                            () -> assertEquals(u.Optional.of("p"), read.getPresent()));
                });
    }

    @SuppressWarnings("unchecked")
    @Test
    void emptyWrappersOfEveryKindAndPositionAreStoredAsBsonNull() {
        final WrapperPositions entity = new WrapperPositions();
        entity.setNullOfNull(u.Nullable.of((String) null));
        entity.setOptBool(u.OptionalBoolean.empty());
        entity.setOptDouble(u.OptionalDouble.empty());
        entity.setJdkOptInt(OptionalInt.empty());
        entity.setJdkOptDouble(OptionalDouble.empty());
        entity.setArray(new u.Optional[] { u.Optional.empty(), u.Optional.of("a") });
        entity.setList(Arrays.asList(u.Optional.empty(), u.Optional.of("a")));
        final Map<String, u.Optional<String>> map = new LinkedHashMap<>();
        map.put("e", u.Optional.empty());
        map.put("p", u.Optional.of("a"));
        entity.setMap(map);
        final Map<String, u.Optional<String>> expectedMap = new LinkedHashMap<>();
        expectedMap.put("e", null);
        expectedMap.put("p", u.Optional.of("a"));
        final BsonArray storedElements = new BsonArray(Arrays.asList(BsonNull.VALUE, new BsonString("a")));

        final BsonDocument stored = encodeDoc(MongoDBBase.toDocument(entity));
        final WrapperPositions read = MongoDBBase.toEntity(decodeDoc(stored), WrapperPositions.class);

        assertAll(() -> assertEquals(BsonNull.VALUE, stored.get("nullOfNull")), () -> assertEquals(BsonNull.VALUE, stored.get("optBool")),
                () -> assertEquals(BsonNull.VALUE, stored.get("optDouble")), () -> assertEquals(BsonNull.VALUE, stored.get("jdkOptInt")),
                () -> assertEquals(BsonNull.VALUE, stored.get("jdkOptDouble")), () -> assertEquals(storedElements, stored.get("array")),
                () -> assertEquals(storedElements, stored.get("list")),
                () -> assertEquals(new BsonDocument("e", BsonNull.VALUE).append("p", new BsonString("a")), stored.get("map")),
                () -> assertFalse(read.getNullOfNull().isPresent()), () -> assertFalse(read.getOptBool().isPresent()),
                () -> assertFalse(read.getOptDouble().isPresent()), () -> assertFalse(read.getJdkOptInt().isPresent()),
                () -> assertFalse(read.getJdkOptDouble().isPresent()),
                () -> assertEquals(Arrays.asList(null, u.Optional.of("a")), Arrays.asList(read.getArray())),
                () -> assertEquals(Arrays.asList(null, u.Optional.of("a")), read.getList()), () -> assertEquals(expectedMap, read.getMap()));
    }

    @Test
    void generalCodecHandlesEmptyWrappersAndRawBsonValuesViaJsonWriter() {
        final Codec<Object> objectCodec = MongoDBBase.codecRegistry.get(Object.class);
        assertNotNull(objectCodec);

        final BsonBinary original = new BsonBinary(new byte[] { 9, 8, 7 });
        final StringWriter sw = new StringWriter();
        try (JsonWriter writer = new JsonWriter(sw)) {
            writer.writeStartDocument();
            writer.writeName("v");
            objectCodec.encode(writer, original, EncoderContext.builder().build());
            writer.writeName("n");
            objectCodec.encode(writer, Optional.empty(), EncoderContext.builder().build());
            writer.writeEndDocument();
        }

        final BsonDocument parsed = BsonDocument.parse(sw.toString());
        assertArrayEquals(new byte[] { 9, 8, 7 }, parsed.getBinary("v").getData());
        assertEquals(BsonNull.VALUE, parsed.get("n"));
    }

    @Test
    void recordComponentsOfAbstractDeclaredTypesAreStoredByTheirValues() {
        final Date day = new Date(1_700_000_000_123L);
        final Map<String, Object> attrs = new LinkedHashMap<>();
        attrs.put("n", 1);
        attrs.put("d", day);
        attrs.put("m", new Document("k", 2));
        final ValueRecord rec = new ValueRecord("r", 5, 11L, attrs, Arrays.asList(1, "a", true));
        final RecordHolder holder = new RecordHolder();
        holder.setRec(rec);

        final BsonDocument stored = encodeDoc(MongoDBBase.toDocument(holder)).getDocument("rec");

        assertAll(() -> assertEquals(new BsonString("r"), stored.get("name")), () -> assertEquals(new BsonInt32(5), stored.get("payload")),
                () -> assertEquals(new BsonInt64(11L), stored.get("num")),
                () -> assertEquals(new BsonDocument("n", new BsonInt32(1)).append("d", new BsonDateTime(day.getTime()))
                        .append("m", new BsonDocument("k", new BsonInt32(2))), stored.get("attrs")),
                () -> assertEquals(new BsonArray(Arrays.asList(new BsonInt32(1), new BsonString("a"), BsonBoolean.TRUE)), stored.get("items")),
                () -> assertEquals(rec, MongoDBBase.toEntity(decodeDoc(encodeDoc(MongoDBBase.toDocument(holder))), RecordHolder.class).getRec()));
    }

    @Test
    void codecOfAnAbstractTypeEncodesValueWithCodecOfItsOwnClass() {
        final BsonDocument out = new BsonDocument();
        final BsonDocumentWriter writer = new BsonDocumentWriter(out);
        writer.writeStartDocument();
        writer.writeName("o");
        MongoDBBase.codecRegistry.get(Object.class).encode(writer, new Document("k", 1), EncoderContext.builder().build());
        writer.writeName("n");
        MongoDBBase.codecRegistry.get(Number.class).encode(writer, 2.5, EncoderContext.builder().build());
        writer.writeName("s");
        MongoDBBase.codecRegistry.get(Object.class).encode(writer, "text", EncoderContext.builder().build());
        writer.writeEndDocument();

        assertAll(() -> assertEquals(new BsonDocument("k", new BsonInt32(1)), out.get("o")), () -> assertEquals(2.5, out.getDouble("n").getValue()),
                () -> assertEquals(new BsonString("text"), out.get("s")),
                () -> assertInstanceOf(MongoDBBase.GeneralCodec.class, MongoDBBase.codecRegistry.get(Object.class)));
    }

    @Test
    void valueOfAnotherClassUsesCodecOfItsClassFromCallingRegistry() {
        final NameBean bean = new NameBean();
        bean.setName("n");
        final UUID uuid = new UUID(0, 1);
        final CodecRegistry plain = MongoDBBase.codecRegistry;
        final CodecRegistry standard = CodecRegistries.withUuidRepresentation(MongoDBBase.codecRegistry, UuidRepresentation.STANDARD);
        final ObjectRecordHolder arrayHolder = new ObjectRecordHolder();
        arrayHolder.setRecs(new ObjectRecord[] { new ObjectRecord(11) });
        final Map<String, Object> attrs = new LinkedHashMap<>();
        attrs.put("a", null);
        attrs.put("b", u.Optional.empty());
        final RecordHolder containers = new RecordHolder();
        containers.setRec(new ValueRecord("r", null, null, attrs, Arrays.asList(1, null, u.Optional.empty())));

        assertAll(() -> assertEquals(new BsonDocument("name", new BsonString("n")), storedComponent(bean, plain)),
                () -> assertEquals(new BsonArray(Arrays.asList(new BsonInt32(1), new BsonInt32(2))), storedComponent(new int[] { 1, 2 }, plain)),
                () -> assertEquals(new BsonBinary(new byte[] { 7 }), storedComponent(ByteBuffer.wrap(new byte[] { 7 }), plain)),
                () -> assertEquals(new BsonString("10"), storedComponent(BigInteger.TEN, plain)),
                () -> assertEquals(BsonNull.VALUE, storedComponent(u.Optional.empty(), plain)),
                () -> assertEquals(new BsonBinary(uuid, UuidRepresentation.STANDARD), storedComponent(uuid, standard)),
                () -> assertThrows(CodecConfigurationException.class, () -> storedComponent(uuid, plain)),
                () -> assertEquals(new BsonArray(Arrays.asList(new BsonDocument("value", new BsonInt32(11)))),
                        encodeDoc(MongoDBBase.toDocument(arrayHolder)).get("recs")),
                () -> assertEquals(new BsonDocument("a", BsonNull.VALUE).append("b", BsonNull.VALUE),
                        encodeDoc(MongoDBBase.toDocument(containers)).getDocument("rec").get("attrs")),
                () -> assertEquals(new BsonArray(Arrays.asList(new BsonInt32(1), BsonNull.VALUE, BsonNull.VALUE)),
                        encodeDoc(MongoDBBase.toDocument(containers)).getDocument("rec").get("items")));
    }

    @Test
    @SuppressWarnings("unchecked")
    void patternValuesArraysAndRowsReadBackFromDriverRegularExpression() {
        final Pattern pattern = Pattern.compile("a+b", Pattern.CASE_INSENSITIVE | Pattern.MULTILINE);
        final String expected = describe(pattern);
        final PatternEntity entity = new PatternEntity();
        entity.setPattern(pattern);
        entity.setPatterns(Arrays.asList(pattern));
        final Map<String, Pattern> byName = new LinkedHashMap<>();
        byName.put("k", pattern);
        entity.setByName(byName);
        entity.setRec(new PatternRecord(pattern));
        final Document stored = decodeDoc(encodeDoc(MongoDBBase.toDocument(entity)));

        final PatternArrayHolder holder = new PatternArrayHolder();
        holder.setPatterns(new Pattern[] { Pattern.compile("x", Pattern.MULTILINE) });
        final MongoIterable<Document> rows = mock(MongoIterable.class);
        MongoIterableStubs.stubRows(rows, Arrays.asList(new Document("_id", 1).append("p", new BsonRegularExpression("a", "i")),
                new Document("_id", 2).append("p", new BsonRegularExpression("b", "m"))));

        final Pattern[] readArray = MongoDBBase.toEntity(decodeDoc(encodeDoc(MongoDBBase.toDocument(holder))), PatternArrayHolder.class).getPatterns();
        final List<Pattern> patterns = MongoDBBase.toList(rows, Pattern.class);

        assertAll(() -> assertEquals(BsonRegularExpression.class, stored.get("pattern").getClass()),
                () -> assertEquals(expected, describe(MongoDBBase.toEntity(stored, PatternEntity.class).getPattern())),
                () -> assertEquals(expected, describe(MongoDBBase.toEntity(stored, PatternEntity.class).getPatterns().get(0))),
                () -> assertEquals(expected, describe(MongoDBBase.toEntity(stored, PatternEntity.class).getByName().get("k"))),
                () -> assertEquals(expected, describe(MongoDBBase.toEntity(stored, PatternEntity.class).getRec().p())),
                () -> assertEquals(expected, describe(MongoDBBase.convertBsonValue(stored.get("pattern"), Pattern.class))),
                () -> assertEquals(expected, describe(MongoDBBase.readRow(new Document("_id", 1).append("p", stored.get("pattern")), Pattern.class))),
                () -> assertEquals(stored.get("pattern"), MongoDBBase.convertBsonValue(stored.get("pattern"), Object.class)),
                () -> assertEquals("x/" + Pattern.MULTILINE, describe(readArray[0])),
                () -> assertEquals("a/" + Pattern.CASE_INSENSITIVE, describe(patterns.get(0))),
                () -> assertEquals("b/" + Pattern.MULTILINE, describe(patterns.get(1))));
    }

    @Test
    void valueTypesWithBeanAccessorsByteBufferAndGregorianCalendarRoundTrip() {
        final GregorianCalendar calendar = new GregorianCalendar();
        calendar.setTimeInMillis(1700000000000L);
        final Document source = new Document("buffer", ByteBuffer.wrap(new byte[] { 1, 2, 3 })).append("calendar", calendar);
        final BsonDocument written = encodeDoc(source);

        assertEquals(new BsonBinary(new byte[] { 1, 2, 3 }), written.get("buffer"));
        assertTrue(written.get("calendar").isString(), written.toJson());

        final Document read = decodeDoc(written);
        final ValueTypeEntity entity = MongoDBBase.toEntity(read, ValueTypeEntity.class);
        assertEquals(ByteBuffer.wrap(new byte[] { 1, 2, 3 }), entity.getBuffer());
        assertEquals(1700000000000L, entity.getCalendar().getTimeInMillis());

        final BsonDocumentReader calReader = new BsonDocumentReader(new BsonDocument("calendar", written.get("calendar")));
        calReader.readStartDocument();
        calReader.readName();
        assertEquals(1700000000000L,
                MongoDBBase.codecRegistry.get(GregorianCalendar.class).decode(calReader, DecoderContext.builder().build()).getTimeInMillis());

        final ByteBuffer readOnly = ByteBuffer.wrap(new byte[] { 4, 5 }).asReadOnlyBuffer();
        final ByteBuffer direct = ByteBuffer.allocateDirect(2);
        direct.put((byte) 6).put((byte) 7).flip();
        final ByteBuffer advanced = ByteBuffer.wrap(new byte[] { 1, 2, 3, 4 });
        advanced.position(2);
        final BsonDocument bufWritten = encodeDoc(new Document("readOnly", readOnly).append("direct", direct).append("advanced", advanced));

        assertEquals(new BsonBinary(new byte[] { 4, 5 }), bufWritten.get("readOnly"));
        assertEquals(new BsonBinary(new byte[] { 6, 7 }), bufWritten.get("direct"));
        assertEquals(new BsonBinary(new byte[] { 3, 4 }), bufWritten.get("advanced"));
        assertEquals(2, advanced.position());
        assertEquals(0, direct.position());

        final BsonDocumentReader bufReader = new BsonDocumentReader(new BsonDocument("v", new BsonBinary(new byte[] { 9, 8 })));
        bufReader.readStartDocument();
        bufReader.readName();
        assertEquals(ByteBuffer.wrap(new byte[] { 9, 8 }), MongoDBBase.codecRegistry.get(ByteBuffer.class).decode(bufReader, DecoderContext.builder().build()));
    }

    // ---- Arrays as BSON arrays, custom codecs & legacy JSON array text ----

    @Test
    void arraysAreWrittenAsBsonArraysLikeSameElementsOfAList() {
        final ArrayInner inner = new ArrayInner();
        inner.setName("i");
        inner.setTags(new String[] { "x" });
        inner.setBufs(new ByteBuffer[] { ByteBuffer.wrap(new byte[] { 5, 6 }) });
        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("k", 1);
        final Date date = new Date(1700000000000L);

        final Object[][] cases = { { new String[] { "a", "b, c" }, Arrays.asList("a", "b, c") },
                { new Object[] { "x", 1, 2L, 1.5, true, null, new Object[] { "y" }, map },
                        Arrays.asList("x", 1, 2L, 1.5, true, null, Arrays.asList("y"), map) },
                { new CharSequence[] { "n" }, Arrays.asList("n") }, { new Integer[] { 1, null, 3 }, Arrays.asList(1, null, 3) },
                { new int[] { 1, 2 }, Arrays.asList(1, 2) }, { new long[] { 1L, 5000000000L }, Arrays.asList(1L, 5000000000L) },
                { new double[] { 1.5, 2 }, Arrays.asList(1.5, 2.0) }, { new float[] { 1.5f }, Arrays.asList(1.5f) },
                { new short[] { 3 }, Arrays.asList((short) 3) }, { new Byte[] { 1, 2 }, Arrays.asList((byte) 1, (byte) 2) },
                { new boolean[] { true, false }, Arrays.asList(true, false) }, { new char[] { 'a', 'b' }, Arrays.asList('a', 'b') },
                { new Character[] { 'c' }, Arrays.asList('c') },
                { new ByteBuffer[] { ByteBuffer.wrap(new byte[] { 1, 2, 3 }), null }, Arrays.asList(ByteBuffer.wrap(new byte[] { 1, 2, 3 }), null) },
                { new byte[][] { { 9 }, { 8, 7 } }, Arrays.asList(new byte[] { 9 }, new byte[] { 8, 7 }) },
                { new ArrayInner[] { inner }, Arrays.asList(inner) }, { new Map[] { map }, Arrays.asList(map) },
                { new Document[] { new Document("d", 1) }, Arrays.asList(new Document("d", 1)) },
                { new String[][] { { "p" }, { "q", "r" } }, Arrays.asList(Arrays.asList("p"), Arrays.asList("q", "r")) },
                { new int[][] { { 1 }, { 2, 3 } }, Arrays.asList(Arrays.asList(1), Arrays.asList(2, 3)) },
                { new TimeUnit[] { TimeUnit.SECONDS }, Arrays.asList(TimeUnit.SECONDS) }, { new Date[] { date }, Arrays.asList(date) },
                { new BigDecimal[] { new BigDecimal("1.25") }, Arrays.asList(new BigDecimal("1.25")) },
                { new LocalDate[] { LocalDate.of(2024, 1, 2) }, Arrays.asList(LocalDate.of(2024, 1, 2)) }, { new String[0], new ArrayList<>() } };

        final java.util.stream.Stream<Executable> sameAsList = Arrays.stream(cases).map(c -> () -> {
            final BsonValue written = encodeFieldValue(MongoDBBase.codecRegistry, c[0]);
            final String label = c[0].getClass().getSimpleName();
            assertTrue(written.isArray(), label + ": " + written);
            assertEquals(encodeFieldValue(MongoDBBase.codecRegistry, c[1]), written, label);
        });

        final java.util.stream.Stream<Executable> shapes = java.util.stream.Stream.of(
                () -> assertEquals(BsonDocument.parse("{v: ['a', 'b, c']}").get("v"),
                        encodeFieldValue(MongoDBBase.codecRegistry, new String[] { "a", "b, c" })),
                () -> assertEquals(new BsonArray(Arrays.asList(new BsonInt32(1), new BsonInt32(2))),
                        encodeFieldValue(MongoDBBase.codecRegistry, new int[] { 1, 2 })),
                () -> assertEquals(new BsonArray(Arrays.asList(new BsonInt64(5000000000L))),
                        encodeFieldValue(MongoDBBase.codecRegistry, new long[] { 5000000000L })),
                () -> assertEquals(new BsonArray(Arrays.asList(new BsonString("a"), new BsonString("b"))),
                        encodeFieldValue(MongoDBBase.codecRegistry, new char[] { 'a', 'b' })),
                () -> assertEquals(new BsonArray(Arrays.asList(new BsonBinary(new byte[] { 1, 2, 3 }), BsonNull.VALUE)),
                        encodeFieldValue(MongoDBBase.codecRegistry, new ByteBuffer[] { ByteBuffer.wrap(new byte[] { 1, 2, 3 }), null })),
                () -> assertEquals(BsonDocument.parse("{v: [{name: 'i', tags: ['x'], bufs: [BinData(0, 'BQY=')]}]}").get("v"),
                        encodeFieldValue(MongoDBBase.codecRegistry, new ArrayInner[] { inner })),
                () -> assertEquals(new BsonBinary(new byte[] { 1, 2 }), encodeFieldValue(MongoDBBase.codecRegistry, new byte[] { 1, 2 })));

        assertAll(java.util.stream.Stream.concat(sameAsList, shapes));
    }

    @Test
    void arraysRoundTripIntoTheirDeclaredPropertyTypes() {
        final ArrayInner inner = new ArrayInner();
        inner.setName("i");
        inner.setTags(new String[] { "x", "y" });
        inner.setBufs(new ByteBuffer[] { ByteBuffer.wrap(new byte[] { 5, 6 }) });

        final ArrayEntity source = new ArrayEntity();
        source.setTags(new String[] { "a", "b, c" });
        source.setObjs(new Object[] { "x", 1, 2L, 1.5, true, null });
        source.setBoxedInts(new Integer[] { 1, null, 3 });
        source.setInts(new int[] { 1, 2 });
        source.setLongs(new long[] { 1L, 5000000000L });
        source.setDoubles(new double[] { 1.5, 2 });
        source.setFloats(new float[] { 1.5f });
        source.setShorts(new short[] { 3 });
        source.setBytes(new byte[] { 1, 2 });
        source.setBoxedBytes(new Byte[] { 4 });
        source.setBools(new boolean[] { true, false });
        source.setChars(new char[] { 'a', 'b' });
        source.setBoxedChars(new Character[] { 'c' });
        source.setBufs(new ByteBuffer[] { ByteBuffer.wrap(new byte[] { 1, 2, 3 }), null });
        source.setChunks(new byte[][] { { 9 }, { 8, 7 } });
        source.setInners(new ArrayInner[] { inner });
        source.setNested(new String[][] { { "p" }, { "q", "r" } });
        source.setNestedInts(new int[][] { { 1 }, { 2, 3 } });
        source.setRows(Arrays.asList(new String[] { "r1" }, new String[] { "r2", "r3" }));
        source.setByKey(new LinkedHashMap<>(Collections.singletonMap("k", new String[] { "v" })));
        source.setIntRows(Arrays.asList(new int[] { 4 }, new int[] { 5, 6 }));
        source.setInner(inner);
        source.setRec(new ArrayRecord("r", new String[] { "t" }, new int[] { 7 }, new ByteBuffer[] { ByteBuffer.wrap(new byte[] { 8 }) }));

        final Document stored = MongoDBBaseTestFixtures.roundTripDocument(MongoDBBase.toDocument(source));
        final ArrayEntity back = MongoDBBase.toEntity(stored, ArrayEntity.class);
        final ArrayRecord rec = MongoDBBase.toEntity((Document) stored.get("rec"), ArrayRecord.class);

        final java.util.stream.Stream<Executable> storedAsArrays = java.util.stream.Stream
                .of("tags", "objs", "boxedInts", "ints", "longs", "doubles", "floats", "shorts", "boxedBytes", "bools", "chars", "boxedChars", "bufs", "chunks",
                        "inners", "nested", "nestedInts")
                .map(prop -> () -> assertInstanceOf(List.class, stored.get(prop), prop + ": " + stored.get(prop)));

        final java.util.stream.Stream<Executable> values = java.util.stream.Stream.of(() -> assertArrayEquals(new String[] { "a", "b, c" }, back.getTags()),
                () -> assertArrayEquals(new Object[] { "x", 1, 2L, 1.5, true, null }, back.getObjs()),
                () -> assertArrayEquals(new Integer[] { 1, null, 3 }, back.getBoxedInts()), () -> assertArrayEquals(new int[] { 1, 2 }, back.getInts()),
                () -> assertArrayEquals(new long[] { 1L, 5000000000L }, back.getLongs()), () -> assertArrayEquals(new double[] { 1.5, 2 }, back.getDoubles()),
                () -> assertArrayEquals(new float[] { 1.5f }, back.getFloats()), () -> assertArrayEquals(new short[] { 3 }, back.getShorts()),
                () -> assertArrayEquals(new byte[] { 1, 2 }, back.getBytes()), () -> assertArrayEquals(new Byte[] { 4 }, back.getBoxedBytes()),
                () -> assertArrayEquals(new boolean[] { true, false }, back.getBools()), () -> assertArrayEquals(new char[] { 'a', 'b' }, back.getChars()),
                () -> assertArrayEquals(new Character[] { 'c' }, back.getBoxedChars()),
                () -> assertArrayEquals(new ByteBuffer[] { ByteBuffer.wrap(new byte[] { 1, 2, 3 }), null }, back.getBufs()),
                () -> assertArrayEquals(new byte[][] { { 9 }, { 8, 7 } }, back.getChunks()),
                () -> assertArrayEquals(new String[] { "x", "y" }, back.getInners()[0].getTags()),
                () -> assertArrayEquals(new ByteBuffer[] { ByteBuffer.wrap(new byte[] { 5, 6 }) }, back.getInners()[0].getBufs()),
                () -> assertArrayEquals(new String[][] { { "p" }, { "q", "r" } }, back.getNested()),
                () -> assertArrayEquals(new int[][] { { 1 }, { 2, 3 } }, back.getNestedInts()),
                () -> assertArrayEquals(new String[] { "r2", "r3" }, back.getRows().get(1)),
                () -> assertArrayEquals(new String[] { "v" }, back.getByKey().get("k")), () -> assertArrayEquals(new int[] { 5, 6 }, back.getIntRows().get(1)),
                () -> assertArrayEquals(new ByteBuffer[] { ByteBuffer.wrap(new byte[] { 5, 6 }) }, back.getInner().getBufs()),
                () -> assertArrayEquals(new String[] { "t" }, back.getRec().tags()), () -> assertArrayEquals(new int[] { 7 }, back.getRec().nums()),
                () -> assertArrayEquals(new ByteBuffer[] { ByteBuffer.wrap(new byte[] { 8 }) }, back.getRec().bufs()),
                () -> assertArrayEquals(new ByteBuffer[] { ByteBuffer.wrap(new byte[] { 8 }) }, rec.bufs()),
                () -> assertArrayEquals(new int[] { 7 }, rec.nums()));

        assertAll(java.util.stream.Stream.concat(storedAsArrays, values));
    }

    @Test
    void legacyArrayTextStillReadsInEveryShape() {
        final Document legacy = new Document("tags", "[\"a\", \"b, c\"]").append("objs", "[\"x\", 1]")
                .append("ints", "[1, 2]")
                .append("longs", "[1, 5000000000]")
                .append("chars", "['a', 'b']")
                .append("chunks", "[[9], [8, 7]]")
                .append("nested", "[[\"p\"], [\"q\", \"r\"]]")
                .append("rows", Arrays.asList("[\"r1\"]", "[\"r2\", \"r3\"]"))
                .append("byKey", new Document("k", "[\"v\"]"))
                .append("inners", "[{\"name\": \"i\", \"tags\": [\"x\", \"y\"]}]")
                .append("inner", new Document("name", "i").append("tags", "[\"x\", \"y\"]"))
                .append("rec", new Document("name", "r").append("tags", "[\"t\"]").append("nums", "[7]"));
        final ArrayEntity back = MongoDBBase.toEntity(legacy, ArrayEntity.class);

        assertAll(() -> assertArrayEquals(new String[] { "a", "b, c" }, back.getTags()), () -> assertArrayEquals(new Object[] { "x", 1 }, back.getObjs()),
                () -> assertArrayEquals(new int[] { 1, 2 }, back.getInts()), () -> assertArrayEquals(new long[] { 1L, 5000000000L }, back.getLongs()),
                () -> assertArrayEquals(new char[] { 'a', 'b' }, back.getChars()), () -> assertArrayEquals(new byte[][] { { 9 }, { 8, 7 } }, back.getChunks()),
                () -> assertArrayEquals(new String[][] { { "p" }, { "q", "r" } }, back.getNested()),
                () -> assertArrayEquals(new String[] { "r2", "r3" }, back.getRows().get(1)),
                () -> assertArrayEquals(new String[] { "v" }, back.getByKey().get("k")),
                () -> assertArrayEquals(new String[] { "x", "y" }, back.getInners()[0].getTags()),
                () -> assertArrayEquals(new String[] { "x", "y" }, back.getInner().getTags()),
                () -> assertArrayEquals(new String[] { "t" }, back.getRec().tags()), () -> assertArrayEquals(new int[] { 7 }, back.getRec().nums()),
                () -> assertArrayEquals(new String[] { "a", "b" }, decode(String[].class, new BsonString("[\"a\", \"b\"]"))));
    }

    @Test
    void filtersAndUpdatesSendArrayValuesAsBsonArraysAndFollowUuidRepresentation() {
        final CodecRegistry registry = MongoDBBase.codecRegistry;
        final BsonDocument rawUpdate = encodeDoc(new Document("$set", new Document("tags", new String[] { "a" })));
        final BsonDocument legacyMap = new BsonDocument();
        final BasicBSONObject bsonObject = new BasicBSONObject("tags", new String[] { "a" });
        registry.get(BasicBSONObject.class).encode(new BsonDocumentWriter(legacyMap), bsonObject, EncoderContext.builder().build());

        final CodecRegistry standard = CodecRegistries.withUuidRepresentation(MongoDBBase.codecRegistry, UuidRepresentation.STANDARD);
        final UUID key = UUID.fromString("01234567-89ab-cdef-0123-456789abcdef");

        assertAll(
                () -> assertEquals(BsonDocument.parse("{tags: ['a', 'b']}"),
                        Filters.eq("tags", new String[] { "a", "b" }).toBsonDocument(Document.class, registry)),
                () -> assertEquals(BsonDocument.parse("{scores: {$in: [[1, 2]]}}"),
                        Filters.in("scores", (Object) new int[] { 1, 2 }).toBsonDocument(Document.class, registry)),
                () -> assertEquals(BsonDocument.parse("{$set: {tags: ['a']}}"),
                        Updates.set("tags", new String[] { "a" }).toBsonDocument(Document.class, registry)),
                () -> assertEquals(BsonDocument.parse("{$set: {tags: ['a']}}"), rawUpdate), () -> assertEquals(BsonDocument.parse("{tags: ['a']}"), legacyMap),
                () -> assertEquals(new BsonArray(Arrays.asList(new BsonBinary(key, UuidRepresentation.STANDARD))),
                        encodeFieldValue(standard, new UUID[] { key })),
                () -> assertEquals(encodeFieldValue(standard, Arrays.asList(key)), encodeFieldValue(standard, new UUID[] { key })),
                () -> assertThrows(CodecConfigurationException.class, () -> encodeFieldValue(MongoDBBase.codecRegistry, new UUID[] { key })),
                () -> assertThrows(CodecConfigurationException.class, () -> encodeFieldValue(MongoDBBase.codecRegistry, Arrays.asList(key))));
    }

    @Test
    void primitiveArrayUsesSameCustomCodecAsBoxedArrayAndList() {
        final Codec<Integer> custom = new Codec<>() {
            @Override
            public Class<Integer> getEncoderClass() {
                return Integer.class;
            }

            @Override
            public void encode(final BsonWriter writer, final Integer value, final EncoderContext context) {
                writer.writeString("val" + value);
            }

            @Override
            public Integer decode(final BsonReader reader, final DecoderContext context) {
                return Integer.valueOf(reader.readString().substring(3));
            }
        };
        final CodecRegistry registry = CodecRegistries.fromRegistries(CodecRegistries.fromCodecs(custom), MongoDBBase.codecRegistry);
        final Document input = new Document("primitive", new int[] { 3, 4 }).append("boxed", new Integer[] { 3, 4 }).append("list", List.of(3, 4));
        final BsonDocument encoded = input.toBsonDocument(Document.class, registry);
        assertEquals(new BsonArray(List.of(new BsonString("val3"), new BsonString("val4"))), encoded.getArray("primitive"));
        assertEquals(encoded.getArray("list"), encoded.getArray("primitive"));
        assertEquals(encoded.getArray("boxed"), encoded.getArray("primitive"));
    }

    @Test
    void generalCodecEncodesAndDecodesAllPrimitiveAndObjectArrays() {
        final BsonDocument written = new BsonDocument();
        final BsonDocumentWriter writer = new BsonDocumentWriter(written);
        writer.writeStartDocument();
        writer.writeName("bytes");
        new MongoDBBase.GeneralCodec<>(byte[].class).encode(writer, new byte[] { 1, 2 }, null);
        writer.writeName("strs");
        new MongoDBBase.GeneralCodec<>(String[].class).encode(writer, new String[] { "a" }, null);
        writer.writeName("objs");
        new MongoDBBase.GeneralCodec<>(Object[].class).encode(writer, new Object[] { null, new Object[] { 1 } }, null);
        writer.writeEndDocument();

        assertEquals(BsonDocument.parse("{bytes: BinData(0, 'AQI='), strs: ['a'], objs: [null, [1]]}"), written);
        assertArrayEquals(new String[] { "a" }, decode(String[].class, written.get("strs")));
        assertArrayEquals(new byte[] { 1, 2 }, decode(byte[].class, written.get("bytes")));
        assertArrayEquals(new int[] { 1, 2 }, decode(int[].class, BsonDocument.parse("{v: [1, 2]}").get("v")));
        assertArrayEquals(new char[] { 'a', 'b' }, decode(char[].class, BsonDocument.parse("{v: ['a', 'b']}").get("v")));

        final Codec<int[]> intCodec = MongoDBBase.codecRegistry.get(int[].class);
        assertArrayEquals(new int[] { 1, -2, 3 },
                MongoDBBaseTestFixtures.decodeField(intCodec, MongoDBBaseTestFixtures.encodeField(intCodec, new int[] { 1, -2, 3 })));

        final Codec<long[]> longCodec = MongoDBBase.codecRegistry.get(long[].class);
        assertArrayEquals(new long[] { 10L, Long.MAX_VALUE },
                MongoDBBaseTestFixtures.decodeField(longCodec, MongoDBBaseTestFixtures.encodeField(longCodec, new long[] { 10L, Long.MAX_VALUE })));

        final Codec<double[]> doubleCodec = MongoDBBase.codecRegistry.get(double[].class);
        assertArrayEquals(new double[] { 1.5, -2.25 },
                MongoDBBaseTestFixtures.decodeField(doubleCodec, MongoDBBaseTestFixtures.encodeField(doubleCodec, new double[] { 1.5, -2.25 })));

        final Codec<float[]> floatCodec = MongoDBBase.codecRegistry.get(float[].class);
        assertArrayEquals(new float[] { 1.5f, -3.5f },
                MongoDBBaseTestFixtures.decodeField(floatCodec, MongoDBBaseTestFixtures.encodeField(floatCodec, new float[] { 1.5f, -3.5f })));

        final Codec<short[]> shortCodec = MongoDBBase.codecRegistry.get(short[].class);
        assertArrayEquals(new short[] { 7, -8 },
                MongoDBBaseTestFixtures.decodeField(shortCodec, MongoDBBaseTestFixtures.encodeField(shortCodec, new short[] { 7, -8 })));

        final Codec<boolean[]> boolCodec = MongoDBBase.codecRegistry.get(boolean[].class);
        assertArrayEquals(new boolean[] { true, false, true },
                MongoDBBaseTestFixtures.decodeField(boolCodec, MongoDBBaseTestFixtures.encodeField(boolCodec, new boolean[] { true, false, true })));

        final Codec<char[]> charCodec = MongoDBBase.codecRegistry.get(char[].class);
        assertArrayEquals(new char[] { 'a', 'Z' },
                MongoDBBaseTestFixtures.decodeField(charCodec, MongoDBBaseTestFixtures.encodeField(charCodec, new char[] { 'a', 'Z' })));

        final Codec<Object[]> objCodec = MongoDBBase.codecRegistry.get(Object[].class);
        assertArrayEquals(new Object[] { "x", "y", "z" },
                MongoDBBaseTestFixtures.decodeField(objCodec, MongoDBBaseTestFixtures.encodeField(objCodec, new Object[] { "x", "y", "z" })));
        assertArrayEquals(new Object[] { 1, null, "mid", 2L, true },
                MongoDBBaseTestFixtures.decodeField(objCodec, MongoDBBaseTestFixtures.encodeField(objCodec, new Object[] { 1, null, "mid", 2L, true })));
    }

    // ---- BsonValue / BsonContainer codecs & legacy text/document decoding ----

    @Test
    void generalCodecBsonValueClassesRoundTripAndHandleNullsAndSubclasses() {
        final BsonValue withScope = encode(Code.class, new CodeWithScope("f()", new Document("a", 1)));
        assertInstanceOf(BsonJavaScriptWithScope.class, withScope, String.valueOf(withScope));
        assertEquals("f()", withScope.asJavaScriptWithScope().getCode());
        assertEquals(new BsonDocument("a", new BsonInt32(1)), withScope.asJavaScriptWithScope().getScope());
        assertEquals(new CodeWithScope("f()", new Document("a", 1)), decode(CodeWithScope.class, withScope));

        assertAll(() -> assertEquals("f()", encode(Code.class, new Code("f()")).asJavaScript().getCode()), () -> {
            final BsonValue binary = encode(Binary.class, new Binary((byte) 1, new byte[] { 7 }) {
            });
            assertInstanceOf(BsonBinary.class, binary);
            assertEquals(1, binary.asBinary().getType());
            assertArrayEquals(new byte[] { 7 }, binary.asBinary().getData());
        }, () -> assertEquals(new BsonInt64(5), encode(BsonValue.class, new BsonInt64(5))),
                () -> assertEquals(new BsonInt64(5), decode(BsonInt64.class, encode(BsonInt64.class, new BsonInt64(5)))),
                () -> assertEquals(new BsonInt64(3), decode(BsonInt64.class, new BsonInt32(3))),
                () -> assertEquals(new BsonString("s"), decode(BsonString.class, encode(BsonString.class, new BsonString("s")))),
                () -> assertEquals(new BsonDocument("a", new BsonInt32(1)), encode(BsonDocument.class, RawBsonDocument.parse("{a: 1}"))),
                () -> assertEquals(new BsonDocument("a", new BsonInt32(1)), encode(BsonValue.class, RawBsonDocument.parse("{a: 1}"))),
                () -> assertEquals(new BsonInt64(9), decode(BsonValue.class, encode(BsonValue.class, new BsonInt64(9)))),
                () -> assertEquals(new BsonString("x"), decode(BsonValue.class, new BsonString("x"))));

        final BsonValue binaryWritten = encode(Binary.class, new Binary(new byte[] { 1, 2 }));
        assertInstanceOf(BsonBinary.class, binaryWritten);
        final Binary binaryRead = decode(Binary.class, binaryWritten);
        assertArrayEquals(new byte[] { 1, 2 }, binaryRead.getData());
        assertEquals((byte) 0, binaryRead.getType());

        final BsonValue nullWritten = encode(BsonValue.class, BsonNull.VALUE);
        assertSame(BsonNull.VALUE, nullWritten);
        assertAll(() -> assertSame(BsonNull.VALUE, decode(BsonValue.class, nullWritten)),
                () -> assertSame(BsonNull.VALUE, decode(BsonNull.class, BsonNull.VALUE)), () -> assertNull(decode(Object.class, BsonNull.VALUE)),
                () -> assertNull(decode(BsonInt64.class, BsonNull.VALUE)), () -> assertNull(decode(BsonNumber.class, BsonNull.VALUE)),
                () -> assertNull(decode(Code.class, BsonNull.VALUE)));

        final ObjectId id = new ObjectId("0123456789abcdef01234567");
        final List<Object> values = List.of(new BsonInt32(1), new BsonInt64(2), new BsonDouble(1.5), new BsonDecimal128(new Decimal128(3)), new BsonString("s"),
                BsonBoolean.TRUE, new BsonDateTime(1000), new BsonBinary((byte) 4, new byte[] { 1 }), new BsonObjectId(id), new BsonTimestamp(1, 2),
                BsonNull.VALUE, new BsonMinKey(), new BsonMaxKey(), new BsonUndefined(), new BsonSymbol("y"), new BsonJavaScript("x"),
                new BsonJavaScriptWithScope("c", new BsonDocument("a", new BsonInt32(1))), new BsonRegularExpression("a+", "i"), new BsonDbPointer("ns", id),
                new Binary((byte) 0, new byte[] { 2 }), new Code("x"), new CodeWithScope("c", new Document("a", 1)), new Symbol("z"), new MinKey(),
                new MaxKey());

        for (final Object value : values) {
            final Object read = decode(value.getClass(), encode(value.getClass(), value));
            if (value instanceof MinKey || value instanceof MaxKey) {
                assertEquals(value.getClass(), read.getClass(), String.valueOf(value));
            } else {
                assertEquals(value, read, String.valueOf(value));
            }
        }

        assertEquals(new BsonObjectId(id), decode(BsonObjectId.class, new BsonObjectId(id)));
        assertEquals(Integer.valueOf(7), decode(Integer.class, new BsonString("7")));
    }

    @Test
    void generalCodecReadsLegacyBsonValueDocumentsAndRejectsUnreadableText() {
        final ObjectId id = new ObjectId("0123456789abcdef01234567");
        final BsonBinary data = new BsonBinary(new byte[] { 1, 2 });

        assertAll(() -> assertEquals(new BsonInt64(5), decode(BsonInt64.class, new BsonDocument("value", new BsonInt64(5)))),
                () -> assertEquals(new BsonInt64(5), decode(BsonInt64.class, new BsonDocument("value", new BsonInt32(5)))),
                () -> assertEquals(new BsonInt32(5), decode(BsonInt32.class, new BsonDocument("value", new BsonInt32(5)))),
                () -> assertEquals(new BsonString("x"), decode(BsonString.class, new BsonDocument("value", new BsonString("x")))),
                () -> assertEquals(new BsonDouble(1.5), decode(BsonDouble.class, new BsonDocument("value", new BsonDouble(1.5)))),
                () -> assertEquals(BsonBoolean.TRUE, decode(BsonBoolean.class, new BsonDocument("value", BsonBoolean.TRUE))),
                () -> assertEquals(new BsonDecimal128(new Decimal128(5)),
                        decode(BsonDecimal128.class, new BsonDocument("value", new BsonDecimal128(new Decimal128(5))))),
                () -> assertEquals(new BsonDateTime(1000), decode(BsonDateTime.class, new BsonDocument("value", new BsonInt64(1000)))),
                () -> assertEquals(new BsonJavaScript("x"), decode(BsonJavaScript.class, new BsonDocument("code", new BsonString("x")))),
                () -> assertEquals(new BsonSymbol("s"), decode(BsonSymbol.class, new BsonDocument("symbol", new BsonString("s")))),
                () -> assertEquals(new BsonRegularExpression("a+", "i"),
                        decode(BsonRegularExpression.class, new BsonDocument("pattern", new BsonString("a+")).append("options", new BsonString("i")))),
                () -> assertEquals(new Binary((byte) 4, new byte[] { 1, 2 }),
                        decode(Binary.class, new BsonDocument("type", new BsonInt32(4)).append("data", data))),
                () -> assertEquals(new BsonBinary((byte) 0, new byte[] { 1, 2 }),
                        decode(BsonBinary.class, new BsonDocument("type", new BsonInt32(0)).append("data", data))),
                () -> assertEquals(new BsonJavaScriptWithScope("c", new BsonDocument("a", new BsonInt32(1))),
                        decode(BsonJavaScriptWithScope.class,
                                new BsonDocument("code", new BsonString("c")).append("scope", new BsonDocument("a", new BsonInt32(1))))),
                () -> assertEquals(new BsonDbPointer("ns", id),
                        decode(BsonDbPointer.class, new BsonDocument("namespace", new BsonString("ns")).append("id", new BsonObjectId(id)))),
                () -> assertNull(decode(BsonInt32.class, new BsonDocument())),
                () -> assertEquals(new BsonInt32(4), decode(BsonInt32.class, BsonDocument.parse("{value:4}"))),
                () -> assertThrows(IllegalArgumentException.class, () -> decode(BsonInt32.class, BsonDocument.parse("{count:4}"))),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> decode(BsonInt64.class, new BsonDocument("value", new BsonInt64(5)).append("other", new BsonInt32(1)))));

        final BsonBinary oneByte = new BsonBinary(new byte[] { 1 });
        assertAll(
                () -> assertThrows(IllegalArgumentException.class,
                        () -> decode(Binary.class, new BsonDocument("type", new BsonInt32(300)).append("data", oneByte))),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> decode(BsonBinary.class, new BsonDocument("type", new BsonInt32(-129)).append("data", oneByte))),
                () -> assertEquals(new Binary((byte) 0x80, new byte[] { 1 }),
                        decode(Binary.class, new BsonDocument("type", new BsonInt32(128)).append("data", oneByte))),
                () -> assertEquals(new Binary((byte) 0x80, new byte[] { 1 }),
                        decode(Binary.class, new BsonDocument("type", new BsonInt32(-128)).append("data", oneByte))));

        assertAll(() -> assertExactlyIllegalArgument(BsonInt64.class, "5"), () -> assertExactlyIllegalArgument(BsonInt32.class, "5"),
                () -> assertExactlyIllegalArgument(BsonBoolean.class, "true"), () -> assertExactlyIllegalArgument(Binary.class, "x"),
                () -> assertExactlyIllegalArgument(BsonInt64.class, "x"), () -> assertExactlyIllegalArgument(BsonInt64.class, "{}"),
                () -> assertExactlyIllegalArgument(BsonInt64.class, "{\"value\": 5}"), () -> assertExactlyIllegalArgument(BsonInt64.class, "{\"value\":5}"),
                () -> assertExactlyIllegalArgument(BsonInt32.class, "{}"), () -> assertExactlyIllegalArgument(BsonDouble.class, "{\"value\": 1.5}"),
                () -> assertExactlyIllegalArgument(BsonDecimal128.class, "{\"value\": 5}"), () -> assertExactlyIllegalArgument(BsonBoolean.class, "{}"),
                () -> assertExactlyIllegalArgument(BsonDateTime.class, "{\"value\": 5}"), () -> assertExactlyIllegalArgument(Binary.class, "{}"),
                () -> assertExactlyIllegalArgument(Binary.class, "{\"type\": 0, \"data\": [1]}"),
                () -> assertExactlyIllegalArgument(BsonBinary.class, "{\"type\": 0, \"data\": [1]}"), () -> assertExactlyIllegalArgument(Code.class, "{}"),
                () -> assertExactlyIllegalArgument(Code.class, "{\"code\": \"f\"}"), () -> assertExactlyIllegalArgument(CodeWithScope.class, "{}"),
                () -> assertExactlyIllegalArgument(Symbol.class, "{}"), () -> assertExactlyIllegalArgument(BsonJavaScript.class, "{\"code\": \"f\"}"),
                () -> assertExactlyIllegalArgument(BsonSymbol.class, "{\"symbol\": \"s\"}"),
                () -> assertExactlyIllegalArgument(BsonRegularExpression.class, "{\"pattern\": \"a\", \"options\": \"i\"}"),
                () -> assertExactlyIllegalArgument(BsonObjectId.class, "{}"),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> new MongoDBBase.GeneralCodec<>(BsonInt64.class).decode(new JsonReader("\"{}\""), DecoderContext.builder().build())),
                () -> assertEquals(new BsonString("{\"value\": 5}"), decode(BsonValue.class, new BsonString("{\"value\": 5}"))),
                () -> assertEquals(new BsonString("q"),
                        new MongoDBBase.GeneralCodec<>(BsonString.class).decode(new JsonReader("\"q\""), DecoderContext.builder().build())),
                () -> assertEquals(Decimal128.parse("5"), decode(Decimal128.class, new BsonString("5"))),
                () -> assertEquals(new MaxKey(), decode(MaxKey.class, new BsonString("MaxKey"))));
    }

    @Test
    void generalCodecPropertylessBsonValueTextAcceptedAndMalformedRejected() {
        final ObjectId id = new ObjectId("0123456789abcdef01234567");

        assertAll(() -> assertEquals(new BsonTimestamp(1, 2), decode(BsonTimestamp.class, new BsonString("Timestamp{value=4294967298, seconds=1, inc=2}"))),
                () -> assertEquals(new BsonTimestamp(-1, -1), decode(BsonTimestamp.class, new BsonString("Timestamp{value=-1, seconds=-1, inc=-1}"))),
                () -> assertEquals(new BsonTimestamp(Long.MIN_VALUE),
                        decode(BsonTimestamp.class, new BsonString("Timestamp{value=-9223372036854775808, seconds=-2147483648, inc=0}"))),
                () -> assertEquals(new BsonObjectId(id), decode(BsonObjectId.class, new BsonString("BsonObjectId{value=0123456789abcdef01234567}"))),
                () -> assertSame(BsonNull.VALUE, decode(BsonNull.class, new BsonString("BsonNull"))),
                () -> assertEquals(new BsonMinKey(), decode(BsonMinKey.class, new BsonString("BsonMinKey"))),
                () -> assertEquals(new BsonMaxKey(), decode(BsonMaxKey.class, new BsonString("BsonMaxKey"))),
                () -> assertEquals(new BsonUndefined(), decode(BsonUndefined.class, new BsonString("org.bson.BsonUndefined@0"))));

        final List<Object[]> malformed = List.of(new Object[] { BsonObjectId.class, "0123456789abcdef01234567" },
                new Object[] { BsonObjectId.class, "BsonObjectId{value=0123456789ABCDEF01234567}" },
                new Object[] { BsonObjectId.class, "BsonObjectId{value=0123456789abcdef0123456}" },
                new Object[] { BsonObjectId.class, "BsonObjectId{value=0123456789abcdef01234567} " },
                new Object[] { BsonTimestamp.class, "Timestamp{value=4294967298, seconds=2, inc=2}" },
                new Object[] { BsonTimestamp.class, "Timestamp{value=99999999999999999999, seconds=1, inc=2}" },
                new Object[] { BsonTimestamp.class, "Timestamp{value=9999999999999999999, seconds=1, inc=0}" },
                new Object[] { BsonTimestamp.class, "Timestamp{value=4294967298, seconds=1}" }, new Object[] { BsonTimestamp.class, "4294967298" },
                new Object[] { BsonTimestamp.class, "Timestamp{value=04294967298, seconds=01, inc=02}" },
                new Object[] { BsonTimestamp.class, "Timestamp{value=-0, seconds=0, inc=0}" },
                new Object[] { BsonTimestamp.class, "Timestamp{value=0, seconds=0, inc=-0}" }, new Object[] { BsonNull.class, "bsonnull" },
                new Object[] { BsonNull.class, "org.bson.BsonNull" }, new Object[] { BsonMinKey.class, "BsonMaxKey" },
                new Object[] { BsonMaxKey.class, "MaxKey" }, new Object[] { BsonUndefined.class, "org.bson.BsonUndefined@1" },
                new Object[] { BsonUndefined.class, "BsonUndefined" });

        for (final Object[] c : malformed) {
            assertThrows(IllegalArgumentException.class, () -> decode((Class<?>) c[0], new BsonString((String) c[1])), (String) c[1]);
        }
    }

    @Test
    void generalCodecBsonContainersRoundTripAndReadLegacyText() {
        final BsonDocument document = new BsonDocument("i", new BsonInt32(1)).append("l", new BsonInt64(2))
                .append("n", BsonNull.VALUE)
                .append("oid", new BsonObjectId(new ObjectId("0123456789abcdef01234567")))
                .append("ts", new BsonTimestamp(1, 2))
                .append("nested", new BsonDocument("value", new BsonString("x")))
                .append("arr", new BsonArray(List.of(new BsonInt32(1), new BsonArray())));
        final RawBsonDocument raw = new RawBsonDocument(document, new BsonDocumentCodec());
        final BsonArray array = new BsonArray(List.of(new BsonInt32(1), new BsonString("x"), document));
        final RawBsonArray rawArray = (RawBsonArray) raw.get("arr");

        assertAll(() -> assertEquals(document, encode(BsonDocument.class, document)),
                () -> assertEquals(document, decode(BsonDocument.class, encode(BsonDocument.class, document))),
                () -> assertInstanceOf(RawBsonDocument.class, decode(RawBsonDocument.class, encode(RawBsonDocument.class, raw))),
                () -> assertEquals(document, decode(RawBsonDocument.class, encode(RawBsonDocument.class, raw))),
                () -> assertEquals(array, encode(BsonArray.class, array)), () -> assertEquals(array, decode(BsonArray.class, encode(BsonArray.class, array))),
                () -> assertInstanceOf(RawBsonArray.class, decode(RawBsonArray.class, encode(RawBsonArray.class, rawArray))),
                () -> assertEquals(rawArray, decode(RawBsonArray.class, encode(RawBsonArray.class, rawArray))));

        final BsonDocument binary = new BsonDocument("bin", new BsonBinary((byte) 0, new byte[] { 1, 2 }));
        final BsonDocument quoted = new BsonDocument("quoted", new BsonString("one \"two\" [three] \\"));

        assertAll(() -> assertEquals(quoted, decode(BsonDocument.class, new BsonString(N.stringOf(quoted)))),
                () -> assertEquals(new BsonDocument("a", new BsonInt32(1)).append("b", new BsonString("x")),
                        decode(BsonDocument.class, new BsonString("{\"a\": {\"value\": 1}, \"b\": {\"value\": \"x\"}}"))),
                () -> assertEquals(new BsonDocument("d", new BsonInt32(5)).append("l", new BsonInt32(7)),
                        decode(BsonDocument.class, new BsonString("{\"d\": {\"value\": 5}, \"l\": {\"value\": 7}}"))),
                () -> assertEquals(new BsonDocument("l", new BsonInt64(9999999999L)),
                        decode(BsonDocument.class, new BsonString("{\"l\": {\"value\": 9999999999}}"))),
                () -> assertEquals(new BsonDocument("d", new BsonDouble(1.0)), decode(BsonDocument.class, new BsonString("{\"d\": {\"value\": 1.0}}"))),
                () -> assertEquals(new BsonDocument("b", BsonBoolean.TRUE), decode(BsonDocument.class, new BsonString("{\"b\": {\"value\": true}}"))),
                () -> assertEquals(binary, decode(BsonDocument.class, new BsonString("{\"bin\": {\"type\": 0, \"data\": [1, 2]}}"))),
                () -> assertEquals(new BsonDocument("doc", new BsonDocument("value", new BsonInt32(3))),
                        decode(BsonDocument.class, new BsonString("{\"doc\": {\"value\": {\"value\": 3}}}"))),
                () -> assertEquals(
                        new BsonDocument("arr", new BsonArray(List.of(new BsonInt32(1), new BsonDocument("k", new BsonString("v")), new BsonArray()))),
                        decode(BsonDocument.class, new BsonString("{\"arr\": [{\"value\": 1}, {\"k\": {\"value\": \"v\"}}, []]}"))),
                () -> assertEquals(new BsonDocument("empty", new BsonDocument()), decode(BsonDocument.class, new BsonString("{\"empty\": {}}"))),
                () -> assertEquals(new BsonDocument("re", new BsonRegularExpression("a", "i")),
                        decode(BsonDocument.class, new BsonString("{\"re\": {\"pattern\": \"a\", \"options\": \"i\"}}"))),
                () -> assertEquals(new BsonDocument("js", new BsonJavaScript("c")), decode(BsonDocument.class, new BsonString("{\"js\": {\"code\": \"c\"}}"))),
                () -> assertEquals(new BsonDocument("sym", new BsonSymbol("s")), decode(BsonDocument.class, new BsonString("{\"sym\": {\"symbol\": \"s\"}}"))),
                () -> assertEquals(new BsonDocument("jsws", new BsonJavaScriptWithScope("c", new BsonDocument("a", new BsonInt32(1)))),
                        decode(BsonDocument.class, new BsonString("{\"jsws\": {\"code\": \"c\", \"scope\": {\"a\": {\"value\": 1}}}}"))),
                () -> assertEquals(new BsonDocument("dbp", new BsonDbPointer("ns", new ObjectId("0123456789abcdef01234567"))),
                        decode(BsonDocument.class, new BsonString("{\"dbp\": {\"namespace\": \"ns\", \"id\": \"0123456789abcdef01234567\"}}"))),
                () -> assertEquals(new BsonDocument("dec", new BsonDouble(1.25)), decode(BsonDocument.class, new BsonString("{\"dec\": {\"value\": 1.25}}"))),
                () -> assertEquals(new BsonDocument("value", new BsonString("top")),
                        decode(BsonDocument.class, new BsonString("{\"value\": {\"value\": \"top\"}}"))),
                () -> assertInstanceOf(RawBsonDocument.class, decode(RawBsonDocument.class, new BsonString("{\"a\": {\"value\": 1}}"))),
                () -> assertEquals(new BsonDocument("a", new BsonInt32(1)), decode(RawBsonDocument.class, new BsonString("{\"a\": {\"value\": 1}}"))),
                () -> assertEquals(new BsonArray(List.of(new BsonInt32(1), new BsonString("x"))),
                        decode(BsonArray.class, new BsonString("[{\"value\": 1}, {\"value\": \"x\"}]"))),
                () -> assertEquals(new BsonArray(), decode(BsonArray.class, new BsonString("[]"))),
                () -> assertInstanceOf(RawBsonArray.class, decode(RawBsonArray.class, new BsonString("[{\"value\": 1}]"))),
                () -> assertEquals(new BsonArray(List.of(new BsonInt32(1))), decode(RawBsonArray.class, new BsonString("[{\"value\": 1}]"))));

        assertThrows(IllegalArgumentException.class, () -> decode(BsonDocument.class, new BsonString(nested(5000))));
        assertThrows(IllegalArgumentException.class, () -> decode(BsonArray.class, new BsonString("[".repeat(5000) + "]".repeat(5000))));

        BsonDocument expected99 = new BsonDocument();
        for (int i = 0; i < 99; i++) {
            expected99 = new BsonDocument("a", expected99);
        }
        assertEquals(expected99, decode(BsonDocument.class, new BsonString(nested(99))));

        final List<Object[]> malformed = List.of(new Object[] { BsonDocument.class, "{\"a\": 1}" },
                new Object[] { BsonDocument.class, "{\"a\": {\"value\": 1}} x" }, new Object[] { BsonDocument.class, "{\"a\": {\"value\": 1}" },
                new Object[] { BsonDocument.class, "{\"a\":{\"value\":1}}" }, new Object[] { BsonDocument.class, "not json" },
                new Object[] { BsonDocument.class, "[]" }, new Object[] { BsonDocument.class, "{\"bin\": {\"type\": 0, \"data\": [1, 300]}}" },
                new Object[] { BsonDocument.class, "{\"v\": {\"type\": 256, \"data\": [1]}}" },
                new Object[] { BsonDocument.class, "{\"a\": {\"value\": null}}" }, new Object[] { RawBsonDocument.class, "{\"a\": [1]}" },
                new Object[] { BsonArray.class, "[1]" }, new Object[] { BsonArray.class, "{\"a\": {\"value\": 1}}" },
                new Object[] { BsonArray.class, "[{\"value\": 1}] ]" }, new Object[] { RawBsonArray.class, "[" },
                new Object[] { BsonDocument.class, "{\"dbp\": {\"namespace\": \"ns\", \"id\": \"0123456789ABCDEF01234567\"}}" },
                new Object[] { BsonDocument.class, "{\"jsws\": {\"code\": \"c\", \"scope\": {\"a\": 1}}}" });

        for (final Object[] c : malformed) {
            assertThrows(IllegalArgumentException.class, () -> decode((Class<?>) c[0], new BsonString((String) c[1])), c[0] + " " + c[1]);
        }
    }

    // ---- Written-text classes (Locale, Year, ZoneOffset, OffsetTime, BitSet, Charset, Class) ----

    @Test
    void writtenTextClassesRoundTripAndRejectInvalidOrClassLoadingText() {
        final List<Object> values = List.of(OffsetTime.of(3, 4, 5, 0, ZoneOffset.UTC), Period.ofDays(3), Year.of(2020), Year.of(10000), Year.of(-5),
                YearMonth.of(2020, 3), YearMonth.of(10000, 1), YearMonth.of(-5, 1), YearMonth.of(999, 1), MonthDay.of(3, 4), ZoneId.of("America/Los_Angeles"),
                ZoneOffset.ofHours(3), StandardCharsets.UTF_8, BitSet.valueOf(new long[] { 5 }), new BitSet(), new MinKey(), new MaxKey());
        final List<Class<?>> declared = List.of(OffsetTime.class, Period.class, Year.class, Year.class, Year.class, YearMonth.class, YearMonth.class,
                YearMonth.class, YearMonth.class, MonthDay.class, ZoneId.class, ZoneOffset.class, Charset.class, BitSet.class, BitSet.class, MinKey.class,
                MaxKey.class);

        for (int i = 0; i < values.size(); i++) {
            final Object value = values.get(i);
            final Class<?> cls = declared.get(i);
            final BsonValue written = encode(cls, value);
            assertInstanceOf(BsonString.class, written, String.valueOf(value));
            final Object read = decode(cls, written);
            if (value instanceof MinKey || value instanceof MaxKey) {
                assertEquals(value.getClass(), read.getClass(), String.valueOf(value));
            } else {
                assertEquals(value, read, String.valueOf(value));
            }
        }

        for (final Locale locale : List.of(Locale.US, Locale.FRENCH, Locale.of("de", "", "POSIX"), Locale.of("", "GB"), Locale.forLanguageTag("zh-Hans-CN"),
                Locale.forLanguageTag("zh-Hant-TW-x-java"), Locale.of("th", "TH", "TH"), Locale.of("ja", "JP", "JP"),
                Locale.forLanguageTag("sr-Latn-RS-u-nu-latn-x-private"), Locale.forLanguageTag("en-u-nu-thai-x-java"))) {
            final BsonValue written = encode(Locale.class, locale);
            assertEquals(new BsonString(locale.toString()), written);
            assertEquals(locale, decode(Locale.class, written), locale.toString());
        }

        final Locale multiVariant = MongoDBBase.convertBsonValue("sl_SI_rozaj_biske_#Latn", Locale.class);
        assertEquals("sl", multiVariant.getLanguage());
        assertEquals("SI", multiVariant.getCountry());
        assertEquals("Latn", multiVariant.getScript());
        assertEquals("rozaj_biske", multiVariant.getVariant());

        final String trapName = "com.landawn.abacus.da.mongodb.MongoDBBaseCodecTest$InitTrap";
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> decode(Class.class, new BsonString("class " + trapName))),
                () -> assertThrows(IllegalArgumentException.class, () -> decode(Class.class, new BsonString(trapName))));
        assertFalse(initTrapInitialised, "InitTrap was initialised");

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> decode(Year.class, new BsonString("abc"))),
                () -> assertThrows(IllegalArgumentException.class, () -> decode(Locale.class, new BsonString("en-US"))),
                () -> assertThrows(IllegalArgumentException.class, () -> decode(Class.class, new BsonString("class no.such.Clazz"))),
                () -> assertThrows(IllegalArgumentException.class, () -> decode(BitSet.class, new BsonString("{a}"))),
                () -> assertThrows(IllegalArgumentException.class, () -> decode(BitSet.class, new BsonString("{-1}"))),
                () -> assertThrows(IllegalArgumentException.class, () -> decode(Locale.class, new BsonString("en_#u-nu-thai__x-java"))),
                () -> assertThrows(IllegalArgumentException.class, () -> decode(Locale.class, new BsonString("en_US_#"))),
                () -> assertThrows(IllegalArgumentException.class, () -> decode(MinKey.class, new BsonString("MaxKey"))));

        for (final Class<?> cls : new Class<?>[] { ZonedDateTime.class, OffsetDateTime.class, LocalDate.class }) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> decode(cls, new BsonString("x")));
            assertAll(() -> assertEquals(IllegalArgumentException.class, e.getClass()), () -> assertInstanceOf(DateTimeException.class, e.getCause()));
        }

        assertAll(() -> assertThrows(NumberFormatException.class, () -> decode(BigDecimal.class, new BsonString("x"))),
                () -> assertEquals(ZonedDateTime.parse("2020-01-01T00:00Z"), decode(ZonedDateTime.class, new BsonString("2020-01-01T00:00Z"))));
    }

    @Test
    void writtenTextClassesRoundTripThroughDocumentEntityCodecAndSingleValues() {
        final TextBean bean = new TextBean();
        bean.setOffsetTime(OffsetTime.of(9, 0, 0, 0, ZoneOffset.ofHours(9)));
        bean.setPeriod(Period.ofDays(3));
        bean.setYear(Year.of(2020));
        bean.setYearMonth(YearMonth.of(2020, 1));
        bean.setMonthDay(MonthDay.of(12, 3));
        bean.setZoneId(ZoneId.of("Asia/Tokyo"));
        bean.setZoneOffset(ZoneOffset.ofHours(2));
        bean.setLocale(Locale.US);
        bean.setCharset(StandardCharsets.UTF_8);
        final BitSet bits = new BitSet();
        bits.set(2);
        bean.setBitSet(bits);
        bean.setYears(List.of(Year.of(1999)));
        bean.setZones(List.of(ZoneId.of("Europe/Paris"), ZoneOffset.UTC));

        final Document loaded = MongoDBBaseTestFixtures.roundTripDocument(MongoDBBase.toDocument(bean));
        final TextBean back = MongoDBBase.toEntity(loaded, TextBean.class);
        final BsonDocument bson = new BsonDocument();
        MongoDBBase.codecRegistry.get(TextBean.class).encode(new BsonDocumentWriter(bson), bean, EncoderContext.builder().build());
        final TextBean decoded = MongoDBBase.codecRegistry.get(TextBean.class).decode(new BsonDocumentReader(bson), DecoderContext.builder().build());

        assertAll(() -> assertEquals("2020", loaded.get("year")), () -> assertEquals(bean.getOffsetTime(), back.getOffsetTime()),
                () -> assertEquals(bean.getPeriod(), back.getPeriod()), () -> assertEquals(bean.getYear(), back.getYear()),
                () -> assertEquals(bean.getYearMonth(), back.getYearMonth()), () -> assertEquals(bean.getMonthDay(), back.getMonthDay()),
                () -> assertEquals(bean.getZoneId(), back.getZoneId()), () -> assertEquals(bean.getZoneOffset(), back.getZoneOffset()),
                () -> assertEquals(bean.getLocale(), back.getLocale()), () -> assertEquals(bean.getCharset(), back.getCharset()),
                () -> assertEquals(bean.getBitSet(), back.getBitSet()), () -> assertEquals(bean.getYears(), back.getYears()),
                () -> assertInstanceOf(Year.class, ((List<?>) back.getYears()).get(0)), () -> assertEquals(bean.getZones(), back.getZones()),
                () -> assertInstanceOf(ZoneId.class, ((List<?>) back.getZones()).get(0)), () -> assertEquals(bean.getYear(), decoded.getYear()),
                () -> assertEquals(bean.getYears(), decoded.getYears()));

        assertAll(() -> assertEquals(Year.of(2020), MongoDBBase.convertBsonValue("2020", Year.class)),
                () -> assertEquals(Locale.US, MongoDBBase.convertBsonValue("en_US", Locale.class)),
                () -> assertEquals(ZoneOffset.ofHours(2), MongoDBBase.convertBsonValue("+02:00", ZoneOffset.class)),
                () -> assertEquals(Year.of(2020), MongoDBBase.readRow(new Document("y", "2020"), Year.class)),
                () -> assertArrayEquals(new Year[] { Year.of(2020) }, MongoDBBase.readRow(new Document("y", "2020"), Year[].class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue("x", Year.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue("{a}", BitSet.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue("nope!", Charset.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("zoneId", "Nowhere/X"), TextBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(new Document("y", "bad zone"), ZoneId[].class)));
    }

    @Test
    void integralNumbersForYearAndZoneOffsetAndUnreadableNumbers() {
        final TimeBean bean = MongoDBBase.toEntity(
                new Document("year", 2020).append("offset", 3600).append("years", List.of(2021, 2022L)).append("maybeYear", BigInteger.valueOf(2023)),
                TimeBean.class);
        final TimeRecord record = MongoDBBase.toEntity(new Document("year", (short) 1999).append("offset", -7200L), TimeRecord.class);

        assertAll(() -> assertEquals(Year.of(2020), bean.getYear()), () -> assertEquals(ZoneOffset.ofHours(1), bean.getOffset()),
                () -> assertEquals(List.of(Year.of(2021), Year.of(2022)), bean.getYears()), () -> assertEquals(Optional.of(Year.of(2023)), bean.getMaybeYear()),
                () -> assertEquals(Year.of(1999), record.year()), () -> assertEquals(ZoneOffset.ofHours(-2), record.offset()),
                () -> assertEquals(Year.of(2020), MongoDBBase.readRow(new Document("y", 2020), Year.class)),
                () -> assertEquals(List.of(Year.of(2020)),
                        MongoDBBase.toList(MongoDBBaseTestFixtures.iterableOf(List.of(new Document("y", 2020))), Year.class)),
                () -> assertEquals(Year.of(2020), decode(Year.class, new BsonInt32(2020))),
                () -> assertEquals(ZoneOffset.ofHours(2), decode(ZoneOffset.class, new BsonInt32(7200))),
                () -> assertEquals(Year.of(2024), MongoDBBase.toEntity(new Document("year", "2024"), TimeBean.class).getYear()));

        final IllegalArgumentException outOfYearRange = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.toEntity(new Document("year", 1_000_000_000), TimeBean.class));
        final IllegalArgumentException beyondInt = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(1L << 40, Year.class));
        final IllegalArgumentException outOfOffsetRange = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.toEntity(new Document("offset", 100_000), TimeBean.class));
        final IllegalArgumentException fraction = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(2020.0, Year.class));
        final IllegalArgumentException zone = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("zone", 5), TimeBean.class));
        final IllegalArgumentException month = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.toEntity(new Document("month", 5), TimeBean.class));

        assertAll(() -> assertTrue(outOfYearRange.getMessage().contains("java.time.Year"), outOfYearRange.getMessage()),
                () -> assertTrue(beyondInt.getMessage().contains("out of the range"), beyondInt.getMessage()),
                () -> assertTrue(outOfOffsetRange.getMessage().contains("java.time.ZoneOffset"), outOfOffsetRange.getMessage()),
                () -> assertTrue(fraction.getMessage().contains("integral"), fraction.getMessage()),
                () -> assertTrue(zone.getMessage().contains("java.time.ZoneId"), zone.getMessage()),
                () -> assertTrue(month.getMessage().contains("java.time.YearMonth"), month.getMessage()));
    }

    // ---- Legacy BSONTimestamp text & cross-JDK timezone spellings ----

    @Test
    @ResourceLock(Resources.TIME_ZONE)
    void generalCodecBsonTimestampLegacyClassRoundTripsAndParsesLegacyText() {
        final BSONTimestamp timestamp = new BSONTimestamp(1700000000, 3);
        final BsonValue written = encode(BSONTimestamp.class, timestamp);

        assertEquals(new BsonTimestamp(1700000000, 3), written);
        assertEquals(timestamp, decode(BSONTimestamp.class, written));
        assertEquals(new BsonTimestamp(1700000000, 3), encode(Object.class, timestamp));

        assertAll(() -> assertEquals(timestamp, MongoDBBase.convertBsonValue(new BsonTimestamp(1700000000, 3), BSONTimestamp.class)),
                () -> assertEquals(timestamp, MongoDBBase.readRow(new Document("_id", 1).append("t", new BsonTimestamp(1700000000, 3)), BSONTimestamp.class)),
                () -> assertEquals(new BsonTimestamp(1700000000, 3), MongoDBBase.convertBsonValue(timestamp, BsonTimestamp.class)),
                () -> assertEquals(new BSONTimestamp(), decode(BSONTimestamp.class, new BsonString("TS time:null inc:0"))),
                () -> assertExactlyIllegalArgument(BSONTimestamp.class, "TS time:null inc:1"), () -> assertExactlyIllegalArgument(BSONTimestamp.class, "x"),
                () -> assertExactlyIllegalArgument(BSONTimestamp.class, "{}"),
                () -> MongoDBBaseTestFixtures.assertExactlyIllegalArgument(() -> decode(BSONTimestamp.class, new BsonInt64(5))),
                () -> MongoDBBaseTestFixtures.assertExactlyIllegalArgument(() -> MongoDBBase.convertBsonValue(new BsonInt64(5), BSONTimestamp.class)));

        final TimeZone defaultZone = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("America/Los_Angeles"));
            final String pdt = new BSONTimestamp(1636273800, 1).toString();
            final String pst = new BSONTimestamp(1636277400, 2).toString();
            final String text = timestamp.toString();
            final String wrongDay = text.replace(text.substring(8, 11), "Mon".equals(text.substring(8, 11)) ? "Tue" : "Mon");

            assertAll(() -> assertEquals(new BSONTimestamp(1636273800, 1), decode(BSONTimestamp.class, new BsonString(pdt))),
                    () -> assertEquals(new BSONTimestamp(1636277400, 2), decode(BSONTimestamp.class, new BsonString(pst))),
                    () -> assertEquals(timestamp, decode(BSONTimestamp.class, new BsonString(text))),
                    () -> assertExactlyIllegalArgument(BSONTimestamp.class, wrongDay),
                    () -> assertExactlyIllegalArgument(BSONTimestamp.class, text.replace(" inc:3", " inc:99999999999")),
                    () -> assertExactlyIllegalArgument(BSONTimestamp.class, "TS time:Mon Nov 13 24:00:00 PST 2023 inc:3"),
                    () -> assertExactlyIllegalArgument(BSONTimestamp.class, "TS time:Thu Feb 30 10:00:00 PST 2023 inc:3"),
                    () -> assertExactlyIllegalArgument(BSONTimestamp.class, text.replace(" inc:3", " inc:003")),
                    () -> assertExactlyIllegalArgument(BSONTimestamp.class, text.replace(" inc:3", " inc:-0")),
                    () -> assertExactlyIllegalArgument(BSONTimestamp.class, "TS time:null inc:00"),
                    () -> assertExactlyIllegalArgument(BSONTimestamp.class, "TS time:null inc:-0"),
                    () -> assertEquals(new BSONTimestamp(1700000000, -3), decode(BSONTimestamp.class, new BsonString(text.replace(" inc:3", " inc:-3")))));

            TimeZone.setDefault(TimeZone.getTimeZone("Asia/Tokyo"));
            final String jst = timestamp.toString();
            TimeZone.setDefault(TimeZone.getTimeZone("Europe/Berlin"));
            assertEquals(timestamp, decode(BSONTimestamp.class, new BsonString(jst)));

            TimeZone.setDefault(TimeZone.getTimeZone("Asia/Kolkata"));
            final String ist = timestamp.toString();
            assertEquals(timestamp, decode(BSONTimestamp.class, new BsonString(ist)));

            TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
            assertExactlyIllegalArgument(BSONTimestamp.class, ist);
        } finally {
            TimeZone.setDefault(defaultZone);
        }
    }

    @Test
    @ResourceLock(Resources.TIME_ZONE)
    void legacyBsonTimestampTextLiteralOffsetsAndCustomSimpleTimeZone() {
        final int july = 1719792000;

        for (final String readerZone : new String[] { "America/Los_Angeles", "Asia/Shanghai" }) {
            final BSONTimestamp gmt = decodeTimestampTextIn(readerZone, "TS time:Mon Jul 01 00:00:00 GMT 2024 inc:7");
            final BSONTimestamp offset = decodeTimestampTextIn(readerZone, "TS time:Sun Jun 30 21:00:00 GMT-03:00 2024 inc:7");
            final BSONTimestamp utc = decodeTimestampTextIn(readerZone, "TS time:Mon Jul 01 00:00:00 UTC 2024 inc:7");
            final BSONTimestamp epoch = decodeTimestampTextIn(readerZone, "TS time:Thu Jan 01 05:45:05 GMT+05:45 1970 inc:6");

            assertAll(() -> assertEquals(july, gmt.getTime()), () -> assertEquals(7, gmt.getInc()), () -> assertEquals(july, offset.getTime()),
                    () -> assertEquals(july, utc.getTime()), () -> assertEquals(5, epoch.getTime()));
        }

        assertAll(
                () -> assertThrows(IllegalArgumentException.class,
                        () -> decodeTimestampTextIn("America/Los_Angeles", "TS time:Mon Jul 01 05:30:00 IST 2024 inc:7")),
                () -> assertEquals(1704067200, decodeTimestampTextIn("America/Los_Angeles", "TS time:Mon Jan 01 09:00:00 JST 2024 inc:7").getTime()));

        final TimeZone original = TimeZone.getDefault();
        try {
            TimeZone.setDefault(new SimpleTimeZone(3_600_000, "CUSTOM_NON_IANA_TZ"));
            final MongoDBBase.GeneralCodec<BSONTimestamp> codec = new MongoDBBase.GeneralCodec<>(BSONTimestamp.class);
            final BSONTimestamp decoded = MongoDBBaseTestFixtures.decodeField(codec,
                    new BsonDocument("v", new BsonString("TS time:Thu Jan 01 00:00:07 GMT 1970 inc:3")));
            assertEquals(new BSONTimestamp(7, 3), decoded);
        } finally {
            TimeZone.setDefault(original);
        }
    }

    @Test
    @ResourceLock(Resources.TIME_ZONE)
    void legacyBsonTimestampTextZoneOffsetChangeAndCrossJdkSpellings() {
        final int january2011 = 1295092800;
        final int july2011 = 1310731200;
        final String offsetNamed = "TS time:Sat Jan 15 14:00:00 GMT+03:00 2011 inc:3";
        final String shortNamed = "TS time:Sat Jan 15 14:00:00 TRT 2011 inc:3";
        final String ownText = timestampTextWrittenIn("Europe/Istanbul", january2011);

        assertAll(() -> assertTrue(ownText.startsWith("TS time:Sat Jan 15 14:00:00 ") && ownText.endsWith(" 2011 inc:3"), ownText),
                () -> assertEquals(january2011, decodeTimestampTextIn("Europe/Istanbul", ownText).getTime()),
                () -> assertEquals(january2011, decodeTimestampTextIn("Europe/Istanbul", offsetNamed).getTime()),
                () -> assertEquals(january2011, decodeTimestampTextIn("Europe/Istanbul", shortNamed).getTime()),
                () -> assertEquals(3, decodeTimestampTextIn("Europe/Istanbul", offsetNamed).getInc()),
                () -> assertEquals(3, decodeTimestampTextIn("Europe/Istanbul", shortNamed).getInc()),
                () -> assertEquals(january2011 - 3600, decodeTimestampTextIn("UTC", offsetNamed).getTime()),
                () -> assertEquals(january2011 - 3600, decodeTimestampTextIn("America/Los_Angeles", offsetNamed).getTime()),
                () -> assertEquals(january2011, decodeTimestampTextIn("UTC", shortNamed).getTime()),
                () -> assertEquals(january2011, decodeTimestampTextIn("America/Los_Angeles", shortNamed).getTime()),
                () -> assertEquals(july2011, decodeTimestampTextIn("Europe/Istanbul", "TS time:Fri Jul 15 15:00:00 TRST 2011 inc:3").getTime()),
                () -> assertEquals(july2011, decodeTimestampTextIn("Europe/Istanbul", "TS time:Fri Jul 15 15:00:00 GMT+04:00 2011 inc:3").getTime()),
                () -> assertEquals(july2011, decodeTimestampTextIn("Europe/Istanbul", timestampTextWrittenIn("Europe/Istanbul", july2011)).getTime()));

        for (final String zone : new String[] { "Europe/Istanbul", "America/Los_Angeles", "Asia/Kolkata", "GMT+05:45", "UTC" }) {
            for (final int time : new int[] { 7, 1295092800, 1719792000, Integer.MAX_VALUE }) {
                assertEquals(time, decodeTimestampTextIn(zone, timestampTextWrittenIn(zone, time)).getTime(), zone + " " + time);
            }
        }

        for (final String readerZone : new String[] { "UTC", "America/Los_Angeles", "Asia/Tokyo" }) {
            assertAll(readerZone, () -> assertEquals(1295092800, decodeTimestampTextIn(readerZone, "TS time:Sat Jan 15 14:00:00 TRT 2011 inc:3").getTime()),
                    () -> assertEquals(epochSecond("2024-07-01T09:00:00", "Asia/Singapore"),
                            decodeTimestampTextIn(readerZone, "TS time:Mon Jul 01 09:00:00 SGT 2024 inc:3").getTime()),
                    () -> assertEquals(epochSecond("2024-07-01T09:00:00", "America/Argentina/Buenos_Aires"),
                            decodeTimestampTextIn(readerZone, "TS time:Mon Jul 01 09:00:00 ART 2024 inc:3").getTime()),
                    () -> assertEquals(epochSecond("2024-07-01T09:00:00", "Asia/Bangkok"),
                            decodeTimestampTextIn(readerZone, "TS time:Mon Jul 01 09:00:00 ICT 2024 inc:3").getTime()),
                    () -> assertEquals(epochSecond("2024-01-15T09:00:00", "America/Santiago"),
                            decodeTimestampTextIn(readerZone, "TS time:Mon Jan 15 09:00:00 CLST 2024 inc:3").getTime()));
        }

        assertEquals(epochSecond("1990-04-13T22:07:00", "America/Argentina/Buenos_Aires"),
                decodeTimestampTextIn("AGT", "TS time:Fri Apr 13 22:07:00 ART 1990 inc:3").getTime());

        final String ast = "TS time:Mon Jan 15 09:00:00 AST 2024 inc:3";
        assertAll(() -> assertEquals(epochSecond("2024-01-15T09:00:00", "Asia/Riyadh"), decodeTimestampTextIn("Asia/Riyadh", ast).getTime()),
                () -> assertEquals(epochSecond("2024-01-15T09:00:00", "America/Halifax"), decodeTimestampTextIn("America/Halifax", ast).getTime()),
                () -> assertThrows(IllegalArgumentException.class, () -> decodeTimestampTextIn("UTC", ast)),
                () -> assertThrows(IllegalArgumentException.class, () -> decodeTimestampTextIn("UTC", "TS time:Mon Jul 01 09:00:00 CLST 2024 inc:3")),
                () -> assertThrows(IllegalArgumentException.class, () -> decodeTimestampTextIn("UTC", "TS time:Mon Jul 01 09:00:00 XQZT 2024 inc:3")),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> decodeTimestampTextIn("Europe/Istanbul", "TS time:Mon Jul 01 09:00:00 XQZT 2024 inc:3")));
    }

    // ---- User Binary/Code/Symbol/CodeWithScope subclasses & legacy {code, scope} ----

    @Test
    void binaryAndCodeSubclassesRoundTripAndKeepConstructorFailureDetail() {
        final var empty = assertThrows(IllegalArgumentException.class, () -> decode(ValidatedBinary.class, new BsonBinary(new byte[0])));
        assertEquals("empty binary", empty.getMessage());

        final var unsupported = assertThrows(IllegalArgumentException.class, () -> decode(ValidatedBinary.class, new BsonBinary(new byte[] { 2 })));
        assertEquals("unknown format", assertInstanceOf(IOException.class, unsupported.getCause()).getMessage());
        assertArrayEquals(new byte[] { 1 }, decode(ValidatedBinary.class, new BsonBinary(new byte[] { 1 })).getData());

        final BsonValue binary = encode(MyBinary.class, new MyBinary(new byte[] { 3 }));
        final BsonValue typed = encode(TypedBinary.class, new TypedBinary((byte) 4, new byte[] { 1 }));
        final BsonValue code = encode(MyCode.class, new MyCode("x"));
        final BsonValue symbol = encode(MySymbol.class, new MySymbol("s"));
        final BsonValue scoped = encode(MyCodeWithScope.class, new MyCodeWithScope("c", new Document("a", 1)));

        final MyBinary binaryBack = decode(MyBinary.class, binary);
        final TypedBinary typedBack = decode(TypedBinary.class, typed);
        final MyCodeWithScope scopedBack = decode(MyCodeWithScope.class, scoped);

        assertAll(() -> assertEquals(new BsonBinary(new byte[] { 3 }), binary), () -> assertEquals(new BsonBinary((byte) 4, new byte[] { 1 }), typed),
                () -> assertEquals(new BsonJavaScript("x"), code), () -> assertEquals(new BsonSymbol("s"), symbol),
                () -> assertInstanceOf(BsonJavaScriptWithScope.class, scoped), () -> assertArrayEquals(new byte[] { 3 }, binaryBack.getData()),
                () -> assertEquals(4, typedBack.getType()), () -> assertArrayEquals(new byte[] { 1 }, typedBack.getData()),
                () -> assertEquals(MyCode.class, decode(MyCode.class, code).getClass()), () -> assertEquals("x", decode(MyCode.class, code).getCode()),
                () -> assertEquals(MySymbol.class, decode(MySymbol.class, symbol).getClass()), () -> assertEquals("c", scopedBack.getCode()),
                () -> assertEquals(new Document("a", 1), scopedBack.getScope()));

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> decode(MyBinary.class, new BsonBinary((byte) 4, new byte[16]))),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> decode(NoStateCtorBinary.class, encode(NoStateCtorBinary.class, new NoStateCtorBinary()))),
                () -> assertThrows(IllegalArgumentException.class, () -> decode(MyCode.class, new BsonJavaScriptWithScope("c", new BsonDocument()))));

        final TypedBinary legacyTyped = decode(TypedBinary.class, BsonDocument.parse("{type: 4, data: {$binary: {base64: 'AQ==', subType: '00'}}}"));
        final MyBinary legacyPlain = decode(MyBinary.class, BsonDocument.parse("{type: 0, data: {$binary: {base64: 'AQ==', subType: '00'}}}"));
        assertAll(() -> assertEquals(4, legacyTyped.getType()), () -> assertArrayEquals(new byte[] { 1 }, legacyTyped.getData()),
                () -> assertArrayEquals(new byte[] { 1 }, legacyPlain.getData()),
                () -> assertEquals(MyCode.class, decode(MyCode.class, BsonDocument.parse("{code: 'x'}")).getClass()));

        final SubclassHolder holder = new SubclassHolder();
        holder.setBinary(new MyBinary(new byte[] { 1 }));
        holder.setBinaries(List.of(new MyBinary(new byte[] { 2 })));
        holder.setCode(new MyCode("c"));
        final BsonDocument bson = new BsonDocument();
        MongoDBBase.codecRegistry.get(SubclassHolder.class).encode(new BsonDocumentWriter(bson), holder, EncoderContext.builder().build());
        final SubclassHolder back = MongoDBBase.codecRegistry.get(SubclassHolder.class).decode(new BsonDocumentReader(bson), DecoderContext.builder().build());
        final Document field = MongoDBBaseTestFixtures.roundTripDocument(new Document("v", new MyBinary(new byte[] { 7 })));

        assertAll(() -> assertEquals(new BsonBinary(new byte[] { 1 }), bson.get("binary")), () -> assertEquals(new BsonJavaScript("c"), bson.get("code")),
                () -> assertArrayEquals(new byte[] { 1 }, back.getBinary().getData()), () -> assertInstanceOf(MyBinary.class, back.getBinaries().get(0)),
                () -> assertArrayEquals(new byte[] { 2 }, back.getBinaries().get(0).getData()), () -> assertEquals(MyCode.class, back.getCode().getClass()),
                () -> assertArrayEquals(new byte[] { 7 }, ((Binary) field.get("v")).getData()),
                () -> assertInstanceOf(MyBinary.class, MongoDBBase.convertBsonValue(new Binary(new byte[] { 1 }), MyBinary.class)));

        final BsonValue anonStored = encode(Binary.class, new Binary(new byte[] { 5 }) {
        });
        assertAll(() -> assertEquals(new BsonBinary(new byte[] { 5 }), anonStored),
                () -> assertEquals(Binary.class, decode(Binary.class, anonStored).getClass()));

        for (int i = 0; i < 3; i++) {
            final MyBinary generic = MongoDBBase.convertBsonValue(new byte[] { 7 }, MyBinary.class);
            final TypedBinary typedConv = MongoDBBase.convertBsonValue(new Binary((byte) 5, new byte[] { 8 }), TypedBinary.class);
            final MyCode codeConv = MongoDBBase.convertBsonValue(new Code("c"), MyCode.class);
            final MySymbol symConv = MongoDBBase.convertBsonValue(new Symbol("s"), MySymbol.class);
            final MyCodeWithScope cwsConv = MongoDBBase.convertBsonValue(new CodeWithScope("w", new Document("n", 1)), MyCodeWithScope.class);

            assertAll("conversion " + i, () -> assertInstanceOf(MyBinary.class, generic), () -> assertArrayEquals(new byte[] { 7 }, generic.getData()),
                    () -> assertInstanceOf(TypedBinary.class, typedConv), () -> assertEquals(5, typedConv.getType()),
                    () -> assertArrayEquals(new byte[] { 8 }, typedConv.getData()), () -> assertEquals("c", codeConv.getCode()),
                    () -> assertEquals("s", symConv.getSymbol()), () -> assertEquals(new Document("n", 1), cwsConv.getScope()),
                    () -> assertThrows(IllegalArgumentException.class,
                            () -> MongoDBBase.convertBsonValue(new Binary((byte) 5, new byte[] { 1 }), MyBinary.class)),
                    () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(new Code("c"), MyBinary.class)));
        }

        final byte[] bytes = { 1, 2 };
        final Document binFields = new Document("type", 0).append("data", bytes);
        assertEquals(new MyBinary(bytes), MongoDBBase.convertBsonValue(binFields, MyBinary.class));
        binFields.put("type", 128);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(binFields, MyBinary.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(new BsonBinary((byte) 128, bytes), MyBinary.class));
        binFields.put("type", "bad");
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(binFields, Binary.class));
    }

    @Test
    void legacyCodeWithScopeDocumentAndEmbeddedDocumentReadAsCodeWithScope() {
        final BsonDocument legacyBson = new BsonDocument("code", new BsonString("f()")).append("scope", new BsonDocument("x", new BsonInt32(1)));
        final CodeWithScope expected = new CodeWithScope("f()", new Document("x", 1));

        assertAll(() -> assertEquals(expected, decode(Code.class, legacyBson)), () -> assertEquals(expected, decode(CodeWithScope.class, legacyBson)),
                () -> assertEquals(new Code("f()"), decode(Code.class, new BsonDocument("code", new BsonString("f()")))),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> decode(Code.class, new BsonDocument("code", new BsonString("f()")).append("scope", new BsonInt32(1)))));

        final Document legacy = new Document("code", "f()").append("scope", new Document("x", 1));
        final CodeBean bean = MongoDBBase.toEntity(new Document("code", legacy).append("codes", List.of(legacy, new Document("code", "g()")))
                .append("withScope", legacy)
                .append("maybeCode", legacy)
                .append("other", legacy), CodeBean.class);

        assertAll(() -> assertEquals(expected, MongoDBBase.convertBsonValue(legacy, Code.class)),
                () -> assertEquals(expected, MongoDBBase.convertBsonValue(legacy, CodeWithScope.class)),
                () -> assertEquals(expected, MongoDBBase.readRow(new Document("c", legacy), Code.class)), () -> assertEquals(expected, bean.getCode()),
                () -> assertEquals(expected, bean.getCodes().get(0)), () -> assertEquals(new Code("g()"), bean.getCodes().get(1)),
                () -> assertEquals(Code.class, bean.getCodes().get(1).getClass()), () -> assertEquals(expected, bean.getWithScope()),
                () -> assertEquals(Optional.of(expected), bean.getMaybeCode()), () -> assertEquals(legacy, bean.getOther()),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(legacy, Binary.class)));
    }

    @Test
    void generalCodecCoversDeepSubclassHierarchyNullContextsLegacyDocumentRejectionsAndLocaleEdges() throws Exception {
        // 2-level user Binary subclass (L8964) and null EncoderContext on CodeWithScope (L9049, L9055, L9059)
        final GrandChildBinary grand = new GrandChildBinary((byte) 0, new byte[] { 1, 2 });
        final BsonValue encodedGrand = encode(GrandChildBinary.class, grand);
        assertEquals(grand, decode(GrandChildBinary.class, encodedGrand));

        final MongoDBBase.GeneralCodec<Code> codeCodec = new MongoDBBase.GeneralCodec<>(Code.class, MongoDBBase.codecRegistry);
        final BsonDocument holder = new BsonDocument();
        try (BsonDocumentWriter writer = new BsonDocumentWriter(holder)) {
            writer.writeStartDocument();
            writer.writeName("v");
            codeCodec.encode(writer, new CodeWithScope("f()", new Document("k", 1)), null);
            writer.writeEndDocument();
        }
        assertEquals(new BsonJavaScriptWithScope("f()", new BsonDocument("k", new BsonInt32(1))), holder.get("v"));

        // GeneralCodec.encode with null on BsonValue class (L9049) & BsonInt32 on BsonValue codec (L9055)
        final MongoDBBase.GeneralCodec<Binary> binaryCodec = new MongoDBBase.GeneralCodec<>(Binary.class, MongoDBBase.codecRegistry);
        assertThrows(RuntimeException.class, () -> {
            try (BsonDocumentWriter writer = new BsonDocumentWriter(new BsonDocument())) {
                writer.writeStartDocument();
                writer.writeName("v");
                binaryCodec.encode(writer, null, EncoderContext.builder().build());
                writer.writeEndDocument();
            }
        });
        assertEquals(new BsonInt32(7), encode(BsonValue.class, new BsonInt32(7)));

        // Non-bean BsonValue (BsonNull / BsonMinKey) receiving non-empty document hits checkOwnPropertyDocument beanInfo==null (L9321-9332)
        // RawBsonArray receiving a BsonDocument hits L9283 (!isBsonContainerClass == false)
        assertThrows(IllegalArgumentException.class, () -> decode(BsonNull.class, new BsonDocument("x", new BsonInt32(1))));
        assertThrows(IllegalArgumentException.class, () -> decode(BsonMinKey.class, new BsonDocument("x", new BsonInt32(1))));
        assertThrows(IllegalArgumentException.class, () -> decode(RawBsonArray.class, new BsonDocument("x", new BsonInt32(1))));

        // RawBsonDocument top-level decode with fresh BsonDocumentReader (L9246)
        final MongoDBBase.GeneralCodec<org.bson.RawBsonDocument> rawDocCodec = new MongoDBBase.GeneralCodec<>(org.bson.RawBsonDocument.class,
                MongoDBBase.codecRegistry);
        try (BsonDocumentReader reader = new BsonDocumentReader(new BsonDocument("a", new BsonInt32(1)))) {
            assertEquals(new BsonDocument("a", new BsonInt32(1)), rawDocCodec.decode(reader, null));
        }

        // readBeanDocument legacy shape edge rejections (L9359-9388)
        assertEquals(new BsonDateTime(42L), decode(BsonDateTime.class, new BsonDocument("value", new BsonInt32(42))));
        assertThrows(IllegalArgumentException.class, () -> decode(BsonDateTime.class, new BsonDocument("other", new BsonInt32(1))));
        assertThrows(IllegalArgumentException.class, () -> decode(BsonDateTime.class, new BsonDocument("value", new BsonString("bad"))));
        assertThrows(IllegalArgumentException.class,
                () -> decode(BsonDateTime.class, new BsonDocument("value", new BsonInt64(1)).append("extra", new BsonInt32(2))));
        assertThrows(IllegalArgumentException.class, () -> decode(BsonJavaScript.class, new BsonDocument("code", new BsonInt32(1))));
        assertThrows(IllegalArgumentException.class, () -> decode(BsonJavaScript.class, new BsonDocument("other", new BsonString("x"))));
        assertThrows(IllegalArgumentException.class,
                () -> decode(BsonJavaScript.class, new BsonDocument("code", new BsonString("x")).append("extra", new BsonInt32(1))));
        assertThrows(IllegalArgumentException.class, () -> decode(BsonSymbol.class, new BsonDocument("symbol", new BsonInt32(1))));
        assertThrows(IllegalArgumentException.class,
                () -> decode(BsonSymbol.class, new BsonDocument("symbol", new BsonString("s")).append("extra", new BsonInt32(1))));
        assertThrows(IllegalArgumentException.class, () -> decode(BsonRegularExpression.class, new BsonDocument("pattern", new BsonString("a"))));
        assertThrows(IllegalArgumentException.class,
                () -> decode(BsonRegularExpression.class, new BsonDocument("pattern", new BsonString("a")).append("options", new BsonInt32(1))));
        assertThrows(IllegalArgumentException.class,
                () -> decode(BsonRegularExpression.class, new BsonDocument("pattern", new BsonInt32(1)).append("options", new BsonString("i"))));
        assertThrows(IllegalArgumentException.class, () -> decode(BsonBinary.class, new BsonDocument("type", new BsonInt32(0))));
        assertThrows(IllegalArgumentException.class, () -> decode(BsonBinary.class, new BsonDocument("x", new BsonInt32(0)).append("y", new BsonInt32(1))));
        assertThrows(IllegalArgumentException.class,
                () -> decode(BsonBinary.class, new BsonDocument("type", new BsonInt32(0)).append("other", new BsonInt32(1))));
        assertThrows(IllegalArgumentException.class,
                () -> decode(BsonBinary.class, new BsonDocument("type", new BsonInt32(-129)).append("data", new BsonBinary(new byte[] { 1 }))));
        assertThrows(IllegalArgumentException.class,
                () -> decode(BsonBinary.class, new BsonDocument("type", new BsonInt32(256)).append("data", new BsonBinary(new byte[] { 1 }))));
        assertThrows(IllegalArgumentException.class,
                () -> decode(BsonBinary.class, new BsonDocument("type", new BsonString("0")).append("data", new BsonBinary(new byte[] { 1 }))));
        assertThrows(IllegalArgumentException.class,
                () -> decode(BsonBinary.class, new BsonDocument("type", new BsonInt32(0)).append("data", new BsonString("bad"))));
        assertThrows(IllegalArgumentException.class, () -> decode(BsonJavaScriptWithScope.class, new BsonDocument("code", new BsonString("x"))));
        assertThrows(IllegalArgumentException.class,
                () -> decode(BsonJavaScriptWithScope.class, new BsonDocument("other", new BsonString("x")).append("scope", new BsonDocument())));
        assertThrows(IllegalArgumentException.class,
                () -> decode(BsonJavaScriptWithScope.class, new BsonDocument("code", new BsonString("x")).append("scope", new BsonString("bad"))));
        assertThrows(IllegalArgumentException.class,
                () -> decode(BsonJavaScriptWithScope.class, new BsonDocument("code", new BsonInt32(1)).append("scope", new BsonDocument())));
        assertThrows(IllegalArgumentException.class,
                () -> decode(Code.class, new BsonDocument("other", new BsonString("x")).append("scope", new BsonDocument())));
        assertThrows(IllegalArgumentException.class, () -> decode(Code.class, new BsonDocument("code", new BsonInt32(1)).append("scope", new BsonDocument())));
        assertThrows(IllegalArgumentException.class, () -> decode(BsonDbPointer.class, new BsonDocument("namespace", new BsonString("ns"))));
        assertThrows(IllegalArgumentException.class,
                () -> decode(BsonDbPointer.class, new BsonDocument("namespace", new BsonString("ns")).append("id", new BsonString("bad"))));
        assertThrows(IllegalArgumentException.class,
                () -> decode(BsonDbPointer.class, new BsonDocument("namespace", new BsonInt32(1)).append("id", new BsonObjectId(new ObjectId()))));

        // parseLegacyContainerText / unwrapLegacyValue / legacyBinary edges (L9455, L9534-9559)
        final BsonJavaScriptWithScope sampleJsScope = new BsonJavaScriptWithScope("f()", new BsonDocument("a", new BsonInt32(1)));
        assertArrayEquals(new BsonJavaScriptWithScope[] { sampleJsScope },
                MongoDBBase.convertBsonValue("[" + com.landawn.abacus.util.N.stringOf(sampleJsScope) + "]", BsonJavaScriptWithScope[].class));
        final var parseLegacy = MongoDBBase.GeneralCodec.class.getDeclaredMethod("parseLegacyContainerText", String.class, Class.class);
        parseLegacy.setAccessible(true);
        assertNull(parseLegacy.invoke(null, "not-json", BsonJavaScriptWithScope.class));
        assertThrows(IllegalArgumentException.class, () -> decode(BsonJavaScriptWithScope.class, new BsonString("not-json")));
        assertThrows(IllegalArgumentException.class, () -> decode(BsonDocument.class, new BsonString("{\"a\":{\"pattern\":\"x\",\"options\":1}}")));
        assertThrows(IllegalArgumentException.class, () -> decode(BsonDocument.class, new BsonString("{\"a\":{\"type\":0,\"data\":\"bad\"}}")));
        assertThrows(IllegalArgumentException.class, () -> decode(BsonDocument.class, new BsonString("{\"a\":{\"code\":\"x\",\"scope\":1}}")));
        assertThrows(IllegalArgumentException.class, () -> decode(BsonDocument.class, new BsonString("{\"a\":{\"namespace\":\"ns\",\"id\":1}}")));
        assertThrows(IllegalArgumentException.class, () -> decode(BsonDocument.class, new BsonString("{\"a\":{\"namespace\":\"ns\",\"id\":\"not-hex\"}}")));
        assertThrows(IllegalArgumentException.class, () -> decode(BsonDocument.class, new BsonString("{\"a\":{\"type\":200,\"data\":[1]}}")));
        assertThrows(IllegalArgumentException.class, () -> decode(BsonDocument.class, new BsonString("{\"a\":{\"type\":-200,\"data\":[1]}}")));
        assertThrows(IllegalArgumentException.class, () -> decode(BsonDocument.class, new BsonString("{\"a\":{\"type\":0,\"data\":[\"bad\"]}}")));
        assertThrows(IllegalArgumentException.class, () -> decode(BsonDocument.class, new BsonString("{\"a\":{\"type\":0,\"data\":[200]}}")));
        assertThrows(IllegalArgumentException.class, () -> decode(BsonDocument.class, new BsonString("{\"a\":{\"type\":0,\"data\":[-200]}}")));

        // valueOfText primitive class (L9651), ByteBuffer[] (L9648), YearMonth 5-digit & negative (L9678), MaxKey mismatch (L9699)
        assertEquals(42, decode(int.class, new BsonString("42")));
        final ByteBuffer[] bufs = decode(ByteBuffer[].class, new BsonString("[\"AQI=\"]"));
        assertEquals(1, bufs.length);
        assertEquals(2, bufs[0].remaining());
        assertEquals(YearMonth.of(10000, 1), decode(YearMonth.class, new BsonString("10000-01")));
        assertEquals(YearMonth.of(10000, 1), decode(YearMonth.class, new BsonString("+10000-01")));
        assertEquals(YearMonth.of(-1, 1), decode(YearMonth.class, new BsonString("-0001-01")));
        assertThrows(IllegalArgumentException.class, () -> decode(org.bson.types.MaxKey.class, new BsonString("not-max")));

        // parseLocale edge spellings (L10255, L10272, L10273, L10299)
        assertThrows(IllegalArgumentException.class, () -> decode(Locale.class, new BsonString("#Latn")));
        assertThrows(IllegalArgumentException.class, () -> decode(Locale.class, new BsonString("en#Latn")));
        assertThrows(IllegalArgumentException.class, () -> decode(Locale.class, new BsonString("en_#1234")));
        assertThrows(IllegalArgumentException.class, () -> decode(Locale.class, new BsonString("en_us_#Latn")));

        // Legacy BSONTimestamp out-of-int-range year (2050) & DST gap time (L9886)
        assertThrows(IllegalArgumentException.class, () -> decode(BSONTimestamp.class, new BsonString("TS time:Sat Jan 01 00:00:00 UTC 2050 inc:1")));
        assertThrows(IllegalArgumentException.class, () -> decode(BSONTimestamp.class, new BsonString("TS time:Sun Mar 10 02:30:00 PDT 2024 inc:1")));

        // Abstract subclasses (L10397, L10425), Binary fallback constructor after mutating (byte,byte[]) (L10434, L10466),
        // and mutating Code/Symbol/CodeWithScope subclasses (L10468-10497)
        assertThrows(IllegalArgumentException.class, () -> decode(AbstractBinarySub.class, new BsonBinary(new byte[] { 1 })));
        assertThrows(IllegalArgumentException.class, () -> decode(AbstractCodeSub.class, new BsonJavaScript("f()")));
        final FallbackBinarySub fallbackBin = decode(FallbackBinarySub.class, new BsonBinary((byte) 0, new byte[] { 1, 2 }));
        assertArrayEquals(new byte[] { 1, 2 }, fallbackBin.getData());
        assertThrows(IllegalArgumentException.class, () -> decode(MutatingBinaryTypeSub.class, new BsonBinary((byte) 1, new byte[] { 1 })));
        assertThrows(IllegalArgumentException.class, () -> decode(MutatingCodeSub.class, new BsonJavaScript("f()")));
        assertThrows(IllegalArgumentException.class, () -> decode(MutatingSymbolSub.class, new BsonSymbol("sym")));
        assertThrows(IllegalArgumentException.class,
                () -> decode(MutatingScopeCodeTextSub.class, new BsonJavaScriptWithScope("f()", new BsonDocument("a", new BsonInt32(1)))));
        assertThrows(IllegalArgumentException.class,
                () -> decode(MutatingScopeSizeSub.class, new BsonJavaScriptWithScope("f()", new BsonDocument("a", new BsonInt32(1)))));
        assertThrows(IllegalArgumentException.class, () -> decode(MutatingScopeListSizeSub.class,
                new BsonJavaScriptWithScope("f()", new BsonDocument("a", new BsonArray(List.of(new BsonInt32(1)))))));
        assertThrows(IllegalArgumentException.class, () -> decode(MutatingScopeListTypeSub.class,
                new BsonJavaScriptWithScope("f()", new BsonDocument("a", new BsonArray(List.of(new BsonInt32(1)))))));
        assertThrows(IllegalArgumentException.class, () -> decode(MutatingScopeMapTypeSub.class,
                new BsonJavaScriptWithScope("f()", new BsonDocument("nested", new BsonDocument("k", new BsonInt32(1))))));
    }

    // ---- Helpers ----

    private static BsonValue encode(final Class<?> cls, final Object value) {
        return MongoDBBaseTestFixtures.generalCodecEncode(cls, value);
    }

    private static <T> T decode(final Class<T> cls, final BsonValue value) {
        return MongoDBBaseTestFixtures.generalCodecDecode(cls, value);
    }

    private static BsonDocument encodeDoc(final Document doc) {
        return MongoDBBaseTestFixtures.encodeDocument(doc);
    }

    private static Document decodeDoc(final BsonDocument bson) {
        return MongoDBBaseTestFixtures.decodeDocument(bson);
    }

    private static BsonValue encodeFieldValue(final CodecRegistry registry, final Object value) {
        final BsonDocument written = new BsonDocument();
        registry.get(Document.class).encode(new BsonDocumentWriter(written), new Document("v", value), EncoderContext.builder().build());
        return written.get("v");
    }

    private static BsonValue storedComponent(final Object value, final CodecRegistry registry) {
        final ObjectRecordHolder holder = new ObjectRecordHolder();
        holder.setRec(new ObjectRecord(value));
        final BsonDocument out = new BsonDocument();
        registry.get(Document.class).encode(new BsonDocumentWriter(out), MongoDBBase.toDocument(holder), EncoderContext.builder().build());
        return out.getDocument("rec").get("value");
    }

    private static <T> List<T> decodeArrayWith(final BsonArray array, final Class<T> cls) {
        final Codec<T> codec = MongoDBBase.codecRegistry.get(cls);
        final DecoderContext ctx = DecoderContext.builder().build();
        final BsonDocumentReader reader = new BsonDocumentReader(new BsonDocument("arr", array));
        reader.readStartDocument();
        reader.readName();
        reader.readStartArray();
        final List<T> result = new ArrayList<>();
        while (reader.readBsonType() != org.bson.BsonType.END_OF_DOCUMENT) {
            result.add(codec.decode(reader, ctx));
        }
        reader.readEndArray();
        reader.readEndDocument();
        return result;
    }

    private static void assertExactlyIllegalArgument(final Class<?> cls, final String text) {
        MongoDBBaseTestFixtures.assertExactlyIllegalArgument(() -> decode(cls, new BsonString(text)));
    }

    private static String nested(final int depth) {
        return "{\"a\": ".repeat(depth) + "{}" + "}".repeat(depth);
    }

    private static String describe(final Pattern pattern) {
        return pattern == null ? null : pattern.pattern() + "/" + pattern.flags();
    }

    private static String timestampTextWrittenIn(final String zone, final int time) {
        final TimeZone original = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone(zone));
            return new BSONTimestamp(time, 3).toString();
        } finally {
            TimeZone.setDefault(original);
        }
    }

    private static BSONTimestamp decodeTimestampTextIn(final String readerZone, final String text) {
        final TimeZone original = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone(readerZone));
            return decode(BSONTimestamp.class, new BsonString(text));
        } finally {
            TimeZone.setDefault(original);
        }
    }

    private static int epochSecond(final String localDateTime, final String zone) {
        return (int) LocalDateTime.parse(localDateTime).atZone(ZoneId.of(zone)).toEpochSecond();
    }

    // ---- Fixture types ----

    public record DateRecord(java.sql.Timestamp at, java.sql.Date day, Date date) {
    }

    private static <T extends Date> T decodeDate(final Codec<T> codec, final Date stored) {
        final BsonDocumentReader reader = new BsonDocumentReader(new BsonDocument("v", new BsonDateTime(stored.getTime())));
        reader.readStartDocument();
        reader.readName();
        return codec.decode(reader, DecoderContext.builder().build());
    }

    static class InitTrap {
        static {
            initTrapInitialised = true;
        }
    }

    public enum Color {
        RED, GREEN
    }

    public static class ColorHolder {
        private Color color;

        public Color getColor() {
            return color;
        }

        public void setColor(final Color color) {
            this.color = color;
        }
    }

    public static class NameBean {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class UuidHolder {
        private UUID key;

        public UUID getKey() {
            return key;
        }

        public void setKey(final UUID key) {
            this.key = key;
        }
    }

    public static class WrapperEntity {
        private u.Optional<String> opt;
        private Optional<String> jdkOpt;
        private u.Nullable<String> nullable;
        private u.OptionalInt optInt;
        private OptionalLong jdkOptLong;
        private Holder<String> holder;
        private u.Optional<String> present;

        public u.Optional<String> getOpt() {
            return opt;
        }

        public void setOpt(final u.Optional<String> opt) {
            this.opt = opt;
        }

        public Optional<String> getJdkOpt() {
            return jdkOpt;
        }

        public void setJdkOpt(final Optional<String> jdkOpt) {
            this.jdkOpt = jdkOpt;
        }

        public u.Nullable<String> getNullable() {
            return nullable;
        }

        public void setNullable(final u.Nullable<String> nullable) {
            this.nullable = nullable;
        }

        public u.OptionalInt getOptInt() {
            return optInt;
        }

        public void setOptInt(final u.OptionalInt optInt) {
            this.optInt = optInt;
        }

        public OptionalLong getJdkOptLong() {
            return jdkOptLong;
        }

        public void setJdkOptLong(final OptionalLong jdkOptLong) {
            this.jdkOptLong = jdkOptLong;
        }

        public Holder<String> getHolder() {
            return holder;
        }

        public void setHolder(final Holder<String> holder) {
            this.holder = holder;
        }

        public u.Optional<String> getPresent() {
            return present;
        }

        public void setPresent(final u.Optional<String> present) {
            this.present = present;
        }
    }

    public static class WrapperPositions {
        private u.Nullable<String> nullOfNull;
        private u.OptionalBoolean optBool;
        private u.OptionalDouble optDouble;
        private OptionalInt jdkOptInt;
        private OptionalDouble jdkOptDouble;
        private u.Optional<String>[] array;
        private List<u.Optional<String>> list;
        private Map<String, u.Optional<String>> map;

        public u.Nullable<String> getNullOfNull() {
            return nullOfNull;
        }

        public void setNullOfNull(final u.Nullable<String> nullOfNull) {
            this.nullOfNull = nullOfNull;
        }

        public u.OptionalBoolean getOptBool() {
            return optBool;
        }

        public void setOptBool(final u.OptionalBoolean optBool) {
            this.optBool = optBool;
        }

        public u.OptionalDouble getOptDouble() {
            return optDouble;
        }

        public void setOptDouble(final u.OptionalDouble optDouble) {
            this.optDouble = optDouble;
        }

        public OptionalInt getJdkOptInt() {
            return jdkOptInt;
        }

        public void setJdkOptInt(final OptionalInt jdkOptInt) {
            this.jdkOptInt = jdkOptInt;
        }

        public OptionalDouble getJdkOptDouble() {
            return jdkOptDouble;
        }

        public void setJdkOptDouble(final OptionalDouble jdkOptDouble) {
            this.jdkOptDouble = jdkOptDouble;
        }

        public u.Optional<String>[] getArray() {
            return array;
        }

        public void setArray(final u.Optional<String>[] array) {
            this.array = array;
        }

        public List<u.Optional<String>> getList() {
            return list;
        }

        public void setList(final List<u.Optional<String>> list) {
            this.list = list;
        }

        public Map<String, u.Optional<String>> getMap() {
            return map;
        }

        public void setMap(final Map<String, u.Optional<String>> map) {
            this.map = map;
        }
    }

    public record ValueRecord(String name, Object payload, Number num, Map<String, Object> attrs, List<Object> items) {
    }

    public static class RecordHolder {
        private ValueRecord rec;

        public ValueRecord getRec() {
            return rec;
        }

        public void setRec(final ValueRecord rec) {
            this.rec = rec;
        }
    }

    public record ObjectRecord(Object value) {
    }

    public static class ObjectRecordHolder {
        private ObjectRecord rec;
        private ObjectRecord[] recs;

        public ObjectRecord getRec() {
            return rec;
        }

        public void setRec(final ObjectRecord rec) {
            this.rec = rec;
        }

        public ObjectRecord[] getRecs() {
            return recs;
        }

        public void setRecs(final ObjectRecord[] recs) {
            this.recs = recs;
        }
    }

    public record PatternRecord(Pattern p) {
    }

    public static class PatternEntity {
        private Pattern pattern;
        private List<Pattern> patterns;
        private Map<String, Pattern> byName;
        private PatternRecord rec;

        public Pattern getPattern() {
            return pattern;
        }

        public void setPattern(final Pattern pattern) {
            this.pattern = pattern;
        }

        public List<Pattern> getPatterns() {
            return patterns;
        }

        public void setPatterns(final List<Pattern> patterns) {
            this.patterns = patterns;
        }

        public Map<String, Pattern> getByName() {
            return byName;
        }

        public void setByName(final Map<String, Pattern> byName) {
            this.byName = byName;
        }

        public PatternRecord getRec() {
            return rec;
        }

        public void setRec(final PatternRecord rec) {
            this.rec = rec;
        }
    }

    public static class PatternArrayHolder {
        private Pattern[] patterns;

        public Pattern[] getPatterns() {
            return patterns;
        }

        public void setPatterns(final Pattern[] patterns) {
            this.patterns = patterns;
        }
    }

    public static class ValueTypeEntity {
        private ByteBuffer buffer;
        private GregorianCalendar calendar;

        public ByteBuffer getBuffer() {
            return buffer;
        }

        public void setBuffer(final ByteBuffer buffer) {
            this.buffer = buffer;
        }

        public GregorianCalendar getCalendar() {
            return calendar;
        }

        public void setCalendar(final GregorianCalendar calendar) {
            this.calendar = calendar;
        }
    }

    public static class ArrayInner {
        private String name;
        private String[] tags;
        private ByteBuffer[] bufs;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public String[] getTags() {
            return tags;
        }

        public void setTags(final String[] tags) {
            this.tags = tags;
        }

        public ByteBuffer[] getBufs() {
            return bufs;
        }

        public void setBufs(final ByteBuffer[] bufs) {
            this.bufs = bufs;
        }
    }

    public record ArrayRecord(String name, String[] tags, int[] nums, ByteBuffer[] bufs) {
    }

    public static class ArrayEntity {
        private String[] tags;
        private Object[] objs;
        private Integer[] boxedInts;
        private int[] ints;
        private long[] longs;
        private double[] doubles;
        private float[] floats;
        private short[] shorts;
        private byte[] bytes;
        private Byte[] boxedBytes;
        private boolean[] bools;
        private char[] chars;
        private Character[] boxedChars;
        private ByteBuffer[] bufs;
        private byte[][] chunks;
        private ArrayInner[] inners;
        private String[][] nested;
        private int[][] nestedInts;
        private List<String[]> rows;
        private Map<String, String[]> byKey;
        private List<int[]> intRows;
        private ArrayInner inner;
        private ArrayRecord rec;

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

        public Integer[] getBoxedInts() {
            return boxedInts;
        }

        public void setBoxedInts(final Integer[] boxedInts) {
            this.boxedInts = boxedInts;
        }

        public int[] getInts() {
            return ints;
        }

        public void setInts(final int[] ints) {
            this.ints = ints;
        }

        public long[] getLongs() {
            return longs;
        }

        public void setLongs(final long[] longs) {
            this.longs = longs;
        }

        public double[] getDoubles() {
            return doubles;
        }

        public void setDoubles(final double[] doubles) {
            this.doubles = doubles;
        }

        public float[] getFloats() {
            return floats;
        }

        public void setFloats(final float[] floats) {
            this.floats = floats;
        }

        public short[] getShorts() {
            return shorts;
        }

        public void setShorts(final short[] shorts) {
            this.shorts = shorts;
        }

        public byte[] getBytes() {
            return bytes;
        }

        public void setBytes(final byte[] bytes) {
            this.bytes = bytes;
        }

        public Byte[] getBoxedBytes() {
            return boxedBytes;
        }

        public void setBoxedBytes(final Byte[] boxedBytes) {
            this.boxedBytes = boxedBytes;
        }

        public boolean[] getBools() {
            return bools;
        }

        public void setBools(final boolean[] bools) {
            this.bools = bools;
        }

        public char[] getChars() {
            return chars;
        }

        public void setChars(final char[] chars) {
            this.chars = chars;
        }

        public Character[] getBoxedChars() {
            return boxedChars;
        }

        public void setBoxedChars(final Character[] boxedChars) {
            this.boxedChars = boxedChars;
        }

        public ByteBuffer[] getBufs() {
            return bufs;
        }

        public void setBufs(final ByteBuffer[] bufs) {
            this.bufs = bufs;
        }

        public byte[][] getChunks() {
            return chunks;
        }

        public void setChunks(final byte[][] chunks) {
            this.chunks = chunks;
        }

        public ArrayInner[] getInners() {
            return inners;
        }

        public void setInners(final ArrayInner[] inners) {
            this.inners = inners;
        }

        public String[][] getNested() {
            return nested;
        }

        public void setNested(final String[][] nested) {
            this.nested = nested;
        }

        public int[][] getNestedInts() {
            return nestedInts;
        }

        public void setNestedInts(final int[][] nestedInts) {
            this.nestedInts = nestedInts;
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

        public List<int[]> getIntRows() {
            return intRows;
        }

        public void setIntRows(final List<int[]> intRows) {
            this.intRows = intRows;
        }

        public ArrayInner getInner() {
            return inner;
        }

        public void setInner(final ArrayInner inner) {
            this.inner = inner;
        }

        public ArrayRecord getRec() {
            return rec;
        }

        public void setRec(final ArrayRecord rec) {
            this.rec = rec;
        }
    }

    public static class TextBean {
        private OffsetTime offsetTime;
        private Period period;
        private Year year;
        private YearMonth yearMonth;
        private MonthDay monthDay;
        private ZoneId zoneId;
        private ZoneOffset zoneOffset;
        private Locale locale;
        private Charset charset;
        private BitSet bitSet;
        private List<Year> years;
        private List<ZoneId> zones;

        public OffsetTime getOffsetTime() {
            return offsetTime;
        }

        public void setOffsetTime(final OffsetTime v) {
            offsetTime = v;
        }

        public Period getPeriod() {
            return period;
        }

        public void setPeriod(final Period v) {
            period = v;
        }

        public Year getYear() {
            return year;
        }

        public void setYear(final Year v) {
            year = v;
        }

        public YearMonth getYearMonth() {
            return yearMonth;
        }

        public void setYearMonth(final YearMonth v) {
            yearMonth = v;
        }

        public MonthDay getMonthDay() {
            return monthDay;
        }

        public void setMonthDay(final MonthDay v) {
            monthDay = v;
        }

        public ZoneId getZoneId() {
            return zoneId;
        }

        public void setZoneId(final ZoneId v) {
            zoneId = v;
        }

        public ZoneOffset getZoneOffset() {
            return zoneOffset;
        }

        public void setZoneOffset(final ZoneOffset v) {
            zoneOffset = v;
        }

        public Locale getLocale() {
            return locale;
        }

        public void setLocale(final Locale v) {
            locale = v;
        }

        public Charset getCharset() {
            return charset;
        }

        public void setCharset(final Charset v) {
            charset = v;
        }

        public BitSet getBitSet() {
            return bitSet;
        }

        public void setBitSet(final BitSet v) {
            bitSet = v;
        }

        public List<Year> getYears() {
            return years;
        }

        public void setYears(final List<Year> v) {
            years = v;
        }

        public List<ZoneId> getZones() {
            return zones;
        }

        public void setZones(final List<ZoneId> v) {
            zones = v;
        }
    }

    public static class TimeBean {
        private Year year;
        private ZoneOffset offset;
        private ZoneId zone;
        private YearMonth month;
        private List<Year> years;
        private Optional<Year> maybeYear;

        public Year getYear() {
            return year;
        }

        public void setYear(final Year v) {
            year = v;
        }

        public ZoneOffset getOffset() {
            return offset;
        }

        public void setOffset(final ZoneOffset v) {
            offset = v;
        }

        public ZoneId getZone() {
            return zone;
        }

        public void setZone(final ZoneId v) {
            zone = v;
        }

        public YearMonth getMonth() {
            return month;
        }

        public void setMonth(final YearMonth v) {
            month = v;
        }

        public List<Year> getYears() {
            return years;
        }

        public void setYears(final List<Year> v) {
            years = v;
        }

        public Optional<Year> getMaybeYear() {
            return maybeYear;
        }

        public void setMaybeYear(final Optional<Year> v) {
            maybeYear = v;
        }
    }

    public record TimeRecord(Year year, ZoneOffset offset) {
    }

    public static class ValidatedBinary extends Binary {
        private static final long serialVersionUID = 1L;

        public ValidatedBinary(final byte[] data) throws IOException {
            super(data);
            if (data.length == 0) {
                throw new IllegalArgumentException("empty binary");
            }
            if (data[0] != 1) {
                throw new IOException("unknown format");
            }
        }
    }

    public static class MyBinary extends Binary {
        private static final long serialVersionUID = 1L;

        public MyBinary(final byte[] data) {
            super(data);
        }
    }

    public static class TypedBinary extends Binary {
        private static final long serialVersionUID = 1L;

        public TypedBinary(final byte type, final byte[] data) {
            super(type, data);
        }
    }

    public static class NoStateCtorBinary extends Binary {
        private static final long serialVersionUID = 1L;

        public NoStateCtorBinary() {
            super(new byte[0]);
        }
    }

    public static class MyCode extends Code {
        private static final long serialVersionUID = 1L;

        public MyCode(final String code) {
            super(code);
        }
    }

    public static class MySymbol extends Symbol {
        private static final long serialVersionUID = 1L;

        public MySymbol(final String symbol) {
            super(symbol);
        }
    }

    public static class MyCodeWithScope extends CodeWithScope {
        private static final long serialVersionUID = 1L;

        public MyCodeWithScope(final String code, final Document scope) {
            super(code, scope);
        }
    }

    public static class SubclassHolder {
        private MyBinary binary;
        private List<MyBinary> binaries;
        private MyCode code;

        public MyBinary getBinary() {
            return binary;
        }

        public void setBinary(final MyBinary v) {
            binary = v;
        }

        public List<MyBinary> getBinaries() {
            return binaries;
        }

        public void setBinaries(final List<MyBinary> v) {
            binaries = v;
        }

        public MyCode getCode() {
            return code;
        }

        public void setCode(final MyCode v) {
            code = v;
        }
    }

    public static class CodeBean {
        private Code code;
        private List<Code> codes;
        private CodeWithScope withScope;
        private Optional<Code> maybeCode;
        private Object other;

        public Code getCode() {
            return code;
        }

        public void setCode(final Code v) {
            code = v;
        }

        public List<Code> getCodes() {
            return codes;
        }

        public void setCodes(final List<Code> v) {
            codes = v;
        }

        public CodeWithScope getWithScope() {
            return withScope;
        }

        public void setWithScope(final CodeWithScope v) {
            withScope = v;
        }

        public Optional<Code> getMaybeCode() {
            return maybeCode;
        }

        public void setMaybeCode(final Optional<Code> v) {
            maybeCode = v;
        }

        public Object getOther() {
            return other;
        }

        public void setOther(final Object v) {
            other = v;
        }
    }

    public static class ChildBinary extends Binary {
        private static final long serialVersionUID = 1L;

        public ChildBinary(final byte type, final byte[] data) {
            super(type, data);
        }
    }

    public static class GrandChildBinary extends ChildBinary {
        private static final long serialVersionUID = 1L;

        public GrandChildBinary(final byte type, final byte[] data) {
            super(type, data);
        }
    }

    public abstract static class AbstractBinarySub extends Binary {
        private static final long serialVersionUID = 1L;

        protected AbstractBinarySub(final byte type, final byte[] data) {
            super(type, data);
        }
    }

    public abstract static class AbstractCodeSub extends Code {
        private static final long serialVersionUID = 1L;

        protected AbstractCodeSub(final String code) {
            super(code);
        }
    }

    public static class FallbackBinarySub extends Binary {
        private static final long serialVersionUID = 1L;

        public FallbackBinarySub(final byte type, final byte[] data) {
            super((byte) (type + 1), data);
        }

        public FallbackBinarySub(final byte[] data) {
            super(data);
        }
    }

    public static class MutatingBinaryTypeSub extends Binary {
        private static final long serialVersionUID = 1L;

        public MutatingBinaryTypeSub(final byte type, final byte[] data) {
            super(type, new byte[] { 99 });
        }
    }

    public static class MutatingCodeSub extends Code {
        private static final long serialVersionUID = 1L;

        public MutatingCodeSub(final String code) {
            super(code + "!");
        }
    }

    public static class MutatingSymbolSub extends Symbol {
        public MutatingSymbolSub(final String symbol) {
            super(symbol + "!");
        }
    }

    public static class MutatingScopeCodeTextSub extends CodeWithScope {
        private static final long serialVersionUID = 1L;

        public MutatingScopeCodeTextSub(final String code, final Document scope) {
            super(code + "!", scope);
        }
    }

    public static class MutatingScopeSizeSub extends CodeWithScope {
        private static final long serialVersionUID = 1L;

        public MutatingScopeSizeSub(final String code, final Document scope) {
            super(code, new Document(scope).append("extra", 2));
        }
    }

    public static class MutatingScopeListSizeSub extends CodeWithScope {
        private static final long serialVersionUID = 1L;

        public MutatingScopeListSizeSub(final String code, final Document scope) {
            super(code, new Document("a", List.of(1, 2)));
        }
    }

    public static class MutatingScopeListTypeSub extends CodeWithScope {
        private static final long serialVersionUID = 1L;

        public MutatingScopeListTypeSub(final String code, final Document scope) {
            super(code, new Document("a", "not-a-list"));
        }
    }

    public static class MutatingScopeMapTypeSub extends CodeWithScope {
        private static final long serialVersionUID = 1L;

        public MutatingScopeMapTypeSub(final String code, final Document scope) {
            super(code, new Document("nested", "not-a-map"));
        }
    }
}
