/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import org.bson.BsonBinary;
import org.bson.BsonDocument;
import org.bson.BsonDocumentReader;
import org.bson.BsonDocumentWriter;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.codecs.Codec;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.EncoderContext;
import org.bson.codecs.configuration.CodecRegistry;
import org.bson.conversions.Bson;
import org.bson.types.Binary;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.util.N;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;

class MongoBuilderCodecTest {
    @Test
    void wholeDocumentUpdatesKeepTheirOperatorAndShareTheNestedInput() {
        final var iterator = List.of(1, 2).iterator();
        final Iterable<Integer> values = () -> iterator;
        final Bson fields = Filters.in("codes", values);
        final Bson update = Updates.combine(Updates.set(fields), Updates.setOnInsert(fields));
        final BsonDocument expected = BsonDocument.parse("""
                {"$set":{"codes":{"$in":[1,2]}}, "$setOnInsert":{"codes":{"$in":[1,2]}}}
                """);
        assertEquals(expected, BsonDocument.parse(MongoDBBase.toJson(update)));
    }

    @Test
    void circularCombinedUpdatesFailWithoutAffectingTheNextWrite() {
        final List<Bson> children = new ArrayList<>();
        final Bson update = Updates.combine(children);
        children.add(Updates.set("x", 1));
        children.add(update);
        assertThrows(ParsingException.class, () -> MongoDBBase.toJson(update));
        children.removeLast();
        assertEquals(BsonDocument.parse("{'$set':{x:1}}"), BsonDocument.parse(MongoDBBase.toJson(update)));
    }

    @Test
    void duplicateJsonNamesAfterDecodingTheKeysFailEvenWhenTheFirstValueIsNull() {
        final Map<Object, Object> fields = new LinkedHashMap<>();
        fields.put("key", null);
        fields.put(new BsonString("key"), 2);
        final ParsingException failure = assertThrows(ParsingException.class, () -> MongoDBBase.toJson(new Document("a", fields)));
        assertTrue(failure.getMessage().contains("Duplicate JSON field names"));
        assertEquals(2, fields.size());
    }

    @Test
    void aRecursiveCustomBuilderOutsideTheDriverFailsAsAParsingError() {
        final var delegate = new AtomicReference<Bson>();
        final Bson custom = new Bson() {
            @Override
            public <TDocument> BsonDocument toBsonDocument(final Class<TDocument> type, final CodecRegistry registry) {
                return delegate.get().toBsonDocument(type, registry);
            }
        };
        delegate.set(custom);
        final ParsingException failure = assertThrows(ParsingException.class, () -> MongoDBBase.toJson(custom));
        assertInstanceOf(StackOverflowError.class, failure.getCause());
        delegate.set(new BsonDocument());
        assertEquals("{}", MongoDBBase.toJson(custom));
    }

    @Test
    void aCodecObtainedByACustomBuilderCanRoundTripOutsideTheJsonCall() {
        final var captured = new AtomicReference<Codec<Document>>();
        final Bson custom = new Bson() {
            @Override
            public <TDocument> BsonDocument toBsonDocument(final Class<TDocument> type, final CodecRegistry registry) {
                captured.set(registry.get(Document.class, registry));
                return new BsonDocument("x", new BsonInt32(1));
            }
        };
        assertEquals("{\"x\": 1}", MongoDBBase.toJson(custom));
        final Codec<Document> codec = captured.get();
        assertNotNull(codec);
        assertSame(Document.class, codec.getEncoderClass());
        final Document source = new Document("a", List.of(new Document("b", 5)));
        final BsonDocument encoded = new BsonDocument();
        try (var writer = new BsonDocumentWriter(encoded)) {
            codec.encode(writer, source, EncoderContext.builder().build());
        }
        assertEquals(BsonDocument.parse("{a:[{b:5}]}"), encoded);
        try (var reader = new BsonDocumentReader(encoded)) {
            assertEquals(source, codec.decode(reader, DecoderContext.builder().build()));
        }
    }

    private static <T> T decode(final Class<T> target, final BsonValue value) {
        try (var reader = new BsonDocumentReader(new BsonDocument("v", value))) {
            reader.readStartDocument();
            reader.readName();
            return new MongoDBBase.GeneralCodec<>(target).decode(reader, DecoderContext.builder().build());
        }
    }

    @Test
    void legacyScalarDocumentsAcceptOnlyTheExpectedPropertyOrAnEmptyDocument() {
        assertNull(decode(BsonInt32.class, new BsonDocument()));
        assertEquals(new BsonInt32(4), decode(BsonInt32.class, BsonDocument.parse("{value:4}")));
        assertThrows(IllegalArgumentException.class, () -> decode(BsonInt32.class, BsonDocument.parse("{count:4}")));
    }

    @Test
    void aMapKeyThatBecomesCyclicWhileRenderingItsValueReportsTheHashingFailure() {
        record Key(List<Object> values) {
        }
        final List<Object> values = new ArrayList<>();
        final Bson value = new Bson() {
            @Override
            public <TDocument> BsonDocument toBsonDocument(final Class<TDocument> type, final CodecRegistry registry) {
                // The key was safe to hash when the source map was copied. An application callback can change it.
                values.add(values);
                return new BsonDocument();
            }
        };
        final var source = new Document("fields", Map.of(new Key(values), value));
        final ParsingException failure = assertThrows(ParsingException.class, () -> MongoDBBase.toJson(source));
        assertInstanceOf(StackOverflowError.class, failure.getCause());
        assertTrue(failure.getMessage().contains("map key"));
    }

    @Test
    void legacyDocumentsRecognizeEscapedTextAndRejectOutOfRangeValues() {
        final BsonDocument source = new BsonDocument("quoted", new BsonString("one \"two\" [three] \\"));
        assertEquals(source, decode(BsonDocument.class, new BsonString(N.stringOf(source))));
        assertThrows(IllegalArgumentException.class, () -> decode(BsonDocument.class, new BsonString("{\"v\": {\"type\": 256, \"data\": [1]}}")));
        assertThrows(IllegalArgumentException.class,
                () -> decode(BsonTimestamp.class, new BsonString("Timestamp{value=9999999999999999999, seconds=1, inc=0}")));
    }

    public static class BytesOnly extends Binary {
        private static final long serialVersionUID = 1L;

        public BytesOnly(final byte[] data) {
            super(data);
        }
    }

    @Test
    void legacyBinaryWithExplicitSubtypeRequiresACompatibleConstructor() {
        final byte[] bytes = { 1, 2 };
        final Document fields = new Document("type", 0).append("data", bytes);
        assertEquals(new BytesOnly(bytes), MongoDBBase.convertBsonValue(fields, BytesOnly.class));
        fields.put("type", 128);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(fields, BytesOnly.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(new BsonBinary((byte) 128, bytes), BytesOnly.class));
        fields.put("type", "bad");
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(fields, Binary.class));
    }
}
