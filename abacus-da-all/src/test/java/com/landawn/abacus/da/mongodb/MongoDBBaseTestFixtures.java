/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Map;

import org.bson.BsonDocument;
import org.bson.BsonDocumentReader;
import org.bson.BsonDocumentWriter;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.codecs.Codec;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.DocumentCodec;
import org.bson.codecs.EncoderContext;
import org.junit.jupiter.api.function.Executable;

import com.mongodb.client.MongoIterable;

/**
 * Shared test helpers for {@link MongoDBBase} unit test suites (no test methods).
 */
final class MongoDBBaseTestFixtures {

    static final String SAMPLE_OID_HEX = "507f1f77bcf86cd799439011";

    private MongoDBBaseTestFixtures() {
    }

    /** Returns a lightweight {@link MongoIterable} proxy over {@code rows} backed by {@link MongoIterableStubs.ListCursor}. */
    @SuppressWarnings("unchecked")
    static <T> MongoIterable<T> iterableOf(final List<?> rows) {
        return (MongoIterable<T>) Proxy.newProxyInstance(MongoIterable.class.getClassLoader(), new Class<?>[] { MongoIterable.class },
                (proxy, method, args) -> {
                    if ("iterator".equals(method.getName()) || "cursor".equals(method.getName())) {
                        return new MongoIterableStubs.ListCursor<>(rows);
                    }

                    throw new UnsupportedOperationException(method.getName());
                });
    }

    /** Encodes {@code doc} with {@link MongoDBBase#codecRegistry} into a {@link BsonDocument}. */
    static BsonDocument encodeDocument(final Document doc) {
        final BsonDocument out = new BsonDocument();
        MongoDBBase.codecRegistry.get(Document.class).encode(new BsonDocumentWriter(out), doc, EncoderContext.builder().build());
        return out;
    }

    /** Decodes {@code bson} with {@link MongoDBBase#codecRegistry} back into a {@link Document}. */
    static Document decodeDocument(final BsonDocument bson) {
        return new DocumentCodec(MongoDBBase.codecRegistry).decode(new BsonDocumentReader(bson), DecoderContext.builder().build());
    }

    /** Round-trips {@code doc} through {@link MongoDBBase#codecRegistry}. */
    static Document roundTripDocument(final Document doc) {
        return decodeDocument(encodeDocument(doc));
    }

    /** Encodes {@code map} through {@link MongoDBBase#codecRegistry} as a {@link BsonDocument}. */
    static BsonDocument encodeMap(final Map<String, Object> map) {
        return new Document(map).toBsonDocument(Document.class, MongoDBBase.codecRegistry);
    }

    /** Encodes {@code value} as field {@code "v"} using the provided codec. */
    static <T> BsonDocument encodeField(final Codec<T> codec, final T value) {
        final BsonDocument holder = new BsonDocument();
        try (BsonDocumentWriter writer = new BsonDocumentWriter(holder)) {
            writer.writeStartDocument();
            writer.writeName("v");
            codec.encode(writer, value, EncoderContext.builder().build());
            writer.writeEndDocument();
        }
        return holder;
    }

    /** Decodes field {@code "v"} using the provided codec. */
    static <T> T decodeField(final Codec<T> codec, final BsonDocument holder) {
        try (BsonDocumentReader reader = new BsonDocumentReader(holder)) {
            reader.readStartDocument();
            reader.readName();
            final T decoded = codec.decode(reader, DecoderContext.builder().build());
            reader.readEndDocument();
            return decoded;
        }
    }

    /** Encodes {@code value} as field {@code "v"} with a {@code GeneralCodec} of {@code cls}. */
    @SuppressWarnings({ "rawtypes", "unchecked" })
    static BsonValue generalCodecEncode(final Class<?> cls, final Object value) {
        final BsonDocument document = new BsonDocument();
        try (BsonDocumentWriter writer = new BsonDocumentWriter(document)) {
            writer.writeStartDocument();
            writer.writeName("v");
            new MongoDBBase.GeneralCodec(cls).encode(writer, value, EncoderContext.builder().build());
            writer.writeEndDocument();
        }
        return document.get("v");
    }

    /** Decodes {@code value} from field {@code "v"} with a {@code GeneralCodec} of {@code cls}. */
    static <T> T generalCodecDecode(final Class<T> cls, final BsonValue value) {
        try (BsonDocumentReader reader = new BsonDocumentReader(new BsonDocument("v", value))) {
            reader.readStartDocument();
            reader.readName();
            return new MongoDBBase.GeneralCodec<>(cls).decode(reader, DecoderContext.builder().build());
        }
    }

    /** Asserts that {@code executable} throws an exact {@link IllegalArgumentException} (not a subclass). */
    static void assertExactlyIllegalArgument(final Executable executable) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, executable);
        assertEquals(IllegalArgumentException.class, e.getClass(), String.valueOf(e));
    }

    /** Returns whether {@code error} or any cause in its chain is an instance of {@code type}. */
    static boolean hasCause(final Throwable error, final Class<? extends Throwable> type) {
        for (Throwable cause = error; cause != null; cause = cause.getCause()) {
            if (type.isInstance(cause)) {
                return true;
            }
        }
        return false;
    }
}
