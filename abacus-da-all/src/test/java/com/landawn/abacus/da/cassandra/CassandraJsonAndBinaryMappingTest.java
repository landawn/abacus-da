/*
 * Copyright (C) 2026 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 */

package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.SINGLE_POSITIONAL;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.addr;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.definitions;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.SequencedCollection;
import java.util.SequencedMap;
import java.util.SequencedSet;
import java.util.Set;
import java.util.TreeMap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.data.CqlDuration;
import com.datastax.oss.driver.api.core.data.CqlVector;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.Fixture;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.util.BiMap;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Fraction;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.ImmutableBiMap;
import com.landawn.abacus.util.ImmutableCollection;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.ImmutableMap;
import com.landawn.abacus.util.ImmutableSet;
import com.landawn.abacus.util.u.Nullable;
import com.landawn.abacus.util.u.Optional;

class CassandraJsonAndBinaryMappingTest {

    // ---- Base64 text to ByteBuffer targets, sets, and maps ----

    @Test
    void base64TextReadIntoByteBufferIsPositionedAtZero() {
        final String readable = "ByteBuffer(pos=0, [65, 66])";
        final Map<String, Object> values = readTexts("QUI=", "bb", "obb");

        assertEquals(readable, describe(values.get("bb")));
        assertEquals("Optional[" + readable + "]", describe(values.get("obb")));

        final Map<String, Object> containers = readTexts("[\"QUI=\", \"QUM=\"]", "lbb", "abb");
        assertEquals("[" + readable + ", ByteBuffer(pos=0, [65, 67])]", describe(containers.get("lbb")));
        assertEquals("Array[" + readable + ", ByteBuffer(pos=0, [65, 67])]", describe(containers.get("abb")));

        final ColumnDefinitions one = definitions("c");
        assertEquals(readable, describe(CassandraExecutor.toList(resultSet(one, row(one, "QUI=")), ByteBuffer.class).get(0)));
        assertEquals(readable, describe(CassandraExecutor.toList(resultSet(one, row(one, new StringBuilder("QUI="))), ByteBuffer.class).get(0)));

        assertEquals("ByteBuffer(pos=0, [])", describe(readTexts("", "bb").get("bb")));
        assertThrows(IllegalArgumentException.class, () -> readTexts("not base64!", "bb"));
    }

    @Test
    void valuesWithoutABlobFormAreRejectedForByteBufferTargetsAcrossDrivers() {
        // The text of each value is valid base64, which must not make it a blob.
        for (final Object value : List.of(1234, 12345678L, true, new BigDecimal("1234"), CqlDuration.newInstance(0, 0, 3_600_000_000_000L))) {
            for (final String name : List.of("bb", "obb", "lbb", "sbb", "mbb")) {
                final Object cell = "lbb".equals(name) ? List.of(value) : "sbb".equals(name) ? Set.of(value) : "mbb".equals(name) ? Map.of(value, "v") : value;
                final ColumnDefinitions defs = definitions(name);
                final com.datastax.driver.core.Row v3 = v3Row(new String[] { name }, cell);
                assertNoBlobForm(() -> CassandraExecutor.toEntity(row(defs, cell), Texts.class));
                assertNoBlobForm(() -> CassandraExecutor.extractData(resultSet(defs, row(defs, cell)), Texts.class));
                assertNoBlobForm(() -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toEntity(v3, Texts.class));
                assertNoBlobForm(() -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.extractData(v3Result(v3), Texts.class));
            }

            final ColumnDefinitions one = definitions("c");
            assertNoBlobForm(() -> CassandraExecutor.toList(resultSet(one, row(one, value)), ByteBuffer.class));
            assertNoBlobForm(() -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(v3Result(v3Row(new String[] { "c" }, value)), ByteBuffer.class));
        }

        // A null and a blob a codec decoded as byte[] are read as before.
        assertEquals("null", describe(readTexts(null, "bb").get("bb")));
        assertEquals("ByteBuffer(pos=0, [65, 66])", describe(readTexts(new byte[] { 65, 66 }, "bb").get("bb")));
    }

    @Test
    void textColumnDecodesReadableBuffersInNullableAndOptionalLists() {
        final ColumnDefinitions cols = definitions("buffers", "wrapped");
        final Row source = row(cols, "[\"QQ==\", null, \"Qg==\"]", "[\"QQ==\", \"Qg==\"]");
        final BinaryRow binary = CassandraExecutor.toEntity(source, BinaryRow.class);
        final ByteBuffer a = ByteBuffer.wrap(new byte[] { 65 });
        final ByteBuffer b = ByteBuffer.wrap(new byte[] { 66 });

        assertEquals(Arrays.asList(a, null, b), binary.getBuffers());
        assertEquals(List.of(java.util.Optional.of(a), java.util.Optional.of(b)), binary.getWrapped());
    }

    @Test
    void base64TextReadIntoSetOrMapOfByteBuffers() {
        final ByteBuffer ab = ByteBuffer.wrap(new byte[] { 65, 66 });
        final ByteBuffer c = ByteBuffer.wrap(new byte[] { 67 });
        final Set<?> set = (Set<?>) readTexts("[\"QUI=\", \"Qw==\"]", "sbb").get("sbb");

        assertEquals(2, set.size());
        assertTrue(set.contains(ab) && set.contains(c), set.toString());
        set.forEach(buffer -> assertEquals(0, ((ByteBuffer) buffer).position()));
        assertEquals(Set.of(ab), readTexts("QUI=", "sbb").get("sbb"));

        final Map<?, ?> map = (Map<?, ?>) readTexts("{\"QUI=\": \"x\", \"Qw==\": \"y\"}", "mbb").get("mbb");
        assertEquals(2, map.size());
        assertEquals("x", map.get(ab));
        assertEquals("y", map.get(c));

        final List<?> nested = (List<?>) readTexts("[[\"QUI=\", \"Qw==\"], [\"Qw==\"]]", "lsbb").get("lsbb");
        assertEquals(List.of(Set.of(ab, c), Set.of(c)), nested);

        final ByteBuffer b = ByteBuffer.wrap(new byte[] { 66 });
        final ByteBuffer d = ByteBuffer.wrap(new byte[] { 68 });
        final String fourTexts = "[\"QUI=\", \"Qw==\", \"Qg==\", \"RA==\"]";
        final String fourKeys = "{\"QUI=\": \"x\", \"Qw==\": \"y\", \"Qg==\": \"z\", \"RA==\": \"w\"}";
        final List<?> firstKeys = new ArrayList<>(((Map<?, ?>) readTexts(fourKeys, "mbb").get("mbb")).keySet());

        for (int i = 0; i < 4; i++) {
            assertEquals(List.of(ab, c, b, d), new ArrayList<>((Set<?>) readTexts(fourTexts, "sbb").get("sbb")));
            assertEquals(firstKeys, new ArrayList<>(((Map<?, ?>) readTexts(fourKeys, "mbb").get("mbb")).keySet()));
        }
    }

    @Test
    void mapKeysDecodingToSameBytesCannotSilentlyDiscardEntry() {
        final Map<String, String> keys = Map.of("QQ==", "first", "QR==", "second");
        final IllegalArgumentException fromMap = assertThrows(IllegalArgumentException.class, () -> readTexts(keys, "mbb"));
        final IllegalArgumentException fromText = assertThrows(IllegalArgumentException.class,
                () -> readTexts("{\"QQ==\": \"first\", \"QR==\": \"second\"}", "mbb"));
        assertTrue(fromMap.getMessage().contains("distinct keys"));
        assertTrue(fromText.getMessage().contains("distinct keys"));
        assertEquals(2, keys.size());
    }

    @Test
    void textThatIsNoContainerOfByteBuffersFailsNamingDeclaredType() {
        final IllegalArgumentException array = assertThrows(IllegalArgumentException.class, () -> readTexts("[\"QUI=\"]", "mbb"));
        assertTrue(array.getMessage().contains("Map<ByteBuffer, String>") && array.getMessage().contains("base64"), array.getMessage());

        final RuntimeException object = assertThrows(RuntimeException.class, () -> readTexts("[{\"a\": \"QUI=\"}]", "lsbb"));
        assertTrue(object.getMessage().contains("Set<ByteBuffer>") && !object.getMessage().contains("StringBuilder"), object.getMessage());

        final IllegalArgumentException notBase64 = assertThrows(IllegalArgumentException.class, () -> readTexts("[\"not base64!\"]", "sbb"));
        assertTrue(notBase64.getMessage().contains("Set<ByteBuffer>") && !notBase64.getMessage().contains("StringBuilder"), notBase64.getMessage());
    }

    @Test
    void wrappedImmutableAndArrayJsonBuffersRemainReadableInEntitiesAndDatasets() {
        final ByteBuffer first = ByteBuffer.wrap(new byte[] { 1, 2 });
        final ByteBuffer second = ByteBuffer.wrap(new byte[] { 3, 4 });
        final String array = "[\"AQI=\",\"AwQ=\"]";

        final ColumnDefinitions wrapCols = definitions("optional", "nullable", "held");
        final Row wrapRow = row(wrapCols, array, array, array);
        final BinaryWrappers entity = CassandraExecutor.toEntity(wrapRow, BinaryWrappers.class);
        assertEquals(List.of(Optional.of(first), Optional.of(second)), entity.optional());
        assertEquals(second, entity.nullable().getLast().orElseNull());
        assertEquals(first, entity.held().getFirst().value());

        final Dataset data = CassandraExecutor.extractData(resultSet(wrapCols, wrapRow), BinaryWrappers.class);
        assertEquals(entity.optional(), data.getColumn("optional").getFirst());
        assertEquals(entity.nullable(), data.getColumn("nullable").getFirst());
        assertEquals(entity.held(), data.getColumn("held").getFirst());

        final ColumnDefinitions immCols = definitions("list", "set", "map");
        final ImmutableBinary immutable = CassandraExecutor.toEntity(row(immCols, array, array, "{\"x\":\"AQI=\",\"y\":\"AwQ=\"}"), ImmutableBinary.class);
        assertEquals(List.of(first, second), immutable.list());
        assertEquals(Set.of(first, second), immutable.set());
        assertEquals(Map.of("x", first, "y", second), immutable.map());

        final ColumnDefinitions blobCols = definitions("blobs");
        final ByteBuffer[][] decoded = CassandraExecutor.toList(resultSet(blobCols, row(blobCols, array)), ByteBuffer[][].class).getFirst();
        assertArrayEquals(new ByteBuffer[] { first, second }, decoded[0]);
    }

    @Test
    void binaryMapAndCollectionTargetsPreserveOrderAndRejectKeyCollisions() {
        for (final String name : List.of("labels", "binary", "ordered", "inverse")) {
            final ColumnDefinitions columns = definitions(name);
            for (final Object source : List.of("{\"01\":\"AQI=\",\"1\":\"AwQ=\"}", Map.of("01", "AQI=", "1", "AwQ="))) {
                final Row r = row(columns, source);
                assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(r, BinaryMaps.class), name);
                assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.extractData(resultSet(columns, r), BinaryMaps.class), name);
            }
        }

        final ByteBuffer first = ByteBuffer.wrap(new byte[] { 1, 2 });
        final ByteBuffer second = ByteBuffer.wrap(new byte[] { 3, 4 });
        final Map<Integer, ByteBuffer> bytes = new LinkedHashMap<>();
        bytes.put(8, first);
        bytes.put(1, second);
        final ColumnDefinitions mapCols = definitions("ordered", "inverse");
        for (final Object source : List.of("{\"8\":\"AQI=\",\"1\":\"AwQ=\"}", Collections.unmodifiableMap(bytes))) {
            final BinaryMaps result = CassandraExecutor.toEntity(row(mapCols, source, source), BinaryMaps.class);
            assertEquals(List.of(8, 1), List.copyOf(result.ordered().keySet()));
            assertEquals(List.of(first, second), List.copyOf(result.ordered().values()));
            assertEquals(bytes, result.inverse());
        }

        final ColumnDefinitions inverse = definitions("inverse");
        for (final Object source : List.of("{\"8\":\"QQ==\",\"1\":\"QR==\"}", Map.of("8", "QQ==", "1", "QR=="))) {
            assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(row(inverse, source), BinaryMaps.class));
        }

        final List<ByteBuffer> seq = List.of(first, second, first);
        final ColumnDefinitions collCols = definitions("distinct", "sequence", "immutable");
        for (final Object source : List.of("[\"AQI=\",\"AwQ=\",\"AQI=\"]", seq)) {
            final BinaryMaps result = CassandraExecutor.toEntity(row(collCols, source, source, source), BinaryMaps.class);
            assertEquals(List.of(first, second), List.copyOf(result.distinct()));
            assertEquals(seq, List.copyOf(result.sequence()));
            assertEquals(seq, List.copyOf(result.immutable()));
        }
    }

    @Test
    void iterableElementsAndBlobsRetainPositionContractAcrossDrivers() {
        final List<String> chunks = List.of("QQ==", "Qg==");
        final String[] fields = { "chunks", "batch", "wrapped" };
        for (final BinaryIterables row : mapBothDrivers(BinaryIterables.class, fields, chunks, List.of(chunks), chunks)) {
            assertBufferContents(row, false);
        }
        assertEquals(List.of("QQ==", "Qg=="), chunks);

        final String jsonChunks = "[\"QQ==\",\"Qg==\"]";
        for (final BinaryIterables row : mapBothDrivers(BinaryIterables.class, fields, jsonChunks, "[" + jsonChunks + "]", jsonChunks)) {
            assertBufferContents(row, false);
        }

        final String literal = "'{\"chunks\":" + jsonChunks + ",\"batch\":[" + jsonChunks + "],\"wrapped\":" + jsonChunks + "}'";
        final var v4 = new DefaultCodecRegistry("iterable-blob");
        final var v3 = new com.datastax.driver.core.CodecRegistry();
        CassandraExecutor.registerTypeCodec(v4, BinaryIterables.class);
        com.landawn.abacus.da.cassandra.v3.CassandraExecutor.registerTypeCodec(v3, BinaryIterables.class);
        assertBufferContents(v4.codecFor(DataTypes.TEXT, BinaryIterables.class).parse(literal), true);
        assertBufferContents(v3.codecFor(com.datastax.driver.core.DataType.varchar(), BinaryIterables.class).parse(literal), true);
    }

    // ---- decimal scales, untyped JSON keys, inverse keys, and StringCodec precision ----

    @Test
    void udtMembersAndMapKeysPreserveDecimalScale() {
        final var columns = definitions("beans", "wrapped", "maps", "amounts", "ordinary");
        final var pair = List.of(addr("1.00", 3), addr("1.000", 3));
        final var arrays = List.of(addr("[1.00]", 3), addr("[1.000]", 3));
        final var input = row(columns, pair, pair, pair, arrays, pair);
        final var first = new BigDecimal("1.00");
        final var second = new BigDecimal("1.000");
        final var expected = new AddressMembers(Set.of(new TypedAddress<>(first, 3), new TypedAddress<>(second, 3)),
                Set.of(new TypedAddress<>(java.util.Optional.of(first), 3), new TypedAddress<>(java.util.Optional.of(second), 3)),
                Set.of(Map.of("street", first, "zip", 3), Map.of("street", second, "zip", 3)),
                Set.of(new TypedAddress<>(List.of(first), 3), new TypedAddress<>(List.of(second), 3)),
                List.of(new TypedAddress<>(1.0d, 3), new TypedAddress<>(1.0d, 3)));

        assertEquals(expected, CassandraExecutor.toEntity(input, AddressMembers.class));
        assertEquals(expected, CassandraExecutor.toList(resultSet(columns, input), AddressMembers.class).getFirst());
        assertEquals(expected.beans(), CassandraExecutor.extractData(resultSet(columns, input), AddressMembers.class).getColumn("beans").getFirst());

        final var indexCols = definitions("indexes");
        final var firstAddr = addr("1.00", 7);
        final var secondAddr = addr("1.000", 7);
        final var indexes = CassandraExecutor.toEntity(row(indexCols, Map.of(firstAddr, secondAddr, secondAddr, firstAddr)), AddressIndexes.class).indexes();
        assertEquals(2, indexes.size());
        for (final var amount : List.of("1.00", "1.000")) {
            assertEquals(new TypedAddress<>(1.0d, 7), indexes.get(new TypedAddress<>(new BigDecimal(amount), 7)));
        }

        final var singleMember = CassandraExecutor.toEntity(row(definitions("single"), addr("1.000", 3)), AddressMember.class);
        assertEquals(Set.of(new TypedAddress<>(new BigDecimal("1.000"), 3)), singleMember.single());
    }

    @Test
    void nativeSetMembersMapKeysAndInverseKeysRetainStoredScaleAcrossDrivers() {
        final String[] fields = { "members", "labels", "wrapped", "nested" };
        final Set<String> text = Set.of("1.00", "1.000");
        final BigDecimal a = new BigDecimal("1.00");
        final BigDecimal b = new BigDecimal("1.000");
        for (final DistinctNumbers row : mapBothDrivers(DistinctNumbers.class, fields, text, Map.of("1.00", "a", "1.000", "b"), text,
                Map.of(List.of("1.00"), "2.00", List.of("1.000"), "3.00"))) {
            assertEquals(Set.of(a, b), row.members());
            assertEquals(Map.of(a, "a", b, "b"), row.labels());
            assertEquals(Set.of(java.util.Optional.of(a), java.util.Optional.of(b)), row.wrapped());
            assertEquals(Map.of(List.of(a), 2d, List.of(b), 3d), row.nested());
        }

        final String[] invFields = { "mutable", "immutable" };
        final Map<String, String> source = Map.of("a", "1.00", "b", "1.000");
        final Map<String, BigDecimal> expected = Map.of("a", a, "b", b);
        for (final Object value : List.of(source, "{\"a\":1.00,\"b\":1.000}")) {
            for (final InverseKeys row : mapBothDrivers(InverseKeys.class, invFields, value, value)) {
                assertEquals(expected, row.mutable());
                assertEquals(expected, row.immutable());
            }
        }
        final Map<String, String> duplicate = Map.of("a", "1.00", "b", "1.00");
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(row(definitions(invFields), source, duplicate), InverseKeys.class));
        assertThrows(IllegalArgumentException.class,
                () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toEntity(v3Row(invFields, source, duplicate), InverseKeys.class));
    }

    @Test
    void untypedJsonKeysBinarySetsAndFragmentsPreserveDecimalScalesAcrossDrivers() {
        final String names = "{1:\"a\",\"1\":\"b\",1.00:\"c\",1.000:\"d\",[1]:\"e\",\"[1]\":\"f\"}";
        final String blobs = "{1.00:\"QQ==\",1.000:\"Qg==\"}";
        final String members = "[1,\"1\",1.00,1.000,[1],\"[1]\"]";
        final String[] fields = { "names", "blobs", "members", "nested" };
        final BigDecimal a = new BigDecimal("1.00");
        final BigDecimal b = new BigDecimal("1.000");
        final Map<Object, String> expected = Map.of(1, "a", "1", "b", a, "c", b, "d", List.of(1), "e", "[1]", "f");
        for (final DynamicKeys row : mapBothDrivers(DynamicKeys.class, fields, names, blobs, members, "{\"all\":" + members + "}")) {
            assertEquals(expected, row.names());
            assertEquals(Map.of(a, ByteBuffer.wrap(new byte[] { 65 }), b, ByteBuffer.wrap(new byte[] { 66 })), row.blobs());
            assertEquals(expected.keySet(), row.members());
            assertEquals(Map.of("all", expected.keySet()), row.nested());
        }

        final String literal = "'{\"names\":" + names + ",\"blobs\":" + blobs + ",\"members\":" + members + ",\"nested\":{\"all\":" + members + "}}'";
        final var v4 = new DefaultCodecRegistry("dynamic-keys");
        final var v3 = new com.datastax.driver.core.CodecRegistry();
        CassandraExecutor.registerTypeCodec(v4, DynamicKeys.class);
        com.landawn.abacus.da.cassandra.v3.CassandraExecutor.registerTypeCodec(v3, DynamicKeys.class);
        for (final DynamicKeys row : List.of(v4.codecFor(DataTypes.TEXT, DynamicKeys.class).parse(literal),
                v3.codecFor(com.datastax.driver.core.DataType.varchar(), DynamicKeys.class).parse(literal))) {
            assertEquals(expected, row.names());
            assertEquals(ByteBuffer.wrap(new byte[] { 65 }), row.blobs().get(a).duplicate().flip());
            assertEquals(ByteBuffer.wrap(new byte[] { 66 }), row.blobs().get(b).duplicate().flip());
            assertEquals(expected.keySet(), row.members());
            assertEquals(Map.of("all", expected.keySet()), row.nested());
        }

        final ByteBuffer key = ByteBuffer.wrap(new byte[] { 65 });
        final String files = "[{\"QQ==\":1.00},{\"QQ==\":1.000}]";
        for (final DynamicBinaryMembers row : mapBothDrivers(DynamicBinaryMembers.class, new String[] { "files" }, files)) {
            assertEquals(Set.of(Map.of(key, a), Map.of(key, b)), row.files());
        }

        final String first = "{\"amount\":1.00,\"bytes\":\"QQ==\"}";
        final String second = "{\"amount\":1.000,\"bytes\":\"QQ==\"}";
        final Set<DecimalFile> expectedFiles = Set.of(new DecimalFile(a, key), new DecimalFile(b, key));
        final Map<String, String> labels = Map.of("[1.00]", "a", "[1.000]", "b");
        for (final Object fileSet : List.of(Set.of(first, second), "[" + first + "," + second + "]")) {
            for (final CompositeKeys row : mapBothDrivers(CompositeKeys.class, new String[] { "labels", "files" }, labels, fileSet)) {
                assertEquals(Map.of(List.of(a), "a", List.of(b), "b"), row.labels());
                assertEquals(expectedFiles, row.files());
            }
        }

        final Set<Map<ByteBuffer, BigDecimal>> expectedBinaryDecimals = Set.of(Map.of(key, a), Map.of(key, b));
        for (final BinaryDecimalMembers row : mapBothDrivers(BinaryDecimalMembers.class, new String[] { "members", "nested", "ordinary" }, files,
                "[" + files + "]", files)) {
            assertEquals(expectedBinaryDecimals, row.members());
            assertEquals(List.of(expectedBinaryDecimals), row.nested());
            assertEquals(List.of(Map.of(key, 1d), Map.of(key, 1d)), row.ordinary());
        }
    }

    @Test
    void jsonCodecNumbersWrittenBuffersAndKeyCollisions() {
        final var binaryCodec = new CassandraExecutor.StringCodec<>(BinaryCollections.class);
        final var distinct = assertThrows(IllegalArgumentException.class, () -> binaryCodec.parse("'{\"unique\":[\"QQ==\",\"Qg==\"]}'"));
        assertTrue(distinct.getMessage().contains("ByteBuffer"));
        assertThrows(IllegalArgumentException.class, () -> binaryCodec.parse("'{\"nested\":[{\"bytes\":\"QQ==\"},{\"bytes\":\"Qg==\"}]}'"));

        final var decodedBinary = binaryCodec.parse("'{\"ordered\":[\"QQ==\",\"Qg==\"],\"unique\":[\"QQ==\",\"QQ==\"]}'");
        assertEquals(1, decodedBinary.unique().size());
        assertEquals(1, decodedBinary.unique().iterator().next().position());
        assertEquals(2, decodedBinary.ordered().size());
        final var roundTrip = binaryCodec.parse(binaryCodec.format(decodedBinary));
        assertEquals(ByteBuffer.wrap(new byte[] { 65 }), roundTrip.ordered().getFirst().duplicate().flip());
        assertEquals(ByteBuffer.wrap(new byte[] { 66 }), roundTrip.ordered().getLast().duplicate().flip());

        final BigDecimal amount = new BigDecimal("9007199254740993.12345678901234567890");
        final ColumnDefinitions numCols = definitions("amounts", "wrapped", "array", "by_key", "nested");
        final String array = "[" + amount + "]";
        final String object = "{\"amount\":" + amount + "}";
        final Row numRow = row(numCols, "  " + array, "[\"" + amount + "\"]", array, object, object);
        final JsonNumbers entity = CassandraExecutor.toEntity(numRow, JsonNumbers.class);
        assertEquals(List.of(amount), entity.amounts());
        assertEquals(List.of(java.util.Optional.of(amount)), entity.wrapped());
        assertArrayEquals(new Number[] { amount }, entity.array());
        assertEquals(Map.of("amount", amount), entity.byKey());
        assertEquals(new Amount(amount), entity.nested());

        final Dataset data = CassandraExecutor.extractData(resultSet(numCols, numRow), JsonNumbers.class);
        assertEquals(entity.amounts(), data.getColumn("amounts").getFirst());
        assertEquals(entity.wrapped(), data.getColumn("wrapped").getFirst());
        assertArrayEquals(entity.array(), (Number[]) data.getColumn("array").getFirst());
        assertEquals(entity.byKey(), data.getColumn("by_key").getFirst());
        assertEquals(entity.nested(), data.getColumn("nested").getFirst());

        final var numbersCodec = new CassandraExecutor.StringCodec<>(JsonNumbers.class);
        final JsonNumbers decodedNums = numbersCodec.parse(numbersCodec.format(entity));
        assertEquals(entity.amounts(), decodedNums.amounts());
        assertEquals(entity.wrapped(), decodedNums.wrapped());
        assertArrayEquals(entity.array(), decodedNums.array());
        assertEquals(entity.byKey(), decodedNums.byKey());
        assertEquals(entity.nested(), decodedNums.nested());

        final var formatted = new CassandraExecutor.StringCodec<>(FormattedAmount.class);
        assertEquals(new FormattedAmount(new BigDecimal("9007199254740993.12")), formatted.deserialize("{\"amount\":\"9,007,199,254,740,993.12\"}"));

        final ColumnDefinitions dataCols = definitions("data");
        final String keys = "{\"1\":\"a\",\"01\":\"b\"}";
        final Row duplicate = row(dataCols, keys);
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(duplicate, JsonKeys.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.extractData(resultSet(dataCols, duplicate), JsonKeys.class));
        assertThrows(IllegalArgumentException.class, () -> new CassandraExecutor.StringCodec<>(JsonKeys.class).deserialize("{\"data\":" + keys + "}"));

        final Row binary = row(dataCols, "{\"" + amount + "\":\"AQI=\"}");
        final Map<Number, ByteBuffer> expectedMap = Map.of(amount, ByteBuffer.wrap(new byte[] { 1, 2 }));
        assertEquals(expectedMap, CassandraExecutor.toEntity(binary, JsonBinary.class).data());
        assertEquals(expectedMap, CassandraExecutor.extractData(resultSet(dataCols, binary), JsonBinary.class).getColumn("data").getFirst());

        final String scaledText = "{\"1.00\":\"QQ==\",\"1.000\":\"Qg==\"}";
        final var nativeMap = CassandraExecutor.toEntity(row(dataCols, scaledText), JsonBinary.class).data();
        final var jsonBinaryCodec = new CassandraExecutor.StringCodec<>(JsonBinary.class);
        final var writtenMap = jsonBinaryCodec.deserialize("{\"data\":" + scaledText + "}").data();
        assertEquals(Map.of(new BigDecimal("1.00"), ByteBuffer.wrap(new byte[] { 65 }), new BigDecimal("1.000"), ByteBuffer.wrap(new byte[] { 66 })),
                nativeMap);
        assertEquals(nativeMap.keySet(), writtenMap.keySet());
        writtenMap.forEach((k, buffer) -> assertEquals(nativeMap.get(k), buffer.duplicate().flip()));

        final ByteBuffer written = ByteBuffer.allocate(8).put(new byte[] { 1, 2 });
        final JsonBinary decodedWritten = jsonBinaryCodec.parse(jsonBinaryCodec.format(new JsonBinary(Map.of(amount, written))));
        assertEquals(2, written.position());
        final ByteBuffer decodedBuf = decodedWritten.data().get(amount);
        assertEquals(2, decodedBuf.position());
        assertEquals(ByteBuffer.wrap(new byte[] { 1, 2 }), decodedBuf.flip());
    }

    @Test
    void scalarNumberSpellingsAndDecimalTextRoundTrip() {
        final var scalar = new CassandraExecutor.StringCodec<>(Number.class);
        final var bean = new CassandraExecutor.StringCodec<>(Amount.class);
        final ColumnDefinitions columns = definitions("amount");

        final BigDecimal large = new BigDecimal("9007199254740993.12345678901234567890");
        assertEquals(large, scalar.decode(scalar.encode(large, ProtocolVersion.DEFAULT), ProtocolVersion.DEFAULT));
        assertEquals(large, scalar.parse(scalar.format(large)));
        assertEquals(42, scalar.parse(scalar.format(42)));
        assertEquals(0.5d, scalar.parse(scalar.format(0.5d)));
        assertNull(scalar.parse("NULL"));

        try (Fixture fixture = Fixture.single(DataTypes.TEXT)) {
            for (final Number value : List.<Number> of(Fraction.of(2, 3), Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY)) {
                final String text = (String) fixture.bind(SINGLE_POSITIONAL, value)[0];
                assertEquals(value.toString(), text);
                assertEquals(new Amount(value), CassandraExecutor.toEntity(row(columns, text), Amount.class));
                assertEquals(value, scalar.parse(scalar.format(value)));
                assertEquals(new Amount(value), bean.parse(bean.format(new Amount(value))));
            }

            final BigDecimal decimal = new BigDecimal("12345678901234567890.12345678901234567890");
            final String text = (String) fixture.bind(SINGLE_POSITIONAL, decimal)[0];
            assertEquals(decimal.toString(), text);
            assertEquals(text, fixture.bind(SINGLE_POSITIONAL, Holder.of(java.util.Optional.of(decimal)))[0]);

            assertEquals(decimal, CassandraExecutor.toList(resultSet(columns, row(columns, text)), Number.class).getFirst());

            final ColumnDefinitions projCols = definitions("amount", "maybe", "held", "optional");
            final Row projRow = row(projCols, text, text, text, text);
            final NumberProjection entity = CassandraExecutor.toEntity(projRow, NumberProjection.class);
            assertEquals(decimal, entity.amount());
            assertEquals(decimal, entity.maybe().orElseThrow());
            assertEquals(decimal, entity.held().value());
            assertEquals(decimal, entity.optional().get());

            final Dataset data = CassandraExecutor.extractData(resultSet(projCols, projRow), NumberProjection.class);
            assertEquals(entity.amount(), data.getColumn("amount").getFirst());
            assertEquals(entity.maybe(), data.getColumn("maybe").getFirst());
            assertEquals(entity.optional(), data.getColumn("optional").getFirst());
        }
    }

    // ---- inherited, generic, and recursive JSON & binary containers/beans ----

    @Test
    void inheritedGenericAndRecursiveTypesResolveForJsonAndNativeColumns() {
        final BigDecimal number = new BigDecimal("9007199254740993.12345678901234567890");
        final ColumnDefinitions jsonCols = definitions("amounts", "labels", "flipped", "buffers");
        final Row jsonRow = row(jsonCols, "[" + number + "]", "{\"7\":\"seven\"}", "{\"8\":\"eight\"}", "[\"AQI=\",\"AwQ=\"]");
        final InheritedTypes jsonEntity = CassandraExecutor.toEntity(jsonRow, InheritedTypes.class);
        assertEquals(List.of(number), jsonEntity.amounts());
        assertEquals(Map.of(7L, "seven"), jsonEntity.labels());
        assertEquals(Map.of(8L, "eight"), jsonEntity.flipped());
        assertEquals(List.of(ByteBuffer.wrap(new byte[] { 1, 2 }), ByteBuffer.wrap(new byte[] { 3, 4 })), jsonEntity.buffers());
        final Dataset jsonData = CassandraExecutor.extractData(resultSet(jsonCols, jsonRow), InheritedTypes.class);
        assertEquals(jsonEntity.amounts(), jsonData.getColumn("amounts").getFirst());
        assertEquals(jsonEntity.labels(), jsonData.getColumn("labels").getFirst());
        assertEquals(jsonEntity.flipped(), jsonData.getColumn("flipped").getFirst());
        assertEquals(jsonEntity.buffers(), jsonData.getColumn("buffers").getFirst());

        final ColumnDefinitions nativeCols = definitions("labels", "flipped", "vector");
        final ByteBuffer bytes = ByteBuffer.wrap(new byte[] { 0, 1, 2 }).position(1).asReadOnlyBuffer();
        final Map<String, ByteBuffer> source = Map.of("7", bytes);
        final Row nativeRow = row(nativeCols, source, source, CqlVector.newInstance(List.of(1.25f, 2.5f)));
        final InheritedTypes nativeEntity = CassandraExecutor.toEntity(nativeRow, InheritedTypes.class);
        assertEquals(Map.of(7L, "AQI="), nativeEntity.labels());
        assertEquals(nativeEntity.labels(), nativeEntity.flipped());
        assertEquals(List.of(1.25d, 2.5d), nativeEntity.vector());
        final Dataset nativeData = CassandraExecutor.extractData(resultSet(nativeCols, nativeRow), InheritedTypes.class);
        assertEquals(nativeEntity.labels(), nativeData.getColumn("labels").getFirst());
        assertEquals(nativeEntity.flipped(), nativeData.getColumn("flipped").getFirst());
        assertEquals(nativeEntity.vector(), nativeData.getColumn("vector").getFirst());
        assertEquals(1, bytes.position());

        assertEquals(Map.of(1L, "one"), CassandraExecutor.toEntity(row(definitions("flipped"), Map.of(1L, "one")), InheritedTypes.class).flipped());

        final ColumnDefinitions labelCols = definitions("labels");
        assertEquals(Map.of(7L, "AQI="),
                CassandraExecutor.toList(resultSet(labelCols, row(labelCols, Map.of("7", ByteBuffer.wrap(new byte[] { 1, 2 })))), FixedLabels[].class)
                        .getFirst()[0]);
        for (final Object value : List.of(Map.of("1", "a", "01", "b"), "{\"1\":\"a\",\"01\":\"b\"}")) {
            assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(row(labelCols, value), InheritedTypes.class));
        }

        final NestedBinary nestedBinary = CassandraExecutor.toEntity(row(definitions("data"), "{\"7\":{\"8\":\"AQI=\"}}"), NestedBinary.class);
        assertEquals(Map.of(7L, Map.of(8L, ByteBuffer.wrap(new byte[] { 1, 2 }))), nestedBinary.data());

        final ColumnDefinitions treeCols = definitions("children");
        for (final Object nested : List.of(List.of(List.of()), "[[]]")) {
            final Tree tree = CassandraExecutor.toEntity(row(treeCols, nested), Tree.class);
            assertInstanceOf(RecursiveValues.class, tree.children().getFirst());
        }
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(row(treeCols, 7), Tree.class));
    }

    @Test
    void concreteGenericAndRecursiveJsonBeansAndMapsDecodeBinaryFieldsAcrossDrivers() {
        final ByteBuffer first = ByteBuffer.wrap(new byte[] { 1, 2 });
        final ByteBuffer second = ByteBuffer.wrap(new byte[] { 3, 4 });
        final String file = "{\"bytes\":\"AQI=\",\"chunks\":[\"AQI=\",\"AwQ=\"],\"labels\":{\"AQI=\":\"one\",\"AwQ=\":\"two\"}}";
        final String[] names = { "file", "files", "box" };

        for (final AttachmentColumns row : mapBothDrivers(AttachmentColumns.class, names, file, "[" + file + "]", "{\"payload\":\"AwQ=\"}")) {
            for (final Attachment attachment : List.of(row.file(), row.files().getFirst())) {
                assertEquals(first, attachment.bytes);
                assertEquals(List.of(first, second), List.copyOf(attachment.chunks));
                assertEquals(Map.of(first, "one", second, "two"), attachment.labels);
            }
            assertEquals(second, row.box().data);
        }

        final String[] one = { "file" };
        final var v4 = CassandraExecutor.extractData(resultSet(definitions(one), row(definitions(one), file)), AttachmentColumns.class);
        final var v3 = com.landawn.abacus.da.cassandra.v3.CassandraExecutor.extractData(v3Result(v3Row(one, file)), AttachmentColumns.class);
        for (final var dataset : List.of(v4, v3)) {
            assertEquals(first, assertInstanceOf(Attachment.class, dataset.getColumn("file").getFirst()).bytes);
        }

        final String nested = "{\"next\":{\"value\":[{\"bytes\":\"AQI=\"}]}}";
        final String text = "{\"next\":{\"value\":[\"plain\"]}}";
        for (final AttachmentColumns row : mapBothDrivers(AttachmentColumns.class, new String[] { "nested", "text" }, nested, text)) {
            assertEquals(first, row.nested().next.value.getFirst().bytes);
            assertEquals(List.of("plain"), row.text().next.value);
        }

        final BigDecimal total = new BigDecimal("9007199254740993.12345678901234567890");
        final String item = "{\"payload\":\"AQI=\",\"total\":" + total + ",\"price\":\"9,007,199,254,740,993.12\"}";
        final String items = "[{\"data\":[\"AQI=\",\"AwQ=\"],\"total\":" + total + "},{\"payload\":null}]";
        for (final BinaryColumns row : mapBothDrivers(BinaryColumns.class, new String[] { "item", "items" }, item, items)) {
            assertEquals(first, row.item().data);
            assertEquals(total, row.item().total);
            assertEquals(new BigDecimal("9007199254740993.12"), row.item().price);
            assertEquals(List.of(first, second), List.copyOf(row.items().getFirst().data));
            assertEquals(total, row.items().getFirst().total);
            assertNull(row.items().getLast().data);
        }

        final String[] treeNames = { "tree" };
        final String tree = "{\"AQI=\":{\"AwQ=\":{}},\"AwQ=\":{}}";
        for (final BinaryColumns row : mapBothDrivers(BinaryColumns.class, treeNames, tree)) {
            assertEquals(List.of(first, second), List.copyOf(row.tree().keySet()));
            assertTrue(row.tree().get(first).get(second).isEmpty());
            assertTrue(row.tree().get(second).isEmpty());
        }

        final String collision = "{\"AQI=\":{\"QQ==\":{},\"QR==\":{}}}";
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(row(definitions(treeNames), collision), BinaryColumns.class));
        assertThrows(IllegalArgumentException.class,
                () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toEntity(v3Row(treeNames, collision), BinaryColumns.class));
    }

    // ---- helpers & fixtures ----

    private static Map<String, Object> readTexts(final Object value, final String... names) {
        final ColumnDefinitions defs = definitions(names);
        final Object[] values = new Object[names.length];
        Arrays.fill(values, value);

        final Texts entity = CassandraExecutor.toEntity(row(defs, values), Texts.class);
        final Dataset dataset = CassandraExecutor.extractData(resultSet(defs, row(defs, values)), Texts.class);
        final Map<String, Object> result = new LinkedHashMap<>();

        for (final String name : names) {
            final Object fromEntity = ParserUtil.getBeanInfo(Texts.class).getPropValue(entity, name);
            final Object fromDataset = dataset.getColumn(name).get(0);
            assertEquals(describe(fromEntity), describe(fromDataset), "toEntity and extractData differ for " + name);
            result.put(name, fromEntity);
        }
        return result;
    }

    private static void assertNoBlobForm(final Executable read) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, read);
        assertTrue(e.getMessage().endsWith(" to java.nio.ByteBuffer: the value has no blob form"), e.getMessage());
    }

    private static String describe(final Object value) {
        if (value instanceof final Optional<?> optional) {
            return "Optional[" + (optional.isPresent() ? describe(optional.get()) : "") + "]";
        } else if (value instanceof final Holder<?> holder) {
            return "Holder[" + describe(holder.value()) + "]";
        } else if (value instanceof final ByteBuffer buffer) {
            final byte[] bytes = new byte[buffer.remaining()];
            buffer.duplicate().get(bytes);
            return "ByteBuffer(pos=" + buffer.position() + ", " + Arrays.toString(bytes) + ")";
        } else if (value instanceof final Object[] array) {
            return "Array" + describe(Arrays.asList(array));
        } else if (value instanceof final List<?> list) {
            final List<String> elements = new ArrayList<>();
            list.forEach(element -> elements.add(describe(element)));
            return elements.toString();
        } else if (value instanceof final Set<?> set) {
            final List<String> elements = new ArrayList<>();
            set.forEach(element -> elements.add(describe(element)));
            elements.sort(null);
            return "Set" + elements;
        } else if (value instanceof final Map<?, ?> map) {
            final Map<String, String> entries = new TreeMap<>();
            map.forEach((key, entryValue) -> entries.put(key instanceof ByteBuffer ? describe(key) : String.valueOf(key), describe(entryValue)));
            return entries.toString();
        }
        return value == null ? "null" : value.getClass().getSimpleName() + ":" + value;
    }

    private static void assertBufferContents(final BinaryIterables row, final boolean written) {
        for (final Iterable<ByteBuffer> chunks : List.of(row.chunks(), row.batch().getFirst(), row.wrapped().orElseThrow())) {
            final Iterator<ByteBuffer> iterator = chunks.iterator();
            for (final byte expected : new byte[] { 65, 66 }) {
                final ByteBuffer buffer = iterator.next();
                assertEquals(written ? 1 : 0, buffer.position());
                assertEquals(1, buffer.limit());
                assertEquals(expected, buffer.get(0));
            }
            assertFalse(iterator.hasNext());
        }
    }

    private static <T> List<T> mapBothDrivers(final Class<T> type, final String[] names, final Object... values) {
        final ColumnDefinitions defs = definitions(names);
        final Row v4 = row(defs, values);
        final com.datastax.driver.core.Row v3 = v3Row(names, values);
        return List.of(CassandraExecutor.toEntity(v4, type), CassandraExecutor.toList(resultSet(defs, v4), type).getFirst(),
                com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toEntity(v3, type),
                com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(v3Result(v3), type).getFirst());
    }

    private static Row row(final ColumnDefinitions definitions, final Object... values) {
        final Row row = mock(Row.class);
        when(row.getColumnDefinitions()).thenReturn(definitions);
        for (int i = 0; i < values.length; i++) {
            when(row.getObject(i)).thenReturn(values[i]);
        }
        return row;
    }

    private static ResultSet resultSet(final ColumnDefinitions definitions, final Row... rows) {
        final ResultSet resultSet = mock(ResultSet.class);
        when(resultSet.getColumnDefinitions()).thenReturn(definitions);
        when(resultSet.iterator()).thenAnswer(inv -> Arrays.asList(rows).iterator());
        when(resultSet.getAvailableWithoutFetching()).thenReturn(rows.length);
        return resultSet;
    }

    private static com.datastax.driver.core.Row v3Row(final String[] names, final Object... values) {
        final com.datastax.driver.core.Row row = mock(com.datastax.driver.core.Row.class);
        final com.datastax.driver.core.ColumnDefinitions columns = mock(com.datastax.driver.core.ColumnDefinitions.class);
        when(row.getColumnDefinitions()).thenReturn(columns);
        when(columns.size()).thenReturn(names.length);
        for (int i = 0; i < names.length; i++) {
            when(columns.getName(i)).thenReturn(names[i]);
            when(columns.getType(i)).thenReturn(com.datastax.driver.core.DataType.text());
            when(row.getObject(i)).thenReturn(values[i]);
        }
        return row;
    }

    private static com.datastax.driver.core.ResultSet v3Result(final com.datastax.driver.core.Row... rows) {
        final com.datastax.driver.core.ColumnDefinitions defs = rows[0].getColumnDefinitions();
        final com.datastax.driver.core.ResultSet rs = mock(com.datastax.driver.core.ResultSet.class);
        when(rs.getColumnDefinitions()).thenReturn(defs);
        when(rs.getAvailableWithoutFetching()).thenReturn(rows.length);
        when(rs.iterator()).thenAnswer(invocation -> Arrays.asList(rows).iterator());
        when(rs.all()).thenReturn(Arrays.asList(rows));
        when(rs.one()).thenReturn(rows[0]);
        return rs;
    }

    public static class Texts {
        private ByteBuffer bb;
        private List<ByteBuffer> lbb;
        private Optional<ByteBuffer> obb;
        private ByteBuffer[] abb;
        private Set<ByteBuffer> sbb;
        private Map<ByteBuffer, String> mbb;
        private List<Set<ByteBuffer>> lsbb;

        public ByteBuffer getBb() {
            return bb;
        }

        public void setBb(final ByteBuffer bb) {
            this.bb = bb;
        }

        public List<ByteBuffer> getLbb() {
            return lbb;
        }

        public void setLbb(final List<ByteBuffer> lbb) {
            this.lbb = lbb;
        }

        public Optional<ByteBuffer> getObb() {
            return obb;
        }

        public void setObb(final Optional<ByteBuffer> obb) {
            this.obb = obb;
        }

        public ByteBuffer[] getAbb() {
            return abb;
        }

        public void setAbb(final ByteBuffer[] abb) {
            this.abb = abb;
        }

        public Set<ByteBuffer> getSbb() {
            return sbb;
        }

        public void setSbb(final Set<ByteBuffer> sbb) {
            this.sbb = sbb;
        }

        public Map<ByteBuffer, String> getMbb() {
            return mbb;
        }

        public void setMbb(final Map<ByteBuffer, String> mbb) {
            this.mbb = mbb;
        }

        public List<Set<ByteBuffer>> getLsbb() {
            return lsbb;
        }

        public void setLsbb(final List<Set<ByteBuffer>> lsbb) {
            this.lsbb = lsbb;
        }
    }

    public static class BinaryRow {
        private List<ByteBuffer> buffers;
        private List<java.util.Optional<ByteBuffer>> wrapped;

        public List<ByteBuffer> getBuffers() {
            return buffers;
        }

        public void setBuffers(final List<ByteBuffer> buffers) {
            this.buffers = buffers;
        }

        public List<java.util.Optional<ByteBuffer>> getWrapped() {
            return wrapped;
        }

        public void setWrapped(final List<java.util.Optional<ByteBuffer>> wrapped) {
            this.wrapped = wrapped;
        }
    }

    public record TypedAddress<T>(T street, int zip) {
    }

    public record AddressMembers(Set<TypedAddress<Number>> beans, Set<TypedAddress<java.util.Optional<Number>>> wrapped, Set<Map<String, Number>> maps,
            Set<TypedAddress<List<Number>>> amounts, List<TypedAddress<Number>> ordinary) {
    }

    public record AddressIndexes(Map<TypedAddress<Number>, TypedAddress<Number>> indexes) {
    }

    public record AddressMember(Set<TypedAddress<Number>> single) {
    }

    public record Amount(Number amount) {
    }

    public record FormattedAmount(@JsonXmlField(numberFormat = "#,##0.00") Number amount) {
    }

    public record JsonNumbers(List<Number> amounts, List<java.util.Optional<Number>> wrapped, Number[] array, Map<String, Number> byKey, Amount nested) {
    }

    public record JsonKeys(Map<Long, String> data) {
    }

    public record JsonBinary(Map<Number, ByteBuffer> data) {
    }

    public record Blob(ByteBuffer bytes) {
    }

    public record BinaryCollections(List<ByteBuffer> ordered, Set<ByteBuffer> unique, Set<Blob> nested) {
    }

    public record BinaryWrappers(List<Optional<ByteBuffer>> optional, List<Nullable<ByteBuffer>> nullable, List<Holder<ByteBuffer>> held) {
    }

    public record BinaryMaps(Map<Integer, String> labels, Map<Integer, ByteBuffer> binary, SequencedMap<Integer, ByteBuffer> ordered,
            SequencedSet<ByteBuffer> distinct, ImmutableBiMap<Integer, ByteBuffer> inverse, SequencedCollection<ByteBuffer> sequence,
            ImmutableCollection<ByteBuffer> immutable) {
    }

    public record ImmutableBinary(ImmutableList<ByteBuffer> list, ImmutableSet<ByteBuffer> set, ImmutableMap<String, ByteBuffer> map) {
    }

    public record NumberProjection(Number amount, java.util.Optional<Number> maybe, Holder<Number> held, Optional<Number> optional) {
    }

    public static class FixedNumbers extends ArrayList<Number> {
        private static final long serialVersionUID = 1L;
    }

    public static class FixedLabels extends LinkedHashMap<Long, String> {
        private static final long serialVersionUID = 1L;
    }

    public static class Flipped<V, K> extends LinkedHashMap<K, V> {
        private static final long serialVersionUID = 1L;
    }

    public static class FixedBuffers extends ArrayList<ByteBuffer> {
        private static final long serialVersionUID = 1L;
    }

    public static class FixedDoubles extends ArrayList<Double> {
        private static final long serialVersionUID = 1L;
    }

    public static class RecursiveValues extends ArrayList<RecursiveValues> {
        private static final long serialVersionUID = 1L;
    }

    public record InheritedTypes(FixedNumbers amounts, FixedLabels labels, Flipped<String, Long> flipped, FixedBuffers buffers, FixedDoubles vector) {
    }

    public record NestedBinary(Flipped<Flipped<ByteBuffer, Long>, Long> data) {
    }

    public record Tree(RecursiveValues children) {
    }

    public static class Box<T> {
        @JsonXmlField(aliases = "payload")
        public T data;
        public Number total;
        @JsonXmlField(numberFormat = "#,##0.00")
        public Number price;
    }

    public static class Attachment {
        public ByteBuffer bytes;
        public Set<ByteBuffer> chunks;
        public Map<ByteBuffer, String> labels;
    }

    public static class BinaryBox extends Box<ByteBuffer> {
    }

    public static class BinaryBatch extends ArrayList<Iterable<ByteBuffer>> {
        private static final long serialVersionUID = 1L;
    }

    public record BinaryIterables(Iterable<ByteBuffer> chunks, BinaryBatch batch, java.util.Optional<Iterable<ByteBuffer>> wrapped) {
    }

    public record DistinctNumbers(Set<Number> members, Map<Number, String> labels, Set<java.util.Optional<Number>> wrapped, Map<List<Number>, Number> nested) {
    }

    public record DecimalFile(Number amount, ByteBuffer bytes) {
    }

    public record CompositeKeys(Map<List<Number>, String> labels, Set<DecimalFile> files) {
    }

    public record DynamicKeys(Map<Object, String> names, Map<Object, ByteBuffer> blobs, Set<Object> members, Map<String, Set<Object>> nested) {
    }

    public record DynamicBinaryMembers(Set<Map<ByteBuffer, Object>> files) {
    }

    public record BinaryDecimalMembers(Set<Map<ByteBuffer, Number>> members, List<Set<Map<ByteBuffer, Number>>> nested,
            List<Map<ByteBuffer, Number>> ordinary) {
    }

    public record InverseKeys(BiMap<String, Number> mutable, ImmutableBiMap<String, Number> immutable) {
    }

    public static class Node<T> {
        public Node<List<T>> next;
        public T value;
    }

    public record AttachmentColumns(Attachment file, List<Attachment> files, BinaryBox box, Node<Attachment> nested, Node<String> text) {
    }

    public static class BinaryTree extends LinkedHashMap<ByteBuffer, BinaryTree> {
        private static final long serialVersionUID = 1L;
    }

    public record BinaryColumns(Box<ByteBuffer> item, List<Box<Set<ByteBuffer>>> items, BinaryTree tree) {
    }
}
