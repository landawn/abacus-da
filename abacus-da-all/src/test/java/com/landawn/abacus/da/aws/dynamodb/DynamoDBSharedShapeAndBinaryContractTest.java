/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.aws.dynamodb;

import static com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.buffer;
import static com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.bytes;
import static com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.forEachSdk;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.SortedSet;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import com.amazonaws.services.dynamodbv2.model.AttributeValue;
import com.amazonaws.services.dynamodbv2.model.QueryResult;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.BinarySet;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.Sdk;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.util.EnumType;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.ImmutableBiMap;
import com.landawn.abacus.util.ImmutableCollection;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.Pair;
import com.landawn.abacus.util.u.Nullable;

import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;

/**
 * Shared cross-SDK (v1 and v2) contracts for mismatched attribute shapes, binary scalar/element
 * conversions, native binary wrappers, cyclic/deep wrapper encoding, and round-trip behavior.
 */
public class DynamoDBSharedShapeAndBinaryContractTest {

    private static final byte[] BINARY_BYTES = { 1, 2, 3 };

    // ---- Queue construction & mismatched shapes ----

    @Test
    void emptyAndPopulatedQueuesUseCorrectConstructorsAndCapacities() {
        forEachSdk(sdk -> {
            for (final String context : List.of("top", "direct", "list")) {
                final TypedLeaf leaf = readTyped(sdk, context, Map.of("priorityQueue", List.of(), "untypedQueue", List.of(), "longQueue", List.of()));
                assertAll(context, () -> assertEquals(0, leaf.getPriorityQueue().size()), () -> assertEquals(0, leaf.getUntypedQueue().size()),
                        () -> assertEquals(0, leaf.getLongQueue().size()));
            }
            assertEquals(List.of("x"), List.copyOf(sdk.read(Map.of("untypedQueue", List.of("x")), TypedRoot.class).getUntypedQueue()));

            final TypedRoot root = sdk.read(Map.of("bufferQueue", buffer(1, 2), "longQueue", List.of(1, 2)), TypedRoot.class);
            assertEquals(1, root.getBufferQueue().size());
            assertArrayEquals(new byte[] { 1, 2 }, bytes(root.getBufferQueue().peek()));
            assertEquals(List.of(1L, 2L), List.copyOf(root.getLongQueue()));
            assertEquals(List.of(3L), List.copyOf(readTyped(sdk, "list", Map.of("longQueue", List.of(3))).getLongQueue()));
            assertEquals(0, readTyped(sdk, "list", Map.of("longQueue", List.of())).getLongQueue().size());
        });
    }

    @Test
    void boolValuesInJsonContextApplyPropertyFormatsAndTypes() {
        forEachSdk(sdk -> assertAll(() -> assertThrows(ParsingException.class, () -> readFlags(sdk, Map.of("formattedFlag", true))),
                () -> assertThrows(ParsingException.class, () -> readFlags(sdk, Map.of("formattedFlag", "true"))),
                () -> assertThrows(UnsupportedOperationException.class, () -> readFlags(sdk, Map.of("datedFlag", false))),
                () -> assertThrows(ParsingException.class, () -> readFlags(sdk, Map.of("formattedLong", true))),
                () -> assertThrows(ParsingException.class, () -> readFlags(sdk, Map.of("formattedObject", true))),
                () -> assertSame(Boolean.TRUE, readFlags(sdk, Map.of("flag", true)).getFlag()),
                () -> assertEquals(true, readFlags(sdk, Map.of("primitiveFlag", true)).isPrimitiveFlag()),
                () -> assertEquals("true", readFlags(sdk, Map.of("text", true)).getText()),
                () -> assertSame(Boolean.TRUE, readFlags(sdk, Map.of("untyped", true)).getUntyped()),
                () -> assertSame(Boolean.FALSE, readFlags(sdk, Map.of("comparable", false)).getComparable()),
                () -> assertThrows(NumberFormatException.class, () -> readFlags(sdk, Map.of("count", true))),
                () -> assertSame(Boolean.TRUE, sdk.read(Map.of("direct", Map.of("formattedFlag", true)), FlagRoot.class).getDirect().getFormattedFlag())));
    }

    @Test
    void mismatchedValuesInTopLevelAndJsonContextsConvertOrFailConsistently() {
        forEachSdk(sdk -> assertAll(
                () -> assertThrows(IllegalArgumentException.class,
                        () -> sdk.read(Map.of("leaves", List.of(Map.of("nestedLongs", List.of(true)))), ShapeRoot.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> sdk.read(Map.of("leaves", List.of(Map.of("longLists", Map.of("a", Map.of("b", 1))))), ShapeRoot.class)),
                () -> assertEquals(Optional.of(List.of("true")), sdk.read(Map.of("optionalStrings", true), ShapeRoot.class).getOptionalStrings()), () -> {
                    final ShapeLeaf leaf = sdk
                            .read(Map.of("leaves", List.of(Map.of("nestedLongs", new BinarySet(List.of(buffer(1, 2), buffer(3)))))), ShapeRoot.class)
                            .getLeaves()
                            .get(0);
                    assertEquals(List.of(List.of(1L, 2L), List.of(3L)), leaf.getNestedLongs());
                }, () -> {
                    final List<?> wrapped = sdk.read(Map.of("leaves", List.of(Map.of("nestedObjects", List.of(buffer(4, 5))))), ShapeRoot.class)
                            .getLeaves()
                            .get(0)
                            .getNestedObjects()
                            .get(0);
                    assertEquals(1, wrapped.size());
                    assertArrayEquals(new byte[] { 4, 5 }, bytes(wrapped.get(0)));
                }, () -> assertThrows(IllegalArgumentException.class, () -> sdk.read(Map.of("longs", Map.of("a", 1)), ShapeRoot.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> sdk.read(Map.of("longSet", Map.of("a", 1)), ShapeRoot.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> sdk.read(Map.of("longs", true), ShapeRoot.class)), () -> {
                    final List<?> strings = sdk.read(Map.of("strings", Map.of("a", "1")), ShapeRoot.class).getStrings();
                    assertEquals(1, strings.size());
                    assertEquals(Map.of("a", "1"), N.fromJson(assertInstanceOf(String.class, strings.get(0)), Map.class));
                }));
    }

    @Test
    void nestedImmutableContainersConcurrentNullsCodeEnumsNumbersAndAlternateShapes() {
        final Map<String, Object> nullValue = new LinkedHashMap<>();
        nullValue.put("k", null);

        forEachSdk(sdk -> {
            for (final String context : List.of("direct", "array", "list")) {
                final ShapeLeaf leaf = readLeaf(sdk, context,
                        Map.of("namedValues", List.of(Map.of("name", "a")), "namedIndex", Map.of("k", Map.of("name", "b"))));
                assertInstanceOf(ImmutableCollection.class, leaf.getNamedValues(), context);
                assertInstanceOf(ImmutableBiMap.class, leaf.getNamedIndex(), context);
                assertEquals("a", leaf.getNamedValues().iterator().next().getName(), context);
                assertEquals("b", leaf.getNamedIndex().get("k").getName(), context);
            }

            for (final String context : List.of("direct", "array")) {
                final Map<String, Object> keys = new LinkedHashMap<>();
                keys.put("1", "one");
                keys.put("2.5", "two and a half");
                final ShapeLeaf leaf = readLeaf(sdk, context, Map.of("numberKeys", keys));
                assertEquals(Set.of(1, 2.5d), leaf.getNumberKeys().keySet(), context);
                assertEquals("one", leaf.getNumberKeys().get(1), context);

                final Map<String, Object> colliding = new LinkedHashMap<>();
                colliding.put("1", "one");
                colliding.put("01", "zero-one");
                final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                        () -> readLeaf(sdk, context, Map.of("numberKeys", colliding)), context);
                assertEquals(IllegalArgumentException.class, failure.getClass(), failure.getMessage());
            }

            assertAll(() -> assertRejectedNull(() -> sdk.read(Map.of("concurrent", nullValue), ShapeRoot.class)),
                    () -> assertRejectedNull(() -> sdk.read(Map.of("leaves", List.of(Map.of("concurrent", nullValue))), ShapeRoot.class)),
                    () -> assertRejectedNull(() -> sdk.read(Map.of("direct", Map.of("concurrent", nullValue)), ShapeRoot.class)));

            final ShapeRoot enumOriginal = new ShapeRoot();
            enumOriginal.setCoded(Status.FIRST);
            assertAll(() -> assertSame(Status.SECOND, sdk.read(Map.of("coded", 20), ShapeRoot.class).getCoded()),
                    () -> assertSame(Status.SECOND, sdk.read(Map.of("coded", "SECOND"), ShapeRoot.class).getCoded()),
                    () -> assertThrows(IllegalArgumentException.class, () -> sdk.read(Map.of("coded", 1), ShapeRoot.class)),
                    () -> assertSame(Status.FIRST, sdk.roundTrip(enumOriginal, ShapeRoot.class).getCoded()));

            for (final String context : List.of("top", "direct", "list")) {
                assertAll(context, () -> assertEquals(5, readTyped(sdk, context, Map.of("number", 5)).getNumber()),
                        () -> assertEquals(1.5d, readTyped(sdk, context, Map.of("number", 1.5)).getNumber()),
                        () -> assertEquals(new BigInteger("123456789012345678901234567890"),
                                readTyped(sdk, context, Map.of("number", new BigInteger("123456789012345678901234567890"))).getNumber()));
            }
            final TypedRoot numberOriginal = new TypedRoot();
            numberOriginal.setNumber(42L);
            assertEquals(42, sdk.roundTrip(numberOriginal, TypedRoot.class).getNumber());
            final BigDecimal precise = new BigDecimal("12345678901234567890.123");
            numberOriginal.setNumber(precise);
            assertEquals(0, precise.compareTo((BigDecimal) sdk.roundTrip(numberOriginal, TypedRoot.class).getNumber()));
            assertAll(() -> assertThrows(NumberFormatException.class, () -> sdk.read(Map.of("number", true), TypedRoot.class)),
                    () -> assertThrows(NumberFormatException.class, () -> readTyped(sdk, "list", Map.of("number", List.of(1)))),
                    () -> assertThrows(NumberFormatException.class, () -> sdk.read(Map.of("numbers", List.of(true)), TypedRoot.class)),
                    () -> assertThrows(IllegalArgumentException.class, () -> sdk.read(Map.of("number", buffer(1)), TypedRoot.class)));

            for (final String context : List.of("list", "top")) {
                final TypedLeaf leaf = readTyped(sdk, context,
                        Map.of("nestedObjects", Map.of("a", 1), "namedArrays", Map.of("name", "x"), "longMaps", Map.of("a", 1)));
                assertAll(context, () -> assertEquals(List.of(List.of(Map.of("a", "1"))), leaf.getNestedObjects()), () -> {
                    final Named[] named = assertInstanceOf(Named[].class, leaf.getNamedArrays().get(0));
                    assertEquals("x", named[0].getName());
                }, () -> assertEquals(Map.of("a", 1L), leaf.getLongMaps()[0]),
                        () -> assertThrows(NumberFormatException.class, () -> readTyped(sdk, context, Map.of("optionalLongs", true))),
                        () -> assertThrows(NumberFormatException.class, () -> readTyped(sdk, context, Map.of("optionalLongs", Map.of("a", 1)))));
            }

            assertAll(() -> assertEquals(Pair.of(1L, 2L), sdk.read(Map.of("pair", "[1, 2]"), TypedRoot.class).getPair()),
                    () -> assertEquals(Pair.of(1L, 2L), sdk.read(Map.of("pair", List.of(1, 2)), TypedRoot.class).getPair()),
                    () -> assertEquals(Optional.of(123L), sdk.read(Map.of("optionalLongs", "123"), TypedRoot.class).getOptionalLongs()[0]),
                    () -> assertThrows(IllegalArgumentException.class, () -> sdk.read(Map.of("pair", buffer(1, 2)), TypedRoot.class)));
        });
    }

    // ---- Empty wrappers, delete updates, base64/binary round-trips ----

    @Test
    void emptyWrappersDeleteUpdatesAndWrappedBinaryRoundTripAcrossSdks() {
        for (final Object empty : Arrays.asList(null, Optional.empty(), Nullable.empty(), Holder.of(null))) {
            assertNull(DynamoDBExecutor.toAttributeValueUpdate(empty, com.amazonaws.services.dynamodbv2.model.AttributeAction.DELETE).getValue(),
                    String.valueOf(empty));
            assertNull(com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor
                    .toAttributeValueUpdate(empty, software.amazon.awssdk.services.dynamodb.model.AttributeAction.DELETE)
                    .value(), String.valueOf(empty));
            assertSame(Boolean.TRUE,
                    DynamoDBExecutor.toAttributeValueUpdate(empty, com.amazonaws.services.dynamodbv2.model.AttributeAction.PUT).getValue().getNULL());
        }
        assertEquals("x",
                DynamoDBExecutor.toAttributeValueUpdate(Optional.of("x"), com.amazonaws.services.dynamodbv2.model.AttributeAction.DELETE).getValue().getS());

        assertSame(Boolean.TRUE, DynamoDBExecutor.toAttributeValue(Optional.empty()).getNULL());
        assertSame(Boolean.TRUE, DynamoDBExecutor.toAttributeValue(Holder.of(null)).getNULL());
        assertSame(Boolean.TRUE, com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toAttributeValue(Optional.empty()).nul());
        assertSame(Boolean.TRUE, com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toAttributeValue(Nullable.empty()).nul());

        final String base64 = Base64.getEncoder().encodeToString(new byte[] { 7, 8, 9 });
        final ByteBuffer direct = ByteBuffer.allocateDirect(6);
        direct.put(new byte[] { 9, 1, 2, 3, 8, 8 }).position(1).limit(4);
        final ByteBuffer heap = ByteBuffer.wrap(new byte[] { 9, 1, 2, 3, 8 }, 1, 3);

        forEachSdk(sdk -> {
            final WrapperRoot emptyRoot = new WrapperRoot();
            emptyRoot.setText(Optional.empty());
            emptyRoot.setHeld(Holder.of(null));
            emptyRoot.setNullable(Nullable.empty());
            final WrapperRoot roundTripped = sdk.roundTrip(emptyRoot, WrapperRoot.class);
            assertAll(() -> assertEquals(Optional.empty(), roundTripped.getText()), () -> assertNull(roundTripped.getHeld().value()),
                    () -> assertEquals(Nullable.empty(), roundTripped.getNullable()));

            final Map<String, Object> nullHeld = new LinkedHashMap<>();
            nullHeld.put("heldOptional", null);
            assertEquals(Optional.empty(), sdk.read(nullHeld, WrapperRoot.class).getHeldOptional().value());
            final WrapperRoot heldEmpty = new WrapperRoot();
            heldEmpty.setHeldOptional(Holder.of(Optional.empty()));
            assertEquals(Optional.empty(), sdk.roundTrip(heldEmpty, WrapperRoot.class).getHeldOptional().value());

            final WrapperRoot base64Read = sdk.read(Map.of("buffer", base64, "abacusBuffer", base64, "nullableBuffer", base64, "heldBuffer", base64),
                    WrapperRoot.class);
            assertAll(() -> assertEquals(0, base64Read.getBuffer().orElseThrow().position()),
                    () -> assertArrayEquals(new byte[] { 7, 8, 9 }, bytes(base64Read.getBuffer().orElseThrow())),
                    () -> assertArrayEquals(new byte[] { 7, 8, 9 }, bytes(base64Read.getAbacusBuffer().get())),
                    () -> assertArrayEquals(new byte[] { 7, 8, 9 }, bytes(base64Read.getNullableBuffer().get())),
                    () -> assertArrayEquals(new byte[] { 7, 8, 9 }, bytes(base64Read.getHeldBuffer().value())));
            for (final String property : List.of("buffer", "abacusBuffer", "nullableBuffer", "heldBuffer")) {
                assertArrayEquals(new byte[] { 7, 8, 9 }, sdk.writtenBinary(base64Read, property), property);
            }

            for (final String context : List.of("top", "direct", "array")) {
                final ByteBuffer buf = "top".equals(context) ? sdk.read(Map.of("buffer", base64), ShapeRoot.class).getBuffer()
                        : readLeaf(sdk, context, Map.of("buffer", base64)).getBuffer();
                assertEquals(0, buf.position(), context);
                assertArrayEquals(new byte[] { 7, 8, 9 }, bytes(buf), context);
            }

            final ByteBuffer nested = readLeaf(sdk, "list", Map.of("buffer", base64)).getBuffer();
            final ByteBuffer jsonText = sdk.read(Map.of("leaves", "[{\"buffer\":\"" + base64 + "\"}]"), ShapeRoot.class).getLeaves().get(0).getBuffer();
            for (final ByteBuffer buf : List.of(nested, jsonText)) {
                assertEquals(3, buf.position());
                assertEquals(3, buf.limit());
                assertArrayEquals(new byte[] { 7, 8, 9 }, bytes(buf.duplicate().flip()));
            }

            for (final ByteBuffer source : List.of(heap, direct, heap.asReadOnlyBuffer())) {
                final WrapperRoot original = new WrapperRoot();
                original.setBuffer(Optional.of(source));
                original.setAbacusBuffer(com.landawn.abacus.util.u.Optional.of(source));
                original.setNullableBuffer(Nullable.of(source));
                original.setHeldBuffer(Holder.of(source));
                original.setNestedBuffer(Optional.of(Optional.of(source)));

                for (final String property : List.of("buffer", "abacusBuffer", "nullableBuffer", "heldBuffer", "nestedBuffer")) {
                    assertArrayEquals(new byte[] { 1, 2, 3 }, sdk.writtenBinary(original, property), property);
                }

                final WrapperRoot result = sdk.roundTrip(original, WrapperRoot.class);
                assertAll(() -> assertArrayEquals(new byte[] { 1, 2, 3 }, bytes(result.getBuffer().orElseThrow())),
                        () -> assertArrayEquals(new byte[] { 1, 2, 3 }, bytes(result.getAbacusBuffer().get())),
                        () -> assertArrayEquals(new byte[] { 1, 2, 3 }, bytes(result.getNullableBuffer().get())),
                        () -> assertArrayEquals(new byte[] { 1, 2, 3 }, bytes(result.getHeldBuffer().value())),
                        () -> assertArrayEquals(new byte[] { 1, 2, 3 }, bytes(result.getNestedBuffer().orElseThrow().orElseThrow())),
                        () -> assertEquals(1, source.position()), () -> assertEquals(4, source.limit()));
            }

            final WrapperRoot bytesOriginal = new WrapperRoot();
            bytesOriginal.setBytes(Optional.of(new byte[] { 1, 2, 3 }));
            if (sdk == Sdk.V2) {
                assertArrayEquals(new byte[] { 1, 2, 3 }, sdk.writtenBinary(bytesOriginal, "bytes"));
                assertArrayEquals(new byte[] { 1, 2, 3 },
                        com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toAttributeValue(Optional.of(new byte[] { 1, 2, 3 })).b().asByteArray());
            } else {
                assertNull(sdk.writtenBinary(bytesOriginal, "bytes"));
            }
            assertArrayEquals(new byte[] { 1, 2, 3 }, sdk.roundTrip(bytesOriginal, WrapperRoot.class).getBytes().orElseThrow());
        });
    }

    @Test
    void binaryValuesForTypedCollectionsAndBufferCompatibleSlots() {
        forEachSdk(sdk -> {
            assertAll(() -> assertEquals(List.of(1L, 2L), sdk.read(Map.of("longs", buffer(1, 2)), ShapeRoot.class).getLongs()),
                    () -> assertEquals(List.of(3L, 4L),
                            sdk.read(Map.of("leaves", List.of(Map.of("longValues", buffer(3, 4)))), ShapeRoot.class).getLeaves().get(0).getLongValues()),
                    () -> {
                        final List<ByteBuffer> buffers = sdk.read(Map.of("optionalBuffers", buffer(1, 2)), ShapeRoot.class).getOptionalBuffers().orElseThrow();
                        assertEquals(1, buffers.size());
                        assertArrayEquals(new byte[] { 1, 2 }, bytes(buffers.get(0)));
                    }, () -> {
                        final List<byte[]> arrays = sdk.read(Map.of("byteArrayLists", Map.of("k", buffer(5, 6))), ShapeRoot.class).getByteArrayLists().get("k");
                        assertEquals(1, arrays.size());
                        assertArrayEquals(new byte[] { 5, 6 }, arrays.get(0));
                    }, () -> {
                        final List<List<ByteBuffer>> nested = sdk.read(Map.of("leaves", List.of(Map.of("bufferLists", List.of(buffer(7, 8))))), ShapeRoot.class)
                                .getLeaves()
                                .get(0)
                                .getBufferLists();
                        assertEquals(1, nested.get(0).size());
                        assertArrayEquals(new byte[] { 7, 8 }, bytes(nested.get(0).get(0)));
                    }, () -> assertThrows(IllegalArgumentException.class, () -> sdk.read(Map.of("longMap", buffer(1, 2)), ShapeRoot.class)));

            for (final String context : List.of("direct", "list", "top")) {
                final TypedLeaf leaf = readTyped(sdk, context, Map.of("longValues", buffer(1, 2), "longArray", buffer(3, 4), "byteArrays", buffer(5, 6)));
                assertAll(context, () -> assertEquals(List.of(1L, 2L), leaf.getLongValues()),
                        () -> assertArrayEquals(new Long[] { 3L, 4L }, leaf.getLongArray()), () -> {
                            assertEquals(1, leaf.getByteArrays().size());
                            assertArrayEquals(new byte[] { 5, 6 }, leaf.getByteArrays().get(0));
                        }, () -> assertThrows(IllegalArgumentException.class, () -> readTyped(sdk, context, Map.of("longMap", buffer(1, 2)))));

                assertArrayEquals(new byte[] { 1, 2 }, bytes(readTyped(sdk, context, Map.of("comparable", buffer(1, 2))).getComparable()), context);
                final TypedLeaf coerced = readTyped(sdk, context, Map.of("dates", buffer(1, 2), "chars", buffer(1, 65)));
                assertEquals(List.of(new Date(1), new Date(2)), coerced.getDates(), context);
                assertEquals(List.of((char) 1, 'A'), coerced.getChars(), context);
            }

            final ByteBuffer[] buffers = sdk.read(Map.of("bufferArray", buffer(7, 8)), TypedRoot.class).getBufferArray();
            assertEquals(1, buffers.length);
            assertArrayEquals(new byte[] { 7, 8 }, bytes(buffers[0]));
        });
    }

    // ---- Native binary wrappers, nulls, holders, cycles, and deep wrappers ----

    @ParameterizedTest
    @EnumSource(Sdk.class)
    void nativeWrappersPreserveBinarySlicesNullsAndHolderArrayContexts(final Sdk sdk) {
        for (final boolean empty : new boolean[] { false, true }) {
            final ByteBuffer source = sourceBuffer(empty);
            final int position = source.position();
            final int limit = source.limit();
            final Map<String, Object> bean = Map.of("buffer", source, "bytes", source);
            final Map<String, Object> leafItem = Map.of("bytes", source, "buffer", source, "bean", bean, "abacus", source, "nullable", source, "held", bean,
                    "nested", source, "bufferList", List.of(source), "bytesMap", Map.of("key", source));
            final NativeWrapperHolder result = sdk.read(Map.of("leaf", leafItem, "leaves", List.of(leafItem), "bufferElements", List.of(source), "beanValues",
                    Map.of("key", bean), "nestedBytes", List.of(source)), NativeWrapperHolder.class);

            final byte[] expected = empty ? new byte[0] : new byte[] { 1, 2, -3 };
            assertNativeWrapperLeaf(sdk.read(leafItem, NativeWrapperLeaf.class), expected);
            assertNativeWrapperHolder(result, expected);
            assertEquals(position, source.position());
            assertEquals(limit, source.limit());
        }

        final Map<String, Object> nilLeaf = DynamoDBMappingFixtures.nullableMap("bytes", "buffer", "bean", "abacus", "nullable", "held", "nested", "bufferList",
                "bytesMap");
        final List<Object> nilList = java.util.Collections.singletonList(null);
        final Map<String, Object> nilMap = DynamoDBMappingFixtures.nullableMap("key");
        final NativeWrapperHolder nilHolder = sdk.read(Map.of("leaf", nilLeaf, "leaves", List.of(nilLeaf), "bufferElements", nilList, "abacusElements", nilList,
                "nullableElements", nilList, "heldElements", nilList, "beanValues", nilMap, "nestedBytes", nilList, "heldValues", nilMap),
                NativeWrapperHolder.class);
        assertNullNativeWrapperLeaf(sdk.read(nilLeaf, NativeWrapperLeaf.class));
        assertNullNativeWrapperHolder(nilHolder);

        final NativeWrapperHolder nativeHolders = sdk.read(Map.of("holderArray", nilList, "holderArrays", List.of(nilList)), NativeWrapperHolder.class);
        final NativeWrapperHolder serializedHolders = sdk.read(Map.of("holderArray", "[null]"), NativeWrapperHolder.class);
        assertNull(nativeHolders.getHolderArray()[0].value());
        assertNull(nativeHolders.getHolderArrays().get(0)[0]);
        assertNull(serializedHolders.getHolderArray()[0]);
    }

    @Test
    void cyclicAndDeeplyNestedWrappersRejectCyclesAndEncodeReadableBytes() {
        final Holder<Object> self = new Holder<>();
        self.setValue(self);
        final Holder<Object> indirect = new Holder<>();
        indirect.setValue(Optional.of(Nullable.of(Holder.of(indirect))));

        for (final Object cycle : List.of(self, Optional.of(indirect))) {
            assertTimeoutPreemptively(Duration.ofSeconds(30), () -> {
                assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toAttributeValue(cycle));
                assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toAttributeValue(cycle));
            });
        }

        final ByteBuffer source = sourceBuffer(false);
        Object wrapped = source;
        for (int i = 0; i < 100; i++) {
            wrapped = Holder.of(Optional.of(wrapped));
        }
        assertEquals(source, DynamoDBExecutor.toAttributeValue(wrapped).getB());
        assertArrayEquals(new byte[] { 1, 2, -3 }, com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toAttributeValue(wrapped).b().asByteArray());
        assertEquals(1, source.position());
    }

    // ---- Binary scalar, BS/L/M element, and dotted binary conversions ----

    @Test
    void binaryScalarTargetsAndDirectOrJsonContextBeansMatchSdkV2() {
        final AttributeValue nested = new AttributeValue().withM(Map.of("value", v1Binary()));
        final AttributeValue nestedText = new AttributeValue().withM(Map.of("text", v1Binary()));

        assertAll(() -> assertThrows(NumberFormatException.class, () -> v1BinaryTarget("boxedLong")),
                () -> assertThrows(NumberFormatException.class, () -> v1BinaryTarget("primitiveInt")),
                () -> assertThrows(NumberFormatException.class, () -> v1BinaryTarget("decimal")),
                () -> assertThrows(IllegalArgumentException.class, () -> v1BinaryTarget("date")),
                () -> assertThrows(IllegalArgumentException.class, () -> v1BinaryTarget("uuid")),
                () -> assertThrows(IllegalArgumentException.class, () -> v1BinaryTarget("color")),
                () -> assertThrows(NumberFormatException.class, () -> v1BinaryTarget("optionalLong")),
                () -> assertThrows(RuntimeException.class, () -> v1BinaryTarget("nested")), () -> assertEquals("[1, 2, 3]", v1BinaryTarget("text").getText()),
                () -> assertEquals("[1, 2, 3]", v2BinaryTarget("text").getText()),
                () -> assertArrayEquals(new long[] { 1, 2, 3 }, v1BinaryTarget("longs").getLongs()),
                () -> assertThrows(NumberFormatException.class, () -> DynamoDBExecutor.toEntity(Map.of("nested", nested), BinaryTarget.class)),
                () -> assertEquals("[1, 2, 3]", DynamoDBExecutor.toEntity(Map.of("nested", nestedText), BinaryTarget.class).getNested().getText()),
                () -> assertThrows(NumberFormatException.class,
                        () -> DynamoDBExecutor.toEntity(Map.of("nestedList", new AttributeValue().withL(nested)), BinaryTarget.class)),
                () -> assertEquals("[1, 2, 3]",
                        DynamoDBExecutor.toEntity(Map.of("nestedList", new AttributeValue().withL(nestedText)), BinaryTarget.class)
                                .getNestedList()
                                .get(0)
                                .getText()));

        final List<Class<?>> targets = List.of(String.class, Integer.class, int.class, Long.class, long.class, double.class, BigDecimal.class, Character.class,
                Date.class, java.time.Instant.class, UUID.class, java.util.OptionalLong.class, java.util.concurrent.atomic.AtomicLong.class, Color.class,
                String[].class, long[].class, byte[].class);
        final List<Executable> checks = new ArrayList<>();
        for (final Class<?> target : targets) {
            checks.add(() -> assertEquals(outcome(() -> v2Single(target)), outcome(() -> v1Single(target)), target.getName()));
        }
        checks.add(() -> assertThrows(NumberFormatException.class, () -> v1Single(Long.class)));
        checks.add(() -> assertThrows(NumberFormatException.class, () -> v1Single(int.class)));
        checks.add(() -> assertEquals("[1, 2, 3]", v1Single(String.class)));
        assertAll(checks);

        final AttributeValue binary = v1Binary();
        final ByteBuffer source = binary.getB();
        final Object object = DynamoDBExecutor.toList(new QueryResult().withItems(List.of(Map.of("v", binary))), Object.class).get(0);
        final Comparable<?> comparable = DynamoDBExecutor.toList(new QueryResult().withItems(List.of(Map.of("v", binary))), Comparable.class).get(0);
        final List<?> list = DynamoDBExecutor.toList(new QueryResult().withItems(List.of(Map.of("v", binary))), List.class).get(0);
        final Object[] array = DynamoDBExecutor.toList(new QueryResult().withItems(List.of(Map.of("v", binary))), Object[].class).get(0);
        final byte[] rawBytes = DynamoDBExecutor.toList(new QueryResult().withItems(List.of(Map.of("v", binary))), byte[].class).get(0);
        assertThrows(NumberFormatException.class, () -> DynamoDBExecutor.toList(new QueryResult().withItems(List.of(Map.of("v", binary))), Long.class));

        assertAll(() -> assertSame(source, object), () -> assertSame(source, comparable), () -> assertEquals(List.of(source), list),
                () -> assertSame(source, array[0]), () -> assertArrayEquals(BINARY_BYTES, rawBytes), () -> assertEquals(0, source.position()),
                () -> assertEquals(3, source.remaining()), () -> assertTrue(v1BinaryTarget("buffer").getBuffer().equals(ByteBuffer.wrap(BINARY_BYTES))),
                () -> assertArrayEquals(BINARY_BYTES, v1BinaryTarget("bytes").getBytes()));
    }

    @Test
    void binaryElementsOfSetsListsMapsAndDottedPathsMatchSdkV2() {
        final String numberFormat = NumberFormatException.class.getName();
        final AttributeValue v1Numbers = new AttributeValue().withL(new AttributeValue().withN("1"), new AttributeValue().withN("2"));
        final var v2Numbers = software.amazon.awssdk.services.dynamodb.model.AttributeValue
                .fromL(List.of(software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromN("1"),
                        software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromN("2")));
        final AttributeValue text = new AttributeValue().withS("v");

        assertAll(sameAsV2("[[1], [2, 3]]", () -> v1Elements("strings", v1BinarySet()).getStrings(), () -> v2Elements("strings", v2BinarySet()).getStrings()),
                sameAsV2("[[1], [2, 3]]", () -> v1Elements("stringArray", v1BinarySet()).getStringArray(),
                        () -> v2Elements("stringArray", v2BinarySet()).getStringArray()),
                sameAsV2(numberFormat, () -> v1Elements("longs", v1BinarySet()), () -> v2Elements("longs", v2BinarySet())),
                sameAsV2("[[1, 2, 3]]", () -> v1Elements("strings", new AttributeValue().withL(v1Binary())).getStrings(),
                        () -> v2Elements("strings", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromL(List.of(v2Binary()))).getStrings()),
                sameAsV2(numberFormat, () -> v1Elements("longs", new AttributeValue().withL(v1Binary())),
                        () -> v2Elements("longs", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromL(List.of(v2Binary())))),
                sameAsV2("{k=[1, 2, 3]}", () -> v1Elements("textMap", new AttributeValue().withM(Map.of("k", v1Binary()))).getTextMap(),
                        () -> v2Elements("textMap", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromM(Map.of("k", v2Binary()))).getTextMap()),
                sameAsV2(numberFormat, () -> v1Elements("longMap", new AttributeValue().withM(Map.of("k", v1Binary()))),
                        () -> v2Elements("longMap", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromM(Map.of("k", v2Binary())))),
                sameAsV2("[[1], [2, 3]]", () -> v1Parent("direct", new AttributeValue().withM(Map.of("strings", v1BinarySet()))).getDirect().getStrings(),
                        () -> v2Parent("direct", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromM(Map.of("strings", v2BinarySet())))
                                .getDirect()
                                .getStrings()),
                sameAsV2("[[1, 2, 3]]",
                        () -> v1Parent("children",
                                new AttributeValue().withL(new AttributeValue().withM(Map.of("strings", new AttributeValue().withL(v1Binary()))))).getChildren()
                                        .get(0)
                                        .getStrings(),
                        () -> v2Parent("children", software.amazon.awssdk.services.dynamodb.model.AttributeValue
                                .fromL(List.of(software.amazon.awssdk.services.dynamodb.model.AttributeValue
                                        .fromM(Map.of("strings", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromL(List.of(v2Binary())))))))
                                                .getChildren()
                                                .get(0)
                                                .getStrings()),
                sameAsV2(numberFormat,
                        () -> v1Parent("children",
                                new AttributeValue().withL(new AttributeValue().withM(Map.of("longMap", new AttributeValue().withM(Map.of("k", v1Binary())))))),
                        () -> v2Parent("children", software.amazon.awssdk.services.dynamodb.model.AttributeValue
                                .fromL(List.of(software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromM(
                                        Map.of("longMap", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromM(Map.of("k", v2Binary())))))))),
                sameAsV2("Optional[byte[1, 2, 3]]", () -> v1Single(Optional.class), () -> v2Single(Optional.class)),
                () -> assertEquals("[1, 2, 3]", v1Parent("direct.text", v1Binary()).getDirect().getText()),
                () -> assertEquals(v1Elements("text", v1Binary()).getText(), v1Parent("direct.text", v1Binary()).getDirect().getText()),
                () -> assertArrayEquals(BINARY_BYTES, v1Parent("direct.bytes", v1Binary()).getDirect().getBytes()),
                () -> assertThrows(NumberFormatException.class, () -> v1Parent("direct.number", v1Binary())),
                () -> assertEquals("[1, 2, 3]", v1Parent("children.text", v1Binary()).getChildren().get(0).getText()),
                () -> assertEquals(ByteBuffer.wrap(BINARY_BYTES), v2Parent("direct.buffer", v2Binary()).getDirect().getBuffer()),
                () -> assertEquals(0, v2Parent("direct.buffer", v2Binary()).getDirect().getBuffer().position()),
                () -> assertEquals(List.of(1L, 2L), v1Parent("direct.longs", v1Numbers).getDirect().getLongs()),
                () -> assertEquals(List.of(1L, 2L), v2Parent("direct.longs", v2Numbers).getDirect().getLongs()),
                () -> assertNull(v1Parent("direct.fixed", text).getDirect()), () -> assertNull(v1Parent("direct.unknown", text).getDirect()),
                () -> assertNull(v1Parent("unknown.text", text).getDirect()), () -> assertEquals("v", v1Parent("direct.text", text).getDirect().getText()));
    }

    @Test
    void binaryElementsReadAsTextOrPrimitivesKeepTheirBytes() {
        final BinarySet set = new BinarySet(List.of(buffer(1), buffer(2, 3)));

        forEachSdk(sdk -> {
            for (final String context : List.of("top", "direct", "children")) {
                assertAll(context, () -> assertEquals("[[1], [2, 3]]", readElements(sdk, context, Map.of("text", set)).getText()),
                        () -> assertEquals("[\"1\", [1, 2, 3]]", readElements(sdk, context, Map.of("text", List.of(1, buffer(1, 2, 3)))).getText()),
                        () -> assertEquals("{\"k\": [1, 2, 3]}", readElements(sdk, context, Map.of("text", Map.of("k", buffer(1, 2, 3)))).getText()),
                        () -> assertEquals("{\"k\": [[1], [2, 3]]}", readElements(sdk, context, Map.of("text", Map.of("k", set))).getText()),
                        () -> assertEquals(List.of("{\"k\": [1, 2, 3]}"),
                                readElements(sdk, context, Map.of("strings", Map.of("k", buffer(1, 2, 3)))).getStrings()),
                        () -> assertEquals(Map.of("k", "[[1], [2, 3]]"), readElements(sdk, context, Map.of("textMap", Map.of("k", set))).getTextMap()),
                        () -> assertThrows(NumberFormatException.class, () -> readElements(sdk, context, Map.of("bytes", set))),
                        () -> assertArrayEquals(new byte[] { 4, 5 }, readElements(sdk, context, Map.of("bytes", List.of(4, 5))).getBytes()));
            }

            assertThrows(NumberFormatException.class, () -> sdk.read(Map.of("pair", set), TypedRoot.class));
        });
    }

    @Test
    void readingBinaryElementsAsTextLeavesTheSourceBuffersUntouched() {
        final ByteBuffer source = sourceBuffer(false);
        final AttributeValue set = new AttributeValue().withBS(source);
        final AttributeValue map = new AttributeValue().withM(Map.of("k", new AttributeValue().withL(new AttributeValue().withB(source))));

        assertEquals("[[1, 2, -3]]", v1Elements("text", set).getText());
        assertEquals("{\"k\": [[1, 2, -3]]}", v1Elements("text", map).getText());
        assertEquals("[[1, 2, -3]]", DynamoDBExecutor.toList(new QueryResult().withItems(List.of(Map.of("v", set))), String.class).get(0));
        assertEquals(1, source.position());
        assertEquals(4, source.limit());

        // A target that can hold the list receives the SDK's own buffers, not copies.
        final Object raw = DynamoDBExecutor.toList(new QueryResult().withItems(List.of(Map.of("v", set))), Optional.class).get(0).orElseThrow();
        assertSame(source, assertInstanceOf(List.class, raw).get(0));
    }

    @Test
    void binaryValueIsTheSingleElementOfAnUntypedCollectionOrArray() {
        forEachSdk(sdk -> {
            for (final String context : List.of("top", "direct", "leaves")) {
                for (final int[] content : new int[][] { { 1, 2, 3 }, {} }) {
                    final byte[] expected = bytes(buffer(content));
                    final CollectionLeaf leaf = readCollections(sdk, context,
                            Map.of("objects", buffer(content), "raw", buffer(content), "objectSet", buffer(content), "longs", buffer(content)));
                    assertAll(context, () -> assertEquals(1, leaf.getObjects().size()), () -> assertArrayEquals(expected, bytes(leaf.getObjects().get(0))),
                            () -> assertEquals(1, leaf.getRaw().size()), () -> assertArrayEquals(expected, bytes(leaf.getRaw().get(0))),
                            () -> assertEquals(1, leaf.getObjectSet().size()), () -> assertArrayEquals(expected, bytes(leaf.getObjectSet().iterator().next())),
                            () -> assertEquals(content.length, leaf.getLongs().size()));
                }
            }
        });

        forEachSdk(sdk -> {
            final Object member = readCollections(sdk, "top", Map.of("iterable", buffer(1, 2))).iterable.iterator().next();
            assertArrayEquals(new byte[] { 1, 2 }, bytes(member));
        });
        // The byte[] of SDK v2 is not Comparable, unlike the ByteBuffer of SDK v1.
        assertEquals(1, readCollections(Sdk.V1, "top", Map.of("sortedObjects", buffer(1, 2))).sortedObjects.size());
        assertThrows(IllegalArgumentException.class, () -> readCollections(Sdk.V2, "top", Map.of("sortedObjects", buffer(1, 2))));

        // The untyped or binary component of an array row follows the same rule.
        for (final Object[][] row : List.of(v1Single(Object[][].class), v2Single(Object[][].class), v1Single(ByteBuffer[][].class),
                v2Single(ByteBuffer[][].class))) {
            assertEquals(1, row[0].length);
            assertArrayEquals(BINARY_BYTES, bytes(row[0][0]));
        }
        for (final List<?>[] row : List.of(v1Single(List[].class), v2Single(List[].class))) {
            assertEquals(1, row[0].size());
            assertArrayEquals(BINARY_BYTES, bytes(row[0].get(0)));
        }
        assertArrayEquals(new Long[][] { { 1L, 2L, 3L } }, v2Single(Long[][].class));
    }

    @Test
    void elementsOfAnArrayOfTypedCollectionsConvertToTheDeclaredElementType() {
        forEachSdk(sdk -> {
            for (final String context : List.of("top", "direct", "leaves")) {
                assertAll(context, () -> assertThrows(NumberFormatException.class, () -> readCollections(sdk, context, Map.of("longLists", List.of(true)))),
                        () -> assertThrows(NumberFormatException.class, () -> readCollections(sdk, context, Map.of("longLists", List.of(Map.of("k", 1))))),
                        () -> assertArrayEquals(new List<?>[] { List.of(1L), List.of(2L, 3L) },
                                readCollections(sdk, context, Map.of("longLists", new BinarySet(List.of(buffer(1), buffer(2, 3))))).getLongLists()),
                        () -> assertArrayEquals(new List<?>[] { List.of(1L, 2L), List.of() },
                                readCollections(sdk, context, Map.of("longLists", List.of(List.of(1, 2), List.of()))).getLongLists()),
                        () -> assertThrows(NumberFormatException.class,
                                () -> readCollections(sdk, context, Map.of("longPairs", List.of(List.of(buffer(1), buffer(2)))))),
                        () -> assertArrayEquals(new Pair<?, ?>[] { Pair.of(1L, 2L) },
                                readCollections(sdk, context, Map.of("longPairs", List.of(List.of(1, 2)))).longPairs),
                        () -> assertThrows(IllegalArgumentException.class,
                                () -> readCollections(sdk, context, Map.of("longMaps", new BinarySet(List.of(buffer(1)))))),
                        () -> assertArrayEquals(new Map<?, ?>[] { Map.of("a", 1L) },
                                readCollections(sdk, context, Map.of("longMaps", List.of(Map.of("a", 1)))).longMaps));
            }
        });
    }

    @Test
    void collectionClassWithFixedElementTypeRejectsValuesOfAnotherShape() {
        forEachSdk(sdk -> {
            for (final String context : List.of("top", "direct", "leaves")) {
                assertAll(context, () -> assertThrows(NumberFormatException.class, () -> readCollections(sdk, context, Map.of("fixedLongs", true))),
                        () -> assertThrows(NumberFormatException.class, () -> readCollections(sdk, context, Map.of("fixedLongs", Map.of("k", 1)))),
                        () -> assertThrows(NumberFormatException.class, () -> readCollections(sdk, context, Map.of("fixedLongLists", List.of(true)))),
                        () -> assertEquals(List.of(1L, 2L), readCollections(sdk, context, Map.of("fixedLongs", List.of(1, 2))).getFixedLongs()),
                        () -> assertEquals(List.of(List.of(1L), List.of(2L)),
                                readCollections(sdk, context, Map.of("fixedLongLists", List.of(List.of(1), List.of(2)))).getFixedLongLists()),
                        () -> assertEquals(List.of(1L, 2L), readCollections(sdk, context, Map.of("fixedLongs", buffer(1, 2))).getFixedLongs()));
            }
        });
    }

    @Test
    void numberTargetRejectsValuesOfAnotherShapeAsNotANumber() {
        forEachSdk(sdk -> {
            for (final String context : List.of("top", "direct", "leaves")) {
                assertAll(context, () -> assertThrows(NumberFormatException.class, () -> readCollections(sdk, context, Map.of("number", true))),
                        () -> assertThrows(NumberFormatException.class, () -> readCollections(sdk, context, Map.of("number", Map.of("k", 1)))),
                        () -> assertThrows(NumberFormatException.class, () -> readCollections(sdk, context, Map.of("numbers", Map.of("k", 1)))),
                        () -> assertThrows(NumberFormatException.class, () -> readCollections(sdk, context, Map.of("numbers", List.of(true)))),
                        () -> assertThrows(IllegalArgumentException.class, () -> readCollections(sdk, context, Map.of("number", buffer(1)))),
                        () -> assertThrows(IllegalArgumentException.class,
                                () -> readCollections(sdk, context, Map.of("numbers", new BinarySet(List.of(buffer(1)))))),
                        () -> assertEquals(1.5, readCollections(sdk, context, Map.of("number", 1.5)).getNumber()),
                        () -> assertEquals(List.of(1, 1.5), readCollections(sdk, context, Map.of("numbers", List.of(1, 1.5))).getNumbers()));
            }
        });
    }

    @Test
    void emptyTextInACollectionOfBooleansDependsOnTheMappingContext() {
        forEachSdk(sdk -> {
            final CollectionLeaf item = readCollections(sdk, "top", Map.of("flags", List.of(""), "flagArray", List.of("")));
            assertEquals(Arrays.asList((Boolean) null), item.flags);
            assertArrayEquals(new Boolean[] { false }, item.flagArray);

            final CollectionLeaf direct = readCollections(sdk, "direct", Map.of("flags", List.of(""), "flagArray", List.of("")));
            assertEquals(List.of(false), direct.flags);
            assertArrayEquals(new Boolean[] { false }, direct.flagArray);
        });
    }

    @Test
    void emptyMapIsTheSingleElementOfAnArrayOrCollectionOfContainers() {
        final Map<String, Object> empty = Map.of();

        forEachSdk(sdk -> {
            for (final String context : List.of("top", "direct", "leaves")) {
                final CollectionLeaf leaf = readCollections(sdk, context,
                        Map.of("objectRows", empty, "textRows", empty, "listArray", empty, "mapLists", empty, "objects", empty, "object", empty, "map", empty));
                assertAll(context, () -> assertArrayEquals(new Object[][] { { empty } }, leaf.getObjectRows()),
                        () -> assertArrayEquals(new String[][] { { "{}" } }, leaf.getTextRows()),
                        () -> assertArrayEquals(new List<?>[] { List.of(empty) }, leaf.getListArray()),
                        () -> assertEquals(List.of(List.of(empty)), leaf.getMapLists()),
                        // An element at any depth follows the same rule.
                        () -> assertArrayEquals(new Object[][] { { empty }, {} },
                                readCollections(sdk, context, Map.of("objectRows", List.of(empty, List.of()))).getObjectRows()),
                        // Where a map fits, or the elements are untyped, the empty map is read as before.
                        () -> assertEquals(List.of(empty), leaf.getObjects()), () -> assertEquals(empty, leaf.getObject()),
                        () -> assertEquals(empty, leaf.getMap()));
            }
        });

        // The component of an array row is converted without a declared generic type.
        for (final Object component : List.of(emptyMapRow(Object[][][].class)[0][0], emptyMapRow(List[][].class)[0][0],
                emptyMapRow(Collection[][].class)[0][0])) {
            assertEquals(List.of(empty), component instanceof final Object[] array ? Arrays.asList(array) : component);
        }
        assertArrayEquals(new String[][] { { "{}" } }, emptyMapRow(String[][][].class)[0]);
        assertEquals(empty, emptyMapRow(Map[].class)[0]);
    }

    @Test
    void emptyMapKeepsItsKindInNestedSdkV1Attributes() {
        for (final AttributeValue map : List.of(new AttributeValue().withM(Map.of()), new AttributeValue().withM(Map.of("k", new AttributeValue("x"))))) {
            final AttributeRows rows = DynamoDBExecutor.toEntity(Map.of("rows", map, "lists", map), AttributeRows.class);
            assertArrayEquals(new AttributeValue[][] { { map } }, rows.getRows());
            assertEquals(List.of(List.of(map)), rows.getLists());
        }
    }

    // ---- Helpers & fixtures ----

    /** Reads a row whose only attribute is an empty map with SDK v1, after checking that SDK v2 reads the same row. */
    private static <T> T[] emptyMapRow(final Class<T[]> targetClass) {
        final T[] result = DynamoDBExecutor.toList(new QueryResult().withItems(List.of(Sdk.legacyItem(Map.of("v", Map.of())))), targetClass).get(0);
        assertArrayEquals(com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor
                .toList(QueryResponse.builder().items(List.of(Sdk.v2Item(Map.of("v", Map.of())))).build(), targetClass)
                .get(0), result);
        return result;
    }

    private static Elements readElements(final Sdk sdk, final String context, final Map<String, Object> item) {
        return switch (context) {
            case "top" -> sdk.read(item, Elements.class);
            case "direct" -> sdk.read(Map.of("direct", item), Parent.class).getDirect();
            default -> sdk.read(Map.of("children", List.of(item)), Parent.class).getChildren().get(0);
        };
    }

    private static CollectionLeaf readCollections(final Sdk sdk, final String context, final Map<String, Object> item) {
        return switch (context) {
            case "top" -> sdk.read(item, CollectionLeaf.class);
            case "direct" -> sdk.read(Map.of("direct", item), CollectionRoot.class).getDirect();
            default -> sdk.read(Map.of("leaves", List.of(item)), CollectionRoot.class).getLeaves().get(0);
        };
    }

    private static ShapeLeaf readLeaf(final Sdk sdk, final String context, final Map<String, Object> leaf) {
        final ShapeRoot root = sdk.read(Map.of("list".equals(context) ? "leaves" : context, "direct".equals(context) ? leaf : List.of(leaf)), ShapeRoot.class);
        return switch (context) {
            case "direct" -> root.getDirect();
            case "array" -> root.getArray()[0];
            default -> root.getLeaves().get(0);
        };
    }

    private static TypedLeaf readTyped(final Sdk sdk, final String context, final Map<String, Object> leaf) {
        return switch (context) {
            case "top" -> sdk.read(leaf, TypedRoot.class);
            case "direct" -> sdk.read(Map.of("direct", leaf), TypedRoot.class).getDirect();
            default -> sdk.read(Map.of("leaves", List.of(leaf)), TypedRoot.class).getLeaves().get(0);
        };
    }

    private static FlagLeaf readFlags(final Sdk sdk, final Map<String, Object> leaf) {
        return sdk.read(Map.of("flags", List.of(leaf)), FlagRoot.class).getFlags().get(0);
    }

    private static void assertRejectedNull(final Executable action) {
        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, action);
        assertEquals(IllegalArgumentException.class, failure.getClass(), failure.getMessage());
        assertInstanceOf(NullPointerException.class, failure.getCause());
    }

    private static ByteBuffer sourceBuffer(final boolean empty) {
        final ByteBuffer result = ByteBuffer.wrap(empty ? new byte[0] : new byte[] { 9, 1, 2, -3, 8 }).asReadOnlyBuffer();
        if (!empty) {
            result.position(1);
            result.limit(4);
        }
        return result;
    }

    private static void assertNativeWrapperHolder(final NativeWrapperHolder holder, final byte[] expected) {
        assertNativeWrapperLeaf(holder.getLeaf(), expected);
        assertNativeWrapperLeaf(holder.getLeaves().get(0), expected);
        assertEquals(Optional.of(ByteBuffer.wrap(expected)), holder.getBufferElements().get(0));
        assertBinaryBean(holder.getBeanValues().get("key").orElseThrow(), expected);
        assertArrayEquals(expected, holder.getNestedBytes().get(0).orElseThrow().orElseThrow());
    }

    private static void assertNativeWrapperLeaf(final NativeWrapperLeaf leaf, final byte[] expected) {
        assertArrayEquals(expected, leaf.getBytes().orElseThrow());
        assertEquals(Optional.of(ByteBuffer.wrap(expected)), leaf.getBuffer());
        assertBinaryBean(leaf.getBean().orElseThrow(), expected);
        assertArrayEquals(expected, leaf.getAbacus().get());
        assertEquals(ByteBuffer.wrap(expected), leaf.getNullable().get());
        assertBinaryBean(leaf.getHeld().value(), expected);
        assertEquals(Optional.of(Optional.of(ByteBuffer.wrap(expected))), leaf.getNested());
        assertEquals(Optional.of(List.of(ByteBuffer.wrap(expected))), leaf.getBufferList());
        assertArrayEquals(expected, leaf.getBytesMap().orElseThrow().get("key"));
    }

    private static void assertBinaryBean(final BinaryBean bean, final byte[] expected) {
        assertEquals(ByteBuffer.wrap(expected), bean.getBuffer());
        assertArrayEquals(expected, bean.getBytes());
    }

    private static void assertNullNativeWrapperHolder(final NativeWrapperHolder holder) {
        assertNullNativeWrapperLeaf(holder.getLeaf());
        assertNullNativeWrapperLeaf(holder.getLeaves().get(0));
        assertEquals(Optional.empty(), holder.getBufferElements().get(0));
        assertEquals(com.landawn.abacus.util.u.Optional.empty(), holder.getAbacusElements().get(0));
        assertEquals(Nullable.empty(), holder.getNullableElements().get(0));
        assertNull(holder.getHeldElements().get(0));
        assertEquals(1, holder.getHeldValues().size());
        assertNull(holder.getHeldValues().get("key"));
        assertEquals(Optional.empty(), holder.getBeanValues().get("key"));
        assertEquals(Optional.empty(), holder.getNestedBytes().get(0));
    }

    private static void assertNullNativeWrapperLeaf(final NativeWrapperLeaf leaf) {
        assertEquals(Optional.empty(), leaf.getBytes());
        assertEquals(Optional.empty(), leaf.getBuffer());
        assertEquals(Optional.empty(), leaf.getBean());
        assertEquals(com.landawn.abacus.util.u.Optional.empty(), leaf.getAbacus());
        assertEquals(Nullable.empty(), leaf.getNullable());
        assertNull(leaf.getHeld().value());
        assertEquals(Optional.empty(), leaf.getNested());
        assertEquals(Optional.empty(), leaf.getBufferList());
        assertEquals(Optional.empty(), leaf.getBytesMap());
    }

    private static AttributeValue v1Binary() {
        return new AttributeValue().withB(ByteBuffer.wrap(BINARY_BYTES.clone()));
    }

    private static software.amazon.awssdk.services.dynamodb.model.AttributeValue v2Binary() {
        return software.amazon.awssdk.services.dynamodb.model.AttributeValue.builder().b(SdkBytes.fromByteArray(BINARY_BYTES.clone())).build();
    }

    private static AttributeValue v1BinarySet() {
        return new AttributeValue().withBS(ByteBuffer.wrap(new byte[] { 1 }), ByteBuffer.wrap(new byte[] { 2, 3 }));
    }

    private static software.amazon.awssdk.services.dynamodb.model.AttributeValue v2BinarySet() {
        return software.amazon.awssdk.services.dynamodb.model.AttributeValue.builder()
                .bs(SdkBytes.fromByteArray(new byte[] { 1 }), SdkBytes.fromByteArray(new byte[] { 2, 3 }))
                .build();
    }

    private static BinaryTarget v1BinaryTarget(final String property) {
        return DynamoDBExecutor.toEntity(Map.of(property, v1Binary()), BinaryTarget.class);
    }

    private static BinaryTarget v2BinaryTarget(final String property) {
        return com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(Map.of(property, v2Binary()), BinaryTarget.class);
    }

    private static <T> T v1Single(final Class<T> targetClass) {
        return DynamoDBExecutor.toList(new QueryResult().withItems(List.of(Map.of("v", v1Binary()))), targetClass).get(0);
    }

    private static <T> T v2Single(final Class<T> targetClass) {
        return com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor
                .toList(QueryResponse.builder().items(List.of(Map.of("v", v2Binary()))).build(), targetClass)
                .get(0);
    }

    private static Elements v1Elements(final String name, final AttributeValue value) {
        return DynamoDBExecutor.toEntity(Map.of(name, value), Elements.class);
    }

    private static Elements v2Elements(final String name, final software.amazon.awssdk.services.dynamodb.model.AttributeValue value) {
        return com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(Map.of(name, value), Elements.class);
    }

    private static Parent v1Parent(final String name, final AttributeValue value) {
        return DynamoDBExecutor.toEntity(Map.of(name, value), Parent.class);
    }

    private static Parent v2Parent(final String name, final software.amazon.awssdk.services.dynamodb.model.AttributeValue value) {
        return com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(Map.of(name, value), Parent.class);
    }

    private static String outcome(final Supplier<?> read) {
        try {
            return render(read.get());
        } catch (final RuntimeException e) {
            return e.getClass().getName();
        }
    }

    private static String render(final Object value) {
        return value instanceof final Optional<?> optional ? "Optional[" + render(optional.orElse(null)) + "]"
                : value instanceof final long[] array ? "long" + Arrays.toString(array)
                        : value instanceof final byte[] array ? "byte" + Arrays.toString(array)
                                : value instanceof final Object[] array ? Arrays.toString(array) : String.valueOf(value);
    }

    private static Executable sameAsV2(final String expected, final Supplier<?> v1, final Supplier<?> v2) {
        return () -> {
            final String v1Outcome = outcome(v1);
            assertEquals(outcome(v2), v1Outcome, "SDK v1 vs SDK v2");
            assertEquals(expected, v1Outcome);
        };
    }

    public enum Status {
        FIRST(10), SECOND(20);

        private final int code;

        Status(final int code) {
            this.code = code;
        }

        public int code() {
            return code;
        }
    }

    public enum Color {
        RED
    }

    public static class ShapeRoot {
        private List<Long> longs;
        private List<String> strings;
        private Set<Long> longSet;
        private Optional<List<String>> optionalStrings;
        private Optional<List<ByteBuffer>> optionalBuffers;
        private Map<String, List<byte[]>> byteArrayLists;
        private Map<String, Long> longMap;
        @JsonXmlField(enumerated = EnumType.CODE)
        private Status coded;
        private ConcurrentHashMap<String, Long> concurrent;
        private ByteBuffer buffer;
        private ShapeLeaf direct;
        private ShapeLeaf[] array;
        private List<ShapeLeaf> leaves;

        public List<Long> getLongs() {
            return longs;
        }

        public void setLongs(final List<Long> value) {
            longs = value;
        }

        public List<String> getStrings() {
            return strings;
        }

        public void setStrings(final List<String> value) {
            strings = value;
        }

        public Set<Long> getLongSet() {
            return longSet;
        }

        public void setLongSet(final Set<Long> value) {
            longSet = value;
        }

        public Optional<List<String>> getOptionalStrings() {
            return optionalStrings;
        }

        public void setOptionalStrings(final Optional<List<String>> value) {
            optionalStrings = value;
        }

        public Optional<List<ByteBuffer>> getOptionalBuffers() {
            return optionalBuffers;
        }

        public void setOptionalBuffers(final Optional<List<ByteBuffer>> value) {
            optionalBuffers = value;
        }

        public Map<String, List<byte[]>> getByteArrayLists() {
            return byteArrayLists;
        }

        public void setByteArrayLists(final Map<String, List<byte[]>> value) {
            byteArrayLists = value;
        }

        public Map<String, Long> getLongMap() {
            return longMap;
        }

        public void setLongMap(final Map<String, Long> value) {
            longMap = value;
        }

        public Status getCoded() {
            return coded;
        }

        public void setCoded(final Status value) {
            coded = value;
        }

        public ConcurrentHashMap<String, Long> getConcurrent() {
            return concurrent;
        }

        public void setConcurrent(final ConcurrentHashMap<String, Long> value) {
            concurrent = value;
        }

        public ByteBuffer getBuffer() {
            return buffer;
        }

        public void setBuffer(final ByteBuffer value) {
            buffer = value;
        }

        public ShapeLeaf getDirect() {
            return direct;
        }

        public void setDirect(final ShapeLeaf value) {
            direct = value;
        }

        public ShapeLeaf[] getArray() {
            return array;
        }

        public void setArray(final ShapeLeaf[] value) {
            array = value;
        }

        public List<ShapeLeaf> getLeaves() {
            return leaves;
        }

        public void setLeaves(final List<ShapeLeaf> value) {
            leaves = value;
        }
    }

    public static class ShapeLeaf {
        private List<Long> longValues;
        private List<List<Long>> nestedLongs;
        private List<List<ByteBuffer>> bufferLists;
        private List<List<Object>> nestedObjects;
        private Map<String, List<Long>> longLists;
        private Map<Number, String> numberKeys;
        private ConcurrentHashMap<String, String> concurrent;
        private ByteBuffer buffer;
        private ImmutableCollection<Named> namedValues;
        private ImmutableBiMap<String, Named> namedIndex;

        public List<Long> getLongValues() {
            return longValues;
        }

        public void setLongValues(final List<Long> value) {
            longValues = value;
        }

        public List<List<Long>> getNestedLongs() {
            return nestedLongs;
        }

        public void setNestedLongs(final List<List<Long>> value) {
            nestedLongs = value;
        }

        public List<List<ByteBuffer>> getBufferLists() {
            return bufferLists;
        }

        public void setBufferLists(final List<List<ByteBuffer>> value) {
            bufferLists = value;
        }

        public List<List<Object>> getNestedObjects() {
            return nestedObjects;
        }

        public void setNestedObjects(final List<List<Object>> value) {
            nestedObjects = value;
        }

        public Map<String, List<Long>> getLongLists() {
            return longLists;
        }

        public void setLongLists(final Map<String, List<Long>> value) {
            longLists = value;
        }

        public Map<Number, String> getNumberKeys() {
            return numberKeys;
        }

        public void setNumberKeys(final Map<Number, String> value) {
            numberKeys = value;
        }

        public ConcurrentHashMap<String, String> getConcurrent() {
            return concurrent;
        }

        public void setConcurrent(final ConcurrentHashMap<String, String> value) {
            concurrent = value;
        }

        public ByteBuffer getBuffer() {
            return buffer;
        }

        public void setBuffer(final ByteBuffer value) {
            buffer = value;
        }

        public ImmutableCollection<Named> getNamedValues() {
            return namedValues;
        }

        public void setNamedValues(final ImmutableCollection<Named> value) {
            namedValues = value;
        }

        public ImmutableBiMap<String, Named> getNamedIndex() {
            return namedIndex;
        }

        public void setNamedIndex(final ImmutableBiMap<String, Named> value) {
            namedIndex = value;
        }
    }

    public static class Named {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String value) {
            name = value;
        }
    }

    public static class FlagRoot {
        private List<FlagLeaf> flags;
        private FlagLeaf direct;

        public List<FlagLeaf> getFlags() {
            return flags;
        }

        public void setFlags(final List<FlagLeaf> value) {
            flags = value;
        }

        public FlagLeaf getDirect() {
            return direct;
        }

        public void setDirect(final FlagLeaf value) {
            direct = value;
        }
    }

    public static class FlagLeaf {
        @JsonXmlField(numberFormat = "0")
        private Boolean formattedFlag;
        @JsonXmlField(dateFormat = "yyyy")
        private Boolean datedFlag;
        @JsonXmlField(numberFormat = "0")
        private Long formattedLong;
        @JsonXmlField(numberFormat = "0")
        private Object formattedObject;
        private Boolean flag;
        private boolean primitiveFlag;
        private String text;
        private Object untyped;
        private Comparable<?> comparable;
        private Integer count;

        public Boolean getFormattedFlag() {
            return formattedFlag;
        }

        public void setFormattedFlag(final Boolean value) {
            formattedFlag = value;
        }

        public Boolean getDatedFlag() {
            return datedFlag;
        }

        public void setDatedFlag(final Boolean value) {
            datedFlag = value;
        }

        public Long getFormattedLong() {
            return formattedLong;
        }

        public void setFormattedLong(final Long value) {
            formattedLong = value;
        }

        public Object getFormattedObject() {
            return formattedObject;
        }

        public void setFormattedObject(final Object value) {
            formattedObject = value;
        }

        public Boolean getFlag() {
            return flag;
        }

        public void setFlag(final Boolean value) {
            flag = value;
        }

        public boolean isPrimitiveFlag() {
            return primitiveFlag;
        }

        public void setPrimitiveFlag(final boolean value) {
            primitiveFlag = value;
        }

        public String getText() {
            return text;
        }

        public void setText(final String value) {
            text = value;
        }

        public Object getUntyped() {
            return untyped;
        }

        public void setUntyped(final Object value) {
            untyped = value;
        }

        public Comparable<?> getComparable() {
            return comparable;
        }

        public void setComparable(final Comparable<?> value) {
            comparable = value;
        }

        public Integer getCount() {
            return count;
        }

        public void setCount(final Integer value) {
            count = value;
        }
    }

    public static class TypedRoot extends TypedLeaf {
        private Pair<Long, Long> pair;
        private ByteBuffer[] bufferArray;
        private ArrayBlockingQueue<ByteBuffer> bufferQueue;
        private TypedLeaf direct;
        private List<TypedLeaf> leaves;

        public Pair<Long, Long> getPair() {
            return pair;
        }

        public void setPair(final Pair<Long, Long> value) {
            pair = value;
        }

        public ByteBuffer[] getBufferArray() {
            return bufferArray;
        }

        public void setBufferArray(final ByteBuffer[] value) {
            bufferArray = value;
        }

        public ArrayBlockingQueue<ByteBuffer> getBufferQueue() {
            return bufferQueue;
        }

        public void setBufferQueue(final ArrayBlockingQueue<ByteBuffer> value) {
            bufferQueue = value;
        }

        public TypedLeaf getDirect() {
            return direct;
        }

        public void setDirect(final TypedLeaf value) {
            direct = value;
        }

        public List<TypedLeaf> getLeaves() {
            return leaves;
        }

        public void setLeaves(final List<TypedLeaf> value) {
            leaves = value;
        }
    }

    public static class TypedLeaf {
        private Number number;
        private List<Number> numbers;
        private List<List<Object>> nestedObjects;
        private List<Named[]> namedArrays;
        private Optional<Long>[] optionalLongs;
        private Map<String, Long>[] longMaps;
        private List<Long> longValues;
        private Map<String, Long> longMap;
        private List<byte[]> byteArrays;
        private Long[] longArray;
        private ArrayBlockingQueue<Long> longQueue;
        private ArrayBlockingQueue<Object> untypedQueue;
        private PriorityQueue<Long> priorityQueue;
        private Comparable<?> comparable;
        private List<Date> dates;
        private List<Character> chars;

        public ArrayBlockingQueue<Object> getUntypedQueue() {
            return untypedQueue;
        }

        public void setUntypedQueue(final ArrayBlockingQueue<Object> value) {
            untypedQueue = value;
        }

        public PriorityQueue<Long> getPriorityQueue() {
            return priorityQueue;
        }

        public void setPriorityQueue(final PriorityQueue<Long> value) {
            priorityQueue = value;
        }

        public Comparable<?> getComparable() {
            return comparable;
        }

        public void setComparable(final Comparable<?> value) {
            comparable = value;
        }

        public List<Date> getDates() {
            return dates;
        }

        public void setDates(final List<Date> value) {
            dates = value;
        }

        public List<Character> getChars() {
            return chars;
        }

        public void setChars(final List<Character> value) {
            chars = value;
        }

        public Number getNumber() {
            return number;
        }

        public void setNumber(final Number value) {
            number = value;
        }

        public List<Number> getNumbers() {
            return numbers;
        }

        public void setNumbers(final List<Number> value) {
            numbers = value;
        }

        public List<List<Object>> getNestedObjects() {
            return nestedObjects;
        }

        public void setNestedObjects(final List<List<Object>> value) {
            nestedObjects = value;
        }

        public List<Named[]> getNamedArrays() {
            return namedArrays;
        }

        public void setNamedArrays(final List<Named[]> value) {
            namedArrays = value;
        }

        public Optional<Long>[] getOptionalLongs() {
            return optionalLongs;
        }

        public void setOptionalLongs(final Optional<Long>[] value) {
            optionalLongs = value;
        }

        public Map<String, Long>[] getLongMaps() {
            return longMaps;
        }

        public void setLongMaps(final Map<String, Long>[] value) {
            longMaps = value;
        }

        public List<Long> getLongValues() {
            return longValues;
        }

        public void setLongValues(final List<Long> value) {
            longValues = value;
        }

        public Map<String, Long> getLongMap() {
            return longMap;
        }

        public void setLongMap(final Map<String, Long> value) {
            longMap = value;
        }

        public List<byte[]> getByteArrays() {
            return byteArrays;
        }

        public void setByteArrays(final List<byte[]> value) {
            byteArrays = value;
        }

        public Long[] getLongArray() {
            return longArray;
        }

        public void setLongArray(final Long[] value) {
            longArray = value;
        }

        public ArrayBlockingQueue<Long> getLongQueue() {
            return longQueue;
        }

        public void setLongQueue(final ArrayBlockingQueue<Long> value) {
            longQueue = value;
        }
    }

    public static class WrapperRoot {
        private Optional<String> text;
        private Holder<String> held;
        private Nullable<Long> nullable;
        private Optional<ByteBuffer> buffer;
        private com.landawn.abacus.util.u.Optional<ByteBuffer> abacusBuffer;
        private Nullable<ByteBuffer> nullableBuffer;
        private Holder<ByteBuffer> heldBuffer;
        private Optional<Optional<ByteBuffer>> nestedBuffer;
        private Optional<byte[]> bytes;
        private Holder<Optional<String>> heldOptional;

        public Nullable<ByteBuffer> getNullableBuffer() {
            return nullableBuffer;
        }

        public void setNullableBuffer(final Nullable<ByteBuffer> value) {
            nullableBuffer = value;
        }

        public Holder<ByteBuffer> getHeldBuffer() {
            return heldBuffer;
        }

        public void setHeldBuffer(final Holder<ByteBuffer> value) {
            heldBuffer = value;
        }

        public Optional<Optional<ByteBuffer>> getNestedBuffer() {
            return nestedBuffer;
        }

        public void setNestedBuffer(final Optional<Optional<ByteBuffer>> value) {
            nestedBuffer = value;
        }

        public Optional<byte[]> getBytes() {
            return bytes;
        }

        public void setBytes(final Optional<byte[]> value) {
            bytes = value;
        }

        public Holder<Optional<String>> getHeldOptional() {
            return heldOptional;
        }

        public void setHeldOptional(final Holder<Optional<String>> value) {
            heldOptional = value;
        }

        public Optional<String> getText() {
            return text;
        }

        public void setText(final Optional<String> value) {
            text = value;
        }

        public Holder<String> getHeld() {
            return held;
        }

        public void setHeld(final Holder<String> value) {
            held = value;
        }

        public Nullable<Long> getNullable() {
            return nullable;
        }

        public void setNullable(final Nullable<Long> value) {
            nullable = value;
        }

        public Optional<ByteBuffer> getBuffer() {
            return buffer;
        }

        public void setBuffer(final Optional<ByteBuffer> value) {
            buffer = value;
        }

        public com.landawn.abacus.util.u.Optional<ByteBuffer> getAbacusBuffer() {
            return abacusBuffer;
        }

        public void setAbacusBuffer(final com.landawn.abacus.util.u.Optional<ByteBuffer> value) {
            abacusBuffer = value;
        }
    }

    public static class NativeWrapperHolder {
        private NativeWrapperLeaf leaf;
        private List<NativeWrapperLeaf> leaves;
        private List<Optional<ByteBuffer>> bufferElements;
        private Map<String, Optional<BinaryBean>> beanValues;
        private List<Optional<Optional<byte[]>>> nestedBytes;
        private List<com.landawn.abacus.util.u.Optional<byte[]>> abacusElements;
        private List<Nullable<byte[]>> nullableElements;
        private List<Holder<byte[]>> heldElements;
        private Map<String, Holder<byte[]>> heldValues;
        private Holder<byte[]>[] holderArray;
        private List<Holder<byte[]>[]> holderArrays;

        public NativeWrapperLeaf getLeaf() {
            return leaf;
        }

        public void setLeaf(final NativeWrapperLeaf value) {
            leaf = value;
        }

        public List<NativeWrapperLeaf> getLeaves() {
            return leaves;
        }

        public void setLeaves(final List<NativeWrapperLeaf> value) {
            leaves = value;
        }

        public List<Optional<ByteBuffer>> getBufferElements() {
            return bufferElements;
        }

        public void setBufferElements(final List<Optional<ByteBuffer>> value) {
            bufferElements = value;
        }

        public Map<String, Optional<BinaryBean>> getBeanValues() {
            return beanValues;
        }

        public void setBeanValues(final Map<String, Optional<BinaryBean>> value) {
            beanValues = value;
        }

        public List<Optional<Optional<byte[]>>> getNestedBytes() {
            return nestedBytes;
        }

        public void setNestedBytes(final List<Optional<Optional<byte[]>>> value) {
            nestedBytes = value;
        }

        public List<com.landawn.abacus.util.u.Optional<byte[]>> getAbacusElements() {
            return abacusElements;
        }

        public void setAbacusElements(final List<com.landawn.abacus.util.u.Optional<byte[]>> value) {
            abacusElements = value;
        }

        public List<Nullable<byte[]>> getNullableElements() {
            return nullableElements;
        }

        public void setNullableElements(final List<Nullable<byte[]>> value) {
            nullableElements = value;
        }

        public List<Holder<byte[]>> getHeldElements() {
            return heldElements;
        }

        public void setHeldElements(final List<Holder<byte[]>> value) {
            heldElements = value;
        }

        public Map<String, Holder<byte[]>> getHeldValues() {
            return heldValues;
        }

        public void setHeldValues(final Map<String, Holder<byte[]>> value) {
            heldValues = value;
        }

        public Holder<byte[]>[] getHolderArray() {
            return holderArray;
        }

        public void setHolderArray(final Holder<byte[]>[] value) {
            holderArray = value;
        }

        public List<Holder<byte[]>[]> getHolderArrays() {
            return holderArrays;
        }

        public void setHolderArrays(final List<Holder<byte[]>[]> value) {
            holderArrays = value;
        }
    }

    public static class NativeWrapperLeaf {
        private Optional<byte[]> bytes;
        private Optional<ByteBuffer> buffer;
        private Optional<BinaryBean> bean;
        private com.landawn.abacus.util.u.Optional<byte[]> abacus;
        private Nullable<ByteBuffer> nullable;
        private Holder<BinaryBean> held;
        private Optional<Optional<ByteBuffer>> nested;
        private Optional<List<ByteBuffer>> bufferList;
        private Optional<Map<String, byte[]>> bytesMap;

        public Optional<byte[]> getBytes() {
            return bytes;
        }

        public void setBytes(final Optional<byte[]> value) {
            bytes = value;
        }

        public Optional<ByteBuffer> getBuffer() {
            return buffer;
        }

        public void setBuffer(final Optional<ByteBuffer> value) {
            buffer = value;
        }

        public Optional<BinaryBean> getBean() {
            return bean;
        }

        public void setBean(final Optional<BinaryBean> value) {
            bean = value;
        }

        public com.landawn.abacus.util.u.Optional<byte[]> getAbacus() {
            return abacus;
        }

        public void setAbacus(final com.landawn.abacus.util.u.Optional<byte[]> value) {
            abacus = value;
        }

        public Nullable<ByteBuffer> getNullable() {
            return nullable;
        }

        public void setNullable(final Nullable<ByteBuffer> value) {
            nullable = value;
        }

        public Holder<BinaryBean> getHeld() {
            return held;
        }

        public void setHeld(final Holder<BinaryBean> value) {
            held = value;
        }

        public Optional<Optional<ByteBuffer>> getNested() {
            return nested;
        }

        public void setNested(final Optional<Optional<ByteBuffer>> value) {
            nested = value;
        }

        public Optional<List<ByteBuffer>> getBufferList() {
            return bufferList;
        }

        public void setBufferList(final Optional<List<ByteBuffer>> value) {
            bufferList = value;
        }

        public Optional<Map<String, byte[]>> getBytesMap() {
            return bytesMap;
        }

        public void setBytesMap(final Optional<Map<String, byte[]>> value) {
            bytesMap = value;
        }
    }

    public static class BinaryBean {
        private ByteBuffer buffer;
        private byte[] bytes;

        public ByteBuffer getBuffer() {
            return buffer;
        }

        public void setBuffer(final ByteBuffer value) {
            buffer = value;
        }

        public byte[] getBytes() {
            return bytes;
        }

        public void setBytes(final byte[] value) {
            bytes = value;
        }
    }

    public static class Elements {
        private final String fixed = "fixed";
        private List<String> strings;
        private String[] stringArray;
        private List<Long> longs;
        private Map<String, String> textMap;
        private Map<String, Long> longMap;
        private String text;
        private Long number;
        private byte[] bytes;
        private ByteBuffer buffer;

        public String getFixed() {
            return fixed;
        }

        public List<String> getStrings() {
            return strings;
        }

        public void setStrings(final List<String> strings) {
            this.strings = strings;
        }

        public String[] getStringArray() {
            return stringArray;
        }

        public void setStringArray(final String[] stringArray) {
            this.stringArray = stringArray;
        }

        public List<Long> getLongs() {
            return longs;
        }

        public void setLongs(final List<Long> longs) {
            this.longs = longs;
        }

        public Map<String, String> getTextMap() {
            return textMap;
        }

        public void setTextMap(final Map<String, String> textMap) {
            this.textMap = textMap;
        }

        public Map<String, Long> getLongMap() {
            return longMap;
        }

        public void setLongMap(final Map<String, Long> longMap) {
            this.longMap = longMap;
        }

        public String getText() {
            return text;
        }

        public void setText(final String text) {
            this.text = text;
        }

        public Long getNumber() {
            return number;
        }

        public void setNumber(final Long number) {
            this.number = number;
        }

        public byte[] getBytes() {
            return bytes;
        }

        public void setBytes(final byte[] bytes) {
            this.bytes = bytes;
        }

        public ByteBuffer getBuffer() {
            return buffer;
        }

        public void setBuffer(final ByteBuffer buffer) {
            this.buffer = buffer;
        }
    }

    public static class Parent {
        private Elements direct;
        private List<Elements> children;

        public Elements getDirect() {
            return direct;
        }

        public void setDirect(final Elements direct) {
            this.direct = direct;
        }

        public List<Elements> getChildren() {
            return children;
        }

        public void setChildren(final List<Elements> children) {
            this.children = children;
        }
    }

    public static class FixedLongs extends ArrayList<Long> {
        private static final long serialVersionUID = 1L;
    }

    public static class CollectionLeaf {
        public Pair<Long, Long>[] longPairs;
        public Map<String, Long>[] longMaps;
        public Iterable<Object> iterable;
        public SortedSet<Object> sortedObjects;
        public List<Boolean> flags;
        public Boolean[] flagArray;
        private List<Object> objects;
        @SuppressWarnings("rawtypes")
        private List raw;
        private Set<Object> objectSet;
        private List<Long> longs;
        private List<Long>[] longLists;
        private FixedLongs fixedLongs;
        private List<FixedLongs> fixedLongLists;
        private Number number;
        private List<Number> numbers;
        private Object[][] objectRows;
        private String[][] textRows;
        private List<Object>[] listArray;
        private List<List<Map<String, Long>>> mapLists;
        private Object object;
        private Map<String, Long> map;

        public List<Object> getObjects() {
            return objects;
        }

        public void setObjects(final List<Object> objects) {
            this.objects = objects;
        }

        @SuppressWarnings("rawtypes")
        public List getRaw() {
            return raw;
        }

        @SuppressWarnings("rawtypes")
        public void setRaw(final List raw) {
            this.raw = raw;
        }

        public Set<Object> getObjectSet() {
            return objectSet;
        }

        public void setObjectSet(final Set<Object> objectSet) {
            this.objectSet = objectSet;
        }

        public List<Long> getLongs() {
            return longs;
        }

        public void setLongs(final List<Long> longs) {
            this.longs = longs;
        }

        public List<Long>[] getLongLists() {
            return longLists;
        }

        public void setLongLists(final List<Long>[] longLists) {
            this.longLists = longLists;
        }

        public FixedLongs getFixedLongs() {
            return fixedLongs;
        }

        public void setFixedLongs(final FixedLongs fixedLongs) {
            this.fixedLongs = fixedLongs;
        }

        public List<FixedLongs> getFixedLongLists() {
            return fixedLongLists;
        }

        public void setFixedLongLists(final List<FixedLongs> fixedLongLists) {
            this.fixedLongLists = fixedLongLists;
        }

        public Number getNumber() {
            return number;
        }

        public void setNumber(final Number number) {
            this.number = number;
        }

        public List<Number> getNumbers() {
            return numbers;
        }

        public void setNumbers(final List<Number> numbers) {
            this.numbers = numbers;
        }

        public Object[][] getObjectRows() {
            return objectRows;
        }

        public void setObjectRows(final Object[][] objectRows) {
            this.objectRows = objectRows;
        }

        public String[][] getTextRows() {
            return textRows;
        }

        public void setTextRows(final String[][] textRows) {
            this.textRows = textRows;
        }

        public List<Object>[] getListArray() {
            return listArray;
        }

        public void setListArray(final List<Object>[] listArray) {
            this.listArray = listArray;
        }

        public List<List<Map<String, Long>>> getMapLists() {
            return mapLists;
        }

        public void setMapLists(final List<List<Map<String, Long>>> mapLists) {
            this.mapLists = mapLists;
        }

        public Object getObject() {
            return object;
        }

        public void setObject(final Object object) {
            this.object = object;
        }

        public Map<String, Long> getMap() {
            return map;
        }

        public void setMap(final Map<String, Long> map) {
            this.map = map;
        }
    }

    public static class AttributeRows {
        private AttributeValue[][] rows;
        private List<List<AttributeValue>> lists;

        public AttributeValue[][] getRows() {
            return rows;
        }

        public void setRows(final AttributeValue[][] rows) {
            this.rows = rows;
        }

        public List<List<AttributeValue>> getLists() {
            return lists;
        }

        public void setLists(final List<List<AttributeValue>> lists) {
            this.lists = lists;
        }
    }

    public static class CollectionRoot {
        private CollectionLeaf direct;
        private List<CollectionLeaf> leaves;

        public CollectionLeaf getDirect() {
            return direct;
        }

        public void setDirect(final CollectionLeaf direct) {
            this.direct = direct;
        }

        public List<CollectionLeaf> getLeaves() {
            return leaves;
        }

        public void setLeaves(final List<CollectionLeaf> leaves) {
            this.leaves = leaves;
        }
    }

    public static class NestedBinaryScalar {
        private Long value;
        private String text;

        public Long getValue() {
            return value;
        }

        public void setValue(final Long value) {
            this.value = value;
        }

        public String getText() {
            return text;
        }

        public void setText(final String text) {
            this.text = text;
        }
    }

    public static class BinaryTarget {
        private Long boxedLong;
        private int primitiveInt;
        private BigDecimal decimal;
        private Date date;
        private UUID uuid;
        private Color color;
        private String text;
        private Optional<Long> optionalLong;
        private long[] longs;
        private byte[] bytes;
        private ByteBuffer buffer;
        private NestedBinaryScalar nested;
        private List<NestedBinaryScalar> nestedList;

        public Long getBoxedLong() {
            return boxedLong;
        }

        public void setBoxedLong(final Long boxedLong) {
            this.boxedLong = boxedLong;
        }

        public int getPrimitiveInt() {
            return primitiveInt;
        }

        public void setPrimitiveInt(final int primitiveInt) {
            this.primitiveInt = primitiveInt;
        }

        public BigDecimal getDecimal() {
            return decimal;
        }

        public void setDecimal(final BigDecimal decimal) {
            this.decimal = decimal;
        }

        public Date getDate() {
            return date;
        }

        public void setDate(final Date date) {
            this.date = date;
        }

        public UUID getUuid() {
            return uuid;
        }

        public void setUuid(final UUID uuid) {
            this.uuid = uuid;
        }

        public Color getColor() {
            return color;
        }

        public void setColor(final Color color) {
            this.color = color;
        }

        public String getText() {
            return text;
        }

        public void setText(final String text) {
            this.text = text;
        }

        public Optional<Long> getOptionalLong() {
            return optionalLong;
        }

        public void setOptionalLong(final Optional<Long> optionalLong) {
            this.optionalLong = optionalLong;
        }

        public long[] getLongs() {
            return longs;
        }

        public void setLongs(final long[] longs) {
            this.longs = longs;
        }

        public byte[] getBytes() {
            return bytes;
        }

        public void setBytes(final byte[] bytes) {
            this.bytes = bytes;
        }

        public ByteBuffer getBuffer() {
            return buffer;
        }

        public void setBuffer(final ByteBuffer buffer) {
            this.buffer = buffer;
        }

        public NestedBinaryScalar getNested() {
            return nested;
        }

        public void setNested(final NestedBinaryScalar nested) {
            this.nested = nested;
        }

        public List<NestedBinaryScalar> getNestedList() {
            return nestedList;
        }

        public void setNestedList(final List<NestedBinaryScalar> nestedList) {
            this.nestedList = nestedList;
        }
    }
}
