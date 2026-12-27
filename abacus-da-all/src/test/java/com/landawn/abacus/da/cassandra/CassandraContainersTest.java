/*
 * Copyright (C) 2026 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 */

package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.ParameterizedType;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SequencedCollection;
import java.util.SequencedMap;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CopyOnWriteArraySet;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.landawn.abacus.da.JsonBuffers;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.type.TypeFactory;
import com.landawn.abacus.util.ImmutableCollection;

class CassandraContainersTest {

    // ---- singleElementType, asDeclaredContainer ----

    @Test
    void optionalDoesNotHideUnboundedSingletonRecursion() {
        assertThrows(IllegalArgumentException.class, () -> CassandraContainers.singleElementType(Type.of(Recursive.class)));
    }

    @Test
    void asDeclaredContainerDetectsForwardingTreeMapCollisions() {
        final Map<String, Object> distinctCaseKeys = new LinkedHashMap<>();
        distinctCaseKeys.put("abc", 1);
        distinctCaseKeys.put("ABC", 2);
        final Type<?> targetType = ParserUtil.getBeanInfo(ForwardingMapHolder.class).getPropInfo("map").type;
        assertThrows(IllegalArgumentException.class, () -> CassandraContainers.asDeclaredContainer(targetType, distinctCaseKeys));
    }

    // ---- readDeclaredText, readDeclaredJson ----

    @Test
    void stringCodecPreservesBareNonFiniteValuesAndBlankCollectionInput() {
        final var codec = new CassandraExecutor.StringCodec<>(UntypedValues.class);
        final var values = new UntypedValues(List.of(Double.NaN, "NaN", Double.POSITIVE_INFINITY, "Infinity", Double.NEGATIVE_INFINITY, "-Infinity"));
        assertEquals(values, codec.parse(codec.format(values)));
        final var amounts = new CassandraExecutor.StringCodec<>(AmountList.class);
        assertEquals(List.of(), amounts.parse("''"));
        assertEquals(List.of(), amounts.parse("'  '"));
        assertEquals(List.of(new BigDecimal("9876543210.123456789")), amounts.parse("'9876543210.123456789'"));
    }

    @Test
    void colonsInScalarCodecValuesDoNotIntroduceUnbracedObjectFields() {
        final var text = new CassandraExecutor.StringCodec<>(String.class);
        assertEquals("name:Elm", text.parse(text.format("name:Elm")));
        final var times = new CassandraExecutor.StringCodec<>(LocalTime.class);
        final var time = LocalTime.of(2, 3);
        assertEquals(time, times.parse(times.format(time)));
    }

    @Test
    void distinctElementsFromOneRepeatedFragmentCannotHideAnotherCollision() {
        final var codec = new CassandraExecutor.StringCodec<>(Parts.class);
        final String repeated = "{\"blob\":\"QQ==\",\"bytes\":[1]}";
        for (final String name : List.of("entries", "copied")) {
            // Arrays compare by identity. The first two identical source objects create two
            // distinct records, so the count of distinct fragments cannot detect the later loss.
            final String prefix = "{\"" + name + "\":[" + repeated + "," + repeated + ",{\"blob\":\"Qg==\"},";
            final String different = prefix + "{\"blob\":\"Qw==\"}]}";
            final var readable = (Parts) CassandraContainers.readDeclaredText(Parts.class, different);
            assertEquals(4, (readable.entries() == null ? readable.copied() : readable.entries()).size());
            final var failure = assertThrows(IllegalArgumentException.class, () -> codec.parse("'" + different + "'"));
            assertTrue(failure.getMessage().contains("written ByteBuffer"), failure.getMessage());

            final var duplicate = codec.parse("'" + prefix + "{\"blob\":\"Qg==\"}]}'");
            assertEquals(3, (duplicate.entries() == null ? duplicate.copied() : duplicate.entries()).size());
        }
    }

    @Test
    void aRepeatedEscapedScalarInAWrittenSetCountsAsTheSameValue() {
        final var codec = new CassandraExecutor.StringCodec<>(BinarySet.class);
        final var result = codec.parse("'{\"values\":[\"QQ==\",\"QQ\\u003d=\"]}'");
        assertEquals(1, result.values().size());
        final var bytes = result.values().iterator().next();
        assertEquals(1, bytes.position());
        assertArrayEquals(new byte[] { 65 }, bytes.array());
    }

    @ParameterizedTest
    @ValueSource(strings = { "a,b", "12:30:00", "http://x/y" })
    void rawSetsKeepPlainTextAsASingleMember(final String item) {
        assertEquals(Set.of(item), CassandraContainers.readDeclaredText(Set.class, item));
    }

    @ParameterizedTest
    @ValueSource(strings = { "[\"a\",\"b\"]", "[draft]", "[prod,us]", "[draft] notes", "[1, 2", "[1,2]", "[{}]", "[]" })
    void bracketedTextInATextColumnStaysOneVerbatimElement(final String text) {
        final TextColumns entity = CassandraExecutor.toEntity(textRow(text, text, text), TextColumns.class);

        assertEquals(List.of(text), entity.getLs(), "List<String> <- " + text);
        assertArrayEquals(new String[] { text }, entity.getSa(), "String[] <- " + text);
        assertEquals(List.of(text), entity.getLc(), "List<CharSequence> <- " + text);

        // Every element really has the declared element type.
        for (final Object element : entity.getLc()) {
            assertEquals(String.class, element.getClass(), "List<CharSequence> element <- " + text);
        }
    }

    @Test
    void unbracedNumericFieldsAndNestedScalarContainersUseTheDeclaredTypes() {
        final String exact = "9876543210987654321.12345678901234567890";
        final var amount = new BigDecimal(exact);
        final String fields = "values:{x:" + exact + "},nested:[" + exact + "]";
        final var expected = new NumberFields(Map.of("x", amount), List.of(List.of(amount)));
        assertEquals(expected, CassandraContainers.readDeclaredText(NumberFields.class, fields));
        assertEquals(expected, CassandraContainers.readDeclaredJson(NumberFields.class, fields));
        assertEquals(List.of(List.of(amount)), CassandraContainers.readDeclaredText(Type.of("List<List<Number>>"), exact));
        assertEquals(Map.of("x", amount), CassandraContainers.readDeclaredText(Type.of("Map<String,Number>"), "x:" + exact));
        assertThrows(IllegalArgumentException.class, () -> CassandraContainers.readDeclaredText(Type.of("Map<Long,Number>"), "1:3,01:4"));
        assertThrows(IllegalArgumentException.class, () -> CassandraContainers.readDeclaredText(Type.of(Recursive.class), "[7]"));
    }

    @Test
    void unbracedObjectFieldsUseTheSameBinaryReaderAsBracedObjects() {
        final String fields = "data:QQ==,amount:1.000";
        final var expected = new FileKey(ByteBuffer.wrap(new byte[] { 65 }), 1.0d);
        assertEquals(expected, CassandraContainers.readDeclaredText(FileKey.class, fields));
        assertEquals(expected, CassandraContainers.readDeclaredText(Type.of(FileKey.class), fields));
        final var exact = new FileKey(expected.data(), new BigDecimal("1.000"));
        assertEquals(exact, CassandraContainers.readDeclaredText(Type.of(FileKey.class), fields, true));
        final var written = (FileKey) CassandraContainers.readDeclaredJson(FileKey.class, fields);
        assertEquals(1, written.data().position());
        assertArrayEquals(new byte[] { 65 }, written.data().array());

        final var labels = Map.of(expected.data(), "first", ByteBuffer.wrap(new byte[] { 66 }), "second");
        final String names = "QQ==:first,Qg==:second";
        assertEquals(labels, CassandraContainers.readDeclaredText(Type.of("Map<ByteBuffer, String>"), names));
        final String input = "{\"file\":\"" + fields + "\",\"labels\":\"" + names + "\"}";
        assertEquals(new KeysByValue(expected, labels), CassandraContainers.readDeclaredText(KeysByValue.class, input));
        // Written buffers have no remaining bytes, so accepting both keys would discard one label.
        assertThrows(IllegalArgumentException.class, () -> CassandraContainers.readDeclaredJson(KeysByValue.class, input));
        assertThrows(IllegalArgumentException.class, () -> CassandraContainers.readDeclaredText(Type.of("Map<Long, ByteBuffer>"), "1:QQ==,01:Qg=="));
    }

    @Test
    void binaryCollectionsDistinguishBlankColumnTextFromAnEmptySequenceOrAnEmptyBlob() {
        final var list = Type.of("List<ByteBuffer>");
        assertNull(CassandraContainers.readDeclaredText(list, "  "));
        assertNull(CassandraContainers.readDeclaredText(Type.of(ByteBuffer[].class), ""));
        assertEquals(List.of(), CassandraContainers.readDeclaredText(list, "[]"));
        assertEquals(List.of(ByteBuffer.allocate(0)), CassandraContainers.readDeclaredText(list, "[\"\"]"));
        final var map = Type.of("Map<String, ByteBuffer>");
        assertNull(CassandraContainers.readDeclaredText(map, "  "));
        assertEquals(Map.of(), CassandraContainers.readDeclaredText(map, "{}"));
        assertThrows(ParsingException.class, () -> CassandraContainers.readDeclaredText(map, "[]"));
    }

    @Test
    void quotedSingletonsKeepTheirScalarValueAndBufferPosition() {
        for (final boolean written : List.of(false, true)) {
            for (final String text : List.of("", "null", "AQ==")) {
                final String json = """
                        {"data":"%1$s","wrapped":"%1$s","array":"%1$s","members":"%1$s"}
                        """.formatted(text);
                final var result = (ScalarMembers) (written ? CassandraContainers.readDeclaredJson(ScalarMembers.class, json)
                        : CassandraContainers.readDeclaredText(ScalarMembers.class, json));
                final byte[] bytes = Base64.getDecoder().decode(text);
                assertEquals(1, result.data().size());
                assertEquals(1, result.wrapped().orElseThrow().size());
                assertEquals(1, result.array().length);
                assertEquals(1, result.members().size());
                for (final ByteBuffer actual : List.of(result.data().getFirst(), result.wrapped().orElseThrow().getFirst().orElseThrow(), result.array()[0],
                        result.members().iterator().next())) {
                    assertEquals(written ? bytes.length : 0, actual.position());
                    assertArrayEquals(bytes, actual.array());
                }
            }
        }
    }

    @Test
    void quotedSingletonsDoNotSplitOnCommasOrLoseQuotesInNestedContainers() {
        for (final String name : List.of("data", "wrapped", "array", "members")) {
            final String input = "{\"" + name + "\":\"AQ==,Ag==\"}";
            assertThrows(IllegalArgumentException.class, () -> CassandraContainers.readDeclaredText(ScalarMembers.class, input));
            assertThrows(IllegalArgumentException.class, () -> CassandraContainers.readDeclaredJson(ScalarMembers.class, input));
        }
        assertEquals(List.of(List.of(ByteBuffer.wrap(Base64.getDecoder().decode("null")))),
                CassandraContainers.readDeclaredText(Type.of("List<List<ByteBuffer>>"), "[\"null\"]"));
        // An explicitly serialized inner array keeps the existing embedded JSON behavior.
        final String text = "{\"data\":\"[\\\"AQ==\\\",\\\"Ag==\\\"]\"}";
        final var value = (ScalarMembers) CassandraContainers.readDeclaredText(ScalarMembers.class, text);
        assertEquals(List.of(ByteBuffer.wrap(new byte[] { 1 }), ByteBuffer.wrap(new byte[] { 2 })), value.data());
    }

    @Test
    void binaryLeafKeysKeepLiteralBase64WhileNullCompositeKeysStayAbsent() {
        final String json = """
                {"lists":{"null":"absent",[null]:"single"},"wrapped":{"null":"empty"},"values":{"null":"bytes"}}
                """;
        for (final boolean written : List.of(false, true)) {
            final var result = (BinaryKeys) (written ? CassandraContainers.readDeclaredJson(BinaryKeys.class, json)
                    : CassandraContainers.readDeclaredText(BinaryKeys.class, json));
            assertEquals(2, result.lists().size());
            assertEquals("absent", result.lists().get(null));
            assertEquals("single", result.lists().get(Collections.singletonList(null)));
            assertEquals(Map.of(Optional.empty(), "empty"), result.wrapped());

            // "null" is also the Base64 spelling of three bytes, even inside an Optional key.
            final var bytes = result.values().keySet().iterator().next().orElseThrow();
            assertEquals(written ? 3 : 0, bytes.position());
            assertArrayEquals(Base64.getDecoder().decode("null"), bytes.array());
        }
    }

    @Test
    void aBareNullAndTheLiteralBase64NullCannotHideAWrittenSetCollision() {
        final String text = "{\"values\":[null,\"null\",\"QQ==\"]}";
        final var readable = (BinarySet) CassandraContainers.readDeclaredText(BinarySet.class, text);
        assertEquals(3, readable.values().size());
        assertTrue(readable.values().contains(null));
        assertTrue(readable.values().contains(ByteBuffer.wrap(Base64.getDecoder().decode("null"))));
        assertTrue(readable.values().contains(ByteBuffer.wrap(new byte[] { 65 })));

        final var failure = assertThrows(IllegalArgumentException.class, () -> CassandraContainers.readDeclaredJson(BinarySet.class, text));
        assertTrue(failure.getMessage().contains("written ByteBuffer"), failure.getMessage());

        final var repeated = (BinarySet) CassandraContainers.readDeclaredJson(BinarySet.class, "{\"values\":[null,\"null\",\"null\",null]}");
        assertEquals(2, repeated.values().size());
        assertTrue(repeated.values().contains(null));
        assertTrue(repeated.values().contains(ByteBuffer.allocate(0)));
    }

    @Test
    void singletonDocumentsKeepTheBinaryKeyAndNumberPoliciesOfExplicitArrays() {
        final var set = Type.of("Set<Map<ByteBuffer, Number>>");
        final var a = ByteBuffer.wrap(new byte[] { 65 });
        for (final String number : List.of("1.000", "\"1.000\"", "\"3/4\"", "\"NaN\"", "\"Infinity\"")) {
            final String member = "{\"QQ==\":" + number + "}";
            final var expected = CassandraContainers.readDeclaredText(set, "[" + member + "]");
            assertEquals(expected, CassandraContainers.readDeclaredText(set, member));
        }
        assertEquals(Set.of(Map.of(a, new BigDecimal("1.000"))), CassandraContainers.readDeclaredText(set, "{\"QQ==\":1.000}"));

        final var list = Type.of("List<LinkedHashMap<ByteBuffer, String>>");
        final var rows = (List<?>) CassandraContainers.readDeclaredText(list, "{\"QQ==\":\"first\",\"Qg==\":\"second\"}");
        assertEquals(1, rows.size());
        assertEquals(List.of(a, ByteBuffer.wrap(new byte[] { 66 })), List.copyOf(((LinkedHashMap<?, ?>) rows.getFirst()).keySet()));
    }

    @Test
    void wrappedScalarsStayDistinctFromNullElementsAndInvalidBase64IsRejected() {
        final var type = Type.of("java.util.Optional<ByteBuffer>");
        assertEquals(Optional.of(ByteBuffer.allocate(0)), CassandraContainers.readDeclaredText(type, ""));
        assertEquals(Optional.of(ByteBuffer.wrap(Base64.getDecoder().decode("null"))), CassandraContainers.readDeclaredText(type, "null"));
        final var list = Type.of("List<java.util.Optional<ByteBuffer>>");
        assertEquals(List.of(Optional.empty(), Optional.of(ByteBuffer.allocate(0)), Optional.of(ByteBuffer.wrap(new byte[] { 65 }))),
                CassandraContainers.readDeclaredText(list, "[null,\"\",\"QQ==\"]"));
        assertThrows(IllegalArgumentException.class, () -> CassandraContainers.readDeclaredText(type, "["));
        assertThrows(IllegalArgumentException.class, () -> CassandraContainers.readDeclaredText(list, "[\"not base64!\"]"));
    }

    @Test
    void aCycleDoesNotPublishANegativeResultForAChildThatCanReachItsParent() {
        assertTrue(JsonBuffers.holdsByteBufferType(Type.of(Parent.class)));
        assertTrue(JsonBuffers.holdsByteBufferType(Type.of(Child.class)));
        final Child child = (Child) CassandraContainers.readDeclaredText(Child.class, "{\"parent\":{\"data\":\"QQ==\"}}");
        assertEquals(ByteBuffer.wrap(new byte[] { 65 }), child.parent.data);
    }

    @Test
    void aChangingGenericMapCanIntroduceBinaryKeysAfterItsFirstRecurrence() {
        final String tree = "{\"root\":{\"branch\":{\"QQ==\":{},\"Qg==\":{}}}}";
        final var expected = List.of(ByteBuffer.wrap(new byte[] { 65 }), ByteBuffer.wrap(new byte[] { 66 }));
        assertTrue(JsonBuffers.holdsByteBufferType(Type.of(Shift.class)));
        final Shift<?, ?> raw = (Shift<?, ?>) CassandraContainers.readDeclaredText(Shift.class, tree);
        assertEquals(expected, List.copyOf(raw.get("root").get("branch").keySet()));
        // Both written buffers would have zero bytes remaining and compare equal as keys.
        assertThrows(IllegalArgumentException.class, () -> CassandraContainers.readDeclaredJson(Shift.class, tree));

        final Type<?> named = Type.of(Shift.class.getCanonicalName() + "<String, String>");
        assertTrue(JsonBuffers.holdsByteBufferType(named));
        final Shift<?, ?> explicit = (Shift<?, ?>) CassandraContainers.readDeclaredText(named, tree);
        assertEquals(expected, List.copyOf(explicit.get("root").get("branch").keySet()));

        assertTrue(JsonBuffers.holdsByteBufferType(Type.of(BoundLayers.class)));
        final BoundLayers value = (BoundLayers) CassandraContainers.readDeclaredText(BoundLayers.class, "{\"tree\":" + tree + "}");
        assertEquals(expected, List.copyOf(value.tree().get("root").get("branch").keySet()));
    }

    @Test
    void recursiveParameterizedPropertyIsRejectedBeforeCassandraCanReadTheRow() {
        // abacus-common 8.3.7 attempts to expand the reflected declaration while building property metadata.
        assertThrows(IllegalArgumentException.class, () -> ParserUtil.getBeanInfo(Layers.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraContainers.readDeclaredText(Layers.class, "{\"tree\":{}}"));
    }

    @Test
    void nestedBuffersRemainReadableBeyondEightLevels() {
        final int depth = 10;
        final Type<?> type = TypeFactory.getType("List<".repeat(depth) + "ByteBuffer" + ">".repeat(depth));
        assertTrue(JsonBuffers.holdsByteBufferType(type));
        Object decoded = CassandraContainers.readDeclaredText(type, "[".repeat(depth) + "\"QUI=\"" + "]".repeat(depth));

        for (int i = 0; i < depth; i++) {
            decoded = ((List<?>) decoded).getFirst();
        }

        assertEquals(ByteBuffer.wrap(new byte[] { 65, 66 }), decoded);
    }

    @Test
    void setsInsideAnArrayHashEachReadableBufferBeforeInsertion() {
        final Type<?> type = TypeFactory.getType("Map<String, Set<ByteBuffer>>[]");
        final Map<?, ?>[] rows = (Map<?, ?>[]) CassandraContainers.readDeclaredText(type, "[{\"k\":[\"QQ==\",\"Qg==\",\"QQ==\"]}]");
        assertEquals(1, rows.length);
        assertEquals(Set.of(ByteBuffer.wrap(new byte[] { 65 }), ByteBuffer.wrap(new byte[] { 66 })), rows[0].get("k"));
    }

    @Test
    void aNestedGenericMapBehindAnArrayKeepsItsOwnBinaryElementType() {
        final var nested = (NestedArray) CassandraContainers.readDeclaredText(NestedArray.class, "{\"arrays\":{\"1\":[{\"2\":\"QQ==\"}]}}");
        assertEquals(ByteBuffer.wrap(new byte[] { 65 }), nested.arrays().get(1L)[0].get(2L));
    }

    @Test
    void binaryTextRespectsCollectionFactoriesAndKeepsMapEncounterOrder() {
        final var data = (BinaryContainers) CassandraContainers.readDeclaredText(BinaryContainers.class, """
                {"queue":[],"unique":["QQ==","Qg==","QQ=="],"immutable":["QQ==","Qg=="],
                 "ordered":["QQ==","Qg=="],"indexed":{"10":"QQ==","1":"Qg=="}}
                """);
        final List<ByteBuffer> values = List.of(ByteBuffer.wrap(new byte[] { 65 }), ByteBuffer.wrap(new byte[] { 66 }));
        assertTrue(data.queue().offer(values.getFirst()));
        assertEquals(values, List.copyOf(data.unique()));
        assertEquals(values, List.copyOf(data.immutable()));
        assertEquals(values, List.copyOf(data.ordered()));
        assertEquals(List.of(10L, 1L), List.copyOf(data.indexed().keySet()));
        assertEquals(values, List.copyOf(data.indexed().values()));
    }

    // ---- membersMatch ----

    @Test
    void registeredCodecTypeChecksInspectAllKnownArgumentsWithoutConsumingAnIterable() throws NoSuchFieldException {
        final var groups = CodecValues.class.getDeclaredField("groups").getGenericType();
        final var tokens = CodecValues.class.getDeclaredField("tokens").getGenericType();
        final var text = CodecValues.class.getDeclaredField("text").getGenericType();
        assertTrue(CassandraContainers.membersMatch(groups, Map.of(1, List.of(), 2, List.of(1, 2L))));
        assertFalse(CassandraContainers.membersMatch(groups, Map.of(1L, List.of(1))));
        assertFalse(CassandraContainers.membersMatch(groups, Map.of(1, List.of(2, "3"))));
        assertFalse(CassandraContainers.membersMatch(groups, Map.of(1, Set.of(2))));
        assertTrue(CassandraContainers.membersMatch(tokens, Set.of(ByteBuffer.allocate(0))));
        assertFalse(CassandraContainers.membersMatch(tokens, Set.of("x")));
        assertTrue(CassandraContainers.membersMatch(List.class, List.of("x", 2)));
        assertTrue(CassandraContainers.membersMatch(text, (Iterable<String>) () -> {
            throw new AssertionError("Unexpected traversal");
        }));
        assertFalse(CassandraContainers.membersMatch(text, List.of(3)));
        assertTrue(CassandraContainers.membersMatch(tokens, null));
    }

    @Test
    void concreteCollectionCodecsCheckTheirDeclaredElementTypeAndLeaveOpenArgumentsToTheCodec() throws NoSuchFieldException {
        final var names = CodecValues.class.getDeclaredField("names").getGenericType();
        final var unknown = CodecValues.class.getDeclaredField("unknown").getGenericType();
        assertTrue(CassandraContainers.membersMatch(names, new ArrayList<>(List.of("Elm"))));
        assertFalse(CassandraContainers.membersMatch(names, new ArrayList<>(List.of("Elm", 7))));
        assertFalse(CassandraContainers.membersMatch(names, List.of("Elm")));
        assertTrue(CassandraContainers.membersMatch(unknown, List.of(7, "Elm")));
        assertFalse(CassandraContainers.membersMatch(unknown, Set.of("Elm")));
    }

    @Test
    void membersMatchShortCircuitsObjectObjectMap() {
        final ParameterizedType objectMap = new ParameterizedType() {
            @Override
            public java.lang.reflect.Type[] getActualTypeArguments() {
                return new java.lang.reflect.Type[] { Object.class, Object.class };
            }

            @Override
            public java.lang.reflect.Type getRawType() {
                return Map.class;
            }

            @Override
            public java.lang.reflect.Type getOwnerType() {
                return null;
            }
        };
        assertTrue(CassandraContainers.membersMatch(objectMap, Map.of("k", 1, 2, "v")));
    }

    @Test
    void hasElementTypeAndReadDeclaredTextCoverEdgeTargetsAndShims() {
        assertFalse(CassandraContainers.hasElementType(null));
        assertTrue(CassandraContainers.hasElementType(Type.of(String[].class)));
        assertFalse(CassandraContainers.hasElementType(Type.of(int[].class)));
        assertFalse(CassandraContainers.hasElementType(Type.of(String.class)));
        assertTrue(CassandraContainers.hasElementType(Type.of(List.class)));
        assertTrue(CassandraContainers.hasElementType(Type.of("List<String>")));
        assertTrue(CassandraContainers.hasElementType(Type.of(AmountList.class)));
        assertTrue(CassandraContainers.hasElementType(Type.of("Iterable<String>")));
        assertFalse(CassandraContainers.hasElementType(Type.of(Iterable.class)));

        // readDeclaredText(Type, Object, boolean) guards and fallbacks
        assertSame(CassandraValues.NOT_A_WRAPPER, CassandraContainers.readDeclaredText(Type.of("List<String>"), 123, false));
        assertSame(CassandraValues.NOT_A_WRAPPER, CassandraContainers.readDeclaredText(Type.of(String.class), "abc", false));
        assertSame(CassandraValues.NOT_A_WRAPPER, CassandraContainers.readDeclaredText(Type.of(ByteBuffer.class), "QQ==", false));
        assertSame(CassandraValues.NOT_A_WRAPPER, CassandraContainers.readDeclaredText(Type.of(List.class), "plain", false));
        assertSame(CassandraValues.NOT_A_WRAPPER, CassandraContainers.readDeclaredText(Type.of(Map.class), "plain", false));
        assertEquals(Map.of("a", 1), CassandraContainers.readDeclaredText(Type.of(Map.class), "a:1", false));
        // Iterable<String> with leading quote bypasses isPlainTextMember and falls through to iterableAsList
        assertEquals(List.of("abc"), CassandraContainers.readDeclaredText(Type.of("Iterable<String>"), "\"abc\"", false));
        assertEquals(List.of("\"abc\""), CassandraContainers.readDeclaredText(Type.of(Iterable.class), "\"abc\"", false));
        assertEquals(List.of("plain"), CassandraContainers.readDeclaredText(Type.of("Iterable<String>"), "plain", false));
        assertEquals(List.of("a,b"), CassandraContainers.readDeclaredText(Type.of("List<String>"), "a,b", true));
        assertArrayEquals(new String[] { "a,b" }, (String[]) CassandraContainers.readDeclaredText(Type.of(String[].class), "a,b", true));
        assertSame(CassandraValues.NOT_A_WRAPPER, CassandraContainers.readDeclaredText(Type.of(Integer.class), "1", true));
        assertSame(CassandraValues.NOT_A_WRAPPER, CassandraContainers.readDeclaredText(Type.of("Set<String>"), "  \"quoted\"", false));
        assertSame(CassandraValues.NOT_A_WRAPPER, CassandraContainers.readDeclaredText(Type.of("Set<Integer>"), "123", false));
        assertThrows(ParsingException.class, () -> CassandraContainers.readDeclaredText(Type.of("Set<Map<String, Integer>>"), "plain", false));

        // readDeclaredText(Class, Object) and readDeclaredJson(Class, Object) guards and shorthands
        assertEquals(Map.of("a", 1), CassandraContainers.readDeclaredText(Map.class, "a:1"));
        assertSame(CassandraValues.NOT_A_WRAPPER, CassandraContainers.readDeclaredText(List.class, 123));
        assertSame(CassandraValues.NOT_A_WRAPPER, CassandraContainers.readDeclaredText(CharSequence.class, "abc"));
        assertSame(CassandraValues.NOT_A_WRAPPER, CassandraContainers.readDeclaredText(List.class, "plain"));
        assertSame(CassandraValues.NOT_A_WRAPPER, CassandraContainers.readDeclaredText(String[].class, "plain"));
        assertSame(CassandraValues.NOT_A_WRAPPER, CassandraContainers.readDeclaredText(Integer.class, "plain"));
        assertSame(CassandraValues.NOT_A_WRAPPER, CassandraContainers.readDeclaredText(Integer.class, "a:b"));

        assertSame(CassandraValues.NOT_A_WRAPPER, CassandraContainers.readDeclaredJson(Number.class, 123));
        assertSame(CassandraValues.NOT_A_WRAPPER, CassandraContainers.readDeclaredJson(Number.class, "   "));
        assertSame(CassandraValues.NOT_A_WRAPPER, CassandraContainers.readDeclaredJson(Number.class, "\"123\""));
        assertSame(CassandraValues.NOT_A_WRAPPER, CassandraContainers.readDeclaredJson(Number.class, "null"));
        assertEquals(42, CassandraContainers.readDeclaredJson(Number.class, "42"));
        assertSame(CassandraValues.NOT_A_WRAPPER, CassandraContainers.readDeclaredJson(Integer.class, 123));
        assertSame(CassandraValues.NOT_A_WRAPPER, CassandraContainers.readDeclaredJson(String.class, "abc"));
    }

    @Test
    void textForTheRawIterableClassIsReadAsForAnIterableProperty() {
        for (final String text : new String[] { "plain", "12", "a,b", "http://x/y", "", "\"abc\"" }) {
            assertEquals(List.of(text), CassandraContainers.readDeclaredText(Iterable.class, text), text);
            assertEquals(CassandraContainers.readDeclaredText(Type.of(Iterable.class), text, false), CassandraContainers.readDeclaredText(Iterable.class, text),
                    text);
        }

        assertEquals(List.of(1, 2), CassandraContainers.readDeclaredText(Iterable.class, "[1, 2]"));
        assertSame(CassandraValues.NOT_A_WRAPPER, CassandraContainers.readDeclaredText(Iterable.class, 12));
        assertSame(CassandraValues.NOT_A_WRAPPER, CassandraContainers.readDeclaredText(Iterable.class, null));
    }

    @Test
    void membersMatchHandlesNonParameterizedTypesCustomSubclassesAndPartialObjectArgs() throws NoSuchFieldException {
        // Non-class / non-ParameterizedType (TypeVariable) and ParameterizedType with non-Class rawType
        final var typeVar = CodecValues.class.getTypeParameters()[0];
        assertTrue(CassandraContainers.membersMatch(typeVar, "anything"));
        final ParameterizedType nonClassRaw = new ParameterizedType() {
            @Override
            public java.lang.reflect.Type[] getActualTypeArguments() {
                return new java.lang.reflect.Type[] { String.class };
            }

            @Override
            public java.lang.reflect.Type getRawType() {
                return typeVar;
            }

            @Override
            public java.lang.reflect.Type getOwnerType() {
                return null;
            }
        };
        assertTrue(CassandraContainers.membersMatch(nonClassRaw, "anything"));

        // Non-collection/non-map ParameterizedType (Optional<String>)
        final var optionalString = ExtraCodecTypes.class.getDeclaredField("opt").getGenericType();
        assertTrue(CassandraContainers.membersMatch(optionalString, Optional.of("x")));

        // List<Object> (arguments[0] == Object.class)
        final var objList = ExtraCodecTypes.class.getDeclaredField("objList").getGenericType();
        assertTrue(CassandraContainers.membersMatch(objList, List.of(1, "a")));

        // Collection subclass that does not forward declared arguments (e.g. two type parameters)
        final var taggedList = ExtraCodecTypes.class.getDeclaredField("taggedList").getGenericType();
        assertTrue(CassandraContainers.membersMatch(taggedList, new TaggedList<Integer, String>()));

        // Map subclass forwarding declared arguments (LinkedHashMap<String, Integer>)
        final var linkedMap = ExtraCodecTypes.class.getDeclaredField("linkedMap").getGenericType();
        final LinkedHashMap<Object, Object> goodMap = new LinkedHashMap<>();
        goodMap.put("a", 1);
        assertTrue(CassandraContainers.membersMatch(linkedMap, goodMap));
        final LinkedHashMap<Object, Object> badMap = new LinkedHashMap<>();
        badMap.put("a", "bad");
        assertFalse(CassandraContainers.membersMatch(linkedMap, badMap));

        // Map subclass NOT forwarding declared arguments (Flip<V, K>)
        final var flipMap = ExtraCodecTypes.class.getDeclaredField("flipMap").getGenericType();
        assertTrue(CassandraContainers.membersMatch(flipMap, new Flip<Integer, String>()));

        // Map<Object, String>, Map<String, Object>, and single-arg Map subclass
        final var objKeyMap = ExtraCodecTypes.class.getDeclaredField("objKeyMap").getGenericType();
        assertTrue(CassandraContainers.membersMatch(objKeyMap, Map.of(1, "v")));
        assertFalse(CassandraContainers.membersMatch(objKeyMap, Map.of(1, 2)));

        final var objValMap = ExtraCodecTypes.class.getDeclaredField("objValMap").getGenericType();
        assertTrue(CassandraContainers.membersMatch(objValMap, Map.of("k", 1)));
        assertFalse(CassandraContainers.membersMatch(objValMap, Map.of(1, "v")));

        final var stringKeyMap = ExtraCodecTypes.class.getDeclaredField("stringKeyMap").getGenericType();
        assertTrue(CassandraContainers.membersMatch(stringKeyMap, new StringKeyMap<Integer>()));

        // Collection and Map values tested against a non-Collection/non-Map generic interface (L325, L334)
        final var boxed = ExtraCodecTypes.class.getDeclaredField("boxed").getGenericType();
        assertTrue(CassandraContainers.membersMatch(boxed, new BoxedList<String>()));
        assertTrue(CassandraContainers.membersMatch(boxed, new BoxedMap<String, Integer>()));
    }

    // ---- convertElements, convertEntries, checkMapSize ----

    @Test
    void unchangedInputsAreReusedAndChangedMapsPreserveAllDistinctKeys() {
        final List<String> list = List.of("a", "b");
        final Map<String, String> map = new LinkedHashMap<>();
        map.put("a", null);
        map.put("A", "b");
        assertSame(list, CassandraContainers.convertElements(list, false, value -> value));
        assertSame(map, CassandraContainers.convertEntries(map, key -> key, value -> value));
        assertThrows(IllegalArgumentException.class, () -> CassandraContainers.convertEntries(map, key -> ((String) key).toLowerCase(), value -> value));

        final Map<?, ?> converted = CassandraContainers.convertEntries(map, key -> key, value -> value == null ? "x" : value);
        assertEquals(List.of("a", "A"), List.copyOf(converted.keySet()));
        assertEquals("x", converted.get("a"));
        assertEquals(2, map.size());
    }

    // ---- isMapAsOneElementOf, isNonByteArray, listOfElements, appendCqlLiteral ----

    @Test
    void aMapIsTheOneElementOfATextOrMapContainerOnly() {
        final Map<String, Integer> map = Map.of("a", 1);

        for (final String type : List.of("List<String>", "Set<CharSequence>", "String[]", "List<Optional<String>>", "List<Map<String, Integer>>")) {
            assertTrue(CassandraContainers.isMapAsOneElementOf(TypeFactory.getType(type), map), type);
            assertFalse(CassandraContainers.isMapAsOneElementOf(TypeFactory.getType(type), List.of(map)), type);
        }

        for (final String type : List.of("List<Integer>", "Map<String, Integer>", "String", "int[]")) {
            assertFalse(CassandraContainers.isMapAsOneElementOf(TypeFactory.getType(type), map), type);
        }
    }

    @Test
    void arraysAndIterablesAreCopiedIntoAListOfTheirElements() {
        assertEquals(List.of(1, 2), CassandraContainers.listOfElements(new int[] { 1, 2 }));
        assertEquals(List.of("a", "b"), CassandraContainers.listOfElements(new String[] { "a", "b" }));
        assertEquals(List.of("a", "b"), CassandraContainers.listOfElements((Iterable<String>) () -> List.of("a", "b").iterator()));
        assertEquals(List.of(), CassandraContainers.listOfElements(new Object[0]));
        final List<Object> withNull = CassandraContainers.listOfElements(new String[] { null });
        assertTrue(withNull.add("b"));
        assertEquals(Arrays.asList(null, "b"), withNull);
        assertTrue(CassandraContainers.isNonByteArray(new int[0]));
        assertFalse(CassandraContainers.isNonByteArray(new byte[0]));
        assertFalse(CassandraContainers.isNonByteArray(null));
    }

    @Test
    void cqlLiteralSyntaxFollowsTheContainerKindAndFormatsScalarsWithTheCallback() {
        final Map<Object, Object> map = new LinkedHashMap<>();
        map.put("k", Collections.singletonList(null));
        map.put(2, Set.of("s"));
        final List<Object> value = List.of(List.of(), map, Map.of(), Set.of(), 3);
        final StringBuilder sb = new StringBuilder("=");

        CassandraContainers.appendCqlLiteral(sb, value, scalar -> "<" + scalar + ">");

        assertEquals("=[[],{<k>:[NULL],<2>:{<s>}},{},{},<3>]", sb.toString());
    }

    // ---- Helpers & fixtures ----

    private static Row textRow(final String... values) {
        final String[] names = { "ls", "sa", "lc" };
        final ColumnDefinitions definitions = mock(ColumnDefinitions.class);
        when(definitions.size()).thenReturn(values.length);

        for (int i = 0; i < values.length; i++) {
            final ColumnDefinition column = mock(ColumnDefinition.class);
            when(definitions.get(i)).thenReturn(column);
            when(column.getName()).thenReturn(CqlIdentifier.fromInternal(names[i]));
            when(column.getType()).thenReturn(DataTypes.TEXT);
        }

        final Row row = mock(Row.class);
        when(row.getColumnDefinitions()).thenReturn(definitions);

        for (int i = 0; i < values.length; i++) {
            when(row.getObject(i)).thenReturn(values[i]);
        }

        return row;
    }

    private record CodecValues<T>(Map<Integer, List<? extends Number>> groups, Set<ByteBuffer> tokens, Iterable<String> text, ArrayList<String> names,
            List<T> unknown) {
    }

    public record UntypedValues(List<Object> data) {
    }

    @SuppressWarnings("serial")
    public static class AmountList extends ArrayList<Number> {
    }

    public record Part(ByteBuffer blob, byte[] bytes) {
    }

    public record Parts(Set<Part> entries, CopyOnWriteArraySet<Part> copied) {
    }

    public record NumberFields(Map<String, Number> values, List<List<Number>> nested) {
    }

    public record FileKey(ByteBuffer data, Number amount) {
    }

    public record KeysByValue(FileKey file, Map<ByteBuffer, String> labels) {
    }

    public record ScalarMembers(List<ByteBuffer> data, Optional<List<Optional<ByteBuffer>>> wrapped, ByteBuffer[] array, Set<ByteBuffer> members) {
    }

    public record BinaryKeys(Map<List<ByteBuffer>, String> lists, Map<Optional<List<ByteBuffer>>, String> wrapped, Map<Optional<ByteBuffer>, String> values) {
    }

    public record BinarySet(Set<ByteBuffer> values) {
    }

    public static class Parent {
        public Child child;
        public ByteBuffer data;
    }

    public static class Child {
        public Parent parent;
    }

    @SuppressWarnings("serial")
    public static class Shift<K, V> extends LinkedHashMap<K, Shift<V, ByteBuffer>> {
    }

    public record Layers(Shift<String, String> tree) {
    }

    public record BoundLayers(
            @com.landawn.abacus.annotation.Type(name = "com.landawn.abacus.da.cassandra.CassandraContainersTest.Shift<String, String>") Shift<String, String> tree) {
    }

    @SuppressWarnings("serial")
    public static class Recursive extends ArrayList<Optional<Recursive>> {
    }

    @SuppressWarnings("serial")
    public static class Flip<V, K> extends LinkedHashMap<K, V> {
    }

    @SuppressWarnings("serial")
    public static class TaggedList<T, U> extends ArrayList<U> {
    }

    @SuppressWarnings("serial")
    public static class StringKeyMap<V> extends LinkedHashMap<String, V> {
    }

    public interface Boxed<T> {
    }

    @SuppressWarnings("serial")
    public static class BoxedList<T> extends ArrayList<T> implements Boxed<T> {
    }

    @SuppressWarnings("serial")
    public static class BoxedMap<K, V> extends LinkedHashMap<K, V> implements Boxed<K> {
    }

    private record ExtraCodecTypes(Optional<String> opt, List<Object> objList, TaggedList<Integer, String> taggedList, LinkedHashMap<String, Integer> linkedMap,
            Flip<Integer, String> flipMap, Map<Object, String> objKeyMap, Map<String, Object> objValMap, StringKeyMap<Integer> stringKeyMap,
            Boxed<String> boxed) {
    }

    public record NestedArray(Flip<Flip<ByteBuffer, Long>[], Long> arrays) {
    }

    public record BinaryContainers(ArrayBlockingQueue<ByteBuffer> queue, CopyOnWriteArraySet<ByteBuffer> unique, ImmutableCollection<ByteBuffer> immutable,
            SequencedCollection<ByteBuffer> ordered, SequencedMap<Long, ByteBuffer> indexed) {
    }

    public static class TextColumns {
        private List<String> ls;
        private String[] sa;
        private List<CharSequence> lc;

        public List<String> getLs() {
            return ls;
        }

        public void setLs(final List<String> ls) {
            this.ls = ls;
        }

        public String[] getSa() {
            return sa;
        }

        public void setSa(final String[] sa) {
            this.sa = sa;
        }

        public List<CharSequence> getLc() {
            return lc;
        }

        public void setLc(final List<CharSequence> lc) {
            this.lc = lc;
        }
    }

    public static final class CaseInsensitiveForwardingMap<K, V> extends TreeMap<K, V> {
        private static final long serialVersionUID = 1L;

        @SuppressWarnings("unchecked")
        public CaseInsensitiveForwardingMap() {
            super((a, b) -> String.CASE_INSENSITIVE_ORDER.compare(String.valueOf(a), String.valueOf(b)));
        }
    }

    public static class ForwardingMapHolder {
        private CaseInsensitiveForwardingMap<String, Object> map;

        public CaseInsensitiveForwardingMap<String, Object> getMap() {
            return map;
        }

        public void setMap(final CaseInsensitiveForwardingMap<String, Object> map) {
            this.map = map;
        }
    }
}
