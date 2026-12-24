package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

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
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CopyOnWriteArraySet;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.da.JsonBuffers;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.type.TypeFactory;
import com.landawn.abacus.util.ImmutableCollection;

class CassandraContainersTest {

    private record CodecValues<T>(Map<Integer, List<? extends Number>> groups, Set<ByteBuffer> tokens, Iterable<String> text, ArrayList<String> names,
            List<T> unknown) {
    }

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

    public record UntypedValues(List<Object> data) {
    }

    @SuppressWarnings("serial")
    public static class AmountList extends ArrayList<Number> {
    }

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

    public record Part(ByteBuffer blob, byte[] bytes) {
    }

    public record Parts(Set<Part> entries, CopyOnWriteArraySet<Part> copied) {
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

    public record NumberFields(Map<String, Number> values, List<List<Number>> nested) {
    }

    @Test
    void rawSetsKeepPlainTextAsASingleMember() {
        for (final String item : List.of("a,b", "12:30:00", "http://x/y")) {
            assertEquals(Set.of(item), CassandraContainers.readDeclaredText(Set.class, item));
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

    public record FileKey(ByteBuffer data, Number amount) {
    }

    public record KeysByValue(FileKey file, Map<ByteBuffer, String> labels) {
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

    public record ScalarMembers(List<ByteBuffer> data, Optional<List<Optional<ByteBuffer>>> wrapped, ByteBuffer[] array, Set<ByteBuffer> members) {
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

    public record BinaryKeys(Map<List<ByteBuffer>, String> lists, Map<Optional<List<ByteBuffer>>, String> wrapped, Map<Optional<ByteBuffer>, String> values) {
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

    public record BinarySet(Set<ByteBuffer> values) {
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

    public static class Parent {
        public Child child;
        public ByteBuffer data;
    }

    public static class Child {
        public Parent parent;
    }

    @Test
    void aCycleDoesNotPublishANegativeResultForAChildThatCanReachItsParent() {
        assertTrue(JsonBuffers.holdsByteBufferType(Type.of(Parent.class)));
        assertTrue(JsonBuffers.holdsByteBufferType(Type.of(Child.class)));
        final Child child = (Child) CassandraContainers.readDeclaredText(Child.class, "{\"parent\":{\"data\":\"QQ==\"}}");
        assertEquals(ByteBuffer.wrap(new byte[] { 65 }), child.parent.data);
    }

    @SuppressWarnings("serial")
    public static class Shift<K, V> extends LinkedHashMap<K, Shift<V, ByteBuffer>> {
    }

    public record Layers(Shift<String, String> tree) {
    }

    @Test
    void aChangingGenericMapCanIntroduceBinaryKeysAfterItsFirstRecurrence() {
        assertTrue(JsonBuffers.holdsByteBufferType(Type.of(Layers.class)));
        final Layers value = (Layers) CassandraContainers.readDeclaredText(Layers.class, """
                {"tree":{"root":{"branch":{"QQ==":{},"Qg==":{}}}}}
                """);
        final var leaf = value.tree().get("root").get("branch");
        assertEquals(List.of(ByteBuffer.wrap(new byte[] { 65 }), ByteBuffer.wrap(new byte[] { 66 })), List.copyOf(leaf.keySet()));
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

    @SuppressWarnings("serial")
    public static class Recursive extends ArrayList<Optional<Recursive>> {
    }

    @Test
    void optionalDoesNotHideUnboundedSingletonRecursion() {
        assertThrows(IllegalArgumentException.class, () -> CassandraContainers.singleElementType(Type.of(Recursive.class)));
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

    @SuppressWarnings("serial")
    public static class Flip<V, K> extends LinkedHashMap<K, V> {
    }

    public record NestedArray(Flip<Flip<ByteBuffer, Long>[], Long> arrays) {
    }

    public record BinaryContainers(ArrayBlockingQueue<ByteBuffer> queue, CopyOnWriteArraySet<ByteBuffer> unique, ImmutableCollection<ByteBuffer> immutable,
            SequencedCollection<ByteBuffer> ordered, SequencedMap<Long, ByteBuffer> indexed) {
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

    @Test
    void blobTextAndByteConversionPreserveSlicesAndMarks() {
        final byte[] bytes = { 0, 65, 66, 0 };
        final ByteBuffer direct = ByteBuffer.allocateDirect(bytes.length).put(bytes).flip();

        for (final ByteBuffer buffer : List.of(direct, ByteBuffer.wrap(bytes), ByteBuffer.wrap(bytes).asReadOnlyBuffer())) {
            buffer.position(1).mark().limit(3);
            assertEquals("QUI=", CassandraValues.blobText(buffer));
            assertEquals("QUI=", CassandraValues.blobText(buffer.slice()));
            assertArrayEquals(new byte[] { 65, 66 }, CassandraValues.convertBlob(buffer, byte[].class));
            assertEquals(1, buffer.position());
            assertEquals(3, buffer.limit());
            assertEquals(1, buffer.reset().position());
        }

        final byte[] full = { 65, 66 };
        assertEquals("QUI=", CassandraValues.blobText(ByteBuffer.wrap(full)));
        final byte[] copy = CassandraValues.convertBlob(ByteBuffer.wrap(full), byte[].class);
        copy[0] = 0;
        assertEquals(65, full[0]);
    }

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
    void cqlLiteralSyntaxFollowsTheContainerKindAndFormatsScalarsWithTheCallback() {
        final Map<Object, Object> map = new LinkedHashMap<>();
        map.put("k", Collections.singletonList(null));
        map.put(2, Set.of("s"));
        final List<Object> value = List.of(List.of(), map, Map.of(), Set.of(), 3);
        final StringBuilder sb = new StringBuilder("=");

        CassandraContainers.appendCqlLiteral(sb, value, scalar -> "<" + scalar + ">");

        assertEquals("=[[],{<k>:[NULL],<2>:{<s>}},{},{},<3>]", sb.toString());
    }
}
