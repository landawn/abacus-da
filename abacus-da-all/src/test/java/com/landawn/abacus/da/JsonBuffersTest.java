package com.landawn.abacus.da;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.BitSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.type.TypeFactory;

class JsonBuffersTest {
    private static final TypedJson CELLS = TypedJson.forCells(JsonBuffers.READABLE);
    private static final TypedJson STORED = TypedJson.withAdapter(JsonBuffers.READABLE);
    private static final TypedJson WRITTEN = TypedJson.withAdapter(JsonBuffers.WRITTEN);

    @Test
    void eachReaderPositionsItsOwnBuffersBeforeHashing() {
        final Type<?> bytes = Type.of(ByteBuffer.class);
        final ByteBuffer readable = (ByteBuffer) CELLS.decode("AQI=", bytes);
        final ByteBuffer written = (ByteBuffer) WRITTEN.decode("AQI=", bytes);
        assertEquals(0, readable.position());
        assertEquals(2, readable.remaining());
        assertEquals(2, written.position());
        assertEquals(0, written.remaining());
        assertArrayEquals(new byte[] { 1, 2 }, written.array());
        assertEquals(readable, STORED.decode("AQI=", bytes));

        final String values = "[\"AQI=\",\"AwQ=\",\"AQI=\"]";
        for (final String name : Set.of("Set", "java.util.concurrent.CopyOnWriteArraySet")) {
            final Type<?> set = Type.of(name + "<ByteBuffer>");
            final Set<?> expected = Set.of(readable, ByteBuffer.wrap(new byte[] { 3, 4 }));
            assertEquals(expected, CELLS.decode(values, set));
            assertEquals(expected, STORED.decode(values, set));
            assertThrows(IllegalArgumentException.class, () -> WRITTEN.decode(values, set));
            assertEquals(Set.of(written), WRITTEN.decode("[\"AQI=\",\"AQI\\u003d\"]", set));
        }
    }

    @Test
    void readableBufferEqualityCanCollapseEquivalentBase64Encodings() {
        final Type<?> set = Type.of("Set<ByteBuffer>");
        final String input = "[\"AQI=\",\"AQI\"]";
        final Set<ByteBuffer> expected = Set.of(ByteBuffer.wrap(new byte[] { 1, 2 }));
        assertEquals(expected, CELLS.decode(input, set));
        assertEquals(expected, STORED.decode(input, set));

        final BitSet omitted = new BitSet();
        omitted.set(1);
        assertFalse(JsonBuffers.READABLE.checksDuplicates());
        assertDoesNotThrow(() -> JsonBuffers.READABLE.checkSet(StoredJson.parse(input), omitted, set));
        assertTrue(JsonBuffers.WRITTEN.checksDuplicates());
    }

    @Test
    void cellAndStoredReadersRetainScaleOnlyInKeyPositions() {
        final String text = "{\"bytes\":\"AQI=\",\"amount\":1.00}";
        final Type<?> type = Type.of(Amount.class);
        final ByteBuffer buffer = ByteBuffer.wrap(new byte[] { 1, 2 });
        assertEquals(new Amount(buffer, 1.0d), CELLS.decode(text, type));
        assertEquals(new Amount(buffer, 1.0d), STORED.decode(text, type));
        assertEquals(new Amount(buffer, new BigDecimal("1.00")), STORED.decode(text, type, true));
        assertEquals(new Amount(buffer, new BigDecimal("1.00")), CELLS.decode(text, type, true));
        assertEquals(java.util.Set.of(1.0d, new BigDecimal("1.00")), CELLS.decode("[1.0,1.00]", Type.of("Set<Object>")));
        assertEquals(java.util.Set.of(java.util.List.of(1.0d), java.util.List.of(new BigDecimal("1.00"))),
                CELLS.decode("[[1.0],[1.00]]", Type.of("Set<Object>")));
    }

    @Test
    void fieldMapsCanMixDecodedAndEncodedKeysAndRejectConvertedAliases() {
        final Type<?> type = Type.of("Map<ByteBuffer, String>");
        final ByteBuffer first = ByteBuffer.wrap(new byte[] { 1, 2 });
        final ByteBuffer second = ByteBuffer.wrap(new byte[] { 3, 4 });
        final Map<Object, String> fields = new LinkedHashMap<>();
        fields.put(first, null);
        fields.put("AwQ=", "second");
        final var actual = (Map<?, ?>) CELLS.convertFieldMap(fields, type);
        assertEquals(2, actual.size());
        assertTrue(actual.containsKey(first));
        assertEquals("second", actual.get(second));
        fields.put("AQI", "duplicate");
        assertThrows(IllegalArgumentException.class, () -> CELLS.convertFieldMap(fields, type));
        assertEquals(3, fields.size());
        final var simple = Map.of("one", "a");
        assertSame(simple, CELLS.convertFieldMap(simple, Type.of("Map<String, String>")));
    }

    @Test
    void nestedTypeInspectionVisitsEachSharedBindingOnce() {
        assertFalse(JsonBuffers.holdsByteBufferType(null));
        // The metadata cache keys by identity. Use a fresh root even on a second run in the same JVM.
        final Type<?> root = Mockito.mock(Type.class, org.mockito.AdditionalAnswers.delegatesTo(Type.of(Repeated.class)));
        final var leaf = ParserUtil.getBeanInfo(Repeated.class).getPropInfo("first").jsonXmlType.reflectType();
        ParserUtil.getBeanInfo(leaf);
        // The size of a shared schema grows with its declarations, even if each has many identical children.
        try (var parser = Mockito.mockStatic(ParserUtil.class, Mockito.CALLS_REAL_METHODS)) {
            assertFalse(JsonBuffers.holdsByteBufferType(root));
            parser.verify(() -> ParserUtil.getBeanInfo(leaf), Mockito.times(1));
        }
        assertTrue(JsonBuffers.holdsByteBufferType(Type.of(Varied.class)));
    }

    @Test
    void recursiveInnerClassInspectsEnclosingOwnerTypeArgumentsForByteBuffer() throws Exception {
        final Type<?> type = TypeFactory.getType(EnclosingDeclarations.class.getDeclaredField("stringNode").getGenericType());
        assertTrue(JsonBuffers.holdsByteBufferType(type));
    }

    @Test
    void readScalarReturnsNullForBlankContainersAndDelegatesOtherValues() {
        assertNull(JsonBuffers.READABLE.readScalar("   ", Type.of("List<ByteBuffer>"), false));
        assertNull(JsonBuffers.READABLE.readScalar("", Type.of("Iterable<ByteBuffer>"), false));
        assertNull(JsonBuffers.READABLE.readScalar(" ", Type.of(ByteBuffer[].class), false));
        assertEquals(List.of(), JsonBuffers.READABLE.readScalar("[]", Type.of("List<ByteBuffer>"), false));
        assertEquals("plain", JsonBuffers.READABLE.readScalar("plain", Type.of(String.class), false));
    }

    @Test
    void writtenDuplicateCheckInspectsCompositeArrayAndObjectElements() {
        final Type<?> listSet = Type.of("Set<List<ByteBuffer>>");
        final ByteBuffer written = ByteBuffer.wrap(new byte[] { 1, 2 });
        written.position(written.limit());
        assertEquals(Set.of(List.of(written)), WRITTEN.decode("[[\"AQI=\"],[\"AQI=\"]]", listSet));
        assertThrows(IllegalArgumentException.class, () -> WRITTEN.decode("[[\"AQI=\"],[\"AwQ=\"]]", listSet));

        final Type<?> mapSet = Type.of("Set<Map<String, ByteBuffer>>");
        assertEquals(Set.of(Map.of("k", written)), WRITTEN.decode("[{\"k\":\"AQI=\"},{\"k\":\"AQI=\"}]", mapSet));
        assertThrows(IllegalArgumentException.class, () -> WRITTEN.decode("[{\"k\":\"AQI=\"},{\"k\":\"AwQ=\"}]", mapSet));
    }

    @Test
    void holdsByteBufferTypeIgnoresNonWritableAndSerializeOnlyProperties() {
        assertFalse(JsonBuffers.holdsByteBufferType(Type.of(SkippedBufferBean.class)));
    }

    public static class SkippedBufferBean {
        @JsonXmlField(direction = JsonXmlField.Direction.SERIALIZE_ONLY)
        public ByteBuffer exportOnly;

        public ByteBuffer getComputed() {
            return ByteBuffer.allocate(0);
        }
    }

    public record Amount(ByteBuffer bytes, Number amount) {
    }

    public record Shared<T>(T value) {
    }

    public record Repeated(Shared<String> first, Shared<String> second, Shared<String> third) {
    }

    public record Varied(Shared<String> label, Shared<ByteBuffer> bytes) {
    }

    public static class Enclosing<T> {
        public class Node {
            public Enclosing<ByteBuffer>.Node next;
            public T data;
        }
    }

    @SuppressWarnings("unused")
    private static class EnclosingDeclarations {
        Enclosing<String>.Node stringNode;
    }
}
