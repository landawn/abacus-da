package com.landawn.abacus.da;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.parser.JsonDeserConfig;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.N;

class TypedJsonDeepReview1216bTest {

    private static Object arraySlot(final String token, final Type<?> type) {
        return N.fromJson("[" + token + "]", JsonDeserConfig.create().setElementType(type), List.class).get(0);
    }

    // The integral fast path in readToken converted any Integer/Long that the untyped scalar reader produced.
    // That reader accepts hexadecimal spellings (0x10, #10), which the double, float, Date and Timestamp codecs reject.
    @Test
    void hexadecimalTokensKeepTheFloatingPointAndTimestampCodecErrors() {
        for (final String name : List.of("double", "Double", "float", "Float", "java.sql.Timestamp", "java.util.Date")) {
            final Type<?> type = Type.of(name);
            for (final String token : List.of("0x10", "0X10", "#10", "-0x10", "0xFFFFFFFF")) {
                final Class<? extends Throwable> expected = assertThrows(RuntimeException.class, () -> arraySlot(token, type)).getClass();
                assertThrows(expected, () -> TypedJson.read("{\"1\":[" + token + "]}", Type.of("Map<Long,List<" + name + ">>")), name + " " + token);
                assertThrows(expected, () -> TypedJson.readStored("{\"1\":[" + token + "]}", Type.of("Map<Long,List<" + name + ">>")), name + " " + token);
                assertThrows(expected, () -> TypedJson.readExact("{\"1\":[" + token + "]}", Type.of("Map<Long,List<" + name + ">>")), name + " " + token);
            }
        }
    }

    @Test
    void decimalIntegerTokensStillMatchTheCodecs() {
        for (final String name : List.of("double", "Double", "float", "Float", "java.sql.Timestamp", "long", "short", "java.util.Date")) {
            final Type<?> type = Type.of(name);
            for (final String token : List.of("0", "1", "-1", "007", "+5", "32767", "2147483648", "18014399583223809", "9223372036854775807", "-0.0")) {
                final Object expected;
                try {
                    expected = arraySlot(token, type);
                } catch (final RuntimeException e) {
                    continue;
                }
                final String json = "{\"1\":[" + token + "]}";
                final Type<?> mapType = Type.of("Map<Long,List<" + name + ">>");
                // The stored and exact readers take the integral fast path in readToken; the ordinary reader does not.
                assertEquals(List.of(expected), ((Map<?, ?>) TypedJson.read(json, mapType)).get(1L), name + " " + token);
                assertEquals(List.of(expected), ((Map<?, ?>) TypedJson.readStored(json, mapType)).get(1L), name + " " + token);
                assertEquals(List.of(expected), ((Map<?, ?>) TypedJson.readExact(json, mapType)).get(1L), name + " " + token);
            }
            // The fast path keeps the codecs' own meaning of -0 for floating point, Date and Timestamp values
            // (the Date and Timestamp codecs reject it).
            final Type<?> mapType = Type.of("Map<Long,List<" + name + ">>");
            Object expected;
            try {
                expected = arraySlot("-0", type);
            } catch (final RuntimeException e) {
                assertThrows(e.getClass(), () -> TypedJson.read("{\"1\":[-0]}", mapType), name);
                assertThrows(e.getClass(), () -> TypedJson.readStored("{\"1\":[-0]}", mapType), name);
                assertThrows(e.getClass(), () -> TypedJson.readExact("{\"1\":[-0]}", mapType), name);
                continue;
            }
            assertEquals(List.of(expected), ((Map<?, ?>) TypedJson.read("{\"1\":[-0]}", mapType)).get(1L), name);
            assertEquals(List.of(expected), ((Map<?, ?>) TypedJson.readStored("{\"1\":[-0]}", mapType)).get(1L), name);
            assertEquals(List.of(expected), ((Map<?, ?>) TypedJson.readExact("{\"1\":[-0]}", mapType)).get(1L), name);
        }
        // Hexadecimal integers keep the codecs' acceptance for integral destinations.
        assertEquals(Map.of(1L, List.of(16L)), TypedJson.read("{\"1\":[0x10]}", Type.of("Map<Long,List<Long>>")));
    }

    // readStored documents that a bare NaN or infinity in an untyped slot is a Double, also for a single element
    // without array brackets. A nested singleton was handed to the ordinary codec, which reads the bare word as text.
    @Test
    void nestedSingletonNonFiniteNumbersAreDoublesLikeExplicitArrays() {
        final List<Object> special = List.of(Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY);
        final List<String> spellings = List.of("NaN", "Infinity", "-Infinity");
        for (int i = 0; i < spellings.size(); i++) {
            final String token = spellings.get(i);
            final Object value = special.get(i);
            for (final String container : List.of("List<Object>", "java.util.Collection<Object>", "Set<Object>")) {
                final Type<?> type = Type.of("Map<String," + container + ">");
                final Map<?, ?> bracketed = (Map<?, ?>) TypedJson.readStored("{\"a\":[" + token + "]}", type);
                final Map<?, ?> singleton = (Map<?, ?>) TypedJson.readStored("{\"a\":" + token + "}", type);
                assertEquals(List.of(value), List.copyOf((java.util.Collection<?>) bracketed.get("a")), container + " " + token);
                assertEquals(List.of(value), List.copyOf((java.util.Collection<?>) singleton.get("a")), container + " " + token);
            }
            final Map<?, ?> array = (Map<?, ?>) TypedJson.readStored("{\"a\":" + token + "}", Type.of("Map<String,Object[]>"));
            assertArrayEquals(new Object[] { value }, (Object[]) array.get("a"), token);

            assertEquals(List.of(List.of(value), List.of(value)), TypedJson.readStored("[[" + token + "]," + token + "]", Type.of("List<List<Object>>")));
            assertEquals(List.of(List.of(value)), TypedJson.readStored(token, Type.of("List<List<Object>>")));
            assertEquals(List.of(List.of(value)), TypedJson.readExact(token, Type.of("List<List<Object>>")));
        }

        // Quoted spellings remain text, and the ordinary reader keeps the codec's text reading.
        assertEquals(Map.of("a", List.of("NaN")), TypedJson.readStored("{\"a\":\"NaN\"}", Type.of("Map<String,List<Object>>")));
        assertEquals(Map.of("a", List.of("NaN")), TypedJson.read("{\"a\":NaN}", Type.of("Map<String,List<Object>>")));
        assertEquals(List.of(List.of("NaN")), TypedJson.read("[NaN]", Type.of("List<List<Object>>")));
    }
}
