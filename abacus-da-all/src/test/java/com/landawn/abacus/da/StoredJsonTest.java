package com.landawn.abacus.da;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.Numbers;

class StoredJsonTest {

    // ---- parse / structure / escapes / nesting ----------------------------------------------------------------------

    @Test
    void keepsEachOccurrenceAndDistinguishesStructuredNamesFromQuotedOnes() {
        final StoredJson value = StoredJson.parse("  { [1.00]:null, \"[1.00]\":\"null\", n:1, n:2, 'quoted':{\"n\": 3} } ");
        assertTrue(value.isObject());
        assertEquals(5, value.size());
        assertTrue(value.key(0).isArray());
        assertEquals("1.00", value.key(0).get(0).source());
        assertTrue(value.get(0).isNull());
        assertNull(value.get(0).text());
        assertTrue(value.key(1).isQuoted());
        assertEquals("[1.00]", value.key(1).text());
        assertFalse(value.get(1).isNull());
        assertEquals("null", value.get(1).text());
        assertEquals("n", value.key(2).text());
        assertEquals("n", value.key(3).text());
        assertEquals("1", value.get(2).text());
        assertEquals("2", value.get(3).text());
        assertEquals("quoted", value.key(4).text());
        assertEquals("{\"n\": 3}", value.get(4).source());
        assertEquals(value.key(2), value.key(3));
        assertEquals(value.key(2), value.key(2));
        assertFalse(value.key(2).equals(null));
        assertFalse(value.key(2).equals("n"));
        assertFalse(value.key(2).equals(value.key(4)));
        assertFalse(StoredJson.parse("1").equals(StoredJson.parse("2")));
        assertFalse(StoredJson.parse("nope").isNull());
        assertEquals(value.key(2).hashCode(), value.key(3).hashCode());
        assertEquals("[1.00]", value.key(0).toString());
        assertThrows(IllegalStateException.class, () -> value.key(0).key(0));
        assertThrows(IllegalStateException.class, () -> value.scalar());
        assertThrows(IndexOutOfBoundsException.class, () -> value.key(-1));
        assertThrows(IndexOutOfBoundsException.class, () -> value.get(5));
        assertThrows(IndexOutOfBoundsException.class, () -> value.get(0).get(0));
    }

    @Test
    void repeatedNamesKeepTheirWireSpellingAndEveryValueInEncounterOrder() {
        // "aba" and "aca" collide on length and first/last characters. The escaped,
        // single-quoted and bare variants have the same text but distinct source slices.
        final List<String> names = List.of("\"aba\"", "\"aba\"", "\"aba\"", "\"aca\"", "\"aba\"", "'aba'", "aba", "\"a\\u0062a\"", "\"a\\u0062a\"", "\"\"",
                "\"\"", "\"雪\"", "\"雪\"", "\"" + "x".repeat(64) + "\"", "\"" + "x".repeat(65) + "\"");
        final StringBuilder row = new StringBuilder("{");
        for (int i = 0; i < names.size(); i++) {
            if (i != 0) {
                row.append(',');
            }
            row.append(names.get(i)).append(':').append(i);
        }
        row.append('}');
        final StoredJson rows = StoredJson.parse("[" + row + "," + row + "]");
        for (int index = 0; index < rows.size(); index++) {
            final StoredJson value = rows.get(index);
            assertEquals(names.size(), value.size());
            for (int i = 0; i < names.size(); i++) {
                final StoredJson key = value.key(i);
                final StoredJson reference = StoredJson.parse(names.get(i));
                assertEquals(reference, key);
                assertEquals(names.get(i), key.source());
                assertEquals(reference.text(), key.text());
                assertEquals(reference.hashCode(), key.hashCode());
                assertEquals(i, value.get(i).scalar());
            }
        }
        // A matching first and last character must not hide an invalid escape later in the document.
        final String valid = "\"a\\u0062a\":0,";
        assertThrows(ParsingException.class, () -> StoredJson.parse("{" + valid.repeat(25) + "\"a\\uZZZZa\":1}"));
    }

    @Test
    void siblingsFollowingNestedContainersKeepTheirOwnChildren() {
        // The reader stages every open container's children together. Each container must keep exactly its own.
        final StoredJson value = StoredJson.parse("{\"a\":[1,[2,3],{\"b\":[4,[]]},[]],\"c\":{},\"d\":[,5,],\"e\":6}");
        assertEquals(4, value.size());
        final StoredJson a = value.get(0);
        assertEquals(4, a.size());
        assertEquals("1", a.get(0).source());
        assertEquals(List.of("2", "3"), a.get(1).elements().stream().map(StoredJson::source).toList());
        assertEquals("b", a.get(2).key(0).text());
        assertEquals("[4,[]]", a.get(2).get(0).source());
        assertEquals(0, a.get(2).get(0).get(1).size());
        assertEquals(List.of(), a.get(3).elements());
        assertEquals(0, value.get(1).size());
        assertEquals(List.of("\"\"", "5", "\"\""), value.get(2).elements().stream().map(StoredJson::source).toList());
        assertEquals("e", value.key(3).text());
        assertEquals("6", value.get(3).source());
        assertNull(value.get(3).elements());

        final String wide = IntStream.range(0, 100).mapToObj(i -> "[" + i + ",{\"k\":" + i + "}]").collect(Collectors.joining(",", "[", "]"));
        final StoredJson rows = StoredJson.parse(wide);
        assertEquals(100, rows.size());
        for (int i = 0; i < 100; i++) {
            assertEquals(2, rows.get(i).size());
            assertEquals(String.valueOf(i), rows.get(i).get(0).source());
            assertEquals(String.valueOf(i), rows.get(i).get(1).get(0).source());
        }
    }

    @Test
    void quotedTextUsesTheSameEscapesAsTheWriter() {
        final var texts = List.of("", "  ", "null", "He's here", "[\"a\",{}]", "\n\t\\/\r\b\f", "\\\\\\\"", "0\u0000\1", "\u2603\uD83D\uDEB2");
        final StoredJson value = StoredJson.parse(N.stringOf(texts));
        assertEquals(texts.size(), value.size());
        for (int i = 0; i < texts.size(); i++) {
            assertEquals(texts.get(i), value.get(i).text());
            assertEquals(0, value.get(i).size());
        }
        final var escaped = StoredJson.parse("['a\\'b', '\"', \"\\u65e5\\u672c\", \\u0031, ,]");
        assertEquals("a'b", escaped.get(0).text());
        assertEquals("\"", escaped.get(1).text());
        assertEquals("日本", escaped.get(2).text());
        assertEquals("1", escaped.get(3).text());
        assertEquals("", escaped.get(4).text());
        assertEquals("", escaped.get(5).text());
        assertEquals("\"\"", escaped.get(4).source());
        assertTrue(escaped.get(5).isQuoted());
        assertEquals(0, escaped.get(5).size());
    }

    @Test
    void quotedTextEndsAtTheFirstUnescapedQuote() {
        final StoredJson value = StoredJson.parse("[\"a\\\"b\", 'c\\'d', \"e\\\\\", \"plain\", '\"', \"'\", \"\"]");
        assertEquals(List.of("a\"b", "c'd", "e\\", "plain", "\"", "'", ""), value.elements().stream().map(StoredJson::text).toList());
        assertThrows(ParsingException.class, () -> StoredJson.parse("[\"a\\\"]"));
        assertThrows(ParsingException.class, () -> StoredJson.parse("[\"a]"));
        assertThrows(ParsingException.class, () -> StoredJson.parse("['a\\']"));
        assertTrue(StoredJson.hasDynamicTokens("{\"a\\\"\":1, b:2}"));
        assertFalse(StoredJson.hasDynamicTokens("{\"a\\\":b\":1}"));
    }

    @Test
    void unquotedEscapedNullDecodesAsNullConsistently() {
        final StoredJson parsed = StoredJson.parse("[\\nnull,\"\\u006eull\"]");
        assertTrue(parsed.get(0).isNull());
        assertNull(parsed.get(0).text());
        assertNull(parsed.get(0).scalar());
        assertFalse(parsed.get(1).isNull());
        assertEquals("null", parsed.get(1).text());
    }

    @Test
    void rejectsInvalidStructureAndEscapesEvenInIgnoredFields() {
        assertThrows(NullPointerException.class, () -> StoredJson.parse(null));
        for (final String text : List.of("", " ", "[", "{", "[[]", "[] {}", "{:2}", "{1 2}", "{n:}", "{a:1,,b:2}", "[1:2]", "[1 2]",
                "{\"amount\":1,\"other\":\"\\uZZZZ\"}", "{\"amount\":1,\"other\":\"x\\", "{n:1]", "[ab{d}]", "[ab[d]]", "[ab\"d]", "[ab'd]", "[]\0x", "[bare\\",
                "{ignored:\\")) {
            assertThrows(ParsingException.class, () -> StoredJson.parse(text), text);
        }
        assertThrows(ParsingException.class, () -> TypedJson.readStored("{\"other\":\"\\u12\"}", Type.of(Amount.class)));
        assertEquals(new Amount(7), TypedJson.readStored("{\"amount\":7}", Type.of(Amount.class)));
    }

    @Test
    void bareEscapesThatDecodeToNoTokenReportAParsingError() {
        for (final String text : List.of("[\\ ]", "[\\n]", "[\\u0000]", "[\\u0020]", "[\\t\\n]", "{n:\\t}")) {
            assertThrows(ParsingException.class, () -> StoredJson.parse(text), text);
        }
        final var values = StoredJson.parse("[\"\\n\",\"\\u0000\",\"\\u0020\",\\nfoo]");
        assertEquals("\n", values.get(0).text());
        assertEquals("\0", values.get(1).text());
        assertEquals(" ", values.get(2).text());
        assertEquals("foo", values.get(3).text());
    }

    @Test
    void limitsNestingForNamesAndValuesWithoutCountingBracketsInsideStrings() {
        final String item = "\"[{}]\"";
        final String deepest = "[".repeat(256) + item + "]".repeat(256);
        assertEquals(deepest, StoredJson.parse(deepest).source());
        assertThrows(ParsingException.class, () -> StoredJson.parse("[" + deepest + "]"));
        assertThrows(ParsingException.class, () -> StoredJson.parse("{" + deepest + ":1}"));
        assertThrows(ParsingException.class, () -> StoredJson.parse("[".repeat(20_000)));
    }

    // ---- hasDynamicTokens -------------------------------------------------------------------------------------------

    @Test
    void dynamicTokensAreDetectedOnlyOutsideStrings() {
        for (final String text : List.of("[]", "{}", "[\"NaN\",'-Infinity',\"a\\\"Infinity\"]", "{\"a\" : \"2025-01-01T12:01:02\"}", "[\"{[1]:2}\"]",
                "{'k': '\\' ]: and }:', \"quoted\\\"name\" : \"\\\"1:2\"}")) {
            assertFalse(StoredJson.hasDynamicTokens(text), text);
        }
        for (final String text : List.of("[NaN]", "[Infinity]", "[-Infinity]", "{\"a\":+Infinity}", "{k:1}", "[{1.00 :7}]",
                "{\"outer\":{\"v\":\"x\", [2] \t: 4}}", "{{\"t\":2}:9}")) {
            assertTrue(StoredJson.hasDynamicTokens(text), text);
        }
        // A scalar stored as text need not be valid JSON even if its first character is a brace.
        final String literal = "{\"text\":\"x";
        assertEquals(literal, TypedJson.readStored(literal, Type.of(String.class)));
    }

    @Test
    void hasDynamicTokensIgnoresPlainApostrophesAndSubstringNaN() {
        assertFalse(StoredJson.hasDynamicTokens("It's NaN"));
        assertFalse(StoredJson.hasDynamicTokens("NaNcy"));
        assertFalse(StoredJson.hasDynamicTokens("It is NaN"));
        assertFalse(StoredJson.hasDynamicTokens("InfinityPool"));
        assertFalse(StoredJson.hasDynamicTokens("{\"text\":\"unclosed"));
        assertFalse(StoredJson.hasDynamicTokens("{\"text\":\"NaN\\"));
        assertFalse(StoredJson.hasDynamicTokens("[- Infinity]"));
        assertTrue(StoredJson.hasDynamicTokens("[NaN]"));
        assertTrue(StoredJson.hasDynamicTokens("[1,NaN]"));
        assertTrue(StoredJson.hasDynamicTokens("{NaN}"));
        assertTrue(StoredJson.hasDynamicTokens("[NaN ]"));
        assertTrue(StoredJson.hasDynamicTokens("[NaN,1]"));
        assertTrue(StoredJson.hasDynamicTokens("{NaN:1}"));
        assertTrue(StoredJson.hasDynamicTokens("[-Infinity]"));
        assertTrue(StoredJson.hasDynamicTokens("{a:NaN}"));
        assertTrue(StoredJson.hasDynamicTokens("NaN"));
        assertTrue(StoredJson.hasDynamicTokens("-Infinity"));
    }

    // ---- longValueExact ---------------------------------------------------------------------------------------------

    @Test
    void decimalTokensHaveAnExactSignedLongValueIndependentOfTheirPosition() {
        final String text = "[0,.0,+15,-3,0027,42.000,1e3,-2E+7,10e-1,-0.00,1.0000000000000000000,"
                + "9223372036854775807,-9223372036854775808,9223372036854775807.00,-9.223372036854775808E18]";
        final long[] expected = { 0, 0, 15, -3, 27, 42, 1000, -20_000_000, 1, 0, 1, Long.MAX_VALUE, Long.MIN_VALUE, Long.MAX_VALUE, Long.MIN_VALUE };
        final StoredJson values = StoredJson.parse(text);
        assertEquals(expected.length, values.size());
        for (int i = 0; i < expected.length; i++) {
            assertEquals(expected[i], values.get(i).longValueExact(), values.get(i).source());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "null", "false", "NaN", "-Infinity", "0x10", "1L", "1e", "1..0", "--1", "a", "{n:1}", "[1]", "'1'", "\"12\"", "\\u0031" })
    void signedLongReaderRejectsNonNumericTokens(final String input) {
        final StoredJson token = StoredJson.parse(input);
        assertThrows(NumberFormatException.class, token::longValueExact);
    }

    @ParameterizedTest
    @ValueSource(strings = { "1.25", "-0.5", "1.00000000000000001", "1E-900", "9223372036854775808", "-9223372036854775809", "1.0E20" })
    void signedLongReaderRejectsFractionsAndOverflow(final String input) {
        final StoredJson token = StoredJson.parse(input);
        assertThrows(ArithmeticException.class, token::longValueExact);
    }

    // ---- scalar / storedScalar / isSmallInteger ---------------------------------------------------------------------

    @Test
    void smallIntegersReadInPlaceLikeTheGeneralInference() {
        for (final String text : List.of("0", "5", "-5", "2147483647", "-2147483648", "999999999999999999", "-999999999999999999")) {
            final StoredJson token = StoredJson.parse(text);
            assertTrue(token.isSmallInteger(), text);
            final Object expected = Numbers.createNumber(text);
            assertEquals(expected, token.scalar(), text);
            assertEquals(expected, token.storedScalar(false), text);
            assertEquals(expected, token.storedScalar(true), text);
            assertEquals(((Number) expected).longValue(), token.smallIntegerValue(), text);
        }
        assertEquals(2147483648L, StoredJson.parse("2147483648").scalar());
        assertEquals(Integer.MIN_VALUE, StoredJson.parse("-2147483648").scalar());

        // Leading zeros are decimal in JSON, unlike createNumber. Signed zero, a plus sign, 19 digits,
        // fractions, suffixes and quoted text are not small integers and keep their existing readings.
        for (final String text : List.of("-0", "00", "020", "+5", "1000000000000000000", "1.0", "1e3", "5L", "\"5\"", "'5'", "[5]", "{}", "null", "-")) {
            assertFalse(StoredJson.parse(text).isSmallInteger(), text);
        }
        assertEquals(20, StoredJson.parse("020").scalar());
        assertEquals(0.5d, StoredJson.parse("00.5").scalar());
        assertEquals(0.0d, StoredJson.parse("00E1").scalar());
        assertEquals(0.0d, StoredJson.parse("00e1").scalar());
        assertEquals(0, StoredJson.parse("-0").scalar());
        assertEquals(1000000000000000000L, StoredJson.parse("1000000000000000000").scalar());
        assertEquals("5", StoredJson.parse("\"5\"").scalar());
    }

    @Test
    void numericInferenceDistinguishesBareAndQuotedValues() {
        final var type = Type.of("List<Object>");
        final String text = "[1,\"1\",1.00,\"1.00\",true,\"true\",false,null,\"null\",-0.0,1.5L,020]";
        final List<?> values = (List<?>) TypedJson.readExact(text, type);
        assertEquals(Arrays.asList(1, "1", new BigDecimal("1.00"), "1.00", true, "true", false, null, "null", -0.0d, 1.5d, 20), values);
        assertEquals(Map.of("n", "1.00"), TypedJson.readStored("{\"n\":\"1.00\"}", Type.of("Map<Object,Object>")));
    }

    @Test
    void quotedTextInObjectPropertiesIsNeverParsedTwice() {
        for (final String value : List.of("[hello", "{", "  {malformed", "[not valid json]", "[1,2]", "{}", "1", "true", "null", "")) {
            final TextFields expected = new TextFields(1, value, Optional.of(value));
            final Type<?> type = Type.of(TextFields.class);
            final String json = N.stringOf(expected);
            assertEquals(expected, TypedJson.readStored(json, type));
            assertEquals(expected, TypedJson.readExact(json, type));
            assertEquals(expected, TypedJson.read(json, type));
        }
    }

    @Test
    void walkingAnIndexedSubtreeDoesNotTurnAnObjectIntoASingleArrayElement() {
        for (final String field : List.of("names", "entries")) {
            final String text = "{\"basis\":1,\"" + field + "\":{\"key\":1}}";
            assertThrows(ParsingException.class, () -> TypedJson.readStored(text, Type.of(TypedArrays.class)));
        }
    }

    @Test
    void nestedMapKeysUseExactNumbersWhileTheValuesUseOrdinaryInference() {
        final String text = "[{\"outer\":{1.00:2.00,1.000:2.000,\"1.00\":3}}]";
        final var inner = Map.of(new BigDecimal("1.00"), 2.0d, new BigDecimal("1.000"), 2.0d, "1.00", 3);
        final var expected = List.of(Map.of("outer", inner));
        for (final String type : List.of("List<Object>", "List<Map<String,Object>>", "List<Map<Object,Object>>", "List<java.io.Serializable>")) {
            assertEquals(expected, TypedJson.readStored(text, Type.of(type)), type);
        }
    }

    public record TypedArrays(Number basis, String[] names, List<Object> entries) {
    }

    public record TextFields(Number amount, Object raw, Optional<Object> wrapped) {
    }

    public record Amount(Number amount) {
    }
}
