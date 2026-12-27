/*
 * Copyright (C) 2015 HaiYang Li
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

package com.landawn.abacus.da;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

import com.landawn.abacus.annotation.Internal;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.Numbers;

/**
 * A short-lived view of one value in text stored by the Abacus codecs. An adapter may need
 * the numeric spelling, the JSON kind (an epoch or a quoted date) and repeated field names.
 * Parsing the entire subtree each time a bean is visited copies the innermost value once for
 * every ancestor. This reader indexes the boundaries once, then decodes leaves according to
 * the destination type. Keep these views local to the read so the original text can be released.
 *
 * <p>The supported syntax includes bare names, structured map keys, single quotes and
 * number suffixes. The Abacus parser handles escapes and unusual scalar spellings.</p>
 */
@Internal
public final class StoredJson {
    private final String input;
    private final int start;
    private final int end;
    private final String decoded;
    // Distinct identity sentinel for an unquoted escaped token that decoded to bare null (e.g., \nnull or \u006eull),
    // keeping decoded != null distinct from "no escape was decoded".
    private static final String DECODED_NULL = new String();

    // Object names and values alternate. Keeping names here preserves
    // the order of repeated properties, including aliases separated by another spelling.
    // The array has the exact size: the reader collects children on a shared stack, so no list grows per container.
    private final StoredJson[] items;

    // Only a repeated quoted name justifies keeping its decoded text with the token.
    private StoredJson(final StoredJson quoted) {
        input = quoted.input;
        start = quoted.start;
        end = quoted.end;
        items = null;
        decoded = quoted.text();
    }

    private StoredJson(final String input, final int start, final int end, final StoredJson[] items) {
        this.input = input;
        this.start = start;
        this.end = end;
        this.items = items;
        // Check escapes even when a property will later be ignored. The normal no-escape
        // case needs neither an extra string nor a parser call.
        if (items == null && input.indexOf('\\', start, end) >= 0) {
            final String parsed = parseScalar(String[].class);
            decoded = parsed == null ? DECODED_NULL : parsed;
        } else {
            decoded = null;
        }
    }

    /**
     * Indexes the complete stored value.
     *
     * @param text non-null source text containing a single value
     * @return the root value, excluding leading and trailing whitespace
     * @throws NullPointerException if {@code text} is null
     * @throws ParsingException for a malformed structure, an invalid escape or nesting beyond 256 containers
     */
    public static StoredJson parse(final String text) {
        final Reader reader = new Reader(Objects.requireNonNull(text, "text"));
        final StoredJson root = reader.read(0, false);
        reader.peek();
        if (reader.position != text.length()) {
            throw reader.malformed();
        }
        return root;
    }

    // A name can itself be a number, list or object even when the declared slot is
    // Object. The ordinary parser can merge such keys or turn an unquoted NaN into
    // text. Skip quoted strings so ordinary JSON can still use the bulk reader.
    static boolean hasDynamicTokens(final String text) {
        final boolean names = text.indexOf('{') >= 0 && text.indexOf(':') >= 0;
        final boolean extended = text.contains("NaN") || text.contains("Infinity");
        if (!names && !extended) {
            return false;
        }
        final int length = text.length();
        int position = 0;
        char previous = 0;
        char beforeSign = 0;
        while (position < length) {
            final char ch = text.charAt(position++);
            if (ch == '"' || ch == '\'') {
                // Never throw on plain text with apostrophes (e.g., "It's NaN") or malformed quotes.
                position = skipQuotedLenient(text, position, ch);
                if (position < 0) {
                    return false;
                }
            } else if (names && ch == ':' && previous != '"' && previous != '\'') {
                return true;
            } else if (extended) {
                final int tokenStart = position - 1;
                if (ch == 'N' && isDynamicTokenAt(text, tokenStart, "NaN", previous, beforeSign)
                        || ch == 'I' && isDynamicTokenAt(text, tokenStart, "Infinity", previous, beforeSign)) {
                    return true;
                }
            }
            if (ch > ' ') {
                beforeSign = previous;
                previous = ch;
            }
        }
        return false;
    }

    private static int skipQuotedLenient(final String text, int position, final char quote) {
        final int close = text.indexOf(quote, position);
        if (close >= 0 && text.indexOf('\\', position, close) < 0) {
            return close + 1;
        }
        final int length = text.length();
        while (position < length) {
            final char ch = text.charAt(position++);
            if (ch == quote) {
                return position;
            } else if (ch == '\\') {
                if (position == length) {
                    return -1;
                }
                position++;
            }
        }
        return -1;
    }

    private static boolean isDynamicTokenAt(final String text, final int start, final String token, final char previous, final char beforeSign) {
        final int end = start + token.length();
        if (!text.startsWith(token, start)) {
            return false;
        }
        // Require a structural JSON delimiter (or start of input) as the previous non-whitespace char so plain
        // prose like "It is NaN" is not misclassified as a dynamic JSON token.
        final boolean signed = (previous == '-' || previous == '+') && start > 0 && text.charAt(start - 1) == previous;
        final char delimiter = signed ? beforeSign : previous;
        if (delimiter != 0 && !isTokenDelimiterBefore(delimiter)) {
            return false;
        }
        return end == text.length() || isTokenBoundaryAfter(text.charAt(end));
    }

    private static boolean isTokenDelimiterBefore(final char ch) {
        return ch == ',' || ch == '[' || ch == '{' || ch == ':';
    }

    private static boolean isTokenBoundaryAfter(final char ch) {
        return ch <= ' ' || ch == ',' || ch == ']' || ch == '}' || ch == ':';
    }

    /**
     * Tests whether this value is a JSON array.
     *
     * @return {@code true} for an array, including an empty array
     */
    public boolean isArray() {
        return input.charAt(start) == '[';
    }

    /**
     * Tests whether this value is a JSON object.
     *
     * @return {@code true} for an object, including an empty object
     */
    public boolean isObject() {
        return input.charAt(start) == '{';
    }

    /**
     * Checks the delimiters before any text conversion.
     *
     * @return {@code true} for single- or double-quoted text, including the empty string
     */
    public boolean isQuoted() {
        final char ch = input.charAt(start);
        return ch == '"' || ch == '\'';
    }

    /**
     * Distinguishes a bare {@code null} from the text {@code "null"}.
     *
     * @return {@code true} only for the bare token
     */
    public boolean isNull() {
        // Most tokens fail on the length or first character before the region comparison.
        return decoded == DECODED_NULL || end - start == 4 && input.charAt(start) == 'n' && input.startsWith("null", start);
    }

    /**
     * Counts array elements or object fields in source order. Repeated names count separately.
     *
     * @return the number of elements or fields, or zero for a scalar
     */
    public int size() {
        return items == null ? 0 : isObject() ? items.length / 2 : items.length;
    }

    /**
     * Retrieves a field name without converting it to a Java map key.
     *
     * @param index zero-based field position in this object
     * @return the name at that position, possibly a structured value
     * @throws IllegalStateException if this value is not an object
     * @throws IndexOutOfBoundsException if this object has no such position
     */
    public StoredJson key(final int index) {
        if (!isObject()) {
            throw new IllegalStateException("Only an object has field names");
        }
        return items[2 * Objects.checkIndex(index, size())];
    }

    /**
     * Retrieves an array element or the value paired with {@link #key(int)} at the same position.
     * An omitted array element is represented by empty quoted text.
     *
     * @param index zero-based array or object position
     * @return the element or field value at that position
     * @throws IndexOutOfBoundsException if {@code index} is negative or at least {@link #size()}
     */
    public StoredJson get(final int index) {
        Objects.checkIndex(index, size());
        return items[isObject() ? 2 * index + 1 : index];
    }

    // The in-package container converter only iterates these values and never retains the list.
    List<StoredJson> elements() {
        return items == null ? null : Arrays.asList(items);
    }

    /**
     * Preserves the spelling used for key comparison and conversion diagnostics.
     *
     * @return the original fragment including quotes and escapes, or {@code "\"\""} for an omitted array element
     */
    public String source() {
        return input.substring(start, end);
    }

    /**
     * Removes quotes and decodes scalar escapes without inferring a numeric or boolean type.
     *
     * @return decoded text, {@code null} for a bare null, or the source fragment for an array or object
     */
    public String text() {
        if (isNull()) {
            return null;
        }
        if (decoded != null) {
            return decoded;
        }
        return isQuoted() ? input.substring(start + 1, end - 1) : source();
    }

    /**
     * Reads an unquoted decimal token as an exact signed 64-bit integer. Decimal points and
     * exponents are allowed when the value is a whole number, as in {@code 1.0} or {@code 1e3}.
     *
     * @return the exact value
     * @throws NumberFormatException if this is not a bare decimal number
     * @throws ArithmeticException if the value has a fractional part or is outside the signed 64-bit range
     */
    public long longValueExact() {
        if (items != null || isQuoted() || decoded != null) {
            throw new NumberFormatException("Expected an unquoted decimal number at offset " + start);
        }

        // Parse small integers directly in the source. A decimal with only
        // trailing zeroes fits the same path, including fixed-scale prices and counts.
        if (end - start < 19) {
            final char sign = input.charAt(start);
            final int first = sign == '+' || sign == '-' ? start + 1 : start;
            int limit = first;
            while (limit < end && Character.isDigit(input.charAt(limit))) {
                limit++;
            }
            int tail = limit;
            if (tail < end && input.charAt(tail) == '.') {
                tail++;
                while (tail < end && input.charAt(tail) == '0') {
                    tail++;
                }
            }
            if (tail == end && limit > first) {
                return Long.parseLong(input, start, limit, 10);
            }
        }

        return new BigDecimal(source()).longValueExact();
    }

    /**
     * Reads a scalar with JSON type inference. A quoted value stays a string even if
     * its contents look like a number, an array or a boolean.
     *
     * @return a number, boolean, text or null
     * @throws IllegalStateException for an array or object
     * @throws NumberFormatException if a bare number has an exponent beyond the supported range
     */
    public Object scalar() {
        return inferScalar(false, false);
    }

    /**
     * Reads a scalar written by an Abacus value codec. The writer emits non-finite numbers
     * without quotes, so {@code NaN} and {@code "NaN"} represent different values.
     *
     * @param preserveScale whether decimal scale matters to the identity of this value
     * @return a number, boolean, text or null
     * @throws IllegalStateException for an array or object
     * @throws NumberFormatException if a bare number has an exponent beyond the supported range
     */
    public Object storedScalar(final boolean preserveScale) {
        return inferScalar(true, preserveScale);
    }

    // Cell readers can preserve decimal key identity independently of the stored non-finite literals.
    Object inferScalar(final boolean stored, final boolean preserveScale) {
        if (items != null) {
            throw new IllegalStateException("A JSON container is not a scalar");
        }
        if (isNull() || isQuoted()) {
            return text();
        }
        // Most stored numbers are short integers. Numbers.createNumber returns the same Integer
        // or Long for them, so read the digits in place without a substring or a second scan.
        if (isSmallInteger()) {
            final long value = smallIntegerValue();
            return (int) value == value ? (Object) (int) value : (Object) value;
        }

        final String token = text();
        if ("true".equals(token) || "false".equals(token)) {
            return Boolean.valueOf(token);
        }
        if (stored && NumberText.isNonFiniteLiteral(token)) {
            return Double.valueOf(token);
        }

        // Numbers.createNumber treats 020 as octal, whereas JSON treats it as decimal.
        // Preserve the JSON reader's handling of leading zeros and explicit type suffixes.
        final int first = token.startsWith("-") || token.startsWith("+") ? 1 : 0;
        if (decoded != null || !NumberText.isDecimalLiteral(token) || token.length() > first + 1 && token.charAt(first) == '0'
                && Character.isDigit(token.charAt(first + 1)) && token.indexOf('.') < 0 && token.indexOf('E') < 0 && token.indexOf('e') < 0) {
            return parseScalar(Object[].class);
        }
        return preserveScale ? NumberText.parseStoredKey(token) : Numbers.createNumber(token);
    }

    /**
     * Tests for a bare decimal integer of at most 18 digits with an optional minus sign. A leading zero
     * before other digits (as in {@code 007}), a plus sign or {@code -0} is excluded: the codecs give those
     * spellings their own meanings. The single digit {@code 0} is included.
     * Such a token always fits in a {@code long}, and its value is {@link #smallIntegerValue()}.
     *
     * @return whether this token is a plain JSON integer that can be read without a substring
     */
    boolean isSmallInteger() {
        if (items != null || decoded != null) {
            return false;
        }
        final int first = input.charAt(start) == '-' ? start + 1 : start;
        final int digits = end - first;
        if (digits < 1 || digits > 18 || input.charAt(first) == '0' && (digits > 1 || first > start)) {
            return false;
        }
        for (int i = first; i < end; i++) {
            final char ch = input.charAt(i);
            if (ch < '0' || ch > '9') {
                return false;
            }
        }
        return true;
    }

    // Callers check isSmallInteger first, so the digits cannot overflow.
    long smallIntegerValue() {
        return Long.parseLong(input, start, end, 10);
    }

    /**
     * Returns the same fragment as {@link #source()} for map collision diagnostics.
     *
     * @return the stored spelling, including quotes
     */
    @Override
    public String toString() {
        return source();
    }

    private <T> T parseScalar(final Class<T[]> type) {
        final T[] values = N.fromJson("[" + source() + "]", type);
        if (values.length != 1) {
            // For a bare escape that decodes to whitespace the parser sees an empty
            // array. There is no scalar to assign at this position.
            throw new ParsingException("Expected a scalar at offset " + start);
        }
        return values[0];
    }

    // A map first coalesces repeated wire names. Distinct spellings must survive until
    // the declared key conversion can check for collisions. Compare the original slices
    // so a child key need not copy a potentially large subtree just to enter a map.
    @Override
    public boolean equals(final Object obj) {
        return this == obj || obj instanceof final StoredJson other && end - start == other.end - other.start
                && input.regionMatches(start, other.input, other.start, end - start);
    }

    @Override
    public int hashCode() {
        int hash = 0;
        for (int i = start; i < end; i++) {
            hash = 31 * hash + input.charAt(i);
        }
        return hash;
    }

    private static final class Reader {
        private static final StoredJson EMPTY = new StoredJson("\"\"", 0, 2, null);
        private static final StoredJson[] NO_ITEMS = {};
        private final String input;
        private int position;
        // Pending children of every open container, innermost last. A token scan never needs one.
        private StoredJson[] stack;
        private int top;
        // A small per-document table avoids retaining names beyond this read.
        private StoredJson[] recentNames;

        Reader(final String input) {
            this.input = input;
        }

        StoredJson read(final int depth, final boolean key) {
            final char ch = peek();
            final int start = position;
            StoredJson[] items = null;
            if (ch == '"' || ch == '\'') {
                position++;
                quoted(ch);
                // Limit comparisons to names of at most 64 characters plus their
                // quotes. Small inputs rarely save the cost of the table itself.
                if (key && position - start <= 66 && input.length() >= 256) {
                    return quotedName(start);
                }
            } else if (ch == '{' || ch == '[') {
                // Match the writer's limit, counting containers used as object keys too.
                if (depth == 256) {
                    throw new ParsingException("JSON nesting depth exceeded 256");
                }
                position++;
                final boolean object = ch == '{';
                final char close = object ? '}' : ']';
                // Children of nested containers are complete, and popped, before the next sibling is pushed.
                final int base = top;
                if (!take(close)) {
                    do {
                        if (object) {
                            push(read(depth + 1, true));
                            expect(':');
                        }
                        // The Abacus parser treats omitted array entries as empty text.
                        final char next = peek();
                        push(!object && (next == ',' || next == ']') ? EMPTY : read(depth + 1, false));
                    } while (take(','));
                    expect(close);
                }
                items = top == base ? NO_ITEMS : Arrays.copyOfRange(stack, base, top);
                top = base;
            } else {
                while (position < input.length()) {
                    final char c = input.charAt(position);
                    if (c == ',' || c == '}' || c == ']' || c == ':' || c <= ' ') {
                        break;
                    }
                    if (c == '[' || c == '{' || c == '"' || c == '\'') {
                        throw malformed();
                    }
                    if (c == '\\') {
                        position++;
                        if (position == input.length()) {
                            throw malformed();
                        }
                    }
                    position++;
                }
                if (position == start) {
                    throw malformed();
                }
            }
            return new StoredJson(input, start, position, items);
        }

        private StoredJson quotedName(final int start) {
            if (recentNames == null) {
                recentNames = new StoredJson[16];
            }

            // Length and the outer characters only select a slot. Verify the full
            // wire spelling, including quotes and escapes, before reusing a name.
            final int length = position - start;
            final int slot = ((length * 31 + input.charAt(start + 1)) * 31 + input.charAt(position - 2)) & (recentNames.length - 1);
            final StoredJson previous = recentNames[slot];
            if (previous == null || previous.end - previous.start != length || !input.regionMatches(start, input, previous.start, length)) {
                recentNames[slot] = new StoredJson(input, start, position, null);
            } else if (previous.decoded == null) {
                recentNames[slot] = new StoredJson(previous);
            }
            return recentNames[slot];
        }

        private void push(final StoredJson item) {
            if (stack == null) {
                stack = new StoredJson[16];
            } else if (top == stack.length) {
                stack = Arrays.copyOf(stack, top * 2);
            }
            stack[top++] = item;
        }

        private void quoted(final char quote) {
            // Usually the closing quote follows with no escape in between. Both searches are vectorized.
            final int close = input.indexOf(quote, position);
            if (close >= 0 && input.indexOf('\\', position, close) < 0) {
                position = close + 1;
                return;
            }
            while (position < input.length()) {
                final char ch = input.charAt(position++);
                if (ch == quote) {
                    return;
                } else if (ch == '\\') {
                    if (position == input.length()) {
                        throw malformed();
                    }
                    position++;
                }
            }
            throw malformed();
        }

        private char peek() {
            while (position < input.length() && input.charAt(position) <= ' ') {
                position++;
            }
            return position < input.length() ? input.charAt(position) : 0;
        }

        private boolean take(final char ch) {
            if (peek() != ch) {
                return false;
            }
            position++;
            return true;
        }

        private void expect(final char ch) {
            if (!take(ch)) {
                throw malformed();
            }
        }

        private ParsingException malformed() {
            return new ParsingException("Malformed stored JSON at offset " + position);
        }
    }
}
