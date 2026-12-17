/*
 * Copyright (c) 2026, Haiyang Li.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.landawn.abacus.da;

import java.math.BigDecimal;

import com.landawn.abacus.annotation.Internal;
import com.landawn.abacus.util.Fraction;
import com.landawn.abacus.util.Numbers;

/** Inference for text stored in a property declared as the abstract {@link Number} type. */
@Internal
public final class NumberText {
    private NumberText() {
    }

    /**
     * Parses a numeric literal with the integral, radix and explicit suffix rules of {@link Numbers#createNumber(String)}.
     * An unsuffixed decimal becomes a {@link BigDecimal} when a double would lose significant digits.
     *
     * @param text the stored literal
     * @return the inferred number, or {@code null} for null or empty input
     * @throws NumberFormatException if the text is malformed
     * @throws ArithmeticException if the magnitude exceeds the supported range
     */
    public static Number parse(final String text) {
        // Plain integers dominate stored numbers. Numbers.createNumber returns an Integer when the value
        // fits and a Long otherwise; parse them directly. Other spellings keep the general inference.
        if (isPlainInteger(text)) {
            final long value = Long.parseLong(text);
            return (int) value == value ? (Number) (int) value : (Number) value;
        }
        // A short plain decimal such as 12.5 is the same Double that createNumber infers, and the check
        // below would keep it: up to 15 characters round-trip. Zero keeps its own signed handling.
        if (text != null && text.length() <= 15 && isPlainDecimal(text)) {
            final double value = Double.parseDouble(text);
            if (value != 0) {
                return value;
            }
        }

        // A double's shortest round-trip spelling has at most 17 significant digits.
        // Skip the lossy intermediate parse for longer decimals. Restrict the fast path to
        // plain decimal syntax so radix prefixes and explicit suffixes retain their meaning.
        if (text != null && text.length() > 18 && text.indexOf('.') >= 0 && decimalPrecision(text) > 17) {
            return new BigDecimal(text);
        }

        final Number inferred = Numbers.createNumber(text);
        if (inferred instanceof final Double value && value != 0 && Double.isFinite(value)) {
            // createNumber already keeps overflowing and underflowing decimals exact. Keep signed
            // zero and explicit floating-point suffixes, which express a choice of representation.
            // Up to 15 decimal digits round-trip through a normal double. Check subnormals
            // explicitly because even a short token may lie between two representable values.
            if (text.length() <= 15 && Math.abs(value) >= Double.MIN_NORMAL) {
                return value;
            }
            final char last = text.charAt(text.length() - 1);
            if (last == '.' || last >= '0' && last <= '9') {
                final BigDecimal exact = new BigDecimal(text);
                if (BigDecimal.valueOf(value).compareTo(exact) != 0) {
                    return exact;
                }
            }
        }
        return inferred;
    }

    /**
     * Reads the text written by a scalar number codec. In addition to {@link #parse(String)} literals,
     * this accepts a {@link Fraction} in numerator/denominator form and the Java floating-point
     * spellings {@code NaN}, {@code Infinity} and {@code -Infinity}. Use this only for stores
     * that can represent these values as text.
     *
     * @param text the stored value
     * @return an inferred number, or {@code null} for null or empty input
     * @throws NumberFormatException if the text is malformed
     * @throws ArithmeticException if the magnitude exceeds the supported range
     */
    public static Number parseStored(final String text) {
        return parseStored(text, true);
    }

    /**
     * Reads a stored map key or set member. A decimal whose scale would change under ordinary
     * double inference stays a {@link BigDecimal}, so {@code 1.0} and {@code 1.00} can remain
     * distinct. Explicit type suffixes retain their meaning and negative zero keeps its sign.
     *
     * @param text the stored literal
     * @return the inferred number, or {@code null} for null or empty input
     * @throws NumberFormatException if the text is malformed
     * @throws ArithmeticException if the magnitude exceeds the supported range
     */
    public static Number parseStoredKey(final String text) {
        return parseStoredKey(text, true);
    }

    static Number parseStoredKey(final String text, final boolean allowNonFinite) {
        final Number number = parseStored(text, allowNonFinite);
        if (number instanceof final Double value && Double.compare(value, -0.0d) != 0 && !value.toString().equals(text) && isDecimalLiteral(text)) {
            try {
                return new BigDecimal(text);
            } catch (final NumberFormatException overflow) {
                // Zero is exact even when its exponent exceeds BigDecimal's scale range.
                if (value != 0d) {
                    throw overflow;
                }
            }
        }
        return number;
    }

    static Number parseStored(final String text, final boolean allowNonFinite) {
        if (text != null) {
            // A Number property has no concrete type to choose the matching writer's inverse.
            // Recognize only the emitted special forms before ordinary numeric inference.
            if (allowNonFinite && isNonFiniteLiteral(text)) {
                return Double.valueOf(text);
            }
            if (text.indexOf('/') >= 0) {
                final Fraction fraction = fractionOfText(text);
                if (fraction != null) {
                    return fraction;
                }
            }
        }
        return parse(text);
    }

    /**
     * Identifies the exact non-finite spellings written by the Java floating-point codecs.
     *
     * @param text a stored token, possibly null
     * @return true for {@code NaN}, {@code Infinity} or {@code -Infinity}
     */
    public static boolean isNonFiniteLiteral(final String text) {
        return "NaN".equals(text) || "Infinity".equals(text) || "-Infinity".equals(text);
    }

    // Fraction.of also accepts mixed numbers and decimal text. Restrict inference to its stored integer terms.
    private static Fraction fractionOfText(final String text) {
        final int len = text.length();
        int i = len > 0 && text.charAt(0) == '-' ? 1 : 0;
        final int numeratorStart = i;

        while (i < len && isAsciiDigit(text.charAt(i))) {
            i++;
        }

        // At least one numerator digit, then '/', then at least one denominator digit.
        if (i == numeratorStart || i >= len - 1 || text.charAt(i) != '/') {
            return null;
        }

        for (int j = i + 1; j < len; j++) {
            if (!isAsciiDigit(text.charAt(j))) {
                return null;
            }
        }

        try {
            return Fraction.of(text);
        } catch (final ArithmeticException | NumberFormatException e) {
            // "1/0", or a term beyond the int range: not a Fraction's text, so keep the existing failure.
            return null;
        }
    }

    /**
     * Checks for a complete decimal literal with ASCII digits and optional sign and exponent.
     *
     * @param text the literal
     * @return whether this is a decimal number
     */
    public static boolean isDecimalLiteral(final String text) {
        return decimalPrecision(text) >= 0;
    }

    // Returns -1 for invalid decimal syntax. Count significant digits on the original
    // token so trimming trailing zeros does not allocate large temporary BigIntegers.
    private static int decimalPrecision(final String text) {
        final int len = text == null ? 0 : text.length();
        int i = len > 0 && (text.charAt(0) == '+' || text.charAt(0) == '-') ? 1 : 0;
        int first = i;
        while (i < len && isAsciiDigit(text.charAt(i))) {
            i++;
        }

        final int point = i;
        if (i < len && text.charAt(i) == '.') {
            i++;
            while (i < len && isAsciiDigit(text.charAt(i))) {
                i++;
            }
        }
        int end = i;
        if (first == point && end - point < 2) {
            return -1;
        }

        if (i < len && (text.charAt(i) == 'e' || text.charAt(i) == 'E')) {
            i++;
            if (i < len && (text.charAt(i) == '+' || text.charAt(i) == '-')) {
                i++;
            }
            final int exponentStart = i;
            while (i < len && isAsciiDigit(text.charAt(i))) {
                i++;
            }
            if (i == exponentStart) {
                return -1;
            }
        }

        if (i != len) {
            return -1;
        }

        while (first < end && (first == point || text.charAt(first) == '0')) {
            first++;
        }
        while (end > first && (end - 1 == point || text.charAt(end - 1) == '0')) {
            end--;
        }
        return end - first - (first < point && point < end ? 1 : 0);
    }

    // An optionally negative decimal integer of at most 18 digits, so it always fits in a long. Rejects a leading
    // zero, which createNumber reads as octal, and a plus sign. "0" and "-0" are both the Integer 0.
    private static boolean isPlainInteger(final String text) {
        final int len = text == null ? 0 : text.length();
        final int first = len > 0 && text.charAt(0) == '-' ? 1 : 0;
        final int digits = len - first;
        if (digits < 1 || digits > 18 || digits > 1 && text.charAt(first) == '0') {
            return false;
        }
        for (int i = first; i < len; i++) {
            if (!isAsciiDigit(text.charAt(i))) {
                return false;
            }
        }
        return true;
    }

    // An optionally negative integer part without a leading zero, a point and at least one fraction digit.
    private static boolean isPlainDecimal(final String text) {
        final int len = text.length();
        int i = len > 0 && text.charAt(0) == '-' ? 1 : 0;
        final int first = i;
        while (i < len && isAsciiDigit(text.charAt(i))) {
            i++;
        }
        if (i == first || i - first > 1 && text.charAt(first) == '0' || i >= len - 1 || text.charAt(i) != '.') {
            return false;
        }
        for (i++; i < len; i++) {
            if (!isAsciiDigit(text.charAt(i))) {
                return false;
            }
        }
        return true;
    }

    private static boolean isAsciiDigit(final char ch) {
        return ch >= '0' && ch <= '9';
    }
}
