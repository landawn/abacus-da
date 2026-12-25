package com.landawn.abacus.da;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.util.Fraction;
import com.landawn.abacus.util.Numbers;

class NumberTextTest {

    // ---- parse ------------------------------------------------------------------------------------------------------

    @Test
    void retainsIntegralInferenceAndExplicitTypes() {
        assertEquals(255, NumberText.parse("0xFF"));
        assertEquals(Integer.MAX_VALUE, NumberText.parse("2147483647"));
        assertEquals(2147483648L, NumberText.parse("2147483648"));
        assertEquals(5L, NumberText.parse("5L"));
        assertEquals(new BigInteger("9223372036854775808"), NumberText.parse("9223372036854775808"));
        assertEquals(0.125f, NumberText.parse("0.125f"));
        assertEquals(1d, NumberText.parse("1.000000000000000001D"));
    }

    @Test
    void infersDecimalPrecisionWithoutChangingSignedZeroOrOrdinaryDoubles() {
        assertEquals(0.1d, NumberText.parse("0.1"));
        assertEquals(1d, NumberText.parse("1."));
        assertEquals(-0.0d, NumberText.parse("-0.0"));
        assertEquals(new BigDecimal("1.000000000000000001"), NumberText.parse("1.000000000000000001"));
        assertEquals(new BigDecimal("1.000000000000000001E-20"), NumberText.parse("1.000000000000000001E-20"));
        assertEquals(new BigDecimal("1e400"), NumberText.parse("1e400"));
        assertEquals(new BigDecimal("1e-400"), NumberText.parse("1e-400"));
    }

    @Test
    void precisionThresholdIgnoresPaddingAndPreservesSubnormalDecimals() {
        assertEquals(1.25d, NumberText.parse("+000000000000001.2500000000000"));
        assertEquals(1d, NumberText.parse("100000000000000000.0e-17"));
        assertEquals(-0.0d, NumberText.parse("-0.00000000000000000000"));
        assertEquals(new BigDecimal("1e-323"), NumberText.parse("1e-323"));
        assertEquals(new BigDecimal("1.2e-323"), NumberText.parse("1.2e-323"));
        assertEquals(1.0d, NumberText.parse("1.00000000000000000001d"));
        assertEquals(new BigDecimal("123456789012345678.000"), NumberText.parse("123456789012345678.000"));
    }

    @Test
    void plainIntegersAndShortDecimalsMatchTheGeneralInference() {
        // These spellings skip Numbers.createNumber. Its Integer, Long or Double must be returned unchanged,
        // while neighboring spellings (leading zeros, signs, suffixes, 19 digits, zero) keep the general rules.
        for (final String text : List.of("0", "-0", "7", "-7", "2147483647", "-2147483648", "2147483648", "-2147483649", "999999999999999999",
                "-999999999999999999", "1000000000000000000", "-1000000000000000000", "9223372036854775807", "007", "010", "+5", "5L", "1.25", "-1.25", "12.50",
                "0.5", "-0.5", "0.000000000001", "123456789.12345", "-12345678.12345", "1.", "01.5", "+1.5", "1.5f", "1e3")) {
            assertEquals(Numbers.createNumber(text), NumberText.parse(text), text);
        }
        assertEquals(0, NumberText.parse("-0"));
        assertEquals(Long.MAX_VALUE, NumberText.parse("9223372036854775807"));
        assertEquals(-0.0d, NumberText.parse("-0.000"));
        assertEquals(0.0d, NumberText.parse("0.000"));
        assertThrows(NumberFormatException.class, () -> NumberText.parse("-"));
        assertThrows(NumberFormatException.class, () -> NumberText.parse("1.2.3"));
    }

    @Test
    void scientificDecimalsWithHighPrecisionStayExact() {
        assertEquals(new BigDecimal("1234567890123456789e-5"), NumberText.parse("1234567890123456789e-5"));
        assertEquals(new BigDecimal("1234567890123456789E-5"), NumberText.parse("1234567890123456789E-5"));
        assertEquals(1.5d, NumberText.parse("1.5"));
    }

    @Test
    void missingAndMalformedValuesStayDistinct() {
        assertNull(NumberText.parse(null));
        assertNull(NumberText.parse(""));
        assertThrows(NumberFormatException.class, () -> NumberText.parse("no number"));
        assertThrows(NumberFormatException.class, () -> NumberText.parse("1e"));
    }

    // ---- parseStored ------------------------------------------------------------------------------------------------

    @Test
    void storedScalarsRestoreFractionsAndNonFiniteNumbersWithoutChangingDecimalInference() {
        for (final Number number : new Number[] { Fraction.of(1, 3), Fraction.of(-2, 5), Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY,
                new BigDecimal("1.000000000000000001"), -0.0d, 23, Long.MAX_VALUE }) {
            assertEquals(number, NumberText.parseStored(number.toString()));
        }
        assertNull(NumberText.parseStored(null));
        assertNull(NumberText.parseStored(""));
        assertThrows(NumberFormatException.class, () -> NumberText.parse("Infinity"));
    }

    @ParameterizedTest
    @ValueSource(strings = { "1/0", "-/2", "/3", "1/", "2/3x", "2/-3", "1 2/3", "3/2147483648", "1/2/3", "nan" })
    void storedFractionsMustHaveTwoIntegerTermsAndANonzeroDenominator(final String invalid) {
        assertThrows(NumberFormatException.class, () -> NumberText.parseStored(invalid));
    }

    // ---- parseStoredKey ---------------------------------------------------------------------------------------------

    @Test
    void keysPreserveScaleAndSignedZeroWhileOrdinaryValuesKeepTheirUsualTypes() {
        assertEquals(new BigDecimal("1.00"), NumberText.parseStoredKey("1.00"));
        assertEquals(new BigDecimal("0.000"), NumberText.parseStoredKey("0.000"));
        assertEquals(0d, NumberText.parseStoredKey("0E7848036955"));
        assertEquals(0d, NumberText.parseStoredKey("0E-7848036955"));
        assertEquals(1d, NumberText.parseStoredKey("1.0"));
        assertEquals(1d, NumberText.parseStored("1.00"));
        assertEquals(-0d, NumberText.parseStoredKey("-0.00"));
        assertEquals(0.125f, NumberText.parseStoredKey("0.125f"));
        assertEquals(1d, NumberText.parseStoredKey("1.00D"));
        assertEquals(Fraction.of(1, 3), NumberText.parseStoredKey("1/3"));
        assertEquals(Double.POSITIVE_INFINITY, NumberText.parseStoredKey("Infinity"));
        assertNull(NumberText.parseStoredKey(null));
        assertThrows(NumberFormatException.class, () -> NumberText.parseStoredKey("1.2.3"));
    }

    // ---- isDecimalLiteral -------------------------------------------------------------------------------------------

    @ParameterizedTest
    @ValueSource(strings = { "0", "-0", "123.", ".5", "+.05e+2", "1.e2", "-000.000E-1", "0.000001" })
    void decimalGrammarAcceptsCompleteDecimalLiterals(final String text) {
        assertTrue(NumberText.isDecimalLiteral(text));
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = { "-", ".", "-.", ".e1", "1e-", "0x1", "1.0d", "1.2.3", "2 ", "\u0661" })
    void decimalGrammarRejectsIncompleteOrNonDecimalLiterals(final String text) {
        assertFalse(NumberText.isDecimalLiteral(text));
    }
}
