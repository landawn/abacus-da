package com.landawn.abacus.da.gcp;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ArrayBlockingQueue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.landawn.abacus.annotation.JsonXmlConfig;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.util.N;

public class BigQueryNumberMappingTest extends BigQueryExecutorTestSupport {
    private static final String LITERAL = "9007199254740993.12345678901234567890";
    private static final BigDecimal AMOUNT = new BigDecimal(LITERAL);

    @Test
    void bigNumericRetainsPrecisionForRowsPropertiesAndSingleValueQueries() throws Exception {
        final FieldList fields = FieldList.of(Field.of("amount", StandardSQLTypeName.BIGNUMERIC));
        final FieldValueList row = FieldValueList.of(List.of(verifyCell(LITERAL)), fields);
        fixBqStubResult(fields, row);

        assertEquals(AMOUNT, BigQueryExecutor.toEntity(fields, row, Amount.class).amount());
        assertEquals(Optional.of(AMOUNT), BigQueryExecutor.toEntity(fields, row, OptionalAmount.class).amount());
        assertEquals(List.of(AMOUNT), BigQueryExecutor.extractData(mockTableResult, Amount.class).getColumn("amount"));
        assertEquals(AMOUNT, BigQueryExecutor.toList(mockTableResult, Number.class).getFirst());
        assertArrayEquals(new Number[] { AMOUNT }, BigQueryExecutor.toList(mockTableResult, Number[].class).getFirst());
        assertEquals(AMOUNT, executor.queryForSingleValue(Number.class, "SELECT amount FROM t").get());
        assertEquals(AMOUNT, N.convert(row, Number.class));
        assertEquals(LITERAL, BigQueryExecutor.toMap(fields, row).get("amount"));
    }

    @ParameterizedTest(name = "REPEATED numeric elements wrapped in FieldValue = {0}")
    @ValueSource(booleans = { true, false })
    void repeatedNumbersUseTheSameRulesForArraysCollectionsAndWrappedElements(final boolean wrapped) {
        final FieldList fields = FieldList.of(fixBqRepeatedField("values", StandardSQLTypeName.BIGNUMERIC),
                fixBqRepeatedField("wrapped", StandardSQLTypeName.BIGNUMERIC), fixBqRepeatedField("array", StandardSQLTypeName.BIGNUMERIC));
        final FieldValue values = wrapped ? fixBqRepeated(verifyCell(LITERAL), verifyCell(null))
                : FieldValue.of(FieldValue.Attribute.REPEATED, Arrays.asList(LITERAL, null));
        final FieldValueList row = FieldValueList.of(List.of(values, values, values), fields);
        final Repeated result = BigQueryExecutor.toEntity(fields, row, Repeated.class);

        assertEquals(Arrays.asList(AMOUNT, null), result.values());
        assertEquals(List.of(Optional.of(AMOUNT), Optional.empty()), result.wrapped());
        assertArrayEquals(new Number[] { AMOUNT, null }, result.array());
    }

    @ParameterizedTest
    @EnumSource(value = StandardSQLTypeName.class, names = { "JSON", "STRING" })
    void jsonTextRetainsNumberPropertiesElementsAndKeys(final StandardSQLTypeName type) throws Exception {
        final FieldList fields = FieldList.of(Field.of("data", type));
        final String json = "{\"detail\":{\"amount\":" + LITERAL + "},\"values\":[" + LITERAL + "],\"keys\":{\"" + LITERAL + "\":\"first\"}}";
        final FieldValueList row = FieldValueList.of(List.of(verifyCell(json)), fields);
        final Portfolio expected = new Portfolio(new Amount(AMOUNT), List.of(Optional.of(AMOUNT)), Map.of(AMOUNT, "first"));
        fixBqStubResult(fields, row);

        assertEquals(expected, BigQueryExecutor.toEntity(fields, row, Envelope.class).data());
        assertEquals(List.of(expected), BigQueryExecutor.extractData(mockTableResult, Envelope.class).getColumn("data"));
        assertEquals(expected, executor.queryForSingleValue(Portfolio.class, "SELECT data FROM t").get());
        assertEquals(json, executor.queryForSingleValue(String.class, "SELECT data FROM t").get());
    }

    @Test
    void repeatedJsonBeanArraysAndListsPreserveNumericProperties() {
        final FieldList fields = FieldList.of(fixBqRepeatedField("values", StandardSQLTypeName.JSON), fixBqRepeatedField("array", StandardSQLTypeName.JSON));
        final FieldValue values = fixBqRepeated(verifyCell("{\"amount\":" + LITERAL + "}"));
        final FieldValueList row = FieldValueList.of(List.of(values, values), fields);
        final Amounts result = BigQueryExecutor.toEntity(fields, row, Amounts.class);

        assertEquals(List.of(new Amount(AMOUNT)), result.values());
        assertArrayEquals(new Amount[] { new Amount(AMOUNT) }, result.array());
    }

    @Test
    void structNumbersPreservePrecisionInMapsAndQueues() {
        final Field amount = Field.of("amount", StandardSQLTypeName.BIGNUMERIC);
        final FieldList fields = FieldList.of(Field.of("values", StandardSQLTypeName.STRUCT, amount), Field.of("queue", StandardSQLTypeName.STRUCT, amount));
        final FieldValue record = fixBqRecord(verifyCell(LITERAL));
        final Structured result = BigQueryExecutor.toEntity(fields, FieldValueList.of(List.of(record, record), fields), Structured.class);

        assertEquals(Map.of("amount", AMOUNT), result.values());
        assertEquals(List.of(AMOUNT), List.copyOf(result.queue()));
    }

    @Test
    void jsonAndStructKeysThatConvertToTheSameNumberCannotOverwriteOneAnother() {
        final FieldList jsonFields = FieldList.of(Field.of("data", StandardSQLTypeName.JSON));
        final FieldValueList jsonRow = FieldValueList.of(List.of(verifyCell("{\"1\":\"a\",\"01\":\"b\"}")), jsonFields);
        final FieldList structFields = FieldList
                .of(Field.of("data", StandardSQLTypeName.STRUCT, Field.of("1", StandardSQLTypeName.STRING), Field.of("01", StandardSQLTypeName.STRING)));
        final FieldValueList structRow = FieldValueList.of(List.of(fixBqRecord(verifyCell("a"), verifyCell("b"))), structFields);

        for (final Class<?> target : List.of(IntegralKeys.class, NumberKeys.class)) {
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(jsonFields, jsonRow, target));
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(structFields, structRow, target));
        }
    }

    @Test
    void groupedNumbersUseTheFieldFormatOrTheDottedLeafOwnersClassFormat() {
        final String grouped = "9,007,199,254,740,993.12";
        final BigDecimal expected = new BigDecimal("9007199254740993.12");
        final FieldList fields = FieldList.of(Field.of("detail.amount", StandardSQLTypeName.STRING), Field.of("wrapped", StandardSQLTypeName.STRING));
        final FieldValueList row = FieldValueList.of(List.of(verifyCell(grouped), verifyCell(grouped)), fields);
        final Formatted result = BigQueryExecutor.toEntity(fields, row, Formatted.class);

        assertEquals(expected, result.detail().getAmount());
        assertEquals(Optional.of(expected), result.wrapped());
    }

    public record Amount(Number amount) {
    }

    public record OptionalAmount(Optional<Number> amount) {
    }

    public record Amounts(List<Amount> values, Amount[] array) {
    }

    public record Repeated(List<Number> values, List<Optional<Number>> wrapped, Number[] array) {
    }

    public record Portfolio(Amount detail, List<Optional<Number>> values, Map<Number, String> keys) {
    }

    public record Envelope(Portfolio data) {
    }

    public record Structured(Map<String, Number> values, ArrayBlockingQueue<Number> queue) {
    }

    public record IntegralKeys(Map<Long, String> data) {
    }

    public record NumberKeys(Map<Number, String> data) {
    }

    public record Formatted(Price detail, @JsonXmlField(numberFormat = "#,##0.00") Optional<Number> wrapped) {
    }

    @JsonXmlConfig(numberFormat = "#,##0.00")
    public static class Price {
        private Number amount;

        public Number getAmount() {
            return amount;
        }

        public void setAmount(final Number amount) {
            this.amount = amount;
        }
    }
}
