package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.util.Arrays;
import java.util.List;
import java.util.TimeZone;
import java.util.regex.Pattern;

import org.bson.BsonBinary;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.BsonJavaScript;
import org.bson.BsonRegularExpression;
import org.bson.BsonString;
import org.bson.BsonSymbol;
import org.bson.BsonTimestamp;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.types.BSONTimestamp;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.Decimal128;
import org.bson.types.Symbol;
import org.junit.jupiter.api.Test;

import com.mongodb.client.MongoIterable;

class MongoBsonScalarRowsTest {
    private static <T> List<T> read(final Class<T> target, final Object... rows) {
        @SuppressWarnings("unchecked")
        final MongoIterable<Object> source = mock(MongoIterable.class);
        MongoIterableStubs.stubRows(source, Arrays.asList(rows));
        return MongoDBBase.toList(source, target);
    }

    @Test
    void aMissingProjectionNameFailsWhenTheFirstDocumentArrives() {
        final var mapper = MongoCollectionSupport.scalarMapper(null, String.class);
        assertNull(mapper.apply(null));
        assertThrows(IllegalArgumentException.class, () -> mapper.apply(new Document("value", "x")));
    }

    @Test
    void multipleColumnsAcceptPositionalRowsButRejectAnActualScalar() {
        final var names = List.of("a", "b");
        final var result = MongoDBBase.extractData(names, Arrays.asList(null, List.of("x", "y")), Code.class);
        assertEquals(Arrays.asList(null, "x"), result.getColumn("a"));
        assertEquals(Arrays.asList(null, "y"), result.getColumn("b"));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(names, Arrays.asList(null, new Code("x")), Code.class));
    }

    @Test
    void readsTheDriversRegexFlagsAndTimestampComponents() {
        final var patterns = read(Pattern.class, null, new BsonRegularExpression("abc", "im"));
        assertEquals(2, patterns.size());
        assertEquals("abc", patterns.getLast().pattern());
        assertEquals(Pattern.CASE_INSENSITIVE | Pattern.MULTILINE, patterns.getLast().flags());
        assertEquals(List.of(new BSONTimestamp(12, 7)), read(BSONTimestamp.class, new BsonTimestamp(12, 7)));
    }

    @Test
    void readsNumericBsonValuesUsingTheDecimalConversion() {
        assertEquals(List.of(new Decimal128(5), new Decimal128(9007199254740993L), Decimal128.parse("1.200")),
                read(Decimal128.class, new BsonInt32(5), new BsonInt64(9007199254740993L), new BsonString("1.200")));
        assertThrows(IllegalArgumentException.class, () -> read(Decimal128.class, new BsonString("invalid")));
    }

    @Test
    void standaloneAndProjectedValuesShareNumericChecksAndRejectUnrelatedBsonKinds() {
        final var integer = new BsonInt32(42);
        final var longer = new BsonInt64(42);
        assertEquals(List.of(longer, longer), read(BsonInt64.class, integer, longer));
        assertEquals(List.of(longer, longer), read(BsonInt64.class, longer, integer));
        assertThrows(ArithmeticException.class, () -> read(BsonInt32.class, integer, new BsonInt64(Long.MAX_VALUE)));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(integer, BsonString.class));

        for (final var value : List.of(new BsonBinary(new byte[] { 5 }), new BsonRegularExpression("x"), new BsonString("42"))) {
            // Reflective bean conversion used to manufacture zero from an unrelated value with no "value" property.
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(value, BsonInt32.class));
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(new Document("n", value), BsonInt32.class));
            assertThrows(IllegalArgumentException.class, () -> read(BsonInt32.class, new BsonDocument("n", value)));
            assertThrows(IllegalArgumentException.class, () -> read(BsonInt32.class, integer, value));
        }
    }

    public static final class Script extends Code {
        private static final long serialVersionUID = 1L;

        public Script(final String code) {
            super(code);
        }
    }

    @Test
    void anAlreadyDecodedFirstRowMayBeFollowedByItsBsonFormAndViceVersa() {
        final var first = new Code("a");
        final var nativeRow = new BsonJavaScript("b");
        final var rows = read(Code.class, first, nativeRow);
        assertSame(first, rows.getFirst());
        assertEquals("b", rows.getLast().getCode());
        assertEquals(List.of("b", "a"), read(Script.class, nativeRow, first).stream().map(Code::getCode).toList());
        final var bson = read(BsonValue.class, nativeRow, first);
        assertSame(nativeRow, bson.getFirst());
        assertEquals(new BsonJavaScript("a"), bson.getLast());
        assertEquals(List.of(new BsonSymbol("sym")), read(BsonValue.class, new Symbol("sym")));
        assertEquals(List.of(new Symbol("sym")), read(Symbol.class, new BsonSymbol("sym")));
        assertEquals(List.of(new BsonString("UTC")), read(BsonString.class, TimeZone.getTimeZone("UTC")));
    }

    @Test
    void preservesTheBinarySubtypeAndRejectsIncompatibleScalars() {
        final var binary = new BsonBinary((byte) 0x80, new byte[] { 1, 2 });
        assertEquals(new Binary(binary.getType(), binary.getData()), read(Binary.class, binary).getFirst());
        for (final Object value : List.of(new BsonString("x"), new BsonInt32(3), new Symbol("s"), new Code("f()"), binary)) {
            final var error = assertThrows(IllegalArgumentException.class, () -> read(String.class, "first", value));
            assertTrue(error.getMessage().startsWith("Cannot convert document"), error.getMessage());
        }
        assertThrows(IllegalArgumentException.class, () -> read(Integer.class, new BsonInt32(3)));
        assertThrows(IllegalArgumentException.class, () -> read(Code.class, new BsonString("f()")));
        final var bad = new Binary(binary.getData());
        final var error = assertThrows(IllegalArgumentException.class, () -> read(Code.class, new Code("first"), bad));
        assertTrue(error.getMessage().startsWith("Cannot convert document: " + bad), error.getMessage());
    }
}
