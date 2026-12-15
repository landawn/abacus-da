package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.io.Serializable;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import org.bson.BsonArray;
import org.bson.BsonBinary;
import org.bson.BsonDocument;
import org.bson.BsonDocumentReader;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.Document;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.configuration.CodecConfigurationException;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.CodeWithScope;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.bson.types.Symbol;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.util.Dataset;
import com.mongodb.BasicDBObject;
import com.mongodb.MongoClientSettings;
import com.mongodb.ServerAddress;
import com.mongodb.ServerCursor;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.MongoIterable;

/**
 * Regression tests for {@link MongoDBBase}: a {@code null} first cell of a single-cell or BSON value row type in
 * {@code extractData}, Binary/Code/CodeWithScope/Symbol properties, elements and record components holding a value of another
 * class, sorted and map row classes that bind their element or value type, the cached constructors of user Binary/Code/Symbol
 * subclasses, the GeneralCodec null-class check, a non-leading {@code '$'} in a group field path, Decimal128 empty text, and the
 * cursor-releasing close handler of {@code stream(cursor)}.
 */
@SuppressWarnings({ "serial", "rawtypes", "unchecked" })
public class MongoDBBaseFix11Test {

    // ---------------------------------------------------------------- fixtures

    public static class LongSet extends TreeSet<Long> {
    }

    public static class LongSkipSet extends ConcurrentSkipListSet<Long> {
    }

    public static class LongQueue extends PriorityQueue<Long> {
    }

    public static class LongMap extends LinkedHashMap<String, Long> {
    }

    @Entity
    public static class EntityLongMap extends LinkedHashMap<String, Long> {
    }

    public static class BsonValueBean {
        private Binary b;
        private Code c;
        private CodeWithScope w;
        private Symbol s;
        private List<Code> codes;
        private List<Binary> binaries;

        public Binary getB() {
            return b;
        }

        public void setB(final Binary b) {
            this.b = b;
        }

        public Code getC() {
            return c;
        }

        public void setC(final Code c) {
            this.c = c;
        }

        public CodeWithScope getW() {
            return w;
        }

        public void setW(final CodeWithScope w) {
            this.w = w;
        }

        public Symbol getS() {
            return s;
        }

        public void setS(final Symbol s) {
            this.s = s;
        }

        public List<Code> getCodes() {
            return codes;
        }

        public void setCodes(final List<Code> codes) {
            this.codes = codes;
        }

        public List<Binary> getBinaries() {
            return binaries;
        }

        public void setBinaries(final List<Binary> binaries) {
            this.binaries = binaries;
        }
    }

    public static class Outer {
        private BsonValueBean inner;

        public BsonValueBean getInner() {
            return inner;
        }

        public void setInner(final BsonValueBean inner) {
            this.inner = inner;
        }
    }

    public record CodeRecord(Code c, Binary b) {
    }

    public record LegacyRecord(Binary b, List<Binary> lb, Code c, Symbol s) {
    }

    /** Binary, Code, CodeWithScope and Symbol values in every container position. */
    public static class LegacyBean {
        private Binary b;
        private List<Binary> lb;
        private Binary[] ab;
        private Optional<Binary> ob;
        private Map<String, Binary> mb;
        private List<Code> lc;
        private List<CodeWithScope> lw;
        private List<Symbol> ls;

        public Binary getB() {
            return b;
        }

        public void setB(final Binary b) {
            this.b = b;
        }

        public List<Binary> getLb() {
            return lb;
        }

        public void setLb(final List<Binary> lb) {
            this.lb = lb;
        }

        public Binary[] getAb() {
            return ab;
        }

        public void setAb(final Binary[] ab) {
            this.ab = ab;
        }

        public Optional<Binary> getOb() {
            return ob;
        }

        public void setOb(final Optional<Binary> ob) {
            this.ob = ob;
        }

        public Map<String, Binary> getMb() {
            return mb;
        }

        public void setMb(final Map<String, Binary> mb) {
            this.mb = mb;
        }

        public List<Code> getLc() {
            return lc;
        }

        public void setLc(final List<Code> lc) {
            this.lc = lc;
        }

        public List<CodeWithScope> getLw() {
            return lw;
        }

        public void setLw(final List<CodeWithScope> lw) {
            this.lw = lw;
        }

        public List<Symbol> getLs() {
            return ls;
        }

        public void setLs(final List<Symbol> ls) {
            this.ls = ls;
        }
    }

    public static class DecimalBean {
        private Decimal128 d;
        private Optional<Decimal128> od;
        private List<Decimal128> ld;

        public Decimal128 getD() {
            return d;
        }

        public void setD(final Decimal128 d) {
            this.d = d;
        }

        public Optional<Decimal128> getOd() {
            return od;
        }

        public void setOd(final Optional<Decimal128> od) {
            this.od = od;
        }

        public List<Decimal128> getLd() {
            return ld;
        }

        public void setLd(final List<Decimal128> ld) {
            this.ld = ld;
        }
    }

    public static class MyBinary extends Binary {
        public MyBinary(final byte[] data) {
            super(data);
        }
    }

    public static class MyTypedBinary extends Binary {
        public MyTypedBinary(final byte type, final byte[] data) {
            super(type, data);
        }
    }

    public static class MyCode extends Code {
        public MyCode(final String code) {
            super(code);
        }
    }

    public static class MySymbol extends Symbol {
        public MySymbol(final String symbol) {
            super(symbol);
        }
    }

    public static class MyCodeWithScope extends CodeWithScope {
        public MyCodeWithScope(final String code, final Document scope) {
            super(code, scope);
        }
    }

    /** A cursor over documents that counts its {@code close()} calls into a shared counter. */
    private static final class CountingCursor implements MongoCursor<Document> {
        private final AtomicInteger closes;
        private final List<Document> rows;
        private int position;

        CountingCursor(final AtomicInteger closes, final List<Document> rows) {
            this.closes = closes;
            this.rows = rows;
        }

        @Override
        public void close() {
            closes.incrementAndGet();
        }

        @Override
        public boolean hasNext() {
            return position < rows.size();
        }

        @Override
        public Document next() {
            if (!hasNext()) {
                throw new java.util.NoSuchElementException();
            }

            return rows.get(position++);
        }

        @Override
        public int available() {
            return rows.size() - position;
        }

        @Override
        public Document tryNext() {
            return hasNext() ? next() : null;
        }

        @Override
        public ServerCursor getServerCursor() {
            return null;
        }

        @Override
        public ServerAddress getServerAddress() {
            return null;
        }
    }

    private static List<List<Object>> rowsOf(final Dataset ds) {
        final List<List<Object>> rows = new ArrayList<>();

        for (int i = 0; i < ds.size(); i++) {
            final List<Object> row = new ArrayList<>();

            for (int j = 0; j < ds.columnCount(); j++) {
                row.add(ds.get(i, j));
            }

            rows.add(row);
        }

        return rows;
    }

    private static List<Object> row(final Object... values) {
        return Arrays.asList(values);
    }

    // ---------------------------------------------------------------- extractData: a null first cell

    /**
     * Without selectPropNames, a first Document row whose single field is null fills the one column with a null cell for an
     * Object, Serializable or Iterable row type, whatever the row order (it was rejected with "Column name list cannot be obtained
     * from row list because its first element is null" while the reverse order was read).
     */
    @Test
    public void extractData_nullFirstCell_singleCellRowTypes() {
        final Document nullA = new Document("a", null);
        final Document oneA = new Document("a", 1);
        final Document listA = new Document("a", new ArrayList<>(List.of(1, 2)));

        for (final Class<?> rowType : List.of(Object.class, Serializable.class)) {
            final Dataset nullFirst = MongoDBBase.extractData(List.of(nullA, oneA), rowType);
            final Dataset nullLast = MongoDBBase.extractData(List.of(oneA, nullA), rowType);
            final Dataset single = MongoDBBase.extractData(List.of(nullA), rowType);

            assertAll(rowType.getSimpleName(), () -> assertEquals(List.of("a"), nullFirst.columnNames()),
                    () -> assertEquals(List.of(row((Object) null), row(1)), rowsOf(nullFirst)),
                    () -> assertEquals(List.of(row(1), row((Object) null)), rowsOf(nullLast)), () -> assertEquals(List.of("a"), single.columnNames()),
                    () -> assertEquals(List.of(row((Object) null)), rowsOf(single)));
        }

        final Dataset iterable = MongoDBBase.extractData(List.of(nullA, listA), Iterable.class);

        assertAll(() -> assertEquals(List.of("a"), iterable.columnNames()),
                () -> assertEquals(List.of(row((Object) null), row(List.of(1, 2))), rowsOf(iterable)));
    }

    /** The same for a BSON value row type, for Document and BasicDBObject rows, and through the MongoIterable overload. */
    @Test
    public void extractData_nullFirstCell_bsonValueRowTypes() {
        final Binary binary = new Binary(new byte[] { 1 });

        final Dataset documents = MongoDBBase.extractData(List.of(new Document("a", null), new Document("a", binary)), Binary.class);
        final Dataset basicDbObjects = MongoDBBase.extractData(List.of(new BasicDBObject("a", null), new BasicDBObject("a", binary)), Binary.class);
        final Dataset single = MongoDBBase.extractData(List.of(new Document("a", null)), Binary.class);
        final Dataset bsonString = MongoDBBase.extractData(List.of(new Document("a", null), new Document("a", "x")), BsonString.class);

        final MongoIterable<Document> iterable = mock(MongoIterable.class);
        MongoIterableStubs.stubRows(iterable, List.of(new Document("a", null), new Document("a", binary)));
        final Dataset fromIterable = MongoDBBase.extractData(iterable, Binary.class);

        assertAll(() -> assertEquals(List.of(row((Object) null), row(binary)), rowsOf(documents)),
                () -> assertEquals(List.of("a"), basicDbObjects.columnNames()),
                () -> assertEquals(List.of(row((Object) null), row(binary)), rowsOf(basicDbObjects)),
                () -> assertEquals(List.of(row((Object) null)), rowsOf(single)), () -> assertEquals(List.of("a"), bsonString.columnNames()),
                () -> assertNull(bsonString.get(0, 0)), () -> assertEquals(new BsonString("x"), bsonString.get(1, 0)),
                () -> assertEquals(List.of(row((Object) null), row(binary)), rowsOf(fromIterable)));
    }

    /**
     * A null cell is checked against the columns like any other value: a first row with more fields (also an _id) is still
     * rejected, and a null row is not turned into a cell. A scalar row type such as String keeps its rule (no column without
     * selectPropNames).
     */
    @Test
    public void extractData_nullFirstCell_boundaries() {
        final Document withId = new Document("_id", new ObjectId()).append("a", null);

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of(withId), Object.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of(new Document("a", null)), String.class)),
                () -> assertEquals(List.of(row((Object) null), row(1)),
                        rowsOf(MongoDBBase.extractData(List.of("a"), List.of(new Document("a", null), new Document("a", 1)), Object.class))),
                () -> assertEquals(List.of(row(1), row((Object) null)),
                        rowsOf(MongoDBBase.extractData(List.of("a"), Arrays.asList(new Document("a", 1), null), Object.class))));
    }

    // ---------------------------------------------------------------- Binary / Code / CodeWithScope / Symbol properties

    /**
     * A Binary, Code, CodeWithScope or Symbol property holding a value of another class is rejected with the
     * IllegalArgumentException of a single value or List element (it failed with a ParsingException "Can't parse: ...").
     */
    @Test
    public void toEntity_bsonValueProperty_mismatchedValue_isRejected() {
        for (final Document doc : List.of(new Document("b", "xy"), new Document("b", new ObjectId()), new Document("b", 5), new Document("c", "x"),
                new Document("c", "{}"), new Document("w", "x"), new Document("s", "x"))) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(doc, BsonValueBean.class),
                    doc.toString());
            assertTrue(e.getMessage().contains("it is stored as a BSON"), e.getMessage());
        }
    }

    /**
     * An embedded document that does not describe a Code is rejected for a property, a List element, a record component and a
     * nested bean's property (it silently became Code{code=null}).
     */
    @Test
    public void toEntity_bsonValueProperty_embeddedDocument_isRejected() {
        final Document x = new Document("x", 1);

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("c", x), BsonValueBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("codes", List.of(x)), BsonValueBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("c", x), CodeRecord.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("inner", new Document("c", x)), Outer.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("inner.c", "x"), Outer.class)));
    }

    /** Values of the class itself, a byte[] for a Binary, and the legacy documents of the class's own properties still convert. */
    @Test
    public void toEntity_bsonValueProperty_convertibleValues() {
        final Document scope = new Document("n", 1);
        final BsonValueBean fromBytes = MongoDBBase.toEntity(new Document("b", new byte[] { 1, 2 }), BsonValueBean.class);
        // the decoded form of the legacy document: an int32 type and the data as a Binary
        final BsonValueBean legacyBinary = MongoDBBase.toEntity(new Document("b", legacyBinaryDocument(0)), BsonValueBean.class);
        final BsonValueBean legacyCode = MongoDBBase.toEntity(new Document("c", new Document("code", "x")), BsonValueBean.class);
        final BsonValueBean legacyScope = MongoDBBase.toEntity(new Document("w", new Document("code", "y").append("scope", scope)), BsonValueBean.class);
        final BsonValueBean same = MongoDBBase.toEntity(new Document("c", new Code("z")).append("s", new Symbol("t")), BsonValueBean.class);
        final BsonValueBean elements = MongoDBBase.toEntity(new Document("codes", List.of(new Document("code", "e"))), BsonValueBean.class);
        final CodeRecord record = MongoDBBase.toEntity(new Document("c", new Code("r")).append("b", new byte[] { 4 }), CodeRecord.class);

        assertAll(() -> assertArrayEquals(new byte[] { 1, 2 }, fromBytes.getB().getData()),
                () -> assertArrayEquals(new byte[] { 3 }, legacyBinary.getB().getData()), () -> assertEquals(new Code("x"), legacyCode.getC()),
                () -> assertEquals(new CodeWithScope("y", scope), legacyScope.getW()), () -> assertEquals(new Code("z"), same.getC()),
                () -> assertEquals(new Symbol("t"), same.getS()), () -> assertEquals(List.of(new Code("e")), elements.getCodes()),
                () -> assertEquals(new Code("r"), record.c()), () -> assertArrayEquals(new byte[] { 4 }, record.b().getData()));
    }

    /** The legacy document of a Binary as a Document holds it once decoded: {type: int32, data: BinData}. */
    private static Document legacyBinaryDocument(final Object type) {
        return new Document("type", type).append("data", new Binary(new byte[] { 3 }));
    }

    private static Object decodeLegacyBean(final BsonDocument doc) {
        return new MongoDBBase.GeneralCodec<>(LegacyBean.class).decode(new BsonDocumentReader(doc), DecoderContext.builder().build());
    }

    /**
     * The decoded legacy document of a Binary ({type: 0, data: BinData}, also an int64 type, subtypes 4 and -128, data alone and
     * a BasicDBObject) is read in every position: property, List/array/Optional element, map value, record component and single
     * value; so are the {code}, {code, scope} and {symbol} documents as elements, and all of them through GeneralCodec.decode.
     */
    @Test
    public void legacyBsonValueDocuments_readInEveryPosition() {
        final Binary three = new Binary(new byte[] { 3 });

        for (final Map<String, Object> legacy : List.<Map<String, Object>> of(legacyBinaryDocument(0), legacyBinaryDocument(0L),
                new Document("data", new Binary(new byte[] { 3 })), new BasicDBObject("type", 0).append("data", new Binary(new byte[] { 3 })))) {
            final LegacyBean bean = MongoDBBase.toEntity(new Document("b", legacy).append("lb", List.of(legacy))
                    .append("ab", List.of(legacy))
                    .append("ob", legacy)
                    .append("mb", new Document("k", legacy)), LegacyBean.class);
            final LegacyRecord record = MongoDBBase.toEntity(new Document("b", legacy).append("lb", List.of(legacy)), LegacyRecord.class);

            assertAll(legacy.toString(), () -> assertEquals(three, bean.getB()), () -> assertEquals(List.of(three), bean.getLb()),
                    () -> assertArrayEquals(new Binary[] { three }, bean.getAb()), () -> assertEquals(Optional.of(three), bean.getOb()),
                    () -> assertEquals(Map.of("k", three), bean.getMb()), () -> assertEquals(three, record.b()),
                    () -> assertEquals(List.of(three), record.lb()), () -> assertEquals(three, MongoDBBase.readRow(new Document("a", legacy), Binary.class)),
                    () -> assertEquals(three, MongoDBBase.convertBsonValue(legacy, Binary.class)));
        }

        // the subtype byte, signed or unsigned (-128 and 128 are both 0x80), as GeneralCodec reads it
        for (final int subtype : new int[] { 4, -128, 128, 255 }) {
            final Binary expected = new Binary((byte) subtype, new byte[] { 3 });
            final LegacyBean bean = MongoDBBase.toEntity(new Document("lb", List.of(legacyBinaryDocument(subtype))).append("b", legacyBinaryDocument(subtype)),
                    LegacyBean.class);

            assertAll("subtype " + subtype, () -> assertEquals(List.of(expected), bean.getLb()), () -> assertEquals(expected, bean.getB()),
                    () -> assertEquals(expected, MongoDBBase.readRow(new Document("a", legacyBinaryDocument(subtype)), Binary.class)));
        }

        final Document scope = new Document("n", 1);
        final LegacyBean codes = MongoDBBase.toEntity(new Document("lc", List.of(new Document("code", "x"), new Document("code", "y").append("scope", scope)))
                .append("lw", List.of(new Document("code", "y").append("scope", scope)))
                .append("ls", List.of(new Document("symbol", "s"))), LegacyBean.class);
        final LegacyRecord codeRecord = MongoDBBase.toEntity(new Document("c", new Document("code", "x")).append("s", new Document("symbol", "s")),
                LegacyRecord.class);

        assertAll(() -> assertEquals(List.of(new Code("x"), new CodeWithScope("y", scope)), codes.getLc()),
                () -> assertEquals(List.of(new CodeWithScope("y", scope)), codes.getLw()), () -> assertEquals(List.of(new Symbol("s")), codes.getLs()),
                () -> assertEquals(new Code("x"), codeRecord.c()), () -> assertEquals(new Symbol("s"), codeRecord.s()));

        final BsonDocument legacyBson = new BsonDocument("type", new BsonInt32(0)).append("data", new BsonBinary(new byte[] { 3 }));
        final BsonDocument bsonScope = new BsonDocument("n", new BsonInt32(1));
        final LegacyBean decoded = (LegacyBean) decodeLegacyBean(new BsonDocument("b", legacyBson).append("lb", new BsonArray(List.of(legacyBson)))
                .append("ab", new BsonArray(List.of(legacyBson)))
                .append("ob", legacyBson)
                .append("mb", new BsonDocument("k", legacyBson))
                .append("lc", new BsonArray(List.of(new BsonDocument("code", new BsonString("x")))))
                .append("lw", new BsonArray(List.of(new BsonDocument("code", new BsonString("y")).append("scope", bsonScope))))
                .append("ls", new BsonArray(List.of(new BsonDocument("symbol", new BsonString("s"))))));

        assertAll(() -> assertEquals(three, decoded.getB()), () -> assertEquals(List.of(three), decoded.getLb()),
                () -> assertArrayEquals(new Binary[] { three }, decoded.getAb()), () -> assertEquals(Optional.of(three), decoded.getOb()),
                () -> assertEquals(Map.of("k", three), decoded.getMb()), () -> assertEquals(List.of(new Code("x")), decoded.getLc()),
                () -> assertEquals(List.of(new CodeWithScope("y", scope)), decoded.getLw()), () -> assertEquals(List.of(new Symbol("s")), decoded.getLs()));
    }

    /**
     * A non-empty embedded document holding none of the class's own property keys is rejected in every position ({x: 1} as a
     * Binary or Code, {symbol} as a Code, {code} as a Symbol); so is a Binary document without its data ({type: 0}, {},
     * {type: 0, data: null}) and one whose type is no binary subtype (outside -128..255).
     */
    @Test
    public void nonLegacyBsonValueDocuments_areRejected() {
        for (final Document doc : List.of(new Document("type", 0), new Document(), new Document("x", 1), new Document("type", 0).append("data", null))) {
            assertAll(doc.toString(), () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("b", doc), LegacyBean.class)),
                    () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("lb", List.of(doc)), LegacyBean.class)),
                    () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("b", doc), LegacyRecord.class)),
                    () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(new Document("a", doc), Binary.class)));
        }

        final Document x = new Document("x", 1);

        assertAll(
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("ls", List.of(new Document("code", "x"))), LegacyBean.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("s", new Document("code", "x")), LegacyRecord.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("lc", List.of(new Document("symbol", "x"))), LegacyBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("lw", List.of(x)), LegacyBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("w", x), BsonValueBean.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("lb", List.of(legacyBinaryDocument(300))), LegacyBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("b", legacyBinaryDocument(-129)), LegacyBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(new Document("a", legacyBinaryDocument(300)), Binary.class)),
                // data that is no binary data: a number, which bean mapping read as the bytes [5], and text, which fails to parse
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("lb", List.of(new Document("type", 0).append("data", 5))), LegacyBean.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("b", new Document("type", 0).append("data", 5)), LegacyBean.class)),
                () -> assertThrows(NumberFormatException.class,
                        () -> MongoDBBase.toEntity(new Document("lb", List.of(new Document("type", 0).append("data", "abc"))), LegacyBean.class)));
    }

    /**
     * Any other embedded document holding a key of the class is read as a bean of the class, in every position: the empty
     * document of a Code, Symbol or CodeWithScope as one of null state (as toDocument writes new Code(null) or new Symbol(null)),
     * {code: null}, {code, extra}, {code, scope: null}; and a Binary document with other keys or a null type.
     */
    @Test
    public void bsonValueDocumentsWithOwnKeys_readInEveryPosition() {
        final Document empty = MongoDBBase.toDocument(new Code(null));

        assertEquals(new Document(), empty, "toDocument writes the null state as {}");
        assertEquals(new Document(), MongoDBBase.toDocument(new Symbol(null)), "toDocument writes the null state as {}");

        final BsonValueBean props = MongoDBBase.toEntity(new Document("c", empty).append("s", new Document()).append("w", new Document()), BsonValueBean.class);
        final LegacyBean elements = MongoDBBase.toEntity(
                new Document("lc",
                        List.of(new Document(), new Document("code", null), new Document("code", "x").append("extra", 1),
                                new Document("code", "y").append("scope", null))).append("ls", List.of(new Document())).append("lw", List.of(new Document())),
                LegacyBean.class);
        final LegacyRecord record = MongoDBBase.toEntity(new Document("c", new Document()).append("s", new Document()), LegacyRecord.class);
        final BsonValueBean decodedProps = (BsonValueBean) new MongoDBBase.GeneralCodec<>(BsonValueBean.class).decode(
                new BsonDocumentReader(new BsonDocument("c", new BsonDocument()).append("s", new BsonDocument()).append("w", new BsonDocument())),
                DecoderContext.builder().build());
        final LegacyBean decodedElements = (LegacyBean) decodeLegacyBean(
                new BsonDocument("lc", new BsonArray(List.of(new BsonDocument()))).append("ls", new BsonArray(List.of(new BsonDocument())))
                        .append("lw", new BsonArray(List.of(new BsonDocument()))));

        assertAll(() -> assertNull(props.getC().getCode()), () -> assertNull(props.getS().getSymbol()), () -> assertNull(props.getW().getCode()),
                () -> assertNull(props.getW().getScope()), () -> assertNull(elements.getLc().get(0).getCode()),
                () -> assertNull(elements.getLc().get(1).getCode()), () -> assertEquals("x", elements.getLc().get(2).getCode()),
                () -> assertEquals("y", elements.getLc().get(3).getCode()), () -> assertNull(elements.getLs().get(0).getSymbol()),
                () -> assertNull(elements.getLw().get(0).getCode()), () -> assertNull(record.c().getCode()), () -> assertNull(record.s().getSymbol()),
                () -> assertNull(decodedProps.getC().getCode()), () -> assertNull(decodedProps.getS().getSymbol()),
                () -> assertNull(decodedProps.getW().getCode()), () -> assertNull(decodedElements.getLc().get(0).getCode()),
                () -> assertNull(decodedElements.getLs().get(0).getSymbol()), () -> assertNull(decodedElements.getLw().get(0).getCode()));

        final Binary three = new Binary(new byte[] { 3 });

        for (final Document legacy : List.of(legacyBinaryDocument(0).append("x", 1), new Document("data", new Binary(new byte[] { 3 })).append("x", 1),
                new Document("type", null).append("data", new Binary(new byte[] { 3 })))) {
            final LegacyBean bean = MongoDBBase.toEntity(
                    new Document("b", legacy).append("lb", List.of(legacy)).append("ob", legacy).append("mb", new Document("k", legacy)), LegacyBean.class);
            final LegacyRecord binaryRecord = MongoDBBase.toEntity(new Document("b", legacy).append("lb", List.of(legacy)), LegacyRecord.class);

            assertAll(legacy.toString(), () -> assertEquals(three, bean.getB()), () -> assertEquals(List.of(three), bean.getLb()),
                    () -> assertEquals(Optional.of(three), bean.getOb()), () -> assertEquals(Map.of("k", three), bean.getMb()),
                    () -> assertEquals(three, binaryRecord.b()), () -> assertEquals(List.of(three), binaryRecord.lb()),
                    () -> assertEquals(three, MongoDBBase.readRow(new Document("a", legacy), Binary.class)));
        }
    }

    /** A UUID stored for a Binary property fails with the documented CodecConfigurationException (not a ParsingException). */
    @Test
    public void toEntity_binaryProperty_uuid_codecConfigurationException() {
        assertThrows(CodecConfigurationException.class, () -> MongoDBBase.toEntity(new Document("b", UUID.randomUUID()), BsonValueBean.class));
        assertThrows(CodecConfigurationException.class, () -> MongoDBBase.readRow(new Document("b", UUID.randomUUID()), BsonValueBean.class));
    }

    // ---------------------------------------------------------------- sorted collection row classes

    /**
     * A sorted collection class that binds its element type receives values converted to it before they are added, so the
     * int32 and int64 values MongoDB mixes are accepted (they were rejected: "is not accepted by the row collection LongSet").
     */
    @Test
    public void readRow_sortedBoundCollection_mixedIntegralValues() {
        final Document mixed = new Document("a", 3).append("b", 2L).append("c", 1);

        final LongSet set = MongoDBBase.readRow(mixed, LongSet.class);
        final LongSkipSet skipSet = MongoDBBase.readRow(mixed, LongSkipSet.class);
        final LongQueue queue = MongoDBBase.readRow(mixed, LongQueue.class);

        assertAll(() -> assertEquals(List.of(1L, 2L, 3L), new ArrayList<>(set)), () -> assertEquals(List.of(1L, 2L, 3L), new ArrayList<>(skipSet)),
                () -> assertEquals(Long.valueOf(1L), queue.peek()), () -> assertEquals(3, queue.size()),
                () -> assertTrue(queue.stream().allMatch(Long.class::isInstance)));
    }

    /** The same through stream(cursor, cls); a value that cannot be converted fails with the conversion's NumberFormatException. */
    @Test
    public void stream_sortedBoundCollection_mixedIntegralValues() {
        final AtomicInteger closes = new AtomicInteger();
        final List<LongSet> rows;

        try (com.landawn.abacus.util.stream.Stream<LongSet> stream = MongoDBBase
                .stream(new CountingCursor(closes, List.of(new Document("a", 1).append("b", 2L))), LongSet.class)) {
            rows = stream.toList();
        }

        assertEquals(List.of(new TreeSet<>(List.of(1L, 2L))), rows.stream().map(TreeSet::new).collect(Collectors.toList()));
        assertThrows(NumberFormatException.class, () -> MongoDBBase.readRow(new Document("a", 1).append("b", "x"), LongSet.class));
    }

    // ---------------------------------------------------------------- map row classes in extractData

    /** extractData with a map class binding its value type converts the values, as readRow/toList/stream do (it kept Integers). */
    @Test
    public void extractData_boundMapRowType_convertsValues() {
        final List<Document> docs = List.of(new Document("a", 1).append("b", 2L), new Document("a", 3));

        for (final Class<?> rowType : List.of(LongMap.class, EntityLongMap.class)) {
            final Dataset all = MongoDBBase.extractData(docs, rowType);
            final Dataset selected = MongoDBBase.extractData(List.of("a"), docs, rowType);

            assertAll(rowType.getSimpleName(), () -> assertEquals(List.of("a", "b"), all.columnNames()),
                    () -> assertEquals(List.of(row(1L, 2L), row(3L, null)), rowsOf(all)), () -> assertEquals(List.of(row(1L), row(3L)), rowsOf(selected)));
        }

        final MongoIterable<Document> iterable = mock(MongoIterable.class);
        MongoIterableStubs.stubRows(iterable, docs);

        assertEquals(List.of(row(1L, 2L), row(3L, null)), rowsOf(MongoDBBase.extractData(iterable, LongMap.class)));
        assertThrows(NumberFormatException.class, () -> MongoDBBase.extractData(List.of(new Document("a", "x")), LongMap.class));
    }

    /**
     * With selectPropNames only the selected columns are converted: an unselected value that the bound value type cannot
     * hold does not fail the row, and is left as it is in the row map.
     */
    @Test
    public void extractData_boundMapRowType_convertsSelectedColumnsOnly() {
        final Document row = new Document("a", 1).append("b", "x");
        final Dataset selected = MongoDBBase.extractData(List.of("a"), List.of(row), LongMap.class);

        assertAll(() -> assertEquals(List.of("a"), selected.columnNames()), () -> assertEquals(List.of(row(1L)), rowsOf(selected)),
                () -> assertEquals("x", row.get("b")), () -> assertEquals(1, row.get("a")),
                () -> assertThrows(NumberFormatException.class, () -> MongoDBBase.extractData(List.of(row), LongMap.class)),
                () -> assertThrows(NumberFormatException.class, () -> MongoDBBase.extractData(List.of("b"), List.of(row), LongMap.class)));
    }

    /** A row needing no conversion, and an unbound map row type, keep the row's own map. */
    @Test
    public void extractData_boundMapRowType_unchangedRows() {
        final Dataset longs = MongoDBBase.extractData(List.of(new Document("a", 1L)), LongMap.class);
        final Dataset plain = MongoDBBase.extractData(List.of(new Document("a", 1)), LinkedHashMap.class);

        assertAll(() -> assertEquals(1L, (Object) longs.get(0, 0)), () -> assertInstanceOf(Integer.class, plain.get(0, 0)));
    }

    // ---------------------------------------------------------------- user Binary subclass constructors

    /**
     * A user Binary, Code, CodeWithScope or Symbol subclass is built by the constructor taking its superclass's state, now looked
     * up once per class: repeated conversions keep building equal instances of it, every candidate constructor shape is still
     * found, and a value that no constructor of the class can hold is still rejected. (The lookup cache itself has no
     * observable effect beyond this behaviour.)
     */
    @Test
    public void toBsonValueSubclass_buildsInstancesByTheCachedConstructors() {
        for (int i = 0; i < 3; i++) {
            final MyBinary generic = MongoDBBase.convertBsonValue(new byte[] { 7 }, MyBinary.class);
            final MyTypedBinary typed = MongoDBBase.convertBsonValue(new Binary((byte) 5, new byte[] { 8 }), MyTypedBinary.class);
            final MyCode code = MongoDBBase.convertBsonValue(new Code("c"), MyCode.class);
            final MySymbol symbol = MongoDBBase.convertBsonValue(new Symbol("s"), MySymbol.class);
            final MyCodeWithScope withScope = MongoDBBase.convertBsonValue(new CodeWithScope("w", new Document("n", 1)), MyCodeWithScope.class);

            assertAll("conversion " + i, () -> assertInstanceOf(MyBinary.class, generic), () -> assertArrayEquals(new byte[] { 7 }, generic.getData()),
                    () -> assertInstanceOf(MyTypedBinary.class, typed), () -> assertEquals(5, typed.getType()),
                    () -> assertArrayEquals(new byte[] { 8 }, typed.getData()), () -> assertEquals("c", code.getCode()),
                    () -> assertEquals("s", symbol.getSymbol()), () -> assertEquals(new Document("n", 1), withScope.getScope()),
                    () -> assertThrows(IllegalArgumentException.class,
                            () -> MongoDBBase.convertBsonValue(new Binary((byte) 5, new byte[] { 1 }), MyBinary.class)),
                    () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(new Code("c"), MyBinary.class)));
        }
    }

    // ---------------------------------------------------------------- GeneralCodec constructors

    /** Both GeneralCodec constructors reject a null class with an IllegalArgumentException naming it. */
    @Test
    public void generalCodec_nullClass_isRejected() {
        final IllegalArgumentException single = assertThrows(IllegalArgumentException.class, () -> new MongoDBBase.GeneralCodec<>((Class<Object>) null));
        final IllegalArgumentException withRegistry = assertThrows(IllegalArgumentException.class,
                () -> new MongoDBBase.GeneralCodec<>((Class<Object>) null, MongoClientSettings.getDefaultCodecRegistry()));

        assertAll(() -> assertTrue(single.getMessage().contains("cls"), single.getMessage()),
                () -> assertTrue(withRegistry.getMessage().contains("cls"), withRegistry.getMessage()));
        assertDoesNotThrow(() -> new MongoDBBase.GeneralCodec<>(Code.class, MongoClientSettings.getDefaultCodecRegistry()));
    }

    // ---------------------------------------------------------------- group field paths

    /** A '$' that does not start a path segment is accepted by the group field checks. */
    @Test
    public void groupFieldPath_nonLeadingDollar_isAccepted() {
        for (final String path : List.of("price$", "a$", "a.b$c", "a$b.c$")) {
            assertDoesNotThrow(() -> MongoDBBase.checkGroupFieldPath(path), path);
        }

        final Document groupFields = new Document();
        MongoDBBase.appendGroupField(groupFields, "price$");
        MongoDBBase.appendGroupField(groupFields, "a.b$c");

        final Document project = MongoDBBase.rebuildEmbeddedIdProjection(new Document("_id.a$", "$x"));

        assertAll(() -> assertEquals(new Document("$ifNull", Arrays.asList("$price$", null)), groupFields.get("price$")),
                () -> assertEquals(new Document("b$c", new Document("$ifNull", Arrays.asList("$a.b$c", null))), groupFields.get("a")),
                () -> assertEquals(new Document("$mergeObjects", List.of(new Document("a$", "$x"))), project.get("_id")));
    }

    // ---------------------------------------------------------------- Decimal128 empty text

    /**
     * Empty text stored for a Decimal128 reads as null everywhere, as for a BigDecimal (an empty Optional, a null element, a
     * null single value, a null decoded value), while blank or other non-numeric text is rejected.
     */
    @Test
    public void decimal128_emptyText_readsAsNull() {
        final DecimalBean bean = MongoDBBase.toEntity(new Document("d", "").append("od", "").append("ld", List.of("")), DecimalBean.class);
        final BsonDocumentReader reader = new BsonDocumentReader(new BsonDocument("v", new BsonString("")));
        reader.readStartDocument();
        reader.readBsonType();
        reader.readName();

        final Object decoded = new MongoDBBase.GeneralCodec<>(Decimal128.class).decode(reader, DecoderContext.builder().build());

        assertAll(() -> assertNull(bean.getD()), () -> assertEquals(Optional.empty(), bean.getOd()),
                () -> assertEquals(Arrays.asList((Object) null), bean.getLd()), () -> assertNull(MongoDBBase.readRow(new Document("d", ""), Decimal128.class)),
                () -> assertNull(decoded), () -> assertNull(MongoDBBase.convertBsonValue("", Decimal128.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(" ", Decimal128.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("d", "abc"), DecimalBean.class)));
    }

    // ---------------------------------------------------------------- stream(cursor) close handler

    private static Runnable closeHandler(final MongoCursor<?> cursor) throws Exception {
        final Method method = MongoDBBase.class.getDeclaredMethod("closeHandler", MongoCursor.class);
        method.setAccessible(true);

        return (Runnable) method.invoke(null, cursor);
    }

    /**
     * The close handler of stream(cursor) closes the cursor once however often it runs and drops its reference on the first
     * run, so a closed stream that is still retained does not keep the closed cursor reachable.
     */
    @Test
    public void closeHandler_closesTheCursorOnceAndReleasesIt() throws Exception {
        final AtomicInteger closes = new AtomicInteger();
        final MongoCursor<Document> cursor = new CountingCursor(closes, List.of());
        final Runnable handler = closeHandler(cursor);

        // The handler holds the cursor in an AtomicReference until it runs (see MongoDBBase.CursorCloseHandler).
        final AtomicReference<?> held = assertInstanceOf(AtomicReference.class, handler, "the handler holds its cursor in an AtomicReference");

        assertSame(cursor, held.get(), "before its first run the handler holds the cursor");

        handler.run();

        assertAll(() -> assertEquals(1, closes.get(), "the first run closes the cursor"),
                () -> assertNull(held.get(), "the run handler must not keep the closed cursor reachable"));

        handler.run();

        assertEquals(1, closes.get(), "a later run does nothing");
        assertDoesNotThrow(() -> closeHandler(null).run());

        final IllegalStateException failure = new IllegalStateException("close failed");
        final MongoCursor<Document> throwing = mock(MongoCursor.class);
        doThrow(failure).when(throwing).close();
        final Runnable failingHandler = closeHandler(throwing);

        assertSame(failure, assertThrows(IllegalStateException.class, failingHandler::run), "the first run propagates the close failure");
        assertDoesNotThrow(failingHandler::run, "a later run does not close the cursor again");
        verify(throwing, times(1)).close();
    }

    /** The public stream(cursor) and stream(cursor, cls) close their cursor once, and a close failure propagates once. */
    @Test
    public void stream_closesTheCursorOnce() {
        final AtomicInteger closes = new AtomicInteger();
        final com.landawn.abacus.util.stream.Stream<Document> documents = MongoDBBase.stream(new CountingCursor(closes, List.of(new Document("a", 1))));
        documents.close();
        documents.close();

        final com.landawn.abacus.util.stream.Stream<LongSet> sets = MongoDBBase.stream(new CountingCursor(closes, List.of()), LongSet.class);
        sets.close();
        sets.close();

        assertEquals(2, closes.get());

        final IllegalStateException failure = new IllegalStateException("close failed");
        final MongoCursor<Document> throwing = mock(MongoCursor.class);
        doThrow(failure).when(throwing).close();

        final com.landawn.abacus.util.stream.Stream<Document> failingStream = MongoDBBase.stream(throwing);

        assertSame(failure, assertThrows(IllegalStateException.class, failingStream::close));
        assertDoesNotThrow(failingStream::close);
        verify(throwing, times(1)).close();
    }
}
