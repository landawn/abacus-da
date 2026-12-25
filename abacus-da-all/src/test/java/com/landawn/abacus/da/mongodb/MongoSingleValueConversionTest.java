package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.io.Serializable;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SequencedCollection;
import java.util.SequencedSet;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.regex.Pattern;

import org.bson.BsonArray;
import org.bson.BsonBinary;
import org.bson.BsonDateTime;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.BsonMinKey;
import org.bson.BsonNull;
import org.bson.BsonObjectId;
import org.bson.BsonRegularExpression;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.RawBsonDocument;
import org.bson.codecs.BsonDocumentCodec;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.ObjectId;
import org.bson.types.Symbol;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.Type;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.N;
import com.mongodb.client.MongoIterable;

/** Single values stored where a container, a document or an entity is declared, and native BsonDocument rows. */
class MongoSingleValueConversionTest {

    private static final Date DATE = new Date(0);
    private static final String DATE_TEXT = "1970-01-01T00:00:00Z";

    public static class Address {
        public String city;
        public Integer zip;
    }

    public static class Person {
        private String id;
        public String name;
        public Long age;
        public Date born;
        public String[] tags;
        public Address address;
        public BsonInt32 raw;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }
    }

    public static class Children extends ArrayList<Children> {
        private static final long serialVersionUID = 1L;
    }

    public static class Containers {
        public String[] array;
        public List<String> list;
        public List<Object> objects;
        public List<Pattern> patterns;
        public Children children;
        public SequencedSet<Long> set;
        public SequencedCollection<Long> sequence;
        public ArrayBlockingQueue<Long> queue;
        public CopyOnWriteArrayList<String> snapshot;
        public CharSequence[] texts;
        public List<Binary> binaries;
        public SequencedSet<Binary> binarySet;
        public List<BsonBinary> bsonBinaries;
        public List<TextBinary> textBinaries;
        public List<Date[]> dateArrays;
        public Optional<Object[]> optionalArray;
        public Map<String, BsonTimestamp[]> timestampArrays;
        public Date[][] dateMatrix;
    }

    public static class TextBinary extends Binary {
        private static final long serialVersionUID = 1L;

        public TextBinary(final byte[] data) {
            super(data);
        }
    }

    public record Fields(String[] array, Map<String, Object> map, Address address, List<Address> addresses) {
    }

    public static class Properties {
        public Map<String, Object> map;
        public Address address;
        public List<Address> addresses;
        public Address[] array;
        public List<Document> documents;
        public Set<Optional<Map<String, Object>>> optionalMaps;
        public LongMap[] longMaps;
        public List<List<Address>> nested;
        @Type("JSON<com.landawn.abacus.da.mongodb.MongoSingleValueConversionTest.Address>")
        public Address json;
        public List<Object> objects;
        public Object object;
    }

    public static class LongMap extends LinkedHashMap<String, Long> {
        private static final long serialVersionUID = 1L;
    }

    public static class IntMap extends LinkedHashMap<String, BsonInt32> {
        private static final long serialVersionUID = 1L;
    }

    public static class IntSet extends LinkedHashSet<BsonInt32> {
        private static final long serialVersionUID = 1L;
    }

    public static class IntList extends ArrayList<BsonInt32> {
        private static final long serialVersionUID = 1L;
    }

    public static class ColumnId {
        @Column("_id")
        private Long key;

        public Long getKey() {
            return key;
        }

        public void setKey(final Long key) {
            this.key = key;
        }
    }

    public static class NamedId {
        private UUID _id;

        public UUID get_id() {
            return _id;
        }

        public void set_id(final UUID _id) {
            this._id = _id;
        }
    }

    public static class NumericId {
        @Id
        private long id;

        public long getId() {
            return id;
        }

        public void setId(final long id) {
            this.id = id;
        }
    }

    public record RecordId(@Column("_id") long key, String name) {
    }

    public record TextIdRecord(String _id) {
    }

    public static class BsonId {
        @Column("_id")
        public BsonObjectId key;
    }

    public static class BsonValueId {
        @Column("_id")
        public BsonValue key;
    }

    public record CharsId(@Column("_id") CharSequence key) {
    }

    public static class ListId {
        @Column("_id")
        public List<ObjectId> key;
    }

    public static class Codecs {
        @Type("List<Base64Encoded>")
        public List<byte[]> bytes;
        @Type("List<JSON<List<Long>>>")
        public List<List<Long>> lists;
        @Type("List<JSON<List<String>>>")
        public List<List<String>> texts;
        @Type("XML<List<Long>>")
        public List<Long> xml;
        @Type("List<XML<List<Long>>>")
        public List<List<Long>> xmls;
    }

    private static <T> List<T> read(final Class<T> target, final Object... rows) {
        @SuppressWarnings("unchecked")
        final MongoIterable<Object> source = mock(MongoIterable.class);
        MongoIterableStubs.stubRows(source, Arrays.asList(rows));
        return MongoDBBase.toList(source, target);
    }

    private static Containers containers(final String name, final Object value) {
        return MongoDBBase.toEntity(new Document(name, value), Containers.class);
    }

    @Test
    void nativeRowsReadAsTheirDecodedDocuments() {
        final ObjectId id = new ObjectId();
        final BsonDocument row = new BsonDocument("_id", new BsonObjectId(id)).append("name", new BsonString("bob"))
                .append("age", new BsonInt32(5))
                .append("born", new BsonDateTime(0))
                .append("tags", new BsonArray(List.of(new BsonString("a"), new BsonString("b"))))
                .append("address", new BsonDocument("city", new BsonString("Paris")).append("zip", new BsonInt64(7)))
                .append("raw", new BsonInt32(3));

        for (final Person person : read(Person.class, row, RawBsonDocument.parse(row.toJson()))) {
            assertEquals(id.toHexString(), person.id);
            assertEquals("bob", person.name);
            assertEquals(5L, person.age);
            assertEquals(DATE, person.born);
            assertArrayEquals(new String[] { "a", "b" }, person.tags);
            assertEquals("Paris", person.address.city);
            assertEquals(7, person.address.zip);
            assertEquals(new BsonInt32(3), person.raw);
        }
    }

    public record Embedded(Address address, List<Address> addresses, BsonDocument raw) {
    }

    @Test
    void embeddedNativeDocumentsSupplyDecodedBeanPropertiesAndPreserveNativeTargets() {
        final BsonDocument address = new BsonDocument("city", new BsonString("Paris")).append("zip", new BsonInt64(7));
        for (final BsonDocument nativeRow : List.of(address, new RawBsonDocument(address, new BsonDocumentCodec()))) {
            final Document source = new Document("address", nativeRow).append("addresses", List.of(nativeRow)).append("raw", nativeRow);
            final Embedded bean = MongoDBBase.toEntity(source, Embedded.class);
            assertEquals("Paris", bean.address().city);
            assertEquals(7, bean.addresses().getFirst().zip);
            assertSame(nativeRow, bean.raw());
            assertSame(nativeRow, source.get("address"));
            assertEquals("Paris", MongoDBBase.convertBsonValue(nativeRow, Address.class).city);
        }

        final BsonDocument cycle = new BsonDocument();
        cycle.put("self", cycle);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("address", cycle), Embedded.class));
    }

    @Test
    void theSelectedFieldOfANativeRowIsDecoded() {
        final BsonDocument name = new BsonDocument("_id", new BsonInt32(1)).append("v", new BsonString("bob"));

        assertEquals(Arrays.asList("bob", null, null), read(String.class, name, new BsonDocument("v", BsonNull.VALUE), new BsonDocument()));
        assertEquals(List.of(1L, 2L), read(Long.class, new BsonDocument("v", new BsonInt32(1)), new BsonDocument("v", new BsonInt64(2))));
        assertArrayEquals(new String[] { "a" }, read(String[].class, new BsonDocument("v", new BsonArray(List.of(new BsonString("a"))))).getFirst());
        // only _id is projected
        assertEquals(List.of("x"), read(String.class, new BsonDocument("_id", new BsonString("x"))));
    }

    @Test
    void nativeValuesStayNativeWhereTheTargetAcceptsThem() {
        final BsonString value = new BsonString("bob");
        final BsonDocument row = new BsonDocument("v", value);

        assertSame(value, read(BsonString.class, row).getFirst());
        assertSame(value, read(Comparable.class, row).getFirst());
        assertSame(BsonNull.VALUE, read(BsonNull.class, new BsonDocument("v", BsonNull.VALUE)).getFirst());
        assertSame(value, read(LinkedHashMap.class, row).getFirst().get("v"));
    }

    @Test
    void aNativeFieldFillsAnArrayOrCollectionOfNativeValues() {
        final BsonString text = new BsonString("[1, 2]");

        for (final BsonValue value : List.of(new BsonInt32(5), text, new BsonDateTime(0), new BsonObjectId())) {
            final BsonDocument row = new BsonDocument("_id", new BsonInt32(1)).append("v", value);

            assertArrayEquals(new BsonValue[] { value }, read(BsonValue[].class, row).getFirst());
            assertArrayEquals(new Object[] { value }, read(Object[].class, row).getFirst());
            assertEquals(List.of(value), read(List.class, row).getFirst());
            assertEquals(Set.of(value), read(Set.class, RawBsonDocument.parse(row.toJson())).getFirst());
        }

        // Text is no JSON of the array here. A Document row keeps its decoded values.
        assertArrayEquals(new BsonString[] { text }, read(BsonString[].class, new BsonDocument("v", text)).getFirst());
        final List<Object[]> mixed = read(Object[].class, new Document("v", 5), new BsonDocument("v", new BsonInt32(5)));
        assertArrayEquals(new Object[] { 5 }, mixed.getFirst());
        assertArrayEquals(new Object[] { new BsonInt32(5) }, mixed.getLast());
    }

    @Test
    void aNativeNullInsideATypedArrayOrMapIsNull() {
        final BsonArray array = new BsonArray(List.of(new BsonInt32(1), BsonNull.VALUE, new BsonInt64(2)));
        final BsonDocument row = new BsonDocument("v", array);

        // (the relaxed JSON of the row would turn its int64 into an int32)
        for (final BsonDocument each : List.of(row, new RawBsonDocument(row, new BsonDocumentCodec()))) {
            assertArrayEquals(new BsonInt32[] { new BsonInt32(1), null, new BsonInt32(2) }, read(BsonInt32[].class, each).getFirst());
            assertEquals(Arrays.asList(new BsonInt32(1), null, new BsonInt32(2)), read(IntList.class, each).getFirst());
            assertArrayEquals(new BsonValue[] { new BsonInt32(1), BsonNull.VALUE, new BsonInt64(2) }, read(BsonValue[].class, each).getFirst());
        }

        final BsonDocument fields = new BsonDocument("a", BsonNull.VALUE).append("b", new BsonInt64(2));
        final IntMap expected = new IntMap();
        expected.put("a", null);
        expected.put("b", new BsonInt32(2));
        assertEquals(expected, read(IntMap.class, fields).getFirst());
        assertEquals(Arrays.asList(null, new BsonInt32(2)), MongoDBBase.extractData(List.of("a", "b"), List.of(fields), IntMap.class).getRow(0));
    }

    @Test
    void aNativeNullIsNoValueOfAnotherBsonType() {
        final BsonDocument row = new BsonDocument("v", BsonNull.VALUE);

        assertEquals(Collections.singletonList(null), read(BsonString.class, row));
        assertNull(MongoDBBase.extractData(List.of("v"), List.of(row), BsonString.class).get(0, 0));
        assertSame(BsonNull.VALUE, MongoDBBase.extractData(List.of("v"), List.of(row), BsonNull.class).get(0, 0));
        assertSame(BsonNull.VALUE, MongoDBBase.extractData(List.of("v"), List.of(row), BsonValue.class).get(0, 0));
    }

    @Test
    void aNativeCellOfASerializableDatasetIsDecodedNextToADocumentRow() {
        final ObjectId id = new ObjectId();
        final Dataset cells = MongoDBBase.extractData(List.of("v"),
                List.of(new Document("v", 5), new BsonDocument("v", new BsonInt32(5)), new BsonDocument("v", new BsonObjectId(id))), Serializable.class);

        assertEquals(List.of(5, 5, id), cells.getColumn("v"));
    }

    @Test
    void aCyclicNativeRowIsRejected() {
        final BsonDocument row = new BsonDocument();
        row.append("address", row);

        assertThrows(IllegalArgumentException.class, () -> read(Person.class, row));
        final BsonArray array = new BsonArray();
        array.add(array);
        assertThrows(IllegalArgumentException.class, () -> read(String.class, new BsonDocument("v", array)));
    }

    @Test
    void bsonScalarsWithoutGettersAreNotReadThroughTheirDebugText() {
        for (final BsonValue value : List.of(new BsonObjectId(), BsonNull.VALUE, new BsonMinKey(), new BsonTimestamp(1, 2))) {
            final var error = assertThrows(IllegalArgumentException.class, () -> read(String.class, value));
            assertTrue(error.getMessage().startsWith("Cannot convert document"), error.getMessage());
        }
    }

    @Test
    void aSingleDateBecomesTheOnlyTextOfAnArrayOrList() {
        assertArrayEquals(new String[] { DATE_TEXT }, MongoDBBase.convertBsonValue(DATE, String[].class));
        assertArrayEquals(new Object[] { DATE }, MongoDBBase.convertBsonValue(DATE, Object[].class));
        assertArrayEquals(new String[] { DATE_TEXT }, containers("array", DATE).array);
        assertArrayEquals(new String[] { DATE_TEXT }, MongoDBBase.toEntity(new Document("array", DATE), Fields.class).array());
        assertEquals(List.of(DATE_TEXT), containers("list", DATE).list);
        assertEquals(List.of(DATE), containers("objects", DATE).objects);

        final BsonTimestamp timestamp = new BsonTimestamp(1, 2);
        assertEquals(List.of(timestamp.toString()), containers("list", timestamp).list);
        assertArrayEquals(new String[] { timestamp.toString() }, containers("array", timestamp).array);
    }

    @Test
    void aSingleValueBecomesAnArrayWhereAnArrayIsTheDeclaredElement() {
        final BsonTimestamp timestamp = new BsonTimestamp(1, 2);
        final BsonRegularExpression regex = new BsonRegularExpression("x");

        // Read through a wildcard: an element of the wrong class then fails the assertion, not a cast
        assertArrayEquals(new Date[] { DATE }, assertInstanceOf(Date[].class, ((List<?>) containers("dateArrays", List.of(DATE)).dateArrays).getFirst()));
        assertArrayEquals(new Date[] { DATE }, assertInstanceOf(Date[].class, ((List<?>) containers("dateArrays", DATE).dateArrays).getFirst()));
        assertArrayEquals(new Object[] { regex },
                assertInstanceOf(Object[].class, ((Optional<?>) containers("optionalArray", regex).optionalArray).orElseThrow()));
        assertArrayEquals(new BsonTimestamp[] { timestamp },
                assertInstanceOf(BsonTimestamp[].class, ((Map<?, ?>) containers("timestampArrays", new Document("k", timestamp)).timestampArrays).get("k")));
        assertArrayEquals(new Date[][] { { DATE } }, containers("dateMatrix", DATE).dateMatrix);
    }

    @Test
    void anyScalarBecomesTheOnlyElementOfACharSequenceArray() {
        assertArrayEquals(new CharSequence[] { "5" }, MongoDBBase.convertBsonValue(5, CharSequence[].class));
        assertArrayEquals(new CharSequence[] { "true" }, MongoDBBase.convertBsonValue(true, CharSequence[].class));
        assertArrayEquals(new CharSequence[] { "{\"a\": 1}" }, MongoDBBase.convertBsonValue(new Document("a", 1), CharSequence[].class));

        assertArrayEquals(new CharSequence[] { "5" }, containers("texts", 5).texts);
        assertArrayEquals(new CharSequence[] { "true" }, containers("texts", true).texts);
        assertArrayEquals(new CharSequence[] { "{\"a\": 1}" }, containers("texts", new Document("a", 1)).texts);
        assertArrayEquals(new CharSequence[] { "a", "b" }, containers("texts", "[\"a\", \"b\"]").texts);
    }

    @Test
    void aSingleRegularExpressionBecomesAPattern() {
        final Pattern pattern = containers("patterns", new BsonRegularExpression("a+", "i")).patterns.getFirst();

        assertEquals("a+", pattern.pattern());
        assertEquals(Pattern.CASE_INSENSITIVE, pattern.flags());
    }

    @Test
    void aSingleDateCannotFillAnEndlessCollectionType() {
        assertThrows(IllegalArgumentException.class, () -> containers("children", DATE));
    }

    @Test
    void sequencedAndBoundedCollectionsAcceptASingleValue() {
        assertEquals(List.of(5L), List.copyOf(containers("set", 5).set));
        assertEquals(List.of(5L), List.copyOf(containers("sequence", 5).sequence));
        assertEquals(List.of(5L), List.copyOf(containers("queue", 5).queue));
        assertNull(containers("set", null).set);

        assertEquals(Collections.singleton("x"), read(SequencedSet.class, new Document("v", "x")).getFirst());
        assertEquals(List.of(5), read(SequencedCollection.class, new Document("v", 5)).getFirst());
    }

    @Test
    void aPrimitiveArraySuppliesTheElementsOfAnyCollection() {
        final byte[] bytes = { 1, 2 };

        assertEquals(List.of(1L, 2L), List.copyOf(containers("set", bytes).set));
        assertEquals(List.of(1L, 2L), List.copyOf(containers("sequence", bytes).sequence));
        assertEquals(List.of(1L, 2L), List.copyOf(containers("queue", bytes).queue));
        assertEquals(List.of("1", "2"), containers("snapshot", bytes).snapshot);
        assertEquals(List.of(1, 2), List.copyOf(MongoDBBase.convertBsonValue(new int[] { 1, 2 }, ArrayBlockingQueue.class)));
    }

    @Test
    void aByteArrayIsTheOnlyElementOfACollectionOfBinaries() {
        for (final Object value : List.of(new byte[] { 1, 2 }, new Binary(new byte[] { 1, 2 }), ByteBuffer.wrap(new byte[] { 1, 2 }))) {
            assertEquals(List.of(new Binary(new byte[] { 1, 2 })), containers("binaries", value).binaries);
            assertEquals(Collections.singleton(new Binary(new byte[] { 1, 2 })), containers("binarySet", value).binarySet);
            assertEquals(List.of(new BsonBinary(new byte[] { 1, 2 })), containers("bsonBinaries", value).bsonBinaries);
            assertEquals(List.of(new TextBinary(new byte[] { 1, 2 })), containers("textBinaries", value).textBinaries);
        }
    }

    @Test
    void aSuppliedOptionalContributesItsContentToATypedContainer() {
        final Optional<List<Integer>> numbers = Optional.of(List.of(1, 2));

        assertArrayEquals(new String[] { "1", "2" }, containers("array", numbers).array);
        assertArrayEquals(new CharSequence[] { "1", "2" }, containers("texts", numbers).texts);
        assertEquals(List.of(1L, 2L), List.copyOf(containers("queue", numbers).queue));
        assertEquals(List.of(1L, 2L), List.copyOf(containers("set", numbers).set));
        assertEquals(List.of("1", "2"), containers("snapshot", numbers).snapshot);
        assertEquals(List.of("a"), containers("snapshot", Holder.of("a")).snapshot);
        assertNull(containers("array", Optional.empty()).array);
        assertNull(containers("queue", Optional.empty()).queue);

        // these can hold the wrapper itself
        assertArrayEquals(new Object[] { numbers }, MongoDBBase.convertBsonValue(numbers, Object[].class));
        assertEquals(List.of(numbers), MongoDBBase.convertBsonValue(numbers, CopyOnWriteArrayList.class));
    }

    @Test
    void aBsonScalarIsNotReadAsADocumentOfItsGetters() {
        for (final Object value : List.of(new Binary(new byte[] { 1 }), new Code("c"), new Symbol("s"), new BsonBinary(new byte[] { 1 }),
                new BsonRegularExpression("x"), new BsonString("s"))) {
            for (final Class<?> target : List.of(Map.class, Document.class, Address.class, Address[].class, Map[].class, Document[].class, LongMap[].class,
                    Address[][].class)) {
                assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(value, target), () -> value + " as " + target);
            }

            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("map", value), Fields.class));
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("address", value), Fields.class));
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("addresses", List.of(value)), Fields.class));
        }

        assertEquals(new Document("code", "x"), MongoDBBase.convertBsonValue(new Document("code", "x"), Map.class));
    }

    @Test
    void aValueOfAnotherKindIsRejectedNamingValueAndTarget() {
        for (final Object value : List.of(5, true, "abc", DATE, new ObjectId())) {
            for (final Class<?> target : List.of(Map.class, Address.class, Address[].class)) {
                final var error = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(value, target));
                assertTrue(error.getMessage().contains(value.toString()), error.getMessage());
                assertInstanceOf(ParsingException.class, error.getCause());
            }
        }

        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDeclaredElement(5, N.typeOf("Map<String, Object>"), null));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("address", 5), Fields.class));
    }

    @Test
    void aKeyCollisionNamesTheStoredKeys() {
        final Document values = new Document("7", 1).append("1", 2).append("01", 3);
        final var error = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDeclaredElement(values, N.typeOf("Map<Integer, Integer>"), null));

        assertTrue(error.getMessage().contains("\"1\" and \"01\""), error.getMessage());
    }

    @Test
    void jsonLookingNativeStringsCannotSupplyADocument() {
        final var text = new BsonString("{\"city\":\"Paris\"}");
        for (final String name : List.of("map", "address", "addresses", "array", "nested", "json")) {
            final Document source = new Document(name, text);
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(source, Properties.class), name);
            assertSame(text, source.get(name));
        }
    }

    @Test
    void aBsonScalarStoredForAMapOrBeanPropertyIsRejected() {
        for (final Object value : List.of(new Binary(new byte[] { 1 }), new Code("c"), new Symbol("s"), new BsonString("s"), new BsonTimestamp(1, 2),
                new BsonRegularExpression("x"))) {
            for (final String name : List.of("map", "address", "addresses", "array", "documents", "optionalMaps", "longMaps", "nested", "json")) {
                assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document(name, value), Properties.class),
                        () -> value + " as " + name);
            }

            assertSame(value, MongoDBBase.toEntity(new Document("object", value), Properties.class).object);
            assertEquals(List.of(value), MongoDBBase.toEntity(new Document("objects", value), Properties.class).objects);
        }
    }

    @Test
    void aMapClassThatBindsItsTypesRejectsASingleValueLikeAMap() {
        for (final Object value : List.of(5, "x", true, DATE, new ObjectId())) {
            for (final Class<?> target : List.of(Document.class, LongMap.class)) {
                final var error = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(value, target));
                assertInstanceOf(ParsingException.class, error.getCause());
            }
        }

        assertEquals(new Document("a", 1), MongoDBBase.convertBsonValue("{\"a\": 1}", Document.class));
    }

    @Test
    void aDatasetReadsNativeRowsLikeTheirDecodedDocuments() {
        final Document document = new Document("name", "bob").append("age", 5);
        final BsonDocument row = document.toBsonDocument();

        for (final BsonDocument each : List.of(row, RawBsonDocument.parse(row.toJson()))) {
            final Dataset people = MongoDBBase.extractData(List.of("name", "age"), List.of(document, each), Person.class);
            assertEquals(List.of("bob", "bob"), people.getColumn("name"));
            assertEquals(List.of(5L, 5L), people.getColumn("age"));

            assertEquals(List.of("bob"), MongoDBBase.extractData(List.of("name"), List.of(each), String.class).getColumn("name"));
            assertEquals(List.of(5L), MongoDBBase.extractData(List.of("age"), List.of(each), Long.class).getColumn("age"));
            assertEquals(List.of("5"), MongoDBBase.extractData(List.of("name", "age"), List.of(each), String[].class).getColumn("age"));
            assertEquals("bob", ((Holder<?>) MongoDBBase.extractData(List.of("name"), List.of(each), Holder.class).get(0, 0)).value());
        }

        final BsonDocument ages = new BsonDocument("age", new BsonInt32(5));
        assertEquals(List.of(5L), MongoDBBase.extractData(List.of(ages), LongMap.class).getColumn("age"));
        assertEquals(5L, read(LongMap.class, ages).getFirst().get("age"));
    }

    @Test
    void nativePositionalRowsConvertEachFieldRegardlessOfRowOrder() {
        final BsonDocument nativeRow = new BsonDocument("a", BsonNull.VALUE).append("b", new BsonInt64(2));
        final Document decoded = new Document("a", 3).append("b", 4);

        for (final Class<?> type : List.of(BsonInt32[].class, IntList.class)) {
            for (final BsonDocument row : List.of(nativeRow, RawBsonDocument.parse(nativeRow.toJson()))) {
                for (final boolean nativeFirst : new boolean[] { true, false }) {
                    final Dataset data = MongoDBBase.extractData(List.of("b", "a"), nativeFirst ? List.of(row, decoded) : List.of(decoded, row), type);
                    assertEquals(Arrays.asList(new BsonInt32(2), null), data.getRow(nativeFirst ? 0 : 1));
                    assertEquals(List.of(new BsonInt32(4), new BsonInt32(3)), data.getRow(nativeFirst ? 1 : 0));
                }
            }
        }

        final BsonDocument missing = new BsonDocument("s", BsonNull.VALUE);
        final Document text = new Document("s", "123");
        assertEquals(Arrays.asList(null, new BsonString("123")),
                MongoDBBase.extractData(List.of("s"), List.of(missing, text), BsonString[].class).getColumn("s"));
        assertEquals(Arrays.asList(new BsonString("123"), null),
                MongoDBBase.extractData(List.of("s"), List.of(text, missing), BsonString[].class).getColumn("s"));
        assertSame(BsonNull.VALUE, MongoDBBase.extractData(List.of("s"), List.of(missing), BsonValue[].class).get(0, 0));
    }

    @Test
    void nativePositionalRowsWithoutSelectedNamesTakeTheColumnsOfTheFirstRow() {
        // Equal values stay in their own columns, also for a Set row type.
        final BsonDocument nativeRow = new BsonDocument("a", new BsonInt32(1)).append("b", new BsonInt32(1));
        // Another order, no field "b", and a field that is no column and does not fit the element type.
        final BsonDocument reordered = new BsonDocument("b", new BsonInt32(4)).append("a", new BsonInt32(3));
        final BsonDocument partial = new BsonDocument("a", new BsonInt32(5)).append("other", new BsonString("text"));
        final Document decoded = new Document("b", 7).append("a", 6);

        for (final Class<?> type : List.of(BsonInt32[].class, BsonValue[].class, IntList.class, IntSet.class)) {
            for (final BsonDocument row : List.of(nativeRow, RawBsonDocument.parse(nativeRow.toJson()))) {
                final Dataset data = MongoDBBase.extractData(Arrays.asList(null, row, reordered, partial, decoded, new Object[] { new BsonInt32(8), null }),
                        type);

                assertEquals(List.of("a", "b"), data.columnNames(), type::getName);
                assertEquals(Arrays.asList(null, new BsonInt32(1), new BsonInt32(3), new BsonInt32(5), new BsonInt32(6), new BsonInt32(8)), data.getColumn("a"),
                        type::getName);
                assertEquals(Arrays.asList(null, new BsonInt32(1), new BsonInt32(4), null, new BsonInt32(7), null), data.getColumn("b"), type::getName);
            }
        }
    }

    @Test
    void nativePositionalRowsWithoutSelectedNamesConvertLikeSelectedOnes() {
        final BsonDocument row = new BsonDocument("a", new BsonInt64(1)).append("b", BsonNull.VALUE);

        for (final Class<?> type : List.of(BsonInt32[].class, BsonValue[].class, IntList.class)) {
            assertEquals(MongoDBBase.extractData(List.of("a", "b"), List.of(row), type), MongoDBBase.extractData(List.of(row), type), type::getName);
        }

        assertEquals(Arrays.asList(new BsonInt32(1), null), MongoDBBase.extractData(List.of(row), BsonInt32[].class).getRow(0));
        assertEquals(List.of(new BsonInt64(1), BsonNull.VALUE), MongoDBBase.extractData(List.of(row), BsonValue[].class).getRow(0));

        // The names are literal keys: "a.b" is no path into a later row.
        final BsonDocument dotted = new BsonDocument("a.b", new BsonInt32(1));
        final BsonDocument nested = new BsonDocument("a", new BsonDocument("b", new BsonInt32(2)));
        assertEquals(Arrays.asList(new BsonInt32(1), null), MongoDBBase.extractData(List.of(dotted, nested), BsonInt32[].class).getColumn("a.b"));

        for (final Class<?> type : List.of(BsonInt32[].class, IntList.class)) {
            final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                    () -> MongoDBBase.extractData(List.of(new BsonDocument("name", new BsonString("x"))), type));
            assertTrue(failure.getMessage().contains("cannot be converted") || failure.getMessage().contains("BsonInt32"), failure.getMessage());
        }

        // A Document first row names no columns for a positional row type.
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of(new Document("a", 1), row), BsonInt32[].class));
        // Nor does a native row that is decoded for a converting row type.
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of(row), Long[].class));
    }

    @Test
    void malformedBufferArrayTextReportsTheConversionAndItsCause() {
        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> read(ByteBuffer[].class, new Document("v", "[x")));
        assertInstanceOf(ParsingException.class, failure.getCause());
        assertTrue(failure.getMessage().contains("ByteBuffer"));
        assertEquals(ByteBuffer.wrap(new byte[] { 1, 2 }), read(ByteBuffer[].class, new Document("v", "[\"AQI=\"]")).getFirst()[0]);
    }

    @Test
    void aDatasetKeepsNativeValuesForTargetsThatAcceptThem() {
        final BsonString value = new BsonString("bob");
        final List<BsonDocument> rows = List.of(new BsonDocument("name", value));

        for (final Class<?> target : List.of(Map.class, Document.class, BsonDocument.class, BsonString.class, BsonValue.class, Object.class, List.class)) {
            assertSame(value, MongoDBBase.extractData(List.of("name"), rows, target).get(0, 0), target::getName);
        }
    }

    @Test
    void anExplicitIdPropertyOfAnyTypeReceivesTheStoredId() {
        final UUID uuid = UUID.randomUUID();
        final NamedId named = new NamedId();
        named.set_id(uuid);

        assertEquals(uuid, MongoDBBase.toEntity(MongoDBBase.toDocument(named), NamedId.class).get_id());
        assertEquals("x", MongoDBBase.toEntity(MongoDBBase.toDocument(new TextIdRecord("x")), TextIdRecord.class)._id());

        final Document stored = new Document("_id", 3).append("name", "n");
        assertEquals(3L, MongoDBBase.toEntity(stored, ColumnId.class).getKey());
        assertEquals(new RecordId(3, "n"), MongoDBBase.toEntity(stored, RecordId.class));
        assertEquals(new Document("_id", 3).append("name", "n"), stored);
    }

    @Test
    void theWrittenFieldOfAnExplicitIdPropertyPrecedesAGeneratedId() {
        final ObjectId generated = new ObjectId();
        final ColumnId entity = new ColumnId();
        entity.setKey(3L);

        assertEquals(3L, MongoDBBase.toEntity(MongoDBBase.toDocument(entity).append("_id", generated), ColumnId.class).getKey());
        assertEquals(3L, MongoDBBase.toEntity(MongoDBBase.toDocument(entity).append("_id", 9), ColumnId.class).getKey());
        assertEquals(new RecordId(3, null), MongoDBBase.toEntity(new Document("key", 3).append("_id", generated), RecordId.class));
        // written with a null id, so the server generated one that the property cannot hold
        assertNull(MongoDBBase.toEntity(new Document("_id", generated), ColumnId.class).getKey());
        assertNull(MongoDBBase.toEntity(new Document("_id", generated), NamedId.class).get_id());
        assertNull(MongoDBBase.toEntity(new Document("_id", generated), ListId.class).key);
        // any other _id was chosen by the writer
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("_id", "x"), ColumnId.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("_id", generated.toHexString()), BsonId.class));
    }

    @Test
    void anExplicitIdPropertyOfABsonOrTextTypeReceivesAnObjectId() {
        final ObjectId id = new ObjectId();
        final Document stored = new Document("_id", id);

        assertEquals(new BsonObjectId(id), MongoDBBase.toEntity(stored, BsonId.class).key);
        assertEquals(new BsonObjectId(id), MongoDBBase.toEntity(stored, BsonValueId.class).key);
        assertEquals(id.toHexString(), MongoDBBase.toEntity(stored, CharsId.class).key().toString());
        assertEquals(new BsonObjectId(id), read(BsonId.class, stored.toBsonDocument()).getFirst().key);
    }

    public record WrappedId(@Column("_id") Optional<String> key) {
    }

    @Test
    void aNativeObjectIdInADocumentReadsLikeTheDecodedId() {
        final ObjectId id = new ObjectId();
        final BsonObjectId nativeId = new BsonObjectId(id);
        for (final Object value : List.of(nativeId, Optional.of(nativeId))) {
            final Document stored = new Document("_id", value);
            assertNull(MongoDBBase.toEntity(stored, ColumnId.class).getKey());
            assertNull(MongoDBBase.toEntity(stored, NamedId.class).get_id());
            assertEquals(new RecordId(0, null), MongoDBBase.toEntity(stored, RecordId.class));
            assertEquals(new TextIdRecord(id.toHexString()), MongoDBBase.toEntity(stored, TextIdRecord.class));
            assertEquals(new WrappedId(Optional.of(id.toHexString())), MongoDBBase.toEntity(stored, WrappedId.class));
            assertEquals(id.toHexString(), MongoDBBase.toEntity(stored, CharsId.class).key().toString());
            assertEquals(nativeId, MongoDBBase.toEntity(stored, BsonId.class).key);
            assertEquals(nativeId, MongoDBBase.toEntity(stored, BsonValueId.class).key);
            assertSame(value, stored.get("_id"));
            assertEquals(3L, MongoDBBase.toEntity(stored.append("key", 3), ColumnId.class).getKey());
        }
    }

    @Test
    void aNumericIdIsStillAnOrdinaryField() {
        final NumericId entity = new NumericId();
        entity.setId(3);
        final Document document = MongoDBBase.toDocument(entity);

        assertEquals(new Document("id", 3L), document);
        assertEquals(3L, MongoDBBase.toEntity(document.append("_id", new ObjectId()), NumericId.class).getId());
        assertEquals(0L, MongoDBBase.toEntity(new Document("_id", 7), NumericId.class).getId());
    }

    @Test
    void elementTextIsReadByTheDeclaredCodec() {
        for (final Object stored : List.of(List.of("AQI="), List.of(new Binary(new byte[] { 1, 2 })), "[\"AQI=\"]")) {
            assertArrayEquals(new byte[] { 1, 2 }, MongoDBBase.toEntity(new Document("bytes", stored), Codecs.class).bytes.getFirst());
        }

        for (final Object stored : List.of(List.of("[1,2]"), List.of(List.of(1, 2)), "[[1,2]]", "[\"[1,2]\"]")) {
            assertEquals(List.of(List.of(1L, 2L)), MongoDBBase.toEntity(new Document("lists", stored), Codecs.class).lists, () -> "stored " + stored);
        }

        assertEquals(List.of(List.of("a", "b")), MongoDBBase.toEntity(new Document("texts", List.of("[\"a\",\"b\"]")), Codecs.class).texts);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("lists", List.of("x")), Codecs.class));
    }

    @Test
    void anXmlCodecTypesTheStoredElementsLikeAJsonCodec() {
        assertEquals(List.of(1L, 2L), MongoDBBase.toEntity(new Document("xml", List.of(1, 2)), Codecs.class).xml);
        assertEquals(List.of(0L), MongoDBBase.toEntity(new Document("xml", DATE), Codecs.class).xml);
        assertEquals(List.of(List.of(1L), List.of(2L)), MongoDBBase.toEntity(new Document("xmls", List.of(List.of(1), List.of(2))), Codecs.class).xmls);
        assertEquals(List.of(List.of(1L), List.of(2L)), MongoDBBase.toEntity(new Document("xmls", "[[1],[2]]"), Codecs.class).xmls);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("xml", List.of("a")), Codecs.class));
    }
}
