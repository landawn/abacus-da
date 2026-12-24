package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.sql.Timestamp;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.bson.BasicBSONObject;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.annotation.AccessFieldByMethod;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.da.Account;
import com.landawn.abacus.da.entity.AccountContact;
import com.landawn.abacus.da.entity.AccountDevice;
import com.mongodb.BasicDBObject;

class MongoBeanReadTest {
    private static final String EXACT = "1.00000000000000001";

    @Test
    void missingReadOnlyIntermediatesAreSkippedBeforeConversion() {
        final Document input = new Document("missing.num", false).append("missingRows.num", false).append("label", "ok").append("present.num", EXACT);
        final ReadOnly row = MongoDBBase.toEntity(input, ReadOnly.class);
        assertEquals("ok", row.getLabel());
        assertNull(row.getMissing());
        assertNull(row.getMissingRows());
        assertEquals(new BigDecimal(EXACT), row.getPresent().num);
        assertEquals(EXACT, input.get("present.num"));

        // The same value must still be rejected when the getter returns a destination.
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("present.num", false), ReadOnly.class));
    }

    @Test
    void aSkippedLeafDoesNotPublishANewIntermediate() {
        final Document input = new Document("child.missing.num", false).append("children.missing.num", false);
        final Family row = MongoDBBase.toEntity(input, Family.class);
        assertNull(row.child);
        assertNull(row.children);
    }

    @Test
    void accessorsAreEvaluatedInDocumentOrder() {
        final Document before = new Document("optional.num", false).append("label", "open");
        assertNull(MongoDBBase.toEntity(before, ReadOnly.class).getOptional().num);
        final Document after = new Document("label", "open").append("optional.num", EXACT);
        assertEquals(new BigDecimal(EXACT), MongoDBBase.toEntity(after, ReadOnly.class).getOptional().num);
    }

    @Test
    void exactColumnNamesStayDistinctForConstructorsNestedMapsAndDottedKeys() {
        final Document fields = new Document("UPC", "top").append("upc", EXACT);
        assertEquals(new Code("top", new BigDecimal(EXACT)), MongoDBBase.toEntity(fields, Code.class));

        final Document document = new Document("column", fields).append("other.upc", EXACT).append("other.UPC", "nested");
        final Columns row = MongoDBBase.toEntity(document, Columns.class);
        assertEquals("top", row.column.text);
        assertEquals(new BigDecimal(EXACT), row.column.value);
        assertEquals("nested", row.other.text);
        assertEquals(new BigDecimal(EXACT), row.other.value);
    }

    @Test
    void datasetsKeepBothCaseSensitiveColumnsInEitherOrderAndOnSparseRows() {
        final Document fields = new Document("UPC", "top").append("upc", EXACT);
        final List<?> rows = Arrays.asList(fields, new Document("upc", "8"), null, new Code("last", 9));
        for (final List<String> names : List.of(List.of("UPC", "upc"), List.of("upc", "UPC"))) {
            final var result = MongoDBBase.extractData(names, rows, Code.class);
            assertEquals(names, result.columnNames());
            assertEquals(Arrays.asList("top", null, null, "last"), result.getColumn("UPC"));
            assertEquals(Arrays.asList(new BigDecimal(EXACT), 8, null, 9), result.getColumn("upc"));
        }

        assertEquals(List.of(8), MongoDBBase.extractData(List.of("upc"), List.of(rows.get(1)), Code.class).getColumn("upc"));
    }

    @Test
    void aColumnAndItsJavaNameCanSelectTheSameValueAlongsidePositionalRows() {
        final List<String> names = List.of("upc", "value", "absent");
        final List<?> rows = List.of(new Code("a", 7), new Object[] { "x", "y", "z" });
        final var result = MongoDBBase.extractData(names, rows, Code.class);
        assertEquals(List.of(7, "x"), result.getColumn("upc"));
        assertEquals(List.of(7, "y"), result.getColumn("value"));
        assertEquals(Arrays.asList(null, "z"), result.getColumn("absent"));
        assertEquals(List.of(7), MongoDBBase.extractData(List.of("upc"), rows.subList(0, 1), Object.class).getColumn("upc"));
        assertEquals(List.of(1, 7), MongoDBBase.extractData(List.of(new Document("upc", 1), rows.getFirst()), Object.class).getColumn("upc"));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(Arrays.asList("upc", null), List.of(rows.getFirst()), Code.class));
    }

    @Test
    void javaPropertyNamesKeepTheirPriorityOnRoundTrips() {
        final var row = new Swapped("a", "b");
        assertEquals(row, MongoDBBase.toEntity(MongoDBBase.toDocument(row), Swapped.class));
        assertEquals(row, MongoDBBase.toEntity(new Document("right", "b").append("left", "a"), Swapped.class));
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = { "account-1", "64b7f2886f284f4f41234567" })
    void documentAndLegacyBsonRoundTripsKeepIdentifiersAndNestedValues(final String id) {
        final Account account = new Account(id).setFirstName("Alice")
                .setStatus(17)
                .setBirthDate(new Timestamp(1_600_000_000_123L))
                .setContact(new AccountContact(42L).setCity("Paris"))
                .setDevices(List.of(new AccountDevice(101L).setName("watch")));
        final Document document = MongoDBBase.toDocument(account);
        final BasicBSONObject bson = MongoDBBase.toBSONObject(account);
        final BasicDBObject dbObject = MongoDBBase.toDBObject(account);

        // The 24-digit hex string becomes a BSON ObjectId. JSON returns the same ID as text.
        final Object storedId = id != null && ObjectId.isValid(id) ? new ObjectId(id) : id;
        for (final Map<String, Object> stored : List.of(document, bson, dbObject)) {
            assertEquals(id != null, stored.containsKey("_id"));
            assertEquals(storedId, stored.get("_id"));
            assertFalse(stored.containsKey("id"));
        }

        final Document restored = MongoDBBase.fromJson(MongoDBBase.toJson(document), Document.class);
        final BasicBSONObject restoredBson = MongoDBBase.fromJson(MongoDBBase.toJson(bson), BasicBSONObject.class);
        final BasicDBObject restoredDbObject = MongoDBBase.fromJson(MongoDBBase.toJson(dbObject), BasicDBObject.class);
        for (final Document row : List.of(restored, new Document(restoredBson), new Document(restoredDbObject))) {
            assertEquals(id, row.get("_id"));
            assertEquals(account, MongoDBBase.readRow(row, Account.class));
        }
    }

    @Test
    void convertedValuesAndAnIdentifierRequireOnePassAndLeaveCallerFieldsAlone() {
        final CountingDocument doc = new CountingDocument();
        final var id = new ObjectId();
        doc.append("_id", id).append("amount", EXACT).append("amounts", List.of(4, 5)).append("unknown", false);
        final Receipt row = MongoDBBase.toEntity(doc, Receipt.class);
        assertEquals(id.toHexString(), row.getId());
        assertEquals(new BigDecimal(EXACT), row.amount);
        assertEquals(List.of(4L, 5L), row.amounts);
        assertEquals(1, doc.scans);
        assertEquals(EXACT, doc.get("amount"));
        assertEquals(List.of(4, 5), doc.get("amounts"));
        assertInstanceOf(ObjectId.class, doc.get("_id"));
    }

    public abstract static class AbstractLeaf {
        public long id;
    }

    public static class Wrapper {
        public AbstractLeaf item;
    }

    @Test
    void abstractBeansWithoutABuilderFailAtTheRootAndInAnEmbeddedDocument() {
        final Document fields = new Document("id", 3);
        assertThrows(UnsupportedOperationException.class, () -> MongoDBBase.toEntity(fields, AbstractLeaf.class));
        assertThrows(UnsupportedOperationException.class, () -> MongoDBBase.toEntity(new Document("item", fields), Wrapper.class));
    }

    public static final class ConcreteLeaf extends AbstractLeaf {
    }

    @Entity
    public interface LeafView {
        long getId();

        void setId(long id);
    }

    public record AbstractContainers(Optional<AbstractLeaf> item, List<AbstractLeaf> items, Map<String, AbstractLeaf> byName, AbstractLeaf[] array,
            List<LeafView> views) {
    }

    @Test
    void abstractBeanContainersFailDuringDecodingWhenAnEmbeddedDocumentNeedsAnInstance() {
        final var leaf = new Document("id", 3);
        for (final var row : List.of(new Document("item", leaf), new Document("item", Optional.of(leaf)), new Document("items", leaf),
                new Document("items", List.of(leaf)), new Document("byName", new Document("name", leaf)), new Document("array", List.of(leaf)),
                new Document("views", List.of(leaf)))) {
            assertThrows(UnsupportedOperationException.class, () -> MongoDBBase.toEntity(row, AbstractContainers.class), row::toString);
        }
    }

    public interface Marker {
    }

    public record Interfaces(CharSequence plain, List<CharSequence> text, Optional<CharSequence> optional, Map<CharSequence, CharSequence> names,
            CharSequence[] array, List<Marker> items, Optional<Marker> item, Map<String, Marker> byName, Map<Marker, String> byMarker) {
    }

    @Test
    void interfaceContentsUseTheSameConversionAsAPlainProperty() {
        final var existing = new StringBuilder("unchanged");
        final var input = new Document("plain", 3).append("text", List.of(existing, 3))
                .append("optional", 3)
                .append("names", Map.of(3, 3))
                .append("array", List.of(3));
        final Interfaces result = MongoDBBase.toEntity(input, Interfaces.class);
        assertEquals("3", result.plain());
        assertSame(existing, result.text().getFirst());
        assertEquals(result.plain(), result.text().getLast());
        assertEquals(Optional.of("3"), result.optional());
        assertEquals(Map.of("3", "3"), result.names());
        assertEquals(result.plain(), result.array()[0]);
        assertEquals(Map.of(3, 3), input.get("names"));
    }

    @Test
    void unsupportedInterfacesRejectIncompatibleMembersWhileReadingTheDocument() {
        final var marker = new Marker() {
        };
        final var doc = new Document("field", 1);
        for (final var row : List.of(new Document("items", List.of(marker, doc)), new Document("items", List.of(1)), new Document("item", "x"),
                new Document("item", Optional.of(doc)), new Document("byName", Map.of("a", doc)), new Document("byMarker", Map.of("a", "b")))) {
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(row, Interfaces.class), row::toString);
        }
        final var compatible = new Document("items", Arrays.asList(null, marker)).append("item", Optional.of(marker)).append("byName", Map.of("a", marker));
        final var decoded = MongoDBBase.toEntity(compatible, Interfaces.class);
        assertNull(decoded.items().getFirst());
        assertSame(marker, decoded.items().getLast());
        assertSame(marker, decoded.item().orElseThrow());
        assertSame(marker, decoded.byName().get("a"));
    }

    public static class AbstractValues {
        public List<InputStream> streams;
        public List<CharSequence> text;
        public Optional<List<CharSequence>> wrapped;
        public Optional<CharSequence> optional;
        public List<Marker> items;
    }

    @Test
    void mutablePropertiesAlsoConvertAbstractElementsAndStoredText() throws IOException {
        final byte[] bytes = { 65, 66 };
        final var text = "[3, \"four\"]";
        final var input = new Document("streams", List.of(bytes)).append("text", text).append("wrapped", text).append("optional", 5);
        final var result = MongoDBBase.toEntity(input, AbstractValues.class);
        try (InputStream stream = result.streams.getFirst()) {
            assertArrayEquals(bytes, stream.readAllBytes());
        }
        // A plain CharSequence accepts a literal string. Wrapped lists read the codec's JSON array.
        assertEquals(List.of(text), result.text);
        assertEquals(Optional.of(List.of("3", "four")), result.wrapped);
        assertEquals(Optional.of("5"), result.optional);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("items", List.of(1)), AbstractValues.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("items", "[1]"), AbstractValues.class));
    }

    public record DeclaredLeaf(@JsonXmlField(type = "com.landawn.abacus.da.mongodb.MongoBeanReadTest$ConcreteLeaf") AbstractLeaf item, List<Object> raw) {
    }

    @Test
    void matchingImplementationsExplicitOverridesAndUntypedMembersStayReadable() {
        final var leaf = new ConcreteLeaf();
        final var row = new Document("item", leaf).append("items", Arrays.asList(null, leaf)).append("byName", Map.of("name", leaf));
        final var result = MongoDBBase.toEntity(row, AbstractContainers.class);
        assertSame(leaf, result.item().orElseThrow());
        assertNull(result.items().getFirst());
        assertSame(leaf, result.items().getLast());
        assertSame(leaf, result.byName().get("name"));

        final var doc = new Document("id", 3);
        final var explicit = MongoDBBase.toEntity(new Document("item", doc).append("raw", List.of(doc)), DeclaredLeaf.class);
        assertEquals(3L, assertInstanceOf(ConcreteLeaf.class, explicit.item()).id);
        assertSame(doc, explicit.raw().getFirst());
    }

    private static class CountingDocument extends Document {
        private static final long serialVersionUID = 1L;
        int scans;

        @Override
        public Set<Map.Entry<String, Object>> entrySet() {
            scans++;
            return super.entrySet();
        }
    }

    public static class Receipt {
        private String id;
        public Number amount;
        public List<Long> amounts;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }
    }

    public record Code(@Column(name = "UPC") String text, @Column(name = "upc") Number value) {
    }

    public record Swapped(@Column(name = "right") String left, @Column(name = "left") String right) {
    }

    public static class Columns {
        public MutableCode column;
        public MutableCode other;
    }

    public static class MutableCode {
        @Column(name = "UPC")
        public String text;
        @Column(name = "upc")
        public Number value;
    }

    public static class Leaf {
        public Number num;
    }

    public static class Family {
        public ReadOnly child;
        public List<ReadOnly> children;
    }

    @Entity
    @AccessFieldByMethod
    public static class ReadOnly {
        private final Leaf item = new Leaf();
        private String label;

        public Leaf getMissing() {
            return null;
        }

        public List<Leaf> getMissingRows() {
            return null;
        }

        public Leaf getPresent() {
            return item;
        }

        public Leaf getOptional() {
            return "open".equals(label) ? item : null;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }
}
