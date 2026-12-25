/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SequencedSet;
import java.util.Set;
import java.util.TimeZone;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;

import org.bson.BasicBSONObject;
import org.bson.BsonDocument;
import org.bson.BsonString;
import org.bson.Document;
import org.bson.types.Binary;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.annotation.AccessFieldByMethod;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.da.Account;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.da.entity.AccountContact;
import com.landawn.abacus.da.entity.AccountDevice;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.Beans;
import com.landawn.abacus.util.TypeReference;
import com.mongodb.BasicDBObject;

import lombok.Data;

/**
 * Unit tests for {@link MongoDBBase#toEntity}, covering null/invalid targets, bean & record reading,
 * read-only & computed properties, abstract/interface types, strict boolean conversion, {@code Number} text,
 * source-document immutability, recursive/cyclic guards, and the full BSON-kind-by-position matrix.
 */
@SuppressWarnings("serial")
class MongoDBBaseEntityMappingTest extends TestBase {

    private static final String EXACT = "1.00000000000000001";

    // ---- Validation, null documents & rejected target classes ----

    @Test
    void toEntityRejectsNullScalarAbstractAndMapTargets() {
        final Document doc = new Document("name", "Ada");
        assertNull(MongoDBBase.toEntity(null, SimpleEntity.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(doc, null));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(null, null));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(doc, String.class));
        assertThrows(UnsupportedOperationException.class, () -> MongoDBBase.toEntity(doc, AbstractBean.class));

        final Document mapDoc = new Document("owner", "x").append("a", 1);
        assertAll(
                () -> assertTrue(assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(mapDoc, AnnotatedEntityMap.class)).getMessage()
                        .contains("toMap")),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(mapDoc, AnnotatedOwnedMap.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(mapDoc, HashMap.class)),
                () -> assertNull(MongoDBBase.toEntity(null, AnnotatedOwnedMap.class)),
                () -> assertEquals(new LinkedHashMap<>(mapDoc), MongoDBBase.readRow(mapDoc, AnnotatedOwnedMap.class)),
                () -> assertEquals(List.of(new LinkedHashMap<>(mapDoc)),
                        MongoDBBase.toList(MongoDBBaseTestFixtures.iterableOf(List.of(mapDoc)), AnnotatedOwnedMap.class)));
    }

    @Test
    void parameterizedNonBeanHasNoPropertyConversions() throws Exception {
        final Method propConversions = MongoDBBase.class.getDeclaredMethod("propConversions", Type.class);
        propConversions.setAccessible(true);
        assertNull(propConversions.invoke(null, createType(new TypeReference<List<String>>() {
        })));
    }

    // ---- Core bean & record reading, column names & read-only properties ----

    @Test
    void toEntitySkipsReadOnlyComputedAndNullKeyedPropertiesAndKeepsUnfetchedDefaults() {
        final GetterOnlyEntity computed = MongoDBBase.toEntity(new Document("code", 7L).append("_id", "x"), GetterOnlyEntity.class);
        assertNotNull(computed);
        assertEquals(1L, computed.getCode());
        assertEquals(new Document("code", 1L), MongoDBBase.toDocument(computed));

        final UnsupportedOperationException fieldBacked = assertThrows(UnsupportedOperationException.class,
                () -> MongoDBBase.toEntity(new Document("code", 7L), GetterOnlyFieldEntity.class));
        assertEquals("No all arguments constructor found in class: " + GetterOnlyFieldEntity.class.getCanonicalName(), fieldBacked.getMessage());

        final InitializedEntity init = MongoDBBase.toEntity(new Document("_id", new ObjectId(MongoDBBaseTestFixtures.SAMPLE_OID_HEX)).append("name", "n"),
                InitializedEntity.class);
        assertAll(() -> assertEquals("n", init.getName()), () -> assertEquals("active", init.getStatus()), () -> assertEquals(0, init.getCount()));

        assertAll(() -> {
            final MethodAccessEntity entity = MongoDBBase.toEntity(new Document("name", "x").append("codes", List.of("abc")), MethodAccessEntity.class);
            assertEquals("x", entity.getName());
            assertEquals(0, entity.getCodes().length);
        }, () -> {
            final MethodAccessEntity entity = MongoDBBase.toEntity(new Document("name", "y").append("nums", List.of("abc")), MethodAccessEntity.class);
            assertEquals("y", entity.getName());
            assertTrue(entity.getNums().isEmpty());
        });

        final List<String> badBinaryText = Collections.singletonList("x");
        assertAll(java.util.stream.Stream.of("bytes", "buffer", "chunks", "buffers").map(prop -> () -> {
            final ReadOnlyBinaryEntity entity = MongoDBBase.toEntity(new Document("name", prop).append(prop, badBinaryText), ReadOnlyBinaryEntity.class);
            assertEquals(prop, entity.getName(), prop);
            assertArrayEquals(new byte[] { 1 }, entity.getBytes(), prop);
            assertEquals(0, entity.getChunks().length, prop);
        }));
        assertArrayEquals(new byte[] { 7 }, MongoDBBase.toEntity(new Document("data", new Binary(new byte[] { 7 })), ReadOnlyBinaryEntity.class).getData());

        final ReadOnlyContainerEntity readOnly = MongoDBBase.toEntity(new Document("name", "n").append("computed", List.of("zz")),
                ReadOnlyContainerEntity.class);
        assertEquals("n", readOnly.getName());
        assertEquals(List.of(1L), readOnly.getComputed());

        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("id", "abc"), IntIdEntity.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("longs", List.of("abc")), NamesAndLongsEntity.class));

        final List<Object> nullKeyValues = Arrays.asList(new Binary(new byte[] { 1 }), new byte[] { 1 }, ByteBuffer.wrap(new byte[] { 1 }),
                new Document("a", 1), list(1), new Object[] { 1 }, new Date(0), 1, "x");
        assertAll(nullKeyValues.stream().map(value -> (Executable) () -> {
            final Document row = new Document("names", list("x"));
            row.put(null, value);
            assertEquals(List.of("x"), MongoDBBase.toEntity(row, NamesAndLongsEntity.class).getNames(), value.getClass().getName());
        }));
        final Document childWithNullKey = new Document("name", "a");
        childWithNullKey.put(null, list(1));
        assertEquals("a", MongoDBBase.toEntity(new Document("children", list(childWithNullKey)), NamesAndLongsEntity.class).getChildren().get(0).getName());
    }

    @Test
    void readOnlyIntermediatesColumnNamesSelfReferencesAndSinglePassReads() {
        final Document input = new Document("missing.num", false).append("missingRows.num", false).append("label", "ok").append("present.num", EXACT);
        final ReadOnly row = MongoDBBase.toEntity(input, ReadOnly.class);
        assertEquals("ok", row.getLabel());
        assertNull(row.getMissing());
        assertNull(row.getMissingRows());
        assertEquals(new BigDecimal(EXACT), row.getPresent().num);
        assertEquals(EXACT, input.get("present.num"));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("present.num", false), ReadOnly.class));

        final Family family = MongoDBBase.toEntity(new Document("child.missing.num", false).append("children.missing.num", false), Family.class);
        assertNull(family.child);
        assertNull(family.children);

        assertNull(MongoDBBase.toEntity(new Document("optional.num", false).append("label", "open"), ReadOnly.class).getOptional().num);
        assertEquals(new BigDecimal(EXACT),
                MongoDBBase.toEntity(new Document("label", "open").append("optional.num", EXACT), ReadOnly.class).getOptional().num);

        final Document fields = new Document("UPC", "top").append("upc", EXACT);
        assertEquals(new Code("top", new BigDecimal(EXACT)), MongoDBBase.toEntity(fields, Code.class));
        final Columns cols = MongoDBBase.toEntity(new Document("column", fields).append("other.upc", EXACT).append("other.UPC", "nested"), Columns.class);
        assertEquals("top", cols.column.text);
        assertEquals(new BigDecimal(EXACT), cols.column.value);
        assertEquals("nested", cols.other.text);
        assertEquals(new BigDecimal(EXACT), cols.other.value);

        final List<?> rows = Arrays.asList(fields, new Document("upc", "8"), null, new Code("last", 9));
        for (final List<String> names : List.of(List.of("UPC", "upc"), List.of("upc", "UPC"))) {
            final var ds = MongoDBBase.extractData(names, rows, Code.class);
            assertEquals(names, ds.columnNames());
            assertEquals(Arrays.asList("top", null, null, "last"), ds.getColumn("UPC"));
            assertEquals(Arrays.asList(new BigDecimal(EXACT), 8, null, 9), ds.getColumn("upc"));
        }
        assertEquals(List.of(8), MongoDBBase.extractData(List.of("upc"), List.of(rows.get(1)), Code.class).getColumn("upc"));

        final List<String> select = List.of("upc", "value", "absent");
        final List<?> mixedRows = List.of(new Code("a", 7), new Object[] { "x", "y", "z" });
        final var mixedDs = MongoDBBase.extractData(select, mixedRows, Code.class);
        assertEquals(List.of(7, "x"), mixedDs.getColumn("upc"));
        assertEquals(List.of(7, "y"), mixedDs.getColumn("value"));
        assertEquals(Arrays.asList(null, "z"), mixedDs.getColumn("absent"));
        assertEquals(List.of(7), MongoDBBase.extractData(List.of("upc"), mixedRows.subList(0, 1), Object.class).getColumn("upc"));
        assertEquals(List.of(1, 7), MongoDBBase.extractData(List.of(new Document("upc", 1), mixedRows.getFirst()), Object.class).getColumn("upc"));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(Arrays.asList("upc", null), List.of(mixedRows.getFirst()), Code.class));

        final var swapped = new Swapped("a", "b");
        assertEquals(swapped, MongoDBBase.toEntity(MongoDBBase.toDocument(swapped), Swapped.class));
        assertEquals(swapped, MongoDBBase.toEntity(new Document("right", "b").append("left", "a"), Swapped.class));

        final CountingDocument doc = new CountingDocument();
        final var id = new ObjectId();
        doc.append("_id", id).append("amount", EXACT).append("amounts", List.of(4, 5)).append("unknown", false);
        final Receipt receipt = MongoDBBase.toEntity(doc, Receipt.class);
        assertEquals(id.toHexString(), receipt.getId());
        assertEquals(new BigDecimal(EXACT), receipt.amount);
        assertEquals(List.of(4L, 5L), receipt.amounts);
        assertEquals(1, doc.scans);
        assertEquals(EXACT, doc.get("amount"));
        assertEquals(List.of(4, 5), doc.get("amounts"));
        assertInstanceOf(ObjectId.class, doc.get("_id"));

        final ColumnNamedEntity named = MongoDBBase.toEntity(new Document("child_nums", list(1)), ColumnNamedEntity.class);
        assertEquals(Long.class, named.getChildNums().get(0).getClass());

        final Document tree = new Document("name", "root")
                .append("children", list(new Document("name", "c").append("children", list(new Document("name", "gc")))))
                .append("byName", new Document("x", new Document("name", "px")));
        final TreeNode root = MongoDBBase.toEntity(tree, TreeNode.class);
        assertEquals("gc", root.getChildren().get(0).getChildren().get(0).getName());
        assertEquals("px", root.getByName().get("x").getName());

        final Date day = new Date(LocalDate.of(2024, 1, 2).atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli());
        final DayRecord dayRecord = MongoDBBase.toEntity(new Document("name", "r").append("nums", list(1)).append("day", day), DayRecord.class);
        assertEquals(List.of(1L), dayRecord.nums());
        assertEquals(LocalDate.of(2024, 1, 2), dayRecord.day());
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

    // ---- Abstract beans, interfaces & explicit @JsonXmlField overrides ----

    @Test
    void abstractBeansAndInterfacesHandleDecodingRejectionAndOverrides() throws IOException {
        final Document fields = new Document("id", 3);
        assertThrows(UnsupportedOperationException.class, () -> MongoDBBase.toEntity(fields, AbstractLeaf.class));
        assertThrows(UnsupportedOperationException.class, () -> MongoDBBase.toEntity(new Document("item", fields), LeafWrapper.class));

        for (final var row : List.of(new Document("item", fields), new Document("item", Optional.of(fields)), new Document("items", fields),
                new Document("items", List.of(fields)), new Document("byName", new Document("name", fields)), new Document("array", List.of(fields)),
                new Document("views", List.of(fields)))) {
            assertThrows(UnsupportedOperationException.class, () -> MongoDBBase.toEntity(row, AbstractContainers.class), row::toString);
        }

        final var existing = new StringBuilder("unchanged");
        final var ifaceInput = new Document("plain", 3).append("text", List.of(existing, 3))
                .append("optional", 3)
                .append("names", Map.of(3, 3))
                .append("array", List.of(3));
        final Interfaces result = MongoDBBase.toEntity(ifaceInput, Interfaces.class);
        assertEquals("3", result.plain());
        assertSame(existing, result.text().getFirst());
        assertEquals(result.plain(), result.text().getLast());
        assertEquals(Optional.of("3"), result.optional());
        assertEquals(Map.of("3", "3"), result.names());
        assertEquals(result.plain(), result.array()[0]);
        assertEquals(Map.of(3, 3), ifaceInput.get("names"));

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

        final byte[] bytes = { 65, 66 };
        final var text = "[3, \"four\"]";
        final var mutableResult = MongoDBBase
                .toEntity(new Document("streams", List.of(bytes)).append("text", text).append("wrapped", text).append("optional", 5), AbstractValues.class);
        try (InputStream stream = mutableResult.streams.getFirst()) {
            assertArrayEquals(bytes, stream.readAllBytes());
        }
        assertEquals(List.of(text), mutableResult.text);
        assertEquals(Optional.of(List.of("3", "four")), mutableResult.wrapped);
        assertEquals(Optional.of("5"), mutableResult.optional);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("items", List.of(1)), AbstractValues.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("items", "[1]"), AbstractValues.class));

        final var leaf = new ConcreteLeaf();
        final var matchingRow = new Document("item", leaf).append("items", Arrays.asList(null, leaf)).append("byName", Map.of("name", leaf));
        final var matchingResult = MongoDBBase.toEntity(matchingRow, AbstractContainers.class);
        assertSame(leaf, matchingResult.item().orElseThrow());
        assertNull(matchingResult.items().getFirst());
        assertSame(leaf, matchingResult.items().getLast());
        assertSame(leaf, matchingResult.byName().get("name"));

        final var explicit = MongoDBBase.toEntity(new Document("item", fields).append("raw", List.of(fields)), DeclaredLeaf.class);
        assertEquals(3L, assertInstanceOf(ConcreteLeaf.class, explicit.item()).id);
        assertSame(fields, explicit.raw().getFirst());
    }

    // ---- Records, strict booleans, Number text & source immutability ----

    @Test
    void toEntityConvertsRecordComponentsNestedRecordsAndBlankListText() {
        final Date day = new Date(LocalDate.of(2024, 1, 2).atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli());
        final ObjectId id = new ObjectId(MongoDBBaseTestFixtures.SAMPLE_OID_HEX);
        final Document row = new Document("primitiveLong", 1).append("boxedLong", 2)
                .append("ratio", 3)
                .append("small", 4)
                .append("day", day)
                .append("at", day)
                .append("color", "GREEN")
                .append("amount", Decimal128.parse("1.10"))
                .append("blob", new Binary(new byte[] { 7 }))
                .append("text", id);

        final ScalarRecord record = MongoDBBase.toEntity(row, ScalarRecord.class);
        assertEquals(1L, record.primitiveLong());
        assertEquals(Long.valueOf(2L), record.boxedLong());
        assertEquals(3.0, record.ratio());
        assertEquals((short) 4, record.small());
        assertEquals(LocalDate.of(2024, 1, 2), record.day());
        assertEquals(day.toInstant(), record.at());
        assertEquals(Color.GREEN, record.color());
        assertEquals(new BigDecimal("1.10"), record.amount());
        assertArrayEquals(new byte[] { 7 }, record.blob());
        assertEquals(MongoDBBaseTestFixtures.SAMPLE_OID_HEX, record.text());
        assertEquals(Integer.valueOf(2), row.get("boxedLong"));

        final ScalarRecord sparse = MongoDBBase.toEntity(new Document("boxedLong", null).append("ratio", 2), ScalarRecord.class);
        assertEquals(0L, sparse.primitiveLong());
        assertNull(sparse.boxedLong());
        assertEquals(2.0, sparse.ratio());
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("boxedLong", "abc"), ScalarRecord.class));

        final Document inner = new Document("name", "i").append("n", 5);
        final OuterRecord outer = MongoDBBase.toEntity(new Document("title", "t").append("inner", inner)
                .append("inners", list(inner, null))
                .append("byName", new Document("k", inner))
                .append("box", new Document("name", "b").append("value", 6))
                .append("boxes", list(new Document("name", "c").append("value", 7))), OuterRecord.class);
        assertEquals(Long.valueOf(5L), outer.inner().n());
        assertEquals(Long.valueOf(5L), outer.inners().get(0).n());
        assertNull(outer.inners().get(1));
        assertEquals(Long.valueOf(5L), outer.byName().get("k").n());
        assertEquals(Long.valueOf(6L), outer.box().value());
        assertEquals(Long.valueOf(7L), outer.boxes().get(0).value());

        final RecordHolderEntity holder = MongoDBBase.toEntity(new Document("inner", inner).append("inners", list(inner)), RecordHolderEntity.class);
        assertEquals(Long.valueOf(5L), holder.getInner().n());
        assertEquals(Long.valueOf(5L), holder.getInners().get(0).n());

        final RecordWithLists blank = MongoDBBase.toEntity(new Document("ints", "").append("bufs", "   ").append("strings", ""), RecordWithLists.class);
        assertNull(blank.ints());
        assertNull(blank.bufs());
        assertEquals(List.of(""), blank.strings());

        final RecordWithLists populated = MongoDBBase.toEntity(new Document("ints", "7").append("bufs", "AQID").append("strings", "hi"), RecordWithLists.class);
        assertEquals(List.of(7), populated.ints());
        assertEquals(1, populated.bufs().size());
        final ByteBuffer buf = populated.bufs().get(0);
        final byte[] bytes = new byte[buf.remaining()];
        buf.get(bytes);
        assertArrayEquals(new byte[] { 1, 2, 3 }, bytes);
        assertEquals(List.of("hi"), populated.strings());

        final Map<String, Object> metadata = Map.of("code", List.of(1, "x"));
        final Event event = MongoDBBase.toEntity(new Document("numbers", "[-2, null, 5]").append("metadata", metadata), Event.class);
        assertArrayEquals(new Integer[] { -2, null, 5 }, event.numbers);
        assertSame(metadata, event.metadata);
    }

    @Test
    void toEntityConvertsBooleanPropertiesOnlyFromDocumentedValues() {
        final List<Object[]> accepted = List.of(new Object[] { "", false }, new Object[] { "  ", false }, new Object[] { " Y ", true },
                new Object[] { "TRUE", true }, new Object[] { "n", false }, new Object[] { -1, false }, new Object[] { 1, true }, new Object[] { 0, false },
                new Object[] { true, true }, new Object[] { false, false }, new Object[] { "1", true }, new Object[] { "-1", false },
                new Object[] { "FaLsE", false }, new Object[] { (short) 1, true }, new Object[] { (byte) -1, false }, new Object[] { (short) 0, false });
        final List<Object> rejected = List.of("yes", 2, 1L, 1.0d, Decimal128.parse("1"), "1.0", "2", (short) 2, (byte) 2);

        for (final Object[] c : accepted) {
            final Flags flags = MongoDBBase.toEntity(new Document("wrapped", c[0]).append("primitive", c[0]), Flags.class);
            assertEquals(c[1], flags.getWrapped(), "Boolean property from " + c[0]);
            assertEquals(c[1], flags.isPrimitive(), "boolean property from " + c[0]);
        }

        for (final Object value : rejected) {
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("wrapped", value), Flags.class), String.valueOf(value));
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("primitive", value), Flags.class), String.valueOf(value));
        }
    }

    @Test
    void numberPropertiesRecordsScalarsAndSourceDocumentImmutability() {
        final NumberHolder holder = new NumberHolder();
        holder.setNum(new BigInteger("12345678901234567890"));
        holder.setNums(List.of(new BigInteger("5"), 7L));
        holder.setByName(Map.of("k", new BigInteger("9")));

        final Document stored = MongoDBBaseTestFixtures.roundTripDocument(MongoDBBase.toDocument(holder));
        assertEquals("12345678901234567890", stored.get("num"));

        final NumberHolder back = MongoDBBase.toEntity(stored, NumberHolder.class);
        assertEquals(new BigInteger("12345678901234567890"), back.getNum());
        assertEquals(List.of(5, 7L), back.getNums());
        assertEquals(9, back.getByName().get("k"));

        final NumberRecord rec = MongoDBBase.toEntity(new Document("n", "11").append("name", "a"), NumberRecord.class);
        assertEquals(11, rec.n());
        assertEquals("a", rec.name());

        assertEquals(5, (Object) MongoDBBase.readRow(new Document("n", "5"), Number.class));
        assertEquals(new BigInteger("98765432109876543210"), MongoDBBase.convertBsonValue("98765432109876543210", Number.class));
        assertEquals(1.5, MongoDBBase.convertBsonValue("1.5", Number.class));
        assertThrows(NumberFormatException.class, () -> MongoDBBase.convertBsonValue("abc", Number.class));

        final ObjectId id = new ObjectId();
        final List<Document> addresses = new ArrayList<>(List.of(new Document("city", "NYC")));
        final Document doc = new Document("_id", id).append("addresses", addresses).append("age", 3);
        final Document snapshot = new Document(new LinkedHashMap<>(doc));

        final Person person = MongoDBBase.toEntity(doc, Person.class);
        assertEquals(id.toHexString(), person.getId());
        assertEquals("NYC", person.getAddresses().get(0).getCity());
        assertEquals(3L, person.getAge());
        assertEquals(snapshot, doc);
        assertSame(addresses, doc.get("addresses"));
        assertInstanceOf(Document.class, addresses.get(0));

        final Document inner = new Document("city", "LA");
        final Document outer = new Document("addresses", List.of(inner));
        assertEquals("LA", MongoDBBase.toEntity(outer, Person.class).getAddresses().get(0).getCity());
        assertEquals(new Document("city", "LA"), inner);
        assertInstanceOf(Document.class, ((List<?>) outer.get("addresses")).get(0));
    }

    // ---- Recursive & cyclic conversion guards ----

    @Test
    void recursiveTypesAndCyclicGraphsAreRejectedWhileFiniteAndSharedDagsSucceed() {
        for (final Class<?> type : List.of(IterableBranch.class, WrappedBranch.class)) {
            final var failure = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(7, type));
            assertTrue(failure.getMessage().contains("without end"), failure::getMessage);
        }
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("values", 7), WrappedRoot.class));

        final var finiteRoot = MongoDBBase.toEntity(new Document("values", List.of(List.of(List.of()))), WrappedRoot.class);
        assertTrue(finiteRoot.values().getFirst().orElseThrow().iterator().next().isEmpty());
        assertEquals(List.of(List.of(List.of())), MongoDBBase.convertBsonValue(List.of(List.of(List.of())), IterableBranch.class));

        final Document first = new Document("name", "a");
        final Document second = new Document("name", "b").append("child", first);
        first.put("child", second);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(first, Node.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(first, MutableNode.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(first, Node.class));

        first.remove("child");
        assertEquals("a", MongoDBBase.toEntity(second, Node.class).child().name());
        assertNull(MongoDBBase.toEntity(first, MutableNode.class).getChild());

        final Document cyclicMap = new Document();
        cyclicMap.put("self", cyclicMap);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(cyclicMap, RecursiveMap.class));

        final List<Object> cyclicList = new ArrayList<>();
        cyclicList.add(cyclicList);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(cyclicList, RecursiveList.class));
        final Object[] cyclicArray = new Object[1];
        cyclicArray[0] = cyclicArray;
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("values", cyclicArray), ListRoot.class));

        final Document indexNode = new Document();
        indexNode.put("byName", Map.of("loop", List.of(indexNode)));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(indexNode, Index.class));

        final Document sharedChild = new Document("name", "item");
        final Pair pair = MongoDBBase.toEntity(
                new Document("left", sharedChild).append("right", sharedChild).append("children", List.of(sharedChild, sharedChild)).append("one", sharedChild),
                Pair.class);
        final Node expected = new Node("item", null);
        assertEquals(expected, pair.left());
        assertEquals(expected, pair.right());
        assertEquals(List.of(expected, expected), pair.children());
        assertEquals(List.of(expected), pair.one());

        final Document selfArrayRow = new Document();
        selfArrayRow.put("children", selfArrayRow);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(selfArrayRow, ArrayNode.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(selfArrayRow, ArrayNode[].class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(selfArrayRow, OptionalNode.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(selfArrayRow, CollectionNode.class));
        selfArrayRow.put("children", new Document("name", "child"));
        assertEquals("child", MongoDBBase.toEntity(selfArrayRow, ArrayNode.class).children()[0].name());
        assertEquals("child", MongoDBBase.toEntity(selfArrayRow, CollectionNode.class).children().getFirst().name());

        Object level = MongoDBBase.toEntity(new Document("chain", 7), Finite.class).chain();
        for (int i = 0; i < 17; i++) {
            level = ((List<?>) level).getFirst();
        }
        assertEquals(7L, level);
    }

    // ---- Full BSON value kind x position conversion matrix ----

    @Test
    void toEntityConvertsEveryBsonValueKindAtEveryPosition() {
        final List<MxKind> kinds = mxKinds();
        final List<MxPosition> positions = mxPositions();
        final List<String> failures = new ArrayList<>();
        int cells = 0;

        for (final MxPosition position : positions) {
            for (final MxKind kind : kinds) {
                if (("prim".equals(kind.name()) && !position.primitiveAllowed()) || ("date".equals(kind.name()) && "X[] element".equals(position.name()))) {
                    continue;
                }

                cells++;
                final String expected = mxDescribe(kind.expected());
                String actual;
                try {
                    final Object entity = MongoDBBase.toEntity(position.document().apply(kind.name(), kind.stored().get()),
                            position.rowType().apply(kind.name()));
                    actual = mxDescribe(position.read().apply(entity, kind.name()));
                } catch (final RuntimeException e) {
                    actual = e.getClass().getSimpleName() + ": " + e.getMessage();
                }

                if (!expected.equals(actual)) {
                    failures.add(kind.name() + " @ " + position.name() + ": expected " + expected + " but was " + actual);
                }
            }
        }

        assertEquals(positions.size() * (kinds.size() - 1) + 5 - 1, cells);
        assertTrue(failures.isEmpty(), failures.size() + " of " + cells + " cells failed:\n" + String.join("\n", failures));
    }

    @Test
    void toEntityCoversSpecialBeanMetaWriteOnlyEpochOverflowIterableBsonMapAndRecursiveBounds() throws Exception {
        // beanReadMetaPool: @Entity Map subclass (L516) and non-bean Beans.isBeanClass type without type params (L523)
        final Method propConversions = MongoDBBase.class.getDeclaredMethod("propConversions", Type.class);
        propConversions.setAccessible(true);
        assertNull(propConversions.invoke(null, createType(AnnotatedEntityMap.class)));
        assertNull(propConversions.invoke(null, createType(com.landawn.abacus.util.MutableBoolean.class)));
        final java.lang.reflect.Field beanReadMetaPoolField = MongoDBBase.class.getDeclaredField("beanReadMetaPool");
        beanReadMetaPoolField.setAccessible(true);
        @SuppressWarnings("unchecked")
        final ClassValue<Object> beanReadMetaPool = (ClassValue<Object>) beanReadMetaPoolField.get(null);
        assertNotNull(beanReadMetaPool.get(AnnotatedEntityMap.class));

        // Abstract bean with concrete props (no builder) hits mapDecodedProperties fallback (L3103)
        assertThrows(UnsupportedOperationException.class, () -> MongoDBBase.toEntity(new Document("name", "Ada"), AbstractConcretePropsBean.class));

        // Getter-only declaration (field == null, getMethod != null) hits propertyDeclaration getMethod branch (L4452)
        final WriteOnlyBean writeOnly = MongoDBBase.toEntity(new Document("onlySet", List.of(1, 2)).append("tag", "t"), WriteOnlyBean.class);
        assertEquals("t", writeOnly.getTag());
        assertEquals(List.of(1L, 2L), writeOnly.getOnlySet());

        // Epoch number overflow on Instant / Date property hits convertProperty epochNumberClass branch (L3342)
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("inst", Double.NaN), EpochBean.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("date", 1e300), EpochBean.class));

        // byte[] property variants (L3328): Binary, ByteBuffer, Collection, Object[], String
        final byte[] expectedBytes = new byte[] { 1, 2 };
        assertArrayEquals(expectedBytes, MongoDBBase.toEntity(new Document("data", new Binary(expectedBytes)), BytesBean.class).getData());
        assertArrayEquals(expectedBytes, MongoDBBase.toEntity(new Document("data", ByteBuffer.wrap(expectedBytes)), BytesBean.class).getData());
        assertArrayEquals(expectedBytes, MongoDBBase.toEntity(new Document("data", List.of((byte) 1, (byte) 2)), BytesBean.class).getData());
        assertArrayEquals(expectedBytes, MongoDBBase.toEntity(new Document("data", new Object[] { 1, 2 }), BytesBean.class).getData());
        assertArrayEquals(expectedBytes, MongoDBBase.toEntity(new Document("data", "[1, 2]"), BytesBean.class).getData());
        assertArrayEquals(expectedBytes, MongoDBBase.toEntity(new Document("data", expectedBytes), BytesBean.class).getData());

        // SequencedSet<Object> with Optional (L3357), LongList with Optional (L3356), JSON Binary (L3368), Iterable<Long> (L3395)
        final SpecialPropsBean special = MongoDBBase.toEntity(new Document("rawSet", Optional.of("x")).append("longs", Optional.of(7)).append("items", 5),
                SpecialPropsBean.class);
        assertEquals(List.of(Optional.of("x")), new ArrayList<>(special.getRawSet()));
        assertEquals(List.of(7L), special.getLongs());
        assertEquals(List.of(5L), special.getItems());

        assertEquals(List.of(1L, 2L), MongoDBBase.toEntity(new Document("items", List.of(1L, 2L)), SpecialPropsBean.class).getItems());
        assertEquals(List.of(1L, 2L),
                MongoDBBase.toEntity(new Document("longs", new java.util.LinkedHashSet<>(List.of(1L, 2L))), SpecialPropsBean.class).getLongs());
        assertEquals(List.of(1L, 2L),
                MongoDBBase.toEntity(new Document("items", new java.util.LinkedHashSet<>(List.of(1L, 2L))), SpecialPropsBean.class).getItems());

        final SpecialPropsBean specialNull = MongoDBBase.toEntity(new Document("items", null), SpecialPropsBean.class);
        assertNull(specialNull.getItems());

        final JsonBinaryBean jsonBin = MongoDBBase.toEntity(new Document("bin", new Binary(expectedBytes)), JsonBinaryBean.class);
        assertArrayEquals(expectedBytes, jsonBin.getBin().getData());

        // Iterable<Long> as record component & nested in List hits toDeclaredType isIterableType (L3761, L3763)
        final IterableRec iterRec = MongoDBBase.toEntity(new Document("items", List.of(1, 2)).append("matrix", List.of(List.of(3, 4))), IterableRec.class);
        assertEquals(List.of(1L, 2L), iterRec.items());
        assertEquals(List.of(List.of(3L, 4L)), iterRec.matrix());

        // BsonDocument in record component/list & BsonDocument Type with empty parameterTypes hitting mapTypes.size() != 2 (L3915, L3916)
        final BsonDocRec bsonDocRec = MongoDBBase.toEntity(new Document("doc", new Document("a", 1)), BsonDocRec.class);
        assertEquals(new BsonDocument("a", new org.bson.BsonInt32(1)), bsonDocRec.doc());

        // Direct toDeclaredType with Iterable<Long> (L3761, L3763) and BsonDocument with 0 parameterTypes (L3915, L3916)
        final Method toDeclaredType = MongoDBBase.class.getDeclaredMethod("toDeclaredType", Object.class, Type.class, java.lang.reflect.Type.class);
        toDeclaredType.setAccessible(true);
        assertEquals(List.of(1L, 2L), toDeclaredType.invoke(null, List.of(1, 2), createType("java.lang.Iterable<java.lang.Long>"), null));
        @SuppressWarnings("unchecked")
        final Type<Object> zeroParamBsonDocType = org.mockito.Mockito.mock(Type.class);
        org.mockito.Mockito.doReturn(BsonDocument.class).when(zeroParamBsonDocType).javaType();
        org.mockito.Mockito.when(zeroParamBsonDocType.isMap()).thenReturn(true);
        org.mockito.Mockito.when(zeroParamBsonDocType.parameterTypes()).thenReturn(List.of());
        final BsonDocument rawBsonDoc = new BsonDocument("k", new BsonString("v"));
        assertSame(rawBsonDoc, toDeclaredType.invoke(null, rawBsonDoc, zeroParamBsonDocType, null));
        assertNull(MongoDBBase.boundReflectArgument(BsonDocument.class, 0));

        // Map subclass that is ALSO a bean instance hits toDeclaredElement cls.isInstance(element) (L4538, L4539)
        final MapSubBean mapSub = new MapSubBean();
        mapSub.setLabel("keep");
        final LeafListBean leafList = MongoDBBase.toEntity(new Document("leaves", List.of(mapSub)), LeafListBean.class);
        assertSame(mapSub, leafList.getLeaves().get(0));

        // BsonDocument element for a non-bean-row type.isBean() class (Code) hits beanFields !isBeanRowType (L6408, L6410)
        final BsonCodeListBean codeList = MongoDBBase.toEntity(new Document("codes", List.of(new BsonDocument("code", new BsonString("fn()")))),
                BsonCodeListBean.class);
        assertEquals(new org.bson.types.Code("fn()"), codeList.getCodes().get(0));

        // Colliding keys in a custom Map with empty keySet() hits storedKeyOf break & fallback return (L4079-4081, L4091)
        final Map<String, String> emptyKeySetCollidingMap = new java.util.AbstractMap<>() {
            @Override
            public Set<Entry<String, String>> entrySet() {
                return new java.util.AbstractSet<>() {
                    @Override
                    public java.util.Iterator<Entry<String, String>> iterator() {
                        return List.of(Map.entry("1", "a"), Map.entry("01", "b")).iterator();
                    }

                    @Override
                    public int size() {
                        return 2;
                    }
                };
            }

            @Override
            public Set<String> keySet() {
                return Collections.emptySet();
            }
        };
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("counts", emptyKeySetCollidingMap), IntKeyMapBean.class));

        // Rapidly growing generic collection hits TypeFactory >64-level RuntimeException in elementKind (L4799-4802)
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("deep", 1), DeepGrowHolder.class));

        // Unresolvable Iterable Type hits asListType failure (L4701)
        final Method asListType = MongoDBBase.class.getDeclaredMethod("asListType", Type.class);
        asListType.setAccessible(true);
        @SuppressWarnings("unchecked")
        final Type<Object> unresolvableIterable = org.mockito.Mockito.mock(Type.class);
        org.mockito.Mockito.doReturn(Iterable.class).when(unresolvableIterable).javaType();
        org.mockito.Mockito.when(unresolvableIterable.name()).thenReturn("java.lang.Iterable<Bad>");
        org.mockito.Mockito.when(unresolvableIterable.reflectType()).thenThrow(new IllegalStateException("unresolvable"));
        org.mockito.Mockito.when(unresolvableIterable.parameterTypes()).thenThrow(new IllegalStateException("unresolvable"));
        final java.lang.reflect.InvocationTargetException ite = assertThrows(java.lang.reflect.InvocationTargetException.class,
                () -> asListType.invoke(null, unresolvableIterable));
        assertInstanceOf(IllegalArgumentException.class, ite.getCause());

        // Getter-only narrowed type variable on builder & all-args immutable bean hits isNarrowedTypeVariable getMethod branch (L5136, L5140-5141)
        final BuiltGenericGetterSub built = MongoDBBase.toEntity(new Document("val", "hello"), BuiltGenericGetterSub.class);
        assertEquals("hello", built.getVal());
        final ImmutableGenericGetterSub immutableSub = MongoDBBase.toEntity(new Document("val", "world"), ImmutableGenericGetterSub.class);
        assertEquals("world", immutableSub.getVal());

        // Bound map classes with <Object, Object> and <Long, Object> hit involvesBoundContainer L4415
        final BoundMapVariantsHolder boundMaps = MongoDBBase.toEntity(new Document("objMap", Map.of("k", 1)).append("longKeyMap", Map.of("1", "v")),
                BoundMapVariantsHolder.class);
        assertEquals(1, boundMaps.getObjMap().get("k"));
        assertEquals("v", boundMaps.getLongKeyMap().get(1L));
    }

    // ---- Helpers & Fixtures ----

    private static Document box(final Object value) {
        return new Document("value", value);
    }

    private static List<Object> list(final Object... values) {
        return new ArrayList<>(Arrays.asList(values));
    }

    private record MxKind(String name, Supplier<Object> stored, Object expected) {
    }

    private record MxPosition(String name, boolean primitiveAllowed, Function<String, Class<?>> rowType, BiFunction<String, Object, Document> document,
            BiFunction<Object, String, Object> read) {
    }

    private static List<MxKind> mxKinds() {
        final ObjectId id = new ObjectId(MongoDBBaseTestFixtures.SAMPLE_OID_HEX);
        final long dayMillis = LocalDate.of(2024, 1, 2).atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli();
        final long dateTimeMillis = LocalDateTime.of(2024, 1, 2, 10, 30).toInstant(ZoneOffset.UTC).toEpochMilli();
        final long timeMillis = LocalTime.of(10, 30).toSecondOfDay() * 1000L;

        return Arrays.asList(new MxKind("lng", () -> 5, 5L), new MxKind("intg", () -> 7L, 7), new MxKind("dbl", () -> 3, 3.0d),
                new MxKind("flt", () -> 2.5d, 2.5f), new MxKind("dec", () -> Decimal128.parse("1.10"), new BigDecimal("1.10")),
                new MxKind("str", () -> id, MongoDBBaseTestFixtures.SAMPLE_OID_HEX), new MxKind("txt", () -> "t", "t"), new MxKind("oid", () -> id, id),
                new MxKind("bool", () -> Boolean.TRUE, Boolean.TRUE), new MxKind("day", () -> new Date(dayMillis), LocalDate.of(2024, 1, 2)),
                new MxKind("dt", () -> new Date(dateTimeMillis), LocalDateTime.of(2024, 1, 2, 10, 30)),
                new MxKind("tm", () -> new Date(timeMillis), LocalTime.of(10, 30)),
                new MxKind("inst", () -> new Date(dateTimeMillis), Instant.ofEpochMilli(dateTimeMillis)),
                new MxKind("date", () -> new Date(dateTimeMillis), new Date(dateTimeMillis)),
                new MxKind("blob", () -> new Binary(new byte[] { 1, 2 }), new byte[] { 1, 2 }),
                new MxKind("buf", () -> new Binary(new byte[] { 3 }), ByteBuffer.wrap(new byte[] { 3 })), new MxKind("color", () -> "GREEN", Color.GREEN),
                new MxKind("child", () -> new Document("name", "c").append("n", 1), mxChild("c", 1L)),
                new MxKind("longs", () -> list(1, 2L), Arrays.asList(1L, 2L)),
                new MxKind("counts", () -> new Document("a", 1), Collections.singletonMap("a", 1L)), new MxKind("prim", () -> 6, 6L));
    }

    private static List<MxPosition> mxPositions() {
        return Arrays.asList(new MxPosition("plain property", true, k -> MxPlain.class, (k, v) -> new Document(k, v), MongoDBBaseEntityMappingTest::mxProp),
                new MxPosition("property of a nested bean", true, k -> MxNested.class, (k, v) -> new Document("plain", new Document(k, v)),
                        (e, k) -> mxProp(mxProp(e, "plain"), k)),
                new MxPosition("List<X> element", false, k -> MxLists.class, (k, v) -> new Document(k, list(v)), (e, k) -> ((List<?>) mxProp(e, k)).get(0)),
                new MxPosition("Map<String, X> value", false, k -> MxMaps.class, (k, v) -> new Document(k, new Document("key", v)),
                        (e, k) -> ((Map<?, ?>) mxProp(e, k)).get("key")),
                new MxPosition("X[] element", false, k -> MxArrays.class, (k, v) -> new Document(k, list(v)), (e, k) -> ((Object[]) mxProp(e, k))[0]),
                new MxPosition("Box<X> property", false, k -> MxBoxes.class, (k, v) -> new Document(k, box(v)), (e, k) -> mxProp(mxProp(e, k), "value")),
                new MxPosition("List<Box<X>> element", false, k -> MxBoxLists.class, (k, v) -> new Document(k, list(box(v))),
                        (e, k) -> mxProp(((List<?>) mxProp(e, k)).get(0), "value")),
                new MxPosition("XBox extends Box<X> property", false, k -> MxBounds.class, (k, v) -> new Document(k, box(v)),
                        (e, k) -> mxProp(mxProp(e, k), "value")),
                new MxPosition("XBox extends Box<X> row type", false, k -> mxFieldType(MxBounds.class, k), (k, v) -> box(v), (e, k) -> mxProp(e, "value")),
                new MxPosition("record component", true, k -> MxRecord.class, (k, v) -> new Document(k, v), MongoDBBaseEntityMappingTest::mxProp),
                new MxPosition("record property of a bean", true, k -> MxNested.class, (k, v) -> new Document("record", new Document(k, v)),
                        (e, k) -> mxProp(mxProp(e, "record"), k)),
                new MxPosition("List<record> element", true, k -> MxNested.class, (k, v) -> new Document("records", list(new Document(k, v))),
                        (e, k) -> mxProp(((List<?>) mxProp(e, "records")).get(0), k)));
    }

    private static Object mxProp(final Object bean, final String propName) {
        return bean == null ? null : Beans.getPropValue(bean, propName);
    }

    private static Class<?> mxFieldType(final Class<?> cls, final String fieldName) {
        try {
            return cls.getDeclaredField(fieldName).getType();
        } catch (final NoSuchFieldException e) {
            throw new IllegalStateException(e);
        }
    }

    private static MxChild mxChild(final String name, final Long n) {
        final MxChild child = new MxChild();
        child.setName(name);
        child.setN(n);
        return child;
    }

    private static String mxDescribe(final Object value) {
        if (value == null) {
            return "null";
        } else if (value instanceof final byte[] bytes) {
            return "byte[]" + Arrays.toString(bytes);
        } else if (value instanceof final ByteBuffer buffer) {
            final byte[] bytes = new byte[buffer.remaining()];
            buffer.duplicate().get(bytes);
            return "ByteBuffer" + Arrays.toString(bytes);
        } else if (value instanceof final MxChild child) {
            return "MxChild(" + mxDescribe(child.getName()) + ", " + mxDescribe(child.getN()) + ")";
        } else if (value instanceof final Collection<?> values) {
            return "Collection" + values.stream().map(MongoDBBaseEntityMappingTest::mxDescribe).toList();
        } else if (value instanceof final Map<?, ?> values) {
            final List<String> entries = new ArrayList<>();
            values.forEach((k, v) -> entries.add(mxDescribe(k) + "=" + mxDescribe(v)));
            return "Map" + entries;
        } else if (value instanceof final Object[] values) {
            return "Object[]" + Arrays.stream(values).map(MongoDBBaseEntityMappingTest::mxDescribe).toList();
        }
        return value.getClass().getSimpleName() + ":" + value;
    }

    public static class SimpleEntity {
        private String id;
        private String name;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public abstract static class AbstractBean {
        public abstract String getName();

        public abstract void setName(String name);
    }

    @Entity
    public static class AnnotatedEntityMap extends LinkedHashMap<String, Object> {
    }

    @Entity
    public static class AnnotatedOwnedMap extends LinkedHashMap<String, Object> {
        private String owner;

        public String getOwner() {
            return owner;
        }

        public void setOwner(final String owner) {
            this.owner = owner;
        }
    }

    @Entity
    public static class GetterOnlyEntity {
        public Long getCode() {
            return 1L;
        }
    }

    @Entity
    public static class GetterOnlyFieldEntity {
        private final Long code = 1L;

        public Long getCode() {
            return code;
        }
    }

    public static class InitializedEntity {
        private String name;
        private String status = "active";
        private int count;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public String getStatus() {
            return status;
        }

        public void setStatus(final String status) {
            this.status = status;
        }

        public int getCount() {
            return count;
        }

        public void setCount(final int count) {
            this.count = count;
        }
    }

    @Entity
    @AccessFieldByMethod
    public static class MethodAccessEntity {
        private String name;
        private final Long[] codes = new Long[0];
        private final List<Long> nums = new ArrayList<>();

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public Long[] getCodes() {
            return codes;
        }

        public List<Long> getNums() {
            return nums;
        }
    }

    @Entity
    @AccessFieldByMethod
    public static class ReadOnlyBinaryEntity {
        private String name;
        private byte[] data;
        private final byte[] bytes = { 1 };
        private final ByteBuffer buffer = ByteBuffer.wrap(new byte[] { 2 });
        private final byte[][] chunks = {};
        private final ByteBuffer[] buffers = {};

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public byte[] getData() {
            return data;
        }

        public void setData(final byte[] data) {
            this.data = data;
        }

        public byte[] getBytes() {
            return bytes;
        }

        public ByteBuffer getBuffer() {
            return buffer;
        }

        public byte[][] getChunks() {
            return chunks;
        }

        public ByteBuffer[] getBuffers() {
            return buffers;
        }
    }

    public static class ReadOnlyContainerEntity {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public List<Long> getComputed() {
            return List.of(1L);
        }
    }

    public static class IntIdEntity {
        private int id;

        public int getId() {
            return id;
        }

        public void setId(final int id) {
            this.id = id;
        }
    }

    public static class NamesAndLongsEntity {
        private List<String> names;
        private List<Long> longs;
        private List<SimpleEntity> children;

        public List<String> getNames() {
            return names;
        }

        public void setNames(final List<String> names) {
            this.names = names;
        }

        public List<Long> getLongs() {
            return longs;
        }

        public void setLongs(final List<Long> longs) {
            this.longs = longs;
        }

        public List<SimpleEntity> getChildren() {
            return children;
        }

        public void setChildren(final List<SimpleEntity> children) {
            this.children = children;
        }
    }

    public static class ColumnNamedEntity {
        @Column("child_nums")
        private List<Long> childNums;

        public List<Long> getChildNums() {
            return childNums;
        }

        public void setChildNums(final List<Long> childNums) {
            this.childNums = childNums;
        }
    }

    public static class TreeNode {
        private String name;
        private List<TreeNode> children;
        private Map<String, TreeNode> byName;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public List<TreeNode> getChildren() {
            return children;
        }

        public void setChildren(final List<TreeNode> children) {
            this.children = children;
        }

        public Map<String, TreeNode> getByName() {
            return byName;
        }

        public void setByName(final Map<String, TreeNode> byName) {
            this.byName = byName;
        }
    }

    public record DayRecord(String name, List<Long> nums, LocalDate day) {
    }

    public abstract static class AbstractLeaf {
        public long id;
    }

    public static class LeafWrapper {
        public AbstractLeaf item;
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

    public interface Marker {
    }

    public record Interfaces(CharSequence plain, List<CharSequence> text, Optional<CharSequence> optional, Map<CharSequence, CharSequence> names,
            CharSequence[] array, List<Marker> items, Optional<Marker> item, Map<String, Marker> byName, Map<Marker, String> byMarker) {
    }

    public static class AbstractValues {
        public List<InputStream> streams;
        public List<CharSequence> text;
        public Optional<List<CharSequence>> wrapped;
        public Optional<CharSequence> optional;
        public List<Marker> items;
    }

    public record DeclaredLeaf(@JsonXmlField(type = "com.landawn.abacus.da.mongodb.MongoDBBaseEntityMappingTest$ConcreteLeaf") AbstractLeaf item,
            List<Object> raw) {
    }

    private static class CountingDocument extends Document {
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

    public enum Color {
        RED, GREEN
    }

    public record BoxRecord<T>(String name, T value) {
    }

    public record ScalarRecord(long primitiveLong, Long boxedLong, double ratio, short small, LocalDate day, Instant at, Color color, BigDecimal amount,
            byte[] blob, String text) {
    }

    public record InnerRecord(String name, Long n) {
    }

    public record OuterRecord(String title, InnerRecord inner, List<InnerRecord> inners, Map<String, InnerRecord> byName, BoxRecord<Long> box,
            List<BoxRecord<Long>> boxes) {
    }

    public static class RecordHolderEntity {
        private InnerRecord inner;
        private List<InnerRecord> inners;

        public InnerRecord getInner() {
            return inner;
        }

        public void setInner(final InnerRecord inner) {
            this.inner = inner;
        }

        public List<InnerRecord> getInners() {
            return inners;
        }

        public void setInners(final List<InnerRecord> inners) {
            this.inners = inners;
        }
    }

    public record RecordWithLists(List<Integer> ints, List<ByteBuffer> bufs, List<String> strings) {
    }

    public static final class Event {
        public LocalDateTime start;
        public Integer[] numbers;
        public Map<String, Object> metadata;
    }

    public static class Flags {
        private Boolean wrapped;
        private boolean primitive;

        public Boolean getWrapped() {
            return wrapped;
        }

        public void setWrapped(final Boolean wrapped) {
            this.wrapped = wrapped;
        }

        public boolean isPrimitive() {
            return primitive;
        }

        public void setPrimitive(final boolean primitive) {
            this.primitive = primitive;
        }
    }

    public static class NumberHolder {
        private String id;
        private Number num;
        private List<Number> nums;
        private Map<String, Number> byName;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public Number getNum() {
            return num;
        }

        public void setNum(final Number num) {
            this.num = num;
        }

        public List<Number> getNums() {
            return nums;
        }

        public void setNums(final List<Number> nums) {
            this.nums = nums;
        }

        public Map<String, Number> getByName() {
            return byName;
        }

        public void setByName(final Map<String, Number> byName) {
            this.byName = byName;
        }
    }

    public record NumberRecord(Number n, String name) {
    }

    public static class Address {
        private String city;

        public String getCity() {
            return city;
        }

        public void setCity(final String city) {
            this.city = city;
        }
    }

    public static class Person {
        private String id;
        private List<Address> addresses;
        private Long age;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public List<Address> getAddresses() {
            return addresses;
        }

        public void setAddresses(final List<Address> addresses) {
            this.addresses = addresses;
        }

        public Long getAge() {
            return age;
        }

        public void setAge(final Long age) {
            this.age = age;
        }
    }

    public record ArrayNode(String name, ArrayNode[] children) {
    }

    public record CollectionNode(String name, Children children) {
    }

    public static class Children extends ArrayList<CollectionNode> {
    }

    public record OptionalNode(Optional<OptionalNode> children) {
    }

    public record Finite(C0<String> chain) {
    }

    public static class C0<T> extends ArrayList<C1<List<T>>> {
    }

    public static class C1<T> extends ArrayList<C2<List<T>>> {
    }

    public static class C2<T> extends ArrayList<C3<List<T>>> {
    }

    public static class C3<T> extends ArrayList<C4<List<T>>> {
    }

    public static class C4<T> extends ArrayList<C5<List<T>>> {
    }

    public static class C5<T> extends ArrayList<C6<List<T>>> {
    }

    public static class C6<T> extends ArrayList<C7<List<T>>> {
    }

    public static class C7<T> extends ArrayList<C8<List<T>>> {
    }

    public static class C8<T> extends ArrayList<C9<List<T>>> {
    }

    public static class C9<T> extends ArrayList<C10<List<T>>> {
    }

    public static class C10<T> extends ArrayList<C11<List<T>>> {
    }

    public static class C11<T> extends ArrayList<C12<List<T>>> {
    }

    public static class C12<T> extends ArrayList<C13<List<T>>> {
    }

    public static class C13<T> extends ArrayList<C14<List<T>>> {
    }

    public static class C14<T> extends ArrayList<C15<List<T>>> {
    }

    public static class C15<T> extends ArrayList<C16<List<T>>> {
    }

    public static class C16<T> extends ArrayList<Long> {
    }

    public static class IterableBranch extends ArrayList<Iterable<IterableBranch>> {
    }

    public static class WrappedBranch extends ArrayList<Optional<Iterable<WrappedBranch>>> {
    }

    public record WrappedRoot(WrappedBranch values) {
    }

    public static class RecursiveMap extends LinkedHashMap<String, RecursiveMap> {
    }

    public static class RecursiveList extends ArrayList<RecursiveList> {
    }

    public record ListRoot(RecursiveList values) {
    }

    public record Index(Map<String, List<Index>> byName) {
    }

    public record Node(String name, Node child) {
    }

    public record Pair(Node left, Node right, List<Node> children, List<Node> one) {
    }

    public static class MutableNode {
        private MutableNode child;

        public MutableNode getChild() {
            return child;
        }

        public void setChild(final MutableNode child) {
            this.child = child;
        }
    }

    public static class Box<T> {
        private T value;

        public T getValue() {
            return value;
        }

        public void setValue(final T value) {
            this.value = value;
        }
    }

    public static class LongBox extends Box<Long> {
    }

    @Data
    public static class MxChild {
        private String name;
        private Long n;
    }

    @Data
    public static class MxPlain {
        private Long lng;
        private Integer intg;
        private Double dbl;
        private Float flt;
        private BigDecimal dec;
        private String str;
        private String txt;
        private ObjectId oid;
        private Boolean bool;
        private LocalDate day;
        private LocalDateTime dt;
        private LocalTime tm;
        private Instant inst;
        private Date date;
        private byte[] blob;
        private ByteBuffer buf;
        private Color color;
        private MxChild child;
        private List<Long> longs;
        private Map<String, Long> counts;
        private long prim;
    }

    @Data
    public static class MxLists {
        private List<Long> lng;
        private List<Integer> intg;
        private List<Double> dbl;
        private List<Float> flt;
        private List<BigDecimal> dec;
        private List<String> str;
        private List<String> txt;
        private List<ObjectId> oid;
        private List<Boolean> bool;
        private List<LocalDate> day;
        private List<LocalDateTime> dt;
        private List<LocalTime> tm;
        private List<Instant> inst;
        private List<Date> date;
        private List<byte[]> blob;
        private List<ByteBuffer> buf;
        private List<Color> color;
        private List<MxChild> child;
        private List<List<Long>> longs;
        private List<Map<String, Long>> counts;
    }

    @Data
    public static class MxMaps {
        private Map<String, Long> lng;
        private Map<String, Integer> intg;
        private Map<String, Double> dbl;
        private Map<String, Float> flt;
        private Map<String, BigDecimal> dec;
        private Map<String, String> str;
        private Map<String, String> txt;
        private Map<String, ObjectId> oid;
        private Map<String, Boolean> bool;
        private Map<String, LocalDate> day;
        private Map<String, LocalDateTime> dt;
        private Map<String, LocalTime> tm;
        private Map<String, Instant> inst;
        private Map<String, Date> date;
        private Map<String, byte[]> blob;
        private Map<String, ByteBuffer> buf;
        private Map<String, Color> color;
        private Map<String, MxChild> child;
        private Map<String, List<Long>> longs;
        private Map<String, Map<String, Long>> counts;
    }

    @Data
    public static class MxArrays {
        private Long[] lng;
        private Integer[] intg;
        private Double[] dbl;
        private Float[] flt;
        private BigDecimal[] dec;
        private String[] str;
        private String[] txt;
        private ObjectId[] oid;
        private Boolean[] bool;
        private LocalDate[] day;
        private LocalDateTime[] dt;
        private LocalTime[] tm;
        private Instant[] inst;
        private Date[] date;
        private byte[][] blob;
        private ByteBuffer[] buf;
        private Color[] color;
        private MxChild[] child;
        private List<Long>[] longs;
        private Map<String, Long>[] counts;
    }

    @Data
    public static class MxBoxes {
        private Box<Long> lng;
        private Box<Integer> intg;
        private Box<Double> dbl;
        private Box<Float> flt;
        private Box<BigDecimal> dec;
        private Box<String> str;
        private Box<String> txt;
        private Box<ObjectId> oid;
        private Box<Boolean> bool;
        private Box<LocalDate> day;
        private Box<LocalDateTime> dt;
        private Box<LocalTime> tm;
        private Box<Instant> inst;
        private Box<Date> date;
        private Box<byte[]> blob;
        private Box<ByteBuffer> buf;
        private Box<Color> color;
        private Box<MxChild> child;
        private Box<List<Long>> longs;
        private Box<Map<String, Long>> counts;
    }

    @Data
    public static class MxBoxLists {
        private List<Box<Long>> lng;
        private List<Box<Integer>> intg;
        private List<Box<Double>> dbl;
        private List<Box<Float>> flt;
        private List<Box<BigDecimal>> dec;
        private List<Box<String>> str;
        private List<Box<String>> txt;
        private List<Box<ObjectId>> oid;
        private List<Box<Boolean>> bool;
        private List<Box<LocalDate>> day;
        private List<Box<LocalDateTime>> dt;
        private List<Box<LocalTime>> tm;
        private List<Box<Instant>> inst;
        private List<Box<Date>> date;
        private List<Box<byte[]>> blob;
        private List<Box<ByteBuffer>> buf;
        private List<Box<Color>> color;
        private List<Box<MxChild>> child;
        private List<Box<List<Long>>> longs;
        private List<Box<Map<String, Long>>> counts;
    }

    public static class MxIntgBox extends Box<Integer> {
    }

    public static class MxDblBox extends Box<Double> {
    }

    public static class MxFltBox extends Box<Float> {
    }

    public static class MxDecBox extends Box<BigDecimal> {
    }

    public static class MxStrBox extends Box<String> {
    }

    public static class MxOidBox extends Box<ObjectId> {
    }

    public static class MxBoolBox extends Box<Boolean> {
    }

    public static class MxDayBox extends Box<LocalDate> {
    }

    public static class MxDtBox extends Box<LocalDateTime> {
    }

    public static class MxTmBox extends Box<LocalTime> {
    }

    public static class MxInstBox extends Box<Instant> {
    }

    public static class MxDateBox extends Box<Date> {
    }

    public static class MxBlobBox extends Box<byte[]> {
    }

    public static class MxBufBox extends Box<ByteBuffer> {
    }

    public static class MxColorBox extends Box<Color> {
    }

    public static class MxChildBox extends Box<MxChild> {
    }

    public static class MxLongsBox extends Box<List<Long>> {
    }

    public static class MxCountsBox extends Box<Map<String, Long>> {
    }

    @Data
    public static class MxBounds {
        private LongBox lng;
        private MxIntgBox intg;
        private MxDblBox dbl;
        private MxFltBox flt;
        private MxDecBox dec;
        private MxStrBox str;
        private MxStrBox txt;
        private MxOidBox oid;
        private MxBoolBox bool;
        private MxDayBox day;
        private MxDtBox dt;
        private MxTmBox tm;
        private MxInstBox inst;
        private MxDateBox date;
        private MxBlobBox blob;
        private MxBufBox buf;
        private MxColorBox color;
        private MxChildBox child;
        private MxLongsBox longs;
        private MxCountsBox counts;
    }

    public record MxRecord(Long lng, Integer intg, Double dbl, Float flt, BigDecimal dec, String str, String txt, ObjectId oid, Boolean bool, LocalDate day,
            LocalDateTime dt, LocalTime tm, Instant inst, Date date, byte[] blob, ByteBuffer buf, Color color, MxChild child, List<Long> longs,
            Map<String, Long> counts, long prim) {
    }

    @Data
    public static class MxNested {
        private MxPlain plain;
        private MxRecord record;
        private List<MxRecord> records;
    }

    public abstract static class AbstractConcretePropsBean {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class WriteOnlyBean {
        List<Long> captured;
        private String tag;

        public List<Long> getOnlySet() {
            return captured;
        }

        public void setOnlySet(final List<Long> onlySet) {
            this.captured = onlySet;
        }

        public String getTag() {
            return tag;
        }

        public void setTag(final String tag) {
            this.tag = tag;
        }
    }

    @Data
    public static class EpochBean {
        private Instant inst;
        private Date date;
    }

    @Data
    public static class BytesBean {
        private byte[] data;
    }

    public static class LocalLongList extends ArrayList<Long> {
    }

    @Data
    public static class SpecialPropsBean {
        private SequencedSet<Object> rawSet;
        private LocalLongList longs;
        private Iterable<Long> items;
    }

    public static class JsonBinaryBean {
        @JsonXmlField(type = "JSON<org.bson.types.Binary>")
        private Binary bin;

        public Binary getBin() {
            return bin;
        }

        public void setBin(final Binary bin) {
            this.bin = bin;
        }
    }

    public record IterableRec(Iterable<Long> items, List<Iterable<Long>> matrix) {
    }

    public record BsonDocRec(BsonDocument doc) {
    }

    @Data
    public static class PlainLeaf {
        private String label;
    }

    public static class MapSubBean extends PlainLeaf implements Map<String, Object> {
        private final Map<String, Object> backing = new LinkedHashMap<>();

        @Override
        public int size() {
            return backing.size();
        }

        @Override
        public boolean isEmpty() {
            return backing.isEmpty();
        }

        @Override
        public boolean containsKey(final Object key) {
            return backing.containsKey(key);
        }

        @Override
        public boolean containsValue(final Object value) {
            return backing.containsValue(value);
        }

        @Override
        public Object get(final Object key) {
            return backing.get(key);
        }

        @Override
        public Object put(final String key, final Object value) {
            return backing.put(key, value);
        }

        @Override
        public Object remove(final Object key) {
            return backing.remove(key);
        }

        @Override
        public void putAll(final Map<? extends String, ?> m) {
            backing.putAll(m);
        }

        @Override
        public void clear() {
            backing.clear();
        }

        @Override
        public Set<String> keySet() {
            return backing.keySet();
        }

        @Override
        public Collection<Object> values() {
            return backing.values();
        }

        @Override
        public Set<Entry<String, Object>> entrySet() {
            return backing.entrySet();
        }
    }

    @Data
    public static class LeafListBean {
        private List<PlainLeaf> leaves;
    }

    @Data
    public static class BsonCodeListBean {
        private List<org.bson.types.Code> codes;
    }

    @Data
    public static class IntKeyMapBean {
        private Map<Integer, String> counts;
    }

    public static class DeepGrow<T> extends ArrayList<DeepGrow<List<T>>> {
    }

    @Data
    public static class DeepGrowHolder {
        private DeepGrow<Long> deep;
    }

    public static class GenericGetterBase<T> {
        private final T internal;

        protected GenericGetterBase(final T internal) {
            this.internal = internal;
        }

        public T getVal() {
            return internal;
        }
    }

    @Entity
    public static final class BuiltGenericGetterSub extends GenericGetterBase<String> {
        private BuiltGenericGetterSub(final String val) {
            super(val);
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private String val;

            public Builder val(final String val) {
                this.val = val;
                return this;
            }

            public BuiltGenericGetterSub build() {
                return new BuiltGenericGetterSub(val);
            }
        }
    }

    @Entity
    public static final class ImmutableGenericGetterSub extends GenericGetterBase<String> {
        public ImmutableGenericGetterSub(final String val) {
            super(val);
        }
    }

    public static class ObjectObjectMap extends LinkedHashMap<Object, Object> {
    }

    public static class LongObjectMap extends LinkedHashMap<Long, Object> {
    }

    @Data
    public static class BoundMapVariantsHolder {
        private ObjectObjectMap objMap;
        private LongObjectMap longKeyMap;
    }
}
