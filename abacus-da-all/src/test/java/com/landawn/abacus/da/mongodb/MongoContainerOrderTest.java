package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertIterableEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TimeZone;
import java.util.TreeMap;

import org.bson.BsonArray;
import org.bson.Document;
import org.bson.RawBsonArray;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.CodeWithScope;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.util.Holder;

class MongoContainerOrderTest {
    public record Sequences(Iterable<Long> ids, Optional<Iterable<Long>> more, List<Iterable<Long>> groups, Map<String, Iterable<Long>> byName) {
    }

    public static class MutableSequences {
        public Iterable<Long> ids;
        public List<Long> numbers;
        public Long[] array;
        public Set<Long> unique;
    }

    @Test
    void aBareIterableInAManualDocumentIsReadOnceAndRetainsNullsAndOrder() {
        final var ids = once(1L, "2", null, 3);
        final var doc = new Document("ids", ids).append("more", once("4", 5))
                .append("groups", List.of(once("6", 7)))
                .append("byName", new Document("team", once(8, "9")));
        final var result = MongoDBBase.toEntity(doc, Sequences.class);
        assertSame(ids, doc.get("ids"));
        final var expected = Arrays.asList(1L, 2L, null, 3L);
        assertIterableEquals(expected, result.ids());
        assertIterableEquals(expected, result.ids());
        assertIterableEquals(List.of(4L, 5L), result.more().orElseThrow());
        assertIterableEquals(List.of(6L, 7L), result.groups().getFirst());
        assertIterableEquals(List.of(8L, 9L), result.byName().get("team"));
    }

    @Test
    void mutablePropertiesAcceptBareIterablesForDeclaredCollectionsAndReferenceArrays() {
        final var doc = new Document("ids", once("1")).append("numbers", once(2L, "3")).append("array", once("4", null, 5)).append("unique", once(6, "7", "6"));
        final var result = MongoDBBase.toEntity(doc, MutableSequences.class);
        assertIterableEquals(List.of(1L), result.ids);
        assertEquals(List.of(2L, 3L), result.numbers);
        assertArrayEquals(new Long[] { 4L, null, 5L }, result.array);
        assertEquals(List.of(6L, 7L), List.copyOf(result.unique));
    }

    @Test
    void nestedIterableValuesDoNotBypassTheDeclaredMemberType() {
        final var doc = new Document("groups", List.of(once("1", 2))).append("byName", new Document("team", once("3")));
        final var result = MongoDBBase.toEntity(doc, Sequences.class);
        assertIterableEquals(List.of(1L, 2L), result.groups().getFirst());
        assertIterableEquals(List.of(3L), result.byName().get("team"));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("groups", List.of(once("bad"))), Sequences.class));
    }

    public record Untyped(Object value, List<Object> items) {
    }

    @Test
    void opaqueValuesAreNotIterated() {
        final var source = once("original");
        final var result = MongoDBBase.toEntity(new Document("value", source).append("items", List.of(source)), Untyped.class);
        assertSame(source, result.value());
        assertSame(source, result.items().getFirst());
        assertIterableEquals(List.of("original"), source);
    }

    public record TypedArrays(long[] longs, byte[] bytes, BsonArray values, RawBsonArray raw) {
    }

    @Test
    void oneShotValuesUseTheUsualPrimitiveAndBsonArrayDecoders() {
        final var doc = new Document("longs", once(1, "2")).append("bytes", once(3, 4)).append("values", once("1", 2, null)).append("raw", once("1", 2, null));
        final var result = MongoDBBase.toEntity(doc, TypedArrays.class);
        assertArrayEquals(new long[] { 1, 2 }, result.longs());
        assertArrayEquals(new byte[] { 3, 4 }, result.bytes());
        assertEquals("1", result.values().get(0).asString().getValue());
        assertEquals(2, result.values().get(1).asInt32().getValue());
        assertSame(org.bson.BsonNull.VALUE, result.values().get(2));
        assertEquals(result.values(), result.raw());
    }

    public record Wrapped(Optional<Iterable<Long>> ids, List<Holder<Iterable<Long>>> groups, Map<Iterable<Long>, String> names) {
    }

    @Test
    void suppliedWrappersAndMapKeysAlsoUseTheDeclaredElementType() {
        final var ready = Holder.<Iterable<Long>> of(List.of(7L, 8L));
        final var doc = new Document("ids", Optional.of(once("1", 2))).append("groups", List.of(Holder.of(once("3", 4)), ready))
                .append("names", Map.of(once("5", 6), "group"));
        final var result = MongoDBBase.toEntity(doc, Wrapped.class);
        assertIterableEquals(List.of(1L, 2L), result.ids().orElseThrow());
        assertIterableEquals(List.of(3L, 4L), result.groups().getFirst().value());
        assertSame(ready, result.groups().getLast());
        assertEquals("group", result.names().get(List.of(5L, 6L)));
        assertEquals(Optional.empty(), MongoDBBase.toEntity(new Document("ids", Optional.empty()), Wrapped.class).ids());
    }

    @Test
    void cyclicSuppliedIterableIsRejectedBeforeRequestingAnotherIterator() {
        final Iterable<Object> cyclic = new Iterable<>() {
            private boolean read;

            @Override
            public Iterator<Object> iterator() {
                if (read) {
                    throw new AssertionError("Re-entered a cyclic iterable");
                }
                read = true;
                return Collections.<Object> singletonList(this).iterator();
            }
        };
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("groups", cyclic), Sequences.class));
    }

    private static Iterable<Object> once(final Object... items) {
        return new Iterable<>() {
            private boolean read;

            @Override
            public Iterator<Object> iterator() {
                if (read) {
                    throw new AssertionError("A one-shot source was requested twice");
                }
                read = true;
                return Arrays.asList(items).iterator();
            }
        };
    }

    @Test
    void convertingALaterSetMemberNeverReplaysThePrefix() {
        final var members = new AlternatingSet<>(List.of(1L, "2", 3L, 4));
        final var result = MongoDBBase.toEntity(new Document("ids", members), Values.class);
        assertEquals(List.of(1L, 2L, 3L, 4L), List.copyOf(result.ids()));
        assertEquals(1, members.visits);
    }

    @Test
    void convertingALaterKeyOrValueKeepsEarlierEntriesAndTheirTypes() {
        final var elements = new AlternatingMap<>(List.of(Map.entry(1L, 10L), Map.entry("2", 20L), Map.entry(3L, "30")));
        final var result = MongoDBBase.toEntity(new Document("counts", elements), Values.class);
        assertEquals(Map.of(1L, 10L, 2L, 20L, 3L, 30L), result.counts());
        assertEquals(List.of(1L, 2L, 3L), List.copyOf(result.counts().keySet()));
        assertEquals(1, elements.entries.visits);
    }

    @Test
    void distinctStoredKeysCannotCollideWithAnEarlierUnchangedEntry() {
        final var entries = new AlternatingMap<>(List.of(Map.entry(1L, 10L), Map.entry("01", 20L)));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("counts", entries), Values.class));
    }

    @Test
    void unchangedCustomContainersRetainTheirIdentity() {
        final var members = new AlternatingSet<>(List.of(1L, 2L));
        final var entries = new AlternatingMap<>(List.of(Map.entry(1L, 10L), Map.entry(2L, 20L)));
        final var result = MongoDBBase.toEntity(new Document("ids", members).append("counts", entries), Values.class);
        assertSame(members, result.ids());
        assertSame(entries, result.counts());
    }

    @Test
    void everyPositionalRowUsesTheSameSnapshotOfAnUnorderedSelection() {
        final var names = new AlternatingSet<>(List.of("b", "a"));
        final var result = MongoDBBase.extractData(names, List.of(new Document("a", 1).append("b", 2), new Document("a", 3).append("b", 4)), List.class);
        assertEquals(List.of("b", "a"), result.columnNames());
        assertEquals(List.of(1, 3), result.getColumn("a"));
        assertEquals(List.of(2, 4), result.getColumn("b"));
        assertEquals(1, names.visits);
    }

    @Test
    void accessOrderedMapsKeepTheirFieldOrderOnEmbeddedAndProjectedReads() {
        final var row = new LinkedHashMap<String, Object>(8, 0.75f, true);
        row.put("_id", "key");
        row.put("code", 2);
        row.put("price", 3);
        final var names = List.copyOf(row.keySet());

        assertEquals("key", MongoDBBase.toEntity(new Document("inner", row), Outer.class).inner().key());
        assertEquals(names, List.copyOf(row.keySet()));
        assertEquals(List.of(2), MongoDBBase.extractData(List.of("code"), List.of(row), Map.class).getColumn("code"));
        assertEquals(names, List.copyOf(row.keySet()));
        assertEquals(List.of(2), MongoDBBase.extractData(List.of("item.code"), List.of(new Document("item", row)), Object.class).getColumn("item.code"));
        assertEquals(names, List.copyOf(row.keySet()));
    }

    @Test
    void boundDatasetValuesAreDecodedInOneTraversal() {
        final var row = new AlternatingMap<>(List.of(Map.entry("a", 1L), Map.entry("b", 2)));
        final var result = MongoDBBase.extractData(List.of("a", "b"), List.of(row), LongFields.class);
        assertEquals(List.of(1L), result.getColumn("a"));
        assertEquals(List.of(2L), result.getColumn("b"));
        assertEquals(1, row.entries.visits);
    }

    @Test
    void boundMapRowsRejectDuplicateDocumentNamesBeforeProjection() {
        final var row = new IdentityHashMap<String, Object>();
        row.put(new String("amount"), 1);
        row.put(new String("amount"), 2);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of("amount"), List.of(row), LongFields.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(null, List.of(row), LongFields.class));
        assertEquals(2, row.size());
    }

    @Test
    void mapComparatorsCannotMakeDistinctBsonFieldNamesInterchangeable() {
        final Map<String, Object> row = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        row.put("CODE", 1);
        final var exact = MongoDBBase.extractData(List.of("code", "CODE"), List.of(row), LongFields.class);
        assertNull(exact.getColumn("code").getFirst());
        assertEquals(1L, exact.getColumn("CODE").getFirst());
        assertNull(MongoDBBase.extractData(List.of("code"), List.of(row), Map.class).getColumn("code").getFirst());
        assertNull(MongoDBBase.extractData(List.of("code"), List.of(row), Object.class).getColumn("code").getFirst());
        final var nested = new Document("item", row);
        assertNull(MongoDBBase.extractData(List.of("item.code"), List.of(nested), Object.class).getColumn("item.code").getFirst());
        assertEquals(1, MongoDBBase.extractData(List.of("item.CODE"), List.of(nested), Object.class).getColumn("item.CODE").getFirst());
    }

    @Test
    void embeddedIdentifiersUseExactFieldNamesEvenWithDecoratedMaps() {
        final var identityKeys = new IdentityHashMap<String, Object>();
        final ObjectId id = new ObjectId();
        identityKeys.put(new String("_id"), id);

        final var result = MongoDBBase.toEntity(new Document("inner", Collections.unmodifiableMap(identityKeys)), Outer.class);
        assertEquals(id.toHexString(), result.inner().key());
        assertSame(id, identityKeys.values().iterator().next());

        identityKeys.put(new String("_id"), new ObjectId());
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("inner", identityKeys), Outer.class));

        final Map<String, Object> differentCase = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        differentCase.put("_ID", id);
        assertNull(MongoDBBase.toEntity(new Document("inner", differentCase), Outer.class).inner().key());
        assertNull(MongoDBBase.extractData(List.of("_id"), List.of(Collections.unmodifiableMap(differentCase)), Map.class).getColumn("_id").getFirst());
    }

    @Test
    void legacyBsonValuesRecognizeTextuallyEqualKeysOnDirectAndNestedReads() {
        final var data = new IdentityHashMap<String, Object>();
        data.put(new String("type"), 200);
        data.put(new String("data"), new Binary(new byte[] { 1, 2 }));
        final Binary binary = new Binary((byte) 200, new byte[] { 1, 2 });

        final var code = new IdentityHashMap<String, Object>();
        code.put(new String("code"), "f()");
        code.put(new String("scope"), Map.of("n", 7));
        final CodeWithScope scoped = new CodeWithScope("f()", new Document("n", 7));

        final var zone = new IdentityHashMap<String, Object>();
        zone.put(new String("ID"), "Asia/Tokyo");
        zone.put(new String("rawOffset"), 32400000);
        final TimeZone expected = TimeZone.getTimeZone("Asia/Tokyo");

        assertEquals(binary, MongoDBBase.convertBsonValue(data, Binary.class));
        assertEquals(scoped, MongoDBBase.convertBsonValue(code, Code.class));
        assertEquals(expected, MongoDBBase.convertBsonValue(zone, TimeZone.class));
        final Document values = new Document("binaries", List.of(data)).append("scripts", List.of(code)).append("zones", List.of(zone));
        assertEquals(new LegacyValues(List.of(binary), List.of(scoped), List.of(expected)), MongoDBBase.toEntity(values, LegacyValues.class));
    }

    @Test
    void legacyLookupsRespectCaseAndNeverReorderTheSource() {
        final var zone = new LinkedHashMap<String, Object>(4, 0.75f, true);
        zone.put("_id", "Asia/Tokyo");
        zone.put("rawOffset", 32400000);
        assertEquals("Asia/Tokyo", MongoDBBase.convertBsonValue(Collections.unmodifiableMap(zone), TimeZone.class).getID());
        assertEquals(List.of("_id", "rawOffset"), List.copyOf(zone.keySet()));

        final var insensitive = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        insensitive.put("_ID", "Asia/Tokyo");
        insensitive.put("rawOffset", 32400000);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(insensitive, TimeZone.class));
    }

    @Test
    void legacyScopesRejectDuplicateNamesBeforeConvertingToDocument() {
        final var scope = new IdentityHashMap<String, Object>();
        scope.put(new String("n"), 1);
        scope.put(new String("n"), 2);
        final Document value = new Document("code", "f()").append("scope", scope);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(value, Code.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("scripts", List.of(value)), LegacyValues.class));
        assertEquals(2, scope.size());
    }

    public record LegacyValues(List<Binary> binaries, List<Code> scripts, List<TimeZone> zones) {
    }

    public record Outer(Inner inner) {
    }

    public record Inner(@Id String key) {
    }

    public record Values(Set<Long> ids, Map<Long, Long> counts) {
    }

    public static class LongFields extends LinkedHashMap<String, Long> {
        private static final long serialVersionUID = 1L;
    }

    // Neither Set nor Map promises the same iteration order on subsequent traversals.
    private static final class AlternatingSet<E> extends AbstractSet<E> {
        private final List<E> entries;
        int visits;

        AlternatingSet(final List<E> entries) {
            this.entries = entries;
        }

        @Override
        public Iterator<E> iterator() {
            return (visits++ % 2 == 0 ? entries : entries.reversed()).iterator();
        }

        @Override
        public int size() {
            return entries.size();
        }
    }

    private static final class AlternatingMap<K, V> extends AbstractMap<K, V> {
        private final AlternatingSet<Entry<K, V>> entries;

        AlternatingMap(final List<Entry<K, V>> entries) {
            this.entries = new AlternatingSet<>(entries);
        }

        @Override
        public Set<Entry<K, V>> entrySet() {
            return entries;
        }
    }
}
