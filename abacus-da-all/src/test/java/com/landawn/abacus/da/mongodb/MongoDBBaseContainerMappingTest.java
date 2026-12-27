/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertIterableEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.time.Year;
import java.time.ZoneOffset;
import java.util.AbstractMap;
import java.util.AbstractQueue;
import java.util.AbstractSet;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Hashtable;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.Queue;
import java.util.SequencedCollection;
import java.util.SequencedMap;
import java.util.SequencedSet;
import java.util.Set;
import java.util.SortedMap;
import java.util.SortedSet;
import java.util.TimeZone;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.PriorityBlockingQueue;

import org.bson.BsonArray;
import org.bson.BsonBinary;
import org.bson.BsonDateTime;
import org.bson.BsonDecimal128;
import org.bson.BsonDocument;
import org.bson.BsonDocumentReader;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.BsonNull;
import org.bson.BsonObjectId;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.RawBsonArray;
import org.bson.RawBsonDocument;
import org.bson.codecs.Codec;
import org.bson.codecs.DecoderContext;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.CodeWithScope;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.ImmutableBiMap;
import com.landawn.abacus.util.ImmutableCollection;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.ImmutableMap;
import com.landawn.abacus.util.ImmutableSet;
import com.landawn.abacus.util.ImmutableSortedMap;
import com.landawn.abacus.util.Multiset;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.stream.Stream;
import com.landawn.abacus.util.u;
import com.mongodb.BasicDBObject;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.MongoIterable;

import lombok.Data;

/**
 * Unit tests for container, collection, map, array, and row-container mapping in {@link MongoDBBase},
 * covering iteration order, single-pass conversion, key collisions, bound container subclasses,
 * sequenced/immutable/copy-on-write/blocking-queue row containers, and BSON container encoding.
 */
@SuppressWarnings("serial")
class MongoDBBaseContainerMappingTest {

    private static final LocalDate DAY = LocalDate.of(2024, 3, 5);

    // ---- Bare Iterable, container order & identity preservation ----

    @Test
    void bareIterablesInManualDocumentsAreReadOnceAndPreserveOrderAndTypes() {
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

        final var mutableDoc = new Document("ids", once("1")).append("numbers", once(2L, "3"))
                .append("array", once("4", null, 5))
                .append("unique", once(6, "7", "6"));
        final var mutable = MongoDBBase.toEntity(mutableDoc, MutableSequences.class);
        assertIterableEquals(List.of(1L), mutable.ids);
        assertEquals(List.of(2L, 3L), mutable.numbers);
        assertArrayEquals(new Long[] { 4L, null, 5L }, mutable.array);
        assertEquals(List.of(6L, 7L), List.copyOf(mutable.unique));

        final var nestedDoc = new Document("groups", List.of(once("1", 2))).append("byName", new Document("team", once("3")));
        final var nested = MongoDBBase.toEntity(nestedDoc, Sequences.class);
        assertIterableEquals(List.of(1L, 2L), nested.groups().getFirst());
        assertIterableEquals(List.of(3L), nested.byName().get("team"));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("groups", List.of(once("bad"))), Sequences.class));

        final var opaque = once("original");
        final var untyped = MongoDBBase.toEntity(new Document("value", opaque).append("items", List.of(opaque)), Untyped.class);
        assertSame(opaque, untyped.value());
        assertSame(opaque, untyped.items().getFirst());
        assertIterableEquals(List.of("original"), opaque);

        final var typedArr = MongoDBBase.toEntity(
                new Document("longs", once(1, "2")).append("bytes", once(3, 4)).append("values", once("1", 2, null)).append("raw", once("1", 2, null)),
                TypedArrays.class);
        assertArrayEquals(new long[] { 1, 2 }, typedArr.longs());
        assertArrayEquals(new byte[] { 3, 4 }, typedArr.bytes());
        assertEquals("1", typedArr.values().get(0).asString().getValue());
        assertEquals(2, typedArr.values().get(1).asInt32().getValue());
        assertSame(BsonNull.VALUE, typedArr.values().get(2));
        assertEquals(typedArr.values(), typedArr.raw());

        final var ready = Holder.<Iterable<Long>> of(List.of(7L, 8L));
        final var wrapped = MongoDBBase.toEntity(new Document("ids", Optional.of(once("1", 2))).append("groups", List.of(Holder.of(once("3", 4)), ready))
                .append("names", Map.of(once("5", 6), "group")), Wrapped.class);
        assertIterableEquals(List.of(1L, 2L), wrapped.ids().orElseThrow());
        assertIterableEquals(List.of(3L, 4L), wrapped.groups().getFirst().value());
        assertSame(ready, wrapped.groups().getLast());
        assertEquals("group", wrapped.names().get(List.of(5L, 6L)));
        assertEquals(Optional.empty(), MongoDBBase.toEntity(new Document("ids", Optional.empty()), Wrapped.class).ids());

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

    @Test
    void partialConversionAlternatingContainersAndKeyCollisionsPreserveOrderAndRejectDuplicates() {
        final var members = new AlternatingSet<>(List.of(1L, "2", 3L, 4));
        final var setResult = MongoDBBase.toEntity(new Document("ids", members), Values.class);
        assertEquals(List.of(1L, 2L, 3L, 4L), List.copyOf(setResult.ids()));
        assertEquals(1, members.visits);

        final var elements = new AlternatingMap<>(List.of(Map.entry(1L, 10L), Map.entry("2", 20L), Map.entry(3L, "30")));
        final var mapResult = MongoDBBase.toEntity(new Document("counts", elements), Values.class);
        assertEquals(Map.of(1L, 10L, 2L, 20L, 3L, 30L), mapResult.counts());
        assertEquals(List.of(1L, 2L, 3L), List.copyOf(mapResult.counts().keySet()));
        assertEquals(1, elements.entries.visits);

        final var collision = new AlternatingMap<>(List.of(Map.entry(1L, 10L), Map.entry("01", 20L)));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("counts", collision), Values.class));

        final var unchangedSet = new AlternatingSet<>(List.of(1L, 2L));
        final var unchangedMap = new AlternatingMap<>(List.of(Map.entry(1L, 10L), Map.entry(2L, 20L)));
        final var identityResult = MongoDBBase.toEntity(new Document("ids", unchangedSet).append("counts", unchangedMap), Values.class);
        assertSame(unchangedSet, identityResult.ids());
        assertSame(unchangedMap, identityResult.counts());

        final Document twoOnes = new Document("names", new Document("1", "one").append("01", "leading zero"));
        final IllegalArgumentException collisionEx = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(twoOnes, IntKeyMapBean.class));
        assertAll(() -> assertTrue(collisionEx.getMessage().contains("\"1\"") && collisionEx.getMessage().contains("\"01\""), collisionEx.getMessage()),
                () -> assertTrue(collisionEx.getMessage().contains("Map<Integer, String>"), collisionEx.getMessage()),
                () -> assertEquals(Map.of(1, "one", 2, "two"),
                        MongoDBBase.toEntity(new Document("names", new Document("1", "one").append("2", "two")), IntKeyMapBean.class).getNames()),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("names", new Document("1", "one").append(" 1", "space")), IntKeyMapBean.class)));

        final List<Object> partialLongs = new ArrayList<>(Arrays.asList(1L, 2L, 3, 4L));
        final Document partialCounts = new Document("a", 1L).append("b", 2L).append("c", 3);
        final ContainerEntity converted = MongoDBBase.toEntity(new Document("longs", partialLongs).append("countByName", partialCounts), ContainerEntity.class);
        assertEquals(Arrays.asList(1L, 2L, 3L, 4L), converted.getLongs());
        assertEquals(Long.class, converted.getLongs().get(2).getClass());
        assertEquals(Arrays.asList("a", "b", "c"), new ArrayList<>(converted.getCountByName().keySet()));
        assertEquals(Long.valueOf(3L), converted.getCountByName().get("c"));
        assertEquals(Integer.valueOf(3), partialLongs.get(2));
        assertEquals(Integer.valueOf(3), partialCounts.get("c"));

        final List<Object> typedLongs = new ArrayList<>(Arrays.asList(1L, 2L));
        final Document typedCounts = new Document("a", 1L);
        final ContainerEntity unchanged = MongoDBBase.toEntity(new Document("longs", typedLongs).append("countByName", typedCounts), ContainerEntity.class);
        assertSame(typedLongs, unchanged.getLongs());
        assertSame(typedCounts, unchanged.getCountByName());

        final Document buffers = new Document("zz", new Binary(new byte[] { 1 })).append("b", new byte[] { 2 })
                .append("mm", new Binary(new byte[] { 3 }))
                .append("a", new Binary(new byte[] { 4 }));
        final BufferMapBean bufferBean = MongoDBBase.toEntity(new Document("buffers", buffers), BufferMapBean.class);
        assertAll(() -> assertEquals(List.of("zz", "b", "mm", "a"), new ArrayList<>(bufferBean.getBuffers().keySet())),
                () -> assertEquals(ByteBuffer.wrap(new byte[] { 3 }), bufferBean.getBuffers().get("mm")));
    }

    @Test
    void decoratedMapsAccessOrderComparatorsAndLegacyKeyLookupsKeepExactFieldSemantics() {
        final var names = new AlternatingSet<>(List.of("b", "a"));
        final var positional = MongoDBBase.extractData(names, List.of(new Document("a", 1).append("b", 2), new Document("a", 3).append("b", 4)), List.class);
        assertEquals(List.of("b", "a"), positional.columnNames());
        assertEquals(List.of(1, 3), positional.getColumn("a"));
        assertEquals(List.of(2, 4), positional.getColumn("b"));
        assertEquals(1, names.visits);

        final var accessOrdered = new LinkedHashMap<String, Object>(8, 0.75f, true);
        accessOrdered.put("_id", "key");
        accessOrdered.put("code", 2);
        accessOrdered.put("price", 3);
        final var originalOrder = List.copyOf(accessOrdered.keySet());
        assertEquals("key", MongoDBBase.toEntity(new Document("inner", accessOrdered), Outer.class).inner().key());
        assertEquals(originalOrder, List.copyOf(accessOrdered.keySet()));
        assertEquals(List.of(2), MongoDBBase.extractData(List.of("code"), List.of(accessOrdered), Map.class).getColumn("code"));
        assertEquals(originalOrder, List.copyOf(accessOrdered.keySet()));
        assertEquals(List.of(2),
                MongoDBBase.extractData(List.of("item.code"), List.of(new Document("item", accessOrdered)), Object.class).getColumn("item.code"));
        assertEquals(originalOrder, List.copyOf(accessOrdered.keySet()));

        final var alternatingRow = new AlternatingMap<>(List.of(Map.entry("a", 1L), Map.entry("b", 2)));
        final var boundDs = MongoDBBase.extractData(List.of("a", "b"), List.of(alternatingRow), LongFields.class);
        assertEquals(List.of(1L), boundDs.getColumn("a"));
        assertEquals(List.of(2L), boundDs.getColumn("b"));
        assertEquals(1, alternatingRow.entries.visits);

        final var dupRow = new IdentityHashMap<String, Object>();
        dupRow.put(new String("amount"), 1);
        dupRow.put(new String("amount"), 2);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of("amount"), List.of(dupRow), LongFields.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(null, List.of(dupRow), LongFields.class));
        assertEquals(2, dupRow.size());

        final Map<String, Object> caseInsensitive = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        caseInsensitive.put("CODE", 1);
        final var exact = MongoDBBase.extractData(List.of("code", "CODE"), List.of(caseInsensitive), LongFields.class);
        assertNull(exact.getColumn("code").getFirst());
        assertEquals(1L, exact.getColumn("CODE").getFirst());
        assertNull(MongoDBBase.extractData(List.of("code"), List.of(caseInsensitive), Map.class).getColumn("code").getFirst());
        assertNull(MongoDBBase.extractData(List.of("code"), List.of(caseInsensitive), Object.class).getColumn("code").getFirst());
        final var nestedCase = new Document("item", caseInsensitive);
        assertNull(MongoDBBase.extractData(List.of("item.code"), List.of(nestedCase), Object.class).getColumn("item.code").getFirst());
        assertEquals(1, MongoDBBase.extractData(List.of("item.CODE"), List.of(nestedCase), Object.class).getColumn("item.CODE").getFirst());

        final var identityKeys = new IdentityHashMap<String, Object>();
        final ObjectId id = new ObjectId();
        identityKeys.put(new String("_id"), id);
        assertEquals(id.toHexString(), MongoDBBase.toEntity(new Document("inner", Collections.unmodifiableMap(identityKeys)), Outer.class).inner().key());
        assertSame(id, identityKeys.values().iterator().next());
        identityKeys.put(new String("_id"), new ObjectId());
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("inner", identityKeys), Outer.class));

        final Map<String, Object> differentCase = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        differentCase.put("_ID", id);
        assertNull(MongoDBBase.toEntity(new Document("inner", differentCase), Outer.class).inner().key());
        assertNull(MongoDBBase.extractData(List.of("_id"), List.of(Collections.unmodifiableMap(differentCase)), Map.class).getColumn("_id").getFirst());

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
        final TimeZone expectedTz = TimeZone.getTimeZone("Asia/Tokyo");
        assertEquals(binary, MongoDBBase.convertBsonValue(data, Binary.class));
        assertEquals(scoped, MongoDBBase.convertBsonValue(code, Code.class));
        assertEquals(expectedTz, MongoDBBase.convertBsonValue(zone, TimeZone.class));
        assertEquals(new LegacyValues(List.of(binary), List.of(scoped), List.of(expectedTz)), MongoDBBase
                .toEntity(new Document("binaries", List.of(data)).append("scripts", List.of(code)).append("zones", List.of(zone)), LegacyValues.class));

        final var accessZone = new LinkedHashMap<String, Object>(4, 0.75f, true);
        accessZone.put("_id", "Asia/Tokyo");
        accessZone.put("rawOffset", 32400000);
        assertEquals("Asia/Tokyo", MongoDBBase.convertBsonValue(Collections.unmodifiableMap(accessZone), TimeZone.class).getID());
        assertEquals(List.of("_id", "rawOffset"), List.copyOf(accessZone.keySet()));
        final var insensitiveZone = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        insensitiveZone.put("_ID", "Asia/Tokyo");
        insensitiveZone.put("rawOffset", 32400000);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(insensitiveZone, TimeZone.class));

        final var dupScope = new IdentityHashMap<String, Object>();
        dupScope.put(new String("n"), 1);
        dupScope.put(new String("n"), 2);
        final Document scopeDoc = new Document("code", "f()").append("scope", dupScope);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(scopeDoc, Code.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("scripts", List.of(scopeDoc)), LegacyValues.class));
        assertEquals(2, dupScope.size());
    }

    // ---- Typed container elements, arrays, sorted/special containers & wrapped beans ----

    @Test
    void typedContainersArraysSortedQueuesAndSpecialContainersConvertElements() {
        final Document child = new Document("name", "bob").append("_id", "c2");
        final List<Object> children = new ArrayList<>(Arrays.asList(child));
        final Document row = new Document("children", children).append("childSet", Arrays.asList(child))
                .append("childMap", new Document("k", child))
                .append("nested", new ArrayList<>(Arrays.asList(new ArrayList<>(Arrays.asList(child)))))
                .append("childArray", Arrays.asList(child))
                .append("longs", new ArrayList<>(Arrays.asList(1, 2L)))
                .append("colors", new ArrayList<>(Arrays.asList("GREEN")))
                .append("decimals", new ArrayList<>(Arrays.asList(Decimal128.parse("1.25"))))
                .append("countByName", new Document("a", 1))
                .append("names", new ArrayList<>(Arrays.asList("x", "y")));

        final ContainerEntity entity = MongoDBBase.toEntity(row, ContainerEntity.class);
        assertEquals(1, entity.getChildren().size());
        assertEquals("c2", entity.getChildren().get(0).getId());
        assertEquals("bob", entity.getChildren().get(0).getName());
        assertEquals("bob", entity.getChildSet().iterator().next().getName());
        assertEquals("bob", entity.getChildMap().get("k").getName());
        assertEquals("c2", entity.getNested().get(0).get(0).getId());
        assertEquals("bob", entity.getChildArray()[0].getName());
        assertEquals(Arrays.asList(1L, 2L), entity.getLongs());
        assertEquals(Long.class, entity.getLongs().get(0).getClass());
        assertEquals(Arrays.asList(Color.GREEN), entity.getColors());
        assertEquals(new BigDecimal("1.25"), entity.getDecimals().get(0));
        assertEquals(Long.valueOf(1L), entity.getCountByName().get("a"));
        assertSame(row.get("names"), entity.getNames());
        assertSame(children, row.get("children"));
        assertSame(child, children.get(0));
        assertEquals(Integer.valueOf(1), ((List<?>) row.get("longs")).get(0));

        assertAll(() -> assertEquals(List.of(1L, 2L), MongoDBBase.toEntity(new Document("longs", new Object[] { 1, 2L }), ContainerEntity.class).getLongs()),
                () -> assertEquals(List.of(3L), MongoDBBase.toEntity(new Document("longs", new Integer[] { 3 }), ContainerEntity.class).getLongs()),
                () -> assertEquals("bob",
                        MongoDBBase.toEntity(new Document("children", new Object[] { new Document("name", "bob") }), ContainerEntity.class)
                                .getChildren()
                                .get(0)
                                .getName()),
                () -> assertEquals("bob",
                        MongoDBBase.toEntity(new Document("childArray", new Object[] { new Document("name", "bob") }), ContainerEntity.class).getChildArray()[0]
                                .getName()),
                () -> assertEquals(List.of(Color.GREEN),
                        MongoDBBase.toEntity(new Document("colors", new String[] { "GREEN" }), ContainerEntity.class).getColors()));

        assertAll(
                () -> assertEquals(List.of(1L, 3L),
                        new ArrayList<>(MongoDBBase.toEntity(new Document("sortedLongs", List.of(3, 1L)), SortedContainerEntity.class).getSortedLongs())),
                () -> assertEquals(List.of(1L, 2L),
                        new ArrayList<>(MongoDBBase.toEntity(new Document("longDeque", List.of(1, 2L)), SortedContainerEntity.class).getLongDeque())),
                () -> assertEquals("q",
                        MongoDBBase.toEntity(new Document("childQueue", List.of(new Document("name", "q"))), SortedContainerEntity.class)
                                .getChildQueue()
                                .peek()
                                .getName()),
                () -> assertEquals(Map.of("a", 1L, "b", 2L),
                        MongoDBBase.toEntity(new Document("sortedCounts", new Document("b", 2).append("a", 1L)), SortedContainerEntity.class)
                                .getSortedCounts()),
                () -> assertEquals("t",
                        MongoDBBase.toEntity(new Document("childTree", new Document("k", new Document("name", "t"))), SortedContainerEntity.class)
                                .getChildTree()
                                .get("k")
                                .getName()));

        final Document arrayElRow = new Document("matrix",
                new ArrayList<>(Arrays.asList(new ArrayList<>(Arrays.asList(1L, 2L)), new ArrayList<>(Arrays.asList(3)))))
                        .append("rows", new ArrayList<>(Arrays.asList(new ArrayList<>(Arrays.asList("a")), new ArrayList<>(Arrays.asList(1)))))
                        .append("ints", new ArrayList<>(Arrays.asList(new ArrayList<>(Arrays.asList(1, 2L)))))
                        .append("blobsById", new Document("1", new Binary(new byte[] { 1 })))
                        .append("buffersById", new Document("2", new Binary(new byte[] { 2, 3 })));
        final ArrayElementEntity arrayEl = MongoDBBase.toEntity(arrayElRow, ArrayElementEntity.class);
        assertArrayEquals(new Integer[][] { { 1, 2 }, { 3 } }, arrayEl.getMatrix());
        assertArrayEquals(new String[] { "a" }, arrayEl.getRows().get(0));
        assertArrayEquals(new String[] { "1" }, arrayEl.getRows().get(1));
        assertArrayEquals(new int[] { 1, 2 }, arrayEl.getInts().get(0));
        assertArrayEquals(new byte[] { 1 }, arrayEl.getBlobsById().get(1));
        assertEquals(ByteBuffer.wrap(new byte[] { 2, 3 }), arrayEl.getBuffersById().get(2));

        final AbstractShape shape = new AbstractShape() {
        };
        shape.setName("x");
        final Document specialRow = new Document("colorSet", new ArrayList<>(Arrays.asList("RED"))).append("shapes", List.of(shape));
        final SpecialContainerEntity special = MongoDBBase.toEntity(specialRow, SpecialContainerEntity.class);
        assertEquals(EnumSet.of(Color.RED), special.getColorSet());
        assertSame(shape, special.getShapes().getFirst());
        specialRow.put("shapes", List.of(new Document("name", "x")));
        assertThrows(UnsupportedOperationException.class, () -> MongoDBBase.toEntity(specialRow, SpecialContainerEntity.class));
    }

    @Test
    void singleDocumentForListOfWrappedBeansIsReadAsElementInUtc() {
        final TimeZone saved = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("America/Los_Angeles"));
            final Document dated = new Document("day", new Date(0));
            final WrappedBeans single = MongoDBBase.toEntity(new Document("optionals", dated).append("holders", dated), WrappedBeans.class);
            final WrappedBeans array = MongoDBBase.toEntity(new Document("optionals", List.of(dated)).append("holders", List.of(dated)), WrappedBeans.class);
            final LocalDate epochDay = LocalDate.of(1970, 1, 1);

            assertAll(() -> assertEquals(epochDay, array.getOptionals().get(0).orElseThrow().getDay()),
                    () -> assertEquals(epochDay, single.getOptionals().get(0).orElseThrow().getDay()), () -> assertEquals(1, single.getOptionals().size()),
                    () -> assertEquals(epochDay, array.getHolders().get(0).value().getDay()),
                    () -> assertEquals(epochDay, single.getHolders().get(0).value().getDay()), () -> assertEquals(1, single.getHolders().size()));
        } finally {
            TimeZone.setDefault(saved);
        }
    }

    @Test
    void optionalPropertiesAndBoundContainerClassesConvertValuesAcrossPaths() {
        final OptionalBean optBean = MongoDBBase.toEntity(new Document("bsonValue", 5).append("bsonInt64", 5L)
                .append("number", "123456789012345678901234")
                .append("bytes", new Binary(new byte[] { 1 }))
                .append("buffer", new Binary(new byte[] { 2 }))
                .append("year", "2020")
                .append("object", "x"), OptionalBean.class);
        assertAll(() -> assertEquals(new BsonInt32(5), optBean.getBsonValue().get()), () -> assertEquals(new BsonInt64(5), optBean.getBsonInt64().get()),
                () -> assertEquals(new BigInteger("123456789012345678901234"), optBean.getNumber().get()),
                () -> assertArrayEquals(new byte[] { 1 }, optBean.getBytes().get()),
                () -> assertEquals(ByteBuffer.wrap(new byte[] { 2 }), optBean.getBuffer().get()), () -> assertEquals(Year.of(2020), optBean.getYear().get()),
                () -> assertEquals("x", optBean.getObject().get()),
                () -> assertTrue(MongoDBBase.toEntity(new Document("year", null), OptionalBean.class).getYear().isEmpty()));

        final Document boundDoc = new Document("longList", List.of(1, 2)).append("longSet", List.of(3))
                .append("longMap", new Document("a", 1).append("n", null))
                .append("generic", List.of(1))
                .append("nested", List.of(List.of(1)));
        final BoundContainerBean boundBean = MongoDBBase.toEntity(boundDoc, BoundContainerBean.class);
        assertAll(() -> assertEquals(LongList.class, boundBean.getLongList().getClass()),
                () -> assertEquals(List.of(1L, 2L), new ArrayList<>(boundBean.getLongList())),
                () -> assertInstanceOf(Long.class, ((List<?>) boundBean.getLongList()).get(0)),
                () -> assertInstanceOf(Long.class, ((TreeSet<?>) boundBean.getLongSet()).first()),
                () -> assertEquals(LongMap.class, boundBean.getLongMap().getClass()),
                () -> assertInstanceOf(Long.class, ((Map<?, ?>) boundBean.getLongMap()).get("a")), () -> assertTrue(boundBean.getLongMap().containsKey("n")),
                () -> assertNull(boundBean.getLongMap().get("n")), () -> assertInstanceOf(Integer.class, boundBean.getGeneric().get(0)),
                () -> assertInstanceOf(Long.class, ((List<?>) boundBean.getNested().get(0)).get(0)));

        final LongMap mapRow = MongoDBBase.readRow(new Document("a", 1), LongMap.class);
        final LongList listRow = MongoDBBase.readRow(new Document("a", 1), LongList.class);
        final LongList convertedList = MongoDBBase.convertBsonValue(List.of(1), LongList.class);
        assertAll(() -> assertInstanceOf(Long.class, ((Map<?, ?>) mapRow).get("a")), () -> assertInstanceOf(Long.class, ((List<?>) listRow).get(0)),
                () -> assertEquals(LongList.class, convertedList.getClass()), () -> assertInstanceOf(Long.class, ((List<?>) convertedList).get(0)));

        assertAll(() -> assertEquals(1L, MongoDBBase.toList(MongoDBBaseTestFixtures.iterableOf(List.of(new Document("a", 1))), LongMap.class).get(0).get("a")),
                () -> assertEquals(1L,
                        MongoDBBase.toList(MongoDBBaseTestFixtures.iterableOf(List.of(new HashMap<>(Map.of("a", 1)))), LongMap.class).get(0).get("a")),
                () -> assertEquals(1L,
                        MongoDBBase.toList(MongoDBBaseTestFixtures.iterableOf(List.of(new Document("a", 1))), EntityLongMap.class).get(0).get("a")),
                () -> assertEquals(1L, MongoDBBase.readRow(new Document("a", 1), LongMap.class).get("a")),
                () -> assertEquals(1,
                        MongoDBBase.toList(MongoDBBaseTestFixtures.iterableOf(List.of(new Document("a", 1))), LinkedHashMap.class).get(0).get("a")),
                () -> assertEquals(1L, MongoDBBase.toList(MongoDBBaseTestFixtures.iterableOf(List.of(new Document("a", 1))), LongList.class).get(0).get(0)),
                () -> assertEquals(1L, MongoDBBase.convertBsonValue(1, LongList.class).get(0)), () -> assertEquals(List.of(1, 2),
                        MongoDBBase.toList(MongoDBBaseTestFixtures.iterableOf(List.of(new Document("a", List.of(1, 2)))), List.class).get(0)));
    }

    @Test
    void bsonContainersAsContainedTypesAndBeanArraysConvertElements() {
        final List<Object> nullElement = new ArrayList<>();
        nullElement.add(null);
        nullElement.add(1);
        final Document withNullField = new Document("a", null).append("b", 1);

        final BsonContainersBean raws = MongoDBBase.toEntity(new Document("raws", List.of(new Document("a", 1))), BsonContainersBean.class);
        final BsonContainersBean rawArrs = MongoDBBase.toEntity(new Document("rawArrs", List.of(List.of(1, 2))), BsonContainersBean.class);
        final BsonContainersBean docs = MongoDBBase.toEntity(new Document("docs", List.of(withNullField)), BsonContainersBean.class);
        final BsonContainersBean arrs = MongoDBBase.toEntity(new Document("arrs", List.of(nullElement)), BsonContainersBean.class);
        final BsonContainersBean docMap = MongoDBBase.toEntity(new Document("docMap", new Document("k", withNullField)), BsonContainersBean.class);
        final BsonContainersBean box = MongoDBBase.toEntity(new Document("box", new Document("value", withNullField)), BsonContainersBean.class);
        final RawBox rawBox = MongoDBBase.toEntity(new Document("value", new Document("a", 1)), RawBox.class);
        final BsonRecord record = MongoDBBase
                .toEntity(new Document("doc", withNullField).append("raw", new Document("b", 2)).append("arr", new ArrayList<>(nullElement)), BsonRecord.class);
        final RawBsonDocument[] rawArray = MongoDBBase.convertBsonValue(List.of(new Document("a", 1)), RawBsonDocument[].class);
        final BsonDocument[] docArray = MongoDBBase.convertBsonValue(List.of(withNullField), BsonDocument[].class);
        final BsonDocument expectedWithNull = new BsonDocument("a", BsonNull.VALUE).append("b", new BsonInt32(1));

        assertAll(() -> assertInstanceOf(RawBsonDocument.class, raws.getRaws().get(0)),
                () -> assertEquals(new BsonDocument("a", new BsonInt32(1)), raws.getRaws().get(0)),
                () -> assertInstanceOf(RawBsonArray.class, rawArrs.getRawArrs().get(0)),
                () -> assertEquals(List.of(new BsonInt32(1), new BsonInt32(2)), rawArrs.getRawArrs().get(0).getValues()),
                () -> assertEquals(expectedWithNull, docs.getDocs().get(0)),
                () -> assertEquals(List.of(BsonNull.VALUE, new BsonInt32(1)), arrs.getArrs().get(0).getValues()),
                () -> assertEquals(expectedWithNull, docMap.getDocMap().get("k")), () -> assertEquals(expectedWithNull, box.getBox().getValue()),
                () -> assertInstanceOf(RawBsonDocument.class, rawBox.getValue()),
                () -> assertEquals(new BsonDocument("a", new BsonInt32(1)), rawBox.getValue()), () -> assertEquals(expectedWithNull, record.doc()),
                () -> assertInstanceOf(RawBsonDocument.class, record.raw()),
                () -> assertEquals(List.of(BsonNull.VALUE, new BsonInt32(1)), record.arr().getValues()),
                () -> assertInstanceOf(RawBsonDocument.class, rawArray[0]), () -> assertEquals(expectedWithNull, docArray[0]));

        final ObjectId id = new ObjectId();
        final Document embedded = innerDocument(id, 1).append("data", new Binary(new byte[] { 1, 2 }));
        final Inner inner = MongoDBBase.convertBsonValue(embedded, Inner.class);
        final InnerRecord innerRec = MongoDBBase.convertBsonValue(new Document("count", 3).append("name", "r"), InnerRecord.class);
        assertAll(() -> assertEquals(id.toHexString(), inner.getId()), () -> assertEquals(1L, inner.getNums().get(0)), () -> assertEquals(DAY, inner.getDay()),
                () -> assertArrayEquals(new byte[] { 1, 2 }, inner.getData()), () -> assertEquals(new InnerRecord(3L, "r"), innerRec));

        final Date utcMidnight = new Date(DAY.atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli());
        final Inner[] inners = MongoDBBase.convertBsonValue(List.of(innerDocument(new ObjectId(), 5)), Inner[].class);
        final LocalDate[] days = MongoDBBase.convertBsonValue(List.of(utcMidnight), LocalDate[].class);
        final List<Inner[]> rows = MongoDBBase.toList(
                MongoDBBaseTestFixtures.iterableOf(List.of(new Document("_id", 1).append("inners", List.of(innerDocument(new ObjectId(), 7))))), Inner[].class);
        assertAll(() -> assertEquals(5L, inners[0].getNums().get(0)), () -> assertEquals(DAY, inners[0].getDay()),
                () -> assertArrayEquals(new LocalDate[] { DAY }, days), () -> assertEquals(7L, rows.get(0)[0].getNums().get(0)),
                () -> assertEquals(0, MongoDBBase.convertBsonValue(List.of(), Inner[].class).length));

        final Codec<Inner[]> codec = MongoDBBase.codecRegistry.get(Inner[].class);
        final BsonDocument element = new BsonDocument("nums", new BsonArray(List.of(new BsonInt32(9)))).append("day", new BsonDateTime(utcMidnight.getTime()));
        final Inner[] decodedArray = MongoDBBaseTestFixtures.decodeField(codec, new BsonDocument("v", new BsonArray(List.of(element))));
        assertAll(() -> assertEquals(9L, decodedArray[0].getNums().get(0)), () -> assertEquals(DAY, decodedArray[0].getDay()));

        final Document plainDoc = new Document("a", 1);
        assertAll(() -> assertSame(plainDoc, MongoDBBase.convertBsonValue(plainDoc, Map.class)),
                () -> assertEquals(new LinkedHashMap<>(plainDoc), MongoDBBase.convertBsonValue(plainDoc, LinkedHashMap.class)),
                () -> assertSame(plainDoc, MongoDBBase.convertBsonValue(plainDoc, Object.class)),
                () -> assertArrayEquals(new Object[] { plainDoc }, MongoDBBase.convertBsonValue(List.of(plainDoc), Object[].class)));

        final List<Object> valuesWithNull = new ArrayList<>(Arrays.asList(1, null));
        final List<Object> nullOnly = new ArrayList<>(Arrays.asList((Object) null));
        assertAll(() -> assertArrayEquals(N.convert(valuesWithNull, Optional[].class), MongoDBBase.convertBsonValue(valuesWithNull, Optional[].class)),
                () -> assertArrayEquals(N.convert(valuesWithNull, u.Nullable[].class), MongoDBBase.convertBsonValue(valuesWithNull, u.Nullable[].class)),
                () -> assertArrayEquals(N.convert(valuesWithNull, Integer[].class), MongoDBBase.convertBsonValue(valuesWithNull, Integer[].class)),
                () -> assertArrayEquals(new Inner[] { null }, MongoDBBase.convertBsonValue(nullOnly, Inner[].class)));
    }

    // ---- Row containers: Sequenced, Immutable, CopyOnWrite, BlockingQueue, Sorted, Bound & BsonArray ----

    @Test
    @SuppressWarnings({ "unchecked", "rawtypes" })
    void sequencedImmutableAndCopyOnWriteRowContainersFollowOrderAndImmutabilityContracts() {
        final Document row = new Document("z", 3).append("a", null).append("m", 3).append("b", 1);
        final SequencedMap<?, ?> map = MongoDBBase.readRow(row, SequencedMap.class);
        final SequencedCollection<?> collection = MongoDBBase.readRow(row, SequencedCollection.class);
        final SequencedSet<?> set = MongoDBBase.readRow(row, SequencedSet.class);
        assertEquals(List.of("z", "a", "m", "b"), List.copyOf(map.sequencedKeySet()));
        assertEquals(Arrays.asList(3, null, 3, 1), new ArrayList<>(collection));
        assertEquals(Arrays.asList(3, null, 1), new ArrayList<>(set));

        for (final SequencedMap<?, ?> result : MongoDBBase.toList(MongoDBBaseTestFixtures.iterableOf(List.of(new LinkedHashMap<>(row), row)),
                SequencedMap.class)) {
            assertEquals(List.of("b", "m", "a", "z"), List.copyOf(result.reversed().keySet()));
            assertEquals(new LinkedHashMap<>(row), result);
        }

        final Document valid = new Document("z", 3).append("a", 1);
        final var biMaps = MongoDBBase.toList(MongoDBBaseTestFixtures.iterableOf(List.of(new LinkedHashMap<>(valid), valid)), ImmutableBiMap.class);
        assertEquals(List.of(Map.copyOf(valid), Map.copyOf(valid)), biMaps);
        for (final Map<?, ?> result : biMaps) {
            assertInstanceOf(ImmutableBiMap.class, result);
            assertThrows(UnsupportedOperationException.class, result::clear);
        }

        final Document duplicate = new Document("z", 3).append("a", 3);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(duplicate, ImmutableBiMap.class));
        assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.toList(MongoDBBaseTestFixtures.iterableOf(List.of(valid, duplicate)), ImmutableBiMap.class));
        final var cursor = new MongoIterableStubs.ListCursor<Document>(List.of(duplicate));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.stream(cursor, ImmutableBiMap.class).toList());
        assertTrue(cursor.isClosed());

        final List<Integer> source = Arrays.asList(3, null, 3, 1);
        final Document projected = new Document("_id", 42).append("items", source);
        final var posCursor = new MongoIterableStubs.ListCursor<Document>(List.of(projected));
        final Collection<?> positional = MongoDBBase.stream(posCursor, ImmutableCollection.class).first().orElseThrow();
        assertEquals(List.of(42, source), List.copyOf(positional));
        assertThrows(UnsupportedOperationException.class, positional::clear);
        assertTrue(posCursor.isClosed());

        for (final Class<?> target : List.of(ImmutableCollection.class, SequencedSet.class, SequencedCollection.class, CopyOnWriteArrayList.class,
                CopyOnWriteArraySet.class)) {
            final List<?> projectedRows = MongoDBBase.toList(
                    MongoDBBaseTestFixtures.iterableOf(Arrays.asList(projected, new Document("items", source.toArray()), new Document("items", null))), target);
            final List<?> expected = target == SequencedSet.class || target == CopyOnWriteArraySet.class ? Arrays.asList(3, null, 1) : source;
            for (final Object value : projectedRows.subList(0, 2)) {
                assertInstanceOf(target, value);
                assertEquals(expected, new ArrayList<>((Collection<?>) value));
            }
            assertNull(projectedRows.get(2));
            assertThrows(IllegalArgumentException.class,
                    () -> MongoDBBase.toList(MongoDBBaseTestFixtures.iterableOf(List.of(new Document("first", 1).append("second", 2))), target));
        }

        final Document cowRow = new Document("x", 7).append("y", null).append("z", 7);
        final CopyOnWriteArrayList<?> cowList = MongoDBBase.readRow(cowRow, CopyOnWriteArrayList.class);
        final CopyOnWriteArraySet<?> cowSet = MongoDBBase.readRow(cowRow, CopyOnWriteArraySet.class);
        final var iterator = cowList.iterator();
        final List<Object> snapshot = new ArrayList<>();
        cowList.clear();
        iterator.forEachRemaining(snapshot::add);
        assertEquals(Arrays.asList(7, null, 7), snapshot);
        assertEquals(Arrays.asList(7, null), new ArrayList<>(cowSet));
        assertTrue(cowList.isEmpty());
        assertEquals(3, cowRow.size());

        for (final Object first : List.of(3, "3")) {
            final Document values = new Document("z", first).append("a", 1);
            final SequencedFields fields = MongoDBBase.readRow(new Document("byName", values).append("numbers", List.of(first, 2, first, 1)),
                    SequencedFields.class);
            assertEquals(List.of("z", "a"), List.copyOf(fields.byName.sequencedKeySet()));
            assertEquals(List.of(3, 1), List.copyOf(fields.byName.sequencedValues()));
            assertEquals(List.of(3, 2, 1), List.copyOf(fields.numbers));
        }

        assertTrue(MongoDBBase.toList(MongoDBBaseTestFixtures.iterableOf(List.of()), AbstractRow.class).isEmpty());
        assertNull(MongoDBBase.toList(MongoDBBaseTestFixtures.iterableOf(Arrays.asList((Object) null)), AbstractRow.class).getFirst());
        assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.toList(MongoDBBaseTestFixtures.iterableOf(List.of(new Document("x", 1))), AbstractRow.class));

        final Document immDoc = new Document("_id", 1).append("b", "x");
        final Map<String, Object> expectedImm = new LinkedHashMap<>(immDoc);
        final NameBean nameBean = new NameBean();
        nameBean.setName("n");
        final MongoCursor<Document> immCursor = mock(MongoCursor.class);
        when(immCursor.hasNext()).thenReturn(true, false);
        when(immCursor.next()).thenReturn(immDoc);

        assertAll(() -> assertInstanceOf(ImmutableMap.class, MongoDBBase.readRow(immDoc, ImmutableMap.class)),
                () -> assertEquals(expectedImm, MongoDBBase.readRow(immDoc, ImmutableMap.class)),
                () -> assertInstanceOf(ImmutableSortedMap.class, MongoDBBase.readRow(immDoc, ImmutableSortedMap.class)),
                () -> assertInstanceOf(ImmutableList.class, MongoDBBase.readRow(immDoc, ImmutableList.class)),
                () -> assertEquals(Arrays.asList(1, "x"), MongoDBBase.readRow(immDoc, ImmutableList.class)),
                () -> assertInstanceOf(ImmutableSet.class, MongoDBBase.readRow(immDoc, ImmutableSet.class)), () -> {
                    final List<ImmutableMap> rows = MongoDBBase
                            .toList(MongoDBBaseTestFixtures.iterableOf(Arrays.asList(immDoc, new Document("_id", 2).append("b", "y"))), ImmutableMap.class);
                    assertInstanceOf(ImmutableMap.class, rows.get(0));
                    assertInstanceOf(ImmutableMap.class, rows.get(1));
                    assertEquals(expectedImm, rows.get(0));
                }, () -> {
                    final List<?> rows = MongoDBBase.toList(MongoDBBaseTestFixtures.iterableOf(Arrays.asList(new HashMap<>(Map.of("k", 1)), nameBean)),
                            ImmutableMap.class);
                    assertInstanceOf(ImmutableMap.class, rows.get(0));
                    assertInstanceOf(ImmutableMap.class, rows.get(1));
                    assertEquals(Map.of("name", "n"), rows.get(1));
                }, () -> assertInstanceOf(ImmutableMap.class, MongoDBBase.stream(immCursor, ImmutableMap.class).first().orElseThrow()),
                () -> assertEquals(LinkedHashMap.class, MongoDBBase.readRow(immDoc, LinkedHashMap.class).getClass()),
                () -> assertEquals(expectedImm, MongoDBBase.readRow(immDoc, ImmutableBiMap.class)),
                () -> assertEquals(List.of(1, "x"), List.copyOf(MongoDBBase.readRow(immDoc, ImmutableCollection.class))),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(immDoc, EnumMap.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(immDoc, AbstractQueue.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toList(MongoDBBaseTestFixtures.iterableOf(List.of(immDoc)), EnumMap.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toList(MongoDBBaseTestFixtures.iterableOf(List.of(new HashMap<>(Map.of("k", 1)))), EnumMap.class)),
                () -> assertEquals(LinkedList.class, MongoDBBase.readRow(immDoc, LinkedList.class).getClass()));
    }

    @Test
    void blockingQueueNullRejectingSortedBoundAndBsonArrayRowContainersValidateElements() {
        final var queues = MongoDBBase.toList(MongoDBBaseTestFixtures.iterableOf(List.of(new Document("v", List.of()), new Document("v", List.of(4, 2)))),
                ArrayBlockingQueue.class);
        assertEquals(1, queues.getFirst().remainingCapacity());
        assertEquals(List.of(4, 2), List.copyOf(queues.getLast()));
        assertEquals(0, queues.getLast().remainingCapacity());
        final var nullQueueErr = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.toList(MongoDBBaseTestFixtures.iterableOf(List.of(new Document("v", Arrays.asList(1, null)))), ArrayBlockingQueue.class));
        assertTrue(nullQueueErr.getMessage().contains("v, null"));

        final ArrayBlockingQueue<?> sizedRow = MongoDBBase.readRow(new Document("_id", 1).append("a", 2), ArrayBlockingQueue.class);
        final ArrayBlockingQueue<?> emptyRow = MongoDBBase.readRow(new Document(), ArrayBlockingQueue.class);
        assertAll(() -> assertEquals(List.of(1, 2), new ArrayList<>(sizedRow)), () -> assertEquals(0, sizedRow.remainingCapacity()),
                () -> assertTrue(emptyRow.isEmpty()));

        final Document withNull = new Document("_id", 1).append("missing", null);
        assertAll(() -> assertRejectedField(() -> MongoDBBase.readRow(withNull, ConcurrentLinkedQueue.class), "row collection"),
                () -> assertRejectedField(() -> MongoDBBase.readRow(withNull, ArrayDeque.class), "row collection"),
                () -> assertRejectedField(() -> MongoDBBase.readRow(withNull, ArrayBlockingQueue.class), "row collection"),
                () -> assertRejectedField(() -> MongoDBBase.readRow(withNull, ConcurrentHashMap.class), "row map"),
                () -> assertRejectedField(() -> MongoDBBase.readRow(withNull, Hashtable.class), "row map"),
                () -> assertEquals(new LinkedHashMap<>(withNull), MongoDBBase.readRow(withNull, LinkedHashMap.class)),
                () -> assertEquals(Arrays.asList(1, null), MongoDBBase.readRow(withNull, ArrayList.class)));

        assertRejectedField(
                () -> MongoDBBase.toList(MongoDBBaseTestFixtures.iterableOf(List.of(new Document("a", 1), new Document("a", 2).append("missing", null))),
                        ConcurrentHashMap.class),
                "row map");

        final Map<Object, Object> mixedKeys = new LinkedHashMap<>();
        mixedKeys.put("a", 1);
        mixedKeys.put(2, "b");
        assertThrows(ClassCastException.class, () -> MongoDBBase.toList(MongoDBBaseTestFixtures.iterableOf(List.of(mixedKeys)), TreeMap.class));

        final Map<Object, Object> numericKey = new LinkedHashMap<>();
        numericKey.put(1, "a");
        final List<BasicDBObject> dbRows = MongoDBBase.toList(MongoDBBaseTestFixtures.iterableOf(List.of(numericKey)), BasicDBObject.class);
        assertEquals("1", dbRows.get(0).keySet().iterator().next());

        final ObjectId id = new ObjectId();
        final Document bsonRow = new Document("_id", id).append("a", "x").append("n", 2).append("missing", null);
        final BsonArray array = MongoDBBase.readRow(bsonRow, BsonArray.class);
        final RawBsonArray raw = MongoDBBase.readRow(bsonRow, RawBsonArray.class);
        final List<BsonValue> expectedBson = List.of(new BsonObjectId(id), new BsonString("x"), new BsonInt32(2), BsonNull.VALUE);
        assertAll(() -> assertEquals(new BsonArray(expectedBson), array), () -> assertEquals(expectedBson, new ArrayList<>(raw)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(bsonRow, CustomBsonArray.class)));

        final IllegalArgumentException uncomparable = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.readRow(new Document("_id", 1).append("name", "x"), TreeSet.class));
        assertAll(() -> assertTrue(uncomparable.getMessage().startsWith("Field (name, x) is not accepted by the row collection java.util.TreeSet"),
                uncomparable.getMessage()), () -> assertInstanceOf(ClassCastException.class, uncomparable.getCause()));

        final Document mixed = new Document("a", 3).append("b", 2L).append("c", 1);
        final LongSet longSet = MongoDBBase.readRow(mixed, LongSet.class);
        final LongSkipSet skipSet = MongoDBBase.readRow(mixed, LongSkipSet.class);
        final LongQueue longQueue = MongoDBBase.readRow(mixed, LongQueue.class);
        assertAll(() -> assertEquals(List.of(1L, 2L, 3L), new ArrayList<>(longSet)), () -> assertEquals(List.of(1L, 2L, 3L), new ArrayList<>(skipSet)),
                () -> assertEquals(Long.valueOf(1L), longQueue.peek()), () -> assertEquals(3, longQueue.size()),
                () -> assertTrue(longQueue.stream().allMatch(Long.class::isInstance)));

        final List<LongSet> streamed;
        try (Stream<LongSet> stream = MongoDBBase.stream(new MongoIterableStubs.ListCursor<>(List.of(new Document("a", 1).append("b", 2L))), LongSet.class)) {
            streamed = stream.toList();
        }
        assertEquals(List.of(new TreeSet<>(List.of(1L, 2L))), streamed.stream().map(TreeSet::new).toList());
        assertThrows(NumberFormatException.class, () -> MongoDBBase.readRow(new Document("a", 1).append("b", "x"), LongSet.class));

        final List<Document> boundDocs = List.of(new Document("a", 1).append("b", 2L), new Document("a", 3));
        for (final Class<?> rowType : List.of(LongMap.class, EntityLongMap.class)) {
            final Dataset all = MongoDBBase.extractData(boundDocs, rowType);
            final Dataset selected = MongoDBBase.extractData(List.of("a"), boundDocs, rowType);
            assertAll(rowType.getSimpleName(), () -> assertEquals(List.of("a", "b"), all.columnNames()),
                    () -> assertEquals(List.of(Arrays.asList(1L, 2L), Arrays.asList(3L, null)), rowsOf(all)),
                    () -> assertEquals(List.of(Arrays.asList(1L), Arrays.asList(3L)), rowsOf(selected)));
        }
        assertEquals(List.of(Arrays.asList(1L, 2L), Arrays.asList(3L, null)),
                rowsOf(MongoDBBase.extractData(MongoDBBaseTestFixtures.iterableOf(boundDocs), LongMap.class)));
        assertThrows(NumberFormatException.class, () -> MongoDBBase.extractData(List.of(new Document("a", "x")), LongMap.class));

        final Document partialRow = new Document("a", 1).append("b", "x");
        final Dataset selectedOnly = MongoDBBase.extractData(List.of("a"), List.of(partialRow), LongMap.class);
        assertAll(() -> assertEquals(List.of("a"), selectedOnly.columnNames()), () -> assertEquals(List.of(Arrays.asList(1L)), rowsOf(selectedOnly)),
                () -> assertEquals("x", partialRow.get("b")), () -> assertEquals(1, partialRow.get("a")),
                () -> assertThrows(NumberFormatException.class, () -> MongoDBBase.extractData(List.of(partialRow), LongMap.class)),
                () -> assertThrows(NumberFormatException.class, () -> MongoDBBase.extractData(List.of("b"), List.of(partialRow), LongMap.class)));

        assertEquals(1L, (Object) MongoDBBase.extractData(List.of(new Document("a", 1L)), LongMap.class).get(0, 0));
        assertInstanceOf(Integer.class, MongoDBBase.extractData(List.of(new Document("a", 1)), LinkedHashMap.class).get(0, 0));

        final List<Document> pqRows = List.of(new Document("x", 2).append("y", 1));
        for (final Class<?> type : List.of(PriorityQueue.class, PriorityBlockingQueue.class)) {
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of("x", "y"), pqRows, type));
            assertEquals(List.of(2), MongoDBBase.extractData(List.of("x"), pqRows, type).getColumn("x"));
        }

        final Document bulkFailSource = new Document("name", "Ada").append("city", null);
        final NullPointerException bulkFail = assertThrows(NullPointerException.class, () -> MongoDBBase.readRow(bulkFailSource, NonNullBatch.class));
        assertEquals("Null value in bulk copy", bulkFail.getMessage());
        assertTrue(bulkFailSource.containsKey("city"));
    }

    // ---- Driver containers kept by a typed container & Multiset ----

    @Test
    void anEmptyDriverDocumentForAMapWithOtherKeysAcceptsEntriesOfTheDeclaredTypes() {
        for (final Map<String, ?> empty : List.of(new Document(), new BasicDBObject(), new BsonDocument())) {
            final GrowingMaps bean = MongoDBBase
                    .toEntity(new Document("names", empty).append("colors", empty).append("nested", List.of(empty)).append("maybe", empty), GrowingMaps.class);
            final GrowingRecord record = MongoDBBase.toEntity(new Document("names", empty), GrowingRecord.class);

            bean.getNames().put(1, "one");
            bean.getColors().put(Color.RED, 1);
            bean.getNested().getFirst().put(2L, 3L);
            bean.getMaybe().orElseThrow().put(4, "four");
            record.names().put(5, "five");

            assertAll(empty.getClass().getSimpleName(), () -> assertEquals(Map.of(1, "one"), bean.getNames()),
                    () -> assertEquals(Map.of(Color.RED, 1), bean.getColors()), () -> assertEquals(List.of(Map.of(2L, 3L)), bean.getNested()),
                    () -> assertEquals(Map.of(4, "four"), bean.getMaybe().orElseThrow()), () -> assertEquals(Map.of(5, "five"), record.names()),
                    () -> assertTrue(empty.isEmpty()));
        }
    }

    @Test
    void anEmptyNativeContainerForTypedValuesAcceptsValuesOfTheDeclaredTypes() {
        final BsonArray array = new BsonArray();
        final BsonDocument document = new BsonDocument();
        final ContainerEntity bean = MongoDBBase.toEntity(new Document("longs", array).append("countByName", document), ContainerEntity.class);
        final Values record = MongoDBBase.toEntity(new Document("counts", document), Values.class);
        final List<?> row = MongoDBBase.readRow(new Document("longs", array).append("countByName", document), ContainerEntity.class).getLongs();

        bean.getLongs().add(5L);
        bean.getCountByName().put("a", 5L);
        record.counts().put(1L, 5L);

        assertAll(() -> assertEquals(List.of(5L), bean.getLongs()), () -> assertEquals(Map.of("a", 5L), bean.getCountByName()),
                () -> assertEquals(Map.of(1L, 5L), record.counts()), () -> assertNotSame(array, row), () -> assertTrue(array.isEmpty()),
                () -> assertTrue(document.isEmpty()));
    }

    @Test
    void containersThatCanHoldTheDriversValuesAreKept() {
        final Document strings = new Document();
        final BsonArray array = new BsonArray();
        final BsonDocument document = new BsonDocument();
        final KeptContainers kept = MongoDBBase.toEntity(
                new Document("counts", strings).append("values", array).append("objects", array).append("fields", document).append("anything", document),
                KeptContainers.class);

        assertAll(() -> assertSame(strings, kept.getCounts()), () -> assertSame(array, kept.getValues()), () -> assertSame(array, kept.getObjects()),
                () -> assertSame(document, kept.getFields()), () -> assertSame(document, kept.getAnything()));
    }

    @Test
    void aSingleNativeValueBecomesTheElementOfASortedContainer() {
        final SortedDecimals decimals = MongoDBBase.toEntity(
                new Document("set", new BsonDecimal128(Decimal128.parse("1.50"))).append("queue", new BsonDecimal128(Decimal128.parse("2"))),
                SortedDecimals.class);
        final SortedContainerEntity longs = MongoDBBase.toEntity(new Document("sortedLongs", new BsonDecimal128(Decimal128.parse("5"))),
                SortedContainerEntity.class);

        assertAll(() -> assertEquals(List.of(new BigDecimal("1.50")), List.copyOf(decimals.getSet())),
                () -> assertEquals(List.of(new BigDecimal("2")), List.copyOf(decimals.getQueue())),
                () -> assertEquals(List.of(5L), List.copyOf(longs.getSortedLongs())), () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("sortedLongs", new BsonBinary(new byte[] { 1 })), SortedContainerEntity.class)));
    }

    @Test
    void aSingleDocumentOrBinaryForASortedContainerIsItsElementOrRejected() {
        final Document document = new Document("x", 7);
        final SortedTexts texts = MongoDBBase.toEntity(new Document("set", document).append("queue", document), SortedTexts.class);

        assertAll(() -> assertEquals(1, texts.getSet().size()), () -> assertEquals(document, Document.parse(texts.getSet().first())),
                () -> assertEquals(document, Document.parse(texts.getQueue().peek())));

        for (final Object stored : List.of(document, new Document(), new Binary(new byte[] { 1 }), BsonDocument.parse("{x: 7}"),
                new BsonBinary(new byte[] { 1 }))) {
            assertAll(stored.toString(),
                    () -> assertThrows(IllegalArgumentException.class,
                            () -> MongoDBBase.toEntity(new Document("sortedLongs", stored), SortedContainerEntity.class)),
                    () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("raw", stored), SortedTexts.class)),
                    () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("objects", stored), SortedTexts.class)),
                    () -> assertThrows(IllegalArgumentException.class,
                            () -> MongoDBBase.toEntity(new Document("objects", List.of(stored)), SortedTexts.class)));
        }
    }

    @Test
    void aNativeValueForAMultisetIsReadLikeItsDecodedValue() {
        final Multiset<Long> counts = Multiset.of(1L, 1L, 2L);

        for (final BsonValue stored : List.of(new BsonArray(List.of(new BsonInt32(1), new BsonInt64(1), new BsonString("2"))),
                new BsonDocument("1", new BsonInt32(2)).append("2", new BsonInt32(1)))) {
            final Document source = new Document("counts", stored).append("groups", new BsonArray(List.of(stored)));
            final MultisetBean bean = MongoDBBase.toEntity(source, MultisetBean.class);
            final MultisetRecord record = MongoDBBase.toEntity(source, MultisetRecord.class);

            assertAll(stored.toString(), () -> assertEquals(counts, bean.getCounts()), () -> assertEquals(List.of(counts), bean.getGroups()),
                    () -> assertEquals(counts, record.counts()), () -> assertEquals(List.of(counts), record.groups()));
        }

        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("counts", new BsonInt32(7)), MultisetRecord.class));
    }

    @Test
    void aMultisetReadsTheArrayTheDriverWritesForIt() {
        final Multiset<Long> counts = Multiset.of(1L, 1L, 2L);
        final BsonDocument stored = new Document("counts", counts).append("groups", List.of(counts)).toBsonDocument(Document.class, MongoDBBase.codecRegistry);
        final Document decoded = MongoDBBase.codecRegistry.get(Document.class).decode(new BsonDocumentReader(stored), DecoderContext.builder().build());

        assertEquals(List.of(1L, 1L, 2L), decoded.get("counts"));

        for (final Document source : List.of(decoded, new Document("counts", List.of(1, "1", 2.0)).append("groups", List.of(List.of(1, 1, 2))))) {
            final MultisetBean bean = MongoDBBase.toEntity(source, MultisetBean.class);
            final MultisetRecord record = MongoDBBase.toEntity(source, MultisetRecord.class);

            assertAll(() -> assertEquals(counts, bean.getCounts()), () -> assertEquals(List.of(counts), bean.getGroups()),
                    () -> assertEquals(counts, record.counts()), () -> assertEquals(List.of(counts), record.groups()));
        }

        assertAll(() -> assertEquals(counts, MongoDBBase.toEntity(new Document("counts", new Document("1", 2).append("2", 1)), MultisetBean.class).getCounts()),
                () -> assertSame(counts, MongoDBBase.toEntity(new Document("counts", counts), MultisetBean.class).getCounts()),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("counts", List.of("x")), MultisetBean.class)));
    }

    // ---- Helpers & Fixtures ----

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

    private static void assertRejectedField(final Executable action, final String kind) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, action);
        assertAll(() -> assertTrue(e.getMessage().startsWith("Field (missing, null) is not accepted by the " + kind), e.getMessage()),
                () -> assertInstanceOf(NullPointerException.class, e.getCause()));
    }

    private static List<List<Object>> rowsOf(final Dataset dataset) {
        final List<List<Object>> result = new ArrayList<>();
        for (int i = 0; i < dataset.size(); i++) {
            final List<Object> row = new ArrayList<>();
            for (int j = 0; j < dataset.columnCount(); j++) {
                row.add(dataset.get(i, j));
            }
            result.add(row);
        }
        return result;
    }

    private static Document innerDocument(final ObjectId id, final int first) {
        final Date utcMidnight = new Date(DAY.atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli());
        return new Document("_id", id).append("nums", new ArrayList<>(List.of(first, first + 1))).append("day", utcMidnight);
    }

    public record Sequences(Iterable<Long> ids, Optional<Iterable<Long>> more, List<Iterable<Long>> groups, Map<String, Iterable<Long>> byName) {
    }

    public static class MutableSequences {
        public Iterable<Long> ids;
        public List<Long> numbers;
        public Long[] array;
        public Set<Long> unique;
    }

    public record Untyped(Object value, List<Object> items) {
    }

    public record TypedArrays(long[] longs, byte[] bytes, BsonArray values, RawBsonArray raw) {
    }

    public record Wrapped(Optional<Iterable<Long>> ids, List<Holder<Iterable<Long>>> groups, Map<Iterable<Long>, String> names) {
    }

    public record Values(Set<Long> ids, Map<Long, Long> counts) {
    }

    public record Outer(InnerId inner) {
    }

    public record InnerId(@Id String key) {
    }

    public record LegacyValues(List<Binary> binaries, List<Code> scripts, List<TimeZone> zones) {
    }

    public static class LongFields extends LinkedHashMap<String, Long> {
    }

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

    public static class IntKeyMapBean {
        private Map<Integer, String> names;

        public Map<Integer, String> getNames() {
            return names;
        }

        public void setNames(final Map<Integer, String> names) {
            this.names = names;
        }
    }

    @Data
    public static class GrowingMaps {
        private Map<Integer, String> names;
        private Map<Color, Integer> colors;
        private List<Map<Long, Long>> nested;
        private Optional<Map<Integer, String>> maybe;
    }

    public record GrowingRecord(Map<Integer, String> names) {
    }

    @Data
    public static class KeptContainers {
        private Map<String, Long> counts;
        private List<BsonValue> values;
        private List<Object> objects;
        private Map<String, BsonValue> fields;
        private Map<String, Object> anything;
    }

    @Data
    public static class SortedDecimals {
        private SortedSet<BigDecimal> set;
        private PriorityQueue<BigDecimal> queue;
    }

    @Data
    @SuppressWarnings("rawtypes")
    public static class SortedTexts {
        private SortedSet<String> set;
        private PriorityQueue<String> queue;
        private SortedSet raw;
        private SortedSet<Object> objects;
    }

    @Data
    public static class MultisetBean {
        private Multiset<Long> counts;
        private List<Multiset<Long>> groups;
    }

    public record MultisetRecord(Multiset<Long> counts, List<Multiset<Long>> groups) {
    }

    public static class BufferMapBean {
        private Map<String, ByteBuffer> buffers;

        public Map<String, ByteBuffer> getBuffers() {
            return buffers;
        }

        public void setBuffers(final Map<String, ByteBuffer> buffers) {
            this.buffers = buffers;
        }
    }

    public enum Color {
        RED, GREEN
    }

    public static class ChildEntity {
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

    public static class ContainerEntity {
        private List<ChildEntity> children;
        private Set<ChildEntity> childSet;
        private Map<String, ChildEntity> childMap;
        private List<List<ChildEntity>> nested;
        private ChildEntity[] childArray;
        private List<Long> longs;
        private List<Color> colors;
        private List<BigDecimal> decimals;
        private Map<String, Long> countByName;
        private List<String> names;

        public List<ChildEntity> getChildren() {
            return children;
        }

        public void setChildren(final List<ChildEntity> children) {
            this.children = children;
        }

        public Set<ChildEntity> getChildSet() {
            return childSet;
        }

        public void setChildSet(final Set<ChildEntity> childSet) {
            this.childSet = childSet;
        }

        public Map<String, ChildEntity> getChildMap() {
            return childMap;
        }

        public void setChildMap(final Map<String, ChildEntity> childMap) {
            this.childMap = childMap;
        }

        public List<List<ChildEntity>> getNested() {
            return nested;
        }

        public void setNested(final List<List<ChildEntity>> nested) {
            this.nested = nested;
        }

        public ChildEntity[] getChildArray() {
            return childArray;
        }

        public void setChildArray(final ChildEntity[] childArray) {
            this.childArray = childArray;
        }

        public List<Long> getLongs() {
            return longs;
        }

        public void setLongs(final List<Long> longs) {
            this.longs = longs;
        }

        public List<Color> getColors() {
            return colors;
        }

        public void setColors(final List<Color> colors) {
            this.colors = colors;
        }

        public List<BigDecimal> getDecimals() {
            return decimals;
        }

        public void setDecimals(final List<BigDecimal> decimals) {
            this.decimals = decimals;
        }

        public Map<String, Long> getCountByName() {
            return countByName;
        }

        public void setCountByName(final Map<String, Long> countByName) {
            this.countByName = countByName;
        }

        public List<String> getNames() {
            return names;
        }

        public void setNames(final List<String> names) {
            this.names = names;
        }
    }

    public static class SortedContainerEntity {
        private SortedSet<Long> sortedLongs;
        private ArrayDeque<Long> longDeque;
        private Queue<ChildEntity> childQueue;
        private SortedMap<String, Long> sortedCounts;
        private TreeMap<String, ChildEntity> childTree;

        public SortedSet<Long> getSortedLongs() {
            return sortedLongs;
        }

        public void setSortedLongs(final SortedSet<Long> sortedLongs) {
            this.sortedLongs = sortedLongs;
        }

        public ArrayDeque<Long> getLongDeque() {
            return longDeque;
        }

        public void setLongDeque(final ArrayDeque<Long> longDeque) {
            this.longDeque = longDeque;
        }

        public Queue<ChildEntity> getChildQueue() {
            return childQueue;
        }

        public void setChildQueue(final Queue<ChildEntity> childQueue) {
            this.childQueue = childQueue;
        }

        public SortedMap<String, Long> getSortedCounts() {
            return sortedCounts;
        }

        public void setSortedCounts(final SortedMap<String, Long> sortedCounts) {
            this.sortedCounts = sortedCounts;
        }

        public TreeMap<String, ChildEntity> getChildTree() {
            return childTree;
        }

        public void setChildTree(final TreeMap<String, ChildEntity> childTree) {
            this.childTree = childTree;
        }
    }

    public static class ArrayElementEntity {
        private Integer[][] matrix;
        private List<String[]> rows;
        private List<int[]> ints;
        private Map<Integer, byte[]> blobsById;
        private Map<Integer, ByteBuffer> buffersById;

        public Integer[][] getMatrix() {
            return matrix;
        }

        public void setMatrix(final Integer[][] matrix) {
            this.matrix = matrix;
        }

        public List<String[]> getRows() {
            return rows;
        }

        public void setRows(final List<String[]> rows) {
            this.rows = rows;
        }

        public List<int[]> getInts() {
            return ints;
        }

        public void setInts(final List<int[]> ints) {
            this.ints = ints;
        }

        public Map<Integer, byte[]> getBlobsById() {
            return blobsById;
        }

        public void setBlobsById(final Map<Integer, byte[]> blobsById) {
            this.blobsById = blobsById;
        }

        public Map<Integer, ByteBuffer> getBuffersById() {
            return buffersById;
        }

        public void setBuffersById(final Map<Integer, ByteBuffer> buffersById) {
            this.buffersById = buffersById;
        }
    }

    public abstract static class AbstractShape {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class SpecialContainerEntity {
        private EnumSet<Color> colorSet;
        private List<AbstractShape> shapes;

        public EnumSet<Color> getColorSet() {
            return colorSet;
        }

        public void setColorSet(final EnumSet<Color> colorSet) {
            this.colorSet = colorSet;
        }

        public List<AbstractShape> getShapes() {
            return shapes;
        }

        public void setShapes(final List<AbstractShape> shapes) {
            this.shapes = shapes;
        }
    }

    public static class Dated {
        private LocalDate day;

        public LocalDate getDay() {
            return day;
        }

        public void setDay(final LocalDate day) {
            this.day = day;
        }
    }

    public static class WrappedBeans {
        private List<Optional<Dated>> optionals;
        private List<Holder<Dated>> holders;

        public List<Optional<Dated>> getOptionals() {
            return optionals;
        }

        public void setOptionals(final List<Optional<Dated>> optionals) {
            this.optionals = optionals;
        }

        public List<Holder<Dated>> getHolders() {
            return holders;
        }

        public void setHolders(final List<Holder<Dated>> holders) {
            this.holders = holders;
        }
    }

    public static class OptionalBean {
        private Optional<BsonValue> bsonValue;
        private Optional<BsonInt64> bsonInt64;
        private Optional<Number> number;
        private Optional<byte[]> bytes;
        private Optional<ByteBuffer> buffer;
        private Optional<Year> year;
        private Optional<Object> object;

        public Optional<BsonValue> getBsonValue() {
            return bsonValue;
        }

        public void setBsonValue(final Optional<BsonValue> v) {
            bsonValue = v;
        }

        public Optional<BsonInt64> getBsonInt64() {
            return bsonInt64;
        }

        public void setBsonInt64(final Optional<BsonInt64> v) {
            bsonInt64 = v;
        }

        public Optional<Number> getNumber() {
            return number;
        }

        public void setNumber(final Optional<Number> v) {
            number = v;
        }

        public Optional<byte[]> getBytes() {
            return bytes;
        }

        public void setBytes(final Optional<byte[]> v) {
            bytes = v;
        }

        public Optional<ByteBuffer> getBuffer() {
            return buffer;
        }

        public void setBuffer(final Optional<ByteBuffer> v) {
            buffer = v;
        }

        public Optional<Year> getYear() {
            return year;
        }

        public void setYear(final Optional<Year> v) {
            year = v;
        }

        public Optional<Object> getObject() {
            return object;
        }

        public void setObject(final Optional<Object> v) {
            object = v;
        }
    }

    public static class LongList extends ArrayList<Long> {
    }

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

    public static class GenericList<E> extends ArrayList<E> {
    }

    public static class BoundContainerBean {
        private LongList longList;
        private LongSet longSet;
        private LongMap longMap;
        @SuppressWarnings("rawtypes")
        private GenericList generic;
        private List<LongList> nested;

        public LongList getLongList() {
            return longList;
        }

        public void setLongList(final LongList v) {
            longList = v;
        }

        public LongSet getLongSet() {
            return longSet;
        }

        public void setLongSet(final LongSet v) {
            longSet = v;
        }

        public LongMap getLongMap() {
            return longMap;
        }

        public void setLongMap(final LongMap v) {
            longMap = v;
        }

        @SuppressWarnings("rawtypes")
        public GenericList getGeneric() {
            return generic;
        }

        @SuppressWarnings("rawtypes")
        public void setGeneric(final GenericList v) {
            generic = v;
        }

        public List<LongList> getNested() {
            return nested;
        }

        public void setNested(final List<LongList> v) {
            nested = v;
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

    public static class RawBox extends Box<RawBsonDocument> {
    }

    public static class BsonContainersBean {
        private List<RawBsonDocument> raws;
        private List<RawBsonArray> rawArrs;
        private List<BsonDocument> docs;
        private List<BsonArray> arrs;
        private Map<String, BsonDocument> docMap;
        private Box<BsonDocument> box;

        public List<RawBsonDocument> getRaws() {
            return raws;
        }

        public void setRaws(final List<RawBsonDocument> v) {
            raws = v;
        }

        public List<RawBsonArray> getRawArrs() {
            return rawArrs;
        }

        public void setRawArrs(final List<RawBsonArray> v) {
            rawArrs = v;
        }

        public List<BsonDocument> getDocs() {
            return docs;
        }

        public void setDocs(final List<BsonDocument> v) {
            docs = v;
        }

        public List<BsonArray> getArrs() {
            return arrs;
        }

        public void setArrs(final List<BsonArray> v) {
            arrs = v;
        }

        public Map<String, BsonDocument> getDocMap() {
            return docMap;
        }

        public void setDocMap(final Map<String, BsonDocument> v) {
            docMap = v;
        }

        public Box<BsonDocument> getBox() {
            return box;
        }

        public void setBox(final Box<BsonDocument> v) {
            box = v;
        }
    }

    public record BsonRecord(BsonDocument doc, RawBsonDocument raw, BsonArray arr) {
    }

    public static class Inner {
        private String id;
        private List<Long> nums;
        private LocalDate day;
        private byte[] data;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public List<Long> getNums() {
            return nums;
        }

        public void setNums(final List<Long> nums) {
            this.nums = nums;
        }

        public LocalDate getDay() {
            return day;
        }

        public void setDay(final LocalDate day) {
            this.day = day;
        }

        public byte[] getData() {
            return data;
        }

        public void setData(final byte[] data) {
            this.data = data;
        }
    }

    public record InnerRecord(long count, String name) {
    }

    public record SequencedFields(SequencedMap<String, Integer> byName, SequencedSet<Integer> numbers) {
    }

    abstract static class AbstractRow<K, V> implements Map<K, V> {
    }

    public static class NameBean {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class CustomBsonArray extends BsonArray {
    }

    public static final class NonNullBatch extends LinkedHashMap<String, Object> {
        @Override
        public void putAll(final Map<? extends String, ?> fields) {
            if (fields.containsValue(null)) {
                throw new NullPointerException("Null value in bulk copy");
            }
            super.putAll(fields);
        }
    }
}
