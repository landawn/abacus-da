package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.util.Arrays;
import java.util.Comparator;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.bson.Document;
import org.bson.types.Binary;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.util.Dataset;
import com.mongodb.BasicDBObject;
import com.mongodb.client.MongoIterable;

public class MongoMixedRowRegressionTest extends TestBase {

    @Test
    public void scalarProjectionsReadEachRowsOwnKeyAndKeepNullRowsDistinctFromMissingFields() {
        final Map<String, Object> first = new IdentityHashMap<>();
        final Map<String, Object> second = new IdentityHashMap<>();
        first.put(new String("value"), 7);
        second.put(new String("value"), 8L);
        assertEquals(List.of(7L, 8L), MongoDBBase.toList(iterable(List.of(first, second)), Long.class));

        first.clear();
        first.put(new String("_id"), 4L);
        assertEquals(List.of(4, 5), MongoDBBase.toList(iterable(List.of(first, Map.of("_id", 5))), int.class));
        final List<?> rows = Arrays.asList(null, first, new Document(), second, first);
        assertEquals(Arrays.asList(null, 0, 0, 8, 0), MongoDBBase.toList(iterable(rows), int.class));
        assertEquals(Arrays.asList(7, null), MongoDBBase.toList(iterable(List.of(new Document(null, 7), Map.of("_id", 5))), Integer.class));
    }

    @Test
    public void datasetProjectionUsesStringEqualityForIdentityMapColumnsAndPaths() {
        final Map<String, Object> row = new IdentityHashMap<>();
        final Map<String, Object> nested = new IdentityHashMap<>();
        nested.put(new String("b"), 4);
        row.put(new String("value"), 2);
        row.put(new String("a"), nested);
        final List<?> rows = List.of(new Document("value", 1).append("a", new Document("b", 3)), row);

        assertEquals(List.of(1, 2), MongoDBBase.extractData(rows, Map.class).getColumn("value"));
        assertEquals(List.of(1, 2), MongoDBBase.extractData(List.of("value"), rows, Map.class).getColumn("value"));
        assertEquals(List.of(1, 2), MongoDBBase.extractData(List.of("value"), rows, Object.class).getColumn("value"));
        assertEquals(List.of(3, 4), MongoDBBase.extractData(List.of("a.b"), rows, Object.class).getColumn("a.b"));
    }

    @Test
    public void duplicateIdentityMapKeysAreRejectedBeforeSelectingAnArbitraryIdentifier() {
        final Map<String, Object> row = new IdentityHashMap<>();
        row.put(new String("_id"), "first");
        row.put(new String("_id"), "second");

        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable(List.of(row)), String.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable(List.of(row)), AnnotatedRow.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of(row), Map.class));
    }

    @Test
    public void mapRowsConvertKeysBeforeTheTargetComparatorSeesThem() {
        final Document fields = new Document("1", 7).append("2", 8);
        final Map<Long, Long> expected = Map.of(1L, 7L, 2L, 8L);
        assertEquals(expected, MongoDBBase.readRow(fields, NumericKeyMap.class));
        assertEquals(List.of(expected), MongoDBBase.toList(iterable(List.of(fields)), NumericKeyMap.class));
        assertEquals(new Document("1", 7).append("2", 8), fields);
    }

    @Test
    public void mapRowsNeverDropAFieldThatCollidesInTheTarget() {
        final Document fields = new Document("x", 1).append("X", 2);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(fields, IgnoreCaseMap.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable(List.of(fields)), IgnoreCaseMap.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(new Document("1", 1).append("01", 2), NumericKeyMap.class));
    }

    @Test
    public void documentAndMapRowsConvertToBeansInEitherOrder() {
        final ObjectId id = new ObjectId("507f1f77bcf86cd799439011");
        final Document document = new Document("_id", id).append("name", "document");
        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("_id", id);
        map.put("name", "map");
        final BasicDBObject legacyDocument = new BasicDBObject("_id", id).append("name", "legacy");

        for (final List<?> rows : List.of(Arrays.asList(document, null, map, legacyDocument), Arrays.asList(map, null, legacyDocument, document))) {
            final List<Row> converted = MongoDBBase.toList(iterable(rows), Row.class);

            assertEquals(4, converted.size());
            assertNull(converted.get(1));
            for (final int index : new int[] { 0, 2, 3 }) {
                assertEquals(id.toHexString(), converted.get(index).getId());
                assertEquals(((Map<?, ?>) rows.get(index)).get("name"), converted.get(index).getName());
            }
        }

        assertSame(id, document.get("_id"));
        assertSame(id, map.get("_id"));
        assertSame(id, legacyDocument.get("_id"));
    }

    @Test
    public void documentAndMapRowsConvertToConcreteMapsInEitherOrder() {
        final Document document = new Document("name", "document");
        final Map<String, Object> map = Map.of("name", "map");

        for (final List<?> rows : List.of(Arrays.asList(document, null, map), Arrays.asList(map, null, document))) {
            final List<TreeMap> converted = MongoDBBase.toList(iterable(rows), TreeMap.class);

            assertEquals(rows.size(), converted.size());
            assertEquals(TreeMap.class, converted.get(0).getClass());
            assertEquals(((Map<?, ?>) rows.get(0)).get("name"), converted.get(0).get("name"));
            assertNull(converted.get(1));
            assertEquals(TreeMap.class, converted.get(2).getClass());
            assertEquals(((Map<?, ?>) rows.get(2)).get("name"), converted.get(2).get("name"));
        }
    }

    @Test
    public void documentRowsUseCapacityAwareMapConstructors() {
        final Document first = new Document("name", "first").append("count", 2);
        final Document second = new Document("name", "second");

        final List<CapacityMap> converted = MongoDBBase.toList(iterable(Arrays.asList(first, null, second)), CapacityMap.class);

        assertEquals(new LinkedHashMap<>(first), converted.get(0));
        assertEquals(2, converted.get(0).expectedSize);
        assertNull(converted.get(1));
        assertEquals(new LinkedHashMap<>(second), converted.get(2));
        assertEquals(1, converted.get(2).expectedSize);
    }

    @Test
    public void mixedMapRowsUseOneMapFactoryChosenByTheFirstRow() {
        final Row bean = new Row();
        bean.setId("bean-id");
        bean.setName("bean");
        final Document document = new Document("name", "document").append("count", 2);
        final Map<String, Object> map = Map.of("name", "map");

        // A Document result keeps its size-aware creators for every row: other rows were built by a no-argument supplier
        // that this map type lacks.
        final List<CapacityMap> sized = MongoDBBase.toList(iterable(Arrays.asList(document, map, bean)), CapacityMap.class);
        assertEquals(List.of(2, 1), List.of(sized.get(0).expectedSize, sized.get(1).expectedSize));
        assertEquals(new LinkedHashMap<>(map), sized.get(1));
        assertEquals(Map.of("id", "bean-id", "name", "bean"), sized.get(2));

        // A mixed result is not built two ways: a Document first row selects the size-aware factory for every row, and any
        // other first row keeps the no-argument supplier for every row, including a later Document, as before.
        for (final Map.Entry<List<?>, String> example : List.<Map.Entry<List<?>, String>> of(Map.entry(Arrays.asList(document, map, bean), "sized"),
                Map.entry(Arrays.asList(map, document), "supplied"), Map.entry(Arrays.asList(bean, document, map), "supplied"))) {
            for (final TrackingMap converted : MongoDBBase.toList(iterable(example.getKey()), TrackingMap.class)) {
                assertEquals(example.getValue(), converted.creator);
            }
        }
    }

    @Test
    public void extractDataConvertsMixedRowsIndividually() {
        final Row bean = new Row();
        bean.setId("bean-id");
        bean.setName("bean");
        final Document document = new Document("id", "document-id").append("name", "document");
        final Map<String, Object> map = Map.of("id", "map-id", "name", "map");

        // A Document first row cast every later row to Document, and Map rows were iterated as maps: both failed a cast.
        assertEquals(List.of("document", "map", "bean"), MongoDBBase.extractData(Arrays.asList(document, map, bean), Row.class).getColumn("name"));
        assertEquals(List.of("map", "bean"), MongoDBBase.extractData(Arrays.asList(map, bean), Map.class).getColumn("name"));
        assertEquals(List.of("document", "bean"), MongoDBBase.extractData(Arrays.asList(document, bean), Map.class).getColumn("name"));
    }

    @Test
    public void mixedDocumentMapAndBeanRowsConvertWithLeadingNulls() {
        final Row bean = new Row();
        bean.setId("bean-id");
        bean.setName("bean");
        final Document document = new Document("id", "document-id").append("name", "document");
        final Map<String, Object> map = Map.of("id", "map-id", "name", "map");

        for (final List<?> rows : List.of(Arrays.asList(null, document, map, bean), Arrays.asList(null, bean, map, document))) {
            final List<Row> beans = MongoDBBase.toList(iterable(rows), Row.class);
            final List<TreeMap> maps = MongoDBBase.toList(iterable(rows), TreeMap.class);
            assertNull(beans.get(0));
            assertNull(maps.get(0));
            assertEquals(4, beans.size());
            assertEquals(4, maps.size());

            for (int i = 1; i < rows.size(); i++) {
                final Object source = rows.get(i);
                final String expectedId = source == bean ? bean.getId() : (String) ((Map<?, ?>) source).get("id");
                final String expectedName = source == bean ? bean.getName() : (String) ((Map<?, ?>) source).get("name");
                assertEquals(expectedId, beans.get(i).getId());
                assertEquals(expectedName, beans.get(i).getName());
                assertEquals(Map.of("id", expectedId, "name", expectedName), maps.get(i));
            }
        }

        assertEquals("bean-id", bean.getId());
        assertEquals("bean", bean.getName());
    }

    @Test
    public void identityMapKeysUseDocumentIdentifierSemantics() {
        final ObjectId id = new ObjectId("507f1f77bcf86cd799439011");
        final Map<String, Object> source = new IdentityHashMap<>();
        final String idField = new String("_id");
        source.put(idField, id);

        final AnnotatedRow converted = MongoDBBase.toList(iterable(List.of(source)), AnnotatedRow.class).get(0);

        assertEquals(id.toHexString(), converted.getKey());
        assertSame(id, source.get(idField));
        assertEquals(1, source.size());
    }

    @Test
    public void caseInsensitiveMapKeysUseDocumentIdentifierSemantics() {
        final ObjectId id = new ObjectId("507f1f77bcf86cd799439011");
        final Map<String, Object> source = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        source.put("_ID", id);
        source.put("key", "own-key");

        final AnnotatedRow converted = MongoDBBase.toList(iterable(List.of(source)), AnnotatedRow.class).get(0);

        assertEquals("own-key", converted.getKey());
        assertSame(id, source.get("_ID"));
        assertEquals(2, source.size());
    }

    /** A bean row next to a map row, or read for a map class binding its value type, lost every column not named by its Java property. */
    @Test
    public void beanRowsOfAMapTargetAreReadByIdentifierColumnAndAliasNames() {
        final CountRow bean = new CountRow();
        bean.setKey("1");
        bean.setCount(2);
        final Document document = new Document("_id", 3L).append("row_count", 4L).append("KEY", 5L);
        final List<String> columns = List.of("_id", "row_count", "KEY", "count", "unknown");

        for (final Class<?> target : List.of(Map.class, Document.class, LongValues.class)) {
            for (final List<?> rows : List.of(List.of(bean, document), List.of(document, bean))) {
                final Dataset data = MongoDBBase.extractData(columns, rows, target);
                final int beanRow = rows.indexOf(bean);

                assertEquals(columns, data.columnNames());
                assertEquals("[1, 2, 1, 2, null]", data.getRow(beanRow).toString(), target.getName());
                assertEquals("[3, 4, 5, null, null]", data.getRow(1 - beanRow).toString(), target.getName());
            }

            assertEquals("[1, 2, 1, 2, null]", MongoDBBase.extractData(columns, List.of(bean), target).getRow(0).toString(), target.getName());
        }

        // the values of a bean row are converted to the value type its map class binds
        assertEquals(List.of(1L), MongoDBBase.extractData(List.of("_id"), List.of(bean), LongValues.class).getColumn("_id"));
    }

    /** A null value for the only non-_id column made a null row, so the selected _id was silently read as null. */
    @Test
    public void scalarRowsNeedOneSelectedColumnWhateverTheirValuesAre() {
        final List<Document> rows = List.of(new Document("_id", "d1").append("name", null));

        for (final List<String> columns : List.of(List.of("name", "_id"), List.of("_id", "name"), List.of("_id", "unknown"))) {
            for (final Class<?> target : List.of(String.class, Integer.class, int.class, Comparable.class)) {
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(columns, rows, target));
                assertTrue(e.getMessage().contains(columns.toString()), e.getMessage());
            }
        }

        assertEquals(Arrays.asList((Object) null), MongoDBBase.extractData(List.of("name"), rows, String.class).getColumn("name"));
        // a null row itself is still a row of null values
        assertEquals(1, MongoDBBase.extractData(List.of("name", "_id"), Arrays.asList((Object) null), String.class).size());
    }

    /** The elements of the array read for a primitive array row filled the columns by position: _id was 1 and v was 2. */
    @Test
    public void aPrimitiveArrayRowIsTheCellOfItsOneSelectedColumn() {
        final List<Document> rows = List.of(new Document("_id", 9).append("v", List.of(1, 2)), new Document("_id", 8).append("v", null),
                new Document("_id", 7).append("v", 3));

        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of("_id", "v"), rows.subList(0, 1), int[].class));

        final List<Object> cells = MongoDBBase.extractData(List.of("v"), rows, int[].class).getColumn("v");
        assertArrayEquals(new int[] { 1, 2 }, (int[]) cells.get(0));
        assertNull(cells.get(1));
        assertArrayEquals(new int[] { 3 }, (int[]) cells.get(2));

        final List<Document> binaries = List.of(new Document("_id", 9).append("v", new Binary(new byte[] { 4, 5 })));
        assertArrayEquals(new byte[] { 4, 5 }, (byte[]) MongoDBBase.extractData(List.of("v"), binaries, byte[].class).getColumn("v").get(0));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of("_id", "v"), binaries, byte[].class));

        // an object array row still holds one value per column
        assertEquals("[9, 5]",
                MongoDBBase.extractData(List.of("_id", "v"), List.of(new Document("v", 5).append("_id", 9)), Integer[].class).getRow(0).toString());
    }

    // ---- 2026-10-19 mongomem ----

    @Test
    public void mapFactoryIsChosenByTheFirstNonNullRowEvenWhenItIsKeptUntilALaterRowNeedsConversion() {
        // toList now converts while streaming and keeps rows that already have the requested type until one does not.
        // The factory must still come from the first non-null row of the whole result, and the kept rows converted with it.
        final TrackingMap kept = new TrackingMap(4);
        kept.put("name", "kept");
        final Document document = new Document("name", "document");

        final List<TrackingMap> supplied = MongoDBBase.toList(iterable(Arrays.asList(null, kept, document)), TrackingMap.class);
        final List<TrackingMap> sized = MongoDBBase.toList(iterable(Arrays.asList(null, document, kept)), TrackingMap.class);

        org.junit.jupiter.api.Assertions.assertAll(() -> assertNull(supplied.get(0)), () -> assertEquals("supplied", supplied.get(1).creator),
                () -> assertEquals("supplied", supplied.get(2).creator), () -> assertEquals(new LinkedHashMap<>(kept), supplied.get(1)),
                () -> org.junit.jupiter.api.Assertions.assertNotSame(kept, supplied.get(1)), () -> assertEquals(new LinkedHashMap<>(document), supplied.get(2)),
                () -> assertNull(sized.get(0)), () -> assertEquals("sized", sized.get(1).creator), () -> assertEquals("sized", sized.get(2).creator),
                () -> assertEquals(new LinkedHashMap<>(kept), sized.get(2)));
    }

    // ---- end 2026-10-19 mongomem ----

    @SuppressWarnings({ "unchecked", "rawtypes" })
    private static MongoIterable<?> iterable(final List<?> rows) {
        final MongoIterable<Object> result = mock(MongoIterable.class);
        MongoIterableStubs.stubRows(result, rows);
        return result;
    }

    public static class NumericKeyMap extends TreeMap<Long, Long> {
        private static final long serialVersionUID = 1L;

        public NumericKeyMap() {
            super(Comparator.comparingLong(Long::longValue));
        }
    }

    public static class IgnoreCaseMap extends TreeMap<String, Long> {
        private static final long serialVersionUID = 1L;

        public IgnoreCaseMap() {
            super(String.CASE_INSENSITIVE_ORDER);
        }
    }

    public static class Row {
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

    public static class CountRow {
        @Id
        private String key;
        @Column("row_count")
        private int count;

        public String getKey() {
            return key;
        }

        public void setKey(final String key) {
            this.key = key;
        }

        public int getCount() {
            return count;
        }

        public void setCount(final int count) {
            this.count = count;
        }
    }

    public static class LongValues extends LinkedHashMap<String, Long> {
        private static final long serialVersionUID = 1L;
    }

    public static class AnnotatedRow {
        @Id
        private String key;

        public String getKey() {
            return key;
        }

        public void setKey(final String key) {
            this.key = key;
        }
    }

    public static class TrackingMap extends LinkedHashMap<String, Object> {
        private final String creator;

        public TrackingMap() {
            creator = "supplied";
        }

        public TrackingMap(final int expectedSize) {
            super(expectedSize);
            creator = "sized";
        }
    }

    public static class CapacityMap extends LinkedHashMap<String, Object> {
        private final int expectedSize;

        public CapacityMap(final int expectedSize) {
            super(expectedSize);
            this.expectedSize = expectedSize;
        }
    }
}
