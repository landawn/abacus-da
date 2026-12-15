package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TimeZone;

import org.bson.BsonDocument;
import org.bson.BsonDocumentReader;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.codecs.DecoderContext;
import org.bson.types.BSONTimestamp;
import org.junit.jupiter.api.Test;

import com.mongodb.client.MongoIterable;

/**
 * Regression tests for the 2026-11-21 fixes of {@link MongoDBBase}: type variables nested in the type arguments a container
 * class gives its superclass (resolved at any depth and through every level), parameterized types of container classes that
 * do not hand their own type parameters on, and legacy BSONTimestamp text whose zone name was written by another JDK.
 */
@SuppressWarnings({ "serial", "rawtypes", "unchecked" })
public class MongoDBBaseFix20261121Test {

    // ---------------------------------------------------------------- fixtures: container classes

    public static class Nested<T> extends ArrayList<List<T>> {
    }

    public static class LongLists extends Nested<Long> {
    }

    public static class RawSuper extends Nested {
    }

    public static class Level2<E> extends ArrayList<E> {
    }

    public static class Level1<T> extends Level2<List<T>> {
    }

    public static class LongLevels extends Level1<Long> {
    }

    public static class ListMap<T> extends HashMap<String, List<T>> {
    }

    public static class LongListMap extends ListMap<Long> {
    }

    public static class Arrays2<T> extends ArrayList<T[]> {
    }

    public static class LongArrays extends Arrays2<Long> {
    }

    public static class ListArrays<T> extends ArrayList<List<T>[]> {
    }

    public static class LongListArrays extends ListArrays<Long> {
    }

    public static class Wild<T> extends ArrayList<List<? extends T>> {
    }

    public static class LongWild extends Wild<Long> {
    }

    public static class Two<K, V> extends LinkedHashMap<K, Map<String, List<V>>> {
    }

    public static class Half<V> extends Two<String, V> {
    }

    public static class LongHalf extends Half<Long> {
    }

    /** Its type parameters reach Map swapped. */
    public static class Swapped<V, K> extends HashMap<K, V> {
    }

    // ---------------------------------------------------------------- fixtures: beans

    public static class Base<T> {
        private List<List<T>> items;
        private Map<String, List<T>> map;

        public List<List<T>> getItems() {
            return items;
        }

        public void setItems(final List<List<T>> v) {
            items = v;
        }

        public Map<String, List<T>> getMap() {
            return map;
        }

        public void setMap(final Map<String, List<T>> v) {
            map = v;
        }
    }

    public static class LongBean extends Base<Long> {
    }

    public static class BoundBean {
        private LongLists lists;
        private Optional<LongLists> maybe;
        private LongLists[] array;
        private List<LongLists> listOfLists;
        private LongListMap map;
        private RawSuper rawSuper;

        public LongLists getLists() {
            return lists;
        }

        public void setLists(final LongLists v) {
            lists = v;
        }

        public Optional<LongLists> getMaybe() {
            return maybe;
        }

        public void setMaybe(final Optional<LongLists> v) {
            maybe = v;
        }

        public LongLists[] getArray() {
            return array;
        }

        public void setArray(final LongLists[] v) {
            array = v;
        }

        public List<LongLists> getListOfLists() {
            return listOfLists;
        }

        public void setListOfLists(final List<LongLists> v) {
            listOfLists = v;
        }

        public LongListMap getMap() {
            return map;
        }

        public void setMap(final LongListMap v) {
            map = v;
        }

        public RawSuper getRawSuper() {
            return rawSuper;
        }

        public void setRawSuper(final RawSuper v) {
            rawSuper = v;
        }
    }

    public static class ParameterizedBean {
        private Nested<Long> nested;
        private Optional<Nested<Long>> maybe;
        private Nested<Long>[] array;
        private Map<String, Nested<Long>> byName;
        private Swapped<Long, String> swapped;
        private Nested raw;
        private Nested<?> wild;

        public Nested<Long> getNested() {
            return nested;
        }

        public void setNested(final Nested<Long> v) {
            nested = v;
        }

        public Optional<Nested<Long>> getMaybe() {
            return maybe;
        }

        public void setMaybe(final Optional<Nested<Long>> v) {
            maybe = v;
        }

        public Nested<Long>[] getArray() {
            return array;
        }

        public void setArray(final Nested<Long>[] v) {
            array = v;
        }

        public Map<String, Nested<Long>> getByName() {
            return byName;
        }

        public void setByName(final Map<String, Nested<Long>> v) {
            byName = v;
        }

        public Swapped<Long, String> getSwapped() {
            return swapped;
        }

        public void setSwapped(final Swapped<Long, String> v) {
            swapped = v;
        }

        public Nested getRaw() {
            return raw;
        }

        public void setRaw(final Nested v) {
            raw = v;
        }

        public Nested<?> getWild() {
            return wild;
        }

        public void setWild(final Nested<?> v) {
            wild = v;
        }
    }

    // ---------------------------------------------------------------- helpers

    /** A BSON array of arrays of int32, as a Document holds it once decoded. */
    private static List<List<Integer>> int32Lists() {
        return List.of(List.of(1, 2));
    }

    private static MongoIterable<?> iterable(final List<?> rows) {
        final MongoIterable<Object> result = mock(MongoIterable.class);
        MongoIterableStubs.stubRows(result, rows);
        return result;
    }

    private static <T> T decode(final Class<T> cls, final BsonValue value) {
        final BsonDocumentReader reader = new BsonDocumentReader(new BsonDocument("v", value));
        reader.readStartDocument();
        reader.readName();

        return new MongoDBBase.GeneralCodec<>(cls).decode(reader, DecoderContext.builder().build());
    }

    private static String timestampTextWrittenIn(final String zone, final int time) {
        final TimeZone original = TimeZone.getDefault();

        try {
            TimeZone.setDefault(TimeZone.getTimeZone(zone));
            return new BSONTimestamp(time, 3).toString();
        } finally {
            TimeZone.setDefault(original);
        }
    }

    private static BSONTimestamp decodeTimestampTextIn(final String readerZone, final String text) {
        final TimeZone original = TimeZone.getDefault();

        try {
            TimeZone.setDefault(TimeZone.getTimeZone(readerZone));
            return decode(BSONTimestamp.class, new BsonString(text));
        } finally {
            TimeZone.setDefault(original);
        }
    }

    /** The epoch seconds of {@code local} (yyyy-MM-ddTHH:mm:ss) in {@code zone}. */
    private static int epochSecond(final String local, final String zone) {
        return (int) LocalDateTime.parse(local).atZone(ZoneId.of(zone)).toEpochSecond();
    }

    // ---------------------------------------------------------------- type variables nested in supertype arguments

    /**
     * A container class whose element or value type holds a type variable bound further down (LongLists extends Nested&lt;Long&gt;,
     * Nested&lt;T&gt; extends ArrayList&lt;List&lt;T&gt;&gt;) is read with that type, as a converted value and as a row type: nested in
     * a parameterized type, through several levels, in a map value, as an array component and as a wildcard bound (failed
     * before this change: only a bare type variable was substituted, so the inner values stayed the decoded Integers, heap
     * pollution). A class with a raw supertype states no type and keeps the decoded values; a raw generic row class (Nested)
     * is read as the class bound to Object: its elements are lists, whose own elements stay as decoded.
     */
    @Test
    public void containerClass_typeVariableNestedInSupertypeArgument_isResolvedAtAnyDepth() {
        final LongLists converted = MongoDBBase.convertBsonValue(int32Lists(), LongLists.class);
        final LongLists row = MongoDBBase.readRow(new Document("a", List.of(1)), LongLists.class);
        // toList reads the single field of a document as the collection itself (readRow: each field as an element)
        final List<?> listed = (List<?>) MongoDBBase.toList(iterable(List.of(new Document("a", int32Lists()))), LongLists.class).get(0);
        final LongLevels levels = MongoDBBase.convertBsonValue(int32Lists(), LongLevels.class);
        final LongListMap map = MongoDBBase.convertBsonValue(new Document("k", List.of(1)), LongListMap.class);
        final LongListMap mapRow = MongoDBBase.readRow(new Document("k", List.of(1)), LongListMap.class);
        final Object datasetCell = MongoDBBase.extractData(List.of("k"), iterable(List.of(new Document("k", List.of(1)))), LongListMap.class)
                .toList(Object[].class)
                .get(0)[0];
        final LongArrays arrays = MongoDBBase.convertBsonValue(int32Lists(), LongArrays.class);
        final LongListArrays listArrays = MongoDBBase.convertBsonValue(List.of(List.of(List.of(1))), LongListArrays.class);
        final LongWild wild = MongoDBBase.convertBsonValue(int32Lists(), LongWild.class);
        final LongHalf half = MongoDBBase.convertBsonValue(new Document("k", new Document("n", List.of(1))), LongHalf.class);
        final RawSuper rawSuper = MongoDBBase.convertBsonValue(int32Lists(), RawSuper.class);
        final Nested rawRow = MongoDBBase.readRow(new Document("a", List.of(1)), Nested.class);

        assertAll(() -> assertEquals(List.of(1L, 2L), converted.get(0)), () -> assertEquals(Long.valueOf(1), converted.get(0).get(0)),
                () -> assertEquals(List.of(1L), row.get(0)), () -> assertEquals(List.of(1L, 2L), listed.get(0)),
                () -> assertEquals(List.of(1L, 2L), levels.get(0)), () -> assertEquals(List.of(1L), map.get("k")),
                () -> assertEquals(List.of(1L), mapRow.get("k")), () -> assertEquals(List.of(1L), datasetCell),
                () -> assertArrayEquals(new Long[] { 1L, 2L }, arrays.get(0)), () -> assertInstanceOf(List[].class, listArrays.get(0)),
                () -> assertEquals(List.of(1L), listArrays.get(0)[0]), () -> assertEquals(List.of(1L, 2L), wild.get(0)),
                () -> assertEquals(Map.of("n", List.of(1L)), half.get("k")),
                // nothing stated: no conversion, no failure
                () -> assertEquals(List.of(1, 2), rawSuper.get(0)), () -> assertEquals(List.of(1), rawRow.get(0)));
    }

    /**
     * Bean properties declared with such a class (as the property type, an Optional's, an array's component, a List's element
     * and a Map class) hold the bound element type (failed before this change: the decoded Integers). A property declared with a type
     * variable in a generic base bean was and is resolved by bean mapping.
     */
    @Test
    public void beanProperties_ofContainerClassesBindingANestedTypeVariable_holdTheBoundType() {
        final Document doc = new Document("lists", int32Lists()).append("maybe", int32Lists())
                .append("array", List.of(int32Lists()))
                .append("listOfLists", List.of(int32Lists()))
                .append("map", new Document("k", List.of(1)))
                .append("rawSuper", int32Lists());
        final BoundBean bean = MongoDBBase.toEntity(doc, BoundBean.class);
        final LongBean generic = MongoDBBase.toEntity(new Document("items", int32Lists()).append("map", new Document("k", List.of(1))), LongBean.class);

        assertAll(() -> assertEquals(List.of(1L, 2L), bean.getLists().get(0)), () -> assertEquals(Long.valueOf(2), bean.getLists().get(0).get(1)),
                () -> assertEquals(List.of(1L, 2L), bean.getMaybe().get().get(0)), () -> assertEquals(List.of(1L, 2L), bean.getArray()[0].get(0)),
                () -> assertEquals(List.of(1L, 2L), bean.getListOfLists().get(0).get(0)), () -> assertEquals(List.of(1L), bean.getMap().get("k")),
                () -> assertEquals(List.of(1, 2), bean.getRawSuper().get(0)), () -> assertEquals(List.of(1L, 2L), generic.getItems().get(0)),
                () -> assertEquals(List.of(1L), generic.getMap().get("k")));
    }

    /**
     * A property declared as a parameterized type of a container class that does not hand its type parameters on
     * (Nested&lt;Long&gt;, whose elements are List&lt;Long&gt;; Swapped&lt;Long, String&gt;, a Map&lt;String, Long&gt;) is read with the
     * element, key and value types its class gives Collection or Map (failed before this change: the type argument was taken for the
     * element type, "[1, 2] is not a valid Long" and "k is not a valid Long"), also when the stored values need no
     * conversion (int64). The raw and the wildcard type of Nested are read as the class bound to Object: lists, whose own
     * elements stay as decoded.
     */
    @Test
    public void beanProperties_ofParameterizedContainerTypes_useTheTypesTheirClassGivesTheContainer() {
        final ParameterizedBean nested = MongoDBBase.toEntity(new Document("nested", int32Lists()), ParameterizedBean.class);
        final ParameterizedBean int64 = MongoDBBase.toEntity(new Document("nested", List.of(List.of(1L))), ParameterizedBean.class);
        final ParameterizedBean maybe = MongoDBBase.toEntity(new Document("maybe", int32Lists()), ParameterizedBean.class);
        final ParameterizedBean array = MongoDBBase.toEntity(new Document("array", List.of(int32Lists())), ParameterizedBean.class);
        final ParameterizedBean byName = MongoDBBase.toEntity(new Document("byName", new Document("k", int32Lists())), ParameterizedBean.class);
        final ParameterizedBean swapped = MongoDBBase.toEntity(new Document("swapped", new Document("k", 1)), ParameterizedBean.class);
        final ParameterizedBean raw = MongoDBBase.toEntity(new Document("raw", int32Lists()).append("wild", int32Lists()), ParameterizedBean.class);

        assertAll(() -> assertInstanceOf(Nested.class, nested.getNested()), () -> assertEquals(List.of(1L, 2L), nested.getNested().get(0)),
                () -> assertEquals(Long.valueOf(1), nested.getNested().get(0).get(0)), () -> assertInstanceOf(Nested.class, int64.getNested()),
                () -> assertEquals(List.of(1L), int64.getNested().get(0)), () -> assertEquals(List.of(1L, 2L), maybe.getMaybe().get().get(0)),
                () -> assertEquals(List.of(1L, 2L), array.getArray()[0].get(0)), () -> assertEquals(List.of(1L, 2L), byName.getByName().get("k").get(0)),
                () -> assertInstanceOf(Swapped.class, swapped.getSwapped()), () -> assertEquals(Map.of("k", 1L), swapped.getSwapped()),
                () -> assertEquals(List.of(1, 2), raw.getRaw().get(0)), () -> assertEquals(List.of(1, 2), raw.getWild().get(0)));
    }

    // ---------------------------------------------------------------- legacy BSONTimestamp text written by another JDK

    /**
     * The same instant as JDK 21 ("TRT") and as JDK 25 ("GMT+03:00") wrote it in Europe/Istanbul reads back exactly in Istanbul
     * under either JDK (failed before this change: under JDK 25 the "TRT" text was not read at all, under JDK 21 the "GMT+03:00" text
     * was read at the literal offset, an hour early for this date before the zone's move to +03:00); so do the daylight names
     * ("TRST", "GMT+04:00") of a summer instant.
     */
    @Test
    public void legacyBsonTimestampText_eitherJdkSpelling_isExactInTheWritingZone() {
        final int january2011 = 1295092800; // 2011-01-15T12:00:00Z, 14:00 in Istanbul (+02:00 then)
        final int july2011 = 1310731200; // 2011-07-15T12:00:00Z, 15:00 in Istanbul (+03:00, daylight time, then)

        assertAll(() -> assertEquals(january2011, decodeTimestampTextIn("Europe/Istanbul", "TS time:Sat Jan 15 14:00:00 TRT 2011 inc:3").getTime()),
                () -> assertEquals(january2011, decodeTimestampTextIn("Europe/Istanbul", "TS time:Sat Jan 15 14:00:00 GMT+03:00 2011 inc:3").getTime()),
                () -> assertEquals(3, decodeTimestampTextIn("Europe/Istanbul", "TS time:Sat Jan 15 14:00:00 TRT 2011 inc:3").getInc()),
                () -> assertEquals(july2011, decodeTimestampTextIn("Europe/Istanbul", "TS time:Fri Jul 15 15:00:00 TRST 2011 inc:3").getTime()),
                () -> assertEquals(july2011, decodeTimestampTextIn("Europe/Istanbul", "TS time:Fri Jul 15 15:00:00 GMT+04:00 2011 inc:3").getTime()),
                // the running JDK's own text, whichever spelling it uses
                () -> assertEquals(january2011, decodeTimestampTextIn("Europe/Istanbul", timestampTextWrittenIn("Europe/Istanbul", january2011)).getTime()),
                () -> assertEquals(july2011, decodeTimestampTextIn("Europe/Istanbul", timestampTextWrittenIn("Europe/Istanbul", july2011)).getTime()));
    }

    /**
     * Short names only JDK 21 gives a zone are read in any zone under any JDK, by that zone's rules (failed before this change under
     * JDK 25, which has no such names: the text was not read): standard names, a daylight name, and a name of a zone whose
     * offset changed, which is then exact everywhere.
     */
    @Test
    public void legacyBsonTimestampText_shortNamesOfAnotherJdk_areReadInAnyZone() {
        for (final String readerZone : new String[] { "UTC", "America/Los_Angeles", "Asia/Tokyo" }) {
            assertAll(readerZone, () -> assertEquals(1295092800, decodeTimestampTextIn(readerZone, "TS time:Sat Jan 15 14:00:00 TRT 2011 inc:3").getTime()),
                    () -> assertEquals(epochSecond("2024-07-01T09:00:00", "Asia/Singapore"),
                            decodeTimestampTextIn(readerZone, "TS time:Mon Jul 01 09:00:00 SGT 2024 inc:3").getTime()),
                    () -> assertEquals(epochSecond("2024-07-01T09:00:00", "America/Argentina/Buenos_Aires"),
                            decodeTimestampTextIn(readerZone, "TS time:Mon Jul 01 09:00:00 ART 2024 inc:3").getTime()),
                    () -> assertEquals(epochSecond("2024-07-01T09:00:00", "Asia/Bangkok"),
                            decodeTimestampTextIn(readerZone, "TS time:Mon Jul 01 09:00:00 ICT 2024 inc:3").getTime()),
                    // Santiago's daylight time of January (-03:00)
                    () -> assertEquals(epochSecond("2024-01-15T09:00:00", "America/Santiago"),
                            decodeTimestampTextIn(readerZone, "TS time:Mon Jan 15 09:00:00 CLST 2024 inc:3").getTime()));
        }
    }

    /**
     * A default zone given by an old three-letter id ({@code -Duser.timezone=AGT}) carries the names of its region
     * (America/Argentina/Buenos_Aires) under every JDK: its JDK 21 text ("ART") is exact when read in it under JDK 25 too (it was
     * not read there: the names of another JDK were looked up by the three-letter id, which the table does not list).
     */
    @Test
    public void legacyBsonTimestampText_defaultZoneWithThreeLetterId_carriesItsRegionsNames() {
        assertEquals(epochSecond("1990-04-13T22:07:00", "America/Argentina/Buenos_Aires"),
                decodeTimestampTextIn("AGT", "TS time:Fri Apr 13 22:07:00 ART 1990 inc:3").getTime());
    }

    /**
     * The disambiguation rules hold for the other JDK's names too, alike under every JDK: a name zones of different offsets
     * share under some JDK ("AST": the Atlantic zones, and under JDK 21 the Arabian ones) is read in a zone that carries it
     * and not read elsewhere (before this change JDK 25, which names only the Atlantic zones so, read it elsewhere as Atlantic time and
     * did not read it in Riyadh); a name of the wrong season and a name no zone has are not read.
     */
    @Test
    public void legacyBsonTimestampText_otherJdkNames_keepTheDisambiguationRules() {
        final String ast = "TS time:Mon Jan 15 09:00:00 AST 2024 inc:3";

        assertAll(() -> assertEquals(epochSecond("2024-01-15T09:00:00", "Asia/Riyadh"), decodeTimestampTextIn("Asia/Riyadh", ast).getTime()),
                () -> assertEquals(epochSecond("2024-01-15T09:00:00", "America/Halifax"), decodeTimestampTextIn("America/Halifax", ast).getTime()),
                () -> assertThrows(IllegalArgumentException.class, () -> decodeTimestampTextIn("UTC", ast)),
                // Santiago is on standard time (CLT) in July: "CLST" is never written then
                () -> assertThrows(IllegalArgumentException.class, () -> decodeTimestampTextIn("UTC", "TS time:Mon Jul 01 09:00:00 CLST 2024 inc:3")),
                () -> assertThrows(IllegalArgumentException.class, () -> decodeTimestampTextIn("UTC", "TS time:Mon Jul 01 09:00:00 XQZT 2024 inc:3")),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> decodeTimestampTextIn("Europe/Istanbul", "TS time:Mon Jul 01 09:00:00 XQZT 2024 inc:3")));
    }
}
