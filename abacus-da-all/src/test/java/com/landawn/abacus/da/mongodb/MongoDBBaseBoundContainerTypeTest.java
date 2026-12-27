package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonDocumentReader;
import org.bson.BsonInt32;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.codecs.DecoderContext;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.annotation.Type;
import com.mongodb.client.MongoIterable;

/**
 * Unit tests for bound generic container classes in {@link MongoDBBase}: a raw, wildcard or all-Object type of a generic
 * container class keeps the element, key and value types the class fixes without its own type parameters, and the type
 * variables an inner class takes from its enclosing classes are bound by the owner types of a parameterized type
 * (Outer&lt;Long&gt;.Rows), as a supertype and as a declared property type.
 */
@SuppressWarnings({ "serial", "rawtypes", "unchecked" })
public class MongoDBBaseBoundContainerTypeTest {
    // The bean parser expands an unannotated property eagerly. A shallow descriptor lets MongoDBBase
    // resolve one collection layer at a time, including graphs deeper than the metadata depth limit.
    private static final String TYPES = "com.landawn.abacus.da.mongodb.MongoDBBaseBoundContainerTypeTest$";

    // ---------------------------------------------------------------- fixtures: generic classes fixing their types themselves

    public static class Fixed<T> extends ArrayList<Long> {
    }

    public static class FixedMap<T> extends HashMap<String, Long> {
    }

    /** Fixes its key type; its value type depends on its own parameter. */
    public static class Half<T> extends HashMap<Long, List<T>> {
    }

    public static class GenericList<T> extends ArrayList<T> {
    }

    /** A self-referential bound, and an element type that does not depend on the parameter. */
    public static class SelfFixed<T extends Comparable<T>> extends ArrayList<Long> {
    }

    /** A self-referential bound on a parameter that is handed on. */
    public static class SelfList<T extends SelfList<T>> extends ArrayList<T> {
    }

    public static class Nested<T> extends ArrayList<List<T>> {
    }

    // ---------------------------------------------------------------- fixtures: inner classes of generic classes

    public static class Outer<T> {
        public class Rows extends ArrayList<List<T>> {
        }

        /** Its superclass is the inner class above, of the same enclosing type. */
        public class Sub extends Rows {
        }

        /** An inner class with a type parameter of its own. */
        public class Pairs<U> extends ArrayList<Map<T, U>> {
        }

        /** Its elements are of an inner class. */
        public class Table extends ArrayList<Rows> {
        }

        public class Dict extends HashMap<String, List<T>> {
        }

        /** Gives Collection its element type through an interface. */
        public class Bag implements Collection<List<T>> {
            private final List<List<T>> items = new ArrayList<>();

            @Override
            public int size() {
                return items.size();
            }

            @Override
            public boolean isEmpty() {
                return items.isEmpty();
            }

            @Override
            public boolean contains(final Object o) {
                return items.contains(o);
            }

            @Override
            public Iterator<List<T>> iterator() {
                return items.iterator();
            }

            @Override
            public Object[] toArray() {
                return items.toArray();
            }

            @Override
            public <A> A[] toArray(final A[] a) {
                return items.toArray(a);
            }

            @Override
            public boolean add(final List<T> e) {
                return items.add(e);
            }

            @Override
            public boolean remove(final Object o) {
                return items.remove(o);
            }

            @Override
            public boolean containsAll(final Collection<?> c) {
                return items.containsAll(c);
            }

            @Override
            public boolean addAll(final Collection<? extends List<T>> c) {
                return items.addAll(c);
            }

            @Override
            public boolean removeAll(final Collection<?> c) {
                return items.removeAll(c);
            }

            @Override
            public boolean retainAll(final Collection<?> c) {
                return items.retainAll(c);
            }

            @Override
            public void clear() {
                items.clear();
            }
        }

        /** A static nested class takes nothing from the enclosing class. */
        public static class StaticRows<E> extends ArrayList<List<E>> {
        }
    }

    // Creates the enclosing instance that a subclass of an inner class passes to its superclass. The type is stated in the call because
    // Eclipse does not infer it in "new Outer<>().super()", and its clean-up shortens "new Outer<Long>().super()" to that.
    private static <T> Outer<T> outer() {
        return new Outer<>();
    }

    public static class LongRows extends Outer<Long>.Rows {
        public LongRows() {
            MongoDBBaseBoundContainerTypeTest.<Long> outer().super();
        }
    }

    public static class LongSub extends Outer<Long>.Sub {
        public LongSub() {
            MongoDBBaseBoundContainerTypeTest.<Long> outer().super();
        }
    }

    public static class LongPairs extends Outer<Long>.Pairs<Long> {
        public LongPairs() {
            MongoDBBaseBoundContainerTypeTest.<Long> outer().super();
        }
    }

    public static class LongTable extends Outer<Long>.Table {
        public LongTable() {
            MongoDBBaseBoundContainerTypeTest.<Long> outer().super();
        }
    }

    public static class LongDict extends Outer<Long>.Dict {
        public LongDict() {
            MongoDBBaseBoundContainerTypeTest.<Long> outer().super();
        }
    }

    public static class LongBag extends Outer<Long>.Bag {
        public LongBag() {
            MongoDBBaseBoundContainerTypeTest.<Long> outer().super();
        }
    }

    /** Hands its own parameter on to the enclosing type of its superclass. */
    public static class Mid<X> extends Outer<X>.Rows {
        public Mid() {
            MongoDBBaseBoundContainerTypeTest.<X> outer().super();
        }
    }

    public static class LongMid extends Mid<Long> {
    }

    /** The enclosing type of its superclass is raw: nothing is bound. */
    public static class RawOwnerRows extends Outer.Rows {
        public RawOwnerRows() {
            new Outer().super();
        }
    }

    public static class LongStaticRows extends Outer.StaticRows<Long> {
    }

    public static class A<X> {
        public class B<Y> {
            public class C extends ArrayList<Map<X, Y>> {
            }
        }
    }

    /** Like {@link #outer()}, for a class nested two deep. */
    private static <X, Y> A<X>.B<Y> nested() {
        return new A<X>().new B<>();
    }

    public static class LongC extends A<Long>.B<Long>.C {
        public LongC() {
            MongoDBBaseBoundContainerTypeTest.<Long, Long> nested().super();
        }
    }

    // ---------------------------------------------------------------- fixtures: beans

    public static class FixedBean {
        private Fixed<Object> allObject;
        private Fixed raw;
        private Fixed<?> wild;
        private Optional<Fixed<Object>> maybe;
        private List<Fixed<?>> listed;
        private FixedMap rawMap;
        private Half rawHalf;
        private GenericList rawGeneric;
        private GenericList<Object> objectGeneric;
        private Nested rawNested;

        public Fixed<Object> getAllObject() {
            return allObject;
        }

        public void setAllObject(final Fixed<Object> v) {
            allObject = v;
        }

        public Fixed getRaw() {
            return raw;
        }

        public void setRaw(final Fixed v) {
            raw = v;
        }

        public Fixed<?> getWild() {
            return wild;
        }

        public void setWild(final Fixed<?> v) {
            wild = v;
        }

        public Optional<Fixed<Object>> getMaybe() {
            return maybe;
        }

        public void setMaybe(final Optional<Fixed<Object>> v) {
            maybe = v;
        }

        public List<Fixed<?>> getListed() {
            return listed;
        }

        public void setListed(final List<Fixed<?>> v) {
            listed = v;
        }

        public FixedMap getRawMap() {
            return rawMap;
        }

        public void setRawMap(final FixedMap v) {
            rawMap = v;
        }

        public Half getRawHalf() {
            return rawHalf;
        }

        public void setRawHalf(final Half v) {
            rawHalf = v;
        }

        public GenericList getRawGeneric() {
            return rawGeneric;
        }

        public void setRawGeneric(final GenericList v) {
            rawGeneric = v;
        }

        public GenericList<Object> getObjectGeneric() {
            return objectGeneric;
        }

        public void setObjectGeneric(final GenericList<Object> v) {
            objectGeneric = v;
        }

        public Nested getRawNested() {
            return rawNested;
        }

        public void setRawNested(final Nested v) {
            rawNested = v;
        }
    }

    public static class OwnerBean {
        private LongRows longRows;
        private Mid<Long> mid;
        private LongTable longTable;
        private Outer<Long>.Rows direct;
        private Outer<Long>.Pairs<Long> pairs;
        private Outer<Long>.Table table;
        private Outer<Long>.Dict dict;
        private A<Long>.B<Long>.C twoLevels;
        private Optional<Outer<Long>.Rows> maybe;
        private Outer<Long>.Rows[] array;
        private List<Outer<Long>.Rows> listed;
        private List<? extends Outer<Long>.Rows> wild;
        private Map<String, Outer<Long>.Rows> byName;
        private Outer.Rows rawOwner;
        private Outer.StaticRows<Long> staticRows;

        public LongRows getLongRows() {
            return longRows;
        }

        public void setLongRows(final LongRows v) {
            longRows = v;
        }

        public Mid<Long> getMid() {
            return mid;
        }

        public void setMid(final Mid<Long> v) {
            mid = v;
        }

        public LongTable getLongTable() {
            return longTable;
        }

        public void setLongTable(final LongTable v) {
            longTable = v;
        }

        public Outer<Long>.Rows getDirect() {
            return direct;
        }

        public void setDirect(final Outer<Long>.Rows v) {
            direct = v;
        }

        public Outer<Long>.Pairs<Long> getPairs() {
            return pairs;
        }

        public void setPairs(final Outer<Long>.Pairs<Long> v) {
            pairs = v;
        }

        public Outer<Long>.Table getTable() {
            return table;
        }

        public void setTable(final Outer<Long>.Table v) {
            table = v;
        }

        public Outer<Long>.Dict getDict() {
            return dict;
        }

        public void setDict(final Outer<Long>.Dict v) {
            dict = v;
        }

        public A<Long>.B<Long>.C getTwoLevels() {
            return twoLevels;
        }

        public void setTwoLevels(final A<Long>.B<Long>.C v) {
            twoLevels = v;
        }

        public Optional<Outer<Long>.Rows> getMaybe() {
            return maybe;
        }

        public void setMaybe(final Optional<Outer<Long>.Rows> v) {
            maybe = v;
        }

        public Outer<Long>.Rows[] getArray() {
            return array;
        }

        public void setArray(final Outer<Long>.Rows[] v) {
            array = v;
        }

        public List<Outer<Long>.Rows> getListed() {
            return listed;
        }

        public void setListed(final List<Outer<Long>.Rows> v) {
            listed = v;
        }

        public List<? extends Outer<Long>.Rows> getWild() {
            return wild;
        }

        public void setWild(final List<? extends Outer<Long>.Rows> v) {
            wild = v;
        }

        public Map<String, Outer<Long>.Rows> getByName() {
            return byName;
        }

        public void setByName(final Map<String, Outer<Long>.Rows> v) {
            byName = v;
        }

        public Outer.Rows getRawOwner() {
            return rawOwner;
        }

        public void setRawOwner(final Outer.Rows v) {
            rawOwner = v;
        }

        public Outer.StaticRows<Long> getStaticRows() {
            return staticRows;
        }

        public void setStaticRows(final Outer.StaticRows<Long> v) {
            staticRows = v;
        }
    }

    /** A property declared by its getter and setter alone, without a field. */
    public static class AccessorBean {
        private Object held;

        public Outer<Long>.Rows getRows() {
            return (Outer<Long>.Rows) held;
        }

        public void setRows(final Outer<Long>.Rows v) {
            held = v;
        }
    }

    public record OwnerRecord(Outer<Long>.Rows rows, List<Outer<Long>.Rows> listed) {
    }

    public static class Box<T> {
        private T value;

        public T getValue() {
            return value;
        }

        public void setValue(final T v) {
            value = v;
        }
    }

    public static class BoxBean {
        private Box<Outer<Long>.Rows> box;
        private OwnerBean child;

        public Box<Outer<Long>.Rows> getBox() {
            return box;
        }

        public void setBox(final Box<Outer<Long>.Rows> v) {
            box = v;
        }

        public OwnerBean getChild() {
            return child;
        }

        public void setChild(final OwnerBean v) {
            child = v;
        }
    }

    // ---------------------------------------------------------------- fixtures: unstated and stated shapes, recursive classes

    /** Fixes a leaf type below a container type. */
    public static class Deep<T> extends ArrayList<List<Long>> {
    }

    public static class LongList extends ArrayList<Long> {
    }

    /** The template of Deep, declared by a class without type parameters. */
    public static class LongDeep extends ArrayList<List<Long>> {
    }

    /** Fully fixed: nothing in its element type depends on T. */
    public static class Mixed<T> extends ArrayList<Map<String, List<Long>>> {
    }

    public static class LongMixed extends ArrayList<Map<String, List<Long>>> {
    }

    /** Fully fixed too, although its element type fixes no leaf type: its elements are lists. */
    public static class Objs<T> extends ArrayList<List<Object>> {
    }

    public static class ObjLists extends ArrayList<List<Object>> {
    }

    /** Its value type mentions T. */
    public static class Pair<T> extends HashMap<String, List<List<T>>> {
    }

    /** Its key type is fixed fully (a list of Longs), its value type mentions T. */
    public static class KeyFixed<T> extends ArrayList<Map<Long, List<T>>> {
    }

    public static class FixedShapeBean {
        private Deep rawDeep;
        private Deep<?> wildDeep;
        private Deep<Object> objectDeep;
        private LongDeep longDeep;
        private Mixed rawMixed;
        private LongMixed longMixed;
        private Objs rawObjs;
        private ObjLists objLists;
        private Pair rawPair;
        private KeyFixed rawKeyFixed;

        public Deep getRawDeep() {
            return rawDeep;
        }

        public void setRawDeep(final Deep v) {
            rawDeep = v;
        }

        public Deep<?> getWildDeep() {
            return wildDeep;
        }

        public void setWildDeep(final Deep<?> v) {
            wildDeep = v;
        }

        public Deep<Object> getObjectDeep() {
            return objectDeep;
        }

        public void setObjectDeep(final Deep<Object> v) {
            objectDeep = v;
        }

        public LongDeep getLongDeep() {
            return longDeep;
        }

        public void setLongDeep(final LongDeep v) {
            longDeep = v;
        }

        public Mixed getRawMixed() {
            return rawMixed;
        }

        public void setRawMixed(final Mixed v) {
            rawMixed = v;
        }

        public LongMixed getLongMixed() {
            return longMixed;
        }

        public void setLongMixed(final LongMixed v) {
            longMixed = v;
        }

        public Objs getRawObjs() {
            return rawObjs;
        }

        public void setRawObjs(final Objs v) {
            rawObjs = v;
        }

        public ObjLists getObjLists() {
            return objLists;
        }

        public void setObjLists(final ObjLists v) {
            objLists = v;
        }

        public Pair getRawPair() {
            return rawPair;
        }

        public void setRawPair(final Pair v) {
            rawPair = v;
        }

        public KeyFixed getRawKeyFixed() {
            return rawKeyFixed;
        }

        public void setRawKeyFixed(final KeyFixed v) {
            rawKeyFixed = v;
        }
    }

    /** The value with the class of every element, key and value in it, or the class of the exception reading it threw. */
    private static String outcome(final java.util.concurrent.Callable<?> read) {
        try {
            return describe(read.call());
        } catch (final Throwable e) {
            return "throws " + e.getClass().getName();
        }
    }

    private static String describe(final Object value) {
        if (value instanceof final Collection<?> c) {
            return c.stream().map(MongoDBBaseBoundContainerTypeTest::describe).collect(java.util.stream.Collectors.joining(", ", "[", "]"));
        } else if (value instanceof final Map<?, ?> m) {
            return m.entrySet()
                    .stream()
                    .map(e -> describe(e.getKey()) + "=" + describe(e.getValue()))
                    .collect(java.util.stream.Collectors.joining(", ", "{", "}"));
        }

        return value == null ? "null" : value.getClass().getSimpleName() + ":" + value;
    }

    private static Object fixedShape(final String property, final Object value) {
        return com.landawn.abacus.util.Beans.getPropValue(MongoDBBase.toEntity(new Document(property, value), FixedShapeBean.class), property);
    }

    public static class Node<T> {
        /** Its element type is the class itself. */
        public class Children extends ArrayList<Node<T>.Children> {
        }
    }

    /** Like {@link #outer()}. */
    private static <T> Node<T> node() {
        return new Node<>();
    }

    public static class LongChildren extends Node<Long>.Children {
        public LongChildren() {
            MongoDBBaseBoundContainerTypeTest.<Long> node().super();
        }
    }

    public static class StatedBean {
        private Fixed rawFixed;
        private LongList longList;
        private List<List<Long>> lists;
        private Map<String, List<Long>> byName;
        private Nested<Long> nested;
        private Outer<Long>.Rows rows;
        @Type(TYPES + "Node$Children<Object>")
        private Node<Long>.Children kids;

        public Fixed getRawFixed() {
            return rawFixed;
        }

        public void setRawFixed(final Fixed v) {
            rawFixed = v;
        }

        public LongList getLongList() {
            return longList;
        }

        public void setLongList(final LongList v) {
            longList = v;
        }

        public List<List<Long>> getLists() {
            return lists;
        }

        public void setLists(final List<List<Long>> v) {
            lists = v;
        }

        public Map<String, List<Long>> getByName() {
            return byName;
        }

        public void setByName(final Map<String, List<Long>> v) {
            byName = v;
        }

        public Nested<Long> getNested() {
            return nested;
        }

        public void setNested(final Nested<Long> v) {
            nested = v;
        }

        public Outer<Long>.Rows getRows() {
            return rows;
        }

        public void setRows(final Outer<Long>.Rows v) {
            rows = v;
        }

        public Node<Long>.Children getKids() {
            return kids;
        }

        public void setKids(final Node<Long>.Children v) {
            kids = v;
        }
    }

    // ---------------------------------------------------------------- helpers

    private static StatedBean stated(final String property, final Object value) {
        return MongoDBBase.toEntity(new Document(property, value), StatedBean.class);
    }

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

    private static BsonArray int32Array(final int... values) {
        final BsonArray array = new BsonArray();

        for (final int value : values) {
            array.add(new BsonInt32(value));
        }

        return array;
    }

    /** Reads the first element as a Long, as typed code does (a ClassCastException when it is the decoded Integer). */
    private static long firstLong(final Collection<Long> values) {
        final Long first = values.iterator().next();
        return first;
    }

    // ---------------------------------------------------------------- A: what a generic class fixes without its parameters

    /**
     * A generic container class requested by its class (the raw type) is read with the element, key and value types it fixes
     * without its own type parameters, as a converted value, a decoded value, a row and a listed row (failed before this
     * change: a generic class was taken to bind nothing, so the Long elements of a Fixed&lt;T&gt; extends ArrayList&lt;Long&gt; were
     * the decoded Integers, a ClassCastException where one was read). What depends on the parameter keeps the decoded values.
     */
    @Test
    public void genericContainerClass_rawType_keepsTheTypesTheClassFixes() {
        final Fixed<?> converted = MongoDBBase.convertBsonValue(List.of(1, 2), Fixed.class);
        final Fixed<?> decoded = decode(Fixed.class, int32Array(1, 2));
        final Fixed<?> row = MongoDBBase.readRow(new Document("a", 1).append("b", 2), Fixed.class);
        final List<?> listed = MongoDBBase.toList(iterable(List.of(new Document("a", List.of(1, 2)))), Fixed.class).get(0);
        final FixedMap<?> map = MongoDBBase.convertBsonValue(new Document("k", 1), FixedMap.class);
        final FixedMap<?> mapRow = MongoDBBase.readRow(new Document("k", 1), FixedMap.class);
        final Map<?, ?> listedMap = MongoDBBase.toList(iterable(List.of(new Document("k", 1))), FixedMap.class).get(0);
        final Object datasetCell = MongoDBBase.extractData(List.of("k"), iterable(List.of(new Document("k", 1))), FixedMap.class)
                .toList(Object[].class)
                .get(0)[0];
        final Half<?> half = MongoDBBase.convertBsonValue(new Document("7", List.of(1)), Half.class);
        final SelfFixed<?> self = MongoDBBase.convertBsonValue(List.of(1, 2), SelfFixed.class);

        assertAll(() -> assertEquals(List.of(1L, 2L), converted), () -> assertEquals(1L, firstLong(converted)), () -> assertEquals(List.of(1L, 2L), decoded),
                () -> assertEquals(List.of(1L, 2L), row), () -> assertInstanceOf(Fixed.class, row), () -> assertEquals(List.of(1L, 2L), listed),
                () -> assertEquals(Map.of("k", 1L), map), () -> assertEquals(1L, firstLong(map.values())), () -> assertEquals(Map.of("k", 1L), mapRow),
                () -> assertEquals(Map.of("k", 1L), listedMap), () -> assertEquals(1L, datasetCell),
                // the key type is fixed, the value type is the class's own parameter
                () -> assertEquals(Map.of(7L, List.of(1)), half), () -> assertEquals(List.of(1L, 2L), self));
    }

    /**
     * Bean properties declared with the raw type, a wildcard type or an all-Object type of such a class hold the types the
     * class fixes (failed before this change: the decoded Integers), also inside an Optional and a List.
     */
    @Test
    public void beanProperties_rawWildcardAndObjectTypes_keepTheTypesTheClassFixes() {
        final Document doc = new Document("allObject", List.of(1, 2)).append("raw", List.of(1, 2))
                .append("wild", List.of(1, 2))
                .append("maybe", List.of(1, 2))
                .append("listed", List.of(List.of(1, 2)))
                .append("rawMap", new Document("k", 1))
                .append("rawHalf", new Document("7", List.of(1)));
        final FixedBean bean = MongoDBBase.toEntity(doc, FixedBean.class);

        assertAll(() -> assertInstanceOf(Fixed.class, bean.getAllObject()), () -> assertEquals(List.of(1L, 2L), bean.getAllObject()),
                () -> assertEquals(1L, firstLong(bean.getAllObject())), () -> assertEquals(List.of(1L, 2L), bean.getRaw()),
                () -> assertEquals(List.of(1L, 2L), bean.getWild()), () -> assertEquals(1L, firstLong(bean.getWild())),
                () -> assertEquals(List.of(1L, 2L), bean.getMaybe().get()), () -> assertEquals(List.of(1L, 2L), bean.getListed().get(0)),
                () -> assertInstanceOf(FixedMap.class, bean.getRawMap()), () -> assertEquals(Map.of("k", 1L), bean.getRawMap()),
                () -> assertInstanceOf(Half.class, bean.getRawHalf()), () -> assertEquals(Map.of(7L, List.of(1)), bean.getRawHalf()));
    }

    /**
     * A class that hands its own type parameters on, raw or with Object arguments, and a raw class whose element type holds
     * its parameter (Nested: the lists are lists, their elements as decoded) keep the decoded values without failing, as
     * before this change. A class handing on a parameter that has a bound is read with that bound (see
     * bounded container parameter rules): the raw SelfList, whose self-referential bound is SelfList itself, holds SelfList elements
     * (its metadata is computed without recursing into the bound), so lists become SelfLists and a single value, which no
     * finite SelfList wraps, is rejected.
     */
    @Test
    public void genericContainerClass_handingItsParametersOn_keepsDecodedValues() {
        final Document doc = new Document("rawGeneric", List.of(1, 2)).append("objectGeneric", List.of(1, 2)).append("rawNested", int32Lists());
        final FixedBean bean = MongoDBBase.toEntity(doc, FixedBean.class);
        final GenericList<?> generic = MongoDBBase.convertBsonValue(List.of(1, 2), GenericList.class);
        final GenericList<?> genericRow = MongoDBBase.readRow(new Document("a", 1), GenericList.class);
        final Nested<?> nested = MongoDBBase.convertBsonValue(int32Lists(), Nested.class);
        final Nested<?> nestedRow = MongoDBBase.readRow(new Document("a", List.of(1)), Nested.class);
        final SelfList<?> self = MongoDBBase.convertBsonValue(List.of(List.of(), List.of()), SelfList.class);

        assertAll(() -> assertInstanceOf(GenericList.class, bean.getRawGeneric()), () -> assertEquals(List.of(1, 2), bean.getRawGeneric()),
                () -> assertEquals(List.of(1, 2), bean.getObjectGeneric()), () -> assertEquals(int32Lists(), bean.getRawNested()),
                () -> assertEquals(List.of(1, 2), generic), () -> assertEquals(List.of(1), genericRow), () -> assertEquals(int32Lists(), nested),
                () -> assertEquals(List.of(List.of(1)), nestedRow), () -> assertEquals(2, self.size()), () -> assertInstanceOf(SelfList.class, self.get(0)),
                () -> assertInstanceOf(SelfList.class, self.get(1)), () -> assertTrue(MongoDBBase.convertBsonValue(List.of(), SelfList.class).isEmpty()),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(List.of(1, 2), SelfList.class)));
    }

    // ---------------------------------------------------------------- B: type variables of enclosing classes

    /**
     * A container class whose superclass is an inner class of a parameterized enclosing type (LongRows extends
     * Outer&lt;Long&gt;.Rows, Rows extends ArrayList&lt;List&lt;T&gt;&gt; with the T of Outer) is read with the enclosing type's
     * arguments (failed before this change: only the superclass's own type parameters were bound, so the inner lists kept the
     * decoded Integers): through a further inner superclass, with a type parameter of the inner class, through a class handing
     * its parameter to the enclosing type, in a map class, through an interface, with two enclosing levels, and for an
     * element type that is itself such an inner class.
     */
    @Test
    public void containerClass_extendingAnInnerClassOfAParameterizedType_bindsTheEnclosingTypeVariables() {
        final LongRows converted = MongoDBBase.convertBsonValue(int32Lists(), LongRows.class);
        final LongRows decoded = decode(LongRows.class, new BsonArray(List.of(int32Array(1, 2))));
        final LongRows row = MongoDBBase.readRow(new Document("a", List.of(1)), LongRows.class);
        final List<?> listed = MongoDBBase.toList(iterable(List.of(new Document("a", int32Lists()))), LongRows.class).get(0);
        final LongSub sub = MongoDBBase.convertBsonValue(int32Lists(), LongSub.class);
        final LongPairs pairs = MongoDBBase.convertBsonValue(List.of(new Document("7", 1)), LongPairs.class);
        final LongMid mid = MongoDBBase.convertBsonValue(int32Lists(), LongMid.class);
        final LongDict dict = MongoDBBase.convertBsonValue(new Document("k", List.of(1)), LongDict.class);
        final LongDict dictRow = MongoDBBase.readRow(new Document("k", List.of(1)), LongDict.class);
        final Object datasetCell = MongoDBBase.extractData(List.of("k"), iterable(List.of(new Document("k", List.of(1)))), LongDict.class)
                .toList(Object[].class)
                .get(0)[0];
        final LongBag bag = MongoDBBase.convertBsonValue(int32Lists(), LongBag.class);
        final LongC twoLevels = MongoDBBase.convertBsonValue(List.of(new Document("7", 1)), LongC.class);
        final LongTable table = MongoDBBase.convertBsonValue(List.of(int32Lists()), LongTable.class);
        final LongTable tableRow = MongoDBBase.readRow(new Document("a", int32Lists()), LongTable.class);

        assertAll(() -> assertEquals(List.of(1L, 2L), converted.get(0)), () -> assertEquals(1L, firstLong(converted.get(0))),
                () -> assertEquals(List.of(1L, 2L), decoded.get(0)), () -> assertEquals(List.of(1L), row.get(0)),
                () -> assertEquals(List.of(1L, 2L), listed.get(0)), () -> assertEquals(List.of(1L, 2L), sub.get(0)),
                () -> assertEquals(Map.of(7L, 1L), pairs.get(0)), () -> assertEquals(List.of(1L, 2L), mid.get(0)),
                () -> assertEquals(List.of(1L), dict.get("k")), () -> assertEquals(List.of(1L), dictRow.get("k")), () -> assertEquals(List.of(1L), datasetCell),
                () -> assertEquals(List.of(1L, 2L), bag.iterator().next()), () -> assertEquals(Map.of(7L, 1L), twoLevels.get(0)),
                () -> assertInstanceOf(Outer.Rows.class, table.get(0)), () -> assertEquals(List.of(1L, 2L), table.get(0).get(0)),
                () -> assertInstanceOf(Outer.Rows.class, tableRow.get(0)), () -> assertEquals(List.of(1L, 2L), tableRow.get(0).get(0)));
    }

    /**
     * Bean properties of such container classes, and properties declared directly as an inner class of a parameterized
     * enclosing type (Outer&lt;Long&gt;.Rows, whose Type keeps the class Outer.Rows alone: the declared reflection type is read),
     * hold the bound types (failed before this change: the decoded Integers): the property type itself, with a parameter of
     * the inner class, two enclosing levels, a map class, and as the type of an Optional, an array component, a List element
     * (also a wildcard's bound), a Map value and a generic bean's type argument.
     */
    @Test
    public void beanProperties_ofInnerClassesOfAParameterizedType_bindTheEnclosingTypeVariables() {
        final Document doc = new Document("longRows", int32Lists()).append("mid", int32Lists())
                .append("longTable", List.of(int32Lists()))
                .append("direct", int32Lists())
                .append("pairs", List.of(new Document("7", 1)))
                .append("table", List.of(int32Lists()))
                .append("dict", new Document("k", List.of(1)))
                .append("twoLevels", List.of(new Document("7", 1)))
                .append("maybe", int32Lists())
                .append("array", List.of(int32Lists()))
                .append("listed", List.of(int32Lists()))
                .append("wild", List.of(int32Lists()))
                .append("byName", new Document("k", int32Lists()));
        final OwnerBean bean = MongoDBBase.toEntity(doc, OwnerBean.class);
        final OwnerBean int64 = MongoDBBase.toEntity(new Document("direct", List.of(List.of(1L))), OwnerBean.class);
        final AccessorBean accessor = MongoDBBase.toEntity(new Document("rows", int32Lists()), AccessorBean.class);
        final OwnerRecord record = MongoDBBase.toEntity(new Document("rows", int32Lists()).append("listed", List.of(int32Lists())), OwnerRecord.class);
        final BoxBean nestedBean = MongoDBBase.toEntity(new Document("child", new Document("direct", int32Lists())), BoxBean.class);
        final BoxBean box = MongoDBBase.toEntity(new Document("box", new Document("value", int32Lists())), BoxBean.class);

        assertAll(() -> assertEquals(List.of(1L, 2L), bean.getLongRows().get(0)), () -> assertEquals(List.of(1L, 2L), bean.getMid().get(0)),
                () -> assertEquals(List.of(1L, 2L), bean.getLongTable().get(0).get(0)), () -> assertInstanceOf(Outer.Rows.class, bean.getDirect()),
                () -> assertEquals(List.of(1L, 2L), bean.getDirect().get(0)), () -> assertEquals(1L, firstLong(bean.getDirect().get(0))),
                () -> assertEquals(Map.of(7L, 1L), bean.getPairs().get(0)), () -> assertInstanceOf(Outer.Rows.class, bean.getTable().get(0)),
                () -> assertEquals(List.of(1L, 2L), bean.getTable().get(0).get(0)), () -> assertEquals(List.of(1L), bean.getDict().get("k")),
                () -> assertEquals(Map.of(7L, 1L), bean.getTwoLevels().get(0)), () -> assertEquals(List.of(1L, 2L), bean.getMaybe().get().get(0)),
                () -> assertEquals(List.of(1L, 2L), bean.getArray()[0].get(0)), () -> assertEquals(List.of(1L, 2L), bean.getListed().get(0).get(0)),
                () -> assertEquals(List.of(1L, 2L), bean.getWild().get(0).get(0)), () -> assertEquals(List.of(1L, 2L), bean.getByName().get("k").get(0)),
                // values that need no conversion still arrive in the declared class
                () -> assertInstanceOf(Outer.Rows.class, int64.getDirect()), () -> assertEquals(List.of(1L), int64.getDirect().get(0)),
                () -> assertEquals(List.of(1L, 2L), accessor.getRows().get(0)), () -> assertEquals(List.of(1L, 2L), record.rows().get(0)),
                () -> assertEquals(List.of(1L, 2L), record.listed().get(0).get(0)),
                () -> assertEquals(List.of(1L, 2L), nestedBean.getChild().getDirect().get(0)),
                () -> assertInstanceOf(Outer.Rows.class, box.getBox().getValue()), () -> assertEquals(List.of(1L, 2L), box.getBox().getValue().get(0)));
    }

    /**
     * An inner class with a raw enclosing type keeps its values as decoded, including when
     * used as a superclass. A static nested class binds only its own parameters.
     */
    @Test
    public void innerClasses_withoutEnclosingTypeArguments_keepDecodedValues() {
        final Outer.Rows rawClass = MongoDBBase.convertBsonValue(int32Lists(), Outer.Rows.class);
        final Outer.Rows rawRow = MongoDBBase.readRow(new Document("a", List.of(1)), Outer.Rows.class);
        final RawOwnerRows rawOwner = MongoDBBase.convertBsonValue(int32Lists(), RawOwnerRows.class);
        final LongStaticRows staticRows = MongoDBBase.convertBsonValue(int32Lists(), LongStaticRows.class);
        final OwnerBean bean = MongoDBBase.toEntity(new Document("rawOwner", int32Lists()).append("staticRows", int32Lists()), OwnerBean.class);

        assertAll(() -> assertEquals(int32Lists(), rawClass), () -> assertEquals(List.of(List.of(1)), rawRow), () -> assertEquals(int32Lists(), rawOwner),
                () -> assertEquals(List.of(1L, 2L), staticRows.get(0)), () -> assertInstanceOf(Outer.Rows.class, bean.getRawOwner()),
                () -> assertEquals(int32Lists(), bean.getRawOwner()), () -> assertEquals(List.of(1L, 2L), bean.getStaticRows().get(0)));
    }

    // ---------------------------------------------------------------- the declared shape is enforced in every use

    // Each generic class with its type parameters bound to Object by a subclass without type parameters: what its raw,
    // wildcard and all-Object types are read as.

    public static class ObjNested extends Nested<Object> {
    }

    public static class ObjListMap extends ListMap<Object> {
    }

    public static class ObjArrays extends Arrays2<Object> {
    }

    public static class ObjTwo extends Two<Object, Object> {
    }

    public static class ObjStringHalf extends StringHalf<Object> {
    }

    public static class ObjListArrays extends ListArrays<Object> {
    }

    public static class ObjHalf extends Half<Object> {
    }

    public static class ObjKeyFixed extends KeyFixed<Object> {
    }

    public static class ObjPair extends Pair<Object> {
    }

    public static class ObjDeep extends Deep<Object> {
    }

    public static class ObjMixed extends Mixed<Object> {
    }

    public static class ObjObjs extends Objs<Object> {
    }

    public static class ObjFixed extends Fixed<Object> {
    }

    public static class ObjFixedMap extends FixedMap<Object> {
    }

    /** Properties of the generic classes: raw, wildcard and all-Object, also in a List and an Optional. */
    @lombok.Data
    public static class UnstatedBean {
        private Nested nested;
        private Nested<?> nestedWild;
        private Nested<Object> nestedObject;
        private List<Nested> nestedList;
        private Optional<Nested> nestedMaybe;
        private ListMap listMap;
        private List<ListMap> listMapList;
        private Arrays2 arrays;
        private Arrays2<?> arraysWild;
        private Two two;
        private Two<?, ?> twoWild;
        private Two<Object, Object> twoObject;
        private Optional<Two> twoMaybe;
        private StringHalf stringHalf;
        private ListArrays listArrays;
        private ListArrays<Object> listArraysObject;
        private Half half;
        private List<Half> halfList;
        private KeyFixed keyFixed;
        private KeyFixed<?> keyFixedWild;
        private KeyFixed<Object> keyFixedObject;
        private List<KeyFixed> keyFixedList;
        private Optional<KeyFixed<?>> keyFixedMaybe;
        private Pair pair;
        private Deep deep;
        private Deep<?> deepWild;
        private List<Deep> deepList;
        private Mixed mixed;
        private Mixed<Object> mixedObject;
        private Objs objs;
        private Fixed fixed;
        private Fixed<?> fixedWild;
        private List<Fixed<Object>> fixedList;
        private Optional<Fixed> fixedMaybe;
        private FixedMap fixedMap;
        private Optional<FixedMap> fixedMapMaybe;
    }

    /** The same properties (by their name without Wild/Object) declared with the Object-bound subclasses. */
    @lombok.Data
    public static class ObjectBoundBean {
        private ObjNested nested;
        private List<ObjNested> nestedList;
        private Optional<ObjNested> nestedMaybe;
        private ObjListMap listMap;
        private List<ObjListMap> listMapList;
        private ObjArrays arrays;
        private ObjTwo two;
        private Optional<ObjTwo> twoMaybe;
        private ObjStringHalf stringHalf;
        private ObjListArrays listArrays;
        private ObjHalf half;
        private List<ObjHalf> halfList;
        private ObjKeyFixed keyFixed;
        private List<ObjKeyFixed> keyFixedList;
        private Optional<ObjKeyFixed> keyFixedMaybe;
        private ObjPair pair;
        private ObjDeep deep;
        private List<ObjDeep> deepList;
        private ObjMixed mixed;
        private ObjObjs objs;
        private ObjFixed fixed;
        private List<ObjFixed> fixedList;
        private Optional<ObjFixed> fixedMaybe;
        private ObjFixedMap fixedMap;
        private Optional<ObjFixedMap> fixedMapMaybe;
    }

    private static final Map<Class<?>, Class<?>> OBJECT_BOUND = Map.ofEntries(Map.entry(Nested.class, ObjNested.class),
            Map.entry(ListMap.class, ObjListMap.class), Map.entry(Arrays2.class, ObjArrays.class), Map.entry(Two.class, ObjTwo.class),
            Map.entry(StringHalf.class, ObjStringHalf.class), Map.entry(ListArrays.class, ObjListArrays.class), Map.entry(Half.class, ObjHalf.class),
            Map.entry(KeyFixed.class, ObjKeyFixed.class), Map.entry(Pair.class, ObjPair.class), Map.entry(Deep.class, ObjDeep.class),
            Map.entry(Mixed.class, ObjMixed.class), Map.entry(Objs.class, ObjObjs.class), Map.entry(Fixed.class, ObjFixed.class),
            Map.entry(FixedMap.class, ObjFixedMap.class));

    /** Scalars, lists, nested lists, documents, nulls, empty containers and mixed content. */
    private static List<Object> documentMatrix() {
        final List<Object> docs = new ArrayList<>();

        docs.add(5);
        docs.add("x");
        docs.add(2.5d);
        docs.add(null);
        docs.add(List.of());
        docs.add(List.of(1, 2));
        docs.add(List.of("x"));
        docs.add(List.of(List.of(1), 2));
        docs.add(List.of(List.of(1, 2)));
        docs.add(List.of(List.of("x")));
        docs.add(List.of(List.of()));
        docs.add(List.of(List.of(List.of(1))));
        docs.add(java.util.Arrays.asList(null, 1));
        docs.add(java.util.Arrays.asList(java.util.Arrays.asList(null, 1), null));
        docs.add(List.of(new Document("7", 1)));
        docs.add(List.of(new Document("7", List.of(1)), 3));
        docs.add(List.of(new Document("k", List.of(1))));
        docs.add(List.of(new Document("k", 2), new Document("k", List.of(1))));
        docs.add(List.of(1, "x", List.of(2), new Document("7", 5)));
        docs.add(new Document());
        docs.add(new Document("a", 1));
        docs.add(new Document("a", "x"));
        docs.add(new Document("7", null));
        docs.add(new Document("7", 5));
        docs.add(new Document("7", List.of(1)));
        docs.add(new Document("k", List.of(1)));
        docs.add(new Document("k", List.of(List.of(1))));
        docs.add(new Document("k", List.of(1, List.of(2))));
        docs.add(new Document("k", new Document("n", List.of(1))));
        docs.add(new Document("k", new Document("n", 5)));
        docs.add(new Document("1", List.of(1)).append("01", List.of(2)));
        docs.add(new Document("a", 1).append("b", List.of(1)).append("c", new Document("n", 1)));

        return docs;
    }

    /**
     * The value with its shape (L a collection, A an array, M a map with its entries in key order) and the class of every
     * leaf in it, or the class of the exception reading it threw. The container classes themselves are not told apart.
     */
    private static String shapeOf(final java.util.concurrent.Callable<?> read) {
        try {
            return shapeOf(read.call());
        } catch (final Throwable e) {
            return "throws " + e.getClass().getName();
        }
    }

    private static String shapeOf(final Object value) {
        if (value instanceof final Optional<?> o) {
            return "O(" + shapeOf(o.orElse(null)) + ")";
        } else if (value instanceof final Collection<?> c) {
            return c.stream().map(MongoDBBaseBoundContainerTypeTest::shapeOf).collect(java.util.stream.Collectors.joining(", ", "L[", "]"));
        } else if (value instanceof final Object[] a) {
            return java.util.Arrays.stream(a).map(MongoDBBaseBoundContainerTypeTest::shapeOf).collect(java.util.stream.Collectors.joining(", ", "A[", "]"));
        } else if (value instanceof final Map<?, ?> m) {
            return m.entrySet()
                    .stream()
                    .map(e -> shapeOf(e.getKey()) + "=" + shapeOf(e.getValue()))
                    .sorted()
                    .collect(java.util.stream.Collectors.joining(", ", "M{", "}"));
        }

        return value == null ? "null" : value.getClass().getSimpleName() + ":" + value;
    }

    private static Object property(final Class<?> beanClass, final String property, final Object value) {
        return com.landawn.abacus.util.Beans.getPropValue(MongoDBBase.toEntity(new Document(property, value), beanClass), property);
    }

    /**
     * The raw, wildcard and all-Object types of a generic container class read every document exactly as the class with its
     * type parameters bound to Object by a subclass without type parameters does (raw Nested as ObjNested extends
     * Nested&lt;Object&gt;): the same shape and leaf classes, or an exception of the same class. For the classes of the earlier
     * tables (Nested, ListMap, Arrays2, Two, Half, ListArrays, KeyFixed, Pair, Deep, Mixed, Objs, Fixed, FixedMap), as a
     * converted value, as a row class (readRow, toList, extractData) and as a bean property, also in a List and an Optional.
     * (Failed before this change: a position whose type mentions the unbound parameter kept a value of another shape, so a
     * raw KeyFixed held a single value where its class declares a map.)
     */
    @Test
    public void unstatedTypes_readEveryDocument_asTheClassBoundToObjectDoes() {
        final List<Object> docs = documentMatrix();
        final List<String> differences = new ArrayList<>();
        final java.util.function.BiConsumer<String, String[]> check = (what, outcomes) -> {
            if (!outcomes[0].equals(outcomes[1])) {
                differences.add(what + ": " + outcomes[0] + " but its Object-bound class: " + outcomes[1]);
            }
        };

        for (final Map.Entry<Class<?>, Class<?>> classes : OBJECT_BOUND.entrySet()) {
            final Class<?> generic = classes.getKey();
            final Class<?> bound = classes.getValue();

            for (final Object doc : docs) {
                final String name = generic.getSimpleName() + " <- " + doc;
                final Document asField = new Document("a", doc);
                final Document row = doc instanceof final Document d ? d : new Document("a", doc).append("b", doc);

                check.accept("convertBsonValue " + name,
                        new String[] { shapeOf(() -> MongoDBBase.convertBsonValue(doc, generic)), shapeOf(() -> MongoDBBase.convertBsonValue(doc, bound)) });
                check.accept("readRow " + name,
                        new String[] { shapeOf(() -> MongoDBBase.readRow(row, generic)), shapeOf(() -> MongoDBBase.readRow(row, bound)) });
                check.accept("toList " + name, new String[] { shapeOf(() -> MongoDBBase.toList(iterable(List.of(asField)), generic)),
                        shapeOf(() -> MongoDBBase.toList(iterable(List.of(asField)), bound)) });
                check.accept("toList(row) " + name, new String[] { shapeOf(() -> MongoDBBase.toList(iterable(List.of(row)), generic)),
                        shapeOf(() -> MongoDBBase.toList(iterable(List.of(row)), bound)) });
                check.accept("extractData " + name,
                        new String[] { shapeOf(() -> MongoDBBase.extractData(List.of("a"), iterable(List.of(asField)), generic).toList(Object[].class)),
                                shapeOf(() -> MongoDBBase.extractData(List.of("a"), iterable(List.of(asField)), bound).toList(Object[].class)) });
            }
        }

        for (final String property : com.landawn.abacus.util.Beans.getPropNameList(UnstatedBean.class)) {
            final String boundProperty = property.replaceAll("(Wild|Object)$", "");
            final boolean inContainer = property.endsWith("List") || property.endsWith("Maybe");

            for (final Object doc : docs) {
                // an element of the List properties; the Optional properties hold the document itself
                final Object value = property.endsWith("List") ? java.util.Arrays.asList(doc, doc) : doc;

                check.accept("property " + property + (inContainer ? " (in a container)" : "") + " <- " + value, new String[] {
                        shapeOf(() -> property(UnstatedBean.class, property, value)), shapeOf(() -> property(ObjectBoundBean.class, boundProperty, value)) });
            }
        }

        assertEquals(List.of(), differences, differences.size() + " differences");
    }

    /**
     * A position an unstated type's class fixes fully (nothing in its declared type depends on the class's type parameter) is
     * read exactly as the same template declared by a class without type parameters: raw Deep&lt;T&gt; extends
     * ArrayList&lt;List&lt;Long&gt;&gt;, Deep&lt;?&gt; and Deep&lt;Object&gt; as LongDeep extends ArrayList&lt;List&lt;Long&gt;&gt; (a single value
     * among the lists is wrapped and converted, [[1], 2] is [[1L], [2L]]; the first version of this pass kept it, a bare Integer
     * among the lists), raw Mixed as LongMixed, and raw Objs, whose List&lt;Object&gt; elements fix no leaf type but are lists, as
     * ObjLists: for every document the same value with the same element classes, or an exception of the same class; as a
     * converted value, a row class and a bean property.
     */
    @Test
    public void unstatedTypes_positionsTheClassFixesFully_areReadAsByAClassWithoutTypeParameters() {
        final List<Object> lists = List.of(List.of(List.of(1), 2), List.of(List.of(1), "x"), List.of(5), List.of(List.of(1, 2)), List.of(List.of(List.of(1))),
                List.of(), List.of(List.of("x")), List.of(List.of()), 7, "x", List.of(new Document("k", 1)));
        final List<Object> maps = List.of(List.of(new Document("k", List.of(1)), new Document("k", 2)), List.of(5), List.of(List.of(1)),
                List.of(new Document("k", "x")), List.of(new Document("k", List.of(List.of(1)))), List.of(), 7);

        for (final Object doc : lists) {
            final String expected = outcome(() -> MongoDBBase.convertBsonValue(doc, LongDeep.class));
            final String expectedProperty = outcome(() -> fixedShape("longDeep", doc));
            final String expectedObjects = outcome(() -> MongoDBBase.convertBsonValue(doc, ObjLists.class));

            assertAll(String.valueOf(doc), () -> assertEquals(expected, outcome(() -> MongoDBBase.convertBsonValue(doc, Deep.class))),
                    () -> assertEquals(expectedProperty, outcome(() -> fixedShape("rawDeep", doc))),
                    () -> assertEquals(expectedProperty, outcome(() -> fixedShape("wildDeep", doc))),
                    () -> assertEquals(expectedProperty, outcome(() -> fixedShape("objectDeep", doc))),
                    () -> assertEquals(outcome(() -> MongoDBBase.readRow(new Document("a", doc), LongDeep.class)),
                            outcome(() -> MongoDBBase.readRow(new Document("a", doc), Deep.class))),
                    () -> assertEquals(expectedObjects, outcome(() -> MongoDBBase.convertBsonValue(doc, Objs.class))),
                    () -> assertEquals(outcome(() -> fixedShape("objLists", doc)), outcome(() -> fixedShape("rawObjs", doc))),
                    () -> assertEquals(outcome(() -> MongoDBBase.readRow(new Document("a", doc), ObjLists.class)),
                            outcome(() -> MongoDBBase.readRow(new Document("a", doc), Objs.class))));
        }

        for (final Object doc : maps) {
            assertAll(String.valueOf(doc),
                    () -> assertEquals(outcome(() -> MongoDBBase.convertBsonValue(doc, LongMixed.class)),
                            outcome(() -> MongoDBBase.convertBsonValue(doc, Mixed.class))),
                    () -> assertEquals(outcome(() -> fixedShape("longMixed", doc)), outcome(() -> fixedShape("rawMixed", doc))),
                    () -> assertEquals(outcome(() -> MongoDBBase.readRow(new Document("a", doc), LongMixed.class)),
                            outcome(() -> MongoDBBase.readRow(new Document("a", doc), Mixed.class))));
        }

        // what "the same" is: the single value wrapped and converted, an unconvertible one rejected, lists kept as lists
        assertAll(() -> assertEquals("[[Long:1], [Long:2]]", outcome(() -> MongoDBBase.convertBsonValue(List.of(List.of(1), 2), Deep.class))),
                () -> assertEquals("[[Long:1], [Long:2]]", outcome(() -> fixedShape("wildDeep", List.of(List.of(1), 2)))),
                () -> assertEquals("[[Long:1], [Long:2]]", outcome(() -> MongoDBBase.readRow(new Document("a", List.of(1)).append("b", 2), Deep.class))),
                () -> assertEquals("throws java.lang.NumberFormatException", outcome(() -> fixedShape("rawDeep", List.of(List.of(1), "x")))),
                () -> assertEquals("[[Integer:1], [Integer:2]]", outcome(() -> MongoDBBase.convertBsonValue(List.of(List.of(1), 2), Objs.class))),
                () -> assertEquals("[{String:k=[Long:1]}, {String:k=[Long:2]}]",
                        outcome(() -> fixedShape("rawMixed", List.of(new Document("k", List.of(1)), new Document("k", 2))))));
    }

    /**
     * What that rule means: wherever the class's template declares a collection or a map, a raw, wildcard or all-Object type
     * holds one. A single value where a collection is declared is wrapped (the elements of a raw Nested&lt;T&gt; extends
     * ArrayList&lt;List&lt;T&gt;&gt; are lists, whose own elements, of the unbound T, stay as decoded; the values of a raw
     * Half&lt;T&gt; extends HashMap&lt;Long, List&lt;T&gt;&gt; and of the maps of a raw KeyFixed are lists, their keys Longs; a document
     * where a list is declared is such a single value), and a single value or a list where a map is declared is rejected
     * (failed before this change: such a value was kept, a ClassCastException where it was read through the declared type;
     * and a document wrapped into a list of Longs stayed a document, in stated types too). A leaf the class
     * fixes that cannot be converted fails; two stored keys that are the same Long ("1" and "01") are rejected, as for any
     * Map&lt;Long, ?&gt; (they were one entry, the later one, silently).
     */
    @Test
    public void unstatedTypes_enforceTheDeclaredShape_andKeepOnlyTheUnboundLeafAsDecoded() {
        final Document seven = new Document("7", 1);

        assertAll(() -> assertEquals("L[L[Integer:1], L[Integer:2]]", shapeOf(() -> MongoDBBase.convertBsonValue(List.of(1, 2), Nested.class))),
                () -> assertEquals("L[L[Integer:1], L[Integer:2]]", shapeOf(() -> MongoDBBase.convertBsonValue(List.of(List.of(1), 2), Nested.class))),
                () -> assertEquals("L[L[Integer:5]]", shapeOf(() -> MongoDBBase.readRow(new Document("a", 5), Nested.class))),
                () -> assertEquals("L[L[Integer:1], L[String:x]]", shapeOf(() -> property(UnstatedBean.class, "nestedWild", List.of(1, "x")))),
                () -> assertEquals("L[L[L[Integer:1]]]", shapeOf(() -> property(UnstatedBean.class, "nested", List.of(List.of(List.of(1)))))),
                // the elements of the lists are of the unbound T: whatever is stored, as decoded
                () -> assertEquals("L[L[M{String:7=Integer:1}]]", shapeOf(() -> property(UnstatedBean.class, "nested", List.of(List.of(seven))))),
                // a document where a list is declared is a single value: wrapped, and an element of the unbound T
                () -> assertEquals("L[L[M{String:7=Integer:1}]]", shapeOf(() -> MongoDBBase.convertBsonValue(List.of(seven), Nested.class))),
                // (where the list's element type is fixed it is converted to it, or rejected as here)
                () -> assertTrue(shapeOf(() -> MongoDBBase.convertBsonValue(List.of(seven), Deep.class)).startsWith("throws "),
                        "a document where a list of Longs is declared"),
                () -> assertTrue(shapeOf(() -> stated("lists", List.of(seven))).startsWith("throws "), "a document in a List<List<Long>>"),
                () -> assertTrue(shapeOf(() -> MongoDBBase.convertBsonValue(seven, LongList.class)).startsWith("throws "), "a document as a LongList"),
                () -> assertEquals("M{Long:7=L[Integer:5]}", shapeOf(() -> MongoDBBase.convertBsonValue(new Document("7", 5), Half.class))),
                () -> assertEquals("M{Long:7=L[Integer:1]}", shapeOf(() -> MongoDBBase.readRow(new Document("7", List.of(1)), Half.class))),
                () -> assertEquals("throws java.lang.IllegalArgumentException",
                        shapeOf(() -> MongoDBBase.convertBsonValue(new Document("1", List.of(1)).append("01", List.of(2)), Half.class))),
                () -> assertEquals("throws java.lang.NumberFormatException", shapeOf(() -> MongoDBBase.convertBsonValue(new Document("k", 5), Half.class))),
                () -> assertEquals("L[M{Long:7=L[Integer:5]}]", shapeOf(() -> MongoDBBase.convertBsonValue(List.of(new Document("7", 5)), KeyFixed.class))),
                () -> assertEquals("L[M{Long:7=L[Integer:5]}]", shapeOf(() -> property(UnstatedBean.class, "keyFixedObject", List.of(new Document("7", 5))))),
                () -> assertTrue(shapeOf(() -> property(UnstatedBean.class, "keyFixedWild", List.of(new Document("7", 5), 3))).startsWith("throws "),
                        "a single value where a map is declared"),
                () -> assertTrue(shapeOf(() -> MongoDBBase.convertBsonValue(new Document("a", 1), Two.class)).startsWith("throws "),
                        "a single value where a map is declared"),
                () -> assertEquals("M{String:k=M{String:n=L[Integer:1]}}",
                        shapeOf(() -> MongoDBBase.readRow(new Document("k", new Document("n", 1)), Two.class))),
                () -> assertEquals("M{String:a=L[L[Integer:5]], String:b=L[L[Integer:1], L[Integer:2]]}",
                        shapeOf(() -> MongoDBBase.convertBsonValue(new Document("a", 5).append("b", List.of(1, List.of(2))), Pair.class))),
                () -> assertThrows(NumberFormatException.class, () -> MongoDBBase.convertBsonValue(List.of("x"), Fixed.class)));
    }

    // ---------------------------------------------------------------- long finite chains, and chains without end

    // @formatter:off
    public static class C01 extends ArrayList<C02> { }
    public static class C02 extends ArrayList<C03> { }
    public static class C03 extends ArrayList<C04> { }
    public static class C04 extends ArrayList<C05> { }
    public static class C05 extends ArrayList<C06> { }
    public static class C06 extends ArrayList<C07> { }
    public static class C07 extends ArrayList<C08> { }
    public static class C08 extends ArrayList<C09> { }
    public static class C09 extends ArrayList<C10> { }
    public static class C10 extends ArrayList<C11> { }
    public static class C11 extends ArrayList<C12> { }
    public static class C12 extends ArrayList<C13> { }
    public static class C13 extends ArrayList<C14> { }
    public static class C14 extends ArrayList<C15> { }
    public static class C15 extends ArrayList<C16> { }
    public static class C16 extends ArrayList<C17> { }
    public static class C17 extends ArrayList<C18> { }
    public static class C18 extends ArrayList<C19> { }
    public static class C19 extends ArrayList<C20> { }
    public static class C20 extends ArrayList<C21> { }
    public static class C21 extends ArrayList<C22> { }
    public static class C22 extends ArrayList<C23> { }
    public static class C23 extends ArrayList<C24> { }
    public static class C24 extends ArrayList<C25> { }
    public static class C25 extends ArrayList<C26> { }
    public static class C26 extends ArrayList<C27> { }
    public static class C27 extends ArrayList<C28> { }
    public static class C28 extends ArrayList<C29> { }
    public static class C29 extends ArrayList<C30> { }
    public static class C30 extends ArrayList<C31> { }
    public static class C31 extends ArrayList<C32> { }
    public static class C32 extends ArrayList<C33> { }
    public static class C33 extends ArrayList<C34> { }
    public static class C34 extends ArrayList<C35> { }
    public static class C35 extends ArrayList<C36> { }
    public static class C36 extends ArrayList<C37> { }
    public static class C37 extends ArrayList<C38> { }
    public static class C38 extends ArrayList<C39> { }
    public static class C39 extends ArrayList<C40> { }
    public static class C40 extends ArrayList<C41> { }
    public static class C41 extends ArrayList<C42> { }
    public static class C42 extends ArrayList<C43> { }
    public static class C43 extends ArrayList<C44> { }
    public static class C44 extends ArrayList<C45> { }
    public static class C45 extends ArrayList<C46> { }
    public static class C46 extends ArrayList<C47> { }
    public static class C47 extends ArrayList<C48> { }
    public static class C48 extends ArrayList<C49> { }
    public static class C49 extends ArrayList<C50> { }
    public static class C50 extends ArrayList<C51> { }
    public static class C51 extends ArrayList<C52> { }
    public static class C52 extends ArrayList<C53> { }
    public static class C53 extends ArrayList<C54> { }
    public static class C54 extends ArrayList<C55> { }
    public static class C55 extends ArrayList<C56> { }
    public static class C56 extends ArrayList<C57> { }
    public static class C57 extends ArrayList<C58> { }
    public static class C58 extends ArrayList<C59> { }
    public static class C59 extends ArrayList<C60> { }
    public static class C60 extends ArrayList<C61> { }
    public static class C61 extends ArrayList<C62> { }
    public static class C62 extends ArrayList<C63> { }
    public static class C63 extends ArrayList<C64> { }
    public static class C64 extends ArrayList<C65> { }
    public static class C65 extends ArrayList<C66> { }
    public static class C66 extends ArrayList<C67> { }
    public static class C67 extends ArrayList<C68> { }
    public static class C68 extends ArrayList<C69> { }
    public static class C69 extends ArrayList<C70> { }
    public static class C70 extends ArrayList<Long> { }
    // @formatter:on

    /** A generic class whose element type is itself, used raw. */
    public static class Rec<T> extends ArrayList<Rec<T>> {
    }

    /** Its element type grows at every step: Grows, Grows of lists, Grows of lists of lists, ... */
    public static class Grows<T> extends ArrayList<Grows<List<T>>> {
    }

    public static class Grow<T> {
        /** The same in an inner class, as the element type of the enclosing type's argument. */
        public class In extends ArrayList<Grow<List<T>>.In> {
        }
    }

    public static class ChainBean {
        @Type(TYPES + "C01<Object>")
        private C01 chain;
        @Type(TYPES + "C06<Object>")
        private C06 chain65;
        private Rec rec;
        private Grows grows;
        @Type(TYPES + "Grows<Object>")
        private Grows<Long> longGrows;

        public C01 getChain() {
            return chain;
        }

        public void setChain(final C01 v) {
            chain = v;
        }

        public C06 getChain65() {
            return chain65;
        }

        public void setChain65(final C06 v) {
            chain65 = v;
        }

        public Rec getRec() {
            return rec;
        }

        public void setRec(final Rec v) {
            rec = v;
        }

        public Grows getGrows() {
            return grows;
        }

        public void setGrows(final Grows v) {
            grows = v;
        }

        public Grows<Long> getLongGrows() {
            return longGrows;
        }

        public void setLongGrows(final Grows<Long> v) {
            longGrows = v;
        }
    }

    /** The number of single-element lists around the innermost value, and that value. */
    private static Object[] unwrap(final Object value) {
        int levels = 0;
        Object current = value;

        while (current instanceof final Collection<?> c && c.size() == 1) {
            levels++;
            current = c.iterator().next();
        }

        return new Object[] { levels, current };
    }

    private static Object chain(final String property, final Object value) {
        return com.landawn.abacus.util.Beans.getPropValue(MongoDBBase.toEntity(new Document(property, value), ChainBean.class), property);
    }

    // Model a deeply parameterized field through the public bean reader, without depending on private conversion signatures.
    private static final String TEN_LISTS = "List<List<List<List<List<List<List<List<List<List<";
    private static final String SIXTY_LISTS = TEN_LISTS + TEN_LISTS + TEN_LISTS + TEN_LISTS + TEN_LISTS + TEN_LISTS + "Long"
            + ">>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>";

    public record NestedLists(@JsonXmlField(type = SIXTY_LISTS) List<?> values) {
    }

    /**
     * A single value, or a list of one, stored for a long but finite chain of collection classes ending in Long (C06 ... C70:
     * 65 classes; C01 ... C70: 70) is wrapped through every level and converted to Long (failed before this change: a chain
     * of more than 64 collection types was taken to be without end and rejected with an IllegalArgumentException), as is one
     * stored for a parameterized type nesting 60 levels (a Type nests 64 at most).
     */
    @Test
    public void longFiniteChainOfCollectionTypes_wrapsASingleValueThroughEveryLevel() {
        assertAll(() -> assertArrayEquals(new Object[] { 60, 1L }, unwrap(MongoDBBase.toEntity(new Document("values", 1), NestedLists.class).values())),
                () -> assertArrayEquals(new Object[] { 60, 1L },
                        unwrap(MongoDBBase.toEntity(new Document("values", List.of(List.of(1))), NestedLists.class).values())));

        assertAll(() -> assertArrayEquals(new Object[] { 65, 1L }, unwrap(chain("chain65", 1))),
                () -> assertArrayEquals(new Object[] { 65, 1L }, unwrap(chain("chain65", List.of(1)))),
                () -> assertInstanceOf(C07.class, ((C06) chain("chain65", 1)).get(0)),
                () -> assertArrayEquals(new Object[] { 70, 1L }, unwrap(chain("chain", 1))),
                () -> assertArrayEquals(new Object[] { 70, 1L }, unwrap(chain("chain", List.of(List.of(1))))),
                () -> assertArrayEquals(new Object[] { 70, 1L }, unwrap(MongoDBBase.convertBsonValue(1, C01.class))),
                () -> assertArrayEquals(new Object[] { 70, 1L }, unwrap(MongoDBBase.convertBsonValue(List.of(1), C01.class))),
                () -> assertArrayEquals(new Object[] { 70, 1L }, unwrap(MongoDBBase.readRow(new Document("a", 1), C01.class))),
                () -> assertThrows(NumberFormatException.class, () -> chain("chain", "x")));
    }

    /** The stack of the threads that compile and convert the 300-class chain: explicit, so the runner's does not matter. */
    private static final long CHAIN_THREAD_STACK = 16L * 1024 * 1024;

    /** Runs {@code task} on a thread with {@link #CHAIN_THREAD_STACK} and returns its result, or rethrows what it threw. */
    private static <T> T onChainThread(final java.util.concurrent.Callable<T> task) throws Exception {
        final Object[] result = new Object[2];
        final Thread thread = new Thread(null, () -> {
            try {
                result[0] = task.call();
            } catch (final Throwable e) {
                result[1] = e;
            }
        }, "chain", CHAIN_THREAD_STACK);

        thread.start();
        thread.join();

        if (result[1] instanceof final Error error) {
            throw error;
        } else if (result[1] != null) {
            throw (Exception) result[1];
        }

        return (T) result[0];
    }

    /**
     * A chain of 300 collection classes ending in Long (compiled for this test: {@code L1 extends ArrayList<L2>}, ...) wraps a
     * single value through every level, in time linear in the chain (each level is converted once). The conversion recurses a
     * few frames per level, so it runs here on a thread with an explicit stack. Skipped without a system Java compiler (a JRE)
     * or a writable temporary directory.
     */
    @Test
    public void chainOfThreeHundredCollectionClasses_wrapsASingleValueThroughEveryLevel() throws Exception {
        final int length = 300;
        final javax.tools.JavaCompiler compiler = javax.tools.ToolProvider.getSystemJavaCompiler();

        org.junit.jupiter.api.Assumptions.assumeTrue(compiler != null, "no system Java compiler");

        java.nio.file.Path created = null;

        try {
            created = java.nio.file.Files.createTempDirectory("chain");
        } catch (final java.io.IOException | RuntimeException e) {
            org.junit.jupiter.api.Assumptions.assumeTrue(false, "no writable temporary directory: " + e);
        }

        final java.nio.file.Path dir = created;

        try {
            // the last class first: the compiler then never has to complete a class whose element class it has not seen
            final StringBuilder source = new StringBuilder("package chain;\npublic class Chain {\n");

            for (int i = length; i >= 1; i--) {
                source.append("  public static class L")
                        .append(i)
                        .append(" extends java.util.ArrayList<")
                        .append(i < length ? "L" + (i + 1) : "Long")
                        .append("> {}\n");
            }

            final java.nio.file.Path file = java.nio.file.Files.createDirectories(dir.resolve("chain")).resolve("Chain.java");
            java.nio.file.Files.writeString(file, source.append("}\n"));

            assertEquals(0, (int) onChainThread(() -> compiler.run(null, null, null, "-nowarn", "-proc:none", "-d", dir.toString(), file.toString())));

            try (java.net.URLClassLoader loader = new java.net.URLClassLoader(new java.net.URL[] { dir.toUri().toURL() },
                    MongoDBBaseBoundContainerTypeTest.class.getClassLoader())) {
                final Class<?> chain300 = loader.loadClass("chain.Chain$L1");

                assertAll(() -> assertArrayEquals(new Object[] { length, 1L }, unwrap(onChainThread(() -> MongoDBBase.convertBsonValue(1, chain300)))),
                        () -> assertArrayEquals(new Object[] { length, 1L },
                                unwrap(onChainThread(() -> MongoDBBase.convertBsonValue(List.of(List.of(1)), chain300)))),
                        () -> assertArrayEquals(new Object[] { length, 1L }, unwrap(onChainThread(() -> MongoDBBase.readRow(new Document("a", 1), chain300)))),
                        () -> assertThrows(NumberFormatException.class, () -> onChainThread(() -> MongoDBBase.convertBsonValue("x", chain300))));
            }
        } finally {
            try (java.util.stream.Stream<java.nio.file.Path> files = java.nio.file.Files.walk(dir)) {
                files.sorted(java.util.Comparator.reverseOrder()).forEach(path -> path.toFile().delete());
            }
        }
    }

    // ---------------------------------------------------------------- inherited container layouts and bounded type parameters

    /** A one-parameter map with a fixed key type. */
    public static class Attrs<V> extends HashMap<String, V> {
    }

    public static class AttrRows extends ArrayList<Attrs<Long>> {
    }

    public static class GenRows<T> extends ArrayList<Attrs<T>> {
    }

    /** A two-parameter collection that uses only the first argument as its element type. */
    public static class Tagged<A, B> extends ArrayList<A> {
    }

    public static class TaggedRows extends ArrayList<Tagged<String, Long>> {
    }

    public static class Grows2<A, B> extends ArrayList<Grows2<B, List<A>>> {
    }

    @lombok.Data
    public static class AttrBean {
        private String name;
        private AttrRows rows;
        private TaggedRows tagged;
        private GenRows gen;
        private GenRows<Long> longGen;
    }

    public record AttrRecord(String name, AttrRows rows, TaggedRows tagged) {
    }

    /**
     * A one-parameter map and a two-parameter collection expose their inherited arguments in abacus-common 8.3.7.
     * A bound value is converted in every position, while an open parameter keeps the decoded value.
     */
    @Test
    public void containerClassesWithDifferentParameterCounts_useTheirInheritedArguments() {
        final Document attrs = new Document("k", 1);
        final AttrBean absent = MongoDBBase.toEntity(new Document("name", "n"), AttrBean.class);
        final AttrBean present = MongoDBBase.toEntity(new Document("name", "n").append("rows", List.of(attrs))
                .append("tagged", List.of(List.of("a")))
                .append("gen", List.of(attrs))
                .append("longGen", List.of(attrs)), AttrBean.class);
        final AttrRecord record = MongoDBBase.toEntity(new Document("name", "n"), AttrRecord.class);
        final AttrRecord fullRecord = MongoDBBase.toEntity(new Document("name", "n").append("rows", List.of(attrs)), AttrRecord.class);

        assertAll(() -> assertEquals("n", absent.getName()), () -> assertEquals(null, absent.getRows()), () -> assertEquals("n", present.getName()),
                () -> assertInstanceOf(AttrRows.class, present.getRows()), () -> assertEquals("L[M{String:k=Long:1}]", shapeOf(present.getRows())),
                () -> assertEquals("L[L[String:a]]", shapeOf(present.getTagged())), () -> assertEquals("L[M{String:k=Integer:1}]", shapeOf(present.getGen())),
                () -> assertEquals("L[M{String:k=Long:1}]", shapeOf(present.getLongGen())), () -> assertEquals("n", record.name()),
                () -> assertEquals("L[M{String:k=Long:1}]", shapeOf(fullRecord.rows())),
                () -> assertEquals("L[]", shapeOf(() -> MongoDBBase.convertBsonValue(List.of(), GenRows.class))),
                () -> assertEquals("L[M{String:k=Integer:1}]", shapeOf(() -> MongoDBBase.convertBsonValue(List.of(attrs), GenRows.class))),
                () -> assertEquals("L[M{String:k=Integer:1}]", shapeOf(() -> MongoDBBase.readRow(new Document("a", attrs), GenRows.class))),
                () -> assertEquals("L[M{String:k=Long:1}]", shapeOf(() -> MongoDBBase.readRow(new Document("a", attrs), AttrRows.class))),
                () -> assertEquals("L[L[M{String:k=Long:1}]]",
                        shapeOf(() -> MongoDBBase.toList(iterable(List.of(new Document("a", List.of(attrs)))), AttrRows.class))),
                () -> assertEquals("L[]", shapeOf(() -> MongoDBBase.convertBsonValue(List.of(), Grows2.class))),
                () -> assertEquals("L[L[]]", shapeOf(() -> MongoDBBase.convertBsonValue(List.of(List.of()), Grows2.class))));
    }

    public static class GNum<T extends Number> extends ArrayList<List<T>> {
    }

    public static class NumGNum extends GNum<Number> {
    }

    /** Self-referential bounds. */
    public static class Cmp<T extends Comparable<T>> extends ArrayList<List<T>> {
    }

    public static class Enums<E extends Enum<E>> extends HashMap<String, List<E>> {
    }

    @lombok.Data
    public static class BoundedBean {
        private GNum raw;
        private GNum<?> wild;
        private NumGNum bound;
        private Cmp cmp;
        private Enums enums;
    }

    /**
     * An unbound type parameter with a bound is read as its bound, not as Object: the raw and wildcard types of
     * GNum&lt;T extends Number&gt; extends ArrayList&lt;List&lt;T&gt;&gt; read every document as NumGNum extends GNum&lt;Number&gt; does (the
     * text "7" as the number, "x" rejected; failed before this change: both were kept as Strings in a list of numbers). A
     * self-referential bound (T extends Comparable&lt;T&gt;, E extends Enum&lt;E&gt;) ends: its values, of an interface or abstract
     * type, are kept.
     */
    @Test
    public void unstatedTypes_boundedTypeParameter_isReadAsItsBound() {
        for (final Object doc : documentMatrix()) {
            final String expected = shapeOf(() -> MongoDBBase.convertBsonValue(doc, NumGNum.class));
            final String expectedProperty = shapeOf(() -> property(BoundedBean.class, "bound", doc));

            assertAll(String.valueOf(doc), () -> assertEquals(expected, shapeOf(() -> MongoDBBase.convertBsonValue(doc, GNum.class))),
                    () -> assertEquals(expectedProperty, shapeOf(() -> property(BoundedBean.class, "raw", doc))),
                    () -> assertEquals(expectedProperty, shapeOf(() -> property(BoundedBean.class, "wild", doc))),
                    () -> assertEquals(shapeOf(() -> MongoDBBase.readRow(new Document("a", doc), NumGNum.class)),
                            shapeOf(() -> MongoDBBase.readRow(new Document("a", doc), GNum.class))));
        }

        assertAll(() -> assertEquals("L[L[Integer:7], L[Integer:5]]", shapeOf(() -> MongoDBBase.convertBsonValue(List.of(List.of("7"), 5), GNum.class))),
                () -> assertTrue(shapeOf(() -> MongoDBBase.convertBsonValue(List.of(List.of("x")), GNum.class)).startsWith("throws "), "x as a Number"),
                () -> assertTrue(shapeOf(() -> property(BoundedBean.class, "wild", List.of("x"))).startsWith("throws "), "x as a Number"),
                () -> assertEquals("L[L[String:a], L[Integer:1]]", shapeOf(() -> property(BoundedBean.class, "cmp", List.of(List.of("a"), 1)))),
                () -> assertEquals("M{String:k=L[String:RED]}", shapeOf(() -> property(BoundedBean.class, "enums", new Document("k", List.of("RED"))))));
    }

    /** The reference of a raw Enums: its value type declared with the bound of E as far as Java expresses it. */
    public static class EnumLists extends HashMap<String, List<Enum>> {
    }

    public static class EnumMaps<E extends Enum<E>> extends ArrayList<Map<String, E>> {
    }

    /** A nested collection of a one-parameter map. */
    public static class AttrLists extends ArrayList<List<Attrs<Long>>> {
    }

    public static class WildLists extends ArrayList<List<?>> {
    }

    @lombok.Data
    public static class LeafBean {
        private Enums enums;
        @Type(TYPES + "EnumLists<String, List<Object>>")
        private EnumLists enumLists;
        private EnumMaps enumMaps;
        private Cmp cmp;
        private AttrLists attrLists;
        private WildLists wildLists;
        private ObjLists objLists;
    }

    public record RecursiveDeclaration(Grows<Long> values) {
    }

    @Test
    public void recursiveParameterizedBeanMetadataRequiresAShallowDescriptor() {
        // A nonempty scalar is rejected by the adapter even with a descriptor. This exception comes
        // earlier, while resolving the declaration, and applies even to an empty input array.
        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.toEntity(new Document("values", List.of()), RecursiveDeclaration.class));
        assertTrue(failure.getMessage().contains("Recursive container declaration"), failure::getMessage);
        assertTrue(((Grows<?>) chain("longGrows", List.of())).isEmpty());
    }

    /**
     * A collection or map declared around a leaf type that is not resolved is still enforced: a single value where the list
     * is declared is wrapped, its leaf kept as decoded, and a value that is no document where a map is declared is rejected.
     * This applies to the List&lt;E&gt; values of a raw Enums&lt;E extends Enum&lt;E&gt;&gt;, a wildcard list and a list of Object.
     * An explicit {@code Attrs<Long>} leaf enforces both its map shape and its value type.
     */
    @Test
    public void containerDeclaredAroundAnUnresolvedLeaf_stillWrapsASingleValueAndRejectsAnotherKind() {
        final Document red = new Document("k", "RED");
        final Document attrs = new Document("k", 1);

        for (final Object doc : documentMatrix()) {
            assertAll(String.valueOf(doc),
                    () -> assertEquals(shapeOf(() -> MongoDBBase.convertBsonValue(doc, EnumLists.class)),
                            shapeOf(() -> MongoDBBase.convertBsonValue(doc, Enums.class))),
                    () -> assertEquals(shapeOf(() -> property(LeafBean.class, "enumLists", doc)), shapeOf(() -> property(LeafBean.class, "enums", doc))));
        }

        assertAll(() -> assertEquals("M{String:k=L[String:RED]}", shapeOf(() -> property(LeafBean.class, "enums", red))),
                () -> assertEquals("M{String:k=L[String:RED]}", shapeOf(() -> MongoDBBase.convertBsonValue(red, Enums.class))),
                () -> assertEquals("M{String:k=L[String:RED]}", shapeOf(() -> MongoDBBase.readRow(red, Enums.class))),
                () -> assertEquals("M{String:k=L[String:RED]}", shapeOf(() -> property(LeafBean.class, "enumLists", red))),
                () -> assertEquals("L[M{String:k=String:RED}]", shapeOf(() -> property(LeafBean.class, "enumMaps", List.of(red)))),
                () -> assertTrue(shapeOf(() -> property(LeafBean.class, "enumMaps", List.of(5))).startsWith("throws "),
                        "a single value where a map is declared"),
                () -> assertTrue(shapeOf(() -> MongoDBBase.convertBsonValue(List.of(List.of(1)), EnumMaps.class)).startsWith("throws "),
                        "a list where a map is declared"),
                () -> assertEquals("L[L[String:a], L[Integer:1]]", shapeOf(() -> property(LeafBean.class, "cmp", List.of("a", 1)))),
                () -> assertTrue(shapeOf(() -> property(LeafBean.class, "attrLists", List.of(attrs, 5))).startsWith("throws ")),
                () -> assertEquals("L[L[M{String:k=Long:1}]]", shapeOf(() -> MongoDBBase.convertBsonValue(List.of(List.of(attrs)), AttrLists.class))),
                () -> assertTrue(shapeOf(() -> MongoDBBase.readRow(new Document("a", 5), AttrLists.class)).startsWith("throws ")),
                () -> assertEquals("L[L[Integer:5], L[String:x]]", shapeOf(() -> property(LeafBean.class, "wildLists", List.of(5, List.of("x"))))),
                () -> assertEquals("L[L[Integer:5]]", shapeOf(() -> property(LeafBean.class, "objLists", List.of(5)))),
                () -> assertEquals("L[L[Integer:5]]", shapeOf(() -> property(LeafBean.class, "objLists", 5))));
    }

    // ---------------------------------------------------------------- a single value or a document for a typed container

    @lombok.Data
    public static class Sub {
        private String id;
        private Long n;
    }

    public static class SubL extends ArrayList<Sub> {
    }

    public static class MapL extends ArrayList<Map<String, Long>> {
    }

    public static class LongMap extends HashMap<String, Long> {
    }

    public static class Grid extends ArrayList<LongList[]> {
    }

    public static class Self extends ArrayList<Self> {
    }

    @lombok.Data
    public static class WrapBean {
        private LongList longList;
        private Fixed rawFixed;
        private Nested rawNested;
        private SubL subs;
        private MapL maps;
        private Grid grid;
        private LongList[] array;
        private LongMap[] mapArray;
        private List<LongList> listed;
        private Optional<LongList> maybe;
        private Optional<LongList[]> maybeArray;
        private Map<String, LongList[]> byName;
        private List<Self> selves;
        // ordinary properties
        private List<String> strings;
        private List<Long> longs;
        private List<Object> objects;
        private List<List<Long>> longLists;
        private String[] stringArray;
        private Long[] longArray;
    }

    public record WrapRecord(LongList[] array, List<LongList> listed) {
    }

    private static Object wrap(final String property, final Object value) {
        return property(WrapBean.class, property, value);
    }

    /**
     * A document stored for a bean property of a collection class that binds its element type is a single value, as it is for
     * convertBsonValue and a record component: wrapped, and converted to the element type or rejected by it (failed before
     * this change: the property path kept the document as the element, a Document in a LongList).
     */
    @Test
    public void beanProperty_documentForACollectionClassBindingItsElementType_isWrappedAndConverted() {
        final Document doc = new Document("a", 1);

        assertAll(() -> assertTrue(shapeOf(() -> wrap("longList", doc)).startsWith("throws "), "a document as a Long"),
                () -> assertEquals(shapeOf(() -> MongoDBBase.convertBsonValue(doc, LongList.class)), shapeOf(() -> wrap("longList", doc))),
                () -> assertTrue(shapeOf(() -> wrap("rawFixed", doc)).startsWith("throws "), "a document as a Long"),
                () -> assertEquals("L[L[M{String:a=Integer:1}]]", shapeOf(() -> wrap("rawNested", doc))),
                () -> assertEquals("L[M{String:a=Long:1}]", shapeOf(() -> wrap("maps", doc))),
                () -> assertInstanceOf(Sub.class, ((SubL) wrap("subs", new Document("id", "s").append("n", 1))).get(0)),
                () -> assertEquals(Long.valueOf(1), ((SubL) wrap("subs", new Document("id", "s").append("n", 1))).get(0).getN()),
                () -> assertTrue(shapeOf(() -> wrap("grid", doc)).startsWith("throws "), "a document as a Long"),
                () -> assertEquals(shapeOf(() -> MongoDBBase.convertBsonValue(doc, Grid.class)), shapeOf(() -> wrap("grid", doc))));
    }

    /**
     * A single value stored where an array of, or a container of, a class binding its types is declared is converted by the
     * declared type on every path, as a record component is (failed before this change: wrapped by the class alone, it stayed
     * an Integer in a LongList or LongMap): as a converted value, as a property of such an array, list, Optional or map, and
     * inside a class of such arrays; a class that is its own element type rejects it there too. An ordinary property reads a
     * single value as it always did.
     */
    @Test
    public void singleValue_forAnArrayOrContainerOfAClassBindingItsTypes_isConvertedByTheDeclaredType() {
        final WrapRecord record = MongoDBBase.toEntity(new Document("array", 5).append("listed", 5), WrapRecord.class);

        assertAll(() -> assertEquals("A[L[Long:5]]", shapeOf(() -> MongoDBBase.convertBsonValue(5, LongList[].class))),
                () -> assertEquals("A[L[Long:5]]", shapeOf(() -> MongoDBBase.convertBsonValue(5, Fixed[].class))),
                () -> assertEquals("A[M{String:k=Long:5}]", shapeOf(() -> MongoDBBase.convertBsonValue(new Document("k", 5), LongMap[].class))),
                () -> assertTrue(shapeOf(() -> MongoDBBase.convertBsonValue(new Document("k", List.of(5)), LongMap[].class)).startsWith("throws "),
                        "a list as a Long"),
                () -> assertEquals("A[L[Long:5]]", shapeOf(() -> wrap("array", 5))), () -> assertEquals("A[L[Long:5]]", shapeOf(record.array())),
                () -> assertTrue(shapeOf(() -> wrap("array", "x")).startsWith("throws "), "x as a Long"),
                () -> assertEquals("A[M{String:k=Long:5}]", shapeOf(() -> wrap("mapArray", new Document("k", 5)))),
                () -> assertEquals("L[L[Long:5]]", shapeOf(() -> wrap("listed", 5))), () -> assertEquals("L[L[Long:5]]", shapeOf(record.listed())),
                () -> assertTrue(shapeOf(() -> wrap("listed", new Document("a", 1))).startsWith("throws "), "a document as a Long"),
                () -> assertEquals("O(L[Long:5])", shapeOf(() -> wrap("maybe", 5))),
                () -> assertEquals("O(A[L[Long:5]])", shapeOf(() -> wrap("maybeArray", 5))),
                () -> assertEquals("M{String:k=A[L[Long:5]]}", shapeOf(() -> wrap("byName", new Document("k", 5)))),
                () -> assertEquals("L[A[L[Long:5]]]", shapeOf(() -> wrap("grid", 5))),
                () -> assertEquals("L[A[L[Long:5]]]", shapeOf(() -> MongoDBBase.convertBsonValue(List.of(5), Grid.class))),
                () -> assertEquals("throws java.lang.IllegalArgumentException", shapeOf(() -> wrap("selves", 1))),
                () -> assertEquals("throws java.lang.IllegalArgumentException", shapeOf(() -> wrap("selves", List.of(1)))),
                // ordinary properties: as ever
                () -> assertEquals("L[String:x]", shapeOf(() -> wrap("strings", "x"))), () -> assertEquals("L[Long:7]", shapeOf(() -> wrap("longs", "7"))),
                () -> assertEquals("L[Long:5]", shapeOf(() -> wrap("longs", 5))), () -> assertEquals("L[Integer:5]", shapeOf(() -> wrap("objects", 5))),
                () -> assertEquals("L[L[Long:5]]", shapeOf(() -> wrap("longLists", 5))),
                () -> assertEquals("A[String:x]", shapeOf(() -> wrap("stringArray", "x"))),
                () -> assertEquals("A[Long:5]", shapeOf(() -> wrap("longArray", 5))));
    }

    /** Its element type nests itself: Alt, Alt of Alts, ... */
    public static class Alt<T> extends ArrayList<Alt<Alt<T>>> {
    }

    /**
     * A chain whose types grow at every step is told so by the growth of the types, well before a Type can no longer express
     * them, and rejected with the "without end" IllegalArgumentException (failed before this change: the walk ran into
     * TypeFactory's "nesting deeper than 64 levels", at every call).
     */
    @Test
    public void growingChainOfCollectionTypes_isRejectedAsWithoutEnd() {
        for (final Class<?> cls : new Class<?>[] { Grows.class, Alt.class, Grow.In.class, Rec.class }) {
            for (int i = 0; i < 2; i++) { // the second time from what is kept
                final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(List.of(1), cls),
                        cls.getSimpleName());

                assertTrue(failure.getMessage().contains("without end"), failure.getMessage());
            }
        }
    }

    /**
     * A single value stored for a collection class whose element types never end is rejected with an
     * IllegalArgumentException, never with a StackOverflowError: a generic class that is its own element type, used raw (it
     * is not kept either), and classes whose element type grows at every step, generic or an inner class.
     */
    @Test
    public void chainOfCollectionTypesWithoutEnd_rejectsASingleValue() {
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(List.of(1), Rec.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(5, Rec.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> chain("rec", 5)),
                () -> assertThrows(IllegalArgumentException.class, () -> chain("rec", List.of(List.of(1)))),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(new Document("a", 1), Rec.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(List.of(1), Grows.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> chain("grows", 5)),
                () -> assertThrows(IllegalArgumentException.class, () -> chain("longGrows", List.of(1))),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(List.of(1), Grow.In.class)),
                // well-shaped values are read
                () -> assertEquals("L[L[L[]]]", shapeOf(() -> chain("rec", List.of(List.of(List.of()))))),
                () -> assertEquals("L[L[]]", shapeOf(() -> MongoDBBase.convertBsonValue(List.of(List.of()), Grows.class))),
                () -> assertEquals("L[]", shapeOf(() -> chain("longGrows", List.of()))));
    }

    /**
     * A stated type is converted fully: a single value stored for a collection property whose class binds its element type
     * is wrapped and converted as convertBsonValue and readRow do (failed before this change: the property held the decoded
     * Integer), and a single value stored where a list element or map value of a stated type is declared is wrapped and
     * converted to the declared element type (failed before this change: [[1], 2] read as a List&lt;List&lt;Long&gt;&gt; held
     * [Integer 2]), or fails as an element of a List&lt;Long&gt; does.
     */
    @Test
    public void statedTypes_singleValueWhereACollectionIsDeclared_isWrappedAndConverted() {
        final List<Object> mixed = List.of(List.of(1), 2);

        assertAll(() -> assertEquals(List.of(5L), stated("rawFixed", 5).getRawFixed()),
                () -> assertInstanceOf(Fixed.class, stated("rawFixed", 5).getRawFixed()), () -> assertEquals(List.of(5L), stated("longList", 5).getLongList()),
                () -> assertEquals(List.of(5L), MongoDBBase.convertBsonValue(5, LongList.class)),
                () -> assertEquals(List.of(List.of(1L), List.of(2L)), stated("lists", mixed).getLists()),
                () -> assertEquals(2L, firstLong(stated("lists", mixed).getLists().get(1))),
                () -> assertEquals(Map.of("a", List.of(1L)), stated("byName", new Document("a", 1)).getByName()),
                () -> assertEquals(List.of(List.of(1L), List.of(2L)), stated("nested", mixed).getNested()),
                () -> assertEquals(List.of(List.of(1L), List.of(2L)), stated("rows", mixed).getRows()),
                () -> assertEquals(List.of(List.of(1L), List.of(2L)), MongoDBBase.convertBsonValue(mixed, LongRows.class)),
                () -> assertThrows(NumberFormatException.class, () -> stated("lists", List.of(List.of(1), "x"))),
                () -> assertThrows(NumberFormatException.class, () -> stated("rows", List.of(List.of(1), "x"))));
    }

    /**
     * A single value stored where the element type is, recursively, the container class itself (Children extends
     * ArrayList&lt;Children&gt;) cannot be wrapped into a finite value: it is rejected with an IllegalArgumentException naming the
     * value and the type (failed before this change with a StackOverflowError). Well-shaped values are read.
     */
    @Test
    public void recursiveContainerClass_holdingASingleValue_isRejectedWithoutOverflow() {
        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.convertBsonValue(List.of(1, 2), Node.Children.class));
        final LongChildren nested = MongoDBBase.convertBsonValue(List.of(List.of()), LongChildren.class);

        assertAll(() -> assertTrue(failure.getMessage().contains("value 1") && failure.getMessage().contains("Children"), failure.getMessage()),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(List.of(1), LongChildren.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(5, LongChildren.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(new Document("a", 1), LongChildren.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> stated("kids", List.of(1))),
                () -> assertThrows(IllegalArgumentException.class, () -> stated("kids", 5)), () -> assertEquals(1, nested.size()),
                () -> assertInstanceOf(Node.Children.class, nested.get(0)), () -> assertTrue(nested.get(0).isEmpty()),
                () -> assertTrue(MongoDBBase.convertBsonValue(List.of(), LongChildren.class).isEmpty()),
                () -> assertTrue(stated("kids", List.of(List.of())).getKids().get(0).isEmpty()));
    }

    // ---- Nested supertype type-variable fixtures & tests ----

    public static class NestedList<T> extends ArrayList<List<T>> {
    }

    public static class LongLists extends NestedList<Long> {
    }

    public static class RawSuper extends NestedList {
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

    public static class StringHalf<V> extends Two<String, V> {
    }

    public static class LongHalf extends StringHalf<Long> {
    }

    public static class Swapped<V, K> extends HashMap<K, V> {
    }

    public static class GenericBase<T> {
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

    public static class LongBean extends GenericBase<Long> {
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
        private NestedList<Long> nested;
        private Optional<NestedList<Long>> maybe;
        private NestedList<Long>[] array;
        private Map<String, NestedList<Long>> byName;
        private Swapped<Long, String> swapped;
        private NestedList raw;
        private NestedList<?> wild;

        public NestedList<Long> getNested() {
            return nested;
        }

        public void setNested(final NestedList<Long> v) {
            nested = v;
        }

        public Optional<NestedList<Long>> getMaybe() {
            return maybe;
        }

        public void setMaybe(final Optional<NestedList<Long>> v) {
            maybe = v;
        }

        public NestedList<Long>[] getArray() {
            return array;
        }

        public void setArray(final NestedList<Long>[] v) {
            array = v;
        }

        public Map<String, NestedList<Long>> getByName() {
            return byName;
        }

        public void setByName(final Map<String, NestedList<Long>> v) {
            byName = v;
        }

        public Swapped<Long, String> getSwapped() {
            return swapped;
        }

        public void setSwapped(final Swapped<Long, String> v) {
            swapped = v;
        }

        public NestedList getRaw() {
            return raw;
        }

        public void setRaw(final NestedList v) {
            raw = v;
        }

        public NestedList<?> getWild() {
            return wild;
        }

        public void setWild(final NestedList<?> v) {
            wild = v;
        }
    }

    public static class NumList<T extends Number> extends ArrayList<T> {
    }

    public static class NumNumList extends NumList<Number> {
    }

    public static class NumMap<K, V extends Number> extends LinkedHashMap<K, V> {
    }

    public static class NumBean {
        private NumList raw;
        private NumList<?> wild;
        private NumNumList bound;
        private NumList<Long> stated;
        private List<NumList> nested;
        private NumMap rawMap;

        public NumList getRaw() {
            return raw;
        }

        public void setRaw(final NumList raw) {
            this.raw = raw;
        }

        public NumList<?> getWild() {
            return wild;
        }

        public void setWild(final NumList<?> wild) {
            this.wild = wild;
        }

        public NumNumList getBound() {
            return bound;
        }

        public void setBound(final NumNumList bound) {
            this.bound = bound;
        }

        public NumList<Long> getStated() {
            return stated;
        }

        public void setStated(final NumList<Long> stated) {
            this.stated = stated;
        }

        public List<NumList> getNested() {
            return nested;
        }

        public void setNested(final List<NumList> nested) {
            this.nested = nested;
        }

        public NumMap getRawMap() {
            return rawMap;
        }

        public void setRawMap(final NumMap rawMap) {
            this.rawMap = rawMap;
        }
    }

    private static List<Class<?>> elementClasses(final Iterable<?> values) {
        final List<Class<?>> classes = new ArrayList<>();
        for (final Object value : values) {
            classes.add(value == null ? null : value.getClass());
        }
        return classes;
    }

    @Test
    public void containerClass_typeVariableNestedInSupertypeArgument_isResolvedAtAnyDepth() {
        final LongLists converted = MongoDBBase.convertBsonValue(int32Lists(), LongLists.class);
        final LongLists row = MongoDBBase.readRow(new Document("a", List.of(1)), LongLists.class);
        final List<?> listed = MongoDBBase.toList(iterable(List.of(new Document("a", int32Lists()))), LongLists.class).get(0);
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
        final NestedList rawRow = MongoDBBase.readRow(new Document("a", List.of(1)), NestedList.class);

        assertAll(() -> assertEquals(List.of(1L, 2L), converted.get(0)), () -> assertEquals(Long.valueOf(1), converted.get(0).get(0)),
                () -> assertEquals(List.of(1L), row.get(0)), () -> assertEquals(List.of(1L, 2L), listed.get(0)),
                () -> assertEquals(List.of(1L, 2L), levels.get(0)), () -> assertEquals(List.of(1L), map.get("k")),
                () -> assertEquals(List.of(1L), mapRow.get("k")), () -> assertEquals(List.of(1L), datasetCell),
                () -> assertArrayEquals(new Long[] { 1L, 2L }, arrays.get(0)), () -> assertInstanceOf(List[].class, listArrays.get(0)),
                () -> assertEquals(List.of(1L), listArrays.get(0)[0]), () -> assertEquals(List.of(1L, 2L), wild.get(0)),
                () -> assertEquals(Map.of("n", List.of(1L)), half.get("k")), () -> assertEquals(List.of(1, 2), rawSuper.get(0)),
                () -> assertEquals(List.of(1), rawRow.get(0)));
    }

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

    @Test
    public void beanProperties_ofParameterizedContainerTypes_useTheTypesTheirClassGivesTheContainer() {
        final ParameterizedBean nested = MongoDBBase.toEntity(new Document("nested", int32Lists()), ParameterizedBean.class);
        final ParameterizedBean int64 = MongoDBBase.toEntity(new Document("nested", List.of(List.of(1L))), ParameterizedBean.class);
        final ParameterizedBean maybe = MongoDBBase.toEntity(new Document("maybe", int32Lists()), ParameterizedBean.class);
        final ParameterizedBean array = MongoDBBase.toEntity(new Document("array", List.of(int32Lists())), ParameterizedBean.class);
        final ParameterizedBean byName = MongoDBBase.toEntity(new Document("byName", new Document("k", int32Lists())), ParameterizedBean.class);
        final ParameterizedBean swapped = MongoDBBase.toEntity(new Document("swapped", new Document("k", 1)), ParameterizedBean.class);
        final ParameterizedBean raw = MongoDBBase.toEntity(new Document("raw", int32Lists()).append("wild", int32Lists()), ParameterizedBean.class);

        assertAll(() -> assertInstanceOf(NestedList.class, nested.getNested()), () -> assertEquals(List.of(1L, 2L), nested.getNested().get(0)),
                () -> assertEquals(Long.valueOf(1), nested.getNested().get(0).get(0)), () -> assertInstanceOf(NestedList.class, int64.getNested()),
                () -> assertEquals(List.of(1L), int64.getNested().get(0)), () -> assertEquals(List.of(1L, 2L), maybe.getMaybe().get().get(0)),
                () -> assertEquals(List.of(1L, 2L), array.getArray()[0].get(0)), () -> assertEquals(List.of(1L, 2L), byName.getByName().get("k").get(0)),
                () -> assertInstanceOf(Swapped.class, swapped.getSwapped()), () -> assertEquals(Map.of("k", 1L), swapped.getSwapped()),
                () -> assertEquals(List.of(1, 2), raw.getRaw().get(0)), () -> assertEquals(List.of(1, 2), raw.getWild().get(0)));
    }

    @Test
    public void containerClassHandingOnABoundedParameter_rawAndWildcard_readAsTheClassBoundToItsBound() {
        for (final String property : List.of("raw", "wild", "bound")) {
            final java.util.function.Function<Object, List<?>> read = stored -> {
                final NumBean bean = MongoDBBase.toEntity(new Document(property, stored), NumBean.class);
                return "raw".equals(property) ? bean.getRaw() : "wild".equals(property) ? bean.getWild() : bean.getBound();
            };

            assertAll(property, () -> assertEquals(List.of(1.5d), read.apply(List.of("1.5"))),
                    () -> assertEquals(List.of(Double.class), elementClasses(read.apply(List.of("1.5")))),
                    () -> assertEquals(List.of(Integer.class, Long.class), elementClasses(read.apply(List.of(1, 2L)))),
                    () -> assertEquals(List.of(7), read.apply("7")), () -> assertEquals(List.of(5), read.apply(5)),
                    () -> assertThrows(NumberFormatException.class, () -> read.apply(List.of("x"))),
                    () -> assertThrows(NumberFormatException.class, () -> read.apply("x")),
                    () -> assertEquals("bound".equals(property) ? NumNumList.class : NumList.class, read.apply(List.of(1)).getClass()));
        }
    }

    @Test
    public void containerClassHandingOnABoundedParameter_asTargetRowAndElement() {
        final NumBean nested = MongoDBBase.toEntity(new Document("nested", List.of(List.of("1.5"), 5)), NumBean.class);
        final NumBean mapped = MongoDBBase.toEntity(new Document("rawMap", new Document("a", "2").append("b", 3L)), NumBean.class);

        assertAll(() -> assertEquals(List.of(1.5d), MongoDBBase.convertBsonValue(List.of("1.5"), NumList.class)),
                () -> assertEquals(List.of(1.5d), MongoDBBase.convertBsonValue(List.of("1.5"), NumNumList.class)),
                () -> assertEquals(List.of(5), MongoDBBase.convertBsonValue(5, NumList.class)),
                () -> assertThrows(NumberFormatException.class, () -> MongoDBBase.convertBsonValue(List.of("x"), NumList.class)),
                () -> assertEquals(List.of(2, 3), MongoDBBase.readRow(new Document("a", "2").append("b", 3), NumList.class)),
                () -> assertEquals(List.of(2, 3), MongoDBBase.readRow(new Document("a", "2").append("b", 3), NumNumList.class)),
                () -> assertThrows(NumberFormatException.class, () -> MongoDBBase.readRow(new Document("a", "x"), NumList.class)),
                () -> assertEquals(List.of(List.of(1.5d), List.of(5)), nested.getNested()), () -> assertInstanceOf(NumList.class, nested.getNested().get(1)),
                () -> assertEquals(2, mapped.getRawMap().get("a")), () -> assertEquals(3L, mapped.getRawMap().get("b")),
                () -> assertInstanceOf(NumMap.class, mapped.getRawMap()),
                () -> assertThrows(NumberFormatException.class, () -> MongoDBBase.toEntity(new Document("rawMap", new Document("a", "x")), NumBean.class)));
    }

    @Test
    public void containerClassHandingOnABoundedParameter_statedArgumentIsReadByTheArgument() {
        final NumBean bean = MongoDBBase.toEntity(new Document("stated", List.of(1, 2)), NumBean.class);

        assertAll(() -> assertEquals(List.of(1L, 2L), bean.getStated()), () -> assertInstanceOf(NumList.class, bean.getStated()),
                () -> assertEquals(List.of(5L), MongoDBBase.toEntity(new Document("stated", 5), NumBean.class).getStated()),
                () -> assertThrows(NumberFormatException.class, () -> MongoDBBase.toEntity(new Document("stated", List.of("1.5")), NumBean.class)));
    }
}
