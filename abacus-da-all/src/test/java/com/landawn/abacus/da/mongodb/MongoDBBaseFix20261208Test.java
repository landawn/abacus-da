package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collection;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SimpleTimeZone;
import java.util.TimeZone;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import javax.xml.datatype.XMLGregorianCalendar;

import org.bson.BsonBoolean;
import org.bson.BsonDocument;
import org.bson.BsonDocumentReader;
import org.bson.BsonDocumentWriter;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.codecs.Codec;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.EncoderContext;
import org.bson.types.Binary;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.MutableBoolean;
import com.landawn.abacus.util.Triple;
import com.mongodb.BasicDBObject;
import com.mongodb.client.MongoIterable;

/**
 * Regression tests for {@link MongoDBBase} on abacus-common 8.3.5: the recovery of the id earlier versions stored for an acronym
 * id property, per-class metadata that stays valid when the library builds a bean's BeanInfo again, container classes handing
 * on bounded type parameters, dotted keys through generic beans, endless wrapping through Optional element types, foreign
 * documents read as BSON value classes, TimeZone values, single-value row types in a Dataset, and BSON dates and numbers read
 * into date-time targets (an {@code XMLGregorianCalendar} too) in UTC.
 */
@SuppressWarnings({ "serial", "rawtypes", "unchecked" })
public class MongoDBBaseFix20261208Test {

    private static final ObjectId OID = new ObjectId("65530f000000000000000001");

    // ---------------------------------------------------------------- fixtures: ids

    /** An id property named as an acronym, backed by a field of the same name. */
    public static class LegacyAcronymEntity {
        private String ID;
        private String name;

        public String getID() {
            return ID;
        }

        public void setID(final String ID) {
            this.ID = ID;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class GenericIdBase<K> {
        private K id;

        public K getId() {
            return id;
        }

        public void setId(final K id) {
            this.id = id;
        }
    }

    public static class StringIdEntity extends GenericIdBase<String> {
    }

    public static class PlainIdEntity {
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

    public static class EmbeddingEntity {
        private PlainIdEntity inner;

        public PlainIdEntity getInner() {
            return inner;
        }

        public void setInner(final PlainIdEntity inner) {
            this.inner = inner;
        }
    }

    public record IdRecord(String id, String name) {
    }

    // ---------------------------------------------------------------- fixtures: generic beans and container classes

    public static class Box<T> {
        private List<T> items;
        private T value;

        public List<T> getItems() {
            return items;
        }

        public void setItems(final List<T> items) {
            this.items = items;
        }

        public T getValue() {
            return value;
        }

        public void setValue(final T value) {
            this.value = value;
        }
    }

    public static class LongBoxHolder {
        private Box<Long> box;

        public Box<Long> getBox() {
            return box;
        }

        public void setBox(final Box<Long> box) {
            this.box = box;
        }
    }

    public static class LongList extends ArrayList<Long> {
    }

    /** Declares its property with its type variable. */
    public static class Parent<T> {
        private T items;

        public T getItems() {
            return items;
        }

        public void setItems(final T items) {
            this.items = items;
        }
    }

    /** Declares its property as a list of its type variable. */
    public static class ListParent<T> {
        private List<T> items;

        public List<T> getItems() {
            return items;
        }

        public void setItems(final List<T> items) {
            this.items = items;
        }
    }

    public static class Child extends Parent<LongList> {
    }

    public static class ListChild extends ListParent<LongList> {
    }

    public static class DottedOuter {
        private Child kid;
        private Parent<LongList> typed;
        private Parent<List<LongList>> lists;
        private Parent<Optional<LongList>> maybe;
        private ListChild listKid;

        public Child getKid() {
            return kid;
        }

        public void setKid(final Child kid) {
            this.kid = kid;
        }

        public Parent<LongList> getTyped() {
            return typed;
        }

        public void setTyped(final Parent<LongList> typed) {
            this.typed = typed;
        }

        public Parent<List<LongList>> getLists() {
            return lists;
        }

        public void setLists(final Parent<List<LongList>> lists) {
            this.lists = lists;
        }

        public Parent<Optional<LongList>> getMaybe() {
            return maybe;
        }

        public void setMaybe(final Parent<Optional<LongList>> maybe) {
            this.maybe = maybe;
        }

        public ListChild getListKid() {
            return listKid;
        }

        public void setListKid(final ListChild listKid) {
            this.listKid = listKid;
        }
    }

    /** Hands its bounded type parameter straight on. */
    public static class NumList<T extends Number> extends ArrayList<T> {
    }

    public static class NumNumList extends NumList<Number> {
    }

    /** Hands its type parameters on; only the value parameter has a bound. */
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

    /** Its element type comes round again inside an Optional. */
    public static class Rec extends ArrayList<Optional<Rec>> {
    }

    public static class RecBean {
        private Rec rec;
        private List<Optional<Rec>> recs;
        private Optional<Rec> maybe;

        public Rec getRec() {
            return rec;
        }

        public void setRec(final Rec rec) {
            this.rec = rec;
        }

        public List<Optional<Rec>> getRecs() {
            return recs;
        }

        public void setRecs(final List<Optional<Rec>> recs) {
            this.recs = recs;
        }

        public Optional<Rec> getMaybe() {
            return maybe;
        }

        public void setMaybe(final Optional<Rec> maybe) {
            this.maybe = maybe;
        }
    }

    // ---------------------------------------------------------------- fixtures: values

    public static class BsonValueBean {
        private BsonInt64 number;
        private BsonString text;

        public BsonInt64 getNumber() {
            return number;
        }

        public void setNumber(final BsonInt64 number) {
            this.number = number;
        }

        public BsonString getText() {
            return text;
        }

        public void setText(final BsonString text) {
            this.text = text;
        }
    }

    public static class ZoneBean {
        private TimeZone zone;
        private List<TimeZone> zones;
        private Optional<TimeZone> maybe;

        public TimeZone getZone() {
            return zone;
        }

        public void setZone(final TimeZone zone) {
            this.zone = zone;
        }

        public List<TimeZone> getZones() {
            return zones;
        }

        public void setZones(final List<TimeZone> zones) {
            this.zones = zones;
        }

        public Optional<TimeZone> getMaybe() {
            return maybe;
        }

        public void setMaybe(final Optional<TimeZone> maybe) {
            this.maybe = maybe;
        }
    }

    @Entity
    public static class EntityMap extends LinkedHashMap<String, Object> {
    }

    // ---------------------------------------------------------------- helpers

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

    private static BsonDocument encode(final Object bean) {
        final BsonDocument result = new BsonDocument();
        ((Codec<Object>) MongoDBBase.codecRegistry.get(bean.getClass())).encode(new BsonDocumentWriter(result), bean, EncoderContext.builder().build());
        return result;
    }

    private static Object cell(final Dataset dataset, final int row) {
        return dataset.toList(Object[].class).get(row)[0];
    }

    private static List<Object> rows(final Object... rows) {
        return new ArrayList<>(Arrays.asList(rows));
    }

    /** The classes of the elements, as read through the raw type. */
    private static List<Class<?>> elementClasses(final List<?> values) {
        final List<Class<?>> classes = new ArrayList<>();

        for (final Object value : values) {
            classes.add(value == null ? null : value.getClass());
        }

        return classes;
    }

    // ---------------------------------------------------------------- the id an earlier version stored for an acronym id

    /**
     * The id earlier versions stored as an ordinary {@code ID} field next to a generated {@code _id} is still the entity's id,
     * whatever name the library now derives from {@code setID} (abacus-common 8.3.5 answers {@code ID}, which switched the
     * recovery off: the generated {@code _id} replaced the stored id). Any other {@code _id}, and a field of another spelling,
     * keep the precedence of {@code _id}.
     */
    @Test
    public void acronymId_legacyDocument_keepsStoredId_whateverTheLibraryDerivesFromTheSetter() {
        final Document legacy = new Document("ID", "abc").append("_id", OID).append("name", "n");

        assertAll(() -> assertEquals("abc", MongoDBBase.toEntity(legacy, LegacyAcronymEntity.class).getID()),
                () -> assertEquals("abc", MongoDBBase.readRow(legacy, LegacyAcronymEntity.class).getID()),
                () -> assertEquals("n", MongoDBBase.toEntity(legacy, LegacyAcronymEntity.class).getName()),
                () -> assertEquals(OID.toHexString(), MongoDBBase.toEntity(new Document("_id", OID).append("name", "n"), LegacyAcronymEntity.class).getID()),
                () -> assertEquals("user", MongoDBBase.toEntity(new Document("ID", "abc").append("_id", "user"), LegacyAcronymEntity.class).getID()),
                () -> assertEquals(OID.toHexString(), MongoDBBase.toEntity(new Document("id", "low").append("_id", OID), LegacyAcronymEntity.class).getID()));
    }

    /** This version writes the acronym id as {@code _id} only, and reads it back. */
    @Test
    public void acronymId_isWrittenAsUnderscoreId() {
        final LegacyAcronymEntity entity = new LegacyAcronymEntity();
        entity.setID("abc");
        entity.setName("n");

        final Document written = MongoDBBase.toDocument(entity);

        assertAll(() -> assertEquals(new Document("name", "n").append("_id", "abc"), written),
                () -> assertEquals("abc", MongoDBBase.toEntity(written, LegacyAcronymEntity.class).getID()));
    }

    // ---------------------------------------------------------------- metadata cached per class and a BeanInfo built again

    /**
     * A generic bean's type arguments are still honoured once the library has built the bean's BeanInfo again (it evicts
     * BeanInfos from a bounded pool since abacus-common 8.3.5; {@code refreshBeanPropInfo} forces the same): the conversions
     * were keyed by the PropInfo instances of the first BeanInfo, so the {@code List<T>} of a {@code Box<Long>} silently kept
     * its decoded Integers afterwards.
     */
    @Test
    public void genericBeanTypeArguments_areHonouredAfterTheBeanInfoIsBuiltAgain() {
        final Document doc = new Document("box", new Document("items", List.of(1, 2)).append("value", 3));

        final Box<Long> before = MongoDBBase.toEntity(doc, LongBoxHolder.class).getBox();
        final Object firstBeanInfo = ParserUtil.getBeanInfo(Box.class);

        ParserUtil.refreshBeanPropInfo(Box.class);

        final Box<Long> after = MongoDBBase.toEntity(doc, LongBoxHolder.class).getBox();

        assertAll(() -> assertNotSame(firstBeanInfo, ParserUtil.getBeanInfo(Box.class)),
                () -> assertEquals(List.of(Long.class, Long.class), elementClasses(before.getItems())),
                () -> assertEquals(List.of(Long.class, Long.class), elementClasses(after.getItems())), () -> assertEquals(List.of(1L, 2L), after.getItems()),
                () -> assertEquals(Long.class, ((Object) after.getValue()).getClass()));
    }

    /**
     * The id rules still hold once the BeanInfo of the class is built again: a record's and an embedded document's own id
     * field wins over {@code _id}, and the id an earlier version stored for a generic-superclass id is recovered (each
     * compared the keys of the document with a PropInfo instance cached from the first BeanInfo).
     */
    @Test
    public void idRules_holdAfterTheBeanInfoIsBuiltAgain() {
        final Document recordDoc = new Document("_id", "fromId").append("id", "own").append("name", "n");
        final Document embeddingDoc = new Document("inner", new Document("_id", "fromId").append("id", "own").append("name", "n"));
        final Document legacyDoc = new Document("_id", OID).append("id", "stored");

        // the first reads cache the per-class metadata
        assertAll(() -> assertEquals("own", MongoDBBase.toEntity(recordDoc, IdRecord.class).id()),
                () -> assertEquals("own", MongoDBBase.toEntity(embeddingDoc, EmbeddingEntity.class).getInner().getId()),
                () -> assertEquals("stored", MongoDBBase.toEntity(legacyDoc, StringIdEntity.class).getId()));

        ParserUtil.refreshBeanPropInfo(IdRecord.class);
        ParserUtil.refreshBeanPropInfo(PlainIdEntity.class);
        ParserUtil.refreshBeanPropInfo(StringIdEntity.class);

        assertAll(() -> assertEquals("own", MongoDBBase.toEntity(recordDoc, IdRecord.class).id()),
                () -> assertEquals("fromId", MongoDBBase.toEntity(new Document("_id", "fromId").append("name", "n"), IdRecord.class).id()),
                () -> assertEquals("own", MongoDBBase.toEntity(embeddingDoc, EmbeddingEntity.class).getInner().getId()),
                () -> assertEquals("stored", MongoDBBase.toEntity(legacyDoc, StringIdEntity.class).getId()),
                () -> assertEquals(OID.toHexString(), MongoDBBase.toEntity(new Document("_id", OID), StringIdEntity.class).getId()));
    }

    // ---------------------------------------------------------------- container classes handing on bounded type parameters

    /**
     * The raw type and a wildcard type of a container class that hands its bounded type parameter straight on are read exactly
     * as the class bound to its bound ({@code NumNumList extends NumList<Number>}): the same values, or the same exception.
     * (They kept every element as decoded: the text "x" in a list of Numbers.)
     */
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

    /** The class itself as a target or row class, an element type, and a map class with one bounded parameter follow the same rule. */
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

    /** Guard: a stated type argument is read as before, by the type argument. */
    @Test
    public void containerClassHandingOnABoundedParameter_statedArgumentIsReadByTheArgument() {
        final NumBean bean = MongoDBBase.toEntity(new Document("stated", List.of(1, 2)), NumBean.class);

        assertAll(() -> assertEquals(List.of(1L, 2L), bean.getStated()), () -> assertInstanceOf(NumList.class, bean.getStated()),
                () -> assertEquals(List.of(5L), MongoDBBase.toEntity(new Document("stated", 5), NumBean.class).getStated()),
                () -> assertThrows(NumberFormatException.class, () -> MongoDBBase.toEntity(new Document("stated", List.of("1.5")), NumBean.class)));
    }

    // ---------------------------------------------------------------- dotted keys through generic beans

    /**
     * A single value stored under a dotted key is wrapped and converted like the same value in the embedded document, also
     * where the property is declared by a generic superclass with its type variable (the decision came from the class
     * declaring the field, which knows no container class there, so the value was wrapped unconverted: an Integer in a LongList).
     */
    @Test
    public void dottedKey_throughAGenericSuperclass_isWrappedAndConvertedLikeTheEmbeddedDocument() {
        final DottedOuter dottedKid = MongoDBBase.toEntity(new Document("kid.items", 5), DottedOuter.class);
        final DottedOuter nestedKid = MongoDBBase.toEntity(new Document("kid", new Document("items", 5)), DottedOuter.class);
        final DottedOuter dottedTyped = MongoDBBase.toEntity(new Document("typed.items", 5), DottedOuter.class);
        final DottedOuter nestedTyped = MongoDBBase.toEntity(new Document("typed", new Document("items", 5)), DottedOuter.class);
        final DottedOuter dottedLists = MongoDBBase.toEntity(new Document("lists.items", 5), DottedOuter.class);
        final DottedOuter nestedLists = MongoDBBase.toEntity(new Document("lists", new Document("items", 5)), DottedOuter.class);
        final DottedOuter dottedMaybe = MongoDBBase.toEntity(new Document("maybe.items", 5), DottedOuter.class);
        final DottedOuter nestedMaybe = MongoDBBase.toEntity(new Document("maybe", new Document("items", 5)), DottedOuter.class);
        final DottedOuter dottedListKid = MongoDBBase.toEntity(new Document("listKid.items", 5), DottedOuter.class);
        final DottedOuter nestedListKid = MongoDBBase.toEntity(new Document("listKid", new Document("items", 5)), DottedOuter.class);

        assertAll(() -> assertInstanceOf(LongList.class, dottedKid.getKid().getItems()),
                () -> assertEquals(List.of(Long.class), elementClasses(dottedKid.getKid().getItems())),
                () -> assertEquals(nestedKid.getKid().getItems(), dottedKid.getKid().getItems()),
                () -> assertEquals(List.of(Long.class), elementClasses(dottedTyped.getTyped().getItems())),
                () -> assertEquals(nestedTyped.getTyped().getItems(), dottedTyped.getTyped().getItems()),
                () -> assertEquals(List.of(Long.class), elementClasses(dottedLists.getLists().getItems().get(0))),
                () -> assertEquals(nestedLists.getLists().getItems(), dottedLists.getLists().getItems()),
                () -> assertEquals(List.of(Long.class), elementClasses(dottedMaybe.getMaybe().getItems().get())),
                () -> assertEquals(nestedMaybe.getMaybe().getItems(), dottedMaybe.getMaybe().getItems()),
                () -> assertInstanceOf(LongList.class, dottedListKid.getListKid().getItems().get(0)),
                () -> assertEquals(List.of(Long.class), elementClasses(dottedListKid.getListKid().getItems().get(0))),
                () -> assertEquals(nestedListKid.getListKid().getItems(), dottedListKid.getListKid().getItems()),
                () -> assertThrows(NumberFormatException.class, () -> MongoDBBase.toEntity(new Document("kid.items", "x"), DottedOuter.class)));
    }

    // ---------------------------------------------------------------- endless wrapping through an Optional element type

    /**
     * A single value stored for a collection class whose element type comes round again inside an Optional is rejected with
     * IllegalArgumentException, as for {@code Children extends ArrayList<Children>} (the wrapping recursed until a
     * StackOverflowError: the walk through the element types ended at the Optional).
     */
    @Test
    public void singleValue_forACollectionClassRecurringThroughOptional_isRejected() {
        final IllegalArgumentException single = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("rec", 5), RecBean.class));

        assertAll(() -> assertTrue(single.getMessage().contains("without end"), single.getMessage()),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("rec", List.of(5)), RecBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("recs", List.of(5)), RecBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("maybe", 5), RecBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(5, Rec.class)),
                // guard: lists are read, through as many levels as are stored
                () -> assertEquals(1, MongoDBBase.toEntity(new Document("rec", List.of(List.of())), RecBean.class).getRec().size()),
                () -> assertInstanceOf(Rec.class, MongoDBBase.toEntity(new Document("rec", List.of(List.of())), RecBean.class).getRec().get(0).get()));
    }

    // ---------------------------------------------------------------- foreign documents read as a BSON value class

    /**
     * GeneralCodec reads the document earlier versions wrote for a BSON value class ({@code {value: 5}}), and rejects a
     * non-empty document holding none of the class's properties, as it does for a Code or Symbol (it read the sole field
     * whatever its name: {@code {x: 1}} as a BsonInt64 1).
     */
    @Test
    public void generalCodec_bsonValueClass_rejectsADocumentOfAnotherValue() {
        final IllegalArgumentException foreign = assertThrows(IllegalArgumentException.class,
                () -> decode(BsonInt64.class, new BsonDocument("x", new BsonInt32(1))));

        assertAll(() -> assertTrue(foreign.getMessage().contains("holds none of the BsonInt64 properties [value]"), foreign.getMessage()),
                () -> assertThrows(IllegalArgumentException.class, () -> decode(BsonString.class, new BsonDocument("x", new BsonString("a")))),
                () -> assertThrows(IllegalArgumentException.class, () -> decode(BsonBoolean.class, new BsonDocument("flag", BsonBoolean.TRUE))),
                () -> assertThrows(IllegalArgumentException.class, () -> decode(BsonInt64.class, new BsonDocument("_id", new BsonInt32(5)))),
                () -> assertEquals(new BsonInt64(5), decode(BsonInt64.class, new BsonDocument("value", new BsonInt64(5)))),
                () -> assertEquals(new BsonInt64(5), decode(BsonInt64.class, new BsonDocument("value", new BsonInt32(5)))),
                () -> assertEquals(new BsonString("a"), decode(BsonString.class, new BsonDocument("value", new BsonString("a")))),
                () -> assertEquals(BsonBoolean.TRUE, decode(BsonBoolean.class, new BsonDocument("value", BsonBoolean.TRUE))),
                () -> assertEquals(new BsonInt64(5), decode(BsonInt64.class, new BsonInt64(5))));
    }

    /** A property of such a class reads an embedded document by the same rule ({@code {x: 1}} silently became a BsonInt64 of 0). */
    @Test
    public void bsonValueProperty_rejectsAnEmbeddedDocumentOfAnotherValue() {
        assertAll(
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("number", new Document("x", 1)), BsonValueBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("text", new Document("x", 1)), BsonValueBean.class)),
                () -> assertEquals(new BsonInt64(5), MongoDBBase.toEntity(new Document("number", new Document("value", 5)), BsonValueBean.class).getNumber()),
                () -> assertEquals(new BsonString("a"), MongoDBBase.toEntity(new Document("text", new Document("value", "a")), BsonValueBean.class).getText()),
                () -> assertEquals(new BsonInt64(5), MongoDBBase.toEntity(new Document("number", 5), BsonValueBean.class).getNumber()));
    }

    // ---------------------------------------------------------------- TimeZone values

    /**
     * A TimeZone is a value, written as its id and read back (it was written as the document of its accessor pairs,
     * {@code {rawOffset, _id}}, which could not be read back: "Can't create instance for abstract class").
     */
    @Test
    public void timeZone_isWrittenAsItsId_andReadBack() {
        final ZoneBean bean = new ZoneBean();
        bean.setZone(TimeZone.getTimeZone("Europe/Paris"));
        bean.setZones(List.of(TimeZone.getTimeZone("Asia/Tokyo"), TimeZone.getTimeZone("GMT+05:30")));
        bean.setMaybe(Optional.of(TimeZone.getTimeZone("America/Chicago")));

        final BsonDocument written = encode(bean);
        final ZoneBean read = decode(ZoneBean.class, written);

        assertAll(() -> assertEquals(new BsonString("Europe/Paris"), written.get("zone")),
                () -> assertEquals(List.of(new BsonString("Asia/Tokyo"), new BsonString("GMT+05:30")), written.getArray("zones")),
                () -> assertEquals("Europe/Paris", read.getZone().getID()), () -> assertEquals(bean.getZone(), read.getZone()),
                () -> assertEquals(bean.getZones(), read.getZones()), () -> assertEquals("America/Chicago", read.getMaybe().get().getID()),
                () -> assertEquals("Asia/Tokyo", decode(TimeZone.class, new BsonString("Asia/Tokyo")).getID()));
    }

    /** Text and the documents earlier versions wrote are read as the zone the id names; anything that names no zone is rejected, never read as GMT. */
    @Test
    public void timeZone_textAndEarlierDocuments_areRead_andUnknownIdsRejected() {
        final Document currentForm = new Document("rawOffset", 3600000).append("_id", "Europe/Paris");
        final Document earlierForm = new Document("rawOffset", 3600000).append("ID", "Europe/Paris");

        assertAll(() -> assertEquals("Asia/Tokyo", MongoDBBase.toEntity(new Document("zone", "Asia/Tokyo"), ZoneBean.class).getZone().getID()),
                () -> assertEquals("Europe/Paris", MongoDBBase.toEntity(new Document("zone", currentForm), ZoneBean.class).getZone().getID()),
                () -> assertEquals("Europe/Paris", MongoDBBase.toEntity(new Document("zone", earlierForm), ZoneBean.class).getZone().getID()),
                () -> assertEquals(List.of(TimeZone.getTimeZone("UTC"), TimeZone.getTimeZone("Europe/Paris")),
                        MongoDBBase.toEntity(new Document("zones", List.of("UTC", currentForm)), ZoneBean.class).getZones()),
                () -> assertEquals("GMT+05:30", MongoDBBase.convertBsonValue("+05:30", TimeZone.class).getID()),
                () -> assertEquals("GMT", MongoDBBase.convertBsonValue("GMT", TimeZone.class).getID()),
                () -> assertEquals("Europe/Paris", MongoDBBase.convertBsonValue(earlierForm, TimeZone.class).getID()),
                () -> assertEquals("UTC", decode(TimeZone.class, new BsonDocument("rawOffset", new BsonInt32(0)).append("_id", new BsonString("UTC"))).getID()),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("zone", "Nowhere/Land"), ZoneBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("zone", ""), ZoneBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("zone", 5), ZoneBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("zone", new Document("x", 1)), ZoneBean.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("zone", new Document("rawOffset", 0).append("_id", "Nowhere/Land")), ZoneBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> decode(TimeZone.class, new BsonString("Nowhere/Land"))));
    }

    /** As a row type a TimeZone is a single value as well, read from the document's one field (as a bean it could not be created). */
    @Test
    public void timeZone_asRowType_isReadFromItsId() {
        final Dataset dataset = MongoDBBase.extractData(rows(new Document("tz", "UTC"), new Document("tz", "Europe/Paris")), TimeZone.class);

        assertAll(() -> assertEquals("Asia/Tokyo", MongoDBBase.readRow(new Document("tz", "Asia/Tokyo"), TimeZone.class).getID()),
                () -> assertEquals("Asia/Tokyo", MongoDBBase.readRow(new Document("_id", 1).append("tz", "Asia/Tokyo"), TimeZone.class).getID()),
                () -> assertEquals(List.of(TimeZone.getTimeZone("UTC"), TimeZone.getTimeZone("Europe/Paris")),
                        MongoDBBase.toList(iterable(rows(new Document("tz", "UTC"), new Document("tz", "Europe/Paris"))), TimeZone.class)),
                () -> assertEquals(List.of("tz"), dataset.columnNames()), () -> assertEquals(TimeZone.getTimeZone("UTC"), cell(dataset, 0)),
                () -> assertEquals(TimeZone.getTimeZone("Europe/Paris"), cell(dataset, 1)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(new Document("tz", "Nowhere/Land"), TimeZone.class)));
    }

    // ---------------------------------------------------------------- single-value row types in a Dataset

    /**
     * A single-value class that checkResultClass accepts (Holder, MutableBoolean, Triple, GregorianCalendar, ByteBuffer) is
     * read from the one field of each document into the column that field names, like a Binary row type, by every overload
     * and for Document and other Map rows alike (on abacus-common 8.3.5 each of these failed with "Unsupported row type"
     * after the rows had been fetched).
     */
    @Test
    public void extractData_singleValueBeanClass_fillsTheColumnOfTheDocumentsOneField() {
        for (final boolean documents : new boolean[] { true, false }) {
            final java.util.function.Function<Object, Object> row = value -> documents ? new Document("v", value) : new BasicDBObject("v", value);

            final Dataset holders = MongoDBBase.extractData(rows(row.apply("x"), row.apply(null), row.apply("y")), Holder.class);
            final Dataset flags = MongoDBBase.extractData(null, rows(row.apply(true), row.apply(null), row.apply(false)), MutableBoolean.class);
            final Dataset triples = MongoDBBase.extractData(rows(row.apply("[1, 2, 3]")), Triple.class);
            final Dataset calendars = MongoDBBase.extractData(rows(row.apply(new Date(0))), GregorianCalendar.class);
            final Dataset buffers = MongoDBBase.extractData(rows(row.apply(new Binary(new byte[] { 1, 2 }))), ByteBuffer.class);

            assertAll(String.valueOf(documents), () -> assertEquals(List.of("v"), holders.columnNames()), () -> assertEquals(3, holders.size()),
                    // a null value is a null cell, as for every single-value row type (not a Holder of null)
                    () -> assertEquals("x", ((Holder<?>) cell(holders, 0)).value()), () -> assertNull(cell(holders, 1)),
                    () -> assertEquals("y", ((Holder<?>) cell(holders, 2)).value()), () -> assertEquals(List.of("v"), flags.columnNames()),
                    () -> assertTrue(((MutableBoolean) cell(flags, 0)).value()), () -> assertNull(cell(flags, 1)),
                    () -> assertEquals(MutableBoolean.of(false), cell(flags, 2)), () -> assertEquals(List.of("v"), triples.columnNames()),
                    () -> assertEquals(Triple.of(1, 2, 3).toString(), cell(triples, 0).toString()), () -> assertInstanceOf(Triple.class, cell(triples, 0)),
                    () -> assertEquals(List.of("v"), calendars.columnNames()),
                    () -> assertEquals(0L, ((GregorianCalendar) cell(calendars, 0)).getTimeInMillis()), () -> assertEquals(List.of("v"), buffers.columnNames()),
                    () -> assertEquals(ByteBuffer.wrap(new byte[] { 1, 2 }), cell(buffers, 0)));
        }
    }

    /** The MongoIterable overloads read such a row type the same way; a null field of the first document does not hide the column. */
    @Test
    public void extractData_singleValueBeanClass_fromAMongoIterable() {
        final Dataset holders = MongoDBBase.extractData(iterable(rows(new Document("v", "x"), new Document("v", "y"))), Holder.class);
        final Dataset flags = MongoDBBase.extractData(null, iterable(rows(new Document("v", null), new Document("v", true))), MutableBoolean.class);
        final Dataset selected = MongoDBBase.extractData(List.of("v"), iterable(rows(new Document("_id", 1).append("v", "x").append("w", "y"))), Holder.class);

        assertAll(() -> assertEquals(List.of("v"), holders.columnNames()), () -> assertEquals("x", ((Holder<?>) cell(holders, 0)).value()),
                () -> assertEquals("y", ((Holder<?>) cell(holders, 1)).value()), () -> assertEquals(List.of("v"), flags.columnNames()),
                () -> assertNull(cell(flags, 0)), () -> assertEquals(MutableBoolean.of(true), cell(flags, 1)),
                () -> assertEquals(List.of("v"), selected.columnNames()), () -> assertEquals("x", ((Holder<?>) cell(selected, 0)).value()),
                // a row holding another field than the column's is rejected, never read as a missing field
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.extractData(iterable(rows(new Document("v", "x"), new Document("w", "y"))), Holder.class)));
    }

    /**
     * Like a Binary or BsonString row type, such a row type needs exactly one column: a document that carries its {@code _id}
     * next to the value field (an unprojected find) is rejected, with the same message for every such row type and for
     * Document and other Map rows; an {@code _id}-only document gives the column {@code _id}.
     */
    @Test
    public void extractData_singleValueRowType_needsExactlyOneColumn() {
        for (final Class<?> rowType : List.of(Holder.class, MutableBoolean.class, Triple.class, GregorianCalendar.class, Binary.class, BsonString.class)) {
            // a value the row type reads
            final Object value = rowType == MutableBoolean.class ? Boolean.TRUE
                    : rowType == Triple.class ? "[1, 2, 3]"
                            : rowType == GregorianCalendar.class ? new Date(0) : rowType == Binary.class ? new Binary(new byte[] { 1 }) : "x";
            final IllegalArgumentException document = assertThrows(IllegalArgumentException.class,
                    () -> MongoDBBase.extractData(rows(new Document("_id", 1).append("v", value)), rowType), rowType.getName());
            final IllegalArgumentException map = assertThrows(IllegalArgumentException.class,
                    () -> MongoDBBase.extractData(rows(new BasicDBObject("_id", 1).append("v", value)), rowType), rowType.getName());
            final IllegalArgumentException fromIterable = assertThrows(IllegalArgumentException.class,
                    () -> MongoDBBase.extractData(iterable(rows(new Document("_id", 1).append("v", value))), rowType), rowType.getName());

            assertAll(rowType.getName(), () -> assertTrue(document.getMessage().contains("a scalar row needs exactly one column"), document.getMessage()),
                    () -> assertTrue(document.getMessage().contains("[_id, v]"), document.getMessage()),
                    () -> assertTrue(map.getMessage().contains("a scalar row needs exactly one column"), map.getMessage()),
                    () -> assertTrue(fromIterable.getMessage().contains("a scalar row needs exactly one column"), fromIterable.getMessage()),
                    () -> assertThrows(IllegalArgumentException.class,
                            () -> MongoDBBase.extractData(rows(new Document("v", value).append("w", value)), rowType)),
                    // one selected column reads the value
                    () -> assertEquals(List.of("v"),
                            MongoDBBase.extractData(List.of("v"), rows(new Document("_id", 1).append("v", value)), rowType).columnNames()),
                    () -> assertInstanceOf(rowType, cell(MongoDBBase.extractData(List.of("v"), rows(new Document("_id", 1).append("v", value)), rowType), 0)));
        }

        final Dataset ids = MongoDBBase.extractData(rows(new Document("_id", "k")), Holder.class);

        assertAll(() -> assertEquals(List.of("_id"), ids.columnNames()), () -> assertEquals("k", ((Holder<?>) cell(ids, 0)).value()));
    }

    /**
     * Guard: rows that are themselves Holder instances are scalar rows, read against the selected column; without
     * selectPropNames they name no column and are rejected (abacus-common up to 8.3.4 read them as beans of their
     * {@code value} property).
     */
    @Test
    public void extractData_holderInstanceRows_areScalarRows() {
        final Dataset selected = MongoDBBase.extractData(List.of("v"), rows(Holder.of(1), Holder.of(2)), Holder.class);

        assertAll(() -> assertEquals(List.of("v"), selected.columnNames()), () -> assertEquals(1, ((Holder<?>) cell(selected, 0)).value()),
                () -> assertEquals(2, ((Holder<?>) cell(selected, 1)).value()),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(rows(Holder.of(1)), Holder.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(rows(Holder.of(1)), Object.class)));
    }

    /**
     * A row of an {@code @Entity} Map subclass is a map: its keys are the columns, for any target (abacus-common up to 8.3.4
     * read such a row as a bean of its Map accessors, the columns {@code keySet}, {@code values}, ...).
     */
    @Test
    public void extractData_entityMapSubclassRows_giveTheirKeysAsColumns() {
        final EntityMap first = new EntityMap();
        first.put("a", 1);
        first.put("b", "x");
        final EntityMap second = new EntityMap();
        second.put("a", 2);
        second.put("b", "y");

        for (final Dataset dataset : List.of(MongoDBBase.extractData(null, rows(first, second), Object.class), MongoDBBase.extractData(rows(first, second)),
                MongoDBBase.extractData(rows(first, second), EntityMap.class))) {
            assertAll(() -> assertEquals(List.of("a", "b"), dataset.columnNames()), () -> assertEquals(2, dataset.size()),
                    () -> assertEquals(List.of(1, 2), dataset.getColumn("a")), () -> assertEquals(List.of("x", "y"), dataset.getColumn("b")));
        }
    }

    /** {@code AtomicBoolean} is such a single-value row type as well: the rule (a bean class whose Type is no bean) decides, not a list of classes. */
    @Test
    public void extractData_atomicBoolean_isASingleValueRowTypeByTheSameRule() {
        final Dataset flags = MongoDBBase.extractData(iterable(rows(new Document("v", true), new Document("v", false))), AtomicBoolean.class);

        assertAll(() -> assertEquals(List.of("v"), flags.columnNames()), () -> assertTrue(((AtomicBoolean) cell(flags, 0)).get()),
                () -> assertFalse(((AtomicBoolean) cell(flags, 1)).get()),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(iterable(rows(new Document("v", 5))), AtomicInteger.class)));
    }

    // ---------------------------------------------------------------- dotted keys inside a parameterized bean's document

    public static class Node<T> {
        private T value;
        private Node<T> next;

        public T getValue() {
            return value;
        }

        public void setValue(final T value) {
            this.value = value;
        }

        public Node<T> getNext() {
            return next;
        }

        public void setNext(final Node<T> next) {
            this.next = next;
        }
    }

    public static class NodeHolder {
        private Node<Long> node;

        public Node<Long> getNode() {
            return node;
        }

        public void setNode(final Node<Long> node) {
            this.node = node;
        }
    }

    public static class GenHolder<T> {
        private Box<T> box;
        private T own;

        public Box<T> getBox() {
            return box;
        }

        public void setBox(final Box<T> box) {
            this.box = box;
        }

        public T getOwn() {
            return own;
        }

        public void setOwn(final T own) {
            this.own = own;
        }
    }

    public static class GenHolderHolder {
        private GenHolder<Long> g;

        public GenHolder<Long> getG() {
            return g;
        }

        public void setG(final GenHolder<Long> g) {
            this.g = g;
        }
    }

    /**
     * A dotted key inside the embedded document of a parameterized generic bean is converted by the bean's type arguments,
     * like the embedded document it stands for and like the same path from the outer bean (its path was resolved from the raw
     * class, which knows no type argument: the decoded Integer stayed in a {@code Node<Long>}).
     */
    @Test
    public void dottedKey_insideTheDocumentOfAParameterizedBean_isConvertedByItsTypeArguments() {
        final NodeHolder inner = MongoDBBase.toEntity(new Document("node", new Document("value", 5).append("next.value", 6)), NodeHolder.class);
        final NodeHolder nested = MongoDBBase.toEntity(new Document("node", new Document("value", 5).append("next", new Document("value", 6))),
                NodeHolder.class);
        final NodeHolder outer = MongoDBBase.toEntity(new Document("node.value", 5).append("node.next.value", 6), NodeHolder.class);
        final GenHolderHolder innerBox = MongoDBBase.toEntity(new Document("g", new Document("own", 5).append("box.value", 6).append("box.items", 7)),
                GenHolderHolder.class);
        final GenHolderHolder nestedBox = MongoDBBase
                .toEntity(new Document("g", new Document("own", 5).append("box", new Document("value", 6).append("items", 7))), GenHolderHolder.class);

        assertAll(() -> assertEquals(Long.class, ((Object) inner.getNode().getNext().getValue()).getClass()),
                () -> assertEquals(Long.class, ((Object) nested.getNode().getNext().getValue()).getClass()),
                () -> assertEquals(Long.class, ((Object) outer.getNode().getNext().getValue()).getClass()),
                () -> assertEquals(6L, ((Object) inner.getNode().getNext().getValue())), () -> assertEquals(5L, ((Object) inner.getNode().getValue())),
                () -> assertEquals(Long.class, ((Object) innerBox.getG().getBox().getValue()).getClass()),
                () -> assertEquals(List.of(Long.class), elementClasses(innerBox.getG().getBox().getItems())),
                () -> assertEquals(nestedBox.getG().getBox().getItems(), innerBox.getG().getBox().getItems()),
                () -> assertEquals((Object) nestedBox.getG().getBox().getValue(), (Object) innerBox.getG().getBox().getValue()),
                () -> assertEquals(Long.class, ((Object) innerBox.getG().getOwn()).getClass()));
    }

    // ---------------------------------------------------------------- TimeZone subclasses

    public static class SimpleZoneBean {
        private SimpleTimeZone zone;
        private List<SimpleTimeZone> zones;

        public SimpleTimeZone getZone() {
            return zone;
        }

        public void setZone(final SimpleTimeZone zone) {
            this.zone = zone;
        }

        public List<SimpleTimeZone> getZones() {
            return zones;
        }

        public void setZones(final List<SimpleTimeZone> zones) {
            this.zones = zones;
        }
    }

    /**
     * Only the id of a time zone is stored: a zone of any class is written as its id, and read back into a
     * {@code TimeZone}-typed target as the zone {@code TimeZone.getTimeZone} gives that id, whatever rules the written zone
     * had.
     */
    @Test
    public void timeZone_ofAnyClass_isWrittenAsItsId_andReadBackAsTheZoneOfThatId() {
        final ZoneBean bean = new ZoneBean();
        bean.setZone(new SimpleTimeZone(5 * 3600_000, "Europe/Paris"));
        final SimpleZoneBean simple = new SimpleZoneBean();
        simple.setZone(new SimpleTimeZone(3600_000, "Europe/Paris"));

        final BsonDocument written = encode(bean);
        final TimeZone read = decode(ZoneBean.class, written).getZone();

        assertAll(() -> assertEquals(new BsonString("Europe/Paris"), written.get("zone")),
                () -> assertEquals(new BsonString("Europe/Paris"), encode(simple).get("zone")), () -> assertEquals(TimeZone.getTimeZone("Europe/Paris"), read),
                () -> assertEquals(3600_000, read.getRawOffset()));
    }

    /**
     * A target declared as a TimeZone subclass that the zone of an id is not (SimpleTimeZone) is rejected with
     * IllegalArgumentException on every read path, and as a Dataset row type before the query is sent (a property failed with
     * the abacus ParsingException, a row type with UnsupportedOperationException after the rows were fetched).
     */
    @Test
    public void timeZoneSubclassTarget_isRejectedOnEveryReadPath() {
        final Document legacy = new Document("rawOffset", 3600000).append("_id", "Europe/Paris");
        final MongoIterable<?> untouched = mock(MongoIterable.class);
        final IllegalArgumentException property = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.toEntity(new Document("zone", "Europe/Paris"), SimpleZoneBean.class));

        assertAll(() -> assertTrue(property.getMessage().contains("only the id of a time zone is stored"), property.getMessage()),
                () -> assertTrue(property.getMessage().contains("java.util.SimpleTimeZone"), property.getMessage()),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("zone", legacy), SimpleZoneBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("zone", 5), SimpleZoneBean.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("zones", List.of("Europe/Paris")), SimpleZoneBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue("UTC", SimpleTimeZone.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(new Document("tz", "UTC"), SimpleTimeZone.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable(rows(new Document("tz", "UTC"))), SimpleTimeZone.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(rows(new Document("tz", "UTC")), SimpleTimeZone.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.extractData(List.of("tz"), rows(new Document("tz", "UTC")), SimpleTimeZone.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> decode(SimpleTimeZone.class, new BsonString("UTC"))),
                // as a Dataset row type: before the cursor is opened
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(untouched, SimpleTimeZone.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.checkResultClass(SimpleTimeZone.class)),
                () -> verifyNoInteractions(untouched),
                // guards: TimeZone itself is accepted, and a SimpleTimeZone instance already in the document is kept
                () -> MongoDBBase.checkResultClass(TimeZone.class), () -> assertEquals(3600_000,
                        MongoDBBase.toEntity(new Document("zone", new SimpleTimeZone(3600_000, "X")), SimpleZoneBean.class).getZone().getRawOffset()));
    }

    // ---------------------------------------------------------------- numbers read into date-time targets

    public static class DateTimeBean {
        private Calendar calendar;
        private GregorianCalendar gregorian;
        private LocalDate day;
        private LocalDateTime dateTime;
        private ZonedDateTime zoned;
        private OffsetDateTime offset;
        private Optional<LocalDate> maybe;
        private List<Calendar> calendars;
        private Long count;

        public Calendar getCalendar() {
            return calendar;
        }

        public void setCalendar(final Calendar calendar) {
            this.calendar = calendar;
        }

        public GregorianCalendar getGregorian() {
            return gregorian;
        }

        public void setGregorian(final GregorianCalendar gregorian) {
            this.gregorian = gregorian;
        }

        public LocalDate getDay() {
            return day;
        }

        public void setDay(final LocalDate day) {
            this.day = day;
        }

        public LocalDateTime getDateTime() {
            return dateTime;
        }

        public void setDateTime(final LocalDateTime dateTime) {
            this.dateTime = dateTime;
        }

        public ZonedDateTime getZoned() {
            return zoned;
        }

        public void setZoned(final ZonedDateTime zoned) {
            this.zoned = zoned;
        }

        public OffsetDateTime getOffset() {
            return offset;
        }

        public void setOffset(final OffsetDateTime offset) {
            this.offset = offset;
        }

        public Optional<LocalDate> getMaybe() {
            return maybe;
        }

        public void setMaybe(final Optional<LocalDate> maybe) {
            this.maybe = maybe;
        }

        public List<Calendar> getCalendars() {
            return calendars;
        }

        public void setCalendars(final List<Calendar> calendars) {
            this.calendars = calendars;
        }

        public Long getCount() {
            return count;
        }

        public void setCount(final Long count) {
            this.count = count;
        }
    }

    /** Runs {@code body} with a default time zone west of UTC, so a default-zone conversion is visible. */
    private static void inLosAngeles(final Runnable body) {
        final TimeZone saved = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("America/Los_Angeles"));

        try {
            body.run();
        } finally {
            TimeZone.setDefault(saved);
        }
    }

    /**
     * A number read into a Calendar, LocalDate, LocalDateTime, LocalTime, ZonedDateTime or OffsetDateTime target is the instant
     * of its epoch milliseconds in UTC, exactly as the BSON date of that instant is read (it was read in the JVM's default time
     * zone: another zone, and for the local classes another day or time, than the same instant stored as a date).
     */
    @Test
    public void number_readIntoADateTimeTarget_isReadInUtcLikeABsonDate() {
        final long millis = 365L * 86_400_000L; // 1971-01-01T00:00:00Z, which is 1970-12-31T16:00 in Los Angeles
        final Instant instant = Instant.ofEpochMilli(millis);

        inLosAngeles(() -> {
            for (final Object stored : new Object[] { millis, new Date(millis) }) {
                final String form = stored.getClass().getSimpleName();
                final DateTimeBean bean = MongoDBBase.toEntity(new Document("calendar", stored).append("gregorian", stored)
                        .append("day", stored)
                        .append("dateTime", stored)
                        .append("zoned", stored)
                        .append("offset", stored)
                        .append("maybe", stored)
                        .append("calendars", List.of(stored))
                        .append("count", 7), DateTimeBean.class);
                final GregorianCalendar single = MongoDBBase.convertBsonValue(stored, GregorianCalendar.class);
                final GregorianCalendar row = MongoDBBase.readRow(new Document("_id", stored), GregorianCalendar.class);

                assertAll(form, () -> assertEquals("UTC", bean.getCalendar().getTimeZone().getID()),
                        () -> assertEquals(millis, bean.getCalendar().getTimeInMillis()), () -> assertEquals("UTC", bean.getGregorian().getTimeZone().getID()),
                        () -> assertEquals(millis, bean.getGregorian().getTimeInMillis()), () -> assertEquals(LocalDate.of(1971, 1, 1), bean.getDay()),
                        () -> assertEquals(LocalDateTime.of(1971, 1, 1, 0, 0), bean.getDateTime()),
                        () -> assertEquals(instant.atZone(ZoneOffset.UTC), bean.getZoned()),
                        () -> assertEquals(instant.atOffset(ZoneOffset.UTC), bean.getOffset()),
                        () -> assertEquals(Optional.of(LocalDate.of(1971, 1, 1)), bean.getMaybe()),
                        () -> assertEquals("UTC", bean.getCalendars().get(0).getTimeZone().getID()),
                        () -> assertEquals(millis, bean.getCalendars().get(0).getTimeInMillis()), () -> assertEquals(7L, bean.getCount()),
                        () -> assertEquals("UTC", single.getTimeZone().getID()), () -> assertEquals(millis, single.getTimeInMillis()),
                        () -> assertEquals("UTC", row.getTimeZone().getID()), () -> assertEquals(millis, row.getTimeInMillis()),
                        () -> assertEquals(LocalTime.MIDNIGHT, MongoDBBase.convertBsonValue(stored, LocalTime.class)),
                        () -> assertEquals(LocalDate.of(1971, 1, 1), MongoDBBase.convertBsonValue(stored, LocalDate.class)),
                        () -> assertEquals(instant.atZone(ZoneOffset.UTC), MongoDBBase.convertBsonValue(stored, ZonedDateTime.class)));
            }

            // an int32 and a fraction are the same milliseconds N.convert reads them as; a number is still no OffsetTime
            assertAll(() -> assertEquals(1000L, MongoDBBase.convertBsonValue(1000, Calendar.class).getTimeInMillis()),
                    () -> assertEquals("UTC", MongoDBBase.convertBsonValue(1000, Calendar.class).getTimeZone().getID()),
                    () -> assertEquals(Instant.ofEpochMilli(1).atOffset(ZoneOffset.UTC), MongoDBBase.convertBsonValue(1.5d, OffsetDateTime.class)),
                    () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(millis, OffsetTime.class)));
        });
    }

    // ---------------------------------------------------------------- XMLGregorianCalendar targets

    /** 1971-01-01T00:00:00.123Z, which is 1970-12-31T16:00:00.123-08:00 in Los Angeles. */
    private static final long XML_MILLIS = 365L * 86_400_000L + 123;

    /**
     * A bean whose only date-time properties are of {@code XMLGregorianCalendar} (also inside an {@code Optional}): they alone
     * decide that a number stored for one of its properties is inspected.
     */
    public static class XmlCalendarBean {
        private XMLGregorianCalendar at;
        private List<XMLGregorianCalendar> ats;
        private Optional<XMLGregorianCalendar> maybe;
        private Box<XMLGregorianCalendar> box;
        private Long count;

        public XMLGregorianCalendar getAt() {
            return at;
        }

        public void setAt(final XMLGregorianCalendar at) {
            this.at = at;
        }

        public List<XMLGregorianCalendar> getAts() {
            return ats;
        }

        public void setAts(final List<XMLGregorianCalendar> ats) {
            this.ats = ats;
        }

        public Optional<XMLGregorianCalendar> getMaybe() {
            return maybe;
        }

        public void setMaybe(final Optional<XMLGregorianCalendar> maybe) {
            this.maybe = maybe;
        }

        public Box<XMLGregorianCalendar> getBox() {
            return box;
        }

        public void setBox(final Box<XMLGregorianCalendar> box) {
            this.box = box;
        }

        public Long getCount() {
            return count;
        }

        public void setCount(final Long count) {
            this.count = count;
        }
    }

    public record XmlCalendarRecord(XMLGregorianCalendar at, List<XMLGregorianCalendar> ats) {
    }

    /** Asserts that {@code actual} is the {@code XMLGregorianCalendar} of {@link #XML_MILLIS}: that instant, the UTC zone, the milliseconds as its fraction. */
    private static void assertUtcXmlCalendar(final Object actual) {
        final XMLGregorianCalendar calendar = assertInstanceOf(XMLGregorianCalendar.class, actual);

        assertAll(() -> assertEquals("1971-01-01T00:00:00.123Z", calendar.toXMLFormat()), () -> assertEquals(0, calendar.getTimezone()),
                () -> assertEquals(XML_MILLIS, calendar.toGregorianCalendar().getTimeInMillis()));
    }

    /**
     * A BSON date, and a number (as its epoch milliseconds), read into an {@code XMLGregorianCalendar} is that instant in UTC,
     * as it is for a {@code Calendar}, whatever the JVM's default time zone: as a property, a {@code List} element, the
     * {@code T} of an {@code Optional}, the type argument of a generic bean, a record component, a single value, and a
     * single-value, {@code _id} or array row. (abacus-common 8.3.5 gives it the JVM's default zone, -08:00 here, and a date in
     * a {@code List}, an {@code Optional} or a generic bean, a number in a {@code List}, was kept as decoded.) Text is not
     * affected: the library's text conversion keeps the zone the text states and reads the digits of epoch milliseconds in
     * the default zone.
     */
    @Test
    public void xmlGregorianCalendar_fromADateOrANumber_isReadInUtc() {
        inLosAngeles(() -> {
            // both stored forms are checked, whichever fails
            assertAll(Stream.of(new Date(XML_MILLIS), XML_MILLIS).map(stored -> (Executable) () -> {
                final String form = stored.getClass().getSimpleName();
                final XmlCalendarBean bean = MongoDBBase.toEntity(new Document("at", stored).append("ats", List.of(stored))
                        .append("maybe", stored)
                        .append("box", new Document("value", stored).append("items", List.of(stored)))
                        .append("count", 7), XmlCalendarBean.class);
                final XmlCalendarRecord record = MongoDBBase.toEntity(new Document("at", stored).append("ats", List.of(stored)), XmlCalendarRecord.class);

                assertAll(form, () -> assertUtcXmlCalendar(bean.getAt()), () -> assertUtcXmlCalendar(((List<?>) bean.getAts()).get(0)),
                        () -> assertUtcXmlCalendar(((Optional<?>) bean.getMaybe()).orElseThrow()),
                        () -> assertUtcXmlCalendar(((Box<?>) bean.getBox()).getValue()), () -> assertUtcXmlCalendar(((Box<?>) bean.getBox()).getItems().get(0)),
                        () -> assertEquals(7L, bean.getCount()), () -> assertUtcXmlCalendar(record.at()),
                        () -> assertUtcXmlCalendar(((List<?>) record.ats()).get(0)),
                        () -> assertUtcXmlCalendar(MongoDBBase.convertBsonValue(stored, XMLGregorianCalendar.class)),
                        () -> assertUtcXmlCalendar(MongoDBBase.readRow(new Document("_id", OID).append("at", stored), XMLGregorianCalendar.class)),
                        () -> assertUtcXmlCalendar(MongoDBBase.readRow(new Document("_id", stored), XMLGregorianCalendar.class)),
                        () -> assertUtcXmlCalendar(MongoDBBase.readRow(new Document("at", stored), XMLGregorianCalendar[].class)[0]));
            }));

            assertAll(
                    () -> assertEquals("1971-01-01T09:00:00.123+09:00",
                            MongoDBBase.convertBsonValue("1971-01-01T09:00:00.123+09:00", XMLGregorianCalendar.class).toXMLFormat()),
                    () -> assertEquals(-8 * 60, MongoDBBase.convertBsonValue(String.valueOf(XML_MILLIS), XMLGregorianCalendar.class).getTimezone()),
                    () -> assertEquals(XML_MILLIS,
                            MongoDBBase.convertBsonValue(String.valueOf(XML_MILLIS), XMLGregorianCalendar.class).toGregorianCalendar().getTimeInMillis()));
        });
    }

    // ---------------------------------------------------------------- elements of the abstract date-time classes

    public static class CalendarElementsBean {
        private Calendar plain;
        private List<Calendar> calendars;
        private Map<String, XMLGregorianCalendar> byKey;
        private List<List<XMLGregorianCalendar>> nested;
        private Optional<Calendar> maybe;
        private Box<XMLGregorianCalendar> box;

        public Calendar getPlain() {
            return plain;
        }

        public void setPlain(final Calendar plain) {
            this.plain = plain;
        }

        public List<Calendar> getCalendars() {
            return calendars;
        }

        public void setCalendars(final List<Calendar> calendars) {
            this.calendars = calendars;
        }

        public Map<String, XMLGregorianCalendar> getByKey() {
            return byKey;
        }

        public void setByKey(final Map<String, XMLGregorianCalendar> byKey) {
            this.byKey = byKey;
        }

        public List<List<XMLGregorianCalendar>> getNested() {
            return nested;
        }

        public void setNested(final List<List<XMLGregorianCalendar>> nested) {
            this.nested = nested;
        }

        public Optional<Calendar> getMaybe() {
            return maybe;
        }

        public void setMaybe(final Optional<Calendar> maybe) {
            this.maybe = maybe;
        }

        public Box<XMLGregorianCalendar> getBox() {
            return box;
        }

        public void setBox(final Box<XMLGregorianCalendar> box) {
            this.box = box;
        }
    }

    public record CalendarElementsRecord(List<Calendar> calendars, Optional<XMLGregorianCalendar> maybe) {
    }

    /** Asserts that {@code actual} is a Calendar of the instant {@link #XML_MILLIS} in the zone GMT+09:00. */
    private static void assertTokyoCalendar(final Object actual) {
        final Calendar calendar = assertInstanceOf(Calendar.class, actual);

        assertAll(() -> assertEquals(XML_MILLIS, calendar.getTimeInMillis()), () -> assertEquals("GMT+09:00", calendar.getTimeZone().getID()));
    }

    /** Asserts that {@code actual} is the XMLGregorianCalendar of the text {@code 1971-01-01T09:00:00.123+09:00}. */
    private static void assertTokyoXmlCalendar(final Object actual) {
        assertEquals("1971-01-01T09:00:00.123+09:00", assertInstanceOf(XMLGregorianCalendar.class, actual).toXMLFormat());
    }

    /**
     * Text stored as an element of a Calendar or XMLGregorianCalendar (abstract classes) in a List, a Map, a nested List, an
     * Optional, a generic bean's type argument or a record component is converted exactly as the same text of a plain
     * property is, and a value that cannot be converted is rejected with an IllegalArgumentException, as for the property (the
     * text, a boolean or a document was kept as decoded inside the typed container).
     */
    @Test
    public void abstractDateTimeElements_areConvertedOrRejectedLikeAPlainProperty() {
        final String text = "1971-01-01T09:00:00.123+09:00";

        inLosAngeles(() -> {
            final CalendarElementsBean bean = MongoDBBase.toEntity(new Document("plain", text).append("calendars", List.of(text))
                    .append("byKey", new Document("k", text))
                    .append("nested", List.of(List.of(text)))
                    .append("maybe", text)
                    .append("box", new Document("value", text).append("items", List.of(text))), CalendarElementsBean.class);
            final CalendarElementsRecord record = MongoDBBase.toEntity(new Document("calendars", List.of(text)).append("maybe", text),
                    CalendarElementsRecord.class);

            assertAll(() -> assertTokyoCalendar(bean.getPlain()), () -> assertTokyoCalendar(((List<?>) bean.getCalendars()).get(0)),
                    () -> assertTokyoXmlCalendar(((Map<?, ?>) bean.getByKey()).get("k")),
                    () -> assertTokyoXmlCalendar(((List<?>) bean.getNested().get(0)).get(0)),
                    () -> assertTokyoCalendar(((Optional<?>) bean.getMaybe()).orElseThrow()), () -> assertTokyoXmlCalendar(((Box<?>) bean.getBox()).getValue()),
                    () -> assertTokyoXmlCalendar(((Box<?>) bean.getBox()).getItems().get(0)), () -> assertTokyoCalendar(((List<?>) record.calendars()).get(0)),
                    () -> assertTokyoXmlCalendar(((Optional<?>) record.maybe()).orElseThrow()),
                    // empty text is null, as for the plain property
                    () -> assertNull(MongoDBBase.toEntity(new Document("calendars", List.of("")), CalendarElementsBean.class).getCalendars().get(0)),
                    () -> assertNull(MongoDBBase.toEntity(new Document("plain", ""), CalendarElementsBean.class).getPlain()));

            for (final Object invalid : new Object[] { "abc", true, new Document("x", 1) }) {
                assertAll(String.valueOf(invalid),
                        () -> assertThrows(IllegalArgumentException.class,
                                () -> MongoDBBase.toEntity(new Document("calendars", List.of(invalid)), CalendarElementsBean.class)),
                        () -> assertThrows(IllegalArgumentException.class,
                                () -> MongoDBBase.toEntity(new Document("byKey", new Document("k", invalid)), CalendarElementsBean.class)),
                        () -> assertThrows(IllegalArgumentException.class,
                                () -> MongoDBBase.toEntity(new Document("box", new Document("value", invalid)), CalendarElementsBean.class)),
                        () -> assertThrows(IllegalArgumentException.class,
                                () -> MongoDBBase.toEntity(new Document("maybe", invalid), CalendarElementsRecord.class)));
            }

            // guard: the plain property rejects the same values
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("plain", "abc"), CalendarElementsBean.class));
        });
    }

    // ---------------------------------------------------------------- a single date or number for a date-time list property

    public static class DateTimeListBean {
        private List<LocalDate> days;
        private Calendar[] calendars;
        private List<XMLGregorianCalendar> xmlCalendars;
        private Optional<List<ZonedDateTime>> maybeZoned;
        private List<List<LocalDateTime>> nested;
        private List<String> names;
        private List<Long> counts;
        private Object[] objects;

        public List<LocalDate> getDays() {
            return days;
        }

        public void setDays(final List<LocalDate> days) {
            this.days = days;
        }

        public Calendar[] getCalendars() {
            return calendars;
        }

        public void setCalendars(final Calendar[] calendars) {
            this.calendars = calendars;
        }

        public List<XMLGregorianCalendar> getXmlCalendars() {
            return xmlCalendars;
        }

        public void setXmlCalendars(final List<XMLGregorianCalendar> xmlCalendars) {
            this.xmlCalendars = xmlCalendars;
        }

        public Optional<List<ZonedDateTime>> getMaybeZoned() {
            return maybeZoned;
        }

        public void setMaybeZoned(final Optional<List<ZonedDateTime>> maybeZoned) {
            this.maybeZoned = maybeZoned;
        }

        public List<List<LocalDateTime>> getNested() {
            return nested;
        }

        public void setNested(final List<List<LocalDateTime>> nested) {
            this.nested = nested;
        }

        public List<String> getNames() {
            return names;
        }

        public void setNames(final List<String> names) {
            this.names = names;
        }

        public List<Long> getCounts() {
            return counts;
        }

        public void setCounts(final List<Long> counts) {
            this.counts = counts;
        }

        public Object[] getObjects() {
            return objects;
        }

        public void setObjects(final Object[] objects) {
            this.objects = objects;
        }
    }

    public static class DateTimeListHolder {
        private DateTimeListBean inner;

        public DateTimeListBean getInner() {
            return inner;
        }

        public void setInner(final DateTimeListBean inner) {
            this.inner = inner;
        }
    }

    /**
     * A single BSON date or number stored for a collection or array property of a date-time class is wrapped and read as its
     * element, in UTC (a date failed with a ParsingException, a number was read in the JVM's default time zone); also through
     * an Optional, a nested list, a dotted key and as a single value requested as an array. The JSON array text earlier
     * versions wrote for an array is still read as that array (single text follows the rule of
     * {@link #singleText_forADateTimeCollection_isReadAlikeInEveryPosition()}), and ordinary properties are read as before.
     */
    @Test
    public void singleDateOrNumber_forADateTimeListProperty_isWrappedAsItsElement() {
        final LocalDate day = LocalDate.of(1971, 1, 1);
        final Instant instant = Instant.ofEpochMilli(XML_MILLIS);

        inLosAngeles(() -> {
            assertAll(Stream.of(new Date(XML_MILLIS), XML_MILLIS).map(stored -> (Executable) () -> {
                final DateTimeListBean bean = MongoDBBase.toEntity(new Document("days", stored).append("calendars", stored)
                        .append("xmlCalendars", stored)
                        .append("maybeZoned", stored)
                        .append("nested", stored), DateTimeListBean.class);

                assertAll(stored.getClass().getSimpleName(), () -> assertEquals(List.of(day), bean.getDays()),
                        () -> assertEquals(1, bean.getCalendars().length), () -> assertEquals(XML_MILLIS, bean.getCalendars()[0].getTimeInMillis()),
                        () -> assertEquals("UTC", bean.getCalendars()[0].getTimeZone().getID()),
                        () -> assertUtcXmlCalendar(((List<?>) bean.getXmlCalendars()).get(0)),
                        () -> assertEquals(Optional.of(List.of(instant.atZone(ZoneOffset.UTC))), bean.getMaybeZoned()),
                        () -> assertEquals(List.of(List.of(LocalDateTime.of(1971, 1, 1, 0, 0, 0, 123_000_000))), bean.getNested()),
                        () -> assertEquals(List.of(day),
                                MongoDBBase.toEntity(new Document("inner.days", stored), DateTimeListHolder.class).getInner().getDays()),
                        () -> assertArrayEquals(new LocalDate[] { day }, MongoDBBase.convertBsonValue(stored, LocalDate[].class)));
            }));

            // the JSON array text earlier versions wrote for an array is still read as that array
            assertAll(() -> assertEquals(List.of(day), MongoDBBase.toEntity(new Document("days", "[\"1971-01-01\"]"), DateTimeListBean.class).getDays()),
                    () -> assertArrayEquals(new LocalDate[] { day }, MongoDBBase.convertBsonValue("[\"1971-01-01\"]", LocalDate[].class)),
                    // guards: ordinary properties are read as before
                    () -> assertEquals(List.of(String.valueOf(XML_MILLIS)),
                            MongoDBBase.toEntity(new Document("names", XML_MILLIS), DateTimeListBean.class).getNames()),
                    () -> assertEquals(List.of(7L), MongoDBBase.toEntity(new Document("counts", 7), DateTimeListBean.class).getCounts()),
                    () -> assertArrayEquals(new Object[] { new Date(XML_MILLIS) },
                            MongoDBBase.toEntity(new Document("objects", new Date(XML_MILLIS)), DateTimeListBean.class).getObjects()));
        });
    }

    // ---------------------------------------------------------------- a dotted key inside the document of a parameterized bean

    public static class IdBean {
        private Long id;
        private List<Long> nums;

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }

        public List<Long> getNums() {
            return nums;
        }

        public void setNums(final List<Long> nums) {
            this.nums = nums;
        }
    }

    public static class InnerBoxHolder {
        private Box<IdBean> ibox;

        public Box<IdBean> getIbox() {
            return ibox;
        }

        public void setIbox(final Box<IdBean> ibox) {
            this.ibox = ibox;
        }
    }

    /** What reading {@code doc} as an InnerBoxHolder gives: the id and nums of its {@code ibox.value}, or the exception's class. */
    private static String outcome(final Document doc) {
        try {
            final Box<?> box = MongoDBBase.toEntity(doc, InnerBoxHolder.class).getIbox();
            final Object value = box == null ? null : box.getValue();

            return value == null ? "no value" : "id=" + ((IdBean) value).getId() + " nums=" + ((IdBean) value).getNums();
        } catch (final RuntimeException e) {
            return e.getClass().getName();
        }
    }

    /**
     * A dotted key inside the embedded document of a parameterized bean whose path goes through a property typed by a type
     * variable ({@code {ibox: {"value.id": 7}}} for a {@code Box<IdBean>}) is read exactly as the same key from the outer
     * document ({@code "ibox.value.id"}) and the embedded document {@code {value: {id: 7}}} are (it was silently dropped:
     * the raw class's path stops at the {@code Object} value).
     */
    @Test
    public void dottedKey_insideTheDocumentOfAParameterizedBean_throughATypeVariable_isReadAsTheOuterKey() {
        for (final Object stored : new Object[] { 7, "7", 1.5d, new Date(1000), "abc", "" }) {
            final String outer = outcome(new Document("ibox.value.id", stored));

            assertAll(String.valueOf(stored), () -> assertEquals(outer, outcome(new Document("ibox", new Document("value.id", stored)))),
                    () -> assertEquals(outer, outcome(new Document("ibox", new Document("value", new Document("id", stored))))),
                    () -> assertEquals(outcome(new Document("ibox.value.nums", stored)), outcome(new Document("ibox", new Document("value.nums", stored)))));
        }

        assertAll(() -> assertEquals("id=7 nums=null", outcome(new Document("ibox", new Document("value.id", 7)))),
                () -> assertEquals("id=7 nums=[1]", outcome(new Document("ibox", new Document("value.id", 7).append("value.nums", List.of(1))))),
                () -> assertEquals("id=7 nums=[1]",
                        outcome(new Document("ibox", new Document("value", new Document("nums", List.of(1))).append("value.id", 7)))));
    }

    // ---------------------------------------------------------------- a single value for an inner class of a parameterized type

    public static class Enclosing<T> {
        public class Rows extends ArrayList<T> {
        }

        /** An inner bean class: a list of it loses no element type. */
        public class Cell {
            private T value;

            public T getValue() {
                return value;
            }

            public void setValue(final T value) {
                this.value = value;
            }
        }
    }

    public static class RowsBean {
        private Enclosing<Long>.Rows longs;
        private Enclosing<LocalDate>.Rows days;
        private List<Enclosing<Long>.Rows> nested;
        private Optional<Enclosing<Long>.Rows> maybe;

        public Enclosing<Long>.Rows getLongs() {
            return longs;
        }

        public void setLongs(final Enclosing<Long>.Rows longs) {
            this.longs = longs;
        }

        public Enclosing<LocalDate>.Rows getDays() {
            return days;
        }

        public void setDays(final Enclosing<LocalDate>.Rows days) {
            this.days = days;
        }

        public List<Enclosing<Long>.Rows> getNested() {
            return nested;
        }

        public void setNested(final List<Enclosing<Long>.Rows> nested) {
            this.nested = nested;
        }

        public Optional<Enclosing<Long>.Rows> getMaybe() {
            return maybe;
        }

        public void setMaybe(final Optional<Enclosing<Long>.Rows> maybe) {
            this.maybe = maybe;
        }
    }

    /**
     * A single value stored for a property of an inner class of a parameterized type ({@code Enclosing<Long>.Rows}, also in a
     * List or an Optional) is wrapped and converted by the enclosing type's arguments, as a list stored for it is (it was
     * wrapped unconverted: an Integer among the Longs, a Date among the LocalDates).
     */
    @Test
    public void singleValue_forAnInnerClassOfAParameterizedType_isConvertedByTheEnclosingTypeArguments() {
        inLosAngeles(() -> {
            final RowsBean bean = MongoDBBase.toEntity(new Document("longs", 5).append("days", new Date(XML_MILLIS)).append("nested", 5).append("maybe", 5),
                    RowsBean.class);

            assertAll(() -> assertEquals(List.of(5L), new ArrayList<>(bean.getLongs())), () -> assertInstanceOf(Enclosing.Rows.class, bean.getLongs()),
                    () -> assertEquals(List.of(LocalDate.of(1971, 1, 1)), new ArrayList<>(bean.getDays())),
                    () -> assertEquals(List.of(List.of(5L)), List.of(new ArrayList<>(bean.getNested().get(0)))),
                    () -> assertEquals(List.of(5L), new ArrayList<>(bean.getMaybe().orElseThrow())),
                    // the same as a list stored for it, and a value the element type rejects is rejected
                    () -> assertEquals(List.of(5L), new ArrayList<>(MongoDBBase.toEntity(new Document("longs", List.of(5)), RowsBean.class).getLongs())),
                    () -> assertThrows(NumberFormatException.class, () -> MongoDBBase.toEntity(new Document("longs", "x"), RowsBean.class)));
        });
    }

    // ---------------------------------------------------------------- wrapper contents and Number elements

    public static class WrapperBean {
        private Holder<Calendar> calendar;
        private Holder<LocalDate> day;
        private Holder<XMLGregorianCalendar> xml;
        private Holder<OffsetTime> time;
        private List<Holder<Long>> counts;
        private List<Number> numbers;
        private Optional<Number> maybeNumber;

        public Holder<Calendar> getCalendar() {
            return calendar;
        }

        public void setCalendar(final Holder<Calendar> calendar) {
            this.calendar = calendar;
        }

        public Holder<LocalDate> getDay() {
            return day;
        }

        public void setDay(final Holder<LocalDate> day) {
            this.day = day;
        }

        public Holder<XMLGregorianCalendar> getXml() {
            return xml;
        }

        public void setXml(final Holder<XMLGregorianCalendar> xml) {
            this.xml = xml;
        }

        public Holder<OffsetTime> getTime() {
            return time;
        }

        public void setTime(final Holder<OffsetTime> time) {
            this.time = time;
        }

        public List<Holder<Long>> getCounts() {
            return counts;
        }

        public void setCounts(final List<Holder<Long>> counts) {
            this.counts = counts;
        }

        public List<Number> getNumbers() {
            return numbers;
        }

        public void setNumbers(final List<Number> numbers) {
            this.numbers = numbers;
        }

        public Optional<Number> getMaybeNumber() {
            return maybeNumber;
        }

        public void setMaybeNumber(final Optional<Number> maybeNumber) {
            this.maybeNumber = maybeNumber;
        }
    }

    public record WrapperRecord(Holder<Calendar> calendar) {
    }

    /**
     * The content of a Holder is read as a plain property of its type: a BSON date or a number of a Holder<Calendar>,
     * Holder<LocalDate> or Holder<XMLGregorianCalendar> in UTC (it was read in the JVM's default zone), the text of a
     * Holder<OffsetTime> parsed or rejected (the Holder held the String), and the elements of a List<Holder<Long>> converted
     * (the Holders held the decoded Integer). A value that is no number in a List<Number> or Optional<Number> is rejected as
     * for a Number property (it was kept).
     */
    @Test
    public void wrapperContents_areReadLikeAPlainPropertyOfTheirType() {
        inLosAngeles(() -> {
            assertAll(Stream.of(new Date(XML_MILLIS), XML_MILLIS).map(stored -> (Executable) () -> {
                final WrapperBean bean = MongoDBBase.toEntity(new Document("calendar", stored).append("day", stored).append("xml", stored), WrapperBean.class);
                final Object recordCalendar = ((Holder<?>) MongoDBBase.toEntity(new Document("calendar", stored), WrapperRecord.class).calendar()).value();

                assertAll(stored.getClass().getSimpleName(),
                        () -> assertEquals(XML_MILLIS, assertInstanceOf(Calendar.class, ((Holder<?>) bean.getCalendar()).value()).getTimeInMillis()),
                        () -> assertEquals("UTC", ((Calendar) ((Holder<?>) bean.getCalendar()).value()).getTimeZone().getID()),
                        () -> assertEquals(LocalDate.of(1971, 1, 1), ((Holder<?>) bean.getDay()).value()),
                        () -> assertUtcXmlCalendar(((Holder<?>) bean.getXml()).value()),
                        () -> assertEquals("UTC", assertInstanceOf(Calendar.class, recordCalendar).getTimeZone().getID()));
            }));

            assertAll(
                    () -> assertEquals(OffsetTime.parse("09:00+09:00"),
                            ((Holder<?>) MongoDBBase.toEntity(new Document("time", "09:00+09:00"), WrapperBean.class).getTime()).value()),
                    () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("time", 5L), WrapperBean.class)),
                    () -> assertEquals(5L,
                            ((Holder<?>) ((List<?>) MongoDBBase.toEntity(new Document("counts", List.of(5)), WrapperBean.class).getCounts()).get(0)).value()),
                    // rejected as a Number property rejects it: with IllegalArgumentException
                    () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("numbers", List.of(true)), WrapperBean.class)),
                    () -> assertThrows(IllegalArgumentException.class,
                            () -> MongoDBBase.toEntity(new Document("maybeNumber", new Date(1000)), WrapperBean.class)),
                    // guard: a number and its text still read
                    () -> assertEquals(List.of(5, 7), MongoDBBase.toEntity(new Document("numbers", List.of(5, "7")), WrapperBean.class).getNumbers()));
        });
    }

    // ---------------------------------------------------------------- single text for a date-time collection in every position

    public static class DateTimeTextBean {
        private List<Calendar> calendars;
        private Box<Calendar> calendarBox;
        private Box<List<LocalDate>> dayListBox;
        private Optional<List<ZonedDateTime>> zoned;
        private List<Date> dates;

        public List<Calendar> getCalendars() {
            return calendars;
        }

        public void setCalendars(final List<Calendar> calendars) {
            this.calendars = calendars;
        }

        public Box<Calendar> getCalendarBox() {
            return calendarBox;
        }

        public void setCalendarBox(final Box<Calendar> calendarBox) {
            this.calendarBox = calendarBox;
        }

        public Box<List<LocalDate>> getDayListBox() {
            return dayListBox;
        }

        public void setDayListBox(final Box<List<LocalDate>> dayListBox) {
            this.dayListBox = dayListBox;
        }

        public Optional<List<ZonedDateTime>> getZoned() {
            return zoned;
        }

        public void setZoned(final Optional<List<ZonedDateTime>> zoned) {
            this.zoned = zoned;
        }

        public List<Date> getDates() {
            return dates;
        }

        public void setDates(final List<Date> dates) {
            this.dates = dates;
        }
    }

    public record DayListRecord(List<LocalDate> days, List<Calendar> calendars) {
    }

    /** Asserts that {@code actual} is a list or array of one Calendar of the instant 1971-01-01T00:00:00Z in UTC. */
    private static void assertOneUtcCalendar(final Object actual) {
        final List<?> list = actual instanceof final Object[] array ? Arrays.asList(array) : assertInstanceOf(List.class, actual);
        final Calendar calendar = assertInstanceOf(Calendar.class, list.get(0));

        assertAll(() -> assertEquals(1, list.size()), () -> assertEquals(365L * 86_400_000L, calendar.getTimeInMillis()),
                () -> assertEquals("UTC", calendar.getTimeZone().getID()));
    }

    /**
     * Single text stored where a collection or array of a date-time class is declared is read by one rule in every position
     * (the bean property, a type argument, a record component, an Optional, a single value requested as an array): JSON
     * array text earlier versions wrote ({@code ["1971-01-01"]}) is that array, blank text is null, and any other text is
     * the one element read by its class's text rule ({@code "1971-01-01T00:00:00Z"}; the bean property failed on it with a
     * ParsingException, as a type argument and a record component failed on the JSON text), or rejected as that element is
     * ({@code "abc"}); bare digits the element rule rejects but the regular conversion reads ({@code "7"} of a
     * {@code List<Date>}) read as before.
     */
    @Test
    public void singleText_forADateTimeCollection_isReadAlikeInEveryPosition() {
        final String json = "[\"1971-01-01\"]";
        final String iso = "1971-01-01T00:00:00Z";
        final LocalDate day = LocalDate.of(1971, 1, 1);

        inLosAngeles(() -> {
            final Calendar direct = MongoDBBase.toEntity(new Document("calendars", json), DateTimeTextBean.class).getCalendars().get(0);
            final Object typeArgument = ((Box<?>) MongoDBBase.toEntity(new Document("calendarBox", new Document("items", json)), DateTimeTextBean.class)
                    .getCalendarBox()).getItems().get(0);

            assertAll(() -> assertEquals(direct.getTimeInMillis(), assertInstanceOf(Calendar.class, typeArgument).getTimeInMillis()),
                    () -> assertEquals(direct.getTimeZone().getID(), ((Calendar) typeArgument).getTimeZone().getID()),
                    () -> assertEquals(List.of(day),
                            ((Box<?>) MongoDBBase.toEntity(new Document("dayListBox", new Document("value", json)), DateTimeTextBean.class).getDayListBox())
                                    .getValue()),
                    () -> assertEquals(List.of(day), MongoDBBase.toEntity(new Document("days", json), DayListRecord.class).days()),
                    () -> assertNull(MongoDBBase.toEntity(new Document("days", ""), DayListRecord.class).days()),
                    () -> assertNull(
                            ((Box<?>) MongoDBBase.toEntity(new Document("calendarBox", new Document("items", "")), DateTimeTextBean.class).getCalendarBox())
                                    .getItems()),
                    () -> assertNull(MongoDBBase.toEntity(new Document("calendars", ""), DateTimeTextBean.class).getCalendars()),
                    // bare ISO text: the one element, in every position
                    () -> assertOneUtcCalendar(MongoDBBase.toEntity(new Document("calendars", iso), DateTimeTextBean.class).getCalendars()),
                    () -> assertOneUtcCalendar(
                            ((Box<?>) MongoDBBase.toEntity(new Document("calendarBox", new Document("items", iso)), DateTimeTextBean.class).getCalendarBox())
                                    .getItems()),
                    () -> assertOneUtcCalendar(MongoDBBase.toEntity(new Document("calendars", iso), DayListRecord.class).calendars()),
                    () -> assertOneUtcCalendar(MongoDBBase.convertBsonValue(iso, Calendar[].class)),
                    () -> assertEquals(Optional.of(List.of(ZonedDateTime.parse(iso))),
                            MongoDBBase.toEntity(new Document("zoned", iso), DateTimeTextBean.class).getZoned()),
                    // other text is rejected as its element is
                    () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("calendars", "abc"), DateTimeTextBean.class)),
                    () -> assertThrows(IllegalArgumentException.class,
                            () -> MongoDBBase.toEntity(new Document("calendarBox", new Document("items", "abc")), DateTimeTextBean.class)),
                    // guard: bare digits the regular conversion reads still read
                    () -> assertEquals(List.of(new Date(7)), MongoDBBase.toEntity(new Document("dates", "7"), DateTimeTextBean.class).getDates()));
        });
    }

    // ---------------------------------------------------------------- a TimeZone subclass target, whatever the value

    /**
     * A target declared as a TimeZone subclass no stored id is read as (SimpleTimeZone) is rejected with an
     * IllegalArgumentException whatever the value (a boolean, a date, an ObjectId or a list failed with a ParsingException or
     * an UnsupportedOperationException); a null value reads null.
     */
    @Test
    public void timeZoneSubclassTarget_isRejectedForEveryValue() {
        for (final Object stored : new Object[] { true, new Date(1000), OID, List.of("UTC") }) {
            assertAll(String.valueOf(stored),
                    () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("zone", stored), SimpleZoneBean.class)),
                    () -> assertThrows(IllegalArgumentException.class,
                            () -> MongoDBBase.toEntity(new Document("zones", List.of(stored)), SimpleZoneBean.class)),
                    () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(stored, SimpleTimeZone.class)),
                    () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(new Document("tz", stored), SimpleTimeZone.class)));
        }

        assertAll(() -> assertNull(MongoDBBase.toEntity(new Document("zone", null), SimpleZoneBean.class).getZone()),
                () -> assertNull(MongoDBBase.convertBsonValue(null, SimpleTimeZone.class)));
    }

    // ---------------------------------------------------------------- a Holder exactly as its Optional twin

    public static class HRecList extends ArrayList<Holder<HRecList>> {
    }

    public static class HMutualA extends ArrayList<Holder<HMutualB>> {
    }

    public static class HMutualB extends ArrayList<HMutualA> {
    }

    public static class HRecBean {
        private HRecList rec;
        private HMutualA mutual;

        public HRecList getRec() {
            return rec;
        }

        public void setRec(final HRecList rec) {
            this.rec = rec;
        }

        public HMutualA getMutual() {
            return mutual;
        }

        public void setMutual(final HMutualA mutual) {
            this.mutual = mutual;
        }
    }

    public record HRecRecord(HRecList rec) {
    }

    /**
     * A single value stored for a collection class whose element type comes round again inside a Holder (directly, or through
     * another class) is rejected with IllegalArgumentException, as its Optional twin is (the wrapping recursed until a
     * StackOverflowError).
     */
    @Test
    public void singleValue_forACollectionClassRecurringThroughHolder_isRejected() {
        final IllegalArgumentException single = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(5, HRecList.class));

        assertAll(() -> assertTrue(single.getMessage().contains("without end"), single.getMessage()),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(new Document("v", 5), HRecList.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("rec", 5), HRecBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("rec", List.of(5)), HRecBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("rec", 5), HRecRecord.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("mutual", 5), HRecBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(5, HMutualA.class)),
                // the Optional twin, and a guard: lists are read, through as many levels as are stored
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(5, Rec.class)), () -> assertInstanceOf(HRecList.class,
                        ((Holder<?>) MongoDBBase.toEntity(new Document("rec", List.of(List.of())), HRecBean.class).getRec().get(0)).value()));
    }

    public static class WrapperTwinBean {
        private Holder<LongList> holderLongs;
        private Optional<LongList> optionalLongs;
        private List<Holder<LongList>> holderLongsList;
        private List<Optional<LongList>> optionalLongsList;
        private Holder<List<LongList>> holderListOfLongs;
        private Optional<List<LongList>> optionalListOfLongs;
        private Holder<Enclosing<Long>.Rows> holderRows;
        private Optional<Enclosing<Long>.Rows> optionalRows;
        private List<Holder<LocalDate>> holderDays;
        private List<Optional<LocalDate>> optionalDays;

        public Holder<LongList> getHolderLongs() {
            return holderLongs;
        }

        public void setHolderLongs(final Holder<LongList> holderLongs) {
            this.holderLongs = holderLongs;
        }

        public Optional<LongList> getOptionalLongs() {
            return optionalLongs;
        }

        public void setOptionalLongs(final Optional<LongList> optionalLongs) {
            this.optionalLongs = optionalLongs;
        }

        public List<Holder<LongList>> getHolderLongsList() {
            return holderLongsList;
        }

        public void setHolderLongsList(final List<Holder<LongList>> holderLongsList) {
            this.holderLongsList = holderLongsList;
        }

        public List<Optional<LongList>> getOptionalLongsList() {
            return optionalLongsList;
        }

        public void setOptionalLongsList(final List<Optional<LongList>> optionalLongsList) {
            this.optionalLongsList = optionalLongsList;
        }

        public Holder<List<LongList>> getHolderListOfLongs() {
            return holderListOfLongs;
        }

        public void setHolderListOfLongs(final Holder<List<LongList>> holderListOfLongs) {
            this.holderListOfLongs = holderListOfLongs;
        }

        public Optional<List<LongList>> getOptionalListOfLongs() {
            return optionalListOfLongs;
        }

        public void setOptionalListOfLongs(final Optional<List<LongList>> optionalListOfLongs) {
            this.optionalListOfLongs = optionalListOfLongs;
        }

        public Holder<Enclosing<Long>.Rows> getHolderRows() {
            return holderRows;
        }

        public void setHolderRows(final Holder<Enclosing<Long>.Rows> holderRows) {
            this.holderRows = holderRows;
        }

        public Optional<Enclosing<Long>.Rows> getOptionalRows() {
            return optionalRows;
        }

        public void setOptionalRows(final Optional<Enclosing<Long>.Rows> optionalRows) {
            this.optionalRows = optionalRows;
        }

        public List<Holder<LocalDate>> getHolderDays() {
            return holderDays;
        }

        public void setHolderDays(final List<Holder<LocalDate>> holderDays) {
            this.holderDays = holderDays;
        }

        public List<Optional<LocalDate>> getOptionalDays() {
            return optionalDays;
        }

        public void setOptionalDays(final List<Optional<LocalDate>> optionalDays) {
            this.optionalDays = optionalDays;
        }
    }

    /** What reading {@code value} as the property {@code name} of a WrapperTwinBean gives, as text (a Holder shown as its Optional twin). */
    private static String twinOutcome(final String name, final Object value) {
        try {
            final Object read = WrapperTwinBean.class.getMethod("get" + Character.toUpperCase(name.charAt(0)) + name.substring(1))
                    .invoke(MongoDBBase.toEntity(new Document(name, value), WrapperTwinBean.class));

            return describeWrapped(read);
        } catch (final java.lang.reflect.InvocationTargetException e) {
            return e.getCause().getClass().getName();
        } catch (final RuntimeException e) {
            return e.getClass().getName();
        } catch (final ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    private static String describeWrapped(final Object value) {
        if (value instanceof final Holder<?> holder) {
            return "wrapped(" + describeWrapped(holder.value()) + ")";
        } else if (value instanceof final Optional<?> optional) {
            return "wrapped(" + describeWrapped(optional.orElse(null)) + ")";
        } else if (value instanceof final Collection<?> collection) {
            final StringBuilder sb = new StringBuilder("[");

            for (final Object element : collection) {
                sb.append(describeWrapped(element)).append(',');
            }

            return sb.append(']').toString();
        }

        return value == null ? "null" : value.getClass().getSimpleName() + ":" + value;
    }

    /**
     * A Holder property, element or content is read exactly as its Optional twin, also where a single value is wrapped: a
     * Holder<LongList> of 5 holds [5L] and rejects "x" (it held [Integer 5] and kept "x"), a List<Holder<LongList>>, a
     * Holder<List<LongList>> and a Holder<Enclosing<Long>.Rows> likewise, and a single date or number of a
     * List<Holder<LocalDate>> is its one element in UTC (a number was read in the JVM's default time zone, a date failed).
     */
    @Test
    public void holder_isReadExactlyAsItsOptionalTwin() {
        final String[][] twins = { { "holderLongs", "optionalLongs" }, { "holderLongsList", "optionalLongsList" },
                { "holderListOfLongs", "optionalListOfLongs" }, { "holderRows", "optionalRows" }, { "holderDays", "optionalDays" } };

        inLosAngeles(() -> {
            for (final Object stored : new Object[] { 5, "x", List.of(5), new Date(XML_MILLIS), 7L, List.of(7L) }) {
                for (final String[] twin : twins) {
                    assertEquals(twinOutcome(twin[1], stored), twinOutcome(twin[0], stored), twin[0] + " <- " + stored);
                }
            }

            assertAll(() -> assertEquals("wrapped([Long:5,])", twinOutcome("holderLongs", 5)),
                    () -> assertEquals(NumberFormatException.class.getName(), twinOutcome("holderLongs", "x")),
                    () -> assertEquals("wrapped([Long:5,])", twinOutcome("holderRows", 5)),
                    () -> assertEquals("[wrapped(LocalDate:1971-01-01),]", twinOutcome("holderDays", new Date(XML_MILLIS))),
                    () -> assertEquals("[wrapped(LocalDate:1970-01-01),]", twinOutcome("holderDays", 7L)));
        });
    }

    // ---------------------------------------------------------------- a list of an inner bean class of a parameterized type

    public static class CellBean {
        private List<Enclosing<Long>.Cell> cells;
        private List<IdBean> beans;

        public List<Enclosing<Long>.Cell> getCells() {
            return cells;
        }

        public void setCells(final List<Enclosing<Long>.Cell> cells) {
            this.cells = cells;
        }

        public List<IdBean> getBeans() {
            return beans;
        }

        public void setBeans(final List<IdBean> beans) {
            this.beans = beans;
        }
    }

    /**
     * A list of an inner bean class of a parameterized type ({@code List<Enclosing<Long>.Cell>}) loses no element type, so a
     * single value stored for it keeps the regular conversion, as for a list of an ordinary bean (empty text is null; it was
     * wrapped as {@code [null]}).
     */
    @Test
    public void listOfAnInnerBeanClass_keepsTheRegularConversionOfASingleValue() {
        assertAll(() -> assertNull(MongoDBBase.toEntity(new Document("beans", ""), CellBean.class).getBeans()),
                () -> assertNull(MongoDBBase.toEntity(new Document("cells", ""), CellBean.class).getCells()));
    }
}
