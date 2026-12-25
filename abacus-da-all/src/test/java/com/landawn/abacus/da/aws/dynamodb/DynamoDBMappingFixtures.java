/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.aws.dynamodb;

import static org.junit.jupiter.api.Assertions.assertAll;

import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

import com.amazonaws.services.dynamodbv2.model.AttributeValue;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.annotation.Table;

import software.amazon.awssdk.core.SdkBytes;

/**
 * Shared non-test fixture types and cross-SDK test helpers used by SDK v1 and SDK v2 DynamoDB unit tests.
 */
public final class DynamoDBMappingFixtures {

    private DynamoDBMappingFixtures() {
    }

    // ---- Cross-SDK test harness ----

    /** A native BS attribute wrapper for cross-SDK test inputs. */
    public record BinarySet(List<ByteBuffer> values) {
    }

    public enum Sdk {
        V1, V2;

        public <T> T read(final Map<String, ?> item, final Class<T> targetClass) {
            if (this == V1) {
                return DynamoDBExecutor.toEntity(legacyItem(item), targetClass);
            }
            return com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(v2Item(item), targetClass);
        }

        /** Returns the bytes of the binary attribute that toItem writes for the bean's property, or null if it is not binary. */
        public byte[] writtenBinary(final Object bean, final String property) {
            if (this == V1) {
                final ByteBuffer binary = DynamoDBExecutor.toItem(bean).get(property).getB();
                return binary == null ? null : bytes(binary);
            }
            final SdkBytes binary = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(bean).get(property).b();
            return binary == null ? null : binary.asByteArray();
        }

        public <T> T roundTrip(final T bean, final Class<T> targetClass) {
            if (this == V1) {
                return DynamoDBExecutor.toEntity(DynamoDBExecutor.toItem(bean), targetClass);
            }
            return com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(bean),
                    targetClass);
        }

        public static Map<String, AttributeValue> legacyItem(final Map<String, ?> item) {
            final Map<String, AttributeValue> result = new LinkedHashMap<>();
            item.forEach((key, value) -> result.put(key, legacyValue(value)));
            return result;
        }

        public static AttributeValue legacyValue(final Object value) {
            if (value == null) {
                return new AttributeValue().withNULL(true);
            } else if (value instanceof final Map<?, ?> map) {
                @SuppressWarnings("unchecked")
                final Map<String, ?> attributes = (Map<String, ?>) map;
                return new AttributeValue().withM(legacyItem(attributes));
            } else if (value instanceof final List<?> list) {
                return new AttributeValue().withL(list.stream().map(Sdk::legacyValue).toList());
            } else if (value instanceof final BinarySet set) {
                return new AttributeValue().withBS(set.values());
            } else if (value instanceof final Boolean bool) {
                return new AttributeValue().withBOOL(bool);
            } else if (value instanceof final Number number) {
                return new AttributeValue().withN(number.toString());
            } else if (value instanceof final ByteBuffer buffer) {
                return new AttributeValue().withB(buffer);
            }
            return new AttributeValue().withS((String) value);
        }

        public static Map<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue> v2Item(final Map<String, ?> item) {
            final Map<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue> result = new LinkedHashMap<>();
            item.forEach((key, value) -> result.put(key, v2Value(value)));
            return result;
        }

        public static software.amazon.awssdk.services.dynamodb.model.AttributeValue v2Value(final Object value) {
            if (value == null) {
                return software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromNul(true);
            } else if (value instanceof final Map<?, ?> map) {
                @SuppressWarnings("unchecked")
                final Map<String, ?> attributes = (Map<String, ?>) map;
                return software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromM(v2Item(attributes));
            } else if (value instanceof final List<?> list) {
                return software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromL(list.stream().map(Sdk::v2Value).toList());
            } else if (value instanceof final BinarySet set) {
                return software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromBs(set.values().stream().map(SdkBytes::fromByteBuffer).toList());
            } else if (value instanceof final Boolean bool) {
                return software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromBool(bool);
            } else if (value instanceof final Number number) {
                return software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromN(number.toString());
            } else if (value instanceof final ByteBuffer buffer) {
                return software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromB(SdkBytes.fromByteBuffer(buffer));
            }
            return software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS((String) value);
        }
    }

    public static void forEachSdk(final Consumer<Sdk> action) {
        assertAll("both DynamoDB SDKs", Arrays.stream(Sdk.values()).map(sdk -> () -> assertAll(sdk.name(), () -> action.accept(sdk))));
    }

    public static Map<String, Object> nullableMap(final String... keys) {
        final Map<String, Object> result = new LinkedHashMap<>();
        for (final String key : keys) {
            result.put(key, null);
        }
        return result;
    }

    public static ByteBuffer buffer(final int... values) {
        final byte[] result = new byte[values.length];
        for (int i = 0; i < values.length; i++) {
            result[i] = (byte) values[i];
        }
        return ByteBuffer.wrap(result);
    }

    public static byte[] bytes(final Object binary) {
        if (binary instanceof final byte[] array) {
            return array;
        }
        final ByteBuffer buffer = ((ByteBuffer) binary).duplicate();
        final byte[] result = new byte[buffer.remaining()];
        buffer.get(result);
        return result;
    }

    // ---- Shared decoder / inherited container fixtures ----

    /**
     * {@code straße} occupies the column key, and its JSON tags are a fixed name, so {@code STRASSE} is only in the
     * column-to-property map.
     */
    public static class SharpFoldAlias {
        @JsonXmlField(name = "fixed")
        private String straße;

        @Column("straße")
        private String code;

        public String getStraße() {
            return straße;
        }

        public void setStraße(final String straße) {
            this.straße = straße;
        }

        public String getCode() {
            return code;
        }

        public void setCode(final String code) {
            this.code = code;
        }
    }

    public static class Amounts extends ArrayList<Number> {
        private static final long serialVersionUID = 1L;
    }

    public static class Labels extends LinkedHashMap<Long, String> {
        private static final long serialVersionUID = 1L;
    }

    @SuppressWarnings("rawtypes")
    public static final class RawEnumMapBean {
        private EnumMap values;

        public EnumMap getValues() {
            return values;
        }

        public void setValues(final EnumMap value) {
            values = value;
        }
    }

    // ---- Immutable-bean helper getters, raw wrappers, and Map-subclass entity fixtures ----

    /** A record with helper getters: both are bean properties of the record, neither is a component. */
    public record Rec(String id, int n) {
        public String getLabel() {
            return id + "#" + n;
        }

        public LocalDate getWhen() {
            return LocalDate.of(2020, 1, 2);
        }
    }

    /** Immutable @Entity built through the constructor over its field-backed properties; getWhen() is computed. */
    @Entity
    public static final class Imm {
        private final String id;
        private final int n;

        public Imm(final String id, final int n) {
            this.id = id;
            this.n = n;
        }

        public String getId() {
            return id;
        }

        public int getN() {
            return n;
        }

        public LocalDate getWhen() {
            return LocalDate.of(2020, 1, 2);
        }
    }

    /** Immutable bean built through its builder, which has no setter for {@code when}. */
    public static final class Built {
        private final String id;
        private final LocalDate when;

        private Built(final String id) {
            this.id = id;
            this.when = LocalDate.of(2020, 1, 2);
        }

        public String getId() {
            return id;
        }

        public LocalDate getWhen() {
            return when;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private String id;

            public Builder id(final String id) {
                this.id = id;
                return this;
            }

            public Built build() {
                return new Built(id);
            }
        }
    }

    public static class DateInfo {
        private LocalDate day;

        public LocalDate getDay() {
            return day;
        }

        public void setDay(final LocalDate day) {
            this.day = day;
        }
    }

    /** A record whose helper getter returns a bean: a dotted attribute can name a path through it. */
    public record RecWithBeanHelper(String id) {
        public DateInfo getInfo() {
            return new DateInfo();
        }
    }

    /** A mutable bean holding records directly (M), in a list (L) and in a map (M of M). */
    public static class Box {
        private Rec rec;
        private List<Rec> recs;
        private Map<String, Rec> recMap;
        private Imm imm;

        public Rec getRec() {
            return rec;
        }

        public void setRec(final Rec rec) {
            this.rec = rec;
        }

        public List<Rec> getRecs() {
            return recs;
        }

        public void setRecs(final List<Rec> recs) {
            this.recs = recs;
        }

        public Map<String, Rec> getRecMap() {
            return recMap;
        }

        public void setRecMap(final Map<String, Rec> recMap) {
            this.recMap = recMap;
        }

        public Imm getImm() {
            return imm;
        }

        public void setImm(final Imm imm) {
            this.imm = imm;
        }
    }

    /**
     * A mutable @Entity whose getter-only property (no field of that name: read-only) returns the instance it holds: a dotted
     * path is written into that instance.
     */
    @Entity
    public static class LiveHolder {
        private String id;
        private final DateInfo held = new DateInfo();

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public DateInfo getInfo() {
            return held;
        }
    }

    public static class Doc {
        @Id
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

    /** A subclass of the mapped class that is a Map and no @Entity: not a bean class, written from its entries. */
    public static class MapDoc extends Doc implements Map<String, Object> {
        private final Map<String, Object> entries = new LinkedHashMap<>();

        @Override
        public int size() {
            return entries.size();
        }

        @Override
        public boolean isEmpty() {
            return entries.isEmpty();
        }

        @Override
        public boolean containsKey(final Object key) {
            return entries.containsKey(key);
        }

        @Override
        public boolean containsValue(final Object value) {
            return entries.containsValue(value);
        }

        @Override
        public Object get(final Object key) {
            return entries.get(key);
        }

        @Override
        public Object put(final String key, final Object value) {
            return entries.put(key, value);
        }

        @Override
        public Object remove(final Object key) {
            return entries.remove(key);
        }

        @Override
        public void putAll(final Map<? extends String, ?> other) {
            entries.putAll(other);
        }

        @Override
        public void clear() {
            entries.clear();
        }

        @Override
        public Set<String> keySet() {
            return entries.keySet();
        }

        @Override
        public Collection<Object> values() {
            return entries.values();
        }

        @Override
        public Set<Map.Entry<String, Object>> entrySet() {
            return entries.entrySet();
        }
    }

    /**
     * An @Entity Map subclass of the mapped class: a bean class to abacus-common, but written Map-first (from its entries). Its
     * bean property {@code other} maps to the key attribute name; it is never written, so it must not refuse the instance.
     */
    @Entity
    public static class EntityMapDoc extends MapDoc {
        @Column("id")
        private String other = "not-the-key";

        public String getOther() {
            return other;
        }

        public void setOther(final String other) {
            this.other = other;
        }
    }

    /** A bean subclass whose extra property maps to the key attribute name: still refused. */
    public static class AliasDoc extends Doc {
        @Column("id")
        private String other = "not-the-key";

        public String getOther() {
            return other;
        }

        public void setOther(final String other) {
            this.other = other;
        }
    }

    // ---- Null read-only dotted-path & collection-path fixtures ----

    public static class PathInfo {
        private String a;
        private Integer n;

        public String getA() {
            return a;
        }

        public void setA(final String a) {
            this.a = a;
        }

        public Integer getN() {
            return n;
        }

        public void setN(final Integer n) {
            this.n = n;
        }
    }

    /** Mutable {@code @Entity}: {@code getInfo()} is a read-only (computed, getter-only) property that returns null. */
    @Entity
    public static class NullHolder {
        private String id;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public PathInfo getInfo() {
            return null;
        }
    }

    public static class Outer {
        private NullHolder child;

        public NullHolder getChild() {
            return child;
        }

        public void setChild(final NullHolder child) {
            this.child = child;
        }
    }

    public static class ItemBox {
        private List<PathInfo> items;

        public List<PathInfo> getItems() {
            return items;
        }

        public void setItems(final List<PathInfo> items) {
            this.items = items;
        }
    }

    /** {@code getRoBox()} is a read-only (computed) property that returns null. */
    @Entity
    public static class Mid {
        private String s;

        public String getS() {
            return s;
        }

        public void setS(final String s) {
            this.s = s;
        }

        public ItemBox getRoBox() {
            return null;
        }
    }

    @Entity
    public static class CollHolder {
        private String id;
        private ItemBox box;
        private Mid m2;
        private List<Mid> mids;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public ItemBox getBox() {
            return box;
        }

        public void setBox(final ItemBox box) {
            this.box = box;
        }

        public Mid getM2() {
            return m2;
        }

        public void setM2(final Mid m2) {
            this.m2 = m2;
        }

        public List<Mid> getMids() {
            return mids;
        }

        public void setMids(final List<Mid> mids) {
            this.mids = mids;
        }

        public List<PathInfo> getRoListNull() {
            return null;
        }

        public ItemBox getRoBoxNull() {
            return null;
        }
    }

    public static class CollWrap {
        private CollHolder h;

        public CollHolder getH() {
            return h;
        }

        public void setH(final CollHolder h) {
            this.h = h;
        }
    }

    /** Built through its builder: a path through {@code box} (whose builder has no getters) reaches a collection. */
    @Entity
    public static final class BuiltBox {
        private final String id;
        private final ItemBox box;
        private final List<PathInfo> items;

        private BuiltBox(final String id, final ItemBox box, final List<PathInfo> items) {
            this.id = id;
            this.box = box;
            this.items = items;
        }

        public String getId() {
            return id;
        }

        public ItemBox getBox() {
            return box;
        }

        public List<PathInfo> getItems() {
            return items;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private String id;
            private ItemBox box;
            private List<PathInfo> items;

            public Builder id(final String id) {
                this.id = id;
                return this;
            }

            public Builder box(final ItemBox box) {
                this.box = box;
                return this;
            }

            public Builder items(final List<PathInfo> items) {
                this.items = items;
                return this;
            }

            public BuiltBox build() {
                return new BuiltBox(id, box, items);
            }
        }
    }

    // ---- Readable and unreadable entity classes ----

    @Entity
    public static class Setters {
        @Id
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

    @Entity
    public static final class PrivateNoArgsSetters {
        @Id
        private String id;
        private String name;

        private PrivateNoArgsSetters() {
        }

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

    @Entity
    public static class PublicFields {
        @Id
        public String id;
        public String name;
    }

    @Entity
    public record IdRecord(@Id String id, String name) {
    }

    @Entity
    public static final class BuiltDoc {
        @Id
        private final String id;
        private final String name;

        private BuiltDoc(final String id, final String name) {
            this.id = id;
            this.name = name;
        }

        public String getId() {
            return id;
        }

        public String getName() {
            return name;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private String id;
            private String name;

            public Builder id(final String id) {
                this.id = id;
                return this;
            }

            public Builder name(final String name) {
                this.name = name;
                return this;
            }

            public BuiltDoc build() {
                return new BuiltDoc(id, name);
            }
        }
    }

    /** Getters only, built through the constructor taking all its properties. */
    @Entity
    public static final class AllArgs {
        @Id
        private final String id;
        private final String name;

        public AllArgs(final String id, final String name) {
            this.id = id;
            this.name = name;
        }

        public String getId() {
            return id;
        }

        public String getName() {
            return name;
        }
    }

    /** Getters only with a computed getter, built through the constructor taking its field-backed properties. */
    @Entity
    public static final class FieldArgs {
        @Id
        private final String id;
        private final String name;

        public FieldArgs(final String id, final String name) {
            this.id = id;
            this.name = name;
        }

        public String getId() {
            return id;
        }

        public String getName() {
            return name;
        }

        public String getLabel() {
            return id + "#" + name;
        }
    }

    /** Setters but no no-args constructor: immutable to abacus-common, built through the constructor taking all its properties. */
    @Entity
    public static final class SettersAllArgsOnly {
        @Id
        private String id;
        private String name;

        public SettersAllArgsOnly(final String id, final String name) {
            this.id = id;
            this.name = name;
        }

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

    /** Getters only with both a no-args constructor and the constructor taking all its properties (the latter is used). */
    @Entity
    public static final class GettersBothConstructors {
        @Id
        private String id;
        private String name;

        public GettersBothConstructors() {
        }

        public GettersBothConstructors(final String id, final String name) {
            this.id = id;
            this.name = name;
        }

        public String getId() {
            return id;
        }

        public String getName() {
            return name;
        }
    }

    /** Abstract: no item can be read into it, but it is not checked (its mapper writes instances of its subclasses). */
    @Entity
    public abstract static class AbstractDoc {
        @Id
        private String id;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }
    }

    /** The JPA-style entity: getters only, a protected no-args constructor and a constructor that does not match its properties. */
    @Entity
    @Table(name = "J")
    public static class JpaStyle {
        @Id
        private String id;
        private String name;

        protected JpaStyle() {
        }

        public JpaStyle(final String id, final String name, final int version) {
            this.id = id;
            this.name = name;
        }

        public String getId() {
            return id;
        }

        public String getName() {
            return name;
        }
    }

    @Entity
    public static class GettersOnlyNoArgs {
        @Id
        private String id;
        private String name;

        public String getId() {
            return id;
        }

        public String getName() {
            return name;
        }
    }

    /** Setters, but no no-args constructor and only a constructor taking some of its properties. */
    @Entity
    public static final class SettersPartialConstructor {
        @Id
        private String id;
        private String name;

        public SettersPartialConstructor(final String id) {
            this.id = id;
        }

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

    /** Setters, but its no-args constructor throws: immutable to abacus-common, and without a constructor over its properties. */
    @Entity
    public static class NoArgsThrows {
        @Id
        private String id;
        private String name;

        public NoArgsThrows() {
            throw new IllegalStateException("not here");
        }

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

    /** Classes an item is read into; each one's mapper reads. */
    public static final List<Class<?>> READABLE = List.of(Setters.class, PrivateNoArgsSetters.class, PublicFields.class, IdRecord.class, BuiltDoc.class,
            AllArgs.class, FieldArgs.class, SettersAllArgsOnly.class, GettersBothConstructors.class);

    /** Concrete classes no item can be read into; each one's mapper is created, and its reads are refused. */
    public static final List<Class<?>> UNREADABLE = List.of(JpaStyle.class, GettersOnlyNoArgs.class, SettersPartialConstructor.class, NoArgsThrows.class);

    /** The id of the entity read back, through its getter, public field or record accessor. */
    public static Object idOf(final Object entity) {
        if (entity instanceof final PublicFields fields) {
            return fields.id;
        } else if (entity instanceof final IdRecord rec) {
            return rec.id();
        }

        try {
            return entity.getClass().getMethod("getId").invoke(entity);
        } catch (final ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    /** The name of the entity read back, through its getter, public field or record accessor. */
    public static Object nameOf(final Object entity) {
        if (entity instanceof final PublicFields fields) {
            return fields.name;
        } else if (entity instanceof final IdRecord rec) {
            return rec.name();
        }

        try {
            return entity.getClass().getMethod("getName").invoke(entity);
        } catch (final ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }
}
