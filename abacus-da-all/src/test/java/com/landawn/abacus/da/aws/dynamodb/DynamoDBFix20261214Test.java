package com.landawn.abacus.da.aws.dynamodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.amazonaws.services.dynamodbv2.AmazonDynamoDBClient;
import com.amazonaws.services.dynamodbv2.model.AttributeValue;
import com.amazonaws.services.dynamodbv2.model.BatchGetItemRequest;
import com.amazonaws.services.dynamodbv2.model.BatchWriteItemResult;
import com.amazonaws.services.dynamodbv2.model.Condition;
import com.amazonaws.services.dynamodbv2.model.GetItemRequest;
import com.amazonaws.services.dynamodbv2.model.GetItemResult;
import com.amazonaws.services.dynamodbv2.model.PutItemResult;
import com.amazonaws.services.dynamodbv2.model.QueryRequest;
import com.amazonaws.services.dynamodbv2.model.QueryResult;
import com.amazonaws.services.dynamodbv2.model.ScanRequest;
import com.amazonaws.services.dynamodbv2.model.UpdateItemResult;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.util.NamingPolicy;

/**
 * SDK v1 executor (the SDK v2 twin is {@code v2.DynamoDBV2Fix20261214Test}, which reuses the types declared here):
 * <ul>
 * <li>a dotted attribute through a read-only property whose getter returns {@code null} is ignored, without its value being
 * decoded, as the same property named directly is (it failed the whole item with {@link UnsupportedOperationException}), also
 * on a path through a collection property, as far as the beans the path setter walks already exist;</li>
 * <li>a mapper of a concrete entity class that no item can be read into (a class with getters only and a no-args constructor,
 * for example) still writes, updates and deletes, while each of its read methods throws {@link IllegalArgumentException} naming
 * the class before a request is sent; a mapper of any class an item can be read into reads as before.</li>
 * </ul>
 */
public class DynamoDBFix20261214Test {

    // ---- types: a read-only intermediate property whose getter returns null ----

    public static class Info {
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

        public Info getInfo() {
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

    // ---- types: paths through a collection property ----

    public static class Box {
        private List<Info> items;

        public List<Info> getItems() {
            return items;
        }

        public void setItems(final List<Info> items) {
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

        public Box getRoBox() {
            return null;
        }
    }

    @Entity
    public static class CollHolder {
        private String id;
        private Box box;
        private Mid m2;
        private List<Mid> mids;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public Box getBox() {
            return box;
        }

        public void setBox(final Box box) {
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

        // read-only (computed) properties that return null
        public List<Info> getRoListNull() {
            return null;
        }

        public Box getRoBoxNull() {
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
        private final Box box;
        private final List<Info> items;

        private BuiltBox(final String id, final Box box, final List<Info> items) {
            this.id = id;
            this.box = box;
            this.items = items;
        }

        public String getId() {
            return id;
        }

        public Box getBox() {
            return box;
        }

        public List<Info> getItems() {
            return items;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private String id;
            private Box box;
            private List<Info> items;

            public Builder id(final String id) {
                this.id = id;
                return this;
            }

            public Builder box(final Box box) {
                this.box = box;
                return this;
            }

            public Builder items(final List<Info> items) {
                this.items = items;
                return this;
            }

            public BuiltBox build() {
                return new BuiltBox(id, box, items);
            }
        }
    }

    // ---- types: entity classes an item can be read into ----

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

    // ---- types: concrete entity classes no item can be read into ----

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

    private AmazonDynamoDBClient client;
    private DynamoDBExecutor executor;

    @BeforeEach
    public void setUp() {
        client = mock(AmazonDynamoDBClient.class);
        executor = new DynamoDBExecutor(client);
    }

    private static AttributeValue s(final String value) {
        return new AttributeValue().withS(value);
    }

    private static AttributeValue n(final String value) {
        return new AttributeValue().withN(value);
    }

    private static AttributeValue m(final Map<String, AttributeValue> value) {
        return new AttributeValue().withM(value);
    }

    private static Map<String, AttributeValue> item(final Object... namesAndValues) {
        final Map<String, AttributeValue> item = new LinkedHashMap<>();

        for (int i = 0; i < namesAndValues.length; i += 2) {
            item.put((String) namesAndValues[i], (AttributeValue) namesAndValues[i + 1]);
        }

        return item;
    }

    // ---- a dotted attribute through a read-only property whose getter returns null ----

    @Test
    public void dottedAttributeThroughANullReadOnlyPropertyIsIgnored() {
        final Map<String, AttributeValue> dotted = item("id", s("x"), "info.a", s("A"));
        // The value does not fit the leaf's type: it is not decoded, as for the property named directly.
        final Map<String, AttributeValue> undecodable = item("id", s("x"), "info.n", s("not-a-number"));

        assertAll(() -> assertEquals("x", DynamoDBExecutor.toEntity(dotted, NullHolder.class).getId()),
                () -> assertEquals("x", DynamoDBExecutor.toEntity(undecodable, NullHolder.class).getId()),
                // Through the row reader (query/scan/list).
                () -> assertEquals("x", DynamoDBExecutor.toList(new QueryResult().withItems(List.of(dotted)), NullHolder.class).get(0).getId()),
                // In a bean read from an M attribute (direct map-to-bean rules).
                () -> assertEquals("x", DynamoDBExecutor.toEntity(item("child", m(dotted)), Outer.class).getChild().getId()),
                // Unchanged: the same property named directly is skipped.
                () -> assertEquals("x", DynamoDBExecutor.toEntity(item("id", s("x"), "info", m(item("a", s("A")))), NullHolder.class).getId()));
    }

    @Test
    public void deeperPathThroughANullReadOnlyPropertyKeepsTheCreatedIntermediate() {
        // child is created and assigned before the read-only info is reached; it stays, empty, as when "child" is read from an
        // M attribute holding only "info".
        final NullHolder child = DynamoDBExecutor.toEntity(item("child.info.a", s("A")), Outer.class).getChild();
        assertNotNull(child);
        assertNull(child.getId());

        final NullHolder same = DynamoDBExecutor.toEntity(item("child.id", s("x"), "child.info.a", s("A")), Outer.class).getChild();
        assertEquals("x", same.getId());
    }

    // ---- a path through a collection property ----

    @Test
    public void pathThroughACollectionDropsTheValueAtANullReadOnlyProperty() {
        final Map<String, AttributeValue> roList = item("id", s("x"), "roListNull.a", s("A"));
        final Map<String, AttributeValue> roBox = item("id", s("x"), "roBoxNull.items.a", s("A"));
        final Map<String, AttributeValue> roBoxUndecodable = item("id", s("x"), "roBoxNull.items.n", s("not-a-number"));
        // The read-only property is one of the first element of an existing collection, which the path setter writes into.
        final Map<String, AttributeValue> inElement = item("id", s("x"), "mids", new AttributeValue().withL(m(item("s", s("first")))), "mids.roBox.items.a",
                s("A"));

        assertAll(() -> assertEquals("x", DynamoDBExecutor.toEntity(roList, CollHolder.class).getId()),
                () -> assertEquals("x", DynamoDBExecutor.toEntity(roBox, CollHolder.class).getId()),
                () -> assertEquals("x", DynamoDBExecutor.toEntity(roBoxUndecodable, CollHolder.class).getId()),
                () -> assertEquals("first", DynamoDBExecutor.toEntity(inElement, CollHolder.class).getMids().get(0).getS()),
                // Through the row reader (query/scan/list) and in a bean read from an M attribute.
                () -> assertEquals("x", DynamoDBExecutor.toList(new QueryResult().withItems(List.of(roBox)), CollHolder.class).get(0).getId()),
                () -> assertEquals("x", DynamoDBExecutor.toEntity(item("h", m(roList)), CollWrap.class).getH().getId()));
    }

    @Test
    public void pathThroughACollectionDropsTheValueBehindABeanCreatedOnTheWay() {
        // m2 is created and assigned before its read-only roBox is reached; it stays, empty.
        final CollHolder read = DynamoDBExecutor.toEntity(item("id", s("x"), "m2.roBox.items.a", s("A")), CollHolder.class);

        assertEquals("x", read.getId());
        assertNotNull(read.getM2());
        assertNull(read.getM2().getS());
    }

    @Test
    public void nestedCollectionSkipsUndecodableAttributeWhenElementHasNoWritableOwner() {
        final AttributeValue mids = new AttributeValue().withL(m(item("s", s("first"))));
        final CollWrap result = DynamoDBExecutor.toEntity(item("h", m(item("id", s("x"), "mids", mids)), "h.mids.roBox.items.n", s("not-a-number")),
                CollWrap.class);

        assertEquals("x", result.getH().getId());
        assertEquals("first", result.getH().getMids().getFirst().getS());
        assertNull(result.getH().getMids().getFirst().getRoBox());
    }

    @Test
    public void dottedAttributeCreatesTheFirstElementInAnExistingEmptyList() {
        final CollHolder result = DynamoDBExecutor.toEntity(item("mids", new AttributeValue().withL(List.of()), "mids.s", s("first")), CollHolder.class);
        assertEquals(1, result.getMids().size());
        assertEquals("first", result.getMids().getFirst().getS());
    }

    @Test
    public void pathThroughACollectionStillWritesIntoItsFirstElement() {
        final CollHolder read = DynamoDBExecutor.toEntity(item("box.items.a", s("A"), "box.items.n", n("7")), CollHolder.class);

        assertEquals(1, read.getBox().getItems().size());
        assertEquals("A", read.getBox().getItems().get(0).getA());
        assertEquals(7, read.getBox().getItems().get(0).getN());
    }

    @Test
    public void pathThroughACollectionBehindTheFirstPropertyOfABuilderBuiltBean() {
        final BuiltBox read = DynamoDBExecutor.toEntity(item("id", s("x"), "box.items.a", s("A"), "box.items.n", n("7")), BuiltBox.class);

        assertEquals("x", read.getId());
        assertEquals("A", read.getBox().getItems().get(0).getA());
        assertEquals(7, read.getBox().getItems().get(0).getN());
        // Unchanged (documented): a collection that is the first property of the path is read from the builder.
        assertThrows(ClassCastException.class, () -> DynamoDBExecutor.toEntity(item("id", s("x"), "items.a", s("A")), BuiltBox.class));
    }

    @Test
    public void readOnlyPropertyOfAnElementThePathSetterCreatesStillFailsTheItem() {
        // Documented limit: mids is missing, so the path setter creates its first element, whose read-only roBox is not seen first.
        assertThrows(UnsupportedOperationException.class, () -> DynamoDBExecutor.toEntity(item("mids.roBox.items.a", s("A")), CollHolder.class));
    }

    // ---- the mapper of a class no item can be read into writes, and refuses reads ----

    @Test
    public void mapperReadsEveryClassAnItemCanBeReadInto() {
        when(client.getItem(anyString(), anyMap())).thenReturn(new GetItemResult().withItem(item("id", s("k"), "name", s("Ann"))));
        final List<Executable> checks = new ArrayList<>();

        for (final Class<?> cls : READABLE) {
            checks.add(() -> {
                final DynamoDBExecutor.Mapper<?> mapper = executor.mapper(cls, "T", NamingPolicy.CAMEL_CASE);

                // Twice: the first read checks the class, the second one reuses the result.
                for (int i = 0; i < 2; i++) {
                    final Object read = mapper.getItem(item("id", s("k")));
                    assertEquals("k", idOf(read), cls.getSimpleName());
                    assertEquals("Ann", nameOf(read), cls.getSimpleName());
                }
            });
        }

        // An abstract class is not checked: no item is read into it, but its mapper writes instances of its subclasses.
        checks.add(() -> assertNotNull(executor.mapper(AbstractDoc.class, "T", NamingPolicy.CAMEL_CASE)));
        checks.add(() -> assertThrows(UnsupportedOperationException.class, () -> DynamoDBExecutor.toEntity(item("id", s("k")), AbstractDoc.class)));

        assertAll(checks);
    }

    @Test
    public void mapperOfAClassNoItemCanBeReadIntoWritesAndRefusesEveryRead() {
        when(client.putItem(anyString(), anyMap())).thenReturn(new PutItemResult());
        when(client.updateItem(anyString(), anyMap(), anyMap())).thenReturn(new UpdateItemResult());
        when(client.batchWriteItem(anyMap())).thenReturn(new BatchWriteItemResult());

        final DynamoDBExecutor.Mapper<JpaStyle> mapper = executor.mapper(JpaStyle.class);
        final JpaStyle doc = new JpaStyle("k", "Ann", 0);

        mapper.putItem(doc);
        mapper.batchPutItem(List.of(doc));
        mapper.updateItem(doc);
        mapper.deleteItem(doc);
        mapper.batchDeleteItem(List.of(doc));
        final int sent = mockingDetails(client).getInvocations().size();
        assertTrue(sent >= 5, "every write reached the client: " + sent);

        final Map<String, Condition> noFilter = new HashMap<>();
        final List<Executable> reads = List.of(() -> mapper.getItem(doc), () -> mapper.getItem(doc, true), () -> mapper.getItem(item("id", s("k"))),
                () -> mapper.getItem(new GetItemRequest().withKey(item("id", s("k")))), () -> mapper.batchGetItem(List.of(doc)),
                () -> mapper.batchGetItem(List.of(doc), "NONE"),
                () -> mapper.batchGetItem(new BatchGetItemRequest()
                        .withRequestItems(Map.of("J", new com.amazonaws.services.dynamodbv2.model.KeysAndAttributes().withKeys(item("id", s("k")))))),
                () -> mapper.list(new QueryRequest()), () -> mapper.query(new QueryRequest()), () -> mapper.stream(new QueryRequest()),
                () -> mapper.scan(List.of("id")), () -> mapper.scan(noFilter), () -> mapper.scan(List.of("id"), noFilter),
                () -> mapper.scan(new ScanRequest()));
        final List<Executable> checks = new ArrayList<>();

        for (final Executable read : reads) {
            checks.add(() -> {
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, read);
                assertTrue(e.getMessage().contains("JpaStyle") && e.getMessage().contains("setters"), e.getMessage());
            });
        }

        assertAll(checks);
        // No read request was sent.
        assertEquals(sent, mockingDetails(client).getInvocations().size());
    }

    @Test
    public void everyReadOfAClassNoItemCanBeReadIntoNamesTheClassAndTheRemedy() {
        final List<Executable> checks = new ArrayList<>();

        for (final Class<?> cls : UNREADABLE) {
            checks.add(() -> {
                final DynamoDBExecutor.Mapper<?> mapper = executor.mapper(cls, "T", NamingPolicy.CAMEL_CASE);

                // Refused again on every read: only a passing check is remembered.
                for (int i = 0; i < 2; i++) {
                    final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> mapper.getItem(item("id", s("k"))),
                            cls.getSimpleName());
                    assertTrue(e.getMessage().contains(cls.getSimpleName()) && e.getMessage().contains("setters"), e.getMessage());
                    assertTrue(e.getMessage().contains("no no-args constructor that can be invoked"), e.getMessage());
                }

                // The refusal matches the read exactly: every read of the class fails in abacus-common.
                assertThrows(UnsupportedOperationException.class, () -> DynamoDBExecutor.toEntity(item("id", s("k")), cls), cls.getSimpleName());
                assertThrows(UnsupportedOperationException.class, () -> DynamoDBExecutor.toEntity(new LinkedHashMap<>(), cls), cls.getSimpleName());
            });
        }

        assertAll(checks);
    }

    @Test
    public void unreadableClassIsStillWrittenByToItem() {
        // toItem is unchanged: it reads only getters.
        assertEquals(item("id", s("k"), "name", s("Ann")), DynamoDBExecutor.toItem(new JpaStyle("k", "Ann", 0)));
    }
}
