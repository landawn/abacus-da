package com.landawn.abacus.da.aws.dynamodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.ArgumentCaptor;

import com.amazonaws.services.dynamodbv2.AmazonDynamoDBClient;
import com.amazonaws.services.dynamodbv2.model.AttributeAction;
import com.amazonaws.services.dynamodbv2.model.AttributeValue;
import com.amazonaws.services.dynamodbv2.model.AttributeValueUpdate;
import com.amazonaws.services.dynamodbv2.model.BatchWriteItemResult;
import com.amazonaws.services.dynamodbv2.model.GetItemResult;
import com.amazonaws.services.dynamodbv2.model.PutItemResult;
import com.amazonaws.services.dynamodbv2.model.QueryResult;
import com.amazonaws.services.dynamodbv2.model.UpdateItemResult;
import com.amazonaws.services.dynamodbv2.model.WriteRequest;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.u;

/**
 * SDK v1 executor (the SDK v2 twin is {@code v2.DynamoDBV2Fix20261208Test}):
 * <ul>
 * <li>a property an immutable bean is not built from (a record's helper getter, a computed getter of a constructor-built bean,
 * a property its builder has no setter for) is written by {@code toItem} and ignored on read WITHOUT being decoded or
 * converted, so a stored value that does not fit the getter's type cannot fail the item;</li>
 * <li>a raw {@code Optional}/{@code Nullable}/{@code Holder} row class holds the attribute's natural value;</li>
 * <li>the mapper writes a {@code Map} subclass instance of the mapped class from its entries, without the key-alias check
 * that needs a bean class.</li>
 * </ul>
 */
public class DynamoDBFix20261208Test {

    // ---- types ----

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

    public static class Info {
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
        public Info getInfo() {
            return new Info();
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
        private final Info held = new Info();

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public Info getInfo() {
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

    // ---- helpers ----

    private static final byte[] BYTES = { 1, 2, 3 };

    private static AttributeValue s(final String value) {
        return new AttributeValue().withS(value);
    }

    private static AttributeValue n(final String value) {
        return new AttributeValue().withN(value);
    }

    private static AttributeValue m(final Map<String, AttributeValue> value) {
        return new AttributeValue().withM(value);
    }

    private static AttributeValue binary() {
        return new AttributeValue().withB(ByteBuffer.wrap(BYTES.clone()));
    }

    /** Values that cannot be converted to the LocalDate of the helper getter, one per attribute kind. */
    private static Map<String, AttributeValue> unconvertibleValues() {
        final Map<String, AttributeValue> values = new LinkedHashMap<>();
        values.put("S", s("not-a-date"));
        values.put("N", n("12.5e3"));
        values.put("BOOL", new AttributeValue().withBOOL(true));
        values.put("B", binary());
        values.put("L", new AttributeValue().withL(s("x")));
        values.put("M", m(Map.of("x", s("y"))));
        values.put("SS", new AttributeValue().withSS("a", "b"));
        return values;
    }

    private static Map<String, AttributeValue> recItem(final AttributeValue when) {
        final Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("id", s("i"));
        item.put("when", when);
        item.put("n", n("3"));
        item.put("label", s("stored-label"));
        return item;
    }

    private AmazonDynamoDBClient client;
    private DynamoDBExecutor executor;

    @BeforeEach
    public void setUp() {
        client = mock(AmazonDynamoDBClient.class);
        executor = new DynamoDBExecutor(client);
        when(client.putItem(anyString(), anyMap())).thenReturn(new PutItemResult());
        when(client.putItem(anyString(), anyMap(), any(String.class))).thenReturn(new PutItemResult());
        when(client.updateItem(anyString(), anyMap(), anyMap())).thenReturn(new UpdateItemResult());
        when(client.batchWriteItem(anyMap())).thenReturn(new BatchWriteItemResult());
    }

    // ---- a property an immutable bean is not built from is ignored on read, undecoded ----

    @Test
    public void recordHelperAttributeThatCannotBeConvertedIsIgnoredAtTopLevel() {
        final Rec expected = new Rec("i", 3);
        final List<Executable> checks = new ArrayList<>();

        unconvertibleValues().forEach((kind, value) -> {
            checks.add(() -> assertEquals(expected, DynamoDBExecutor.toEntity(recItem(value), Rec.class), kind + " through toEntity"));
            checks.add(() -> assertEquals(List.of(expected), DynamoDBExecutor.toList(new QueryResult().withItems(List.of(recItem(value))), Rec.class),
                    kind + " through the row reader"));
        });

        assertAll(checks);
    }

    @Test
    public void recordHelperAttributeIsIgnoredInADirectBeanAListElementAndAMapValue() {
        final Rec expected = new Rec("i", 3);
        final List<Executable> checks = new ArrayList<>();

        unconvertibleValues().forEach((kind, value) -> {
            final AttributeValue nested = m(recItem(value));

            // M attribute -> bean (direct map-to-bean rules).
            checks.add(() -> assertEquals(expected, DynamoDBExecutor.toEntity(Map.of("rec", nested), Box.class).getRec(), kind + " in M"));
            // Element of an L attribute and value of an M attribute (JSON-context beans).
            checks.add(() -> assertEquals(List.of(expected), DynamoDBExecutor.toEntity(Map.of("recs", new AttributeValue().withL(nested)), Box.class).getRecs(),
                    kind + " in L"));
            checks.add(() -> assertEquals(Map.of("k", expected), DynamoDBExecutor.toEntity(Map.of("recMap", m(Map.of("k", nested))), Box.class).getRecMap(),
                    kind + " in M of M"));
        });

        assertAll(checks);
    }

    @Test
    public void computedGetterOfAConstructorBuiltEntityIsWrittenAndIgnoredOnRead() {
        final Map<String, AttributeValue> written = DynamoDBExecutor.toItem(new Imm("i", 3));
        final Map<String, AttributeValue> stale = new LinkedHashMap<>(written);
        stale.put("when", s("not-a-date"));

        assertAll(() -> assertEquals(Set.of("id", "n", "when"), written.keySet()), //
                () -> assertEquals("2020-01-02", written.get("when").getS()), () -> {
                    final Imm read = DynamoDBExecutor.toEntity(stale, Imm.class);
                    assertEquals("i", read.getId());
                    assertEquals(3, read.getN());
                }, () -> assertEquals(3, DynamoDBExecutor.toEntity(Map.of("imm", m(stale)), Box.class).getImm().getN()));
    }

    @Test
    public void propertyTheBuilderHasNoSetterForIsIgnoredOnRead() {
        final Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("when", m(Map.of("x", s("y"))));
        item.put("id", s("i"));

        final Built built = DynamoDBExecutor.toEntity(item, Built.class);

        assertEquals("i", built.getId());
        assertEquals(LocalDate.of(2020, 1, 2), built.getWhen());
        // It is a property all the same: toItem writes it.
        assertEquals(Map.of("id", s("i"), "when", s("2020-01-02")), DynamoDBExecutor.toItem(built));
    }

    @Test
    public void dottedAttributeThroughOrToSuchAPropertyIsIgnored() {
        final Map<String, AttributeValue> throughHelper = new LinkedHashMap<>();
        throughHelper.put("info.day", s("not-a-date"));
        throughHelper.put("id", s("i"));

        // The path ends at the helper of a nested record: skipped whether or not the record was set by an earlier attribute.
        final Map<String, AttributeValue> toHelperOfExisting = new LinkedHashMap<>();
        toHelperOfExisting.put("rec", m(Map.of("id", s("i"), "n", n("3"))));
        toHelperOfExisting.put("rec.when", s("not-a-date"));

        assertAll(() -> assertEquals(new RecWithBeanHelper("i"), DynamoDBExecutor.toEntity(throughHelper, RecWithBeanHelper.class)),
                () -> assertEquals(new Rec("i", 3), DynamoDBExecutor.toEntity(toHelperOfExisting, Box.class).getRec()),
                () -> assertNull(DynamoDBExecutor.toEntity(Map.of("rec.when", s("not-a-date")), Box.class).getRec()),
                // Unchanged: a path to a COMPONENT of a nested record still fails the item, as documented.
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(Map.of("rec.n", n("3")), Box.class)),
                // Unchanged: a getter-only first property of a MUTABLE bean is written into the instance its getter returns.
                () -> assertEquals(LocalDate.of(2021, 3, 4),
                        DynamoDBExecutor.toEntity(Map.of("info.day", s("2021-03-04")), LiveHolder.class).getInfo().getDay()));
    }

    /** put + get through the mapper: the stored item carries the helper attributes, and reads back whatever they hold. */
    @Test
    public void mapperRoundTripOfARecordWithHelperGetters() {
        final DynamoDBExecutor.Mapper<Rec> mapper = executor.mapper(Rec.class, "T", NamingPolicy.CAMEL_CASE);
        final Rec record = new Rec("i", 3);

        mapper.putItem(record);

        @SuppressWarnings("unchecked")
        final ArgumentCaptor<Map<String, AttributeValue>> items = ArgumentCaptor.forClass(Map.class);
        verify(client).putItem(eq("T"), items.capture());
        final Map<String, AttributeValue> stored = new LinkedHashMap<>(items.getValue());
        assertEquals(Map.of("id", s("i"), "n", n("3"), "label", s("i#3"), "when", s("2020-01-02")), stored);

        when(client.getItem(eq("T"), anyMap())).thenReturn(new GetItemResult().withItem(stored));
        assertEquals(record, mapper.getItem(record));

        // The same item after the helper's type changed in the application (or another writer stored something else there).
        stored.put("when", m(Map.of("year", n("2020"), "month", n("1"), "day", n("2"))));
        stored.put("label", new AttributeValue().withL(s("x")));
        assertEquals(record, mapper.getItem(record));
    }

    // ---- raw Optional / Nullable / Holder row classes hold the attribute's natural value ----

    private static final List<Class<?>> WRAPPERS = List.of(java.util.Optional.class, u.Optional.class, u.Nullable.class, Holder.class);

    @SuppressWarnings("rawtypes")
    private static Object content(final Object wrapper) {
        if (wrapper instanceof final java.util.Optional optional) {
            return optional.orElse(null);
        } else if (wrapper instanceof final u.Optional optional) {
            return optional.orElseNull();
        } else if (wrapper instanceof final u.Nullable nullable) {
            assertTrue(nullable.isPresent(), "a Nullable row of a non-NULL attribute is present");
            return nullable.orElseNull();
        }

        return ((Holder) wrapper).value();
    }

    private static Object row(final AttributeValue value, final Class<?> rowClass) {
        final Object viaList = DynamoDBExecutor.toList(new QueryResult().withItems(List.of(Map.of("v", value))), rowClass).get(0);
        final Object viaValue = DynamoDBExecutor.toValue(value, rowClass);

        assertSame(rowClass, viaList.getClass());
        assertSame(rowClass, viaValue.getClass());
        // Both entry points agree (arrays by content).
        assertTrue(java.util.Objects.deepEquals(content(viaList), content(viaValue)), "toList vs toValue for " + rowClass.getName());
        return content(viaList);
    }

    @Test
    public void rawWrapperRowsHoldScalarAttributesAsTheirNaturalValue() {
        final List<Executable> checks = new ArrayList<>();

        for (final Class<?> wrapper : WRAPPERS) {
            final String name = wrapper.getName();

            checks.add(() -> assertEquals("x", row(s("x"), wrapper), name));
            // An N attribute is its number text, as for every untyped read.
            checks.add(() -> assertEquals("5", row(n("5"), wrapper), name));
            // A Boolean, not the text "true".
            checks.add(() -> assertSame(Boolean.TRUE, row(new AttributeValue().withBOOL(true), wrapper), name));
            // The bytes, not the text "[1, 2, 3]": a byte[] copy of the SDK's buffer, as SDK v2 hands out.
            checks.add(() -> {
                final AttributeValue attribute = binary();
                final Object bytes = row(attribute, wrapper);

                assertSame(byte[].class, bytes.getClass(), name);
                assertArrayEquals(BYTES, (byte[]) bytes, name);
                // The attribute's own buffer is not consumed.
                assertEquals(0, attribute.getB().position(), name);
                assertEquals(3, attribute.getB().remaining(), name);
            });
        }

        assertAll(checks);
    }

    @Test
    public void rawWrapperRowsHoldContainerAttributesAsListsAndMaps() {
        final List<Executable> checks = new ArrayList<>();

        for (final Class<?> wrapper : WRAPPERS) {
            final String name = wrapper.getName();

            // A List / Map, not their JSON text.
            checks.add(() -> {
                final Object list = row(new AttributeValue().withL(s("x"), n("1"), new AttributeValue().withBOOL(false)), wrapper);
                assertSame(ArrayList.class, list.getClass(), name);
                assertEquals(List.of("x", "1", false), list, name);
            });
            checks.add(() -> {
                final Object map = row(m(Map.of("k", s("x"), "inner", m(Map.of("b", new AttributeValue().withBOOL(true))))), wrapper);
                assertSame(LinkedHashMap.class, map.getClass(), name);
                assertEquals(Map.of("k", "x", "inner", Map.of("b", true)), map, name);
            });
            checks.add(() -> {
                final Object strings = row(new AttributeValue().withSS("a", "b"), wrapper);
                assertSame(ArrayList.class, strings.getClass(), name);
                assertEquals(List.of("a", "b"), strings, name);
            });
            checks.add(() -> assertEquals(List.of("1", "2"), row(new AttributeValue().withNS("1", "2"), wrapper), name));
            // The elements of a BS attribute stay the SDK's buffers, as in a List or Object row (only a B attribute itself is
            // copied to its bytes).
            checks.add(() -> assertEquals(List.of(ByteBuffer.wrap(new byte[] { 1 }), ByteBuffer.wrap(new byte[] { 2, 3 })),
                    row(new AttributeValue().withBS(ByteBuffer.wrap(new byte[] { 1 }), ByteBuffer.wrap(new byte[] { 2, 3 })), wrapper), name));
        }

        assertAll(checks);
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void rawWrapperRowsOfANullAttributeAreEmpty() {
        final AttributeValue nul = new AttributeValue().withNULL(true);

        assertAll(() -> assertEquals(java.util.Optional.empty(), DynamoDBExecutor.toValue(nul, java.util.Optional.class)),
                () -> assertEquals(u.Optional.empty(), DynamoDBExecutor.toValue(nul, u.Optional.class)),
                () -> assertFalse(DynamoDBExecutor.toValue(nul, u.Nullable.class).isPresent()),
                () -> assertNull(((Holder) DynamoDBExecutor.toValue(nul, Holder.class)).value()),
                () -> assertEquals(java.util.Optional.empty(),
                        DynamoDBExecutor.toList(new QueryResult().withItems(List.of(Map.of("v", nul))), java.util.Optional.class).get(0)),
                () -> assertFalse(DynamoDBExecutor.toList(new QueryResult().withItems(List.of(Map.of("v", nul))), u.Nullable.class).get(0).isPresent()),
                () -> assertNull(DynamoDBExecutor.toList(new QueryResult().withItems(List.of(Map.of("v", nul))), Holder.class).get(0).value()));
    }

    // ---- a Map subclass instance of the mapped class is written from its entries ----

    private static <T extends MapDoc> T mapDoc(final T doc) {
        doc.setId("k");
        doc.setName("bean-name-is-not-written");
        doc.put("id", "entry-id-is-replaced-by-the-validated-key");
        doc.put("x", 1);
        doc.put("y", "v");
        return doc;
    }

    private static final Map<String, AttributeValue> MAP_DOC_ITEM = Map.of("id", s("k"), "x", n("1"), "y", s("v"));

    @SuppressWarnings("unchecked")
    private Map<String, AttributeValue> capturedPut() {
        final ArgumentCaptor<Map<String, AttributeValue>> items = ArgumentCaptor.forClass(Map.class);
        verify(client).putItem(eq("T"), items.capture());
        return items.getValue();
    }

    @Test
    public void putOfAMapSubclassInstanceWritesItsEntriesUnderTheValidatedKey() {
        executor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE).putItem(mapDoc(new MapDoc()));

        assertEquals(MAP_DOC_ITEM, capturedPut());
    }

    @Test
    public void putWithReturnValuesOfAMapSubclassInstanceWritesItsEntries() {
        executor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE).putItem(mapDoc(new MapDoc()), "ALL_OLD");

        @SuppressWarnings("unchecked")
        final ArgumentCaptor<Map<String, AttributeValue>> items = ArgumentCaptor.forClass(Map.class);
        verify(client).putItem(eq("T"), items.capture(), eq("ALL_OLD"));
        assertEquals(MAP_DOC_ITEM, items.getValue());
    }

    @Test
    public void batchPutOfMapSubclassInstancesWritesTheirEntries() {
        executor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE).batchPutItem(List.of(mapDoc(new MapDoc()), mapDoc(new EntityMapDoc())));

        @SuppressWarnings("unchecked")
        final ArgumentCaptor<Map<String, List<WriteRequest>>> requests = ArgumentCaptor.forClass(Map.class);
        verify(client).batchWriteItem(requests.capture());
        final List<WriteRequest> writes = requests.getValue().get("T");
        assertEquals(MAP_DOC_ITEM, writes.get(0).getPutRequest().getItem());
        assertEquals(MAP_DOC_ITEM, writes.get(1).getPutRequest().getItem());
    }

    @Test
    public void updateOfAMapSubclassInstanceSendsItsNonKeyEntries() {
        executor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE).updateItem(mapDoc(new MapDoc()));

        @SuppressWarnings("unchecked")
        final ArgumentCaptor<Map<String, AttributeValue>> keys = ArgumentCaptor.forClass(Map.class);
        @SuppressWarnings("unchecked")
        final ArgumentCaptor<Map<String, AttributeValueUpdate>> updates = ArgumentCaptor.forClass(Map.class);
        verify(client).updateItem(eq("T"), keys.capture(), updates.capture());
        assertEquals(Map.of("id", s("k")), keys.getValue());
        assertEquals(Map.of("x", new AttributeValueUpdate(n("1"), AttributeAction.PUT), "y", new AttributeValueUpdate(s("v"), AttributeAction.PUT)),
                updates.getValue());
    }

    /** Map-first: the bean properties of an @Entity Map subclass are not written, so one named like the key refuses nothing. */
    @Test
    public void entityMapSubclassInstanceIsWrittenFromItsEntriesToo() {
        final DynamoDBExecutor.Mapper<Doc> mapper = executor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE);

        mapper.putItem(mapDoc(new EntityMapDoc()));
        assertEquals(MAP_DOC_ITEM, capturedPut());

        mapper.updateItem(mapDoc(new EntityMapDoc()));
        @SuppressWarnings("unchecked")
        final ArgumentCaptor<Map<String, AttributeValueUpdate>> updates = ArgumentCaptor.forClass(Map.class);
        verify(client).updateItem(eq("T"), eq(Map.of("id", s("k"))), updates.capture());
        assertEquals(Set.of("x", "y"), updates.getValue().keySet());
    }

    @Test
    public void beanSubclassWithAPropertyNamedLikeTheKeyIsStillRefused() {
        final DynamoDBExecutor.Mapper<Doc> mapper = executor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE);
        final AliasDoc doc = new AliasDoc();
        doc.setId("k");
        doc.setName("n");

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> mapper.putItem(doc)),
                () -> assertThrows(IllegalArgumentException.class, () -> mapper.updateItem(doc)),
                () -> assertThrows(IllegalArgumentException.class, () -> mapper.batchPutItem(List.of(doc))));
    }
}
