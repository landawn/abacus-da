package com.landawn.abacus.da.aws.dynamodb.v2;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.ArgumentCaptor;

import com.landawn.abacus.da.aws.dynamodb.DynamoDBFix20261208Test.AliasDoc;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBFix20261208Test.Box;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBFix20261208Test.Built;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBFix20261208Test.Doc;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBFix20261208Test.EntityMapDoc;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBFix20261208Test.Imm;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBFix20261208Test.LiveHolder;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBFix20261208Test.MapDoc;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBFix20261208Test.Rec;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBFix20261208Test.RecWithBeanHelper;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.u;

import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeAction;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.AttributeValueUpdate;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemResponse;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.PutItemResponse;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemResponse;
import software.amazon.awssdk.services.dynamodb.model.WriteRequest;

/**
 * SDK v2 executors, sync and async (the SDK v1 twin is {@code DynamoDBFix20261208Test}, whose entity types are reused here):
 * <ul>
 * <li>a property an immutable bean is not built from (a record's helper getter, a computed getter of a constructor-built bean,
 * a property its builder has no setter for) is written by {@code toItem} and ignored on read WITHOUT being decoded or
 * converted, so a stored value that does not fit the getter's type cannot fail the item;</li>
 * <li>a raw {@code Optional}/{@code Nullable}/{@code Holder} row class holds the attribute's natural value;</li>
 * <li>the mappers write a {@code Map} subclass instance of the mapped class from its entries, without the key-alias check
 * that needs a bean class.</li>
 * </ul>
 */
public class DynamoDBV2Fix20261208Test {

    private static final byte[] BYTES = { 1, 2, 3 };

    private static AttributeValue s(final String value) {
        return AttributeValue.fromS(value);
    }

    private static AttributeValue n(final String value) {
        return AttributeValue.fromN(value);
    }

    private static AttributeValue m(final Map<String, AttributeValue> value) {
        return AttributeValue.fromM(value);
    }

    private static AttributeValue binary() {
        return AttributeValue.fromB(SdkBytes.fromByteArray(BYTES.clone()));
    }

    /** Values that cannot be converted to the LocalDate of the helper getter, one per attribute kind. */
    private static Map<String, AttributeValue> unconvertibleValues() {
        final Map<String, AttributeValue> values = new LinkedHashMap<>();
        values.put("S", s("not-a-date"));
        values.put("N", n("12.5e3"));
        values.put("BOOL", AttributeValue.fromBool(true));
        values.put("B", binary());
        values.put("L", AttributeValue.fromL(List.of(s("x"))));
        values.put("M", m(Map.of("x", s("y"))));
        values.put("SS", AttributeValue.fromSs(List.of("a", "b")));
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

    private DynamoDbClient client;
    private DynamoDbAsyncClient asyncClient;
    private DynamoDBExecutor executor;
    private AsyncDynamoDBExecutor asyncExecutor;

    @BeforeEach
    public void setUp() {
        client = mock(DynamoDbClient.class);
        asyncClient = mock(DynamoDbAsyncClient.class);
        executor = new DynamoDBExecutor(client);
        asyncExecutor = new AsyncDynamoDBExecutor(asyncClient);
        when(client.putItem(any(PutItemRequest.class))).thenReturn(PutItemResponse.builder().build());
        when(client.updateItem(any(UpdateItemRequest.class))).thenReturn(UpdateItemResponse.builder().build());
        when(client.batchWriteItem(any(BatchWriteItemRequest.class))).thenReturn(BatchWriteItemResponse.builder().build());
        when(asyncClient.putItem(any(PutItemRequest.class))).thenReturn(CompletableFuture.completedFuture(PutItemResponse.builder().build()));
        when(asyncClient.updateItem(any(UpdateItemRequest.class))).thenReturn(CompletableFuture.completedFuture(UpdateItemResponse.builder().build()));
        when(asyncClient.batchWriteItem(any(BatchWriteItemRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(BatchWriteItemResponse.builder().build()));
    }

    // ---- a property an immutable bean is not built from is ignored on read, undecoded ----

    @Test
    public void recordHelperAttributeThatCannotBeConvertedIsIgnoredAtTopLevel() {
        final Rec expected = new Rec("i", 3);
        final List<Executable> checks = new ArrayList<>();

        unconvertibleValues().forEach((kind, value) -> {
            checks.add(() -> assertEquals(expected, DynamoDBExecutor.toEntity(recItem(value), Rec.class), kind + " through toEntity"));
            checks.add(() -> assertEquals(List.of(expected), DynamoDBExecutor.toList(QueryResponse.builder().items(List.of(recItem(value))).build(), Rec.class),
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
            checks.add(() -> assertEquals(List.of(expected),
                    DynamoDBExecutor.toEntity(Map.of("recs", AttributeValue.fromL(List.of(nested))), Box.class).getRecs(), kind + " in L"));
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
                () -> assertEquals("2020-01-02", written.get("when").s()), () -> {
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

    /** put + get through the mappers: the stored item carries the helper attributes, and reads back whatever they hold. */
    @Test
    public void mapperRoundTripOfARecordWithHelperGetters() throws Exception {
        final Rec record = new Rec("i", 3);
        final Map<String, AttributeValue> expectedItem = Map.of("id", s("i"), "n", n("3"), "label", s("i#3"), "when", s("2020-01-02"));
        final DynamoDBExecutor.Mapper<Rec> mapper = executor.mapper(Rec.class, "T", NamingPolicy.CAMEL_CASE);
        final AsyncDynamoDBExecutor.Mapper<Rec> asyncMapper = asyncExecutor.mapper(Rec.class, "T", NamingPolicy.CAMEL_CASE);

        mapper.putItem(record);
        asyncMapper.putItem(record).get(5, TimeUnit.SECONDS);

        final ArgumentCaptor<PutItemRequest> puts = ArgumentCaptor.forClass(PutItemRequest.class);
        verify(client).putItem(puts.capture());
        final Map<String, AttributeValue> stored = new LinkedHashMap<>(puts.getValue().item());
        assertEquals(expectedItem, stored);
        final ArgumentCaptor<PutItemRequest> asyncPuts = ArgumentCaptor.forClass(PutItemRequest.class);
        verify(asyncClient).putItem(asyncPuts.capture());
        assertEquals(expectedItem, asyncPuts.getValue().item());

        when(client.getItem(any(GetItemRequest.class))).thenAnswer(call -> GetItemResponse.builder().item(new LinkedHashMap<>(stored)).build());
        when(asyncClient.getItem(any(GetItemRequest.class)))
                .thenAnswer(call -> CompletableFuture.completedFuture(GetItemResponse.builder().item(new LinkedHashMap<>(stored)).build()));
        assertEquals(record, mapper.getItem(record));
        assertEquals(record, asyncMapper.getItem(record).get(5, TimeUnit.SECONDS));

        // The same item after the helper's type changed in the application (or another writer stored something else there).
        stored.put("when", m(Map.of("year", n("2020"), "month", n("1"), "day", n("2"))));
        stored.put("label", AttributeValue.fromL(List.of(s("x"))));
        assertEquals(record, mapper.getItem(record));
        assertEquals(record, asyncMapper.getItem(record).get(5, TimeUnit.SECONDS));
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
        final Object viaList = DynamoDBExecutor.toList(QueryResponse.builder().items(List.of(Map.of("v", value))).build(), rowClass).get(0);
        final Object viaValue = DynamoDBExecutor.toValue(value, rowClass);

        assertSame(rowClass, viaList.getClass());
        assertSame(rowClass, viaValue.getClass());
        // Both entry points agree (arrays by content).
        assertTrue(java.util.Objects.deepEquals(listsAsArrays(content(viaList)), listsAsArrays(content(viaValue))),
                "toList vs toValue for " + rowClass.getName());
        return content(viaList);
    }

    /** A list as an array, so that {@code Objects.deepEquals} compares {@code byte[]} elements by content. */
    private static Object listsAsArrays(final Object value) {
        return value instanceof final List<?> list ? list.toArray() : value;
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
            checks.add(() -> assertSame(Boolean.TRUE, row(AttributeValue.fromBool(true), wrapper), name));
            // The bytes, not the text "[1, 2, 3]".
            checks.add(() -> {
                final Object bytes = row(binary(), wrapper);

                assertSame(byte[].class, bytes.getClass(), name);
                assertArrayEquals(BYTES, (byte[]) bytes, name);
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
                final Object list = row(AttributeValue.fromL(List.of(s("x"), n("1"), AttributeValue.fromBool(false))), wrapper);
                assertSame(ArrayList.class, list.getClass(), name);
                assertEquals(List.of("x", "1", false), list, name);
            });
            checks.add(() -> {
                final Object map = row(m(Map.of("k", s("x"), "inner", m(Map.of("b", AttributeValue.fromBool(true))))), wrapper);
                assertSame(LinkedHashMap.class, map.getClass(), name);
                assertEquals(Map.of("k", "x", "inner", Map.of("b", true)), map, name);
            });
            checks.add(() -> {
                final Object strings = row(AttributeValue.fromSs(List.of("a", "b")), wrapper);
                assertSame(ArrayList.class, strings.getClass(), name);
                assertEquals(List.of("a", "b"), strings, name);
            });
            checks.add(() -> assertEquals(List.of("1", "2"), row(AttributeValue.fromNs(List.of("1", "2")), wrapper), name));
            // The elements of a BS attribute are byte arrays, as in a List or Object row.
            checks.add(() -> {
                final List<?> binaries = (List<?>) row(
                        AttributeValue.fromBs(List.of(SdkBytes.fromByteArray(new byte[] { 1 }), SdkBytes.fromByteArray(new byte[] { 2, 3 }))), wrapper);
                assertEquals(2, binaries.size(), name);
                assertArrayEquals(new byte[] { 1 }, (byte[]) binaries.get(0), name);
                assertArrayEquals(new byte[] { 2, 3 }, (byte[]) binaries.get(1), name);
            });
        }

        assertAll(checks);
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void rawWrapperRowsOfANullAttributeAreEmpty() {
        final AttributeValue nul = AttributeValue.fromNul(true);
        final QueryResponse response = QueryResponse.builder().items(List.of(Map.of("v", nul))).build();

        assertAll(() -> assertEquals(java.util.Optional.empty(), DynamoDBExecutor.toValue(nul, java.util.Optional.class)),
                () -> assertEquals(u.Optional.empty(), DynamoDBExecutor.toValue(nul, u.Optional.class)),
                () -> assertFalse(DynamoDBExecutor.toValue(nul, u.Nullable.class).isPresent()),
                () -> assertNull(((Holder) DynamoDBExecutor.toValue(nul, Holder.class)).value()),
                () -> assertEquals(java.util.Optional.empty(), DynamoDBExecutor.toList(response, java.util.Optional.class).get(0)),
                () -> assertFalse(DynamoDBExecutor.toList(response, u.Nullable.class).get(0).isPresent()),
                () -> assertNull(DynamoDBExecutor.toList(response, Holder.class).get(0).value()));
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
    private static final Map<String, AttributeValueUpdate> MAP_DOC_UPDATES = Map.of("x",
            AttributeValueUpdate.builder().value(n("1")).action(AttributeAction.PUT).build(), "y",
            AttributeValueUpdate.builder().value(s("v")).action(AttributeAction.PUT).build());

    private PutItemRequest put(final boolean async) {
        final ArgumentCaptor<PutItemRequest> puts = ArgumentCaptor.forClass(PutItemRequest.class);

        if (async) {
            verify(asyncClient).putItem(puts.capture());
        } else {
            verify(client).putItem(puts.capture());
        }

        return puts.getValue();
    }

    private UpdateItemRequest update(final boolean async) {
        final ArgumentCaptor<UpdateItemRequest> updates = ArgumentCaptor.forClass(UpdateItemRequest.class);

        if (async) {
            verify(asyncClient).updateItem(updates.capture());
        } else {
            verify(client).updateItem(updates.capture());
        }

        return updates.getValue();
    }

    private List<WriteRequest> batch(final boolean async) {
        final ArgumentCaptor<BatchWriteItemRequest> batches = ArgumentCaptor.forClass(BatchWriteItemRequest.class);

        if (async) {
            verify(asyncClient).batchWriteItem(batches.capture());
        } else {
            verify(client).batchWriteItem(batches.capture());
        }

        return batches.getValue().requestItems().get("T");
    }

    @Test
    public void syncPutOfAMapSubclassInstanceWritesItsEntriesUnderTheValidatedKey() {
        executor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE).putItem(mapDoc(new MapDoc()));

        assertEquals(MAP_DOC_ITEM, put(false).item());
    }

    @Test
    public void syncPutWithReturnValuesOfAMapSubclassInstanceWritesItsEntries() {
        executor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE).putItem(mapDoc(new MapDoc()), "ALL_OLD");

        assertEquals(MAP_DOC_ITEM, put(false).item());
    }

    @Test
    public void syncBatchPutOfMapSubclassInstancesWritesTheirEntries() {
        executor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE).batchPutItem(List.of(mapDoc(new MapDoc()), mapDoc(new EntityMapDoc())));

        final List<WriteRequest> writes = batch(false);
        assertEquals(MAP_DOC_ITEM, writes.get(0).putRequest().item());
        assertEquals(MAP_DOC_ITEM, writes.get(1).putRequest().item());
    }

    @Test
    public void syncUpdateOfAMapSubclassInstanceSendsItsNonKeyEntries() {
        executor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE).updateItem(mapDoc(new MapDoc()));

        final UpdateItemRequest request = update(false);
        assertEquals(Map.of("id", s("k")), request.key());
        assertEquals(MAP_DOC_UPDATES, request.attributeUpdates());
    }

    @Test
    public void asyncPutOfAMapSubclassInstanceWritesItsEntriesUnderTheValidatedKey() throws Exception {
        asyncExecutor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE).putItem(mapDoc(new MapDoc())).get(5, TimeUnit.SECONDS);

        assertEquals(MAP_DOC_ITEM, put(true).item());
    }

    @Test
    public void asyncPutWithReturnValuesOfAMapSubclassInstanceWritesItsEntries() throws Exception {
        asyncExecutor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE).putItem(mapDoc(new MapDoc()), "ALL_OLD").get(5, TimeUnit.SECONDS);

        assertEquals(MAP_DOC_ITEM, put(true).item());
    }

    @Test
    public void asyncBatchPutOfMapSubclassInstancesWritesTheirEntries() throws Exception {
        asyncExecutor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE)
                .batchPutItem(List.of(mapDoc(new MapDoc()), mapDoc(new EntityMapDoc())))
                .get(5, TimeUnit.SECONDS);

        final List<WriteRequest> writes = batch(true);
        assertEquals(MAP_DOC_ITEM, writes.get(0).putRequest().item());
        assertEquals(MAP_DOC_ITEM, writes.get(1).putRequest().item());
    }

    @Test
    public void asyncUpdateOfAMapSubclassInstanceSendsItsNonKeyEntries() throws Exception {
        asyncExecutor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE).updateItem(mapDoc(new MapDoc())).get(5, TimeUnit.SECONDS);

        final UpdateItemRequest request = update(true);
        assertEquals(Map.of("id", s("k")), request.key());
        assertEquals(MAP_DOC_UPDATES, request.attributeUpdates());
    }

    /** Map-first: the bean properties of an @Entity Map subclass are not written, so one named like the key refuses nothing. */
    @Test
    public void entityMapSubclassInstanceIsWrittenFromItsEntriesToo() throws Exception {
        final DynamoDBExecutor.Mapper<Doc> mapper = executor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE);
        final AsyncDynamoDBExecutor.Mapper<Doc> asyncMapper = asyncExecutor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE);

        mapper.putItem(mapDoc(new EntityMapDoc()));
        mapper.updateItem(mapDoc(new EntityMapDoc()));
        asyncMapper.putItem(mapDoc(new EntityMapDoc())).get(5, TimeUnit.SECONDS);
        asyncMapper.updateItem(mapDoc(new EntityMapDoc())).get(5, TimeUnit.SECONDS);

        assertAll(() -> assertEquals(MAP_DOC_ITEM, put(false).item()), () -> assertEquals(MAP_DOC_UPDATES, update(false).attributeUpdates()),
                () -> assertEquals(MAP_DOC_ITEM, put(true).item()), () -> assertEquals(MAP_DOC_UPDATES, update(true).attributeUpdates()));
    }

    @Test
    public void beanSubclassWithAPropertyNamedLikeTheKeyIsStillRefused() {
        final DynamoDBExecutor.Mapper<Doc> mapper = executor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE);
        final AsyncDynamoDBExecutor.Mapper<Doc> asyncMapper = asyncExecutor.mapper(Doc.class, "T", NamingPolicy.CAMEL_CASE);
        final AliasDoc doc = new AliasDoc();
        doc.setId("k");
        doc.setName("n");

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> mapper.putItem(doc)),
                () -> assertThrows(IllegalArgumentException.class, () -> mapper.updateItem(doc)),
                () -> assertThrows(IllegalArgumentException.class, () -> mapper.batchPutItem(List.of(doc))),
                () -> assertThrows(IllegalArgumentException.class, () -> asyncMapper.putItem(doc)),
                () -> assertThrows(IllegalArgumentException.class, () -> asyncMapper.updateItem(doc)),
                () -> assertThrows(IllegalArgumentException.class, () -> asyncMapper.batchPutItem(List.of(doc))));
    }
}
