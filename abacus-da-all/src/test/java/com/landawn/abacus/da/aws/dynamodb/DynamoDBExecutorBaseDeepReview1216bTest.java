package com.landawn.abacus.da.aws.dynamodb;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SequencedMap;
import java.util.SequencedSet;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.amazonaws.services.dynamodbv2.AmazonDynamoDBClient;
import com.amazonaws.services.dynamodbv2.model.AttributeValue;
import com.amazonaws.services.dynamodbv2.model.DeleteItemResult;
import com.amazonaws.services.dynamodbv2.model.GetItemRequest;
import com.amazonaws.services.dynamodbv2.model.GetItemResult;
import com.amazonaws.services.dynamodbv2.model.QueryResult;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.BiMap;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.ImmutableBiMap;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.stream.Stream;
import com.landawn.abacus.util.u.Nullable;

import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;

/**
 * Deep review 2026-12-16b of {@link DynamoDBExecutorBase}.
 */
public class DynamoDBExecutorBaseDeepReview1216bTest {

    public record NativeItem(AttributeValue payload) {
    }

    public static class Attributes extends LinkedHashMap<String, AttributeValue> {
        private static final long serialVersionUID = 1L;
    }

    @Test
    public void sdkAttributesRetainTheirKindInEntitiesAndScalarRows() {
        final AmazonDynamoDBClient client = mock(AmazonDynamoDBClient.class);
        final DynamoDBExecutor executor = new DynamoDBExecutor(client);
        final GetItemRequest request = new GetItemRequest().withTableName("Items");
        for (final AttributeValue value : List.of(new AttributeValue("10"), new AttributeValue().withN("10"), new AttributeValue().withNULL(true),
                new AttributeValue().withM(Map.of("inner", new AttributeValue("v"))))) {
            final Map<String, AttributeValue> item = DynamoDBExecutor.toItem(new NativeItem(value));
            final QueryResult page = new QueryResult().withItems(List.of(item));
            when(client.getItem(request)).thenReturn(new GetItemResult().withItem(item));

            assertSame(value, DynamoDBExecutor.toEntity(item, NativeItem.class).payload());
            assertSame(value, executor.getItem(request, AttributeValue.class));
            assertSame(value, DynamoDBExecutor.toList(page, AttributeValue.class).getFirst());
            assertSame(value, DynamoDBExecutor.toList(page, NativeItem.class).getFirst().payload());
            assertSame(value, DynamoDBExecutor.toList(page, Attributes.class).getFirst().get("payload"));
        }

        final QueryResult multiple = new QueryResult().withItems(List.of(Map.of("a", new AttributeValue("x"), "b", new AttributeValue("y"))));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toList(multiple, AttributeValue.class));
    }

    @Test
    public void boundRowMapsRejectDuplicateNamesBeforeConversionEvenForNullValues() {
        final Map<String, AttributeValue> row = new IdentityHashMap<>();
        row.put(new String("n"), new AttributeValue().withNULL(true));
        row.put(new String("n"), new AttributeValue().withN("2"));
        final QueryResult page = new QueryResult().withItems(List.of(row));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toList(page, Map.class));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toList(page, Metrics.class));
    }

    public record NativeSlots(Optional<AttributeValue> wrapped, List<AttributeValue> sequence, Map<String, AttributeValue> entries, NativeItem nested) {
    }

    @Test
    public void attributeSequencesRoundTripThroughItemText() {
        final AttributeValue number = new AttributeValue().withN("42");
        final AttributeValue text = new AttributeValue("42");
        for (final List<AttributeValue> values : List.of(List.<AttributeValue> of(), List.of(number),
                List.of(number, text, new AttributeValue().withNULL(true), new AttributeValue().withBOOL(false)))) {
            final NativeSlots source = new NativeSlots(Optional.empty(), values, null, null);
            final Map<String, AttributeValue> item = DynamoDBExecutor.toItem(source);
            assertTrue(item.get("sequence").getS().startsWith("["));
            assertEquals(values, DynamoDBExecutor.toEntity(item, NativeSlots.class).sequence());
        }

        final AttributeValue legacy = new AttributeValue(" [ { \"n\" : \"42\" }, { \"s\" : \"42\" } ] ");
        assertEquals(List.of(number, text), DynamoDBExecutor.toEntity(Map.of("sequence", legacy), NativeSlots.class).sequence());
        for (final String scalar : List.of("42", "[1,2]", "[draft]", "unstructured")) {
            final AttributeValue attribute = new AttributeValue(scalar);
            assertSame(attribute, DynamoDBExecutor.toEntity(Map.of("sequence", attribute), NativeSlots.class).sequence().getFirst());
        }
    }

    @Test
    public void attributeSequencesPreserveNestedKindsAndReadableBuffers() {
        final ByteBuffer bytes = ByteBuffer.wrap(new byte[] { 0, 1, 2, 3 }).position(1).limit(3);
        final List<AttributeValue> values = List.of(new AttributeValue().withB(bytes), new AttributeValue().withBS(bytes),
                new AttributeValue().withSS("a", "b"), new AttributeValue().withNS("1", "2"),
                new AttributeValue().withL(new AttributeValue().withM(Map.of("x", new AttributeValue().withB(bytes)))));
        final NativeSlots source = new NativeSlots(Optional.empty(), values, null, null);
        assertEquals(values, DynamoDBExecutor.toEntity(DynamoDBExecutor.toItem(source), NativeSlots.class).sequence());
        assertEquals(1, bytes.position());
        assertEquals(3, bytes.limit());
    }

    public record AttributeRows(List<Map<String, AttributeValue>> rows, List<NativeItem> children) {
    }

    @Test
    public void attributeSequenceWriterRejectsCyclesDuplicateNamesAndAmbiguousKinds() {
        final AttributeValue cycle = new AttributeValue();
        cycle.setL(List.of(cycle));
        final Map<String, AttributeValue> duplicates = new IdentityHashMap<>();
        duplicates.put(new String("x"), new AttributeValue("a"));
        duplicates.put(new String("x"), new AttributeValue("b"));
        for (final AttributeValue invalid : List.of(cycle, new AttributeValue().withM(duplicates), new AttributeValue(), new AttributeValue("a").withN("42"))) {
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toAttributeValue(List.of(invalid)));
        }
        final AttributeValue shared = new AttributeValue().withL(new AttributeValue("ok"));
        final AttributeValue sequence = DynamoDBExecutor.toAttributeValue(new AttributeValue[] { shared, shared });
        assertEquals(List.of(shared, shared), DynamoDBExecutor.toEntity(Map.of("sequence", sequence), NativeSlots.class).sequence());
    }

    @Test
    public void singleMapPreservesAttributeValuesInCollectionElements() {
        final AttributeValue number = new AttributeValue().withN("42");
        final AttributeValue map = new AttributeValue().withM(Map.of("payload", number));
        for (final AttributeValue value : List.of(map, new AttributeValue().withL(map))) {
            final AttributeRows result = DynamoDBExecutor.toEntity(Map.of("rows", value, "children", value), AttributeRows.class);
            assertSame(number, result.rows().getFirst().get("payload"));
            assertSame(number, result.children().getFirst().payload());
        }
    }

    public static class WrappedAttributes extends LinkedHashMap<String, Optional<AttributeValue>> {
        private static final long serialVersionUID = 1L;
    }

    @Test
    public void nativeAttributesSurviveWrappedAndNestedReads() {
        final AttributeValue number = new AttributeValue().withN("42");
        final AttributeValue nil = new AttributeValue().withNULL(true);
        final AttributeValue nested = new AttributeValue().withM(Map.of("payload", nil));
        final NativeSlots slots = DynamoDBExecutor.toEntity(
                Map.of("wrapped", number, "sequence", new AttributeValue().withL(number, nil, nested), "entries", nested, "nested", nested), NativeSlots.class);
        assertSame(number, slots.wrapped().orElseThrow());
        assertSame(number, DynamoDBExecutor.toAttributeValue(slots.wrapped()));
        assertSame(nil, DynamoDBExecutor.toAttributeValue(Nullable.of(Holder.of(nil))));
        assertSame(number, slots.sequence().getFirst());
        assertSame(nil, slots.sequence().get(1));
        assertSame(nested, slots.sequence().getLast());
        assertSame(nil, slots.entries().get("payload"));
        assertSame(nil, slots.nested().payload());
        final QueryResult page = new QueryResult().withItems(List.of(Map.of("n", number)));
        assertSame(number, DynamoDBExecutor.toList(page, WrappedAttributes.class).getFirst().get("n").orElseThrow());
    }

    @Test
    public void typedAttributeSequencesKeepScalarAndSetKindsAndArrayRowComponents() {
        final ByteBuffer bytes = ByteBuffer.wrap(new byte[] { 1 });
        final AttributeValue number = new AttributeValue().withN("42");
        final AttributeValue text = new AttributeValue("42");
        final AttributeValue binary = new AttributeValue().withB(bytes);
        for (final AttributeValue value : List.of(number, new AttributeValue().withSS("42"), new AttributeValue().withNS("42"),
                new AttributeValue().withBS(bytes))) {
            final NativeSlots slots = DynamoDBExecutor.toEntity(Map.of("sequence", value), NativeSlots.class);
            assertEquals(List.of(value.getSS() != null ? text : value.getBS() != null ? binary : number), slots.sequence());
        }
        final QueryResult page = new QueryResult().withItems(List.of(Map.of("data", new AttributeValue().withL(number, text))));
        final AttributeValue[][] result = DynamoDBExecutor.toList(page, AttributeValue[][].class).getFirst();
        assertSame(number, result[0][0]);
        assertSame(text, result[0][1]);
    }

    public record RecursiveBean(RecursiveBean child) {
    }

    @Test
    public void deferredBeanPropertiesKeepAncestorCycleChecks() {
        final AttributeValue root = new AttributeValue();
        root.setM(Map.of("child", root));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(Map.of("child", root), RecursiveBean.class));
    }

    @Test
    public void prebuiltKeysRequireOneScalarMember() {
        final ByteBuffer bytes = ByteBuffer.wrap(new byte[] { 1 });
        for (final AttributeValue key : List.of(new AttributeValue("a"), new AttributeValue().withN("123"), new AttributeValue().withB(bytes))) {
            assertSame(key, DynamoDBExecutor.asKey("id", key).get("id"));
            assertSame(key, DynamoDBExecutor.asKey("id", Optional.of(Holder.of(key))).get("id"));
        }
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", Optional.of(new AttributeValue().withBOOL(true))));
        for (final AttributeValue key : List.of(new AttributeValue("a").withN("NaN"), new AttributeValue("a").withB(bytes),
                new AttributeValue().withN("1").withBOOL(false), new AttributeValue().withB(bytes).withNULL(false), new AttributeValue("a").withM(Map.of()),
                new AttributeValue("a").withL(List.of()), new AttributeValue("a").withSS("x"), new AttributeValue("a").withNS("1"),
                new AttributeValue("a").withBS(bytes))) {
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", key));
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", Nullable.of(key)));
        }
    }

    /** Composite key whose attribute names a hash map orders differently from their declaration order. */
    @Table("Events")
    public static class Event {
        @Id
        private String pk;
        @Id
        private String sk;
        private String body;

        public String getPk() {
            return pk;
        }

        public void setPk(final String pk) {
            this.pk = pk;
        }

        public String getSk() {
            return sk;
        }

        public void setSk(final String sk) {
            this.sk = sk;
        }

        public String getBody() {
            return body;
        }

        public void setBody(final String body) {
            this.body = body;
        }
    }

    private static Event event() {
        final Event e = new Event();
        e.setPk("z1");
        e.setSk("2026-12-16");
        e.setBody("b");
        return e;
    }

    /**
     * {@code EntityMapping.key} documents the key "in declaration order" (partition key, then sort key), as {@code item} builds
     * the item; it used a hash map, so a composite key came back in hash order.
     */
    @Test
    public void testEntityMappingKeyKeepsDeclarationOrder() {
        final DynamoDBExecutorBase.EntityMapping<Event> mapping = new DynamoDBExecutorBase.EntityMapping<>(Event.class, NamingPolicy.CAMEL_CASE,
                ConcurrentHashMap.newKeySet());

        final Map<String, Object> key = mapping.key(event(), (name, value) -> value);

        assertEquals(List.of("pk", "sk"), new ArrayList<>(key.keySet()));
        assertEquals(List.of("z1", "2026-12-16"), new ArrayList<>(key.values()));
    }

    /** The same order through the naming policy (the attribute names are converted, the order is still the declaration's). */
    @Test
    public void testEntityMappingKeyKeepsDeclarationOrderWithNamingPolicy() {
        final DynamoDBExecutorBase.EntityMapping<Event> mapping = new DynamoDBExecutorBase.EntityMapping<>(Event.class, NamingPolicy.SCREAMING_SNAKE_CASE,
                ConcurrentHashMap.newKeySet());

        final Map<String, Object> key = mapping.key(event(), (name, value) -> value);

        assertEquals(List.of("PK", "SK"), new ArrayList<>(key.keySet()));
    }

    /** The key's order matches the key attributes' order in the full item. */
    @Test
    public void testEntityMappingKeyOrderMatchesItemOrder() {
        final DynamoDBExecutorBase.EntityMapping<Event> mapping = new DynamoDBExecutorBase.EntityMapping<>(Event.class, NamingPolicy.CAMEL_CASE,
                ConcurrentHashMap.newKeySet());

        final Map<String, Object> item = mapping.item(event(), (name, value) -> value, value -> value);
        final Map<String, Object> key = mapping.key(event(), (name, value) -> value);

        assertEquals(new ArrayList<>(item.keySet()).subList(0, 2), new ArrayList<>(key.keySet()));
    }

    /** Through the SDK v1 mapper: the key a getItem or deleteItem request carries lists the partition key first. */
    @Test
    @SuppressWarnings({ "unchecked", "rawtypes" })
    public void testV1MapperRequestKeyKeepsDeclarationOrder() {
        final AmazonDynamoDBClient client = mock(AmazonDynamoDBClient.class);
        when(client.getItem(any(String.class), any(Map.class))).thenReturn(new GetItemResult());
        when(client.deleteItem(any(String.class), any(Map.class))).thenReturn(new DeleteItemResult());
        final DynamoDBExecutor.Mapper<Event> mapper = new DynamoDBExecutor(client).mapper(Event.class);

        mapper.getItem(event());
        mapper.deleteItem(event());

        final ArgumentCaptor<Map> get = ArgumentCaptor.forClass(Map.class);
        verify(client).getItem(eq("Events"), get.capture());
        assertEquals(List.of("pk", "sk"), new ArrayList<>(get.getValue().keySet()));

        final ArgumentCaptor<Map> delete = ArgumentCaptor.forClass(Map.class);
        verify(client).deleteItem(eq("Events"), delete.capture());
        assertEquals(List.of("pk", "sk"), new ArrayList<>(delete.getValue().keySet()));
    }

    @Test
    public void testA1_jsonContextBeanPreservesStoredNumberKeysAndHonorsFormattedNonFiniteWrappers() {
        final Map<String, AttributeValue> v1Bean = new LinkedHashMap<>();
        v1Bean.put("byNumber", new AttributeValue().withS("{\"1.0\":\"one\",\"1.00\":\"one-two\"}"));
        v1Bean.put("numbers", new AttributeValue().withS("[NaN, 1]"));
        v1Bean.put("formattedOptional", new AttributeValue().withS("USD 12.50"));
        final JsonContextRoot v1Root = DynamoDBExecutor.toEntity(Map.of("items", new AttributeValue().withL(new AttributeValue().withM(v1Bean))),
                JsonContextRoot.class);
        assertJsonContextBeanDecoded(v1Root.getItems().getFirst());

        final Map<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue> v2Bean = new LinkedHashMap<>();
        v2Bean.put("byNumber", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("{\"1.0\":\"one\",\"1.00\":\"one-two\"}"));
        v2Bean.put("numbers", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("[NaN, 1]"));
        v2Bean.put("formattedOptional", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("USD 12.50"));
        final JsonContextRoot v2Root = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor
                .toEntity(Map.of("items", software.amazon.awssdk.services.dynamodb.model.AttributeValue
                        .fromL(List.of(software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromM(v2Bean)))), JsonContextRoot.class);
        assertJsonContextBeanDecoded(v2Root.getItems().getFirst());

        // Formatted Optional<Number>/Nullable<Number>/Holder<Number> must NOT bypass @JsonXmlField numberFormat on "Infinity".
        for (final String prop : List.of("formattedOptional", "formattedNullable", "formattedHolder")) {
            final Map<String, AttributeValue> v1Bad = Map.of("items",
                    new AttributeValue().withL(new AttributeValue().withM(Map.of(prop, new AttributeValue().withS("Infinity")))));
            assertThrows(ParsingException.class, () -> DynamoDBExecutor.toEntity(v1Bad, JsonContextRoot.class), "v1:" + prop);

            final var v2Bad = Map.of("items",
                    software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromL(List.of(software.amazon.awssdk.services.dynamodb.model.AttributeValue
                            .fromM(Map.of(prop, software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("Infinity"))))));
            assertThrows(ParsingException.class, () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(v2Bad, JsonContextRoot.class),
                    "v2:" + prop);
        }
    }

    private static void assertJsonContextBeanDecoded(final JsonContextBean bean) {
        assertEquals(2, bean.getByNumber().size());
        assertEquals("one", bean.getByNumber().get(1.0d));
        assertEquals("one-two", bean.getByNumber().get(new BigDecimal("1.00")));
        assertEquals(2, bean.getNumbers().size());
        assertTrue(Double.isNaN(bean.getNumbers().get(0).doubleValue()));
        assertEquals(1, bean.getNumbers().get(1));
        assertEquals(12.5d, bean.getFormattedOptional().orElseThrow().doubleValue());
    }

    @Test
    public void testA2_itemContextCodeEnumListAndBinaryValueMapsUseCodeRepresentation() {
        final Map<String, AttributeValue> v1Item = new LinkedHashMap<>();
        v1Item.put("statuses", new AttributeValue().withL(new AttributeValue().withN("20"), new AttributeValue().withS("FIRST")));
        v1Item.put("bytesMap", new AttributeValue().withM(Map.of("20", new AttributeValue().withB(ByteBuffer.wrap(new byte[] { 1, 2 })))));
        v1Item.put("bufferMap", new AttributeValue().withM(Map.of("10", new AttributeValue().withB(ByteBuffer.wrap(new byte[] { 3, 4 })))));
        final CodeEnumBean v1Result = DynamoDBExecutor.toEntity(v1Item, CodeEnumBean.class);
        assertCodeEnumBeanDecoded(v1Result);

        final Map<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue> v2Item = new LinkedHashMap<>();
        v2Item.put("statuses",
                software.amazon.awssdk.services.dynamodb.model.AttributeValue
                        .fromL(List.of(software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromN("20"),
                                software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("FIRST"))));
        v2Item.put("bytesMap", software.amazon.awssdk.services.dynamodb.model.AttributeValue
                .fromM(Map.of("20", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromB(SdkBytes.fromByteArray(new byte[] { 1, 2 })))));
        v2Item.put("bufferMap", software.amazon.awssdk.services.dynamodb.model.AttributeValue
                .fromM(Map.of("10", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromB(SdkBytes.fromByteArray(new byte[] { 3, 4 })))));
        final CodeEnumBean v2Result = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(v2Item, CodeEnumBean.class);
        assertCodeEnumBeanDecoded(v2Result);

        // Direct ITEM-context convertContainerElement with EnumType.CODE honors numeric codes and rejects ordinal "1".
        final Type<?> codeType = Type.of("com.landawn.abacus.da.aws.dynamodb.DynamoDBExecutorBaseDeepReview1216bTest$CodeStatus(CODE)");
        assertEquals(CodeStatus.SECOND, DynamoDBExecutorBase.convertContainerElement("20", codeType, DynamoDBExecutorBase.MappingContext.ITEM));
        assertEquals(CodeStatus.FIRST, DynamoDBExecutorBase.convertContainerElement("FIRST", codeType, DynamoDBExecutorBase.MappingContext.ITEM));
        assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutorBase.convertContainerElement("1", codeType, DynamoDBExecutorBase.MappingContext.ITEM));

        // Ordinal "1" is NOT a valid code (codes are 10 and 20) and must be rejected.
        assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutor.toEntity(Map.of("statuses", new AttributeValue().withL(new AttributeValue().withN("1"))), CodeEnumBean.class));
        assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutor.toEntity(
                        Map.of("bytesMap", new AttributeValue().withM(Map.of("1", new AttributeValue().withB(ByteBuffer.wrap(new byte[] { 1 }))))),
                        CodeEnumBean.class));
        assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutor.toEntity(
                        Map.of("bufferMap", new AttributeValue().withM(Map.of("1", new AttributeValue().withB(ByteBuffer.wrap(new byte[] { 1 }))))),
                        CodeEnumBean.class));
    }

    private static void assertCodeEnumBeanDecoded(final CodeEnumBean bean) {
        assertEquals(List.of(CodeStatus.SECOND, CodeStatus.FIRST), bean.getStatuses());
        assertArrayEquals(new byte[] { 1, 2 }, bean.getBytesMap().get(CodeStatus.SECOND));
        final ByteBuffer buf = bean.getBufferMap().get(CodeStatus.FIRST);
        final byte[] remaining = new byte[buf.remaining()];
        buf.duplicate().get(remaining);
        assertArrayEquals(new byte[] { 3, 4 }, remaining);
    }

    @Test
    public void testA3_itemContextNativeContainersDetectCollisionsAndWrapNullRejectionsAsIAE() {
        final Map<String, AttributeValue> colliding = new LinkedHashMap<>();
        colliding.put("a", new AttributeValue().withS("1"));
        colliding.put("A", new AttributeValue().withS("2"));
        assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutor.toEntity(Map.of("folded", new AttributeValue().withM(colliding)), ItemContainerBean.class));

        final IllegalArgumentException concurrentEx = assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor
                .toEntity(Map.of("concurrent", new AttributeValue().withM(Map.of("k", new AttributeValue().withNULL(true)))), ItemContainerBean.class));
        assertInstanceOf(NullPointerException.class, concurrentEx.getCause());

        final IllegalArgumentException dequeEx = assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutor.toEntity(
                        Map.of("deque", new AttributeValue().withL(new AttributeValue().withS("ok"), new AttributeValue().withNULL(true))),
                        ItemContainerBean.class));
        assertInstanceOf(NullPointerException.class, dequeEx.getCause());

        // Same guarantees on SDK v2.
        final var v2Colliding = new LinkedHashMap<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue>();
        v2Colliding.put("a", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("1"));
        v2Colliding.put("A", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("2"));
        assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor
                .toEntity(Map.of("folded", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromM(v2Colliding)), ItemContainerBean.class));
        assertThrows(IllegalArgumentException.class,
                () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(
                        Map.of("concurrent",
                                software.amazon.awssdk.services.dynamodb.model.AttributeValue
                                        .fromM(Map.of("k", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromNul(true)))),
                        ItemContainerBean.class));
        assertThrows(IllegalArgumentException.class,
                () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(
                        Map.of("deque",
                                software.amazon.awssdk.services.dynamodb.model.AttributeValue
                                        .fromL(List.of(software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromNul(true)))),
                        ItemContainerBean.class));
    }

    @Test
    public void testA4_convertValueSupportsMapFactoriesMismatchedCollectionFactoriesAndKeepsByteArrayForObject() {
        final Map<String, Object> ordered = new LinkedHashMap<>();
        ordered.put("z", "1");
        ordered.put("a", "2");

        final Object biMap = DynamoDBExecutorBase.convertValue(ordered, ImmutableBiMap.class);
        assertInstanceOf(ImmutableBiMap.class, biMap);
        assertEquals(ordered, biMap);

        final Object sequencedMap = DynamoDBExecutorBase.convertValue(ordered, SequencedMap.class);
        assertInstanceOf(SequencedMap.class, sequencedMap);
        assertEquals(List.of("z", "a"), List.copyOf(((SequencedMap<?, ?>) sequencedMap).sequencedKeySet()));

        final Object sequencedSet = DynamoDBExecutorBase.convertValue(Boolean.TRUE, SequencedSet.class);
        assertInstanceOf(SequencedSet.class, sequencedSet);
        assertEquals(List.of(Boolean.TRUE), List.copyOf((SequencedSet<?>) sequencedSet));

        final byte[] raw = new byte[] { 1, 2, 3 };
        assertSame(raw, DynamoDBExecutorBase.convertValue(raw, Object.class));
    }

    @Test
    public void testA5_rowMapperConvertsBoundCollectionAndMapSubclassesWithoutHeapPollution() {
        final Map<String, AttributeValue> v1Row = new LinkedHashMap<>();
        v1Row.put("a", new AttributeValue().withN("10"));
        v1Row.put("b", new AttributeValue().withN("20"));
        final Longs v1Longs = DynamoDBExecutor.toList(new QueryResult().withItems(List.of(v1Row)), Longs.class).getFirst();
        assertEquals(List.of(10L, 20L), v1Longs);
        assertInstanceOf(Long.class, v1Longs.getFirst());

        final Metrics v1Metrics = DynamoDBExecutor.toList(new QueryResult().withItems(List.of(v1Row)), Metrics.class).getFirst();
        assertEquals(Map.of("a", 10L, "b", 20L), v1Metrics);
        assertInstanceOf(Long.class, v1Metrics.get("a"));

        final var v2Row = new LinkedHashMap<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue>();
        v2Row.put("a", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromN("10"));
        v2Row.put("b", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromN("20"));
        final QueryResponse v2Page = QueryResponse.builder().items(List.of(v2Row)).build();
        final Longs v2Longs = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toList(v2Page, Longs.class).getFirst();
        assertEquals(List.of(10L, 20L), v2Longs);
        assertInstanceOf(Long.class, v2Longs.getFirst());

        final Metrics v2Metrics = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toList(v2Page, Metrics.class).getFirst();
        assertEquals(Map.of("a", 10L, "b", 20L), v2Metrics);
        assertInstanceOf(Long.class, v2Metrics.get("b"));

        // Non-finite N is rejected by the typed decoder on bound subclasses.
        assertThrows(NumberFormatException.class,
                () -> DynamoDBExecutor.toList(new QueryResult().withItems(List.of(Map.of("a", new AttributeValue().withN("NaN")))), Longs.class));
        assertThrows(NumberFormatException.class,
                () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toList(
                        QueryResponse.builder().items(List.of(Map.of("a", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromN("NaN")))).build(),
                        Metrics.class));
    }

    @Test
    public void testA6_jsonContextFormattedOptionalBooleanAndListRejectNativeBool() {
        for (final String prop : List.of("formattedOptionalBool", "formattedStringList")) {
            final Map<String, AttributeValue> v1Item = Map.of("items",
                    new AttributeValue().withL(new AttributeValue().withM(Map.of(prop, new AttributeValue().withBOOL(true)))));
            assertThrows(ParsingException.class, () -> DynamoDBExecutor.toEntity(v1Item, FormattedBoolRoot.class), "v1:" + prop);

            final var v2Item = Map.of("items",
                    software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromL(List.of(software.amazon.awssdk.services.dynamodb.model.AttributeValue
                            .fromM(Map.of(prop, software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromBool(true))))));
            assertThrows(ParsingException.class, () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(v2Item, FormattedBoolRoot.class),
                    "v2:" + prop);
        }
    }

    @Test
    public void testA7_directBeanNeedsExplicitContainerChecksMapKeysAndGenericWrappers() {
        final Map<String, AttributeValue> v1Child = new LinkedHashMap<>();
        v1Child.put("bySet", new AttributeValue().withM(Map.of("[\"b\",\"a\"]", new AttributeValue().withS("ok"))));
        v1Child.put("optionalSets", new AttributeValue().withL(new AttributeValue().withL(new AttributeValue().withS("x"), new AttributeValue().withS("y"))));
        final DirectContainerRoot v1Root = DynamoDBExecutor.toEntity(Map.of("child", new AttributeValue().withM(v1Child)), DirectContainerRoot.class);
        assertDirectContainerChildDecoded(v1Root.getChild());

        final var v2Child = new LinkedHashMap<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue>();
        v2Child.put("bySet", software.amazon.awssdk.services.dynamodb.model.AttributeValue
                .fromM(Map.of("[\"b\",\"a\"]", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("ok"))));
        v2Child.put("optionalSets",
                software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromL(List.of(software.amazon.awssdk.services.dynamodb.model.AttributeValue
                        .fromL(List.of(software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("x"),
                                software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("y"))))));
        final DirectContainerRoot v2Root = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor
                .toEntity(Map.of("child", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromM(v2Child)), DirectContainerRoot.class);
        assertDirectContainerChildDecoded(v2Root.getChild());
    }

    private static void assertDirectContainerChildDecoded(final DirectContainerChild child) {
        assertEquals(1, child.getBySet().size());
        final Map.Entry<SequencedSet<String>, String> entry = child.getBySet().entrySet().iterator().next();
        assertEquals(List.of("b", "a"), List.copyOf(entry.getKey()));
        assertEquals("ok", entry.getValue());
        assertEquals(1, child.getOptionalSets().size());
        assertEquals(List.of("x", "y"), List.copyOf(child.getOptionalSets().getFirst().orElseThrow()));
    }

    @Test
    public void testA8_binaryAttributeDoesNotExpandIntoNestedIterableOrOptionalCollection() {
        final AttributeValue v1Bin = new AttributeValue().withB(ByteBuffer.wrap(new byte[] { 1, 2 }));
        final var v2Bin = software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromB(SdkBytes.fromByteArray(new byte[] { 1, 2 }));

        for (final String prop : List.of("listOfIterables", "arrayOfIterables", "listOfOptionalLists", "listOfOptionalIterables")) {
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(Map.of(prop, v1Bin), NestedBinaryBean.class), "v1:" + prop);
            assertThrows(IllegalArgumentException.class,
                    () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(Map.of(prop, v2Bin), NestedBinaryBean.class), "v2:" + prop);
        }
    }

    @Test
    public void testA9_fillMapRowDoesNotRewrapExistingKeyOnBiMapAndSafelyDescribesRejectedValues() {
        final BiMap<String, Object> seededBiMap = new BiMap<>();
        seededBiMap.put("id", "existing");

        final IllegalArgumentException existingEx = assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutorBase.fillMapRow(Map.of("id", "new"), seededBiMap, v -> v));
        assertEquals("Row map already contains attribute 'id'", existingEx.getMessage());
        assertNull(existingEx.getCause());

        // BiMap duplicate value still reports a descriptive IllegalArgumentException.
        final Map<String, Object> dupBiMapItem = new LinkedHashMap<>();
        dupBiMapItem.put("first", "dup");
        dupBiMapItem.put("second", "dup");
        final IllegalArgumentException biMapRejected = assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutorBase.fillMapRow(dupBiMapItem, new BiMap<>(), v -> v));
        assertTrue(biMapRejected.getMessage().contains("second"), biMapRejected.getMessage());

        // Values whose toString() throws must still be rejected cleanly via RowContainers.describeRejected.
        final Object badValue = new ThrowingToString();
        final Map<String, Object> rejectingMap = new LinkedHashMap<>() {
            private static final long serialVersionUID = 1L;

            @Override
            public Object put(final String key, final Object value) {
                if (value instanceof ThrowingToString) {
                    throw new ClassCastException("rejected");
                }
                return super.put(key, value);
            }
        };
        final IllegalArgumentException mapRejected = assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutorBase.fillMapRow(Map.of("bad", badValue), rejectingMap, v -> v));
        assertTrue(mapRejected.getMessage().contains(ThrowingToString.class.getName()), mapRejected.getMessage());

        final Map<String, Object> uncomparableItem = new LinkedHashMap<>();
        uncomparableItem.put("first", "ok");
        uncomparableItem.put("second", badValue);
        final IllegalArgumentException collRejected = assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutorBase.readCollectionRow(uncomparableItem, TreeSet.class, v -> v));
        assertTrue(collRejected.getMessage().contains(ThrowingToString.class.getName()), collRejected.getMessage());
    }

    @Test
    public void testA10_dottedPathsResolveSwappedColumnAliasesAcrossTopLevelAndNestedSegments() {
        final Map<String, AttributeValue> v1Item = new LinkedHashMap<>();
        v1Item.put("first.a", new AttributeValue().withS("val-second-b"));
        v1Item.put("first.b", new AttributeValue().withS("val-second-a"));
        v1Item.put("second.a", new AttributeValue().withS("val-first-b"));
        v1Item.put("second.b", new AttributeValue().withS("val-first-a"));
        final SwappedOuter v1Swapped = DynamoDBExecutor.toEntity(v1Item, SwappedOuter.class);
        assertSwappedOuterDecoded(v1Swapped);

        final var v2Item = new LinkedHashMap<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue>();
        v2Item.put("first.a", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("val-second-b"));
        v2Item.put("first.b", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("val-second-a"));
        v2Item.put("second.a", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("val-first-b"));
        v2Item.put("second.b", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("val-first-a"));
        final SwappedOuter v2Swapped = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(v2Item, SwappedOuter.class);
        assertSwappedOuterDecoded(v2Swapped);

        // Type-swapped root: "leaf.a" targets nested.b, while "nested.a" targets non-bean String leaf and is ignored.
        final Map<String, AttributeValue> typeSwappedItem = new LinkedHashMap<>();
        typeSwappedItem.put("leaf.a", new AttributeValue().withS("resolved-nested-b"));
        typeSwappedItem.put("nested.a", new AttributeValue().withS("ignored-non-bean"));
        typeSwappedItem.put("nested", new AttributeValue().withS("plain-leaf"));
        final TypeSwappedOuter typeSwapped = DynamoDBExecutor.toEntity(typeSwappedItem, TypeSwappedOuter.class);
        assertEquals("resolved-nested-b", typeSwapped.getNested().getB());
        assertNull(typeSwapped.getNested().getA());
        assertEquals("plain-leaf", typeSwapped.getLeaf());
    }

    private static void assertSwappedOuterDecoded(final SwappedOuter outer) {
        assertEquals("val-second-b", outer.getSecond().getB());
        assertEquals("val-second-a", outer.getSecond().getA());
        assertEquals("val-first-b", outer.getFirst().getB());
        assertEquals("val-first-a", outer.getFirst().getA());
    }

    @Test
    public void testA11_pageIteratorRowsOnCloseReleasesStateAndStopsFetching() {
        final AtomicInteger fetches = new AtomicInteger();
        final DynamoDBExecutorBase.PageIterator<List<Map<String, String>>, String> pages = new DynamoDBExecutorBase.PageIterator<>(page -> Map.of("k", "next"),
                page -> page) {
            @Override
            protected List<Map<String, String>> fetchPage(final Map<String, String> continuation) {
                fetches.incrementAndGet();
                return List.of(Map.of("id", "1"), Map.of("id", "2"));
            }
        };

        try (Stream<Map<String, String>> stream = pages.rows(row -> row)) {
            assertEquals(List.of(Map.of("id", "1")), stream.limit(1).toList());
        }

        assertEquals(1, fetches.get());
        // After closing the stream, PageIterator.onClose must have cleared pending/startKey/more so no further page is fetched.
        assertFalse(pages.hasNext());
        assertEquals(1, fetches.get());
    }

    @Test
    public void testA12_itemColumnsAddRowsHandlesDuplicateEqualKeysInIdentityHashMap() {
        final IdentityHashMap<String, String> duplicateKeyRow = new IdentityHashMap<>();
        duplicateKeyRow.put("id", "1");
        duplicateKeyRow.put(new String("name"), "first");
        duplicateKeyRow.put(new String("name"), "second");

        final Map<String, String> secondRow = new LinkedHashMap<>();
        secondRow.put("id", "2");
        secondRow.put("name", "third");

        final DynamoDBExecutorBase.ItemColumns<String> columns = new DynamoDBExecutorBase.ItemColumns<>(v -> v);
        columns.addPage(List.of(duplicateKeyRow, secondRow));
        final Dataset dataset = columns.finish();

        assertEquals(2, dataset.size());
        final int idCol = dataset.getColumnIndex("id");
        final int nameCol = dataset.getColumnIndex("name");
        assertEquals("1", dataset.get(0, idCol));
        assertTrue(Set.of("first", "second").contains(dataset.get(0, nameCol)));
        assertEquals("2", dataset.get(1, idCol));
        assertEquals("third", dataset.get(1, nameCol));
    }

    public static class JsonContextRoot {
        private List<JsonContextBean> items;

        public List<JsonContextBean> getItems() {
            return items;
        }

        public void setItems(final List<JsonContextBean> items) {
            this.items = items;
        }
    }

    public static class JsonContextBean {
        private Map<Number, String> byNumber;
        private List<Number> numbers;
        @JsonXmlField(numberFormat = "'USD '0.00")
        private Optional<Number> formattedOptional;
        @JsonXmlField(numberFormat = "'USD '0.00")
        private Nullable<Number> formattedNullable;
        @JsonXmlField(numberFormat = "'USD '0.00")
        private Holder<Number> formattedHolder;

        public Map<Number, String> getByNumber() {
            return byNumber;
        }

        public void setByNumber(final Map<Number, String> byNumber) {
            this.byNumber = byNumber;
        }

        public List<Number> getNumbers() {
            return numbers;
        }

        public void setNumbers(final List<Number> numbers) {
            this.numbers = numbers;
        }

        public Optional<Number> getFormattedOptional() {
            return formattedOptional;
        }

        public void setFormattedOptional(final Optional<Number> formattedOptional) {
            this.formattedOptional = formattedOptional;
        }

        public Nullable<Number> getFormattedNullable() {
            return formattedNullable;
        }

        public void setFormattedNullable(final Nullable<Number> formattedNullable) {
            this.formattedNullable = formattedNullable;
        }

        public Holder<Number> getFormattedHolder() {
            return formattedHolder;
        }

        public void setFormattedHolder(final Holder<Number> formattedHolder) {
            this.formattedHolder = formattedHolder;
        }
    }

    public enum CodeStatus {
        FIRST(10), SECOND(20);

        private final int code;

        CodeStatus(final int code) {
            this.code = code;
        }

        public int code() {
            return code;
        }
    }

    public static class CodeEnumBean {
        @JsonXmlField(type = "List<com.landawn.abacus.da.aws.dynamodb.DynamoDBExecutorBaseDeepReview1216bTest$CodeStatus(CODE)>")
        private List<CodeStatus> statuses;
        @JsonXmlField(type = "Map<com.landawn.abacus.da.aws.dynamodb.DynamoDBExecutorBaseDeepReview1216bTest$CodeStatus(CODE), byte[]>")
        private Map<CodeStatus, byte[]> bytesMap;
        @JsonXmlField(type = "Map<com.landawn.abacus.da.aws.dynamodb.DynamoDBExecutorBaseDeepReview1216bTest$CodeStatus(CODE), ByteBuffer>")
        private Map<CodeStatus, ByteBuffer> bufferMap;

        public List<CodeStatus> getStatuses() {
            return statuses;
        }

        public void setStatuses(final List<CodeStatus> statuses) {
            this.statuses = statuses;
        }

        public Map<CodeStatus, byte[]> getBytesMap() {
            return bytesMap;
        }

        public void setBytesMap(final Map<CodeStatus, byte[]> bytesMap) {
            this.bytesMap = bytesMap;
        }

        public Map<CodeStatus, ByteBuffer> getBufferMap() {
            return bufferMap;
        }

        public void setBufferMap(final Map<CodeStatus, ByteBuffer> bufferMap) {
            this.bufferMap = bufferMap;
        }
    }

    public static class CaseInsensitiveMap extends TreeMap<String, Object> {
        private static final long serialVersionUID = 1L;

        public CaseInsensitiveMap() {
            super(String.CASE_INSENSITIVE_ORDER);
        }
    }

    public static class ItemContainerBean {
        private CaseInsensitiveMap folded;
        private ConcurrentHashMap<String, Object> concurrent;
        private ArrayDeque<Object> deque;

        public CaseInsensitiveMap getFolded() {
            return folded;
        }

        public void setFolded(final CaseInsensitiveMap folded) {
            this.folded = folded;
        }

        public ConcurrentHashMap<String, Object> getConcurrent() {
            return concurrent;
        }

        public void setConcurrent(final ConcurrentHashMap<String, Object> concurrent) {
            this.concurrent = concurrent;
        }

        public ArrayDeque<Object> getDeque() {
            return deque;
        }

        public void setDeque(final ArrayDeque<Object> deque) {
            this.deque = deque;
        }
    }

    public static class Longs extends ArrayList<Long> {
        private static final long serialVersionUID = 1L;
    }

    public static class Metrics extends LinkedHashMap<String, Long> {
        private static final long serialVersionUID = 1L;
    }

    public static class FormattedBoolRoot {
        private List<FormattedBoolBean> items;

        public List<FormattedBoolBean> getItems() {
            return items;
        }

        public void setItems(final List<FormattedBoolBean> items) {
            this.items = items;
        }
    }

    public static class FormattedBoolBean {
        @JsonXmlField(numberFormat = "#,##0.00")
        private Optional<Boolean> formattedOptionalBool;
        @JsonXmlField(numberFormat = "#,##0.00")
        private List<String> formattedStringList;

        public Optional<Boolean> getFormattedOptionalBool() {
            return formattedOptionalBool;
        }

        public void setFormattedOptionalBool(final Optional<Boolean> formattedOptionalBool) {
            this.formattedOptionalBool = formattedOptionalBool;
        }

        public List<String> getFormattedStringList() {
            return formattedStringList;
        }

        public void setFormattedStringList(final List<String> formattedStringList) {
            this.formattedStringList = formattedStringList;
        }
    }

    public static class DirectContainerRoot {
        private DirectContainerChild child;

        public DirectContainerChild getChild() {
            return child;
        }

        public void setChild(final DirectContainerChild child) {
            this.child = child;
        }
    }

    public static class DirectContainerChild {
        private Map<SequencedSet<String>, String> bySet;
        private List<Optional<SequencedSet<String>>> optionalSets;

        public Map<SequencedSet<String>, String> getBySet() {
            return bySet;
        }

        public void setBySet(final Map<SequencedSet<String>, String> bySet) {
            this.bySet = bySet;
        }

        public List<Optional<SequencedSet<String>>> getOptionalSets() {
            return optionalSets;
        }

        public void setOptionalSets(final List<Optional<SequencedSet<String>>> optionalSets) {
            this.optionalSets = optionalSets;
        }
    }

    public static class NestedBinaryBean {
        private List<Iterable<Long>> listOfIterables;
        private Iterable<Long>[] arrayOfIterables;
        private List<Optional<List<Long>>> listOfOptionalLists;
        private List<Optional<Iterable<Long>>> listOfOptionalIterables;

        public List<Iterable<Long>> getListOfIterables() {
            return listOfIterables;
        }

        public void setListOfIterables(final List<Iterable<Long>> listOfIterables) {
            this.listOfIterables = listOfIterables;
        }

        public Iterable<Long>[] getArrayOfIterables() {
            return arrayOfIterables;
        }

        public void setArrayOfIterables(final Iterable<Long>[] arrayOfIterables) {
            this.arrayOfIterables = arrayOfIterables;
        }

        public List<Optional<List<Long>>> getListOfOptionalLists() {
            return listOfOptionalLists;
        }

        public void setListOfOptionalLists(final List<Optional<List<Long>>> listOfOptionalLists) {
            this.listOfOptionalLists = listOfOptionalLists;
        }

        public List<Optional<Iterable<Long>>> getListOfOptionalIterables() {
            return listOfOptionalIterables;
        }

        public void setListOfOptionalIterables(final List<Optional<Iterable<Long>>> listOfOptionalIterables) {
            this.listOfOptionalIterables = listOfOptionalIterables;
        }
    }

    private static final class ThrowingToString {
        @Override
        public String toString() {
            throw new IllegalStateException("toString must not be called");
        }
    }

    public static class SwappedInner {
        @Column("b")
        private String a;
        @Column("a")
        private String b;

        public String getA() {
            return a;
        }

        public void setA(final String a) {
            this.a = a;
        }

        public String getB() {
            return b;
        }

        public void setB(final String b) {
            this.b = b;
        }
    }

    public static class SwappedOuter {
        @Column("second")
        private SwappedInner first;
        @Column("first")
        private SwappedInner second;

        public SwappedInner getFirst() {
            return first;
        }

        public void setFirst(final SwappedInner first) {
            this.first = first;
        }

        public SwappedInner getSecond() {
            return second;
        }

        public void setSecond(final SwappedInner second) {
            this.second = second;
        }
    }

    public static class TypeSwappedOuter {
        @Column("leaf")
        private SwappedInner nested;
        @Column("nested")
        private String leaf;

        public SwappedInner getNested() {
            return nested;
        }

        public void setNested(final SwappedInner nested) {
            this.nested = nested;
        }

        public String getLeaf() {
            return leaf;
        }

        public void setLeaf(final String leaf) {
            this.leaf = leaf;
        }
    }
}
