package com.landawn.abacus.da.aws.dynamodb.v2;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.u.Nullable;

import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeAction;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.AttributeValueUpdate;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemResponse;
import software.amazon.awssdk.services.dynamodb.model.PutRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemResponse;
import software.amazon.awssdk.services.dynamodb.model.WriteRequest;

/**
 * Pins SDK v2 {@link DynamoDBExecutor} contracts reviewed (and, for {@code Mapper.updateItem}, documented) in the 2026-12-16b
 * review.
 */
public class DynamoDBExecutorDeepReview1216bTest {

    private static final String TABLE = "T";

    /**
     * {@code Mapper.updateItem(T)} and {@code updateItem(T, String)} are upserts, as their Javadoc now says (parity with the v1
     * mapper): the request carries no condition, so DynamoDB creates the item when no item has the key.
     */
    @Test
    public void mapperUpdateItem_sendsNoCondition_soItIsAnUpsert() {
        final DynamoDbClient client = mock(DynamoDbClient.class);
        final List<UpdateItemRequest> sent = new ArrayList<>();
        when(client.updateItem(any(UpdateItemRequest.class))).thenAnswer(invocation -> {
            sent.add(invocation.getArgument(0));
            return UpdateItemResponse.builder().build();
        });

        final DynamoDBExecutor.Mapper<Item> mapper = new DynamoDBExecutor(client).mapper(Item.class, TABLE, NamingPolicy.CAMEL_CASE);
        final Item item = new Item();
        item.setId("k1");
        item.setName("n1");

        mapper.updateItem(item);
        mapper.updateItem(item, "ALL_NEW");

        assertEquals(2, sent.size());

        for (final UpdateItemRequest request : sent) {
            assertEquals(TABLE, request.tableName());
            assertNull(request.conditionExpression());
            assertFalse(request.hasExpected());
            assertNull(request.updateExpression());
            assertEquals("k1", request.key().get("id").s());
            assertEquals(1, request.key().size());
            assertEquals(AttributeAction.PUT, request.attributeUpdates().get("name").action());
            assertEquals("n1", request.attributeUpdates().get("name").value().s());
            assertFalse(request.attributeUpdates().containsKey("id"));
        }

        assertNull(sent.get(0).returnValuesAsString());
        assertEquals("ALL_NEW", sent.get(1).returnValuesAsString());
    }

    /** An entity with only its key populated has nothing to update: rejected before any request is sent. */
    @Test
    public void mapperUpdateItem_keyOnlyEntity_isRejectedBeforeAnyRequest() {
        final DynamoDbClient client = mock(DynamoDbClient.class);
        final DynamoDBExecutor.Mapper<Item> mapper = new DynamoDBExecutor(client).mapper(Item.class, TABLE, NamingPolicy.CAMEL_CASE);
        final Item item = new Item();
        item.setId("k1");

        assertThrows(IllegalArgumentException.class, () -> mapper.updateItem(item));
        assertThrows(IllegalArgumentException.class, () -> mapper.updateItem(item, "ALL_NEW"));
        verify(client, never()).updateItem(any(UpdateItemRequest.class));
    }

    /**
     * {@code toAttributeValueUpdate(value, null)} leaves the action unset (DynamoDB then applies PUT), unlike the v1 executor which
     * rejects a null action; a DELETE of {@code null} or of an empty wrapper sends no value, which removes the attribute.
     */
    @Test
    public void toAttributeValueUpdate_nullActionAndValuelessDelete() {
        final AttributeValueUpdate unset = DynamoDBExecutor.toAttributeValueUpdate(5, (AttributeAction) null);
        assertNull(unset.actionAsString());
        assertEquals("5", unset.value().n());

        assertNull(DynamoDBExecutor.toAttributeValueUpdate(null, AttributeAction.DELETE).value());
        assertNull(DynamoDBExecutor.toAttributeValueUpdate(Optional.empty(), AttributeAction.DELETE).value());
        assertEquals(Boolean.TRUE, DynamoDBExecutor.toAttributeValueUpdate(null, AttributeAction.PUT).value().nul());
    }

    /** Key values must be non-empty String, finite Number, or non-empty binary values. */
    @Test
    public void asKey_rejectsNonKeyShapes_andKeepsBinaryKeysBinary() {
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", Boolean.TRUE));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", ""));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", new byte[0]));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", ByteBuffer.allocate(4).position(4)));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", Optional.empty()));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", Double.NaN));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", List.of("a")));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", "a", "id", "b"));

        final Map<String, AttributeValue> key = DynamoDBExecutor.asKey("pk", new byte[] { 1, 2 }, "sk", 7L);
        assertEquals(List.of("pk", "sk"), new ArrayList<>(key.keySet()));
        assertEquals(2, key.get("pk").b().asByteArray().length);
        assertEquals("7", key.get("sk").n());
    }

    /** The NULL attribute constants are shared: safe because SDK v2 AttributeValues are immutable. */
    @Test
    public void toAttributeValue_nullAndBooleansUseSharedImmutableValues() {
        assertSame(DynamoDBExecutor.toAttributeValue(null), DynamoDBExecutor.toAttributeValue(null));
        assertSame(DynamoDBExecutor.toAttributeValue(true), DynamoDBExecutor.toAttributeValue(Boolean.TRUE));
        assertTrue(DynamoDBExecutor.toAttributeValue(true).bool());
        assertFalse(DynamoDBExecutor.toAttributeValue(false).bool());
    }

    @Test
    public void decodeAttribute_binarySetWithNullElementDoesNotThrowNPE() {
        final AttributeValue mockBs = mock(AttributeValue.class);
        when(mockBs.nul()).thenReturn(null);
        when(mockBs.bool()).thenReturn(null);
        when(mockBs.hasBs()).thenReturn(true);
        when(mockBs.bs()).thenReturn(Collections.singletonList(null));

        final Object decoded = DynamoDBExecutor.toValue(mockBs);
        assertEquals(Collections.singletonList(null), decoded);
    }

    @Test
    public void toAttributeValue_nullTextNumberWrappedSdkBytesAndToValueFastPaths() {
        final Number nullTextNumber = new Number() {
            private static final long serialVersionUID = 1L;

            @Override
            public int intValue() {
                return 0;
            }

            @Override
            public long longValue() {
                return 0L;
            }

            @Override
            public float floatValue() {
                return 0f;
            }

            @Override
            public double doubleValue() {
                return 0d;
            }

            @Override
            public String toString() {
                return null;
            }
        };

        final AttributeValue nullEncoded = DynamoDBExecutor.toAttributeValue(nullTextNumber);
        assertEquals(Boolean.TRUE, nullEncoded.nul());
        assertNull(nullEncoded.n());
        assertNull(nullEncoded.s());

        final SdkBytes bytes = SdkBytes.fromByteArray(new byte[] { 1, 2, 3 });
        assertEquals(AttributeValue.fromB(bytes), DynamoDBExecutor.toAttributeValue(Optional.of(bytes)));

        // toValue fast-paths for AttributeValue and SdkBytes
        final AttributeValue av = AttributeValue.fromB(bytes);
        assertSame(av, DynamoDBExecutor.toValue(av, AttributeValue.class));
        assertNull(DynamoDBExecutor.toValue(null, AttributeValue.class));
        assertSame(bytes, DynamoDBExecutor.toValue(av, SdkBytes.class));
        assertNull(DynamoDBExecutor.toValue(AttributeValue.fromNul(true), SdkBytes.class));
        assertNull(DynamoDBExecutor.toValue(null, SdkBytes.class));
        final String b64 = Base64.getEncoder().encodeToString(new byte[] { 4, 5 });
        assertArrayEquals(new byte[] { 4, 5 }, DynamoDBExecutor.toValue(AttributeValue.fromS(b64), SdkBytes.class).asByteArray());
    }

    public record NativeItem(AttributeValue payload, SdkBytes data, Optional<SdkBytes> wrapped, Optional<Optional<SdkBytes>> nested) {
    }

    public static class Binaries extends ArrayList<SdkBytes> {
        private static final long serialVersionUID = 1L;
    }

    public static class BinaryFields {
        public Holder<SdkBytes> held;
        public Nullable<SdkBytes> available;
        public AttributeValue raw;
    }

    public static class Envelope {
        public BinaryFields fields;
    }

    @Test
    public void sdkTypesAreResolvedAtDottedLeavesAndInsideWrappers() {
        final SdkBytes bytes = SdkBytes.fromUtf8String("payload");
        final AttributeValue binary = AttributeValue.fromB(bytes);
        final AttributeValue raw = AttributeValue.fromN("42");
        final Map<String, AttributeValue> dotted = Map.of("fields.held", binary, "fields.available", binary, "fields.raw", raw);
        final BinaryFields fields = DynamoDBExecutor.toEntity(dotted, Envelope.class).fields;
        assertSame(bytes, fields.held.value());
        assertSame(bytes, fields.available.get());
        assertSame(raw, fields.raw);
        assertEquals(Map.of("held", binary, "available", binary, "raw", raw), DynamoDBExecutor.toItem(fields));
    }

    @Test
    public void sdkAttributesAndBinaryWrappersRoundTripInEntityAndPageReads() {
        final SdkBytes bytes = SdkBytes.fromByteArray(new byte[] { 0, -1, 42 });
        for (final AttributeValue value : List.of(AttributeValue.fromS("10"), AttributeValue.fromN("10"), AttributeValue.fromNul(true),
                AttributeValue.fromM(Map.of("inner", AttributeValue.fromB(bytes))))) {
            final NativeItem original = new NativeItem(value, bytes, Optional.of(bytes), Optional.of(Optional.of(bytes)));
            final Map<String, AttributeValue> item = DynamoDBExecutor.toItem(original);
            final NativeItem result = DynamoDBExecutor.toEntity(item, NativeItem.class);
            assertEquals(original, result);
            assertSame(value, result.payload());
            assertSame(bytes, result.data());
            final QueryResponse page = QueryResponse.builder().items(List.of(item)).build();
            assertEquals(List.of(original), DynamoDBExecutor.toList(page, NativeItem.class));
        }
        final NativeItem empty = new NativeItem(AttributeValue.fromNul(true), null, Optional.empty(), Optional.empty());
        assertEquals(empty, DynamoDBExecutor.toEntity(DynamoDBExecutor.toItem(empty), NativeItem.class));
        final QueryResponse single = QueryResponse.builder().items(List.of(Map.of("data", AttributeValue.fromB(bytes)))).build();
        assertEquals(List.of(bytes), DynamoDBExecutor.toList(single, Binaries.class).getFirst());
    }

    @Test
    public void nativeAttributesSurviveWrappedAndNestedReads() {
        final AttributeValue number = AttributeValue.fromN("42");
        final AttributeValue nil = AttributeValue.fromNul(true);
        final AttributeValue nested = AttributeValue.fromM(Map.of("raw", nil));
        final AttributeValue sequence = AttributeValue.fromL(List.of(number, nil, nested));
        final NativeSlots slots = DynamoDBExecutor.toEntity(Map.of("wrapped", number, "sequence", sequence, "entries", nested, "nested", nested, "array",
                sequence, "deep", AttributeValue.fromL(List.of(nested))), NativeSlots.class);
        assertSame(number, slots.wrapped().orElseThrow());
        assertSame(number, DynamoDBExecutor.toAttributeValue(slots.wrapped()));
        assertSame(nil, DynamoDBExecutor.toAttributeValue(Nullable.of(Holder.of(nil))));
        assertSame(number, slots.sequence().getFirst());
        assertSame(nil, slots.sequence().get(1));
        assertSame(nested, slots.sequence().getLast());
        assertSame(nil, slots.entries().get("raw"));
        assertSame(nil, slots.nested().raw);
        assertSame(nested, slots.array()[2]);
        assertSame(nil, slots.deep().getFirst().get("raw").value().get());
        final QueryResponse page = QueryResponse.builder().items(List.of(Map.of("n", number, "nil", nil))).build();
        final WrappedAttributes row = DynamoDBExecutor.toList(page, WrappedAttributes.class).getFirst();
        assertSame(number, row.get("n").orElseThrow());
        assertSame(nil, row.get("nil").orElseThrow());
    }

    public record NativeSlots(Optional<AttributeValue> wrapped, List<AttributeValue> sequence, Map<String, AttributeValue> entries, BinaryFields nested,
            AttributeValue[] array, List<Map<String, Holder<Nullable<AttributeValue>>>> deep) {
    }

    public static class WrappedAttributes extends LinkedHashMap<String, Optional<AttributeValue>> {
        private static final long serialVersionUID = 1L;
    }

    public record BinarySlots(List<SdkBytes> sequence, List<Optional<SdkBytes>> set, Map<String, SdkBytes> entries, BinaryFields nested,
            List<BinaryFields> children, Map<String, Object> untyped) {
    }

    public record AttributeRows(List<Map<String, AttributeValue>> rows, List<Optional<BinaryFields>> children) {
    }

    @Test
    public void singleMapPreservesAttributesAndBytesInCollectionElements() {
        final AttributeValue number = AttributeValue.fromN("42");
        final SdkBytes bytes = SdkBytes.fromUtf8String("hi");
        final AttributeValue map = AttributeValue.fromM(Map.of("raw", number, "held", AttributeValue.fromB(bytes)));
        for (final AttributeValue value : List.of(map, AttributeValue.fromL(List.of(map)))) {
            final AttributeRows rows = DynamoDBExecutor.toEntity(Map.of("rows", value, "children", value), AttributeRows.class);
            assertSame(number, rows.rows().getFirst().get("raw"));
            assertSame(number, rows.children().getFirst().orElseThrow().raw);
            assertSame(bytes, rows.children().getFirst().orElseThrow().held.value());
            final NativeSlots slots = DynamoDBExecutor.toEntity(Map.of("deep", value), NativeSlots.class);
            assertSame(number, slots.deep().getFirst().get("raw").value().get());
        }
    }

    @Test
    public void storedAttributeMapsRequireAnExplicitAttributeKind() {
        final AttributeValue encoded = AttributeValue.fromS("{\"x\":{\"n\":\"42\"},\"y\":{\"S\":\"42\"}}");
        final NativeSlots slots = DynamoDBExecutor.toEntity(Map.of("entries", encoded), NativeSlots.class);
        assertEquals("42", slots.entries().get("x").n());
        assertEquals("42", slots.entries().get("y").s());
        for (final String invalid : List.of("42", "true", "\"42\"", "{}", "{\"other\":42}", "{\"n\":\"42\",\"s\":\"42\"}", "{\"N\":\"bad\"}", "{\"N\":42}",
                "{\"BOOL\":\"false\"}", "{\"SS\":42}")) {
            final AttributeValue value = AttributeValue.fromS("{\"x\":" + invalid + "}");
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(Map.of("entries", value), NativeSlots.class));
        }
    }

    @Test
    public void storedAttributeValuesRetainNestedKindsAndWrappers() {
        final String json = """
                [{"item":{"M":{"list":{"L":[{"B":"YWJj"},{"BOOL":false},{"NULL":true}]},
                "strings":{"SS":["a","b"]},"numbers":{"NS":["1","2"]},"bytes":{"BS":["YQ==","Yg=="]}}}}]
                """;
        final NativeSlots slots = DynamoDBExecutor.toEntity(Map.of("deep", AttributeValue.fromS(json)), NativeSlots.class);
        final Map<String, AttributeValue> members = slots.deep().getFirst().get("item").value().get().m();
        assertEquals(List.of(AttributeValue.fromB(SdkBytes.fromUtf8String("abc")), AttributeValue.fromBool(false), AttributeValue.fromNul(true)),
                members.get("list").l());
        assertEquals(List.of("a", "b"), members.get("strings").ss());
        assertEquals(List.of("1", "2"), members.get("numbers").ns());
        assertEquals(List.of(SdkBytes.fromUtf8String("a"), SdkBytes.fromUtf8String("b")), members.get("bytes").bs());
    }

    @Test
    public void storedBinaryMapsDecodeValuesAndRejectNonTextDuringMapping() {
        final AttributeValue encoded = AttributeValue.fromS("{\"x\":\"YWJj\",\"empty\":\"\",\"missing\":null}");
        final BinarySlots slots = DynamoDBExecutor.toEntity(Map.of("entries", encoded), BinarySlots.class);
        assertEquals("abc", slots.entries().get("x").asUtf8String());
        assertEquals(0, slots.entries().get("empty").asByteArray().length);
        assertTrue(slots.entries().containsKey("missing"));
        assertNull(slots.entries().get("missing"));
        final AttributeValue duplicate = AttributeValue.fromS("{\"x\":null,\"x\":\"YWJj\"}");
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(Map.of("entries", duplicate), BinarySlots.class));
        for (final String invalid : List.of("42", "true", "\"!\"", "{}", "[]")) {
            final AttributeValue value = AttributeValue.fromS("{\"x\":" + invalid + "}");
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(Map.of("entries", value), BinarySlots.class));
        }
    }

    @Test
    public void storedBinarySequencesDistinguishArraysFromSingletonBase64Text() {
        final SdkBytes abc = SdkBytes.fromUtf8String("abc");
        final AttributeValue array = AttributeValue.fromS("  [ \"YWJj\", \"\", null ] ");
        final BinarySlots slots = DynamoDBExecutor.toEntity(Map.of("sequence", array, "set", array), BinarySlots.class);
        assertEquals(3, slots.sequence().size());
        assertEquals(abc, slots.sequence().getFirst());
        assertEquals(0, slots.sequence().get(1).asByteArray().length);
        assertNull(slots.sequence().getLast());
        assertEquals(Optional.of(abc), slots.set().getFirst());
        assertEquals(Optional.empty(), slots.set().getLast());
        assertEquals(List.of(), DynamoDBExecutor.toEntity(Map.of("sequence", AttributeValue.fromS("[]")), BinarySlots.class).sequence());
        for (final String text : List.of("YWJj", "[\"YWJj\"]")) {
            assertEquals(List.of(abc), DynamoDBExecutor.toEntity(Map.of("sequence", AttributeValue.fromS(text)), BinarySlots.class).sequence());
        }
        for (final String text : List.of("[42]", "[true]", "[\"YWJj\",\"!\"]")) {
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(Map.of("sequence", AttributeValue.fromS(text)), BinarySlots.class));
        }
    }

    @Test
    public void nativeBytesSurviveListsSetsMapsAndNestedBeansWithoutChangingUntypedReads() {
        final SdkBytes bytes = SdkBytes.fromUtf8String("payload");
        final AttributeValue binary = AttributeValue.fromB(bytes);
        final AttributeValue map = AttributeValue.fromM(Map.of("held", binary, "available", binary));
        final BinarySlots slots = DynamoDBExecutor.toEntity(Map.of("sequence", AttributeValue.fromL(List.of(binary)), "set",
                AttributeValue.fromBs(List.of(bytes)), "entries", map, "nested", map, "children", AttributeValue.fromL(List.of(map)), "untyped", map),
                BinarySlots.class);
        assertSame(bytes, slots.sequence().getFirst());
        assertSame(bytes, slots.set().getFirst().orElseThrow());
        assertSame(bytes, slots.entries().get("held"));
        assertSame(bytes, slots.nested().held.value());
        assertSame(bytes, slots.children().getFirst().available.get());
        assertArrayEquals(bytes.asByteArray(), (byte[]) slots.untyped().get("held"));
    }

    @Test
    public void typedAttributeSequencesKeepScalarAndSetKindsAndArrayRowComponents() {
        final SdkBytes bytes = SdkBytes.fromUtf8String("hi");
        final AttributeValue number = AttributeValue.fromN("42");
        final AttributeValue text = AttributeValue.fromS("42");
        final AttributeValue binary = AttributeValue.fromB(bytes);
        for (final AttributeValue value : List.of(number, AttributeValue.fromSs(List.of("42")), AttributeValue.fromNs(List.of("42")),
                AttributeValue.fromBs(List.of(bytes)))) {
            final NativeSlots slots = DynamoDBExecutor.toEntity(Map.of("sequence", value), NativeSlots.class);
            assertEquals(List.of(value.hasSs() ? text : value.hasBs() ? binary : number), slots.sequence());
        }
        final QueryResponse page = QueryResponse.builder().items(List.of(Map.of("data", AttributeValue.fromL(List.of(number, text))))).build();
        final AttributeValue[][] result = DynamoDBExecutor.toList(page, AttributeValue[][].class).getFirst();
        assertSame(number, result[0][0]);
        assertSame(text, result[0][1]);
        final QueryResponse maps = QueryResponse.builder().items(List.of(Map.of("data", AttributeValue.fromM(Map.of("n", number))))).build();
        assertSame(number, DynamoDBExecutor.toList(maps, WrappedAttributes[].class).getFirst()[0].get("n").orElseThrow());
        final QueryResponse binaries = QueryResponse.builder().items(List.of(Map.of("data", AttributeValue.fromL(List.of(binary))))).build();
        assertSame(bytes, DynamoDBExecutor.toList(binaries, SdkBytes[][].class).getFirst()[0][0]);
        assertSame(bytes, DynamoDBExecutor.toEntity(Map.of("sequence", binary), BinarySlots.class).sequence().getFirst());
        final AttributeValue encoded = AttributeValue.fromSs(List.of(Base64.getEncoder().encodeToString(bytes.asByteArray())));
        assertEquals(List.of(bytes), DynamoDBExecutor.toEntity(Map.of("sequence", encoded), BinarySlots.class).sequence());
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(Map.of("sequence", number), BinarySlots.class));
        assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutor.toEntity(Map.of("sequence", AttributeValue.fromL(List.of(number))), BinarySlots.class));
    }

    @Test
    public void prebuiltKeysRequireOneScalarMember() {
        final SdkBytes bytes = SdkBytes.fromUtf8String("k");
        for (final AttributeValue key : List.of(AttributeValue.fromS("a"), AttributeValue.fromN("1"), AttributeValue.fromB(bytes))) {
            assertSame(key, DynamoDBExecutor.asKey("id", key).get("id"));
            assertSame(key, DynamoDBExecutor.asKey("id", Optional.of(Holder.of(key))).get("id"));
        }
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", Optional.of(AttributeValue.fromBool(true))));
        for (final AttributeValue key : List.of(AttributeValue.builder().s("a").n("NaN").build(), AttributeValue.builder().s("a").b(bytes).build(),
                AttributeValue.builder().n("1").bool(false).build(), AttributeValue.builder().b(bytes).nul(false).build(),
                AttributeValue.builder().s("a").m(Map.of()).build(), AttributeValue.builder().s("a").l(List.of()).build(),
                AttributeValue.builder().s("a").ss("x").build(), AttributeValue.builder().s("a").ns("1").build(),
                AttributeValue.builder().s("a").bs(bytes).build())) {
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", key));
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", Nullable.of(key)));
        }
    }

    @Test
    public void asKey_rejectsWrappedNonKeyValuesAndNonFiniteAttributeValue() {
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", Optional.of(List.of("a"))));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", Optional.of(Map.of("k", "v"))));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", Optional.of(new String[] { "a" })));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", Optional.of(Boolean.TRUE)));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", Holder.of(List.of("a"))));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", Optional.of(new byte[0])));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", AttributeValue.fromN("NaN")));

        // Wrapped SdkBytes, non-empty byte[], and valid pre-built AttributeValue keys are accepted.
        final SdkBytes bytes = SdkBytes.fromUtf8String("k");
        assertEquals(bytes, DynamoDBExecutor.asKey("id", Optional.of(bytes)).get("id").b());
        assertArrayEquals(new byte[] { 7 }, DynamoDBExecutor.asKey("id", Optional.of(new byte[] { 7 })).get("id").b().asByteArray());
        final AttributeValue av = AttributeValue.fromS("k1");
        assertSame(av, DynamoDBExecutor.asKey("id", av).get("id"));
    }

    @Test
    public void batchWriteItemMap_delegatesToBatchWriteItemRequest() {
        final DynamoDbClient client = mock(DynamoDbClient.class);
        final BatchWriteItemResponse expected = BatchWriteItemResponse.builder().build();
        when(client.batchWriteItem(any(BatchWriteItemRequest.class))).thenReturn(expected);
        final DynamoDBExecutor executor = new DynamoDBExecutor(client);

        final Map<String, List<WriteRequest>> items = Map.of(TABLE,
                List.of(WriteRequest.builder().putRequest(PutRequest.builder().item(DynamoDBExecutor.asItem("id", "1")).build()).build()));
        assertSame(expected, executor.batchWriteItem(items));

        final ArgumentCaptor<BatchWriteItemRequest> captor = ArgumentCaptor.forClass(BatchWriteItemRequest.class);
        verify(client).batchWriteItem(captor.capture());
        assertEquals(items, captor.getValue().requestItems());
    }

    @com.landawn.abacus.annotation.Table(name = TABLE)
    public static class Item {
        @com.landawn.abacus.annotation.Id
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
}
