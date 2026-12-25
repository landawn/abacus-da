/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.aws.dynamodb.v2;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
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
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;

import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBExecutorBase;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.Box;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.Built;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.BuiltBox;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.CollHolder;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.CollWrap;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.Imm;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.JpaStyle;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.LiveHolder;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.NullHolder;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.Outer;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.Rec;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.RecWithBeanHelper;
import com.landawn.abacus.util.Clazz;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.u;

import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.dynamodb.model.AttributeAction;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.AttributeValueUpdate;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;
import software.amazon.awssdk.services.dynamodb.model.ScanResponse;

/**
 * Verifies SDK v2 {@link DynamoDBExecutor} static key, item, update, value, entity, list, and dataset mapping methods.
 */
public class DynamoDBMappingTest extends DynamoDBExecutorTestSupport {

    private static final NamingPolicy[] POLICIES = { NamingPolicy.CAMEL_CASE, NamingPolicy.NO_CHANGE, NamingPolicy.SNAKE_CASE,
            NamingPolicy.SCREAMING_SNAKE_CASE };
    private static final byte[] SAMPLE_BYTES = { 1, 2, 3 };
    private static final List<Class<?>> RAW_WRAPPERS = List.of(Optional.class, u.Optional.class, u.Nullable.class, Holder.class);

    // ---- asKey ----

    @Test
    public void testAsKeySingleAndPairOverloads() {
        final Map<String, AttributeValue> single = DynamoDBExecutor.asKey("id", "123");
        assertNotNull(single);
        assertEquals(1, single.size());
        assertEquals("123", single.get("id").s());

        final Map<String, AttributeValue> pair = DynamoDBExecutor.asKey("k1", "v1", "k2", 42);
        assertEquals(2, pair.size());
        assertEquals("v1", pair.get("k1").s());
        assertEquals("42", pair.get("k2").n());

        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", "123", "name", "test", "age", 25));
    }

    @Test
    public void testAsKeyVarargsSelectOneAndTwoAttributeOverloads() {
        assertEquals(Map.of("id", AttributeValue.fromS("a")), DynamoDBExecutor.asKey(new Object[] { "id", "a" }));
        assertEquals(Map.of("id", AttributeValue.fromS("a"), "sort", AttributeValue.fromN("1")), DynamoDBExecutor.asKey(new Object[] { "id", "a", "sort", 1 }));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", "123", "name"));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey(new Object[0]));
        assertThrows(ClassCastException.class, () -> DynamoDBExecutor.asKey(new Object[] { 1, "value" }));
    }

    @Test
    public void testAsKeyRejectsInvalidShapesAndKeepsBinaryKeysBinary() {
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("", "123")),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", null)),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", "")),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", Boolean.TRUE)),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", List.of("nested"))),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", Map.of("nested", "value"))),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", Double.POSITIVE_INFINITY)),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", Double.NaN)),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", new byte[0])),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", ByteBuffer.allocate(4).position(4))),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", Optional.empty())),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", "1", "id", "2")),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey((Object[]) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey(new Object[] { "a", 1, "b", 2, "c", 3 })));

        final Map<String, AttributeValue> key = DynamoDBExecutor.asKey("pk", new byte[] { 1, 2 }, "sk", 7L);
        assertEquals(List.of("pk", "sk"), new ArrayList<>(key.keySet()));
        assertEquals(AttributeValue.Type.B, key.get("pk").type());
        assertArrayEquals(new byte[] { 1, 2 }, key.get("pk").b().asByteArray());
        assertEquals("7", key.get("sk").n());
    }

    @Test
    public void testAsKeyNonEmptyBinaryKeysAreAcceptedWithoutConsumingBuffers() {
        final ByteBuffer buffer = ByteBuffer.wrap(new byte[] { 7, 8, 9 });
        buffer.get();

        assertAll(() -> assertArrayEquals(new byte[] { 1 }, DynamoDBExecutor.asKey("k", new byte[] { 1 }).get("k").b().asByteArray()),
                () -> assertArrayEquals(new byte[] { 8, 9 }, DynamoDBExecutor.asKey("k", buffer).get("k").b().asByteArray()),
                () -> assertEquals(1, buffer.position()),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("k", ByteBuffer.allocate(0))),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("k", new byte[0])));
    }

    @Test
    public void testAsKeyPrebuiltKeysRequireOneScalarMember() {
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
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", u.Nullable.of(key)));
        }
    }

    @Test
    public void testAsKeyRejectsWrappedNonKeyValuesAndNonFiniteAttributeValue() {
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", Optional.of(List.of("a")))),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", Optional.of(Map.of("k", "v")))),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", Optional.of(new String[] { "a" }))),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", Optional.of(Boolean.TRUE))),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", Holder.of(List.of("a")))),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", Optional.of(new byte[0]))),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", AttributeValue.fromN("NaN"))));

        final SdkBytes bytes = SdkBytes.fromUtf8String("k");
        assertEquals(bytes, DynamoDBExecutor.asKey("id", Optional.of(bytes)).get("id").b());
        assertArrayEquals(new byte[] { 7 }, DynamoDBExecutor.asKey("id", Optional.of(new byte[] { 7 })).get("id").b().asByteArray());
        final AttributeValue av = AttributeValue.fromS("k1");
        assertSame(av, DynamoDBExecutor.asKey("id", av).get("id"));
    }

    @Test
    public void testAsKeyErrorMessagesFormatTypesReadably() {
        final String prefix = "DynamoDB key attribute 'id' must be a non-empty String, finite Number, or non-empty binary value; received ";

        assertEquals(prefix + "byte[]", assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", new byte[0])).getMessage());
        assertEquals(prefix.replace("'id'", "'sk'") + "byte[]",
                assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", "1", "sk", new byte[0])).getMessage());

        final BinaryKeyEntity entity = new BinaryKeyEntity();
        entity.setId(new byte[0]);
        assertEquals(prefix + "byte[]",
                assertThrows(IllegalArgumentException.class, () -> executor.mapper(BinaryKeyEntity.class, "t", NamingPolicy.CAMEL_CASE).getItem(entity))
                        .getMessage());
        verify(mockDynamoDbClient, never()).getItem(any(GetItemRequest.class));

        assertEquals(prefix + BlankKeyValue.class.getCanonicalName(),
                assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", new BlankKeyValue())).getMessage());
        assertEquals(prefix + "java.lang.String", assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", "")).getMessage());
        assertEquals(prefix + "java.lang.Boolean", assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", true)).getMessage());
        assertEquals(prefix + "java.nio.HeapByteBuffer",
                assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", ByteBuffer.allocate(0))).getMessage());

        final IllegalArgumentException array = assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", new String[] { "a" }));
        assertEquals("DynamoDB key attribute 'id' must be scalar, not java.lang.String[]", array.getMessage());

        final IllegalArgumentException list = assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", new ArrayList<>()));
        assertEquals("DynamoDB key attribute 'id' must be scalar, not java.util.ArrayList", list.getMessage());
    }

    // ---- asItem & asUpdateItem ----

    @Test
    public void testAsItemOverloads() {
        final Map<String, AttributeValue> single = DynamoDBExecutor.asItem("id", "123");
        assertNotNull(single);
        assertEquals(1, single.size());
        assertEquals("123", single.get("id").s());

        final Map<String, AttributeValue> varargs = DynamoDBExecutor.asItem(new Object[] { "a", "x", "b", "y" });
        assertEquals(2, varargs.size());
        assertEquals("x", varargs.get("a").s());
        assertEquals("y", varargs.get("b").s());
    }

    @Test
    public void testAsUpdateItemOverloads() {
        final Map<String, AttributeValueUpdate> one = DynamoDBExecutor.asUpdateItem("name", "test");
        assertEquals(1, one.size());
        assertEquals("test", one.get("name").value().s());

        final Map<String, AttributeValueUpdate> two = DynamoDBExecutor.asUpdateItem("name", "alice", "age", 30);
        assertEquals(2, two.size());
        assertEquals("alice", two.get("name").value().s());
        assertEquals("30", two.get("age").value().n());

        final Map<String, AttributeValueUpdate> three = DynamoDBExecutor.asUpdateItem("a", "1", "b", "2", "c", "3");
        assertEquals(3, three.size());
        assertEquals("1", three.get("a").value().s());
        assertEquals("2", three.get("b").value().s());
        assertEquals("3", three.get("c").value().s());

        final Map<String, AttributeValueUpdate> varargs = DynamoDBExecutor.asUpdateItem(new Object[] { "a", 1, "b", 2 });
        assertEquals(2, varargs.size());
        assertEquals("1", varargs.get("a").value().n());
    }

    @Test
    public void testAsItemAndAsUpdateItemRejectInvalidNamesArraysAndOddCounts() {
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asItem(null, "v")),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asItem("", "v")),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asItem("a", "v", null, "v2")),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asItem("a", "v", "b", "v2", null, "v3")),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asItem((Object[]) null)),
                () -> assertEquals("Parameters must be name-value pairs (an even number of arguments)",
                        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asItem("a", "b", "c")).getMessage()),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asItem("a", 1, "", 2, "c", 3, "d", 4)),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asItem("a", 1, null, 2, "c", 3, "d", 4)),
                () -> assertThrows(ClassCastException.class, () -> DynamoDBExecutor.asItem("a", 1, 123, 2, "c", 3, "d", 4)),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asUpdateItem(null, "v")),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asUpdateItem("", "v")),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asUpdateItem("a", "v", null, "v2")),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asUpdateItem("a", "v", "b", "v2", null, "v3")),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asUpdateItem((Object[]) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asUpdateItem(new Object[] { "a", 1, "b" })),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asUpdateItem("a", 1, "", 2, "c", 3, "d", 4)),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asUpdateItem("a", 1, null, 2, "c", 3, "d", 4)),
                () -> assertThrows(ClassCastException.class, () -> DynamoDBExecutor.asUpdateItem("a", 1, 123, 2, "c", 3, "d", 4)));
    }

    // ---- toAttributeValue & toAttributeValueUpdate ----

    @Test
    public void testToAttributeValueScalarsAndSharedConstants() {
        assertSame(DynamoDBExecutor.toAttributeValue(null), DynamoDBExecutor.toAttributeValue(null));
        assertTrue(DynamoDBExecutor.toAttributeValue(null).nul());

        assertSame(DynamoDBExecutor.toAttributeValue(true), DynamoDBExecutor.toAttributeValue(Boolean.TRUE));
        assertSame(DynamoDBExecutor.toAttributeValue(false), DynamoDBExecutor.toAttributeValue(Boolean.FALSE));
        assertTrue(DynamoDBExecutor.toAttributeValue(true).bool());
        assertFalse(DynamoDBExecutor.toAttributeValue(false).bool());

        assertEquals("test", DynamoDBExecutor.toAttributeValue("test").s());
        assertEquals("123", DynamoDBExecutor.toAttributeValue(123).n());
        assertEquals(AttributeValue.fromN("5"), DynamoDBExecutor.toAttributeValue(new AtomicInteger(5)));
        assertEquals(AttributeValue.fromN("7"), DynamoDBExecutor.toAttributeValue(new AtomicLong(7)));

        final SdkBytes sdkBytes = SdkBytes.fromUtf8String("ab");
        assertEquals(AttributeValue.fromB(sdkBytes), DynamoDBExecutor.toAttributeValue(sdkBytes));
        assertEquals(AttributeValue.fromB(sdkBytes), DynamoDBExecutor.toAttributeValue(sdkBytes.asByteArray()));
        assertArrayEquals(new byte[] { 1, 2, 3 }, DynamoDBExecutor.toAttributeValue(ByteBuffer.wrap(new byte[] { 1, 2, 3 })).b().asByteArray());

        final AttributeValue prebuilt = AttributeValue.fromN("1");
        assertSame(prebuilt, DynamoDBExecutor.toAttributeValue(prebuilt));
    }

    @Test
    public void testToAttributeValueNullTextNumberEncodesAsNull() {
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

        final AttributeValue encoded = DynamoDBExecutor.toAttributeValue(nullTextNumber);
        assertEquals(Boolean.TRUE, encoded.nul());
        assertNull(encoded.n());
        assertNull(encoded.s());
    }

    @Test
    public void testToAttributeValueSerializesContainersAndBeansAsJsonString() {
        final AttributeValue listAttr = DynamoDBExecutor.toAttributeValue(List.of(1, 2));
        assertFalse(listAttr.hasL());
        assertFalse(listAttr.hasNs());
        assertEquals(List.of(1, 2), N.fromJson(listAttr.s(), List.class));

        final AttributeValue mapAttr = DynamoDBExecutor.toAttributeValue(Map.of("k", 1));
        assertFalse(mapAttr.hasM());
        assertEquals(Map.of("k", 1), N.fromJson(mapAttr.s(), Map.class));

        final AttributeValue arrayAttr = DynamoDBExecutor.toAttributeValue(new String[] { "a", "b" });
        assertFalse(arrayAttr.hasSs());
        assertEquals(List.of("a", "b"), N.fromJson(arrayAttr.s(), List.class));

        final TestEntity bean = new TestEntity();
        bean.setId("u1");
        bean.setName("Alice");
        final AttributeValue beanAttr = DynamoDBExecutor.toAttributeValue(bean);
        assertFalse(beanAttr.hasM());
        final TestEntity parsed = N.fromJson(beanAttr.s(), TestEntity.class);
        assertEquals("u1", parsed.getId());
        assertEquals("Alice", parsed.getName());

        final AttributeValue binaryAttr = DynamoDBExecutor.toAttributeValue(new byte[] { 1, 2 });
        assertNull(binaryAttr.s());
        assertArrayEquals(new byte[] { 1, 2 }, binaryAttr.b().asByteArray());
    }

    @Test
    public void testRegisteredAttributeValueConverterParsesJsonTextForStringArray() {
        assertNotNull(executor);
        assertArrayEquals(new String[] { "p", "q" }, N.convert(AttributeValue.fromS("[\"p\", \"q\"]"), String[].class));
    }

    @Test
    public void testToAttributeValueUpdateActionsAndSetSerialization() {
        final AttributeValueUpdate defaultPut = DynamoDBExecutor.toAttributeValueUpdate("test");
        assertEquals("test", defaultPut.value().s());
        assertEquals(AttributeAction.PUT, defaultPut.action());

        final AttributeValueUpdate deleteWithValue = DynamoDBExecutor.toAttributeValueUpdate("test", AttributeAction.DELETE);
        assertEquals("test", deleteWithValue.value().s());
        assertEquals(AttributeAction.DELETE, deleteWithValue.action());

        final AttributeValueUpdate unsetAction = DynamoDBExecutor.toAttributeValueUpdate(5, (AttributeAction) null);
        assertNull(unsetAction.actionAsString());
        assertEquals("5", unsetAction.value().n());

        assertNull(DynamoDBExecutor.toAttributeValueUpdate(null, AttributeAction.DELETE).value());
        assertNull(DynamoDBExecutor.toAttributeValueUpdate(Optional.empty(), AttributeAction.DELETE).value());
        assertEquals(Boolean.TRUE, DynamoDBExecutor.toAttributeValueUpdate(null, AttributeAction.PUT).value().nul());

        final AttributeValueUpdate addSet = DynamoDBExecutor.toAttributeValueUpdate(new LinkedHashSet<>(List.of("a", "b")), AttributeAction.ADD);
        final AttributeValueUpdate deleteSet = DynamoDBExecutor.toAttributeValueUpdate(new LinkedHashSet<>(List.of("a")), AttributeAction.DELETE);
        assertEquals(AttributeValue.fromS("[\"a\", \"b\"]"), addSet.value());
        assertFalse(addSet.value().hasSs());
        assertEquals(AttributeValue.fromS("[\"a\"]"), deleteSet.value());
    }

    // ---- toItem & toUpdateItem ----

    @Test
    public void testToItemAndToUpdateItemFromEntityMapAndArray() {
        final TestEntity entity = new TestEntity();
        entity.setId("123");
        entity.setName("test");
        entity.setFirstName("John");

        final Map<String, AttributeValue> entityItem = DynamoDBExecutor.toItem(entity);
        assertEquals("123", entityItem.get("id").s());
        assertEquals("test", entityItem.get("name").s());
        assertEquals("John", DynamoDBExecutor.toItem(entity, NamingPolicy.SNAKE_CASE).get("first_name").s());

        final Map<String, AttributeValueUpdate> entityUpdate = DynamoDBExecutor.toUpdateItem(entity);
        assertEquals("123", entityUpdate.get("id").value().s());
        assertEquals("test", entityUpdate.get("name").value().s());

        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("id", "123");
        map.put("firstName", "John");
        assertEquals("123", DynamoDBExecutor.toItem(map).get("id").s());
        assertEquals("John", DynamoDBExecutor.toItem(map, NamingPolicy.SNAKE_CASE).get("first_name").s());
        assertEquals("John", DynamoDBExecutor.toUpdateItem(map, NamingPolicy.SNAKE_CASE).get("first_name").value().s());

        final Object[] pairs = { "id", "123", "name", "Alice", "age", 30 };
        final Map<String, AttributeValue> arrayItem = DynamoDBExecutor.toItem(pairs);
        assertEquals("123", arrayItem.get("id").s());
        assertEquals("Alice", arrayItem.get("name").s());
        final Map<String, AttributeValueUpdate> arrayUpdate = DynamoDBExecutor.toUpdateItem(new Object[] { "name", "Alice", "age", 30 });
        assertEquals(2, arrayUpdate.size());
        assertEquals("Alice", arrayUpdate.get("name").value().s());
        assertEquals("30", arrayUpdate.get("age").value().n());
    }

    @ParameterizedTest
    @EnumSource(value = NamingPolicy.class, names = { "CAMEL_CASE", "SNAKE_CASE", "SCREAMING_SNAKE_CASE" })
    public void testToItemAndToUpdateItemApplyNamingPolicyAcrossRows(final NamingPolicy policy) {
        final List<Map<String, String>> input = List.of(Map.of("firstName", "Ada"), Map.of("firstName", "Grace"));
        final String key = switch (policy) {
            case CAMEL_CASE -> "firstName";
            case SNAKE_CASE -> "first_name";
            case SCREAMING_SNAKE_CASE -> "FIRST_NAME";
            default -> throw new AssertionError(policy);
        };
        final List<Map<String, AttributeValue>> items = input.stream().map(row -> DynamoDBExecutor.toItem(row, policy)).toList();
        final List<Map<String, AttributeValueUpdate>> updates = input.stream().map(row -> DynamoDBExecutor.toUpdateItem(row, policy)).toList();

        assertEquals(List.of(Map.of(key, AttributeValue.fromS("Ada")), Map.of(key, AttributeValue.fromS("Grace"))), items);
        assertEquals(2, updates.size());
        for (int i = 0; i < updates.size(); i++) {
            assertEquals(items.get(i).get(key), updates.get(i).get(key).value());
            assertEquals(AttributeAction.PUT, updates.get(i).get(key).action());
        }
        assertEquals(List.of(Map.of("firstName", "Ada"), Map.of("firstName", "Grace")), input);
    }

    @Test
    public void testNoChangePolicyKeepsMapKeysVerbatim() {
        final Map<String, Object> raw = new LinkedHashMap<>();
        raw.put("first_name", "Ada");
        raw.put("lastName", "Lovelace");
        assertEquals(List.of("first_name", "lastName"), List.copyOf(DynamoDBExecutor.toItem(raw, NamingPolicy.NO_CHANGE).keySet()));
        assertEquals(List.of("first_name", "lastName"), List.copyOf(DynamoDBExecutor.toUpdateItem(raw, NamingPolicy.NO_CHANGE).keySet()));
    }

    @Test
    public void testToItemAndToUpdateItemPreserveOrderAndMutabilityForLargeMaps() {
        final Map<String, Object> map = new LinkedHashMap<>();
        for (int i = 0; i < 40; i++) {
            map.put("a" + i, i);
        }

        final Map<String, AttributeValue> item = DynamoDBExecutor.toItem(map);
        final Map<String, AttributeValueUpdate> updateItem = DynamoDBExecutor.toUpdateItem(map, NamingPolicy.SCREAMING_SNAKE_CASE);

        assertAll(() -> assertEquals(new ArrayList<>(map.keySet()), new ArrayList<>(item.keySet())), () -> assertEquals("39", item.get("a39").n()),
                () -> assertEquals(40, updateItem.size()), () -> assertEquals("A39", new ArrayList<>(updateItem.keySet()).get(39)),
                () -> assertTrue(DynamoDBExecutor.toItem(new HashMap<>()).isEmpty()),
                () -> assertDoesNotThrow(() -> DynamoDBExecutor.toItem(new HashMap<>()).put("x", AttributeValue.fromS("y"))));
    }

    @Test
    public void testToItemAndToUpdateItemWriteEntityAnnotatedMapSubclassAsMap() {
        final AnnotatedMapRow entity = new AnnotatedMapRow();
        entity.put("id", "a1");
        entity.put("userName", "n");
        final Map<String, AttributeValue> expected = new LinkedHashMap<>();
        expected.put("id", AttributeValue.fromS("a1"));
        expected.put("userName", AttributeValue.fromS("n"));
        final Map<String, AttributeValue> snakeExpected = new LinkedHashMap<>();
        snakeExpected.put("id", AttributeValue.fromS("a1"));
        snakeExpected.put("user_name", AttributeValue.fromS("n"));
        when(mockDynamoDbClient.query(any(QueryRequest.class))).thenReturn(QueryResponse.builder().items(List.of(expected)).build());

        final AnnotatedMapRow readBack = executor.list(QueryRequest.builder().tableName("TestTable").build(), AnnotatedMapRow.class).get(0);
        executor.putItem("TestTable", DynamoDBExecutor.toItem(entity));

        final ArgumentCaptor<PutItemRequest> putCaptor = ArgumentCaptor.forClass(PutItemRequest.class);
        verify(mockDynamoDbClient).putItem(putCaptor.capture());
        final Map<String, AttributeValueUpdate> update = DynamoDBExecutor.toUpdateItem(entity);
        assertAll(() -> assertEquals(expected, DynamoDBExecutor.toItem(entity)),
                () -> assertEquals(snakeExpected, DynamoDBExecutor.toItem(entity, NamingPolicy.SNAKE_CASE)),
                () -> assertEquals(List.of("id", "userName"), new ArrayList<>(update.keySet())),
                () -> assertEquals(AttributeValue.fromS("n"), update.get("userName").value()),
                () -> assertEquals(List.of("id", "user_name"), new ArrayList<>(DynamoDBExecutor.toUpdateItem(entity, NamingPolicy.SNAKE_CASE).keySet())),
                () -> assertEquals(expected, putCaptor.getValue().item()), () -> assertEquals(expected, DynamoDBExecutor.toItem(readBack)));
    }

    @Test
    public void testUnreadableEntityClassIsStillWrittenByToItem() {
        assertEquals(item("id", s("k"), "name", s("Ann")), DynamoDBExecutor.toItem(new JpaStyle("k", "Ann", 0)));
    }

    @Test
    public void testToItemAndToUpdateItemRejectNullArgumentsUnsupportedTypesAndNonStringMapKeys() {
        final TestEntity entity = new TestEntity();
        entity.setId("1");
        final Map<Object, Object> nonStringKey = new HashMap<>();
        nonStringKey.put(1, "a");
        final String suffix = ". Only entity classes with getter/setter methods, Map<String, Object>, or Object[] name-value pairs are supported";

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toItem(null)),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toItem(null, NamingPolicy.CAMEL_CASE)),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toItem(entity, null)),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toUpdateItem(null)),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toUpdateItem(null, NamingPolicy.CAMEL_CASE)),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toUpdateItem(entity, null)),
                () -> assertEquals("Unsupported type: java.lang.String" + suffix,
                        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toUpdateItem("text")).getMessage()),
                () -> assertEquals("Unsupported type: java.lang.Integer" + suffix,
                        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toUpdateItem(5, NamingPolicy.SNAKE_CASE)).getMessage()),
                () -> assertEquals("Unsupported type: java.lang.Integer" + suffix,
                        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toItem(5)).getMessage()),
                () -> assertEquals("Unsupported type: java.lang.String" + suffix,
                        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toItem("text", NamingPolicy.SNAKE_CASE)).getMessage()),
                () -> assertThrows(ClassCastException.class, () -> DynamoDBExecutor.toItem(nonStringKey)),
                () -> assertThrows(ClassCastException.class, () -> DynamoDBExecutor.toItem(nonStringKey, NamingPolicy.SNAKE_CASE)),
                () -> assertThrows(ClassCastException.class, () -> DynamoDBExecutor.toUpdateItem(nonStringKey)),
                () -> assertThrows(ClassCastException.class, () -> DynamoDBExecutor.toUpdateItem(nonStringKey, NamingPolicy.SNAKE_CASE)),
                () -> assertEquals(Map.of("first_name", s("a")), DynamoDBExecutor.toItem(Map.of("firstName", "a"), NamingPolicy.SNAKE_CASE)),
                () -> assertEquals(Map.of("firstName", s("a")), DynamoDBExecutor.toItem(Map.of("firstName", "a"))));
    }

    @Test
    public void testToItemAndToUpdateItemRejectNullAndEmptyAttributeNames() {
        final Map<String, Object> emptyKey = new LinkedHashMap<>();
        emptyKey.put("a", 1);
        emptyKey.put("", 2);
        final Map<String, Object> nullKey = new HashMap<>();
        nullKey.put("a", 1);
        nullKey.put(null, 2);

        for (final NamingPolicy np : POLICIES) {
            assertAll(np.name(), () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toItem(new Object[] { "a", 1, "", 2 }, np)),
                    () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toUpdateItem(new Object[] { "", 2 }, np)),
                    () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toItem(emptyKey, np)),
                    () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toUpdateItem(emptyKey, np)),
                    () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toItem(nullKey, np)),
                    () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toUpdateItem(nullKey, np)));
        }

        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toItem(emptyKey));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toUpdateItem(new Object[] { "", 2 }));

        for (final NamingPolicy np : new NamingPolicy[] { NamingPolicy.SNAKE_CASE, NamingPolicy.SCREAMING_SNAKE_CASE }) {
            assertAll(np.name() + " \"_\"", () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toItem(Map.of("_", 1), np)),
                    () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toUpdateItem(Map.of("_", 1), np)),
                    () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toItem(new Object[] { "_", 1 }, np)),
                    () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toUpdateItem(new Object[] { "_", 1 }, np)));
        }
        assertEquals(List.of("_"), List.copyOf(DynamoDBExecutor.toItem(Map.of("_", 1), NamingPolicy.NO_CHANGE).keySet()));
        assertEquals(List.of("_"), List.copyOf(DynamoDBExecutor.toUpdateItem(new Object[] { "_", 1 }).keySet()));

        final Map<String, AttributeValue> item = DynamoDBExecutor.toItem(new Object[] { "b", 1, "x", null, "userName", "n" }, NamingPolicy.SNAKE_CASE);
        assertEquals(List.of("b", "x", "user_name"), List.copyOf(item.keySet()));
        assertEquals(Boolean.TRUE, item.get("x").nul());

        final Map<String, Object> valid = new LinkedHashMap<>();
        valid.put("b", 1);
        valid.put("userName", null);
        assertEquals(List.of("B", "USER_NAME"), List.copyOf(DynamoDBExecutor.toUpdateItem(valid, NamingPolicy.SCREAMING_SNAKE_CASE).keySet()));
        assertEquals(List.of("b", "userName"), List.copyOf(DynamoDBExecutor.toItem(valid).keySet()));
    }

    // ---- asMap, toMap & toValue ----

    @Test
    public void testAsMapPreservesOrderAndRejectsInvalidKeys() {
        final Map<String, Object> result = DynamoDBExecutor.asMap(7, "number", "name", null, 7, "replacement");
        assertEquals(List.of("7", "name"), List.copyOf(result.keySet()));
        assertEquals("replacement", result.get("7"));
        assertTrue(result.containsKey("name"));
        assertNull(result.get("name"));
        assertNull(DynamoDBExecutor.asMap((Object[]) null));
        assertTrue(DynamoDBExecutor.asMap().isEmpty());
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asMap("name"));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asMap(null, "null key"));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asMap("", "empty key"));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asMap(new Object() {
            @Override
            public String toString() {
                return "";
            }
        }, "empty toString"));

        final Map<String, Object> props = DynamoDBExecutorBase.asProps(new Object[] { "id", "123", "name", "test" });
        assertEquals("123", props.get("id"));
        assertEquals("test", props.get("name"));
    }

    @Test
    public void testToMapDecodesEveryAttributeType() {
        final SdkBytes b1 = SdkBytes.fromByteArray(new byte[] { 1 });
        final SdkBytes b2 = SdkBytes.fromByteArray(new byte[] { 2 });
        final Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("s", AttributeValue.fromS("hello"));
        item.put("emptyS", AttributeValue.fromS(""));
        item.put("n", AttributeValue.fromN("5"));
        item.put("emptyN", AttributeValue.fromN(""));
        item.put("bool", AttributeValue.fromBool(true));
        item.put("nulTrue", AttributeValue.fromNul(true));
        item.put("nulFalse", AttributeValue.builder().nul(false).build());
        item.put("b", AttributeValue.fromB(SdkBytes.fromByteArray(new byte[] { 1, 2, 3 })));
        item.put("bs", AttributeValue.builder().bs(b1, b2).build());
        item.put("ss", AttributeValue.builder().ss("a", "b", "c").build());
        item.put("ns", AttributeValue.builder().ns("1", "2").build());
        item.put("l", AttributeValue.builder().l(AttributeValue.fromS("x"), AttributeValue.fromN("5")).build());
        item.put("m", AttributeValue.fromM(Map.of("child", AttributeValue.fromS("value"))));

        final Map<String, Object> result = DynamoDBExecutor.toMap(item);

        assertEquals("hello", result.get("s"));
        assertEquals("", result.get("emptyS"));
        assertEquals("5", result.get("n"));
        assertEquals("", result.get("emptyN"));
        assertEquals(Boolean.TRUE, result.get("bool"));
        assertNull(result.get("nulTrue"));
        assertEquals(Boolean.FALSE, result.get("nulFalse"));
        assertArrayEquals(new byte[] { 1, 2, 3 }, (byte[]) result.get("b"));
        assertEquals(2, ((List<?>) result.get("bs")).size());
        assertEquals(List.of("a", "b", "c"), result.get("ss"));
        assertEquals(List.of("1", "2"), result.get("ns"));
        assertEquals(List.of("x", "5"), result.get("l"));
        assertEquals(Map.of("child", "value"), result.get("m"));

        assertNull(DynamoDBExecutor.toMap((Map<String, AttributeValue>) null));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toMap(new HashMap<>(), null));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testToMapSetResultsAreMutableDetachedCopies() {
        final Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("ss", AttributeValue.builder().ss("a", "b").build());
        item.put("ns", AttributeValue.builder().ns("1", "2").build());

        final Map<String, Object> result = DynamoDBExecutor.toMap(item);
        final List<String> ss = (List<String>) result.get("ss");
        final List<String> ns = (List<String>) result.get("ns");
        ss.add("c");
        ns.add("3");

        assertEquals(List.of("a", "b", "c"), ss);
        assertEquals(List.of("1", "2", "3"), ns);
        assertEquals(2, item.get("ss").ss().size());
        assertEquals(2, item.get("ns").ns().size());
    }

    @Test
    public void testToMapRowMapRejectingNullValueReportsIllegalArgument() {
        final Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("a", AttributeValue.fromS("x"));
        item.put("gone", AttributeValue.fromNul(true));

        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toMap(item, ConcurrentHashMap::new));
        assertTrue(e.getMessage().contains("gone"), e.getMessage());
        assertTrue(e.getCause() instanceof NullPointerException);

        final Map<String, Object> row = DynamoDBExecutor.toMap(item, LinkedHashMap::new);
        assertEquals(Arrays.asList("a", "gone"), new ArrayList<>(row.keySet()));
        assertNull(row.get("gone"));
    }

    @Test
    public void testToValueEdgeCases() {
        assertNull(DynamoDBExecutor.toValue((AttributeValue) null));
        assertNull(DynamoDBExecutor.toValue(null, null));
        assertNull(DynamoDBExecutor.toValue(null, Object.class));
        assertEquals("42", DynamoDBExecutor.toValue(AttributeValue.fromN("42"), null));
        assertEquals("42", DynamoDBExecutor.toValue(AttributeValue.fromN("42"), Object.class));

        final AttributeValue empty = AttributeValue.builder().build();
        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toValue(empty));
        assertEquals("Unsupported Attribute type: " + empty, ex.getMessage());

        final AttributeValue mockBs = mock(AttributeValue.class);
        when(mockBs.nul()).thenReturn(null);
        when(mockBs.bool()).thenReturn(null);
        when(mockBs.hasBs()).thenReturn(true);
        when(mockBs.bs()).thenReturn(Collections.singletonList(null));
        assertEquals(Collections.singletonList(null), DynamoDBExecutor.toValue(mockBs));

        final Map<String, AttributeValue> item = Map.of("count", AttributeValue.fromN("42"));
        when(mockDynamoDbClient.getItem(any(GetItemRequest.class))).thenReturn(GetItemResponse.builder().item(item).build());
        final GetItemRequest req = GetItemRequest.builder().tableName("T").key(Map.of("id", AttributeValue.fromS("1"))).build();
        assertEquals(42, executor.getItem(req, Integer.class));
    }

    // ---- toEntity ----

    @Test
    public void testToEntityNullEmptyAndBasicResponses() {
        assertNull(DynamoDBExecutor.toEntity((Map<String, AttributeValue>) null, TestEntity.class));
        assertNull(DynamoDBExecutor.toEntity((GetItemResponse) null, TestEntity.class));
        assertNull(DynamoDBExecutor.toEntity(GetItemResponse.builder().build(), TestEntity.class));

        final Map<String, AttributeValue> item = Map.of("id", s("123"), "name", s("test"));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(item, null));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity((Map<String, AttributeValue>) null, null));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(GetItemResponse.builder().item(item).build(), null));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity((GetItemResponse) null, null));

        final TestEntity entity = DynamoDBExecutor.toEntity(GetItemResponse.builder().item(item).build(), TestEntity.class);
        assertEquals("123", entity.getId());
        assertEquals("test", entity.getName());

        final Map<String, AttributeValue> withUnknown = new LinkedHashMap<>();
        withUnknown.put("id", s("1"));
        withUnknown.put("noSuchField", s("x"));
        withUnknown.put("unknown.path", s("val"));
        final TestEntity unknownResult = DynamoDBExecutor.toEntity(withUnknown, TestEntity.class);
        assertEquals("1", unknownResult.getId());
    }

    @Test
    public void testToEntityRejectsMapAndEntityAnnotatedMapSubclasses() {
        final Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("id", s("1"));
        item.put("name", s("x"));
        final Map<String, Object> expectedRow = new LinkedHashMap<>();
        expectedRow.put("id", "1");
        expectedRow.put("name", "x");
        final String reason = " - Map implementations are never treated as beans";
        final String withIdMessage = "Not a bean class: " + EntityMapWithId.class.getCanonicalName() + reason;

        final Object row = DynamoDBExecutor.toList(QueryResponse.builder().items(List.of(item)).build(), EntityMapWithId.class).get(0);

        assertAll(
                () -> assertEquals(withIdMessage,
                        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(item, EntityMapWithId.class)).getMessage()),
                () -> assertEquals(withIdMessage,
                        assertThrows(IllegalArgumentException.class,
                                () -> DynamoDBExecutor.toEntity(GetItemResponse.builder().item(item).build(), EntityMapWithId.class)).getMessage()),
                () -> assertEquals("Not a bean class: " + AnnotatedMapRow.class.getCanonicalName() + reason,
                        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(item, AnnotatedMapRow.class)).getMessage()),
                () -> assertEquals("Not a bean class: java.util.LinkedHashMap" + reason,
                        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(item, LinkedHashMap.class)).getMessage()),
                () -> assertNull(DynamoDBExecutor.toEntity((Map<String, AttributeValue>) null, EntityMapWithId.class)),
                () -> assertNull(DynamoDBExecutor.toEntity(GetItemResponse.builder().build(), EntityMapWithId.class)),
                () -> assertTrue(row instanceof EntityMapWithId, String.valueOf(row)), () -> assertEquals(expectedRow, row));
    }

    @Test
    public void testToEntityBinaryByteBufferAndNativeBinaryContainers() {
        final Map<String, AttributeValue> singleBufItem = new LinkedHashMap<>();
        singleBufItem.put("id", s("1"));
        singleBufItem.put("buf", AttributeValue.fromB(SdkBytes.fromByteArray(new byte[] { 1, 2, 3 })));
        final ByteBufferEntity bufEntity = DynamoDBExecutor.toEntity(singleBufItem, ByteBufferEntity.class);
        assertEquals(0, bufEntity.getBuf().position());
        assertEquals(3, bufEntity.getBuf().remaining());
        assertArrayEquals(new byte[] { 1, 2, 3 }, DynamoDBExecutor.toItem(bufEntity).get("buf").b().asByteArray());

        final AttributeValue emptyList = AttributeValue.fromL(List.of());
        final AttributeValue emptyMap = AttributeValue.fromM(Map.of());
        final BinaryContainerEntity emptyEntity = DynamoDBExecutor.toEntity(Map.of("bytes", emptyList, "buffers", emptyList, "byteArray", emptyList,
                "bufferArray", emptyList, "bufferSet", emptyList, "byteMap", emptyMap, "bufferMap", emptyMap), BinaryContainerEntity.class);
        assertTrue(emptyEntity.getBytes().isEmpty());
        assertTrue(emptyEntity.getBuffers().isEmpty());
        assertEquals(0, emptyEntity.getByteArray().length);
        assertEquals(0, emptyEntity.getBufferArray().length);
        assertTrue(emptyEntity.getBufferSet().isEmpty());
        assertTrue(emptyEntity.getByteMap().isEmpty());
        assertTrue(emptyEntity.getBufferMap().isEmpty());

        final AttributeValue binary = AttributeValue.fromB(SdkBytes.fromByteArray(new byte[] { 4, 5 }));
        final AttributeValue missing = AttributeValue.fromNul(true);
        final AttributeValue empty = AttributeValue.fromB(SdkBytes.fromByteArray(new byte[0]));
        final AttributeValue binaryList = AttributeValue.fromL(List.of(binary, missing, empty));
        final AttributeValue binaryMap = AttributeValue.fromM(Map.of("7", binary, "8", missing, "9", empty));
        final Map<String, AttributeValue> listMapItem = new LinkedHashMap<>();
        listMapItem.put("bytes", binaryList);
        listMapItem.put("buffers", binaryList);
        listMapItem.put("byteArray", binaryList);
        listMapItem.put("bufferArray", binaryList);
        listMapItem.put("byteMap", binaryMap);
        listMapItem.put("bufferMap", binaryMap);

        final BinaryContainerEntity entity = DynamoDBExecutor.toEntity(listMapItem, BinaryContainerEntity.class);
        assertArrayEquals(new byte[] { 4, 5 }, entity.getBytes().get(0));
        assertEquals(ByteBuffer.wrap(new byte[] { 4, 5 }), entity.getBuffers().get(0));
        assertNull(entity.getBytes().get(1));
        assertNull(entity.getBuffers().get(1));
        assertArrayEquals(new byte[0], entity.getBytes().get(2));
        assertEquals(0, entity.getBuffers().get(2).remaining());
        assertArrayEquals(new byte[] { 4, 5 }, entity.getByteArray()[0]);
        assertNull(entity.getByteArray()[1]);
        assertArrayEquals(new byte[0], entity.getByteArray()[2]);
        assertEquals(ByteBuffer.wrap(new byte[] { 4, 5 }), entity.getBufferArray()[0]);
        assertNull(entity.getBufferArray()[1]);
        assertEquals(0, entity.getBufferArray()[2].remaining());
        assertArrayEquals(new byte[] { 4, 5 }, entity.getByteMap().get(7));
        assertNull(entity.getByteMap().get(8));
        assertArrayEquals(new byte[0], entity.getByteMap().get(9));
        assertEquals(ByteBuffer.wrap(new byte[] { 4, 5 }), entity.getBufferMap().get("7"));
        assertNull(entity.getBufferMap().get("8"));
        assertEquals(0, entity.getBufferMap().get("9").remaining());

        final ByteBuffer source = ByteBuffer.wrap(new byte[] { 9, 1, 2, -3, 8 }).asReadOnlyBuffer();
        source.position(1);
        source.limit(4);
        final AttributeValue binarySet = AttributeValue.fromBs(List.of(SdkBytes.fromByteBuffer(source)));
        final Map<String, AttributeValue> bsItem = new LinkedHashMap<>();
        for (final String name : List.of("bytes", "buffers", "byteArray", "bufferArray", "bufferSet", "rawValues", "rawArray")) {
            bsItem.put(name, binarySet);
        }
        final BinaryContainerEntity bsEntity = DynamoDBExecutor.toEntity(bsItem, BinaryContainerEntity.class);
        final byte[] expected = { 1, 2, -3 };
        assertArrayEquals(expected, bsEntity.getBytes().get(0));
        assertEquals(ByteBuffer.wrap(expected), bsEntity.getBuffers().get(0));
        assertArrayEquals(expected, bsEntity.getByteArray()[0]);
        assertEquals(ByteBuffer.wrap(expected), bsEntity.getBufferArray()[0]);
        assertEquals(Set.of(ByteBuffer.wrap(expected)), bsEntity.getBufferSet());
        assertEquals(1, source.position());
        assertEquals(4, source.limit());
        assertEquals(0, bsEntity.getBuffers().get(0).position());
        assertEquals(0, bsEntity.getBufferArray()[0].position());
        assertArrayEquals(expected, (byte[]) bsEntity.getRawValues().get(0));
        assertArrayEquals(expected, (byte[]) bsEntity.getRawArray()[0]);
    }

    @Test
    public void testToEntityStringArrayPropertiesRoundTripAndHandleNonJsonText() {
        final StringArrayEntity source = new StringArrayEntity();
        source.setId("1");
        source.setTags(new String[] { "a", "b,c" });
        source.setValues(new Object[] { "x", 1 });
        source.setNames(new CharSequence[] { "n" });

        final Map<String, AttributeValue> item = DynamoDBExecutor.toItem(source);
        assertEquals("[\"a\", \"b,c\"]", item.get("tags").s());

        final StringArrayEntity read = DynamoDBExecutor.toEntity(item, StringArrayEntity.class);
        assertArrayEquals(new String[] { "a", "b,c" }, read.getTags());
        assertArrayEquals(new Object[] { "x", 1 }, read.getValues());
        assertArrayEquals(new CharSequence[] { "n" }, read.getNames());

        assertEquals(0, DynamoDBExecutor.toEntity(Map.of("tags", s("[]")), StringArrayEntity.class).getTags().length);
        assertArrayEquals(new String[] { "plain, text" }, DynamoDBExecutor.toEntity(Map.of("tags", s("plain, text")), StringArrayEntity.class).getTags());

        final Map<String, AttributeValue> bracketed = new LinkedHashMap<>();
        bracketed.put("tags", s("[a] and [b]"));
        bracketed.put("values", s("[\"unterminated]"));
        final StringArrayEntity bracketedResult = DynamoDBExecutor.toEntity(bracketed, StringArrayEntity.class);
        assertArrayEquals(new String[] { "[a] and [b]" }, bracketedResult.getTags());
        assertArrayEquals(new Object[] { "[\"unterminated]" }, bracketedResult.getValues());
        assertArrayEquals(new String[] { "[x] [y]" }, N.convert(s("[x] [y]"), String[].class));
    }

    @Test
    public void testToEntityTypedCollectionsAvoidHeapPollutionAndObjectMapPreservesByteArray() {
        final Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("id", s("u1"));
        item.put("tags", AttributeValue.builder().ns("1", "2", "3").build());
        item.put("scores", AttributeValue.builder().l(n("10"), n("20")).build());
        item.put("ratings", AttributeValue.fromM(Map.of("a", n("7"), "b", n("8"))));

        final TypedCollectionEntity result = DynamoDBExecutor.toEntity(item, TypedCollectionEntity.class);
        assertEquals("u1", result.getId());
        assertEquals(Set.of(1L, 2L, 3L), result.getTags());
        for (final Long tag : result.getTags()) {
            assertEquals(Long.class, tag.getClass());
        }
        assertEquals(List.of(10, 20), result.getScores());
        for (final Integer score : result.getScores()) {
            assertEquals(Integer.class, score.getClass());
        }
        assertEquals(Map.of("a", 7L, "b", 8L), result.getRatings());
        for (final Long rating : result.getRatings().values()) {
            assertEquals(Long.class, rating.getClass());
        }

        final byte[] blob = new byte[] { 1, 2, -3 };
        final Map<String, AttributeValue> nested = new LinkedHashMap<>();
        nested.put("blob", AttributeValue.fromB(SdkBytes.fromByteArray(blob)));
        nested.put("name", s("n1"));
        final TypedCollectionEntity withAttrs = DynamoDBExecutor.toEntity(Map.of("id", s("u1"), "attrs", m(nested)), TypedCollectionEntity.class);
        assertEquals("n1", withAttrs.getAttrs().get("name"));
        assertEquals(byte[].class, withAttrs.getAttrs().get("blob").getClass());
        assertArrayEquals(blob, (byte[]) withAttrs.getAttrs().get("blob"));
    }

    @Test
    public void testToEntitiesEmptyTableMapReturnsEmptyMap() {
        assertTrue(DynamoDBExecutor.toEntities(Map.of(), TestEntity.class).isEmpty());
        assertTrue(DynamoDBExecutor.toEntities((Map<String, List<Map<String, AttributeValue>>>) null, TestEntity.class).isEmpty());
    }

    @Test
    public void testToEntityReadOnlyInheritedPropertyAttributeIsSkipped() {
        final ReadOnlyPropSubEntity source = new ReadOnlyPropSubEntity();
        source.setId("id-1");
        source.setName("n");

        final Map<String, AttributeValue> item = DynamoDBExecutor.toItem(source);
        assertEquals("computed:id-1", item.get("computed").s());

        final ReadOnlyPropSubEntity result = DynamoDBExecutor.toEntity(item, ReadOnlyPropSubEntity.class);
        assertEquals("id-1", result.getId());
        assertEquals("n", result.getName());
        assertEquals("computed:id-1", result.getComputed());

        when(mockDynamoDbClient.getItem(any(GetItemRequest.class))).thenReturn(GetItemResponse.builder().item(item).build());
        final ReadOnlyPropSubEntity fromMapper = executor.mapper(ReadOnlyPropSubEntity.class).getItem(source);
        assertEquals("n", fromMapper.getName());
        assertEquals("computed:id-1", fromMapper.getComputed());
    }

    @Test
    public void testRecordHelperAttributeThatCannotBeConvertedIsIgnoredAtTopLevelAndNested() {
        final Rec expected = new Rec("i", 3);
        final List<Executable> checks = new ArrayList<>();

        unconvertibleValues().forEach((kind, value) -> {
            final Map<String, AttributeValue> recMap = recItem(value);
            final AttributeValue nested = m(recMap);
            checks.add(() -> assertEquals(expected, DynamoDBExecutor.toEntity(recMap, Rec.class), kind + " through toEntity"));
            checks.add(() -> assertEquals(List.of(expected), DynamoDBExecutor.toList(QueryResponse.builder().items(List.of(recMap)).build(), Rec.class),
                    kind + " through the row reader"));
            checks.add(() -> assertEquals(expected, DynamoDBExecutor.toEntity(Map.of("rec", nested), Box.class).getRec(), kind + " in M"));
            checks.add(() -> assertEquals(List.of(expected),
                    DynamoDBExecutor.toEntity(Map.of("recs", AttributeValue.fromL(List.of(nested))), Box.class).getRecs(), kind + " in L"));
            checks.add(() -> assertEquals(Map.of("k", expected), DynamoDBExecutor.toEntity(Map.of("recMap", m(Map.of("k", nested))), Box.class).getRecMap(),
                    kind + " in M of M"));
        });

        assertAll(checks);
    }

    @Test
    public void testComputedGetterOfImmutableAndBuilderBeansIsWrittenAndIgnoredOnRead() {
        final Map<String, AttributeValue> written = DynamoDBExecutor.toItem(new Imm("i", 3));
        final Map<String, AttributeValue> stale = new LinkedHashMap<>(written);
        stale.put("when", s("not-a-date"));

        final Map<String, AttributeValue> builtItem = new LinkedHashMap<>();
        builtItem.put("when", m(Map.of("x", s("y"))));
        builtItem.put("id", s("i"));
        final Built built = DynamoDBExecutor.toEntity(builtItem, Built.class);

        assertAll(() -> assertEquals(Set.of("id", "n", "when"), written.keySet()), () -> assertEquals("2020-01-02", written.get("when").s()), () -> {
            final Imm read = DynamoDBExecutor.toEntity(stale, Imm.class);
            assertEquals("i", read.getId());
            assertEquals(3, read.getN());
        }, () -> assertEquals(3, DynamoDBExecutor.toEntity(Map.of("imm", m(stale)), Box.class).getImm().getN()), () -> assertEquals("i", built.getId()),
                () -> assertEquals(LocalDate.of(2020, 1, 2), built.getWhen()),
                () -> assertEquals(Map.of("id", s("i"), "when", s("2020-01-02")), DynamoDBExecutor.toItem(built)));
    }

    @Test
    public void testDottedAttributeThroughOrToUnbuiltPropertyIsIgnored() {
        final Map<String, AttributeValue> throughHelper = new LinkedHashMap<>();
        throughHelper.put("info.day", s("not-a-date"));
        throughHelper.put("id", s("i"));

        final Map<String, AttributeValue> toHelperOfExisting = new LinkedHashMap<>();
        toHelperOfExisting.put("rec", m(Map.of("id", s("i"), "n", n("3"))));
        toHelperOfExisting.put("rec.when", s("not-a-date"));

        assertAll(() -> assertEquals(new RecWithBeanHelper("i"), DynamoDBExecutor.toEntity(throughHelper, RecWithBeanHelper.class)),
                () -> assertEquals(new Rec("i", 3), DynamoDBExecutor.toEntity(toHelperOfExisting, Box.class).getRec()),
                () -> assertNull(DynamoDBExecutor.toEntity(Map.of("rec.when", s("not-a-date")), Box.class).getRec()),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(Map.of("rec.n", n("3")), Box.class)),
                () -> assertEquals(LocalDate.of(2021, 3, 4),
                        DynamoDBExecutor.toEntity(Map.of("info.day", s("2021-03-04")), LiveHolder.class).getInfo().getDay()));
    }

    @Test
    public void testDottedAttributeThroughNullReadOnlyPropertyIsIgnoredWithoutCreatingEmptyChild() {
        final Map<String, AttributeValue> dotted = item("id", s("x"), "info.a", s("A"));
        final Map<String, AttributeValue> undecodable = item("id", s("x"), "info.n", s("not-a-number"));

        assertAll(() -> assertEquals("x", DynamoDBExecutor.toEntity(dotted, NullHolder.class).getId()),
                () -> assertEquals("x", DynamoDBExecutor.toEntity(undecodable, NullHolder.class).getId()),
                () -> assertEquals("x", DynamoDBExecutor.toList(QueryResponse.builder().items(List.of(dotted)).build(), NullHolder.class).get(0).getId()),
                () -> assertEquals("x", DynamoDBExecutor.toEntity(item("child", m(dotted)), Outer.class).getChild().getId()),
                () -> assertEquals("x", DynamoDBExecutor.toEntity(item("id", s("x"), "info", m(item("a", s("A")))), NullHolder.class).getId()),
                () -> assertNull(DynamoDBExecutor.toEntity(item("child.info.a", s("A")), Outer.class).getChild()),
                () -> assertNull(DynamoDBExecutor.toEntity(item("child.info.n", s("invalid")), Outer.class).getChild()),
                () -> assertEquals("x", DynamoDBExecutor.toEntity(item("child.id", s("x"), "child.info.a", s("A")), Outer.class).getChild().getId()));
    }

    @Test
    public void testDottedPathThroughCollectionPropertyHandlesMutableBuilderAndNullReadOnlyPaths() {
        final Map<String, AttributeValue> collectionPath = Map.of("addresses.city", s("Paris"));
        final Map<String, AttributeValue> roList = item("id", s("x"), "roListNull.a", s("A"));
        final Map<String, AttributeValue> roBox = item("id", s("x"), "roBoxNull.items.a", s("A"));
        final Map<String, AttributeValue> roBoxUndecodable = item("id", s("x"), "roBoxNull.items.n", s("not-a-number"));
        final Map<String, AttributeValue> inElement = item("id", s("x"), "mids", AttributeValue.fromL(List.of(m(item("s", s("first"))))), "mids.roBox.items.a",
                s("A"));

        assertAll(() -> {
            final List<Address> addresses = DynamoDBExecutor.toEntity(collectionPath, MutableBook.class).getAddresses();
            assertEquals(1, addresses.size());
            assertEquals("Paris", addresses.get(0).getCity());
        }, () -> {
            final List<Address> addresses = DynamoDBExecutor.toEntity(collectionPath, BuiltBook.class).getAddresses();
            assertEquals(1, addresses.size());
            assertEquals("Paris", addresses.getFirst().getCity());
        }, () -> assertEquals("Lyon", DynamoDBExecutor.toEntity(Map.of("main.city", s("Lyon")), BuiltBook.class).getMain().getCity()),
                () -> assertEquals("Paris", DynamoDBExecutor.toList(List.of(collectionPath), BuiltBook.class).getFirst().getAddresses().getFirst().getCity()),
                () -> assertEquals("x", DynamoDBExecutor.toEntity(roList, CollHolder.class).getId()),
                () -> assertEquals("x", DynamoDBExecutor.toEntity(roBox, CollHolder.class).getId()),
                () -> assertEquals("x", DynamoDBExecutor.toEntity(roBoxUndecodable, CollHolder.class).getId()),
                () -> assertEquals("first", DynamoDBExecutor.toEntity(inElement, CollHolder.class).getMids().get(0).getS()),
                () -> assertEquals("x", DynamoDBExecutor.toList(QueryResponse.builder().items(List.of(roBox)).build(), CollHolder.class).get(0).getId()),
                () -> assertEquals("x", DynamoDBExecutor.toEntity(item("h", m(roList)), CollWrap.class).getH().getId()), () -> {
                    final CollHolder read = DynamoDBExecutor.toEntity(item("id", s("x"), "m2.roBox.items.a", s("A")), CollHolder.class);
                    assertEquals("x", read.getId());
                    assertNull(read.getM2());
                }, () -> {
                    final CollHolder read = DynamoDBExecutor.toEntity(item("box.items.a", s("A"), "box.items.n", n("7")), CollHolder.class);
                    assertEquals(1, read.getBox().getItems().size());
                    assertEquals("A", read.getBox().getItems().get(0).getA());
                    assertEquals(7, read.getBox().getItems().get(0).getN());
                }, () -> {
                    final BuiltBox read = DynamoDBExecutor.toEntity(item("id", s("x"), "box.items.a", s("A"), "box.items.n", n("7")), BuiltBox.class);
                    assertEquals("x", read.getId());
                    assertEquals("A", read.getBox().getItems().get(0).getA());
                    assertEquals(7, read.getBox().getItems().get(0).getN());
                    final BuiltBox direct = DynamoDBExecutor.toEntity(item("id", s("x"), "items.a", s("A"), "items.n", n("7")), BuiltBox.class);
                    assertEquals(1, direct.getItems().size());
                    assertEquals("A", direct.getItems().getFirst().getA());
                    assertEquals(7, direct.getItems().getFirst().getN());
                }, () -> {
                    final CollHolder read = DynamoDBExecutor.toEntity(item("id", s("x"), "mids.roBox.items.n", s("invalid")), CollHolder.class);
                    assertEquals("x", read.getId());
                    assertNull(read.getMids());
                    final CollHolder withSibling = DynamoDBExecutor.toEntity(item("mids.s", s("first"), "mids.roBox.items.a", s("A")), CollHolder.class);
                    assertEquals("first", withSibling.getMids().getFirst().getS());
                });
    }

    // ---- toList & readRow ----

    @Test
    public void testReadRowNullAndDefaultTarget() {
        assertNull(DynamoDBExecutor.readRow((Map<String, AttributeValue>) null, null));
        assertEquals(0, DynamoDBExecutor.readRow((Map<String, AttributeValue>) null, int.class));
        assertNull(DynamoDBExecutor.readRow((GetItemResponse) null, null));
        assertEquals(0, DynamoDBExecutor.readRow(GetItemResponse.builder().build(), int.class));

        final Object[] values = DynamoDBExecutor.readRow(Map.of("id", s("Ada")), null);
        assertEquals(1, values.length);
        assertEquals("Ada", values[0]);
    }

    @Test
    @SuppressWarnings({ "unchecked", "rawtypes" })
    public void testToListRowShapesAndOffsets() {
        final QueryResponse entityQr = QueryResponse.builder().items(List.of(Map.of("id", s("1")), Map.of("id", s("2")), Map.of("id", s("3")))).build();
        final List<TestEntity> allEntities = DynamoDBExecutor.toList(entityQr, TestEntity.class);
        assertEquals(List.of("1", "2", "3"), allEntities.stream().map(TestEntity::getId).toList());
        assertEquals(List.of("2", "3"), DynamoDBExecutor.toList(entityQr, 1, 2, TestEntity.class).stream().map(TestEntity::getId).toList());

        final List<Map<String, Object>> offsetMaps = DynamoDBExecutor.toList(entityQr, 1, 2, Clazz.ofMap(String.class, Object.class));
        assertEquals(List.of("2", "3"), offsetMaps.stream().map(row -> row.get("id")).toList());

        final ScanResponse scanResponse = ScanResponse.builder().items(List.of(Map.of("id", s("a")), Map.of("id", s("b")), Map.of("id", s("c")))).build();
        assertEquals(List.of("a", "b", "c"), DynamoDBExecutor.toList(scanResponse, TestEntity.class).stream().map(TestEntity::getId).toList());
        assertEquals(List.of("b"), DynamoDBExecutor.toList(scanResponse, 1, 1, TestEntity.class).stream().map(TestEntity::getId).toList());

        final Map<String, AttributeValue> twoCol = new LinkedHashMap<>();
        twoCol.put("a", s("x"));
        twoCol.put("b", s("y"));
        final QueryResponse twoColQr = QueryResponse.builder().items(List.of(twoCol)).build();

        assertEquals(2, DynamoDBExecutor.toList(twoColQr, Object[].class).get(0).length);
        assertEquals(2, DynamoDBExecutor.toList(twoColQr, (Class<List>) (Class) List.class).get(0).size());
        assertEquals("x", DynamoDBExecutor.toList(twoColQr, (Class<Map>) (Class) Map.class).get(0).get("a"));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toList(twoColQr, String.class));

        final QueryResponse singleColQr = QueryResponse.builder().items(List.of(Map.of("v", s("hello")))).build();
        assertEquals(List.of("hello"), DynamoDBExecutor.toList(singleColQr, String.class));
    }

    @Test
    public void testToListValidatesNegativeOffsetAndCount() {
        final List<Map<String, AttributeValue>> items = List.of(Map.of("id", s("Ada")));
        final IllegalArgumentException negativeOffset = assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toList(items, -1, 1, String.class));
        final IllegalArgumentException negativeCount = assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toList(items, 0, -1, String.class));

        assertEquals("'offset' and 'count' can't be negative: -1, 1", negativeOffset.getMessage());
        assertEquals("'offset' and 'count' can't be negative: 0, -1", negativeCount.getMessage());

        final QueryResponse emptyQuery = QueryResponse.builder().build();
        final ScanResponse emptyScan = ScanResponse.builder().build();
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toList(emptyQuery, -1, 1, TestEntity.class));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toList((QueryResponse) null, 0, -1, TestEntity.class));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toList(emptyScan, -1, 1, TestEntity.class));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toList((ScanResponse) null, 0, -1, TestEntity.class));
    }

    @Test
    public void testToListHandlesNoItemsEmptyItemsAndAttributeLessItems() {
        assertEquals(List.of(), DynamoDBExecutor.toList((QueryResponse) null, TestEntity.class));
        assertEquals(List.of(), DynamoDBExecutor.toList((QueryResponse) null, 0, 10, TestEntity.class));
        assertEquals(List.of(), DynamoDBExecutor.toList(QueryResponse.builder().build(), TestEntity.class));
        assertEquals(List.of(), DynamoDBExecutor.toList(QueryResponse.builder().items(List.of()).build(), TestEntity.class));
        assertEquals(List.of(), DynamoDBExecutor.toList((ScanResponse) null, TestEntity.class));
        assertEquals(List.of(), DynamoDBExecutor.toList((ScanResponse) null, 0, 10, TestEntity.class));
        assertEquals(List.of(), DynamoDBExecutor.toList(ScanResponse.builder().build(), String.class));
        assertEquals(List.of(), DynamoDBExecutor.toList(ScanResponse.builder().items(new ArrayList<>()).build(), Map.class));

        final List<Map<String, AttributeValue>> items = new ArrayList<>();
        items.add(Map.of("id", s("1")));
        items.add(null);
        final QueryResponse queryResponse = QueryResponse.builder().items(items).build();
        final ScanResponse scanResponse = ScanResponse.builder().items(items).build();

        final List<TestEntity> beans = DynamoDBExecutor.toList(queryResponse, TestEntity.class);
        assertEquals(2, beans.size());
        assertEquals("1", beans.get(0).getId());
        assertNotNull(beans.get(1));
        assertNull(beans.get(1).getId());

        assertEquals(List.of(Map.of("id", "1"), Map.of()), DynamoDBExecutor.toList(scanResponse, Map.class));
        assertEquals(0, DynamoDBExecutor.toList(queryResponse, Object[].class).get(1).length);
        assertEquals(List.of(), DynamoDBExecutor.toList(queryResponse, List.class).get(1));
        assertEquals(List.of("1"), DynamoDBExecutor.toList(queryResponse, 0, 1, String.class));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toList(queryResponse, String.class)).getMessage()
                .contains("the row has 0 columns"));

        final Dataset dataset = DynamoDBExecutor.extractData(queryResponse);
        assertEquals(2, dataset.size());
        assertEquals("1", dataset.get(0, 0));
        assertNull(dataset.get(1, 0));
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testRawWrapperRowsHoldNaturalScalarContainerAndEmptyNullValues() {
        final List<Executable> checks = new ArrayList<>();

        for (final Class<?> wrapper : RAW_WRAPPERS) {
            final String name = wrapper.getName();

            checks.add(() -> assertEquals("x", rawWrapperRow(s("x"), wrapper), name));
            checks.add(() -> assertEquals("5", rawWrapperRow(n("5"), wrapper), name));
            checks.add(() -> assertSame(Boolean.TRUE, rawWrapperRow(AttributeValue.fromBool(true), wrapper), name));
            checks.add(() -> {
                final Object bytes = rawWrapperRow(binary(), wrapper);
                assertSame(byte[].class, bytes.getClass(), name);
                assertArrayEquals(SAMPLE_BYTES, (byte[]) bytes, name);
            });
            checks.add(() -> {
                final Object list = rawWrapperRow(AttributeValue.fromL(List.of(s("x"), n("1"), AttributeValue.fromBool(false))), wrapper);
                assertSame(ArrayList.class, list.getClass(), name);
                assertEquals(List.of("x", "1", false), list, name);
            });
            checks.add(() -> {
                final Object map = rawWrapperRow(m(Map.of("k", s("x"), "inner", m(Map.of("b", AttributeValue.fromBool(true))))), wrapper);
                assertSame(LinkedHashMap.class, map.getClass(), name);
                assertEquals(Map.of("k", "x", "inner", Map.of("b", true)), map, name);
            });
            checks.add(() -> {
                final Object strings = rawWrapperRow(AttributeValue.fromSs(List.of("a", "b")), wrapper);
                assertSame(ArrayList.class, strings.getClass(), name);
                assertEquals(List.of("a", "b"), strings, name);
            });
            checks.add(() -> assertEquals(List.of("1", "2"), rawWrapperRow(AttributeValue.fromNs(List.of("1", "2")), wrapper), name));
            checks.add(() -> {
                final List<?> binaries = (List<?>) rawWrapperRow(
                        AttributeValue.fromBs(List.of(SdkBytes.fromByteArray(new byte[] { 1 }), SdkBytes.fromByteArray(new byte[] { 2, 3 }))), wrapper);
                assertEquals(2, binaries.size(), name);
                assertArrayEquals(new byte[] { 1 }, (byte[]) binaries.get(0), name);
                assertArrayEquals(new byte[] { 2, 3 }, (byte[]) binaries.get(1), name);
            });
        }

        final AttributeValue nul = AttributeValue.fromNul(true);
        final QueryResponse response = QueryResponse.builder().items(List.of(Map.of("v", nul))).build();
        checks.add(() -> assertEquals(Optional.empty(), DynamoDBExecutor.toValue(nul, Optional.class)));
        checks.add(() -> assertEquals(u.Optional.empty(), DynamoDBExecutor.toValue(nul, u.Optional.class)));
        checks.add(() -> assertFalse(DynamoDBExecutor.toValue(nul, u.Nullable.class).isPresent()));
        checks.add(() -> assertNull(DynamoDBExecutor.toValue(nul, Holder.class).value()));
        checks.add(() -> assertEquals(Optional.empty(), DynamoDBExecutor.toList(response, Optional.class).get(0)));
        checks.add(() -> assertFalse(DynamoDBExecutor.toList(response, u.Nullable.class).get(0).isPresent()));
        checks.add(() -> assertNull(DynamoDBExecutor.toList(response, Holder.class).get(0).value()));

        assertAll(checks);
    }

    // ---- extractData ----

    @Test
    public void testExtractDataFromQueryAndScanResponses() {
        final QueryResponse queryResponse = QueryResponse.builder()
                .items(List.of(Map.of("id", s("1"), "name", s("Test1")), Map.of("id", s("2"), "name", s("Test2")), Map.of("id", s("3"), "name", s("Test3"))))
                .build();
        final ScanResponse scanResponse = ScanResponse.builder().items(queryResponse.items()).build();

        final Dataset fullQuery = DynamoDBExecutor.extractData(queryResponse);
        assertEquals(3, fullQuery.size());
        assertTrue(fullQuery.containsColumn("id"));
        assertTrue(fullQuery.containsColumn("name"));
        assertEquals(2, DynamoDBExecutor.extractData(queryResponse, 0, 2).size());

        final Dataset fullScan = DynamoDBExecutor.extractData(scanResponse);
        assertEquals(3, fullScan.size());
        assertTrue(fullScan.containsColumn("id"));
        assertEquals(1, DynamoDBExecutor.extractData(scanResponse, 1, 1).size());

        assertEquals(0, DynamoDBExecutor.extractData(QueryResponse.builder().items(new ArrayList<>()).build()).size());
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.extractData(queryResponse, -1, 1));
    }

    @Test
    public void testExtractDataNullResponseThrowsIllegalArgumentException() {
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.extractData((QueryResponse) null));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.extractData((QueryResponse) null, 0, 1));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.extractData((ScanResponse) null));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.extractData((ScanResponse) null, 0, 1));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.extractData((QueryResponse) null, -1, 1)).getMessage()
                .contains("queryResult"));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.extractData((ScanResponse) null, 0, -1)).getMessage()
                .contains("scanResult"));
    }

    @Test
    public void testExtractDataReturnsMutableIndependentDatasets() {
        final QueryResponse queryResponse = QueryResponse.builder()
                .items(List.of(Map.of("id", s("1"), "name", s("Test1")), Map.of("id", s("2"), "name", s("Test2"))))
                .build();
        final ScanResponse scanResponse = ScanResponse.builder().items(queryResponse.items()).build();

        final Dataset first = DynamoDBExecutor.extractData(queryResponse);
        final Dataset second = DynamoDBExecutor.extractData(queryResponse);
        final Dataset scanned = DynamoDBExecutor.extractData(scanResponse);

        final int idColumn = first.getColumnIndex("id");
        final int nameColumn = first.getColumnIndex("name");
        final Object[] newRow = new Object[2];
        newRow[idColumn] = "3";
        newRow[nameColumn] = "Test3";

        assertFalse(first.isFrozen());
        first.set(0, idColumn, "changed");
        first.addRow(newRow);
        first.addColumn("extra", List.of("x", "y", "z"));

        assertEquals(3, first.size());
        assertEquals("changed", first.get(0, idColumn));
        assertEquals("3", first.get(2, idColumn));
        assertEquals(3, first.columnCount());

        assertEquals(2, second.size());
        assertEquals("1", second.get(0, second.getColumnIndex("id")));
        assertEquals(2, second.columnCount());
        assertEquals(List.of("1", "2"), second.getColumn("id"));
        assertEquals(List.of("1", "2"), scanned.getColumn("id"));
        assertFalse(scanned.isFrozen());
        scanned.set(1, scanned.getColumnIndex("name"), "other");
        assertEquals("Test2", second.get(1, second.getColumnIndex("name")));
    }

    @Test
    public void testExtractDataItemsWithoutAttributesHaveNoRowsUnlessAnItemHasOne() {
        final QueryResponse allEmpty = QueryResponse.builder().items(List.of(new HashMap<>(), new HashMap<>())).build();
        final QueryResponse mixed = QueryResponse.builder().items(List.of(Map.of("a", s("x")), new HashMap<>())).build();
        final ScanResponse scanAllEmpty = ScanResponse.builder().items(List.of(new HashMap<>())).build();
        when(mockDynamoDbClient.query(any(QueryRequest.class))).thenReturn(allEmpty);

        final Dataset mixedDataset = DynamoDBExecutor.extractData(mixed);

        assertAll(() -> assertEquals(0, DynamoDBExecutor.extractData(allEmpty).size()),
                () -> assertEquals(0, DynamoDBExecutor.extractData(scanAllEmpty, 0, 1).size()),
                () -> assertEquals(0, executor.query(QueryRequest.builder().tableName("TestTable").build()).size()),
                () -> assertEquals(2, DynamoDBExecutor.toList(allEmpty, Map.class).size()), () -> assertEquals(2, mixedDataset.size()),
                () -> assertEquals(Arrays.asList("x", null), new ArrayList<>(mixedDataset.getColumn("a"))));
    }

    // ---- Helpers ----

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
        return AttributeValue.fromB(SdkBytes.fromByteArray(SAMPLE_BYTES.clone()));
    }

    private static Map<String, AttributeValue> item(final Object... namesAndValues) {
        final Map<String, AttributeValue> result = new LinkedHashMap<>();
        for (int i = 0; i < namesAndValues.length; i += 2) {
            result.put((String) namesAndValues[i], (AttributeValue) namesAndValues[i + 1]);
        }
        return result;
    }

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
        final Map<String, AttributeValue> result = new LinkedHashMap<>();
        result.put("id", s("i"));
        result.put("when", when);
        result.put("n", n("3"));
        result.put("label", s("stored-label"));
        return result;
    }

    @SuppressWarnings("rawtypes")
    private static Object wrapperContent(final Object wrapper) {
        if (wrapper instanceof final Optional optional) {
            return optional.orElse(null);
        } else if (wrapper instanceof final u.Optional optional) {
            return optional.orElseNull();
        } else if (wrapper instanceof final u.Nullable nullable) {
            assertTrue(nullable.isPresent(), "a Nullable row of a non-NULL attribute is present");
            return nullable.orElseNull();
        }
        return ((Holder) wrapper).value();
    }

    private static Object rawWrapperRow(final AttributeValue value, final Class<?> rowClass) {
        final Object viaList = DynamoDBExecutor.toList(QueryResponse.builder().items(List.of(Map.of("v", value))).build(), rowClass).get(0);
        final Object viaValue = DynamoDBExecutor.toValue(value, rowClass);

        assertSame(rowClass, viaList.getClass());
        assertSame(rowClass, viaValue.getClass());
        assertTrue(Objects.deepEquals(listsAsArrays(wrapperContent(viaList)), listsAsArrays(wrapperContent(viaValue))),
                "toList vs toValue for " + rowClass.getName());
        return wrapperContent(viaList);
    }

    private static Object listsAsArrays(final Object value) {
        return value instanceof final List<?> list ? list.toArray() : value;
    }

    // ---- Fixtures ----

    public static final class BlankKeyValue {
        @Override
        public String toString() {
            return "";
        }
    }

    public static class BinaryKeyEntity {
        @Id
        private byte[] id;

        public byte[] getId() {
            return id;
        }

        public void setId(final byte[] id) {
            this.id = id;
        }
    }

    @Entity
    public static class AnnotatedMapRow extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }

    @Entity
    public static class EntityMapWithId extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;

        @Id
        private String id;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }
    }

    public static class StringArrayEntity {
        private String id;
        private String[] tags;
        private Object[] values;
        private CharSequence[] names;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String[] getTags() {
            return tags;
        }

        public void setTags(final String[] tags) {
            this.tags = tags;
        }

        public Object[] getValues() {
            return values;
        }

        public void setValues(final Object[] values) {
            this.values = values;
        }

        public CharSequence[] getNames() {
            return names;
        }

        public void setNames(final CharSequence[] names) {
            this.names = names;
        }
    }

    public static class BinaryContainerEntity {
        private List<byte[]> bytes;
        private List<ByteBuffer> buffers;
        private byte[][] byteArray;
        private ByteBuffer[] bufferArray;
        private Set<ByteBuffer> bufferSet;
        private Map<Integer, byte[]> byteMap;
        private Map<String, ByteBuffer> bufferMap;
        private List<Object> rawValues;
        private Object[] rawArray;

        public List<byte[]> getBytes() {
            return bytes;
        }

        public void setBytes(final List<byte[]> bytes) {
            this.bytes = bytes;
        }

        public List<ByteBuffer> getBuffers() {
            return buffers;
        }

        public void setBuffers(final List<ByteBuffer> buffers) {
            this.buffers = buffers;
        }

        public byte[][] getByteArray() {
            return byteArray;
        }

        public void setByteArray(final byte[][] byteArray) {
            this.byteArray = byteArray;
        }

        public ByteBuffer[] getBufferArray() {
            return bufferArray;
        }

        public void setBufferArray(final ByteBuffer[] bufferArray) {
            this.bufferArray = bufferArray;
        }

        public Set<ByteBuffer> getBufferSet() {
            return bufferSet;
        }

        public void setBufferSet(final Set<ByteBuffer> bufferSet) {
            this.bufferSet = bufferSet;
        }

        public Map<Integer, byte[]> getByteMap() {
            return byteMap;
        }

        public void setByteMap(final Map<Integer, byte[]> byteMap) {
            this.byteMap = byteMap;
        }

        public Map<String, ByteBuffer> getBufferMap() {
            return bufferMap;
        }

        public void setBufferMap(final Map<String, ByteBuffer> bufferMap) {
            this.bufferMap = bufferMap;
        }

        public List<Object> getRawValues() {
            return rawValues;
        }

        public void setRawValues(final List<Object> rawValues) {
            this.rawValues = rawValues;
        }

        public Object[] getRawArray() {
            return rawArray;
        }

        public void setRawArray(final Object[] rawArray) {
            this.rawArray = rawArray;
        }
    }

    private static class ByteBufferEntity {
        private String id;
        private ByteBuffer buf;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public ByteBuffer getBuf() {
            return buf;
        }

        public void setBuf(final ByteBuffer buf) {
            this.buf = buf;
        }
    }

    @Entity
    public static class ReadOnlyPropBaseEntity {
        @Id
        private String id;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getComputed() {
            return "computed:" + id;
        }
    }

    @Table(name = "TestTable")
    public static class ReadOnlyPropSubEntity extends ReadOnlyPropBaseEntity {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class Address {
        private String city;

        public String getCity() {
            return city;
        }

        public void setCity(final String city) {
            this.city = city;
        }
    }

    public static class MutableBook {
        private List<Address> addresses;

        public List<Address> getAddresses() {
            return addresses;
        }

        public void setAddresses(final List<Address> addresses) {
            this.addresses = addresses;
        }
    }

    public static final class BuiltBook {
        private final Address main;
        private final List<Address> addresses;

        BuiltBook(final Address main, final List<Address> addresses) {
            this.main = main;
            this.addresses = addresses;
        }

        public Address getMain() {
            return main;
        }

        public List<Address> getAddresses() {
            return addresses;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private Address main;
            private List<Address> addresses;

            public Builder main(final Address main) {
                this.main = main;
                return this;
            }

            public Builder addresses(final List<Address> addresses) {
                this.addresses = addresses;
                return this;
            }

            public BuiltBook build() {
                return new BuiltBook(main, addresses);
            }
        }
    }
}
