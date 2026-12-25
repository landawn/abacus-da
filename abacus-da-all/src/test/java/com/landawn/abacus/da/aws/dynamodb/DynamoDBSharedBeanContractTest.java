/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.aws.dynamodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;

import com.amazonaws.services.dynamodbv2.AmazonDynamoDBClient;
import com.amazonaws.services.dynamodbv2.model.AttributeAction;
import com.amazonaws.services.dynamodbv2.model.AttributeValue;
import com.amazonaws.services.dynamodbv2.model.AttributeValueUpdate;
import com.amazonaws.services.dynamodbv2.model.QueryResult;
import com.landawn.abacus.annotation.AccessFieldByMethod;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.annotation.ReadOnly;
import com.landawn.abacus.da.BoundedBeanFixtures;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.Sdk;
import com.landawn.abacus.da.aws.dynamodb.v2.AsyncDynamoDBExecutor;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.util.Beans;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;

import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemResponse;

/**
 * Shared cross-SDK (v1 and v2) contracts for attribute naming, read-only and directional property rules,
 * bounded generic beans, {@code @Entity} Map subclasses, record/builder/immutable targets, and nested generic bindings.
 */
public class DynamoDBSharedBeanContractTest {

    private static final String DIRECTION_JSON = "{\"id\":\"1\",\"computed\":\"stored\"}";

    // ---- Attribute name precedence, ambiguity, and key reuse ----

    @Test
    void storedColumnNamesTakePrecedenceOverDirectAndCaseFoldedPropertyMatches() {
        assertRoundTrip(new Mirrored("key", "label"), NamingPolicy.CAMEL_CASE);
        assertRoundTrip(new CaseColumns("first", "second"), NamingPolicy.CAMEL_CASE);
        assertRoundTrip(new Alias("key", "name", "label"), NamingPolicy.SCREAMING_SNAKE_CASE);
        assertRoundTrip(new Renamed("key", "label"), NamingPolicy.SNAKE_CASE);
    }

    @Test
    void nativeMapAttributesUseColumnNamesWhileJsonElementsUsePropertyNames() {
        final Map<String, String> names = Map.of("id", "key", "label", "text");
        for (final Sdk sdk : Sdk.values()) {
            final Nested result = sdk.read(Map.of("direct", names, "elements", List.of(names)), Nested.class);
            assertEquals(new Mirrored("text", "key"), result.direct());
            assertEquals(List.of(new Mirrored("key", "text")), result.elements());
        }
    }

    @Test
    void nestedNativeBeansResolveCaseSensitiveColumnsBeforeFoldedMatches() {
        final Map<String, String> names = Map.of("UPC", "first", "upc", "second");
        final CaseColumns pair = new CaseColumns("first", "second");
        final CaseGroups expected = new CaseGroups(pair, List.of(pair), Optional.of(pair), Map.of("a", pair));
        for (final Sdk sdk : Sdk.values()) {
            assertEquals(expected,
                    sdk.read(Map.of("direct", names, "entries", List.of(names), "wrapped", names, "indexed", Map.of("a", names)), CaseGroups.class));
        }
    }

    @Test
    void nullPropertiesAndDistinctNamesCannotHideAmbiguousAttributesOrOverwrite() {
        for (final Object entity : List.of(new Shadowed("key", null), new Alias("key", "name", null), new Alias("key", null, "label"))) {
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toItem(entity, NamingPolicy.SNAKE_CASE));
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toUpdateItem(entity, NamingPolicy.SNAKE_CASE));
            assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(entity, NamingPolicy.SNAKE_CASE));
            assertThrows(IllegalArgumentException.class,
                    () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toUpdateItem(entity, NamingPolicy.SNAKE_CASE));
        }
        assertRoundTrip(new Alias("key", "name", null), NamingPolicy.CAMEL_CASE);

        final NamingPolicy policy = NamingPolicy.SNAKE_CASE;
        for (final Object entity : List.of(Map.of("userName", "first", "user_name", "second"), new Object[] { "userName", "first", "user_name", "second" },
                new Alias("id", "first", "second"))) {
            assertTrue(assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toItem(entity, policy)).getMessage().contains("user_name"));
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toUpdateItem(entity, policy));
            assertTrue(assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(entity, policy))
                    .getMessage()
                    .contains("user_name"));
            assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toUpdateItem(entity, policy));
        }

        final Object[] pairs = { "userName", "first", "age", 10, "userName", "second" };
        final var legacy = DynamoDBExecutor.toItem(pairs, NamingPolicy.SNAKE_CASE);
        final var modern = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(pairs, NamingPolicy.SNAKE_CASE);
        assertEquals(List.of("user_name", "age"), List.copyOf(legacy.keySet()));
        assertEquals(List.of("user_name", "age"), List.copyOf(modern.keySet()));
        assertEquals("second", legacy.get("user_name").getS());
        assertEquals("second", modern.get("user_name").s());
    }

    @Test
    void aReadOnlyColumnMustNotBeDecodedAsTheSameNamedWritableProperty() {
        for (final Sdk sdk : Sdk.values()) {
            final ReadOnlyAlias result = sdk.read(Map.of("id", "not a number", "key", "7"), ReadOnlyAlias.class);
            assertEquals(7L, result.getId());
            assertEquals("computed", result.getLabel());
        }
    }

    @Test
    void mappersRejectAmbiguousNonKeyColumnsAndReuseValidatedRenamedKeys() {
        final AmazonDynamoDBClient legacy = mock(AmazonDynamoDBClient.class);
        final DynamoDbClient sync = mock(DynamoDbClient.class);
        final DynamoDbAsyncClient async = mock(DynamoDbAsyncClient.class);
        when(async.updateItem(any(UpdateItemRequest.class))).thenReturn(CompletableFuture.completedFuture(UpdateItemResponse.builder().build()));

        try (DynamoDBExecutor first = new DynamoDBExecutor(legacy);
             com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor second = new com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor(sync);
             AsyncDynamoDBExecutor third = second.async(async)) {
            assertThrows(IllegalArgumentException.class, () -> first.mapper(Alias.class, "users", NamingPolicy.SNAKE_CASE));
            assertThrows(IllegalArgumentException.class, () -> second.mapper(Alias.class, "users", NamingPolicy.SNAKE_CASE));
            assertThrows(IllegalArgumentException.class, () -> third.mapper(Alias.class, "users", NamingPolicy.SNAKE_CASE));
            first.mapper(Alias.class, "users", NamingPolicy.CAMEL_CASE);
            second.mapper(Alias.class, "users", NamingPolicy.CAMEL_CASE);
            third.mapper(Alias.class, "users", NamingPolicy.CAMEL_CASE);

            first.mapper(Key.class, "users", NamingPolicy.CAMEL_CASE).updateItem(new AliasedKey());
            second.mapper(Key.class, "users", NamingPolicy.CAMEL_CASE).updateItem(new AliasedKey());
            third.mapper(Key.class, "users", NamingPolicy.CAMEL_CASE).updateItem(new AliasedKey()).join();
        }

        verify(legacy).shutdown();
        verify(sync).close();
        verify(async).close();

        final AttributeValue key = new AttributeValue("first");
        verify(legacy).updateItem("users", Map.of("id", key), Map.of("external_id", new AttributeValueUpdate(key, AttributeAction.PUT)));
        final ArgumentCaptor<UpdateItemRequest> updates = ArgumentCaptor.forClass(UpdateItemRequest.class);
        verify(sync).updateItem(updates.capture());
        verify(async).updateItem(updates.capture());
        for (final UpdateItemRequest request : updates.getAllValues()) {
            assertEquals(List.of("id"), List.copyOf(request.key().keySet()));
            assertEquals("first", request.key().get("id").s());
            assertEquals(List.of("external_id"), List.copyOf(request.attributeUpdates().keySet()));
            assertEquals("PUT", request.attributeUpdates().get("external_id").actionAsString());
            assertEquals(request.key().get("id"), request.attributeUpdates().get("external_id").value());
        }
    }

    // ---- Read-only properties and JsonXmlField.Direction exposure ----

    @Test
    void directionBeansCarryExpectedPropInfoFlags() {
        final ParserUtil.PropInfo readOnly = ParserUtil.getBeanInfo(DeserializeOnlyReadOnlyBean.class).getPropInfo("computed");
        final ParserUtil.PropInfo writable = ParserUtil.getBeanInfo(SerializeOnlyWritableBean.class).getPropInfo("computed");

        assertAll(() -> assertTrue(readOnly.isReadOnlyProperty), () -> assertEquals(JsonXmlField.Direction.DESERIALIZE_ONLY, readOnly.jsonXmlExpose),
                () -> assertFalse(writable.isReadOnlyProperty), () -> assertEquals(JsonXmlField.Direction.SERIALIZE_ONLY, writable.jsonXmlExpose));
    }

    @ParameterizedTest
    @EnumSource(Sdk.class)
    void readOnlyAndDirectionalPropertiesFollowMappingContextRules(final Sdk sdk) {
        final Map<String, Object> inner = Map.of("id", "1", "computed", "stored");

        assertAll(() -> {
            final MethodAccessBean bean = sdk.read(inner, MethodAccessBean.class);
            assertEquals("1", bean.getId());
            assertEquals("default", bean.getComputed());
        }, () -> {
            final ReadOnlyOuter outer = sdk.read(Map.of("inner", inner), ReadOnlyOuter.class);
            assertEquals("1", outer.getInner().getId());
            assertEquals("default", outer.getInner().getComputed());
            assertNull(outer.getList());
        }, () -> {
            final ReadOnlyOuter outer = sdk.read(Map.of("list", List.of(inner)), ReadOnlyOuter.class);
            assertEquals("1", outer.getList().get(0).getId());
            assertEquals("default", outer.getList().get(0).getComputed());
        }, () -> {
            final DeserializeOnlyReadOnlyBean bean = sdk.read(inner, DeserializeOnlyReadOnlyBean.class);
            assertEquals("1", bean.getId());
            assertEquals("default", bean.getComputed());
        }, () -> {
            final DirectionOuter outer = sdk.read(Map.of("ro", inner), DirectionOuter.class);
            assertEquals("1", outer.getRo().getId());
            assertEquals("default", outer.getRo().getComputed());
        }, () -> {
            final DirectionOuter outer = sdk.read(Map.of("roList", List.of(inner)), DirectionOuter.class);
            assertEquals("1", outer.getRoList().get(0).getId());
            assertEquals("default", outer.getRoList().get(0).getComputed());
        }, () -> assertThrows(UnsupportedOperationException.class, () -> sdk.read(Map.of("ro", DIRECTION_JSON), DirectionOuter.class)),
                () -> assertEquals("stored", sdk.read(inner, SerializeOnlyWritableBean.class).getComputed()),
                () -> assertEquals("stored", sdk.read(Map.of("so", inner), DirectionOuter.class).getSo().getComputed()), () -> {
                    final DirectionOuter outer = sdk.read(Map.of("soList", List.of(inner)), DirectionOuter.class);
                    assertEquals("1", outer.getSoList().get(0).getId());
                    assertEquals("default", outer.getSoList().get(0).getComputed());
                }, () -> {
                    final DirectionOuter outer = sdk.read(Map.of("so", DIRECTION_JSON), DirectionOuter.class);
                    assertEquals("1", outer.getSo().getId());
                    assertEquals("default", outer.getSo().getComputed());
                });
    }

    // ---- Bounded generic beans ----

    @ParameterizedTest
    @EnumSource(Sdk.class)
    void openBoundedGenericPositionsConvertToEnclosingAndSuppliedBounds(final Sdk sdk) {
        final BoundedBeanFixtures.Box<?, ?> box = sdk.read(Map.of("box", Map.of("key", List.of("11"), "value", List.of("12"))),
                BoundedBeanFixtures.Holder.class).box;
        assertAll(() -> assertEquals(List.of(11L), box.key), () -> assertEquals(List.of(12L), box.value));

        final BoundedBeanFixtures.Root root = sdk.read(Map.of("inner", Map.of("child", Map.of("zipCodeSaved", "02134"))), BoundedBeanFixtures.Root.class);
        assertEquals("02134", assertInstanceOf(BoundedBeanFixtures.Address.class, root.inner.child).zip);
    }

    // ---- @Entity Map subclasses ----

    @Test
    void entityAnnotatedMapPropertiesAndElementsReadAsMapsInEveryContext() {
        final Map<String, Object> fields = Map.of("map", Map.of("a", "x", "n", 1), "maps", List.of(Map.of("a", "x", "n", 1)));

        assertAll(() -> assertTrue(Beans.isBeanClass(EntityMap.class)), () -> assertFalse(N.typeOf(EntityMap.class).isBean()),
                () -> assertTrue(N.typeOf(EntityMap.class).isMap()), () -> assertEntityMaps(Sdk.V1.read(fields, EntityMapHolder.class), "v1 item"),
                () -> assertEntityMaps(Sdk.V1.read(Map.of("direct", fields), EntityMapOuter.class).getDirect(), "v1 direct bean"),
                () -> assertEntityMaps(Sdk.V1.read(Map.of("list", List.of(fields)), EntityMapOuter.class).getList().get(0), "v1 JSON-context bean"),
                () -> assertEntityMaps(Sdk.V2.read(fields, EntityMapHolder.class), "v2 item"),
                () -> assertEntityMaps(Sdk.V2.read(Map.of("direct", fields), EntityMapOuter.class).getDirect(), "v2 direct bean"),
                () -> assertEntityMaps(Sdk.V2.read(Map.of("list", List.of(fields)), EntityMapOuter.class).getList().get(0), "v2 JSON-context bean"),
                () -> DynamoDBExecutorBase.checkDatasetRowType(EntityMap.class));
    }

    // ---- Records, builders, immutable beans, and getter-only entity fields ----

    @Test
    void recordBuilderAndAllPropertiesConstructorTargetsBuildWithoutNoArgsConstructor() {
        final Map<String, AttributeValue> inner = Map.of("x", n("5"), "y", s("s"));
        final Map<String, AttributeValue> item = Map.of("id", s("i"), "inner", new AttributeValue().withM(inner));
        final RecordOuter expected = new RecordOuter("i", new RecordInner(5, "s"));
        final Map<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue> v2Item = Map.of("id", v2(s("i")), "inner",
                software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromM(Map.of("x", v2(n("5")), "y", v2(s("s")))));

        final Map<String, AttributeValue> builtItem = Map.of("id", s("i"), "count", n("3"), "nested", new AttributeValue().withM(Map.of("x", n("9"))));
        final Map<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue> v2BuiltItem = Map.of("id", v2(s("i")), "count", v2(n("3")));

        assertAll(() -> assertEquals(expected, DynamoDBExecutor.toEntity(item, RecordOuter.class)),
                () -> assertEquals(List.of(expected), DynamoDBExecutor.toList(new QueryResult().withItems(List.of(item)), RecordOuter.class)),
                () -> assertEquals(expected, com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(v2Item, RecordOuter.class)),
                () -> assertEquals(List.of(expected),
                        com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toList(QueryResponse.builder().items(List.of(v2Item)).build(),
                                RecordOuter.class)),
                () -> assertEquals(new RecordInner(5, "s"),
                        DynamoDBExecutor.toEntity(Map.of("inner", new AttributeValue().withM(inner)), BeanWithRecord.class).getInner()),
                () -> {
                    final BuiltBean built = DynamoDBExecutor.toEntity(builtItem, BuiltBean.class);
                    assertEquals("i", built.getId());
                    assertEquals(3, built.getCount());
                    assertEquals(9, built.getNested().getX());
                }, () -> assertEquals(3, com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(v2BuiltItem, BuiltBean.class).getCount()), () -> {
                    final AllPropertiesBean bean = DynamoDBExecutor.toEntity(Map.of("id", s("i"), "count", n("3")), AllPropertiesBean.class);
                    assertEquals("i", bean.getId());
                    assertEquals(3, bean.getCount());
                }, () -> assertEquals(3, com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(v2BuiltItem, AllPropertiesBean.class).getCount()),
                () -> assertThrows(RuntimeException.class, () -> DynamoDBExecutor.toEntity(Map.of("id", s("i")), PartialConstructorBean.class)));
    }

    @Test
    void dottedPathsThroughRecordsBuildersAndMutableNestedBeansFollowConstructionRules() {
        final Map<String, AttributeValue> recordThenPath = new LinkedHashMap<>();
        recordThenPath.put("inner", new AttributeValue().withM(Map.of("x", n("1"), "y", s("a"))));
        recordThenPath.put("inner.x", n("5"));

        assertAll(
                () -> assertTrue(assertThrows(IllegalArgumentException.class,
                        () -> DynamoDBExecutor.toEntity(Map.of("id", s("i"), "inner.x", n("5")), RecordOuter.class)).getMessage().contains("RecordInner")),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(Map.of("inner.x", n("5")), BeanWithRecord.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(Map.of("id", v2(s("i")), "inner.x", v2(n("5"))),
                                RecordOuter.class)),
                () -> assertEquals(7, DynamoDBExecutor.toEntity(Map.of("id", s("i"), "nested.x", n("7")), OuterWithBean.class).nested().getX()),
                () -> assertEquals("i", DynamoDBExecutor.toEntity(Map.of("id", s("i"), "nested.x", n("7")), OuterWithBean.class).id()),
                () -> assertThrows(ClassCastException.class, () -> DynamoDBExecutor.toEntity(recordThenPath, BeanWithRecord.class)),
                () -> assertEquals(7, DynamoDBExecutor.toEntity(Map.of("id", s("i"), "nested.x", n("7")), BuiltBean.class).getNested().getX()),
                () -> assertEquals(7,
                        com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(Map.of("id", v2(s("i")), "nested.x", v2(n("7"))), BuiltBean.class)
                                .getNested()
                                .getX()),
                () -> {
                    final BuiltBean built = DynamoDBExecutor.toEntity(Map.of("id", s("i"), "missing.x", n("7")), BuiltBean.class);
                    assertEquals("i", built.getId());
                    assertNull(built.getNested());
                });
    }

    @Test
    void recordGetterHelperAndEntityFieldBackedOrComputedGettersFollowPropertyRules() {
        final Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("id", s("i"));
        item.put("n", n("3"));
        final Map<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue> v2Item = new LinkedHashMap<>();
        v2Item.put("id", v2(s("i")));
        v2Item.put("n", v2(n("3")));
        final RecordWithGetterHelper record = new RecordWithGetterHelper("i", 3);
        final Map<String, AttributeValue> written = DynamoDBExecutor.toItem(record);
        final Map<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue> v2Written = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor
                .toItem(record);
        final Map<String, AttributeValue> otherLabel = new LinkedHashMap<>(written);
        otherLabel.put("label", s("stored-by-someone-else"));

        final Map<String, AttributeValue> fieldItem = new LinkedHashMap<>();
        fieldItem.put("id", s("i"));
        fieldItem.put("code", s("stored"));
        fieldItem.put("label", s("stored"));
        final Map<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue> v2FieldItem = new LinkedHashMap<>();
        v2FieldItem.put("id", v2(s("i")));
        v2FieldItem.put("code", v2(s("stored")));
        v2FieldItem.put("label", v2(s("stored")));
        final EntityWithFieldBackedGetter fieldBacked = new EntityWithFieldBackedGetter();
        fieldBacked.setId("i");
        final EntityWithComputedGetter computed = new EntityWithComputedGetter();
        computed.setId("i");
        final PlainWithFieldBackedGetter plain = new PlainWithFieldBackedGetter();
        plain.setId("i");

        assertAll(() -> assertEquals(Set.of("id", "n", "label"), written.keySet()), () -> assertEquals(Set.of("id", "n", "label"), v2Written.keySet()),
                () -> assertEquals("i#3", written.get("label").getS()), () -> assertEquals("i#3", v2Written.get("label").s()),
                () -> assertEquals(record, DynamoDBExecutor.toEntity(item, RecordWithGetterHelper.class)),
                () -> assertEquals(record, com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(v2Item, RecordWithGetterHelper.class)),
                () -> assertEquals(record, DynamoDBExecutor.toEntity(written, RecordWithGetterHelper.class)),
                () -> assertEquals(record, com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(v2Written, RecordWithGetterHelper.class)),
                () -> assertEquals(List.of(record), DynamoDBExecutor.toList(new QueryResult().withItems(List.of(written)), RecordWithGetterHelper.class)),
                () -> assertEquals(List.of(record),
                        com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toList(QueryResponse.builder().items(List.of(v2Written)).build(),
                                RecordWithGetterHelper.class)),
                () -> assertEquals("i#3", DynamoDBExecutor.toEntity(otherLabel, RecordWithGetterHelper.class).getLabel()),
                () -> assertEquals(new RecordInner(3, "s"), DynamoDBExecutor.toEntity(Map.of("x", n("3"), "y", s("s")), RecordInner.class)),
                () -> assertEquals(Set.of("id", "code"), DynamoDBExecutor.toItem(fieldBacked).keySet()),
                () -> assertEquals(Set.of("id", "code"), com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(fieldBacked).keySet()),
                () -> assertEquals("stored", DynamoDBExecutor.toEntity(fieldItem, EntityWithFieldBackedGetter.class).getCode()),
                () -> assertEquals("stored",
                        com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(v2FieldItem, EntityWithFieldBackedGetter.class).getCode()),
                () -> assertEquals(Set.of("id", "label"), DynamoDBExecutor.toItem(computed).keySet()),
                () -> assertEquals("L-i", DynamoDBExecutor.toEntity(fieldItem, EntityWithComputedGetter.class).getLabel()),
                () -> assertEquals("L-i",
                        com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(v2FieldItem, EntityWithComputedGetter.class).getLabel()),
                () -> assertEquals(Set.of("id"), DynamoDBExecutor.toItem(plain).keySet()),
                () -> assertEquals(Set.of("id"), com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(plain).keySet()),
                () -> assertEquals("default", DynamoDBExecutor.toEntity(fieldItem, PlainWithFieldBackedGetter.class).getCode()), () -> assertEquals("default",
                        com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(v2FieldItem, PlainWithFieldBackedGetter.class).getCode()));
    }

    // ---- Nested generic bindings and binary containers ----

    @Test
    void nestedGenericContainersAndBindingsRetainTypesAcrossBothSdks() {
        final AttributeValue legacyNumbers = new AttributeValue().withM(Map.of("7", new AttributeValue().withNS("11", "12")));
        final var v2Numbers = software.amazon.awssdk.services.dynamodb.model.AttributeValue
                .fromM(Map.of("7", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromNs(List.of("11", "12"))));
        assertEquals(Map.of(7, List.of(11L, 12L)), DynamoDBExecutor.toEntity(Map.of("numbers", legacyNumbers), NestedContainerEntity.class).getNumbers());
        assertEquals(Map.of(7, List.of(11L, 12L)),
                com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(Map.of("numbers", v2Numbers), NestedContainerEntity.class).getNumbers());

        final AttributeValue legacyLeaves = new AttributeValue().withL(new AttributeValue().withM(Map.of("value", n("11"))));
        final var v2Leaves = software.amazon.awssdk.services.dynamodb.model.AttributeValue
                .fromL(List.of(software.amazon.awssdk.services.dynamodb.model.AttributeValue
                        .fromM(Map.of("value", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromN("11")))));
        assertEquals(11L, DynamoDBExecutor.toEntity(Map.of("genericLeaves", legacyLeaves), NestedContainerEntity.class).getGenericLeaves().get(0).getValue());
        assertEquals(11L,
                com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(Map.of("genericLeaves", v2Leaves), NestedContainerEntity.class)
                        .getGenericLeaves()
                        .get(0)
                        .getValue());

        final AttributeValue legacyJsonLeaves = new AttributeValue().withL(s("{\"value\":11}"));
        final var v2JsonLeaves = software.amazon.awssdk.services.dynamodb.model.AttributeValue
                .fromL(List.of(software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("{\"value\":11}")));
        assertEquals(11L,
                DynamoDBExecutor.toEntity(Map.of("genericLeaves", legacyJsonLeaves), NestedContainerEntity.class).getGenericLeaves().get(0).getValue());
        assertEquals(11L,
                com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(Map.of("genericLeaves", v2JsonLeaves), NestedContainerEntity.class)
                        .getGenericLeaves()
                        .get(0)
                        .getValue());

        final NestedContainerEntity original = new NestedContainerEntity();
        final GenericLeaf<Long> leaf = new GenericLeaf<>();
        leaf.setValue(11L);
        original.setGenericNumberLeaf(leaf);
        assertEquals(11L, DynamoDBExecutor.toEntity(DynamoDBExecutor.toItem(original), NestedContainerEntity.class).getGenericNumberLeaf().getValue());
        assertEquals(11L,
                com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor
                        .toEntity(com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(original), NestedContainerEntity.class)
                        .getGenericNumberLeaf()
                        .getValue());

        final Map<String, AttributeValue> legacyKeys = Map.of("beanKeys", new AttributeValue().withM(Map.of("{\"value\":11}", s("payload"))), "listKeys",
                new AttributeValue().withM(Map.of("[11]", s("payload"))), "genericArrays", new AttributeValue().withL(s("[{\"value\":11}]")));
        assertParameterizedKeysAndArrays(DynamoDBExecutor.toEntity(legacyKeys, NestedContainerEntity.class));

        final var v2Keys = Map.of("beanKeys",
                software.amazon.awssdk.services.dynamodb.model.AttributeValue
                        .fromM(Map.of("{\"value\":11}", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("payload"))),
                "listKeys",
                software.amazon.awssdk.services.dynamodb.model.AttributeValue
                        .fromM(Map.of("[11]", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("payload"))),
                "genericArrays", software.amazon.awssdk.services.dynamodb.model.AttributeValue
                        .fromL(List.of(software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("[{\"value\":11}]"))));
        assertParameterizedKeysAndArrays(com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(v2Keys, NestedContainerEntity.class));
    }

    @ParameterizedTest
    @EnumSource(Sdk.class)
    void nestedBinaryContainersAndGenericBinaryBindingsPreserveValuesAcrossSdks(final Sdk sdk) {
        final ByteBuffer source = sourceBuffer();
        final Map<String, Object> binaryLeaf = Map.of("buffer", source, "bytes", source);
        final NestedContainerEntity nestedBean = sdk.read(Map.of("leaf", binaryLeaf, "leaves", List.of(binaryLeaf)), NestedContainerEntity.class);
        assertBinaryLeaf(nestedBean.getLeaf());
        assertBinaryLeaf(nestedBean.getLeaves().get(0));

        final NestedContainerEntity rawContainers = sdk.read(Map.of("arrays", List.of(List.of(source)), "rawLists", List.of(List.of(source)), "rawMaps",
                List.of(Map.of("blob", source)), "objects", List.of(Map.of("blob", source)), "keyedObjects", Map.of("7", source)), NestedContainerEntity.class);
        if (sdk == Sdk.V1) {
            assertEquals(source, assertInstanceOf(ByteBuffer.class, rawContainers.getArrays().get(0)[0]));
            assertEquals(source, assertInstanceOf(ByteBuffer.class, rawContainers.getRawLists().get(0).get(0)));
            assertEquals(source, assertInstanceOf(ByteBuffer.class, rawContainers.getRawMaps().get(0).get("blob")));
            assertEquals(source, assertInstanceOf(ByteBuffer.class, rawContainers.getObjects().get(0).get("blob")));
            assertEquals(source, assertInstanceOf(ByteBuffer.class, rawContainers.getKeyedObjects().get(7)));
        } else {
            final byte[] expected = { 1, 2, -3 };
            assertArrayEquals(expected, assertInstanceOf(byte[].class, rawContainers.getArrays().get(0)[0]));
            assertArrayEquals(expected, assertInstanceOf(byte[].class, rawContainers.getRawLists().get(0).get(0)));
            assertArrayEquals(expected, assertInstanceOf(byte[].class, rawContainers.getRawMaps().get(0).get("blob")));
            assertArrayEquals(expected, assertInstanceOf(byte[].class, rawContainers.getObjects().get(0).get("blob")));
            assertArrayEquals(expected, assertInstanceOf(byte[].class, rawContainers.getKeyedObjects().get(7)));
        }

        final List<Object> values = java.util.Arrays.asList(source, null, ByteBuffer.allocate(0));
        assertTypedBinaryValues(sdk.read(Map.of("buffers", Map.of("7", values), "bytes", List.of(values)), NestedContainerEntity.class));

        final Map<String, Object> genericBinaryLeaf = Map.of("value", source);
        assertGenericBinaryValues(sdk.read(Map.of("genericBytes", List.of(genericBinaryLeaf), "genericBuffers", List.of(genericBinaryLeaf), "genericByteLeaf",
                genericBinaryLeaf, "genericBufferLeaf", genericBinaryLeaf), NestedContainerEntity.class));

        assertEquals(1, source.position());
        assertEquals(4, source.limit());
    }

    // ---- Helpers & fixtures ----

    private static void assertRoundTrip(final Object entity, final NamingPolicy policy) {
        final var legacy = DynamoDBExecutor.toItem(entity, policy);
        final var modern = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(entity, policy);
        assertEquals(entity, DynamoDBExecutor.toEntity(legacy, entity.getClass()));
        assertEquals(entity, com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(modern, entity.getClass()));
    }

    private static void assertEntityMaps(final EntityMapHolder holder, final String context) {
        final Map<String, Object> expected = new LinkedHashMap<>();
        expected.put("a", "x");
        expected.put("n", "1");

        assertAll(context, () -> assertSame(EntityMap.class, holder.getMap().getClass()), () -> assertEquals(expected, holder.getMap()),
                () -> assertEquals(1, holder.getMaps().size()), () -> assertSame(EntityMap.class, holder.getMaps().get(0).getClass()),
                () -> assertEquals(expected, holder.getMaps().get(0)));
    }

    private static AttributeValue s(final String value) {
        return new AttributeValue(value);
    }

    private static AttributeValue n(final String value) {
        return new AttributeValue().withN(value);
    }

    private static software.amazon.awssdk.services.dynamodb.model.AttributeValue v2(final AttributeValue v1) {
        return v1.getN() != null ? software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromN(v1.getN())
                : software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS(v1.getS());
    }

    private static ByteBuffer sourceBuffer() {
        final ByteBuffer result = ByteBuffer.wrap(new byte[] { 9, 1, 2, -3, 8 }).asReadOnlyBuffer();
        result.position(1);
        result.limit(4);
        return result;
    }

    private static void assertTypedBinaryValues(final NestedContainerEntity entity) {
        final List<ByteBuffer> buffers = entity.getBuffers().get(7);
        assertEquals(ByteBuffer.wrap(new byte[] { 1, 2, -3 }), buffers.get(0));
        assertEquals(3, buffers.get(0).remaining());
        assertNull(buffers.get(1));
        assertEquals(0, buffers.get(2).remaining());
        final List<byte[]> bytes = entity.getBytes().get(0);
        assertArrayEquals(new byte[] { 1, 2, -3 }, bytes.get(0));
        assertNull(bytes.get(1));
        assertArrayEquals(new byte[0], bytes.get(2));
    }

    private static void assertBinaryLeaf(final BinaryLeaf leaf) {
        assertEquals(ByteBuffer.wrap(new byte[] { 1, 2, -3 }), leaf.getBuffer());
        assertArrayEquals(new byte[] { 1, 2, -3 }, leaf.getBytes());
    }

    private static void assertGenericBinaryValues(final NestedContainerEntity entity) {
        assertArrayEquals(new byte[] { 1, 2, -3 }, entity.getGenericBytes().get(0).getValue());
        assertEquals(ByteBuffer.wrap(new byte[] { 1, 2, -3 }), entity.getGenericBuffers().get(0).getValue());
        assertArrayEquals(new byte[] { 1, 2, -3 }, entity.getGenericByteLeaf().getValue());
        assertEquals(ByteBuffer.wrap(new byte[] { 1, 2, -3 }), entity.getGenericBufferLeaf().getValue());
    }

    private static void assertParameterizedKeysAndArrays(final NestedContainerEntity entity) {
        assertEquals(11L, entity.getBeanKeys().keySet().iterator().next().getValue());
        assertEquals(List.of(11L), entity.getListKeys().keySet().iterator().next());
        assertEquals(11L, entity.getGenericArrays().get(0)[0].getValue());
        assertEquals("payload", entity.getBeanKeys().values().iterator().next());
        assertEquals("payload", entity.getListKeys().values().iterator().next());
    }

    @Id("id")
    public interface Key {
        String getId();

        void setId(String id);
    }

    @AccessFieldByMethod
    public static class AliasedKey implements Key {
        @Column(name = "external_id")
        private String id = "first";

        @Override
        public String getId() {
            final String result = id;
            id = "second";
            return result;
        }

        @Override
        public void setId(final String id) {
            this.id = id;
        }
    }

    public record Shadowed(@Id String id, @Column(name = "id") String label) {
    }

    public record Alias(@Id String id, String userName, @Column(name = "user_name") String alias) {
    }

    public record Mirrored(@Id @Column(name = "label") String id, @ReadOnly @Column(name = "id") String label) {
    }

    public record CaseColumns(@Column(name = "UPC") String first, @Column(name = "upc") String second) {
    }

    public record CaseGroups(CaseColumns direct, List<CaseColumns> entries, Optional<CaseColumns> wrapped, Map<String, CaseColumns> indexed) {
    }

    public record Renamed(@Id String userId, @Column(name = "other") String user_id) {
    }

    public record Nested(Mirrored direct, List<Mirrored> elements) {
    }

    @Entity
    @AccessFieldByMethod
    public static class ReadOnlyAlias {
        @Column(name = "key")
        @JsonXmlField(direction = JsonXmlField.Direction.SERIALIZE_ONLY)
        private long id;

        @Column(name = "id")
        private String label = "computed";

        public long getId() {
            return id;
        }

        public void setId(final long id) {
            this.id = id;
        }

        public String getLabel() {
            return label;
        }
    }

    @Entity
    @AccessFieldByMethod
    public static class MethodAccessBean {
        private String id;
        private final String computed = "default";

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getComputed() {
            return computed;
        }
    }

    public static class ReadOnlyOuter {
        private MethodAccessBean inner;
        private List<MethodAccessBean> list;

        public MethodAccessBean getInner() {
            return inner;
        }

        public void setInner(final MethodAccessBean inner) {
            this.inner = inner;
        }

        public List<MethodAccessBean> getList() {
            return list;
        }

        public void setList(final List<MethodAccessBean> list) {
            this.list = list;
        }
    }

    @Entity
    public static class DeserializeOnlyReadOnlyBean {
        private String id;
        @AccessFieldByMethod
        @JsonXmlField(direction = JsonXmlField.Direction.DESERIALIZE_ONLY)
        private String computed = "default";

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getComputed() {
            return computed;
        }
    }

    public static class SerializeOnlyWritableBean {
        private String id;
        @JsonXmlField(direction = JsonXmlField.Direction.SERIALIZE_ONLY)
        private String computed = "default";

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getComputed() {
            return computed;
        }

        public void setComputed(final String computed) {
            this.computed = computed;
        }
    }

    public static class DirectionOuter {
        private DeserializeOnlyReadOnlyBean ro;
        private List<DeserializeOnlyReadOnlyBean> roList;
        private SerializeOnlyWritableBean so;
        private List<SerializeOnlyWritableBean> soList;

        public DeserializeOnlyReadOnlyBean getRo() {
            return ro;
        }

        public void setRo(final DeserializeOnlyReadOnlyBean ro) {
            this.ro = ro;
        }

        public List<DeserializeOnlyReadOnlyBean> getRoList() {
            return roList;
        }

        public void setRoList(final List<DeserializeOnlyReadOnlyBean> roList) {
            this.roList = roList;
        }

        public SerializeOnlyWritableBean getSo() {
            return so;
        }

        public void setSo(final SerializeOnlyWritableBean so) {
            this.so = so;
        }

        public List<SerializeOnlyWritableBean> getSoList() {
            return soList;
        }

        public void setSoList(final List<SerializeOnlyWritableBean> soList) {
            this.soList = soList;
        }
    }

    @Entity
    public static class EntityMap extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }

    public static class EntityMapHolder {
        private EntityMap map;
        private List<EntityMap> maps;

        public EntityMap getMap() {
            return map;
        }

        public void setMap(final EntityMap map) {
            this.map = map;
        }

        public List<EntityMap> getMaps() {
            return maps;
        }

        public void setMaps(final List<EntityMap> maps) {
            this.maps = maps;
        }
    }

    public static class EntityMapOuter {
        private EntityMapHolder direct;
        private List<EntityMapHolder> list;

        public EntityMapHolder getDirect() {
            return direct;
        }

        public void setDirect(final EntityMapHolder direct) {
            this.direct = direct;
        }

        public List<EntityMapHolder> getList() {
            return list;
        }

        public void setList(final List<EntityMapHolder> list) {
            this.list = list;
        }
    }

    public record RecordInner(int x, String y) {
    }

    public record RecordOuter(String id, RecordInner inner) {
    }

    public static class NestedMutable {
        private int x;

        public int getX() {
            return x;
        }

        public void setX(final int x) {
            this.x = x;
        }
    }

    public record OuterWithBean(String id, NestedMutable nested) {
    }

    public static class BeanWithRecord {
        private RecordInner inner;

        public RecordInner getInner() {
            return inner;
        }

        public void setInner(final RecordInner inner) {
            this.inner = inner;
        }
    }

    public static final class BuiltBean {
        private final String id;
        private final int count;
        private final NestedMutable nested;

        private BuiltBean(final String id, final int count, final NestedMutable nested) {
            this.id = id;
            this.count = count;
            this.nested = nested;
        }

        public String getId() {
            return id;
        }

        public int getCount() {
            return count;
        }

        public NestedMutable getNested() {
            return nested;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private String id;
            private int count;
            private NestedMutable nested;

            public Builder id(final String id) {
                this.id = id;
                return this;
            }

            public Builder count(final int count) {
                this.count = count;
                return this;
            }

            public Builder nested(final NestedMutable nested) {
                this.nested = nested;
                return this;
            }

            public BuiltBean build() {
                return new BuiltBean(id, count, nested);
            }
        }
    }

    public static final class AllPropertiesBean {
        private final String id;
        private final int count;

        public AllPropertiesBean(final String id, final int count) {
            this.id = id;
            this.count = count;
        }

        public String getId() {
            return id;
        }

        public int getCount() {
            return count;
        }
    }

    public static class PartialConstructorBean {
        private String id;
        private int count;

        public PartialConstructorBean(final String id) {
            this.id = id;
        }

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public int getCount() {
            return count;
        }

        public void setCount(final int count) {
            this.count = count;
        }
    }

    public record RecordWithGetterHelper(String id, int n) {
        public String getLabel() {
            return id + "#" + n;
        }
    }

    @Entity
    public static class EntityWithFieldBackedGetter {
        private String id;
        private String code = "default";

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getCode() {
            return code;
        }
    }

    @Entity
    public static class EntityWithComputedGetter {
        private String id;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getLabel() {
            return "L-" + id;
        }
    }

    public static class PlainWithFieldBackedGetter {
        private String id;
        private String code = "default";

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getCode() {
            return code;
        }
    }

    @SuppressWarnings("rawtypes")
    public static class NestedContainerEntity {
        private List<Map<String, Object>> objects;
        private Map<Integer, List<ByteBuffer>> buffers;
        private List<List<byte[]>> bytes;
        private Map<Integer, Object> keyedObjects;
        private List<Object[]> arrays;
        private List<Map> rawMaps;
        private List<List> rawLists;
        private Map<Integer, List<Long>> numbers;
        private BinaryLeaf leaf;
        private List<BinaryLeaf> leaves;
        private List<GenericLeaf<Long>> genericLeaves;
        private List<GenericLeaf<byte[]>> genericBytes;
        private List<GenericLeaf<ByteBuffer>> genericBuffers;
        private GenericLeaf<byte[]> genericByteLeaf;
        private GenericLeaf<ByteBuffer> genericBufferLeaf;
        private Map<GenericLeaf<Long>, Object> beanKeys;
        private Map<List<Long>, Object> listKeys;
        private List<GenericLeaf<Long>[]> genericArrays;
        private GenericLeaf<Long> genericNumberLeaf;

        public List<Map<String, Object>> getObjects() {
            return objects;
        }

        public void setObjects(final List<Map<String, Object>> objects) {
            this.objects = objects;
        }

        public Map<Integer, List<ByteBuffer>> getBuffers() {
            return buffers;
        }

        public void setBuffers(final Map<Integer, List<ByteBuffer>> buffers) {
            this.buffers = buffers;
        }

        public List<List<byte[]>> getBytes() {
            return bytes;
        }

        public void setBytes(final List<List<byte[]>> bytes) {
            this.bytes = bytes;
        }

        public Map<Integer, Object> getKeyedObjects() {
            return keyedObjects;
        }

        public void setKeyedObjects(final Map<Integer, Object> keyedObjects) {
            this.keyedObjects = keyedObjects;
        }

        public List<Object[]> getArrays() {
            return arrays;
        }

        public void setArrays(final List<Object[]> arrays) {
            this.arrays = arrays;
        }

        public List<Map> getRawMaps() {
            return rawMaps;
        }

        public void setRawMaps(final List<Map> rawMaps) {
            this.rawMaps = rawMaps;
        }

        public List<List> getRawLists() {
            return rawLists;
        }

        public void setRawLists(final List<List> rawLists) {
            this.rawLists = rawLists;
        }

        public Map<Integer, List<Long>> getNumbers() {
            return numbers;
        }

        public void setNumbers(final Map<Integer, List<Long>> numbers) {
            this.numbers = numbers;
        }

        public BinaryLeaf getLeaf() {
            return leaf;
        }

        public void setLeaf(final BinaryLeaf leaf) {
            this.leaf = leaf;
        }

        public List<BinaryLeaf> getLeaves() {
            return leaves;
        }

        public void setLeaves(final List<BinaryLeaf> leaves) {
            this.leaves = leaves;
        }

        public List<GenericLeaf<Long>> getGenericLeaves() {
            return genericLeaves;
        }

        public void setGenericLeaves(final List<GenericLeaf<Long>> genericLeaves) {
            this.genericLeaves = genericLeaves;
        }

        public List<GenericLeaf<byte[]>> getGenericBytes() {
            return genericBytes;
        }

        public void setGenericBytes(final List<GenericLeaf<byte[]>> genericBytes) {
            this.genericBytes = genericBytes;
        }

        public List<GenericLeaf<ByteBuffer>> getGenericBuffers() {
            return genericBuffers;
        }

        public void setGenericBuffers(final List<GenericLeaf<ByteBuffer>> genericBuffers) {
            this.genericBuffers = genericBuffers;
        }

        public GenericLeaf<byte[]> getGenericByteLeaf() {
            return genericByteLeaf;
        }

        public void setGenericByteLeaf(final GenericLeaf<byte[]> genericByteLeaf) {
            this.genericByteLeaf = genericByteLeaf;
        }

        public GenericLeaf<ByteBuffer> getGenericBufferLeaf() {
            return genericBufferLeaf;
        }

        public void setGenericBufferLeaf(final GenericLeaf<ByteBuffer> genericBufferLeaf) {
            this.genericBufferLeaf = genericBufferLeaf;
        }

        public Map<GenericLeaf<Long>, Object> getBeanKeys() {
            return beanKeys;
        }

        public void setBeanKeys(final Map<GenericLeaf<Long>, Object> beanKeys) {
            this.beanKeys = beanKeys;
        }

        public Map<List<Long>, Object> getListKeys() {
            return listKeys;
        }

        public void setListKeys(final Map<List<Long>, Object> listKeys) {
            this.listKeys = listKeys;
        }

        public List<GenericLeaf<Long>[]> getGenericArrays() {
            return genericArrays;
        }

        public void setGenericArrays(final List<GenericLeaf<Long>[]> genericArrays) {
            this.genericArrays = genericArrays;
        }

        public GenericLeaf<Long> getGenericNumberLeaf() {
            return genericNumberLeaf;
        }

        public void setGenericNumberLeaf(final GenericLeaf<Long> genericNumberLeaf) {
            this.genericNumberLeaf = genericNumberLeaf;
        }
    }

    public static class BinaryLeaf {
        private ByteBuffer buffer;
        private byte[] bytes;

        public ByteBuffer getBuffer() {
            return buffer;
        }

        public void setBuffer(final ByteBuffer buffer) {
            this.buffer = buffer;
        }

        public byte[] getBytes() {
            return bytes;
        }

        public void setBytes(final byte[] bytes) {
            this.bytes = bytes;
        }
    }

    public static class GenericLeaf<T> {
        private T value;

        public T getValue() {
            return value;
        }

        public void setValue(final T value) {
            this.value = value;
        }
    }
}
