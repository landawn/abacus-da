/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.aws.dynamodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SequencedSet;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

import org.junit.jupiter.api.Test;

import com.amazonaws.services.dynamodbv2.model.AttributeValue;
import com.landawn.abacus.annotation.AccessFieldByMethod;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.RawEnumMapBean;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.Sdk;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.SharpFoldAlias;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.u.Nullable;

import software.amazon.awssdk.core.SdkBytes;

/**
 * Tests for {@link DynamoDBExecutorBase#toEntity} column alias resolution, dotted-path assignment
 * (copying setters/getters, builders, records, collections), and nested JSON/item container rules.
 */
class DynamoDBExecutorBaseDottedPathAndBeanTest {

    // ---- Column aliases and nested bean decoding ----

    @Test
    void columnAliasAndCaseFoldedAttributeFillAnnotatedProperties() {
        final Map<String, AttributeValue> aliasItem = new LinkedHashMap<>();
        aliasItem.put("user_name", new AttributeValue().withS("Ada"));
        assertEquals("Ada", DynamoDBExecutor.toEntity(aliasItem, ColumnAliasedUser.class).getUserName());

        final Map<String, AttributeValue> foldedItem = new LinkedHashMap<>();
        foldedItem.put("STRASSE", new AttributeValue().withS("Ada"));
        final SharpFoldAlias user = DynamoDBExecutor.toEntity(foldedItem, SharpFoldAlias.class);
        assertEquals("Ada", user.getCode());
        assertNull(user.getStraße());
    }

    @Test
    void dottedNamesRespectChildColumnOverridesAndPredecodedMaps() {
        final Map<String, Object> row = Map.of("origin.name", "ATL", "origin.code", "Atlanta", "origin.street.STRASSE", "Main", "destination..name", "bad",
                "destination.", "bad");
        for (final Sdk sdk : Sdk.values()) {
            final Shipment result = sdk.read(row, Shipment.class);
            assertEquals("ATL", result.origin().code);
            assertEquals("Atlanta", result.origin().name);
            assertEquals("Main", result.origin().street.getCode());
            assertNull(result.origin().street.getStraße());
            assertNull(result.destination());
        }

        final var predecoded = Map.of("origin", Map.of("name", "ATL", "code", "Atlanta"));
        final Shipment shipment = DynamoDBExecutorBase.readItem(predecoded, Shipment.class, value -> value, (value, type) -> value);
        assertEquals("ATL", shipment.origin().code);
        assertEquals("Atlanta", shipment.origin().name);
        assertNull(shipment.destination());
    }

    @Test
    void duplicateNativeMapNamesAreRejectedBeforeBeanConversion() {
        final var fields = new IdentityHashMap<String, AttributeValue>();
        fields.put(new String("name"), new AttributeValue("first"));
        fields.put(new String("name"), new AttributeValue("second"));
        final var attribute = spy(new AttributeValue());
        when(attribute.getM()).thenReturn(fields);
        final var error = assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(Map.of("origin", attribute), Shipment.class));
        assertTrue(error.getMessage().contains("Duplicate DynamoDB attribute name"));
    }

    @Test
    void directlyMappedNestedBeansRequireEnumMapKeyMetadata() {
        for (final Sdk sdk : Sdk.values()) {
            final var error = assertThrows(ParsingException.class,
                    () -> sdk.read(Map.of("child", Map.of("values", Map.of("MONDAY", "a"))), EnumMapParent.class));
            assertTrue(error.getMessage().contains("EnumMap requires a declared enum key type"));
        }
    }

    @Test
    void dottedPathsResolveSwappedColumnAliasesAcrossTopLevelAndNestedSegments() {
        final Map<String, AttributeValue> v1Item = new LinkedHashMap<>();
        v1Item.put("first.a", new AttributeValue().withS("val-second-b"));
        v1Item.put("first.b", new AttributeValue().withS("val-second-a"));
        v1Item.put("second.a", new AttributeValue().withS("val-first-b"));
        v1Item.put("second.b", new AttributeValue().withS("val-first-a"));
        assertSwappedOuterDecoded(DynamoDBExecutor.toEntity(v1Item, SwappedOuter.class));

        final var v2Item = new LinkedHashMap<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue>();
        v2Item.put("first.a", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("val-second-b"));
        v2Item.put("first.b", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("val-second-a"));
        v2Item.put("second.a", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("val-first-b"));
        v2Item.put("second.b", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("val-first-a"));
        assertSwappedOuterDecoded(com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(v2Item, SwappedOuter.class));

        final Map<String, AttributeValue> typeSwappedItem = new LinkedHashMap<>();
        typeSwappedItem.put("leaf.a", new AttributeValue().withS("resolved-nested-b"));
        typeSwappedItem.put("nested.a", new AttributeValue().withS("ignored-non-bean"));
        typeSwappedItem.put("nested", new AttributeValue().withS("plain-leaf"));
        final TypeSwappedOuter typeSwapped = DynamoDBExecutor.toEntity(typeSwappedItem, TypeSwappedOuter.class);
        assertEquals("resolved-nested-b", typeSwapped.getNested().getB());
        assertNull(typeSwapped.getNested().getA());
        assertEquals("plain-leaf", typeSwapped.getLeaf());
    }

    // ---- Dotted paths: builders, copying accessors, records, collections ----

    @Test
    void bothClientsUseLatestCompleteBuilderValueForSubsequentDottedAttributes() {
        final Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("address.city", s("old"));
        item.put("address", new AttributeValue().withM(Map.of("city", s("Paris"))));
        item.put("address.zip", s("75001"));

        final Map<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue> v2 = new LinkedHashMap<>();
        v2.put("address.city", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("old"));
        v2.put("address", software.amazon.awssdk.services.dynamodb.model.AttributeValue
                .fromM(Map.of("city", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("Paris"))));
        v2.put("address.zip", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("75001"));

        for (final BuiltPerson person : List.of(DynamoDBExecutor.toEntity(item, BuiltPerson.class),
                com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(v2, BuiltPerson.class))) {
            assertEquals("Paris", person.getAddress().getCity());
            assertEquals("75001", person.getAddress().getZip());
        }

        item.put("address", new AttributeValue().withNULL(true));
        v2.put("address", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromNul(true));
        for (final BuiltPerson person : List.of(DynamoDBExecutor.toEntity(item, BuiltPerson.class),
                com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(v2, BuiltPerson.class))) {
            assertNull(person.getAddress().getCity());
            assertEquals("75001", person.getAddress().getZip());
        }
    }

    @Test
    void dottedPathBuilderTargetWritesIntoOneNestedBean() {
        final Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("id", s("1"));
        item.put("address.city", s("Paris"));
        item.put("address.zip", s("75001"));

        final BuiltPerson person = DynamoDBExecutor.toEntity(item, BuiltPerson.class);
        assertEquals("1", person.getId());
        assertEquals("Paris", person.getAddress().getCity());
        assertEquals("75001", person.getAddress().getZip());

        final software.amazon.awssdk.services.dynamodb.model.AttributeValue city = software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("Oslo");
        assertEquals("Oslo",
                com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(Map.of("address.city", city), BuiltPerson.class).getAddress().getCity());
    }

    @Test
    void dottedPathCopyingSettersKeepAllValuesAcrossSdksAndNesting() {
        final Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("id", s("1"));
        item.put("address.city", s("Paris"));
        item.put("address.zip", s("75001"));

        final CopyingPerson person = DynamoDBExecutor.toEntity(item, CopyingPerson.class);
        assertEquals("1", person.getId());
        assertEquals("Paris", person.getAddress().getCity());
        assertEquals("75001", person.getAddress().getZip());

        final CopyingPerson single = DynamoDBExecutor.toEntity(Map.of("address.city", s("Paris")), CopyingPerson.class);
        assertEquals("Paris", single.getAddress().getCity());
        assertNull(single.getAddress().getZip());

        final Map<String, AttributeValue> nested = new LinkedHashMap<>();
        nested.put("owner.address.city", s("Oslo"));
        nested.put("owner.id", s("7"));
        final CopyingCompany company = DynamoDBExecutor.toEntity(nested, CopyingCompany.class);
        assertEquals("Oslo", company.getOwner().getAddress().getCity());
        assertEquals("7", company.getOwner().getId());

        final Map<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue> v2Item = new LinkedHashMap<>();
        v2Item.put("address.city", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("Paris"));
        v2Item.put("address.zip", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("75001"));
        final CopyingPerson v2Person = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(v2Item, CopyingPerson.class);
        assertEquals("Paris", v2Person.getAddress().getCity());
        assertEquals("75001", v2Person.getAddress().getZip());
    }

    @Test
    void dottedPathPlainSetterAndUnresolvableIntermediateBehaveAsDocumented() {
        final Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("address.city", s("Rome"));
        item.put("address.zip", s("00100"));

        final PlainPerson person = DynamoDBExecutor.toEntity(item, PlainPerson.class);
        assertEquals("Rome", person.getAddress().getCity());
        assertEquals("00100", person.getAddress().getZip());

        assertNull(DynamoDBExecutor.toEntity(Map.of("missing.city", s("Rome")), PlainPerson.class).getAddress());
    }

    @Test
    void dottedPathCopyingGettersAndCopyingAccessorsKeepEveryValue() {
        final Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("address.city", s("Paris"));
        item.put("address.zip", s("75001"));

        final CopyingGetterPerson getterPerson = DynamoDBExecutor.toEntity(item, CopyingGetterPerson.class);
        assertEquals("Paris", getterPerson.storedAddress().getCity());
        assertEquals("75001", getterPerson.storedAddress().getZip());

        final CopyingGetterCompany getterCompany = DynamoDBExecutor.toEntity(Map.of("owner.address.city", s("Oslo")), CopyingGetterCompany.class);
        assertEquals("Oslo", getterCompany.storedOwner().storedAddress().getCity());

        final CopyingAccessorsPerson accessorsPerson = DynamoDBExecutor.toEntity(item, CopyingAccessorsPerson.class);
        assertEquals("Paris", accessorsPerson.storedAddress().getCity());
        assertEquals("75001", accessorsPerson.storedAddress().getZip());
        assertEquals("Oslo", DynamoDBExecutor.toEntity(Map.of("address.city", s("Oslo")), CopyingAccessorsPerson.class).storedAddress().getCity());

        final Map<String, AttributeValue> twoLevels = new LinkedHashMap<>();
        twoLevels.put("owner.address.city", s("Oslo"));
        twoLevels.put("owner.address.zip", s("0150"));
        final CopyingAccessorsCompany accessorsCompany = DynamoDBExecutor.toEntity(twoLevels, CopyingAccessorsCompany.class);
        assertEquals("Oslo", accessorsCompany.storedOwner().storedAddress().getCity());
        assertEquals("0150", accessorsCompany.storedOwner().storedAddress().getZip());
    }

    @Test
    void dottedPathRecordTargetAndCollectionIntermediateWorkAcrossOwners() {
        final Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("id", s("1"));
        item.put("address.city", s("Paris"));
        item.put("address.zip", s("75001"));

        final RecordPerson person = DynamoDBExecutor.toEntity(item, RecordPerson.class);
        assertEquals("1", person.id());
        assertEquals("Paris", person.address().getCity());
        assertEquals("75001", person.address().getZip());

        final PlainBookOwner plain = DynamoDBExecutor.toEntity(Map.of("book.addresses.city", s("Paris")), PlainBookOwner.class);
        assertEquals(1, plain.getBook().getAddresses().size());
        assertEquals("Paris", plain.getBook().getAddresses().get(0).getCity());

        final List<Address> addresses = DynamoDBExecutor.toEntity(Map.of("book.addresses.city", s("Paris")), CopyingGetterBookOwner.class)
                .getBook()
                .getAddresses();
        assertEquals(1, addresses == null ? 0 : addresses.size());
        assertEquals("Paris", addresses.get(0).getCity());
    }

    @Test
    void completeBuilderCollectionsKeepRemainingElementsAfterDottedUpdate() {
        final Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("addresses",
                new AttributeValue().withL(new AttributeValue().withM(Map.of("city", s("Rome"))), new AttributeValue().withM(Map.of("city", s("Oslo")))));
        item.put("addresses.city", s("Paris"));

        final Map<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue> v2 = new LinkedHashMap<>();
        final var first = software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("Rome");
        final var second = software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("Oslo");
        v2.put("addresses",
                software.amazon.awssdk.services.dynamodb.model.AttributeValue
                        .fromL(List.of(software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromM(Map.of("city", first)),
                                software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromM(Map.of("city", second)))));
        v2.put("addresses.city", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("Paris"));

        for (final BuiltBook book : List.of(DynamoDBExecutor.toEntity(item, BuiltBook.class),
                com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(v2, BuiltBook.class))) {
            assertEquals(List.of("Paris", "Oslo"), book.getAddresses().stream().map(Address::getCity).toList());
        }
    }

    @Test
    void dottedPathThroughCollectionPopulatesBuilderRecordAndMutableTargets() {
        final Map<String, AttributeValue> item = Map.of("addresses.city", s("Paris"));
        final Map<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue> v2Item = Map.of("addresses.city",
                software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("Paris"));

        final Map<String, AttributeValue> existingV1 = new LinkedHashMap<>();
        existingV1.put("addresses", new AttributeValue().withL(new AttributeValue().withM(Map.of("city", s("Rome")))));
        existingV1.put("addresses.city", s("Paris"));
        final Map<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue> existingV2 = new LinkedHashMap<>();
        existingV2.put("addresses",
                software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromL(List.of(software.amazon.awssdk.services.dynamodb.model.AttributeValue
                        .fromM(Map.of("city", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("Rome"))))));
        existingV2.put("addresses.city", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("Paris"));

        final Map<String, AttributeValue> v1Deep = Map.of("shelf.tags.name", s("t1"));
        final Map<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue> v2Deep = Map.of("shelf.tags.name",
                software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("t1"));

        assertAll(() -> assertEquals("Paris", DynamoDBExecutor.toEntity(item, BuiltBook.class).getAddresses().getFirst().getCity()), () -> assertEquals("Paris",
                com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(v2Item, BuiltBook.class).getAddresses().getFirst().getCity()), () -> {
                    final List<Address> addresses = DynamoDBExecutor.toEntity(item, RecordBook.class).addresses();
                    assertEquals(1, addresses.size());
                    assertEquals("Paris", addresses.get(0).getCity());
                }, () -> {
                    final List<Address> addresses = DynamoDBExecutor.toEntity(existingV1, MutableLibrary.class).getAddresses();
                    assertEquals(1, addresses.size());
                    assertEquals("Paris", addresses.get(0).getCity());
                }, () -> {
                    final List<Address> addresses = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(existingV2, MutableLibrary.class)
                            .getAddresses();
                    assertEquals(1, addresses.size());
                    assertEquals("Paris", addresses.get(0).getCity());
                }, () -> {
                    final List<Tag> tags = DynamoDBExecutor.toEntity(v1Deep, BuiltLibrary.class).getShelf().getTags();
                    assertEquals(1, tags.size());
                    assertEquals("t1", tags.get(0).getName());
                }, () -> {
                    final List<Tag> tags = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(v2Deep, BuiltLibrary.class).getShelf().getTags();
                    assertEquals(1, tags.size());
                    assertEquals("t1", tags.get(0).getName());
                });
    }

    // ---- Nested JSON/item context container & binary rules ----

    @Test
    void jsonContextBeanPreservesStoredNumberKeysAndHonorsFormattedNonFiniteWrappers() {
        final Map<String, AttributeValue> v1Bean = new LinkedHashMap<>();
        v1Bean.put("byNumber", s("{\"1.0\":\"one\",\"1.00\":\"one-two\"}"));
        v1Bean.put("numbers", s("[NaN, 1]"));
        v1Bean.put("formattedOptional", s("USD 12.50"));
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

        for (final String prop : List.of("formattedOptional", "formattedNullable", "formattedHolder")) {
            final Map<String, AttributeValue> v1Bad = Map.of("items", new AttributeValue().withL(new AttributeValue().withM(Map.of(prop, s("Infinity")))));
            assertThrows(ParsingException.class, () -> DynamoDBExecutor.toEntity(v1Bad, JsonContextRoot.class), "v1:" + prop);

            final var v2Bad = Map.of("items",
                    software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromL(List.of(software.amazon.awssdk.services.dynamodb.model.AttributeValue
                            .fromM(Map.of(prop, software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("Infinity"))))));
            assertThrows(ParsingException.class, () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(v2Bad, JsonContextRoot.class),
                    "v2:" + prop);
        }
    }

    @Test
    void itemContextNativeContainersDetectCollisionsAndWrapNullRejectionsAsIAE() {
        final Map<String, AttributeValue> colliding = new LinkedHashMap<>();
        colliding.put("a", s("1"));
        colliding.put("A", s("2"));
        assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutor.toEntity(Map.of("folded", new AttributeValue().withM(colliding)), ItemContainerBean.class));

        final IllegalArgumentException concurrentEx = assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor
                .toEntity(Map.of("concurrent", new AttributeValue().withM(Map.of("k", new AttributeValue().withNULL(true)))), ItemContainerBean.class));
        assertInstanceOf(NullPointerException.class, concurrentEx.getCause());

        final IllegalArgumentException dequeEx = assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor
                .toEntity(Map.of("deque", new AttributeValue().withL(s("ok"), new AttributeValue().withNULL(true))), ItemContainerBean.class));
        assertInstanceOf(NullPointerException.class, dequeEx.getCause());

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
    void jsonContextFormattedOptionalBooleanAndListRejectNativeBool() {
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
    void directBeanNeedsExplicitContainerChecksMapKeysAndGenericWrappers() {
        final Map<String, AttributeValue> v1Child = new LinkedHashMap<>();
        v1Child.put("bySet", new AttributeValue().withM(Map.of("[\"b\",\"a\"]", s("ok"))));
        v1Child.put("optionalSets", new AttributeValue().withL(new AttributeValue().withL(s("x"), s("y"))));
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

    @Test
    void binaryAttributeDoesNotExpandIntoNestedIterableOrOptionalCollection() {
        final AttributeValue v1Bin = new AttributeValue().withB(ByteBuffer.wrap(new byte[] { 1, 2 }));
        final var v2Bin = software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromB(SdkBytes.fromByteArray(new byte[] { 1, 2 }));

        for (final String prop : List.of("listOfIterables", "arrayOfIterables", "listOfOptionalLists", "listOfOptionalIterables")) {
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(Map.of(prop, v1Bin), NestedBinaryBean.class), "v1:" + prop);
            assertThrows(IllegalArgumentException.class,
                    () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(Map.of(prop, v2Bin), NestedBinaryBean.class), "v2:" + prop);
        }
    }

    // ---- Helpers & fixtures ----

    private static AttributeValue s(final String value) {
        return new AttributeValue().withS(value);
    }

    private static void assertSwappedOuterDecoded(final SwappedOuter outer) {
        assertEquals("val-second-b", outer.getSecond().getB());
        assertEquals("val-second-a", outer.getSecond().getA());
        assertEquals("val-first-b", outer.getFirst().getB());
        assertEquals("val-first-a", outer.getFirst().getA());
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

    private static void assertDirectContainerChildDecoded(final DirectContainerChild child) {
        assertEquals(1, child.getBySet().size());
        final Map.Entry<SequencedSet<String>, String> entry = child.getBySet().entrySet().iterator().next();
        assertEquals(List.of("b", "a"), List.copyOf(entry.getKey()));
        assertEquals("ok", entry.getValue());
        assertEquals(1, child.getOptionalSets().size());
        assertEquals(List.of("x", "y"), List.copyOf(child.getOptionalSets().getFirst().orElseThrow()));
    }

    public static class ColumnAliasedUser {
        @Column("user_name")
        private String userName;

        public String getUserName() {
            return userName;
        }

        public void setUserName(final String userName) {
            this.userName = userName;
        }
    }

    public static class Location {
        @Column(name = "name")
        public String code;
        @Column(name = "code")
        public String name;
        public SharpFoldAlias street;
    }

    public record Shipment(Location origin, Location destination) {
    }

    public record EnumMapParent(RawEnumMapBean child) {
    }

    public static class Address {
        private String city;
        private String zip;

        public Address() {
        }

        public Address(final Address other) {
            city = other.city;
            zip = other.zip;
        }

        public String getCity() {
            return city;
        }

        public void setCity(final String city) {
            this.city = city;
        }

        public String getZip() {
            return zip;
        }

        public void setZip(final String zip) {
            this.zip = zip;
        }
    }

    @AccessFieldByMethod
    public static class CopyingPerson {
        private String id;
        private Address address;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public Address getAddress() {
            return address;
        }

        public void setAddress(final Address address) {
            this.address = address == null ? null : new Address(address);
        }
    }

    @AccessFieldByMethod
    public static class CopyingCompany {
        private CopyingPerson owner;

        public CopyingPerson getOwner() {
            return owner;
        }

        public void setOwner(final CopyingPerson owner) {
            if (owner == null) {
                this.owner = null;
            } else {
                this.owner = new CopyingPerson();
                this.owner.setId(owner.getId());
                this.owner.setAddress(owner.getAddress());
            }
        }
    }

    @AccessFieldByMethod
    public static class CopyingGetterPerson {
        private Address address;

        public Address getAddress() {
            return address == null ? null : new Address(address);
        }

        public void setAddress(final Address address) {
            this.address = address;
        }

        Address storedAddress() {
            return address;
        }
    }

    @AccessFieldByMethod
    public static class CopyingGetterCompany {
        private CopyingGetterPerson owner;

        public CopyingGetterPerson getOwner() {
            if (owner == null) {
                return null;
            }

            final CopyingGetterPerson copy = new CopyingGetterPerson();
            copy.setAddress(owner.storedAddress());
            return copy;
        }

        public void setOwner(final CopyingGetterPerson owner) {
            this.owner = owner;
        }

        CopyingGetterPerson storedOwner() {
            return owner;
        }
    }

    @AccessFieldByMethod
    public static class CopyingAccessorsPerson {
        private Address address;

        public CopyingAccessorsPerson() {
        }

        CopyingAccessorsPerson(final CopyingAccessorsPerson other) {
            address = other.address;
        }

        public Address getAddress() {
            return address == null ? null : new Address(address);
        }

        public void setAddress(final Address address) {
            this.address = address == null ? null : new Address(address);
        }

        Address storedAddress() {
            return address;
        }
    }

    @AccessFieldByMethod
    public static class CopyingAccessorsCompany {
        private CopyingAccessorsPerson owner;

        public CopyingAccessorsPerson getOwner() {
            return owner == null ? null : new CopyingAccessorsPerson(owner);
        }

        public void setOwner(final CopyingAccessorsPerson owner) {
            this.owner = owner == null ? null : new CopyingAccessorsPerson(owner);
        }

        CopyingAccessorsPerson storedOwner() {
            return owner;
        }
    }

    public record RecordPerson(String id, Address address) {
    }

    public static final class BuiltPerson {
        private final String id;
        private final Address address;

        BuiltPerson(final String id, final Address address) {
            this.id = id;
            this.address = address;
        }

        public String getId() {
            return id;
        }

        public Address getAddress() {
            return address;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private String id;
            private Address address;

            public Builder id(final String id) {
                this.id = id;
                return this;
            }

            public Builder address(final Address address) {
                this.address = address;
                return this;
            }

            public BuiltPerson build() {
                return new BuiltPerson(id, address);
            }
        }
    }

    public static class PlainPerson {
        private Address address;

        public Address getAddress() {
            return address;
        }

        public void setAddress(final Address address) {
            this.address = address;
        }
    }

    public static class AddressBook {
        private List<Address> addresses;

        public List<Address> getAddresses() {
            return addresses;
        }

        public void setAddresses(final List<Address> addresses) {
            this.addresses = addresses;
        }
    }

    public static class PlainBookOwner {
        private AddressBook book;

        public AddressBook getBook() {
            return book;
        }

        public void setBook(final AddressBook book) {
            this.book = book;
        }
    }

    @AccessFieldByMethod
    public static class CopyingGetterBookOwner {
        private AddressBook book;

        public AddressBook getBook() {
            if (book == null) {
                return null;
            }

            final AddressBook copy = new AddressBook();
            copy.setAddresses(book.getAddresses());
            return copy;
        }

        public void setBook(final AddressBook book) {
            this.book = book;
        }
    }

    public static final class BuiltBook {
        private final List<Address> addresses;

        BuiltBook(final List<Address> addresses) {
            this.addresses = addresses;
        }

        public List<Address> getAddresses() {
            return addresses;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private List<Address> addresses;

            public Builder addresses(final List<Address> addresses) {
                this.addresses = addresses;
                return this;
            }

            public BuiltBook build() {
                return new BuiltBook(addresses);
            }
        }
    }

    public record RecordBook(List<Address> addresses) {
    }

    public static class Tag {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class Shelf {
        private List<Tag> tags;

        public List<Tag> getTags() {
            return tags;
        }

        public void setTags(final List<Tag> tags) {
            this.tags = tags;
        }
    }

    public static class MutableLibrary {
        private List<Address> addresses;

        public List<Address> getAddresses() {
            return addresses;
        }

        public void setAddresses(final List<Address> addresses) {
            this.addresses = addresses;
        }
    }

    public static final class BuiltLibrary {
        private final Shelf shelf;

        BuiltLibrary(final Shelf shelf) {
            this.shelf = shelf;
        }

        public Shelf getShelf() {
            return shelf;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private Shelf shelf;

            public Builder shelf(final Shelf shelf) {
                this.shelf = shelf;
                return this;
            }

            public BuiltLibrary build() {
                return new BuiltLibrary(shelf);
            }
        }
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
