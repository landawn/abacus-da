/*
 * Copyright (C) 2026 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 */

package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.ADDR;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.addr;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.SequencedCollection;
import java.util.SequencedSet;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.IntFunction;

import org.junit.jupiter.api.Test;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.context.DriverContext;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.detach.AttachmentPoint;
import com.datastax.oss.driver.api.core.type.DataType;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.UserDefinedType;
import com.datastax.oss.driver.api.core.type.codec.CodecNotFoundException;
import com.datastax.oss.driver.api.core.type.codec.TypeCodecs;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.internal.core.type.DefaultUserDefinedType;
import com.datastax.oss.driver.internal.core.type.UserDefinedTypeBuilder;
import com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry;
import com.landawn.abacus.annotation.AccessFieldByMethod;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.Fixture;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.ImmutableCollection;
import com.landawn.abacus.util.Strings;

class CassandraColumnAndPathMappingTest {

    // ---- public-field beans, generic-superclass getters, and field-only vs getter shadowing ----

    @Test
    void publicFieldBeanAsNamedParametersIsBound() {
        final FieldBean bean = new FieldBean();
        bean.addr = "x";
        bean.b = 7;
        bean.name = "Ada";

        assertAll(() -> {
            try (SessionFixture fixture = new SessionFixture(new String[] { "addr", "b" }, DataTypes.TEXT, DataTypes.INT)) {
                fixture.executor.execute("SELECT * FROM t WHERE addr = :addr AND b = :b", bean);
                assertArrayEquals(new Object[] { "x", 7 }, fixture.binds.get(0));

                fixture.executor.execute("SELECT * FROM t WHERE addr = ? AND b = ?", bean);
                assertArrayEquals(new Object[] { "x", 7 }, fixture.binds.get(1));
            }
        }, () -> {
            try (SessionFixture fixture = new SessionFixture(new String[] { "user_name" }, DataTypes.TEXT)) {
                fixture.executor.execute("SELECT * FROM t WHERE user_name = :user_name", bean);
                assertArrayEquals(new Object[] { "Ada" }, fixture.binds.get(0));
            }
        }, () -> {
            try (SessionFixture fixture = new SessionFixture(new String[] { "addr", "c" }, DataTypes.TEXT, DataTypes.INT)) {
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                        () -> fixture.executor.execute("SELECT * FROM t WHERE addr = :addr AND c = :c", bean));
                assertEquals("Missing required parameter: 'c'", e.getMessage());
            }
        }, () -> {
            final GetterBean getterBean = new GetterBean();
            getterBean.setA("y");
            getterBean.setB(8);

            try (SessionFixture fixture = new SessionFixture(new String[] { "a", "b" }, DataTypes.TEXT, DataTypes.INT)) {
                fixture.executor.execute("SELECT * FROM t WHERE a = :a AND b = :b", getterBean);
                assertArrayEquals(new Object[] { "y", 8 }, fixture.binds.get(0));
            }
        });
    }

    @Test
    void extractDataPublicFieldBeanConvertsColumnsLikeToEntity() throws Exception {
        final Instant instant = Instant.parse("2024-01-01T10:15:30Z");
        final ByteBuffer blob = ByteBuffer.wrap(new byte[] { 1, 2, 3 });
        final String[] names = { "data", "addr", "ts", "text", "user_name", "unknown" };
        final Object[] values = { blob, InetAddress.getByName("127.0.0.1"), instant, ByteBuffer.wrap(new byte[] { 4, 5 }), "Ada", blob };

        final Dataset dataset = CassandraExecutor.extractData(v4Result(v4Row(names, values)), FieldBean.class);
        dataset.moveToRow(0);
        final FieldBean entity = CassandraExecutor.toEntity(v4Row(names, values), FieldBean.class);

        assertAll(() -> assertArrayEquals(new byte[] { 1, 2, 3 }, (byte[]) dataset.get("data")),
                () -> assertArrayEquals(entity.data, (byte[]) dataset.get("data")), () -> assertEquals("127.0.0.1", dataset.get("addr")),
                () -> assertEquals(entity.addr, dataset.get("addr")),
                () -> assertEquals(LocalDateTime.ofInstant(instant, ZoneId.systemDefault()), dataset.get("ts")),
                () -> assertEquals(entity.ts, dataset.get("ts")),
                () -> assertEquals(Optional.of(Strings.base64Encode(new byte[] { 4, 5 })), dataset.get("text")),
                () -> assertEquals(entity.text, dataset.get("text")), () -> assertEquals("Ada", dataset.get("user_name")),
                () -> assertSame(blob, dataset.get("unknown")));
    }

    @Test
    void extractDataGenericSuperclassGetterConvertsForResolvedPropertyType() throws Exception {
        final InetAddress inet = InetAddress.getByName("127.0.0.1");
        final ByteBuffer blob = ByteBuffer.wrap(new byte[] { 4, 5 });

        final Dataset longs = CassandraExecutor.extractData(v4Result(v4Row(new String[] { "value" }, 5)), LongValue.class);
        final Dataset texts = CassandraExecutor.extractData(v4Result(v4Row(new String[] { "value" }, inet)), TextValue.class);
        final Dataset optionals = CassandraExecutor.extractData(v4Result(v4Row(new String[] { "value" }, blob)), OptionalTextValue.class);
        final Dataset arrays = CassandraExecutor.extractData(v4Result(v4Row(new String[] { "values" }, new ArrayList<>(List.of("a", "b")))), TextArray.class);

        assertAll(() -> assertEquals(5L, longs.moveToRow(0).<Object> get("value")),
                () -> assertEquals(String[].class, arrays.moveToRow(
                        0).get("values").getClass()),
                () -> assertArrayEquals(new String[] { "a", "b" }, (String[]) arrays.moveToRow(0)
                        .get("values")),
                () -> assertArrayEquals(
                        CassandraExecutor.toEntity(v4Row(new String[] { "values" }, new ArrayList<>(List.of("a", "b"))), TextArray.class).getValues(),
                        (String[]) arrays.moveToRow(0).get("values")),
                () -> assertEquals(CassandraExecutor.toEntity(v4Row(new String[] { "value" }, 5), LongValue.class).getValue(), longs.moveToRow(0).get("value")),
                () -> assertEquals("127.0.0.1", texts.moveToRow(0).get("value")),
                () -> assertEquals(Optional.of(Strings.base64Encode(new byte[] { 4, 5 })), optionals.moveToRow(0).get("value")), () -> assertEquals(7,
                        CassandraExecutor.extractData(v4Result(v4Row(new String[] { "b" }, 7)), GetterBean.class).moveToRow(0).<Object> get("b")));
    }

    @Test
    void getterBackedPropertyAliasIsNotBoundThroughItsField() {
        final AliasBean bean = new AliasBean();
        bean.setName("ada");

        try (SessionFixture fixture = new SessionFixture(new String[] { "name" }, DataTypes.TEXT)) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> fixture.executor.execute("SELECT * FROM t WHERE name = :nm", bean));
            assertEquals("Missing required parameter: 'nm'", e.getMessage());

            fixture.executor.execute("SELECT * FROM t WHERE name = :name", bean);
            assertArrayEquals(new Object[] { "ADA" }, fixture.binds.get(0));
        }
    }

    @Test
    void fieldOnlyPropertyShadowedByPrefixedGetterIsBound() {
        final PrefixShadowBean bean = new PrefixShadowBean();
        bean.setActive("getter");
        bean.setChildren(3);
        bean.isActive = "field";
        bean.hasChildren = "kids";

        assertAll(() -> {
            try (SessionFixture fixture = new SessionFixture(new String[] { "isactive", "active" }, DataTypes.TEXT, DataTypes.TEXT)) {
                fixture.executor.execute("SELECT * FROM t WHERE isactive = :isActive AND active = :active", bean);
                assertArrayEquals(new Object[] { "field", "getter" }, fixture.binds.get(0));

                fixture.executor.execute("SELECT * FROM t WHERE isactive = ? AND active = ?", bean);
                assertArrayEquals(new Object[] { "field", "getter" }, fixture.binds.get(1));
            }
        }, () -> {
            try (SessionFixture fixture = new SessionFixture(new String[] { "haschildren", "children" }, DataTypes.TEXT, DataTypes.INT)) {
                fixture.executor.execute("SELECT * FROM t WHERE haschildren = ? AND children = ?", bean);
                assertArrayEquals(new Object[] { "kids", 3 }, fixture.binds.get(0));
            }
        });
    }

    @Test
    void acronymGetterBackedPropertyIsNotBoundThroughItsField() {
        final AcronymBean bean = new AcronymBean();
        bean.setID("id1");
        bean.setURL("http://x");

        try (SessionFixture fixture = new SessionFixture(new String[] { "v" }, DataTypes.TEXT)) {
            assertAll(
                    () -> assertEquals("Missing required parameter: 'theId'",
                            assertThrows(IllegalArgumentException.class, () -> fixture.executor.execute("SELECT * FROM t WHERE v = :theId", bean))
                                    .getMessage()),
                    () -> assertEquals("Missing required parameter: 'link'",
                            assertThrows(IllegalArgumentException.class, () -> fixture.executor.execute("SELECT * FROM t WHERE v = :link", bean)).getMessage()),
                    () -> {
                        fixture.binds.clear();
                        fixture.executor.execute("SELECT * FROM t WHERE v = :URL", bean);
                        fixture.executor.execute("SELECT * FROM t WHERE v = :getURL", bean);
                        fixture.executor.execute("SELECT * FROM t WHERE v = :ID", bean);
                        assertArrayEquals(new Object[] { "HTTP://X" }, fixture.binds.get(0));
                        assertArrayEquals(new Object[] { "HTTP://X" }, fixture.binds.get(1));
                        assertArrayEquals(new Object[] { "ID1" }, fixture.binds.get(2));
                    });
        }
    }

    @Test
    void exactCaseFieldOnlyPropertyWinsOverCaseInsensitiveGetter() {
        final CaseSiblingBean bean = new CaseSiblingBean();
        bean.ID = "field";
        bean.setId("x");

        try (SessionFixture fixture = new SessionFixture(new String[] { "a", "b" }, DataTypes.TEXT, DataTypes.TEXT)) {
            fixture.executor.execute("SELECT * FROM t WHERE a = :ID AND b = :id", bean);
            assertArrayEquals(new Object[] { "field", "x-getter" }, fixture.binds.get(0));
        }

        try (SessionFixture fixture = new SessionFixture(new String[] { "id" }, DataTypes.TEXT)) {
            fixture.executor.execute("SELECT * FROM t WHERE id = ?", bean);
            assertArrayEquals(new Object[] { "x-getter" }, fixture.binds.get(0));
        }
    }

    @Test
    void extractDataFieldOnlyPropertyShadowedByPrefixedGetterIsTypedLikeToEntity() {
        final String[] names = { "haschildren", "isactive", "children", "active" };
        final Object[] values = { 5L, 6L, 7L, 8L };

        final Dataset dataset = CassandraExecutor.extractData(v4Result(v4Row(names, values)), PrefixShadowBean.class);
        dataset.moveToRow(0);
        final PrefixShadowBean entity = CassandraExecutor.toEntity(v4Row(names, values), PrefixShadowBean.class);

        assertAll(() -> assertEquals("5", dataset.get("haschildren")), () -> assertEquals(entity.hasChildren, dataset.get("haschildren")),
                () -> assertEquals("6", dataset.get("isactive")), () -> assertEquals(entity.isActive, dataset.get("isactive")),
                () -> assertEquals(7, dataset.<Object> get("children")), () -> assertEquals(entity.getChildren(), dataset.get("children")),
                () -> assertEquals("8", dataset.get("active")), () -> assertEquals(entity.getActive(), dataset.get("active")));
    }

    @Test
    void columnNameOfFieldOnlyPropertyShadowedByGetterIsTypedAndBoundByThatProperty() {
        final String[] names = { "active_flag", "ident", "active", "id" };
        final Object[] values = { 5L, 6L, 7L, 8L };

        final Dataset dataset = CassandraExecutor.extractData(v4Result(v4Row(names, values)), ColumnShadowBean.class);
        dataset.moveToRow(0);
        final ColumnShadowBean entity = CassandraExecutor.toEntity(v4Row(names, values), ColumnShadowBean.class);

        final ColumnShadowBean bean = new ColumnShadowBean();
        bean.isActive = "field";
        bean.ID = "fid";
        bean.setActive(42);
        bean.setId(43);

        assertAll(() -> assertEquals("5", dataset.get("active_flag")), () -> assertEquals(entity.isActive, dataset.get("active_flag")),
                () -> assertEquals("6", dataset.get("ident")), () -> assertEquals(entity.ID, dataset.get("ident")),
                () -> assertEquals(7, dataset.<Object> get("active")), () -> assertEquals(entity.getActive(), dataset.get("active")),
                () -> assertEquals(8, dataset.<Object> get("id")), () -> assertEquals(entity.getId(), dataset.get("id")), () -> {
                    try (SessionFixture fixture = new SessionFixture(names, DataTypes.TEXT, DataTypes.TEXT, DataTypes.INT, DataTypes.INT)) {
                        fixture.executor.execute("SELECT * FROM t WHERE active_flag = :active_flag AND ident = :ident AND active = :active AND id = :id", bean);
                        fixture.executor.execute("SELECT * FROM t WHERE active_flag = ? AND ident = ? AND active = ? AND id = ?", bean);
                        assertAll(() -> assertArrayEquals(new Object[] { "field", "fid", 42, 43 }, fixture.binds.get(0)),
                                () -> assertArrayEquals(new Object[] { "field", "fid", 42, 43 }, fixture.binds.get(1)));
                    }
                });
    }

    @Test
    void propertyNamedAfterColumnWinsOverColumnNameOfFieldOnlyProperty() {
        final String[] names = { "active_flag", "active" };
        final Object[] values = { 5L, 7L };

        final Dataset dataset = CassandraExecutor.extractData(v4Result(v4Row(names, values)), ColumnAndNameBean.class);
        dataset.moveToRow(0);
        final ColumnAndNameBean entity = CassandraExecutor.toEntity(v4Row(names, values), ColumnAndNameBean.class);

        final ColumnAndNameBean bean = new ColumnAndNameBean();
        bean.isActive = "field";
        bean.active_flag = 9L;
        bean.setActive(42);

        assertAll(() -> assertEquals(5L, dataset.<Object> get("active_flag")), () -> assertEquals(entity.active_flag, dataset.get("active_flag")),
                () -> assertNull(entity.isActive), () -> assertEquals(7, dataset.<Object> get("active")), () -> {
                    try (SessionFixture fixture = new SessionFixture(names, DataTypes.BIGINT, DataTypes.INT)) {
                        fixture.executor.execute("SELECT * FROM t WHERE active_flag = :active_flag AND active = :active", bean);
                        fixture.executor.execute("SELECT * FROM t WHERE active_flag = ? AND active = ?", bean);
                        assertAll(() -> assertArrayEquals(new Object[] { 9L, 42 }, fixture.binds.get(0)),
                                () -> assertArrayEquals(new Object[] { 9L, 42 }, fixture.binds.get(1)));
                    }
                });
    }

    @Test
    void exactNameFieldOnlyPropertyWinsOverAcronymGetterOfSameDerivedName() {
        final String[] names = { "url", "URL" };
        final Object[] values = { 5L, 6L };

        final Dataset dataset = CassandraExecutor.extractData(v4Result(v4Row(names, values)), AcronymSiblingBean.class);
        dataset.moveToRow(0);
        final AcronymSiblingBean entity = CassandraExecutor.toEntity(v4Row(names, values), AcronymSiblingBean.class);

        final AcronymSiblingBean bean = new AcronymSiblingBean();
        bean.url = "field";
        bean.setURL(42);

        assertAll(() -> assertEquals("5", dataset.get("url")), () -> assertEquals(entity.url, dataset.get("url")),
                () -> assertEquals(6, dataset.<Object> get("URL")), () -> assertEquals(entity.getURL(), dataset.get("URL")), () -> {
                    try (SessionFixture fixture = new SessionFixture(names, DataTypes.TEXT, DataTypes.INT)) {
                        fixture.executor.execute("SELECT * FROM t WHERE url = :url AND \"URL\" = :URL", bean);
                        fixture.executor.execute("SELECT * FROM t WHERE url = ? AND \"URL\" = ?", bean);
                        assertAll(() -> assertArrayEquals(new Object[] { "field", 42 }, fixture.binds.get(0)),
                                () -> assertArrayEquals(new Object[] { "field", 42 }, fixture.binds.get(1)));
                    }
                });
    }

    @Test
    void extractDataAliasOfGetterBackedPropertyAndExactCaseFieldOnlyColumnAreTypedLikeToEntity() {
        final Dataset aliased = CassandraExecutor.extractData(v4Result(v4Row(new String[] { "nm" }, 1)), LongAliasBean.class);
        aliased.moveToRow(0);

        final String[] names = { "ID", "id" };
        final Object[] values = { 5L, 6L };
        final Dataset siblings = CassandraExecutor.extractData(v4Result(v4Row(names, values)), CaseTypeSiblingBean.class);
        siblings.moveToRow(0);
        final CaseTypeSiblingBean entity = CassandraExecutor.toEntity(v4Row(names, values), CaseTypeSiblingBean.class);

        assertAll(() -> assertEquals(1L, aliased.<Object> get("nm")),
                () -> assertEquals(1L, CassandraExecutor.toEntity(v4Row(new String[] { "nm" }, 1), LongAliasBean.class).getName()),
                () -> assertEquals("5", siblings.get("ID")), () -> assertEquals(entity.ID, siblings.get("ID")),
                () -> assertEquals(6, siblings.<Object> get("id")), () -> assertEquals(entity.getId(), siblings.get("id")));
    }

    // ---- dotted columns, builders, copying accessors, and nested collections ----

    @Test
    void dottedColumnsBuilderTargetWriteIntoOneNestedBean() {
        final BuiltPerson person = CassandraExecutor.toEntity(v4Row(new String[] { "id", "address.city", "address.zip" }, "1", "Paris", "75001"),
                BuiltPerson.class);

        assertEquals("1", person.getId());
        assertEquals("Paris", person.getAddress().getCity());
        assertEquals("75001", person.getAddress().getZip());
    }

    @Test
    void dottedColumnsCopyingGetterKeepValueOfCreatedBean() {
        final Row row = v4Row(new String[] { "address.city", "address.zip" }, "Paris", "75001");
        final CopyingGetterPerson person = CassandraExecutor.toEntity(row, CopyingGetterPerson.class);

        assertEquals("Paris", person.storedAddress().getCity());
        assertEquals("75001", person.storedAddress().getZip());
    }

    @Test
    void dottedColumnsCopyingAccessorsKeepEveryValue() {
        final CopyingAccessorsPerson person = CassandraExecutor.toEntity(v4Row(new String[] { "address.city", "address.zip" }, "Paris", "75001"),
                CopyingAccessorsPerson.class);

        assertEquals("Paris", person.storedAddress().getCity());
        assertEquals("75001", person.storedAddress().getZip());
    }

    @Test
    void dottedColumnCopyingGettersTwoLevels() {
        final CopyingGetterCompany company = CassandraExecutor.toEntity(v4Row(new String[] { "owner.address.city" }, "Oslo"), CopyingGetterCompany.class);

        assertEquals("Oslo", company.storedOwner().storedAddress().getCity());
    }

    @Test
    void dottedColumnCollectionIntermediateLeftWholeToPathSetter() {
        final PlainBookOwner plain = CassandraExecutor.toEntity(v4Row(new String[] { "book.addresses.city" }, "Paris"), PlainBookOwner.class);
        assertEquals(1, plain.getBook().getAddresses().size());
        assertEquals("Paris", plain.getBook().getAddresses().get(0).getCity());

        final List<Address> addresses = CassandraExecutor.toEntity(v4Row(new String[] { "book.addresses.city" }, "Paris"), CopyingGetterBookOwner.class)
                .getBook()
                .getAddresses();
        assertNotNull(addresses);
        assertEquals(1, addresses.size());
        assertEquals("Paris", addresses.get(0).getCity());
    }

    @Test
    void dottedColumnsRecordTargetWriteIntoNestedBean() {
        final RecordPerson person = CassandraExecutor.toEntity(v4Row(new String[] { "id", "address.city", "address.zip" }, "1", "Paris", "75001"),
                RecordPerson.class);

        assertEquals("1", person.id());
        assertEquals("Paris", person.address().getCity());
        assertEquals("75001", person.address().getZip());
    }

    @Test
    void dottedColumnsCopyingSetterKeepFirstValueSingleAndTwoLevels() {
        final Row row = v4Row(new String[] { "id", "address.city", "address.zip" }, "p1", "Paris", "75001");
        final CopyingPerson person = CassandraExecutor.toEntity(row, CopyingPerson.class);
        assertEquals("p1", person.getId());
        assertEquals("Paris", person.getAddress().getCity());
        assertEquals("75001", person.getAddress().getZip());
        assertEquals("Paris", CassandraExecutor.toList(v4Result(row), CopyingPerson.class).get(0).getAddress().getCity());

        final CopyingPerson single = CassandraExecutor.toEntity(v4Row(new String[] { "address.city" }, "Paris"), CopyingPerson.class);
        assertNotNull(single.getAddress());
        assertEquals("Paris", single.getAddress().getCity());

        final CopyingCompany company = CassandraExecutor
                .toEntity(v4Row(new String[] { "owner.id", "owner.address.city", "owner.address.zip" }, "p1", "Paris", "75001"), CopyingCompany.class);
        assertEquals("p1", company.getOwner().getId());
        assertEquals("Paris", company.getOwner().getAddress().getCity());
        assertEquals("75001", company.getOwner().getAddress().getZip());
    }

    @Test
    void dottedColumnsPlainSetterAndUnresolvedPath() {
        final PlainPerson person = CassandraExecutor.toEntity(v4Row(new String[] { "address.city", "address.zip" }, "Paris", "75001"), PlainPerson.class);
        assertEquals("Paris", person.getAddress().getCity());
        assertEquals("75001", person.getAddress().getZip());

        final PlainPerson unresolved = CassandraExecutor.toEntity(v4Row(new String[] { "address.unknown" }, "x"), PlainPerson.class);
        assertNull(unresolved.getAddress());
    }

    @Test
    void dottedColumnsThroughCollectionPopulateOneElementIncludingBuilders() {
        final Row row = v4Row(new String[] { "towns.city", "towns.country" }, "Paris", "France");

        assertAll(() -> {
            final List<Town> towns = CassandraExecutor.toEntity(row, TownBook.class).getTowns();
            assertEquals(1, towns.size());
            assertEquals("Paris", towns.get(0).getCity());
        }, () -> {
            final List<Town> towns = CassandraExecutor.toEntity(row, PrefilledTownBook.class).getTowns();
            assertEquals(2, towns.size());
            assertEquals("Paris", towns.get(0).getCity());
            assertEquals("Oslo", towns.get(1).getCity());
        }, () -> {
            final List<Town> towns = CassandraExecutor.toEntity(row, EmptyTownBook.class).getTowns();
            assertEquals(1, towns.size());
            assertEquals("Paris", towns.get(0).getCity());
        }, () -> {
            final List<Town> towns = CassandraExecutor.toEntity(row, BuiltTownBook.class).getTowns();
            assertEquals(1, towns.size());
            assertEquals("Paris", towns.getFirst().getCity());
            assertEquals("France", towns.getFirst().getCountry());

            final BuiltTownBook repeated = CassandraExecutor.toList(v4Result(row), BuiltTownBook.class).getFirst();
            assertEquals("Paris", repeated.getTowns().getFirst().getCity());
            assertEquals("France", repeated.getTowns().getFirst().getCountry());
        });
    }

    @Test
    void builderMayAcceptScalarTextToConstructUnrelatedBean() {
        final String[] names = { "imported", "office.city" };
        for (final BuiltDirectory row : mapBothDrivers(BuiltDirectory.class, names, "London", "Paris")) {
            assertEquals("London", row.imported.city);
            assertEquals("Paris", row.office.city);
        }

        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                () -> mapBothDrivers(BuiltDirectory.class, new String[] { "imported", "imported.area_code" }, "London", 20));
        assertTrue(failure.getMessage().contains("imported"));
    }

    @Test
    void directBuilderColumnsSupplyBeanAndEntireSetForSubsequentDottedWrites() {
        final String[] names = { "office", "office.area_code", "members", "members.area_code", "members.note" };
        final String members = "[{\"city\":\"Paris\",\"areaCode\":1},{\"city\":\"Oslo\",\"areaCode\":2}]";
        for (final BuiltDirectory row : mapBothDrivers(BuiltDirectory.class, names, "{\"city\":\"London\"}", "20", members, "33", "changed")) {
            assertEquals("London", row.office.city);
            assertEquals(20, row.office.areaCode);
            assertEquals(2, row.members.size());
            final Detail first = row.members.getFirst();
            assertEquals("Paris", first.city);
            assertEquals(33, first.areaCode);
            assertEquals("changed", first.note);
            assertTrue(row.members.contains(first));
            assertEquals("Oslo", row.members.getLast().city);
            assertEquals(2, row.members.getLast().areaCode);
            assertNull(row.members.getLast().note);
        }
    }

    @Test
    void directBuilderReplacementsAndNullsDiscardEarlierDottedColumns() {
        final String[] names = { "office.city", "office", "office.area_code" };
        for (final BuiltDirectory row : mapBothDrivers(BuiltDirectory.class, names, "old", "{\"city\":\"new\"}", 42)) {
            assertEquals("new", row.office.city);
            assertEquals(42, row.office.areaCode);
        }
        for (final BuiltDirectory row : mapBothDrivers(BuiltDirectory.class, names, "old", null, 42)) {
            assertNull(row.office.city);
            assertEquals(42, row.office.areaCode);
        }
    }

    @Test
    void dottedColumnsResolveInheritedElementsAndKeepExistingSetMembersFindable() {
        final String[] columns = { "branches.city", "branches.area_code", "members.city", "members.area_code", "newcomers.city", "newcomers.area_code" };
        for (final Directory directory : mapBothDrivers(Directory.class, columns, "Paris", "1", "London", "20", "Berlin", "30")) {
            assertDetail(directory.branches, "Paris", 1);
            assertDetail(directory.members, "London", 20);
            assertDetail(directory.newcomers, "Berlin", 30);
            assertEquals("stored", directory.members.getFirst().note);
        }
    }

    @Test
    void dottedColumnsReachInheritedCollectionsInsideExistingSetMember() {
        final String[] columns = { "directories.members.city", "directories.members.area_code", "directories.branches.city", "directories.branches.area_code" };
        for (final Catalog catalog : mapBothDrivers(Catalog.class, columns, "London", "20", "Paris", "1")) {
            assertEquals(1, catalog.directories.size());
            final Directory directory = catalog.directories.getFirst();
            assertDetail(directory.members, "London", 20);
            assertEquals("stored", directory.members.getFirst().note);
            assertDetail(directory.branches, "Paris", 1);
            assertTrue(catalog.directories.contains(directory));
        }
    }

    @Test
    void dottedSiblingColumnsShareOneElementInSequencedAndImmutableCollections() {
        final String[] columns = { "featured.city", "featured.area_code", "recent.city", "recent.area_code", "archived.city", "archived.area_code" };
        for (final Directory directory : mapBothDrivers(Directory.class, columns, "Paris", "1", "London", "20", "Berlin", "30")) {
            assertDetail(directory.featured, "Paris", 1);
            assertDetail(directory.recent, "London", 20);
            assertDetail(directory.archived, "Berlin", 30);
        }
    }

    // ---- physical, quoted, case-folded column names & record metadata ----

    @Test
    void physicalSpellingsAreIndependentOfOrderOfSimilarProperties() throws ReflectiveOperationException {
        assertFieldOrder(SnakeAndCamel.class, new SnakeAndCamel("key", "display"), "user_id", "userid");
        assertFieldOrder(CamelAndUpper.class, new CamelAndUpper("key", "display"), "user_id", "userid");
        assertFieldOrder(UpperAndCamel.class, new UpperAndCamel("key", "display"), "userid", "user_id");
        final var first = new CamelAndUpper("one", "two");
        final var second = new UpperAndCamel("two", "one");
        final String[] columns = { "userid", "user_id" };
        for (final var row : mapBothDrivers(CamelAndUpper.class, columns, "two", "one")) {
            assertEquals(first, row);
        }
        for (final var row : mapBothDrivers(UpperAndCamel.class, columns, "two", "one")) {
            assertEquals(second, row);
        }
        for (final Object source : List.of(first, second, new SnakeAndCamel("one", "two"))) {
            assertEquals(List.of("two", "one"), List.of(CassandraExecutorBase.namedParameterValues(source, 2, false, i -> columns[i])));
        }
    }

    @Test
    void onlyCurrentProjectionCanDisambiguateExactJavaName() throws ReflectiveOperationException {
        final var value = new FoldedName("key", "display");
        final List<String> names = List.of("firstname", "first_name");
        final int[] calls = new int[names.size()];
        final IntFunction<String> once = i -> {
            assertEquals(0, calls[i]++);
            return names.get(i);
        };
        assertEquals(List.of("display", "key"), List.of(CassandraExecutorBase.namedParameterValues(value, 2, false, once)));

        assertFieldOrder(FoldedName.class, value, "first_name", "firstname");
        final String[] single = { "first_name" };
        for (final var row : mapBothDrivers(FoldedName.class, single, "only")) {
            assertEquals(new FoldedName(null, "only"), row);
        }
        assertEquals("display", CassandraExecutorBase.namedParameterValues(value, 1, false, i -> single[i])[0]);
        for (final var row : mapBothDrivers(QuotedName.class, single, "only")) {
            assertEquals(new QuotedName("only", null), row);
        }
        for (final var row : mapBothDrivers(FoldedName.class, new String[] { "FIRST_NAME", "first_name" }, "key", "display")) {
            assertEquals(value, row);
        }
    }

    @Test
    void partialProjectionsRetainOnlyAvailableNameOfShadowedProperty() {
        final var dsl = CqlBuilder.Dsl.PLC;
        assertEquals("SELECT first_name FROM chainedName", dsl.select("code").from(ChainedName.class).build().query());
        assertEquals("SELECT FIRST_NAME FROM chainedQuotes", dsl.select("firstName").from(ChainedQuotes.class).build().query());
        final String[] single = { "first_name" };
        for (final var row : mapBothDrivers(ChainedName.class, single, "id")) {
            assertEquals(new ChainedName("id", null, null), row);
        }

        final var value = new ChainedQuotes("id", "display", "mixed", "upper");
        for (final var row : mapBothDrivers(ChainedQuotes.class, single, "id")) {
            assertEquals(new ChainedQuotes("id", null, null, null), row);
        }
        for (final var row : mapBothDrivers(ChainedQuotes.class, new String[] { "firstName", "FIRST_NAME", "first_name", "firstname" }, "mixed", "upper", "id",
                "display")) {
            assertEquals(value, row);
        }
        assertEquals("id", CassandraExecutorBase.namedParameterValues(value, 1, false, i -> single[i])[0]);
        assertEquals("display", CassandraExecutorBase.namedParameterValues(value, 1, true, i -> single[i])[0]);
    }

    @Test
    void incompleteRecordMetadataCannotDropOrReplaceComponent() throws ReflectiveOperationException {
        final var value = new SimilarNames("given", "family");
        final var dsl = CqlBuilder.Dsl.PSC;
        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> dsl.insert(value).into("items").build());
        assertTrue(failure.getMessage().contains("FirstName"), failure.getMessage());
        assertThrows(IllegalArgumentException.class, () -> dsl.insert(SimilarNames.class).into("items").build());
        assertThrows(IllegalArgumentException.class, () -> dsl.batchInsert(List.of(value)).into("items").build());
        assertThrows(IllegalArgumentException.class, () -> dsl.selectFrom(SimilarNames.class).build());
        assertThrows(IllegalArgumentException.class, () -> dsl.update(SimilarNames.class).build());
        final var update = dsl.update("items").set("start", "ok");
        assertThrows(IllegalArgumentException.class, () -> update.set(value));
        assertEquals("UPDATE items SET start = ?, note = ?", update.set("note").build().query());

        final String[] names = { "given", "family" };
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(v4Row(names, "a", "b"), SimilarNames.class));
        assertThrows(IllegalArgumentException.class,
                () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(v3Result(v3Row(names, "a", "b")), SimilarNames.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.namedParameterValues(value, 2, true, List.of("firstName", "FirstName")::get));
        final var type4 = v4UdtType(names);
        final var type3 = v3UdtType(names);
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.UDTCodec.create(type4, SimilarNames.class).encode(value, ProtocolVersion.V4));
        assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.UDTCodec.create(type3, SimilarNames.class)
                .serialize(value, com.datastax.driver.core.ProtocolVersion.V4));

        final var reversed = new ReversedNames("family", "given");
        final IllegalArgumentException missingField = assertThrows(IllegalArgumentException.class, () -> dsl.insert(reversed).into("items").build());
        assertTrue(missingField.getMessage().contains("firstName"), missingField.getMessage());
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(v4Row(names, "a", "b"), ReversedNames.class));
        assertThrows(IllegalArgumentException.class,
                () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(v3Result(v3Row(names, "a", "b")), ReversedNames.class));
        assertThrows(IllegalArgumentException.class,
                () -> CassandraExecutorBase.namedParameterValues(reversed, 2, true, List.of("FirstName", "firstName")::get));
        assertThrows(IllegalArgumentException.class, () -> dsl.insert(new SimilarFlags(true, false)).into("items").build());

        for (final var row : mapBothDrivers(ComputedField.class, new String[] { "name" }, "ok")) {
            assertEquals(new ComputedField("ok"), row);
        }
    }

    @Test
    void camelCaseSelectsCannotHideOwnerOfFoldedColumn() {
        final var dsl = CqlBuilder.Dsl.PLC;
        assertEquals("SELECT FIRST_NAME AS \"firstName\", firstName FROM items", dsl.select(FoldedName.class).from("items").build().query());
        assertEquals("SELECT \"first_name\" AS \"firstName\", firstName FROM items", dsl.select(QuotedName.class).from("items").build().query());
        assertEquals("SELECT firstName AS \"chosen\" FROM foldedName", dsl.select(Map.of("first_name", "chosen")).from(FoldedName.class).build().query());
        assertEquals("SELECT \"userId\" AS \"userID\", user_id FROM items", CqlBuilder.Dsl.PSC.select(QuotedAcronym.class).from("items").build().query());
        assertThrows(IllegalArgumentException.class, () -> CqlBuilder.Dsl.PSC.insert(FoldedName.class).into("items").build());

        final FoldedName expected = new FoldedName("code", "label");
        for (final String first : List.of("first_name", "firstName")) {
            for (final FoldedName row : mapBothDrivers(FoldedName.class, new String[] { first, "firstname" }, "code", "label")) {
                assertEquals(expected, row);
            }
            for (final QuotedName row : mapBothDrivers(QuotedName.class, new String[] { "firstname", first }, "label", "code")) {
                assertEquals(new QuotedName("code", "label"), row);
            }
        }
        final List<String> physical = List.of("first_name", "firstname");
        assertEquals(List.of("code", "label"), List.of(CassandraExecutorBase.namedParameterValues(expected, 2, false, physical::get)));
        assertEquals(List.of("label", "code"), List.of(CassandraExecutorBase.namedParameterValues(expected, 2, true, List.of("first_name", "firstName")::get)));
    }

    @Test
    void explicitColumnTypesTakePrecedenceOverImplicitSpellingsInEitherOrder() {
        final String[] names = { "firstname", "first_name" };
        final var expected = new FoldedNumber(42L, "display");
        for (final FoldedNumber row : mapBothDrivers(FoldedNumber.class, names, "display", "42")) {
            assertEquals(expected, row);
        }
        final var v4 = CassandraExecutor.extractData(v4Result(v4Row(names, "display", "42")), FoldedNumber.class);
        final var v3 = com.landawn.abacus.da.cassandra.v3.CassandraExecutor.extractData(v3Result(v3Row(names, "display", "42")), FoldedNumber.class);
        for (final var data : List.of(v4, v3)) {
            assertEquals(42L, data.getColumn("first_name").getFirst());
            assertEquals("display", data.getColumn("firstname").getFirst());
        }
        final String[] explicit = { "firstname", "alternate", "first_name" };
        for (final OtherColumn row : mapBothDrivers(OtherColumn.class, explicit, "label", "display", "code")) {
            assertEquals(new OtherColumn("code", "label", "display"), row);
        }
    }

    @Test
    void unannotatedSnakeCaseNameCanBindFoldedCamelCaseColumn() {
        final PlainSnake value = new PlainSnake("display");
        assertEquals("display", CassandraExecutorBase.namedParameterValues(value, 1, false, ignored -> "firstname")[0]);
        assertEquals("display", CassandraExecutorBase.namedParameterValues(value, 1, true, ignored -> "first_name")[0]);
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.namedParameterValues(value, 1, false, ignored -> "anothercolumn"));
    }

    @Test
    void quotedAndFoldedAssignmentsUseTheirOwnUdtFields() throws ReflectiveOperationException {
        assertFieldOrder(FoldedName.class, new FoldedName("key", "display"), "first_name", "firstname");
        assertFieldOrder(QuotedName.class, new QuotedName("key", "display"), "first_name", "firstname");
        assertFieldOrder(QuotedAcronym.class, new QuotedAcronym("key", "display"), "userId", "user_id");
        assertFieldOrder(QuotedAcronym.class, new QuotedAcronym("key", "display"), "userId", "userid");
    }

    @Test
    void quotedPhysicalNamesRemainDistinctFromAnotherPropertysAutomaticAlias() {
        final String[] names = { "firstName", "first_name" };
        final TypedSibling expected = new TypedSibling(42L, "display");
        for (final TypedSibling row : mapBothDrivers(TypedSibling.class, names, "42", "display")) {
            assertEquals(expected, row);
        }
        for (final TypedSibling row : mapBothDrivers(TypedSibling.class, new String[] { "first_name", "code" }, "display", "42")) {
            assertEquals(expected, row);
        }

        final var v4 = CassandraExecutor.extractData(v4Result(v4Row(names, "42", "display")), TypedSibling.class);
        final var v3 = com.landawn.abacus.da.cassandra.v3.CassandraExecutor.extractData(v3Result(v3Row(names, "42", "display")), TypedSibling.class);
        for (final var data : List.of(v4, v3)) {
            assertEquals(42L, data.getColumn("firstName").getFirst());
            assertEquals("display", data.getColumn("first_name").getFirst());
        }
    }

    @Test
    void quotedUdtFieldNamesArePreservedOnWireInBothDrivers() throws ReflectiveOperationException {
        assertFieldOrder(QuotedSibling.class, new QuotedSibling("key", "display"), "firstName", "first_name");
    }

    @Test
    void indistinguishableColumnNamesAreRejectedOnlyOnPhysicalAccess() {
        final String[] names = { "code" };
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(v4Row(names, "raw"), Ambiguous.class));
        assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toEntity(v3Row(names, "raw"), Ambiguous.class));
        final Ambiguous row = new Ambiguous("aliased", "ordinary");
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.namedParameterValues(row, 1, false, ignored -> "code"));
        assertEquals(List.of("ordinary", "aliased"), List.of(CassandraExecutorBase.namedParameterValues(row, 2, true, List.of("code", "alias")::get)));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(v4Row(names, "raw"), DuplicateQuoted.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(v4Row(names, "raw"), DuplicateFolded.class));
        final IllegalArgumentException ambiguous = assertThrows(IllegalArgumentException.class,
                () -> CassandraExecutor.toEntity(v4Row(names, "raw"), DuplicateImplicit.class));
        assertTrue(ambiguous.getMessage().contains("code"));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(v4Row(names, "raw"), DuplicateDeclared.class));
        assertEquals(List.of("ordinary", "aliased"),
                List.of(CassandraExecutorBase.namedParameterValues(new DuplicateImplicit("aliased", "ordinary"), 2, true, List.of("code", "alias")::get)));
    }

    @Test
    void physicalColumnNamesTakePrecedenceWhenJavaPropertyWasRenamed() {
        final String[] columns = { "other", "id", "note" };
        final Object[] values = { "42", "item", "test" };
        final Renamed renamed = new Renamed(42L, "item", "test");
        for (final Renamed row : mapBothDrivers(Renamed.class, columns, values)) {
            assertEquals(renamed, row);
        }

        final String[] swapped = { "label", "id", "note" };
        for (final Swapped row : mapBothDrivers(Swapped.class, swapped, values)) {
            assertEquals(new Swapped(42L, "item", "test"), row);
        }

        final var v4 = CassandraExecutor.extractData(v4Result(v4Row(swapped, values)), Swapped.class);
        final var v3 = com.landawn.abacus.da.cassandra.v3.CassandraExecutor.extractData(v3Result(v3Row(swapped, values)), Swapped.class);
        for (final var data : List.of(v4, v3)) {
            assertEquals(42L, data.getColumn("label").getFirst());
            assertEquals("item", data.getColumn("id").getFirst());
        }
    }

    @Test
    void quotedIdentifiersAndCaseSensitiveAliasesMatchDriversInternalNames() {
        for (final CaseSensitive row : mapBothDrivers(CaseSensitive.class, new String[] { "UPC", "upc" }, "42", "item")) {
            assertEquals(new CaseSensitive(42L, "item"), row);
        }

        final String[] columns = { "UPC", "upc", "odd\"name" };
        for (final Quoted row : mapBothDrivers(Quoted.class, columns, "42", "item", "test")) {
            assertEquals(new Quoted(42L, "item", "test"), row);
        }
    }

    // ---- UDT field names, physical names, and generic UDT bindings ----

    @Test
    void distinctFieldNamesMustNotMergeWhenDecodedAsMapKeys() {
        final UserDefinedType udt = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("encoded"))
                .withField(CqlIdentifier.fromInternal("QQ=="), DataTypes.TEXT)
                .withField(CqlIdentifier.fromInternal("QR=="), DataTypes.TEXT)
                .build();
        final Row value = v4Row(new String[] { "mbb" }, udt.newValue().setString(1, "other"));
        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(value, BinaryKeyHolder.class));
        assertTrue(failure.getMessage().contains("distinct keys"), failure.getMessage());
    }

    @Test
    @SuppressWarnings("rawtypes")
    void udtFieldsUseExactNamesEvenWhenInputMapDoesNot() {
        final UserDefinedType type = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("case_sensitive"))
                .withField(CqlIdentifier.fromInternal("upc"), DataTypes.TEXT)
                .withField(CqlIdentifier.fromInternal("UPC"), DataTypes.TEXT)
                .build();
        final UserDefinedType outer = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("outer_case"))
                .withField(CqlIdentifier.fromInternal("payload"), type)
                .build();
        final var codec = CassandraExecutor.UDTCodec.create(type, Map.class);
        final var nested = CassandraExecutor.UDTCodec.create(outer, Map.class);
        final Map<String, String> folded = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        folded.put("upc", "lower");
        final var expected = type.newValue().setString(0, "lower");
        assertEquals(expected, codec.serialize(folded));
        assertEquals(expected, nested.serialize(Map.of("payload", folded)).getUdtValue(0));
        folded.clear();
        folded.put("UpC", "neither");
        assertThrows(CodecNotFoundException.class, () -> codec.serialize(folded));
        assertThrows(CodecNotFoundException.class, () -> nested.serialize(Map.of("payload", folded)));

        final Map<String, String> identity = new IdentityHashMap<>();
        identity.put(new String("upc"), "lower");
        assertEquals(expected, codec.serialize(identity));
        identity.put(new String("upc"), "other");
        assertThrows(IllegalArgumentException.class, () -> codec.serialize(identity));
    }

    @Test
    void udtAndPositionalColumnsUsePhysicalNamesWhileExplicitMarkersUsePropertyNames() {
        final SwappedAddress source = new SwappedAddress(7, "Oak");
        final var codec = CassandraExecutor.UDTCodec.create(ADDR, SwappedAddress.class);
        assertEquals(source, codec.deserialize(addr("Oak", 7)));
        assertEquals(addr("Oak", 7), codec.serialize(source));

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, true, new String[] { "street", "zip" }, DataTypes.TEXT, DataTypes.INT)) {
            final Object[] expected = { "Oak", 7 };
            assertArrayEquals(expected, fixture.bind("INSERT INTO t(street,zip) VALUES (?,?)", source));
            assertArrayEquals(expected, fixture.bind("INSERT INTO t(street,zip) VALUES (:zip,:street)", source));
        }
    }

    @Test
    void preparedColumnsAndNamedMarkersResolveQuotedSiblingsIndependently() {
        final QuotedAddress source = new QuotedAddress("key", "display");
        final String insert = "INSERT INTO items (\"firstName\", first_name) VALUES ";
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, true, new String[] { "firstName", "first_name" }, DataTypes.TEXT, DataTypes.TEXT)) {
            final Object[] expected = { "key", "display" };
            assertArrayEquals(expected, fixture.bind(insert + "(?, ?)", source));
            assertArrayEquals(expected, fixture.bind(insert + "(:code, :firstName)", source));
            assertArrayEquals(expected, fixture.bind(insert + "(?, ?)", Map.of("firstName", "key", "first_name", "display")));
        }
    }

    @Test
    void udtFieldsUseGenericBindingOfEachProperty() {
        final BigDecimal exact = new BigDecimal("9007199254740993.12345678901234567890");
        final String[] cols = { "amount", "encoded", "label" };
        final Row row = v4Row(cols, addr(exact.toString(), 1), addr("AQI=", 2), addr("Oak", 3));
        final AddressViews expected = new AddressViews(new TypedAddress<>(exact, 1), new TypedAddress<>(ByteBuffer.wrap(new byte[] { 1, 2 }), 2),
                new TypedAddress<>("Oak", 3));

        assertEquals(expected, CassandraExecutor.toEntity(row, AddressViews.class));
        assertEquals(expected, CassandraExecutor.toList(v4Result(row), AddressViews.class).getFirst());
        final Dataset data = CassandraExecutor.extractData(v4Result(row), AddressViews.class);
        assertEquals(expected.amount(), data.getColumn("amount").getFirst());
        assertEquals(expected.encoded(), data.getColumn("encoded").getFirst());
        assertEquals(expected.label(), data.getColumn("label").getFirst());
    }

    @Test
    void nestedSingletonUdtFieldsPreserveEveryLevelOfKeyIdentity() {
        final String[] cols = { "addresses" };
        final var first = new TypedAddress<>(List.of(List.of(new BigDecimal("1.00"))), 3);
        final var second = new TypedAddress<>(List.of(List.of(new BigDecimal("1.000"))), 3);
        for (int depth = 0; depth <= 2; depth++) {
            final String open = "[".repeat(depth);
            final String close = "]".repeat(depth);
            final var pair = List.of(addr(open + "1.00" + close, 3), addr(open + "1.000" + close, 3));
            assertEquals(Set.of(first, second), CassandraExecutor.toEntity(v4Row(cols, pair), NestedAddresses.class).addresses());
        }
    }

    // ---- helpers & fixtures ----

    private static <T> List<T> mapBothDrivers(final Class<T> type, final String[] names, final Object... values) {
        final Row v4 = v4Row(names, values);
        final com.datastax.driver.core.Row v3 = v3Row(names, values);
        return List.of(CassandraExecutor.toEntity(v4, type), CassandraExecutor.toList(v4Result(v4), type).getFirst(),
                com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toEntity(v3, type),
                com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(v3Result(v3), type).getFirst());
    }

    private static <T> void assertFieldOrder(final Class<T> bean, final T value, final String first, final String second) throws ReflectiveOperationException {
        final var type4 = v4UdtType(first, second);
        final var v4 = CassandraExecutor.UDTCodec.create(type4, bean);
        final var raw4 = TypeCodecs.udtOf(type4);
        final var expected4 = type4.newValue().setString(0, "key").setString(1, "display");
        assertEquals(expected4, raw4.decode(v4.encode(value, ProtocolVersion.V4), ProtocolVersion.V4));
        assertEquals(value, v4.decode(raw4.encode(expected4, ProtocolVersion.V4), ProtocolVersion.V4));

        final var type3 = v3UdtType(first, second);
        final var v3 = com.landawn.abacus.da.cassandra.v3.CassandraExecutor.UDTCodec.create(type3, bean);
        final var raw3 = com.datastax.driver.core.TypeCodec.userType(type3);
        final var protocol = com.datastax.driver.core.ProtocolVersion.V4;
        final var expected3 = type3.newValue().setString(0, "key").setString(1, "display");
        assertEquals(expected3, raw3.deserialize(v3.serialize(value, protocol), protocol));
        assertEquals(value, v3.deserialize(raw3.serialize(expected3, protocol), protocol));
    }

    private static void assertDetail(final Collection<Detail> values, final String city, final int areaCode) {
        assertNotNull(values);
        assertEquals(1, values.size());
        final Detail detail = values.iterator().next();
        assertEquals(city, detail.city);
        assertEquals(areaCode, detail.areaCode);
        assertTrue(values.contains(detail));
    }

    private static Row v4Row(final String[] names, final Object... values) {
        final Row row = mock(Row.class);
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);
        when(row.getColumnDefinitions()).thenReturn(columns);
        when(columns.size()).thenReturn(names.length);
        for (int i = 0; i < names.length; i++) {
            final ColumnDefinition column = mock(ColumnDefinition.class);
            when(columns.get(i)).thenReturn(column);
            when(column.getName()).thenReturn(CqlIdentifier.fromInternal(names[i]));
            when(column.getType()).thenReturn(DataTypes.TEXT);
            when(row.getObject(i)).thenReturn(values[i]);
        }
        return row;
    }

    private static ResultSet v4Result(final Row... rows) {
        final ResultSet result = mock(ResultSet.class);
        final ColumnDefinitions metadata = rows[0].getColumnDefinitions();
        when(result.getColumnDefinitions()).thenReturn(metadata);
        when(result.getAvailableWithoutFetching()).thenReturn(rows.length);
        when(result.iterator()).thenAnswer(invocation -> Arrays.asList(rows).iterator());
        when(result.all()).thenReturn(Arrays.asList(rows));
        return result;
    }

    private static UserDefinedType v4UdtType(final String... names) {
        final CodecRegistry registry = new DefaultCodecRegistry("column-path-udt");
        return new DefaultUserDefinedType(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("named"), false,
                Arrays.stream(names).map(CqlIdentifier::fromInternal).toList(), Collections.nCopies(names.length, DataTypes.TEXT), new AttachmentPoint() {
                    @Override
                    public ProtocolVersion getProtocolVersion() {
                        return ProtocolVersion.V4;
                    }

                    @Override
                    public CodecRegistry getCodecRegistry() {
                        return registry;
                    }
                });
    }

    private static com.datastax.driver.core.Row v3Row(final String[] names, final Object... values) {
        final com.datastax.driver.core.Row row = mock(com.datastax.driver.core.Row.class);
        final com.datastax.driver.core.ColumnDefinitions columns = mock(com.datastax.driver.core.ColumnDefinitions.class);
        when(row.getColumnDefinitions()).thenReturn(columns);
        when(columns.size()).thenReturn(names.length);
        for (int i = 0; i < names.length; i++) {
            when(columns.getName(i)).thenReturn(names[i]);
            when(columns.getType(i)).thenReturn(com.datastax.driver.core.DataType.text());
            when(row.getObject(i)).thenReturn(values[i]);
        }
        return row;
    }

    private static com.datastax.driver.core.ResultSet v3Result(final com.datastax.driver.core.Row... rows) {
        final com.datastax.driver.core.ResultSet result = mock(com.datastax.driver.core.ResultSet.class);
        final com.datastax.driver.core.ColumnDefinitions metadata = rows[0].getColumnDefinitions();
        when(result.getColumnDefinitions()).thenReturn(metadata);
        when(result.getAvailableWithoutFetching()).thenReturn(rows.length);
        when(result.iterator()).thenAnswer(invocation -> Arrays.asList(rows).iterator());
        when(result.all()).thenReturn(Arrays.asList(rows));
        when(result.one()).thenReturn(rows[0]);
        return result;
    }

    private static com.datastax.driver.core.UserType v3UdtType(final String... names) throws ReflectiveOperationException {
        final var fieldConstructor = com.datastax.driver.core.UserType.Field.class.getDeclaredConstructor(String.class,
                com.datastax.driver.core.DataType.class);
        fieldConstructor.setAccessible(true);
        final var typeConstructor = com.datastax.driver.core.UserType.class.getDeclaredConstructor(String.class, String.class, boolean.class, Collection.class,
                com.datastax.driver.core.ProtocolVersion.class, com.datastax.driver.core.CodecRegistry.class);
        typeConstructor.setAccessible(true);
        final List<com.datastax.driver.core.UserType.Field> fields = new ArrayList<>();
        for (final String name : names) {
            fields.add(fieldConstructor.newInstance(name, com.datastax.driver.core.DataType.text()));
        }
        return typeConstructor.newInstance("ks", "named", false, fields, com.datastax.driver.core.ProtocolVersion.V4,
                new com.datastax.driver.core.CodecRegistry());
    }

    private static final class SessionFixture implements AutoCloseable {
        final CqlSession session = mock(CqlSession.class);
        final PreparedStatement prepared = mock(PreparedStatement.class);
        final List<Object[]> binds = new ArrayList<>();
        final CassandraExecutor executor;

        SessionFixture(final String[] variableNames, final DataType... variableTypes) {
            final DriverContext context = mock(DriverContext.class);
            when(session.getContext()).thenReturn(context);
            when(context.getCodecRegistry()).thenReturn(CodecRegistry.DEFAULT);
            final ColumnDefinitions variables = mock(ColumnDefinitions.class);
            when(variables.size()).thenReturn(variableNames.length);
            for (int i = 0; i < variableNames.length; i++) {
                final ColumnDefinition variable = mock(ColumnDefinition.class);
                when(variables.get(i)).thenReturn(variable);
                when(variable.getName()).thenReturn(CqlIdentifier.fromInternal(variableNames[i]));
                when(variable.getType()).thenReturn(variableTypes[i]);
            }
            when(prepared.getVariableDefinitions()).thenReturn(variables);
            when(prepared.bind(any(Object[].class))).thenAnswer(invocation -> {
                binds.add(((Object[]) invocation.getRawArguments()[0]).clone());
                return mock(BoundStatement.class);
            });
            when(session.prepare(anyString())).thenReturn(prepared);
            when(session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));
            executor = new CassandraExecutor(session);
        }

        @Override
        public void close() {
            executor.close();
        }
    }

    public static class FieldBean {
        public byte[] data;
        public String addr;
        public LocalDateTime ts;
        public Optional<String> text;
        @Column("user_name")
        public String name;
        public Integer b;
    }

    public static class GetterBean {
        private String a;
        private Integer b;

        public String getA() {
            return a;
        }

        public void setA(final String a) {
            this.a = a;
        }

        public Integer getB() {
            return b;
        }

        public void setB(final Integer b) {
            this.b = b;
        }
    }

    public static class ValueBase<T> {
        private T value;

        public T getValue() {
            return value;
        }

        public void setValue(final T value) {
            this.value = value;
        }
    }

    public static class LongValue extends ValueBase<Long> {
    }

    public static class TextValue extends ValueBase<String> {
    }

    public static class OptionalTextValue extends ValueBase<Optional<String>> {
    }

    public static class ValueArrayBase<T> {
        private T[] values;

        public T[] getValues() {
            return values;
        }

        public void setValues(final T[] values) {
            this.values = values;
        }
    }

    public static class TextArray extends ValueArrayBase<String> {
    }

    public static class AliasBean {
        @JsonXmlField(aliases = "nm")
        private String name;

        public String getName() {
            return name == null ? null : name.toUpperCase(Locale.ROOT);
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class PrefixShadowBean {
        private String active;
        private Integer children;
        public String isActive;
        public String hasChildren;

        public String getActive() {
            return active;
        }

        public void setActive(final String active) {
            this.active = active;
        }

        public Integer getChildren() {
            return children;
        }

        public void setChildren(final Integer children) {
            this.children = children;
        }
    }

    public static class AcronymBean {
        @JsonXmlField(name = "theId")
        private String ID;
        @JsonXmlField(aliases = "link")
        private String URL;

        public String getID() {
            return ID == null ? null : ID.toUpperCase(Locale.ROOT);
        }

        public void setID(final String id) {
            ID = id;
        }

        public String getURL() {
            return URL == null ? null : URL.toUpperCase(Locale.ROOT);
        }

        public void setURL(final String url) {
            URL = url;
        }
    }

    public static class CaseSiblingBean {
        public String ID;
        private String id;

        public String getId() {
            return id == null ? null : id + "-getter";
        }

        public void setId(final String id) {
            this.id = id;
        }
    }

    public static class ColumnShadowBean {
        private Integer active;
        private Integer id;
        @Column("active_flag")
        public String isActive;
        @Column("ident")
        public String ID;

        public Integer getActive() {
            return active;
        }

        public void setActive(final Integer active) {
            this.active = active;
        }

        public Integer getId() {
            return id;
        }

        public void setId(final Integer id) {
            this.id = id;
        }
    }

    public static class ColumnAndNameBean {
        private Integer active;
        @Column("active_flag")
        public String isActive;
        public Long active_flag;

        public Integer getActive() {
            return active;
        }

        public void setActive(final Integer active) {
            this.active = active;
        }
    }

    public static class AcronymSiblingBean {
        public String url;
        private Integer URL;

        public Integer getURL() {
            return URL;
        }

        public void setURL(final Integer url) {
            URL = url;
        }
    }

    public static class LongAliasBean {
        @JsonXmlField(aliases = "nm")
        private Long name;

        public Long getName() {
            return name;
        }

        public void setName(final Long name) {
            this.name = name;
        }
    }

    public static class CaseTypeSiblingBean {
        public String ID;
        private Integer id;

        public Integer getId() {
            return id;
        }

        public void setId(final Integer id) {
            this.id = id;
        }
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

    public static class PlainPerson {
        private Address address;

        public Address getAddress() {
            return address;
        }

        public void setAddress(final Address address) {
            this.address = address;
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

    public static class Town {
        private String city;
        private String country;

        public String getCountry() {
            return country;
        }

        public void setCountry(final String country) {
            this.country = country;
        }

        public String getCity() {
            return city;
        }

        public void setCity(final String city) {
            this.city = city;
        }
    }

    public static class TownBook {
        private List<Town> towns;

        public List<Town> getTowns() {
            return towns;
        }

        public void setTowns(final List<Town> towns) {
            this.towns = towns;
        }
    }

    public static class PrefilledTownBook extends TownBook {
        public PrefilledTownBook() {
            final Town rome = new Town();
            rome.setCity("Rome");
            final Town oslo = new Town();
            oslo.setCity("Oslo");
            setTowns(new ArrayList<>(List.of(rome, oslo)));
        }
    }

    public static class EmptyTownBook extends TownBook {
        public EmptyTownBook() {
            setTowns(new ArrayList<>());
        }
    }

    public static final class BuiltTownBook {
        private final List<Town> towns;

        BuiltTownBook(final List<Town> towns) {
            this.towns = towns;
        }

        public List<Town> getTowns() {
            return towns;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private List<Town> towns;

            public Builder towns(final List<Town> towns) {
                this.towns = List.copyOf(towns);
                return this;
            }

            public BuiltTownBook build() {
                return new BuiltTownBook(towns);
            }
        }
    }

    public static class Detail {
        public String city;
        public int areaCode;
        public String note;

        @Override
        public int hashCode() {
            return areaCode;
        }

        @Override
        public boolean equals(final Object obj) {
            return obj instanceof final Detail other && areaCode == other.areaCode;
        }
    }

    public static class Branches extends ArrayList<Detail> {
        private static final long serialVersionUID = 1L;
    }

    public static class Members extends LinkedHashSet<Detail> {
        private static final long serialVersionUID = 1L;
    }

    public static class Directory {
        public Branches branches;
        public Members members = new Members();
        public Members newcomers;
        public SequencedCollection<Detail> featured;
        public SequencedSet<Detail> recent;
        public ImmutableCollection<Detail> archived;

        public Directory() {
            final Detail member = new Detail();
            member.note = "stored";
            members.add(member);
        }

        @Override
        public int hashCode() {
            return members.hashCode();
        }

        @Override
        public boolean equals(final Object obj) {
            return obj instanceof final Directory other && members.equals(other.members);
        }
    }

    public static class Catalog {
        public LinkedHashSet<Directory> directories = new LinkedHashSet<>(List.of(new Directory()));
    }

    public static final class BuiltDirectory {
        private final Detail office;
        private final Members members;
        private final Detail imported;

        private BuiltDirectory(final Builder builder) {
            office = builder.office;
            members = builder.members;
            imported = builder.imported;
        }

        public Detail getOffice() {
            return office;
        }

        public Members getMembers() {
            return members;
        }

        public Detail getImported() {
            return imported;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private Detail office;
            private Members members;
            private Detail imported;

            public Builder office(final Detail value) {
                office = value;
                return this;
            }

            public Builder members(final Members value) {
                members = value;
                return this;
            }

            public Builder imported(final String city) {
                imported = new Detail();
                imported.city = city;
                return this;
            }

            public BuiltDirectory build() {
                return new BuiltDirectory(this);
            }
        }
    }

    public record Renamed(@Column(name = "other") Long id, @Column(name = "id") String label, String note) {
    }

    public record Swapped(@Column(name = "label") Long id, @Column(name = "id") String label, String note) {
    }

    public record CaseSensitive(@Column(name = "UPC") Long code, @Column(name = "upc") String label) {
    }

    public record Quoted(@Column(name = "\"UPC\"") Long code, @Column(name = "upc") String label, @Column(name = "\"odd\"\"name\"") String note) {
    }

    public record QuotedSibling(@Column(name = "\"firstName\"") String code, String firstName) {
    }

    public record TypedSibling(@Column(name = "\"firstName\"") Long code, String firstName) {
    }

    public record FoldedName(@Column(name = "FIRST_NAME") String firstName, String first_name) {
    }

    public record QuotedName(@Column(name = "\"first_name\"") String firstName, String first_name) {
    }

    public record FoldedNumber(@Column(name = "FIRST_NAME") Long id, String first_name) {
    }

    public record QuotedAcronym(@Column(name = "\"userId\"") String userID, String userId) {
    }

    public record SnakeAndCamel(String user_id, String userId) {
    }

    public record CamelAndUpper(String userId, String USERID) {
    }

    public record UpperAndCamel(String USERID, String userId) {
    }

    public record ChainedName(@Column(name = "first_name") String code, String first_name, @Column(name = "code") String other) {
    }

    public record ChainedQuotes(@Column(name = "FIRST_NAME") String firstName, String first_name, @Column(name = "\"firstName\"") String other,
            @Column(name = "\"FIRST_NAME\"") String uppercase) {
    }

    public record SimilarNames(@Column(name = "given") String firstName, @Column(name = "family") String FirstName) {
    }

    public record ReversedNames(@Column(name = "family") String FirstName, @Column(name = "given") String firstName) {
    }

    public record SimilarFlags(boolean active, boolean isActive) {
    }

    public record ComputedField(String name) {
        public String getDisplayName() {
            return name;
        }
    }

    public record PlainSnake(String first_name) {
    }

    public record OtherColumn(@Column(name = "FIRST_NAME") String code, @Column(name = "firstname") String label,
            @Column(name = "alternate") String first_name) {
    }

    public record Ambiguous(@Column(name = "\"code\"") String alias, String code) {
    }

    public record DuplicateQuoted(@Column(name = "\"code\"") String first, @Column(name = "\"code\"") String second) {
    }

    public record DuplicateFolded(@Column(name = "\"code\"") String first, @Column(name = "CODE") String second) {
    }

    public record DuplicateImplicit(@Column(name = "code") String alias, String code) {
    }

    public record DuplicateDeclared(@Column(name = "CODE") String first, @Column(name = "CODE") String second) {
    }

    public record BinaryKeyHolder(Map<ByteBuffer, String> mbb) {
    }

    public record SwappedAddress(@Column(name = "zip") int street, @Column(name = "street") String zip) {
    }

    public record QuotedAddress(@Column(name = "\"firstName\"") String code, String firstName) {
    }

    public record TypedAddress<T>(T street, int zip) {
    }

    public record AddressViews(TypedAddress<Number> amount, TypedAddress<ByteBuffer> encoded, TypedAddress<String> label) {
    }

    public record NestedAddresses(Set<TypedAddress<List<List<Number>>>> addresses) {
    }
}
