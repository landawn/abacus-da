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
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.HOLDER;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.INNER;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.addr;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.definitions;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.lang.ref.WeakReference;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.SequencedCollection;
import java.util.SequencedMap;
import java.util.SequencedSet;
import java.util.Set;
import java.util.TimeZone;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.data.TupleValue;
import com.datastax.oss.driver.api.core.data.UdtValue;
import com.datastax.oss.driver.api.core.detach.AttachmentPoint;
import com.datastax.oss.driver.api.core.type.DataType;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.TupleType;
import com.datastax.oss.driver.api.core.type.UserDefinedType;
import com.datastax.oss.driver.api.core.type.codec.CodecNotFoundException;
import com.datastax.oss.driver.api.core.type.codec.MappingCodec;
import com.datastax.oss.driver.api.core.type.codec.TypeCodec;
import com.datastax.oss.driver.api.core.type.codec.TypeCodecs;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.api.core.type.reflect.GenericType;
import com.datastax.oss.driver.internal.core.type.DefaultUserDefinedType;
import com.datastax.oss.driver.internal.core.type.UserDefinedTypeBuilder;
import com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.da.BoundedBeanFixtures;
import com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.Fixture;
import com.landawn.abacus.da.cassandra.CassandraExecutor.UDTCodec;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.type.TypeFactory;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.ImmutableBiMap;
import com.landawn.abacus.util.ImmutableCollection;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.u.Nullable;

/**
 * Unit tests for driver 4 UDT serialization, deserialization, {@link UDTCodec},
 * UDT field writing, UDT time/timestamp/blob conversions, bounded-bean UDT decoding,
 * and UDT/tuple field-map &amp; text formatting.
 */
public class CassandraUdtMappingTest {

    private static final TupleType INT_TEXT = DataTypes.tupleOf(DataTypes.INT, DataTypes.TEXT);
    private static final byte[] AB = { 0x41, 0x42 };
    private static final Instant INSTANT = Instant.parse("2020-01-02T03:04:05.678Z");

    private static final UserDefinedType REC = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("rec"))
            .withField(CqlIdentifier.fromInternal("street"), DataTypes.TEXT)
            .withField(CqlIdentifier.fromInternal("zip"), DataTypes.INT)
            .withField(CqlIdentifier.fromInternal("b"), DataTypes.BLOB)
            .withField(CqlIdentifier.fromInternal("ts"), DataTypes.TIMESTAMP)
            .build();

    // ---- UDTCodec creation, type validation, reuse, case/snake-case, capacity, registry lookup ----

    @Test
    @SuppressWarnings("rawtypes")
    void udtCodecCreationAndUnsupportedJavaTypeAndValueClassRejection() {
        final UserDefinedType mockUDT = mock(UserDefinedType.class);
        assertNotNull(UDTCodec.create(mockUDT, CountedBean.class));
        assertNotNull(UDTCodec.create(mockUDT, List.class));
        assertNotNull(UDTCodec.create(mockUDT, Map.class));
        assertEquals("NULL", UDTCodec.create(mockUDT, List.class).format(null));

        final UserDefinedType msgType = new DefaultUserDefinedType(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("msg_type"), false,
                List.of(CqlIdentifier.fromInternal("v")), List.of(DataTypes.INT));
        final UDTCodec<String> stringCodec = UDTCodec.create(msgType, String.class);
        final UDTCodec<Map> mapCodec = UDTCodec.create(msgType, Map.class);
        final ByteBuffer bytes = mapCodec.encode(Map.of("v", 1), ProtocolVersion.V4);

        final IllegalArgumentException encodeError = assertThrows(IllegalArgumentException.class, () -> stringCodec.encode("x", ProtocolVersion.V4));
        final IllegalArgumentException decodeError = assertThrows(IllegalArgumentException.class, () -> stringCodec.decode(bytes, ProtocolVersion.V4));
        assertTrue(encodeError.getMessage().startsWith("Invalid Java class type: java.lang.String."), encodeError.getMessage());
        assertTrue(decodeError.getMessage().startsWith("Invalid Java class type: java.lang.String."), decodeError.getMessage());

        final var calendarCodec = UDTCodec.create(ADDR, GregorianCalendar.class);
        assertThrows(IllegalArgumentException.class, () -> calendarCodec.encode(new GregorianCalendar(), ProtocolVersion.DEFAULT));
    }

    @Test
    @SuppressWarnings("rawtypes")
    void udtCodecReusedAcrossValuesKeepsFieldBindingsAndHandlesCaseDistinctAndSnakeCaseFields() {
        final UserDefinedType countedType = new DefaultUserDefinedType(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("counted"), false,
                List.of(CqlIdentifier.fromInternal("name"), CqlIdentifier.fromInternal("order_count")), List.of(DataTypes.TEXT, DataTypes.INT));
        final UDTCodec<CountedBean> beanCodec = UDTCodec.create(countedType, CountedBean.class);
        final UDTCodec<Map> mapCodec = UDTCodec.create(countedType, Map.class);
        final ProtocolVersion v4 = ProtocolVersion.V4;

        final List<Executable> checks = new ArrayList<>();
        for (int i = 1; i <= 3; i++) {
            final int n = i;
            final CountedBean source = new CountedBean("n" + n, n);
            checks.add(() -> {
                final CountedBean decoded = beanCodec.decode(beanCodec.encode(source, v4), v4);
                assertEquals("n" + n, decoded.getName());
                assertEquals(n, decoded.getOrderCount());
            });
            checks.add(() -> {
                final Map<String, Object> map = new LinkedHashMap<>();
                map.put("name", "m" + n);
                map.put("order_count", n == 2 ? null : n);
                assertEquals(map, mapCodec.decode(mapCodec.encode(map, v4), v4));
                assertEquals(map, mapCodec.decode(beanCodec.encode(n == 2 ? new CountedBean("m2", null) : new CountedBean("m" + n, n), v4), v4));
            });
        }
        assertAll(checks);

        final UserDefinedType caseType = new DefaultUserDefinedType(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("case_type"), false,
                List.of(CqlIdentifier.fromInternal("Val"), CqlIdentifier.fromInternal("val")), List.of(DataTypes.INT, DataTypes.INT));
        final UDTCodec<Map> caseMapCodec = UDTCodec.create(caseType, Map.class);
        final Map<?, ?> caseDecoded = caseMapCodec.decode(caseMapCodec.encode(Map.of("Val", 1, "val", 2), v4), v4);
        assertEquals(1, caseDecoded.get("Val"));
        assertEquals(2, caseDecoded.get("val"));

        final UserDefinedType snakeType = new DefaultUserDefinedType(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("snake_type"), false,
                List.of(CqlIdentifier.fromInternal("first_name"), CqlIdentifier.fromInternal("ghost")), List.of(DataTypes.TEXT, DataTypes.TEXT));
        final UDTCodec<SnakePerson> snakeBeanCodec = UDTCodec.create(snakeType, SnakePerson.class);
        final UDTCodec<Map> snakeMapCodec = UDTCodec.create(snakeType, Map.class);
        final Map<String, Object> snakeInput = new LinkedHashMap<>();
        snakeInput.put("first_name", "Ada");
        snakeInput.put("ghost", "ignored");
        final SnakePerson person = snakeBeanCodec.decode(snakeMapCodec.encode(snakeInput, v4), v4);
        final Map<?, ?> snakeWritten = snakeMapCodec.decode(snakeBeanCodec.encode(new SnakePerson("Grace"), v4), v4);
        assertEquals("Ada", person.getFirstName());
        assertEquals("Grace", snakeWritten.get("first_name"));
        assertNull(snakeWritten.get("ghost"));
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked", "deprecation" })
    void udtCodecFormatAndEncodeOfDriverUdtValueThroughRegistryLookup() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("udt-registry-lookup");
        final UserDefinedType userType = new DefaultUserDefinedType(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("counted_reg"), false,
                List.of(CqlIdentifier.fromInternal("name"), CqlIdentifier.fromInternal("order_count")), List.of(DataTypes.TEXT, DataTypes.INT));
        userType.attach(attachmentPoint(registry));
        final UDTCodec<CountedBean> codec = UDTCodec.create(userType, CountedBean.class);
        registry.register(codec);

        final UdtValue udtValue = userType.newValue().setString(0, "n1").setInt(1, 7);
        final ProtocolVersion v4 = ProtocolVersion.V4;
        final String literal = udtValue.getFormattedContents();
        final ByteBuffer expected = TypeCodecs.udtOf(userType).encode(udtValue, v4);
        final TypeCodec lookedUp = registry.codecFor(userType);

        assertAll(() -> assertSame(codec, lookedUp), () -> assertEquals(literal, lookedUp.format(udtValue)),
                () -> assertEquals(literal, codec.format(new CountedBean("n1", 7))), () -> assertEquals("NULL", codec.format(null)),
                () -> assertEquals(expected, lookedUp.encode(udtValue, v4)), () -> assertEquals(expected, ((UDTCodec) codec).serialize(udtValue, v4)),
                () -> assertEquals(expected, codec.encode(new CountedBean("n1", 7), v4)),
                () -> assertEquals("n1", codec.decode(lookedUp.encode(udtValue, v4), v4).getName()), () -> assertNull(codec.encode(null, v4)));
    }

    @Test
    void udtAndRowConstructionKeepCapacityAndReturnRequestedMapAndCollectionClasses() {
        final SizedUdtList fields = UDTCodec.create(ADDR, SizedUdtList.class).deserialize(addr("Main", 7));
        assertEquals(2, fields.sizeHint);
        final ColumnDefinitions columns = definitions("street", "zip");
        final SizedUdtList row = CassandraExecutor.toList(resultSet(columns, row(columns, "Main", 7)), SizedUdtList.class).getFirst();
        assertEquals(-1, row.sizeHint);
        assertEquals(fields, row);

        final UdtValue address = addr("Main", 7);
        final Map<?, ?> ordered = UDTCodec.create(ADDR, SequencedMap.class).deserialize(address);
        assertEquals(List.of("street", "zip"), List.copyOf(ordered.keySet()));
        final Map<?, ?> immutable = UDTCodec.create(ADDR, ImmutableBiMap.class).deserialize(address);
        assertInstanceOf(ImmutableBiMap.class, immutable);
        assertEquals(Map.of("street", "Main", "zip", 7), immutable);
        assertThrows(UnsupportedOperationException.class, immutable::clear);
        final NamedAddress projection = CassandraExecutor.toEntity(row(definitions("address"), address), NamedAddress.class);
        assertEquals(immutable, projection.address());

        for (final Class<?> rowClass : List.of(SequencedCollection.class, SequencedSet.class, ImmutableCollection.class, CopyOnWriteArrayList.class,
                CopyOnWriteArraySet.class)) {
            final Object result = UDTCodec.create(ADDR, rowClass).deserialize(address);
            assertInstanceOf(rowClass, result);
            assertEquals(List.of("Main", 7), List.copyOf((Collection<?>) result));
        }
    }

    @Test
    @SuppressWarnings("rawtypes")
    void udtCodecBlobOptionalAndNestedFieldMapRoundTrips() throws Throwable {
        final UserDefinedType blobType = new DefaultUserDefinedType(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("blob_type"), false,
                List.of(CqlIdentifier.fromInternal("data")), List.of(DataTypes.BLOB));
        final UDTCodec<BlobBean> beanCodec = UDTCodec.create(blobType, BlobBean.class);
        final UDTCodec<Map> mapCodec = UDTCodec.create(blobType, Map.class);
        final UDTCodec<List> listCodec = UDTCodec.create(blobType, List.class);

        for (final byte[] bytes : new byte[][] { new byte[0], { 1, 2, 3 } }) {
            final BlobBean bean = new BlobBean();
            bean.setData(bytes);
            assertArrayEquals(bytes, beanCodec.decode(beanCodec.encode(bean, ProtocolVersion.V4), ProtocolVersion.V4).getData());
            assertEquals(ByteBuffer.wrap(bytes), mapCodec.decode(mapCodec.encode(Map.of("data", bytes), ProtocolVersion.V4), ProtocolVersion.V4).get("data"));
            assertEquals(ByteBuffer.wrap(bytes), listCodec.decode(listCodec.encode(List.of(bytes), ProtocolVersion.V4), ProtocolVersion.V4).get(0));
            assertArrayEquals(bytes, beanCodec.parse(beanCodec.format(bean)).getData());
        }

        final ByteBuffer buffer = ByteBuffer.wrap(new byte[] { 9, 4, 5 });
        buffer.position(1);
        assertEquals(ByteBuffer.wrap(new byte[] { 4, 5 }),
                mapCodec.decode(mapCodec.encode(Map.of("data", buffer), ProtocolVersion.V4), ProtocolVersion.V4).get("data"));
        assertEquals(1, buffer.position());
        assertNull(beanCodec.decode(beanCodec.encode(new BlobBean(), ProtocolVersion.V4), ProtocolVersion.V4).getData());

        final UserDefinedType textType = fieldType("v", DataTypes.TEXT, new DefaultCodecRegistry("non-blob-bytes"));
        assertThrows(CodecNotFoundException.class, () -> UDTCodec.create(textType, Map.class).encode(Map.of("v", new byte[] { 1, 2, 3 }), ProtocolVersion.V4));

        // Optional fields unwrapped and Object.class rejected on serialize.
        final UserDefinedType optUdt = new DefaultUserDefinedType(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("opt_udt"), false,
                List.of(CqlIdentifier.fromInternal("name"), CqlIdentifier.fromInternal("count")), List.of(DataTypes.TEXT, DataTypes.INT),
                attachmentPoint(new DefaultCodecRegistry("udt-opt")));
        final UDTCodec<Map> optMapCodec = UDTCodec.create(optUdt, Map.class);
        final Map<String, Object> optInput = new LinkedHashMap<>();
        optInput.put("name", Optional.of("Ada"));
        optInput.put("count", Nullable.empty());
        final Map decodedOpt = optMapCodec.decode(optMapCodec.encode(optInput, ProtocolVersion.V4), ProtocolVersion.V4);
        assertEquals("Ada", decodedOpt.get("name"));
        assertNull(decodedOpt.get("count"));

        final UDTCodec<Object> objectCodec = UDTCodec.create(optUdt, Object.class);
        assertThrows(IllegalArgumentException.class, () -> objectCodec.encode(new Object(), ProtocolVersion.V4));
        assertThrows(IllegalArgumentException.class, () -> objectCodec.encode(List.of("Ada", 1), ProtocolVersion.V4));

        // Nested UDTs inside UDTCodec<Map> read as field maps and write back.
        final UserDefinedType outer = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("outer"))
                .withField(CqlIdentifier.fromInternal("n"), DataTypes.INT)
                .withField(CqlIdentifier.fromInternal("in"), INNER)
                .withField(CqlIdentifier.fromInternal("items"), DataTypes.listOf(INNER, true))
                .build();
        final UdtValue nestedVal = outer.newValue()
                .setInt(0, 1)
                .setUdtValue(1, INNER.newValue().setInt(0, 9))
                .setList(2, List.of(INNER.newValue().setInt(0, 7), INNER.newValue().setInt(0, 8)), UdtValue.class);
        final UDTCodec<Map> outerMapCodec = UDTCodec.create(outer, Map.class);
        final Map<?, ?> map = outerMapCodec.deserialize(nestedVal);
        assertEquals(1, map.get("n"));
        assertInstanceOf(LinkedHashMap.class, map.get("in"));
        assertEquals(Map.of("a", 9), map.get("in"));
        assertEquals(List.of(Map.of("a", 7), Map.of("a", 8)), map.get("items"));
        assertEquals(invokeToStructValue("Map<String, Object>", nestedVal), map);

        final UdtValue written = outerMapCodec.serialize(map);
        assertEquals(1, written.getInt(0));
        assertEquals(9, written.getUdtValue(1).getInt(0));
        assertEquals(8, written.getList(2, UdtValue.class).get(1).getInt(0));

        final Map<String, Object> raw = new LinkedHashMap<>();
        raw.put("n", 2);
        raw.put("in", INNER.newValue().setInt(0, 3));
        final UdtValue rawWritten = outerMapCodec.serialize(raw);
        assertEquals(3, rawWritten.getUdtValue(1).getInt(0));
        assertTrue(rawWritten.isNull(2));
    }

    @Test
    void boundedBeanUdtCodecAndToEntityRetainBoundsAndResolveOpenBoundedPositions() {
        final UserDefinedType boundedUdt = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("bounded"))
                .withField(CqlIdentifier.fromInternal("value"), DataTypes.listOf(DataTypes.TEXT))
                .build();
        assertEquals(List.of(12L), UDTCodec.create(boundedUdt, BoundedBeanFixtures.BoundedList.class).deserialize(boundedUdt.newValue(List.of("12"))).value);

        final UserDefinedType boxUdt = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("box"))
                .withField(CqlIdentifier.fromInternal("key"), DataTypes.listOf(DataTypes.TEXT))
                .withField(CqlIdentifier.fromInternal("value"), DataTypes.listOf(DataTypes.TEXT))
                .build();
        final ColumnDefinitions defs = definitions(boxUdt, "box");
        final Row r = row(defs, boxUdt.newValue(List.of("11"), List.of("12")));
        final BoundedBeanFixtures.Holder holder = CassandraExecutor.toEntity(r, BoundedBeanFixtures.Holder.class);
        assertAll(() -> assertEquals(List.of(11L), holder.box.key), () -> assertEquals(List.of(12L), holder.box.value));
    }

    @Test
    void udtBeanReadDoesNotRetainUserTypeAttachmentPoint() throws Exception {
        final WeakReference<AttachmentPoint> attachment = readPointThroughDetachableUdt();

        for (int i = 0; i < 50 && attachment.get() != null; i++) {
            System.gc();
            Thread.sleep(20);
        }

        assertNull(attachment.get(), "the struct-bean codec cache keeps the user type's AttachmentPoint reachable");
    }

    // ---- UDT field writing (setUdtField) ----

    @Test
    void setUdtFieldRejectsUnsupportedContainersEmptyNestedMapsAndWrongKindCollections() throws Throwable {
        final UserDefinedType udt = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("u"))
                .withField(CqlIdentifier.fromInternal("t"), DataTypes.TEXT)
                .withField(CqlIdentifier.fromInternal("n"), DataTypes.listOf(DataTypes.INT))
                .withField(CqlIdentifier.fromInternal("ts"), DataTypes.TIMESTAMP)
                .build();

        assertThrows(CodecNotFoundException.class, () -> invokeSetUdtField(udt, udt.newValue(), 0, Optional.of(List.of(1))));
        assertThrows(CodecNotFoundException.class, () -> invokeSetUdtField(udt, udt.newValue(), 0, List.of(1)));
        assertThrows(CodecNotFoundException.class, () -> invokeSetUdtField(udt, udt.newValue(), 0, Map.of(1, 2)));
        assertThrows(CodecNotFoundException.class, () -> invokeSetUdtField(udt, udt.newValue(), 1, Arrays.asList(null, 1)));
        assertThrows(CodecNotFoundException.class, () -> invokeSetUdtField(udt, udt.newValue(), 2, List.of(1)));

        final UdtValue valid = udt.newValue();
        invokeSetUdtField(udt, valid, 0, Optional.of("x"));
        invokeSetUdtField(udt, valid, 1, Optional.of(List.of(1, 2)));
        invokeSetUdtField(udt, valid, 2, 5L);
        assertEquals("x", valid.getString(0));
        assertEquals(List.of(1, 2), valid.getList(1, Integer.class));
        assertEquals(Instant.ofEpochMilli(5), valid.getInstant(2));

        // Empty text sets timestamp UDT field to null; whitespace/invalid/fractional still fail.
        final UdtValue emptyTs = udt.newValue();
        invokeSetUdtField(udt, emptyTs, 2, "");
        assertTrue(emptyTs.isNull(2));
        final UdtValue optEmptyTs = udt.newValue();
        invokeSetUdtField(udt, optEmptyTs, 2, Optional.of(""));
        assertTrue(optEmptyTs.isNull(2));
        assertThrows(CodecNotFoundException.class, () -> invokeSetUdtField(udt, udt.newValue(), 2, "  "));
        assertThrows(CodecNotFoundException.class, () -> invokeSetUdtField(udt, udt.newValue(), 2, "abc"));
        assertThrows(CodecNotFoundException.class, () -> invokeSetUdtField(udt, udt.newValue(), 2, 1.5));

        // Empty map for nested UDT rejected like a map naming no field.
        final UserDefinedType innerAb = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("inner_ab"))
                .withField(CqlIdentifier.fromInternal("a"), DataTypes.INT)
                .withField(CqlIdentifier.fromInternal("b"), DataTypes.TEXT)
                .frozen()
                .build();
        final UserDefinedType outer = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("outer_ab"))
                .withField(CqlIdentifier.fromInternal("n"), innerAb)
                .withField(CqlIdentifier.fromInternal("l"), DataTypes.listOf(innerAb))
                .withField(CqlIdentifier.fromInternal("s"), DataTypes.setOf(innerAb))
                .withField(CqlIdentifier.fromInternal("m"), DataTypes.mapOf(DataTypes.TEXT, innerAb))
                .build();

        for (final Map<?, ?> noField : List.of(Map.of(), new HashMap<>(), Map.of("c", 5))) {
            assertThrows(CodecNotFoundException.class, () -> invokeSetUdtField(outer, outer.newValue(), 0, noField));
            assertThrows(CodecNotFoundException.class, () -> invokeSetUdtField(outer, outer.newValue(), 1, List.of(Map.of("a", 1), noField)));
            assertThrows(CodecNotFoundException.class, () -> invokeSetUdtField(outer, outer.newValue(), 1, List.of(noField, Map.of("a", 2))));
            assertThrows(CodecNotFoundException.class, () -> invokeSetUdtField(outer, outer.newValue(), 2, new LinkedHashSet<>(List.of(noField))));
            assertThrows(CodecNotFoundException.class, () -> invokeSetUdtField(outer, outer.newValue(), 3, Map.of("k", noField)));
            assertThrows(CodecNotFoundException.class, () -> invokeSetUdtField(outer, outer.newValue(), 0, Optional.of(noField)));
        }

        final UdtValue outerVal = outer.newValue();
        final Map<String, Object> nullField = new HashMap<>();
        nullField.put("a", null);
        invokeSetUdtField(outer, outerVal, 0, nullField);
        assertTrue(outerVal.getUdtValue(0).isNull(0));
        assertTrue(outerVal.getUdtValue(0).isNull(1));
        invokeSetUdtField(outer, outerVal, 1, List.of(Map.of("a", 1), nullField));
        assertEquals(1, outerVal.getList(1, UdtValue.class).get(0).getInt(0));
        assertTrue(outerVal.getList(1, UdtValue.class).get(1).isNull(0));
        invokeSetUdtField(outer, outerVal, 3, Map.of("k", nullField));
        assertTrue(outerVal.getMap(3, String.class, UdtValue.class).get("k").isNull(0));
        invokeSetUdtField(outer, outerVal, 0, Map.of("a", 5, "b", "x"));
        assertEquals(5, outerVal.getUdtValue(0).getInt(0));
        assertEquals("x", outerVal.getUdtValue(0).getString(1));
        invokeSetUdtField(outer, outerVal, 1, List.of());
        assertTrue(outerVal.getList(1, UdtValue.class).isEmpty());
        invokeSetUdtField(outer, outerVal, 3, Map.of());
        assertTrue(outerVal.getMap(3, String.class, UdtValue.class).isEmpty());

        // Container of wrong kind for collection fields.
        final UserDefinedType collUdt = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("coll_u"))
                .withField(CqlIdentifier.fromInternal("lt"), DataTypes.listOf(DataTypes.TEXT))
                .withField(CqlIdentifier.fromInternal("si"), DataTypes.setOf(DataTypes.INT))
                .withField(CqlIdentifier.fromInternal("mt"), DataTypes.mapOf(DataTypes.TEXT, DataTypes.TEXT))
                .withField(CqlIdentifier.fromInternal("lu"), DataTypes.listOf(innerAb))
                .build();

        assertThrows(CodecNotFoundException.class, () -> invokeSetUdtField(collUdt, collUdt.newValue(), 0, new HashMap<>()));
        assertThrows(CodecNotFoundException.class, () -> invokeSetUdtField(collUdt, collUdt.newValue(), 1, new HashMap<>()));
        assertThrows(CodecNotFoundException.class, () -> invokeSetUdtField(collUdt, collUdt.newValue(), 2, new ArrayList<>()));
        assertThrows(CodecNotFoundException.class, () -> invokeSetUdtField(collUdt, collUdt.newValue(), 3, new HashMap<>()));
        assertThrows(CodecNotFoundException.class, () -> invokeSetUdtField(collUdt, collUdt.newValue(), 2, new ArrayList<>(List.of("x"))));

        final UdtValue copied = collUdt.newValue();
        invokeSetUdtField(collUdt, copied, 0, new LinkedHashSet<>());
        invokeSetUdtField(collUdt, copied, 1, new ArrayList<>());
        assertTrue(copied.getList(0, String.class).isEmpty());
        assertTrue(copied.getSet(1, Integer.class).isEmpty());
        invokeSetUdtField(collUdt, copied, 0, Optional.of(new LinkedHashSet<>(List.of("y", "x"))));
        invokeSetUdtField(collUdt, copied, 1, new ArrayList<>(List.of(2, 1, 2)));
        assertEquals(List.of("y", "x"), copied.getList(0, String.class));
        assertEquals(List.of(2, 1), new ArrayList<>(copied.getSet(1, Integer.class)));
        invokeSetUdtField(collUdt, copied, 3, new LinkedHashSet<>());
        assertTrue(copied.getList(3, UdtValue.class).isEmpty());

        assertThrows(CodecNotFoundException.class, () -> invokeSetUdtField(collUdt, collUdt.newValue(), 0, new LinkedHashSet<>(List.of(1))));
        assertThrows(CodecNotFoundException.class, () -> invokeSetUdtField(collUdt, collUdt.newValue(), 1, new ArrayList<>(List.of("x"))));

        final UdtValue ownKind = collUdt.newValue();
        invokeSetUdtField(collUdt, ownKind, 0, new ArrayList<>());
        invokeSetUdtField(collUdt, ownKind, 1, new LinkedHashSet<>());
        invokeSetUdtField(collUdt, ownKind, 2, new HashMap<>());
        assertTrue(ownKind.getList(0, String.class).isEmpty());
        assertTrue(ownKind.getSet(1, Integer.class).isEmpty());
        assertTrue(ownKind.getMap(2, String.class, String.class).isEmpty());
    }

    @Test
    void toStructValueFallbackUntypedUdtMapKeyAndWrongKindNestedCollectionCoverBranches() throws Throwable {
        final UserDefinedType innerAb = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("inner_ab"))
                .withField(CqlIdentifier.fromInternal("a"), DataTypes.INT)
                .withField(CqlIdentifier.fromInternal("b"), DataTypes.TEXT)
                .frozen()
                .build();
        final UdtValue innerVal = innerAb.newValue().setInt(0, 5).setString(1, "hi");

        // L2278 & L2284: toStructValue with StringBuilder (CharSequence subclass), Object (L2284 returns normally!), and Integer
        final Object sb = invokeToStructValue("StringBuilder", innerVal);
        assertEquals("{a:5,b:'hi'}", sb.toString());
        assertSame(innerVal, invokeToStructValue("Object", innerVal));
        assertThrows(RuntimeException.class, () -> invokeToStructValue("Integer", innerVal));

        final var tupleType = DataTypes.tupleOf(DataTypes.INT, DataTypes.TEXT);
        final var tupleVal = tupleType.newValue(5, "hi");
        assertEquals("(5,'hi')", invokeToStructValue("StringBuilder", tupleVal).toString());
        assertSame(tupleVal, invokeToStructValue("Object", tupleVal));
        assertThrows(RuntimeException.class, () -> invokeToStructValue("Integer", tupleVal));

        // L1539 & L1647: vector<int, 2> UDT field overflow (ArithmeticException) and lossy float (IllegalArgumentException) with null variables/namedParameters
        final UserDefinedType vecUdt = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("vec_udt"))
                .withField(CqlIdentifier.fromInternal("v"), DataTypes.vectorOf(DataTypes.INT, 2))
                .build();
        assertThrows(ArithmeticException.class, () -> invokeSetUdtField(vecUdt, vecUdt.newValue(), 0, List.of((long) Integer.MAX_VALUE + 1L, 2L)));
        assertThrows(IllegalArgumentException.class, () -> invokeSetUdtField(vecUdt, vecUdt.newValue(), 0, List.of(1.5, 2.0)));

        // L2345, L2358, L2359: cqlLiteral with mocked UdtValue / TupleValue whose codecRegistry() returns null
        final UserDefinedType listTupleUdt = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("lt_udt"))
                .withField(CqlIdentifier.fromInternal("items"), DataTypes.listOf(tupleType, true))
                .build();
        final com.datastax.oss.driver.api.core.data.TupleValue mockTuple = mock(com.datastax.oss.driver.api.core.data.TupleValue.class);
        when(mockTuple.codecRegistry()).thenReturn(null);
        when(mockTuple.getType()).thenReturn(tupleType);
        when(mockTuple.getFormattedContents()).thenReturn("(5,'hi')");
        final UdtValue mockOwner = mock(UdtValue.class);
        when(mockOwner.getType()).thenReturn(listTupleUdt);
        when(mockOwner.codecRegistry()).thenReturn(null);
        when(mockOwner.getObject(0)).thenReturn(List.of(tupleVal));
        assertEquals(Map.of("items", "[(5,'hi')]"), invokeToStructValue("Map<String, String>", mockOwner));

        // L5484 & L5555: registeredStructValue with AttachmentPoint whose ProtocolVersion is null & non-NONE AttachmentPoint
        final DefaultCodecRegistry customReg = new DefaultCodecRegistry("null-pv-udt");
        customReg.register(UDTCodec.create(innerAb, Map.class));
        final AttachmentPoint nullPvPoint = new AttachmentPoint() {
            @Override
            public ProtocolVersion getProtocolVersion() {
                return null;
            }

            @Override
            public CodecRegistry getCodecRegistry() {
                return customReg;
            }
        };
        final UserDefinedType attachedOuter = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("attached_outer"))
                .withField(CqlIdentifier.fromInternal("child"), innerAb.copy(true))
                .withAttachmentPoint(nullPvPoint)
                .build();
        final UdtValue attachedVal = attachedOuter.newValue();
        invokeSetUdtField(attachedOuter, attachedVal, 0, Map.of("a", 7, "b", "z"));
        assertEquals(7, attachedVal.getUdtValue(0).getInt(0));

        // L2295, L2333, L2403: untypedStructValue with Map<UDT, String> (UDT key) and non-UDT List<String>
        final UserDefinedType keyMapUdt = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("key_map_udt"))
                .withField(CqlIdentifier.fromInternal("byKey"), DataTypes.mapOf(innerAb, DataTypes.TEXT))
                .withField(CqlIdentifier.fromInternal("plainList"), DataTypes.listOf(DataTypes.TEXT))
                .build();
        final UdtValue kmVal = keyMapUdt.newValue()
                .setMap(0, Map.of(innerVal, "label"), UdtValue.class, String.class)
                .setList(1, List.of("x", "y"), String.class);
        final Map<?, ?> decodedKm = (Map<?, ?>) invokeToStructValue("Map<String, Object>", kmVal);
        assertEquals(Map.of(Map.of("a", 5, "b", "hi"), "label"), decodedKm.get("byKey"));
        assertEquals(List.of("x", "y"), decodedKm.get("plainList"));

        // L5596, L5608, L5630: toDriverStructValue falling through to return value when nested collection has wrong kind
        final UserDefinedType nestedWrongKind = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("nested_wk"))
                .withField(CqlIdentifier.fromInternal("ml"), DataTypes.mapOf(DataTypes.TEXT, DataTypes.listOf(innerAb, true)))
                .withField(CqlIdentifier.fromInternal("lm"), DataTypes.listOf(DataTypes.mapOf(DataTypes.TEXT, innerAb, true)))
                .build();
        assertThrows(RuntimeException.class, () -> invokeSetUdtField(nestedWrongKind, nestedWrongKind.newValue(), 0, Map.of("k", "not-a-list")));
        assertThrows(RuntimeException.class, () -> invokeSetUdtField(nestedWrongKind, nestedWrongKind.newValue(), 1, List.of("not-a-map")));
    }

    @Test
    void registeredMapAndListCodecsEncodeUdtCollectionFieldsAndEmptyInputs() throws Throwable {
        final DefaultCodecRegistry mapReg = new DefaultCodecRegistry("udt-map-coll");
        final UserDefinedType inner = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("inner"))
                .withField(CqlIdentifier.fromInternal("a"), DataTypes.INT)
                .frozen()
                .withAttachmentPoint(attachmentPoint(mapReg))
                .build();
        mapReg.register(new InnerMapCodec(inner));
        final UserDefinedType outer = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("outer"))
                .withField(CqlIdentifier.fromInternal("in"), inner)
                .withField(CqlIdentifier.fromInternal("lst"), DataTypes.listOf(inner))
                .withField(CqlIdentifier.fromInternal("mv"), DataTypes.mapOf(DataTypes.TEXT, inner))
                .withField(CqlIdentifier.fromInternal("st"), DataTypes.setOf(inner))
                .withAttachmentPoint(attachmentPoint(mapReg))
                .build();

        final UdtValue value = outer.newValue();
        invokeSetUdtField(outer, value, 0, Map.of("A", 4));
        invokeSetUdtField(outer, value, 1, List.of(Map.of("A", 5)));
        invokeSetUdtField(outer, value, 2, Map.of("k", Map.of("A", 6)));
        invokeSetUdtField(outer, value, 3, Set.of(Map.of("A", 7)));
        assertEquals(1004, value.getUdtValue(0).getInt(0));
        assertEquals(1005, value.getList(1, UdtValue.class).get(0).getInt(0));
        assertEquals(1006, value.getMap(2, String.class, UdtValue.class).get("k").getInt(0));
        assertEquals(1007, value.getSet(3, UdtValue.class).iterator().next().getInt(0));

        // Empty maps and lists still reach registered codecs at every depth.
        final DefaultCodecRegistry emptyMapReg = new DefaultCodecRegistry("udt-empty-map");
        final UserDefinedType eInner = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("inner"))
                .withField(CqlIdentifier.fromInternal("a"), DataTypes.INT)
                .frozen()
                .withAttachmentPoint(attachmentPoint(emptyMapReg))
                .build();
        emptyMapReg.register(new EmptyAwareInnerMapCodec(eInner));
        final UserDefinedType eOuter = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("outer"))
                .withField(CqlIdentifier.fromInternal("n"), eInner)
                .withField(CqlIdentifier.fromInternal("l"), DataTypes.listOf(eInner))
                .withField(CqlIdentifier.fromInternal("s"), DataTypes.setOf(eInner))
                .withField(CqlIdentifier.fromInternal("m"), DataTypes.mapOf(DataTypes.TEXT, eInner))
                .frozen()
                .withAttachmentPoint(attachmentPoint(emptyMapReg))
                .build();
        final UserDefinedType eTop = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("top"))
                .withField(CqlIdentifier.fromInternal("o"), eOuter)
                .withField(CqlIdentifier.fromInternal("lo"), DataTypes.listOf(eOuter))
                .withAttachmentPoint(attachmentPoint(emptyMapReg))
                .build();

        final UdtValue ev = eOuter.newValue();
        invokeSetUdtField(eOuter, ev, 0, Map.of());
        assertEquals(-1, ev.getUdtValue(0).getInt(0));
        invokeSetUdtField(eOuter, ev, 0, new HashMap<>());
        assertEquals(-1, ev.getUdtValue(0).getInt(0));
        invokeSetUdtField(eOuter, ev, 0, Optional.of(Map.of()));
        assertEquals(-1, ev.getUdtValue(0).getInt(0));
        invokeSetUdtField(eOuter, ev, 1, List.of(Map.of(), Map.of("A", 2)));
        assertEquals(List.of(-1, 2), ev.getList(1, UdtValue.class).stream().map(u -> u.getInt(0)).toList());
        invokeSetUdtField(eOuter, ev, 1, List.of(Map.of("A", 1), Map.of()));
        assertEquals(List.of(1, -1), ev.getList(1, UdtValue.class).stream().map(u -> u.getInt(0)).toList());
        invokeSetUdtField(eOuter, ev, 1, Optional.of(List.of(Map.of())));
        assertEquals(-1, ev.getList(1, UdtValue.class).get(0).getInt(0));
        invokeSetUdtField(eOuter, ev, 2, new LinkedHashSet<>(List.of(Map.of())));
        assertEquals(-1, ev.getSet(2, UdtValue.class).iterator().next().getInt(0));
        invokeSetUdtField(eOuter, ev, 3, Map.of("k", Map.of()));
        assertEquals(-1, ev.getMap(3, String.class, UdtValue.class).get("k").getInt(0));

        final UdtValue topVal = eTop.newValue();
        invokeSetUdtField(eTop, topVal, 0, Map.of("n", Map.of(), "l", List.of(Map.of())));
        assertEquals(-1, topVal.getUdtValue(0).getUdtValue(0).getInt(0));
        assertEquals(-1, topVal.getUdtValue(0).getList(1, UdtValue.class).get(0).getInt(0));
        invokeSetUdtField(eTop, topVal, 1, List.of(Map.of("n", Map.of())));
        assertEquals(-1, topVal.getList(1, UdtValue.class).get(0).getUdtValue(0).getInt(0));

        final DefaultCodecRegistry listReg = new DefaultCodecRegistry("udt-empty-list");
        final UserDefinedType listInner = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("inner"))
                .withField(CqlIdentifier.fromInternal("a"), DataTypes.INT)
                .frozen()
                .withAttachmentPoint(attachmentPoint(listReg))
                .build();
        listReg.register(new MappingCodec<>(TypeCodecs.listOf(TypeCodecs.udtOf(listInner)), GenericType.listOf(String.class)) {
            @Override
            protected List<String> innerToOuter(final List<UdtValue> v) {
                return v == null ? null : v.stream().map(u -> String.valueOf(u.getInt(0))).toList();
            }

            @Override
            protected List<UdtValue> outerToInner(final List<String> v) {
                if (v == null) {
                    return null;
                }
                final List<UdtValue> result = new ArrayList<>();
                for (final String s : v) {
                    result.add(listInner.newValue().setInt(0, Integer.parseInt(s)));
                }
                if (v.isEmpty()) {
                    result.add(listInner.newValue().setInt(0, -9));
                }
                return result;
            }
        });
        final UserDefinedType listOuter = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("list_outer"))
                .withField(CqlIdentifier.fromInternal("l"), DataTypes.listOf(listInner))
                .withAttachmentPoint(attachmentPoint(listReg))
                .build();
        final UdtValue lv = listOuter.newValue();
        invokeSetUdtField(listOuter, lv, 0, List.of());
        assertEquals(-9, lv.getList(0, UdtValue.class).get(0).getInt(0));
        invokeSetUdtField(listOuter, lv, 0, new ArrayList<>());
        assertEquals(-9, lv.getList(0, UdtValue.class).get(0).getInt(0));
        invokeSetUdtField(listOuter, lv, 0, List.of("7"));
        assertEquals(7, lv.getList(0, UdtValue.class).get(0).getInt(0));
    }

    // ---- UDT time and timestamp round-trips ----

    @Test
    @SuppressWarnings("rawtypes")
    void sqlTimeUdtFieldsRoundTripForBeansMapsAndCollections() {
        final UserDefinedType type = fieldType("time", DataTypes.TIME, new DefaultCodecRegistry("sql-time-udt"));
        final UDTCodec<SqlTimedValue> beanCodec = UDTCodec.create(type, SqlTimedValue.class);
        final UDTCodec<Map> mapCodec = UDTCodec.create(type, Map.class);
        final UDTCodec<List> listCodec = UDTCodec.create(type, List.class);
        final Time time = Time.valueOf("12:34:56");
        time.setTime(time.getTime() + 123);
        final long originalMillis = time.getTime();
        final LocalTime expected = LocalTime.of(12, 34, 56, 123_000_000);
        final SqlTimedValue bean = new SqlTimedValue();
        bean.setTime(time);

        assertEquals(expected, beanCodec.serialize(bean).getLocalTime(0));
        assertEquals(originalMillis, beanCodec.decode(beanCodec.encode(bean, ProtocolVersion.V4), ProtocolVersion.V4).getTime().getTime());
        assertEquals(originalMillis, beanCodec.parse(beanCodec.format(bean)).getTime().getTime());
        assertEquals(expected, mapCodec.decode(mapCodec.encode(Map.of("time", time), ProtocolVersion.V4), ProtocolVersion.V4).get("time"));
        assertEquals(expected, listCodec.decode(listCodec.encode(List.of(time), ProtocolVersion.V4), ProtocolVersion.V4).get(0));
        assertEquals(originalMillis, time.getTime());
    }

    @Test
    @SuppressWarnings("rawtypes")
    void dateTimestampAndCalendarFieldsRetainPrecisionTimeZonesAndReadBackTimeOfDay() {
        final UserDefinedType type = fieldType("time", DataTypes.TIME, new DefaultCodecRegistry("legacy-time-udt"));
        final UDTCodec<Map> mapCodec = UDTCodec.create(type, Map.class);
        final UDTCodec<List> listCodec = UDTCodec.create(type, List.class);
        final UDTCodec<LocalTimedValue> beanCodec = UDTCodec.create(type, LocalTimedValue.class);
        final Instant instant = Instant.parse("2026-10-13T12:34:56.123456789Z");
        final Date date = Date.from(instant);
        final Date beforeEpoch = new Date(-1);
        final Timestamp timestamp = Timestamp.from(instant);
        final Calendar east = calendar(instant, "GMT+05:30");
        final Calendar west = calendar(instant, "GMT-07:00");

        for (final Map.Entry<Object, LocalTime> example : List.<Map.Entry<Object, LocalTime>> of(
                Map.entry(date, LocalTime.ofInstant(date.toInstant(), ZoneId.systemDefault())),
                Map.entry(beforeEpoch, LocalTime.ofInstant(Instant.ofEpochMilli(-1), ZoneId.systemDefault())),
                Map.entry(timestamp, LocalTime.ofInstant(instant, ZoneId.systemDefault())), Map.entry(east, LocalTime.of(18, 4, 56, 123_000_000)),
                Map.entry(west, LocalTime.of(5, 34, 56, 123_000_000)))) {
            final Object value = example.getKey();
            final LocalTime expected = example.getValue();
            final long originalMillis = value instanceof Calendar ? ((Calendar) value).getTimeInMillis() : ((Date) value).getTime();
            final ByteBuffer encoded = mapCodec.encode(Map.of("time", value), ProtocolVersion.V4);

            assertEquals(expected, mapCodec.decode(encoded, ProtocolVersion.V4).get("time"), value.getClass().getName());
            assertEquals(expected, beanCodec.decode(encoded, ProtocolVersion.V4).getTime());
            assertEquals(expected, listCodec.decode(listCodec.encode(List.of(value), ProtocolVersion.V4), ProtocolVersion.V4).get(0));
            assertEquals(originalMillis, value instanceof Calendar ? ((Calendar) value).getTimeInMillis() : ((Date) value).getTime());
        }

        assertEquals(123_456_789, timestamp.getNanos());
        assertEquals("GMT+05:30", east.getTimeZone().getID());
        assertEquals("GMT-07:00", west.getTimeZone().getID());

        final LocalTime local = LocalTime.ofInstant(instant, ZoneId.systemDefault());
        final DateTimedValue dateBean = new DateTimedValue();
        dateBean.setTime(Date.from(instant));
        final Date decodedDate = roundTrip(type, DateTimedValue.class, dateBean).getTime();
        assertEquals(LocalDate.EPOCH.atTime(local.truncatedTo(ChronoUnit.MILLIS)), LocalDateTime.ofInstant(decodedDate.toInstant(), ZoneId.systemDefault()));

        final TimestampTimedValue timestampBean = new TimestampTimedValue();
        timestampBean.setTime(Timestamp.from(instant));
        assertEquals(LocalDate.EPOCH.atTime(local), roundTrip(type, TimestampTimedValue.class, timestampBean).getTime().toLocalDateTime());

        final CalendarTimedValue calendarBean = new CalendarTimedValue();
        calendarBean.setTime(calendar(instant, "GMT+05:30"));
        final Calendar decodedCal = roundTrip(type, CalendarTimedValue.class, calendarBean).getTime();
        assertEquals(LocalDate.EPOCH.atTime(18, 4, 56, 123_000_000), LocalDateTime.ofInstant(decodedCal.toInstant(), decodedCal.getTimeZone().toZoneId()));

        final LocalTime colTime = LocalTime.of(12, 34, 56, 123_456_789);
        final LocalDateTime expectedCol = LocalDate.EPOCH.atTime(colTime);
        assertEquals(expectedCol, CassandraExecutor.toList(timeRows(colTime), LocalDateTime.class).get(0));
        assertEquals(expectedCol.atZone(ZoneId.systemDefault()).toInstant(), CassandraExecutor.toList(timeRows(colTime), Instant.class).get(0));
        assertEquals(expectedCol.atZone(ZoneId.systemDefault()), CassandraExecutor.toList(timeRows(colTime), ZonedDateTime.class).get(0));
        assertEquals(expectedCol, CassandraExecutor.toList(timeRows(colTime), Timestamp.class).get(0).toLocalDateTime());
        assertEquals(expectedCol.truncatedTo(ChronoUnit.MILLIS),
                LocalDateTime.ofInstant(CassandraExecutor.toList(timeRows(colTime), Date.class).get(0).toInstant(), ZoneId.systemDefault()));
        assertEquals(colTime, CassandraExecutor.toList(timeRows(colTime), LocalTime.class).get(0));
        assertEquals(expectedCol.truncatedTo(ChronoUnit.MILLIS), LocalDateTime.ofInstant(
                ((Date) CassandraExecutor.extractData(timeRows(colTime), DateTimedValue.class).getColumn("time").get(0)).toInstant(), ZoneId.systemDefault()));
    }

    @Test
    @SuppressWarnings("rawtypes")
    void nativeLocalTimeBoundsCustomTimeCodecPriorityAndLookupFailurePreservation() {
        final UserDefinedType nativeType = fieldType("time", DataTypes.TIME, new DefaultCodecRegistry("native-time-udt"));
        final UDTCodec<LocalTimedValue> beanCodec = UDTCodec.create(nativeType, LocalTimedValue.class);
        final UDTCodec<Map> mapCodec = UDTCodec.create(nativeType, Map.class);
        final UDTCodec<List> listCodec = UDTCodec.create(nativeType, List.class);

        for (final LocalTime time : List.of(LocalTime.MIN, LocalTime.MAX, LocalTime.of(12, 34, 56, 123_456_789))) {
            final LocalTimedValue bean = new LocalTimedValue();
            bean.setTime(time);
            final ByteBuffer encoded = beanCodec.encode(bean, ProtocolVersion.V4);
            assertEquals(time, beanCodec.decode(encoded, ProtocolVersion.V4).getTime());
            assertEquals(time, mapCodec.decode(encoded, ProtocolVersion.V4).get("time"));
            assertEquals(time, listCodec.decode(encoded, ProtocolVersion.V4).get(0));
        }

        final var nullField = mapCodec.serialize(Collections.singletonMap("time", null));
        assertTrue(nullField.isNull(0));
        assertNull(beanCodec.deserialize(nullField).getTime());
        assertTrue(beanCodec.serialize(new LocalTimedValue()).isNull(0));
        assertTrue(listCodec.serialize(Collections.singletonList(null)).isNull(0));
        assertNull(beanCodec.encode(null, ProtocolVersion.V4));
        assertNull(beanCodec.decode(null, ProtocolVersion.V4));
        assertEquals("NULL", beanCodec.format(null));

        // Registered legacy Time codec has priority and serializer failures propagate.
        final AtomicReference<RuntimeException> serializerFailure = new AtomicReference<>();
        final LocalTime marker = LocalTime.of(1, 2, 3, 987_654_321);
        final DefaultCodecRegistry customReg = new DefaultCodecRegistry("custom-time-udt");
        customReg.register(new TypeCodec<Time>() {
            @Override
            public GenericType<Time> getJavaType() {
                return GenericType.of(Time.class);
            }

            @Override
            public DataType getCqlType() {
                return DataTypes.TIME;
            }

            @Override
            public ByteBuffer encode(final Time value, final ProtocolVersion version) {
                if (serializerFailure.get() != null) {
                    throw serializerFailure.get();
                }
                return TypeCodecs.TIME.encode(value == null ? null : marker, version);
            }

            @Override
            public Time decode(final ByteBuffer value, final ProtocolVersion version) {
                final LocalTime decoded = TypeCodecs.TIME.decode(value, version);
                return decoded == null ? null : Time.valueOf(decoded);
            }

            @Override
            public String format(final Time value) {
                return TypeCodecs.TIME.format(value == null ? null : marker);
            }

            @Override
            public Time parse(final String value) {
                final LocalTime parsed = TypeCodecs.TIME.parse(value);
                return parsed == null ? null : Time.valueOf(parsed);
            }
        });
        final UDTCodec<Map> customCodec = UDTCodec.create(fieldType("time", DataTypes.TIME, customReg), Map.class);
        final Time sampleTime = Time.valueOf("12:34:56");
        assertEquals(marker, customCodec.decode(customCodec.encode(Map.of("time", sampleTime), ProtocolVersion.V4), ProtocolVersion.V4).get("time"));
        for (final RuntimeException failure : List.of(new IllegalStateException("serializer failed"),
                new CodecNotFoundException(DataTypes.TIME, GenericType.of(Time.class)))) {
            serializerFailure.set(failure);
            assertSame(failure, assertThrows(RuntimeException.class, () -> customCodec.encode(Map.of("time", sampleTime), ProtocolVersion.V4)));
            assertSame(failure, assertThrows(RuntimeException.class, () -> customCodec.format(Map.of("time", sampleTime))));
        }

        // Unsupported time values keep original lookup exception; legacy Date does not enable fallback for text.
        final AtomicReference<CodecNotFoundException> lookupFailure = new AtomicReference<>();
        final CodecRegistry recReg = recordingRegistry(lookupFailure);
        final UDTCodec<Map> recTimeCodec = UDTCodec.create(fieldType("time", DataTypes.TIME, recReg), Map.class);
        final LocalTime t = LocalTime.of(12, 34, 56);
        final LocalDateTime dt = LocalDate.of(2026, 10, 13).atTime(t);
        for (final Object unsupported : List.of("12:34:56", 123, 123L, dt, t.atOffset(ZoneOffset.UTC), dt.atOffset(ZoneOffset.UTC), dt.atZone(ZoneOffset.UTC),
                Instant.EPOCH)) {
            lookupFailure.set(null);
            final CodecNotFoundException actual = assertThrows(CodecNotFoundException.class,
                    () -> recTimeCodec.encode(Map.of("time", unsupported), ProtocolVersion.V4));
            assertNotNull(lookupFailure.get());
            assertSame(lookupFailure.get(), actual, unsupported.getClass().getName());
        }

        final UDTCodec<Map> recTextCodec = UDTCodec.create(fieldType("time", DataTypes.TEXT, recReg), Map.class);
        for (final Object legacy : List.of(new Date(-1), Time.valueOf("12:34:56"), calendar(Instant.EPOCH, "GMT+05:30"))) {
            lookupFailure.set(null);
            final CodecNotFoundException actual = assertThrows(CodecNotFoundException.class,
                    () -> recTextCodec.encode(Map.of("time", legacy), ProtocolVersion.V4));
            assertNotNull(lookupFailure.get());
            assertSame(lookupFailure.get(), actual);
        }
    }

    @Test
    @SuppressWarnings("rawtypes")
    void timestampUdtFieldsAcceptJavaTimeAndLegacyValuesRejectFractionalAndUnwrapOptional() {
        final UserDefinedType type = fieldType("time", DataTypes.TIMESTAMP, new DefaultCodecRegistry("timestamp-udt"));
        final UDTCodec<Map> mapCodec = UDTCodec.create(type, Map.class);
        final UDTCodec<List> listCodec = UDTCodec.create(type, List.class);
        final UDTCodec<LocalDateTimedValue> beanCodec = UDTCodec.create(type, LocalDateTimedValue.class);
        final UDTCodec<ZonedDateTimedValue> zonedBeanCodec = UDTCodec.create(type, ZonedDateTimedValue.class);
        final UDTCodec<OffsetDateTimedValue> offsetBeanCodec = UDTCodec.create(type, OffsetDateTimedValue.class);
        final LocalDateTime local = LocalDateTime.of(2026, 10, 13, 12, 34, 56, 123_000_000);
        final Instant localInstant = local.atZone(ZoneId.systemDefault()).toInstant();
        final Instant instant = Instant.parse("2026-10-13T12:34:56.123Z");
        final ZonedDateTime tokyo = instant.atZone(ZoneId.of("Asia/Tokyo"));
        final OffsetDateTime offset = instant.atOffset(ZoneOffset.ofHours(5));

        for (final Map.Entry<Object, Instant> example : List.<Map.Entry<Object, Instant>> of(Map.entry(local, localInstant), Map.entry(tokyo, instant),
                Map.entry(offset, instant), Map.entry(instant, instant), Map.entry(Date.from(instant), instant), Map.entry(Timestamp.from(instant), instant),
                Map.entry(calendar(instant, "GMT+05:30"), instant), Map.entry(instant.toEpochMilli(), instant),
                Map.entry(Optional.of(5L), Instant.ofEpochMilli(5L)))) {
            final Object value = example.getKey();
            final Instant expected = example.getValue();
            final ByteBuffer encoded = mapCodec.encode(Map.of("time", value), ProtocolVersion.V4);

            assertEquals(expected, mapCodec.decode(encoded, ProtocolVersion.V4).get("time"), value.getClass().getName());
            assertEquals(expected, listCodec.decode(listCodec.encode(List.of(value), ProtocolVersion.V4), ProtocolVersion.V4).get(0));
            final LocalDateTime decodedLocal = beanCodec.decode(encoded, ProtocolVersion.V4).getTime();
            final ZonedDateTime decodedZoned = zonedBeanCodec.decode(encoded, ProtocolVersion.V4).getTime();
            final OffsetDateTime decodedOffset = offsetBeanCodec.decode(encoded, ProtocolVersion.V4).getTime();
            assertEquals(LocalDateTime.ofInstant(expected, ZoneId.systemDefault()), decodedLocal);
            assertEquals(expected, decodedZoned.toInstant());
            assertEquals(ZoneId.systemDefault(), decodedZoned.getZone());
            assertEquals(decodedLocal, decodedZoned.toLocalDateTime());
            assertEquals(expected, decodedOffset.toInstant());
            assertEquals(ZoneId.systemDefault().getRules().getOffset(expected), decodedOffset.getOffset());
            assertEquals(decodedLocal, decodedOffset.toLocalDateTime());
        }

        assertThrows(CodecNotFoundException.class, () -> mapCodec.encode(Map.of("time", 1.5d), ProtocolVersion.V4));

        final CodecNotFoundException rejected = assertThrows(CodecNotFoundException.class,
                () -> mapCodec.encode(Map.of("time", "not a timestamp"), ProtocolVersion.V4));
        assertEquals(DataTypes.TIMESTAMP, rejected.getCqlType());
        assertEquals(GenericType.of(String.class), rejected.getJavaType());
        assertEquals(1, rejected.getSuppressed().length);
        assertInstanceOf(DateTimeException.class, rejected.getSuppressed()[0]);

        final LocalDateTimedValue bean = new LocalDateTimedValue();
        bean.setTime(local);
        assertEquals(localInstant, beanCodec.serialize(bean).getInstant(0));
        assertEquals(local, roundTrip(type, LocalDateTimedValue.class, bean).getTime());

        final ZonedDateTimedValue zonedBean = new ZonedDateTimedValue();
        zonedBean.setTime(tokyo);
        assertEquals(tokyo.toInstant(), zonedBeanCodec.serialize(zonedBean).getInstant(0));
        assertEquals(tokyo.withZoneSameInstant(ZoneId.systemDefault()), roundTrip(type, ZonedDateTimedValue.class, zonedBean).getTime());

        final OffsetDateTimedValue offsetBean = new OffsetDateTimedValue();
        offsetBean.setTime(offset);
        assertEquals(instant, offsetBeanCodec.serialize(offsetBean).getInstant(0));
        assertEquals(offset.withOffsetSameInstant(ZoneId.systemDefault().getRules().getOffset(instant)),
                roundTrip(type, OffsetDateTimedValue.class, offsetBean).getTime());
    }

    // ---- UDT/Tuple reading into beans, maps, single-values, arrays, and CQL text ----

    @Test
    void udtAndTupleValuesIntoContainerAndFieldMapPropertiesAgreeOnDatasetAndEntityPaths() {
        final UserDefinedType udt = new UserDefinedTypeBuilder("ks", "addr").withField("a", DataTypes.INT).withField("b", DataTypes.TEXT).build();
        final UdtValue udtValue = udt.newValue(1, "x");
        final TupleValue tuple = INT_TEXT.newValue(1, "x");
        final UdtAddr addr = new UdtAddr(1, "x");
        final Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("a", 1);
        fields.put("b", "x");

        assertAll(() -> assertReadsBothWays(fields, "mapObj", udt, udtValue), () -> assertReadsBothWays(Map.of("a", "1", "b", "x"), "mapStr", udt, udtValue),
                () -> assertReadsBothWays(addr, "addr", udt, udtValue), () -> assertReadsBothWays("{a:1,b:'x'}", "str", udt, udtValue),
                () -> assertReadsBothWays(udtValue, "obj", udt, udtValue), () -> assertReadsBothWays(List.of(udtValue), "objList", udt, udtValue),
                () -> assertReadsBothWays(List.of("{a:1,b:'x'}"), "listStr", udt, udtValue),
                () -> assertReadsBothWays(List.of(addr), "beanList", udt, udtValue), () -> assertReadsBothWays(Set.of(addr), "beanSet", udt, udtValue),
                () -> assertReadsBothWays(List.of(addr), "beanColl", udt, udtValue),
                () -> assertReadsBothWays(new Object[] { udtValue }, "objArr", udt, udtValue),
                () -> assertReadsBothWays(new UdtAddr[] { addr }, "beanArr", udt, udtValue),
                () -> assertReadsBothWays(new Map[] { fields }, "mapArr", udt, udtValue),
                () -> assertReadsBothWays(List.of(addr, addr), "beanList", DataTypes.listOf(udt), List.of(udtValue, udtValue)),
                () -> assertReadsFailBothWays(ParsingException.class, "mapObj", INT_TEXT, tuple),
                () -> assertReadsFailBothWays(ParsingException.class, "addr", INT_TEXT, tuple),
                () -> assertReadsBothWays(List.of(tuple), "objList", INT_TEXT, tuple),
                () -> assertReadsBothWays(new Object[] { tuple }, "objArr", INT_TEXT, tuple), () -> assertReadsBothWays("(1,'x')", "str", INT_TEXT, tuple),
                () -> assertReadsBothWays(List.of("(1,'x')"), "listStr", INT_TEXT, tuple), () -> assertReadsBothWays(null, "beanList", udt, null));
    }

    @Test
    void nestedUdtsAndCollectionFieldsInUdtFieldMapsAndTextMapsFormatCorrectly() {
        final UserDefinedType inner = new UserDefinedTypeBuilder("ks", "inner").withField("a", DataTypes.INT).build();
        final UserDefinedType outer = new UserDefinedTypeBuilder("ks", "outer").withField("a", DataTypes.INT)
                .withField("nested", inner)
                .withField("b", DataTypes.TEXT)
                .withField("t", DataTypes.TIME)
                .build();
        final LocalTime time = LocalTime.of(1, 2, 3);
        final UdtValue value = outer.newValue(1, inner.newValue(9), "x", time);
        final Map<String, Object> nested = new LinkedHashMap<>();
        nested.put("a", 9);
        final Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("a", 1);
        fields.put("nested", nested);
        fields.put("b", "x");
        fields.put("t", time);
        final Map<String, String> texts = new LinkedHashMap<>();
        texts.put("a", "1");
        texts.put("nested", "{a:9}");
        texts.put("b", "x");
        texts.put("t", N.convert(time, String.class));

        assertAll(() -> assertReadsBothWays(fields, "mapObj", outer, value), () -> assertReadsBothWays(fields, "rawMap", outer, value),
                () -> assertReadsBothWays(Optional.of(fields), "optMap", outer, value), () -> assertReadsBothWays(texts, "mapStr", outer, value),
                () -> assertInstanceOf(LinkedHashMap.class, ((Map<?, ?>) readBothWays("mapObj", outer, value)[0]).get("nested")),
                () -> assertReadsBothWays(new UdtOuter(1, nested, "x"), "outer", outer, value));

        // UDTs inside collection fields of UDT field map become field maps.
        final UserDefinedType mid = new UserDefinedTypeBuilder("ks", "mid").withField("inner", inner).build();
        final UserDefinedType holder = new UserDefinedTypeBuilder("ks", "holder").withField("l", DataTypes.listOf(inner))
                .withField("s", DataTypes.setOf(inner))
                .withField("m", DataTypes.mapOf(DataTypes.TEXT, inner))
                .withField("deep", mid)
                .withField("nums", DataTypes.listOf(DataTypes.INT))
                .build();
        final List<Integer> nums = List.of(1, 2);
        final UdtValue holderVal = holder.newValue(List.of(inner.newValue(9), inner.newValue(8)), Set.of(inner.newValue(9)), Map.of("k", inner.newValue(7)),
                mid.newValue(inner.newValue(6)), nums);
        final Map<String, Object> holderFields = new LinkedHashMap<>();
        holderFields.put("l", List.of(Map.of("a", 9), Map.of("a", 8)));
        holderFields.put("s", Set.of(Map.of("a", 9)));
        holderFields.put("m", Map.of("k", Map.of("a", 7)));
        holderFields.put("deep", Map.of("inner", Map.of("a", 6)));
        holderFields.put("nums", nums);

        assertAll(() -> assertReadsBothWays(holderFields, "mapObj", holder, holderVal), () -> assertReadsBothWays(holderFields, "rawMap", holder, holderVal),
                () -> assertReadsBothWays(Optional.of(holderFields), "optMap", holder, holderVal), () -> {
                    final Map<?, ?> map = (Map<?, ?>) readBothWays("mapObj", holder, holderVal)[0];
                    assertInstanceOf(LinkedHashMap.class, ((List<?>) map.get("l")).get(0));
                    assertInstanceOf(LinkedHashSet.class, map.get("s"));
                    assertInstanceOf(LinkedHashMap.class, ((Map<?, ?>) map.get("m")).get("k"));
                    assertInstanceOf(LinkedHashMap.class, ((Map<?, ?>) map.get("deep")).get("inner"));
                });

        // UDT collection fields in text-valued UDT field map are CQL literals.
        final UserDefinedType litHolder = new UserDefinedTypeBuilder("ks", "lit_holder").withField("l", DataTypes.listOf(inner))
                .withField("s", DataTypes.setOf(inner))
                .withField("m", DataTypes.mapOf(DataTypes.TEXT, inner))
                .withField("ll", DataTypes.listOf(DataTypes.listOf(inner)))
                .withField("n", inner)
                .build();
        final UdtValue litVal = litHolder.newValue(List.of(inner.newValue(9), inner.newValue(8)), Set.of(inner.newValue(9)), Map.of("k", inner.newValue(7)),
                List.of(List.of(inner.newValue(6))), inner.newValue(5));
        final Object[] litTexts = readBothWays("mapStr", litHolder, litVal);
        assertAll(() -> assertInstanceOf(Map.class, litTexts[0]), () -> assertEquals(litTexts[0], litTexts[1]),
                () -> assertEquals("[{a:9},{a:8}]", ((Map<?, ?>) litTexts[0]).get("l")), () -> assertEquals("{{a:9}}", ((Map<?, ?>) litTexts[0]).get("s")),
                () -> assertEquals("{'k':{a:7}}", ((Map<?, ?>) litTexts[0]).get("m")), () -> assertEquals("[[{a:6}]]", ((Map<?, ?>) litTexts[0]).get("ll")),
                () -> assertEquals("{a:5}", ((Map<?, ?>) litTexts[0]).get("n")));

        // Tuple elements and elements decoded by a registered UDTCodec inside text-valued field map.
        final UserDefinedType tupleHolder = new UserDefinedTypeBuilder("ks", "tholder").withField("lt", DataTypes.listOf(INT_TEXT))
                .withField("t", INT_TEXT)
                .build();
        final TupleValue tuple = INT_TEXT.newValue(1, "x");
        final Object[] tupleTexts = readBothWays("mapStr", tupleHolder, tupleHolder.newValue(List.of(tuple), tuple));
        assertAll(() -> assertEquals(tupleTexts[0], tupleTexts[1]), () -> assertEquals("[(1,'x')]", ((Map<?, ?>) tupleTexts[0]).get("lt")),
                () -> assertEquals("(1,'x')", ((Map<?, ?>) tupleTexts[0]).get("t")));

        final DefaultCodecRegistry registry = new DefaultCodecRegistry("text-udt-field-map");
        final AttachmentPoint ap = attachmentPoint(registry);
        final UserDefinedType addrType = new UserDefinedTypeBuilder("ks", "addr").withField("a", DataTypes.INT).withField("b", DataTypes.TEXT).build();
        addrType.attach(ap);
        registry.register(UDTCodec.create(addrType, UdtAddr.class));
        final UserDefinedType regHolder = new UserDefinedTypeBuilder("ks", "reg_holder").withField("l", DataTypes.listOf(addrType))
                .withField("i", DataTypes.listOf(inner))
                .build();
        regHolder.attach(ap);
        final UdtValue regVal = regHolder.newValue()
                .setList(0, List.of(new UdtAddr(9, "y")), UdtAddr.class)
                .setList(1, List.of(inner.newValue(5)), UdtValue.class);
        assertInstanceOf(UdtAddr.class, ((List<?>) regVal.getObject(0)).get(0));
        final Object[] regTexts = readBothWays("mapStr", regHolder, regVal);
        assertAll(() -> assertEquals(regTexts[0], regTexts[1]),
                () -> assertEquals(N.convert(List.of(new UdtAddr(9, "y")), String.class), ((Map<?, ?>) regTexts[0]).get("l")),
                () -> assertEquals("[{a:5}]", ((Map<?, ?>) regTexts[0]).get("i")));
    }

    @Test
    void udtIntoValueTypeStringBuilderAndCqlLiteralsForCollectionsAndWrappedTextMaps() throws Throwable {
        final UserDefinedType calUdt = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("c"))
                .withField(CqlIdentifier.fromInternal("timeInMillis"), DataTypes.BIGINT)
                .withField(CqlIdentifier.fromInternal("lenient"), DataTypes.BOOLEAN)
                .build();
        final UdtValue udtValue = calUdt.newValue().setLong(0, 86_400_000L).setBoolean(1, true);

        assertThrows(RuntimeException.class, () -> invokeToStructValue(GregorianCalendar.class.getName(), udtValue));
        final CalBean bean = (CalBean) invokeToStructValue(CalBean.class.getName(), udtValue);
        assertEquals(86_400_000L, bean.getTimeInMillis());
        assertTrue(bean.isLenient());
        assertEquals(new CalRecord(86_400_000L, true), invokeToStructValue(CalRecord.class.getName(), udtValue));

        final TupleValue tuple = INT_TEXT.newValue(1, "x");
        final ParsingException tupleErr = assertThrows(ParsingException.class, () -> invokeToStructValue(CalBean.class.getName(), tuple));
        assertTrue(tupleErr.getMessage().contains("TupleValue"), tupleErr.getMessage());

        final Object sbText = invokeToStructValue("StringBuilder", udtValue);
        assertInstanceOf(StringBuilder.class, sbText);
        assertEquals(invokeToStructValue("String", udtValue), sbText.toString());

        final UdtValue holderVal = HOLDER.newValue()
                .setList(0, List.of(INNER.newValue().setInt(0, 1), INNER.newValue().setInt(0, 2)), UdtValue.class)
                .setInt(1, 5);
        final Map<?, ?> builders = (Map<?, ?>) invokeToStructValue("Map<String, StringBuilder>", holderVal);
        final Map<?, ?> strings = (Map<?, ?>) invokeToStructValue("Map<String, String>", holderVal);
        assertInstanceOf(StringBuilder.class, builders.get("lst"));
        assertEquals(strings.get("lst"), builders.get("lst").toString());

        final UdtTextTargets targets = readUdtTextTargets(holderVal, "ms", "mo", "mh");
        assertEquals(Map.of("lst", "[{a:1},{a:2}]", "n", "5"), targets.ms);
        assertEquals(Map.of("lst", com.landawn.abacus.util.u.Optional.of("[{a:1},{a:2}]"), "n", com.landawn.abacus.util.u.Optional.of("5")), targets.mo);
        assertEquals("[{a:1},{a:2}]", targets.mh.get("lst").value());
        assertEquals("5", targets.mh.get("n").value());

        // Collections of UDT/tuple values read into text targets are CQL literals, including empty first elements.
        assertUdtTextTargets("[{street:'x',zip:9},{street:'y',zip:8}]", new ArrayList<>(List.of(addr("x", 9), addr("y", 8))));
        assertUdtTextTargets("{{street:'y',zip:8}}", new LinkedHashSet<>(List.of(addr("y", 8))));
        assertUdtTextTargets("{'k':{street:'z',zip:7}}", new LinkedHashMap<>(Map.of("k", addr("z", 7))));
        assertUdtTextTargets("[(1,'a')]", new ArrayList<>(List.of(INT_TEXT.newValue(1, "a"))));
        assertUdtTextTargets("[[{street:'x',zip:9}]]", new ArrayList<>(List.of(List.of(addr("x", 9)))));
        assertUdtTextTargets("[[],[{street:'x',zip:9}]]", new ArrayList<>(List.of(List.of(), List.of(addr("x", 9)))));
        final Map<String, List<UdtValue>> emptyFirst = new LinkedHashMap<>();
        emptyFirst.put("a", List.of());
        emptyFirst.put("b", List.of(addr("z", 7)));
        assertUdtTextTargets("{'a':[],'b':[{street:'z',zip:7}]}", emptyFirst);
        assertUdtTextTargets("[{},{{street:'y',zip:8}}]", new ArrayList<>(List.of(Set.of(), Set.of(addr("y", 8)))));
        assertEquals(List.of("[]", "[{street:'x',zip:9}]"), readUdtTextTargets(new ArrayList<>(List.of(List.of(), List.of(addr("x", 9)))), "ls").ls);
        assertEquals(Map.of("a", "[]", "b", "[{street:'z',zip:7}]"), readUdtTextTargets(emptyFirst, "ms").ms);
        final Map<Integer, List<UdtValue>> intKeys = new LinkedHashMap<>();
        intKeys.put(1, List.of(addr("x", 9)));
        assertUdtTextTargets("{1:[{street:'x',zip:9}]}", intKeys);
        assertEquals(List.of("{street:'x',zip:9}", "{street:'y',zip:8}"), readUdtTextTargets(new ArrayList<>(List.of(addr("x", 9), addr("y", 8))), "ls").ls);
        assertEquals("[1, 2]", readUdtTextTargets(new ArrayList<>(List.of(1, 2)), "s").s);

        assertUdtTextTargets("{street:'s1',zip:9}", addr("s1", 9));
        assertUdtTextTargets("(1,'a')", INT_TEXT.newValue(1, "a"));
        final ColumnDefinitions one = definitions("c");
        assertSame(tuple, CassandraExecutor.toList(resultSet(one, row(one, tuple)), TupleValue.class).get(0));
    }

    @Test
    @SuppressWarnings("rawtypes")
    void udtOrTupleReadAsSingleValueOrTypedArrayOfMapOrBeanClass() {
        final UdtValue rec = REC.newValue().setString(0, "s1").setInt(1, 7).setByteBuffer(2, ByteBuffer.wrap(AB)).setInstant(3, INSTANT);
        final ColumnDefinitions one = definitions(REC, "c");

        try (Fixture fixture = Fixture.of(DataTypes.INT)) {
            final Rec bean = fixture.executor.readFirstColumn(row(one, rec), Rec.class);
            assertEquals("s1", bean.getStreet());
            assertEquals(7, bean.getZip());
            assertEquals("QUI=", bean.getB());
            assertEquals(LocalDateTime.ofInstant(INSTANT, ZoneId.systemDefault()), bean.getTs());

            for (final Class<? extends Map> mapClass : List.of(Map.class, LinkedHashMap.class)) {
                final Map<?, ?> map = fixture.executor.readFirstColumn(row(one, rec), mapClass);
                assertInstanceOf(mapClass, map);
                assertEquals(List.of("street", "zip", "b", "ts"), new ArrayList<>(map.keySet()));
                assertEquals("s1", map.get("street"));
                assertEquals(7, map.get("zip"));
                assertEquals(ByteBuffer.wrap(AB), map.get("b"));
                assertEquals(INSTANT, map.get("ts"));
            }

            assertEquals(rec.getFormattedContents(), fixture.executor.readFirstColumn(row(one, rec), String.class));

            final TupleValue tuple = INT_TEXT.newValue(5, "x");
            final ParsingException e = assertThrows(ParsingException.class, () -> fixture.executor.readFirstColumn(row(one, tuple), Map.class));
            assertTrue(e.getMessage().contains("a tuple has no field names"), e.getMessage());

            final Map[] singleMaps = fixture.executor.readFirstColumn(row(one, rec), Map[].class);
            assertEquals(1, singleMaps.length);
            assertEquals("s1", singleMaps[0].get("street"));
            assertEquals(INSTANT, singleMaps[0].get("ts"));

            final Rec[] singleBeans = fixture.executor.readFirstColumn(row(one, rec), Rec[].class);
            assertEquals("QUI=", singleBeans[0].getB());
        }

        final Rec[] beans = CassandraExecutor.toList(resultSet(one, row(one, rec)), Rec[].class).get(0);
        assertEquals("s1", beans[0].getStreet());
        assertEquals("QUI=", beans[0].getB());

        final Map[] maps = CassandraExecutor.toList(resultSet(one, row(one, rec)), Map[].class).get(0);
        assertEquals("s1", maps[0].get("street"));
        assertEquals(INSTANT, maps[0].get("ts"));
    }

    // ---- helpers and fixtures ----

    private static AttachmentPoint attachmentPoint(final CodecRegistry registry) {
        return new AttachmentPoint() {
            @Override
            public ProtocolVersion getProtocolVersion() {
                return ProtocolVersion.V4;
            }

            @Override
            public CodecRegistry getCodecRegistry() {
                return registry;
            }
        };
    }

    private static UserDefinedType fieldType(final String fieldName, final DataType fieldType, final CodecRegistry registry) {
        return new DefaultUserDefinedType(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("timed_value"), false,
                List.of(CqlIdentifier.fromInternal(fieldName)), List.of(fieldType), attachmentPoint(registry));
    }

    private static <T> T roundTrip(final UserDefinedType type, final Class<T> beanClass, final T bean) {
        final UDTCodec<T> codec = UDTCodec.create(type, beanClass);
        return codec.decode(codec.encode(bean, ProtocolVersion.V4), ProtocolVersion.V4);
    }

    private static Calendar calendar(final Instant instant, final String zone) {
        final Calendar result = Calendar.getInstance(TimeZone.getTimeZone(zone));
        result.setTimeInMillis(instant.toEpochMilli());
        return result;
    }

    private static CodecRegistry recordingRegistry(final AtomicReference<CodecNotFoundException> lookupFailure) {
        final DefaultCodecRegistry registry = spy(new DefaultCodecRegistry("lookup-time-udt"));
        doAnswer(invocation -> {
            try {
                return invocation.callRealMethod();
            } catch (final CodecNotFoundException failure) {
                lookupFailure.set(failure);
                throw failure;
            }
        }).when(registry).codecFor(any(DataType.class), any(Object.class));
        return registry;
    }

    private static ColumnDefinitions definitions(final String... names) {
        return definitions(DataTypes.TEXT, names);
    }

    private static ColumnDefinitions definitions(final DataType type, final String... names) {
        final ColumnDefinitions defs = mock(ColumnDefinitions.class);
        when(defs.size()).thenReturn(names.length);
        for (int i = 0; i < names.length; i++) {
            final ColumnDefinition col = mock(ColumnDefinition.class);
            when(defs.get(i)).thenReturn(col);
            when(col.getName()).thenReturn(CqlIdentifier.fromInternal(names[i]));
            when(col.getType()).thenReturn(type);
        }
        return defs;
    }

    private static Row row(final ColumnDefinitions defs, final Object... values) {
        final Row r = mock(Row.class);
        when(r.getColumnDefinitions()).thenReturn(defs);
        for (int i = 0; i < values.length; i++) {
            when(r.getObject(i)).thenReturn(values[i]);
        }
        return r;
    }

    private static ResultSet resultSet(final ColumnDefinitions defs, final Row... rows) {
        final ResultSet rs = mock(ResultSet.class);
        when(rs.getColumnDefinitions()).thenReturn(defs);
        when(rs.iterator()).thenAnswer(inv -> Arrays.asList(rows).iterator());
        when(rs.all()).thenReturn(Arrays.asList(rows));
        when(rs.getAvailableWithoutFetching()).thenReturn(rows.length);
        return rs;
    }

    private static ResultSet timeRows(final LocalTime time) {
        final ColumnDefinitions cols = definitions(DataTypes.TIME, "time");
        return resultSet(cols, row(cols, time));
    }

    private static void invokeSetUdtField(final UserDefinedType udt, final UdtValue udtValue, final int index, final Object value) throws Throwable {
        final Method method = CassandraExecutor.class.getDeclaredMethod("setUdtField", UserDefinedType.class, UdtValue.class, int.class, Object.class,
                boolean.class);
        method.setAccessible(true);
        try {
            method.invoke(null, udt, udtValue, index, value, false);
        } catch (final InvocationTargetException e) {
            throw e.getCause();
        }
    }

    private static Object invokeToStructValue(final String typeName, final Object value) throws Throwable {
        final Method method = CassandraExecutor.class.getDeclaredMethod("toStructValue", Type.class, Object.class);
        method.setAccessible(true);
        try {
            return method.invoke(null, TypeFactory.getType(typeName), value);
        } catch (final InvocationTargetException e) {
            throw e.getCause();
        }
    }

    private static WeakReference<AttachmentPoint> readPointThroughDetachableUdt() throws Exception {
        final CodecRegistry registry = new DefaultCodecRegistry("udt-retention");
        AttachmentPoint attachment = attachmentPoint(registry);
        UserDefinedType udt = new DefaultUserDefinedType(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("point"), false,
                List.of(CqlIdentifier.fromInternal("x"), CqlIdentifier.fromInternal("label")), List.of(DataTypes.INT, DataTypes.TEXT), attachment);
        UdtValue value = udt.newValue().setInt(0, 7).setString(1, "p");

        final Method toElementValue = CassandraExecutor.class.getDeclaredMethod("toElementValue", Type.class, Object.class);
        toElementValue.setAccessible(true);
        final PointBean bean = (PointBean) toElementValue.invoke(null, TypeFactory.getType(PointBean.class), value);
        assertEquals(7, bean.getX());
        assertEquals("p", bean.getLabel());

        final UserDefinedType other = new DefaultUserDefinedType(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("point"), false,
                List.of(CqlIdentifier.fromInternal("x"), CqlIdentifier.fromInternal("label")), List.of(DataTypes.INT, DataTypes.TEXT),
                attachmentPoint(CodecRegistry.DEFAULT));
        final PointBean second = (PointBean) toElementValue.invoke(null, TypeFactory.getType(PointBean.class), other.newValue().setInt(0, 8));
        assertEquals(8, second.getX());
        assertNull(second.getLabel());

        final WeakReference<AttachmentPoint> result = new WeakReference<>(attachment);
        attachment = null;
        udt = null;
        value = null;
        return result;
    }

    private static Object[] readBothWays(final String propName, final DataType type, final Object cellValue) {
        final ColumnDefinitions defs = definitions(type, propName);
        final Row r1 = row(defs, cellValue);
        final Row r2 = row(defs, cellValue);
        final Object fromDataset = CassandraExecutor.extractData(resultSet(defs, r1), UdtContainerBean.class).getColumn(propName).get(0);
        final UdtContainerBean entity = CassandraExecutor.toEntity(r2, UdtContainerBean.class);
        final Object fromEntity = ParserUtil.getBeanInfo(UdtContainerBean.class).getPropInfo(propName).getPropValue(entity);
        return new Object[] { fromDataset, fromEntity };
    }

    private static void assertReadsBothWays(final Object expected, final String propName, final DataType type, final Object cellValue) {
        final Object[] both = readBothWays(propName, type, cellValue);
        if (expected instanceof Object[] expectedArr) {
            assertArrayEquals(expectedArr, (Object[]) both[0], "dataset " + propName);
            assertArrayEquals(expectedArr, (Object[]) both[1], "entity " + propName);
        } else {
            assertEquals(expected, both[0], "dataset " + propName);
            assertEquals(expected, both[1], "entity " + propName);
        }
    }

    private static void assertReadsFailBothWays(final Class<? extends Throwable> expectedFailure, final String propName, final DataType type,
            final Object cellValue) {
        final ColumnDefinitions defs = definitions(type, propName);
        assertThrows(expectedFailure, () -> CassandraExecutor.extractData(resultSet(defs, row(defs, cellValue)), UdtContainerBean.class));
        assertThrows(expectedFailure, () -> CassandraExecutor.toEntity(row(defs, cellValue), UdtContainerBean.class));
    }

    private static UdtTextTargets readUdtTextTargets(final Object cellValue, final String... propNames) {
        final ColumnDefinitions defs = definitions(propNames);
        final Object[] values = new Object[propNames.length];
        Arrays.fill(values, cellValue);
        return CassandraExecutor.toEntity(row(defs, values), UdtTextTargets.class);
    }

    private static void assertUdtTextTargets(final String expected, final Object cellValue) {
        final UdtTextTargets targets = readUdtTextTargets(cellValue, "s", "os", "sb", "cs");
        assertEquals(expected, targets.s);
        assertEquals(com.landawn.abacus.util.u.Optional.of(expected), targets.os);
        assertEquals(expected, targets.sb.toString());
        assertEquals(expected, targets.cs);
        final ColumnDefinitions one = definitions("c");
        assertEquals(List.of(expected), CassandraExecutor.toList(resultSet(one, row(one, cellValue)), String.class));
        assertEquals(expected, CassandraExecutor.toList(resultSet(one, row(one, cellValue)), String[].class).get(0)[0]);
    }

    @SuppressWarnings("rawtypes")
    private static final class InnerMapCodec extends MappingCodec<UdtValue, Map> {
        InnerMapCodec(final UserDefinedType inner) {
            super(TypeCodecs.udtOf(inner), GenericType.of(Map.class));
        }

        @Override
        protected Map innerToOuter(final UdtValue value) {
            return value == null ? null : new LinkedHashMap<>(Map.of("A", value.getInt(0)));
        }

        @Override
        protected UdtValue outerToInner(final Map value) {
            return value == null ? null : ((UserDefinedType) getCqlType()).newValue().setInt(0, ((Integer) value.get("A")) + 1000);
        }
    }

    @SuppressWarnings("rawtypes")
    private static final class EmptyAwareInnerMapCodec extends MappingCodec<UdtValue, Map> {
        EmptyAwareInnerMapCodec(final UserDefinedType inner) {
            super(TypeCodecs.udtOf(inner), GenericType.of(Map.class));
        }

        @Override
        protected Map innerToOuter(final UdtValue value) {
            return value == null ? null : new LinkedHashMap<>(Map.of("A", value.getInt(0)));
        }

        @Override
        protected UdtValue outerToInner(final Map value) {
            return value == null ? null : ((UserDefinedType) getCqlType()).newValue().setInt(0, value.isEmpty() ? -1 : (Integer) value.get("A"));
        }
    }

    public static class CountedBean {
        private String name;
        @Column("order_count")
        private Integer orderCount;

        public CountedBean() {
        }

        CountedBean(final String name, final Integer orderCount) {
            this.name = name;
            this.orderCount = orderCount;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public Integer getOrderCount() {
            return orderCount;
        }

        public void setOrderCount(final Integer orderCount) {
            this.orderCount = orderCount;
        }
    }

    public static class SnakePerson {
        private String firstName;

        public SnakePerson() {
        }

        SnakePerson(final String firstName) {
            this.firstName = firstName;
        }

        public String getFirstName() {
            return firstName;
        }

        public void setFirstName(final String firstName) {
            this.firstName = firstName;
        }
    }

    public static class BlobBean {
        private byte[] data;

        public byte[] getData() {
            return data;
        }

        public void setData(final byte[] data) {
            this.data = data;
        }
    }

    public static class PointBean {
        private Integer x;
        private String label;

        public Integer getX() {
            return x;
        }

        public void setX(final Integer x) {
            this.x = x;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    public record NamedAddress(ImmutableBiMap<String, Object> address) {
    }

    public static class SizedUdtList extends ArrayList<Object> {
        private static final long serialVersionUID = 1L;
        final int sizeHint;

        public SizedUdtList() {
            sizeHint = -1;
        }

        public SizedUdtList(final int size) {
            sizeHint = size;
        }
    }

    public static final class SqlTimedValue {
        private Time time;

        public Time getTime() {
            return time;
        }

        public void setTime(final Time value) {
            time = value;
        }
    }

    public static final class DateTimedValue {
        private Date time;

        public Date getTime() {
            return time;
        }

        public void setTime(final Date value) {
            time = value;
        }
    }

    public static final class TimestampTimedValue {
        private Timestamp time;

        public Timestamp getTime() {
            return time;
        }

        public void setTime(final Timestamp value) {
            time = value;
        }
    }

    public static final class CalendarTimedValue {
        private Calendar time;

        public Calendar getTime() {
            return time;
        }

        public void setTime(final Calendar value) {
            time = value;
        }
    }

    public static final class LocalTimedValue {
        private LocalTime time;

        public LocalTime getTime() {
            return time;
        }

        public void setTime(final LocalTime value) {
            time = value;
        }
    }

    public static final class LocalDateTimedValue {
        private LocalDateTime time;

        public LocalDateTime getTime() {
            return time;
        }

        public void setTime(final LocalDateTime value) {
            time = value;
        }
    }

    public static final class ZonedDateTimedValue {
        private ZonedDateTime time;

        public ZonedDateTime getTime() {
            return time;
        }

        public void setTime(final ZonedDateTime value) {
            time = value;
        }
    }

    public static final class OffsetDateTimedValue {
        private OffsetDateTime time;

        public OffsetDateTime getTime() {
            return time;
        }

        public void setTime(final OffsetDateTime value) {
            time = value;
        }
    }

    public static class CalBean {
        private long timeInMillis;
        private boolean lenient;

        public long getTimeInMillis() {
            return timeInMillis;
        }

        public void setTimeInMillis(final long timeInMillis) {
            this.timeInMillis = timeInMillis;
        }

        public boolean isLenient() {
            return lenient;
        }

        public void setLenient(final boolean lenient) {
            this.lenient = lenient;
        }
    }

    public record CalRecord(long timeInMillis, boolean lenient) {
    }

    public static class UdtAddr {
        private Integer a;
        private String b;

        public UdtAddr() {
        }

        public UdtAddr(final Integer a, final String b) {
            this.a = a;
            this.b = b;
        }

        public Integer getA() {
            return a;
        }

        public void setA(final Integer a) {
            this.a = a;
        }

        public String getB() {
            return b;
        }

        public void setB(final String b) {
            this.b = b;
        }

        @Override
        public boolean equals(final Object obj) {
            return obj instanceof final UdtAddr other && Objects.equals(a, other.a) && Objects.equals(b, other.b);
        }

        @Override
        public int hashCode() {
            return Objects.hash(a, b);
        }
    }

    public static class UdtOuter {
        private Integer a;
        private Map<String, Object> nested;
        private String b;

        public UdtOuter() {
        }

        public UdtOuter(final Integer a, final Map<String, Object> nested, final String b) {
            this.a = a;
            this.nested = nested;
            this.b = b;
        }

        public Integer getA() {
            return a;
        }

        public void setA(final Integer a) {
            this.a = a;
        }

        public Map<String, Object> getNested() {
            return nested;
        }

        public void setNested(final Map<String, Object> nested) {
            this.nested = nested;
        }

        public String getB() {
            return b;
        }

        public void setB(final String b) {
            this.b = b;
        }

        @Override
        public boolean equals(final Object obj) {
            return obj instanceof final UdtOuter other && Objects.equals(a, other.a) && Objects.equals(nested, other.nested) && Objects.equals(b, other.b);
        }

        @Override
        public int hashCode() {
            return Objects.hash(a, nested, b);
        }
    }

    public static class UdtContainerBean {
        @SuppressWarnings("rawtypes")
        private Map rawMap;
        private Optional<Map<String, Object>> optMap;
        private UdtOuter outer;
        private Map<String, Object> mapObj;
        private Map<String, String> mapStr;
        private UdtAddr addr;
        private String str;
        private Object obj;
        private List<Object> objList;
        private List<String> listStr;
        private List<UdtAddr> beanList;
        private Set<UdtAddr> beanSet;
        private Collection<UdtAddr> beanColl;
        private Object[] objArr;
        private UdtAddr[] beanArr;
        private Map<String, Object>[] mapArr;

        public Map<String, Object> getMapObj() {
            return mapObj;
        }

        public void setMapObj(final Map<String, Object> mapObj) {
            this.mapObj = mapObj;
        }

        public Map<String, String> getMapStr() {
            return mapStr;
        }

        public void setMapStr(final Map<String, String> mapStr) {
            this.mapStr = mapStr;
        }

        public UdtAddr getAddr() {
            return addr;
        }

        public void setAddr(final UdtAddr addr) {
            this.addr = addr;
        }

        public String getStr() {
            return str;
        }

        public void setStr(final String str) {
            this.str = str;
        }

        public Object getObj() {
            return obj;
        }

        public void setObj(final Object obj) {
            this.obj = obj;
        }

        public List<Object> getObjList() {
            return objList;
        }

        public void setObjList(final List<Object> objList) {
            this.objList = objList;
        }

        public List<String> getListStr() {
            return listStr;
        }

        public void setListStr(final List<String> listStr) {
            this.listStr = listStr;
        }

        public List<UdtAddr> getBeanList() {
            return beanList;
        }

        public void setBeanList(final List<UdtAddr> beanList) {
            this.beanList = beanList;
        }

        public Set<UdtAddr> getBeanSet() {
            return beanSet;
        }

        public void setBeanSet(final Set<UdtAddr> beanSet) {
            this.beanSet = beanSet;
        }

        public Collection<UdtAddr> getBeanColl() {
            return beanColl;
        }

        public void setBeanColl(final Collection<UdtAddr> beanColl) {
            this.beanColl = beanColl;
        }

        public Object[] getObjArr() {
            return objArr;
        }

        public void setObjArr(final Object[] objArr) {
            this.objArr = objArr;
        }

        public UdtAddr[] getBeanArr() {
            return beanArr;
        }

        public void setBeanArr(final UdtAddr[] beanArr) {
            this.beanArr = beanArr;
        }

        public Map<String, Object>[] getMapArr() {
            return mapArr;
        }

        public void setMapArr(final Map<String, Object>[] mapArr) {
            this.mapArr = mapArr;
        }

        @SuppressWarnings("rawtypes")
        public Map getRawMap() {
            return rawMap;
        }

        @SuppressWarnings("rawtypes")
        public void setRawMap(final Map rawMap) {
            this.rawMap = rawMap;
        }

        public Optional<Map<String, Object>> getOptMap() {
            return optMap;
        }

        public void setOptMap(final Optional<Map<String, Object>> optMap) {
            this.optMap = optMap;
        }

        public UdtOuter getOuter() {
            return outer;
        }

        public void setOuter(final UdtOuter outer) {
            this.outer = outer;
        }
    }

    public static class UdtTextTargets {
        public String s;
        public com.landawn.abacus.util.u.Optional<String> os;
        public StringBuilder sb;
        public CharSequence cs;
        public List<String> ls;
        public Map<String, String> ms;
        public Map<String, com.landawn.abacus.util.u.Optional<String>> mo;
        public Map<String, Holder<String>> mh;
    }

    public static class Rec {
        private String street;
        private int zip;
        private String b;
        private LocalDateTime ts;

        public String getStreet() {
            return street;
        }

        public void setStreet(final String street) {
            this.street = street;
        }

        public int getZip() {
            return zip;
        }

        public void setZip(final int zip) {
            this.zip = zip;
        }

        public String getB() {
            return b;
        }

        public void setB(final String b) {
            this.b = b;
        }

        public LocalDateTime getTs() {
            return ts;
        }

        public void setTs(final LocalDateTime ts) {
            this.ts = ts;
        }
    }
}
