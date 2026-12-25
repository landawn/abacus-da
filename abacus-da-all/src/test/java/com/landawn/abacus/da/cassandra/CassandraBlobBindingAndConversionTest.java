/*
 * Copyright (C) 2026 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 */

package com.landawn.abacus.da.cassandra;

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
import static org.mockito.Mockito.when;

import java.io.Serializable;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.ListIterator;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.data.CqlDuration;
import com.datastax.oss.driver.api.core.detach.AttachmentPoint;
import com.datastax.oss.driver.api.core.type.DataType;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.UserDefinedType;
import com.datastax.oss.driver.api.core.type.codec.CodecNotFoundException;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.internal.core.type.DefaultUserDefinedType;
import com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry;
import com.google.common.primitives.UnsignedLong;
import com.landawn.abacus.annotation.Type;
import com.landawn.abacus.da.TestLogging;
import com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.Fixture;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.MutableInt;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.u.Nullable;
import com.landawn.abacus.util.u.OptionalBoolean;
import com.landawn.abacus.util.u.OptionalByte;
import com.landawn.abacus.util.u.OptionalChar;
import com.landawn.abacus.util.u.OptionalFloat;
import com.landawn.abacus.util.u.OptionalShort;

import example.cassandra.BlobFixtures;
import jdk.jfr.Recording;

/**
 * Unit tests for driver 4 {@code blob} binding and reading: base64 text, {@code byte[]},
 * {@link ByteBuffer}, {@link StringBuilder}/{@link StringBuffer}, wrappers, collections,
 * UDT fields, and application-registered blob converters/types.
 */
class CassandraBlobBindingAndConversionTest {

    private static final String QUERY = "SELECT v FROM t";
    private static final String UPDATE = "UPDATE t SET v = ? WHERE id = 1";
    private static final byte[] BYTES = { 1, 2, 3 };
    private static final String BASE64 = "AQID";

    // ---- Blob binding ----

    @Test
    void base64TextBytesAndBuffersBoundToBlobColumn() {
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "v" }, DataTypes.BLOB)) {
            fixture.executor.execute(UPDATE, BASE64);
            fixture.executor.execute(UPDATE, List.of(BASE64));
            fixture.executor.execute("UPDATE t SET v = :v WHERE id = 1", N.asMap("v", BASE64));
            fixture.executor.execute(UPDATE, "");

            assertAll(() -> assertEquals(4, fixture.binds.size()), () -> assertBuffer(BYTES, fixture.binds.get(0)[0]),
                    () -> assertBuffer(BYTES, fixture.binds.get(1)[0]), () -> assertBuffer(BYTES, fixture.binds.get(2)[0]),
                    () -> assertBuffer(new byte[0], fixture.binds.get(3)[0]));
        }

        final ByteBuffer buffer = ByteBuffer.wrap(BYTES);
        assertAll(() -> assertSame(buffer, boundValue(DataTypes.BLOB, buffer)), () -> assertBuffer(BYTES, boundValue(DataTypes.BLOB, BYTES)),
                () -> assertEquals(BASE64, boundValue(DataTypes.TEXT, ByteBuffer.wrap(BYTES))));
    }

    @Test
    void invalidBase64TextIsRejectedForBlobColumn() {
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "v" }, DataTypes.BLOB)) {
            final List<Executable> checks = new ArrayList<>();
            for (final Object parameter : new Object[] { "not base64!", List.of("AQ=D"), N.asMap("v", "#") }) {
                checks.add(() -> {
                    final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                            () -> fixture.executor.execute(parameter instanceof Map ? "UPDATE t SET v = :v WHERE id = 1" : UPDATE, parameter));
                    assertTrue(e.getMessage().contains("parameter 'v' (index 0)"), e.getMessage());
                    assertTrue(e.getMessage().contains("CQL type blob"), e.getMessage());
                    assertTrue(e.getMessage().contains("not valid base64"), e.getMessage());
                });
            }
            assertAll(checks);
            assertEquals(0, fixture.binds.size());
        }
    }

    @Test
    void bufferBoundToNonBlobColumnAndNonTextValuesBoundToBlobColumnRemainUnchanged() throws Exception {
        final DataType[] nonBlobTypes = { DataTypes.INT, DataTypes.BIGINT, DataTypes.UUID, DataTypes.TIMEUUID, DataTypes.TIMESTAMP, DataTypes.DATE,
                DataTypes.TIME, DataTypes.DECIMAL, DataTypes.VARINT, DataTypes.DOUBLE, DataTypes.mapOf(DataTypes.TEXT, DataTypes.INT) };
        final List<Executable> checks = new ArrayList<>();
        for (final DataType type : nonBlobTypes) {
            checks.add(() -> {
                final ByteBuffer buffer = ByteBuffer.wrap(BYTES);
                assertSame(buffer, boundValue(type, buffer), type.asCql(false, true));
            });
        }

        final Object[] nonTextValues = { Boolean.TRUE, 1234, 12345678L, new BigDecimal("1234"), CharBuffer.wrap(BASE64), MutableInt.of(1234),
                new AtomicLong(1234), new int[] { 1, 2 } };
        for (final Object value : nonTextValues) {
            checks.add(() -> assertSame(value, boundValue(DataTypes.BLOB, value), value.getClass().getSimpleName()));
        }
        assertAll(checks);

        try (var ignored = TestLogging.enableDebug(CassandraExecutor.class);
             Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "v", "id" }, DataTypes.BLOB, DataTypes.INT);
             Fixture intFixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "v" }, DataTypes.INT)) {
            final StringBuilder builder = new StringBuilder(BASE64);
            final CharBuffer charBuffer = CharBuffer.wrap(BASE64);
            final Integer number = 1234;
            final long[] longs = { 1L, 2L };
            final String[] strings = { "a", "b" };
            final MutableInt mutableInt = MutableInt.of(7);
            final Recording recording = new Recording();

            fixture.executor.execute("UPDATE t SET v = ?, id = ?", BASE64, 1);
            fixture.executor.execute("UPDATE t SET v = ?, id = ?", builder, 1);
            fixture.executor.execute("UPDATE t SET v = ?, id = ?", charBuffer, 1);
            fixture.executor.execute("UPDATE t SET v = ?, id = ?", number, 1);
            fixture.executor.execute("UPDATE t SET v = ?, id = ?", longs, 1);
            fixture.executor.execute("UPDATE t SET v = ?, id = ?", strings, 1);
            fixture.executor.execute("UPDATE t SET v = ?, id = ?", mutableInt, 1);
            fixture.executor.execute("UPDATE t SET v = ?, id = ?", recording, 1);
            intFixture.executor.execute(UPDATE, "abc");

            assertAll(() -> assertEquals(BASE64, boundBufferBase64(fixture.binds.get(0)[0])),
                    () -> assertEquals(BASE64, boundBufferBase64(fixture.binds.get(1)[0])), () -> assertSame(charBuffer, fixture.binds.get(2)[0]),
                    () -> assertSame(number, fixture.binds.get(3)[0]), () -> assertSame(longs, fixture.binds.get(4)[0]),
                    () -> assertSame(strings, fixture.binds.get(5)[0]), () -> assertSame(mutableInt, fixture.binds.get(6)[0]),
                    () -> assertSame(recording, fixture.binds.get(7)[0]), () -> assertEquals("abc", intFixture.binds.get(0)[0]));
        }
    }

    @Test
    void stringBuilderAndStringBufferBoundToBlobColumnAndUdtFieldAreDecoded() {
        final List<Executable> checks = new ArrayList<>();

        for (final DataType type : new DataType[] { DataTypes.BLOB, DataTypes.custom("org.apache.cassandra.db.marshal.BytesType") }) {
            final String name = type.asCql(false, true);
            checks.add(() -> assertBuffer(BYTES, boundValue(type, new StringBuilder(BASE64))));
            checks.add(() -> assertBuffer(BYTES, boundValue(type, new StringBuffer(BASE64))));
            checks.add(() -> assertBuffer(new byte[0], boundValue(type, new StringBuilder())));
            checks.add(() -> assertBuffer(BYTES, boundWithKey(type, Optional.of(new StringBuilder(BASE64)))));
            checks.add(() -> assertBuffer(BYTES, boundWithKey(type, Nullable.of(new StringBuffer(BASE64)))));
            checks.add(() -> assertBuffer(BYTES, boundWithKey(type, Holder.of(new StringBuilder(BASE64)))));
            checks.add(() -> assertBuffer(BYTES, boundWithKey(type, com.landawn.abacus.util.u.Optional.of(new StringBuffer(BASE64)))));
            checks.add(() -> {
                final CharBuffer chars = CharBuffer.wrap(BASE64);
                assertSame(chars, boundValue(type, chars), name);
            });
            checks.add(() -> {
                final Optional<CharBuffer> wrapped = Optional.of(CharBuffer.wrap(BASE64));
                assertSame(wrapped, boundWithKey(type, wrapped), name);
            });
        }

        checks.add(() -> {
            final StringBuilder builder = new StringBuilder(BASE64);
            try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "v" }, DataTypes.BLOB)) {
                fixture.executor.execute(UPDATE, builder);
                fixture.executor.execute(UPDATE, List.of(new StringBuffer(BASE64)));
                fixture.executor.execute("UPDATE t SET v = :v WHERE id = 1", N.asMap("v", new StringBuilder(BASE64)));
                assertEquals(3, fixture.binds.size());
                fixture.binds.forEach(bind -> assertBuffer(BYTES, bind[0]));
            }
            assertEquals(BASE64, builder.toString());
        });

        for (final Object invalid : new Object[] { new StringBuilder("not base64!"), new StringBuffer("AQ=D"), Optional.of(new StringBuilder("#")),
                Holder.of(new StringBuffer("#")) }) {
            checks.add(() -> {
                try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "v", "id" }, DataTypes.BLOB, DataTypes.INT)) {
                    final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                            () -> fixture.executor.execute("UPDATE t SET v = ? WHERE id = ?", invalid, 1), invalid.toString());
                    assertTrue(e.getMessage().contains("parameter 'v' (index 0)") && e.getMessage().contains("not valid base64"), e.getMessage());
                    assertEquals(0, fixture.binds.size());
                }
            });
        }

        checks.add(() -> {
            final ByteBuffer buffer = ByteBuffer.wrap(BYTES);
            final TextBlobsEntity entity = CassandraExecutor
                    .toEntity(rows(new String[] { "builder", "buffer" }, DataTypes.BLOB, new Object[][] { { buffer, buffer } }).one(), TextBlobsEntity.class);
            assertEquals(BASE64, entity.getBuilder().toString());
            assertEquals(BASE64, entity.getBuffer().toString());
            entity.setId(1);

            try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "id", "builder", "buffer" }, DataTypes.INT, DataTypes.BLOB,
                    DataTypes.BLOB)) {
                fixture.executor.insert(entity);
                final Object[] bind = fixture.binds.get(0);
                assertEquals(1, bind[0]);
                assertBuffer(BYTES, bind[1]);
                assertBuffer(BYTES, bind[2]);
            }
        });

        final UserDefinedType blobType = fieldType(DataTypes.BLOB);
        @SuppressWarnings("rawtypes")
        final CassandraExecutor.UDTCodec<Map> mapCodec = CassandraExecutor.UDTCodec.create(blobType, Map.class);
        final CassandraExecutor.UDTCodec<BuilderFieldBean> beanCodec = CassandraExecutor.UDTCodec.create(blobType, BuilderFieldBean.class);

        checks.add(() -> assertEquals(ByteBuffer.wrap(BYTES),
                mapCodec.decode(mapCodec.encode(Map.of("v", new StringBuilder(BASE64)), ProtocolVersion.V4), ProtocolVersion.V4).get("v")));
        checks.add(() -> assertEquals(ByteBuffer.wrap(BYTES),
                mapCodec.decode(mapCodec.encode(Map.of("v", new StringBuffer(BASE64)), ProtocolVersion.V4), ProtocolVersion.V4).get("v")));
        checks.add(() -> {
            final BuilderFieldBean bean = new BuilderFieldBean();
            bean.setV(new StringBuilder(BASE64));
            assertEquals(ByteBuffer.wrap(BYTES), mapCodec.decode(beanCodec.encode(bean, ProtocolVersion.V4), ProtocolVersion.V4).get("v"));
            assertEquals(BASE64, beanCodec.decode(beanCodec.encode(bean, ProtocolVersion.V4), ProtocolVersion.V4).getV().toString());
        });
        checks.add(() -> {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> mapCodec.encode(Map.of("v", new StringBuffer("not base64!")), ProtocolVersion.V4));
            assertTrue(e.getMessage().contains("UDT field 'v' (index 0)") && e.getMessage().contains("not valid base64"), e.getMessage());
        });
        checks.add(() -> assertThrows(CodecNotFoundException.class, () -> mapCodec.encode(Map.of("v", CharBuffer.wrap(BASE64)), ProtocolVersion.V4)));

        assertAll(checks);
    }

    @Test
    void applicationBlobConvertersAndWrappersFollowBareBlobRules() {
        BlobFixtures.register();
        final ByteBuffer buffer = ByteBuffer.wrap(BYTES);
        final Object[] withoutBlobForm = { CqlDuration.from("1h"), UnsignedLong.valueOf(1234), new ObjectId("0123456789abcdef01234567") };
        final List<Executable> checks = new ArrayList<>();

        for (final DataType type : new DataType[] { DataTypes.BLOB, DataTypes.custom("org.example.X") }) {
            for (final Object value : withoutBlobForm) {
                checks.add(() -> assertSame(value, boundWithKey(type, value), value.getClass().getSimpleName() + " -> " + type.asCql(false, true)));
            }
        }

        checks.add(() -> assertBuffer(BYTES, boundWithKey(DataTypes.BLOB, new BlobFixtures.BlobBox(BYTES))));
        checks.add(() -> assertBuffer(new byte[0], boundWithKey(DataTypes.BLOB, new BlobFixtures.EmptyBox())));
        checks.add(() -> assertSame(Boolean.TRUE, boundWithKey(DataTypes.BLOB, Boolean.TRUE)));

        final Object[] empties = { Optional.empty(), com.landawn.abacus.util.u.Optional.empty(), Nullable.empty(), Nullable.of(null), Holder.of(null),
                OptionalInt.empty(), com.landawn.abacus.util.u.OptionalInt.empty(), OptionalLong.empty(), OptionalDouble.empty(), OptionalBoolean.empty(),
                OptionalChar.empty(), OptionalByte.empty(), OptionalShort.empty(), com.landawn.abacus.util.u.OptionalLong.empty(), OptionalFloat.empty(),
                com.landawn.abacus.util.u.OptionalDouble.empty(), Optional.of(Optional.empty()) };
        for (final DataType type : new DataType[] { DataTypes.BLOB, DataTypes.custom("org.apache.cassandra.db.marshal.BytesType") }) {
            for (final Object empty : empties) {
                checks.add(() -> assertNull(boundWithKey(type, empty), empty + " -> " + type.asCql(false, true)));
            }
        }

        final Optional<Object> noConverter = Optional.of(CqlDuration.from("1h"));
        for (final Object present : new Object[] { Optional.of(true), OptionalInt.of(5), OptionalLong.of(1234), OptionalDouble.of(1.5),
                OptionalBoolean.of(true), OptionalChar.of('A'), OptionalByte.of((byte) 5), OptionalShort.of((short) 1234),
                com.landawn.abacus.util.u.OptionalLong.of(1234), OptionalFloat.of(1.5f), com.landawn.abacus.util.u.OptionalDouble.of(1.5), noConverter }) {
            checks.add(() -> assertSame(present, boundWithKey(DataTypes.BLOB, present), String.valueOf(present)));
        }

        for (final Object enumVal : new Object[] { Thread.State.NEW, DefaultConsistencyLevel.ANY }) {
            checks.add(() -> assertSame(enumVal, boundWithKey(DataTypes.BLOB, enumVal), String.valueOf(enumVal)));
        }

        checks.add(() -> assertSame(buffer, boundWithKey(DataTypes.BLOB, Optional.of(buffer))));
        checks.add(() -> assertSame(buffer, boundWithKey(DataTypes.BLOB, Optional.of(Optional.of(buffer)))));
        checks.add(() -> assertBuffer(BYTES, boundWithKey(DataTypes.BLOB, Nullable.of(BYTES))));
        checks.add(() -> assertBuffer(BYTES, boundWithKey(DataTypes.BLOB, Holder.of(BASE64))));
        checks.add(() -> assertBuffer(BYTES, boundWithKey(DataTypes.BLOB, Optional.of(new BlobFixtures.BlobBox(BYTES)))));
        checks.add(() -> assertNull(boundWithKey(DataTypes.TEXT, Optional.empty())));
        checks.add(() -> {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> boundWithKey(DataTypes.BLOB, Nullable.of("not base64!")));
            assertTrue(e.getMessage().contains("parameter 'v' (index 0)") && e.getMessage().contains("not valid base64"), e.getMessage());
        });
        checks.add(() -> {
            try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "id", "data", "bytes" }, DataTypes.INT, DataTypes.BLOB,
                    DataTypes.BLOB)) {
                final OptionalBlobsEntity entity = new OptionalBlobsEntity();
                entity.setId(1);
                fixture.executor.insert(entity);
                assertEquals(Arrays.asList(1, null, null), Arrays.asList(fixture.binds.get(0)));
            }
        });

        assertAll(checks);
    }

    // ---- Blob reading ----

    @Test
    void blobReadIntoStringByteArrayAndBufferTargets() {
        final ByteBuffer positioned = ByteBuffer.wrap(new byte[] { 9, 2, 3 });
        positioned.get();

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "v" }, DataTypes.BLOB)) {
            when(fixture.executor.session().execute(any(Statement.class)))
                    .thenAnswer(inv -> rows(DataTypes.BLOB, ByteBuffer.wrap(BYTES), ByteBuffer.wrap(BYTES)));

            assertAll(() -> assertEquals(BASE64, fixture.executor.findFirst(String.class, QUERY).get()),
                    () -> assertEquals(BASE64, fixture.executor.queryForSingleValue(String.class, QUERY).get()),
                    () -> assertEquals(BASE64, fixture.executor.queryForString(QUERY).get()),
                    () -> assertEquals(List.of(BASE64, BASE64), fixture.executor.list(String.class, QUERY)),
                    () -> assertEquals(BASE64, fixture.executor.findFirst(String[].class,
                            QUERY).get()[0]),
                    () -> assertEquals(List.of(BASE64), CassandraExecutor.toList(rows(DataTypes.BLOB, ByteBuffer.wrap(BYTES)), String.class)),
                    () -> assertEquals(BASE64, CassandraExecutor.toEntity(rows(DataTypes.BLOB, ByteBuffer.wrap(BYTES)).one(), Text.class).getV()),
                    () -> assertEquals(List.of(BASE64), CassandraExecutor.extractData(rows(DataTypes.BLOB, ByteBuffer.wrap(BYTES)), Text.class).getColumn("v")),
                    () -> assertEquals(BASE64, CassandraExecutor
                            .toEntity(rows(new String[] { "nested.v" }, DataTypes.BLOB, new Object[][] { { ByteBuffer.wrap(BYTES) } }).one(), TextHolder.class)
                            .getNested()
                            .getV()),
                    () -> {
                        assertEquals("AgM=", CassandraExecutor.toList(rows(DataTypes.BLOB, positioned), String.class).get(0));
                        assertEquals(1, positioned.position());
                    });

            final ByteBuffer buffer = ByteBuffer.wrap(BYTES);
            assertAll(() -> assertArrayEquals(BYTES, CassandraExecutor.toList(rows(DataTypes.BLOB, buffer), byte[].class).get(0)),
                    () -> assertArrayEquals(BYTES, fixture.executor.readFirstColumn(rows(DataTypes.BLOB, buffer).one(), byte[].class)),
                    () -> assertArrayEquals(BYTES,
                            CassandraExecutor
                                    .toEntity(rows(new String[] { "data" }, DataTypes.BLOB, new Object[][] { { ByteBuffer.wrap(BYTES) } }).one(),
                                            ByteArrayEntity.class)
                                    .getData()),
                    () -> assertArrayEquals(BYTES,
                            (byte[]) CassandraExecutor.extractData(rows(new String[] { "data" }, DataTypes.BLOB, new Object[][] { { ByteBuffer.wrap(BYTES) } }),
                                    ByteArrayEntity.class).getColumn("data").get(0)),
                    () -> assertSame(buffer, CassandraExecutor.toList(rows(DataTypes.BLOB, buffer), ByteBuffer.class).get(0)),
                    () -> assertEquals(0, buffer.position()));
        }

        // A byte[] driver value (e.g. from a custom codec) read into text/optional/list/byte[]/ByteBuffer targets.
        final Row bytesRow = bytesRow(new String[] { "s", "o", "l", "b", "buffer" }, new byte[] { 65, 66 });
        final BlobTextBean bean = CassandraExecutor.toEntity(bytesRow, BlobTextBean.class);
        assertEquals("QUI=", bean.getS());
        assertEquals(com.landawn.abacus.util.u.Optional.of("QUI="), bean.getO());
        assertEquals(List.of("QUI="), bean.getL());
        assertArrayEquals(new byte[] { 65, 66 }, bean.getB());
        assertEquals(ByteBuffer.wrap(new byte[] { 65, 66 }), bean.getBuffer());

        final Dataset ds = CassandraExecutor.extractData(resultSetForRow(bytesRow), BlobTextBean.class);
        assertEquals("QUI=", ds.getColumn("s").get(0));
        assertEquals(com.landawn.abacus.util.u.Optional.of("QUI="), ds.getColumn("o").get(0));
        assertEquals(List.of("QUI="), ds.getColumn("l").get(0));
        assertArrayEquals(new byte[] { 65, 66 }, (byte[]) ds.getColumn("b").get(0));

        final Row singleBytes = bytesRow(new String[] { "s" }, new byte[] { 65, 66 });
        assertEquals("QUI=", CassandraExecutor.toList(resultSetForRow(singleBytes), String.class).get(0));
        assertEquals("QUI=", CassandraExecutor.toList(resultSetForRow(singleBytes), StringBuilder.class).get(0).toString());
        assertArrayEquals(new byte[] { 65, 66 }, CassandraExecutor.toList(resultSetForRow(singleBytes), byte[].class).get(0));
    }

    @Test
    void blobReadIntoStringBuilderStringBufferAndTargetsWithoutBlobForm() {
        final ByteBuffer buffer = ByteBuffer.wrap(BYTES);
        final Class<?>[] rejectedTargets = { Long.class, long.class, Integer.class, UUID.class, java.time.Instant.class, LocalDate.class, Date.class,
                OptionalInt.class };
        final List<Executable> checks = new ArrayList<>();

        for (final Class<?> target : rejectedTargets) {
            checks.add(() -> assertBlobRejected(() -> CassandraExecutor.toList(rows(DataTypes.BLOB, ByteBuffer.wrap(BYTES)), target), target.getName()));
        }

        for (final Class<?> target : new Class<?>[] { Long.class, Map.class, String[].class }) {
            checks.add(() -> {
                try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "v" }, DataTypes.BLOB)) {
                    when(fixture.executor.session().execute(any(Statement.class))).thenAnswer(inv -> rows(DataTypes.BLOB, ByteBuffer.wrap(BYTES)));
                    assertBlobRejected(() -> fixture.executor.queryForSingleValue(target, QUERY), "queryForSingleValue " + target.getName());
                }
            });
        }

        checks.add(() -> assertBlobRejected(() -> CassandraExecutor.toEntity(rows(DataTypes.BLOB, ByteBuffer.wrap(BYTES)).one(), LongFieldBean.class), "Long"));
        checks.add(() -> assertBlobRejected(() -> CassandraExecutor.toEntity(rows(DataTypes.BLOB, ByteBuffer.wrap(BYTES)).one(), IntFieldBean.class), "int"));
        checks.add(() -> assertBlobRejected(() -> CassandraExecutor.toEntity(rows(DataTypes.BLOB, ByteBuffer.wrap(BYTES)).one(), UuidFieldBean.class), "UUID"));
        checks.add(() -> assertBlobRejected(() -> CassandraExecutor
                .toEntity(rows(new String[] { "nested.v" }, DataTypes.BLOB, new Object[][] { { ByteBuffer.wrap(BYTES) } }).one(), LongFieldHolder.class),
                "nested Long"));
        checks.add(() -> assertBlobRejected(() -> CassandraExecutor.extractData(rows(DataTypes.BLOB, ByteBuffer.wrap(BYTES)), LongPropBean.class), "Dataset"));

        checks.add(() -> {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> CassandraExecutor.toList(rows(DataTypes.BLOB, ByteBuffer.wrap(BYTES)), Long.class));
            assertTrue(e.getMessage().contains("Cannot convert a blob (ByteBuffer of 3 bytes) to java.lang.Long: that type has no blob form"), e.getMessage());
            assertTrue(
                    e.getMessage()
                            .contains("for example, as byte[], ByteBuffer or its base64 text, alone or in a collection or an Optional, Nullable or Holder"),
                    e.getMessage());
            assertFalse(e.getMessage().contains("only"), e.getMessage());
        });

        checks.add(() -> {
            final StringBuilder builder = CassandraExecutor.toList(rows(DataTypes.BLOB, buffer), StringBuilder.class).get(0);
            assertEquals(BASE64, builder.toString());
            assertEquals(0, buffer.position());
        });
        checks.add(() -> assertEquals(BASE64, CassandraExecutor.toList(rows(DataTypes.BLOB, buffer), StringBuffer.class).get(0).toString()));
        checks.add(() -> {
            final BuildersBean b = CassandraExecutor
                    .toEntity(rows(new String[] { "builder", "buffer" }, DataTypes.BLOB, new Object[][] { { buffer, buffer } }).one(), BuildersBean.class);
            assertEquals(BASE64, b.builder.toString());
            assertEquals(BASE64, b.buffer.toString());
        });
        checks.add(() -> {
            try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "v" }, DataTypes.BLOB)) {
                when(fixture.executor.session().execute(any(Statement.class))).thenAnswer(inv -> rows(DataTypes.BLOB, buffer));
                assertEquals(BASE64, fixture.executor.queryForSingleValue(StringBuilder.class, QUERY).get().toString());
                assertSame(buffer, fixture.executor.queryForSingleValue(Object.class, QUERY).get());
                assertEquals(List.of(buffer), fixture.executor.queryForSingleValue(List.class, QUERY).get());
                assertArrayEquals(new Object[] { buffer }, fixture.executor.queryForSingleValue(Object[].class, QUERY).get());
            }
        });
        checks.add(() -> assertEquals(BASE64, CassandraExecutor.toList(rows(DataTypes.BLOB, buffer), Serializable.class).get(0)));
        checks.add(() -> assertEquals(BASE64, CassandraExecutor.toList(rows(DataTypes.BLOB, buffer), CharSequence.class).get(0)));
        checks.add(() -> assertEquals(BASE64, CassandraExecutor.toEntity(rows(DataTypes.BLOB, buffer).one(), CharSeqFieldBean.class).v));
        checks.add(() -> assertSame(buffer, CassandraExecutor.toList(rows(DataTypes.BLOB, buffer), Comparable.class).get(0)));
        checks.add(() -> assertBlobRejected(() -> CassandraExecutor.toList(rows(DataTypes.BLOB, buffer), CharBuffer.class), "CharBuffer"));

        assertAll(checks);
    }

    @Test
    void applicationTypesBuildFromBlobWhileStringFunctionTypesRejectBlob() {
        BlobFixtures.register();

        assertAll(
                () -> assertArrayEquals(BYTES,
                        CassandraExecutor.toList(rows(DataTypes.BLOB, ByteBuffer.wrap(BYTES)), BlobFixtures.TypedBox.class).get(0).bytes()),
                () -> assertArrayEquals(BYTES, CassandraExecutor.toEntity(rows(DataTypes.BLOB, ByteBuffer.wrap(BYTES)).one(), TypedBoxBean.class).v.bytes()),
                () -> assertArrayEquals(BYTES,
                        CassandraExecutor.toEntity(rows(DataTypes.listOf(DataTypes.BLOB), new ArrayList<>(List.of(ByteBuffer.wrap(BYTES)))).one(),
                                TypedBoxesBean.class).v.get(0).bytes()),
                () -> assertBlobRejected(() -> CassandraExecutor.toList(rows(DataTypes.BLOB, ByteBuffer.wrap(BYTES)), BlobFixtures.TextBox.class), "TextBox"),
                () -> assertBlobRejected(() -> CassandraExecutor.toEntity(rows(DataTypes.BLOB, ByteBuffer.wrap(BYTES)).one(), TextBoxBean.class),
                        "TextBox property"),
                () -> assertEquals("abc", CassandraExecutor.toList(rows(DataTypes.TEXT, "abc"), BlobFixtures.TextBox.class).get(0).text()),
                () -> assertEquals(BASE64, CassandraExecutor.toList(rows(DataTypes.BLOB, ByteBuffer.wrap(BYTES)), Serializable.class).get(0)));
    }

    @Test
    void blobReadIntoCollectionAndOptionalLikePropertiesRoundTripsAndAppliesDeclaredElementTypes() {
        final String[] colNames = { "bytes", "texts", "textSet", "buffers" };
        final Object[][] colValues = { { ByteBuffer.wrap(BYTES), ByteBuffer.wrap(BYTES), ByteBuffer.wrap(BYTES), ByteBuffer.wrap(BYTES) } };
        final BlobCollectionsBean c = CassandraExecutor.toEntity(rows(colNames, DataTypes.BLOB, colValues).one(), BlobCollectionsBean.class);
        final BlobCollectionsHolder holder = CassandraExecutor.toEntity(
                rows(new String[] { "inner.texts" }, DataTypes.BLOB, new Object[][] { { ByteBuffer.wrap(BYTES) } }).one(), BlobCollectionsHolder.class);
        final NestedBlobsBean nested = CassandraExecutor
                .toEntity(rows(DataTypes.listOf(DataTypes.BLOB), new ArrayList<>(List.of(ByteBuffer.wrap(BYTES)))).one(), NestedBlobsBean.class);
        @SuppressWarnings("rawtypes")
        final CassandraExecutor.UDTCodec<Map> mapCodec = CassandraExecutor.UDTCodec.create(fieldType(DataTypes.BLOB), Map.class);
        final CassandraExecutor.UDTCodec<UdtTextsBean> udtCodec = CassandraExecutor.UDTCodec.create(fieldType(DataTypes.BLOB), UdtTextsBean.class);

        final Object[][] listBlobRow = { { ByteBuffer.wrap(new byte[] { 1, 2 }) } };
        assertEquals(List.of("AQI="),
                CassandraExecutor.extractData(rows(new String[] { "items" }, DataTypes.BLOB, listBlobRow), StringListBean.class).getColumn("items").get(0));
        assertEquals(List.of("AQI="),
                CassandraExecutor.toEntity(rows(new String[] { "items" }, DataTypes.BLOB, listBlobRow).one(), StringListBean.class).getItems());

        assertAll(() -> assertEquals(1, c.bytes.size()), () -> assertArrayEquals(BYTES, c.bytes.get(0)), () -> assertEquals(List.of(BASE64), c.texts),
                () -> assertEquals(Set.of(BASE64), c.textSet), () -> assertEquals(List.of(ByteBuffer.wrap(BYTES)), c.buffers),
                () -> assertEquals(List.of(BASE64), holder.inner.texts), () -> assertArrayEquals(BYTES, nested.v.get(0).get(0)),
                () -> assertEquals(List.of(BASE64), udtCodec.decode(mapCodec.encode(Map.of("v", BYTES), ProtocolVersion.V4), ProtocolVersion.V4).v),
                () -> assertBlobRejected(() -> CassandraExecutor.toEntity(rows(DataTypes.BLOB, ByteBuffer.wrap(BYTES)).one(), BlobLongsBean.class),
                        "List<Long>"));

        // Optional-like properties round-trip insert -> read back.
        final String[] optNames = { "id", "data", "bytes", "holder", "text" };
        final Object[] bound;
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, optNames, DataTypes.INT, DataTypes.BLOB, DataTypes.BLOB, DataTypes.BLOB,
                DataTypes.BLOB)) {
            final OptionalBlobsRoundTrip entity = new OptionalBlobsRoundTrip();
            entity.setId(1);
            entity.setData(Optional.of(ByteBuffer.wrap(BYTES)));
            entity.setBytes(Nullable.of(BYTES));
            entity.setHolder(Holder.of(ByteBuffer.wrap(BYTES)));
            entity.setText(com.landawn.abacus.util.u.Optional.of(BASE64));
            fixture.executor.insert(entity);
            bound = fixture.binds.get(0);
        }

        final OptionalBlobsRoundTrip read = CassandraExecutor.toEntity(rows(optNames, DataTypes.BLOB, new Object[][] { bound }).one(),
                OptionalBlobsRoundTrip.class);
        final OptionalBlobsRoundTrip nulls = CassandraExecutor.toEntity(rows(optNames, DataTypes.BLOB, new Object[][] { { 1, null, null, null, null } }).one(),
                OptionalBlobsRoundTrip.class);

        assertAll(() -> assertEquals(1, bound[0]), () -> assertBuffer(BYTES, bound[1]), () -> assertBuffer(BYTES, bound[2]),
                () -> assertBuffer(BYTES, bound[3]), () -> assertBuffer(BYTES, bound[4]), () -> assertBuffer(BYTES, read.getData().get()),
                () -> assertArrayEquals(BYTES, read.getBytes().get()), () -> assertBuffer(BYTES, read.getHolder().value()),
                () -> assertEquals(com.landawn.abacus.util.u.Optional.of(BASE64), read.getText()), () -> assertEquals(Optional.empty(), nulls.getData()),
                () -> assertEquals(Nullable.empty(), nulls.getBytes()), () -> assertNull(nulls.getHolder().value()),
                () -> assertEquals(com.landawn.abacus.util.u.Optional.empty(), nulls.getText()));
    }

    @Test
    void everyReadPathWrapsBlobConvertedToDeclaredElementTypeIncludingGenericSuperclass() {
        final ByteBuffer buffer = ByteBuffer.wrap(BYTES);
        @SuppressWarnings("rawtypes")
        final CassandraExecutor.UDTCodec<Map> mapCodec = CassandraExecutor.UDTCodec.create(fieldType(DataTypes.BLOB), Map.class);
        final CassandraExecutor.UDTCodec<UdtOptionalBytesBean> udtCodec = CassandraExecutor.UDTCodec.create(fieldType(DataTypes.BLOB),
                UdtOptionalBytesBean.class);
        final List<Executable> checks = new ArrayList<>();

        checks.add(
                () -> assertBuffer(BYTES, CassandraExecutor.toEntity(rows(new String[] { "nested.data" }, DataTypes.BLOB, new Object[][] { { buffer } }).one(),
                        OptionalBlobsHolder.class).nested.getData().get()));
        checks.add(() -> assertArrayEquals(BYTES, udtCodec.decode(mapCodec.encode(Map.of("v", BYTES), ProtocolVersion.V4), ProtocolVersion.V4).v.get()));
        checks.add(() -> {
            final WrapperElementsBean e = CassandraExecutor
                    .toEntity(
                            rows(new String[] { "buffers", "texts" }, DataTypes.listOf(DataTypes.BLOB),
                                    new Object[][] { { new ArrayList<>(List.of(buffer)), new ArrayList<>(List.of(buffer)) } }).one(),
                            WrapperElementsBean.class);
            assertSame(buffer, e.buffers.get(0).get());
            assertEquals(Nullable.of(BASE64), e.texts.get(0));
        });
        checks.add(() -> {
            final NestedWrappersBean n = CassandraExecutor.toEntity(
                    rows(new String[] { "nested", "list", "builder" }, DataTypes.BLOB, new Object[][] { { buffer, buffer, buffer } }).one(),
                    NestedWrappersBean.class);
            assertArrayEquals(BYTES, n.nested.get().get());
            assertArrayEquals(BYTES, n.list.get().get(0));
            assertInstanceOf(StringBuilder.class, n.builder.get());
            assertEquals(BASE64, n.builder.get().toString());
        });
        checks.add(() -> assertEquals(List.of(Optional.of(BASE64)),
                CassandraExecutor.extractData(rows(DataTypes.BLOB, buffer), OptionalTextBean.class).getColumn("v")));
        checks.add(() -> assertSame(buffer, CassandraExecutor.toList(rows(DataTypes.BLOB, buffer), Optional.class).get(0).get()));
        checks.add(() -> assertSame(buffer, CassandraExecutor.toList(rows(DataTypes.BLOB, buffer), com.landawn.abacus.util.u.Optional.class).get(0).get()));
        checks.add(() -> assertSame(buffer, CassandraExecutor.toList(rows(DataTypes.BLOB, buffer), Nullable.class).get(0).get()));
        checks.add(() -> assertSame(buffer, CassandraExecutor.toList(rows(DataTypes.BLOB, buffer), Holder.class).get(0).value()));
        checks.add(() -> {
            try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "v" }, DataTypes.BLOB)) {
                when(fixture.executor.session().execute(any(Statement.class))).thenAnswer(inv -> rows(DataTypes.BLOB, buffer));
                assertSame(buffer, fixture.executor.queryForSingleValue(Optional.class, QUERY).get().get());
            }
        });

        for (final String property : new String[] { "longs", "optionalInt", "optionalLong" }) {
            checks.add(() -> assertBlobRejected(() -> CassandraExecutor
                    .toEntity(rows(new String[] { property }, DataTypes.BLOB, new Object[][] { { buffer } }).one(), RejectedWrapperBean.class), property));
        }
        checks.add(() -> assertBlobRejected(() -> CassandraExecutor.toEntity(
                rows(new String[] { "longList" }, DataTypes.listOf(DataTypes.BLOB), new Object[][] { { new ArrayList<>(List.of(buffer)) } }).one(),
                RejectedWrapperBean.class), "List<Optional<Long>>"));
        checks.add(() -> assertBlobRejected(() -> CassandraExecutor.extractData(rows(DataTypes.BLOB, buffer), OptionalLongBean.class), "Dataset"));
        checks.add(() -> assertBlobRejected(() -> CassandraExecutor.toList(rows(DataTypes.BLOB, buffer), OptionalInt.class), "OptionalInt.class"));

        for (final Class<?> beanClass : new Class<?>[] { GenericTextSub.class, RawGetterBean.class }) {
            checks.add(() -> assertEquals(List.of(Optional.of(BASE64)), CassandraExecutor.extractData(rows(DataTypes.BLOB, buffer), beanClass).getColumn("v"),
                    beanClass.getSimpleName()));
        }
        checks.add(() -> assertBlobRejected(() -> CassandraExecutor.extractData(rows(DataTypes.BLOB, buffer), GenericLongSub.class),
                "Optional<Long> via Base<Long>"));
        checks.add(() -> assertEquals(Optional.of(BASE64), CassandraExecutor.toEntity(rows(DataTypes.BLOB, buffer).one(), GenericTextSub.class).getV()));
        checks.add(() -> assertEquals(List.of(Optional.of(BASE64)),
                CassandraExecutor.extractData(rows(DataTypes.BLOB, buffer), TypedGetterBean.class).getColumn("v")));

        assertAll(checks);
    }

    @Test
    void udtBlobFieldsUseSameBase64RuleAndRejectBufferForTimestampField() {
        final UserDefinedType blobType = fieldType(DataTypes.BLOB);
        @SuppressWarnings("rawtypes")
        final CassandraExecutor.UDTCodec<Map> mapCodec = CassandraExecutor.UDTCodec.create(blobType, Map.class);
        final CassandraExecutor.UDTCodec<Text> textCodec = CassandraExecutor.UDTCodec.create(blobType, Text.class);
        @SuppressWarnings("rawtypes")
        final CassandraExecutor.UDTCodec<Map> tsCodec = CassandraExecutor.UDTCodec.create(fieldType(DataTypes.TIMESTAMP), Map.class);

        assertAll(
                () -> assertEquals(ByteBuffer.wrap(BYTES),
                        mapCodec.decode(mapCodec.encode(Map.of("v", BASE64), ProtocolVersion.V4), ProtocolVersion.V4).get("v")),
                () -> assertEquals(ByteBuffer.wrap(BYTES),
                        mapCodec.decode(textCodec.encode(new Text(BASE64), ProtocolVersion.V4), ProtocolVersion.V4).get("v")),
                () -> {
                    final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                            () -> mapCodec.encode(Map.of("v", "not base64!"), ProtocolVersion.V4));
                    assertTrue(e.getMessage().contains("UDT field 'v' (index 0)") && e.getMessage().contains("not valid base64"), e.getMessage());
                }, () -> assertEquals(BASE64, textCodec.decode(mapCodec.encode(Map.of("v", BYTES), ProtocolVersion.V4), ProtocolVersion.V4).getV()),
                () -> assertEquals(ByteBuffer.wrap(BYTES),
                        mapCodec.decode(mapCodec.encode(Map.of("v", BYTES), ProtocolVersion.V4), ProtocolVersion.V4).get("v")),
                () -> assertThrows(CodecNotFoundException.class, () -> tsCodec.encode(Map.of("v", ByteBuffer.wrap(BYTES)), ProtocolVersion.V4)));
    }

    // ---- helpers and fixtures ----

    private static Object boundValue(final DataType type, final Object value) {
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "v" }, type)) {
            return fixture.bind(UPDATE, value)[0];
        }
    }

    private static Object boundWithKey(final DataType type, final Object value) {
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "v", "id" }, type, DataTypes.INT)) {
            return fixture.bind("UPDATE t SET v = ? WHERE id = ?", value, 1)[0];
        }
    }

    private static String boundBufferBase64(final Object bound) {
        final ByteBuffer buffer = assertInstanceOf(ByteBuffer.class, bound);
        final byte[] bytes = new byte[buffer.remaining()];
        buffer.duplicate().get(bytes);
        return Base64.getEncoder().encodeToString(bytes);
    }

    private static void assertBuffer(final byte[] expected, final Object actual) {
        final ByteBuffer buffer = assertInstanceOf(ByteBuffer.class, actual);
        assertEquals(0, buffer.position());
        final byte[] bytes = new byte[buffer.remaining()];
        buffer.duplicate().get(bytes);
        assertArrayEquals(expected, bytes);
    }

    private static void assertBlobRejected(final Executable executable, final String message) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, executable, message);
        assertTrue(e.getMessage().contains("Cannot convert a blob"), message + ": " + e.getMessage());
    }

    private static UserDefinedType fieldType(final DataType fieldType) {
        final CodecRegistry registry = new DefaultCodecRegistry("blob-udt");
        return new DefaultUserDefinedType(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("value_holder"), false,
                List.of(CqlIdentifier.fromInternal("v")), List.of(fieldType), new AttachmentPoint() {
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

    private static ResultSet rows(final DataType type, final Object... values) {
        return rows(new String[] { "v" }, type, Arrays.stream(values).map(value -> new Object[] { value }).toArray(Object[][]::new));
    }

    private static ResultSet rows(final String[] names, final DataType type, final Object[][] values) {
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);
        when(columns.size()).thenReturn(names.length);
        for (int i = 0; i < names.length; i++) {
            final ColumnDefinition column = mock(ColumnDefinition.class);
            when(columns.get(i)).thenReturn(column);
            when(column.getName()).thenReturn(CqlIdentifier.fromInternal(names[i]));
            when(column.getType()).thenReturn(type);
        }

        final List<Row> rows = Arrays.stream(values).map(rowValues -> {
            final Row row = mock(Row.class);
            when(row.getColumnDefinitions()).thenReturn(columns);
            for (int i = 0; i < rowValues.length; i++) {
                when(row.getObject(i)).thenReturn(rowValues[i]);
            }
            return row;
        }).toList();
        final ListIterator<Row> iterator = rows.listIterator();
        final ResultSet result = mock(ResultSet.class);
        when(result.getColumnDefinitions()).thenReturn(columns);
        when(result.getAvailableWithoutFetching()).thenAnswer(inv -> rows.size() - iterator.nextIndex());
        when(result.iterator()).thenReturn(iterator);
        when(result.one()).thenAnswer(inv -> iterator.hasNext() ? iterator.next() : null);
        return result;
    }

    private static Row bytesRow(final String[] names, final byte[] bytes) {
        final ColumnDefinitions columns = CassandraBindingTestSupport.definitions(names);
        final Row row = mock(Row.class);
        when(row.getColumnDefinitions()).thenReturn(columns);
        for (int i = 0; i < names.length; i++) {
            when(row.getObject(i)).thenReturn(bytes);
        }
        return row;
    }

    private static ResultSet resultSetForRow(final Row row) {
        final ColumnDefinitions defs = row.getColumnDefinitions();
        final ResultSet rs = mock(ResultSet.class);
        when(rs.getColumnDefinitions()).thenReturn(defs);
        when(rs.iterator()).thenAnswer(inv -> List.of(row).iterator());
        when(rs.getAvailableWithoutFetching()).thenReturn(1);
        return rs;
    }

    public static class Text {
        private String v;

        public Text() {
        }

        public Text(final String v) {
            this.v = v;
        }

        public String getV() {
            return v;
        }

        public void setV(final String v) {
            this.v = v;
        }
    }

    public static class TextHolder {
        private Text nested;

        public Text getNested() {
            return nested;
        }

        public void setNested(final Text nested) {
            this.nested = nested;
        }
    }

    public static class ByteArrayEntity {
        private byte[] data;

        public byte[] getData() {
            return data;
        }

        public void setData(final byte[] data) {
            this.data = data;
        }
    }

    public static class BlobTextBean {
        private String s;
        private com.landawn.abacus.util.u.Optional<String> o;
        private List<String> l;
        private byte[] b;
        private ByteBuffer buffer;

        public String getS() {
            return s;
        }

        public void setS(final String s) {
            this.s = s;
        }

        public com.landawn.abacus.util.u.Optional<String> getO() {
            return o;
        }

        public void setO(final com.landawn.abacus.util.u.Optional<String> o) {
            this.o = o;
        }

        public List<String> getL() {
            return l;
        }

        public void setL(final List<String> l) {
            this.l = l;
        }

        public byte[] getB() {
            return b;
        }

        public void setB(final byte[] b) {
            this.b = b;
        }

        public ByteBuffer getBuffer() {
            return buffer;
        }

        public void setBuffer(final ByteBuffer buffer) {
            this.buffer = buffer;
        }
    }

    public static class StringListBean {
        private List<String> items;

        public List<String> getItems() {
            return items;
        }

        public void setItems(final List<String> items) {
            this.items = items;
        }
    }

    public static class LongFieldBean {
        public Long v = 99L;
    }

    public static class IntFieldBean {
        public int v = 99;
    }

    public static class UuidFieldBean {
        public UUID v = UUID.randomUUID();
    }

    public static class CharSeqFieldBean {
        public CharSequence v;
    }

    public static class LongFieldHolder {
        public LongFieldBean nested = new LongFieldBean();
    }

    public static class LongPropBean {
        private Long v;

        public Long getV() {
            return v;
        }

        public void setV(final Long v) {
            this.v = v;
        }
    }

    public static class TypedBoxBean {
        public BlobFixtures.TypedBox v;
    }

    public static class TypedBoxesBean {
        public List<BlobFixtures.TypedBox> v;
    }

    public static class TextBoxBean {
        public BlobFixtures.TextBox v;
    }

    public static class BlobCollectionsBean {
        public List<byte[]> bytes;
        public List<String> texts;
        public Set<String> textSet;
        public List<ByteBuffer> buffers;
    }

    public static class BlobCollectionsHolder {
        public BlobCollectionsBean inner = new BlobCollectionsBean();
    }

    public static class NestedBlobsBean {
        public List<List<byte[]>> v;
    }

    public static class BlobLongsBean {
        public List<Long> v;
    }

    public static class UdtTextsBean {
        public List<String> v;
    }

    public static class TextBlobsEntity {
        private int id;
        private StringBuilder builder;
        private StringBuffer buffer;

        public int getId() {
            return id;
        }

        public void setId(final int id) {
            this.id = id;
        }

        public StringBuilder getBuilder() {
            return builder;
        }

        public void setBuilder(final StringBuilder builder) {
            this.builder = builder;
        }

        public StringBuffer getBuffer() {
            return buffer;
        }

        public void setBuffer(final StringBuffer buffer) {
            this.buffer = buffer;
        }
    }

    public static class BuilderFieldBean {
        private StringBuilder v;

        public StringBuilder getV() {
            return v;
        }

        public void setV(final StringBuilder v) {
            this.v = v;
        }
    }

    public static class OptionalBlobsEntity {
        private int id;
        private Optional<ByteBuffer> data = Optional.empty();
        private Nullable<byte[]> bytes = Nullable.empty();

        public int getId() {
            return id;
        }

        public void setId(final int id) {
            this.id = id;
        }

        public Optional<ByteBuffer> getData() {
            return data;
        }

        public void setData(final Optional<ByteBuffer> data) {
            this.data = data;
        }

        public Nullable<byte[]> getBytes() {
            return bytes;
        }

        public void setBytes(final Nullable<byte[]> bytes) {
            this.bytes = bytes;
        }
    }

    public static class OptionalBlobsRoundTrip {
        private int id;
        private Optional<ByteBuffer> data = Optional.empty();
        private Nullable<byte[]> bytes = Nullable.empty();
        private Holder<ByteBuffer> holder = Holder.of(null);
        private com.landawn.abacus.util.u.Optional<String> text = com.landawn.abacus.util.u.Optional.empty();

        public int getId() {
            return id;
        }

        public void setId(final int id) {
            this.id = id;
        }

        public Optional<ByteBuffer> getData() {
            return data;
        }

        public void setData(final Optional<ByteBuffer> data) {
            this.data = data;
        }

        public Nullable<byte[]> getBytes() {
            return bytes;
        }

        public void setBytes(final Nullable<byte[]> bytes) {
            this.bytes = bytes;
        }

        public Holder<ByteBuffer> getHolder() {
            return holder;
        }

        public void setHolder(final Holder<ByteBuffer> holder) {
            this.holder = holder;
        }

        public com.landawn.abacus.util.u.Optional<String> getText() {
            return text;
        }

        public void setText(final com.landawn.abacus.util.u.Optional<String> text) {
            this.text = text;
        }
    }

    public static class OptionalBlobsHolder {
        public OptionalBlobsRoundTrip nested = new OptionalBlobsRoundTrip();
    }

    public static class UdtOptionalBytesBean {
        public Optional<byte[]> v;
    }

    public static class WrapperElementsBean {
        public List<Optional<ByteBuffer>> buffers;
        public List<Nullable<String>> texts;
    }

    public static class NestedWrappersBean {
        public Optional<Optional<byte[]>> nested;
        public Optional<List<byte[]>> list;
        public Optional<StringBuilder> builder;
    }

    public static class OptionalTextBean {
        private Optional<String> v;

        public Optional<String> getV() {
            return v;
        }

        public void setV(final Optional<String> v) {
            this.v = v;
        }
    }

    public static class OptionalLongBean {
        private Optional<Long> v;

        public Optional<Long> getV() {
            return v;
        }

        public void setV(final Optional<Long> v) {
            this.v = v;
        }
    }

    public static class RejectedWrapperBean {
        public Optional<Long> longs;
        public OptionalInt optionalInt;
        public com.landawn.abacus.util.u.OptionalLong optionalLong;
        public List<Optional<Long>> longList;
    }

    public static class BuildersBean {
        public StringBuilder builder;
        public StringBuffer buffer;
    }

    public static class GenericWrapperBase<T> {
        private Optional<T> v;

        public Optional<T> getV() {
            return v;
        }

        public void setV(final Optional<T> v) {
            this.v = v;
        }
    }

    public static class GenericTextSub extends GenericWrapperBase<String> {
    }

    public static class GenericLongSub extends GenericWrapperBase<Long> {
    }

    public static class RawGetterBean {
        private Optional<String> v;

        @SuppressWarnings("rawtypes")
        public Optional getV() {
            return v;
        }

        public void setV(final Optional<String> v) {
            this.v = v;
        }
    }

    public static class TypedGetterBean {
        private Optional<String> v;

        @Type("String")
        public Optional<String> getV() {
            return v;
        }

        public void setV(final Optional<String> v) {
            this.v = v;
        }
    }
}
