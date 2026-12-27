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
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.SequencedCollection;
import java.util.SequencedSet;
import java.util.Set;
import java.util.SortedMap;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.data.CqlDuration;
import com.datastax.oss.driver.api.core.data.CqlVector;
import com.datastax.oss.driver.api.core.data.TupleValue;
import com.datastax.oss.driver.api.core.data.UdtValue;
import com.datastax.oss.driver.api.core.detach.AttachmentPoint;
import com.datastax.oss.driver.api.core.type.DataType;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.UserDefinedType;
import com.datastax.oss.driver.api.core.type.codec.ExtraTypeCodecs;
import com.datastax.oss.driver.api.core.type.codec.TypeCodec;
import com.datastax.oss.driver.api.core.type.codec.TypeCodecs;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.internal.core.cql.DefaultColumnDefinition;
import com.datastax.oss.driver.internal.core.cql.DefaultColumnDefinitions;
import com.datastax.oss.driver.internal.core.cql.DefaultRow;
import com.datastax.oss.driver.internal.core.type.DefaultUserDefinedType;
import com.datastax.oss.driver.internal.core.type.UserDefinedTypeBuilder;
import com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry;
import com.datastax.oss.protocol.internal.ProtocolConstants;
import com.datastax.oss.protocol.internal.response.result.ColumnSpec;
import com.datastax.oss.protocol.internal.response.result.RawType;
import com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.Fixture;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.da.ValueWrappers;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.u.Nullable;
import com.landawn.abacus.util.u.Optional;

class CassandraContainerMappingTest {

    private static final byte[] BYTES = { 1, 2, 3 };
    private static final String BASE64 = "AQID";
    private static final byte[] AB = { 0x41, 0x42 };
    private static final Instant INSTANT = Instant.parse("2020-01-02T03:04:05.678Z");
    private static final Instant T1 = Instant.parse("2024-01-02T03:04:05Z");
    private static final Instant T2 = Instant.parse("2025-06-07T08:09:10Z");

    // ---- collection, set, map, and wrapper element conversion ----

    @Test
    void extractDataAndToEntityConvertContainersArraysAndWrappers() throws Exception {
        final Instant instant = Instant.parse("2025-05-01T10:15:30Z");
        final LocalDateTime expectedLdt = LocalDateTime.ofInstant(instant, ZoneId.systemDefault());
        final InetAddress expectedInet = InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 });

        final String[] names = { "longList", "longMap", "longArray", "createdAt", "host", "holderList" };
        final DataType[] types = { DataTypes.listOf(DataTypes.INT), DataTypes.mapOf(DataTypes.TEXT, DataTypes.INT), DataTypes.listOf(DataTypes.INT),
                DataTypes.TIMESTAMP, DataTypes.INET, DataTypes.listOf(DataTypes.INT) };
        final Object[] rowValues = { List.of(10, 20), Map.of("k", 30), List.of(40, 50), instant, expectedInet, List.of(60) };

        final Dataset dataset = CassandraExecutor.extractData(result(typedRow(names, types, rowValues)), RichTargetBean.class);
        assertEquals(List.of(10L, 20L), dataset.getColumn("longList").get(0));
        assertInstanceOf(Long.class, ((List<?>) dataset.getColumn("longList").get(0)).get(0));
        assertEquals(Map.of("k", 30L), dataset.getColumn("longMap").get(0));
        assertArrayEquals(new Long[] { 40L, 50L }, (Long[]) dataset.getColumn("longArray").get(0));
        assertEquals(java.util.Optional.of(expectedLdt), dataset.getColumn("createdAt").get(0));
        assertEquals(Nullable.of("127.0.0.1"), dataset.getColumn("host").get(0));
        assertEquals(Holder.of(List.of(60L)), dataset.getColumn("holderList").get(0));

        final RichTargetBean entity = CassandraExecutor.toEntity(typedRow(names, types, rowValues), RichTargetBean.class);
        assertEquals(List.of(10L, 20L), entity.getLongList());
        assertEquals(Map.of("k", 30L), entity.getLongMap());
        assertArrayEquals(new Long[] { 40L, 50L }, entity.getLongArray());
        assertEquals(java.util.Optional.of(expectedLdt), entity.getCreatedAt());
        assertEquals(Nullable.of("127.0.0.1"), entity.getHost());
        assertEquals(List.of(60L), entity.getHolderList().value());
    }

    @Test
    void containerColumnsConvertElementsToDeclaredTypes() {
        final Map<String, Object> mapCell = new LinkedHashMap<>();
        mapCell.put("a", 1L);
        mapCell.put("b", 2);

        final UdtValue udtCell = mock(UdtValue.class);
        final Row row = typedRow(new String[] { "longs", "ints", "raw", "rawBlob", "hosts", "counts", "raw2", "maps", "rawUdts" },
                new DataType[] { DataTypes.listOf(DataTypes.BIGINT), DataTypes.listOf(DataTypes.INT), DataTypes.listOf(DataTypes.INT), DataTypes.BLOB,
                        DataTypes.setOf(DataTypes.INT), DataTypes.mapOf(DataTypes.TEXT, DataTypes.BIGINT), DataTypes.mapOf(DataTypes.TEXT, DataTypes.TEXT),
                        DataTypes.listOf(DataTypes.mapOf(DataTypes.TEXT, DataTypes.BIGINT)), DataTypes.listOf(DataTypes.TEXT) },
                Arrays.asList(1L, 2), Arrays.asList(1, null), Arrays.asList(1, 2), ByteBuffer.wrap(BYTES), new LinkedHashSet<>(Arrays.asList(1, 2)), mapCell,
                new LinkedHashMap<>(Map.of("a", "x")), Arrays.asList(new LinkedHashMap<>(Map.of("a", 1L))), Arrays.asList(udtCell));

        final ContainerBean bean = CassandraExecutor.toEntity(row, ContainerBean.class);

        assertAll(() -> assertEquals(Arrays.asList(1L, 2L), bean.longs), () -> assertEquals(Arrays.asList(1, null), bean.ints),
                () -> assertEquals(Arrays.asList(1, 2), bean.raw), () -> assertEquals(Arrays.asList(ByteBuffer.wrap(BYTES)), bean.rawBlob),
                () -> assertEquals(new LinkedHashSet<>(Arrays.asList("1", "2")), bean.hosts), () -> assertEquals(1L, bean.counts.get("a")),
                () -> assertEquals(2L, bean.counts.get("b")), () -> assertEquals(Map.of("a", "x"), bean.raw2),
                () -> assertEquals(new TreeMap<>(Map.of("a", 1L)), bean.maps.get(0)), () -> assertInstanceOf(TreeMap.class, bean.maps.get(0)),
                () -> assertSame(udtCell, bean.rawUdts.get(0)));
    }

    @Test
    void collectionColumnElementsAreConvertedToDeclaredElementType() throws UnknownHostException {
        final InetAddress local = InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 });
        final InetAddress other = InetAddress.getByAddress(new byte[] { 10, 0, 0, 2 });
        final Instant first = Instant.parse("2020-01-02T03:04:05Z");
        final Instant second = Instant.parse("2021-06-07T08:09:10.123Z");
        final RawType blob = RawType.PRIMITIVES.get(ProtocolConstants.DataType.BLOB);
        final RawType inet = RawType.PRIMITIVES.get(ProtocolConstants.DataType.INET);
        final RawType timestamp = RawType.PRIMITIVES.get(ProtocolConstants.DataType.TIMESTAMP);
        final ProtocolVersion v = ProtocolVersion.DEFAULT;
        final ByteBuffer blobs = TypeCodecs.listOf(TypeCodecs.BLOB).encode(List.of(ByteBuffer.wrap(BYTES)), v);
        final ByteBuffer hosts = TypeCodecs.setOf(TypeCodecs.INET).encode(new LinkedHashSet<>(List.of(local, other)), v);
        final ByteBuffer stamps = TypeCodecs.listOf(TypeCodecs.TIMESTAMP).encode(List.of(first, second), v);
        final Map<String, InetAddress> hostMap = new LinkedHashMap<>();
        hostMap.put("a", local);
        hostMap.put("b", other);

        final Containers c = CassandraExecutor.toEntity(containerRow(
                new String[] { "blobs", "blobText", "blobArray", "stamps", "hosts", "sortedHosts", "hostArray", "hostMap", "longs", "nestedStamps" },
                new RawType[] { new RawType.RawList(blob), new RawType.RawList(blob), new RawType.RawList(blob), new RawType.RawList(timestamp),
                        new RawType.RawSet(inet), new RawType.RawSet(inet), new RawType.RawSet(inet),
                        new RawType.RawMap(RawType.PRIMITIVES.get(ProtocolConstants.DataType.VARCHAR), inet),
                        new RawType.RawList(RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT)), new RawType.RawList(new RawType.RawList(timestamp)) },
                blobs, blobs.duplicate(), blobs.duplicate(), stamps, hosts, hosts.duplicate(), hosts.duplicate(),
                TypeCodecs.mapOf(TypeCodecs.TEXT, TypeCodecs.INET).encode(hostMap, v), TypeCodecs.listOf(TypeCodecs.INT).encode(List.of(1, 2), v),
                TypeCodecs.listOf(TypeCodecs.listOf(TypeCodecs.TIMESTAMP)).encode(List.of(List.of(first), List.of(second)), v)), Containers.class);
        final LocalDateTime firstLocal = LocalDateTime.ofInstant(first, ZoneId.systemDefault());
        final LocalDateTime secondLocal = LocalDateTime.ofInstant(second, ZoneId.systemDefault());

        assertAll(() -> {
            assertEquals(1, c.blobs.size());
            assertArrayEquals(BYTES, assertInstanceOf(byte[].class, c.blobs.get(0)));
        }, () -> assertEquals(List.of(BASE64), c.blobText), () -> {
            assertEquals(1, c.blobArray.length);
            assertArrayEquals(BYTES, c.blobArray[0]);
        }, () -> assertEquals(List.of(firstLocal, secondLocal), c.stamps), () -> assertEquals(List.of("127.0.0.1", "10.0.0.2"), new ArrayList<>(c.hosts)),
                () -> assertInstanceOf(LinkedHashSet.class, c.hosts), () -> assertEquals(new TreeSet<>(List.of("127.0.0.1", "10.0.0.2")), c.sortedHosts),
                () -> assertInstanceOf(TreeSet.class, c.sortedHosts), () -> assertArrayEquals(new String[] { "127.0.0.1", "10.0.0.2" }, c.hostArray),
                () -> assertEquals(List.of("a", "b"), new ArrayList<>(c.hostMap.keySet())),
                () -> assertEquals(List.of("127.0.0.1", "10.0.0.2"), new ArrayList<>(c.hostMap.values())), () -> assertEquals(List.of(1L, 2L), c.longs),
                () -> assertEquals(List.of(List.of(firstLocal), List.of(secondLocal)), c.nestedStamps));
    }

    @Test
    @SuppressWarnings("rawtypes")
    void nestedPathAndUdtBeanContainerPropertiesConvertTheirElements() throws UnknownHostException {
        final InetAddress local = InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 });
        final ContainerHolder holder = CassandraExecutor.toEntity(
                containerRow(new String[] { "inner.hosts" }, new RawType[] { new RawType.RawSet(RawType.PRIMITIVES.get(ProtocolConstants.DataType.INET)) },
                        TypeCodecs.setOf(TypeCodecs.INET).encode(Set.of(local), ProtocolVersion.DEFAULT)),
                ContainerHolder.class);

        final UserDefinedType listType = fieldType(DataTypes.listOf(DataTypes.BLOB));
        final CassandraExecutor.UDTCodec<Map> mapCodec = CassandraExecutor.UDTCodec.create(listType, Map.class);
        final CassandraExecutor.UDTCodec<BlobList> beanCodec = CassandraExecutor.UDTCodec.create(listType, BlobList.class);
        final BlobList decoded = beanCodec.decode(mapCodec.encode(Map.of("v", List.of(ByteBuffer.wrap(BYTES))), ProtocolVersion.V4), ProtocolVersion.V4);

        assertAll(() -> assertEquals(Set.of("127.0.0.1"), holder.inner.hosts), () -> {
            assertEquals(1, decoded.v.size());
            assertArrayEquals(BYTES, assertInstanceOf(byte[].class, decoded.v.get(0)));
        });
    }

    @Test
    void containersWhoseElementsFitAreSetUnchangedAndInvalidElementFailsRow() {
        final List<Object> buffers = new ArrayList<>(List.of(ByteBuffer.wrap(BYTES)));
        final List<Object> instants = new ArrayList<>(List.of(Instant.EPOCH));
        final List<Object> texts = new ArrayList<>(List.of("a"));
        final List<Object> udts = new ArrayList<>(List.of(fieldType(DataTypes.TEXT).newValue("x")));
        final Fits fits = CassandraExecutor.toEntity(
                row(new String[] { "buffers", "instants", "raw", "objects", "texts", "udts" }, buffers, instants, buffers, instants, texts, udts), Fits.class);

        assertAll(() -> assertSame(buffers, fits.buffers), () -> assertSame(instants, fits.instants), () -> assertSame(buffers, fits.raw),
                () -> assertSame(instants, fits.objects), () -> assertSame(texts, fits.texts),
                () -> assertEquals(List.of("x"), fits.udts.stream().map(TextBean::getV).toList()));

        final RuntimeException topLevel = assertThrows(RuntimeException.class,
                () -> CassandraExecutor.toEntity(row(new String[] { "number" }, "abc"), NumberHolder.class));
        final RuntimeException element = assertThrows(RuntimeException.class,
                () -> CassandraExecutor.toEntity(row(new String[] { "numbers" }, new ArrayList<>(List.of("abc"))), NumberHolder.class));
        assertEquals(topLevel.getClass(), element.getClass());
    }

    @Test
    void comparableListFromCustomCodecStillConvertsItsElements() {
        final ComparableList<Integer> source = new ComparableList<>();
        source.add(3);
        final ComparableListRow mapped = CassandraExecutor.toEntity(typedRow(new String[] { "v" }, new DataType[] { DataTypes.listOf(DataTypes.INT) }, source),
                ComparableListRow.class);
        assertEquals(Long.valueOf(3), mapped.v.getFirst());
        assertEquals(Integer.valueOf(3), source.getFirst());
    }

    @Test
    void scalarElementsForNestedAndParameterizedElementTypesKeepDeclaredTypeArguments() {
        final RawType intType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT);
        final RawType bigintType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.BIGINT);
        final ProtocolVersion v = ProtocolVersion.DEFAULT;
        final Map<String, Integer> counts = new LinkedHashMap<>();
        counts.put("b", 2);
        counts.put("a", 1);

        final NestedElements n = CassandraExecutor.toEntity(containerRow(new String[] { "longLists", "textLists", "longListMap" },
                new RawType[] { new RawType.RawSet(intType), new RawType.RawSet(bigintType),
                        new RawType.RawMap(RawType.PRIMITIVES.get(ProtocolConstants.DataType.VARCHAR), intType) },
                TypeCodecs.setOf(TypeCodecs.INT).encode(new LinkedHashSet<>(List.of(3, 1)), v),
                TypeCodecs.setOf(TypeCodecs.BIGINT).encode(new LinkedHashSet<>(List.of(3L, 1L)), v),
                TypeCodecs.mapOf(TypeCodecs.TEXT, TypeCodecs.INT).encode(counts, v)), NestedElements.class);

        final Map<String, Integer> optMap = new LinkedHashMap<>();
        optMap.put("a", 7);
        final OptionalElements e = CassandraExecutor.toEntity(row(new String[] { "list", "map", "single" }, new ArrayList<>(List.of(7)), optMap, 7),
                OptionalElements.class);

        assertAll(() -> assertEquals(List.of(List.of(3L), List.of(1L)), n.longLists), () -> assertInstanceOf(Long.class, n.longLists.get(0).get(0)),
                () -> assertEquals(List.of(List.of("3"), List.of("1")), n.textLists), () -> assertInstanceOf(String.class, n.textLists.get(0).get(0)),
                () -> assertEquals(List.of("b", "a"), new ArrayList<>(n.longListMap.keySet())),
                () -> assertEquals(List.of(List.of(2L), List.of(1L)), new ArrayList<>(n.longListMap.values())),
                () -> assertInstanceOf(Long.class, n.longListMap.get("b").get(0)), () -> assertEquals(java.util.Optional.of(7L), e.list.get(0)),
                () -> assertInstanceOf(Long.class, e.list.get(0).get()), () -> assertEquals(java.util.Optional.of(7L), e.map.get("a")),
                () -> assertInstanceOf(Long.class, e.map.get("a").get()), () -> assertEquals(java.util.Optional.of(7L), e.single));
    }

    @Test
    void unorderedContainerCannotReplaceAlreadyConvertedPrefix() {
        final String[] names = { "ids", "labels" };
        final Converted expected = new Converted(Set.of(1L, 2L), Map.of(1L, "a", 2L, "b"));
        assertEquals(expected, CassandraExecutor.toEntity(row(names, new AlternatingSet<>(1L, "2"), new AlternatingMap()), Converted.class));
        assertEquals(expected, com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toEntity(v3Row(names, new AlternatingSet<>(1L, "2"), new AlternatingMap()),
                Converted.class));
    }

    // ---- array targets, codec-supplied arrays, and single-element promotions ----

    @Test
    void blobListsUseRemainingBytesOfEachBufferForArrayTargets() {
        final ByteBuffer slice = ByteBuffer.wrap(new byte[] { 0, 65, 66, 0 }, 1, 2).asReadOnlyBuffer();
        final Row r = typedRow(new String[] { "blobs" }, new DataType[] { DataTypes.listOf(DataTypes.BLOB) }, List.of(slice, ByteBuffer.allocate(0)));

        assertArrayEquals(new byte[][] { { 65, 66 }, {} }, CassandraExecutor.toList(result(r), byte[][][].class).getFirst()[0]);
        assertArrayEquals(new String[] { "QUI=", "" }, CassandraExecutor.toList(result(r), String[][].class).getFirst()[0]);

        when(r.getObject(0)).thenReturn(new ByteBuffer[] { slice });
        assertArrayEquals(new String[] { "QUI=" }, CassandraExecutor.toList(result(r), String[][].class).getFirst()[0]);
        assertEquals(1, slice.position());
        assertEquals(3, slice.limit());
    }

    @Test
    void blobElementsAreRejectedForPrimitiveArraysInsteadOfBecomingZeros() {
        final ByteBuffer one = ByteBuffer.wrap(new byte[] { 65 });
        final ByteBuffer two = ByteBuffer.wrap(new byte[] { 66, 67 });

        for (final Object blobs : List.of(List.of(one, two), new LinkedHashSet<>(List.of(one, two)), new ByteBuffer[] { one, two })) {
            for (final String name : List.of("ints", "longs", "bytes", "wrapped")) {
                final Row v4 = row(new String[] { name }, blobs);
                final com.datastax.driver.core.Row v3 = v3Row(new String[] { name }, blobs);
                assertBlobRejected(() -> CassandraExecutor.toEntity(v4, PrimitiveArrays.class));
                assertBlobRejected(() -> CassandraExecutor.extractData(result(v4), PrimitiveArrays.class));
                assertBlobRejected(() -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toEntity(v3, PrimitiveArrays.class));
                assertBlobRejected(() -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.extractData(v3Result(v3), PrimitiveArrays.class));
                assertBlobRejected(() -> CassandraExecutor.toList(result(v4), int[][].class));
                assertBlobRejected(() -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(v3Result(v3), byte[][].class));
            }
        }

        final Row vector = row(new String[] { "ints" }, CqlVector.newInstance(one, two));
        assertBlobRejected(() -> CassandraExecutor.toEntity(vector, PrimitiveArrays.class));
        assertBlobRejected(() -> CassandraExecutor.extractData(result(vector), PrimitiveArrays.class));
        assertBlobRejected(() -> CassandraExecutor.toList(result(vector), int[][].class));

        // Numbers still fill a primitive array, and a single blob is still the content of a byte[].
        for (final PrimitiveArrays arrays : mapBothDrivers(PrimitiveArrays.class, new String[] { "ints", "longs", "bytes" }, List.of(1, 2), Set.of(3), two)) {
            assertArrayEquals(new int[] { 1, 2 }, arrays.ints());
            assertArrayEquals(new long[] { 3 }, arrays.longs());
            assertArrayEquals(new byte[] { 66, 67 }, arrays.bytes());
        }
    }

    @Test
    void singleValueOfAnArrayRowComponentIsConvertedLikeAPropertyOfThatArray() throws UnknownHostException {
        final LocalDate day = LocalDate.of(2020, 1, 2);
        final InetAddress host = InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 });
        final LocalDateTime[] dateTimes = { LocalDateTime.ofInstant(INSTANT, ZoneId.systemDefault()) };

        assertArrayEquals(new String[] { "127.0.0.1" }, CassandraExecutor.toList(result(row(new String[] { "c" }, host)), String[][].class).getFirst()[0]);
        assertArrayEquals(dateTimes, CassandraExecutor.toList(result(row(new String[] { "c" }, INSTANT)), LocalDateTime[][].class).getFirst()[0]);
        assertArrayEquals(new LocalDateTime[] { day.atStartOfDay() },
                CassandraExecutor.toList(result(row(new String[] { "c" }, day)), LocalDateTime[][].class).getFirst()[0]);
        assertArrayEquals(new UUID[][] { { new UUID(1, 2) } },
                CassandraExecutor.toList(result(row(new String[] { "c" }, new UUID(1, 2))), UUID[][][].class).getFirst()[0]);

        // A codec's byte[] is one blob, not one element per byte.
        final Row blob = row(new String[] { "c" }, (Object) AB);
        assertArrayEquals(new ByteBuffer[] { ByteBuffer.wrap(AB) }, CassandraExecutor.toList(result(blob), ByteBuffer[][].class).getFirst()[0]);
        assertArrayEquals(new String[] { "QUI=" }, CassandraExecutor.toList(result(blob), String[][].class).getFirst()[0]);

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[0])) {
            assertArrayEquals(dateTimes, fixture.executor.readFirstColumn(row(new String[] { "c" }, INSTANT), LocalDateTime[].class));
        }

        // Text and null keep their own rules.
        assertArrayEquals(new Integer[] { 1, 2 }, CassandraExecutor.toList(result(row(new String[] { "c" }, "[1, 2]")), Integer[][].class).getFirst()[0]);
        assertNull(CassandraExecutor.toList(result(row(new String[] { "c" }, (Object) null)), LocalDateTime[][].class).getFirst()[0]);
    }

    @Test
    void codecValueHoldingAllElementsFillsTheArrayOfAnArrayRow() {
        // list<tinyint> decoded to a byte[]: its bytes are the numbers.
        final Object tinyints = decoded(ExtraTypeCodecs.BYTE_LIST_TO_ARRAY, new byte[] { 1, 0 });
        assertArrayRow(new Integer[] { 1, 0 }, tinyints);
        assertArrayRow(new Long[] { 1L, 0L }, tinyints);
        assertArrayRow(new Character[] { 1, 0 }, tinyints);
        assertArrayRow(new Boolean[] { true, false }, tinyints);
        assertArrayRow(new Integer[][] { { 1 }, { 0 } }, tinyints);
        assertArrayRow(new Integer[] { 1, 0 }, java.util.Optional.of(tinyints));

        // list<int> decoded to an Optional<List<Integer>>.
        final TypeCodec<java.util.Optional<List<Integer>>> optionalList = ExtraTypeCodecs.optionalOf(TypeCodecs.listOf(TypeCodecs.INT));
        final Object ints = decoded(optionalList, java.util.Optional.of(List.of(1, 2)));
        assertArrayRow(new Integer[] { 1, 2 }, ints);
        assertArrayRow(new String[] { "1", "2" }, ints);
        assertArrayRow(new Integer[] { 1, 2 }, Nullable.of(List.of(1, 2)));
        assertArrayRow(new Integer[] { 1, 2 }, Holder.of(java.util.Optional.of(new int[] { 1, 2 })));

        // The null column of such a codec is no array, and a component that can hold the wrapper keeps it.
        final Object none = decoded(optionalList, java.util.Optional.empty());
        assertNull(CassandraExecutor.toList(result(row(new String[] { "c" }, none)), Integer[][].class).getFirst()[0]);
        assertNull(com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(v3Result(v3Row(new String[] { "c" }, none)), String[][].class).getFirst()[0]);
        assertArrayRow(new Object[] { ints }, ints);

        // The blobs of a wrapped list keep their bytes.
        final Object blobs = java.util.Optional.of(List.of(ByteBuffer.wrap(AB)));
        assertArrayRow(new ByteBuffer[] { ByteBuffer.wrap(AB) }, blobs);
        assertArrayRow(new String[] { "QUI=" }, blobs);

        // A wrapped scalar is the one element.
        assertArrayRow(new Boolean[] { true }, java.util.Optional.of(true));
        assertArrayRow(new String[] { "7" }, java.util.Optional.of(7));
    }

    @Test
    void wrappedBlobsAreReadLikeBareBlobs() {
        final String[] names = { "buffers", "bytes", "texts", "array", "text", "optionals", "nullables", "labels", "map" };

        for (final Object wrapped : List.of(java.util.Optional.of(ByteBuffer.wrap(AB)), Optional.of(ByteBuffer.wrap(AB)), Nullable.of(ByteBuffer.wrap(AB)),
                Holder.of(ByteBuffer.wrap(AB)), java.util.Optional.of(Holder.of(ByteBuffer.wrap(AB))), java.util.Optional.of(AB),
                decoded(ExtraTypeCodecs.optionalOf(ExtraTypeCodecs.BLOB_TO_ARRAY), java.util.Optional.of(AB)))) {
            final List<Object> blobs = List.of(wrapped);

            for (final WrappedBlobs row : mapBothDrivers(WrappedBlobs.class, names, blobs, blobs, blobs, blobs, blobs, blobs, blobs, blobs,
                    Map.of("k", wrapped))) {
                assertEquals(List.of(ByteBuffer.wrap(AB)), row.buffers());
                assertEquals(1, row.bytes().size());
                assertArrayEquals(AB, row.bytes().getFirst());
                assertEquals(Set.of("QUI="), row.texts());
                assertArrayEquals(new String[] { "QUI=" }, row.array());
                assertEquals("[\"QUI=\"]", row.text());
                assertEquals(List.of(java.util.Optional.of(ByteBuffer.wrap(AB))), row.optionals());
                assertEquals(List.of(Nullable.of("QUI=")), row.nullables());
                assertEquals(List.of(java.util.Optional.of("QUI=")), row.labels());
                assertEquals(Map.of("k", ByteBuffer.wrap(AB)), row.map());
            }

            // The whole column wrapped, alone and as a map of blobs.
            for (final PrimitiveArrays row : mapBothDrivers(PrimitiveArrays.class, new String[] { "bytes" }, wrapped)) {
                assertArrayEquals(AB, row.bytes());
            }
            for (final WrappedBlobs row : mapBothDrivers(WrappedBlobs.class, new String[] { "text", "optional", "map" }, wrapped, wrapped,
                    java.util.Optional.of(Map.of("k", wrapped)))) {
                assertEquals("QUI=", row.text());
                assertEquals(java.util.Optional.of("QUI="), row.optional());
                assertEquals(Map.of("k", ByteBuffer.wrap(AB)), row.map());
            }

            assertArrayRow(new ByteBuffer[] { ByteBuffer.wrap(AB) }, blobs);
            assertArrayRow(new String[] { "QUI=" }, blobs);
            // A wrapped blob is the one element of an array, as a bare blob is.
            assertArrayRow(new ByteBuffer[] { ByteBuffer.wrap(AB) }, wrapped);
            assertArrayRow(new String[] { "QUI=" }, wrapped);
            assertArrayRow(new byte[][] { AB }, wrapped);
            for (final WrappedBlobs row : mapBothDrivers(WrappedBlobs.class, new String[] { "buffers", "array" }, wrapped, wrapped)) {
                assertEquals(List.of(ByteBuffer.wrap(AB)), row.buffers());
                assertArrayEquals(new String[] { "QUI=" }, row.array());
            }

            // A number has no blob form.
            if (ValueWrappers.unwrap(wrapped) instanceof byte[]) {
                assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(row(new String[] { "ints" }, blobs), PrimitiveArrays.class));
                continue;
            }
            for (final String name : List.of("ints", "longs", "bytes", "wrapped")) {
                final Row v4 = row(new String[] { name }, blobs);
                final com.datastax.driver.core.Row v3 = v3Row(new String[] { name }, blobs);
                assertBlobRejected(() -> CassandraExecutor.toEntity(v4, PrimitiveArrays.class));
                assertBlobRejected(() -> CassandraExecutor.extractData(result(v4), PrimitiveArrays.class));
                assertBlobRejected(() -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toEntity(v3, PrimitiveArrays.class));
                assertBlobRejected(() -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.extractData(v3Result(v3), PrimitiveArrays.class));
            }
            assertBlobRejected(() -> CassandraExecutor.toEntity(row(new String[] { "ids" }, blobs), Converted.class));
            assertBlobRejected(() -> CassandraExecutor.toList(result(row(new String[] { "c" }, blobs)), Integer[][].class));
            assertBlobRejected(() -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toEntity(v3Row(new String[] { "ids" }, blobs), Converted.class));
            assertBlobRejected(
                    () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(v3Result(v3Row(new String[] { "c" }, blobs)), Integer[][].class));

            // An undeclared element type keeps the codec's wrapper.
            for (final RawContainers row : mapBothDrivers(RawContainers.class, new String[] { "numbers" }, blobs)) {
                assertEquals(blobs, row.numbers());
            }
            assertArrayRow(new Object[] { wrapped }, blobs);
        }
    }

    @Test
    void aValueWithoutABlobFormIsNamedInTheErrorAndNeverBecomesAnEmptyBuffer() {
        final String[] names = { "c" };
        for (final Object value : List.of(Map.of("a", 1), 'a', 1234, true)) {
            final var failure = assertThrows(IllegalArgumentException.class, () -> CassandraValues.toBlob(value));
            assertTrue(failure.getMessage().endsWith("the value has no blob form"), failure.getMessage());
        }
        final Object text = java.util.Optional.of("QUI=");
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(result(row(names, text)), ByteBuffer[][].class));
        assertThrows(IllegalArgumentException.class,
                () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(v3Result(v3Row(names, text)), ByteBuffer[][].class));
    }

    @Test
    void emptyWrapperInAListOfBlobsIsANullElement() {
        for (final Object empty : List.of(java.util.Optional.empty(), Optional.empty(), Nullable.empty(), Holder.of(null))) {
            for (final WrappedBlobs row : mapBothDrivers(WrappedBlobs.class, new String[] { "buffers", "bytes", "array" }, List.of(empty), List.of(empty),
                    List.of(empty))) {
                assertEquals(Arrays.asList((Object) null), row.buffers());
                assertEquals(Arrays.asList((Object) null), row.bytes());
                assertArrayEquals(new String[] { null }, row.array());
            }
        }
    }

    @Test
    void textReadIntoARawIterableIsTheSameListOnEveryPath() {
        final Map<String, List<?>> expected = Map.of("abc", List.of("abc"), "12", List.of("12"), "a,b", List.of("a,b"), "http://x/y", List.of("http://x/y"), "",
                List.of(""), "[1, 2]", List.of(1, 2));

        expected.forEach((text, values) -> {
            final Row v4 = row(new String[] { "raw" }, text);
            final com.datastax.driver.core.Row v3 = v3Row(new String[] { "raw" }, text);
            assertEquals(values, CassandraExecutor.toEntity(v4, RawIterable.class).raw(), text);
            assertEquals(values, CassandraExecutor.extractData(result(v4), RawIterable.class).getColumn("raw").getFirst(), text);
            assertEquals(values, CassandraExecutor.toList(result(v4), Iterable.class).getFirst(), text);
            assertEquals(values, com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toEntity(v3, RawIterable.class).raw(), text);
            assertEquals(values, com.landawn.abacus.da.cassandra.v3.CassandraExecutor.extractData(v3Result(v3), RawIterable.class).getColumn("raw").getFirst(),
                    text);
            assertEquals(values, com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(v3Result(v3), Iterable.class).getFirst(), text);
        });
    }

    @Test
    void codecSuppliedBlobAndComponentArrayPreserveArrayDimension() {
        for (final byte[] bytes : List.of(new byte[] { 65, 66 }, new byte[0])) {
            final Row r = row(new String[] { "blob" }, (Object) bytes);
            assertArrayEquals(new byte[][] { bytes }, CassandraExecutor.toList(result(r), byte[][][].class).getFirst()[0]);
        }

        final String[] texts = { "1", "2" };
        final Row r = row(new String[] { "a" }, (Object) texts);
        assertArrayEquals(new String[][] { texts }, CassandraExecutor.toList(result(r), String[][][].class).getFirst()[0]);
        assertArrayEquals(new CharSequence[][] { texts }, CassandraExecutor.toList(result(r), CharSequence[][][].class).getFirst()[0]);
        when(r.getObject(0)).thenReturn(new int[] { 1, 2 });
        assertArrayEquals(new int[][] { { 1, 2 } }, CassandraExecutor.toList(result(r), int[][][].class).getFirst()[0]);
        assertArrayEquals(new String[][] { { "1" }, { "2" } }, CassandraExecutor.toList(result(r), String[][][].class).getFirst()[0]);
        when(r.getObject(0)).thenReturn(List.of("1", "2"));
        assertArrayEquals(new String[][] { { "1" }, { "2" } }, CassandraExecutor.toList(result(r), String[][][].class).getFirst()[0]);
    }

    @Test
    void singleValueQueriesConvertElementsOfArrayTarget() {
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "id" }, DataTypes.INT)) {
            final CassandraExecutor executor = fixture.executor;
            final Row r = row(new String[] { "a" }, List.of(ByteBuffer.wrap(new byte[] { 65, 66 }), ByteBuffer.allocate(0)));
            final ResultSet rows = result(r);
            when(rows.one()).thenReturn(r);
            when(executor.session().execute(any(Statement.class))).thenReturn(rows);
            final String cql = "SELECT a FROM t WHERE id = ?";
            assertArrayEquals(new String[] { "QUI=", "" }, executor.queryForSingleValue(String[].class, cql, 1).get());
            assertArrayEquals(new byte[][] { { 65, 66 }, {} }, executor.queryForSingleValue(byte[][].class, cql, 1).get());

            for (final Class<?> type : List.of(Integer[].class, BigDecimal[].class, java.util.Date[].class, Instant[].class)) {
                assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleValue(type, cql, 1), type::getSimpleName);
            }

            when(r.getObject(0)).thenReturn(new String[] { "1", "2" });
            assertArrayEquals(new Integer[] { 1, 2 }, executor.queryForSingleValue(Integer[].class, cql, 1).get());
            assertArrayEquals(new String[][] { { "1", "2" } }, executor.queryForSingleValue(String[][].class, cql, 1).get());
        }
    }

    @Test
    void udtSetElementsBecomeFieldMapsInTypedArrays() {
        final Row r = typedRow(new String[] { "addresses" }, new DataType[] { DataTypes.setOf(ADDR) }, Set.of(addr("Main", 123)));
        assertArrayEquals(new Object[] { Map.of("street", "Main", "zip", 123) }, CassandraExecutor.toList(result(r), Map[][].class).getFirst()[0]);
    }

    @Test
    void arrayDriverValueGetsCollectionElementRulesAndByteArrayStaysOneBlob() {
        final ColumnDefinitions columns = arrayColumns();
        final NumsBean bean = CassandraExecutor.toEntity(arrayRow(columns), NumsBean.class);

        assertArrayValues(bean.getNums(), bean.getTexts(), bean.getLongs(), bean.getBlobBytes(), bean.getBlobBuffers(), bean.getTimes(), bean.getIntArrays(),
                bean.getStringArrays(), bean.getObjects(), bean.getBuffer(), "toEntity");

        final Row secondRow = arrayRow(columns);
        final ResultSet rs = mock(ResultSet.class);
        when(rs.getColumnDefinitions()).thenReturn(columns);
        when(rs.iterator()).thenReturn(List.of(secondRow).iterator());
        final Dataset dataset = CassandraExecutor.extractData(rs, NumsBean.class);

        assertArrayValues(dataset.getColumn("nums").get(0), dataset.getColumn("texts").get(0), dataset.getColumn("longs").get(0),
                dataset.getColumn("blobBytes").get(0), dataset.getColumn("blobBuffers").get(0), dataset.getColumn("times").get(0),
                dataset.getColumn("intArrays").get(0), dataset.getColumn("stringArrays").get(0), dataset.getColumn("objects").get(0),
                dataset.getColumn("buffer").get(0), "extractData");
    }

    @Test
    void singleElementColumnsConvertLikeScalarsAcrossDatasetToEntityAndToList() throws Exception {
        final Instant instant = Instant.ofEpochMilli(1_746_094_530_123L);
        final LocalDateTime dateTime = LocalDateTime.ofInstant(instant, ZoneId.systemDefault());
        final LocalDate day = LocalDate.of(2024, 2, 29);
        final LocalTime time = LocalTime.of(1, 2, 3, 456_789_000);

        assertSingleElementColumns("tags", DataTypes.INT, 3, List.of("3"), "stamps", DataTypes.TIMESTAMP, instant, new LocalDateTime[] { dateTime },
                "stampList", DataTypes.TIMESTAMP, instant, List.of(dateTime), "stampSet", DataTypes.TIMESTAMP, instant, Set.of(dateTime), "instants",
                DataTypes.TIMESTAMP, instant, new Instant[] { instant }, "stamp", DataTypes.TIMESTAMP, instant, dateTime, "dayStarts", DataTypes.DATE, day,
                new LocalDateTime[] { day.atStartOfDay() }, "days", DataTypes.DATE, day, new LocalDate[] { day }, "dayStart", DataTypes.DATE, day,
                day.atStartOfDay(), "day", DataTypes.DATE, day, day, "hosts", DataTypes.INET, InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 }),
                new String[] { "127.0.0.1" }, "times", DataTypes.TIME, time, new LocalTime[] { time }, "time", DataTypes.TIME, time, time, "texts",
                DataTypes.TEXT, "solo", List.of("solo"), "listInt", DataTypes.TEXT, "[1, 2]", List.of(1, 2), "listEnum", DataTypes.TEXT, "RED",
                List.of(SingleElementColor.RED));
    }

    // ---- CqlVector and Iterable reading ----

    @Test
    void rawContainerPropertiesRetainElementsAndUnpackVectors() {
        final Map<String, Integer> attributes = Map.of("a", 11);
        final Row raw = row(new String[] { "numbers", "attributes" }, List.of(1, 2), attributes);
        assertEquals(new RawContainers(List.of(1, 2), attributes), CassandraExecutor.toEntity(raw, RawContainers.class));
        final Row vector = row(new String[] { "numbers", "attributes" }, CqlVector.newInstance(List.of(1f, 2f)), attributes);
        assertEquals(new RawContainers(List.of(1f, 2f), attributes), CassandraExecutor.toEntity(vector, RawContainers.class));
    }

    @Test
    void cqlVectorUnpacksIntoRawCollectionAndSequencedTargets() {
        final CqlVector<Float> vector = CqlVector.newInstance(List.of(1.5f, 2.5f));
        final Row r = row(new String[] { "raw_list", "raw_set", "raw_collection", "raw_sequenced_collection", "raw_sequenced_set" }, vector, vector, vector,
                vector, vector);

        final RawVectorCollectionsBean bean = CassandraExecutor.toEntity(r, RawVectorCollectionsBean.class);
        assertAll(() -> assertEquals(List.of(1.5f, 2.5f), bean.getRawList()), () -> assertEquals(Set.of(1.5f, 2.5f), bean.getRawSet()),
                () -> assertEquals(List.of(1.5f, 2.5f), new ArrayList<>(bean.getRawCollection())),
                () -> assertEquals(List.of(1.5f, 2.5f), new ArrayList<>(bean.getRawSequencedCollection())),
                () -> assertEquals(List.of(1.5f, 2.5f), new ArrayList<>(bean.getRawSequencedSet())));

        final Row singleColRow = row(new String[] { "v" }, vector);
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[0])) {
            assertEquals(List.of(1.5f, 2.5f), new ArrayList<>(fixture.executor.readFirstColumn(singleColRow, SequencedCollection.class)));
            assertEquals(List.of(1.5f, 2.5f), new ArrayList<>(fixture.executor.readFirstColumn(singleColRow, SequencedSet.class)));
        }
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    void rawContainerSubclassesWithoutElementTypeUnpackVectorsAndPreserveContainers() {
        final CqlVector<Float> vector = CqlVector.newInstance(List.of(1.5f, 2.5f));
        final RawUnparameterizedBean fromVector = CassandraExecutor.toEntity(
                row(new String[] { "rawCol", "rawIterable", "rawObj", "rawArr", "rawMap" }, vector, List.of(1, 2), vector, vector, Map.of("k", "v")),
                RawUnparameterizedBean.class);
        assertAll(() -> assertEquals(List.of(1.5f, 2.5f), new ArrayList<>(fromVector.getRawCol())),
                () -> assertEquals(List.of(1, 2), fromVector.getRawIterable()), () -> assertSame(vector, fromVector.getRawObj()),
                () -> assertArrayEquals(new int[] { 1, 2 }, fromVector.getRawArr()), () -> assertEquals("v", fromVector.getRawMap().get("k")));

        // extractData with CqlVector into Iterable<Float>, ByteBuffer into List<ByteBuffer>, Optional<String>, and Object[] (L888-893)
        final ByteBuffer blob = ByteBuffer.wrap(new byte[] { 65, 66 });
        final Row dsRow = row(new String[] { "iter", "blobs", "opt", "arr" }, vector, blob, "hi", List.of("a", "b"));
        final Dataset ds = CassandraExecutor.extractData(result(dsRow), ExtractContainerBean.class);
        assertEquals(vector, ds.getColumn("iter").getFirst());
        assertEquals(List.of(blob), ds.getColumn("blobs").getFirst());
        assertEquals(java.util.Optional.of("hi"), ds.getColumn("opt").getFirst());
        assertArrayEquals(new String[] { "a", "b" }, (String[]) ds.getColumn("arr").getFirst());

        // decodeValue CqlVector -> int[].class (L1782)
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[0])) {
            assertArrayEquals(new int[] { 1, 2 }, fixture.executor.readFirstColumn(row(new String[] { "v" }, vector), int[].class));
        }

        // Round 2 branch sweep: convertValue, decodeValue, toPropValue, toElementValue, extractData edges (L888-893, L1306-1332, L1744-1770, L1818-1867, L2066-2220)
        final CharSequence customCs = new CustomCharSeq("QUI=");
        final java.net.InetAddress loopback = java.net.InetAddress.getLoopbackAddress();
        assertAll(() -> assertEquals(123, CassandraExecutor.convertValue(123, Number.class)),
                () -> assertSame(loopback, CassandraExecutor.convertValue(loopback, Object.class)),
                () -> assertInstanceOf(ByteBuffer.class, CassandraExecutor.convertValue(customCs, ByteBuffer.class)));

        // extractData with ByteBuffer into ByteBuffer[], Optional already Optional, and CqlVector into raw Iterable
        final Row dsEdgeRow = row(new String[] { "blobArr", "opt", "rawIter" }, blob, java.util.Optional.of("already"), vector);
        final Dataset dsEdge = CassandraExecutor.extractData(result(dsEdgeRow), ExtractEdgeBean.class);
        assertEquals(java.util.Optional.of("already"), dsEdge.getColumn("opt").getFirst());
        assertSame(vector, dsEdge.getColumn("rawIter").getFirst());

        // decodeValue edges: List -> int[], Map -> Integer[], CqlVector -> Integer (L1761, L1766, L1770)
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[0])) {
            assertArrayEquals(new int[] { 1, 2 }, fixture.executor.readFirstColumn(row(new String[] { "v" }, List.of(1, 2)), int[].class));
            assertThrows(RuntimeException.class, () -> fixture.executor.readFirstColumn(row(new String[] { "v" }, Map.of("a", 1)), Integer[].class));
            assertThrows(RuntimeException.class, () -> fixture.executor.readFirstColumn(row(new String[] { "v" }, vector), Integer.class));
        }

        // toPropValue & toElementValue Set/StringBuilder/Optional/LocalTime/byte[] edges (L1818-1867, L2066-2220)
        final LocalTime noon = LocalTime.NOON;
        final Row propEdgeRow = row(new String[] { "bb", "bytesObj", "lt", "optStr", "setInt", "setBlob", "setMap", "sb", "inetObj" }, blob,
                new byte[] { 1, 2 }, noon, java.util.Optional.of("ok"), 5, blob, Map.of("k", 1), "hello", loopback);
        final PropEdgeBean propBean = CassandraExecutor.toEntity(propEdgeRow, PropEdgeBean.class);
        assertAll(() -> assertSame(blob, propBean.getBb()), () -> assertInstanceOf(byte[].class, propBean.getBytesObj()),
                () -> assertEquals(noon, propBean.getLt()), () -> assertEquals(java.util.Optional.of("ok"), propBean.getOptStr()),
                () -> assertEquals(Set.of(5), propBean.getSetInt()), () -> assertEquals(Set.of(blob), propBean.getSetBlob()),
                () -> assertEquals(Set.of(Map.of("k", 1)), propBean.getSetMap()), () -> assertEquals("hello", propBean.getSb().toString()),
                () -> assertSame(loopback, propBean.getInetObj()));
    }

    private static final class CustomCharSeq implements CharSequence {
        private final String s;

        CustomCharSeq(final String s) {
            this.s = s;
        }

        @Override
        public int length() {
            return s.length();
        }

        @Override
        public char charAt(final int index) {
            return s.charAt(index);
        }

        @Override
        public CharSequence subSequence(final int start, final int end) {
            return s.subSequence(start, end);
        }

        @Override
        public String toString() {
            return s;
        }
    }

    @SuppressWarnings("rawtypes")
    public static class ExtractEdgeBean {
        private ByteBuffer[] blobArr;
        private java.util.Optional<String> opt;
        private Iterable rawIter;

        public ByteBuffer[] getBlobArr() {
            return blobArr;
        }

        public void setBlobArr(final ByteBuffer[] blobArr) {
            this.blobArr = blobArr;
        }

        public java.util.Optional<String> getOpt() {
            return opt;
        }

        public void setOpt(final java.util.Optional<String> opt) {
            this.opt = opt;
        }

        public Iterable getRawIter() {
            return rawIter;
        }

        public void setRawIter(final Iterable rawIter) {
            this.rawIter = rawIter;
        }
    }

    public static class PropEdgeBean {
        private ByteBuffer bb;
        private Object bytesObj;
        private LocalTime lt;
        private java.util.Optional<String> optStr;
        private Set<Integer> setInt;
        private Set<ByteBuffer> setBlob;
        private Set<Map<String, Integer>> setMap;
        private StringBuilder sb;
        private Object inetObj;

        public ByteBuffer getBb() {
            return bb;
        }

        public void setBb(final ByteBuffer bb) {
            this.bb = bb;
        }

        public Object getBytesObj() {
            return bytesObj;
        }

        public void setBytesObj(final Object bytesObj) {
            this.bytesObj = bytesObj;
        }

        public LocalTime getLt() {
            return lt;
        }

        public void setLt(final LocalTime lt) {
            this.lt = lt;
        }

        public java.util.Optional<String> getOptStr() {
            return optStr;
        }

        public void setOptStr(final java.util.Optional<String> optStr) {
            this.optStr = optStr;
        }

        public Set<Integer> getSetInt() {
            return setInt;
        }

        public void setSetInt(final Set<Integer> setInt) {
            this.setInt = setInt;
        }

        public Set<ByteBuffer> getSetBlob() {
            return setBlob;
        }

        public void setSetBlob(final Set<ByteBuffer> setBlob) {
            this.setBlob = setBlob;
        }

        public Set<Map<String, Integer>> getSetMap() {
            return setMap;
        }

        public void setSetMap(final Set<Map<String, Integer>> setMap) {
            this.setMap = setMap;
        }

        public StringBuilder getSb() {
            return sb;
        }

        public void setSb(final StringBuilder sb) {
            this.sb = sb;
        }

        public Object getInetObj() {
            return inetObj;
        }

        public void setInetObj(final Object inetObj) {
            this.inetObj = inetObj;
        }
    }

    @SuppressWarnings("rawtypes")
    public static class RawUnparameterizedCol extends java.util.AbstractCollection {
        private final List items = new ArrayList();

        @Override
        public boolean add(final Object e) {
            return items.add(e);
        }

        @Override
        public java.util.Iterator iterator() {
            return items.iterator();
        }

        @Override
        public int size() {
            return items.size();
        }
    }

    @SuppressWarnings("rawtypes")
    public static class RawUnparameterizedMap extends java.util.AbstractMap {
        private final Map delegate = new LinkedHashMap();

        @Override
        public Object put(final Object key, final Object value) {
            return delegate.put(key, value);
        }

        @Override
        public Set entrySet() {
            return delegate.entrySet();
        }
    }

    @SuppressWarnings("rawtypes")
    public static class RawUnparameterizedBean {
        private RawUnparameterizedCol rawCol;
        private Iterable rawIterable;
        private Object rawObj;
        private int[] rawArr;
        private RawUnparameterizedMap rawMap;

        public RawUnparameterizedCol getRawCol() {
            return rawCol;
        }

        public void setRawCol(final RawUnparameterizedCol rawCol) {
            this.rawCol = rawCol;
        }

        public Iterable getRawIterable() {
            return rawIterable;
        }

        public void setRawIterable(final Iterable rawIterable) {
            this.rawIterable = rawIterable;
        }

        public Object getRawObj() {
            return rawObj;
        }

        public void setRawObj(final Object rawObj) {
            this.rawObj = rawObj;
        }

        public int[] getRawArr() {
            return rawArr;
        }

        public void setRawArr(final int[] rawArr) {
            this.rawArr = rawArr;
        }

        public RawUnparameterizedMap getRawMap() {
            return rawMap;
        }

        public void setRawMap(final RawUnparameterizedMap rawMap) {
            this.rawMap = rawMap;
        }
    }

    public static class ExtractContainerBean {
        private Iterable<Float> iter;
        private List<ByteBuffer> blobs;
        private java.util.Optional<String> opt;
        private String[] arr;

        public Iterable<Float> getIter() {
            return iter;
        }

        public void setIter(final Iterable<Float> iter) {
            this.iter = iter;
        }

        public List<ByteBuffer> getBlobs() {
            return blobs;
        }

        public void setBlobs(final List<ByteBuffer> blobs) {
            this.blobs = blobs;
        }

        public java.util.Optional<String> getOpt() {
            return opt;
        }

        public void setOpt(final java.util.Optional<String> opt) {
            this.opt = opt;
        }

        public String[] getArr() {
            return arr;
        }

        public void setArr(final String[] arr) {
            this.arr = arr;
        }
    }

    @Test
    void vectorIsReadAsListOfItsElementsAndPrimitiveArrays() {
        final DataType type = DataTypes.vectorOf(DataTypes.FLOAT, 3);
        final CqlVector<Float> vector = CqlVector.newInstance(1.5f, 2.0f, 3.25f);

        assertEquals(List.of(1.5f, 2.0f, 3.25f), readProp(type, vector, "vl"));
        assertArrayEquals(new Float[] { 1.5f, 2.0f, 3.25f }, (Float[]) readProp(type, vector, "va"));
        assertEquals(new LinkedHashSet<>(List.of(1.5f, 2.0f, 3.25f)), readProp(type, vector, "vs"));
        assertEquals(List.of(1.5d, 2.0d, 3.25d), readProp(type, vector, "vld"));
        assertEquals(Optional.of(List.of(1.5f, 2.0f, 3.25f)), readProp(type, vector, "vol"));
        assertEquals(java.util.Optional.of(List.of(1.5f, 2.0f, 3.25f)), readProp(type, vector, "vjo"));
        assertEquals(List.of("1.5", "2.0", "3.25"), readProp(type, vector, "ls"));
        assertArrayEquals(new Object[] { 1.5f, 2.0f, 3.25f }, (Object[]) readProp(type, vector, "oa"));
        assertEquals("[1.5, 2.0, 3.25]", readProp(type, vector, "s"));

        final DataType textType = DataTypes.vectorOf(DataTypes.TEXT, 2);
        assertEquals(List.of("a", "b"), readProp(textType, CqlVector.newInstance("a", "b"), "ls"));
        assertEquals("[a, b]", readProp(textType, CqlVector.newInstance("a", "b"), "s"));
        assertEquals(List.of(LocalDateTime.ofInstant(INSTANT, ZoneId.systemDefault())),
                readProp(DataTypes.vectorOf(DataTypes.TIMESTAMP, 1), CqlVector.newInstance(INSTANT), "ldt"));

        final int[] fromList = (int[]) readProp(DataTypes.listOf(DataTypes.FLOAT), new ArrayList<>(List.of(1.5f, 2.0f, 3.25f)), "ia");
        assertArrayEquals(fromList, (int[]) readProp(type, vector, "ia"));
        assertEquals(3, fromList.length);
    }

    @Test
    void vectorOfBlobsAndNestedVectorsOrUdtsReadIntoText() {
        final DataType blobVecType = DataTypes.vectorOf(DataTypes.BLOB, 2);
        final CqlVector<ByteBuffer> blobVec = CqlVector.newInstance(ByteBuffer.wrap(AB), ByteBuffer.wrap(new byte[] { 0x43 }));
        assertEquals("[QUI=, Qw==]", readProp(blobVecType, blobVec, "s"));
        assertEquals(List.of("QUI=", "Qw=="), readProp(blobVecType, blobVec, "ls"));
        assertEquals("[ByteBuffer[65, 66], ByteBuffer[67]]", describe(readProp(blobVecType, blobVec, "lbb")));
        assertEquals(List.of("[QUI=, Qw==]"),
                CassandraExecutor.toList(result(typedRow(new String[] { "c" }, new DataType[] { blobVecType }, blobVec)), String.class));

        final DataType listType = DataTypes.listOf(DataTypes.vectorOf(DataTypes.FLOAT, 2));
        final List<CqlVector<Float>> vectors = new ArrayList<>(List.of(CqlVector.newInstance(1.5f, 2.5f), CqlVector.newInstance(3.5f, 4.5f)));
        final String listText = N.convert(List.of("[1.5, 2.5]", "[3.5, 4.5]"), String.class);
        assertTrue(listText.contains("[1.5, 2.5]"), listText);
        assertEquals(listText, readProp(listType, vectors, "s"));
        assertEquals(listText, readProp(listType, vectors, "sb").toString());
        assertEquals(List.of("[1.5, 2.5]", "[3.5, 4.5]"), readProp(listType, vectors, "ls"));
        assertEquals(listText, readProp(DataTypes.setOf(DataTypes.vectorOf(DataTypes.FLOAT, 2)), new LinkedHashSet<>(vectors), "s"));

        final Map<String, CqlVector<Double>> map = new LinkedHashMap<>(Map.of("k", CqlVector.newInstance(1.5d, 2.5d)));
        assertEquals(N.convert(Map.of("k", "[1.5, 2.5]"), String.class),
                readProp(DataTypes.mapOf(DataTypes.TEXT, DataTypes.vectorOf(DataTypes.DOUBLE, 2)), map, "s"));

        final Row oneVecList = typedRow(new String[] { "c" }, new DataType[] { listType }, vectors);
        assertEquals(List.of(listText), CassandraExecutor.toList(result(oneVecList), String.class));
        assertEquals(listText, CassandraExecutor.toList(result(oneVecList), String[].class).get(0)[0]);

        final CqlVector<UdtValue> udts = CqlVector.newInstance(addr("x", 9), addr("y", 8));
        assertEquals("[{street:'x',zip:9}, {street:'y',zip:8}]", readProp(DataTypes.vectorOf(ADDR, 2), udts, "s"));
        final CqlVector<TupleValue> tuples = CqlVector.newInstance(DataTypes.tupleOf(DataTypes.INT, DataTypes.TEXT).newValue(1, "a"));
        assertEquals("[(1,'a')]", readProp(DataTypes.vectorOf(DataTypes.tupleOf(DataTypes.INT, DataTypes.TEXT), 1), tuples, "s"));
    }

    @Test
    void v4VectorIsAssignableToIterableButConvertsElementsWhenNeeded() {
        final CqlVector<Float> vector = CqlVector.newInstance(1.5f, 2f);
        final String[] fields = { "numbers", "wrapped", "grouped", "unchanged" };
        final DataType vecType = DataTypes.vectorOf(DataTypes.FLOAT, 2);
        final Row source = typedRow(fields, new DataType[] { vecType, vecType, vecType, vecType }, vector, vector, vector, vector);

        for (final VectorIterables row : List.of(CassandraExecutor.toEntity(source, VectorIterables.class),
                CassandraExecutor.toList(result(source), VectorIterables.class).getFirst())) {
            assertEquals(List.of(1.5d, 2d), row.numbers());
            assertEquals(List.of("1.5", "2.0"), row.wrapped().orElseThrow());
            assertEquals(List.of(vector), row.grouped());
            assertSame(vector, row.unchanged());
        }
        final Dataset data = CassandraExecutor.extractData(result(source), VectorIterables.class);
        assertEquals(List.of(1.5d, 2d), data.get(0, 0));
        assertEquals(List.of(vector), data.get(0, 2));
        assertSame(vector, data.get(0, 3));
    }

    @Test
    void scalarArrayAndTextColumnsPopulateTypedIterablesAndStopAtRecursion() {
        final ByteBuffer blob = ByteBuffer.wrap(new byte[] { 1, 2, 3 }).position(1);
        final String[] fields = { "ids", "blobs", "maps", "nested" };
        for (final IterableScalars row : mapBothDrivers(IterableScalars.class, fields, new int[] { 1, 2 }, blob, Map.of("7", "seven"), 3)) {
            assertEquals(List.of(1L, 2L), row.ids());
            assertSame(blob, row.blobs().iterator().next());
            assertEquals(List.of(Map.of(7L, "seven")), row.maps());
            assertEquals(List.of(List.of(3L)), row.nested());
        }
        final Dataset data = CassandraExecutor.extractData(result(row(new String[] { "blobs" }, blob)), IterableScalars.class);
        assertSame(blob, data.<Iterable<ByteBuffer>> get(0, 0).iterator().next());
        assertEquals(1, blob.position());

        for (final String value : List.of("http://x/y", "12:30:00", "a,b")) {
            final var expected = new TextMembers(Set.of(value), Set.of(List.of(value)), Map.of(List.of(value), 1));
            final String[] names = { "values", "groups", "labels" };
            for (final TextMembers row : mapBothDrivers(TextMembers.class, names, value, value, Map.of(value, 1))) {
                assertEquals(expected, row);
            }
            for (final TextMembers row : mapBothDrivers(TextMembers.class, names, Set.of(value), Set.of(value), Map.of(value, 1))) {
                assertEquals(expected, row);
            }
        }
        for (final TextMembers row : mapBothDrivers(TextMembers.class, new String[] { "values" }, "[\"a\",\"b\"]")) {
            assertEquals(Set.of("a", "b"), row.values());
        }

        final String[] labelCols = { "labels" };
        for (final String value : List.of("http://x/y", "12:30:00", "a,b", " a,b ")) {
            for (final ScalarText row : mapBothDrivers(ScalarText.class, labelCols, value)) {
                assertEquals(List.of(value), row.labels());
            }
        }
        for (final ScalarText row : mapBothDrivers(ScalarText.class, labelCols, "[\"a,b\",\"http://x/y\"]")) {
            assertEquals(List.of("a,b", "http://x/y"), row.labels());
        }

        final String amount = "9007199254740993.123456789";
        for (final ScalarText row : mapBothDrivers(ScalarText.class, new String[] { "ids", "labels", "amounts", "members" }, "42", "item", amount, "1.00")) {
            assertEquals(List.of(42L), row.ids());
            assertEquals(List.of("item"), row.labels());
            assertEquals(List.of(new BigDecimal(amount)), row.amounts());
            assertEquals(Set.of(java.util.Optional.of(new BigDecimal("1.00"))), row.members());
        }

        final String[] treeCols = { "tree" };
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(row(treeCols, 42), RecursiveRow.class));
        assertThrows(IllegalArgumentException.class,
                () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toEntity(v3Row(treeCols, 42), RecursiveRow.class));
    }

    // ---- maps and collections read into text and collections of maps ----

    @Test
    void mapReadIntoCollectionOfTextOrMapsUsesElementConversionRules() throws Exception {
        final Map<String, Object> blobs = new LinkedHashMap<>(Map.of("k", ByteBuffer.wrap(AB)));
        final Map<String, Object> times = new LinkedHashMap<>(Map.of("k", INSTANT));
        final Map<String, Object> inets = new LinkedHashMap<>(Map.of("k", InetAddress.getByName("127.0.0.1")));
        final Map<String, Object> udts = new LinkedHashMap<>(Map.of("k", addr("s", 1)));

        assertEquals("{\"k\": \"QUI=\"}", readProp(DataTypes.mapOf(DataTypes.TEXT, DataTypes.BLOB), blobs, "s"));
        assertEquals("{\"k\": \"2020-01-02T03:04:05.678Z\"}", readProp(DataTypes.mapOf(DataTypes.TEXT, DataTypes.TIMESTAMP), times, "s"));

        for (final Map<String, Object> map : List.of(blobs, times, inets, udts)) {
            final String text = (String) readProp(DataTypes.TEXT, map, "s");
            assertEquals(List.of(text), readProp(DataTypes.TEXT, map, "ls"), text);
            assertEquals(Set.of(text), readProp(DataTypes.TEXT, map, "ss"), text);
            assertArrayEquals(new String[] { text }, (String[]) readProp(DataTypes.TEXT, map, "sa"), text);
            assertEquals(Optional.of(List.of(text)), readProp(DataTypes.TEXT, map, "ols"), text);
        }

        assertEquals("{'k':{street:'s',zip:1}}", readProp(DataTypes.TEXT, udts, "s"));
        assertEquals("{\"k\": \"127.0.0.1\"}", readProp(DataTypes.TEXT, inets, "s"));

        final UserDefinedType holder = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("mh"))
                .withField(CqlIdentifier.fromInternal("mb"), DataTypes.mapOf(DataTypes.TEXT, DataTypes.BLOB))
                .withField(CqlIdentifier.fromInternal("mts"), DataTypes.mapOf(DataTypes.TEXT, DataTypes.TIMESTAMP))
                .build();
        final UdtValue udt = holder.newValue()
                .setMap(0, Map.of("k", ByteBuffer.wrap(AB)), String.class, ByteBuffer.class)
                .setMap(1, Map.of("k", INSTANT), String.class, Instant.class);
        final Map<?, ?> uml = (Map<?, ?>) readProp(holder, udt, "uml");
        final Map<?, ?> ums = (Map<?, ?>) readProp(holder, udt, "ums");
        assertEquals(List.of(ums.get("mb")), uml.get("mb"));
        assertEquals(List.of(ums.get("mts")), uml.get("mts"));
        assertEquals("{\"k\": \"2020-01-02T03:04:05.678Z\"}", ums.get("mts"));

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[0])) {
            final Row one = typedRow(new String[] { "c" }, new DataType[] { DataTypes.mapOf(DataTypes.TEXT, DataTypes.TIMESTAMP) }, times);
            assertArrayEquals(new String[] { "{\"k\": \"2020-01-02T03:04:05.678Z\"}" }, fixture.executor.readFirstColumn(one, String[].class));
        }

        assertEquals(List.of(Map.of("k", "QUI=")), readProp(DataTypes.mapOf(DataTypes.TEXT, DataTypes.BLOB), blobs, "lm"));
        assertEquals(List.of(Map.of("k", "2020-01-02T03:04:05.678Z")), readProp(DataTypes.mapOf(DataTypes.TEXT, DataTypes.TIMESTAMP), times, "lm"));
    }

    @Test
    void collectionOfOtherValuesAndBlobsReadIntoTextIsTextOfEachElement() throws Exception {
        final InetAddress a = InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 });
        final InetAddress b = InetAddress.getByAddress(new byte[] { 10, 1, 2, 3 });
        final UUID uuid = UUID.fromString("3f2504e0-4f89-11d3-9a0c-0305e82c3301");

        assertTextOfElements(new ArrayList<>(List.of(a, b)), List.of("127.0.0.1", "10.1.2.3"));
        assertTextOfElements(new LinkedHashSet<>(List.of(a, b)), List.of("127.0.0.1", "10.1.2.3"));
        assertTextOfElements(new ArrayList<>(List.of(CqlDuration.from("1h30m"))), List.of("1h30m"));
        assertTextOfElements(new ArrayList<>(List.of(Instant.ofEpochMilli(1577934245678L))), List.of("2020-01-02T03:04:05.678Z"));
        assertTextOfElements(new ArrayList<>(List.of(LocalDate.of(2020, 1, 2))), List.of("2020-01-02"));
        assertTextOfElements(new ArrayList<>(List.of(uuid)), List.of(uuid.toString()));

        final Map<String, Object> byName = new LinkedHashMap<>();
        byName.put("k", Instant.ofEpochMilli(1577934245678L));
        assertEquals(N.convert(Map.of("k", "2020-01-02T03:04:05.678Z"), String.class), readProp(DataTypes.TEXT, byName, "s"));
        assertEquals(Map.of("k", "2020-01-02T03:04:05.678Z"), readProp(DataTypes.TEXT, byName, "ums"));
        final Map<InetAddress, String> byAddress = new LinkedHashMap<>(Map.of(a, "x"));
        assertEquals(N.convert(Map.of("127.0.0.1", "x"), String.class), readProp(DataTypes.TEXT, byAddress, "s"));
        assertEquals(N.convert(List.of(List.of("127.0.0.1"), List.of("10.1.2.3")), String.class),
                readProp(DataTypes.TEXT, new ArrayList<>(List.of(List.of(a), List.of(b))), "s"));

        assertEquals("[1, 2]", readProp(DataTypes.TEXT, new ArrayList<>(List.of(1, 2)), "s"));
        assertEquals("[true]", readProp(DataTypes.TEXT, new ArrayList<>(List.of(true)), "s"));

        final UserDefinedType stamped = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("stamped"))
                .withField(CqlIdentifier.fromInternal("ts"), DataTypes.listOf(DataTypes.TIMESTAMP))
                .build();
        final UdtValue value = stamped.newValue().setList(0, List.of(Instant.ofEpochMilli(1577934245678L)), Instant.class);
        assertEquals(Map.of("ts", N.convert(List.of("2020-01-02T03:04:05.678Z"), String.class)), readProp(stamped, value, "ums"));

        // Blobs and codec-decoded byte[] collections read into text as Base64 without consuming buffers.
        final List<ByteBuffer> blobs = new ArrayList<>(List.of(ByteBuffer.wrap(new byte[] { 1, 2 }), ByteBuffer.wrap(new byte[] { 3, 4 })));
        assertTextOfElements(blobs, List.of("AQI=", "AwQ="));
        final Map<String, ByteBuffer> blobMap = new LinkedHashMap<>(Map.of("k", ByteBuffer.wrap(new byte[] { 1, 2 })));
        assertEquals(N.convert(Map.of("k", "AQI="), String.class), readProp(DataTypes.TEXT, blobMap, "s"));
        blobs.forEach(blob -> assertEquals(2, blob.remaining()));

        assertEquals("[\"QUI=\", \"\"]",
                CassandraExecutor.toEntity(row(new String[] { "s" }, List.of(new byte[] { 65, 66 }, new byte[0])), Props.class).getS());
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    void collectionOfArraysOfRegisteredCodecReadIntoTextIsAsWithoutCodec() {
        final ProtocolVersion v4 = ProtocolVersion.V4;

        final List<List<Integer>> ints = List.of(List.of(1, 2), List.of(3));
        final Object intArrays = TypeCodecs.listOf(ExtraTypeCodecs.INT_LIST_TO_ARRAY)
                .decode(TypeCodecs.listOf(TypeCodecs.listOf(TypeCodecs.INT)).encode(ints, v4), v4);
        assertInstanceOf(int[].class, ((List<?>) intArrays).get(0));
        assertSameText("[[1, 2], [3]]", new ArrayList<>(ints), intArrays);

        final List<List<Double>> doubles = List.of(List.of(1.5));
        final Object doubleArrays = TypeCodecs.listOf(ExtraTypeCodecs.DOUBLE_LIST_TO_ARRAY)
                .decode(TypeCodecs.listOf(TypeCodecs.listOf(TypeCodecs.DOUBLE)).encode(doubles, v4), v4);
        assertInstanceOf(double[].class, ((List<?>) doubleArrays).get(0));
        assertSameText("[[1.5]]", new ArrayList<>(doubles), doubleArrays);

        final Map<String, List<String>> texts = new LinkedHashMap<>(Map.of("k", List.of("a", "b")));
        final Object textArrays = TypeCodecs.mapOf(TypeCodecs.TEXT, ExtraTypeCodecs.listToArrayOf(TypeCodecs.TEXT))
                .decode(TypeCodecs.mapOf(TypeCodecs.TEXT, TypeCodecs.listOf(TypeCodecs.TEXT)).encode(texts, v4), v4);
        assertInstanceOf(String[].class, ((Map<?, ?>) textArrays).get("k"));
        assertSameText("{\"k\": [\"a\", \"b\"]}", texts, textArrays);

        final List<List<Instant>> instants = List.of(List.of(Instant.ofEpochMilli(1577934245678L)));
        final Object instantArrays = TypeCodecs.listOf(ExtraTypeCodecs.listToArrayOf(TypeCodecs.TIMESTAMP))
                .decode(TypeCodecs.listOf(TypeCodecs.listOf(TypeCodecs.TIMESTAMP)).encode(instants, v4), v4);
        assertInstanceOf(Instant[].class, ((List<?>) instantArrays).get(0));
        assertSameText("[[\"2020-01-02T03:04:05.678Z\"]]", new ArrayList<>(instants), instantArrays);
    }

    // ---- helpers & fixtures ----

    private static void assertTextOfElements(final Collection<?> value, final List<String> elementTexts) {
        final String expected = N.convert(value instanceof Set ? new LinkedHashSet<>(elementTexts) : elementTexts, String.class);
        assertEquals(expected, readProp(DataTypes.TEXT, value, "s"));
        assertEquals(Optional.of(expected), readProp(DataTypes.TEXT, value, "os"));
        assertEquals(expected, readProp(DataTypes.TEXT, value, "sb").toString());
        assertEquals(expected, readProp(DataTypes.TEXT, value, "cs"));
        assertEquals(elementTexts, readProp(DataTypes.TEXT, value, "ls"));

        final Row one = row(new String[] { "c" }, value);
        assertEquals(List.of(expected), CassandraExecutor.toList(result(one), String.class));
        assertEquals(expected, CassandraExecutor.toList(result(one), String[].class).get(0)[0]);
    }

    private static void assertSameText(final String expected, final Object withoutCodec, final Object withCodec) {
        for (final Object value : new Object[] { withoutCodec, withCodec }) {
            assertEquals(expected, readProp(DataTypes.TEXT, value, "s"));
            assertEquals(Optional.of(expected), readProp(DataTypes.TEXT, value, "os"));
            assertEquals(expected, readProp(DataTypes.TEXT, value, "sb").toString());
            assertEquals(expected, readProp(DataTypes.TEXT, value, "cs"));
            assertEquals(List.of(expected), CassandraExecutor.toList(result(row(new String[] { "c" }, value)), String.class));
        }
    }

    private static Object readProp(final DataType type, final Object value, final String name) {
        final Row entityRow = typedRow(new String[] { name }, new DataType[] { type }, value);
        final Row datasetRow = typedRow(new String[] { name }, new DataType[] { type }, value);
        final Row listRow = typedRow(new String[] { name }, new DataType[] { type }, value);
        final Object fromEntity = ParserUtil.getBeanInfo(Props.class).getPropValue(CassandraExecutor.toEntity(entityRow, Props.class), name);
        final Dataset dataset = CassandraExecutor.extractData(result(datasetRow), Props.class);
        final Object fromList = ParserUtil.getBeanInfo(Props.class).getPropValue(CassandraExecutor.toList(result(listRow), Props.class).get(0), name);

        assertEquals(describe(fromEntity), describe(dataset.getColumn(name).get(0)), "toEntity and extractData differ for " + name);
        assertEquals(describe(fromEntity), describe(fromList), "toEntity and toList differ for " + name);
        return fromEntity;
    }

    private static String describe(final Object value) {
        if (value instanceof final Object[] array) {
            return "Array" + describe(Arrays.asList(array));
        } else if (value != null && value.getClass().isArray()) {
            final List<Object> elements = new ArrayList<>();
            for (int i = 0, length = Array.getLength(value); i < length; i++) {
                elements.add(Array.get(value, i));
            }
            return value.getClass().getSimpleName() + describe(elements);
        } else if (value instanceof final ByteBuffer buffer) {
            final byte[] bytes = new byte[buffer.remaining()];
            buffer.duplicate().get(bytes);
            return "ByteBuffer" + Arrays.toString(bytes);
        } else if (value instanceof final List<?> list) {
            final List<String> elements = new ArrayList<>();
            list.forEach(element -> elements.add(describe(element)));
            return elements.toString();
        }
        return value == null ? "null" : value.getClass().getSimpleName() + ":" + value;
    }

    private static void assertSingleElementColumns(final Object... columns) {
        final int count = columns.length / 4;
        final String[] names = new String[count];
        final DataType[] types = new DataType[count];
        final Object[] values = new Object[count];
        final Object[] expected = new Object[count];

        for (int i = 0; i < count; i++) {
            names[i] = (String) columns[i * 4];
            types[i] = (DataType) columns[i * 4 + 1];
            values[i] = columns[i * 4 + 2];
            expected[i] = columns[i * 4 + 3];
        }

        final Row nonNullRow = typedRow(names, types, values);
        final Row nullRow = typedRow(names, types, new Object[count]);
        final ParserUtil.BeanInfo beanInfo = ParserUtil.getBeanInfo(SingleElementBean.class);
        final Dataset dataset = CassandraExecutor.extractData(result(nonNullRow, nullRow), SingleElementBean.class);
        final SingleElementBean entity = CassandraExecutor.toEntity(nonNullRow, SingleElementBean.class);
        final SingleElementBean nullEntity = CassandraExecutor.toEntity(nullRow, SingleElementBean.class);
        final List<SingleElementBean> listed = CassandraExecutor.toList(result(nonNullRow, nullRow), SingleElementBean.class);
        final List<Executable> checks = new ArrayList<>();

        for (int i = 0; i < count; i++) {
            final String name = names[i];
            final Object want = expected[i];
            checks.add(() -> assertSingleElementValue(want, dataset.getColumn(name).get(0), "Dataset " + name));
            checks.add(() -> assertSingleElementValue(want, beanInfo.getPropValue(entity, name), "toEntity " + name));
            checks.add(() -> assertSingleElementValue(want, beanInfo.getPropValue(listed.get(0), name), "toList " + name));
            checks.add(() -> assertNull(dataset.getColumn(name).get(1), "Dataset null " + name));
            checks.add(() -> assertNull(beanInfo.getPropValue(nullEntity, name), "toEntity null " + name));
            checks.add(() -> assertNull(beanInfo.getPropValue(listed.get(1), name), "toList null " + name));
        }
        assertAll(checks);
    }

    private static void assertSingleElementValue(final Object expected, final Object actual, final String message) {
        if (expected instanceof final Object[] expectedArray) {
            assertInstanceOf(expectedArray.getClass(), actual, message);
            assertArrayEquals(expectedArray, (Object[]) actual, message);
        } else {
            assertEquals(expected, actual, message);
            if (expected instanceof final Collection<?> expectedCollection && !expectedCollection.isEmpty()) {
                assertInstanceOf(expectedCollection.iterator().next().getClass(), ((Collection<?>) actual).iterator().next(), message);
            }
        }
    }

    private static ColumnDefinitions arrayColumns() {
        final String[] names = { "nums", "texts", "longs", "blobBytes", "blobBuffers", "times", "intArrays", "stringArrays", "objects", "buffer" };
        final DataType[] types = { DataTypes.listOf(DataTypes.INT), DataTypes.listOf(DataTypes.TEXT), DataTypes.setOf(DataTypes.BIGINT), DataTypes.BLOB,
                DataTypes.BLOB, DataTypes.listOf(DataTypes.TIMESTAMP), DataTypes.listOf(DataTypes.INT), DataTypes.listOf(DataTypes.TEXT),
                DataTypes.listOf(DataTypes.TEXT), DataTypes.BLOB };
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);
        when(columns.size()).thenReturn(names.length);
        for (int i = 0; i < names.length; i++) {
            final ColumnDefinition column = mock(ColumnDefinition.class);
            when(columns.get(i)).thenReturn(column);
            when(column.getName()).thenReturn(CqlIdentifier.fromInternal(names[i]));
            when(column.getType()).thenReturn(types[i]);
        }
        return columns;
    }

    private static Row arrayRow(final ColumnDefinitions columns) {
        final Row row = mock(Row.class);
        when(row.getColumnDefinitions()).thenReturn(columns);
        when(row.getObject(0)).thenReturn(new int[] { 1, 2 });
        when(row.getObject(1)).thenReturn(new String[] { "a", "b" });
        when(row.getObject(2)).thenReturn(new long[] { 3, 4 });
        when(row.getObject(3)).thenReturn(new byte[] { 1, 2 });
        when(row.getObject(4)).thenReturn(new byte[] { 1, 2 });
        when(row.getObject(5)).thenReturn(new Instant[] { T1, T2 });
        when(row.getObject(6)).thenReturn(new int[] { 1, 2 });
        when(row.getObject(7)).thenReturn(new String[] { "x", "y" });
        when(row.getObject(8)).thenReturn(new String[] { "a", "b" });
        when(row.getObject(9)).thenReturn(new byte[] { 5, 6, 7 });
        return row;
    }

    private static void assertArrayValues(final Object nums, final Object texts, final Object longs, final Object blobBytes, final Object blobBuffers,
            final Object times, final Object intArrays, final Object stringArrays, final Object objects, final Object buffer, final String path) {
        assertEquals(List.of(1, 2), nums, path);
        assertEquals(Integer.class, ((List<?>) nums).get(0).getClass(), path);
        assertEquals(List.of("a", "b"), texts, path);
        assertEquals(Set.of(3L, 4L), longs, path);
        assertEquals(1, ((List<?>) blobBytes).size(), path);
        assertArrayEquals(new byte[] { 1, 2 }, (byte[]) ((List<?>) blobBytes).get(0), path);
        assertEquals(List.of(ByteBuffer.wrap(new byte[] { 1, 2 })), blobBuffers, path);
        final ZoneId zone = ZoneId.systemDefault();
        assertEquals(List.of(LocalDateTime.ofInstant(T1, zone), LocalDateTime.ofInstant(T2, zone)), times, path);
        assertEquals(1, ((List<?>) intArrays).size(), path);
        assertArrayEquals(new int[] { 1, 2 }, (int[]) ((List<?>) intArrays).get(0), path);
        assertEquals(1, ((List<?>) stringArrays).size(), path);
        assertArrayEquals(new String[] { "x", "y" }, (String[]) ((List<?>) stringArrays).get(0), path);
        assertEquals(List.of("a", "b"), objects, path);
        final ByteBuffer bytes = (ByteBuffer) buffer;
        assertEquals(0, bytes.position(), path);
        assertEquals(3, bytes.remaining(), path);
        assertEquals(ByteBuffer.wrap(new byte[] { 5, 6, 7 }), bytes, path);
    }

    private static Row containerRow(final String[] names, final RawType[] types, final ByteBuffer... values) {
        final List<ColumnDefinition> definitions = new ArrayList<>();
        for (int i = 0; i < names.length; i++) {
            definitions.add(new DefaultColumnDefinition(new ColumnSpec("ks", "t", names[i], i, types[i]), AttachmentPoint.NONE));
        }
        return new DefaultRow(DefaultColumnDefinitions.valueOf(definitions), Arrays.asList(values), AttachmentPoint.NONE);
    }

    private static UserDefinedType fieldType(final DataType fieldType) {
        final CodecRegistry registry = new DefaultCodecRegistry("container-mapping-udt");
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

    private static <T> List<T> mapBothDrivers(final Class<T> type, final String[] names, final Object... values) {
        final Row v4 = row(names, values);
        final com.datastax.driver.core.Row v3 = v3Row(names, values);
        return List.of(CassandraExecutor.toEntity(v4, type), CassandraExecutor.toList(result(v4), type).getFirst(),
                com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toEntity(v3, type),
                com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(v3Result(v3), type).getFirst());
    }

    private static <T> T decoded(final TypeCodec<T> codec, final T value) {
        return codec.decode(codec.encode(value, ProtocolVersion.DEFAULT), ProtocolVersion.DEFAULT);
    }

    // Reads value as the one column of a row of class X[][], where expected is an X[].
    @SuppressWarnings("unchecked")
    private static void assertArrayRow(final Object[] expected, final Object value) {
        final Class<Object[][]> rowClass = (Class<Object[][]>) Array.newInstance(expected.getClass(), 0).getClass();
        final String[] names = { "c" };
        assertArrayEquals(expected, CassandraExecutor.toList(result(row(names, value)), rowClass).getFirst()[0]);
        assertArrayEquals(expected, com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(v3Result(v3Row(names, value)), rowClass).getFirst()[0]);
    }

    private static void assertBlobRejected(final Executable read) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, read);
        assertTrue(e.getMessage().startsWith("Cannot convert a blob"), e.getMessage());
    }

    private static Row row(final String[] names, final Object... values) {
        final DataType[] types = new DataType[names.length];
        Arrays.fill(types, DataTypes.TEXT);
        return typedRow(names, types, values);
    }

    private static Row typedRow(final String[] names, final DataType[] types, final Object... values) {
        final Row r = mock(Row.class);
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);
        when(r.getColumnDefinitions()).thenReturn(columns);
        when(columns.size()).thenReturn(names.length);
        for (int i = 0; i < names.length; i++) {
            final ColumnDefinition column = mock(ColumnDefinition.class);
            when(columns.get(i)).thenReturn(column);
            when(columns.firstIndexOf(CqlIdentifier.fromInternal(names[i]))).thenReturn(i);
            when(column.getName()).thenReturn(CqlIdentifier.fromInternal(names[i]));
            when(column.getType()).thenReturn(types[i]);
            when(r.getObject(i)).thenReturn(values[i]);
        }
        return r;
    }

    private static ResultSet result(final Row... rows) {
        final ColumnDefinitions defs = rows[0].getColumnDefinitions();
        final ResultSet rs = mock(ResultSet.class);
        when(rs.getColumnDefinitions()).thenReturn(defs);
        when(rs.getAvailableWithoutFetching()).thenReturn(rows.length);
        when(rs.iterator()).thenAnswer(invocation -> Arrays.asList(rows).iterator());
        when(rs.all()).thenReturn(Arrays.asList(rows));
        when(rs.one()).thenReturn(rows[0]);
        return rs;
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
        final com.datastax.driver.core.ColumnDefinitions defs = rows[0].getColumnDefinitions();
        final com.datastax.driver.core.ResultSet rs = mock(com.datastax.driver.core.ResultSet.class);
        when(rs.getColumnDefinitions()).thenReturn(defs);
        when(rs.getAvailableWithoutFetching()).thenReturn(rows.length);
        when(rs.iterator()).thenAnswer(invocation -> Arrays.asList(rows).iterator());
        when(rs.all()).thenReturn(Arrays.asList(rows));
        when(rs.one()).thenReturn(rows[0]);
        return rs;
    }

    private static final class AlternatingSet<T> extends AbstractSet<T> {
        private final List<T> elements;
        private int iterations;

        AlternatingSet(final T first, final T second) {
            elements = List.of(first, second);
        }

        @Override
        public Iterator<T> iterator() {
            return (iterations++ % 2 == 0 ? elements : elements.reversed()).iterator();
        }

        @Override
        public int size() {
            return elements.size();
        }
    }

    private static final class AlternatingMap extends AbstractMap<Object, String> {
        private final Set<Entry<Object, String>> entries = new AlternatingSet<>(Map.entry(1L, "a"), Map.entry("2", "b"));

        @Override
        public Set<Entry<Object, String>> entrySet() {
            return entries;
        }
    }

    public record Converted(Set<Long> ids, Map<Long, String> labels) {
    }

    @SuppressWarnings("rawtypes")
    public record RawContainers(List numbers, Map attributes) {
    }

    public record RawIterable(Iterable raw) {
    }

    public record WrappedBlobs(List<ByteBuffer> buffers, List<byte[]> bytes, Set<String> texts, String[] array, String text,
            List<java.util.Optional<ByteBuffer>> optionals, List<Nullable<String>> nullables, List<java.util.Optional<String>> labels,
            Map<String, ByteBuffer> map, java.util.Optional<String> optional) {
    }

    public record PrimitiveArrays(int[] ints, long[] longs, byte[] bytes, java.util.Optional<int[]> wrapped) {
    }

    @SuppressWarnings("rawtypes")
    public static class RawVectorCollectionsBean {
        private List rawList;
        private Set rawSet;
        private Collection rawCollection;
        private SequencedCollection rawSequencedCollection;
        private SequencedSet rawSequencedSet;

        public List getRawList() {
            return rawList;
        }

        public void setRawList(final List rawList) {
            this.rawList = rawList;
        }

        public Set getRawSet() {
            return rawSet;
        }

        public void setRawSet(final Set rawSet) {
            this.rawSet = rawSet;
        }

        public Collection getRawCollection() {
            return rawCollection;
        }

        public void setRawCollection(final Collection rawCollection) {
            this.rawCollection = rawCollection;
        }

        public SequencedCollection getRawSequencedCollection() {
            return rawSequencedCollection;
        }

        public void setRawSequencedCollection(final SequencedCollection rawSequencedCollection) {
            this.rawSequencedCollection = rawSequencedCollection;
        }

        public SequencedSet getRawSequencedSet() {
            return rawSequencedSet;
        }

        public void setRawSequencedSet(final SequencedSet rawSequencedSet) {
            this.rawSequencedSet = rawSequencedSet;
        }
    }

    public static class RichTargetBean {
        private List<Long> longList;
        private Map<String, Long> longMap;
        private Long[] longArray;
        private java.util.Optional<LocalDateTime> createdAt;
        private Nullable<String> host;
        private Holder<List<Long>> holderList;

        public List<Long> getLongList() {
            return longList;
        }

        public void setLongList(final List<Long> longList) {
            this.longList = longList;
        }

        public Map<String, Long> getLongMap() {
            return longMap;
        }

        public void setLongMap(final Map<String, Long> longMap) {
            this.longMap = longMap;
        }

        public Long[] getLongArray() {
            return longArray;
        }

        public void setLongArray(final Long[] longArray) {
            this.longArray = longArray;
        }

        public java.util.Optional<LocalDateTime> getCreatedAt() {
            return createdAt;
        }

        public void setCreatedAt(final java.util.Optional<LocalDateTime> createdAt) {
            this.createdAt = createdAt;
        }

        public Nullable<String> getHost() {
            return host;
        }

        public void setHost(final Nullable<String> host) {
            this.host = host;
        }

        public Holder<List<Long>> getHolderList() {
            return holderList;
        }

        public void setHolderList(final Holder<List<Long>> holderList) {
            this.holderList = holderList;
        }
    }

    @SuppressWarnings("rawtypes")
    public static class ContainerBean {
        public List<Long> longs;
        public List<Integer> ints;
        public Collection<Integer> raw;
        public Collection rawBlob;
        public Set<String> hosts;
        public Map<String, Long> counts;
        public Map<String, Object> raw2;
        public List<SortedMap<String, Long>> maps;
        public List<Object> rawUdts;
    }

    public static class Containers {
        public List<byte[]> blobs;
        public List<String> blobText;
        public byte[][] blobArray;
        public List<LocalDateTime> stamps;
        public Set<String> hosts;
        public SortedSet<String> sortedHosts;
        public String[] hostArray;
        public Map<String, String> hostMap;
        public List<Long> longs;
        public List<List<LocalDateTime>> nestedStamps;
    }

    public static class ContainerHolder {
        public Containers inner;
    }

    public static class BlobList {
        public List<byte[]> v;
    }

    public static class TextBean {
        private String v;

        public String getV() {
            return v;
        }

        public void setV(final String v) {
            this.v = v;
        }
    }

    @SuppressWarnings("rawtypes")
    public static class Fits {
        public List<ByteBuffer> buffers;
        public List<Instant> instants;
        public List raw;
        public List<Object> objects;
        public List<String> texts;
        public List<TextBean> udts;
    }

    public static class NumberHolder {
        public Integer number;
        public List<Integer> numbers;
    }

    public static class ComparableList<T> extends ArrayList<T> implements Comparable<ComparableList<T>> {
        private static final long serialVersionUID = 1L;

        @Override
        public int compareTo(final ComparableList<T> other) {
            return Integer.compare(size(), other.size());
        }
    }

    public static class ComparableListRow {
        public ComparableList<Long> v;
    }

    public static class NestedElements {
        public List<List<Long>> longLists;
        public List<List<String>> textLists;
        public Map<String, List<Long>> longListMap;
    }

    public static class OptionalElements {
        public List<java.util.Optional<Long>> list;
        public Map<String, java.util.Optional<Long>> map;
        public java.util.Optional<Long> single;
    }

    public enum SingleElementColor {
        RED, GREEN
    }

    public static class SingleElementBean {
        private List<String> tags;
        private LocalDateTime[] stamps;
        private List<LocalDateTime> stampList;
        private Set<LocalDateTime> stampSet;
        private Instant[] instants;
        private LocalDateTime stamp;
        private LocalDateTime[] dayStarts;
        private LocalDate[] days;
        private LocalDateTime dayStart;
        private LocalDate day;
        private String[] hosts;
        private LocalTime[] times;
        private LocalTime time;
        private List<String> texts;
        private List<Integer> listInt;
        private List<SingleElementColor> listEnum;

        public List<Integer> getListInt() {
            return listInt;
        }

        public void setListInt(final List<Integer> listInt) {
            this.listInt = listInt;
        }

        public List<SingleElementColor> getListEnum() {
            return listEnum;
        }

        public void setListEnum(final List<SingleElementColor> listEnum) {
            this.listEnum = listEnum;
        }

        public List<String> getTags() {
            return tags;
        }

        public void setTags(final List<String> tags) {
            this.tags = tags;
        }

        public LocalDateTime[] getStamps() {
            return stamps;
        }

        public void setStamps(final LocalDateTime[] stamps) {
            this.stamps = stamps;
        }

        public List<LocalDateTime> getStampList() {
            return stampList;
        }

        public void setStampList(final List<LocalDateTime> stampList) {
            this.stampList = stampList;
        }

        public Set<LocalDateTime> getStampSet() {
            return stampSet;
        }

        public void setStampSet(final Set<LocalDateTime> stampSet) {
            this.stampSet = stampSet;
        }

        public Instant[] getInstants() {
            return instants;
        }

        public void setInstants(final Instant[] instants) {
            this.instants = instants;
        }

        public LocalDateTime getStamp() {
            return stamp;
        }

        public void setStamp(final LocalDateTime stamp) {
            this.stamp = stamp;
        }

        public LocalDateTime[] getDayStarts() {
            return dayStarts;
        }

        public void setDayStarts(final LocalDateTime[] dayStarts) {
            this.dayStarts = dayStarts;
        }

        public LocalDate[] getDays() {
            return days;
        }

        public void setDays(final LocalDate[] days) {
            this.days = days;
        }

        public LocalDateTime getDayStart() {
            return dayStart;
        }

        public void setDayStart(final LocalDateTime dayStart) {
            this.dayStart = dayStart;
        }

        public LocalDate getDay() {
            return day;
        }

        public void setDay(final LocalDate day) {
            this.day = day;
        }

        public String[] getHosts() {
            return hosts;
        }

        public void setHosts(final String[] hosts) {
            this.hosts = hosts;
        }

        public LocalTime[] getTimes() {
            return times;
        }

        public void setTimes(final LocalTime[] times) {
            this.times = times;
        }

        public LocalTime getTime() {
            return time;
        }

        public void setTime(final LocalTime time) {
            this.time = time;
        }

        public List<String> getTexts() {
            return texts;
        }

        public void setTexts(final List<String> texts) {
            this.texts = texts;
        }
    }

    public static class NumsBean {
        private List<Integer> nums;
        private List<String> texts;
        private Set<Long> longs;
        private List<byte[]> blobBytes;
        private List<ByteBuffer> blobBuffers;
        private List<LocalDateTime> times;
        private List<int[]> intArrays;
        private List<String[]> stringArrays;
        private List<Object> objects;
        private ByteBuffer buffer;

        public List<int[]> getIntArrays() {
            return intArrays;
        }

        public void setIntArrays(final List<int[]> intArrays) {
            this.intArrays = intArrays;
        }

        public List<String[]> getStringArrays() {
            return stringArrays;
        }

        public void setStringArrays(final List<String[]> stringArrays) {
            this.stringArrays = stringArrays;
        }

        public List<Object> getObjects() {
            return objects;
        }

        public void setObjects(final List<Object> objects) {
            this.objects = objects;
        }

        public ByteBuffer getBuffer() {
            return buffer;
        }

        public void setBuffer(final ByteBuffer buffer) {
            this.buffer = buffer;
        }

        public List<Integer> getNums() {
            return nums;
        }

        public void setNums(final List<Integer> nums) {
            this.nums = nums;
        }

        public List<String> getTexts() {
            return texts;
        }

        public void setTexts(final List<String> texts) {
            this.texts = texts;
        }

        public Set<Long> getLongs() {
            return longs;
        }

        public void setLongs(final Set<Long> longs) {
            this.longs = longs;
        }

        public List<byte[]> getBlobBytes() {
            return blobBytes;
        }

        public void setBlobBytes(final List<byte[]> blobBytes) {
            this.blobBytes = blobBytes;
        }

        public List<ByteBuffer> getBlobBuffers() {
            return blobBuffers;
        }

        public void setBlobBuffers(final List<ByteBuffer> blobBuffers) {
            this.blobBuffers = blobBuffers;
        }

        public List<LocalDateTime> getTimes() {
            return times;
        }

        public void setTimes(final List<LocalDateTime> times) {
            this.times = times;
        }
    }

    public static class Props {
        private List<Float> vl;
        private Float[] va;
        private Set<Float> vs;
        private List<Double> vld;
        private Optional<List<Float>> vol;
        private java.util.Optional<List<Float>> vjo;
        private List<String> ls;
        private Object[] oa;
        private String s;
        private Optional<String> os;
        private CharSequence cs;
        private Set<String> ss;
        private String[] sa;
        private Optional<List<String>> ols;
        private Map<String, List<String>> uml;
        private Map<String, String> ums;
        private List<LocalDateTime> ldt;
        private List<ByteBuffer> lbb;
        private int[] ia;
        private List<Map<String, String>> lm;
        private StringBuilder sb;

        public int[] getIa() {
            return ia;
        }

        public void setIa(final int[] ia) {
            this.ia = ia;
        }

        public List<Map<String, String>> getLm() {
            return lm;
        }

        public void setLm(final List<Map<String, String>> lm) {
            this.lm = lm;
        }

        public StringBuilder getSb() {
            return sb;
        }

        public void setSb(final StringBuilder sb) {
            this.sb = sb;
        }

        public List<Float> getVl() {
            return vl;
        }

        public void setVl(final List<Float> vl) {
            this.vl = vl;
        }

        public Float[] getVa() {
            return va;
        }

        public void setVa(final Float[] va) {
            this.va = va;
        }

        public Set<Float> getVs() {
            return vs;
        }

        public void setVs(final Set<Float> vs) {
            this.vs = vs;
        }

        public List<Double> getVld() {
            return vld;
        }

        public void setVld(final List<Double> vld) {
            this.vld = vld;
        }

        public Optional<List<Float>> getVol() {
            return vol;
        }

        public void setVol(final Optional<List<Float>> vol) {
            this.vol = vol;
        }

        public java.util.Optional<List<Float>> getVjo() {
            return vjo;
        }

        public void setVjo(final java.util.Optional<List<Float>> vjo) {
            this.vjo = vjo;
        }

        public List<String> getLs() {
            return ls;
        }

        public void setLs(final List<String> ls) {
            this.ls = ls;
        }

        public Object[] getOa() {
            return oa;
        }

        public void setOa(final Object[] oa) {
            this.oa = oa;
        }

        public String getS() {
            return s;
        }

        public void setS(final String s) {
            this.s = s;
        }

        public Optional<String> getOs() {
            return os;
        }

        public void setOs(final Optional<String> os) {
            this.os = os;
        }

        public CharSequence getCs() {
            return cs;
        }

        public void setCs(final CharSequence cs) {
            this.cs = cs;
        }

        public Set<String> getSs() {
            return ss;
        }

        public void setSs(final Set<String> ss) {
            this.ss = ss;
        }

        public String[] getSa() {
            return sa;
        }

        public void setSa(final String[] sa) {
            this.sa = sa;
        }

        public Optional<List<String>> getOls() {
            return ols;
        }

        public void setOls(final Optional<List<String>> ols) {
            this.ols = ols;
        }

        public Map<String, List<String>> getUml() {
            return uml;
        }

        public void setUml(final Map<String, List<String>> uml) {
            this.uml = uml;
        }

        public Map<String, String> getUms() {
            return ums;
        }

        public void setUms(final Map<String, String> ums) {
            this.ums = ums;
        }

        public List<LocalDateTime> getLdt() {
            return ldt;
        }

        public void setLdt(final List<LocalDateTime> ldt) {
            this.ldt = ldt;
        }

        public List<ByteBuffer> getLbb() {
            return lbb;
        }

        public void setLbb(final List<ByteBuffer> lbb) {
            this.lbb = lbb;
        }
    }

    public record IterableScalars(Iterable<Long> ids, Iterable<ByteBuffer> blobs, Iterable<Map<Long, String>> maps, Iterable<Iterable<Long>> nested) {
    }

    public record VectorIterables(Iterable<Double> numbers, java.util.Optional<Iterable<String>> wrapped, Iterable<CqlVector<Float>> grouped,
            Iterable<Float> unchanged) {
    }

    public record TextMembers(Set<Object> values, Set<List<String>> groups, Map<List<String>, Integer> labels) {
    }

    public record ScalarText(Iterable<Long> ids, Iterable<String> labels, List<Number> amounts, Set<java.util.Optional<Number>> members) {
    }

    public static class RecursiveIterables extends ArrayList<Iterable<RecursiveIterables>> {
        private static final long serialVersionUID = 1L;
    }

    public record RecursiveRow(RecursiveIterables tree) {
    }
}
