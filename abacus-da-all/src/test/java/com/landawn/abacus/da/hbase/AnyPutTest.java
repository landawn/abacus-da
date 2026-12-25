/*
 * Copyright (c) 2025, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Stream;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellComparator;
import org.apache.hadoop.hbase.CellScanner;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Append;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Increment;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.RowMutations;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.WrongRowIOException;
import org.apache.hadoop.hbase.codec.Codec;
import org.apache.hadoop.hbase.codec.KeyValueCodec;
import org.apache.hadoop.hbase.shaded.protobuf.ProtobufUtil;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.MutationProto;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.MutationProto.MutationType;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.da.hbase.annotation.ColumnFamily;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.HBaseColumn;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.u.Nullable;

/**
 * Unit tests for {@link AnyPut} (no live HBase), ordered to mirror {@code AnyPut.java}.
 */
public class AnyPutTest extends TestBase {

    private static final String OPERATION_MESSAGE = "Pass the Put or AnyPut directly";

    // Factory methods: of(...)

    @Test
    public void testOf_stringByteArrayAndNonByteArrayRowKeys() {
        AnyPut fromString = AnyPut.of("row-1");
        assertNotNull(fromString);
        assertArrayEquals(Bytes.toBytes("row-1"), fromString.getRow());

        final byte[] raw = Bytes.toBytes("mutable-key");
        final AnyPut fromRaw = AnyPut.of(raw);
        final AnyPut fromWrapped = AnyPut.of(Optional.of(raw));
        final AnyPut fromRawTs = AnyPut.of(raw, 10L);
        raw[0] = (byte) 'X';

        assertArrayEquals(Bytes.toBytes("mutable-key"), fromRaw.getRow());
        assertArrayEquals(Bytes.toBytes("mutable-key"), fromWrapped.getRow());
        assertArrayEquals(Bytes.toBytes("mutable-key"), fromRawTs.getRow());

        final UUID uuid = UUID.randomUUID();
        assertArrayEquals(Bytes.toBytes("12345"), AnyPut.of(12345L).getRow());
        assertArrayEquals(Bytes.toBytes(uuid.toString()), AnyPut.of(uuid, 20L).getRow());
        assertArrayEquals(Bytes.toBytes("12345"), AnyPut.of(12345L, false).getRow());
    }

    @Test
    public void testOf_withTimestamp_offsetLength_andRowIsImmutable() {
        long ts = 1_700_000_000_000L;
        AnyPut withTs = AnyPut.of("row-ts", ts);
        assertEquals(ts, withTs.getTimestamp());
        assertArrayEquals(Bytes.toBytes("row-ts"), withTs.getRow());

        AnyPut sliced = AnyPut.of("abcdefgh", 1, 3);
        assertArrayEquals(Bytes.toBytes("bcd"), sliced.getRow());

        AnyPut slicedTs = AnyPut.of("abcdefgh", 0, 3, 12345L);
        assertArrayEquals(Bytes.toBytes("abc"), slicedTs.getRow());
        assertEquals(12345L, slicedTs.getTimestamp());

        AnyPut imm = AnyPut.of("row-imm", true);
        assertArrayEquals(Bytes.toBytes("row-imm"), imm.getRow());

        AnyPut immTs = AnyPut.of("row-imm-ts", 99999L, true);
        assertArrayEquals(Bytes.toBytes("row-imm-ts"), immTs.getRow());
        assertEquals(99999L, immTs.getTimestamp());
    }

    @Test
    public void testOf_byteBufferRowKeys_preservePosition() {
        ByteBuffer rowBuf = ByteBuffer.wrap(Bytes.toBytes("xxrow-bb")).position(2);
        AnyPut put = AnyPut.of(rowBuf);
        assertArrayEquals(Bytes.toBytes("row-bb"), put.getRow());
        assertEquals(2, rowBuf.position(), "ByteBuffer.position() must be preserved");

        ByteBuffer rowBufTs = ByteBuffer.wrap(Bytes.toBytes("yyrow-bb-ts")).position(2);
        AnyPut putTs = AnyPut.of(rowBufTs, 555L);
        assertArrayEquals(Bytes.toBytes("row-bb-ts"), putTs.getRow());
        assertEquals(555L, putTs.getTimestamp());
        assertEquals(2, rowBufTs.position(), "ByteBuffer.position() must be preserved");
    }

    @Test
    public void testOf_familyMap_retainsMapAndStampsNewCells() {
        final byte[] row = Bytes.toBytes("row1");
        final byte[] cf = Bytes.toBytes("cf");
        final byte[] q = Bytes.toBytes("q");
        final NavigableMap<byte[], List<Cell>> familyMap = new TreeMap<>(Bytes.BYTES_COMPARATOR);
        familyMap.put(cf, new ArrayList<>(List.of(new KeyValue(row, cf, q, 3L, Bytes.toBytes("v")))));

        final AnyPut put = AnyPut.of("row1", 7L, familyMap).addColumn("cf", "q2", "v2");

        assertSame(familyMap, put.getFamilyCellMap());
        assertEquals(7L, put.getTimestamp());
        assertEquals(2, put.size());
        assertTrue(put.has("cf", "q", 3L, "v"));
        assertTrue(put.has("cf", "q2", 7L, "v2"));
    }

    @Test
    public void testOf_familyMap_rejectsInvalidArguments() {
        final NavigableMap<byte[], List<Cell>> familyMap = new TreeMap<>(Bytes.BYTES_COMPARATOR);
        final NavigableMap<byte[], List<Cell>> emptyFamily = new TreeMap<>(Bytes.BYTES_COMPARATOR);
        emptyFamily.put(new byte[0], new ArrayList<>());

        assertThrows(IllegalArgumentException.class, () -> AnyPut.of("row1", 1L, null));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.of((Object) null, 1L, familyMap));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.of(Optional.empty(), 1L, familyMap));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.of("", 1L, familyMap));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.of(new byte[HConstants.MAX_ROW_LENGTH + 1], 1L, familyMap));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.of("row1", -1L, familyMap));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.of("row1", 1L, emptyFamily));
    }

    @Test
    public void testOf_naturallyOrderedFamilyMap_failsOnFirstUse() {
        final byte[] cf = Bytes.toBytes("cf");
        final byte[] q = Bytes.toBytes("q");
        final List<Consumer<AnyPut>> calls = List.of(put -> put.addColumn("cf", "q", "v"), put -> put.addColumn("cf", "q", 5L, "v"),
                put -> put.addColumn(cf, q, 5L, Bytes.toBytes("v")), put -> put.has("cf", "q"), put -> put.get("cf", "q"));

        for (int i = 0; i < calls.size(); i++) {
            final AnyPut put = AnyPut.of("row1", 1L, new TreeMap<>());
            final Consumer<AnyPut> call = calls.get(i);
            assertThrows(ClassCastException.class, () -> call.accept(put), "call #" + i);
        }
    }

    @Test
    public void testOf_copyExistingPut_isIndependentAndPreservesSettings() {
        Put orig = new Put(Bytes.toBytes("orig"));
        orig.addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v1"));
        orig.setAttribute("trace", Bytes.toBytes("t1"));
        orig.setTTL(1234L);
        orig.setPriority(7);
        orig.setDurability(Durability.SKIP_WAL);

        AnyPut copy = AnyPut.of(orig);

        assertNotNull(copy);
        assertNotSame(orig, copy.val(), "Copy should be a different Put instance");
        assertArrayEquals(Bytes.toBytes("orig"), copy.getRow());
        assertTrue(copy.has("cf", "q"));
        assertArrayEquals(Bytes.toBytes("t1"), copy.getAttribute("trace"));
        assertEquals(1234L, copy.getTTL());
        assertEquals(7, copy.getPriority());
        assertEquals(Durability.SKIP_WAL, copy.getDurability());

        copy.setDurability(Durability.SYNC_WAL);
        copy.setAttribute("trace", (byte[]) null);
        copy.addColumn("cf", "q2", "v2");
        assertEquals(Durability.SYNC_WAL, copy.getDurability());
        assertEquals(Durability.SKIP_WAL, orig.getDurability());
        assertArrayEquals(Bytes.toBytes("t1"), orig.getAttribute("trace"));
        assertTrue(copy.has("cf", "q2"));
        assertFalse(orig.has(Bytes.toBytes("cf"), Bytes.toBytes("q2")));
    }

    @Test
    public void testOf_copyPutWithNullAttributeName_throwsNpe() {
        final Put source = new Put(Bytes.toBytes("k"));
        source.setAttribute(null, Bytes.toBytes("v"));
        assertTrue(source.getAttributesMap().containsKey(null));

        assertThrows(NullPointerException.class, () -> AnyPut.of(source));
    }

    @Test
    public void testOf_copiesPutWhileCollectionFactoriesWrapSamePut() {
        final Put source = negativeTimestampPut();

        assertAll(() -> assertNotSame(source, AnyPut.of(source).val()), () -> assertSame(source, AnyPut.create(List.of(source)).get(0).val()),
                () -> assertSame(source, AnyPut.toPut(List.of(source)).get(0)));
    }

    @Test
    public void testOf_nullArguments_throwIae() {
        assertThrows(IllegalArgumentException.class, () -> AnyPut.of((Object) null));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.of((Object) null, 1L));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.of((Object) null, 0, 1));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.of((Object) null, 0, 1, 1L));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.of((Object) null, true));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.of((Object) null, 1L, true));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.of((ByteBuffer) null));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.of((ByteBuffer) null, 1L));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.of((Put) null));
    }

    @Test
    public void testOf_emptyValueWrapperRowKey_throwsIae() {
        final Object emptyOptional = Optional.empty();
        final WrapperRowKeyEntity entity = new WrapperRowKeyEntity();
        entity.setId(Optional.empty());
        entity.setName("n");

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> AnyPut.of(emptyOptional)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyPut.of(emptyOptional, 5L)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyPut.of(Nullable.of((String) null))),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyPut.of(Holder.of(null))),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyPut.create(entity)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyPut.create(entity, Arrays.asList("name"))),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyPut.create(Arrays.asList(entity))),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyPut.of(emptyOptional, true)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyPut.of(emptyOptional, 5L, true)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyPut.of(emptyOptional, 0, 1)),
                () -> assertArrayEquals(Bytes.toBytes("k"), AnyPut.of(Optional.of("k")).getRow()), () -> {
                    entity.setId(Optional.of("k1"));
                    assertArrayEquals(Bytes.toBytes("k1"), AnyPut.create(entity).getRow());
                });
    }

    @Test
    public void testOf_operationAsRowKey_throwsIae() {
        final Object anyPut = AnyPut.of("r");
        final Object put = new Put(Bytes.toBytes("r"));

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> AnyPut.of(anyPut)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyPut.of(put, 1L)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyPut.of(put, 0, 1)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyPut.of(put, 0, 1, 1L)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyPut.of(put, true)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyPut.of(put, 1L, true)));
    }

    // Factory methods: create(...)

    @Test
    public void testCreate_entity_overloadsAndNamingPolicy() {
        SimpleUser user = new SimpleUser("user-1", "Alice", "alice@x");
        AnyPut put = AnyPut.create(user);
        assertNotNull(put);
        assertArrayEquals(Bytes.toBytes("user-1"), put.getRow());
        assertTrue(put.has("info", "name", "Alice"));
        assertTrue(put.has("info", "email", "alice@x"));

        AnyPut snakePut = AnyPut.create(user, NamingPolicy.SNAKE_CASE);
        assertNotNull(snakePut);
        assertArrayEquals(Bytes.toBytes("user-1"), snakePut.getRow());
        assertTrue(snakePut.has("info", "name", "Alice"));

        AnyPut selected = AnyPut.create(user, Arrays.asList("name"));
        assertTrue(selected.has("info", "name"));
        assertFalse(selected.has("info", "email"));

        AnyPut selectedNull = AnyPut.create(user, (Collection<String>) null);
        assertTrue(selectedNull.has("info", "name"));
        assertTrue(selectedNull.has("info", "email"));

        AnyPut selectedPolicy = AnyPut.create(user, Arrays.asList("email"), NamingPolicy.CAMEL_CASE);
        assertFalse(selectedPolicy.has("info", "name"));
        assertTrue(selectedPolicy.has("info", "email", "alice@x"));

        assertThrows(IllegalArgumentException.class, () -> AnyPut.create((Object) null));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.create(user, (NamingPolicy) null));
    }

    @Test
    public void testCreate_entity_skipsNullPropertyValues() {
        SimpleUser user = new SimpleUser("u1", "Alice", null);
        AnyPut put = AnyPut.create(user);

        assertTrue(put.has("info", "name"));
        assertFalse(put.has("info", "email"), "Null property values must not be added");
    }

    @Test
    public void testCreate_entity_nullRowKeyOrMissingRowKeyProperty_throwsIae() {
        SimpleUser user = new SimpleUser(null, "Alice", "alice@x");
        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> AnyPut.create(user));
        assertTrue(ex.getMessage() != null && ex.getMessage().contains("Row key"), "Exception message must mention the row key, but was: " + ex.getMessage());

        final IllegalArgumentException missingEx = assertThrows(IllegalArgumentException.class, () -> AnyPut.create(new NoRowKeyEntity("label")));
        assertEquals("Row key property is required to create AnyPut instance. But no row key property found in class: "
                + ClassUtil.getCanonicalClassName(NoRowKeyEntity.class), missingEx.getMessage());
    }

    @Test
    public void testCreate_nonBeanEntity_throwsIae() {
        for (final Object notABean : new Object[] { "abc", 5, new int[] { 1 }, LocalDate.of(2026, 1, 1) }) {
            assertThrows(IllegalArgumentException.class, () -> AnyPut.create(notABean), notABean.toString());
            assertThrows(IllegalArgumentException.class, () -> AnyPut.create(notABean, List.of("value")), notABean.toString());
            assertThrows(IllegalArgumentException.class, () -> AnyPut.toPut(List.of(notABean)), notABean.toString());
        }
    }

    @Test
    public void testCreate_repeatedSelectedProperty_writesOneCellInSelectionOrder() {
        final Account account = new Account("r1", "Ann", "a@x");

        for (final List<String> select : List.of(List.of("firstName", "firstName"), List.of("firstName", "first_name", "FIRST_NAME"))) {
            final AnyPut put = AnyPut.create(account, select);
            assertEquals(1, put.size(), select.toString());
            assertTrue(put.has("cf", "firstName", "Ann"), select.toString());

            final List<AnyPut> batch = AnyPut.create(List.of(account, new Account("r2", "Bob", "b@x")), select, NamingPolicy.CAMEL_CASE);
            assertEquals(1, batch.get(0).size(), select.toString());
            assertEquals(1, batch.get(1).size(), select.toString());
        }

        final AnyPut put = AnyPut.create(account, Arrays.asList("email", "firstName", "email"));
        assertEquals(2, put.size());
        assertTrue(put.has("cf", "email", "a@x"));
        assertTrue(put.has("cf", "firstName", "Ann"));
        assertEquals(List.of("email", "firstName"), qualifiers(put));
        assertEquals(List.of("firstName", "email"), qualifiers(AnyPut.create(account, Arrays.asList("firstName", "email", "firstName"))));
    }

    @Test
    public void testCreate_columnFamilyAnnotations() {
        UserWithDefaultColumnFamilyAnnotation defaultCf = new UserWithDefaultColumnFamilyAnnotation("u1", "Alice");
        AnyPut defaultPut = AnyPut.create(defaultCf);
        assertArrayEquals(Bytes.toBytes("u1"), defaultPut.getRow());
        assertTrue(defaultPut.has("name", HBaseExecutor.EMPTY_QUALIFIER));
        assertFalse(defaultPut.has("name", "name"));

        UserWithCustomColumn custom = new UserWithCustomColumn("u1", "Alice");
        AnyPut customPut = AnyPut.create(custom);
        assertArrayEquals(Bytes.toBytes("u1"), customPut.getRow());
        assertTrue(customPut.has("profile", "user_name"));
    }

    @Test
    public void testCreate_publicFieldProperties_topLevelAndNestedBeanRoundTrip() {
        final EntityWithPublicFieldProperty topLevel = new EntityWithPublicFieldProperty();
        topLevel.setId("r1");
        topLevel.nickname = "nick";

        final AnyPut topPut = AnyPut.create(topLevel);
        assertTrue(topPut.has("nickname", HBaseExecutor.EMPTY_QUALIFIER, "nick"));

        final EntityWithPublicFieldProperty topBack = HBaseExecutor.toEntity(toResult(topPut.val()), EntityWithPublicFieldProperty.class);
        assertEquals("r1", topBack.getId());
        assertEquals("nick", topBack.nickname);

        final PublicFieldAddress address = new PublicFieldAddress();
        address.street = "Main St";
        address.city = "Springfield";
        final EntityWithPublicFieldNestedBean nested = new EntityWithPublicFieldNestedBean();
        nested.setId("r2");
        nested.setAddress(address);

        final AnyPut nestedPut = AnyPut.create(nested);
        assertEquals(2, nestedPut.size());
        assertTrue(nestedPut.has("address", "street", "Main St"));
        assertTrue(nestedPut.has("address", "city", "Springfield"));

        final EntityWithPublicFieldNestedBean nestedBack = HBaseExecutor.toEntity(toResult(nestedPut.val()), EntityWithPublicFieldNestedBean.class);
        assertNotNull(nestedBack.getAddress());
        assertEquals("Main St", nestedBack.getAddress().street);
        assertEquals("Springfield", nestedBack.getAddress().city);
    }

    @Test
    public void testCreate_emptyValueWrappersAreSkippedLikeNull() {
        final EmptyWrapperNested nested = new EmptyWrapperNested();
        nested.setCity("c");
        nested.setZip(Optional.empty());
        nested.setFloor(Nullable.empty());
        nested.setTag(HBaseColumn.valueOf(com.landawn.abacus.util.u.Optional.<String> empty(), 11L));
        nested.setLabel(HBaseColumn.valueOf(com.landawn.abacus.util.u.Optional.of("L"), 12L));

        final Map<Long, HBaseColumn<Nullable<String>>> byVersion = new LinkedHashMap<>();
        byVersion.put(8L, HBaseColumn.valueOf(Nullable.<String> empty(), 8L));
        byVersion.put(9L, HBaseColumn.valueOf(Nullable.of("v9"), 9L));

        final EmptyWrapperEntity entity = new EmptyWrapperEntity();
        entity.setId("w1");
        entity.setName("n");
        entity.setJdkOptional(Optional.empty());
        entity.setJdkOptionalLong(OptionalLong.empty());
        entity.setOptional(com.landawn.abacus.util.u.Optional.empty());
        entity.setNullable(Nullable.of((String) null));
        entity.setHolder(Holder.of(null));
        entity.setPresentOptional(Optional.of("x"));
        entity.setVersioned(HBaseColumn.valueOf(Optional.<String> empty(), 5L));
        entity.setVersions(Arrays.asList(HBaseColumn.valueOf(Optional.<String> empty(), 6L), HBaseColumn.valueOf(Optional.of("v7"), 7L)));
        entity.setByVersion(byVersion);
        entity.setNullValueColumn(HBaseColumn.valueOf(null, 10L));
        entity.setNested(nested);

        final AnyPut put = AnyPut.create(entity);

        assertAll(() -> assertEquals(7, put.size(), "only the present values get a cell"), () -> assertTrue(put.has("cf", "name", "n")),
                () -> assertTrue(put.has("cf", "presentOptional", "x")), () -> assertFalse(put.has("cf", "jdkOptional")),
                () -> assertFalse(put.has("cf", "jdkOptionalLong")), () -> assertFalse(put.has("cf", "optional")), () -> assertFalse(put.has("cf", "nullable")),
                () -> assertFalse(put.has("cf", "holder")), () -> assertFalse(put.has("cf", "versioned")),
                () -> assertEquals(Arrays.asList(7L), put.get("cf", "versions").stream().map(Cell::getTimestamp).toList()),
                () -> assertTrue(put.has("cf", "versions", 7L, "v7")),
                () -> assertEquals(Arrays.asList(9L), put.get("cf", "byVersion").stream().map(Cell::getTimestamp).toList()),
                () -> assertTrue(put.has("cf", "byVersion", 9L, "v9")), () -> assertEquals(0, put.get("cf", "nullValueColumn").getFirst().getValueLength()),
                () -> assertEquals(10L, put.get("cf", "nullValueColumn").getFirst().getTimestamp()), () -> assertTrue(put.has("nf", "city", "c")),
                () -> assertFalse(put.has("nf", "zip")), () -> assertFalse(put.has("nf", "floor")), () -> assertFalse(put.has("nf", "tag")),
                () -> assertTrue(put.has("nf", "label", 12L, "L")));
    }

    @Test
    public void testCreate_getterOnlyPropertiesWrittenOnlyForEntityClassesAndSuperclasses() {
        final GetterOnlyPlain plain = new GetterOnlyPlain();
        plain.setId("k");
        final GetterOnlyEntity entity = new GetterOnlyEntity();
        entity.setId("k");
        final GetterOnlyPlainSubOfEntity sub = new GetterOnlyPlainSubOfEntity();
        sub.setId("k");

        final AnyPut plainPut = AnyPut.create(plain);
        final AnyPut entityPut = AnyPut.create(entity);
        final AnyPut subPut = AnyPut.create(sub);

        assertAll(() -> assertTrue(plainPut.isEmpty()), () -> assertTrue(entityPut.has("cf", "stored", "s")),
                () -> assertTrue(entityPut.has("cf", "computed", "c")), () -> assertEquals(2, entityPut.size()),
                () -> assertTrue(subPut.has("cf", "stored", "s")), () -> assertTrue(subPut.has("cf", "computed", "c")),
                () -> assertFalse(subPut.has("cf", "own")), () -> assertEquals(2, subPut.size()));
    }

    @Test
    public void testCreate_singleEntity_rejectsHBaseOperationsAndAnyWrappers() {
        assertAll(operationsAndWrappers().stream()
                .flatMap(op -> Stream.<Executable> of(
                        () -> assertTrue(assertThrows(IllegalArgumentException.class, () -> AnyPut.create(op)).getMessage().contains(OPERATION_MESSAGE),
                                op.getClass().getName()),
                        () -> assertTrue(assertThrows(IllegalArgumentException.class, () -> AnyPut.create(op, NamingPolicy.SNAKE_CASE)).getMessage()
                                .contains(OPERATION_MESSAGE), op.getClass().getName()),
                        () -> assertTrue(assertThrows(IllegalArgumentException.class, () -> AnyPut.create(op, Arrays.asList("id"))).getMessage()
                                .contains(OPERATION_MESSAGE), op.getClass().getName()),
                        () -> assertTrue(
                                assertThrows(IllegalArgumentException.class, () -> AnyPut.create(op, (Collection<String>) null, NamingPolicy.CAMEL_CASE))
                                        .getMessage()
                                        .contains(OPERATION_MESSAGE),
                                op.getClass().getName()))));
    }

    @Test
    public void testCreate_entityAnnotatedMapSubclass_rejectedAsEntityButWrittenAsNestedProperty() {
        final EntityMapWithId map = new EntityMapWithId();
        map.setId("k1");
        map.put("name", "n");

        final List<Supplier<?>> calls = Arrays.asList(() -> AnyPut.create(map), () -> AnyPut.create(map, NamingPolicy.SNAKE_CASE),
                () -> AnyPut.create(map, Arrays.asList("name")), () -> AnyPut.create(map, (Collection<String>) null, NamingPolicy.CAMEL_CASE),
                () -> AnyPut.create(Arrays.asList(map)), () -> AnyPut.create(Arrays.asList(map), NamingPolicy.SNAKE_CASE),
                () -> AnyPut.create(Arrays.asList(map), Arrays.asList("name")), () -> AnyPut.toPut(Arrays.asList(map)),
                () -> AnyPut.toPut(Arrays.asList(map), NamingPolicy.SNAKE_CASE));

        final MapPropertyEntity holder = new MapPropertyEntity();
        holder.setId("h1");
        final EntityMapWithId nested = new EntityMapWithId();
        nested.put("city", "c");
        holder.setAttrs(nested);

        assertAll(
                Stream.concat(
                        calls.stream()
                                .map(call -> (Executable) () -> assertTrue(
                                        assertThrows(IllegalArgumentException.class, call::get).getMessage().contains("not one"))),
                        Stream.of(() -> assertThrows(IllegalArgumentException.class, () -> AnyPut.create(new HashMap<>(map))), () -> {
                            final AnyPut put = AnyPut.create(holder);
                            assertEquals(1, put.size());
                            assertTrue(put.has("cf", "attrs"));
                            assertFalse(put.has("cf", "keySet"));
                        })));
    }

    @Test
    public void testCreate_nestedBeanContainersRoundTripUnderEveryLayoutAndNamingPolicy() {
        for (final NamingPolicy namingPolicy : new NamingPolicy[] { NamingPolicy.CAMEL_CASE, NamingPolicy.SNAKE_CASE, NamingPolicy.SCREAMING_SNAKE_CASE }) {
            final OwnFamilies source = new OwnFamilies();
            source.setId("r1");
            source.setInner(newInner());
            source.setUserName("u");
            source.setOther("x");

            final AnyPut put = AnyPut.create(source, namingPolicy);
            final OwnFamilies back = HBaseExecutor.toEntity(toResult(put.val()), OwnFamilies.class);

            assertEquals("r1", back.getId(), namingPolicy.name());
            assertEquals("u", back.getUserName(), namingPolicy.name());
            assertEquals("x", back.getOther(), namingPolicy.name());
            assertInner(namingPolicy.name(), back.getInner());

            final ClassFamily classFamilySource = new ClassFamily();
            classFamilySource.setId("r2");
            classFamilySource.setInner(newInner());
            classFamilySource.setUserName("u");

            final AnyPut classFamilyPut = AnyPut.create(classFamilySource, namingPolicy);
            assertEquals(1, classFamilyPut.numFamilies(), namingPolicy.name());
            assertTrue(classFamilyPut.getFamilyCellMap().containsKey(Bytes.toBytes("cf")), namingPolicy.name());

            final ClassFamily classFamilyBack = HBaseExecutor.toEntity(toResult(classFamilyPut.val()), ClassFamily.class);

            assertEquals("r2", classFamilyBack.getId(), namingPolicy.name());
            assertEquals("u", classFamilyBack.getUserName(), namingPolicy.name());
            assertInner("cf " + namingPolicy.name(), classFamilyBack.getInner());
        }
    }

    @Test
    public void testCreate_genericNestedBeanBoundToHBaseColumn_writtenAsVersionedCellsAndRoundTrips() {
        final AnyPut put = AnyPut.create(newBoxedVersions());

        final List<Cell> one = put.get("one", "value");
        final List<Cell> label = put.get("one", "label");
        final List<Cell> many = put.get("many", "value");
        final List<Cell> byVersion = put.get("byVersion", "value");
        final List<Cell> num = put.get("num", "value");

        assertAll(() -> assertEquals(1, one.size()), () -> assertCell(one.get(0), 5L, "v", "one"), () -> assertEquals(1, label.size()),
                () -> assertCell(label.get(0), HConstants.LATEST_TIMESTAMP, "L", "label"), () -> assertEquals(2, many.size()),
                () -> assertCell(many.get(0), 1L, "a", "many[0]"), () -> assertCell(many.get(1), 2L, "b", "many[1]"), () -> assertEquals(2, byVersion.size()),
                () -> assertCell(byVersion.get(0), 5L, "m5", "byVersion[0]"), () -> assertCell(byVersion.get(1), 6L, "m6", "byVersion[1]"),
                () -> assertEquals(1, num.size()), () -> assertCell(num.get(0), HConstants.LATEST_TIMESTAMP, "7", "num"));

        final BoxedVersions back = HBaseExecutor.toEntity(toResult(put.val()), BoxedVersions.class);
        assertAll(() -> assertEquals("r1", back.getId()), () -> assertEquals(HBaseColumn.valueOf("v", 5L), back.getOne().getValue()),
                () -> assertEquals("L", back.getOne().getLabel()),
                () -> assertEquals(Set.of(HBaseColumn.valueOf("a", 1L), HBaseColumn.valueOf("b", 2L)), new HashSet<>(back.getMany().getValue())),
                () -> assertEquals(Map.of(5L, HBaseColumn.valueOf("m5", 5L), 6L, HBaseColumn.valueOf("m6", 6L)), new HashMap<>(back.getByVersion().getValue())),
                () -> assertEquals(Integer.valueOf(7), back.getNum().getValue()));
    }

    @Test
    public void testCreate_distinctVersionRuns_detectsDuplicateAcrossNonAdjacentRuns() {
        final MultiVersionRunEntity valid = new MultiVersionRunEntity();
        valid.setId("r1");
        valid.setA(Arrays.asList(HBaseColumn.valueOf("a1", 1L), HBaseColumn.valueOf("a2", 2L), HBaseColumn.valueOf("a3", 3L), HBaseColumn.valueOf("a4", 4L),
                HBaseColumn.valueOf("a5", 5L)));
        valid.setB(Arrays.asList(HBaseColumn.valueOf("b1", 1L), HBaseColumn.valueOf("b2", 2L), HBaseColumn.valueOf("b3", 3L), HBaseColumn.valueOf("b4", 4L),
                HBaseColumn.valueOf("b5", 5L)));
        valid.setC(HBaseColumn.valueOf("c1", 99L));

        assertEquals(11, AnyPut.create(valid).size());

        valid.setZ(HBaseColumn.valueOf("a99", 99L));
        assertEquals(12, AnyPut.create(valid).size());

        final MultiVersionRunEntity duplicate = new MultiVersionRunEntity();
        duplicate.setId("r2");
        duplicate.setA(valid.getA());
        duplicate.setB(valid.getB());
        duplicate.setC(valid.getC());
        duplicate.setZ(HBaseColumn.valueOf("dup", 3L));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.create(duplicate));
    }

    @Test
    public void testCreate_collectionOverloads_andEmptyNullHandling() {
        assertThrows(IllegalArgumentException.class, () -> AnyPut.create((Collection<?>) null));
        assertEquals(0, AnyPut.create(Collections.emptyList()).size());

        List<SimpleUser> users = Arrays.asList(new SimpleUser("u1", "A", "a@x"), new SimpleUser("u2", "B", "b@x"));
        List<AnyPut> puts = AnyPut.create(users);
        assertEquals(2, puts.size());
        assertArrayEquals(Bytes.toBytes("u1"), puts.get(0).getRow());
        assertArrayEquals(Bytes.toBytes("u2"), puts.get(1).getRow());

        assertEquals(2, AnyPut.create(users, NamingPolicy.SNAKE_CASE).size());

        List<AnyPut> selected = AnyPut.create(users, Arrays.asList("name"));
        assertEquals(2, selected.size());
        assertTrue(selected.get(0).has("info", "name"));
        assertFalse(selected.get(0).has("info", "email"));

        assertEquals(2, AnyPut.create(users, Arrays.asList("name"), NamingPolicy.CAMEL_CASE).size());

        AnyPut preBuilt = AnyPut.of("pre").addColumn("cf", "q", "v");
        List<AnyPut> mixed = AnyPut.create(Arrays.asList(new SimpleUser("u1", "A", "a@x"), preBuilt));
        assertEquals(2, mixed.size());
        assertSame(preBuilt, mixed.get(1));
    }

    @Test
    public void testCollectionFactories_passNativePutThroughAndRejectOtherOperations() {
        final Put nativePut = new Put(Bytes.toBytes("p1")).addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v"));
        nativePut.setId("op-1");
        nativePut.setDurability(Durability.SKIP_WAL);
        final AnyPut anyPut = AnyPut.of("a1").addColumn("cf", "q", "v");
        final List<Object> mixed = Arrays.asList(new SimpleUser("u1", "n", "e"), nativePut, anyPut);

        final List<Function<List<?>, List<AnyPut>>> factories = Arrays.asList(AnyPut::create, l -> AnyPut.create(l, NamingPolicy.SNAKE_CASE),
                l -> AnyPut.create(l, Arrays.asList("name")), l -> AnyPut.create(l, Arrays.asList("name"), NamingPolicy.SNAKE_CASE));
        final List<Function<List<?>, List<Put>>> toPuts = Arrays.asList(AnyPut::toPut, l -> AnyPut.toPut(l, NamingPolicy.SNAKE_CASE));

        assertAll(Stream.concat(factories.stream().map(factory -> (Executable) () -> {
            final List<AnyPut> puts = factory.apply(mixed);

            assertEquals(3, puts.size());
            assertArrayEquals(Bytes.toBytes("u1"), puts.get(0).getRow());
            assertSame(nativePut, puts.get(1).val());
            assertEquals(Durability.SKIP_WAL, puts.get(1).getDurability());
            assertEquals(1, puts.get(1).size());
            assertSame(anyPut, puts.get(2));

            for (final Object op : operationsAndWrappers()) {
                if (!(op instanceof Put) && !(op instanceof AnyPut)) {
                    assertTrue(assertThrows(IllegalArgumentException.class, () -> factory.apply(Arrays.asList(op))).getMessage().contains(OPERATION_MESSAGE),
                            op.getClass().getName());
                }
            }
        }), toPuts.stream().map(toPut -> (Executable) () -> {
            final List<Put> puts = toPut.apply(mixed);

            assertEquals(3, puts.size());
            assertArrayEquals(Bytes.toBytes("u1"), puts.get(0).getRow());
            assertSame(nativePut, puts.get(1));
            assertSame(anyPut.val(), puts.get(2));

            for (final Object op : operationsAndWrappers()) {
                if (!(op instanceof Put) && !(op instanceof AnyPut)) {
                    assertTrue(assertThrows(IllegalArgumentException.class, () -> toPut.apply(Arrays.asList(op))).getMessage().contains(OPERATION_MESSAGE),
                            op.getClass().getName());
                }
            }
        })));
    }

    // val()

    @Test
    public void testVal_returnsConsistentUnderlyingPut() {
        AnyPut put = AnyPut.of("row");
        Put underlying = put.val();
        assertNotNull(underlying);
        assertArrayEquals(Bytes.toBytes("row"), underlying.getRow());
        assertSame(underlying, put.val());
    }

    // Inherited setters & accessors

    @Test
    public void testInheritedMutationSettersAndAccessors() throws Exception {
        AnyPut put = AnyPut.of("the-row-key");
        assertArrayEquals(Bytes.toBytes("the-row-key"), put.getRow());
        assertTrue(put.isEmpty());
        assertEquals(0, put.size());
        assertEquals(0, put.numFamilies());
        assertEquals(0, put.get("missing-cf", "missing-q").size());
        List<UUID> initialClusterIds = put.getClusterIds();
        if (initialClusterIds != null) {
            assertEquals(0, initialClusterIds.size());
        }

        assertSame(put, put.setTimestamp(12345L));
        assertEquals(12345L, put.getTimestamp());

        assertSame(put, put.setTTL(86_400_000L));
        assertEquals(86_400_000L, put.getTTL());

        assertSame(put, put.setClusterIds(Arrays.asList(UUID.randomUUID())));
        assertEquals(1, put.getClusterIds().size());

        put.addColumn("cf1", "q1", "v1").addColumn("cf2", "q2", "v2");
        assertFalse(put.isEmpty());
        assertEquals(2, put.getFamilyCellMap().size());
        assertNotNull(put.getFingerprint());
        assertFalse(put.has("cf1", "missing"));
        assertFalse(put.has(Bytes.toBytes("cf1"), Bytes.toBytes("missing")));
        assertTrue(put.has(Bytes.toBytes("cf1"), Bytes.toBytes("q1"), Bytes.toBytes("v1")));

        int count = 0;
        CellScanner scanner = put.cellScanner();
        while (scanner.advance()) {
            count++;
        }
        assertEquals(2, count);
        assertEquals(0, AnyPut.of("k").val().compareTo(AnyPut.of("k").val()));
    }

    @Test
    public void testSetAttribute_nullNameThrowsIae() {
        final AnyPut put = AnyPut.of("row");
        assertThrows(IllegalArgumentException.class, () -> put.setAttribute(null, Bytes.toBytes("v")));
        assertThrows(IllegalArgumentException.class, () -> put.setAttribute(null, "v"));
    }

    // addColumn

    @Test
    public void testAddColumn_stringAndByteArrayAndByteBufferOverloads() {
        AnyPut put = AnyPut.of("row");
        assertSame(put, put.addColumn("cf1", "q1", "v1").addColumn("cf1", "q2", "v2").addColumn("cf2", "q3", "v3"));
        assertEquals(3, put.size());
        assertEquals(2, put.numFamilies());
        assertArrayEquals(Bytes.toBytes("v1"), CellUtil.cloneValue(put.get("cf1", "q1").get(0)));
        assertArrayEquals(Bytes.toBytes("v2"), CellUtil.cloneValue(put.get("cf1", "q2").get(0)));
        assertArrayEquals(Bytes.toBytes("v3"), CellUtil.cloneValue(put.get("cf2", "q3").get(0)));

        AnyPut stamped = AnyPut.of("row").addColumn("cf", "q", 42L, "v");
        assertTrue(stamped.has("cf", "q", 42L));
        assertTrue(stamped.has("cf", "q", 42L, "v"));

        byte[] fam = Bytes.toBytes("cf");
        byte[] qual = Bytes.toBytes("q");
        byte[] val = Bytes.toBytes("v");
        AnyPut byBytes = AnyPut.of("row").addColumn(fam, qual, val);
        assertTrue(byBytes.has(fam, qual));
        assertTrue(byBytes.has(fam, qual, val));

        AnyPut byBytesTs = AnyPut.of("row").addColumn(fam, qual, 100L, val);
        assertTrue(byBytesTs.has(fam, qual, 100L));
        assertTrue(byBytesTs.has(fam, qual, 100L, val));

        ByteBuffer qualBuf = ByteBuffer.wrap(Bytes.toBytes("q"));
        ByteBuffer valBuf = ByteBuffer.wrap(Bytes.toBytes("v"));
        AnyPut byBuffer = AnyPut.of("row").addColumn(fam, qualBuf, 7L, valBuf);
        assertTrue(byBuffer.has(fam, qual, 7L));
        assertEquals(qualBuf.limit(), qualBuf.position());
        assertEquals(valBuf.limit(), valBuf.position());
    }

    @Test
    public void testAddColumn_nonStringNullAndDuplicateCoordinate() {
        AnyPut numeric = AnyPut.of("row").addColumn("cf", "q", 12345);
        assertTrue(numeric.has("cf", "q"));
        Cell c = numeric.get("cf", "q").get(0);
        assertEquals("12345", new String(c.getValueArray(), c.getValueOffset(), c.getValueLength()));

        AnyPut withNull = assertDoesNotThrow(() -> AnyPut.of("row").addColumn("cf", "q", (Object) null));
        assertEquals(1, withNull.size());

        AnyPut dup = AnyPut.of("row", 100L).addColumn("cf", "q", "first").addColumn("cf", "q", "second");
        assertEquals(2, dup.size());
        assertEquals(2, dup.get("cf", "q").size());
    }

    @Test
    public void testAddColumn_invalidFamiliesRejectedBeforeAddingCellsOrReadingBuffers() throws Exception {
        final AnyPut put = AnyPut.of("row").addColumn("cf", "q", "v");
        final ByteBuffer qualifier = ByteBuffer.wrap(Bytes.toBytes("q"));
        final ByteBuffer value = ByteBuffer.wrap(Bytes.toBytes("v"));
        for (final String name : new String[] { null, "", "\u00e9".repeat(64) }) {
            final byte[] family = name == null ? null : Bytes.toBytes(name);
            assertThrows(IllegalArgumentException.class, () -> put.addColumn(name, "q", "x"));
            assertThrows(IllegalArgumentException.class, () -> put.addColumn(name, "q", 5L, "x"));
            assertThrows(IllegalArgumentException.class, () -> put.addColumn(family, Bytes.toBytes("q"), Bytes.toBytes("x")));
            assertThrows(IllegalArgumentException.class, () -> put.addColumn(family, Bytes.toBytes("q"), 5L, Bytes.toBytes("x")));
            assertThrows(IllegalArgumentException.class, () -> put.addColumn(family, qualifier, 5L, value));
        }

        assertEquals(0, qualifier.position());
        assertEquals(0, value.position());
        assertEquals(1, put.size());
        final MutationProto proto = ProtobufUtil.toMutation(MutationType.PUT, put.val());
        assertEquals(1, proto.getColumnValueCount());
        assertArrayEquals(Bytes.toBytes("cf"), proto.getColumnValue(0).getFamily().toByteArray());
    }

    @Test
    public void testAddColumn_failedFamilyAddLeavesOnlyValidCellsInBatch() throws Exception {
        final AnyPut builder = AnyPut.of("row");
        assertThrows(IllegalArgumentException.class, () -> builder.addColumn((String) null, "q", "v"));
        final Put put = builder.addColumn("cf", "q", "v").val();

        final MutationProto proto = ProtobufUtil.toMutationNoData(MutationType.PUT, put);
        assertEquals(1, proto.getAssociatedCellCount());
        assertEquals(0, proto.getColumnValueCount());

        final Codec codec = new KeyValueCodec();
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final Codec.Encoder encoder = codec.getEncoder(out);
        final CellScanner cells = put.cellScanner();
        while (cells.advance()) {
            encoder.write(cells.current());
        }
        encoder.flush();

        final Codec.Decoder decoder = codec.getDecoder(new ByteArrayInputStream(out.toByteArray()));
        assertTrue(decoder.advance());
        final Cell decoded = decoder.current();
        assertEquals(2, decoded.getFamilyLength());
        assertArrayEquals(Bytes.toBytes("cf"), CellUtil.cloneFamily(decoded));
        assertArrayEquals(Bytes.toBytes("q"), CellUtil.cloneQualifier(decoded));
        assertArrayEquals(Bytes.toBytes("v"), CellUtil.cloneValue(decoded));
        assertArrayEquals(Bytes.toBytes("row"), CellUtil.cloneRow(decoded));
        assertFalse(decoder.advance());
    }

    @Test
    public void testAddColumn_failedAddLeavesNoEmptyFamily() {
        final String longFamily = "f".repeat(128);
        final byte[] longFamilyBytes = Bytes.toBytes(longFamily);
        final byte[] q = Bytes.toBytes("q");
        final byte[] v = Bytes.toBytes("v");

        final List<Consumer<AnyPut>> failingAdds = Arrays.asList(put -> put.addColumn(longFamily, "q", "v"), put -> put.addColumn(longFamily, "q", 5L, "v"),
                put -> put.addColumn(longFamilyBytes, q, v), put -> put.addColumn(longFamilyBytes, q, 5L, v),
                put -> put.addColumn(longFamilyBytes, ByteBuffer.wrap(q), 5L, ByteBuffer.wrap(v)));

        final List<Executable> checks = new ArrayList<>();

        for (final Consumer<AnyPut> failingAdd : failingAdds) {
            checks.add(() -> {
                final AnyPut put = AnyPut.of("r");
                assertThrows(IllegalArgumentException.class, () -> failingAdd.accept(put));
                assertTrue(put.isEmpty());
                assertEquals(0, put.numFamilies());

                put.addColumn("cf", "q", "v");
                assertEquals(1, put.numFamilies());
                assertEquals(1, put.size());
            });

            checks.add(() -> {
                final AnyPut put = AnyPut.of("r").addColumn("cf", "q", "v");
                put.getFamilyCellMap().put(longFamilyBytes, new ArrayList<>());
                assertThrows(IllegalArgumentException.class, () -> failingAdd.accept(put));
                assertEquals(2, put.numFamilies());
                assertTrue(put.getFamilyCellMap().containsKey(longFamilyBytes));
                assertEquals(1, put.size());
            });
        }

        checks.add(() -> {
            final ByteBuffer qualifier = ByteBuffer.wrap(q);
            final ByteBuffer value = ByteBuffer.wrap(v);
            final AnyPut put = AnyPut.of("r");
            assertThrows(IllegalArgumentException.class, () -> put.addColumn(longFamilyBytes, qualifier, 5L, value));
            assertEquals(0, qualifier.position());
            assertEquals(0, value.position());
        });

        assertAll(checks);
    }

    @Test
    public void testAddColumn_failedAddOnOversizedNativeRowLeavesNoEmptyFamily() {
        final byte[] cf = Bytes.toBytes("cf");
        final byte[] q = Bytes.toBytes("q");
        final List<Consumer<AnyPut>> adders = List.of(put -> put.addColumn("cf", "q", "v"), put -> put.addColumn("cf", "q", 5L, "v"),
                put -> put.addColumn(cf, q, Bytes.toBytes("v")), put -> put.addColumn(cf, q, 5L, Bytes.toBytes("v")));

        for (int i = 0; i < adders.size(); i++) {
            final AnyPut put = AnyPut.of(new Put(new byte[HConstants.MAX_ROW_LENGTH + 1], 1L, new TreeMap<>(Bytes.BYTES_COMPARATOR)));
            final Consumer<AnyPut> adder = adders.get(i);
            assertThrows(IllegalArgumentException.class, () -> adder.accept(put));
            assertTrue(put.isEmpty(), "adder #" + i);
        }
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testAddColumn_cleanupDoesNotPreemptHBaseArgumentChecks() {
        final byte[] q = Bytes.toBytes("q");
        final byte[] v = Bytes.toBytes("v");
        final List<Consumer<AnyPut>> negativeTsAdds = Arrays.asList(put -> put.addColumn("cf", "q", -1L, "v"),
                put -> put.addColumn(Bytes.toBytes("cf"), q, -1L, v), put -> put.addColumn(Bytes.toBytes("cf"), ByteBuffer.wrap(q), -1L, ByteBuffer.wrap(v)));

        assertAll(negativeTsAdds.stream().map(add -> (Executable) () -> {
            final AnyPut put = AnyPut.of("r");
            put.val().setFamilyCellMap(new TreeMap<>());
            assertThrows(IllegalArgumentException.class, () -> add.accept(put));
            assertTrue(put.isEmpty());
        }));
    }

    @Test
    public void testAddColumn_validatesFamilyAndTimestampBeforeConvertingValue() {
        final Object explodingValue = new Object() {
            @Override
            public String toString() {
                throw new AssertionError("value should not be converted when family or timestamp is invalid");
            }
        };
        final AnyPut put = AnyPut.of("row");
        assertThrows(IllegalArgumentException.class, () -> put.addColumn((String) null, "q", explodingValue));
        assertThrows(IllegalArgumentException.class, () -> put.addColumn("", "q", explodingValue));
        assertThrows(IllegalArgumentException.class, () -> put.addColumn("f".repeat(128), "q", explodingValue));
        assertThrows(IllegalArgumentException.class, () -> put.addColumn((String) null, "q", 1L, explodingValue));
        assertThrows(IllegalArgumentException.class, () -> put.addColumn("cf", "q", -1L, explodingValue));
    }

    @Test
    public void testAddColumn_negativeDefaultTimestampOfCopiedOrWrappedPutRejectedByNoTimestampOverloads() {
        final List<Supplier<AnyPut>> sources = List.of(() -> AnyPut.of(negativeTimestampPut()), () -> AnyPut.create(List.of(negativeTimestampPut())).get(0),
                () -> AnyPut.create(List.of(negativeTimestampPut()), NamingPolicy.SNAKE_CASE).get(0),
                () -> AnyPut.create(List.of(negativeTimestampPut()), List.of("name")).get(0),
                () -> AnyPut.create(List.of(negativeTimestampPut()), List.of("name"), NamingPolicy.SNAKE_CASE).get(0));

        final List<Consumer<AnyPut>> noTimestampAdders = List.of(p -> p.addColumn("f", "q", "v"),
                p -> p.addColumn(Bytes.toBytes("f"), Bytes.toBytes("q"), Bytes.toBytes("v")));

        final List<Executable> checks = new ArrayList<>();

        for (int i = 0; i < sources.size(); i++) {
            final Supplier<AnyPut> source = sources.get(i);
            final String msg = "source " + i;

            checks.add(() -> assertEquals(-1L, source.get().getTimestamp(), msg));

            for (final Consumer<AnyPut> adder : noTimestampAdders) {
                checks.add(() -> {
                    final AnyPut put = source.get();
                    final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> adder.accept(put), msg);

                    assertTrue(e.getMessage().contains("Timestamp cannot be negative"), msg + ": " + e.getMessage());
                    assertEquals(0, put.numFamilies(), msg);
                    assertTrue(put.isEmpty(), msg);
                });
            }

            checks.add(() -> assertEquals(1, source.get().addColumn("f", "q", 5L, "v").size(), msg));
            checks.add(() -> assertEquals(1, source.get().addColumn(Bytes.toBytes("f"), Bytes.toBytes("q"), 5L, Bytes.toBytes("v")).size(), msg));
        }

        assertAll(checks);
    }

    // add(Cell)

    @Test
    public void testAdd_cell_returnsSelfAndRejectsNull() throws Exception {
        byte[] row = Bytes.toBytes("row");
        Cell cell = new KeyValue(row, Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v"));
        AnyPut put = AnyPut.of("row");
        assertThrows(IllegalArgumentException.class, () -> put.add((Cell) null));
        assertEquals(0, put.size());

        AnyPut returned = put.add(cell);
        assertSame(put, returned);
        assertTrue(put.has("cf", "q"));
    }

    @Test
    public void testAdd_cellRejectsDeleteMarkerAndOversizedFamilyWhilePreservingWrongRowPrecedence() {
        final byte[] row = Bytes.toBytes("row");
        final Cell deleteMarker = new KeyValue(row, Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L, KeyValue.Type.DeleteColumn);
        final Cell wrongRowDelete = new KeyValue(Bytes.toBytes("other"), Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L, KeyValue.Type.DeleteFamily);

        final AnyPut put = AnyPut.of(row);
        assertThrows(IllegalArgumentException.class, () -> put.add(deleteMarker));
        assertTrue(put.isEmpty());
        assertThrows(WrongRowIOException.class, () -> put.add(wrongRowDelete));

        final Cell oversizedFamily = new KeyValue(row, Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L, Bytes.toBytes("v")) {
            @Override
            public byte getFamilyLength() {
                return (byte) 128;
            }
        };
        final IllegalArgumentException familyEx = assertThrows(IllegalArgumentException.class, () -> put.add(oversizedFamily));
        assertEquals("Family > " + Byte.MAX_VALUE, familyEx.getMessage());

        final Cell wrongRowOversized = new KeyValue(Bytes.toBytes("other"), Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L, Bytes.toBytes("v")) {
            @Override
            public byte getFamilyLength() {
                return (byte) 128;
            }
        };
        assertThrows(WrongRowIOException.class, () -> put.add(wrongRowOversized));
    }

    // hashCode / equals / toString

    @Test
    public void testHashCode_equals_andToString() {
        AnyPut p1 = AnyPut.of("row").addColumn("cf", "q", "v");
        AnyPut p2 = AnyPut.of("row");
        AnyPut other = AnyPut.of("row-b");

        assertEquals(p1.val().hashCode(), p1.hashCode());
        assertEquals(p1, p1);
        assertEquals(p1.val().equals(p2.val()), p1.equals(p2));
        assertFalse(p1.equals(other));
        assertFalse(p1.equals("not an AnyPut"));
        assertFalse(p1.equals(null));
        assertNotNull(p1.toString());
    }

    // toPut(Collection)

    @Test
    public void testToPut_collectionAndNamingPolicy() {
        SimpleUser user = new SimpleUser("u1", "Alice", "alice@x");
        AnyPut anyPut = AnyPut.of("p1").addColumn("cf", "q", "v");
        List<Put> puts = AnyPut.toPut(Arrays.asList(user, anyPut));
        assertEquals(2, puts.size());
        assertArrayEquals(Bytes.toBytes("u1"), puts.get(0).getRow());
        assertSame(anyPut.val(), puts.get(1));

        List<Put> withPolicy = AnyPut.toPut(Arrays.asList(user), NamingPolicy.CAMEL_CASE);
        assertEquals(1, withPolicy.size());
        assertArrayEquals(Bytes.toBytes("u1"), withPolicy.get(0).getRow());

        assertEquals(0, AnyPut.toPut(Collections.emptyList()).size());
        assertThrows(IllegalArgumentException.class, () -> AnyPut.toPut(null));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.toPut(null, NamingPolicy.CAMEL_CASE));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.toPut(Arrays.asList(user), (NamingPolicy) null));
    }

    // Helpers

    private static Result toResult(final Put put) {
        final List<Cell> cells = new ArrayList<>();
        put.getFamilyCellMap().values().forEach(cells::addAll);
        cells.sort(CellComparator.getInstance());
        return Result.create(cells);
    }

    private static Put negativeTimestampPut() {
        return new Put(Bytes.toBytes("row"), -1L, new TreeMap<>(Bytes.BYTES_COMPARATOR));
    }

    private static List<String> qualifiers(final AnyPut put) {
        return put.val()
                .getFamilyCellMap()
                .get(Bytes.toBytes("cf"))
                .stream()
                .map(cell -> Bytes.toString(cell.getQualifierArray(), cell.getQualifierOffset(), cell.getQualifierLength()))
                .toList();
    }

    private static List<Object> operationsAndWrappers() {
        final byte[] row = Bytes.toBytes("r1");
        final Put putWithId = new Put(row);
        putWithId.setId("op-1");

        return Arrays.asList(new Put(row), putWithId, new Get(row), new Delete(row), new Increment(row), new Append(row), new Scan(), new RowMutations(row),
                AnyPut.of("r1"), AnyDelete.of("r1"), AnyGet.of("r1"), AnyScan.create(), AnyIncrement.of("r1"), AnyAppend.of("r1"), AnyRowMutations.of("r1"));
    }

    private static Inner newInner() {
        final Inner inner = new Inner();
        inner.setA("A");
        inner.setRaw(new byte[] { 1, 2, (byte) 0xFF });
        inner.setQueue(new ArrayBlockingQueue<>(4, false, List.of(HBaseColumn.valueOf("q1", 1L), HBaseColumn.valueOf("q2", 2L))));

        final Map<Long, HBaseColumn<String>> byVersion = new TreeMap<>();
        byVersion.put(5L, HBaseColumn.valueOf("m5", 5L));
        byVersion.put(6L, HBaseColumn.valueOf("m6", 6L));
        inner.setByVersion(byVersion);
        inner.setOne(HBaseColumn.valueOf(7, 9L));
        inner.setOpt(Optional.of("o"));

        return inner;
    }

    private static void assertInner(final String msg, final Inner inner) {
        assertNotNull(inner, msg);
        assertEquals("A", inner.getA(), msg);
        assertArrayEquals(new byte[] { 1, 2, (byte) 0xFF }, inner.getRaw(), msg);
        assertInstanceOf(ArrayBlockingQueue.class, inner.getQueue(), msg);
        assertEquals(List.of(HBaseColumn.valueOf("q2", 2L), HBaseColumn.valueOf("q1", 1L)), new ArrayList<>(inner.getQueue()), msg);
        assertEquals(2, inner.getByVersion().size(), msg);
        assertEquals("m5", inner.getByVersion().get(5L).value(), msg);
        assertEquals("m6", inner.getByVersion().get(6L).value(), msg);
        assertEquals(HBaseColumn.valueOf(7, 9L), inner.getOne(), msg);
        assertEquals(Optional.of("o"), inner.getOpt(), msg);
    }

    private static BoxedVersions newBoxedVersions() {
        final BoxedVersions entity = new BoxedVersions();
        entity.setId("r1");

        final Box<HBaseColumn<String>> one = new Box<>();
        one.setValue(HBaseColumn.valueOf("v", 5L));
        one.setLabel("L");
        entity.setOne(one);

        final Box<List<HBaseColumn<String>>> many = new Box<>();
        many.setValue(List.of(HBaseColumn.valueOf("a", 1L), HBaseColumn.valueOf("b", 2L)));
        entity.setMany(many);

        final Map<Long, HBaseColumn<String>> versions = new TreeMap<>();
        versions.put(5L, HBaseColumn.valueOf("m5", 5L));
        versions.put(6L, HBaseColumn.valueOf("m6", 6L));
        final Box<Map<Long, HBaseColumn<String>>> byVersion = new Box<>();
        byVersion.setValue(versions);
        entity.setByVersion(byVersion);

        final Box<Integer> num = new Box<>();
        num.setValue(7);
        entity.setNum(num);

        return entity;
    }

    private static void assertCell(final Cell cell, final long expectedTimestamp, final String expectedValue, final String msg) {
        assertEquals(expectedTimestamp, cell.getTimestamp(), msg);
        assertEquals(expectedValue, Bytes.toString(CellUtil.cloneValue(cell)), msg);
    }

    // Fixtures

    @ColumnFamily("info")
    public static class SimpleUser {
        @Id
        private String userId;
        private String name;
        private String email;

        public SimpleUser() {
        }

        public SimpleUser(final String userId, final String name, final String email) {
            this.userId = userId;
            this.name = name;
            this.email = email;
        }

        public String getUserId() {
            return userId;
        }

        public void setUserId(final String userId) {
            this.userId = userId;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public String getEmail() {
            return email;
        }

        public void setEmail(final String email) {
            this.email = email;
        }
    }

    public static class UserWithCustomColumn {
        @Id
        private String id;
        @Column("user_name")
        @ColumnFamily("profile")
        private String name;

        public UserWithCustomColumn() {
        }

        public UserWithCustomColumn(final String id, final String name) {
            this.id = id;
            this.name = name;
        }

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

    @ColumnFamily
    public static class UserWithDefaultColumnFamilyAnnotation {
        @Id
        private String id;
        private String name;

        public UserWithDefaultColumnFamilyAnnotation() {
        }

        public UserWithDefaultColumnFamilyAnnotation(final String id, final String name) {
            this.id = id;
            this.name = name;
        }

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

    public static class NoRowKeyEntity {
        private String label;

        public NoRowKeyEntity() {
        }

        public NoRowKeyEntity(final String label) {
            this.label = label;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    @ColumnFamily("cf")
    public static class Account {
        @Id
        private String id;
        private String firstName;
        private String email;

        public Account() {
        }

        Account(final String id, final String firstName, final String email) {
            this.id = id;
            this.firstName = firstName;
            this.email = email;
        }

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getFirstName() {
            return firstName;
        }

        public void setFirstName(final String firstName) {
            this.firstName = firstName;
        }

        public String getEmail() {
            return email;
        }

        public void setEmail(final String email) {
            this.email = email;
        }
    }

    public static class PublicFieldAddress {
        public String street;
        public String city;
    }

    public static class EntityWithPublicFieldProperty {
        @Id
        private String id;
        public String nickname;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }
    }

    public static class EntityWithPublicFieldNestedBean {
        @Id
        private String id;
        private PublicFieldAddress address;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public PublicFieldAddress getAddress() {
            return address;
        }

        public void setAddress(final PublicFieldAddress address) {
            this.address = address;
        }
    }

    @ColumnFamily("cf")
    public static class EmptyWrapperEntity {
        @Id
        private String id;
        private String name;
        private Optional<String> jdkOptional;
        private OptionalLong jdkOptionalLong;
        private com.landawn.abacus.util.u.Optional<String> optional;
        private Nullable<String> nullable;
        private Holder<String> holder;
        private Optional<String> presentOptional;
        private HBaseColumn<Optional<String>> versioned;
        private List<HBaseColumn<Optional<String>>> versions;
        private Map<Long, HBaseColumn<Nullable<String>>> byVersion;
        private HBaseColumn<String> nullValueColumn;
        @ColumnFamily("nf")
        private EmptyWrapperNested nested;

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

        public Optional<String> getJdkOptional() {
            return jdkOptional;
        }

        public void setJdkOptional(final Optional<String> jdkOptional) {
            this.jdkOptional = jdkOptional;
        }

        public OptionalLong getJdkOptionalLong() {
            return jdkOptionalLong;
        }

        public void setJdkOptionalLong(final OptionalLong jdkOptionalLong) {
            this.jdkOptionalLong = jdkOptionalLong;
        }

        public com.landawn.abacus.util.u.Optional<String> getOptional() {
            return optional;
        }

        public void setOptional(final com.landawn.abacus.util.u.Optional<String> optional) {
            this.optional = optional;
        }

        public Nullable<String> getNullable() {
            return nullable;
        }

        public void setNullable(final Nullable<String> nullable) {
            this.nullable = nullable;
        }

        public Holder<String> getHolder() {
            return holder;
        }

        public void setHolder(final Holder<String> holder) {
            this.holder = holder;
        }

        public Optional<String> getPresentOptional() {
            return presentOptional;
        }

        public void setPresentOptional(final Optional<String> presentOptional) {
            this.presentOptional = presentOptional;
        }

        public HBaseColumn<Optional<String>> getVersioned() {
            return versioned;
        }

        public void setVersioned(final HBaseColumn<Optional<String>> versioned) {
            this.versioned = versioned;
        }

        public List<HBaseColumn<Optional<String>>> getVersions() {
            return versions;
        }

        public void setVersions(final List<HBaseColumn<Optional<String>>> versions) {
            this.versions = versions;
        }

        public Map<Long, HBaseColumn<Nullable<String>>> getByVersion() {
            return byVersion;
        }

        public void setByVersion(final Map<Long, HBaseColumn<Nullable<String>>> byVersion) {
            this.byVersion = byVersion;
        }

        public HBaseColumn<String> getNullValueColumn() {
            return nullValueColumn;
        }

        public void setNullValueColumn(final HBaseColumn<String> nullValueColumn) {
            this.nullValueColumn = nullValueColumn;
        }

        public EmptyWrapperNested getNested() {
            return nested;
        }

        public void setNested(final EmptyWrapperNested nested) {
            this.nested = nested;
        }
    }

    public static class EmptyWrapperNested {
        private String city;
        private Optional<String> zip;
        private Nullable<Integer> floor;
        private HBaseColumn<com.landawn.abacus.util.u.Optional<String>> tag;
        private HBaseColumn<com.landawn.abacus.util.u.Optional<String>> label;

        public String getCity() {
            return city;
        }

        public void setCity(final String city) {
            this.city = city;
        }

        public Optional<String> getZip() {
            return zip;
        }

        public void setZip(final Optional<String> zip) {
            this.zip = zip;
        }

        public Nullable<Integer> getFloor() {
            return floor;
        }

        public void setFloor(final Nullable<Integer> floor) {
            this.floor = floor;
        }

        public HBaseColumn<com.landawn.abacus.util.u.Optional<String>> getTag() {
            return tag;
        }

        public void setTag(final HBaseColumn<com.landawn.abacus.util.u.Optional<String>> tag) {
            this.tag = tag;
        }

        public HBaseColumn<com.landawn.abacus.util.u.Optional<String>> getLabel() {
            return label;
        }

        public void setLabel(final HBaseColumn<com.landawn.abacus.util.u.Optional<String>> label) {
            this.label = label;
        }
    }

    @ColumnFamily("cf")
    public static class WrapperRowKeyEntity {
        @Id
        private Optional<String> id;
        private String name;

        public Optional<String> getId() {
            return id;
        }

        public void setId(final Optional<String> id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    @Entity
    @ColumnFamily("cf")
    public static class EntityMapWithId extends HashMap<String, Object> {
        private static final long serialVersionUID = 1L;
        private String id;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }
    }

    @ColumnFamily("cf")
    public static class MapPropertyEntity {
        @Id
        private String id;
        private EntityMapWithId attrs;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public EntityMapWithId getAttrs() {
            return attrs;
        }

        public void setAttrs(final EntityMapWithId attrs) {
            this.attrs = attrs;
        }
    }

    @ColumnFamily("cf")
    public static class GetterOnlyPlain {
        @Id
        private String id;
        private final String stored = "s";

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getStored() {
            return stored;
        }

        public String getComputed() {
            return "c";
        }
    }

    @Entity
    @ColumnFamily("cf")
    public static class GetterOnlyEntity {
        @Id
        private String id;
        private final String stored = "s";

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getStored() {
            return stored;
        }

        public String getComputed() {
            return "c";
        }
    }

    @ColumnFamily("cf")
    public static class GetterOnlyPlainSubOfEntity extends GetterOnlyEntity {
        private final String own = "o";

        public String getOwn() {
            return own;
        }
    }

    public static class Inner {
        private String a;
        private byte[] raw;
        private ArrayBlockingQueue<HBaseColumn<String>> queue;
        private Map<Long, HBaseColumn<String>> byVersion;
        private HBaseColumn<Integer> one;
        private Optional<String> opt;

        public String getA() {
            return a;
        }

        public void setA(final String a) {
            this.a = a;
        }

        public byte[] getRaw() {
            return raw;
        }

        public void setRaw(final byte[] raw) {
            this.raw = raw;
        }

        public ArrayBlockingQueue<HBaseColumn<String>> getQueue() {
            return queue;
        }

        public void setQueue(final ArrayBlockingQueue<HBaseColumn<String>> queue) {
            this.queue = queue;
        }

        public Map<Long, HBaseColumn<String>> getByVersion() {
            return byVersion;
        }

        public void setByVersion(final Map<Long, HBaseColumn<String>> byVersion) {
            this.byVersion = byVersion;
        }

        public HBaseColumn<Integer> getOne() {
            return one;
        }

        public void setOne(final HBaseColumn<Integer> one) {
            this.one = one;
        }

        public Optional<String> getOpt() {
            return opt;
        }

        public void setOpt(final Optional<String> opt) {
            this.opt = opt;
        }
    }

    public static class OwnFamilies {
        @Id
        private String id;
        private Inner inner;
        private String userName;
        @Column("ux")
        private String other;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public Inner getInner() {
            return inner;
        }

        public void setInner(final Inner inner) {
            this.inner = inner;
        }

        public String getUserName() {
            return userName;
        }

        public void setUserName(final String userName) {
            this.userName = userName;
        }

        public String getOther() {
            return other;
        }

        public void setOther(final String other) {
            this.other = other;
        }
    }

    @ColumnFamily("cf")
    public static class ClassFamily {
        @Id
        private String id;
        private Inner inner;
        private String userName;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public Inner getInner() {
            return inner;
        }

        public void setInner(final Inner inner) {
            this.inner = inner;
        }

        public String getUserName() {
            return userName;
        }

        public void setUserName(final String userName) {
            this.userName = userName;
        }
    }

    public static class Box<T> {
        private T value;
        private String label;

        public T getValue() {
            return value;
        }

        public void setValue(final T value) {
            this.value = value;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    public static class BoxedVersions {
        @Id
        private String id;
        private Box<HBaseColumn<String>> one;
        private Box<List<HBaseColumn<String>>> many;
        private Box<Map<Long, HBaseColumn<String>>> byVersion;
        private Box<Integer> num;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public Box<HBaseColumn<String>> getOne() {
            return one;
        }

        public void setOne(final Box<HBaseColumn<String>> one) {
            this.one = one;
        }

        public Box<List<HBaseColumn<String>>> getMany() {
            return many;
        }

        public void setMany(final Box<List<HBaseColumn<String>>> many) {
            this.many = many;
        }

        public Box<Map<Long, HBaseColumn<String>>> getByVersion() {
            return byVersion;
        }

        public void setByVersion(final Box<Map<Long, HBaseColumn<String>>> byVersion) {
            this.byVersion = byVersion;
        }

        public Box<Integer> getNum() {
            return num;
        }

        public void setNum(final Box<Integer> num) {
            this.num = num;
        }
    }

    @ColumnFamily("cf")
    public static class MultiVersionRunEntity {
        @Id
        private String id;
        private List<HBaseColumn<String>> a;
        private List<HBaseColumn<String>> b;
        private HBaseColumn<String> c;
        @Column(name = "a")
        private HBaseColumn<String> z;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public List<HBaseColumn<String>> getA() {
            return a;
        }

        public void setA(final List<HBaseColumn<String>> a) {
            this.a = a;
        }

        public List<HBaseColumn<String>> getB() {
            return b;
        }

        public void setB(final List<HBaseColumn<String>> b) {
            this.b = b;
        }

        public HBaseColumn<String> getC() {
            return c;
        }

        public void setC(final HBaseColumn<String> c) {
            this.c = c;
        }

        public HBaseColumn<String> getZ() {
            return z;
        }

        public void setZ(final HBaseColumn<String> z) {
            this.z = z;
        }
    }
}
