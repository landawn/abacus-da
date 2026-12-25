/*
 * Copyright (c) 2025, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static com.landawn.abacus.da.hbase.HBaseTestFixtures.executorFor;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Append;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Increment;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.ipc.CoprocessorRpcChannel;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.da.hbase.HBaseExecutor.HBaseMapper;
import com.landawn.abacus.da.hbase.HBaseTestFixtures.Profile;
import com.landawn.abacus.da.hbase.annotation.ColumnFamily;
import com.landawn.abacus.util.Beans;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.u;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.NoArgsConstructor;

/**
 * Unit tests for {@link HBaseMapper}, ordered to mirror {@link HBaseMapper}.
 */
public class HBaseMapperTest extends TestBase {

    // --- Construction, metadata & naming policy ---

    @Test
    public void testMapper_constructionMetadataAndValidation() throws Exception {
        final Mocks m = new Mocks();
        assertNotNull(m.mapper);

        final IllegalArgumentException missingTable = assertThrows(IllegalArgumentException.class, () -> m.executor.mapper(UserWithoutTable.class));
        assertTrue(
                missingTable.getMessage().startsWith("Entity class com.landawn.abacus.da.hbase.HBaseMapperTest.UserWithoutTable must be annotated with @Table"),
                missingTable.getMessage());

        final IllegalArgumentException nonBean = assertThrows(IllegalArgumentException.class, () -> m.executor.mapper(String.class, "t", null));
        assertTrue(nonBean.getMessage().startsWith("java.lang.String is not an entity class"), nonBean.getMessage());

        assertThrows(IllegalArgumentException.class, () -> m.executor.mapper(NoIdBean.class));
        assertThrows(IllegalArgumentException.class, () -> m.executor.mapper(NoIdBean.class, "t", NamingPolicy.CAMEL_CASE));
        assertThrows(IllegalArgumentException.class, () -> m.executor.mapper(User.class, "bad:ns:table", NamingPolicy.CAMEL_CASE));
    }

    @Test
    public void testMapper_entityAnnotatedMapSubclassIsRejected() throws Exception {
        final Mocks m = new Mocks();

        assertAll(() -> assertTrue(Beans.isBeanClass(EntityMapWithTable.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> m.executor.mapper(EntityMapWithTable.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> m.executor.mapper(EntityMapWithTable.class, "t", NamingPolicy.CAMEL_CASE)),
                () -> assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toEntity(Result.EMPTY_RESULT, EntityMapWithTable.class)));
    }

    @Test
    public void testMapper_namingPolicyAppliesToWritesAndReadsAcceptAnyPolicy() throws Exception {
        final Mocks m = new Mocks();
        final HBaseMapper<Profile, String> snake = m.executor.mapper(Profile.class, "profiles", NamingPolicy.SNAKE_CASE);

        snake.put(new Profile("p1", "Ann"));

        final ArgumentCaptor<Put> captor = ArgumentCaptor.forClass(Put.class);
        verify(m.table).put(captor.capture());
        final Put written = captor.getValue();
        assertTrue(written.has(Bytes.toBytes("p"), Bytes.toBytes("display_name")));
        assertTrue(!written.has(Bytes.toBytes("p"), Bytes.toBytes("displayName")));

        final Cell camel = new KeyValue(Bytes.toBytes("p1"), Bytes.toBytes("p"), Bytes.toBytes("displayName"), Bytes.toBytes("Ann"));
        when(m.table.get(any(Get.class))).thenReturn(Result.create(List.of(camel)));

        final Profile readBySnake = snake.get("p1");
        assertNotNull(readBySnake);
        assertEquals("p1", readBySnake.getProfileId());
        assertEquals("Ann", readBySnake.getDisplayName());

        final Cell snakeCell = new KeyValue(Bytes.toBytes("p1"), Bytes.toBytes("p"), Bytes.toBytes("display_name"), Bytes.toBytes("Bob"));
        when(m.table.get(any(Get.class))).thenReturn(Result.create(List.of(snakeCell)));

        final Profile readByCamel = m.executor.mapper(Profile.class).get("p1");
        assertEquals("Bob", readByCamel.getDisplayName());
    }

    @Test
    public void testMapper_conventionalIdPropertyWithoutIdAnnotationIsRowKey() throws Exception {
        final Mocks m = new Mocks();
        final HBaseMapper<ConventionalIdUser, String> mapper = m.executor.mapper(ConventionalIdUser.class, "t", null);
        mapper.delete(new ConventionalIdUser("u1", "Ann"));

        final ArgumentCaptor<Delete> captor = ArgumentCaptor.forClass(Delete.class);
        verify(m.table).delete(captor.capture());
        assertEquals("u1", Bytes.toString(captor.getValue().getRow()));
    }

    @Test
    @SuppressWarnings("deprecation")
    public void testMapper_registeredRowKeyOnlyAndScanFamilyValidation() throws Exception {
        final Mocks m = new Mocks();

        HBaseExecutor.registerRowKeyProperty(RegisteredOnlyKeyEntity.class, "customKey");
        final HBaseMapper<RegisteredOnlyKeyEntity, String> customMapper = m.executor.mapper(RegisteredOnlyKeyEntity.class, "custom_tbl",
                NamingPolicy.CAMEL_CASE);
        final RegisteredOnlyKeyEntity entity = new RegisteredOnlyKeyEntity();
        entity.setCustomKey("ck-1");
        entity.setLabel("lbl");
        customMapper.put(entity);

        final ArgumentCaptor<Put> putCaptor = ArgumentCaptor.forClass(Put.class);
        verify(m.table).put(putCaptor.capture());
        assertEquals("ck-1", Bytes.toString(putCaptor.getValue().getRow()));

        assertThrows(IllegalArgumentException.class, () -> m.mapper.scan((String) null));
        assertThrows(IllegalArgumentException.class, () -> m.mapper.scan("", "q"));
        assertThrows(IllegalArgumentException.class, () -> m.mapper.scan(new byte[0]));
        assertThrows(IllegalArgumentException.class, () -> m.mapper.scan(new byte[128], Bytes.toBytes("q")));
    }

    // --- exists(K), exists(Collection<K>) ---

    @Test
    public void testExists_byRowKeyAndCollectionDelegate() throws Exception {
        final Mocks m = new Mocks();
        when(m.table.exists(any(Get.class))).thenReturn(true);
        when(m.table.exists(anyList())).thenReturn(new boolean[] { true, false });

        assertTrue(m.mapper.exists("user-1"));
        assertEquals(List.of(true, false), m.mapper.exists(Arrays.asList("r1", "r2")));
        verify(m.table, atLeastOnce()).exists(any(Get.class));
    }

    // --- get(K), get(Collection<K>) ---

    @Test
    public void testGet_byRowKeyAndCollectionDelegate() throws Exception {
        final Mocks m = new Mocks();
        final Cell cell = new KeyValue(Bytes.toBytes("u1"), Bytes.toBytes("info"), Bytes.toBytes("user_name"), Bytes.toBytes("Alice"));
        final Result result = Result.create(List.of(cell));
        when(m.table.get(any(Get.class))).thenReturn(result);
        when(m.table.get(anyList())).thenReturn(new Result[] { result });

        final User user = m.mapper.get("u1");
        assertNotNull(user);
        assertEquals("u1", user.getUserId());
        assertEquals("Alice", user.getName());

        final List<User> users = m.mapper.get(List.of("u1"));
        assertEquals(1, users.size());
        assertEquals("Alice", users.get(0).getName());
    }

    // --- put(T), put(Collection<T>) ---

    @Test
    public void testPut_entityAndCollectionDelegateToTable() throws Exception {
        final Mocks m = new Mocks();
        m.mapper.put(new User("u1", "Alice"));
        m.mapper.put(Arrays.asList(new User("u1", "Alice"), new User("u2", "Bob")));

        verify(m.table, atLeastOnce()).put(any(Put.class));
        verify(m.table, atLeastOnce()).put(anyList());
    }

    @Test
    public void testPut_nullArgumentMessageNamesParameter() throws Exception {
        final Mocks m = new Mocks();
        final IllegalArgumentException single = assertThrows(IllegalArgumentException.class, () -> m.mapper.put((User) null));
        final IllegalArgumentException batch = assertThrows(IllegalArgumentException.class, () -> m.mapper.put((Collection<User>) null));

        assertAll(() -> assertTrue(single.getMessage().contains("entityToPut"), single.getMessage()),
                () -> assertTrue(batch.getMessage().contains("entitiesToPut"), batch.getMessage()));
    }

    @Test
    public void testPut_entityWithEmptyValueWrappersWritesNoCellsAndReadsBackEmpty() throws Exception {
        final Mocks m = new Mocks();
        final HBaseMapper<ValueWrapperEntity, String> mapper = m.executor.mapper(ValueWrapperEntity.class, "t", null);
        final ValueWrapperEntity entity = new ValueWrapperEntity();
        entity.setId("w1");
        entity.setName("n");

        mapper.put(entity);

        final ArgumentCaptor<Put> putCaptor = ArgumentCaptor.forClass(Put.class);
        verify(m.table).put(putCaptor.capture());

        final Put written = putCaptor.getValue();
        final List<Cell> cells = new ArrayList<>();
        written.getFamilyCellMap().values().forEach(cells::addAll);

        final ValueWrapperEntity back = HBaseExecutor.toEntity(Result.create(cells), ValueWrapperEntity.class);

        assertAll(() -> assertEquals(1, cells.size()), () -> assertTrue(written.has(Bytes.toBytes("cf"), Bytes.toBytes("name"))),
                () -> assertEquals("w1", back.getId()), () -> assertEquals("n", back.getName()), () -> assertEquals(Optional.empty(), back.getJdkOptional()),
                () -> assertEquals(OptionalInt.empty(), back.getJdkOptionalInt()), () -> assertEquals(u.Optional.empty(), back.getOptional()),
                () -> assertEquals(u.Nullable.empty(), back.getNullable()), () -> assertTrue(back.getHolder().isNull()));
    }

    @Test
    public void testPut_collectionPathsPassNativePutThroughAndRejectOtherOperations() throws Exception {
        final Put nativePut = new Put(Bytes.toBytes("rk")).addColumn(Bytes.toBytes("info"), Bytes.toBytes("user_name"), Bytes.toBytes("Alice"));
        final Mocks m = new Mocks();

        m.executor.put("users", uncheckedBatch(nativePut, AnyPut.of("rk2").addColumn("info", "user_name", "Bob")));
        m.mapper.put(uncheckedBatch(nativePut, new User("u1", "Carol")));

        final ArgumentCaptor<List<Put>> captor = ArgumentCaptor.captor();
        verify(m.table, times(2)).put(captor.capture());

        assertAll(() -> assertEquals(2, captor.getAllValues().get(0).size()), () -> assertSame(nativePut, captor.getAllValues().get(0).get(0)),
                () -> assertEquals(2, captor.getAllValues().get(1).size()), () -> assertSame(nativePut, captor.getAllValues().get(1).get(0)),
                () -> assertThrows(IllegalArgumentException.class, () -> m.executor.put("users", uncheckedBatch(AnyDelete.of("rk")))),
                () -> assertThrows(IllegalArgumentException.class, () -> m.mapper.put(uncheckedBatch(new Get(Bytes.toBytes("rk"))))));
    }

    // --- delete(T), delete(Collection<T>), deleteByRowKey(K), deleteByRowKey(Collection<K>) ---

    @Test
    public void testDelete_entityCollectionAndByRowKeyDelegateToTable() throws Exception {
        final Mocks m = new Mocks();
        m.mapper.delete(new User("u-del", "Alice"));
        m.mapper.delete(Arrays.asList(new User("u1", "A"), new User("u2", "B")));
        m.mapper.deleteByRowKey("rk-del");
        m.mapper.deleteByRowKey(Arrays.asList("rk1", "rk2"));

        verify(m.table, times(2)).delete(any(Delete.class));
        verify(m.table, times(2)).delete(anyList());
    }

    @Test
    public void testDelete_nullEntityMessageNamesParameterAndRejectsNullElement() throws Exception {
        final Mocks m = new Mocks();
        final IllegalArgumentException single = assertThrows(IllegalArgumentException.class, () -> m.mapper.delete((User) null));

        assertAll(() -> assertTrue(single.getMessage().contains("entityToDelete"), single.getMessage()),
                () -> assertThrows(IllegalArgumentException.class, () -> m.mapper.delete(Arrays.asList(new User("u1", "A"), null))));
    }

    @Test
    @SuppressWarnings("deprecation")
    public void testDelete_entityUsesRegisteredRowKeyPropertyThatPutWrites() throws Exception {
        HBaseExecutor.registerRowKeyProperty(RegisteredRowKeyEntity.class, "rowKey");

        final Mocks m = new Mocks();
        final HBaseMapper<RegisteredRowKeyEntity, String> mapper = m.executor.mapper(RegisteredRowKeyEntity.class, "t", null);

        mapper.put(new RegisteredRowKeyEntity(7L, "rk-1"));
        mapper.delete(new RegisteredRowKeyEntity(7L, "rk-1"));
        mapper.delete(List.of(new RegisteredRowKeyEntity(8L, "rk-2")));

        final ArgumentCaptor<Put> putCaptor = ArgumentCaptor.forClass(Put.class);
        final ArgumentCaptor<Delete> deleteCaptor = ArgumentCaptor.forClass(Delete.class);
        final ArgumentCaptor<List<Delete>> deletesCaptor = ArgumentCaptor.captor();
        verify(m.table).put(putCaptor.capture());
        verify(m.table).delete(deleteCaptor.capture());
        verify(m.table).delete(deletesCaptor.capture());

        final List<Delete> deletes = deletesCaptor.getValue();
        assertAll(() -> assertEquals("rk-1", Bytes.toString(putCaptor.getValue().getRow())),
                () -> assertEquals("rk-1", Bytes.toString(deleteCaptor.getValue().getRow())), () -> assertEquals(1, deletes.size()),
                () -> assertEquals("rk-2", Bytes.toString(deletes.get(0).getRow())));
    }

    @Test
    public void testDelete_subclassWithOwnIdBeforeAnyPutUsesItsOwnRowKey() throws Exception {
        final Mocks m = new Mocks();
        final HBaseMapper<ConventionalIdBase, String> mapper = m.executor.mapper(ConventionalIdBase.class, "t", null);
        final OwnIdSubclass entity = new OwnIdSubclass();
        entity.setId("ID-1");
        entity.setKey("KEY-1");
        entity.setName("n");

        mapper.delete(entity);
        mapper.delete(List.of(entity));
        mapper.put(entity);

        final ArgumentCaptor<Delete> deleteCaptor = ArgumentCaptor.forClass(Delete.class);
        final ArgumentCaptor<List<Delete>> deletesCaptor = ArgumentCaptor.captor();
        final ArgumentCaptor<Put> putCaptor = ArgumentCaptor.forClass(Put.class);
        verify(m.table).delete(deleteCaptor.capture());
        verify(m.table).delete(deletesCaptor.capture());
        verify(m.table).put(putCaptor.capture());

        final List<Delete> deletes = deletesCaptor.getValue();
        assertAll(() -> assertEquals("KEY-1", Bytes.toString(putCaptor.getValue().getRow())),
                () -> assertEquals("KEY-1", Bytes.toString(deleteCaptor.getValue().getRow())), () -> assertEquals(1, deletes.size()),
                () -> assertEquals("KEY-1", Bytes.toString(deletes.get(0).getRow())));
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void testDelete_mixedCollectionUsesEachElementClassRowKey() throws Exception {
        final org.apache.hadoop.hbase.client.Table table = mock(org.apache.hadoop.hbase.client.Table.class);

        try (HBaseExecutor executor = executorFor("items", table)) {
            final HBaseMapper<BaseItem, String> mapper = executor.mapper(BaseItem.class, "items", null);
            final CodedItem coded1 = new CodedItem("x1", "c1");
            mapper.delete(Arrays.asList(new BaseItem("u1", "a"), coded1, new BaseItem("u2", "b"), new PlainSubItem("p1"), new CodedItem("x2", "c2")));

            final ArgumentCaptor<List> deletesCaptor = ArgumentCaptor.forClass(List.class);
            verify(table).delete(deletesCaptor.capture());

            final List<String> rows = new ArrayList<>();
            for (final Object d : deletesCaptor.getValue()) {
                rows.add(Bytes.toString(((Delete) d).getRow()));
            }
            assertEquals(List.of("u1", "c1", "u2", "p1", "c2"), rows);

            mapper.delete(coded1);
            final ArgumentCaptor<Delete> deleteCaptor = ArgumentCaptor.forClass(Delete.class);
            verify(table).delete(deleteCaptor.capture());
            assertEquals("c1", Bytes.toString(deleteCaptor.getValue().getRow()));
            assertEquals("c1", Bytes.toString(AnyPut.create(coded1).getRow()));
        }
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void testDelete_foreignEntityWithoutRowKeyFallsBackToMapperRowKeyProperty() throws Exception {
        final org.apache.hadoop.hbase.client.Table table = mock(org.apache.hadoop.hbase.client.Table.class);

        try (HBaseExecutor executor = executorFor(table)) {
            final HBaseMapper mapper = executor.mapper(ConventionalIdUser.class, "foreign-tbl", null);
            final IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class, () -> mapper.delete(new NoIdBean("v")));
            assertTrue(thrown.getMessage().contains("id"));
            verify(table, never()).delete(any(Delete.class));
        }
    }

    @Test
    public void testDirectOperationsAndSubclassEntitySupport() throws Exception {
        final org.apache.hadoop.hbase.client.Table table = mock(org.apache.hadoop.hbase.client.Table.class);
        when(table.exists(any(Get.class))).thenReturn(true);
        when(table.exists(anyList())).thenReturn(new boolean[] { true, false });
        final Result r1 = Result.create(List.of(new KeyValue(Bytes.toBytes("u1"), Bytes.toBytes("info"), Bytes.toBytes("name"), Bytes.toBytes("Alice"))));
        when(table.get(any(Get.class))).thenReturn(r1);
        when(table.get(anyList())).thenReturn(new Result[] { r1, Result.EMPTY_RESULT });

        try (HBaseExecutor executor = executorFor("users", table)) {
            final HBaseMapper<BaseUser, String> mapper = executor.mapper(BaseUser.class);

            assertTrue(mapper.exists("u1"));
            assertEquals(Arrays.asList(true, false), mapper.exists(Arrays.asList("u1", "u2")));

            final BaseUser single = mapper.get("u1");
            assertNotNull(single);
            assertEquals("u1", single.getId());
            assertEquals("Alice", single.getName());
            assertEquals(1, mapper.get(Arrays.asList("u1", "u2")).size());

            final AdminUser admin = new AdminUser();
            admin.setId("u2");
            admin.setName("Bob");
            admin.setRole("ADMIN");
            mapper.put(admin);
            mapper.put(Arrays.asList(single, admin));

            mapper.delete(admin);
            mapper.delete(Arrays.asList(single, admin));
            mapper.deleteByRowKey("u1");
            mapper.deleteByRowKey(Arrays.asList("u1", "u2"));

            verify(table, times(1)).put(anyList());
            verify(table, times(1)).put(any(Put.class));
            verify(table, times(2)).delete(any(Delete.class));
            verify(table, times(2)).delete(anyList());
        }
    }

    @Test
    public void testNullRowKeyCollections_treatedAsEmpty() throws Exception {
        final Mocks m = new Mocks();
        assertTrue(m.mapper.exists((List<String>) null).isEmpty());
        assertTrue(m.mapper.get((List<String>) null).isEmpty());
        m.mapper.deleteByRowKey((List<String>) null);
        m.mapper.delete((List<User>) null);
    }

    // --- AnyGet, AnyScan, AnyPut, AnyDelete, mutateRow, append, increment, incrementColumnValue, coprocessorService ---

    @Test
    public void testAnyGetExistsAndGetOverloadsDelegate() throws Exception {
        final Mocks m = new Mocks();
        final Cell cell = new KeyValue(Bytes.toBytes("u2"), Bytes.toBytes("info"), Bytes.toBytes("user_name"), Bytes.toBytes("Bob"));
        final Result result = Result.create(List.of(cell));
        when(m.table.exists(any(Get.class))).thenReturn(true);
        when(m.table.exists(anyList())).thenReturn(new boolean[] { true });
        when(m.table.get(any(Get.class))).thenReturn(result);
        when(m.table.get(anyList())).thenReturn(new Result[] { result });

        assertTrue(m.mapper.exists(AnyGet.of("user-x")));
        assertEquals(List.of(true), m.mapper.exists(List.of(AnyGet.of("rk"))));

        final User user = m.mapper.get(AnyGet.of("u2"));
        assertNotNull(user);
        assertEquals("Bob", user.getName());
        assertEquals(1, m.mapper.get(List.of(AnyGet.of("u2"))).size());
    }

    @Test
    public void testScanOverloads_returnDeferredStreams() throws Exception {
        final Mocks m = new Mocks();
        try (var s1 = m.mapper.scan("info");
             var s2 = m.mapper.scan("info", "user_name");
             var s3 = m.mapper.scan(Bytes.toBytes("info"));
             var s4 = m.mapper.scan(Bytes.toBytes("info"), Bytes.toBytes("user_name"));
             var s5 = m.mapper.scan(AnyScan.create().addFamily("info"))) {
            assertNotNull(s1);
            assertNotNull(s2);
            assertNotNull(s3);
            assertNotNull(s4);
            assertNotNull(s5);
        }
    }

    @Test
    public void testAnyPutAndAnyDeleteOverloadsDelegateToTable() throws Exception {
        final Mocks m = new Mocks();
        final AnyPut put = AnyPut.of("rk").addColumn("info", "user_name", "Alice");
        final AnyDelete del = AnyDelete.of("rk");

        m.mapper.put(put);
        m.mapper.put(Arrays.asList(AnyPut.of("rk1").addColumn("info", "user_name", "Alice"), AnyPut.of("rk2").addColumn("info", "user_name", "Bob")));
        m.mapper.delete(del);
        m.mapper.delete(Arrays.asList(AnyDelete.of("r1"), AnyDelete.of("r2")));

        verify(m.table).put(put.val());
        verify(m.table).put(anyList());
        verify(m.table).delete(del.val());
        verify(m.table).delete(anyList());
    }

    @Test
    public void testMutateRowAppendIncrementAndIncrementColumnValueDelegate() throws Exception {
        final Mocks m = new Mocks();
        final Put put = new Put(Bytes.toBytes("rk")).addColumn(Bytes.toBytes("info"), Bytes.toBytes("user_name"), Bytes.toBytes("Alice"));
        final AnyRowMutations rm = AnyRowMutations.of("rk").add(put);
        m.mapper.mutateRow(rm);
        verify(m.table).mutateRow(rm.val());

        final Result appendExpected = Result
                .create(List.of(new KeyValue(Bytes.toBytes("rk"), Bytes.toBytes("info"), Bytes.toBytes("user_name"), Bytes.toBytes("ABCX"))));
        when(m.table.append(any(Append.class))).thenReturn(appendExpected);
        assertSame(appendExpected, m.mapper.append(AnyAppend.of("rk").addColumn("info", "user_name", "X")));

        final Result incExpected = Result
                .create(List.of(new KeyValue(Bytes.toBytes("rk"), Bytes.toBytes("info"), Bytes.toBytes("counter"), Bytes.toBytes(42L))));
        when(m.table.increment(any(Increment.class))).thenReturn(incExpected);
        assertSame(incExpected, m.mapper.increment(AnyIncrement.of("rk").addColumn("info", "counter", 1L)));

        when(m.table.incrementColumnValue(any(byte[].class), any(byte[].class), any(byte[].class), anyLong())).thenReturn(10L, 12L);
        when(m.table.incrementColumnValue(any(byte[].class), any(byte[].class), any(byte[].class), anyLong(), any(Durability.class))).thenReturn(11L, 13L);

        assertEquals(10L, m.mapper.incrementColumnValue("rk", "info", "counter", 5L));
        assertEquals(11L, m.mapper.incrementColumnValue("rk", "info", "counter", 5L, Durability.SYNC_WAL));
        assertEquals(12L, m.mapper.incrementColumnValue("rk", Bytes.toBytes("info"), Bytes.toBytes("counter"), 5L));
        assertEquals(13L, m.mapper.incrementColumnValue("rk", Bytes.toBytes("info"), Bytes.toBytes("counter"), 5L, Durability.SKIP_WAL));
    }

    @Test
    public void testCoprocessorService_byRowKeyDelegates() throws Exception {
        final Mocks m = new Mocks();
        final CoprocessorRpcChannel channel = mock(CoprocessorRpcChannel.class);
        when(m.table.coprocessorService(any(byte[].class))).thenReturn(channel);

        assertSame(channel, m.mapper.coprocessorService("rk"));
        verify(m.table, times(1)).close();
    }

    @Test
    public void testNullAnyOperationArgs_throwIllegalArgumentException() throws Exception {
        final Mocks m = new Mocks();
        assertThrows(IllegalArgumentException.class, () -> m.mapper.exists((AnyGet) null));
        assertThrows(IllegalArgumentException.class, () -> m.mapper.get((AnyGet) null));
        assertThrows(IllegalArgumentException.class, () -> m.mapper.exists((List<AnyGet>) null));
        assertThrows(IllegalArgumentException.class, () -> m.mapper.put((AnyPut) null));
        assertThrows(IllegalArgumentException.class, () -> m.mapper.delete((AnyDelete) null));
        assertThrows(IllegalArgumentException.class, () -> m.mapper.mutateRow(null));
        assertThrows(IllegalArgumentException.class, () -> m.mapper.append(null));
        assertThrows(IllegalArgumentException.class, () -> m.mapper.increment(null));
        assertThrows(IllegalArgumentException.class, () -> m.mapper.scan((AnyScan) null));
        assertThrows(IllegalArgumentException.class, () -> m.mapper.put((User) null));
        assertThrows(IllegalArgumentException.class, () -> m.mapper.delete((User) null));
    }

    @Test
    @SuppressWarnings("deprecation")
    public void testDelete_subclassWithoutOwnRowKeyFallsBackToMapperRowKeyPropName() throws Exception {
        HBaseExecutor.registerRowKeyProperty(RegisteredBaseItem.class, "rowKey");
        final Mocks m = new Mocks();
        final HBaseMapper<RegisteredBaseItem, String> mapper = m.executor.mapper(RegisteredBaseItem.class, "rows", null);
        final UnregisteredSubItem sub = new UnregisteredSubItem();
        sub.setRowKey("rk-fallback");

        mapper.delete(sub);

        final ArgumentCaptor<Delete> captor = ArgumentCaptor.forClass(Delete.class);
        verify(m.table).delete(captor.capture());
        assertArrayEquals(Bytes.toBytes("rk-fallback"), captor.getValue().getRow());
    }

    // --- Helpers & Fixtures ---

    @SuppressWarnings("unchecked")
    private static <T> Collection<T> uncheckedBatch(final Object... elements) {
        return (Collection<T>) Arrays.asList(elements);
    }

    private static class Mocks {
        final Connection conn;
        final Admin admin;
        final org.apache.hadoop.hbase.client.Table table;
        final HBaseExecutor executor;
        final HBaseMapper<User, String> mapper;

        Mocks() throws Exception {
            conn = mock(Connection.class);
            admin = mock(Admin.class);
            table = mock(org.apache.hadoop.hbase.client.Table.class);
            when(conn.getAdmin()).thenReturn(admin);
            when(conn.getTable(any(TableName.class))).thenReturn(table);
            executor = new HBaseExecutor(conn);
            mapper = executor.mapper(User.class);
        }
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    @Table("users")
    @ColumnFamily("info")
    public static class User {
        @Id
        private String userId;
        @Column("user_name")
        private String name;
    }

    @Data
    @NoArgsConstructor
    public static class UserWithoutTable {
        @Id
        private String userId;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class NoIdBean {
        private String something;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class ConventionalIdUser {
        private String id;
        private String name;
    }

    public static class RegisteredRowKeyEntity {
        private Long id;
        private String rowKey;

        public RegisteredRowKeyEntity() {
        }

        RegisteredRowKeyEntity(final Long id, final String rowKey) {
            this.id = id;
            this.rowKey = rowKey;
        }

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }

        public String getRowKey() {
            return rowKey;
        }

        public void setRowKey(final String rowKey) {
            this.rowKey = rowKey;
        }
    }

    @ColumnFamily("cf")
    public static class ValueWrapperEntity {
        @Id
        private String id;
        private String name;
        private Optional<String> jdkOptional = Optional.empty();
        private OptionalInt jdkOptionalInt = OptionalInt.empty();
        private u.Optional<String> optional = u.Optional.empty();
        private u.Nullable<String> nullable = u.Nullable.empty();
        private Holder<String> holder = Holder.of(null);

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

        public OptionalInt getJdkOptionalInt() {
            return jdkOptionalInt;
        }

        public void setJdkOptionalInt(final OptionalInt jdkOptionalInt) {
            this.jdkOptionalInt = jdkOptionalInt;
        }

        public u.Optional<String> getOptional() {
            return optional;
        }

        public void setOptional(final u.Optional<String> optional) {
            this.optional = optional;
        }

        public u.Nullable<String> getNullable() {
            return nullable;
        }

        public void setNullable(final u.Nullable<String> nullable) {
            this.nullable = nullable;
        }

        public Holder<String> getHolder() {
            return holder;
        }

        public void setHolder(final Holder<String> holder) {
            this.holder = holder;
        }
    }

    public static class ConventionalIdBase {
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

    public static class OwnIdSubclass extends ConventionalIdBase {
        @Id
        private String key;

        public String getKey() {
            return key;
        }

        public void setKey(final String key) {
            this.key = key;
        }
    }

    @Entity
    @Table("entity_maps")
    public static class EntityMapWithTable extends HashMap<String, Object> {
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

    @ColumnFamily("cf")
    public static class RegisteredOnlyKeyEntity {
        private String customKey;
        private String label;

        public String getCustomKey() {
            return customKey;
        }

        public void setCustomKey(final String customKey) {
            this.customKey = customKey;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class BaseItem {
        private String id;
        @ColumnFamily("i")
        private String label;
    }

    @Data
    @NoArgsConstructor
    @EqualsAndHashCode(callSuper = true)
    public static class CodedItem extends BaseItem {
        @Id
        private String code;

        CodedItem(final String id, final String code) {
            super(id, null);
            this.code = code;
        }
    }

    @Data
    @NoArgsConstructor
    @EqualsAndHashCode(callSuper = true)
    public static class PlainSubItem extends BaseItem {
        @ColumnFamily("i")
        private String extra;

        PlainSubItem(final String id) {
            super(id, null);
        }
    }

    @Data
    @NoArgsConstructor
    @Table("users")
    public static class BaseUser {
        @Id
        private String id;
        @ColumnFamily("info")
        @Column("name")
        private String name;
    }

    @Data
    @NoArgsConstructor
    @EqualsAndHashCode(callSuper = true)
    @Table("users")
    public static class AdminUser extends BaseUser {
        @ColumnFamily("info")
        @Column("role")
        private String role;
    }

    @Data
    @NoArgsConstructor
    public static class RegisteredBaseItem {
        private String rowKey;
        @ColumnFamily("i")
        private String label;
    }

    @Data
    @NoArgsConstructor
    @EqualsAndHashCode(callSuper = true)
    public static class UnregisteredSubItem extends RegisteredBaseItem {
        @ColumnFamily("i")
        private String extra;
    }
}
