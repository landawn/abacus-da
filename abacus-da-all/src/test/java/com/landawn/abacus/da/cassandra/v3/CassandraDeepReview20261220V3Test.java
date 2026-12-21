/*
 * Copyright (C) 2026 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 */

package com.landawn.abacus.da.cassandra.v3;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SequencedMap;
import java.util.SequencedSet;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;

import org.junit.jupiter.api.Test;

import com.datastax.driver.core.BoundStatement;
import com.datastax.driver.core.Cluster;
import com.datastax.driver.core.CodecRegistry;
import com.datastax.driver.core.ColumnDefinitions;
import com.datastax.driver.core.DataType;
import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Statement;
import com.datastax.driver.core.Token;
import com.datastax.driver.core.TypeCodec;
import com.datastax.driver.core.exceptions.InvalidTypeException;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.da.cassandra.CassandraExecutorBase;
import com.landawn.abacus.pool.KeyedObjectPool;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.ImmutableBiMap;
import com.landawn.abacus.util.N;

/**
 * Unit tests verifying the 2026-12-20 deep-review fixes for driver 3
 * ({@link CassandraExecutor} and {@link AsyncCassandraExecutor}).
 */
@SuppressWarnings("deprecation")
class CassandraDeepReview20261220V3Test {

    // ---- B2: consumePositionalSpParameters clears ThreadLocal before driver bind ----

    @Table("items")
    public static class SpEntity {
        @Id
        private String id;
        private List<String> tags;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public List<String> getTags() {
            return tags;
        }

        public void setTags(final List<String> tags) {
            this.tags = tags;
        }
    }

    @Test
    void reentrantBindCallbackSeesClearedPositionalSpFlagInV3() throws Exception {
        final Method isPositional = CassandraExecutorBase.class.getDeclaredMethod("isPositionalSpParameters");
        isPositional.setAccessible(true);
        final AtomicReference<Boolean> flagInsideBind = new AtomicReference<>();
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.list(DataType.text()), "tags");
            when(fixture.prepared.bind(any(Object[].class))).thenAnswer(inv -> {
                flagInsideBind.set((Boolean) isPositional.invoke(null));
                return mock(BoundStatement.class);
            });
            final ResultSet rs = mock(ResultSet.class);
            when(rs.iterator()).thenReturn(java.util.Collections.emptyIterator());
            when(fixture.session.execute(any(Statement.class))).thenReturn(rs);

            fixture.executor.exists(SpEntity.class, Filters.eq("tags", List.of("a", "b")));
            assertEquals(Boolean.FALSE, flagInsideBind.get());
            assertFalse((Boolean) isPositional.invoke(null));
        }
    }

    // ---- D1: extractData handles raw RowContainers and raw Iterable reading blob ----

    @SuppressWarnings("rawtypes")
    public static class RawContainersRowBean {
        private SequencedSet tags;
        private SequencedMap props;
        private ImmutableBiMap codes;
        private Iterable blob;

        public SequencedSet getTags() {
            return tags;
        }

        public void setTags(final SequencedSet tags) {
            this.tags = tags;
        }

        public SequencedMap getProps() {
            return props;
        }

        public void setProps(final SequencedMap props) {
            this.props = props;
        }

        public ImmutableBiMap getCodes() {
            return codes;
        }

        public void setCodes(final ImmutableBiMap codes) {
            this.codes = codes;
        }

        public Iterable getBlob() {
            return blob;
        }

        public void setBlob(final Iterable blob) {
            this.blob = blob;
        }
    }

    @Test
    void extractDataHandlesRawRowContainersAndRawIterableBlobConsistentlyWithToEntity() {
        final ColumnDefinitions defs = mock(ColumnDefinitions.class);
        when(defs.size()).thenReturn(4);
        when(defs.getName(0)).thenReturn("tags");
        when(defs.getName(1)).thenReturn("props");
        when(defs.getName(2)).thenReturn("codes");
        when(defs.getName(3)).thenReturn("blob");
        when(defs.getType(0)).thenReturn(DataType.list(DataType.text()));
        when(defs.getType(1)).thenReturn(DataType.map(DataType.text(), DataType.cint()));
        when(defs.getType(2)).thenReturn(DataType.map(DataType.text(), DataType.text()));
        when(defs.getType(3)).thenReturn(DataType.blob());

        final ByteBuffer blob = ByteBuffer.wrap(new byte[] { 1, 2 });
        final Map<String, Integer> propsMap = new LinkedHashMap<>();
        propsMap.put("a", 1);
        propsMap.put("b", 2);
        final Map<String, String> codesMap = new LinkedHashMap<>();
        codesMap.put("k1", "v1");

        final Row row = mock(Row.class);
        when(row.getColumnDefinitions()).thenReturn(defs);
        when(row.getObject(0)).thenReturn(List.of("x", "y"));
        when(row.getObject(1)).thenReturn(propsMap);
        when(row.getObject(2)).thenReturn(codesMap);
        when(row.getObject(3)).thenReturn(blob);

        final ResultSet rs = mock(ResultSet.class);
        when(rs.getColumnDefinitions()).thenReturn(defs);
        when(rs.getAvailableWithoutFetching()).thenReturn(1);
        when(rs.iterator()).thenReturn(List.of(row).iterator());

        final Dataset dataset = CassandraExecutor.extractData(rs, RawContainersRowBean.class);
        final RawContainersRowBean entity = CassandraExecutor.toEntity(row, RawContainersRowBean.class);

        assertAll(() -> assertEquals(entity.getTags(), dataset.getColumn("tags").get(0)),
                () -> assertEquals(List.of("x", "y"), new ArrayList<>((SequencedSet<?>) dataset.getColumn("tags").get(0))),
                () -> assertEquals(entity.getProps(), dataset.getColumn("props").get(0)),
                () -> assertEquals(entity.getCodes(), dataset.getColumn("codes").get(0)), () -> assertEquals(List.of(blob), dataset.getColumn("blob").get(0)));
    }

    // ---- D2: toBindValue cross-kind container guard ----

    @Test
    void toBindValueDoesNotWrapMapIntoSingleElementListOrSet() {
        final DataType listOfMap = DataType.list(DataType.frozenMap(DataType.text(), DataType.cint()));
        final Map<String, Integer> mapValue = Map.of("k", 1);

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            when(fixture.columns.size()).thenReturn(2);
            when(fixture.columns.getName(0)).thenReturn("c");
            when(fixture.columns.getName(1)).thenReturn("id");
            when(fixture.columns.getType(0)).thenReturn(listOfMap);
            when(fixture.columns.getType(1)).thenReturn(DataType.cint());

            // The Map must remain untouched (not silently wrapped as [mapValue]) so the driver rejects it.
            fixture.executor.prepareStatement("UPDATE t SET c = ? WHERE id = ?", mapValue, 1);
            assertSame(mapValue, fixture.values.get(0)[0]);

            fixture.values.clear();
            fixture.executor.prepareStatement("UPDATE t SET c = ? WHERE id = ?", Optional.of(mapValue), 1);
            assertFalse(fixture.values.get(0)[0] instanceof List);
        }
    }

    // ---- D3: bindStatement Token early guard, 1-element Collection bundles, late-registered element codec ----

    private static Token murmur3Token(final long value) throws ReflectiveOperationException {
        final Constructor<?> constructor = Class.forName("com.datastax.driver.core.Token$M3PToken").getDeclaredConstructor(long.class);
        constructor.setAccessible(true);
        return (Token) constructor.newInstance(value);
    }

    public static final class CustomTag {
        final String text;

        CustomTag(final String text) {
            this.text = text;
        }
    }

    @Test
    void bindStatementHandlesTokenWrapperArrayBundlesAndLateElementCodec() throws Exception {
        final CodecRegistry trackingRegistry = spy(new CodecRegistry());
        try (CassandraTestFixture fixture = new CassandraTestFixture(trackingRegistry)) {
            fixture.columns(DataType.bigint(), "tok");
            final Token token = murmur3Token(42L);
            fixture.executor.prepareStatement("SELECT * FROM t WHERE token(k) > ?", token);
            assertEquals(1, fixture.values.size());
            assertSame(token, fixture.values.get(0)[0]);
            verify(trackingRegistry, never()).codecFor(any(DataType.class), any(Token.class));

            fixture.values.clear();
            final Token mockToken = mock(Token.class);
            fixture.executor.prepareStatement("SELECT * FROM t WHERE token(k) > ?", mockToken);
            assertSame(mockToken, fixture.values.get(0)[0]);
            verify(trackingRegistry, never()).codecFor(any(DataType.class), any(Token.class));
        }

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.list(DataType.cint()), "c");

            fixture.executor.prepareStatement("UPDATE t SET c = ?", List.of(Optional.of(List.of(1, 2))));
            assertEquals(List.of(1, 2), fixture.values.get(0)[0]);

            fixture.values.clear();
            fixture.executor.prepareStatement("UPDATE t SET c = ?", List.of(Optional.empty()));
            assertNull(fixture.values.get(0)[0]);

            fixture.values.clear();
            fixture.executor.prepareStatement("UPDATE t SET c = ?", List.of(new int[] { 3, 4 }));
            assertEquals(List.of(3, 4), fixture.values.get(0)[0]);
        }

        // Late-registered element codec for list<text> accepts singleton List.of(CustomTag) directly.
        final CodecRegistry registry = new CodecRegistry();
        registry.register(new TypeCodec<CustomTag>(DataType.text(), CustomTag.class) {
            @Override
            public ByteBuffer serialize(final CustomTag value, final ProtocolVersion protocolVersion) throws InvalidTypeException {
                return value == null ? null : TypeCodec.varchar().serialize(value.text, protocolVersion);
            }

            @Override
            public CustomTag deserialize(final ByteBuffer bytes, final ProtocolVersion protocolVersion) throws InvalidTypeException {
                final String s = TypeCodec.varchar().deserialize(bytes, protocolVersion);
                return s == null ? null : new CustomTag(s);
            }

            @Override
            public CustomTag parse(final String value) throws InvalidTypeException {
                return value == null ? null : new CustomTag(value);
            }

            @Override
            public String format(final CustomTag value) throws InvalidTypeException {
                return value == null ? "NULL" : TypeCodec.varchar().format(value.text);
            }
        });
        try (CassandraTestFixture fixture = new CassandraTestFixture(registry)) {
            fixture.columns(DataType.list(DataType.text()), "c");
            final List<CustomTag> tags = List.of(new CustomTag("alpha"));
            fixture.executor.prepareStatement("UPDATE t SET c = ?", tags);
            assertEquals(1, fixture.statements.size());
            // ElementWiseCodec binds the singleton List<CustomTag> via BoundStatement.set(int, Object, TypeCodec)
            // rather than unwrapping it as a positional bundle.
            verify(fixture.statements.get(0)).set(eq(0), same(tags), any(TypeCodec.class));
        }
    }

    // ---- D4: execute(String, Map) with null Map in v3 sync & async ----

    @Test
    void executeWithNullMapRejectsParameterizedQueryInV3SyncAndAsync() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.text(), "id");
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.execute("DELETE FROM t WHERE id = :id", (Map<String, Object>) null));
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.async().execute("DELETE FROM t WHERE id = :id", (Map<String, Object>) null));
            assertTrue(fixture.values.isEmpty());
        }

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.text());
            when(fixture.prepared.bind()).thenReturn(mock(BoundStatement.class));
            final ResultSet rs = mock(ResultSet.class);
            when(rs.iterator()).thenReturn(java.util.Collections.emptyIterator());
            when(fixture.session.execute(any(Statement.class))).thenReturn(rs);
            fixture.executor.execute("SELECT * FROM t", (Map<String, Object>) null);
            verify(fixture.session, times(1)).execute(any(Statement.class));
        }
    }

    // ---- D6: preparedStatementPool keyspace scoping & isClosed guard ----

    @Test
    void preparedStatementPoolScopesByLoggedKeyspaceAndGuardsClosedPool() throws Exception {
        final AtomicReference<String> keyspace = new AtomicReference<>("ks1");
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.text());
            when(fixture.session.getLoggedKeyspace()).thenAnswer(inv -> keyspace.get());

            fixture.executor.prepareStatement("SELECT * FROM items");
            fixture.executor.prepareStatement("SELECT * FROM items");
            verify(fixture.session, times(1)).prepare("SELECT * FROM items");

            keyspace.set("ks2");
            fixture.executor.prepareStatement("SELECT * FROM items");
            fixture.executor.prepareStatement("SELECT * FROM items");
            verify(fixture.session, times(2)).prepare("SELECT * FROM items");

            keyspace.set("ks1");
            fixture.executor.prepareStatement("SELECT * FROM items");
            verify(fixture.session, times(2)).prepare("SELECT * FROM items");

            // Closed pool is bypassed cleanly via isClosed() check.
            final Field poolField = CassandraExecutor.class.getDeclaredField("preparedStatementPool");
            poolField.setAccessible(true);
            ((KeyedObjectPool<?, ?>) poolField.get(fixture.executor)).close();

            fixture.executor.prepareStatement("SELECT * FROM items");
            verify(fixture.session, times(3)).prepare("SELECT * FROM items");
        }
    }

    // ---- D7: createRowMapper null checks ----

    @Test
    void createRowMapperRejectsNullBiFunctionAndNullRows() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            assertAll(
                    () -> assertThrows(IllegalArgumentException.class,
                            () -> fixture.executor.createRowMapper((BiFunction<ColumnDefinitions, Row, Object>) null)),
                    () -> assertThrows(IllegalArgumentException.class, () -> fixture.executor.createRowMapper(Row.class).apply(null)),
                    () -> assertThrows(IllegalArgumentException.class, () -> fixture.executor.createRowMapper(Object[].class).apply(null)),
                    () -> assertThrows(IllegalArgumentException.class, () -> fixture.executor.createRowMapper(List.class).apply(null)),
                    () -> assertThrows(IllegalArgumentException.class, () -> fixture.executor.createRowMapper(String.class).apply(null)));
        }
    }

    // ---- D8: decodeValue / timeOfDayValue null ColumnDefinitions guard ----

    @Test
    void readFirstColumnHandlesNullColumnDefinitionsSafely() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            final Row mapRow = mock(Row.class);
            when(mapRow.getColumnDefinitions()).thenReturn(null);
            when(mapRow.getObject(0)).thenReturn(Map.of("k", "v"));
            assertEquals(1, fixture.executor.readFirstColumn(mapRow, String[].class).length);

            final Row listRow = mock(Row.class);
            when(listRow.getColumnDefinitions()).thenReturn(null);
            when(listRow.getObject(0)).thenReturn(List.of("a", "b"));
            assertEquals(N.convert(List.of("a", "b"), String.class), fixture.executor.readFirstColumn(listRow, String.class));

            final Row longRow = mock(Row.class);
            when(longRow.getColumnDefinitions()).thenReturn(null);
            when(longRow.getObject(0)).thenReturn(1_000L);
            assertEquals("1000", fixture.executor.readFirstColumn(longRow, String.class));
            assertEquals(N.convert(1_000L, LocalTime.class), fixture.executor.readFirstColumn(longRow, LocalTime.class));
        }
    }

    // ---- D9: UDTCodec.create(Cluster, ...) rejects primitive javaClazz before metadata lookup ----

    @Test
    void udtCodecCreateRejectsPrimitiveClassBeforeClusterMetadataLookup() {
        final Cluster cluster = mock(Cluster.class);
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.UDTCodec.create(cluster, "ks", "addr", int.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.UDTCodec.create(cluster, "ks", "addr", void.class));
        verify(cluster, never()).getMetadata();
    }

    // ---- D10: bind(PreparedStatement, null) ----

    @Test
    void bindHandlesNullParametersArrayWithoutNpe() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            final BoundStatement bound = mock(BoundStatement.class);
            when(fixture.prepared.bind()).thenReturn(bound);
            assertSame(bound, fixture.executor.bind(fixture.prepared, (Object[]) null));
            verify(fixture.prepared, times(1)).bind();
        }
    }
}
