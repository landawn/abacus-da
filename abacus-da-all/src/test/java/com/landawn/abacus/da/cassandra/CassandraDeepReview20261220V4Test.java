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
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.POSITIONAL;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.SINGLE_POSITIONAL;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.addr;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.definitions;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.mappedCodec;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.sessionFor;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.variableDefinitions;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SequencedCollection;
import java.util.SequencedSet;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;

import org.junit.jupiter.api.Test;
import org.mockito.AdditionalAnswers;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.cql.BatchStatement;
import com.datastax.oss.driver.api.core.cql.BatchType;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.data.CqlVector;
import com.datastax.oss.driver.api.core.data.UdtValue;
import com.datastax.oss.driver.api.core.detach.AttachmentPoint;
import com.datastax.oss.driver.api.core.type.DataType;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.UserDefinedType;
import com.datastax.oss.driver.api.core.type.codec.CodecNotFoundException;
import com.datastax.oss.driver.api.core.type.codec.ExtraTypeCodecs;
import com.datastax.oss.driver.api.core.type.codec.TypeCodecs;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.api.core.type.reflect.GenericType;
import com.datastax.oss.driver.internal.core.cql.DefaultPrepareRequest;
import com.datastax.oss.driver.internal.core.cql.DefaultPreparedStatement;
import com.datastax.oss.driver.internal.core.type.UserDefinedTypeBuilder;
import com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.Fixture;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.util.Holder;

/**
 * Unit tests verifying the 2026-12-20 deep-review fixes for driver 4
 * ({@link CassandraExecutor} and {@link AsyncCassandraExecutor}).
 */
class CassandraDeepReview20261220V4Test {

    private static final DataType FLOAT_PAIR = DataTypes.vectorOf(DataTypes.FLOAT, 2);

    private static CassandraExecutor preparedExecutor(final CodecRegistry registry, final DataType first, final DataType second) {
        final ColumnDefinitions variables = second == null ? variableDefinitions(new String[] { "c" }, first)
                : variableDefinitions(new String[] { "c", "id" }, first, second);
        final String query = second == null ? SINGLE_POSITIONAL : POSITIONAL;
        final PreparedStatement prepared = new DefaultPreparedStatement(ByteBuffer.wrap(new byte[] { 1 }), query, variables, List.of(), null, definitions(),
                null, Map.of(), null, null, null, null, null, Map.of(), null, null, null, 0, null, null, false, registry, ProtocolVersion.DEFAULT);
        return new CassandraExecutor(sessionFor(registry, prepared));
    }

    private static UserDefinedType attachedHolder(final CodecRegistry registry, final DataType fieldType) {
        final AttachmentPoint point = mock(AttachmentPoint.class);
        when(point.getProtocolVersion()).thenReturn(ProtocolVersion.DEFAULT);
        when(point.getCodecRegistry()).thenReturn(registry);
        return new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("holder"))
                .withField(CqlIdentifier.fromInternal("items"), fieldType)
                .withAttachmentPoint(point)
                .build();
    }

    // ---- B2: consumePositionalSpParameters prevents re-entrant callback leak ----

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
    void reentrantQueryInsideBindCallbackSeesClearedPositionalSpFlag() {
        final AtomicReference<Boolean> flagInsideBind = new AtomicReference<>();
        final PreparedStatement prepared = mock(PreparedStatement.class);
        final ColumnDefinitions vars = variableDefinitions(new String[] { "tags" }, DataTypes.listOf(DataTypes.TEXT));
        when(prepared.getVariableDefinitions()).thenReturn(vars);
        when(prepared.bind(any(Object[].class))).thenAnswer(inv -> {
            flagInsideBind.set(CassandraExecutorBase.isPositionalSpParameters());
            return mock(BoundStatement.class);
        });
        final CqlSession session = sessionFor(CodecRegistry.DEFAULT, prepared);
        final ResultSet rs = mock(ResultSet.class);
        when(rs.iterator()).thenReturn(java.util.Collections.emptyIterator());
        when(session.execute(any(Statement.class))).thenReturn(rs);

        try (CassandraExecutor executor = new CassandraExecutor(session)) {
            executor.exists(SpEntity.class, Filters.eq("tags", List.of("a", "b")));
            assertEquals(Boolean.FALSE, flagInsideBind.get());
            assertFalse(CassandraExecutorBase.isPositionalSpParameters());
        }
    }

    // ---- C1: VectorType javaTypeOf & toBindValue ----

    @Test
    void nestedVectorBindsCleanlyAndNonCollectionStringOrBytesToVectorDoNotBase64Decode() {
        final DataType nestedVector = DataTypes.vectorOf(FLOAT_PAIR, 2);
        final CqlVector<Float> v1 = CqlVector.newInstance(List.of(1f, 2f));
        final CqlVector<Float> v2 = CqlVector.newInstance(List.of(3f, 4f));
        final CqlVector<CqlVector<Float>> expected = CqlVector.newInstance(List.of(v1, v2));

        try (Fixture fixture = Fixture.of(nestedVector)) {
            assertEquals(expected, fixture.bind(POSITIONAL, List.of(List.of(1f, 2f), List.of(3f, 4f)), 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, List.of(v1, v2), 1)[0]);
        }

        try (Fixture fixture = Fixture.of(FLOAT_PAIR)) {
            // Previously VectorType fell through to CUSTOM -> ByteBuffer.class, causing invalid base64 IAE or bogus ByteBuffer conversion.
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, "not-base64!!!", 1));
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, "AAAA", 1));
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, new byte[] { 1, 2, 3, 4 }, 1));
        }
    }

    // ---- C2: execute(String, Map) with null Map (sync & async) ----

    @Test
    void executeWithNullMapDoesNotBindNullToSingleMarkerQuery() {
        try (Fixture fixture = Fixture.single(DataTypes.TEXT)) {
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.execute("DELETE FROM t WHERE id = :id", (Map<String, Object>) null));
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.async().execute("DELETE FROM t WHERE id = :id", (Map<String, Object>) null));
            assertTrue(fixture.binds.isEmpty());
        }

        final PreparedStatement prepared = mock(PreparedStatement.class);
        final ColumnDefinitions emptyVars = variableDefinitions(new String[0]);
        final BoundStatement bound = mock(BoundStatement.class);
        final ResultSet rs = mock(ResultSet.class);
        when(prepared.getVariableDefinitions()).thenReturn(emptyVars);
        when(prepared.bind(any(Object[].class))).thenReturn(bound);
        final CqlSession session = sessionFor(CodecRegistry.DEFAULT, prepared);
        when(session.execute(any(Statement.class))).thenReturn(rs);
        try (CassandraExecutor executor = new CassandraExecutor(session)) {
            executor.execute("SELECT * FROM t", (Map<String, Object>) null);
            verify(session, times(1)).execute(any(Statement.class));
        }
    }

    // ---- C3: CqlVector unpack for raw Collection properties & SequencedCollection/SequencedSet ----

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

    @Test
    void cqlVectorUnpacksIntoRawCollectionAndSequencedTargets() {
        final CqlVector<Float> vector = CqlVector.newInstance(List.of(1.5f, 2.5f));
        final ColumnDefinitions cols = definitions("raw_list", "raw_set", "raw_collection", "raw_sequenced_collection", "raw_sequenced_set");
        final Row row = mock(Row.class);
        when(row.getColumnDefinitions()).thenReturn(cols);
        for (int i = 0; i < 5; i++) {
            when(row.getObject(i)).thenReturn(vector);
        }

        final RawVectorCollectionsBean bean = CassandraExecutor.toEntity(row, RawVectorCollectionsBean.class);
        assertAll(() -> assertEquals(List.of(1.5f, 2.5f), bean.getRawList()), () -> assertEquals(Set.of(1.5f, 2.5f), bean.getRawSet()),
                () -> assertEquals(List.of(1.5f, 2.5f), new ArrayList<>(bean.getRawCollection())),
                () -> assertEquals(List.of(1.5f, 2.5f), new ArrayList<>(bean.getRawSequencedCollection())),
                () -> assertEquals(List.of(1.5f, 2.5f), new ArrayList<>(bean.getRawSequencedSet())));

        final Row singleColRow = mock(Row.class);
        final ColumnDefinitions singleDef = definitions("v");
        when(singleColRow.getColumnDefinitions()).thenReturn(singleDef);
        when(singleColRow.getObject(0)).thenReturn(vector);

        final CqlSession session = sessionFor(CodecRegistry.DEFAULT, mock(PreparedStatement.class));
        try (CassandraExecutor executor = new CassandraExecutor(session)) {
            assertEquals(List.of(1.5f, 2.5f), new ArrayList<>(executor.readFirstColumn(singleColRow, SequencedCollection.class)));
            assertEquals(List.of(1.5f, 2.5f), new ArrayList<>(executor.readFirstColumn(singleColRow, SequencedSet.class)));
        }
    }

    // ---- C4: Cross-kind container guard in toBindValue ----

    @Test
    void crossKindContainerGuardRejectsMapForListOrSetOfMaps() {
        final DataType listOfMap = DataTypes.listOf(DataTypes.mapOf(DataTypes.TEXT, DataTypes.INT, true));
        final DataType setOfMap = DataTypes.setOf(DataTypes.mapOf(DataTypes.TEXT, DataTypes.INT, true));
        final Map<String, Integer> mapValue = Map.of("k", 1);

        try (Fixture fixture = Fixture.of(listOfMap)) {
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, mapValue, 1));
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, Optional.of(mapValue), 1));
        }
        try (Fixture fixture = Fixture.of(setOfMap)) {
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, mapValue, 1));
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, Optional.of(mapValue), 1));
        }
    }

    // ---- C5: toDriverMember enforces UdtValue / CqlVector on non-first invalid members ----

    @Test
    void nonFirstInvalidUdtOrVectorMembersThrowCodecNotFoundExceptionInsteadOfClassCastException() {
        final Map<String, Object> badMap = Map.of("unknown_field", 1);

        try (CassandraExecutor executor = preparedExecutor(CodecRegistry.DEFAULT, DataTypes.mapOf(DataTypes.TEXT, ADDR, true), DataTypes.INT)) {
            final Map<String, Object> mixed = new LinkedHashMap<>();
            mixed.put("first", addr("Oak", 1));
            mixed.put("second", badMap);
            assertThrows(CodecNotFoundException.class, () -> executor.prepareStatement(POSITIONAL, mixed, 1));
        }

        try (CassandraExecutor executor = preparedExecutor(CodecRegistry.DEFAULT, DataTypes.listOf(ADDR, true), DataTypes.INT)) {
            assertThrows(CodecNotFoundException.class, () -> executor.prepareStatement(POSITIONAL, List.of(addr("Oak", 1), badMap), 1));
        }

        try (CassandraExecutor executor = preparedExecutor(CodecRegistry.DEFAULT, DataTypes.listOf(FLOAT_PAIR, true), DataTypes.INT)) {
            assertThrows(CodecNotFoundException.class,
                    () -> executor.prepareStatement(POSITIONAL, List.of(CqlVector.newInstance(List.of(1f, 2f)), List.of("bad")), 1));
        }

        final UserDefinedType vectorHolder = attachedHolder(CodecRegistry.DEFAULT, DataTypes.listOf(FLOAT_PAIR, true));
        final var codec = CassandraExecutor.UDTCodec.create(vectorHolder, Map.class);
        final CodecNotFoundException fieldError = assertThrows(CodecNotFoundException.class,
                () -> codec.serialize(Map.of("items", List.of(List.of(1f, 2f), List.of("bad")))));
        assertEquals(FLOAT_PAIR, fieldError.getCqlType());

        try (CassandraExecutor executor = preparedExecutor(CodecRegistry.DEFAULT, vectorHolder, DataTypes.INT)) {
            final CodecNotFoundException columnFieldError = assertThrows(CodecNotFoundException.class,
                    () -> executor.prepareStatement(POSITIONAL, Map.of("items", List.of(List.of(1f, 2f), List.of("bad"))), 1));
            assertTrue(columnFieldError.getMessage().contains("items"), columnFieldError.getMessage());
        }
    }

    // ---- C6: checkDateRange does not unwrap cyclic wrappers on non-date columns ----

    @Test
    void cyclicWrapperAcceptedByCustomCodecOnNonDateColumnDoesNotFailDateRangeCheck() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("cyclic-holder");
        registry.register(mappedCodec(TypeCodecs.TEXT, Holder.class, h -> "cyclic-ok", Holder::of));
        final Holder<Object> cyclic = new Holder<>();
        cyclic.setValue(cyclic);

        try (CassandraExecutor executor = preparedExecutor(registry, DataTypes.TEXT, DataTypes.INT)) {
            final BoundStatement bound = executor.prepareStatement(POSITIONAL, cyclic, 1);
            assertEquals("cyclic-ok", TypeCodecs.TEXT.decode(bound.getBytesUnsafe(0), ProtocolVersion.DEFAULT));
        }

        final DefaultCodecRegistry dateRegistry = new DefaultCodecRegistry("date-optional");
        dateRegistry.register(ExtraTypeCodecs.optionalOf(TypeCodecs.DATE));
        try (CassandraExecutor executor = preparedExecutor(dateRegistry, DataTypes.DATE, DataTypes.INT)) {
            assertThrows(IllegalArgumentException.class,
                    () -> executor.prepareStatement(POSITIONAL, Optional.of(LocalDate.ofEpochDay(1L + Integer.MAX_VALUE)), 1));
        }
    }

    // ---- C7: UDT field List<->Set copy independent of unrelated codecs ----

    public static final class DummyJsonPayload {
        public String label;
    }

    @Test
    void unrelatedStringCodecOrOpaqueRegistryDoesNotChangeTheCopyOfASetOrListForAScalarUdtField() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("unrelated-string-codec");
        CassandraExecutor.registerTypeCodec(registry, DummyJsonPayload.class);
        final CodecRegistry opaque = mock(CodecRegistry.class, AdditionalAnswers.delegatesTo(registry));

        for (final CodecRegistry active : List.of(registry, opaque)) {
            final UserDefinedType listTextUdt = attachedHolder(active, DataTypes.listOf(DataTypes.TEXT));
            final var listCodec = CassandraExecutor.UDTCodec.create(listTextUdt, Map.class);
            assertEquals(List.of("x"), listCodec.serialize(Map.of("items", Set.of("x"))).getObject(0));
            assertEquals(List.of(), listCodec.serialize(Map.of("items", Set.of())).getObject(0));
            assertThrows(CodecNotFoundException.class, () -> listCodec.serialize(Map.of("items", Map.of())));

            final UserDefinedType setIntUdt = attachedHolder(active, DataTypes.setOf(DataTypes.INT));
            final var setCodec = CassandraExecutor.UDTCodec.create(setIntUdt, Map.class);
            assertEquals(Set.of(1), setCodec.serialize(Map.of("items", List.of(1, 1))).getObject(0));
            assertEquals(Set.of(), setCodec.serialize(Map.of("items", List.of())).getObject(0));

            // Nested collection inside map<int, frozen<list<text>>> still converts Set -> List as documented.
            final UserDefinedType nestedMapUdt = attachedHolder(active, DataTypes.mapOf(DataTypes.INT, DataTypes.listOf(DataTypes.TEXT, true)));
            final var nestedCodec = CassandraExecutor.UDTCodec.create(nestedMapUdt, Map.class);
            final UdtValue encoded = nestedCodec.serialize(Map.of("items", Map.of(1, Set.of("a"))));
            assertEquals(Map.of(1, List.of("a")), encoded.getObject(0));
        }
    }

    // ---- C8: bindStatement 1-element Collection bundle with Optional / non-byte array ----

    @Test
    void singleCollectionMarkerUnpacksSingletonBundleHoldingWrapperOrNonByteArray() {
        try (CassandraExecutor executor = preparedExecutor(CodecRegistry.DEFAULT, DataTypes.listOf(DataTypes.INT), null)) {
            final var listCodec = TypeCodecs.listOf(TypeCodecs.INT);

            final BoundStatement wrapped = executor.prepareStatement(SINGLE_POSITIONAL, List.of(Optional.of(List.of(1, 2))));
            assertEquals(List.of(1, 2), listCodec.decode(wrapped.getBytesUnsafe(0), ProtocolVersion.DEFAULT));

            final BoundStatement emptyWrapped = executor.prepareStatement(SINGLE_POSITIONAL, List.of(Optional.empty()));
            assertNull(emptyWrapped.getBytesUnsafe(0));

            final BoundStatement intArray = executor.prepareStatement(SINGLE_POSITIONAL, List.of(new int[] { 3, 4 }));
            assertEquals(List.of(3, 4), listCodec.decode(intArray.getBytesUnsafe(0), ProtocolVersion.DEFAULT));
        }

        // Vector element guard: Set.of(new float[] {1f, 2f}) for list<vector<float, 2>> stays a 1-vector list!
        try (CassandraExecutor executor = preparedExecutor(CodecRegistry.DEFAULT, DataTypes.listOf(FLOAT_PAIR), null)) {
            final BoundStatement bound = executor.prepareStatement(SINGLE_POSITIONAL, Set.of(new float[] { 1f, 2f }));
            assertEquals(List.of(CqlVector.newInstance(List.of(1f, 2f))),
                    CodecRegistry.DEFAULT.codecFor(DataTypes.listOf(FLOAT_PAIR)).decode(bound.getBytesUnsafe(0), ProtocolVersion.DEFAULT));
        }
    }

    // ---- C9: Primitive classes rejected eagerly ----

    @Test
    void codecsAndRegistrationRejectPrimitiveClassesEagerly() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("primitive-check");
        final CqlSession session = sessionFor(registry, mock(PreparedStatement.class));

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> new CassandraExecutor.StringCodec<>(int.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> new CassandraExecutor.StringCodec<>(void.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.registerTypeCodec(registry, int.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.UDTCodec.create(ADDR, int.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.UDTCodec.create(session, "ks", "addr", int.class)));
        verify(session, never()).getMetadata();
    }

    // ---- C10: createRowMapper null-row checks ----

    @Test
    void createRowMapperRejectsNullRowAndNullBiFunctionConsistently() {
        final CqlSession session = sessionFor(CodecRegistry.DEFAULT, mock(PreparedStatement.class));
        try (CassandraExecutor executor = new CassandraExecutor(session)) {
            assertAll(() -> assertThrows(IllegalArgumentException.class, () -> executor.createRowMapper((BiFunction<ColumnDefinitions, Row, Object>) null)),
                    () -> assertThrows(IllegalArgumentException.class, () -> executor.createRowMapper(Row.class).apply(null)),
                    () -> assertThrows(IllegalArgumentException.class, () -> executor.createRowMapper(Object[].class).apply(null)),
                    () -> assertThrows(IllegalArgumentException.class, () -> executor.createRowMapper(List.class).apply(null)),
                    () -> assertThrows(IllegalArgumentException.class, () -> executor.createRowMapper(Map.class).apply(null)),
                    () -> assertThrows(IllegalArgumentException.class, () -> executor.createRowMapper(String.class).apply(null)));
        }
    }

    // ---- C11: bind(preStmt, null) & bindExplicit too-many-parameters IAE ----

    @Test
    void bindHandlesNullVarargsAndBindExplicitRejectsExcessParametersWithIllegalArgumentException() {
        final PreparedStatement mockPrepared = mock(PreparedStatement.class);
        final BoundStatement mockBound = mock(BoundStatement.class);
        when(mockPrepared.bind()).thenReturn(mockBound);
        try (CassandraExecutor executor = new CassandraExecutor(sessionFor(CodecRegistry.DEFAULT, mockPrepared))) {
            assertSame(mockBound, executor.bind(mockPrepared, (Object[]) null));
            verify(mockPrepared, times(1)).bind();
        }

        // Trigger overrides != null (explicit codec override at slot 0) with excess parameters (length 2 > variables.size() 1).
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("bind-explicit-excess");
        final var streetList = mappedCodec(TypeCodecs.listOf(TypeCodecs.udtOf(ADDR)), GenericType.listOf(DummyJsonPayload.class),
                rows -> List.of(addr("Oak", 1)), stored -> List.of());
        registry.register(streetList);
        final DataType listOfAddr = DataTypes.listOf(ADDR);
        try (CassandraExecutor executor = preparedExecutor(registry, listOfAddr, null)) {
            final PreparedStatement realPrepared = executor.prepare(SINGLE_POSITIONAL);
            assertThrows(IllegalArgumentException.class, () -> executor.bind(realPrepared, List.of(addr("Elm", 2)), "extra"));
        }
    }

    // ---- C12: buildPositionalSpBatch reports named parameter name in error ----

    @Table("amounts")
    public static class AmountEntity {
        @Id
        private String id;
        private Object amount;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public Object getAmount() {
            return amount;
        }

        public void setAmount(final Object amount) {
            this.amount = amount;
        }
    }

    @Test
    void buildPositionalSpBatchReportsNamedParameterInBindErrors() {
        final PreparedStatement prepared = mock(PreparedStatement.class);
        final ColumnDefinitions vars = variableDefinitions(new String[] { "amount_col", "id_col" }, DataTypes.INT, DataTypes.TEXT);
        when(prepared.getVariableDefinitions()).thenReturn(vars);
        final CqlSession session = sessionFor(CodecRegistry.DEFAULT, prepared);

        final AmountEntity row = new AmountEntity();
        row.setId("k1");
        row.setAmount(1.5);

        try (CassandraExecutor executor = new CassandraExecutor(session)) {
            final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                    () -> executor.prepareBatchUpdateStatement(List.of(row), List.of("amount"), BatchType.UNLOGGED));
            assertTrue(ex.getMessage().contains("parameter 'amount'"), ex.getMessage());
        }
    }

    // ---- C13: preparedStatementPool keyspace scoping ----

    @Test
    void rawRowStreamRemainsOverridable() throws NoSuchMethodException {
        final var stream = AsyncCassandraExecutorBase.class.getMethod("stream", String.class, Object[].class);
        assertFalse(java.lang.reflect.Modifier.isFinal(stream.getModifiers()));
    }

    @Test
    void preparedStatementPoolScopesEntriesByCurrentSessionKeyspace() {
        checkKeyspaceSwitch(ProtocolVersion.V5);
        checkKeyspaceSwitch(ProtocolVersion.V4);
    }

    private static void checkKeyspaceSwitch(final ProtocolVersion version) {
        final PreparedStatement ks1Stmt = mock(PreparedStatement.class);
        final PreparedStatement ks2Stmt = mock(PreparedStatement.class);
        final ColumnDefinitions emptyDefs1 = variableDefinitions(new String[0]);
        final ColumnDefinitions emptyDefs2 = variableDefinitions(new String[0]);
        final BoundStatement bound1 = mock(BoundStatement.class);
        final BoundStatement bound2 = mock(BoundStatement.class);
        when(ks1Stmt.getVariableDefinitions()).thenReturn(emptyDefs1);
        when(ks2Stmt.getVariableDefinitions()).thenReturn(emptyDefs2);
        when(ks1Stmt.bind()).thenReturn(bound1);
        when(ks2Stmt.bind()).thenReturn(bound2);
        when(ks1Stmt.bind(any(Object[].class))).thenReturn(bound1);
        when(ks2Stmt.bind(any(Object[].class))).thenReturn(bound2);

        final AtomicReference<Optional<CqlIdentifier>> currentKeyspace = new AtomicReference<>(Optional.of(CqlIdentifier.fromInternal("ks1")));
        final CqlSession session = sessionFor(CodecRegistry.DEFAULT, ks1Stmt);
        when(session.getKeyspace()).thenAnswer(inv -> currentKeyspace.get());
        when(session.getContext().getProtocolVersion()).thenReturn(version);
        // Use the driver's actual cache keys. A stub returning a different statement on each USE hides cache hits.
        final Map<DefaultPrepareRequest, PreparedStatement> cache = new LinkedHashMap<>();
        when(session.prepare(any(SimpleStatement.class))).thenAnswer(inv -> {
            final SimpleStatement statement = inv.getArgument(0);
            final CqlIdentifier active = currentKeyspace.get().orElseThrow();
            if (version == ProtocolVersion.V4) {
                assertNull(statement.getKeyspace());
                assertEquals(active, statement.getRoutingKeyspace());
            } else {
                assertEquals(active, statement.getKeyspace());
            }
            return cache.computeIfAbsent(new DefaultPrepareRequest(statement), key -> "ks1".equals(active.asInternal()) ? ks1Stmt : ks2Stmt);
        });

        try (CassandraExecutor executor = new CassandraExecutor(session)) {
            final String query = "SELECT * FROM items";
            assertSame(bound1, executor.prepareStatement(query));
            assertSame(bound1, executor.prepareStatement(query));
            currentKeyspace.set(Optional.of(CqlIdentifier.fromInternal("ks2")));
            assertSame(bound2, executor.prepareStatement(query));
            assertSame(bound2, executor.prepareStatement(query));
            currentKeyspace.set(Optional.of(CqlIdentifier.fromInternal("ks1")));
            assertSame(bound1, executor.prepareStatement(query));
            verify(session, times(2)).prepare(any(SimpleStatement.class));
            assertEquals(2, cache.size());

            // A direct preparation bypasses the executor cache and should reuse the matching driver entry.
            assertSame(ks1Stmt, executor.prepare(query));
            assertEquals(2, cache.size());

            // Long statements bypass the executor pool, but still enter the driver's cache.
            final String longQuery = query + " WHERE name = '" + "x".repeat(CassandraExecutorBase.POOLABLE_LENGTH) + "'";
            assertSame(bound1, executor.prepareStatement(longQuery));
            currentKeyspace.set(Optional.of(CqlIdentifier.fromInternal("ks2")));
            assertSame(bound2, executor.prepareStatement(longQuery));
            assertEquals(4, cache.size());
        }
    }

    // ---- C14 & C15: BatchStatement return type, all-null StatementSettings, extreme Instant non-number ----

    @Test
    void batchUpdateStatementReturnTypeSettingsNormalizationAndExtremeInstantBind() {
        try (CassandraExecutor executor = preparedExecutor(CodecRegistry.DEFAULT, DataTypes.TEXT, DataTypes.INT)) {
            final BatchStatement batch = executor.prepareBatchUpdateStatement(POSITIONAL, List.of(List.of("v1", 1)), BatchType.UNLOGGED);
            assertEquals(1, batch.size());
        }

        final CqlSession session = sessionFor(CodecRegistry.DEFAULT, mock(PreparedStatement.class));
        try (CassandraExecutor executor = new CassandraExecutor(session, new CassandraExecutor.StatementSettings())) {
            assertNull(executor.configStatement(null));
        }

        // Year 300,000,000 is well within Instant's range in any zone, yet its toEpochMilli() overflows long if called for a non-Number.
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "c", "id" }, DataTypes.TIMESTAMP, DataTypes.INT)) {
            final Object bound = fixture.bind(POSITIONAL, LocalDateTime.of(300_000_000, 1, 1, 0, 0), 1)[0];
            assertTrue(bound instanceof Instant);
        }
    }
}
