package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.ADDR;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.POSITIONAL;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.sessionFor;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.variableDefinitions;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Array;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;
import java.util.function.Function;

import org.junit.jupiter.api.Test;
import org.mockito.Answers;

import com.datastax.oss.driver.api.core.ConsistencyLevel;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.context.DriverContext;
import com.datastax.oss.driver.api.core.cql.BatchStatement;
import com.datastax.oss.driver.api.core.cql.BatchType;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.codec.MappingCodec;
import com.datastax.oss.driver.api.core.type.codec.TypeCodecs;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.api.core.type.reflect.GenericType;
import com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.BatchItem;
import com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.Fixture;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.ImmutableSet;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.Tuple;

/**
 * Unit tests for {@link CassandraExecutor} batch preparation, validation, statement limits,
 * settings propagation, and batch parameter binding.
 */
public class CassandraBatchTest extends CassandraExecutorBaseTestSupport {

    private static final Object NO_ANSWER = new Object();

    @Test
    void everyBatchFactoryPreservesStatementOrderTypeAndSettings() throws Exception {
        final List<BatchItem> items = List.of(new BatchItem(1L, 10L), new BatchItem(2L, 20L));
        final List<Map<String, Object>> properties = List.of(Map.of("id", 1L, "value", 10L), Map.of("id", 2L, "value", 20L));
        final List<Function<CassandraExecutor, BatchStatement>> factories = List.of(executor -> executor.prepareBatchInsertStatement(items, BatchType.UNLOGGED),
                executor -> executor.prepareBatchInsertStatement(BatchItem.class, properties, BatchType.UNLOGGED),
                executor -> executor.prepareBatchUpdateStatement(items, List.of("value"), BatchType.UNLOGGED),
                executor -> executor.prepareBatchUpdateStatement(BatchItem.class, properties, BatchType.UNLOGGED),
                executor -> executor.prepareBatchUpdateStatement("UPDATE items SET value = ? WHERE id = ?",
                        List.of(new Object[] { 10L, 1L }, new Object[] { 20L, 2L }), BatchType.UNLOGGED));

        for (final Function<CassandraExecutor, BatchStatement> factory : factories) {
            final List<BoundStatement> boundStatements = new ArrayList<>();
            final CassandraExecutor executor = batchExecutor(boundStatements);
            try {
                final BatchStatement batch = factory.apply(executor);
                final List<Object> statements = new ArrayList<>();
                batch.forEach(statements::add);
                assertEquals(boundStatements, statements);
                assertEquals(2, batch.size());
                assertEquals(BatchType.UNLOGGED, batch.getBatchType());
                assertEquals(ConsistencyLevel.LOCAL_QUORUM, batch.getConsistencyLevel());
                assertEquals(ConsistencyLevel.LOCAL_SERIAL, batch.getSerialConsistencyLevel());
                assertEquals(128, batch.getPageSize());
                // Driver 4.19.3's getTimeout() returns null even though setTimeout stores the value correctly.
                final var timeout = batch.getClass().getDeclaredField("timeout");
                timeout.setAccessible(true);
                assertEquals(Duration.ofSeconds(3), timeout.get(batch));
                assertTrue(batch.isTracing());
            } finally {
                executor.close();
            }
        }
    }

    @Test
    void batchBuildersAcceptNullBatchTypeAndDefaultToLogged() {
        final TestEntity entity = new TestEntity();
        entity.setId(1L);
        entity.setName("Ada");

        try (Fixture insertFixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "id", "name" }, DataTypes.INT, DataTypes.TEXT);
             Fixture updateFixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "name", "id" }, DataTypes.TEXT, DataTypes.INT)) {
            final ResultSet first = insertFixture.executor.batchInsert(Arrays.asList(entity), null);
            final ResultSet second = insertFixture.executor.batchInsert(TestEntity.class, Arrays.asList(N.asMap("id", 1, "name", "Grace")), null);
            final ResultSet third = updateFixture.executor.batchUpdate(Arrays.asList(entity), Arrays.asList("name"), null);
            final ResultSet fourth = updateFixture.executor.batchUpdate(TestEntity.class, Arrays.asList(N.asMap("id", 1, "name", "Grace")), null);

            assertAll(() -> assertNotNull(first), () -> assertNotNull(second), () -> assertNotNull(third), () -> assertNotNull(fourth),
                    () -> assertEquals(2, insertFixture.binds.size()), () -> assertEquals(2, updateFixture.binds.size()),
                    () -> assertArrayEquals(new Object[] { 1, "Ada" }, insertFixture.binds.get(0)),
                    () -> assertArrayEquals(new Object[] { "Ada", 1 }, updateFixture.binds.get(0)));
        }

        final CassandraExecutor executor = batchExecutor(new ArrayList<>());
        try {
            assertThrows(IllegalArgumentException.class,
                    () -> executor.prepareBatchUpdateStatement("UPDATE items SET value = ? WHERE id = ?", List.of(), null));
            final BatchStatement batch = executor.prepareBatchUpdateStatement("UPDATE items SET value = ? WHERE id = ?",
                    Collections.singletonList(new Object[] { 10L, 1L }), null);
            assertEquals(1, batch.size());
            assertEquals(BatchType.LOGGED, batch.getBatchType());
        } finally {
            executor.close();
        }
    }

    @Test
    void invalidLaterBatchRowIsRejectedBeforePreparingAnyStatement() {
        final CqlSession session = sessionFor(CodecRegistry.DEFAULT, mock(PreparedStatement.class));
        final List<Map<String, Object>> props = List.of(Map.of("id", 1L), Map.of());

        try (CassandraExecutor exec = new CassandraExecutor(session)) {
            assertThrows(IllegalArgumentException.class, () -> exec.prepareBatchInsertStatement(TestEntity.class, props, BatchType.LOGGED));
        }

        verify(session, never()).prepare(anyString());
    }

    @Test
    void batchBuilderKeepsTheProtocolStatementLimit() {
        final BoundStatement shared = standIn(BoundStatement.class, (method, args) -> NO_ANSWER);
        final CassandraExecutor executor = batchExecutor(shared);
        try {
            final List<Object[]> parameters = new ArrayList<>(65_536);
            for (int i = 0; i < 65_535; i++) {
                parameters.add(new Object[] { 10L, 1L });
            }

            assertEquals(65_535, executor.prepareBatchUpdateStatement("UPDATE items SET value = ? WHERE id = ?", parameters, null).size());

            parameters.add(new Object[] { 10L, 1L });
            final IllegalStateException failure = assertThrows(IllegalStateException.class,
                    () -> executor.prepareBatchUpdateStatement("UPDATE items SET value = ? WHERE id = ?", parameters, null));
            assertTrue(failure.getMessage().contains("65535"), failure.getMessage());
        } finally {
            executor.close();
        }
    }

    @Test
    void oversizedBatchFailsBeforePreparingOrGeneratingAnyStatements() {
        try (Fixture fixture = Fixture.of(ADDR)) {
            final List<Object> rows = Collections.nCopies(65_536, new Object());
            assertThrows(IllegalStateException.class, () -> fixture.executor.prepareBatchUpdateStatement(POSITIONAL, rows, null));
            assertThrows(IllegalStateException.class, () -> fixture.executor.prepareBatchInsertStatement(rows, null));
            verify(fixture.executor.session(), never()).prepare(anyString());
        }
    }

    @Test
    void batchUpdateStatementAcceptsListRowsAndReturnsBatchStatement() {
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "c", "id" }, DataTypes.TEXT, DataTypes.INT)) {
            final BatchStatement batch = fixture.executor.prepareBatchUpdateStatement(POSITIONAL, List.of(List.of("v1", 1)), BatchType.UNLOGGED);
            assertEquals(1, batch.size());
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

        try (CassandraExecutor exec = new CassandraExecutor(session)) {
            final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                    () -> exec.prepareBatchUpdateStatement(List.of(row), List.of("amount"), BatchType.UNLOGGED));
            assertTrue(ex.getMessage().contains("parameter 'amount'"), ex.getMessage());
        }
    }

    @Test
    void spBatchValuesUseRegisteredCodecForContainers() {
        try (Fixture fixture = new Fixture(containerTextRegistry(), false, new String[] { "id", "data" }, DataTypes.INT, DataTypes.TEXT)) {
            final DataBean bean = new DataBean();
            bean.setId(1);
            bean.setData(Map.of("k", "v"));

            fixture.binds.clear();
            fixture.executor.batchInsert(List.of(bean), BatchType.LOGGED);

            assertEquals(1, fixture.binds.size());
            assertTrue(Arrays.asList(fixture.binds.get(0)).contains(Map.of("k", "v")), Arrays.deepToString(fixture.binds.get(0)));
        }
    }

    @Test
    void batchMapUpdateValidatesTheKey() {
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> executor.prepareBatchMapUpdateForTest(KeylessEntity.class, N.asMap("name", "x"))),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> executor.prepareBatchMapUpdateForTest(TestEntity.class, N.asMap("id", null, "name", "x"))),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> executor.prepareBatchMapUpdateForTest(TestEntity.class, N.asMap("id", "", "name", "x"))),
                () -> assertNotNull(executor.prepareBatchMapUpdateForTest(TestEntity.class, N.asMap("id", 1, "name", "x"))));
    }

    @Test
    void acronymGetterKeyIsExcludedFromUpdatesAndFoundInBatchMapRows() {
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "label", "url" }, DataTypes.TEXT, DataTypes.TEXT)) {
            CassandraExecutorBase.entityKeyNamesMap.put(AcronymGetterKeyEntity.class, Tuple.of(ImmutableList.of("url"), ImmutableSet.of("url")));

            assertEquals(List.of("url", "URL"), CassandraExecutorBase.canonicalKeyPropNames(AcronymGetterKeyEntity.class));
            assertEquals(List.of("label"), List.copyOf(CassandraExecutorBase.defaultUpdatePropNames(AcronymGetterKeyEntity.class)));
            assertThrows(IllegalArgumentException.class,
                    () -> fixture.executor.prepareUpdate(AcronymGetterKeyEntity.class, Map.of("URL", "x"), Filters.eq("label", "q")));

            final Map<String, Object> row = new LinkedHashMap<>();
            row.put("URL", "x");
            row.put("label", "y");
            final SP sp = fixture.executor.prepareBatchMapUpdate(AcronymGetterKeyEntity.class, row);
            assertEquals(List.of("y", "x"), sp.parameters());
            assertTrue(sp.query().startsWith("UPDATE acronym_getter_key_entity SET label = "), sp.query());
            assertTrue(sp.query().contains(" WHERE url = "), sp.query());

            fixture.executor.batchUpdate(AcronymGetterKeyEntity.class, List.of(row), BatchType.LOGGED);
            assertEquals(1, fixture.binds.size());
            assertArrayEquals(new Object[] { "y", "x" }, fixture.binds.get(0));

            final Map<String, Object> noKeyRow = Map.of("label", "y");
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.prepareBatchMapUpdate(AcronymGetterKeyEntity.class, noKeyRow));

            CassandraExecutorBase.registerKeys(AcronymGetterKeyEntity.class, List.of("url"));
            assertEquals(List.of("URL"), CassandraExecutorBase.getKeyNames(AcronymGetterKeyEntity.class));
            assertEquals(List.of("URL"), CassandraExecutorBase.canonicalKeyPropNames(AcronymGetterKeyEntity.class));
            assertThrows(IllegalArgumentException.class,
                    () -> fixture.executor.prepareUpdate(AcronymGetterKeyEntity.class, Map.of("url", "x"), Filters.eq("label", "q")));

            final Map<String, Object> lowerCaseRow = new LinkedHashMap<>();
            lowerCaseRow.put("url", "x2");
            lowerCaseRow.put("label", "y2");
            final SP lowerCaseSp = fixture.executor.prepareBatchMapUpdate(AcronymGetterKeyEntity.class, lowerCaseRow);
            assertEquals(List.of("y2", "x2"), lowerCaseSp.parameters());
            assertTrue(lowerCaseSp.query().startsWith("UPDATE acronym_getter_key_entity SET label = "), lowerCaseSp.query());
            assertTrue(lowerCaseSp.query().contains(" WHERE url = "), lowerCaseSp.query());
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(AcronymGetterKeyEntity.class);
        }
    }

    // ---- helpers and fixtures ----

    private static CassandraExecutor batchExecutor(final BoundStatement shared) {
        return batchExecutor(values -> shared);
    }

    private static CassandraExecutor batchExecutor(final Collection<BoundStatement> boundStatements) {
        return batchExecutor(values -> {
            final BoundStatement statement = mock(BoundStatement.class, Answers.RETURNS_SELF);
            boundStatements.add(statement);
            return statement;
        });
    }

    private static CassandraExecutor batchExecutor(final Function<Object[], BoundStatement> bind) {
        final CqlSession session = mock(CqlSession.class);
        final DriverContext context = mock(DriverContext.class);
        final ColumnDefinition column = standIn(ColumnDefinition.class, (method, args) -> "getType".equals(method.getName()) ? DataTypes.BIGINT : NO_ANSWER);
        final ColumnDefinitions columns = standIn(ColumnDefinitions.class, (method, args) -> switch (method.getName()) {
            case "size" -> 2;
            case "get" -> method.getParameterTypes()[0] == int.class ? column : NO_ANSWER;
            default -> NO_ANSWER;
        });
        final PreparedStatement prepared = standIn(PreparedStatement.class, (method, args) -> switch (method.getName()) {
            case "getVariableDefinitions" -> columns;
            case "bind" -> bind.apply((Object[]) args[0]);
            default -> NO_ANSWER;
        });
        when(session.getContext()).thenReturn(context);
        when(context.getCodecRegistry()).thenReturn(CodecRegistry.DEFAULT);
        when(session.prepare(anyString())).thenReturn(prepared);
        return new CassandraExecutor(session,
                new CassandraExecutor.StatementSettings().consistency(ConsistencyLevel.LOCAL_QUORUM)
                        .serialConsistency(ConsistencyLevel.LOCAL_SERIAL)
                        .fetchSize(128)
                        .timeout(Duration.ofSeconds(3))
                        .traceQuery(true));
    }

    private static <T> T standIn(final Class<T> type, final BiFunction<Method, Object[], Object> answer) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] { type }, (proxy, method, args) -> {
            switch (method.getName()) {
                case "equals":
                    return method.getParameterCount() == 1 && proxy == args[0];
                case "hashCode":
                    return method.getParameterCount() == 0 ? System.identityHashCode(proxy) : 0;
                case "toString":
                    return method.getParameterCount() == 0 ? type.getSimpleName() + " stand-in" : null;
                default:
                    break;
            }

            final Object result = answer.apply(method, args);
            if (result != NO_ANSWER) {
                return result;
            }

            final Class<?> returnType = method.getReturnType();
            if (returnType.isInstance(proxy)) {
                return proxy;
            }

            return returnType.isPrimitive() && returnType != void.class ? Array.get(Array.newInstance(returnType, 1), 0) : null;
        }));
    }

    @SuppressWarnings("rawtypes")
    private static DefaultCodecRegistry containerTextRegistry() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("batch-container-text");
        registry.register(new MappingCodec<>(TypeCodecs.TEXT, GenericType.of(Map.class)) {
            @Override
            protected Map innerToOuter(final String value) {
                return Map.of("raw", value);
            }

            @Override
            protected String outerToInner(final Map value) {
                return "MAP:" + value;
            }
        });
        return registry;
    }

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

    public static class DataBean {
        private int id;
        private Map<String, String> data;

        public int getId() {
            return id;
        }

        public void setId(final int id) {
            this.id = id;
        }

        public Map<String, String> getData() {
            return data;
        }

        public void setData(final Map<String, String> data) {
            this.data = data;
        }
    }

    public static class KeylessEntity {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class AcronymGetterKeyEntity {
        private String URL; //NOSONAR
        private String label;

        public String getURL() {
            return URL;
        }

        public void setURL(final String url) {
            URL = url;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }
}
