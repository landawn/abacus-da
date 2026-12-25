/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra.v3;

import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.ADDR;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.POSITIONAL;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.REGISTRY;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.datastax.driver.core.BatchStatement;
import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.DataType;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.Statement;
import com.datastax.driver.core.policies.DefaultRetryPolicy;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.Fixture;
import com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.Item;
import com.landawn.abacus.query.condition.SqlExpression;

/**
 * Unit tests for driver 3 batch statement preparation and statement configuration.
 */
@SuppressWarnings("deprecation")
class CassandraBatchTest {

    @ParameterizedTest(name = "{0}")
    @MethodSource("factories")
    void batchFactoriesPreserveBoundValuesOrderTypeAndSettings(final String scenario, final Function<CassandraExecutor, BatchStatement> factory,
            final Object[][] expected) throws Exception {
        final CassandraExecutor.StatementSettings settings = new CassandraExecutor.StatementSettings().consistency(ConsistencyLevel.LOCAL_QUORUM)
                .serialConsistency(ConsistencyLevel.LOCAL_SERIAL)
                .retryPolicy(DefaultRetryPolicy.INSTANCE)
                .readTimeoutMillis(3000)
                .fetchSize(128)
                .traceQuery(true);
        try (CassandraTestFixture fixture = new CassandraTestFixture(settings)) {
            fixture.columns(DataType.bigint(), "id", "value");
            final BatchStatement batch = factory.apply(fixture.executor);
            assertEquals(BatchStatement.Type.UNLOGGED, batchType(batch));
            assertEquals(fixture.statements, new ArrayList<>(batch.getStatements()));
            assertEquals(2, batch.size());
            for (int i = 0; i < expected.length; i++) {
                assertArrayEquals(expected[i], fixture.values.get(i));
            }
            assertEquals(ConsistencyLevel.LOCAL_QUORUM, batch.getConsistencyLevel());
            assertEquals(ConsistencyLevel.LOCAL_SERIAL, batch.getSerialConsistencyLevel());
            assertSame(DefaultRetryPolicy.INSTANCE, batch.getRetryPolicy());
            assertEquals(3000, batch.getReadTimeoutMillis());
            assertEquals(128, batch.getFetchSize());
            assertTrue(batch.isTracing());
        }
    }

    static Stream<Arguments> factories() {
        final List<Item> items = List.of(new Item(1, 10), new Item(2, 20));
        final List<Map<String, Object>> props = List.of(properties(1, 10), properties(2, 20));
        return Stream.of(
                Arguments.of("insert entities",
                        (Function<CassandraExecutor, BatchStatement>) e -> e.prepareBatchInsertStatement(items, BatchStatement.Type.UNLOGGED),
                        new Object[][] { { 1L, 10L }, { 2L, 20L } }),
                Arguments.of("insert properties",
                        (Function<CassandraExecutor, BatchStatement>) e -> e.prepareBatchInsertStatement(Item.class, props, BatchStatement.Type.UNLOGGED),
                        new Object[][] { { 1L, 10L }, { 2L, 20L } }),
                Arguments.of("update entities",
                        (Function<CassandraExecutor, BatchStatement>) e -> e.prepareBatchUpdateStatement(items, List.of("value"), BatchStatement.Type.UNLOGGED),
                        new Object[][] { { 10L, 1L }, { 20L, 2L } }),
                Arguments.of("update properties",
                        (Function<CassandraExecutor, BatchStatement>) e -> e.prepareBatchUpdateStatement(Item.class, props, BatchStatement.Type.UNLOGGED),
                        new Object[][] { { 10L, 1L }, { 20L, 2L } }),
                Arguments.of("update positional arrays",
                        (Function<CassandraExecutor, BatchStatement>) e -> e.prepareBatchUpdateStatement("UPDATE items SET value = ? WHERE id = ?",
                                List.of(new Object[] { 10L, 1L }, new Object[] { 20L, 2L }), BatchStatement.Type.UNLOGGED),
                        new Object[][] { { 10L, 1L }, { 20L, 2L } }));
    }

    @Test
    void defaultBatchIsLoggedAndRejectsInvalidElementsBeforePreparing() throws Exception {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.bigint(), "id", "value");
            assertEquals(BatchStatement.Type.LOGGED, batchType(fixture.executor.prepareBatchInsertStatement(List.of(new Item(1, 10)), null)));
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.prepareBatchInsertStatement(List.of(), null));
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.prepareBatchInsertStatement(Arrays.asList(new Item(1, 10), null), null));
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.prepareBatchInsertStatement(Item.class, List.of(), null));
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.prepareBatchUpdateStatement(List.of(new Item(1, 10)), List.of(), null));
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.prepareBatchUpdateStatement(Item.class, List.of(), null));
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.prepareBatchUpdateStatement("UPDATE items SET value=?", List.of(), null));
            assertEquals(1, fixture.values.size(), "Rejected batches must not prepare or bind partial work");
        }
    }

    @Test
    void generatedInsertDistinguishesLiteralValuesFromExplicitNulls() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.executor.prepareBatchInsertStatement(ContainerBean.class, List.of(Map.of("labels", SqlExpression.of("now()"))), null);
            assertEquals(1, fixture.values.size());
            assertEquals(0, fixture.values.getFirst().length);
        }

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.text(), "labels");
            fixture.executor.prepareBatchInsertStatement(ContainerBean.class, List.of(Collections.singletonMap("labels", null)), null);
            assertEquals(1, fixture.values.size());
            assertEquals(1, fixture.values.getFirst().length);
            assertNull(fixture.values.getFirst()[0]);
        }
    }

    @Test
    void generatedInsertRejectsMismatchedDriverMetadataBeforeBinding() {
        final Map<String, Object> one = Map.of("labels", "a");
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            final var error = assertThrows(IllegalArgumentException.class,
                    () -> fixture.executor.prepareBatchInsertStatement(ContainerBean.class, List.of(one), null));
            assertTrue(error.getMessage().startsWith("Too many parameters for parameterless query: expected 0 but got 1"), error::getMessage);
            assertTrue(fixture.values.isEmpty());
        }
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.text(), "labels");
            final var error = assertThrows(IllegalArgumentException.class,
                    () -> fixture.executor.prepareBatchInsertStatement(ContainerBean.class, List.of(Map.of("labels", "a", "notes", "b")), null));
            assertTrue(error.getMessage().startsWith("Too many parameters for parameterized query: expected 1 but got 2"), error::getMessage);
            assertTrue(fixture.values.isEmpty());
        }
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.text(), "labels", "notes");
            final var error = assertThrows(IllegalArgumentException.class,
                    () -> fixture.executor.prepareBatchInsertStatement(ContainerBean.class, List.of(one), null));
            assertTrue(error.getMessage().startsWith("Not enough parameters for parameterized query: expected 2 but got 1"), error::getMessage);
            assertTrue(fixture.values.isEmpty());
        }
    }

    @Test
    void batchInsertBindsASingleArrayValueToItsCollectionColumn() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.list(DataType.text()), "tags");

            final BatchStatement batch = fixture.executor.prepareBatchInsertStatement(TagsBean.class,
                    List.of(Map.<String, Object> of("tags", new String[] { "a", "b" }), Map.<String, Object> of("tags", new String[] { "c" })),
                    BatchStatement.Type.LOGGED);

            assertEquals(2, batch.size());
            assertEquals(2, fixture.values.size());
            assertEquals(List.of("a", "b"), fixture.values.get(0)[0]);
            assertEquals(List.of("c"), fixture.values.get(1)[0]);
        }
    }

    @Test
    void oversizedBatchFailsBeforePreparingOrGeneratingAnyStatements() {
        try (Fixture fixture = Fixture.of(REGISTRY, ADDR)) {
            // Deliberately invalid rows: exceeding the protocol limit must fail before any statement is built.
            final List<Object> rows = Collections.nCopies(65_536, new Object());
            assertThrows(IllegalStateException.class, () -> fixture.executor.prepareBatchUpdateStatement(POSITIONAL, rows, null));
            assertThrows(IllegalStateException.class, () -> fixture.executor.prepareBatchInsertStatement(rows, null));
            verify(fixture.executor.session(), never()).prepare(anyString());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void configuredTracingCanBeEnabledAndDisabled(final boolean enabled) {
        try (CassandraTestFixture fixture = new CassandraTestFixture(new CassandraExecutor.StatementSettings().traceQuery(enabled))) {
            final Statement statement = new SimpleStatement("SELECT now() FROM system.local");
            statement.enableTracing();
            fixture.executor.configStatement(statement);
            assertEquals(enabled, statement.isTracing());
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.configStatement(null));
        }
    }

    @Test
    void emptySettingsPreserveExistingStatementSettingsAndAcceptNull() {
        try (CassandraTestFixture fixture = new CassandraTestFixture(new CassandraExecutor.StatementSettings())) {
            final Statement statement = new SimpleStatement("SELECT now() FROM system.local");
            statement.setFetchSize(17);
            fixture.executor.configStatement(statement);
            assertEquals(17, statement.getFetchSize());
            assertFalse(statement.isTracing());
            fixture.executor.configStatement(null);
        }
    }

    private static Object batchType(final BatchStatement batch) throws Exception {
        // Driver 3 exposes no public type accessor; verify the type the real driver will encode.
        final var field = BatchStatement.class.getDeclaredField("batchType");
        field.setAccessible(true);
        return field.get(batch);
    }

    private static Map<String, Object> properties(final long id, final long value) {
        final Map<String, Object> result = new LinkedHashMap<>();
        result.put("id", id);
        result.put("value", value);
        return result;
    }

    public static class ContainerBean {
        private List<String> labels;
        private List<String> notes;

        public List<String> getLabels() {
            return labels;
        }

        public void setLabels(final List<String> labels) {
            this.labels = labels;
        }

        public List<String> getNotes() {
            return notes;
        }

        public void setNotes(final List<String> notes) {
            this.notes = notes;
        }
    }

    public static class TagsBean {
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
}
