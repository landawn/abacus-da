/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.util.NamingPolicy;

/**
 * An {@code @Entity} Map subclass passes {@code Beans.isBeanClass}, but its columns are its entries: no executor path may
 * derive a column list from its getters ({@code isEmpty()} rendered an {@code empty} column). Every statement the executor
 * prepares against a mocked driver session is recorded.
 */
public class CassandraMapEntityClassTest {

    /** A Map entity whose key is read through the conventional {@code id} accessor. */
    @Entity
    @Table("map_rows")
    public static class KeyedMapRow extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;

        public Long getId() {
            return (Long) get("id");
        }

        public void setId(final Long id) {
            put("id", id);
        }
    }

    private final List<String> prepared = new ArrayList<>();
    private CassandraExecutor executor;

    @BeforeEach
    public void setUp() {
        final CqlSession session = Mockito.mock(CqlSession.class);
        final com.datastax.oss.driver.api.core.context.DriverContext context = Mockito.mock(com.datastax.oss.driver.api.core.context.DriverContext.class);
        Mockito.when(session.getContext()).thenReturn(context);
        Mockito.when(context.getCodecRegistry()).thenReturn(CodecRegistry.DEFAULT);

        Mockito.when(session.prepare(ArgumentMatchers.anyString())).thenAnswer(invocation -> preparedStatementFor(invocation.getArgument(0)));

        final ResultSet resultSet = Mockito.mock(ResultSet.class);
        Mockito.when(resultSet.iterator()).thenAnswer(invocation -> Collections.<Row> emptyIterator());
        Mockito.when(resultSet.one()).thenReturn(null);
        Mockito.when(resultSet.all()).thenReturn(List.of());
        Mockito.when(resultSet.getColumnDefinitions()).thenReturn(Mockito.mock(ColumnDefinitions.class));
        Mockito.when(session.execute(ArgumentMatchers.any(Statement.class))).thenReturn(resultSet);

        executor = new CassandraExecutor(session);
        prepared.clear(); // drop anything prepared while the executor was constructed
    }

    @AfterEach
    public void tearDown() {
        executor.close();
    }

    /** A prepared statement with one text variable per bind marker of the query, named after a named marker. */
    private PreparedStatement preparedStatementFor(final String query) {
        prepared.add(query);

        final ParsedCql parsedCql = ParsedCql.parse(query);
        final Map<Integer, String> names = parsedCql.namedParameters();
        final ColumnDefinitions variables = Mockito.mock(ColumnDefinitions.class);
        Mockito.when(variables.size()).thenReturn(parsedCql.parameterCount());

        for (int i = 0; i < parsedCql.parameterCount(); i++) {
            final ColumnDefinition variable = Mockito.mock(ColumnDefinition.class);
            Mockito.when(variables.get(i)).thenReturn(variable);
            final String name = names.getOrDefault(i, "p" + i); // '?' markers are unnamed
            Mockito.when(variable.getName()).thenReturn(CqlIdentifier.fromInternal(name));
            Mockito.when(variable.getType()).thenReturn(DataTypes.TEXT);
        }

        final PreparedStatement statement = Mockito.mock(PreparedStatement.class);
        Mockito.when(statement.getVariableDefinitions()).thenReturn(variables);
        Mockito.when(statement.bind(ArgumentMatchers.any(Object[].class))).thenReturn(Mockito.mock(BoundStatement.class));
        Mockito.when(statement.bind()).thenReturn(Mockito.mock(BoundStatement.class));

        return statement;
    }

    private void assertPrepared(final String expected) {
        assertTrue(prepared.contains(expected), () -> "expected " + expected + " in " + prepared);
        assertFalse(prepared.stream().anyMatch(q -> q.contains("empty")), () -> "a getter-derived 'empty' column in " + prepared);
    }

    // Before the fix: "SELECT empty AS "empty", id AS "id" FROM map_rows WHERE id = ? LIMIT 2" -- an "empty" column the table does not
    // have (a server error), and only the key column besides it, so the entries were never read.
    @Test
    public void test_getAndListOfMapEntityClassSelectEveryColumn() {
        executor.get(KeyedMapRow.class, 7L);
        assertPrepared("SELECT * FROM map_rows WHERE id = ? LIMIT 2");

        executor.list(KeyedMapRow.class, Filters.eq("name", "x"));
        assertPrepared("SELECT * FROM map_rows WHERE name = ?");

        executor.findFirst(KeyedMapRow.class, Filters.eq("name", "x"));
        assertPrepared("SELECT * FROM map_rows WHERE name = ? LIMIT 1");

        // explicit select names and the key-only exists(...) / count(...) were already right, and stay so
        executor.get(KeyedMapRow.class, List.of("name"), 7L);
        assertPrepared("SELECT name FROM map_rows WHERE id = ? LIMIT 2");
        executor.exists(KeyedMapRow.class, 7L);
        assertPrepared("SELECT id FROM map_rows WHERE id = ? LIMIT 1");
        executor.count(KeyedMapRow.class, Filters.eq("name", "x"));
        assertPrepared("SELECT count(*) FROM map_rows WHERE name = ?");
    }

    // Regression guard: update(entity) builds update(entityClass).set(entries), so the implicit SET list of
    // update(mapEntityClass) -- now empty instead of the getter-derived "empty" -- must keep being replaced by the entries.
    @Test
    public void test_updateOfMapEntitySetsItsEntries() {
        final KeyedMapRow row = new KeyedMapRow();
        row.setId(7L);
        row.put("name", "x");

        executor.update(row);
        assertPrepared("UPDATE map_rows SET name = ? WHERE id = ?");

        executor.update(KeyedMapRow.class, Map.of("name", "y"), Filters.eq("id", 7L));
        assertPrepared("UPDATE map_rows SET name = ? WHERE id = ?");
    }

    // Regression guard: deleting by key or condition is a whole-row delete; named columns stay a column delete.
    @Test
    public void test_deleteOfMapEntityClassDeletesTheRowOrTheNamedColumns() {
        final KeyedMapRow row = new KeyedMapRow();
        row.setId(7L);

        assertAll(() -> {
            executor.delete(row);
            assertPrepared("DELETE FROM map_rows WHERE id = ?");
        }, () -> {
            executor.delete(KeyedMapRow.class, Filters.eq("name", "x"));
            assertPrepared("DELETE FROM map_rows WHERE name = ?");
        }, () -> {
            executor.delete(KeyedMapRow.class, List.of("name"), 7L);
            assertPrepared("DELETE name FROM map_rows WHERE id = ?");
        });

        assertEquals(3, prepared.stream().filter(q -> q.startsWith("DELETE")).count(), prepared::toString);
    }

    /**
     * A Map entity whose registered key is read through an acronym accessor: {@code getURL()} has no backing field, so its
     * property (and the registered key) is {@code url}, while the entry it reads is {@code "URL"}.
     */
    @Entity
    @Table("url_rows")
    public static class UrlKeyedMapRow extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;

        public String getURL() {
            return (String) get("URL");
        }

        public void setURL(final String url) {
            put("URL", url);
        }
    }

    // The Map-entity branch of update(entity) skipped only the registered key spellings, so with
    // registerKeys(["URL"]) (stored as "url", the property of getURL()) the entry "URL" (that property in another case) was put
    // into SET and update(entity) failed with "'propNamesToUpdate' must not contain primary-key property: URL". The bean branch
    // already used the canonical key names.
    @Test
    public void test_updateOfMapEntityExcludesItsCanonicalAcronymKeyEntry() {
        CassandraExecutorBase.registerKeys(UrlKeyedMapRow.class, List.of("URL"));

        try {
            // The key spelling differs from the entry name, so the entry is recognised only through the property it resolves to.
            assertEquals(List.of("url"), CassandraExecutorBase.getKeyNames(UrlKeyedMapRow.class));

            final UrlKeyedMapRow row = new UrlKeyedMapRow();
            row.setURL("u1");
            row.put("label", "x");

            assertEquals(List.of("label"), List.copyOf(CassandraExecutorBase.defaultUpdatePropNamesOf(row, NamingPolicy.SNAKE_CASE)));

            executor.update(row);
            assertTrue(prepared.stream().anyMatch(q -> q.startsWith("UPDATE url_rows SET label = ? WHERE ")), prepared::toString);
            assertFalse(prepared.stream().anyMatch(q -> q.contains("SET URL") || q.contains("SET url") || q.contains(", URL =")), prepared::toString);
        } finally {
            // The registration is process-wide; leave no key behind for other tests of this class (as the sibling tests do).
            CassandraExecutorBase.entityKeyNamesMap.remove(UrlKeyedMapRow.class);
        }
    }
}
